//! External trigger subscriptions of swarm and session machines and the
//! dry run behind `…/machine/explain` (INV-TRIG-1). The trigger consumer
//! (`daimyo-workflow/src/triggers.rs`) delivers the matches.

use chrono::Utc;
use daimyo_machine::eval::InboxItem;
use daimyo_store::machine_triggers::{self, Subscription};
use daimyo_store::machines::{self, InstanceRow};
use daimyo_types::crd::AgentTrust;
use daimyo_types::machine::{AuthorKind, EventKind};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgConnection;

use super::pump::to_item;
use super::views::{DeliverItem, deliverable, explain};
use super::{provenance, unavailable};
use crate::EngineDeps;

/// Most pending items an explain replays.
const PENDING_LIMIT: i64 = 256;

/// `PUT …/triggers/{name}`: an external trigger subscription.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TriggerSubscription {
    /// NATS subject pattern under `daimyo.<org>.ext.` (`*`, `>` wildcards).
    pub subject: String,
    /// CEL over `event` (the CloudEvent), `data` and `input`; every event
    /// on the subject when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
}

/// Creates or replaces `instance`'s subscription `name` in the caller's
/// transaction; the host has authorized the caller.
pub(crate) async fn put_trigger_in(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    principal: &Principal,
    name: &str,
    req: &TriggerSubscription,
) -> Result<Subscription, Problem> {
    if !matches!(instance.status.as_str(), "active" | "faulted") {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!("machine {} is {}", instance.id, instance.status)));
    }
    let prefix = format!("daimyo.{}.ext.", instance.org_id);
    let issues =
        daimyo_machine::triggers::validate(name, &req.subject, req.filter.as_deref(), &prefix);
    if !issues.is_empty() {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("the trigger subscription is invalid")
            .with_extra("issues", json!(issues)));
    }
    let sub = Subscription {
        instance_id: instance.id.clone(),
        name: name.to_owned(),
        subject: req.subject.clone(),
        filter: req.filter.clone(),
    };
    let max = i64::try_from(daimyo_machine::triggers::MAX_SUBSCRIPTIONS).unwrap_or(i64::MAX);
    if !machine_triggers::put(conn, &instance.org_id, &sub, &principal.sub(), max)
        .await
        .map_err(unavailable)?
    {
        return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
            "a machine holds at most {max} trigger subscriptions"
        )));
    }
    Ok(sub)
}

/// Removes `instance`'s subscription `name`.
pub(crate) async fn delete_trigger(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    name: &str,
) -> Result<(), Problem> {
    if machine_triggers::delete(conn, &instance.id, name)
        .await
        .map_err(unavailable)?
    {
        Ok(())
    } else {
        Err(Problem::new(ProblemKind::NotFound)
            .with_detail(format!("no trigger subscription {name}")))
    }
}

/// What `instance` would do with its pending inbox plus `probe`, written
/// nowhere. An `external` probe names a subscription and carries
/// `{subject, event}` as the trigger consumer would see them: the result
/// also says whether that subscription takes the event and why not.
pub(crate) async fn explain_probe(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    instance: &InstanceRow,
    principal: &Principal,
    probe: Option<&DeliverItem>,
) -> Result<Value, Problem> {
    let rows = machines::pending(conn, &instance.id, PENDING_LIMIT)
        .await
        .map_err(unavailable)?;
    let mut items: Vec<InboxItem> = rows.iter().filter_map(to_item).collect();
    super::pump::resolve_wakes(deps, conn, instance, &mut items).await?;
    let probe_id = "probe".to_owned();
    let mut subscription = None;
    if let Some(probe) = probe {
        let seq = items.last().map_or(0, |i| i.seq) + 1;
        let item = if probe.kind == "external" {
            let (item, diagnosis) = external_probe(conn, instance, probe, &probe_id, seq).await?;
            subscription = Some(diagnosis);
            item
        } else {
            let (author_kind, trust, sender) = provenance(principal);
            InboxItem {
                id: probe_id.clone(),
                seq,
                kind: deliverable(&probe.kind)?,
                name: probe.name.clone(),
                payload: probe.input.clone(),
                author_kind,
                trust,
                sender: Some(sender),
                hop: 0,
                at: Utc::now(),
            }
        };
        // An event the subscription filters out never reaches the inbox.
        if subscription
            .as_ref()
            .is_none_or(|s: &Value| s["matches"] == true)
        {
            items.push(item);
        }
    }
    let mut out = explain(instance, &items, probe.map(|_| probe_id.as_str()))?;
    if let Some(diagnosis) = subscription {
        if diagnosis["matches"] != true {
            out["probe"] = json!({"status": "not_delivered", "reason": diagnosis["reason"]});
            out["wakes"] = json!(false);
        }
        out["subscription"] = diagnosis;
    }
    Ok(out)
}

/// The inbox item an external event would become, and whether the named
/// subscription takes it.
async fn external_probe(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    probe: &DeliverItem,
    id: &str,
    seq: i64,
) -> Result<(InboxItem, Value), Problem> {
    let name = probe.name.as_deref().ok_or_else(|| {
        Problem::new(ProblemKind::InvalidInput)
            .with_detail("an external probe names its subscription")
    })?;
    let sub = machine_triggers::list(conn, &instance.id)
        .await
        .map_err(unavailable)?
        .into_iter()
        .find(|s| s.name == name)
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("no trigger subscription {name}"))
        })?;
    let subject = probe.input["subject"].as_str().unwrap_or_default();
    let event = probe.input.get("event").cloned().unwrap_or(Value::Null);
    let snap: daimyo_machine::eval::Snapshot =
        serde_json::from_value(instance.snapshot.clone()).map_err(super::internal)?;
    let diagnosis = if !daimyo_machine::triggers::subject_matches(&sub.subject, subject) {
        json!({"name": name, "matches": false,
               "reason": format!("subject {subject:?} is not under {:?}", sub.subject)})
    } else {
        match daimyo_machine::triggers::matches(
            sub.filter.as_deref(),
            &event,
            &snap.data,
            &snap.input,
        ) {
            Ok(true) => {
                json!({"name": name, "matches": true, "reason": "subject and filter match"})
            }
            Ok(false) => json!({"name": name, "matches": false, "reason": "the filter is false"}),
            Err(e) => {
                json!({"name": name, "matches": false, "reason": format!("the filter fails: {e}")})
            }
        }
    };
    let item = InboxItem {
        id: id.to_owned(),
        seq,
        kind: EventKind::External,
        name: Some(name.to_owned()),
        payload: daimyo_machine::triggers::payload(name, subject, &event),
        author_kind: AuthorKind::Service,
        trust: AgentTrust::External,
        sender: Some(format!("trigger:{subject}")),
        hop: 0,
        at: Utc::now(),
    };
    Ok((item, diagnosis))
}
