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

/// `PUT …/triggers/{name}`: an external or typed event trigger subscription.
///
/// Supports either the legacy `subject` shorthand or a typed `source`
/// (mutually exclusive), plus optional `policy` and `expiresAt`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TriggerSubscription {
    /// NATS subject pattern under `daimyo.<org>.ext.` (`*`, `>` wildcards).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// Typed event or observed-read source (mutually exclusive with `subject`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<daimyo_types::trigger_source::TriggerSource>,
    /// CEL over `event` (the CloudEvent), `data` and `input`; every event
    /// on the source when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// Optional heartbeat, inactivity, budget, and pre-admission check policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<daimyo_types::trigger_source::HeartbeatPolicy>,
    /// Optional explicit expiry deadline (never silently renewed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<chrono::DateTime<Utc>>,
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
    let issues = daimyo_machine::triggers::validate_typed(
        name,
        req.subject.as_deref(),
        req.source.as_ref(),
        req.filter.as_deref(),
        req.policy.as_ref(),
        &prefix,
    );
    if !issues.is_empty() {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("the trigger subscription is invalid")
            .with_extra("issues", json!(issues)));
    }
    let resolved =
        daimyo_types::trigger_source::resolve_source(req.subject.as_deref(), req.source.as_ref())
            .map_err(|detail| Problem::new(ProblemKind::InvalidInput).with_detail(detail))?;
    let subject_col = resolved.nats_subject().unwrap_or_default().to_owned();
    let source_json = match &req.source {
        Some(src) => Some(serde_json::to_value(src).map_err(super::internal)?),
        None => None,
    };
    let policy_json = match &req.policy {
        Some(pol) => Some(serde_json::to_value(pol).map_err(super::internal)?),
        None => None,
    };
    let owner_principal = serde_json::to_value(principal).map_err(super::internal)?;
    let max = i64::try_from(daimyo_machine::triggers::MAX_SUBSCRIPTIONS).unwrap_or(i64::MAX);
    let expires_at = req
        .expires_at
        .or_else(|| req.policy.as_ref().and_then(|p| p.expires_at));
    if !machine_triggers::put_extended(
        conn,
        &instance.org_id,
        &instance.id,
        name,
        &subject_col,
        source_json.as_ref(),
        req.filter.as_deref(),
        policy_json.as_ref(),
        expires_at,
        Some(&owner_principal),
        &principal.sub(),
        max,
    )
    .await
    .map_err(unavailable)?
    {
        return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
            "a machine holds at most {max} trigger subscriptions"
        )));
    }
    // Single ObservationRunner: non-NATS typed machine triggers sync atomically
    // into `event_subscriptions` (same transaction), and switching back to NATS
    // fences any previously linked observation row.
    if let Some(ref src_val) = source_json
        && resolved.nats_subject().is_none()
    {
        // Resolve the session's owning agent automatically so MCP/observed machine triggers
        // have a valid, authorized grant binding (H19).
        let (target_kind, mut target_ref, bound_agent) = if instance.host_kind == "swarm" {
            if matches!(
                resolved,
                daimyo_types::trigger_source::TriggerSource::McpEvent(_)
                    | daimyo_types::trigger_source::TriggerSource::ObservedRead(_)
            ) {
                return Err(Problem::new(ProblemKind::InvalidInput).with_detail(
                    "swarm machine triggers require an explicit agent grant binding for MCP/observedRead sources",
                ));
            }
            if req.policy.as_ref().is_some_and(|p| {
                p.check.is_some()
                    || p.inactivity
                        .as_ref()
                        .and_then(|i| i.recheck.as_ref())
                        .is_some()
            }) {
                return Err(Problem::new(ProblemKind::InvalidInput).with_detail(
                    "swarm machine triggers do not support policy.check or inactivity.recheck without an agent grant binding",
                ));
            }
            (
                "swarm_machine",
                json!({"instanceId": instance.id, "swarmId": instance.host_id}),
                None,
            )
        } else {
            let sid: daimyo_types::ids::SessionId = instance
                .host_id
                .parse()
                .map_err(|_| Problem::new(ProblemKind::Internal).with_detail("bad session id"))?;
            let sess = daimyo_store::sessions::get(conn, &sid)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("session {sid} not found"))
                })?;
            (
                "session_machine",
                json!({"instanceId": instance.id, "sessionId": instance.host_id, "grantsFrom": sess.agent}),
                Some(sess.agent),
            )
        };
        let mut grant_digest: Option<String> = None;
        if let Some(ref agent_name) = bound_agent
            && matches!(
                resolved,
                daimyo_types::trigger_source::TriggerSource::McpEvent(_)
                    | daimyo_types::trigger_source::TriggerSource::ObservedRead(_)
            )
        {
            let agent = daimyo_store::agents::get(conn, &instance.org_id, agent_name)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("agent {agent_name:?} not found"))
                })?;
            let grants: Vec<daimyo_types::crd::GrantSpec> =
                serde_json::from_value(agent.spec["grants"].clone()).unwrap_or_default();
            match &resolved {
                daimyo_types::trigger_source::TriggerSource::McpEvent(ev) => {
                    let g = grants
                        .iter()
                        .find(|g| g.name == ev.grant && g.mcp.is_some())
                        .ok_or_else(|| {
                            Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
                                "mcp grant {:?} not declared on session agent",
                                ev.grant
                            ))
                        })?;
                    let mcp = g.mcp.as_ref().unwrap();
                    let args_map: serde_json::Map<String, Value> = ev
                        .arguments
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    if !mcp.allows_event(&ev.event, &args_map) {
                        return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
                            "mcp grant {:?} does not allow event {:?}",
                            ev.grant, ev.event
                        )));
                    }
                    grant_digest = Some(daimyo_types::trigger_source::canonical_json_digest(
                        &serde_json::to_value(g).unwrap_or(Value::Null),
                    ));
                }
                daimyo_types::trigger_source::TriggerSource::ObservedRead(obs) => {
                    if let daimyo_types::trigger_source::ObservedReader::Mcp {
                        grant, tool, ..
                    } = &obs.reader
                    {
                        let g = grants
                            .iter()
                            .find(|g| g.name == *grant && g.mcp.is_some())
                            .ok_or_else(|| {
                                Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
                                    "mcp grant {grant:?} not declared on session agent"
                                ))
                            })?;
                        let mcp = g.mcp.as_ref().unwrap();
                        if let Err(reason) = mcp.is_unattended_read_tool(tool) {
                            return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(reason));
                        }
                        grant_digest = Some(daimyo_types::trigger_source::canonical_json_digest(
                            &serde_json::to_value(g).unwrap_or(Value::Null),
                        ));
                    } else if let daimyo_types::trigger_source::ObservedReader::Http {
                        grant, ..
                    } = &obs.reader
                    {
                        let g = grants
                            .iter()
                            .find(|g| g.name == *grant && g.http.is_some())
                            .ok_or_else(|| {
                                Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
                                    "http grant {grant:?} not declared on session agent"
                                ))
                            })?;
                        grant_digest = Some(daimyo_types::trigger_source::canonical_json_digest(
                            &serde_json::to_value(g).unwrap_or(Value::Null),
                        ));
                    }
                }
                _ => {}
            }
        }
        if target_ref.get("instanceId").is_none()
            && let Some(obj) = target_ref.as_object_mut()
        {
            obj.insert("instanceId".into(), json!(instance.id));
        }
        let owner_sub = principal.sub();
        let auth_eq = match (&bound_agent, &grant_digest) {
            (Some(ag), Some(dg)) => format!("{owner_sub}|{ag}|{dg}"),
            _ => owner_sub.clone(),
        };
        let reader_key = daimyo_store::event_subscriptions::compute_reader_key(
            &instance.org_id,
            &auth_eq,
            src_val,
            target_kind,
            "incremental",
        );
        let sub_id = ulid::Ulid::generate().to_string();
        let upsert_res = daimyo_store::event_subscriptions::upsert(
            conn,
            &daimyo_store::event_subscriptions::UpsertEventSubscription {
                id: &sub_id,
                org_id: &instance.org_id,
                project: &instance.project,
                name,
                owner_sub: &owner_sub,
                owner_principal: &owner_principal,
                created_by: &owner_sub,
                target_kind,
                target_ref: &target_ref,
                target_ref_key: &instance.id,
                source: src_val,
                reader_key: &reader_key,
                filter: req.filter.as_deref(),
                input_expr: None,
                policy: policy_json.as_ref(),
                expires_at,
                next_check_at: Some(Utc::now()),
                expected_revision: None,
                bound_agent: bound_agent.as_deref(),
                bound_task_id: None,
                max_per_owner: max,
                max_per_agent: Some(max),
            },
        )
        .await
        .map_err(unavailable)?;
        if matches!(
            upsert_res,
            daimyo_store::event_subscriptions::UpsertResult::LimitReached
        ) {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "a machine holds at most {max} trigger subscriptions"
            )));
        }
        let _ = daimyo_store::log_wake::notify_work(conn, "observations").await;
    } else {
        let _ =
            daimyo_store::event_subscriptions::delete_by_machine_trigger(conn, &instance.id, name)
                .await
                .map_err(unavailable)?;
    }
    Ok(Subscription {
        instance_id: instance.id.clone(),
        name: name.to_owned(),
        subject: subject_col,
        filter: req.filter.clone(),
    })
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
        let _ =
            daimyo_store::event_subscriptions::delete_by_machine_trigger(conn, &instance.id, name)
                .await
                .map_err(unavailable)?;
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
    let sub = machine_triggers::list_detailed(conn, &instance.id)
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
    let parsed_source: Option<daimyo_types::trigger_source::TriggerSource> = sub
        .source
        .as_ref()
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    let nats_pat = parsed_source
        .as_ref()
        .and_then(|s| s.nats_subject())
        .or_else(|| (!sub.subject.is_empty()).then_some(sub.subject.as_str()));
    let live_sub =
        daimyo_store::event_subscriptions::get_by_machine_trigger(conn, &instance.id, name)
            .await
            .ok()
            .flatten();
    let effective_status = live_sub
        .as_ref()
        .map(|s| s.status.as_str())
        .unwrap_or(sub.status.as_str());
    let effective_degraded = live_sub
        .as_ref()
        .and_then(|s| s.degraded_reason.as_deref())
        .or(sub.degraded_reason.as_deref());
    let effective_gen = live_sub
        .as_ref()
        .map(|s| s.generation)
        .unwrap_or(sub.generation);
    let diagnosis = if let Some(pat) = nats_pat
        && !daimyo_machine::triggers::subject_matches(pat, subject)
    {
        json!({
            "name": name,
            "matches": false,
            "sourceKind": "nats",
            "generation": effective_gen,
            "revision": sub.revision,
            "status": effective_status,
            "degradedReason": effective_degraded,
            "reason": format!("subject {subject:?} is not under {pat:?}")
        })
    } else if effective_status != "active" {
        json!({
            "name": name,
            "matches": false,
            "sourceKind": parsed_source.as_ref().map_or("nats", |s| s.kind_name()),
            "generation": effective_gen,
            "revision": sub.revision,
            "status": effective_status,
            "degradedReason": effective_degraded,
            "reason": format!("subscription status is {effective_status}")
        })
    } else {
        let source_kind = parsed_source.as_ref().map_or("nats", |s| s.kind_name());
        match daimyo_machine::triggers::matches(
            sub.filter.as_deref(),
            &event,
            &snap.data,
            &snap.input,
        ) {
            Ok(true) => json!({
                "name": name,
                "matches": true,
                "sourceKind": source_kind,
                "generation": effective_gen,
                "revision": sub.revision,
                "status": effective_status,
                "degradedReason": effective_degraded,
                "reason": "source and filter match"
            }),
            Ok(false) => json!({
                "name": name,
                "matches": false,
                "sourceKind": source_kind,
                "generation": effective_gen,
                "revision": sub.revision,
                "status": effective_status,
                "degradedReason": effective_degraded,
                "reason": "the filter is false"
            }),
            Err(e) => json!({
                "name": name,
                "matches": false,
                "sourceKind": source_kind,
                "generation": effective_gen,
                "revision": sub.revision,
                "status": effective_status,
                "degradedReason": effective_degraded,
                "reason": format!("the filter fails: {e}")
            }),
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
