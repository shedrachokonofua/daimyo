//! Read models and the `Sessions` API over a session's machine: view,
//! inbox delivery, explain.

use chrono::Utc;
use daimyo_machine::eval::{HostContext, InboxItem, Snapshot};
use daimyo_store::machines::{self, InstanceRow};
use daimyo_types::ids::SessionId;
use daimyo_types::machine::{EventKind, MachineDef};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::{Value, json};
use sqlx::PgConnection;

use crate::EngineDeps;
use crate::session::{TurnView, unavailable};

use super::*;

/// One inbox item, flat (#10).
#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InboxView {
    /// Id.
    pub id: String,
    /// Inbox order.
    pub seq: i64,
    /// Kind.
    pub kind: String,
    /// Name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Payload.
    pub payload: Value,
    /// Verified provenance.
    pub author_kind: String,
    /// Trust.
    pub trust: String,
    /// Sender.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
    /// Causal hop.
    pub hop: i32,
    /// `pending`, `consumed`, `superseded`, `dead_letter`, `rejected`, `ignored`.
    pub status: String,
    /// Why it settled so.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The journal row that settled it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub journal_seq: Option<i64>,
    /// Arrived.
    pub created_at: chrono::DateTime<Utc>,
}

impl From<machines::InboxRow> for InboxView {
    fn from(r: machines::InboxRow) -> Self {
        Self {
            id: r.id,
            seq: r.seq,
            kind: r.kind,
            name: r.name,
            payload: r.payload,
            author_kind: r.author_kind,
            trust: r.trust,
            sender: r.sender,
            hop: r.hop,
            status: r.status,
            reason: r.reason,
            journal_seq: r.journal_seq,
            created_at: r.created_at,
        }
    }
}

/// What can wake the machine in its current state.
#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AcceptView {
    /// Handler index in the state.
    pub handler: usize,
    /// Event kind.
    pub kind: String,
    /// Name pattern.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Target state, if it transitions.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
}

/// The flat introspection read model of a session machine (#10): where it
/// is, what it holds, what it is waiting for, and what it did last.
#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineView {
    /// Host deadlines, faults, alerts and open operations.
    pub supervision: Value,
    /// Instance id.
    pub instance_id: String,
    /// The session.
    pub session_id: String,
    /// `active`, `faulted`, `draining`, `completed`, `failed` or `closed`.
    pub status: String,
    /// Current state.
    pub state: String,
    /// Typed data.
    pub data: Value,
    /// Visit counter of the current state.
    pub visit: u64,
    /// Transitions taken.
    pub transitions: u64,
    /// Whether a turn is running.
    pub turn_in_flight: bool,
    /// The turn the machine waits on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_task: Option<String>,
    /// Board item served by this turn.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub served_item_id: Option<String>,
    /// Current launch attempt, logical effect key and scheduled retry time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_attempt: Option<Value>,
    /// Why it failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
    /// The pinned definition's digest and revision.
    pub def_hash: String,
    /// Pinned revision.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    /// Committed decisions.
    pub journal_seq: i64,
    /// Every state of the definition.
    pub states: Vec<String>,
    /// What the current state accepts.
    pub accepts: Vec<AcceptView>,
    /// Pending items, oldest first.
    pub pending: Vec<InboxView>,
    /// The latest items, newest first.
    pub recent: Vec<InboxView>,
    /// The latest decisions, newest first.
    pub journal: Vec<Value>,
    /// Scheduled alarms and timeouts.
    pub timers: Vec<Value>,
    /// Effects not applied (pending or failed).
    pub unapplied: Vec<Value>,
}

/// A delivery to a session machine's inbox.
#[derive(Clone, Debug, PartialEq)]
pub struct DeliverItem {
    /// `message` or `signal`.
    pub kind: String,
    /// The signal's name.
    pub name: Option<String>,
    /// The payload.
    pub input: Value,
    /// Makes delivery at-most-once.
    pub idempotency_key: String,
}

/// What a delivery did.
#[derive(Clone, Debug)]
pub struct Delivered {
    /// The inbox item.
    pub item: InboxView,
    /// Whether an earlier delivery with the same key holds it.
    pub duplicate: bool,
    /// The turn its decision queued, if any.
    pub turn: Option<TurnView>,
}

pub(crate) fn deliverable(kind: &str) -> Result<EventKind, Problem> {
    match kind {
        "message" => Ok(EventKind::Message),
        "signal" => Ok(EventKind::Signal),
        other => Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
            "kind {other:?} cannot be delivered; use message or signal"
        ))),
    }
}

pub(crate) fn no_machine(id: &SessionId) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("session {id} runs no machine"))
}

/// Delivers `item` from `principal` into `instance`'s inbox and settles it,
/// in the caller's transaction.
pub(crate) async fn deliver_item(
    deps: &EngineDeps,
    tx: &mut PgConnection,
    principal: &Principal,
    instance: &InstanceRow,
    strict: bool,
    item: &DeliverItem,
) -> Result<Delivered, Problem> {
    let kind = deliverable_item(item)?;
    if strict && kind != EventKind::Signal {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("strict delivery requires a signal"));
    }
    let (author, trust, sender) = provenance(principal);
    let receipt = deliver(
        tx,
        instance,
        kind,
        item.name.clone(),
        item.input.clone(),
        author,
        trust,
        Some(sender),
        0,
        Some(format!("{}:{}", item.kind, item.idempotency_key)),
    )
    .await?;
    let pumped = if receipt.duplicate {
        Pumped::default()
    } else {
        pump(deps, tx, &instance.id).await?
    };
    let stored = machines::item(tx, &instance.id, &receipt.id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| internal("inbox item vanished"))?;
    // Let the real pump evaluate guards, provenance and any earlier items.
    // The caller commits only on success. A rejected attempt therefore
    // reserves neither a pending inbox row nor its idempotency key.
    if strict && !receipt.duplicate && stored.status == "pending" {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail("the machine did not settle this signal during delivery")
            .with_extra("code", json!("signal_pending")));
    }
    Ok(Delivered {
        item: stored.into(),
        duplicate: receipt.duplicate,
        turn: pumped.turns.into_iter().next(),
    })
}

/// Checks a delivery's kind and name.
pub(crate) fn deliverable_item(item: &DeliverItem) -> Result<EventKind, Problem> {
    let kind = deliverable(&item.kind)?;
    if kind == EventKind::Signal && item.name.as_deref().is_none_or(str::is_empty) {
        return Err(Problem::new(ProblemKind::InvalidInput).with_detail("a signal needs a name"));
    }
    Ok(kind)
}

/// The pure dry run behind [`crate::session::Sessions::explain_machine`].
pub fn explain(
    instance: &InstanceRow,
    items: &[InboxItem],
    probe: Option<&str>,
) -> Result<Value, Problem> {
    let def: MachineDef = serde_json::from_value(instance.def.clone()).map_err(internal)?;
    let snap: Snapshot = serde_json::from_value(instance.snapshot.clone()).map_err(internal)?;
    let host = HostContext {
        now: Utc::now(),
        ceiling: serde_json::from_value(instance.ceiling.clone()).map_err(internal)?,
    };
    let decisions = daimyo_machine::settle(&def, &snap, items, &host, MAX_STEPS)
        .map_err(|err| Problem::new(ProblemKind::InvalidInput).with_detail(err))?;
    let probe_fate = probe.map(|probe| {
        decisions
            .iter()
            .flat_map(|d| d.settled.iter())
            .find(|s| s.id == probe)
            .map_or_else(
                || json!({"status": "pending", "reason": "no handler of the state takes it yet; it waits in the inbox"}),
                |s| json!({"status": s.status.as_str(), "reason": s.reason}),
            )
    });
    let wakes = probe_fate
        .as_ref()
        .is_some_and(|f| f["status"] == "consumed");
    Ok(json!({
        "state": snap.state,
        "probe": probe_fate,
        "wakes": wakes,
        "finalState": decisions.last().map_or(snap.state.clone(), |d| d.snapshot.state.clone()),
        "decisions": decisions.iter().map(|d| json!({
            "transition": d.transition,
            "handler": d.handler,
            "settled": d.settled,
            "effects": d.effects,
            "trace": d.trace,
            "traceDropped": d.trace_dropped,
            "data": d.snapshot.data,
        })).collect::<Vec<_>>(),
    }))
}

/// The flat read model of any instance.
pub(crate) async fn view_of(
    conn: &mut PgConnection,
    instance: &InstanceRow,
) -> Result<MachineView, Problem> {
    let def: MachineDef = serde_json::from_value(instance.def.clone()).map_err(internal)?;
    let snap: Snapshot = serde_json::from_value(instance.snapshot.clone()).map_err(internal)?;
    let accepts = def
        .states
        .get(&snap.state)
        .map(|state| {
            state
                .on
                .iter()
                .enumerate()
                .map(|(i, h)| AcceptView {
                    handler: i,
                    kind: h.event.kind.as_str().to_owned(),
                    name: h.event.name.clone(),
                    to: h.to.clone(),
                })
                .collect()
        })
        .unwrap_or_default();
    let pending = machines::pending(conn, &instance.id, 50)
        .await
        .map_err(unavailable)?;
    let recent = machines::recent_items(conn, &instance.id, 20)
        .await
        .map_err(unavailable)?;
    let journal = machines::journal(conn, &instance.id, 20)
        .await
        .map_err(unavailable)?;
    let timers = machines::timers(conn, &instance.id)
        .await
        .map_err(unavailable)?;
    let unapplied = machines::unapplied_effects(conn, &instance.id)
        .await
        .map_err(unavailable)?;
    let mut supervision = daimyo_store::supervision::health(conn, &instance.id)
        .await
        .map_err(unavailable)?;
    if let (Some(target), Ok(extra)) = (
        supervision.as_object_mut(),
        super::continuation::health_metadata(conn, instance, Utc::now()).await,
    ) && let Some(extra_map) = extra.as_object()
    {
        for (k, v) in extra_map {
            target.entry(k.clone()).or_insert_with(|| v.clone());
        }
    }
    Ok(MachineView {
        supervision,
        instance_id: instance.id.clone(),
        session_id: instance.host_id.clone(),
        status: instance.status.clone(),
        state: snap.state.clone(),
        data: snap.data.clone(),
        visit: snap.visit,
        transitions: snap.transitions,
        turn_in_flight: snap.turn_in_flight,
        turn_task: instance.turn_task.clone(),
        served_item_id: match instance.turn_task.as_deref() {
            Some(task) => daimyo_store::machine_wait::served_item(conn, &instance.org_id, task).await.map_err(unavailable)?,
            None => None,
        },
        turn_attempt:match instance.turn_task.as_deref(){
            Some(task) if instance.status=="active"=>machines::attempt_progress(conn,task).await.map_err(unavailable)?,
            _=>None,
        },
        failure: snap.failure.clone(),
        def_hash: instance.def_hash.clone(),
        revision: instance.revision.clone(),
        journal_seq: instance.journal_seq,
        states: def.states.keys().cloned().collect(),
        accepts,
        pending: pending.into_iter().map(Into::into).collect(),
        recent: recent.into_iter().map(Into::into).collect(),
        journal: journal
            .into_iter()
            .map(|j| {
                json!({
                    "seq": j.seq, "from": j.from_state, "to": j.to_state, "handler": j.handler,
                    "settled": j.settled, "effects": j.effects, "data": j.data,
                    "trace": j.trace, "traceDropped": j.trace_dropped, "at": j.created_at,
                })
            })
            .collect(),
        timers: timers
            .into_iter()
            .map(|(name, kind, due)| json!({"name": name, "kind": kind, "dueAt": due}))
            .collect(),
        unapplied: unapplied
            .into_iter()
            .map(|(seq, effect, status, error)| {
                json!({"journalSeq": seq, "effect": effect, "status": status, "error": error})
            })
            .collect(),
    })
}
