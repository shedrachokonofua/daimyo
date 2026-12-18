//! The session host of a machine (roadmap #2–#8).
//!
//! A session whose agent declares `sessions.machine` runs one machine
//! instance. Every wake vector — a message, a signal from another machine, an
//! alarm, a state timeout, the end of a turn — is delivered into the
//! instance's durable inbox with provenance the host authenticated (#5).
//! [`pump`] then settles the pure kernel against the pending inbox under the
//! instance's row lock and writes, in one transaction (#6): the snapshot
//! (compare-and-swap), the inbox settlements, a journal row per decision, the
//! timers, and the session effects themselves — the turns, steers and
//! interrupts the decision ordered, queued through the same admission as any
//! turn, with the state's operation, model and narrowed grants (#3, #7). A
//! decision that queues no turn spends no model tokens (#8).
//!
//! Effects that leave this database (board, lease, recruit, store) belong to
//! the swarm host; on a session they are journaled and fail as unsupported.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use daimyo_machine::eval::{Arrival, Decision, Effect, HostContext, InboxItem, Snapshot};
use daimyo_store::machines::{self, InstanceRow, NewItem, Receipt, TimerChange};
use daimyo_store::sessions;
use daimyo_types::crd::AgentTrust;
use daimyo_types::ids::{OperationName, SessionId};
use daimyo_types::machine::{AuthorKind, Capabilities, EventKind, MachineDef};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::TriggerKind;
use serde_json::{Value, json};
use sqlx::{Acquire, PgConnection};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use super::{SendMessage, TurnView, admit_steer, load_row, unavailable};
use crate::EngineDeps;

/// `host_kind` of a session machine.
pub const HOST: &str = "session";
/// Pending items one pump considers.
const PENDING_LIMIT: i64 = 256;
/// Decisions one pump commits before yielding.
const MAX_STEPS: usize = 32;
/// Attempts for an outboxed effect before it fails.
const EFFECT_ATTEMPTS: i32 = 5;

/// What a pump did.
#[derive(Debug, Default)]
pub struct Pumped {
    /// Turns the decisions queued (or steered), in order.
    pub turns: Vec<TurnView>,
    /// Decisions committed.
    pub decisions: usize,
}

/// The provenance a principal's delivery carries, authenticated by the host:
/// `(author kind, trust, sender)`.
pub fn provenance(principal: &Principal) -> (AuthorKind, AgentTrust, String) {
    match principal {
        Principal::User { .. } => (AuthorKind::User, AgentTrust::Private, principal.sub()),
        Principal::Service { .. } => (AuthorKind::Service, AgentTrust::Private, principal.sub()),
        Principal::Workload { trust, swarm, .. } => (
            if swarm.is_some() {
                AuthorKind::Member
            } else {
                AuthorKind::Service
            },
            *trust,
            principal.sub(),
        ),
    }
}

fn trust_str(trust: AgentTrust) -> &'static str {
    match trust {
        AgentTrust::Private => "private",
        AgentTrust::External => "external",
    }
}

fn internal(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Internal).with_detail(err.to_string())
}

/// The session's capability ceiling: its own operations and effective grants.
pub fn ceiling(
    operations: impl IntoIterator<Item = String>,
    grants: impl IntoIterator<Item = String>,
) -> Capabilities {
    Capabilities {
        operations: Some(operations.into_iter().collect()),
        grants: Some(grants.into_iter().collect()),
        ..Default::default()
    }
}

/// A stable digest of the pinned definition (revision pinning, #10).
pub fn def_hash(def: &Value) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(def.to_string().as_bytes());
    digest.iter().take(16).map(|b| format!("{b:02x}")).collect()
}

/// Attaches a machine to a session being created, in its transaction, and
/// delivers `first` (the creation message, if any) as its first item. The
/// machine's `input` is that message.
#[allow(clippy::too_many_arguments)]
pub(super) async fn attach(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
    def: &MachineDef,
    ceiling: Capabilities,
    first: Option<&Value>,
    key: &str,
) -> Result<Option<TurnView>, Problem> {
    let input = first.cloned().unwrap_or_else(|| json!({}));
    let host = HostContext {
        now: Utc::now(),
        ceiling: ceiling.clone(),
    };
    let start = daimyo_machine::start(def, input, &host).map_err(|err| {
        Problem::new(ProblemKind::InvalidInput).with_detail(format!("session machine: {err}"))
    })?;
    let def_value = serde_json::to_value(def).map_err(internal)?;
    let instance = InstanceRow {
        id: ulid::Ulid::generate().to_string(),
        org_id: row.org_id.clone(),
        project: row.project.clone(),
        host_kind: HOST.to_owned(),
        host_id: row.id.clone(),
        def_hash: def_hash(&def_value),
        def: def_value,
        revision: Some(row.revision.clone()),
        // The pre-start snapshot: `commit` below moves it to the start.
        snapshot: Value::Null,
        state: String::new(),
        status: "active".to_owned(),
        ceiling: serde_json::to_value(&ceiling).map_err(internal)?,
        principal: serde_json::to_value(principal).map_err(internal)?,
        turn_task: None,
        version: 0,
        journal_seq: 0,
        needs_pump: true,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    machines::insert(
        conn,
        &machines::NewInstance {
            id: instance.id.clone(),
            org_id: instance.org_id.clone(),
            project: instance.project.clone(),
            host_kind: HOST.to_owned(),
            host_id: instance.host_id.clone(),
            def: instance.def.clone(),
            def_hash: instance.def_hash.clone(),
            revision: instance.revision.clone(),
            snapshot: serde_json::to_value(&start.snapshot).map_err(internal)?,
            state: start.snapshot.state.clone(),
            ceiling: instance.ceiling.clone(),
            principal: instance.principal.clone(),
        },
    )
    .await
    .map_err(unavailable)?;
    let mut instance = machines::lock(conn, &instance.id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| internal("machine instance vanished"))?;
    let mut out = Pumped::default();
    let mut row = row.clone();
    apply_decision(
        deps,
        conn,
        &mut instance,
        &mut row,
        principal,
        &start,
        &mut out,
    )
    .await?;
    if let Some(first) = first {
        deliver_message(conn, &instance, principal, first, Some(key)).await?;
    }
    let more = pump_locked(deps, conn, instance, &mut row).await?;
    out.turns.extend(more.turns);
    Ok(out.turns.into_iter().next())
}

/// The answer to a message the machine accepted without starting a turn:
/// a `conflict` naming the inbox item, so a caller can follow it at
/// `GET /v1/sessions/{id}/machine`.
pub(super) fn held(session: &SessionId, receipt: &Receipt) -> Problem {
    Problem::new(ProblemKind::Conflict)
        .with_detail(format!(
            "session {session} runs a machine that holds this message in its inbox"
        ))
        .with_extra("code", json!("machine_held"))
        .with_extra("inboxItem", json!(receipt.id))
        .with_extra("inboxSeq", json!(receipt.seq))
        .with_extra("duplicate", json!(receipt.duplicate))
}

/// The active machine of a session, if it runs one.
pub(super) async fn instance_of(
    conn: &mut PgConnection,
    session: &str,
) -> Result<Option<InstanceRow>, Problem> {
    machines::get_by_host(conn, HOST, session)
        .await
        .map_err(unavailable)
}

/// Delivers a message from `principal` into a machine's inbox.
pub(super) async fn deliver_message(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    principal: &Principal,
    input: &Value,
    key: Option<&str>,
) -> Result<Receipt, Problem> {
    let (author, trust, sender) = provenance(principal);
    deliver(
        conn,
        instance,
        EventKind::Message,
        None,
        input.clone(),
        author,
        trust,
        Some(sender),
        0,
        key.map(|k| format!("message:{k}")),
    )
    .await
}

/// Delivers one item into a machine's inbox (at most once per `dedupe`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn deliver(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    kind: EventKind,
    name: Option<String>,
    payload: Value,
    author: AuthorKind,
    trust: AgentTrust,
    sender: Option<String>,
    hop: u32,
    dedupe: Option<String>,
) -> Result<Receipt, Problem> {
    machines::deliver(
        conn,
        &instance.id,
        &instance.org_id,
        &NewItem {
            id: ulid::Ulid::generate().to_string(),
            kind: kind.as_str().to_owned(),
            name,
            payload,
            author_kind: author.as_str().to_owned(),
            trust: trust_str(trust).to_owned(),
            sender,
            hop: i32::try_from(hop).unwrap_or(i32::MAX),
            dedupe_key: dedupe,
        },
    )
    .await
    .map_err(unavailable)
}

/// Settles an instance against its pending inbox, in the caller's
/// transaction. Returns the turns its decisions queued.
pub(crate) async fn pump(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    instance_id: &str,
) -> Result<Pumped, Problem> {
    let Some(instance) = machines::lock(conn, instance_id)
        .await
        .map_err(unavailable)?
    else {
        return Ok(Pumped::default());
    };
    if instance.status != "active" {
        machines::clear_pump(conn, &instance.id)
            .await
            .map_err(unavailable)?;
        return Ok(Pumped::default());
    }
    let session: SessionId = instance
        .host_id
        .parse()
        .map_err(|err: daimyo_types::ids::IdError| internal(err))?;
    let mut row = load_row(conn, &session).await?;
    pump_locked(deps, conn, instance, &mut row).await
}

fn to_item(row: &machines::InboxRow) -> Option<InboxItem> {
    Some(InboxItem {
        id: row.id.clone(),
        seq: row.seq,
        kind: EventKind::parse(&row.kind)?,
        name: row.name.clone(),
        payload: row.payload.clone(),
        author_kind: AuthorKind::parse(&row.author_kind)?,
        trust: if row.trust == "external" {
            AgentTrust::External
        } else {
            AgentTrust::Private
        },
        sender: row.sender.clone(),
        hop: u32::try_from(row.hop).unwrap_or(0),
        at: row.created_at,
    })
}

async fn pump_locked(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    mut instance: InstanceRow,
    row: &mut sessions::SessionRow,
) -> Result<Pumped, Problem> {
    let mut out = Pumped::default();
    let def: MachineDef = serde_json::from_value(instance.def.clone()).map_err(internal)?;
    let snap: Snapshot = serde_json::from_value(instance.snapshot.clone()).map_err(internal)?;
    let principal: Principal =
        serde_json::from_value(instance.principal.clone()).map_err(internal)?;
    let ceiling: Capabilities =
        serde_json::from_value(instance.ceiling.clone()).map_err(internal)?;
    let rows = machines::pending(conn, &instance.id, PENDING_LIMIT)
        .await
        .map_err(unavailable)?;
    let full = i64::try_from(rows.len()).unwrap_or(i64::MAX) >= PENDING_LIMIT;
    let items: Vec<InboxItem> = rows.iter().filter_map(to_item).collect();
    let host = HostContext {
        now: Utc::now(),
        ceiling,
    };
    let decisions = match daimyo_machine::settle(&def, &snap, &items, &host, MAX_STEPS) {
        Ok(decisions) => decisions,
        Err(err) => {
            warn!(instance = %instance.id, error = %err, "machine evaluation failed");
            machines::fail(conn, &instance.id, &err)
                .await
                .map_err(unavailable)?;
            return Ok(out);
        }
    };
    let saturated = decisions.len() >= MAX_STEPS;
    for decision in &decisions {
        apply_decision(
            deps,
            conn,
            &mut instance,
            row,
            &principal,
            decision,
            &mut out,
        )
        .await?;
    }
    if full || saturated {
        machines::flag(conn, &instance.id)
            .await
            .map_err(unavailable)?;
    } else if decisions.is_empty() {
        machines::clear_pump(conn, &instance.id)
            .await
            .map_err(unavailable)?;
    }
    Ok(out)
}

fn status_of(snap: &Snapshot) -> &'static str {
    if snap.failure.is_some() {
        "failed"
    } else if snap.completed {
        "completed"
    } else {
        "active"
    }
}

/// Whether the session host applies `effect` in the decision's transaction.
fn in_transaction(effect: &Effect) -> bool {
    matches!(
        effect,
        Effect::RunTurn { .. }
            | Effect::Steer { .. }
            | Effect::Interrupt { .. }
            | Effect::Signal { .. }
            | Effect::Emit { .. }
            | Effect::Alarm { .. }
            | Effect::CancelAlarm { .. }
            | Effect::ExitState { .. }
            | Effect::EnterState { .. }
            | Effect::Completed { .. }
            | Effect::Failed { .. }
    )
}

#[allow(clippy::too_many_arguments)]
async fn apply_decision(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    instance: &mut InstanceRow,
    row: &mut sessions::SessionRow,
    principal: &Principal,
    decision: &Decision,
    out: &mut Pumped,
) -> Result<(), Problem> {
    let mut timers = Vec::new();
    for effect in &decision.effects {
        match effect {
            Effect::Alarm { name, at } => timers.push(TimerChange::Set {
                name: name.clone(),
                kind: "alarm".to_owned(),
                due_at: *at,
                payload: json!({"name": name}),
            }),
            Effect::CancelAlarm { name } => timers.push(TimerChange::Cancel { name: name.clone() }),
            Effect::ExitState { .. } => timers.push(TimerChange::Cancel {
                name: "@timeout".to_owned(),
            }),
            Effect::EnterState {
                state,
                visit,
                timeout_at: Some(at),
                ..
            } => timers.push(TimerChange::Set {
                name: "@timeout".to_owned(),
                kind: "timeout".to_owned(),
                due_at: *at,
                payload: json!({"state": state, "visit": visit}),
            }),
            _ => {}
        }
    }
    let outbox: Vec<(i32, Value)> = decision
        .effects
        .iter()
        .enumerate()
        .filter(|(_, e)| !in_transaction(e))
        .map(|(i, e)| {
            (
                i32::try_from(i).unwrap_or(i32::MAX),
                serde_json::to_value(e).unwrap_or(Value::Null),
            )
        })
        .collect();
    let from_state = if instance.state.is_empty() {
        decision.snapshot.state.clone()
    } else {
        instance.state.clone()
    };
    let commit = machines::Commit {
        expected_version: instance.version,
        snapshot: serde_json::to_value(&decision.snapshot).map_err(internal)?,
        state: decision.snapshot.state.clone(),
        status: status_of(&decision.snapshot).to_owned(),
        from_state,
        handler: decision
            .handler
            .map(|h| i32::try_from(h).unwrap_or(i32::MAX)),
        settled: decision
            .settled
            .iter()
            .map(|s| machines::Settle {
                id: s.id.clone(),
                status: s.status.as_str().to_owned(),
                reason: s.reason.clone(),
            })
            .collect(),
        effects: serde_json::to_value(&decision.effects).map_err(internal)?,
        outbox,
        timers,
        data: decision.snapshot.data.clone(),
        trace: serde_json::to_value(&decision.trace).map_err(internal)?,
        trace_dropped: i32::try_from(decision.trace_dropped).unwrap_or(i32::MAX),
        needs_pump: false,
    };
    let seq = machines::commit(conn, instance, &commit)
        .await
        .map_err(|err| match err {
            daimyo_store::StoreError::StaleState => {
                Problem::new(ProblemKind::Conflict).with_detail("the session machine moved; retry")
            }
            other => unavailable(other),
        })?;
    instance.version += 1;
    instance.journal_seq = seq;
    instance.state = decision.snapshot.state.clone();
    instance.status = commit.status.clone();
    instance.snapshot = commit.snapshot.clone();
    out.decisions += 1;

    for (ordinal, effect) in decision.effects.iter().enumerate() {
        let key = format!("machine:{}:{seq}:{ordinal}", instance.id);
        match effect {
            Effect::RunTurn {
                operation,
                input,
                model,
                reasoning_effort,
                arrival,
                capabilities,
                ..
            } => {
                let operation = match operation.as_deref().map(OperationName::new) {
                    Some(Ok(op)) => Some(op),
                    Some(Err(err)) => {
                        turn_refused(conn, instance, &key, &err.to_string()).await?;
                        continue;
                    }
                    None => None,
                };
                let turn = run_turn(
                    deps,
                    conn,
                    principal,
                    row,
                    input,
                    *arrival,
                    &key,
                    operation.as_ref(),
                    model.as_deref(),
                    reasoning_effort.as_deref(),
                    capabilities,
                )
                .await;
                settle_turn(conn, instance, row, &key, turn, out).await?;
            }
            Effect::Steer { input } | Effect::Interrupt { input } => {
                let arrival = if matches!(effect, Effect::Steer { .. }) {
                    Arrival::Steer
                } else {
                    Arrival::Interrupt
                };
                let def: MachineDef =
                    serde_json::from_value(instance.def.clone()).map_err(internal)?;
                let host = HostContext {
                    now: Utc::now(),
                    ceiling: serde_json::from_value(instance.ceiling.clone()).map_err(internal)?,
                };
                let caps = def
                    .states
                    .get(&decision.snapshot.state)
                    .and_then(|state| {
                        daimyo_machine::eval::state_capabilities(&def, state, &host).ok()
                    })
                    .unwrap_or_default();
                let turn = run_turn(
                    deps, conn, principal, row, input, arrival, &key, None, None, None, &caps,
                )
                .await;
                settle_turn(conn, instance, row, &key, turn, out).await?;
            }
            Effect::Signal {
                to,
                name,
                input,
                hop,
            } => {
                signal(conn, instance, to, name, input, *hop, &key).await?;
            }
            Effect::Emit { name, input } => {
                emit(conn, instance, name, input).await?;
            }
            _ => {}
        }
    }
    Ok(())
}

/// Queues, steers or interrupts with a turn in a savepoint, so a refused
/// turn rolls back alone and the machine hears of it.
#[allow(clippy::too_many_arguments)]
async fn run_turn(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
    input: &Value,
    arrival: Arrival,
    key: &str,
    operation: Option<&OperationName>,
    model: Option<&str>,
    reasoning_effort: Option<&str>,
    capabilities: &Capabilities,
) -> Result<TurnView, Problem> {
    let mut sp = conn.begin().await.map_err(unavailable)?;
    let result = async {
        if arrival == Arrival::Steer {
            let msg = SendMessage {
                input: input.clone(),
                interrupt: false,
                steer: Some(true),
                idempotency_key: key.to_owned(),
                trigger: TriggerKind::Api,
                files: Vec::new(),
                outcome: None,
                model: None,
                reasoning_effort: None,
                grant_scope: None,
                accounting: None,
                assignment: None,
            };
            if let Some(turn) = admit_steer(deps, &mut sp, principal, row, &msg, true).await? {
                return Ok(turn);
            }
            // The turn ended before the steer landed: it becomes the next turn.
        }
        super::queue_turn_inner(
            deps,
            &mut sp,
            principal,
            row,
            input,
            arrival == Arrival::Interrupt,
            key,
            TriggerKind::Api,
            &[],
            None,
            None,
            0,
            model,
            reasoning_effort,
            capabilities.grant_scope.as_deref(),
            None,
            None,
            operation,
        )
        .await
    }
    .await;
    match result {
        Ok(turn) => {
            sp.commit().await.map_err(unavailable)?;
            Ok(turn)
        }
        Err(problem) => {
            sp.rollback().await.map_err(unavailable)?;
            Err(problem)
        }
    }
}

async fn settle_turn(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    row: &mut sessions::SessionRow,
    key: &str,
    turn: Result<TurnView, Problem>,
    out: &mut Pumped,
) -> Result<(), Problem> {
    match turn {
        Ok(turn) => {
            if turn.steer.is_none() {
                machines::set_turn_task(conn, &instance.id, Some(turn.task.id.as_str()))
                    .await
                    .map_err(unavailable)?;
            }
            let session: SessionId = row
                .id
                .parse()
                .map_err(|err: daimyo_types::ids::IdError| internal(err))?;
            *row = load_row(conn, &session).await?;
            out.turns.push(turn);
            Ok(())
        }
        Err(problem) => {
            let detail = problem
                .detail
                .clone()
                .unwrap_or_else(|| format!("{:?}", problem.kind));
            turn_refused(conn, instance, key, &detail).await
        }
    }
}

/// A turn the session refused (budget, admission, a bad operation) ends at
/// once: the machine hears `turnEnded` with outcome `rejected`.
async fn turn_refused(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    key: &str,
    detail: &str,
) -> Result<(), Problem> {
    warn!(instance = %instance.id, %key, detail, "machine turn refused");
    deliver(
        conn,
        instance,
        EventKind::TurnEnded,
        Some("rejected".to_owned()),
        json!({"outcome": "rejected", "error": detail}),
        AuthorKind::Engine,
        AgentTrust::Private,
        None,
        0,
        Some(format!("refused:{key}")),
    )
    .await?;
    Ok(())
}

/// Delivers a machine-to-machine signal. `to` names a session (`session:<id>`
/// or a bare id) in the same org; RLS keeps it there.
async fn signal(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    to: &str,
    name: &str,
    input: &Value,
    hop: u32,
    key: &str,
) -> Result<(), Problem> {
    let target_id = to.strip_prefix("session:").unwrap_or(to);
    let target = if target_id == "self" || target_id == instance.host_id {
        Some(instance.clone())
    } else {
        machines::get_by_host(conn, HOST, target_id)
            .await
            .map_err(unavailable)?
            .filter(|t| t.org_id == instance.org_id)
    };
    let Some(target) = target else {
        warn!(instance = %instance.id, to, "signal target runs no machine");
        return Ok(());
    };
    deliver(
        conn,
        &target,
        EventKind::Signal,
        Some(name.to_owned()),
        input.clone(),
        AuthorKind::Machine,
        AgentTrust::Private,
        Some(format!("session:{}", instance.host_id)),
        hop,
        Some(format!("signal:{key}")),
    )
    .await?;
    Ok(())
}

/// Publishes an observer event on the org's machine subject.
async fn emit(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    name: &str,
    input: &Value,
) -> Result<(), Problem> {
    let event = daimyo_types::events::CloudEvent::new(
        format!("/orgs/{}/projects/{}", instance.org_id, instance.project),
        format!("sessions/{}/machine", instance.host_id),
        "daimyo.machine.v1",
        instance.journal_seq,
        json!({"session": instance.host_id, "state": instance.state, "name": name, "input": input}),
    );
    let subject = format!(
        "daimyo.{}.machines.{}",
        daimyo_types::events::subject_token(&instance.org_id),
        daimyo_types::events::subject_token(&instance.host_id)
    );
    daimyo_store::outbox::insert(
        conn,
        &instance.org_id,
        &subject,
        &serde_json::to_value(event).map_err(internal)?,
    )
    .await
    .map_err(unavailable)?;
    Ok(())
}

/// The fast path of turn completion: feeds `turnEnded` to the machine
/// waiting on `task`, then settles it. The reconcile loop covers a miss.
pub(crate) async fn on_turn_settled(deps: &EngineDeps, task: &daimyo_store::tasks::TaskRow) {
    if task.session_id.is_none() {
        return;
    }
    let result: Result<(), Problem> = async {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let Some(instance_id) = machines::waiting_on(&mut tx, &task.id)
            .await
            .map_err(unavailable)?
        else {
            return Ok(());
        };
        turn_ended(
            deps,
            &mut tx,
            &instance_id,
            &task.id,
            &task.state.to_string(),
            task.result.clone(),
        )
        .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(())
    }
    .await;
    if let Err(problem) = result {
        warn!(task = %task.id, ?problem, "machine turn-end delivery failed");
    }
}

async fn turn_ended(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    instance_id: &str,
    task: &str,
    state: &str,
    result: Option<Value>,
) -> Result<(), Problem> {
    let Some(instance) = machines::lock(conn, instance_id)
        .await
        .map_err(unavailable)?
    else {
        return Ok(());
    };
    if instance.turn_task.as_deref() != Some(task) {
        return Ok(());
    }
    deliver(
        conn,
        &instance,
        EventKind::TurnEnded,
        Some(state.to_owned()),
        json!({"outcome": state, "result": result, "taskId": task}),
        AuthorKind::Engine,
        AgentTrust::Private,
        None,
        0,
        Some(format!("turn:{task}")),
    )
    .await?;
    machines::set_turn_task(conn, instance_id, None)
        .await
        .map_err(unavailable)?;
    pump(deps, conn, instance_id).await?;
    Ok(())
}

/// One pass of the background loop: missed turn ends, due timers, flagged
/// instances and outboxed effects. Returns whether it did anything.
pub async fn tick(deps: &EngineDeps) -> Result<bool, Problem> {
    let mut worked = false;
    // Missed completion hooks.
    let ended = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        machines::ended_turns(&mut conn, 64)
            .await
            .map_err(unavailable)?
    };
    for (instance, _org, task, state, result) in ended {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        turn_ended(deps, &mut tx, &instance, &task, &state, result).await?;
        tx.commit().await.map_err(unavailable)?;
        worked = true;
    }
    // Due alarms and state timeouts.
    {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let due = machines::take_due_timers(&mut tx, Utc::now(), 64)
            .await
            .map_err(unavailable)?;
        for timer in &due {
            let Some(instance) = machines::get(&mut tx, &timer.instance_id)
                .await
                .map_err(unavailable)?
            else {
                continue;
            };
            let (kind, name) = if timer.kind == "timeout" {
                (EventKind::Timeout, None)
            } else {
                (EventKind::Alarm, Some(timer.name.clone()))
            };
            deliver(
                &mut tx,
                &instance,
                kind,
                name,
                timer.payload.clone(),
                AuthorKind::Engine,
                AgentTrust::Private,
                None,
                0,
                Some(format!(
                    "timer:{}:{}",
                    timer.name,
                    timer.due_at.timestamp_micros()
                )),
            )
            .await?;
        }
        worked |= !due.is_empty();
        tx.commit().await.map_err(unavailable)?;
    }
    // Flagged instances, each in its own transaction.
    let flagged = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let ids = machines::needing_pump(&mut tx, 32)
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        ids
    };
    for id in flagged {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        match pump(deps, &mut tx, &id).await {
            Ok(_) => tx.commit().await.map_err(unavailable)?,
            Err(problem) => {
                drop(tx);
                warn!(instance = %id, ?problem, "machine pump failed");
            }
        }
        worked = true;
    }
    // Effects the session host cannot apply.
    {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let effects = machines::claim_effects(&mut tx, None, 64)
            .await
            .map_err(unavailable)?;
        for effect in &effects {
            let outcome = apply_outboxed(deps, &mut tx, effect).await;
            machines::finish_effect(&mut tx, effect.id, outcome, EFFECT_ATTEMPTS)
                .await
                .map_err(unavailable)?;
        }
        worked |= !effects.is_empty();
        tx.commit().await.map_err(unavailable)?;
    }
    Ok(worked)
}

async fn apply_outboxed(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    effect: &machines::EffectRow,
) -> Result<Value, String> {
    let instance = machines::get(conn, &effect.instance_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("machine instance is gone")?;
    if instance.host_kind == HOST {
        let kind = effect
            .effect
            .get("effect")
            .and_then(Value::as_str)
            .unwrap_or("?");
        return Err(format!(
            "{kind} is a swarm effect; a session host cannot apply it"
        ));
    }
    let _ = deps;
    Err("swarm machine effects are applied by the swarm host".to_owned())
}

/// Runs [`tick`] until `shutdown`, backing off while idle.
pub async fn run(deps: Arc<EngineDeps>, shutdown: CancellationToken) {
    let mut idle = Duration::from_millis(250);
    loop {
        let worked = match tick(&deps).await {
            Ok(worked) => worked,
            Err(problem) => {
                warn!(?problem, "machine loop tick failed");
                false
            }
        };
        idle = if worked {
            Duration::from_millis(50)
        } else {
            (idle * 2).min(Duration::from_secs(2))
        };
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(idle) => {}
        }
    }
}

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
    /// Instance id.
    pub instance_id: String,
    /// The session.
    pub session_id: String,
    /// `active`, `completed`, `failed` or `closed`.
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

fn deliverable(kind: &str) -> Result<EventKind, Problem> {
    match kind {
        "message" => Ok(EventKind::Message),
        "signal" => Ok(EventKind::Signal),
        other => Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
            "kind {other:?} cannot be delivered; use message or signal"
        ))),
    }
}

fn no_machine(id: &SessionId) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("session {id} runs no machine"))
}

impl super::Sessions {
    async fn machine_row(
        &self,
        principal: &Principal,
        id: &SessionId,
        action: daimyo_authz::Action,
    ) -> Result<(sessions::SessionRow, InstanceRow), Problem> {
        let (row, caller, instance) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_row(&mut conn, id).await?;
            let caller = crate::admission::caller_context(&mut conn, principal).await;
            let instance = instance_of(&mut conn, &row.id).await?;
            (row, caller, instance)
        };
        super::authorize_session(&self.deps, principal, action, &row, &caller).await?;
        let instance = instance.ok_or_else(|| no_machine(id))?;
        Ok((row, instance))
    }

    /// `GET /v1/sessions/{id}/machine`: the flat read model (#10).
    pub async fn machine(
        &self,
        principal: &Principal,
        id: &SessionId,
    ) -> Result<MachineView, Problem> {
        let (_, instance) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionRead)
            .await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        view(&mut conn, &instance).await
    }

    /// `POST /v1/sessions/{id}/inbox`: delivers a message or signal with the
    /// caller's verified provenance, then settles the machine (#5).
    pub async fn deliver(
        &self,
        principal: &Principal,
        id: &SessionId,
        item: &DeliverItem,
    ) -> Result<Delivered, Problem> {
        let kind = deliverable(&item.kind)?;
        if kind == EventKind::Signal && item.name.as_deref().is_none_or(str::is_empty) {
            return Err(
                Problem::new(ProblemKind::InvalidInput).with_detail("a signal needs a name")
            );
        }
        let (row, instance) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionUse)
            .await?;
        if row.state.is_terminal() {
            return Err(super::closed(id));
        }
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let (author, trust, sender) = provenance(principal);
        let receipt = deliver(
            &mut tx,
            &instance,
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
            pump(&self.deps, &mut tx, &instance.id).await?
        };
        let stored = machines::item(&mut tx, &instance.id, &receipt.id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| internal("inbox item vanished"))?;
        tx.commit().await.map_err(unavailable)?;
        Ok(Delivered {
            item: stored.into(),
            duplicate: receipt.duplicate,
            turn: pumped.turns.into_iter().next(),
        })
    }

    /// `POST /v1/sessions/{id}/machine/explain`: what the machine would do
    /// with its pending inbox plus `probe`, decided by the same kernel and
    /// written nowhere (#10).
    pub async fn explain_machine(
        &self,
        principal: &Principal,
        id: &SessionId,
        probe: Option<&DeliverItem>,
    ) -> Result<Value, Problem> {
        let (_, instance) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionRead)
            .await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let rows = machines::pending(&mut conn, &instance.id, PENDING_LIMIT)
            .await
            .map_err(unavailable)?;
        let mut items: Vec<InboxItem> = rows.iter().filter_map(to_item).collect();
        let probe_id = "probe".to_owned();
        if let Some(probe) = probe {
            let (author_kind, trust, sender) = provenance(principal);
            items.push(InboxItem {
                id: probe_id.clone(),
                seq: items.last().map_or(0, |i| i.seq) + 1,
                kind: deliverable(&probe.kind)?,
                name: probe.name.clone(),
                payload: probe.input.clone(),
                author_kind,
                trust,
                sender: Some(sender),
                hop: 0,
                at: Utc::now(),
            });
        }
        explain(&instance, &items, probe.map(|_| probe_id.as_str()))
    }
}

/// The pure dry run behind [`super::Sessions::explain_machine`].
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

async fn view(conn: &mut PgConnection, instance: &InstanceRow) -> Result<MachineView, Problem> {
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
    Ok(MachineView {
        instance_id: instance.id.clone(),
        session_id: instance.host_id.clone(),
        status: instance.status.clone(),
        state: snap.state.clone(),
        data: snap.data.clone(),
        visit: snap.visit,
        transitions: snap.transitions,
        turn_in_flight: snap.turn_in_flight,
        turn_task: instance.turn_task.clone(),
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
