//! The one-transaction pump (#6): settle the pure kernel against the
//! pending inbox under the instance's row lock and apply its decisions.

use chrono::Utc;
use daimyo_machine::eval::{Arrival, Decision, Effect, HostContext, InboxItem, Snapshot};
use daimyo_store::machines::{self, InstanceRow, TimerChange};
use daimyo_types::crd::AgentTrust;
use daimyo_types::ids::OperationName;
use daimyo_types::machine::{AuthorKind, Capabilities, ContextPolicy, EventKind, MachineDef};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection};
use tracing::warn;

use crate::EngineDeps;
use crate::session::unavailable;

use super::*;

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
    if instance.status == "faulted" {
        return Ok(Pumped::default());
    }
    if instance.status != "active" {
        // Nothing evaluates here again: settle what is pending, then rest.
        machines::reject_pending(conn, &instance.id, &format!("machine {}", instance.status))
            .await
            .map_err(unavailable)?;
        machines::clear_pump(conn, &instance.id)
            .await
            .map_err(unavailable)?;
        return Ok(Pumped::default());
    }
    let mut host = load_host(conn, &instance).await?;
    pump_locked(deps, conn, instance, &mut host).await
}

pub(crate) fn to_item(row: &machines::InboxRow) -> Option<InboxItem> {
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

/// Resolves each store wake to the record it names (#25): read now, in the
/// deciding transaction, under the machine's authority and its attachment's
/// field filter, and set as `event.payload.record` (`{version, data}`, or
/// `null` when the machine may no longer read it or the record is gone).
/// The inbox row itself never carries the value.
pub(crate) async fn resolve_wakes(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    instance: &InstanceRow,
    items: &mut [InboxItem],
) -> Result<(), Problem> {
    for item in items.iter_mut().filter(|i| i.kind == EventKind::Store) {
        let named = |field: &str| item.payload[field].as_str().map(str::to_owned);
        let (Some(store), Some(collection), Some(key)) =
            (named("store"), named("collection"), named("key"))
        else {
            continue;
        };
        let record =
            crate::stores::machine_read(deps, conn, instance, &store, &collection, &key).await?;
        item.payload["record"] = record.unwrap_or(Value::Null);
    }
    Ok(())
}

pub(super) async fn pump_locked(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    mut instance: InstanceRow,
    host_row: &mut Host,
) -> Result<Pumped, Problem> {
    if instance.host_kind == "session"
        && daimyo_store::execution::restoring(conn, &instance.host_id)
            .await
            .map_err(unavailable)?
    {
        return Ok(Pumped::default());
    }
    let mut out = Pumped::default();
    let def: MachineDef = serde_json::from_value(instance.def.clone()).map_err(internal)?;
    let mut snap: Snapshot = serde_json::from_value(instance.snapshot.clone()).map_err(internal)?;
    if def.supervised() {
        let expired:bool=sqlx::query_scalar("SELECT coalesce(lifetime_at<=clock_timestamp(),false) FROM machine_instances WHERE id=$1")
            .bind(&instance.id).fetch_one(&mut *conn).await.map_err(unavailable)?;
        if expired {
            daimyo_store::supervision::fault(conn, &instance.id, "lifetime", None)
                .await
                .map_err(unavailable)?;
            return Ok(out);
        }
    }
    snap.world = world(conn, &instance, host_row).await?;
    let principal: Principal =
        serde_json::from_value(instance.principal.clone()).map_err(internal)?;
    let ceiling: Capabilities =
        serde_json::from_value(instance.ceiling.clone()).map_err(internal)?;
    let mut after_seq: i64 = 0;
    let mut skipped_prefix = false;
    let (decisions, full) = loop {
        let rows = machines::pending_after(conn, &instance.id, after_seq, PENDING_LIMIT)
            .await
            .map_err(unavailable)?;
        let full = i64::try_from(rows.len()).unwrap_or(i64::MAX) >= PENDING_LIMIT;
        let last_seq = rows.last().map(|r| r.seq);
        let mut items: Vec<InboxItem> = rows.iter().filter_map(to_item).collect();
        resolve_wakes(deps, conn, &instance, &mut items).await?;
        let host = HostContext {
            now: Utc::now(),
            ceiling: ceiling.clone(),
        };
        let decisions = match daimyo_machine::settle(&def, &snap, &items, &host, MAX_STEPS) {
            Ok(decisions) => decisions,
            Err(err) => {
                warn!(instance = %instance.id, error = %err, "machine evaluation failed");
                if def.supervised() {
                    daimyo_store::supervision::fault(conn, &instance.id, "evaluation", None)
                        .await
                        .map_err(unavailable)?;
                    return Ok(out);
                }
                machines::fail(conn, &instance.id, &err)
                    .await
                    .map_err(unavailable)?;
                cancel_for(conn, &instance.id, "machine_failed").await?;
                return Ok(out);
            }
        };
        if !decisions.is_empty() || !full {
            break (decisions, full);
        }
        let Some(next) = last_seq else {
            break (decisions, false);
        };
        // Older parked items filled this page without producing a decision;
        // advance past them so later runnable events are never starved or
        // livelocked behind PENDING_LIMIT.
        skipped_prefix = true;
        after_seq = next;
    };
    // Consume this wake under the instance lock, before applying any decisions.
    // A grant or other delivery during apply sets a fresh wake. No later
    // decision may erase it. Only a bounded pass needs a follow-up on its own.
    if !decisions.is_empty() && (skipped_prefix || full || decisions.len() >= MAX_STEPS) {
        machines::flag(conn, &instance.id)
            .await
            .map_err(unavailable)?;
    } else {
        machines::clear_pump(conn, &instance.id)
            .await
            .map_err(unavailable)?;
    }
    for decision in &decisions {
        if def.supervised() {
            // A local refusal must not leave a half-applied journal, a turn
            // or a partially mutated snapshot behind. Keep the outer lock.
            let mut step = conn.begin().await.map_err(unavailable)?;
            let mut applied = Pumped::default();
            let result = apply_decision(
                Some(deps),
                &mut step,
                &mut instance,
                host_row,
                &principal,
                decision,
                &mut applied,
            )
            .await;
            if let Err(problem) = result {
                step.rollback().await.map_err(unavailable)?;
                warn!(instance=%instance.id,kind=?problem.kind,"supervised decision rolled back");
                let event = decision
                    .settled
                    .iter()
                    .find(|s| s.status.as_str() == "consumed")
                    .map(|s| s.id.as_str());
                if let Some(event) = event {
                    sqlx::query(
                        "UPDATE machine_inbox SET status='dead_letter',reason='decision application failed',settled_at=now()
                         WHERE instance_id=$1 AND id=$2 AND status='pending'"
                    ).bind(&instance.id).bind(event).execute(&mut *conn).await.map_err(unavailable)?;
                }
                daimyo_store::supervision::fault(conn, &instance.id, "applyDecision", event)
                    .await
                    .map_err(unavailable)?;
                return Ok(out);
            }
            step.commit().await.map_err(unavailable)?;
            out.decisions += applied.decisions;
            out.turns.extend(applied.turns);
            if instance.status == "faulted" {
                return Ok(out);
            }
            continue;
        }
        apply_decision(
            Some(deps),
            conn,
            &mut instance,
            host_row,
            &principal,
            decision,
            &mut out,
        )
        .await?;
    }
    Ok(out)
}

pub(super) fn status_of(snap: &Snapshot) -> &'static str {
    if snap.failure.is_some() {
        "failed"
    } else if snap.completed {
        "completed"
    } else {
        "active"
    }
}

/// Whether the host applies `effect` in the decision's transaction; the
/// rest go to the effects outbox and apply after commit.
pub(super) fn in_transaction(effect: &Effect, host: &Host) -> bool {
    let turns = matches!(host, Host::Session(_));
    match effect {
        Effect::RunTurn { .. } | Effect::Steer { .. } | Effect::Interrupt { .. } => turns,
        Effect::AcquireLease { .. } | Effect::ReleaseLease { .. } => true,
        other => in_transaction_always(other),
    }
}

pub(super) fn in_transaction_always(effect: &Effect) -> bool {
    matches!(
        effect,
        Effect::Signal { .. }
            | Effect::Emit { .. }
            | Effect::Alarm { .. }
            | Effect::CancelAlarm { .. }
            | Effect::ExitState { .. }
            | Effect::EnterState { .. }
            | Effect::Completed { .. }
            | Effect::Failed { .. }
            | Effect::StoreWrite { .. }
    )
}

/// Whether a destination state still needs a pending turn started in the
/// previous state. A bare discard handler (no `to`, `assign`, or `actions`)
/// does not keep the turn.
fn keeps_pending_turn(state: &daimyo_types::machine::StateDef) -> bool {
    state.on.iter().any(|h| {
        h.event.kind == EventKind::TurnEnded
            && (h.to.is_some() || !h.assign.is_empty() || !h.actions.is_empty())
    })
}

/// Cancels every never-started turn requested by `instance` before the current
/// decision using `tasks::request_cancel`, leaving running/started turns intact.
/// Keeps `turn_task` and `snapshot.turnInFlight` consistent with what remains:
/// points `turn_task` at a still-running turn if one exists, keeps `turnInFlight`
/// true when the same decision issues a new turn, and otherwise clears
/// `snapshot.turnInFlight` to `false`.
async fn withdraw_unneeded_turns(
    conn: &mut PgConnection,
    instance: &mut InstanceRow,
    session_id: &str,
    from: &str,
    to: &str,
    decision_issues_turn: bool,
) -> Result<(), Problem> {
    let key_prefix = format!("machine:{}:", instance.id);
    let old_turn_task = instance.turn_task.clone();
    let pending: Vec<String> = sqlx::query_scalar(
        "SELECT t.id
         FROM tasks t
         WHERE t.session_id = $1
           AND t.ended_at IS NULL
           AND t.state = 'pending'
           AND NOT t.cancel_requested
           AND (
               t.id = $2
               OR EXISTS (
                   SELECT 1 FROM idempotency_keys k
                   WHERE k.org_id = t.org_id
                     AND k.resource_id = t.id
                     AND left(k.key, length($3)) = $3
               )
               OR EXISTS (
                   SELECT 1 FROM machine_turn_attempts a
                   WHERE a.task_id = t.id AND a.instance_id = $4
               )
           )
           AND NOT EXISTS (
               SELECT 1 FROM leases l
               WHERE l.holder_task_id = t.id AND l.begun_at IS NOT NULL
           )
         ORDER BY t.created_at, t.id",
    )
    .bind(session_id)
    .bind(old_turn_task.as_deref())
    .bind(&key_prefix)
    .bind(&instance.id)
    .fetch_all(&mut *conn)
    .await
    .map_err(unavailable)?;
    if pending.is_empty() {
        return Ok(());
    }
    let message = format!("withdrawn on state exit {from} -> {to}");
    let mut cleared_pointer = false;
    for task_id in &pending {
        let tid: daimyo_types::ids::TaskId = task_id.parse().map_err(internal)?;
        daimyo_store::tasks::set_cancel_message(conn, &tid, &message)
            .await
            .map_err(unavailable)?;
        daimyo_store::tasks::request_cancel(conn, &tid)
            .await
            .map_err(unavailable)?;
        tracing::info!(
            instance = %instance.id,
            task = %task_id,
            fromState = %from,
            toState = %to,
            "machine turn withdrawn"
        );
        if instance.turn_task.as_deref() == Some(task_id.as_str()) {
            cleared_pointer = true;
        }
    }
    if cleared_pointer {
        let remaining_running: Option<String> = sqlx::query_scalar(
            "SELECT t.id
             FROM tasks t
             WHERE t.session_id = $1
               AND t.ended_at IS NULL
               AND (
                   t.state IN ('admitted', 'starting', 'running')
                   OR EXISTS (
                       SELECT 1 FROM leases l
                       WHERE l.holder_task_id = t.id AND l.begun_at IS NOT NULL
                   )
               )
               AND (
                   t.id = $2
                   OR EXISTS (
                       SELECT 1 FROM idempotency_keys k
                       WHERE k.org_id = t.org_id
                         AND k.resource_id = t.id
                         AND left(k.key, length($3)) = $3
                   )
                   OR EXISTS (
                       SELECT 1 FROM machine_turn_attempts a
                       WHERE a.task_id = t.id AND a.instance_id = $4
                   )
               )
             ORDER BY t.created_at DESC, t.id DESC
             LIMIT 1",
        )
        .bind(session_id)
        .bind(old_turn_task.as_deref())
        .bind(&key_prefix)
        .bind(&instance.id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(unavailable)?;
        if let Some(running_id) = remaining_running {
            machines::set_turn_task(conn, &instance.id, Some(&running_id))
                .await
                .map_err(unavailable)?;
            instance.turn_task = Some(running_id);
        } else {
            machines::set_turn_task(conn, &instance.id, None)
                .await
                .map_err(unavailable)?;
            instance.turn_task = None;
            if !decision_issues_turn {
                sqlx::query(
                    "UPDATE machine_instances
                     SET snapshot = jsonb_set(snapshot, '{turnInFlight}', 'false'::jsonb, true)
                     WHERE id = $1",
                )
                .bind(&instance.id)
                .execute(&mut *conn)
                .await
                .map_err(unavailable)?;
                instance.snapshot["turnInFlight"] = json!(false);
            }
        }
    }
    daimyo_store::log_wake::notify_work(conn, "sessions")
        .await
        .map_err(unavailable)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_decision(
    deps: Option<&EngineDeps>,
    conn: &mut PgConnection,
    instance: &mut InstanceRow,
    host_row: &mut Host,
    principal: &Principal,
    decision: &Decision,
    out: &mut Pumped,
) -> Result<(), Problem> {
    let supervised = instance.def["version"] == 2;
    if supervised && instance.journal_seq == 0 {
        let def: MachineDef = serde_json::from_value(instance.def.clone()).map_err(internal)?;
        if let Some(span) = def.max_lifetime {
            daimyo_store::supervision::lifetime(conn, &instance.id, span.as_secs())
                .await
                .map_err(unavailable)?;
        }
    }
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
        .filter(|(_, e)| !in_transaction(e, host_row))
        .map(|(i, e)| {
            (i32::try_from(i).unwrap_or(i32::MAX), {
                let mut body = serde_json::to_value(e).unwrap_or(Value::Null);
                if supervised {
                    body["visit"] = json!(decision.snapshot.visit);
                }
                body
            })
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
    if supervised
        && let Some(item) = decision
            .settled
            .iter()
            .find(|s| s.status.as_str() == "dead_letter")
    {
        let cause = item
            .cause
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(internal)?;
        daimyo_store::supervision::dead_letter(conn, &instance.id, &item.id, cause.as_ref())
            .await
            .map_err(unavailable)?;
        instance.status = "faulted".into();
        return Ok(());
    }

    let mut extra = Outbox { seq };
    // Withdraw never-started turns requested before this decision when leaving
    // a state visit whose destination does not keep them, or when the machine
    // fails. Runs before the decision's own effects so a turn issued by this
    // decision is never touched.
    if let Host::Session(row) = &*host_row {
        let decision_issues_turn = decision
            .effects
            .iter()
            .any(|e| matches!(e, Effect::RunTurn { .. } | Effect::Interrupt { .. }));
        if let Some((from, to)) = &decision.transition
            && from != to
        {
            let def: MachineDef = serde_json::from_value(instance.def.clone()).map_err(internal)?;
            let keeps = def.states.get(to).is_some_and(keeps_pending_turn);
            if !keeps {
                withdraw_unneeded_turns(conn, instance, &row.id, from, to, decision_issues_turn)
                    .await?;
            }
        } else if decision
            .effects
            .iter()
            .any(|e| matches!(e, Effect::Failed { .. }))
        {
            let from = instance.state.clone();
            withdraw_unneeded_turns(
                conn,
                instance,
                &row.id,
                &from,
                "failed",
                decision_issues_turn,
            )
            .await?;
        }
    }
    // A member session's state change reaches its swarm's machine (#11).
    if let (Host::Session(row), Some((from, to))) = (&*host_row, &decision.transition)
        && let (Some(swarm), Some(alias)) = (&row.swarm_id, &row.swarm_alias)
    {
        let effect = json!({"effect": "memberState", "swarm": swarm, "alias": alias,
                            "sessionId": row.id, "from": from, "to": to});
        extra.push(conn, instance, effect).await?;
    }
    for (ordinal, effect) in decision.effects.iter().enumerate() {
        let key = format!("machine:{}:{seq}:{ordinal}", instance.id);
        // Capture the grant at this action's position, after earlier
        // acquisitions and before any later releases in the same decision.
        if let Effect::Call {
            fence: Some(name), ..
        } = effect
        {
            let token = daimyo_store::leases::active_token(conn, &instance.id, name)
                .await
                .map_err(unavailable)?;
            machines::pin_call_fence(
                conn,
                &instance.id,
                seq,
                i32::try_from(ordinal).map_err(internal)?,
                token,
            )
            .await
            .map_err(unavailable)?;
        }
        if !in_transaction(effect, host_row) {
            continue;
        }
        match effect {
            Effect::AcquireLease {
                name,
                resource,
                mode,
                capacity,
                scope,
                release_on,
                ttl_secs,
            } => {
                let ask = LeaseAsk {
                    name,
                    resource,
                    mode,
                    capacity: *capacity,
                    scope,
                    release_on,
                    ttl_secs: *ttl_secs,
                };
                acquire_lease(conn, instance, host_row, &mut extra, ask).await?;
            }
            Effect::ReleaseLease { name } => {
                release_leases(conn, instance, &mut extra, Some(name), None).await?;
            }
            Effect::ExitState { .. } => {
                release_leases(conn, instance, &mut extra, None, Some("state")).await?;
            }
            Effect::Completed { .. } | Effect::Failed { .. } => {
                release_leases(conn, instance, &mut extra, None, None).await?;
                // The commit above already left `active`: nothing is heard.
                cancel_for(conn, &instance.id, "machine_stopped").await?;
            }
            Effect::RunTurn {
                item,
                retry,
                operation,
                input,
                model,
                reasoning_effort,
                arrival,
                capabilities,
                context,
                require_sandbox_pod_uid,
            } => {
                let (Host::Session(row), Some(deps)) = (&mut *host_row, deps) else {
                    continue;
                };
                let fences = if retry.is_some() {
                    if !retry_authorized(deps, conn, principal, row).await {
                        turn_refused(conn, instance, &key, "session use denied").await?;
                        continue;
                    }
                    let Some(fences) = daimyo_store::leases::turn_fences(conn, &instance.id)
                        .await
                        .map_err(unavailable)?
                    else {
                        turn_refused(conn, instance, &key, "lease expired").await?;
                        continue;
                    };
                    Some(fences)
                } else {
                    None
                };
                let operation = match operation.as_deref().map(OperationName::new) {
                    Some(Ok(op)) => Some(op),
                    Some(Err(err)) => {
                        turn_refused(conn, instance, &key, &err.to_string()).await?;
                        continue;
                    }
                    None => None,
                };
                let withheld = withheld_grants(conn, instance).await?;
                let turn = run_turn(
                    deps,
                    conn,
                    principal,
                    row,
                    input,
                    item.as_deref(),
                    *arrival,
                    &key,
                    operation.as_ref(),
                    model.as_deref(),
                    reasoning_effort.as_deref(),
                    capabilities,
                    withheld,
                    *context,
                    require_sandbox_pod_uid.as_deref(),
                )
                .await;
                if let (Some(policy), Ok(view)) = (retry, &turn)
                    && view.steer.is_none()
                {
                    let request = json!({"state":instance.state,"visit":decision.snapshot.visit,
                       "definition":instance.def_hash,"operation":view.task.operation,
                       "effect":effect,"fences":fences});
                    machines::pin_attempt(
                        conn,
                        &instance.id,
                        view.task.id.as_str(),
                        &key,
                        1,
                        &request,
                        policy,
                    )
                    .await
                    .map_err(unavailable)?;
                }
                settle_turn(conn, instance, row, *arrival, &key, turn, out).await?;
            }
            Effect::Steer { input } | Effect::Interrupt { input } => {
                let (Host::Session(row), Some(deps)) = (&mut *host_row, deps) else {
                    continue;
                };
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
                let withheld = withheld_grants(conn, instance).await?;
                let turn = run_turn(
                    deps,
                    conn,
                    principal,
                    row,
                    input,
                    None,
                    arrival,
                    &key,
                    None,
                    None,
                    None,
                    &caps,
                    withheld,
                    ContextPolicy::Carry,
                    None,
                )
                .await;
                settle_turn(conn, instance, row, arrival, &key, turn, out).await?;
            }
            Effect::Signal {
                to,
                name,
                input,
                hop,
            } => {
                signal(
                    conn, instance, host_row, &mut extra, to, name, input, *hop, &key,
                )
                .await?;
            }
            Effect::Emit { name, input } => {
                emit(conn, instance, name, input).await?;
            }
            Effect::StoreWrite {
                store,
                collection,
                key: record,
                value,
                op,
                fence,
            } => {
                let Some(deps) = deps else { continue };
                let written = store_write(
                    deps,
                    conn,
                    instance,
                    store,
                    collection,
                    record,
                    value,
                    op,
                    fence.as_deref(),
                    &key,
                )
                .await?;
                daimyo_store::execution::record_write(
                    conn,
                    &instance.id,
                    seq,
                    i32::try_from(ordinal).map_err(internal)?,
                    store,
                    written,
                )
                .await
                .map_err(unavailable)?;
            }
            _ => {}
        }
    }
    Ok(())
}
