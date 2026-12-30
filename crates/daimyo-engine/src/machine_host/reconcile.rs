//! The reconcile loop: due timers, stranded inboxes and outboxed
//! effects (alarms, timeouts, retries).

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use daimyo_store::machines;
use daimyo_types::crd::AgentTrust;
use daimyo_types::machine::{AuthorKind, EventKind};
use daimyo_types::problem::Problem;
use serde_json::{Value, json};
use sqlx::{Acquire, PgConnection};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::EngineDeps;
use crate::session::unavailable;
use crate::swarm::BoardRefusal;
use crate::swarm::machine::EffectError;

use super::*;

/// One pass of the background loop: missed turn ends, due timers, flagged
/// instances and outboxed effects. Returns whether it did anything.
pub async fn tick(deps: &Arc<EngineDeps>) -> Result<bool, Problem> {
    tick_at(deps, &mut Default::default()).await
}

async fn tick_at(
    deps: &Arc<EngineDeps>,
    scan: &mut crate::swarm::machine::Scan,
) -> Result<bool, Problem> {
    let mut worked = match crate::session::close_abandoned(deps).await {
        Ok(worked) => worked,
        Err(error) => {
            warn!(?error, "child session shutdown will retry");
            false
        }
    };
    {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        worked |= machines::settle_stops(&mut conn, None)
            .await
            .map_err(unavailable)?;
    }
    {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        worked |= daimyo_store::supervision::sweep(&mut tx)
            .await
            .map_err(unavailable)?;
        worked |= daimyo_store::supervision::publish(&mut tx)
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        let (stalled, dead, unknown): (i64, i64, i64) = sqlx::query_as(
            "SELECT
            (SELECT count(*) FROM machine_instances WHERE status='faulted' OR
              (status='active' AND needs_pump AND updated_at<now()-interval '1 minute')),
            (SELECT count(*) FROM machine_alerts WHERE reason='deadLetter'),
            (SELECT count(*) FROM machine_operations WHERE status='unknown')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(unavailable)?;
        for (label, value) in [
            ("heartbeat_seconds", Utc::now().timestamp()),
            ("stalled", stalled),
            ("dead_letters", dead),
            ("unknown", unknown),
        ] {
            deps.metrics
                .supervision
                .with_label_values(&[label])
                .set(value);
        }
    }
    // Missed completion hooks.
    let ended = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        machines::ended_turns(&mut conn, 64)
            .await
            .map_err(unavailable)?
    };
    for turn in ended {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        turn_ended(deps, &mut tx, &turn).await?;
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
            if instance.status == "faulted" {
                daimyo_store::supervision::alert(
                    &mut tx,
                    &instance.id,
                    "timerElapsed",
                    json!({"name":timer.name,"at":timer.due_at}),
                )
                .await
                .map_err(unavailable)?;
            }
            let mut payload = timer.payload.clone();
            let (kind, name) = if timer.kind == "timeout" {
                let state_name = payload["state"]
                    .as_str()
                    .unwrap_or(instance.state.as_str())
                    .to_owned();
                let matches_visit =
                    state_name == instance.state && payload["visit"] == instance.snapshot["visit"];
                if matches_visit {
                    if let Some(expr) =
                        instance.def["states"][&state_name]["timeout"]["awaitsItem"].as_str()
                        && let Some(item) =
                            daimyo_machine::eval::awaited_item(expr, &instance.snapshot["data"])
                        && daimyo_store::machine_wait::hold_for_item(
                            &mut tx, &instance, timer, &item,
                        )
                        .await
                        .map_err(unavailable)?
                    {
                        continue;
                    }
                    let meta = machines::timeout_meta(&mut tx, &instance)
                        .await
                        .map_err(unavailable)?;
                    let after_secs = serde_json::from_value::<daimyo_types::machine::MachineDef>(
                        instance.def.clone(),
                    )
                    .ok()
                    .and_then(|def| {
                        def.states
                            .get(&state_name)
                            .and_then(|s| s.timeout.as_ref())
                            .map(|t| t.after.as_secs())
                    })
                    .unwrap_or(0);
                    payload["queueWaitSecs"] = json!(meta.queue_wait_secs);
                    if let Some(turn_started) = meta.turn_started {
                        payload["turnStarted"] = json!(turn_started);
                        tracing::info!(
                            instance = %instance.id,
                            state = %state_name,
                            afterSecs = after_secs,
                            queueWaitSecs = meta.queue_wait_secs,
                            turnStarted = turn_started,
                            queued = meta.queued,
                            "machine state timeout fired"
                        );
                    } else {
                        tracing::info!(
                            instance = %instance.id,
                            state = %state_name,
                            afterSecs = after_secs,
                            queueWaitSecs = meta.queue_wait_secs,
                            queued = meta.queued,
                            "machine state timeout fired"
                        );
                    }
                }
                (EventKind::Timeout, None)
            } else {
                (EventKind::Alarm, Some(timer.name.clone()))
            };
            deliver(
                &mut tx,
                &instance,
                kind,
                name,
                payload,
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
    // Overdue machine approvals, and any a stopped machine left open.
    worked |= sweep(deps).await?;
    // Lease auto-heartbeat for live holders; expiry for the rest (#16).
    worked |= sweep_leases(deps).await?;
    // Swarm role pools and deadlock detection (#15, #20).
    worked |= crate::swarm::machine::reconcile(deps, scan).await?;
    // One claim per transaction. A member projection updates swarms.seq.
    // Carrying that lock into a subsequent effect that opens its own swarm
    // transaction makes the reconciler wait on itself. Advance even on a
    // refusal so one bad row cannot exhaust its retry budget in one tick.
    let mut after = 0;
    for _ in 0..64 {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let Some(effect) = machines::claim_next_effect(&mut tx, after)
            .await
            .map_err(unavailable)?
        else {
            tx.commit().await.map_err(unavailable)?;
            break;
        };
        // Roll back partial local writes on error while retaining the claim
        // so even a SQL error can be recorded against this attempt.
        let mut work = tx.begin().await.map_err(unavailable)?;
        let outcome = apply_outboxed(deps, &mut work, &effect).await;
        if outcome.is_ok() {
            work.commit().await.map_err(unavailable)?;
        } else {
            work.rollback().await.map_err(unavailable)?;
        }
        // Receipt, binding, local mutations and final status commit together.
        // A transient refusal has rolled back only the work savepoint.
        // A refused request fails at once; anything else has its retries.
        let attempt_cap = match outcome {
            Err(EffectError::Refused(_)) => effect.attempts + 1,
            _ => EFFECT_ATTEMPTS,
        };
        if outcome.is_ok() || effect.attempts + 1 >= attempt_cap {
            notify_completion(&mut tx, &effect, &outcome).await?;
        }
        let outcome = outcome.map_err(|error| match error {
            EffectError::Failed(error) => error,
            EffectError::Refused(refusal) => format!("refused: {}", refusal.category.as_str()),
        });
        machines::finish_effect(&mut tx, effect.id, outcome, attempt_cap)
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        after = effect.id;
        worked = true;
    }
    worked |= crate::swarm::Swarms::close_completed(deps).await?;
    Ok(worked)
}

/// Only the host's operation receipts are public. Never echo the request,
/// board result, approval form, or an error from a downstream service.
fn public_result(kind: &str, value: &Value) -> Value {
    let fields: &[&str] = match kind {
        "requestBoard" => &["item"],
        "requestBoardMany" => &["items"],
        "settleBoard" => &["item", "status", "already", "acceptedBy"],
        "cancelBoard" => &["item", "mode", "already"],
        "requestApproval" => &["approval", "created"],
        "withdrawApproval" => &["approval", "withdrawn", "reason"],
        "recruit" => &["recruited"],
        "retire" => &["retired", "already"],
        _ => return Value::Null,
    };
    let result = Value::Object(
        fields
            .iter()
            .filter_map(|&key| value.get(key).map(|v| (key.to_owned(), v.clone())))
            .collect(),
    );
    // Even MAX_FANOUT keys of MAX_KEY_LEN plus their IDs fit in 16 KiB.
    if serde_json::to_vec(&result).is_ok_and(|bytes| bytes.len() <= 16 * 1024) {
        result
    } else {
        json!({"truncated":true})
    }
}

async fn notify_completion(
    conn: &mut PgConnection,
    effect: &machines::EffectRow,
    outcome: &Result<Value, EffectError>,
) -> Result<(), Problem> {
    let kind = effect.effect["effect"].as_str().unwrap_or_default();
    let failed_board = outcome.is_err()
        && matches!(
            kind,
            "settleBoard" | "cancelBoard" | "requestBoard" | "requestBoardMany"
        );
    let completion = effect
        .effect
        .get("completion")
        .map(|v| serde_json::from_value::<daimyo_machine::eval::Completion>(v.clone()))
        .transpose()
        .map_err(unavailable)?;
    if !failed_board && completion.is_none() && outcome.is_ok() {
        return Ok(());
    }
    // Serialize the active check with shutdown and inbox delivery.
    let Some(instance) = machines::lock(conn, &effect.instance_id)
        .await
        .map_err(unavailable)?
    else {
        return Ok(());
    };
    if instance.def["version"] == 2 && outcome.is_err() && !failed_board && completion.is_none() {
        deliver(
            conn,
            &instance,
            EventKind::EffectEnded,
            Some(kind.into()),
            json!({"ok":false,"error":"exhausted"}),
            AuthorKind::Engine,
            AgentTrust::Private,
            None,
            0,
            Some(format!("failed:{}", effect.id)),
        )
        .await?;
    }
    // A named board failure can have two receipts, but it is one failure.
    // Prefer the named receipt for v2 unless only the board handler covers
    // the failure. The parent always keeps its separate wake.
    let board_only = if failed_board
        && instance.def["version"] == 2
        && let Some(n) = &completion
    {
        let state: daimyo_types::machine::StateDef =
            serde_json::from_value(instance.def["states"][&instance.state].clone())
                .map_err(unavailable)?;
        use daimyo_machine::validate::handles_failure;
        handles_failure(&state, "board", Some("effectFailed"))
            && !handles_failure(&state, "effectEnded", Some(&n.name))
    } else {
        false
    };
    if failed_board {
        let local = instance.def["version"] != 2 || completion.is_none() || board_only;
        let refusal = match outcome {
            Err(EffectError::Refused(refusal)) => Some(refusal),
            _ => None,
        };
        board_failure(conn, &instance, effect, local, refusal).await?;
    }
    if matches!(instance.status.as_str(), "active" | "faulted")
        && let Some(completion) = completion
    {
        let (result, error) = match outcome {
            Ok(value) => (public_result(kind, value), Value::Null),
            Err(EffectError::Failed(_)) => (
                Value::Null,
                json!({"code":"retries_exhausted","attempts":effect.attempts+1}),
            ),
            Err(EffectError::Refused(refusal)) => (
                Value::Null,
                json!({"code":"refused","attempts":effect.attempts+1,"refusal":refusal}),
            ),
        };
        let mut payload = json!({
            "correlation":completion.correlation,
            "ok":outcome.is_ok(),
            "result":result,
            "error":error,
        });
        if board_only {
            payload["reportedByBoard"] = json!(true);
        }
        if let Some(visit) = effect.effect.get("visit") {
            payload["sourceVisit"] = visit.clone();
        }
        deliver(
            conn,
            &instance,
            EventKind::EffectEnded,
            Some(completion.name),
            payload,
            AuthorKind::Engine,
            completion.trust,
            None,
            completion.hop,
            Some(format!("effect-ended:{}", effect.effect_key())),
        )
        .await?;
    }
    Ok(())
}

/// Publish in the effect settlement transaction. Only a verified member's
/// settlement can wake its parent. Never forward the result or raw error.
async fn board_failure(
    conn: &mut PgConnection,
    instance: &machines::InstanceRow,
    effect: &machines::EffectRow,
    local: bool,
    refusal: Option<&BoardRefusal>,
) -> Result<(), Problem> {
    let parent = if instance.host_kind == "session"
        && effect.effect["effect"] == "settleBoard"
        && let Ok(id) = instance.host_id.parse()
        && let Some(session) = daimyo_store::sessions::get(conn, &id)
            .await
            .map_err(unavailable)?
        && let Some(swarm) = session.swarm_id
        && let Some(controller) = instance_of_host(conn, "swarm", &swarm).await?
        && controller.org_id == instance.org_id
        && controller.status == "active"
    {
        Some(controller)
    } else {
        None
    };
    let item = effect.effect["item"]
        .as_str()
        .and_then(|s| s.parse::<daimyo_types::ids::SwarmItemId>().ok());
    for recipient in local.then_some(instance).into_iter().chain(parent.as_ref()) {
        let mut payload = json!({"effectId":effect.id,"effectKey":effect.effect_key(),
            "effect":effect.effect["effect"],"itemId":item,"item":item,
            "attempts":effect.attempts+1,"reason":"retries_exhausted"});
        if let Some(refusal) = refusal {
            payload["reason"] = json!("refused");
            payload["refusal"] = json!(refusal);
        }
        if recipient.id == instance.id {
            payload["item"] = effect.effect["item"].clone();
            if instance.def["version"] == 2
                && let Some(visit) = effect.effect.get("visit")
            {
                payload["sourceVisit"] = visit.clone();
            }
        }
        deliver(
            conn,
            recipient,
            EventKind::Board,
            Some("effectFailed".into()),
            payload,
            AuthorKind::Engine,
            AgentTrust::Private,
            None,
            0,
            Some(format!("board-effect-failed:{}", effect.id)),
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn apply_outboxed(
    deps: &Arc<EngineDeps>,
    conn: &mut PgConnection,
    effect: &machines::EffectRow,
) -> Result<Value, EffectError> {
    let instance = machines::get(conn, &effect.instance_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("machine instance is gone")?;
    let body = &effect.effect;
    let kind = body.get("effect").and_then(Value::as_str).unwrap_or("?");
    match kind {
        // A delivery to another instance, deferred out of the decision's
        // transaction; the dedupe key keeps a retry from repeating it.
        "deliver" => {
            let target = body["instance"]
                .as_str()
                .ok_or("deliver without instance")?;
            let Some(target) = machines::get(conn, target)
                .await
                .map_err(|e| e.to_string())?
            else {
                return Ok(json!({"skipped": "target is gone"}));
            };
            let receipt = deliver(
                conn,
                &target,
                EventKind::parse(body["kind"].as_str().unwrap_or("signal"))
                    .ok_or("unknown item kind")?,
                body["name"].as_str().map(str::to_owned),
                body["payload"].clone(),
                body["author"]
                    .as_str()
                    .and_then(AuthorKind::parse)
                    .unwrap_or(AuthorKind::Engine),
                AgentTrust::Private,
                body["sender"].as_str().map(str::to_owned),
                u32::try_from(body["hop"].as_u64().unwrap_or(0)).unwrap_or(0),
                body["dedupe"].as_str().map(str::to_owned),
            )
            .await
            .map_err(|p| format!("{p:?}"))?;
            Ok(json!({"item": receipt.id, "duplicate": receipt.duplicate}))
        }
        // INV-APPROVAL-1: opened under the instance lock, once per effect.
        "requestApproval" => Ok(apply_request(conn, effect).await?),
        "withdrawApproval" => Ok(apply_withdrawal(conn, effect).await?),
        "runTurn" | "steer" | "interrupt" => {
            Err(format!("{kind}: a {} has no turns", instance.host_kind).into())
        }
        _ => crate::swarm::machine::apply_effect(deps, conn, &instance, effect).await,
    }
}

/// Renews live holders' leases, expires the rest, promotes their scopes and
/// tells the holders, in one transaction. That transaction holds scope
/// locks and lease rows a pump may wait on, so it only try-locks each
/// holder's instance: when one is busy it gives up whole and the next tick
/// retries. Waiting there closed a lock cycle with a pump that held the
/// instance and waited for the scope (found by the `leases` model).
async fn sweep_leases(deps: &Arc<EngineDeps>) -> Result<bool, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let daimyo_store::leases::LeaseSweep { expired, scopes } =
        daimyo_store::leases::heartbeat_and_expire(&mut tx, Utc::now())
            .await
            .map_err(unavailable)?;
    if expired.is_empty() && scopes.is_empty() {
        tx.commit().await.map_err(unavailable)?;
        return Ok(false);
    }
    for lease in &expired {
        match machines::try_lock(&mut tx, &lease.holder_instance)
            .await
            .map_err(unavailable)?
        {
            machines::TryLock::Locked(holder) => {
                deliver(
                    &mut tx,
                    &holder,
                    EventKind::Lease,
                    Some("expired".to_owned()),
                    lease_item(lease, "expired"),
                    AuthorKind::Engine,
                    AgentTrust::Private,
                    None,
                    0,
                    Some(format!("lease-expired:{}", lease.id)),
                )
                .await?;
            }
            machines::TryLock::Busy => return Ok(false),
            machines::TryLock::Missing => {}
        }
    }
    for (org, kind, scope) in scopes {
        let grants = daimyo_store::leases::promote(&mut tx, &org, &kind, &scope)
            .await
            .map_err(unavailable)?;
        for grant in &grants {
            match machines::try_lock(&mut tx, &grant.holder_instance)
                .await
                .map_err(unavailable)?
            {
                machines::TryLock::Locked(holder) => {
                    deliver(
                        &mut tx,
                        &holder,
                        EventKind::Lease,
                        Some("granted".to_owned()),
                        lease_item(grant, "granted"),
                        AuthorKind::Engine,
                        AgentTrust::Private,
                        None,
                        0,
                        Some(format!(
                            "lease:{}:{}",
                            grant.id,
                            grant.fencing_token.unwrap_or(0)
                        )),
                    )
                    .await?;
                }
                // Dropping `tx` rolls the expiry back too.
                machines::TryLock::Busy => return Ok(false),
                machines::TryLock::Missing => {}
            }
        }
    }
    tx.commit().await.map_err(unavailable)?;
    Ok(true)
}

/// Runs [`tick`] until `shutdown`, backing off while idle.
pub async fn run(deps: Arc<EngineDeps>, shutdown: CancellationToken) {
    let mut scan = Default::default();
    let mut idle = Duration::from_millis(250);
    loop {
        let keep_polling = match tick_at(&deps, &mut scan).await {
            Ok(worked) => worked || scan.has_more(),
            Err(problem) => {
                warn!(?problem, "machine loop tick failed");
                false
            }
        };
        idle = if keep_polling {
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
