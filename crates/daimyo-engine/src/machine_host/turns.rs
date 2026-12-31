//! Session effects: the turns, steers and interrupts a decision orders,
//! queued through the same admission as any turn (#3, #7, D9), and the
//! turn-end hook that wakes the machine again.

use daimyo_machine::eval::Arrival;
use daimyo_store::machines::{self, InstanceRow};
use daimyo_store::sessions;
use daimyo_types::crd::AgentTrust;
use daimyo_types::ids::{OperationName, SessionId};
use daimyo_types::machine::{AuthorKind, Capabilities, ContextPolicy, EventKind, MachineDef};
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
use daimyo_types::task::{TaskState, TriggerKind, fit_failure_message};
use serde_json::{Value, json};
use sqlx::{Acquire, PgConnection};
use tracing::warn;

use crate::EngineDeps;
use crate::session::{SendMessage, TurnView, admit_steer, load_row, unavailable};

use super::*;

/// The lease-bound grants (D7) a turn of `instance` may not hold now: bound
/// to some lease in its definition and to none it holds.
pub(super) async fn withheld_grants(
    conn: &mut PgConnection,
    instance: &InstanceRow,
) -> Result<Vec<String>, Problem> {
    let def: MachineDef = serde_json::from_value(instance.def.clone()).map_err(internal)?;
    if daimyo_machine::caps::lease_bound_grants(&def).is_empty() {
        return Ok(Vec::new());
    }
    let held: Vec<String> = daimyo_store::leases::of_instance(conn, &instance.id)
        .await
        .map_err(unavailable)?
        .into_iter()
        .filter(|l| l.status == "held")
        .map(|l| l.holder_name)
        .collect();
    Ok(daimyo_machine::caps::withheld_grants(&def, &held))
}

/// Queues, steers or interrupts with a turn in a savepoint, so a refused
/// turn rolls back alone and the machine hears of it.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_turn(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
    input: &Value,
    item: Option<&str>,
    arrival: Arrival,
    key: &str,
    operation: Option<&OperationName>,
    model: Option<&str>,
    reasoning_effort: Option<&str>,
    capabilities: &Capabilities,
    withheld: Vec<String>,
    context: ContextPolicy,
    require_sandbox_pod_uid: Option<&str>,
) -> Result<TurnView, Problem> {
    let mut sp = conn.begin().await.map_err(unavailable)?;
    let result = async {
        // A turn with its own context (D9) is never steered into the running
        // one: it starts from the conversation its policy leaves.
        if arrival == Arrival::Steer && context == ContextPolicy::Carry {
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
        let turn = crate::session::queue_turn_inner(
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
            Some(&crate::session::MachineTurn {
                caps: capabilities,
                withheld,
                context,
                require_sandbox_pod_uid: require_sandbox_pod_uid.map(str::to_owned),
            }),
        )
        .await?;
        if let Some(item) = item
            && !daimyo_store::machine_wait::link_serving_turn(&mut sp, turn.task.id.as_str(), item)
                .await
                .map_err(unavailable)?
        {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("runTurn.item must be assigned to this swarm member"));
        }
        Ok(turn)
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

pub(super) async fn settle_turn(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    row: &mut sessions::SessionRow,
    arrival: Arrival,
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
            // A refused steer while the main turn is still running must never
            // emit `turnEnded` — doing so tears down the active state and
            // orphans the real turn.
            if arrival == Arrival::Steer && instance.turn_task.is_some() {
                warn!(
                    instance = %instance.id,
                    %key,
                    turn_task = ?instance.turn_task,
                    detail,
                    "machine steer refused while main turn is active; keeping active turn"
                );
                return Ok(());
            }
            turn_refused(conn, instance, key, &detail).await
        }
    }
}

/// A turn the session refused (budget, admission, a bad operation) ends at
/// once: the machine hears `turnEnded` with outcome `rejected`.
pub(super) async fn turn_refused(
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
        let turn = machines::EndedTurn {
            instance: instance_id,
            task: task.id.clone(),
            state: task.state.to_string(),
            result: task.result.clone(),
            failure_reason: task.failure_reason.map(|reason| reason.to_string()),
            failure_message: task.failure_message.clone(),
        };
        turn_ended(deps, &mut tx, &turn).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(())
    }
    .await;
    if let Err(problem) = result {
        warn!(task = %task.id, ?problem, "machine turn-end delivery failed");
    }
}

/// Why a turn did not succeed, for its `turnEnded` event: `<reason>: <message>`,
/// or whichever of the two the task has. `None` for a turn that succeeded.
///
/// Machines pass this on to prompts, boards and other services, so secrets are
/// taken out here: a stored message is only cleaned when the API reads it.
fn turn_error(turn: &machines::EndedTurn) -> Option<String> {
    if turn.state == TaskState::Succeeded.to_string() {
        return None;
    }
    let message = turn.failure_message.as_deref().map(|message| {
        let message = crate::redact::failure_message(message);
        fit_failure_message(&crate::recall_scrub::scrub_secrets(&message))
    });
    if let Some(message) = message.as_deref()
        && message.starts_with("sandbox_replaced:")
    {
        return Some(message.to_owned());
    }
    match (turn.failure_reason.as_deref(), message) {
        (Some(reason), Some(message)) => Some(format!("{reason}: {message}")),
        (reason, message) => message.or_else(|| reason.map(str::to_owned)),
    }
}

/// Feeds `turnEnded` to the machine that waits on `turn` and clears its turn.
///
/// A turn that did not succeed carries `error`. The field is left out
/// otherwise, never null, because a machine may pin a schema for the event.
pub(super) async fn turn_ended(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    turn: &machines::EndedTurn,
) -> Result<(), Problem> {
    let machines::EndedTurn {
        instance: instance_id,
        task,
        state,
        result,
        ..
    } = turn;
    let (task, state) = (task.as_str(), state.as_str());
    let Some(instance) = machines::lock(conn, instance_id)
        .await
        .map_err(unavailable)?
    else {
        return Ok(());
    };
    if !matches!(instance.status.as_str(), "active" | "faulted")
        || instance.turn_task.as_deref() != Some(task)
    {
        return Ok(());
    }
    // Apply any unstarted queue wait before delivering turnEnded or pumping.
    if let Some(moved) = machines::apply_unstarted_queue_wait(conn, instance_id, task)
        .await
        .map_err(unavailable)?
        && let Some(new_due_at) = moved.due_at
        && moved.waited_secs > 0
    {
        tracing::info!(
            instance = %instance.id,
            state = %moved.state,
            waitedSecs = moved.waited_secs,
            dueAt = %new_due_at,
            "machine state deadline moved"
        );
    }
    if instance.status == "active"
        && state == "failed"
        && retry_launch(deps, conn, &instance, task).await?
    {
        return Ok(());
    }
    let mut payload = json!({"outcome": state, "result": result, "taskId": task});
    if let Some(error) = turn_error(turn) {
        payload["error"] = json!(error);
    }
    if let Some(queue) = machines::task_queue_info(conn, task)
        .await
        .map_err(unavailable)?
    {
        payload["queue"] = json!({
            "started": queue.started,
            "waitedSecs": queue.waited_secs,
        });
    }
    deliver(
        conn,
        &instance,
        EventKind::TurnEnded,
        Some(state.to_owned()),
        payload,
        AuthorKind::Engine,
        AgentTrust::Private,
        None,
        0,
        Some(format!("turn:{task}")),
    )
    .await?;
    if matches!(state, "canceled" | "timed_out" | "lost") {
        machines::cancel_dispatch(conn, &instance.id, Some(task))
            .await
            .map_err(unavailable)?;
    }
    machines::record_visit_turn_started(conn, instance_id, task)
        .await
        .map_err(unavailable)?;
    machines::set_turn_task(conn, instance_id, None)
        .await
        .map_err(unavailable)?;
    let mut extra = Outbox {
        seq: instance.journal_seq,
    };
    release_leases(conn, &instance, &mut extra, None, Some("turn")).await?;
    pump(deps, conn, instance_id).await?;
    Ok(())
}

/// Both the settlement hook and recovery own the machine row here. Keep the
/// old task pointer until the next admission and its receipt commit together.
/// False lets the normal final turnEnded path settle the original failure.
async fn retry_launch(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    instance: &InstanceRow,
    task: &str,
) -> Result<bool, Problem> {
    use daimyo_machine::eval::{Effect, HostContext, state_capabilities};
    let Some((due, request, key, attempt)) = machines::launch_retry(conn, task)
        .await
        .map_err(unavailable)?
    else {
        return Ok(false);
    };
    if request["state"] != instance.state
        || request["visit"] != instance.snapshot["visit"]
        || request["definition"] != instance.def_hash
        || request["fences"].is_null()
    {
        return Ok(false);
    }
    if !due {
        return Ok(true);
    }
    let Effect::RunTurn {
        item,
        retry: Some(policy),
        input,
        model,
        reasoning_effort,
        context,
        capabilities,
        require_sandbox_pod_uid,
        ..
    } = serde_json::from_value(request["effect"].clone()).map_err(internal)?
    else {
        return Ok(false);
    };
    let op: OperationName =
        serde_json::from_value(request["operation"].clone()).map_err(internal)?;
    let def: MachineDef = serde_json::from_value(instance.def.clone()).map_err(internal)?;
    let host = HostContext {
        now: chrono::Utc::now(),
        ceiling: serde_json::from_value(instance.ceiling.clone()).map_err(internal)?,
    };
    let Some(state) = def.states.get(&instance.state) else {
        return Ok(false);
    };
    let next = attempt as u32 + 1;
    if !policy.valid()
        || next > policy.attempts
        || state_capabilities(&def, state, &host).as_ref() != Ok(&capabilities)
        || !daimyo_machine::caps::allows(&capabilities.operations, op.as_str())
    {
        return Ok(false);
    }
    let session: SessionId = instance.host_id.parse().map_err(internal)?;
    sessions::lock_state(conn, &session)
        .await
        .map_err(unavailable)?;
    let row = load_row(conn, &session).await?;
    let principal: Principal =
        serde_json::from_value(instance.principal.clone()).map_err(internal)?;
    if !retry_authorized(deps, conn, &principal, &row).await
        || !machines::latest_turn(conn, task)
            .await
            .map_err(unavailable)?
    {
        return Ok(false);
    }
    let withheld = withheld_grants(conn, instance).await?;
    if daimyo_store::leases::turn_fences(conn, &instance.id)
        .await
        .map_err(unavailable)?
        .as_ref()
        != Some(&request["fences"])
    {
        return Ok(false);
    }
    let retry_key = format!("{key}:attempt:{next}");
    let Ok(turn) = run_turn(
        deps,
        conn,
        &principal,
        &row,
        &input,
        item.as_deref(),
        Arrival::Queue,
        &retry_key,
        Some(&op),
        model.as_deref(),
        reasoning_effort.as_deref(),
        &capabilities,
        withheld,
        context,
        require_sandbox_pod_uid.as_deref(),
    )
    .await
    else {
        return Ok(false);
    };
    let id = turn.task.id.as_str();
    machines::pin_attempt(conn, &instance.id, id, &key, next, &request, &policy)
        .await
        .map_err(unavailable)?;
    machines::set_turn_task(conn, &instance.id, Some(id))
        .await
        .map_err(unavailable)?;
    tracing::info!(instance=%instance.id,task=id,attempt=next,"machine launch retried");
    Ok(true)
}

/// Re-evaluate current session policy for every retryable admission.
pub(super) async fn retry_authorized(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
) -> bool {
    let caller = crate::admission::caller_context(conn, principal).await;
    !row.state.is_terminal()
        && row.expires_at > chrono::Utc::now()
        && crate::session::authorize_session_row(
            deps,
            principal,
            daimyo_authz::Action::SessionUse,
            row,
            &caller,
        )
        .await
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turn(state: &str, reason: Option<&str>, message: Option<&str>) -> machines::EndedTurn {
        machines::EndedTurn {
            instance: "i".to_owned(),
            task: "t".to_owned(),
            state: state.to_owned(),
            result: None,
            failure_reason: reason.map(str::to_owned),
            failure_message: message.map(str::to_owned),
        }
    }

    #[test]
    fn a_turn_that_did_not_succeed_says_what_its_task_knows() {
        let error = |state, reason, message| turn_error(&turn(state, reason, message));
        assert_eq!(
            error("lost", Some("lost"), Some("the pod disappeared")).as_deref(),
            Some("lost: the pod disappeared")
        );
        assert_eq!(
            error("timed_out", Some("timeout"), None).as_deref(),
            Some("timeout")
        );
        assert_eq!(error("failed", None, Some("no")).as_deref(), Some("no"));
        assert_eq!(error("failed", None, None), None);
        assert_eq!(error("succeeded", None, Some("ignored")), None);
    }

    #[test]
    fn an_error_carries_no_secrets() {
        let message = "sk-live0123456789 refused; Authorization: Bearer abcdef0123456789abcdef; \
                       password=hunter2hunter2";
        let error = turn_error(&turn("failed", Some("agent_error"), Some(message))).unwrap();
        for secret in ["live0123456789", "abcdef0123456789", "hunter2"] {
            assert!(!error.contains(secret), "{error}");
        }
    }

    #[test]
    fn a_sandbox_replaced_error_keeps_its_prefix_without_the_task_reason() {
        let message = "sandbox_replaced: expected pod old-uid, observed new-uid";
        for reason in ["failed_start", "agent_error"] {
            assert_eq!(
                turn_error(&turn("failed", Some(reason), Some(message))).as_deref(),
                Some(message)
            );
        }
    }
}
