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
use daimyo_types::task::TriggerKind;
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
    arrival: Arrival,
    key: &str,
    operation: Option<&OperationName>,
    model: Option<&str>,
    reasoning_effort: Option<&str>,
    capabilities: &Capabilities,
    withheld: Vec<String>,
    context: ContextPolicy,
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
        crate::session::queue_turn_inner(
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
            }),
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

pub(super) async fn settle_turn(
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

pub(super) async fn turn_ended(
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
    if matches!(state, "canceled" | "timed_out" | "lost") {
        machines::cancel_dispatch(conn, &instance.id, Some(task))
            .await
            .map_err(unavailable)?;
    }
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
