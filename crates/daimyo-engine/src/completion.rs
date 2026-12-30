//! Terminal settlement: spend, ledger, revocation, archive (§8.4).
//!
//! [`settle_terminal`] runs after the terminal transition commits: it reads
//! the spend of the task's model keys from LiteLLM and records the `ledger`
//! row. A row is final when LiteLLM reports a positive figure for every key
//! the task held, and provisional otherwise: LiteLLM flushes a key's spend
//! after the fact, so a zero reading may be stale (§8.4). A provisional row
//! keeps its model keys live until [`reconcile_provisional`] settles it, so
//! the sweeper can still read them. The step also syncs the task's memory
//! mounts, runs the dream hook (§11c.3), revokes the grants, finishes the
//! backend instance, clears `tasks.backend_handle`, and writes the
//! [`TaskArchive`] record. Every step is idempotent, and the broker sweeper
//! retries whatever did not complete: ledger reconciliation for provisional
//! rows, revocation for unrevoked grants, and finish for terminal tasks that
//! still carry a backend handle.
//!
//! A session turn settles the same way through [`settle_session_terminal`],
//! except the archive record is not written inline: it is held in a
//! [`TerminalArchive`] the supervisor writes ([`TerminalArchive::write`])
//! off the turn's path, so a slow archive store never blocks a turn.

mod background;
pub(crate) use background::{background_session_budget, refresh_background_session_spend};

use std::sync::Arc;

use chrono::{DateTime, Utc};
use daimyo_archive::{ArchivedGrant, ArchivedRevision, Cost, TaskRecord, Timings};
use daimyo_config::CompiledRevision;
use daimyo_store::ledger::{LedgerRow, ProvisionalRow};
use daimyo_store::sessions::{self, SpendReading};
use daimyo_store::swarms;
use daimyo_store::tasks::{self, TaskRow};
use daimyo_types::contract::TaskContext;
use daimyo_types::ids::{AgentName, ProjectName, SessionId, SwarmId, TaskId};
use daimyo_types::task::{FailureReason, TaskState, fit_failure_message};
use daimyo_types::workload::Workload;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use sqlx::postgres::PgConnection;
use tracing::warn;

use crate::deps::EngineDeps;

/// Settles a terminal task: ledger, memory sync, dream hook, revocation,
/// finish, archive (§8.4, §11c.3).
///
/// Failures are logged, never returned: the terminal transition already
/// committed, and the sweeper retries each step independently.
pub async fn settle_terminal(deps: &Arc<EngineDeps>, task: &TaskId) {
    let Some((row, recorded)) = settle_inline(deps, task).await else {
        return;
    };
    write_archive(deps, &row, recorded.and_then(|recorded| recorded.usd)).await;
    observe(deps, &row, recorded);
}

/// Settles a terminal session turn without writing the archive inline
/// (§8.4, §11c.3): the same settlement runs here, the terminal metrics are
/// metered with it, and the archive record comes back held in a
/// [`TerminalArchive`] for the supervisor to write off the turn's path, so a
/// slow archive store never blocks a turn.
///
/// `None` when there is nothing to settle — no row, or it is not terminal —
/// or when no archive store is configured, so there is no record to write.
pub(crate) async fn settle_session_terminal(
    deps: &Arc<EngineDeps>,
    task: &TaskId,
) -> Option<TerminalArchive> {
    let (row, recorded) = settle_inline(deps, task).await?;
    observe(deps, &row, recorded);
    deps.archive.is_some().then_some(TerminalArchive {
        row,
        spend: recorded.and_then(|recorded| recorded.usd),
    })
}

/// A settled terminal task's archive record, held until its writer is off
/// the turn's path (§15.1).
pub(crate) struct TerminalArchive {
    /// The settled row the record is built from at write time.
    row: TaskRow,
    /// The figure the ledger recorded: final, or provisional until the
    /// sweeper settles it.
    spend: Option<f64>,
}

impl TerminalArchive {
    /// Writes the held record to the org bucket.
    pub(crate) async fn write(self, deps: &Arc<EngineDeps>) {
        write_archive(deps, &self.row, self.spend).await;
    }
}

/// The inline half of a terminal settle (§8.4, §11c.3): the ledger record,
/// memory sync, dream hook, revocation, backend finish and sandbox cleanup.
/// Returns the settled row with what its ledger record said, so the caller
/// can archive and meter it. `None` when there is no row or it is not
/// terminal, so there is nothing to archive or meter.
async fn settle_inline(
    deps: &Arc<EngineDeps>,
    task: &TaskId,
) -> Option<(TaskRow, Option<Recorded>)> {
    let row = load_row(deps, task).await?;
    if !row.state.is_terminal() {
        return None;
    }
    let recorded = record_spend(deps, &row).await;
    let compiled = compiled_revision(deps, &row).await;
    // The task's last memory writes reach the store before anything is
    // revoked (§11c.3), and the dream hook fires at that same point, after
    // the sync. Neither may change how the task ends.
    sync_memory(deps, &row, compiled.as_ref()).await;
    if let Some(context) = terminal_context(&row, compiled.as_ref()) {
        crate::memory_dream::on_terminal(deps, &context, row.state).await;
    }
    // A provisional row holds its model keys (see `revoke`).
    let workload = Workload::Task(task.clone());
    revoke(deps, &workload).await;
    finish_backend(deps, &row).await;
    cleanup_workload_sandboxes(deps, &workload).await;
    Some((row, recorded))
}

/// Finishes a task that just reached a terminal state (§8.4, §11.3).
///
/// Settles it, then wakes the workflow that created it: a task a workflow
/// step created must wake its workflow, which reconciles the agent step and
/// advances. The hook is best-effort and ignores failures; the workflow's
/// periodic reconciliation covers a crash that lost it.
pub(crate) async fn finish_task(deps: &Arc<EngineDeps>, row: &TaskRow) {
    if let Ok(task) = row.task_id() {
        settle_terminal(deps, &task).await;
    }
    if trigger_is_workflow(&row.trigger)
        && let Some(hook) = &deps.workflow
    {
        hook.on_task_terminal(&row.id).await;
    }
}

/// Settles the unlaunched calls a transition's cascade flagged (§8.5).
///
/// Pending session turns and admitted tasks have no instance: they end `canceled`
/// at once with the cascade's message. A call that moved on is left to its
/// supervisor, which reads the flag before delivery.
pub(crate) async fn settle_admitted_calls(deps: &Arc<EngineDeps>, calls: &[TaskId]) {
    for call in calls {
        match settle_admitted_call(deps, call).await {
            Ok(Some(row)) => finish_task(deps, &row).await,
            Ok(None) => {}
            Err(err) => {
                warn!(%call, error = %err, "settling an unlaunched call failed; its supervisor will cancel it");
            }
        }
    }
}

/// Cancels one pending/admitted call; `None` when it has moved on.
async fn settle_admitted_call(
    deps: &Arc<EngineDeps>,
    call: &TaskId,
) -> Result<Option<TaskRow>, String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let Some(row) = tasks::get(&mut tx, call)
        .await
        .map_err(|err| err.to_string())?
    else {
        return Ok(None);
    };
    if !matches!(row.state, TaskState::Pending | TaskState::Admitted) {
        return Ok(None);
    }
    let message = tasks::cancel_message(&mut tx, call)
        .await
        .map_err(|err| err.to_string())?
        .unwrap_or_else(|| FailureReason::Canceled.default_message().to_owned());
    let events = crate::events::TaskEvents::new(
        &row.org().map_err(|err| err.to_string())?,
        &ProjectName::new(row.project.clone()).map_err(|err| err.to_string())?,
        &AgentName::new(row.agent.clone()).map_err(|err| err.to_string())?,
        call,
    );
    let patch = tasks::TaskPatch {
        failure_reason: Some(FailureReason::Canceled),
        failure_message: Some(message.clone()),
        ended: true,
        ..tasks::TaskPatch::default()
    };
    let mut event = events.state(TaskState::Canceled, Some(FailureReason::Canceled));
    event.data["message"] = serde_json::Value::String(message);
    let subject = events.state_subject();
    let transitioned = match tasks::transition(
        &mut tx,
        call,
        row.state,
        TaskState::Canceled,
        Some(FailureReason::Canceled),
        patch,
        event,
        &subject,
    )
    .await
    {
        Ok(transitioned) => transitioned,
        // The row moved on since it was read: its supervisor reads the flag.
        Err(daimyo_store::StoreError::StaleState) => return Ok(None),
        Err(err) => return Err(err.to_string()),
    };
    if let Some(owner) = &row.lease_owner {
        tasks::release_lease(&mut tx, call, owner)
            .await
            .map_err(|err| err.to_string())?;
    }
    tx.commit().await.map_err(|err| err.to_string())?;
    Ok(Some(transitioned.task))
}

/// Settles the unlaunched calls a parent left flagged, once its own transition
/// has committed (§8.5). Used where the parent's end is written without a
/// settle of its calls.
pub(crate) async fn settle_flagged_calls(deps: &Arc<EngineDeps>, parent: &TaskId) {
    let Some(row) = load_row(deps, parent).await else {
        return;
    };
    let calls = match deps.store.engine_tx().await {
        Ok(mut tx) => {
            let calls = tasks::flagged_admitted_calls(&mut tx, &row).await;
            let _ = tx.commit().await;
            calls
        }
        Err(err) => Err(err),
    };
    match calls {
        Ok(calls) => settle_admitted_calls(deps, &calls).await,
        Err(err) => warn!(%parent, error = %err, "reading the flagged calls failed"),
    }
}

/// The message of a result that breaks an output schema (§8.6): the first rule
/// it breaks and where, truncated to the failure-message limit. `None` when the
/// result satisfies the schema.
pub(crate) fn schema_failure(
    schema: &serde_json::Value,
    result: &serde_json::Value,
) -> Option<String> {
    let err = jsonschema::validate(schema, result).err()?;
    let at = err.instance_path().to_string();
    let message = if at.is_empty() {
        format!("the result does not match the output schema: {err}")
    } else {
        format!("the result does not match the output schema: {err} at {at}")
    };
    Some(fit_failure_message(&message))
}

/// Releases what a supervisor holds after another writer ended its task.
///
/// The writer that committed the terminal transition settles the task
/// exactly once: ledger, archive and the terminal metrics. A supervisor that
/// finds the task ended under it may have minted grants or started an
/// instance since, so it revokes and finishes again (both idempotent), but it
/// never writes a second archive record or counts the task a second time.
pub(crate) async fn release_superseded(deps: &Arc<EngineDeps>, row: &TaskRow) {
    let Ok(task) = row.task_id() else {
        return;
    };
    // The instance this supervisor may have started since the task ended
    // still gets its last memory writes out before its grants go (§11c.3).
    let compiled = compiled_revision(deps, row).await;
    sync_memory(deps, row, compiled.as_ref()).await;
    let workload = Workload::Task(task);
    revoke(deps, &workload).await;
    finish_backend(deps, row).await;
    cleanup_workload_sandboxes(deps, &workload).await;
}

/// Whether the stored trigger marks the task as created by a workflow step.
///
/// A malformed trigger reads as not-a-workflow child, so the hook never
/// fires for a row whose provenance cannot be established.
fn trigger_is_workflow(trigger: &serde_json::Value) -> bool {
    trigger
        .get("kind")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|kind| kind == "workflow")
}

/// Deletes the workload's sandboxes, idempotently (§10).
///
/// Every terminal path calls this for a task: [`settle_terminal`] after the
/// supervisor's terminal transition, and the broker sweeper's finish closure
/// for tasks the supervisor never settled. A session calls it once, from the
/// close release — not from pod teardown, which also runs when a session goes
/// cold, loses its pod or rewinds. Failures are logged inside the port, never
/// returned: the next sweep retries.
pub async fn cleanup_workload_sandboxes(deps: &EngineDeps, workload: &Workload) {
    let Some(cleaner) = deps.sandbox.clone() else {
        return;
    };
    cleaner.delete_owned_by(workload).await;
}

/// How long past a session's close its objects are left to the close path, on
/// top of [`EngineConfig::snapshot_timeout`](crate::EngineConfig::snapshot_timeout):
/// the close snapshots the workspace before deleting the pod itself.
pub(crate) const SESSION_REAP_MARGIN: chrono::Duration = chrono::Duration::seconds(60);

/// Deletes the labelled task objects no finish will reach; returns how many
/// (§8.4, §9.3).
///
/// The handle-driven finish only sees tasks that recorded a backend handle,
/// so the pod, grants Secret and config ConfigMap of a start that then failed
/// (`failed/start`), or of a server that crashed mid-start, outlived the
/// task. This walks every org's tasks namespace and deletes each object whose
/// `daimyo.shdr.ch/task` label names a terminal task with no handle, or a
/// session closed longer ago than the snapshot timeout plus a margin. Objects
/// of unknown or live ids are left alone. Failures are logged; the next sweep
/// retries.
pub async fn reap_orphan_task_objects(deps: &Arc<EngineDeps>) -> usize {
    let orgs = match deps.store.engine_tx().await {
        Ok(mut tx) => {
            let orgs = daimyo_store::orgs::list(&mut tx).await;
            let _ = tx.commit().await;
            orgs
        }
        Err(err) => Err(err),
    };
    let orgs = match orgs {
        Ok(orgs) => orgs,
        Err(err) => {
            warn!(error = %err, "task object reap skipped: orgs unreadable");
            return 0;
        }
    };
    let mut reaped = 0;
    for row in orgs {
        let Ok(org) = daimyo_types::ids::OrgName::new(row.org_id.clone()) else {
            continue;
        };
        let namespace = daimyo_types::crd::tasks_namespace(&org);
        let objects = match deps.backend.task_objects(&namespace).await {
            Ok(objects) => objects,
            Err(err) => {
                warn!(%namespace, error = %err, "task object reap skipped: objects unlistable");
                continue;
            }
        };
        // A task owns up to three objects; read its row once.
        let mut done = std::collections::HashMap::new();
        for object in objects {
            let owner_done = match done.get(&object.task) {
                Some(owner_done) => *owner_done,
                None => {
                    let owner_done = owner_is_done(deps, &object.task).await;
                    done.insert(object.task.clone(), owner_done);
                    owner_done
                }
            };
            if !owner_done {
                continue;
            }
            if object.kind == daimyo_launcher::TaskObjectKind::VolumeSnapshot {
                let referenced = match deps.store.engine_tx().await {
                    Ok(mut tx) => {
                        match sessions::any_referencing_snapshot(&mut tx, &org, &object.name, None)
                            .await
                        {
                            Ok(referenced) => {
                                let _ = tx.commit().await;
                                referenced
                            }
                            Err(err) => {
                                warn!(
                                    %namespace,
                                    snapshot = %object.name,
                                    error = %err,
                                    "snapshot reference check failed; skipping VolumeSnapshot reap"
                                );
                                true
                            }
                        }
                    }
                    Err(err) => {
                        warn!(
                            %namespace,
                            snapshot = %object.name,
                            error = %err,
                            "opening tx for snapshot reference check failed; skipping VolumeSnapshot reap"
                        );
                        true
                    }
                };
                if referenced {
                    continue;
                }
            }
            match deps.backend.delete_task_object(&namespace, &object).await {
                Ok(()) => reaped += 1,
                Err(err) => {
                    warn!(
                        %namespace,
                        kind = ?object.kind,
                        name = %object.name,
                        error = %err,
                        "task object reap failed"
                    );
                }
            }
        }
    }
    reaped
}

/// Whether the task or session `id` is done with its objects and no other
/// path will delete them.
async fn owner_is_done(deps: &Arc<EngineDeps>, id: &str) -> bool {
    let Ok(mut tx) = deps.store.engine_tx().await else {
        return false;
    };
    if let Ok(task) = id.parse::<TaskId>() {
        match tasks::get(&mut tx, &task).await {
            Ok(Some(row)) => {
                let _ = tx.commit().await;
                // A recorded handle is the finish path's to tear down.
                return row.state.is_terminal() && row.backend_handle.is_none();
            }
            Ok(None) => {}
            Err(err) => {
                warn!(task = %id, error = %err, "pod reap skipped: task unreadable");
                return false;
            }
        }
    }
    let Ok(session) = id.parse::<daimyo_types::ids::SessionId>() else {
        return false;
    };
    let row = match daimyo_store::sessions::get(&mut tx, &session).await {
        Ok(Some(row)) => row,
        Ok(None) => return false,
        Err(err) => {
            warn!(session = %id, error = %err, "pod reap skipped: session unreadable");
            return false;
        }
    };
    let _ = tx.commit().await;
    let grace = chrono::Duration::from_std(deps.cfg.snapshot_timeout)
        .unwrap_or(chrono::Duration::MAX)
        .checked_add(&SESSION_REAP_MARGIN)
        .unwrap_or(chrono::Duration::MAX);
    let closed_at = row.ended_at.unwrap_or(row.updated_at);
    row.state.is_terminal()
        && closed_at
            .checked_add_signed(grace)
            .is_some_and(|deadline| deadline < Utc::now())
}

/// How long a provisional row waits for LiteLLM to report a figure before the
/// sweeper settles it with what it has (§8.4). LiteLLM flushes a key's spend
/// within seconds of its calls, so a figure still missing after this long is
/// not coming. Settling releases the task's model keys.
const PROVISIONAL_HOLD: chrono::Duration = chrono::Duration::minutes(30);

/// What the gateway said about one model key of a task (§9.1).
#[derive(Clone, Copy, Debug, PartialEq)]
enum KeySpend {
    /// The key's spend in USD.
    Reported(f64),
    /// The gateway reports no spend for the key: not flushed yet, or gone.
    Unknown,
    /// The read failed; a later read may still answer.
    Failed,
}

/// What settling a task wrote to `ledger` (§8.4).
#[derive(Clone, Copy, Debug, PartialEq)]
struct Recorded {
    /// The row's USD figure. `None` when no reading was possible at all.
    usd: Option<f64>,
    /// Whether the figure is final. A provisional row waits for the sweeper.
    settled: bool,
}

/// Records the task's spend in `ledger` and reports what it wrote (§8.4).
///
/// The figure is the sum of the gateway's reading for each model key the task
/// holds. A task that never held a model key spent nothing, so its row is
/// final at zero. Otherwise the row is final only when every key reports a
/// positive spend: a zero reading is what LiteLLM shows before it flushes a
/// key's last calls, so it is provisional until [`reconcile_provisional`]
/// reads the key again. A session turn holds no key of its own: its figure is
/// the growth of the session's spend since the previous reading
/// ([`record_turn_spend`]).
async fn record_spend(deps: &Arc<EngineDeps>, row: &TaskRow) -> Option<Recorded> {
    let task = match row.task_id() {
        Ok(task) => task,
        Err(err) => {
            warn!(task_id = %row.id, error = %err, "ledger record skipped: bad task id");
            return None;
        }
    };
    if let Ok(org) = row.org()
        && let Ok(true) = crate::budgets::reconcile_task_budget(deps, &org, &task, true).await
    {
        let latest = match deps.store.engine_conn().await {
            Ok(mut conn) => {
                if let Ok(Some(acct)) =
                    daimyo_store::budgets::get_task_accounting(&mut conn, &task).await
                    && let Some(bid) = acct.budget_id
                {
                    daimyo_store::budgets::latest_task_cost(&mut conn, org.as_str(), &bid, &task)
                        .await
                        .ok()
                        .flatten()
                } else {
                    None
                }
            }
            Err(_) => None,
        };
        let (usd, settled) = match latest {
            Some((_, microusd, is_final)) => (
                Some(daimyo_types::budget::microusd_to_usd_f64(microusd)),
                is_final,
            ),
            None => (Some(0.0), true),
        };
        if let Ok(mut tx) = deps.store.engine_tx().await
            && let Ok(lrow) = ledger_row(row, usd.unwrap_or(0.0), !settled)
        {
            let _ = daimyo_store::ledger::record(&mut tx, &lrow).await;
            let _ = tx.commit().await;
        }
        if row.session_id.is_some() {
            crate::swarm::on_turn_settled(deps, row, usd.unwrap_or(0.0)).await;
            crate::machine_host::on_turn_settled(deps, row).await;
        }
        return Some(Recorded { usd, settled });
    }
    if let Some(session) = row.session_id.as_deref() {
        return match session.parse::<SessionId>() {
            Ok(session) => {
                match background_session_budget(deps, &session).await {
                    Ok(Some(_)) => {
                        if let Err(err) = refresh_background_session_spend(deps, &session).await {
                            warn!(%session, error = %err, "background session spend read failed");
                        }
                        // Spend delta was rolled up atomically inside
                        // `refresh_background_session_spend`; still notify the
                        // swarm lifecycle so quiescence and external replyTo fire.
                        crate::swarm::on_turn_settled(deps, row, 0.0).await;
                        crate::machine_host::on_turn_settled(deps, row).await;
                        // A turn estimate must not become a second bill or exact archive cost.
                        None
                    }
                    Ok(None) => record_turn_spend(deps, row, &task, &session).await,
                    Err(err) => {
                        warn!(%session, error = %err, "session billing mode is unavailable");
                        None
                    }
                }
            }
            Err(err) => {
                warn!(task_id = %task, error = %err, "ledger record skipped: bad session id");
                None
            }
        };
    }
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            warn!(task_id = %task, error = %err, "ledger record skipped: no transaction");
            return None;
        }
    };
    let keys = match model_keys(&mut tx, &task).await {
        Ok(keys) => keys,
        Err(err) => {
            warn!(task_id = %task, error = %err, "ledger record skipped: grants unreadable");
            return None;
        }
    };
    let recorded = if !keys.is_empty() {
        let (usd, settled) = figure(&read_keys(deps, &Workload::Task(task.clone()), &keys).await);
        Recorded { usd, settled }
    } else {
        Recorded {
            usd: Some(0.0),
            settled: true,
        }
    };
    let ledger_row = match ledger_row(row, recorded.usd.unwrap_or(0.0), !recorded.settled) {
        Ok(ledger_row) => ledger_row,
        Err(err) => {
            warn!(task_id = %task, error = %err, "ledger record skipped: bad row");
            return None;
        }
    };
    if let Err(err) = daimyo_store::ledger::record(&mut tx, &ledger_row).await {
        warn!(task_id = %task, error = %err, "ledger record failed");
        return None;
    }
    if let Err(err) = tx.commit().await {
        warn!(task_id = %task, error = %err, "ledger record did not commit");
        return None;
    }
    Some(recorded)
}

/// Records a session turn's spend (§8.4): the growth of the session's
/// cumulative model spend since the previous reading, moved onto this turn.
///
/// The reading is the sum over every unrevoked key of the session. The turn
/// that held the previous reading is superseded now and settles at its figure:
/// the spend after it is this turn's. The turn's own row is final when the
/// reading is final, as for any task. A turn already recorded keeps its figure,
/// so a second settle changes nothing. With no whole reading yet (a key has no
/// figure), the row waits at zero and the next whole reading takes the spend.
async fn record_turn_spend(
    deps: &Arc<EngineDeps>,
    row: &TaskRow,
    task: &TaskId,
    session: &SessionId,
) -> Option<Recorded> {
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            warn!(task_id = %task, error = %err, "ledger record skipped: no transaction");
            return None;
        }
    };
    match daimyo_store::ledger::entry(&mut tx, task.as_str()).await {
        Ok(Some(existing)) => {
            return Some(Recorded {
                usd: existing.usd.to_f64(),
                settled: !existing.provisional,
            });
        }
        Ok(None) => {}
        Err(err) => {
            warn!(task_id = %task, error = %err, "ledger record skipped: row unreadable");
            return None;
        }
    }
    let session_grants = match session_model_grants(&mut tx, session).await {
        Ok(grants) => grants,
        Err(err) => {
            warn!(task_id = %task, error = %err, "ledger record skipped: grants unreadable");
            return None;
        }
    };
    if session_grants.keys.is_empty() && session_grants.has_keyless_model {
        let ledger_row = match ledger_row(row, 0.0, false) {
            Ok(ledger_row) => ledger_row,
            Err(err) => {
                warn!(task_id = %task, error = %err, "ledger record skipped: bad row");
                return None;
            }
        };
        if let Err(err) = daimyo_store::ledger::record(&mut tx, &ledger_row).await {
            warn!(task_id = %task, error = %err, "ledger record failed");
            return None;
        }
        if let Err(err) = tx.commit().await {
            warn!(task_id = %task, error = %err, "ledger record did not commit");
            return None;
        }
        crate::swarm::on_turn_settled(deps, row, 0.0).await;
        crate::machine_host::on_turn_settled(deps, row).await;
        return Some(Recorded {
            usd: Some(0.0),
            settled: true,
        });
    }
    let keys = session_grants.keys;
    let prior = match sessions::spend_reading(&mut tx, session).await {
        Ok(prior) => prior,
        Err(err) => {
            warn!(task_id = %task, error = %err, "ledger record skipped: reading unreadable");
            return None;
        }
    };
    let mut superseded = None;
    let figure = match read_session(deps, &Workload::Task(task.clone()), &keys).await {
        Some(reading) => {
            if let Some(previous) = prior.turn.as_deref() {
                match move_turn(&mut tx, previous, Decimal::ZERO, true).await {
                    Ok(moved) => superseded = moved,
                    Err(err) => {
                        warn!(task_id = %task, error = %err, "ledger record skipped: previous turn unsettled");
                        return None;
                    }
                }
            }
            let delta = (reading.usd - prior.usd).max(Decimal::ZERO);
            let locked_swarm = if delta > Decimal::ZERO {
                match lock_session_swarm(&mut tx, session).await {
                    Ok(swarm) => swarm,
                    Err(err) => {
                        warn!(task_id = %task, error = %err, "ledger record skipped: swarm lock failed");
                        return None;
                    }
                }
            } else {
                None
            };
            let claim = SpendReading {
                usd: reading.usd,
                turn: Some(task.to_string()),
            };
            if let Err(err) = claim_reading(&mut tx, session, prior.usd, &claim).await {
                warn!(task_id = %task, error = %err, "ledger record skipped");
                return None;
            }
            if let Err(err) = add_swarm_spend(&mut tx, locked_swarm.as_ref(), session, delta).await
            {
                warn!(task_id = %task, error = %err, "ledger record skipped: swarm spend rollup failed");
                return None;
            }
            Some((delta, reading.settled))
        }
        None => None,
    };
    let (usd, settled) = figure.unwrap_or((Decimal::ZERO, false));
    let ledger_row = match ledger_row(row, usd.to_f64().unwrap_or(0.0), !settled) {
        Ok(ledger_row) => ledger_row,
        Err(err) => {
            warn!(task_id = %task, error = %err, "ledger record skipped: bad row");
            return None;
        }
    };
    if let Err(err) = daimyo_store::ledger::record(&mut tx, &ledger_row).await {
        warn!(task_id = %task, error = %err, "ledger record failed");
        return None;
    }
    if let Err(err) = tx.commit().await {
        warn!(task_id = %task, error = %err, "ledger record did not commit");
        return None;
    }
    if let Some((previous, metered)) = superseded {
        meter(deps, &previous, metered);
    }
    let settled_usd = figure.map(|(usd, _)| usd.to_f64().unwrap_or(0.0));
    // Spend delta was rolled up atomically inside the `claim_reading` tx above.
    crate::swarm::on_turn_settled(deps, row, 0.0).await;
    crate::machine_host::on_turn_settled(deps, row).await;
    Some(Recorded {
        usd: settled_usd,
        settled,
    })
}

/// Settles provisional ledger rows recorded more than `older_than_minutes`
/// ago (§8.4).
///
/// A row whose task held model keys takes the gateway's reading of each key,
/// and is final once every key reports a figure, zero included: by now LiteLLM
/// has flushed whatever the task spent. A key the gateway no longer knows was
/// deleted or expired, so the row settles with the figure it already has. A
/// failed read waits for the next sweep, unless the row has waited past
/// [`PROVISIONAL_HOLD`]. A row whose task held no key is final at its recorded
/// figure. Settling releases the task's model keys.
pub async fn reconcile_provisional(deps: &Arc<EngineDeps>, older_than_minutes: i64) {
    let now = Utc::now();
    let older_than = now - chrono::Duration::minutes(older_than_minutes);
    let mut conn = match deps.store.engine_conn().await {
        Ok(conn) => conn,
        Err(err) => {
            warn!(error = %err, "provisional reconciliation skipped");
            return;
        }
    };
    let rows = match daimyo_store::ledger::provisional(&mut conn, older_than).await {
        Ok(rows) => rows,
        Err(err) => {
            warn!(error = %err, "provisional reconciliation skipped");
            return;
        }
    };
    drop(conn);
    for stale in rows {
        settle_provisional(deps, stale, now).await;
    }
    reconcile_unsettled_budgets(deps).await;
    if let Err(err) = background::reconcile_closed_session_spend(deps).await {
        warn!(error = %err, "background session reconciliation skipped");
    }
}

/// Reconciles terminal budget-bound tasks that still hold an unsettled
/// reservation leg or a non-final virtual key (§8.5, 1.3).
///
/// Called both by [`reconcile_provisional`] and by the engine's adoption loop
/// so transient gateway read failures never pin reservation legs indefinitely.
pub(crate) async fn reconcile_unsettled_budgets(deps: &Arc<EngineDeps>) {
    let now = Utc::now();
    let tasks = {
        let Ok(mut conn) = deps.store.engine_conn().await else {
            return;
        };
        match daimyo_store::budgets::list_unsettled_terminal_tasks(&mut conn, 64).await {
            Ok(rows) => rows,
            Err(err) => {
                warn!(error = %err, "unsettled budget task scan failed");
                return;
            }
        }
    };
    for (org_str, task_str, ended_at) in tasks {
        let Ok(org) = org_str.parse::<daimyo_types::ids::OrgName>() else {
            continue;
        };
        let Ok(task_id) = task_str.parse::<TaskId>() else {
            continue;
        };
        let overdue = ended_at.is_some_and(|ended| now - ended >= PROVISIONAL_HOLD);
        match crate::budgets::reconcile_task_budget_with_force(deps, &org, &task_id, true, overdue)
            .await
        {
            Ok((true, true)) => {
                // Also mark the mirrored legacy ledger row non-provisional and
                // release any model keys held while provisional.
                if let Ok(mut tx) = deps.store.engine_tx().await {
                    if let Ok(Some(row)) = tasks::get(&mut tx, &task_id).await
                        && let Ok(Some(acct)) =
                            daimyo_store::budgets::get_task_accounting(&mut tx, &task_id).await
                        && let Some(bid) = acct.budget_id
                        && let Ok(Some((_, microusd, true))) =
                            daimyo_store::budgets::latest_task_cost(
                                &mut tx,
                                org.as_str(),
                                &bid,
                                &task_id,
                            )
                            .await
                        && let Ok(lrow) = ledger_row(
                            &row,
                            daimyo_types::budget::microusd_to_usd_f64(microusd),
                            false,
                        )
                    {
                        let _ = daimyo_store::ledger::record(&mut tx, &lrow).await;
                    }
                    let _ = tx.commit().await;
                }
                revoke(deps, &Workload::Task(task_id)).await;
            }
            Ok(_) => {}
            Err(err) => {
                warn!(%task_id, error = ?err, "unsettled budget task reconciliation failed");
            }
        }
    }
}

/// Settles one provisional row; see [`reconcile_provisional`].
async fn settle_provisional(deps: &Arc<EngineDeps>, stale: ProvisionalRow, now: DateTime<Utc>) {
    let row = stale.row;
    let task: TaskId = match row.task_id.parse() {
        Ok(task) => task,
        Err(err) => {
            warn!(task_id = %row.task_id, error = %err, "provisional reconciliation skipped a row");
            return;
        }
    };
    if let Some(session) = load_row(deps, &task)
        .await
        .and_then(|task_row| task_row.session_id)
    {
        match session.parse::<SessionId>() {
            Ok(session) => settle_session_turn(deps, &task, &session, stale.recorded_at, now).await,
            Err(err) => {
                warn!(task_id = %task, error = %err, "provisional reconciliation skipped a row")
            }
        }
        return;
    }
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            warn!(task_id = %task, error = %err, "provisional reconciliation skipped a row");
            return;
        }
    };
    let keys = match model_keys(&mut tx, &task).await {
        Ok(keys) => keys,
        Err(err) => {
            warn!(task_id = %task, error = %err, "provisional reconciliation skipped a row");
            return;
        }
    };
    let _ = tx.commit().await;
    let usd = if keys.is_empty() {
        row.usd.to_f64().unwrap_or(0.0)
    } else {
        let readings = read_keys(deps, &Workload::Task(task.clone()), &keys).await;
        let overdue = now - stale.recorded_at >= PROVISIONAL_HOLD;
        if !overdue && readings.contains(&KeySpend::Failed) {
            return;
        }
        figure(&readings)
            .0
            .unwrap_or_else(|| row.usd.to_f64().unwrap_or(0.0))
    };
    let settled = LedgerRow {
        usd: usd_decimal(usd),
        provisional: false,
        ..row.clone()
    };
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            warn!(task_id = %task, error = %err, "provisional reconciliation skipped a row");
            return;
        }
    };
    if let Err(err) = daimyo_store::ledger::record(&mut tx, &settled).await {
        warn!(task_id = %task, error = %err, "provisional reconciliation failed");
        return;
    }
    if let Err(err) = tx.commit().await {
        warn!(task_id = %task, error = %err, "provisional reconciliation did not commit");
        return;
    }
    deps.metrics.observe_spend(
        settled.org.as_str(),
        settled.project.as_str(),
        &settled.agent,
        usd,
    );
    revoke(deps, &Workload::Task(task.clone())).await;
}

/// Settles a provisional session turn (§8.4).
///
/// The session's latest reader is corrected by the spend that landed since its
/// reading, and is final once that figure is final or it has waited past
/// [`PROVISIONAL_HOLD`]. A final turn still takes a later correction, since the
/// session's keys are what that spend came from. Any other turn was superseded
/// when a later reading took over the session's spend, so it is final at its
/// figure.
async fn settle_session_turn(
    deps: &Arc<EngineDeps>,
    task: &TaskId,
    session: &SessionId,
    recorded_at: DateTime<Utc>,
    now: DateTime<Utc>,
) {
    let (prior, keys) = match session_state(deps, session).await {
        Ok(state) => state,
        Err(err) => {
            warn!(task_id = %task, error = %err, "provisional reconciliation skipped a row");
            return;
        }
    };
    if prior.turn.as_deref() != Some(task.as_str()) {
        finalize_turn(deps, task).await;
        return;
    }
    let overdue = now - recorded_at >= PROVISIONAL_HOLD;
    let Some(reading) = read_session(deps, &Workload::Task(task.clone()), &keys).await else {
        if overdue {
            finalize_turn(deps, task).await;
        }
        return;
    };
    let delta = (reading.usd - prior.usd).max(Decimal::ZERO);
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            warn!(task_id = %task, error = %err, "provisional reconciliation skipped a row");
            return;
        }
    };
    let locked_swarm = if delta > Decimal::ZERO {
        match lock_session_swarm(&mut tx, session).await {
            Ok(swarm) => swarm,
            Err(err) => {
                warn!(task_id = %task, error = %err, "provisional swarm lock failed");
                return;
            }
        }
    } else {
        None
    };
    let moved = match move_turn(&mut tx, task.as_str(), delta, reading.settled || overdue).await {
        Ok(moved) => moved,
        Err(err) => {
            warn!(task_id = %task, error = %err, "provisional reconciliation skipped a row");
            return;
        }
    };
    let Some((before, metered)) = moved else {
        return;
    };
    let claim = SpendReading {
        usd: reading.usd,
        turn: prior.turn,
    };
    if let Err(err) = claim_reading(&mut tx, session, prior.usd, &claim).await {
        warn!(task_id = %task, error = %err, "provisional reconciliation skipped a row");
        return;
    }
    if let Err(err) = add_swarm_spend(&mut tx, locked_swarm.as_ref(), session, delta).await {
        warn!(task_id = %task, error = %err, "provisional swarm spend rollup failed");
        return;
    }
    if let Err(err) = tx.commit().await {
        warn!(task_id = %task, error = %err, "provisional reconciliation did not commit");
        return;
    }
    meter(deps, &before, metered);
}

/// Finalizes a session turn at its figure, for a turn that a later reading
/// superseded or whose session keys are gone (§8.4).
async fn finalize_turn(deps: &EngineDeps, task: &TaskId) {
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            warn!(task_id = %task, error = %err, "provisional reconciliation skipped a row");
            return;
        }
    };
    let moved = match move_turn(&mut tx, task.as_str(), Decimal::ZERO, true).await {
        Ok(moved) => moved,
        Err(err) => {
            warn!(task_id = %task, error = %err, "provisional reconciliation skipped a row");
            return;
        }
    };
    if let Err(err) = tx.commit().await {
        warn!(task_id = %task, error = %err, "provisional reconciliation did not commit");
        return;
    }
    if let Some((before, metered)) = moved {
        meter(deps, &before, metered);
    }
}

/// Attributes the spend since the session's last reading to the turn that took
/// it, before the session's model keys are revoked (§8.4). With `close`, that
/// turn settles: the keys are going, so no later reading can move it. A session
/// whose turns took no reading yet keeps its reading, so the spend waits for
/// the first whole reading.
pub(crate) async fn settle_session_spend(deps: &EngineDeps, session: &SessionId, close: bool) {
    match background_session_budget(deps, session).await {
        Ok(Some(_)) => {
            if let Err(err) =
                background::settle_background_session_spend(deps, session, close).await
            {
                warn!(%session, error = %err, "background session spend settlement failed");
            }
            return;
        }
        Ok(None) => {}
        Err(err) => {
            warn!(%session, error = %err, "session billing mode is unavailable");
            return;
        }
    }
    let grants = Workload::Session(session.clone());
    let (prior, keys) = match session_state(deps, session).await {
        Ok(state) => state,
        Err(err) => {
            warn!(%session, error = %err, "session spend settle skipped");
            return;
        }
    };
    let Some(turn) = prior.turn.clone() else {
        return;
    };
    let Some(reading) = read_session(deps, &grants, &keys).await else {
        warn!(%session, "session spend read failed before revocation; the spend since the last reading is lost");
        return;
    };
    let delta = (reading.usd - prior.usd).max(Decimal::ZERO);
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            warn!(%session, error = %err, "session spend settle skipped");
            return;
        }
    };
    let locked_swarm = if delta > Decimal::ZERO {
        match lock_session_swarm(&mut tx, session).await {
            Ok(swarm) => swarm,
            Err(err) => {
                warn!(%session, error = %err, "session swarm lock failed");
                return;
            }
        }
    } else {
        None
    };
    let moved = match move_turn(&mut tx, &turn, delta, close || reading.settled).await {
        Ok(moved) => moved,
        Err(err) => {
            warn!(%session, error = %err, "session spend settle skipped");
            return;
        }
    };
    let Some((before, metered)) = moved else {
        return;
    };
    let claim = SpendReading {
        usd: reading.usd,
        turn: Some(turn),
    };
    if let Err(err) = claim_reading(&mut tx, session, prior.usd, &claim).await {
        warn!(%session, error = %err, "session spend settle skipped");
        return;
    }
    if let Err(err) = add_swarm_spend(&mut tx, locked_swarm.as_ref(), session, delta).await {
        warn!(%session, error = %err, "session swarm spend rollup failed");
        return;
    }
    if let Err(err) = tx.commit().await {
        warn!(%session, error = %err, "session spend settle did not commit");
        return;
    }
    meter(deps, &before, metered);
}

/// Locks the parent swarm of `session` (if any) BEFORE locking `sessions`,
/// preserving the canonical `swarms -> sessions` lock order used across the
/// swarm engine so concurrent swarm close and spend settlement cannot deadlock.
async fn lock_session_swarm(
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<Option<SwarmId>, String> {
    let Some(row) = sessions::get(conn, session)
        .await
        .map_err(|err| err.to_string())?
    else {
        return Ok(None);
    };
    lock_swarm_id(conn, row.swarm_id.as_deref()).await
}

/// Locks `swarm_id` (if valid and still present) in `swarms`.
pub(super) async fn lock_swarm_id(
    conn: &mut PgConnection,
    swarm_id: Option<&str>,
) -> Result<Option<SwarmId>, String> {
    let Some(swarm_id_str) = swarm_id else {
        return Ok(None);
    };
    let Ok(swarm_id) = SwarmId::new(swarm_id_str) else {
        return Ok(None);
    };
    if swarms::lock(conn, &swarm_id)
        .await
        .map_err(|err| err.to_string())?
        .is_some()
    {
        Ok(Some(swarm_id))
    } else {
        Ok(None)
    }
}

/// Rolls a newly claimed session spend delta into an already-locked parent
/// swarm's `settled_spend_usd` AND its backing `swarm:<id>` `Budget` hierarchy
/// (if budget-backed) inside the same transaction as `claim_reading`.
pub(super) async fn add_swarm_spend(
    conn: &mut PgConnection,
    swarm_id: Option<&SwarmId>,
    session: &SessionId,
    delta: Decimal,
) -> Result<(), String> {
    let Some(swarm_id) = swarm_id else {
        return Ok(());
    };
    let Some(usd) = delta.to_f64() else {
        return Ok(());
    };
    if !usd.is_finite() || usd <= 0.0 {
        return Ok(());
    }
    // The member ledger behind rolling caps and member allocations (#18).
    daimyo_store::swarm_governance::record_spend(conn, swarm_id.as_str(), session.as_str(), usd)
        .await
        .map_err(|err| err.to_string())?;
    if let Some(swarm_row) = swarms::get(conn, swarm_id)
        .await
        .map_err(|err| err.to_string())?
    {
        // Single ledger (review 5.1): budget-backed swarms record settled spend
        // exclusively onto their backing `Budget` resource; pre-migration swarms
        // with no backing `Budget` keep using `swarms.settled_spend_usd`.
        if let Ok(Some((Some(budget_id), _))) =
            daimyo_store::budgets::get_swarm_accounting(conn, swarm_id).await
        {
            if let Ok(delta_micro) = daimyo_types::budget::usd_decimal_to_microusd(delta)
                && delta_micro > 0
            {
                crate::budgets::record_direct_spend_in_tx(
                    conn,
                    &swarm_row.org_id,
                    &budget_id,
                    delta_micro,
                )
                .await?;
            }
        } else {
            swarms::add_settled_spend(conn, swarm_id, usd)
                .await
                .map_err(|err| err.to_string())?;
        }
    }
    Ok(())
}

/// Rebases the session's spend reading after its keys were revoked (§8.4).
///
/// With no key left, the reading returns to zero and no turn holds it, so the
/// next turn starts a new baseline. Otherwise the reading moves to the
/// remaining keys' spend, zero when they have no figure yet: a key minted
/// after the revocation starts from nothing.
pub(crate) async fn rebase_session_spend(deps: &EngineDeps, session: &SessionId) {
    match background_session_budget(deps, session).await {
        Ok(Some(_)) => return, // The provider user total survives key renewal.
        Ok(None) => {}
        Err(err) => {
            warn!(%session, error = %err, "session billing mode is unavailable");
            return;
        }
    }
    let grants = Workload::Session(session.clone());
    let (prior, keys) = match session_state(deps, session).await {
        Ok(state) => state,
        Err(err) => {
            warn!(%session, error = %err, "session spend rebase skipped");
            return;
        }
    };
    // Keys remain but no turn holds the reading: their spend has not been
    // attributed to any turn, so the reading stays and the first turn takes it.
    if !keys.is_empty() && prior.turn.is_none() {
        return;
    }
    let rebased = if keys.is_empty() {
        SpendReading {
            usd: Decimal::ZERO,
            turn: None,
        }
    } else {
        SpendReading {
            usd: read_session(deps, &grants, &keys)
                .await
                .map_or(Decimal::ZERO, |reading| reading.usd),
            turn: prior.turn.clone(),
        }
    };
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            warn!(%session, error = %err, "session spend rebase skipped");
            return;
        }
    };
    if let Err(err) = claim_reading(&mut tx, session, prior.usd, &rebased).await {
        warn!(%session, error = %err, "session spend rebase skipped");
        return;
    }
    if let Err(err) = tx.commit().await {
        warn!(%session, error = %err, "session spend rebase did not commit");
    }
}

/// The session's spend reading and its unrevoked model keys, read in one
/// transaction (§8.4).
async fn session_state(
    deps: &EngineDeps,
    session: &SessionId,
) -> Result<(SpendReading, Vec<String>), String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let keys = session_model_keys(&mut tx, session).await?;
    let prior = sessions::spend_reading(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    Ok((prior, keys))
}

/// Unrevoked model grants held by a session: LiteLLM key IDs plus whether any
/// model grant has no external key (a gateway model grant).
struct SessionModelGrants {
    keys: Vec<String>,
    has_keyless_model: bool,
}

async fn session_model_grants(
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<SessionModelGrants, String> {
    let grants = Workload::Session(session.clone());
    let grants = daimyo_store::grants::list_unrevoked_for(conn, &grants)
        .await
        .map_err(|err| err.to_string())?;
    let mut keys = Vec::new();
    let mut has_keyless_model = false;
    for grant in grants {
        if grant.kind != "model" {
            continue;
        }
        match grant.external_ref {
            Some(key) => keys.push(key),
            None => has_keyless_model = true,
        }
    }
    Ok(SessionModelGrants {
        keys,
        has_keyless_model,
    })
}

/// The LiteLLM key ids of the session's unrevoked model grants (§8.4).
///
/// The session's keys are granted under the session's own id. A revoked key
/// is deleted at the gateway, so only unrevoked keys can be read.
async fn session_model_keys(
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<Vec<String>, String> {
    Ok(session_model_grants(conn, session).await?.keys)
}

/// The session's cumulative model spend across its keys, when every key
/// reports a figure (§8.4). A session without a key, or with a key that has no
/// figure yet, has no reading: it moves nothing, and the next whole reading
/// takes the spend.
struct SessionReading {
    /// The sum of the keys' spend in USD.
    usd: Decimal,
    /// Whether every key reports a positive spend, which makes the figure final.
    settled: bool,
}

async fn read_session(
    deps: &EngineDeps,
    workload: &Workload,
    keys: &[String],
) -> Option<SessionReading> {
    if keys.is_empty() {
        return None;
    }
    let mut usd = Decimal::ZERO;
    let mut settled = true;
    for reading in read_keys(deps, workload, keys).await {
        let KeySpend::Reported(amount) = reading else {
            return None;
        };
        usd += usd_decimal(amount.max(0.0));
        settled &= amount > 0.0;
    }
    Some(SessionReading { usd, settled })
}

/// Claims the session's reading: moves it from `from` to `reading`, or fails
/// when another writer moved it first, so the spend is never counted twice (§8.4).
async fn claim_reading(
    conn: &mut PgConnection,
    session: &SessionId,
    from: Decimal,
    reading: &SpendReading,
) -> Result<(), String> {
    if sessions::set_spend_reading(conn, session, from, reading)
        .await
        .map_err(|err| err.to_string())?
    {
        Ok(())
    } else {
        Err(format!(
            "the spend reading of session {session} moved under the settle"
        ))
    }
}

/// Adds `delta` to a session turn's ledgered spend and settles it when `settle`
/// (§8.4). Returns the row as it stood before, and the spend to meter (§15.4):
/// a row that turns final meters its whole figure, a row already final meters
/// the delta, and a row still provisional meters nothing until it settles.
/// `None` when the turn has no row.
async fn move_turn(
    conn: &mut PgConnection,
    task: &str,
    delta: Decimal,
    settle: bool,
) -> Result<Option<(LedgerRow, Decimal)>, String> {
    let Some(before) = daimyo_store::ledger::entry(conn, task)
        .await
        .map_err(|err| err.to_string())?
    else {
        return Ok(None);
    };
    daimyo_store::ledger::adjust(conn, task, delta, settle)
        .await
        .map_err(|err| err.to_string())?;
    let metered = match (before.provisional, settle) {
        (true, true) => before.usd + delta,
        (true, false) => Decimal::ZERO,
        (false, _) => delta,
    };
    Ok(Some((before, metered.max(Decimal::ZERO))))
}

/// Meters spend a session turn's row settled (§15.4).
fn meter(deps: &EngineDeps, row: &LedgerRow, usd: Decimal) {
    if usd <= Decimal::ZERO {
        return;
    }
    deps.metrics.observe_spend(
        row.org.as_str(),
        row.project.as_str(),
        &row.agent,
        usd.to_f64().unwrap_or(0.0),
    );
}

/// The LiteLLM key ids of the task's model grants, revoked or not (§9.1).
async fn model_keys(conn: &mut PgConnection, task: &TaskId) -> Result<Vec<String>, String> {
    let grants = daimyo_store::grants::list_for(conn, &Workload::Task(task.clone()))
        .await
        .map_err(|err| err.to_string())?;
    Ok(grants
        .into_iter()
        .filter(|grant| grant.kind == "model")
        .filter_map(|grant| grant.external_ref)
        .collect())
}

/// The gateway's reading of each key, in the order given (§8.4).
async fn read_keys(deps: &EngineDeps, workload: &Workload, keys: &[String]) -> Vec<KeySpend> {
    let mut readings = Vec::with_capacity(keys.len());
    for key in keys {
        readings.push(match deps.broker.models().spend(key).await {
            Ok(Some(usd)) => KeySpend::Reported(usd),
            Ok(None) => KeySpend::Unknown,
            Err(err) => {
                warn!(%workload, error = %err, "spend read failed");
                KeySpend::Failed
            }
        });
    }
    readings
}

/// The figure the readings sum to, and whether every key reported a positive
/// spend, which makes the figure final (§8.4).
///
/// The figure is `None` when no key reported at all.
fn figure(readings: &[KeySpend]) -> (Option<f64>, bool) {
    let mut total = None;
    for reading in readings {
        if let KeySpend::Reported(usd) = reading {
            *total.get_or_insert(0.0) += usd.max(0.0);
        }
    }
    let settled = !readings.is_empty()
        && readings
            .iter()
            .all(|reading| matches!(reading, KeySpend::Reported(usd) if *usd > 0.0));
    (total, settled)
}

/// Revokes the workload's grants, idempotently.
///
/// A provisional ledger row holds its model keys: the sweeper must still read
/// them to settle the row ([`reconcile_provisional`]). Every other grant is
/// revoked at once. Only a task has a ledger row, so a session's grants are
/// always revoked outright.
async fn revoke(deps: &Arc<EngineDeps>, workload: &Workload) {
    let Ok(mut tx) = deps.store.engine_tx().await else {
        warn!(%workload, "grant revocation could not start");
        return;
    };
    let held = match workload.task() {
        Some(task) => match daimyo_store::ledger::is_provisional(&mut tx, task.as_str()).await {
            Ok(held) => held,
            Err(err) => {
                warn!(%workload, error = %err, "grant revocation could not read the ledger");
                return;
            }
        },
        None => false,
    };
    let revoked = if held {
        deps.broker.revoke_except_models(&mut tx, workload).await
    } else {
        deps.broker.revoke(&mut tx, workload).await
    };
    if let Err(err) = revoked {
        warn!(%workload, error = %err, "grant revocation failed");
        return;
    }
    if let Err(err) = tx.commit().await {
        warn!(%workload, error = %err, "grant revocation did not commit");
    }
}

/// The compiled revision the task pins, when it can still be read.
async fn compiled_revision(deps: &Arc<EngineDeps>, row: &TaskRow) -> Option<CompiledRevision> {
    let mut tx = deps.store.engine_tx().await.ok()?;
    let stored = daimyo_store::revisions::get(&mut tx, &row.org_id, &row.agent, &row.revision)
        .await
        .ok()??;
    let _ = tx.commit().await;
    serde_json::from_value(stored.compiled).ok()
}
/// Syncs the task's memory mounts before its grants are revoked (§11c.3).
///
/// The pod's last writes must reach the store before the grants that let it
/// write are gone, so every terminal path runs this once before [`revoke`].
/// A task whose pod mounts no memory (`grants.memory` is set at launch
/// exactly when the task holds a store and its mounts resolve) or
/// that never recorded a backend handle is a no-op: there is nothing to sync
/// and no sidecar to ask. Failures are logged and metered inside
/// [`crate::memory::sync_mount`] and never block the revocation.
async fn sync_memory(deps: &Arc<EngineDeps>, row: &TaskRow, compiled: Option<&CompiledRevision>) {
    // Session supervisors sync their shared pod; the turn handle stores only
    // delivery context, never a backend instance.
    if row.session_id.is_some() {
        return;
    }
    let Some(compiled) = compiled else {
        return;
    };
    let Some(handle) = row.backend_handle.clone() else {
        return;
    };
    let Ok(org) = row.org() else {
        warn!(task_id = %row.id, "memory sync skipped: the org is unreadable");
        return;
    };
    let Ok(task) = row.task_id() else {
        warn!(task_id = %row.id, "memory sync skipped: the task id is unreadable");
        return;
    };
    if !crate::memory::holds_memory(deps, &org, &compiled.memory, &Workload::Task(task)).await {
        return;
    }
    crate::memory::sync_mount(deps, &org, &daimyo_launcher::Handle(handle)).await;
}
/// The task context the dream hook sees (§11c.3).
///
/// It is the context the supervisor launched the task with, without its
/// session or resume. A revision row that cannot be read leaves the config
/// version at 0 rather than skipping the hook, which fires once per task.
fn terminal_context(row: &TaskRow, compiled: Option<&CompiledRevision>) -> Option<TaskContext> {
    Some(TaskContext {
        id: row.task_id().ok()?,
        org: row.org().ok()?,
        project: row.project.parse().ok()?,
        agent: row.agent.parse().ok()?,
        revision: row.revision.parse().ok()?,
        config_version: compiled.map_or(0, CompiledRevision::config_version),
        deadline: row.deadline,
        trigger: serde_json::from_value(row.trigger.clone()).ok()?,
        session: None,
        resume: None,
        model: row.model.clone(),
        reasoning_effort: row.reasoning_effort.clone(),
        attribution: std::collections::BTreeMap::new(),
    })
}

/// Finishes the backend instance and clears `tasks.backend_handle`.
///
/// Clearing the handle is what stops the sweeper retrying the finish: a
/// terminal task with no handle is settled, and a finish that failed keeps its
/// handle for the next sweep.
///
/// Deskplane releases are not attempted here: clearing the handle makes the
/// identity eligible, and the independent cleanup worker owns all release
/// retries after teardown.
async fn finish_backend(deps: &Arc<EngineDeps>, row: &TaskRow) {
    let Some(handle_value) = row.backend_handle.clone() else {
        return;
    };
    let Ok(task) = row.task_id() else { return };
    if row.session_id.is_none() {
        let handle = daimyo_launcher::Handle(handle_value);
        if let Err(err) = deps.backend.finish(&handle).await {
            warn!(task_id = %task, error = %err, "backend finish failed");
            return;
        }
    }
    let Ok(mut tx) = deps.store.engine_tx().await else {
        warn!(task_id = %task, "backend handle could not be cleared");
        return;
    };
    if let Err(err) = tasks::clear_backend_handle(&mut tx, &task).await {
        warn!(task_id = %task, error = %err, "backend handle could not be cleared");
        return;
    }
    if daimyo_store::grant_state::get_task(&mut tx, &task)
        .await
        .ok()
        .flatten()
        .is_some_and(|gs| gs.grant_revoked_epoch.is_some())
    {
        let _ = daimyo_store::grant_state::mark_task_drained(&mut tx, &task).await;
    }
    if let Err(err) = tx.commit().await {
        warn!(task_id = %task, error = %err, "backend handle clear did not commit");
    }
}

/// Writes the archive of a task that was filed already ended, such as a turn
/// of an imported session (§11a.2). A task that is gone is skipped.
pub(crate) async fn archive_task(deps: &Arc<EngineDeps>, task: &TaskId) {
    let row = match deps.store.engine_tx().await {
        Ok(mut tx) => tasks::get(&mut tx, task).await.ok().flatten(),
        Err(_) => None,
    };
    if let Some(row) = row {
        write_archive(deps, &row, None).await;
    }
}

/// Writes the task's archive record to the org bucket (§15.1).
async fn write_archive(deps: &Arc<EngineDeps>, row: &TaskRow, spend: Option<f64>) {
    let Some(archive) = deps.archive.clone() else {
        return;
    };
    let Ok(task) = row.task_id() else { return };
    let bucket = match org_bucket(deps, row).await {
        Some(bucket) => bucket,
        None => return,
    };
    let record = match task_record(deps, row, spend).await {
        Some(record) => record,
        None => return,
    };
    let events = task_events(deps, &task).await;
    if let Err(err) = archive.write(&bucket, &record, &events).await {
        warn!(task_id = %task, error = %err, "archive write failed");
    }
}

/// Records the terminal metrics for a settled task (§15.4). Only a final
/// figure is metered when the row settles; a provisional one is metered
/// when the sweeper settles it.
fn observe(deps: &Arc<EngineDeps>, row: &TaskRow, recorded: Option<Recorded>) {
    let spend = recorded
        .filter(|recorded| recorded.settled)
        .and_then(|recorded| recorded.usd);
    let duration = row
        .ended_at
        .unwrap_or_else(Utc::now)
        .signed_duration_since(row.created_at)
        .to_std()
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    let reason = row
        .failure_reason
        .map(|reason| reason.to_string())
        .unwrap_or_else(|| "none".to_owned());
    deps.metrics
        .observe_terminal(crate::metrics::TerminalObservation {
            org: &row.org_id,
            project: &row.project,
            agent: &row.agent,
            state: &row.state.to_string(),
            reason: &reason,
            duration_secs: duration,
            spend_usd: spend,
        });
    // Keep the active-task gauge honest without a separate scan loop: every
    // settlement decrements from a fresh count is expensive, so the gauge is
    // refreshed on read in the metrics handler; here only the counters move.
}

/// Loads one task row.
pub(crate) async fn load_row(deps: &Arc<EngineDeps>, task: &TaskId) -> Option<TaskRow> {
    let mut tx = deps.store.engine_tx().await.ok()?;
    let row = tasks::get(&mut tx, task).await.ok()??;
    let _ = tx.commit().await;
    Some(row)
}

/// The org's archive bucket from its mirrored spec.
async fn org_bucket(deps: &Arc<EngineDeps>, row: &TaskRow) -> Option<String> {
    let mut tx = deps.store.engine_tx().await.ok()?;
    let org_row = daimyo_store::orgs::get(&mut tx, &row.org_id).await.ok()??;
    let _ = tx.commit().await;
    org_row
        .spec
        .get("storage")
        .and_then(|storage| storage.get("bucket"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

/// Builds the archive record for the task.
async fn task_record(
    deps: &Arc<EngineDeps>,
    row: &TaskRow,
    spend: Option<f64>,
) -> Option<TaskRecord> {
    let mut tx = deps.store.engine_tx().await.ok()?;
    let org: daimyo_types::ids::OrgName = row.org_id.parse().ok()?;
    let project: daimyo_types::ids::ProjectName = row.project.parse().ok()?;
    let agent: daimyo_types::ids::AgentName = row.agent.parse().ok()?;
    let operation: daimyo_types::ids::OperationName = row.operation.parse().ok()?;
    let revision_id: daimyo_types::ids::RevisionId = row.revision.parse().ok()?;
    let revision_row =
        daimyo_store::revisions::get(&mut tx, &row.org_id, &row.agent, &row.revision)
            .await
            .ok()??;
    let compiled: daimyo_config::CompiledRevision =
        serde_json::from_value(revision_row.compiled).ok()?;
    let task: TaskId = row.task_id().ok()?;
    let grants = daimyo_store::grants::list_for(&mut tx, &Workload::Task(task.clone()))
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|row| ArchivedGrant::from_row(&row))
        .collect();
    // An outcome's grades and its calls' spend belong to the record of the
    // task the API returned (§6.4); a follow-up's record carries neither.
    let original = crate::outcome::resolved_of(row).is_some_and(|outcome| outcome.caller.is_none());
    let grades = if original {
        daimyo_store::grades::list(&mut tx, &task)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|row| row.grade())
            .collect()
    } else {
        Vec::new()
    };
    let calls_usd = if original {
        daimyo_store::ledger::sum_calls(
            &mut tx,
            &daimyo_types::principal::task_sub(&row.org_id, &row.project, &row.agent, &row.id),
        )
        .await
        .unwrap_or(0.0)
    } else {
        0.0
    };
    let _ = tx.commit().await;
    Some(TaskRecord {
        task,
        org,
        project,
        agent,
        operation,
        state: row.state,
        failure_reason: row.failure_reason,
        revision: ArchivedRevision {
            id: revision_id,
            content_hash: compiled.content_hash,
        },
        config: compiled.config_contents,
        input: row.input.clone(),
        files: serde_json::from_value(row.files.clone()).unwrap_or_default(),
        result: row.result.clone(),
        blocked: row.blocked.clone(),
        grants,
        grades,
        cost: Cost {
            usd: match (spend, calls_usd) {
                (Some(own), extra) => Some(own + extra),
                (None, extra) if extra > 0.0 => Some(extra),
                (None, _) => None,
            },
        },
        timings: Timings {
            created_at: row.created_at,
            ended_at: row.ended_at,
            deadline: row.deadline,
        },
    })
}

/// Every CloudEvent of the task, oldest first.
async fn task_events(
    deps: &Arc<EngineDeps>,
    task: &TaskId,
) -> Vec<daimyo_types::events::CloudEvent> {
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(_) => return Vec::new(),
    };
    let rows = daimyo_store::task_events::list_after(&mut tx, task, None, i64::MAX)
        .await
        .unwrap_or_default();
    let _ = tx.commit().await;
    rows.into_iter().map(|row| row.event).collect()
}

/// A `ledger` row for the task, keyed to the current UTC month.
fn ledger_row(row: &TaskRow, usd: f64, provisional: bool) -> Result<LedgerRow, String> {
    let today = Utc::now().date_naive();
    let month = chrono::NaiveDate::from_ymd_opt(today.year(), today.month(), 1)
        .ok_or_else(|| "the first of a month exists".to_owned())?;
    Ok(LedgerRow {
        org: row
            .org_id
            .parse()
            .map_err(|err: daimyo_types::ids::IdError| err.to_string())?,
        project: row
            .project
            .parse()
            .map_err(|err: daimyo_types::ids::IdError| err.to_string())?,
        agent: row.agent.clone(),
        task_id: row.id.clone(),
        month,
        usd: usd_decimal(usd),
        provisional,
    })
}

/// A USD figure as `numeric(12,6)`, rounded to the micro-cent.
fn usd_decimal(usd: f64) -> Decimal {
    use std::str::FromStr;
    Decimal::from_str(&format!("{usd:.6}")).unwrap_or(Decimal::ZERO)
}

use chrono::Datelike;
