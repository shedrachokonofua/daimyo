//! The cron schedule loop (§12.6).
//!
//! One loop per install holds [`LockKey::Schedules`] and races every round
//! against [`AdvisoryLockGuard::lost`], so a dead session stops firing before
//! another replica takes the lock. A slot is recorded in its own committed
//! transaction before its run starts, so a crash or a second replica never
//! starts a second run for one slot; a crash after the record may drop the
//! slot's run, and the missed-slot rule accepts that.
use crate::admission::WorkflowAdmission;
use crate::engine::WorkflowDeps;
use crate::launcher::{CreateTaskRequest, TaskLauncher};
use crate::view::StartWorkflow;
use chrono::{DateTime, Utc};
use daimyo_cron::{Schedule as Cron, jitter_delay, parse_slot_key, slot_key};
use daimyo_expr::{Expr, Scope};
use daimyo_store::schedules::{self, KIND_WORKFLOW, ScheduleRow};
use daimyo_store::{LockKey, Store};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
/// How many due schedules one round fires.
const BATCH: i64 = 32;
/// How often the loop looks for due schedules.
const POLL: Duration = Duration::from_secs(1);
/// How long the loop waits before competing for the lock again.
const RETRY: Duration = Duration::from_secs(5);
/// Why one schedule's fire produced no run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Skip {
    /// The previous fire is still running and overlap is `skip`.
    Overlap,
    /// The schedule was paused when the slot came due: the slot is consumed
    /// unfired and counted as `skipped_paused` (§12.6).
    Paused,
    /// The org's concurrent-task quota refused the run (§8.2).
    Quota,
    /// The declaration or its input could not be evaluated, or the run was
    /// refused.
    Error,
}
/// What one fire did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fire {
    /// A task or workflow run was started.
    Fired,
    /// The slot was consumed without a run.
    Skipped(Skip),
    /// No slot was consumed: the jitter has not elapsed, or the slot was
    /// already taken. A later round decides it.
    Pending,
}
/// One schedule's round: its newest slot's outcome, how many older slots
/// the missed-slot rule dropped alongside it, and how many slots a pause
/// consumed (§12.6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// What the newest due slot did.
    pub fire: Fire,
    /// Older slots between it and the last taken one, which never fire.
    pub missed: u64,
    /// Slots consumed while paused, the newest included; each counts once
    /// as `skipped_paused`.
    pub paused: u64,
}

/// The outcome of a round with nothing to record.
const PENDING: Outcome = Outcome {
    fire: Fire::Pending,
    missed: 0,
    paused: 0,
};
/// Services the schedule loop fires through.
pub struct ScheduleDeps {
    /// Engine pool: the loop spans orgs and filters org_id itself.
    pub store: Store,
    /// Starts the tasks of agent schedules.
    pub tasks: Arc<dyn TaskLauncher>,
    /// Starts the runs of workflow schedules.
    pub workflows: WorkflowAdmission,
    /// Records schedule fires; absent in tests.
    pub metrics: Option<Arc<dyn ScheduleMetrics>>,
}
/// Counts schedule fires (section 12.6).
pub trait ScheduleMetrics: Send + Sync {
    /// Records one slot outcome: `fired`, `skipped_overlap`, `skipped_paused`,
    /// `skipped_quota` or `skipped_error`.
    fn observe(&self, org: &str, kind: &str, result: &str);
    /// Records `count` slots the missed-slot rule dropped; each counts once
    /// as a `skipped_missed` fire and once in the slots-skipped total.
    fn observe_missed(&self, org: &str, kind: &str, count: u64);
    /// Records `count` slots a pause consumed; each counts once as
    /// `skipped_paused`.
    fn observe_paused(&self, org: &str, kind: &str, count: u64);
}
/// Runs the schedule loop until `shutdown`.
///
/// The lock is held only for one round, then released, so a replica that
/// loses its session stops within a round and another takes over.
pub async fn run(deps: Arc<ScheduleDeps>, shutdown: CancellationToken) {
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        let guard = match deps.store.try_advisory_lock(LockKey::Schedules).await {
            Ok(Some(guard)) => guard,
            Ok(None) => {
                sleep_or_shutdown(&shutdown, RETRY).await;
                continue;
            }
            Err(err) => {
                warn!(error = %err, "schedule lock failed");
                sleep_or_shutdown(&shutdown, RETRY).await;
                continue;
            }
        };
        tokio::select! {
            () = guard.lost() => {
                warn!("schedule lock lost; abandoning this round");
                continue;
            }
            () = shutdown.cancelled() => {
                let _ = guard.release().await;
                return;
            }
            fired = fire_due(&deps, Utc::now()) => {
                if let Err(err) = fired {
                    warn!(error = %err, "schedule round failed");
                }
            }
        }
        if guard.release().await.is_err() {
            warn!("releasing the schedule lock failed");
        }
        sleep_or_shutdown(&shutdown, POLL).await;
    }
}
/// Fires every schedule due at `now`.
///
/// # Errors
///
/// Returns the store error when the due schedules cannot be claimed. One
/// schedule that fails to fire is logged and skipped; it does not stop the
/// round.
pub async fn fire_due(deps: &ScheduleDeps, now: DateTime<Utc>) -> Result<usize, String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let due = schedules::claim_due(&mut tx, now, BATCH)
        .await
        .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    let mut fired = 0;
    for schedule in due {
        let outcome = match fire_one(deps, &schedule, now).await {
            Ok(outcome) => outcome,
            Err(err) => {
                warn!(schedule = %schedule.name, error = %err, "schedule fire failed");
                continue;
            }
        };
        if outcome.missed > 0 {
            observe_missed(deps, &schedule, outcome.missed);
        }
        if outcome.paused > 0 {
            observe_paused(deps, &schedule, outcome.paused);
        }
        match outcome.fire {
            Fire::Fired => {
                fired += 1;
                observe(deps, &schedule, "fired");
            }
            // Counted slot by slot with `paused` above.
            Fire::Skipped(Skip::Paused) => {}
            Fire::Skipped(reason) => {
                info!(
                    schedule = %schedule.name, owner = %schedule.owner, ?reason,
                    "schedule slot skipped"
                );
                observe(deps, &schedule, skip_result(reason));
            }
            Fire::Pending => {}
        }
    }
    Ok(fired)
}
/// Records one slot outcome.
fn observe(deps: &ScheduleDeps, schedule: &ScheduleRow, result: &str) {
    if let Some(metrics) = &deps.metrics {
        metrics.observe(&schedule.org_id, &schedule.kind, result);
    }
}
/// Records the slots one fire dropped by the missed-slot rule.
fn observe_missed(deps: &ScheduleDeps, schedule: &ScheduleRow, missed: u64) {
    if let Some(metrics) = &deps.metrics {
        metrics.observe_missed(&schedule.org_id, &schedule.kind, missed);
    }
}

/// Records the slots a pause consumed for one schedule.
fn observe_paused(deps: &ScheduleDeps, schedule: &ScheduleRow, paused: u64) {
    if let Some(metrics) = &deps.metrics {
        metrics.observe_paused(&schedule.org_id, &schedule.kind, paused);
    }
}

/// The metric result of a skipped fire.
fn skip_result(skip: Skip) -> &'static str {
    match skip {
        Skip::Overlap => "skipped_overlap",
        Skip::Paused => "skipped_paused",
        Skip::Quota => "skipped_quota",
        Skip::Error => "skipped_error",
    }
}
/// Fires one due schedule: the newest slot it missed, once.
///
/// The slot is recorded in its own committed transaction before the run
/// starts, so a second replica, a restart, or a crash between the record and
/// the start never begins a second run for it. A crash after the record may
/// drop the slot's run entirely; the missed-slot rule accepts that.
async fn fire_one(
    deps: &ScheduleDeps,
    schedule: &ScheduleRow,
    now: DateTime<Utc>,
) -> Result<Outcome, String> {
    let cron = Cron::parse(&schedule.cron, &schedule.timezone).map_err(|err| err.to_string())?;
    let last = schedule.last_slot.as_deref().and_then(parse_slot_key);
    let Some(due) = cron.due_slot(now, last) else {
        // The newest slot was already taken by an earlier or concurrent
        // round; that round owns the outcome.
        return Ok(PENDING);
    };
    let delay = jitter_delay(
        &identity(schedule),
        due.slot,
        u64::try_from(schedule.jitter_secs).unwrap_or(0),
    );
    // A slot whose jitter has not elapsed waits for a later round. A paused
    // schedule's slots are consumed at once below, so they do not wait.
    if !schedule.paused && due.slot + delay > now {
        return Ok(PENDING);
    }
    let missed = match last {
        Some(_) => due.skipped,
        // Never fired: every slot from `next_fire_at` up to the one being
        // fired was dropped by the missed-slot rule.
        None => cron.slots_in(schedule.next_fire_at, due.slot),
    };
    let slot = slot_key(due.slot);
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let paused = schedules::paused(
        &mut tx,
        &schedule.org_id,
        &schedule.kind,
        &schedule.owner,
        &schedule.name,
    )
    .await
    .map_err(|err| err.to_string())?;
    match paused {
        // The owner was re-applied without this schedule; there is nothing to
        // fire.
        None => return Ok(PENDING),
        // Paused: the slots that passed are consumed unfired, newest included,
        // and counted as `skipped_paused`. The resume recomputes
        // `next_fire_at`, so they never fire later and never count as missed
        // (§12.6).
        Some(true) => {
            let recorded = schedules::record_fire(
                &mut tx,
                &schedule.org_id,
                &schedule.kind,
                &schedule.owner,
                &schedule.name,
                &slot,
                None,
                cron.next_after(due.slot),
            )
            .await
            .map_err(|err| err.to_string())?;
            tx.commit().await.map_err(|err| err.to_string())?;
            return Ok(if recorded {
                Outcome {
                    fire: Fire::Skipped(Skip::Paused),
                    missed: 0,
                    paused: missed + 1,
                }
            } else {
                PENDING
            });
        }
        Some(false) => {}
    }
    // Resumed, or never paused, before the jitter elapsed: a later round
    // decides the slot.
    if due.slot + delay > now {
        return Ok(PENDING);
    }
    let org = OrgName::new(schedule.org_id.clone()).map_err(|err| err.to_string())?;
    let principal = schedule_principal(&org, &schedule.kind, &schedule.owner, &schedule.name)?;
    let overlapping = schedule.overlap == "skip"
        && schedules::previous_active(&mut tx, &schedule.org_id, &schedule.kind, &principal.sub())
            .await
            .map_err(|err| err.to_string())?;
    let recorded = schedules::record_fire(
        &mut tx,
        &schedule.org_id,
        &schedule.kind,
        &schedule.owner,
        &schedule.name,
        &slot,
        None,
        cron.next_after(due.slot),
    )
    .await
    .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    if !recorded {
        return Ok(PENDING);
    }
    if overlapping {
        return Ok(Outcome {
            fire: Fire::Skipped(Skip::Overlap),
            missed,
            paused: 0,
        });
    }
    let run_id = match start_run(deps, schedule, due.slot, &slot).await {
        Ok(run_id) => run_id,
        // A quota refusal consumes the slot like any refused start; the
        // rejected task carries the quota message (§8.2).
        Err(StartError::Quota(message)) => {
            warn!(schedule = %schedule.name, error = %message, "schedule run refused by quota");
            return Ok(Outcome {
                fire: Fire::Skipped(Skip::Quota),
                missed,
                paused: 0,
            });
        }
        Err(StartError::Other(err)) => {
            // The slot is recorded and advances, so one bad slot cannot
            // stall the schedule (§12.6).
            warn!(schedule = %schedule.name, error = %err, "schedule run failed to start");
            return Ok(Outcome {
                fire: Fire::Skipped(Skip::Error),
                missed,
                paused: 0,
            });
        }
    };
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    schedules::attach_run(
        &mut tx,
        &schedule.org_id,
        &schedule.kind,
        &schedule.owner,
        &schedule.name,
        &slot,
        &run_id,
    )
    .await
    .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    Ok(Outcome {
        fire: Fire::Fired,
        missed,
        paused: 0,
    })
}

/// Why a fire's run did not start.
enum StartError {
    /// The org's concurrent-task quota refused the run (§8.2).
    Quota(String),
    /// Any other refusal, or a declaration that cannot start a run.
    Other(String),
}

impl From<String> for StartError {
    fn from(err: String) -> Self {
        Self::Other(err)
    }
}

async fn start_run(
    deps: &ScheduleDeps,
    schedule: &ScheduleRow,
    slot: DateTime<Utc>,
    slot_text: &str,
) -> Result<String, StartError> {
    let org = OrgName::new(schedule.org_id.clone()).map_err(|err| err.to_string())?;
    let project = ProjectName::new(schedule.project.clone()).map_err(|err| err.to_string())?;
    let principal = schedule_principal(&org, &schedule.kind, &schedule.owner, &schedule.name)?;
    let input = evaluate_input(schedule.input.as_deref(), slot)?;
    let key = format!(
        "schedule/{}/{}/{}/{}",
        schedule.kind, schedule.owner, schedule.name, slot_text
    );
    let trigger = TriggerInfo::new(TriggerKind::Schedule, principal.sub());
    if schedule.kind == KIND_WORKFLOW {
        let view = deps
            .workflows
            .start(
                &principal,
                StartWorkflow {
                    org,
                    project,
                    workflow: schedule.owner.clone(),
                    input,
                    idempotency_key: Some(key),
                    trigger,
                },
            )
            .await
            .map_err(start_problem)?;
        Ok(view.id)
    } else {
        let operation = schedule
            .operation
            .clone()
            .ok_or_else(|| format!("agent schedule {} has no operation", schedule.name))?;
        let task = deps
            .tasks
            .start_task(
                &principal,
                CreateTaskRequest {
                    org,
                    project,
                    agent: AgentName::new(schedule.owner.clone()).map_err(|err| err.to_string())?,
                    operation: OperationName::new(operation).map_err(|err| err.to_string())?,
                    input,
                    endpoint: schedule.endpoint.clone(),
                    idempotency_key: key,
                    trigger,
                },
            )
            .await
            .map_err(start_problem)?;
        Ok(task.id.to_string())
    }
}

/// Classifies a refused start: a quota refusal is its own skip result (§12.6).
fn start_problem(err: Problem) -> StartError {
    let message = err.detail.clone().unwrap_or_else(|| err.title.clone());
    if matches!(err.kind, ProblemKind::QuotaExceeded) {
        StartError::Quota(message)
    } else {
        StartError::Other(message)
    }
}
/// The service principal a schedule's runs belong to (§12.6).
pub fn schedule_principal(
    org: &OrgName,
    kind: &str,
    owner: &str,
    name: &str,
) -> Result<Principal, String> {
    Ok(Principal::Service {
        org: org.clone(),
        id: format!("schedule:{org}/{kind}/{owner}/{name}"),
    })
}
/// Evaluates a schedule's CEL input over `{scheduledAt}`.
fn evaluate_input(input: Option<&str>, slot: DateTime<Utc>) -> Result<Value, String> {
    let Some(input) = input else {
        return Ok(json!({}));
    };
    let expr = Expr::compile(input).map_err(|err| err.to_string())?;
    let mut scope = Scope::new();
    scope.add("scheduledAt", json!(slot.to_rfc3339()));
    expr.eval(&scope, "schedule input")
        .map_err(|err| err.to_string())
}
/// The identity jitter is derived from, stable across replicas.
fn identity(schedule: &ScheduleRow) -> String {
    format!(
        "{}/{}/{}/{}",
        schedule.org_id, schedule.kind, schedule.owner, schedule.name
    )
}
/// Waits for `duration` or returns early when `shutdown` is cancelled.
async fn sleep_or_shutdown(shutdown: &CancellationToken, duration: Duration) {
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = tokio::time::sleep(duration) => {}
    }
}
impl ScheduleDeps {
    /// A loop over the workflow engine's store and task launcher.
    pub fn from_workflow(deps: &WorkflowDeps, workflows: WorkflowAdmission) -> Self {
        Self {
            store: deps.store.clone(),
            tasks: deps.tasks.clone(),
            metrics: None,
            workflows,
        }
    }
}
