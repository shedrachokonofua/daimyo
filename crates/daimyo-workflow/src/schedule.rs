//! The cron schedule loop (§12.6).
//!
//! One loop per install holds [`LockKey::Schedules`] and races every round
//! against [`AdvisoryLockGuard::lost`], so a dead session stops firing before
//! another replica takes the lock. A slot's run is created with the
//! idempotency key `schedule/<kind>/<owner>/<name>/<slot>` inside the same
//! transaction that records the slot, so a crash or a second replica fires it
//! once.
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_cron::{self, Schedule as Cron, jitter_delay, parse_slot_key, slot_key};
use daimyo_expr::{Expr, Scope};
use daimyo_store::schedules::{self, KIND_WORKFLOW, ScheduleRow};
use daimyo_store::{LockKey, Store};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::task::{TriggerInfo, TriggerKind};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::admission::WorkflowAdmission;
use crate::engine::WorkflowDeps;
use crate::launcher::{CreateTaskRequest, TaskLauncher};
use crate::view::StartWorkflow;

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
    /// The slot was already taken.
    Taken,
    /// The declaration or its input could not be evaluated.
    Error,
}

/// What one fire did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fire {
    /// A task or workflow run was started.
    Fired,
    /// The slot was consumed without a run.
    Skipped(Skip),
}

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
    /// Records one fire: fired, skipped_overlap, skipped_taken or skipped_error.
    fn observe(&self, org: &str, kind: &str, result: &str, skipped: u64);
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
        match fire_one(deps, &schedule, now).await {
            Ok(Fire::Fired) => {
                fired += 1;
                observe(deps, &schedule, "fired", 0);
            }
            Ok(Fire::Skipped(reason)) => {
                info!(schedule = %schedule.name, owner = %schedule.owner, ?reason, "schedule slot skipped");
                observe(deps, &schedule, skip_result(reason), 0);
            }
            Err(err) => warn!(schedule = %schedule.name, error = %err, "schedule fire failed"),
        }
    }
    Ok(fired)
}

/// Fires one due schedule: the newest slot it missed, once.
///
/// The slot is recorded before the run starts. The run carries the slot's
/// idempotency key, so a crash after the record starts it exactly once and a
/// second replica finds the slot already taken.
fn observe(deps: &ScheduleDeps, schedule: &ScheduleRow, result: &str, skipped: u64) {
    if let Some(metrics) = &deps.metrics {
        metrics.observe(&schedule.org_id, &schedule.kind, result, skipped);
    }
}

/// The metric result of a skipped fire.
fn skip_result(skip: Skip) -> &'static str {
    match skip {
        Skip::Overlap => "skipped_overlap",
        Skip::Taken => "skipped_taken",
        Skip::Error => "skipped_error",
    }
}

async fn fire_one(
    deps: &ScheduleDeps,
    schedule: &ScheduleRow,
    now: DateTime<Utc>,
) -> Result<Fire, String> {
    let cron = Cron::parse(&schedule.cron, &schedule.timezone).map_err(|err| err.to_string())?;
    let last = schedule.last_slot.as_deref().and_then(parse_slot_key);
    let Some(due) = cron.due_slot(now, last) else {
        return Ok(Fire::Skipped(Skip::Taken));
    };
    let delay = jitter_delay(
        &identity(schedule),
        due.slot,
        u64::try_from(schedule.jitter_secs).unwrap_or(0),
    );
    if due.slot + delay > now {
        // The slot is due but its jitter has not elapsed; the next round
        // takes it.
        return Ok(Fire::Skipped(Skip::Taken));
    }
    let slot = slot_key(due.slot);
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let overlapping = schedule.overlap == "skip"
        && schedules::previous_active(
            &mut tx,
            &schedule.org_id,
            &schedule.kind,
            schedule.last_run_id.as_deref(),
        )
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
        return Ok(Fire::Skipped(Skip::Taken));
    }
    if overlapping {
        return Ok(Fire::Skipped(Skip::Overlap));
    }
    let run_id = start_run(deps, schedule, due.slot, &slot).await?;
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
    Ok(Fire::Fired)
}

async fn start_run(
    deps: &ScheduleDeps,
    schedule: &ScheduleRow,
    slot: DateTime<Utc>,
    slot_text: &str,
) -> Result<String, String> {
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
            .map_err(|err| err.detail.clone().unwrap_or_else(|| err.title.clone()))?;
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
            .map_err(|err| err.detail.clone().unwrap_or_else(|| err.title.clone()))?;
        Ok(task.id.to_string())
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
