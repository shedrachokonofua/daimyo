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
use daimyo_cron::{Due, Schedule as Cron, jitter_delay, parse_slot_key, slot_key};
use daimyo_expr::{Expr, Scope};
use daimyo_store::log_wake::LogWake;
use daimyo_store::schedules::{self, KIND_WORKFLOW, ScheduleRow};
use daimyo_store::{LockKey, Store};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
/// How many due schedules one round fires.
const BATCH: i64 = 32;
/// Default idle safety scan interval.
const BACKSTOP: Duration = Duration::from_secs(5);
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
    /// Skipped by schedule policy (`expiresAt` or `activeHours`).
    Policy,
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
    run_with_backstop(deps, shutdown, BACKSTOP).await;
}

/// Runs with the global idle safety scan interval.
pub async fn run_with_backstop(
    deps: Arc<ScheduleDeps>,
    shutdown: CancellationToken,
    backstop: Duration,
) {
    let mut wake = LogWake::work(&deps.store, "schedules");
    let mut pending = BTreeMap::new();
    let mut refresh_at = tokio::time::Instant::now() + backstop;
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        if wake.drain() {
            pending.clear();
        }
        if tokio::time::Instant::now() >= refresh_at {
            pending.clear();
            refresh_at = tokio::time::Instant::now() + backstop;
        }
        let now = Utc::now();
        pending.retain(|_, deadline| *deadline > now);
        let guard = match deps.store.try_advisory_lock(LockKey::Schedules).await {
            Ok(Some(guard)) => guard,
            Ok(None) => {
                wait_for_work(&shutdown, &mut wake, backstop).await;
                pending.clear();
                continue;
            }
            Err(err) => {
                warn!(error = %err, "schedule lock failed");
                wait_for_work(&shutdown, &mut wake, backstop).await;
                pending.clear();
                continue;
            }
        };
        let claimed = tokio::select! {
            () = guard.lost() => {
                warn!("schedule lock lost; abandoning this round");
                pending.clear();
                continue;
            }
            () = shutdown.cancelled() => {
                let _ = guard.release().await;
                return;
            }
            result = fire_due_round(&deps, Utc::now(), &mut pending, backstop) => {
                match result {
                    Ok((_, claimed)) => claimed,
                    Err(err) => {
                        warn!(error = %err, "schedule round failed");
                        0
                    }
                }
            }
        };
        if guard.release().await.is_err() {
            warn!("releasing the schedule lock failed");
        }
        if claimed >= BATCH as usize {
            continue;
        }
        let excluded: Vec<&str> = pending.keys().map(String::as_str).collect();
        let deadline = match deps.store.engine_tx().await {
            Ok(mut tx) => schedules::next_due_excluding(&mut tx, &excluded)
                .await
                .ok()
                .flatten(),
            Err(_) => None,
        };
        let deadline = deadline.into_iter().chain(pending.values().copied()).min();
        let wait = deadline
            .map_or(backstop, |due| {
                (due - Utc::now())
                    .to_std()
                    .unwrap_or(Duration::from_secs(1))
                    .min(backstop)
            })
            .min(refresh_at.saturating_duration_since(tokio::time::Instant::now()));
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = wake.changed() => pending.clear(),
            () = tokio::time::sleep(wait) => {},
        }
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
    fire_due_round(deps, now, &mut BTreeMap::new(), BACKSTOP)
        .await
        .map(|(fired, _)| fired)
}

/// Keeps jittered and failed slots out of subsequent batches until their deadline.
async fn fire_due_round(
    deps: &ScheduleDeps,
    now: DateTime<Utc>,
    pending: &mut BTreeMap<String, DateTime<Utc>>,
    backstop: Duration,
) -> Result<(usize, usize), String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let excluded: Vec<&str> = pending.keys().map(String::as_str).collect();
    let due = schedules::claim_due_excluding(&mut tx, now, BATCH, &excluded)
        .await
        .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    let claimed = due.len();
    let mut fired = 0;
    let retry_at = now
        + chrono::Duration::from_std(backstop.min(Duration::from_secs(1)))
            .unwrap_or(chrono::Duration::seconds(1));
    for schedule in due {
        let key = identity(&schedule);
        let cron = match Cron::parse(&schedule.cron, &schedule.timezone) {
            Ok(cron) => cron,
            Err(err) => {
                warn!(schedule = %schedule.name, error = %err, "schedule cron is invalid");
                pending.insert(key, retry_at);
                continue;
            }
        };
        let Some((due, next)) = owed_slot(&schedule, &cron, now) else {
            pending.insert(key, retry_at);
            continue;
        };
        let delay = jitter_delay(
            &key,
            due.slot,
            u64::try_from(schedule.jitter_secs).unwrap_or(0),
        );
        let deadline = due.slot + delay;
        if !schedule.paused && deadline > now {
            pending.insert(key, deadline.min(next));
            continue;
        }
        let outcome = match fire_one(deps, &schedule, next, due, delay, now).await {
            Ok(outcome) => outcome,
            Err(err) => {
                warn!(schedule = %schedule.name, error = %err, "schedule fire failed");
                pending.insert(key, retry_at);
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
            Fire::Pending => {
                pending.insert(key, retry_at);
            }
        }
    }
    Ok((fired, claimed))
}

/// Walk only slots owed since the durable cursor, never a year of cron history.
/// The same result supplies jitter, missed counts and firing for this round.
fn owed_slot(
    schedule: &ScheduleRow,
    cron: &Cron,
    now: DateTime<Utc>,
) -> Option<(Due, DateTime<Utc>)> {
    let origin = schedule
        .last_slot
        .as_deref()
        .and_then(parse_slot_key)
        .unwrap_or(schedule.next_fire_at - chrono::Duration::nanoseconds(1));
    let mut slot = cron.next_after(origin);
    if slot > now {
        return None;
    }
    let mut skipped = 0;
    loop {
        let next = cron.next_after(slot);
        if next > now {
            return Some((Due { slot, skipped }, next));
        }
        slot = next;
        skipped += 1;
    }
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
        Skip::Policy => "skipped_policy",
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
    next: DateTime<Utc>,
    due: Due,
    delay: chrono::Duration,
    now: DateTime<Utc>,
) -> Result<Outcome, String> {
    let missed = due.skipped;
    let slot = slot_key(due.slot);
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    // Match controller lock order: org config lock, then definition/runtime row.
    // Keep the definition stable through recording the claimed slot.
    schedules::lock_config(&mut tx, &schedule.org_id)
        .await
        .map_err(|err| err.to_string())?;
    let current = schedules::get(
        &mut tx,
        &schedule.org_id,
        &schedule.kind,
        &schedule.owner,
        &schedule.name,
    )
    .await
    .map_err(|err| err.to_string())?;
    if current.as_ref().is_some_and(|row| {
        !row.target_ready
            || row.source != schedule.source
            || row.resource_uid != schedule.resource_uid
            || row.project != schedule.project
            || row.operation != schedule.operation
            || row.endpoint != schedule.endpoint
            || row.input != schedule.input
            || row.input_json != schedule.input_json
            || row.cron != schedule.cron
            || row.timezone != schedule.timezone
            || row.jitter_secs != schedule.jitter_secs
            || row.overlap != schedule.overlap
    }) {
        return Ok(PENDING);
    }
    let paused = current.map(|row| row.paused);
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
                next,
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
        next,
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
        Err(StartError::Policy(_reason)) => {
            return Ok(Outcome {
                fire: Fire::Skipped(Skip::Policy),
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
    /// Skipped by configured schedule policy (`expiresAt` or `activeHours`).
    Policy(String),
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
    let input = schedule_input(schedule, slot)?;
    let key = format!(
        "schedule/{}/{}/{}/{}",
        schedule.kind, schedule.owner, schedule.name, slot_text
    );
    let trigger = TriggerInfo::new(TriggerKind::Schedule, principal.sub());
    let (target_session_json, target_swarm_json, policy_json) = {
        let mut conn = deps
            .store
            .engine_conn()
            .await
            .map_err(|err| StartError::Other(err.to_string()))?;
        daimyo_store::schedules::get_extra_targets(
            &mut conn,
            &schedule.org_id,
            &schedule.kind,
            &schedule.owner,
            &schedule.name,
        )
        .await
        .map_err(|err| StartError::Other(err.to_string()))?
    };
    if let Some(pol_val) = policy_json {
        let policy: daimyo_types::trigger_source::HeartbeatPolicy = serde_json::from_value(pol_val)
            .map_err(|err| StartError::Other(format!("invalid schedule policy: {err}")))?;
        if policy.expires_at.is_some_and(|exp| slot >= exp) {
            return Err(StartError::Policy("schedule policy expired".to_owned()));
        }
        if let Some(hours) = &policy.active_hours {
            let (start_m, end_m) = hours.bounds_minutes().map_err(StartError::Other)?;
            let active = daimyo_cron::active_hours_contains(
                &hours.timezone,
                &hours.days,
                start_m,
                end_m,
                slot,
            )
            .map_err(|err| StartError::Other(err.to_string()))?;
            if !active {
                return Err(StartError::Policy(
                    "outside schedule policy activeHours".to_owned(),
                ));
            }
        }
    }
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
        let memory: Vec<daimyo_types::memory::MemoryMount> =
            serde_json::from_value(schedule.memory.clone()).unwrap_or_else(|error| {
                tracing::warn!(schedule = %schedule.name, %error, "the schedule's memory list does not read");
                Vec::new()
            });
        let agent = AgentName::new(schedule.owner.clone()).map_err(|err| err.to_string())?;
        let operation = OperationName::new(operation).map_err(|err| err.to_string())?;
        if let Some(session_val) = target_session_json {
            let session_spec: daimyo_types::crd::SessionTargetSpec =
                serde_json::from_value(session_val).map_err(|err| err.to_string())?;
            let expr = daimyo_expr::Expr::compile(&session_spec.key)
                .map_err(|err| format!("schedule.session.key compile error: {err}"))?;
            let mut scope = daimyo_expr::Scope::new();
            scope.add("scheduledAt", serde_json::json!(slot.to_rfc3339()));
            let eval_key = match expr.eval(&scope, "schedule.session.key") {
                Ok(serde_json::Value::String(s)) if !s.trim().is_empty() => s,
                Ok(other) => {
                    return Err(StartError::Other(format!(
                        "schedule.session.key produced {other}, expected non-empty string"
                    )));
                }
                Err(err) => {
                    return Err(StartError::Other(format!(
                        "schedule.session.key eval error: {err}"
                    )));
                }
            };
            // Converge onto the same deterministic principal as event triggers
            // targeting `(project, agent, key)` so cron and events share one session!
            let session_principal = Principal::Service {
                org: org.clone(),
                id: format!("trigger:{project}/{agent}"),
            };
            let outcome = deps
                .tasks
                .start_session_turn(
                    &session_principal,
                    crate::launcher::SessionTurnRequest {
                        org,
                        project,
                        agent,
                        operation,
                        endpoint: schedule.endpoint.clone(),
                        key: eval_key,
                        on_missing: session_spec.on_missing.unwrap_or_default(),
                        on_closed: session_spec.on_closed.unwrap_or_default(),
                        idle_ttl: session_spec.idle_ttl.map(|d| d.to_std()),
                        max_lifetime: session_spec.max_lifetime.map(|d| d.to_std()),
                        input,
                        idempotency_key: key,
                        trigger,
                        memory,
                    },
                )
                .await
                .map_err(start_problem)?;
            return Ok(match outcome {
                crate::launcher::SessionTurnOutcome::Started(task) => task.id.to_string(),
                crate::launcher::SessionTurnOutcome::Dropped { reason } => {
                    return Err(StartError::Policy(format!(
                        "session turn dropped: {reason}"
                    )));
                }
            });
        }
        if let Some(swarm_val) = target_swarm_json {
            let swarm_target: daimyo_types::crd::SwarmTriggerTarget =
                serde_json::from_value(swarm_val).map_err(|err| err.to_string())?;
            let mut scope = daimyo_expr::Scope::new();
            scope.add("scheduledAt", serde_json::json!(slot.to_rfc3339()));
            let swarm_id = swarm_target
                .id
                .as_deref()
                .map(|raw| {
                    let expr = daimyo_expr::Expr::compile(raw)
                        .map_err(|err| format!("schedule.swarm.id compile error: {err}"))?;
                    let val = expr
                        .eval(&scope, "schedule.swarm.id")
                        .map_err(|err| format!("schedule.swarm.id eval error: {err}"))?;
                    let s = val
                        .as_str()
                        .ok_or_else(|| "schedule.swarm.id must evaluate to string".to_owned())?;
                    s.parse::<daimyo_types::ids::SwarmId>()
                        .map_err(|_| "invalid schedule swarm id".to_owned())
                })
                .transpose()?;
            let swarm_key = swarm_target
                .key
                .as_deref()
                .map(|raw| {
                    let expr = daimyo_expr::Expr::compile(raw)
                        .map_err(|err| format!("schedule.swarm.key compile error: {err}"))?;
                    let val = expr
                        .eval(&scope, "schedule.swarm.key")
                        .map_err(|err| format!("schedule.swarm.key eval error: {err}"))?;
                    val.as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| "schedule.swarm.key must evaluate to string".to_owned())
                })
                .transpose()?;
            let swarm_principal = Principal::Service {
                org: org.clone(),
                id: format!("trigger:{project}/{agent}"),
            };
            let posted = deps
                .tasks
                .post_swarm_trigger(
                    &swarm_principal,
                    crate::launcher::SwarmTriggerRequest {
                        org,
                        project,
                        swarm_id,
                        swarm_key,
                        to: swarm_target.to,
                        body: input.to_string(),
                        metadata: Some(input),
                        idempotency_key: key.clone(),
                    },
                )
                .await
                .map_err(start_problem)?;
            if !posted {
                return Err(StartError::Policy(
                    "target swarm missing or closed".to_owned(),
                ));
            }
            return Ok(format!("swarm:{key}"));
        }
        let task = deps
            .tasks
            .start_task(
                &principal,
                CreateTaskRequest {
                    memory,
                    org,
                    project,
                    agent,
                    operation,
                    input,
                    endpoint: schedule.endpoint.clone(),
                    idempotency_key: key,
                    trigger,
                    model: None,
                    reasoning_effort: None,
                    deadline: None,
                    deadline_cap: None,
                    priority: None,
                    fairness_key: None,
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
/// Builds firing input, preserving nested CEL and merging resource JSON data.
/// Resource timestamps always come from the engine, not caller-supplied data.
pub fn schedule_input(row: &ScheduleRow, at: DateTime<Utc>) -> Result<Value, String> {
    match row.source.as_str() {
        "spec" => evaluate_input(row.input.as_deref(), at),
        "resource" => {
            let mut object = row
                .input_json
                .as_ref()
                .and_then(Value::as_object)
                .cloned()
                .ok_or_else(|| "resource schedule input is not an object".to_owned())?;
            object.insert("scheduledAt".to_owned(), json!(at.to_rfc3339()));
            Ok(Value::Object(object))
        }
        source => Err(format!("unknown schedule source {source}")),
    }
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
/// Waits without draining notifications after the scan, preserving write races.
async fn wait_for_work(shutdown: &CancellationToken, wake: &mut LogWake, duration: Duration) {
    tokio::select! {
        () = shutdown.cancelled() => {}
        _ = wake.changed() => {}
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
