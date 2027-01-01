//! The workflow engine: advance loop, timers and crash resume (§11.3, W3).
//!
//! [`WorkflowEngine::run`] claims workflow runs flagged `needs_advance` or
//! whose advance lease expired, and re-evaluates each one inside a
//! transaction. The advance releases the lease when it commits, re-flagging
//! the run when it has more to do, so consecutive steps never wait out a
//! lease; an advance that fails or dies leaves its lease to expire and the
//! run is adopted. Agent steps start tasks through
//! [`crate::TaskLauncher`]; completion arrives later via
//! [`WorkflowEngine::on_task_terminal`]. Timers fire under [`LockKey::Timers`].
//! A crash resumes from the last committed step: a step that already has a
//! task, approval or timer is reconciled instead of started again.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_store::approvals::{self, ApprovalState, NewApproval};
use daimyo_store::event_waits::{self, EventWaitRow};
use daimyo_store::lease_groups::{self, Ranked};
use daimyo_store::log_wake::LogWake;
use daimyo_store::orgs;
use daimyo_store::timers::{self, KIND_SESSION_ALARM, KIND_WORKFLOW_STEP};
use daimyo_store::workflow_runs::{self, NewWorkflowRun, WorkflowRunRow, WorkflowRunState};
use daimyo_store::workflow_steps::{self, NewWorkflowStep, WorkflowStepRow, WorkflowStepState};
use daimyo_store::workflow_trigger_keys;
use daimyo_store::workflows;
use daimyo_store::{LockKey, Store};
use daimyo_types::crd::{AgentStep, OrgSpec, StepKind, SwarmStep, WorkflowSpec, WorkflowStep};
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SwarmId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::swarm::SwarmState;
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use serde_json::{Value, json};
use sqlx::PgConnection;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::call;
use crate::error::into_problem;
use crate::events::{StepOutput, emit_approval, emit_run, emit_step};
use crate::graph::{self, Directive};
use crate::launcher::{
    self, CreateTaskRequest, SessionTurnOutcome, SessionTurnRequest, StartSwarmStepRequest,
    SwarmStepMemberSpec, SwarmStepStartOutcome, TaskLauncher,
};
use crate::script;

/// How many workflow runs one advance round claims.
const ADVANCE_BATCH: i64 = 8;
/// How many due timers one timer round claims.
const TIMER_BATCH: i64 = 32;
/// How long an advance lease is held.
const LEASE: Duration = Duration::from_secs(30);
/// Default idle safety scan when a notification is missed.
const BACKSTOP: Duration = Duration::from_secs(5);

/// The first wait before a quota-refused `agent` step asks admission again;
/// each later refusal doubles the wait, up to `QUOTA_RETRY_MAX_SECS` (§8.3).
const QUOTA_RETRY_MIN_SECS: i64 = 1;
/// The longest wait between admission retries of a quota-refused `agent` step.
const QUOTA_RETRY_MAX_SECS: i64 = 15;

/// Services the workflow engine is wired with.
pub struct WorkflowDeps {
    /// Engine pool: the loops span orgs and filter `org_id` themselves.
    pub store: Store,
    /// Creates the agent tasks `agent` steps wait on.
    pub tasks: Arc<dyn TaskLauncher>,
    /// Replica id recorded on advance leases.
    pub replica_id: String,
    /// Reads secrets for `call` step grant authentication.
    pub secrets: Arc<dyn daimyo_broker::SecretStore>,
    /// Shared HTTP client used by `call` steps (redirects disabled).
    pub http: reqwest::Client,
    /// Optional per-org ES256 issuer for `call` grants using `auth: {taskToken}`.
    pub task_issuer: Option<Arc<daimyo_identity::TaskTokenIssuer>>,
}

/// Advances workflow runs, fires timers and resumes after crashes (§11.3).
pub struct WorkflowEngine {
    deps: Arc<WorkflowDeps>,
    backstop: Duration,
}

impl WorkflowEngine {
    /// An engine over `deps`.
    pub fn new(deps: Arc<WorkflowDeps>) -> Self {
        Self {
            deps,
            backstop: BACKSTOP,
        }
    }

    /// Sets the global idle safety scan interval.
    pub fn with_backstop(mut self, backstop: Duration) -> Self {
        self.backstop = backstop;
        self
    }

    /// Runs the advance, timer and reconciliation loops until `shutdown`.
    ///
    /// The reconciliation loop periodically flags workflow runs whose agent
    /// step already finished (a crash between the task's terminal commit and
    /// the hook still advances the workflow), so `run` also owns that timer.
    pub async fn run(self, shutdown: CancellationToken) {
        // A `JoinSet` aborts both loops when this future is dropped, including
        // when the advance loop panics; a panic inside either loop restarts
        // only that loop.
        let mut loops = JoinSet::new();
        let backstop = self.backstop;
        let mut wake = LogWake::work(&self.deps.store, "workflows");
        let timer_deps = self.deps.clone();
        let timer_shutdown = shutdown.clone();
        loops.spawn(async move {
            daimyo_supervise::supervise("workflow timer loop", &timer_shutdown, || {
                timer_loop(timer_deps.clone(), timer_shutdown.clone(), backstop)
            })
            .await;
        });
        let reconcile_deps = self.deps.clone();
        let reconcile_shutdown = shutdown.clone();
        loops.spawn(async move {
            daimyo_supervise::supervise("workflow reconcile loop", &reconcile_shutdown, || {
                reconcile_loop(reconcile_deps.clone(), reconcile_shutdown.clone())
            })
            .await;
        });
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            wake.drain();
            tokio::select! {
                _ = shutdown.cancelled() => break,
                count = advance_round(&self.deps) => {
                    if count < ADVANCE_BATCH as usize {
                        let deadline = next_advance_wait(&self.deps, backstop).await;
                        tokio::select! {
                            _ = shutdown.cancelled() => break,
                            _ = wake.changed() => {},
                            _ = tokio::time::sleep(deadline) => {},
                        }
                    }
                }
            }
        }
        loops.abort_all();
        info!(replica = %self.deps.replica_id, "workflow engine stopped");
    }

    /// Flags the workflow run that owns `task_id` so the advance loop reconciles
    /// the agent step (W3).
    ///
    /// The task engine calls this in the same transaction as the terminal
    /// transition; tests call it directly. A task no step references is ignored.
    pub async fn on_task_terminal(&self, task_id: &str) -> Result<(), Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        if let Some(step) = workflow_steps::find_by_task(&mut tx, task_id)
            .await
            .map_err(into_problem)?
        {
            workflow_runs::flag_for_advance(&mut tx, &step.workflow_run_id)
                .await
                .map_err(into_problem)?;
        }
        tx.commit().await.map_err(into_problem)?;
        Ok(())
    }

    /// Flags any workflow runs with a running `swarm` step awaiting `swarm_id`
    /// (called when `swarm.idle` or `swarm.state: closed` arrives), or the
    /// earliest queued `pending` `swarm` step when no running step owns it
    /// (SPEC-0005 Stage 3).
    pub async fn on_swarm_event(&self, swarm_id: &str) -> Result<usize, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let steps = workflow_steps::find_running_by_swarm(&mut tx, swarm_id)
            .await
            .map_err(into_problem)?;
        let mut flagged = std::collections::BTreeSet::new();
        for step in steps {
            flagged.insert(step.workflow_run_id);
        }
        if flagged.is_empty()
            && let Some(next_pending) = workflow_steps::find_pending_by_swarm(&mut tx, swarm_id)
                .await
                .map_err(into_problem)?
                .into_iter()
                .next()
        {
            flagged.insert(next_pending.workflow_run_id);
        }
        for run_id in &flagged {
            workflow_runs::flag_for_advance(&mut tx, run_id)
                .await
                .map_err(into_problem)?;
        }
        tx.commit().await.map_err(into_problem)?;
        Ok(flagged.len())
    }

    /// Completes `waitEvent` steps whose subject and CEL filter match `event`.
    ///
    /// The matched step's output is the event (§11.1). Each wait's filter is
    /// evaluated on its own: a filter that fails to compile or evaluate (for
    /// example a missing key) is logged and counts as no match, so it never
    /// keeps the other waits on the subject from matching.
    ///
    /// Returns how many waits matched. A redelivered event matches nothing the
    /// second time, because [`event_waits::mark_matched`] only updates an open
    /// row.
    pub async fn on_event(
        &self,
        org: &OrgName,
        subject: &str,
        event: &CloudEvent,
    ) -> Result<usize, Problem> {
        let value = serde_json::to_value(event).map_err(into_problem)?;
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let mut waits = event_waits::list_open_by_subject(&mut tx, subject)
            .await
            .map_err(into_problem)?;
        let wildcard_waits = event_waits::list_open_wildcard_for_org(&mut tx, org.as_str())
            .await
            .map_err(into_problem)?;
        for wait in wildcard_waits {
            if daimyo_machine::triggers::subject_matches(&wait.subject, subject)
                && !waits.iter().any(|w| w.id == wait.id)
            {
                waits.push(wait);
            }
        }
        let mut matched = 0;
        for wait in waits {
            if wait.org_id != org.as_str() {
                continue;
            }
            match filter_matches(&wait, &value) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    warn!(
                        wait = %wait.id,
                        run = %wait.workflow_run_id,
                        step = %wait.step_path,
                        event = %event.id,
                        %error,
                        "event wait filter failed; treated as no match"
                    );
                    continue;
                }
            }
            let Some(linked_sub) =
                event_waits::mark_matched_returning_subscription(&mut tx, &wait.id, &event.id)
                    .await
                    .map_err(into_problem)?
            else {
                continue;
            };
            if let Some(sub_id) = linked_sub {
                let _ =
                    daimyo_store::event_subscriptions::delete_by_id_if_wait(&mut tx, &sub_id).await;
            }
            if complete_wait(&mut tx, &wait, &value).await? {
                workflow_runs::flag_for_advance(&mut tx, &wait.workflow_run_id)
                    .await
                    .map_err(into_problem)?;
                matched += 1;
            }
        }
        tx.commit().await.map_err(into_problem)?;
        Ok(matched)
    }

    /// Completes a specific typed-source `waitEvent` row by `wait_id` (C5),
    /// releasing its linked `event_subscriptions` row atomically.
    pub async fn on_typed_event_wait(
        &self,
        org: &OrgName,
        wait_id: &str,
        event: &CloudEvent,
    ) -> Result<bool, Problem> {
        let value = serde_json::to_value(event).map_err(into_problem)?;
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let Some(wait) = event_waits::get_open_by_id(&mut tx, wait_id)
            .await
            .map_err(into_problem)?
        else {
            return Ok(false);
        };
        if wait.org_id != org.as_str() {
            return Ok(false);
        }
        match filter_matches(&wait, &value) {
            Ok(true) => {}
            Ok(false) => return Ok(false),
            Err(error) => {
                warn!(
                    wait = %wait.id,
                    run = %wait.workflow_run_id,
                    step = %wait.step_path,
                    event = %event.id,
                    %error,
                    "typed event wait filter failed; treated as no match"
                );
                return Ok(false);
            }
        }
        let Some(linked_sub) =
            event_waits::mark_matched_returning_subscription(&mut tx, &wait.id, &event.id)
                .await
                .map_err(into_problem)?
        else {
            return Ok(false);
        };
        if let Some(sub_id) = linked_sub {
            let _ = daimyo_store::event_subscriptions::delete_by_id_if_wait(&mut tx, &sub_id).await;
        }
        let completed = complete_wait(&mut tx, &wait, &value).await?;
        if completed {
            workflow_runs::flag_for_advance(&mut tx, &wait.workflow_run_id)
                .await
                .map_err(into_problem)?;
        }
        tx.commit().await.map_err(into_problem)?;
        Ok(completed)
    }
}

/// Registers a durable event subscription for either a graph step or script call.
pub(crate) async fn insert_event_wait(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    subject: &str,
    filter: Option<&str>,
    deadline: Option<DateTime<Utc>>,
) -> Result<(), Problem> {
    event_waits::insert(
        conn,
        &ulid::Ulid::generate().to_string(),
        &run.org_id,
        subject,
        filter,
        &run.id,
        path,
        deadline,
    )
    .await
    .map_err(into_problem)?;
    Ok(())
}

/// Whether `event` passes the wait's CEL filter; `Err` says why the filter
/// could not be evaluated.
fn filter_matches(wait: &EventWaitRow, event: &Value) -> Result<bool, String> {
    let Some(source) = &wait.filter else {
        return Ok(true);
    };
    let expr = daimyo_expr::Expr::compile(source)
        .map_err(|err| format!("filter did not compile: {err}"))?;
    let scope = daimyo_expr::Scope::new().with_event(event.clone());
    expr.eval_bool(&scope, "waitEvent.filter")
        .map_err(|err| err.to_string())
}

/// Completes the running `waitEvent` step a matched wait belongs to, with the
/// event as its output. Returns `false` when that step is no longer running
/// (a stale wait of an attempt that already ended).
async fn complete_wait(
    conn: &mut PgConnection,
    wait: &EventWaitRow,
    event: &Value,
) -> Result<bool, Problem> {
    let Some(run) = workflow_runs::get(conn, &wait.workflow_run_id)
        .await
        .map_err(into_problem)?
    else {
        return Ok(false);
    };
    if run.state.is_terminal() {
        return Ok(false);
    }
    let rows = workflow_steps::list_by_run(conn, &run.id)
        .await
        .map_err(into_problem)?;
    let Some(row) = graph::index_steps(&rows).remove(&wait.step_path) else {
        return Ok(false);
    };
    if row.state != WorkflowStepState::Running || row.step_type != "waitEvent" {
        return Ok(false);
    }
    complete_step(conn, &run, &row, event).await?;
    Ok(true)
}

async fn advance_round(deps: &WorkflowDeps) -> usize {
    let Ok(mut tx) = deps.store.engine_tx().await else {
        return 0;
    };
    let expires =
        Utc::now() + chrono::Duration::from_std(LEASE).unwrap_or(chrono::Duration::minutes(1));
    let Ok(rows) =
        workflow_runs::claim_for_advance(&mut tx, &deps.replica_id, expires, ADVANCE_BATCH).await
    else {
        return 0;
    };
    if tx.commit().await.is_err() {
        return 0;
    }
    let count = rows.len();
    for row in rows {
        if let Err(err) = advance_one(deps, &row.id).await {
            warn!(run = %row.id, error = %err.detail.unwrap_or(err.title), "workflow advance failed");
        }
    }
    count
}

async fn next_advance_wait(deps: &WorkflowDeps, backstop: Duration) -> Duration {
    let Ok(mut tx) = deps.store.engine_tx().await else {
        return backstop;
    };
    deadline_wait(
        workflow_runs::next_advance_expiry(&mut tx)
            .await
            .ok()
            .flatten(),
        backstop,
    )
}

fn deadline_wait(deadline: Option<DateTime<Utc>>, backstop: Duration) -> Duration {
    deadline.map_or(backstop, |due| {
        (due - Utc::now())
            .to_std()
            .unwrap_or_default()
            .max(Duration::from_millis(200))
            .min(backstop)
    })
}

async fn timer_loop(deps: Arc<WorkflowDeps>, shutdown: CancellationToken, backstop: Duration) {
    let mut wake = LogWake::work(&deps.store, "timers");
    loop {
        if shutdown.is_cancelled() {
            break;
        }
        wake.drain();
        let count = tokio::select! {
            _ = shutdown.cancelled() => break,
            count = timer_round(&deps) => count,
        };
        if count.is_some_and(|count| count >= TIMER_BATCH as usize) {
            continue;
        }
        let wait = if count.is_none() {
            backstop
        } else {
            match deps.store.engine_tx().await {
                Ok(mut tx) => {
                    deadline_wait(timers::next_due(&mut tx).await.ok().flatten(), backstop)
                }
                Err(_) => backstop,
            }
        };
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = wake.changed() => {},
            _ = tokio::time::sleep(wait) => {},
        }
    }
}

/// Fires one batch while holding the timer lock; preserve the lost-lock guard.
async fn timer_round(deps: &WorkflowDeps) -> Option<usize> {
    let Ok(Some(guard)) = deps.store.try_advisory_lock(LockKey::Timers).await else {
        return None;
    };
    tokio::select! {
        () = guard.lost() => {
            warn!("workflow timer lock lost; abandoning this round");
            None
        },
        fired = fire_due_timers(deps) => match fired {
            Ok(count) => Some(count),
            Err(err) => {
                warn!(error = %err.detail.unwrap_or(err.title), "workflow timers failed to fire");
                None
            }
        },
    }
}

/// Fires every due timer and flags the workflow run each one wakes: a
/// `timer` step completes, and a step whose `timeout` passed fails (§11.1).
/// Returns how many timers fired.
///
/// The timer loop calls this under [`LockKey::Timers`]; claims skip locked
/// rows, so two callers never fire one timer twice.
pub async fn fire_due_timers(deps: &WorkflowDeps) -> Result<usize, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
    let due = timers::claim_due(&mut tx, Utc::now(), TIMER_BATCH)
        .await
        .map_err(into_problem)?;
    let mut fired = 0;
    for timer in due {
        if !timers::fire(&mut tx, &timer.id)
            .await
            .map_err(into_problem)?
        {
            continue;
        }
        match timer.kind.as_str() {
            "workflow_run" => {
                workflow_runs::flag_for_advance(&mut tx, &timer.target_id)
                    .await
                    .map_err(into_problem)?;
            }
            KIND_SESSION_ALARM => {
                fire_session_alarm(&mut tx, &timer).await?;
            }
            _ => {
                if let Some((run, _path)) = timer.target_id.split_once('/') {
                    workflow_runs::flag_for_advance(&mut tx, run)
                        .await
                        .map_err(into_problem)?;
                }
            }
        }
        fired += 1;
    }
    tx.commit().await.map_err(into_problem)?;
    Ok(fired)
}

/// Fires one due `session_alarm` timer by enqueuing a `JobKind::SessionAlarm`
/// delivery onto the target session and waking both the session stream and the
/// session supervisor (even if the session is currently `cold`, SPEC-0005 Stage 2).
async fn fire_session_alarm(
    conn: &mut PgConnection,
    timer: &timers::TimerRow,
) -> Result<(), Problem> {
    let Ok(session_id) = timer.target_id.parse::<daimyo_types::ids::SessionId>() else {
        warn!(timer_id = %timer.id, target = %timer.target_id, "session_alarm target is not a valid SessionId");
        return Ok(());
    };
    let Some(session_row) = daimyo_store::sessions::get(conn, &session_id)
        .await
        .map_err(into_problem)?
    else {
        return Ok(());
    };
    if session_row.state.is_terminal() {
        return Ok(());
    }
    let message = timer
        .payload
        .as_ref()
        .and_then(|v| v.get("message"))
        .and_then(Value::as_str)
        .unwrap_or("alarm");
    let user_payload = timer
        .payload
        .as_ref()
        .and_then(|v| v.get("payload"))
        .filter(|v| !v.is_null());
    let xml = daimyo_types::session::format_session_alarm(
        &timer.id,
        &timer.due_at.to_rfc3339(),
        message,
        user_payload,
    );
    let result_payload = json!({
        "alarmId": timer.id,
        "dueAt": timer.due_at,
        "message": message,
        "payload": user_payload,
        "xml": xml,
    });
    daimyo_store::session_jobs::enqueue_swarm_delivery(
        conn,
        &session_id,
        &timer.org_id,
        daimyo_types::jobs::JobKind::SessionAlarm,
        &format!("alarm-{}", timer.id),
        "session alarm",
        &xml,
        result_payload,
    )
    .await
    .map_err(into_problem)?;
    daimyo_store::log_wake::notify_session(conn, session_id.as_str())
        .await
        .map_err(into_problem)?;
    daimyo_store::log_wake::notify_work(conn, "sessions")
        .await
        .map_err(into_problem)?;
    Ok(())
}

/// Coarse crash-recovery maintenance; normal completions flag their run directly.
const RECONCILE_EVERY: Duration = Duration::from_secs(10);

async fn reconcile_loop(deps: Arc<WorkflowDeps>, shutdown: CancellationToken) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(RECONCILE_EVERY) => {},
        }
        if let Err(err) = reconcile_terminal_tasks(&deps).await {
            warn!(error = %err.detail.unwrap_or(err.title), "workflow reconcile failed");
        }
    }
}

/// Flags workflow runs whose agent or script runner tasks already finished.
///
/// A crash between the task engine's terminal commit and the `on_task_terminal`
/// hook would leave such a step running forever; this scan wakes the advance
/// loop instead. Returns how many workflow runs were flagged. Flagging is
/// idempotent and read-only otherwise, so replicas may run it concurrently.
pub async fn reconcile_terminal_tasks(deps: &WorkflowDeps) -> Result<usize, Problem> {
    let mut conn = deps.store.engine_conn().await.map_err(into_problem)?;
    let tasks = workflow_steps::task_reconcile_candidates(&mut conn)
        .await
        .map_err(into_problem)?;
    let swarm_rows = workflow_steps::list_running_with_swarms(&mut conn)
        .await
        .map_err(into_problem)?;
    let escaped_tasks = daimyo_store::tasks::active_for_terminal_workflow_runs(&mut conn)
        .await
        .map_err(into_problem)?;
    // Launcher reads may need the same pool.
    drop(conn);
    for (task_id, run_id, org_id, principal_id) in escaped_tasks {
        let Ok(task) = task_id.parse() else {
            continue;
        };
        let Ok(org) = org_id.parse() else {
            continue;
        };
        let principal = Principal::Service {
            org,
            id: principal_id,
        };
        if let Err(err) = deps.tasks.cancel_task(&principal, &task).await {
            warn!(
                run = %run_id,
                task = %task,
                error = %err.detail.unwrap_or(err.title),
                "canceling escaped task of terminal workflow run failed"
            );
        }
    }
    let mut flagged = std::collections::BTreeSet::new();
    for (run, task) in tasks {
        let id = task.parse().map_err(into_problem)?;
        if deps.tasks.task_state(&id).await?.state.is_terminal() {
            flagged.insert(run);
        }
    }
    for row in &swarm_rows {
        let Some(swarm_id) = &row.swarm_id else {
            continue;
        };
        let id = swarm_id.parse().map_err(into_problem)?;
        let kickoff_seq = row
            .input
            .as_ref()
            .and_then(|input| input.get("kickoffSeq"))
            .and_then(Value::as_i64)
            .unwrap_or(0);
        match deps.tasks.swarm_step_state(&id, kickoff_seq).await {
            Ok(snapshot) if snapshot.state == SwarmState::Closed || snapshot.quiescent => {
                flagged.insert(row.workflow_run_id.clone());
            }
            Ok(_) => {}
            Err(err) if err.kind == ProblemKind::NotFound => {
                flagged.insert(row.workflow_run_id.clone());
            }
            Err(err) => return Err(err),
        }
    }
    if flagged.is_empty() {
        return Ok(0);
    }
    let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
    for id in &flagged {
        workflow_runs::flag_for_advance(&mut tx, id)
            .await
            .map_err(into_problem)?;
    }
    tx.commit().await.map_err(into_problem)?;
    Ok(flagged.len())
}

/// Advances one workflow run to its next durable state.
///
/// An advance that leaves the run active releases its lease in the same
/// commit, re-flagging the run when there is more to do at once. Container
/// steps whose children settled are recorded before the next steps start.
pub async fn advance_one(deps: &WorkflowDeps, id: &str) -> Result<(), Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
    let Some(mut run) = workflow_runs::get_for_update(&mut tx, id)
        .await
        .map_err(into_problem)?
    else {
        return Ok(());
    };
    if run.state.is_terminal() {
        return Ok(());
    }
    let org: OrgName = run.org_id.parse().map_err(into_problem)?;
    let project: ProjectName = run.project.parse().map_err(into_problem)?;
    if run.state == WorkflowRunState::Pending {
        // The row now says Running. Keep the loaded run in step, so a refusal
        // finished later in this advance leaves Running, not a stale Pending
        // that matches no row (which would strand the run with no step).
        workflow_runs::transition(
            &mut tx,
            &run.id,
            WorkflowRunState::Pending,
            WorkflowRunState::Running,
            None,
            None,
            false,
        )
        .await
        .map_err(into_problem)?;
        run.state = WorkflowRunState::Running;
        if let Some(deadline) = run.deadline {
            timers::insert(
                &mut tx,
                &ulid::Ulid::generate().to_string(),
                &run.org_id,
                deadline,
                "workflow_run",
                &run.id,
            )
            .await
            .map_err(into_problem)?;
        }
        emit_run(
            &mut tx,
            &org,
            &project,
            &run.workflow,
            &run.id,
            "running",
            None,
        )
        .await?;
    }
    // Agent tasks of steps this advance ends, canceled once it commits.
    let mut orphans = Vec::new();
    if let Some(deadline) = run.deadline
        && Utc::now() >= deadline
    {
        finish_run(
            &mut tx,
            &run,
            WorkflowRunState::TimedOut,
            Some("timeout"),
            None,
            &mut orphans,
        )
        .await?;
        tx.commit().await.map_err(into_problem)?;
        cancel_orphans(deps, orphans).await;
        return Ok(());
    }
    let spec = match load_spec_checked(&mut tx, &run).await {
        Ok(spec) => spec,
        Err(LoadSpecError::Transient(err)) => return Err(err),
        Err(LoadSpecError::Permanent(reason)) => {
            warn!(run = %run.id, workflow = %run.workflow, error = %reason, "failing run with unrecoverable spec snapshot");
            finish_run(
                &mut tx,
                &run,
                WorkflowRunState::Failed,
                Some(&reason),
                None,
                &mut orphans,
            )
            .await?;
            tx.commit().await.map_err(into_problem)?;
            cancel_orphans(deps, orphans).await;
            return Ok(());
        }
    };
    if spec.is_script() {
        // A script run's graph is the runner job (§11.5). Its calls arrive
        // through `script::report_call`; here the engine only starts the
        // runner and finishes the run when the runner task ends.
        let rows = workflow_steps::list_by_run(&mut tx, &run.id)
            .await
            .map_err(into_problem)?;
        if drive_script(&mut tx, deps, &run, &spec, &rows, &mut orphans).await? {
            workflow_runs::release_lease(&mut tx, &run.id, true)
                .await
                .map_err(into_problem)?;
        } else {
            workflow_runs::release_lease(&mut tx, &run.id, false)
                .await
                .map_err(into_problem)?;
        }
        tx.commit().await.map_err(into_problem)?;
        cancel_orphans(deps, orphans).await;
        return Ok(());
    }
    let rows = workflow_steps::list_by_run(&mut tx, &run.id)
        .await
        .map_err(into_problem)?;
    // Reconcile anything already started before asking the graph for new work.
    if reconcile(&mut tx, deps, &run, &spec, &rows, &mut orphans).await? {
        workflow_runs::release_lease(&mut tx, &run.id, true)
            .await
            .map_err(into_problem)?;
        tx.commit().await.map_err(into_problem)?;
        cancel_orphans(deps, orphans).await;
        return Ok(());
    }
    let indexed = graph::index_steps(&rows);
    let now = Utc::now();
    let settled = graph::settled_containers(
        crate::continuation::metadata(&run),
        &spec,
        &run.input,
        &indexed,
        now,
    )
    .map_err(into_problem)?;
    let directive = graph::next(
        crate::continuation::metadata(&run),
        &spec,
        &run.input,
        &indexed,
        now,
    )
    .map_err(into_problem)?;
    for container in &settled {
        let Some(row) = indexed.get(&container.path) else {
            continue;
        };
        match &container.outcome {
            Ok(output) => complete_step(&mut tx, &run, row, output).await?,
            Err(error) => {
                fail_step(&mut tx, &run, row, error).await?;
            }
        }
    }
    let mut calls = Vec::new();
    match directive {
        Directive::Continue {
            path,
            input,
            version,
        } => {
            let row = indexed
                .get(&path)
                .ok_or_else(|| into_problem("missing checkpoint"))?;
            if let Some(successor) =
                crate::continuation::handoff(&mut tx, &run, &spec, &input, version, &path).await?
            {
                complete_step(&mut tx, &run, row, &json!({"successorRunId":successor})).await?;
                emit_run(
                    &mut tx,
                    &org,
                    &project,
                    &run.workflow,
                    &run.id,
                    "continued",
                    None,
                )
                .await?;
            } else {
                fail_step(&mut tx, &run, row, "continuation_rejected").await?;
                workflow_runs::release_lease(&mut tx, &run.id, true)
                    .await
                    .map_err(into_problem)?;
            }
        }
        Directive::Wait => {
            // Nothing else wakes a run that only waits out a retry backoff.
            for wake in graph::retry_wakeups(&spec, &indexed, now) {
                arm_retry_timer(&mut tx, &run, &wake).await?;
            }
            workflow_runs::release_lease(&mut tx, &run.id, false)
                .await
                .map_err(into_problem)?;
        }
        Directive::Succeed { output } => {
            finish_run(
                &mut tx,
                &run,
                WorkflowRunState::Succeeded,
                None,
                Some(&output),
                &mut orphans,
            )
            .await?;
        }
        Directive::Fail { path, error } => {
            finish_run(
                &mut tx,
                &run,
                WorkflowRunState::Failed,
                Some(&format!("{path}: {error}")),
                None,
                &mut orphans,
            )
            .await?;
        }
        Directive::Start { steps } => {
            for ready in steps {
                if let Some(visit) = &ready.visit {
                    workflow_steps::append_visit(
                        &mut tx,
                        &run.id,
                        &ready.path,
                        ready.attempt,
                        visit,
                    )
                    .await
                    .map_err(into_problem)?;
                    emit_step(
                        &mut tx,
                        &org,
                        &project,
                        &run.workflow,
                        &run.id,
                        &ready.path,
                        "machine",
                        "running",
                        ready.attempt,
                        Some(StepOutput::MachineVisit(visit)),
                        None,
                    )
                    .await?;
                    continue;
                }
                match start_step(&mut tx, deps, &run, &spec, &ready, &mut orphans, &mut calls).await
                {
                    Ok(()) => {}
                    Err(StartError::Unavailable(problem)) => return Err(problem),
                    Err(StartError::Step(error)) => {
                        fail_start(&mut tx, &run, &ready, &error).await?
                    }
                }
            }
            workflow_runs::release_lease(&mut tx, &run.id, true)
                .await
                .map_err(into_problem)?;
        }
    }
    tx.commit().await.map_err(into_problem)?;
    // Only the transaction that inserted an attempt dispatches it. Poll all
    // siblings to completion even if one fails to persist its result.
    let dispatches = calls.into_iter().map(|c| c.dispatch(deps, &run, &spec));
    let (_, results) = tokio::join!(
        cancel_orphans(deps, orphans),
        futures::future::join_all(dispatches)
    );
    results.into_iter().collect()
}

/// Records a step that could not start as a failed attempt carrying `error`,
/// so the graph applies retry, `onFailure` or the run's failure (§11.1)
/// instead of the run waiting forever.
/// Advances a script run one step (§11.5): starts the runner, or finishes the
/// run once the runner task is terminal.
///
/// Returns whether the run still has work, so the caller re-flags it.
async fn drive_script(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    rows: &[WorkflowStepRow],
    orphans: &mut Vec<Orphan>,
) -> Result<bool, Problem> {
    for row in rows.iter().filter(|row| row.step_type == "waitEvent") {
        if row.state == WorkflowStepState::Failed
            || script::expire_event_wait(conn, run, row).await?
        {
            finish_run(
                conn,
                run,
                WorkflowRunState::Failed,
                Some("step timeout"),
                None,
                orphans,
            )
            .await?;
            return Ok(false);
        }
    }
    let runner = rows
        .iter()
        .filter(|row| row.step_path == script::RUNNER_STEP)
        .max_by_key(|row| row.attempt);
    let Some(runner) = runner else {
        if let Err(problem) = script::start_runner(conn, deps, run, spec).await {
            return refuse_runner(conn, run, problem).await;
        }
        return Ok(true);
    };
    if runner.state.is_terminal() {
        return Ok(false);
    }
    if runner.state == WorkflowStepState::Pending {
        // A runner the quota refused waits for its admission timer (§8.2).
        return match script::retry_runner(conn, deps, run, spec, runner).await {
            Ok(moved) => Ok(moved),
            Err(problem) => refuse_runner(conn, run, problem).await,
        };
    }
    let Some(task_id) = &runner.task_id else {
        return Ok(true);
    };
    let id = task_id.parse().map_err(into_problem)?;
    let task = deps.tasks.task_state(&id).await?;
    let state = task.state;
    if !state.is_terminal() {
        return Ok(false);
    }
    if state == TaskState::Lost {
        // The runner VM died, so the script never delivered its result (§11.5
        // Durability). Restart it: the replay returns each finished call's
        // stored output and re-attaches to the calls still running, and the
        // run's deadline bounds the restarts.
        if let Err(problem) = script::restart_runner(conn, deps, run, spec, runner).await {
            return refuse_runner(conn, run, problem).await;
        }
        return Ok(true);
    }
    script::finish_from_runner(conn, run, runner, &task, orphans).await?;
    Ok(false)
}

/// Ends a script run whose runner the engine cannot start (§11.5).
///
/// A refusal that retrying cannot change (task admission refused the runner,
/// or no runner image is configured) fails the run with its reason. An
/// unavailable store or service is returned instead, so the advance retries.
async fn refuse_runner(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    problem: Problem,
) -> Result<bool, Problem> {
    if problem.kind == ProblemKind::Unavailable {
        return Err(problem);
    }
    let error = problem.detail.unwrap_or(problem.title);
    finish_run(
        conn,
        run,
        WorkflowRunState::Failed,
        Some(&error),
        None,
        &mut Vec::new(),
    )
    .await?;
    Ok(false)
}

async fn fail_start(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    ready: &graph::ReadyStep,
    error: &str,
) -> Result<(), Problem> {
    warn!(run = %run.id, step = %ready.path, %error, "workflow step could not start");
    let attempt = ready.attempt.max(1);
    insert_step(
        conn,
        run,
        &ready.path,
        &ready.step.id,
        graph::step_type_name(&ready.step.kind),
        attempt,
        None,
        None,
        None,
        None,
    )
    .await?;
    let row = workflow_steps::get(conn, &run.id, &ready.path, attempt)
        .await
        .map_err(into_problem)?
        .ok_or_else(|| into_problem("the step that could not start vanished"))?;
    fail_step(conn, run, &row, error).await?;
    Ok(())
}

/// Arms a timer that flags the run when a failed attempt's backoff elapses.
///
/// The id names the attempt, so every advance spent waiting arms it once.
async fn arm_retry_timer(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    wake: &graph::RetryWake,
) -> Result<(), Problem> {
    let id = format!("retry/{}/{}/{}", run.id, wake.path, wake.attempt);
    if timers::get(conn, &id)
        .await
        .map_err(into_problem)?
        .is_some()
    {
        return Ok(());
    }
    timers::insert(
        conn,
        &id,
        &run.org_id,
        wake.at,
        KIND_WORKFLOW_STEP,
        &format!("{}/{}", run.id, wake.path),
    )
    .await
    .map_err(into_problem)
}

/// Evaluated keyed session target on an `agent` step (SPEC-0005 Stage 2).
struct EvaluatedSessionTarget {
    key: String,
    on_missing: daimyo_types::session::SessionMissingPolicy,
    on_closed: daimyo_types::session::SessionClosedPolicy,
    idle_ttl: Option<Duration>,
    max_lifetime: Option<Duration>,
}

/// One `agent` step attempt's evaluated request.
struct AgentCall {
    agent: AgentName,
    operation: OperationName,
    input: Value,
    endpoint: Option<String>,
    model: Option<String>,
    reasoning_effort: Option<String>,
    priority: Option<i16>,
    fairness_key: Option<String>,
    /// The memory stores the step names for its task (SPEC-0004).
    memory: Vec<daimyo_types::memory::MemoryMount>,
    /// Optional keyed session target (SPEC-0005 Stage 2).
    session: Option<EvaluatedSessionTarget>,
}

/// Evaluates an `agent` step's expressions in the scope of `path` and parses
/// its agent and operation names.
fn agent_call(
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    indexed: &BTreeMap<String, WorkflowStepRow>,
    path: &str,
    agent: &AgentStep,
) -> Result<AgentCall, String> {
    let scope = graph::scope_at(spec, &run.input, indexed, path)?
        .with_run(crate::continuation::metadata(run));
    let input = graph::eval_input(&agent.input, &scope, &format!("{path}.agent.input"))?;
    let endpoint = match &agent.endpoint {
        Some(source) => Some(graph::eval_string(
            source,
            &scope,
            &format!("{path}.agent.endpoint"),
        )?),
        None => None,
    };
    let model = match &agent.model {
        Some(source) => Some(graph::eval_string(
            source,
            &scope,
            &format!("{path}.agent.model"),
        )?),
        None => None,
    };
    let reasoning_effort = match &agent.reasoning_effort {
        Some(source) => Some(graph::eval_string(
            source,
            &scope,
            &format!("{path}.agent.reasoningEffort"),
        )?),
        None => None,
    };
    let fairness_key = match &agent.fairness_key {
        Some(source) => Some(graph::eval_string(
            source,
            &scope,
            &format!("{path}.agent.fairnessKey"),
        )?),
        None => None,
    };
    let session = match &agent.session {
        Some(target) => {
            let key =
                graph::eval_string(&target.key, &scope, &format!("{path}.agent.session.key"))?;
            daimyo_types::session::validate_session_key(&key)
                .map_err(|err| format!("{path}.agent.session.key: {err}"))?;
            Some(EvaluatedSessionTarget {
                key,
                on_missing: target.on_missing.unwrap_or_default(),
                on_closed: target.on_closed.unwrap_or_default(),
                idle_ttl: target.idle_ttl.map(|d| d.to_std()),
                max_lifetime: target.max_lifetime.map(|d| d.to_std()),
            })
        }
        None => None,
    };
    Ok(AgentCall {
        agent: agent
            .agent
            .parse()
            .map_err(|err| format!("{path}.agent.agent: {err}"))?,
        operation: agent
            .operation
            .parse()
            .map_err(|err| format!("{path}.agent.operation: {err}"))?,
        input,
        endpoint,
        model,
        reasoning_effort,
        priority: agent.priority,
        fairness_key,
        memory: agent.memory.clone(),
        session,
    })
}

/// Asks task admission to start attempt `attempt` of the `agent` step at `path`.
async fn start_agent(
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    path: &str,
    call: &AgentCall,
    attempt: i32,
) -> Result<SessionTurnOutcome, Problem> {
    let org: OrgName = run.org_id.parse().map_err(into_problem)?;
    let project: ProjectName = run.project.parse().map_err(into_problem)?;
    if let Some(session) = &call.session {
        let principal = workflow_session_principal(run)?;
        return deps
            .tasks
            .start_session_turn(
                &principal,
                SessionTurnRequest {
                    org,
                    project,
                    agent: call.agent.clone(),
                    operation: call.operation.clone(),
                    endpoint: call.endpoint.clone(),
                    key: session.key.clone(),
                    on_missing: session.on_missing,
                    on_closed: session.on_closed,
                    idle_ttl: session.idle_ttl,
                    max_lifetime: session.max_lifetime,
                    input: call.input.clone(),
                    idempotency_key: launcher::idempotency_key(&run.id, path, attempt),
                    trigger: TriggerInfo::new(TriggerKind::Workflow, run.principal.clone())
                        .with_workflow_run_id(run.id.clone()),
                    memory: call.memory.clone(),
                },
            )
            .await;
    }
    let principal = workflow_principal(run)?;
    deps.tasks
        .start_task(
            &principal,
            CreateTaskRequest {
                memory: call.memory.clone(),
                org,
                project,
                agent: call.agent.clone(),
                operation: call.operation.clone(),
                input: call.input.clone(),
                endpoint: call.endpoint.clone(),
                idempotency_key: launcher::idempotency_key(&run.id, path, attempt),
                trigger: TriggerInfo::new(TriggerKind::Workflow, run.principal.clone())
                    .with_workflow_run_id(run.id.clone()),
                model: call.model.clone(),
                reasoning_effort: call.reasoning_effort.clone(),
                deadline: None,
                deadline_cap: run.deadline,
                priority: call.priority,
                fairness_key: call.fairness_key.clone(),
            },
        )
        .await
        .map(SessionTurnOutcome::Started)
}

/// When the next admission of a refused step is due. The first refusal waits
/// the minimum; each later one doubles the previous wait up to the maximum.
/// Nothing waits past the run's deadline, so the run still times out on time.
fn next_admission_at(
    now: DateTime<Utc>,
    previous: Option<&timers::TimerRow>,
    deadline: Option<DateTime<Utc>>,
) -> DateTime<Utc> {
    let floor = chrono::Duration::seconds(QUOTA_RETRY_MIN_SECS);
    let cap = chrono::Duration::seconds(QUOTA_RETRY_MAX_SECS);
    let wait = match previous {
        None => floor,
        Some(timer) => ((timer.due_at - timer.created_at).max(floor) * 2).min(cap),
    };
    let due = now + wait;
    deadline.map_or(due, |deadline| due.min(deadline))
}

/// Keeps an `agent` step pending after task admission refused it for the org's
/// quota (§8.2). The attempt holds no task; its timer wakes the run to ask
/// admission again. `pending` is the row a refused retry already holds, or
/// `None` for the first refusal, which inserts it.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn defer_admission(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    step_id: &str,
    step_type: &str,
    attempt: i32,
    input: &Value,
    endpoint: Option<&str>,
    problem: &Problem,
    pending: Option<&WorkflowStepRow>,
) -> Result<(), Problem> {
    let error = problem
        .detail
        .clone()
        .unwrap_or_else(|| problem.title.clone());
    let previous = match pending.and_then(|row| row.timer_id.as_deref()) {
        Some(id) => timers::get(conn, id).await.map_err(into_problem)?,
        None => None,
    };
    let timer_id = ulid::Ulid::generate().to_string();
    let due_at = next_admission_at(Utc::now(), previous.as_ref(), run.deadline);
    timers::insert(
        conn,
        &timer_id,
        &run.org_id,
        due_at,
        KIND_WORKFLOW_STEP,
        &format!("{}/{path}", run.id),
    )
    .await
    .map_err(into_problem)?;
    if pending.is_some() {
        workflow_steps::defer(conn, &run.id, path, attempt, &timer_id, &error)
            .await
            .map_err(into_problem)?;
        return Ok(());
    }
    workflow_steps::insert_pending(
        conn,
        &NewWorkflowStep {
            workflow_run_id: run.id.clone(),
            org: run.org_id.clone(),
            step_path: path.to_owned(),
            step_id: step_id.to_owned(),
            step_type: step_type.to_owned(),
            input: Some(input.clone()),
            task_id: None,
            approval_id: None,
            timer_id: Some(timer_id),
            swarm_id: None,
            endpoint: endpoint.map(str::to_owned),
        },
        attempt,
        &error,
    )
    .await
    .map_err(into_problem)?;
    let org: OrgName = run.org_id.parse().map_err(into_problem)?;
    let project: ProjectName = run.project.parse().map_err(into_problem)?;
    emit_step(
        conn,
        &org,
        &project,
        &run.workflow,
        &run.id,
        path,
        step_type,
        "pending",
        attempt,
        None,
        Some(&error),
    )
    .await
}

/// Keeps an `agent` step attempt pending after admission refused it for the
/// org's quota (§8.2); see [`defer_admission`].
#[allow(clippy::too_many_arguments)]
async fn defer_agent(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    step_id: &str,
    attempt: i32,
    call: &AgentCall,
    problem: &Problem,
    pending: Option<&WorkflowStepRow>,
) -> Result<(), Problem> {
    defer_admission(
        conn,
        run,
        path,
        step_id,
        "agent",
        attempt,
        &call.input,
        call.endpoint.as_deref(),
        problem,
        pending,
    )
    .await
}

/// Whether a pending attempt's admission timer has fired or come due.
pub(crate) async fn admission_due(
    conn: &mut PgConnection,
    row: &WorkflowStepRow,
) -> Result<bool, Problem> {
    let Some(timer_id) = row.timer_id.as_deref() else {
        return Ok(false);
    };
    let Some(timer) = timers::get(conn, timer_id).await.map_err(into_problem)? else {
        return Ok(false);
    };
    Ok(timer.fired_at.is_some() || timer.due_at <= Utc::now())
}

/// Starts a pending attempt on `task_id`, which admission accepted on
/// `endpoint` (§8.2).
pub(crate) async fn admit_pending(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
    task_id: &str,
    endpoint: &str,
) -> Result<(), Problem> {
    workflow_steps::admit(
        conn,
        &run.id,
        &row.step_path,
        row.attempt,
        task_id,
        endpoint,
    )
    .await
    .map_err(into_problem)?;
    emit_step_state(conn, run, row, "running", None, None).await
}

/// Asks admission again for a `pending` `agent` step once its timer is due
/// (§8.2). Returns whether the attempt moved on (it started, or it failed), so
/// the advance re-evaluates the run. A refusal that is not a quota fails the
/// attempt, so retry and `onFailure` apply; an unavailable store is returned
/// so the advance is retried.
async fn retry_deferred_agent(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    rows: &[WorkflowStepRow],
    row: &WorkflowStepRow,
) -> Result<bool, Problem> {
    if !admission_due(conn, row).await? {
        return Ok(false);
    }
    let Some(step) = graph::find_step(spec, &row.step_path) else {
        return Ok(false);
    };
    let StepKind::Agent(agent) = &step.kind else {
        return Ok(false);
    };
    let indexed = graph::index_steps(rows);
    let call = match agent_call(run, spec, &indexed, &row.step_path, agent) {
        Ok(call) => call,
        Err(error) => {
            fail_step(conn, run, row, &error).await?;
            return Ok(true);
        }
    };
    match start_agent(deps, run, &row.step_path, &call, row.attempt).await {
        Ok(SessionTurnOutcome::Started(started)) => {
            let endpoint = call.endpoint.clone().unwrap_or_else(|| "stable".to_owned());
            admit_pending(conn, run, row, started.id.as_str(), &endpoint).await?;
            Ok(true)
        }
        Ok(SessionTurnOutcome::Dropped { reason }) => {
            complete_step(
                conn,
                run,
                row,
                &json!({ "dropped": true, "reason": reason }),
            )
            .await?;
            Ok(true)
        }
        Err(problem) if problem.kind == ProblemKind::QuotaExceeded => {
            defer_agent(
                conn,
                run,
                &row.step_path,
                &row.step_id,
                row.attempt,
                &call,
                &problem,
                Some(row),
            )
            .await?;
            Ok(false)
        }
        Err(problem) if problem.kind == ProblemKind::Unavailable => Err(problem),
        Err(problem) => {
            let error = problem.detail.unwrap_or(problem.title);
            fail_step(conn, run, row, &error).await?;
            Ok(true)
        }
    }
}

/// Holds a queued `swarm` step attempt `pending` while its keyed swarm is busy
/// (`onBusy: queue`). Arms a backstop timer so missed wakeups still retry; the
/// step's own `timeout` clock does not start until the swarm admits it.
#[allow(clippy::too_many_arguments)]
async fn defer_swarm(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    step_id: &str,
    attempt: i32,
    call: &SwarmCall,
    swarm_id: &SwarmId,
    pending: Option<&WorkflowStepRow>,
) -> Result<(), Problem> {
    let error = format!("waiting for busy swarm {swarm_id}");
    let previous = match pending.and_then(|row| row.timer_id.as_deref()) {
        Some(id) => timers::get(conn, id).await.map_err(into_problem)?,
        None => None,
    };
    let timer_id = ulid::Ulid::generate().to_string();
    let due_at = next_admission_at(Utc::now(), previous.as_ref(), run.deadline);
    timers::insert(
        conn,
        &timer_id,
        &run.org_id,
        due_at,
        KIND_WORKFLOW_STEP,
        &format!("{}/{path}", run.id),
    )
    .await
    .map_err(into_problem)?;
    if pending.is_some() {
        workflow_steps::defer(conn, &run.id, path, attempt, &timer_id, &error)
            .await
            .map_err(into_problem)?;
        return Ok(());
    }
    let input = swarm_step_input_json(None, call);
    workflow_steps::insert_pending_swarm(
        conn,
        &NewWorkflowStep {
            workflow_run_id: run.id.clone(),
            org: run.org_id.clone(),
            step_path: path.to_owned(),
            step_id: step_id.to_owned(),
            step_type: "swarm".to_owned(),
            input: Some(input),
            task_id: None,
            approval_id: None,
            timer_id: Some(timer_id),
            swarm_id: Some(swarm_id.to_string()),
            endpoint: None,
        },
        attempt,
        &error,
    )
    .await
    .map_err(into_problem)?;
    let org: OrgName = run.org_id.parse().map_err(into_problem)?;
    let project: ProjectName = run.project.parse().map_err(into_problem)?;
    emit_step(
        conn,
        &org,
        &project,
        &run.workflow,
        &run.id,
        path,
        "swarm",
        "pending",
        attempt,
        None,
        Some(&error),
    )
    .await
}

/// Retries a queued `pending` `swarm` step (`onBusy: queue`) once woken by
/// `on_swarm_event`, a peer step finishing, or its backstop timer.
async fn retry_queued_swarm(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    rows: &[WorkflowStepRow],
    row: &WorkflowStepRow,
) -> Result<bool, Problem> {
    let Some(step) = graph::find_step(spec, &row.step_path) else {
        return Ok(false);
    };
    let StepKind::Swarm(swarm_step) = &step.kind else {
        return Ok(false);
    };
    let indexed = graph::index_steps(rows);
    let call = match swarm_call(run, spec, &indexed, &row.step_path, swarm_step) {
        Ok(call) => call,
        Err(error) => {
            fail_step(conn, run, row, &error).await?;
            return Ok(true);
        }
    };
    let (principal, req) = build_swarm_start_request(run, &row.step_path, row.attempt, &call)?;
    match deps.tasks.start_swarm_step(&principal, req).await {
        Ok(SwarmStepStartOutcome::Started(started)) => {
            let input = swarm_step_input_json(Some(&started), &call);
            if workflow_steps::admit_swarm(
                conn,
                &run.id,
                &row.step_path,
                row.attempt,
                started.swarm_id.as_str(),
                &input,
            )
            .await
            .map_err(into_problem)?
            {
                emit_step_state(conn, run, row, "running", None, None).await?;
                schedule_timeout(conn, run, &row.step_path, step, row.attempt).await?;
            }
            Ok(true)
        }
        Ok(SwarmStepStartOutcome::Busy { swarm_id }) => {
            if admission_due(conn, row).await? {
                defer_swarm(
                    conn,
                    run,
                    &row.step_path,
                    &row.step_id,
                    row.attempt,
                    &call,
                    &swarm_id,
                    Some(row),
                )
                .await?;
            }
            Ok(false)
        }
        Ok(SwarmStepStartOutcome::Dropped { reason }) => {
            complete_step(
                conn,
                run,
                row,
                &json!({ "dropped": true, "reason": reason }),
            )
            .await?;
            Ok(true)
        }
        Err(problem) if problem.kind == ProblemKind::Unavailable => Err(problem),
        Err(problem) => {
            let error = problem.detail.unwrap_or(problem.title);
            fail_step(conn, run, row, &error).await?;
            Ok(true)
        }
    }
}

/// Flags the earliest queued `pending` `swarm` step waiting on `swarm_id` so
/// FIFO handoff happens immediately without waiting for the backstop timer.
async fn wake_queued_swarms(conn: &mut PgConnection, swarm_id: &str) -> Result<(), Problem> {
    if let Some(next_pending) = workflow_steps::find_pending_by_swarm(conn, swarm_id)
        .await
        .map_err(into_problem)?
        .into_iter()
        .next()
    {
        workflow_runs::flag_for_advance(conn, &next_pending.workflow_run_id)
            .await
            .map_err(into_problem)?;
    }
    Ok(())
}

pub(crate) enum LoadSpecError {
    /// Unrecoverable snapshot error (missing pin/snapshot or unreadable JSON):
    /// the run must be failed cleanly and its active resources released.
    Permanent(String),
    /// Transient store error: keep the run retryable.
    Transient(Problem),
}

pub(crate) async fn load_spec_checked(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
) -> Result<WorkflowSpec, LoadSpecError> {
    let Some(hash) = workflow_runs::spec_hash(conn, &run.id)
        .await
        .map_err(|err| LoadSpecError::Transient(into_problem(err)))?
    else {
        return Err(LoadSpecError::Permanent(format!(
            "workflow run {} has no pinned spec snapshot for {} generation {}",
            run.id, run.workflow, run.generation
        )));
    };
    let Some(raw_spec) = workflows::get_snapshot(conn, &run.org_id, &hash)
        .await
        .map_err(|err| LoadSpecError::Transient(into_problem(err)))?
    else {
        return Err(LoadSpecError::Permanent(format!(
            "workflow snapshot {hash} for {} is missing",
            run.workflow
        )));
    };
    serde_json::from_value(raw_spec).map_err(|err| {
        LoadSpecError::Permanent(format!(
            "workflow snapshot {hash} for {} cannot be deserialized: {err}",
            run.workflow
        ))
    })
}

pub(crate) async fn load_spec(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
) -> Result<WorkflowSpec, Problem> {
    match load_spec_checked(conn, run).await {
        Ok(spec) => Ok(spec),
        Err(LoadSpecError::Transient(err)) => Err(err),
        Err(LoadSpecError::Permanent(reason)) => {
            Err(Problem::new(ProblemKind::Conflict).with_detail(reason))
        }
    }
}

/// Fails and cleans up an active (`pending` or `running`) step whose path no
/// longer exists in the run's spec, so it can never remain stranded or block
/// queued waiters on a keyed swarm.
async fn fail_orphaned_step(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
    orphans: &mut Vec<Orphan>,
) -> Result<bool, Problem> {
    if let Some(approval_id) = &row.approval_id
        && approvals::cancel(conn, approval_id)
            .await
            .map_err(into_problem)?
        && let Some(approval) = approvals::get(conn, approval_id)
            .await
            .map_err(into_problem)?
    {
        crate::approvals::audit_terminal_approval(conn, &approval, "canceled").await?;
        emit_approval_state(conn, run, approval_id, &row.step_path, "canceled", None).await?;
    }
    let error = format!("step path {} is missing from workflow spec", row.step_path);
    if !fail_step(conn, run, row, &error).await? {
        return Ok(false);
    }
    if let Some(child) = stop_step_work(conn, run, row, orphans).await? {
        cancel_runs(conn, vec![child], orphans).await?;
    }
    Ok(true)
}

/// Completes running steps whose task, approval, timer or child workflow
/// already finished, and fails steps whose `timeout` passed. A matched
/// `waitEvent` step is completed by [`WorkflowEngine::on_event`] itself.
async fn reconcile(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    rows: &[WorkflowStepRow],
    orphans: &mut Vec<Orphan>,
) -> Result<bool, Problem> {
    let mut changed = false;
    for row in rows {
        if row.state == WorkflowStepState::Pending {
            if graph::find_step(spec, &row.step_path).is_none() {
                if fail_orphaned_step(conn, run, row, orphans).await? {
                    changed = true;
                }
                continue;
            }
            if row.step_type == "swarm" {
                // Queued on a busy keyed swarm (`onBusy: queue`): step timeout
                // starts only once admitted (`started_at = now()`); run.deadline
                // still bounds total queue wait.
                if retry_queued_swarm(conn, deps, run, spec, rows, row).await? {
                    changed = true;
                }
                continue;
            }
            // A refused agent step waits here until its admission timer is due (§8.2).
            if step_timed_out(conn, run, spec, row, orphans).await?
                || retry_deferred_agent(conn, deps, run, spec, rows, row).await?
            {
                changed = true;
            }
            continue;
        }
        if row.state != WorkflowStepState::Running {
            continue;
        }
        if step_timed_out(conn, run, spec, row, orphans).await? {
            changed = true;
            continue;
        }
        let Some(step) = graph::find_step(spec, &row.step_path) else {
            if fail_orphaned_step(conn, run, row, orphans).await? {
                changed = true;
            }
            continue;
        };
        match &step.kind {
            StepKind::Board(_) | StepKind::Await(_) => {
                let scope =
                    graph::scope_at(spec, &run.input, &graph::index_steps(rows), &row.step_path)
                        .map_err(into_problem)?
                        .with_run(crate::continuation::metadata(run));
                match crate::wait::check(
                    run,
                    &row.step_path,
                    &scope,
                    conn,
                    row.input.as_ref().unwrap_or(&Value::Null),
                )
                .await
                {
                    Ok(Some(output)) => {
                        complete_step(conn, run, row, &output).await?;
                        changed = true;
                    }
                    Ok(None) => {}
                    Err(StartError::Step(error)) => {
                        fail_step(conn, run, row, &error).await?;
                        changed = true;
                    }
                    Err(StartError::Unavailable(e)) => return Err(e),
                }
            }
            StepKind::Agent(_) => {
                if let Some(task_id) = &row.task_id {
                    let id = task_id.parse().map_err(into_problem)?;
                    let task = deps.tasks.task_state(&id).await?;
                    let state = task.state;
                    if !state.is_terminal() {
                        continue;
                    }
                    if state == TaskState::Succeeded {
                        let output = task.value.unwrap_or(Value::Null);
                        complete_step(conn, run, row, &output).await?;
                    } else {
                        let error = format!("agent task {task_id} {state}");
                        fail_step(conn, run, row, &error).await?;
                    }
                    changed = true;
                }
            }
            StepKind::Approval(_) => {
                if let Some(approval_id) = &row.approval_id {
                    let Some(approval) = approvals::get(conn, approval_id)
                        .await
                        .map_err(into_problem)?
                    else {
                        continue;
                    };
                    match approval.state {
                        ApprovalState::Open => {
                            if approval.expires_at.is_some_and(|at| Utc::now() >= at)
                                && approvals::expire(conn, approval_id)
                                    .await
                                    .map_err(into_problem)?
                            {
                                crate::approvals::audit_terminal_approval(
                                    conn, &approval, "expired",
                                )
                                .await?;
                                emit_approval_state(
                                    conn,
                                    run,
                                    &approval.id,
                                    &approval.step_path,
                                    "expired",
                                    None,
                                )
                                .await?;
                                fail_step(conn, run, row, graph::EXPIRED_ERROR).await?;
                                changed = true;
                            }
                        }
                        ApprovalState::Resolved => {
                            let output = json!({
                                "decision": approval.decision,
                                "values": approval.values,
                                "resolvedBy": approval.resolved_by,
                            });
                            complete_step(conn, run, row, &output).await?;
                            changed = true;
                        }
                        ApprovalState::Expired => {
                            fail_step(conn, run, row, graph::EXPIRED_ERROR).await?;
                            changed = true;
                        }
                        ApprovalState::Canceled => {
                            fail_step(conn, run, row, graph::CANCELED_ERROR).await?;
                            changed = true;
                        }
                    }
                }
            }
            StepKind::Timer(_) => {
                if let Some(timer_id) = &row.timer_id {
                    let Some(timer) = timers::get(conn, timer_id).await.map_err(into_problem)?
                    else {
                        continue;
                    };
                    if timer.fired_at.is_some() || timer.due_at <= Utc::now() {
                        if timer.fired_at.is_none() {
                            timers::fire(conn, timer_id).await.map_err(into_problem)?;
                        }
                        complete_step(conn, run, row, &json!({"firedAt": Utc::now()})).await?;
                        changed = true;
                    }
                }
            }
            StepKind::Workflow(_) => {
                if let Some(child) = row.input.as_ref().and_then(|input| input.get("child")) {
                    let child_id = child.as_str().unwrap_or("");
                    if let Some(child_run) = workflow_runs::follow(conn, child_id, false)
                        .await
                        .map_err(into_problem)?
                        && child_run.state.is_terminal()
                    {
                        if child_run.state == WorkflowRunState::Succeeded {
                            let output = child_run.output.clone().unwrap_or(Value::Null);
                            complete_step(conn, run, row, &output).await?;
                        } else {
                            fail_step(
                                conn,
                                run,
                                row,
                                &format!("workflow {child_id} {}", child_run.state),
                            )
                            .await?;
                        }
                        changed = true;
                    }
                }
            }
            StepKind::Swarm(swarm_step) => {
                if let Some(swarm_id) = &row.swarm_id {
                    let id: SwarmId = swarm_id.parse().map_err(into_problem)?;
                    let kickoff_seq = row
                        .input
                        .as_ref()
                        .and_then(|input| input.get("kickoffSeq"))
                        .and_then(Value::as_i64)
                        .unwrap_or(0);
                    let close_on_complete = row
                        .input
                        .as_ref()
                        .and_then(|input| input.get("closeOnComplete"))
                        .and_then(Value::as_bool)
                        .unwrap_or(true);
                    match deps.tasks.swarm_step_state(&id, kickoff_seq).await {
                        Ok(snapshot)
                            if snapshot.state == SwarmState::Closed || snapshot.quiescent =>
                        {
                            let last_owner_message = snapshot
                                .owner_messages
                                .last()
                                .and_then(|msg| msg.get("body"))
                                .cloned()
                                .unwrap_or(Value::Null);
                            let parsed_result = if let Some(schema) = &swarm_step.output_schema {
                                match validate_swarm_step_result(&last_owner_message, &schema.0) {
                                    Ok(parsed) => Some(parsed),
                                    Err(err) => {
                                        fail_step(conn, run, row, &err).await?;
                                        if close_on_complete && snapshot.state == SwarmState::Open {
                                            orphans.push(Orphan::Swarm {
                                                principal: swarm_step_principal(run, row)?,
                                                swarm: id,
                                            });
                                        }
                                        changed = true;
                                        continue;
                                    }
                                }
                            } else {
                                None
                            };
                            let reported_state =
                                if close_on_complete && snapshot.state == SwarmState::Open {
                                    SwarmState::Closed.as_str()
                                } else {
                                    snapshot.state.as_str()
                                };
                            let mut output = json!({
                                "swarmId": swarm_id,
                                "state": reported_state,
                                "ownerMessages": snapshot.owner_messages,
                                "lastOwnerMessage": last_owner_message,
                                "items": snapshot.items,
                                "settledSpendUsd": snapshot.settled_spend_usd,
                            });
                            if let (Some(result), Some(map)) =
                                (parsed_result, output.as_object_mut())
                            {
                                map.insert("result".to_owned(), result);
                            }
                            complete_step(conn, run, row, &output).await?;
                            if close_on_complete && snapshot.state == SwarmState::Open {
                                orphans.push(Orphan::Swarm {
                                    principal: swarm_step_principal(run, row)?,
                                    swarm: id,
                                });
                            }
                            changed = true;
                        }
                        Ok(_) => {}
                        Err(err) if err.kind == ProblemKind::NotFound => {
                            fail_step(conn, run, row, &format!("swarm {swarm_id} not found"))
                                .await?;
                            changed = true;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            _ => {}
        }
    }
    Ok(changed)
}

/// Fails a running step whose own `timeout` passed (§11.1), stopping what it
/// waits on: an approval expires (§11.4), an event wait closes, an agent
/// task and a child workflow run are canceled.
async fn step_timed_out(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    row: &WorkflowStepRow,
    orphans: &mut Vec<Orphan>,
) -> Result<bool, Problem> {
    let Some(step) = graph::find_step(spec, &row.step_path) else {
        return Ok(false);
    };
    if let StepKind::Call(call) = &step.kind {
        let deadline = row.started_at + call_timeout(call, step.timeout).to_time_delta();
        if Utc::now() >= deadline {
            return fail_step(conn, run, row, graph::CALL_OUTCOME_UNKNOWN).await;
        }
        return Ok(false);
    }
    let Some(timeout) = step.timeout else {
        return Ok(false);
    };
    let deadline = row.started_at + timeout.to_time_delta();
    if let Some(task) = &row.task_id {
        // The turn's wait for a place in a lease group is no part of the
        // timeout: once it began, the step's start had moved.
        let (waits, moved) = daimyo_store::lease_groups::step_waits(conn, task)
            .await
            .map_err(into_problem)?;
        if waits {
            return Ok(false);
        }
        if moved && Utc::now() < deadline {
            let id = format!(
                "{}/{}:{}",
                run.id,
                row.step_path,
                deadline.timestamp_micros()
            );
            let target = format!("{}/{}", run.id, row.step_path);
            timers::insert_once(
                conn,
                &id,
                &run.org_id,
                deadline,
                KIND_WORKFLOW_STEP,
                &target,
            )
            .await
            .map_err(into_problem)?;
        }
    }
    if Utc::now() < deadline {
        return Ok(false);
    }
    let mut error = graph::TIMEOUT_ERROR;
    if let Some(approval_id) = &row.approval_id
        && approvals::expire(conn, approval_id)
            .await
            .map_err(into_problem)?
    {
        let approval = approvals::get(conn, approval_id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| into_problem("expired approval disappeared"))?;
        crate::approvals::audit_terminal_approval(conn, &approval, "expired").await?;
        emit_approval_state(conn, run, approval_id, &row.step_path, "expired", None).await?;
        error = graph::EXPIRED_ERROR;
    }
    if !fail_step(conn, run, row, error).await? {
        return Ok(false);
    }
    if let Some(child) = stop_step_work(conn, run, row, orphans).await? {
        cancel_runs(conn, vec![child], orphans).await?;
    }
    Ok(true)
}

/// Stops what a step that ended early (timed out, or canceled with its run)
/// was waiting on: its open event wait closes and its agent task joins
/// `orphans`. Returns the child workflow run a `workflow` step started, for
/// the caller to cancel through [`cancel_runs`]. Approvals are expired or
/// canceled by the caller, which knows which.
async fn stop_step_work(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
    orphans: &mut Vec<Orphan>,
) -> Result<Option<String>, Problem> {
    if let Some(task) = &row.task_id {
        orphans.push(Orphan::Task {
            principal: workflow_principal(run)?,
            task: task.parse().map_err(into_problem)?,
        });
    }
    if let Some(swarm) = &row.swarm_id
        && row
            .input
            .as_ref()
            .and_then(|input| input.get("closeOnComplete"))
            .and_then(Value::as_bool)
            .unwrap_or(true)
    {
        orphans.push(Orphan::Swarm {
            principal: swarm_step_principal(run, row)?,
            swarm: swarm.parse().map_err(into_problem)?,
        });
    }
    if row.step_type == "waitEvent"
        && let Some(wait) = event_waits::get_open_for_step(conn, &run.id, &row.step_path)
            .await
            .map_err(into_problem)?
    {
        event_waits::delete(conn, &wait.id)
            .await
            .map_err(into_problem)?;
    }
    if row.step_type != "workflow" {
        return Ok(None);
    }
    Ok(row
        .input
        .as_ref()
        .and_then(|input| input.get("child"))
        .and_then(Value::as_str)
        .map(str::to_owned))
}

/// Cancels workflow runs started by `workflow` steps that ended early, and
/// every run those started in turn. Iterative, so a nested call chain needs
/// no recursive future.
async fn cancel_runs(
    conn: &mut PgConnection,
    mut pending: Vec<String>,
    orphans: &mut Vec<Orphan>,
) -> Result<(), Problem> {
    while let Some(id) = pending.pop() {
        let Some(child) = workflow_runs::follow(conn, &id, true)
            .await
            .map_err(into_problem)?
        else {
            continue;
        };
        if child.state.is_terminal() {
            continue;
        }
        let grandchildren = finish_one(
            conn,
            &child,
            WorkflowRunState::Canceled,
            Some("canceled"),
            None,
            orphans,
        )
        .await?;
        pending.extend(grandchildren);
    }
    Ok(())
}

/// Why a step could not start.
pub(crate) enum StartError {
    /// The step itself cannot start: its CEL did not evaluate, or task
    /// admission refused it. The step attempt fails with this message, so
    /// retry, `onFailure` or the run's failure apply (§11.1).
    Step(String),
    /// The store or a service is unavailable; the advance rolls back and is
    /// retried.
    Unavailable(Problem),
}

impl From<Problem> for StartError {
    fn from(problem: Problem) -> Self {
        Self::Unavailable(problem)
    }
}

/// Maps a refusal from task admission: only `unavailable` is retried as a
/// whole advance; anything else (invalid input, policy, quota) fails the step.
pub(crate) fn admission_error(problem: Problem) -> StartError {
    if problem.kind == ProblemKind::Unavailable {
        return StartError::Unavailable(problem);
    }
    StartError::Step(problem.detail.unwrap_or(problem.title))
}

// A step timeout bounds the entire attempt, including credential lookup.
fn call_timeout(
    call: &daimyo_types::crd::CallStep,
    step: Option<daimyo_types::crd::Duration>,
) -> daimyo_types::crd::Duration {
    call.timeout
        .into_iter()
        .chain(step)
        .min()
        .unwrap_or_else(|| {
            daimyo_types::crd::Duration::from_secs(call::DEFAULT_CALL_TIMEOUT.as_secs())
        })
}

/// Ephemeral dispatch permission. Never reconstruct this from a running
/// row: after a crash the upstream may already have committed a mutation.
struct PendingCall {
    path: String,
    attempt: i32,
    resolved: call::ResolvedCall,
    org_openbao_path: Option<String>,
    deadline: DateTime<Utc>,
}

impl PendingCall {
    async fn dispatch(
        self,
        deps: &WorkflowDeps,
        run: &WorkflowRunRow,
        spec: &WorkflowSpec,
    ) -> Result<(), Problem> {
        let identity = call::CallIdentity {
            org: run.org_id.clone(),
            project: run.project.clone(),
            kind: "workflow",
            caller: run.workflow.clone(),
            run: run.id.clone(),
            swarm_id: None,
        };
        let deadline = run
            .deadline
            .map_or(self.deadline, |end| end.min(self.deadline));
        let remaining = (deadline - Utc::now()).to_std().unwrap_or_default();
        let result = if remaining.is_zero() {
            Err(graph::CALL_OUTCOME_UNKNOWN.to_owned())
        } else {
            tokio::time::timeout(
                remaining,
                call::execute_resolved(
                    &deps.http,
                    &*deps.secrets,
                    self.org_openbao_path.as_deref(),
                    deps.task_issuer.as_deref(),
                    Some(&identity),
                    &spec.grants,
                    &self.resolved,
                    remaining,
                    &self.path,
                ),
            )
            .await
            .map_or_else(
                |_| Err(graph::CALL_OUTCOME_UNKNOWN.to_owned()),
                |result| result.map_err(|error| error.to_string()),
            )
        };

        let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
        let Some(current) = workflow_runs::get_for_update(&mut tx, &run.id)
            .await
            .map_err(into_problem)?
        else {
            return Ok(());
        };
        if current.state != WorkflowRunState::Running {
            return Ok(());
        }
        let mut orphans = Vec::new();
        if current.deadline.is_some_and(|end| Utc::now() >= end) {
            finish_run(
                &mut tx,
                &current,
                WorkflowRunState::TimedOut,
                Some("timeout"),
                None,
                &mut orphans,
            )
            .await?;
        } else {
            let Some(row) = workflow_steps::get(&mut tx, &run.id, &self.path, self.attempt)
                .await
                .map_err(into_problem)?
            else {
                return Ok(());
            };
            if row.state != WorkflowStepState::Running {
                return Ok(());
            }
            if Utc::now() >= self.deadline {
                fail_step(&mut tx, &current, &row, graph::CALL_OUTCOME_UNKNOWN).await?;
            } else {
                match result {
                    Ok(execution) => {
                        // Persist only the existing redacted request projection.
                        let input =
                            daimyo_store::jsonb::value(&execution.input).map_err(into_problem)?;
                        sqlx::query(
                            "UPDATE workflow_steps SET input=$4
                                     WHERE workflow_run_id=$1 AND step_path=$2
                                       AND attempt=$3 AND state='running'",
                        )
                        .bind(&run.id)
                        .bind(&row.step_path)
                        .bind(row.attempt)
                        .bind(&*input)
                        .execute(&mut *tx)
                        .await
                        .map_err(into_problem)?;
                        complete_step(&mut tx, &current, &row, &execution.output).await?;
                    }
                    Err(error) => {
                        fail_step(&mut tx, &current, &row, &error).await?;
                    }
                }
            }
            workflow_runs::flag_for_advance(&mut tx, &run.id)
                .await
                .map_err(into_problem)?;
        }
        tx.commit().await.map_err(into_problem)?;
        cancel_orphans(deps, orphans).await;
        Ok(())
    }
}

async fn start_step(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    ready: &graph::ReadyStep,
    orphans: &mut Vec<Orphan>,
    calls: &mut Vec<PendingCall>,
) -> Result<(), StartError> {
    let (path, step, attempt) = (ready.path.as_str(), &ready.step, ready.attempt);
    let rows = workflow_steps::list_by_run(conn, &run.id)
        .await
        .map_err(into_problem)?;
    let indexed = graph::index_steps(&rows);
    let scope = graph::scope_at(spec, &run.input, &indexed, path)
        .map_err(StartError::Step)?
        .with_run(crate::continuation::metadata(run));
    // Condition branches encode the choice in the sign of `attempt`.
    let (attempt, taken) = if matches!(step.kind, StepKind::Condition { .. }) {
        (1, graph::condition_taken(attempt))
    } else {
        (attempt.max(1), true)
    };
    if let Some(existing) = workflow_steps::get(conn, &run.id, path, attempt)
        .await
        .map_err(into_problem)?
    {
        // Crash resume: the row exists, so reconcile rather than insert again.
        let _ = existing;
        return Ok(());
    }
    match &step.kind {
        StepKind::Agent(agent) => {
            let call = agent_call(run, spec, &indexed, path, agent).map_err(StartError::Step)?;
            match start_agent(deps, run, path, &call, attempt).await {
                Ok(SessionTurnOutcome::Started(started)) => {
                    // Admission's default endpoint (§8.2) when the step names none.
                    let started_endpoint =
                        call.endpoint.clone().unwrap_or_else(|| "stable".to_owned());
                    insert_step(
                        conn,
                        run,
                        path,
                        &step.id,
                        "agent",
                        attempt,
                        Some(call.input.clone()),
                        Some(StepTask {
                            id: started.id.to_string(),
                            endpoint: started_endpoint,
                        }),
                        None,
                        None,
                    )
                    .await?;
                }
                Ok(SessionTurnOutcome::Dropped { reason }) => {
                    insert_step(
                        conn,
                        run,
                        path,
                        &step.id,
                        "agent",
                        attempt,
                        Some(call.input.clone()),
                        None,
                        None,
                        None,
                    )
                    .await?;
                    let row = workflow_steps::get(conn, &run.id, path, attempt)
                        .await
                        .map_err(into_problem)?
                        .ok_or_else(|| into_problem("dropped agent step vanished"))?;
                    complete_step(
                        conn,
                        run,
                        &row,
                        &json!({ "dropped": true, "reason": reason }),
                    )
                    .await?;
                }
                // A quota refusal is transient (§8.2): the step waits, pending, for capacity.
                Err(problem) if problem.kind == ProblemKind::QuotaExceeded => {
                    defer_agent(conn, run, path, &step.id, attempt, &call, &problem, None).await?;
                }
                Err(problem) => return Err(admission_error(problem)),
            }
        }
        StepKind::Approval(approval) => {
            let title =
                graph::eval_string(&approval.title, &scope, &format!("{path}.approval.title"))
                    .map_err(StartError::Step)?;
            let description = match &approval.description {
                Some(source) => Some(
                    graph::eval_string(source, &scope, &format!("{path}.approval.description"))
                        .map_err(StartError::Step)?,
                ),
                None => None,
            };
            let id = ulid::Ulid::generate().to_string();
            let expires_at = step
                .timeout
                .map(|timeout| Utc::now() + timeout.to_time_delta());
            approvals::insert(
                conn,
                &NewApproval {
                    id: id.clone(),
                    org: run.org_id.clone(),
                    project: run.project.clone(),
                    workflow_run_id: run.id.clone(),
                    step_path: path.to_owned(),
                    title,
                    description,
                    assignees: approval.assignees.clone(),
                    form: approval.form.clone().into(),
                    decisions: approval.decisions.clone(),
                    expires_at,
                },
            )
            .await
            .map_err(into_problem)?;
            insert_step(
                conn,
                run,
                path,
                &step.id,
                "approval",
                attempt,
                None,
                None,
                Some(id.clone()),
                None,
            )
            .await?;
            emit_approval_state(conn, run, &id, path, "open", None).await?;
            if approval.wait == Some(false) {
                if let Some(at) = expires_at {
                    schedule_deadline(conn, run, path, at).await?;
                }
                return immediate(conn, run, path, attempt, json!({"approvalId":id})).await;
            }
        }
        StepKind::WaitEvent(wait) => {
            let deadline = step
                .timeout
                .map(|timeout| Utc::now() + timeout.to_time_delta());
            let resolved = wait
                .resolved_source()
                .map_err(|err| Problem::new(ProblemKind::InvalidInput).with_detail(err))?;
            match &resolved {
                daimyo_types::trigger_source::TriggerSource::Nats { subject } => {
                    insert_event_wait(conn, run, path, subject, wait.filter.as_deref(), deadline)
                        .await?;
                }
                other => {
                    if matches!(
                        other,
                        daimyo_types::trigger_source::TriggerSource::McpEvent(_)
                            | daimyo_types::trigger_source::TriggerSource::ObservedRead(_)
                    ) {
                        return Err(StartError::from(
                            Problem::new(ProblemKind::InvalidInput).with_detail(
                                "waitEvent MCP/observedRead sources require an explicit agent grant binding",
                            ),
                        ));
                    }
                    let wait_id = ulid::Ulid::generate().to_string();
                    let sub_id = ulid::Ulid::generate().to_string();
                    let synthetic_subject = format!("daimyo.{}.obs.wait.{wait_id}", run.org_id);
                    let src_json = serde_json::to_value(other).map_err(into_problem)?;
                    let org: OrgName = run
                        .org_id
                        .parse()
                        .map_err(|_| Problem::new(ProblemKind::Internal).with_detail("bad org"))?;
                    let owner_principal = if let Some(uid) = run.principal.strip_prefix("user:") {
                        Principal::User {
                            org,
                            id: uid.to_owned(),
                            groups: Vec::new(),
                        }
                    } else {
                        Principal::Service {
                            org,
                            id: run.principal.clone(),
                        }
                    };
                    let owner_json =
                        serde_json::to_value(&owner_principal).map_err(into_problem)?;
                    let reader_key = daimyo_store::event_subscriptions::compute_reader_key(
                        &run.org_id,
                        &run.principal,
                        &src_json,
                        "wait_event",
                        "incremental",
                    );
                    let target_ref = json!({
                        "workflowRunId": run.id,
                        "stepPath": path,
                        "waitId": wait_id,
                        "subject": synthetic_subject,
                    });
                    let wait_sub_name = format!("wait-{}", wait_id.to_ascii_lowercase());
                    let upsert_res = daimyo_store::event_subscriptions::upsert(
                        conn,
                        &daimyo_store::event_subscriptions::UpsertEventSubscription {
                            id: &sub_id,
                            org_id: &run.org_id,
                            project: &run.project,
                            name: &wait_sub_name,
                            owner_sub: &run.principal,
                            owner_principal: &owner_json,
                            created_by: &run.principal,
                            target_kind: "wait_event",
                            target_ref: &target_ref,
                            target_ref_key: &wait_id,
                            source: &src_json,
                            reader_key: &reader_key,
                            filter: wait.filter.as_deref(),
                            input_expr: None,
                            policy: None,
                            expires_at: deadline,
                            next_check_at: Some(Utc::now()),
                            expected_revision: None,
                            bound_agent: None,
                            bound_task_id: None,
                            max_per_owner: 10_000,
                            max_per_agent: None,
                        },
                    )
                    .await
                    .map_err(into_problem)?;
                    match upsert_res {
                        daimyo_store::event_subscriptions::UpsertResult::Saved { .. } => {}
                        daimyo_store::event_subscriptions::UpsertResult::RevisionConflict {
                            actual,
                        } => {
                            return Err(StartError::from(
                                Problem::new(ProblemKind::Conflict).with_detail(format!(
                                    "waitEvent subscription revision conflict ({actual})"
                                )),
                            ));
                        }
                        daimyo_store::event_subscriptions::UpsertResult::LimitReached => {
                            return Err(StartError::from(
                                Problem::new(ProblemKind::Conflict)
                                    .with_detail("waitEvent subscription limit reached"),
                            ));
                        }
                    }
                    // Capture the exact head cursor at wait creation time for
                    // PostgreSQL-backed task and session streams so events arriving
                    // before the first ObservationRunner tick are never missed (R4-4).
                    // If a task is already terminal, query its latest `daimyo.task.state.v1`
                    // events descending (no 500-event ceiling!) and rewind right before
                    // the matching event so tick 1 wakes.
                    if let daimyo_types::trigger_source::TriggerSource::Native(native) = other {
                        let initial_cursor = match native.event {
                            daimyo_types::trigger_source::NativeEventKind::TaskEvents => {
                                if let Some(raw_tid) = native.task_id.as_deref()
                                    && let Ok(task_id) =
                                        raw_tid.parse::<daimyo_types::ids::TaskId>()
                                {
                                    let head_seq =
                                        daimyo_store::task_events::head_sequence(conn, &task_id)
                                            .await
                                            .map_err(into_problem)?;
                                    let mut start_seq = head_seq;
                                    if let Some(task_row) = daimyo_store::tasks::get(conn, &task_id)
                                        .await
                                        .map_err(into_problem)?
                                        && task_row.state.is_terminal()
                                    {
                                        let rows: Vec<(i64, Value)> = sqlx::query_as(
                                            "SELECT sequence, event FROM task_events \
                                             WHERE task_id = $1 AND event->>'type' = 'daimyo.task.state.v1' \
                                             ORDER BY sequence DESC LIMIT 20",
                                        )
                                        .bind(task_id.as_str())
                                        .fetch_all(&mut *conn)
                                        .await
                                        .map_err(into_problem)?;
                                        let compiled_filter = wait
                                            .filter
                                            .as_deref()
                                            .and_then(|f| daimyo_expr::Expr::compile(f).ok());
                                        for (seq, ev_json) in rows {
                                            let matches_filter = match &compiled_filter {
                                                None => true,
                                                Some(expr) => {
                                                    let scope = daimyo_expr::Scope::new()
                                                        .with_event(ev_json);
                                                    expr.eval_bool(&scope, "waitEvent.filter")
                                                        .unwrap_or(false)
                                                }
                                            };
                                            if matches_filter {
                                                start_seq = (seq - 1).max(0);
                                                break;
                                            }
                                        }
                                    }
                                    Some(crate::native_events::encode_cursor(
                                        "task",
                                        task_id.as_str(),
                                        start_seq,
                                    ))
                                } else {
                                    None
                                }
                            }
                            daimyo_types::trigger_source::NativeEventKind::SessionEvents => {
                                if let Some(raw_sid) = native.session_id.as_deref()
                                    && let Ok(session_id) =
                                        raw_sid.parse::<daimyo_types::ids::SessionId>()
                                {
                                    daimyo_store::sessions::sync_log(conn, &session_id)
                                        .await
                                        .map_err(into_problem)?;
                                    let head_seq = daimyo_store::sessions::head_log_sequence(
                                        conn,
                                        &session_id,
                                    )
                                    .await
                                    .map_err(into_problem)?;
                                    Some(crate::native_events::encode_cursor(
                                        "session",
                                        session_id.as_str(),
                                        head_seq,
                                    ))
                                } else {
                                    None
                                }
                            }
                            _ => None,
                        };
                        if let Some(cursor) = initial_cursor {
                            sqlx::query(
                                "UPDATE event_subscriptions \
                                 SET cursor = $2, checkpoint_established = true, updated_at = now() \
                                 WHERE id = $1",
                            )
                            .bind(&sub_id)
                            .bind(&cursor)
                            .execute(&mut *conn)
                            .await
                            .map_err(into_problem)?;
                        }
                    }
                    let _ = daimyo_store::log_wake::notify_work(conn, "observations").await;
                    event_waits::insert_with_source(
                        conn,
                        &wait_id,
                        &run.org_id,
                        &synthetic_subject,
                        &src_json,
                        Some(&sub_id),
                        wait.filter.as_deref(),
                        &run.id,
                        path,
                        deadline,
                    )
                    .await
                    .map_err(into_problem)?;
                }
            }
            insert_step(
                conn,
                run,
                path,
                &step.id,
                "waitEvent",
                attempt,
                None,
                None,
                None,
                None,
            )
            .await?;
        }
        StepKind::Timer(timer) => {
            let due_at = match (&timer.duration, &timer.until) {
                (Some(duration), _) => Utc::now() + duration.to_time_delta(),
                (None, Some(until)) => {
                    let value = graph::eval_string(until, &scope, &format!("{path}.timer.until"))
                        .map_err(StartError::Step)?;
                    value.parse::<DateTime<Utc>>().map_err(|err| {
                        StartError::Step(format!("{path}.timer.until: {value:?}: {err}"))
                    })?
                }
                (None, None) => Utc::now(),
            };
            let id = ulid::Ulid::generate().to_string();
            timers::insert(
                conn,
                &id,
                &run.org_id,
                due_at,
                KIND_WORKFLOW_STEP,
                &format!("{}/{path}", run.id),
            )
            .await
            .map_err(into_problem)?;
            insert_step(
                conn,
                run,
                path,
                &step.id,
                "timer",
                attempt,
                None,
                None,
                None,
                Some(id.clone()),
            )
            .await?;
            // A timer that is already due (a zero duration, or `until` in the
            // past) completes in this transaction; a future one waits for the
            // timer loop to flag the run.
            if due_at <= Utc::now() {
                timers::fire(conn, &id).await.map_err(into_problem)?;
                let row = workflow_steps::get(conn, &run.id, path, attempt)
                    .await
                    .map_err(into_problem)?
                    .ok_or_else(|| into_problem("timer step vanished"))?;
                complete_step(conn, run, &row, &json!({"firedAt": due_at})).await?;
            }
        }
        StepKind::Workflow(call) => {
            if let Some(t) = call.signal.as_ref().or(call.cancel.as_ref()) {
                let access = if call.signal.is_some() {
                    crate::wait::TargetAccess::Signal(deps.tasks.as_ref())
                } else {
                    crate::wait::TargetAccess::SamePrincipal
                };
                let ids = crate::wait::targets(conn, run, &scope, t, access).await?;
                let output = if call.signal.is_some() {
                    let [id] = ids.as_slice() else {
                        return Err(StartError::Step("signal needs one target".into()));
                    };
                    let input = graph::eval_input(
                        t.input.as_deref().unwrap_or("null"),
                        &scope,
                        "workflow.signal.input",
                    )
                    .map_err(StartError::Step)?;
                    crate::signals::deliver(
                        conn,
                        id,
                        &run.principal,
                        Some(&format!("{}/{}", run.id, path)),
                        t.name.as_deref().unwrap_or_default(),
                        &input,
                        false,
                    )
                    .await
                    .map_err(admission_error)?
                } else {
                    cancel_runs(conn, ids.clone(), orphans).await?;
                    json!({"runs":ids})
                };
                insert_step(
                    conn, run, path, &step.id, "workflow", attempt, None, None, None, None,
                )
                .await?;
                return immediate(conn, run, path, attempt, output).await;
            }

            let input = match &call.input {
                Some(source) => {
                    graph::eval_input(source, &scope, &format!("{path}.workflow.input"))
                        .map_err(StartError::Step)?
                }
                None => Value::Object(Default::default()),
            };
            let child = start_child(conn, run, spec, &call.workflow, input.clone()).await?;
            insert_step(
                conn,
                run,
                path,
                &step.id,
                "workflow",
                attempt,
                Some(json!({"child": child, "input": input})),
                None,
                None,
                None,
            )
            .await?;
            let policy = if call.wait == Some(false) {
                call.on_parent_close.unwrap_or_default()
            } else {
                daimyo_types::crd::ClosePolicy::Cancel
            };
            sqlx::query(
                "UPDATE workflow_runs SET parent_run_id=$2,parent_close_policy=$3 WHERE id=$1",
            )
            .bind(&child)
            .bind(&run.id)
            .bind(json!(policy).as_str())
            .execute(&mut *conn)
            .await
            .map_err(into_problem)?;
            if call.wait == Some(false) {
                immediate(conn, run, path, attempt, json!({"runId":child})).await?;
            }
            workflow_runs::flag_for_advance(conn, &child)
                .await
                .map_err(into_problem)?;
        }
        StepKind::AcquireLease(ask) => {
            let principal = workflow_principal(run)?;
            let project = run.project.parse().map_err(into_problem)?;
            deps.tasks
                .authorize_workflow_lease(&principal, &project, &run.workflow)
                .await
                .map_err(admission_error)?;
            let mut resolved = ask.clone();
            if let Some(expr) = ask.resource_expr() {
                let role = format!("{path}.acquireLease.resource");
                let value = graph::eval_input(expr, &scope, &role).map_err(StartError::Step)?;
                let Value::String(resource) = value else {
                    return Err(StartError::Step(format!(
                        "{role} must evaluate to a string"
                    )));
                };
                resolved.resource = resource;
            }
            daimyo_types::crd::WorkflowLeaseStep::validate_resource(&resolved.resource)
                .map_err(|e| StartError::Step(format!("{path}.acquireLease.resource {e}")))?;
            let lease = daimyo_store::leases::acquire_for_workflow(
                conn,
                &run.id,
                path,
                &resolved.resource,
                ask.release_on.unwrap_or_default(),
            )
            .await
            .map_err(into_problem)?
            .ok_or_else(|| StartError::Step("project lease is busy".into()))?;
            insert_step(
                conn,
                run,
                path,
                &step.id,
                "acquireLease",
                attempt,
                Some(json!(resolved)),
                None,
                None,
                None,
            )
            .await?;
            let row = workflow_steps::get(conn, &run.id, path, attempt)
                .await
                .map_err(into_problem)?
                .ok_or_else(|| into_problem("lease step vanished"))?;
            complete_step(conn,run,&row,&json!({"resource":lease.resource,"scope":"project","fencingToken":lease.fencing_token})).await?;
        }
        StepKind::Call(call_step) => {
            let org_openbao_path = orgs::get(conn, &run.org_id)
                .await
                .map_err(into_problem)?
                .and_then(|row| serde_json::from_value::<OrgSpec>(row.spec).ok())
                .map(|org| org.secrets.openbao_path);
            let resolved = call::resolve(call_step, &scope, path).map_err(StartError::Step)?;
            insert_step(
                conn, run, path, &step.id, "call", attempt, None, None, None, None,
            )
            .await?;
            let row = workflow_steps::get(conn, &run.id, path, attempt)
                .await
                .map_err(into_problem)?
                .ok_or_else(|| into_problem("call step vanished"))?;
            let timeout = call_timeout(call_step, step.timeout);
            let deadline = row.started_at + timeout.to_time_delta();
            schedule_deadline(conn, run, path, deadline).await?;
            calls.push(PendingCall {
                path: row.step_path,
                attempt,
                resolved,
                org_openbao_path,
                deadline,
            });
            return Ok(());
        }
        StepKind::Swarm(swarm_step) => {
            let call =
                swarm_call(run, spec, &indexed, path, swarm_step).map_err(StartError::Step)?;
            let (principal, req) = build_swarm_start_request(run, path, attempt, &call)?;
            if call.owned {
                let bootstrap = match &swarm_step.bootstrap {
                    Some(expr) => {
                        graph::eval_input(expr, &scope, &format!("{path}.swarm.bootstrap"))
                            .map_err(StartError::Step)?
                    }
                    None => json!({}),
                };
                // Roll back even a late kickoff refusal before fail_start records
                // the failed attempt. Releasing the savepoint is not a commit.
                let mut save = sqlx::Acquire::begin(&mut *conn)
                    .await
                    .map_err(into_problem)?;
                let policy = swarm_step
                    .on_parent_close
                    .unwrap_or(daimyo_types::crd::ClosePolicy::Cancel);
                let swarm = match deps
                    .tasks
                    .create_owned_swarm(&mut save, &principal, &run.id, policy, req, bootstrap)
                    .await
                {
                    Ok(id) => id,
                    Err(problem) => {
                        save.rollback().await.map_err(into_problem)?;
                        return Err(admission_error(problem));
                    }
                };
                save.commit().await.map_err(into_problem)?;
                insert_swarm_step(
                    conn,
                    run,
                    path,
                    &step.id,
                    attempt,
                    Some(json!({"wait":false,"onParentClose":policy})),
                    Some(swarm.to_string()),
                )
                .await?;
                let row = workflow_steps::get(conn, &run.id, path, attempt)
                    .await
                    .map_err(into_problem)?
                    .ok_or_else(|| into_problem("owned swarm step vanished"))?;
                return Ok(complete_step(conn, run, &row, &json!({"swarmId":swarm})).await?);
            }
            match deps.tasks.start_swarm_step(&principal, req).await {
                Ok(SwarmStepStartOutcome::Started(started)) => {
                    insert_swarm_step(
                        conn,
                        run,
                        path,
                        &step.id,
                        attempt,
                        Some(swarm_step_input_json(Some(&started), &call)),
                        Some(started.swarm_id.to_string()),
                    )
                    .await?;
                }
                Ok(SwarmStepStartOutcome::Busy { swarm_id }) => {
                    defer_swarm(conn, run, path, &step.id, attempt, &call, &swarm_id, None).await?;
                }
                Ok(SwarmStepStartOutcome::Dropped { reason }) => {
                    insert_swarm_step(
                        conn,
                        run,
                        path,
                        &step.id,
                        attempt,
                        Some(swarm_step_input_json(None, &call)),
                        None,
                    )
                    .await?;
                    let row = workflow_steps::get(conn, &run.id, path, attempt)
                        .await
                        .map_err(into_problem)?
                        .ok_or_else(|| into_problem("dropped swarm step vanished"))?;
                    complete_step(
                        conn,
                        run,
                        &row,
                        &json!({ "dropped": true, "reason": reason }),
                    )
                    .await?;
                }
                Err(problem) => return Err(admission_error(problem)),
            }
        }
        StepKind::Condition { .. } => {
            insert_step(
                conn,
                run,
                path,
                &step.id,
                "condition",
                attempt,
                Some(json!({"taken": taken})),
                None,
                None,
                None,
            )
            .await?;
            // A condition records its choice; the chosen branch is a child
            // path the next advance starts, and the row stays running until
            // that branch settles (`graph::settled_containers`).
        }
        StepKind::Map(map) => {
            let items = graph::eval_input(&map.items, &scope, &format!("{path}.map.items"))
                .map_err(StartError::Step)?;
            insert_step(
                conn,
                run,
                path,
                &step.id,
                "map",
                attempt,
                Some(json!({"items": items})),
                None,
                None,
                None,
            )
            .await?;
            // The row records the item list the next advance starts elements
            // from; it stays running until every element settles
            // (`graph::settled_containers`).
        }
        StepKind::Board(_) | StepKind::Await(_) => {
            let snapshot =
                crate::wait::start(deps.tasks.as_ref(), conn, run, &scope, &step.kind).await?;
            insert_step(
                conn,
                run,
                path,
                &step.id,
                graph::step_type_name(&step.kind),
                attempt,
                Some(snapshot),
                None,
                None,
                None,
            )
            .await?;
        }
        StepKind::Machine(m) => {
            let visit = graph::initial_visit(m, &scope).map_err(StartError::Step)?;
            insert_step(
                conn,
                run,
                path,
                &step.id,
                "machine",
                attempt,
                Some(json!({"visits":[visit]})),
                None,
                None,
                None,
            )
            .await?;
        }
        StepKind::Parallel(_) | StepKind::Loop(_) => {
            insert_step(
                conn,
                run,
                path,
                &step.id,
                graph::step_type_name(&step.kind),
                attempt,
                None,
                None,
                None,
                None,
            )
            .await?;
        }
    }
    schedule_timeout(conn, run, path, step, attempt).await?;
    Ok(())
}

/// Schedules a durable timer at a running step's `timeout` (§11.1), which is
/// also an approval's expiry (§11.4) and an event wait's deadline. When it
/// fires, the timer loop flags the run and the advance fails the step, so
/// retry, `onFailure` or the run's failure follow without anything else
/// waking the run.
async fn schedule_timeout(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    step: &WorkflowStep,
    attempt: i32,
) -> Result<(), Problem> {
    let Some(timeout) = step.timeout else {
        return Ok(());
    };
    let Some(row) = workflow_steps::get(conn, &run.id, path, attempt)
        .await
        .map_err(into_problem)?
    else {
        return Ok(());
    };
    if row.state != WorkflowStepState::Running {
        return Ok(());
    }
    // Due at the same instant `step_timed_out` measures from, the row's
    // database start time, so the advance the timer wakes sees the timeout.
    schedule_deadline(conn, run, path, row.started_at + timeout.to_time_delta()).await
}

/// Arms the durable wake-up used by both graph and script step deadlines.
pub(crate) async fn schedule_deadline(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    deadline: DateTime<Utc>,
) -> Result<(), Problem> {
    timers::insert(
        conn,
        &ulid::Ulid::generate().to_string(),
        &run.org_id,
        deadline,
        KIND_WORKFLOW_STEP,
        &format!("{}/{path}", run.id),
    )
    .await
    .map_err(into_problem)
}

async fn start_child(
    conn: &mut PgConnection,
    parent: &WorkflowRunRow,
    _spec: &WorkflowSpec,
    name: &str,
    input: Value,
) -> Result<String, StartError> {
    let (child_row, child_spec_hash) = workflows::get_with_spec_hash(conn, &parent.org_id, name)
        .await
        .map_err(into_problem)?
        .ok_or_else(|| StartError::Step(format!("workflow {name} is not mirrored")))?;
    if child_row.project != parent.project || child_row.not_ready_reason.is_some() {
        return Err(StartError::Step("child workflow unavailable".into()));
    }
    let spec: WorkflowSpec = serde_json::from_value(child_row.spec).map_err(|err| {
        StartError::Step(format!("workflow {name} has an unreadable spec: {err}"))
    })?;
    crate::admission::validate_input(&spec, &input).map_err(admission_error)?;
    let id = ulid::Ulid::generate().to_string();
    let deadline = spec
        .timeout
        .map(|timeout| Utc::now() + timeout.to_time_delta());
    workflow_runs::insert(
        conn,
        &NewWorkflowRun {
            id: id.clone(),
            org: parent.org_id.clone(),
            project: parent.project.clone(),
            workflow: name.to_owned(),
            generation: child_row.generation,
            input,
            deadline,
            trigger: json!({"kind": "workflow", "by": parent.principal}),
            principal: parent.principal.clone(),
            act: parent.act.clone(),
        },
    )
    .await
    .map_err(into_problem)?;
    lease_groups::inherit_run_rank(conn, Ranked::Run(&parent.id), &id)
        .await
        .map_err(into_problem)?;
    if let Some(hash) = child_spec_hash.as_deref() {
        workflow_runs::set_spec_hash(conn, &id, hash)
            .await
            .map_err(into_problem)?;
    }
    let org: OrgName = parent.org_id.parse().map_err(into_problem)?;
    let project: ProjectName = parent.project.parse().map_err(into_problem)?;
    emit_run(conn, &org, &project, name, &id, "pending", None).await?;
    Ok(id)
}

pub(crate) fn workflow_principal(run: &WorkflowRunRow) -> Result<Principal, Problem> {
    // Agent steps run as the principal that started the workflow, so Cedar
    // sees that principal rather than a synthetic one.
    Ok(Principal::Service {
        org: run.org_id.parse().map_err(into_problem)?,
        id: run.principal.clone(),
    })
}

/// Converging owner principal for keyed session `agent` steps inside triggered
/// workflows (SPEC-0005 Stage 2): multiple triggers starting the same workflow
/// (`grafana.firing`, `grafana.resolved`, `cicada.landed`) converge on the same
/// `(org, project, agent, owner, key)` session.
fn workflow_session_principal(run: &WorkflowRunRow) -> Result<Principal, Problem> {
    if run.principal.starts_with("trigger:") {
        return Ok(Principal::Service {
            org: run.org_id.parse().map_err(into_problem)?,
            id: format!("workflow:{}/{}", run.project, run.workflow),
        });
    }
    workflow_principal(run)
}

fn swarm_step_principal(run: &WorkflowRunRow, row: &WorkflowStepRow) -> Result<Principal, Problem> {
    let keyed = row
        .input
        .as_ref()
        .and_then(|input| input.get("keyed"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if keyed {
        workflow_session_principal(run)
    } else {
        workflow_principal(run)
    }
}

/// One `swarm` step attempt's evaluated request (SPEC-0005 Stage 3).
struct SwarmCall {
    owned: bool,
    key: Option<String>,
    on_missing: daimyo_types::session::SessionMissingPolicy,
    on_closed: daimyo_types::session::SessionClosedPolicy,
    on_busy: daimyo_types::session::SwarmBusyPolicy,
    ttl: Option<Duration>,
    budget_usd: Option<f64>,
    member_turn_budget_usd: Option<f64>,
    max_hops: Option<u32>,
    max_members: Option<u32>,
    max_concurrent_sessions: Option<u32>,
    approvers: Vec<String>,
    members: Vec<SwarmStepMemberSpec>,
    to: Vec<String>,
    prompt: String,
    close_on_complete: bool,
    output_schema: Option<Value>,
}

fn build_swarm_start_request(
    run: &WorkflowRunRow,
    path: &str,
    attempt: i32,
    call: &SwarmCall,
) -> Result<(Principal, StartSwarmStepRequest), Problem> {
    let org: OrgName = run.org_id.parse().map_err(into_problem)?;
    let project: ProjectName = run.project.parse().map_err(into_problem)?;
    // An owned swarm uses the same principal as later board steps.
    let principal = if !call.owned && call.key.is_some() {
        workflow_session_principal(run)?
    } else {
        workflow_principal(run)?
    };
    let req = StartSwarmStepRequest {
        org,
        project,
        key: call.key.clone(),
        on_missing: call.on_missing,
        on_closed: call.on_closed,
        on_busy: call.on_busy,
        ttl: call.ttl,
        budget_usd: call.budget_usd,
        member_turn_budget_usd: call.member_turn_budget_usd,
        max_hops: call.max_hops,
        max_members: call.max_members,
        max_concurrent_sessions: call.max_concurrent_sessions,
        approvers: call.approvers.clone(),
        members: call.members.clone(),
        to: call.to.clone(),
        prompt: call.prompt.clone(),
        idempotency_key: launcher::idempotency_key(&run.id, path, attempt),
        metadata: Some(json!({
            "workflow": run.workflow,
            "workflowRunId": run.id,
            "stepPath": path,
        })),
    };
    Ok((principal, req))
}

fn swarm_step_input_json(started: Option<&launcher::SwarmStepRef>, call: &SwarmCall) -> Value {
    let mut map = serde_json::Map::new();
    if let Some(started) = started {
        map.insert("swarmId".to_owned(), json!(started.swarm_id.as_str()));
        map.insert("kickoffSeq".to_owned(), json!(started.kickoff_seq));
    }
    map.insert("closeOnComplete".to_owned(), json!(call.close_on_complete));
    map.insert("keyed".to_owned(), json!(call.key.is_some()));
    map.insert("key".to_owned(), json!(call.key));
    map.insert("prompt".to_owned(), json!(call.prompt));
    if let Some(schema) = &call.output_schema {
        map.insert("outputSchema".to_owned(), schema.clone());
    }
    Value::Object(map)
}

fn validate_swarm_step_result(last_owner_message: &Value, schema: &Value) -> Result<Value, String> {
    let text = last_owner_message.as_str().ok_or_else(|| {
        "swarm settled without a message addressed to \"owner\" matching outputSchema".to_owned()
    })?;
    let parsed: Value = serde_json::from_str(text).map_err(|err| {
        format!("swarm owner message is not valid JSON matching outputSchema: {err}")
    })?;
    let validator = jsonschema::validator_for(schema)
        .map_err(|err| format!("invalid swarm outputSchema: {err}"))?;
    let problems: Vec<String> = validator
        .iter_errors(&parsed)
        .take(5)
        .map(|err| format!("{}: {err}", err.instance_path()))
        .collect();
    if !problems.is_empty() {
        return Err(format!(
            "swarm owner message failed outputSchema validation: {}",
            problems.join("; ")
        ));
    }
    Ok(parsed)
}

fn swarm_call(
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    indexed: &BTreeMap<String, WorkflowStepRow>,
    path: &str,
    step: &SwarmStep,
) -> Result<SwarmCall, String> {
    let scope = graph::scope_at(spec, &run.input, indexed, path)?
        .with_run(crate::continuation::metadata(run));
    let key = match &step.key {
        Some(source) => {
            let evaluated = graph::eval_string(source, &scope, &format!("{path}.swarm.key"))?;
            daimyo_types::session::validate_session_key(&evaluated)
                .map_err(|err| format!("{path}.swarm.key: {err}"))?;
            Some(evaluated)
        }
        None => None,
    };
    let prompt = if step.wait == Some(false) && step.prompt.is_empty() {
        String::new()
    } else {
        let prompt_val = graph::eval_input(&step.prompt, &scope, &format!("{path}.swarm.prompt"))?;
        let prompt = match prompt_val {
            Value::String(text) => text,
            other => serde_json::to_string(&other)
                .map_err(|err| format!("{path}.swarm.prompt: {err}"))?,
        };
        if prompt.trim().is_empty() {
            return Err(format!("{path}.swarm.prompt evaluated to an empty string"));
        }
        prompt
    };
    let mut members = Vec::with_capacity(step.members.len());
    for (index, member) in step.members.iter().enumerate() {
        let endpoint = match &member.endpoint {
            Some(source) => Some(graph::eval_string(
                source,
                &scope,
                &format!("{path}.swarm.members[{index}].endpoint"),
            )?),
            None => None,
        };
        members.push(SwarmStepMemberSpec {
            agent: member
                .agent
                .parse()
                .map_err(|err| format!("{path}.swarm.members[{index}].agent: {err}"))?,
            operation: member
                .operation
                .parse()
                .map_err(|err| format!("{path}.swarm.members[{index}].operation: {err}"))?,
            alias: member.alias.clone(),
            endpoint,
            idle_ttl: member.idle_ttl.map(|d| d.to_std()),
            turn_budget_usd: member.turn_budget_usd,
            warm: member.warm,
            reply_to: member.reply_to.clone(),
            memory: member.memory.clone(),
        });
    }
    let close_on_complete = step.close_on_complete.unwrap_or(key.is_none());
    let output_schema = step.output_schema.as_ref().map(|schema| schema.0.clone());
    let prompt = if let Some(schema) = &output_schema {
        let schema_text = serde_json::to_string_pretty(schema).unwrap_or_default();
        format!(
            "{prompt}\n\n<output_schema>\nWhen posting your final reply with `to: [\"owner\"]`, the message `body` MUST be a single raw JSON value (no markdown code fences) conforming to this JSON Schema:\n{schema_text}\n</output_schema>"
        )
    } else {
        prompt
    };
    let on_busy = step.on_busy.unwrap_or_else(|| {
        if key.is_some() {
            daimyo_types::session::SwarmBusyPolicy::Queue
        } else {
            daimyo_types::session::SwarmBusyPolicy::Inject
        }
    });
    Ok(SwarmCall {
        owned: step.wait == Some(false),
        key,
        on_missing: step.on_missing.unwrap_or_default(),
        on_closed: step.on_closed.unwrap_or_default(),
        on_busy,
        ttl: step.ttl.map(|d| d.to_std()),
        budget_usd: step.budget_usd,
        member_turn_budget_usd: step.member_turn_budget_usd,
        max_hops: step.max_hops,
        max_members: step.max_members,
        max_concurrent_sessions: step.max_concurrent_sessions,
        approvers: step.approvers.clone(),
        members,
        to: step.to.clone(),
        prompt,
        close_on_complete,
        output_schema,
    })
}

/// The task an `agent` step started and the endpoint it was admitted on.
pub(crate) struct StepTask {
    pub(crate) id: String,
    pub(crate) endpoint: String,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_step(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    id: &str,
    step_type: &str,
    attempt: i32,
    input: Option<Value>,
    task: Option<StepTask>,
    approval_id: Option<String>,
    timer_id: Option<String>,
) -> Result<(), Problem> {
    let (task_id, endpoint) = match task {
        Some(task) => (Some(task.id), Some(task.endpoint)),
        None => (None, None),
    };
    workflow_steps::insert(
        conn,
        &NewWorkflowStep {
            workflow_run_id: run.id.clone(),
            org: run.org_id.clone(),
            step_path: path.to_owned(),
            step_id: id.to_owned(),
            step_type: step_type.to_owned(),
            input,
            task_id,
            approval_id,
            timer_id,
            swarm_id: None,
            endpoint,
        },
        attempt,
    )
    .await
    .map_err(into_problem)?;
    let org: OrgName = run.org_id.parse().map_err(into_problem)?;
    let project: ProjectName = run.project.parse().map_err(into_problem)?;
    emit_step(
        conn,
        &org,
        &project,
        &run.workflow,
        &run.id,
        path,
        step_type,
        "running",
        attempt,
        None,
        None,
    )
    .await
}

async fn insert_swarm_step(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    id: &str,
    attempt: i32,
    input: Option<Value>,
    swarm_id: Option<String>,
) -> Result<(), Problem> {
    workflow_steps::insert(
        conn,
        &NewWorkflowStep {
            workflow_run_id: run.id.clone(),
            org: run.org_id.clone(),
            step_path: path.to_owned(),
            step_id: id.to_owned(),
            step_type: "swarm".to_owned(),
            input,
            task_id: None,
            approval_id: None,
            timer_id: None,
            swarm_id,
            endpoint: None,
        },
        attempt,
    )
    .await
    .map_err(into_problem)?;
    let org: OrgName = run.org_id.parse().map_err(into_problem)?;
    let project: ProjectName = run.project.parse().map_err(into_problem)?;
    emit_step(
        conn,
        &org,
        &project,
        &run.workflow,
        &run.id,
        path,
        "swarm",
        "running",
        attempt,
        None,
        None,
    )
    .await
}

pub(crate) async fn complete_step(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
    output: &Value,
) -> Result<(), Problem> {
    if !workflow_steps::complete(conn, &run.id, &row.step_path, row.attempt, output)
        .await
        .map_err(into_problem)?
    {
        return Ok(());
    }
    emit_step_state(conn, run, row, "succeeded", Some(output), None).await?;
    if row.step_type == "swarm"
        && let Some(swarm_id) = row.swarm_id.as_deref()
    {
        wake_queued_swarms(conn, swarm_id).await?;
    }
    Ok(())
}

/// Fails a running step attempt; `false` when it was no longer running.
pub(crate) async fn fail_step(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
    error: &str,
) -> Result<bool, Problem> {
    if !workflow_steps::fail(conn, &run.id, &row.step_path, row.attempt, error)
        .await
        .map_err(into_problem)?
    {
        return Ok(false);
    }
    emit_step_state(conn, run, row, "failed", None, Some(error)).await?;
    if row.step_type == "swarm"
        && let Some(swarm_id) = row.swarm_id.as_deref()
    {
        wake_queued_swarms(conn, swarm_id).await?;
    }
    Ok(true)
}

pub(crate) async fn emit_step_state(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
    state: &str,
    output: Option<&Value>,
    error: Option<&str>,
) -> Result<(), Problem> {
    let org: OrgName = run.org_id.parse().map_err(into_problem)?;
    let project: ProjectName = run.project.parse().map_err(into_problem)?;
    emit_step(
        conn,
        &org,
        &project,
        &run.workflow,
        &run.id,
        &row.step_path,
        &row.step_type,
        state,
        row.attempt,
        output.map(StepOutput::Result),
        error,
    )
    .await
}

pub(crate) async fn emit_approval_state(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    id: &str,
    step_path: &str,
    state: &str,
    decision: Option<&str>,
) -> Result<(), Problem> {
    let org: OrgName = run.org_id.parse().map_err(into_problem)?;
    let project: ProjectName = run.project.parse().map_err(into_problem)?;
    emit_approval(
        conn, &org, &project, id, &run.id, step_path, state, decision,
    )
    .await
}

/// Moves a run to terminal state `to`. Everything the run still waits on
/// stops in the same transaction, including child workflow runs; agent tasks
/// to cancel are pushed onto `orphans` for [`cancel_orphans`] once the
/// transaction commits.
pub(crate) async fn finish_run(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    to: WorkflowRunState,
    failure: Option<&str>,
    output: Option<&Value>,
    orphans: &mut Vec<Orphan>,
) -> Result<(), Problem> {
    let children = finish_one(conn, run, to, failure, output, orphans).await?;
    cancel_runs(conn, children, orphans).await
}

/// [`finish_run`] for one run; returns the child workflow runs its
/// canceled `workflow` steps started, for [`cancel_runs`].
async fn finish_one(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    to: WorkflowRunState,
    failure: Option<&str>,
    output: Option<&Value>,
    orphans: &mut Vec<Orphan>,
) -> Result<Vec<String>, Problem> {
    let from = if run.state == WorkflowRunState::Pending {
        WorkflowRunState::Pending
    } else {
        WorkflowRunState::Running
    };
    if !workflow_runs::transition(conn, &run.id, from, to, failure, output, true)
        .await
        .map_err(into_problem)?
    {
        return Ok(Vec::new());
    }
    orphans.push(Orphan::OwnerEnded {
        run: run.id.clone(),
    });
    daimyo_store::board::close(conn, &run.id)
        .await
        .map_err(into_problem)?;
    workflow_trigger_keys::release_trigger_key_for_run(conn, &run.id)
        .await
        .map_err(into_problem)?;
    let children = cancel_children(conn, run, orphans).await?;
    let org: OrgName = run.org_id.parse().map_err(into_problem)?;
    let project: ProjectName = run.project.parse().map_err(into_problem)?;
    emit_run(
        conn,
        &org,
        &project,
        &run.workflow,
        &run.id,
        to.as_str(),
        failure,
    )
    .await?;
    // A parent may have snapshotted any earlier id in this child chain.
    sqlx::query("WITH RECURSIVE chain AS (
      SELECT id,parent_run_id FROM workflow_runs WHERE id=$1
      UNION ALL SELECT r.id,r.parent_run_id FROM workflow_runs r JOIN chain c ON r.successor_run_id=c.id
    ) UPDATE workflow_runs r SET needs_advance=true
      WHERE r.state='running' AND r.org_id=$2 AND (r.id IN (SELECT parent_run_id FROM chain)
      OR EXISTS (SELECT FROM workflow_steps s, chain c WHERE s.workflow_run_id=r.id
        AND s.state='running' AND s.step_type='await' AND s.input @>
        jsonb_build_object('any',jsonb_build_array(jsonb_build_object('ids',jsonb_build_array(c.id))))))")
    .bind(&run.id).bind(&run.org_id).execute(&mut *conn).await.map_err(into_problem)?;
    // A child finishing must wake its parent workflow step.
    if let Some(parent) = workflow_steps::find_child_workflow(conn, &run.id)
        .await
        .map_err(into_problem)?
    {
        workflow_runs::flag_for_advance(conn, &parent.workflow_run_id)
            .await
            .map_err(into_problem)?;
    }
    Ok(children)
}

/// Stops everything a run that just ended still waits on: open event waits
/// close, open approvals are canceled, and every running step is marked
/// `canceled` along with its agent task. Returns the child workflow runs of
/// the canceled steps.
async fn cancel_children(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    orphans: &mut Vec<Orphan>,
) -> Result<Vec<String>, Problem> {
    let linked = event_waits::open_subscription_ids_for_run(conn, &run.id)
        .await
        .map_err(into_problem)?;
    for sub_id in linked {
        let _ = daimyo_store::event_subscriptions::delete_by_id_if_wait(conn, &sub_id).await;
    }
    event_waits::delete_open_for_run(conn, &run.id)
        .await
        .map_err(into_problem)?;
    let approvals = approvals::list_open_by_run(conn, &run.id)
        .await
        .map_err(into_problem)?;
    for approval in approvals {
        if approvals::cancel(conn, &approval.id)
            .await
            .map_err(into_problem)?
        {
            crate::approvals::audit_terminal_approval(conn, &approval, "canceled").await?;
            emit_approval_state(
                conn,
                run,
                &approval.id,
                &approval.step_path,
                "canceled",
                None,
            )
            .await?;
        }
    }
    let canceled = workflow_steps::cancel_running(conn, &run.id, graph::CANCELED_ERROR)
        .await
        .map_err(into_problem)?;
    let mut children=sqlx::query_scalar::<_,String>("SELECT id FROM workflow_runs WHERE parent_run_id=$1 AND parent_close_policy='cancel' AND state IN ('pending','running')").bind(&run.id).fetch_all(&mut *conn).await.map_err(into_problem)?;
    for row in &canceled {
        emit_step_state(
            conn,
            run,
            row,
            "canceled",
            None,
            Some(graph::CANCELED_ERROR),
        )
        .await?;
        if row.step_type == "swarm"
            && let Some(swarm_id) = row.swarm_id.as_deref()
        {
            wake_queued_swarms(conn, swarm_id).await?;
        }
        children.extend(stop_step_work(conn, run, row, orphans).await?);
    }
    let linked: std::collections::BTreeSet<String> = orphans
        .iter()
        .filter_map(|orphan| match orphan {
            Orphan::Task { task, .. } => Some(task.to_string()),
            Orphan::Swarm { .. } | Orphan::OwnerEnded { .. } => None,
        })
        .collect();
    let unlinked = daimyo_store::tasks::active_by_workflow_run(conn, &run.id)
        .await
        .map_err(into_problem)?;
    for task_id in unlinked {
        if linked.contains(&task_id) {
            continue;
        }
        let Ok(task) = task_id.parse() else {
            continue;
        };
        orphans.push(Orphan::Task {
            principal: workflow_principal(run)?,
            task,
        });
    }
    Ok(children)
}

/// External workload work whose step ended without it (or a finished ephemeral
/// swarm that should auto-close after commit). Canceling/closing runs in its
/// own transaction, so it executes only after the workflow advance commits.
pub(crate) enum Orphan {
    Task {
        principal: Principal,
        task: TaskId,
    },
    Swarm {
        principal: Principal,
        swarm: SwarmId,
    },
    /// A run ended: its `cancel` swarms close (INV-SWARM-OWN-1). The
    /// engine's sweep closes any this misses.
    OwnerEnded {
        run: String,
    },
}

/// Cancels orphaned agent tasks and closes finished/canceled ephemeral swarms.
async fn cancel_orphans(deps: &WorkflowDeps, orphans: Vec<Orphan>) {
    for orphan in orphans {
        match orphan {
            Orphan::Task { principal, task } => {
                if let Err(err) = deps.tasks.cancel_task(&principal, &task).await {
                    warn!(
                        task = %task,
                        error = %err.detail.unwrap_or(err.title),
                        "workflow step task cancel failed"
                    );
                }
            }
            Orphan::OwnerEnded { run } => {
                if let Err(err) = deps.tasks.close_owned_swarms(&run).await {
                    warn!(
                        run = %run,
                        error = %err.detail.unwrap_or(err.title),
                        "closing the swarms of an ended run failed"
                    );
                }
            }
            Orphan::Swarm { principal, swarm } => {
                if let Err(err) = deps.tasks.close_swarm_step(&principal, &swarm).await {
                    warn!(
                        swarm = %swarm,
                        error = %err.detail.unwrap_or(err.title),
                        "workflow step swarm close failed"
                    );
                }
            }
        }
    }
}

/// Cancels a running workflow: open approvals and event waits close, running
/// steps are canceled, and their agent tasks and child workflow runs with
/// them.
pub async fn cancel_run(deps: &WorkflowDeps, id: &str) -> Result<WorkflowRunRow, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
    let Some(run) = workflow_runs::follow(&mut tx, id, true)
        .await
        .map_err(into_problem)?
    else {
        return Err(crate::error::not_found("workflow run", id));
    };
    let mut orphans = Vec::new();
    if !run.state.is_terminal() {
        finish_run(
            &mut tx,
            &run,
            WorkflowRunState::Canceled,
            Some("canceled"),
            None,
            &mut orphans,
        )
        .await?;
    }
    let updated = workflow_runs::get(&mut tx, &run.id)
        .await
        .map_err(into_problem)?
        .ok_or_else(|| crate::error::not_found("workflow run", id))?;
    tx.commit().await.map_err(into_problem)?;
    cancel_orphans(deps, orphans).await;
    Ok(updated)
}

/// Advances `id` until a round changes nothing, up to a small bound.
///
/// Tests use this instead of the polling loop so a run reaches the state its
/// inputs already determine.
pub async fn advance_until_idle(deps: &WorkflowDeps, id: &str) -> Result<(), Problem> {
    for _ in 0..16 {
        let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
        let before_rows = workflow_steps::list_by_run(&mut tx, id)
            .await
            .map_err(into_problem)?;
        let before = step_fingerprint(&before_rows);
        let state = workflow_runs::get(&mut tx, id)
            .await
            .map_err(into_problem)?
            .map(|row| row.state);
        drop(tx);
        advance_one(deps, id).await?;
        let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
        let after_rows = workflow_steps::list_by_run(&mut tx, id)
            .await
            .map_err(into_problem)?;
        let after = step_fingerprint(&after_rows);
        let now = workflow_runs::get(&mut tx, id)
            .await
            .map_err(into_problem)?
            .map(|row| row.state);
        if now.is_some_and(|state| state.is_terminal()) || after == before && now == state {
            return Ok(());
        }
    }
    Ok(())
}

/// The state of every step, so a round that only completes a step is not idle.
fn step_fingerprint(rows: &[WorkflowStepRow]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            format!(
                "{}:{}:{}:{}",
                row.step_path,
                row.state,
                row.attempt,
                row.input
                    .as_ref()
                    .and_then(|v| v.get("visits"))
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len)
            )
        })
        .collect()
}

async fn immediate(
    c: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    attempt: i32,
    output: Value,
) -> Result<(), StartError> {
    let row = workflow_steps::get(c, &run.id, path, attempt)
        .await
        .map_err(into_problem)?
        .ok_or_else(|| into_problem("missing step"))?;
    complete_step(c, run, &row, &output).await?;
    Ok(())
}
