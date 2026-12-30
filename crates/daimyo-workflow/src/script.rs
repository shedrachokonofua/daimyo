//! Script workflows (§11.5).
//!
//! A script workflow is an ordinary workflow run whose graph is one step: the
//! built-in `workflow-runner` job. The runner executes the script and reports
//! every `agent`, `approval`, `waitEvent` and `sleep` call here. Each call becomes a
//! workflow-step row through the same insert, completion, approval, event wait and timer
//! paths the graph engine uses (§11.3), keyed
//! `<workflow_run_id>/<phase path>/<call index>` — the call index is the
//! position of the call in a deterministic replay, or the caller's own `key`.
//!
//! A runner that dies is started again. A call whose step already succeeded
//! returns its stored output; a call still running re-attaches to its task,
//! approval, event subscription or timer. Nothing is created twice.

use chrono::{DateTime, Utc};
use daimyo_store::approvals::{self, ApprovalState, NewApproval};
use daimyo_store::timers::{self, KIND_WORKFLOW_STEP};
use daimyo_store::workflow_runs::{self, WorkflowRunRow, WorkflowRunState};
use daimyo_store::workflow_steps::{self, WorkflowStepRow, WorkflowStepState};
use daimyo_types::crd::{SCRIPT_CALLS_MAX, ScriptLanguage, ScriptWorkflow, WorkflowSpec};
use daimyo_types::ids::{AgentName, OperationName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{FailureReason, TaskState, TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgConnection;

use crate::engine::{self, WorkflowDeps};
use crate::error::{conflict, into_problem, invalid_input};
use crate::launcher::{self, CreateTaskRequest, TaskRef, TaskSnapshot};

/// The agent the engine starts to execute a script (§11.5).
pub const RUNNER_AGENT: &str = "workflow-runner";

/// The runner's job operation.
pub const RUNNER_OPERATION: &str = "job";

/// Step path of the runner task itself, inside the script run.
pub(crate) const RUNNER_STEP: &str = "script";

/// The phase path of a call made outside any `phase()` (§11.5).
pub(crate) const ROOT_PHASE: &str = ".";

/// Failure reasons retried by default when a script `agent()` call sets `retry`
/// without specifying `retryOn`.
///
/// Only transient runtime/infrastructure failures are included; caller-driven
/// cancellations, budget exhaustion, policy denials, schema mismatches, limits,
/// outcome rejections, availability holds, timeouts, and agent errors require
/// explicit opt-in (and `canceled`/`budget` are never retried).
pub const DEFAULT_RETRYABLE_REASONS: [FailureReason; 3] = [
    FailureReason::Start,
    FailureReason::Crash,
    FailureReason::Lost,
];

/// Default exponential backoff when a script `agent()` retry omits `backoff`.
fn default_retry_backoff() -> daimyo_types::crd::StepBackoff {
    daimyo_types::crd::StepBackoff {
        initial: daimyo_types::crd::Duration::from_secs(1),
        max: daimyo_types::crd::Duration::from_secs(30),
    }
}

/// Classified retry policy for a script `agent()` call (§11.5).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScriptAgentRetry {
    /// Total attempts allowed, including the first (must be `1..=SCRIPT_CALLS_MAX`).
    pub max_attempts: u32,
    /// Exponential backoff bounds between attempts (defaults to 1s..=30s).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff: Option<daimyo_types::crd::StepBackoff>,
    /// Structured [`FailureReason`] values eligible for retry; defaults to
    /// [`DEFAULT_RETRYABLE_REASONS`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_on: Option<Vec<FailureReason>>,
}

impl ScriptAgentRetry {
    /// Checks that `maxAttempts` is usable within the script call cap.
    fn validate(&self) -> Result<(), Problem> {
        if self.max_attempts == 0 || self.max_attempts > SCRIPT_CALLS_MAX {
            return Err(invalid_input(
                "retry.maxAttempts must be between 1 and the script call limit",
                vec![format!("retry.maxAttempts: {}", self.max_attempts)],
            ));
        }
        Ok(())
    }
}

/// One call a runner reports (§11.5).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ScriptCall {
    /// Start an agent task and wait for it.
    Agent {
        /// `project/agent` or `agent` in the workflow's own project.
        agent: String,
        /// Operation to execute.
        operation: String,
        /// The task input.
        input: Value,
        /// Endpoint to resolve; absent means `stable`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        /// Deadline for the child task.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout: Option<String>,
        /// Bounded per-task model override.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        /// Bounded per-task reasoning effort override.
        #[serde(
            default,
            rename = "reasoningEffort",
            skip_serializing_if = "Option::is_none"
        )]
        reasoning_effort: Option<String>,
        /// Optional classified retry policy using structured [`FailureReason`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry: Option<ScriptAgentRetry>,
    },
    /// Create an approval and wait for it to be resolved.
    Approval {
        /// The approval title.
        title: String,
        /// The approval description.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        /// Users or groups allowed to resolve it.
        assignees: Vec<String>,
        /// JSON Schema form the resolution values validate against.
        #[serde(default)]
        form: Value,
        /// Decisions the resolver may choose.
        decisions: Vec<String>,
    },
    /// Wait for a matching CloudEvent, returning the event as output.
    WaitEvent {
        /// CloudEvent type to match.
        #[serde(rename = "type")]
        event_type: String,
        /// Event bus subject to subscribe to.
        subject: String,
        /// Optional CEL predicate over `event`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// Optional Kubernetes-style deadline duration.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout: Option<String>,
    },
    /// Wait for a duration.
    Sleep {
        /// A Kubernetes-style duration such as `45s`.
        duration: String,
    },
}

/// Where a call sits in the script (§11.5).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScriptCallSite {
    /// The phase path, `.` outside any phase, `name.child` inside nested ones.
    pub phase: String,
    /// The call's index within its phase, counting every durable call.
    pub index: u32,
    /// The caller's own key, which replaces the index when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

/// What a reported call resolved to.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScriptCallOutcome {
    /// Dotted step path of the call (`<phase>/<index or key>`).
    pub step_path: String,
    /// Whether the call already finished.
    pub done: bool,
    /// The call's output, once `done`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    /// The agent task a pending `agent` call re-attaches to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// The approval a pending `approval` call re-attaches to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<String>,
    /// When a pending `sleep` ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_at: Option<DateTime<Utc>>,
    /// When the engine recorded the call's completion; the runner's script
    /// clock moves to it (§11.5). Set once `done`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
}

/// Reports one script call and returns its stored or newly created outcome.
///
/// A repeated report of the same site returns the existing step: a succeeded
/// step is `done` with its output, a running one is re-attached. A site whose
/// key another call already used is `invalid-input`.
pub async fn report_call(
    deps: &WorkflowDeps,
    principal: &Principal,
    run_id: &str,
    site: &ScriptCallSite,
    call: &ScriptCall,
) -> Result<ScriptCallOutcome, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
    let run = running_script(&mut tx, run_id).await?;
    authorize_runner(&mut tx, principal, &run).await?;
    let spec = engine::load_spec(&mut tx, &run).await?;
    let script = spec
        .script
        .as_ref()
        .ok_or_else(|| into_problem("the workflow is not a script"))?;
    let path = step_path(site)?;
    if let Some(existing) = latest_step(&mut tx, run_id, &path).await? {
        // The same call replaying is a resume. A different call that lands on
        // the same key aliases two calls onto one step, which a deterministic
        // script must not do (§11.5).
        if !same_call(&existing, call) {
            return Err(invalid_input(
                "the call key was already used by a different call",
                vec![format!("script-key-reused: {path}")],
            ));
        }
        if existing.step_type == "agent" && existing.state == WorkflowStepState::Failed {
            let result = resume_failed_agent(&mut tx, deps, &run, script, &existing).await?;
            tx.commit().await.map_err(into_problem)?;
            return result;
        }
        let outcome = outcome_of(&existing);
        drop(tx);
        return Ok(outcome);
    }
    enforce_call_budget(&mut tx, &run, script).await?;
    let outcome = match call {
        ScriptCall::Agent { .. } => start_agent_attempt(&mut tx, deps, &run, &path, call, 1).await,
        ScriptCall::Approval { .. } => Ok(Ok(start_approval(&mut tx, &run, &path, call).await?)),
        ScriptCall::Sleep { .. } => Ok(Ok(start_sleep(&mut tx, &run, &path, call).await?)),
        ScriptCall::WaitEvent { .. } => Ok(Ok(start_event_wait(&mut tx, &run, &path, call).await?)),
    }?;
    tx.commit().await.map_err(into_problem)?;
    outcome
}

/// Records the runner task as the script run's `script` step (§11.5).
///
/// The engine calls this when it starts the runner. A restart finds the row
/// and re-attaches to the same task instead of starting another.
pub async fn start_runner(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
) -> Result<(), Problem> {
    if workflow_steps::get(conn, &run.id, RUNNER_STEP, 1)
        .await
        .map_err(into_problem)?
        .is_some()
    {
        return Ok(());
    }
    start_runner_attempt(conn, deps, run, spec, 1).await
}

/// Starts attempt `attempt` of the runner and records its step row.
async fn start_runner_attempt(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    attempt: i32,
) -> Result<(), Problem> {
    let script = spec
        .script
        .as_ref()
        .ok_or_else(|| into_problem("the workflow is not a script"))?;
    let input = runner_input(run, script);
    match start_runner_task(deps, run, spec, attempt).await {
        Ok(started) => {
            engine::insert_step(
                conn,
                run,
                RUNNER_STEP,
                RUNNER_STEP,
                "script",
                attempt,
                Some(input),
                Some(engine::StepTask {
                    id: started.id.to_string(),
                    endpoint: "stable".to_owned(),
                }),
                None,
                None,
            )
            .await
        }
        // A quota refusal waits for the runner's admission timer (§8.2, D-Q1).
        Err(problem) if problem.kind == ProblemKind::QuotaExceeded => {
            engine::defer_admission(
                conn,
                run,
                RUNNER_STEP,
                RUNNER_STEP,
                "script",
                attempt,
                &input,
                None,
                &problem,
                None,
            )
            .await
        }
        Err(problem) => Err(problem),
    }
}

/// The runner's task request for attempt `attempt`, carrying the script's input.
async fn start_runner_task(
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    attempt: i32,
) -> Result<TaskRef, Problem> {
    let script = spec
        .script
        .as_ref()
        .ok_or_else(|| into_problem("the workflow is not a script"))?;
    let input = runner_input(run, script);
    let principal = engine::workflow_principal(run)?;
    deps.tasks
        .start_task(
            &principal,
            CreateTaskRequest {
                memory: Vec::new(),
                org: run.org_id.parse().map_err(into_problem)?,
                project: run.project.parse().map_err(into_problem)?,
                agent: AgentName::new(RUNNER_AGENT).map_err(into_problem)?,
                operation: OperationName::new(RUNNER_OPERATION).map_err(into_problem)?,
                input,
                endpoint: None,
                idempotency_key: launcher::idempotency_key(&run.id, RUNNER_STEP, attempt),
                trigger: TriggerInfo::new(TriggerKind::Workflow, run.principal.clone()),
                model: None,
                reasoning_effort: None,
                deadline: spec.timeout.map(|timeout| timeout.to_std()),
                priority: None,
                fairness_key: None,
            },
        )
        .await
}

/// Retries a pending runner whose admission timer is due (D-Q1). A refusal
/// that is not a quota is returned, so the run fails with its reason.
pub(crate) async fn retry_runner(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    row: &WorkflowStepRow,
) -> Result<bool, Problem> {
    if !engine::admission_due(conn, row).await? {
        return Ok(false);
    }
    let script = spec
        .script
        .as_ref()
        .ok_or_else(|| into_problem("the workflow is not a script"))?;
    let input = runner_input(run, script);
    match start_runner_task(deps, run, spec, row.attempt).await {
        Ok(started) => {
            engine::admit_pending(conn, run, row, started.id.as_str(), "stable").await?;
            Ok(true)
        }
        Err(problem) if problem.kind == ProblemKind::QuotaExceeded => {
            engine::defer_admission(
                conn,
                run,
                RUNNER_STEP,
                RUNNER_STEP,
                "script",
                row.attempt,
                &input,
                None,
                &problem,
                Some(row),
            )
            .await?;
            Ok(false)
        }
        Err(problem) => Err(problem),
    }
}

/// Restarts the script after the runner VM died (§11.5 Durability).
///
/// A lost runner task never delivered the script's result, so the run cannot
/// proceed or end from it. The lost attempt is recorded failed and a fresh
/// runner task starts as the next attempt; the replay in `report_call` then
/// returns each finished call's stored output and re-attaches to the calls
/// still running, so no agent runs twice. Restarts are bounded by the run's
/// deadline: `advance` ends a run whose deadline passed before driving the
/// script again.
pub async fn restart_runner(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    spec: &WorkflowSpec,
    lost: &WorkflowStepRow,
) -> Result<(), Problem> {
    engine::fail_step(
        conn,
        run,
        lost,
        "the runner VM died; the engine restarts the script",
    )
    .await?;
    start_runner_attempt(conn, deps, run, spec, lost.attempt + 1).await
}

/// Completes a script run from the runner's result (§11.5).
///
/// The engine calls this when the runner task of attempt `runner` reaches a
/// terminal state. A succeeded runner's result becomes the workflow run's
/// output. Any other end fails the run with the runner task's failure message,
/// which carries the script's own reason (`fail(reason)` or a thrown error),
/// or with the task's state when it recorded none.
pub async fn finish_from_runner(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    runner: &WorkflowStepRow,
    task: &TaskSnapshot,
) -> Result<(), Problem> {
    if task.state == TaskState::Succeeded {
        let output = task.value.clone().unwrap_or(Value::Null);
        engine::complete_step(conn, run, runner, &output).await?;
        engine::finish_run(
            conn,
            run,
            WorkflowRunState::Succeeded,
            None,
            Some(&output),
            &mut Vec::new(),
        )
        .await?;
    } else {
        let error = task
            .failure_message
            .clone()
            .filter(|message| !message.is_empty())
            .unwrap_or_else(|| format!("workflow-runner {}", task.state));
        engine::fail_step(conn, run, runner, &error).await?;
        engine::finish_run(
            conn,
            run,
            WorkflowRunState::Failed,
            Some(&error),
            None,
            &mut Vec::new(),
        )
        .await?;
    }
    Ok(())
}

/// The input the runner job receives: the script, the workflow input and the
/// seed the runtime derives `Date.now` and `Math.random` from (§11.5).
pub fn runner_input(run: &WorkflowRunRow, script: &ScriptWorkflow) -> Value {
    json!({
        "workflowRunId": run.id,
        "language": match script.language() {
            ScriptLanguage::Typescript => "typescript",
            ScriptLanguage::Python => "python",
        },
        "source": script.source.code(),
        "phases": script.phases,
        "concurrency": script.concurrency(),
        "input": run.input,
        "seed": run.id,
        "startedAt": run.created_at,
    })
}

/// The step path of a call site: `<phase>/<index>` or `<phase>/<key>`.
fn step_path(site: &ScriptCallSite) -> Result<String, Problem> {
    let phase = if site.phase.is_empty() {
        ROOT_PHASE
    } else {
        site.phase.as_str()
    };
    if phase != ROOT_PHASE
        && phase
            .split('.')
            .any(|part| part.is_empty() || part.contains('/'))
    {
        return Err(invalid_input(
            "the call's phase path is not dotted names",
            vec![format!("phase: {phase:?}")],
        ));
    }
    let leaf = match &site.key {
        Some(key) if !key.is_empty() && !key.contains('/') && !key.contains('.') => key.clone(),
        Some(key) => {
            return Err(invalid_input(
                "a call key must be one path segment",
                vec![format!("key: {key:?}")],
            ));
        }
        None => site.index.to_string(),
    };
    Ok(format!("{phase}/{leaf}"))
}

/// The run, once it is a live script run the caller may drive.
async fn running_script(conn: &mut PgConnection, run_id: &str) -> Result<WorkflowRunRow, Problem> {
    let run = workflow_runs::get(conn, run_id)
        .await
        .map_err(into_problem)?
        .ok_or_else(|| crate::error::not_found("workflow run", run_id))?;
    if run.state.is_terminal() {
        return Err(conflict(format!(
            "workflow run {run_id} is {}, which is terminal",
            run.state
        )));
    }
    Ok(run)
}

/// Only the runner task of this run may report its calls (§11.5).
///
/// The principal must name the task of one of the run's runner-step attempts;
/// a task of another run, or one this run never started, is denied.
async fn authorize_runner(
    conn: &mut PgConnection,
    principal: &Principal,
    run: &WorkflowRunRow,
) -> Result<(), Problem> {
    let denied = || {
        Problem::new(ProblemKind::PolicyDenied)
            .with_detail("only the workflow-runner task may report script calls")
    };
    let Principal::Workload {
        org,
        workload: Workload::Task(task),
        ..
    } = principal
    else {
        return Err(denied());
    };
    if org.as_str() != run.org_id {
        return Err(denied());
    }
    let step = workflow_steps::find_by_task(conn, task.as_str())
        .await
        .map_err(into_problem)?;
    match step {
        Some(step)
            if step.workflow_run_id == run.id
                && step.step_path == RUNNER_STEP
                && step.org_id == run.org_id =>
        {
            Ok(())
        }
        _ => Err(denied()),
    }
}

/// Refuses the call once the run has reached the call cap (§11.5).
async fn enforce_call_budget(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    _script: &ScriptWorkflow,
) -> Result<(), Problem> {
    let rows = workflow_steps::list_by_run(conn, &run.id)
        .await
        .map_err(into_problem)?;
    let calls = rows
        .iter()
        .filter(|row| row.step_path != RUNNER_STEP)
        .count();
    if calls >= usize::try_from(SCRIPT_CALLS_MAX).unwrap_or(usize::MAX) {
        return Err(
            Problem::new(ProblemKind::QuotaExceeded).with_detail(format!(
                "the script made {SCRIPT_CALLS_MAX} calls, the limit"
            )),
        );
    }
    Ok(())
}

/// Computes the effective child task deadline for a script `agent()` call,
/// clamping `opts.timeout` to the remaining parent workflow deadline.
///
/// Rejects malformed or zero timeouts and already-expired parent deadlines so
/// `Some(Duration::ZERO)` is never silently widened to no deadline downstream.
fn effective_agent_deadline(
    timeout: Option<&str>,
    run_deadline: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<Option<std::time::Duration>, Problem> {
    let requested = match timeout {
        Some(raw) => {
            let parsed = daimyo_types::crd::Duration::parse(raw).map_err(|_| {
                invalid_input(
                    "the agent call timeout is not a duration",
                    vec![format!("timeout: {raw:?}")],
                )
            })?;
            if parsed.as_secs() == 0 {
                return Err(invalid_input(
                    "the agent call timeout must be positive",
                    vec![format!("timeout: {raw:?}")],
                ));
            }
            Some(parsed.to_std())
        }
        None => None,
    };
    let Some(end) = run_deadline else {
        return Ok(requested);
    };
    if end <= now {
        return Err(conflict("the workflow run deadline has passed"));
    }
    let remaining = (end - now).to_std().unwrap_or(std::time::Duration::ZERO);
    if remaining.is_zero() {
        return Err(conflict("the workflow run deadline has passed"));
    }
    Ok(Some(match requested {
        Some(req) => req.min(remaining),
        None => remaining,
    }))
}

/// Decides whether a failed agent task attempt should retry based on structured
/// [`TaskState`] and [`FailureReason`] (never message regexes), returning the
/// earliest time the next attempt may start if eligible before `run_deadline`.
fn classify_retry(
    retry: &ScriptAgentRetry,
    attempt: i32,
    state: TaskState,
    failure_reason: Option<FailureReason>,
    ended_at: DateTime<Utc>,
    run_deadline: Option<DateTime<Utc>>,
) -> Option<DateTime<Utc>> {
    if attempt < 1 || (attempt as u32) >= retry.max_attempts {
        return None;
    }
    if state == TaskState::Canceled {
        return None;
    }
    let reason =
        failure_reason.or_else(|| (state == TaskState::Lost).then_some(FailureReason::Lost))?;
    if matches!(reason, FailureReason::Canceled | FailureReason::Budget) {
        return None;
    }
    let allowed = retry
        .retry_on
        .as_deref()
        .unwrap_or(&DEFAULT_RETRYABLE_REASONS);
    if !allowed.contains(&reason) {
        return None;
    }
    let backoff = retry.backoff.clone().unwrap_or_else(default_retry_backoff);
    let delay_secs = backoff.delay_seconds(attempt as u32);
    let due_at = ended_at.checked_add_signed(chrono::TimeDelta::seconds(delay_secs as i64))?;
    if run_deadline.is_some_and(|end| due_at >= end) {
        return None;
    }
    Some(due_at)
}

/// Builds the structured problem returned when an agent call fails terminally.
fn agent_failure_problem(
    task_id: &str,
    state: TaskState,
    failure_reason: Option<FailureReason>,
) -> Problem {
    let error = format!("agent task {task_id} {state}");
    let problem = invalid_input("the agent call failed", vec![error])
        .with_extra("taskState", json!(state.to_string()));
    match failure_reason {
        Some(reason) => problem.with_extra("failureReason", json!(reason.to_string())),
        None => problem,
    }
}

/// Starts attempt `attempt` of an agent call, or re-attaches to the task its key owns.
///
/// The outer `Result` carries store/admission errors (which roll back the tx);
/// the inner `Result` carries a terminal agent-task failure (committed so the
/// failed step row is preserved).
async fn start_agent_attempt(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    path: &str,
    call: &ScriptCall,
    attempt: i32,
) -> Result<Result<ScriptCallOutcome, Problem>, Problem> {
    let ScriptCall::Agent {
        agent,
        operation,
        input,
        endpoint,
        timeout,
        model,
        reasoning_effort,
        retry,
    } = call
    else {
        return Err(into_problem("not an agent call"));
    };
    if let Some(retry) = retry {
        retry.validate()?;
    }
    let deadline = effective_agent_deadline(timeout.as_deref(), run.deadline, Utc::now())?;
    let (project, agent) = parse_agent(&run.project, agent)?;
    let operation: OperationName = operation.parse().map_err(|_| {
        invalid_input(
            "the call names no operation",
            vec![format!("operation: {operation:?}")],
        )
    })?;
    let principal = engine::workflow_principal(run)?;
    let started = deps
        .tasks
        .start_task(
            &principal,
            CreateTaskRequest {
                memory: Vec::new(),
                org: run.org_id.parse().map_err(into_problem)?,
                project,
                agent,
                operation,
                input: input.clone(),
                endpoint: endpoint.clone(),
                idempotency_key: launcher::idempotency_key(&run.id, path, attempt),
                trigger: TriggerInfo::new(TriggerKind::Workflow, run.principal.clone()),
                model: model.clone(),
                reasoning_effort: reasoning_effort.clone(),
                deadline,
                priority: None,
                fairness_key: None,
            },
        )
        .await?;
    let task = deps.tasks.task_state(&started.id).await?;
    let state = task.state;
    engine::insert_step(
        conn,
        run,
        path,
        &leaf(path),
        "agent",
        attempt,
        Some(recorded_agent_call(call)),
        Some(engine::StepTask {
            id: started.id.to_string(),
            endpoint: endpoint.clone().unwrap_or_else(|| "stable".to_owned()),
        }),
        None,
        None,
    )
    .await?;
    if state == TaskState::Succeeded {
        let output = task.value.unwrap_or(Value::Null);
        let row = fresh_row_attempt(conn, &run.id, path, attempt).await?;
        engine::complete_step(conn, run, &row, &output).await?;
        let row = fresh_row_attempt(conn, &run.id, path, attempt).await?;
        return Ok(Ok(done(&row, output)));
    }
    if state.is_terminal() {
        let error = format!("agent task {} {state}", started.id);
        let row = fresh_row_attempt(conn, &run.id, path, attempt).await?;
        engine::fail_step(conn, run, &row, &error).await?;
        let row = fresh_row_attempt(conn, &run.id, path, attempt).await?;
        if let Some(due_at) = retry.as_ref().and_then(|policy| {
            classify_retry(
                policy,
                attempt,
                state,
                task.failure_reason,
                row.ended_at.unwrap_or(row.started_at),
                run.deadline,
            )
        }) {
            return Ok(Ok(ScriptCallOutcome {
                step_path: path.to_owned(),
                done: false,
                output: None,
                task_id: None,
                approval_id: None,
                due_at: Some(due_at),
                completed_at: None,
            }));
        }
        return Ok(Err(agent_failure_problem(
            started.id.as_str(),
            state,
            task.failure_reason,
        )));
    }
    Ok(Ok(ScriptCallOutcome {
        step_path: path.to_owned(),
        done: false,
        output: None,
        task_id: Some(started.id.to_string()),
        approval_id: None,
        due_at: None,
        completed_at: None,
    }))
}

/// Resumes a failed agent step: waits for backoff, launches the next attempt
/// when retryable and due, or returns the structured terminal failure.
async fn resume_failed_agent(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    script: &ScriptWorkflow,
    row: &WorkflowStepRow,
) -> Result<Result<ScriptCallOutcome, Problem>, Problem> {
    let Some(task_id) = &row.task_id else {
        return Ok(Err(invalid_input(
            "the agent call failed",
            vec!["missing task id".to_owned()],
        )));
    };
    let id = task_id.parse().map_err(into_problem)?;
    let task = deps.tasks.task_state(&id).await?;
    let call = row
        .input
        .as_ref()
        .and_then(|input| serde_json::from_value::<ScriptCall>(input.clone()).ok());
    let retry = match &call {
        Some(ScriptCall::Agent { retry, .. }) => retry.as_ref(),
        _ => None,
    };
    let Some(due_at) = retry.and_then(|policy| {
        classify_retry(
            policy,
            row.attempt,
            task.state,
            task.failure_reason,
            row.ended_at.unwrap_or(row.started_at),
            run.deadline,
        )
    }) else {
        return Ok(Err(agent_failure_problem(
            task_id,
            task.state,
            task.failure_reason,
        )));
    };
    if due_at > Utc::now() {
        return Ok(Ok(ScriptCallOutcome {
            step_path: row.step_path.clone(),
            done: false,
            output: None,
            task_id: None,
            approval_id: None,
            due_at: Some(due_at),
            completed_at: None,
        }));
    }
    enforce_call_budget(conn, run, script).await?;
    let call = call.ok_or_else(|| into_problem("failed agent step input is unreadable"))?;
    start_agent_attempt(conn, deps, run, &row.step_path, &call, row.attempt + 1).await
}

/// Creates the approval a call waits on.
async fn start_approval(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    call: &ScriptCall,
) -> Result<ScriptCallOutcome, Problem> {
    let ScriptCall::Approval {
        title,
        description,
        assignees,
        form,
        decisions,
    } = call
    else {
        return Err(into_problem("not an approval call"));
    };
    if decisions.is_empty() {
        return Err(invalid_input(
            "an approval needs at least one decision",
            vec!["decisions".to_owned()],
        ));
    }
    let id = ulid::Ulid::generate().to_string();
    approvals::insert(
        conn,
        &NewApproval {
            id: id.clone(),
            org: run.org_id.clone(),
            project: run.project.clone(),
            workflow_run_id: run.id.clone(),
            step_path: path.to_owned(),
            title: title.clone(),
            description: description.clone(),
            assignees: assignees.clone(),
            form: form.clone(),
            decisions: decisions.clone(),
            expires_at: None,
        },
    )
    .await
    .map_err(into_problem)?;
    engine::insert_step(
        conn,
        run,
        path,
        &leaf(path),
        "approval",
        1,
        Some(call_fingerprint(call)),
        None,
        Some(id.clone()),
        None,
    )
    .await?;
    engine::emit_approval_state(conn, run, &id, path, "open", None).await?;
    Ok(ScriptCallOutcome {
        step_path: path.to_owned(),
        done: false,
        output: None,
        task_id: None,
        approval_id: Some(id),
        due_at: None,
        completed_at: None,
    })
}

/// Creates the same durable subscription graph event waits use.
async fn start_event_wait(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    call: &ScriptCall,
) -> Result<ScriptCallOutcome, Problem> {
    let ScriptCall::WaitEvent {
        event_type,
        subject,
        filter,
        timeout,
    } = call
    else {
        return Err(into_problem("not an event wait call"));
    };
    let deadline = timeout
        .as_deref()
        .map(daimyo_types::crd::Duration::parse)
        .transpose()
        .map_err(|_| invalid_input("the event wait timeout is not a duration", vec![]))?
        .map(|duration| Utc::now() + duration.to_time_delta());
    let event_type = serde_json::to_string(event_type).map_err(into_problem)?;
    let predicate = match filter {
        Some(filter) => format!("event.type == {event_type} && ({filter})"),
        None => format!("event.type == {event_type}"),
    };
    engine::insert_event_wait(conn, run, path, subject, Some(&predicate), deadline).await?;
    engine::insert_step(
        conn,
        run,
        path,
        &leaf(path),
        "waitEvent",
        1,
        Some(call_fingerprint(call)),
        None,
        None,
        None,
    )
    .await?;
    if let Some(deadline) = deadline {
        engine::schedule_deadline(conn, run, path, deadline).await?;
    }
    Ok(outcome_of(&fresh_row(conn, &run.id, path).await?))
}

/// Arms the timer a `sleep` waits on, completing it at once when already due.
async fn start_sleep(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    call: &ScriptCall,
) -> Result<ScriptCallOutcome, Problem> {
    let ScriptCall::Sleep { duration } = call else {
        return Err(into_problem("not a sleep call"));
    };
    let parsed = daimyo_types::crd::Duration::parse(duration).map_err(|_| {
        invalid_input(
            "the sleep duration is not a duration",
            vec![format!("duration: {duration:?}")],
        )
    })?;
    let due_at = Utc::now() + parsed.to_time_delta();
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
    engine::insert_step(
        conn,
        run,
        path,
        &leaf(path),
        "timer",
        1,
        Some(call_fingerprint(call)),
        None,
        None,
        Some(id.clone()),
    )
    .await?;
    if due_at <= Utc::now() {
        timers::fire(conn, &id).await.map_err(into_problem)?;
        let row = fresh_row(conn, &run.id, path).await?;
        let output = json!({"firedAt": due_at});
        engine::complete_step(conn, run, &row, &output).await?;
        let row = fresh_row(conn, &run.id, path).await?;
        return Ok(done(&row, output));
    }
    Ok(ScriptCallOutcome {
        step_path: path.to_owned(),
        done: false,
        output: None,
        task_id: None,
        approval_id: None,
        due_at: Some(due_at),
        completed_at: None,
    })
}

/// The outcome a stored step reports on replay.
fn outcome_of(row: &WorkflowStepRow) -> ScriptCallOutcome {
    let done = row.state == WorkflowStepState::Succeeded;
    ScriptCallOutcome {
        step_path: row.step_path.clone(),
        done,
        output: if done { row.output.clone() } else { None },
        task_id: if done { None } else { row.task_id.clone() },
        approval_id: if done { None } else { row.approval_id.clone() },
        due_at: None,
        completed_at: if done { row.ended_at } else { None },
    }
}

/// The row just inserted for `path` at attempt 1.
async fn fresh_row(
    conn: &mut PgConnection,
    run_id: &str,
    path: &str,
) -> Result<WorkflowStepRow, Problem> {
    fresh_row_attempt(conn, run_id, path, 1).await
}

/// The row for `path` at `attempt`.
async fn fresh_row_attempt(
    conn: &mut PgConnection,
    run_id: &str,
    path: &str,
    attempt: i32,
) -> Result<WorkflowStepRow, Problem> {
    workflow_steps::get(conn, run_id, path, attempt)
        .await
        .map_err(into_problem)?
        .ok_or_else(|| into_problem(format!("script step {path} attempt {attempt} vanished")))
}

/// The latest recorded attempt for `path` in `run_id`, if any.
async fn latest_step(
    conn: &mut PgConnection,
    run_id: &str,
    path: &str,
) -> Result<Option<WorkflowStepRow>, Problem> {
    let rows = workflow_steps::list_by_run(conn, run_id)
        .await
        .map_err(into_problem)?;
    Ok(rows
        .into_iter()
        .filter(|row| row.step_path == path)
        .max_by_key(|row| row.attempt))
}

/// The last segment of a step path, used as the step id.
fn leaf(path: &str) -> String {
    path.rsplit('/').next().unwrap_or(path).to_owned()
}

/// `agent` as `project/agent`, or an agent of the workflow's own project.
fn parse_agent(project: &str, agent: &str) -> Result<(ProjectName, AgentName), Problem> {
    let (project, name) = match agent.split_once('/') {
        Some((project, name)) => (project, name),
        None => (project, agent),
    };
    Ok((
        project.parse().map_err(|_| {
            invalid_input("the call's project is not a name", vec![project.to_owned()])
        })?,
        name.parse()
            .map_err(|_| invalid_input("the call's agent is not a name", vec![name.to_owned()]))?,
    ))
}

/// Fails an overdue event wait when either the runner polls or its timer wakes the run.
pub(crate) async fn expire_event_wait(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
) -> Result<bool, Problem> {
    if row.state != WorkflowStepState::Running {
        return Ok(false);
    }
    let Some(wait) = daimyo_store::event_waits::get_open_for_step(conn, &run.id, &row.step_path)
        .await
        .map_err(into_problem)?
    else {
        return Ok(false);
    };
    if !wait.deadline.is_some_and(|deadline| deadline <= Utc::now()) {
        return Ok(false);
    }
    engine::fail_step(conn, run, row, "step timeout").await?;
    daimyo_store::event_waits::delete(conn, &wait.id)
        .await
        .map_err(into_problem)?;
    workflow_runs::flag_for_advance(conn, &run.id)
        .await
        .map_err(into_problem)?;
    Ok(true)
}

/// Polls a pending call, completing it once its task, approval or timer has
/// finished (§11.5).
pub async fn poll_call(
    deps: &WorkflowDeps,
    principal: &Principal,
    run_id: &str,
    step_path: &str,
) -> Result<ScriptCallOutcome, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
    let run = running_script(&mut tx, run_id).await?;
    authorize_runner(&mut tx, principal, &run).await?;
    let row = latest_step(&mut tx, run_id, step_path)
        .await?
        .ok_or_else(|| crate::error::not_found("script call", step_path))?;
    if row.step_type == "waitEvent" {
        if row.state == WorkflowStepState::Failed {
            return Err(invalid_input(
                "the event wait call failed",
                vec!["step timeout".to_owned()],
            ));
        }
        if expire_event_wait(&mut tx, &run, &row).await? {
            tx.commit().await.map_err(into_problem)?;
            return Err(invalid_input(
                "the event wait call failed",
                vec!["step timeout".to_owned()],
            ));
        }
    }
    if row.step_type == "agent" && row.state == WorkflowStepState::Failed {
        let spec = engine::load_spec(&mut tx, &run).await?;
        let script = spec
            .script
            .as_ref()
            .ok_or_else(|| into_problem("the workflow is not a script"))?;
        let result = resume_failed_agent(&mut tx, deps, &run, script, &row).await?;
        tx.commit().await.map_err(into_problem)?;
        return result;
    }
    if row.state.is_terminal() {
        return Ok(outcome_of(&row));
    }
    let settled = settle(&mut tx, deps, &run, &row).await?;
    tx.commit().await.map_err(into_problem)?;
    settled
}

/// Completes `row` when the thing it waits on has finished.
async fn settle(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
) -> Result<Result<ScriptCallOutcome, Problem>, Problem> {
    match row.step_type.as_str() {
        "agent" => settle_agent(conn, deps, run, row).await,
        "approval" => Ok(Ok(settle_approval(conn, run, row).await?)),
        "timer" => Ok(Ok(settle_timer(conn, run, row).await?)),
        _ => Ok(Ok(outcome_of(row))),
    }
}

/// Completes an agent call whose task is terminal.
async fn settle_agent(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
) -> Result<Result<ScriptCallOutcome, Problem>, Problem> {
    let Some(task_id) = &row.task_id else {
        return Ok(Ok(outcome_of(row)));
    };
    let id = task_id.parse().map_err(into_problem)?;
    let task = deps.tasks.task_state(&id).await?;
    let state = task.state;
    if !state.is_terminal() {
        return Ok(Ok(outcome_of(row)));
    }
    if state == TaskState::Succeeded {
        let output = task.value.unwrap_or(Value::Null);
        engine::complete_step(conn, run, row, &output).await?;
        let row = fresh_row_attempt(conn, &run.id, &row.step_path, row.attempt).await?;
        return Ok(Ok(done(&row, output)));
    }
    let error = format!("agent task {task_id} {state}");
    engine::fail_step(conn, run, row, &error).await?;
    let row = fresh_row_attempt(conn, &run.id, &row.step_path, row.attempt).await?;
    let retry = row
        .input
        .as_ref()
        .and_then(|input| serde_json::from_value::<ScriptCall>(input.clone()).ok())
        .and_then(|call| match call {
            ScriptCall::Agent { retry, .. } => retry,
            _ => None,
        });
    if let Some(due_at) = retry.as_ref().and_then(|policy| {
        classify_retry(
            policy,
            row.attempt,
            state,
            task.failure_reason,
            row.ended_at.unwrap_or(row.started_at),
            run.deadline,
        )
    }) {
        return Ok(Ok(ScriptCallOutcome {
            step_path: row.step_path,
            done: false,
            output: None,
            task_id: None,
            approval_id: None,
            due_at: Some(due_at),
            completed_at: None,
        }));
    }
    Ok(Err(agent_failure_problem(
        task_id,
        state,
        task.failure_reason,
    )))
}

/// Completes an approval call once it is resolved.
async fn settle_approval(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
) -> Result<ScriptCallOutcome, Problem> {
    let Some(approval_id) = &row.approval_id else {
        return Ok(outcome_of(row));
    };
    let Some(approval) = approvals::get(conn, approval_id)
        .await
        .map_err(into_problem)?
    else {
        return Ok(outcome_of(row));
    };
    match approval.state {
        ApprovalState::Resolved => {
            let output = json!({
                "decision": approval.decision,
                "values": approval.values,
                "resolvedBy": approval.resolved_by,
            });
            engine::complete_step(conn, run, row, &output).await?;
            let row = fresh_row(conn, &run.id, &row.step_path).await?;
            Ok(done(&row, output))
        }
        ApprovalState::Expired | ApprovalState::Canceled => {
            let error = format!("approval {approval_id} {}", approval.state);
            engine::fail_step(conn, run, row, &error).await?;
            Err(invalid_input("the approval call failed", vec![error]))
        }
        ApprovalState::Open => Ok(outcome_of(row)),
    }
}

/// Completes a sleep whose timer is due.
async fn settle_timer(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
) -> Result<ScriptCallOutcome, Problem> {
    let Some(timer_id) = &row.timer_id else {
        return Ok(outcome_of(row));
    };
    let Some(timer) = timers::get(conn, timer_id).await.map_err(into_problem)? else {
        return Ok(outcome_of(row));
    };
    if timer.fired_at.is_none() && timer.due_at > Utc::now() {
        return Ok(ScriptCallOutcome {
            due_at: Some(timer.due_at),
            ..outcome_of(row)
        });
    }
    if timer.fired_at.is_none() {
        timers::fire(conn, timer_id).await.map_err(into_problem)?;
    }
    let output = json!({"firedAt": timer.due_at});
    engine::complete_step(conn, run, row, &output).await?;
    let row = fresh_row(conn, &run.id, &row.step_path).await?;
    Ok(done(&row, output))
}

/// A completed call's outcome.
fn done(row: &WorkflowStepRow, output: Value) -> ScriptCallOutcome {
    ScriptCallOutcome {
        step_path: row.step_path.clone(),
        done: true,
        output: Some(output),
        task_id: None,
        approval_id: None,
        due_at: None,
        completed_at: row.ended_at,
    }
}

/// Whether `row` records the same call `call` is: a replay rather than a
/// second call reusing the key (§11.5).
fn same_call(row: &WorkflowStepRow, call: &ScriptCall) -> bool {
    let Some(recorded) = row.input.as_ref() else {
        return false;
    };
    let fingerprint = call_fingerprint(call);
    // The recorded input is in its stored form, so compare that form.
    let Ok(stored) = daimyo_store::jsonb::value(&fingerprint) else {
        return false;
    };
    if row.step_type == "agent" {
        return agent_identity(recorded) == agent_identity(&stored);
    }
    *recorded == *stored
}

/// Canonical identity subset for an `agent` call (ignoring timeout/model/retry
/// dials so existing in-flight rows and replays match consistently).
fn agent_identity(value: &Value) -> Option<(&str, &str, &str, &Value, Option<&str>)> {
    Some((
        value.get("kind")?.as_str()?,
        value.get("agent")?.as_str()?,
        value.get("operation")?.as_str()?,
        value.get("input")?,
        value.get("endpoint").and_then(Value::as_str),
    ))
}

/// Persists an `agent` call's identity plus optional execution dials so
/// `poll_call` and runner restarts can schedule classified retries faithfully.
fn recorded_agent_call(call: &ScriptCall) -> Value {
    match call {
        ScriptCall::Agent {
            agent,
            operation,
            input,
            endpoint,
            timeout,
            model,
            reasoning_effort,
            retry,
        } => {
            let mut value = json!({
                "kind": "agent",
                "agent": agent,
                "operation": operation,
                "input": input,
                "endpoint": endpoint,
            });
            if let Some(timeout) = timeout {
                value["timeout"] = json!(timeout);
            }
            if let Some(model) = model {
                value["model"] = json!(model);
            }
            if let Some(effort) = reasoning_effort {
                value["reasoningEffort"] = json!(effort);
            }
            if let Some(retry) = retry {
                value["retry"] = serde_json::to_value(retry).expect("script retry serializes");
            }
            value
        }
        _ => call_fingerprint(call),
    }
}

/// The canonical record of a call, stored as the step input so a replay can
/// be told apart from a key collision (§11.5).
fn call_fingerprint(call: &ScriptCall) -> Value {
    match call {
        ScriptCall::Agent {
            agent,
            operation,
            input,
            endpoint,
            ..
        } => json!({
            "kind": "agent", "agent": agent, "operation": operation,
            "input": input, "endpoint": endpoint,
        }),
        ScriptCall::Approval {
            title,
            description,
            assignees,
            form,
            decisions,
        } => json!({
            "kind": "approval", "title": title, "description": description,
            "assignees": assignees, "form": form, "decisions": decisions,
        }),
        ScriptCall::Sleep { duration } => json!({"kind": "timer", "duration": duration}),
        ScriptCall::WaitEvent { .. } => serde_json::to_value(call).expect("script call serializes"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeDelta;
    use daimyo_types::crd::{Duration as CrdDuration, StepBackoff};

    #[test]
    fn effective_agent_deadline_clamps_and_rejects_invalid_or_expired() {
        let now = Utc::now();
        let in_60s = now + TimeDelta::seconds(60);
        let in_10s = now + TimeDelta::seconds(10);

        assert_eq!(effective_agent_deadline(None, None, now).unwrap(), None);
        assert_eq!(
            effective_agent_deadline(Some("30s"), None, now).unwrap(),
            Some(std::time::Duration::from_secs(30))
        );
        assert_eq!(
            effective_agent_deadline(None, Some(in_60s), now).unwrap(),
            Some(std::time::Duration::from_secs(60))
        );
        assert_eq!(
            effective_agent_deadline(Some("30s"), Some(in_60s), now).unwrap(),
            Some(std::time::Duration::from_secs(30))
        );
        assert_eq!(
            effective_agent_deadline(Some("2m"), Some(in_10s), now).unwrap(),
            Some(std::time::Duration::from_secs(10))
        );
        assert_eq!(
            effective_agent_deadline(Some("bad"), None, now)
                .unwrap_err()
                .kind,
            ProblemKind::InvalidInput
        );
        assert_eq!(
            effective_agent_deadline(Some("0s"), None, now)
                .unwrap_err()
                .kind,
            ProblemKind::InvalidInput
        );
        assert_eq!(
            effective_agent_deadline(None, Some(now), now)
                .unwrap_err()
                .kind,
            ProblemKind::Conflict
        );
        assert_eq!(
            effective_agent_deadline(Some("30s"), Some(now - TimeDelta::seconds(1)), now)
                .unwrap_err()
                .kind,
            ProblemKind::Conflict
        );
    }

    #[test]
    fn classify_retry_uses_structured_failure_reason_and_respects_deadline() {
        let ended = Utc::now();
        let policy = ScriptAgentRetry {
            max_attempts: 3,
            backoff: Some(StepBackoff {
                initial: CrdDuration::from_secs(2),
                max: CrdDuration::from_secs(10),
            }),
            retry_on: None,
        };

        assert_eq!(
            classify_retry(
                &policy,
                1,
                TaskState::Failed,
                Some(FailureReason::Crash),
                ended,
                None
            ),
            Some(ended + TimeDelta::seconds(2))
        );
        assert_eq!(
            classify_retry(&policy, 2, TaskState::Lost, None, ended, None),
            Some(ended + TimeDelta::seconds(4))
        );
        assert_eq!(
            classify_retry(
                &policy,
                3,
                TaskState::Failed,
                Some(FailureReason::Crash),
                ended,
                None
            ),
            None
        );
        assert_eq!(
            classify_retry(&policy, 1, TaskState::Failed, None, ended, None),
            None,
            "unclassified failures are never guessed with regexes"
        );
        assert_eq!(
            classify_retry(
                &policy,
                1,
                TaskState::Failed,
                Some(FailureReason::Schema),
                ended,
                None
            ),
            None
        );
        assert_eq!(
            classify_retry(
                &policy,
                1,
                TaskState::Canceled,
                Some(FailureReason::Crash),
                ended,
                None
            ),
            None
        );
        assert_eq!(
            classify_retry(
                &policy,
                1,
                TaskState::Failed,
                Some(FailureReason::Crash),
                ended,
                Some(ended + TimeDelta::seconds(2))
            ),
            None,
            "retry due at or after workflow deadline is skipped"
        );

        let opt_in = ScriptAgentRetry {
            max_attempts: 2,
            backoff: None,
            retry_on: Some(vec![
                FailureReason::Timeout,
                FailureReason::Budget,
                FailureReason::Canceled,
            ]),
        };
        assert_eq!(
            classify_retry(
                &opt_in,
                1,
                TaskState::TimedOut,
                Some(FailureReason::Timeout),
                ended,
                None
            ),
            Some(ended + TimeDelta::seconds(1))
        );
        assert_eq!(
            classify_retry(
                &opt_in,
                1,
                TaskState::Failed,
                Some(FailureReason::Budget),
                ended,
                None
            ),
            None
        );
        assert_eq!(
            classify_retry(
                &opt_in,
                1,
                TaskState::Failed,
                Some(FailureReason::Canceled),
                ended,
                None
            ),
            None
        );
    }

    #[test]
    fn recorded_agent_call_round_trips_and_matches_legacy_identity() {
        let call = ScriptCall::Agent {
            agent: "foundry/forecaster".to_owned(),
            operation: "forecast".to_owned(),
            input: json!({"q": "x"}),
            endpoint: None,
            timeout: Some("5m".to_owned()),
            model: Some("moira/frontier".to_owned()),
            reasoning_effort: Some("high".to_owned()),
            retry: Some(ScriptAgentRetry {
                max_attempts: 2,
                backoff: Some(StepBackoff {
                    initial: CrdDuration::from_secs(1),
                    max: CrdDuration::from_secs(5),
                }),
                retry_on: Some(vec![FailureReason::Crash]),
            }),
        };
        let recorded = recorded_agent_call(&call);
        let decoded: ScriptCall = serde_json::from_value(recorded.clone()).unwrap();
        assert_eq!(decoded, call);

        let legacy = json!({
            "kind": "agent",
            "agent": "foundry/forecaster",
            "operation": "forecast",
            "input": {"q": "x"},
            "endpoint": null
        });
        assert_eq!(agent_identity(&recorded), agent_identity(&legacy));
        assert_ne!(
            agent_identity(&recorded),
            agent_identity(&json!({
                "kind": "agent",
                "agent": "foundry/forecaster",
                "operation": "forecast",
                "input": {"q": "y"},
                "endpoint": null
            }))
        );
    }
}
