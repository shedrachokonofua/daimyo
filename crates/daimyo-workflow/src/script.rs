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
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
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
    if let Some(existing) = workflow_steps::get(&mut tx, run_id, &path, 1)
        .await
        .map_err(into_problem)?
    {
        // The same call replaying is a resume. A different call that lands on
        // the same key aliases two calls onto one step, which a deterministic
        // script must not do (§11.5).
        if !same_call(&existing, call) {
            return Err(invalid_input(
                "the call key was already used by a different call",
                vec![format!("script-key-reused: {path}")],
            ));
        }
        let outcome = outcome_of(&existing);
        drop(tx);
        return Ok(outcome);
    }
    enforce_call_budget(&mut tx, &run, script).await?;
    let outcome = match call {
        ScriptCall::Agent { .. } => start_agent(&mut tx, deps, &run, &path, call).await?,
        ScriptCall::Approval { .. } => start_approval(&mut tx, &run, &path, call).await?,
        ScriptCall::Sleep { .. } => start_sleep(&mut tx, &run, &path, call).await?,
        ScriptCall::WaitEvent { .. } => start_event_wait(&mut tx, &run, &path, call).await?,
    };
    tx.commit().await.map_err(into_problem)?;
    Ok(outcome)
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

/// Starts the agent task of a call, or re-attaches to the one its key owns.
async fn start_agent(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    path: &str,
    call: &ScriptCall,
) -> Result<ScriptCallOutcome, Problem> {
    let ScriptCall::Agent {
        agent,
        operation,
        input,
        endpoint,
        model,
        reasoning_effort,
        ..
    } = call
    else {
        return Err(into_problem("not an agent call"));
    };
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
                idempotency_key: launcher::idempotency_key(&run.id, path, 1),
                trigger: TriggerInfo::new(TriggerKind::Workflow, run.principal.clone()),
                model: model.clone(),
                reasoning_effort: reasoning_effort.clone(),
                deadline: None,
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
        1,
        Some(call_fingerprint(call)),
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
        let row = fresh_row(conn, &run.id, path).await?;
        engine::complete_step(conn, run, &row, &output).await?;
        let row = fresh_row(conn, &run.id, path).await?;
        return Ok(done(&row, output));
    }
    if state.is_terminal() {
        let error = format!("agent task {} {state}", started.id);
        let row = fresh_row(conn, &run.id, path).await?;
        engine::fail_step(conn, run, &row, &error).await?;
        return Err(invalid_input("the agent call failed", vec![error]));
    }
    Ok(ScriptCallOutcome {
        step_path: path.to_owned(),
        done: false,
        output: None,
        task_id: Some(started.id.to_string()),
        approval_id: None,
        due_at: None,
        completed_at: None,
    })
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

/// The row just inserted for `path`.
async fn fresh_row(
    conn: &mut PgConnection,
    run_id: &str,
    path: &str,
) -> Result<WorkflowStepRow, Problem> {
    workflow_steps::get(conn, run_id, path, 1)
        .await
        .map_err(into_problem)?
        .ok_or_else(|| into_problem(format!("script step {path} vanished")))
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
    let row = workflow_steps::get(&mut tx, run_id, step_path, 1)
        .await
        .map_err(into_problem)?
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
    if row.state.is_terminal() {
        return Ok(outcome_of(&row));
    }
    let settled = settle(&mut tx, deps, &run, &row).await?;
    tx.commit().await.map_err(into_problem)?;
    Ok(settled)
}

/// Completes `row` when the thing it waits on has finished.
async fn settle(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
) -> Result<ScriptCallOutcome, Problem> {
    match row.step_type.as_str() {
        "agent" => settle_agent(conn, deps, run, row).await,
        "approval" => settle_approval(conn, run, row).await,
        "timer" => settle_timer(conn, run, row).await,
        _ => Ok(outcome_of(row)),
    }
}

/// Completes an agent call whose task is terminal.
async fn settle_agent(
    conn: &mut PgConnection,
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
) -> Result<ScriptCallOutcome, Problem> {
    let Some(task_id) = &row.task_id else {
        return Ok(outcome_of(row));
    };
    let id = task_id.parse().map_err(into_problem)?;
    let task = deps.tasks.task_state(&id).await?;
    let state = task.state;
    if !state.is_terminal() {
        return Ok(outcome_of(row));
    }
    if state == TaskState::Succeeded {
        let output = task.value.unwrap_or(Value::Null);
        engine::complete_step(conn, run, row, &output).await?;
        let row = fresh_row(conn, &run.id, &row.step_path).await?;
        return Ok(done(&row, output));
    }
    let error = format!("agent task {task_id} {state}");
    engine::fail_step(conn, run, row, &error).await?;
    Err(invalid_input("the agent call failed", vec![error]))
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
    let recorded = match row.step_type.as_str() {
        "agent" => row.input.as_ref(),
        "approval" => row.input.as_ref(),
        "timer" => row.input.as_ref(),
        "waitEvent" => row.input.as_ref(),
        _ => None,
    };
    let fingerprint = call_fingerprint(call);
    // The recorded input is in its stored form, so compare that form.
    recorded.is_some_and(|recorded| {
        daimyo_store::jsonb::value(&fingerprint).is_ok_and(|stored| *recorded == *stored)
    })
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
