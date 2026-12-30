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
//!
//! Rolling-deploy note: plain single-attempt `agent` calls (with none of
//! `timeout`, `model`, `reasoningEffort`, or `retry` set) keep the legacy
//! 5-field step input shape so rolling deploys and rollbacks stay compatible
//! for option-less calls. Calls setting any of those options carry `"v": 2`
//! (with optional `"settlement"` metadata), and retries insert additional
//! attempts (`attempt > 1`). New replicas remain compatible with legacy rows,
//! whereas pre-deploy replicas do not understand `"v": 2` inputs or
//! multi-attempt rows; deploy compatible replicas everywhere before enabling
//! those options, and drain/avoid rolling back mid-flight past `v: 2` or
//! multi-attempt runs.

use chrono::{DateTime, TimeDelta, Utc};
use daimyo_store::approvals::{self, ApprovalState, NewApproval};
use daimyo_store::timers::{self, KIND_WORKFLOW_STEP};
use daimyo_store::workflow_runs::{self, WorkflowRunRow, WorkflowRunState};
use daimyo_store::workflow_steps::{self, NewWorkflowStep, WorkflowStepRow, WorkflowStepState};
use daimyo_types::crd::{SCRIPT_CALLS_MAX, ScriptLanguage, ScriptWorkflow, WorkflowSpec};
use daimyo_types::ids::{AgentName, OperationName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{FailureReason, TaskState, TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgConnection;
use tracing::warn;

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

/// Schema version written on newly recorded script `agent` step inputs.
const RECORD_VERSION: u64 = 2;

/// Problem `code` returned when a script run is already terminal (including
/// canceled or past its deadline).
const RUN_TERMINAL_CODE: &str = "run-terminal";

/// Problem `code` returned when a script run permanently exhausts
/// [`SCRIPT_CALLS_MAX`] (retries count toward this cap).
const SCRIPT_CALL_LIMIT_CODE: &str = "script-call-limit-exceeded";

/// Failure reasons retried by default when a script `agent()` call sets `retry`
/// without specifying `retryOn`.
///
/// `FailureReason::Lost` is deliberately excluded because an unreadable journal
/// leaves interrupted tool calls unknown (`supervisor.rs`), so retrying `lost`
/// can duplicate external mutations; callers with idempotent operations may opt
/// in explicitly via `retryOn: ["lost"]`. Note that the normal task state
/// machine currently maps runtime disappearance and reported failures to `lost`,
/// `start`, or `agent_error`; `crash` is kept for tasks that record it
/// explicitly. `canceled` and `budget` are never retried even if requested.
pub const DEFAULT_RETRYABLE_REASONS: [FailureReason; 2] =
    [FailureReason::Start, FailureReason::Crash];

/// Default exponential backoff when a script `agent()` retry omits `backoff`.
fn default_retry_backoff() -> daimyo_types::crd::StepBackoff {
    daimyo_types::crd::StepBackoff {
        initial: daimyo_types::crd::Duration::from_secs(1),
        max: daimyo_types::crd::Duration::from_secs(30),
    }
}

/// Classified retry policy for a script `agent()` call (§11.5).
///
/// Every attempt counts toward [`SCRIPT_CALLS_MAX`]. When `timeout` is set on
/// the call, that timeout resets per attempt while backoff consumes only the
/// parent workflow deadline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScriptAgentRetry {
    /// Total attempts allowed, including the first (must be `1..=SCRIPT_CALLS_MAX`).
    pub max_attempts: u32,
    /// Exponential backoff bounds between attempts (defaults to `1s..=30s`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff: Option<daimyo_types::crd::StepBackoff>,
    /// Structured [`FailureReason`] values eligible for retry; defaults to
    /// [`DEFAULT_RETRYABLE_REASONS`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_on: Option<Vec<FailureReason>>,
}

impl ScriptAgentRetry {
    /// Checks that `maxAttempts` and `backoff` bounds are positive, ordered,
    /// and representable by `chrono::TimeDelta` without overflow.
    fn validate(&self) -> Result<(), Problem> {
        if self.max_attempts == 0 || self.max_attempts > SCRIPT_CALLS_MAX {
            return Err(invalid_input(
                "retry.maxAttempts must be between 1 and the script call limit",
                vec![format!("retry.maxAttempts: {}", self.max_attempts)],
            ));
        }
        if let Some(backoff) = &self.backoff {
            let initial = backoff.initial.as_secs();
            let max = backoff.max.as_secs();
            if initial == 0 || max == 0 {
                return Err(invalid_input(
                    "retry.backoff initial and max must be positive",
                    vec![format!("retry.backoff: initial={initial}s, max={max}s")],
                ));
            }
            if initial > max {
                return Err(invalid_input(
                    "retry.backoff.initial must not exceed retry.backoff.max",
                    vec![format!("retry.backoff: initial={initial}s, max={max}s")],
                ));
            }
            if checked_time_delta(max).is_none() {
                return Err(invalid_input(
                    "retry.backoff.max exceeds the representable duration range",
                    vec![format!("retry.backoff.max: {max}s")],
                ));
            }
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
        /// Per-attempt deadline duration for the child task. When omitted, the
        /// normal task/operation default applies; the parent workflow's
        /// absolute deadline always caps execution via `deadline_cap`.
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
    /// When a pending `sleep` or retry backoff ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_at: Option<DateTime<Utc>>,
    /// When the engine recorded the call's completion; the runner's script
    /// clock moves to it (§11.5). Set once `done`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
}

/// Persisted failure/retry decision stored under `input.settlement` on failed
/// agent attempts so replays never re-read tasks or reclassify against newer
/// defaults.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
enum AgentSettlement {
    TaskTerminal {
        task_id: String,
        task_state: TaskState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        failure_reason: Option<FailureReason>,
        retryable: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_due_at: Option<DateTime<Utc>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal_code: Option<String>,
    },
    AdmissionRefused {
        problem: StoredProblem,
    },
}

/// Compact serializable representation of a definitive admission refusal.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredProblem {
    kind: ProblemKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    errors: Option<Value>,
}

impl StoredProblem {
    fn from_problem(problem: &Problem) -> Self {
        Self {
            kind: problem.kind,
            detail: problem.detail.clone(),
            code: problem
                .extra
                .get("code")
                .and_then(Value::as_str)
                .map(str::to_owned),
            errors: problem.extra.get("errors").cloned(),
        }
    }

    fn into_problem(self) -> Problem {
        let mut problem = Problem::new(self.kind);
        if let Some(detail) = self.detail {
            problem = problem.with_detail(detail);
        }
        if let Some(code) = self.code {
            problem = problem.with_extra("code", json!(code));
        }
        if let Some(errors) = self.errors {
            problem = problem.with_extra("errors", errors);
        }
        problem
    }
}

/// Next step decided inside Phase A's locked transaction (before dropping the
/// DB connection so `deps.tasks.*` never runs while holding a pool slot).
enum AgentAction {
    Return(Result<ScriptCallOutcome, Problem>),
    Dispatch {
        run: Box<WorkflowRunRow>,
        path: String,
        attempt: i32,
        call: Box<ScriptCall>,
    },
    Settle {
        path: String,
        attempt: i32,
        task_id: String,
    },
}

/// Reports one script call and returns its stored or newly created outcome.
///
/// A repeated report of the same site returns the existing step: a succeeded
/// step is `done` with its output, a running one is re-attached, and a pending
/// reservation is dispatched idempotently. A site whose key another call already
/// used is `invalid-input`.
pub async fn report_call(
    deps: &WorkflowDeps,
    principal: &Principal,
    run_id: &str,
    site: &ScriptCallSite,
    call: &ScriptCall,
) -> Result<ScriptCallOutcome, Problem> {
    let path = step_path(site)?;
    if !matches!(call, ScriptCall::Agent { .. }) {
        let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
        let run = running_script_for_update(&mut tx, run_id).await?;
        authorize_runner(&mut tx, principal, &run).await?;
        let spec = engine::load_spec(&mut tx, &run).await?;
        let _script = spec
            .script
            .as_ref()
            .ok_or_else(|| into_problem("the workflow is not a script"))?;
        if let Some(existing) = workflow_steps::latest(&mut tx, run_id, &path)
            .await
            .map_err(into_problem)?
        {
            if !same_call(&existing, call) {
                return Err(key_reused_problem(&path));
            }
            let outcome = outcome_of(&existing);
            drop(tx);
            return Ok(outcome);
        }
        enforce_call_budget(&mut tx, &run).await?;
        let outcome = match call {
            ScriptCall::Approval { .. } => start_approval(&mut tx, &run, &path, call).await?,
            ScriptCall::Sleep { .. } => start_sleep(&mut tx, &run, &path, call).await?,
            ScriptCall::WaitEvent { .. } => start_event_wait(&mut tx, &run, &path, call).await?,
            ScriptCall::Agent { .. } => unreachable!("handled below"),
        };
        tx.commit().await.map_err(into_problem)?;
        return Ok(outcome);
    }

    // Phase A: validate and either read existing state or durably reserve the
    // attempt row under `workflow_runs FOR UPDATE`, then release the tx before
    // calling `deps.tasks.*`.
    let action = {
        let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
        let run = running_script_for_update(&mut tx, run_id).await?;
        authorize_runner(&mut tx, principal, &run).await?;
        let spec = engine::load_spec(&mut tx, &run).await?;
        let _script = spec
            .script
            .as_ref()
            .ok_or_else(|| into_problem("the workflow is not a script"))?;
        if let Some(existing) = workflow_steps::latest(&mut tx, run_id, &path)
            .await
            .map_err(into_problem)?
        {
            if !same_call(&existing, call) {
                return Err(key_reused_problem(&path));
            }
            let action = plan_existing_agent(&mut tx, &run, existing).await?;
            tx.commit().await.map_err(into_problem)?;
            action
        } else {
            validate_agent_call(&run, call)?;
            ensure_run_not_expired(&run, Utc::now())?;
            enforce_call_budget(&mut tx, &run).await?;
            reserve_agent_attempt(&mut tx, &run, &path, 1, call).await?;
            tx.commit().await.map_err(into_problem)?;
            AgentAction::Dispatch {
                run: Box::new(run),
                path,
                attempt: 1,
                call: Box::new(call.clone()),
            }
        }
    };

    execute_agent_action(deps, run_id, action).await
}

/// Polls a pending call, completing it once its task, approval or timer has
/// finished (§11.5).
pub async fn poll_call(
    deps: &WorkflowDeps,
    principal: &Principal,
    run_id: &str,
    step_path: &str,
) -> Result<ScriptCallOutcome, Problem> {
    // Phase A: inspect latest attempt under `workflow_runs FOR UPDATE` without
    // holding a DB connection across `deps.tasks.*`.
    let action = {
        let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
        let run = running_script_for_update(&mut tx, run_id).await?;
        authorize_runner(&mut tx, principal, &run).await?;
        let row = workflow_steps::latest(&mut tx, run_id, step_path)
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
        if row.step_type == "agent" {
            let action = plan_existing_agent(&mut tx, &run, row).await?;
            tx.commit().await.map_err(into_problem)?;
            action
        } else {
            if row.state.is_terminal() {
                return Ok(outcome_of(&row));
            }
            let settled = match row.step_type.as_str() {
                "approval" => settle_approval(&mut tx, &run, &row).await?,
                "timer" => settle_timer(&mut tx, &run, &row).await?,
                _ => outcome_of(&row),
            };
            tx.commit().await.map_err(into_problem)?;
            return Ok(settled);
        }
    };

    execute_agent_action(deps, run_id, action).await
}

/// Decides the next step for an existing agent attempt row under the run lock.
async fn plan_existing_agent(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: WorkflowStepRow,
) -> Result<AgentAction, Problem> {
    match row.state {
        WorkflowStepState::Succeeded => Ok(AgentAction::Return(Ok(outcome_of(&row)))),
        WorkflowStepState::Pending => match row.task_id {
            Some(task_id) => Ok(AgentAction::Settle {
                path: row.step_path,
                attempt: row.attempt,
                task_id,
            }),
            None => {
                let call = decode_agent_call(&row)?;
                Ok(AgentAction::Dispatch {
                    run: Box::new(run.clone()),
                    path: row.step_path,
                    attempt: row.attempt,
                    call: Box::new(call),
                })
            }
        },
        WorkflowStepState::Running => match row.task_id {
            Some(task_id) => Ok(AgentAction::Settle {
                path: row.step_path,
                attempt: row.attempt,
                task_id,
            }),
            None => Ok(AgentAction::Return(Ok(outcome_of(&row)))),
        },
        WorkflowStepState::Failed => plan_failed_agent(conn, run, &row).await,
        WorkflowStepState::Skipped | WorkflowStepState::Canceled => {
            Ok(AgentAction::Return(Ok(outcome_of(&row))))
        }
    }
}

/// Reads the persisted settlement decision for a failed agent attempt and
/// either returns it, waits out its retry backoff, or reserves the next attempt
/// atomically under the caller's run lock.
async fn plan_failed_agent(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
) -> Result<AgentAction, Problem> {
    let Some(settlement) = decode_settlement(row)? else {
        return Ok(AgentAction::Return(Err(legacy_agent_failure_problem(row))));
    };
    match settlement {
        AgentSettlement::AdmissionRefused { problem } => {
            Ok(AgentAction::Return(Err(problem.into_problem())))
        }
        AgentSettlement::TaskTerminal {
            task_id,
            task_state,
            failure_reason,
            retryable,
            retry_due_at,
            terminal_code,
        } => {
            if !retryable {
                return Ok(AgentAction::Return(Err(agent_failure_problem(
                    &task_id,
                    task_state,
                    failure_reason,
                    terminal_code.as_deref(),
                ))));
            }
            let due_at = retry_due_at.unwrap_or_else(|| row.ended_at.unwrap_or(row.started_at));
            let now = Utc::now();
            if due_at > now {
                return Ok(AgentAction::Return(Ok(ScriptCallOutcome {
                    step_path: row.step_path.clone(),
                    done: false,
                    output: None,
                    task_id: None,
                    approval_id: None,
                    due_at: Some(due_at),
                    completed_at: None,
                })));
            }
            if run.deadline.is_some_and(|end| now >= end) {
                let updated = AgentSettlement::TaskTerminal {
                    task_id: task_id.clone(),
                    task_state,
                    failure_reason,
                    retryable: false,
                    retry_due_at: None,
                    terminal_code: Some(RUN_TERMINAL_CODE.to_owned()),
                };
                persist_settlement(conn, run, row, &updated).await?;
                return Ok(AgentAction::Return(Err(run_deadline_problem())));
            }
            if call_limit_reached(conn, run).await? {
                let updated = AgentSettlement::TaskTerminal {
                    task_id,
                    task_state,
                    failure_reason,
                    retryable: false,
                    retry_due_at: None,
                    terminal_code: Some(SCRIPT_CALL_LIMIT_CODE.to_owned()),
                };
                persist_settlement(conn, run, row, &updated).await?;
                return Ok(AgentAction::Return(Err(call_limit_problem())));
            }
            let call = decode_agent_call(row)?;
            let next_attempt = row.attempt + 1;
            reserve_agent_attempt(conn, run, &row.step_path, next_attempt, &call).await?;
            Ok(AgentAction::Dispatch {
                run: Box::new(run.clone()),
                path: row.step_path.clone(),
                attempt: next_attempt,
                call: Box::new(call),
            })
        }
    }
}

/// Runs Phase B (no DB lock/connection held) and Phase C (atomic settlement
/// under `workflow_runs FOR UPDATE`) for an [`AgentAction`].
async fn execute_agent_action(
    deps: &WorkflowDeps,
    run_id: &str,
    action: AgentAction,
) -> Result<ScriptCallOutcome, Problem> {
    match action {
        AgentAction::Return(result) => result,
        AgentAction::Dispatch {
            run,
            path,
            attempt,
            call,
        } => dispatch_reserved_agent(deps, &run, &path, attempt, &call).await,
        AgentAction::Settle {
            path,
            attempt,
            task_id,
        } => settle_running_agent(deps, run_id, &path, attempt, &task_id).await,
    }
}

/// Phase B + C for a durably reserved `pending` agent attempt row.
async fn dispatch_reserved_agent(
    deps: &WorkflowDeps,
    run: &WorkflowRunRow,
    path: &str,
    attempt: i32,
    call: &ScriptCall,
) -> Result<ScriptCallOutcome, Problem> {
    let ScriptCall::Agent {
        agent,
        operation,
        input,
        endpoint,
        timeout,
        model,
        reasoning_effort,
        ..
    } = call
    else {
        return Err(into_problem("not an agent call"));
    };
    let requested_timeout = parse_agent_timeout(timeout.as_deref())?;
    let (project, agent_name) = parse_agent(&run.project, agent)?;
    let operation_name: OperationName = operation.parse().map_err(|_| {
        invalid_input(
            "the call names no operation",
            vec![format!("operation: {operation:?}")],
        )
    })?;
    let principal = engine::workflow_principal(run)?;
    let started_res = deps
        .tasks
        .start_task(
            &principal,
            CreateTaskRequest {
                memory: Vec::new(),
                org: run.org_id.parse().map_err(into_problem)?,
                project,
                agent: agent_name,
                operation: operation_name,
                input: input.clone(),
                endpoint: endpoint.clone(),
                idempotency_key: launcher::idempotency_key(&run.id, path, attempt),
                trigger: TriggerInfo::new(TriggerKind::Workflow, run.principal.clone())
                    .with_workflow_run_id(run.id.clone()),
                model: model.clone(),
                reasoning_effort: reasoning_effort.clone(),
                deadline: requested_timeout,
                deadline_cap: run.deadline,
                priority: None,
                fairness_key: None,
            },
        )
        .await;

    let started = match started_res {
        Ok(started) => started,
        Err(problem) => {
            if is_run_terminal_problem(&problem) || is_transient_admission_error(&problem) {
                return Err(problem);
            }
            // Persist definitive admission refusals durably so a caught error
            // followed by runner loss never replays and re-executes the call.
            let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
            let current = running_script_for_update(&mut tx, &run.id).await?;
            let Some(row) = workflow_steps::get(&mut tx, &current.id, path, attempt)
                .await
                .map_err(into_problem)?
            else {
                return Err(problem);
            };
            if row.state == WorkflowStepState::Pending && row.task_id.is_none() {
                let refusal = AgentSettlement::AdmissionRefused {
                    problem: StoredProblem::from_problem(&problem),
                };
                let updated = with_settlement(row.input.as_ref(), &refusal);
                let msg = problem
                    .detail
                    .clone()
                    .unwrap_or_else(|| problem.title.clone());
                if let Some(failed) = workflow_steps::fail_with_input(
                    &mut tx,
                    &current.id,
                    path,
                    attempt,
                    &msg,
                    &updated,
                )
                .await
                .map_err(into_problem)?
                {
                    engine::emit_step_state(&mut tx, &current, &failed, "failed", None, Some(&msg))
                        .await?;
                }
                tx.commit().await.map_err(into_problem)?;
                return Err(problem);
            }
            let result = result_of_existing_row(&row)?;
            tx.commit().await.map_err(into_problem)?;
            return result;
        }
    };

    let task = deps.tasks.task_state(&started.id).await?;
    let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
    let Some(current) = workflow_runs::get_for_update(&mut tx, &run.id)
        .await
        .map_err(into_problem)?
    else {
        drop(tx);
        cancel_escaped_task(deps, &principal, &started.id).await;
        return Err(crate::error::not_found("workflow run", &run.id));
    };
    if current.state.is_terminal() {
        let err = run_terminal_problem(&current);
        drop(tx);
        cancel_escaped_task(deps, &principal, &started.id).await;
        return Err(err);
    }
    let started_endpoint = endpoint.clone().unwrap_or_else(|| "stable".to_owned());
    let admitted = workflow_steps::admit(
        &mut tx,
        &current.id,
        path,
        attempt,
        started.id.as_str(),
        &started_endpoint,
    )
    .await
    .map_err(into_problem)?;
    let row = fresh_row_attempt(&mut tx, &current.id, path, attempt).await?;
    if !admitted {
        let result = result_of_existing_row(&row)?;
        tx.commit().await.map_err(into_problem)?;
        return result;
    }
    engine::emit_step_state(&mut tx, &current, &row, "running", None, None).await?;
    let result = settle_admitted_agent(&mut tx, &current, &row, started.id.as_str(), &task).await?;
    tx.commit().await.map_err(into_problem)?;
    result
}

/// Phase B + C for an already-admitted `running` agent task.
async fn settle_running_agent(
    deps: &WorkflowDeps,
    run_id: &str,
    path: &str,
    attempt: i32,
    task_id: &str,
) -> Result<ScriptCallOutcome, Problem> {
    let id = task_id.parse().map_err(into_problem)?;
    let task = deps.tasks.task_state(&id).await?;
    if !task.state.is_terminal() {
        return Ok(ScriptCallOutcome {
            step_path: path.to_owned(),
            done: false,
            output: None,
            task_id: Some(task_id.to_owned()),
            approval_id: None,
            due_at: None,
            completed_at: None,
        });
    }
    let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
    let run = running_script_for_update(&mut tx, run_id).await?;
    let row = fresh_row_attempt(&mut tx, &run.id, path, attempt).await?;
    if row.state.is_terminal() {
        let result = result_of_existing_row(&row)?;
        tx.commit().await.map_err(into_problem)?;
        return result;
    }
    let result = settle_admitted_agent(&mut tx, &run, &row, task_id, &task).await?;
    tx.commit().await.map_err(into_problem)?;
    result
}

/// Single centralized settlement path for an admitted agent task snapshot.
async fn settle_admitted_agent(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
    task_id: &str,
    task: &TaskSnapshot,
) -> Result<Result<ScriptCallOutcome, Problem>, Problem> {
    if !task.state.is_terminal() {
        return Ok(Ok(outcome_of(row)));
    }
    if task.state == TaskState::Succeeded {
        let output = task.value.clone().unwrap_or(Value::Null);
        engine::complete_step(conn, run, row, &output).await?;
        let row = fresh_row_attempt(conn, &run.id, &row.step_path, row.attempt).await?;
        return Ok(Ok(done(&row, output)));
    }
    let call = decode_agent_call(row)?;
    let retry = match &call {
        ScriptCall::Agent { retry, .. } => retry.as_ref(),
        _ => None,
    };
    let error = format!("agent task {task_id} {}", task.state);
    if !engine::fail_step(conn, run, row, &error).await? {
        let latest = fresh_row_attempt(conn, &run.id, &row.step_path, row.attempt).await?;
        return result_of_existing_row(&latest);
    }
    let failed = fresh_row_attempt(conn, &run.id, &row.step_path, row.attempt).await?;
    let due_at = retry.and_then(|policy| {
        classify_retry(
            policy,
            failed.attempt,
            task.state,
            task.failure_reason,
            failed.ended_at.unwrap_or(failed.started_at),
            run.deadline,
        )
    });
    let settlement = AgentSettlement::TaskTerminal {
        task_id: task_id.to_owned(),
        task_state: task.state,
        failure_reason: task.failure_reason,
        retryable: due_at.is_some(),
        retry_due_at: due_at,
        terminal_code: None,
    };
    persist_settlement(conn, run, &failed, &settlement).await?;
    if let Some(due_at) = due_at {
        return Ok(Ok(ScriptCallOutcome {
            step_path: failed.step_path,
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
        task.state,
        task.failure_reason,
        None,
    )))
}

/// Best-effort cancellation of a child task admitted while its run turned terminal.
async fn cancel_escaped_task(
    deps: &WorkflowDeps,
    principal: &Principal,
    task_id: &daimyo_types::ids::TaskId,
) {
    if let Err(err) = deps.tasks.cancel_task(principal, task_id).await {
        warn!(
            task = %task_id,
            error = %err.detail.unwrap_or(err.title),
            "failed to cancel task admitted while script run terminated"
        );
    }
}

/// Inserts a durable `pending` reservation for `(run.id, path, attempt)` with
/// `task_id = NULL` before calling `deps.tasks.start_task`.
async fn reserve_agent_attempt(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    attempt: i32,
    call: &ScriptCall,
) -> Result<(), Problem> {
    let endpoint = match call {
        ScriptCall::Agent { endpoint, .. } => {
            Some(endpoint.clone().unwrap_or_else(|| "stable".to_owned()))
        }
        _ => None,
    };
    workflow_steps::insert_pending(
        conn,
        &NewWorkflowStep {
            workflow_run_id: run.id.clone(),
            org: run.org_id.clone(),
            step_path: path.to_owned(),
            step_id: leaf(path),
            step_type: "agent".to_owned(),
            input: Some(recorded_agent_call(call)),
            task_id: None,
            approval_id: None,
            timer_id: None,
            swarm_id: None,
            endpoint,
        },
        attempt,
        "",
    )
    .await
    .map_err(into_problem)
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
                trigger: TriggerInfo::new(TriggerKind::Workflow, run.principal.clone())
                    .with_workflow_run_id(run.id.clone()),
                model: None,
                reasoning_effort: None,
                deadline: spec.timeout.map(|timeout| timeout.to_std()),
                deadline_cap: run.deadline,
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
/// or with the task's state when it recorded none. Any running child tasks
/// canceled with the run are appended to `orphans` for post-commit cancel.
pub(crate) async fn finish_from_runner(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    runner: &WorkflowStepRow,
    task: &TaskSnapshot,
    orphans: &mut Vec<engine::Orphan>,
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
            orphans,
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
            orphans,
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

/// Locks and returns the live script run, returning `409 run-terminal` once terminal.
async fn running_script_for_update(
    conn: &mut PgConnection,
    run_id: &str,
) -> Result<WorkflowRunRow, Problem> {
    let run = workflow_runs::get_for_update(conn, run_id)
        .await
        .map_err(into_problem)?
        .ok_or_else(|| crate::error::not_found("workflow run", run_id))?;
    if run.state.is_terminal() {
        return Err(run_terminal_problem(&run));
    }
    Ok(run)
}

fn run_terminal_problem(run: &WorkflowRunRow) -> Problem {
    conflict(format!(
        "workflow run {} is {}, which is terminal",
        run.id, run.state
    ))
    .with_extra("code", json!(RUN_TERMINAL_CODE))
}

fn run_deadline_problem() -> Problem {
    conflict("the workflow run deadline has passed").with_extra("code", json!(RUN_TERMINAL_CODE))
}

fn is_run_terminal_problem(problem: &Problem) -> bool {
    problem.kind == ProblemKind::Conflict
        && problem.extra.get("code") == Some(&json!(RUN_TERMINAL_CODE))
}

fn is_transient_admission_error(problem: &Problem) -> bool {
    matches!(
        problem.kind,
        ProblemKind::Unavailable | ProblemKind::QuotaExceeded
    )
}

fn key_reused_problem(path: &str) -> Problem {
    invalid_input(
        "the call key was already used by a different call",
        vec![format!("script-key-reused: {path}")],
    )
}

fn call_limit_problem() -> Problem {
    Problem::new(ProblemKind::InvalidInput)
        .with_detail(format!(
            "the script made {SCRIPT_CALLS_MAX} calls, the limit (retries count toward this limit)"
        ))
        .with_extra("code", json!(SCRIPT_CALL_LIMIT_CODE))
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

async fn call_limit_reached(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
) -> Result<bool, Problem> {
    let calls = workflow_steps::count_script_calls(conn, &run.id, RUNNER_STEP)
        .await
        .map_err(into_problem)?;
    Ok(calls >= i64::from(SCRIPT_CALLS_MAX))
}

/// Refuses the call once the run has reached the permanent call cap (§11.5).
/// Returns non-retryable `422 invalid-input` (`script-call-limit-exceeded`)
/// rather than `429` so SDKs do not spin retrying a permanent limit.
async fn enforce_call_budget(conn: &mut PgConnection, run: &WorkflowRunRow) -> Result<(), Problem> {
    if call_limit_reached(conn, run).await? {
        return Err(call_limit_problem());
    }
    Ok(())
}

fn ensure_run_not_expired(run: &WorkflowRunRow, now: DateTime<Utc>) -> Result<(), Problem> {
    if run.deadline.is_some_and(|end| now >= end) {
        return Err(run_deadline_problem());
    }
    Ok(())
}

fn checked_time_delta(secs: u64) -> Option<TimeDelta> {
    i64::try_from(secs).ok().and_then(TimeDelta::try_seconds)
}

/// Validates a script `agent()` call's target names, optional timeout, and
/// retry policy before reserving its step row.
fn validate_agent_call(run: &WorkflowRunRow, call: &ScriptCall) -> Result<(), Problem> {
    let ScriptCall::Agent {
        agent,
        operation,
        timeout,
        retry,
        ..
    } = call
    else {
        return Err(into_problem("not an agent call"));
    };
    let _ = parse_agent(&run.project, agent)?;
    let _: OperationName = operation.parse().map_err(|_| {
        invalid_input(
            "the call names no operation",
            vec![format!("operation: {operation:?}")],
        )
    })?;
    let _ = parse_agent_timeout(timeout.as_deref())?;
    if let Some(retry) = retry {
        retry.validate()?;
    }
    Ok(())
}

/// Parses the stable per-attempt child timeout requested by `opts.timeout`.
///
/// Unlike wall-clock `run.deadline - now`, this value never drifts across
/// retries or crash recovery, preserving task idempotency and normal task
/// deadline defaults when omitted. The parent workflow's absolute deadline is
/// enforced separately via `CreateTaskRequest::deadline_cap`.
fn parse_agent_timeout(timeout: Option<&str>) -> Result<Option<std::time::Duration>, Problem> {
    let Some(raw) = timeout else {
        return Ok(None);
    };
    let parsed = daimyo_types::crd::Duration::parse(raw).map_err(|_| {
        invalid_input(
            "the agent call timeout is not a duration",
            vec![format!("timeout: {raw:?}")],
        )
    })?;
    let secs = parsed.as_secs();
    if secs == 0 {
        return Err(invalid_input(
            "the agent call timeout must be positive",
            vec![format!("timeout: {raw:?}")],
        ));
    }
    if checked_time_delta(secs).is_none() {
        return Err(invalid_input(
            "the agent call timeout exceeds the representable duration range",
            vec![format!("timeout: {raw:?}")],
        ));
    }
    Ok(Some(parsed.to_std()))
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
    let delta = checked_time_delta(delay_secs)?;
    let due_at = ended_at.checked_add_signed(delta)?;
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
    code: Option<&str>,
) -> Problem {
    let error = format!("agent task {task_id} {state}");
    let mut problem = invalid_input("the agent call failed", vec![error])
        .with_extra("taskState", json!(state.to_string()));
    if let Some(reason) = failure_reason {
        problem = problem.with_extra("failureReason", json!(reason.to_string()));
    }
    if let Some(code) = code {
        problem = problem.with_extra("code", json!(code));
    }
    problem
}

fn legacy_agent_failure_problem(row: &WorkflowStepRow) -> Problem {
    let message = row
        .error
        .clone()
        .filter(|m| !m.is_empty())
        .or_else(|| {
            row.task_id
                .as_deref()
                .map(|task_id| format!("agent task {task_id} failed"))
        })
        .unwrap_or_else(|| "the agent call failed".to_owned());
    invalid_input("the agent call failed", vec![message])
}

fn with_settlement(input: Option<&Value>, settlement: &AgentSettlement) -> Value {
    let mut obj = input
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    obj.insert(
        "settlement".to_owned(),
        serde_json::to_value(settlement).expect("settlement serializes"),
    );
    Value::Object(obj)
}

async fn persist_settlement(
    conn: &mut PgConnection,
    run: &WorkflowRunRow,
    row: &WorkflowStepRow,
    settlement: &AgentSettlement,
) -> Result<(), Problem> {
    let updated = with_settlement(row.input.as_ref(), settlement);
    workflow_steps::set_input(conn, &run.id, &row.step_path, row.attempt, &updated)
        .await
        .map_err(into_problem)?;
    Ok(())
}

fn decode_agent_call(row: &WorkflowStepRow) -> Result<ScriptCall, Problem> {
    let input = row
        .input
        .as_ref()
        .ok_or_else(|| into_problem(format!("agent step {} is missing input", row.step_path)))?;
    serde_json::from_value(input.clone()).map_err(|err| {
        into_problem(format!(
            "agent step {} input is unreadable: {err}",
            row.step_path
        ))
    })
}

fn decode_settlement(row: &WorkflowStepRow) -> Result<Option<AgentSettlement>, Problem> {
    let Some(raw) = row.input.as_ref().and_then(|input| input.get("settlement")) else {
        return Ok(None);
    };
    serde_json::from_value(raw.clone())
        .map(Some)
        .map_err(|err| {
            into_problem(format!(
                "agent step {} settlement metadata is unreadable: {err}",
                row.step_path
            ))
        })
}

fn result_of_existing_row(
    row: &WorkflowStepRow,
) -> Result<Result<ScriptCallOutcome, Problem>, Problem> {
    if row.state == WorkflowStepState::Failed {
        return match decode_settlement(row)? {
            Some(AgentSettlement::AdmissionRefused { problem }) => Ok(Err(problem.into_problem())),
            Some(AgentSettlement::TaskTerminal {
                retryable: true,
                retry_due_at,
                ..
            }) => Ok(Ok(ScriptCallOutcome {
                step_path: row.step_path.clone(),
                done: false,
                output: None,
                task_id: None,
                approval_id: None,
                due_at: retry_due_at,
                completed_at: None,
            })),
            Some(AgentSettlement::TaskTerminal {
                task_id,
                task_state,
                failure_reason,
                retryable: false,
                terminal_code,
                ..
            }) => Ok(Err(agent_failure_problem(
                &task_id,
                task_state,
                failure_reason,
                terminal_code.as_deref(),
            ))),
            None => Ok(Err(legacy_agent_failure_problem(row))),
        };
    }
    Ok(Ok(outcome_of(row)))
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
///
/// Deliberately does not lock or update the timer row: `fire_due_timers` locks
/// `timers` before flagging `workflow_runs`, so completing the step here without
/// touching `timers` avoids a `run -> timer` vs `timer -> run` deadlock cycle.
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
///
/// Legacy rows (no `"v"` field) compare only the original 5-field identity so
/// pre-deploy in-flight runs still replay cleanly. Versioned (`"v": 2`) rows
/// compare execution options (`timeout`, `model`, `reasoningEffort`, `retry`)
/// too so materially different calls never alias onto one key; `"settlement"`
/// is always excluded from equality.
fn same_call(row: &WorkflowStepRow, call: &ScriptCall) -> bool {
    let Some(recorded) = row.input.as_ref() else {
        return false;
    };
    if row.step_type == "agent" {
        return same_agent_record(recorded, call);
    }
    let fingerprint = call_fingerprint(call);
    daimyo_store::jsonb::value(&fingerprint).is_ok_and(|stored| *recorded == *stored)
}

fn same_agent_record(recorded: &Value, call: &ScriptCall) -> bool {
    let versioned = recorded.get("v").and_then(Value::as_u64) == Some(RECORD_VERSION);
    if versioned {
        let candidate = recorded_agent_call(call);
        let Ok(stored) = daimyo_store::jsonb::value(&candidate) else {
            return false;
        };
        agent_v2_identity(recorded) == agent_v2_identity(&stored)
    } else {
        let fingerprint = call_fingerprint(call);
        let Ok(stored) = daimyo_store::jsonb::value(&fingerprint) else {
            return false;
        };
        agent_legacy_identity(recorded) == agent_legacy_identity(&stored)
    }
}

fn agent_legacy_identity(value: &Value) -> Option<(&str, &str, &str, &Value, Option<&str>)> {
    Some((
        value.get("kind")?.as_str()?,
        value.get("agent")?.as_str()?,
        value.get("operation")?.as_str()?,
        value.get("input")?,
        value.get("endpoint").and_then(Value::as_str),
    ))
}

#[derive(PartialEq, Eq)]
struct AgentV2Identity<'a> {
    kind: &'a str,
    agent: &'a str,
    operation: &'a str,
    input: &'a Value,
    endpoint: Option<&'a str>,
    timeout: Option<&'a str>,
    model: Option<&'a str>,
    reasoning_effort: Option<&'a str>,
    retry: Option<&'a Value>,
}

fn agent_v2_identity(value: &Value) -> Option<AgentV2Identity<'_>> {
    Some(AgentV2Identity {
        kind: value.get("kind")?.as_str()?,
        agent: value.get("agent")?.as_str()?,
        operation: value.get("operation")?.as_str()?,
        input: value.get("input")?,
        endpoint: value.get("endpoint").and_then(Value::as_str),
        timeout: value.get("timeout").and_then(Value::as_str),
        model: value.get("model").and_then(Value::as_str),
        reasoning_effort: value.get("reasoningEffort").and_then(Value::as_str),
        retry: value.get("retry").filter(|v| !v.is_null()),
    })
}

/// Persists an `agent` call record. Plain option-less calls keep the legacy
/// 5-field shape (no `"v"` field) for rolling-deploy/rollback compatibility;
/// calls carrying any v2 dial (`timeout`, `model`, `reasoningEffort`, or
/// `retry`) record `"v": 2` so `same_call` preserves exact policy identity.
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
            let has_dials = timeout.is_some()
                || model.is_some()
                || reasoning_effort.is_some()
                || retry.is_some();
            if !has_dials {
                return call_fingerprint(call);
            }
            let mut value = json!({
                "v": RECORD_VERSION,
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
    use daimyo_types::crd::{Duration as CrdDuration, StepBackoff};

    fn sample_agent(
        model: Option<&str>,
        timeout: Option<&str>,
        retry: Option<ScriptAgentRetry>,
    ) -> ScriptCall {
        ScriptCall::Agent {
            agent: "foundry/forecaster".to_owned(),
            operation: "forecast".to_owned(),
            input: json!({"q": "x"}),
            endpoint: None,
            timeout: timeout.map(str::to_owned),
            model: model.map(str::to_owned),
            reasoning_effort: None,
            retry,
        }
    }

    #[test]
    fn parse_agent_timeout_stays_stable_and_rejects_invalid_values() {
        assert_eq!(parse_agent_timeout(None).unwrap(), None);
        assert_eq!(
            parse_agent_timeout(Some("5m")).unwrap(),
            Some(std::time::Duration::from_secs(300))
        );
        assert_eq!(
            parse_agent_timeout(Some("bad")).unwrap_err().kind,
            ProblemKind::InvalidInput
        );
        assert_eq!(
            parse_agent_timeout(Some("0s")).unwrap_err().kind,
            ProblemKind::InvalidInput
        );
        assert_eq!(
            parse_agent_timeout(Some("10000000000000000s"))
                .unwrap_err()
                .kind,
            ProblemKind::InvalidInput
        );
    }

    #[test]
    fn retry_validate_rejects_zero_inverted_and_overflow_backoff() {
        let valid = ScriptAgentRetry {
            max_attempts: 3,
            backoff: Some(StepBackoff {
                initial: CrdDuration::from_secs(2),
                max: CrdDuration::from_secs(10),
            }),
            retry_on: None,
        };
        assert!(valid.validate().is_ok());

        for bad in [
            ScriptAgentRetry {
                max_attempts: 0,
                backoff: None,
                retry_on: None,
            },
            ScriptAgentRetry {
                max_attempts: 2,
                backoff: Some(StepBackoff {
                    initial: CrdDuration::from_secs(0),
                    max: CrdDuration::from_secs(10),
                }),
                retry_on: None,
            },
            ScriptAgentRetry {
                max_attempts: 2,
                backoff: Some(StepBackoff {
                    initial: CrdDuration::from_secs(10),
                    max: CrdDuration::from_secs(2),
                }),
                retry_on: None,
            },
            ScriptAgentRetry {
                max_attempts: 2,
                backoff: Some(StepBackoff {
                    initial: CrdDuration::from_secs(1),
                    max: CrdDuration::from_secs(10_000_000_000_000_000),
                }),
                retry_on: None,
            },
        ] {
            assert_eq!(bad.validate().unwrap_err().kind, ProblemKind::InvalidInput);
        }
    }

    #[test]
    fn classify_retry_excludes_lost_by_default_and_handles_opt_in_and_overflow() {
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
                Some(FailureReason::Start),
                ended,
                None
            ),
            Some(ended + TimeDelta::seconds(2))
        );
        assert_eq!(
            classify_retry(&policy, 1, TaskState::Lost, None, ended, None),
            None,
            "lost is ambiguous and must require explicit opt-in"
        );
        assert_eq!(
            classify_retry(
                &policy,
                1,
                TaskState::Failed,
                Some(FailureReason::Lost),
                ended,
                None
            ),
            None
        );

        let lost_opt_in = ScriptAgentRetry {
            max_attempts: 3,
            backoff: Some(StepBackoff {
                initial: CrdDuration::from_secs(2),
                max: CrdDuration::from_secs(10),
            }),
            retry_on: Some(vec![FailureReason::Lost]),
        };
        assert_eq!(
            classify_retry(&lost_opt_in, 2, TaskState::Lost, None, ended, None),
            Some(ended + TimeDelta::seconds(4))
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
                Some(FailureReason::Start),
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
                Some(FailureReason::Start),
                ended,
                Some(ended + TimeDelta::seconds(2))
            ),
            None,
            "retry due at or after workflow deadline is skipped"
        );

        let overflow = ScriptAgentRetry {
            max_attempts: 2,
            backoff: Some(StepBackoff {
                initial: CrdDuration::from_secs(10_000_000_000_000_000),
                max: CrdDuration::from_secs(10_000_000_000_000_000),
            }),
            retry_on: None,
        };
        assert_eq!(
            classify_retry(
                &overflow,
                1,
                TaskState::Failed,
                Some(FailureReason::Start),
                ended,
                None
            ),
            None,
            "overflowing backoff never panics"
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
    fn same_agent_record_separates_legacy_rows_from_versioned_dials_and_ignores_settlement() {
        let retry = ScriptAgentRetry {
            max_attempts: 2,
            backoff: Some(StepBackoff {
                initial: CrdDuration::from_secs(1),
                max: CrdDuration::from_secs(5),
            }),
            retry_on: Some(vec![FailureReason::Start]),
        };
        let call = sample_agent(Some("moira/frontier"), Some("5m"), Some(retry.clone()));
        let recorded = recorded_agent_call(&call);
        let decoded: ScriptCall = serde_json::from_value(recorded.clone()).unwrap();
        assert_eq!(decoded, call);
        assert!(same_agent_record(&recorded, &call));

        // Persisted settlement metadata never breaks replay equality.
        let settled = with_settlement(
            Some(&recorded),
            &AgentSettlement::AdmissionRefused {
                problem: StoredProblem {
                    kind: ProblemKind::BudgetExceeded,
                    detail: Some("budget exhausted".to_owned()),
                    code: None,
                    errors: None,
                },
            },
        );
        assert!(same_agent_record(&settled, &call));

        // Materially different execution options on a versioned row must not alias.
        assert!(!same_agent_record(
            &recorded,
            &sample_agent(Some("moira/balanced"), Some("5m"), Some(retry.clone()))
        ));
        assert!(!same_agent_record(
            &recorded,
            &sample_agent(Some("moira/frontier"), Some("10m"), Some(retry))
        ));
        assert!(!same_agent_record(
            &recorded,
            &sample_agent(Some("moira/frontier"), Some("5m"), None)
        ));
        assert!(!same_agent_record(
            &recorded,
            &sample_agent(None, None, None)
        ));

        // Legacy rows (no `v` field) match on the original 5-field identity.
        let legacy = json!({
            "kind": "agent",
            "agent": "foundry/forecaster",
            "operation": "forecast",
            "input": {"q": "x"},
            "endpoint": null
        });
        assert!(same_agent_record(&legacy, &call));
        assert!(same_agent_record(&legacy, &sample_agent(None, None, None)));

        // Plain option-less calls stay on the legacy 5-field shape (no `v`).
        let plain = sample_agent(None, None, None);
        let plain_recorded = recorded_agent_call(&plain);
        assert_eq!(plain_recorded, legacy);
        assert!(plain_recorded.get("v").is_none());
    }

    #[test]
    fn validate_agent_call_rejects_bad_agent_or_operation_before_reservation() {
        let run = WorkflowRunRow {
            successor_run_id: None,
            continuation_depth: 0,
            continuation_history: None,
            open_handles: json!({}),
            id: "01JRUN".to_owned(),
            org_id: "seven30".to_owned(),
            project: "siege".to_owned(),
            workflow: "audit".to_owned(),
            generation: 1,
            input: json!({}),
            state: WorkflowRunState::Running,
            failure: None,
            output: None,
            deadline: None,
            trigger: json!({}),
            principal: "user:test".to_owned(),
            act: None,
            needs_advance: false,
            lease_owner: None,
            lease_expires_at: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            ended_at: None,
        };
        let bad_agent = ScriptCall::Agent {
            agent: "BAD AGENT!".to_owned(),
            operation: "forecast".to_owned(),
            input: json!({}),
            endpoint: None,
            timeout: None,
            model: None,
            reasoning_effort: None,
            retry: None,
        };
        assert_eq!(
            validate_agent_call(&run, &bad_agent).unwrap_err().kind,
            ProblemKind::InvalidInput
        );
        let bad_op = ScriptCall::Agent {
            agent: "siege".to_owned(),
            operation: "BAD OP!".to_owned(),
            input: json!({}),
            endpoint: None,
            timeout: None,
            model: None,
            reasoning_effort: None,
            retry: None,
        };
        assert_eq!(
            validate_agent_call(&run, &bad_op).unwrap_err().kind,
            ProblemKind::InvalidInput
        );
    }

    #[test]
    fn permanent_call_limit_and_transient_admission_classification() {
        let cap = call_limit_problem();
        assert_eq!(cap.kind, ProblemKind::InvalidInput);
        assert_eq!(cap.extra.get("code"), Some(&json!(SCRIPT_CALL_LIMIT_CODE)));
        assert!(!is_transient_admission_error(&cap));
        assert!(is_transient_admission_error(&Problem::new(
            ProblemKind::Unavailable
        )));
        assert!(is_transient_admission_error(&Problem::new(
            ProblemKind::QuotaExceeded
        )));
        assert!(!is_transient_admission_error(&Problem::new(
            ProblemKind::BudgetExceeded
        )));
        assert!(!is_transient_admission_error(&Problem::new(
            ProblemKind::InvalidInput
        )));
    }

    #[test]
    fn stored_problem_round_trips_object_errors_and_code() {
        let original = Problem::new(ProblemKind::InvalidInput)
            .with_detail("schema mismatch")
            .with_extra("code", json!("schema-error"))
            .with_extra("errors", json!([{"path": "/x", "message": "bad"}]));
        let stored = StoredProblem::from_problem(&original);
        let restored = stored.into_problem();
        assert_eq!(restored.kind, ProblemKind::InvalidInput);
        assert_eq!(restored.detail.as_deref(), Some("schema mismatch"));
        assert_eq!(restored.extra.get("code"), Some(&json!("schema-error")));
        assert_eq!(
            restored.extra.get("errors"),
            Some(&json!([{"path": "/x", "message": "bad"}]))
        );
    }
}
