//! How a workflow step starts an agent task (W4).
//!
//! The server implements [`TaskLauncher`] over `daimyo_engine::Admission`.
//! Tests use an in-memory fake that completes tasks with scripted outputs.
//! Agent steps are at-most-once: the idempotency key is
//! `workflow_run_id/step_path/attempt`, so a crash between start and commit
//! resumes onto the same task.

use async_trait::async_trait;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SwarmId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::{SessionClosedPolicy, SessionMissingPolicy};
use daimyo_types::task::{TaskState, TriggerInfo};
use serde_json::Value;

/// A request to create the task an `agent` step waits on.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateTaskRequest {
    /// Organization the task belongs to.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent to run.
    pub agent: AgentName,
    /// Operation to execute.
    pub operation: OperationName,
    /// The task input, already evaluated from the step's CEL expression.
    pub input: Value,
    /// Endpoint to resolve the revision from; `None` means `stable`.
    pub endpoint: Option<String>,
    /// `workflow_run_id/step_path/attempt` (§8.2, W4).
    pub idempotency_key: String,
    /// `{kind: workflow, by: <workflow run principal>}`.
    pub trigger: TriggerInfo,
    /// The memory stores the spec that starts the task names for it
    /// (SPEC-0004); empty when it names none.
    pub memory: Vec<daimyo_types::memory::MemoryMount>,
    /// Optional bounded per-task model override.
    pub model: Option<String>,
    /// Optional bounded per-task reasoning effort override.
    pub reasoning_effort: Option<String>,
    /// Optional task deadline (e.g. a script workflow's `spec.timeout`, clamped
    /// by the server's configured `deadlines.max`).
    pub deadline: Option<std::time::Duration>,
}

/// A request to send a turn to a keyed session from a workflow `agent` step or
/// an `Agent.spec.triggers[]` entry (SPEC-0005 Stage 2).
#[derive(Clone, Debug, PartialEq)]
pub struct SessionTurnRequest {
    /// Organization the session belongs to.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent to converse with.
    pub agent: AgentName,
    /// Operation to execute.
    pub operation: OperationName,
    /// Endpoint to resolve the revision from when creating; `None` means `stable`.
    pub endpoint: Option<String>,
    /// Evaluated stable session lookup key.
    pub key: String,
    /// Behavior when no session exists for `key`.
    pub on_missing: SessionMissingPolicy,
    /// Behavior when the latest session for `key` is closed.
    pub on_closed: SessionClosedPolicy,
    /// Optional idle TTL override when creating a fresh session.
    pub idle_ttl: Option<std::time::Duration>,
    /// Optional max lifetime override when creating a fresh session.
    pub max_lifetime: Option<std::time::Duration>,
    /// Turn input payload.
    pub input: Value,
    /// Idempotency key for the turn.
    pub idempotency_key: String,
    /// How the turn arrived.
    pub trigger: TriggerInfo,
    /// Spec-declared memory mounts applied when creating a fresh session.
    pub memory: Vec<daimyo_types::memory::MemoryMount>,
}

/// Outcome of [`TaskLauncher::start_session_turn`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionTurnOutcome {
    /// A turn task started (or replayed via idempotency) on the keyed session.
    Started(TaskRef),
    /// No turn was started because policy (`onMissing: drop` or `onClosed: drop`) dropped it.
    Dropped {
        /// Machine-readable drop reason (`"missing"` or `"closed"`).
        reason: String,
    },
}

/// A request to post a trigger event into a runtime swarm (SPEC-0005 Stage 2).
#[derive(Clone, Debug, PartialEq)]
pub struct SwarmTriggerRequest {
    /// Organization the swarm belongs to.
    pub org: OrgName,
    /// Project the swarm belongs to.
    pub project: ProjectName,
    /// Static or CEL-evaluated swarm id (mutually exclusive with `swarm_key`).
    pub swarm_id: Option<SwarmId>,
    /// Active swarm key (mutually exclusive with `swarm_id`).
    pub swarm_key: Option<String>,
    /// Target recipient aliases inside the swarm.
    pub to: Vec<String>,
    /// Message text body.
    pub body: String,
    /// Optional opaque JSON metadata.
    pub metadata: Option<Value>,
    /// Idempotency key for the swarm message.
    pub idempotency_key: String,
}

/// The task an agent step created, or the one its idempotency key already had.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskRef {
    /// The agent task id.
    pub id: TaskId,
}

/// A task as a workflow step reads it.
#[derive(Clone, Debug, PartialEq)]
pub struct TaskSnapshot {
    /// The task's state.
    pub state: TaskState,
    /// `Succeeded` carries the result and `NeedsReview` the blocked payload.
    /// Other states carry no value.
    pub value: Option<Value>,
    /// The failure message the task recorded (§14.1 `failureMessage`).
    pub failure_message: Option<String>,
}

/// Creates agent tasks for workflow steps and reports their state.
///
/// `start_task` is idempotent on `idempotency_key`: a repeated key returns the
/// existing task instead of starting another (D14, §11.3).
#[async_trait]
pub trait TaskLauncher: Send + Sync {
    /// Starts a task, or returns the task `idempotency_key` already created.
    async fn start_task(
        &self,
        principal: &Principal,
        req: CreateTaskRequest,
    ) -> Result<TaskRef, Problem>;

    /// Delivers a turn to a keyed session (SPEC-0005 Stage 2), creating/reusing/dropping
    /// according to `req.on_missing` and `req.on_closed`.
    async fn start_session_turn(
        &self,
        _principal: &Principal,
        _req: SessionTurnRequest,
    ) -> Result<SessionTurnOutcome, Problem> {
        Err(Problem::new(ProblemKind::Unavailable)
            .with_detail("keyed session turns are not configured on this launcher"))
    }

    /// Posts a trigger message into a runtime swarm (SPEC-0005 Stage 2).
    /// Returns `Ok(true)` if posted, `Ok(false)` if the target swarm was missing or closed.
    async fn post_swarm_trigger(
        &self,
        _principal: &Principal,
        _req: SwarmTriggerRequest,
    ) -> Result<bool, Problem> {
        Err(Problem::new(ProblemKind::Unavailable)
            .with_detail("swarm triggers are not configured on this launcher"))
    }

    /// The task's state, with its result once terminal.
    ///
    /// See [`TaskSnapshot`] for what each state carries. A failed task's
    /// message is the reason a workflow step or script run fails with.
    async fn task_state(&self, task: &TaskId) -> Result<TaskSnapshot, Problem>;

    /// Cancels a task through the task engine's cancel (§8.5), as
    /// `principal`. A task that is already terminal is not an error: the
    /// workflow only needs it stopped.
    async fn cancel_task(&self, principal: &Principal, task: &TaskId) -> Result<(), Problem>;
}

/// The idempotency key of one agent-step attempt (W4).
pub fn idempotency_key(workflow_run_id: &str, step_path: &str, attempt: i32) -> String {
    format!("{workflow_run_id}/{step_path}/{attempt}")
}
