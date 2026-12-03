//! How a workflow step starts an agent task (W4).
//!
//! The server implements [`TaskLauncher`] over `daimyo_engine::Admission`.
//! Tests use an in-memory fake that completes tasks with scripted outputs.
//! Agent steps are at-most-once: the idempotency key is
//! `workflow_run_id/step_path/attempt`, so a crash between start and commit
//! resumes onto the same task.

use async_trait::async_trait;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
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
