//! How a workflow step starts an agent run (W4).
//!
//! The server implements [`RunLauncher`] over `daimyo_engine::Admission`.
//! Tests use an in-memory fake that completes runs with scripted outputs.
//! Agent steps are at-most-once: the idempotency key is
//! `workflow_run_id/step_path/attempt`, so a crash between start and commit
//! resumes onto the same run.

use async_trait::async_trait;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RunId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
use daimyo_types::run::{RunState, TriggerInfo};
use serde_json::Value;

/// A request to create the run an `agent` step waits on.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateRunRequest {
    /// Organization the run belongs to.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent to run.
    pub agent: AgentName,
    /// Operation to execute.
    pub operation: OperationName,
    /// The run input, already evaluated from the step's CEL expression.
    pub input: Value,
    /// Endpoint to resolve the revision from; `None` means `stable`.
    pub endpoint: Option<String>,
    /// `workflow_run_id/step_path/attempt` (§8.2, W4).
    pub idempotency_key: String,
    /// `{kind: workflow, by: <workflow run principal>}`.
    pub trigger: TriggerInfo,
}

/// The run an agent step created, or the one its idempotency key already had.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunRef {
    /// The agent run id.
    pub id: RunId,
}

/// Creates agent runs for workflow steps and reports their state.
///
/// `start_run` is idempotent on `idempotency_key`: a repeated key returns the
/// existing run instead of starting another (D14, §11.3).
#[async_trait]
pub trait RunLauncher: Send + Sync {
    /// Starts a run, or returns the run `idempotency_key` already created.
    async fn start_run(
        &self,
        principal: &Principal,
        req: CreateRunRequest,
    ) -> Result<RunRef, Problem>;

    /// The run's state and, once terminal, its result.
    ///
    /// `Succeeded` carries the result. `NeedsReview` carries the blocked
    /// payload. Failure states carry no value; the workflow step fails.
    async fn run_state(&self, run: &RunId) -> Result<(RunState, Option<Value>), Problem>;
}

/// The idempotency key of one agent-step attempt (W4).
pub fn idempotency_key(workflow_run_id: &str, step_path: &str, attempt: i32) -> String {
    format!("{workflow_run_id}/{step_path}/{attempt}")
}
