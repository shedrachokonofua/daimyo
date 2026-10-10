//! The shapes [`crate::WorkflowAdmission`] and [`crate::Approvals`] return.

use chrono::{DateTime, Utc};
use daimyo_store::approvals::ApprovalRow;
use daimyo_store::workflow_runs::WorkflowRunRow;
use daimyo_store::workflow_steps::StepTaskRow;
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::task::TriggerInfo;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::into_problem;
use daimyo_types::problem::Problem;

/// A request to start a workflow run (§14.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartWorkflow {
    /// Organization the workflow belongs to.
    pub org: OrgName,
    /// Project the workflow belongs to.
    pub project: ProjectName,
    /// Workflow name.
    pub workflow: String,
    /// The run input, validated against the workflow's input schema.
    pub input: Value,
    /// Caller-supplied key making the request at-most-once.
    pub idempotency_key: Option<String>,
    /// How the run was started.
    pub trigger: TriggerInfo,
}

/// One workflow run as the API returns it (§14.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowRunView {
    /// Workflow run id.
    pub id: String,
    /// Owning organization.
    pub org: OrgName,
    /// Project the workflow belongs to.
    pub project: ProjectName,
    /// Workflow that was started.
    pub workflow: String,
    /// The `Workflow` generation the run pinned (§11).
    pub generation: i64,
    /// Current state (`pending`, `running`, `succeeded`, `failed`, `canceled`, `timed_out`).
    pub state: String,
    /// Why the run failed, when it did.
    pub failure: Option<String>,
    /// The workflow output, once succeeded.
    pub output: Option<Value>,
    /// The validated input.
    pub input: Value,
    /// When the run was created.
    pub created_at: DateTime<Utc>,
    /// When the run row was last written.
    pub updated_at: DateTime<Utc>,
    /// When the run reached a terminal state.
    pub ended_at: Option<DateTime<Utc>>,
    /// The tasks the run's `agent` steps started, in step-path order.
    pub step_tasks: Vec<StepTaskView>,
}

/// One task a workflow run's `agent` step started (§11.1), with the revision
/// it ran: what the step ran even after its endpoint moved.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepTaskView {
    /// Dotted path locating the step, e.g. `evaluate.map[0].taskA`.
    pub step_path: String,
    /// The step id within its siblings.
    pub step_id: String,
    /// The step attempt that started the task.
    pub attempt: i32,
    /// The task the attempt started.
    pub task_id: String,
    /// The task's agent.
    pub agent: String,
    /// The endpoint the task was admitted on, when recorded.
    pub endpoint: Option<String>,
    /// The revision the task pinned.
    pub revision: String,
    /// The revision's content hash, the task's fingerprint (§15.1).
    pub fingerprint: Option<String>,
}

impl WorkflowRunView {
    /// Builds the view of a stored workflow run row and its step tasks.
    pub fn from_row(row: &WorkflowRunRow, step_tasks: Vec<StepTaskRow>) -> Result<Self, Problem> {
        Ok(Self {
            id: row.id.clone(),
            org: row.org_id.parse().map_err(into_problem)?,
            project: row.project.parse().map_err(into_problem)?,
            workflow: row.workflow.clone(),
            generation: row.generation,
            state: row.state.as_str().to_owned(),
            failure: row.failure.clone(),
            output: row.output.clone(),
            input: row.input.clone(),
            created_at: row.created_at,
            updated_at: row.updated_at,
            ended_at: row.ended_at,
            step_tasks: step_tasks
                .into_iter()
                .map(|task| StepTaskView {
                    step_path: task.step_path,
                    step_id: task.step_id,
                    attempt: task.attempt,
                    task_id: task.task_id,
                    agent: task.agent,
                    endpoint: task.endpoint,
                    revision: task.revision,
                    fingerprint: task.content_hash,
                })
                .collect(),
        })
    }
}

/// Filters for [`crate::Approvals::list`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ApprovalQuery {
    /// Restrict to one organization; defaults to the principal's org.
    pub org: Option<OrgName>,
    /// Restrict to approvals assigned to this user `sub` or group id.
    ///
    /// `me` is resolved to the principal's `sub` by the caller.
    pub assignee: Option<String>,
    /// Maximum number of approvals to return.
    pub limit: u32,
    /// Keyset cursor returned by the previous page.
    pub cursor: Option<String>,
}

/// A decision submitted to [`crate::Approvals::resolve`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Resolution {
    /// One of the approval's allowed decisions.
    pub decision: String,
    /// Form values, validated against the approval's JSON Schema.
    pub values: Value,
}

/// One approval as the API returns it (§11.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalView {
    /// Approval id.
    pub id: String,
    /// Owning organization.
    pub org: OrgName,
    /// Project the workflow belongs to.
    pub project: ProjectName,
    /// The workflow run waiting on this approval.
    pub workflow_run_id: String,
    /// Dotted path of the `approval` step.
    pub step_path: String,
    /// The evaluated title.
    pub title: String,
    /// The evaluated description, if any.
    pub description: Option<String>,
    /// Users and groups that may resolve the approval.
    pub assignees: Vec<String>,
    /// JSON Schema form the resolution values validate against.
    pub form: Value,
    /// Allowed decision strings.
    pub decisions: Vec<String>,
    /// Current state (`open`, `resolved`, `expired`, `canceled`).
    pub state: String,
    /// The decision, once resolved.
    pub decision: Option<String>,
    /// The resolution values, once resolved.
    pub values: Option<Value>,
    /// `sub` of the principal that resolved the approval.
    pub resolved_by: Option<String>,
    /// When the approval expires.
    pub expires_at: Option<DateTime<Utc>>,
    /// When the approval was created.
    pub created_at: DateTime<Utc>,
}

impl ApprovalView {
    /// Builds the view of a stored approval row.
    pub fn from_row(row: &ApprovalRow) -> Result<Self, Problem> {
        Ok(Self {
            id: row.id.clone(),
            org: row.org_id.parse().map_err(into_problem)?,
            project: row.project.parse().map_err(into_problem)?,
            workflow_run_id: row.workflow_run_id.clone(),
            step_path: row.step_path.clone(),
            title: row.title.clone(),
            description: row.description.clone(),
            assignees: row.assignees.clone(),
            form: row.form.clone(),
            decisions: row.decisions.clone(),
            state: row.state.as_str().to_owned(),
            decision: row.decision.clone(),
            values: row.values.clone(),
            resolved_by: row.resolved_by.clone(),
            expires_at: row.expires_at,
            created_at: row.created_at,
        })
    }
}

/// One page of a keyset listing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page<T> {
    /// The rows of this page, newest first.
    pub items: Vec<T>,
    /// The cursor for the next page, when one exists.
    pub next_cursor: Option<String>,
}
