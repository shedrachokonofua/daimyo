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
    /// Linked successor at a continuation checkpoint.
    pub successor_run_id: Option<String>,
    /// Open work owned or tracked by this chain.
    pub open_handles: Value,
    /// Handoff revision and fallback decision.
    pub continuation_history: Option<Value>,
    /// Signal inbox and settlement history.
    #[serde(default)]
    pub signals: Vec<Value>,
    /// Recorded machine visits and wait snapshots.
    #[serde(default)]
    pub steps: Vec<Value>,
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

/// The stored output and error of one workflow step attempt.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepOutputView {
    /// Complete stored step output, or `None` when absent.
    pub output: Option<Value>,
    /// Complete stored step error message, or `None` when absent.
    pub error: Option<String>,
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
            successor_run_id: row.successor_run_id.clone(),
            open_handles: row.open_handles.clone(),
            continuation_history: row.continuation_history.clone(),
            signals: vec![],
            steps: vec![],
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

/// One approval as the API returns it (§11.4, §9.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalView {
    /// Approval id.
    pub id: String,
    /// Swarm ID when listed through swarm read authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm: Option<String>,
    /// Owning organization.
    pub org: OrgName,
    /// Project the workflow belongs to.
    pub project: ProjectName,
    /// What the approval parks: `workflow` (a step), `tool` (a tool call
    /// parked by a tool permission policy, §9.4) or `machine` (a session or
    /// swarm machine's `requestApproval`, INV-APPROVAL-1).
    pub kind: String,
    /// The workflow run waiting on this approval; absent for tool approvals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_run_id: Option<String>,
    /// Dotted path of the `approval` step; absent for tool approvals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_path: Option<String>,
    /// The task whose tool call is parked; tool approvals only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    /// The session the parked call belongs to, for session turns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    /// The mcp grant whose tool is parked; absent for a harness built-in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server: Option<String>,
    /// The tool name the parked call names; tool approvals only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    /// The parked call's arguments, secrets redacted (§9.4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<Value>,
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
    /// The note a tool approval's `deny` carried (§9.4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// `sub` of the principal that resolved the approval.
    pub resolved_by: Option<String>,
    /// When the approval expires.
    pub expires_at: Option<DateTime<Utc>>,
    /// When the approval was created.
    pub created_at: DateTime<Utc>,
    /// The machine that owns a `machine` approval. Only the swarm listing
    /// sets it, for a caller who may read that machine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_host: Option<MachineHostView>,
}

/// The durable owner of a machine approval.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineHostView {
    /// `session` or `swarm`.
    pub kind: String,
    /// The hosting session or swarm.
    pub id: String,
    /// The durable machine instance.
    pub instance_id: String,
    /// The approval's opaque correlation key.
    pub key: String,
}

impl std::fmt::Debug for MachineHostView {
    /// Leaves out the correlation key, so that it cannot reach a log.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MachineHostView")
            .field("kind", &self.kind)
            .field("id", &self.id)
            .field("instance_id", &self.instance_id)
            .finish_non_exhaustive()
    }
}

impl ApprovalView {
    /// Builds the view of a stored approval row.
    pub fn from_row(row: &ApprovalRow) -> Result<Self, Problem> {
        let optional = |value: &str| (!value.is_empty()).then(|| value.to_owned());
        Ok(Self {
            swarm: None,
            id: row.id.clone(),
            org: row.org_id.parse().map_err(into_problem)?,
            project: row.project.parse().map_err(into_problem)?,
            kind: row.kind.as_str().to_owned(),
            workflow_run_id: optional(&row.workflow_run_id),
            step_path: optional(&row.step_path),
            task: row.task_id.clone(),
            session: row.session_id.clone(),
            server: row.server.clone(),
            tool: row.tool.clone(),
            arguments: row.arguments.clone(),
            title: row.title.clone(),
            description: row.description.clone(),
            assignees: row.assignees.clone(),
            form: row.form.clone(),
            decisions: row.decisions.clone(),
            state: row.state.as_str().to_owned(),
            decision: row.decision.clone(),
            values: row.values.clone(),
            note: row.note.clone(),
            resolved_by: row.resolved_by.clone(),
            expires_at: row.expires_at,
            created_at: row.created_at,
            machine_host: None,
        })
    }
}

/// One parked tool approval as the sidecar polls it (§9.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolApprovalView {
    /// Approval id.
    pub id: String,
    /// Current state (`open`, `resolved`, `expired`, `canceled`).
    pub state: String,
    /// The decision, once resolved (`allow_once`, `allow_session`, `deny`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<String>,
    /// The note a `deny` carries, returned to the agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// When the approval denies itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
}

impl ToolApprovalView {
    /// Builds the poll view of a stored approval row.
    pub fn from_row(row: &ApprovalRow) -> Self {
        Self {
            id: row.id.clone(),
            state: row.state.as_str().to_owned(),
            decision: row.decision.clone(),
            note: row.note.clone(),
            expires_at: row.expires_at,
        }
    }
}

/// Filter for [`crate::WorkflowAdmission::list`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkflowRunQuery {
    /// Organization to list runs in; defaults to the caller's org.
    pub org: Option<OrgName>,
    /// Restrict to runs in this project.
    pub project: Option<ProjectName>,
    /// Restrict to runs of this workflow.
    pub workflow: Option<String>,
    /// Restrict to runs in this state.
    pub state: Option<daimyo_store::workflow_runs::WorkflowRunState>,
    /// Maximum number of rows (clamped to 1..=200).
    pub limit: u32,
    /// Keyset cursor from a previous page.
    pub cursor: Option<String>,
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
