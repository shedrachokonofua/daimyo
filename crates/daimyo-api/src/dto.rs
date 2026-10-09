//! The wire shapes of the HTTP API (§14.1).

use chrono::{DateTime, Utc};
use daimyo_types::contract::Blocked;
use daimyo_types::crd::Condition;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, RunId};
use daimyo_types::run::{FailureReason, RunState};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A run as the API returns it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RunView {
    /// Run id: a 26-character ULID.
    #[schema(value_type = String)]
    pub id: RunId,
    /// Owning organization.
    #[schema(value_type = String)]
    pub org: OrgName,
    /// Project the agent belongs to.
    #[schema(value_type = String)]
    pub project: ProjectName,
    /// Agent the run executes.
    #[schema(value_type = String)]
    pub agent: AgentName,
    /// Operation the run invokes.
    #[schema(value_type = String)]
    pub operation: OperationName,
    /// Revision the run pins.
    #[schema(value_type = String)]
    pub revision: RevisionId,
    /// Current state.
    #[schema(value_type = String)]
    pub state: RunState,
    /// Why the run failed, once it has.
    #[schema(value_type = Option<String>)]
    pub failure_reason: Option<FailureReason>,
    /// The agent's result, once succeeded.
    #[schema(value_type = Option<Object>)]
    pub result: Option<Value>,
    /// The agent's blocked report, once `needs_review`.
    #[schema(value_type = Option<Object>)]
    pub blocked: Option<Blocked>,
    /// When the run was created.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// When the run row was last written.
    #[schema(value_type = String, format = DateTime)]
    pub updated_at: DateTime<Utc>,
    /// When the run reached a terminal state.
    #[schema(value_type = Option<String>, format = DateTime)]
    pub ended_at: Option<DateTime<Utc>>,
    /// When the run must be finished by.
    #[schema(value_type = String, format = DateTime)]
    pub deadline: DateTime<Utc>,
}

/// An arbitrary JSON document, for endpoints whose body is not a fixed shape.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct JsonDoc {
    /// The document's members.
    #[schema(value_type = Object)]
    pub value: Value,
}

/// The RFC 9457 problem document the API returns on failure (§16).
///
/// The engine's [`daimyo_types::problem::Problem`] cannot carry the utoipa
/// derive without an orphan-rule violation, so the document is described here
/// and [`crate::problem_response`] renders the real one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ProblemDoc {
    /// The problem type URI.
    #[serde(rename = "type")]
    pub kind: String,
    /// Short human-readable summary.
    pub title: String,
    /// The HTTP status code.
    pub status: u16,
    /// Human-readable explanation of this occurrence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// One page of a list response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct Page<T> {
    /// The rows of this page.
    pub items: Vec<T>,
    /// Cursor for the following page, when one exists.
    pub next_cursor: Option<String>,
}

impl<T> Page<T> {
    /// A page with no following page.
    pub fn last(items: Vec<T>) -> Self {
        Self {
            items,
            next_cursor: None,
        }
    }
}

/// One revision of an agent, as the agents routes return it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RevisionView {
    /// Revision id, `r-<n>`.
    #[schema(value_type = String)]
    pub id: RevisionId,
    /// SHA-256 of the revision's canonical content.
    pub content_hash: String,
    /// Whether the revision is ready to run.
    pub ready: bool,
    /// The conditions the compiler recorded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schema(value_type = Option<Vec<Object>>)]
    pub conditions: Vec<Condition>,
    /// When the revision was created.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
}

/// One endpoint of an agent, as the agents routes return it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct EndpointView {
    /// Endpoint name, e.g. `stable`.
    pub name: String,
    /// Revision new runs are routed to.
    #[schema(value_type = String)]
    pub revision: RevisionId,
    /// Canary revision, when the endpoint splits traffic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub canary_revision: Option<RevisionId>,
    /// Share of new runs routed to the canary, 0–100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canary_weight: Option<i32>,
}

/// An agent with its revisions and endpoints.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentView {
    /// The agent's name.
    #[schema(value_type = String)]
    pub name: AgentName,
    /// The project the agent belongs to.
    #[schema(value_type = String)]
    pub project: ProjectName,
    /// What the agent does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Revisions, newest first.
    pub revisions: Vec<RevisionView>,
    /// Named endpoints, ordered by name.
    pub endpoints: Vec<EndpointView>,
}

/// The body of `POST …/runs`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateRunRequest {
    /// The operation input.
    #[schema(value_type = Object)]
    pub input: Value,
    /// Endpoint to resolve; absent means `stable`.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Requested deadline as a Kubernetes-style duration, e.g. `45m`.
    #[serde(default)]
    pub deadline: Option<String>,
}

/// Query parameters of `GET /v1/runs`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::IntoParams, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListRunsQuery {
    /// Restrict to one organization.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    #[schema(value_type = Option<String>)]
    pub org: Option<OrgName>,
    /// Restrict to one project.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    #[schema(value_type = Option<String>)]
    pub project: Option<ProjectName>,
    /// Restrict to one agent.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    #[schema(value_type = Option<String>)]
    pub agent: Option<AgentName>,
    /// Restrict to one state.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    #[schema(value_type = Option<String>)]
    pub state: Option<RunState>,
    /// Maximum number of rows.
    #[serde(default)]
    pub limit: Option<u32>,
    /// Keyset cursor from a previous page.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// One workflow run as the API returns it (§14.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowRunDoc {
    /// Workflow run id.
    pub id: String,
    /// Owning organization.
    pub org: String,
    /// Project the workflow belongs to.
    pub project: String,
    /// Workflow that was started.
    pub workflow: String,
    /// The `Workflow` generation the run pinned.
    pub generation: i64,
    /// Current state (`pending`, `running`, `succeeded`, `failed`, `canceled`, `timed_out`).
    pub state: String,
    /// Why the run failed, when it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub failure: Option<String>,
    /// The workflow output, once succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub output: Option<Value>,
    /// The validated input.
    #[schema(value_type = Object)]
    pub input: Value,
    /// When the run was created.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// When the run row was last written.
    #[schema(value_type = String, format = DateTime)]
    pub updated_at: DateTime<Utc>,
    /// When the run reached a terminal state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub ended_at: Option<DateTime<Utc>>,
}

/// The body of `POST …/workflows/{workflow}/runs`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StartWorkflowRunRequest {
    /// The workflow input, validated against the workflow's input schema.
    #[serde(default = "empty_object")]
    #[schema(value_type = Object)]
    pub input: Value,
}

/// An empty JSON object, the default workflow input.
fn empty_object() -> Value {
    Value::Object(Default::default())
}

/// One human task as the API returns it (§11.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct HumanTaskDoc {
    /// Task id.
    pub id: String,
    /// Owning organization.
    pub org: String,
    /// Project the workflow belongs to.
    pub project: String,
    /// The workflow run waiting on this task.
    pub workflow_run_id: String,
    /// Dotted path of the `humanTask` step.
    pub step_path: String,
    /// The evaluated title.
    pub title: String,
    /// The evaluated description, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Users and groups that may resolve the task.
    pub assignees: Vec<String>,
    /// Allowed decision strings.
    pub decisions: Vec<String>,
    /// Current state (`open`, `resolved`, `expired`, `canceled`).
    pub state: String,
    /// The decision, once resolved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<String>,
    /// The resolution values, once resolved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub values: Option<Value>,
    /// `sub` of the principal that resolved the task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_by: Option<String>,
    /// When the task expires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub expires_at: Option<DateTime<Utc>>,
    /// When the task was created.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
}

/// Query parameters of `GET /v1/human-tasks`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::IntoParams, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListHumanTasksQuery {
    /// The organization to list tasks in (required for bearer auth).
    #[serde(default)]
    #[param(value_type = Option<String>)]
    #[schema(value_type = Option<String>)]
    pub org: Option<OrgName>,
    /// Restrict to tasks assigned to this `sub` or group; `me` is the caller.
    #[serde(default)]
    pub assignee: Option<String>,
    /// Only `open` is listed (§11.4).
    #[serde(default)]
    pub state: Option<String>,
    /// Maximum number of rows.
    #[serde(default)]
    pub limit: Option<u32>,
    /// Keyset cursor from a previous page.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// The body of `POST /v1/human-tasks/{id}:resolve`.
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ResolveTaskRequest {
    /// One of the task's allowed decisions.
    pub decision: String,
    /// Form values, validated against the task's JSON Schema.
    #[serde(default = "empty_object")]
    #[schema(value_type = Object)]
    pub values: Value,
}

/// The receipt of an accepted webhook (`POST …/webhooks/{name}`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WebhookAccepted {
    /// Whether the body verified and was published.
    pub accepted: bool,
    /// The CloudEvent id published to `daimyo.<org>.ext.<name>`.
    pub event_id: String,
}

/// What a dataset `PUT` returns: the stored dataset and its size.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatasetDoc {
    /// Dataset name in the org bucket.
    pub name: String,
    /// Bytes stored.
    pub size: u64,
}
