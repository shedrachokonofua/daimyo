//! The task shapes the engine exposes to the API (§14.1).

use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_types::contract::Blocked;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::outcome::{Grade, ResolvedOutcome};
use daimyo_types::task::{FailureReason, TaskState, TriggerInfo};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::store_rows::TaskRow;

/// A request to create a task (§8.2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateTask {
    /// Organization the task belongs to.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent to run.
    pub agent: AgentName,
    /// Operation to execute.
    pub operation: OperationName,
    /// The task input, validated against the operation's input schema.
    pub input: Value,
    /// Endpoint to resolve the revision from; `stable` when absent.
    pub endpoint: Option<String>,
    /// Caller-supplied key making the request at-most-once (§8.2).
    pub idempotency_key: String,
    /// How the task was started.
    pub trigger: TriggerInfo,
    /// Requested deadline: over zero and at most the 8 h maximum, else
    /// `invalid-input` (§17); the operation's deadline may shorten it.
    pub deadline: Option<Duration>,
    /// Optional absolute upper bound (for example, an owning workflow run's
    /// deadline). Not hashed in `request_hash` so replays across wall-clock
    /// delays retain the exact idempotency identity while capping `deadline_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_cap: Option<DateTime<Utc>>,
    /// Request id for audit correlation, when the task came from a request.
    pub request_id: Option<String>,
    /// Objects copied into `/workspace/inputs` before the agent starts
    /// (§11c.2). Validated at admission; the supervisor presigns them at
    /// launch, so a restart copies the same objects.
    pub files: Vec<daimyo_types::files::FileInput>,
    /// The outcome to grade the result against (§6.4), already resolved.
    pub outcome: Option<ResolvedOutcome>,
    /// Start the call as a background session job (§11a.9): honoured only for
    /// an agent call by a session workload whose revision enabled background
    /// jobs, else admission refuses with `invalid-input`.
    pub background: bool,
    /// The parent's tool call this background call answers, as the sidecar
    /// names it (`mcp:<mcp-session>:<json-rpc id>`); `api` when absent.
    pub parent_tool_call_id: Option<String>,
    /// The memory stores the caller attaches to the task (SPEC-0004), added
    /// to the ones the agent's spec lists.
    #[serde(default)]
    pub memory: Vec<daimyo_types::memory::MemoryAttachment>,
    /// Optional bounded per-task model override (harness revisions only; must
    /// be in the pinned revision's `grants[].model.models`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Optional bounded per-task reasoning effort override (harness revisions
    /// whose kind supports `reasoningEffort` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// Optional expected revision id; admission fails with `409 revision_changed`
    /// if the resolved endpoint points at a different revision (§8.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<RevisionId>,
    /// Optional narrow-only subset of the pinned revision's grants (§8.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_scope: Option<Vec<daimyo_types::crd::GrantSpec>>,
    /// Optional accounting binding naming a `Budget` resource (§8.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
    /// Optional caller dispatch assignment UUID (§8.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment: Option<String>,
    /// Optional lease-group turn priority (1 goes first, 5 last).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i16>,
    /// Optional lease-group turn fairness key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fairness_key: Option<String>,
}

impl Default for CreateTask {
    fn default() -> Self {
        Self {
            org: OrgName::new("default").expect("valid org"),
            project: ProjectName::new("default").expect("valid project"),
            agent: AgentName::new("default").expect("valid agent"),
            operation: OperationName::new("default").expect("valid operation"),
            input: Value::Null,
            endpoint: None,
            idempotency_key: String::new(),
            trigger: TriggerInfo::new(daimyo_types::task::TriggerKind::Api, ""),
            deadline: None,
            deadline_cap: None,
            request_id: None,
            files: Vec::new(),
            outcome: None,
            background: false,
            parent_tool_call_id: None,
            memory: Vec::new(),
            model: None,
            reasoning_effort: None,
            expected_revision: None,
            grant_scope: None,
            accounting: None,
            assignment: None,
            priority: None,
            fairness_key: None,
        }
    }
}

/// One task as the API returns it (§14.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskView {
    /// Task id.
    pub id: TaskId,
    /// Authenticated workload's task that created this task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_id: Option<TaskId>,
    /// Owning organization.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent executing the task.
    pub agent: AgentName,
    /// Operation being executed.
    pub operation: OperationName,
    /// Revision the task pins.
    pub revision: RevisionId,
    /// Who or what started the task, as recorded at admission.
    pub trigger: TriggerInfo,
    /// Current state.
    pub state: TaskState,
    /// Why the task failed, when it did.
    pub failure_reason: Option<FailureReason>,
    /// What went wrong, in the words of the agent or the launcher, when the
    /// task failed with a message (§8.6).
    pub failure_message: Option<String>,
    /// The agent's result, once `succeeded`.
    pub result: Option<Value>,
    /// The agent's blocked report, once `needs_review`.
    pub blocked: Option<Blocked>,
    /// When the task was created.
    pub created_at: DateTime<Utc>,
    /// When the task row was last written.
    pub updated_at: DateTime<Utc>,
    /// When the task reached a terminal state.
    pub ended_at: Option<DateTime<Utc>>,
    /// When the task must be finished by.
    pub deadline: DateTime<Utc>,
    /// Every grade the outcome loop recorded, oldest attempt first (§6.4).
    ///
    /// Present only once the task is terminal: a running task has not been
    /// graded yet, and a grade mid-loop would describe an attempt the caller
    /// cannot see the end of.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grades: Vec<Grade>,
    /// The endpoint the task was admitted on (§6.3); absent for session turns
    /// (they pin their session's revision) and tasks admitted before the
    /// endpoint was recorded.
    pub endpoint: Option<String>,
    /// The bundle version the task's revision was compiled from; `0` without a
    /// bundle (§6.2).
    pub config_version: u32,
    /// The revision the task pins, by fingerprint: its content hash (§15.1).
    /// Absent only for a task that predates the column with no readable revision.
    pub fingerprint: Option<String>,
    /// The stored turn number (§11a.7); absent for a task that is not a
    /// session turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<u32>,
    /// The active turn this one follows (§11a.7); absent for a session's
    /// first turn and for a task that is not a session turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn: Option<u32>,
    /// Optional per-task model override admitted on this task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Optional per-task reasoning effort override admitted on this task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// Recorded spend of this task in USD from the spend ledger, when present.
    #[serde(default, rename = "costUsd", skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// Canonical SHA-256 hex digest of the effective grants admitted for this task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_grant_digest: Option<String>,
    /// Grant epoch bound to this task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_epoch: Option<i64>,
    /// Accounting binding associated with this task, when present (§8.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
    /// Dispatch assignment UUID associated with this task, when present (§8.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment: Option<String>,
    /// Execution mode (`"command"` for model-free command tasks; omitted for normal agent tasks, §8.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Resolved `SandboxClass` name for command tasks (§8.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_class: Option<String>,
    /// Resolved container image digest for command tasks (§8.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_image: Option<String>,
    /// Canonical §4.2 SHA-256 digest pinning the assignment and resolved file-set
    /// selection (§8.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment_digest: Option<String>,
}

impl TaskView {
    /// Builds the view of a stored task row.
    ///
    /// A row whose identifiers, trigger, or blocked payload do not parse is a store
    /// invariant broken, reported as `unavailable` rather than served.
    pub fn from_row(row: &TaskRow) -> Result<Self, String> {
        Ok(Self {
            id: parse("task id", &row.id)?,
            parent_task_id: None,
            org: parse("org", &row.org_id)?,
            project: parse("project", &row.project)?,
            agent: parse("agent", &row.agent)?,
            operation: parse("operation", &row.operation)?,
            revision: parse("revision", &row.revision)?,
            trigger: serde_json::from_value(row.trigger.clone())
                .map_err(|err| format!("trigger payload: {err}"))?,
            // Rows written before the store was redacted may still name a key.
            failure_message: row
                .failure_message
                .as_deref()
                .map(crate::redact::failure_message),
            state: row.state,
            failure_reason: row.failure_reason,
            result: row.result.clone(),
            blocked: row
                .blocked
                .clone()
                .map(|payload| {
                    serde_json::from_value(payload).map_err(|err| format!("blocked payload: {err}"))
                })
                .transpose()?,
            created_at: row.created_at,
            updated_at: row.updated_at,
            ended_at: row.ended_at,
            deadline: row.deadline,
            endpoint: row.endpoint.clone(),
            config_version: parse_config_version(row.config_version)?,
            fingerprint: row.fingerprint.clone(),
            grades: Vec::new(),
            turn: row
                .turn
                .map(|turn| u32::try_from(turn).map_err(|err| format!("turn {turn}: {err}")))
                .transpose()?,
            parent_turn: row
                .parent_turn
                .map(|turn| u32::try_from(turn).map_err(|err| format!("parent turn {turn}: {err}")))
                .transpose()?,
            model: row.model.clone(),
            reasoning_effort: row.reasoning_effort.clone(),
            cost_usd: None,
            effective_grant_digest: None,
            grant_epoch: None,
            accounting: None,
            assignment: None,
            mode: None,
            command_class: None,
            command_image: None,
            assignment_digest: None,
        })
    }
}

fn parse_config_version(value: i64) -> Result<u32, String> {
    u32::try_from(value).map_err(|err| format!("config version {value}: {err}"))
}

fn parse<T>(what: &str, value: &str) -> Result<T, String>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    value
        .parse()
        .map_err(|err| format!("{what} {value:?}: {err}"))
}

/// Filters for [`crate::Admission::list`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListTasks {
    /// Restrict to one organization.
    pub org: Option<OrgName>,
    /// Restrict to children of this task; authorization is unchanged.
    pub parent: Option<TaskId>,
    /// Restrict to one project.
    pub project: Option<ProjectName>,
    /// Restrict to one agent.
    pub agent: Option<AgentName>,
    /// Restrict to one state.
    pub state: Option<TaskState>,
    /// Restrict to tasks whose id appears in this set.
    pub ids: Option<Vec<TaskId>>,
    /// Maximum number of tasks to return.
    pub limit: u32,
    /// Keyset cursor returned by the previous page.
    pub cursor: Option<String>,
}

/// One page of a keyset listing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page<T> {
    /// The tasks of this page, newest first.
    pub items: Vec<T>,
    /// The cursor for the next page, when one exists.
    pub next_cursor: Option<String>,
}

/// Request payload for `POST /v1/{tasks|sessions}/{id}:revoke-grants` (§8.6).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RevokeGrants {
    /// Expected grant epoch; mismatch returns `409 Conflict`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<i64>,
    /// Expected effective grant digest; mismatch returns `409 Conflict`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_digest: Option<String>,
}

/// Durable grant revocation and drain state of a task or session (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantStateView {
    /// Workload kind (`task` or `session`).
    pub workload_kind: String,
    /// Workload id.
    pub workload_id: String,
    /// Current grant epoch.
    pub epoch: i64,
    /// Revoked grant epoch, once revocation has been recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_epoch: Option<i64>,
    /// Canonical SHA-256 hex digest of the effective grants.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_digest: Option<String>,
    /// Drain state (`active`, `revoking`, or `drained`).
    pub state: daimyo_store::grant_state::GrantDrainState,
    /// When revocation was persisted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<DateTime<Utc>>,
    /// When drain was confirmed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drained_at: Option<DateTime<Utc>>,
}

/// Read-only admission lookup response (§8.1, §8.3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdmissionLookupView {
    /// Admitted resource kind (`task`, `session`, `swarm`, or `swarm_message`).
    pub resource_kind: String,
    /// Admitted resource identifier.
    pub resource_id: String,
    /// Canonical SHA-256 hex digest of the admitted request body, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_digest: Option<String>,
    /// Current state of the admitted resource.
    pub state: String,
    /// Optional accounting binding associated with the admitted resource.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounting: Option<Value>,
    /// Pinned revision identifier (for tasks and sessions).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    /// Canonical SHA-256 hex digest of effective grants (for tasks and sessions).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_digest: Option<String>,
    /// Execution mode (`"command"` for command tasks).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Resolved `SandboxClass` name (for command tasks).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_class: Option<String>,
    /// Resolved container image digest (for command tasks).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_image: Option<String>,
    /// Effective deadline timestamp (for command tasks).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_deadline: Option<DateTime<Utc>>,
}
