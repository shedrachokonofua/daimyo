//! The wire shapes of the HTTP API (§14.1).

use chrono::{DateTime, Utc};
use daimyo_types::contract::Blocked;
use daimyo_types::crd::Condition;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::outcome::Grade;
use daimyo_types::task::{FailureReason, TaskState, TriggerInfo};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// OpenAPI description of the canonical task trigger.
#[derive(Serialize, Deserialize, utoipa::ToSchema)]
pub struct TriggerInfoDoc {
    /// The channel the task came in on.
    pub kind: TriggerKindDoc,
    /// Principal subject; schedules use `schedule:<org>/agent/<agent>/<name>`.
    pub by: String,
}

/// The canonical trigger kind's wire values.
#[derive(Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TriggerKindDoc {
    /// A REST or CLI call.
    Api,
    /// An A2A message.
    #[serde(rename = "a2a")]
    A2a,
    /// An MCP tool call.
    Mcp,
    /// A trigger matched an event.
    Trigger,
    /// A workflow step.
    Workflow,
    /// An automatic or manual schedule fire.
    Schedule,
    /// Pending background-job completions coalesced by the engine.
    Job,
}

/// One background job as the session routes return it (§11a.9).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundJobDoc {
    /// Stable job id.
    pub id: String,
    /// Session the job belongs to.
    #[schema(value_type = String)]
    pub session: daimyo_types::ids::SessionId,
    /// Runtime generation that owns the native process.
    pub generation: String,
    /// Identifier the runtime uses inside `generation`.
    pub native_id: String,
    /// Monotone snapshot revision.
    pub revision: u64,
    /// `agent` or `command`.
    pub kind: String,
    /// `service` when readiness is distinct from exit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Task that launched the job.
    pub origin_task: String,
    /// Turn number of `originTask`.
    pub origin_turn: u32,
    /// Tool call that launched the job.
    pub parent_tool_call_id: String,
    /// Parent job when another job launched this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_job_id: Option<String>,
    /// Short display name.
    pub label: String,
    /// Current lifecycle state.
    pub state: String,
    /// When the job was first registered.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// When native execution started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub started_at: Option<DateTime<Utc>>,
    /// When the job reached a terminal state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub ended_at: Option<DateTime<Utc>>,
    /// Command text after redaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    /// Working directory after redaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Process exit status, once known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// Bounded terminal or progress summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// Bounded terminal result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub result: Option<Value>,
    /// Latest retained output cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_cursor: Option<u64>,
    /// Latest bounded output window retained independently of the runtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_snapshot: Option<JobOutputSnapshotDoc>,
    /// Why a completion could not be delivered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_error: Option<String>,
}

/// The `GET /v1/sessions/{id}/jobs` response body (§11a.9).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct JobListDoc {
    /// Every job of the session, oldest first.
    pub jobs: Vec<BackgroundJobDoc>,
}

/// A runtime lifecycle report (§11a.9).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct JobReportDoc {
    /// Runtime generation the report claims to come from.
    pub generation: String,
    /// Stable native event id.
    pub event_id: String,
    /// The snapshot the runtime observed.
    pub job: BackgroundJobDoc,
    /// Admitted task that consumed this completion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumed_by: Option<String>,
}

/// A retained UTF-8 output window (§11a.9).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct JobOutputSnapshotDoc {
    /// Absolute byte cursor at the beginning of `text`.
    pub base_cursor: u64,
    /// Retained output, at most 65,536 UTF-8 bytes.
    pub text: String,
    /// Whether native execution has closed the stream.
    pub eof: bool,
}

/// A range no longer present in retained output (§11a.9).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct JobOutputGapDoc {
    /// First missing byte cursor.
    pub from: u64,
    /// First retained byte cursor after the gap.
    pub to: u64,
}

/// A bounded output read (§11a.9).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct JobOutputDoc {
    /// Retained bytes from `cursor`.
    pub text: String,
    /// Cursor the caller asked to read from.
    pub cursor: u64,
    /// Cursor after `text`.
    pub next_cursor: u64,
    /// Whether the retained stream has ended.
    pub eof: bool,
    /// Bytes discarded before this retained window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gap: Option<JobOutputGapDoc>,
}

/// Whether the pinned revision can run background jobs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundJobCapabilityDoc {
    /// Whether the runtime implements the job contract.
    pub supported: bool,
    /// Kinds the runtime implements.
    pub kinds: Vec<String>,
}

/// Whether the session's runtime can accept an in-turn steer message (§14.1).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SteerCapabilityDoc {
    /// True when the pinned runtime delivers steers into a running turn.
    pub supported: bool,
}

/// Live jobs by kind.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct JobCountsDoc {
    /// Live subagent jobs.
    pub subagent: u32,
    /// Live command jobs, including services.
    pub command: u32,
    /// Live background agent calls.
    pub agent_call: u32,
}

/// A task as the API returns it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskView {
    /// Task id: a 26-character ULID.
    #[schema(value_type = String)]
    pub id: TaskId,
    /// Task that delegated this child, inferred from authenticated identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub parent_task_id: Option<TaskId>,
    /// Owning organization.
    #[schema(value_type = String)]
    pub org: OrgName,
    /// Project the agent belongs to.
    #[schema(value_type = String)]
    pub project: ProjectName,
    /// Agent the task executes.
    #[schema(value_type = String)]
    pub agent: AgentName,
    /// Operation the task invokes.
    #[schema(value_type = String)]
    pub operation: OperationName,
    /// Revision the task pins.
    #[schema(value_type = String)]
    pub revision: RevisionId,
    /// Who or what started the task, as recorded at admission.
    #[schema(value_type = TriggerInfoDoc)]
    pub trigger: TriggerInfo,
    /// Current state.
    #[schema(value_type = String)]
    pub state: TaskState,
    /// Why the task failed, once it has.
    #[schema(value_type = Option<String>)]
    pub failure_reason: Option<FailureReason>,
    /// What went wrong, in the words of the agent or the launcher, when the
    /// task failed with a message.
    pub failure_message: Option<String>,
    /// The agent's result, once succeeded.
    #[schema(value_type = Option<Object>)]
    pub result: Option<Value>,
    /// The agent's blocked report, once `needs_review`.
    #[schema(value_type = Option<Object>)]
    pub blocked: Option<Blocked>,
    /// When the task was created.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// When the task row was last written.
    #[schema(value_type = String, format = DateTime)]
    pub updated_at: DateTime<Utc>,
    /// When the task reached a terminal state.
    #[schema(value_type = Option<String>, format = DateTime)]
    pub ended_at: Option<DateTime<Utc>>,
    /// When the task must be finished by.
    #[schema(value_type = String, format = DateTime)]
    pub deadline: DateTime<Utc>,
    /// Every grade of the task's outcome, oldest attempt first (§6.4).
    ///
    /// Absent until the task ends: a running task has not been graded yet.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schema(value_type = Vec<Object>)]
    pub grades: Vec<Grade>,
    /// The endpoint the task was admitted on (§6.3); `null` for a session turn
    /// (it pins its session's revision) and a task admitted before the endpoint
    /// was recorded.
    #[schema(value_type = Option<String>)]
    pub endpoint: Option<String>,
    /// The bundle version the task's revision was compiled from; `0` without a
    /// bundle (§6.2). The `configVersion` the agent receives.
    #[serde(default)]
    pub config_version: u32,
    /// The revision the task pins, by fingerprint: its content hash (§15.1).
    #[schema(value_type = Option<String>)]
    pub fingerprint: Option<String>,
    /// The stored turn number (§11a.7); absent for a task that is not a session turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<u32>,
    /// The active turn this one follows (§11a.7).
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
    #[schema(value_type = Option<Object>)]
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
    /// Dispatch assignment UUID associated with this task, when present (§8.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment: Option<String>,
    /// Execution mode (`"command"` for model-free command tasks; omitted for agent tasks, §8.6).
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

/// The tag every opaque cursor carries before its keyset position.
const CURSOR_TAG: &str = "k1:";

/// Wraps a keyset position as the opaque cursor clients see (§14.1).
pub fn encode_cursor(position: Option<String>) -> Option<String> {
    use base64::Engine;
    position.map(|position| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!("{CURSOR_TAG}{position}"))
    })
}

/// Unwraps a cursor [`encode_cursor`] produced back to its keyset position.
///
/// Anything else is `invalid-input` rather than silently the first page.
pub fn decode_cursor(
    cursor: Option<String>,
) -> Result<Option<String>, daimyo_types::problem::Problem> {
    use base64::Engine;
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor.as_bytes())
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .and_then(|text| text.strip_prefix(CURSOR_TAG).map(str::to_owned))
        .filter(|position| !position.is_empty())
        .map(Some)
        .ok_or_else(|| {
            daimyo_types::problem::Problem::new(daimyo_types::problem::ProblemKind::InvalidInput)
                .with_detail(format!(
                    "cursor {cursor:?} is not one a previous page returned"
                ))
        })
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
    /// Whether the revision is ready to run; never for a retired revision.
    pub ready: bool,
    /// The conditions the compiler recorded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schema(value_type = Option<Vec<Object>>)]
    pub conditions: Vec<Condition>,
    /// When the revision was created.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// When the revision was retired because its agent was deleted (§6.5).
    /// A retired revision is kept for history and never runs again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub retired_at: Option<DateTime<Utc>>,
}

/// One endpoint of an agent, as the agents routes return it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct EndpointView {
    /// Endpoint name, e.g. `stable`.
    pub name: String,
    /// Revision new tasks are routed to.
    #[schema(value_type = String)]
    pub revision: RevisionId,
    /// Canary revision, when the endpoint splits traffic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub canary_revision: Option<RevisionId>,
    /// Share of new tasks routed to the canary, 0–100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canary_weight: Option<i32>,
}

/// One operation an agent serves, as the agents routes return it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct OperationView {
    /// Operation name, e.g. `ask`.
    #[schema(value_type = String)]
    pub name: OperationName,
    /// The JSON Schema the operation's input must match.
    pub input_schema: Value,
    /// The JSON Schema the operation's output matches.
    pub output_schema: Value,
}

/// Session opt-in and configured bounds from the Agent spec.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentSessionsView {
    /// Whether this agent accepts sessions.
    pub enabled: bool,
    /// Configured idle TTL; absent uses the platform default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub idle_ttl: Option<daimyo_types::crd::Duration>,
    /// Configured maximum lifetime; absent uses the platform default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub max_lifetime: Option<daimyo_types::crd::Duration>,
}

impl From<daimyo_types::crd::SessionsSpec> for AgentSessionsView {
    fn from(spec: daimyo_types::crd::SessionsSpec) -> Self {
        Self {
            enabled: spec.enabled,
            idle_ttl: spec.idle_ttl,
            max_lifetime: spec.max_lifetime,
        }
    }
}

/// A grant's identity and kind, without its credentials or configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct AgentGrantView {
    /// The declared grant name.
    pub name: String,
    /// The grant's capability kind, without its configuration.
    pub kind: String,
}

/// Allowlisted fields shared by mirrored and API-managed agent views.
#[derive(Default, Deserialize)]
pub(crate) struct AgentSpecSummary {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub sessions: Option<AgentSessionsView>,
    #[serde(default)]
    pub trust: daimyo_types::crd::AgentTrust,
    #[serde(default)]
    pub calls: Vec<String>,
    #[serde(default)]
    harness: Option<AgentHarnessSummary>,
    #[serde(default, deserialize_with = "deserialize_grant_summaries")]
    pub grants: Vec<AgentGrantView>,
}

#[derive(Deserialize)]
struct AgentHarnessSummary {
    model: Option<String>,
    #[serde(default)]
    models: daimyo_types::crd::HarnessModelSlots,
}

impl AgentSpecSummary {
    pub fn take_model(&mut self) -> Option<String> {
        self.harness.take().and_then(|harness| {
            harness
                .models
                .primary
                .map(|r| r.model().to_owned())
                .or(harness.model)
        })
    }
}

fn deserialize_grant_summaries<'de, D>(deserializer: D) -> Result<Vec<AgentGrantView>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    struct Grant {
        name: String,
        #[serde(default)]
        model: Option<serde::de::IgnoredAny>,
        #[serde(default)]
        git: Option<serde::de::IgnoredAny>,
        #[serde(default)]
        http: Option<serde::de::IgnoredAny>,
        #[serde(default)]
        mcp: Option<serde::de::IgnoredAny>,
        #[serde(default)]
        s3: Option<serde::de::IgnoredAny>,
        #[serde(default)]
        tunnel: Option<serde::de::IgnoredAny>,
        #[serde(default)]
        kubernetes: Option<serde::de::IgnoredAny>,
    }
    let grants = Vec::<Grant>::deserialize(deserializer)?;
    Ok(grants
        .into_iter()
        .flat_map(|grant| {
            [
                ("model", grant.model),
                ("git", grant.git),
                ("http", grant.http),
                ("mcp", grant.mcp),
                ("s3", grant.s3),
                ("tunnel", grant.tunnel),
                ("kubernetes", grant.kubernetes),
            ]
            .into_iter()
            .filter(|(_, value)| value.is_some())
            .map(move |(kind, _)| AgentGrantView {
                name: grant.name.clone(),
                kind: kind.to_owned(),
            })
        })
        .collect())
}

fn agent_trust_schema() -> utoipa::openapi::schema::Object {
    utoipa::openapi::schema::ObjectBuilder::new()
        .schema_type(utoipa::openapi::schema::Type::String)
        .enum_values(Some(["private", "external"]))
        .build()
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
    /// Labels from the Agent CR's metadata; an empty object when unlabeled.
    #[serde(default)]
    pub labels: std::collections::BTreeMap<String, String>,
    /// Session opt-in and bounds; absent when the agent has no sessions block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sessions: Option<AgentSessionsView>,
    /// Trust boundary; omitted Agent spec values default to private.
    #[serde(default)]
    #[schema(schema_with = agent_trust_schema)]
    pub trust: daimyo_types::crd::AgentTrust,
    /// The harness's primary model alias, when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Declared operations this agent may call.
    #[serde(default)]
    pub calls: Vec<String>,
    /// Grant names and kinds only; never URLs or secret references.
    #[serde(default)]
    pub grants: Vec<AgentGrantView>,
    /// Revisions, newest first.
    pub revisions: Vec<RevisionView>,
    /// Named endpoints, ordered by name.
    pub endpoints: Vec<EndpointView>,
    /// Operations the stable revision serves, in declaration order; empty
    /// when the agent has no stable endpoint or its revision is not ready.
    pub operations: Vec<OperationView>,
    /// Compiled content hash of the spec accepted by `PUT`/`PATCH .../agents/{name}` (§8.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compiled_revision_hash: Option<String>,
}

/// The body of `POST …/tasks`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateTaskRequest {
    /// The operation input.
    #[schema(value_type = Object)]
    pub input: Value,
    /// Endpoint to resolve; absent means `stable`.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Requested deadline as a Kubernetes-style duration, e.g. `45m`.
    #[serde(default)]
    pub deadline: Option<String>,
    /// Objects copied into `/workspace/inputs` before the agent starts
    /// (§11c.2): at most 32 entries, 1 GiB total.
    #[serde(default)]
    #[schema(value_type = Array<Object>)]
    pub files: Vec<daimyo_types::files::FileInput>,
    /// Grade the result against a rubric and iterate on the feedback (§6.4).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub outcome: Option<daimyo_types::outcome::OutcomeRequest>,
    /// Start the call as a background session job (§11a.9). Honoured only for
    /// an agent call made with a session workload token whose revision enabled
    /// background jobs; any other caller is refused with `invalid-input`.
    #[serde(default)]
    pub background: Option<bool>,
    /// The parent tool call a background call answers, as the sidecar names it
    /// (`mcp:<mcp-session>:<json-rpc id>`); `api` when absent.
    #[serde(default)]
    pub parent_tool_call_id: Option<String>,
    /// The memory stores to attach (SPEC-0004), added to the ones the agent's
    /// spec lists: each entry a store name, or `{store, access, instructions}`.
    /// A store must exist and be the caller's to attach.
    #[serde(default)]
    #[schema(value_type = Vec<Object>)]
    pub memory: Vec<daimyo_types::memory::MemoryAttachment>,
    /// Optional bounded per-task model override (harness revisions only; must
    /// be in the pinned revision's model grants).
    #[serde(default)]
    pub model: Option<String>,
    /// Optional bounded per-task reasoning effort override (supported harness
    /// kinds only).
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    /// Optional expected revision id; returns `409 revision_changed` on drift (§8.6).
    #[serde(default)]
    #[schema(value_type = Option<String>)]
    pub expected_revision: Option<RevisionId>,
    /// Optional narrow-only grant subset retained from the pinned revision (§8.6).
    #[serde(default)]
    #[schema(value_type = Option<Vec<Object>>)]
    pub grant_scope: Option<Vec<daimyo_types::crd::GrantSpec>>,
    /// Optional accounting binding naming an org-owned `Budget` resource (§8.3).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
    /// Optional caller dispatch assignment UUID (§8.3).
    #[serde(default)]
    pub assignment: Option<String>,
}

/// Request body of `POST /v1/{tasks|sessions}/{id}:revoke-grants` (§8.6).
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RevokeGrantsRequest {
    /// Expected grant epoch; required and returns 409 on mismatch.
    pub epoch: i64,
    /// Expected effective grant digest; required and returns 409 on mismatch.
    pub effective_digest: String,
}

/// Durable grant revocation and drain state of a workload (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GrantStateDoc {
    /// Workload kind (`task` or `session`).
    pub workload_kind: String,
    /// Workload id.
    pub workload_id: String,
    /// Current grant epoch.
    pub epoch: i64,
    /// Revoked grant epoch, when revocation has been persisted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_epoch: Option<i64>,
    /// Canonical SHA-256 hex digest of the effective grants.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_digest: Option<String>,
    /// Drain state (`active`, `revoking`, or `drained`).
    pub state: String,
    /// When revocation was persisted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<DateTime<Utc>>,
    /// When drain was confirmed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drained_at: Option<DateTime<Utc>>,
}

impl From<daimyo_engine::GrantStateView> for GrantStateDoc {
    fn from(view: daimyo_engine::GrantStateView) -> Self {
        Self {
            workload_kind: view.workload_kind,
            workload_id: view.workload_id,
            epoch: view.epoch,
            revoked_epoch: view.revoked_epoch,
            effective_digest: view.effective_digest,
            state: view.state.as_str().to_owned(),
            revoked_at: view.revoked_at,
            drained_at: view.drained_at,
        }
    }
}

/// Query parameters of `GET /v1/tasks`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::IntoParams, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct ListTasksQuery {
    /// Restrict to one organization.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    #[schema(value_type = Option<String>)]
    pub org: Option<OrgName>,
    /// Restrict to children of this task; does not grant task-read access.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    #[schema(value_type = Option<String>)]
    pub parent: Option<TaskId>,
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
    pub state: Option<TaskState>,
    /// Restrict to tasks with these comma-separated ids (at most 200).
    #[serde(default)]
    pub id: Option<String>,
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
    pub org: String,
    /// Project the workflow belongs to.
    pub project: String,
    /// Workflow that was started.
    pub workflow: String,
    /// The `Workflow` generation the task pinned.
    pub generation: i64,
    /// Current state (`pending`, `running`, `succeeded`, `failed`, `canceled`, `timed_out`).
    pub state: String,
    /// Why the task failed, when it did.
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
    /// When the task was created.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// When the task row was last written.
    #[schema(value_type = String, format = DateTime)]
    pub updated_at: DateTime<Utc>,
    /// When the task reached a terminal state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub ended_at: Option<DateTime<Utc>>,
    /// The tasks the run's `agent` steps started, in step-path order, each
    /// with the revision it ran (not what its endpoint resolves to now).
    #[serde(default)]
    pub step_tasks: Vec<StepTaskDoc>,
}

/// One task a workflow run's `agent` step started (§11.1, §15.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StepTaskDoc {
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// The revision the task pinned.
    pub revision: String,
    /// The revision's content hash, the task's fingerprint (§15.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
}

/// Query parameters of `GET /v1/workflow-runs/{id}/steps/output`.
#[derive(Clone, Debug, Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct StepOutputQuery {
    /// Complete URL-encoded step path.
    pub step_path: String,
    /// Exact stored attempt integer.
    pub attempt: i32,
}

/// The stored output and error of one workflow step attempt.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StepOutputDoc {
    /// Complete stored step output, or `null` when absent.
    pub output: Option<Value>,
    /// Complete stored step error message, or `null` when absent.
    pub error: Option<String>,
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

/// One approval as the API returns it (§11.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalDoc {
    /// Approval id.
    pub id: String,
    /// Swarm ID when listed through swarm read authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm: Option<String>,
    /// Owning organization.
    pub org: String,
    /// Project the workflow belongs to.
    pub project: String,
    /// What the approval parks: `workflow` (a step) or `tool` (a tool call
    /// parked by a tool permission policy, §9.4).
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
    #[schema(value_type = Option<Object>)]
    pub arguments: Option<Value>,
    /// The evaluated title.
    pub title: String,
    /// The evaluated description, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Users and groups that may resolve the approval.
    pub assignees: Vec<String>,
    /// JSON Schema form the resolution values validate against (§11.4).
    #[schema(value_type = Object)]
    pub form: Value,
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
    /// `sub` of the principal that resolved the approval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_by: Option<String>,
    /// The note a tool approval's `deny` carried, returned to the agent (§9.4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// When the approval expires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub expires_at: Option<DateTime<Utc>>,
    /// When the approval was created.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// The machine that owns a `machine` approval. Present only in a swarm
    /// listing, for a caller who may read the swarm and that machine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_host: Option<MachineHostDoc>,
}

/// The durable owner of a machine approval. All fields are nonempty.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MachineHostDoc {
    /// `session` or `swarm`.
    pub kind: String,
    /// The hosting session or swarm.
    pub id: String,
    /// The durable machine instance.
    pub instance_id: String,
    /// The approval's opaque correlation key.
    pub key: String,
}

impl std::fmt::Debug for MachineHostDoc {
    /// Leaves out the correlation key, so that it cannot reach a log.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MachineHostDoc")
            .field("kind", &self.kind)
            .field("id", &self.id)
            .field("instance_id", &self.instance_id)
            .finish_non_exhaustive()
    }
}

/// Query parameters of `GET /v1/workflow-runs`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::IntoParams, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct ListWorkflowRunsQuery {
    /// The organization to list workflow runs in (defaults to the caller's org).
    #[serde(default)]
    #[param(value_type = Option<String>)]
    #[schema(value_type = Option<String>)]
    pub org: Option<OrgName>,
    /// Restrict to workflow runs in this project.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    #[schema(value_type = Option<String>)]
    pub project: Option<ProjectName>,
    /// Restrict to runs of this workflow name.
    #[serde(default)]
    pub workflow: Option<String>,
    /// Restrict to runs in this state (`pending`, `running`, `succeeded`, `failed`, `canceled`, `timed_out`, `continued`).
    #[serde(default)]
    pub state: Option<String>,
    /// Maximum number of rows (default 50, max 200).
    #[serde(default)]
    pub limit: Option<u32>,
    /// Keyset cursor from a previous page.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Query parameters of `GET /v1/approvals`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::IntoParams, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct ListApprovalsQuery {
    /// The organization to list approvals in (required for bearer auth).
    #[serde(default)]
    #[param(value_type = Option<String>)]
    #[schema(value_type = Option<String>)]
    pub org: Option<OrgName>,
    /// Restrict to approvals assigned to this `sub` or group; `me` is the caller.
    #[serde(default)]
    pub assignee: Option<String>,
    /// Only `open` is listed (§11.4).
    #[serde(default)]
    pub state: Option<String>,
    /// Restrict to approvals belonging to member sessions of this swarm (SPEC-0005).
    #[serde(default)]
    #[param(value_type = Option<String>)]
    #[schema(value_type = Option<String>)]
    pub swarm: Option<daimyo_types::ids::SwarmId>,
    /// Maximum number of rows.
    #[serde(default)]
    pub limit: Option<u32>,
    /// Keyset cursor from a previous page.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// The body of `POST /v1/approvals/{id}:resolve`.
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ResolveApprovalRequest {
    /// One of the approval's allowed decisions.
    pub decision: String,
    /// Form values, validated against the approval's JSON Schema.
    #[serde(default = "empty_object")]
    #[schema(value_type = Object)]
    pub values: Value,
    /// The note a tool approval's `deny` returns to the agent (§9.4);
    /// ignored by workflow approvals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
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

/// One dataset as `GET /v1/orgs/{org}/datasets` lists it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatasetSummaryDoc {
    /// Dataset name in the org bucket.
    pub name: String,
    /// Bytes stored.
    pub size: u64,
    /// When the dataset was last written.
    #[schema(value_type = String, format = DateTime)]
    pub updated: DateTime<Utc>,
}

/// Query parameters for `GET /v1/orgs/{org}/admissions/{key_digest}` (§8.1, §8.3).
#[derive(Clone, Debug, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct AdmissionLookupQuery {
    /// Admission scope (`tasks`, `sessions`, `swarms`, or `swarm-messages`).
    pub scope: String,
}

/// Read-only admission lookup response (§8.1, §8.3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AdmissionLookupDoc {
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
    #[schema(value_type = Option<Object>)]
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
    #[schema(value_type = Option<String>, format = DateTime)]
    pub effective_deadline: Option<DateTime<Utc>>,
}

impl From<daimyo_engine::AdmissionLookupView> for AdmissionLookupDoc {
    fn from(v: daimyo_engine::AdmissionLookupView) -> Self {
        Self {
            resource_kind: v.resource_kind,
            resource_id: v.resource_id,
            request_digest: v.request_digest,
            state: v.state,
            accounting: v.accounting,
            revision: v.revision,
            effective_digest: v.effective_digest,
            mode: v.mode,
            command_class: v.command_class,
            command_image: v.command_image,
            effective_deadline: v.effective_deadline,
        }
    }
}
