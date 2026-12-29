//! The task and session records written to the archive and the references it returns.

use chrono::{DateTime, NaiveDate, Utc};
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId,
};
use daimyo_types::session::SessionState;
use daimyo_types::task::{FailureReason, TaskState};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Where a task's archive lives in its org bucket (§15.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveRef {
    /// The org bucket.
    pub bucket: String,
    /// The task's prefix, without a trailing slash.
    pub prefix: String,
}

impl ArchiveRef {
    /// The object key of one of the task's archive files.
    pub fn key(&self, name: &str) -> String {
        format!("{}/{name}", self.prefix)
    }
}

/// Where one stored artifact lives.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    /// The org bucket.
    pub bucket: String,
    /// The object key, under the task's `artifacts/` prefix.
    pub key: String,
    /// Bytes stored.
    pub size: u64,
}

/// A verified artifact upload with its immutable version key and SHA-256 (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedArtifactRef {
    /// The org bucket.
    pub bucket: String,
    /// The logical artifact key (`tasks/.../artifacts/<name>`).
    pub key: String,
    /// The immutable version object key (`tasks/.../artifacts/.versions/<handle>`).
    pub version_key: String,
    /// Exact verified byte size computed on the stored bytes.
    pub size: u64,
    /// Lowercase 64-char hex SHA-256 computed on the stored bytes.
    pub sha256: String,
}

/// The identity of the task an artifact belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskKey {
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent that executed the task.
    pub agent: AgentName,
    /// The task.
    pub task: TaskId,
    /// When the task was created; selects the `<yyyy>/<mm>` partition.
    pub created_at: DateTime<Utc>,
}

impl TaskKey {
    /// The key of a record's task.
    pub fn of(record: &TaskRecord) -> Self {
        Self {
            project: record.project.clone(),
            agent: record.agent.clone(),
            task: record.task.clone(),
            created_at: record.timings.created_at,
        }
    }

    /// The task's partition prefix: `tasks/<project>/<agent>/<yyyy>/<mm>/<task_id>`.
    pub fn prefix(&self) -> String {
        task_prefix(self)
    }
}

/// A grant as it is archived: the credential, never the secret (§15.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedGrant {
    /// Grant name from the agent spec.
    pub name: String,
    /// Grant kind, e.g. `model`.
    pub kind: String,
    /// External reference, e.g. the LiteLLM key id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_ref: Option<String>,
}

impl ArchivedGrant {
    /// Projects a `grants_issued` row into the archive shape.
    ///
    /// The row carries no credential, which is what keeps a grant token out of
    /// the archive (§15.1).
    pub fn from_row(row: &daimyo_store::grants::GrantRow) -> Self {
        Self {
            name: row.name.clone(),
            kind: row.kind.clone(),
            external_ref: row.external_ref.clone(),
        }
    }
}

/// The revision the task executed, by id and fingerprint (§15.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedRevision {
    /// Revision id, `r-<n>`.
    pub id: RevisionId,
    /// Content hash of the compiled revision, the task's fingerprint.
    pub content_hash: String,
}

/// What the task cost (§15.1).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Cost {
    /// Recorded spend in USD; absent when the task was never billed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usd: Option<f64>,
}

/// When the task started, ended and had to finish (§15.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Timings {
    /// When the task was created.
    pub created_at: DateTime<Utc>,
    /// When the task reached a terminal state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<DateTime<Utc>>,
    /// When the task had to be finished by.
    pub deadline: DateTime<Utc>,
}

/// Everything the archive keeps about one task (§15.1).
///
/// `grants` carries names and kinds only: a grant token must never reach
/// object storage, so the caller passes the redacted [`ArchivedGrant`] list
/// rather than the issued grants.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskRecord {
    /// The task.
    pub task: TaskId,
    /// Owning org.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent that executed the task.
    pub agent: AgentName,
    /// Operation that was executed.
    pub operation: OperationName,
    /// Terminal state the task reached.
    pub state: TaskState,
    /// Why the task failed, when it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<FailureReason>,
    /// The revision the task executed and its fingerprint.
    pub revision: ArchivedRevision,
    /// The resolved config bundle contents.
    pub config: Value,
    /// The validated input the task was started with.
    pub input: Value,
    /// File inputs copied into `/workspace/inputs` before the agent started
    /// (§11c.2). Absent on archives written before file inputs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<daimyo_types::files::FileInput>,
    /// The agent's result, once succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// The agent's blocked report, once `needs_review`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<Value>,
    /// The grants the task was issued, without their secrets.
    pub grants: Vec<ArchivedGrant>,
    /// Every grade of the task's outcome, oldest attempt first (§6.4).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grades: Vec<daimyo_types::outcome::Grade>,
    /// What the task cost.
    pub cost: Cost,
    /// When the task started, ended and had to finish.
    pub timings: Timings,
}

impl TaskRecord {
    /// Where this task's archive lives.
    pub fn key(&self) -> TaskKey {
        TaskKey::of(self)
    }
}

/// The task's partition prefix: `tasks/<project>/<agent>/<yyyy>/<mm>/<task_id>`.
pub(crate) fn task_prefix(key: &TaskKey) -> String {
    prefix_of(&key.project, &key.agent, &key.task, key.created_at)
}

/// [`task_prefix`] from the four things a key is made of.
fn prefix_of(
    project: impl std::fmt::Display,
    agent: impl std::fmt::Display,
    task: impl std::fmt::Display,
    created_at: DateTime<Utc>,
) -> String {
    format!(
        "tasks/{project}/{agent}/{:04}/{:02}/{task}",
        created_at.format("%Y"),
        created_at.format("%m"),
    )
}

/// The key of a task's archived `events.jsonl.zst` (§15.1), from what the
/// task's row holds, for a reader that has the row and not the record.
pub fn events_key(project: &str, agent: &str, task: &str, created_at: DateTime<Utc>) -> String {
    format!(
        "{}/events.{JSONL_ZST}",
        prefix_of(project, agent, task, created_at)
    )
}

/// The extension of an archived JSON Lines object: zstd-compressed, about a
/// tenth of the plain text (§15.1). Archives written before compression hold
/// the plain `.jsonl` instead; [`crate::archive::read_jsonl`] reads either.
pub const JSONL_ZST: &str = "jsonl.zst";

/// The zstd level archived JSON Lines are written at: most of level 19's
/// ratio on event text at a fraction of its CPU.
pub(crate) const JSONL_ZSTD_LEVEL: i32 = 9;

/// `text`, JSON Lines, compressed as the archive stores it.
pub(crate) fn compress_jsonl(text: &str) -> std::io::Result<bytes::Bytes> {
    zstd::bulk::compress(text.as_bytes(), JSONL_ZSTD_LEVEL).map(bytes::Bytes::from)
}

/// One turn as a session's archive lists it (§11a.3).
///
/// The turn's own archive lives under its task prefix (§15.1); this names it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedTurn {
    /// The turn number, from 1.
    pub turn: u32,
    /// The task the turn ran as.
    pub task: TaskId,
    /// The state the turn ended in.
    pub state: TaskState,
    /// Why the turn failed, when it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<FailureReason>,
    /// When the turn was queued.
    pub created_at: DateTime<Utc>,
    /// When the turn ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<DateTime<Utc>>,
}

/// Everything the archive keeps about one closed session (§11a.2, §15.1).
///
/// The transcript itself, every event across the turns, is written next to it
/// as `transcript.jsonl`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionRecord {
    /// The session.
    pub session: SessionId,
    /// Owning org.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// The agent the session is an instance of.
    pub agent: AgentName,
    /// The revision the session was pinned to when it closed.
    pub revision: RevisionId,
    /// The operation every turn invoked.
    pub turn_operation: OperationName,
    /// The principal that owns the session.
    pub owner: String,
    /// The state the session ended in.
    pub state: SessionState,
    /// S3 key of the last saved workspace, when one was saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_ref: Option<String>,
    /// The agent's last `checkpoint` event state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<Value>,
    /// The turns, oldest first.
    pub turns: Vec<ArchivedTurn>,
    /// When the session was created; selects the `<yyyy>/<mm>` partition.
    pub created_at: DateTime<Utc>,
    /// When the session closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<DateTime<Utc>>,
}

impl SessionRecord {
    /// The session's partition prefix:
    /// `sessions/<project>/<agent>/<yyyy>/<mm>/<session_id>`.
    pub fn prefix(&self) -> String {
        format!(
            "sessions/{}/{}/{:04}/{:02}/{}",
            self.project,
            self.agent,
            self.created_at.format("%Y"),
            self.created_at.format("%m"),
            self.session
        )
    }
}

/// The object key of an artifact of a task.
pub(crate) fn artifact_key(key: &TaskKey, name: &str) -> String {
    format!("{}/artifacts/{name}", task_prefix(key))
}

/// The immutable version object key of an artifact upload (§8.6).
pub(crate) fn artifact_version_key(key: &TaskKey, handle: &str) -> String {
    format!("{}/artifacts/.versions/{handle}", task_prefix(key))
}

/// The audit export key for one UTC day: `audit/<yyyy>/<mm>/<dd>.jsonl.zst`.
pub(crate) fn audit_key(day: NaiveDate) -> String {
    format!("audit/{}.{JSONL_ZST}", day.format("%Y/%m/%d"))
}

/// Serializes `events` as JSON Lines, one CloudEvent per line.
pub(crate) fn events_jsonl(events: &[CloudEvent]) -> Result<String, serde_json::Error> {
    let mut out = String::new();
    for event in events {
        serde_json::to_writer(unsafe { out.as_mut_vec() }, event)?;
        out.push('\n');
    }
    Ok(out)
}
