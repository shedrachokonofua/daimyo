//! The run record written to the archive and the references it returns.

use chrono::{DateTime, NaiveDate, Utc};
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, RunId};
use daimyo_types::run::{FailureReason, RunState};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Where a run's archive lives in its org bucket (§15.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveRef {
    /// The org bucket.
    pub bucket: String,
    /// The run's prefix, without a trailing slash.
    pub prefix: String,
}

impl ArchiveRef {
    /// The object key of one of the run's archive files.
    pub fn key(&self, name: &str) -> String {
        format!("{}/{name}", self.prefix)
    }
}

/// Where one stored artifact lives.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    /// The org bucket.
    pub bucket: String,
    /// The object key, under the run's `artifacts/` prefix.
    pub key: String,
    /// Bytes stored.
    pub size: u64,
}

/// The identity of the run an artifact belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunKey {
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent that executed the run.
    pub agent: AgentName,
    /// The run.
    pub run: RunId,
    /// When the run was created; selects the `<yyyy>/<mm>` partition.
    pub created_at: DateTime<Utc>,
}

impl RunKey {
    /// The key of a record's run.
    pub fn of(record: &RunRecord) -> Self {
        Self {
            project: record.project.clone(),
            agent: record.agent.clone(),
            run: record.run.clone(),
            created_at: record.timings.created_at,
        }
    }

    /// The run's partition prefix: `runs/<project>/<agent>/<yyyy>/<mm>/<run_id>`.
    pub fn prefix(&self) -> String {
        run_prefix(self)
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

/// The revision the run executed, by id and fingerprint (§15.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedRevision {
    /// Revision id, `r-<n>`.
    pub id: RevisionId,
    /// Content hash of the compiled revision, the run's fingerprint.
    pub content_hash: String,
}

/// What the run cost (§15.1).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Cost {
    /// Recorded spend in USD; absent when the run was never billed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usd: Option<f64>,
}

/// When the run started, ended and had to finish (§15.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Timings {
    /// When the run was created.
    pub created_at: DateTime<Utc>,
    /// When the run reached a terminal state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<DateTime<Utc>>,
    /// When the run had to be finished by.
    pub deadline: DateTime<Utc>,
}

/// Everything the archive keeps about one run (§15.1).
///
/// `grants` carries names and kinds only: a grant token must never reach
/// object storage, so the caller passes the redacted [`ArchivedGrant`] list
/// rather than the issued grants.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunRecord {
    /// The run.
    pub run: RunId,
    /// Owning org.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent that executed the run.
    pub agent: AgentName,
    /// Operation that was executed.
    pub operation: OperationName,
    /// Terminal state the run reached.
    pub state: RunState,
    /// Why the run failed, when it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<FailureReason>,
    /// The revision the run executed and its fingerprint.
    pub revision: ArchivedRevision,
    /// The resolved config bundle contents.
    pub config: Value,
    /// The validated input the run was started with.
    pub input: Value,
    /// The agent's result, once succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// The agent's blocked report, once `needs_review`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<Value>,
    /// The grants the run was issued, without their secrets.
    pub grants: Vec<ArchivedGrant>,
    /// What the run cost.
    pub cost: Cost,
    /// When the run started, ended and had to finish.
    pub timings: Timings,
}

impl RunRecord {
    /// Where this run's archive lives.
    pub fn key(&self) -> RunKey {
        RunKey::of(self)
    }
}

/// The run's partition prefix: `runs/<project>/<agent>/<yyyy>/<mm>/<run_id>`.
pub(crate) fn run_prefix(key: &RunKey) -> String {
    format!(
        "runs/{}/{}/{:04}/{:02}/{}",
        key.project,
        key.agent,
        key.created_at.format("%Y"),
        key.created_at.format("%m"),
        key.run
    )
}

/// The object key of an artifact of a run.
pub(crate) fn artifact_key(key: &RunKey, name: &str) -> String {
    format!("{}/artifacts/{name}", run_prefix(key))
}

/// The audit export key for one UTC day: `audit/<yyyy>/<mm>/<dd>.jsonl`.
pub(crate) fn audit_key(day: NaiveDate) -> String {
    format!("audit/{}.jsonl", day.format("%Y/%m/%d"))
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
