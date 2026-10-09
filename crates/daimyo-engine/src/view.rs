//! The run shapes the engine exposes to the API (§14.1).

use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_types::contract::Blocked;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, RunId};
use daimyo_types::run::{FailureReason, RunState, TriggerInfo};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::store_rows::RunRow;

/// A request to create a run (§8.2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateRun {
    /// Organization the run belongs to.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent to run.
    pub agent: AgentName,
    /// Operation to execute.
    pub operation: OperationName,
    /// The run input, validated against the operation's input schema.
    pub input: Value,
    /// Endpoint to resolve the revision from; `stable` when absent.
    pub endpoint: Option<String>,
    /// Caller-supplied key making the request at-most-once (§8.2).
    pub idempotency_key: String,
    /// How the run was started.
    pub trigger: TriggerInfo,
    /// Requested deadline, bounded by the operation's and by the 8 h maximum (§17).
    pub deadline: Option<Duration>,
    /// Request id for audit correlation, when the run came from a request.
    pub request_id: Option<String>,
}

/// One run as the API returns it (§14.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunView {
    /// Run id.
    pub id: RunId,
    /// Owning organization.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent executing the run.
    pub agent: AgentName,
    /// Operation being executed.
    pub operation: OperationName,
    /// Revision the run pins.
    pub revision: RevisionId,
    /// Current state.
    pub state: RunState,
    /// Why the run failed, when it did.
    pub failure_reason: Option<FailureReason>,
    /// The agent's result, once `succeeded`.
    pub result: Option<Value>,
    /// The agent's blocked report, once `needs_review`.
    pub blocked: Option<Blocked>,
    /// When the run was created.
    pub created_at: DateTime<Utc>,
    /// When the run row was last written.
    pub updated_at: DateTime<Utc>,
    /// When the run reached a terminal state.
    pub ended_at: Option<DateTime<Utc>>,
    /// When the run must be finished by.
    pub deadline: DateTime<Utc>,
}

impl RunView {
    /// Builds the view of a stored run row.
    ///
    /// A row whose identifiers or blocked payload do not parse is a store
    /// invariant broken, reported as `unavailable` rather than served.
    pub fn from_row(row: &RunRow) -> Result<Self, String> {
        Ok(Self {
            id: parse("run id", &row.id)?,
            org: parse("org", &row.org_id)?,
            project: parse("project", &row.project)?,
            agent: parse("agent", &row.agent)?,
            operation: parse("operation", &row.operation)?,
            revision: parse("revision", &row.revision)?,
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
        })
    }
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
pub struct ListRuns {
    /// Restrict to one organization.
    pub org: Option<OrgName>,
    /// Restrict to one project.
    pub project: Option<ProjectName>,
    /// Restrict to one agent.
    pub agent: Option<AgentName>,
    /// Restrict to one state.
    pub state: Option<RunState>,
    /// Maximum number of runs to return.
    pub limit: u32,
    /// Keyset cursor returned by the previous page.
    pub cursor: Option<String>,
}

/// One page of a keyset listing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page<T> {
    /// The runs of this page, newest first.
    pub items: Vec<T>,
    /// The cursor for the next page, when one exists.
    pub next_cursor: Option<String>,
}
