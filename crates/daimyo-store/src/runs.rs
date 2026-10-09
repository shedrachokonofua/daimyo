//! Queries over the `runs` table (§8).
//!
//! [`transition`] is the only way a run's state changes: one conditional
//! `UPDATE` that also appends the run event and the outbox row in the caller's
//! transaction (§8.1).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, RunId};
use daimyo_types::run::{FailureReason, RunState};

use crate::error::{Result, StoreError};
use crate::store::{parse_enum, parse_id};

/// The states a run can be in without being terminal (§8.1).
pub const ACTIVE_STATES: [RunState; 5] = [
    RunState::Pending,
    RunState::Admitted,
    RunState::Starting,
    RunState::Running,
    RunState::Canceling,
];

/// Maps a `runs` row returned by any query below into a [`RunRow`], parsing the
/// state and failure-reason text columns.
macro_rules! run_row {
    ($row:expr) => {{
        let row = $row;
        Ok::<_, StoreError>(RunRow {
            id: row.id,
            org_id: row.org_id,
            project: row.project,
            agent: row.agent,
            operation: row.operation,
            revision: row.revision,
            state: parse_enum("run state", &row.state)?,
            failure_reason: row
                .failure_reason
                .as_deref()
                .map(|reason| parse_enum("failure reason", reason))
                .transpose()?,
            input: row.input,
            result: row.result,
            blocked: row.blocked,
            trigger: row.trigger,
            principal: row.principal,
            act: row.act,
            deadline: row.deadline,
            lease_owner: row.lease_owner,
            lease_expires_at: row.lease_expires_at,
            backend_handle: row.backend_handle,
            session_id: row.session_id,
            created_at: row.created_at,
            updated_at: row.updated_at,
            ended_at: row.ended_at,
            next_sequence: row.next_sequence,
        })
    }};
}

/// A run row.
#[derive(Clone, Debug, PartialEq)]
pub struct RunRow {
    /// Run id, a 26-character ULID.
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// Project the agent belongs to.
    pub project: String,
    /// Agent executing the run.
    pub agent: String,
    /// Operation being executed.
    pub operation: String,
    /// Pinned revision.
    pub revision: String,
    /// Current state.
    pub state: RunState,
    /// Why the run failed, when it did.
    pub failure_reason: Option<FailureReason>,
    /// The validated run input.
    pub input: Value,
    /// The agent's result, once succeeded.
    pub result: Option<Value>,
    /// The agent's blocked report, once `needs_review`.
    pub blocked: Option<Value>,
    /// How the run was started.
    pub trigger: Value,
    /// `sub` of the principal that started the run.
    pub principal: String,
    /// Delegation chain, when the caller acted for someone else.
    pub act: Option<Value>,
    /// When the run must be finished by.
    pub deadline: DateTime<Utc>,
    /// Replica currently supervising the run.
    pub lease_owner: Option<String>,
    /// When the current lease expires.
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// Backend-specific handle, e.g. the pod name.
    pub backend_handle: Option<Value>,
    /// Session the run belongs to (v2, D18).
    pub session_id: Option<String>,
    /// When the run was created.
    pub created_at: DateTime<Utc>,
    /// When the run row was last written.
    pub updated_at: DateTime<Utc>,
    /// When the run reached a terminal state.
    pub ended_at: Option<DateTime<Utc>>,
    /// Next event sequence to hand out.
    pub next_sequence: i64,
}

impl RunRow {
    /// The run id as a typed [`RunId`].
    pub fn run_id(&self) -> Result<RunId> {
        parse_id("run", self.id.clone())
    }

    /// The owning org as a typed [`OrgName`].
    pub fn org(&self) -> Result<OrgName> {
        parse_id("org", self.org_id.clone())
    }
}

/// The values of a run that are written on insert.
#[derive(Clone, Debug, PartialEq)]
pub struct NewRun {
    /// Run id.
    pub id: RunId,
    /// Owning org.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent executing the run.
    pub agent: AgentName,
    /// Operation being executed.
    pub operation: OperationName,
    /// Pinned revision.
    pub revision: RevisionId,
    /// Initial state (`pending` or `rejected`).
    pub state: RunState,
    /// The validated run input.
    pub input: Value,
    /// How the run was started.
    pub trigger: Value,
    /// `sub` of the principal that started the run.
    pub principal: String,
    /// Delegation chain, when the caller acted for someone else.
    pub act: Option<Value>,
    /// When the run must be finished by.
    pub deadline: DateTime<Utc>,
    /// Session the run belongs to (v2, D18).
    pub session_id: Option<String>,
}

/// The optional columns a transition may set.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RunPatch {
    /// Sets `failure_reason`.
    pub failure_reason: Option<FailureReason>,
    /// Sets `result`.
    pub result: Option<Value>,
    /// Sets `blocked`.
    pub blocked: Option<Value>,
    /// Sets `backend_handle`.
    pub backend_handle: Option<Value>,
    /// Sets `lease_owner`.
    pub lease_owner: Option<String>,
    /// Sets `lease_expires_at`.
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// Sets `session_id`.
    pub session_id: Option<String>,
    /// Stamps `ended_at`, i.e. the run reached a terminal state.
    pub ended: bool,
}

/// The result of a successful [`transition`].
#[derive(Clone, Debug, PartialEq)]
pub struct Transitioned {
    /// The run row after the transition.
    pub run: RunRow,
    /// The sequence number assigned to `event`.
    pub sequence: i64,
}

/// Filters for [`list`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RunFilter<'a> {
    /// Restrict to one org.
    pub org: Option<&'a OrgName>,
    /// Restrict to one project.
    pub project: Option<&'a ProjectName>,
    /// Restrict to one agent.
    pub agent: Option<&'a AgentName>,
    /// Restrict to one state.
    pub state: Option<RunState>,
    /// Keyset cursor: return runs with a smaller id.
    pub cursor: Option<&'a str>,
    /// Maximum number of rows.
    pub limit: i64,
}

/// Inserts a run row.
pub async fn insert(conn: &mut PgConnection, run: &NewRun) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO runs (
            id, org_id, project, agent, operation, revision, state,
            input, trigger, principal, act, deadline, session_id
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
        "#,
        run.id.as_str(),
        run.org.as_str(),
        run.project.as_str(),
        run.agent.as_str(),
        run.operation.as_str(),
        run.revision.as_str(),
        run.state.to_string(),
        run.input,
        run.trigger,
        run.principal,
        run.act,
        run.deadline,
        run.session_id
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one run row.
pub async fn get(conn: &mut PgConnection, run: &RunId) -> Result<Option<RunRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, project, agent, operation, revision, state, failure_reason,
               input, result, blocked, trigger, principal, act, deadline, lease_owner,
               lease_expires_at, backend_handle, session_id, created_at, updated_at,
               ended_at, next_sequence
        FROM runs
        WHERE id = $1
        "#,
        run.as_str()
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| run_row!(row)).transpose()
}

/// Lists runs newest first, filtered and paginated by keyset on the run id.
pub async fn list(conn: &mut PgConnection, filter: &RunFilter<'_>) -> Result<Vec<RunRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, project, agent, operation, revision, state, failure_reason,
               input, result, blocked, trigger, principal, act, deadline, lease_owner,
               lease_expires_at, backend_handle, session_id, created_at, updated_at,
               ended_at, next_sequence
        FROM runs
        WHERE ($1::text IS NULL OR org_id = $1)
          AND ($2::text IS NULL OR project = $2)
          AND ($3::text IS NULL OR agent = $3)
          AND ($4::text IS NULL OR state = $4)
          AND ($5::text IS NULL OR id < $5)
        ORDER BY id DESC
        LIMIT $6
        "#,
        filter.org.map(OrgName::as_str),
        filter.project.map(ProjectName::as_str),
        filter.agent.map(AgentName::as_str),
        filter.state.map(|state| state.to_string()),
        filter.cursor,
        filter.limit
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| run_row!(row)).collect()
}

/// Moves a run from `from` to `to`, appending `event` to `run_events` and the
/// outbox in the same transaction (§8.1).
///
/// Fails with [`StoreError::StaleState`] when the run is not in `from`, so a
/// racing replica cannot double-apply a transition.
// The signature is fixed by the M1 plan's shared contract.
#[allow(clippy::too_many_arguments)]
pub async fn transition(
    conn: &mut PgConnection,
    run: &RunId,
    from: RunState,
    to: RunState,
    reason: Option<FailureReason>,
    patch: RunPatch,
    mut event: CloudEvent,
    subject: &str,
) -> Result<Transitioned> {
    let row = sqlx::query!(
        r#"
        UPDATE runs
        SET state = $2::text,
            failure_reason = COALESCE($3::text, failure_reason),
            result = COALESCE($4::jsonb, result),
            blocked = COALESCE($5::jsonb, blocked),
            backend_handle = COALESCE($6::jsonb, backend_handle),
            lease_owner = COALESCE($7::text, lease_owner),
            session_id = COALESCE($8::text, session_id),
            lease_expires_at = CASE
                WHEN $9::timestamptz IS NULL THEN lease_expires_at ELSE $9::timestamptz
            END,
            updated_at = now(),
            ended_at = CASE WHEN $10::boolean THEN now() ELSE ended_at END,
            next_sequence = next_sequence + 1
        WHERE id = $1 AND state = $11::text
        RETURNING id, org_id, project, agent, operation, revision, state, failure_reason,
                  input, result, blocked, trigger, principal, act, deadline, lease_owner,
                  lease_expires_at, backend_handle, session_id, created_at, updated_at,
                  ended_at, next_sequence, next_sequence - 1 AS "sequence!"
        "#,
        run.as_str(),
        to.to_string(),
        reason.map(|reason| reason.to_string()),
        patch.result,
        patch.blocked,
        patch.backend_handle,
        patch.lease_owner,
        patch.session_id,
        patch.lease_expires_at,
        patch.ended,
        from.to_string()
    )
    .fetch_optional(&mut *conn)
    .await?;

    let Some(row) = row else {
        return Err(StoreError::StaleState);
    };

    // The event carries the sequence the database assigned, so SSE ids and the
    // outbox row agree (§12.5).
    event.sequence = row.sequence;
    sqlx::query!(
        r#"
        INSERT INTO run_events (run_id, org_id, sequence, event)
        VALUES ($1, $2, $3, $4)
        "#,
        run.as_str(),
        row.org_id,
        row.sequence,
        serde_json::to_value(&event).expect("event is serializable")
    )
    .execute(&mut *conn)
    .await?;

    sqlx::query!(
        r#"
        INSERT INTO outbox (org_id, subject, event)
        VALUES ($1, $2, $3)
        "#,
        row.org_id,
        subject,
        serde_json::to_value(&event).expect("event is serializable")
    )
    .execute(&mut *conn)
    .await?;

    let sequence = row.sequence;
    Ok(Transitioned {
        run: run_row!(row)?,
        sequence,
    })
}

/// Takes the lease on a run for `owner` until `expires_at`.
pub async fn set_lease(
    conn: &mut PgConnection,
    run: &RunId,
    owner: &str,
    expires_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE runs
        SET lease_owner = $2, lease_expires_at = $3, updated_at = now()
        WHERE id = $1
        "#,
        run.as_str(),
        owner,
        expires_at
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Renews a lease, returning `false` when `owner` no longer holds it.
pub async fn renew_lease(
    conn: &mut PgConnection,
    run: &RunId,
    owner: &str,
    expires_at: DateTime<Utc>,
) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE runs
        SET lease_expires_at = $3, updated_at = now()
        WHERE id = $1 AND lease_owner = $2
        "#,
        run.as_str(),
        owner,
        expires_at
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Lists non-terminal runs whose lease expired before `now`.
pub async fn expired_leases(conn: &mut PgConnection, now: DateTime<Utc>) -> Result<Vec<RunRow>> {
    let states: Vec<String> = ACTIVE_STATES.iter().map(|s| s.to_string()).collect();
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, project, agent, operation, revision, state, failure_reason,
               input, result, blocked, trigger, principal, act, deadline, lease_owner,
               lease_expires_at, backend_handle, session_id, created_at, updated_at,
               ended_at, next_sequence
        FROM runs
        WHERE lease_expires_at IS NOT NULL
          AND lease_expires_at < $1
          AND state <> ALL($2::text[])
        ORDER BY lease_expires_at
        "#,
        now,
        &states
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| run_row!(row)).collect()
}

/// Records the backend handle of a launched run.
pub async fn set_backend_handle(
    conn: &mut PgConnection,
    run: &RunId,
    handle: &Value,
) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE runs
        SET backend_handle = $2, updated_at = now()
        WHERE id = $1
        "#,
        run.as_str(),
        handle
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Counts the non-terminal runs of an org (§8.2 quota check).
pub async fn count_active_by_org(conn: &mut PgConnection, org: &OrgName) -> Result<i64> {
    let states: Vec<String> = ACTIVE_STATES.iter().map(|s| s.to_string()).collect();
    let count = sqlx::query_scalar!(
        r#"
        SELECT count(*) AS "count!"
        FROM runs
        WHERE org_id = $1 AND state <> ALL($2::text[])
        "#,
        org.as_str(),
        &states
    )
    .fetch_one(conn)
    .await?;
    Ok(count)
}
