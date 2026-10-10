//! Queries over the `approvals` table (§11.4, W2).
//!
//! A `approval` step creates one open approval; resolving it completes the step.
//! Resolution validates the form schema and the decision, and requires
//! `approval::resolve` — that check lives in the workflow engine, which
//! calls [`resolve`] once it passes.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::{Result, StoreError};

/// The lifecycle of an approval (§11.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ApprovalState {
    /// Awaiting resolution.
    Open,
    /// Resolved with a decision.
    Resolved,
    /// The step timeout passed before resolution.
    Expired,
    /// The workflow run was cancelled.
    Canceled,
}

impl ApprovalState {
    /// The text stored in the `state` column.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Resolved => "resolved",
            Self::Expired => "expired",
            Self::Canceled => "canceled",
        }
    }
}

impl std::fmt::Display for ApprovalState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ApprovalState {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "open" => Ok(Self::Open),
            "resolved" => Ok(Self::Resolved),
            "expired" => Ok(Self::Expired),
            "canceled" => Ok(Self::Canceled),
            other => Err(format!("unknown approval state {other:?}")),
        }
    }
}

/// An approval row.
#[derive(Clone, Debug, PartialEq)]
pub struct ApprovalRow {
    /// Approval id, a 26-character ULID.
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// Project the workflow belongs to.
    pub project: String,
    /// The workflow run waiting on this approval.
    pub workflow_run_id: String,
    /// Dotted path of the `approval` step (W2).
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
    /// Current state.
    pub state: ApprovalState,
    /// The decision, once resolved.
    pub decision: Option<String>,
    /// The resolution values, once resolved.
    pub values: Option<Value>,
    /// `sub` of the principal that resolved the approval.
    pub resolved_by: Option<String>,
    /// When the approval expires, from the step timeout.
    pub expires_at: Option<DateTime<Utc>>,
    /// When the approval was created.
    pub created_at: DateTime<Utc>,
    /// When the row was last written.
    pub updated_at: DateTime<Utc>,
    /// When the approval left the `open` state.
    pub resolved_at: Option<DateTime<Utc>>,
}

/// Maps a `approvals` row returned by any query below.
macro_rules! approval_row {
    ($row:expr) => {{
        let row = $row;
        Ok::<_, crate::error::StoreError>(ApprovalRow {
            id: row.id,
            org_id: row.org_id,
            project: row.project,
            workflow_run_id: row.workflow_run_id,
            step_path: row.step_path,
            title: row.title,
            description: row.description,
            assignees: row.assignees,
            form: row.form,
            decisions: row.decisions,
            state: crate::store::parse_enum("approval state", &row.state)?,
            decision: row.decision,
            values: row.values,
            resolved_by: row.resolved_by,
            expires_at: row.expires_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
            resolved_at: row.resolved_at,
        })
    }};
}

/// The values of an approval that are written on insert.
#[derive(Clone, Debug, PartialEq)]
pub struct NewApproval {
    /// Approval id.
    pub id: String,
    /// Owning org.
    pub org: String,
    /// Project the workflow belongs to.
    pub project: String,
    /// The workflow run waiting on this approval.
    pub workflow_run_id: String,
    /// Dotted path of the `approval` step (W2).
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
    /// When the approval expires, from the step timeout.
    pub expires_at: Option<DateTime<Utc>>,
}

/// Inserts an approval in the `open` state.
pub async fn insert(conn: &mut PgConnection, approval: &NewApproval) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO approvals (
            id, org_id, project, workflow_run_id, step_path, title,
            description, assignees, form, decisions, state, expires_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'open', $11)
        "#,
        approval.id,
        approval.org,
        approval.project,
        approval.workflow_run_id,
        approval.step_path,
        approval.title,
        approval.description,
        &approval.assignees,
        approval.form,
        &approval.decisions,
        approval.expires_at
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one approval.
pub async fn get(conn: &mut PgConnection, id: &str) -> Result<Option<ApprovalRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, project, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, expires_at, created_at, updated_at,
               resolved_at
        FROM approvals
        WHERE id = $1
        "#,
        id
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| approval_row!(row)).transpose()
}

/// Counts an org's open approvals (§15.4 `approvals_open`).
pub async fn count_open_by_org(conn: &mut PgConnection, org_id: &str) -> Result<i64> {
    let count = sqlx::query_scalar!(
        r#"
        SELECT count(*) AS "count!"
        FROM approvals
        WHERE org_id = $1 AND state = 'open'
        "#,
        org_id
    )
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Lists open approvals assigned to `assignee` (a user `sub` or `group:<id>`),
/// newest first.
pub async fn list_open_by_assignee(
    conn: &mut PgConnection,
    assignee: &str,
) -> Result<Vec<ApprovalRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, project, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, expires_at, created_at, updated_at,
               resolved_at
        FROM approvals
        WHERE state = 'open' AND $1::text = ANY(assignees)
        ORDER BY id DESC
        "#,
        assignee
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| approval_row!(row)).collect()
}

/// Resolves an open approval with `decision` and `values`, recording who
/// resolved it.
///
/// Returns `false` when the approval is not `open`, so a racing resolution
/// cannot double-apply.
pub async fn resolve(
    conn: &mut PgConnection,
    id: &str,
    decision: &str,
    values: &Value,
    resolved_by: &str,
) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE approvals
        SET state = 'resolved', decision = $2::text, values = $3::jsonb,
            resolved_by = $4::text, resolved_at = now(), updated_at = now()
        WHERE id = $1 AND state = 'open'
        "#,
        id,
        decision,
        values,
        resolved_by
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Expires an open approval whose step timeout passed (§11.4).
///
/// Returns `false` when the approval is not `open`.
pub async fn expire(conn: &mut PgConnection, id: &str) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE approvals
        SET state = 'expired', resolved_at = now(), updated_at = now()
        WHERE id = $1 AND state = 'open'
        "#,
        id
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Claims one open approval for update (`FOR UPDATE SKIP LOCKED`), so two
/// resolvers never decide the same approval concurrently.
pub async fn claim_open(conn: &mut PgConnection, id: &str) -> Result<Option<ApprovalRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, project, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, expires_at, created_at, updated_at,
               resolved_at
        FROM approvals
        WHERE id = $1 AND state = 'open'
        FOR UPDATE SKIP LOCKED
        "#,
        id
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| approval_row!(row)).transpose()
}

/// Lists open approvals of an org, optionally restricted to one assignee, newest
/// first and paginated by keyset on the approval id.
pub async fn list_open(
    conn: &mut PgConnection,
    org_id: &str,
    assignee: Option<&str>,
    cursor: Option<&str>,
    limit: i64,
) -> Result<Vec<ApprovalRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, project, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, expires_at, created_at, updated_at,
               resolved_at
        FROM approvals
        WHERE org_id = $1 AND state = 'open'
          AND ($2::text IS NULL OR $2::text = ANY(assignees))
          AND ($3::text IS NULL OR id < $3::text)
        ORDER BY id DESC
        LIMIT $4
        "#,
        org_id,
        assignee,
        cursor,
        limit
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| approval_row!(row)).collect()
}

/// Cancels an open approval. Returns `false` when the approval is not `open`.
pub async fn cancel(conn: &mut PgConnection, id: &str) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE approvals
        SET state = 'canceled', resolved_at = now(), updated_at = now()
        WHERE id = $1 AND state = 'open'
        "#,
        id
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Lists the open approvals of one workflow run.
pub async fn list_open_by_run(
    conn: &mut PgConnection,
    workflow_run_id: &str,
) -> Result<Vec<ApprovalRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, project, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, expires_at, created_at, updated_at,
               resolved_at
        FROM approvals
        WHERE workflow_run_id = $1 AND state = 'open'
        ORDER BY id
        "#,
        workflow_run_id
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| approval_row!(row)).collect()
}

/// Reserves the approval's next CloudEvent sequence (§12.1).
///
/// One UPDATE in the caller's transaction, so concurrent emitters never share
/// a number.
pub async fn next_sequence(conn: &mut PgConnection, id: &str) -> Result<i64> {
    sqlx::query_scalar!(
        r#"UPDATE approvals SET next_sequence = next_sequence + 1 WHERE id = $1
           RETURNING next_sequence - 1 AS "sequence!""#,
        id
    )
    .fetch_optional(conn)
    .await?
    .ok_or_else(|| StoreError::NotFound {
        entity: "approval",
        id: id.to_owned(),
    })
}
