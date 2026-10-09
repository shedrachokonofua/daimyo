//! Queries over the `human_tasks` table (§11.4, W2).
//!
//! A `humanTask` step creates one open task; resolving it completes the step.
//! Resolution validates the form schema and the decision, and requires
//! `humantask::resolve` — that check lives in the workflow engine, which
//! calls [`resolve`] once it passes.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// The lifecycle of a human task (§11.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum HumanTaskState {
    /// Awaiting resolution.
    Open,
    /// Resolved with a decision.
    Resolved,
    /// The step timeout passed before resolution.
    Expired,
    /// The workflow run was cancelled.
    Canceled,
}

impl HumanTaskState {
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

impl std::fmt::Display for HumanTaskState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for HumanTaskState {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "open" => Ok(Self::Open),
            "resolved" => Ok(Self::Resolved),
            "expired" => Ok(Self::Expired),
            "canceled" => Ok(Self::Canceled),
            other => Err(format!("unknown human task state {other:?}")),
        }
    }
}

/// A human task row.
#[derive(Clone, Debug, PartialEq)]
pub struct HumanTaskRow {
    /// Task id, a 26-character ULID.
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// Project the workflow belongs to.
    pub project: String,
    /// The workflow run waiting on this task.
    pub workflow_run_id: String,
    /// Dotted path of the `humanTask` step (W2).
    pub step_path: String,
    /// The evaluated title.
    pub title: String,
    /// The evaluated description, if any.
    pub description: Option<String>,
    /// Users and groups that may resolve the task.
    pub assignees: Vec<String>,
    /// JSON Schema form the resolution values validate against.
    pub form: Value,
    /// Allowed decision strings.
    pub decisions: Vec<String>,
    /// Current state.
    pub state: HumanTaskState,
    /// The decision, once resolved.
    pub decision: Option<String>,
    /// The resolution values, once resolved.
    pub values: Option<Value>,
    /// `sub` of the principal that resolved the task.
    pub resolved_by: Option<String>,
    /// When the task expires, from the step timeout.
    pub expires_at: Option<DateTime<Utc>>,
    /// When the task was created.
    pub created_at: DateTime<Utc>,
    /// When the row was last written.
    pub updated_at: DateTime<Utc>,
    /// When the task left the `open` state.
    pub resolved_at: Option<DateTime<Utc>>,
}

/// Maps a `human_tasks` row returned by any query below.
macro_rules! human_task_row {
    ($row:expr) => {{
        let row = $row;
        Ok::<_, crate::error::StoreError>(HumanTaskRow {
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
            state: crate::store::parse_enum("human task state", &row.state)?,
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

/// The values of a human task that are written on insert.
#[derive(Clone, Debug, PartialEq)]
pub struct NewHumanTask {
    /// Task id.
    pub id: String,
    /// Owning org.
    pub org: String,
    /// Project the workflow belongs to.
    pub project: String,
    /// The workflow run waiting on this task.
    pub workflow_run_id: String,
    /// Dotted path of the `humanTask` step (W2).
    pub step_path: String,
    /// The evaluated title.
    pub title: String,
    /// The evaluated description, if any.
    pub description: Option<String>,
    /// Users and groups that may resolve the task.
    pub assignees: Vec<String>,
    /// JSON Schema form the resolution values validate against.
    pub form: Value,
    /// Allowed decision strings.
    pub decisions: Vec<String>,
    /// When the task expires, from the step timeout.
    pub expires_at: Option<DateTime<Utc>>,
}

/// Inserts a human task in the `open` state.
pub async fn insert(conn: &mut PgConnection, task: &NewHumanTask) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO human_tasks (
            id, org_id, project, workflow_run_id, step_path, title,
            description, assignees, form, decisions, state, expires_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'open', $11)
        "#,
        task.id,
        task.org,
        task.project,
        task.workflow_run_id,
        task.step_path,
        task.title,
        task.description,
        &task.assignees,
        task.form,
        &task.decisions,
        task.expires_at
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one human task.
pub async fn get(conn: &mut PgConnection, id: &str) -> Result<Option<HumanTaskRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, project, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, expires_at, created_at, updated_at,
               resolved_at
        FROM human_tasks
        WHERE id = $1
        "#,
        id
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| human_task_row!(row)).transpose()
}

/// Lists open tasks assigned to `assignee` (a user `sub` or `group:<id>`),
/// newest first.
pub async fn list_open_by_assignee(
    conn: &mut PgConnection,
    assignee: &str,
) -> Result<Vec<HumanTaskRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, project, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, expires_at, created_at, updated_at,
               resolved_at
        FROM human_tasks
        WHERE state = 'open' AND $1::text = ANY(assignees)
        ORDER BY id DESC
        "#,
        assignee
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| human_task_row!(row)).collect()
}

/// Resolves an open task with `decision` and `values`, recording who
/// resolved it.
///
/// Returns `false` when the task is not `open`, so a racing resolution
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
        UPDATE human_tasks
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

/// Expires an open task whose step timeout passed (§11.4).
///
/// Returns `false` when the task is not `open`.
pub async fn expire(conn: &mut PgConnection, id: &str) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE human_tasks
        SET state = 'expired', resolved_at = now(), updated_at = now()
        WHERE id = $1 AND state = 'open'
        "#,
        id
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Claims one open task for update (`FOR UPDATE SKIP LOCKED`), so two
/// resolvers never decide the same task concurrently.
pub async fn claim_open(conn: &mut PgConnection, id: &str) -> Result<Option<HumanTaskRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, project, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, expires_at, created_at, updated_at,
               resolved_at
        FROM human_tasks
        WHERE id = $1 AND state = 'open'
        FOR UPDATE SKIP LOCKED
        "#,
        id
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| human_task_row!(row)).transpose()
}

/// Lists open tasks of an org, optionally restricted to one assignee, newest
/// first and paginated by keyset on the task id.
pub async fn list_open(
    conn: &mut PgConnection,
    org_id: &str,
    assignee: Option<&str>,
    cursor: Option<&str>,
    limit: i64,
) -> Result<Vec<HumanTaskRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, project, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, expires_at, created_at, updated_at,
               resolved_at
        FROM human_tasks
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
    rows.into_iter().map(|row| human_task_row!(row)).collect()
}

/// Cancels an open task. Returns `false` when the task is not `open`.
pub async fn cancel(conn: &mut PgConnection, id: &str) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE human_tasks
        SET state = 'canceled', resolved_at = now(), updated_at = now()
        WHERE id = $1 AND state = 'open'
        "#,
        id
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Lists the open tasks of one workflow run.
pub async fn list_open_by_run(
    conn: &mut PgConnection,
    workflow_run_id: &str,
) -> Result<Vec<HumanTaskRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, project, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, expires_at, created_at, updated_at,
               resolved_at
        FROM human_tasks
        WHERE workflow_run_id = $1 AND state = 'open'
        ORDER BY id
        "#,
        workflow_run_id
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| human_task_row!(row)).collect()
}
