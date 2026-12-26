//! Queries over the `approvals` table (§11.4, W2, §9.4).
//!
//! A `approval` step creates one open approval; resolving it completes the step.
//! Resolution validates the form schema and the decision, and requires
//! `approval::resolve` — that check lives in the workflow engine, which
//! calls [`resolve`] once it passes.
//!
//! A tool permission policy's `ask` decision parks one tool call on the same
//! table (§9.4): `kind = 'tool'` rows carry the parked call (task, session,
//! mcp server, tool, redacted arguments) instead of a workflow run and step,
//! and are created, polled, resolved and swept through the dedicated
//! functions below. Both kinds share the listing and event paths.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::{Result, StoreError};
use crate::jsonb;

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

/// What an approval parks (§9.4, §11.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ApprovalKind {
    /// A workflow `approval` step (§11.1).
    Workflow,
    /// A tool call parked by a tool permission policy (§9.4).
    Tool,
    /// A machine's `requestApproval` (INV-APPROVAL-1): its end reaches the
    /// machine as `approvalResolved` (`crate::machine_approvals`).
    Machine,
}

impl ApprovalKind {
    /// The text stored in the `kind` column.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Workflow => "workflow",
            Self::Tool => "tool",
            Self::Machine => "machine",
        }
    }
}

impl std::fmt::Display for ApprovalKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ApprovalKind {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "workflow" => Ok(Self::Workflow),
            "tool" => Ok(Self::Tool),
            "machine" => Ok(Self::Machine),
            other => Err(format!("unknown approval kind {other:?}")),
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
    /// What the approval parks (§9.4).
    pub kind: ApprovalKind,
    /// The workflow run waiting on this approval; empty for tool approvals.
    pub workflow_run_id: String,
    /// Dotted path of the `approval` step (W2); empty for tool approvals.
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
    /// The note a tool approval's `deny` carries, returned to the agent (§9.4).
    pub note: Option<String>,
    /// `session` when a tool approval was resolved `allow_session` (§9.4).
    pub scope: Option<String>,
    /// The task whose tool call is parked; tool approvals only.
    pub task_id: Option<String>,
    /// The session the parked call belongs to, for session turns.
    pub session_id: Option<String>,
    /// The mcp grant whose tool is parked; `None` for a harness built-in.
    pub server: Option<String>,
    /// The tool name the parked call names.
    pub tool: Option<String>,
    /// The parked call's arguments, secrets redacted (§9.4).
    pub arguments: Option<Value>,
    /// Session job that opened this approval. Null for a foreground call.
    pub job_id: Option<String>,
    /// Runtime generation of [`Self::job_id`]. Null when `job_id` is null.
    pub job_generation: Option<String>,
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
            kind: crate::store::parse_enum("approval kind", &row.kind)?,
            workflow_run_id: row.workflow_run_id.unwrap_or_default(),
            step_path: row.step_path.unwrap_or_default(),
            title: row.title,
            description: row.description,
            assignees: row.assignees,
            form: row.form,
            decisions: row.decisions,
            state: crate::store::parse_enum("approval state", &row.state)?,
            decision: row.decision,
            values: row.values,
            resolved_by: row.resolved_by,
            note: row.note,
            scope: row.scope,
            task_id: row.task_id,
            session_id: row.session_id,
            server: row.server,
            tool: row.tool,
            arguments: row.arguments,
            job_id: row.job_id,
            job_generation: row.job_generation,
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
    let title = jsonb::text(&approval.title);
    let description = jsonb::text_opt(approval.description.as_deref());
    let assignees = jsonb::texts(&approval.assignees);
    let form = jsonb::value(&approval.form)?;
    let decisions = jsonb::texts(&approval.decisions);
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
        title.as_ref(),
        description.as_deref(),
        assignees.as_ref(),
        form.as_ref(),
        decisions.as_ref(),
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
        SELECT id, org_id, project, kind, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, note, scope, task_id, session_id, server,
               tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at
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
        SELECT id, org_id, project, kind, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, note, scope, task_id, session_id, server,
               tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at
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
    let decision = jsonb::text(decision);
    let values = jsonb::value(values)?;
    let result = sqlx::query!(
        r#"
        UPDATE approvals
        SET state = 'resolved', decision = $2::text, values = $3::jsonb,
            resolved_by = $4::text, resolved_at = now(), updated_at = now()
        WHERE id = $1 AND state = 'open'
        "#,
        id,
        decision.as_ref(),
        values.as_ref(),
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
        SELECT id, org_id, project, kind, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, note, scope, task_id, session_id, server,
               tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at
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
        SELECT id, org_id, project, kind, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, note, scope, task_id, session_id, server,
               tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at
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

/// Candidates for the default inbox. An unassigned approval belongs to
/// its swarm's readers. The caller must check SwarmRead for those rows.
pub async fn inbox(
    conn: &mut PgConnection,
    org: &str,
    assignees: &[String],
    include_unassigned: bool,
    cursor: Option<&str>,
    limit: i64,
) -> Result<Vec<(ApprovalRow, Option<String>)>> {
    use sqlx::Row;
    let rows = sqlx::query(
        "SELECT a.* FROM approvals a
         WHERE a.org_id=$1 AND a.state='open'
           AND (a.assignees && $2::text[] OR ($3 AND cardinality(a.assignees)=0 AND a.swarm_id IS NOT NULL))
           AND ($4::text IS NULL OR a.id < $4) ORDER BY a.id DESC LIMIT $5",
    ).bind(org).bind(assignees).bind(include_unassigned).bind(cursor).bind(limit)
        .fetch_all(conn).await?;
    rows.iter()
        .map(|row| Ok((decode_dynamic_approval(row)?, row.try_get("swarm_id")?)))
        .collect()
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
        SELECT id, org_id, project, kind, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, note, scope, task_id, session_id, server,
               tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at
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

/// Decodes one `approvals` row from a dynamic `PgRow`.
pub(crate) fn decode_dynamic_approval(row: &sqlx::postgres::PgRow) -> Result<ApprovalRow> {
    use sqlx::Row;
    let kind: String = row.try_get("kind")?;
    let state: String = row.try_get("state")?;
    let workflow_run_id: Option<String> = row.try_get("workflow_run_id")?;
    let step_path: Option<String> = row.try_get("step_path")?;
    Ok(ApprovalRow {
        id: row.try_get("id")?,
        org_id: row.try_get("org_id")?,
        project: row.try_get("project")?,
        kind: crate::store::parse_enum("approval kind", &kind)?,
        workflow_run_id: workflow_run_id.unwrap_or_default(),
        step_path: step_path.unwrap_or_default(),
        title: row.try_get("title")?,
        description: row.try_get("description")?,
        assignees: row.try_get("assignees")?,
        form: row.try_get("form")?,
        decisions: row.try_get("decisions")?,
        state: crate::store::parse_enum("approval state", &state)?,
        decision: row.try_get("decision")?,
        values: row.try_get("values")?,
        resolved_by: row.try_get("resolved_by")?,
        note: row.try_get("note")?,
        scope: row.try_get("scope")?,
        task_id: row.try_get("task_id")?,
        session_id: row.try_get("session_id")?,
        server: row.try_get("server")?,
        tool: row.try_get("tool")?,
        arguments: row.try_get("arguments")?,
        job_id: row.try_get("job_id")?,
        job_generation: row.try_get("job_generation")?,
        expires_at: row.try_get("expires_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        resolved_at: row.try_get("resolved_at")?,
    })
}

/// Lists the open tool approvals parked on one task, oldest first.
pub async fn list_open_by_task(conn: &mut PgConnection, task_id: &str) -> Result<Vec<ApprovalRow>> {
    let rows = sqlx::query(
        "SELECT id, org_id, project, kind, workflow_run_id, step_path, title, \
                description, assignees, form, decisions, state, decision, \
                values, resolved_by, note, scope, task_id, session_id, server, \
                tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at \
         FROM approvals \
         WHERE task_id = $1 AND state = 'open' \
         ORDER BY id ASC",
    )
    .bind(task_id)
    .fetch_all(conn)
    .await?;
    rows.iter().map(decode_dynamic_approval).collect()
}

/// Fetches multiple approvals by id.
pub async fn get_many(conn: &mut PgConnection, ids: &[String]) -> Result<Vec<ApprovalRow>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT id, org_id, project, kind, workflow_run_id, step_path, title, \
                description, assignees, form, decisions, state, decision, \
                values, resolved_by, note, scope, task_id, session_id, server, \
                tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at \
         FROM approvals \
         WHERE id = ANY($1::text[])",
    )
    .bind(ids)
    .fetch_all(conn)
    .await?;
    rows.iter().map(decode_dynamic_approval).collect()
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

/// The values of a tool approval that are written on insert (§9.4).
#[derive(Clone, Debug, PartialEq)]
pub struct NewToolApproval {
    /// Approval id.
    pub id: String,
    /// Owning org.
    pub org: String,
    /// Project the agent belongs to.
    pub project: String,
    /// The task whose tool call is parked.
    pub task_id: String,
    /// The session the parked call belongs to, for session turns.
    pub session_id: Option<String>,
    /// The mcp grant whose tool is parked; `None` for a harness built-in.
    pub server: Option<String>,
    /// The tool name the parked call names.
    pub tool: String,
    /// The parked call's arguments, secrets redacted (§9.4).
    pub arguments: Value,
    /// The title the approval listings show.
    pub title: String,
    /// Users and groups that may resolve the approval.
    pub assignees: Vec<String>,
    /// The allowed decisions (`allow_once`, `allow_session`, `deny`).
    pub decisions: Vec<String>,
    /// When the approval denies itself: `now + approvalTimeout` (§9.4).
    pub expires_at: DateTime<Utc>,
    /// Live session job that opened the call. Null for a foreground call.
    pub job_id: Option<String>,
    /// Runtime generation of [`Self::job_id`].
    pub job_generation: Option<String>,
}

/// Inserts a tool approval in the `open` state (§9.4).
pub async fn insert_tool(conn: &mut PgConnection, approval: &NewToolApproval) -> Result<()> {
    let server = jsonb::text_opt(approval.server.as_deref());
    let tool = jsonb::text(&approval.tool);
    let arguments = jsonb::value(&approval.arguments)?;
    let title = jsonb::text(&approval.title);
    let assignees = jsonb::texts(&approval.assignees);
    let decisions = jsonb::texts(&approval.decisions);
    sqlx::query!(
        r#"
        INSERT INTO approvals (
            id, org_id, project, kind, task_id, session_id, server, tool,
            arguments, title, assignees, decisions, state, expires_at,
            job_id, job_generation
        )
        VALUES ($1, $2, $3, 'tool', $4, $5, $6, $7, $8, $9, $10, $11, 'open', $12, $13, $14)
        "#,
        approval.id,
        approval.org,
        approval.project,
        approval.task_id,
        approval.session_id,
        server.as_deref(),
        tool.as_ref(),
        arguments.as_ref(),
        title.as_ref(),
        assignees.as_ref(),
        decisions.as_ref(),
        approval.expires_at,
        approval.job_id,
        approval.job_generation
    )
    .execute(&mut *conn)
    .await?;
    // A turn that waits for a person leaves its place to another.
    crate::log_wake::notify_work(conn, crate::lease_groups::WAKE_TOPIC).await
}

/// The prior `allow_session` resolution that lets `tool` run without asking
/// again (§9.4): one for the parked call's session, or for the task itself
/// when the call is not a session turn.
pub async fn find_session_allow(
    conn: &mut PgConnection,
    task_id: &str,
    session_id: Option<&str>,
    server: Option<&str>,
    tool: &str,
) -> Result<Option<ApprovalRow>> {
    let server = jsonb::text_opt(server);
    let tool = jsonb::text(tool);
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, project, kind, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, note, scope, task_id, session_id, server,
               tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at
        FROM approvals
        WHERE kind = 'tool' AND state = 'resolved' AND scope = 'session'
          AND decision = 'allow_session'
          AND tool = $1
          AND server IS NOT DISTINCT FROM $2
          AND (task_id = $3 OR (session_id IS NOT NULL AND session_id = $4))
        ORDER BY resolved_at DESC
        LIMIT 1
        "#,
        tool.as_ref(),
        server.as_deref(),
        task_id,
        session_id
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| approval_row!(row)).transpose()
}

/// Resolves an open tool approval (§9.4): `allow_once`, `allow_session`
/// (which also records the session scope later calls match) or `deny` with
/// an optional note the agent sees.
///
/// Returns `false` when the approval is not an open tool approval, so a
/// racing resolution cannot double-apply.
pub async fn resolve_tool(
    conn: &mut PgConnection,
    id: &str,
    decision: &str,
    note: Option<&str>,
    resolved_by: &str,
) -> Result<bool> {
    let note = jsonb::text_opt(note);
    let result = sqlx::query!(
        r#"
        UPDATE approvals
        SET state = 'resolved', decision = $2::text, note = $3::text,
            resolved_by = $4::text,
            scope = CASE WHEN $2::text = 'allow_session' THEN 'session' ELSE NULL END,
            resolved_at = now(), updated_at = now()
        WHERE id = $1 AND state = 'open' AND kind = 'tool'
        "#,
        id,
        decision,
        note.as_deref(),
        resolved_by
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Expires the open tool approvals past `expires_at` (§9.4), returning the
/// rows the caller emits `daimyo.approval.v1` events for.
pub async fn expire_open_tool(
    conn: &mut PgConnection,
    now: DateTime<Utc>,
) -> Result<Vec<ApprovalRow>> {
    let rows = sqlx::query!(
        r#"
        WITH expired AS (
            UPDATE approvals
            SET state = 'expired', resolved_at = now(), updated_at = now()
            WHERE kind = 'tool' AND state = 'open'
              AND expires_at IS NOT NULL AND expires_at <= $1
            RETURNING id
        )
        SELECT id, org_id, project, kind, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, note, scope, task_id, session_id, server,
               tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at
        FROM approvals
        WHERE id IN (SELECT id FROM expired)
        "#,
        now
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| approval_row!(row)).collect()
}

/// Cancels the open tool approvals of tasks that ended (§9.4): the parked
/// call died with the pod, so nobody is waiting on them any more. Returns
/// the rows the caller emits events for.
///
/// An approval linked to a session job is left open. The origin turn ending
/// does not end that job; [`cancel_for_ended_jobs`] cancels it when the job
/// stops, is lost, or its session closes.
pub async fn cancel_for_ended_tasks(conn: &mut PgConnection) -> Result<Vec<ApprovalRow>> {
    let rows = sqlx::query!(
        r#"
        WITH canceled AS (
            UPDATE approvals
            SET state = 'canceled', resolved_at = now(), updated_at = now()
            WHERE kind = 'tool' AND state = 'open'
              AND job_id IS NULL
              AND task_id IN (
                  SELECT id FROM tasks
                  WHERE state IN ('succeeded', 'needs_review', 'failed',
                                  'canceled', 'timed_out', 'lost', 'rejected')
              )
            RETURNING id
        )
        SELECT id, org_id, project, kind, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, note, scope, task_id, session_id, server,
               tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at
        FROM approvals
        WHERE id IN (SELECT id FROM canceled)
        "#
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| approval_row!(row)).collect()
}
/// The origin task of a live background job (§11a.9).
///
/// Resolves only a nonterminal job of this session whose generation and
/// native id match. A terminal, unknown, or other-generation job is `None`.
/// The caller must not substitute a later running turn.
pub async fn live_job_origin(
    conn: &mut PgConnection,
    session: &str,
    generation: &str,
    native_id: &str,
) -> Result<Option<String>> {
    let origin = sqlx::query_scalar!(
        r#"SELECT origin_task FROM session_jobs
           WHERE session_id = $1 AND generation = $2 AND native_id = $3
             AND state IN ('running', 'stopping')"#,
        session,
        generation,
        native_id
    )
    .fetch_optional(conn)
    .await?;
    Ok(origin)
}

/// Cancels open tool approvals owned by `job` (§11a.9).
///
/// Used when that job stops, is lost, or its session closes. Returns the
/// rows the caller emits events for.
pub async fn cancel_for_job(conn: &mut PgConnection, job_id: &str) -> Result<Vec<ApprovalRow>> {
    let rows = sqlx::query!(
        r#"
        WITH canceled AS (
            UPDATE approvals
            SET state = 'canceled', resolved_at = now(), updated_at = now()
            WHERE kind = 'tool' AND state = 'open' AND job_id = $1
            RETURNING id
        )
        SELECT id, org_id, project, kind, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, note, scope, task_id, session_id, server,
               tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at
        FROM approvals
        WHERE id IN (SELECT id FROM canceled)
        "#,
        job_id
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| approval_row!(row)).collect()
}

/// Cancels open tool approvals whose background job is no longer live.
///
/// A job stays live while it is `running` or `stopping` and its session is
/// not closed. Terminal state, a missing row, a generation mismatch, or a
/// closed session cancels the approval. `stopping` does not.
pub async fn cancel_for_ended_jobs(conn: &mut PgConnection) -> Result<Vec<ApprovalRow>> {
    let rows = sqlx::query!(
        r#"
        WITH canceled AS (
            UPDATE approvals AS approval
            SET state = 'canceled', resolved_at = now(), updated_at = now()
            WHERE approval.kind = 'tool' AND approval.state = 'open'
              AND approval.job_id IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1
                  FROM session_jobs AS job
                  JOIN sessions AS session ON session.id = job.session_id
                  WHERE job.id = approval.job_id
                    AND job.generation = approval.job_generation
                    AND job.state IN ('running', 'stopping')
                    AND session.state <> 'closed'
              )
            RETURNING approval.id
        )
        SELECT id, org_id, project, kind, workflow_run_id, step_path, title,
               description, assignees, form, decisions, state, decision,
               values, resolved_by, note, scope, task_id, session_id, server,
               tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at
        FROM approvals
        WHERE id IN (SELECT id FROM canceled)
        "#
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| approval_row!(row)).collect()
}

/// Associates a tool approval with the runtime swarm its session belongs to (SPEC-0005).
pub async fn set_swarm_id(
    conn: &mut PgConnection,
    id: &str,
    swarm_id: &daimyo_types::ids::SwarmId,
) -> Result<()> {
    sqlx::query!(
        "UPDATE approvals SET swarm_id = $2, updated_at = now() WHERE id = $1",
        id,
        swarm_id.as_str()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads the `swarm_id` associated with an approval, if any (SPEC-0005).
pub async fn swarm_id_of(conn: &mut PgConnection, id: &str) -> Result<Option<String>> {
    let swarm = sqlx::query_scalar!("SELECT swarm_id FROM approvals WHERE id = $1", id)
        .fetch_optional(conn)
        .await?;
    Ok(swarm.flatten())
}

/// Lists approvals belonging to `swarm` (newest first), optionally restricted to `state`.
pub async fn list_by_swarm(
    conn: &mut PgConnection,
    swarm_id: &daimyo_types::ids::SwarmId,
    state: Option<ApprovalState>,
) -> Result<Vec<ApprovalRow>> {
    let rows = sqlx::query(
        "SELECT id, org_id, project, kind, workflow_run_id, step_path, title, \
                description, assignees, form, decisions, state, decision, \
                values, resolved_by, note, scope, task_id, session_id, server, \
                tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at \
         FROM approvals \
         WHERE swarm_id = $1 AND ($2::text IS NULL OR state = $2) \
         ORDER BY id DESC",
    )
    .bind(swarm_id.as_str())
    .bind(state.map(|s| s.as_str()))
    .fetch_all(conn)
    .await?;
    rows.iter().map(decode_dynamic_approval).collect()
}

/// Cancels all open tool approvals belonging to `swarm` during atomic swarm close (SPEC-0005).
pub async fn cancel_open_by_swarm(
    conn: &mut PgConnection,
    swarm_id: &daimyo_types::ids::SwarmId,
) -> Result<Vec<ApprovalRow>> {
    let rows = sqlx::query(
        "WITH canceled AS ( \
             UPDATE approvals \
             SET state = 'canceled', resolved_at = now(), updated_at = now() \
             WHERE swarm_id = $1 AND state = 'open' AND kind <> 'machine' \
             RETURNING id \
         ) \
         SELECT id, org_id, project, kind, workflow_run_id, step_path, title, \
                description, assignees, form, decisions, state, decision, \
                values, resolved_by, note, scope, task_id, session_id, server, \
                tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, resolved_at \
         FROM approvals \
         WHERE id IN (SELECT id FROM canceled)",
    )
    .bind(swarm_id.as_str())
    .fetch_all(conn)
    .await?;
    rows.iter().map(decode_dynamic_approval).collect()
}
