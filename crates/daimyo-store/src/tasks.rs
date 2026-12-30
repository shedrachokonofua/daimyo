//! Queries over the `tasks` table (§8).
//!
//! [`transition`] is the only way a task's state changes: one conditional
//! `UPDATE` that also appends the task event and the outbox row in the caller's
//! transaction (§8.1).

use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::Row;
use sqlx::postgres::PgConnection;

use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::principal::task_sub;
use daimyo_types::task::{FailureReason, TaskState, timeout_message};

use crate::error::{Result, StoreError};
use crate::jsonb;
use crate::store::{parse_enum, parse_id};

/// The states a task can be in without being terminal (§8.1).
pub const ACTIVE_STATES: [TaskState; 5] = [
    TaskState::Pending,
    TaskState::Admitted,
    TaskState::Starting,
    TaskState::Running,
    TaskState::Canceling,
];

/// Maps a `tasks` row returned by any query below into a [`TaskRow`], parsing the
/// state and failure-reason text columns.
#[macro_export]
macro_rules! task_row {
    ($row:expr) => {{
        let row = $row;
        Ok::<_, StoreError>(TaskRow {
            id: row.id,
            org_id: row.org_id,
            project: row.project,
            agent: row.agent,
            operation: row.operation,
            revision: row.revision,
            state: parse_enum("task state", &row.state)?,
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
            a2a_task_id: row.a2a_task_id,
            failure_message: row.failure_message,
            files: row.files,
            resumes_used: row.resumes_used,
            outcome: row.outcome,
            endpoint: row.endpoint,
            config_version: row.config_version,
            fingerprint: row.fingerprint,
            turn: row.turn,
            parent_turn: row.parent_turn,
            superseded_at: row.superseded_at,
            superseded_by: row.superseded_by.clone(),
            background_call: row.background_call,
            model: row.model,
            reasoning_effort: row.reasoning_effort,
        })
    }};
}

/// A task row.
#[derive(Clone, Debug, PartialEq)]
pub struct TaskRow {
    /// Task id, a 26-character ULID.
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// Project the agent belongs to.
    pub project: String,
    /// Agent executing the task.
    pub agent: String,
    /// Operation being executed.
    pub operation: String,
    /// Pinned revision.
    pub revision: String,
    /// Current state.
    pub state: TaskState,
    /// Why the task failed, when it did.
    pub failure_reason: Option<FailureReason>,
    /// The validated task input.
    pub input: Value,
    /// The agent's result, once succeeded.
    pub result: Option<Value>,
    /// The agent's blocked report, once `needs_review`.
    pub blocked: Option<Value>,
    /// How the task was started.
    pub trigger: Value,
    /// `sub` of the principal that started the task.
    pub principal: String,
    /// Delegation chain, when the caller acted for someone else.
    pub act: Option<Value>,
    /// When the task must be finished by.
    pub deadline: DateTime<Utc>,
    /// Replica currently supervising the task.
    pub lease_owner: Option<String>,
    /// When the current lease expires.
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// Backend-specific handle for standalone tasks. Session turns instead
    /// store their supervisor's persisted delivery context in this field.
    pub backend_handle: Option<Value>,
    /// Session the task belongs to (v2, D18).
    pub session_id: Option<String>,
    /// When the task was created.
    pub created_at: DateTime<Utc>,
    /// When the task row was last written.
    pub updated_at: DateTime<Utc>,
    /// When the task reached a terminal state.
    pub ended_at: Option<DateTime<Utc>>,
    /// Next event sequence to hand out.
    pub next_sequence: i64,
    /// The agent-side A2A task id, once the stream was acknowledged (§8.5).
    pub a2a_task_id: Option<String>,
    /// Why the task failed, in the words of the agent or the launcher (§8.6).
    pub failure_message: Option<String>,
    /// File inputs copied into `/workspace/inputs` before the agent starts
    /// (§11c.2). Empty when the task has none.
    pub files: Value,
    /// How many times a durable task was relaunched from its journal (§8.7).
    pub resumes_used: i32,
    /// The outcome the task carries, as admitted (§6.4); absent for a task
    /// that is not graded.
    pub outcome: Option<Value>,
    /// The endpoint the task was admitted on (§6.3); `None` when no endpoint
    /// admitted it, or the task predates the column.
    pub endpoint: Option<String>,
    /// The bundle version the task's revision was compiled from; `0` without
    /// a bundle.
    pub config_version: i64,
    /// The pinned revision's fingerprint, its content hash (§15.1); `None`
    /// for a task that predates the column without a readable revision.
    pub fingerprint: Option<String>,
    /// The stored turn number (§11a.7); `None` for a task that is not a
    /// session turn.
    pub turn: Option<i32>,
    /// The active turn this one follows (§11a.7); `None` for a session's
    /// first turn and for a task that is not a session turn.
    pub parent_turn: Option<i32>,
    /// When a rewind dropped this turn (§11a.7); `None` while it is active.
    pub superseded_at: Option<chrono::DateTime<chrono::Utc>>,
    /// The session-log event id of the rewind that dropped this turn.
    pub superseded_by: Option<String>,
    /// Whether the task is a background agent call: a child of a session turn
    /// that outlives the turn and is delivered later as a session job.
    pub background_call: bool,
    /// Optional per-task model override admitted against the revision's model grants.
    pub model: Option<String>,
    /// Optional per-task reasoning effort override admitted against the revision's harness.
    pub reasoning_effort: Option<String>,
}

impl TaskRow {
    /// The task id as a typed [`TaskId`].
    pub fn task_id(&self) -> Result<TaskId> {
        parse_id("task", self.id.clone())
    }

    /// The owning org as a typed [`OrgName`].
    pub fn org(&self) -> Result<OrgName> {
        parse_id("org", self.org_id.clone())
    }
}

/// The values of a task that are written on insert.
#[derive(Clone, Debug, PartialEq)]
pub struct NewTask {
    /// Task id.
    pub id: TaskId,
    /// Owning org.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent executing the task.
    pub agent: AgentName,
    /// Operation being executed.
    pub operation: OperationName,
    /// Pinned revision.
    pub revision: RevisionId,
    /// Initial state (`pending` or `rejected`).
    pub state: TaskState,
    /// The validated task input.
    pub input: Value,
    /// How the task was started.
    pub trigger: Value,
    /// `sub` of the principal that started the task.
    pub principal: String,
    /// Delegation chain, when the caller acted for someone else.
    pub act: Option<Value>,
    /// When the task must be finished by.
    pub deadline: DateTime<Utc>,
    /// Session the task belongs to (v2, D18).
    pub session_id: Option<String>,
    /// File inputs for `/workspace/inputs` (§11c.2); empty when none.
    pub files: Value,
    /// The outcome the task carries (§6.4), when the caller asked for one.
    pub outcome: Option<Value>,
    /// The endpoint the task was admitted on (§6.3); `None` when no endpoint
    /// admitted it (session turns pin their session's revision).
    pub endpoint: Option<String>,
    /// The bundle version the task's revision was compiled from; `0` without
    /// a bundle.
    pub config_version: i64,
    /// The pinned revision's fingerprint, its content hash (§15.1).
    pub fingerprint: Option<String>,
    /// The stored turn number (§11a.7); `None` until the session hands one
    /// out, and for a task that is not a session turn.
    pub turn: Option<i32>,
    /// The active turn this one follows (§11a.7).
    pub parent_turn: Option<i32>,
    /// Whether the task is a background agent call (§11a.9): exempt from its
    /// parent turn's cancel cascade, and settled into a session job when it
    /// ends.
    pub background_call: bool,
    /// Optional per-task model override admitted against the revision's model grants.
    pub model: Option<String>,
    /// Optional per-task reasoning effort override admitted against the revision's harness.
    pub reasoning_effort: Option<String>,
}

/// The optional columns a transition may set.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TaskPatch {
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
    /// Sets `failure_message`.
    pub failure_message: Option<String>,
    /// Stamps `ended_at`, i.e. the task reached a terminal state.
    pub ended: bool,
}

/// The result of a successful [`transition`].
#[derive(Clone, Debug, PartialEq)]
pub struct Transitioned {
    /// The task row after the transition.
    pub task: TaskRow,
    /// The sequence number assigned to `event`.
    pub sequence: i64,
    /// Calls the transition's cascade flagged that have not launched (§8.5).
    /// Each is still `admitted`; the caller settles it to `canceled`.
    pub admitted_calls: Vec<TaskId>,
}

/// Filters for [`list`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TaskFilter<'a> {
    /// Restrict to one org.
    pub org: Option<&'a OrgName>,
    /// Restrict to one project.
    pub project: Option<&'a ProjectName>,
    /// Restrict to one agent.
    pub agent: Option<&'a AgentName>,
    /// Restrict to one state.
    pub state: Option<TaskState>,
    /// Restrict to tasks whose id appears in this set.
    pub ids: Option<&'a [String]>,
    /// Keyset cursor: return tasks with a smaller id.
    pub cursor: Option<&'a str>,
    /// Maximum number of rows.
    pub limit: i64,
}

/// The recorded delegation parent; separate from a session's turn-history link.
pub async fn parent(conn: &mut PgConnection, task: &TaskId) -> Result<Option<TaskId>> {
    Ok(parent_link(conn, task).await?.map(|(id, _)| id))
}

/// The parent link and whether it is an agent-initiated delegation.
pub async fn parent_link(conn: &mut PgConnection, task: &TaskId) -> Result<Option<(TaskId, bool)>> {
    let (parent, agent_call): (Option<String>, bool) =
        sqlx::query_as("SELECT parent_task_id, agent_call FROM tasks WHERE id = $1")
            .bind(task.as_str())
            .fetch_one(conn)
            .await?;
    parent
        .map(|id| parse_id("parent task", id).map(|id| (id, agent_call)))
        .transpose()
}

/// Persisted agent-call counts `(total, concurrent)`; callers lock the parent
/// before count-and-insert (§11a.8).
///
/// `total` is the parent turn's calls, blocking and background. `concurrent`
/// is the parent's own nonterminal blocking calls plus every live background
/// call of the parent's session (§11a.9), however many turns started them.
pub async fn call_counts(conn: &mut PgConnection, parent: &TaskId) -> Result<(i64, i64)> {
    Ok(sqlx::query_as(
        "SELECT \
           (SELECT count(*) FROM tasks WHERE parent_task_id = $1 AND agent_call), \
           (SELECT count(*) FROM tasks \
             WHERE parent_task_id = $1 AND agent_call AND NOT background_call \
               AND state IN ('pending', 'admitted', 'starting', 'running', 'canceling')) \
           + (SELECT count(*) FROM session_jobs \
               WHERE kind = 'agent_call' AND state IN ('running', 'stopping') \
                 AND session_id = (SELECT session_id FROM tasks WHERE id = $1))",
    )
    .bind(parent.as_str())
    .fetch_one(conn)
    .await?)
}

/// Records the authenticated caller's task, in the insertion transaction.
pub async fn set_parent(conn: &mut PgConnection, task: &TaskId, parent: &TaskId) -> Result<()> {
    record_parent(conn, task, parent, true).await
}

/// Records a trusted engine-generated child without consuming agent call limits.
pub async fn set_system_parent(
    conn: &mut PgConnection,
    task: &TaskId,
    parent: &TaskId,
) -> Result<()> {
    record_parent(conn, task, parent, false).await
}

async fn record_parent(
    conn: &mut PgConnection,
    task: &TaskId,
    parent: &TaskId,
    agent_call: bool,
) -> Result<()> {
    sqlx::query("UPDATE tasks SET parent_task_id = $2, agent_call = $3 WHERE id = $1 AND parent_task_id IS NULL")
        .bind(task.as_str()).bind(parent.as_str()).bind(agent_call).execute(&mut *conn).await?;
    // The caller's place counts no more while it waits for this task.
    crate::log_wake::notify_work(conn, crate::lease_groups::WAKE_TOPIC).await
}

/// Lists one parent's children, retaining the ordinary scope and keyset filters.
pub async fn list_children(
    conn: &mut PgConnection,
    parent: &TaskId,
    filter: &TaskFilter<'_>,
) -> Result<Vec<TaskRow>> {
    if let Some(ids) = filter.ids
        && ids.is_empty()
    {
        return Ok(Vec::new());
    }
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM tasks WHERE parent_task_id = $1 \
         AND ($2::text IS NULL OR org_id = $2) AND ($3::text IS NULL OR project = $3) \
         AND ($4::text IS NULL OR agent = $4) AND ($5::text IS NULL OR state = $5) \
         AND ($6::text IS NULL OR id < $6) \
         AND ($8::text[] IS NULL OR id = ANY($8)) ORDER BY id DESC LIMIT $7",
    )
    .bind(parent.as_str())
    .bind(filter.org.map(OrgName::as_str))
    .bind(filter.project.map(ProjectName::as_str))
    .bind(filter.agent.map(AgentName::as_str))
    .bind(filter.state.map(|state| state.to_string()))
    .bind(filter.cursor)
    .bind(filter.limit)
    .bind(filter.ids)
    .fetch_all(&mut *conn)
    .await?;
    list(
        conn,
        &TaskFilter {
            ids: Some(&ids),
            ..*filter
        },
    )
    .await
}

/// Inserts a task row.
pub async fn insert(conn: &mut PgConnection, task: &NewTask) -> Result<()> {
    let input = jsonb::value(&task.input)?;
    let trigger = jsonb::value(&task.trigger)?;
    let act = jsonb::value_opt(task.act.as_ref())?;
    let files = jsonb::value(&task.files)?;
    let outcome = jsonb::value_opt(task.outcome.as_ref())?;
    let model = jsonb::text_opt(task.model.as_deref());
    sqlx::query!(
        r#"
        INSERT INTO tasks (
            id, org_id, project, agent, operation, revision, state,
            input, trigger, principal, act, deadline, session_id, files, outcome, endpoint, config_version, fingerprint, turn, parent_turn, background_call, model, reasoning_effort
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23)
        "#,
        task.id.as_str(),
        task.org.as_str(),
        task.project.as_str(),
        task.agent.as_str(),
        task.operation.as_str(),
        task.revision.as_str(),
        task.state.to_string(),
        input.as_ref(),
        trigger.as_ref(),
        task.principal,
        act.as_deref(),
        task.deadline,
        task.session_id,
        files.as_ref(),
        outcome.as_deref(),
        task.endpoint,
        task.config_version,
        task.fingerprint,
        task.turn,
        task.parent_turn,
        task.background_call,
        model.as_deref(),
        task.reasoning_effort
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one task row.
pub async fn get(conn: &mut PgConnection, task: &TaskId) -> Result<Option<TaskRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, project, agent, operation, revision, state, failure_reason,
               input, result, blocked, trigger, principal, act, deadline, lease_owner,
               lease_expires_at, backend_handle, session_id, created_at, updated_at,
               ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, outcome, endpoint, config_version, fingerprint, turn, parent_turn, superseded_at, superseded_by, background_call, model, reasoning_effort
        FROM tasks
        WHERE id = $1
        "#,
        task.as_str()
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| task_row!(row)).transpose()
}

/// Reads one task row and locks it for the rest of the transaction.
///
/// A terminal transition waits for the lock, so a caller that finds the task
/// non-terminal here commits its work before the task can end.
pub async fn get_for_update(conn: &mut PgConnection, task: &TaskId) -> Result<Option<TaskRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, project, agent, operation, revision, state, failure_reason,
               input, result, blocked, trigger, principal, act, deadline, lease_owner,
               lease_expires_at, backend_handle, session_id, created_at, updated_at,
               ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, outcome, endpoint, config_version, fingerprint, turn, parent_turn, superseded_at, superseded_by, background_call, model, reasoning_effort
        FROM tasks
        WHERE id = $1
        FOR UPDATE
        "#,
        task.as_str()
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| task_row!(row)).transpose()
}

/// Extra fields for the task API, outside the engine's normal working set.
pub struct TaskDetails {
    id: String,
    /// Direct caller.
    pub parent_task_id: Option<String>,
    /// Digest of the effective grants.
    pub effective_grant_digest: Option<String>,
    /// Version of the effective grants.
    pub grant_epoch: i64,
    /// Budget charged by the task.
    pub budget_id: Option<String>,
    /// Label in that budget.
    pub accounting_label: Option<String>,
    /// Operation in that budget.
    pub accounting_operation: Option<String>,
    /// Bound assignment.
    pub assignment_id: Option<String>,
    /// Digest of the pinned inputs.
    pub assignment_digest: Option<String>,
    /// Execution mode.
    pub task_mode: String,
    /// Frozen command, if present.
    pub command_spec: Option<sqlx::types::Json<daimyo_types::command_task::CommandTaskSpec>>,
}

/// Read just the visible page, without fetching grant bodies or pinned files.
pub async fn details(
    conn: &mut PgConnection,
    ids: &[String],
) -> Result<HashMap<String, TaskDetails>> {
    let rows = sqlx::query_as!(
        TaskDetails,
        r#"
        SELECT t.id AS "id!", t.parent_task_id, t.effective_grant_digest, t.grant_epoch AS "grant_epoch!",
               t.budget_id, t.accounting_label, t.accounting_operation, t.assignment_id,
               t.task_mode AS "task_mode!", t.command_spec AS "command_spec?: _",
               p.assignment_digest AS "assignment_digest?"
        FROM tasks t
        LEFT JOIN task_pinned_inputs p ON p.org_id = t.org_id AND p.task_id = t.id
        WHERE t.id = ANY($1)
        "#,
        ids,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(|row| (row.id.clone(), row)).collect())
}

/// Lists tasks newest first, filtered and paginated by keyset on the task id.
pub async fn list(conn: &mut PgConnection, filter: &TaskFilter<'_>) -> Result<Vec<TaskRow>> {
    if let Some(ids) = filter.ids {
        use sqlx::Row;

        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT id, org_id, project, agent, operation, revision, state, failure_reason, \
                    input, result, blocked, trigger, principal, act, deadline, lease_owner, \
                    lease_expires_at, backend_handle, session_id, created_at, updated_at, \
                    ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, \
                    outcome, endpoint, config_version, fingerprint, turn, parent_turn, \
                    superseded_at, superseded_by, background_call, model, reasoning_effort \
             FROM tasks \
             WHERE ($1::text IS NULL OR org_id = $1) \
               AND ($2::text IS NULL OR project = $2) \
               AND ($3::text IS NULL OR agent = $3) \
               AND ($4::text IS NULL OR state = $4) \
               AND ($5::text IS NULL OR id < $5) \
               AND id = ANY($7::text[]) \
             ORDER BY id DESC \
             LIMIT $6",
        )
        .bind(filter.org.map(OrgName::as_str))
        .bind(filter.project.map(ProjectName::as_str))
        .bind(filter.agent.map(AgentName::as_str))
        .bind(filter.state.map(|state| state.to_string()))
        .bind(filter.cursor)
        .bind(filter.limit)
        .bind(ids)
        .fetch_all(conn)
        .await?;
        return rows
            .into_iter()
            .map(|row| {
                let state: String = row.try_get("state")?;
                let failure_reason: Option<String> = row.try_get("failure_reason")?;
                Ok(TaskRow {
                    id: row.try_get("id")?,
                    org_id: row.try_get("org_id")?,
                    project: row.try_get("project")?,
                    agent: row.try_get("agent")?,
                    operation: row.try_get("operation")?,
                    revision: row.try_get("revision")?,
                    state: parse_enum("task state", &state)?,
                    failure_reason: failure_reason
                        .as_deref()
                        .map(|s| parse_enum("failure reason", s))
                        .transpose()?,
                    input: row.try_get("input")?,
                    result: row.try_get("result")?,
                    blocked: row.try_get("blocked")?,
                    trigger: row.try_get("trigger")?,
                    principal: row.try_get("principal")?,
                    act: row.try_get("act")?,
                    deadline: row.try_get("deadline")?,
                    lease_owner: row.try_get("lease_owner")?,
                    lease_expires_at: row.try_get("lease_expires_at")?,
                    backend_handle: row.try_get("backend_handle")?,
                    session_id: row.try_get("session_id")?,
                    created_at: row.try_get("created_at")?,
                    updated_at: row.try_get("updated_at")?,
                    ended_at: row.try_get("ended_at")?,
                    next_sequence: row.try_get("next_sequence")?,
                    a2a_task_id: row.try_get("a2a_task_id")?,
                    failure_message: row.try_get("failure_message")?,
                    files: row.try_get("files")?,
                    resumes_used: row.try_get("resumes_used")?,
                    outcome: row.try_get("outcome")?,
                    endpoint: row.try_get("endpoint")?,
                    config_version: row.try_get("config_version")?,
                    fingerprint: row.try_get("fingerprint")?,
                    turn: row.try_get("turn")?,
                    parent_turn: row.try_get("parent_turn")?,
                    superseded_at: row.try_get("superseded_at")?,
                    superseded_by: row.try_get("superseded_by")?,
                    background_call: row.try_get("background_call")?,
                    model: row.try_get("model")?,
                    reasoning_effort: row.try_get("reasoning_effort")?,
                })
            })
            .collect();
    }
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, project, agent, operation, revision, state, failure_reason,
               input, result, blocked, trigger, principal, act, deadline, lease_owner,
               lease_expires_at, backend_handle, session_id, created_at, updated_at,
               ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, outcome, endpoint, config_version, fingerprint, turn, parent_turn, superseded_at, superseded_by, background_call, model, reasoning_effort
        FROM tasks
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
    rows.into_iter().map(|row| task_row!(row)).collect()
}

/// Moves a task from `from` to `to`, appending `event` to `task_events` and the
/// outbox in the same transaction (§8.1).
///
/// A transition that cancels, times out or loses the task also asks the
/// live tasks it started through a call to cancel, in the same transaction
/// (§7.3, §8.5): see [`cancel_calls`]. A crash between the two cannot skip
/// the cascade.
///
/// A background call that becomes terminal also settles its session job in
/// the same transaction: see [`crate::session_jobs::settle_agent_call`].
///
/// Fails with [`StoreError::StaleState`] when the task is not in `from`, so a
/// racing replica cannot double-apply a transition.
// The signature is fixed by the M1 plan's shared contract.
#[allow(clippy::too_many_arguments)]
pub async fn transition(
    conn: &mut PgConnection,
    task: &TaskId,
    from: TaskState,
    to: TaskState,
    reason: Option<FailureReason>,
    patch: TaskPatch,
    mut event: CloudEvent,
    subject: &str,
) -> Result<Transitioned> {
    // A background call's end settles its session job, which needs the session
    // row lock. Take it before this task's row, the order close and expiry use
    // when they cancel the child, so the two cannot deadlock (§11a.9).
    if to.is_terminal() {
        let session: Option<String> = sqlx::query_scalar(
            "SELECT j.session_id FROM tasks t \
             JOIN session_jobs j ON j.child_task = t.id AND j.kind = 'agent_call' \
             WHERE t.id = $1 AND t.background_call",
        )
        .bind(task.as_str())
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(session) = session {
            crate::sessions::lock_state(&mut *conn, &parse_id("session", session)?).await?;
        }
    }
    let result = jsonb::value_opt(patch.result.as_ref())?;
    let blocked = jsonb::value_opt(patch.blocked.as_ref())?;
    let backend_handle = jsonb::value_opt(patch.backend_handle.as_ref())?;
    let failure_message = jsonb::text_opt(patch.failure_message.as_deref());
    let row = sqlx::query!(
        r#"
        UPDATE tasks
        SET state = $2::text,
            failure_reason = COALESCE($3::text, failure_reason),
            result = COALESCE($4::jsonb, result),
            blocked = COALESCE($5::jsonb, blocked),
            backend_handle = COALESCE($6::jsonb, backend_handle),
            lease_owner = COALESCE($7::text, lease_owner),
            session_id = COALESCE($8::text, session_id),
            failure_message = COALESCE($12::text, failure_message),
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
                  ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, outcome, endpoint, config_version, fingerprint, turn, parent_turn, superseded_at, superseded_by, background_call, model, reasoning_effort,
                  next_sequence - 1 AS "sequence!"
        "#,
        task.as_str(),
        to.to_string(),
        reason.map(|reason| reason.to_string()),
        result.as_deref(),
        blocked.as_deref(),
        backend_handle.as_deref(),
        patch.lease_owner,
        patch.session_id,
        patch.lease_expires_at,
        patch.ended,
        from.to_string(),
        failure_message.as_deref()
    )
    .fetch_optional(&mut *conn)
    .await?;

    let Some(mut row) = row else {
        return Err(StoreError::StaleState);
    };

    // A terminal failure always carries a message (§8.6): the caller's, or the
    // reason's own when the caller gave none. The event carries the same text.
    if to.is_terminal()
        && let Some(reason) = reason
        && row.failure_message.is_none()
    {
        let message = terminal_message(reason, row.deadline, row.created_at);
        sqlx::query!(
            r#"
            UPDATE tasks SET failure_message = $2 WHERE id = $1
            "#,
            task.as_str(),
            message
        )
        .execute(&mut *conn)
        .await?;
        row.failure_message = Some(message);
    }
    if let Some(message) = row.failure_message.as_deref().filter(|_| to.is_terminal()) {
        event.data["message"] = Value::String(message.to_owned());
    }
    // Stream clients need the stored report with the needs_review event.
    if to == TaskState::NeedsReview
        && let Some(blocked) = row.blocked.as_ref()
    {
        event.data["blocked"] = blocked.clone();
    }

    // The event carries the sequence the database assigned, so SSE ids and the
    // outbox row agree (§12.5).
    event.sequence = row.sequence;
    crate::task_events::insert(
        &mut *conn,
        task.as_str(),
        &row.org_id,
        &event,
        Some(subject),
    )
    .await?;
    // The same transaction, so a listener sees the event the moment it commits.
    crate::log_wake::notify_task(&mut *conn, task.as_str()).await?;
    // A session stream follows the session log, and this event lands in it the
    // next time the log is read. Announcing the session here is what makes that
    // read happen: the log is only copied on read, so nothing else would wake it.
    if let Some(session) = row.session_id.as_deref() {
        crate::log_wake::notify_session(&mut *conn, session).await?;
    }

    let sequence = row.sequence;
    let task = task_row!(row)?;
    // A background call's end settles its session job in this transaction, so
    // the job and its completion can never disagree with the child (§11a.9).
    // Boxed: every task transition awaits this function, and an inline
    // settlement future would grow each of their stack frames.
    if to.is_terminal() && task.background_call {
        Box::pin(crate::session_jobs::settle_agent_call(&mut *conn, &task)).await?;
    }
    let admitted_calls = match ends_calls(to, reason) {
        Some(ended) => cancel_calls(&mut *conn, &task, ended).await?,
        None => Vec::new(),
    };
    Ok(Transitioned {
        task,
        sequence,
        admitted_calls,
    })
}

/// The state a task moving to `to` ends its calls for, if the move ends them
/// (§7.3).
///
/// Cancellation, the deadline and a lost instance end the calls; `canceling`
/// already does, naming the state the cancellation ends in. A task that
/// finishes on its own (`succeeded`, `failed`, `needs_review`) leaves its
/// calls to finish too.
fn ends_calls(to: TaskState, reason: Option<FailureReason>) -> Option<TaskState> {
    match to {
        TaskState::Canceling if reason == Some(FailureReason::Timeout) => Some(TaskState::TimedOut),
        TaskState::Canceling => Some(TaskState::Canceled),
        TaskState::Canceled | TaskState::TimedOut | TaskState::Lost => Some(to),
        _ => None,
    }
}

/// The message a task that ran past its deadline carries (§8.5): the deadline
/// it was admitted with, in whole seconds.
pub fn deadline_message(deadline: DateTime<Utc>, created_at: DateTime<Utc>) -> String {
    let millis = (deadline - created_at).num_milliseconds().max(0);
    let secs = u64::try_from((millis + 500) / 1000).unwrap_or(0);
    timeout_message(Duration::from_secs(secs))
}

/// The message a terminal failure records when its cause gave none (§8.6).
fn terminal_message(
    reason: FailureReason,
    deadline: DateTime<Utc>,
    created_at: DateTime<Utc>,
) -> String {
    match reason {
        FailureReason::Timeout => deadline_message(deadline, created_at),
        other => other.default_message().to_owned(),
    }
}

/// Asks every live task `parent` started through a call to cancel, because
/// the parent ended `ended` (§7.3, §8.5).
///
/// Recorded parent links cover both task-token and session-token children.
/// The principal fallback covers tasks created before ancestry was recorded.
/// Only direct calls are flagged: each cancels its own calls when its cancel
/// lands. A task already asked to cancel keeps its original message.
///
/// Returns flagged calls that are still `pending` or `admitted`. They have no
/// instance, so the caller settles each to `canceled` at once instead of letting
/// it launch (§8.5).
pub async fn cancel_calls(
    conn: &mut PgConnection,
    parent: &TaskRow,
    ended: TaskState,
) -> Result<Vec<TaskId>> {
    let principal = task_sub(&parent.org_id, &parent.project, &parent.agent, &parent.id);
    let message = format!("parent task {} ended {ended}", parent.id);
    let active: Vec<String> = ACTIVE_STATES.iter().map(ToString::to_string).collect();
    let flagged: Vec<(String, String)> = sqlx::query_as(
        "UPDATE tasks SET cancel_requested = true, \
         cancel_message = CASE WHEN cancel_requested THEN cancel_message ELSE $2 END, updated_at = now() \
         WHERE (parent_task_id = $4 OR (parent_task_id IS NULL AND principal = $1 AND session_id IS NULL)) \
         AND ended_at IS NULL AND NOT background_call AND state = ANY($3::text[]) \
         AND trigger->>'kind' IN ('api', 'a2a', 'mcp') RETURNING id, state")
        .bind(principal).bind(message).bind(&active).bind(&parent.id)
        .fetch_all(conn).await?;
    let admitted = TaskState::Admitted.to_string();
    let pending = TaskState::Pending.to_string();
    flagged
        .into_iter()
        .filter(|(_, state)| *state == admitted || *state == pending)
        .map(|(id, _)| parse_id::<TaskId>("task", id))
        .collect()
}

/// The unlaunched calls of `parent` the cascade flagged (§8.5).
/// Includes pending session turns as well as admitted tasks; this finds calls
/// whose parent committed its end but crashed before settling its children.
pub async fn flagged_admitted_calls(
    conn: &mut PgConnection,
    parent: &TaskRow,
) -> Result<Vec<TaskId>> {
    let principal = task_sub(&parent.org_id, &parent.project, &parent.agent, &parent.id);
    let calls: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM tasks \
         WHERE (parent_task_id = $2 OR (parent_task_id IS NULL AND principal = $1 AND session_id IS NULL)) \
         AND state IN ('pending', 'admitted') AND cancel_requested AND ended_at IS NULL AND NOT background_call \
         AND trigger->>'kind' IN ('api', 'a2a', 'mcp')",
    )
    .bind(principal)
    .bind(&parent.id)
    .fetch_all(conn)
    .await?;
    calls
        .into_iter()
        .map(|id| parse_id::<TaskId>("task", id))
        .collect()
}

/// Takes the lease on a task for `owner` until `expires_at`.
pub async fn set_lease(
    conn: &mut PgConnection,
    task: &TaskId,
    owner: &str,
    expires_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE tasks
        SET lease_owner = $2, lease_expires_at = $3, updated_at = now()
        WHERE id = $1
        "#,
        task.as_str(),
        owner,
        expires_at
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Renews a lease, returning `false` when it no longer belongs to the claim
/// the caller read.
///
/// The row is only extended while it still names `owner`. The state is not
/// checked: a finished task refuses the renewal once its lease was given up,
/// which can be a moment after its end. A renewal in between does no harm,
/// because only unfinished tasks are adopted.
pub async fn renew_lease(
    conn: &mut PgConnection,
    task: &TaskId,
    owner: &str,
    expires_at: DateTime<Utc>,
) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE tasks
        SET lease_expires_at = $3, updated_at = now()
        WHERE id = $1 AND lease_owner = $2
        "#,
        task.as_str(),
        owner,
        expires_at
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Lists non-terminal tasks whose lease expired before `now`.
pub async fn expired_leases(conn: &mut PgConnection, now: DateTime<Utc>) -> Result<Vec<TaskRow>> {
    let states: Vec<String> = ACTIVE_STATES.iter().map(|s| s.to_string()).collect();
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, project, agent, operation, revision, state, failure_reason,
               input, result, blocked, trigger, principal, act, deadline, lease_owner,
               lease_expires_at, backend_handle, session_id, created_at, updated_at,
               ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, outcome, endpoint, config_version, fingerprint, turn, parent_turn, superseded_at, superseded_by, background_call, model, reasoning_effort
        FROM tasks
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
    rows.into_iter().map(|row| task_row!(row)).collect()
}

/// Records the backend handle of a launched task.
pub async fn set_backend_handle(
    conn: &mut PgConnection,
    task: &TaskId,
    handle: &Value,
) -> Result<()> {
    let handle = jsonb::value(handle)?;
    sqlx::query!(
        r#"
        UPDATE tasks
        SET backend_handle = $2, updated_at = now()
        WHERE id = $1
        "#,
        task.as_str(),
        handle.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Clears the backend handle of a finished task.
///
/// A terminal task with no handle is settled: the sweeper's unfinished list
/// only names tasks that still carry one, so clearing stops the retries (§8.4).
pub async fn clear_backend_handle(conn: &mut PgConnection, task: &TaskId) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE tasks
        SET backend_handle = NULL, updated_at = now()
        WHERE id = $1
        "#,
        task.as_str()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// The class of the two-key advisory locks that serialize admission per org
/// (`b"adm\0"`); the two-key space never overlaps the one-key locks.
const ADMISSION_LOCK_CLASS: i32 = 0x6164_6d00;

/// Serializes task admission within `org` until the caller's transaction ends
/// (§8.2 step 5).
///
/// The quota check counts active tasks, then inserts one. Without this lock
/// two concurrent admissions both count below the limit and both insert. The
/// lock is released by the commit that makes the new row visible, so the
/// next admission's count includes it.
pub async fn lock_admission(conn: &mut PgConnection, org: &OrgName) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(ADMISSION_LOCK_CLASS)
        .bind(org.as_str())
        .execute(conn)
        .await?;
    Ok(())
}

/// Leaves out turns that wait for a place in a lease group: they use nothing
/// yet, and that limit queues work instead of refusing it (INV-LEASE-10).
macro_rules! begun {
    () => {
        "AND NOT EXISTS (SELECT FROM leases l
             WHERE l.holder_task_id = tasks.id AND l.begun_at IS NULL)"
    };
}

/// Counts the non-terminal tasks of an org (§8.2 quota check).
pub async fn count_active_by_org(conn: &mut PgConnection, org: &OrgName) -> Result<i64> {
    let states: Vec<String> = ACTIVE_STATES.iter().map(|s| s.to_string()).collect();
    let count = sqlx::query_scalar(concat!(
        "SELECT count(*) FROM tasks WHERE org_id = $1 AND state = ANY($2) ",
        begun!()
    ))
    .bind(org.as_str())
    .bind(&states)
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Counts the non-terminal tasks of an org in one internal runtime pool
/// (`"pod"` or `"molecule"`, SPEC-0005 Stage 1A).
pub async fn count_active_by_org_runtime(
    conn: &mut PgConnection,
    org: &OrgName,
    runtime: &str,
) -> Result<i64> {
    let states: Vec<String> = ACTIVE_STATES.iter().map(|s| s.to_string()).collect();
    let count = sqlx::query_scalar(concat!(
        "SELECT count(*) FROM tasks WHERE org_id = $1 AND runtime = $2 AND state = ANY($3) ",
        begun!()
    ))
    .bind(org.as_str())
    .bind(runtime)
    .bind(&states)
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Records the internal runtime class (`"pod"` or `"molecule"`) of a task
/// (SPEC-0005 Stage 1A).
pub async fn set_runtime(conn: &mut PgConnection, task: &TaskId, runtime: &str) -> Result<()> {
    sqlx::query!(
        "UPDATE tasks SET runtime = $2, updated_at = now() WHERE id = $1",
        task.as_str(),
        runtime
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Records swarm linkage, spend reservation, and causal hop depth on a turn task
/// (SPEC-0005).
pub async fn set_swarm_turn(
    conn: &mut PgConnection,
    task: &TaskId,
    swarm_id: &daimyo_types::ids::SwarmId,
    reserved_usd: Option<f64>,
    hop: i32,
) -> Result<()> {
    sqlx::query!(
        "UPDATE tasks \
         SET swarm_id = $2, swarm_reserved_usd = $3, swarm_hop = $4, updated_at = now() \
         WHERE id = $1",
        task.as_str(),
        swarm_id.as_str(),
        reserved_usd,
        hop,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads `(swarm_id, swarm_reserved_usd, swarm_hop)` for one task (SPEC-0005).
pub async fn swarm_turn_info(
    conn: &mut PgConnection,
    task: &TaskId,
) -> Result<Option<(Option<String>, Option<f64>, i32)>> {
    let row = sqlx::query!(
        "SELECT swarm_id, swarm_reserved_usd, swarm_hop FROM tasks WHERE id = $1",
        task.as_str()
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|r| (r.swarm_id, r.swarm_reserved_usd, r.swarm_hop)))
}

/// Returns the current causal hop depth of a session's active (non-terminal)
/// turn, or `0` when no active turn exists.
pub async fn active_session_swarm_hop(
    conn: &mut PgConnection,
    session: &daimyo_types::ids::SessionId,
) -> Result<i32> {
    let hop = sqlx::query_scalar!(
        "SELECT swarm_hop FROM tasks \
         WHERE session_id = $1 AND state IN ('admitted', 'starting', 'running') \
         ORDER BY created_at DESC LIMIT 1",
        session.as_str()
    )
    .fetch_optional(conn)
    .await?;
    Ok(hop.unwrap_or(0))
}

/// Counts the non-terminal tasks of an org's project (§8.2 quota check, Q4).
pub async fn count_active_by_project(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
) -> Result<i64> {
    let states: Vec<String> = ACTIVE_STATES.iter().map(|s| s.to_string()).collect();
    let count = sqlx::query_scalar(concat!(
        "SELECT count(*) FROM tasks WHERE org_id = $1 AND project = $2 AND state = ANY($3) ",
        begun!()
    ))
    .bind(org.as_str())
    .bind(project.as_str())
    .bind(&states)
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Counts the non-terminal tasks of an agent (§8.2 quota check, Q4).
pub async fn count_active_by_agent(
    conn: &mut PgConnection,
    org: &OrgName,
    agent: &AgentName,
) -> Result<i64> {
    let states: Vec<String> = ACTIVE_STATES.iter().map(|s| s.to_string()).collect();
    let count = sqlx::query_scalar(concat!(
        "SELECT count(*) FROM tasks WHERE org_id = $1 AND agent = $2 AND state = ANY($3) ",
        begun!()
    ))
    .bind(org.as_str())
    .bind(agent.as_str())
    .bind(&states)
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// A task [`claim_admitted`] took.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claimed {
    /// The task.
    pub task: TaskId,
    /// Who held its lease before, if anyone did.
    pub previous: Option<String>,
}

/// Claims up to `limit` admitted tasks whose deadline is still ahead and that
/// nobody holds a live lease on, taking the lease for `owner` until
/// `expires_at` (`FOR UPDATE SKIP LOCKED`, so two replicas never claim the
/// same task). Tasks in `running` are left alone even when their lease expired.
///
/// The claim is a lease, not a state change, so it writes no task event. Tasks
/// whose deadline already passed are left to the adoption loop, which ends
/// them instead of starting a pod that cannot finish. Session turns are never
/// claimed: their session supervisor drives them (§11a).
pub async fn claim_admitted(
    conn: &mut PgConnection,
    owner: &str,
    expires_at: DateTime<Utc>,
    limit: i64,
    running: &[String],
) -> Result<Vec<Claimed>> {
    let rows: Vec<(String, Option<String>)> = sqlx::query_as(
        "WITH due AS ( \
             SELECT id, lease_owner FROM tasks \
             WHERE state = $3 AND deadline > now() AND session_id IS NULL \
               AND (lease_expires_at IS NULL OR lease_expires_at < now()) \
               AND NOT (id = ANY($5)) \
             ORDER BY id FOR UPDATE SKIP LOCKED LIMIT $4 \
         ) \
         UPDATE tasks SET lease_owner = $1, lease_expires_at = $2, updated_at = now() \
         FROM due WHERE tasks.id = due.id \
         RETURNING tasks.id, due.lease_owner",
    )
    .bind(owner)
    .bind(expires_at)
    .bind(TaskState::Admitted.to_string())
    .bind(limit)
    .bind(running)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|(id, previous)| {
            Ok(Claimed {
                task: parse_id("task", id)?,
                previous,
            })
        })
        .collect()
}

/// Whether `owner` still holds the task's lease, locking the row until the
/// transaction ends: what the caller writes in it is written under that claim,
/// or not at all.
pub async fn hold_claim(conn: &mut PgConnection, task: &TaskId, owner: &str) -> Result<bool> {
    let held: Option<i32> =
        sqlx::query_scalar("SELECT 1 FROM tasks WHERE id = $1 AND lease_owner = $2 FOR UPDATE")
            .bind(task.as_str())
            .bind(owner)
            .fetch_optional(conn)
            .await?;
    Ok(held.is_some())
}

/// Takes the lease of an unleased or expired task for `owner`.
///
/// Returns `false` when the task does not exist, is terminal, is a session
/// turn (§11a), or another replica renewed the lease first.
pub async fn claim_expired(
    conn: &mut PgConnection,
    task: &TaskId,
    owner: &str,
    expires_at: DateTime<Utc>,
) -> Result<bool> {
    let states: Vec<String> = ACTIVE_STATES.iter().map(|s| s.to_string()).collect();
    let result = sqlx::query!(
        r#"
        UPDATE tasks
        SET lease_owner = $2, lease_expires_at = $3, updated_at = now()
        WHERE id = $1
          AND state = ANY($4::text[])
          AND session_id IS NULL
          AND (lease_expires_at IS NULL OR lease_expires_at < now())
        "#,
        task.as_str(),
        owner,
        expires_at,
        &states
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Lists non-terminal tasks no replica is supervising: their lease expired
/// before `now`, or they were never leased and their deadline has passed.
///
/// The second arm is what keeps a task from being stranded in `admitted` when
/// every engine replica was down for longer than its deadline. Session turns
/// are left out: the task supervisor refuses them, and adopting one only to
/// release it again re-expires its lease and wakes the scan at once (§11a).
pub async fn expired_unleased(conn: &mut PgConnection) -> Result<Vec<TaskRow>> {
    let states: Vec<String> = ACTIVE_STATES.iter().map(|s| s.to_string()).collect();
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, project, agent, operation, revision, state, failure_reason,
               input, result, blocked, trigger, principal, act, deadline, lease_owner,
               lease_expires_at, backend_handle, session_id, created_at, updated_at,
               ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, outcome, endpoint, config_version, fingerprint, turn, parent_turn, superseded_at, superseded_by, background_call, model, reasoning_effort
        FROM tasks
        WHERE state = ANY($1::text[])
          AND session_id IS NULL
          AND (
                (lease_expires_at IS NOT NULL AND lease_expires_at < now())
             OR (lease_expires_at IS NULL AND deadline < now())
          )
        ORDER BY lease_expires_at NULLS LAST
        "#,
        &states
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| task_row!(row)).collect()
}

/// Records the agent-side A2A task id of a task (§8.5).
///
/// Written before the `running` transition, so an adoption that lands between
/// the two still finds it.
pub async fn set_a2a_task_id(
    conn: &mut PgConnection,
    task: &TaskId,
    a2a_task_id: &str,
) -> Result<()> {
    let a2a_task_id = jsonb::text(a2a_task_id);
    sqlx::query!(
        r#"
        UPDATE tasks
        SET a2a_task_id = $2, updated_at = now()
        WHERE id = $1
        "#,
        task.as_str(),
        a2a_task_id.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Counts one resume of a durable task and returns the new count (§8.7).
///
/// The engine calls this in the transaction that records the resume, so a
/// task never spends more resumes than its revision allows, however many
/// replicas race.
pub async fn bump_resumes(conn: &mut PgConnection, task: &TaskId) -> Result<i32> {
    let used = sqlx::query_scalar!(
        r#"
        UPDATE tasks
        SET resumes_used = resumes_used + 1, updated_at = now()
        WHERE id = $1
        RETURNING resumes_used AS "resumes_used!"
        "#,
        task.as_str()
    )
    .fetch_one(conn)
    .await?;
    Ok(used)
}

/// Stamps the failure reason, message and end time of a task inserted already
/// terminal.
///
/// Quota and budget rejections are terminal from birth (§8.2), so they never
/// pass through [`transition`], which requires a prior state. The message
/// says which limit refused the task, so the task explains its own rejection.
pub async fn mark_rejected(
    conn: &mut PgConnection,
    task: &TaskId,
    reason: FailureReason,
    message: &str,
) -> Result<()> {
    let message = jsonb::text(message);
    sqlx::query!(
        r#"
        UPDATE tasks
        SET failure_reason = $2, failure_message = $3, ended_at = now(), updated_at = now()
        WHERE id = $1 AND ended_at IS NULL
        "#,
        task.as_str(),
        reason.to_string(),
        message.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Records that a caller asked for the task to be cancelled (§8.5).
///
/// The replica holding the lease observes it and performs the cancellation;
/// requesting twice is a no-op.
pub async fn request_cancel(conn: &mut PgConnection, task: &TaskId) -> Result<()> {
    // A safely failed launch may still own a logical turn in backoff.
    sqlx::query(
        "UPDATE machine_turn_attempts SET canceled=true WHERE task_id=$1 AND retry_at IS NOT NULL",
    )
    .bind(task.as_str())
    .execute(&mut *conn)
    .await?;
    // Fence the entire foreground call tree immediately. The normal
    // terminal transition still settles unlaunched calls and emits events.
    let children: Vec<String> = sqlx::query_scalar(
        "WITH RECURSIVE tree(id) AS (
            SELECT id FROM tasks WHERE id=$1 AND ended_at IS NULL
            UNION
            SELECT c.id FROM tasks c JOIN tree p ON c.parent_task_id=p.id
            WHERE c.ended_at IS NULL AND NOT c.background_call
              AND c.trigger->>'kind' IN ('api','a2a','mcp')
         )
         UPDATE tasks SET cancel_requested=true, updated_at=now(),
            cancel_message=CASE WHEN id=$1 THEN cancel_message
                ELSE coalesce(cancel_message,'parent task ' || parent_task_id || ' ended canceled') END
         WHERE id IN (SELECT id FROM tree) AND ended_at IS NULL AND NOT cancel_requested
         RETURNING id",
    )
    .bind(task.as_str())
    .fetch_all(&mut *conn)
    .await?;
    for id in &children {
        crate::log_wake::notify_task(conn, id).await?;
        if id != task.as_str() {
            crate::grant_state::mark_task_revoking(conn, &parse_id("task", id.clone())?).await?;
        }
    }
    // Never wait on a controller while holding its task lock. A concurrent
    // decision owns the reverse lock order. Turn settlement repeats the stop.
    let turns: Vec<(String, String)> = sqlx::query_as(
        "SELECT id,turn_task FROM machine_instances WHERE turn_task=ANY($1)
         AND status='active' FOR UPDATE SKIP LOCKED",
    )
    .bind(&children)
    .fetch_all(&mut *conn)
    .await?;
    for (instance, task) in turns {
        crate::machines::cancel_dispatch(conn, &instance, Some(&task)).await?;
    }
    Ok(())
}

/// Records why the task is being canceled, when no earlier cancel recorded a
/// reason (§8.5): an API caller's `canceled by <principal>`. A cascade's
/// message, or an earlier caller's, is kept.
pub async fn set_cancel_message(
    conn: &mut PgConnection,
    task: &TaskId,
    message: &str,
) -> Result<()> {
    let message = jsonb::text(message);
    sqlx::query!(
        r#"
        UPDATE tasks
        SET cancel_message = COALESCE(cancel_message, $2), updated_at = now()
        WHERE id = $1
        "#,
        task.as_str(),
        message.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Whether a caller has asked for the task to be cancelled.
pub async fn cancel_requested(conn: &mut PgConnection, task: &TaskId) -> Result<bool> {
    let requested = sqlx::query_scalar!(
        r#"
        SELECT cancel_requested AS "cancel_requested!"
        FROM tasks
        WHERE id = $1
        "#,
        task.as_str()
    )
    .fetch_optional(conn)
    .await?;
    Ok(requested.unwrap_or(false))
}

/// Why a cancel was requested for the task, when a parent's end requested it
/// (§8.5): the message the task's cancel records. `None` for a caller's own
/// cancel.
pub async fn cancel_message(conn: &mut PgConnection, task: &TaskId) -> Result<Option<String>> {
    let message = sqlx::query_scalar!(
        r#"
        SELECT cancel_message
        FROM tasks
        WHERE id = $1
        "#,
        task.as_str()
    )
    .fetch_optional(conn)
    .await?;
    Ok(message.flatten())
}

/// Drops the lease `owner` holds, so another replica adopts the task at once.
///
/// Used on graceful shutdown: the alternative is waiting out the TTL.
pub async fn release_lease(conn: &mut PgConnection, task: &TaskId, owner: &str) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE tasks
        SET lease_owner = NULL, lease_expires_at = now(), updated_at = now()
        WHERE id = $1 AND lease_owner = $2
        "#,
        task.as_str(),
        owner
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Records the stored turn number a session turn was handed and the active
/// turn it follows (§11a.7).
pub async fn set_turn(
    conn: &mut PgConnection,
    task: &TaskId,
    turn: i32,
    parent: Option<i32>,
) -> Result<()> {
    sqlx::query!(
        "UPDATE tasks SET turn = $2, parent_turn = $3, updated_at = now() WHERE id = $1",
        task.as_str(),
        turn,
        parent
    )
    .execute(conn)
    .await?;
    Ok(())
}
/// Marks a turn superseded by the rewind `rewind_id` names (§11a.7).
///
/// The turn's task row, events and number stay; only the chain membership
/// changes. A turn already superseded is left as the earlier rewind left it.
pub async fn supersede(conn: &mut PgConnection, task: &TaskId, rewind_id: &str) -> Result<()> {
    sqlx::query!(
        "UPDATE tasks SET superseded_at = now(), superseded_by = $2, updated_at = now() \
         WHERE id = $1 AND superseded_at IS NULL",
        task.as_str(),
        rewind_id
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Lists active task IDs whose `trigger->>'workflow_run_id'` matches `run_id`,
/// so run termination cancels children admitted between admission and step linking.
pub async fn active_by_workflow_run(conn: &mut PgConnection, run_id: &str) -> Result<Vec<String>> {
    let active = ACTIVE_STATES.map(|state| state.to_string());
    let rows = sqlx::query_scalar(
        "SELECT id FROM tasks \
         WHERE trigger->>'workflow_run_id' = $1 \
           AND state = ANY($2)",
    )
    .bind(run_id)
    .bind(&active[..])
    .fetch_all(conn)
    .await?;
    Ok(rows)
}

/// Lists `(task_id, workflow_run_id, org_id, principal)` for active tasks whose
/// owning workflow run has already reached a terminal non-continuation state.
pub async fn active_for_terminal_workflow_runs(
    conn: &mut PgConnection,
) -> Result<Vec<(String, String, String, String)>> {
    let active = ACTIVE_STATES.map(|state| state.to_string());
    let rows = sqlx::query(
        "SELECT t.id, wr.id AS run_id, wr.org_id, wr.principal \
         FROM tasks t \
         JOIN workflow_runs wr ON wr.id = t.trigger->>'workflow_run_id' \
         WHERE t.state = ANY($1) \
           AND wr.state IN ('succeeded', 'failed', 'canceled', 'timed_out')",
    )
    .bind(&active[..])
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok((
                row.try_get("id")?,
                row.try_get("run_id")?,
                row.try_get("org_id")?,
                row.try_get("principal")?,
            ))
        })
        .collect()
}

/// Records the Kubernetes pod UID that `task` requires for its sandbox.
pub async fn set_required_sandbox_pod_uid(
    conn: &mut PgConnection,
    task: &TaskId,
    pod_uid: &str,
) -> Result<()> {
    sqlx::query("UPDATE tasks SET required_sandbox_pod_uid = $2, updated_at = now() WHERE id = $1")
        .bind(task.as_str())
        .bind(jsonb::text(pod_uid).as_ref())
        .execute(conn)
        .await?;
    Ok(())
}

/// Reads the sandbox pod UID required by `task`, if any.
pub async fn required_sandbox_pod_uid(
    conn: &mut PgConnection,
    task: &TaskId,
) -> Result<Option<String>> {
    Ok(
        sqlx::query_scalar("SELECT required_sandbox_pod_uid FROM tasks WHERE id = $1")
            .bind(task.as_str())
            .fetch_optional(conn)
            .await?
            .flatten(),
    )
}

/// Returns the required sandbox pod UID of the session's currently active
/// (admitted/starting/running, not ended, not canceled) turn, if any.
pub async fn active_required_sandbox_pod_uid(
    conn: &mut PgConnection,
    session_id: &str,
) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT required_sandbox_pod_uid FROM tasks \
         WHERE session_id = $1 \
           AND required_sandbox_pod_uid IS NOT NULL \
           AND ended_at IS NULL \
           AND NOT cancel_requested \
           AND state IN ('admitted', 'starting', 'running') \
         ORDER BY created_at DESC, id DESC \
         LIMIT 1",
    )
    .bind(session_id)
    .fetch_optional(conn)
    .await?)
}
