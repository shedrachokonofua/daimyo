//! Durable in-turn messages. Callers serialize admission and fallback with the
//! session lock, and commit fallback task creation in the same transaction.

use chrono::{DateTime, Utc};
use daimyo_types::ids::SessionId;
use serde_json::Value;
use sqlx::PgConnection;

use crate::Result;
use crate::jsonb;

/// A message to admit to the current turn.
#[derive(Clone, Debug)]
pub struct NewSteer {
    /// Owning organization.
    pub org_id: String,
    /// Owning session.
    pub session_id: SessionId,
    /// Daimyo turn task.
    pub task_id: String,
    /// Runner-side task identifier.
    pub runner_task_id: String,
    /// Request idempotency key, unique within the session.
    pub idempotency_key: String,
    /// Stable message identifier sent to the runner.
    pub message_id: String,
    /// Original input.
    pub input: Value,
    /// Original principal for fallback admission.
    pub principal: Value,
    /// Original trigger for fallback admission.
    pub trigger: Value,
}

/// Persisted message and delivery state.
#[derive(Clone, Debug, PartialEq)]
pub struct SteerRow {
    /// Owning organization.
    pub org_id: String,
    /// Owning session.
    pub session_id: SessionId,
    /// Daimyo turn task.
    pub task_id: String,
    /// Runner-side task identifier.
    pub runner_task_id: String,
    /// Request idempotency key.
    pub idempotency_key: String,
    /// Stable message identifier.
    pub message_id: String,
    /// Original input.
    pub input: Value,
    /// Original principal.
    pub principal: Value,
    /// Original trigger.
    pub trigger: Value,
    /// One of pending, queued, delivered or fallback.
    pub state: String,
    /// Task created for fallback, if any.
    pub fallback_task_id: Option<String>,
    /// Admission time.
    pub created_at: DateTime<Utc>,
}

#[derive(sqlx::FromRow)]
struct SqlRow {
    org_id: String,
    session_id: String,
    task_id: String,
    runner_task_id: String,
    idempotency_key: String,
    message_id: String,
    input: Value,
    principal: Value,
    trigger: Value,
    state: String,
    fallback_task_id: Option<String>,
    created_at: DateTime<Utc>,
}

impl TryFrom<SqlRow> for SteerRow {
    type Error = crate::StoreError;

    fn try_from(row: SqlRow) -> Result<Self> {
        Ok(Self {
            org_id: row.org_id,
            session_id: crate::store::parse_id("session", row.session_id)?,
            task_id: row.task_id,
            runner_task_id: row.runner_task_id,
            idempotency_key: row.idempotency_key,
            message_id: row.message_id,
            input: row.input,
            principal: row.principal,
            trigger: row.trigger,
            state: row.state,
            fallback_task_id: row.fallback_task_id,
            created_at: row.created_at,
        })
    }
}

/// Admits once per session and key, returning the original row on retry.
/// The caller holds the session lock in its admission transaction.
pub async fn admit(conn: &mut PgConnection, row: &NewSteer) -> Result<SteerRow> {
    let idempotency_key = jsonb::text(&row.idempotency_key);
    sqlx::query(
        "INSERT INTO session_steers (org_id, session_id, task_id, runner_task_id, \
         idempotency_key, message_id, input, principal, trigger) \
         SELECT $1, id, $3, $4, $5, $6, $7, $8, $9 FROM sessions \
         WHERE id = $2 AND org_id = $1 \
         ON CONFLICT (session_id, idempotency_key) DO NOTHING",
    )
    .bind(&row.org_id)
    .bind(row.session_id.as_str())
    .bind(&row.task_id)
    .bind(jsonb::text(&row.runner_task_id).as_ref())
    .bind(idempotency_key.as_ref())
    .bind(&row.message_id)
    .bind(jsonb::value(&row.input)?.as_ref())
    .bind(jsonb::value(&row.principal)?.as_ref())
    .bind(jsonb::value(&row.trigger)?.as_ref())
    .execute(&mut *conn)
    .await?;
    get(conn, &row.session_id, &row.idempotency_key)
        .await?
        .ok_or_else(|| sqlx::Error::RowNotFound.into())
}

/// Finds the original admission for an API retry.
pub async fn get(
    conn: &mut PgConnection,
    session: &SessionId,
    key: &str,
) -> Result<Option<SteerRow>> {
    // `admit` stores the cleaned key, so a retry must look it up in that form.
    let key = jsonb::text(key);
    let row = sqlx::query_as::<_, SqlRow>(
        "SELECT * FROM session_steers WHERE session_id = $1 AND idempotency_key = $2",
    )
    .bind(session.as_str())
    .bind(key.as_ref())
    .fetch_optional(conn)
    .await?;
    row.map(TryInto::try_into).transpose()
}

/// Returns all undelivered messages for supervisor recovery, oldest first.
pub async fn for_session(conn: &mut PgConnection, session: &SessionId) -> Result<Vec<SteerRow>> {
    sqlx::query_as::<_, SqlRow>("SELECT * FROM session_steers WHERE session_id = $1 AND state IN ('pending', 'queued') ORDER BY created_at, message_id")
        .bind(session.as_str())
        .fetch_all(conn)
        .await?
        .into_iter()
        .map(TryInto::try_into)
        .collect()
}

/// Returns a turn's undelivered messages in admission order, including queued
/// messages that may need fallback after a runner crash.
pub async fn for_turn(
    conn: &mut PgConnection,
    session: &SessionId,
    task_id: &str,
) -> Result<Vec<SteerRow>> {
    turn_rows(conn, session, task_id, false).await
}

/// Locks a turn's undelivered messages in order. The caller must hold a
/// transaction until fallback admission and task creation have committed.
pub async fn lock_for_turn(
    conn: &mut PgConnection,
    session: &SessionId,
    task_id: &str,
) -> Result<Vec<SteerRow>> {
    turn_rows(conn, session, task_id, true).await
}

async fn turn_rows(
    conn: &mut PgConnection,
    session: &SessionId,
    task_id: &str,
    lock: bool,
) -> Result<Vec<SteerRow>> {
    let query = if lock {
        "SELECT * FROM session_steers WHERE session_id = $1 AND task_id = $2 AND state IN ('pending', 'queued') ORDER BY created_at, message_id FOR UPDATE"
    } else {
        "SELECT * FROM session_steers WHERE session_id = $1 AND task_id = $2 AND state IN ('pending', 'queued') ORDER BY created_at, message_id"
    };
    sqlx::query_as::<_, SqlRow>(query)
        .bind(session.as_str())
        .bind(task_id)
        .fetch_all(conn)
        .await?
        .into_iter()
        .map(TryInto::try_into)
        .collect()
}

/// Records that the runner accepted the message, not that it polled it.
pub async fn mark_queued(
    conn: &mut PgConnection,
    session: &SessionId,
    message_id: &str,
) -> Result<bool> {
    transition(conn, session, message_id, "UPDATE session_steers SET state = 'queued' WHERE session_id = $1 AND message_id = $2 AND state = 'pending'").await
}

/// Records a runner's poll. Call in the same transaction as the durable event.
pub async fn mark_delivered(
    conn: &mut PgConnection,
    session: &SessionId,
    message_id: &str,
) -> Result<bool> {
    transition(conn, session, message_id, "UPDATE session_steers SET state = 'delivered' WHERE session_id = $1 AND message_id = $2 AND state IN ('pending', 'queued')").await
}

async fn transition(
    conn: &mut PgConnection,
    session: &SessionId,
    message_id: &str,
    query: &'static str,
) -> Result<bool> {
    Ok(sqlx::query(query)
        .bind(session.as_str())
        .bind(message_id)
        .execute(conn)
        .await?
        .rows_affected()
        == 1)
}

/// Claims an undelivered message for a fallback task. The task must be created
/// in the same transaction; a rollback restores the original message state.
pub async fn claim_fallback(
    conn: &mut PgConnection,
    session: &SessionId,
    message_id: &str,
    fallback_task_id: &str,
) -> Result<bool> {
    Ok(sqlx::query("UPDATE session_steers SET state = 'fallback', fallback_task_id = $3 WHERE session_id = $1 AND message_id = $2 AND state IN ('pending', 'queued')")
        .bind(session.as_str()).bind(message_id).bind(fallback_task_id)
        .execute(conn).await?.rows_affected() == 1)
}
