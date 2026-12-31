//! Queries over the `timers` table: durable waits the timer loop drains (§11, W2, SPEC-0005).
//!
//! A `timer` workflow step inserts one row with `kind = 'workflow_step'` and
//! `target_id = '<workflow_run_id>/<step_path>'`. A durable `session_alarm`
//! inserts one row with `kind = 'session_alarm'`, `target_id = '<session_id>'`,
//! and an optional JSON `payload`.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

/// Workflow timer step kind: one step waiting on a deadline.
pub const KIND_WORKFLOW_STEP: &str = "workflow_step";

/// Durable session alarm kind (SPEC-0005 Stage 2): wakes a hot or cold session
/// when `due_at` arrives.
pub const KIND_SESSION_ALARM: &str = "session_alarm";

/// A timer row.
#[derive(Clone, Debug, PartialEq)]
pub struct TimerRow {
    /// Timer id, a 26-character ULID.
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// When the timer fires.
    pub due_at: DateTime<Utc>,
    /// What waits on the timer (`workflow_step` or `session_alarm`).
    pub kind: String,
    /// `<workflow_run_id>/<step_path>` or `<session_id>`.
    pub target_id: String,
    /// Optional structured JSON payload (used by `session_alarm`).
    pub payload: Option<Value>,
    /// When the timer fired, if it has.
    pub fired_at: Option<DateTime<Utc>>,
    /// When the timer was canceled before firing, if it was.
    pub canceled_at: Option<DateTime<Utc>>,
    /// When the row was created.
    pub created_at: DateTime<Utc>,
}

/// Inserts a timer row with no payload.
pub async fn insert(
    conn: &mut PgConnection,
    id: &str,
    org_id: &str,
    due_at: DateTime<Utc>,
    kind: &str,
    target_id: &str,
) -> Result<()> {
    insert_with_payload(conn, id, org_id, due_at, kind, target_id, None).await
}

/// [`insert`], unless a timer `id` is there already.
pub async fn insert_once(
    conn: &mut PgConnection,
    id: &str,
    org_id: &str,
    due_at: DateTime<Utc>,
    kind: &str,
    target_id: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO timers (id, org_id, due_at, kind, target_id) VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT DO NOTHING",
    )
    .bind(id)
    .bind(org_id)
    .bind(due_at)
    .bind(kind)
    .bind(target_id)
    .execute(conn)
    .await?;
    Ok(())
}

/// Inserts a timer row with an optional JSON payload.
pub async fn insert_with_payload(
    conn: &mut PgConnection,
    id: &str,
    org_id: &str,
    due_at: DateTime<Utc>,
    kind: &str,
    target_id: &str,
    payload: Option<&Value>,
) -> Result<()> {
    let payload = jsonb::value_opt(payload)?;
    sqlx::query!(
        r#"
        INSERT INTO timers (id, org_id, due_at, kind, target_id, payload)
        VALUES ($1, $2, $3, $4, $5, $6)
        "#,
        id,
        org_id,
        due_at,
        kind,
        target_id,
        payload.as_deref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one timer.
pub async fn get(conn: &mut PgConnection, id: &str) -> Result<Option<TimerRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, due_at, kind, target_id, payload, fired_at, canceled_at, created_at
        FROM timers
        WHERE id = $1
        "#,
        id
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| TimerRow {
        id: row.id,
        org_id: row.org_id,
        due_at: row.due_at,
        kind: row.kind,
        target_id: row.target_id,
        payload: row.payload,
        fired_at: row.fired_at,
        canceled_at: row.canceled_at,
        created_at: row.created_at,
    }))
}

/// Lists timers due at or before `now` that have neither fired nor been canceled, oldest first.
pub async fn list_due(conn: &mut PgConnection, now: DateTime<Utc>) -> Result<Vec<TimerRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, due_at, kind, target_id, payload, fired_at, canceled_at, created_at
        FROM timers
        WHERE due_at <= $1 AND fired_at IS NULL AND canceled_at IS NULL
        ORDER BY due_at
        "#,
        now
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| TimerRow {
            id: row.id,
            org_id: row.org_id,
            due_at: row.due_at,
            kind: row.kind,
            target_id: row.target_id,
            payload: row.payload,
            fired_at: row.fired_at,
            canceled_at: row.canceled_at,
            created_at: row.created_at,
        })
        .collect())
}

/// Marks a timer fired; returns `false` when it already fired or was canceled, so two timer
/// loops never complete the same wait twice.
pub async fn fire(conn: &mut PgConnection, id: &str) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE timers
        SET fired_at = now()
        WHERE id = $1 AND fired_at IS NULL AND canceled_at IS NULL
        "#,
        id
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Claims up to `limit` due timers with a row lock (`FOR UPDATE SKIP
/// LOCKED`), so two timer loops never fire the same timer.
pub async fn claim_due(
    conn: &mut PgConnection,
    now: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<TimerRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, due_at, kind, target_id, payload, fired_at, canceled_at, created_at
        FROM timers
        WHERE due_at <= $1 AND fired_at IS NULL AND canceled_at IS NULL
        ORDER BY due_at
        FOR UPDATE SKIP LOCKED
        LIMIT $2
        "#,
        now,
        limit
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| TimerRow {
            id: row.id,
            org_id: row.org_id,
            due_at: row.due_at,
            kind: row.kind,
            target_id: row.target_id,
            payload: row.payload,
            fired_at: row.fired_at,
            canceled_at: row.canceled_at,
            created_at: row.created_at,
        })
        .collect())
}

/// Earliest unfired, uncanceled timer, including already due work.
pub async fn next_due(conn: &mut PgConnection) -> Result<Option<DateTime<Utc>>> {
    Ok(sqlx::query_scalar(
        "SELECT min(due_at) FROM timers WHERE fired_at IS NULL AND canceled_at IS NULL",
    )
    .fetch_one(conn)
    .await?)
}

/// Lists open (unfired, uncanceled) `session_alarm` timers for `session_id`, soonest first.
pub async fn list_session_alarms(
    conn: &mut PgConnection,
    session_id: &str,
) -> Result<Vec<TimerRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, due_at, kind, target_id, payload, fired_at, canceled_at, created_at
        FROM timers
        WHERE kind = 'session_alarm' AND target_id = $1
          AND fired_at IS NULL AND canceled_at IS NULL
        ORDER BY due_at ASC, id ASC
        "#,
        session_id
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| TimerRow {
            id: row.id,
            org_id: row.org_id,
            due_at: row.due_at,
            kind: row.kind,
            target_id: row.target_id,
            payload: row.payload,
            fired_at: row.fired_at,
            canceled_at: row.canceled_at,
            created_at: row.created_at,
        })
        .collect())
}

/// Counts open (unfired, uncanceled) `session_alarm` timers for `session_id`.
pub async fn count_open_session_alarms(conn: &mut PgConnection, session_id: &str) -> Result<i64> {
    let count = sqlx::query_scalar!(
        r#"SELECT count(*) AS "count!"
           FROM timers
           WHERE kind = 'session_alarm' AND target_id = $1
             AND fired_at IS NULL AND canceled_at IS NULL"#,
        session_id
    )
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Cancels one open `session_alarm` for `session_id`. Returns `false` if not found or already closed.
pub async fn cancel_session_alarm(
    conn: &mut PgConnection,
    session_id: &str,
    alarm_id: &str,
) -> Result<bool> {
    let res = sqlx::query!(
        r#"
        UPDATE timers
        SET canceled_at = now()
        WHERE id = $1 AND kind = 'session_alarm' AND target_id = $2
          AND fired_at IS NULL AND canceled_at IS NULL
        "#,
        alarm_id,
        session_id
    )
    .execute(conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Cancels every open `session_alarm` for `session_id` (called when a session closes).
pub async fn cancel_all_session_alarms(conn: &mut PgConnection, session_id: &str) -> Result<u64> {
    let res = sqlx::query!(
        r#"
        UPDATE timers
        SET canceled_at = now()
        WHERE kind = 'session_alarm' AND target_id = $1
          AND fired_at IS NULL AND canceled_at IS NULL
        "#,
        session_id
    )
    .execute(conn)
    .await?;
    Ok(res.rows_affected())
}

/// Inserts or replaces a named open `session_alarm` timer atomically.
///
/// Reuses the existing `timers` table (`idx_timers_session_alarm_name`).
#[allow(clippy::too_many_arguments)]
pub async fn upsert_named_session_alarm(
    conn: &mut PgConnection,
    id: &str,
    org_id: &str,
    due_at: DateTime<Utc>,
    session_id: &str,
    name: &str,
    payload: &serde_json::Value,
) -> Result<(TimerRow, bool)> {
    let canceled = sqlx::query(
        "UPDATE timers SET canceled_at = now() \
         WHERE kind = 'session_alarm' AND target_id = $1 AND name = $2 \
           AND fired_at IS NULL AND canceled_at IS NULL",
    )
    .bind(session_id)
    .bind(name)
    .execute(&mut *conn)
    .await?
    .rows_affected()
        > 0;

    let row = sqlx::query(
        "INSERT INTO timers (id, org_id, due_at, kind, target_id, name, payload) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         RETURNING id, org_id, due_at, kind, target_id, payload, fired_at, canceled_at, created_at",
    )
    .bind(id)
    .bind(org_id)
    .bind(due_at)
    .bind(KIND_SESSION_ALARM)
    .bind(session_id)
    .bind(name)
    .bind(payload)
    .fetch_one(conn)
    .await?;
    use sqlx::Row;
    Ok((
        TimerRow {
            id: row.get("id"),
            org_id: row.get("org_id"),
            due_at: row.get("due_at"),
            kind: row.get("kind"),
            target_id: row.get("target_id"),
            payload: row.get("payload"),
            fired_at: row.get("fired_at"),
            canceled_at: row.get("canceled_at"),
            created_at: row.get("created_at"),
        },
        canceled,
    ))
}

/// Cancels an open named `session_alarm` timer by name.
pub async fn cancel_session_alarm_by_name(
    conn: &mut PgConnection,
    session_id: &str,
    name: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE timers SET canceled_at = now() \
         WHERE kind = 'session_alarm' AND target_id = $1 AND name = $2 \
           AND fired_at IS NULL AND canceled_at IS NULL",
    )
    .bind(session_id)
    .bind(name)
    .execute(conn)
    .await?;
    Ok(res.rows_affected() > 0)
}
