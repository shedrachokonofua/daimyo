//! Queries over the `timers` table: durable waits the timer loop drains (§11, W2).
//!
//! A `timer` step inserts one row; the `LockKey::Timers` loop lists due rows
//! and completes the waiting step. `kind` names what waits (`workflow_step`
//! in v1) and `target_id` locates it (`<workflow_run_id>/<step_path>`).

use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// The single timer kind v1 creates: one step waiting on a deadline.
pub const KIND_WORKFLOW_STEP: &str = "workflow_step";

/// A timer row.
#[derive(Clone, Debug, PartialEq)]
pub struct TimerRow {
    /// Timer id, a 26-character ULID.
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// When the timer fires.
    pub due_at: DateTime<Utc>,
    /// What waits on the timer (`workflow_step` in v1).
    pub kind: String,
    /// `<workflow_run_id>/<step_path>` of the waiting step.
    pub target_id: String,
    /// When the timer fired, if it has.
    pub fired_at: Option<DateTime<Utc>>,
    /// When the row was created.
    pub created_at: DateTime<Utc>,
}

/// Inserts a timer row.
pub async fn insert(
    conn: &mut PgConnection,
    id: &str,
    org_id: &str,
    due_at: DateTime<Utc>,
    kind: &str,
    target_id: &str,
) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO timers (id, org_id, due_at, kind, target_id)
        VALUES ($1, $2, $3, $4, $5)
        "#,
        id,
        org_id,
        due_at,
        kind,
        target_id
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one timer.
pub async fn get(conn: &mut PgConnection, id: &str) -> Result<Option<TimerRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, due_at, kind, target_id, fired_at, created_at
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
        fired_at: row.fired_at,
        created_at: row.created_at,
    }))
}

/// Lists timers due at or before `now` that have not fired, oldest first.
///
/// The timer loop claims each row with [`fire`] in the same transaction that
/// completes the waiting step.
pub async fn list_due(conn: &mut PgConnection, now: DateTime<Utc>) -> Result<Vec<TimerRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, due_at, kind, target_id, fired_at, created_at
        FROM timers
        WHERE due_at <= $1 AND fired_at IS NULL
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
            fired_at: row.fired_at,
            created_at: row.created_at,
        })
        .collect())
}

/// Marks a timer fired; returns `false` when it already fired, so two timer
/// loops never complete the same wait twice.
pub async fn fire(conn: &mut PgConnection, id: &str) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE timers
        SET fired_at = now()
        WHERE id = $1 AND fired_at IS NULL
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
        SELECT id, org_id, due_at, kind, target_id, fired_at, created_at
        FROM timers
        WHERE due_at <= $1 AND fired_at IS NULL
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
            fired_at: row.fired_at,
            created_at: row.created_at,
        })
        .collect())
}

/// Earliest unfired timer, including already due work.
pub async fn next_due(conn: &mut PgConnection) -> Result<Option<DateTime<Utc>>> {
    Ok(
        sqlx::query_scalar("SELECT min(due_at) FROM timers WHERE fired_at IS NULL")
            .fetch_one(conn)
            .await?,
    )
}
