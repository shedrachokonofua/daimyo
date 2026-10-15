//! Queries over the `outbox` table (§8.1).

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// A committed event awaiting publication to JetStream.
#[derive(Clone, Debug, PartialEq)]
pub struct OutboxRow {
    /// Row id, used as the publication cursor.
    pub id: i64,
    /// Org the event belongs to.
    pub org_id: String,
    /// NATS subject the event is published on.
    pub subject: String,
    /// The CloudEvent payload.
    pub event: Value,
    /// When the row was committed.
    pub created_at: DateTime<Utc>,
    /// Failed publish attempts so far.
    pub attempts: i32,
    /// The error of the last failed attempt.
    pub last_error: Option<String>,
    /// When a failed row is next due; `None` until the first failure.
    pub next_attempt_at: Option<DateTime<Utc>>,
    /// When the row was dead-lettered: a failure no retry can fix. A dead row
    /// is never published or retried (§12.2).
    pub dead_at: Option<DateTime<Utc>>,
}

/// Fetches the oldest due unpublished rows, newest-last, for the publisher.
///
/// A row is due until its first failed attempt, then again once its backoff
/// (`next_attempt_at`) has passed, so a failing row never hides the rows
/// behind it. Dead rows are never due.
pub async fn fetch_unpublished(conn: &mut PgConnection, limit: i64) -> Result<Vec<OutboxRow>> {
    let rows = sqlx::query_as!(
        OutboxRow,
        r#"
        SELECT id, org_id, subject, event, created_at, attempts, last_error, next_attempt_at, dead_at
        FROM outbox
        WHERE published_at IS NULL
          AND dead_at IS NULL
          AND (next_attempt_at IS NULL OR next_attempt_at <= now())
        ORDER BY id ASC
        LIMIT $1
        "#,
        limit
    )
    .fetch_all(conn)
    .await?;
    Ok(rows)
}

/// Fetches one row by id, published or not.
pub async fn get(conn: &mut PgConnection, id: i64) -> Result<Option<OutboxRow>> {
    let row = sqlx::query_as!(
        OutboxRow,
        r#"
        SELECT id, org_id, subject, event, created_at, attempts, last_error, next_attempt_at, dead_at
        FROM outbox
        WHERE id = $1
        "#,
        id
    )
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// Marks rows published once JetStream acknowledged them (§12.2).
pub async fn mark_published(conn: &mut PgConnection, ids: &[i64]) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    sqlx::query!(
        r#"
        UPDATE outbox
        SET published_at = now()
        WHERE id = ANY($1::bigint[])
        "#,
        ids
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Records a failed publish attempt: counts it, keeps `error`, and makes the
/// row due again `retry_after` from now. The row stays unpublished.
pub async fn record_failure(
    conn: &mut PgConnection,
    id: i64,
    error: &str,
    retry_after: Duration,
) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE outbox
        SET attempts = attempts + 1,
            last_error = $2,
            next_attempt_at = now() + make_interval(secs => $3)
        WHERE id = $1
        "#,
        id,
        error,
        retry_after.as_secs_f64()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Dead-letters a row whose failure no retry can fix (§12.2): counts the
/// attempt, keeps `error`, and marks the row dead so it is never due again.
/// The row stays unpublished, for an operator to inspect.
pub async fn mark_dead(conn: &mut PgConnection, id: i64, error: &str) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE outbox
        SET attempts = attempts + 1,
            last_error = $2,
            dead_at = now()
        WHERE id = $1
        "#,
        id,
        error
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Counts unpublished rows whose last publish attempt failed, per org. Dead
/// rows are not failing: they will never publish, so they are not counted.
pub async fn count_failing_by_org(conn: &mut PgConnection) -> Result<Vec<(String, i64)>> {
    let rows = sqlx::query!(
        r#"
        SELECT org_id, count(*) AS "count!"
        FROM outbox
        WHERE published_at IS NULL AND dead_at IS NULL AND attempts > 0
        GROUP BY org_id
        "#
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.org_id, row.count))
        .collect())
}

/// Inserts one unpublished outbox row, as a committed event awaiting publication.
pub async fn insert(
    conn: &mut PgConnection,
    org: &str,
    subject: &str,
    event: &Value,
) -> Result<i64> {
    let id = sqlx::query_scalar!(
        r#"
        INSERT INTO outbox (org_id, subject, event)
        VALUES ($1, $2, $3)
        RETURNING id
        "#,
        org,
        subject,
        event
    )
    .fetch_one(conn)
    .await?;
    Ok(id)
}

/// Clears `published_at` on every row, so a test can replay a crash between
/// the JetStream ack and the mark.
pub async fn unmark_all(conn: &mut PgConnection) -> Result<()> {
    sqlx::query!("UPDATE outbox SET published_at = NULL")
        .execute(conn)
        .await?;
    Ok(())
}

/// Makes every backing-off row due now, so a test can replay a retry without
/// waiting out the backoff.
pub async fn make_due_all(conn: &mut PgConnection) -> Result<()> {
    sqlx::query!(
        "UPDATE outbox SET next_attempt_at = now() WHERE next_attempt_at IS NOT NULL AND published_at IS NULL"
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Earliest publish retry or unattempted row, excluding published/dead rows.
pub async fn next_due(conn: &mut PgConnection) -> Result<Option<DateTime<Utc>>> {
    Ok(sqlx::query_scalar("SELECT min(COALESCE(next_attempt_at, created_at)) FROM outbox WHERE published_at IS NULL AND dead_at IS NULL")
        .fetch_one(conn).await?)
}
