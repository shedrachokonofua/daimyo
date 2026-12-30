//! Queries over the `outbox` table (§8.1).
//!
//! The outbox is a queue, not a log: a row lives until JetStream acknowledges
//! its event, then it is deleted. The event itself stays in its own table
//! (`task_events`, `audit`, …) and in the stream, so nothing reads a row once
//! it is published (§12.2).

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

/// A committed event awaiting publication to JetStream.
#[derive(Clone, Debug, PartialEq)]
pub struct OutboxRow {
    /// Row id; rows are published in id order.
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

/// Deletes rows once JetStream acknowledged them (§12.2). A crash between the
/// ack and this delete leaves the row, which the next pass publishes again;
/// JetStream drops the repeat by its `Nats-Msg-Id`.
pub async fn delete_published(conn: &mut PgConnection, ids: &[i64]) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    sqlx::query!(
        r#"
        DELETE FROM outbox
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
    let error = jsonb::text(error);
    sqlx::query!(
        r#"
        UPDATE outbox
        SET attempts = attempts + 1,
            last_error = $2,
            next_attempt_at = now() + make_interval(secs => $3)
        WHERE id = $1
        "#,
        id,
        error.as_ref(),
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
    let error = jsonb::text(error);
    sqlx::query!(
        r#"
        UPDATE outbox
        SET attempts = attempts + 1,
            last_error = $2,
            dead_at = now()
        WHERE id = $1
        "#,
        id,
        error.as_ref()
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

/// The ids of every unpublished, live (not dead) row on each of `subjects`,
/// oldest first, due or not: what an ordered subject still owes JetStream.
pub async fn pending_on_subjects(
    conn: &mut PgConnection,
    subjects: &[String],
) -> Result<Vec<(String, i64)>> {
    if subjects.is_empty() {
        return Ok(Vec::new());
    }
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT subject, id FROM outbox \
         WHERE published_at IS NULL AND dead_at IS NULL AND subject = ANY($1) \
         ORDER BY id",
    )
    .bind(subjects)
    .fetch_all(conn)
    .await?;
    Ok(rows)
}

/// Holds row `id` back until row `head` (an older row on the same ordered
/// subject) is due, so the publisher retries `head` first.
///
/// Only `next_attempt_at` moves: the row has not failed, so its attempts and
/// error stay as they are. A `head` that is already due (or gone) makes the
/// row due now.
pub async fn defer_behind(conn: &mut PgConnection, id: i64, head: i64) -> Result<()> {
    sqlx::query(
        "UPDATE outbox SET next_attempt_at = \
             COALESCE((SELECT next_attempt_at FROM outbox WHERE id = $2), now()) \
         WHERE id = $1",
    )
    .bind(id)
    .bind(head)
    .execute(conn)
    .await?;
    Ok(())
}

/// Inserts one unpublished outbox row, as a committed event awaiting publication.
pub async fn insert(
    conn: &mut PgConnection,
    org: &str,
    subject: &str,
    event: &Value,
) -> Result<i64> {
    let event = jsonb::value(event)?;
    let id = sqlx::query_scalar!(
        r#"
        INSERT INTO outbox (org_id, subject, event)
        VALUES ($1, $2, $3)
        RETURNING id
        "#,
        org,
        subject,
        event.as_ref()
    )
    .fetch_one(conn)
    .await?;
    Ok(id)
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

/// Lists workflow/approval outbox rows for `org_id` whose subject starts with
/// `subject_prefix` and `id > after_id`, oldest first.
///
/// The `split_part(subject, '.', 3) IN ('workflows', 'approvals')` predicate
/// matches partial index `outbox_mcp_events_idx` so queries never scan audit or
/// task rows in `outbox`.
pub async fn list_by_subject_prefix_after(
    conn: &mut PgConnection,
    org_id: &str,
    subject_prefix: &str,
    after_id: i64,
    limit: i64,
) -> Result<Vec<OutboxRow>> {
    use sqlx::Row;
    let rows = sqlx::query(
        "SELECT id, org_id, subject, event, created_at, attempts, last_error, next_attempt_at, dead_at \
         FROM outbox \
         WHERE org_id = $1 \
           AND split_part(subject, '.', 3) IN ('workflows', 'approvals') \
           AND starts_with(subject, $2) \
           AND id > $3 \
         ORDER BY id ASC \
         LIMIT $4",
    )
    .bind(org_id)
    .bind(subject_prefix)
    .bind(after_id)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(OutboxRow {
                id: row.try_get("id")?,
                org_id: row.try_get("org_id")?,
                subject: row.try_get("subject")?,
                event: row.try_get("event")?,
                created_at: row.try_get("created_at")?,
                attempts: row.try_get("attempts")?,
                last_error: row.try_get("last_error")?,
                next_attempt_at: row.try_get("next_attempt_at")?,
                dead_at: row.try_get("dead_at")?,
            })
        })
        .collect()
}

/// Highest workflow/approval outbox row id for `org_id` whose subject starts
/// with `subject_prefix` (`0` if none).
pub async fn head_id_by_subject_prefix(
    conn: &mut PgConnection,
    org_id: &str,
    subject_prefix: &str,
) -> Result<i64> {
    let id: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(id), 0) FROM outbox \
         WHERE org_id = $1 \
           AND split_part(subject, '.', 3) IN ('workflows', 'approvals') \
           AND starts_with(subject, $2)",
    )
    .bind(org_id)
    .bind(subject_prefix)
    .fetch_one(conn)
    .await?;
    Ok(id)
}

/// One workflow event row read from `outbox`, ordered by its per-run CloudEvent `sequence`.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowOutboxEvent {
    /// Per-run CloudEvent sequence (`event->>'sequence'`).
    pub sequence: i64,
    /// Raw CloudEvent JSON payload.
    pub event: Value,
    /// When the row was committed to `outbox`.
    pub created_at: DateTime<Utc>,
}

/// Lists workflow outbox events matching `subject_prefix` with per-run sequence `> after_sequence`, oldest first.
pub async fn list_workflow_events_after(
    conn: &mut PgConnection,
    org_id: &str,
    subject_prefix: &str,
    after_sequence: i64,
    limit: i64,
) -> Result<Vec<WorkflowOutboxEvent>> {
    use sqlx::Row;
    let rows = sqlx::query(
        "SELECT COALESCE((event->>'sequence')::bigint, 0) AS seq, event, created_at \
         FROM outbox \
         WHERE org_id = $1 \
           AND split_part(subject, '.', 3) IN ('workflows', 'approvals') \
           AND starts_with(subject, $2) \
           AND COALESCE((event->>'sequence')::bigint, 0) > $3 \
         ORDER BY COALESCE((event->>'sequence')::bigint, 0) ASC, id ASC \
         LIMIT $4",
    )
    .bind(org_id)
    .bind(subject_prefix)
    .bind(after_sequence)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(WorkflowOutboxEvent {
                sequence: row.try_get("seq")?,
                event: row.try_get("event")?,
                created_at: row.try_get("created_at")?,
            })
        })
        .collect()
}

/// Highest per-run CloudEvent sequence for workflow outbox events matching `subject_prefix` (`0` if none).
pub async fn head_workflow_sequence(
    conn: &mut PgConnection,
    org_id: &str,
    subject_prefix: &str,
) -> Result<i64> {
    let seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(COALESCE((event->>'sequence')::bigint, 0)), 0) \
         FROM outbox \
         WHERE org_id = $1 \
           AND split_part(subject, '.', 3) IN ('workflows', 'approvals') \
           AND starts_with(subject, $2)",
    )
    .bind(org_id)
    .bind(subject_prefix)
    .fetch_one(conn)
    .await?;
    Ok(seq)
}

/// Latest workflow outbox event matching `subject_prefix`, if any.
pub async fn latest_workflow_event(
    conn: &mut PgConnection,
    org_id: &str,
    subject_prefix: &str,
) -> Result<Option<WorkflowOutboxEvent>> {
    use sqlx::Row;
    let row = sqlx::query(
        "SELECT COALESCE((event->>'sequence')::bigint, 0) AS seq, event, created_at \
         FROM outbox \
         WHERE org_id = $1 \
           AND split_part(subject, '.', 3) IN ('workflows', 'approvals') \
           AND starts_with(subject, $2) \
         ORDER BY COALESCE((event->>'sequence')::bigint, 0) DESC, id DESC \
         LIMIT 1",
    )
    .bind(org_id)
    .bind(subject_prefix)
    .fetch_optional(conn)
    .await?;
    row.map(|row| {
        Ok(WorkflowOutboxEvent {
            sequence: row.try_get("seq")?,
            event: row.try_get("event")?,
            created_at: row.try_get("created_at")?,
        })
    })
    .transpose()
}
