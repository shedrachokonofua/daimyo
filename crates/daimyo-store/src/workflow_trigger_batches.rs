//! Durable per-key trigger batching over the `workflow_trigger_batches` table.
//!
//! Matching trigger events with `batchWindow` are atomically appended to an
//! open Postgres batch keyed by `(org, workflow, trigger_index, trigger_key)`.
//! Multi-replica flush workers lock a due batch with `FOR UPDATE SKIP LOCKED`
//! and delete it in the transaction that stores its run, so a batch starts
//! exactly one run.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

/// One persisted trigger event batch.
#[derive(Clone, Debug, PartialEq, sqlx::FromRow)]
pub struct WorkflowTriggerBatchRow {
    /// Batch id (ULID), used to derive the workflow run's idempotency key.
    pub id: String,
    /// Owning organization.
    pub org: String,
    /// Target workflow name.
    pub workflow: String,
    /// Target project name.
    pub project: String,
    /// Zero-based index into `WorkflowSpec.triggers`.
    pub trigger_index: i32,
    /// Evaluated trigger key (or `"default"` when unkeyed).
    pub trigger_key: String,
    /// JSON array of batched CloudEvent objects in arrival order.
    pub events: Value,
    /// Number of events currently in `events`.
    pub event_count: i32,
    /// Earliest instant the batch should be flushed.
    pub flush_at: DateTime<Utc>,
    /// When the batch was first opened.
    pub created_at: DateTime<Utc>,
}

/// Parameters for appending one event to an open trigger batch.
#[derive(Clone, Debug)]
pub struct EnqueueTriggerBatch<'a> {
    /// Candidate batch id (used only when opening a new batch).
    pub id: &'a str,
    /// Owning organization.
    pub org: &'a str,
    /// Target workflow name.
    pub workflow: &'a str,
    /// Target project name.
    pub project: &'a str,
    /// Zero-based index into `WorkflowSpec.triggers`.
    pub trigger_index: i32,
    /// Evaluated trigger key (or `"default"`).
    pub trigger_key: &'a str,
    /// Serialized CloudEvent JSON object.
    pub event: &'a Value,
    /// Current wall-clock timestamp.
    pub now: DateTime<Utc>,
    /// Deadline for a newly opened batch (`now + batch_window`).
    pub flush_at: DateTime<Utc>,
    /// Trigger's `batchMaxEvents` cap: reaching it marks `flush_at <= now` so
    /// any replica flushes the batch immediately even after a crash.
    pub max_events: i32,
}

/// Atomically appends `params.event` to the open batch for
/// `(org, workflow, trigger_index, trigger_key)`, creating the batch if none
/// exists. Duplicate CloudEvent ids already present in the open batch are
/// ignored so NATS redelivery never double-appends.
pub async fn enqueue_trigger_batch(
    conn: &mut PgConnection,
    params: &EnqueueTriggerBatch<'_>,
) -> Result<WorkflowTriggerBatchRow> {
    let initial_flush = if params.max_events <= 1 {
        params.flush_at.min(params.now)
    } else {
        params.flush_at
    };
    let row = sqlx::query_as::<_, WorkflowTriggerBatchRow>(
        r#"
        INSERT INTO workflow_trigger_batches (
            id, org, workflow, project, trigger_index, trigger_key,
            events, event_count, flush_at, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, jsonb_build_array($7::jsonb), 1, $8, $9)
        ON CONFLICT (org, workflow, trigger_index, trigger_key)
        DO UPDATE SET
            events = CASE
                WHEN ($7::jsonb)->>'id' IS NOT NULL AND EXISTS (
                    SELECT 1
                    FROM jsonb_array_elements(workflow_trigger_batches.events) AS existing
                    WHERE existing->>'id' = ($7::jsonb)->>'id'
                ) THEN workflow_trigger_batches.events
                ELSE workflow_trigger_batches.events || jsonb_build_array($7::jsonb)
            END,
            event_count = CASE
                WHEN ($7::jsonb)->>'id' IS NOT NULL AND EXISTS (
                    SELECT 1
                    FROM jsonb_array_elements(workflow_trigger_batches.events) AS existing
                    WHERE existing->>'id' = ($7::jsonb)->>'id'
                ) THEN workflow_trigger_batches.event_count
                ELSE workflow_trigger_batches.event_count + 1
            END,
            flush_at = CASE
                WHEN (
                    CASE
                        WHEN ($7::jsonb)->>'id' IS NOT NULL AND EXISTS (
                            SELECT 1
                            FROM jsonb_array_elements(workflow_trigger_batches.events) AS existing
                            WHERE existing->>'id' = ($7::jsonb)->>'id'
                        ) THEN workflow_trigger_batches.event_count
                        ELSE workflow_trigger_batches.event_count + 1
                    END
                ) >= $10 THEN LEAST(workflow_trigger_batches.flush_at, $9)
                ELSE workflow_trigger_batches.flush_at
            END
        RETURNING id, org, workflow, project, trigger_index, trigger_key,
                  events, event_count, flush_at, created_at
        "#,
    )
    .bind(params.id)
    .bind(params.org)
    .bind(params.workflow)
    .bind(params.project)
    .bind(params.trigger_index)
    .bind(jsonb::text(params.trigger_key).as_ref())
    .bind(jsonb::value(params.event)?.as_ref())
    .bind(initial_flush)
    .bind(params.now)
    .bind(params.max_events)
    .fetch_one(conn)
    .await?;
    Ok(row)
}

/// The `(id, workflow, trigger_index)` of up to `limit` batches in `org` whose
/// `flush_at <= now` or `event_count >= max_events`. Takes no lock: each is
/// claimed on its own with [`claim_trigger_batch`].
pub async fn due_trigger_batches(
    conn: &mut PgConnection,
    org: &str,
    now: DateTime<Utc>,
    max_events: i32,
    limit: i64,
) -> Result<Vec<(String, String, i32)>> {
    Ok(sqlx::query_as(
        "SELECT id, workflow, trigger_index FROM workflow_trigger_batches
         WHERE org = $1 AND (flush_at <= $2 OR event_count >= $3)
         ORDER BY flush_at, id LIMIT $4",
    )
    .bind(org)
    .bind(now)
    .bind(max_events)
    .bind(limit)
    .fetch_all(conn)
    .await?)
}

/// Locks a batch that is still due, for the caller's transaction. `None` when
/// another replica holds or has flushed it. An event for the same key waits
/// until the transaction ends, then joins this batch or opens the next one.
pub async fn claim_trigger_batch(
    conn: &mut PgConnection,
    id: &str,
    now: DateTime<Utc>,
    max_events: i32,
) -> Result<Option<WorkflowTriggerBatchRow>> {
    Ok(sqlx::query_as(
        "SELECT id, org, workflow, project, trigger_index, trigger_key,
                events, event_count, flush_at, created_at
         FROM workflow_trigger_batches
         WHERE id = $1 AND (flush_at <= $2 OR event_count >= $3)
         FOR UPDATE SKIP LOCKED",
    )
    .bind(id)
    .bind(now)
    .bind(max_events)
    .fetch_optional(conn)
    .await?)
}

/// Deletes a claimed batch, in the transaction that settles it.
pub async fn delete_trigger_batch(conn: &mut PgConnection, id: &str) -> Result<()> {
    sqlx::query("DELETE FROM workflow_trigger_batches WHERE id = $1")
        .bind(id)
        .execute(conn)
        .await?;
    Ok(())
}

/// Keeps a claimed batch for a later flush (`onOverlap: queue`, or a transient
/// admission error).
pub async fn postpone_trigger_batch(
    conn: &mut PgConnection,
    id: &str,
    until: DateTime<Utc>,
) -> Result<()> {
    sqlx::query("UPDATE workflow_trigger_batches SET flush_at = $2 WHERE id = $1")
        .bind(id)
        .bind(until)
        .execute(conn)
        .await?;
    Ok(())
}
