//! Durable per-key trigger batching over the `workflow_trigger_batches` table.
//!
//! Matching trigger events with `batchWindow` are atomically appended to an
//! open Postgres batch keyed by `(org, workflow, trigger_index, trigger_key)`.
//! Multi-replica flush workers claim due batches with `FOR UPDATE SKIP LOCKED`
//! so a batch is consumed and started at most once.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;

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
    .bind(params.trigger_key)
    .bind(params.event)
    .bind(initial_flush)
    .bind(params.now)
    .bind(params.max_events)
    .fetch_one(conn)
    .await?;
    Ok(row)
}

/// Atomically claims and deletes up to `limit` batches in `org` whose
/// `flush_at <= now` OR `event_count >= max_events`, using
/// `FOR UPDATE SKIP LOCKED` so concurrent replicas never double-claim a batch.
pub async fn claim_due_trigger_batches(
    conn: &mut PgConnection,
    org: &str,
    now: DateTime<Utc>,
    max_events: i32,
    limit: i64,
) -> Result<Vec<WorkflowTriggerBatchRow>> {
    let rows = sqlx::query_as::<_, WorkflowTriggerBatchRow>(
        r#"
        DELETE FROM workflow_trigger_batches
        WHERE id IN (
            SELECT id
            FROM workflow_trigger_batches
            WHERE org = $1
              AND (flush_at <= $2 OR event_count >= $3)
            ORDER BY flush_at, id
            FOR UPDATE SKIP LOCKED
            LIMIT $4
        )
        RETURNING id, org, workflow, project, trigger_index, trigger_key,
                  events, event_count, flush_at, created_at
        "#,
    )
    .bind(org)
    .bind(now)
    .bind(max_events)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    Ok(rows)
}

/// Re-inserts a claimed batch when a flush is deferred (e.g. `onOverlap: queue`
/// or a transient admission error), merging ahead of any events that arrived
/// while the flush attempt ran.
pub async fn requeue_trigger_batch(
    conn: &mut PgConnection,
    batch: &WorkflowTriggerBatchRow,
    retry_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO workflow_trigger_batches (
            id, org, workflow, project, trigger_index, trigger_key,
            events, event_count, flush_at, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        ON CONFLICT (org, workflow, trigger_index, trigger_key)
        DO UPDATE SET
            events = $7::jsonb || workflow_trigger_batches.events,
            event_count = $8 + workflow_trigger_batches.event_count,
            flush_at = LEAST(workflow_trigger_batches.flush_at, $9)
        "#,
    )
    .bind(&batch.id)
    .bind(&batch.org)
    .bind(&batch.workflow)
    .bind(&batch.project)
    .bind(batch.trigger_index)
    .bind(&batch.trigger_key)
    .bind(&batch.events)
    .bind(batch.event_count)
    .bind(retry_at)
    .bind(batch.created_at)
    .execute(conn)
    .await?;
    Ok(())
}
