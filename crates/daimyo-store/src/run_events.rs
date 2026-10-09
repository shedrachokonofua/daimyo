//! Queries over the `run_events` table (§8.1, §12.5).

use sqlx::postgres::PgConnection;

use daimyo_types::events::CloudEvent;
use daimyo_types::ids::RunId;

use crate::error::{Result, StoreError};

/// One appended run event.
#[derive(Clone, Debug, PartialEq)]
pub struct EventRow {
    /// The per-run sequence, also the SSE id (§12.5).
    pub sequence: i64,
    /// The CloudEvent that was appended.
    pub event: CloudEvent,
}

/// Lists a run's events with a sequence greater than `after`, oldest first.
pub async fn list_after(
    conn: &mut PgConnection,
    run: &RunId,
    after: Option<i64>,
    limit: i64,
) -> Result<Vec<EventRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT sequence, event
        FROM run_events
        WHERE run_id = $1 AND ($2::bigint IS NULL OR sequence > $2)
        ORDER BY sequence ASC
        LIMIT $3
        "#,
        run.as_str(),
        after,
        limit
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            let event: CloudEvent =
                serde_json::from_value(row.event).map_err(|_| StoreError::InvalidValue {
                    entity: "run event",
                    value: "not a CloudEvent".to_owned(),
                })?;
            Ok::<_, StoreError>(EventRow {
                sequence: row.sequence,
                event,
            })
        })
        .collect::<Result<Vec<_>>>()
}

/// Appends a non-transition event, assigning the next per-run sequence and
/// mirroring it into the outbox on `subject`.
///
/// State changes go through [`crate::runs::transition`]; this is for progress
/// events the engine relays without moving the run (§8.4).
pub async fn append_progress(
    conn: &mut PgConnection,
    run: &RunId,
    mut event: CloudEvent,
    subject: &str,
) -> Result<i64> {
    let row = sqlx::query!(
        r#"
        UPDATE runs
        SET next_sequence = next_sequence + 1
        WHERE id = $1
        RETURNING org_id, next_sequence - 1 AS "sequence!"
        "#,
        run.as_str()
    )
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| StoreError::NotFound {
        entity: "run",
        id: run.to_string(),
    })?;

    event.sequence = row.sequence;
    let payload = serde_json::to_value(&event).expect("event is serializable");
    sqlx::query!(
        r#"
        INSERT INTO run_events (run_id, org_id, sequence, event)
        VALUES ($1, $2, $3, $4)
        "#,
        run.as_str(),
        row.org_id,
        row.sequence,
        payload
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        r#"
        INSERT INTO outbox (org_id, subject, event)
        VALUES ($1, $2, $3)
        "#,
        row.org_id,
        subject,
        payload
    )
    .execute(&mut *conn)
    .await?;
    Ok(row.sequence)
}
