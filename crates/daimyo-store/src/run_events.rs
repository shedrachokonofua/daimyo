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
