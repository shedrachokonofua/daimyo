//! Queries over the `outbox` table (§8.1).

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
}

/// Fetches the oldest unpublished rows, newest-last, for the publisher.
pub async fn fetch_unpublished(conn: &mut PgConnection, limit: i64) -> Result<Vec<OutboxRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, subject, event, created_at
        FROM outbox
        WHERE published_at IS NULL
        ORDER BY id ASC
        LIMIT $1
        "#,
        limit
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| OutboxRow {
            id: row.id,
            org_id: row.org_id,
            subject: row.subject,
            event: row.event,
            created_at: row.created_at,
        })
        .collect())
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
