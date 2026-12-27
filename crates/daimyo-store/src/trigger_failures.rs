//! Events the trigger consumer keeps failing on (§12.3), in `trigger_failures`.

use serde_json::Value;
use sqlx::PgConnection;

use crate::Result;

/// How long a failure is kept and counted after its last attempt.
const KEEP: &str = "30 days";

/// One failed delivery of an event.
#[derive(Clone, Copy, Debug)]
pub struct Failure<'a> {
    /// Owning organization.
    pub org: &'a str,
    /// Stream the event is in.
    pub stream: &'a str,
    /// Its sequence in that stream.
    pub sequence: i64,
    /// NATS subject it arrived on.
    pub subject: &'a str,
    /// The CloudEvent.
    pub event: &'a Value,
    /// Why this delivery failed.
    pub reason: &'a str,
    /// Deliveries so far, this one included.
    pub deliveries: i64,
}

/// Records the latest failure of an event, and drops those past [`KEEP`].
pub async fn record(conn: &mut PgConnection, failure: &Failure<'_>) -> Result<()> {
    sqlx::query(
        "INSERT INTO trigger_failures
             (org, stream, stream_sequence, subject, event, reason, deliveries)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (org, stream, stream_sequence) DO UPDATE SET
             reason = excluded.reason, deliveries = excluded.deliveries, last_failed_at = now()",
    )
    .bind(failure.org)
    .bind(failure.stream)
    .bind(failure.sequence)
    .bind(crate::jsonb::text(failure.subject).as_ref())
    .bind(crate::jsonb::value(failure.event)?.as_ref())
    .bind(crate::jsonb::text(failure.reason).as_ref())
    .bind(failure.deliveries)
    .execute(&mut *conn)
    .await?;
    sqlx::query("DELETE FROM trigger_failures WHERE last_failed_at < now() - $1::interval")
        .bind(KEEP)
        .execute(conn)
        .await?;
    Ok(())
}

/// Forgets an event that was handled after all.
pub async fn clear(conn: &mut PgConnection, org: &str, stream: &str, sequence: i64) -> Result<()> {
    sqlx::query(
        "DELETE FROM trigger_failures WHERE org = $1 AND stream = $2 AND stream_sequence = $3",
    )
    .bind(org)
    .bind(stream)
    .bind(sequence)
    .execute(conn)
    .await?;
    Ok(())
}

/// Failing events per org.
pub async fn count_by_org(conn: &mut PgConnection) -> Result<Vec<(String, i64)>> {
    Ok(sqlx::query_as(
        "SELECT org, count(*) FROM trigger_failures
         WHERE last_failed_at >= now() - $1::interval GROUP BY org",
    )
    .bind(KEEP)
    .fetch_all(conn)
    .await?)
}
