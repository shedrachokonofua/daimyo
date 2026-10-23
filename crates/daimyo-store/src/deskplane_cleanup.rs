//! Durable identity-only Deskplane cleanup intents and exclusive retry claims.

use serde_json::Value;
use sqlx::postgres::PgConnection;

use daimyo_types::{ids::TaskId, task::TaskState};

use crate::error::Result;

/// One exclusively claimed release attempt. Contains identity claims, never a bearer.
pub struct CleanupAttempt {
    /// Endpoint recorded at mint; current broker configuration may override it.
    pub release_url: String,
    /// Original task identity and delegation for release-only signing.
    pub claims: Value,
    /// Mint generation, compared before clearing or deferring this attempt.
    pub generation: i64,
    /// Attempts spent by this generation, including this claim.
    pub attempts: i32,
}

fn terminal_states() -> Vec<String> {
    TaskState::ALL
        .iter()
        .filter(|state| state.is_terminal())
        .map(ToString::to_string)
        .collect()
}

/// Records or replaces an identity and re-arms its retry state for a new mint.
pub async fn upsert(
    conn: &mut PgConnection,
    org: &str,
    task: &TaskId,
    release_url: &str,
    claims: &Value,
) -> Result<()> {
    sqlx::query!(
        "INSERT INTO deskplane_cleanup (org_id, task_id, release_url, claims) VALUES ($1, $2, $3, $4) \
         ON CONFLICT (task_id, release_url) DO UPDATE SET claims = EXCLUDED.claims, \
         generation = deskplane_cleanup.generation + 1, attempts = 0, next_attempt_at = now()",
        org, task.as_str(), release_url, claims,
    ).execute(conn).await?;
    Ok(())
}

/// Claims due identities only after task or session backend teardown is complete.
/// The outer due-time condition is rechecked after concurrent row-lock waits.
pub async fn claim(conn: &mut PgConnection, task: &TaskId) -> Result<Vec<CleanupAttempt>> {
    Ok(sqlx::query_as!(
        CleanupAttempt,
        "UPDATE deskplane_cleanup c SET next_attempt_at = now() + interval '30 seconds', attempts = attempts + 1 \
         WHERE c.task_id = $2 AND c.task_id IN ( \
             SELECT c.task_id FROM deskplane_cleanup c \
             LEFT JOIN tasks t ON t.id = c.task_id \
             LEFT JOIN sessions s ON s.id = c.task_id \
             WHERE c.next_attempt_at <= now() AND \
             ((t.state = ANY($1::text[]) AND t.backend_handle IS NULL) \
              OR (s.state = 'closed' AND s.pod_handle IS NULL AND s.retiring_pod_handle IS NULL) \
              OR (t.id IS NULL AND s.id IS NULL))) \
         AND c.next_attempt_at <= now() RETURNING c.release_url, c.claims, c.generation, c.attempts",
        &terminal_states(), task.as_str(),
    ).fetch_all(conn).await?)
}

/// Lists at most 128 eligible tasks in oldest-due order without claiming them.
pub async fn due_tasks(conn: &mut PgConnection) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar!(
        "SELECT c.task_id FROM deskplane_cleanup c WHERE c.task_id IN ( \
             SELECT c.task_id FROM deskplane_cleanup c \
             LEFT JOIN tasks t ON t.id = c.task_id \
             LEFT JOIN sessions s ON s.id = c.task_id \
             WHERE c.next_attempt_at <= now() AND \
             ((t.state = ANY($1::text[]) AND t.backend_handle IS NULL) \
              OR (s.state = 'closed' AND s.pod_handle IS NULL AND s.retiring_pod_handle IS NULL) \
              OR (t.id IS NULL AND s.id IS NULL))) \
         GROUP BY c.task_id ORDER BY min(c.next_attempt_at), c.task_id LIMIT 128",
        &terminal_states(),
    )
    .fetch_all(conn)
    .await?)
}

/// Clears success only if no newer mint replaced the claimed identity.
pub async fn complete(
    conn: &mut PgConnection,
    task: &TaskId,
    release_url: &str,
    generation: i64,
) -> Result<()> {
    sqlx::query!(
        "DELETE FROM deskplane_cleanup WHERE task_id = $1 AND release_url = $2 AND generation = $3",
        task.as_str(),
        release_url,
        generation,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Defers or parks failure without changing an identity replaced by a newer mint.
pub async fn defer(
    conn: &mut PgConnection,
    task: &TaskId,
    release_url: &str,
    generation: i64,
    exhausted: bool,
    delay_seconds: f64,
) -> Result<()> {
    sqlx::query!(
        "UPDATE deskplane_cleanup SET next_attempt_at = \
         CASE WHEN $4 THEN 'infinity'::timestamptz ELSE now() + make_interval(secs => $5::double precision) END \
         WHERE task_id = $1 AND release_url = $2 AND generation = $3",
        task.as_str(), release_url, generation, exhausted, delay_seconds,
    ).execute(conn).await?;
    Ok(())
}
