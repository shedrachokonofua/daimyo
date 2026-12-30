//! Durable identity-only Deskplane cleanup intents and exclusive retry claims.

use serde_json::Value;
use sqlx::postgres::PgConnection;

use daimyo_types::task::TaskState;
use daimyo_types::workload::{Workload, WorkloadKind};

use crate::error::{Result, StoreError};
use crate::jsonb;
use crate::store::parse_enum;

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
    workload: &Workload,
    release_url: &str,
    claims: &Value,
) -> Result<()> {
    let claims = jsonb::value(claims)?;
    sqlx::query!(
        "INSERT INTO deskplane_cleanup (org_id, workload_id, workload_kind, release_url, claims) \
         VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (workload_id, release_url) DO UPDATE SET claims = EXCLUDED.claims, \
         generation = deskplane_cleanup.generation + 1, attempts = 0, next_attempt_at = now()",
        org,
        workload.as_str(),
        workload.kind().as_str(),
        release_url,
        claims.as_ref(),
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Claims due identities only after task or session backend teardown is complete.
/// The outer due-time condition is rechecked after concurrent row-lock waits.
pub async fn claim(conn: &mut PgConnection, workload: &Workload) -> Result<Vec<CleanupAttempt>> {
    Ok(sqlx::query_as!(
        CleanupAttempt,
        "UPDATE deskplane_cleanup c SET next_attempt_at = now() + interval '30 seconds', attempts = attempts + 1 \
         WHERE c.workload_id = $2 AND c.workload_kind = $3 AND c.workload_id IN ( \
             SELECT c.workload_id FROM deskplane_cleanup c \
             LEFT JOIN tasks t ON c.workload_kind = 'task' AND t.id = c.workload_id \
             LEFT JOIN sessions s ON c.workload_kind = 'session' AND s.id = c.workload_id \
             WHERE c.workload_kind = $3 AND c.next_attempt_at <= now() AND \
             ((t.state = ANY($1::text[]) AND t.backend_handle IS NULL) \
              OR (s.state = 'closed' AND s.pod_handle IS NULL AND s.retiring_pod_handle IS NULL) \
              OR (t.id IS NULL AND s.id IS NULL))) \
         AND c.next_attempt_at <= now() RETURNING c.release_url, c.claims, c.generation, c.attempts",
        &terminal_states(), workload.as_str(), workload.kind().as_str(),
    ).fetch_all(conn).await?)
}

/// Lists at most 128 eligible workloads in oldest-due order without claiming them.
pub async fn due_workloads(conn: &mut PgConnection) -> Result<Vec<Workload>> {
    let rows = sqlx::query!(
        "SELECT c.workload_id, c.workload_kind FROM deskplane_cleanup c WHERE c.workload_id IN ( \
             SELECT c.workload_id FROM deskplane_cleanup c \
             LEFT JOIN tasks t ON c.workload_kind = 'task' AND t.id = c.workload_id \
             LEFT JOIN sessions s ON c.workload_kind = 'session' AND s.id = c.workload_id \
             WHERE c.next_attempt_at <= now() AND \
             ((t.state = ANY($1::text[]) AND t.backend_handle IS NULL) \
              OR (s.state = 'closed' AND s.pod_handle IS NULL AND s.retiring_pod_handle IS NULL) \
              OR (t.id IS NULL AND s.id IS NULL))) \
         GROUP BY c.workload_id, c.workload_kind \
         ORDER BY min(c.next_attempt_at), c.workload_id LIMIT 128",
        &terminal_states(),
    )
    .fetch_all(conn)
    .await?;
    let mut workloads = Vec::with_capacity(rows.len());
    for row in rows {
        let workload =
            parse_enum::<WorkloadKind>("Deskplane cleanup workload kind", &row.workload_kind)
                .and_then(|kind| {
                    Workload::from_kind(kind, &row.workload_id).map_err(|err| {
                        StoreError::invalid_id(
                            "Deskplane cleanup workload",
                            row.workload_id.clone(),
                            err,
                        )
                    })
                });
        match workload {
            Ok(workload) => workloads.push(workload),
            Err(err) => {
                tracing::warn!(workload_id = %row.workload_id, error = %err, "skipping invalid Deskplane cleanup row")
            }
        }
    }
    Ok(workloads)
}

/// Clears success only if no newer mint replaced the claimed identity.
pub async fn complete(
    conn: &mut PgConnection,
    workload: &Workload,
    release_url: &str,
    generation: i64,
) -> Result<()> {
    sqlx::query!(
        "DELETE FROM deskplane_cleanup \
         WHERE workload_id = $1 AND workload_kind = $2 AND release_url = $3 AND generation = $4",
        workload.as_str(),
        workload.kind().as_str(),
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
    workload: &Workload,
    release_url: &str,
    generation: i64,
    exhausted: bool,
    delay_seconds: f64,
) -> Result<()> {
    sqlx::query!(
        "UPDATE deskplane_cleanup SET next_attempt_at = \
         CASE WHEN $5 THEN 'infinity'::timestamptz ELSE now() + make_interval(secs => $6::double precision) END \
         WHERE workload_id = $1 AND workload_kind = $2 AND release_url = $3 AND generation = $4",
        workload.as_str(), workload.kind().as_str(), release_url, generation, exhausted, delay_seconds,
    ).execute(conn).await?;
    Ok(())
}
