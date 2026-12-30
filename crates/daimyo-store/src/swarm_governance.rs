//! Swarm governance records and the member spend ledger (roadmap #18).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgConnection;

use crate::Result;

/// The governance spec of a swarm, if one is set.
pub async fn get(conn: &mut PgConnection, swarm: &str) -> Result<Option<Value>> {
    Ok(
        sqlx::query_scalar("SELECT spec FROM swarm_governance WHERE swarm_id = $1")
            .bind(swarm)
            .fetch_optional(conn)
            .await?,
    )
}

/// Sets a swarm's governance spec.
pub async fn put(
    conn: &mut PgConnection,
    swarm: &str,
    org: &str,
    spec: &Value,
    by: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO swarm_governance (swarm_id, org_id, spec, updated_by) VALUES ($1, $2, $3, $4) \
         ON CONFLICT (swarm_id) DO UPDATE SET spec = EXCLUDED.spec, \
         updated_by = EXCLUDED.updated_by, updated_at = now()",
    )
    .bind(swarm)
    .bind(org)
    .bind(crate::jsonb::value(spec)?.as_ref())
    .bind(by)
    .execute(conn)
    .await?;
    Ok(())
}

/// Records settled member spend.
pub async fn record_spend(
    conn: &mut PgConnection,
    swarm: &str,
    session: &str,
    usd: f64,
) -> Result<()> {
    if !usd.is_finite() || usd <= 0.0 {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO swarm_spend_ledger (swarm_id, org_id, session_id, alias, usd) \
         SELECT w.id, w.org_id, $2, (SELECT swarm_alias FROM sessions WHERE id = $2), $3 \
         FROM swarms w WHERE w.id = $1",
    )
    .bind(swarm)
    .bind(session)
    .bind(usd)
    .execute(conn)
    .await?;
    Ok(())
}

/// Settled spend since `since` for the swarm, or for the members whose
/// aliases are in `aliases` when given.
pub async fn spent_since(
    conn: &mut PgConnection,
    swarm: &str,
    aliases: Option<&[String]>,
    since: Option<DateTime<Utc>>,
) -> Result<f64> {
    Ok(sqlx::query_scalar(
        "SELECT COALESCE(SUM(usd), 0)::double precision FROM swarm_spend_ledger \
         WHERE swarm_id = $1 AND ($2::text[] IS NULL OR alias = ANY($2)) \
         AND ($3::timestamptz IS NULL OR at > $3)",
    )
    .bind(swarm)
    .bind(aliases)
    .bind(since)
    .fetch_one(conn)
    .await?)
}

/// In-flight reservations of a swarm's turns, optionally for some aliases.
pub async fn reserved(
    conn: &mut PgConnection,
    swarm: &str,
    aliases: Option<&[String]>,
) -> Result<f64> {
    Ok(sqlx::query_scalar(
        "SELECT COALESCE(SUM(t.swarm_reserved_usd), 0)::double precision FROM tasks t \
         LEFT JOIN sessions s ON s.id = t.session_id \
         WHERE t.swarm_id = $1 AND t.state IN ('pending', 'admitted', 'starting', 'running', 'canceling') \
         AND ($2::text[] IS NULL OR s.swarm_alias = ANY($2))",
    )
    .bind(swarm)
    .bind(aliases)
    .fetch_one(conn)
    .await?)
}

/// Turns of the swarm's members running now.
pub async fn running_turns(conn: &mut PgConnection, swarm: &str) -> Result<i64> {
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM tasks WHERE swarm_id = $1 \
         AND state IN ('admitted', 'starting', 'running', 'canceling')",
    )
    .bind(swarm)
    .fetch_one(conn)
    .await?)
}

/// Active runs of a swarm's workflow members.
pub async fn active_runs(conn: &mut PgConnection, swarm: &str) -> Result<i64> {
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM board_items b JOIN workflow_runs r ON r.id = b.member_run_id \
         WHERE b.swarm_id = $1 AND r.state IN ('pending', 'running')",
    )
    .bind(swarm)
    .fetch_one(conn)
    .await?)
}
