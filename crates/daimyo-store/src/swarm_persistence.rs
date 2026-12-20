//! Persistent swarms and member renewal (roadmap #19).

use serde_json::Value;
use sqlx::PgConnection;

use crate::Result;

/// Records how a member was admitted.
pub async fn record_member(
    conn: &mut PgConnection,
    swarm: &str,
    org: &str,
    alias: &str,
    spec: &Value,
    principal: &Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO swarm_member_specs (swarm_id, org_id, alias, spec, principal) \
         VALUES ($1, $2, $3, $4, $5) ON CONFLICT (swarm_id, alias) DO UPDATE \
         SET spec = EXCLUDED.spec, principal = EXCLUDED.principal, updated_at = now()",
    )
    .bind(swarm)
    .bind(org)
    .bind(alias)
    .bind(spec)
    .bind(principal)
    .execute(conn)
    .await?;
    Ok(())
}

/// Forgets a removed member: it is not renewed.
pub async fn forget_member(conn: &mut PgConnection, swarm: &str, alias: &str) -> Result<()> {
    sqlx::query("DELETE FROM swarm_member_specs WHERE swarm_id = $1 AND alias = $2")
        .bind(swarm)
        .bind(alias)
        .execute(conn)
        .await?;
    Ok(())
}

/// Marks a swarm persistent (or not).
pub async fn set(conn: &mut PgConnection, swarm: &str, persistent: bool) -> Result<()> {
    sqlx::query("UPDATE swarms SET persistent = $2, updated_at = now() WHERE id = $1")
        .bind(swarm)
        .bind(persistent)
        .execute(conn)
        .await?;
    Ok(())
}

/// Whether a swarm is persistent.
pub async fn is_persistent(conn: &mut PgConnection, swarm: &str) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT persistent FROM swarms WHERE id = $1")
            .bind(swarm)
            .fetch_optional(conn)
            .await?
            .unwrap_or(false),
    )
}

/// Members of open persistent swarms with no open session under their
/// alias: `(swarm, alias, spec, principal)`.
pub async fn gaps(
    conn: &mut PgConnection,
    after: &(String, String),
    limit: i64,
) -> Result<Vec<(String, String, Value, Value)>> {
    Ok(sqlx::query_as(
        "SELECT m.swarm_id, m.alias, m.spec, m.principal FROM swarm_member_specs m \
         JOIN swarms w ON w.id = m.swarm_id AND w.persistent AND w.state = 'open' \
         WHERE NOT EXISTS (SELECT FROM sessions s WHERE s.swarm_id = m.swarm_id \
           AND s.swarm_alias = m.alias AND s.state <> 'closed') \
         AND (m.swarm_id, m.alias) > ($1, $2) ORDER BY m.swarm_id, m.alias LIMIT $3",
    )
    .bind(&after.0)
    .bind(&after.1)
    .bind(limit)
    .fetch_all(conn)
    .await?)
}

/// Counts a renewal.
pub async fn renewed(conn: &mut PgConnection, swarm: &str, alias: &str) -> Result<()> {
    sqlx::query(
        "UPDATE swarm_member_specs SET renewals = renewals + 1, updated_at = now() \
         WHERE swarm_id = $1 AND alias = $2",
    )
    .bind(swarm)
    .bind(alias)
    .execute(conn)
    .await?;
    Ok(())
}
