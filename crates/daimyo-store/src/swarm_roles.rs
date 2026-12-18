//! Role pools declared on a swarm itself, without a machine.

use serde_json::Value;
use sqlx::PgConnection;

use crate::Result;

/// A swarm's own role pools (`{}` when none).
pub async fn get(conn: &mut PgConnection, swarm: &str) -> Result<Value> {
    Ok(sqlx::query_scalar("SELECT roles FROM swarms WHERE id = $1")
        .bind(swarm)
        .fetch_optional(conn)
        .await?
        .unwrap_or_else(|| Value::Object(Default::default())))
}

/// Replaces a swarm's own role pools, reconciled as `principal`.
pub async fn set(
    conn: &mut PgConnection,
    swarm: &str,
    roles: &Value,
    principal: &Value,
) -> Result<()> {
    sqlx::query(
        "UPDATE swarms SET roles = $2, roles_principal = $3, updated_at = now() WHERE id = $1",
    )
    .bind(swarm)
    .bind(roles)
    .bind(principal)
    .execute(conn)
    .await?;
    Ok(())
}

/// Open swarms with role pools of their own: `(swarm, roles, principal)`.
pub async fn active(conn: &mut PgConnection, limit: i64) -> Result<Vec<(String, Value, Value)>> {
    Ok(sqlx::query_as(
        "SELECT id, roles, roles_principal FROM swarms \
         WHERE state = 'open' AND roles <> '{}'::jsonb AND roles_principal IS NOT NULL \
         ORDER BY id LIMIT $1",
    )
    .bind(limit)
    .fetch_all(conn)
    .await?)
}
