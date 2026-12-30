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
    .bind(crate::jsonb::value(roles)?.as_ref())
    .bind(crate::jsonb::value(principal)?.as_ref())
    .execute(conn)
    .await?;
    Ok(())
}

/// One page of open swarms' pool declarations, ordered by immutable keys.
/// A swarm may have both sources, each with its own authorizing principal.
#[derive(sqlx::FromRow)]
pub struct Pools {
    /// Owning swarm.
    pub swarm: String,
    /// False for standalone roles, true for collective machine roles.
    pub machine: bool,
    /// Role declarations.
    pub roles: Value,
    /// Authority for these declarations.
    pub principal: Value,
}

/// Skip empty role maps before pagination and avoid loading machine snapshots.
pub async fn active(
    conn: &mut PgConnection,
    after: &(String, bool),
    limit: i64,
) -> Result<Vec<Pools>> {
    Ok(sqlx::query_as(
        "SELECT * FROM (
             SELECT id AS swarm, false AS machine, roles, roles_principal AS principal
             FROM swarms WHERE state = 'open' AND roles <> '{}'::jsonb AND roles_principal IS NOT NULL
             UNION ALL
             SELECT m.host_id, true, m.roles, m.principal FROM machine_instances m
             JOIN swarms s ON s.id = m.host_id AND s.state = 'open'
             WHERE m.host_kind = 'swarm' AND m.status = 'active' AND m.roles <> '{}'::jsonb
         ) pools WHERE (swarm, machine) > ($1, $2) ORDER BY swarm, machine LIMIT $3",
    )
    .bind(&after.0)
    .bind(after.1)
    .bind(limit)
    .fetch_all(conn)
    .await?)
}

/// Assignment inputs only. Pool polling never needs settled history or its DAG.
#[derive(sqlx::FromRow)]
pub struct PoolItem {
    /// Board item ID.
    pub id: String,
    /// Current status.
    pub status: String,
    /// Current assignee.
    pub assignee: Option<String>,
    /// Requested role.
    pub role: Option<String>,
    /// Assignment CAS version.
    pub version: i64,
}

impl PoolItem {
    /// Whether the item is queued for any member of `role`.
    pub fn waits_for(&self, role: &str) -> bool {
        self.status == "open" && self.assignee.is_none() && self.role.as_deref() == Some(role)
    }
}

/// Keep the same oldest-first order as the board view.
pub async fn pool_items(conn: &mut PgConnection, swarm: &str) -> Result<Vec<PoolItem>> {
    Ok(sqlx::query_as(
        "SELECT id,status,assignee,metadata->>'role' AS role,version
         FROM board_items WHERE swarm_id=$1 AND status IN ('open','blocked','in_progress')
         ORDER BY created_at,id",
    )
    .bind(swarm)
    .fetch_all(conn)
    .await?)
}
