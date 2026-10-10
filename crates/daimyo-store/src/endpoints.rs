//! Queries over the `agent_endpoints` table (§6.3, §15.3).

use sqlx::postgres::PgConnection;

use crate::error::Result;

/// A resolved endpoint: the revision to route to and an optional canary split.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EndpointRow {
    /// Endpoint name, e.g. `stable`.
    pub name: String,
    /// Revision new tasks are routed to.
    pub revision: String,
    /// Canary revision, when the endpoint splits traffic.
    pub canary_revision: Option<String>,
    /// Share of new tasks routed to the canary, 0–100.
    pub canary_weight: Option<i32>,
}

/// Inserts or updates an endpoint.
pub async fn upsert(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    name: &str,
    revision: &str,
    canary_revision: Option<&str>,
    canary_weight: Option<i32>,
) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO agent_endpoints (org_id, agent, name, revision, canary_revision, canary_weight)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (org_id, agent, name) DO UPDATE
            SET revision = EXCLUDED.revision,
                canary_revision = EXCLUDED.canary_revision,
                canary_weight = EXCLUDED.canary_weight
        "#,
        org_id,
        agent,
        name,
        revision,
        canary_revision,
        canary_weight
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one endpoint.
pub async fn get(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    name: &str,
) -> Result<Option<EndpointRow>> {
    let row = sqlx::query!(
        r#"
        SELECT name, revision, canary_revision, canary_weight
        FROM agent_endpoints
        WHERE org_id = $1 AND agent = $2 AND name = $3
        "#,
        org_id,
        agent,
        name
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| EndpointRow {
        name: row.name,
        revision: row.revision,
        canary_revision: row.canary_revision,
        canary_weight: row.canary_weight,
    }))
}

/// Lists every endpoint of an agent, ordered by name.
pub async fn list(conn: &mut PgConnection, org_id: &str, agent: &str) -> Result<Vec<EndpointRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT name, revision, canary_revision, canary_weight
        FROM agent_endpoints
        WHERE org_id = $1 AND agent = $2
        ORDER BY name
        "#,
        org_id,
        agent
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| EndpointRow {
            name: row.name,
            revision: row.revision,
            canary_revision: row.canary_revision,
            canary_weight: row.canary_weight,
        })
        .collect())
}

/// Deletes the agent's endpoints whose names are not in `keep`.
///
/// The controller mirrors `Agent.spec.endpoints` as a whole, so an endpoint
/// removed from the spec stops routing. Returns how many rows went.
pub async fn delete_except(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    keep: &[String],
) -> Result<u64> {
    let done = sqlx::query!(
        r#"
        DELETE FROM agent_endpoints
        WHERE org_id = $1 AND agent = $2 AND NOT (name = ANY($3))
        "#,
        org_id,
        agent,
        keep
    )
    .execute(conn)
    .await?;
    Ok(done.rows_affected())
}
