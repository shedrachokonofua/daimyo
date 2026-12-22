//! Active network pins and short-lived controller receipts.
use crate::error::Result;
use serde_json::Value;
use sqlx::PgConnection;

/// Return only the network-related fields. A pending attestation cannot
/// open ports. Losing readiness cannot disconnect an existing session.
pub async fn active(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
) -> Result<Vec<(String, Value, bool)>> {
    Ok(sqlx::query_as(
        "WITH live AS (SELECT DISTINCT revision FROM sessions WHERE org_id=$1 AND agent=$2 AND state<>'closed')
         SELECT r.id, jsonb_build_object('grants',r.compiled->'grants',
            'harness',r.compiled->'harness','durability',r.compiled->'durability'),
            live.revision IS NOT NULL
         FROM revisions r LEFT JOIN live ON live.revision=r.id
         WHERE r.org_id=$1 AND r.agent=$2 AND r.retired_at IS NULL
           AND (r.ready OR live.revision IS NOT NULL OR EXISTS (
             SELECT FROM tasks t WHERE t.org_id=$1 AND t.agent=$2 AND t.revision=r.id AND t.ended_at IS NULL))")
        .bind(org).bind(agent).fetch_all(conn).await?)
}

/// Replace the covered revisions, or invalidate the receipt on loss of proof.
pub async fn record(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    generation: i64,
    revisions: &[String],
) -> Result<()> {
    if revisions.is_empty() {
        sqlx::query("DELETE FROM agent_egress WHERE org_id=$1 AND agent=$2 AND generation<=$3")
            .bind(org)
            .bind(agent)
            .bind(generation)
            .execute(conn)
            .await?;
    } else {
        sqlx::query(
            "INSERT INTO agent_egress(org_id,agent,generation,revisions,expires_at)
            VALUES($1,$2,$3,$4,now()+interval '150 seconds')
            ON CONFLICT(org_id,agent) DO UPDATE SET generation=excluded.generation,
            revisions=excluded.revisions,expires_at=excluded.expires_at
            WHERE agent_egress.generation<=excluded.generation",
        )
        .bind(org)
        .bind(agent)
        .bind(generation)
        .bind(revisions)
        .execute(conn)
        .await?;
    }
    Ok(())
}

/// Uses the same predicate as the placement tag on tasks.
pub async fn verified(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    revision: &str,
) -> Result<bool> {
    Ok(sqlx::query_scalar("SELECT has_mediated_egress($1,$2,$3)")
        .bind(org)
        .bind(agent)
        .bind(revision)
        .fetch_one(conn)
        .await?)
}
