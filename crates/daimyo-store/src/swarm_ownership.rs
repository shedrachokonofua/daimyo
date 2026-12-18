//! Workflow-owned swarms (INV-SWARM-OWN-1): a swarm may name the workflow
//! run that owns it and what that run's end does to it.

use sqlx::PgConnection;

use crate::Result;

/// A run a new swarm may be owned by: its state, and the principal that
/// started it. `None` when no such run is in `(org, project)`. Takes a share
/// lock, so the run cannot end before the swarm naming it commits.
pub async fn lock_owner(
    conn: &mut PgConnection,
    org: &str,
    project: &str,
    run: &str,
) -> Result<Option<(String, String, String)>> {
    Ok(sqlx::query_as(
        "SELECT state, principal, workflow FROM workflow_runs \
         WHERE id = $1 AND org_id = $2 AND project = $3 FOR SHARE",
    )
    .bind(run)
    .bind(org)
    .bind(project)
    .fetch_optional(conn)
    .await?)
}

/// Records a swarm's owner and close policy.
pub async fn set(
    conn: &mut PgConnection,
    swarm: &str,
    owner_run: Option<&str>,
    close_policy: &str,
) -> Result<()> {
    sqlx::query("UPDATE swarms SET owner_run_id = $2, close_policy = $3 WHERE id = $1")
        .bind(swarm)
        .bind(owner_run)
        .bind(close_policy)
        .execute(conn)
        .await?;
    Ok(())
}

/// A swarm's owner run and close policy.
pub async fn get(conn: &mut PgConnection, swarm: &str) -> Result<Option<(Option<String>, String)>> {
    Ok(
        sqlx::query_as("SELECT owner_run_id, close_policy FROM swarms WHERE id = $1")
            .bind(swarm)
            .fetch_optional(conn)
            .await?,
    )
}

/// Hands every unclosed swarm of `from` to its continuation `to`, in the
/// continuation's transaction.
pub async fn transfer(conn: &mut PgConnection, from: &str, to: &str) -> Result<u64> {
    Ok(sqlx::query(
        "UPDATE swarms SET owner_run_id = $2, updated_at = now() \
         WHERE owner_run_id = $1 AND state <> 'closed'",
    )
    .bind(from)
    .bind(to)
    .execute(conn)
    .await?
    .rows_affected())
}

/// Open swarms with an owner, each with its close policy and its owner's
/// state: of `run` alone, or (`None`) every one whose owner is terminal, up
/// to `limit`. The caller decides with `daimyo_kernel::member::owner_closes`.
pub async fn candidates(
    conn: &mut PgConnection,
    run: Option<&str>,
    limit: i64,
) -> Result<Vec<(String, String, String)>> {
    Ok(sqlx::query_as(
        "SELECT s.id, s.close_policy, r.state FROM swarms s \
         JOIN workflow_runs r ON r.id = s.owner_run_id \
         WHERE s.state = 'open' AND s.close_policy = 'cancel' \
           AND ($1::text IS NULL AND r.state IN ('succeeded','failed','canceled','timed_out') \
                OR s.owner_run_id = $1) \
         ORDER BY s.id LIMIT $2",
    )
    .bind(run)
    .bind(limit)
    .fetch_all(conn)
    .await?)
}
