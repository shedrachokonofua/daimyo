//! Workflow members of a swarm (roadmap #12).
//!
//! A workflow member is addressed by alias like a session member. Board
//! items assigned to it are dispatched as workflow runs by the workflow
//! host; the `board_member_run_settlement` trigger settles each item when
//! its run ends, in the run's own transaction.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgConnection, Row};

use crate::Result;

/// One workflow member.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowMember {
    /// Swarm.
    pub swarm_id: String,
    /// Alias.
    pub alias: String,
    /// The workflow it runs.
    pub workflow: String,
    /// Added.
    pub created_at: DateTime<Utc>,
    /// Its active runs.
    pub active_runs: i64,
}

/// Adds a workflow member; `false` when the alias is taken.
pub async fn add(
    conn: &mut PgConnection,
    swarm: &str,
    org: &str,
    project: &str,
    alias: &str,
    workflow: &str,
    principal: &Value,
) -> Result<bool> {
    let taken: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM sessions WHERE swarm_id = $1 AND swarm_alias = $2 \
         AND state <> 'closed')",
    )
    .bind(swarm)
    .bind(alias)
    .fetch_one(&mut *conn)
    .await?;
    if taken {
        return Ok(false);
    }
    let inserted = sqlx::query(
        "INSERT INTO swarm_workflow_members (swarm_id, org_id, project, alias, workflow, principal) \
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING",
    )
    .bind(swarm)
    .bind(org)
    .bind(project)
    .bind(alias)
    .bind(workflow)
    .bind(principal)
    .execute(conn)
    .await?;
    Ok(inserted.rows_affected() == 1)
}

/// Removes a workflow member; its open items fail `member_unavailable`.
pub async fn remove(conn: &mut PgConnection, swarm: &str, alias: &str) -> Result<bool> {
    let removed =
        sqlx::query("DELETE FROM swarm_workflow_members WHERE swarm_id = $1 AND alias = $2")
            .bind(swarm)
            .bind(alias)
            .execute(&mut *conn)
            .await?;
    if removed.rows_affected() == 1 {
        sqlx::query(
            "UPDATE board_items SET status = 'failed', \
             failure = jsonb_build_object('reason', 'member_unavailable'), version = version + 1 \
             WHERE swarm_id = $1 AND assignee = $2 AND status = 'open' AND member_run_id IS NULL \
             AND completion IS NULL",
        )
        .bind(swarm)
        .bind(alias)
        .execute(conn)
        .await?;
    }
    Ok(removed.rows_affected() == 1)
}

/// A swarm's workflow members.
pub async fn list(conn: &mut PgConnection, swarm: &str) -> Result<Vec<WorkflowMember>> {
    let rows = sqlx::query(
        "SELECT m.swarm_id, m.alias, m.workflow, m.created_at, \
         (SELECT count(*) FROM board_items b JOIN workflow_runs r ON r.id = b.member_run_id \
          WHERE b.swarm_id = m.swarm_id AND b.assignee = m.alias \
          AND r.state IN ('pending', 'running')) AS active_runs \
         FROM swarm_workflow_members m WHERE m.swarm_id = $1 ORDER BY m.alias",
    )
    .bind(swarm)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(WorkflowMember {
                swarm_id: row.try_get("swarm_id")?,
                alias: row.try_get("alias")?,
                workflow: row.try_get("workflow")?,
                created_at: row.try_get("created_at")?,
                active_runs: row.try_get("active_runs")?,
            })
        })
        .collect()
}

/// Whether `alias` is a workflow member of `swarm`.
pub async fn is_member(conn: &mut PgConnection, swarm: &str, alias: &str) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM swarm_workflow_members WHERE swarm_id = $1 AND alias = $2)",
    )
    .bind(swarm)
    .bind(alias)
    .fetch_one(conn)
    .await?)
}

/// An open item waiting for its workflow member to run it.
#[derive(Clone, Debug, PartialEq)]
pub struct Dispatch {
    /// The item.
    pub item_id: String,
    /// Its org.
    pub org_id: String,
    /// The member's project.
    pub project: String,
    /// Swarm.
    pub swarm_id: String,
    /// The member alias.
    pub alias: String,
    /// The workflow to start.
    pub workflow: String,
    /// Item title.
    pub title: String,
    /// Item input.
    pub input: Option<Value>,
    /// Item version.
    pub version: i64,
    /// The principal that added the member.
    pub principal: Value,
}

/// Open items assigned to workflow members and not yet dispatched,
/// locked for this transaction.
pub async fn dispatchable(conn: &mut PgConnection, limit: i64) -> Result<Vec<Dispatch>> {
    let rows = sqlx::query(
        "SELECT b.id, b.org_id, m.project, b.swarm_id, m.alias, m.workflow, b.title, b.input, \
         b.version, m.principal FROM board_items b \
         JOIN swarm_workflow_members m ON m.swarm_id = b.swarm_id AND m.alias = b.assignee \
         WHERE b.status = 'open' AND b.member_run_id IS NULL AND b.completion IS NULL \
         ORDER BY b.created_at LIMIT $1 FOR UPDATE OF b SKIP LOCKED",
    )
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(Dispatch {
                item_id: row.try_get("id")?,
                org_id: row.try_get("org_id")?,
                project: row.try_get("project")?,
                swarm_id: row.try_get("swarm_id")?,
                alias: row.try_get("alias")?,
                workflow: row.try_get("workflow")?,
                title: row.try_get("title")?,
                input: row.try_get("input")?,
                version: row.try_get("version")?,
                principal: row.try_get("principal")?,
            })
        })
        .collect()
}

/// Binds a dispatched item to its run: in progress with no lease (the run
/// is its liveness).
pub async fn bind_run(conn: &mut PgConnection, item: &str, run: &str) -> Result<()> {
    sqlx::query(
        "UPDATE board_items SET member_run_id = $2, status = 'in_progress', \
         attempts = attempts + 1, lease_expires_at = NULL, version = version + 1, \
         updated_at = now() WHERE id = $1 AND completion IS NULL",
    )
    .bind(item)
    .bind(run)
    .execute(conn)
    .await?;
    Ok(())
}

/// Fails an item its member could not start.
pub async fn refuse(conn: &mut PgConnection, item: &str, detail: &str) -> Result<()> {
    sqlx::query(
        "UPDATE board_items SET status = 'failed', \
         failure = jsonb_build_object('reason', 'member_refused', 'detail', $2::text), \
         version = version + 1 WHERE id = $1 AND completion IS NULL",
    )
    .bind(item)
    .bind(detail)
    .execute(conn)
    .await?;
    Ok(())
}

/// Runs whose item was canceled while the run is still active, with the
/// principal to cancel them as.
pub async fn canceled_runs(
    conn: &mut PgConnection,
    limit: i64,
) -> Result<Vec<(String, String, Value)>> {
    Ok(sqlx::query_as(
        "SELECT r.id, b.id, m.principal FROM board_items b \
         JOIN workflow_runs r ON r.id = b.member_run_id \
         JOIN swarm_workflow_members m ON m.swarm_id = b.swarm_id AND m.alias = b.assignee \
         WHERE b.status IN ('cancel_requested', 'canceled') \
         AND r.state IN ('pending', 'running') ORDER BY b.updated_at LIMIT $1",
    )
    .bind(limit)
    .fetch_all(conn)
    .await?)
}
