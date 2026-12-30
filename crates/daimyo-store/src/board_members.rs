//! Workflow members of a swarm (roadmap #12).
//!
//! A workflow member is addressed by alias like a session member. Board
//! items assigned to it are dispatched as workflow runs by the workflow
//! host; the `board_member_run_settlement` trigger settles each item when
//! its run ends, in the run's own transaction.

use chrono::{DateTime, Utc};
use daimyo_kernel::board::Status;
use daimyo_kernel::member::{self, ClosePolicy};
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
    /// What the swarm closing does to its running runs: `abandon` or
    /// `cancel`.
    pub on_parent_close: String,
    /// Added.
    pub created_at: DateTime<Utc>,
    /// Its active runs.
    pub active_runs: i64,
}

/// Adds a workflow member; `false` when the alias is taken.
#[allow(clippy::too_many_arguments)]
pub async fn add(
    conn: &mut PgConnection,
    swarm: &str,
    org: &str,
    project: &str,
    alias: &str,
    workflow: &str,
    principal: &Value,
    on_parent_close: ClosePolicy,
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
        "INSERT INTO swarm_workflow_members (swarm_id, org_id, project, alias, workflow, principal, \
         on_parent_close) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING",
    )
    .bind(swarm)
    .bind(org)
    .bind(project)
    .bind(alias)
    .bind(workflow)
    .bind(crate::jsonb::value(principal)?.as_ref())
    .bind(on_parent_close.as_str())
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
            "WITH host AS (SELECT id FROM swarms WHERE id=$1 FOR NO KEY UPDATE),
             settled AS (
                UPDATE board_items b SET status='failed', updated_at=now(),
                    failure=jsonb_build_object('reason','member_unavailable'), version=version+1
                WHERE swarm_id IN (SELECT id FROM host) AND assignee=$2 AND status='open'
                  AND member_run_id IS NULL AND completion IS NULL RETURNING b AS item
             ) SELECT publish_board_member_item(item) FROM settled ORDER BY (item).id",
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
        "SELECT m.swarm_id, m.alias, m.workflow, m.on_parent_close, m.created_at, \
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
                on_parent_close: row.try_get("on_parent_close")?,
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

/// Open items assigned to workflow members and not yet dispatched, in
/// open swarms (`member::starts_run`: a closed swarm starts no run),
/// locked for this transaction. Admission can refuse and publish, so
/// claim the host with the item. Skip either busy row without waiting
/// while holding locks on earlier candidates.
pub async fn dispatchable(conn: &mut PgConnection, limit: i64) -> Result<Vec<Dispatch>> {
    let rows = sqlx::query(
        "SELECT b.id, b.org_id, m.project, b.swarm_id, m.alias, m.workflow, b.title, b.input, \
         b.version, m.principal, b.status, s.state AS swarm_state FROM swarms s \
         JOIN board_items b ON b.swarm_id = s.id \
         JOIN swarm_workflow_members m ON m.swarm_id = b.swarm_id AND m.alias = b.assignee \
         WHERE b.status = 'open' AND b.member_run_id IS NULL AND b.completion IS NULL \
         AND s.state = 'open' \
         ORDER BY b.created_at LIMIT $1 \
         FOR NO KEY UPDATE OF s SKIP LOCKED FOR UPDATE OF b SKIP LOCKED",
    )
    .bind(limit)
    .fetch_all(conn)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let status: String = row.try_get("status")?;
        let swarm_state: String = row.try_get("swarm_state")?;
        if !member::starts_run(
            Status::parse(&status).unwrap_or(Status::Blocked),
            false,
            swarm_state == "open",
        ) {
            continue;
        }
        out.push(Dispatch {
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
        });
    }
    Ok(out)
}

/// Whether a workflow member of `swarm` still has a run to start that outlives
/// the swarm (`member::delays_completion`). An item without its member never
/// starts, so it does not count.
pub async fn delays_completion(conn: &mut PgConnection, swarm: &str) -> Result<bool> {
    let waiting: Vec<(String, String)> = sqlx::query_as(
        "SELECT DISTINCT b.status, m.on_parent_close FROM board_items b \
         JOIN swarm_workflow_members m ON m.swarm_id = b.swarm_id AND m.alias = b.assignee \
         WHERE b.swarm_id = $1 AND b.member_run_id IS NULL AND b.completion IS NULL",
    )
    .bind(swarm)
    .fetch_all(conn)
    .await?;
    Ok(waiting.iter().any(|(status, policy)| {
        member::delays_completion(
            Status::parse(status).unwrap_or(Status::Blocked),
            false,
            ClosePolicy::parse(policy).unwrap_or_default(),
        )
    }))
}

/// Fails the items of workflow members that never got a run, blocked ones too,
/// because their swarm closes: `swarm_closed`, with how it closed. The caller
/// holds the swarm's row.
pub async fn close(conn: &mut PgConnection, swarm: &str, how: &str) -> Result<()> {
    crate::board::set_actor(conn, "engine").await?;
    sqlx::query(
        "WITH settled AS (
            UPDATE board_items b SET status='failed', updated_at=now(),
              failure=jsonb_build_object('reason','swarm_closed','detail',$2::text),
              version=version+1
            WHERE b.swarm_id=$1 AND b.member_run_id IS NULL AND b.completion IS NULL
              AND EXISTS (SELECT FROM swarm_workflow_members m
                          WHERE m.swarm_id=b.swarm_id AND m.alias=b.assignee)
            RETURNING b AS item
         ) SELECT publish_board_member_item(item) FROM settled ORDER BY (item).id",
    )
    .bind(swarm)
    .bind(crate::jsonb::text(how).as_ref())
    .execute(conn)
    .await?;
    Ok(())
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
        "WITH host AS (
            SELECT id FROM swarms WHERE id=(SELECT swarm_id FROM board_items WHERE id=$1)
            FOR NO KEY UPDATE
         ), settled AS (
            UPDATE board_items b SET status='failed', updated_at=now(),
              failure=jsonb_build_object('reason','member_refused','detail',$2::text),
              version=version+1
            WHERE id=$1 AND swarm_id IN (SELECT id FROM host) AND completion IS NULL
            RETURNING b AS item
         ) SELECT publish_board_member_item(item) FROM settled",
    )
    .bind(item)
    .bind(crate::jsonb::text(detail).as_ref())
    .execute(conn)
    .await?;
    Ok(())
}

/// Active member runs the dispatcher cancels (`member::cancels_run`):
/// those whose item was cancelled, whatever the member's policy, and those
/// of a swarm no longer open whose member declared `onParentClose: cancel`.
/// Returns `(run, item, principal)`.
pub async fn canceled_runs(
    conn: &mut PgConnection,
    limit: i64,
) -> Result<Vec<(String, String, Value)>> {
    let rows = sqlx::query(
        "SELECT r.id AS run, b.id AS item, m.principal, b.status, s.state AS swarm_state, \
         m.on_parent_close FROM board_items b \
         JOIN workflow_runs r ON r.id = b.member_run_id \
         JOIN swarm_workflow_members m ON m.swarm_id = b.swarm_id AND m.alias = b.assignee \
         JOIN swarms s ON s.id = b.swarm_id \
         WHERE r.state IN ('pending', 'running') \
         AND (b.status IN ('cancel_requested', 'canceled') \
              OR (s.state <> 'open' AND m.on_parent_close = 'cancel')) \
         ORDER BY b.updated_at LIMIT $1",
    )
    .bind(limit)
    .fetch_all(conn)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let status: String = row.try_get("status")?;
        let swarm_state: String = row.try_get("swarm_state")?;
        let policy: String = row.try_get("on_parent_close")?;
        if member::cancels_run(
            Status::parse(&status).unwrap_or(Status::Open),
            swarm_state == "open",
            ClosePolicy::parse(&policy).unwrap_or_default(),
        ) {
            out.push((
                row.try_get("run")?,
                row.try_get("item")?,
                row.try_get("principal")?,
            ));
        }
    }
    Ok(out)
}
