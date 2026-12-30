//! Who waits for a workspace, and for what
//! (docs/specs/2026-12-23-workspace-queue-design.md): the starts of swarm
//! pods that found no room, and the members waiting for a container. The
//! slots themselves are [`crate::swarm_sandbox_slots`].

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use sqlx::{PgConnection, Row};

use crate::Result;

/// The work topic ([`crate::log_wake::notify_work`]) of anything that may let
/// a waiter go on: a pod that runs or goes, a container freed or parked.
pub const WAKE_TOPIC: &str = "workspaces";

/// What a start waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitFor {
    /// Its pod exists and no node has room for it.
    Node,
    /// The namespace's quota refuses its pod.
    Quota,
    /// The org runs as many sandboxes as its `concurrent_sandboxes` quota allows.
    Org,
    /// The Kubernetes API fails for now.
    Api,
}

impl WaitFor {
    fn as_str(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Quota => "quota",
            Self::Org => "org",
            Self::Api => "api",
        }
    }
}

/// Records the start of `sandbox` as the caller's.
pub async fn begin_launch(
    conn: &mut PgConnection,
    org: &str,
    swarm: &str,
    sandbox: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO swarm_pod_launches (sandbox_id, org_id, swarm_id) VALUES ($1, $2, $3)",
    )
    .bind(sandbox)
    .bind(org)
    .bind(swarm)
    .execute(conn)
    .await?;
    Ok(())
}

/// Forgets a start that ended.
pub async fn end_launch(conn: &mut PgConnection, sandbox: &str) -> Result<()> {
    sqlx::query("DELETE FROM swarm_pod_launches WHERE sandbox_id = $1")
        .bind(sandbox)
        .execute(conn)
        .await?;
    Ok(())
}

/// Marks the start as still run by its owner; false when the sandbox is no
/// longer `creating`, so there is nothing left to start.
pub async fn beat(conn: &mut PgConnection, sandbox: &str) -> Result<bool> {
    Ok(sqlx::query(
        "UPDATE swarm_pod_launches l SET seen_at = now() FROM sandboxes p \
         WHERE l.sandbox_id = $1 AND p.id = l.sandbox_id AND p.state = 'creating'",
    )
    .bind(sandbox)
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// Takes over up to `limit` starts whose owner has not marked them since
/// `before`, as `(org, sandbox)`. Two callers never get the same one.
pub async fn adopt(
    conn: &mut PgConnection,
    before: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<(String, String)>> {
    Ok(sqlx::query_as(
        "UPDATE swarm_pod_launches SET seen_at = now() WHERE sandbox_id IN ( \
             SELECT l.sandbox_id FROM swarm_pod_launches l \
             JOIN sandboxes p ON p.id = l.sandbox_id \
             WHERE l.seen_at < $1 AND p.state = 'creating' \
             ORDER BY l.created_at LIMIT $2 FOR UPDATE OF l SKIP LOCKED) \
         RETURNING org_id, sandbox_id",
    )
    .bind(before)
    .bind(limit)
    .fetch_all(conn)
    .await?)
}

/// The sandboxes whose start is recorded here, and so has an owner or gets one.
pub async fn launching(conn: &mut PgConnection) -> Result<HashSet<String>> {
    Ok(
        sqlx::query_scalar("SELECT sandbox_id FROM swarm_pod_launches")
            .fetch_all(conn)
            .await?
            .into_iter()
            .collect(),
    )
}

/// Records what the start waits for (`None`: it goes on) and why; true when
/// it did not wait for that before.
pub async fn set_waiting(
    conn: &mut PgConnection,
    sandbox: &str,
    waiting: Option<(WaitFor, &str)>,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "UPDATE swarm_pod_launches l SET waiting_for = $2, reason = $3 \
         FROM (SELECT sandbox_id, waiting_for FROM swarm_pod_launches \
               WHERE sandbox_id = $1 FOR UPDATE) was \
         WHERE l.sandbox_id = was.sandbox_id \
         RETURNING was.waiting_for IS DISTINCT FROM $2",
    )
    .bind(sandbox)
    .bind(waiting.map(|(what, _)| what.as_str()))
    .bind(crate::jsonb::text_opt(waiting.map(|(_, reason)| reason)).as_deref())
    .fetch_optional(conn)
    .await?
    .unwrap_or(false))
}

/// What the start of `sandbox` waits for (`node`, `quota`, `api`) and why, if
/// it does.
pub async fn waiting(
    conn: &mut PgConnection,
    sandbox: &str,
) -> Result<Option<(String, Option<String>)>> {
    Ok(sqlx::query(
        "SELECT waiting_for, reason FROM swarm_pod_launches \
         WHERE sandbox_id = $1 AND waiting_for IS NOT NULL",
    )
    .bind(sandbox)
    .fetch_optional(conn)
    .await?
    .map(|row| Ok::<_, sqlx::Error>((row.try_get("waiting_for")?, row.try_get("reason")?)))
    .transpose()?)
}

/// Why the start of `sandbox` waits, if it does.
pub async fn waiting_reason(conn: &mut PgConnection, sandbox: &str) -> Result<Option<String>> {
    Ok(waiting(conn, sandbox).await?.and_then(|(_, r)| r))
}

/// If an older start of the same org is still waiting for namespace or org
/// quota, returns that head blocker's wait reason (`quota` or `org`).
/// Returns `None` when `sandbox` may ask for its pod.
pub async fn quota_blocker(conn: &mut PgConnection, sandbox: &str) -> Result<Option<WaitFor>> {
    let waiting: Option<String> = sqlx::query_scalar(
        "SELECT o.waiting_for FROM swarm_pod_launches me \
         JOIN swarm_pod_launches o ON o.org_id = me.org_id \
              AND (o.created_at, o.sandbox_id) < (me.created_at, me.sandbox_id) \
         JOIN sandboxes p ON p.id = o.sandbox_id AND p.state = 'creating' \
         WHERE me.sandbox_id = $1 AND o.waiting_for IN ('quota', 'org') \
         ORDER BY o.created_at, o.sandbox_id LIMIT 1",
    )
    .bind(sandbox)
    .fetch_optional(conn)
    .await?;
    Ok(waiting.as_deref().and_then(|w| match w {
        "quota" => Some(WaitFor::Quota),
        "org" => Some(WaitFor::Org),
        _ => None,
    }))
}

/// Whether `sandbox` may ask for its pod: no older start of its org is still
/// waiting for namespace quota or org concurrency quota.
pub async fn quota_turn(conn: &mut PgConnection, sandbox: &str) -> Result<bool> {
    Ok(quota_blocker(conn, sandbox).await?.is_none())
}

/// Records that `session` still wants a container, keeping its place.
pub async fn want(conn: &mut PgConnection, swarm: &str, session: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO swarm_sandbox_waits (swarm_id, session_id, org_id) \
         SELECT id, $2, org_id FROM swarms WHERE id = $1 \
         ON CONFLICT (swarm_id, session_id) DO UPDATE SET \
             since = CASE WHEN swarm_sandbox_waits.seen_at < now() - interval '10 minutes' \
                          THEN now() ELSE swarm_sandbox_waits.since END, \
             seen_at = now()",
    )
    .bind(swarm)
    .bind(session)
    .execute(conn)
    .await?;
    Ok(())
}

/// Whether `session` may take a free slot of `sandbox`: there are more of
/// them than members who have waited longer and still ask.
pub(crate) async fn slot_turn(
    conn: &mut PgConnection,
    swarm: &str,
    sandbox: &str,
    session: &str,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM swarm_sandbox_slots \
                 WHERE sandbox_id = $2 AND state = 'free') \
              > (SELECT count(*) FROM swarm_sandbox_waits o \
                 WHERE o.swarm_id = $1 AND o.session_id <> $3 \
                   AND o.seen_at > now() - interval '30 seconds' \
                   AND o.since < coalesce((SELECT m.since FROM swarm_sandbox_waits m \
                                           WHERE m.swarm_id = $1 AND m.session_id = $3), now()))",
    )
    .bind(swarm)
    .bind(sandbox)
    .bind(session)
    .fetch_one(conn)
    .await?)
}

/// Ends the wait of `session`: it has a container.
pub(crate) async fn served(conn: &mut PgConnection, swarm: &str, session: &str) -> Result<()> {
    sqlx::query("DELETE FROM swarm_sandbox_waits WHERE swarm_id = $1 AND session_id = $2")
        .bind(swarm)
        .bind(session)
        .execute(conn)
        .await?;
    Ok(())
}
