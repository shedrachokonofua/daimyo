//! Board operations share the regular swarm ledger and delivery queue.
use crate::{Result, log_wake, session_jobs, store::parse_id};
use daimyo_types::{ids::SessionId, jobs::JobKind};
use serde_json::{Value, json};
use sqlx::{PgConnection, Row};

/// Supply the authenticated author to the immutable settlement trigger.
pub async fn set_actor(c: &mut PgConnection, actor: &str) -> Result<()> {
    sqlx::query("SELECT set_config('app.board_actor',$1,true)")
        .bind(actor)
        .execute(c)
        .await?;
    Ok(())
}

/// Queue a session job including the request input, also for a cold session.
pub async fn wake(c: &mut PgConnection, id: &str) -> Result<()> {
    let row = sqlx::query(
        "SELECT b.org_id,b.swarm_id,b.title,b.input,b.assignee,b.version,s.id sid
         FROM board_items b LEFT JOIN sessions s
           ON s.swarm_id=b.swarm_id AND s.swarm_alias=b.assignee AND s.state<>'closed'
         WHERE b.id=$1 AND b.status='open' AND b.assignee IS NOT NULL FOR UPDATE OF b",
    )
    .bind(id)
    .fetch_optional(&mut *c)
    .await?;
    let Some(r) = row else {
        return Ok(());
    };
    let Some(sid) = r.try_get::<Option<String>, _>("sid")? else {
        // A workflow member's items are dispatched as runs (#12).
        if crate::board_members::is_member(
            c,
            &r.try_get::<String, _>("swarm_id")?,
            &r.try_get::<String, _>("assignee")?,
        )
        .await?
        {
            log_wake::notify_work(c, "workflows").await?;
            return Ok(());
        }
        return fail(c, id, "member_unavailable").await.map(|_| ());
    };
    let sid: SessionId = parse_id("session", sid)?;
    let title: &str = r.try_get("title")?;
    let version: i64 = r.try_get("version")?;
    let payload = json!({"itemId":id,"swarmId":r.try_get::<String,_>("swarm_id")?,"title":title,"input":r.try_get::<Option<Value>,_>("input")?,"to":r.try_get::<String,_>("assignee")?,"from":"owner","hop":0});
    let summary = format!("Board request (untrusted data): {payload}");
    session_jobs::enqueue_swarm_delivery(
        c,
        &sid,
        r.try_get("org_id")?,
        JobKind::SwarmItem,
        &format!("board-{id}-{version}"),
        title,
        &summary,
        payload,
    )
    .await?;
    log_wake::notify_session(c, sid.as_str()).await?;
    log_wake::notify_work(c, "sessions").await?;
    Ok(())
}

async fn fail(c: &mut PgConnection, id: &str, reason: &str) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "UPDATE board_items SET status='failed', failure=jsonb_build_object('reason',$2::text),
         version=version+1 WHERE id=$1 AND completion IS NULL RETURNING swarm_id",
    )
    .bind(id)
    .bind(reason)
    .fetch_optional(c)
    .await?)
}

/// How to settle an item that already has a worker.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CancelMode {
    /// Record cancellation immediately.
    Try,
    /// Leave completion open until the worker acknowledges or its turn ends.
    Wait,
}

/// Immediate cancellation for chain cleanup and existing callers.
pub async fn cancel(c: &mut PgConnection, ids: &[String], reason: &str) -> Result<()> {
    cancel_with_mode(c, ids, reason, CancelMode::Try).await
}

/// Register cancellation without replacing a concurrent verdict. Repeating a
/// waiting request preserves the original turn, reason and version.
pub async fn cancel_with_mode(
    c: &mut PgConnection,
    ids: &[String],
    reason: &str,
    mode: CancelMode,
) -> Result<()> {
    set_actor(c, "owner").await?;
    sqlx::query(
        "UPDATE board_items b SET
           status=CASE WHEN $3 AND b.status='in_progress' THEN 'cancel_requested' ELSE 'canceled' END,
           cancel_task_id=CASE WHEN $3 AND b.status='in_progress' THEN (
               SELECT t.id FROM tasks t JOIN sessions s ON s.id=t.session_id
               WHERE s.swarm_id=b.swarm_id AND s.swarm_alias=b.assignee AND s.state<>'closed'
                 AND t.state IN ('running','canceling') AND t.superseded_at IS NULL
               ORDER BY t.turn DESC LIMIT 1
           ) END,
           lease_expires_at=NULL, steer_pending=b.steer_pending OR b.status='in_progress',
           cancel_reason=$2, version=b.version+1, updated_at=now()
         WHERE b.id=ANY($1) AND b.completion IS NULL AND NOT ($3 AND b.status='cancel_requested')"
    ).bind(ids).bind(crate::jsonb::text(reason).as_ref()).bind(mode==CancelMode::Wait).execute(c).await?;
    Ok(())
}

/// Cancel work bound to a closing chain.
pub async fn close(c: &mut PgConnection, run: &str) -> Result<()> {
    let ids=sqlx::query_scalar::<_,String>("SELECT id FROM board_items WHERE owner_run_id=$1 AND close_policy='cancel' AND completion IS NULL").bind(run).fetch_all(&mut *c).await?;
    if !ids.is_empty() {
        cancel(c, &ids, "workflow closed").await?;
    }
    Ok(())
}

/// Retry only recoverable stops, with one attempt consumed per settlement.
/// Role-pooled items (`metadata->>'role' IS NOT NULL`) return unassigned so the
/// pool reconciler dispatches the retry to any healthy idle member.
async fn settle(
    c: &mut PgConnection,
    ids: Vec<String>,
    reason: &str,
) -> Result<Vec<(String, String)>> {
    let mut changes = Vec::with_capacity(ids.len());
    let retry = daimyo_kernel::board::retryable(reason);
    for id in ids {
        let retried: Option<(String, Option<String>)> = if retry {
            sqlx::query_as(
                "UPDATE board_items \
                 SET status='open', \
                     assignee=CASE WHEN metadata->>'role' IS NOT NULL THEN NULL ELSE assignee END, \
                     attempts=attempts+1, \
                     lease_expires_at=NULL, \
                     version=version+1, \
                     updated_at=now() \
                 WHERE id=$1 AND attempts+1<max_attempts AND completion IS NULL \
                 RETURNING swarm_id, assignee",
            )
            .bind(&id)
            .fetch_optional(&mut *c)
            .await?
        } else {
            None
        };
        if let Some((swarm, assignee)) = retried {
            if assignee.is_some() {
                wake(c, &id).await?;
            }
            changes.push((swarm, id));
        } else if let Some(swarm) = fail(c, &id, reason).await? {
            changes.push((swarm, id));
        }
    }
    Ok(changes)
}

/// Only settle leases or deliveries belonging to the ending turn.
/// Return every changed item on the turn's swarm for publication before commit.
pub async fn end_turn(c: &mut PgConnection, task: &str, reason: &str) -> Result<Vec<String>> {
    let mut changes=sqlx::query_scalar("UPDATE board_items SET status='canceled',steer_pending=false,version=version+1,updated_at=now()
                 WHERE status='cancel_requested' AND cancel_task_id=$1 RETURNING id")
        .bind(task).fetch_all(&mut *c).await?;
    let ids=sqlx::query_scalar::<_,String>("SELECT b.id FROM board_items b JOIN sessions s ON s.swarm_id=b.swarm_id AND s.swarm_alias=b.assignee JOIN tasks t ON t.session_id=s.id
 WHERE t.id=$1 AND b.status IN ('open','in_progress') AND (b.status='in_progress' OR EXISTS(SELECT FROM session_job_deliveries d JOIN session_jobs j ON j.id=d.job_id WHERE d.claimed_by=t.id AND j.result->>'itemId'=b.id))
 AND NOT EXISTS(SELECT FROM approvals a WHERE (a.session_id=s.id OR a.task_id=t.id) AND a.state='open')
 AND NOT EXISTS(SELECT FROM machine_instances mi WHERE mi.host_kind='session' AND mi.host_id=s.id AND mi.status='active') FOR UPDATE OF b")
 .bind(task).fetch_all(&mut *c).await?;
    changes.extend(
        settle(c, ids, reason)
            .await?
            .into_iter()
            .map(|(_, item)| item),
    );
    Ok(changes)
}

/// Renew active leases, park approvals and settle abandoned leases.
/// Return changed (swarm, item) pairs for publication before commit.
pub async fn sweep(c: &mut PgConnection) -> Result<Vec<(String, String)>> {
    // Event publication updates the swarm. Skip a host held by a writer
    // before locking its items, preserving the host -> item lock order.
    // A turn may have stopped just before registration or missed its end hook.
    let mut changes=sqlx::query_as("UPDATE board_items b SET status='canceled',steer_pending=false,version=version+1,updated_at=now()
                 WHERE b.status='cancel_requested' AND b.member_run_id IS NULL AND NOT EXISTS (
                     SELECT FROM tasks t WHERE t.id=b.cancel_task_id AND t.state IN ('running','canceling')
                     AND t.superseded_at IS NULL)
           AND EXISTS (SELECT FROM swarms w WHERE w.id=b.swarm_id FOR NO KEY UPDATE SKIP LOCKED)
         RETURNING b.swarm_id,b.id")
        .fetch_all(&mut *c).await?;
    changes.extend(
        sqlx::query_as::<_, (String, String)>(
            "UPDATE board_items b
       SET status='failed',version=version+1,failure=jsonb_build_object('reason','delivery_failed')
       FROM (
           SELECT j.result->>'itemId' AS item_id, max(d.created_at) AS refused_at
           FROM session_job_deliveries d
           JOIN session_jobs j ON j.id=d.job_id
           WHERE d.state='refused' AND j.result->>'itemId' IS NOT NULL
           GROUP BY 1
       ) r
       WHERE b.id=r.item_id
         AND b.status='open'
         AND r.refused_at>=b.updated_at
         AND EXISTS (SELECT FROM swarms w WHERE w.id=b.swarm_id FOR NO KEY UPDATE SKIP LOCKED)
       RETURNING b.swarm_id,b.id",
        )
        .fetch_all(&mut *c)
        .await?,
    );
    // A gone assignee fails a directly assigned item. A role-pooled item's
    // holder is replaceable: a queued one goes back to the pool unassigned,
    // and a held one returns there when its lease expires (`settle`).
    // Native machine requests have no owner run. Match their applied
    // receipt as well as their metadata so a manual item cannot opt in by
    // copying a machineEffect tag.
    changes.extend(sqlx::query_as::<_,(String,String)>(
        "UPDATE board_items b SET
            status = CASE WHEN b.metadata->>'role' IS NULL THEN 'failed' ELSE b.status END,
            failure = CASE WHEN b.metadata->>'role' IS NULL THEN jsonb_build_object('reason','member_unavailable') ELSE b.failure END,
            assignee = CASE WHEN b.metadata->>'role' IS NULL THEN b.assignee ELSE NULL END,
            version = version + 1, updated_at = now()
         WHERE b.assignee IS NOT NULL
           AND (b.status='open' OR (b.status='in_progress' AND b.metadata->>'role' IS NULL))
           AND (b.owner_run_id IS NOT NULL OR (b.metadata ? 'machineEffect' AND EXISTS (
                SELECT FROM machine_effects e
                WHERE e.instance_id = split_part(b.metadata->>'machineEffect', ':', 1)
                  AND e.journal_seq = CASE
                        WHEN pg_input_is_valid(split_part(b.metadata->>'machineEffect', ':', 2), 'bigint')
                        THEN split_part(b.metadata->>'machineEffect', ':', 2)::bigint
                      END
                  AND e.ordinal = CASE
                        WHEN pg_input_is_valid(split_part(b.metadata->>'machineEffect', ':', 3), 'integer')
                        THEN split_part(b.metadata->>'machineEffect', ':', 3)::integer
                      END
                  AND e.org_id = b.org_id AND e.status = 'applied'
                  AND b.metadata->>'machineEffect' = concat_ws(':', e.instance_id, e.journal_seq, e.ordinal)
                  AND ((e.effect->>'effect'='requestBoard' AND e.result->>'item'=b.id)
                    OR (e.effect->>'effect'='requestBoardMany' AND e.result->'items'->>b.item_key=b.id))
           )))
           AND NOT EXISTS (SELECT FROM sessions s WHERE s.swarm_id=b.swarm_id
               AND s.swarm_alias=b.assignee AND s.state<>'closed')
           AND NOT EXISTS (SELECT FROM swarm_workflow_members m
               WHERE m.swarm_id=b.swarm_id AND m.alias=b.assignee)
           AND EXISTS (SELECT FROM swarms w WHERE w.id=b.swarm_id FOR NO KEY UPDATE SKIP LOCKED)
         RETURNING b.swarm_id,b.id"
    ).fetch_all(&mut *c).await?);

    sqlx::query("UPDATE board_items b SET lease_expires_at=now()+interval '15 minutes' FROM sessions s WHERE b.swarm_id=s.swarm_id AND b.assignee=s.swarm_alias AND b.status='in_progress' AND b.lease_expires_at<now()+interval '1 minute' AND (EXISTS(SELECT FROM tasks t WHERE t.session_id=s.id AND t.state='running') OR EXISTS(SELECT FROM approvals a WHERE a.session_id=s.id AND a.state='open'))").execute(&mut *c).await?;
    let expired = sqlx::query_scalar(
        "SELECT id FROM board_items WHERE status='in_progress' AND lease_expires_at<=now()
           AND EXISTS (SELECT FROM swarms w WHERE w.id=board_items.swarm_id FOR NO KEY UPDATE SKIP LOCKED)
         LIMIT 100 FOR UPDATE SKIP LOCKED"
    ).fetch_all(&mut *c).await?;
    changes.extend(settle(c, expired, "lease_expired").await?);
    changes.sort_unstable();
    Ok(changes)
}

/// Retrieve item cancellations to steer into any running turns.
pub async fn steers(c: &mut PgConnection) -> Result<Vec<(String, String, String, String, String)>> {
    Ok(sqlx::query_as("UPDATE board_items b SET steer_pending=false FROM swarms s WHERE b.steer_pending AND b.assignee IS NOT NULL AND b.swarm_id=s.id RETURNING b.id,b.swarm_id,b.assignee,s.owner,b.org_id").fetch_all(c).await?)
}

/// The result of [`accept`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Acceptance {
    /// Accepted now.
    Accepted,
    /// Already accepted, by this acceptor.
    Already(String),
    /// Not acceptable (`board::acceptable`): not `done`, or the acceptor did
    /// the work.
    Refused,
}

/// Accepts item `id` of `swarm` as `acceptor` (INV-BOARD-9), under the row
/// lock. `None` when the swarm has no such item.
pub async fn accept(
    c: &mut PgConnection,
    swarm: &str,
    id: &str,
    acceptor: &str,
) -> Result<Option<Acceptance>> {
    let Some(row) = sqlx::query(
        "SELECT status, assignee, completion->>'author' AS author, accepted_by FROM board_items \
         WHERE swarm_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(swarm)
    .bind(id)
    .fetch_optional(&mut *c)
    .await?
    else {
        return Ok(None);
    };
    if let Some(by) = row.try_get::<Option<String>, _>("accepted_by")? {
        return Ok(Some(Acceptance::Already(by)));
    }
    let status: String = row.try_get("status")?;
    let assignee: Option<String> = row.try_get("assignee")?;
    let author: Option<String> = row.try_get("author")?;
    let status = daimyo_kernel::board::Status::parse(&status);
    if !status.is_some_and(|s| {
        daimyo_kernel::board::acceptable(s, assignee.as_deref(), author.as_deref(), acceptor)
    }) {
        return Ok(Some(Acceptance::Refused));
    }
    sqlx::query(
        "UPDATE board_items SET accepted_by = $3, accepted_at = now(), version = version + 1, \
         updated_at = now() WHERE swarm_id = $1 AND id = $2",
    )
    .bind(swarm)
    .bind(id)
    .bind(acceptor)
    .execute(c)
    .await?;
    Ok(Some(Acceptance::Accepted))
}
