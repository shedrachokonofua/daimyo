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
    let row=sqlx::query("SELECT b.org_id,b.swarm_id,b.title,b.input,b.assignee,b.version,s.id sid FROM board_items b JOIN sessions s ON s.swarm_id=b.swarm_id AND s.swarm_alias=b.assignee AND s.state<>'closed' WHERE b.id=$1 AND b.status='open'").bind(id).fetch_optional(&mut *c).await?;
    let Some(r) = row else {
        fail(c, id, "member_unavailable").await?;
        return Ok(());
    };
    let sid: SessionId = parse_id("session", r.try_get("sid")?)?;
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

async fn fail(c: &mut PgConnection, id: &str, reason: &str) -> Result<()> {
    sqlx::query("UPDATE board_items SET status='failed',failure=jsonb_build_object('reason',$2::text),version=version+1 WHERE id=$1 AND completion IS NULL")
 .bind(id).bind(reason).execute(c).await?;
    Ok(())
}

/// CAS against completion, so a concurrent verdict wins unchanged.
pub async fn cancel(c: &mut PgConnection, ids: &[String], reason: &str) -> Result<()> {
    set_actor(c, "owner").await?;
    sqlx::query("UPDATE board_items SET status='canceled',steer_pending=status='in_progress',cancel_reason=$2,version=version+1 WHERE id=ANY($1) AND completion IS NULL")
 .bind(ids).bind(reason).execute(c).await?;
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
async fn settle(c: &mut PgConnection, ids: Vec<String>, reason: &str) -> Result<()> {
    for id in ids {
        let retry = matches!(reason, "lease_expired" | "abandoned" | "max_turns");
        if retry && sqlx::query("UPDATE board_items SET status='open',attempts=attempts+1,lease_expires_at=NULL,version=version+1 WHERE id=$1 AND attempts+1<max_attempts AND completion IS NULL")
 .bind(&id).execute(&mut *c).await?.rows_affected()>0{
 wake(c,&id).await?;
 }else{fail(c,&id,reason).await?;}
    }
    Ok(())
}

/// Only settle leases or deliveries belonging to the ending turn.
pub async fn end_turn(c: &mut PgConnection, task: &str, reason: &str) -> Result<()> {
    let ids=sqlx::query_scalar::<_,String>("SELECT b.id FROM board_items b JOIN sessions s ON s.swarm_id=b.swarm_id AND s.swarm_alias=b.assignee JOIN tasks t ON t.session_id=s.id
 WHERE t.id=$1 AND b.status IN ('open','in_progress') AND (b.status='in_progress' OR EXISTS(SELECT FROM session_job_deliveries d JOIN session_jobs j ON j.id=d.job_id WHERE d.claimed_by=t.id AND j.result->>'itemId'=b.id))
 AND NOT EXISTS(SELECT FROM approvals a WHERE (a.session_id=s.id OR a.task_id=t.id) AND a.state='open') FOR UPDATE OF b")
 .bind(task).fetch_all(&mut *c).await?;
    settle(c, ids, reason).await
}

/// Renew active leases, park approvals and settle abandoned leases.
pub async fn sweep(c: &mut PgConnection) -> Result<()> {
    sqlx::query("UPDATE board_items b SET status='failed',version=version+1,failure=jsonb_build_object('reason','delivery_failed')
       WHERE b.status='open' AND EXISTS (SELECT FROM session_job_deliveries d JOIN session_jobs j ON j.id=d.job_id
         WHERE j.result->>'itemId'=b.id AND d.state='refused' AND d.created_at>=b.updated_at)").execute(&mut *c).await?;
    sqlx::query("UPDATE board_items b SET status='failed',version=version+1,failure=jsonb_build_object('reason','member_unavailable')
       WHERE b.owner_run_id IS NOT NULL AND b.status IN ('open','in_progress') AND NOT EXISTS (SELECT FROM sessions s
         WHERE s.swarm_id=b.swarm_id AND s.swarm_alias=b.assignee AND s.state<>'closed')").execute(&mut *c).await?;

    sqlx::query("UPDATE board_items b SET lease_expires_at=now()+interval '15 minutes' FROM sessions s WHERE b.swarm_id=s.swarm_id AND b.assignee=s.swarm_alias AND b.status='in_progress' AND b.lease_expires_at<now()+interval '1 minute' AND (EXISTS(SELECT FROM tasks t WHERE t.session_id=s.id AND t.state='running') OR EXISTS(SELECT FROM approvals a WHERE a.session_id=s.id AND a.state='open'))").execute(&mut *c).await?;
    let expired=sqlx::query_scalar::<_,String>("SELECT id FROM board_items WHERE status='in_progress' AND lease_expires_at<=now() LIMIT 100 FOR UPDATE SKIP LOCKED").fetch_all(&mut *c).await?;
    settle(c, expired, "lease_expired").await
}

/// Retrieve item cancellations to steer into any running turns.
pub async fn steers(c: &mut PgConnection) -> Result<Vec<(String, String, String, String, String)>> {
    Ok(sqlx::query_as("UPDATE board_items b SET steer_pending=false FROM swarms s WHERE b.steer_pending AND b.assignee IS NOT NULL AND b.swarm_id=s.id RETURNING b.id,b.swarm_id,b.assignee,s.owner,b.org_id").fetch_all(c).await?)
}
