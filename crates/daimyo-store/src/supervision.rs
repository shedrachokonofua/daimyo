//! Supervision facts are host records, independent of the pinned CEL program.
use crate::Result;
use serde_json::{Value, json};
use sqlx::PgConnection;

/// Install a one-way fault latch. Never runs an exit action or releases a lease.
pub async fn fault(
    conn: &mut PgConnection,
    id: &str,
    code: &str,
    event: Option<&str>,
) -> Result<()> {
    latch(conn, id, code, event, None).await
}

/// The [`fault`] latch for a dead-lettered event, with why when it is known.
///
/// `cause` is the serialized `daimyo_machine::Cause` (`reasonCode`, `grant`).
/// The fault leaves the database through alerts and notices, so nothing else
/// may be passed here: no error text, event data or expression.
pub async fn dead_letter(
    conn: &mut PgConnection,
    id: &str,
    event: &str,
    cause: Option<&Value>,
) -> Result<()> {
    latch(conn, id, "deadLetter", Some(event), cause).await
}

async fn latch(
    conn: &mut PgConnection,
    id: &str,
    code: &str,
    event: Option<&str>,
    cause: Option<&Value>,
) -> Result<()> {
    sqlx::query("UPDATE machine_instances SET status='faulted',needs_pump=false,version=version+1,
        fault=coalesce($4::jsonb,'{}'::jsonb) || jsonb_build_object('code',$2::text,'eventId',$3::text,'state',state,'journal',journal_seq,'at',now()),
        updated_at=now() WHERE id=$1 AND status='active'")
        .bind(id).bind(crate::jsonb::text(code).as_ref()).bind(crate::jsonb::text_opt(event).as_deref())
        .bind(cause).execute(conn).await?;
    Ok(())
}

/// A replacement definition can tighten but never renew the lifetime.
pub async fn lifetime(conn: &mut PgConnection, id: &str, seconds: u64) -> Result<()> {
    sqlx::query("UPDATE machine_instances SET lifetime_at=least(lifetime_at,created_at+$2*interval '1 second') WHERE id=$1 AND (lifetime_at IS NULL OR lifetime_at>created_at+$2*interval '1 second')")
        .bind(id).bind(seconds as f64).execute(conn).await?;
    Ok(())
}

/// Invalidate dispatch under the host lock, preserving the original fault
/// and leaving reservations for ambiguous writes until reconciliation.
pub async fn drain(conn: &mut PgConnection, id: &str, actor: &str) -> Result<Value> {
    fault(conn, id, "recoveryDrain", None).await?;
    let changed=sqlx::query("UPDATE machine_instances SET recovery_hold=true,version=version+1 WHERE id=$1 AND NOT recovery_hold")
        .bind(id).execute(&mut *conn).await?;
    if changed.rows_affected() > 0 {
        alert(conn, id, "dispatchStopped", json!({"actor":actor})).await?;
    }
    crate::machines::cancel_dispatch(conn, id, None).await?;
    health(conn, id).await
}

/// Only expose metadata, never another caller's operation result.
pub async fn health(conn: &mut PgConnection, id: &str) -> Result<Value> {
    Ok(sqlx::query_scalar("SELECT jsonb_build_object('since',waiting_since,'fault',fault,'deadline',lifetime_at,
        'waitingFor',jsonb_build_object(
        'draining',m.recovery_hold,'turn',m.turn_task,
        'approvals',ARRAY(SELECT id FROM approvals WHERE machine_instance_id=m.id AND kind='machine' AND state='open' ORDER BY id LIMIT 64),
        'calls',ARRAY(SELECT id FROM machine_effects WHERE instance_id=m.id AND status='pending' AND effect->>'effect' IN ('call','prepareSandbox') ORDER BY id LIMIT 64),
        'effects',ARRAY(SELECT id FROM machine_effects WHERE instance_id=m.id AND status='pending' AND effect->>'effect' NOT IN ('call','prepareSandbox') ORDER BY id LIMIT 64),
        'boardItems',ARRAY(SELECT id FROM (
            SELECT b.id FROM board_items b
              WHERE m.host_kind='swarm' AND b.org_id=m.org_id AND b.swarm_id=m.host_id AND b.completion IS NULL
            UNION ALL
            SELECT b.id FROM sessions s
              JOIN board_items b ON b.org_id=m.org_id AND b.swarm_id=s.swarm_id AND b.assignee=s.swarm_alias AND b.completion IS NULL
              WHERE m.host_kind='session' AND s.id=m.host_id
        ) bi ORDER BY id LIMIT 64),
        'eventKinds',ARRAY(SELECT DISTINCT handler#>>'{event,kind}' FROM jsonb_array_elements(m.def->'states'->m.state->'on') handler ORDER BY 1)),
        'stateDeadline',(SELECT due_at FROM machine_timers WHERE instance_id=m.id AND kind='timeout'),
        'nextCheck',least((SELECT min(probe_at) FROM machine_effects WHERE instance_id=m.id AND probe_at IS NOT NULL),
            (SELECT min(not_before) FROM machine_effects WHERE instance_id=m.id AND status='pending' AND NOT uncertain AND isfinite(not_before)),
            (SELECT min(deadline) FROM machine_operations WHERE instance_id=m.id AND status='unknown' AND NOT escalated),
            (SELECT min(due_at) FROM machine_timers WHERE instance_id=m.id),lifetime_at),
        'operations',coalesce((SELECT jsonb_agg(jsonb_build_object('effect',effect_id,'status',status,'resource',resource,'deadline',deadline))
            FROM machine_operations WHERE instance_id=m.id AND status IN ('pending','unknown')),'[]'),
        'alerts',coalesce((SELECT jsonb_agg(a ORDER BY id DESC) FROM
            (SELECT id,reason,detail,created_at FROM machine_alerts WHERE instance_id=m.id ORDER BY id DESC LIMIT 20) a),'[]'))
        FROM machine_instances m WHERE id=$1").bind(id).fetch_one(conn).await?)
}

/// Run even when no instance is pumpable. The deadline is a host timer and
/// cannot be shadowed by an alarm, a looping transition or a CEL error.
pub async fn sweep(conn: &mut PgConnection) -> Result<bool> {
    let closed=sqlx::query("UPDATE machine_instances SET status='closed',updated_at=now()
        WHERE id IN (SELECT m.id FROM machine_instances m WHERE status='draining'
            AND NOT EXISTS(SELECT FROM machine_operations o WHERE o.instance_id=m.id AND o.status IN ('pending','unknown'))
            LIMIT 64 FOR UPDATE SKIP LOCKED)").execute(&mut *conn).await?;
    let due:Vec<String>=sqlx::query_scalar("UPDATE machine_instances SET lifetime_reported=true WHERE id IN (
        SELECT id FROM machine_instances WHERE status IN ('active','faulted') AND NOT lifetime_reported AND lifetime_at<=now()
        ORDER BY lifetime_at LIMIT 64 FOR UPDATE SKIP LOCKED) RETURNING id").fetch_all(&mut *conn).await?;
    for id in &due {
        fault(conn, id, "lifetime", None).await?;
        alert(conn, id, "lifetime", json!({})).await?;
    }
    // An approval exemption lasts only as long as the question. Give the
    // pump a chance to process an answer before checking the next wait.
    let orphaned: Vec<String> = sqlx::query_scalar(
        "SELECT m.id FROM machine_instances m
        WHERE m.status='active' AND m.def->>'version'='2' AND NOT m.needs_pump
        AND m.def->'states'->m.state->'timeout' IS NULL
        AND NOT EXISTS(SELECT FROM approvals a WHERE a.machine_instance_id=m.id AND a.kind='machine' AND a.state='open')
        AND NOT EXISTS(SELECT FROM machine_effects e WHERE e.instance_id=m.id AND e.status='pending'
            AND e.effect->>'effect'='requestApproval')
        LIMIT 64 FOR UPDATE OF m SKIP LOCKED",
    )
    .fetch_all(&mut *conn)
    .await?;
    for id in &orphaned {
        fault(conn, id, "missingQuestion", None).await?;
    }
    // A lost response never authorizes another mutation. Probe through the
    // ordinary read path, with the original capabilities and fresh grants.
    let pending: Vec<(String, String, i64, i64, Value)> = sqlx::query_as(
        "SELECT m.id,m.org_id,m.journal_seq,o.effect_id,e.effect
        FROM machine_operations o JOIN machine_instances m ON m.id=o.instance_id
        JOIN machine_effects e ON e.id=o.effect_id
        WHERE o.status='unknown' AND NOT o.probe_scheduled AND NOT m.recovery_hold AND m.status IN ('active','faulted')
        ORDER BY o.effect_id LIMIT 32 FOR UPDATE OF m,o SKIP LOCKED",
    )
    .fetch_all(&mut *conn)
    .await?;
    for (id, org, seq, effect, original) in &pending {
        let request = &original["request"];
        let probe = json!({"effect":"call","probeFor":effect,"name":"operationProbe","attempts":1,
            "capabilities":original["capabilities"],"timeoutSecs":original["timeoutSecs"],
            "request":{"method":"GET","grant":request["grant"],"path":request["path"]}});
        crate::machines::push_effect(conn, id, org, *seq, &probe).await?;
        sqlx::query("UPDATE machine_operations SET probe_scheduled=true WHERE effect_id=$1")
            .bind(effect)
            .execute(&mut *conn)
            .await?;
    }
    let unknown:Vec<(String,i64)>=sqlx::query_as("UPDATE machine_operations SET escalated=true WHERE effect_id IN
        (SELECT effect_id FROM machine_operations WHERE status='unknown' AND NOT escalated AND deadline<=now()
        ORDER BY deadline LIMIT 64 FOR UPDATE SKIP LOCKED) RETURNING instance_id,effect_id").fetch_all(&mut *conn).await?;
    for (id, effect) in &unknown {
        alert(conn, id, "evidenceRequired", json!({"effect":effect})).await?;
        fault(conn, id, "operationUnknown", None).await?;
    }
    let probes:Vec<(i64,String,String,i64,Option<Value>)>=sqlx::query_as(
        "SELECT e.id,m.id,m.org_id,e.journal_seq,
            CASE WHEN NOT m.recovery_hold AND m.status IN ('active','faulted') AND m.snapshot->'visit'=e.effect->'visit'
              AND e.retry_policy='safe' THEN jsonb_set(e.effect,'{every,round}',
                 to_jsonb(least(20,coalesce((e.effect#>>'{every,round}')::int,0)+1))) END
         FROM machine_effects e JOIN machine_instances m ON m.id=e.instance_id WHERE e.probe_at<=now()
         ORDER BY e.probe_at LIMIT 64 FOR UPDATE OF m,e SKIP LOCKED")
        .fetch_all(&mut *conn).await?;
    for (effect, id, org, seq, body) in &probes {
        sqlx::query("UPDATE machine_effects SET probe_at=NULL WHERE id=$1")
            .bind(effect)
            .execute(&mut *conn)
            .await?;
        if let Some(body) = body {
            crate::machines::push_effect(conn, id, org, *seq, body).await?;
        }
    }
    Ok(!orphaned.is_empty()
        || closed.rows_affected() > 0
        || !pending.is_empty()
        || !due.is_empty()
        || !unknown.is_empty()
        || !probes.is_empty())
}

/// Record an alert in the producer transaction.
pub async fn alert(conn: &mut PgConnection, id: &str, reason: &str, detail: Value) -> Result<()> {
    sqlx::query("INSERT INTO machine_alerts(org_id,instance_id,reason,detail) SELECT org_id,id,$2,$3 FROM machine_instances WHERE id=$1")
        .bind(id).bind(crate::jsonb::text(reason).as_ref()).bind(crate::jsonb::value(&detail)?.as_ref()).execute(conn).await?;
    Ok(())
}

/// Route one alert batch through the standard JetStream outbox.
pub async fn publish(conn: &mut PgConnection) -> Result<bool> {
    use daimyo_types::events::{CloudEvent, subject_token};
    let rows:Vec<(i64,String,String,String,Value)>=sqlx::query_as("SELECT a.id,m.org_id,m.project,m.id,
        jsonb_build_object('instanceId',m.id,'hostId',m.host_id,'owner',coalesce(w.owner,s.owner),'parent',s.swarm_id,
        'reason',a.reason,'detail',a.detail,'at',a.created_at)
        FROM machine_alerts a JOIN machine_instances m ON m.id=a.instance_id
        LEFT JOIN sessions s ON m.host_kind='session' AND s.id=m.host_id
        LEFT JOIN swarms w ON m.host_kind='swarm' AND w.id=m.host_id
        WHERE NOT a.published ORDER BY a.id LIMIT 64 FOR UPDATE OF a SKIP LOCKED").fetch_all(&mut *conn).await?;
    for (seq, org, project, id, data) in &rows {
        if let Some(parent) = data["parent"].as_str()
            && let Some(target) = crate::machines::get_by_host(conn, "swarm", parent).await?
            && target.def["version"] == 2
            && matches!(target.status.as_str(), "active" | "faulted")
        {
            crate::machines::deliver(
                conn,
                &target.id,
                org,
                &crate::machines::NewItem {
                    id: ulid::Ulid::generate().to_string(),
                    kind: "member".into(),
                    name: Some("alert".into()),
                    payload: data.clone(),
                    author_kind: "engine".into(),
                    trust: "private".into(),
                    sender: Some(id.clone()),
                    hop: 0,
                    dedupe_key: Some(format!("member-alert:{seq}")),
                },
            )
            .await?;
        }
        let event = CloudEvent::new(
            format!("/orgs/{org}/projects/{project}"),
            format!("machines/{id}"),
            "daimyo.machine.alert.v1",
            *seq,
            data.clone(),
        );
        let subject = format!(
            "daimyo.{}.machines.{}.{}.alert",
            subject_token(org),
            subject_token(project),
            subject_token(id)
        );
        crate::outbox::insert(conn, org, &subject, &json!(event)).await?;
        sqlx::query("UPDATE machine_alerts SET published=true WHERE id=$1")
            .bind(seq)
            .execute(&mut *conn)
            .await?;
    }
    Ok(!rows.is_empty())
}
