//! Machine history and checkpoints. Callers hold the host and instance locks
//! through preflight and commit. One statement takes the resource cut.
use crate::error::{Result, StoreError};
use crate::machines::EffectRow;
use serde_json::Value;
use sqlx::PgConnection;

/// Journal, inbox and resource positions at a quiet machine boundary. No
/// historical principal, live writer, grant or lease is restorable data.
pub async fn boundary(conn: &mut PgConnection, id: &str) -> Result<Option<Value>> {
    cut(conn, id, false).await
}

/// A repin preserves the inbox, live timers, registered operations and
/// approval identities. Only a held machine or a settled wait is eligible.
pub async fn upgrade_boundary(conn: &mut PgConnection, id: &str) -> Result<Option<Value>> {
    cut(conn, id, true).await
}

async fn cut(conn: &mut PgConnection, id: &str, upgrade: bool) -> Result<Option<Value>> {
    // Store writers serialize on the store row. Take these locks in stable
    // order before reading versions so a later apply cannot miss a write.
    sqlx::query(
        "SELECT d.name FROM data_stores d JOIN machine_instances m
        ON m.org_id=d.org_id AND m.host_kind=d.scope_kind AND m.host_id=d.scope_id
        WHERE m.id=$1 AND m.host_kind='session' ORDER BY d.name FOR UPDATE OF d",
    )
    .bind(id)
    .execute(&mut *conn)
    .await?;
    Ok(sqlx::query_scalar(r#"
        SELECT jsonb_build_object(
            'approvals',coalesce((SELECT jsonb_agg(jsonb_build_array(id,machine_key) ORDER BY id)
                FROM approvals WHERE machine_instance_id=m.id AND state='open'),'[]'),
            'parkedSignals',(SELECT count(*) FROM machine_inbox WHERE instance_id=m.id AND status='pending' AND kind='signal'),
            'parkedExternal',(SELECT count(*) FROM machine_inbox WHERE instance_id=m.id AND status='pending' AND kind='external'),
            'timers',(SELECT jsonb_agg(to_jsonb(t) ORDER BY t.name) FROM machine_timers t WHERE t.instance_id=m.id),
            'lifetime',m.lifetime_at,'epoch',m.epoch,'version',m.version,'journal',m.journal_seq,
            'inbox',m.next_seq-1,'effects',coalesce((SELECT max(seq) FROM execution_history WHERE instance_id=m.id),0),
            'resources',jsonb_build_object(
                'turn',CASE WHEN s.id IS NOT NULL THEN coalesce((SELECT max(turn) FROM tasks WHERE session_id=s.id AND superseded_at IS NULL),0) END,
                'nextTurn',s.next_turn,'workspace',s.snapshot_seq,
                'mounts',(SELECT jsonb_agg(jsonb_build_array(path,source_kind,source_name,version,mode,exclusions) ORDER BY path)
                          FROM vfs_mounts WHERE session_id=s.id),
                'stateStores',(SELECT jsonb_agg(name ORDER BY name) FROM data_stores
                    WHERE org_id=m.org_id AND scope_kind='session' AND scope_id=s.id AND kind='state' AND state='active'),
                'records',(SELECT jsonb_agg(jsonb_build_array(r.store,r.collection,r.id,r.version,r.deleted_at IS NULL,r.expires_at,d.kind) ORDER BY r.store,r.collection,r.id)
                    FROM data_stores d JOIN state_records r ON r.org_id=d.org_id AND r.store=d.name
                    WHERE d.state='active' AND m.host_kind='session' AND d.org_id=m.org_id AND d.scope_kind=m.host_kind AND d.scope_id=m.host_id),
                'docs',(SELECT jsonb_agg(jsonb_build_array(r.store,r.doc,r.seq) ORDER BY r.store,r.doc)
                    FROM data_stores d JOIN doc_crdt r ON r.org_id=d.org_id AND r.store=d.name
                    WHERE d.state='active' AND m.host_kind='session' AND d.org_id=m.org_id AND d.scope_kind=m.host_kind AND d.scope_id=m.host_id))
                || CASE WHEN $2 AND EXISTS (SELECT FROM vfs_mounts WHERE session_id=s.id AND live_epoch IS NOT NULL)
                    THEN '{"previewOnly":true}'::jsonb ELSE '{}'::jsonb END)
        FROM machine_instances m LEFT JOIN sessions s ON m.host_kind='session' AND s.id=m.host_id AND s.org_id=m.org_id
        WHERE m.id=$1 AND (m.status='active' OR ($2 AND m.status='faulted')) AND m.turn_task IS NULL
        AND NOT EXISTS (SELECT FROM session_restoring WHERE session_id=s.id)
        AND NOT EXISTS (SELECT FROM machine_effects WHERE instance_id=m.id AND status='pending'
            AND NOT ($2 AND ((uncertain AND EXISTS(SELECT FROM machine_operations o WHERE o.effect_id=machine_effects.id AND o.status='unknown')) OR (m.status='faulted' AND claimed_until IS NULL AND attempts=0))))
        AND NOT EXISTS (SELECT FROM machine_inbox WHERE instance_id=m.id AND status='pending'
            AND NOT ($2 AND (m.status='faulted' OR (NOT m.needs_pump AND kind IN ('signal','external')))))
        AND NOT EXISTS (SELECT FROM approvals WHERE machine_instance_id=m.id AND state='open'
            AND NOT ($2 AND kind='machine' AND machine_key IS NOT NULL))
        AND ($2 OR NOT EXISTS (SELECT FROM leases WHERE holder_instance=m.id))
        AND ($2 OR NOT EXISTS (SELECT FROM machine_timers WHERE instance_id=m.id))
        -- A graph-only upgrade keeps the live workspace intact. A rewind
        -- still requires every writer to have released its mount.
        AND NOT EXISTS (SELECT FROM vfs_mounts v WHERE v.session_id=s.id AND v.live_epoch IS NOT NULL
            AND NOT ($2 AND EXISTS (SELECT FROM swarm_sandbox_slots slot
                WHERE slot.session_id=s.id AND slot.state='bound' AND slot.prepared
                AND v.live_at='swarm-sandbox:'||slot.sandbox_id||'/'||slot.slot||'/'||s.id||':'||v.path)))
        AND NOT EXISTS (SELECT FROM tasks WHERE session_id=s.id AND ended_at IS NULL)
        "#).bind(id).bind(upgrade).fetch_optional(conn).await?)
}

/// Save the cut taken under the same lock, once the engine has checked it.
pub async fn checkpoint(conn: &mut PgConnection, id: &str, cut: &Value) -> Result<i64> {
    Ok(sqlx::query_scalar("INSERT INTO execution_checkpoints
        (org_id,instance_id,epoch,journal_seq,inbox_watermark,effect_watermark,revision,def_hash,definition,snapshot,resources)
        SELECT org_id,id,epoch,journal_seq,next_seq-1,($2->>'effects')::bigint,revision,def_hash,def,snapshot,$2->'resources'
        FROM machine_instances WHERE id=$1 AND version=($2->>'version')::bigint RETURNING id")
        .bind(id).bind(cut).fetch_one(conn).await?)
}

/// Lookup is always scoped to the authorized host.
pub async fn recorded(conn: &mut PgConnection, id: &str, checkpoint: i64) -> Result<Option<Value>> {
    Ok(sqlx::query_scalar(
        "SELECT to_jsonb(c) FROM execution_checkpoints c WHERE instance_id=$1 AND id=$2",
    )
    .bind(id)
    .bind(checkpoint)
    .fetch_optional(conn)
    .await?)
}

/// A bounded history page, including unresolved logical operations.
pub async fn history(conn: &mut PgConnection, id: &str, after: i64) -> Result<Value> {
    Ok(sqlx::query_scalar("SELECT jsonb_build_object(
        'events',coalesce((SELECT jsonb_agg(to_jsonb(e)-'org_id'-'instance_id' ORDER BY seq)
            FROM (SELECT * FROM execution_history WHERE instance_id=$1 AND seq>$2 ORDER BY seq LIMIT 100) e),'[]'),
        'uncertain',coalesce((SELECT jsonb_agg(id ORDER BY id) FROM machine_effects WHERE instance_id=$1 AND uncertain),'[]'),
        'uncertainOperations',coalesce((SELECT jsonb_agg(jsonb_build_object('id',id,
            'key',concat(instance_id,':',journal_seq,':',ordinal),'attempts',attempts,
            'name',effect->>'name') ORDER BY id) FROM machine_effects WHERE instance_id=$1 AND uncertain),'[]'),
        'checkpoints',coalesce((SELECT jsonb_agg(c ORDER BY id DESC) FROM
            (SELECT id,epoch,journal_seq,revision,created_at FROM execution_checkpoints WHERE instance_id=$1 ORDER BY id DESC LIMIT 100) c),'[]'))")
        .bind(id).bind(after).fetch_one(conn).await?)
}

/// Resolve one paused operation and report whether it was canceled.
/// Only live work may emit a callEnded receipt.
pub async fn reconcile(
    conn: &mut PgConnection,
    id: &str,
    effect: i64,
    ok: bool,
    actor: &str,
    evidence: &str,
) -> Result<(EffectRow, bool)> {
    let (journal_seq, ordinal, body, attempts, canceled) = sqlx::query_as(
        "UPDATE machine_effects SET uncertain=false,
        status=CASE WHEN $3 THEN 'applied' ELSE 'failed' END, applied_at=now(),
        result=jsonb_build_object('reconciledBy',$4::text,'evidence',$5::text,'ok',$3)
        WHERE instance_id=$1 AND id=$2 AND status='pending' AND uncertain
        RETURNING journal_seq,ordinal,effect,attempts,dispatch_canceled OR
                  EXISTS(SELECT FROM machine_dispatch_stops WHERE effect_id=$2)",
    )
    .bind(id)
    .bind(effect)
    .bind(ok)
    .bind(actor)
    .bind(crate::jsonb::text(evidence).as_ref())
    .fetch_optional(conn)
    .await?
    .ok_or(StoreError::StaleState)?;
    Ok((
        EffectRow {
            id: effect,
            instance_id: id.into(),
            journal_seq,
            ordinal,
            effect: body,
            attempts,
            reconcile: true,
        },
        canceled,
    ))
}

/// Play back committed decisions without running handlers or dispatching
/// effects. Do not include request bodies or raw inbox payloads.
pub async fn replay(conn: &mut PgConnection, id: &str, start: i64) -> Result<Vec<Value>> {
    Ok(sqlx::query_scalar(
        "SELECT jsonb_build_object('seq',seq,'from',from_state,'to',to_state,
        'handler',handler,'data',data,'at',created_at) FROM machine_journal
        WHERE instance_id=$1 AND seq>$2 ORDER BY seq LIMIT 100",
    )
    .bind(id)
    .bind(start)
    .fetch_all(conn)
    .await?)
}

/// Workspace publication follows the database commit. The same bytes or
/// deletion can be applied again after loss of the worker.
#[derive(serde::Serialize, serde::Deserialize)]
pub enum WorkspaceRestore {
    /// Publish the filtered journal manifest.
    Manifest {
        /// Org bucket.
        bucket: String,
        /// Session manifest key.
        key: String,
        /// Immutable target.
        body: Value,
    },
    /// Retire the prior volume before a replacement can use its name.
    Retire {
        /// Session namespace.
        namespace: String,
        /// Prior claim name.
        pvc: String,
    },
}

/// Enqueue once while holding the session lock.
pub async fn stage(conn: &mut PgConnection, id: &str, work: &WorkspaceRestore) -> Result<()> {
    sqlx::query("INSERT INTO session_restoring(session_id,org_id,work) SELECT id,org_id,$2 FROM sessions WHERE id=$1")
        .bind(id).bind(crate::jsonb::encode(work)?).execute(conn).await?;
    Ok(())
}

/// The caller keeps its transaction open through publication. A rollback
/// leaves the row visible. Concurrent publishers wait and recheck the row.
pub async fn take_restore(
    conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: &str,
) -> Result<Option<WorkspaceRestore>> {
    let work: Option<sqlx::types::Json<WorkspaceRestore>> =
        sqlx::query_scalar("DELETE FROM session_restoring WHERE session_id=$1 RETURNING work")
            .bind(id)
            .fetch_optional(&mut **conn)
            .await?;
    Ok(work.map(|json| json.0))
}

/// True until the workspace publication has committed.
pub async fn restoring(conn: &mut PgConnection, id: &str) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT EXISTS(SELECT FROM session_restoring WHERE session_id=$1)")
            .bind(id)
            .fetch_one(conn)
            .await?,
    )
}

/// Recover interrupted publications, including for idle cold sessions.
pub async fn interrupted(conn: &mut PgConnection) -> Result<Vec<String>> {
    Ok(
        sqlx::query_scalar("SELECT session_id FROM session_restoring ORDER BY created_at LIMIT 32")
            .fetch_all(conn)
            .await?,
    )
}

/// Inline writes settle with the decision, including a refused write whose
/// savepoint rolled back. Only records belonging to this session can rewind.
pub async fn record_write(
    conn: &mut PgConnection,
    instance: &str,
    seq: i64,
    ordinal: i32,
    store: &str,
    written: bool,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO execution_history(org_id,instance_id,epoch,journal_seq,ordinal,
            attempt,operation,scope,retry,reversal,phase)
         SELECT m.org_id,m.id,m.epoch,$2,$3,1,'storeWrite',
            CASE WHEN d.name IS NULL THEN 'shared' ELSE 'private' END,'idempotent',
            CASE WHEN d.name IS NOT NULL AND $5 THEN 'restore' ELSE 'none' END,
            CASE WHEN $5 THEN 'completed' ELSE 'failed' END
         FROM machine_instances m LEFT JOIN data_stores d
           ON m.host_kind='session' AND d.scope_kind='session' AND m.host_id=d.scope_id
           AND d.org_id=m.org_id AND (d.name=$4 OR (d.kind='state' AND d.fork_of=$4)) WHERE m.id=$1",
    )
    .bind(instance)
    .bind(seq)
    .bind(ordinal)
    .bind(store)
    .bind(written)
    .execute(conn)
    .await?;
    Ok(())
}
