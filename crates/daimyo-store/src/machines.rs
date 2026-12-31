//! Machine instances, their unified inbox, journal, effects outbox and
//! timers (roadmap #2, #5, #6).
//!
//! A host commits one kernel decision with [`commit`]: the inbox
//! settlement, the journal row, the outbox effects, the timers and the
//! compare-and-swap snapshot write share the caller's transaction, so a
//! crash leaves either all of a transition or none of it.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::Row;
use sqlx::postgres::{PgConnection, PgRow};

use crate::error::{Result, StoreError};

/// One machine instance.
#[derive(Clone, Debug, PartialEq)]
pub struct InstanceRow {
    /// Instance id.
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// Project.
    pub project: String,
    /// `session` or `swarm`.
    pub host_kind: String,
    /// The session or swarm id.
    pub host_id: String,
    /// The pinned definition.
    pub def: Value,
    /// Its hash.
    pub def_hash: String,
    /// The agent revision it was pinned with, for sessions.
    pub revision: Option<String>,
    /// The kernel snapshot.
    pub snapshot: Value,
    /// The active state (denormalized from the snapshot).
    pub state: String,
    /// `active`, `completed`, `failed` or `closed`.
    pub status: String,
    /// The host capability ceiling.
    pub ceiling: Value,
    /// The principal effects act as.
    pub principal: Value,
    /// The turn the machine waits on.
    pub turn_task: Option<String>,
    /// A swarm machine's declared role pools.
    pub roles: Value,
    /// CAS version.
    pub version: i64,
    /// Journal sequence of the last committed decision.
    pub journal_seq: i64,
    /// Whether pending work awaits evaluation.
    pub needs_pump: bool,
    /// Created.
    pub created_at: DateTime<Utc>,
    /// Last written.
    pub updated_at: DateTime<Utc>,
}

macro_rules! instance_columns {
    () => {
        "id, org_id, project, host_kind, host_id, def, def_hash, revision, snapshot, state, status, \
         ceiling, principal, turn_task, roles, version, journal_seq, needs_pump, created_at, updated_at"
    };
}

fn instance(row: PgRow) -> Result<InstanceRow> {
    Ok(InstanceRow {
        id: row.try_get("id")?,
        org_id: row.try_get("org_id")?,
        project: row.try_get("project")?,
        host_kind: row.try_get("host_kind")?,
        host_id: row.try_get("host_id")?,
        def: row.try_get("def")?,
        def_hash: row.try_get("def_hash")?,
        revision: row.try_get("revision")?,
        snapshot: row.try_get("snapshot")?,
        state: row.try_get("state")?,
        status: row.try_get("status")?,
        ceiling: row.try_get("ceiling")?,
        principal: row.try_get("principal")?,
        turn_task: row.try_get("turn_task")?,
        roles: row.try_get("roles")?,
        version: row.try_get("version")?,
        journal_seq: row.try_get("journal_seq")?,
        needs_pump: row.try_get("needs_pump")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

/// A new instance.
#[derive(Clone, Debug, PartialEq)]
pub struct NewInstance {
    /// Id.
    pub id: String,
    /// Org.
    pub org_id: String,
    /// Project.
    pub project: String,
    /// `session` or `swarm`.
    pub host_kind: String,
    /// Host id.
    pub host_id: String,
    /// Definition.
    pub def: Value,
    /// Definition hash.
    pub def_hash: String,
    /// Pinned revision.
    pub revision: Option<String>,
    /// Initial snapshot.
    pub snapshot: Value,
    /// Initial state.
    pub state: String,
    /// Host ceiling.
    pub ceiling: Value,
    /// The principal effects act as.
    pub principal: Value,
}

/// Inserts an instance; `false` when the host already has one.
pub async fn insert(conn: &mut PgConnection, new: &NewInstance) -> Result<bool> {
    let done = sqlx::query(
        "INSERT INTO machine_instances (id, org_id, project, host_kind, host_id, def, def_hash, \
         revision, snapshot, state, ceiling, principal, needs_pump) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,true) \
         ON CONFLICT (host_kind, host_id) DO NOTHING",
    )
    .bind(&new.id)
    .bind(&new.org_id)
    .bind(&new.project)
    .bind(&new.host_kind)
    .bind(&new.host_id)
    .bind(crate::jsonb::value(&new.def)?.as_ref())
    .bind(&new.def_hash)
    .bind(&new.revision)
    .bind(crate::jsonb::value(&new.snapshot)?.as_ref())
    .bind(crate::jsonb::text(&new.state).as_ref())
    .bind(crate::jsonb::value(&new.ceiling)?.as_ref())
    .bind(crate::jsonb::value(&new.principal)?.as_ref())
    .execute(conn)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Reads an instance.
pub async fn get(conn: &mut PgConnection, id: &str) -> Result<Option<InstanceRow>> {
    sqlx::query(concat!(
        "SELECT ",
        instance_columns!(),
        " FROM machine_instances WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(conn)
    .await?
    .map(instance)
    .transpose()
}

/// Reads the instance a host runs, if it runs one.
pub async fn get_by_host(
    conn: &mut PgConnection,
    host_kind: &str,
    host_id: &str,
) -> Result<Option<InstanceRow>> {
    sqlx::query(concat!(
        "SELECT ",
        instance_columns!(),
        " FROM machine_instances WHERE host_kind = $1 AND host_id = $2"
    ))
    .bind(host_kind)
    .bind(host_id)
    .fetch_optional(conn)
    .await?
    .map(instance)
    .transpose()
}

/// Locks an instance for a decision.
pub async fn lock(conn: &mut PgConnection, id: &str) -> Result<Option<InstanceRow>> {
    sqlx::query(concat!(
        "SELECT ",
        instance_columns!(),
        " FROM machine_instances WHERE id = $1 FOR UPDATE"
    ))
    .bind(id)
    .fetch_optional(conn)
    .await?
    .map(instance)
    .transpose()
}

/// The outcome of [`try_lock`].
#[derive(Debug)]
pub enum TryLock {
    /// Locked for the rest of the transaction.
    Locked(Box<InstanceRow>),
    /// Another transaction holds it.
    Busy,
    /// No such instance.
    Missing,
}

/// Locks an instance without waiting. A transaction that already holds
/// other locks a pump wants (a lease scope, lease rows) must not wait for
/// an instance row: the pump holding it may wait on them.
pub async fn try_lock(conn: &mut PgConnection, id: &str) -> Result<TryLock> {
    let row = sqlx::query(concat!(
        "SELECT ",
        instance_columns!(),
        " FROM machine_instances WHERE id = $1 FOR UPDATE SKIP LOCKED"
    ))
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(match row {
        Some(row) => TryLock::Locked(Box::new(instance(row)?)),
        None if get(conn, id).await?.is_some() => TryLock::Busy,
        None => TryLock::Missing,
    })
}

/// Instances with pending work, oldest first, skipping ones another worker holds.
pub async fn needing_pump(conn: &mut PgConnection, limit: i64) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT id FROM machine_instances WHERE needs_pump AND status = 'active' \
         ORDER BY updated_at LIMIT $1 FOR UPDATE SKIP LOCKED",
    )
    .bind(limit)
    .fetch_all(conn)
    .await?)
}

/// Lists a project's (or org's) instances of a host kind, newest first.
pub async fn list(
    conn: &mut PgConnection,
    org_id: &str,
    host_kind: Option<&str>,
    limit: i64,
) -> Result<Vec<InstanceRow>> {
    sqlx::query(concat!(
        "SELECT ",
        instance_columns!(),
        " FROM machine_instances \
         WHERE org_id = $1 AND ($2::text IS NULL OR host_kind = $2) \
         ORDER BY updated_at DESC LIMIT $3"
    ))
    .bind(org_id)
    .bind(host_kind)
    .bind(limit)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(instance)
    .collect()
}

/// An inbox item.
#[derive(Clone, Debug, PartialEq)]
pub struct InboxRow {
    /// Id.
    pub id: String,
    /// Instance.
    pub instance_id: String,
    /// Order.
    pub seq: i64,
    /// Kind.
    pub kind: String,
    /// Name.
    pub name: Option<String>,
    /// Payload.
    pub payload: Value,
    /// Provenance kind.
    pub author_kind: String,
    /// Provenance trust.
    pub trust: String,
    /// Sender.
    pub sender: Option<String>,
    /// Causal hop.
    pub hop: i32,
    /// Status.
    pub status: String,
    /// Why it settled as it did.
    pub reason: Option<String>,
    /// The journal row that settled it.
    pub journal_seq: Option<i64>,
    /// Arrived.
    pub created_at: DateTime<Utc>,
    /// Settled.
    pub settled_at: Option<DateTime<Utc>>,
}

macro_rules! inbox_columns {
    () => {
        "id, instance_id, seq, kind, name, payload, author_kind, trust, sender, hop, status, \
         reason, journal_seq, created_at, settled_at"
    };
}

fn inbox(row: PgRow) -> Result<InboxRow> {
    Ok(InboxRow {
        id: row.try_get("id")?,
        instance_id: row.try_get("instance_id")?,
        seq: row.try_get("seq")?,
        kind: row.try_get("kind")?,
        name: row.try_get("name")?,
        payload: row.try_get("payload")?,
        author_kind: row.try_get("author_kind")?,
        trust: row.try_get("trust")?,
        sender: row.try_get("sender")?,
        hop: row.try_get("hop")?,
        status: row.try_get("status")?,
        reason: row.try_get("reason")?,
        journal_seq: row.try_get("journal_seq")?,
        created_at: row.try_get("created_at")?,
        settled_at: row.try_get("settled_at")?,
    })
}

/// A new inbox item.
#[derive(Clone, Debug, PartialEq)]
pub struct NewItem {
    /// Id.
    pub id: String,
    /// Kind.
    pub kind: String,
    /// Name.
    pub name: Option<String>,
    /// Payload.
    pub payload: Value,
    /// Provenance kind (authenticated by the host).
    pub author_kind: String,
    /// Provenance trust.
    pub trust: String,
    /// Sender.
    pub sender: Option<String>,
    /// Causal hop.
    pub hop: i32,
    /// Makes delivery at-most-once per instance.
    pub dedupe_key: Option<String>,
}

/// The receipt of a delivery.
#[derive(Clone, Debug, PartialEq)]
pub struct Receipt {
    /// The item id (the earlier one for a duplicate).
    pub id: String,
    /// Its inbox sequence.
    pub seq: i64,
    /// Whether an earlier delivery with the same key already holds it.
    pub duplicate: bool,
}

/// Appends an item to an instance's inbox and flags the instance for
/// evaluation. A repeated `dedupe_key` returns the first receipt.
pub async fn deliver(
    conn: &mut PgConnection,
    instance_id: &str,
    org_id: &str,
    item: &NewItem,
) -> Result<Receipt> {
    // The instance row lock comes first: a dedupe probe made before it lets
    // two deliveries of one key both miss, and the second then fails on the
    // unique constraint instead of returning the first receipt
    // (INV-INBOX-2; found by the `inbox` model).
    sqlx::query("SELECT 1 FROM machine_instances WHERE id = $1 AND org_id = $2 FOR UPDATE")
        .bind(instance_id)
        .bind(org_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or_else(|| StoreError::NotFound {
            entity: "machine instance",
            id: instance_id.to_owned(),
        })?;
    let dedupe_key = crate::jsonb::text_opt(item.dedupe_key.as_deref());
    if let Some(key) = dedupe_key.as_deref()
        && let Some((id, seq)) = sqlx::query_as::<_, (String, i64)>(
            "SELECT id, seq FROM machine_inbox WHERE instance_id = $1 AND dedupe_key = $2",
        )
        .bind(instance_id)
        .bind(key)
        .fetch_optional(&mut *conn)
        .await?
    {
        return Ok(Receipt {
            id,
            seq,
            duplicate: true,
        });
    }
    let seq: i64 = sqlx::query_scalar(
        "UPDATE machine_instances SET next_seq = next_seq + 1, needs_pump = true, updated_at = now() \
         WHERE id = $1 AND org_id = $2 RETURNING next_seq - 1",
    )
    .bind(instance_id)
    .bind(org_id)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| StoreError::NotFound {
        entity: "machine instance",
        id: instance_id.to_owned(),
    })?;
    sqlx::query(
        "INSERT INTO machine_inbox (id, instance_id, org_id, seq, kind, name, payload, author_kind, \
         trust, sender, hop, dedupe_key) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
    )
    .bind(&item.id)
    .bind(instance_id)
    .bind(org_id)
    .bind(seq)
    .bind(&item.kind)
    .bind(crate::jsonb::text_opt(item.name.as_deref()).as_deref())
    .bind(crate::jsonb::value(&item.payload)?.as_ref())
    .bind(&item.author_kind)
    .bind(&item.trust)
    .bind(crate::jsonb::text_opt(item.sender.as_deref()).as_deref())
    .bind(item.hop)
    .bind(dedupe_key.as_deref())
    .execute(conn)
    .await?;
    Ok(Receipt {
        id: item.id.clone(),
        seq,
        duplicate: false,
    })
}

/// The pending items of an instance, in inbox order (bounded).
pub async fn pending(
    conn: &mut PgConnection,
    instance_id: &str,
    limit: i64,
) -> Result<Vec<InboxRow>> {
    pending_after(conn, instance_id, 0, limit).await
}

/// The pending items of an instance strictly after `after_seq`, in inbox
/// order (bounded).
pub async fn pending_after(
    conn: &mut PgConnection,
    instance_id: &str,
    after_seq: i64,
    limit: i64,
) -> Result<Vec<InboxRow>> {
    sqlx::query(concat!(
        "SELECT ",
        inbox_columns!(),
        " FROM machine_inbox WHERE instance_id = $1 AND status = 'pending' AND seq > $2 \
         ORDER BY seq LIMIT $3"
    ))
    .bind(instance_id)
    .bind(after_seq)
    .bind(limit)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(inbox)
    .collect()
}

/// Pending item count.
pub async fn pending_count(conn: &mut PgConnection, instance_id: &str) -> Result<i64> {
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM machine_inbox WHERE instance_id = $1 AND status = 'pending'",
    )
    .bind(instance_id)
    .fetch_one(conn)
    .await?)
}

/// The latest items of an instance, newest first.
pub async fn recent_items(
    conn: &mut PgConnection,
    instance_id: &str,
    limit: i64,
) -> Result<Vec<InboxRow>> {
    sqlx::query(concat!(
        "SELECT ",
        inbox_columns!(),
        " FROM machine_inbox WHERE instance_id = $1 ORDER BY seq DESC LIMIT $2"
    ))
    .bind(instance_id)
    .bind(limit)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(inbox)
    .collect()
}

/// One item by id.
pub async fn item(
    conn: &mut PgConnection,
    instance_id: &str,
    id: &str,
) -> Result<Option<InboxRow>> {
    sqlx::query(concat!(
        "SELECT ",
        inbox_columns!(),
        " FROM machine_inbox WHERE instance_id = $1 AND id = $2"
    ))
    .bind(instance_id)
    .bind(id)
    .fetch_optional(conn)
    .await?
    .map(inbox)
    .transpose()
}

/// One settled item for [`commit`].
#[derive(Clone, Debug, PartialEq)]
pub struct Settle {
    /// Item.
    pub id: String,
    /// New status.
    pub status: String,
    /// Reason.
    pub reason: Option<String>,
}

/// A timer change for [`commit`].
#[derive(Clone, Debug, PartialEq)]
pub enum TimerChange {
    /// Schedule or replace.
    Set {
        /// Name (`timeout` timers are named `@timeout`).
        name: String,
        /// `alarm` or `timeout`.
        kind: String,
        /// Due.
        due_at: DateTime<Utc>,
        /// Payload delivered when it fires.
        payload: Value,
    },
    /// Cancel.
    Cancel {
        /// Name.
        name: String,
    },
}

/// One committed decision.
#[derive(Clone, Debug, PartialEq)]
pub struct Commit {
    /// The version read under the lock.
    pub expected_version: i64,
    /// The new snapshot.
    pub snapshot: Value,
    /// Its state.
    pub state: String,
    /// The new status.
    pub status: String,
    /// The state before.
    pub from_state: String,
    /// The winning handler.
    pub handler: Option<i32>,
    /// Settled items.
    pub settled: Vec<Settle>,
    /// All effects, for the journal.
    pub effects: Value,
    /// Effects the host applies after commit (outbox), with their ordinals.
    pub outbox: Vec<(i32, Value)>,
    /// Timer changes.
    pub timers: Vec<TimerChange>,
    /// `data` after the decision.
    pub data: Value,
    /// The bounded trace.
    pub trace: Value,
    /// Trace entries dropped.
    pub trace_dropped: i32,
    /// Whether work remains (more pending items, or a further step). A
    /// commit only raises the flag: an item an earlier decision of the same
    /// pump delivered must not be stranded by a later commit. The pump
    /// consumes its original wake before applying the decisions.
    pub needs_pump: bool,
}

/// Commits a decision atomically with everything it implies. Fails with a
/// conflict when the instance moved since it was read (CAS on `version`).
/// Returns the journal sequence written.
pub async fn commit(conn: &mut PgConnection, instance: &InstanceRow, c: &Commit) -> Result<i64> {
    let seq: Option<i64> = sqlx::query_scalar(
        "UPDATE machine_instances SET
             waiting_since = CASE WHEN snapshot->'visit' IS DISTINCT FROM $3::jsonb->'visit' THEN now() ELSE waiting_since END,
             visit_queue_wait_secs = CASE WHEN snapshot->'visit' IS DISTINCT FROM $3::jsonb->'visit' THEN 0 ELSE visit_queue_wait_secs END,
             visit_turn_started = CASE WHEN snapshot->'visit' IS DISTINCT FROM $3::jsonb->'visit' THEN NULL ELSE visit_turn_started END,
             snapshot = $3, state = $4, status = $5, version = version + 1, \
             journal_seq = journal_seq + 1, needs_pump = needs_pump OR $6, updated_at = now() \
         WHERE id = $1 AND version = $2 RETURNING journal_seq",
    )
    .bind(&instance.id)
    .bind(c.expected_version)
    .bind(crate::jsonb::value(&c.snapshot)?.as_ref())
    .bind(crate::jsonb::text(&c.state).as_ref())
    .bind(&c.status)
    .bind(c.needs_pump)
    .fetch_optional(&mut *conn)
    .await?;
    // The instance moved since it was read: another decision won.
    let seq = seq.ok_or(StoreError::StaleState)?;
    for s in &c.settled {
        sqlx::query(
            "UPDATE machine_inbox SET status = $3, reason = $4, journal_seq = $5, settled_at = now() \
             WHERE instance_id = $1 AND id = $2 AND status = 'pending'",
        )
        .bind(&instance.id)
        .bind(&s.id)
        .bind(&s.status)
        .bind(crate::jsonb::text_opt(s.reason.as_deref()).as_deref())
        .bind(seq)
        .execute(&mut *conn)
        .await?;
    }
    let settled = Value::Array(
        c.settled
            .iter()
            .map(|s| serde_json::json!({"id": s.id, "status": s.status, "reason": s.reason}))
            .collect(),
    );
    sqlx::query(
        "INSERT INTO machine_journal (instance_id, seq, org_id, from_state, to_state, handler, \
         settled, effects, data, trace, trace_dropped) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
    )
    .bind(&instance.id)
    .bind(seq)
    .bind(&instance.org_id)
    .bind(crate::jsonb::text(&c.from_state).as_ref())
    .bind(crate::jsonb::text(&c.state).as_ref())
    .bind(c.handler)
    .bind(crate::jsonb::value(&settled)?.as_ref())
    .bind(crate::jsonb::value(&c.effects)?.as_ref())
    .bind(crate::jsonb::value(&c.data)?.as_ref())
    .bind(crate::jsonb::value(&c.trace)?.as_ref())
    .bind(c.trace_dropped)
    .execute(&mut *conn)
    .await?;
    for (ordinal, effect) in &c.outbox {
        sqlx::query(
            "INSERT INTO machine_effects (instance_id, org_id, journal_seq, ordinal, effect) \
             VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
        )
        .bind(&instance.id)
        .bind(&instance.org_id)
        .bind(seq)
        .bind(ordinal)
        .bind(crate::jsonb::value(effect)?.as_ref())
        .execute(&mut *conn)
        .await?;
    }
    for t in &c.timers {
        match t {
            TimerChange::Set {
                name,
                kind,
                due_at,
                payload,
            } => {
                sqlx::query(
                    "INSERT INTO machine_timers (instance_id, name, org_id, kind, due_at, payload) \
                     VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (instance_id, name) \
                     DO UPDATE SET kind = $4, due_at = $5, payload = $6",
                )
                .bind(&instance.id)
                .bind(crate::jsonb::text(name).as_ref())
                .bind(&instance.org_id)
                .bind(kind)
                .bind(due_at)
                .bind(crate::jsonb::value(payload)?.as_ref())
                .execute(&mut *conn)
                .await?;
            }
            TimerChange::Cancel { name } => {
                sqlx::query("DELETE FROM machine_timers WHERE instance_id = $1 AND name = $2")
                    .bind(&instance.id)
                    .bind(crate::jsonb::text(name).as_ref())
                    .execute(&mut *conn)
                    .await?;
            }
        }
    }
    Ok(seq)
}

/// Pin the grant to the existing outbox row without changing effect order
/// or adding environment-specific state to the replay journal.
pub async fn pin_call_fence(
    conn: &mut PgConnection,
    instance: &str,
    seq: i64,
    ordinal: i32,
    token: Option<i64>,
) -> Result<()> {
    sqlx::query(
        "UPDATE machine_effects SET effect=effect || jsonb_build_object('fenceToken',$4::bigint)
        WHERE instance_id=$1 AND journal_seq=$2 AND ordinal=$3 AND effect->>'effect'='call'
        RETURNING id",
    )
    .bind(instance)
    .bind(seq)
    .bind(ordinal)
    .bind(token)
    .fetch_one(conn)
    .await?;
    Ok(())
}

/// Consumes the current wake under the instance lock.
pub async fn clear_pump(conn: &mut PgConnection, id: &str) -> Result<()> {
    sqlx::query("UPDATE machine_instances SET needs_pump = false WHERE id = $1")
        .bind(id)
        .execute(conn)
        .await?;
    Ok(())
}

/// Settles everything pending on an instance that no longer evaluates
/// (`rejected`, with `reason`), so its senders see an outcome instead of a
/// receipt that stays pending forever (INV-INBOX-3; found by the `inbox`
/// model). Returns how many it settled.
pub async fn reject_pending(conn: &mut PgConnection, id: &str, reason: &str) -> Result<u64> {
    Ok(sqlx::query(
        "UPDATE machine_inbox SET status = 'rejected', reason = $2, settled_at = now() \
         WHERE instance_id = $1 AND status = 'pending'",
    )
    .bind(id)
    .bind(crate::jsonb::text(reason).as_ref())
    .execute(conn)
    .await?
    .rows_affected())
}

/// Flags an instance for evaluation.
pub async fn flag(conn: &mut PgConnection, id: &str) -> Result<()> {
    sqlx::query("UPDATE machine_instances SET needs_pump = true, updated_at = now() WHERE id = $1")
        .bind(id)
        .execute(conn)
        .await?;
    Ok(())
}

/// Stop dispatch before the closing decision. Preserve lease promotions
/// owed to other hosts and never report an ambiguous write as undone.
pub async fn cancel_dispatch(
    conn: &mut PgConnection,
    instance: &str,
    turn: Option<&str>,
) -> Result<()> {
    sqlx::query(
        r#"INSERT INTO machine_dispatch_stops (effect_id,instance_id,org_id)
           SELECT id,instance_id,org_id FROM machine_effects
           WHERE instance_id=$1 AND status='pending'
             AND ($2::text IS NULL OR journal_seq=(SELECT turn_seq FROM machine_instances
                  WHERE id=$1 AND turn_task=$2))
             AND NOT (effect @> '{"effect":"deliver","kind":"lease"}'::jsonb)
           ON CONFLICT DO NOTHING"#,
    )
    .bind(instance)
    .bind(turn)
    .execute(&mut *conn)
    .await?;
    settle_stops(conn, Some(instance)).await?;
    Ok(())
}

/// Retry skipped rows after a concurrent claim commits or rolls back.
/// Keep successful receipts and ambiguous mutations intact.
pub async fn settle_stops(conn: &mut PgConnection, instance: Option<&str>) -> Result<bool> {
    let result = sqlx::query(
        "WITH ready AS MATERIALIZED (
            SELECT e.id FROM machine_dispatch_stops s JOIN machine_effects e ON e.id=s.effect_id
            WHERE ($1::text IS NULL OR s.instance_id=$1)
            ORDER BY e.id FOR UPDATE OF e SKIP LOCKED
         ), ambiguous AS (
            UPDATE machine_effects SET dispatch_canceled=true
            WHERE id IN (SELECT id FROM ready) AND status='pending' AND uncertain
         ), stopped AS (
            UPDATE machine_effects SET dispatch_canceled=true,
                status=CASE WHEN (retry_policy='reconcile' OR effect ? 'mutation') AND attempts>0 THEN 'pending' ELSE 'failed' END,
                uncertain=((retry_policy='reconcile' OR effect ? 'mutation') AND attempts>0), claimed_until=NULL,
                error='canceled by host',
                applied_at=CASE WHEN (retry_policy='reconcile' OR effect ? 'mutation') AND attempts>0 THEN NULL ELSE now() END
            WHERE id IN (SELECT id FROM ready) AND status='pending' AND NOT uncertain
         )
         DELETE FROM machine_dispatch_stops WHERE effect_id IN (SELECT id FROM ready)",
    )
    .bind(instance)
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// A call worker on another replica drops its outstanding request as soon
/// as its lease is invalidated. The destination may already have acted.
pub async fn owns_call(conn: &mut PgConnection, claim: &EffectRow) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM machine_effects WHERE id=$1 AND status='pending'
       AND attempts=$2 AND NOT uncertain AND NOT dispatch_canceled AND claimed_until>clock_timestamp()
       AND EXISTS(SELECT FROM machine_instances m WHERE m.id=machine_effects.instance_id AND
          (retry_policy='safe' OR (m.status='active' AND (m.lifetime_at IS NULL OR m.lifetime_at>now()))))
       AND NOT EXISTS (SELECT FROM machine_dispatch_stops WHERE effect_id=$1))",
    )
    .bind(claim.id)
    .bind(claim.attempts)
    .fetch_one(conn)
    .await?)
}

/// Closes an instance with its host (no further evaluation).
pub async fn close(conn: &mut PgConnection, host_kind: &str, host_id: &str) -> Result<()> {
    sqlx::query(
        "UPDATE machine_instances m SET status = CASE WHEN EXISTS (
             SELECT FROM machine_operations o WHERE o.instance_id=m.id AND o.status IN ('pending','unknown')
         ) THEN 'draining' ELSE 'closed' END, needs_pump = false, updated_at = now() \
         WHERE host_kind = $1 AND host_id = $2 AND (status IN ('active','faulted') OR (def->>'version'='2' AND status='completed'))",
    )
    .bind(host_kind)
    .bind(host_id)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "DELETE FROM machine_timers WHERE instance_id IN \
         (SELECT id FROM machine_instances WHERE host_kind = $1 AND host_id = $2)",
    )
    .bind(host_kind)
    .bind(host_id)
    .execute(conn)
    .await?;
    Ok(())
}

/// Replaces the pinned definition (in-place migration, #28/#10).
pub async fn repin(
    conn: &mut PgConnection,
    id: &str,
    def: &Value,
    def_hash: &str,
    revision: Option<&str>,
    snapshot: &Value,
    state: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE machine_instances SET fault=NULL,recovery_hold=false,def = $2, def_hash = $3, revision = $4, snapshot = $5, \
         state = $6, epoch = epoch + 1, version = version + 1, needs_pump = true, updated_at = now() WHERE id = $1",
    )
    .bind(id)
    .bind(crate::jsonb::value(def)?.as_ref())
    .bind(def_hash)
    .bind(revision)
    .bind(crate::jsonb::value(snapshot)?.as_ref())
    .bind(crate::jsonb::text(state).as_ref())
    .execute(conn)
    .await?;
    Ok(())
}

/// One due timer.
#[derive(Clone, Debug, PartialEq)]
pub struct DueTimer {
    /// Instance.
    pub instance_id: String,
    /// Org.
    pub org_id: String,
    /// Name.
    pub name: String,
    /// `alarm` or `timeout`.
    pub kind: String,
    /// Payload.
    pub payload: Value,
    /// When it was due.
    pub due_at: DateTime<Utc>,
}

/// Claims and deletes due timers (bounded); the caller delivers them in the
/// same transaction. Each timer is taken together with its instance row,
/// or skipped while either is locked: a pump holds the instance and then
/// rewrites the timer, so taking the timer alone and waiting for the
/// instance closed a lock cycle (found by the `inbox` model).
///
/// State `timeout` timers are held back (neither deleted nor delivered) while
/// the instance's awaited turn waits for a lease-group place or has just left
/// the queue without starting and its wait has not yet been applied.
pub async fn take_due_timers(
    conn: &mut PgConnection,
    now: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<DueTimer>> {
    let rows = sqlx::query(
        "DELETE FROM machine_timers WHERE (instance_id, name) IN \
         (SELECT t.instance_id, t.name FROM machine_timers t \
          JOIN machine_instances i ON i.id = t.instance_id \
          WHERE t.due_at <= $1 \
            AND (t.kind <> 'timeout' OR i.turn_task IS NULL OR ( \
                 NOT EXISTS (SELECT 1 FROM leases l \
                             WHERE l.holder_task_id = i.turn_task AND l.begun_at IS NULL) \
                 AND NOT EXISTS (SELECT 1 FROM tasks tk \
                                 WHERE tk.id = i.turn_task AND tk.ended_at IS NOT NULL \
                                   AND tk.queue_started = false AND NOT tk.queue_wait_applied) \
            )) \
          ORDER BY t.due_at \
          LIMIT $2 FOR UPDATE OF t, i SKIP LOCKED) \
         RETURNING instance_id, org_id, name, kind, payload, due_at",
    )
    .bind(now)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(DueTimer {
                instance_id: row.try_get("instance_id")?,
                org_id: row.try_get("org_id")?,
                name: row.try_get("name")?,
                kind: row.try_get("kind")?,
                payload: row.try_get("payload")?,
                due_at: row.try_get("due_at")?,
            })
        })
        .collect()
}

/// The timers an instance has scheduled.
pub async fn timers(
    conn: &mut PgConnection,
    instance_id: &str,
) -> Result<Vec<(String, String, DateTime<Utc>)>> {
    Ok(sqlx::query_as(
        "SELECT name, kind, due_at FROM machine_timers WHERE instance_id = $1 ORDER BY due_at",
    )
    .bind(instance_id)
    .fetch_all(conn)
    .await?)
}

/// One outbox effect.
#[derive(Clone, Debug, PartialEq)]
pub struct EffectRow {
    /// Id.
    pub id: i64,
    /// Instance.
    pub instance_id: String,
    /// Journal seq.
    pub journal_seq: i64,
    /// Ordinal within the decision.
    pub ordinal: i32,
    /// The effect.
    pub effect: Value,
    /// Attempts so far.
    pub attempts: i32,
    /// An ambiguous outcome must be reconciled before another dispatch.
    pub reconcile: bool,
}

impl EffectRow {
    /// Stable across attempts and shared with the board's machineEffect tag.
    pub fn effect_key(&self) -> String {
        format!("{}:{}:{}", self.instance_id, self.journal_seq, self.ordinal)
    }

    /// Whether this effect follows the given key on the same machine.
    /// Foreign or unrecognized keys have no ordering.
    pub fn follows(&self, key: &str) -> Option<bool> {
        let position = key.strip_prefix(&self.instance_id)?.strip_prefix(':')?;
        let (seq, ordinal) = position.split_once(':')?;
        Some(
            (seq.parse::<i64>().ok()?, ordinal.parse::<i32>().ok()?)
                < (self.journal_seq, self.ordinal),
        )
    }
}

/// Claims pending effects (bounded), oldest first.
pub async fn claim_effects(
    conn: &mut PgConnection,
    instance_id: Option<&str>,
    limit: i64,
) -> Result<Vec<EffectRow>> {
    claim_effects_after(conn, instance_id, 0, limit).await
}

/// Claim the next pending non-call effect in a pass. The cursor is local to
/// the pass so failed and skipped rows are eligible again on the next tick.
pub async fn claim_next_effect(conn: &mut PgConnection, after: i64) -> Result<Option<EffectRow>> {
    Ok(claim_effects_after(conn, None, after, 1).await?.pop())
}

async fn claim_effects_after(
    conn: &mut PgConnection,
    instance_id: Option<&str>,
    after: i64,
    limit: i64,
) -> Result<Vec<EffectRow>> {
    let rows = sqlx::query(
        "SELECT id, instance_id, journal_seq, ordinal, effect, attempts, retry_policy FROM machine_effects \
         WHERE id > $3 AND status = 'pending' AND ($1::text IS NULL OR instance_id = $1) \
           AND NOT EXISTS (SELECT FROM machine_dispatch_stops WHERE effect_id=machine_effects.id)
           AND NOT EXISTS (SELECT FROM machine_instances m WHERE m.id=machine_effects.instance_id AND m.status IN ('faulted','draining'))
           AND effect->>'effect' IS DISTINCT FROM 'call' \
           AND effect->>'effect' IS DISTINCT FROM 'prepareSandbox' \
         ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED",
    )
    .bind(instance_id)
    .bind(limit)
    .bind(after)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(EffectRow {
                id: row.try_get("id")?,
                instance_id: row.try_get("instance_id")?,
                journal_seq: row.try_get("journal_seq")?,
                ordinal: row.try_get("ordinal")?,
                effect: row.try_get("effect")?,
                attempts: row.try_get("attempts")?,
                reconcile: row.try_get::<String, _>("retry_policy")? == "reconcile",
            })
        })
        .collect()
}

/// Time to prepare and settle a call outside its transport timeout.
pub const CALL_CLAIM_MARGIN: std::time::Duration = std::time::Duration::from_secs(30);

/// Claims up to `limit` pending `prepareSandbox` effects with a lease covering
/// each effect's own `timeoutSecs` plus [`CALL_CLAIM_MARGIN`].
pub async fn claim_prepares(
    conn: &mut PgConnection,
    limit: i64,
    max_lease: std::time::Duration,
) -> Result<Vec<EffectRow>> {
    let rows = sqlx::query(
        "UPDATE machine_effects SET claimed_until = now() + interval '1 second' * \
             CASE WHEN jsonb_typeof(effect->'timeoutSecs') = 'number' \
                  THEN LEAST($2::float8, (effect->>'timeoutSecs')::float8 + $3::float8) \
                  ELSE $2 END, \
             attempts = attempts + 1 \
         WHERE id IN (SELECT id FROM machine_effects \
                      WHERE status = 'pending' AND effect->>'effect' = 'prepareSandbox' \
                        AND NOT uncertain \
                        AND EXISTS (SELECT FROM machine_instances m WHERE m.id = machine_effects.instance_id \
                                    AND m.status = 'active' AND NOT m.recovery_hold) \
                        AND NOT EXISTS (SELECT FROM machine_dispatch_stops WHERE effect_id = machine_effects.id) \
                        AND (claimed_until IS NULL OR claimed_until <= now()) \
                        AND (not_before IS NULL OR not_before <= now()) \
                      ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED) \
         RETURNING id, instance_id, journal_seq, ordinal, effect, attempts, retry_policy",
    )
    .bind(limit)
    .bind(max_lease.as_secs_f64())
    .bind(CALL_CLAIM_MARGIN.as_secs_f64())
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(EffectRow {
                id: row.try_get("id")?,
                instance_id: row.try_get("instance_id")?,
                journal_seq: row.try_get("journal_seq")?,
                ordinal: row.try_get("ordinal")?,
                effect: row.try_get("effect")?,
                attempts: row.try_get("attempts")?,
                reconcile: false,
            })
        })
        .collect()
}

/// Claims up to `limit` due calls (INV-CALL-1) for at most `lease`.
/// A safe read needs only its own timeout plus the settlement margin.
/// Writes and legacy calls with no recorded timeout retain the full lease.
/// The caller commits before dispatch, then settles via [`finish_call`] or [`retry_call`].
pub async fn claim_calls(
    conn: &mut PgConnection,
    limit: i64,
    lease: std::time::Duration,
) -> Result<Vec<EffectRow>> {
    let rows = sqlx::query(
        "WITH expired AS (
            UPDATE machine_effects SET uncertain=true, claimed_until=NULL
            WHERE id IN (SELECT id FROM machine_effects WHERE status='pending'
                AND effect->>'effect'='call' AND (retry_policy='reconcile' OR
                     (effect ? 'mutation' AND attempts >= (effect->>'attempts')::int))
                AND claimed_until <= now() ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED)
         )
         UPDATE machine_effects SET claimed_until = now() + interval '1 second' *
             CASE WHEN retry_policy='safe' AND NOT (effect ? 'mutation')
                       AND jsonb_typeof(effect->'timeoutSecs')='number'
                  THEN LEAST($2::float8, (effect->>'timeoutSecs')::float8 + $3::float8)
                  ELSE $2 END, \
                attempts = attempts + 1 \
         WHERE id IN (SELECT id FROM machine_effects \
                      WHERE status = 'pending' AND effect->>'effect' = 'call' \
                        AND NOT uncertain
                        AND (NOT effect ? 'mutation' OR (
                          NOT EXISTS (SELECT FROM machine_operations o
                            WHERE o.org_id=machine_effects.org_id AND o.resource=machine_effects.effect#>>'{mutation,resource}'
                            AND o.status IN ('pending','unknown') AND o.effect_id<>machine_effects.id)
                          AND (EXISTS(SELECT FROM machine_operations o WHERE o.effect_id=machine_effects.id)
                               OR NOT EXISTS (
                          SELECT FROM machine_effects prior WHERE prior.org_id=machine_effects.org_id
                          AND prior.status='pending' AND prior.effect ? 'mutation' AND prior.id<machine_effects.id
                          AND EXISTS(SELECT FROM machine_instances pm WHERE pm.id=prior.instance_id AND pm.status='active')
                          AND prior.effect#>>'{mutation,resource}'=machine_effects.effect#>>'{mutation,resource}'))))
                        AND NOT (effect ? 'mutation' AND attempts >= (effect->>'attempts')::int)
                        AND EXISTS(SELECT FROM machine_instances m WHERE m.id=machine_effects.instance_id
                          AND NOT m.recovery_hold AND (m.status<>'faulted' OR (retry_policy='safe' AND (effect ? 'every' OR effect ? 'probeFor'))))
                        AND NOT EXISTS (SELECT FROM machine_dispatch_stops WHERE effect_id=machine_effects.id)
                        AND (claimed_until IS NULL OR (claimed_until <= now() AND retry_policy <> 'reconcile')) \
                        AND (not_before IS NULL OR not_before <= now()) \
                      ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED) \
         RETURNING id, instance_id, journal_seq, ordinal, effect, attempts, retry_policy",
    )
    .bind(limit)
    .bind(lease.as_secs_f64())
    .bind(CALL_CLAIM_MARGIN.as_secs_f64())
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(EffectRow {
                id: row.try_get("id")?,
                instance_id: row.try_get("instance_id")?,
                journal_seq: row.try_get("journal_seq")?,
                ordinal: row.try_get("ordinal")?,
                effect: row.try_get("effect")?,
                attempts: row.try_get("attempts")?,
                reconcile: row.try_get::<String, _>("retry_policy")? == "reconcile",
            })
        })
        .collect()
}

/// Extends the claim lease of a still-pending `prepareSandbox` effect so a
/// long preparation stays fenced with a short crash-recovery lease.
pub async fn renew_prepare(
    conn: &mut PgConnection,
    claim: &EffectRow,
    lease: std::time::Duration,
) -> Result<bool> {
    Ok(sqlx::query(
        "UPDATE machine_effects SET claimed_until = now() + interval '1 second' * $3 \
         WHERE id = $1 AND status = 'pending' AND attempts = $2 AND claimed_until > clock_timestamp() \
           AND NOT dispatch_canceled \
           AND NOT EXISTS (SELECT FROM machine_dispatch_stops WHERE effect_id = $1)",
    )
    .bind(claim.id)
    .bind(claim.attempts)
    .bind(lease.as_secs_f64())
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// Settles a claimed `call` effect: `applied` with its result, or `failed`
/// with its error. Only a pending effect settles, once: `false` when it
/// already had (a lapsed claim another worker finished).
pub async fn finish_call(
    conn: &mut PgConnection,
    claim: &EffectRow,
    result: &Value,
    error: Option<&str>,
) -> Result<bool> {
    Ok(sqlx::query(
        "UPDATE machine_effects SET status = CASE WHEN $3::text IS NULL THEN 'applied' ELSE 'failed' END, \
                result = $2, error = $3, applied_at = now(), claimed_until = NULL \
         WHERE id = $1 AND status = 'pending' AND attempts = $4 AND claimed_until > clock_timestamp()
           AND NOT dispatch_canceled
           AND NOT EXISTS (SELECT FROM machine_dispatch_stops WHERE effect_id = $1)",
    )
    .bind(claim.id)
    .bind(crate::jsonb::value(result)?.as_ref())
    .bind(crate::jsonb::text_opt(error).as_deref())
    .bind(claim.attempts)
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// Releases a claimed `call` effect for another attempt after `backoff`.
pub async fn retry_call(
    conn: &mut PgConnection,
    claim: &EffectRow,
    error: &str,
    backoff: std::time::Duration,
) -> Result<()> {
    release_call(conn, claim, error, backoff, false, false).await
}

/// An exhausted ambiguous mutation stays reserved until evidence arrives.
pub async fn park_call(conn: &mut PgConnection, claim: &EffectRow, error: &str) -> Result<()> {
    release_call(conn, claim, error, std::time::Duration::ZERO, true, false).await
}

/// Lost the resource reservation race before any send. Undo only this claim.
pub async fn defer_call(conn: &mut PgConnection, claim: &EffectRow) -> Result<()> {
    release_call(
        conn,
        claim,
        "resource busy",
        std::time::Duration::from_secs(2),
        false,
        true,
    )
    .await
}

async fn release_call(
    conn: &mut PgConnection,
    claim: &EffectRow,
    error: &str,
    backoff: std::time::Duration,
    park: bool,
    defer: bool,
) -> Result<()> {
    sqlx::query(
        "UPDATE machine_effects SET error = $2, claimed_until = NULL,
                attempts=attempts-CASE WHEN $6 THEN 1 ELSE 0 END,
                uncertain = $5 OR (NOT $6 AND retry_policy = 'reconcile'), \
                not_before = now() + $3 * interval '1 second' \
         WHERE id = $1 AND status = 'pending' AND attempts = $4 AND claimed_until > clock_timestamp()
           AND NOT dispatch_canceled
           AND NOT EXISTS (SELECT FROM machine_dispatch_stops WHERE effect_id = $1)",
    )
    .bind(claim.id)
    .bind(crate::jsonb::text(error).as_ref())
    .bind(backoff.as_secs_f64())
    .bind(claim.attempts)
    .bind(park).bind(defer)
    .execute(conn)
    .await?;
    Ok(())
}

/// The agent whose grants a swarm machine's `call`s use, if any.
pub async fn call_grants_from(
    conn: &mut PgConnection,
    instance_id: &str,
) -> Result<Option<String>> {
    Ok(
        sqlx::query_scalar("SELECT call_grants_from FROM machine_instances WHERE id = $1")
            .bind(instance_id)
            .fetch_optional(conn)
            .await?
            .flatten(),
    )
}

/// Sets the agent whose grants a swarm machine's `call`s use.
pub async fn set_call_grants_from(
    conn: &mut PgConnection,
    instance_id: &str,
    agent: &str,
) -> Result<()> {
    sqlx::query("UPDATE machine_instances SET call_grants_from = $2 WHERE id = $1")
        .bind(instance_id)
        .bind(agent)
        .execute(conn)
        .await?;
    Ok(())
}

/// Records an effect's outcome. A failure under the attempt cap stays pending.
pub async fn finish_effect(
    conn: &mut PgConnection,
    id: i64,
    outcome: std::result::Result<Value, String>,
    max_attempts: i32,
) -> Result<()> {
    match outcome {
        Ok(result) => {
            sqlx::query(
                "UPDATE machine_effects SET status = 'applied', result = $2, applied_at = now(), \
                 attempts = attempts + 1 WHERE id = $1",
            )
            .bind(id)
            .bind(crate::jsonb::value(&result)?.as_ref())
            .execute(conn)
            .await?;
        }
        Err(error) => {
            sqlx::query(
                "UPDATE machine_effects SET attempts = attempts + 1, error = $2, \
                 status = CASE WHEN attempts + 1 >= $3 THEN 'failed' ELSE 'pending' END WHERE id = $1",
            )
            .bind(id)
            .bind(crate::jsonb::text(&error).as_ref())
            .bind(max_attempts)
            .execute(conn)
            .await?;
        }
    }
    Ok(())
}

/// Effects of an instance that have not applied yet.
pub async fn unapplied_effects(
    conn: &mut PgConnection,
    instance_id: &str,
) -> Result<Vec<(i64, Value, String, Option<String>)>> {
    Ok(sqlx::query_as(
        "SELECT journal_seq, effect, status, error FROM machine_effects \
         WHERE instance_id = $1 AND status <> 'applied' ORDER BY id",
    )
    .bind(instance_id)
    .fetch_all(conn)
    .await?)
}

/// One journal row.
#[derive(Clone, Debug, PartialEq)]
pub struct JournalRow {
    /// Seq.
    pub seq: i64,
    /// From.
    pub from_state: String,
    /// To.
    pub to_state: String,
    /// Handler.
    pub handler: Option<i32>,
    /// Settled items.
    pub settled: Value,
    /// Effects.
    pub effects: Value,
    /// Data after.
    pub data: Value,
    /// Trace.
    pub trace: Value,
    /// Dropped trace entries.
    pub trace_dropped: i32,
    /// When.
    pub created_at: DateTime<Utc>,
}

/// The latest journal rows of an instance, newest first.
pub async fn journal(
    conn: &mut PgConnection,
    instance_id: &str,
    limit: i64,
) -> Result<Vec<JournalRow>> {
    let rows = sqlx::query(
        "SELECT seq, from_state, to_state, handler, settled, effects, data, trace, trace_dropped, \
         created_at FROM machine_journal WHERE instance_id = $1 ORDER BY seq DESC LIMIT $2",
    )
    .bind(instance_id)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(JournalRow {
                seq: row.try_get("seq")?,
                from_state: row.try_get("from_state")?,
                to_state: row.try_get("to_state")?,
                handler: row.try_get("handler")?,
                settled: row.try_get("settled")?,
                effects: row.try_get("effects")?,
                data: row.try_get("data")?,
                trace: row.try_get("trace")?,
                trace_dropped: row.try_get("trace_dropped")?,
                created_at: row.try_get("created_at")?,
            })
        })
        .collect()
}

/// Records the turn the machine now waits on (`None` once it ended).
pub async fn set_turn_task(conn: &mut PgConnection, id: &str, task: Option<&str>) -> Result<()> {
    sqlx::query(
        "UPDATE machine_instances
         SET turn_task = $2,
             turn_seq = CASE WHEN $2::text IS NOT NULL THEN journal_seq END,
             visit_turn_started = CASE
                 WHEN $2::text IS NULL THEN visit_turn_started
                 ELSE COALESCE(visit_turn_started, EXISTS (
                     SELECT 1 FROM tasks t LEFT JOIN leases l ON l.holder_task_id = t.id
                     WHERE t.id = $2 AND (t.state <> 'pending' OR l.begun_at IS NOT NULL)
                 ))
             END
         WHERE id = $1",
    )
    .bind(id)
    .bind(task)
    .execute(conn)
    .await?;
    Ok(())
}

/// Queue-wait metadata captured on a turn task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskQueueInfo {
    /// Whether the turn started after waiting (`false` if it left the queue unstarted).
    pub started: bool,
    /// Whole seconds the turn spent waiting in line for a place.
    pub waited_secs: i64,
}

/// Result of applying an unstarted turn's overlapping queue wait to a state visit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MovedDeadline {
    /// Active state whose deadline moved.
    pub state: String,
    /// Whole seconds overlapping the current visit that were excluded.
    pub waited_secs: i64,
    /// The updated `@timeout` due time, if the state has a timeout timer.
    pub due_at: Option<DateTime<Utc>>,
}

/// Reads the queue wait metadata of `task`, returning `None` if it never waited for a place.
pub async fn task_queue_info(conn: &mut PgConnection, task: &str) -> Result<Option<TaskQueueInfo>> {
    let row: Option<(Option<bool>, Option<i64>)> =
        sqlx::query_as("SELECT queue_started, queue_waited_secs FROM tasks WHERE id = $1")
            .bind(task)
            .fetch_optional(conn)
            .await?;
    Ok(match row {
        Some((Some(started), Some(waited_secs))) => Some(TaskQueueInfo {
            started,
            waited_secs,
        }),
        _ => None,
    })
}

/// Applies the unstarted queue wait of `task` (overlapping the current state
/// visit) to `instance`'s `@timeout` timer and `visit_queue_wait_secs`.
/// Marks `tasks.queue_wait_applied = true` atomically under the caller's
/// instance lock. Idempotent.
pub async fn apply_unstarted_queue_wait(
    conn: &mut PgConnection,
    instance_id: &str,
    task: &str,
) -> Result<Option<MovedDeadline>> {
    let row: Option<(DateTime<Utc>, DateTime<Utc>)> = sqlx::query_as(
        "SELECT queue_entered_at, queue_left_at
         FROM tasks
         WHERE id = $1 AND queue_started = false AND NOT queue_wait_applied
           AND queue_entered_at IS NOT NULL AND queue_left_at IS NOT NULL
         FOR UPDATE",
    )
    .bind(task)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((entered_at, left_at)) = row else {
        return Ok(None);
    };
    let moved = crate::machine_wait::own(conn, instance_id, entered_at, left_at, false).await?;
    sqlx::query("UPDATE tasks SET queue_wait_applied = true WHERE id = $1")
        .bind(task)
        .execute(&mut *conn)
        .await?;
    Ok(Some(moved))
}

/// Facts needed to emit and deliver a state timeout event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimeoutMeta {
    /// Total place-wait seconds excluded during the current visit.
    pub queue_wait_secs: u64,
    /// `None` when the visit requested no turn; `Some(false)` when it requested
    /// a turn that had not started; `Some(true)` once a turn started.
    pub turn_started: Option<bool>,
    /// `true` when the turn the visit currently waits on has not started.
    pub queued: bool,
}

/// Determines whether `task` has actually started, working with or without a
/// `lifetime: turn` lease group. An explicit `queue_started` recorded by the
/// lease group takes precedence.
const TASK_STARTED_SQL: &str = "SELECT CASE
    WHEN t.queue_started IS NOT NULL THEN t.queue_started
    ELSE (
        t.a2a_task_id IS NOT NULL
        OR t.resumes_used > 0
        OR t.state IN ('admitted', 'starting', 'running', 'succeeded', 'needs_review', 'timed_out', 'lost')
        OR (t.state = 'failed' AND COALESCE(t.failure_reason, '') IN (
            'crash', 'lost', 'timeout', 'budget', 'schema', 'agent_error', 'limits', 'outcome'
        ))
        OR EXISTS (
            SELECT 1 FROM leases l WHERE l.holder_task_id = t.id AND l.begun_at IS NOT NULL
        )
        OR EXISTS (
            SELECT 1 FROM task_events te
            WHERE te.task_id = t.id AND te.event->'data'->>'state' = 'running'
        )
    )
END
FROM tasks t WHERE t.id = $1";

/// Records on the current state visit whether `task` started, so a later
/// timeout after the turn ends reports `turnStarted: true` even when the
/// project has no `lifetime: turn` lease group.
pub async fn record_visit_turn_started(
    conn: &mut PgConnection,
    instance_id: &str,
    task: &str,
) -> Result<()> {
    let started: Option<bool> = sqlx::query_scalar(TASK_STARTED_SQL)
        .bind(task)
        .fetch_optional(&mut *conn)
        .await?;
    if let Some(started) = started {
        sqlx::query(
            "UPDATE machine_instances
             SET visit_turn_started = COALESCE(visit_turn_started, false) OR $2
             WHERE id = $1",
        )
        .bind(instance_id)
        .bind(started)
        .execute(conn)
        .await?;
    }
    Ok(())
}

/// Reads the timeout metadata for `instance` under the caller's lock.
pub async fn timeout_meta(conn: &mut PgConnection, instance: &InstanceRow) -> Result<TimeoutMeta> {
    let (wait_secs, visit_turn_started): (i64, Option<bool>) = sqlx::query_as(
        "SELECT visit_queue_wait_secs, visit_turn_started FROM machine_instances WHERE id = $1",
    )
    .bind(&instance.id)
    .fetch_one(&mut *conn)
    .await?;
    let (turn_started, queued) = if let Some(task) = instance.turn_task.as_deref() {
        let started: Option<bool> = sqlx::query_scalar(TASK_STARTED_SQL)
            .bind(task)
            .fetch_optional(&mut *conn)
            .await?;
        let started = started.unwrap_or(visit_turn_started.unwrap_or(false));
        (Some(started), !started)
    } else {
        (visit_turn_started, false)
    };
    Ok(TimeoutMeta {
        queue_wait_secs: u64::try_from(wait_secs.max(0)).unwrap_or(0),
        turn_started,
        queued,
    })
}

/// The instance waiting on `task`, if any.
pub async fn waiting_on(conn: &mut PgConnection, task: &str) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT id FROM machine_instances WHERE turn_task = $1 AND status IN ('active','faulted')",
    )
    .bind(task)
    .fetch_optional(conn)
    .await?)
}

/// A turn that is over while its machine still waits for it.
#[derive(Clone, Debug, sqlx::FromRow)]
pub struct EndedTurn {
    /// The machine instance waiting on the turn.
    pub instance: String,
    /// The turn's task.
    pub task: String,
    /// The terminal state the task ended in.
    pub state: String,
    /// The task's result, when it has one.
    pub result: Option<Value>,
    /// Why the task did not succeed.
    pub failure_reason: Option<String>,
    /// What went wrong, as stored on the task.
    pub failure_message: Option<String>,
}

/// Turns that ended while their machine still waits for them (a missed
/// completion hook).
pub async fn ended_turns(conn: &mut PgConnection, limit: i64) -> Result<Vec<EndedTurn>> {
    Ok(sqlx::query_as(
        "SELECT mi.id AS instance, t.id AS task, t.state, t.result, t.failure_reason, \
         t.failure_message FROM machine_instances mi \
         JOIN tasks t ON t.id = mi.turn_task
         LEFT JOIN machine_turn_attempts a ON a.task_id=t.id
         WHERE mi.status IN ('active','faulted') AND (a.retry_at IS NULL OR a.canceled OR a.retry_at<=now()
            OR a.request->'visit' IS DISTINCT FROM mi.snapshot->'visit' OR a.request->>'state'<>mi.state
            OR a.request->>'definition'<>mi.def_hash)
         AND t.state IN
         ('succeeded','needs_review','failed','canceled','timed_out','lost') LIMIT $1",
    )
    .bind(limit)
    .fetch_all(conn)
    .await?)
}

/// Fails an instance whose evaluation could not proceed.
pub async fn fail(conn: &mut PgConnection, id: &str, reason: &str) -> Result<()> {
    sqlx::query(
        "UPDATE machine_instances SET status = 'failed', needs_pump = false, \
         snapshot = jsonb_set(snapshot, '{failure}', to_jsonb($2::text)), version = version + 1, \
         updated_at = now() WHERE id = $1",
    )
    .bind(id)
    .bind(crate::jsonb::text(reason).as_ref())
    .execute(conn)
    .await?;
    Ok(())
}

/// Sets a swarm machine's role pools.
pub async fn set_roles(conn: &mut PgConnection, id: &str, roles: &Value) -> Result<()> {
    sqlx::query("UPDATE machine_instances SET roles = $2 WHERE id = $1")
        .bind(id)
        .bind(crate::jsonb::value(roles)?.as_ref())
        .execute(conn)
        .await?;
    Ok(())
}

/// Patches one top-level key of an instance's snapshot `data` (a bound
/// board item id, #12), bumping its version.
pub async fn bind_data(conn: &mut PgConnection, id: &str, key: &str, value: &Value) -> Result<()> {
    sqlx::query(
        "UPDATE machine_instances SET snapshot = jsonb_set(snapshot, ARRAY['data', $2], $3, true), \
         version = version + 1, updated_at = now() WHERE id = $1",
    )
    .bind(id)
    .bind(crate::jsonb::text(key).as_ref())
    .bind(crate::jsonb::value(value)?.as_ref())
    .execute(conn)
    .await?;
    Ok(())
}

/// Maps a swarm event to the inbox item a swarm machine sees (#13):
/// `(kind, name)`, or `None` for events a machine does not take.
pub fn swarm_event_item(kind: &str, payload: &Value) -> Option<(&'static str, Option<String>)> {
    let action = payload.get("action").and_then(Value::as_str);
    match kind {
        "swarm.member" => Some(("member", action.map(str::to_owned))),
        "swarm.item" => Some((
            "board",
            match action {
                // An update is named by the status it reached: `done`, `failed`, ….
                Some("updated") => payload
                    .pointer("/item/status")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                other => other.map(str::to_owned),
            },
        )),
        "swarm.approval" => Some(("approval", action.map(str::to_owned))),
        "swarm.idle" => Some(("external", Some("idle".to_owned()))),
        // Ownership receipts are observable without re-entering the controller.
        "swarm.state" if action == Some("ownershipTransferred") => None,
        "swarm.state" => Some((
            "external",
            payload
                .get("state")
                .and_then(Value::as_str)
                .map(|s| format!("swarm.{s}")),
        )),
        // Only messages addressed to the swarm itself reach its machine.
        "swarm.message" => payload
            .get("to")
            .and_then(Value::as_array)
            .is_some_and(|to| to.iter().any(|t| t == "swarm"))
            .then_some(("message", None)),
        _ => None,
    }
}

/// Delivers a swarm event into the swarm's machine inbox, in the event's
/// transaction (reactive boards, #13). No-op for a swarm without a machine.
#[allow(clippy::too_many_arguments)]
pub async fn deliver_swarm_event(
    conn: &mut PgConnection,
    swarm: &str,
    org: &str,
    kind: &str,
    actor: &str,
    author_kind: &str,
    payload: &Value,
    seq: i64,
) -> Result<()> {
    let hop = payload
        .get("hop")
        .and_then(Value::as_i64)
        .and_then(|h| i32::try_from(h).ok())
        .unwrap_or(0);
    let author_kind = match author_kind {
        "user" | "service" | "member" | "engine" | "machine" => author_kind.to_owned(),
        _ => "engine".to_owned(),
    };
    let item = |kind: &str, name: Option<String>, dedupe: String| NewItem {
        id: ulid::Ulid::generate().to_string(),
        kind: kind.to_owned(),
        name,
        payload: payload.clone(),
        author_kind: author_kind.clone(),
        trust: "private".to_owned(),
        sender: Some(actor.to_owned()),
        hop,
        dedupe_key: Some(dedupe),
    };
    if let Some((item_kind, name)) = swarm_event_item(kind, payload) {
        let instance: Option<(String, Value)> = sqlx::query_as(
            "SELECT id, def FROM machine_instances WHERE host_kind = 'swarm' AND host_id = $1 AND status IN ('active','faulted')",
        )
        .bind(swarm)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((instance, def)) = instance {
            // Skip host-synthesized external lifecycle events (swarm.idle,
            // swarm.state) when no state in the pinned definition declares a
            // matching external handler, so they cannot accumulate unread in
            // machine_inbox. If a state handles the event (even a state other
            // than the current one), still deliver it.
            let wanted = item_kind != "external"
                || serde_json::from_value::<daimyo_types::machine::MachineDef>(def).is_ok_and(
                    |def| {
                        def.handles_event(
                            daimyo_types::machine::EventKind::External,
                            name.as_deref(),
                        )
                    },
                );
            if wanted {
                deliver(
                    conn,
                    &instance,
                    org,
                    &item(item_kind, name, format!("swarm-event:{seq}")),
                )
                .await?;
            }
        }
    }
    // Member machines hear the board items assigned to them and the
    // messages addressed to them (#13).
    for (alias, item_kind, name) in member_recipients(kind, payload) {
        if alias == actor {
            continue;
        }
        let instance: Option<String> = sqlx::query_scalar(
            "SELECT mi.id FROM sessions s JOIN machine_instances mi \
             ON mi.host_kind = 'session' AND mi.host_id = s.id AND mi.status IN ('active','faulted') \
             WHERE s.swarm_id = $1 AND s.swarm_alias = $2 AND s.state <> 'closed'",
        )
        .bind(swarm)
        .bind(&alias)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(instance) = instance {
            deliver(
                conn,
                &instance,
                org,
                &item(item_kind, name, format!("swarm-event:{seq}:{alias}")),
            )
            .await?;
        }
    }
    Ok(())
}

/// The member aliases a swarm event concerns, with the inbox item it
/// becomes for each: the assignee of a board item, the recipients of a
/// message.
pub fn member_recipients(
    kind: &str,
    payload: &Value,
) -> Vec<(String, &'static str, Option<String>)> {
    let aliases = |v: Option<&Value>| -> Vec<String> {
        match v {
            Some(Value::String(s)) => vec![s.clone()],
            Some(Value::Array(a)) => a
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect(),
            _ => Vec::new(),
        }
    };
    let reserved = |a: &String| a != "swarm" && a != "owner";
    match kind {
        "swarm.item" => {
            let name = swarm_event_item(kind, payload).and_then(|(_, name)| name);
            aliases(payload.pointer("/item/assignee"))
                .into_iter()
                .filter(reserved)
                .map(|a| (a, "board", name.clone()))
                .collect()
        }
        "swarm.message" => aliases(payload.get("to"))
            .into_iter()
            .filter(reserved)
            .map(|a| (a, "message", None))
            .collect(),
        _ => Vec::new(),
    }
}

/// Appends an effect a decision added after its commit (a delivery to
/// another instance, swarm work). Its ordinal follows the decision's own,
/// taken under the instance lock the caller holds.
pub async fn push_effect(
    conn: &mut PgConnection,
    instance_id: &str,
    org_id: &str,
    journal_seq: i64,
    effect: &Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO machine_effects (instance_id, org_id, journal_seq, ordinal, effect) \
         SELECT $1, $2, $3, GREATEST(10000, COALESCE(MAX(ordinal), 0) + 1), $4 \
         FROM machine_effects WHERE instance_id = $1 AND journal_seq = $3",
    )
    .bind(instance_id)
    .bind(org_id)
    .bind(journal_seq)
    .bind(crate::jsonb::value(effect)?.as_ref())
    .execute(conn)
    .await?;
    Ok(())
}

/// One swarm member as a swarm machine sees it.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberProjection {
    /// Alias.
    pub alias: String,
    /// Agent backing this member session.
    pub agent: String,
    /// Its session.
    pub session_id: String,
    /// Session state (`hot`, `cold`, …).
    pub session_state: String,
    /// Last activity.
    pub last_activity_at: DateTime<Utc>,
    /// Its machine's state, when it runs one.
    pub machine_state: Option<String>,
    /// Its machine's status.
    pub machine_status: Option<String>,
    /// The turn its machine waits on.
    pub turn_task: Option<String>,
    /// When the latest turn of this session that succeeded ended; `null`
    /// until one has. A failed or unfinished turn never sets it.
    pub last_successful_turn_at: Option<DateTime<Utc>>,
}

/// The open members of a swarm with their machine state (#11).
pub async fn swarm_members(conn: &mut PgConnection, swarm: &str) -> Result<Vec<MemberProjection>> {
    let rows = sqlx::query(
        "SELECT s.swarm_alias, s.agent, s.id, s.state, s.last_activity_at, mi.state AS machine_state, \
         mi.status AS machine_status, mi.turn_task, \
         (SELECT max(t.ended_at) FROM tasks t WHERE t.session_id = s.id AND t.turn IS NOT NULL \
             AND t.state = 'succeeded') AS last_successful_turn_at FROM sessions s \
         LEFT JOIN machine_instances mi ON mi.host_kind = 'session' AND mi.host_id = s.id \
         WHERE s.swarm_id = $1 AND s.state <> 'closed' AND s.swarm_alias IS NOT NULL \
         ORDER BY s.swarm_alias",
    )
    .bind(swarm)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(MemberProjection {
                alias: row.try_get("swarm_alias")?,
                agent: row.try_get("agent")?,
                session_id: row.try_get("id")?,
                session_state: row.try_get("state")?,
                last_activity_at: row.try_get("last_activity_at")?,
                machine_state: row.try_get("machine_state")?,
                machine_status: row.try_get("machine_status")?,
                turn_task: row.try_get("turn_task")?,
                last_successful_turn_at: row.try_get("last_successful_turn_at")?,
            })
        })
        .collect()
}

pub use daimyo_types::swarm::{BoardBrief, BoardGroup};

/// A window of items and full group aggregates from one database snapshot.
pub struct BoardSnapshot {
    /// Machine-visible items.
    pub items: Vec<BoardBrief>,
    /// Includes settled history outside the item window.
    pub groups: std::collections::BTreeMap<String, BoardGroup>,
}

#[derive(Default)]
struct GroupBuilder {
    statuses: Vec<daimyo_kernel::board::Status>,
    activity: daimyo_kernel::fanout::Activity,
}

impl GroupBuilder {
    fn finish(self) -> BoardGroup {
        use daimyo_kernel::board::Status as S;
        let Self { statuses, activity } = self;
        let count = |s| statuses.iter().filter(|x| **x == s).count();
        let (done, failed, canceled) = (count(S::Done), count(S::Failed), count(S::Canceled));
        let outcome = daimyo_kernel::fanout::group_outcome(statuses.iter().copied());
        BoardGroup {
            total: statuses.len(),
            done,
            failed,
            canceled,
            pending: statuses.len() - done - failed - canceled,
            settled: outcome.is_some(),
            outcome: outcome.map(|o| o.as_str()),
            running: activity.running,
            runnable: activity.runnable,
            waiting: activity.waiting,
            impossible: activity.impossible,
            quiescent: activity.quiescent(),
        }
    }
}

/// A swarm's board items, newest last: every unsettled item, plus the
/// newest `limit` settled ones. Unsettled items are what machines and the
/// pool scaler act on, so a long-lived board never pushes them out of view
/// (the swarm's item cap bounds them); settled history is what is bounded.
pub async fn board_brief(
    conn: &mut PgConnection,
    swarm: &str,
    limit: i64,
) -> Result<Vec<BoardBrief>> {
    Ok(board_snapshot(conn, swarm, limit).await?.items)
}

/// Project all groups and the bounded board window together.
pub async fn board_snapshot(
    conn: &mut PgConnection,
    swarm: &str,
    limit: i64,
) -> Result<BoardSnapshot> {
    // Window the display fields only. Hidden predecessors still decide
    // satisfaction, and all edges must come from the same MVCC snapshot.
    let rows = sqlx::query(
        "WITH recent AS MATERIALIZED (SELECT id FROM board_items
           WHERE swarm_id=$1 AND status IN ('done','failed','canceled')
           ORDER BY created_at DESC,id DESC LIMIT $2)
         SELECT id,status,item_group,visible,
                CASE WHEN visible THEN blocked_by ELSE '{}' END AS blocked_by,
                CASE WHEN visible THEN title END AS title,
                CASE WHEN visible THEN assignee END AS assignee,version,
                CASE WHEN visible THEN metadata->>'role' END AS role,
                CASE WHEN visible THEN item_key END AS item_key
         FROM (SELECT *, status NOT IN ('done','failed','canceled')
                 OR id IN (SELECT id FROM recent) AS visible
               FROM board_items WHERE swarm_id=$1) b ORDER BY created_at,id",
    )
    .bind(swarm)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    let edges = rows
        .iter()
        .map(|row| {
            let status: daimyo_types::swarm::SwarmItemStatus =
                crate::store::parse_enum("swarm item status", row.try_get("status")?)?;
            Ok((
                row.try_get::<&str, _>("id")?,
                status,
                row.try_get::<Vec<String>, _>("blocked_by")?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let graph = daimyo_kernel::board::Dependencies::new(
        edges
            .iter()
            .map(|(id, s, deps)| (*id, (*s).into(), deps.as_slice())),
    );
    let mut items = Vec::new();
    let mut groups = std::collections::BTreeMap::<String, GroupBuilder>::new();
    for (row, (id, status, deps)) in rows.iter().zip(&edges) {
        let (state, unsatisfied_by) = graph.resolve(deps);
        let group: Option<String> = row.try_get("item_group")?;
        if let Some(name) = &group {
            let g = groups.entry(name.clone()).or_default();
            g.statuses.push((*status).into());
            g.activity.observe((*status).into(), state);
        }
        if !row.try_get::<bool, _>("visible")? {
            continue;
        }
        items.push(BoardBrief {
            id: (*id).into(),
            title: row.try_get("title")?,
            status: status.as_str().into(),
            assignee: row.try_get("assignee")?,
            role: row.try_get("role")?,
            version: row.try_get("version")?,
            blocked_by: deps.clone(),
            dependency_state: state.as_str().into(),
            unsatisfied_by,
            key: row.try_get("item_key")?,
            group,
        });
    }
    Ok(BoardSnapshot {
        items,
        groups: groups
            .into_iter()
            .map(|(name, g)| (name, g.finish()))
            .collect(),
    })
}

/// The board item a machine effect created, if it did (idempotent apply).
pub async fn board_item_by_effect(
    conn: &mut PgConnection,
    swarm: &str,
    key: &str,
) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT id FROM board_items WHERE swarm_id = $1 AND metadata->>'machineEffect' = $2 LIMIT 1",
    )
    .bind(swarm)
    .bind(key)
    .fetch_optional(conn)
    .await?)
}

/// Pin one admitted attempt alongside the durable turn pointer.
pub async fn pin_attempt(
    conn: &mut PgConnection,
    instance: &str,
    task: &str,
    key: &str,
    attempt: u32,
    request: &Value,
    policy: &daimyo_types::machine::TurnRetry,
) -> Result<()> {
    use daimyo_types::machine::LaunchFailure;
    let delay = (attempt < policy.attempts).then(|| policy.backoff.delay_seconds(attempt) as i32);
    let reasons: Vec<_> = policy
        .on
        .iter()
        .map(|reason| match reason {
            LaunchFailure::Start => "start",
            LaunchFailure::AvailabilityHold => "availability_hold",
        })
        .collect();
    sqlx::query(
        "INSERT INTO machine_turn_attempts(instance_id,task_id,effect_key,attempt,request,retry_after,reasons)
       VALUES ($1,$2,$3,$4,$5,$6,$7)",
    )
       .bind(instance)
.bind(task)
.bind(key)
.bind(attempt as i32)
.bind(crate::jsonb::value(request)?.as_ref())
.bind(delay)
.bind(reasons)
.execute(conn)
.await?;
    Ok(())
}

/// Only the supervisor failing a still-pending turn may attest that it
/// never ran. Absence of a tool event is not evidence of non-execution.
pub async fn certify_launch_failure(conn: &mut PgConnection, task: &str) -> Result<()> {
    sqlx::query("UPDATE machine_turn_attempts a SET retry_at=clock_timestamp()+make_interval(secs=>a.retry_after)
        FROM tasks t WHERE t.id=$1 AND t.id=a.task_id AND t.state='failed'
        AND t.failure_reason=ANY(a.reasons) AND a.retry_after IS NOT NULL AND a.retry_at IS NULL
        AND NOT t.cancel_requested AND t.superseded_at IS NULL AND t.resumes_used=0 AND NOT a.canceled")
        .bind(task).execute(conn).await?;
    Ok(())
}

/// Lock the attempt at the dispatch boundary. The machine lock serializes
/// this with replacement, exit and close. Return due flag and pinned request.
pub async fn launch_retry(
    conn: &mut PgConnection,
    task: &str,
) -> Result<Option<(bool, Value, String, i32)>> {
    Ok(sqlx::query_as(
        "SELECT a.retry_at<=clock_timestamp(),a.request,a.effect_key,a.attempt
        FROM machine_turn_attempts a JOIN tasks t ON t.id=a.task_id
        WHERE t.id=$1 AND a.retry_at IS NOT NULL AND NOT a.canceled AND NOT t.cancel_requested
        AND t.state='failed' AND t.superseded_at IS NULL AND t.failure_reason=ANY(a.reasons)
        FOR UPDATE OF a",
    )
    .bind(task)
    .fetch_optional(conn)
    .await?)
}

/// Under the session lock, also exclude newer turns outside the machine.
pub async fn latest_turn(conn: &mut PgConnection, task: &str) -> Result<bool> {
    Ok(sqlx::query_scalar("SELECT EXISTS (SELECT FROM tasks t JOIN sessions s ON s.id=t.session_id
         WHERE t.id=$1 AND s.next_turn=t.turn+1 AND NOT t.cancel_requested AND t.superseded_at IS NULL)")
        .bind(task).fetch_one(conn).await?)
}

/// Public progress for a retryable turn. Never project its input or grants.
pub async fn attempt_progress(conn: &mut PgConnection, task: &str) -> Result<Option<Value>> {
    Ok(sqlx::query_scalar(
        "SELECT jsonb_strip_nulls(jsonb_build_object('attempt',attempt,
        'effectKey',effect_key,'retryAt',CASE WHEN NOT canceled THEN retry_at END))
        FROM machine_turn_attempts WHERE task_id=$1",
    )
    .bind(task)
    .fetch_optional(conn)
    .await?)
}

#[cfg(test)]
mod recipient_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn board_assignees_and_message_recipients_reach_member_machines() {
        let item =
            json!({"action": "updated", "item": {"status": "done", "assignee": "builder-1"}});
        assert_eq!(
            member_recipients("swarm.item", &item),
            vec![("builder-1".to_owned(), "board", Some("done".to_owned()))]
        );
        let msg = json!({"to": ["a", "swarm", "owner", "b"]});
        let to: Vec<String> = member_recipients("swarm.message", &msg)
            .into_iter()
            .map(|r| r.0)
            .collect();
        assert_eq!(to, vec!["a".to_owned(), "b".to_owned()]);
        assert!(member_recipients("swarm.member", &json!({"to": "a"})).is_empty());
    }
}
