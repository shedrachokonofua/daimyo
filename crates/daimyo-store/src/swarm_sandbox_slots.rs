//! Swarm sandbox (roadmap #17): the declaration on the swarm, its one pod,
//! and the durable, fenced bindings of member sessions to the pod's slots.
//!
//! A slot moves `free → bound → releasing → free`. Every bind and every
//! release start bumps `generation`, so a caller that checked a binding at
//! one generation can tell (and is refused) when the slot changed holders.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgConnection, Row};

use crate::Result;

/// A slot that exhausts its reset budget stays fenced until pod retirement.
pub const RESET_FAILURE_LIMIT: i32 = 3;

/// A slot's state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum SlotState {
    /// Nobody holds it.
    Free,
    /// A member session holds it.
    Bound,
    /// Its holder is gone; its processes and files are being reset.
    Releasing,
}

impl SlotState {
    fn parse(text: &str) -> Self {
        match text {
            "bound" => Self::Bound,
            "releasing" => Self::Releasing,
            _ => Self::Free,
        }
    }
}

/// One container of a swarm's sandbox pod.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Slot {
    /// The pod's sandbox.
    pub sandbox_id: String,
    /// The slot number (container `slot-<slot>`).
    pub slot: i32,
    /// The swarm.
    pub swarm_id: String,
    /// The owning org.
    pub org_id: String,
    /// Free, bound or releasing.
    pub state: SlotState,
    /// The holding member session.
    pub session_id: Option<String>,
    /// The holder's alias.
    pub alias: Option<String>,
    /// Bumped on every bind and release.
    pub generation: i64,
    /// The holder's mounts are materialized in the container.
    pub prepared: bool,
    /// The last change.
    pub updated_at: DateTime<Utc>,
}

macro_rules! slot_columns {
    () => {
        "sandbox_id, slot, swarm_id, org_id, state, session_id, alias, generation, prepared, \
         updated_at"
    };
}

fn slot(row: sqlx::postgres::PgRow) -> Result<Slot> {
    Ok(Slot {
        sandbox_id: row.try_get("sandbox_id")?,
        slot: row.try_get("slot")?,
        swarm_id: row.try_get("swarm_id")?,
        org_id: row.try_get("org_id")?,
        state: SlotState::parse(row.try_get::<&str, _>("state")?),
        session_id: row.try_get("session_id")?,
        alias: row.try_get("alias")?,
        generation: row.try_get("generation")?,
        prepared: row.try_get("prepared")?,
        updated_at: row.try_get("updated_at")?,
    })
}

/// A swarm's sandbox as its row holds them.
#[derive(Clone, Debug, PartialEq)]
pub struct SandboxHead {
    /// The swarm.
    pub swarm_id: String,
    /// The owning org.
    pub org_id: String,
    /// The swarm's state (`open`, `closing`, `closed`).
    pub swarm_state: String,
    /// When the swarm expires.
    pub expires_at: DateTime<Utc>,
    /// The declaration (`{class, roles}`), if any.
    pub sandbox: Option<Value>,
    /// The principal that declared it, which owns the pod.
    pub principal: Option<Value>,
    /// The current pod's sandbox, if any.
    pub sandbox_id: Option<String>,
    /// Seconds the pod stays up with no slot held.
    pub idle_s: Option<i32>,
    /// The swarm's own role pools (`{}` when none).
    pub roles: Value,
}

fn head(row: sqlx::postgres::PgRow) -> Result<SandboxHead> {
    Ok(SandboxHead {
        swarm_id: row.try_get("id")?,
        org_id: row.try_get("org_id")?,
        swarm_state: row.try_get("state")?,
        expires_at: row.try_get("expires_at")?,
        sandbox: row.try_get("sandbox")?,
        principal: row.try_get("sandbox_principal")?,
        sandbox_id: row.try_get("sandbox_pod")?,
        idle_s: row.try_get("sandbox_idle_s")?,
        roles: row.try_get("roles")?,
    })
}

macro_rules! head_columns {
    () => {
        "id, org_id, state, expires_at, sandbox, sandbox_principal, sandbox_pod, sandbox_idle_s, roles"
    };
}

/// The swarm's sandbox head.
pub async fn get(conn: &mut PgConnection, swarm: &str) -> Result<Option<SandboxHead>> {
    sqlx::query(concat!(
        "SELECT ",
        head_columns!(),
        " FROM swarms WHERE id = $1"
    ))
    .bind(swarm)
    .fetch_optional(conn)
    .await?
    .map(head)
    .transpose()
}

/// The swarm's sandbox head, locking the swarm row (`FOR UPDATE`): pod
/// creation is serialized on it.
pub async fn lock(conn: &mut PgConnection, swarm: &str) -> Result<Option<SandboxHead>> {
    sqlx::query(concat!(
        "SELECT ",
        head_columns!(),
        " FROM swarms WHERE id = $1 FOR UPDATE"
    ))
    .bind(swarm)
    .fetch_optional(conn)
    .await?
    .map(head)
    .transpose()
}

/// Sets (or, with `None`, removes) the declaration and its principal.
pub async fn declare(
    conn: &mut PgConnection,
    swarm: &str,
    sandbox: Option<&Value>,
    principal: Option<&Value>,
) -> Result<()> {
    sqlx::query(
        "UPDATE swarms SET sandbox = $2, sandbox_principal = $3, updated_at = now() WHERE id = $1",
    )
    .bind(swarm)
    .bind(sandbox)
    .bind(principal)
    .execute(conn)
    .await?;
    Ok(())
}

/// Machine role pools of a swarm (`roles` of its active swarm machines),
/// beside the swarm's own in [`SandboxHead::roles`].
pub async fn machine_roles(conn: &mut PgConnection, swarm: &str) -> Result<Vec<Value>> {
    Ok(sqlx::query_scalar(
        "SELECT roles FROM machine_instances \
         WHERE host_kind = 'swarm' AND host_id = $1 AND status = 'active'",
    )
    .bind(swarm)
    .fetch_all(conn)
    .await?)
}

/// Makes `sandbox` the swarm's pod with `containers` free slots, dropping
/// any slots of an earlier pod. Run under [`lock`].
pub async fn set_pod(
    conn: &mut PgConnection,
    swarm: &str,
    org: &str,
    sandbox: &str,
    containers: i32,
    idle_s: i32,
) -> Result<()> {
    sqlx::query("DELETE FROM swarm_sandbox_slots WHERE swarm_id = $1")
        .bind(swarm)
        .execute(&mut *conn)
        .await?;
    sqlx::query(
        "UPDATE swarms SET sandbox_pod = $2, sandbox_idle_s = $3, updated_at = now() WHERE id = $1",
    )
    .bind(swarm)
    .bind(sandbox)
    .bind(idle_s)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO swarm_sandbox_slots (sandbox_id, slot, swarm_id, org_id) \
         SELECT $1, s, $2, $3 FROM generate_series(0, $4 - 1) AS s",
    )
    .bind(sandbox)
    .bind(swarm)
    .bind(org)
    .bind(containers)
    .execute(conn)
    .await?;
    Ok(())
}

/// Forgets `sandbox` as the swarm's pod (and its slots), if it still is.
pub async fn clear_pod(conn: &mut PgConnection, swarm: &str, sandbox: &str) -> Result<bool> {
    sqlx::query("DELETE FROM swarm_sandbox_slots WHERE swarm_id = $1 AND sandbox_id = $2")
        .bind(swarm)
        .bind(sandbox)
        .execute(&mut *conn)
        .await?;
    Ok(sqlx::query(
        "UPDATE swarms SET sandbox_pod = NULL, updated_at = now() \
         WHERE id = $1 AND sandbox_pod = $2",
    )
    .bind(swarm)
    .bind(sandbox)
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// The slots of a pod, by number.
pub async fn slots(conn: &mut PgConnection, sandbox: &str) -> Result<Vec<Slot>> {
    sqlx::query(concat!(
        "SELECT ",
        slot_columns!(),
        " FROM swarm_sandbox_slots WHERE sandbox_id = $1 ORDER BY slot"
    ))
    .bind(sandbox)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(slot)
    .collect()
}

/// The slot a member session holds (bound or releasing), if any.
pub async fn held_by(conn: &mut PgConnection, swarm: &str, session: &str) -> Result<Option<Slot>> {
    sqlx::query(concat!(
        "SELECT ",
        slot_columns!(),
        " FROM swarm_sandbox_slots WHERE swarm_id = $1 AND session_id = $2"
    ))
    .bind(swarm)
    .bind(session)
    .fetch_optional(conn)
    .await?
    .map(slot)
    .transpose()
}

/// What [`bind`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Bind {
    /// The session holds this slot (newly or already).
    Bound(Slot),
    /// The session's earlier slot is still being reset.
    Releasing(Slot),
    /// The pod is draining after repeated reset failures.
    Draining,
    /// Every slot of the pod is held.
    Full {
        /// How many slots the pod has.
        slots: i64,
    },
}

/// Binds `session` (as `alias`) to a free slot of `sandbox`, or returns the
/// slot it already holds: idempotent on retry, and two sessions never get
/// one slot (the row lock with `SKIP LOCKED`); two binds of one session
/// serialize on an advisory lock, and the unique session index backs that.
pub async fn bind(
    conn: &mut PgConnection,
    swarm: &str,
    sandbox: &str,
    session: &str,
    alias: &str,
) -> Result<Bind> {
    // A savepoint (or a transaction of its own outside one) holding a
    // per-session advisory lock until the caller's transaction ends: a
    // second bind of the same session waits for the first and then finds
    // its slot, instead of taking another one or seeing every free slot
    // locked.
    let mut attempt = sqlx::Connection::begin(&mut *conn).await?;
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended('swarm-sandbox/' || $1 || '/' || $2, 0))",
    )
    .bind(swarm)
    .bind(session)
    .execute(&mut *attempt)
    .await?;
    if let Some(held) = held_by(&mut attempt, swarm, session).await? {
        attempt.commit().await?;
        return Ok(match held.state {
            SlotState::Releasing => Bind::Releasing(held),
            _ => Bind::Bound(held),
        });
    }
    // Shared for new admissions, exclusive for recording a failure. Read
    // the marker in a fresh statement after taking the lock. A concurrent
    // bind either commits before the drain or observes it. Existing holders
    // above may continue to use their own containers throughout.
    sqlx::query("SELECT id FROM sandboxes WHERE id = $1 FOR SHARE")
        .bind(sandbox)
        .execute(&mut *attempt)
        .await?;
    let draining: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM swarm_sandbox_slots
                        WHERE sandbox_id = $1 AND reset_failures >= $2)",
    )
    .bind(sandbox)
    .bind(RESET_FAILURE_LIMIT)
    .fetch_one(&mut *attempt)
    .await?;
    if draining {
        attempt.commit().await?;
        return Ok(Bind::Draining);
    }
    let bound = sqlx::query(concat!(
        "UPDATE swarm_sandbox_slots SET state = 'bound', session_id = $3, alias = $4, \
                generation = generation + 1, prepared = false, updated_at = now() \
         WHERE (sandbox_id, slot) = ( \
             SELECT sandbox_id, slot FROM swarm_sandbox_slots \
             WHERE sandbox_id = $1 AND swarm_id = $2 AND state = 'free' \
             ORDER BY slot LIMIT 1 FOR UPDATE SKIP LOCKED) \
         RETURNING ",
        slot_columns!()
    ))
    .bind(sandbox)
    .bind(swarm)
    .bind(session)
    .bind(alias)
    .fetch_optional(&mut *attempt)
    .await;
    match bound {
        Ok(Some(row)) => {
            attempt.commit().await?;
            Ok(Bind::Bound(slot(row)?))
        }
        Ok(None) => {
            attempt.commit().await?;
            let slots: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM swarm_sandbox_slots WHERE sandbox_id = $1",
            )
            .bind(sandbox)
            .fetch_one(conn)
            .await?;
            Ok(Bind::Full { slots })
        }
        // The same session bound concurrently: answer with its slot.
        Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
            attempt.rollback().await?;
            match held_by(conn, swarm, session).await? {
                Some(held) if held.state == SlotState::Releasing => Ok(Bind::Releasing(held)),
                Some(held) => Ok(Bind::Bound(held)),
                None => Err(sqlx::Error::Database(e).into()),
            }
        }
        Err(e) => {
            attempt.rollback().await?;
            Err(e.into())
        }
    }
}

/// Recheck a binding under the slot lock before claiming its live mounts.
/// None means the caller observed a superseded generation.
pub async fn lock_preparation(
    conn: &mut PgConnection,
    slot: &Slot,
    session: &str,
) -> Result<Option<bool>> {
    Ok(sqlx::query_scalar("SELECT prepared FROM swarm_sandbox_slots
        WHERE sandbox_id=$1 AND slot=$2 AND generation=$3 AND session_id=$4 AND state='bound' FOR UPDATE")
        .bind(&slot.sandbox_id).bind(slot.slot).bind(slot.generation).bind(session).fetch_optional(conn).await?)
}

/// Records that the holder's mounts are in the container, if the slot is
/// still bound at `generation`.
pub async fn mark_prepared(
    conn: &mut PgConnection,
    sandbox: &str,
    slot_no: i32,
    generation: i64,
) -> Result<bool> {
    Ok(sqlx::query(
        "UPDATE swarm_sandbox_slots SET prepared = true, updated_at = now() \
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'bound'",
    )
    .bind(sandbox)
    .bind(slot_no)
    .bind(generation)
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// Starts releasing a bound slot, if it is still at `generation`: the slot
/// turns `releasing` and its generation moves on, so execs checked against
/// the binding are refused from here on.
pub async fn begin_release(
    conn: &mut PgConnection,
    sandbox: &str,
    slot_no: i32,
    generation: i64,
) -> Result<Option<Slot>> {
    sqlx::query(concat!("UPDATE swarm_sandbox_slots SET state = 'releasing', generation = generation + 1, updated_at = now() \
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'bound' \
         RETURNING ", slot_columns!()))
    .bind(sandbox)
    .bind(slot_no)
    .bind(generation)
    .fetch_optional(conn)
    .await?
    .map(slot)
    .transpose()
}

/// Record one failed post-sync reset. Consume the generation so a late
/// completion or duplicate failure cannot change the outcome. At the limit
/// the releasing slot itself is the durable drain marker for the whole pod.
pub async fn fail_reset(conn: &mut PgConnection, held: &Slot) -> Result<Option<i32>> {
    let mut tx = sqlx::Connection::begin(conn).await?;
    sqlx::query("SELECT id FROM sandboxes WHERE id = $1 FOR NO KEY UPDATE")
        .bind(&held.sandbox_id)
        .execute(&mut *tx)
        .await?;
    let failures = sqlx::query_scalar(
        "UPDATE swarm_sandbox_slots
         SET reset_failures = reset_failures + 1, generation = generation + 1, updated_at = now()
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3
           AND state = 'releasing' AND reset_failures < $4
         RETURNING reset_failures",
    )
    .bind(&held.sandbox_id)
    .bind(held.slot)
    .bind(held.generation)
    .bind(RESET_FAILURE_LIMIT)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(failures)
}

/// Frees a releasing slot after its reset, if it is still at `generation`.
pub async fn finish_release(
    conn: &mut PgConnection,
    sandbox: &str,
    slot_no: i32,
    generation: i64,
) -> Result<bool> {
    Ok(sqlx::query(
        "UPDATE swarm_sandbox_slots SET state = 'free', session_id = NULL, alias = NULL, reset_failures = 0, updated_at = now() \
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'releasing' AND reset_failures < $4",
    )
    .bind(sandbox)
    .bind(slot_no)
    .bind(generation)
    .bind(RESET_FAILURE_LIMIT)
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// Slots to release: bound to a session that is closed, gone, or no longer
/// the swarm's member, or releasing for longer than `stuck_after` (a reset
/// that died midway). Across orgs; for the sweeper.
pub async fn to_release(
    conn: &mut PgConnection,
    stuck_before: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<Slot>> {
    sqlx::query(
        "SELECT h.sandbox_id, h.slot, h.swarm_id, h.org_id, h.state, h.session_id, h.alias, \
                h.generation, h.prepared, h.updated_at \
         FROM swarm_sandbox_slots h LEFT JOIN sessions s ON s.id = h.session_id \
         WHERE (h.state = 'bound' AND (s.id IS NULL OR s.state = 'closed' \
                                       OR s.swarm_id IS DISTINCT FROM h.swarm_id)) \
            OR (h.state = 'releasing' AND h.updated_at < $1 AND h.reset_failures < $3) \
         ORDER BY h.updated_at LIMIT $2",
    )
    .bind(stuck_before)
    .bind(limit)
    .bind(RESET_FAILURE_LIMIT)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(slot)
    .collect()
}

/// Renews the release fence before a retry or after a long sync. Bumping
/// generation invalidates even a retry already selected by another sweep.
pub async fn retry_release(
    conn: &mut PgConnection,
    sandbox: &str,
    slot_no: i32,
    generation: i64,
) -> Result<Option<Slot>> {
    sqlx::query(concat!(
        "UPDATE swarm_sandbox_slots SET generation = generation + 1, updated_at = now() \
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'releasing' AND reset_failures < $4 \
         RETURNING ",
        slot_columns!()
    ))
    .bind(sandbox)
    .bind(slot_no)
    .bind(generation)
    .bind(RESET_FAILURE_LIMIT)
    .fetch_optional(conn)
    .await?
    .map(slot)
    .transpose()
}

/// Swarm sandbox pods to take down: their swarm is no longer open or has dropped
/// its sandbox, the pod is gone or failed over 30 seconds ago (so a failing
/// pod is not relaunched on every call), the declaration now names another class,
/// a reset exhausted its budget and every other slot is free or exhausted,
/// or no slot has been held for the pod's idle time. `(swarm, org, sandbox)`, across orgs.
pub async fn to_retire(
    conn: &mut PgConnection,
    now: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<(String, String, String)>> {
    // bool_and is NULL when every slot is free, so idle TTL still applies.
    Ok(sqlx::query_as(
        "SELECT w.id, w.org_id, w.sandbox_pod FROM swarms w \
         WHERE w.sandbox_pod IS NOT NULL AND ( \
             w.state <> 'open' OR w.sandbox IS NULL \
             OR EXISTS (SELECT 1 FROM sandboxes s WHERE s.id = w.sandbox_pod \
                        AND (s.state = 'deleted' OR s.class <> w.sandbox->>'class' \
                             OR (s.state = 'failed' AND s.updated_at < $1 - interval '30 seconds'))) \
             OR (SELECT bool_and(h.reset_failures >= $3) FROM swarm_sandbox_slots h
                 WHERE h.sandbox_id = w.sandbox_pod AND h.state <> 'free')
             OR ( \
               NOT EXISTS (SELECT 1 FROM swarm_sandbox_slots h \
                           WHERE h.sandbox_id = w.sandbox_pod AND h.state <> 'free') \
               AND coalesce((SELECT max(h.updated_at) FROM swarm_sandbox_slots h \
                             WHERE h.sandbox_id = w.sandbox_pod), w.updated_at) \
                   < $1 - make_interval(secs => coalesce(w.sandbox_idle_s, 900)))) \
         ORDER BY w.id LIMIT $2",
    )
    .bind(now)
    .bind(limit)
    .bind(RESET_FAILURE_LIMIT)
    .fetch_all(conn)
    .await?)
}
