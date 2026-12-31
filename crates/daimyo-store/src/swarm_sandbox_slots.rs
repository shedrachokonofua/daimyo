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

/// After this many failed saves of one release, the sweeper archives the work
/// directory instead ([`Rescue`]).
pub const SAVE_FAILURE_LIMIT: i32 = 3;

/// SQL: the pod `p` is close to its end, so its slots are given back while
/// there is still time to save them. A short-lived pod gets a shorter margin.
macro_rules! draining {
    ($now:literal) => {
        concat!(
            "p.expires_at < ",
            $now,
            " + least(interval '15 minutes', (p.expires_at - p.created_at) / 8)"
        )
    };
}

/// SQL: slot `h` may hold work that is saved nowhere else. A slot whose resets
/// failed was saved before its first reset.
macro_rules! unsaved {
    () => {
        "(h.state = 'bound' OR (h.state = 'releasing' AND h.reset_failures = 0))"
    };
}

/// SQL: a session currently has a live supervised remote command job
/// (`generation = 'engine'`, `kind = 'command'`). Such a slot must never be
/// parked, saved as final, or released.
///
/// Takes the outer `swarm_sandbox_slots` table name or alias (never a bare
/// column name) so `session_id` can never capture `session_jobs.session_id`
/// inside the `EXISTS` subquery.
macro_rules! live_remote_job {
    ($table:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM session_jobs j ",
            "WHERE j.session_id = ",
            $table,
            ".session_id AND j.generation = 'engine' AND j.kind = 'command' ",
            "AND j.state IN ('running', 'stopping'))"
        )
    };
}

/// SQL: the member session has a queued or active turn requiring this slot's
/// exact pod UID (`runTurn.requireSandbox`). The slot stays held until that
/// turn ends or is canceled.
macro_rules! held_for_required_turn {
    ($table:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM tasks t ",
            "JOIN sandboxes tp ON tp.id = ",
            $table,
            ".sandbox_id ",
            "WHERE t.session_id = ",
            $table,
            ".session_id AND t.required_sandbox_pod_uid IS NOT NULL ",
            "AND t.required_sandbox_pod_uid = tp.pod_uid ",
            "AND t.ended_at IS NULL AND NOT t.cancel_requested ",
            "AND t.state IN ('pending', 'admitted', 'starting', 'running'))"
        )
    };
}

/// SQL: a preparation action (`prepareSandbox`) currently holds a live lease
/// on this slot. The lease is renewed while commands run and lapses after a
/// server crash so a dead worker never pins a slot forever.
macro_rules! preparing_active {
    ($table:literal) => {
        concat!(
            "(",
            $table,
            ".preparing_until IS NOT NULL AND ",
            $table,
            ".preparing_until > now())"
        )
    };
}

/// SQL: the pods to give up because a start waits for room: running, nobody
/// at work in them (and no live remote job), and none of their own members
/// waiting. Pods with nothing left to release come first, then the longest
/// parked.
///
/// `node` waiters can reclaim parked pods globally; `quota` (namespace
/// ResourceQuota) and `org` (DB `concurrent_sandboxes`) waiters can ONLY
/// reclaim parked pods from their own org, so one org never evicts another
/// org's pod without freeing room for itself.
macro_rules! spare_pods {
    () => {
        concat!(
            "(SELECT id FROM ( \
            SELECT sp.id, \
                   row_number() OVER (ORDER BY u.held, u.since, sp.id) AS global_rn, \
                   row_number() OVER (PARTITION BY sp.org_id ORDER BY u.held, u.since, sp.id) AS org_rn, \
                   greatest(0, \
                       (SELECT count(*) FROM swarm_pod_launches l \
                        JOIN sandboxes q ON q.id = l.sandbox_id AND q.state = 'creating' \
                        WHERE l.waiting_for = 'node' \
                          AND EXISTS (SELECT 1 FROM swarm_sandbox_waits o WHERE o.swarm_id = l.swarm_id \
                                      AND o.seen_at > now() - interval '10 minutes')) \
                     - (SELECT count(*) FROM sandboxes g WHERE g.labels->>'swarmSandbox' = 'true' \
                        AND g.state IN ('deleting', 'deleted') \
                        AND g.updated_at > now() - interval '1 minute')) AS node_need, \
                   greatest(0, \
                       (SELECT count(*) FROM swarm_pod_launches l \
                        JOIN sandboxes q ON q.id = l.sandbox_id AND q.state = 'creating' \
                        WHERE l.waiting_for IN ('quota', 'org') \
                          AND l.org_id = sp.org_id \
                          AND EXISTS (SELECT 1 FROM swarm_sandbox_waits o WHERE o.swarm_id = l.swarm_id \
                                      AND o.seen_at > now() - interval '10 minutes')) \
                     - (SELECT count(*) FROM sandboxes g WHERE g.labels->>'swarmSandbox' = 'true' \
                        AND g.org_id = sp.org_id \
                        AND g.state IN ('deleting', 'deleted') \
                        AND g.updated_at > now() - interval '1 minute')) AS org_need \
            FROM swarms sw JOIN sandboxes sp ON sp.id = sw.sandbox_pod \
            CROSS JOIN LATERAL ( \
                SELECT bool_or(sh.state = 'bound' AND (sh.parked_at IS NULL OR ",
            live_remote_job!("sh"),
            " OR ",
            preparing_active!("sh"),
            " OR ",
            held_for_required_turn!("sh"),
            ")) AS busy, \
                       bool_or(sh.state <> 'free') AS held, \
                       max(coalesce(sh.parked_at, sh.updated_at)) AS since \
                FROM swarm_sandbox_slots sh WHERE sh.sandbox_id = sp.id) u \
            WHERE sp.state = 'ready' AND NOT coalesce(u.busy, false) \
              AND NOT EXISTS (SELECT 1 FROM swarm_sandbox_waits o WHERE o.swarm_id = sw.id \
                              AND o.seen_at > now() - interval '30 seconds') \
          ) candidates \
          WHERE global_rn <= node_need OR org_rn <= org_need)"
        )
    };
}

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
    /// Binding checked on the volume. None for a legacy slot.
    pub marker_binding: Option<i64>,
    /// Failed saves of the current release.
    pub save_failures: i32,
    /// Why the last of them failed.
    pub save_error: Option<String>,
    /// Failed post-sync resets (or quarantine fence) of the current release.
    pub reset_failures: i32,
    /// Since when its holder is between turns, if it is.
    pub parked_at: Option<DateTime<Utc>>,
    /// Calls its holder made so far; fences [`park`] against a later one.
    pub calls: i64,
    /// The last change.
    pub updated_at: DateTime<Utc>,
}

impl Slot {
    /// Whether this releasing slot hit [`RESET_FAILURE_LIMIT`] and is durably
    /// quarantined until pod retirement.
    pub fn is_quarantined(&self) -> bool {
        self.state == SlotState::Releasing && self.reset_failures >= RESET_FAILURE_LIMIT
    }
}

/// A work directory that could not be saved as a workspace version, kept as
/// a gzipped tar in the org's bucket.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rescue {
    /// Its id.
    pub id: String,
    /// The member session whose work it is.
    pub session_id: String,
    /// The member's alias.
    pub alias: Option<String>,
    /// The pod it came from.
    pub sandbox_id: String,
    /// The object in the org's bucket.
    pub object_key: String,
    /// Its size.
    pub bytes: i64,
    /// Why the ordinary save failed.
    pub reason: String,
}

macro_rules! slot_columns {
    () => {
        "sandbox_id, slot, swarm_id, org_id, state, session_id, alias, generation, prepared, marker_binding, \
         save_failures, save_error, reset_failures, parked_at, calls, updated_at"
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
        marker_binding: row.try_get("marker_binding")?,
        save_failures: row.try_get("save_failures")?,
        save_error: row.try_get("save_error")?,
        reset_failures: row.try_get("reset_failures")?,
        parked_at: row.try_get("parked_at")?,
        calls: row.try_get("calls")?,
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
    .bind(crate::jsonb::value_opt(sandbox)?.as_deref())
    .bind(crate::jsonb::value_opt(principal)?.as_deref())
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
    /// The session's earlier slot is quarantined until pod retirement.
    Quarantined(Slot),
    /// The pod is draining: near its end, or after repeated reset failures.
    Draining,
    /// Every slot of the pod is held.
    Full {
        /// How many slots the pod has.
        slots: i64,
    },
}

fn held_bind(held: Slot) -> Bind {
    if held.is_quarantined() {
        Bind::Quarantined(held)
    } else if held.state == SlotState::Releasing {
        Bind::Releasing(held)
    } else {
        Bind::Bound(held)
    }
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
    if held_by(&mut attempt, swarm, session).await?.is_some() {
        // At work. A release that chose the parked slot either has it by
        // now, or finds it no longer parked.
        touch(&mut attempt, swarm, session).await?;
    }
    if let Some(held) = held_by(&mut attempt, swarm, session).await? {
        attempt.commit().await?;
        return Ok(held_bind(held));
    }
    // Shared for new admissions, exclusive for recording a failure. Read
    // the marker in a fresh statement after taking the lock. A concurrent
    // bind either commits before the drain or observes it. Existing holders
    // above may continue to use their own containers throughout.
    sqlx::query("SELECT id FROM sandboxes WHERE id = $1 FOR SHARE")
        .bind(sandbox)
        .execute(&mut *attempt)
        .await?;
    let draining: bool = sqlx::query_scalar(concat!(
        "SELECT EXISTS (SELECT 1 FROM swarm_sandbox_slots
                        WHERE sandbox_id = $1 AND reset_failures >= $2)
             OR EXISTS (SELECT 1 FROM sandboxes p WHERE p.id = $1 AND ",
        draining!("now()"),
        ")"
    ))
    .bind(sandbox)
    .bind(RESET_FAILURE_LIMIT)
    .fetch_one(&mut *attempt)
    .await?;
    if draining {
        attempt.commit().await?;
        return Ok(Bind::Draining);
    }
    if !crate::workspace_queue::slot_turn(&mut attempt, swarm, sandbox, session).await? {
        crate::workspace_queue::want(&mut attempt, swarm, session).await?;
        attempt.commit().await?;
        return full(conn, sandbox).await;
    }
    let bound = sqlx::query(concat!(
        "UPDATE swarm_sandbox_slots SET state = 'bound', parked_at = NULL, session_id = $3, alias = $4, \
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
            crate::workspace_queue::served(&mut attempt, swarm, session).await?;
            attempt.commit().await?;
            Ok(Bind::Bound(slot(row)?))
        }
        Ok(None) => {
            crate::workspace_queue::want(&mut attempt, swarm, session).await?;
            attempt.commit().await?;
            full(conn, sandbox).await
        }
        // The same session bound concurrently: answer with its slot.
        Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
            attempt.rollback().await?;
            match held_by(conn, swarm, session).await? {
                Some(held) => Ok(held_bind(held)),
                None => Err(sqlx::Error::Database(e).into()),
            }
        }
        Err(e) => {
            attempt.rollback().await?;
            Err(e.into())
        }
    }
}

async fn full(conn: &mut PgConnection, sandbox: &str) -> Result<Bind> {
    let slots =
        sqlx::query_scalar("SELECT count(*) FROM swarm_sandbox_slots WHERE sandbox_id = $1")
            .bind(sandbox)
            .fetch_one(conn)
            .await?;
    Ok(Bind::Full { slots })
}

/// Ends parking on a bound slot held by `session` whose pod matches `pod_uid`.
/// Called when a turn with `requireSandbox` for that pod is queued.
pub async fn unpark_for_pod(conn: &mut PgConnection, session: &str, pod_uid: &str) -> Result<bool> {
    Ok(sqlx::query(
        "UPDATE swarm_sandbox_slots h SET parked_at = NULL, updated_at = now() \
         FROM sandboxes p \
         WHERE p.id = h.sandbox_id AND h.session_id = $1 AND h.state = 'bound' \
           AND h.parked_at IS NOT NULL AND p.pod_uid = $2",
    )
    .bind(session)
    .bind(pod_uid)
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// Counts a call of the holder and ends its parking.
async fn touch(conn: &mut PgConnection, swarm: &str, session: &str) -> Result<()> {
    sqlx::query(
        "UPDATE swarm_sandbox_slots SET parked_at = NULL, calls = calls + 1, updated_at = now() \
         WHERE swarm_id = $1 AND session_id = $2 AND state = 'bound'",
    )
    .bind(swarm)
    .bind(session)
    .execute(conn)
    .await?;
    Ok(())
}

/// Parks a bound slot whose holder ended its turn, if it is still at the
/// generation of `held`, no call came since `held` was read, and no remote
/// command job is live for the session.
pub async fn park(conn: &mut PgConnection, held: &Slot) -> Result<bool> {
    let parked = sqlx::query(concat!(
        "UPDATE swarm_sandbox_slots h SET parked_at = now(), updated_at = now() \
         WHERE h.sandbox_id = $1 AND h.slot = $2 AND h.generation = $3 AND h.state = 'bound' \
           AND h.parked_at IS NULL AND h.calls = $4 \
           AND NOT ",
        live_remote_job!("h"),
        " AND NOT ",
        preparing_active!("h"),
        " AND NOT ",
        held_for_required_turn!("h")
    ))
    .bind(&held.sandbox_id)
    .bind(held.slot)
    .bind(held.generation)
    .bind(held.calls)
    .execute(&mut *conn)
    .await?
    .rows_affected()
        == 1;
    if parked {
        crate::log_wake::notify_work(conn, crate::workspace_queue::WAKE_TOPIC).await?;
    }
    Ok(parked)
}

/// Parks the slots of members whose session is cold: no runner is left that
/// could still end their turn, and no remote command job is still running.
pub async fn park_cold(conn: &mut PgConnection) -> Result<u64> {
    Ok(sqlx::query(concat!(
        "UPDATE swarm_sandbox_slots h SET parked_at = now(), updated_at = now() \
         FROM sessions s WHERE s.id = h.session_id AND s.state = 'cold' AND s.pod_handle IS NULL \
           AND h.state = 'bound' AND h.parked_at IS NULL \
           AND NOT ",
        live_remote_job!("h"),
        " AND NOT ",
        preparing_active!("h"),
        " AND NOT ",
        held_for_required_turn!("h")
    ))
    .execute(conn)
    .await?
    .rows_affected())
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

/// Acquires an exclusive, bounded preparation lease on a bound slot at
/// `generation` owned by `token`, and clears `parked_at` so the sweeper cannot
/// park or release it while `prepareSandbox` runs. Returns `false` when the
/// generation moved or another live preparation holds the slot.
pub async fn hold_preparing(
    conn: &mut PgConnection,
    held: &Slot,
    token: &str,
    lease: std::time::Duration,
) -> Result<bool> {
    Ok(sqlx::query(
        "UPDATE swarm_sandbox_slots \
         SET preparing_token = $4, \
             preparing_until = now() + interval '1 second' * $5, \
             parked_at = NULL, updated_at = now() \
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'bound' \
           AND (preparing_until IS NULL OR preparing_until <= now() \
                OR preparing_token IS NULL OR preparing_token = $4)",
    )
    .bind(&held.sandbox_id)
    .bind(held.slot)
    .bind(held.generation)
    .bind(token)
    .bind(lease.as_secs_f64())
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// Extends an active preparation lease owned by `token` without resurrecting a
/// cleared hold or extending another preparation's lease.
pub async fn renew_preparing(
    conn: &mut PgConnection,
    held: &Slot,
    token: &str,
    lease: std::time::Duration,
) -> Result<bool> {
    Ok(sqlx::query(
        "UPDATE swarm_sandbox_slots \
         SET preparing_until = now() + interval '1 second' * $5, updated_at = now() \
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'bound' \
           AND preparing_token = $4 AND preparing_until IS NOT NULL",
    )
    .bind(&held.sandbox_id)
    .bind(held.slot)
    .bind(held.generation)
    .bind(token)
    .bind(lease.as_secs_f64())
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// Clears a preparation lease owned by `token` when `prepareSandbox` finishes
/// or fails, waking any other preparation waiting for the same member's slot.
pub async fn clear_preparing(conn: &mut PgConnection, held: &Slot, token: &str) -> Result<bool> {
    let cleared = sqlx::query(
        "UPDATE swarm_sandbox_slots \
         SET preparing_token = NULL, preparing_until = NULL, updated_at = now() \
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'bound' \
           AND preparing_token = $4",
    )
    .bind(&held.sandbox_id)
    .bind(held.slot)
    .bind(held.generation)
    .bind(token)
    .execute(&mut *conn)
    .await?
    .rows_affected()
        == 1;
    if cleared {
        crate::log_wake::notify_work(conn, crate::workspace_queue::WAKE_TOPIC).await?;
    }
    Ok(cleared)
}

/// Starts releasing a bound slot, if it is still at the generation of `held`,
/// parked or not as it was there (a holder back at work keeps it), and no
/// remote command job or preparation hold is active for the session.
pub async fn begin_release(conn: &mut PgConnection, held: &Slot) -> Result<Option<Slot>> {
    sqlx::query(concat!(
        "UPDATE swarm_sandbox_slots h SET state = 'releasing', generation = generation + 1, \
         save_failures = 0, save_error = NULL, updated_at = now() \
         WHERE h.sandbox_id = $1 AND h.slot = $2 AND h.generation = $3 AND h.state = 'bound' \
           AND h.parked_at IS NOT DISTINCT FROM $4 \
           AND NOT ",
        live_remote_job!("h"),
        " AND NOT ",
        preparing_active!("h"),
        " RETURNING ",
        slot_columns!()
    ))
    .bind(&held.sandbox_id)
    .bind(held.slot)
    .bind(held.generation)
    .bind(held.parked_at)
    .fetch_optional(conn)
    .await?
    .map(slot)
    .transpose()
}

/// Records one failed save of a releasing slot and returns the slot as it
/// stands, or `None` when the release is no longer the caller's. Consumes the
/// generation, like [`fail_reset`].
pub async fn fail_save(conn: &mut PgConnection, held: &Slot, error: &str) -> Result<Option<Slot>> {
    sqlx::query(concat!(
        "UPDATE swarm_sandbox_slots SET save_failures = save_failures + 1, save_error = $4, \
                generation = generation + 1, updated_at = now() \
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'releasing' \
         RETURNING ",
        slot_columns!()
    ))
    .bind(&held.sandbox_id)
    .bind(held.slot)
    .bind(held.generation)
    .bind(crate::jsonb::text(error).as_ref())
    .fetch_optional(conn)
    .await?
    .map(slot)
    .transpose()
}

/// Records an archive of a work directory that could not be saved.
pub async fn record_rescue(
    conn: &mut PgConnection,
    org: &str,
    swarm: &str,
    rescue: &Rescue,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO workspace_rescues \
             (id, org_id, swarm_id, session_id, alias, sandbox_id, object_key, bytes, reason) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
    )
    .bind(&rescue.id)
    .bind(org)
    .bind(swarm)
    .bind(&rescue.session_id)
    .bind(&rescue.alias)
    .bind(&rescue.sandbox_id)
    .bind(&rescue.object_key)
    .bind(rescue.bytes)
    .bind(crate::jsonb::text(&rescue.reason).as_ref())
    .execute(conn)
    .await?;
    Ok(())
}

/// The archives kept for a swarm's members, newest first.
pub async fn rescues(conn: &mut PgConnection, org: &str, swarm: &str) -> Result<Vec<Rescue>> {
    sqlx::query(
        "SELECT id, session_id, alias, sandbox_id, object_key, bytes, reason \
         FROM workspace_rescues WHERE org_id = $1 AND swarm_id = $2 \
         ORDER BY created_at DESC LIMIT 100",
    )
    .bind(org)
    .bind(swarm)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(|row| {
        Ok(Rescue {
            id: row.try_get("id")?,
            session_id: row.try_get("session_id")?,
            alias: row.try_get("alias")?,
            sandbox_id: row.try_get("sandbox_id")?,
            object_key: row.try_get("object_key")?,
            bytes: row.try_get("bytes")?,
            reason: row.try_get("reason")?,
        })
    })
    .collect()
}

/// Whether a slot of `sandbox` may hold work that is saved nowhere else.
pub async fn unsaved(conn: &mut PgConnection, sandbox: &str) -> Result<bool> {
    Ok(sqlx::query_scalar(concat!(
        "SELECT EXISTS (SELECT 1 FROM swarm_sandbox_slots h WHERE h.sandbox_id = $1 AND ",
        unsaved!(),
        ")"
    ))
    .bind(sandbox)
    .fetch_one(conn)
    .await?)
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

/// Quarantines a releasing slot after an unrecoverable save/rescue failure
/// (such as host/runtime FD exhaustion / `EMFILE`) using the durable
/// `reset_failures >= RESET_FAILURE_LIMIT` fence enforced by migration 0137.
///
/// The sweeper stops retrying the slot, new sessions stop binding to the
/// poisoned pod, and the pod retires once every other slot has finished
/// saving and releasing.
pub async fn quarantine_slot(
    conn: &mut PgConnection,
    held: &Slot,
    reason: &str,
) -> Result<Option<Slot>> {
    let mut tx = sqlx::Connection::begin(conn).await?;
    sqlx::query("SELECT id FROM sandboxes WHERE id = $1 FOR NO KEY UPDATE")
        .bind(&held.sandbox_id)
        .execute(&mut *tx)
        .await?;
    let quarantined = sqlx::query(concat!(
        "UPDATE swarm_sandbox_slots
         SET reset_failures = $4,
             save_error = $5,
             generation = generation + 1,
             updated_at = now()
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3
           AND state = 'releasing' AND reset_failures < $4
         RETURNING ",
        slot_columns!()
    ))
    .bind(&held.sandbox_id)
    .bind(held.slot)
    .bind(held.generation)
    .bind(RESET_FAILURE_LIMIT)
    .bind(crate::jsonb::text(reason).as_ref())
    .fetch_optional(&mut *tx)
    .await?
    .map(slot)
    .transpose()?;
    if quarantined.is_some() {
        crate::log_wake::notify_work(&mut tx, crate::workspace_queue::WAKE_TOPIC).await?;
    }
    tx.commit().await?;
    Ok(quarantined)
}

/// Frees a releasing slot after its reset, if it is still at `generation`.
pub async fn finish_release(
    conn: &mut PgConnection,
    sandbox: &str,
    slot_no: i32,
    generation: i64,
) -> Result<bool> {
    let freed = sqlx::query(
        "UPDATE swarm_sandbox_slots SET state = 'free', session_id = NULL, alias = NULL, parked_at = NULL, reset_failures = 0, \
         save_failures = 0, save_error = NULL, updated_at = now() \
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'releasing' AND reset_failures < $4",
    )
    .bind(sandbox)
    .bind(slot_no)
    .bind(generation)
    .bind(RESET_FAILURE_LIMIT)
    .execute(&mut *conn)
    .await?
    .rows_affected()
        == 1;
    if freed {
        crate::log_wake::notify_work(conn, crate::workspace_queue::WAKE_TOPIC).await?;
    }
    Ok(freed)
}

/// Slots to release: bound to a session that is closed, gone, or no longer
/// the swarm's member; bound in a running pod that is about to go (its swarm
/// is no longer open, dropped its sandbox or names another class, or the pod
/// nears its end), so that the work is saved first; parked past the pod's
/// idle time, or parked while somebody waits for its room; or releasing since
/// before `stuck_before` (a release that failed or died midway). Across orgs;
/// for the sweeper.
pub async fn to_release(
    conn: &mut PgConnection,
    stuck_before: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<Slot>> {
    sqlx::query(concat!(
        "SELECT h.sandbox_id, h.slot, h.swarm_id, h.org_id, h.state, h.session_id, h.alias, \
                h.generation, h.prepared, h.marker_binding, h.save_failures, h.save_error, h.reset_failures, h.parked_at, h.calls, h.updated_at \
         FROM swarm_sandbox_slots h LEFT JOIN sessions s ON s.id = h.session_id \
         JOIN swarms w ON w.id = h.swarm_id JOIN sandboxes p ON p.id = h.sandbox_id \
         WHERE ((h.state = 'bound' AND NOT ",
        live_remote_job!("h"),
        " AND NOT ",
        preparing_active!("h"),
        " AND (s.id IS NULL OR s.state = 'closed' \
                                       OR s.swarm_id IS DISTINCT FROM h.swarm_id)) \
            OR (h.state = 'bound' AND p.state = 'ready' AND NOT ",
        live_remote_job!("h"),
        " AND NOT ",
        preparing_active!("h"),
        " AND (w.state <> 'open' OR w.sandbox IS NULL \
                     OR p.class <> w.sandbox->>'class' OR ",
        draining!("now()"),
        ")) \
            OR (h.state = 'bound' AND p.state = 'ready' AND h.parked_at IS NOT NULL \
                AND NOT ",
        live_remote_job!("h"),
        " AND NOT ",
        preparing_active!("h"),
        " AND NOT ",
        held_for_required_turn!("h"),
        " AND ( \
                h.parked_at < now() - make_interval(secs => coalesce(w.sandbox_idle_s, 900)) \
                OR (EXISTS (SELECT 1 FROM swarm_sandbox_waits o WHERE o.swarm_id = h.swarm_id \
                            AND o.session_id <> h.session_id \
                            AND o.seen_at > now() - interval '30 seconds') \
                    AND NOT EXISTS (SELECT 1 FROM swarm_sandbox_slots f \
                                    WHERE f.sandbox_id = h.sandbox_id AND f.state = 'free')) \
                OR h.sandbox_id IN ",
        spare_pods!(),
        ")) \
            OR (h.state = 'releasing' AND h.updated_at < $1 AND h.reset_failures < $3)) \
         ORDER BY h.updated_at LIMIT $2"
    ))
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

/// Records that a releasing slot's container holds nothing left to keep: its
/// work is saved, archived or already reported lost. Call it before the reset,
/// which deletes the slot marker: a retry then neither saves what is left nor
/// reads the missing marker as a loss. Renews the fence like [`retry_release`].
pub async fn discard_workspace(conn: &mut PgConnection, held: &Slot) -> Result<Option<Slot>> {
    sqlx::query(concat!(
        "UPDATE swarm_sandbox_slots SET prepared = false, generation = generation + 1, updated_at = now() \
         WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'releasing' AND reset_failures < $4 \
         RETURNING ",
        slot_columns!()
    ))
    .bind(&held.sandbox_id)
    .bind(held.slot)
    .bind(held.generation)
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
/// the pod nears its end, no slot has been held for the pod's idle time, a
/// start waits for its room, or it never ran and nobody waits for it any more.
/// A running pod with an unsaved slot is never among them: [`to_release`]
/// saves it first. `(swarm, org, sandbox)`, across orgs.
pub async fn to_retire(
    conn: &mut PgConnection,
    now: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<(String, String, String)>> {
    // bool_and is NULL when every slot is free, so idle TTL still applies.
    Ok(sqlx::query_as(concat!(
        "SELECT w.id, w.org_id, w.sandbox_pod FROM swarms w \
         WHERE w.sandbox_pod IS NOT NULL \
           AND NOT EXISTS (SELECT 1 FROM swarm_sandbox_slots h \
                           JOIN sandboxes p ON p.id = h.sandbox_id \
                           WHERE h.sandbox_id = w.sandbox_pod AND p.state = 'ready' AND ",
        unsaved!(),
        ") AND ( \
             w.state <> 'open' OR w.sandbox IS NULL \
             OR EXISTS (SELECT 1 FROM sandboxes p WHERE p.id = w.sandbox_pod \
                        AND p.state = 'ready' AND ",
        draining!("$1"),
        ") \
             OR EXISTS (SELECT 1 FROM sandboxes s WHERE s.id = w.sandbox_pod \
                        AND (s.state = 'deleted' OR s.class <> w.sandbox->>'class' \
                             OR (s.state = 'failed' AND s.updated_at < $1 - interval '30 seconds'))) \
             OR (SELECT bool_and(h.reset_failures >= $3) FROM swarm_sandbox_slots h
                 WHERE h.sandbox_id = w.sandbox_pod AND h.state <> 'free')
             OR EXISTS (SELECT 1 FROM sandboxes p WHERE p.id = w.sandbox_pod \
                        AND p.state = 'creating' \
                        AND p.created_at < $1 - interval '10 minutes' \
                        AND NOT EXISTS (SELECT 1 FROM swarm_sandbox_slots h \
                                        WHERE h.sandbox_id = p.id AND h.state <> 'free') \
                        AND NOT EXISTS (SELECT 1 FROM swarm_sandbox_waits o \
                                        WHERE o.swarm_id = w.id \
                                          AND o.seen_at > $1 - interval '10 minutes')) \
             OR ( \
               NOT EXISTS (SELECT 1 FROM swarm_sandbox_slots h \
                           WHERE h.sandbox_id = w.sandbox_pod AND h.state <> 'free') \
               AND NOT EXISTS (SELECT 1 FROM sandboxes p \
                               WHERE p.id = w.sandbox_pod AND p.state = 'creating') \
               AND (greatest((SELECT max(h.updated_at) FROM swarm_sandbox_slots h \
                              WHERE h.sandbox_id = w.sandbox_pod), \
                             (SELECT p.updated_at FROM sandboxes p WHERE p.id = w.sandbox_pod)) \
                    < $1 - make_interval(secs => coalesce(w.sandbox_idle_s, 900)) \
                    OR w.sandbox_pod IN ",
        spare_pods!(),
        "))) \
         ORDER BY w.id LIMIT $2"
    ))
    .bind(now)
    .bind(limit)
    .bind(RESET_FAILURE_LIMIT)
    .fetch_all(conn)
    .await?)
}

/// Invalidate this incarnation and replace any older report. The caller
/// revokes the live mount epochs and settles jobs in the same transaction.
pub async fn lose_workspace(conn: &mut PgConnection, held: &Slot) -> Result<Option<Slot>> {
    let lost=sqlx::query(concat!("UPDATE swarm_sandbox_slots SET prepared=false, generation=generation+1, updated_at=now()
       WHERE sandbox_id=$1 AND slot=$2 AND generation=$3 AND session_id=$4 AND marker_binding=$5 AND prepared RETURNING ",slot_columns!()))
       .bind(&held.sandbox_id).bind(held.slot).bind(held.generation).bind(&held.session_id).bind(held.marker_binding)
       .fetch_optional(&mut *conn).await?.map(slot).transpose()?;
    if lost.is_some() {
        sqlx::query(
            "INSERT INTO swarm_workspace_losses(swarm_id,session_id,org_id) VALUES ($1,$2,$3)
            ON CONFLICT(swarm_id,session_id) DO UPDATE SET version=DEFAULT, restored=NULL",
        )
        .bind(&held.swarm_id)
        .bind(&held.session_id)
        .bind(&held.org_id)
        .execute(conn)
        .await?;
    }
    Ok(lost)
}

/// Publish readiness, the checked identity and the actual restore outcome together.
pub async fn prepared_workspace(
    conn: &mut PgConnection,
    held: &Slot,
    restored: bool,
) -> Result<bool> {
    let updated=sqlx::query("UPDATE swarm_sandbox_slots SET prepared=true,marker_binding=$5,updated_at=now()
        WHERE sandbox_id=$1 AND slot=$2 AND generation=$3 AND session_id=$4 AND state='bound' AND NOT prepared")
        .bind(&held.sandbox_id).bind(held.slot).bind(held.generation).bind(&held.session_id).bind(held.marker_binding)
        .execute(&mut *conn).await?.rows_affected()==1;
    if updated {
        sqlx::query(
            "UPDATE swarm_workspace_losses SET restored=$3 WHERE swarm_id=$1 AND session_id=$2",
        )
        .bind(&held.swarm_id)
        .bind(&held.session_id)
        .bind(restored)
        .execute(conn)
        .await?;
    }
    Ok(updated)
}

/// Pending report and whether the preparation restored a saved version.
pub async fn workspace_loss(
    conn: &mut PgConnection,
    swarm: &str,
    session: &str,
) -> Result<Option<(String, Option<bool>)>> {
    Ok(sqlx::query_as("SELECT version::text,restored FROM swarm_workspace_losses WHERE swarm_id=$1 AND session_id=$2")
       .bind(swarm).bind(session).fetch_optional(conn).await?)
}

/// Consume only this report, while the same prepared binding still serves it.
pub async fn deliver_loss(conn: &mut PgConnection, held: &Slot, version: &str) -> Result<bool> {
    Ok(sqlx::query("DELETE FROM swarm_workspace_losses WHERE swarm_id=$1 AND session_id=$2 AND version=$3::text::uuid
      AND EXISTS (SELECT FROM swarm_sandbox_slots WHERE swarm_id=$1 AND session_id=$2 AND sandbox_id=$4 AND slot=$5 AND generation=$6 AND prepared AND state='bound')")
       .bind(&held.swarm_id).bind(&held.session_id).bind(version).bind(&held.sandbox_id).bind(held.slot).bind(held.generation).execute(conn).await?.rows_affected()==1)
}
