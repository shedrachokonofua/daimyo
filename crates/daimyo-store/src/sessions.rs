//! Queries over the `sessions` table (§11a, X1–X3).
//!
//! A session row is the durable half of a conversation: who owns it, which
//! operation every turn invokes, whether it is `hot` (a pod exists),
//! `cold` (only the saved workspace, checkpoint and transcript do) or
//! `closed`, and where to find its workspace and checkpoint. Turn tasks live
//! on the `tasks` table with `session_id` set; the queue is their
//! `created_at` order, not a column here.
//!
//! The engine's session supervisor holds a lease on each hot row it drives
//! (X3, same mechanics as tasks, §8.5): [`claim_hot`] claims unleased or
//! expired hot rows, [`renew_lease`] keeps the claim warm, and
//! [`release_lease`] drops it on graceful shutdown. [`expired_idle`] lists
//! the hot rows whose idle window passed before `now`; they go `cold`.
//! [`next_pending_turn`] is the oldest `pending` task of a session — the turn
//! the supervisor must admit next. Hot-slot admission at the org limit
//! ([`lock_hot_admission`], [`pick_eviction_victim`], [`mark_eviction`])
//! evicts the least-recently-used idle hot session instead of rejecting:
//! the victim's `evict_requested_at` stamp stops it counting toward the
//! limit at once, and its supervisor takes it cold.

use std::borrow::Cow;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::postgres::PgConnection;

use daimyo_types::events::{CloudEvent, session_log_subject};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, SwarmId,
};
use daimyo_types::session::SessionState;

use crate::error::{Result, StoreError};
use crate::jsonb;
use crate::store::{parse_enum, parse_id};
use crate::tasks::TaskRow;

/// The states a session supervisor claims: everything that is `hot`.
pub const HOT: SessionState = SessionState::Hot;

/// Maps a `sessions` row returned by any query below into a [`SessionRow`].
macro_rules! session_row {
    ($row:expr) => {{
        let row = $row;
        Ok::<_, StoreError>(SessionRow {
            id: row.id,
            org_id: row.org_id,
            project: row.project,
            agent: row.agent,
            revision: row.revision,
            turn_operation: row.turn_operation,
            owner: row.owner,
            state: parse_enum("session state", &row.state)?,
            idle_ttl_s: row.idle_ttl_s,
            max_lifetime_s: row.max_lifetime_s,
            expires_at: row.expires_at,
            workspace_ref: row.workspace_ref,
            workspace_bytes: row.workspace_bytes,
            workspace_pvc: row.workspace_pvc,
            workspace_snapshot: row.workspace_snapshot,
            workspace_pvc_detached_at: row.workspace_pvc_detached_at,
            checkpoint: row.checkpoint,
            snapshot_seq: row.snapshot_seq,
            next_turn: row.next_turn,
            pod_handle: row.pod_handle,
            grants_expires_at: row.grants_expires_at,
            last_activity_at: row.last_activity_at,
            evict_requested_at: row.evict_requested_at,
            warmed_at: row.warmed_at,
            warm_trigger: row.warm_trigger,
            lease_owner: row.lease_owner,
            lease_expires_at: row.lease_expires_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
            ended_at: row.ended_at,
            forked_from: row.forked_from,
            forked_at_turn: row.forked_at_turn,
            parent_session: row.parent_session,
            runtime: row.runtime,
            swarm_id: row.swarm_id,
            swarm_alias: row.swarm_alias,
            swarm_reply_to: row.swarm_reply_to,
            swarm_turn_budget_usd: row.swarm_turn_budget_usd,
            session_key: row.session_key,
        })
    }};
}

/// A session row.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionRow {
    /// Session id, a 26-character ULID.
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// Project the agent belongs to.
    pub project: String,
    /// Agent the session converses with.
    pub agent: String,
    /// Revision the session pinned at creation (§11a.1).
    pub revision: String,
    /// The operation every turn invokes (§11a.1).
    pub turn_operation: String,
    /// `sub` of the principal that owns the session.
    pub owner: String,
    /// Current state.
    pub state: SessionState,
    /// Seconds a hot session survives with no turn before going `cold`.
    pub idle_ttl_s: i64,
    /// Seconds a session may live overall; `expires_at` is its deadline.
    pub max_lifetime_s: i64,
    /// When the session must be closed by (created + `max_lifetime`).
    pub expires_at: DateTime<Utc>,
    /// S3 key of the latest saved workspace, once snapshotted.
    pub workspace_ref: Option<String>,
    /// Size in bytes of the latest saved workspace object (§15.4).
    pub workspace_bytes: Option<i64>,
    /// Persistent workspace PVC name inside `<org>-tasks` (`ws-<id>`), when
    /// this Pod session uses block-volume workspaces instead of ephemeral S3 tarballs.
    pub workspace_pvc: Option<String>,
    /// CSI `VolumeSnapshot` name (`ws-<id>-...`) to thin-clone from when creating
    /// a replacement workspace PVC (post-compaction resume, fork, or rewind).
    pub workspace_snapshot: Option<String>,
    /// When the session's workspace PVC was detached on going `cold`; once older
    /// than the configured grace window, the compactor converts the PVC into a
    /// `VolumeSnapshot` and deletes the PVC.
    pub workspace_pvc_detached_at: Option<DateTime<Utc>>,
    /// The agent's last `checkpoint` event state.
    pub checkpoint: Option<Value>,
    /// How many workspace snapshots have been saved.
    pub snapshot_seq: i32,
    /// The next turn number to hand out; turns start at 1.
    pub next_turn: i32,
    /// Backend handle of the hot pod (X2), `None` while `cold`.
    pub pod_handle: Option<Value>,
    /// When the session's minted grants expire (X5).
    pub grants_expires_at: Option<DateTime<Utc>>,
    /// When the last turn arrived or ended; the idle timer's anchor.
    pub last_activity_at: DateTime<Utc>,
    /// When hot-slot admission chose this idle hot session as the LRU
    /// eviction victim (§11a.2); `None` while no eviction is pending. A
    /// stamped session no longer counts toward the org's hot limit, and
    /// its supervisor takes it cold through the ordinary go-cold path.
    pub evict_requested_at: Option<DateTime<Utc>>,
    /// When the cold→hot transition that woke the session happened (§15.4);
    /// `None` while no cold resume is pending. The supervisor that launches
    /// the resumed pod clears it once the pod is up.
    pub warmed_at: Option<DateTime<Utc>>,
    /// What woke the cold session: `message` (a queued turn) or `warm`
    /// (`:warm`); `None` while no cold resume is pending (§15.4).
    pub warm_trigger: Option<String>,
    /// Replica currently supervising the session.
    pub lease_owner: Option<String>,
    /// When the current lease expires.
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// When the row was created.
    pub created_at: DateTime<Utc>,
    /// When the row was last written.
    pub updated_at: DateTime<Utc>,
    /// When the session reached `closed`.
    pub ended_at: Option<DateTime<Utc>>,
    /// The session this one was forked from (§8.7); `None` for an original.
    pub forked_from: Option<String>,
    /// The parent turn the fork's copied context ends at (§8.7).
    pub forked_at_turn: Option<i32>,
    /// The session whose workload spawned this session (SPEC-0005 Stage 0).
    pub parent_session: Option<String>,
    /// Internal runtime placement class (`"pod"` or `"molecule"`, SPEC-0005 Stage 1A).
    pub runtime: String,
    /// Owning swarm id when this session is a swarm member (SPEC-0005).
    pub swarm_id: Option<String>,
    /// Member alias within `swarm_id` (unique among non-closed members).
    pub swarm_alias: Option<String>,
    /// Auto-post target alias for external swarm members (defaults to `"owner"`).
    pub swarm_reply_to: Option<String>,
    /// Optional per-turn spend cap override (USD) for this swarm member.
    pub swarm_turn_budget_usd: Option<f64>,
    /// Optional stable lookup key scoped to `(org, project, agent, owner)` (SPEC-0005 Stage 2).
    pub session_key: Option<String>,
}

impl SessionRow {
    /// The session id as a typed [`SessionId`].
    pub fn session_id(&self) -> Result<SessionId> {
        parse_id("session", self.id.clone())
    }

    /// The owning org as a typed [`OrgName`].
    pub fn org(&self) -> Result<OrgName> {
        parse_id("org", self.org_id.clone())
    }
}

/// The values of a session that are written on insert.
#[derive(Clone, Debug, PartialEq)]
pub struct NewSession {
    /// Session id.
    pub id: SessionId,
    /// Owning org.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent the session converses with.
    pub agent: AgentName,
    /// Revision the session pins.
    pub revision: RevisionId,
    /// The operation every turn invokes.
    pub turn_operation: OperationName,
    /// `sub` of the principal that owns the session.
    pub owner: String,
    /// Initial state (`hot` on creation with a turn, §11a.2).
    pub state: SessionState,
    /// Seconds a hot session survives with no turn before going `cold`.
    pub idle_ttl_s: i64,
    /// Seconds a session may live overall.
    pub max_lifetime_s: i64,
    /// When the session must be closed by.
    pub expires_at: DateTime<Utc>,
}

/// Filters for [`list`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SessionFilter<'a> {
    /// Restrict to one org.
    pub org: Option<&'a OrgName>,
    /// Restrict to one agent.
    pub agent: Option<&'a AgentName>,
    /// Restrict to one state.
    pub state: Option<SessionState>,
    /// Restrict to sessions forked from this one (§11a.7).
    pub forked_from: Option<&'a SessionId>,
    /// Restrict to member sessions of one swarm (SPEC-0005).
    pub swarm: Option<&'a SwarmId>,
    /// Restrict to sessions with this lookup key (SPEC-0005 Stage 2).
    pub key: Option<&'a str>,
    /// Restrict to non-closed (`hot` or `cold`) sessions (SPEC-0005 Stage 2).
    pub open_only: bool,
    /// Restrict to sessions whose id appears in this set.
    pub ids: Option<&'a [String]>,
    /// Keyset cursor: sessions with a smaller id.
    pub cursor: Option<&'a str>,
    /// Maximum number of rows.
    pub limit: i64,
}

/// Inserts a session row.
pub async fn insert(conn: &mut PgConnection, session: &NewSession) -> Result<()> {
    sqlx::query!(
        "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, \
         state, idle_ttl_s, max_lifetime_s, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        session.id.as_str(),
        session.org.as_str(),
        session.project.as_str(),
        session.agent.as_str(),
        session.revision.as_str(),
        session.turn_operation.as_str(),
        session.owner,
        session.state.to_string(),
        session.idle_ttl_s,
        session.max_lifetime_s,
        session.expires_at
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one session row.
pub async fn get(conn: &mut PgConnection, id: &SessionId) -> Result<Option<SessionRow>> {
    let row = sqlx::query!(
        "SELECT id, org_id, project, agent, revision, turn_operation, owner, state, \
                idle_ttl_s, max_lifetime_s, expires_at, workspace_ref, workspace_bytes, \
                workspace_pvc, workspace_snapshot, workspace_pvc_detached_at, checkpoint, \
                snapshot_seq, next_turn, pod_handle, grants_expires_at, last_activity_at, \
                evict_requested_at, warmed_at, warm_trigger, \
                lease_owner, lease_expires_at, created_at, updated_at, ended_at, \
                forked_from, forked_at_turn, parent_session, runtime, \
                swarm_id, swarm_alias, swarm_reply_to, swarm_turn_budget_usd, session_key \
         FROM sessions WHERE id = $1",
        id.as_str()
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| session_row!(row)).transpose()
}

/// Lists sessions newest first, filtered and paginated by keyset on the session id.
pub async fn list(conn: &mut PgConnection, filter: &SessionFilter<'_>) -> Result<Vec<SessionRow>> {
    if let Some(ids) = filter.ids {
        use sqlx::Row;

        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT id, org_id, project, agent, revision, turn_operation, owner, state, \
                    idle_ttl_s, max_lifetime_s, expires_at, workspace_ref, workspace_bytes, \
                workspace_pvc, workspace_snapshot, workspace_pvc_detached_at, checkpoint, \
                    snapshot_seq, next_turn, pod_handle, grants_expires_at, last_activity_at, \
                    evict_requested_at, warmed_at, warm_trigger, \
                    lease_owner, lease_expires_at, created_at, updated_at, ended_at, \
                    forked_from, forked_at_turn, parent_session, runtime, \
                    swarm_id, swarm_alias, swarm_reply_to, swarm_turn_budget_usd, session_key \
             FROM sessions \
             WHERE ($1::text IS NULL OR org_id = $1) \
               AND ($2::text IS NULL OR agent = $2) \
               AND ($3::text IS NULL OR state = $3) \
               AND ($4::text IS NULL OR forked_from = $4) \
               AND ($5::text IS NULL OR id < $5) \
               AND ($8::text IS NULL OR swarm_id = $8) \
               AND ($9::text IS NULL OR session_key = $9) \
               AND (NOT $10 OR state <> 'closed') \
               AND id = ANY($7::text[]) \
             ORDER BY CASE WHEN $4::text IS NULL THEN 0 ELSE 1 END, \
                      CASE WHEN $4::text IS NULL THEN id END DESC, \
                      created_at ASC, id ASC \
             LIMIT $6",
        )
        .bind(filter.org.map(OrgName::as_str))
        .bind(filter.agent.map(AgentName::as_str))
        .bind(filter.state.map(|state| state.to_string()))
        .bind(filter.forked_from.map(SessionId::as_str))
        .bind(filter.cursor)
        .bind(filter.limit)
        .bind(ids)
        .bind(filter.swarm.map(SwarmId::as_str))
        .bind(filter.key)
        .bind(filter.open_only)
        .fetch_all(conn)
        .await?;
        return rows
            .into_iter()
            .map(|row| {
                let state: String = row.try_get("state")?;
                Ok(SessionRow {
                    id: row.try_get("id")?,
                    org_id: row.try_get("org_id")?,
                    project: row.try_get("project")?,
                    agent: row.try_get("agent")?,
                    revision: row.try_get("revision")?,
                    turn_operation: row.try_get("turn_operation")?,
                    owner: row.try_get("owner")?,
                    state: parse_enum("session state", &state)?,
                    idle_ttl_s: row.try_get("idle_ttl_s")?,
                    max_lifetime_s: row.try_get("max_lifetime_s")?,
                    expires_at: row.try_get("expires_at")?,
                    workspace_ref: row.try_get("workspace_ref")?,
                    workspace_bytes: row.try_get("workspace_bytes")?,
                    workspace_pvc: row.try_get("workspace_pvc")?,
                    workspace_snapshot: row.try_get("workspace_snapshot")?,
                    workspace_pvc_detached_at: row.try_get("workspace_pvc_detached_at")?,
                    checkpoint: row.try_get("checkpoint")?,
                    snapshot_seq: row.try_get("snapshot_seq")?,
                    next_turn: row.try_get("next_turn")?,
                    pod_handle: row.try_get("pod_handle")?,
                    grants_expires_at: row.try_get("grants_expires_at")?,
                    last_activity_at: row.try_get("last_activity_at")?,
                    evict_requested_at: row.try_get("evict_requested_at")?,
                    warmed_at: row.try_get("warmed_at")?,
                    warm_trigger: row.try_get("warm_trigger")?,
                    lease_owner: row.try_get("lease_owner")?,
                    lease_expires_at: row.try_get("lease_expires_at")?,
                    created_at: row.try_get("created_at")?,
                    updated_at: row.try_get("updated_at")?,
                    ended_at: row.try_get("ended_at")?,
                    forked_from: row.try_get("forked_from")?,
                    forked_at_turn: row.try_get("forked_at_turn")?,
                    parent_session: row.try_get("parent_session")?,
                    runtime: row.try_get("runtime")?,
                    swarm_id: row.try_get("swarm_id")?,
                    swarm_alias: row.try_get("swarm_alias")?,
                    swarm_reply_to: row.try_get("swarm_reply_to")?,
                    swarm_turn_budget_usd: row.try_get("swarm_turn_budget_usd")?,
                    session_key: row.try_get("session_key")?,
                })
            })
            .collect();
    }
    let rows = sqlx::query!(
        "SELECT id, org_id, project, agent, revision, turn_operation, owner, state, \
                idle_ttl_s, max_lifetime_s, expires_at, workspace_ref, workspace_bytes, \
                workspace_pvc, workspace_snapshot, workspace_pvc_detached_at, checkpoint, \
                snapshot_seq, next_turn, pod_handle, grants_expires_at, last_activity_at, \
                evict_requested_at, warmed_at, warm_trigger, \
                lease_owner, lease_expires_at, created_at, updated_at, ended_at, \
                forked_from, forked_at_turn, parent_session, runtime, \
                swarm_id, swarm_alias, swarm_reply_to, swarm_turn_budget_usd, session_key \
         FROM sessions \
         WHERE ($1::text IS NULL OR org_id = $1) \
           AND ($2::text IS NULL OR agent = $2) \
           AND ($3::text IS NULL OR state = $3) \
           AND ($4::text IS NULL OR forked_from = $4) \
           AND ($5::text IS NULL OR id < $5) \
           AND ($7::text IS NULL OR swarm_id = $7) \
           AND ($8::text IS NULL OR session_key = $8) \
           AND (NOT $9 OR state <> 'closed') \
         ORDER BY CASE WHEN $4::text IS NULL THEN 0 ELSE 1 END, \
                  CASE WHEN $4::text IS NULL THEN id END DESC, \
                  created_at ASC, id ASC \
         LIMIT $6",
        filter.org.map(OrgName::as_str),
        filter.agent.map(AgentName::as_str),
        filter.state.map(|state| state.to_string()),
        filter.forked_from.map(SessionId::as_str),
        filter.cursor,
        filter.limit,
        filter.swarm.map(SwarmId::as_str),
        filter.key,
        filter.open_only
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| session_row!(row)).collect()
}

/// Moves a session from `from` to `to`, stamping `ended_at` on `closed`.
///
/// Returns `false` when the session is not in `from`, so a racing replica
/// cannot double-apply a transition.
pub async fn transition(
    conn: &mut PgConnection,
    id: &SessionId,
    from: SessionState,
    to: SessionState,
) -> Result<bool> {
    let result = sqlx::query!(
        "UPDATE sessions \
         SET state = $2::text, \
             ended_at = CASE WHEN $2::text = 'closed' AND ended_at IS NULL THEN now() ELSE ended_at END, \
             updated_at = now() \
         WHERE id = $1 AND state = $3::text",
        id.as_str(),
        to.to_string(),
        from.to_string()
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Stamps the cold→hot transition that woke session `id` (§11a.2, §15.4):
/// when it happened, and what caused it — a queued message or `:warm`.
///
/// The stamp is the start of the `daimyo_session_cold_resume_seconds`
/// observation: the supervisor that claims the session reads it when it
/// launches the resumed pod, and clears it once that pod is up, so a pod
/// relaunched while the session stays hot is never a cold resume. Callers
/// write it in the transaction that moves the session `hot`, so the stamp
/// carries that transition's `now()`.
pub async fn mark_warm(conn: &mut PgConnection, id: &SessionId, trigger: &str) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET warmed_at = now(), warm_trigger = $2, updated_at = now() \
         WHERE id = $1",
        id.as_str(),
        trigger
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Clears the cold→hot transition stamp once the resumed pod is up (§15.4):
/// the observation it started has ended, and nothing later — a pod relaunched
/// after a loss, an inputs restart, another turn — is a cold resume.
pub async fn clear_warm(conn: &mut PgConnection, id: &SessionId) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET warmed_at = NULL, warm_trigger = NULL \
         WHERE id = $1 AND warmed_at IS NOT NULL",
        id.as_str()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Records (or clears, when `None`) the backend handle of the session's pod (X2).
pub async fn set_pod_handle(
    conn: &mut PgConnection,
    id: &SessionId,
    handle: Option<&Value>,
) -> Result<()> {
    let handle = jsonb::value_opt(handle)?;
    sqlx::query!(
        "UPDATE sessions SET pod_handle = $2, updated_at = now() WHERE id = $1",
        id.as_str(),
        handle.as_deref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Takes the live pod for release, retaining it as a durable retiring handle.
/// Exactly one caller gets the handle. Crash recovery retries retiring pods;
/// a cleared public handle alone is not proof that the pod has finished.
pub async fn take_pod_handle(conn: &mut PgConnection, id: &SessionId) -> Result<Option<Value>> {
    let taken = sqlx::query_scalar!(
        "UPDATE sessions AS s SET pod_handle = NULL, retiring_pod_handle = held.pod_handle, updated_at = now() \
         FROM (SELECT id, pod_handle FROM sessions \
               WHERE id = $1 AND pod_handle IS NOT NULL AND retiring_pod_handle IS NULL FOR UPDATE) AS held \
         WHERE s.id = held.id RETURNING held.pod_handle AS \"pod_handle?\"",
        id.as_str(),
    )
    .fetch_optional(conn)
    .await?;
    Ok(taken.flatten())
}

/// Clears a taken closed pod only after backend finish, without erasing a newer handle.
pub async fn clear_finished_closed_pod(
    conn: &mut PgConnection,
    id: &SessionId,
    handle: &Value,
) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET retiring_pod_handle = NULL, updated_at = now() WHERE id = $1 AND state = 'closed' AND retiring_pod_handle = $2",
        id.as_str(), handle,
    ).execute(conn).await?;
    Ok(())
}

/// Detaches the live pod while retaining its handle for crash-safe cleanup.
/// Called under the same row lock as the cold transition.
pub async fn retire_pod(conn: &mut PgConnection, id: &SessionId) -> Result<()> {
    sqlx::query(
        "UPDATE sessions SET retiring_pod_handle = pod_handle, pod_handle = NULL, updated_at = now() WHERE id = $1",
    )
    .bind(id.as_str())
    .execute(conn)
    .await?;
    Ok(())
}

/// The old pod awaiting cleanup, separate from the public live handle.
pub async fn retiring_pod(conn: &mut PgConnection, id: &SessionId) -> Result<Option<Value>> {
    Ok(sqlx::query_scalar::<_, Option<Value>>(
        "SELECT retiring_pod_handle FROM sessions WHERE id = $1",
    )
    .bind(id.as_str())
    .fetch_one(conn)
    .await?)
}

/// Completes cleanup only while the caller still owns its lease.
pub async fn clear_retiring_pod(
    conn: &mut PgConnection,
    id: &SessionId,
    owner: &str,
) -> Result<bool> {
    let result = sqlx::query(
        "UPDATE sessions SET retiring_pod_handle = NULL, updated_at = now() WHERE id = $1 AND lease_owner = $2",
    )
    .bind(id.as_str())
    .bind(owner)
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Claims expired cleanup intents in any state, including cold sessions
/// which ordinary hot supervision would never pick up.
/// Sessions in `excluded` remain untouched even when their leases expired.
/// Closed-session snapshots are protected until `closed_before`, independently
/// of the hot supervisor's lease (API close may own no lease).
pub async fn claim_retiring(
    conn: &mut PgConnection,
    owner: &str,
    expires_at: DateTime<Utc>,
    limit: i64,
    excluded: &[&str],
    closed_before: DateTime<Utc>,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar!(
        "UPDATE sessions SET lease_owner = $1, lease_expires_at = $2, updated_at = now() \
         WHERE id IN (SELECT id FROM sessions \
             WHERE retiring_pod_handle IS NOT NULL \
               AND (lease_expires_at IS NULL OR lease_expires_at < now()) \
               AND NOT (id = ANY($4::text[])) \
               AND (state <> 'closed' OR updated_at <= $5) \
             ORDER BY id FOR UPDATE SKIP LOCKED LIMIT $3) RETURNING id",
        owner,
        expires_at,
        limit,
        excluded as _,
        closed_before,
    )
    .fetch_all(conn)
    .await?)
}

/// Records the agent's last `checkpoint` event state.
pub async fn set_checkpoint(
    conn: &mut PgConnection,
    id: &SessionId,
    checkpoint: &Value,
) -> Result<()> {
    let checkpoint = jsonb::value(checkpoint)?;
    sqlx::query!(
        "UPDATE sessions SET checkpoint = $2, updated_at = now() WHERE id = $1",
        id.as_str(),
        checkpoint.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Records a saved workspace: its S3 key, size in bytes and the snapshot
/// sequence (§11a.2).
pub async fn set_workspace(
    conn: &mut PgConnection,
    id: &SessionId,
    workspace_ref: &str,
    snapshot_seq: i32,
    bytes: Option<i64>,
) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET workspace_ref = $2, snapshot_seq = $3, workspace_bytes = $4, \
         updated_at = now() WHERE id = $1",
        id.as_str(),
        workspace_ref,
        snapshot_seq,
        bytes
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// The session's last reading of its model spend and the turn whose end took
/// it (§8.4).
#[derive(Clone, Debug, PartialEq)]
pub struct SpendReading {
    /// Cumulative spend across the session's unrevoked model keys, in USD.
    pub usd: Decimal,
    /// The turn that took the reading; `None` before any turn took one.
    pub turn: Option<String>,
}

/// Reads the session's last spend reading. A session with none reads zero
/// with no turn.
pub async fn spend_reading(conn: &mut PgConnection, id: &SessionId) -> Result<SpendReading> {
    let row = sqlx::query_as::<_, (Decimal, Option<String>)>(
        "SELECT spend_read_usd, spend_read_turn FROM sessions WHERE id = $1",
    )
    .bind(id.as_str())
    .fetch_optional(conn)
    .await?;
    Ok(match row {
        Some((usd, turn)) => SpendReading { usd, turn },
        None => SpendReading {
            usd: Decimal::ZERO,
            turn: None,
        },
    })
}

/// Moves the session's spend reading to `reading` when it still holds `from`,
/// and reports whether it did. A caller claims the reading first and moves
/// the ledger only when the claim holds, so two writers never count one spend
/// twice.
pub async fn set_spend_reading(
    conn: &mut PgConnection,
    id: &SessionId,
    from: Decimal,
    reading: &SpendReading,
) -> Result<bool> {
    let done = sqlx::query(
        "UPDATE sessions SET spend_read_usd = $3, spend_read_turn = $4 \
         WHERE id = $1 AND spend_read_usd = $2",
    )
    .bind(id.as_str())
    .bind(from)
    .bind(reading.usd)
    .bind(reading.turn.as_deref())
    .execute(conn)
    .await?;
    Ok(done.rows_affected() > 0)
}

/// Records when the session's minted grants expire (X5).
pub async fn set_grants_expires_at(
    conn: &mut PgConnection,
    id: &SessionId,
    expires_at: Option<DateTime<Utc>>,
) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET grants_expires_at = $2, updated_at = now() WHERE id = $1",
        id.as_str(),
        expires_at
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Moves the session to another revision (`:upgrade`, effective before the next
/// turn after any running turn finishes, §11a.1).
pub async fn set_revision(
    conn: &mut PgConnection,
    id: &SessionId,
    revision: &RevisionId,
) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET revision = $2, updated_at = now() WHERE id = $1",
        id.as_str(),
        revision.as_str()
    )
    .execute(conn)
    .await?;
    Ok(())
}
/// Assigns the session's runtime generation when it has none (§11a.9).
///
/// Returns `true` only when this call wrote `generation`. A later launch uses
/// [`replace_job_generation`] so a restarted runtime cannot keep the previous
/// fence.
pub async fn assign_job_generation(
    conn: &mut PgConnection,
    id: &SessionId,
    generation: &str,
) -> Result<bool> {
    let result = sqlx::query!(
        "UPDATE sessions SET job_generation = $2, updated_at = now() \
         WHERE id = $1 AND job_generation IS NULL",
        id.as_str(),
        generation
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// The session's current runtime generation, or `None` when unset.
pub async fn job_generation(conn: &mut PgConnection, id: &SessionId) -> Result<Option<String>> {
    let generation = sqlx::query_scalar!(
        "SELECT job_generation FROM sessions WHERE id = $1",
        id.as_str()
    )
    .fetch_optional(conn)
    .await?;
    Ok(generation.flatten())
}

/// Replaces the runtime generation and returns the previous one.
///
/// `None` means the session is missing, or `generation` is already current.
/// The caller marks the returned generation lost; this function does not.
pub async fn replace_job_generation(
    conn: &mut PgConnection,
    id: &SessionId,
    generation: &str,
) -> Result<Option<String>> {
    let previous = sqlx::query_scalar!(
        "WITH previous AS ( \
             SELECT job_generation FROM sessions WHERE id = $1 \
         ), replaced AS ( \
             UPDATE sessions SET job_generation = $2, updated_at = now() \
             WHERE id = $1 AND job_generation IS DISTINCT FROM $2 \
             RETURNING id \
         ) \
         SELECT previous.job_generation FROM previous \
         WHERE EXISTS (SELECT 1 FROM replaced)",
        id.as_str(),
        generation
    )
    .fetch_optional(conn)
    .await?;
    Ok(previous.flatten())
}

/// Reserves the session's next turn number, storing `next_turn + 1`.
///
/// The single UPDATE keeps the numbering atomic across replicas; the value it
/// returns is the turn the caller must run (§11a.4).
pub async fn bump_next_turn(conn: &mut PgConnection, id: &SessionId) -> Result<Option<i32>> {
    let turn = sqlx::query_scalar!(
        "UPDATE sessions SET next_turn = next_turn + 1, updated_at = now() \
         WHERE id = $1 RETURNING next_turn - 1 AS \"turn!\"",
        id.as_str()
    )
    .fetch_optional(conn)
    .await?;
    Ok(turn)
}

/// The highest stored turn number still on the active chain, or `None`
/// when the session has no active turn (§11a.7).
///
/// A rewind drops turns without handing their numbers back, so the turn a
/// new one follows is the greatest unsuperseded number, not one less than
/// `next_turn`.
pub async fn active_tail(conn: &mut PgConnection, id: &SessionId) -> Result<Option<i32>> {
    let turn = sqlx::query_scalar!(
        r#"SELECT max(turn) AS "tail" FROM tasks
         WHERE session_id = $1 AND superseded_at IS NULL"#,
        id.as_str()
    )
    .fetch_one(conn)
    .await?;
    Ok(turn)
}

/// Whether the session has a turn running or queued (§11a.7).
///
/// A rewind is refused while one is: the caller interrupts first, the way a
/// message update waits out the running turn.
pub async fn busy(conn: &mut PgConnection, id: &SessionId) -> Result<bool> {
    let busy = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM tasks
               WHERE session_id = $1
                 AND state IN ('pending', 'admitted', 'starting', 'running', 'canceling')
           ) AS "busy!""#,
        id.as_str()
    )
    .fetch_one(conn)
    .await?;
    Ok(busy)
}

/// Locks the session row until the transaction ends and returns its state
/// and eviction stamp, or `None` when there is no such session. A writer
/// that decides on a session's state takes this lock first, so the
/// decision and its write cannot interleave with a turn queued on the
/// same session.
pub async fn lock_state(
    conn: &mut PgConnection,
    id: &SessionId,
) -> Result<Option<(SessionState, bool)>> {
    let row = sqlx::query!(
        "SELECT state, evict_requested_at FROM sessions WHERE id = $1 FOR UPDATE",
        id.as_str()
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| {
        Ok::<_, StoreError>((
            parse_enum("session state", &row.state)?,
            row.evict_requested_at.is_some(),
        ))
    })
    .transpose()
}

/// Stamps `last_activity_at`, restarting the idle timer (§11a.2).
pub async fn touch(conn: &mut PgConnection, id: &SessionId) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET last_activity_at = now(), updated_at = now() WHERE id = $1",
        id.as_str()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Takes the lease on a session for `owner` until `expires_at`.
pub async fn set_lease(
    conn: &mut PgConnection,
    id: &SessionId,
    owner: &str,
    expires_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET lease_owner = $2, lease_expires_at = $3, updated_at = now() WHERE id = $1",
        id.as_str(),
        owner,
        expires_at
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Renews a lease, returning `false` when it no longer belongs to the claim
/// the caller read.
pub async fn renew_lease(
    conn: &mut PgConnection,
    id: &SessionId,
    owner: &str,
    expires_at: DateTime<Utc>,
) -> Result<bool> {
    let result = sqlx::query!(
        "UPDATE sessions SET lease_expires_at = $3, updated_at = now() WHERE id = $1 AND lease_owner = $2",
        id.as_str(),
        owner,
        expires_at
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Drops the lease `owner` holds, so another replica adopts the session at once.
///
/// Used on graceful shutdown: the alternative is waiting out the TTL.
pub async fn release_lease(conn: &mut PgConnection, id: &SessionId, owner: &str) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET lease_owner = NULL, lease_expires_at = NULL, updated_at = now() \
         WHERE id = $1 AND lease_owner = $2",
        id.as_str(),
        owner
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Claims up to `limit` hot sessions nobody holds a live lease on, taking the
/// lease for `owner` until `expires_at` (`FOR UPDATE SKIP LOCKED`, so two
/// replicas never claim the same session) (X3).
/// Sessions in `excluded` remain untouched even when their leases expired.
pub async fn claim_hot(
    conn: &mut PgConnection,
    owner: &str,
    expires_at: DateTime<Utc>,
    limit: i64,
    excluded: &[&str],
) -> Result<Vec<SessionRow>> {
    let rows = sqlx::query!(
        "UPDATE sessions \
         SET lease_owner = $1, lease_expires_at = $2, updated_at = now() \
         WHERE id IN ( \
             SELECT id FROM sessions \
             WHERE state = 'hot' AND retiring_pod_handle IS NULL \
               AND (lease_expires_at IS NULL OR lease_expires_at < now()) \
               AND NOT (id = ANY($4::text[])) \
             ORDER BY id FOR UPDATE SKIP LOCKED LIMIT $3 \
         ) \
         RETURNING id, org_id, project, agent, revision, turn_operation, owner, state, \
                   idle_ttl_s, max_lifetime_s, expires_at, workspace_ref, workspace_bytes, \
                workspace_pvc, workspace_snapshot, workspace_pvc_detached_at, checkpoint, \
                   snapshot_seq, next_turn, pod_handle, grants_expires_at, last_activity_at, \
                   evict_requested_at, warmed_at, warm_trigger, \
                   lease_owner, lease_expires_at, created_at, updated_at, ended_at, \
                   forked_from, forked_at_turn, parent_session, runtime, \
                   swarm_id, swarm_alias, swarm_reply_to, swarm_turn_budget_usd, session_key",
        owner,
        expires_at,
        limit,
        excluded as _
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| session_row!(row)).collect()
}

/// Lists hot sessions whose idle window passed before `now` and that have
/// no live job or runnable completion (§11a.2, §11a.9).
///
/// The session supervisor snapshots those rows and moves them to `cold`.
/// A session whose `idle_ttl_s` is zero never idles out. A running or
/// stopping native job (not an `agent_call`, which runs in its own pod), or a
/// pending or claimed delivery, keeps the session hot
/// without touching `last_activity_at`.
pub async fn expired_idle(conn: &mut PgConnection, now: DateTime<Utc>) -> Result<Vec<SessionRow>> {
    let rows = sqlx::query!(
        "SELECT id, org_id, project, agent, revision, turn_operation, owner, state, \
                idle_ttl_s, max_lifetime_s, expires_at, workspace_ref, workspace_bytes, \
                workspace_pvc, workspace_snapshot, workspace_pvc_detached_at, checkpoint, \
                snapshot_seq, next_turn, pod_handle, grants_expires_at, last_activity_at, \
                evict_requested_at, warmed_at, warm_trigger, \
                lease_owner, lease_expires_at, created_at, updated_at, ended_at, \
                forked_from, forked_at_turn, parent_session, runtime, \
                swarm_id, swarm_alias, swarm_reply_to, swarm_turn_budget_usd, session_key \
         FROM sessions \
         WHERE state = 'hot' AND evict_requested_at IS NULL AND idle_ttl_s > 0 \
           AND last_activity_at + make_interval(secs => idle_ttl_s) < $1 \
           AND NOT EXISTS ( \
               SELECT 1 FROM session_jobs \
               WHERE session_jobs.session_id = sessions.id \
                 AND session_jobs.state IN ('running', 'stopping') \
                 AND session_jobs.kind <> 'agent_call' \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM session_job_deliveries \
               WHERE session_job_deliveries.session_id = sessions.id \
                 AND session_job_deliveries.state IN ('pending', 'claimed') \
           ) \
         ORDER BY last_activity_at",
        now
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| session_row!(row)).collect()
}

/// The class of the two-key advisory locks that serialize hot-slot
/// admission per org (`b"hot\0"`); the two-key space never overlaps the
/// one-key locks, and the class differs from task admission's.
const HOT_ADMISSION_LOCK_CLASS: i32 = 0x686f_7400;

/// Serializes hot-slot admission within `org` until the caller's
/// transaction ends (§11a.5).
///
/// The quota check counts hot sessions, then admits one (inserting a hot
/// row or warming a cold one, possibly evicting a victim first). Without
/// this lock two concurrent admissions both count below the limit and
/// both admit, or both pick the same eviction victim. The lock is
/// released by the commit that makes the new hot row (and any victim's
/// eviction stamp) visible, so the next admission's count includes both.
pub async fn lock_hot_admission(conn: &mut PgConnection, org: &OrgName) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(HOT_ADMISSION_LOCK_CLASS)
        .bind(org.as_str())
        .execute(conn)
        .await?;
    Ok(())
}

/// Serializes hot-slot admission within `(org, runtime)` until the caller's
/// transaction ends (SPEC-0005 Stage 1A).
pub async fn lock_hot_admission_runtime(
    conn: &mut PgConnection,
    org: &OrgName,
    runtime: &str,
) -> Result<()> {
    let key = format!("{}:{runtime}", org.as_str());
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(HOT_ADMISSION_LOCK_CLASS)
        .bind(key)
        .execute(conn)
        .await?;
    Ok(())
}

/// Counts the hot sessions of an org that hold a hot slot (§11a.5 quota
/// check): `hot` and not stamped for eviction. A stamped victim stops
/// counting the moment admission chooses it, before its supervisor has
/// taken it cold, so a second admission at the limit neither over-admits
/// nor picks the same victim again.
pub async fn count_hot_by_org(conn: &mut PgConnection, org: &OrgName) -> Result<i64> {
    let count = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM sessions \
         WHERE org_id = $1 AND state = 'hot' AND evict_requested_at IS NULL",
        org.as_str()
    )
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Counts hot, unstamped sessions of an org in one internal runtime pool
/// (`"pod"` or `"molecule"`, SPEC-0005 Stage 1A).
pub async fn count_hot_by_org_runtime(
    conn: &mut PgConnection,
    org: &OrgName,
    runtime: &str,
) -> Result<i64> {
    // A session without a pod whose turn waits for a place in a lease group
    // uses nothing yet (INV-LEASE-10).
    let count = sqlx::query_scalar(
        "SELECT count(*) FROM sessions s
         WHERE org_id = $1 AND runtime = $2 AND state = 'hot' AND evict_requested_at IS NULL
           AND NOT (pod_handle IS NULL AND EXISTS (
               SELECT FROM tasks t JOIN leases l ON l.holder_task_id = t.id
               WHERE t.session_id = s.id AND t.ended_at IS NULL AND l.begun_at IS NULL))",
    )
    .bind(org.as_str())
    .bind(runtime)
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Chooses the least-recently-used idle hot session of `org` to evict
/// (§11a.2): `hot`, not already stamped for eviction, no turn running
/// (`admitted`, `starting`, `running` or `canceling`) and none queued
/// (`pending`), no live background job and no runnable completion
/// (§11a.9), oldest `last_activity_at` first (`id` breaks ties).
/// `exclude` spares the session being admitted when it is itself hot.
///
/// The row is taken `FOR UPDATE SKIP LOCKED`: a victim whose row is
/// locked — a turn being queued on it under its row lock, or a
/// supervisor mid-transition — is skipped for the next candidate rather
/// than waited on, so admission never stalls behind a session that is
/// in the middle of becoming busy. Callers hold
/// [`lock_hot_admission`], which already serializes admissions of one
/// org; the row lock keeps a `queue_turn` decision on the victim from
/// interleaving with the stamp [`mark_eviction`] writes.
pub async fn pick_eviction_victim(
    conn: &mut PgConnection,
    org: &OrgName,
    exclude: Option<&SessionId>,
) -> Result<Option<SessionRow>> {
    let row = sqlx::query!(
        "SELECT id, org_id, project, agent, revision, turn_operation, owner, state, \
                idle_ttl_s, max_lifetime_s, expires_at, workspace_ref, workspace_bytes, \
                workspace_pvc, workspace_snapshot, workspace_pvc_detached_at, checkpoint, \
                snapshot_seq, next_turn, pod_handle, grants_expires_at, last_activity_at, \
                evict_requested_at, warmed_at, warm_trigger, \
                lease_owner, lease_expires_at, created_at, updated_at, ended_at, \
                forked_from, forked_at_turn, parent_session, runtime, \
                swarm_id, swarm_alias, swarm_reply_to, swarm_turn_budget_usd, session_key \
         FROM sessions \
         WHERE org_id = $1 AND state = 'hot' AND evict_requested_at IS NULL \
           AND ($2::text IS NULL OR id <> $2) \
           AND NOT EXISTS ( \
               SELECT 1 FROM tasks \
               WHERE tasks.session_id = sessions.id \
                 AND tasks.state IN ('pending', 'admitted', 'starting', 'running', 'canceling') \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM session_jobs \
               WHERE session_jobs.session_id = sessions.id \
                 AND session_jobs.state IN ('running', 'stopping') \
                 AND session_jobs.kind <> 'agent_call' \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM session_job_deliveries \
               WHERE session_job_deliveries.session_id = sessions.id \
                 AND session_job_deliveries.state IN ('pending', 'claimed') \
           ) \
         ORDER BY last_activity_at, id \
         FOR UPDATE SKIP LOCKED LIMIT 1",
        org.as_str(),
        exclude.map(SessionId::as_str)
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| session_row!(row)).transpose()
}

/// Like [`pick_eviction_victim`], restricted to one internal runtime pool
/// (`"pod"` or `"molecule"`) so Wasm-backed sessions never evict VM-backed
/// pods and vice versa (SPEC-0005 Stage 1A).
pub async fn pick_eviction_victim_runtime(
    conn: &mut PgConnection,
    org: &OrgName,
    runtime: &str,
    exclude: Option<&SessionId>,
) -> Result<Option<SessionRow>> {
    let row = sqlx::query!(
        "SELECT id, org_id, project, agent, revision, turn_operation, owner, state, \
                idle_ttl_s, max_lifetime_s, expires_at, workspace_ref, workspace_bytes, \
                workspace_pvc, workspace_snapshot, workspace_pvc_detached_at, checkpoint, \
                snapshot_seq, next_turn, pod_handle, grants_expires_at, last_activity_at, \
                evict_requested_at, warmed_at, warm_trigger, \
                lease_owner, lease_expires_at, created_at, updated_at, ended_at, \
                forked_from, forked_at_turn, parent_session, runtime, \
                swarm_id, swarm_alias, swarm_reply_to, swarm_turn_budget_usd, session_key \
         FROM sessions \
         WHERE org_id = $1 AND runtime = $2 AND state = 'hot' AND evict_requested_at IS NULL \
           AND ($3::text IS NULL OR id <> $3) \
           AND NOT EXISTS ( \
               SELECT 1 FROM tasks \
               WHERE tasks.session_id = sessions.id \
                 AND tasks.state IN ('pending', 'admitted', 'starting', 'running', 'canceling') \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM session_jobs \
               WHERE session_jobs.session_id = sessions.id \
                 AND session_jobs.state IN ('running', 'stopping') \
                 AND session_jobs.kind <> 'agent_call' \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM session_job_deliveries \
               WHERE session_job_deliveries.session_id = sessions.id \
                 AND session_job_deliveries.state IN ('pending', 'claimed') \
           ) \
         ORDER BY last_activity_at, id \
         FOR UPDATE SKIP LOCKED LIMIT 1",
        org.as_str(),
        runtime,
        exclude.map(SessionId::as_str)
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| session_row!(row)).transpose()
}

/// Stamps session `id` for eviction at `at` (§11a.2).
///
/// Only a `hot`, unstamped row is stamped, and the caller holds the
/// row's lock from [`pick_eviction_victim`], so the stamp cannot land
/// on a session that filled with a queued turn after it was chosen.
/// Returns `false` when the row is no longer an unstamped hot session.
pub async fn mark_eviction(
    conn: &mut PgConnection,
    id: &SessionId,
    at: DateTime<Utc>,
) -> Result<bool> {
    let result = sqlx::query!(
        "UPDATE sessions SET evict_requested_at = $2, updated_at = now() \
         WHERE id = $1 AND state = 'hot' AND evict_requested_at IS NULL",
        id.as_str(),
        at
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Clears the eviction stamp of session `id`, if any (§11a.2).
///
/// Called when a stamped session leaves `hot` (its supervisor took it
/// cold) and when a message queued while it was going to sleep warms it
/// again from `cold`: either way no eviction is pending any more.
pub async fn clear_eviction(conn: &mut PgConnection, id: &SessionId) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET evict_requested_at = NULL, updated_at = now() \
         WHERE id = $1 AND evict_requested_at IS NOT NULL",
        id.as_str()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// The next pending turn of a session: its oldest `pending` task, queued
/// messages ordered by `created_at` (§11a.3, X1).
///
/// `id` breaks `created_at` ties; the turn-task ids are time-ordered ULIDs.
pub async fn next_pending_turn(
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<Option<TaskRow>> {
    let row = sqlx::query!(
        "SELECT id, org_id, project, agent, operation, revision, state, failure_reason, \
                input, result, blocked, trigger, principal, act, deadline, lease_owner, \
                lease_expires_at, backend_handle, session_id, created_at, updated_at, \
                ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, outcome, endpoint, config_version, fingerprint, turn, parent_turn, superseded_at, superseded_by, background_call, model, reasoning_effort \
         FROM tasks \
         WHERE session_id = $1 AND state = 'pending' \
         ORDER BY created_at, id LIMIT 1",
        session.as_str()
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| crate::task_row!(row)).transpose()
}

/// The session's active (`starting` or `running`), non-superseded turn, locked
/// until the transaction ends.
///
/// The serial-turn invariant permits at most one matching task. Including
/// `starting` closes the start-of-turn race where an agent emits an early tool
/// call before the `Starting -> Running` DB commit finishes. Call this within a
/// transaction to keep that turn from ending before dependent writes.
pub async fn running_turn(conn: &mut PgConnection, session: &SessionId) -> Result<Option<TaskRow>> {
    let row = sqlx::query!(
        "SELECT id, org_id, project, agent, operation, revision, state, failure_reason, \
                input, result, blocked, trigger, principal, act, deadline, lease_owner, \
                lease_expires_at, backend_handle, session_id, created_at, updated_at, \
                ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, outcome, endpoint, config_version, fingerprint, turn, parent_turn, superseded_at, superseded_by, background_call, model, reasoning_effort \
         FROM tasks \
         WHERE session_id = $1 AND state IN ('starting', 'running') AND superseded_at IS NULL \
         LIMIT 1 FOR UPDATE",
        session.as_str()
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| crate::task_row!(row)).transpose()
}

/// Every turn of a session, oldest first (§11a.3).
///
/// The session event stream and the resume history both read a session's
/// turns in the order they were queued.
pub async fn turns(conn: &mut PgConnection, session: &SessionId) -> Result<Vec<TaskRow>> {
    let rows = sqlx::query!(
        "SELECT id, org_id, project, agent, operation, revision, state, failure_reason, \
                input, result, blocked, trigger, principal, act, deadline, lease_owner, \
                lease_expires_at, backend_handle, session_id, created_at, updated_at, \
                ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, outcome, endpoint, config_version, fingerprint, turn, parent_turn, superseded_at, superseded_by, background_call, model, reasoning_effort \
         FROM tasks WHERE session_id = $1 ORDER BY created_at, id",
        session.as_str()
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| crate::task_row!(row)).collect()
}

/// The turn task that carries stored number `turn`, or `None` when the
/// session never queued it (§11a.7).
///
/// A superseded turn is returned like an active one: a fork addresses a
/// stored number, and a superseded number is a valid fork point.
pub async fn turn_at(
    conn: &mut PgConnection,
    session: &SessionId,
    turn: i32,
) -> Result<Option<TaskRow>> {
    let row = sqlx::query!(
        "SELECT id, org_id, project, agent, operation, revision, state, failure_reason, \
                input, result, blocked, trigger, principal, act, deadline, lease_owner, \
                lease_expires_at, backend_handle, session_id, created_at, updated_at, \
                ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, \
                outcome, endpoint, config_version, fingerprint, turn, parent_turn, \
                superseded_at, superseded_by, background_call, model, reasoning_effort \
         FROM tasks WHERE session_id = $1 AND turn = $2",
        session.as_str(),
        turn
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| crate::task_row!(row)).transpose()
}

/// The active turns of a session, in chain order (§11a.7).
pub async fn active_turns(conn: &mut PgConnection, session: &SessionId) -> Result<Vec<TaskRow>> {
    let rows = sqlx::query!(
        "SELECT id, org_id, project, agent, operation, revision, state, failure_reason, \
                input, result, blocked, trigger, principal, act, deadline, lease_owner, \
                lease_expires_at, backend_handle, session_id, created_at, updated_at, \
                ended_at, next_sequence, a2a_task_id, failure_message, files, resumes_used, \
                outcome, endpoint, config_version, fingerprint, turn, parent_turn, \
                superseded_at, superseded_by, background_call, model, reasoning_effort \
         FROM tasks WHERE session_id = $1 AND superseded_at IS NULL ORDER BY turn",
        session.as_str()
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| crate::task_row!(row)).collect()
}

/// Appends an event to the session's log, and to the outbox when `subject`
/// is given (§12.1, §14.1).
///
/// The session row is locked first and the turns' task events the log lacks
/// are copied in, so the event lands after everything its transaction can
/// see. The event takes the log's next sequence, which is also its CloudEvent
/// `sequence`: a `daimyo.session.v1` event published on `subject` carries the
/// same id and sequence the session SSE replays. Every appended row, copied
/// or not, is also queued on the session's log subject
/// ([`session_log_subject`]). Returns the event as stored.
pub async fn append_event(
    conn: &mut PgConnection,
    session: &SessionId,
    mut event: CloudEvent,
    subject: Option<&str>,
) -> Result<CloudEvent> {
    let (org, next) = lock_log(conn, session).await?;
    let next = copy_turn_events(conn, session, &org, next).await?;
    event.sequence = next;
    let cleaned = match jsonb::value(&event.data)? {
        Cow::Owned(data) => Some(data),
        Cow::Borrowed(_) => None,
    };
    if let Some(data) = cleaned {
        event.data = data;
    }
    let payload = jsonb::encode(&event)?;
    sqlx::query!(
        "INSERT INTO session_events (session_id, org_id, sequence, event) VALUES ($1, $2, $3, $4)",
        session.as_str(),
        org,
        next,
        payload
    )
    .execute(&mut *conn)
    .await?;
    queue_log_row(conn, session, &org, &payload).await?;
    set_next_sequence(conn, session, next + 1).await?;
    // The same transaction, so a listener sees the row the moment it commits.
    crate::log_wake::notify_session(conn, session.as_str()).await?;
    if let Some(subject) = subject {
        sqlx::query!(
            "INSERT INTO outbox (org_id, subject, event) VALUES ($1, $2, $3)",
            org,
            subject,
            payload
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(event)
}

/// Copies the turns' task events the session log does not hold yet.
///
/// Readers call this before reading the log, so a turn's events appear
/// without waiting for the next session event. The session row is locked only
/// when something is due, so an idle log costs one indexed read.
pub async fn sync_log(conn: &mut PgConnection, session: &SessionId) -> Result<()> {
    let due = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM tasks t JOIN task_events te ON te.task_id = t.id
               WHERE t.session_id = $1
                 AND NOT EXISTS (
                     SELECT 1 FROM session_events se
                     WHERE se.session_id = $1 AND se.task_id = te.task_id
                       AND se.task_sequence = te.sequence)
           ) AS "due!""#,
        session.as_str()
    )
    .fetch_one(&mut *conn)
    .await?;
    if !due {
        return Ok(());
    }
    let (org, start) = lock_log(conn, session).await?;
    let next = copy_turn_events(conn, session, &org, start).await?;
    set_next_sequence(conn, session, next).await?;
    // A reader waiting on the session log has to hear about the copied rows.
    // Nothing was copied when the sequence did not move, so nothing is announced.
    if next != start {
        crate::log_wake::notify_session(conn, session.as_str()).await?;
    }
    Ok(())
}

/// The sessions whose turns may still be adding events: every `hot` one.
///
/// A turn only runs while its session holds a pod, and a session leaving
/// `hot` appends its state event, which copies the turns' events first, so
/// these are the only logs [`sync_log`] can find behind.
pub async fn hot_ids(conn: &mut PgConnection) -> Result<Vec<SessionId>> {
    let ids: Vec<String> = sqlx::query_scalar("SELECT id FROM sessions WHERE state = 'hot'")
        .fetch_all(conn)
        .await?;
    ids.into_iter()
        .map(|id| parse_id::<SessionId>("session", id))
        .collect()
}

/// The session log after `after`, oldest first, at most `limit` events.
///
/// Each event's `sequence` is its log sequence, the session SSE id.
pub async fn log_after(
    conn: &mut PgConnection,
    session: &SessionId,
    after: i64,
    limit: i64,
) -> Result<Vec<CloudEvent>> {
    let rows = sqlx::query!(
        "SELECT sequence, event FROM session_events WHERE session_id = $1 AND sequence > $2 \
         ORDER BY sequence LIMIT $3",
        session.as_str(),
        after,
        limit
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            let mut event: CloudEvent =
                serde_json::from_value(row.event).map_err(|_| StoreError::InvalidValue {
                    entity: "session event",
                    value: "not a CloudEvent".to_owned(),
                })?;
            event.sequence = row.sequence;
            Ok(event)
        })
        .collect()
}

/// Returns the highest recorded `session_events` sequence for `session` (`0` if none).
///
/// Call [`sync_log`] first if turn events may not have been copied yet.
pub async fn head_log_sequence(conn: &mut PgConnection, session: &SessionId) -> Result<i64> {
    let seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(sequence), 0) FROM session_events WHERE session_id = $1",
    )
    .bind(session.as_str())
    .fetch_one(conn)
    .await?;
    Ok(seq)
}

/// Reads recent durable events of `session`, oldest first within the returned
/// window, along with whether more matching events exist beyond `limit`.
///
/// When `after` is `None`, returns the latest `limit` matching events via a
/// reverse scan of the `(session_id, sequence)` primary key (reversed into
/// ascending order before returning). When `after` is `Some(seq)`, returns up
/// to `limit` matching events strictly after `seq` in ascending order. When
/// `kinds` is non-empty, only `daimyo.task.event.v1` events whose `data.type`
/// is in `kinds` are returned.
pub async fn log_recent(
    conn: &mut PgConnection,
    session: &SessionId,
    after: Option<i64>,
    kinds: Option<&[String]>,
    limit: i64,
) -> Result<(Vec<CloudEvent>, bool)> {
    use sqlx::Row;

    let kinds = kinds.filter(|k| !k.is_empty());
    let fetch_limit = limit.saturating_add(1);
    let mut rows = match after {
        None => {
            sqlx::query(
                "SELECT sequence, event \
                 FROM session_events \
                 WHERE session_id = $1 \
                   AND ($2::text[] IS NULL \
                        OR (event->>'type' = $3 AND event->'data'->>'type' = ANY($2))) \
                 ORDER BY sequence DESC \
                 LIMIT $4",
            )
            .bind(session.as_str())
            .bind(kinds)
            .bind(daimyo_types::events::TASK_EVENT_V1)
            .bind(fetch_limit)
            .fetch_all(conn)
            .await?
        }
        Some(after_seq) => {
            sqlx::query(
                "SELECT sequence, event \
                 FROM session_events \
                 WHERE session_id = $1 \
                   AND sequence > $2 \
                   AND ($3::text[] IS NULL \
                        OR (event->>'type' = $4 AND event->'data'->>'type' = ANY($3))) \
                 ORDER BY sequence ASC \
                 LIMIT $5",
            )
            .bind(session.as_str())
            .bind(after_seq)
            .bind(kinds)
            .bind(daimyo_types::events::TASK_EVENT_V1)
            .bind(fetch_limit)
            .fetch_all(conn)
            .await?
        }
    };

    let cap = usize::try_from(limit.max(0)).unwrap_or(0);
    let has_more = rows.len() > cap;
    rows.truncate(cap);
    if after.is_none() {
        rows.reverse();
    }

    let events = rows
        .into_iter()
        .map(|row| {
            let sequence: i64 = row.try_get("sequence")?;
            let raw: serde_json::Value = row.try_get("event")?;
            let mut event: CloudEvent =
                serde_json::from_value(raw).map_err(|_| StoreError::InvalidValue {
                    entity: "session event",
                    value: "not a CloudEvent".to_owned(),
                })?;
            event.sequence = sequence;
            Ok(event)
        })
        .collect::<Result<Vec<_>>>()?;

    Ok((events, has_more))
}

/// Locks the session row; returns its org and the log's next sequence.
async fn lock_log(conn: &mut PgConnection, session: &SessionId) -> Result<(String, i64)> {
    let row = sqlx::query!(
        "SELECT org_id, next_sequence FROM sessions WHERE id = $1 FOR UPDATE",
        session.as_str()
    )
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| StoreError::NotFound {
        entity: "session",
        id: session.to_string(),
    })?;
    Ok((row.org_id, row.next_sequence))
}

/// Records the fork lineage of a session created by `:fork` (§8.7).
///
/// Called in the fork's creation transaction, after [`insert`]; the columns
/// stay NULL for an original session.
pub async fn set_fork(
    conn: &mut PgConnection,
    id: &SessionId,
    from: &SessionId,
    at_turn: i32,
) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET forked_from = $2, forked_at_turn = $3, updated_at = now() \
         WHERE id = $1",
        id.as_str(),
        from.as_str(),
        at_turn
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Copies the missing turn events from `next` on, turns in queue order and
/// each turn's events in its own order; returns the next free sequence.
async fn copy_turn_events(
    conn: &mut PgConnection,
    session: &SessionId,
    org: &str,
    mut next: i64,
) -> Result<i64> {
    let missing = sqlx::query!(
        r#"SELECT te.task_id, te.sequence, te.event
           FROM tasks t JOIN task_events te ON te.task_id = t.id
           WHERE t.session_id = $1
             AND NOT EXISTS (
                 SELECT 1 FROM session_events se
                 WHERE se.session_id = $1 AND se.task_id = te.task_id
                   AND se.task_sequence = te.sequence)
           ORDER BY t.created_at, t.id, te.sequence"#,
        session.as_str()
    )
    .fetch_all(&mut *conn)
    .await?;
    for row in missing {
        sqlx::query!(
            "INSERT INTO session_events (session_id, org_id, sequence, event, task_id, task_sequence) \
             VALUES ($1, $2, $3, $4, $5, $6)",
            session.as_str(),
            org,
            next,
            row.event,
            row.task_id,
            row.sequence
        )
        .execute(&mut *conn)
        .await?;
        // The copy keeps the task event's id and body; only `sequence` moves
        // to the log's numbering, as `log_after` reports it.
        let mut payload = row.event;
        if let Some(fields) = payload.as_object_mut() {
            fields.insert("sequence".to_owned(), Value::from(next));
        }
        queue_log_row(conn, session, org, &payload).await?;
        next += 1;
    }
    // Once, for the whole copy: a listener re-reads and finds every row.
    crate::log_wake::notify_session(conn, session.as_str()).await?;
    Ok(next)
}

/// Queues one `session_events` row on the session's log subject (§12.2),
/// unless [`crate::StreamCopies::session_log`] is off.
///
/// Called with the session row locked, right after the row is inserted, so
/// the outbox ids of one session rise with its log sequence and the publisher,
/// which keeps a log subject in outbox order, delivers the log in order.
async fn queue_log_row(
    conn: &mut PgConnection,
    session: &SessionId,
    org: &str,
    payload: &Value,
) -> Result<()> {
    let org_name = OrgName::new(org.to_owned())
        .map_err(|err| StoreError::invalid_id("org", org.to_owned(), err))?;
    sqlx::query(
        "INSERT INTO outbox (org_id, subject, event) SELECT $1, $2, $3 \
         WHERE current_setting('daimyo.publish_session_log', true) IS DISTINCT FROM 'off'",
    )
    .bind(org)
    .bind(session_log_subject(&org_name, session))
    .bind(payload)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

async fn set_next_sequence(conn: &mut PgConnection, session: &SessionId, next: i64) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET next_sequence = $2 WHERE id = $1",
        session.as_str(),
        next
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// One turn of a session filed by [`insert_imported`].
#[derive(Clone, Debug, PartialEq)]
pub struct ImportedTurn {
    /// The turn's task as it would have been queued.
    pub task: crate::tasks::NewTask,
    /// When the turn was asked.
    pub at: DateTime<Utc>,
    /// When it was answered.
    pub ended_at: DateTime<Utc>,
    /// The turn's result.
    pub result: Value,
    /// The answer, as the one event of the turn's log.
    pub event: CloudEvent,
}

/// Files a conversation that happened elsewhere as a closed session with its
/// turns (§11a.2).
///
/// The session row and each turn's task carry the times the conversation
/// had, not now. Every turn is a `succeeded` task whose log is one event, the
/// answer. Nothing is announced: no pod ever ran these turns and nothing
/// waits on them. `session.state` is the terminal state the row is written in.
pub async fn insert_imported(
    conn: &mut PgConnection,
    session: &NewSession,
    created_at: DateTime<Utc>,
    ended_at: DateTime<Utc>,
    turns: &[ImportedTurn],
) -> Result<()> {
    sqlx::query!(
        "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, \
         state, idle_ttl_s, max_lifetime_s, expires_at, next_turn, created_at, \
         last_activity_at, updated_at, ended_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $14, $14)",
        session.id.as_str(),
        session.org.as_str(),
        session.project.as_str(),
        session.agent.as_str(),
        session.revision.as_str(),
        session.turn_operation.as_str(),
        session.owner,
        session.state.to_string(),
        session.idle_ttl_s,
        session.max_lifetime_s,
        session.expires_at,
        i32::try_from(turns.len() + 1).unwrap_or(i32::MAX),
        created_at,
        ended_at
    )
    .execute(&mut *conn)
    .await?;
    for turn in turns {
        crate::tasks::insert(&mut *conn, &turn.task).await?;
        let result = jsonb::value(&turn.result)?;
        sqlx::query!(
            "UPDATE tasks SET state = $2, result = $3, created_at = $4, updated_at = $5, \
             ended_at = $5, next_sequence = 2 WHERE id = $1",
            turn.task.id.as_str(),
            daimyo_types::task::TaskState::Succeeded.to_string(),
            result.as_ref(),
            turn.at,
            turn.ended_at
        )
        .execute(&mut *conn)
        .await?;
        let mut event = turn.event.clone();
        event.sequence = 1;
        crate::task_events::insert(
            &mut *conn,
            turn.task.id.as_str(),
            session.org.as_str(),
            &event,
            None,
        )
        .await?;
    }
    Ok(())
}

/// Records the spawning parent session on a newly created child session
/// (SPEC-0005 Stage 0).
pub async fn set_parent_session(
    conn: &mut PgConnection,
    id: &SessionId,
    parent: &SessionId,
) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET parent_session = $2, updated_at = now() WHERE id = $1",
        id.as_str(),
        parent.as_str()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Records the internal runtime class (`"pod"` or `"molecule"`) of a session
/// (SPEC-0005 Stage 1A).
pub async fn set_runtime(conn: &mut PgConnection, id: &SessionId, runtime: &str) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET runtime = $2, updated_at = now() WHERE id = $1",
        id.as_str(),
        runtime
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Binds a newly inserted session to a runtime swarm (SPEC-0005).
pub async fn set_swarm(
    conn: &mut PgConnection,
    id: &SessionId,
    swarm_id: &SwarmId,
    alias: &str,
    reply_to: Option<&str>,
    turn_budget_usd: Option<f64>,
) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions \
         SET swarm_id = $2, swarm_alias = $3, swarm_reply_to = $4, \
             swarm_turn_budget_usd = $5, updated_at = now() \
         WHERE id = $1",
        id.as_str(),
        swarm_id.as_str(),
        alias,
        reply_to,
        turn_budget_usd,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Advisory lock class serializing keyed session create/lookup (`b"skey"`).
const SESSION_KEY_LOCK_CLASS: i32 = 0x736b_6579;

/// Serializes keyed session lookup/create/recreate for one `(org, project, agent, owner, key)`
/// scope until the caller's transaction ends (SPEC-0005 Stage 2).
pub async fn lock_key_scope(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    owner: &str,
    key: &str,
) -> Result<()> {
    let scope = format!(
        "{}/{}/{}/{owner}/{key}",
        org.as_str(),
        project.as_str(),
        agent.as_str()
    );
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(SESSION_KEY_LOCK_CLASS)
        .bind(scope)
        .execute(conn)
        .await?;
    Ok(())
}

/// Sets the optional lookup key on a newly inserted session (SPEC-0005 Stage 2).
pub async fn set_key(conn: &mut PgConnection, id: &SessionId, key: &str) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET session_key = $2, updated_at = now() WHERE id = $1",
        id.as_str(),
        key
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Finds the active (non-closed) session for `(org, project, agent, owner, key)`.
pub async fn find_by_key_active(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    owner: &str,
    key: &str,
) -> Result<Option<SessionRow>> {
    let row = sqlx::query!(
        "SELECT id, org_id, project, agent, revision, turn_operation, owner, state, \
                idle_ttl_s, max_lifetime_s, expires_at, workspace_ref, workspace_bytes, \
                workspace_pvc, workspace_snapshot, workspace_pvc_detached_at, checkpoint, \
                snapshot_seq, next_turn, pod_handle, grants_expires_at, last_activity_at, \
                evict_requested_at, warmed_at, warm_trigger, \
                lease_owner, lease_expires_at, created_at, updated_at, ended_at, \
                forked_from, forked_at_turn, parent_session, runtime, \
                swarm_id, swarm_alias, swarm_reply_to, swarm_turn_budget_usd, session_key \
         FROM sessions \
         WHERE org_id = $1 AND project = $2 AND agent = $3 AND owner = $4 \
           AND session_key = $5 AND state <> 'closed' \
         LIMIT 1",
        org.as_str(),
        project.as_str(),
        agent.as_str(),
        owner,
        key
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| session_row!(row)).transpose()
}

/// Finds the most recent session (open or closed) for `(org, project, agent, owner, key)`.
pub async fn find_by_key_latest(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    owner: &str,
    key: &str,
) -> Result<Option<SessionRow>> {
    let row = sqlx::query!(
        "SELECT id, org_id, project, agent, revision, turn_operation, owner, state, \
                idle_ttl_s, max_lifetime_s, expires_at, workspace_ref, workspace_bytes, \
                workspace_pvc, workspace_snapshot, workspace_pvc_detached_at, checkpoint, \
                snapshot_seq, next_turn, pod_handle, grants_expires_at, last_activity_at, \
                evict_requested_at, warmed_at, warm_trigger, \
                lease_owner, lease_expires_at, created_at, updated_at, ended_at, \
                forked_from, forked_at_turn, parent_session, runtime, \
                swarm_id, swarm_alias, swarm_reply_to, swarm_turn_budget_usd, session_key \
         FROM sessions \
         WHERE org_id = $1 AND project = $2 AND agent = $3 AND owner = $4 \
           AND session_key = $5 \
         ORDER BY created_at DESC, id DESC LIMIT 1",
        org.as_str(),
        project.as_str(),
        agent.as_str(),
        owner,
        key
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| session_row!(row)).transpose()
}

/// Records that a session owns persistent workspace PVC `pvc`, clearing any
/// pending cold-detach stamp and consumed source `workspace_snapshot`.
pub async fn set_workspace_pvc(conn: &mut PgConnection, id: &SessionId, pvc: &str) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions \
         SET workspace_pvc = $2, workspace_snapshot = NULL, workspace_pvc_detached_at = NULL, \
             updated_at = now() \
         WHERE id = $1",
        id.as_str(),
        pvc
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Sets or clears the CSI `VolumeSnapshot` a session's next PVC launch will
/// thin-clone from (fork, rewind, or post-compaction cold state).
pub async fn set_workspace_snapshot(
    conn: &mut PgConnection,
    id: &SessionId,
    snapshot: Option<&str>,
) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET workspace_snapshot = $2, updated_at = now() WHERE id = $1",
        id.as_str(),
        snapshot
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Stamps when a cold session's persistent workspace PVC was detached from its
/// pod so the hybrid compactor can convert it into a `VolumeSnapshot` after the
/// configured grace window.
pub async fn mark_workspace_pvc_detached(
    conn: &mut PgConnection,
    id: &SessionId,
    detached_at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions SET workspace_pvc_detached_at = $2, updated_at = now() \
         WHERE id = $1 AND workspace_pvc IS NOT NULL",
        id.as_str(),
        detached_at
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Atomically transitions a cold, detached session's workspace from a live PVC
/// to its compacted CSI `VolumeSnapshot`. Returns `false` if the session woke
/// up, closed, or has a live/retiring pod in the meantime.
pub async fn compact_workspace_pvc(
    conn: &mut PgConnection,
    id: &SessionId,
    snapshot: &str,
) -> Result<bool> {
    let result = sqlx::query!(
        "UPDATE sessions \
         SET workspace_pvc = NULL, workspace_snapshot = $2, workspace_pvc_detached_at = NULL, \
             updated_at = now() \
         WHERE id = $1 AND state = 'cold' AND pod_handle IS NULL \
           AND retiring_pod_handle IS NULL AND workspace_pvc IS NOT NULL",
        id.as_str(),
        snapshot
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Clears `workspace_pvc` and `workspace_pvc_detached_at`, pointing the next
/// launch at `next_snapshot` (used by `rewind` with `restore = both`).
pub async fn clear_workspace_pvc(
    conn: &mut PgConnection,
    id: &SessionId,
    next_snapshot: Option<&str>,
) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions \
         SET workspace_pvc = NULL, workspace_snapshot = $2, workspace_pvc_detached_at = NULL, \
             updated_at = now() \
         WHERE id = $1",
        id.as_str(),
        next_snapshot
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Clears all persistent workspace PVC and snapshot references on `id`.
pub async fn clear_workspace_volume(conn: &mut PgConnection, id: &SessionId) -> Result<()> {
    sqlx::query!(
        "UPDATE sessions \
         SET workspace_pvc = NULL, workspace_snapshot = NULL, workspace_pvc_detached_at = NULL, \
             updated_at = now() \
         WHERE id = $1",
        id.as_str()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Lists cold, detached sessions whose workspace PVC has been detached at or
/// before `cutoff`, oldest first, up to `limit`.
pub async fn list_compactable_pvcs(
    conn: &mut PgConnection,
    cutoff: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<SessionRow>> {
    let rows = sqlx::query!(
        "SELECT id, org_id, project, agent, revision, turn_operation, owner, state, \
                idle_ttl_s, max_lifetime_s, expires_at, workspace_ref, workspace_bytes, \
                workspace_pvc, workspace_snapshot, workspace_pvc_detached_at, checkpoint, \
                snapshot_seq, next_turn, pod_handle, grants_expires_at, last_activity_at, \
                evict_requested_at, warmed_at, warm_trigger, \
                lease_owner, lease_expires_at, created_at, updated_at, ended_at, \
                forked_from, forked_at_turn, parent_session, runtime, \
                swarm_id, swarm_alias, swarm_reply_to, swarm_turn_budget_usd, session_key \
         FROM sessions \
         WHERE state = 'cold' AND pod_handle IS NULL AND retiring_pod_handle IS NULL \
           AND workspace_pvc IS NOT NULL \
           AND workspace_pvc_detached_at IS NOT NULL \
           AND workspace_pvc_detached_at <= $1 \
         ORDER BY workspace_pvc_detached_at ASC, id ASC \
         LIMIT $2",
        cutoff,
        limit
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| session_row!(row)).collect()
}

/// Whether any non-closed session in `org` (excluding `exclude`, when set)
/// still references CSI `VolumeSnapshot` `snapshot` as its `workspace_snapshot`.
pub async fn any_referencing_snapshot(
    conn: &mut PgConnection,
    org: &OrgName,
    snapshot: &str,
    exclude: Option<&SessionId>,
) -> Result<bool> {
    let referenced = sqlx::query_scalar!(
        "SELECT EXISTS ( \
             SELECT 1 FROM sessions \
             WHERE org_id = $1 \
               AND workspace_snapshot = $2 \
               AND state <> 'closed' \
               AND ($3::text IS NULL OR id <> $3) \
         ) AS \"exists!\"",
        org.as_str(),
        snapshot,
        exclude.map(SessionId::as_str)
    )
    .fetch_one(conn)
    .await?;
    Ok(referenced)
}
