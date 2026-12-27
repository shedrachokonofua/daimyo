//! Queries over runtime swarms (`swarms`, `swarm_events`, `swarm_items`, SPEC-0005).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::Row;
use sqlx::postgres::{PgConnection, PgRow};

use daimyo_types::events::{CloudEvent, SWARM_V1, source, swarm_resource, swarm_subject};
use daimyo_types::ids::{OrgName, ProjectName, SwarmId, SwarmItemId};
use daimyo_types::swarm::{SwarmAuthorKind, SwarmEventKind, SwarmItemStatus, SwarmState};

use crate::error::{Result, StoreError};
use crate::jsonb;
use crate::sessions::SessionRow;
use crate::store::{parse_enum, parse_id};

/// One `swarms` row.
#[derive(Clone, Debug, PartialEq)]
pub struct SwarmRow {
    /// Swarm id (26-character ULID).
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// Project the swarm belongs to.
    pub project: String,
    /// `sub` of the principal that owns the swarm and all member sessions.
    pub owner: String,
    /// Lifecycle state (`open`, `closing`, `closed`).
    pub state: SwarmState,
    /// Configured lifetime in seconds; `None` when bounded only by budget.
    pub ttl_s: Option<i64>,
    /// Absolute deadline when the swarm closes automatically; `None` when unbounded in time.
    pub expires_at: Option<DateTime<Utc>>,
    /// Optional total spend ceiling in USD across all turns of the swarm.
    pub budget_usd: Option<f64>,
    /// Optional default per-turn spend cap in USD for members without an override.
    pub member_turn_budget_usd: Option<f64>,
    /// Accumulated settled spend in USD across terminal turns of this swarm.
    pub settled_spend_usd: f64,
    /// Maximum causal hops for agent-originated wakes.
    pub max_hops: i32,
    /// Maximum active members permitted in this swarm.
    pub max_members: i32,
    /// Optional runtime-agnostic cap on concurrently hot sessions in this swarm.
    pub max_concurrent_sessions: Option<i32>,
    /// Principals (user subs or group names) assigned to rolled-up member tool approvals.
    pub approvers: Vec<String>,
    /// Opaque JSONB metadata (<= 8 KiB).
    pub metadata: Value,
    /// Latest event sequence number emitted on `swarm_events`.
    pub seq: i64,
    /// When the swarm was created.
    pub created_at: DateTime<Utc>,
    /// When the swarm was last modified.
    pub updated_at: DateTime<Utc>,
    /// When the swarm reached `closed`.
    pub ended_at: Option<DateTime<Utc>>,
    /// Optional stable lookup key scoped to `(org, project, owner)` (SPEC-0005 Stage 2).
    pub swarm_key: Option<String>,
}

/// Sentinel stored in `swarms.ttl_s` for budget-only swarms with no time expiry.
/// Kept non-null (`0`) so pre-deploy pods decoding `ttl_s: i64` never crash
/// during rolling deploys or rollbacks (review round 2 §1.5).
pub const UNBOUNDED_SWARM_TTL_SENTINEL: i64 = 0;

/// Far-future sentinel stored in `swarms.expires_at` (`9999-12-31T23:59:59Z`)
/// for budget-only swarms with no time expiry. Kept non-null so pre-deploy pods
/// decoding `expires_at: DateTime<Utc>` never crash during rollout/rollback.
pub fn unbounded_swarm_expires_at() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("9999-12-31T23:59:59Z")
        .expect("valid sentinel timestamp")
        .with_timezone(&Utc)
}

impl SwarmRow {
    /// The swarm id as a typed [`SwarmId`].
    pub fn swarm_id(&self) -> Result<SwarmId> {
        parse_id("swarm", self.id.clone())
    }

    /// The owning org as a typed [`OrgName`].
    pub fn org(&self) -> Result<OrgName> {
        parse_id("org", self.org_id.clone())
    }

    /// The owning project as a typed [`ProjectName`].
    pub fn project_name(&self) -> Result<ProjectName> {
        parse_id("project", self.project.clone())
    }

    /// Whether this swarm is budget-only with no time-based expiry (either NULL
    /// from an intermediate row or carrying the non-null sentinel).
    pub fn is_unbounded_expiry(&self) -> bool {
        self.ttl_s.is_none_or(|t| t <= UNBOUNDED_SWARM_TTL_SENTINEL)
            || self
                .expires_at
                .is_none_or(|exp| exp >= unbounded_swarm_expires_at())
    }

    /// Logical TTL in seconds (`None` for budget-only swarms without time expiry).
    pub fn effective_ttl_s(&self) -> Option<i64> {
        (!self.is_unbounded_expiry())
            .then_some(self.ttl_s)
            .flatten()
    }

    /// Logical expiry timestamp (`None` for budget-only swarms without time expiry).
    pub fn effective_expires_at(&self) -> Option<DateTime<Utc>> {
        (!self.is_unbounded_expiry())
            .then_some(self.expires_at)
            .flatten()
    }
}

fn row_to_swarm(row: PgRow) -> Result<SwarmRow> {
    let state: String = row.get("state");
    Ok(SwarmRow {
        id: row.get("id"),
        org_id: row.get("org_id"),
        project: row.get("project"),
        owner: row.get("owner"),
        state: parse_enum("swarm state", &state)?,
        ttl_s: row.get("ttl_s"),
        expires_at: row.get("expires_at"),
        budget_usd: row.get("budget_usd"),
        member_turn_budget_usd: row.get("member_turn_budget_usd"),
        settled_spend_usd: row.get("settled_spend_usd"),
        max_hops: row.get("max_hops"),
        max_members: row.get("max_members"),
        max_concurrent_sessions: row.get("max_concurrent_sessions"),
        approvers: row.get("approvers"),
        metadata: row.get("metadata"),
        seq: row.get("seq"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
        ended_at: row.get("ended_at"),
        swarm_key: row.get("swarm_key"),
    })
}

/// Values written when creating a new swarm.
#[derive(Clone, Debug, PartialEq)]
pub struct NewSwarm {
    /// Swarm id.
    pub id: SwarmId,
    /// Owning org.
    pub org: OrgName,
    /// Owning project.
    pub project: ProjectName,
    /// `sub` of the owning principal.
    pub owner: String,
    /// Configured lifetime in seconds; `None` when bounded only by budget.
    pub ttl_s: Option<i64>,
    /// Absolute deadline; `None` when unbounded in time.
    pub expires_at: Option<DateTime<Utc>>,
    /// Optional total spend cap in USD.
    pub budget_usd: Option<f64>,
    /// Optional default per-turn spend cap in USD.
    pub member_turn_budget_usd: Option<f64>,
    /// Maximum causal hops.
    pub max_hops: i32,
    /// Maximum active members.
    pub max_members: i32,
    /// Optional max concurrently hot sessions in this swarm.
    pub max_concurrent_sessions: Option<i32>,
    /// Optional human/group approvers for member tool approvals.
    pub approvers: Vec<String>,
    /// Opaque JSONB metadata object.
    pub metadata: Value,
    /// Optional stable lookup key scoped to `(org, project, owner)` (SPEC-0005 Stage 2).
    pub swarm_key: Option<String>,
}

/// Filters for [`list`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SwarmFilter<'a> {
    /// Restrict to one org.
    pub org: Option<&'a OrgName>,
    /// Restrict to one project.
    pub project: Option<&'a ProjectName>,
    /// Restrict to one state.
    pub state: Option<SwarmState>,
    /// Restrict to swarms with this lookup key (SPEC-0005 Stage 2).
    pub key: Option<&'a str>,
    /// Keyset cursor: swarms with a smaller id.
    pub cursor: Option<&'a str>,
    /// Maximum number of rows.
    pub limit: i64,
}

/// One `swarm_events` row.
#[derive(Clone, Debug, PartialEq)]
pub struct SwarmEventRow {
    /// Swarm id.
    pub swarm_id: String,
    /// Monotone sequence number within the swarm.
    pub seq: i64,
    /// Owning org.
    pub org_id: String,
    /// Event kind.
    pub kind: SwarmEventKind,
    /// Sender alias, `"owner"`, or `"engine"`.
    pub actor: String,
    /// Verified author identity class (`user`, `service`, `member`, `engine`).
    pub author_kind: SwarmAuthorKind,
    /// Verified principal subject (`user:...`, `service:...`, `session:...`, or `"engine"`).
    pub author_principal: String,
    /// Structured JSON payload.
    pub payload: Value,
    /// When the event was recorded.
    pub created_at: DateTime<Utc>,
}

/// One `swarm_items` row.
#[derive(Clone, Debug, PartialEq)]
pub struct SwarmItemRow {
    /// Board input.
    pub input: Option<Value>,
    /// Board result schema.
    pub result_schema: Option<Value>,
    /// Board failure.
    pub failure: Option<Value>,
    /// Cancellation detail, when supplied.
    pub cancel_reason: Option<String>,
    /// Board completion.
    pub completion: Option<Value>,
    /// Who accepted the finished item (INV-BOARD-9), if anyone has.
    pub accepted_by: Option<String>,
    /// When it was accepted.
    pub accepted_at: Option<DateTime<Utc>>,
    /// Key, unique in the swarm (INV-BOARD-10).
    pub item_key: Option<String>,
    /// Group behind one barrier (INV-BOARD-11).
    pub item_group: Option<String>,
    /// Work-item id (ULID).
    pub id: String,
    /// Owning swarm id.
    pub swarm_id: String,
    /// Owning org.
    pub org_id: String,
    /// Short summary title.
    pub title: String,
    /// Detailed instructions/context.
    pub description: String,
    /// Current status.
    pub status: SwarmItemStatus,
    /// Optional assigned member alias.
    pub assignee: Option<String>,
    /// Lease expiry timestamp when `status == in_progress` (self-healing takeover after expiry).
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// Creator alias or `"owner"`.
    pub created_by: String,
    /// Item ids that must reach `done` before this item unblocks.
    pub blocked_by: Vec<String>,
    /// Whether completing the last blocker wakes `assignee`.
    pub wake_on_unblock: bool,
    /// Optional structured result payload.
    pub result: Option<Value>,
    /// Opaque JSONB metadata object.
    pub metadata: Value,
    /// Optimistic CAS version, starting at 1.
    pub version: i64,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Last update timestamp.
    pub updated_at: DateTime<Utc>,
}

/// Values written when inserting a new work item.
#[derive(Clone, Debug, PartialEq)]
pub struct NewSwarmItem {
    /// Item id.
    pub id: SwarmItemId,
    /// Owning swarm.
    pub swarm_id: SwarmId,
    /// Owning org.
    pub org: OrgName,
    /// Title.
    pub title: String,
    /// Description.
    pub description: String,
    /// Initial status.
    pub status: SwarmItemStatus,
    /// Optional initial assignee alias.
    pub assignee: Option<String>,
    /// Creator alias or `"owner"`.
    pub created_by: String,
    /// Dependency item ids.
    pub blocked_by: Vec<String>,
    /// Wake assignee when all blockers become `done`.
    pub wake_on_unblock: bool,
    /// Opaque metadata object.
    pub metadata: Value,
    /// Structured input for the assignee.
    pub input: Option<Value>,
    /// JSON Schema the item's `done` result must satisfy.
    pub result_schema: Option<Value>,
    /// Key, unique in the swarm (INV-BOARD-10).
    pub item_key: Option<String>,
    /// Group behind one barrier (INV-BOARD-11).
    pub item_group: Option<String>,
}

/// Fields updated in one CAS [`patch_item_cas`] call.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PatchSwarmItem {
    /// Updated title.
    pub title: Option<String>,
    /// Updated description.
    pub description: Option<String>,
    /// Updated status.
    pub status: Option<SwarmItemStatus>,
    /// `Some(Some(alias))` assigns, `Some(None)` clears assignee, `None` leaves unchanged.
    pub assignee: Option<Option<String>>,
    /// `Some(Some(ts))` sets lease expiry, `Some(None)` clears lease, `None` leaves unchanged.
    pub lease_expires_at: Option<Option<DateTime<Utc>>>,
    /// Replaced dependency list.
    pub blocked_by: Option<Vec<String>>,
    /// Updated unblock-wake flag.
    pub wake_on_unblock: Option<bool>,
    /// `Some(Some(val))` sets result, `Some(None)` clears, `None` leaves unchanged.
    pub result: Option<Option<Value>>,
    /// Replaced metadata object.
    pub metadata: Option<Value>,
}

/// Inserts a new `open` swarm row.
pub async fn insert(conn: &mut PgConnection, swarm: &NewSwarm) -> Result<()> {
    sqlx::query(
        "INSERT INTO swarms (id, org_id, project, owner, state, ttl_s, expires_at,
         budget_usd, member_turn_budget_usd, max_hops, max_members, max_concurrent_sessions,
         approvers, metadata, swarm_key)
         VALUES ($1, $2, $3, $4, 'open', $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
    )
    .bind(swarm.id.as_str())
    .bind(swarm.org.as_str())
    .bind(swarm.project.as_str())
    .bind(&swarm.owner)
    .bind(swarm.ttl_s.unwrap_or(UNBOUNDED_SWARM_TTL_SENTINEL))
    .bind(swarm.expires_at.unwrap_or_else(unbounded_swarm_expires_at))
    .bind(swarm.budget_usd)
    .bind(swarm.member_turn_budget_usd)
    .bind(swarm.max_hops)
    .bind(swarm.max_members)
    .bind(swarm.max_concurrent_sessions)
    .bind(jsonb::texts(&swarm.approvers).as_ref())
    .bind(jsonb::value(&swarm.metadata)?.as_ref())
    .bind(swarm.swarm_key.as_deref())
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one swarm row.
pub async fn get(conn: &mut PgConnection, id: &SwarmId) -> Result<Option<SwarmRow>> {
    let row = sqlx::query(
        "SELECT id, org_id, project, owner, state, ttl_s, expires_at,
                budget_usd, member_turn_budget_usd, settled_spend_usd,
                max_hops, max_members, max_concurrent_sessions, approvers,
                metadata, seq, created_at, updated_at, ended_at, swarm_key
         FROM swarms WHERE id = $1",
    )
    .bind(id.as_str())
    .fetch_optional(conn)
    .await?;
    row.map(row_to_swarm).transpose()
}

/// Locks one swarm row (`FOR UPDATE`) and returns its current values.
pub async fn lock(conn: &mut PgConnection, id: &SwarmId) -> Result<Option<SwarmRow>> {
    let row = sqlx::query(
        "SELECT id, org_id, project, owner, state, ttl_s, expires_at,
                budget_usd, member_turn_budget_usd, settled_spend_usd,
                max_hops, max_members, max_concurrent_sessions, approvers,
                metadata, seq, created_at, updated_at, ended_at, swarm_key
         FROM swarms WHERE id = $1 FOR UPDATE",
    )
    .bind(id.as_str())
    .fetch_optional(conn)
    .await?;
    row.map(row_to_swarm).transpose()
}

/// Lists swarms newest first, filtered and paginated by keyset on `id`.
pub async fn list(conn: &mut PgConnection, filter: &SwarmFilter<'_>) -> Result<Vec<SwarmRow>> {
    let rows = sqlx::query(
        "SELECT id, org_id, project, owner, state, ttl_s, expires_at,
                budget_usd, member_turn_budget_usd, settled_spend_usd,
                max_hops, max_members, max_concurrent_sessions, approvers,
                metadata, seq, created_at, updated_at, ended_at, swarm_key
         FROM swarms
         WHERE ($1::text IS NULL OR org_id = $1)
           AND ($2::text IS NULL OR project = $2)
           AND ($3::text IS NULL OR state = $3)
           AND ($4::text IS NULL OR id < $4)
           AND ($6::text IS NULL OR swarm_key = $6)
         ORDER BY id DESC LIMIT $5",
    )
    .bind(filter.org.map(OrgName::as_str))
    .bind(filter.project.map(ProjectName::as_str))
    .bind(filter.state.map(|s| s.as_str()))
    .bind(filter.cursor)
    .bind(filter.limit)
    .bind(filter.key)
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(row_to_swarm).collect()
}

/// Transitions a swarm from `from` to `to`, stamping `ended_at` on `closed`.
pub async fn transition(
    conn: &mut PgConnection,
    id: &SwarmId,
    from: SwarmState,
    to: SwarmState,
) -> Result<bool> {
    let ended = to == SwarmState::Closed;
    let res = sqlx::query!(
        "UPDATE swarms \
         SET state = $3, updated_at = now(), \
             ended_at = CASE WHEN $4 THEN COALESCE(ended_at, now()) ELSE ended_at END \
         WHERE id = $1 AND state = $2",
        id.as_str(),
        from.as_str(),
        to.as_str(),
        ended,
    )
    .execute(conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Opt in at admission under the caller's swarm-close authority.
pub async fn enable_machine_close(conn: &mut PgConnection, id: &SwarmId) -> Result<()> {
    sqlx::query("UPDATE swarms SET close_on_machine_complete = true WHERE id = $1")
        .bind(id.as_str())
        .execute(conn)
        .await?;
    Ok(())
}

/// A fresh wake must retry rather than acquire an idempotency receipt
/// for a completed controller draining its final effects.
pub async fn finishing(conn: &mut PgConnection, id: &SwarmId) -> Result<bool> {
    Ok(sqlx::query_scalar("SELECT s.state <> 'open' OR (s.close_on_machine_complete AND EXISTS (
            SELECT FROM machine_instances m WHERE m.host_kind='swarm' AND m.host_id=s.id AND m.status='completed'))
        FROM swarms s WHERE s.id=$1 FOR SHARE")
        .bind(id.as_str()).fetch_one(conn).await?)
}

/// Claim one completed controller and its host for the normal close path.
/// Never wait behind a pump or close before its outbox finishes, nor before
/// the work it left for a workflow member has its run.
pub async fn claim_completed(conn: &mut PgConnection, after: &str) -> Result<Option<String>> {
    let mut after = after.to_owned();
    loop {
        let claimed: Option<String> = sqlx::query_scalar(
            "SELECT s.id FROM swarms s JOIN machine_instances m ON m.host_kind='swarm' AND m.host_id=s.id
             WHERE s.id > $1 AND s.state='open' AND s.close_on_machine_complete AND m.status='completed'
               AND NOT EXISTS (SELECT FROM machine_effects e WHERE e.instance_id=m.id AND (e.status='pending' OR e.uncertain))
             ORDER BY s.id LIMIT 1 FOR UPDATE OF s,m SKIP LOCKED"
        ).bind(&after).fetch_optional(&mut *conn).await?;
        // Looked at under the lock, which whoever adds an item needs too: the
        // claim itself reads the board as it was before.
        match claimed {
            Some(id) if crate::board_members::delays_completion(conn, &id).await? => after = id,
            claimed => return Ok(claimed),
        }
    }
}

/// Whether the swarm is open, and it stays so until the transaction ends: a
/// close in progress is waited for. Inserting a row that refers to the swarm
/// takes the same lock.
pub async fn stays_open(conn: &mut PgConnection, id: &SwarmId) -> Result<bool> {
    let state: Option<String> =
        sqlx::query_scalar("SELECT state FROM swarms WHERE id = $1 FOR KEY SHARE")
            .bind(id.as_str())
            .fetch_optional(conn)
            .await?;
    Ok(state.as_deref() == Some(SwarmState::Open.as_str()))
}

/// Lists open swarms whose TTL deadline has passed. The TTL of a swarm with a
/// turn that waits for its place is still to be moved.
pub async fn expired_open(conn: &mut PgConnection, now: DateTime<Utc>) -> Result<Vec<SwarmRow>> {
    let rows = sqlx::query(
        "SELECT id, org_id, project, owner, state, ttl_s, expires_at,
                budget_usd, member_turn_budget_usd, settled_spend_usd,
                max_hops, max_members, max_concurrent_sessions, approvers,
                metadata, seq, created_at, updated_at, ended_at, swarm_key
         FROM swarms
         WHERE state = 'open' AND ttl_s > 0 AND expires_at IS NOT NULL AND expires_at <= $1
           AND NOT EXISTS (SELECT FROM leases l JOIN tasks t ON t.id = l.holder_task_id
                           WHERE t.swarm_id = swarms.id AND l.begun_at IS NULL)
         ORDER BY expires_at ASC LIMIT 64",
    )
    .bind(now)
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(row_to_swarm).collect()
}

/// Advisory lock class serializing keyed swarm create/lookup (`b"wkey"`).
const SWARM_KEY_LOCK_CLASS: i32 = 0x776b_6579;

/// Serializes keyed swarm lookup/create/recreate for one `(org, project, owner, key)`
/// scope until the caller's transaction ends (SPEC-0005 Stage 2).
pub async fn lock_key_scope(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    owner: &str,
    key: &str,
) -> Result<()> {
    let scope = format!("{}/{}/{owner}/{key}", org.as_str(), project.as_str());
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(SWARM_KEY_LOCK_CLASS)
        .bind(scope)
        .execute(conn)
        .await?;
    Ok(())
}

/// Finds the active (non-closed) swarm for `(org, project, owner, key)`.
pub async fn find_by_key_active(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    owner: &str,
    key: &str,
) -> Result<Option<SwarmRow>> {
    let row = sqlx::query(
        "SELECT id, org_id, project, owner, state, ttl_s, expires_at,
                budget_usd, member_turn_budget_usd, settled_spend_usd,
                max_hops, max_members, max_concurrent_sessions, approvers,
                metadata, seq, created_at, updated_at, ended_at, swarm_key
         FROM swarms
         WHERE org_id = $1 AND project = $2 AND owner = $3
           AND swarm_key = $4 AND state <> 'closed'
         LIMIT 1",
    )
    .bind(org.as_str())
    .bind(project.as_str())
    .bind(owner)
    .bind(key)
    .fetch_optional(conn)
    .await?;
    row.map(row_to_swarm).transpose()
}

/// Finds the active (non-closed) swarm for `(org, project, key)` across any owner
/// (used by triggers that look up a keyed swarm in the same org/project).
pub async fn find_by_key_active_in_project(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    key: &str,
) -> Result<Option<SwarmRow>> {
    let row = sqlx::query(
        "SELECT id, org_id, project, owner, state, ttl_s, expires_at,
                budget_usd, member_turn_budget_usd, settled_spend_usd,
                max_hops, max_members, max_concurrent_sessions, approvers,
                metadata, seq, created_at, updated_at, ended_at, swarm_key
         FROM swarms
         WHERE org_id = $1 AND project = $2
           AND swarm_key = $3 AND state <> 'closed'
         ORDER BY created_at DESC, id DESC LIMIT 1",
    )
    .bind(org.as_str())
    .bind(project.as_str())
    .bind(key)
    .fetch_optional(conn)
    .await?;
    row.map(row_to_swarm).transpose()
}

/// Finds the most recent swarm (open, closing, or closed) for `(org, project, owner, key)`.
pub async fn find_by_key_latest(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    owner: &str,
    key: &str,
) -> Result<Option<SwarmRow>> {
    let row = sqlx::query(
        "SELECT id, org_id, project, owner, state, ttl_s, expires_at,
                budget_usd, member_turn_budget_usd, settled_spend_usd,
                max_hops, max_members, max_concurrent_sessions, approvers,
                metadata, seq, created_at, updated_at, ended_at, swarm_key
         FROM swarms
         WHERE org_id = $1 AND project = $2 AND owner = $3
           AND swarm_key = $4
         ORDER BY created_at DESC, id DESC LIMIT 1",
    )
    .bind(org.as_str())
    .bind(project.as_str())
    .bind(owner)
    .bind(key)
    .fetch_optional(conn)
    .await?;
    row.map(row_to_swarm).transpose()
}

/// Sum of reserved spend across all active (non-terminal) turns in `swarm`.
pub async fn reserved_spend_usd(conn: &mut PgConnection, swarm: &SwarmId) -> Result<f64> {
    let reserved = sqlx::query_scalar!(
        r#"SELECT COALESCE(SUM(swarm_reserved_usd), 0.0)::double precision AS "reserved!"
           FROM tasks
           WHERE swarm_id = $1
             AND state IN ('pending', 'admitted', 'starting', 'running', 'canceling')"#,
        swarm.as_str()
    )
    .fetch_one(conn)
    .await?;
    Ok(reserved)
}

/// Atomically adds settled spend from a terminal turn to `swarms.settled_spend_usd`.
pub async fn add_settled_spend(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    delta_usd: f64,
) -> Result<()> {
    if delta_usd <= 0.0 || !delta_usd.is_finite() {
        return Ok(());
    }
    sqlx::query!(
        "UPDATE swarms SET settled_spend_usd = settled_spend_usd + $2, updated_at = now() \
         WHERE id = $1",
        swarm.as_str(),
        delta_usd,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Counts hot, unstamped member sessions of `swarm` in `runtime` (`"pod"` or `"molecule"`).
pub async fn count_hot_members_runtime(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    runtime: &str,
) -> Result<i64> {
    let count = sqlx::query_scalar!(
        r#"SELECT count(*) AS "count!"
           FROM sessions
           WHERE swarm_id = $1 AND runtime = $2
             AND state = 'hot' AND evict_requested_at IS NULL"#,
        swarm.as_str(),
        runtime
    )
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Counts non-closed member sessions of `swarm`.
pub async fn count_active_members(conn: &mut PgConnection, swarm: &SwarmId) -> Result<i64> {
    let count = sqlx::query_scalar!(
        r#"SELECT count(*) AS "count!"
           FROM sessions
           WHERE swarm_id = $1 AND state <> 'closed'"#,
        swarm.as_str()
    )
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Lists all member sessions of `swarm` (oldest first).
pub async fn list_members(conn: &mut PgConnection, swarm: &SwarmId) -> Result<Vec<SessionRow>> {
    let ids: Vec<String> = sqlx::query_scalar!(
        "SELECT id FROM sessions WHERE swarm_id = $1 ORDER BY created_at ASC, id ASC",
        swarm.as_str()
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut rows = Vec::with_capacity(ids.len());
    for id in ids {
        let sid = parse_id("session", id)?;
        if let Some(row) = crate::sessions::get(&mut *conn, &sid).await? {
            rows.push(row);
        }
    }
    Ok(rows)
}

/// Finds the active (non-closed) member session with `alias` in `swarm`.
pub async fn find_member_by_alias(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    alias: &str,
) -> Result<Option<SessionRow>> {
    let id: Option<String> = sqlx::query_scalar!(
        "SELECT id FROM sessions \
         WHERE swarm_id = $1 AND swarm_alias = $2 AND state <> 'closed' \
         LIMIT 1",
        swarm.as_str(),
        alias
    )
    .fetch_optional(&mut *conn)
    .await?;
    match id {
        Some(id) => crate::sessions::get(conn, &parse_id("session", id)?).await,
        None => Ok(None),
    }
}

/// Appends one durable event to `swarm_events`, wakes SSE listeners, and
/// optionally enqueues a CloudEvent on `outbox`.
#[allow(clippy::too_many_arguments)]
pub async fn append_event(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    org: &OrgName,
    project: &ProjectName,
    kind: SwarmEventKind,
    actor: &str,
    author_kind: SwarmAuthorKind,
    author_principal: &str,
    payload: Value,
    publish_outbox: bool,
) -> Result<SwarmEventRow> {
    let seq: i64 = sqlx::query_scalar!(
        r#"UPDATE swarms SET seq = seq + 1, updated_at = now()
           WHERE id = $1
           RETURNING seq AS "seq!""#,
        swarm.as_str()
    )
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| StoreError::NotFound {
        entity: "swarm",
        id: swarm.to_string(),
    })?;
    let payload = jsonb::value(&payload)?;
    let row = sqlx::query!(
        "INSERT INTO swarm_events (swarm_id, seq, org_id, kind, actor, author_kind, author_principal, payload) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
         RETURNING swarm_id, seq, org_id, kind, actor, author_kind, author_principal, payload, created_at",
        swarm.as_str(),
        seq,
        org.as_str(),
        kind.as_str(),
        actor,
        author_kind.as_str(),
        author_principal,
        payload.as_ref(),
    )
    .fetch_one(&mut *conn)
    .await?;
    crate::log_wake::notify_work(&mut *conn, &format!("swarm:{swarm}")).await?;
    crate::machines::deliver_swarm_event(
        conn,
        swarm.as_str(),
        org.as_str(),
        kind.as_str(),
        actor,
        author_kind.as_str(),
        &row.payload,
        seq,
    )
    .await?;
    if publish_outbox {
        let ce = CloudEvent::new(
            source(org, project),
            swarm_resource(swarm),
            SWARM_V1,
            seq,
            serde_json::json!({
                "swarm": swarm.as_str(),
                "seq": seq,
                "kind": kind.as_str(),
                "actor": actor,
                "authorKind": author_kind.as_str(),
                "authorPrincipal": author_principal,
                "payload": row.payload,
            }),
        );
        let ce_val = jsonb::encode(&ce)?;
        let subject = swarm_subject(org, project, swarm);
        sqlx::query!(
            "INSERT INTO outbox (org_id, subject, event) VALUES ($1, $2, $3)",
            org.as_str(),
            subject,
            ce_val
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(SwarmEventRow {
        swarm_id: row.swarm_id,
        seq: row.seq,
        org_id: row.org_id,
        kind: parse_enum("swarm event kind", &row.kind)?,
        actor: row.actor,
        author_kind: parse_enum("swarm author kind", &row.author_kind)?,
        author_principal: row.author_principal,
        payload: row.payload,
        created_at: row.created_at,
    })
}

/// Reads events strictly after `after_seq`, oldest first.
pub async fn events_after(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    after_seq: i64,
    limit: i64,
) -> Result<Vec<SwarmEventRow>> {
    let rows = sqlx::query!(
        "SELECT swarm_id, seq, org_id, kind, actor, author_kind, author_principal, payload, created_at \
         FROM swarm_events \
         WHERE swarm_id = $1 AND seq > $2 \
         ORDER BY seq ASC LIMIT $3",
        swarm.as_str(),
        after_seq,
        limit
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(SwarmEventRow {
                swarm_id: row.swarm_id,
                seq: row.seq,
                org_id: row.org_id,
                kind: parse_enum("swarm event kind", &row.kind)?,
                actor: row.actor,
                author_kind: parse_enum("swarm author kind", &row.author_kind)?,
                author_principal: row.author_principal,
                payload: row.payload,
                created_at: row.created_at,
            })
        })
        .collect()
}

/// Reads the most recent `limit` events, returned oldest first.
pub async fn recent_events(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    limit: i64,
) -> Result<Vec<SwarmEventRow>> {
    let rows = sqlx::query!(
        "SELECT swarm_id, seq, org_id, kind, actor, author_kind, author_principal, payload, created_at \
         FROM ( \
             SELECT swarm_id, seq, org_id, kind, actor, author_kind, author_principal, payload, created_at \
             FROM swarm_events \
             WHERE swarm_id = $1 \
             ORDER BY seq DESC LIMIT $2 \
         ) sub \
         ORDER BY seq ASC",
        swarm.as_str(),
        limit
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(SwarmEventRow {
                swarm_id: row.swarm_id,
                seq: row.seq,
                org_id: row.org_id,
                kind: parse_enum("swarm event kind", &row.kind)?,
                actor: row.actor,
                author_kind: parse_enum("swarm author kind", &row.author_kind)?,
                author_principal: row.author_principal,
                payload: row.payload,
                created_at: row.created_at,
            })
        })
        .collect()
}

/// Reads `swarm.message` events after `after_seq`, optionally filtered by sender alias.
pub async fn messages(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    after_seq: i64,
    from: Option<&str>,
    limit: i64,
) -> Result<Vec<SwarmEventRow>> {
    let rows = sqlx::query!(
        "SELECT swarm_id, seq, org_id, kind, actor, author_kind, author_principal, payload, created_at \
         FROM swarm_events \
         WHERE swarm_id = $1 AND kind = 'swarm.message' AND seq > $2 \
           AND ($3::text IS NULL OR actor = $3) \
         ORDER BY seq ASC LIMIT $4",
        swarm.as_str(),
        after_seq,
        from,
        limit
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(SwarmEventRow {
                swarm_id: row.swarm_id,
                seq: row.seq,
                org_id: row.org_id,
                kind: parse_enum("swarm event kind", &row.kind)?,
                actor: row.actor,
                author_kind: parse_enum("swarm author kind", &row.author_kind)?,
                author_principal: row.author_principal,
                payload: row.payload,
                created_at: row.created_at,
            })
        })
        .collect()
}

/// Last event relevant to idle detection. Handing off ownership does
/// not interrupt an idle interval, even across several continuations.
pub async fn last_event_kind(
    conn: &mut PgConnection,
    swarm: &SwarmId,
) -> Result<Option<SwarmEventKind>> {
    let kind: Option<String> = sqlx::query_scalar!(
        "SELECT kind FROM swarm_events WHERE swarm_id = $1
           AND (kind <> 'swarm.state' OR payload->>'action' IS DISTINCT FROM 'ownershipTransferred')
           ORDER BY seq DESC LIMIT 1",
        swarm.as_str()
    )
    .fetch_optional(conn)
    .await?;
    kind.map(|k| parse_enum("swarm event kind", &k)).transpose()
}

fn board_row(row: &PgRow) -> Result<SwarmItemRow> {
    Ok(SwarmItemRow {
        id: row.try_get("id")?,
        swarm_id: row.try_get("swarm_id")?,
        org_id: row.try_get("org_id")?,
        title: row.try_get("title")?,
        description: row.try_get("description")?,
        status: parse_enum("swarm item status", row.try_get("status")?)?,
        assignee: row.try_get("assignee")?,
        lease_expires_at: row.try_get("lease_expires_at")?,
        created_by: row.try_get("created_by")?,
        blocked_by: row.try_get("blocked_by")?,
        wake_on_unblock: row.try_get("wake_on_unblock")?,
        result: row.try_get("result")?,
        metadata: row.try_get("metadata")?,
        version: row.try_get("version")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        input: row.try_get("input")?,
        result_schema: row.try_get("result_schema")?,
        failure: row.try_get("failure")?,
        cancel_reason: row.try_get("cancel_reason")?,
        completion: row.try_get("completion")?,
        accepted_by: row.try_get("accepted_by")?,
        accepted_at: row.try_get("accepted_at")?,
        item_key: row.try_get("item_key")?,
        item_group: row.try_get("item_group")?,
    })
}
/// Inserts a new work item into `swarm_items`.
pub async fn insert_item(conn: &mut PgConnection, item: &NewSwarmItem) -> Result<SwarmItemRow> {
    let row = sqlx::query("INSERT INTO board_items (id, swarm_id, org_id, title, description, status, assignee, \
         created_by, blocked_by, wake_on_unblock, metadata, input, result_schema, item_key, item_group) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15) \
         RETURNING id, swarm_id, org_id, title, description, status, assignee, lease_expires_at, \
                   created_by, blocked_by, wake_on_unblock, input, result_schema, failure, cancel_reason, completion, accepted_by, accepted_at, result, metadata, version, created_at, updated_at, item_key, item_group").bind(item.id.as_str()).bind(item.swarm_id.as_str()).bind(item.org.as_str()).bind(jsonb::text(&item.title).as_ref()).bind(jsonb::text(&item.description).as_ref()).bind(item.status.as_str()).bind(&item.assignee).bind(&item.created_by).bind(&item.blocked_by).bind(item.wake_on_unblock).bind(jsonb::value(&item.metadata)?.as_ref()).bind(jsonb::value_opt(item.input.as_ref())?.as_deref()).bind(jsonb::value_opt(item.result_schema.as_ref())?.as_deref()).bind(&item.item_key).bind(&item.item_group)
    .fetch_one(conn)
    .await?;
    board_row(&row)
}

/// The ids of `swarm`'s items with these keys, by key.
pub async fn items_by_key(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    keys: &[String],
) -> Result<std::collections::BTreeMap<String, String>> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT item_key, id FROM board_items WHERE swarm_id = $1 AND item_key = ANY($2)",
    )
    .bind(swarm.as_str())
    .bind(keys)
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().collect())
}

/// Reads one work item in `swarm`.
pub async fn get_item(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    id: &SwarmItemId,
) -> Result<Option<SwarmItemRow>> {
    let row = sqlx::query("SELECT id, swarm_id, org_id, title, description, status, assignee, lease_expires_at, \
                created_by, blocked_by, wake_on_unblock, input, result_schema, failure, cancel_reason, completion, accepted_by, accepted_at, result, metadata, version, created_at, updated_at, item_key, item_group \
         FROM board_items WHERE swarm_id = $1 AND id = $2").bind(swarm.as_str()).bind(id.as_str())
    .fetch_optional(conn)
    .await?;
    row.map(|row| board_row(&row)).transpose()
}

/// Lists work items in `swarm`, optionally filtered by `status` and/or `assignee`.
pub async fn list_items(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    status: Option<SwarmItemStatus>,
    assignee: Option<&str>,
) -> Result<Vec<SwarmItemRow>> {
    let rows = sqlx::query("SELECT id, swarm_id, org_id, title, description, status, assignee, lease_expires_at, \
                created_by, blocked_by, wake_on_unblock, input, result_schema, failure, cancel_reason, completion, accepted_by, accepted_at, result, metadata, version, created_at, updated_at, item_key, item_group \
         FROM board_items \
         WHERE swarm_id = $1 \
           AND ($2::text IS NULL OR status = $2) \
           AND ($3::text IS NULL OR assignee = $3) \
         ORDER BY created_at ASC, id ASC").bind(swarm.as_str()).bind(status.map(|s| s.as_str())).bind(assignee)
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| board_row(&row)).collect()
}

/// Which of a swarm's work items [`list_item_summaries`] returns; the default
/// matches all.
#[derive(Clone, Debug, Default)]
pub struct ItemFilter {
    /// Items in this status.
    pub status: Option<SwarmItemStatus>,
    /// Items assigned to this member alias.
    pub assignee: Option<String>,
    /// Items of this group.
    pub group: Option<String>,
    /// Items whose key starts with this text.
    pub key_prefix: Option<String>,
}

/// What a list shows of one work item; [`get_item`] reads the rest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ItemSummaryRow {
    /// Item id.
    pub id: String,
    /// Key, unique in the swarm.
    pub key: Option<String>,
    /// Group behind one barrier.
    pub group: Option<String>,
    /// Title.
    pub title: String,
    /// Status.
    pub status: SwarmItemStatus,
    /// Assigned member alias.
    pub assignee: Option<String>,
    /// Creation time.
    pub created_at: DateTime<Utc>,
}

/// Lists at most `limit` work items matching `filter`, newest first, that
/// follow the item `after`. `after` must be an item of `swarm`, whether or not
/// it matches; an unknown one yields no rows.
pub async fn list_item_summaries(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    filter: &ItemFilter,
    after: Option<&SwarmItemId>,
    limit: i64,
) -> Result<Vec<ItemSummaryRow>> {
    let rows = sqlx::query(
        "SELECT id, item_key, item_group, title, status, assignee, created_at
         FROM board_items
         WHERE swarm_id = $1
           AND ($2::text IS NULL OR status = $2)
           AND ($3::text IS NULL OR assignee = $3)
           AND ($4::text IS NULL OR item_group = $4)
           AND ($5::text IS NULL OR starts_with(item_key, $5))
           AND ($6::text IS NULL OR (created_at, id) <
                (SELECT created_at, id FROM board_items WHERE swarm_id = $1 AND id = $6))
         ORDER BY created_at DESC, id DESC LIMIT $7",
    )
    .bind(swarm.as_str())
    .bind(filter.status.map(|s| s.as_str()))
    .bind(filter.assignee.as_deref())
    .bind(filter.group.as_deref())
    .bind(filter.key_prefix.as_deref())
    .bind(after.map(SwarmItemId::as_str))
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(ItemSummaryRow {
                id: row.try_get("id")?,
                key: row.try_get("item_key")?,
                group: row.try_get("item_group")?,
                title: row.try_get("title")?,
                status: parse_enum("swarm item status", row.try_get("status")?)?,
                assignee: row.try_get("assignee")?,
                created_at: row.try_get("created_at")?,
            })
        })
        .collect()
}

/// Optimistically updates one work item when its current `version == expected_version`.
/// Returns `Ok(None)` when the version did not match (stale CAS).
pub async fn patch_item_cas(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    id: &SwarmItemId,
    expected_version: i64,
    patch: &PatchSwarmItem,
) -> Result<Option<SwarmItemRow>> {
    let set_assignee = patch.assignee.is_some();
    let assignee_val = patch.assignee.as_ref().and_then(|o| o.as_deref());
    let set_lease = patch.lease_expires_at.is_some();
    let lease_val = patch.lease_expires_at.flatten();
    let set_result = patch.result.is_some();
    let result_val = patch.result.as_ref().and_then(|o| o.as_ref());
    let row = sqlx::query("UPDATE board_items SET \
            title = COALESCE($4, title), \
            description = COALESCE($5, description), \
            steer_pending = CASE WHEN status = 'cancel_requested' THEN false ELSE steer_pending END, \
            status = COALESCE($6, status), \
            assignee = CASE WHEN $7 THEN $8 ELSE assignee END, \
            lease_expires_at = CASE WHEN $9 THEN $10 ELSE lease_expires_at END, \
            blocked_by = COALESCE($11, blocked_by), \
            wake_on_unblock = COALESCE($12, wake_on_unblock), \
            result = CASE WHEN $13 THEN $14 ELSE result END, \
            metadata = COALESCE($15, metadata), \
            version = version + 1, \
            updated_at = now() \
         WHERE swarm_id = $1 AND id = $2 AND version = $3 \
         RETURNING id, swarm_id, org_id, title, description, status, assignee, lease_expires_at, \
                   created_by, blocked_by, wake_on_unblock, input, result_schema, failure, cancel_reason, completion, accepted_by, accepted_at, result, metadata, version, created_at, updated_at, item_key, item_group").bind(swarm.as_str()).bind(id.as_str()).bind(expected_version).bind(jsonb::text_opt(patch.title.as_deref()).as_deref()).bind(jsonb::text_opt(patch.description.as_deref()).as_deref()).bind(patch.status.map(|s| s.as_str())).bind(set_assignee).bind(assignee_val).bind(set_lease).bind(lease_val).bind(patch.blocked_by.as_deref()).bind(patch.wake_on_unblock).bind(set_result).bind(jsonb::value_opt(result_val)?.as_deref()).bind(jsonb::value_opt(patch.metadata.as_ref())?.as_deref())
    .fetch_optional(conn)
    .await?;
    row.map(|row| board_row(&row)).transpose()
}

/// Releases any `in_progress` items leased by `alias` back to `open` (clearing
/// assignee and lease) when that member session is removed/closed.
pub async fn release_member_leases(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    alias: &str,
) -> Result<Vec<SwarmItemRow>> {
    let rows = sqlx::query("UPDATE board_items SET \
            status = 'open', \
            assignee = NULL, \
            lease_expires_at = NULL, \
            version = version + 1, \
            updated_at = now() \
         WHERE swarm_id = $1 AND status = 'in_progress' AND assignee = $2 \
         RETURNING id, swarm_id, org_id, title, description, status, assignee, lease_expires_at, \
                   created_by, blocked_by, wake_on_unblock, input, result_schema, failure, cancel_reason, completion, accepted_by, accepted_at, result, metadata, version, created_at, updated_at, item_key, item_group").bind(swarm.as_str()).bind(alias)
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| board_row(&row)).collect()
}

/// Lists non-terminal items in `swarm` whose `blocked_by` contains `blocker_id`.
pub async fn dependents_of(
    conn: &mut PgConnection,
    swarm: &SwarmId,
    blocker_id: &str,
) -> Result<Vec<SwarmItemRow>> {
    let rows = sqlx::query("SELECT id, swarm_id, org_id, title, description, status, assignee, lease_expires_at, \
                created_by, blocked_by, wake_on_unblock, input, result_schema, failure, cancel_reason, completion, accepted_by, accepted_at, result, metadata, version, created_at, updated_at, item_key, item_group \
         FROM board_items \
         WHERE swarm_id = $1 AND $2::text = ANY(blocked_by) \
           AND status NOT IN ('done','failed','canceled') \
         ORDER BY created_at ASC, id ASC").bind(swarm.as_str()).bind(blocker_id)
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| board_row(&row)).collect()
}

/// Reads `(id, blocked_by, status)` for all items in `swarm` (used for cycle
/// validation and unblock checks inside the swarm lock transaction).
pub async fn all_item_edges(
    conn: &mut PgConnection,
    swarm: &SwarmId,
) -> Result<Vec<(String, Vec<String>, SwarmItemStatus)>> {
    let rows = sqlx::query!(
        "SELECT id, blocked_by, status FROM swarm_items WHERE swarm_id = $1",
        swarm.as_str()
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok((
                row.id,
                row.blocked_by,
                parse_enum("swarm item status", &row.status)?,
            ))
        })
        .collect()
}

/// Whether `swarm` is currently quiescent:
/// - zero active (non-terminal) turns
/// - zero pending/claimed deliveries across its member sessions
/// - zero open approvals
/// - zero `in_progress` items
pub async fn is_quiescent(conn: &mut PgConnection, swarm: &SwarmId) -> Result<bool> {
    let quiescent = sqlx::query_scalar!(
        r#"SELECT (
               NOT EXISTS (
                   SELECT 1 FROM tasks
                   WHERE swarm_id = $1
                     AND state IN ('pending', 'admitted', 'starting', 'running', 'canceling')
               )
               AND NOT EXISTS (
                   SELECT 1 FROM session_job_deliveries d
                   JOIN sessions s ON s.id = d.session_id
                   WHERE s.swarm_id = $1
                     AND d.state IN ('pending', 'claimed')
               )
               AND NOT EXISTS (
                   SELECT 1 FROM approvals
                   WHERE swarm_id = $1 AND state = 'open'
               )
               AND NOT EXISTS (
                   SELECT 1 FROM swarm_items
                   WHERE swarm_id = $1 AND status = 'in_progress'
                     AND (lease_expires_at IS NULL OR lease_expires_at > now())
               )
           ) AS "quiescent!""#,
        swarm.as_str()
    )
    .fetch_one(conn)
    .await?;
    Ok(quiescent)
}
