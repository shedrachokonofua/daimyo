//! Durable runtime event subscriptions, commit-before-advance delivery ledger,
//! keyed observation findings, and shared upstream reader checkpoints.
//!
//! Uses runtime `sqlx::query` / `query_as` calls so offline builds remain safe
//! without live PostgreSQL `.sqlx` regeneration.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{FromRow, PgConnection, Row};

use crate::error::{Result, StoreError};

/// Durable runtime subscription row (`event_subscriptions`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct EventSubscriptionRow {
    /// Subscription ULID.
    pub id: String,
    /// Owning organization.
    pub org_id: String,
    /// Owning project.
    pub project: String,
    /// Stable caller-chosen name within `(org, project, owner, target)`.
    pub name: String,
    /// Owner principal subject (never substituted with a service identity).
    pub owner_sub: String,
    /// Serialized owner `Principal` JSON used to authorize source reads & deliveries.
    pub owner_principal: Value,
    /// Subject that created or last replaced this subscription.
    pub created_by: String,
    /// Fencing generation; bumped on pause/resume/delete and any configuration change.
    pub generation: i64,
    /// Configuration revision; used for optimistic concurrency (`expectedRevision`).
    pub revision: i64,
    /// Destination kind (`agent_operation`, `session`, `swarm`, `workflow`, etc.).
    pub target_kind: String,
    /// Destination JSON details.
    pub target_ref: Value,
    /// Canonical key derived from `target_ref` for uniqueness.
    pub target_ref_key: String,
    /// Serialized `TriggerSource` JSON.
    pub source: Value,
    /// Reader-sharing key grouping subscribers with equivalent authority/source/visibility/replay.
    pub reader_key: String,
    /// Optional CEL filter over `event`, `data`, `input`.
    pub filter: Option<String>,
    /// Optional CEL input projection expression.
    pub input_expr: Option<String>,
    /// Optional serialized `HeartbeatPolicy` JSON.
    pub policy: Option<Value>,
    /// Status (`active`, `paused`, `degraded`, `expired`, `deleted`).
    pub status: String,
    /// Explicit degraded reason (partial read, revoked grant, cursor expiry, timeout, etc.).
    pub degraded_reason: Option<String>,
    /// Hard lifetime deadline; never silently renewed.
    pub expires_at: Option<DateTime<Utc>>,
    /// Timestamp when paused.
    pub paused_at: Option<DateTime<Utc>>,
    /// Timestamp when deleted (row retained for audit history).
    pub deleted_at: Option<DateTime<Utc>>,
    /// Opaque resume cursor (committed only after deliveries/dispositions persist).
    pub cursor: Option<String>,
    /// Whether the initial checkpoint/reconciliation snapshot completed.
    pub checkpoint_established: bool,
    /// Last complete sample baseline for `ObservedRead` sources.
    pub baseline: Option<Value>,
    /// Last successful source read or delivery.
    pub last_success_at: Option<DateTime<Utc>>,
    /// Last time a **complete** reconciliation snapshot succeeded.
    pub last_reconciled_at: Option<DateTime<Utc>>,
    /// Last time an occurrence actually triggered a delivery/wake (used for cooldown).
    pub last_delivered_at: Option<DateTime<Utc>>,
    /// Last attempted check.
    pub last_attempt_at: Option<DateTime<Utc>>,
    /// Next scheduled check timestamp.
    pub next_check_at: Option<DateTime<Utc>>,
    /// Last qualifying forward-progress occurrence timestamp.
    pub last_progress_at: Option<DateTime<Utc>>,
    /// Explicit inactivity state machine (`idle`, `armed`, `escalated`, `terminal`).
    pub inactivity_state: String,
    /// Next inactivity escalation deadline (evaluated only when `inactivity_state = 'armed'`).
    pub inactivity_deadline_at: Option<DateTime<Utc>>,
    /// Incident key for the currently escalated stall (prevents duplicate alerts per incident).
    pub active_incident_key: Option<String>,
    /// Last recorded disposition string.
    pub last_disposition: Option<String>,
    /// Last failure detail (bounded, secret-free).
    pub last_error: Option<String>,
    /// Observed event-to-delivery lag in milliseconds.
    pub lag_ms: Option<i64>,
    /// Monotonic sample counter for observed-read change IDs (prevents A->B->A->B dedup).
    pub sample_seq: i64,
    /// Cumulative upstream reads performed.
    pub reads_count: i64,
    /// Cumulative suppressed occurrences.
    pub suppressions_count: i64,
    /// Cumulative delivered occurrences.
    pub deliveries_count: i64,
    /// Cumulative escalations emitted.
    pub escalations_count: i64,
    /// Cumulative model turns admitted.
    pub turns_admitted: i64,
    /// Cumulative failures recorded.
    pub failures_count: i64,
    /// Optional agent whose grant scope/limit this workload subscription consumes.
    pub bound_agent: Option<String>,
    /// Optional task whose lifetime bounds this workload subscription.
    pub bound_task_id: Option<String>,
    /// Monotonic lease token incremented on every `claim_due`.
    pub lease_token: i64,
    /// Lease expiry for in-flight evaluation.
    pub in_flight_until: Option<DateTime<Utc>>,
    /// Generation held by the currently leased evaluation.
    pub in_flight_generation: Option<i64>,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Last modification timestamp.
    pub updated_at: DateTime<Utc>,
}

/// Input parameters for creating or replacing a runtime subscription.
#[derive(Clone, Debug)]
pub struct UpsertEventSubscription<'a> {
    /// ULID used only when inserting a new subscription.
    pub id: &'a str,
    /// Owning org.
    pub org_id: &'a str,
    /// Owning project.
    pub project: &'a str,
    /// Stable name.
    pub name: &'a str,
    /// Owner subject string.
    pub owner_sub: &'a str,
    /// Owner principal JSON.
    pub owner_principal: &'a Value,
    /// Caller subject string.
    pub created_by: &'a str,
    /// Destination kind string.
    pub target_kind: &'a str,
    /// Destination reference JSON.
    pub target_ref: &'a Value,
    /// Canonical destination key.
    pub target_ref_key: &'a str,
    /// Serialized `TriggerSource`.
    pub source: &'a Value,
    /// Reader-sharing hash key.
    pub reader_key: &'a str,
    /// Optional CEL filter.
    pub filter: Option<&'a str>,
    /// Optional CEL input projection.
    pub input_expr: Option<&'a str>,
    /// Optional serialized `HeartbeatPolicy`.
    pub policy: Option<&'a Value>,
    /// Optional expiry deadline.
    pub expires_at: Option<DateTime<Utc>>,
    /// Initial `next_check_at`.
    pub next_check_at: Option<DateTime<Utc>>,
    /// Optional optimistic-concurrency expected revision.
    pub expected_revision: Option<i64>,
    /// Optional granting/owning agent for per-agent workload limits.
    pub bound_agent: Option<&'a str>,
    /// Optional task whose terminal transition expires this subscription.
    pub bound_task_id: Option<&'a str>,
    /// Limit on live (non-deleted, non-expired) subscriptions per `(org_id, owner_sub)`.
    pub max_per_owner: i64,
    /// Optional limit on live subscriptions per `(org_id, bound_agent)`.
    pub max_per_agent: Option<i64>,
}

/// Result of [`upsert`].
#[derive(Clone, Debug)]
pub enum UpsertResult {
    /// Inserted or updated row, plus whether this was newly created.
    Saved {
        /// The stored row.
        row: Box<EventSubscriptionRow>,
        /// `true` when inserted; `false` when replaced.
        created: bool,
    },
    /// Rejected because `expected_revision` did not match the stored revision.
    RevisionConflict {
        /// Current stored revision.
        actual: i64,
    },
    /// Rejected because the owner or agent reached its active subscription limit.
    LimitReached,
}

macro_rules! sub_cols {
    () => {
        "id, org_id, project, name, owner_sub, owner_principal, created_by, \
         generation, revision, target_kind, target_ref, target_ref_key, source, reader_key, \
         filter, input_expr, policy, status, degraded_reason, expires_at, paused_at, deleted_at, \
         cursor, checkpoint_established, baseline, last_success_at, last_reconciled_at, \
         last_delivered_at, last_attempt_at, next_check_at, last_progress_at, inactivity_state, \
         inactivity_deadline_at, active_incident_key, last_disposition, last_error, lag_ms, \
         sample_seq, reads_count, suppressions_count, deliveries_count, escalations_count, \
         turns_admitted, failures_count, bound_agent, bound_task_id, lease_token, \
         in_flight_until, in_flight_generation, created_at, updated_at"
    };
}

macro_rules! sub_cols_s {
    () => {
        "s.id, s.org_id, s.project, s.name, s.owner_sub, s.owner_principal, s.created_by, \
         s.generation, s.revision, s.target_kind, s.target_ref, s.target_ref_key, s.source, s.reader_key, \
         s.filter, s.input_expr, s.policy, s.status, s.degraded_reason, s.expires_at, s.paused_at, s.deleted_at, \
         s.cursor, s.checkpoint_established, s.baseline, s.last_success_at, s.last_reconciled_at, \
         s.last_delivered_at, s.last_attempt_at, s.next_check_at, s.last_progress_at, s.inactivity_state, \
         s.inactivity_deadline_at, s.active_incident_key, s.last_disposition, s.last_error, s.lag_ms, \
         s.sample_seq, s.reads_count, s.suppressions_count, s.deliveries_count, s.escalations_count, \
         s.turns_admitted, s.failures_count, s.bound_agent, s.bound_task_id, s.lease_token, \
         s.in_flight_until, s.in_flight_generation, s.created_at, s.updated_at"
    };
}

/// Creates or replaces a runtime subscription by stable identity.
///
/// - Serializes per-owner / per-agent creation via transaction advisory locks so
///   concurrent callers cannot exceed limits.
/// - Bumps `generation` on **any** configuration change (fencing in-flight work).
/// - Resets checkpoint/baseline when source identity or authority changes, and
///   resets inactivity state when `policy` changes.
/// - Carries forward cumulative usage counters from the most recent deleted row
///   with the same identity so delete/recreate cannot reset budgets.
pub async fn upsert(
    conn: &mut PgConnection,
    input: &UpsertEventSubscription<'_>,
) -> Result<UpsertResult> {
    let lock_key = format!("evsub:{}:{}", input.org_id, input.owner_sub);
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(&lock_key)
        .execute(&mut *conn)
        .await?;
    if let Some(agent) = input.bound_agent {
        let agent_lock = format!("evsub-agent:{}:{agent}", input.org_id);
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(&agent_lock)
            .execute(&mut *conn)
            .await?;
    }

    // For machine-target subscriptions, `(org, project, target_kind, instance_id, name)`
    // identifies a single slot regardless of which owner wrote it last so replacing
    // a machine trigger as another authorized caller never leaves two active rows (M-1).
    let is_machine = matches!(input.target_kind, "session_machine" | "swarm_machine");
    if is_machine {
        sqlx::query(
            "UPDATE event_subscriptions \
             SET status = 'deleted', deleted_at = now(), generation = generation + 1, \
                 in_flight_until = NULL, in_flight_generation = NULL, \
                 next_check_at = NULL, inactivity_deadline_at = NULL, updated_at = now() \
             WHERE org_id = $1 AND project = $2 AND target_kind = $3 \
               AND target_ref_key = $4 AND name = $5 AND owner_sub <> $6 \
               AND status <> 'deleted'",
        )
        .bind(input.org_id)
        .bind(input.project)
        .bind(input.target_kind)
        .bind(input.target_ref_key)
        .bind(input.name)
        .bind(input.owner_sub)
        .execute(&mut *conn)
        .await?;
    }

    let existing: Option<EventSubscriptionRow> = sqlx::query_as(concat!(
        "SELECT ",
        sub_cols!(),
        " FROM event_subscriptions \
         WHERE org_id = $1 AND project = $2 AND owner_sub = $3 \
           AND target_kind = $4 AND target_ref_key = $5 AND name = $6 \
           AND status <> 'deleted' \
         FOR UPDATE"
    ))
    .bind(input.org_id)
    .bind(input.project)
    .bind(input.owner_sub)
    .bind(input.target_kind)
    .bind(input.target_ref_key)
    .bind(input.name)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(current) = existing {
        if let Some(expected) = input.expected_revision
            && current.revision != expected
        {
            return Ok(UpsertResult::RevisionConflict {
                actual: current.revision,
            });
        }
        let reviving_expired =
            current.status == "expired" || current.expires_at.is_some_and(|exp| exp <= Utc::now());
        if reviving_expired {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM event_subscriptions \
                 WHERE org_id = $1 AND owner_sub = $2 \
                   AND status IN ('active','degraded','paused') \
                   AND (expires_at IS NULL OR expires_at > now())",
            )
            .bind(input.org_id)
            .bind(input.owner_sub)
            .fetch_one(&mut *conn)
            .await?;
            if count >= input.max_per_owner {
                return Ok(UpsertResult::LimitReached);
            }
        }
        let identity_changed = current.source != *input.source
            || current.reader_key != input.reader_key
            || current.owner_principal != *input.owner_principal
            || current.target_ref != *input.target_ref;
        let policy_changed = current.policy.as_ref() != input.policy;
        let config_changed = identity_changed
            || policy_changed
            || current.filter.as_deref() != input.filter
            || current.input_expr.as_deref() != input.input_expr
            || current.expires_at != input.expires_at
            || current.bound_agent.as_deref() != input.bound_agent
            || current.bound_task_id.as_deref() != input.bound_task_id;
        let next_generation = if config_changed {
            current.generation + 1
        } else {
            current.generation
        };
        let next_revision = current.revision + 1;
        let reset_checkpoint = identity_changed;
        let reset_inactivity = identity_changed || policy_changed;
        let row: EventSubscriptionRow = sqlx::query_as(concat!(
            "UPDATE event_subscriptions \
             SET owner_principal = $2, created_by = $3, generation = $4, revision = $5, \
                 target_ref = $6, source = $7, reader_key = $8, filter = $9, input_expr = $10, \
                 policy = $11, expires_at = $12, next_check_at = $13, \
                 bound_agent = $14, bound_task_id = $15, \
                 cursor = CASE WHEN $16 THEN NULL ELSE cursor END, \
                 checkpoint_established = CASE WHEN $16 THEN false ELSE checkpoint_established END, \
                 baseline = CASE WHEN $16 THEN NULL ELSE baseline END, \
                 last_reconciled_at = CASE WHEN $16 THEN NULL ELSE last_reconciled_at END, \
                 inactivity_state = CASE WHEN $17 THEN 'idle' ELSE inactivity_state END, \
                 inactivity_deadline_at = CASE WHEN $17 THEN NULL ELSE inactivity_deadline_at END, \
                 active_incident_key = CASE WHEN $17 THEN NULL ELSE active_incident_key END, \
                 in_flight_until = CASE WHEN $18 THEN NULL ELSE in_flight_until END, \
                 in_flight_generation = CASE WHEN $18 THEN NULL ELSE in_flight_generation END, \
                 status = CASE WHEN status = 'paused' THEN 'paused' ELSE 'active' END, \
                 degraded_reason = NULL, updated_at = now() \
             WHERE id = $1 \
             RETURNING ",
            sub_cols!()
        ))
        .bind(&current.id)
        .bind(input.owner_principal)
        .bind(input.created_by)
        .bind(next_generation)
        .bind(next_revision)
        .bind(input.target_ref)
        .bind(input.source)
        .bind(input.reader_key)
        .bind(input.filter)
        .bind(input.input_expr)
        .bind(input.policy)
        .bind(input.expires_at)
        .bind(input.next_check_at)
        .bind(input.bound_agent)
        .bind(input.bound_task_id)
        .bind(reset_checkpoint)
        .bind(reset_inactivity)
        .bind(config_changed)
        .fetch_one(&mut *conn)
        .await?;
        return Ok(UpsertResult::Saved {
            row: Box::new(row),
            created: false,
        });
    }

    if input.expected_revision.is_some_and(|rev| rev != 0) {
        return Ok(UpsertResult::RevisionConflict { actual: 0 });
    }

    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM event_subscriptions \
         WHERE org_id = $1 AND owner_sub = $2 \
           AND status IN ('active','degraded','paused') \
           AND (expires_at IS NULL OR expires_at > now())",
    )
    .bind(input.org_id)
    .bind(input.owner_sub)
    .fetch_one(&mut *conn)
    .await?;
    if count >= input.max_per_owner {
        return Ok(UpsertResult::LimitReached);
    }

    if let (Some(agent), Some(limit)) = (input.bound_agent, input.max_per_agent) {
        let agent_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM event_subscriptions \
             WHERE org_id = $1 AND bound_agent = $2 \
               AND status IN ('active','degraded','paused') \
               AND (expires_at IS NULL OR expires_at > now())",
        )
        .bind(input.org_id)
        .bind(agent)
        .fetch_one(&mut *conn)
        .await?;
        if agent_count >= limit {
            return Ok(UpsertResult::LimitReached);
        }
    }

    // Carry forward prior cumulative usage on recreate after delete so budgets cannot reset.
    let prior_usage: Option<(i64, i64, i64)> = sqlx::query_as(
        "SELECT reads_count, escalations_count, turns_admitted \
         FROM event_subscriptions \
         WHERE org_id = $1 AND project = $2 AND owner_sub = $3 \
           AND target_kind = $4 AND target_ref_key = $5 AND name = $6 \
           AND status = 'deleted' \
         ORDER BY deleted_at DESC NULLS LAST, id DESC LIMIT 1",
    )
    .bind(input.org_id)
    .bind(input.project)
    .bind(input.owner_sub)
    .bind(input.target_kind)
    .bind(input.target_ref_key)
    .bind(input.name)
    .fetch_optional(&mut *conn)
    .await?;
    let (reads_carry, esc_carry, turns_carry) = prior_usage.unwrap_or((0, 0, 0));

    let row: EventSubscriptionRow = sqlx::query_as(concat!(
        "INSERT INTO event_subscriptions ( \
            id, org_id, project, name, owner_sub, owner_principal, created_by, \
            target_kind, target_ref, target_ref_key, source, reader_key, filter, \
            input_expr, policy, expires_at, next_check_at, bound_agent, bound_task_id, \
            reads_count, escalations_count, turns_admitted \
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22) \
         RETURNING ",
        sub_cols!()
    ))
    .bind(input.id)
    .bind(input.org_id)
    .bind(input.project)
    .bind(input.name)
    .bind(input.owner_sub)
    .bind(input.owner_principal)
    .bind(input.created_by)
    .bind(input.target_kind)
    .bind(input.target_ref)
    .bind(input.target_ref_key)
    .bind(input.source)
    .bind(input.reader_key)
    .bind(input.filter)
    .bind(input.input_expr)
    .bind(input.policy)
    .bind(input.expires_at)
    .bind(input.next_check_at)
    .bind(input.bound_agent)
    .bind(input.bound_task_id)
    .bind(reads_carry)
    .bind(esc_carry)
    .bind(turns_carry)
    .fetch_one(&mut *conn)
    .await?;
    Ok(UpsertResult::Saved {
        row: Box::new(row),
        created: true,
    })
}

/// Fetches one subscription by ID (including deleted rows for audit inspection).
pub async fn get(conn: &mut PgConnection, id: &str) -> Result<Option<EventSubscriptionRow>> {
    Ok(sqlx::query_as(concat!(
        "SELECT ",
        sub_cols!(),
        " FROM event_subscriptions WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(conn)
    .await?)
}

/// Fetches the live subscription backing a machine trigger `(instance_id, name)`.
pub async fn get_by_machine_trigger(
    conn: &mut PgConnection,
    instance_id: &str,
    name: &str,
) -> Result<Option<EventSubscriptionRow>> {
    Ok(sqlx::query_as(concat!(
        "SELECT ",
        sub_cols!(),
        " FROM event_subscriptions \
         WHERE target_kind IN ('session_machine', 'swarm_machine') \
           AND target_ref->>'instanceId' = $1 AND name = $2 AND status <> 'deleted' \
         ORDER BY updated_at DESC LIMIT 1"
    ))
    .bind(instance_id)
    .bind(name)
    .fetch_optional(conn)
    .await?)
}

/// Lists non-deleted subscriptions in `org_id` (optionally scoped to `owner_sub`).
pub async fn list(
    conn: &mut PgConnection,
    org_id: &str,
    owner_sub: Option<&str>,
    include_deleted: bool,
) -> Result<Vec<EventSubscriptionRow>> {
    Ok(sqlx::query_as(concat!(
        "SELECT ",
        sub_cols!(),
        " FROM event_subscriptions \
         WHERE org_id = $1 \
           AND ($2::text IS NULL OR owner_sub = $2) \
           AND ($3 OR status <> 'deleted') \
         ORDER BY created_at DESC, id DESC LIMIT 500"
    ))
    .bind(org_id)
    .bind(owner_sub)
    .bind(include_deleted)
    .fetch_all(conn)
    .await?)
}

/// Pauses a subscription, preserving its checkpoint and bumping `generation`
/// to fence any in-flight work.
pub async fn pause(conn: &mut PgConnection, id: &str) -> Result<Option<EventSubscriptionRow>> {
    Ok(sqlx::query_as(concat!(
        "UPDATE event_subscriptions \
         SET status = 'paused', paused_at = now(), generation = generation + 1, \
             in_flight_until = NULL, in_flight_generation = NULL, updated_at = now() \
         WHERE id = $1 AND status IN ('active','degraded') \
         RETURNING ",
        sub_cols!()
    ))
    .bind(id)
    .fetch_optional(conn)
    .await?)
}

/// Resumes a paused subscription, bumping `generation` and scheduling immediate evaluation.
pub async fn resume(
    conn: &mut PgConnection,
    id: &str,
    now: DateTime<Utc>,
) -> Result<Option<EventSubscriptionRow>> {
    Ok(sqlx::query_as(concat!(
        "UPDATE event_subscriptions \
         SET status = 'active', paused_at = NULL, generation = generation + 1, \
             next_check_at = $2, updated_at = now() \
         WHERE id = $1 AND status = 'paused' \
         RETURNING ",
        sub_cols!()
    ))
    .bind(id)
    .bind(now)
    .fetch_optional(conn)
    .await?)
}

/// Requests an immediate evaluation (`next_check_at = now`).
pub async fn request_evaluate(
    conn: &mut PgConnection,
    id: &str,
    now: DateTime<Utc>,
) -> Result<Option<EventSubscriptionRow>> {
    Ok(sqlx::query_as(concat!(
        "UPDATE event_subscriptions \
         SET next_check_at = $2, updated_at = now() \
         WHERE id = $1 AND status IN ('active','degraded') \
         RETURNING ",
        sub_cols!()
    ))
    .bind(id)
    .bind(now)
    .fetch_optional(conn)
    .await?)
}

/// Soft-deletes a subscription, bumping `generation` to fence in-flight reads
/// and dispatches while retaining audit history.
pub async fn delete(conn: &mut PgConnection, id: &str) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE event_subscriptions \
         SET status = 'deleted', deleted_at = now(), generation = generation + 1, \
             in_flight_until = NULL, in_flight_generation = NULL, \
             next_check_at = NULL, inactivity_deadline_at = NULL, updated_at = now() \
         WHERE id = $1 AND status <> 'deleted'",
    )
    .bind(id)
    .execute(conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Deletes (fences) any active runtime subscription bound to a machine trigger
/// `(instance_id, name)`.
pub async fn delete_by_machine_trigger(
    conn: &mut PgConnection,
    instance_id: &str,
    name: &str,
) -> Result<u64> {
    let res = sqlx::query(
        "UPDATE event_subscriptions \
         SET status = 'deleted', deleted_at = now(), generation = generation + 1, \
             in_flight_until = NULL, in_flight_generation = NULL, \
             next_check_at = NULL, inactivity_deadline_at = NULL, updated_at = now() \
         WHERE target_kind IN ('session_machine', 'swarm_machine') \
           AND target_ref->>'instanceId' = $1 AND name = $2 AND status <> 'deleted'",
    )
    .bind(instance_id)
    .bind(name)
    .execute(conn)
    .await?;
    Ok(res.rows_affected())
}

/// Rebinds machine-trigger `event_subscriptions` rows from `from_instance` to
/// `to_instance` (`to_host_id`) during P2 continuation, bumping `generation`
/// so in-flight work against the predecessor is fenced.
pub async fn transfer_machine_subscriptions(
    conn: &mut PgConnection,
    from_instance: &str,
    to_instance: &str,
    to_host_id: &str,
) -> Result<u64> {
    let rows: Vec<(String, String, Value)> = sqlx::query_as(
        "SELECT id, target_kind, target_ref FROM event_subscriptions \
         WHERE target_kind IN ('session_machine', 'swarm_machine') \
           AND target_ref->>'instanceId' = $1 AND status <> 'deleted' \
         FOR UPDATE",
    )
    .bind(from_instance)
    .fetch_all(&mut *conn)
    .await?;
    let mut updated = 0u64;
    for (id, target_kind, mut target_ref) in rows {
        if let Some(obj) = target_ref.as_object_mut() {
            obj.insert("instanceId".into(), Value::String(to_instance.to_owned()));
            if target_kind == "session_machine" {
                obj.insert("sessionId".into(), Value::String(to_host_id.to_owned()));
            } else {
                obj.insert("swarmId".into(), Value::String(to_host_id.to_owned()));
            }
        }
        let key = to_instance;
        let res = sqlx::query(
            "UPDATE event_subscriptions \
             SET target_ref = $2, target_ref_key = $3, generation = generation + 1, \
                 revision = revision + 1, in_flight_until = NULL, in_flight_generation = NULL, \
                 updated_at = now() \
             WHERE id = $1",
        )
        .bind(&id)
        .bind(&target_ref)
        .bind(key)
        .execute(&mut *conn)
        .await?;
        updated += res.rows_affected();
    }
    Ok(updated)
}

/// Deletes (fences) any active subscription linked to a settled/canceled waitEvent.
pub async fn delete_by_id_if_wait(conn: &mut PgConnection, id: &str) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE event_subscriptions \
         SET status = 'deleted', deleted_at = now(), generation = generation + 1, \
             next_check_at = NULL, updated_at = now() \
         WHERE id = $1 AND target_kind = 'wait_event' AND status <> 'deleted'",
    )
    .bind(id)
    .execute(conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Marks overdue active/degraded subscriptions as `expired` without renewing them.
pub async fn expire_due(conn: &mut PgConnection, now: DateTime<Utc>) -> Result<u64> {
    let res = sqlx::query(
        "UPDATE event_subscriptions \
         SET status = 'expired', next_check_at = NULL, inactivity_deadline_at = NULL, \
             in_flight_until = NULL, in_flight_generation = NULL, updated_at = now() \
         WHERE status IN ('active','degraded') \
           AND expires_at IS NOT NULL AND expires_at <= $1",
    )
    .bind(now)
    .execute(conn)
    .await?;
    Ok(res.rows_affected())
}

/// Expires workload subscriptions whose `bound_task_id` has reached a terminal state.
pub async fn expire_bound_tasks(conn: &mut PgConnection) -> Result<u64> {
    let res = sqlx::query(
        "UPDATE event_subscriptions s \
         SET status = 'expired', generation = s.generation + 1, \
             next_check_at = NULL, inactivity_deadline_at = NULL, \
             in_flight_until = NULL, in_flight_generation = NULL, updated_at = now() \
         FROM tasks t \
         WHERE s.bound_task_id = t.id \
           AND s.status IN ('active','degraded','paused') \
           AND t.state IN ('succeeded','failed','canceled','timed_out')",
    )
    .execute(conn)
    .await?;
    Ok(res.rows_affected())
}

/// Claims up to `limit` due subscriptions for evaluation with a fenced lease token.
pub async fn claim_due(
    conn: &mut PgConnection,
    now: DateTime<Utc>,
    lease_until: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<EventSubscriptionRow>> {
    Ok(sqlx::query_as(concat!(
        "WITH due AS ( \
            SELECT id, generation FROM event_subscriptions \
            WHERE status IN ('active','degraded') \
              AND (next_check_at IS NULL OR next_check_at <= $1) \
              AND (in_flight_until IS NULL OR in_flight_until <= $1) \
            ORDER BY COALESCE(next_check_at, $1) ASC, id ASC \
            LIMIT $3 \
            FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE event_subscriptions s \
         SET in_flight_until = $2, in_flight_generation = due.generation, \
             lease_token = s.lease_token + 1, last_attempt_at = $1 \
         FROM due WHERE s.id = due.id \
         RETURNING ",
        sub_cols_s!()
    ))
    .bind(now)
    .bind(lease_until)
    .bind(limit)
    .fetch_all(conn)
    .await?)
}

/// Renews an active evaluation lease if `(id, generation, lease_token)` still holds it.
pub async fn renew_lease(
    conn: &mut PgConnection,
    id: &str,
    generation: i64,
    lease_token: i64,
    lease_until: DateTime<Utc>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE event_subscriptions \
         SET in_flight_until = $4, updated_at = now() \
         WHERE id = $1 AND generation = $2 AND lease_token = $3 \
           AND status IN ('active','degraded')",
    )
    .bind(id)
    .bind(generation)
    .bind(lease_token)
    .bind(lease_until)
    .execute(conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Returns `true` iff `(id, generation)` is still active/degraded (non-locking probe).
pub async fn is_fenced_live(conn: &mut PgConnection, id: &str, generation: i64) -> Result<bool> {
    let ok: Option<bool> = sqlx::query_scalar(
        "SELECT true FROM event_subscriptions \
         WHERE id = $1 AND generation = $2 AND status IN ('active','degraded')",
    )
    .bind(id)
    .bind(generation)
    .fetch_optional(conn)
    .await?;
    Ok(ok.unwrap_or(false))
}

/// Locks the subscription row `FOR UPDATE` and returns `true` iff `(id, generation, lease_token)`
/// is still live and owns the lease. Used inside dispatch/commit transactions so replace/pause/delete
/// cannot race a delivery.
pub async fn lock_fenced_live(
    conn: &mut PgConnection,
    id: &str,
    generation: i64,
    lease_token: i64,
) -> Result<bool> {
    let ok: Option<bool> = sqlx::query_scalar(
        "SELECT true FROM event_subscriptions \
         WHERE id = $1 AND generation = $2 AND lease_token = $3 \
           AND status IN ('active','degraded') \
         FOR UPDATE",
    )
    .bind(id)
    .bind(generation)
    .bind(lease_token)
    .fetch_optional(conn)
    .await?;
    Ok(ok.unwrap_or(false))
}

/// Updates checkpoint, health, counters, and next check **only if** the row is
/// still on `(expected_generation, expected_lease_token)` and active/degraded.
#[derive(Clone, Debug, Default)]
pub struct CheckpointUpdate<'a> {
    /// New opaque cursor (`None` keeps existing cursor).
    pub cursor: Option<&'a str>,
    /// Set `checkpoint_established = true` when completed.
    pub mark_checkpoint_established: bool,
    /// Optional replacement baseline for `ObservedRead`.
    pub baseline: Option<&'a Value>,
    /// Optional status transition (`active` or `degraded`).
    pub status: Option<&'a str>,
    /// Degraded reason (`Some(None)` clears, `Some(Some(r))` sets, `None` keeps).
    pub degraded_reason: Option<Option<&'a str>>,
    /// Next check timestamp.
    pub next_check_at: Option<DateTime<Utc>>,
    /// Updated `last_success_at`.
    pub last_success_at: Option<DateTime<Utc>>,
    /// Updated `last_reconciled_at` (set ONLY on a complete snapshot).
    pub last_reconciled_at: Option<DateTime<Utc>>,
    /// Updated `last_delivered_at` (used for cooldown).
    pub last_delivered_at: Option<DateTime<Utc>>,
    /// Updated `last_disposition`.
    pub last_disposition: Option<&'a str>,
    /// Updated `last_error` (`Some(None)` clears, `Some(Some(e))` sets, `None` keeps).
    pub last_error: Option<Option<&'a str>>,
    /// Observed lag in milliseconds.
    pub lag_ms: Option<i64>,
    /// Increment `sample_seq`.
    pub sample_seq_delta: i64,
    /// Increment `reads_count`.
    pub reads_delta: i64,
    /// Increment `suppressions_count`.
    pub suppressions_delta: i64,
    /// Increment `deliveries_count`.
    pub deliveries_delta: i64,
    /// Increment `escalations_count`.
    pub escalations_delta: i64,
    /// Increment `turns_admitted`.
    pub turns_delta: i64,
    /// Increment `failures_count`.
    pub failures_delta: i64,
    /// Optional updated `last_progress_at`.
    pub last_progress_at: Option<DateTime<Utc>>,
    /// Optional updated `inactivity_state` (`idle`, `armed`, `escalated`, `terminal`).
    pub inactivity_state: Option<&'a str>,
    /// Optional updated `inactivity_deadline_at` (`Some(None)` clears).
    pub inactivity_deadline_at: Option<Option<DateTime<Utc>>>,
    /// Optional updated `active_incident_key` (`Some(None)` clears).
    pub active_incident_key: Option<Option<&'a str>>,
    /// Whether to release the lease when committing (defaults to `true` via helper or set explicitly).
    pub keep_lease: bool,
}

/// Commits checkpoint/health updates fenced by `(expected_generation, expected_lease_token)`.
pub async fn commit_checkpoint(
    conn: &mut PgConnection,
    id: &str,
    expected_generation: i64,
    expected_lease_token: i64,
    upd: &CheckpointUpdate<'_>,
) -> Result<bool> {
    let set_degraded = upd.degraded_reason.is_some();
    let degraded_val = upd.degraded_reason.flatten();
    let set_error = upd.last_error.is_some();
    let error_val = upd.last_error.flatten();
    let set_deadline = upd.inactivity_deadline_at.is_some();
    let deadline_val = upd.inactivity_deadline_at.flatten();
    let set_incident = upd.active_incident_key.is_some();
    let incident_val = upd.active_incident_key.flatten();

    let res = sqlx::query(
        "UPDATE event_subscriptions \
         SET cursor = COALESCE($4, cursor), \
             checkpoint_established = checkpoint_established OR $5, \
             baseline = COALESCE($6, baseline), \
             status = COALESCE($7, status), \
             degraded_reason = CASE WHEN $8 THEN $9 ELSE degraded_reason END, \
             next_check_at = COALESCE($10, next_check_at), \
             last_success_at = COALESCE($11, last_success_at), \
             last_reconciled_at = COALESCE($12, last_reconciled_at), \
             last_delivered_at = COALESCE($13, last_delivered_at), \
             last_disposition = COALESCE($14, last_disposition), \
             last_error = CASE WHEN $15 THEN $16 ELSE last_error END, \
             lag_ms = COALESCE($17, lag_ms), \
             sample_seq = sample_seq + $18, \
             reads_count = reads_count + $19, \
             suppressions_count = suppressions_count + $20, \
             deliveries_count = deliveries_count + $21, \
             escalations_count = escalations_count + $22, \
             turns_admitted = turns_admitted + $23, \
             failures_count = failures_count + $24, \
             last_progress_at = COALESCE($25, last_progress_at), \
             inactivity_state = COALESCE($26, inactivity_state), \
             inactivity_deadline_at = CASE WHEN $27 THEN $28 ELSE inactivity_deadline_at END, \
             active_incident_key = CASE WHEN $29 THEN $30 ELSE active_incident_key END, \
             in_flight_until = CASE WHEN $31 THEN in_flight_until ELSE NULL END, \
             in_flight_generation = CASE WHEN $31 THEN in_flight_generation ELSE NULL END, \
             updated_at = now() \
         WHERE id = $1 AND generation = $2 AND lease_token = $3 \
           AND status IN ('active','degraded')",
    )
    .bind(id)
    .bind(expected_generation)
    .bind(expected_lease_token)
    .bind(upd.cursor)
    .bind(upd.mark_checkpoint_established)
    .bind(upd.baseline)
    .bind(upd.status)
    .bind(set_degraded)
    .bind(degraded_val)
    .bind(upd.next_check_at)
    .bind(upd.last_success_at)
    .bind(upd.last_reconciled_at)
    .bind(upd.last_delivered_at)
    .bind(upd.last_disposition)
    .bind(set_error)
    .bind(error_val)
    .bind(upd.lag_ms)
    .bind(upd.sample_seq_delta)
    .bind(upd.reads_delta)
    .bind(upd.suppressions_delta)
    .bind(upd.deliveries_delta)
    .bind(upd.escalations_delta)
    .bind(upd.turns_delta)
    .bind(upd.failures_delta)
    .bind(upd.last_progress_at)
    .bind(upd.inactivity_state)
    .bind(set_deadline)
    .bind(deadline_val)
    .bind(set_incident)
    .bind(incident_val)
    .bind(upd.keep_lease)
    .execute(conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Inserts a completed/suppressed delivery record if not already recorded for this
/// `(subscription_id, generation, source_key, upstream_event_id)`.
///
/// Returns `true` when newly inserted, `false` when it is a duplicate occurrence.
#[allow(clippy::too_many_arguments)]
pub async fn record_delivery_once(
    conn: &mut PgConnection,
    org_id: &str,
    subscription_id: &str,
    generation: i64,
    source_key: &str,
    upstream_event_id: &str,
    occurrence_time: DateTime<Utc>,
    disposition: &str,
    reason: Option<&str>,
    dispatch_ref: Option<&Value>,
) -> Result<bool> {
    let state = if disposition.starts_with("suppressed") {
        "suppressed"
    } else if disposition == "failed" {
        "failed"
    } else {
        "delivered"
    };
    let res = sqlx::query(
        "INSERT INTO event_subscription_deliveries ( \
            org_id, subscription_id, generation, source_key, upstream_event_id, \
            occurrence_time, state, disposition, reason, dispatch_ref \
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) \
         ON CONFLICT (subscription_id, source_key, upstream_event_id) DO NOTHING",
    )
    .bind(org_id)
    .bind(subscription_id)
    .bind(generation)
    .bind(source_key)
    .bind(upstream_event_id)
    .bind(occurrence_time)
    .bind(state)
    .bind(disposition)
    .bind(reason)
    .bind(dispatch_ref)
    .execute(conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Pending delivery intent row used for crash-safe commit-before-advance dispatch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct PendingDeliveryRow {
    /// Row ID.
    pub id: i64,
    /// Owning subscription generation.
    pub generation: i64,
    /// Source key.
    pub source_key: String,
    /// Upstream occurrence ID (stable across retries).
    pub upstream_event_id: String,
    /// Occurrence timestamp.
    pub occurrence_time: DateTime<Utc>,
    /// Intended disposition (`delivered`, `escalated_inactivity`, etc.).
    pub disposition: String,
    /// Stored dispatch payload (`subject`, `event`, `input`).
    pub payload: Option<Value>,
    /// Dispatch attempts so far.
    pub attempts: i32,
}

/// Inserts a durable `pending` delivery intent before external dispatch.
/// Returns `Some(id)` when newly inserted, `None` when the occurrence already
/// exists (either already delivered, suppressed, or already queued as pending).
#[allow(clippy::too_many_arguments)]
pub async fn record_pending_delivery(
    conn: &mut PgConnection,
    org_id: &str,
    subscription_id: &str,
    generation: i64,
    source_key: &str,
    upstream_event_id: &str,
    occurrence_time: DateTime<Utc>,
    disposition: &str,
    payload: &Value,
) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar(
        "INSERT INTO event_subscription_deliveries ( \
            org_id, subscription_id, generation, source_key, upstream_event_id, \
            occurrence_time, state, disposition, payload \
         ) VALUES ($1,$2,$3,$4,$5,$6,'pending',$7,$8) \
         ON CONFLICT (subscription_id, source_key, upstream_event_id) DO NOTHING \
         RETURNING id",
    )
    .bind(org_id)
    .bind(subscription_id)
    .bind(generation)
    .bind(source_key)
    .bind(upstream_event_id)
    .bind(occurrence_time)
    .bind(disposition)
    .bind(payload)
    .fetch_optional(conn)
    .await?)
}

/// Marks a delivery row `delivered` (clearing stored payload to keep ledger small).
pub async fn settle_delivery_done(
    conn: &mut PgConnection,
    id: i64,
    dispatch_ref: Option<&Value>,
) -> Result<()> {
    sqlx::query(
        "UPDATE event_subscription_deliveries \
         SET state = 'delivered', payload = NULL, dispatch_ref = $2, \
             last_error = NULL, attempts = attempts + 1, updated_at = now() \
         WHERE id = $1",
    )
    .bind(id)
    .bind(dispatch_ref)
    .execute(conn)
    .await?;
    Ok(())
}

/// Marks a delivery row `suppressed` with its policy disposition and reason
/// (clearing stored payload to keep ledger small).
pub async fn settle_delivery_suppressed(
    conn: &mut PgConnection,
    id: i64,
    disposition: &str,
    reason: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE event_subscription_deliveries \
         SET state = 'suppressed', disposition = $2, payload = NULL, \
             last_error = NULL, reason = $3, attempts = attempts + 1, updated_at = now() \
         WHERE id = $1",
    )
    .bind(id)
    .bind(disposition)
    .bind(reason)
    .execute(conn)
    .await?;
    Ok(())
}

/// Records a failed dispatch attempt while keeping the row `pending` (or marks
/// `failed` after permanent failure / max attempts).
pub async fn record_delivery_attempt_error(
    conn: &mut PgConnection,
    id: i64,
    error: &str,
    permanent: bool,
) -> Result<()> {
    let next_state = if permanent { "failed" } else { "pending" };
    sqlx::query(
        "UPDATE event_subscription_deliveries \
         SET state = $2, attempts = attempts + 1, last_error = $3, \
             reason = $3, updated_at = now() \
         WHERE id = $1",
    )
    .bind(id)
    .bind(next_state)
    .bind(error)
    .execute(conn)
    .await?;
    Ok(())
}

/// Lists pending delivery intents for `subscription_id` across all generations
/// in FIFO order so config edits/pauses never orphan undelivered intents (H2).
pub async fn list_pending_deliveries(
    conn: &mut PgConnection,
    subscription_id: &str,
    _generation: i64,
    limit: i64,
) -> Result<Vec<PendingDeliveryRow>> {
    Ok(sqlx::query_as(
        "SELECT id, generation, source_key, upstream_event_id, occurrence_time, \
                disposition, payload, attempts \
         FROM event_subscription_deliveries \
         WHERE subscription_id = $1 AND state = 'pending' \
         ORDER BY id ASC LIMIT $2",
    )
    .bind(subscription_id)
    .bind(limit.clamp(1, 200))
    .fetch_all(conn)
    .await?)
}

/// Prunes settled delivery ledger rows older than `cutoff` (keeps `pending` rows).
pub async fn prune_deliveries_before(
    conn: &mut PgConnection,
    cutoff: DateTime<Utc>,
    limit: i64,
) -> Result<u64> {
    let res = sqlx::query(
        "DELETE FROM event_subscription_deliveries \
         WHERE id IN ( \
             SELECT id FROM event_subscription_deliveries \
             WHERE state <> 'pending' AND created_at < $1 \
             ORDER BY id ASC LIMIT $2 \
         )",
    )
    .bind(cutoff)
    .bind(limit.clamp(1, 5000))
    .execute(conn)
    .await?;
    Ok(res.rows_affected())
}

/// Stored observation finding row (`observation_findings`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct FindingRow {
    /// Stable row ID.
    pub id: i64,
    /// Monotonic change sequence incremented on every insert and revision change.
    pub change_seq: i64,
    /// Owning org.
    pub org_id: String,
    /// Owning project.
    pub project: String,
    /// Owning principal subject.
    pub owner_sub: String,
    /// Producing subscription ID.
    pub subscription_id: String,
    /// Stable finding key (responsibility + subject).
    pub finding_key: String,
    /// Subject reference string.
    pub subject_ref: String,
    /// Monotonic finding revision (advances only when state or payload digest changes).
    pub revision: i64,
    /// `open`, `updated`, `resolved`, or `withdrawn`.
    pub state: String,
    /// Canonical JSON digest of `result`.
    pub payload_digest: String,
    /// Bounded typed finding payload.
    pub result: Value,
    /// Source occurrence references.
    pub source_refs: Value,
    /// Authoritative observation timestamp.
    pub observed_at: DateTime<Utc>,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Last update timestamp.
    pub updated_at: DateTime<Utc>,
}

/// Outcome of [`upsert_finding`].
#[derive(Clone, Debug)]
pub enum FindingUpsertOutcome {
    /// Inserted or advanced revision (and `change_seq`).
    Changed(FindingRow),
    /// Ignored because `(state, payload_digest)` matched or `observed_at` was older
    /// than the current state (prevents out-of-order replay from reopening a resolved finding!).
    Unchanged(FindingRow),
}

macro_rules! finding_cols {
    () => {
        "id, change_seq, org_id, project, owner_sub, subscription_id, finding_key, \
         subject_ref, revision, state, payload_digest, result, source_refs, observed_at, \
         created_at, updated_at"
    };
}

/// Upserts a keyed finding enforcing monotonicity and advancing `change_seq`
/// on every insert and state/payload change so reconnecting clients never miss
/// updates or resolutions.
#[allow(clippy::too_many_arguments)]
pub async fn upsert_finding(
    conn: &mut PgConnection,
    org_id: &str,
    project: &str,
    owner_sub: &str,
    subscription_id: &str,
    finding_key: &str,
    subject_ref: &str,
    state: &str,
    payload_digest: &str,
    result: &Value,
    source_refs: &Value,
    observed_at: DateTime<Utc>,
) -> Result<FindingUpsertOutcome> {
    if !matches!(state, "open" | "updated" | "resolved" | "withdrawn") {
        return Err(StoreError::InvalidValue {
            entity: "finding state",
            value: state.to_owned(),
        });
    }
    let existing: Option<FindingRow> = sqlx::query_as(concat!(
        "SELECT ",
        finding_cols!(),
        " FROM observation_findings \
         WHERE subscription_id = $1 AND finding_key = $2 \
         FOR UPDATE"
    ))
    .bind(subscription_id)
    .bind(finding_key)
    .fetch_optional(&mut *conn)
    .await?;

    let Some(current) = existing else {
        let row: FindingRow = sqlx::query_as(concat!(
            "INSERT INTO observation_findings ( \
                org_id, project, owner_sub, subscription_id, finding_key, subject_ref, \
                revision, state, payload_digest, result, source_refs, observed_at \
             ) VALUES ($1,$2,$3,$4,$5,$6,1,$7,$8,$9,$10,$11) \
             RETURNING ",
            finding_cols!()
        ))
        .bind(org_id)
        .bind(project)
        .bind(owner_sub)
        .bind(subscription_id)
        .bind(finding_key)
        .bind(subject_ref)
        .bind(state)
        .bind(payload_digest)
        .bind(result)
        .bind(source_refs)
        .bind(observed_at)
        .fetch_one(&mut *conn)
        .await?;
        return Ok(FindingUpsertOutcome::Changed(row));
    };

    // Out-of-order replay guard: older events never override newer state.
    if observed_at < current.observed_at {
        return Ok(FindingUpsertOutcome::Unchanged(current));
    }
    // Terminal state stays terminal at equal timestamp.
    if observed_at == current.observed_at
        && matches!(current.state.as_str(), "resolved" | "withdrawn")
        && !matches!(state, "resolved" | "withdrawn")
    {
        return Ok(FindingUpsertOutcome::Unchanged(current));
    }
    // No business change (including identical `updated` vs `open` replay from
    // reconciliation — H14): keep revision and change_seq stable!
    if current.payload_digest == payload_digest
        && (current.state == state || (current.state == "updated" && state == "open"))
    {
        return Ok(FindingUpsertOutcome::Unchanged(current));
    }
    let next_state = if current.state == "open" && state == "open" {
        "updated"
    } else {
        state
    };
    let row: FindingRow = sqlx::query_as(concat!(
        "UPDATE observation_findings \
         SET change_seq = nextval('observation_findings_change_seq'), \
             state = $2, revision = revision + 1, payload_digest = $3, result = $4, \
             source_refs = $5, observed_at = $6, updated_at = now() \
         WHERE id = $1 \
         RETURNING ",
        finding_cols!()
    ))
    .bind(current.id)
    .bind(next_state)
    .bind(payload_digest)
    .bind(result)
    .bind(source_refs)
    .bind(observed_at)
    .fetch_one(&mut *conn)
    .await?;
    Ok(FindingUpsertOutcome::Changed(row))
}

/// Lists open/updated findings for a subscription (used during complete reconciliation).
pub async fn list_open_findings(
    conn: &mut PgConnection,
    subscription_id: &str,
) -> Result<Vec<FindingRow>> {
    Ok(sqlx::query_as(concat!(
        "SELECT ",
        finding_cols!(),
        " FROM observation_findings \
         WHERE subscription_id = $1 AND state IN ('open','updated') \
         ORDER BY change_seq ASC"
    ))
    .bind(subscription_id)
    .fetch_all(conn)
    .await?)
}

/// Lists findings changed strictly after monotonic `after_change_seq`.
pub async fn list_findings_after(
    conn: &mut PgConnection,
    subscription_id: &str,
    after_change_seq: i64,
    limit: i64,
) -> Result<Vec<FindingRow>> {
    Ok(sqlx::query_as(concat!(
        "SELECT ",
        finding_cols!(),
        " FROM observation_findings \
         WHERE subscription_id = $1 AND change_seq > $2 \
         ORDER BY change_seq ASC LIMIT $3"
    ))
    .bind(subscription_id)
    .bind(after_change_seq)
    .bind(limit.clamp(1, 500))
    .fetch_all(conn)
    .await?)
}

/// Lists recent delivery dispositions for diagnostics/explainability.
pub async fn list_recent_deliveries(
    conn: &mut PgConnection,
    subscription_id: &str,
    limit: i64,
) -> Result<Vec<Value>> {
    let rows = sqlx::query(
        "SELECT id, generation, source_key, upstream_event_id, occurrence_time, \
                state, disposition, reason, attempts, dispatch_ref, created_at, updated_at \
         FROM event_subscription_deliveries \
         WHERE subscription_id = $1 \
         ORDER BY id DESC LIMIT $2",
    )
    .bind(subscription_id)
    .bind(limit.clamp(1, 100))
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| {
            serde_json::json!({
                "id": r.get::<i64, _>("id"),
                "generation": r.get::<i64, _>("generation"),
                "sourceKey": r.get::<String, _>("source_key"),
                "upstreamEventId": r.get::<String, _>("upstream_event_id"),
                "occurrenceTime": r.get::<DateTime<Utc>, _>("occurrence_time"),
                "state": r.get::<String, _>("state"),
                "disposition": r.get::<String, _>("disposition"),
                "reason": r.get::<Option<String>, _>("reason"),
                "attempts": r.get::<i32, _>("attempts"),
                "dispatchRef": r.get::<Option<Value>, _>("dispatch_ref"),
                "createdAt": r.get::<DateTime<Utc>, _>("created_at"),
                "updatedAt": r.get::<DateTime<Utc>, _>("updated_at"),
            })
        })
        .collect())
}

/// Shared upstream reader state (`event_reader_states`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct ReaderStateRow {
    /// Reader hash key.
    pub reader_key: String,
    /// Owning org.
    pub org_id: String,
    /// Shared cursor.
    pub cursor: Option<String>,
    /// Whether initial checkpoint completed.
    pub checkpoint_established: bool,
    /// Stream vs poll mode.
    pub upstream_mode: Option<String>,
    /// Last successful read.
    pub last_success_at: Option<DateTime<Utc>>,
    /// Last attempt.
    pub last_attempt_at: Option<DateTime<Utc>>,
    /// Last error.
    pub last_error: Option<String>,
    /// Degraded reason.
    pub degraded_reason: Option<String>,
    /// Lag in ms.
    pub lag_ms: Option<i64>,
    /// Backoff deadline honored across subscribers/replicas.
    pub retry_after_at: Option<DateTime<Utc>>,
}

/// Reads the persisted shared reader state for `reader_key`.
pub async fn get_reader_state(
    conn: &mut PgConnection,
    reader_key: &str,
) -> Result<Option<ReaderStateRow>> {
    Ok(sqlx::query_as(
        "SELECT reader_key, org_id, cursor, checkpoint_established, upstream_mode, \
                last_success_at, last_attempt_at, last_error, degraded_reason, lag_ms, retry_after_at \
         FROM event_reader_states WHERE reader_key = $1",
    )
    .bind(reader_key)
    .fetch_optional(conn)
    .await?)
}

/// Updates or inserts a shared upstream reader state row.
#[allow(clippy::too_many_arguments)]
pub async fn upsert_reader_state(
    conn: &mut PgConnection,
    reader_key: &str,
    org_id: &str,
    source: &Value,
    cursor: Option<&str>,
    checkpoint_established: bool,
    upstream_mode: Option<&str>,
    last_success_at: Option<DateTime<Utc>>,
    last_error: Option<&str>,
    degraded_reason: Option<&str>,
    lag_ms: Option<i64>,
    retry_after_at: Option<DateTime<Utc>>,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO event_reader_states ( \
            reader_key, org_id, source, cursor, checkpoint_established, upstream_mode, \
            last_success_at, last_attempt_at, last_error, degraded_reason, lag_ms, retry_after_at \
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,now(),$8,$9,$10,$11) \
         ON CONFLICT (reader_key) DO UPDATE \
         SET cursor = COALESCE(EXCLUDED.cursor, event_reader_states.cursor), \
             checkpoint_established = event_reader_states.checkpoint_established OR EXCLUDED.checkpoint_established, \
             upstream_mode = COALESCE(EXCLUDED.upstream_mode, event_reader_states.upstream_mode), \
             last_success_at = COALESCE(EXCLUDED.last_success_at, event_reader_states.last_success_at), \
             last_attempt_at = now(), \
             last_error = EXCLUDED.last_error, \
             degraded_reason = EXCLUDED.degraded_reason, \
             lag_ms = COALESCE(EXCLUDED.lag_ms, event_reader_states.lag_ms), \
             retry_after_at = EXCLUDED.retry_after_at, \
             updated_at = now()",
    )
    .bind(reader_key)
    .bind(org_id)
    .bind(source)
    .bind(cursor)
    .bind(checkpoint_established)
    .bind(upstream_mode)
    .bind(last_success_at)
    .bind(last_error)
    .bind(degraded_reason)
    .bind(lag_ms)
    .bind(retry_after_at)
    .execute(conn)
    .await?;
    Ok(())
}

/// Counts active subscribers currently sharing `reader_key`.
pub async fn count_reader_subscribers(conn: &mut PgConnection, reader_key: &str) -> Result<i64> {
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM event_subscriptions \
         WHERE reader_key = $1 AND status IN ('active','degraded')",
    )
    .bind(reader_key)
    .fetch_one(conn)
    .await?)
}

/// Lists active/degraded runtime subscriptions in `org_id` whose source is NATS
/// (`source->>'kind' = 'nats'`), consumed by `TriggerConsumer`.
pub async fn list_active_nats_for_org(
    conn: &mut PgConnection,
    org_id: &str,
) -> Result<Vec<EventSubscriptionRow>> {
    Ok(sqlx::query_as(concat!(
        "SELECT ",
        sub_cols!(),
        " FROM event_subscriptions \
         WHERE org_id = $1 AND status IN ('active','degraded') \
           AND (expires_at IS NULL OR expires_at > now()) \
           AND source->>'kind' = 'nats' \
         ORDER BY created_at ASC, id ASC LIMIT 1000"
    ))
    .bind(org_id)
    .fetch_all(conn)
    .await?)
}

/// Fences (soft-deletes) all non-deleted subscriptions owned by a controller
/// resource marker (`created_by = "controller:agent:<name>"` or
/// `"controller:workflow:<name>"`).
pub async fn delete_by_controller_owner(
    conn: &mut PgConnection,
    org_id: &str,
    created_by: &str,
) -> Result<u64> {
    let res = sqlx::query(
        "UPDATE event_subscriptions \
         SET status = 'deleted', deleted_at = now(), generation = generation + 1, \
             in_flight_until = NULL, in_flight_generation = NULL, \
             next_check_at = NULL, inactivity_deadline_at = NULL, updated_at = now() \
         WHERE org_id = $1 AND created_by = $2 AND status <> 'deleted'",
    )
    .bind(org_id)
    .bind(created_by)
    .execute(conn)
    .await?;
    Ok(res.rows_affected())
}

/// Fences any controller-managed subscription for `(org_id, created_by)` whose
/// row `id` is no longer present in `keep_ids` (handles target/key changes — H9).
pub async fn delete_stale_controller_trigger_ids(
    conn: &mut PgConnection,
    org_id: &str,
    created_by: &str,
    keep_ids: &[String],
) -> Result<u64> {
    let res = sqlx::query(
        "UPDATE event_subscriptions \
         SET status = 'deleted', deleted_at = now(), generation = generation + 1, \
             in_flight_until = NULL, in_flight_generation = NULL, \
             next_check_at = NULL, inactivity_deadline_at = NULL, updated_at = now() \
         WHERE org_id = $1 AND created_by = $2 AND status <> 'deleted' \
           AND NOT (id = ANY($3::text[]))",
    )
    .bind(org_id)
    .bind(created_by)
    .bind(keep_ids)
    .execute(conn)
    .await?;
    Ok(res.rows_affected())
}

/// Computes a bounded reader-sharing key for equivalent authority, source
/// arguments, visibility, and replay requirements.
pub fn compute_reader_key(
    org_id: &str,
    auth_equivalence_key: &str,
    source: &Value,
    visibility_scope: &str,
    replay_mode: &str,
) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for part in [org_id, auth_equivalence_key, visibility_scope, replay_mode] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    let canonical = serde_json::to_vec(&daimyo_types::trigger_source::canonicalize_json(source))
        .unwrap_or_default();
    hasher.update((canonical.len() as u64).to_be_bytes());
    hasher.update(&canonical);
    format!("rdr_{}", hex::encode(&hasher.finalize()[..16]))
}
