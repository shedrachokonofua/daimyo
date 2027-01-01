//! Machine continuation lineage, carried budgets, approaching-expiry inspection,
//! and atomic single-owner successor handoff (P2).

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{FromRow, PgConnection, Row};

use crate::error::Result;

/// Continuation and budget metadata of one `machine_instances` row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct ContinuationMeta {
    /// Instance ID.
    pub id: String,
    /// Predecessor machine instance ID, if continued from another instance.
    pub predecessor_id: Option<String>,
    /// Successor machine instance ID, if this instance was continued.
    pub continued_by: Option<String>,
    /// Explicit reason the machine stopped (e.g. `lifetime`, `continued`, `faulted`, `completed`).
    pub stopped_reason: Option<String>,
    /// Cumulative transitions carried forward from predecessors (never reset!).
    pub carried_transitions: i32,
    /// Cumulative reads carried forward from predecessors (never reset!).
    pub carried_reads: i64,
    /// Cumulative escalations carried forward from predecessors (never reset!).
    pub carried_escalations: i64,
    /// Absolute lifetime deadline, if supervised v2.
    pub lifetime_at: Option<DateTime<Utc>>,
}

/// Reads continuation lineage and carried budgets for `instance_id`.
pub async fn meta(conn: &mut PgConnection, instance_id: &str) -> Result<Option<ContinuationMeta>> {
    Ok(sqlx::query_as(
        "SELECT id, predecessor_id, continued_by, stopped_reason, carried_transitions, \
                carried_reads, carried_escalations, lifetime_at \
         FROM machine_instances WHERE id = $1",
    )
    .bind(instance_id)
    .fetch_optional(conn)
    .await?)
}

/// Input parameters for creating a fenced successor continuing a predecessor machine.
#[derive(Clone, Debug)]
pub struct ContinueMachineParams<'a> {
    /// Predecessor instance ID (locked `FOR UPDATE`).
    pub predecessor_id: &'a str,
    /// New successor instance ID.
    pub successor_id: &'a str,
    /// Successor `host_kind` (`session` or `swarm`).
    pub host_kind: &'a str,
    /// Successor `host_id` (new session or swarm ID, or same after explicit close/rebind).
    pub host_id: &'a str,
    /// Revalidated definition JSON.
    pub def: &'a Value,
    /// Definition hash.
    pub def_hash: &'a str,
    /// Optional agent revision.
    pub revision: Option<&'a str>,
    /// Revalidated capability ceiling JSON.
    pub ceiling: &'a Value,
    /// Revalidated principal JSON.
    pub principal: &'a Value,
    /// Revalidated `lifetime_at` (must never silently extend expired authority).
    pub lifetime_at: Option<DateTime<Utc>>,
    /// Declared max transitions of the successor (checked against carried transitions).
    pub successor_max_transitions: i32,
}

/// Outcome of [`continue_atomic`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContinueOutcome {
    /// Successor created, predecessor fenced, checkpoint/inbox/alarms/subs transferred.
    Continued {
        /// Successor instance ID.
        successor_id: String,
        /// Pending inbox rows transferred.
        transferred_inbox: u64,
        /// Unexpired alarms transferred.
        transferred_alarms: u64,
        /// Trigger subscriptions transferred.
        transferred_subscriptions: u64,
        /// Total carried transitions (`max(predecessor.carried, predecessor.snapshot.transitions)`).
        carried_transitions: i32,
        /// Total carried reads including predecessor's actual reads.
        carried_reads: i64,
        /// Total carried escalations including predecessor's actual escalations.
        carried_escalations: i64,
    },
    /// Predecessor not found.
    NotFound,
    /// Predecessor was already continued by another successor.
    AlreadyContinued(String),
    /// Predecessor has exceeded the successor's declared transition budget.
    BudgetExhausted {
        /// Transitions already spent across lineage.
        spent: i32,
        /// Maximum allowed by successor.
        limit: i32,
    },
    /// Predecessor still has a turn or uncanceled pending effect in flight.
    WorkInFlight {
        /// Number of uncanceled pending effects.
        pending_effects: i64,
        /// Whether `snapshot.turnInFlight` is true.
        turn_in_flight: bool,
    },
}

/// Atomically hands ownership from `predecessor_id` to `successor_id`:
/// - Single active owner enforced by `FOR UPDATE` + `continued_by IS NULL` + `machine_single_successor`.
/// - Carries forward `snapshot`, pending `machine_inbox` items (preserving dedupe keys!),
///   unexpired `machine_timers` (alarms!), `machine_trigger_subscriptions` (bumping generation
///   to fence predecessor!), and spent transition/read/escalation budgets (never reset!).
/// - Marks predecessor `closed`, `recovery_hold = true`, `stopped_reason = 'continued'`,
///   and `continued_by = successor_id`.
pub async fn continue_atomic(
    conn: &mut PgConnection,
    params: &ContinueMachineParams<'_>,
) -> Result<ContinueOutcome> {
    let pred = sqlx::query(
        "SELECT id, org_id, project, def, snapshot, state, status, roles, continued_by, \
                turn_task, call_grants_from, carried_transitions, carried_reads, carried_escalations \
         FROM machine_instances WHERE id = $1 FOR UPDATE",
    )
    .bind(params.predecessor_id)
    .fetch_optional(&mut *conn)
    .await?;

    let Some(pred) = pred else {
        return Ok(ContinueOutcome::NotFound);
    };
    if let Some(existing) = pred.get::<Option<String>, _>("continued_by") {
        return Ok(ContinueOutcome::AlreadyContinued(existing));
    }

    let org_id: String = pred.get("org_id");
    let project: String = pred.get("project");
    let status: String = pred.get("status");
    let turn_task: Option<String> = pred.get("turn_task");
    let call_grants_from: Option<String> = pred.get("call_grants_from");
    let mut snapshot: Value = pred.get("snapshot");
    let snapshot_turn_in_flight = snapshot
        .get("turnInFlight")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    // Faulted machines record `turnEnded` without evaluating it, so
    // `snapshot.turnInFlight` can stay stale `true`; trust `turn_task` instead (R4-6).
    let turn_in_flight = if status == "faulted" {
        turn_task.is_some()
    } else {
        snapshot_turn_in_flight || turn_task.is_some()
    };
    let pending_effects: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM machine_effects \
         WHERE instance_id = $1 AND status = 'pending' AND NOT dispatch_canceled",
    )
    .bind(params.predecessor_id)
    .fetch_one(&mut *conn)
    .await?;
    // Refuse to continue while a turn or pending effect is still in flight so
    // the successor cannot be stranded waiting for work bound to the fenced
    // predecessor (N-8 / H-15 / R4-6).
    if turn_in_flight || pending_effects > 0 {
        return Ok(ContinueOutcome::WorkInFlight {
            pending_effects,
            turn_in_flight,
        });
    }
    if let Some(obj) = snapshot.as_object_mut() {
        obj.insert("turnInFlight".into(), Value::Bool(false));
    }
    let state: String = pred.get("state");
    let roles: Value = pred.get("roles");
    let prev_carried_transitions: i32 = pred.get("carried_transitions");
    let prev_carried_reads: i64 = pred.get("carried_reads");
    let prev_carried_escalations: i64 = pred.get("carried_escalations");

    // Sum predecessor's actual probe/read and escalation usage so budgets cannot reset on continuation.
    let (pred_reads, pred_escalations): (i64, i64) = sqlx::query_as(
        "SELECT \
           (COALESCE((SELECT count(*) FROM machine_effects WHERE instance_id = $1 AND effect->>'effect' = 'call'), 0) \
           + COALESCE((SELECT sum(reads_count)::bigint FROM event_subscriptions WHERE target_kind IN ('session_machine','swarm_machine') AND target_ref->>'instanceId' = $1), 0))::bigint, \
           (COALESCE((SELECT count(*) FROM machine_alerts WHERE instance_id = $1), 0) \
           + COALESCE((SELECT sum(escalations_count)::bigint FROM event_subscriptions WHERE target_kind IN ('session_machine','swarm_machine') AND target_ref->>'instanceId' = $1), 0))::bigint",
    )
    .bind(params.predecessor_id)
    .fetch_one(&mut *conn)
    .await?;
    let total_reads = prev_carried_reads.saturating_add(pred_reads);
    let total_escalations = prev_carried_escalations.saturating_add(pred_escalations);

    let spent_in_pred = snapshot
        .get("transitions")
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .clamp(0, i32::MAX as i64) as i32;
    // `snapshot` is copied verbatim so `snapshot.transitions` already holds the
    // cumulative count; keep `carried_transitions` aligned without double-counting.
    let carried_transitions = prev_carried_transitions.max(spent_in_pred);
    if params.successor_max_transitions > 0
        && carried_transitions >= params.successor_max_transitions
    {
        return Ok(ContinueOutcome::BudgetExhausted {
            spent: carried_transitions,
            limit: params.successor_max_transitions,
        });
    }

    // Compute pending inbox count so next_seq starts after transferred rows.
    let pending_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM machine_inbox WHERE instance_id = $1 AND status = 'pending'",
    )
    .bind(params.predecessor_id)
    .fetch_one(&mut *conn)
    .await?;

    // Insert successor first so `predecessor.continued_by` satisfies its FK.
    // Carry `call_grants_from` so swarm calls continue to find their grant source (R4-5).
    // The `FOR UPDATE` lock on `predecessor` plus `machine_single_successor`
    // prevent a second concurrent successor.
    sqlx::query(
        "INSERT INTO machine_instances ( \
            id, org_id, project, host_kind, host_id, def, def_hash, revision, snapshot, state, \
            status, ceiling, principal, roles, call_grants_from, next_seq, journal_seq, \
            needs_pump, lifetime_at, predecessor_id, carried_transitions, carried_reads, \
            carried_escalations \
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'active',$11,$12,$13,$14,$15,0,$16,$17,$18,$19,$20,$21)",
    )
    .bind(params.successor_id)
    .bind(&org_id)
    .bind(&project)
    .bind(params.host_kind)
    .bind(params.host_id)
    .bind(params.def)
    .bind(params.def_hash)
    .bind(params.revision)
    .bind(&snapshot)
    .bind(&state)
    .bind(params.ceiling)
    .bind(params.principal)
    .bind(&roles)
    .bind(&call_grants_from)
    .bind(pending_count + 1)
    .bind(pending_count > 0)
    .bind(params.lifetime_at)
    .bind(params.predecessor_id)
    .bind(carried_transitions)
    .bind(total_reads)
    .bind(total_escalations)
    .execute(&mut *conn)
    .await?;

    // Now fence predecessor and point `continued_by` at the inserted successor.
    sqlx::query(
        "UPDATE machine_instances \
         SET status = 'closed', recovery_hold = true, needs_pump = false, \
             stopped_reason = 'continued', continued_by = $2, updated_at = now() \
         WHERE id = $1",
    )
    .bind(params.predecessor_id)
    .bind(params.successor_id)
    .execute(&mut *conn)
    .await?;

    // Transfer pending inbox items preserving seq order, provenance, and dedupe keys.
    let transferred_inbox = sqlx::query(
        "INSERT INTO machine_inbox ( \
            id, instance_id, org_id, seq, kind, name, payload, author_kind, trust, sender, \
            hop, dedupe_key, status, created_at \
         ) \
         SELECT \
            'cont_' || substr(md5($2 || ':' || id), 1, 21), \
            $2, org_id, row_number() OVER (ORDER BY seq), kind, name, payload, author_kind, \
            trust, sender, hop, dedupe_key, 'pending', created_at \
         FROM machine_inbox \
         WHERE instance_id = $1 AND status = 'pending' \
         ORDER BY seq ASC",
    )
    .bind(params.predecessor_id)
    .bind(params.successor_id)
    .execute(&mut *conn)
    .await?
    .rows_affected();

    // Mark predecessor pending rows superseded so they are never double-settled.
    sqlx::query(
        "UPDATE machine_inbox SET status = 'superseded', reason = 'continued', settled_at = now() \
         WHERE instance_id = $1 AND status = 'pending'",
    )
    .bind(params.predecessor_id)
    .execute(&mut *conn)
    .await?;

    // Transfer alarms (keep timeouts tied to predecessor visit out unless alarm).
    let transferred_alarms = sqlx::query(
        "INSERT INTO machine_timers (instance_id, name, org_id, kind, due_at, payload) \
         SELECT $2, name, org_id, kind, due_at, payload \
         FROM machine_timers \
         WHERE instance_id = $1 AND kind = 'alarm' \
         ON CONFLICT (instance_id, name) DO NOTHING",
    )
    .bind(params.predecessor_id)
    .bind(params.successor_id)
    .execute(&mut *conn)
    .await?
    .rows_affected();

    // Cancel predecessor's pending effects so they cannot fire against the fenced predecessor.
    sqlx::query(
        "UPDATE machine_effects SET dispatch_canceled = true \
         WHERE instance_id = $1 AND status = 'pending' AND NOT dispatch_canceled",
    )
    .bind(params.predecessor_id)
    .execute(&mut *conn)
    .await?;

    // Re-arm a fresh state timeout if the predecessor had one active.
    sqlx::query(
        "INSERT INTO machine_timers (instance_id, name, org_id, kind, due_at, payload) \
         SELECT $2, name, org_id, kind, GREATEST(due_at, now()), payload \
         FROM machine_timers \
         WHERE instance_id = $1 AND kind = 'timeout' \
         ON CONFLICT (instance_id, name) DO NOTHING",
    )
    .bind(params.predecessor_id)
    .bind(params.successor_id)
    .execute(&mut *conn)
    .await?;

    sqlx::query("DELETE FROM machine_timers WHERE instance_id = $1")
        .bind(params.predecessor_id)
        .execute(&mut *conn)
        .await?;

    // Reparent open machine approvals so v2 states waiting on an approval
    // resolve into the successor instead of faulting with `missingQuestion` (R4-5).
    sqlx::query(
        "UPDATE approvals \
         SET machine_instance_id = $2, \
             swarm_id = CASE WHEN $3 = 'swarm' THEN $4 ELSE swarm_id END \
         WHERE machine_instance_id = $1 AND kind = 'machine' AND state = 'open'",
    )
    .bind(params.predecessor_id)
    .bind(params.successor_id)
    .bind(params.host_kind)
    .bind(params.host_id)
    .execute(&mut *conn)
    .await?;

    // Transfer trigger subscriptions while bumping generation on successor and fencing predecessor.
    let transferred_subscriptions = crate::machine_triggers::transfer_subscriptions(
        conn,
        params.predecessor_id,
        params.successor_id,
    )
    .await?;
    let _ = crate::event_subscriptions::transfer_machine_subscriptions(
        conn,
        params.predecessor_id,
        params.successor_id,
        params.host_id,
    )
    .await?;

    Ok(ContinueOutcome::Continued {
        successor_id: params.successor_id.to_owned(),
        transferred_inbox,
        transferred_alarms,
        transferred_subscriptions,
        carried_transitions,
        carried_reads: total_reads,
        carried_escalations: total_escalations,
    })
}
