//! Explicit continuation across Machine lifetimes (P2).
//!
//! Hands ownership from a stopped/draining/approaching-expiry machine to an
//! authorized successor without silently renewing expired authority or
//! resetting transition/read/escalation budgets.

use chrono::{DateTime, Utc};
use daimyo_store::machine_continuation::{self, ContinueMachineParams, ContinueOutcome};
use daimyo_store::machines::InstanceRow;
use daimyo_types::machine::MachineDef;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgConnection;

use super::unavailable;

/// Threshold ratio for flagging a supervised machine as approaching expiry.
pub const EXPIRY_WARNING_FRACTION: f64 = 0.10;
/// Minimum absolute warning window before expiry (24 hours).
pub const EXPIRY_WARNING_SECS: i64 = 24 * 3600;

/// Request body for continuing a machine into an authorized successor host.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContinueMachineRequest {
    /// Target host ID (must be a distinct session or swarm ID of the same kind).
    pub target_host_id: String,
    /// Optional explicit successor lifetime deadline (never silently extends past
    /// caller-permitted duration or revives expired authority).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifetime_at: Option<DateTime<Utc>>,
}

/// Receipt returned after an atomic single-owner continuation handoff.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContinueMachineReport {
    /// Predecessor machine instance ID (now fenced `closed`, `stoppedReason = "continued"`).
    pub predecessor_id: String,
    /// Newly created successor machine instance ID.
    pub successor_id: String,
    /// Successor host kind (`session` or `swarm`).
    pub host_kind: String,
    /// Successor host ID.
    pub host_id: String,
    /// Number of pending inbox items transferred (with preserved dedupe keys).
    pub transferred_inbox: u64,
    /// Number of unexpired alarms transferred.
    pub transferred_alarms: u64,
    /// Number of trigger subscriptions transferred (predecessor fenced).
    pub transferred_subscriptions: u64,
    /// Transitions already spent across lineage (never reset).
    pub carried_transitions: i32,
    /// Reads already spent across lineage (never reset).
    pub carried_reads: i64,
    /// Escalations already emitted across lineage (never reset).
    pub carried_escalations: i64,
}

/// Computes approaching-expiry and continuation lineage metadata for `MachineView`.
pub async fn health_metadata(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    now: DateTime<Utc>,
) -> Result<Value, Problem> {
    let meta = machine_continuation::meta(conn, &instance.id)
        .await
        .map_err(unavailable)?;
    let Some(meta) = meta else {
        return Ok(json!({}));
    };
    let remaining_secs = meta.lifetime_at.map(|at| (at - now).num_seconds());
    let def: Option<MachineDef> = serde_json::from_value(instance.def.clone()).ok();
    let warn_window = def
        .and_then(|d| d.max_lifetime)
        .map(|l| ((l.as_secs() as f64) * EXPIRY_WARNING_FRACTION).round() as i64)
        .unwrap_or(EXPIRY_WARNING_SECS)
        .max(EXPIRY_WARNING_SECS);
    let approaching_expiry = remaining_secs.is_some_and(|rem| rem > 0 && rem <= warn_window);
    Ok(json!({
        "predecessorId": meta.predecessor_id,
        "continuedBy": meta.continued_by,
        "stoppedReason": meta.stopped_reason,
        "carriedTransitions": meta.carried_transitions,
        "carriedReads": meta.carried_reads,
        "carriedEscalations": meta.carried_escalations,
        "lifetimeAt": meta.lifetime_at,
        "remainingLifetimeSecs": remaining_secs,
        "approachingExpiry": approaching_expiry,
    }))
}

/// Atomically continues `predecessor` into a new authorized successor machine.
///
/// The caller must already have authorized management on both the predecessor
/// and the target host, and passed revalidated `ceiling` and `principal` values.
#[allow(clippy::too_many_arguments)]
pub async fn continue_machine(
    conn: &mut PgConnection,
    predecessor: &InstanceRow,
    target_host_id: &str,
    principal: &Principal,
    revalidated_ceiling: &Value,
    requested_lifetime_at: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<ContinueMachineReport, Problem> {
    if target_host_id.trim().is_empty() {
        return Err(
            Problem::new(ProblemKind::InvalidInput).with_detail("targetHostId must not be empty")
        );
    }
    if target_host_id == predecessor.host_id {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail("successor targetHostId must differ from the predecessor host id"));
    }
    if !matches!(
        predecessor.status.as_str(),
        "active" | "draining" | "faulted" | "closed"
    ) {
        return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
            "machine {} in status {} cannot be continued",
            predecessor.id, predecessor.status
        )));
    }
    let meta = machine_continuation::meta(conn, &predecessor.id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("machine {} not found", predecessor.id))
        })?;
    if let Some(existing) = meta.continued_by {
        return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
            "machine {} was already continued by {existing}",
            predecessor.id
        )));
    }
    let def: MachineDef = serde_json::from_value(predecessor.def.clone()).map_err(|e| {
        Problem::new(ProblemKind::Internal)
            .with_detail(format!("predecessor definition is unreadable: {e}"))
    })?;
    // Refuse continuation while the current state has active polling probes
    // (`every`) so scheduled probes are never silently discarded (R4-5).
    if let Ok(snap) =
        serde_json::from_value::<daimyo_machine::eval::Snapshot>(predecessor.snapshot.clone())
        && let Ok(ceiling) = serde_json::from_value(revalidated_ceiling.clone())
    {
        let host = daimyo_machine::eval::HostContext { now, ceiling };
        if let Ok(probes) = daimyo_machine::eval::recovery_probes(&def, &snap, &host)
            && !probes.is_empty()
        {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "cannot continue machine {} while state {:?} has {} active polling probe(s)",
                predecessor.id,
                snap.state,
                probes.len()
            )));
        }
    }
    // Never silently renew expired authority, accept a past deadline, or exceed `maxLifetime`.
    let max_allowed = def
        .max_lifetime
        .map(|l| now + chrono::Duration::seconds(i64::try_from(l.as_secs()).unwrap_or(i64::MAX)));
    let lifetime_at = match (requested_lifetime_at, meta.lifetime_at) {
        (Some(req), _) => {
            if req <= now {
                return Err(Problem::new(ProblemKind::InvalidInput)
                    .with_detail("successor lifetimeAt must be in the future"));
            }
            if let Some(cap) = max_allowed
                && req > cap
            {
                return Err(Problem::new(ProblemKind::PolicyDenied)
                    .with_detail("successor lifetimeAt exceeds machine maxLifetime"));
            }
            Some(req)
        }
        (None, Some(existing)) => {
            if existing <= now {
                return Err(Problem::new(ProblemKind::Conflict).with_detail(
                    "predecessor lifetime has expired; an explicit authorized lifetimeAt is required",
                ));
            }
            Some(existing)
        }
        (None, None) => None,
    };

    let max_transitions = i32::try_from(def.max_transitions).unwrap_or(i32::MAX);
    let successor_id = ulid::Ulid::generate().to_string();
    let principal_json = serde_json::to_value(principal).map_err(|e| {
        Problem::new(ProblemKind::Internal).with_detail(format!("principal encoding failed: {e}"))
    })?;

    let outcome = machine_continuation::continue_atomic(
        conn,
        &ContinueMachineParams {
            predecessor_id: &predecessor.id,
            successor_id: &successor_id,
            host_kind: &predecessor.host_kind,
            host_id: target_host_id,
            def: &predecessor.def,
            def_hash: &predecessor.def_hash,
            revision: predecessor.revision.as_deref(),
            ceiling: revalidated_ceiling,
            principal: &principal_json,
            lifetime_at,
            successor_max_transitions: max_transitions,
        },
    )
    .await
    .map_err(unavailable)?;

    match outcome {
        ContinueOutcome::Continued {
            successor_id,
            transferred_inbox,
            transferred_alarms,
            transferred_subscriptions,
            carried_transitions,
            carried_reads,
            carried_escalations,
        } => Ok(ContinueMachineReport {
            predecessor_id: predecessor.id.clone(),
            successor_id,
            host_kind: predecessor.host_kind.clone(),
            host_id: target_host_id.to_owned(),
            transferred_inbox,
            transferred_alarms,
            transferred_subscriptions,
            carried_transitions,
            carried_reads,
            carried_escalations,
        }),
        ContinueOutcome::NotFound => Err(Problem::new(ProblemKind::NotFound)
            .with_detail(format!("machine {} not found", predecessor.id))),
        ContinueOutcome::AlreadyContinued(existing) => Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!(
                "machine {} was already continued by {existing}",
                predecessor.id
            ))),
        ContinueOutcome::BudgetExhausted { spent, limit } => {
            Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "transition budget exhausted across lineage ({spent}/{limit})"
            )))
        }
        ContinueOutcome::WorkInFlight {
            pending_effects,
            turn_in_flight,
        } => Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
            "cannot continue while work is in flight (turnInFlight={turn_in_flight}, pendingEffects={pending_effects}); wait or cancel before continuing"
        ))),
    }
}
