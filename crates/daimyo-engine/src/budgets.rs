//! Organization-owned runtime `Budget` resources with optional parent hierarchy,
//! LiteLLM shared-user enforcement, row-locked admission reservations, and a
//! cursor-paged cost feed + NATS wakes (§8.3–8.5, `00-read-first.md` §0.2 item 9).

#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use daimyo_kernel::budget as kernel;
use daimyo_store::{budgets as store, idempotency, outbox};
use daimyo_types::budget::{
    BudgetPeriod, MICROUSD_PER_USD, litellm_user_id, microusd_to_usd_f64, validate_budget_id,
};
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{OrgName, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::postgres::PgConnection;
use tracing::warn;

use crate::deps::EngineDeps;

/// CloudEvent type for task cost feed wakes (§8.5).
pub const COST_EVENT_TYPE: &str = "daimyo.task.cost.v1";

/// Default per-task reservation cap when a task has no explicit narrower cap ($1.00).
const DEFAULT_RESERVATION_MICROUSD: i64 = MICROUSD_PER_USD;

/// Default cost feed page size (§8.5).
const DEFAULT_COST_PAGE_LIMIT: u32 = 100;

/// Maximum cost feed page size (§8.5).
const MAX_COST_PAGE_LIMIT: u32 = 500;

/// Request to create a budget via `POST /v1/orgs/{org}/budgets`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateBudget {
    /// Owning organization.
    pub org: OrgName,
    /// Optional caller-chosen id; auto-generated (`b-<ulid>`) when omitted.
    pub id: Option<String>,
    /// Optional parent budget id within the same organization.
    pub parent_id: Option<String>,
    /// Renewal period (defaults to `lifetime`).
    pub period: BudgetPeriod,
    /// Spend limit in micro-USD.
    pub limit_microusd: i64,
    /// Whether paid work is initially enabled (defaults to `true`).
    pub enabled: bool,
    /// Optional idempotency key.
    pub idempotency_key: Option<String>,
}

/// Request to upsert/update a budget via guarded `PUT /v1/orgs/{org}/budgets/{id}` (§8.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutBudget {
    /// Owning organization.
    pub org: OrgName,
    /// Stable budget id within the organization.
    pub id: String,
    /// Optional parent budget id (only set on create or unchanged on update).
    pub parent_id: Option<String>,
    /// Renewal period (`lifetime`, `utc_week`, `utc_month`). Immutable after create.
    pub period: BudgetPeriod,
    /// Desired spend limit in micro-USD.
    pub limit_microusd: i64,
    /// Whether paid work is enabled.
    pub enabled: bool,
    /// Caller idempotency key (required for guarded PUT).
    pub idempotency_key: String,
    /// `If-None-Match: *` — require the budget not to exist yet (version 0).
    pub if_none_match: bool,
    /// `If-Match: <version>` — require exact current version match.
    pub if_match: Option<i64>,
    /// `If-Period-Start: <rfc3339>` — pin active UTC period start for periodic budgets.
    pub if_period_start: Option<DateTime<Utc>>,
}

/// Request to fund (raise/set) a budget via `POST /v1/orgs/{org}/budgets/{id}:fund`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FundBudget {
    /// New absolute limit in micro-USD (mutually exclusive with `add_microusd`).
    pub limit_microusd: Option<i64>,
    /// Amount to add to the current limit in micro-USD (mutually exclusive with `limit_microusd`).
    pub add_microusd: Option<i64>,
    /// Optional optimistic-concurrency version guard (`If-Match`).
    pub if_match: Option<i64>,
    /// Optional idempotency key.
    pub idempotency_key: Option<String>,
    /// Optionally re-enable a disabled budget when funding.
    pub enabled: Option<bool>,
}

/// Public read view of a `Budget` resource (§8.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetView {
    /// Owning organization.
    pub org: String,
    /// Stable budget identifier.
    pub id: String,
    /// Optional parent budget identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// Renewal period (`lifetime`, `utc_week`, `utc_month`).
    pub period: BudgetPeriod,
    /// Start of active UTC period (inclusive), absent for `lifetime`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_start: Option<DateTime<Utc>>,
    /// End of active UTC period (exclusive), absent for `lifetime`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_end: Option<DateTime<Utc>>,
    /// Configured spend limit in micro-USD as decimal integer string (§8.4).
    pub limit_microusd: String,
    /// Settled spend recorded in Daimyo in micro-USD.
    pub settled_microusd: String,
    /// Reported cumulative spend (`max(settled, provider_spend)`) in micro-USD.
    pub reported_spend_microusd: String,
    /// Currently reserved micro-USD across in-flight tasks/turns.
    pub reserved_microusd: String,
    /// Reported available balance: `max(0, limit - reported_spend)` in micro-USD.
    pub available_microusd: String,
    /// Reported overrun: `max(0, reported_spend - limit)` in micro-USD.
    pub overrun_microusd: String,
    /// Unallocated provider spend (`max(0, provider_spend - settled)`) in micro-USD.
    pub unallocated_microusd: String,
    /// Whether paid work may draw on this budget.
    pub enabled: bool,
    /// Monotone optimistic-concurrency version.
    pub version: i64,
    /// Idempotency key of the last applied mutation, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_mutation_key: Option<String>,
    /// Provider sync state (`synced`, `pending`, `unavailable`).
    pub provider_state: String,
    /// LiteLLM shared-user id backing this budget's current period.
    pub litellm_user_id: String,
    /// Count of unsettled tasks with open reservations or non-final keys.
    pub unsettled_task_count: i64,
    /// Timestamp of the last provider observation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<DateTime<Utc>>,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Last update timestamp.
    pub updated_at: DateTime<Utc>,
}

/// Reads the effective background-job budget ceiling in USD for `session`,
/// sourcing from its backing `session-bg:<id>` `Budget` resource when present.
pub async fn background_session_budget(
    deps: &EngineDeps,
    session: &daimyo_types::ids::SessionId,
) -> Result<Option<f64>, String> {
    crate::completion::background_session_budget(deps, session).await
}

/// Read view of `GET /v1/orgs/{org}/budgets/{id}/mutations/{key_digest}` (§8.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetMutationView {
    /// Mutation state (`pending`, `applied`, `refused`).
    pub state: String,
    /// Canonical SHA-256 hex digest of the mutation body.
    pub request_digest: String,
    /// Budget version resulting from (or targeted by) the mutation.
    pub version: i64,
    /// Active period start targeted by the mutation, if periodic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_start: Option<DateTime<Utc>>,
    /// Desired/applied limit in micro-USD as decimal integer string.
    pub limit_microusd: String,
}

/// Query parameters for `GET /v1/orgs/{org}/budgets/{id}/costs` (§8.5).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CostFeedQuery {
    /// Opaque cursor returned by a previous page.
    pub after: Option<String>,
    /// Maximum items per page (1..=500, default 100).
    pub limit: Option<u32>,
    /// When `true`, returns a consistent paged snapshot and resumption watermark.
    pub snapshot: bool,
}

/// One item in `GET /v1/orgs/{org}/budgets/{id}/costs` (§8.5).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CostFeedItem {
    /// Feed sequence number.
    pub seq: i64,
    /// Execution organization.
    pub org: String,
    /// Budget id.
    pub budget_id: String,
    /// Task id (unique cost unit).
    pub task_id: String,
    /// Optional opaque accounting label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Optional opaque dispatch operation id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    /// Per-task monotone version as decimal string.
    pub version: String,
    /// Cumulative direct task cost in micro-USD as decimal string.
    pub amount_microusd: String,
    /// Whether this entry is final and immutable.
    #[serde(rename = "final")]
    pub is_final: bool,
    /// Period start this task belongs to, when periodic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_start: Option<DateTime<Utc>>,
    /// Timestamp when recorded.
    pub created_at: DateTime<Utc>,
}

/// One page of `GET /v1/orgs/{org}/budgets/{id}/costs` (§8.5).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CostFeedPage {
    /// Cost entries in commit order.
    pub items: Vec<CostFeedItem>,
    /// Cursor for the next page, when more rows remain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    /// Resumption cursor pinned at the snapshot/read watermark.
    pub watermark: String,
}

/// Result of reserving spend along a budget hierarchy at task admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BudgetReservation {
    /// Leaf budget id.
    pub budget_id: String,
    /// LiteLLM shared-user id for the leaf budget's active period.
    pub litellm_user_id: String,
    /// Leaf budget's configured limit in micro-USD.
    pub limit_microusd: i64,
    /// Reserved spend cap in micro-USD (bounded by every ancestor in the chain).
    pub effective_cap_microusd: i64,
    /// Active period start of the leaf budget.
    pub period_start: Option<DateTime<Utc>>,
}

/// Information required by the supervisor to mint a per-turn LiteLLM key bound
/// to a `Budget` resource.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BudgetMintInfo {
    /// Leaf budget id.
    pub budget_id: String,
    /// LiteLLM shared-user id for the active period.
    pub litellm_user_id: String,
    /// Leaf budget limit in micro-USD.
    pub limit_microusd: i64,
    /// Per-turn cap in micro-USD (from reservation or remaining balance).
    pub turn_cap_microusd: i64,
    /// Active period start.
    pub period_start: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CostCursor {
    seq: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snap: Option<i64>,
}

/// Manages organization-owned `Budget` resources and their cost feeds.
pub struct Budgets {
    deps: Arc<EngineDeps>,
}

impl Budgets {
    /// Creates a `Budgets` service backed by `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self { deps }
    }

    /// Creates a new budget via `POST /v1/orgs/{org}/budgets`.
    pub async fn create(
        &self,
        principal: &Principal,
        req: &CreateBudget,
    ) -> Result<BudgetView, Problem> {
        require_org_access(principal, &req.org, true)?;
        if req.limit_microusd < 0 {
            return Err(invalid("limitMicrousd must be non-negative"));
        }
        let id = match &req.id {
            Some(id) => {
                validate_budget_id(id).map_err(invalid)?;
                id.clone()
            }
            None => format!("b-{}", ulid::Ulid::generate().to_string().to_lowercase()),
        };
        let idem_key = req
            .idempotency_key
            .clone()
            .unwrap_or_else(|| format!("create:{id}:{}", ulid::Ulid::generate()));
        self.put(
            principal,
            &PutBudget {
                org: req.org.clone(),
                id,
                parent_id: req.parent_id.clone(),
                period: req.period,
                limit_microusd: req.limit_microusd,
                enabled: req.enabled,
                idempotency_key: idem_key,
                if_none_match: true,
                if_match: None,
                if_period_start: None,
            },
        )
        .await
    }

    /// Guarded idempotent upsert/update of a budget (`PUT /v1/orgs/{org}/budgets/{id}`, §8.4).
    pub async fn put(&self, principal: &Principal, req: &PutBudget) -> Result<BudgetView, Problem> {
        require_org_access(principal, &req.org, true)?;
        validate_budget_id(&req.id).map_err(invalid)?;
        if req.limit_microusd < 0 {
            return Err(invalid("limitMicrousd must be non-negative"));
        }
        if req.idempotency_key.trim().is_empty() {
            return Err(invalid("Idempotency-Key is required for budget PUT"));
        }
        if req.if_none_match && req.if_match.is_some() {
            return Err(invalid("If-None-Match and If-Match are mutually exclusive"));
        }
        if let Some(parent) = &req.parent_id {
            validate_budget_id(parent).map_err(invalid)?;
            if parent == &req.id {
                return Err(invalid("a budget cannot be its own parent"));
            }
        }

        let key_digest = idempotency::key_digest(&req.idempotency_key);
        let request_digest = put_request_hash(req);
        match self
            .put_once(principal, req, &key_digest, &request_digest, None, false)
            .await
        {
            Ok(view) => Ok(view),
            Err(PutAttempt::Problem(p)) => Err(p),
            Err(PutAttempt::RetryCas) => Err(Problem::new(ProblemKind::PreconditionFailed)
                .with_detail(format!("budget {} changed concurrently", req.id))),
        }
    }

    async fn put_once(
        &self,
        principal: &Principal,
        req: &PutBudget,
        key_digest: &str,
        request_digest: &str,
        fund_override: Option<(Option<i64>, Option<bool>)>,
        retry_on_cas: bool,
    ) -> Result<BudgetView, PutAttempt> {
        let now = Utc::now();

        // Phase 1: short transaction holding ONLY a transaction-scoped lock
        // (`pg_advisory_xact_lock` + sorted `FOR UPDATE` row locks on the
        // budget & ancestor chain). Released BEFORE any external LiteLLM I/O
        // so slow gateway calls never hold DB connections or locks (R3 G2).
        let (
            target_user_id,
            target_period_start,
            base_version,
            target_version,
            is_create,
            was_enabled,
            any_ancestor_disabled,
            effective_limit,
            effective_enabled,
        ) = {
            let mut tx = self
                .deps
                .store
                .engine_tx()
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
            store::lock_budget_xact(&mut tx, req.org.as_str(), &req.id)
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;

            // Compare an existing mutation key BEFORE checking version (§8.4 step 1).
            let existing_pending = if let Some(existing_mut) =
                store::get_mutation(&mut tx, req.org.as_str(), &req.id, key_digest)
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?
            {
                if existing_mut.request_digest != request_digest {
                    return Err(PutAttempt::Problem(
                        Problem::new(ProblemKind::Conflict)
                            .with_detail(
                                "Idempotency-Key was already used for a different budget mutation",
                            )
                            .with_extra("code", json!("idempotency_conflict")),
                    ));
                }
                if existing_mut.state == "applied" {
                    if let Some(ref saved) = existing_mut.result_json
                        && let Ok(view) = serde_json::from_value::<BudgetView>(saved.clone())
                    {
                        tx.commit()
                            .await
                            .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                        return Ok(view);
                    }
                    if let Some(row) = store::get(&mut tx, req.org.as_str(), &req.id)
                        .await
                        .map_err(|e| PutAttempt::Problem(unavailable(e)))?
                    {
                        let view = build_view(&mut tx, &row)
                            .await
                            .map_err(PutAttempt::Problem)?;
                        tx.commit()
                            .await
                            .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                        return Ok(view);
                    }
                }
                if existing_mut.state == "refused" {
                    return Err(PutAttempt::Problem(
                        Problem::new(ProblemKind::PreconditionFailed)
                            .with_detail("previous mutation with this Idempotency-Key was refused"),
                    ));
                }
                // `pending`: this exact key already won Phase 1 before a
                // transient provider failure or lost response — recover it!
                Some(existing_mut)
            } else {
                None
            };

            // Lock existing budget row (if any) and check ancestors.
            let mut locked =
                store::lock_sorted(&mut tx, req.org.as_str(), std::slice::from_ref(&req.id))
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
            let existing = locked.pop();

            let effective_parent = existing
                .as_ref()
                .and_then(|r| r.parent_id.as_deref())
                .or(req.parent_id.as_deref());
            let anc_disabled = if let Some(parent_id) = effective_parent {
                any_ancestor_disabled_in_tx(&mut tx, req.org.as_str(), parent_id)
                    .await
                    .map_err(PutAttempt::Problem)?
            } else {
                false
            };

            if let Some(pending) = existing_pending {
                if let Some(mut row) = existing {
                    if let Some(rotated) = maybe_rotate_in_tx(&mut tx, &row, now)
                        .await
                        .map_err(PutAttempt::Problem)?
                    {
                        row = rotated;
                    }
                    let is_create_recovery = req.if_none_match
                        && pending.version == 1
                        && row.version == 1
                        && row.last_mutation_key.as_deref() == Some(req.idempotency_key.as_str())
                        && row.provider_state != "synced";
                    if req.if_none_match && !is_create_recovery {
                        store::finish_mutation(
                            &mut tx,
                            req.org.as_str(),
                            &req.id,
                            key_digest,
                            "refused",
                            row.version,
                            row.period_start,
                            req.limit_microusd,
                        )
                        .await
                        .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                        tx.commit()
                            .await
                            .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                        return Err(PutAttempt::Problem(
                            Problem::new(ProblemKind::PreconditionFailed)
                                .with_detail(format!("budget {} already exists", req.id))
                                .with_extra("currentVersion", json!(row.version)),
                        ));
                    }
                    if let Some(expected_ver) = req.if_match
                        && expected_ver != row.version
                    {
                        store::finish_mutation(
                            &mut tx,
                            req.org.as_str(),
                            &req.id,
                            key_digest,
                            "refused",
                            row.version,
                            row.period_start,
                            req.limit_microusd,
                        )
                        .await
                        .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                        tx.commit()
                            .await
                            .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                        return Err(PutAttempt::Problem(
                            Problem::new(ProblemKind::PreconditionFailed)
                                .with_detail(format!(
                                    "budget {} version mismatch: expected {expected_ver}, current {}",
                                    req.id, row.version
                                ))
                                .with_extra("currentVersion", json!(row.version)),
                        ));
                    }
                    if let Some(expected_start) = req.if_period_start
                        && row.period_start != Some(expected_start)
                    {
                        store::finish_mutation(
                            &mut tx,
                            req.org.as_str(),
                            &req.id,
                            key_digest,
                            "refused",
                            row.version,
                            row.period_start,
                            req.limit_microusd,
                        )
                        .await
                        .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                        tx.commit()
                            .await
                            .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                        return Err(PutAttempt::Problem(
                            Problem::new(ProblemKind::PreconditionFailed).with_detail(format!(
                                "budget {} period start mismatch: expected {}, active {:?}",
                                req.id, expected_start, row.period_start
                            )),
                        ));
                    }
                    let eff_enabled = fund_override
                        .map(|(_, en)| en.unwrap_or(row.enabled))
                        .unwrap_or(req.enabled);
                    let eff_limit = if let Some((Some(add), _)) = fund_override {
                        if row.version + 1 != pending.version {
                            let recomputed =
                                row.limit_microusd.checked_add(add).ok_or_else(|| {
                                    PutAttempt::Problem(invalid("funded limit overflows i64"))
                                })?;
                            store::update_pending_mutation(
                                &mut tx,
                                req.org.as_str(),
                                &req.id,
                                key_digest,
                                row.version + 1,
                                row.period_start,
                                recomputed,
                            )
                            .await
                            .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                            recomputed
                        } else {
                            pending.limit_microusd
                        }
                    } else if fund_override.is_some() {
                        pending.limit_microusd
                    } else {
                        req.limit_microusd
                    };
                    store::set_provider_state(&mut tx, req.org.as_str(), &req.id, "pending")
                        .await
                        .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                    tx.commit()
                        .await
                        .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                    (
                        row.litellm_user_id,
                        row.period_start,
                        row.version,
                        if is_create_recovery {
                            1
                        } else {
                            row.version + 1
                        },
                        is_create_recovery,
                        row.enabled,
                        anc_disabled,
                        eff_limit,
                        eff_enabled,
                    )
                } else {
                    if fund_override.is_some() {
                        return Err(PutAttempt::Problem(not_found(&req.id)));
                    }
                    let (period_start, period_end) = req.period.bounds(now);
                    let user_id =
                        litellm_user_id(req.org.as_str(), &req.id, req.period, period_start);
                    store::insert(
                        &mut tx,
                        &store::NewBudget {
                            org_id: req.org.as_str(),
                            id: &req.id,
                            parent_id: req.parent_id.as_deref(),
                            period: req.period.as_str(),
                            period_start,
                            period_end,
                            limit_microusd: req.limit_microusd,
                            enabled: req.enabled,
                            last_mutation_key: Some(&req.idempotency_key),
                            provider_state: "pending",
                            litellm_user_id: &user_id,
                            created_by: &principal.sub(),
                        },
                    )
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                    tx.commit()
                        .await
                        .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                    (
                        user_id,
                        period_start,
                        1,
                        1,
                        true,
                        false,
                        anc_disabled,
                        req.limit_microusd,
                        req.enabled,
                    )
                }
            } else if let Some(mut row) = existing {
                if let Some(rotated) = maybe_rotate_in_tx(&mut tx, &row, now)
                    .await
                    .map_err(PutAttempt::Problem)?
                {
                    row = rotated;
                }
                if req.if_none_match {
                    store::insert_pending_mutation(
                        &mut tx,
                        req.org.as_str(),
                        &req.id,
                        key_digest,
                        &req.idempotency_key,
                        request_digest,
                        row.version,
                        row.period_start,
                        req.limit_microusd,
                    )
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                    store::finish_mutation(
                        &mut tx,
                        req.org.as_str(),
                        &req.id,
                        key_digest,
                        "refused",
                        row.version,
                        row.period_start,
                        req.limit_microusd,
                    )
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                    tx.commit()
                        .await
                        .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                    return Err(PutAttempt::Problem(
                        Problem::new(ProblemKind::PreconditionFailed)
                            .with_detail(format!("budget {} already exists", req.id))
                            .with_extra("currentVersion", json!(row.version)),
                    ));
                }
                if let Some(expected_ver) = req.if_match
                    && expected_ver != row.version
                {
                    store::insert_pending_mutation(
                        &mut tx,
                        req.org.as_str(),
                        &req.id,
                        key_digest,
                        &req.idempotency_key,
                        request_digest,
                        row.version,
                        row.period_start,
                        req.limit_microusd,
                    )
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                    store::finish_mutation(
                        &mut tx,
                        req.org.as_str(),
                        &req.id,
                        key_digest,
                        "refused",
                        row.version,
                        row.period_start,
                        req.limit_microusd,
                    )
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                    tx.commit()
                        .await
                        .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                    return Err(PutAttempt::Problem(
                        Problem::new(ProblemKind::PreconditionFailed)
                            .with_detail(format!(
                                "budget {} version mismatch: expected {expected_ver}, current {}",
                                req.id, row.version
                            ))
                            .with_extra("currentVersion", json!(row.version)),
                    ));
                }
                if let Some(expected_start) = req.if_period_start
                    && row.period_start != Some(expected_start)
                {
                    return Err(PutAttempt::Problem(
                        Problem::new(ProblemKind::PreconditionFailed)
                            .with_detail(format!(
                                "budget {} period start mismatch: expected {}, current {:?}",
                                req.id, expected_start, row.period_start
                            ))
                            .with_extra("currentVersion", json!(row.version)),
                    ));
                }
                if fund_override.is_none() {
                    if row.period != req.period.as_str() {
                        return Err(PutAttempt::Problem(invalid(format!(
                            "cannot change budget {} period from {} to {}; create a new budget",
                            req.id, row.period, req.period
                        ))));
                    }
                    if req.parent_id.is_some() && req.parent_id != row.parent_id {
                        return Err(PutAttempt::Problem(invalid(
                            "cannot change budget parentId after creation",
                        )));
                    }
                }

                let eff_enabled = fund_override
                    .map(|(_, en)| en.unwrap_or(row.enabled))
                    .unwrap_or(req.enabled);
                let eff_limit = match fund_override {
                    Some((Some(add), _)) => {
                        row.limit_microusd.checked_add(add).ok_or_else(|| {
                            PutAttempt::Problem(invalid("funded limit overflows i64"))
                        })?
                    }
                    _ => req.limit_microusd,
                };

                store::insert_pending_mutation(
                    &mut tx,
                    req.org.as_str(),
                    &req.id,
                    key_digest,
                    &req.idempotency_key,
                    request_digest,
                    row.version + 1,
                    row.period_start,
                    eff_limit,
                )
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                store::set_provider_state(&mut tx, req.org.as_str(), &req.id, "pending")
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                tx.commit()
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                (
                    row.litellm_user_id,
                    row.period_start,
                    row.version,
                    row.version + 1,
                    false,
                    row.enabled,
                    anc_disabled,
                    eff_limit,
                    eff_enabled,
                )
            } else {
                if fund_override.is_some() {
                    return Err(PutAttempt::Problem(not_found(&req.id)));
                }
                // Creating a new budget.
                if let Some(expected_ver) = req.if_match
                    && expected_ver != 0
                {
                    return Err(PutAttempt::Problem(
                        Problem::new(ProblemKind::PreconditionFailed).with_detail(format!(
                            "budget {} does not exist (expected version {expected_ver})",
                            req.id
                        )),
                    ));
                }
                if let Some(parent_id) = &req.parent_id {
                    let chain = store::walk_chain_ids(&mut tx, req.org.as_str(), parent_id)
                        .await
                        .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                    match chain {
                        Ok(ancestors) => {
                            if ancestors.len() >= store::MAX_BUDGET_DEPTH {
                                return Err(PutAttempt::Problem(invalid(format!(
                                    "parent budget chain exceeds maximum depth of {}",
                                    store::MAX_BUDGET_DEPTH
                                ))));
                            }
                        }
                        Err(msg) => {
                            return Err(PutAttempt::Problem(
                                Problem::new(ProblemKind::NotFound)
                                    .with_detail(format!("parent {msg}")),
                            ));
                        }
                    }
                }
                let (period_start, period_end) = req.period.bounds(now);
                if let Some(expected_start) = req.if_period_start
                    && period_start != Some(expected_start)
                {
                    return Err(PutAttempt::Problem(
                        Problem::new(ProblemKind::PreconditionFailed).with_detail(format!(
                            "budget {} period start mismatch: expected {}, active {:?}",
                            req.id, expected_start, period_start
                        )),
                    ));
                }
                let user_id = litellm_user_id(req.org.as_str(), &req.id, req.period, period_start);
                store::insert(
                    &mut tx,
                    &store::NewBudget {
                        org_id: req.org.as_str(),
                        id: &req.id,
                        parent_id: req.parent_id.as_deref(),
                        period: req.period.as_str(),
                        period_start,
                        period_end,
                        limit_microusd: req.limit_microusd,
                        enabled: req.enabled,
                        last_mutation_key: Some(&req.idempotency_key),
                        provider_state: "pending",
                        litellm_user_id: &user_id,
                        created_by: &principal.sub(),
                    },
                )
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                store::insert_pending_mutation(
                    &mut tx,
                    req.org.as_str(),
                    &req.id,
                    key_digest,
                    &req.idempotency_key,
                    request_digest,
                    1,
                    period_start,
                    req.limit_microusd,
                )
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                tx.commit()
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                (
                    user_id,
                    period_start,
                    1,
                    1,
                    true,
                    false,
                    anc_disabled,
                    req.limit_microusd,
                    req.enabled,
                )
            }
        };

        // Phase 2: external LiteLLM sync with ZERO DB locks or connections held!
        let gateway_limit = if effective_enabled && !any_ancestor_disabled {
            effective_limit
        } else {
            0
        };
        let provider_info = match self
            .deps
            .broker
            .model_keys()
            .upsert_shared_user(&target_user_id, gateway_limit)
            .await
        {
            Ok(info) => info,
            Err(err) => {
                warn!(
                    org = %req.org,
                    budget = %req.id,
                    error = %err,
                    "LiteLLM shared-user sync failed; fencing budget"
                );
                if let Ok(mut tx) = self.deps.store.engine_tx().await {
                    let _ = store::lock_budget_xact(&mut tx, req.org.as_str(), &req.id).await;
                    if let Ok(Some(cur)) = store::get(&mut tx, req.org.as_str(), &req.id).await
                        && cur.version == base_version
                    {
                        let _ = store::set_provider_state(
                            &mut tx,
                            req.org.as_str(),
                            &req.id,
                            "unavailable",
                        )
                        .await;
                    }
                    let _ = tx.commit().await;
                }
                return Err(PutAttempt::Problem(
                    Problem::new(ProblemKind::Unavailable)
                        .with_detail(format!("budget provider sync failed for {}: {err}", req.id)),
                ));
            }
        };

        // Phase 3: short transaction taking sorted row locks across `[self, ...ancestors]`
        // to re-verify version AND ancestor enabled state before committing (R3 G2, New 4).
        let (updated, view, descendants, need_anc_refence, anc_disabled_now) = {
            let mut tx = self
                .deps
                .store
                .engine_tx()
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
            store::lock_budget_xact(&mut tx, req.org.as_str(), &req.id)
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;

            // If an identical concurrent retry already applied this mutation, return its snapshot.
            if let Some(existing_mut) =
                store::get_mutation(&mut tx, req.org.as_str(), &req.id, key_digest)
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?
                && existing_mut.state == "applied"
                && let Some(saved) = existing_mut.result_json
                && let Ok(view) = serde_json::from_value::<BudgetView>(saved)
            {
                tx.commit()
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                if existing_mut.limit_microusd != effective_limit {
                    self.resync_gateway_to_committed(&req.org, &req.id).await;
                }
                return Ok(view);
            }

            // Lock self + full ancestor chain in deterministic sorted order so
            // any concurrent `disable` on an ancestor serializes cleanly (R3 G2 New 4).
            let chain_ids = match store::walk_chain_ids(&mut tx, req.org.as_str(), &req.id)
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?
            {
                Ok(ids) => ids,
                Err(_) => vec![req.id.clone()],
            };
            let locked_chain = store::lock_sorted(&mut tx, req.org.as_str(), &chain_ids)
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
            let anc_disabled_now = locked_chain.iter().any(|r| r.id != req.id && !r.enabled);
            let current_row = locked_chain
                .into_iter()
                .find(|r| r.id == req.id)
                .ok_or_else(|| PutAttempt::Problem(not_found(&req.id)))?;

            if !is_create && current_row.version != base_version {
                if retry_on_cas {
                    // Unguarded concurrent `fund`: roll back and retry on the new version!
                    drop(tx);
                    return Err(PutAttempt::RetryCas);
                }
                // Guarded PUT / If-Match conflict: mark this mutation refused,
                // commit, and re-sync the gateway to the committed winner's state
                // so our speculative Phase 2 push never leaves the gateway stale!
                store::finish_mutation(
                    &mut tx,
                    req.org.as_str(),
                    &req.id,
                    key_digest,
                    "refused",
                    current_row.version,
                    current_row.period_start,
                    effective_limit,
                )
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                tx.commit()
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                self.resync_gateway_to_committed(&req.org, &req.id).await;
                return Err(PutAttempt::Problem(
                    Problem::new(ProblemKind::PreconditionFailed)
                        .with_detail(format!(
                            "budget {} changed concurrently (expected version {base_version}, current {})",
                            req.id, current_row.version
                        ))
                        .with_extra("currentVersion", json!(current_row.version)),
                ));
            }

            // If an ancestor became disabled while our Phase 2 pushed a positive
            // limit, mark `pending` in DB and re-fence to 0 right after commit!
            let need_anc_refence = gateway_limit > 0 && anc_disabled_now;
            let commit_provider_state = if need_anc_refence {
                "pending"
            } else {
                "synced"
            };

            let updated = if is_create {
                store::set_provider_state(
                    &mut tx,
                    req.org.as_str(),
                    &req.id,
                    commit_provider_state,
                )
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                store::update_provider_spend(
                    &mut tx,
                    req.org.as_str(),
                    &req.id,
                    provider_info.spend_microusd,
                )
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
                store::get(&mut tx, req.org.as_str(), &req.id)
                    .await
                    .map_err(|e| PutAttempt::Problem(unavailable(e)))?
                    .ok_or_else(|| PutAttempt::Problem(not_found(&req.id)))?
            } else {
                let Some(applied) = store::update_applied_cas(
                    &mut tx,
                    req.org.as_str(),
                    &req.id,
                    base_version,
                    effective_limit,
                    effective_enabled,
                    Some(&req.idempotency_key),
                    commit_provider_state,
                    Some(provider_info.spend_microusd),
                )
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?
                else {
                    if retry_on_cas {
                        drop(tx);
                        return Err(PutAttempt::RetryCas);
                    }
                    return Err(PutAttempt::Problem(
                        Problem::new(ProblemKind::PreconditionFailed).with_detail(format!(
                            "budget {} changed concurrently (expected version {base_version})",
                            req.id
                        )),
                    ));
                };
                applied
            };
            let view = build_view(&mut tx, &updated)
                .await
                .map_err(PutAttempt::Problem)?;
            let view_json = serde_json::to_value(&view).ok();
            store::finish_mutation_with_result(
                &mut tx,
                req.org.as_str(),
                &req.id,
                key_digest,
                "applied",
                if is_create {
                    target_version
                } else {
                    updated.version
                },
                target_period_start,
                updated.limit_microusd,
                view_json.as_ref(),
            )
            .await
            .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
            let descendants =
                if (!effective_enabled && was_enabled) || (effective_enabled && !was_enabled) {
                    store::list_descendants(&mut tx, req.org.as_str(), &req.id)
                        .await
                        .map_err(|e| PutAttempt::Problem(unavailable(e)))?
                } else {
                    Vec::new()
                };
            tx.commit()
                .await
                .map_err(|e| PutAttempt::Problem(unavailable(e)))?;
            (
                updated,
                view,
                descendants,
                need_anc_refence,
                anc_disabled_now,
            )
        };

        // Post-commit gateway convergence (ZERO DB locks held):
        if need_anc_refence {
            // An ancestor disabled concurrently with our positive gateway push;
            // immediately re-fence this child back to 0 at LiteLLM (R3 G2 New 4).
            self.fence_users_or_fail(&req.org, &req.id, std::slice::from_ref(&updated), true)
                .await
                .map_err(PutAttempt::Problem)?;
            if let Ok(mut conn) = self.deps.store.engine_conn().await {
                let _ =
                    store::set_provider_state(&mut conn, req.org.as_str(), &req.id, "synced").await;
            }
        } else if !effective_enabled && was_enabled && !descendants.is_empty() {
            self.fence_users_or_fail(&req.org, &req.id, &descendants, false)
                .await
                .map_err(PutAttempt::Problem)?;
        } else if effective_enabled && !was_enabled && !anc_disabled_now {
            self.restore_enabled_descendants(&req.org, &descendants)
                .await;
        }

        Ok(view)
    }

    /// Re-syncs LiteLLM to the currently committed DB state of `(org, id)` after
    /// a lost CAS race so a speculative gateway write from a losing request
    /// never leaves the gateway diverged from Postgres (R3 G2).
    async fn resync_gateway_to_committed(&self, org: &OrgName, id: &str) {
        for _ in 0..3 {
            let snapshot = {
                let Ok(mut conn) = self.deps.store.engine_conn().await else {
                    return;
                };
                let Ok(Some(row)) = store::get(&mut conn, org.as_str(), id).await else {
                    return;
                };
                let anc_disabled = if let Some(parent_id) = row.parent_id.as_deref() {
                    any_ancestor_disabled_in_tx(&mut conn, org.as_str(), parent_id)
                        .await
                        .unwrap_or(true)
                } else {
                    false
                };
                let desired = if row.enabled && !anc_disabled {
                    row.limit_microusd
                } else {
                    0
                };
                (row.version, row.litellm_user_id, desired)
            };
            let _ = self
                .deps
                .broker
                .model_keys()
                .upsert_shared_user(&snapshot.1, snapshot.2)
                .await;
            let stable = match self.deps.store.engine_conn().await {
                Ok(mut conn) => store::get(&mut conn, org.as_str(), id)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|r| r.version == snapshot.0),
                Err(_) => true,
            };
            if stable {
                return;
            }
        }
    }

    async fn restore_enabled_descendants(&self, org: &OrgName, descendants: &[store::BudgetRow]) {
        for desc in descendants {
            if !desc.enabled {
                continue;
            }
            let all_ancestors_enabled = match self.deps.store.engine_conn().await {
                Ok(mut conn) => {
                    match store::walk_chain_ids(&mut conn, org.as_str(), &desc.id).await {
                        Ok(Ok(chain)) => {
                            let mut enabled = true;
                            for aid in &chain {
                                if let Ok(Some(arow)) =
                                    store::get(&mut conn, org.as_str(), aid).await
                                    && !arow.enabled
                                {
                                    enabled = false;
                                    break;
                                }
                            }
                            enabled
                        }
                        _ => false,
                    }
                }
                Err(_) => false,
            };
            if all_ancestors_enabled
                && let Err(err) = self
                    .deps
                    .broker
                    .model_keys()
                    .upsert_shared_user(&desc.litellm_user_id, desc.limit_microusd)
                    .await
            {
                warn!(%org, budget = %desc.id, error = %err, "failed to restore descendant shared user limit");
            }
        }
    }

    /// Reads one budget (`GET /v1/orgs/{org}/budgets/{id}`).
    pub async fn get(
        &self,
        principal: &Principal,
        org: &OrgName,
        id: &str,
    ) -> Result<BudgetView, Problem> {
        require_org_access(principal, org, false)?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let mut row = store::get(&mut tx, org.as_str(), id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(id))?;
        if let Some(rotated) = maybe_rotate_in_tx(&mut tx, &row, Utc::now()).await? {
            row = rotated;
        }
        let user_id = row.litellm_user_id.clone();
        tx.commit().await.map_err(unavailable)?;

        // Refresh provider spend best-effort from LiteLLM `/user/info`.
        if let Ok(Some(info)) = self
            .deps
            .broker
            .model_keys()
            .shared_user_info(&user_id)
            .await
            && let Ok(mut tx) = self.deps.store.engine_tx().await
        {
            let _ =
                store::update_provider_spend(&mut tx, org.as_str(), id, info.spend_microusd).await;
            let _ = tx.commit().await;
        }

        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let fresh = store::get(&mut conn, org.as_str(), id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(id))?;
        build_view(&mut conn, &fresh).await
    }

    /// Lists all budgets in an organization (`GET /v1/orgs/{org}/budgets`).
    pub async fn list(
        &self,
        principal: &Principal,
        org: &OrgName,
    ) -> Result<Vec<BudgetView>, Problem> {
        require_org_access(principal, org, false)?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let rows = store::list(&mut conn, org.as_str())
            .await
            .map_err(unavailable)?;
        let mut views = Vec::with_capacity(rows.len());
        for row in &rows {
            views.push(build_view(&mut conn, row).await?);
        }
        Ok(views)
    }

    /// Funds a budget (`POST /v1/orgs/{org}/budgets/{id}:fund`), raising or setting
    /// its limit and re-syncing LiteLLM atomically under the per-budget mutation lock.
    ///
    /// Requires a non-empty `Idempotency-Key` so client retries never double-apply
    /// an incremental `addMicrousd` top-up (§8.4, 1.1).
    pub async fn fund(
        &self,
        principal: &Principal,
        org: &OrgName,
        id: &str,
        req: &FundBudget,
    ) -> Result<BudgetView, Problem> {
        require_org_access(principal, org, true)?;
        validate_budget_id(id).map_err(invalid)?;
        let Some(idem_key) = req
            .idempotency_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
        else {
            return Err(invalid("Idempotency-Key is required for budget fund"));
        };
        match (req.limit_microusd, req.add_microusd) {
            (Some(limit), None) if limit >= 0 => {}
            (Some(_), None) => return Err(invalid("limitMicrousd must be non-negative")),
            (None, Some(add)) if add > 0 => {}
            (None, Some(_)) => return Err(invalid("addMicrousd must be positive")),
            _ => {
                return Err(invalid(
                    "specify exactly one of limitMicrousd or addMicrousd",
                ));
            }
        }

        let key_digest = idempotency::key_digest(&idem_key);
        let request_digest = idempotency::request_hash(&json!({
            "op": "fund",
            "id": id,
            "limitMicrousd": req.limit_microusd,
            "addMicrousd": req.add_microusd,
            "enabled": req.enabled,
            "ifMatch": req.if_match,
        }));

        // Optimistic CAS retry loop using ONLY short transaction-scoped locks
        // (zero connections or locks held across LiteLLM I/O, so contended
        // unguarded funds queue/converge cleanly instead of deadlocking or 503ing, R3 G2).
        // `add_microusd` is evaluated INSIDE `put_once` Phase 1's locked transaction
        // alongside `base_version`, so two concurrent top-ups can never lose an increment.
        let put_req = PutBudget {
            org: org.clone(),
            id: id.to_owned(),
            parent_id: None,
            period: BudgetPeriod::Lifetime,
            limit_microusd: req.limit_microusd.unwrap_or(0),
            enabled: req.enabled.unwrap_or(true),
            idempotency_key: idem_key,
            if_none_match: false,
            if_match: req.if_match,
            if_period_start: None,
        };
        let retry_on_cas = req.if_match.is_none();
        let jitter_seed = key_digest.as_bytes().first().copied().unwrap_or(0) as u64;
        for attempt in 0..256usize {
            match self
                .put_once(
                    principal,
                    &put_req,
                    &key_digest,
                    &request_digest,
                    Some((req.add_microusd, req.enabled)),
                    retry_on_cas,
                )
                .await
            {
                Ok(view) => return Ok(view),
                Err(PutAttempt::Problem(p)) => return Err(p),
                Err(PutAttempt::RetryCas) => {
                    // Brief jittered backoff before retrying against the new version.
                    let delay_ms = 2 + (((attempt as u64) * 5 + jitter_seed) % 17);
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                }
            }
        }
        Err(Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("budget {id} fund exceeded contention retries")))
    }

    /// Disables a budget immediately (`POST /v1/orgs/{org}/budgets/{id}:disable`),
    /// stopping all paid admissions AND fencing the LiteLLM shared user for this
    /// budget and every descendant so live virtual keys stop paid work in one call (1.9).
    pub async fn disable(
        &self,
        principal: &Principal,
        org: &OrgName,
        id: &str,
    ) -> Result<BudgetView, Problem> {
        require_org_access(principal, org, true)?;
        let (row, descendants) = {
            let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
            // Lock self AND all descendants in deterministic sorted order inside
            // this single transaction so no concurrent child PUT/fund can commit
            // without seeing `parent.enabled = false` (R3 G2 New 4).
            let mut locked_ids: Vec<String> = Vec::new();
            let descendants = loop {
                let desc = store::list_descendants(&mut tx, org.as_str(), id)
                    .await
                    .map_err(unavailable)?;
                let mut wanted: Vec<String> = Vec::with_capacity(1 + desc.len());
                wanted.push(id.to_owned());
                wanted.extend(desc.iter().map(|d| d.id.clone()));
                wanted.sort();
                wanted.dedup();
                if wanted == locked_ids {
                    break desc;
                }
                let _ = store::lock_sorted(&mut tx, org.as_str(), &wanted)
                    .await
                    .map_err(unavailable)?;
                locked_ids = wanted;
            };
            let row = store::disable(&mut tx, org.as_str(), id)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| not_found(id))?;
            store::set_provider_state(&mut tx, org.as_str(), id, "pending")
                .await
                .map_err(unavailable)?;
            tx.commit().await.map_err(unavailable)?;
            (row, descendants)
        };

        // Fence LiteLLM shared users on self and every descendant concurrently
        // (`max_budget = 0`) with ZERO DB connections held. If ANY fence fails,
        // mark affected rows `provider_state = "unavailable"` and return 503 (R2 §2.2).
        let mut targets = Vec::with_capacity(1 + descendants.len());
        targets.push(row);
        targets.extend(descendants);
        self.fence_users_or_fail(org, id, &targets, true).await?;

        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        store::set_provider_state(&mut conn, org.as_str(), id, "synced")
            .await
            .map_err(unavailable)?;
        let fresh = store::get(&mut conn, org.as_str(), id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(id))?;
        build_view(&mut conn, &fresh).await
    }

    /// Concurrently fences LiteLLM shared users (`max_budget = 0`) for `targets`.
    /// On any failure, marks failed budgets and `root_id` as `provider_state = "unavailable"`
    /// and returns `503 Unavailable` (R2 §2.2).
    async fn fence_users_or_fail(
        &self,
        org: &OrgName,
        root_id: &str,
        targets: &[store::BudgetRow],
        include_root_in_targets: bool,
    ) -> Result<(), Problem> {
        let sem = Arc::new(tokio::sync::Semaphore::new(8));
        let mut set = tokio::task::JoinSet::new();
        for b in targets {
            let broker = self.deps.broker.clone();
            let sem = Arc::clone(&sem);
            let bid = b.id.clone();
            let uid = b.litellm_user_id.clone();
            set.spawn(async move {
                let _permit = sem.acquire_owned().await.expect("semaphore open");
                let res = broker
                    .model_keys()
                    .upsert_shared_user(&uid, 0)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string());
                (bid, uid, res)
            });
        }
        let mut results: Vec<(String, String, Result<(), String>)> =
            Vec::with_capacity(targets.len());
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok(item) => results.push(item),
                Err(err) => results.push((
                    root_id.to_owned(),
                    String::new(),
                    Err(format!("fence task panicked: {err}")),
                )),
            }
        }

        let mut failed: Vec<(String, String)> = Vec::new();
        for (bid, uid, res) in results {
            if let Err(err) = res {
                warn!(%org, budget = %bid, user_id = %uid, error = %err, "failed to fence LiteLLM shared user");
                failed.push((bid, err));
            }
        }
        if !failed.is_empty() {
            if let Ok(mut tx) = self.deps.store.engine_tx().await {
                if !include_root_in_targets || !failed.iter().any(|(bid, _)| bid == root_id) {
                    let _ =
                        store::set_provider_state(&mut tx, org.as_str(), root_id, "unavailable")
                            .await;
                }
                for (bid, _) in &failed {
                    let _ =
                        store::set_provider_state(&mut tx, org.as_str(), bid, "unavailable").await;
                }
                let _ = tx.commit().await;
            }
            let summary: Vec<String> = failed
                .into_iter()
                .map(|(bid, err)| format!("{bid}: {err}"))
                .collect();
            return Err(Problem::new(ProblemKind::Unavailable).with_detail(format!(
                "budget {root_id} disabled in store but gateway fencing failed: {}",
                summary.join("; ")
            )));
        }
        Ok(())
    }

    /// Reads a recorded mutation status (`GET /v1/orgs/{org}/budgets/{id}/mutations/{key_digest}`).
    pub async fn get_mutation(
        &self,
        principal: &Principal,
        org: &OrgName,
        id: &str,
        key_digest: &str,
    ) -> Result<BudgetMutationView, Problem> {
        require_org_access(principal, org, false)?;
        if key_digest.len() != 64
            || !key_digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid(
                "key_digest must be a 64-character lowercase hexadecimal SHA-256 digest",
            ));
        }
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let row = store::get_mutation(&mut conn, org.as_str(), id, key_digest)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("no mutation found for budget {id}"))
            })?;
        Ok(BudgetMutationView {
            state: row.state,
            request_digest: row.request_digest,
            version: row.version,
            period_start: row.period_start,
            limit_microusd: row.limit_microusd.to_string(),
        })
    }

    /// Reads the cursor-paged cost feed (`GET /v1/orgs/{org}/budgets/{id}/costs`, §8.5).
    pub async fn list_costs(
        &self,
        principal: &Principal,
        org: &OrgName,
        id: &str,
        query: &CostFeedQuery,
    ) -> Result<CostFeedPage, Problem> {
        require_org_access(principal, org, false)?;
        let limit = query.limit.unwrap_or(DEFAULT_COST_PAGE_LIMIT);
        if limit == 0 || limit > MAX_COST_PAGE_LIMIT {
            return Err(invalid(format!(
                "limit must be between 1 and {MAX_COST_PAGE_LIMIT}"
            )));
        }
        let cursor = match &query.after {
            Some(raw) => Some(decode_cursor(raw)?),
            None => None,
        };

        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        if store::get(&mut conn, org.as_str(), id)
            .await
            .map_err(unavailable)?
            .is_none()
        {
            return Err(not_found(id));
        }

        let current_max = store::max_cost_seq(&mut conn, org.as_str(), id)
            .await
            .map_err(unavailable)?;
        let after_seq = cursor.as_ref().map(|c| c.seq).unwrap_or(0);
        let snap_cap = if let Some(c) = &cursor {
            c.snap
        } else if query.snapshot {
            Some(current_max)
        } else {
            None
        };

        let fetch_limit = i64::from(limit) + 1;
        let mut rows = store::list_cost_entries(
            &mut conn,
            org.as_str(),
            id,
            after_seq,
            snap_cap,
            fetch_limit,
        )
        .await
        .map_err(unavailable)?;
        let has_more = rows.len() > limit as usize;
        if has_more {
            rows.truncate(limit as usize);
        }
        let next = if has_more {
            rows.last().map(|last| {
                encode_cursor(&CostCursor {
                    seq: last.seq,
                    snap: snap_cap,
                })
            })
        } else {
            None
        };
        let watermark_seq = snap_cap.unwrap_or(current_max);
        let watermark = encode_cursor(&CostCursor {
            seq: watermark_seq,
            snap: None,
        });
        let items = rows
            .into_iter()
            .map(|r| CostFeedItem {
                seq: r.seq,
                org: r.org_id,
                budget_id: r.budget_id,
                task_id: r.task_id,
                label: r.label,
                operation: r.operation,
                version: r.version.to_string(),
                amount_microusd: r.amount_microusd.to_string(),
                is_final: r.is_final,
                period_start: r.period_start,
                created_at: r.created_at,
            })
            .collect();
        Ok(CostFeedPage {
            items,
            next,
            watermark,
        })
    }
}

/// The problem a kernel budget refusal answers with.
fn refusal_problem(
    refusal: kernel::Refusal,
    chain: &[String],
    rows: &HashMap<String, store::BudgetRow>,
    accounts: &[kernel::Account],
    budget_id: &str,
) -> Problem {
    match refusal {
        kernel::Refusal::Disabled(i) => Problem::new(ProblemKind::BudgetExceeded)
            .with_detail(format!("budget {} is disabled", chain[i]))
            .with_extra("code", json!("budget_disabled"))
            .with_extra("budgetId", json!(&chain[i])),
        kernel::Refusal::Unsynced(i) => Problem::new(ProblemKind::Unavailable)
            .with_detail(format!(
                "budget {} provider enforcement is {}",
                chain[i], rows[&chain[i]].provider_state
            ))
            .with_extra("code", json!("budget_unavailable"))
            .with_extra("budgetId", json!(&chain[i])),
        kernel::Refusal::Exhausted { index, remaining } => {
            let a = &accounts[index];
            Problem::new(ProblemKind::BudgetExceeded)
                .with_detail(format!(
                    "budget {} is exhausted (limit {} micro-USD, used {} micro-USD, reserved {} micro-USD)",
                    chain[index], a.limit, a.reported(), a.reserved
                ))
                .with_extra("code", json!("budget_exhausted"))
                .with_extra("budgetId", json!(&chain[index]))
                .with_extra("remainingMicrousd", json!(remaining.to_string()))
        }
        kernel::Refusal::Empty | kernel::Refusal::Insufficient => {
            Problem::new(ProblemKind::BudgetExceeded)
                .with_detail(format!(
                    "budget {budget_id} has insufficient remaining balance"
                ))
                .with_extra("code", json!("budget_exhausted"))
                .with_extra("budgetId", json!(budget_id))
        }
    }
}

/// Reserves spend across `budget_id` and every ancestor in its parent chain
/// under sorted `FOR UPDATE` row locks (`00-read-first.md` §0.2 item 9).
///
/// Mirrors the swarm reservation algorithm, extended cleanly to an arbitrary
/// budget tree:
/// - Every budget in the chain must exist, be `enabled`, and have
///   `provider_state == "synced"`.
/// - Effective reservation cap = `min(requested_cap, min(remaining across chain))`.
/// - Fails with `402 BudgetExceeded` if any ancestor is disabled or exhausted.
pub async fn reserve_for_task(
    conn: &mut PgConnection,
    org: &OrgName,
    budget_id: &str,
    task_id: &TaskId,
    requested_cap_microusd: Option<i64>,
) -> Result<BudgetReservation, Problem> {
    let chain = store::walk_chain_ids(conn, org.as_str(), budget_id)
        .await
        .map_err(unavailable)?
        .map_err(|msg| Problem::new(ProblemKind::NotFound).with_detail(msg))?;
    let locked = store::lock_sorted(conn, org.as_str(), &chain)
        .await
        .map_err(unavailable)?;
    if locked.len() != chain.len() {
        return Err(Problem::new(ProblemKind::NotFound).with_detail(format!(
            "budget {budget_id} or one of its parents was not found"
        )));
    }

    let now = Utc::now();
    let mut rows_by_id: HashMap<String, store::BudgetRow> = HashMap::with_capacity(locked.len());
    for mut row in locked {
        if let Some(rotated) = maybe_rotate_in_tx(conn, &row, now).await? {
            row = rotated;
        }
        rows_by_id.insert(row.id.clone(), row);
    }

    // The kernel decides the reservation (INV-BUDGET-1); this gathers the
    // chain and names the refusal.
    let mut accounts = Vec::with_capacity(chain.len());
    for id in &chain {
        let row = &rows_by_id[id];
        let reserved = store::sum_reserved(conn, org.as_str(), &row.id)
            .await
            .map_err(unavailable)?;
        accounts.push(kernel::Account {
            enabled: row.enabled,
            synced: row.provider_state == "synced",
            limit: row.limit_microusd,
            settled: row.settled_microusd,
            provider: row.provider_spend_microusd,
            reserved,
        });
    }
    let effective_cap = kernel::reserve(
        &accounts,
        requested_cap_microusd,
        DEFAULT_RESERVATION_MICROUSD,
    )
    .map_err(|refusal| refusal_problem(refusal, &chain, &rows_by_id, &accounts, budget_id))?;

    for id in &chain {
        store::insert_reservation_leg(conn, task_id, org.as_str(), id, effective_cap)
            .await
            .map_err(unavailable)?;
    }

    let leaf = &rows_by_id[budget_id];
    Ok(BudgetReservation {
        budget_id: leaf.id.clone(),
        litellm_user_id: leaf.litellm_user_id.clone(),
        limit_microusd: leaf.limit_microusd,
        effective_cap_microusd: effective_cap,
        period_start: leaf.period_start,
    })
}

/// Checks that a task's bound budget (and all its ancestors) are still enabled
/// and synced before minting a LiteLLM virtual key, and returns the shared-user
/// info + turn cap.
pub(crate) async fn active_mint_info(
    conn: &mut PgConnection,
    org: &OrgName,
    budget_id: &str,
    task_id: &TaskId,
) -> Result<BudgetMintInfo, Problem> {
    let chain = store::walk_chain_ids(conn, org.as_str(), budget_id)
        .await
        .map_err(unavailable)?
        .map_err(|msg| Problem::new(ProblemKind::NotFound).with_detail(msg))?;
    let now = Utc::now();
    let mut leaf_row = None;
    let mut accounts = Vec::with_capacity(chain.len());
    let mut provider_states = Vec::with_capacity(chain.len());
    for id in &chain {
        let mut row = store::get(conn, org.as_str(), id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(id))?;
        if let Some(rotated) = maybe_rotate_in_tx(conn, &row, now).await? {
            row = rotated;
        }
        // A turn spends against its own reservation: no `reserved` here.
        accounts.push(kernel::Account {
            enabled: row.enabled,
            synced: row.provider_state == "synced",
            limit: row.limit_microusd,
            settled: row.settled_microusd,
            provider: row.provider_spend_microusd,
            reserved: 0,
        });
        provider_states.push(row.provider_state.clone());
        if id == budget_id {
            leaf_row = Some(row);
        }
    }
    let reservation = store::get_task_reservation(conn, task_id, org.as_str(), budget_id)
        .await
        .map_err(unavailable)?
        .map(|(amt, _)| amt);
    // The kernel bounds the turn cap (INV-BUDGET-5).
    let turn_cap = kernel::turn_cap(&accounts, reservation).map_err(|refusal| match refusal {
        kernel::Refusal::Disabled(i) => Problem::new(ProblemKind::BudgetExceeded)
            .with_detail(format!("budget {} is disabled", chain[i]))
            .with_extra("code", json!("budget_disabled")),
        kernel::Refusal::Unsynced(i) => {
            Problem::new(ProblemKind::Unavailable).with_detail(format!(
                "budget {} provider enforcement is {}",
                chain[i], provider_states[i]
            ))
        }
        kernel::Refusal::Exhausted { index, .. } => Problem::new(ProblemKind::BudgetExceeded)
            .with_detail(format!("budget {} is exhausted", chain[index]))
            .with_extra("code", json!("budget_exhausted")),
        kernel::Refusal::Empty | kernel::Refusal::Insufficient => not_found(budget_id),
    })?;
    let leaf = leaf_row.ok_or_else(|| not_found(budget_id))?;
    Ok(BudgetMintInfo {
        budget_id: leaf.id,
        litellm_user_id: leaf.litellm_user_id,
        limit_microusd: leaf.limit_microusd,
        turn_cap_microusd: turn_cap,
        period_start: leaf.period_start,
    })
}

/// Records a task's cumulative direct cost in `budget_cost_entries`, settles its
/// reservation legs when `is_final`, rolls the delta up `settled_microusd` along
/// the ancestor chain, and writes a `daimyo.task.cost.v1` outbox wake (§8.5).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_task_cost_in_tx(
    conn: &mut PgConnection,
    org: &OrgName,
    budget_id: &str,
    task_id: &TaskId,
    label: Option<&str>,
    operation: Option<&str>,
    amount_microusd: i64,
    is_final: bool,
    period_start: Option<DateTime<Utc>>,
) -> Result<Option<store::BudgetCostEntryRow>, Problem> {
    let amount_microusd = amount_microusd.max(0);
    let chain = store::walk_chain_ids(conn, org.as_str(), budget_id)
        .await
        .map_err(unavailable)?
        .map_err(|msg| Problem::new(ProblemKind::NotFound).with_detail(msg))?;
    let locked = store::lock_sorted(conn, org.as_str(), &chain)
        .await
        .map_err(unavailable)?;

    let prev = store::latest_task_cost(conn, org.as_str(), budget_id, task_id)
        .await
        .map_err(unavailable)?;
    // The kernel decides what a reading does (INV-BUDGET-3): final entries
    // are immutable, unchanged readings write nothing, deltas never double count.
    let latest = prev.map(|(version, amount, is_final)| kernel::CostEntry {
        version,
        amount,
        is_final,
    });
    let (next_version, amount_microusd, delta) =
        match kernel::cost_step(latest, amount_microusd, is_final) {
            kernel::CostStep::Closed { settle_legs } => {
                // Still ensure any stale reservation leg is settled.
                if settle_legs {
                    let _ = store::settle_task_reservations(conn, task_id).await;
                }
                return Ok(None);
            }
            kernel::CostStep::Unchanged => return Ok(None),
            kernel::CostStep::Record {
                version,
                amount,
                delta,
                settle_legs,
            } => {
                if settle_legs {
                    store::settle_task_reservations(conn, task_id)
                        .await
                        .map_err(unavailable)?;
                }
                (version, amount, delta)
            }
        };
    if delta != 0 {
        for row in &locked {
            // Late charges from an earlier period stay attributed to their original
            // period in `budget_cost_entries` without distorting a rotated period's counter.
            let same_period = row.period == "lifetime"
                || period_start.is_none()
                || row.period_start == period_start;
            if same_period {
                store::add_settled(conn, org.as_str(), &row.id, delta)
                    .await
                    .map_err(unavailable)?;
            }
        }
    }

    let entry = store::insert_cost_entry(
        conn,
        org.as_str(),
        budget_id,
        task_id,
        label,
        operation,
        next_version,
        amount_microusd,
        is_final,
        period_start,
    )
    .await
    .map_err(unavailable)?;

    let payload = json!({
        "type": COST_EVENT_TYPE,
        "org": org.as_str(),
        "budgetId": budget_id,
        "label": label,
        "operation": operation,
        "taskId": task_id.as_str(),
        "version": next_version.to_string(),
        "amountMicrousd": amount_microusd.to_string(),
        "final": is_final,
    });
    let event = CloudEvent::new(
        format!("/orgs/{org}/budgets/{budget_id}"),
        format!("tasks/{task_id}"),
        COST_EVENT_TYPE,
        entry.seq,
        payload,
    );
    let subject = format!("daimyo.{org}.costs.tasks.{task_id}");
    outbox::insert(
        conn,
        org.as_str(),
        &subject,
        &serde_json::to_value(&event).expect("cost event serializes"),
    )
    .await
    .map_err(unavailable)?;

    Ok(Some(entry))
}

/// Reconciles all recorded LiteLLM virtual keys for a budget-bound task via
/// `/key/info` and `/user/info`, writing a new versioned cost feed entry and
/// settling reservations on `is_final` (§8.5).
pub(crate) async fn reconcile_task_budget(
    deps: &EngineDeps,
    org: &OrgName,
    task_id: &TaskId,
    is_final: bool,
) -> Result<bool, Problem> {
    let (had_budget, _) = reconcile_task_budget_inner(deps, org, task_id, is_final, false).await?;
    Ok(had_budget)
}

/// Like [`reconcile_task_budget`], returning `(had_budget, settled_final)` and
/// allowing callers (the provisional sweeper once `PROVISIONAL_HOLD` has
/// elapsed) to force finality if a LiteLLM key is permanently missing (§8.5).
pub(crate) async fn reconcile_task_budget_with_force(
    deps: &EngineDeps,
    org: &OrgName,
    task_id: &TaskId,
    is_final: bool,
    force_final: bool,
) -> Result<(bool, bool), Problem> {
    reconcile_task_budget_inner(deps, org, task_id, is_final, force_final).await
}

async fn reconcile_task_budget_inner(
    deps: &EngineDeps,
    org: &OrgName,
    task_id: &TaskId,
    is_final: bool,
    force_final: bool,
) -> Result<(bool, bool), Problem> {
    let (accounting, keys) = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        let acct = store::get_task_accounting(&mut conn, task_id)
            .await
            .map_err(unavailable)?;
        let keys = store::list_task_keys(&mut conn, task_id)
            .await
            .map_err(unavailable)?;
        (acct, keys)
    };
    let Some(acct) = accounting else {
        return Ok((false, false));
    };
    let Some(budget_id) = acct.budget_id else {
        return Ok((false, false));
    };

    let mut total_microusd: i64 = 0;
    let mut all_read = true;
    let mut observed_updates: Vec<(String, i64)> = Vec::with_capacity(keys.len());
    let mut period_start = keys.first().and_then(|k| k.period_start);
    let mut user_id = keys.first().map(|k| k.litellm_user_id.clone());

    for k in &keys {
        match deps.broker.model_keys().spend_microusd(&k.key_id).await {
            Ok(Some(spend)) => {
                total_microusd = total_microusd.saturating_add(spend);
                observed_updates.push((k.key_id.clone(), spend));
            }
            Ok(None) => {
                // Missing reading keeps cost provisional (§8.5) unless forced after hold.
                total_microusd = total_microusd.saturating_add(k.spend_microusd);
                all_read = false;
            }
            Err(err) => {
                warn!(%task_id, key_id = %k.key_id, error = %err, "failed to read key spend for budget reconciliation");
                total_microusd = total_microusd.saturating_add(k.spend_microusd);
                all_read = false;
            }
        }
    }

    // Best-effort refresh of provider shared-user cumulative spend.
    if user_id.is_none()
        && let Ok(mut conn) = deps.store.engine_conn().await
        && let Ok(Some(row)) = store::get(&mut conn, org.as_str(), &budget_id).await
    {
        period_start = row.period_start;
        user_id = Some(row.litellm_user_id);
    }
    let provider_spend = match &user_id {
        Some(uid) => deps
            .broker
            .model_keys()
            .shared_user_info(uid)
            .await
            .ok()
            .flatten()
            .map(|info| info.spend_microusd),
        None => None,
    };

    let effective_final = is_final && (keys.is_empty() || all_read || force_final);

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    for (key_id, spend) in &observed_updates {
        store::update_task_key_spend(&mut tx, key_id, *spend, effective_final)
            .await
            .map_err(unavailable)?;
    }
    if effective_final && !all_read {
        // Mark any unreadable keys final when force-finalized past PROVISIONAL_HOLD.
        for k in &keys {
            store::update_task_key_spend(&mut tx, &k.key_id, k.spend_microusd, true)
                .await
                .map_err(unavailable)?;
        }
    }
    if let Some(ps) = provider_spend {
        store::update_provider_spend(&mut tx, org.as_str(), &budget_id, ps)
            .await
            .map_err(unavailable)?;
    }
    record_task_cost_in_tx(
        &mut tx,
        org,
        &budget_id,
        task_id,
        acct.label.as_deref(),
        acct.operation.as_deref(),
        total_microusd,
        effective_final,
        period_start,
    )
    .await?;
    tx.commit().await.map_err(unavailable)?;
    Ok((true, effective_final))
}

/// Creates an internal `Budget` row inside an existing transaction (for swarm
/// and background-session ceilings moving onto the `Budget` resource).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn ensure_internal_budget_in_tx(
    conn: &mut PgConnection,
    org: &OrgName,
    id: &str,
    parent_id: Option<&str>,
    limit_microusd: i64,
    created_by: &str,
) -> Result<store::BudgetRow, Problem> {
    if let Some(existing) = store::get(conn, org.as_str(), id)
        .await
        .map_err(unavailable)?
    {
        return Ok(existing);
    }
    let user_id = litellm_user_id(org.as_str(), id, BudgetPeriod::Lifetime, None);
    store::insert(
        conn,
        &store::NewBudget {
            org_id: org.as_str(),
            id,
            parent_id,
            period: BudgetPeriod::Lifetime.as_str(),
            period_start: None,
            period_end: None,
            limit_microusd: limit_microusd.max(0),
            enabled: true,
            last_mutation_key: None,
            provider_state: "synced",
            litellm_user_id: &user_id,
            created_by,
        },
    )
    .await
    .map_err(unavailable)
}

/// Raises an internal `Budget`'s limit inside an existing transaction (e.g.
/// when a session upgrades to a revision with a larger `backgroundJobs.budgetUsd`).
pub(crate) async fn raise_internal_budget_limit_in_tx(
    conn: &mut PgConnection,
    org: &OrgName,
    id: &str,
    new_limit_microusd: i64,
) -> Result<(), Problem> {
    let Some(existing) = store::get(conn, org.as_str(), id)
        .await
        .map_err(unavailable)?
    else {
        return Ok(());
    };
    if new_limit_microusd > existing.limit_microusd {
        store::update_applied(
            conn,
            org.as_str(),
            id,
            new_limit_microusd,
            existing.enabled,
            None,
            &existing.provider_state,
            None,
        )
        .await
        .map_err(unavailable)?;
    }
    Ok(())
}

/// Rolls a background-session cumulative spend delta onto its backing `Budget`
/// resource (and every ancestor in its parent chain) inside an existing
/// transaction.
pub(crate) async fn record_background_spend_in_tx(
    conn: &mut PgConnection,
    org: &str,
    budget_id: &str,
    delta_microusd: i64,
    cumulative_microusd: i64,
) -> Result<(), String> {
    let chain = match store::walk_chain_ids(conn, org, budget_id)
        .await
        .map_err(|e| e.to_string())?
    {
        Ok(chain) => chain,
        Err(_) => return Ok(()),
    };
    let locked = store::lock_sorted(conn, org, &chain)
        .await
        .map_err(|e| e.to_string())?;
    if delta_microusd > 0 {
        for row in &locked {
            store::add_settled(conn, org, &row.id, delta_microusd)
                .await
                .map_err(|e| e.to_string())?;
        }
    }
    store::update_provider_spend(conn, org, budget_id, cumulative_microusd.max(0))
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// Rolls an incremental spend delta (e.g. a swarm member's background-session
/// spend) into a `Budget` and every ancestor in its parent chain inside an
/// existing transaction without overwriting `provider_spend_microusd`.
pub(crate) async fn record_direct_spend_in_tx(
    conn: &mut PgConnection,
    org: &str,
    budget_id: &str,
    delta_microusd: i64,
) -> Result<(), String> {
    if delta_microusd <= 0 {
        return Ok(());
    }
    let chain = match store::walk_chain_ids(conn, org, budget_id)
        .await
        .map_err(|e| e.to_string())?
    {
        Ok(chain) => chain,
        Err(_) => return Ok(()),
    };
    let locked = store::lock_sorted(conn, org, &chain)
        .await
        .map_err(|e| e.to_string())?;
    for row in &locked {
        store::add_settled(conn, org, &row.id, delta_microusd)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Converts a [`BudgetMintInfo`] into a broker [`daimyo_broker::SharedUserBudget`].
pub(crate) fn shared_user_for_mint(info: &BudgetMintInfo) -> daimyo_broker::SharedUserBudget {
    daimyo_broker::SharedUserBudget {
        id: info.litellm_user_id.clone(),
        max_budget: microusd_to_usd_f64(info.limit_microusd),
    }
}

async fn maybe_rotate_in_tx(
    conn: &mut PgConnection,
    row: &store::BudgetRow,
    now: DateTime<Utc>,
) -> Result<Option<store::BudgetRow>, Problem> {
    let Some(end) = row.period_end else {
        return Ok(None);
    };
    if now < end {
        return Ok(None);
    }
    let period = BudgetPeriod::parse(&row.period).map_err(unavailable)?;
    let (Some(new_start), Some(new_end)) = period.bounds(now) else {
        return Ok(None);
    };
    let new_user = litellm_user_id(&row.org_id, &row.id, period, Some(new_start));
    store::rotate_period(conn, &row.org_id, &row.id, new_start, new_end, &new_user)
        .await
        .map_err(unavailable)
}

async fn build_view(
    conn: &mut PgConnection,
    row: &store::BudgetRow,
) -> Result<BudgetView, Problem> {
    let period = BudgetPeriod::parse(&row.period).map_err(unavailable)?;
    let reserved = store::sum_reserved(conn, &row.org_id, &row.id)
        .await
        .map_err(unavailable)?;
    let unsettled = store::unsettled_task_count(conn, &row.org_id, &row.id)
        .await
        .map_err(unavailable)?;
    // The kernel reports the position (INV-BUDGET-4).
    let kernel::Report {
        reported,
        available,
        overrun,
        unallocated,
    } = kernel::report(
        row.limit_microusd,
        row.settled_microusd,
        row.provider_spend_microusd,
    );
    Ok(BudgetView {
        org: row.org_id.clone(),
        id: row.id.clone(),
        parent_id: row.parent_id.clone(),
        period,
        period_start: row.period_start,
        period_end: row.period_end,
        limit_microusd: row.limit_microusd.to_string(),
        settled_microusd: row.settled_microusd.to_string(),
        reported_spend_microusd: reported.to_string(),
        reserved_microusd: reserved.to_string(),
        available_microusd: available.to_string(),
        overrun_microusd: overrun.to_string(),
        unallocated_microusd: unallocated.to_string(),
        enabled: row.enabled,
        version: row.version,
        last_mutation_key: row.last_mutation_key.clone(),
        provider_state: row.provider_state.clone(),
        litellm_user_id: row.litellm_user_id.clone(),
        unsettled_task_count: unsettled,
        as_of: row.provider_as_of,
        created_at: row.created_at,
        updated_at: row.updated_at,
    })
}

fn require_org_access(principal: &Principal, org: &OrgName, write: bool) -> Result<(), Problem> {
    if principal.org() != org {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail(format!("cannot access budgets in organization {org}")));
    }
    if matches!(principal, Principal::Workload { .. }) {
        let action = if write { "modify" } else { "read" };
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail(format!("workload identities may not {action} budgets")));
    }
    Ok(())
}

fn put_request_hash(req: &PutBudget) -> String {
    let shape = json!({
        "org": req.org.as_str(),
        "id": &req.id,
        "parentId": &req.parent_id,
        "period": req.period.as_str(),
        "limitMicrousd": req.limit_microusd.to_string(),
        "enabled": req.enabled,
    });
    idempotency::request_hash(&shape)
}

fn encode_cursor(cursor: &CostCursor) -> String {
    use base64::Engine as _;
    let raw = serde_json::to_vec(cursor).expect("cursor serializes");
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

fn decode_cursor(raw: &str) -> Result<CostCursor, Problem> {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(raw)
        .map_err(|_| invalid("invalid cost feed cursor"))?;
    serde_json::from_slice::<CostCursor>(&bytes).map_err(|_| invalid("invalid cost feed cursor"))
}

fn invalid(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

fn not_found(id: &str) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("budget {id} not found"))
}

enum PutAttempt {
    Problem(Problem),
    RetryCas,
}

async fn any_ancestor_disabled_in_tx(
    conn: &mut PgConnection,
    org_id: &str,
    parent_id: &str,
) -> Result<bool, Problem> {
    let chain = match store::walk_chain_ids(conn, org_id, parent_id)
        .await
        .map_err(unavailable)?
    {
        Ok(ids) => ids,
        Err(_) => return Ok(false),
    };
    for anc_id in chain {
        if let Some(anc) = store::get(conn, org_id, &anc_id)
            .await
            .map_err(unavailable)?
            && !anc.enabled
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
}
