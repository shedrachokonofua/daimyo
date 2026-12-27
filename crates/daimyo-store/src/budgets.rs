//! Queries over the `budgets`, `budget_mutations`, `budget_reservation_legs`,
//! `budget_cost_entries`, and `task_budget_keys` tables (§8.3–8.5).

use chrono::{DateTime, Utc};
use daimyo_types::ids::{SessionId, SwarmId, TaskId};
use sqlx::Row;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

/// Maximum depth allowed for a parent budget chain (prevents runaway traversal).
pub const MAX_BUDGET_DEPTH: usize = 8;

/// One row of the `budgets` table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BudgetRow {
    /// Owning organization.
    pub org_id: String,
    /// Stable budget identifier within the organization.
    pub id: String,
    /// Optional parent budget id within the same organization.
    pub parent_id: Option<String>,
    /// Renewal period (`lifetime`, `utc_week`, `utc_month`).
    pub period: String,
    /// Start of the active UTC period (inclusive), `None` for `lifetime`.
    pub period_start: Option<DateTime<Utc>>,
    /// End of the active UTC period (exclusive), `None` for `lifetime`.
    pub period_end: Option<DateTime<Utc>>,
    /// Configured spend limit in micro-USD.
    pub limit_microusd: i64,
    /// Settled spend in micro-USD for the current period (including children).
    pub settled_microusd: i64,
    /// Whether paid work may draw on this budget.
    pub enabled: bool,
    /// Monotone optimistic-concurrency version.
    pub version: i64,
    /// Idempotency key of the last applied mutation, when present.
    pub last_mutation_key: Option<String>,
    /// Provider sync state (`synced`, `pending`, `unavailable`).
    pub provider_state: String,
    /// Active LiteLLM shared-user id for `(org, id, period_start)`.
    pub litellm_user_id: String,
    /// Cumulative spend reported by LiteLLM `/user/info` in micro-USD.
    pub provider_spend_microusd: i64,
    /// Timestamp of the last provider spend observation.
    pub provider_as_of: Option<DateTime<Utc>>,
    /// Principal that created the budget.
    pub created_by: String,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Last update timestamp.
    pub updated_at: DateTime<Utc>,
}

/// Parameters for inserting a new budget row.
#[derive(Clone, Debug)]
pub struct NewBudget<'a> {
    /// Owning organization.
    pub org_id: &'a str,
    /// Budget identifier.
    pub id: &'a str,
    /// Optional parent budget identifier.
    pub parent_id: Option<&'a str>,
    /// Renewal period (`lifetime`, `utc_week`, `utc_month`).
    pub period: &'a str,
    /// Active period start.
    pub period_start: Option<DateTime<Utc>>,
    /// Active period end.
    pub period_end: Option<DateTime<Utc>>,
    /// Initial spend limit in micro-USD.
    pub limit_microusd: i64,
    /// Whether paid work is initially enabled.
    pub enabled: bool,
    /// Last mutation key, if created via guarded PUT.
    pub last_mutation_key: Option<&'a str>,
    /// Provider sync state (`synced`, `pending`, `unavailable`).
    pub provider_state: &'a str,
    /// LiteLLM shared-user identifier.
    pub litellm_user_id: &'a str,
    /// Principal creating the budget.
    pub created_by: &'a str,
}

/// One row of `budget_mutations` (§8.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BudgetMutationRow {
    /// Owning organization.
    pub org_id: String,
    /// Budget identifier.
    pub budget_id: String,
    /// SHA-256 hex digest of the idempotency key.
    pub key_digest: String,
    /// Raw idempotency key.
    pub idempotency_key: String,
    /// Canonical SHA-256 hex digest of the mutation request body.
    pub request_digest: String,
    /// Mutation state (`pending`, `applied`, `refused`).
    pub state: String,
    /// Resulting budget version.
    pub version: i64,
    /// Period start targeted by the mutation.
    pub period_start: Option<DateTime<Utc>>,
    /// Desired/applied limit in micro-USD.
    pub limit_microusd: i64,
    /// Original applied `BudgetView` snapshot for idempotent replay (§8.4, R2 §2.1).
    pub result_json: Option<serde_json::Value>,
}

/// One row of `budget_cost_entries` (§8.5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BudgetCostEntryRow {
    /// Monotone commit-order feed sequence number.
    pub seq: i64,
    /// Owning organization.
    pub org_id: String,
    /// Budget identifier.
    pub budget_id: String,
    /// Task identifier.
    pub task_id: String,
    /// Optional opaque accounting label.
    pub label: Option<String>,
    /// Optional opaque dispatch operation id.
    pub operation: Option<String>,
    /// Per-task cumulative cost version (monotone starting at 1).
    pub version: i64,
    /// Cumulative direct task cost in micro-USD.
    pub amount_microusd: i64,
    /// Whether this reading is final and immutable.
    pub is_final: bool,
    /// Period start this task belongs to.
    pub period_start: Option<DateTime<Utc>>,
    /// Timestamp when recorded.
    pub created_at: DateTime<Utc>,
}

/// One row of `task_budget_keys` (§8.5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskBudgetKeyRow {
    /// LiteLLM virtual key id.
    pub key_id: String,
    /// Owning organization.
    pub org_id: String,
    /// Budget identifier.
    pub budget_id: String,
    /// Task identifier.
    pub task_id: String,
    /// Period start when the key was minted.
    pub period_start: Option<DateTime<Utc>>,
    /// LiteLLM shared-user id the key was attached to.
    pub litellm_user_id: String,
    /// Latest observed cumulative spend of this key in micro-USD.
    pub spend_microusd: i64,
    /// Whether this key has been finalized.
    pub is_final: bool,
}

/// Stored accounting metadata on a task, session, or swarm row.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkloadAccountingRow {
    /// Bound budget id.
    pub budget_id: Option<String>,
    /// Opaque attribution label.
    pub label: Option<String>,
    /// Opaque per-dispatch operation id (tasks only).
    pub operation: Option<String>,
    /// Optional caller dispatch assignment UUID (tasks only).
    pub assignment_id: Option<String>,
}

fn row_to_budget(r: sqlx::postgres::PgRow) -> BudgetRow {
    BudgetRow {
        org_id: r.get("org_id"),
        id: r.get("id"),
        parent_id: r.get("parent_id"),
        period: r.get("period"),
        period_start: r.get("period_start"),
        period_end: r.get("period_end"),
        limit_microusd: r.get("limit_microusd"),
        settled_microusd: r.get("settled_microusd"),
        enabled: r.get("enabled"),
        version: r.get("version"),
        last_mutation_key: r.get("last_mutation_key"),
        provider_state: r.get("provider_state"),
        litellm_user_id: r.get("litellm_user_id"),
        provider_spend_microusd: r.get("provider_spend_microusd"),
        provider_as_of: r.get("provider_as_of"),
        created_by: r.get("created_by"),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
    }
}

/// Fetches one budget by `(org_id, id)`.
pub async fn get(conn: &mut PgConnection, org_id: &str, id: &str) -> Result<Option<BudgetRow>> {
    let row = sqlx::query(
        "SELECT org_id, id, parent_id, period, period_start, period_end, limit_microusd,
                settled_microusd, enabled, version, last_mutation_key, provider_state,
                litellm_user_id, provider_spend_microusd, provider_as_of, created_by,
                created_at, updated_at
         FROM budgets
         WHERE org_id = $1 AND id = $2",
    )
    .bind(org_id)
    .bind(id)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(row_to_budget))
}

/// Lists all budgets in an organization, newest first.
pub async fn list(conn: &mut PgConnection, org_id: &str) -> Result<Vec<BudgetRow>> {
    let rows = sqlx::query(
        "SELECT org_id, id, parent_id, period, period_start, period_end, limit_microusd,
                settled_microusd, enabled, version, last_mutation_key, provider_state,
                litellm_user_id, provider_spend_microusd, provider_as_of, created_by,
                created_at, updated_at
         FROM budgets
         WHERE org_id = $1
         ORDER BY created_at DESC, id ASC",
    )
    .bind(org_id)
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(row_to_budget).collect())
}

/// Walks `[id, parent, grandparent, ...]` up the hierarchy without locking.
///
/// Fails with an error message when a cycle is detected, depth exceeds
/// [`MAX_BUDGET_DEPTH`], or any budget in the chain does not exist.
pub async fn walk_chain_ids(
    conn: &mut PgConnection,
    org_id: &str,
    leaf_id: &str,
) -> Result<std::result::Result<Vec<String>, String>> {
    let mut chain = Vec::new();
    let mut cursor = Some(leaf_id.to_owned());
    while let Some(current) = cursor {
        if chain.contains(&current) {
            return Ok(Err(format!("budget hierarchy cycle detected at {current}")));
        }
        if chain.len() >= MAX_BUDGET_DEPTH {
            return Ok(Err(format!(
                "budget hierarchy exceeds maximum depth of {MAX_BUDGET_DEPTH}"
            )));
        }
        let parent: Option<Option<String>> =
            sqlx::query_scalar("SELECT parent_id FROM budgets WHERE org_id = $1 AND id = $2")
                .bind(org_id)
                .bind(&current)
                .fetch_optional(&mut *conn)
                .await?;
        match parent {
            Some(next_parent) => {
                chain.push(current);
                cursor = next_parent;
            }
            None => {
                return Ok(Err(format!("budget {current} not found")));
            }
        }
    }
    Ok(Ok(chain))
}

/// Locks a set of budgets in deterministic `id ASC` order (`SELECT ... FOR UPDATE`)
/// to prevent deadlocks across overlapping ancestor chains.
pub async fn lock_sorted(
    conn: &mut PgConnection,
    org_id: &str,
    ids: &[String],
) -> Result<Vec<BudgetRow>> {
    let mut sorted = ids.to_vec();
    sorted.sort();
    sorted.dedup();
    let rows = sqlx::query(
        "SELECT org_id, id, parent_id, period, period_start, period_end, limit_microusd,
                settled_microusd, enabled, version, last_mutation_key, provider_state,
                litellm_user_id, provider_spend_microusd, provider_as_of, created_by,
                created_at, updated_at
         FROM budgets
         WHERE org_id = $1 AND id = ANY($2)
         ORDER BY id ASC
         FOR UPDATE",
    )
    .bind(org_id)
    .bind(&sorted)
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(row_to_budget).collect())
}

/// Inserts a new budget row and returns it.
pub async fn insert(conn: &mut PgConnection, new: &NewBudget<'_>) -> Result<BudgetRow> {
    let row = sqlx::query(
        "INSERT INTO budgets (
            org_id, id, parent_id, period, period_start, period_end,
            limit_microusd, enabled, last_mutation_key, provider_state,
            litellm_user_id, created_by
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
         RETURNING org_id, id, parent_id, period, period_start, period_end, limit_microusd,
                   settled_microusd, enabled, version, last_mutation_key, provider_state,
                   litellm_user_id, provider_spend_microusd, provider_as_of, created_by,
                   created_at, updated_at",
    )
    .bind(new.org_id)
    .bind(new.id)
    .bind(new.parent_id)
    .bind(new.period)
    .bind(new.period_start)
    .bind(new.period_end)
    .bind(new.limit_microusd)
    .bind(new.enabled)
    .bind(jsonb::text_opt(new.last_mutation_key).as_deref())
    .bind(new.provider_state)
    .bind(new.litellm_user_id)
    .bind(new.created_by)
    .fetch_one(conn)
    .await?;
    Ok(row_to_budget(row))
}

/// Updates limit, enabled flag, version, mutation key, and provider state on an
/// existing budget only if its current version matches `expected_version`
/// (compare-and-set defense-in-depth).
#[allow(clippy::too_many_arguments)]
pub async fn update_applied_cas(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    expected_version: i64,
    limit_microusd: i64,
    enabled: bool,
    last_mutation_key: Option<&str>,
    provider_state: &str,
    provider_spend_microusd: Option<i64>,
) -> Result<Option<BudgetRow>> {
    let row = sqlx::query(
        "UPDATE budgets
         SET limit_microusd = $4,
             enabled = $5,
             version = version + 1,
             last_mutation_key = COALESCE($6, last_mutation_key),
             provider_state = $7,
             provider_spend_microusd = COALESCE($8, provider_spend_microusd),
             provider_as_of = CASE WHEN $8 IS NOT NULL THEN now() ELSE provider_as_of END,
             updated_at = now()
         WHERE org_id = $1 AND id = $2 AND version = $3
         RETURNING org_id, id, parent_id, period, period_start, period_end, limit_microusd,
                   settled_microusd, enabled, version, last_mutation_key, provider_state,
                   litellm_user_id, provider_spend_microusd, provider_as_of, created_by,
                   created_at, updated_at",
    )
    .bind(org_id)
    .bind(id)
    .bind(expected_version)
    .bind(limit_microusd)
    .bind(enabled)
    .bind(jsonb::text_opt(last_mutation_key).as_deref())
    .bind(provider_state)
    .bind(provider_spend_microusd)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(row_to_budget))
}

/// Lists every descendant budget below `root_id` in `org_id` (excluding `root_id` itself).
pub async fn list_descendants(
    conn: &mut PgConnection,
    org_id: &str,
    root_id: &str,
) -> Result<Vec<BudgetRow>> {
    let rows = sqlx::query(
        "WITH RECURSIVE tree AS (
             SELECT org_id, id, parent_id, period, period_start, period_end, limit_microusd,
                    settled_microusd, enabled, version, last_mutation_key, provider_state,
                    litellm_user_id, provider_spend_microusd, provider_as_of, created_by,
                    created_at, updated_at, 1 AS depth
             FROM budgets
             WHERE org_id = $1 AND parent_id = $2
             UNION ALL
             SELECT b.org_id, b.id, b.parent_id, b.period, b.period_start, b.period_end,
                    b.limit_microusd, b.settled_microusd, b.enabled, b.version,
                    b.last_mutation_key, b.provider_state, b.litellm_user_id,
                    b.provider_spend_microusd, b.provider_as_of, b.created_by,
                    b.created_at, b.updated_at, t.depth + 1
             FROM budgets b
             JOIN tree t ON b.org_id = t.org_id AND b.parent_id = t.id
             WHERE t.depth < $3
         )
         SELECT org_id, id, parent_id, period, period_start, period_end, limit_microusd,
                settled_microusd, enabled, version, last_mutation_key, provider_state,
                litellm_user_id, provider_spend_microusd, provider_as_of, created_by,
                created_at, updated_at
         FROM tree
         ORDER BY depth ASC, id ASC",
    )
    .bind(org_id)
    .bind(root_id)
    .bind(MAX_BUDGET_DEPTH as i32)
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(row_to_budget).collect())
}

/// Updates limit, enabled flag, version, mutation key, and provider state on an existing budget.
#[allow(clippy::too_many_arguments)]
pub async fn update_applied(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    limit_microusd: i64,
    enabled: bool,
    last_mutation_key: Option<&str>,
    provider_state: &str,
    provider_spend_microusd: Option<i64>,
) -> Result<Option<BudgetRow>> {
    let row = sqlx::query(
        "UPDATE budgets
         SET limit_microusd = $3,
             enabled = $4,
             version = version + 1,
             last_mutation_key = COALESCE($5, last_mutation_key),
             provider_state = $6,
             provider_spend_microusd = COALESCE($7, provider_spend_microusd),
             provider_as_of = CASE WHEN $7 IS NOT NULL THEN now() ELSE provider_as_of END,
             updated_at = now()
         WHERE org_id = $1 AND id = $2
         RETURNING org_id, id, parent_id, period, period_start, period_end, limit_microusd,
                   settled_microusd, enabled, version, last_mutation_key, provider_state,
                   litellm_user_id, provider_spend_microusd, provider_as_of, created_by,
                   created_at, updated_at",
    )
    .bind(org_id)
    .bind(id)
    .bind(limit_microusd)
    .bind(enabled)
    .bind(jsonb::text_opt(last_mutation_key).as_deref())
    .bind(provider_state)
    .bind(provider_spend_microusd)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(row_to_budget))
}

/// Rotates a periodic budget to a new UTC period window, advancing its version
/// and resetting current-period counters while preserving historical entries.
pub async fn rotate_period(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    period_start: DateTime<Utc>,
    period_end: DateTime<Utc>,
    litellm_user_id: &str,
) -> Result<Option<BudgetRow>> {
    let row = sqlx::query(
        "UPDATE budgets
         SET period_start = $3,
             period_end = $4,
             litellm_user_id = $5,
             settled_microusd = 0,
             provider_spend_microusd = 0,
             provider_as_of = NULL,
             version = version + 1,
             updated_at = now()
         WHERE org_id = $1 AND id = $2
         RETURNING org_id, id, parent_id, period, period_start, period_end, limit_microusd,
                   settled_microusd, enabled, version, last_mutation_key, provider_state,
                   litellm_user_id, provider_spend_microusd, provider_as_of, created_by,
                   created_at, updated_at",
    )
    .bind(org_id)
    .bind(id)
    .bind(period_start)
    .bind(period_end)
    .bind(litellm_user_id)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(row_to_budget))
}

/// Disables a budget immediately and increments its version.
pub async fn disable(conn: &mut PgConnection, org_id: &str, id: &str) -> Result<Option<BudgetRow>> {
    let row = sqlx::query(
        "UPDATE budgets
         SET enabled = false,
             version = version + 1,
             updated_at = now()
         WHERE org_id = $1 AND id = $2
         RETURNING org_id, id, parent_id, period, period_start, period_end, limit_microusd,
                   settled_microusd, enabled, version, last_mutation_key, provider_state,
                   litellm_user_id, provider_spend_microusd, provider_as_of, created_by,
                   created_at, updated_at",
    )
    .bind(org_id)
    .bind(id)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(row_to_budget))
}

/// Updates the provider sync state (`synced`, `pending`, `unavailable`).
pub async fn set_provider_state(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    provider_state: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE budgets SET provider_state = $3, updated_at = now() WHERE org_id = $1 AND id = $2",
    )
    .bind(org_id)
    .bind(id)
    .bind(provider_state)
    .execute(conn)
    .await?;
    Ok(())
}

/// Adds a signed micro-USD delta (clamped non-negative) to `settled_microusd`.
pub async fn add_settled(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    delta_microusd: i64,
) -> Result<()> {
    sqlx::query(
        "UPDATE budgets
         SET settled_microusd = GREATEST(0, settled_microusd + $3),
             updated_at = now()
         WHERE org_id = $1 AND id = $2",
    )
    .bind(org_id)
    .bind(id)
    .bind(delta_microusd)
    .execute(conn)
    .await?;
    Ok(())
}

/// Records the latest LiteLLM `/user/info` cumulative spend reading.
pub async fn update_provider_spend(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    provider_spend_microusd: i64,
) -> Result<()> {
    sqlx::query(
        "UPDATE budgets
         SET provider_spend_microusd = $3,
             provider_as_of = now(),
             updated_at = now()
         WHERE org_id = $1 AND id = $2",
    )
    .bind(org_id)
    .bind(id)
    .bind(provider_spend_microusd)
    .execute(conn)
    .await?;
    Ok(())
}

/// Fetches a recorded budget mutation by `(org_id, budget_id, key_digest)`.
pub async fn get_mutation(
    conn: &mut PgConnection,
    org_id: &str,
    budget_id: &str,
    key_digest: &str,
) -> Result<Option<BudgetMutationRow>> {
    let row = sqlx::query(
        "SELECT org_id, budget_id, key_digest, idempotency_key, request_digest,
                state, version, period_start, limit_microusd, result_json
         FROM budget_mutations
         WHERE org_id = $1 AND budget_id = $2 AND key_digest = $3",
    )
    .bind(org_id)
    .bind(budget_id)
    .bind(key_digest)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|r| BudgetMutationRow {
        org_id: r.get("org_id"),
        budget_id: r.get("budget_id"),
        key_digest: r.get("key_digest"),
        idempotency_key: r.get("idempotency_key"),
        request_digest: r.get("request_digest"),
        state: r.get("state"),
        version: r.get("version"),
        period_start: r.get("period_start"),
        limit_microusd: r.get("limit_microusd"),
        result_json: r.get("result_json"),
    }))
}

/// Persists a `pending` mutation record before external provider I/O (§8.4).
#[allow(clippy::too_many_arguments)]
pub async fn insert_pending_mutation(
    conn: &mut PgConnection,
    org_id: &str,
    budget_id: &str,
    key_digest: &str,
    idempotency_key: &str,
    request_digest: &str,
    version: i64,
    period_start: Option<DateTime<Utc>>,
    limit_microusd: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO budget_mutations (
            org_id, budget_id, key_digest, idempotency_key, request_digest,
            state, version, period_start, limit_microusd
         ) VALUES ($1, $2, $3, $4, $5, 'pending', $6, $7, $8)
         ON CONFLICT (org_id, budget_id, key_digest) DO NOTHING",
    )
    .bind(org_id)
    .bind(budget_id)
    .bind(key_digest)
    .bind(jsonb::text(idempotency_key).as_ref())
    .bind(request_digest)
    .bind(version)
    .bind(period_start)
    .bind(limit_microusd)
    .execute(conn)
    .await?;
    Ok(())
}

/// Marks a mutation `applied` or `refused` with its final version and limit.
/// Updates a pending mutation's target version, period_start, and limit
/// when an unguarded relative `fund` (`addMicrousd`) retries after another
/// mutation advanced the budget version (R2 §2.1).
#[allow(clippy::too_many_arguments)]
pub async fn update_pending_mutation(
    conn: &mut PgConnection,
    org_id: &str,
    budget_id: &str,
    key_digest: &str,
    version: i64,
    period_start: Option<DateTime<Utc>>,
    limit_microusd: i64,
) -> Result<()> {
    sqlx::query(
        "UPDATE budget_mutations
         SET version = $4,
             period_start = $5,
             limit_microusd = $6,
             updated_at = now()
         WHERE org_id = $1 AND budget_id = $2 AND key_digest = $3 AND state = 'pending'",
    )
    .bind(org_id)
    .bind(budget_id)
    .bind(key_digest)
    .bind(version)
    .bind(period_start)
    .bind(limit_microusd)
    .execute(conn)
    .await?;
    Ok(())
}

/// Marks a mutation `applied` or `refused` with its final version, limit, and
/// optional original result snapshot (§8.4, R2 §2.1).
#[allow(clippy::too_many_arguments)]
pub async fn finish_mutation(
    conn: &mut PgConnection,
    org_id: &str,
    budget_id: &str,
    key_digest: &str,
    state: &str,
    version: i64,
    period_start: Option<DateTime<Utc>>,
    limit_microusd: i64,
) -> Result<()> {
    finish_mutation_with_result(
        conn,
        org_id,
        budget_id,
        key_digest,
        state,
        version,
        period_start,
        limit_microusd,
        None,
    )
    .await
}

/// Marks a mutation `applied` or `refused`, storing `result_json` when applied.
#[allow(clippy::too_many_arguments)]
pub async fn finish_mutation_with_result(
    conn: &mut PgConnection,
    org_id: &str,
    budget_id: &str,
    key_digest: &str,
    state: &str,
    version: i64,
    period_start: Option<DateTime<Utc>>,
    limit_microusd: i64,
    result_json: Option<&serde_json::Value>,
) -> Result<()> {
    sqlx::query(
        "UPDATE budget_mutations
         SET state = $4,
             version = $5,
             period_start = $6,
             limit_microusd = $7,
             result_json = COALESCE($8, result_json),
             updated_at = now()
         WHERE org_id = $1 AND budget_id = $2 AND key_digest = $3",
    )
    .bind(org_id)
    .bind(budget_id)
    .bind(key_digest)
    .bind(state)
    .bind(version)
    .bind(period_start)
    .bind(limit_microusd)
    .bind(jsonb::value_opt(result_json)?.as_deref())
    .execute(conn)
    .await?;
    Ok(())
}

/// Sum of active (unsettled) reservations drawing on `(org_id, budget_id)`.
/// Effective open reservation total for a budget, subtracting any provisional
/// cost already added to `settled_microusd` for the same unsettled task so
/// admission never double-counts provisional spend and the full leg (§8.4).
pub async fn sum_reserved(conn: &mut PgConnection, org_id: &str, budget_id: &str) -> Result<i64> {
    let total: Option<i64> = sqlx::query_scalar(
        "SELECT COALESCE(SUM(
             GREATEST(0::BIGINT, l.reserved_microusd - COALESCE(c.amount_microusd, 0::BIGINT))
         ), 0)::BIGINT
         FROM budget_reservation_legs l
         LEFT JOIN LATERAL (
             SELECT amount_microusd
             FROM budget_cost_entries
             WHERE org_id = l.org_id AND task_id = l.task_id AND NOT final
             ORDER BY version DESC
             LIMIT 1
         ) c ON TRUE
         WHERE l.org_id = $1 AND l.budget_id = $2 AND NOT l.settled",
    )
    .bind(org_id)
    .bind(budget_id)
    .fetch_one(conn)
    .await?;
    Ok(total.unwrap_or(0))
}

/// Acquires a transaction-scoped advisory lock for `(org_id, budget_id)` on the
/// caller's current transaction connection. Automatically released on commit or
/// rollback; cannot leak on cancellation and never requires a second connection
/// (R3 G2).
pub async fn lock_budget_xact(
    conn: &mut PgConnection,
    org_id: &str,
    budget_id: &str,
) -> Result<()> {
    let lock_key = format!("daimyo:budget-xact:{org_id}:{budget_id}");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock_key)
        .execute(conn)
        .await?;
    Ok(())
}

/// Terminal tasks that still hold an unsettled reservation leg or a non-final
/// budget key and therefore need provisional budget reconciliation (§8.5, R2 §2.5).
///
/// Drives from the tiny partial-indexed unsettled leg/key sets and probes
/// `tasks` by primary key instead of scanning all tasks across all orgs.
pub async fn list_unsettled_terminal_tasks(
    conn: &mut PgConnection,
    limit: i64,
) -> Result<Vec<(String, String, Option<DateTime<Utc>>)>> {
    let rows: Vec<(String, String, Option<DateTime<Utc>>)> = sqlx::query_as(
        "WITH unsettled AS (
             SELECT task_id FROM budget_reservation_legs WHERE NOT settled
             UNION
             SELECT task_id FROM task_budget_keys WHERE NOT final
         )
         SELECT t.org_id, t.id, t.ended_at
         FROM unsettled u
         JOIN tasks t ON t.id = u.task_id
         WHERE t.state IN ('succeeded', 'failed', 'canceled', 'timed_out', 'lost', 'needs_review', 'rejected')
         ORDER BY t.ended_at ASC NULLS LAST
         LIMIT $1",
    )
    .bind(limit)
    .fetch_all(conn)
    .await?;
    Ok(rows)
}

/// Count of unsettled tasks with open reservation legs or non-final keys on this budget.
pub async fn unsettled_task_count(
    conn: &mut PgConnection,
    org_id: &str,
    budget_id: &str,
) -> Result<i64> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT task_id)::BIGINT FROM (
            SELECT task_id FROM budget_reservation_legs
            WHERE org_id = $1 AND budget_id = $2 AND NOT settled
            UNION
            SELECT task_id FROM task_budget_keys
            WHERE org_id = $1 AND budget_id = $2 AND NOT final
         ) AS unsettled",
    )
    .bind(org_id)
    .bind(budget_id)
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Inserts one reservation leg for `(task_id, org_id, budget_id)`.
pub async fn insert_reservation_leg(
    conn: &mut PgConnection,
    task_id: &TaskId,
    org_id: &str,
    budget_id: &str,
    reserved_microusd: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO budget_reservation_legs (task_id, org_id, budget_id, reserved_microusd)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (task_id, org_id, budget_id) DO NOTHING",
    )
    .bind(task_id.as_str())
    .bind(org_id)
    .bind(budget_id)
    .bind(reserved_microusd)
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads the reserved micro-USD amount for a task on its leaf budget, if any.
pub async fn get_task_reservation(
    conn: &mut PgConnection,
    task_id: &TaskId,
    org_id: &str,
    budget_id: &str,
) -> Result<Option<(i64, bool)>> {
    let row: Option<(i64, bool)> = sqlx::query_as(
        "SELECT reserved_microusd, settled
         FROM budget_reservation_legs
         WHERE task_id = $1 AND org_id = $2 AND budget_id = $3",
    )
    .bind(task_id.as_str())
    .bind(org_id)
    .bind(budget_id)
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// Marks all reservation legs of `task_id` as settled and returns the affected budget ids.
pub async fn settle_task_reservations(
    conn: &mut PgConnection,
    task_id: &TaskId,
) -> Result<Vec<(String, String, i64)>> {
    let rows: Vec<(String, String, i64)> = sqlx::query_as(
        "UPDATE budget_reservation_legs
         SET settled = true
         WHERE task_id = $1 AND NOT settled
         RETURNING org_id, budget_id, reserved_microusd",
    )
    .bind(task_id.as_str())
    .fetch_all(conn)
    .await?;
    Ok(rows)
}

/// Reads the latest `(version, amount_microusd, final)` cost entry for a task on a budget.
pub async fn latest_task_cost(
    conn: &mut PgConnection,
    org_id: &str,
    budget_id: &str,
    task_id: &TaskId,
) -> Result<Option<(i64, i64, bool)>> {
    let row: Option<(i64, i64, bool)> = sqlx::query_as(
        "SELECT version, amount_microusd, final
         FROM budget_cost_entries
         WHERE org_id = $1 AND budget_id = $2 AND task_id = $3
         ORDER BY version DESC
         LIMIT 1",
    )
    .bind(org_id)
    .bind(budget_id)
    .bind(task_id.as_str())
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// Inserts a new versioned cost feed entry and returns the stored row with `seq`.
#[allow(clippy::too_many_arguments)]
pub async fn insert_cost_entry(
    conn: &mut PgConnection,
    org_id: &str,
    budget_id: &str,
    task_id: &TaskId,
    label: Option<&str>,
    operation: Option<&str>,
    version: i64,
    amount_microusd: i64,
    is_final: bool,
    period_start: Option<DateTime<Utc>>,
) -> Result<BudgetCostEntryRow> {
    let r = sqlx::query(
        "INSERT INTO budget_cost_entries (
            org_id, budget_id, task_id, label, operation,
            version, amount_microusd, final, period_start
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
         RETURNING seq, org_id, budget_id, task_id, label, operation,
                   version, amount_microusd, final, period_start, created_at",
    )
    .bind(org_id)
    .bind(budget_id)
    .bind(task_id.as_str())
    .bind(jsonb::text_opt(label).as_deref())
    .bind(jsonb::text_opt(operation).as_deref())
    .bind(version)
    .bind(amount_microusd)
    .bind(is_final)
    .bind(period_start)
    .fetch_one(conn)
    .await?;
    Ok(BudgetCostEntryRow {
        seq: r.get("seq"),
        org_id: r.get("org_id"),
        budget_id: r.get("budget_id"),
        task_id: r.get("task_id"),
        label: r.get("label"),
        operation: r.get("operation"),
        version: r.get("version"),
        amount_microusd: r.get("amount_microusd"),
        is_final: r.get("final"),
        period_start: r.get("period_start"),
        created_at: r.get("created_at"),
    })
}

/// Returns the maximum committed `seq` for a budget's cost feed (0 if empty).
pub async fn max_cost_seq(conn: &mut PgConnection, org_id: &str, budget_id: &str) -> Result<i64> {
    let seq: Option<i64> = sqlx::query_scalar(
        "SELECT MAX(seq) FROM budget_cost_entries WHERE org_id = $1 AND budget_id = $2",
    )
    .bind(org_id)
    .bind(budget_id)
    .fetch_one(conn)
    .await?;
    Ok(seq.unwrap_or(0))
}

/// Lists cost feed entries for `(org_id, budget_id)` with `seq > after_seq` and
/// optional `seq <= max_seq` (for snapshot paging), ordered by `seq ASC`.
pub async fn list_cost_entries(
    conn: &mut PgConnection,
    org_id: &str,
    budget_id: &str,
    after_seq: i64,
    max_seq: Option<i64>,
    limit: i64,
) -> Result<Vec<BudgetCostEntryRow>> {
    let rows = match max_seq {
        Some(cap) => {
            sqlx::query(
                "SELECT seq, org_id, budget_id, task_id, label, operation,
                        version, amount_microusd, final, period_start, created_at
                 FROM budget_cost_entries
                 WHERE org_id = $1 AND budget_id = $2 AND seq > $3 AND seq <= $4
                 ORDER BY seq ASC
                 LIMIT $5",
            )
            .bind(org_id)
            .bind(budget_id)
            .bind(after_seq)
            .bind(cap)
            .bind(limit)
            .fetch_all(conn)
            .await?
        }
        None => {
            sqlx::query(
                "SELECT seq, org_id, budget_id, task_id, label, operation,
                        version, amount_microusd, final, period_start, created_at
                 FROM budget_cost_entries
                 WHERE org_id = $1 AND budget_id = $2 AND seq > $3
                 ORDER BY seq ASC
                 LIMIT $4",
            )
            .bind(org_id)
            .bind(budget_id)
            .bind(after_seq)
            .bind(limit)
            .fetch_all(conn)
            .await?
        }
    };
    Ok(rows
        .into_iter()
        .map(|r| BudgetCostEntryRow {
            seq: r.get("seq"),
            org_id: r.get("org_id"),
            budget_id: r.get("budget_id"),
            task_id: r.get("task_id"),
            label: r.get("label"),
            operation: r.get("operation"),
            version: r.get("version"),
            amount_microusd: r.get("amount_microusd"),
            is_final: r.get("final"),
            period_start: r.get("period_start"),
            created_at: r.get("created_at"),
        })
        .collect())
}

/// Records a per-turn LiteLLM virtual key mapped to `(task_id, budget_id, period_start)`.
pub async fn record_task_key(
    conn: &mut PgConnection,
    key_id: &str,
    org_id: &str,
    budget_id: &str,
    task_id: &TaskId,
    period_start: Option<DateTime<Utc>>,
    litellm_user_id: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO task_budget_keys (
            key_id, org_id, budget_id, task_id, period_start, litellm_user_id
         ) VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (key_id) DO NOTHING",
    )
    .bind(key_id)
    .bind(org_id)
    .bind(budget_id)
    .bind(task_id.as_str())
    .bind(period_start)
    .bind(litellm_user_id)
    .execute(conn)
    .await?;
    Ok(())
}

/// Lists all recorded LiteLLM keys belonging to `task_id`.
pub async fn list_task_keys(
    conn: &mut PgConnection,
    task_id: &TaskId,
) -> Result<Vec<TaskBudgetKeyRow>> {
    let rows = sqlx::query(
        "SELECT key_id, org_id, budget_id, task_id, period_start, litellm_user_id,
                spend_microusd, final
         FROM task_budget_keys
         WHERE task_id = $1
         ORDER BY created_at ASC",
    )
    .bind(task_id.as_str())
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| TaskBudgetKeyRow {
            key_id: r.get("key_id"),
            org_id: r.get("org_id"),
            budget_id: r.get("budget_id"),
            task_id: r.get("task_id"),
            period_start: r.get("period_start"),
            litellm_user_id: r.get("litellm_user_id"),
            spend_microusd: r.get("spend_microusd"),
            is_final: r.get("final"),
        })
        .collect())
}

/// Updates the observed cumulative spend and final flag on a task key row.
pub async fn update_task_key_spend(
    conn: &mut PgConnection,
    key_id: &str,
    spend_microusd: i64,
    is_final: bool,
) -> Result<()> {
    sqlx::query(
        "UPDATE task_budget_keys
         SET spend_microusd = $2,
             final = final OR $3,
             updated_at = now()
         WHERE key_id = $1",
    )
    .bind(key_id)
    .bind(spend_microusd)
    .bind(is_final)
    .execute(conn)
    .await?;
    Ok(())
}

/// Persists accounting binding metadata onto a task row.
pub async fn set_task_accounting(
    conn: &mut PgConnection,
    task_id: &TaskId,
    budget_id: Option<&str>,
    label: Option<&str>,
    operation: Option<&str>,
    assignment_id: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE tasks
         SET budget_id = $2,
             accounting_label = $3,
             accounting_operation = $4,
             assignment_id = $5
         WHERE id = $1",
    )
    .bind(task_id.as_str())
    .bind(budget_id)
    .bind(jsonb::text_opt(label).as_deref())
    .bind(jsonb::text_opt(operation).as_deref())
    .bind(jsonb::text_opt(assignment_id).as_deref())
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads accounting binding metadata from a task row.
pub async fn get_task_accounting(
    conn: &mut PgConnection,
    task_id: &TaskId,
) -> Result<Option<WorkloadAccountingRow>> {
    let row = sqlx::query(
        "SELECT budget_id, accounting_label, accounting_operation, assignment_id
         FROM tasks
         WHERE id = $1",
    )
    .bind(task_id.as_str())
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|r| WorkloadAccountingRow {
        budget_id: r.get("budget_id"),
        label: r.get("accounting_label"),
        operation: r.get("accounting_operation"),
        assignment_id: r.get("assignment_id"),
    }))
}

/// Persists accounting binding metadata onto a session row.
pub async fn set_session_accounting(
    conn: &mut PgConnection,
    session_id: &SessionId,
    budget_id: Option<&str>,
    label: Option<&str>,
    background_budget_id: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE sessions
         SET budget_id = COALESCE($2, budget_id),
             accounting_label = COALESCE($3, accounting_label),
             background_budget_id = COALESCE($4, background_budget_id)
         WHERE id = $1",
    )
    .bind(session_id.as_str())
    .bind(budget_id)
    .bind(jsonb::text_opt(label).as_deref())
    .bind(background_budget_id)
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads `(budget_id, accounting_label, background_budget_id)` from a session row.
pub async fn get_session_accounting(
    conn: &mut PgConnection,
    session_id: &SessionId,
) -> Result<Option<(Option<String>, Option<String>, Option<String>)>> {
    let row: Option<(Option<String>, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT budget_id, accounting_label, background_budget_id
         FROM sessions
         WHERE id = $1",
    )
    .bind(session_id.as_str())
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// Persists accounting binding metadata onto a swarm row.
pub async fn set_swarm_accounting(
    conn: &mut PgConnection,
    swarm_id: &SwarmId,
    budget_id: Option<&str>,
    label: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE swarms
         SET budget_id = $2,
             accounting_label = $3
         WHERE id = $1",
    )
    .bind(swarm_id.as_str())
    .bind(budget_id)
    .bind(jsonb::text_opt(label).as_deref())
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads `(budget_id, accounting_label)` from a swarm row.
pub async fn get_swarm_accounting(
    conn: &mut PgConnection,
    swarm_id: &SwarmId,
) -> Result<Option<(Option<String>, Option<String>)>> {
    let row: Option<(Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT budget_id, accounting_label
         FROM swarms
         WHERE id = $1",
    )
    .bind(swarm_id.as_str())
    .fetch_optional(conn)
    .await?;
    Ok(row)
}
