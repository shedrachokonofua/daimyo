//! Organization-owned runtime `Budget` routes (§8.4–8.5, `00-read-first.md` §0.2 item 9).

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use daimyo_engine::budgets::{
    BudgetMutationView, BudgetView, CostFeedItem, CostFeedPage, CostFeedQuery, CreateBudget,
    FundBudget, PutBudget,
};
use daimyo_types::budget::{BudgetPeriod, parse_microusd_str};
use daimyo_types::ids::OrgName;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};

use crate::extract::Json as ApiJson;
use crate::state::ApiState;

/// Body of `POST /v1/orgs/{org}/budgets`.
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateBudgetRequest {
    /// Optional caller-chosen id; auto-generated when absent.
    #[serde(default)]
    pub id: Option<String>,
    /// Optional parent budget id within the same organization.
    #[serde(default)]
    pub parent_id: Option<String>,
    /// Renewal period (`lifetime`, `utc_week`, or `utc_month`; defaults to `lifetime`).
    #[serde(default)]
    pub period: Option<String>,
    /// Spend limit in micro-USD as a decimal integer string (e.g. `"3000000"`).
    pub limit_microusd: String,
    /// Whether paid work is initially enabled (defaults to `true`).
    #[serde(default = "default_true")]
    pub enabled: bool,
}

/// Body of `PUT /v1/orgs/{org}/budgets/{id}` (§8.4).
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PutBudgetRequest {
    /// Optional parent budget id within the same organization (immutable after create).
    #[serde(default)]
    pub parent_id: Option<String>,
    /// Renewal period (`lifetime`, `utc_week`, or `utc_month`).
    #[serde(default)]
    pub period: Option<String>,
    /// Spend limit in micro-USD as a decimal integer string (e.g. `"3000000"`).
    pub limit_microusd: String,
    /// Whether paid work is enabled.
    #[serde(default = "default_true")]
    pub enabled: bool,
}

/// Body of `POST /v1/orgs/{org}/budgets/{id}:fund`.
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FundBudgetRequest {
    /// New absolute limit in micro-USD as a decimal integer string.
    #[serde(default)]
    pub limit_microusd: Option<String>,
    /// Amount to add to the current limit in micro-USD as a decimal integer string.
    #[serde(default)]
    pub add_microusd: Option<String>,
    /// Optionally set `enabled` while funding.
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// Public view of a `Budget` resource (§8.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BudgetDoc {
    /// Owning organization.
    pub org: String,
    /// Stable budget identifier.
    pub id: String,
    /// Optional parent budget identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// Renewal period (`lifetime`, `utc_week`, `utc_month`).
    pub period: String,
    /// Active UTC period start (inclusive), absent for `lifetime`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub period_start: Option<DateTime<Utc>>,
    /// Active UTC period end (exclusive), absent for `lifetime`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub period_end: Option<DateTime<Utc>>,
    /// Spend limit in micro-USD as decimal integer string.
    pub limit_microusd: String,
    /// Settled spend recorded in Daimyo in micro-USD.
    pub settled_microusd: String,
    /// Reported cumulative spend (`max(settled, provider_spend)`) in micro-USD.
    pub reported_spend_microusd: String,
    /// Currently reserved micro-USD across in-flight tasks/turns.
    pub reserved_microusd: String,
    /// Reported available balance (`max(0, limit - reported_spend)`) in micro-USD.
    pub available_microusd: String,
    /// Reported overrun (`max(0, reported_spend - limit)`) in micro-USD.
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
    #[schema(value_type = Option<String>, format = DateTime)]
    pub as_of: Option<DateTime<Utc>>,
    /// Creation timestamp.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// Last update timestamp.
    #[schema(value_type = String, format = DateTime)]
    pub updated_at: DateTime<Utc>,
}

impl From<BudgetView> for BudgetDoc {
    fn from(v: BudgetView) -> Self {
        Self {
            org: v.org,
            id: v.id,
            parent_id: v.parent_id,
            period: v.period.as_str().to_owned(),
            period_start: v.period_start,
            period_end: v.period_end,
            limit_microusd: v.limit_microusd,
            settled_microusd: v.settled_microusd,
            reported_spend_microusd: v.reported_spend_microusd,
            reserved_microusd: v.reserved_microusd,
            available_microusd: v.available_microusd,
            overrun_microusd: v.overrun_microusd,
            unallocated_microusd: v.unallocated_microusd,
            enabled: v.enabled,
            version: v.version,
            last_mutation_key: v.last_mutation_key,
            provider_state: v.provider_state,
            litellm_user_id: v.litellm_user_id,
            unsettled_task_count: v.unsettled_task_count,
            as_of: v.as_of,
            created_at: v.created_at,
            updated_at: v.updated_at,
        }
    }
}

/// Response for `GET /v1/orgs/{org}/budgets`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BudgetListDoc {
    /// Budgets in the organization.
    pub items: Vec<BudgetDoc>,
}

/// Response for `GET /v1/orgs/{org}/budgets/{id}/mutations/{key_digest}` (§8.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BudgetMutationDoc {
    /// Mutation state (`pending`, `applied`, `refused`).
    pub state: String,
    /// Canonical SHA-256 hex digest of the mutation request body.
    pub request_digest: String,
    /// Budget version resulting from (or targeted by) the mutation.
    pub version: i64,
    /// Active period start targeted by the mutation, if periodic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub period_start: Option<DateTime<Utc>>,
    /// Desired/applied limit in micro-USD as decimal integer string.
    pub limit_microusd: String,
}

impl From<BudgetMutationView> for BudgetMutationDoc {
    fn from(v: BudgetMutationView) -> Self {
        Self {
            state: v.state,
            request_digest: v.request_digest,
            version: v.version,
            period_start: v.period_start,
            limit_microusd: v.limit_microusd,
        }
    }
}

/// Query parameters for `GET /v1/orgs/{org}/budgets/{id}/costs` (§8.5).
#[derive(Clone, Debug, Default, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct BudgetCostsQuery {
    /// Opaque cursor returned by a previous page.
    #[serde(default)]
    pub after: Option<String>,
    /// Maximum items per page (1..=500, default 100).
    #[serde(default)]
    pub limit: Option<u32>,
    /// When `true`, returns a consistent paged snapshot and resumption watermark.
    #[serde(default)]
    pub snapshot: Option<bool>,
}

/// One cost feed entry in `GET /v1/orgs/{org}/budgets/{id}/costs` (§8.5).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CostFeedItemDoc {
    /// Commit-order feed sequence number.
    pub seq: i64,
    /// Execution organization.
    pub org: String,
    /// Budget identifier.
    pub budget_id: String,
    /// Task identifier.
    pub task_id: String,
    /// Optional opaque accounting label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Optional opaque dispatch operation identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    /// Per-task monotone version as decimal string.
    pub version: String,
    /// Cumulative direct task cost in micro-USD as decimal string.
    pub amount_microusd: String,
    /// Whether this reading is final and immutable.
    #[serde(rename = "final")]
    pub is_final: bool,
    /// Period start this task belongs to, when periodic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub period_start: Option<DateTime<Utc>>,
    /// Timestamp when recorded.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
}

impl From<CostFeedItem> for CostFeedItemDoc {
    fn from(v: CostFeedItem) -> Self {
        Self {
            seq: v.seq,
            org: v.org,
            budget_id: v.budget_id,
            task_id: v.task_id,
            label: v.label,
            operation: v.operation,
            version: v.version,
            amount_microusd: v.amount_microusd,
            is_final: v.is_final,
            period_start: v.period_start,
            created_at: v.created_at,
        }
    }
}

/// One page of `GET /v1/orgs/{org}/budgets/{id}/costs` (§8.5).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CostFeedPageDoc {
    /// Cost entries in commit order.
    pub items: Vec<CostFeedItemDoc>,
    /// Cursor for the next page, when more rows remain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    /// Resumption cursor pinned at the snapshot/read watermark.
    pub watermark: String,
}

impl From<CostFeedPage> for CostFeedPageDoc {
    fn from(v: CostFeedPage) -> Self {
        Self {
            items: v.items.into_iter().map(CostFeedItemDoc::from).collect(),
            next: v.next,
            watermark: v.watermark,
        }
    }
}

/// `POST /v1/orgs/{org}/budgets` — creates an organization-owned runtime budget.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/budgets",
    tag = "budgets",
    params(("org" = String, Path, description = "Organization name")),
    request_body = CreateBudgetRequest,
    responses(
        (status = 201, description = "Budget created.", body = BudgetDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "Parent budget not found.", body = crate::dto::ProblemDoc),
        (status = 412, description = "Budget id already exists.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_budget(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(org): Path<OrgName>,
    headers: HeaderMap,
    ApiJson(body): ApiJson<CreateBudgetRequest>,
) -> Response {
    let limit_microusd = match parse_microusd_str(&body.limit_microusd) {
        Ok(v) => v,
        Err(msg) => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput).with_detail(msg),
            );
        }
    };
    let period = match body.period.as_deref() {
        Some(raw) => match BudgetPeriod::parse(raw) {
            Ok(p) => p,
            Err(msg) => {
                return crate::problem_response(
                    Problem::new(ProblemKind::InvalidInput).with_detail(msg),
                );
            }
        },
        None => BudgetPeriod::Lifetime,
    };
    let idempotency_key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let req = CreateBudget {
        org,
        id: body.id,
        parent_id: body.parent_id,
        period,
        limit_microusd,
        enabled: body.enabled,
        idempotency_key,
    };
    match state.budgets().create(&principal, &req).await {
        Ok(view) => (StatusCode::CREATED, Json(BudgetDoc::from(view))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/budgets` — lists organization budgets.
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/budgets",
    tag = "budgets",
    params(("org" = String, Path, description = "Organization name")),
    responses(
        (status = 200, description = "Organization budgets.", body = BudgetListDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_budgets(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(org): Path<OrgName>,
) -> Response {
    match state.budgets().list(&principal, &org).await {
        Ok(items) => Json(BudgetListDoc {
            items: items.into_iter().map(BudgetDoc::from).collect(),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/budgets/{id}` — reads a single budget (§8.4).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/budgets/{id}",
    tag = "budgets",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("id" = String, Path, description = "Budget id"),
    ),
    responses(
        (status = 200, description = "Budget state.", body = BudgetDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "Budget not found.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_budget(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((org, id)): Path<(OrgName, String)>,
) -> Response {
    match state.budgets().get(&principal, &org, &id).await {
        Ok(view) => Json(BudgetDoc::from(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PUT /v1/orgs/{org}/budgets/{id}` — guarded idempotent budget upsert/update (§8.4).
#[utoipa::path(
    put,
    path = "/v1/orgs/{org}/budgets/{id}",
    tag = "budgets",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("id" = String, Path, description = "Budget id"),
    ),
    request_body = PutBudgetRequest,
    responses(
        (status = 200, description = "Budget upserted/updated.", body = BudgetDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Idempotency key conflict.", body = crate::dto::ProblemDoc),
        (status = 412, description = "Stale version or period precondition.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_budget(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((org, id)): Path<(OrgName, String)>,
    headers: HeaderMap,
    ApiJson(body): ApiJson<PutBudgetRequest>,
) -> Response {
    let Some(idempotency_key) = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
    else {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput)
                .with_detail("Idempotency-Key header is required"),
        );
    };
    let limit_microusd = match parse_microusd_str(&body.limit_microusd) {
        Ok(v) => v,
        Err(msg) => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput).with_detail(msg),
            );
        }
    };
    let period = match body.period.as_deref() {
        Some(raw) => match BudgetPeriod::parse(raw) {
            Ok(p) => p,
            Err(msg) => {
                return crate::problem_response(
                    Problem::new(ProblemKind::InvalidInput).with_detail(msg),
                );
            }
        },
        None => BudgetPeriod::Lifetime,
    };
    let if_none_match = headers
        .get("if-none-match")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        == Some("*");
    let if_match = match parse_if_match(&headers) {
        Ok(v) => v,
        Err(problem) => return crate::problem_response(problem),
    };
    let if_period_start = match headers
        .get("if-period-start")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => match DateTime::parse_from_rfc3339(raw) {
            Ok(dt) => Some(dt.with_timezone(&Utc)),
            Err(err) => {
                return crate::problem_response(
                    Problem::new(ProblemKind::InvalidInput)
                        .with_detail(format!("invalid If-Period-Start timestamp {raw:?}: {err}")),
                );
            }
        },
        None => None,
    };
    let req = PutBudget {
        org,
        id,
        parent_id: body.parent_id,
        period,
        limit_microusd,
        enabled: body.enabled,
        idempotency_key,
        if_none_match,
        if_match,
        if_period_start,
    };
    match state.budgets().put(&principal, &req).await {
        Ok(view) => Json(BudgetDoc::from(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Dispatches `POST /v1/orgs/{org}/budgets/{id}:fund` and `:disable`.
pub async fn budget_action(
    state: State<Arc<ApiState>>,
    principal: axum::Extension<daimyo_types::principal::Principal>,
    Path((org, id)): Path<(OrgName, String)>,
    headers: HeaderMap,
    body: crate::extract::Bytes,
) -> Response {
    if let Some(budget_id) = id.strip_suffix(":fund") {
        return fund_budget(
            state,
            principal,
            Path((org, budget_id.to_owned())),
            headers,
            body,
        )
        .await;
    }
    if let Some(budget_id) = id.strip_suffix(":disable") {
        return disable_budget(state, principal, Path((org, budget_id.to_owned()))).await;
    }
    crate::problem_response(
        Problem::new(ProblemKind::NotFound)
            .with_detail(format!("no route for POST /v1/orgs/{org}/budgets/{id}")),
    )
}

/// `POST /v1/orgs/{org}/budgets/{id}:fund` — raises or sets a budget limit.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/budgets/{id}:fund",
    tag = "budgets",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("id" = String, Path, description = "Budget id"),
    ),
    request_body = FundBudgetRequest,
    responses(
        (status = 200, description = "Budget funded.", body = BudgetDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "Budget not found.", body = crate::dto::ProblemDoc),
        (status = 412, description = "Stale version precondition.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn fund_budget(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((org, id)): Path<(OrgName, String)>,
    headers: HeaderMap,
    body: crate::extract::Bytes,
) -> Response {
    let parsed: FundBudgetRequest = match serde_json::from_slice(&body.0) {
        Ok(req) => req,
        Err(err) => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("invalid JSON body: {err}")),
            );
        }
    };
    let limit_microusd = match parsed.limit_microusd.as_deref() {
        Some(raw) => match parse_microusd_str(raw) {
            Ok(v) => Some(v),
            Err(msg) => {
                return crate::problem_response(
                    Problem::new(ProblemKind::InvalidInput).with_detail(msg),
                );
            }
        },
        None => None,
    };
    let add_microusd = match parsed.add_microusd.as_deref() {
        Some(raw) => match parse_microusd_str(raw) {
            Ok(v) => Some(v),
            Err(msg) => {
                return crate::problem_response(
                    Problem::new(ProblemKind::InvalidInput).with_detail(msg),
                );
            }
        },
        None => None,
    };
    let if_match = match parse_if_match(&headers) {
        Ok(v) => v,
        Err(problem) => return crate::problem_response(problem),
    };
    let Some(idempotency_key) = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
    else {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput)
                .with_detail("Idempotency-Key header is required for budget fund"),
        );
    };
    let req = FundBudget {
        limit_microusd,
        add_microusd,
        if_match,
        idempotency_key: Some(idempotency_key),
        enabled: parsed.enabled,
    };
    match state.budgets().fund(&principal, &org, &id, &req).await {
        Ok(view) => Json(BudgetDoc::from(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/orgs/{org}/budgets/{id}:disable` — disables a budget immediately.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/budgets/{id}:disable",
    tag = "budgets",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("id" = String, Path, description = "Budget id"),
    ),
    responses(
        (status = 200, description = "Budget disabled.", body = BudgetDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "Budget not found.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn disable_budget(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((org, id)): Path<(OrgName, String)>,
) -> Response {
    match state.budgets().disable(&principal, &org, &id).await {
        Ok(view) => Json(BudgetDoc::from(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/budgets/{id}/mutations/{key_digest}` — checks mutation state (§8.4).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/budgets/{id}/mutations/{key_digest}",
    tag = "budgets",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("id" = String, Path, description = "Budget id"),
        ("key_digest" = String, Path, description = "SHA-256 hex digest of the Idempotency-Key"),
    ),
    responses(
        (status = 200, description = "Mutation status.", body = BudgetMutationDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "Mutation not found.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid key digest.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_budget_mutation(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((org, id, key_digest)): Path<(OrgName, String, String)>,
) -> Response {
    match state
        .budgets()
        .get_mutation(&principal, &org, &id, &key_digest)
        .await
    {
        Ok(view) => Json(BudgetMutationDoc::from(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/budgets/{id}/costs` — cursor-paged cost feed (§8.5).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/budgets/{id}/costs",
    tag = "budgets",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("id" = String, Path, description = "Budget id"),
        BudgetCostsQuery,
    ),
    responses(
        (status = 200, description = "A page of cumulative task cost entries.", body = CostFeedPageDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "Budget not found.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid cursor or limit.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_budget_costs(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((org, id)): Path<(OrgName, String)>,
    Query(query): Query<BudgetCostsQuery>,
) -> Response {
    let q = CostFeedQuery {
        after: query.after,
        limit: query.limit,
        snapshot: query.snapshot.unwrap_or(false),
    };
    match state.budgets().list_costs(&principal, &org, &id, &q).await {
        Ok(page) => Json(CostFeedPageDoc::from(page)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

fn default_true() -> bool {
    true
}

fn parse_if_match(headers: &HeaderMap) -> Result<Option<i64>, Problem> {
    let Some(raw) = headers
        .get("if-match")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(None);
    };
    let unquoted = raw.trim_matches('"');
    unquoted.parse::<i64>().map(Some).map_err(|_| {
        Problem::new(ProblemKind::InvalidInput).with_detail(format!(
            "If-Match must be a budget version integer, got {raw:?}"
        ))
    })
}
