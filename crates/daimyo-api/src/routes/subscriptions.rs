//! Runtime event subscription management, replayable findings, and dry-run
//! trigger/subscription explanation routes.
//!
//! Binds every subscription to `(org, project, owner, destination)` with
//! revision checks, generation fencing, dual-side authorization (source read
//! AND destination delivery), bounded count/lifetime for workloads, pause /
//! resume / evaluate-now / delete, and secret-free health diagnostics.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};
use daimyo_store::event_subscriptions::{
    self, EventSubscriptionRow, UpsertEventSubscription, UpsertResult,
};
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{OrgName, ProjectName, SessionId, SwarmId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::trigger_source::{
    HeartbeatPolicy, MAX_SUBSCRIPTIONS_PER_OWNER, ObservedReader, SubscriptionTargetKind,
    TriggerSource, canonical_json_digest, validate_heartbeat_policy, validate_source_syntax,
    validate_subscription_name,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::state::ApiState;

/// Hard maximum lifetime allowed for a workload-created subscription (7 days).
const MAX_WORKLOAD_LIFETIME_SECS: i64 = 7 * 24 * 3600;
/// Maximum live subscriptions a workload principal or agent may hold simultaneously.
const MAX_WORKLOAD_SUBSCRIPTIONS: i64 = 16;

/// Body of `PUT /v1/subscriptions/by-name/{name}`.
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PutSubscriptionRequest {
    /// Owning project name.
    #[schema(value_type = String)]
    pub project: ProjectName,
    /// Destination kind (`agentOperation`, `session`, `swarm`, `workflow`, `sessionMachine`, `swarmMachine`, `findingOnly`).
    #[schema(value_type = String)]
    pub target_kind: SubscriptionTargetKind,
    /// Destination reference object (`agent`/`operation`, `session`, `swarm`, `workflow`, `grantsFrom`, etc.).
    #[schema(value_type = Object)]
    pub target_ref: Value,
    /// Typed event or observed-read source.
    #[schema(value_type = Object)]
    pub source: TriggerSource,
    /// Optional CEL filter over `event`.
    #[serde(default)]
    pub filter: Option<String>,
    /// Optional CEL input projection expression over `event`.
    #[serde(default)]
    pub input_expr: Option<String>,
    /// Optional heartbeat, inactivity, budget, and pre-admission check policy.
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub policy: Option<HeartbeatPolicy>,
    /// Optional hard expiry deadline (required/bounded for workload callers).
    #[serde(default)]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub expires_at: Option<DateTime<Utc>>,
    /// Optimistic concurrency revision check (returns 409 on mismatch).
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

/// Query parameters for `GET /v1/subscriptions`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListSubscriptionsQuery {
    /// Include soft-deleted audit records when `true`.
    #[serde(default)]
    pub include_deleted: bool,
}

/// Query parameters for `GET /v1/subscriptions/{id}/findings`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListFindingsQuery {
    /// Return findings changed strictly after monotonic `changeSeq` (`after`).
    #[serde(default)]
    pub after: i64,
    /// Page size (1..=500, default 100).
    #[serde(default)]
    pub limit: Option<i64>,
}

/// Body of `POST /v1/subscriptions/{id}/explain`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExplainSampleRequest {
    /// Sample CloudEvent to test against filter/policy/progress rules.
    pub event: CloudEvent,
    /// Optional transport sender string.
    #[serde(default)]
    pub sender: Option<String>,
}

/// Body of `POST /v1/triggers/explain` (dry-run for ordinary triggers).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExplainTriggerRequest {
    /// NATS subject shorthand (mutually exclusive with `source`).
    #[serde(default)]
    pub subject: Option<String>,
    /// Typed source (mutually exclusive with `subject`).
    #[serde(default)]
    pub source: Option<TriggerSource>,
    /// Optional CEL filter.
    #[serde(default)]
    pub filter: Option<String>,
    /// Optional CEL input projection.
    #[serde(default)]
    pub input_expr: Option<String>,
    /// Optional heartbeat/inactivity policy.
    #[serde(default)]
    pub policy: Option<HeartbeatPolicy>,
    /// Sample CloudEvent.
    pub event: CloudEvent,
    /// Optional transport subject for NATS pattern checks.
    #[serde(default)]
    pub delivery_subject: Option<String>,
    /// Optional sender identifier.
    #[serde(default)]
    pub sender: Option<String>,
}

/// Full diagnostic view of one subscription (`GET /v1/subscriptions/{id}`).
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionView {
    /// Subscription row fields.
    #[serde(flatten)]
    pub subscription: EventSubscriptionRow,
    /// Remaining read budget (`None` when unbounded).
    pub remaining_reads: Option<i64>,
    /// Remaining escalation budget (`None` when unbounded).
    pub remaining_escalations: Option<i64>,
    /// Number of active/degraded subscriptions sharing this reader key.
    pub shared_reader_subscribers: i64,
    /// Persisted shared reader status, if any.
    pub reader_state: Option<event_subscriptions::ReaderStateRow>,
    /// Recent delivery/suppression dispositions (audit summary).
    pub recent_deliveries: Vec<Value>,
}

/// `PUT /v1/subscriptions/by-name/{name}`: creates or replaces a runtime subscription.
#[utoipa::path(
    put,
    path = "/v1/subscriptions/by-name/{name}",
    tag = "subscriptions",
    params(("name" = String, Path, description = "Subscription name")),
    request_body = PutSubscriptionRequest,
    responses(
        (status = 200, description = "Subscription updated.", body = Object),
        (status = 201, description = "Subscription created.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "Referenced source or destination not found.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Revision conflict or subscription limit reached.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid subscription definition.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_subscription(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(name): Path<String>,
    Json(body): Json<PutSubscriptionRequest>,
) -> Response {
    if let Err(err) = validate_subscription_name(&name) {
        return crate::problem_response(Problem::new(ProblemKind::InvalidInput).with_detail(err));
    }
    let mut issues = validate_source_syntax(&body.source);
    if let TriggerSource::Nats { ref subject } = body.source {
        let required_prefix = format!(
            "daimyo.{}.ext.",
            daimyo_types::events::subject_token(principal.org().as_str())
        );
        if !subject.starts_with(&required_prefix) {
            issues.push(format!(
                "source.subject must start with {required_prefix:?} for this org"
            ));
        }
    }
    if let Some(policy) = &body.policy {
        issues.extend(validate_heartbeat_policy(policy));
        if let Some(hours) = &policy.active_hours
            && let Err(err) = daimyo_cron::validate_timezone(&hours.timezone)
        {
            issues.push(format!("activeHours.timezone: {err}"));
        }
    }
    let mut cel_exprs = Vec::new();
    body.source.cel_expressions("source", &mut cel_exprs);
    if let Some(policy) = &body.policy {
        policy.cel_expressions("policy", &mut cel_exprs);
    }
    for (path, src) in cel_exprs {
        if let Err(err) = daimyo_expr::Expr::compile(&src) {
            issues.push(format!("{path}: {err}"));
        }
    }
    if let Some(filter) = &body.filter
        && let Err(err) = daimyo_expr::Expr::compile(filter)
    {
        issues.push(format!("filter: {err}"));
    }
    if let Some(input_expr) = &body.input_expr
        && let Err(err) = daimyo_expr::Expr::compile(input_expr)
    {
        issues.push(format!("inputExpr: {err}"));
    }
    if !issues.is_empty() {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput)
                .with_detail("the subscription specification is invalid")
                .with_extra("issues", json!(issues)),
        );
    }

    let now = Utc::now();
    // Bound lifetime and count for workload principals (cannot escalate lifetime or privilege).
    let (expires_at, max_per_owner, bound_agent, bound_task_id, max_per_agent) = match &principal {
        Principal::Workload {
            agent, workload, ..
        } => {
            let max_exp = now + chrono::Duration::seconds(MAX_WORKLOAD_LIFETIME_SECS);
            let requested = body
                .expires_at
                .or_else(|| body.policy.as_ref().and_then(|p| p.expires_at))
                .unwrap_or(max_exp);
            if requested > max_exp {
                return crate::problem_response(
                    Problem::new(ProblemKind::PolicyDenied).with_detail(
                        "workload subscriptions cannot exceed the maximum 7d lifetime",
                    ),
                );
            }
            (
                Some(requested),
                MAX_WORKLOAD_SUBSCRIPTIONS,
                Some(agent.to_string()),
                workload.task().map(ToString::to_string),
                Some(MAX_WORKLOAD_SUBSCRIPTIONS),
            )
        }
        _ => (
            body.expires_at
                .or_else(|| body.policy.as_ref().and_then(|p| p.expires_at)),
            MAX_SUBSCRIPTIONS_PER_OWNER,
            None,
            None,
            None,
        ),
    };
    if let Some(exp) = expires_at
        && exp <= now
    {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput).with_detail("expiresAt must be in the future"),
        );
    }

    // Dual-side authorization check 1: authorize reading the source!
    if let TriggerSource::Native(ref native_src) = body.source {
        let authorizer = match state.engine.authz.authorizer(principal.org()).await {
            Ok(a) => a,
            Err(problem) => return crate::problem_response(problem),
        };
        if let Err(err) = daimyo_workflow::native_events::authorize_native_source(
            state.store(),
            &authorizer,
            &principal,
            native_src,
        )
        .await
        {
            return crate::problem_response(match err {
                daimyo_workflow::native_events::NativeEventError::Forbidden(m) => {
                    Problem::new(ProblemKind::PolicyDenied).with_detail(m)
                }
                daimyo_workflow::native_events::NativeEventError::NotFound(m) => {
                    Problem::new(ProblemKind::NotFound).with_detail(m)
                }
                daimyo_workflow::native_events::NativeEventError::Invalid(m)
                | daimyo_workflow::native_events::NativeEventError::InvalidCursor(m) => {
                    Problem::new(ProblemKind::InvalidInput).with_detail(m)
                }
                daimyo_workflow::native_events::NativeEventError::Unavailable(m) => {
                    Problem::new(ProblemKind::Unavailable).with_detail(m)
                }
            });
        }
    }

    // Dual-side authorization check 2: authorize writing to the destination and
    // resolve server-owned identifiers (e.g. machine `instanceId` from host).
    let normalized_target_ref = match authorize_and_normalize_destination(
        &state,
        &principal,
        &body.project,
        body.target_kind,
        &body.target_ref,
    )
    .await
    {
        Ok(v) => v,
        Err(problem) => return crate::problem_response(problem),
    };

    // Admission-time MCP/HTTP grant permission check (with Cedar + project + workload narrowing).
    let (grant_agent, grant_digest) = match validate_source_grants(&state, &principal, &body).await
    {
        Ok(info) => info,
        Err(problem) => return crate::problem_response(problem),
    };

    let source_json = match serde_json::to_value(&body.source) {
        Ok(v) => v,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Internal).with_detail(e.to_string()),
            );
        }
    };
    let policy_json = match body.policy.as_ref().map(serde_json::to_value).transpose() {
        Ok(v) => v,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Internal).with_detail(e.to_string()),
            );
        }
    };
    let owner_sub = principal.sub();
    let owner_json = match serde_json::to_value(&principal) {
        Ok(v) => v,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Internal).with_detail(e.to_string()),
            );
        }
    };
    // Use `instanceId` as `target_ref_key` for machine targets so API PUT,
    // machine PUT, and continuation transfer share one identity key (M-1).
    let target_ref_key = if matches!(
        body.target_kind,
        SubscriptionTargetKind::SessionMachine | SubscriptionTargetKind::SwarmMachine
    ) {
        normalized_target_ref["instanceId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| canonical_json_digest(&normalized_target_ref))
    } else {
        canonical_json_digest(&normalized_target_ref)
    };
    let auth_eq = match (&grant_agent, &grant_digest) {
        (Some(ag), Some(dg)) => format!("{owner_sub}|{ag}|{dg}"),
        _ => owner_sub.clone(),
    };
    let reader_key = event_subscriptions::compute_reader_key(
        principal.org().as_str(),
        &auth_eq,
        &source_json,
        body.target_kind.as_str(),
        "incremental",
    );
    let effective_bound_agent = bound_agent.as_deref().or(grant_agent.as_deref());
    let id = ulid::Ulid::generate().to_string();

    let mut tx = match state.store().engine_tx().await {
        Ok(tx) => tx,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    let res = event_subscriptions::upsert(
        &mut tx,
        &UpsertEventSubscription {
            id: &id,
            org_id: principal.org().as_str(),
            project: body.project.as_str(),
            name: &name,
            owner_sub: &owner_sub,
            owner_principal: &owner_json,
            created_by: &owner_sub,
            target_kind: body.target_kind.as_str(),
            target_ref: &normalized_target_ref,
            target_ref_key: &target_ref_key,
            source: &source_json,
            reader_key: &reader_key,
            filter: body.filter.as_deref(),
            input_expr: body.input_expr.as_deref(),
            policy: policy_json.as_ref(),
            expires_at,
            next_check_at: Some(now),
            expected_revision: body.expected_revision,
            bound_agent: effective_bound_agent,
            bound_task_id: bound_task_id.as_deref(),
            max_per_owner,
            max_per_agent,
        },
    )
    .await;
    match res {
        Ok(UpsertResult::Saved { row, created }) => {
            let _ = daimyo_store::log_wake::notify_work(&mut tx, "observations").await;
            if let Err(e) = tx.commit().await {
                return crate::problem_response(
                    Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
                );
            }
            let status = if created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            };
            (status, Json(row)).into_response()
        }
        Ok(UpsertResult::RevisionConflict { actual }) => crate::problem_response(
            Problem::new(ProblemKind::Conflict)
                .with_detail(format!(
                    "subscription revision conflict (current: {actual})"
                ))
                .with_extra("actualRevision", json!(actual)),
        ),
        Ok(UpsertResult::LimitReached) => crate::problem_response(
            Problem::new(ProblemKind::Conflict)
                .with_detail("maximum runtime subscriptions reached for this owner or agent"),
        ),
        Err(e) => crate::problem_response(
            Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
        ),
    }
}

/// `GET /v1/subscriptions`: lists runtime subscriptions owned by caller (or org for org admins).
#[utoipa::path(
    get,
    path = "/v1/subscriptions",
    tag = "subscriptions",
    params(("includeDeleted" = Option<bool>, Query, description = "Include soft-deleted audit records when true.")),
    responses(
        (status = 200, description = "Runtime subscriptions visible to caller.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_subscriptions(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Query(query): Query<ListSubscriptionsQuery>,
) -> Response {
    let admin = is_org_admin(&state, &principal).await;
    let mut conn = match state.store().engine_conn().await {
        Ok(c) => c,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    let owner_filter = if admin { None } else { Some(principal.sub()) };
    match event_subscriptions::list(
        &mut conn,
        principal.org().as_str(),
        owner_filter.as_deref(),
        query.include_deleted,
    )
    .await
    {
        Ok(items) => Json(json!({ "items": items })).into_response(),
        Err(e) => crate::problem_response(
            Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
        ),
    }
}

/// `GET /v1/subscriptions/{id}`: inspects a subscription with full health and recent dispositions.
#[utoipa::path(
    get,
    path = "/v1/subscriptions/{id}",
    tag = "subscriptions",
    params(("id" = String, Path, description = "Subscription id")),
    responses(
        (status = 200, description = "Subscription details and health summary.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such subscription.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_subscription(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
) -> Response {
    let admin = is_org_admin(&state, &principal).await;
    let mut conn = match state.store().engine_conn().await {
        Ok(c) => c,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    let row = match load_authorized_subscription(&mut conn, &principal, admin, &id).await {
        Ok(r) => r,
        Err(p) => return crate::problem_response(p),
    };
    let recent_deliveries = event_subscriptions::list_recent_deliveries(&mut conn, &id, 25)
        .await
        .unwrap_or_default();
    let shared_reader_subscribers =
        event_subscriptions::count_reader_subscribers(&mut conn, &row.reader_key)
            .await
            .unwrap_or(0);
    let reader_state = event_subscriptions::get_reader_state(&mut conn, &row.reader_key)
        .await
        .ok()
        .flatten();
    let policy: Option<HeartbeatPolicy> = row
        .policy
        .as_ref()
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    let remaining_reads = policy
        .as_ref()
        .and_then(|p| p.max_reads)
        .map(|max| (max as i64).saturating_sub(row.reads_count));
    let remaining_escalations = policy
        .as_ref()
        .and_then(|p| p.max_escalations)
        .map(|max| (max as i64).saturating_sub(row.escalations_count));
    Json(SubscriptionView {
        subscription: row,
        remaining_reads,
        remaining_escalations,
        shared_reader_subscribers,
        reader_state,
        recent_deliveries,
    })
    .into_response()
}

/// `POST /v1/subscriptions/{id}/pause`: stops new work while keeping checkpoint.
#[utoipa::path(
    post,
    path = "/v1/subscriptions/{id}/pause",
    tag = "subscriptions",
    params(("id" = String, Path, description = "Subscription id")),
    responses(
        (status = 200, description = "Subscription paused.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such subscription.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Subscription cannot be paused in its current status.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn pause_subscription(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
) -> Response {
    let admin = is_org_admin(&state, &principal).await;
    let mut tx = match state.store().engine_tx().await {
        Ok(tx) => tx,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    let current = match load_authorized_subscription(&mut tx, &principal, admin, &id).await {
        Ok(r) => r,
        Err(p) => return crate::problem_response(p),
    };
    let updated = match event_subscriptions::pause(&mut tx, &id).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return crate::problem_response(Problem::new(ProblemKind::Conflict).with_detail(
                format!(
                    "subscription {id} in status {} cannot be paused",
                    current.status
                ),
            ));
        }
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    if let Err(e) = tx.commit().await {
        return crate::problem_response(
            Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
        );
    }
    Json(json!({
        "subscription": updated,
        "checkpointPreserved": updated.cursor.is_some(),
        "replayable": updated.checkpoint_established,
    }))
    .into_response()
}

/// `POST /v1/subscriptions/{id}/resume`: resumes a paused subscription after revalidating access.
#[utoipa::path(
    post,
    path = "/v1/subscriptions/{id}/resume",
    tag = "subscriptions",
    params(("id" = String, Path, description = "Subscription id")),
    responses(
        (status = 200, description = "Subscription resumed.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such subscription.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Subscription is expired or not paused.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn resume_subscription(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
) -> Response {
    let admin = is_org_admin(&state, &principal).await;
    let mut tx = match state.store().engine_tx().await {
        Ok(tx) => tx,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    let current = match load_authorized_subscription(&mut tx, &principal, admin, &id).await {
        Ok(r) => r,
        Err(p) => return crate::problem_response(p),
    };
    if let Some(exp) = current.expires_at
        && exp <= Utc::now()
    {
        return crate::problem_response(
            Problem::new(ProblemKind::Conflict)
                .with_detail("subscription has expired and cannot silently renew"),
        );
    }
    let updated = match event_subscriptions::resume(&mut tx, &id, Utc::now()).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return crate::problem_response(Problem::new(ProblemKind::Conflict).with_detail(
                format!(
                    "subscription {id} in status {} is not paused",
                    current.status
                ),
            ));
        }
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    let _ = daimyo_store::log_wake::notify_work(&mut tx, "observations").await;
    if let Err(e) = tx.commit().await {
        return crate::problem_response(
            Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
        );
    }
    Json(json!({
        "subscription": updated,
        "resumedFromCursor": updated.cursor.is_some(),
        "degradedReason": updated.degraded_reason,
    }))
    .into_response()
}

/// `POST /v1/subscriptions/{id}/evaluate`: schedules an immediate evaluation.
#[utoipa::path(
    post,
    path = "/v1/subscriptions/{id}/evaluate",
    tag = "subscriptions",
    params(("id" = String, Path, description = "Subscription id")),
    responses(
        (status = 202, description = "Evaluation scheduled.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such subscription.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Subscription cannot be evaluated in its current status.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn evaluate_subscription_now(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
) -> Response {
    let admin = is_org_admin(&state, &principal).await;
    let mut tx = match state.store().engine_tx().await {
        Ok(tx) => tx,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    let current = match load_authorized_subscription(&mut tx, &principal, admin, &id).await {
        Ok(r) => r,
        Err(p) => return crate::problem_response(p),
    };
    let updated = match event_subscriptions::request_evaluate(&mut tx, &id, Utc::now()).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return crate::problem_response(Problem::new(ProblemKind::Conflict).with_detail(
                format!(
                    "subscription {id} in status {} cannot be evaluated",
                    current.status
                ),
            ));
        }
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    let _ = daimyo_store::log_wake::notify_work(&mut tx, "observations").await;
    if let Err(e) = tx.commit().await {
        return crate::problem_response(
            Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
        );
    }
    (StatusCode::ACCEPTED, Json(updated)).into_response()
}

/// `DELETE /v1/subscriptions/{id}`: fences and detaches subscription, retaining audit history.
#[utoipa::path(
    delete,
    path = "/v1/subscriptions/{id}",
    tag = "subscriptions",
    params(("id" = String, Path, description = "Subscription id")),
    responses(
        (status = 204, description = "Subscription deleted."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such subscription.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn delete_subscription(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
) -> Response {
    let admin = is_org_admin(&state, &principal).await;
    let mut tx = match state.store().engine_tx().await {
        Ok(tx) => tx,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    if let Err(p) = load_authorized_subscription(&mut tx, &principal, admin, &id).await {
        return crate::problem_response(p);
    }
    match event_subscriptions::delete(&mut tx, &id).await {
        Ok(true) => {
            if let Err(e) = tx.commit().await {
                return crate::problem_response(
                    Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
                );
            }
            StatusCode::NO_CONTENT.into_response()
        }
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => crate::problem_response(
            Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
        ),
    }
}

/// `GET /v1/subscriptions/{id}/findings`: resumable replay of keyed findings ordered
/// by monotonic `changeSeq` with per-row access recheck.
#[utoipa::path(
    get,
    path = "/v1/subscriptions/{id}/findings",
    tag = "subscriptions",
    params(
        ("id" = String, Path, description = "Subscription id"),
        ("after" = Option<i64>, Query, description = "Return findings changed after this changeSeq."),
        ("limit" = Option<i64>, Query, description = "Maximum findings to return (1..=500, default 100)."),
    ),
    responses(
        (status = 200, description = "Page of subscription findings.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such subscription.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_subscription_findings(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
    Query(query): Query<ListFindingsQuery>,
) -> Response {
    let admin = is_org_admin(&state, &principal).await;
    let mut conn = match state.store().engine_conn().await {
        Ok(c) => c,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    let sub = match load_authorized_subscription(&mut conn, &principal, admin, &id).await {
        Ok(r) => r,
        Err(p) => return crate::problem_response(p),
    };
    drop(conn);
    let authorizer = match state.engine.authz.authorizer(principal.org()).await {
        Ok(a) => a,
        Err(problem) => return crate::problem_response(problem),
    };
    // Re-check source read authorization on replay so revoked access never leaks findings.
    let parsed_source = serde_json::from_value::<TriggerSource>(sub.source.clone()).ok();
    match parsed_source.as_ref() {
        Some(TriggerSource::Native(native_src)) => {
            if let Err(err) = daimyo_workflow::native_events::authorize_native_source(
                state.store(),
                &authorizer,
                &principal,
                native_src,
            )
            .await
            {
                return crate::problem_response(
                    Problem::new(ProblemKind::PolicyDenied).with_detail(err.to_string()),
                );
            }
        }
        Some(TriggerSource::McpEvent(_)) | Some(TriggerSource::ObservedRead(_)) => {
            if let Some(agent_name) = sub
                .target_ref
                .get("agent")
                .and_then(Value::as_str)
                .or_else(|| sub.target_ref.get("grantsFrom").and_then(Value::as_str))
            {
                let Ok(project) = sub.project.parse::<ProjectName>() else {
                    return crate::problem_response(
                        Problem::new(ProblemKind::PolicyDenied).with_detail("invalid project"),
                    );
                };
                if let Err(p) =
                    authorize_granting_agent(&state, &principal, &project, agent_name).await
                {
                    return crate::problem_response(p);
                }
            }
        }
        _ => {}
    }

    let mut conn = match state.store().engine_conn().await {
        Ok(c) => c,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let raw_items =
        match event_subscriptions::list_findings_after(&mut conn, &id, query.after, limit).await {
            Ok(items) => items,
            Err(e) => {
                return crate::problem_response(
                    Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
                );
            }
        };
    let next_after = raw_items
        .last()
        .map(|f| f.change_seq)
        .unwrap_or(query.after);

    // Recheck row-level `Action::ApprovalRead` for approval findings before returning evidence.
    let approval_ids: Vec<String> = raw_items
        .iter()
        .filter_map(|f| f.finding_key.strip_prefix("approval:").map(str::to_owned))
        .collect();
    let approval_map: std::collections::HashMap<String, daimyo_store::approvals::ApprovalRow> =
        if approval_ids.is_empty() {
            std::collections::HashMap::new()
        } else {
            match daimyo_store::approvals::get_many(&mut conn, &approval_ids).await {
                Ok(rows) => rows.into_iter().map(|r| (r.id.clone(), r)).collect(),
                Err(e) => {
                    return crate::problem_response(
                        Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
                    );
                }
            }
        };
    let items: Vec<_> = raw_items
        .into_iter()
        .filter(|f| {
            let Some(aid) = f.finding_key.strip_prefix("approval:") else {
                return true;
            };
            let Some(row) = approval_map.get(aid) else {
                return false;
            };
            authorizer
                .evaluate(&AuthzRequest {
                    principal: principal.clone(),
                    action: Action::ApprovalRead,
                    resource: Resource::Approval {
                        org: principal.org().clone(),
                        workflow_run: (!row.workflow_run_id.is_empty())
                            .then(|| row.workflow_run_id.clone()),
                        id: row.id.clone(),
                        assignees: row.assignees.clone(),
                    },
                    context: AuthzContext::default(),
                })
                .allowed
        })
        .collect();

    Json(json!({
        "items": items,
        "nextAfter": next_after,
        "degradedReason": sub.degraded_reason,
        "status": sub.status,
    }))
    .into_response()
}

/// `POST /v1/subscriptions/{id}/explain`: dry-run sample check without inference or dispatch.
#[utoipa::path(
    post,
    path = "/v1/subscriptions/{id}/explain",
    tag = "subscriptions",
    params(("id" = String, Path, description = "Subscription id")),
    request_body = Object,
    responses(
        (status = 200, description = "Dry-run explanation for the sample event.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such subscription.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn explain_subscription(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<String>,
    Json(body): Json<ExplainSampleRequest>,
) -> Response {
    let admin = is_org_admin(&state, &principal).await;
    let mut conn = match state.store().engine_conn().await {
        Ok(c) => c,
        Err(e) => {
            return crate::problem_response(
                Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()),
            );
        }
    };
    let sub = match load_authorized_subscription(&mut conn, &principal, admin, &id).await {
        Ok(r) => r,
        Err(p) => return crate::problem_response(p),
    };
    let policy: Option<HeartbeatPolicy> = sub
        .policy
        .as_ref()
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    let me = format!("observations/{}", sub.id);
    let outcome = daimyo_workflow::observation::explain_sample_for_subscription(
        &sub,
        policy.as_ref(),
        Some(&me),
        &body.event,
        body.sender.as_deref(),
        Utc::now(),
    );
    Json(json!({
        "subscriptionId": sub.id,
        "generation": sub.generation,
        "revision": sub.revision,
        "status": sub.status,
        "degradedReason": sub.degraded_reason,
        "outcome": outcome,
    }))
    .into_response()
}

/// `POST /v1/triggers/explain`: dry-run source + filter + policy check for ordinary triggers.
#[utoipa::path(
    post,
    path = "/v1/triggers/explain",
    tag = "subscriptions",
    request_body = Object,
    responses(
        (status = 200, description = "Dry-run explanation for the trigger sample.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid trigger source.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn explain_trigger(
    axum::Extension(_principal): axum::Extension<Principal>,
    Json(body): Json<ExplainTriggerRequest>,
) -> Response {
    let source = match daimyo_types::trigger_source::resolve_source(
        body.subject.as_deref(),
        body.source.as_ref(),
    ) {
        Ok(s) => s,
        Err(err) => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput).with_detail(err),
            );
        }
    };
    let issues = validate_source_syntax(&source);
    if !issues.is_empty() {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput)
                .with_detail("invalid trigger source")
                .with_extra("issues", json!(issues)),
        );
    }
    if let TriggerSource::Nats { subject: pat } = &source
        && let Some(delivery) = body.delivery_subject.as_deref()
        && !daimyo_workflow::subject_matches(pat, delivery)
    {
        return Json(json!({
            "sourceKind": source.kind_name(),
            "outcome": {
                "wouldDeliver": false,
                "disposition": "suppressed_source",
                "reason": format!("delivery subject {delivery:?} does not match pattern {pat:?}"),
                "countsAsProgress": false,
                "isTerminal": false,
            }
        }))
        .into_response();
    }
    let outcome = daimyo_workflow::observation::explain_sample(
        body.filter.as_deref(),
        body.input_expr.as_deref(),
        body.policy.as_ref(),
        None,
        &body.event,
        body.sender.as_deref(),
        Utc::now(),
    );
    Json(json!({
        "sourceKind": source.kind_name(),
        "outcome": outcome,
    }))
    .into_response()
}

async fn load_authorized_subscription(
    conn: &mut sqlx::PgConnection,
    principal: &Principal,
    is_admin: bool,
    id: &str,
) -> Result<EventSubscriptionRow, Problem> {
    let row = event_subscriptions::get(conn, id)
        .await
        .map_err(|e| Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()))?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("subscription {id} not found"))
        })?;
    if row.org_id != principal.org().as_str() {
        return Err(
            Problem::new(ProblemKind::NotFound).with_detail(format!("subscription {id} not found"))
        );
    }
    if row.owner_sub != principal.sub() && !is_admin {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("subscription belongs to another principal"));
    }
    Ok(row)
}

async fn authorize_and_normalize_destination(
    state: &ApiState,
    principal: &Principal,
    project: &ProjectName,
    target_kind: SubscriptionTargetKind,
    target_ref: &Value,
) -> Result<Value, Problem> {
    let org: OrgName = principal.org().clone();
    match target_kind {
        SubscriptionTargetKind::FindingOnly => Ok(target_ref.clone()),
        SubscriptionTargetKind::SessionMachine => {
            let sid: SessionId = target_ref["sessionId"]
                .as_str()
                .ok_or_else(|| {
                    Problem::new(ProblemKind::InvalidInput)
                        .with_detail("sessionMachine requires targetRef.sessionId")
                })?
                .parse()
                .map_err(|_| {
                    Problem::new(ProblemKind::InvalidInput).with_detail("invalid sessionId")
                })?;
            let mut conn =
                state.store().engine_conn().await.map_err(|e| {
                    Problem::new(ProblemKind::Unavailable).with_detail(e.to_string())
                })?;
            let session = daimyo_store::sessions::get(&mut conn, &sid)
                .await
                .map_err(|e| Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()))?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("session {sid} not found"))
                })?;
            if session.org_id != org.as_str() || session.project != project.as_str() {
                return Err(Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("session {sid} not found in project {project}")));
            }
            let agent = session.agent.parse().map_err(|_| {
                Problem::new(ProblemKind::Unavailable).with_detail("invalid session agent")
            })?;
            let authorizer = state.engine.authz.authorizer(&org).await?;
            authorizer
                .authorize(
                    state.store(),
                    &AuthzRequest {
                        principal: principal.clone(),
                        action: Action::SessionUse,
                        resource: Resource::Session {
                            org: org.clone(),
                            project: project.clone(),
                            agent,
                            session: sid.clone(),
                            owner: session.owner,
                            call: String::new(),
                        },
                        context: AuthzContext::default(),
                    },
                    None,
                )
                .await
                .map_err(|e| Problem::new(ProblemKind::PolicyDenied).with_detail(e.to_string()))?;
            let instance = daimyo_store::machines::get_by_host(&mut conn, "session", sid.as_str())
                .await
                .map_err(|e| Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()))?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::Conflict)
                        .with_detail(format!("session {sid} has no attached machine"))
                })?;
            if instance.org_id != org.as_str() {
                return Err(Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("session {sid} has no attached machine")));
            }
            if let Some(caller_inst) = target_ref.get("instanceId").and_then(Value::as_str)
                && caller_inst != instance.id
            {
                return Err(Problem::new(ProblemKind::PolicyDenied)
                    .with_detail("targetRef.instanceId does not match the authorized session"));
            }
            let mut normalized = target_ref.clone();
            if let Some(obj) = normalized.as_object_mut() {
                obj.insert("sessionId".into(), json!(sid.as_str()));
                obj.insert("instanceId".into(), json!(instance.id));
            }
            Ok(normalized)
        }
        SubscriptionTargetKind::SwarmMachine => {
            let sid: SwarmId = target_ref["swarmId"]
                .as_str()
                .ok_or_else(|| {
                    Problem::new(ProblemKind::InvalidInput)
                        .with_detail("swarmMachine requires targetRef.swarmId")
                })?
                .parse()
                .map_err(|_| {
                    Problem::new(ProblemKind::InvalidInput).with_detail("invalid swarmId")
                })?;
            let mut conn =
                state.store().engine_conn().await.map_err(|e| {
                    Problem::new(ProblemKind::Unavailable).with_detail(e.to_string())
                })?;
            let swarm = daimyo_store::swarms::get(&mut conn, &sid)
                .await
                .map_err(|e| Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()))?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("swarm {sid} not found"))
                })?;
            if swarm.org_id != org.as_str() || swarm.project != project.as_str() {
                return Err(Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("swarm {sid} not found in project {project}")));
            }
            let authorizer = state.engine.authz.authorizer(&org).await?;
            authorizer
                .authorize(
                    state.store(),
                    &AuthzRequest {
                        principal: principal.clone(),
                        action: Action::SwarmManage,
                        resource: Resource::Swarm {
                            org: org.clone(),
                            project: project.clone(),
                            swarm: sid.clone(),
                            owner: swarm.owner,
                            state: swarm.state.as_str().to_owned(),
                        },
                        context: AuthzContext::default(),
                    },
                    None,
                )
                .await
                .map_err(|e| Problem::new(ProblemKind::PolicyDenied).with_detail(e.to_string()))?;
            let instance = daimyo_store::machines::get_by_host(&mut conn, "swarm", sid.as_str())
                .await
                .map_err(|e| Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()))?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::Conflict)
                        .with_detail(format!("swarm {sid} has no attached machine"))
                })?;
            if instance.org_id != org.as_str() {
                return Err(Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("swarm {sid} has no attached machine")));
            }
            if let Some(caller_inst) = target_ref.get("instanceId").and_then(Value::as_str)
                && caller_inst != instance.id
            {
                return Err(Problem::new(ProblemKind::PolicyDenied)
                    .with_detail("targetRef.instanceId does not match the authorized swarm"));
            }
            let mut normalized = target_ref.clone();
            if let Some(obj) = normalized.as_object_mut() {
                obj.insert("swarmId".into(), json!(sid.as_str()));
                obj.insert("instanceId".into(), json!(instance.id));
            }
            Ok(normalized)
        }
        SubscriptionTargetKind::AgentOperation | SubscriptionTargetKind::Session => {
            let agent = target_ref["agent"].as_str().ok_or_else(|| {
                Problem::new(ProblemKind::InvalidInput).with_detail("targetRef.agent is required")
            })?;
            let operation = target_ref["operation"].as_str().ok_or_else(|| {
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail("targetRef.operation is required")
            })?;
            let authorizer = state.engine.authz.authorizer(&org).await?;
            let agent_name = agent.parse().map_err(|_| {
                Problem::new(ProblemKind::InvalidInput).with_detail("invalid agent")
            })?;
            let op_name = operation.parse().map_err(|_| {
                Problem::new(ProblemKind::InvalidInput).with_detail("invalid operation")
            })?;
            authorizer
                .authorize(
                    state.store(),
                    &AuthzRequest {
                        principal: principal.clone(),
                        action: Action::AgentInvoke,
                        resource: Resource::Operation {
                            org,
                            project: project.clone(),
                            agent: agent_name,
                            operation: op_name,
                        },
                        context: AuthzContext::default(),
                    },
                    None,
                )
                .await
                .map_err(|e| Problem::new(ProblemKind::PolicyDenied).with_detail(e.to_string()))?;
            Ok(target_ref.clone())
        }
        SubscriptionTargetKind::Swarm => {
            if let Some(raw_id) = target_ref.pointer("/swarm/id").and_then(Value::as_str) {
                let sid: SwarmId = raw_id.parse().map_err(|_| {
                    Problem::new(ProblemKind::InvalidInput)
                        .with_detail("invalid targetRef.swarm.id")
                })?;
                let mut conn = state.store().engine_conn().await.map_err(|e| {
                    Problem::new(ProblemKind::Unavailable).with_detail(e.to_string())
                })?;
                let swarm = daimyo_store::swarms::get(&mut conn, &sid)
                    .await
                    .map_err(|e| Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()))?
                    .ok_or_else(|| {
                        Problem::new(ProblemKind::NotFound)
                            .with_detail(format!("swarm {sid} not found"))
                    })?;
                if swarm.org_id != org.as_str() || swarm.project != project.as_str() {
                    return Err(Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("swarm {sid} not found in project {project}")));
                }
                let authorizer = state.engine.authz.authorizer(&org).await?;
                authorizer
                    .authorize(
                        state.store(),
                        &AuthzRequest {
                            principal: principal.clone(),
                            action: Action::SwarmPost,
                            resource: Resource::Swarm {
                                org,
                                project: project.clone(),
                                swarm: sid,
                                owner: swarm.owner,
                                state: swarm.state.as_str().to_owned(),
                            },
                            context: AuthzContext::default(),
                        },
                        None,
                    )
                    .await
                    .map_err(|e| {
                        Problem::new(ProblemKind::PolicyDenied).with_detail(e.to_string())
                    })?;
            } else if let Some(raw_key) = target_ref.pointer("/swarm/key").and_then(Value::as_str) {
                // `swarm.key` is evaluated as CEL at delivery time. Only authorize against
                // a concrete swarm / SwarmCreate at create time when `raw_key` is a
                // constant CEL literal; dynamic expressions defer to delivery time (M-2).
                let const_key = daimyo_expr::Expr::compile(raw_key)
                    .ok()
                    .and_then(|e| {
                        let scope = daimyo_expr::Scope::new();
                        e.eval(&scope, "swarm.key").ok()
                    })
                    .and_then(|v| v.as_str().map(str::to_owned));
                if let Some(literal_key) = const_key {
                    let mut conn = state.store().engine_conn().await.map_err(|e| {
                        Problem::new(ProblemKind::Unavailable).with_detail(e.to_string())
                    })?;
                    let existing = daimyo_store::swarms::find_by_key_active_in_project(
                        &mut conn,
                        &org,
                        project,
                        &literal_key,
                    )
                    .await
                    .map_err(|e| {
                        Problem::new(ProblemKind::Unavailable).with_detail(e.to_string())
                    })?;
                    let authorizer = state.engine.authz.authorizer(&org).await?;
                    if let Some(swarm) = existing {
                        let sid: SwarmId = swarm.id.parse().map_err(|_| {
                            Problem::new(ProblemKind::Internal)
                                .with_detail("invalid stored swarm id")
                        })?;
                        authorizer
                            .authorize(
                                state.store(),
                                &AuthzRequest {
                                    principal: principal.clone(),
                                    action: Action::SwarmPost,
                                    resource: Resource::Swarm {
                                        org,
                                        project: project.clone(),
                                        swarm: sid,
                                        owner: swarm.owner,
                                        state: swarm.state.as_str().to_owned(),
                                    },
                                    context: AuthzContext::default(),
                                },
                                None,
                            )
                            .await
                            .map_err(|e| {
                                Problem::new(ProblemKind::PolicyDenied).with_detail(e.to_string())
                            })?;
                    } else {
                        authorizer
                            .authorize(
                                state.store(),
                                &AuthzRequest {
                                    principal: principal.clone(),
                                    action: Action::SwarmCreate,
                                    resource: Resource::Project {
                                        org,
                                        project: project.clone(),
                                    },
                                    context: AuthzContext::default(),
                                },
                                None,
                            )
                            .await
                            .map_err(|e| {
                                Problem::new(ProblemKind::PolicyDenied).with_detail(e.to_string())
                            })?;
                    }
                }
            } else {
                return Err(Problem::new(ProblemKind::InvalidInput).with_detail(
                    "swarm target requires targetRef.swarm.id or targetRef.swarm.key",
                ));
            }
            Ok(target_ref.clone())
        }
        SubscriptionTargetKind::Workflow => {
            let wf = target_ref["workflow"].as_str().ok_or_else(|| {
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail("workflow target requires targetRef.workflow")
            })?;
            let authorizer = state.engine.authz.authorizer(&org).await?;
            authorizer
                .authorize(
                    state.store(),
                    &AuthzRequest {
                        principal: principal.clone(),
                        action: Action::WorkflowStart,
                        resource: Resource::Workflow {
                            org,
                            project: project.clone(),
                            workflow: wf.to_owned(),
                        },
                        context: AuthzContext::default(),
                    },
                    None,
                )
                .await
                .map_err(|e| Problem::new(ProblemKind::PolicyDenied).with_detail(e.to_string()))?;
            Ok(target_ref.clone())
        }
        SubscriptionTargetKind::WaitEvent => Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("waitEvent subscriptions are managed internally by workflow runs")),
    }
}

/// Checks org-admin authority via Cedar (`Action::AuditVerify`, granted only by org Policy).
async fn is_org_admin(state: &ApiState, principal: &Principal) -> bool {
    let Ok(authorizer) = state.engine.authz.authorizer(principal.org()).await else {
        return false;
    };
    authorizer
        .evaluate(&AuthzRequest {
            principal: principal.clone(),
            action: Action::AuditVerify,
            resource: Resource::Org {
                org: principal.org().clone(),
            },
            context: AuthzContext::default(),
        })
        .allowed
}

async fn authorize_granting_agent(
    state: &ApiState,
    principal: &Principal,
    project: &ProjectName,
    agent_name: &str,
) -> Result<daimyo_store::agents::AgentRow, Problem> {
    let parsed_agent = agent_name
        .parse()
        .map_err(|_| Problem::new(ProblemKind::InvalidInput).with_detail("invalid agent name"))?;
    if let Principal::Workload {
        project: wp,
        agent: wa,
        ..
    } = principal
        && (wp != project || wa != &parsed_agent)
    {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("a workload cannot borrow grants from another agent or project"));
    }
    let authorizer = state.engine.authz.authorizer(principal.org()).await?;
    if !matches!(
        principal,
        Principal::Workload {
            project: wp,
            agent: wa,
            ..
        } if wp == project && wa == &parsed_agent
    ) {
        authorizer
            .authorize(
                state.store(),
                &AuthzRequest {
                    principal: principal.clone(),
                    action: Action::AgentUseGrants,
                    resource: Resource::Agent {
                        org: principal.org().clone(),
                        project: project.clone(),
                        agent: parsed_agent,
                    },
                    context: AuthzContext::default(),
                },
                None,
            )
            .await
            .map_err(|e| Problem::new(ProblemKind::PolicyDenied).with_detail(e.to_string()))?;
    }

    let mut conn = state
        .store()
        .engine_conn()
        .await
        .map_err(|e| Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()))?;
    let agent = daimyo_store::agents::get(&mut conn, principal.org().as_str(), agent_name)
        .await
        .map_err(|e| Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()))?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("agent {agent_name:?} not found"))
        })?;
    if agent.project != project.as_str() {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("granting agent belongs to a different project"));
    }
    Ok(agent)
}

async fn validate_source_grants(
    state: &ApiState,
    principal: &Principal,
    body: &PutSubscriptionRequest,
) -> Result<(Option<String>, Option<String>), Problem> {
    let mut readers = Vec::new();
    let mcp_event = match &body.source {
        TriggerSource::McpEvent(src) => Some(src),
        TriggerSource::ObservedRead(obs) => {
            readers.push(&obs.reader);
            None
        }
        _ => None,
    };
    if let Some(policy) = &body.policy {
        if let Some(check) = &policy.check {
            readers.push(&check.reader);
        }
        if let Some(recheck) = policy.inactivity.as_ref().and_then(|i| i.recheck.as_ref()) {
            readers.push(&recheck.reader);
        }
    }
    if mcp_event.is_none() && readers.is_empty() {
        return Ok((None, None));
    }
    let agent_name = body
        .target_ref
        .get("agent")
        .and_then(Value::as_str)
        .or_else(|| body.target_ref.get("grantsFrom").and_then(Value::as_str))
        .ok_or_else(|| {
            Problem::new(ProblemKind::PolicyDenied).with_detail(
                "MCP/HTTP observation sources require targetRef.agent or targetRef.grantsFrom for grant authorization",
            )
        })?;
    let agent = authorize_granting_agent(state, principal, &body.project, agent_name).await?;
    let mut grants: Vec<daimyo_types::crd::GrantSpec> =
        serde_json::from_value(agent.spec["grants"].clone()).unwrap_or_default();

    // Workloads can only use their effective (narrowed, unrevoked) grant set.
    if let Principal::Workload { workload, .. } = principal {
        let mut conn = state
            .store()
            .engine_conn()
            .await
            .map_err(|e| Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()))?;
        let gs = daimyo_store::grant_state::get_workload(&mut conn, workload)
            .await
            .map_err(|e| Problem::new(ProblemKind::Unavailable).with_detail(e.to_string()))?
            .ok_or_else(|| {
                Problem::new(ProblemKind::PolicyDenied)
                    .with_detail("workload grant state not found")
            })?;
        if gs.drain_state != daimyo_store::grant_state::GrantDrainState::Active {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("workload grants are revoked or draining"));
        }
        if let Some(effective) = gs.effective_grants {
            grants = effective;
        }
    }

    let mut used_grants = Vec::new();
    if let Some(ev) = mcp_event {
        let grant = grants
            .iter()
            .find(|g| g.name == ev.grant && g.mcp.is_some())
            .ok_or_else(|| {
                Problem::new(ProblemKind::PolicyDenied)
                    .with_detail(format!("mcp grant {:?} is not declared on agent", ev.grant))
            })?;
        let mcp = grant.mcp.as_ref().unwrap();
        if matches!(
            mcp.auth,
            Some(daimyo_types::crd::GrantAuth::TaskToken { .. })
        ) {
            return Err(Problem::new(ProblemKind::InvalidInput).with_detail(
                "taskToken grants are not yet supported for unattended MCP event subscriptions",
            ));
        }
        daimyo_workflow::mcp_event_client::authorize_mcp_event(mcp, ev)
            .map_err(|e| Problem::new(ProblemKind::PolicyDenied).with_detail(e.to_string()))?;
        used_grants.push(serde_json::to_value(grant).unwrap_or(Value::Null));
    }
    for reader in readers {
        match reader {
            ObservedReader::Mcp { grant, tool, .. } => {
                let g = grants
                    .iter()
                    .find(|g| g.name == *grant && g.mcp.is_some())
                    .ok_or_else(|| {
                        Problem::new(ProblemKind::PolicyDenied)
                            .with_detail(format!("mcp grant {grant:?} is not declared on agent"))
                    })?;
                let mcp = g.mcp.as_ref().unwrap();
                if matches!(
                    mcp.auth,
                    Some(daimyo_types::crd::GrantAuth::TaskToken { .. })
                ) {
                    return Err(Problem::new(ProblemKind::InvalidInput).with_detail(
                        "taskToken grants are not yet supported for unattended MCP reads",
                    ));
                }
                daimyo_workflow::call::check_mcp_unattended_read(mcp, tool, grant)
                    .map_err(|e| Problem::new(ProblemKind::PolicyDenied).with_detail(e))?;
                used_grants.push(serde_json::to_value(g).unwrap_or(Value::Null));
            }
            ObservedReader::Http { grant, .. } => {
                let g = grants
                    .iter()
                    .find(|g| g.name == *grant && g.http.is_some())
                    .ok_or_else(|| {
                        Problem::new(ProblemKind::PolicyDenied)
                            .with_detail(format!("http grant {grant:?} is not declared on agent"))
                    })?;
                if matches!(
                    g.http.as_ref().and_then(|h| h.auth.as_ref()),
                    Some(daimyo_types::crd::GrantAuth::TaskToken { .. })
                ) {
                    return Err(Problem::new(ProblemKind::InvalidInput).with_detail(
                        "taskToken grants are not yet supported for unattended HTTP reads",
                    ));
                }
                used_grants.push(serde_json::to_value(g).unwrap_or(Value::Null));
            }
        }
    }
    let digest = canonical_json_digest(&Value::Array(used_grants));
    Ok((Some(agent.name), Some(digest)))
}
