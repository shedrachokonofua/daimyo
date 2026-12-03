//! The sidecar's tool-approval routes (§9.4).
//!
//! A tool permission policy's `ask` decision parks the call on an approval
//! the sidecar creates here, polls until it resolves, and every rule decision
//! — `allow`, `deny` or the `ask` itself — is audited. A task workload uses
//! `/v1/tasks/{id}/…`; a session pod uses `/v1/sessions/{id}/…`. Both accept
//! only the workload's own token: the sidecar is the only caller, and it
//! presents the token the broker minted for it, so a workload can never park,
//! poll or audit another workload's calls.
//!
//! The workflow resolves a session's park/audit to its running turn and binds
//! polling to the approval's original turn in that session.
//!
//! Resolution itself is not here: it goes through the shared approval routes
//! (`POST /v1/approvals/{id}:resolve`), `daimyoctl approvals resolve` and the
//! MCP `approval_resolve` tool, so the phone resolves a tool approval exactly
//! as it resolves a workflow one (§11.4).

use std::sync::Arc;

use axum::extract::State;
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use daimyo_types::ids::{SessionId, TaskId};
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::tool_policy::ToolDecision;
use daimyo_types::workload::Workload;
use serde::Serialize;
use serde_json::Value;

use crate::extract::{Json, Path};
use crate::state::ApiState;

/// The task a tool-approval route acts on.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct TaskPath {
    /// The one-shot task id.
    #[param(value_type = String)]
    pub id: TaskId,
}

/// The session a tool-approval route acts on.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct SessionPath {
    /// The session pod's session id.
    #[param(value_type = String)]
    pub id: SessionId,
}

/// The approval a task poll addresses.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct ToolApprovalPath {
    /// The task workload the approval belongs to.
    #[param(value_type = String)]
    pub id: TaskId,
    /// The approval the sidecar polls.
    pub approval: String,
}

/// The approval a session poll addresses.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct SessionToolApprovalPath {
    /// The session workload the approval belongs to.
    #[param(value_type = String)]
    pub id: SessionId,
    /// The approval the sidecar polls.
    pub approval: String,
}

/// The body of `POST /v1/tasks/{id}/tool-approvals` or
/// `POST /v1/sessions/{id}/tool-approvals`: the call an `ask` decision
/// stopped (§9.4).
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ParkToolCallRequest {
    /// The mcp grant whose server serves the tool; absent for a harness
    /// built-in.
    #[serde(default)]
    pub server: Option<String>,
    /// The tool name.
    pub tool: String,
    /// The call's arguments; secrets are redacted before they are stored.
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub args: Option<Value>,
    /// The policy entry that decided the call, recorded on the audit row.
    #[serde(default)]
    pub policy: String,
    /// Seconds the approval stays open before it denies: the server's
    /// `[toolPolicies] approvalTimeoutSecs`, which the broker wrote into the
    /// workload's grants file (§9.4). Clamped to the task's deadline.
    #[serde(default)]
    pub timeout_secs: Option<u32>,
    /// The background job that made this call. `id` is the native child id,
    /// not the Daimyo job id. Absent for a foreground call. The server
    /// resolves the origin task from the registered live job; a supplied
    /// origin task is not accepted.
    #[serde(default)]
    pub background_job: Option<BackgroundJobRef>,
}

/// The native identity of one background job (§11a.9).
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundJobRef {
    /// Native child id (`session_jobs.native_id`).
    pub id: String,
    /// Runtime generation that owns the child.
    pub generation: String,
}

/// What parking a tool call produced (§9.4).
#[derive(Clone, Debug, PartialEq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ParkToolCallDoc {
    /// The call may proceed without waiting: a prior `allow_session`
    /// resolution of the same tool covers it.
    pub allowed: bool,
    /// The approval the call is parked on, when it is parked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<String>,
    /// When the approval denies itself.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub expires_at: Option<DateTime<Utc>>,
}

/// One parked approval as the sidecar polls it (§9.4).
#[derive(Clone, Debug, PartialEq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ToolApprovalDoc {
    /// Approval id.
    pub id: String,
    /// Current state (`open`, `resolved`, `expired`, `canceled`).
    pub state: String,
    /// The decision, once resolved (`allow_once`, `allow_session`, `deny`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision: Option<String>,
    /// The note a `deny` carries, returned to the agent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// When the approval denies itself.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub expires_at: Option<DateTime<Utc>>,
}

/// The body of `POST /v1/tasks/{id}/tool-calls` or
/// `POST /v1/sessions/{id}/tool-calls`: one rule decision the sidecar made
/// (§9.4).
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuditToolCallRequest {
    /// The mcp grant whose server serves the tool; absent for a harness
    /// built-in.
    #[serde(default)]
    pub server: Option<String>,
    /// The tool name.
    pub tool: String,
    /// The policy entry that decided the call.
    #[serde(default)]
    pub policy: String,
    /// The decision: `allow` or `deny`. An `ask` is audited by the park
    /// itself, not reported here.
    pub decision: String,
    /// Registered native job identity for a call made between parent turns.
    #[serde(default)]
    pub background_job: Option<BackgroundJobRef>,
}

/// `POST /v1/tasks/{id}/tool-approvals`.
///
/// Parks the call on an approval, or answers `allowed` when a prior
/// `allow_session` resolution of the same tool already covers it (§9.4).
#[utoipa::path(
    post,
    path = "/v1/tasks/{id}/tool-approvals",
    tag = "tasks",
    params(TaskPath),
    request_body = ParkToolCallRequest,
    responses(
        (status = 200, description = "The parked approval, or an allowed call.", body = ParkToolCallDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "The token is not this task's.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such task.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The task has ended.", body = crate::dto::ProblemDoc),
        (status = 413, description = "The request, arguments included, is over the 2 MiB an approval may carry.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn park_tool_call(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<TaskPath>,
    Json(body): Json<ParkToolCallRequest>,
) -> Response {
    park(&state, &principal, Workload::Task(path.id), body).await
}

/// `POST /v1/sessions/{id}/tool-approvals`.
///
/// Parks the call on the session's running turn, or answers `allowed` when a
/// prior `allow_session` resolution of the same tool already covers it
/// (§9.4).
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}/tool-approvals",
    tag = "sessions",
    params(SessionPath),
    request_body = ParkToolCallRequest,
    responses(
        (status = 200, description = "The parked approval, or an allowed call.", body = ParkToolCallDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "The token is not this session's.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The session has no running turn.", body = crate::dto::ProblemDoc),
        (status = 413, description = "The request, arguments included, is over the 2 MiB an approval may carry.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn park_session_tool_call(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SessionPath>,
    Json(body): Json<ParkToolCallRequest>,
) -> Response {
    park(&state, &principal, Workload::Session(path.id), body).await
}

async fn park(
    state: &ApiState,
    principal: &daimyo_types::principal::Principal,
    workload: Workload,
    body: ParkToolCallRequest,
) -> Response {
    let job = body.background_job.clone();
    let call = daimyo_workflow::ToolCall {
        server: body.server,
        tool: body.tool,
        args: body.args.unwrap_or(Value::Null),
        policy: body.policy,
        background_native_id: job.as_ref().map(|job| job.id.clone()),
        background_generation: job.as_ref().map(|job| job.generation.clone()),
    };
    let timeout = body
        .timeout_secs
        .map(|secs| std::time::Duration::from_secs(u64::from(secs)));
    let parked = match job.as_ref() {
        Some(job) => {
            state
                .approvals
                .park_tool_call_for_job(
                    principal,
                    &workload,
                    call,
                    timeout,
                    &job.generation,
                    &job.id,
                )
                .await
        }
        None => {
            state
                .approvals
                .park_tool_call(principal, &workload, call, timeout)
                .await
        }
    };
    match parked {
        Ok(daimyo_workflow::ToolCallOutcome::Allowed { approval }) => Json(ParkToolCallDoc {
            allowed: true,
            approval_id: approval,
            expires_at: None,
        })
        .into_response(),
        Ok(daimyo_workflow::ToolCallOutcome::Parked {
            approval,
            expires_at,
        }) => Json(ParkToolCallDoc {
            allowed: false,
            approval_id: Some(approval),
            expires_at: Some(expires_at),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/tasks/{id}/tool-approvals/{approval}`.
///
/// The sidecar's poll while a call waits. A poll past the approval's timeout
/// expires it, so the answer never claims `open` for an approval that already
/// denied itself (§9.4).
#[utoipa::path(
    get,
    path = "/v1/tasks/{id}/tool-approvals/{approval}",
    tag = "tasks",
    params(ToolApprovalPath),
    responses(
        (status = 200, description = "The approval's state.", body = ToolApprovalDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "The token is not this task's.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such approval of this task.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The task has ended.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn poll_tool_approval(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<ToolApprovalPath>,
) -> Response {
    poll(&state, &principal, Workload::Task(path.id), &path.approval).await
}

/// `GET /v1/sessions/{id}/tool-approvals/{approval}`.
///
/// The sidecar's poll while a session's call waits. A poll past the
/// approval's timeout expires it, so the answer never claims `open` for an
/// approval that already denied itself (§9.4). A foreground poll is bound to
/// the approval's original turn: once that turn stops running, it is a
/// conflict. An approval linked to a live background job stays readable
/// after that turn ends.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/tool-approvals/{approval}",
    tag = "sessions",
    params(SessionToolApprovalPath),
    responses(
        (status = 200, description = "The approval's state.", body = ToolApprovalDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "The token is not this session's.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such approval of this session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "A foreground approval's original turn is no longer running.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn poll_session_tool_approval(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SessionToolApprovalPath>,
) -> Response {
    poll(
        &state,
        &principal,
        Workload::Session(path.id),
        &path.approval,
    )
    .await
}

async fn poll(
    state: &ApiState,
    principal: &daimyo_types::principal::Principal,
    workload: Workload,
    approval: &str,
) -> Response {
    match state
        .approvals
        .tool_approval(principal, &workload, approval)
        .await
    {
        Ok(view) => Json(ToolApprovalDoc {
            id: view.id,
            state: view.state,
            decision: view.decision,
            note: view.note,
            expires_at: view.expires_at,
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/tasks/{id}/tool-calls`.
///
/// Records one rule decision the sidecar made (§9.4): every `allow` and
/// `deny` a policy produced is an audit row naming the policy. The sidecar
/// refuses an `allow` whose record did not land, so no decision escapes the
/// audit.
#[utoipa::path(
    post,
    path = "/v1/tasks/{id}/tool-calls",
    tag = "tasks",
    params(TaskPath),
    request_body = AuditToolCallRequest,
    responses(
        (status = 204, description = "The decision was recorded."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "The token is not this task's.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such task.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The decision is neither allow nor deny.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn audit_tool_call(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<TaskPath>,
    Json(body): Json<AuditToolCallRequest>,
) -> Response {
    audit(&state, &principal, Workload::Task(path.id), body).await
}

/// `POST /v1/sessions/{id}/tool-calls`.
///
/// Records one rule decision the sidecar made for the session's running turn
/// (§9.4), exactly as the task route does.
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}/tool-calls",
    tag = "sessions",
    params(SessionPath),
    request_body = AuditToolCallRequest,
    responses(
        (status = 204, description = "The decision was recorded."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "The token is not this session's.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The session has no running turn.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The decision is neither allow nor deny.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn audit_session_tool_call(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SessionPath>,
    Json(body): Json<AuditToolCallRequest>,
) -> Response {
    audit(&state, &principal, Workload::Session(path.id), body).await
}

async fn audit(
    state: &ApiState,
    principal: &daimyo_types::principal::Principal,
    workload: Workload,
    body: AuditToolCallRequest,
) -> Response {
    let decision = match body.decision.as_str() {
        "allow" => ToolDecision::Allow,
        "deny" => ToolDecision::Deny,
        other => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("decision {other:?} is not allow or deny")),
            );
        }
    };
    let call = daimyo_workflow::ToolCall {
        server: body.server,
        tool: body.tool,
        args: Value::Null,
        policy: body.policy,
        background_native_id: body.background_job.as_ref().map(|job| job.id.clone()),
        background_generation: body
            .background_job
            .as_ref()
            .map(|job| job.generation.clone()),
    };
    match state
        .approvals
        .report_tool_call(principal, &workload, call, decision)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

use axum::http::StatusCode;
