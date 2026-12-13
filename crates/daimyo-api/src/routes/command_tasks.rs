//! Durable model-free command task route (`POST /v1/orgs/{org}/projects/{project}/command-tasks`, §8.6).

use std::sync::Arc;

use axum::Json as AxumJson;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use daimyo_engine::CreateCommandTask;
use daimyo_types::budget::AccountingBinding;
use daimyo_types::crd::GrantSpec;
use daimyo_types::files::FileInput;
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::problem::{Problem, ProblemKind};
use serde::Deserialize;
use serde_json::Value;

use crate::dto::TaskView as TaskDoc;
use crate::extract::Json;
use crate::state::ApiState;

/// Body of `POST /v1/orgs/{org}/projects/{project}/command-tasks` (§8.6).
///
/// Every field is required and unknown fields are rejected (`deny_unknown_fields`).
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateCommandTaskRequest {
    /// Ready `SandboxClass` name.
    pub class: String,
    /// Caller-resolved digest image (`repository@sha256:<64 hex>`).
    pub image: String,
    /// Non-empty argument vector executed once.
    pub command: Vec<String>,
    /// File inputs staged read-only into `/workspace/inputs` (explicit `[]` when empty).
    #[schema(value_type = Array<Object>)]
    pub files: Vec<FileInput>,
    /// Model-free grants validated against org policy (explicit `[]` when empty).
    #[schema(value_type = Array<Object>)]
    pub grants: Vec<GrantSpec>,
    /// Positive task duration string, e.g. `"30m"` (capped at `SandboxClass.maxTtl`).
    pub deadline: String,
    /// Caller dispatch assignment UUID.
    pub assignment: String,
    /// Accounting binding (zero-cost attribution).
    #[schema(value_type = Object)]
    pub accounting: AccountingBinding,
    /// Structured JSON input object passed to the command via `/workspace/input.json`.
    #[schema(value_type = Object)]
    pub input: Value,
    /// Relative path under the writable output directory to capture (<= 64 KiB).
    pub result_path: String,
}

/// `POST /v1/orgs/{org}/projects/{project}/command-tasks` — admits a durable
/// model-free command task (§8.6).
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/command-tasks",
    tag = "tasks",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("project" = String, Path, description = "Project name"),
    ),
    request_body = CreateCommandTaskRequest,
    responses(
        (status = 200, description = "Command task admitted (or replayed by Idempotency-Key).", body = TaskDoc),
        (status = 400, description = "Image not allowed by SandboxClass.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied or forbidden grant.", body = crate::dto::ProblemDoc),
        (status = 404, description = "SandboxClass or budget not found.", body = crate::dto::ProblemDoc),
        (status = 409, description = "SandboxClass not ready.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input or reused Idempotency-Key.", body = crate::dto::ProblemDoc),
        (status = 429, description = "Concurrent task quota exceeded.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_command_task(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((org, project)): Path<(OrgName, ProjectName)>,
    headers: HeaderMap,
    Json(body): Json<CreateCommandTaskRequest>,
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
    let deadline = match daimyo_types::crd::Duration::parse(&body.deadline) {
        Ok(d) => std::time::Duration::from_secs(d.as_secs()),
        Err(_) => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("invalid deadline duration {:?}", body.deadline)),
            );
        }
    };
    let request_id = crate::request_id(&headers);
    let req = CreateCommandTask {
        org,
        project,
        class: body.class,
        image: body.image,
        command: body.command,
        files: body.files,
        grants: body.grants,
        deadline,
        assignment: body.assignment,
        accounting: body.accounting,
        input: body.input,
        result_path: body.result_path,
        idempotency_key,
        request_id: Some(request_id),
    };
    match state
        .admission()
        .create_command_task(&principal, &req)
        .await
    {
        Ok(view) => (
            StatusCode::OK,
            AxumJson(crate::routes::tasks::task_doc(&view)),
        )
            .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}
