//! Ad-hoc script workflow routes (§11.5).
//!
//! `:run` stores a script as a workflow and starts it. `:save` copies a run's
//! script onto a named workflow so it reruns with `workflows start`.

use std::sync::Arc;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use daimyo_types::crd::ScriptLanguage;
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::problem::Problem;
use daimyo_types::task::{TriggerInfo, TriggerKind};
use serde::Deserialize;
use serde_json::Value;

use crate::extract::{Json, Path};
use crate::routes::workflows::{idempotency_key, workflow_doc};
use crate::state::ApiState;

/// Path of the ad-hoc script routes.
#[derive(Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ScriptPath {
    /// Owning organization.
    #[param(value_type = String)]
    pub org: OrgName,
    /// Project the script belongs to.
    #[param(value_type = String)]
    pub project: ProjectName,
}

/// `POST /v1/orgs/{org}/projects/{project}/workflow-scripts:run` (§11.5).
#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RunScriptRequest {
    /// The script source.
    pub source: String,
    /// `typescript` (default) or `python`.
    #[serde(default)]
    pub language: Option<String>,
    /// Workflow name; a generated `script-<ulid>` when absent.
    #[serde(default)]
    pub name: Option<String>,
    /// The workflow input.
    #[serde(default = "empty_object")]
    #[schema(value_type = Object)]
    pub input: Value,
}

/// `POST /v1/orgs/{org}/projects/{project}/workflow-scripts:save` (§11.5).
#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SaveScriptRequest {
    /// The workflow run whose script is saved.
    pub workflow_run_id: String,
    /// The workflow name the script is stored as.
    pub name: String,
}

/// `POST …/workflow-scripts:run`: store the script and start it (§11.5).
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/workflow-scripts:run",
    tag = "workflows",
    params(ScriptPath),
    request_body = RunScriptRequest,
    responses(
        (status = 200, description = "The workflow run.", body = crate::dto::WorkflowRunDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The name already exists.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn run_script(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<ScriptPath>,
    headers: HeaderMap,
    Json(body): Json<RunScriptRequest>,
) -> Response {
    let language = match language(&body.language) {
        Ok(language) => language,
        Err(problem) => return crate::problem_response(problem),
    };
    match state
        .workflows
        .run_script(
            &principal,
            daimyo_workflow::RunScript {
                org: path.org,
                project: path.project,
                name: body.name,
                source: body.source,
                language,
                input: body.input,
                idempotency_key: idempotency_key(&headers),
                trigger: TriggerInfo::new(TriggerKind::Api, principal.sub()),
            },
        )
        .await
    {
        Ok(view) => Json(workflow_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST …/workflow-scripts:save`: keep a run's script as a named workflow (§11.5).
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/workflow-scripts:save",
    tag = "workflows",
    params(ScriptPath),
    request_body = SaveScriptRequest,
    responses(
        (status = 200, description = "The saved workflow, as the source run renamed.", body = crate::dto::WorkflowRunDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such workflow run.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The name is already a workflow.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The run is not a script, or the name is not a DNS label.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn save_script(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<ScriptPath>,
    Json(body): Json<SaveScriptRequest>,
) -> Response {
    match state
        .workflows
        .save_script(
            &principal,
            &path.org,
            &path.project,
            &body.workflow_run_id,
            &body.name,
        )
        .await
    {
        Ok(view) => Json(workflow_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The request's language, or `invalid-input` for anything else.
fn language(value: &Option<String>) -> Result<Option<ScriptLanguage>, Problem> {
    match value.as_deref() {
        None => Ok(None),
        Some("typescript") => Ok(Some(ScriptLanguage::Typescript)),
        Some("python") => Ok(Some(ScriptLanguage::Python)),
        Some(other) => Err(daimyo_types::problem::Problem::new(
            daimyo_types::problem::ProblemKind::InvalidInput,
        )
        .with_detail(format!("language {other:?} is not typescript or python"))),
    }
}

/// An empty object, the default script input (also the MCP default, §11.5).
pub(crate) fn empty_object() -> Value {
    Value::Object(Default::default())
}

/// `POST /v1/orgs/{org}/projects/{project}/workflow-runs/script-calls` (§11.5).
///
/// The runner reports one call. A repeated report of the same site returns the
/// stored outcome; a different call on the same key is `invalid-input`.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/workflow-runs/script-calls",
    tag = "workflows",
    params(ScriptPath),
    request_body = ScriptCallRequest,
    responses(
        (status = 200, description = "The call's outcome.", body = ScriptCallDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The key was reused by a different call.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn report_script_call(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(_path): Path<ScriptPath>,
    Json(body): Json<ScriptCallRequest>,
) -> Response {
    let call = match parse_call(&body.call) {
        Ok(call) => call,
        Err(problem) => return crate::problem_response(problem),
    };
    match daimyo_workflow::report_call(
        state.workflows.deps(),
        &principal,
        &body.workflow_run_id,
        &body.site,
        &call,
    )
    .await
    {
        Ok(outcome) => Json(outcome).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST …/workflow-runs/script-calls/{step_path}`: poll one pending call (§11.5).
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/workflow-runs/script-calls/{step_path}",
    tag = "workflows",
    params(ScriptPollPath),
    request_body = ScriptPollRequest,
    responses(
        (status = 200, description = "The call's outcome.", body = ScriptCallDoc),
        (status = 404, description = "No such call.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn poll_script_call(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<ScriptPollPath>,
    Json(body): Json<ScriptPollRequest>,
) -> Response {
    match daimyo_workflow::poll_call(
        state.workflows.deps(),
        &principal,
        &body.workflow_run_id,
        &path.step_path,
    )
    .await
    {
        Ok(outcome) => Json(outcome).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The body of a reported script call.
#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScriptCallRequest {
    /// The workflow run the runner belongs to.
    pub workflow_run_id: String,
    /// Where the call sits in the script: `{phase, index, key?}`.
    #[schema(value_type = Object)]
    pub site: daimyo_workflow::ScriptCallSite,
    /// The call itself.
    #[schema(value_type = Object)]
    pub call: Value,
}

/// The body of a call poll.
#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScriptPollRequest {
    /// The workflow run the runner belongs to.
    pub workflow_run_id: String,
}

/// Path of a call poll.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct ScriptPollPath {
    /// Owning organization.
    #[param(value_type = String)]
    pub org: OrgName,
    /// Project the script belongs to.
    #[param(value_type = String)]
    pub project: ProjectName,
    /// The call's step path.
    pub step_path: String,
}

/// A call outcome as the runner reads it.
#[derive(serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScriptCallDoc {
    /// The call's step path.
    pub step_path: String,
    /// Whether the call has finished.
    pub done: bool,
}

/// Parses the runner's call JSON into the engine's call.
fn parse_call(value: &Value) -> Result<daimyo_workflow::ScriptCall, Problem> {
    serde_json::from_value(value.clone()).map_err(|err| {
        Problem::new(daimyo_types::problem::ProblemKind::InvalidInput)
            .with_detail(format!("the call is not a script call: {err}"))
    })
}
