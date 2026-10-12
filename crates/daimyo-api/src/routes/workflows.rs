//! Workflow run routes: start, read, stream and cancel (§14.1).

use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, header};
use axum::response::{IntoResponse, Response};
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use futures::StreamExt;
use serde_json::json;

use crate::dto::{StartWorkflowRunRequest, StepTaskDoc, WorkflowRunDoc};
use crate::extract::{Json, Path, Query};
use crate::routes::tasks::AfterQuery;
use crate::state::{ApiState, not_found};

/// Path parameters of the workflow-run creation route.
#[derive(serde::Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowRunPath {
    /// Owning organization.
    #[param(value_type = String)]
    pub org: OrgName,
    /// Project the workflow belongs to.
    #[param(value_type = String)]
    pub project: ProjectName,
    /// Workflow to start.
    pub workflow: String,
}

/// `POST /v1/orgs/{org}/projects/{project}/workflows/{workflow}/runs`.
///
/// A repeated `Idempotency-Key` header returns the workflow run the first call created.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/workflows/{workflow}/runs",
    tag = "workflows",
    params(WorkflowRunPath),
    request_body = StartWorkflowRunRequest,
    responses(
        (status = 200, description = "The workflow run, new or already created.", body = WorkflowRunDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such workflow.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn start_workflow_run(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<WorkflowRunPath>,
    headers: HeaderMap,
    Json(body): Json<StartWorkflowRunRequest>,
) -> Response {
    let request = daimyo_workflow::StartWorkflow {
        org: path.org,
        project: path.project,
        workflow: path.workflow,
        input: body.input,
        idempotency_key: idempotency_key(&headers),
        trigger: TriggerInfo::new(TriggerKind::Api, principal.sub()),
    };
    match state.workflows.start(&principal, request).await {
        Ok(view) => Json(workflow_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/workflow-runs/{id}`.
#[utoipa::path(
    get,
    path = "/v1/workflow-runs/{id}",
    tag = "workflows",
    params(("id" = String, Path, description = "Workflow run id")),
    responses(
        (status = 200, description = "The workflow run.", body = WorkflowRunDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such workflow run.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_workflow_run(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
) -> Response {
    match state.workflows.get(&principal, &id).await {
        Ok(view) => Json(workflow_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/workflow-runs/{id}:cancel`.
///
/// The `:cancel` suffix is part of the `{id}` path segment, so it is stripped
/// here before the workflow run is resolved.
#[utoipa::path(
    post,
    path = "/v1/workflow-runs/{id}:cancel",
    tag = "workflows",
    params(("id" = String, Path, description = "Workflow run id")),
    responses(
        (status = 200, description = "The workflow run after the cancel was recorded.", body = WorkflowRunDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such workflow run.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The workflow run is already terminal.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn cancel_workflow_run(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
) -> Response {
    let Some(id) = cancel_target(&id) else {
        return crate::problem_response(not_found("workflow run", id));
    };
    match state.workflows.cancel(&principal, &id).await {
        Ok(view) => Json(workflow_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/workflow-runs/{id}/events` — the workflow run's CloudEvents as SSE (§12.5).
///
/// `Last-Event-ID` (or the `after` query parameter) resumes after that JetStream
/// stream sequence; the SSE `id` is the stream sequence. The stream ends after
/// the terminal `daimyo.workflow.run.v1` event, or at once when the run has
/// ended and nothing is left after the resume point.
#[utoipa::path(
    get,
    path = "/v1/workflow-runs/{id}/events",
    tag = "workflows",
    params(("id" = String, Path, description = "Workflow run id"), AfterQuery),
    responses(
        (status = 200, description = "The workflow run's events as server-sent events.", body = String, content_type = "text/event-stream"),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such workflow run.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn workflow_run_events(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<AfterQuery>,
) -> Response {
    // Reads are authorized through the workflow admission, which checks the
    // workflow run's own org.
    let view = match state.workflows.get(&principal, &id).await {
        Ok(view) => view,
        Err(problem) => return crate::problem_response(problem),
    };
    let after = query
        .after
        .and_then(|value| u64::try_from(value).ok())
        .or_else(|| last_event_id(&headers));
    let stream = daimyo_events::workflow_event_stream(
        state.nats.clone(),
        view.org.clone(),
        view.project.clone(),
        view.workflow.clone(),
        id,
        after,
        daimyo_events::workflow_state_is_terminal(&view.state),
    );
    let frames = stream.map(|item| {
        Ok::<_, std::convert::Infallible>(match item {
            Ok((sequence, event)) => sse_frame(sequence, &event),
            Err(err) => {
                tracing::warn!(error = %err, "workflow event stream failed");
                sse_comment("stream error")
            }
        })
    });
    let body = axum::body::Body::from_stream(frames);

    Response::builder()
        .status(axum::http::StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .header(header::CONNECTION, "keep-alive")
        .body(body)
        .expect("static response builds")
}

/// The workflow run a `:cancel` request addresses, or `None` when the segment
/// is not an id followed by `:cancel`.
fn cancel_target(segment: &str) -> Option<String> {
    segment
        .strip_suffix(":cancel")
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

/// The optional idempotency key, or `None` when the header is absent or empty.
pub(crate) fn idempotency_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

/// The `Last-Event-ID` header as a JetStream stream sequence.
fn last_event_id(headers: &HeaderMap) -> Option<u64> {
    headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse().ok())
}

/// The workflow engine's view, re-shaped as the API's document.
pub(crate) fn workflow_doc(view: &daimyo_workflow::WorkflowRunView) -> WorkflowRunDoc {
    WorkflowRunDoc {
        id: view.id.clone(),
        org: view.org.to_string(),
        project: view.project.to_string(),
        workflow: view.workflow.clone(),
        generation: view.generation,
        state: view.state.clone(),
        failure: view.failure.clone(),
        output: view.output.clone(),
        input: view.input.clone(),
        created_at: view.created_at,
        updated_at: view.updated_at,
        ended_at: view.ended_at,
        step_tasks: view
            .step_tasks
            .iter()
            .map(|task| StepTaskDoc {
                step_path: task.step_path.clone(),
                step_id: task.step_id.clone(),
                attempt: task.attempt,
                task_id: task.task_id.clone(),
                agent: task.agent.clone(),
                endpoint: task.endpoint.clone(),
                revision: task.revision.clone(),
                fingerprint: task.fingerprint.clone(),
            })
            .collect(),
    }
}

/// A 422 for an approvals `state` other than `open`.
pub fn state_not_open(state: &str) -> Problem {
    Problem::new(ProblemKind::InvalidInput)
        .with_detail(format!("only open approvals are listed, not {state:?}"))
        .with_extra(
            "errors",
            json!([{ "field": "state", "message": "must be open" }]),
        )
}

/// One SSE frame: `id` is the stream sequence, `event` the CloudEvent type.
pub fn sse_frame(sequence: u64, event: &daimyo_types::events::CloudEvent) -> String {
    let mut frame = format!("id: {sequence}\n");
    frame.push_str(&format!("event: {}\n", event.r#type));
    frame.push_str(&format!(
        "data: {}\n\n",
        serde_json::to_string(&event).unwrap_or_else(|_| "{}".to_owned())
    ));
    frame
}

/// An SSE comment, used as a keep-alive and for stream-level notices.
fn sse_comment(text: &str) -> String {
    format!(": {text}\n\n")
}
