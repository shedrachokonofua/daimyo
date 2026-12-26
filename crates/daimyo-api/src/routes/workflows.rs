//! Workflow run routes: start, read, stream and cancel (§14.1).

use std::sync::Arc;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use futures::StreamExt;
use serde_json::json;

use crate::dto::{
    ListWorkflowRunsQuery, Page, StartWorkflowRunRequest, StepOutputDoc, StepOutputQuery,
    StepTaskDoc, WorkflowRunDoc,
};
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

/// `GET /v1/workflow-runs`.
#[utoipa::path(
    get,
    path = "/v1/workflow-runs",
    tag = "workflows",
    params(ListWorkflowRunsQuery),
    responses(
        (status = 200, description = "A page of workflow runs, newest first.", body = Page<WorkflowRunDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid query parameter.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_workflow_runs(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Query(query): Query<ListWorkflowRunsQuery>,
) -> Response {
    let run_state = match query.state.as_deref() {
        Some(raw) => match raw.parse::<daimyo_store::workflow_runs::WorkflowRunState>() {
            Ok(parsed) => Some(parsed),
            Err(err) => {
                return crate::problem_response(
                    Problem::new(ProblemKind::InvalidInput).with_detail(err),
                );
            }
        },
        None => None,
    };
    let cursor = match crate::dto::decode_cursor(query.cursor) {
        Ok(cursor) => cursor,
        Err(problem) => return crate::problem_response(problem),
    };
    let request = daimyo_workflow::WorkflowRunQuery {
        org: query.org,
        project: query.project,
        workflow: query.workflow,
        state: run_state,
        limit: query.limit.unwrap_or(50),
        cursor,
    };
    match state.workflows.list(&principal, request).await {
        Ok(page) => Json(Page {
            items: page.items.iter().map(workflow_doc).collect(),
            next_cursor: crate::dto::encode_cursor(page.next_cursor),
        })
        .into_response(),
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

/// `GET /v1/workflow-runs/{id}/steps/output`.
#[utoipa::path(
    get,
    path = "/v1/workflow-runs/{id}/steps/output",
    tag = "workflows",
    params(
        ("id" = String, Path, description = "Workflow run id"),
        StepOutputQuery,
    ),
    responses(
        (status = 200, description = "The stored output and error of the exact step attempt.", body = StepOutputDoc),
        (status = 400, description = "Missing or malformed query parameter.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such workflow run or step attempt.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_step_output(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Query(query): Query<StepOutputQuery>,
) -> Response {
    if query.step_path.trim().is_empty() {
        return bad_query_param("stepPath must not be empty");
    }
    match state
        .workflows
        .step_output(&principal, &id, &query.step_path, query.attempt)
        .await
    {
        Ok(view) => Json(StepOutputDoc {
            output: view.output,
            error: view.error,
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

fn bad_query_param(detail: &str) -> Response {
    let problem = Problem::new(ProblemKind::InvalidInput)
        .with_detail(detail)
        .with_extra("errors", json!([{ "in": "query", "message": detail }]));
    let mut body = problem.to_json();
    body["status"] = json!(axum::http::StatusCode::BAD_REQUEST.as_u16());
    (
        axum::http::StatusCode::BAD_REQUEST,
        [(axum::http::header::CONTENT_TYPE, "application/problem+json")],
        axum::Json(body),
    )
        .into_response()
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
    crate::sse_response(axum::body::Body::from_stream(frames))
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
        successor_run_id: view.successor_run_id.clone(),
        open_handles: view.open_handles.clone(),
        continuation_history: view.continuation_history.clone(),
        signals: view.signals.clone(),
        steps: view.steps.clone(),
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
    crate::sse_cloud_event(sequence, event)
}

use crate::sse_comment;

/// A durable workflow signal.
#[derive(serde::Deserialize, utoipa::ToSchema)]
pub struct SignalBody {
    /// Signal name.
    name: String,
    /// Payload validated against the pinned definition.
    input: serde_json::Value,
    /// Workflow for keyed routing.
    workflow: Option<String>,
    /// Stable trigger key.
    key: Option<String>,
}
fn signal_response(result: Result<serde_json::Value, Problem>) -> Response {
    match result {
        Ok(receipt) => Json(receipt).into_response(),
        Err(problem) if problem.kind == ProblemKind::InvalidInput => {
            let mut response = crate::problem_response(problem);
            *response.status_mut() = axum::http::StatusCode::BAD_REQUEST;
            response
        }
        Err(problem) => crate::problem_response(problem),
    }
}
/// Append to a specific run inbox.
#[utoipa::path(post,path="/v1/workflow-runs/{id}/signals",tag="workflows",params(("id"=String,Path)),request_body=SignalBody,responses((status=200,description="Signal receipt"),
 (status=400,description="Invalid signal",body=crate::dto::ProblemDoc),
 (status=401,description="No valid bearer token",body=crate::dto::ProblemDoc),
 (status=403,description="Policy denied",body=crate::dto::ProblemDoc),
 (status=404,description="Unknown run",body=crate::dto::ProblemDoc),
 (status=409,description="Terminal run, full inbox or conflicting receipt",body=crate::dto::ProblemDoc)),security(("bearer"=[])))]
pub async fn signal_run(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<SignalBody>,
) -> Response {
    signal_response(
        state
            .workflows
            .signal(
                &principal,
                &id,
                &body.name,
                &body.input,
                idempotency_key(&headers).as_deref(),
            )
            .await,
    )
}
/// Explains whether an event or signal would wake a run's waits, and why not.
///
/// A dry run: nothing is delivered, consumed or advanced. The body is one of
/// `{"kind":"event","subject":...,"event":{...CloudEvent}}`,
/// `{"kind":"signal","name":...,"input":...}` (a signal not yet sent) or
/// `{"kind":"signalId","id":...}` (a signal already in the inbox).
#[utoipa::path(post,path="/v1/workflow-runs/{id}/explain",tag="workflows",params(("id"=String,Path)),
 request_body(content=Object,description="The probe: an event, a hypothetical signal or a signal id."),
 responses((status=200,description="Per-waiter checks and verdicts, with what the run is blocked on.",body=Object),
 (status=401,description="No valid bearer token",body=crate::dto::ProblemDoc),
 (status=403,description="Policy denied",body=crate::dto::ProblemDoc),
 (status=404,description="Unknown run or signal",body=crate::dto::ProblemDoc),
 (status=422,description="Malformed probe",body=crate::dto::ProblemDoc)),security(("bearer"=[])))]
pub async fn explain_run(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(probe): Json<daimyo_workflow::ExplainProbe>,
) -> Response {
    match state.workflows.explain(&principal, &id, probe).await {
        Ok(report) => Json(report).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}
/// Route by workflow and trigger key.
#[utoipa::path(post,path="/v1/workflow-runs/signals",tag="workflows",request_body=SignalBody,responses((status=200,description="Signal receipt"),
 (status=400,description="Invalid signal",body=crate::dto::ProblemDoc),
 (status=401,description="No valid bearer token",body=crate::dto::ProblemDoc),
 (status=403,description="Policy denied",body=crate::dto::ProblemDoc),
 (status=404,description="Unknown run",body=crate::dto::ProblemDoc),
 (status=409,description="Terminal run, full inbox or conflicting receipt",body=crate::dto::ProblemDoc)),security(("bearer"=[])))]
pub async fn signal_key(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    headers: HeaderMap,
    Json(body): Json<SignalBody>,
) -> Response {
    signal_response(
        state
            .workflows
            .signal_key(
                &principal,
                body.workflow.as_deref().unwrap_or_default(),
                body.key.as_deref().unwrap_or_default(),
                &body.name,
                &body.input,
                idempotency_key(&headers).as_deref(),
            )
            .await,
    )
}
