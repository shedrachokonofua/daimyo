//! Run routes: create, list, read, stream and cancel (§14.1).

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use daimyo_engine::{CreateRun, ListRuns, RunView};
use daimyo_events::run_event_stream;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RunId};
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::run::TriggerKind;
use serde_json::json;

use crate::dto::{CreateRunRequest, ListRunsQuery, Page, RunView as RunDoc};
use crate::state::{ApiState, not_found};

/// Path parameters of the run-creation route.
#[derive(serde::Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct RunPath {
    /// Organization the run belongs to.
    #[param(value_type = String)]
    pub org: OrgName,
    /// Project the agent belongs to.
    #[param(value_type = String)]
    pub project: ProjectName,
    /// Agent to run.
    #[param(value_type = String)]
    pub agent: AgentName,
    /// Operation to execute.
    #[param(value_type = String)]
    #[serde(rename = "op")]
    pub operation: OperationName,
}

/// `POST /v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/runs`.
///
/// Requires an `Idempotency-Key` header; a repeated key returns the run the
/// first call created (§8.2).
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/runs",
    tag = "runs",
    params(RunPath),
    request_body = CreateRunRequest,
    responses(
        (status = 200, description = "The run, new or already created.", body = RunDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The revision is not ready.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_run(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<RunPath>,
    headers: HeaderMap,
    Json(body): Json<CreateRunRequest>,
) -> Response {
    let Some(key) = idempotency_key(&headers) else {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput)
                .with_detail("the Idempotency-Key header is required")
                .with_extra(
                    "errors",
                    json!([{ "header": "Idempotency-Key", "message": "is required" }]),
                ),
        );
    };
    let Some(deadline) = parse_deadline(body.deadline.as_deref()) else {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput)
                .with_detail("deadline must be a duration such as 45m, 2h or 30s")
                .with_extra(
                    "errors",
                    json!([{ "field": "deadline", "message": "expected a duration such as 45m" }]),
                ),
        );
    };

    let request = CreateRun {
        org: path.org,
        project: path.project,
        agent: path.agent,
        operation: path.operation,
        input: body.input,
        endpoint: body.endpoint,
        idempotency_key: key,
        trigger: daimyo_types::run::TriggerInfo::new(TriggerKind::Api, principal.sub()),
        deadline,
        request_id: Some(crate::request_id(&headers)),
    };
    match state.admission().create_run(&principal, &request).await {
        Ok(run) => (StatusCode::OK, Json(run_doc(&run))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/runs`.
#[utoipa::path(
    get,
    path = "/v1/runs",
    tag = "runs",
    params(ListRunsQuery),
    responses(
        (status = 200, description = "A page of runs.", body = Page<RunDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_runs(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Query(query): Query<ListRunsQuery>,
) -> Response {
    let request = ListRuns {
        org: query.org,
        project: query.project,
        agent: query.agent,
        state: query.state,
        limit: query.limit.unwrap_or(50).clamp(1, 200),
        cursor: query.cursor,
    };
    match state.admission().list(&principal, &request).await {
        Ok(page) => Json(Page {
            items: page.items.iter().map(run_doc).collect(),
            next_cursor: page.next_cursor,
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/runs/{id}`.
#[utoipa::path(
    get,
    path = "/v1/runs/{id}",
    tag = "runs",
    params(("id" = String, Path, description = "Run id")),
    responses(
        (status = 200, description = "The run.", body = RunDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such run.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_run(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(run): Path<RunId>,
) -> Response {
    match state.admission().get(&principal, &run).await {
        Ok(view) => Json(run_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/runs/{id}:cancel`.
///
/// The `:cancel` suffix is part of the `{id}` path segment, so it is stripped
/// here before the run is resolved.
#[utoipa::path(
    post,
    path = "/v1/runs/{id}:cancel",
    tag = "runs",
    params(("id" = String, Path, description = "Run id")),
    responses(
        (status = 200, description = "The run after the cancel was recorded.", body = RunDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such run.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The run is already terminal.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn cancel_run(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(run): Path<String>,
    headers: HeaderMap,
) -> Response {
    let Some(run) = cancel_target(&run) else {
        return crate::problem_response(not_found("run", run));
    };
    let request_id = crate::request_id(&headers);
    match state
        .admission()
        .cancel(&principal, &run, Some(request_id.as_str()))
        .await
    {
        Ok(view) => Json(run_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/runs/{id}/events` — the run's CloudEvents as SSE (§12.5).
///
/// `Last-Event-ID` (or the `after` query parameter) resumes the replay; the
/// SSE `id` is the per-run sequence and `event` the CloudEvent type.
#[utoipa::path(
    get,
    path = "/v1/runs/{id}/events",
    tag = "runs",
    params(("id" = String, Path, description = "Run id"), AfterQuery),
    responses(
        (status = 200, description = "The run's events as server-sent events.", body = String, content_type = "text/event-stream"),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such run.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn run_events(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(run): Path<RunId>,
    headers: HeaderMap,
    Query(query): Query<AfterQuery>,
) -> Response {
    let after = query.after.or_else(|| last_event_id(&headers)).or(Some(0));
    let after = after.map(|value| value.saturating_sub(0));

    // Reads are authorized through the engine, which checks the run's own org.
    if let Err(problem) = state.admission().get(&principal, &run).await {
        return crate::problem_response(problem);
    }
    let org = match state.run_org(run.as_str()).await {
        Ok(org) => org,
        Err(problem) => return crate::problem_response(problem),
    };

    let stream = run_event_stream(
        state.store().share(),
        state.nats.clone(),
        org,
        run,
        after.filter(|value| *value > 0),
    );
    use futures::StreamExt;
    let frames = stream.map(|item| {
        Ok::<_, std::convert::Infallible>(match item {
            Ok(event) => sse_frame(&event),
            Err(err) => {
                tracing::warn!(error = %err, "run event stream failed");
                sse_comment("stream error")
            }
        })
    });
    let body = axum::body::Body::from_stream(frames);

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .header(header::CONNECTION, "keep-alive")
        .body(body)
        .expect("static response builds")
}

/// Query parameters of the events route.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct AfterQuery {
    /// Resume after this sequence; `Last-Event-ID` takes precedence.
    #[serde(default)]
    #[param(value_type = Option<i64>)]
    pub after: Option<i64>,
}

/// The run a `:cancel` request addresses, or `None` when the segment is not a
/// run id followed by `:cancel`.
fn cancel_target(segment: &str) -> Option<RunId> {
    let id = segment.strip_suffix(":cancel")?;
    RunId::new(id).ok()
}

/// The required idempotency key, or `None` when the header is absent or empty.
fn idempotency_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

/// The `Last-Event-ID` header as a sequence number.
fn last_event_id(headers: &HeaderMap) -> Option<i64> {
    headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse().ok())
}

/// Parses an optional Kubernetes-style duration.
fn parse_deadline(value: Option<&str>) -> Option<Option<Duration>> {
    match value {
        None => Some(None),
        Some(value) => daimyo_types::crd::Duration::parse(value)
            .ok()
            .map(|duration| Some(Duration::from_secs(duration.as_secs()))),
    }
}

/// The engine's view, re-shaped as the API's document.
fn run_doc(view: &RunView) -> RunDoc {
    RunDoc {
        id: view.id.clone(),
        org: view.org.clone(),
        project: view.project.clone(),
        agent: view.agent.clone(),
        operation: view.operation.clone(),
        revision: view.revision.clone(),
        state: view.state,
        failure_reason: view.failure_reason,
        result: view.result.clone(),
        blocked: view.blocked.clone(),
        created_at: view.created_at,
        updated_at: view.updated_at,
        ended_at: view.ended_at,
        deadline: view.deadline,
    }
}

/// One SSE frame: `id` is the sequence, `event` the CloudEvent type.
fn sse_frame(event: &daimyo_types::events::CloudEvent) -> String {
    let mut frame = format!("id: {}\n", event.sequence);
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
