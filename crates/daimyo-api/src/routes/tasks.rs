//! Task routes: create, list, read, stream and cancel (§14.1).

use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use daimyo_engine::{CreateTask, ListTasks, TaskView};
use daimyo_events::task_event_stream;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, TaskId};
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::TriggerKind;
use serde_json::json;

use crate::dto::{CreateTaskRequest, ListTasksQuery, Page, TaskView as TaskDoc};
use crate::extract::{Json, Path, Query};
use crate::state::{ApiState, not_found};

/// Path parameters of the task-creation route.
#[derive(serde::Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct TaskPath {
    /// Organization the task belongs to.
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

/// `POST /v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/tasks`.
///
/// Requires an `Idempotency-Key` header; a repeated key returns the task the
/// first call created (§8.2).
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/tasks",
    tag = "tasks",
    params(TaskPath),
    request_body = CreateTaskRequest,
    responses(
        (status = 200, description = "The task, new or already created.", body = TaskDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The revision is not ready.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_task(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<TaskPath>,
    headers: HeaderMap,
    Json(body): Json<CreateTaskRequest>,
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

    let outcome =
        match crate::outcome::resolve_for(&state, &path.org, &path.project, body.outcome.as_ref())
            .await
        {
            Ok(outcome) => outcome,
            Err(problem) => return crate::problem_response(problem),
        };
    let request = CreateTask {
        memory: body.memory,
        org: path.org,
        project: path.project,
        agent: path.agent,
        operation: path.operation,
        input: body.input,
        endpoint: body.endpoint,
        idempotency_key: key,
        trigger: daimyo_types::task::TriggerInfo::new(TriggerKind::Api, principal.sub()),
        deadline,
        request_id: Some(crate::request_id(&headers)),
        files: body.files,
        outcome,
        background: body.background.unwrap_or(false),
        parent_tool_call_id: body.parent_tool_call_id,
    };
    match state.admission().create_task(&principal, &request).await {
        Ok(task) => (StatusCode::OK, Json(task_doc(&task))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The authenticated workload's active parent turn and persisted child-call counts.
#[utoipa::path(
    get,
    path = "/v1/workload/parent",
    tag = "tasks",
    responses(
        (status = 200, description = "Authenticated active task and childCalls counts.", body = serde_json::Value),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not an active workload.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn workload_parent(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
) -> Response {
    match state.admission().active_parent(&principal).await {
        Ok(parent) => Json(parent).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/tasks`.
#[utoipa::path(
    get,
    path = "/v1/tasks",
    tag = "tasks",
    params(ListTasksQuery),
    responses(
        (status = 200, description = "A page of tasks.", body = Page<TaskDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_tasks(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Query(query): Query<ListTasksQuery>,
) -> Response {
    let request = ListTasks {
        org: query.org,
        parent: query.parent,
        project: query.project,
        agent: query.agent,
        state: query.state,
        limit: query.limit.unwrap_or(50).clamp(1, 200),
        cursor: match crate::dto::decode_cursor(query.cursor) {
            Ok(cursor) => cursor,
            Err(problem) => return crate::problem_response(problem),
        },
    };
    match state.admission().list(&principal, &request).await {
        Ok(page) => Json(Page {
            items: page.items.iter().map(task_doc).collect(),
            next_cursor: crate::dto::encode_cursor(page.next_cursor),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/tasks/{id}`.
#[utoipa::path(
    get,
    path = "/v1/tasks/{id}",
    tag = "tasks",
    params(("id" = String, Path, description = "Task id")),
    responses(
        (status = 200, description = "The task.", body = TaskDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such task.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_task(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(task): Path<TaskId>,
) -> Response {
    match state.admission().get(&principal, &task).await {
        Ok(view) => Json(task_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/tasks/{id}:cancel`.
///
/// The `:cancel` suffix is part of the `{id}` path segment, so it is stripped
/// here before the task is resolved.
#[utoipa::path(
    post,
    path = "/v1/tasks/{id}:cancel",
    tag = "tasks",
    params(("id" = String, Path, description = "Task id")),
    responses(
        (status = 200, description = "The task after the cancel was recorded.", body = TaskDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such task.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The task is already terminal.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn cancel_task(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(task): Path<String>,
    headers: HeaderMap,
) -> Response {
    let Some(task) = cancel_target(&task) else {
        return crate::problem_response(not_found("task", task));
    };
    let request_id = crate::request_id(&headers);
    match state
        .admission()
        .cancel(&principal, &task, Some(request_id.as_str()))
        .await
    {
        Ok(view) => Json(task_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/tasks/{id}/events` — the task's CloudEvents as SSE (§12.5).
///
/// `Last-Event-ID` (or the `after` query parameter) resumes the replay; the
/// SSE `id` is the per-task sequence and `event` the CloudEvent type. The
/// stream ends after the terminal state event, or at once when the task has
/// ended and nothing is left after the resume point.
#[utoipa::path(
    get,
    path = "/v1/tasks/{id}/events",
    tag = "tasks",
    params(("id" = String, Path, description = "Task id"), AfterQuery),
    responses(
        (status = 200, description = "The task's events as server-sent events.", body = String, content_type = "text/event-stream"),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such task.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn task_events(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(task): Path<TaskId>,
    headers: HeaderMap,
    Query(query): Query<AfterQuery>,
) -> Response {
    let after = query.after.or_else(|| last_event_id(&headers));

    // Reads are authorized through the engine, which checks the task's own org.
    if let Err(problem) = state.admission().get(&principal, &task).await {
        return crate::problem_response(problem);
    }
    let org = match state.task_org(task.as_str()).await {
        Ok(org) => org,
        Err(problem) => return crate::problem_response(problem),
    };

    let stream = task_event_stream(
        state.store().share(),
        state.nats.clone(),
        org,
        task,
        after.filter(|value| *value > 0),
    );
    use futures::StreamExt;
    let frames = stream.map(|item| {
        Ok::<_, std::convert::Infallible>(match item {
            Ok(event) => sse_frame(&event),
            Err(err) => {
                tracing::warn!(error = %err, "task event stream failed");
                sse_comment("stream error")
            }
        })
    });
    crate::sse_response(axum::body::Body::from_stream(frames))
}

/// Query parameters of the events route.
#[derive(serde::Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct AfterQuery {
    /// Resume after this sequence; `Last-Event-ID` takes precedence.
    #[serde(default)]
    #[param(value_type = Option<i64>)]
    pub after: Option<i64>,
}

/// The task a `:cancel` request addresses, or `None` when the segment is not a
/// task id followed by `:cancel`.
fn cancel_target(segment: &str) -> Option<TaskId> {
    let id = segment.strip_suffix(":cancel")?;
    TaskId::new(id).ok()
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
fn task_doc(view: &TaskView) -> TaskDoc {
    TaskDoc {
        id: view.id.clone(),
        org: view.org.clone(),
        project: view.project.clone(),
        agent: view.agent.clone(),
        operation: view.operation.clone(),
        revision: view.revision.clone(),
        trigger: view.trigger.clone(),
        state: view.state,
        failure_reason: view.failure_reason,
        failure_message: view.failure_message.clone(),
        result: view.result.clone(),
        blocked: view.blocked.clone(),
        created_at: view.created_at,
        updated_at: view.updated_at,
        ended_at: view.ended_at,
        deadline: view.deadline,
        grades: view.grades.clone(),
        endpoint: view.endpoint.clone(),
        config_version: view.config_version,
        fingerprint: view.fingerprint.clone(),
        turn: view.turn,
        parent_turn: view.parent_turn,
        parent_task_id: view.parent_task_id.clone(),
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
