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

/// Maximum number of task ids accepted by `POST /v1/tasks:batchGet`.
pub const BATCH_GET_TASKS_MAX_IDS: usize = 200;
/// Maximum number of latest tool events returned per running task in
/// `POST /v1/tasks:batchGet`. Large enough to cover parallel tool calls and
/// their results.
const BATCH_GET_LATEST_TOOL_EVENTS_LIMIT: i64 = 16;

/// Request body of `POST /v1/tasks:batchGet`.
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BatchGetTasksRequest {
    /// Task ids to read (at most 200).
    #[serde(default)]
    pub ids: Vec<String>,
    /// When true, also returns up to 4 latest `tool_call`/`tool_result` events
    /// per authorized `running` task.
    #[serde(default)]
    pub include_latest_tool_events: bool,
}

/// Response body of `POST /v1/tasks:batchGet`.
#[derive(Clone, Debug, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BatchGetTasksDoc {
    /// Authorized tasks found, keyed by task id. Missing or unauthorized ids
    /// are omitted.
    pub tasks: std::collections::BTreeMap<String, TaskDoc>,
    /// Latest `tool_call`/`tool_result` events per authorized `running` task,
    /// in ascending sequence order (empty unless `includeLatestToolEvents` is
    /// true).
    #[schema(value_type = std::collections::BTreeMap<String, Vec<Object>>)]
    pub latest_tool_events:
        std::collections::BTreeMap<String, Vec<daimyo_types::events::CloudEvent>>,
}

/// `POST /v1/tasks:batchGet`.
#[utoipa::path(
    post,
    path = "/v1/tasks:batchGet",
    tag = "tasks",
    request_body = BatchGetTasksRequest,
    responses(
        (status = 200, description = "Authorized tasks found for the requested ids.", body = BatchGetTasksDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Too many ids requested.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn batch_get_tasks(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Json(body): Json<BatchGetTasksRequest>,
) -> Response {
    if body.ids.len() > BATCH_GET_TASKS_MAX_IDS {
        return crate::problem_response(Problem::new(ProblemKind::InvalidInput).with_detail(
            format!("at most {BATCH_GET_TASKS_MAX_IDS} task ids may be requested"),
        ));
    }
    let parsed: Vec<TaskId> = body
        .ids
        .iter()
        .filter_map(|raw| raw.parse::<TaskId>().ok())
        .collect();
    let limit = body
        .include_latest_tool_events
        .then_some(BATCH_GET_LATEST_TOOL_EVENTS_LIMIT);
    match state
        .admission()
        .batch_get(&principal, &parsed, limit)
        .await
    {
        Ok(res) => {
            let tasks = res
                .tasks
                .iter()
                .map(|view| (view.id.as_str().to_owned(), task_doc(view)))
                .collect();
            Json(BatchGetTasksDoc {
                tasks,
                latest_tool_events: res.latest_tool_events,
            })
            .into_response()
        }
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

/// Default event count for the finite recent-events routes.
pub const RECENT_EVENTS_DEFAULT_LIMIT: i64 = 50;
/// Maximum event count for the finite recent-events routes.
pub const RECENT_EVENTS_MAX_LIMIT: i64 = 500;
const RECENT_EVENTS_MAX_KINDS: usize = 16;

/// Validated query parameters of the finite recent-events routes.
pub(crate) struct ParsedRecentQuery {
    pub limit: i64,
    pub after: Option<i64>,
    pub kinds: Option<Vec<String>>,
}

/// Query parameters of `GET /v1/{sessions,tasks}/{id}/events/recent`.
#[derive(Clone, Debug, Default, serde::Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct RecentEventsQuery {
    /// Maximum matching events to return (1..=500, default 50).
    #[serde(default)]
    pub limit: Option<i64>,
    /// When set, return matching events strictly after this sequence (oldest
    /// first) instead of tailing the latest `limit` events.
    #[serde(default)]
    pub after: Option<i64>,
    /// Optional comma-separated list of `daimyo.task.event.v1` `data.type`
    /// kinds to include (e.g. `tool_call,tool_result`).
    #[serde(default)]
    pub kinds: Option<String>,
}

/// Finite JSON page of recent durable events for a session or task.
#[derive(Clone, Debug, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RecentEventsDoc {
    /// Highest durable sequence recorded in the log (`0` when empty).
    pub head_sequence: i64,
    /// Matching durable events in ascending sequence order (oldest first).
    #[schema(value_type = Vec<Object>)]
    pub events: Vec<daimyo_types::events::CloudEvent>,
    /// True when additional matching events exist beyond this page.
    pub has_more: bool,
}

/// Validates and normalizes [`RecentEventsQuery`].
pub(crate) fn parse_recent_query(query: &RecentEventsQuery) -> Result<ParsedRecentQuery, Problem> {
    let limit = query.limit.unwrap_or(RECENT_EVENTS_DEFAULT_LIMIT);
    if !(1..=RECENT_EVENTS_MAX_LIMIT).contains(&limit) {
        return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
            "limit must be between 1 and {RECENT_EVENTS_MAX_LIMIT}"
        )));
    }
    if let Some(after) = query.after
        && after < 0
    {
        return Err(
            Problem::new(ProblemKind::InvalidInput).with_detail("after must be non-negative")
        );
    }
    let kinds = match query.kinds.as_deref().map(str::trim) {
        None | Some("") => None,
        Some(raw) => {
            let mut out = Vec::new();
            for part in raw.split(',') {
                let kind = part.trim();
                if kind.is_empty()
                    || kind.len() > 64
                    || !kind
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
                {
                    return Err(Problem::new(ProblemKind::InvalidInput)
                        .with_detail(format!("invalid event kind: {kind:?}")));
                }
                if !out.iter().any(|existing| existing == kind) {
                    out.push(kind.to_owned());
                }
                if out.len() > RECENT_EVENTS_MAX_KINDS {
                    return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                        "at most {RECENT_EVENTS_MAX_KINDS} event kinds may be specified"
                    )));
                }
            }
            Some(out)
        }
    };
    Ok(ParsedRecentQuery {
        limit,
        after: query.after,
        kinds,
    })
}

/// `GET /v1/tasks/{id}/events/recent` — finite tail or incremental page of a
/// task's durable CloudEvents as JSON.
#[utoipa::path(
    get,
    path = "/v1/tasks/{id}/events/recent",
    tag = "tasks",
    params(("id" = String, Path, description = "Task id"), RecentEventsQuery),
    responses(
        (status = 200, description = "Recent durable events for the task.", body = RecentEventsDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such task.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid query parameter.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn task_recent_events(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(task): Path<TaskId>,
    Query(query): Query<RecentEventsQuery>,
) -> Response {
    let parsed = match parse_recent_query(&query) {
        Ok(parsed) => parsed,
        Err(problem) => return crate::problem_response(problem),
    };
    if let Err(problem) = state.admission().get(&principal, &task).await {
        return crate::problem_response(problem);
    }
    let mut tx = match state.store().engine_tx().await {
        Ok(tx) => tx,
        Err(error) => {
            tracing::warn!(%error, "task recent events read failed to open transaction");
            return crate::problem_response(Problem::new(ProblemKind::Unavailable));
        }
    };
    let head_sequence = match daimyo_store::task_events::head_sequence(&mut tx, &task).await {
        Ok(seq) => seq,
        Err(error) => {
            tracing::warn!(%error, "task recent events head_sequence read failed");
            return crate::problem_response(Problem::new(ProblemKind::Unavailable));
        }
    };
    let (rows, has_more) = match daimyo_store::task_events::list_recent(
        &mut tx,
        &task,
        parsed.after,
        parsed.kinds.as_deref(),
        parsed.limit,
    )
    .await
    {
        Ok(res) => res,
        Err(error) => {
            tracing::warn!(%error, "task recent events list_recent failed");
            return crate::problem_response(Problem::new(ProblemKind::Unavailable));
        }
    };
    drop(tx);
    let events = rows.into_iter().map(|row| row.event).collect();
    Json(RecentEventsDoc {
        head_sequence,
        events,
        has_more,
    })
    .into_response()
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
