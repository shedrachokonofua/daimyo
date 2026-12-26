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
        model: body.model,
        reasoning_effort: body.reasoning_effort,
        expected_revision: body.expected_revision,
        grant_scope: body.grant_scope,
        accounting: body.accounting,
        assignment: body.assignment,
        ..Default::default()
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

/// Maximum number of comma-separated ids accepted by the `?id=` collection filter.
pub(crate) const LIST_ID_FILTER_MAX: usize = 200;

/// Parses a comma-separated `?id=` query filter into unique typed ids.
pub(crate) fn parse_id_filter<T>(raw: Option<&str>, kind: &str) -> Result<Option<Vec<T>>, Problem>
where
    T: std::str::FromStr + Eq + std::hash::Hash,
{
    let Some(raw) = raw.map(str::trim) else {
        return Ok(None);
    };
    if raw.is_empty() {
        return Ok(None);
    }
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for part in raw.split(',') {
        let token = part.trim();
        if token.is_empty() {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail(format!("empty {kind} id in `id` filter")));
        }
        let parsed: T = token.parse().map_err(|_| {
            Problem::new(ProblemKind::InvalidInput)
                .with_detail(format!("invalid {kind} id in `id` filter: {token:?}"))
        })?;
        if seen.insert(token.to_owned()) {
            out.push(parsed);
            if out.len() > LIST_ID_FILTER_MAX {
                return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                    "at most {LIST_ID_FILTER_MAX} {kind} ids may be requested in `id` filter"
                )));
            }
        }
    }
    Ok(Some(out))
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
        (status = 422, description = "Invalid query parameter.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_tasks(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Query(query): Query<ListTasksQuery>,
) -> Response {
    let ids = match parse_id_filter::<TaskId>(query.id.as_deref(), "task") {
        Ok(ids) => ids,
        Err(problem) => return crate::problem_response(problem),
    };
    let request = ListTasks {
        org: query.org,
        parent: query.parent,
        project: query.project,
        agent: query.agent,
        state: query.state,
        ids,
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

/// Dispatches `POST /v1/tasks/{id}:cancel` and `POST /v1/tasks/{id}:revoke-grants`.
pub async fn task_action(
    state: State<Arc<ApiState>>,
    principal: axum::Extension<daimyo_types::principal::Principal>,
    Path(task): Path<String>,
    headers: HeaderMap,
    body: crate::extract::Bytes,
) -> Response {
    if task.ends_with(":revoke-grants") {
        return revoke_task_grants(state, principal, Path(task), headers, body).await;
    }
    cancel_task(state, principal, Path(task), headers).await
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

/// `POST /v1/tasks/{id}:revoke-grants` — durably revokes grants and fences the
/// live sidecar (§8.6). Returns 200 when `drained`, 202 while `revoking`.
#[utoipa::path(
    post,
    path = "/v1/tasks/{id}:revoke-grants",
    tag = "tasks",
    params(("id" = String, Path, description = "Task id")),
    request_body = crate::dto::RevokeGrantsRequest,
    responses(
        (status = 200, description = "Grants revoked and drained.", body = crate::dto::GrantStateDoc),
        (status = 202, description = "Revocation persisted; drain still in progress.", body = crate::dto::GrantStateDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such task.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Epoch or digest mismatch.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn revoke_task_grants(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(task): Path<String>,
    headers: HeaderMap,
    body: crate::extract::Bytes,
) -> Response {
    let Some(task) = task
        .strip_suffix(":revoke-grants")
        .and_then(|raw| raw.parse::<TaskId>().ok())
    else {
        return crate::problem_response(not_found("task", task));
    };
    if body.0.is_empty() {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput)
                .with_detail("revoke-grants requires a JSON body with epoch and effectiveDigest"),
        );
    }
    let req: crate::dto::RevokeGrantsRequest = match serde_json::from_slice(&body.0) {
        Ok(req) => req,
        Err(error) => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("invalid revoke-grants request: {error}")),
            );
        }
    };
    let request_id = crate::request_id(&headers);
    match state
        .admission()
        .revoke_grants(
            &principal,
            &task,
            &daimyo_engine::RevokeGrants {
                epoch: Some(req.epoch),
                effective_digest: Some(req.effective_digest),
            },
            Some(request_id.as_str()),
        )
        .await
    {
        Ok(view) => {
            let status = if view.state == daimyo_store::grant_state::GrantDrainState::Drained {
                StatusCode::OK
            } else {
                StatusCode::ACCEPTED
            };
            (status, Json(crate::dto::GrantStateDoc::from(view))).into_response()
        }
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/tasks/{id}/grant-state` — reads durable grant revocation and drain state (§8.6).
#[utoipa::path(
    get,
    path = "/v1/tasks/{id}/grant-state",
    tag = "tasks",
    params(("id" = String, Path, description = "Task id")),
    responses(
        (status = 200, description = "Durable grant revocation and drain state.", body = crate::dto::GrantStateDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such task.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_task_grant_state(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(task): Path<TaskId>,
    headers: HeaderMap,
) -> Response {
    let request_id = crate::request_id(&headers);
    match state
        .admission()
        .grant_state(&principal, &task, Some(request_id.as_str()))
        .await
    {
        Ok(view) => Json(crate::dto::GrantStateDoc::from(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/admissions/{key_digest}` — read-only admission recovery lookup (§8.1, §8.3).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/admissions/{key_digest}",
    tag = "tasks",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("key_digest" = String, Path, description = "Lowercase 64-char hex SHA-256 digest of the Idempotency-Key"),
        crate::dto::AdmissionLookupQuery,
    ),
    responses(
        (status = 200, description = "Admitted resource metadata.", body = crate::dto::AdmissionLookupDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No admission found for this principal and digest.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid digest or scope.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn lookup_admission(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((org, key_digest)): Path<(OrgName, String)>,
    Query(query): Query<crate::dto::AdmissionLookupQuery>,
    headers: HeaderMap,
) -> Response {
    let request_id = crate::request_id(&headers);
    match state
        .admission()
        .lookup_admission(
            &principal,
            &org,
            &query.scope,
            &key_digest,
            Some(request_id.as_str()),
        )
        .await
    {
        Ok(view) => Json(crate::dto::AdmissionLookupDoc::from(view)).into_response(),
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
pub(super) fn task_doc(view: &TaskView) -> TaskDoc {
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
        model: view.model.clone(),
        reasoning_effort: view.reasoning_effort.clone(),
        cost_usd: view.cost_usd,
        effective_grant_digest: view.effective_grant_digest.clone(),
        grant_epoch: view.grant_epoch,
        accounting: view.accounting.clone(),
        assignment: view.assignment.clone(),
        mode: view.mode.clone(),
        command_class: view.command_class.clone(),
        command_image: view.command_image.clone(),
        assignment_digest: view.assignment_digest.clone(),
    }
}

/// One SSE frame: `id` is the sequence, `event` the CloudEvent type.
fn sse_frame(event: &daimyo_types::events::CloudEvent) -> String {
    crate::sse_cloud_event(event.sequence, event)
}

use crate::sse_comment;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_id_filter_dedups_and_validates() {
        let a = TaskId::generate();
        let b = TaskId::generate();
        assert_eq!(parse_id_filter::<TaskId>(None, "task").unwrap(), None);
        assert_eq!(parse_id_filter::<TaskId>(Some("  "), "task").unwrap(), None);
        let parsed = parse_id_filter::<TaskId>(Some(&format!("{a}, {b}, {a}")), "task")
            .unwrap()
            .unwrap();
        assert_eq!(parsed, vec![a.clone(), b]);

        assert!(parse_id_filter::<TaskId>(Some("not-a-ulid"), "task").is_err());
        assert!(parse_id_filter::<TaskId>(Some(&format!("{a},")), "task").is_err());

        let too_many = (0..=LIST_ID_FILTER_MAX)
            .map(|_| TaskId::generate().to_string())
            .collect::<Vec<_>>()
            .join(",");
        assert!(parse_id_filter::<TaskId>(Some(&too_many), "task").is_err());
    }

    #[test]
    fn task_view_serializes_cost_usd_only_when_present() {
        let now = chrono::Utc::now();
        let mut view = TaskView {
            id: TaskId::generate(),
            parent_task_id: None,
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            operation: OperationName::new("say").unwrap(),
            revision: daimyo_types::ids::RevisionId::new("r-1").unwrap(),
            trigger: daimyo_types::task::TriggerInfo::new(TriggerKind::Api, "user:alice"),
            state: daimyo_types::task::TaskState::Succeeded,
            failure_reason: None,
            failure_message: None,
            result: Some(json!({"ok": true})),
            blocked: None,
            created_at: now,
            updated_at: now,
            ended_at: Some(now),
            deadline: now,
            grades: Vec::new(),
            endpoint: Some("stable".to_owned()),
            config_version: 0,
            fingerprint: None,
            turn: None,
            parent_turn: None,
            model: None,
            reasoning_effort: None,
            cost_usd: None,
            effective_grant_digest: None,
            grant_epoch: None,
            accounting: None,
            assignment: None,
            mode: None,
            command_class: None,
            command_image: None,
            assignment_digest: None,
        };

        let without_cost = serde_json::to_value(task_doc(&view)).unwrap();
        assert!(
            without_cost.get("costUsd").is_none(),
            "costUsd must be omitted when None: {without_cost}"
        );
        let parsed_without: TaskDoc = serde_json::from_value(without_cost).unwrap();
        assert_eq!(parsed_without.cost_usd, None);

        view.cost_usd = Some(0.0425);
        let with_cost = serde_json::to_value(task_doc(&view)).unwrap();
        assert_eq!(with_cost["costUsd"], json!(0.0425));
        let parsed_with: TaskDoc = serde_json::from_value(with_cost).unwrap();
        assert_eq!(parsed_with.cost_usd, Some(0.0425));
    }
}
