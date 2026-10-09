//! Human task routes: list and resolve (§11.4, §14.1).

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::response::{IntoResponse, Response};

use crate::dto::{HumanTaskDoc, ListHumanTasksQuery, Page, ResolveTaskRequest};
use crate::state::ApiState;

/// `GET /v1/human-tasks?assignee=me&state=open`.
///
/// The org comes from the `org` query parameter (bearer auth needs it);
/// `assignee=me` (or absent) lists the caller's own tasks. Only `open` tasks
/// are listed.
#[utoipa::path(
    get,
    path = "/v1/human-tasks",
    tag = "human-tasks",
    params(ListHumanTasksQuery),
    responses(
        (status = 200, description = "A page of open human tasks.", body = Page<HumanTaskDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid state filter.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_human_tasks(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Query(query): Query<ListHumanTasksQuery>,
) -> Response {
    if let Some(state) = &query.state
        && state != "open"
    {
        return crate::problem_response(super::workflows::state_not_open(state));
    }
    // `limit` is validated by the service; an absent assignee lists the
    // caller's own tasks.
    let request = daimyo_workflow::HumanTaskQuery {
        org: query.org,
        assignee: query.assignee,
        limit: query.limit.unwrap_or(50),
        cursor: query.cursor,
    };
    match state.tasks.list(&principal, request).await {
        Ok(page) => Json(Page {
            items: page.items.iter().map(task_doc).collect(),
            next_cursor: page.next_cursor,
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/human-tasks/{id}:resolve`.
///
/// The `:resolve` suffix is part of the `{id}` path segment, so it is stripped
/// here before the task is resolved.
#[utoipa::path(
    post,
    path = "/v1/human-tasks/{id}:resolve",
    tag = "human-tasks",
    params(("id" = String, Path, description = "Human task id")),
    request_body = ResolveTaskRequest,
    responses(
        (status = 200, description = "The resolved human task.", body = HumanTaskDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such human task.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The task is no longer open.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid decision or values.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn resolve_human_task(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(body): Json<ResolveTaskRequest>,
) -> Response {
    let Some(id) = resolve_target(&id) else {
        return crate::problem_response(crate::state::not_found("human task", id));
    };
    let resolution = daimyo_workflow::Resolution {
        decision: body.decision,
        values: body.values,
    };
    match state.tasks.resolve(&principal, &id, resolution).await {
        Ok(view) => Json(task_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The human task a `:resolve` request addresses, or `None` when the segment
/// is not an id followed by `:resolve`.
fn resolve_target(segment: &str) -> Option<String> {
    segment
        .strip_suffix(":resolve")
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

/// A human task view, re-shaped as the API's document.
fn task_doc(view: &daimyo_workflow::HumanTaskView) -> HumanTaskDoc {
    HumanTaskDoc {
        id: view.id.clone(),
        org: view.org.to_string(),
        project: view.project.to_string(),
        workflow_run_id: view.workflow_run_id.clone(),
        step_path: view.step_path.clone(),
        title: view.title.clone(),
        description: view.description.clone(),
        assignees: view.assignees.clone(),
        decisions: view.decisions.clone(),
        state: view.state.clone(),
        decision: view.decision.clone(),
        values: view.values.clone(),
        resolved_by: view.resolved_by.clone(),
        expires_at: view.expires_at,
        created_at: view.created_at,
    }
}
