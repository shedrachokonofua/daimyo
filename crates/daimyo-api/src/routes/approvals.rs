//! Approval routes: list and resolve (§11.4, §14.1).

use std::sync::Arc;

use axum::extract::State;
use axum::response::{IntoResponse, Response};
use daimyo_types::problem::{Problem, ProblemKind};

use crate::dto::{ApprovalDoc, ListApprovalsQuery, MachineHostDoc, Page, ResolveApprovalRequest};
use crate::extract::{Json, Path, Query};
use crate::state::ApiState;

/// `GET /v1/approvals?assignee=me&state=open`.
///
/// Bearer authentication requires `org`. The default inbox includes assignments
/// and unassigned requests on readable swarms. Use `assignee=me` to see only
/// open user and group assignments.
#[utoipa::path(
    get,
    path = "/v1/approvals",
    tag = "approvals",
    params(ListApprovalsQuery),
    responses(
        (status = 200, description = "A page of open approvals.", body = Page<ApprovalDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid state filter.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_approvals(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Query(query): Query<ListApprovalsQuery>,
) -> Response {
    if let Some(state) = &query.state
        && state != "open"
    {
        return crate::problem_response(super::workflows::state_not_open(state));
    }
    if let Some(swarm_id) = &query.swarm {
        return match state.approvals.list_for_swarm(&principal, swarm_id).await {
            Ok(page) => Json(Page {
                items: page.items.iter().map(task_doc).collect(),
                next_cursor: crate::dto::encode_cursor(page.next_cursor),
            })
            .into_response(),
            Err(problem) => crate::problem_response(problem),
        };
    }
    let request = daimyo_workflow::ApprovalQuery {
        org: query.org,
        assignee: query.assignee,
        limit: query.limit.unwrap_or(50),
        cursor: match crate::dto::decode_cursor(query.cursor) {
            Ok(cursor) => cursor,
            Err(problem) => return crate::problem_response(problem),
        },
    };
    match state.approvals.list(&principal, request).await {
        Ok(page) => Json(Page {
            items: page.items.iter().map(task_doc).collect(),
            next_cursor: crate::dto::encode_cursor(page.next_cursor),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/approvals/{id}:resolve`.
///
/// The `:resolve` suffix is part of the `{id}` path segment, so it is stripped
/// here before the approval is resolved.
#[utoipa::path(
    post,
    path = "/v1/approvals/{id}:resolve",
    tag = "approvals",
    params(("id" = String, Path, description = "Approval id")),
    request_body = ResolveApprovalRequest,
    responses(
        (status = 200, description = "The resolved approval.", body = ApprovalDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such approval.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The approval is no longer open.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid decision or values.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn resolve_approval(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(body): Json<ResolveApprovalRequest>,
) -> Response {
    let Some(id) = resolve_target(&id) else {
        // A bare id names no action. The approval is not missing: say what to add.
        return crate::problem_response(
            Problem::new(ProblemKind::NotFound).with_detail("unknown action; use :resolve"),
        );
    };
    let resolution = daimyo_workflow::Resolution {
        decision: body.decision,
        values: body.values,
    };
    match state
        .approvals
        .resolve_with_note(&principal, &id, resolution, body.note)
        .await
    {
        Ok(view) => Json(task_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The approval a `:resolve` request addresses, or `None` when the segment
/// is not an id followed by `:resolve`.
fn resolve_target(segment: &str) -> Option<String> {
    segment
        .strip_suffix(":resolve")
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

/// An approval view, re-shaped as the API's document.
fn task_doc(view: &daimyo_workflow::ApprovalView) -> ApprovalDoc {
    ApprovalDoc {
        id: view.id.clone(),
        swarm: view.swarm.clone(),
        org: view.org.to_string(),
        project: view.project.to_string(),
        kind: view.kind.clone(),
        workflow_run_id: view.workflow_run_id.clone(),
        step_path: view.step_path.clone(),
        task: view.task.clone(),
        session: view.session.clone(),
        server: view.server.clone(),
        tool: view.tool.clone(),
        arguments: view.arguments.clone(),
        title: view.title.clone(),
        description: view.description.clone(),
        assignees: view.assignees.clone(),
        form: view.form.clone(),
        decisions: view.decisions.clone(),
        state: view.state.clone(),
        decision: view.decision.clone(),
        values: view.values.clone(),
        note: view.note.clone(),
        resolved_by: view.resolved_by.clone(),
        expires_at: view.expires_at,
        created_at: view.created_at,
        machine_host: view.machine_host.as_ref().map(|host| MachineHostDoc {
            kind: host.kind.clone(),
            id: host.id.clone(),
            instance_id: host.instance_id.clone(),
            key: host.key.clone(),
        }),
    }
}
