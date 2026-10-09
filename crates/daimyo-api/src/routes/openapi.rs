//! The generated OpenAPI 3.1 document (§14.1).

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::header;
use axum::response::{IntoResponse, Response};
use utoipa::openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme};
use utoipa::{Modify, OpenApi};

use crate::dto::{
    AgentView, ApprovalDoc, CreateTaskRequest, DatasetDoc, EndpointView, JsonDoc,
    ListApprovalsQuery, ListTasksQuery, Page, ProblemDoc, ResolveApprovalRequest, RevisionView,
    StartWorkflowRunRequest, TaskView, WebhookAccepted, WorkflowRunDoc,
};
use crate::routes::attestations::{AttestationDoc, CreateAttestationRequest};
use crate::routes::sandboxes::{CreateSandboxRequest, ExecEventDoc, ExecRequestDoc, SandboxDoc};
use crate::routes::sessions::{CreateSessionRequest, SendMessageRequest, SessionDoc, TurnDoc};
use crate::state::ApiState;

/// The Daimyo REST API.
#[derive(OpenApi)]
#[openapi(
    info(
        title = "Daimyo API",
        version = "0.1.0",
        description = "Control plane for Daimyo agent tasks."
    ),
    paths(
        crate::routes::tasks::create_task,
        crate::routes::tasks::list_tasks,
        crate::routes::tasks::get_task,
        crate::routes::tasks::cancel_task,
        crate::routes::tasks::task_events,
        crate::routes::sessions::create_session,
        crate::routes::sessions::list_sessions,
        crate::routes::sessions::get_session,
        crate::routes::sessions::send_message,
        crate::routes::sessions::session_events,
        crate::routes::sessions::close_session,
        crate::routes::sessions::upgrade_session,
        crate::routes::datasets::put_dataset,
        crate::routes::datasets::get_dataset,
        crate::routes::workflows::start_workflow_run,
        crate::routes::workflows::get_workflow_run,
        crate::routes::workflows::cancel_workflow_run,
        crate::routes::workflows::workflow_run_events,
        crate::routes::approvals::list_approvals,
        crate::routes::approvals::resolve_approval,
        crate::routes::webhooks::receive_webhook,
        crate::routes::agents::list_agents,
        crate::routes::attestations::create_attestation,
        crate::routes::attestations::list_attestations,
        crate::routes::sandboxes::create_sandbox,
        crate::routes::sandboxes::get_sandbox,
        crate::routes::sandboxes::exec_sandbox,
        crate::routes::sandboxes::read_file,
        crate::routes::sandboxes::write_file,
        crate::routes::sandboxes::get_archive,
        crate::routes::sandboxes::put_archive,
        crate::routes::sandboxes::delete_sandbox,
        crate::routes::meta::openid_configuration,
        crate::routes::meta::jwks,
        crate::routes::meta::healthz,
        crate::routes::meta::readyz,
    ),
    components(schemas(
        TaskView,
        Page<TaskView>,
        WorkflowRunDoc,
        Page<WorkflowRunDoc>,
        StartWorkflowRunRequest,
        ApprovalDoc,
        Page<ApprovalDoc>,
        ListApprovalsQuery,
        ResolveApprovalRequest,
        WebhookAccepted,
        AgentView,
        Page<AgentView>,
        RevisionView,
        EndpointView,
        AttestationDoc,
        Page<AttestationDoc>,
        CreateAttestationRequest,
        CreateTaskRequest,
        ListTasksQuery, JsonDoc, ProblemDoc,
        DatasetDoc,
        SandboxDoc,
        CreateSandboxRequest,
        ExecRequestDoc,
        ExecEventDoc,
        SessionDoc,
        Page<SessionDoc>,
        CreateSessionRequest,
        SendMessageRequest,
        TurnDoc,
    )),
    modifiers(&BearerSecurity),
    tags(
        (name = "tasks", description = "Start, read and cancel tasks."),
        (name = "sessions", description = "Create sessions and converse with them."),
        (name = "workflows", description = "Start, read and cancel workflow runs."),
        (name = "approvals", description = "List and resolve approvals."),
        (name = "webhooks", description = "Verified external event ingress."),
        (name = "agents", description = "Read agents, their revisions and endpoints."),
        (name = "attestations", description = "Post and list conformance attestations."),
        (name = "datasets", description = "Upload and read org datasets."),
        (name = "sandboxes", description = "Create sandboxes, execute in them and transfer files."),
        (name = "meta", description = "Discovery, keys and probes."),
    )
)]
struct ApiDoc;

/// Bearer authentication, described once for the whole document.
struct BearerSecurity;

impl Modify for BearerSecurity {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        if let Some(components) = openapi.components.as_mut() {
            components.add_security_scheme(
                "bearer",
                SecurityScheme::Http(
                    HttpBuilder::new()
                        .scheme(HttpAuthScheme::Bearer)
                        .bearer_format("JWT")
                        .description(Some("An OIDC access token from the org's issuer."))
                        .build(),
                ),
            );
        }
    }
}

/// `GET /v1/openapi.json`.
pub async fn openapi(State(_state): State<Arc<ApiState>>) -> Response {
    (
        [(header::CONTENT_TYPE, "application/json")],
        Json(ApiDoc::openapi()),
    )
        .into_response()
}
