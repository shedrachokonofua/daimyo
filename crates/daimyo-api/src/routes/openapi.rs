//! The generated OpenAPI 3.1 document (§14.1).

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::header;
use axum::response::{IntoResponse, Response};
use utoipa::openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme};
use utoipa::{Modify, OpenApi};

use crate::dto::{
    AgentGrantView, AgentSessionsView, AgentView, ApprovalDoc, CreateTaskRequest, DatasetDoc,
    DatasetSummaryDoc, EndpointView, JsonDoc, ListApprovalsQuery, ListTasksQuery, OperationView,
    Page, ProblemDoc, ResolveApprovalRequest, RevisionView, StartWorkflowRunRequest, StepTaskDoc,
    TaskView, WebhookAccepted, WorkflowRunDoc,
};
use crate::routes::artifacts::ArtifactDoc;
use crate::routes::attestations::{
    AttestationDoc, CreateAttestationRequest, RevokeAttestationRequest,
};
use crate::routes::audit::{AuditBreakDoc, AuditVerifyDoc};
use crate::routes::sandboxes::{CreateSandboxRequest, ExecEventDoc, ExecRequestDoc, SandboxDoc};
use crate::routes::schedules::{ScheduleDoc, ScheduleRunDoc, ScheduleTarget};
use crate::routes::session_files::{FileEntryDoc, FileListingDoc};
use crate::routes::sessions::{
    CreateSessionRequest, ImportSessionDoc, ImportSessionsRequest, ImportTurnDoc,
    ImportedSessionDoc, ImportedSessionsDoc, SendMessageRequest, SessionDoc, SteerDoc, TurnDoc,
};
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
        crate::routes::tasks::workload_parent,
        crate::routes::tasks::get_task,
        crate::routes::tasks::cancel_task,
        crate::routes::tasks::task_events,
        crate::routes::tasks::task_recent_events,
        crate::routes::artifacts::put_artifact,
        crate::routes::artifacts::get_artifact,
        crate::routes::sessions::create_session,
        crate::routes::sessions::import_sessions,
        crate::routes::sessions::list_sessions,
        crate::routes::sessions::get_session,
        crate::routes::sessions::send_message,
        crate::routes::sessions::session_events,
        crate::routes::sessions::session_recent_events,
        crate::routes::sessions::close_session,
        crate::routes::sessions::upgrade_session,
        crate::routes::sessions::warm_session,
        crate::routes::sessions::fork_session,
        crate::routes::sessions::rewind_session,
        crate::routes::sessions::list_jobs,
        crate::routes::sessions::report_job,
        crate::routes::sessions::get_job,
        crate::routes::sessions::job_output,
        crate::routes::sessions::stop_job,
        crate::routes::session_files::read_file,
        crate::routes::session_files::write_file,
        crate::routes::session_files::list_files,
        crate::routes::session_files::get_archive,
        crate::routes::datasets::list_datasets,
        crate::routes::datasets::put_dataset,
        crate::routes::datasets::get_dataset,
        crate::routes::files::create_upload,
        crate::routes::files::list_files,
        crate::routes::files::get_file,
        crate::routes::files::complete_file,
        crate::routes::files::delete_file,
        crate::routes::memory::create_store,
        crate::routes::memory::list_stores,
        crate::routes::memory::split_users,
        crate::routes::memory::get_store,
        crate::routes::memory::update_store,
        crate::routes::memory::delete_store,
        crate::routes::memory::list_memories,
        crate::routes::memory::read_memory,
        crate::routes::memory::write_memory,
        crate::routes::memory::delete_memory,
        crate::routes::memory::list_versions,
        crate::routes::memory::restore_memory,
        crate::routes::memory::sync_memory,
        crate::routes::memory::search_memory,
        crate::routes::memory::search_recall,
        crate::routes::memory::list_recall,
        crate::routes::memory::read_recall,
        crate::routes::memory::query_recall,
        crate::routes::memory::forget_recall,
        crate::routes::memory::dream_memory,
        crate::routes::memory::list_dreams,
        crate::routes::memory::read_dream,
        crate::routes::memory::approve_dream,
        crate::routes::memory::deny_dream,
        crate::routes::memory::revert_dream,
        crate::routes::workflows::start_workflow_run,
        crate::routes::workflows::get_workflow_run,
        crate::routes::workflows::cancel_workflow_run,
        crate::routes::workflows::workflow_run_events,
        crate::routes::scripts::run_script,
        crate::routes::scripts::save_script,
        crate::routes::scripts::report_script_call,
        crate::routes::scripts::poll_script_call,
        crate::routes::schedules::list_schedules,
        crate::routes::schedules::schedule_action,
        crate::routes::schedules::resume_schedule,
        crate::routes::schedules::run_schedule_now,
        crate::routes::approvals::list_approvals,
        crate::routes::approvals::resolve_approval,
        crate::routes::tool_calls::park_tool_call,
        crate::routes::tool_calls::park_session_tool_call,
        crate::routes::tool_calls::poll_tool_approval,
        crate::routes::tool_calls::poll_session_tool_approval,
        crate::routes::tool_calls::audit_tool_call,
        crate::routes::tool_calls::audit_session_tool_call,
        crate::routes::webhooks::receive_webhook,
        crate::routes::agents::list_agents,
        crate::routes::agents::get_agent,
        crate::routes::managed::post_project,
        crate::routes::managed::remove_project,
        crate::routes::managed::put_agent,
        crate::routes::managed::patch_agent,
        crate::routes::managed::remove_agent,
        crate::routes::managed::put_schedule,
        crate::routes::managed::patch_schedule,
        crate::routes::managed::remove_schedule,
        crate::routes::managed::put_workflow,
        crate::routes::managed::remove_workflow,
        crate::routes::managed::get_bundle,
        crate::routes::managed::put_bundle,
        crate::routes::managed::remove_bundle,
        crate::routes::attestations::create_attestation,
        crate::routes::attestations::list_attestations,
        crate::routes::attestations::get_attestation,
        crate::routes::attestations::revoke_attestation,
        crate::routes::audit::verify_audit,
        crate::routes::sandboxes::create_sandbox,
        crate::routes::sandboxes::get_sandbox,
        crate::routes::sandboxes::exec_sandbox,
        crate::routes::sandboxes::read_file,
        crate::routes::sandboxes::write_file,
        crate::routes::sandboxes::get_archive,
        crate::routes::sandboxes::put_archive,
        crate::routes::sandboxes::delete_sandbox,
        crate::routes::a2a_facade::agent_card,
        crate::routes::a2a_facade::jsonrpc,
        crate::routes::mcp::mcp,
        crate::routes::me::list_my_orgs,
        crate::routes::mcp::protected_resource,
        crate::routes::openapi::openapi,
        crate::routes::meta::openid_configuration,
        crate::routes::meta::jwks,
        crate::routes::token::token,
        crate::routes::meta::healthz,
        crate::routes::meta::readyz,
    ),
    components(schemas(
        TaskView,
        crate::dto::TriggerInfoDoc,
        crate::dto::TriggerKindDoc,
        Page<TaskView>,
        ArtifactDoc,
        WorkflowRunDoc,
        Page<WorkflowRunDoc>,
        StepTaskDoc,
        StartWorkflowRunRequest,
        ApprovalDoc,
        Page<ApprovalDoc>,
        ListApprovalsQuery,
        ResolveApprovalRequest,
        WebhookAccepted,
        AgentView,
        crate::routes::managed::BundleView,
        crate::routes::managed::ScheduleSpecDoc,
        crate::routes::managed::ScheduleWriteTargetDoc,
        crate::routes::schedules::ScheduleTargetDoc,
        AgentSessionsView,
        AgentGrantView,
        Page<AgentView>,
        RevisionView,
        EndpointView,
        OperationView,
        AttestationDoc,
        Page<AttestationDoc>,
        AuditVerifyDoc,
        ScheduleDoc,
        Page<ScheduleDoc>,
        ScheduleRunDoc,
        ScheduleTarget,
        AuditBreakDoc,
        CreateAttestationRequest,
        RevokeAttestationRequest,
        CreateTaskRequest,
        crate::routes::me::MeOrgs,
        crate::routes::me::MeOrg,
        ListTasksQuery, JsonDoc, ProblemDoc,
        crate::routes::token::TokenExchangeRequestDoc,
        crate::routes::token::TokenExchangeDoc,
        crate::routes::token::OAuthErrorDoc,
        DatasetDoc,
        crate::routes::files::UploadDoc,
        crate::routes::files::PresignedDoc,
        crate::routes::files::FileDoc,
        crate::routes::files::CompleteDoc,
        crate::routes::memory::CreateStoreDoc,
        crate::routes::memory::UpdateStoreDoc,
        crate::routes::memory::UpkeepDoc,
        crate::routes::memory::StoreDoc,
        Page<crate::routes::memory::StoreDoc>,
        crate::routes::memory::MemoryDoc,
        Page<crate::routes::memory::MemoryDoc>,
        crate::routes::memory::RestoreDoc,
        crate::routes::memory::SyncChangeDoc,
        crate::routes::memory::KnownDocDoc,
        crate::routes::memory::SyncReportDoc,
        crate::routes::memory::CurrentDocDoc,
        crate::routes::memory::SyncSummaryDoc,
        crate::routes::memory::SearchDoc,
        crate::routes::memory::MatchedDoc,
        crate::routes::memory::SearchHitDoc,
        crate::routes::memory::SearchAnswerDoc,
        crate::routes::memory::RecallDoc,
        crate::routes::memory::RecallListDoc,
        crate::routes::memory::RecallReadDoc,
        crate::routes::memory::RecallQueryDoc,
        crate::routes::memory::ForgetDoc,
        crate::routes::memory::DreamDoc,
        DatasetSummaryDoc,
        Page<DatasetSummaryDoc>,
        SandboxDoc,
        CreateSandboxRequest,
        ExecRequestDoc,
        ExecEventDoc,
        SessionDoc,
        Page<SessionDoc>,
        CreateSessionRequest,
        ImportSessionsRequest,
        ImportSessionDoc,
        ImportTurnDoc,
        ImportedSessionsDoc,
        ImportedSessionDoc,
        SendMessageRequest,
        SteerDoc,
        TurnDoc,
        crate::dto::BackgroundJobDoc,
        crate::dto::JobListDoc,
        crate::dto::JobOutputDoc,
        crate::dto::JobOutputSnapshotDoc,
        crate::dto::JobOutputGapDoc,
        crate::dto::BackgroundJobCapabilityDoc,
        crate::dto::SteerCapabilityDoc,
        crate::dto::JobCountsDoc,
        crate::routes::sessions::JobOutputQuery,
        crate::routes::tasks::RecentEventsDoc,
        FileListingDoc,
        FileEntryDoc,
    )),
    modifiers(&BearerSecurity),
    tags(
        (name = "tasks", description = "Start, read and cancel tasks."),
        (name = "sessions", description = "Create sessions and converse with them."),
        (name = "workflows", description = "Start, read and cancel workflow runs."),
        (name = "approvals", description = "List and resolve approvals."),
        (name = "webhooks", description = "Verified external event ingress."),
        (name = "agents", description = "Read agents, their revisions and endpoints."),
        (name = "attestations", description = "Post, read, list and revoke conformance attestations."),
        (name = "audit", description = "Verify the org audit hash chain."),
        (name = "schedules", description = "List, pause, resume and run cron schedules."),
        (name = "datasets", description = "Upload and read org datasets."),
        (name = "files", description = "Presigned upload, download, listing and deletion of org files."),
        (name = "memory", description = "Memory stores, their documents and dreams (§11c.3)."),
        (name = "sandboxes", description = "Create sandboxes, execute in them and transfer files."),
        (name = "a2a", description = "Agents as A2A 0.3.0 endpoints (§14.2)."),
        (name = "mcp", description = "The MCP Streamable HTTP endpoint and its OAuth metadata (§14.3)."),
        (name = "me", description = "The caller's own identity across orgs."),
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

/// The generated OpenAPI document.
pub fn document() -> utoipa::openapi::OpenApi {
    ApiDoc::openapi()
}

/// `GET /v1/openapi.json`.
#[utoipa::path(
    get,
    path = "/v1/openapi.json",
    tag = "meta",
    responses((status = 200, description = "This OpenAPI 3.1 document.", body = crate::dto::JsonDoc)),
)]
pub async fn openapi(State(_state): State<Arc<ApiState>>) -> Response {
    (
        [(header::CONTENT_TYPE, "application/json")],
        Json(document()),
    )
        .into_response()
}
