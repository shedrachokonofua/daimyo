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
    DatasetSummaryDoc, EndpointView, JsonDoc, ListApprovalsQuery, ListTasksQuery,
    ListWorkflowRunsQuery, OperationView, Page, ProblemDoc, ResolveApprovalRequest, RevisionView,
    StartWorkflowRunRequest, StepOutputDoc, StepTaskDoc, TaskView, WebhookAccepted, WorkflowRunDoc,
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
    CreateSessionAlarmRequest, CreateSessionRequest, ImportSessionDoc, ImportSessionsRequest,
    ImportTurnDoc, ImportedSessionDoc, ImportedSessionsDoc, SendMessageRequest, SessionAlarmDoc,
    SessionAlarmListDoc, SessionDoc, SessionStateFilter, SteerDoc, TurnDoc,
};
use crate::routes::swarms::{
    CreateSwarmItemRequest, CreateSwarmMemberRequest, CreateSwarmRequest, PatchSwarmItemRequest,
    PostSwarmMessageRequest, SwarmDeliveryDoc, SwarmDoc, SwarmEventDoc, SwarmItemDetailDoc,
    SwarmItemDoc, SwarmItemSummaryDoc, SwarmItemsDoc, SwarmMemberDoc, SwarmMessageDoc,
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
        crate::routes::tasks::revoke_task_grants,
        crate::routes::tasks::get_task_grant_state,
        crate::routes::tasks::lookup_admission,
        crate::routes::command_tasks::create_command_task,
        crate::routes::budgets::create_budget,
        crate::routes::budgets::list_budgets,
        crate::routes::budgets::get_budget,
        crate::routes::budgets::put_budget,
        crate::routes::budgets::fund_budget,
        crate::routes::budgets::disable_budget,
        crate::routes::budgets::get_budget_mutation,
        crate::routes::budgets::list_budget_costs,
        crate::routes::tasks::task_events,
        crate::routes::tasks::task_recent_events,
        crate::routes::artifacts::put_artifact,
        crate::routes::artifacts::get_artifact,
        crate::routes::sessions::create_session,
        crate::routes::sessions::import_sessions,
        crate::routes::sessions::list_sessions,
        crate::routes::sessions::get_session,
        crate::routes::sessions::send_message,
        crate::routes::sessions::create_alarm,
        crate::routes::sessions::list_alarms,
        crate::routes::sessions::cancel_alarm,
        crate::routes::sessions::cancel_alarm_by_name,
        crate::routes::sessions::session_events,
        crate::routes::sessions::session_recent_events,
        crate::routes::sessions::close_session,
        crate::routes::sessions::revoke_session_grants,
        crate::routes::sessions::get_session_grant_state,
        crate::routes::sessions::upgrade_session,
        crate::routes::sessions::warm_session,
        crate::routes::sessions::fork_session,
        crate::routes::sessions::rewind_session,
        crate::routes::sessions::get_machine,
        crate::routes::sessions::post_inbox,
        crate::routes::sessions::session_execution,
        crate::routes::sessions::explain_machine,
        crate::routes::sessions::continue_machine,
        crate::routes::sessions::put_machine_trigger,
        crate::routes::sessions::delete_machine_trigger,
        crate::routes::swarms::put_swarm_trigger,
        crate::routes::swarms::delete_swarm_trigger,
        crate::routes::swarms::swarm_execution,
        crate::routes::swarms::explain_swarm_machine,
        crate::routes::swarms::continue_swarm_machine,
        crate::routes::subscriptions::list_subscriptions,
        crate::routes::subscriptions::put_subscription,
        crate::routes::subscriptions::get_subscription,
        crate::routes::subscriptions::delete_subscription,
        crate::routes::subscriptions::pause_subscription,
        crate::routes::subscriptions::resume_subscription,
        crate::routes::subscriptions::evaluate_subscription_now,
        crate::routes::subscriptions::list_subscription_findings,
        crate::routes::subscriptions::explain_subscription,
        crate::routes::subscriptions::explain_trigger,
        crate::routes::sessions::list_jobs,
        crate::routes::sessions::report_job,
        crate::routes::sessions::get_job,
        crate::routes::sessions::job_output,
        crate::routes::sessions::stop_job,
        crate::routes::session_files::read_file,
        crate::routes::session_files::write_file,
        crate::routes::session_files::list_files,
        crate::routes::session_files::get_archive,
        crate::routes::swarms::create_swarm,
        crate::routes::swarms::list_swarms,
        crate::routes::swarms::get_swarm,
        crate::routes::swarms::put_swarm_machine,
        crate::routes::swarms::get_swarm_machine,
        crate::routes::swarms::post_swarm_inbox,
        crate::routes::swarms::get_swarm_view,
        crate::routes::swarms::put_swarm_persistence,
        crate::routes::swarms::put_swarm_roles,
        crate::routes::swarms::put_swarm_sandbox_declaration,
        crate::routes::swarms::get_swarm_sandbox_declaration,
        crate::routes::swarms::delete_swarm_sandbox_declaration,
        crate::routes::swarms::get_swarm_sandbox_me,
        crate::routes::swarms::post_swarm_sandbox_call,
        crate::routes::swarms::post_swarm_sandbox_sync,
        crate::routes::swarms::post_swarm_sandbox_tunnel,
        crate::routes::swarms::put_swarm_governance,
        crate::routes::swarms::get_swarm_governance,
        crate::routes::data_stores::put_swarm_memory_upkeep,
        crate::routes::data_stores::create_data_store,
        crate::routes::data_stores::list_data_stores,
        crate::routes::data_stores::get_data_store,
        crate::routes::data_stores::close_data_store,
        crate::routes::data_stores::attach_data_store,
        crate::routes::data_stores::detach_data_store,
        crate::routes::data_stores::subscribe_data_store,
        crate::routes::data_stores::get_record,
        crate::routes::data_stores::put_record,
        crate::routes::data_stores::record_history,
        crate::routes::data_stores::query_projection,
        crate::routes::data_stores::get_doc,
        crate::routes::data_stores::patch_doc,
        crate::routes::data_stores::doc_changes,
        crate::routes::data_stores::fork_doc_store,
        crate::routes::data_stores::diff_doc_store,
        crate::routes::data_stores::merge_doc_store,
        crate::routes::swarms::put_swarm_sandbox,
        crate::routes::swarms::delete_swarm_sandbox,
        crate::routes::swarms::put_workflow_member,
        crate::routes::swarms::delete_workflow_member,
        crate::routes::swarms::close_swarm,
        crate::routes::swarms::add_member,
        crate::routes::swarms::list_members,
        crate::routes::swarms::remove_member,
        crate::routes::swarms::post_message,
        crate::routes::swarms::list_messages,
        crate::routes::swarms::create_item,
        crate::routes::swarms::list_items,
        crate::routes::swarms::get_item,
        crate::routes::swarms::accept_item,
        crate::routes::swarms::patch_item,
        crate::routes::swarms::swarm_events,
        crate::routes::swarms::swarm_recent_events,
        crate::routes::datasets::list_datasets,
        crate::routes::datasets::put_dataset,
        crate::routes::datasets::get_dataset,
        crate::routes::files::create_upload,
        crate::routes::files::list_files,
        crate::routes::files::get_file,
        crate::routes::files::complete_file,
        crate::routes::files::delete_file,
        crate::routes::file_sets::create_file_set,
        crate::routes::file_sets::list_file_sets,
        crate::routes::file_sets::get_file_set,
        crate::routes::file_sets::get_file_set_entry,
        crate::routes::file_sets::release_file_set,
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
        crate::routes::workflows::list_workflow_runs,
        crate::routes::workflows::get_workflow_run,
        crate::routes::workflows::get_step_output,
        crate::routes::workflows::signal_run,
        crate::routes::workflows::signal_key,
        crate::routes::workflows::explain_run,
        crate::routes::workflows::cancel_workflow_run,
        crate::routes::workflows::workflow_run_events,
        crate::routes::scripts::run_script,
        crate::routes::scripts::save_script,
        crate::routes::scripts::report_script_call,
        crate::routes::scripts::poll_script_call,
        crate::routes::places::lease_groups,
        crate::routes::places::get_place,
        crate::routes::places::put_place,
        crate::routes::places::rest_place,
        crate::routes::places::delete_place,
        crate::routes::places::put_swarm_rank,
        crate::routes::places::put_task_rank,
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
        StepOutputDoc,
        StepTaskDoc,
        StartWorkflowRunRequest,
        ApprovalDoc,
        Page<ApprovalDoc>,
        ListApprovalsQuery,
        ListWorkflowRunsQuery,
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
        crate::routes::files::FileCompletedDoc,
        crate::routes::file_sets::CreateFileSetDoc,
        crate::routes::file_sets::CreatedFileSetDoc,
        crate::routes::file_sets::FileSetEntryDoc,
        crate::routes::file_sets::FileSetDetailDoc,
        crate::routes::file_sets::FileSetSummaryDoc,
        crate::routes::file_sets::FileSetDownloadDoc,
        Page<crate::routes::file_sets::FileSetSummaryDoc>,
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
        SessionStateFilter,
        CreateSessionAlarmRequest,
        SessionAlarmDoc,
        SessionAlarmListDoc,
        ImportSessionsRequest,
        ImportSessionDoc,
        ImportTurnDoc,
        ImportedSessionsDoc,
        ImportedSessionDoc,
        SendMessageRequest,
        crate::routes::sessions::InboxRequest,
        crate::routes::swarms::SwarmInboxRequest,
        crate::routes::swarms::SwarmPersistenceRequest,
        crate::routes::swarms::SwarmRolesRequest,
        crate::routes::sessions::TriggerSubscriptionRequest,
        crate::routes::swarms::SwarmSandboxRequest,
        crate::routes::swarms::WorkflowMemberRequest,
        crate::routes::sessions::DeliveredDoc,
        crate::routes::sessions::MachineExplainRequest,
        crate::routes::subscriptions::PutSubscriptionRequest,
        SteerDoc,
        TurnDoc,
        SwarmDoc,
        Page<SwarmDoc>,
        SwarmMemberDoc,
        SwarmEventDoc,
        SwarmDeliveryDoc,
        SwarmMessageDoc,
        SwarmItemDoc,
        SwarmItemDetailDoc, SwarmItemSummaryDoc, SwarmItemsDoc,
        CreateSwarmRequest,
        crate::routes::swarms::SwarmMachineDoc,
        crate::routes::swarms::SwarmFlatViewDoc,
        CreateSwarmMemberRequest,
        PostSwarmMessageRequest,
        CreateSwarmItemRequest,
        PatchSwarmItemRequest,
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
        crate::dto::RevokeGrantsRequest,
        crate::dto::GrantStateDoc,
        crate::dto::AdmissionLookupDoc,
        crate::routes::command_tasks::CreateCommandTaskRequest,
        crate::routes::budgets::CreateBudgetRequest,
        crate::routes::budgets::PutBudgetRequest,
        crate::routes::budgets::FundBudgetRequest,
        crate::routes::budgets::BudgetDoc,
        crate::routes::budgets::BudgetListDoc,
        crate::routes::budgets::BudgetMutationDoc,
        crate::routes::budgets::CostFeedItemDoc,
        crate::routes::budgets::CostFeedPageDoc,
        FileListingDoc,
        FileEntryDoc,
    )),
    modifiers(&BearerSecurity),
    tags(
        (name = "tasks", description = "Start, read and cancel tasks."),
        (name = "sessions", description = "Create sessions and converse with them."),
        (name = "subscriptions", description = "Manage durable event subscriptions, findings, and trigger explanations."),
        (name = "workflows", description = "Start, read and cancel workflow runs."),
        (name = "data-stores", description = "StateStore records and DocStore documents agents share."),
        (name = "approvals", description = "List and resolve approvals."),
        (name = "webhooks", description = "Verified external event ingress."),
        (name = "agents", description = "Read agents, their revisions and endpoints."),
        (name = "attestations", description = "Post, read, list and revoke conformance attestations."),
        (name = "audit", description = "Verify the org audit hash chain."),
        (name = "places", description = "Places in the org's lease groups."),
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

#[cfg(test)]
mod tests {
    #[test]
    fn workflow_openapi_describes_owned_steps() {
        let api = serde_json::to_value(super::document()).unwrap();
        let step = &api["components"]["schemas"]["WorkflowSpecDoc"]["properties"]["steps"]["items"]
            ["properties"];
        let release = &step["acquireLease"]["properties"]["releaseOn"];
        for policy in ["run", "chain"] {
            assert!(
                release.to_string().contains(&format!("\"{policy}\"")),
                "{release}"
            );
        }
        for field in ["wait", "onParentClose", "bootstrap"] {
            assert!(step["swarm"]["properties"][field].is_object(), "{field}");
        }
    }

    #[test]
    fn swarm_machine_openapi_exposes_board_activity_receipts_and_call_fencing() {
        let api = serde_json::to_value(super::document()).unwrap();
        let flat = &api["components"]["schemas"]["SwarmFlatViewDoc"]["properties"];
        assert_eq!(flat["swarm"]["$ref"], "#/components/schemas/SwarmDoc");
        let swarm = &api["components"]["schemas"]["SwarmDoc"]["properties"];
        for key in ["originWorkflowRunId", "ownerRunId", "onParentClose"] {
            assert!(swarm[key].is_object(), "{key}");
        }
        assert!(flat["board"]["items"]["properties"]["dependencyState"].is_object());
        assert!(flat["boardGroups"]["additionalProperties"]["properties"]["quiescent"].is_object());
        let machine = &api["components"]["schemas"]["SwarmMachineDoc"]["properties"]["machine"];
        assert!(machine.to_string().contains("\"effectEnded\""));
        assert!(machine.to_string().contains("\"correlation\""));
        assert!(machine.to_string().contains("X-Daimyo-Fence-Token"));
        assert!(machine.to_string().contains("\"fence\""));
        let schema = machine.to_string();
        for key in [
            "actionGroups",
            "params",
            "use",
            "args",
            "let",
            "derived",
            "select",
            "allowed",
            "retry",
            "backoff",
            "availability_hold",
        ] {
            assert!(schema.contains(&format!("\"{key}\"")), "missing {key}");
        }
    }

    #[test]
    fn workflow_step_output_openapi_requires_step_path_and_attempt() {
        let api = serde_json::to_value(super::document()).unwrap();
        let op = &api["paths"]["/v1/workflow-runs/{id}/steps/output"]["get"];
        let params = op["parameters"].as_array().expect("parameters array");
        for (name, expected_type) in [("stepPath", "string"), ("attempt", "integer")] {
            let param = params
                .iter()
                .find(|p| p["name"] == name && p["in"] == "query")
                .unwrap_or_else(|| panic!("missing query parameter {name}"));
            assert_eq!(param["required"], true, "{name} must be required");
            assert_eq!(param["schema"]["type"], expected_type, "{name} type");
        }
        for code in ["200", "400", "401", "403", "404"] {
            assert!(op["responses"][code].is_object(), "missing response {code}");
        }
        let doc = &api["components"]["schemas"]["StepOutputDoc"]["properties"];
        assert!(doc["output"].is_object(), "output property");
        assert!(doc["error"].is_object(), "error property");
        assert!(doc.get("input").is_none(), "must not expose step input");
    }
}
