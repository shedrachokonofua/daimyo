//! The axum router and its route table (§14.1).

pub mod a2a_facade;
pub mod agents;
pub mod approvals;
pub mod artifacts;
pub mod attestations;
pub mod audit;
pub mod budgets;
pub mod command_tasks;
pub mod data_stores;
pub mod datasets;
pub mod file_sets;
pub mod files;
pub mod managed;
pub mod mcp;
pub mod me;
pub mod memory;
pub mod meta;
pub mod metrics;
pub mod openapi;
pub mod places;
pub mod sandboxes;
pub mod schedules;
pub mod scripts;
pub mod session_files;
pub mod sessions;
pub mod subscriptions;
pub mod swarms;
pub mod tasks;
pub mod token;
pub mod tool_calls;
pub mod webhooks;
pub mod workflows;
use std::sync::Arc;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::routing::{MethodRouter, get, post};
use daimyo_types::problem::{Problem, ProblemKind};
use tower_http::catch_panic::CatchPanicLayer;

use crate::auth::authenticate;
use crate::state::ApiState;

/// A route table that remembers every path it mounts, so the OpenAPI document
/// can be checked against the router itself rather than a hand-kept list.
struct Routes {
    router: Router<Arc<ApiState>>,
    paths: Vec<&'static str>,
}

impl Routes {
    fn new() -> Self {
        Self {
            router: Router::new(),
            paths: Vec::new(),
        }
    }

    /// Mounts `method` at `path` and records the path.
    fn route(mut self, path: &'static str, method: MethodRouter<Arc<ApiState>>) -> Self {
        self.router = self.router.route(path, method);
        self.paths.push(path);
        self
    }
}

/// The bearer-authenticated `/v1` and A2A routes.
fn authenticated_routes(
    session_ping: std::time::Duration,
    session_backstop: std::time::Duration,
) -> Routes {
    Routes::new()
        .route(
            "/v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/tasks",
            post(tasks::create_task),
        )
        .route("/v1/tasks", get(tasks::list_tasks))
        .route("/v1/workload/parent", get(tasks::workload_parent))
        // The cancel route is `POST /v1/tasks/{id}:cancel`. A path parameter
        // spans a whole segment, so the `:cancel` suffix arrives inside `id`
        // and the handler strips it.
        .route(
            "/v1/tasks/{id}",
            get(tasks::get_task).post(tasks::task_action),
        )
        .route(
            "/v1/tasks/{id}/grant-state",
            get(tasks::get_task_grant_state),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/command-tasks",
            post(command_tasks::create_command_task),
        )
        .route(
            "/v1/orgs/{org}/admissions/{key_digest}",
            get(tasks::lookup_admission),
        )
        .route(
            "/v1/orgs/{org}/budgets",
            post(budgets::create_budget).get(budgets::list_budgets),
        )
        // `:fund` and `:disable` arrive inside the `{id}` segment; the handler strips them.
        .route(
            "/v1/orgs/{org}/budgets/{id}",
            get(budgets::get_budget)
                .put(budgets::put_budget)
                .post(budgets::budget_action),
        )
        .route(
            "/v1/orgs/{org}/budgets/{id}/mutations/{key_digest}",
            get(budgets::get_budget_mutation),
        )
        .route(
            "/v1/orgs/{org}/budgets/{id}/costs",
            get(budgets::list_budget_costs),
        )
        .route("/v1/tasks/{id}/events", get(tasks::task_events))
        .route(
            "/v1/tasks/{id}/events/recent",
            get(tasks::task_recent_events),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions",
            post(sessions::create_session),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions:import",
            post(sessions::import_sessions),
        )
        .route("/v1/sessions", get(sessions::list_sessions))
        // `:close` and `:upgrade` arrive inside the `{id}` segment; the
        // handlers strip them (same as `/v1/tasks/{id}:cancel`).
        .route(
            "/v1/sessions/{id}",
            get(sessions::get_session).post(sessions::session_action),
        )
        .route(
            "/v1/sessions/{id}/grant-state",
            get(sessions::get_session_grant_state),
        )
        .route("/v1/sessions/{id}/messages", post(sessions::send_message))
        .route("/v1/sessions/{id}/inbox", post(sessions::post_inbox))
        .route("/v1/sessions/{id}/machine", get(sessions::get_machine))
        .route(
            "/v1/sessions/{id}/machine/execution",
            post(sessions::session_execution),
        )
        .route(
            "/v1/sessions/{id}/machine/explain",
            post(sessions::explain_machine),
        )
        .route(
            "/v1/sessions/{id}/machine/continue",
            post(sessions::continue_machine),
        )
        .route(
            "/v1/sessions/{id}/machine/triggers/{name}",
            axum::routing::put(sessions::put_machine_trigger)
                .delete(sessions::delete_machine_trigger),
        )
        .route(
            "/v1/swarms/{id}/triggers/{name}",
            axum::routing::put(swarms::put_swarm_trigger).delete(swarms::delete_swarm_trigger),
        )
        .route(
            "/v1/swarms/{id}/machine/execution",
            post(swarms::swarm_execution),
        )
        .route(
            "/v1/swarms/{id}/machine/explain",
            post(swarms::explain_swarm_machine),
        )
        .route(
            "/v1/swarms/{id}/machine/continue",
            post(swarms::continue_swarm_machine),
        )
        .route(
            "/v1/sessions/{id}/alarms",
            post(sessions::create_alarm).get(sessions::list_alarms),
        )
        .route(
            "/v1/sessions/{id}/alarms/by-name/{name}",
            axum::routing::delete(sessions::cancel_alarm_by_name),
        )
        .route(
            "/v1/sessions/{id}/alarms/{alarm_id}",
            axum::routing::delete(sessions::cancel_alarm),
        )
        .route("/v1/subscriptions", get(subscriptions::list_subscriptions))
        .route(
            "/v1/subscriptions/by-name/{name}",
            axum::routing::put(subscriptions::put_subscription),
        )
        .route(
            "/v1/subscriptions/{id}",
            get(subscriptions::get_subscription).delete(subscriptions::delete_subscription),
        )
        .route(
            "/v1/subscriptions/{id}/pause",
            post(subscriptions::pause_subscription),
        )
        .route(
            "/v1/subscriptions/{id}/resume",
            post(subscriptions::resume_subscription),
        )
        .route(
            "/v1/subscriptions/{id}/evaluate",
            post(subscriptions::evaluate_subscription_now),
        )
        .route(
            "/v1/subscriptions/{id}/findings",
            get(subscriptions::list_subscription_findings),
        )
        .route(
            "/v1/subscriptions/{id}/explain",
            post(subscriptions::explain_subscription),
        )
        .route("/v1/triggers/explain", post(subscriptions::explain_trigger))
        .route("/v1/sessions/{id}/jobs", get(sessions::list_jobs))
        .route("/v1/sessions/{id}/job-events", post(sessions::report_job))
        .route(
            "/v1/sessions/{id}/jobs/{job_id}",
            get(sessions::get_job).post(sessions::job_action),
        )
        .route(
            "/v1/sessions/{id}/jobs/{job_id}/output",
            get(sessions::job_output),
        )
        .route("/v1/sessions/{id}/files", get(session_files::list_files))
        .route(
            "/v1/sessions/{id}/files/{*path}",
            get(session_files::read_file).merge(file_body_limit(
                axum::routing::put(session_files::write_file),
                FILE_BODY_LIMIT,
            )),
        )
        .route("/v1/sessions/{id}/archive", get(session_files::get_archive))
        .route(
            "/v1/sessions/{id}/events",
            get(
                move |state, principal, session, headers, query| async move {
                    sessions::session_events_with_ping(
                        state,
                        principal,
                        session,
                        headers,
                        query,
                        session_ping,
                        session_backstop,
                    )
                    .await
                },
            ),
        )
        .route(
            "/v1/sessions/{id}/events/recent",
            get(sessions::session_recent_events),
        )
        .route("/v1/orgs/{org}/lease-groups", get(places::lease_groups))
        .route(
            "/v1/swarms/{id}/rank",
            axum::routing::put(places::put_swarm_rank),
        )
        .route(
            "/v1/tasks/{id}/rank",
            axum::routing::put(places::put_task_rank),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/places/{key}",
            get(places::get_place)
                .put(places::put_place)
                .delete(places::delete_place),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/places/{key}/rest",
            post(places::rest_place),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/swarms",
            post(swarms::create_swarm).get(swarms::list_swarms),
        )
        // `:close` arrives inside the `{id}` segment; the handler strips it.
        .route(
            "/v1/swarms/{id}",
            get(swarms::get_swarm).post(swarms::swarm_action),
        )
        .route(
            "/v1/swarms/{id}/members",
            post(swarms::add_member).get(swarms::list_members),
        )
        .route(
            "/v1/swarms/{id}/members/{alias}",
            axum::routing::delete(swarms::remove_member),
        )
        .route(
            "/v1/swarms/{id}/messages",
            post(swarms::post_message).get(swarms::list_messages),
        )
        .route(
            "/v1/swarms/{id}/items",
            post(swarms::create_item).get(swarms::list_items),
        )
        .route(
            "/v1/swarms/{id}/items/{item_id}",
            get(swarms::get_item).patch(swarms::patch_item),
        )
        .route(
            "/v1/swarms/{id}/items/{item_id}/accept",
            post(swarms::accept_item),
        )
        .route(
            "/v1/swarms/{id}/events",
            get(move |state, principal, id, headers, query| async move {
                swarms::swarm_events_with_ping(
                    state,
                    principal,
                    id,
                    headers,
                    query,
                    session_ping,
                    session_backstop,
                )
                .await
            }),
        )
        .route(
            "/v1/swarms/{id}/events/recent",
            get(swarms::swarm_recent_events),
        )
        .route(
            "/v1/swarms/{id}/machine",
            get(swarms::get_swarm_machine).put(swarms::put_swarm_machine),
        )
        .route("/v1/swarms/{id}/inbox", post(swarms::post_swarm_inbox))
        .route("/v1/swarms/{id}/view", get(swarms::get_swarm_view))
        .route(
            "/v1/swarms/{id}/persistence",
            axum::routing::put(swarms::put_swarm_persistence),
        )
        .route(
            "/v1/swarms/{id}/roles",
            axum::routing::put(swarms::put_swarm_roles),
        )
        .route(
            "/v1/swarms/{id}/sandbox",
            get(swarms::get_swarm_sandbox_declaration)
                .put(swarms::put_swarm_sandbox_declaration)
                .delete(swarms::delete_swarm_sandbox_declaration),
        )
        .route(
            "/v1/swarms/{id}/sandbox/me",
            get(swarms::get_swarm_sandbox_me),
        )
        .route(
            "/v1/swarms/{id}/sandbox/calls",
            post(swarms::post_swarm_sandbox_call),
        )
        .route(
            "/v1/swarms/{id}/sandbox/sync",
            post(swarms::post_swarm_sandbox_sync),
        )
        .route(
            "/v1/swarms/{id}/sandbox/tunnel",
            post(swarms::post_swarm_sandbox_tunnel),
        )
        .route(
            "/v1/swarms/{id}/memory-upkeep/{store}",
            axum::routing::put(data_stores::put_swarm_memory_upkeep),
        )
        .route(
            "/v1/data-stores",
            get(data_stores::list_data_stores).post(data_stores::create_data_store),
        )
        .route(
            "/v1/data-stores/{name}",
            get(data_stores::get_data_store).delete(data_stores::close_data_store),
        )
        .route(
            "/v1/data-stores/{name}/attachments",
            axum::routing::put(data_stores::attach_data_store),
        )
        .route(
            "/v1/data-stores/{name}/attachments/{kind}/{id}",
            axum::routing::delete(data_stores::detach_data_store),
        )
        .route(
            "/v1/data-stores/{name}/subscriptions",
            axum::routing::put(data_stores::subscribe_data_store),
        )
        .route(
            "/v1/data-stores/{name}/records/{collection}/{id}",
            get(data_stores::get_record).put(data_stores::put_record),
        )
        .route(
            "/v1/data-stores/{name}/records/{collection}/{id}/history",
            get(data_stores::record_history),
        )
        .route(
            "/v1/data-stores/{name}/projections/{projection}/query",
            post(data_stores::query_projection),
        )
        .route(
            "/v1/data-stores/{name}/docs/{doc}",
            get(data_stores::get_doc),
        )
        .route(
            "/v1/data-stores/{name}/docs/{doc}/patch",
            post(data_stores::patch_doc),
        )
        .route(
            "/v1/data-stores/{name}/docs/{doc}/changes",
            get(data_stores::doc_changes),
        )
        .route(
            "/v1/data-stores/{name}/fork",
            post(data_stores::fork_doc_store),
        )
        .route(
            "/v1/data-stores/{name}/diff",
            get(data_stores::diff_doc_store),
        )
        .route(
            "/v1/data-stores/{name}/merge",
            post(data_stores::merge_doc_store),
        )
        .route(
            "/v1/swarms/{id}/governance",
            get(swarms::get_swarm_governance).put(swarms::put_swarm_governance),
        )
        .route(
            "/v1/swarms/{id}/sandboxes/{name}",
            axum::routing::put(swarms::put_swarm_sandbox).delete(swarms::delete_swarm_sandbox),
        )
        .route(
            "/v1/swarms/{id}/workflow-members/{alias}",
            axum::routing::put(swarms::put_workflow_member).delete(swarms::delete_workflow_member),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/workflows/{workflow}/runs",
            post(workflows::start_workflow_run),
        )
        .route("/v1/workflow-runs", get(workflows::list_workflow_runs))
        // The `:cancel` and `:resolve` suffixes arrive inside the `{id}`
        // segment; the handlers strip them (same as `/v1/tasks/{id}:cancel`).
        .route(
            "/v1/workflow-runs/{id}",
            get(workflows::get_workflow_run).post(workflows::cancel_workflow_run),
        )
        .route(
            "/v1/workflow-runs/{id}/steps/output",
            get(workflows::get_step_output),
        )
        .route(
            "/v1/workflow-runs/{id}/signals",
            post(workflows::signal_run),
        )
        .route("/v1/workflow-runs/signals", post(workflows::signal_key))
        .route(
            "/v1/workflow-runs/{id}/explain",
            post(workflows::explain_run),
        )
        .route(
            "/v1/workflow-runs/{id}/events",
            get(workflows::workflow_run_events),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/workflow-scripts:run",
            post(scripts::run_script),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/workflow-scripts:save",
            post(scripts::save_script),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/workflow-runs/script-calls",
            post(scripts::report_script_call),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/workflow-runs/script-calls/{step_path}",
            post(scripts::poll_script_call),
        )
        .route("/v1/approvals", get(approvals::list_approvals))
        .route("/v1/approvals/{id}", post(approvals::resolve_approval))
        .route(
            "/v1/tasks/{id}/artifacts/{name}",
            get(artifacts::get_artifact).put(artifacts::put_artifact),
        )
        // The sidecar's tool-approval routes (§9.4): park an `ask` call,
        // poll it while it waits, and audit every rule decision.
        .route(
            "/v1/tasks/{id}/tool-approvals",
            tool_approval_body_limit(post(tool_calls::park_tool_call)),
        )
        .route(
            "/v1/tasks/{id}/tool-approvals/{approval}",
            get(tool_calls::poll_tool_approval),
        )
        .route(
            "/v1/tasks/{id}/tool-calls",
            post(tool_calls::audit_tool_call),
        )
        .route(
            "/v1/sessions/{id}/tool-approvals",
            tool_approval_body_limit(post(tool_calls::park_session_tool_call)),
        )
        .route(
            "/v1/sessions/{id}/tool-approvals/{approval}",
            get(tool_calls::poll_session_tool_approval),
        )
        .route(
            "/v1/sessions/{id}/tool-calls",
            post(tool_calls::audit_session_tool_call),
        )
        .route("/v1/orgs/{org}/agents", get(agents::list_agents))
        .route("/v1/orgs/{org}/agents/{agent}", get(agents::get_agent))
        .route("/v1/orgs/{org}/projects", post(managed::post_project))
        .route(
            "/v1/orgs/{org}/projects/{project}",
            axum::routing::delete(managed::remove_project),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/agents/{agent}",
            axum::routing::put(managed::put_agent)
                .patch(managed::patch_agent)
                .delete(managed::remove_agent),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/schedules/{name}",
            axum::routing::put(managed::put_schedule)
                .patch(managed::patch_schedule)
                .delete(managed::remove_schedule),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/workflows/{workflow}",
            axum::routing::put(managed::put_workflow).delete(managed::remove_workflow),
        )
        .route(
            "/v1/orgs/{org}/bundles/{bundle}",
            get(managed::get_bundle)
                .put(managed::put_bundle)
                .delete(managed::remove_bundle),
        )
        .route("/v1/orgs/{org}/datasets", get(datasets::list_datasets))
        .route(
            "/v1/orgs/{org}/datasets/{name}",
            get(datasets::get_dataset).put(datasets::put_dataset),
        )
        .route(
            "/v1/orgs/{org}/files",
            post(files::create_upload).get(files::list_files),
        )
        .route(
            // Object keys are paths (`users/<sub>/<ulid>`), so the key is a
            // wildcard capture; `:complete` rides inside it and the handler
            // strips it.
            "/v1/orgs/{org}/files/{*key}",
            get(files::get_file)
                .delete(files::delete_file)
                .post(files::complete_file),
        )
        .route(
            "/v1/orgs/{org}/file-sets",
            post(file_sets::create_file_set).get(file_sets::list_file_sets),
        )
        .route(
            "/v1/orgs/{org}/file-sets/{id}",
            get(file_sets::get_file_set).delete(file_sets::release_file_set),
        )
        .route(
            "/v1/orgs/{org}/file-sets/{id}/files/{*path}",
            get(file_sets::get_file_set_entry),
        )
        .route(
            "/v1/orgs/{org}/memory-stores",
            post(memory::create_store).get(memory::list_stores),
        )
        .route(
            "/v1/orgs/{org}/memory-stores:split-users",
            post(memory::split_users),
        )
        // `:sync`, `:search` and `:dream` are suffixes of the `{store}`
        // segment and arrive inside it; the POST handler strips them (same as
        // `/v1/tasks/{id}:cancel`).
        .route(
            "/v1/memory-stores/{store}",
            get(memory::get_store)
                .patch(memory::update_store)
                .delete(memory::delete_store)
                .post(memory::store_action),
        )
        .route(
            "/v1/memory-stores/{store}/memories",
            get(memory::list_memories),
        )
        // A memory document's path is multi-segment (`notes/plan.md`), so the
        // document routes capture the rest of the path (`{*path}` keeps a
        // leading slash the handler strips).
        .route(
            "/v1/memory-stores/{store}/memories/{*path}",
            get(memory::read_memory)
                .put(memory::write_memory)
                .delete(memory::delete_memory),
        )
        .route(
            "/v1/memory-stores/{store}/versions",
            get(memory::list_versions),
        )
        .route("/v1/memory-stores/{store}/dreams", get(memory::list_dreams))
        // Restore is `POST .../restore` with the document in its body: a
        // `:verb` cannot follow a `{*path}` segment in the router.
        .route(
            "/v1/memory-stores/{store}/restore",
            post(memory::restore_memory),
        )
        // Dreams are read and decided by id; `:approve` and `:deny` arrive
        // inside the `{dream}` segment, as `:dream` does on a store.
        .route(
            "/v1/memory-dreams/{dream}",
            get(memory::read_dream).post(memory::dream_action),
        )
        // Recall is the caller's own past conversations, so it names no
        // store and no org: the principal decides both.
        .route("/v1/recall:search", post(memory::search_recall))
        .route("/v1/recall:list", post(memory::list_recall))
        .route("/v1/recall:read", post(memory::read_recall))
        .route("/v1/recall:query", post(memory::query_recall))
        .route("/v1/recall:forget", post(memory::forget_recall))
        .route(
            "/v1/orgs/{org}/attestations",
            post(attestations::create_attestation).get(attestations::list_attestations),
        )
        .route(
            "/v1/orgs/{org}/attestations/{id}",
            get(attestations::get_attestation).post(attestations::revoke_attestation),
        )
        .route("/v1/orgs/{org}/audit:verify", get(audit::verify_audit))
        .route("/v1/orgs/{org}/schedules", get(schedules::list_schedules))
        .route(
            "/v1/orgs/{org}/schedules/{name}",
            post(schedules::schedule_action),
        )
        .route("/v1/orgs/{org}/sandboxes", post(sandboxes::create_sandbox))
        .route(
            "/v1/sandboxes/{id}",
            get(sandboxes::get_sandbox).delete(sandboxes::delete_sandbox),
        )
        .route("/v1/sandboxes/{id}/exec", post(sandboxes::exec_sandbox))
        .route(
            "/v1/sandboxes/{id}/files/{*path}",
            get(sandboxes::read_file).merge(file_body_limit(
                axum::routing::put(sandboxes::write_file),
                FILE_BODY_LIMIT,
            )),
        )
        .route(
            "/v1/sandboxes/{id}/archive",
            get(sandboxes::get_archive).put(sandboxes::put_archive),
        )
        // The A2A facade is org-scoped and bearer-authenticated like REST
        // (§14.2); the card and the JSON-RPC endpoint share the path.
        .route(
            "/a2a/{org}/{project}/{agent}/.well-known/agent-card.json",
            get(a2a_facade::agent_card),
        )
        .route("/a2a/{org}/{project}/{agent}", post(a2a_facade::jsonrpc))
}

/// The largest body `/mcp` accepts, enforced by the route and by the MCP
/// transport's own read. An inline `files_upload` carries at most 10 MiB
/// decoded (§17), which base64 encodes to about 13.4 MiB, plus the JSON-RPC
/// envelope; the axum default of 2 MiB and rmcp's 4 MiB would refuse it.
pub(crate) const MCP_BODY_LIMIT: usize = 16 * 1024 * 1024;

/// The largest body a streaming file write accepts (§17's one-object
/// cap): the session file write and the sandbox file write share it. The
/// whole body is never buffered; the limit binds while bytes stream.
pub(crate) const FILE_BODY_LIMIT: usize = 1024 * 1024 * 1024;

/// The cap above as a route layer. `RequestBodyLimitLayer` (not
/// `DefaultBodyLimit`) because the write routes consume the body with
/// the streaming `Body` extractor, which `DefaultBodyLimit` cannot bind.
pub(crate) fn file_body_limit<S>(route: MethodRouter<S>, limit: usize) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    route
        .layer(tower_http::limit::RequestBodyLimitLayer::new(limit))
        .layer(axum::middleware::map_response(file_body_problem))
}

async fn file_body_problem(response: axum::response::Response) -> axum::response::Response {
    use axum::http::{StatusCode, header};
    use axum::response::IntoResponse;
    if response.status() != StatusCode::PAYLOAD_TOO_LARGE {
        return response;
    }
    let problem = Problem::new(ProblemKind::PayloadTooLarge)
        .with_detail("file request body exceeds the size limit")
        .to_json();
    (
        StatusCode::PAYLOAD_TOO_LARGE,
        [(header::CONTENT_TYPE, "application/problem+json")],
        axum::Json(problem),
    )
        .into_response()
}

/// The park routes' body cap as a route layer (§9.4). The cap is the one
/// axum applies by default, stated here so it is a decision rather than an
/// accident: an approval is read by a person, and megabytes of arguments are
/// not one (file content travels by the `$file` rules, §9.6). An oversize
/// park answers a `payload-too-large` problem that says so, in place of the
/// `Json` extractor's "failed to buffer the request body".
fn tool_approval_body_limit<S>(route: MethodRouter<S>) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    route
        .layer(DefaultBodyLimit::max(
            daimyo_types::tool_policy::TOOL_APPROVAL_BODY_LIMIT,
        ))
        .layer(axum::middleware::map_response(tool_approval_body_problem))
}

async fn tool_approval_body_problem(
    response: axum::response::Response,
) -> axum::response::Response {
    use axum::http::{StatusCode, header};
    use axum::response::IntoResponse;
    if response.status() != StatusCode::PAYLOAD_TOO_LARGE {
        return response;
    }
    let problem = Problem::new(ProblemKind::PayloadTooLarge)
        .with_detail(format!(
            "the tool approval request exceeds {} bytes: a call with arguments this large \
             cannot be parked for approval",
            daimyo_types::tool_policy::TOOL_APPROVAL_BODY_LIMIT
        ))
        .to_json();
    (
        StatusCode::PAYLOAD_TOO_LARGE,
        [(header::CONTENT_TYPE, "application/problem+json")],
        axum::Json(problem),
    )
        .into_response()
}

/// MCP serves its own bearer check (no org in its path) so Open WebUI's
/// OAuth modes work: unauthenticated calls get the RFC 9728 challenge.
fn mcp_routes() -> Routes {
    Routes::new().route(
        "/mcp",
        post(mcp::mcp).layer(DefaultBodyLimit::max(MCP_BODY_LIMIT)),
    )
}

/// `/v1/me/orgs` names no org, so it cannot go through the per-org bearer
/// check: it runs that check itself against every org.
fn me_routes() -> Routes {
    Routes::new().route("/v1/me/orgs", get(me::list_my_orgs))
}

/// The routes outside the authentication layer.
fn public_routes() -> Routes {
    Routes::new()
        .route("/v1/openapi.json", get(openapi::openapi))
        // Webhooks authenticate by shared secret (W5), never by bearer token,
        // so this route stays outside the authentication layer.
        .route(
            "/v1/orgs/{org}/webhooks/{name}",
            post(webhooks::receive_webhook),
        )
        .route(
            "/orgs/{org}/.well-known/openid-configuration",
            get(meta::openid_configuration),
        )
        .route("/orgs/{org}/jwks.json", get(meta::jwks))
        // The org's token endpoint (RFC 8693, §7.6): the subject token in the
        // form body is the credential, so there is no bearer token to check.
        .route("/orgs/{org}/token", post(token::token))
        .route(
            "/.well-known/oauth-protected-resource",
            get(mcp::protected_resource),
        )
        .route("/healthz", get(meta::healthz))
        .route("/readyz", get(meta::readyz))
}

/// Every path the router mounts, in axum syntax (`{*rest}` for wildcards).
pub fn mounted_paths() -> Vec<&'static str> {
    [
        authenticated_routes(std::time::Duration::from_secs(15), sessions::LOG_BACKSTOP),
        mcp_routes(),
        me_routes(),
        public_routes(),
    ]
    .into_iter()
    .flat_map(|routes| routes.paths)
    .collect()
}

/// Builds the HTTP router over `state`.
///
/// The authentication middleware runs before every `/v1` route; the OIDC
/// discovery, JWKS and probe endpoints stay unauthenticated because agents and
/// orchestrators reach them before any token exists, and the org token
/// endpoint because the token it exchanges is its credential. A handler panic is
/// answered with a 500 `internal` problem.
pub fn router(state: ApiState) -> Router {
    router_with_session_ping(
        state,
        std::time::Duration::from_secs(15),
        sessions::LOG_BACKSTOP,
    )
}

/// Builds the API with an injectable session keepalive period for acceptance tests.
#[doc(hidden)]
pub fn router_with_session_ping(
    state: ApiState,
    session_ping: std::time::Duration,
    session_backstop: std::time::Duration,
) -> Router {
    let shared = Arc::new(state);
    let api = authenticated_routes(session_ping, session_backstop)
        .router
        .route_layer(axum::middleware::from_fn_with_state(
            shared.clone(),
            authenticate,
        ));
    let routes = Router::new()
        .merge(api)
        .merge(mcp_routes().router)
        .merge(me_routes().router)
        .merge(public_routes().router)
        .fallback(no_route)
        .with_state(shared);
    catch_panics(routes)
}

/// Answers a request no route matches with a 404 problem, not a bare status.
pub(crate) async fn no_route(
    method: axum::http::Method,
    uri: axum::http::Uri,
) -> axum::response::Response {
    crate::problem_response(
        Problem::new(ProblemKind::NotFound)
            .with_detail(format!("no route for {method} {}", uri.path())),
    )
}

/// Turns a handler panic into a 500 `internal` problem.
pub(crate) fn catch_panics(routes: Router) -> Router {
    routes.layer(CatchPanicLayer::custom(panic_problem))
}

/// Answers a request whose handler panicked with a 500 problem instead of
/// dropping the connection (which a task's sidecar reports as a 502).
fn panic_problem(payload: Box<dyn std::any::Any + Send + 'static>) -> axum::response::Response {
    tracing::error!(
        panic = daimyo_supervise::panic_message(payload.as_ref()),
        "request handler panicked"
    );
    crate::problem_response(
        Problem::new(ProblemKind::Internal).with_detail("the request handler failed"),
    )
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn a_handler_panic_is_a_500_problem() {
        async fn boom() -> &'static str {
            panic!("handler bug")
        }
        let routes = catch_panics(Router::new().route("/boom", get(boom)));
        let response = routes
            .oneshot(Request::get("/boom").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/problem+json"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let problem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(problem["status"], 500);
        assert_eq!(
            problem["type"],
            "https://daimyo.home.shdr.ch/errors/internal"
        );
    }

    /// The OpenAPI document and the router agree in both directions: every
    /// mounted path is documented, and every documented path is mounted. A
    /// path whose handler takes an action suffix in its last segment
    /// (`{id}:cancel`) is documented by the suffixed form.
    #[test]
    fn the_openapi_document_matches_the_mounted_routes() {
        let document = super::openapi::document();
        let documented: Vec<&str> = document.paths.paths.keys().map(String::as_str).collect();
        let mounted: Vec<String> = mounted_paths()
            .into_iter()
            .map(|path| path.replace("{*", "{"))
            .collect();
        let covers = |doc: &str, path: &str| {
            doc == path
                || doc
                    .strip_prefix(path)
                    .is_some_and(|rest| rest.starts_with(':'))
        };
        let missing: Vec<&String> = mounted
            .iter()
            .filter(|path| !documented.iter().any(|doc| covers(doc, path)))
            .collect();
        assert!(
            missing.is_empty(),
            "routes missing from the OpenAPI document: {missing:?}"
        );
        let unmounted: Vec<&&str> = documented
            .iter()
            .filter(|doc| !mounted.iter().any(|path| covers(doc, path)))
            .collect();
        assert!(
            unmounted.is_empty(),
            "documented paths the router does not serve: {unmounted:?}"
        );
    }

    /// Object keys are multi-segment paths (`users/<sub>/<ulid>`), so the
    /// single-object file routes must capture the rest of the path. With a
    /// one-segment `{key}` every real key 404s: get, delete and `:complete`
    /// are all unreachable, which only shows up against a running server.
    #[test]
    fn the_file_key_routes_capture_a_whole_object_key() {
        let paths = mounted_paths();
        assert!(
            paths.contains(&"/v1/orgs/{org}/files/{*key}"),
            "the file key route must be a wildcard: {paths:?}"
        );
        assert!(
            !paths.contains(&"/v1/orgs/{org}/files/{key}"),
            "a one-segment key route cannot match a real object key"
        );
    }

    #[tokio::test]
    async fn an_unmatched_route_is_a_404_problem() {
        let routes: Router = Router::new().fallback(no_route);
        let response = routes
            .oneshot(Request::get("/v1/nope").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/problem+json"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let problem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(problem["status"], 404);
        assert_eq!(problem["detail"], "no route for GET /v1/nope");
    }

    #[test]
    fn cursors_round_trip_and_garbage_is_invalid_input() {
        let cursor = crate::dto::encode_cursor(Some("01JABCDEF".to_owned()));
        assert_ne!(cursor.as_deref(), Some("01JABCDEF"), "cursors are opaque");
        assert_eq!(
            crate::dto::decode_cursor(cursor).unwrap(),
            Some("01JABCDEF".to_owned())
        );
        assert_eq!(crate::dto::decode_cursor(None).unwrap(), None);
        for garbage in ["garbage", "01JABCDEF", "!!", ""] {
            let problem = crate::dto::decode_cursor(Some(garbage.to_owned())).unwrap_err();
            assert_eq!(problem.status(), 422, "{garbage:?}");
        }
    }

    /// Every `in: path` parameter names a `{segment}` of its path template:
    /// query parameters documented as path parameters break generated clients.
    #[test]
    fn every_path_parameter_appears_in_its_path_template() {
        let document = serde_json::to_value(super::openapi::document()).expect("document");
        let mut misplaced = Vec::new();
        for (path, item) in document["paths"].as_object().expect("paths") {
            for (method, operation) in item.as_object().expect("path item") {
                let Some(parameters) = operation.get("parameters").and_then(|p| p.as_array())
                else {
                    continue;
                };
                for parameter in parameters {
                    let name = parameter["name"].as_str().unwrap_or_default();
                    if parameter["in"] == "path" && !path.contains(&format!("{{{name}}}")) {
                        misplaced.push(format!("{method} {path}: {name}"));
                    }
                }
            }
        }
        assert!(
            misplaced.is_empty(),
            "path parameters missing from their path template: {misplaced:?}"
        );
    }

    /// Every operation documents at least one 4xx response whose body is a
    /// problem (§16): a client that reads only the document knows which
    /// failures to expect, and no operation answers a bare status. Every
    /// bearer-protected operation also documents 401 and 403 (H3-01).
    #[test]
    fn every_operation_documents_a_problem_response() {
        const METHODS: &[&str] = &["get", "put", "post", "delete", "patch", "options", "head"];
        let document = serde_json::to_value(super::openapi::document()).expect("document");
        let mut undocumented = Vec::new();
        let mut unauthorized = Vec::new();
        // Self-describing probes take no input and answer no problem: the
        // document describes itself, and the probes answer a status body.
        const WITHOUT_PROBLEMS: &[&str] = &["/v1/openapi.json", "/healthz", "/readyz"];
        // Takes no client input: its only failure is a server fault (a 5xx).
        const SERVER_FAULTS_ONLY: &[&str] = &["/.well-known/oauth-protected-resource"];
        for (path, item) in document["paths"].as_object().expect("paths") {
            if WITHOUT_PROBLEMS.contains(&path.as_str()) {
                continue;
            }
            for (method, operation) in item.as_object().expect("path item") {
                if !METHODS.contains(&method.as_str()) {
                    continue;
                }
                let documented = operation["responses"]
                    .as_object()
                    .into_iter()
                    .flatten()
                    .any(|(status, response)| {
                        let class = if SERVER_FAULTS_ONLY.contains(&path.as_str()) {
                            '5'
                        } else {
                            '4'
                        };
                        status.starts_with(class)
                            && response["content"].as_object().is_some_and(|content| {
                                content.values().any(|media| {
                                    media["schema"]["$ref"] == "#/components/schemas/ProblemDoc"
                                })
                            })
                    });
                if !documented {
                    undocumented.push(format!("{method} {path}"));
                }
                // A bearer-protected operation answers a missing or invalid
                // token with 401 and a refused action with 403 (H3-01).
                let bearer = operation["security"]
                    .as_array()
                    .is_some_and(|requirements| {
                        requirements
                            .iter()
                            .any(|requirement| requirement.get("bearer").is_some())
                    });
                if bearer {
                    for status in ["401", "403"] {
                        if operation["responses"].get(status).is_none() {
                            unauthorized.push(format!("{method} {path}: {status}"));
                        }
                    }
                }
            }
        }
        assert!(
            undocumented.is_empty(),
            "operations without a documented problem response: {undocumented:?}"
        );
        assert!(
            unauthorized.is_empty(),
            "bearer-protected operations without a documented 401 or 403: {unauthorized:?}"
        );
    }

    #[tokio::test]
    async fn tool_approval_park_refuses_an_oversize_body_with_a_problem() {
        use daimyo_types::tool_policy::TOOL_APPROVAL_BODY_LIMIT;
        async fn park(
            crate::extract::Json(body): crate::extract::Json<serde_json::Value>,
        ) -> axum::Json<serde_json::Value> {
            axum::Json(serde_json::json!({ "tool": body["tool"] }))
        }
        let app = Router::new().route(
            "/v1/sessions/{id}/tool-approvals",
            tool_approval_body_limit(post(park)),
        );
        let request = |args: String| {
            Request::post("/v1/sessions/s/tool-approvals")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({ "tool": "device_write_file", "args": { "content": args } })
                        .to_string(),
                ))
                .unwrap()
        };
        let small = app
            .clone()
            .oneshot(request("a".repeat(1024)))
            .await
            .unwrap();
        assert_eq!(small.status(), StatusCode::OK);
        let large = app
            .oneshot(request("a".repeat(TOOL_APPROVAL_BODY_LIMIT)))
            .await
            .unwrap();
        assert_eq!(large.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            large.headers()[header::CONTENT_TYPE],
            "application/problem+json"
        );
        let problem: serde_json::Value =
            serde_json::from_slice(&axum::body::to_bytes(large.into_body(), 4096).await.unwrap())
                .unwrap();
        assert_eq!(problem["status"], 413);
        assert_eq!(
            problem["type"],
            "https://daimyo.home.shdr.ch/errors/payload-too-large"
        );
        let detail = problem["detail"].as_str().unwrap();
        assert!(detail.contains("cannot be parked for approval"), "{detail}");
        assert!(
            detail.contains(&TOOL_APPROVAL_BODY_LIMIT.to_string()),
            "{detail}"
        );
    }

    #[tokio::test]
    async fn file_upload_limit_refuses_large_bodies_and_streams_small_ones() {
        use futures::StreamExt;
        async fn consume(body: Body) -> axum::response::Response {
            use axum::response::IntoResponse;
            let mut stream = body.into_data_stream();
            let mut written = Vec::new();
            while let Some(chunk) = stream.next().await {
                match chunk {
                    Ok(chunk) => written.extend_from_slice(&chunk),
                    Err(_) => {
                        return crate::problem_response(Problem::new(ProblemKind::Unavailable));
                    }
                }
            }
            (StatusCode::OK, written).into_response()
        }
        let app = Router::new().route(
            "/files/{*path}",
            file_body_limit(axum::routing::put(consume), 4),
        );
        let small = app
            .clone()
            .oneshot(
                Request::put("/files/a.txt")
                    .body(Body::from("abcd"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(small.status(), StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(small.into_body(), 16).await.unwrap(),
            "abcd"
        );
        let large = app
            .clone()
            .oneshot(
                Request::put("/files/a.txt")
                    .header(header::CONTENT_LENGTH, "5")
                    .body(Body::from("abcde"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(large.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            large.headers()[header::CONTENT_TYPE],
            "application/problem+json"
        );
        let problem: serde_json::Value =
            serde_json::from_slice(&axum::body::to_bytes(large.into_body(), 4096).await.unwrap())
                .unwrap();
        assert_eq!(problem["status"], 413);
        assert_eq!(
            problem["type"],
            "https://daimyo.home.shdr.ch/errors/payload-too-large"
        );
        assert!(problem["detail"].as_str().unwrap().contains("size limit"));
        let chunked = Body::from_stream(futures::stream::iter([
            Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"abcd")),
            Ok(bytes::Bytes::from_static(b"e")),
        ]));
        let large = app
            .oneshot(Request::put("/files/a.txt").body(chunked).unwrap())
            .await
            .unwrap();
        assert_eq!(large.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}
