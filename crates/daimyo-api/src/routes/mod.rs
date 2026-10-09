//! The axum router and its route table (§14.1).

pub mod a2a_facade;
pub mod agents;
pub mod approvals;
pub mod artifacts;
pub mod attestations;
pub mod datasets;
pub mod mcp;
pub mod meta;
pub mod metrics;
pub mod openapi;
pub mod sandboxes;
pub mod sessions;
pub mod tasks;
pub mod webhooks;
pub mod workflows;
use std::sync::Arc;

use axum::Router;
use axum::routing::{delete, get, post};

use crate::auth::authenticate;
use crate::state::ApiState;

/// Builds the HTTP router over `state`.
///
/// The authentication middleware runs before every `/v1` route; the OIDC
/// discovery, JWKS and probe endpoints stay unauthenticated because agents and
/// orchestrators reach them before any token exists.
pub fn router(state: ApiState) -> Router {
    let shared = Arc::new(state);

    // The inner router carries the state first, so the authentication layer's
    // `State<Arc<ApiState>>` extractor matches the router's state type.
    let api = Router::new()
        .route(
            "/v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/tasks",
            post(tasks::create_task),
        )
        .route("/v1/tasks", get(tasks::list_tasks))
        // The cancel route is `POST /v1/tasks/{id}:cancel`. A path parameter
        // spans a whole segment, so the `:cancel` suffix arrives inside `id`
        // and the handler strips it.
        .route(
            "/v1/tasks/{id}",
            get(tasks::get_task).post(tasks::cancel_task),
        )
        .route("/v1/tasks/{id}/events", get(tasks::task_events))
        .route(
            "/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions",
            post(sessions::create_session),
        )
        .route("/v1/sessions", get(sessions::list_sessions))
        // `:close` and `:upgrade` arrive inside the `{id}` segment; the
        // handlers strip them (same as `/v1/tasks/{id}:cancel`).
        .route(
            "/v1/sessions/{id}",
            get(sessions::get_session).post(sessions::session_action),
        )
        .route("/v1/sessions/{id}/messages", post(sessions::send_message))
        .route("/v1/sessions/{id}/events", get(sessions::session_events))
        .route(
            "/v1/orgs/{org}/projects/{project}/workflows/{workflow}/tasks",
            post(workflows::start_workflow_run),
        )
        // The `:cancel` and `:resolve` suffixes arrive inside the `{id}`
        // segment; the handlers strip them (same as `/v1/tasks/{id}:cancel`).
        .route(
            "/v1/workflow-runs/{id}",
            get(workflows::get_workflow_run).post(workflows::cancel_workflow_run),
        )
        .route(
            "/v1/workflow-runs/{id}/events",
            get(workflows::workflow_run_events),
        )
        .route("/v1/approvals", get(approvals::list_approvals))
        .route("/v1/approvals/{id}", post(approvals::resolve_approval))
        .route(
            "/v1/tasks/{id}/artifacts/{name}",
            get(artifacts::get_artifact).put(artifacts::put_artifact),
        )
        .route("/v1/orgs/{org}/agents", get(agents::list_agents))
        .route("/v1/orgs/{org}/agents/{agent}", get(agents::list_agents))
        .route(
            "/v1/orgs/{org}/datasets/{name}",
            get(datasets::get_dataset).put(datasets::put_dataset),
        )
        .route(
            "/v1/orgs/{org}/attestations",
            post(attestations::create_attestation).get(attestations::list_attestations),
        )
        .route("/v1/orgs/{org}/sandboxes", post(sandboxes::create_sandbox))
        .route("/v1/sandboxes/{id}", get(sandboxes::get_sandbox))
        .route("/v1/sandboxes/{id}", delete(sandboxes::delete_sandbox))
        .route("/v1/sandboxes/{id}/exec", post(sandboxes::exec_sandbox))
        .route(
            "/v1/sandboxes/{id}/files/{*path}",
            get(sandboxes::read_file).put(sandboxes::write_file),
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
        .route_layer(axum::middleware::from_fn_with_state(
            shared.clone(),
            authenticate,
        ));
    // MCP serves its own bearer check (no org in its path) so Open WebUI's
    // OAuth modes work: unauthenticated calls get the RFC 9728 challenge.
    let mcp = Router::new()
        .route("/mcp", post(mcp::mcp))
        .with_state(shared.clone());
    Router::new()
        .merge(api)
        .merge(mcp)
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
        .route(
            "/.well-known/oauth-protected-resource",
            get(mcp::protected_resource),
        )
        .route("/healthz", get(meta::healthz))
        .route("/readyz", get(meta::readyz))
        .route("/metrics", get(metrics::metrics))
        .with_state(shared)
}
