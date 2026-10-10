//! The axum router and its route table (§14.1).

pub mod a2a_facade;
pub mod agents;
pub mod approvals;
pub mod artifacts;
pub mod attestations;
pub mod audit;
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
fn authenticated_routes() -> Routes {
    Routes::new()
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
            "/v1/orgs/{org}/projects/{project}/workflows/{workflow}/runs",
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
        .route("/v1/orgs/{org}/agents/{agent}", get(agents::get_agent))
        .route("/v1/orgs/{org}/datasets", get(datasets::list_datasets))
        .route(
            "/v1/orgs/{org}/datasets/{name}",
            get(datasets::get_dataset).put(datasets::put_dataset),
        )
        .route(
            "/v1/orgs/{org}/attestations",
            post(attestations::create_attestation).get(attestations::list_attestations),
        )
        .route("/v1/orgs/{org}/audit:verify", get(audit::verify_audit))
        .route("/v1/orgs/{org}/sandboxes", post(sandboxes::create_sandbox))
        .route(
            "/v1/sandboxes/{id}",
            get(sandboxes::get_sandbox).delete(sandboxes::delete_sandbox),
        )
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
}

/// MCP serves its own bearer check (no org in its path) so Open WebUI's
/// OAuth modes work: unauthenticated calls get the RFC 9728 challenge.
fn mcp_routes() -> Routes {
    Routes::new().route("/mcp", post(mcp::mcp))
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
        .route(
            "/.well-known/oauth-protected-resource",
            get(mcp::protected_resource),
        )
        .route("/healthz", get(meta::healthz))
        .route("/readyz", get(meta::readyz))
}

/// Every path the router mounts, in axum syntax (`{*rest}` for wildcards).
pub fn mounted_paths() -> Vec<&'static str> {
    [authenticated_routes(), mcp_routes(), public_routes()]
        .into_iter()
        .flat_map(|routes| routes.paths)
        .collect()
}

/// Builds the HTTP router over `state`.
///
/// The authentication middleware runs before every `/v1` route; the OIDC
/// discovery, JWKS and probe endpoints stay unauthenticated because agents and
/// orchestrators reach them before any token exists. A handler panic is
/// answered with a 500 `internal` problem.
pub fn router(state: ApiState) -> Router {
    let shared = Arc::new(state);
    let api = authenticated_routes()
        .router
        .route_layer(axum::middleware::from_fn_with_state(
            shared.clone(),
            authenticate,
        ));
    let routes = Router::new()
        .merge(api)
        .merge(mcp_routes().router)
        .merge(public_routes().router)
        .with_state(shared);
    catch_panics(routes)
}

/// Turns a handler panic into a 500 `internal` problem.
fn catch_panics(routes: Router) -> Router {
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

    /// Every mounted path appears in the OpenAPI document. A path whose
    /// handler takes an action suffix in its last segment (`{id}:cancel`)
    /// counts as documented by the suffixed form.
    #[test]
    fn the_openapi_document_covers_every_mounted_route() {
        let document = super::openapi::document();
        let documented: Vec<&str> = document.paths.paths.keys().map(String::as_str).collect();
        let missing: Vec<String> = mounted_paths()
            .into_iter()
            .map(|path| path.replace("{*", "{"))
            .filter(|path| {
                !documented.iter().any(|doc| {
                    *doc == path
                        || doc
                            .strip_prefix(path.as_str())
                            .is_some_and(|rest| rest.starts_with(':'))
                })
            })
            .collect();
        assert!(
            missing.is_empty(),
            "routes missing from the OpenAPI document: {missing:?}"
        );
    }
}
