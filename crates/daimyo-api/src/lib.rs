//! The HTTP API: REST routes, SSE event streams and OpenAPI (§14.1).
//!
//! [`router`] builds the axum application. Requests are authenticated by the
//! bearer middleware, which resolves the org from the path or from the run row
//! and verifies the token against the org's issuers; every answer is either
//! JSON or an RFC 9457 problem document (§16).
#![warn(missing_docs)]
// `Problem` is the shared error type of the whole workspace and the engine
// returns it by value too; boxing it is a workspace-wide decision, not one
// this crate should take on its own.
#![allow(clippy::result_large_err)]

mod auth;
mod dto;
mod routes;
mod state;

pub use auth::PRINCIPAL;
pub use dto::{
    AgentView, CreateRunRequest, EndpointView, ListRunsQuery, Page, ProblemDoc, RevisionView,
    RunView,
};
pub use routes::router;
pub use state::{ApiState, BaselineAuthz};

use std::sync::Arc;
use std::time::Instant;

use axum::extract::Request;
use axum::http::header;
use axum::middleware::Next;
use axum::response::Response;
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;

/// The header carrying the request id.
const REQUEST_ID: &str = "x-request-id";

/// Assigns a request id, logs the request as JSON and echoes the id back.
///
/// The log line carries the request id, method, path, status and latency, and
/// the org and run when the route resolved them; never a token or a header
/// value (§15.4).
pub async fn request_context(request: Request, next: Next) -> Response {
    let request_id = request
        .headers()
        .get(REQUEST_ID)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
        .unwrap_or_else(|| ulid::Ulid::generate().to_string());
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let started = Instant::now();

    let mut response = next.run(request).await;

    let status = response.status().as_u16();
    let elapsed = started.elapsed();
    if let Ok(value) = header::HeaderValue::from_str(&request_id) {
        response.headers_mut().insert(REQUEST_ID, value);
    }
    let principal = response
        .extensions()
        .get::<Principal>()
        .map(Principal::org)
        .cloned();
    tracing::info!(
        request_id = %request_id,
        method = %method,
        path = %path,
        status,
        latency_ms = elapsed.as_millis() as u64,
        org = principal.as_ref().map(ToString::to_string),
        "http request"
    );
    response
}

/// Renders a [`Problem`] as `application/problem+json` (§16).
///
/// The engine returns `Problem` directly, so this is the single place the
/// status, content type and body are decided.
pub fn problem_response(problem: Problem) -> Response {
    use axum::response::IntoResponse;

    let status = axum::http::StatusCode::from_u16(problem.status())
        .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR);
    let body = problem.to_json();
    (
        status,
        [(header::CONTENT_TYPE, "application/problem+json")],
        axum::Json(body),
    )
        .into_response()
}

/// Builds the router with the request-context middleware applied.
///
/// This is the entry point the server binary wires into its listener.
pub fn router_with_logging(state: ApiState) -> axum::Router {
    axum::Router::new()
        .merge(router(state))
        .layer(axum::middleware::from_fn(request_context))
}

/// Keeps the shared-state alias in scope for the middleware signatures above.
#[allow(dead_code)]
type SharedState = Arc<ApiState>;
