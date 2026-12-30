//! The HTTP API: REST routes, SSE event streams and OpenAPI (§14.1).
//!
//! [`router`] builds the axum application. Requests are authenticated by the
//! bearer middleware, which resolves the org from the path or from the task row
//! and verifies the token against the org's issuers; every answer is either
//! JSON or an RFC 9457 problem document (§16).
#![warn(missing_docs)]
// `Problem` is the shared error type of the whole workspace and the engine
// returns it by value too; boxing it is a workspace-wide decision, not one
// this crate should take on its own.
#![allow(clippy::result_large_err)]

mod auth;
pub mod drain;
mod dto;
mod extract;
pub mod git_proxy;
mod health;
mod outcome;
pub mod routes;
mod state;

pub use auth::PRINCIPAL;
pub use daimyo_engine::session::{
    CreateSession, ListSessions, SendMessage, SessionView, Sessions, TurnView,
};
pub use dto::{
    AgentView, CreateTaskRequest, EndpointView, ListTasksQuery, Page, ProblemDoc, RevisionView,
    TaskView,
};
pub use health::{NATS_CHECK_EVERY, NatsHealth};
pub use routes::router;
pub use state::{
    ApiState, BaselineAuthz, McpWebhookConfig, StoreAuthz, StorePolicies, WorkflowSetup,
};
use std::time::Instant;

use axum::extract::Request;
use axum::http::header;
use axum::middleware::Next;
use axum::response::Response;
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;

/// The header carrying the request id.
const REQUEST_ID: &str = "x-request-id";

/// The request id of `headers`: the caller's value, or a fresh ULID.
///
/// The middleware echoes the same value back, so the id the handler records
/// in audit rows matches the id the caller sees on the response.
pub fn request_id(headers: &axum::http::HeaderMap) -> String {
    headers
        .get(REQUEST_ID)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| ulid::Ulid::generate().to_string())
}

/// Assigns a request id, logs the request as JSON and echoes the id back.
///
/// The log line carries the request id, method, path, status and latency, and
/// the org and task (or workflow run) when the route resolved them; never a token or a header
/// value (§15.4).
pub async fn request_context(request: Request, next: Next) -> Response {
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    let request_id = request_id(request.headers());
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    // The server span per request (§15.4): follows the inbound `traceparent`
    // when the caller sent one, so agent calls chain onto the task's root span.
    let span = tracing::info_span!(
        "http.request",
        request_id = %request_id,
        method = %method,
        path = %path,
    );
    if let Some(context) = request
        .headers()
        .get("traceparent")
        .and_then(|value| value.to_str().ok())
        .and_then(parse_traceparent)
    {
        let _ = span.set_parent(context);
    }
    let started = Instant::now();
    use tracing::Instrument;
    let mut response = async move { next.run(request).await }
        .instrument(span)
        .await;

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

/// The OpenTelemetry parent context of an inbound W3C `traceparent`.
fn parse_traceparent(value: &str) -> Option<opentelemetry::Context> {
    use opentelemetry::propagation::Extractor;
    struct Headers<'a> {
        value: &'a str,
    }
    impl Extractor for Headers<'_> {
        fn get(&self, key: &str) -> Option<&str> {
            (key == "traceparent").then_some(self.value)
        }
        fn keys(&self) -> Vec<&str> {
            vec!["traceparent"]
        }
    }
    let propagator = opentelemetry_sdk::propagation::TraceContextPropagator::new();
    use opentelemetry::propagation::TextMapPropagator;
    Some(propagator.extract(&Headers { value }))
}
/// Renders a [`Problem`] as `application/problem+json` (§16).
///
/// The engine returns `Problem` directly, so this is the single place the
/// status, content type, body and `Retry-After` are decided: a 429 always
/// carries the header, and so does a 503 that names its wait (`unavailable`
/// with `retry_after`, §16 — e.g. the session file routes' pod wait, §11a.5).
pub fn problem_response(problem: Problem) -> Response {
    use axum::response::IntoResponse;

    let status = axum::http::StatusCode::from_u16(problem.status())
        .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR);
    let body = problem.to_json();
    let mut response = (
        status,
        [(header::CONTENT_TYPE, "application/problem+json")],
        axum::Json(body),
    )
        .into_response();
    if status == axum::http::StatusCode::TOO_MANY_REQUESTS
        || (status == axum::http::StatusCode::SERVICE_UNAVAILABLE
            && problem.extra.contains_key("retry_after"))
    {
        response
            .headers_mut()
            .insert(axum::http::header::RETRY_AFTER, retry_after_value(&problem));
    }
    response
}

/// A `text/event-stream` response over `body` (§14.1): the one place SSE
/// headers are decided. `Cache-Control: no-cache` keeps proxies from
/// buffering the stream. No `Connection` header: it is hop-by-hop, HTTP/2
/// forbids it (RFC 9113 §8.2.2, a client may treat the response as
/// malformed), and HTTP/1.1 keeps connections open by default.
pub fn sse_response(body: axum::body::Body) -> Response {
    Response::builder()
        .status(axum::http::StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(body)
        .expect("static response builds")
}

/// Formats one CloudEvent SSE frame with `id`, `event`, and JSON `data`.
pub(crate) fn sse_cloud_event(
    sequence: impl std::fmt::Display,
    event: &daimyo_types::events::CloudEvent,
) -> String {
    format!(
        "id: {sequence}\nevent: {}\ndata: {}\n\n",
        event.r#type,
        serde_json::to_string(event).unwrap_or_else(|_| "{}".to_owned())
    )
}

/// Formats an SSE comment line, used for keep-alives and stream notices.
pub(crate) fn sse_comment(text: &str) -> String {
    format!(": {text}\n\n")
}

/// The wait a 429 or a naming 503 tells the caller to observe: the problem's
/// `retry_after` member in seconds (§16), or [`DEFAULT_RETRY_AFTER_SECS`]
/// when the problem names none. The header and the body carry the same
/// number.
fn retry_after_value(problem: &Problem) -> axum::http::HeaderValue {
    let secs = problem
        .extra
        .get("retry_after")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(DEFAULT_RETRY_AFTER_SECS);
    axum::http::HeaderValue::from_str(&secs.to_string())
        .unwrap_or(axum::http::HeaderValue::from_static("30"))
}

/// The `Retry-After` wait for a quota that does not say how long (RFC 9110
/// §10.2.3). The sandbox and engine quotas all name theirs; this is the floor.
const DEFAULT_RETRY_AFTER_SECS: u64 = 30;

/// Builds the router with the request-context middleware applied.
///
/// This is the entry point the server binary wires into its listener.
pub fn router_with_logging(state: ApiState) -> axum::Router {
    axum::Router::new()
        .merge(router(state))
        .layer(axum::middleware::from_fn(request_context))
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::problem::ProblemKind;
    use serde_json::json;

    /// Every SSE route answers through `sse_response`; HTTP/2 forbids the
    /// hop-by-hop `Connection` header, so it must never appear.
    #[test]
    fn sse_responses_carry_no_connection_header() {
        let response = sse_response(axum::body::Body::empty());
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/event-stream"
        );
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-cache");
        assert!(!response.headers().contains_key(header::CONNECTION));
    }

    #[test]
    fn a_429_carries_the_problems_retry_after_as_a_header() {
        let quota = Problem::new(ProblemKind::QuotaExceeded).with_extra("retry_after", json!(12));
        let response = problem_response(quota);
        assert_eq!(response.status(), axum::http::StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()[header::RETRY_AFTER], "12");
    }

    #[test]
    fn a_503_that_names_its_wait_carries_retry_after() {
        let unavailable = Problem::new(ProblemKind::Unavailable)
            .with_detail("the session's live pod is not reachable")
            .with_extra("retry_after", json!(1));
        let response = problem_response(unavailable);
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(response.headers()[header::RETRY_AFTER], "1");
    }

    #[test]
    fn a_503_without_a_named_wait_carries_no_retry_after() {
        let response = problem_response(Problem::new(ProblemKind::Unavailable));
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(response.headers().get(header::RETRY_AFTER).is_none());
    }

    #[test]
    fn a_429_without_a_named_wait_still_says_when_to_retry() {
        let response = problem_response(Problem::new(ProblemKind::QuotaExceeded));
        assert_eq!(response.headers()[header::RETRY_AFTER], "30");
    }

    #[test]
    fn a_conflict_never_carries_retry_after() {
        let conflict = Problem::new(ProblemKind::Conflict).with_extra("retry_after", json!(5));
        let response = problem_response(conflict);
        assert!(response.headers().get(header::RETRY_AFTER).is_none());
    }
}
