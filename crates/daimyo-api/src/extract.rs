//! Extractors whose rejections are RFC 9457 problems (§16).
//!
//! axum's own `Json`, `Query`, `Path` and `Bytes` reject with `text/plain`
//! bodies. These wrappers run the same extraction and turn every rejection
//! into `application/problem+json`, so a malformed body, a missing field, a
//! wrong content type, an oversize body or a bad query parameter answers like
//! every other API error. The routes use them in place of axum's.

use axum::extract::rejection::{BytesRejection, JsonRejection, PathRejection, QueryRejection};
use axum::extract::{FromRequest, FromRequestParts, Request};
use axum::http::request::Parts;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use daimyo_types::problem::{Problem, ProblemKind};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;

/// A JSON request body, or a JSON response; see [`axum::Json`].
#[derive(Debug, Clone, Copy, Default)]
pub struct Json<T>(pub T);

impl<T, S> FromRequest<S> for Json<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        match axum::Json::<T>::from_request(req, state).await {
            Ok(axum::Json(value)) => Ok(Self(value)),
            Err(rejection) => Err(json_rejection(&rejection)),
        }
    }
}

impl<T: Serialize> IntoResponse for Json<T> {
    fn into_response(self) -> Response {
        axum::Json(self.0).into_response()
    }
}

/// Query parameters; see [`axum::extract::Query`].
#[derive(Debug, Clone, Copy, Default)]
pub struct Query<T>(pub T);

impl<T, S> FromRequestParts<S> for Query<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match axum::extract::Query::<T>::from_request_parts(parts, state).await {
            Ok(axum::extract::Query(value)) => Ok(Self(value)),
            Err(rejection) => Err(query_rejection(&rejection)),
        }
    }
}

/// Path parameters; see [`axum::extract::Path`].
#[derive(Debug, Clone, Copy, Default)]
pub struct Path<T>(pub T);

impl<T, S> FromRequestParts<S> for Path<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match axum::extract::Path::<T>::from_request_parts(parts, state).await {
            Ok(axum::extract::Path(value)) => Ok(Self(value)),
            Err(rejection) => Err(path_rejection(&rejection)),
        }
    }
}

/// The raw request body; see [`axum::body::Bytes`].
#[derive(Debug, Clone, Default)]
pub struct Bytes(pub bytes::Bytes);

impl<S> FromRequest<S> for Bytes
where
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        match bytes::Bytes::from_request(req, state).await {
            Ok(body) => Ok(Self(body)),
            Err(rejection) => Err(bytes_rejection(&rejection)),
        }
    }
}

/// A body rejection: malformed JSON (400), a missing or mistyped field (422),
/// a non-JSON content type (415) or a body over the limit (413).
fn json_rejection(rejection: &JsonRejection) -> Response {
    invalid(rejection.status(), "body", rejection.body_text())
}

/// A query string that does not deserialize (400).
fn query_rejection(rejection: &QueryRejection) -> Response {
    invalid(rejection.status(), "query", rejection.body_text())
}

/// A body that cannot be read, e.g. one over the limit (413).
fn bytes_rejection(rejection: &BytesRejection) -> Response {
    invalid(rejection.status(), "body", rejection.body_text())
}

/// A path segment that does not parse names no resource: 404, the same answer
/// as an id that parses but does not exist. A rejection the route itself
/// caused (a parameter the route does not declare) is a server fault.
fn path_rejection(rejection: &PathRejection) -> Response {
    let status = rejection.status();
    if status.is_client_error() {
        return crate::problem_response(
            Problem::new(ProblemKind::NotFound).with_detail(rejection.body_text()),
        );
    }
    tracing::error!(error = %rejection.body_text(), "a route's path parameters do not match its handler");
    render(
        status,
        Problem::new(ProblemKind::Unavailable).with_detail("the route is misconfigured"),
    )
}

/// An `invalid-input` problem carrying axum's status and message.
///
/// The status stays the one HTTP prescribes for the rejection (400, 413, 415
/// or 422); the type is §16's `invalid-input`, and `errors` says which part of
/// the request failed.
fn invalid(status: StatusCode, location: &str, message: String) -> Response {
    render(
        status,
        Problem::new(ProblemKind::InvalidInput)
            .with_detail(message.clone())
            .with_extra("errors", json!([{ "in": location, "message": message }])),
    )
}

/// Renders `problem` as `application/problem+json` at `status`, keeping the
/// body's `status` member equal to the response status (RFC 9457 §3.1.2).
fn render(status: StatusCode, problem: Problem) -> Response {
    let mut body = problem.to_json();
    body["status"] = json!(status.as_u16());
    (
        status,
        [(header::CONTENT_TYPE, "application/problem+json")],
        axum::Json(body),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::Body;
    use axum::routing::{get, post};
    use http_body_util::BodyExt;
    use serde_json::Value;
    use tower::ServiceExt;

    #[derive(serde::Deserialize)]
    struct Input {
        #[allow(dead_code)]
        input: Value,
    }

    #[derive(serde::Deserialize)]
    struct After {
        #[allow(dead_code)]
        after: Option<i64>,
    }

    fn app() -> Router {
        Router::new()
            .route("/json", post(|Json(_): Json<Input>| async { "ok" }))
            .route("/bytes", post(|Bytes(_): Bytes| async { "ok" }))
            .route("/query", get(|Query(_): Query<After>| async { "ok" }))
            .route("/path/{id}", get(|Path(_): Path<i64>| async { "ok" }))
    }

    async fn call(request: axum::http::Request<Body>) -> (StatusCode, Option<String>, Value) {
        let response = app().oneshot(request).await.expect("the router answers");
        let status = response.status();
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("the body is collected")
            .to_bytes();
        let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, content_type, body)
    }

    fn post_json(
        uri: &str,
        content_type: &str,
        body: impl Into<Body>,
    ) -> axum::http::Request<Body> {
        axum::http::Request::builder()
            .method("POST")
            .uri(uri)
            .header(header::CONTENT_TYPE, content_type)
            .body(body.into())
            .unwrap()
    }

    fn get_request(uri: &str) -> axum::http::Request<Body> {
        axum::http::Request::builder()
            .uri(uri)
            .body(Body::empty())
            .unwrap()
    }

    /// Asserts a problem+json answer with `status` and the §16 type `slug`.
    fn assert_problem(
        (status, content_type, body): (StatusCode, Option<String>, Value),
        expected: StatusCode,
        slug: &str,
    ) {
        assert_eq!(status, expected, "status, body {body}");
        assert_eq!(content_type.as_deref(), Some("application/problem+json"));
        assert_eq!(
            body["type"],
            format!("https://daimyo.home.shdr.ch/errors/{slug}"),
            "type, body {body}"
        );
        assert_eq!(
            body["status"],
            expected.as_u16(),
            "the status member matches"
        );
        assert!(
            body["detail"]
                .as_str()
                .is_some_and(|detail| !detail.is_empty()),
            "the problem says what failed: {body}"
        );
    }

    #[tokio::test]
    async fn a_missing_field_is_invalid_input() {
        let answer = call(post_json("/json", "application/json", "{}")).await;
        assert_eq!(answer.2["errors"][0]["in"], "body");
        assert_problem(answer, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input");
    }

    #[tokio::test]
    async fn malformed_json_is_invalid_input() {
        let answer = call(post_json("/json", "application/json", "not json")).await;
        assert_problem(answer, StatusCode::BAD_REQUEST, "invalid-input");
    }

    #[tokio::test]
    async fn a_wrong_content_type_is_unsupported() {
        let answer = call(post_json("/json", "text/plain", r#"{"input":{}}"#)).await;
        assert_problem(answer, StatusCode::UNSUPPORTED_MEDIA_TYPE, "invalid-input");
    }

    #[tokio::test]
    async fn an_oversize_json_body_is_too_large() {
        let body = format!(r#"{{"input":"{}"}}"#, "x".repeat(3 * 1024 * 1024));
        let answer = call(post_json("/json", "application/json", body)).await;
        assert_problem(answer, StatusCode::PAYLOAD_TOO_LARGE, "invalid-input");
    }

    #[tokio::test]
    async fn an_oversize_raw_body_is_too_large() {
        let body = vec![b'x'; 3 * 1024 * 1024];
        let answer = call(post_json("/bytes", "application/octet-stream", body)).await;
        assert_problem(answer, StatusCode::PAYLOAD_TOO_LARGE, "invalid-input");
    }

    #[tokio::test]
    async fn a_bad_query_parameter_is_invalid_input() {
        let answer = call(get_request("/query?after=abc")).await;
        assert_eq!(answer.2["errors"][0]["in"], "query");
        assert_problem(answer, StatusCode::BAD_REQUEST, "invalid-input");
    }

    #[tokio::test]
    async fn an_unparsable_path_segment_is_not_found() {
        let answer = call(get_request("/path/abc")).await;
        assert_problem(answer, StatusCode::NOT_FOUND, "not-found");
    }
}
