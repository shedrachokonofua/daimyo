//! Reverse proxy: strip the client's `Authorization`, inject the grant's, stream the body.
//!
//! M2 adds `git` (port [`ports::GIT`](daimyo_types::contract::ports::GIT), path-restricted) and
//! `http` (port [`ports::HTTP`](daimyo_types::contract::ports::HTTP), named path prefixes) as new
//! modules beside this one; both reuse [`forward`].

use std::time::Instant;

use bytes::Bytes;
use http::{Request, Response, StatusCode, header};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;

use crate::config::{Listener, ProxyRoute};

/// Shared upstream client. Cheap to clone; the connection pool is reused.
pub type ProxyClient = Client<HttpConnector, Incoming>;

/// Builds the upstream client used by every proxy listener.
pub fn client() -> ProxyClient {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

/// Forwards `request` through the first route of `listener` whose rule accepts it.
///
/// A request no rule accepts, or that a rule rejects, gets a bare 403; the body
/// carries no grant material (§9.2).
pub async fn dispatch(
    listener: &Listener,
    client: &ProxyClient,
    request: Request<Incoming>,
) -> Response<ProxyBody> {
    let path = request
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_owned())
        .unwrap_or_else(|| "/".to_owned());
    for route in &listener.routes {
        if let Some(target) = route.rule.target(&path) {
            return forward(route, &target, client, request).await;
        }
    }
    problem(StatusCode::FORBIDDEN, "forbidden")
}

/// Forwards `request` to `route`'s upstream at `target`, injecting the credential.
///
/// The inbound `Authorization` header is removed before the grant's is set, so a
/// client can never override or observe the credential. Request and response
/// bodies are streamed as frames and never buffered.
pub async fn forward(
    route: &ProxyRoute,
    target: &str,
    client: &ProxyClient,
    request: Request<Incoming>,
) -> Response<ProxyBody> {
    let method = request.method().clone();
    let started = Instant::now();

    let upstream_uri = match join_upstream(&route.upstream, target) {
        Ok(uri) => uri,
        Err(error) => {
            record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
            tracing::debug!(error = %error, "rejecting request with an unjoinable target");
            return problem(StatusCode::BAD_GATEWAY, "bad gateway");
        }
    };

    let (mut parts, body) = request.into_parts();
    parts.headers.remove(header::AUTHORIZATION);
    parts.headers.remove(header::HOST);
    route.credential.apply(&mut parts.headers);
    let mut upstream = Request::from_parts(parts, body);
    *upstream.uri_mut() = upstream_uri;

    match client.request(upstream).await {
        Ok(response) => {
            let status = response.status();
            let bytes = response.body().size_hint().lower();
            record(&method, target, status, bytes, started);
            response.map(ProxyBody::upstream)
        }
        Err(error) => {
            record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
            tracing::debug!(error = %error, "upstream request failed");
            problem(StatusCode::BAD_GATEWAY, "bad gateway")
        }
    }
}

/// A response body that streams upstream frames, or a small synthesized error body.
pub struct ProxyBody {
    inner: ProxyBodyInner,
}

enum ProxyBodyInner {
    Upstream(Incoming),
    Once(Option<Frame<Bytes>>),
}

impl ProxyBody {
    /// Streams an upstream response body without buffering it.
    fn upstream(body: Incoming) -> Self {
        Self {
            inner: ProxyBodyInner::Upstream(body),
        }
    }

    /// A body holding exactly one data frame.
    fn once(bytes: Bytes) -> Self {
        Self {
            inner: ProxyBodyInner::Once(Some(Frame::data(bytes))),
        }
    }
}

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match &mut self.inner {
            ProxyBodyInner::Upstream(body) => std::pin::Pin::new(body)
                .poll_frame(cx)
                .map_err(|error| error.into()),
            ProxyBodyInner::Once(frame) => std::task::Poll::Ready(frame.take().map(Ok)),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.inner {
            ProxyBodyInner::Upstream(body) => body.size_hint(),
            ProxyBodyInner::Once(Some(frame)) => {
                SizeHint::with_exact(frame.data_ref().map(|b| b.len()).unwrap_or(0) as u64)
            }
            ProxyBodyInner::Once(None) => SizeHint::with_exact(0),
        }
    }
}

/// Joins an upstream base URI with the request's path and query.
///
/// The request path is appended to the upstream's directory: an upstream of
/// `http://gw/v1` and a request for `/chat/completions` yield
/// `http://gw/v1/chat/completions`.
pub fn join_upstream(
    base: &http::Uri,
    path_and_query: &str,
) -> Result<http::Uri, http::uri::InvalidUri> {
    let (path, query) = match path_and_query.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (path_and_query, None),
    };
    let mut joined = base.path().trim_end_matches('/').to_owned();
    if !path.starts_with('/') {
        joined.push('/');
    }
    joined.push_str(path);
    if joined.is_empty() {
        joined.push('/');
    }
    let mut parts = base.clone().into_parts();
    let path_and_query = match query {
        Some(query) => format!("{joined}?{query}"),
        None => joined,
    };
    parts.path_and_query = Some(path_and_query.parse()?);
    Ok(http::Uri::from_parts(parts).expect("parts came from a valid URI"))
}

/// Emits the one span recorded per proxied request: method, path, status, bytes, latency.
///
/// Header values are never fields of this span.
fn record(method: &http::Method, path: &str, status: StatusCode, bytes: u64, started: Instant) {
    let latency_ms = started.elapsed().as_secs_f64() * 1_000.0;
    tracing::info_span!("proxy", %method, path, status = status.as_u16(), bytes, latency_ms)
        .in_scope(|| tracing::info!("proxied"));
}

/// A small plaintext error response; its body carries no grant material.
fn problem(status: StatusCode, message: &'static str) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(ProxyBody::once(Bytes::from_static(message.as_bytes())))
        .expect("static response is valid")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_a_based_path_and_keeps_the_query() {
        let base: http::Uri = "http://litellm.internal:4000/v1".parse().unwrap();
        let joined = join_upstream(&base, "/chat/completions?stream=true").unwrap();
        assert_eq!(
            joined,
            "http://litellm.internal:4000/v1/chat/completions?stream=true"
        );
    }

    #[test]
    fn joins_a_root_upstream_without_doubling_the_slash() {
        let base: http::Uri = "http://daimyo.internal:8080".parse().unwrap();
        assert_eq!(
            join_upstream(&base, "/v1/runs").unwrap(),
            "http://daimyo.internal:8080/v1/runs"
        );
    }

    #[test]
    fn joins_a_trailing_slash_upstream() {
        let base: http::Uri = "http://gw.internal/v1/".parse().unwrap();
        assert_eq!(
            join_upstream(&base, "/chat").unwrap(),
            "http://gw.internal/v1/chat"
        );
    }
}
