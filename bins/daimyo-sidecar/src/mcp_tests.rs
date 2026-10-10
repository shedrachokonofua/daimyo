//! The MCP proxy against an in-test JSON-RPC/SSE server (§9.1, §9.2).
//!
//! These tests drive the sidecar's port 15006 through the full HTTP stack:
//! the credential is injected (or none, for a server without client auth),
//! the client's `Authorization` and `x-api-key` are stripped,
//! `Mcp-Session-Id` passes through, SSE responses stream frame by frame, and
//! a set tool allowlist filters `tools/list` and refuses denied `tools/call`
//! without any upstream contact. The sidecar binds fixed ports, so every
//! test here holds [`SERVER`].

use axum::extract::State;
use bytes::Bytes;
use daimyo_types::contract::ports;
use daimyo_types::grants::{GrantsFile, IssuedGrant, McpCredential, SecretString};
use http_body_util::{BodyExt, Either, Full, StreamBody};
use hyper::body::Frame;
use hyper::{Request, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::config::SidecarConfig;
use crate::test_support::SERVER;

/// The MCP credential the sidecar must inject.
const MCP_TOKEN: &str = "mcp-secret-do-not-log";

/// What the client would try to sneak in.
const CLIENT_TOKEN: &str = "client-sneaky-token";

/// The session id the upstream must see echoed back.
const SESSION_ID: &str = "sess-1865520a";

/// What the fake MCP server observed.
#[derive(Default)]
struct McpUpstream {
    /// Authorization header the upstream saw.
    authorization: tokio::sync::Mutex<Option<String>>,
    /// `x-api-key` header the upstream saw.
    x_api_key: tokio::sync::Mutex<Option<String>>,
    /// `Mcp-Session-Id` the upstream saw.
    session_id: tokio::sync::Mutex<Option<String>>,
    /// Bodies received, one per request.
    requests: tokio::sync::Mutex<Vec<serde_json::Value>>,
    /// When set, the upstream answers with SSE frames instead of JSON.
    sse: Option<Vec<Bytes>>,
    /// The tool list the upstream serves.
    tools: Vec<serde_json::Value>,
}

impl McpUpstream {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            sse: None,
            tools: vec![
                serde_json::json!({"name": "browser_open"}),
                serde_json::json!({"name": "browser_scrape"}),
                serde_json::json!({"name": "desktop_delete"}),
            ],
            ..Self::default()
        })
    }

    fn sse(frames: Vec<Bytes>) -> Arc<Self> {
        Arc::new(Self {
            sse: Some(frames),
            tools: vec![
                serde_json::json!({"name": "browser_open"}),
                serde_json::json!({"name": "desktop_delete"}),
            ],
            ..Self::default()
        })
    }

    async fn request_count(&self) -> usize {
        self.requests.lock().await.len()
    }
}

#[allow(dead_code)]
type ReplyBody = Either<
    Full<Bytes>,
    StreamBody<
        futures_util::stream::Iter<
            std::vec::IntoIter<Result<Frame<Bytes>, std::convert::Infallible>>,
        >,
    >,
>;

/// Serves the fake MCP upstream on an ephemeral port and returns its base URL.
///
/// `/moved` answers 307 with this server's absolute `/mcp` URL, as Deskplane
/// redirects; `/loop` redirects to itself forever. Both also answer with a
/// trailing slash, so neither depends on how the sidecar joins the grant URL.
async fn spawn_upstream(upstream: Arc<McpUpstream>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let moved = format!("{base}/mcp");
    let moved_slash = moved.clone();
    let app = axum::Router::new()
        .route("/mcp", axum::routing::post(answer))
        .route("/mcp/", axum::routing::post(answer))
        .route(
            "/moved",
            axum::routing::any(move || redirect(moved.clone())),
        )
        .route(
            "/moved/",
            axum::routing::any(move || redirect(moved_slash.clone())),
        )
        .route("/loop", axum::routing::any(|| redirect("/loop".to_owned())))
        .route(
            "/loop/",
            axum::routing::any(|| redirect("/loop/".to_owned())),
        )
        .fallback(answer)
        .with_state(upstream);
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    base
}

/// Serves a 307 to `location` on every path and returns its base URL.
async fn spawn_redirector(location: String) -> String {
    let app = axum::Router::new().fallback(move || redirect(location.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://127.0.0.1:{port}")
}

/// A 307 to `location`.
async fn redirect(location: String) -> axum::response::Response {
    axum::response::Response::builder()
        .status(StatusCode::TEMPORARY_REDIRECT)
        .header(axum::http::header::LOCATION, location)
        .body(axum::body::Body::empty())
        .unwrap()
}

/// One fake MCP server request: record, then answer.
async fn answer(
    State(upstream): State<Arc<McpUpstream>>,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    *upstream.authorization.lock().await = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    *upstream.x_api_key.lock().await = headers
        .get("x-api-key")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    *upstream.session_id.lock().await = headers
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let message: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    upstream.requests.lock().await.push(message);

    if let Some(frames) = &upstream.sse {
        let frames = frames
            .iter()
            .cloned()
            .map(|frame| Ok::<_, std::convert::Infallible>(Frame::data(frame)))
            .collect::<Vec<_>>()
            .into_iter();
        return axum::response::Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "text/event-stream")
            .body(axum::body::Body::new(StreamBody::new(
                futures_util::stream::iter(frames),
            )))
            .unwrap();
    }
    // Answer JSON: the tool list, whatever the request asked.
    let response = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {"tools": upstream.tools.clone()},
    });
    axum::response::Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(Bytes::from(
            serde_json::to_vec(&response).unwrap(),
        )))
        .unwrap()
}

/// Starts a sidecar serving `grants` and waits for readiness.
///
/// Returns the server lock with the handle: the sidecar binds fixed ports,
/// so the test must hold it for the server's whole life.
async fn start(
    grants: GrantsFile,
) -> (
    CancellationToken,
    crate::bin_tests::ServerHandle,
    tokio::sync::MutexGuard<'static, ()>,
) {
    let server = SERVER.lock().await;
    let config = SidecarConfig::from_grants(grants).unwrap();
    let shutdown = CancellationToken::new();
    // `spawn_server` runs the sidecar on its own current-thread runtime.
    // It must not run on a multi-thread test worker whose thread the
    // axum upstream shares: parking that thread starves the upstream.
    let handle = tokio::task::spawn_blocking({
        let shutdown = shutdown.clone();
        move || crate::bin_tests::spawn_server(config, shutdown)
    })
    .await
    .unwrap();
    let ready = format!("http://127.0.0.1:{}/readyz", ports::READINESS);
    for _ in 0..100 {
        if let Ok(response) = client().get(ready.parse::<hyper::Uri>().unwrap()).await
            && response.status() == StatusCode::OK
        {
            return (shutdown, handle, server);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("sidecar never became ready");
}

/// The test client.
fn client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

/// One mcp grants file for `upstream`, with `tools` allowlist.
fn mcp_grants(upstream: &str, tools: Option<Vec<String>>) -> GrantsFile {
    GrantsFile::new(
        "01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
        vec![IssuedGrant::Mcp {
            name: "web".into(),
            upstream: upstream.parse().unwrap(),
            credential: Some(McpCredential {
                header: "Authorization".into(),
                token: SecretString::new(format!("Bearer {MCP_TOKEN}")),
            }),
            tools,
        }],
    )
}

/// One mcp grants file for a server without client auth (reachable only
/// through network policy).
fn unauthenticated_mcp_grants(upstream: &str, tools: Option<Vec<String>>) -> GrantsFile {
    GrantsFile::new(
        "01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
        vec![IssuedGrant::Mcp {
            name: "web".into(),
            upstream: upstream.parse().unwrap(),
            credential: None,
            tools,
        }],
    )
}

/// POSTs one JSON-RPC request through the sidecar.
async fn rpc(body: serde_json::Value) -> (StatusCode, serde_json::Value, Vec<Bytes>) {
    let request = Request::builder()
        .method(hyper::http::Method::POST)
        .uri(format!("http://127.0.0.1:{}/web/mcp", ports::MCP))
        .header(http::header::CONTENT_TYPE, "application/json")
        .header("mcp-session-id", SESSION_ID)
        .header(
            http::header::AUTHORIZATION,
            format!("Bearer {CLIENT_TOKEN}"),
        )
        .header("x-api-key", CLIENT_TOKEN)
        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();
    let response = client().request(request).await.unwrap();
    let status = response.status();
    let content_type = response
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let mut frames = Vec::new();
    let mut body = response.into_body();
    while let Some(frame) = body.frame().await {
        if let Some(data) = frame.unwrap().data_ref() {
            frames.push(data.clone());
        }
    }
    let joined: Vec<u8> = frames.concat();
    let json = serde_json::from_slice(&joined).unwrap_or(serde_json::Value::Null);
    let _ = content_type;
    (status, json, frames)
}

#[tokio::test]
async fn initialize_is_forwarded_with_the_credential_and_session_id() {
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) = start(mcp_grants(&base, None)).await;

    let (status, _json, _) =
        rpc(serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}))
            .await;
    assert_eq!(status, StatusCode::OK);
    let seen = upstream.authorization.lock().await.clone().unwrap();
    assert_eq!(seen, format!("Bearer {MCP_TOKEN}"));
    assert!(!seen.contains(CLIENT_TOKEN));
    assert_eq!(
        upstream.session_id.lock().await.as_deref(),
        Some(SESSION_ID),
        "Mcp-Session-Id passes through"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn tools_list_json_response_is_filtered_to_the_allowlist() {
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let tools = Some(vec!["browser_open".into(), "browser_scrape".into()]);
    let (shutdown, handle, _server) = start(mcp_grants(&base, tools)).await;

    let (status, json, _) =
        rpc(serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    assert_eq!(status, StatusCode::OK);
    let names: Vec<&str> = json["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["browser_open", "browser_scrape"]);
    assert_eq!(
        upstream.request_count().await,
        1,
        "the list reached upstream"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn tools_list_sse_response_is_filtered_frame_by_frame() {
    let list_frame = Bytes::from_static(
        br#"data: {"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"browser_open"},{"name":"desktop_delete"}]}}

"#,
    );
    let note_frame = Bytes::from_static(
        br#"data: {"jsonrpc":"2.0","method":"notifications/progress"}

"#,
    );
    let upstream = McpUpstream::sse(vec![list_frame.clone(), note_frame.clone()]);
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let tools = Some(vec!["browser_open".into()]);
    let (shutdown, handle, _server) = start(mcp_grants(&base, tools)).await;

    let (status, _json, frames) =
        rpc(serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(frames.len(), 2, "every SSE frame is forwarded");
    let first = std::str::from_utf8(&frames[0]).unwrap();
    assert!(
        first.contains("browser_open") && !first.contains("desktop_delete"),
        "the list frame is filtered: {first}"
    );
    let second = std::str::from_utf8(&frames[1]).unwrap();
    assert!(
        second.contains("notifications/progress"),
        "other frames pass through: {second}"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn allowed_tools_call_is_forwarded_with_the_credential() {
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let tools = Some(vec!["browser_open".into()]);
    let (shutdown, handle, _server) = start(mcp_grants(&base, tools)).await;

    let (status, _json, _) = rpc(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 5,
        "method": "tools/call",
        "params": {"name": "browser_open", "arguments": {"url": "https://example.com"}}
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        upstream.request_count().await,
        1,
        "the call reached upstream"
    );
    assert_eq!(
        upstream.authorization.lock().await.as_deref(),
        Some(format!("Bearer {MCP_TOKEN}").as_str())
    );
    assert_eq!(
        upstream.x_api_key.lock().await.as_deref(),
        None,
        "the allowlist path strips the client's x-api-key too"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn unauthenticated_grant_forwards_with_no_credential() {
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) = start(unauthenticated_mcp_grants(&base, None)).await;

    let (status, _json, _) =
        rpc(serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}))
            .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.request_count().await, 1);
    assert_eq!(
        upstream.authorization.lock().await.as_deref(),
        None,
        "no credential is injected and the client's Authorization is stripped"
    );
    assert_eq!(upstream.x_api_key.lock().await.as_deref(), None);
    assert_eq!(
        upstream.session_id.lock().await.as_deref(),
        Some(SESSION_ID)
    );

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn unauthenticated_grant_still_enforces_the_allowlist() {
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let tools = Some(vec!["browser_open".into()]);
    let (shutdown, handle, _server) = start(unauthenticated_mcp_grants(&base, tools)).await;

    let (status, json, _) = rpc(serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "desktop_delete"}
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["error"]["code"], serde_json::json!(-32001));
    assert_eq!(
        upstream.request_count().await,
        0,
        "denied without upstream contact"
    );

    let (status, _json, _) = rpc(serde_json::json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": {"name": "browser_open", "arguments": {"url": "https://example.com"}}
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        upstream.request_count().await,
        1,
        "the allowed call reached upstream"
    );
    assert_eq!(upstream.authorization.lock().await.as_deref(), None);
    assert_eq!(upstream.x_api_key.lock().await.as_deref(), None);

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn denied_tools_call_is_refused_without_any_upstream_contact() {
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let tools = Some(vec!["browser_open".into()]);
    let (shutdown, handle, _server) = start(mcp_grants(&base, tools)).await;

    let (status, json, _) = rpc(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 9,
        "method": "tools/call",
        "params": {"name": "desktop_delete"}
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["error"]["code"], serde_json::json!(-32001));
    assert!(
        json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("desktop_delete"),
        "the error names the tool"
    );
    assert_eq!(
        upstream.request_count().await,
        0,
        "a denied call must never contact upstream"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn batch_with_a_denied_call_is_refused_wholesale() {
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let tools = Some(vec!["browser_open".into()]);
    let (shutdown, handle, _server) = start(mcp_grants(&base, tools)).await;

    let (status, json, _frames) = rpc(serde_json::json!([
        {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "browser_open"}},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "desktop_delete"}}
    ]))
    .await;
    // The sidecar denies the whole batch (error entries only for denied
    // calls); if the same body were allowed through, the upstream's batch
    // response would be an array of results instead.
    assert_eq!(status, StatusCode::OK);
    let errors = json.as_array().expect("a batch answers with an array");
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0]["id"], serde_json::json!(2));
    assert_eq!(errors[0]["error"]["code"], serde_json::json!(-32001));
    assert_eq!(
        upstream.request_count().await,
        0,
        "the batch never reached upstream"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn no_secret_appears_in_the_logs() {
    let _server = SERVER.lock().await;
    let logs = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    crate::bin_tests::install_log_capture(Arc::clone(&logs));

    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let tools = Some(vec!["browser_open".into()]);
    let (shutdown, handle) = crate::bin_tests::start_without_lock(mcp_grants(&base, tools)).await;

    rpc(serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "browser_open"}
    }))
    .await;
    rpc(serde_json::json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": {"name": "desktop_delete"}
    }))
    .await;

    let captured = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
    assert!(
        !captured.contains(MCP_TOKEN),
        "the MCP credential leaked: {captured}"
    );
    assert!(
        !captured.contains(CLIENT_TOKEN),
        "the client token leaked: {captured}"
    );
    assert!(
        !captured.contains("Bearer"),
        "an authorization value leaked: {captured}"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

/// POSTs one JSON-RPC request through the sidecar; the status, headers and body.
async fn post(body: &serde_json::Value) -> (StatusCode, http::HeaderMap, Bytes) {
    let request = Request::builder()
        .method(hyper::http::Method::POST)
        .uri(format!("http://127.0.0.1:{}/web/mcp", ports::MCP))
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(body).unwrap())))
        .unwrap();
    let response = client().request(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let body = body.collect().await.unwrap().to_bytes();
    (parts.status, parts.headers, body)
}

/// A grant URL that answers 307 to the real endpoint on the same origin: the
/// agent sees the endpoint's 200, never the redirect, and the replay keeps
/// the POST, its body and the credential.
async fn assert_same_origin_redirect_is_followed(tools: Option<Vec<String>>) {
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let filtered = tools.is_some();
    let (shutdown, handle, _server) = start(mcp_grants(&format!("{base}/moved"), tools)).await;

    let request =
        serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}});
    let (status, headers, body) = post(&request).await;
    assert_eq!(status, StatusCode::OK, "the redirect was not followed");
    assert_eq!(
        headers.get(http::header::LOCATION),
        None,
        "the upstream's Location reached the agent"
    );
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let names: Vec<&str> = json["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    let expected = if filtered {
        vec!["browser_open"]
    } else {
        vec!["browser_open", "browser_scrape", "desktop_delete"]
    };
    assert_eq!(names, expected);
    assert_eq!(
        *upstream.requests.lock().await,
        vec![request],
        "the POST and its body were replayed to the endpoint"
    );
    assert_eq!(
        upstream.authorization.lock().await.as_deref(),
        Some(format!("Bearer {MCP_TOKEN}").as_str()),
        "the credential stays on a same-origin redirect"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn same_origin_redirect_is_followed_with_an_allowlist() {
    assert_same_origin_redirect_is_followed(Some(vec!["browser_open".into()])).await;
}

#[tokio::test]
async fn same_origin_redirect_is_followed_without_an_allowlist() {
    assert_same_origin_redirect_is_followed(None).await;
}

#[tokio::test]
async fn cross_origin_redirect_is_refused_with_502() {
    let elsewhere = McpUpstream::new();
    let other = spawn_upstream(Arc::clone(&elsewhere)).await;
    let redirector = spawn_redirector(format!("{other}/mcp")).await;
    let (shutdown, handle, _server) = start(mcp_grants(&format!("{redirector}/mcp"), None)).await;

    let (status, headers, body) = post(&serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}
    }))
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(headers.get(http::header::LOCATION), None);
    assert_eq!(&body[..], b"upstream redirect refused");
    assert_eq!(
        elsewhere.request_count().await,
        0,
        "the cross-origin target was never contacted"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn redirect_loop_is_bounded() {
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) =
        start(unauthenticated_mcp_grants(&format!("{base}/loop"), None)).await;

    let (status, headers, body) = post(&serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}
    }))
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(headers.get(http::header::LOCATION), None);
    assert_eq!(&body[..], b"upstream redirect refused");
    assert_eq!(upstream.request_count().await, 0);

    shutdown.cancel();
    handle.join().unwrap();
}
