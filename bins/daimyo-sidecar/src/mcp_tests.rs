//! The MCP proxy against an in-test JSON-RPC/SSE server (§9.1, §9.2).
//!
//! These tests drive the sidecar's port 15006 through the full HTTP stack:
//! the credential is injected (or none, for a server without client auth),
//! the client's `Authorization` and `x-api-key` are stripped,
//! `Mcp-Session-Id` passes through, SSE responses stream frame by frame, and
//! a set tool allowlist filters `tools/list` and refuses denied `tools/call`
//! without any upstream contact. A fake Streamable-HTTP server runs whole
//! sessions, so the upstream's `Mcp-Session-Id` must reach the client on
//! every response path. The sidecar binds fixed ports, so every test here
//! holds [`SERVER`].

use axum::extract::State;
use bytes::Bytes;
use daimyo_types::contract::ports;
use daimyo_types::grants::{GrantCredential, GrantsFile, IssuedGrant, SecretString};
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
    /// Internal job identity must never leave the sidecar.
    background_job: tokio::sync::Mutex<Option<String>>,
    /// `Mcp-Session-Id` the upstream saw.
    session_id: tokio::sync::Mutex<Option<String>>,
    /// `traceparent` and `baggage` headers the upstream saw.
    trace: tokio::sync::Mutex<(Option<String>, Option<String>)>,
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
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    *upstream.trace.lock().await = (header("traceparent"), header("baggage"));
    *upstream.background_job.lock().await = headers
        .get("x-daimyo-background-job")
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
    mcp_grants_with(upstream, tools.map(plain_tools))
}

/// The allowlist shorthand: every name is a plain `allow` entry (§9.4).
fn plain_tools(tools: Vec<String>) -> Vec<daimyo_types::tool_policy::McpTool> {
    tools
        .into_iter()
        .map(daimyo_types::tool_policy::McpTool::Plain)
        .collect()
}

/// [`mcp_grants`] with the entries already shaped.
fn mcp_grants_with(
    upstream: &str,
    tools: Option<Vec<daimyo_types::tool_policy::McpTool>>,
) -> GrantsFile {
    GrantsFile::new(
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        vec![IssuedGrant::Mcp {
            name: "web".into(),
            upstream: upstream.parse().unwrap(),
            credential: Some(GrantCredential {
                header: "Authorization".into(),
                token: SecretString::new(format!("Bearer {MCP_TOKEN}")),
            }),
            tools,
            files: None,
        }],
    )
}

/// One mcp grants file for a server without client auth (reachable only
/// through network policy).
fn unauthenticated_mcp_grants(upstream: &str, tools: Option<Vec<String>>) -> GrantsFile {
    GrantsFile::new(
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        vec![IssuedGrant::Mcp {
            name: "web".into(),
            upstream: upstream.parse().unwrap(),
            credential: None,
            tools: tools.map(plain_tools),
            files: None,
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

/// A forwarded `tools/call` continues the caller's trace and names the run
/// (the workload id) to the gateway, on its headers and in `params._meta`.
#[tokio::test]
async fn a_tools_call_carries_the_trace_and_the_run_upstream() {
    const CALLER: &str = "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01";
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) = start(mcp_grants(&base, None)).await;

    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 5,
        "method": "tools/call",
        "params": {"name": "browser_open", "arguments": {}, "_meta": {"progressToken": 1}}
    });
    let request = Request::builder()
        .method(hyper::http::Method::POST)
        .uri(format!("http://127.0.0.1:{}/web/mcp", ports::MCP))
        .header(http::header::CONTENT_TYPE, "application/json")
        .header("traceparent", CALLER)
        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();
    let response = client().request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let answer = response.into_body().collect().await.unwrap().to_bytes();
    let answer: serde_json::Value = serde_json::from_slice(&answer).unwrap();
    assert!(
        answer["result"]["tools"].is_array(),
        "the answer is relayed whole"
    );

    let baggage = "gen_ai.conversation.id=01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let (traceparent, sent_baggage) = upstream.trace.lock().await.clone();
    // Spans are not exported here, so the caller's own context goes on.
    assert_eq!(traceparent.as_deref(), Some(CALLER));
    assert_eq!(sent_baggage.as_deref(), Some(baggage));
    let requests = upstream.requests.lock().await;
    let meta = &requests[0]["params"]["_meta"];
    assert_eq!(meta["progressToken"], 1);
    assert_eq!(meta["traceparent"], CALLER);
    assert_eq!(meta["baggage"], baggage);
    drop(requests);

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn malformed_background_identity_never_reaches_upstream() {
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) = start(mcp_grants(&base, None)).await;
    let client = reqwest::Client::new();
    for identity in [
        "",
        "generation",
        "generation native extra",
        "generation native\tid",
    ] {
        let response = client
            .post(format!("http://127.0.0.1:{}/web/mcp", ports::MCP))
            .header("x-daimyo-background-job", identity)
            .json(&serde_json::json!({
                "jsonrpc": "2.0", "id": 7, "method": "tools/call",
                "params": {"name": "browser_open", "arguments": {}}
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "identity {identity:?}"
        );
    }
    let request = serde_json::json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": "browser_open", "arguments": {}}
    });
    let response = client
        .post(format!("http://127.0.0.1:{}/web/mcp", ports::MCP))
        .header("x-daimyo-background-job", "generation first")
        .header("x-daimyo-background-job", "generation second")
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(upstream.request_count().await, 0);
    let response = client
        .post(format!("http://127.0.0.1:{}/web/mcp", ports::MCP))
        .header("x-daimyo-background-job", "generation native")
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(upstream.request_count().await, 1);
    assert_eq!(*upstream.background_job.lock().await, None);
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

/// POSTs one JSON-RPC request through the sidecar as a Streamable-HTTP
/// client does: `Accept` for both JSON and SSE, and, once `session` is
/// known, `Mcp-Session-Id` and `Mcp-Protocol-Version`. The status, headers
/// and body.
async fn post(
    body: &serde_json::Value,
    session: Option<&str>,
) -> (StatusCode, http::HeaderMap, Bytes) {
    let mut request = Request::builder()
        .method(hyper::http::Method::POST)
        .uri(format!("http://127.0.0.1:{}/web/mcp", ports::MCP))
        .header(http::header::CONTENT_TYPE, "application/json")
        .header(http::header::ACCEPT, "application/json, text/event-stream");
    if let Some(session) = session {
        request = request
            .header("mcp-session-id", session)
            .header("mcp-protocol-version", PROTOCOL_VERSION);
    }
    let request = request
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
    let (status, headers, body) = post(&request, None).await;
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

    let (status, headers, body) = post(
        &serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}
        }),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(headers.get(http::header::LOCATION), None);
    assert_eq!(headers.get("x-daimyo-mcp-stage").unwrap(), "redirect");
    assert_eq!(
        headers.get("x-daimyo-mcp-cause").unwrap(),
        "redirect_cross_origin"
    );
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

    let (status, headers, body) = post(
        &serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}
        }),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(headers.get(http::header::LOCATION), None);
    assert_eq!(headers.get("x-daimyo-mcp-stage").unwrap(), "redirect");
    assert_eq!(headers.get("x-daimyo-mcp-cause").unwrap(), "redirect_loop");
    assert_eq!(&body[..], b"upstream redirect refused");
    assert_eq!(upstream.request_count().await, 0);

    shutdown.cancel();
    handle.join().unwrap();
}

/// The session id the Streamable-HTTP fake issues on `initialize`.
const ISSUED_SESSION: &str = "abc";

/// The MCP protocol version the client negotiates.
const PROTOCOL_VERSION: &str = "2025-06-18";

/// One request the Streamable-HTTP fake received.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Seen {
    method: String,
    session_id: Option<String>,
    protocol_version: Option<String>,
}

impl Seen {
    /// A request the client sent after `initialize`, inside the session.
    fn in_session(method: &str) -> Self {
        Self {
            method: method.to_owned(),
            session_id: Some(ISSUED_SESSION.to_owned()),
            protocol_version: Some(PROTOCOL_VERSION.to_owned()),
        }
    }
}

/// A fake Streamable-HTTP MCP server, as Deskplane serves the MCP transport:
/// `initialize` issues `Mcp-Session-Id`, every later request must carry it
/// or gets 400 "Missing session ID", notifications get 202, and requests are
/// answered over SSE (or JSON, with `json`). Every answer carries the
/// session id, `Cache-Control: no-cache` and `X-Accel-Buffering: no`, and
/// SSE answers have a fixed `Content-Length` that filtering invalidates.
#[derive(Default)]
struct StreamableUpstream {
    json: bool,
    seen: tokio::sync::Mutex<Vec<Seen>>,
}

impl StreamableUpstream {
    async fn seen(&self) -> Vec<Seen> {
        self.seen.lock().await.clone()
    }
}

/// Serves `upstream` on an ephemeral port and returns its `/mcp` URL.
async fn spawn_streamable(upstream: Arc<StreamableUpstream>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let app = axum::Router::new()
        .route("/mcp", axum::routing::post(streamable))
        .with_state(upstream);
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://127.0.0.1:{port}/mcp")
}

/// One Streamable-HTTP request: record, check the session, answer.
async fn streamable(
    State(upstream): State<Arc<StreamableUpstream>>,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    let message: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    let method = message["method"].as_str().unwrap_or_default().to_owned();
    let session_id = header("mcp-session-id");
    upstream.seen.lock().await.push(Seen {
        method: method.clone(),
        session_id: session_id.clone(),
        protocol_version: header("mcp-protocol-version"),
    });
    if method != "initialize" && session_id.as_deref() != Some(ISSUED_SESSION) {
        return axum::response::Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(
                r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"Bad Request: Missing session ID"}}"#,
            ))
            .unwrap();
    }
    let session = axum::response::Response::builder()
        .header("mcp-session-id", ISSUED_SESSION)
        .header(axum::http::header::CACHE_CONTROL, "no-cache")
        .header("x-accel-buffering", "no");
    let result = match method.as_str() {
        "initialize" => serde_json::json!({
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": {"tools": {"listChanged": false}},
            "serverInfo": {"name": "fake-deskplane", "version": "0.0.0"},
        }),
        "notifications/initialized" => {
            return session
                .status(StatusCode::ACCEPTED)
                .body(axum::body::Body::empty())
                .unwrap();
        }
        "tools/list" => serde_json::json!({"tools": [
            {"name": "browser_open", "inputSchema": {"type": "object"}},
            {"name": "browser_scrape", "inputSchema": {"type": "object"}},
            {"name": "desktop_delete", "inputSchema": {"type": "object"}},
        ]}),
        "tools/call" => serde_json::json!({"content": [{
            "type": "text",
            "text": format!("called {}", message["params"]["name"].as_str().unwrap_or_default()),
        }]}),
        other => panic!("the fake does not serve {other}"),
    };
    let reply = serde_json::json!({"jsonrpc": "2.0", "id": message["id"], "result": result});
    let (content_type, body) = if upstream.json {
        ("application/json", reply.to_string())
    } else {
        (
            "text/event-stream",
            format!("event: message\ndata: {reply}\n\n"),
        )
    };
    session
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, content_type)
        .body(axum::body::Body::from(body))
        .unwrap()
}

/// The one JSON-RPC message in a JSON or single-event SSE response body.
fn message_of(headers: &http::HeaderMap, body: &[u8]) -> serde_json::Value {
    let content_type = headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    if !content_type.starts_with("text/event-stream") {
        return serde_json::from_slice(body).unwrap();
    }
    let text = std::str::from_utf8(body).unwrap();
    let data: Vec<&str> = text
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(str::trim_start)
        .collect();
    assert_eq!(data.len(), 1, "one SSE data line: {text}");
    serde_json::from_str(data[0]).unwrap()
}

/// The tool names in a `tools/list` result.
fn tool_names(message: &serde_json::Value) -> Vec<String> {
    message["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_owned())
        .collect()
}

/// Asserts the headers a Streamable-HTTP answer must carry to the client.
fn assert_session_headers(headers: &http::HeaderMap, what: &str) {
    for (name, value) in [
        ("mcp-session-id", ISSUED_SESSION),
        ("cache-control", "no-cache"),
        ("x-accel-buffering", "no"),
    ] {
        assert_eq!(
            headers.get(name).and_then(|value| value.to_str().ok()),
            Some(value),
            "{name} on {what}"
        );
    }
}

/// Regression: a Streamable-HTTP server answers `initialize` over SSE with
/// `Mcp-Session-Id`. Through a grant with an allowlist the sidecar used to
/// rebuild the response with only `Content-Type`, so the client never
/// learned the session and its `tools/list` drew 400 "Missing session ID".
#[tokio::test]
async fn sse_initialize_session_id_reaches_the_client_through_an_allowlist() {
    let upstream = Arc::new(StreamableUpstream::default());
    let url = spawn_streamable(Arc::clone(&upstream)).await;
    let tools = Some(vec!["browser_open".into()]);
    let (shutdown, handle, _server) = start(mcp_grants(&url, tools)).await;

    let initialize = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {"protocolVersion": PROTOCOL_VERSION, "capabilities": {}, "clientInfo": {"name": "claude-code", "version": "0"}}
    });
    let (status, headers, body) = post(&initialize, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        headers[http::header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    assert_session_headers(&headers, "initialize");
    assert_eq!(
        message_of(&headers, &body)["result"]["protocolVersion"],
        PROTOCOL_VERSION
    );
    let session = headers["mcp-session-id"].to_str().unwrap().to_owned();

    let list = serde_json::json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"});
    let (status, headers, body) = post(&list, Some(&session)).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        upstream.seen().await.last(),
        Some(&Seen::in_session("tools/list")),
        "tools/list reached the upstream inside the session"
    );
    assert_eq!(
        tool_names(&message_of(&headers, &body)),
        vec!["browser_open"]
    );

    shutdown.cancel();
    handle.join().unwrap();
}

/// A whole Streamable-HTTP session — initialize, initialized, tools/list,
/// tools/call — through a grant with `tools` as its allowlist, against an
/// upstream answering SSE or, with `json`, JSON.
async fn assert_streamable_session(tools: Option<Vec<String>>, json: bool) {
    let upstream = Arc::new(StreamableUpstream {
        json,
        ..StreamableUpstream::default()
    });
    let url = spawn_streamable(Arc::clone(&upstream)).await;
    let filtered = tools.is_some();
    let (shutdown, handle, _server) = start(mcp_grants(&url, tools)).await;

    let (status, headers, body) = post(
        &serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": PROTOCOL_VERSION, "capabilities": {}, "clientInfo": {"name": "claude-code", "version": "0"}}
        }),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_session_headers(&headers, "initialize");
    assert_eq!(
        message_of(&headers, &body)["result"]["serverInfo"]["name"],
        "fake-deskplane"
    );
    let session = headers["mcp-session-id"].to_str().unwrap().to_owned();

    let (status, headers, body) = post(
        &serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        Some(&session),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_session_headers(&headers, "notifications/initialized");
    assert!(body.is_empty());

    let (status, headers, body) = post(
        &serde_json::json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
        Some(&session),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_session_headers(&headers, "tools/list");
    let expected = if filtered {
        vec!["browser_open", "browser_scrape"]
    } else {
        vec!["browser_open", "browser_scrape", "desktop_delete"]
    };
    assert_eq!(tool_names(&message_of(&headers, &body)), expected);

    let (status, headers, body) = post(
        &serde_json::json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "browser_open", "arguments": {"url": "https://example.com"}}
        }),
        Some(&session),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_session_headers(&headers, "tools/call");
    let reply = message_of(&headers, &body);
    assert_eq!(reply["id"], 3);
    assert_eq!(reply["result"]["content"][0]["text"], "called browser_open");

    let mut expected = vec![
        Seen {
            method: "initialize".to_owned(),
            session_id: None,
            protocol_version: None,
        },
        Seen::in_session("notifications/initialized"),
        Seen::in_session("tools/list"),
        Seen::in_session("tools/call"),
    ];
    if filtered {
        let (status, _headers, body) = post(
            &serde_json::json!({
                "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": {"name": "desktop_delete", "arguments": {}}
            }),
            Some(&session),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let denied: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(denied["error"]["code"], serde_json::json!(-32001));
    } else {
        // Without an allowlist the same call reaches the upstream.
        let (status, _headers, _body) = post(
            &serde_json::json!({
                "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": {"name": "desktop_delete", "arguments": {}}
            }),
            Some(&session),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        expected.push(Seen::in_session("tools/call"));
    }
    assert_eq!(
        upstream.seen().await,
        expected,
        "Mcp-Session-Id and Mcp-Protocol-Version reach the upstream on every request"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn streamable_http_session_over_sse_through_an_allowlist() {
    assert_streamable_session(
        Some(vec!["browser_open".into(), "browser_scrape".into()]),
        false,
    )
    .await;
}

#[tokio::test]
async fn streamable_http_session_over_json_through_an_allowlist() {
    assert_streamable_session(
        Some(vec!["browser_open".into(), "browser_scrape".into()]),
        true,
    )
    .await;
}

#[tokio::test]
async fn streamable_http_session_over_sse_without_an_allowlist() {
    assert_streamable_session(None, false).await;
}

/// A journal sink for the guard tests: the replay guard lives in memory, so
/// the S3 endpoint is never contacted (the manifest read fails and the
/// journal starts empty, which is all these tests need). The interval is an
/// hour so the background sync never fires mid-test.
fn guard_sink(
    guard: daimyo_types::contract::InterruptedToolCall,
) -> daimyo_types::grants::JournalSink {
    guard_sinks(vec![guard])
}

/// [`guard_sink`] armed with every call in `guards`, as a resume that found
/// several calls open arms it.
fn guard_sinks(
    guards: Vec<daimyo_types::contract::InterruptedToolCall>,
) -> daimyo_types::grants::JournalSink {
    let storage = daimyo_archive::StorageConfig::from_env();
    daimyo_types::grants::JournalSink {
        endpoint: storage.endpoint.parse().unwrap(),
        region: storage.region,
        bucket: "daimyo-dev".into(),
        prefix: format!("tasks/test/guard/{}/journal/", ulid::Ulid::generate()),
        access_key_id: storage.access_key_id,
        secret_access_key: SecretString::new(storage.secret_access_key),
        interval_secs: 3600,
        start_sequence: 1,
        resume_guard: guards,
        event_only: false,
    }
}

/// The interrupted call the guard is armed with.
fn interrupted(name: &str, args: serde_json::Value) -> daimyo_types::contract::InterruptedToolCall {
    daimyo_types::contract::InterruptedToolCall {
        id: "t1".into(),
        name: name.into(),
        args,
        server: Some("web".into()),
        output: Some(serde_json::json!("partial output")),
    }
}

/// Points the journal's workspace at a fresh empty directory for one test.
struct GuardWorkspace(std::path::PathBuf);

impl GuardWorkspace {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("daimyo-guard-ws-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&path).unwrap();
        unsafe {
            std::env::set_var("DAIMYO_SIDECAR_WORKSPACE", &path);
        }
        Self(path)
    }
}

impl Drop for GuardWorkspace {
    fn drop(&mut self) {
        unsafe {
            std::env::remove_var("DAIMYO_SIDECAR_WORKSPACE");
        }
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One `tools/call` of the interrupted tool through the sidecar.
async fn call_desktop_delete(id: u64) -> (StatusCode, serde_json::Value, Vec<Bytes>) {
    rpc(serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": {"name": "desktop_delete", "arguments": {"target": "x"}},
    }))
    .await
}

#[tokio::test]
async fn an_interrupted_call_is_answered_without_reaching_the_server() {
    let _workspace = GuardWorkspace::new();
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let mut grants = mcp_grants(&base, None);
    grants.journal = Some(guard_sink(interrupted(
        "desktop_delete",
        serde_json::json!({"target": "x"}),
    )));
    let (shutdown, handle, _server) = start(grants).await;

    // The retried interrupted call: answered tool_interrupted, never forwarded.
    let (status, json, _) = call_desktop_delete(7).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["id"], 7);
    let result = &json["result"];
    assert_eq!(result["isError"], true, "the call did not run");
    let structured = &result["structuredContent"];
    assert_eq!(
        structured["status"], "tool_interrupted",
        "the answer names the interruption"
    );
    assert_eq!(structured["name"], "desktop_delete");
    assert_eq!(
        structured["output"], "partial output",
        "the journaled output rides along"
    );
    assert_eq!(
        upstream.request_count().await,
        0,
        "the interrupted call never reaches the server a second time"
    );

    // The guard stands down after one answer: the agent's own next call —
    // even the identical one — is the agent's decision and is forwarded.
    let (status, _json, _) = call_desktop_delete(8).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        upstream.request_count().await,
        1,
        "the second call is forwarded"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

/// Arms the guard with `call` on a fresh sidecar and retries `desktop_delete` once;
/// returns the answer and how many requests the upstream saw.
async fn retried_under_guard(
    call: daimyo_types::contract::InterruptedToolCall,
) -> (serde_json::Value, usize) {
    let _workspace = GuardWorkspace::new();
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let mut grants = mcp_grants(&base, None);
    grants.journal = Some(guard_sink(call));
    let (shutdown, handle, _server) = start(grants).await;
    let (status, json, _) = call_desktop_delete(7).await;
    assert_eq!(status, StatusCode::OK);
    shutdown.cancel();
    handle.join().unwrap();
    (json, upstream.request_count().await)
}

/// The interrupted `desktop_delete` as a harness journals it, with no server field.
fn unattributed(name: &str) -> daimyo_types::contract::InterruptedToolCall {
    daimyo_types::contract::InterruptedToolCall {
        id: "t1".into(),
        name: name.into(),
        args: serde_json::json!({"target": "x"}),
        server: None,
        output: None,
    }
}

#[tokio::test]
async fn a_claude_mcp_name_is_guarded_as_its_server_tool() {
    let (json, requests) = retried_under_guard(unattributed("mcp__web__desktop_delete")).await;
    assert_eq!(
        json["result"]["structuredContent"]["status"], "tool_interrupted",
        "mcp__<server>__<tool> is the server's tool, so the retry is answered"
    );
    assert_eq!(requests, 0, "the interrupted call never reaches the server");
}

#[tokio::test]
async fn an_omp_mcp_name_is_guarded_as_its_server_tool() {
    let (json, requests) = retried_under_guard(unattributed("web/desktop_delete")).await;
    assert_eq!(
        json["result"]["structuredContent"]["status"], "tool_interrupted",
        "<server>/<tool> is the server's tool, so the retry is answered"
    );
    assert_eq!(requests, 0, "the interrupted call never reaches the server");
}

#[tokio::test]
async fn a_batch_carrying_the_interrupted_call_runs_nothing() {
    let _workspace = GuardWorkspace::new();
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let mut grants = mcp_grants(&base, None);
    grants.journal = Some(guard_sink(interrupted(
        "desktop_delete",
        serde_json::json!({"target": "x"}),
    )));
    let (shutdown, handle, _server) = start(grants).await;
    // The batch carries the interrupted call and one other: neither runs.
    let (status, json, _) = rpc(serde_json::json!([
        {"jsonrpc": "2.0", "id": 7, "method": "tools/call",
         "params": {"name": "desktop_delete", "arguments": {"target": "x"}}},
        {"jsonrpc": "2.0", "id": 8, "method": "tools/call",
         "params": {"name": "desktop_delete", "arguments": {"target": "y"}}},
    ]))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json[0]["id"], 7);
    assert_eq!(
        json[0]["result"]["structuredContent"]["status"], "tool_interrupted",
        "the interrupted call is answered"
    );
    assert_eq!(json[1]["id"], 8);
    assert_eq!(
        json[1]["error"]["code"], -32600,
        "the other call is refused, not run"
    );
    assert_eq!(
        upstream.request_count().await,
        0,
        "no call of the batch reaches the server"
    );
    // The guard stands down: the agent's resent call is its own and is forwarded.
    let (status, _json, _) = call_desktop_delete(9).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        upstream.request_count().await,
        1,
        "the resent call is forwarded"
    );
    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn a_read_only_hint_cannot_authorize_replay() {
    let _workspace = GuardWorkspace::new();
    let upstream = Arc::new(McpUpstream {
        tools: vec![serde_json::json!({
            "name": "desktop_delete",
            "annotations": {"readOnlyHint": true},
        })],
        ..McpUpstream::default()
    });
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let mut grants = mcp_grants(&base, None);
    grants.journal = Some(guard_sink(interrupted(
        "desktop_delete",
        serde_json::json!({"target": "x"}),
    )));
    let (shutdown, handle, _server) = start(grants).await;

    // The proxy surfaces the hint without relying on it.
    let (status, _json, _frames) =
        rpc(serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}))
            .await;
    assert_eq!(status, StatusCode::OK);
    let (status, answer, _) = call_desktop_delete(7).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        answer["result"]["structuredContent"]["status"],
        "tool_interrupted"
    );
    assert_eq!(answer["result"]["structuredContent"]["replayHint"], true);
    assert_eq!(upstream.request_count().await, 1);

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn every_call_open_at_the_loss_is_answered_and_none_runs() {
    let _workspace = GuardWorkspace::new();
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let mut grants = mcp_grants(&base, None);
    let second = daimyo_types::contract::InterruptedToolCall {
        id: "t2".into(),
        name: "browser_open".into(),
        args: serde_json::json!({"url": "https://example.test"}),
        server: Some("web".into()),
        output: None,
    };
    grants.journal = Some(guard_sinks(vec![
        interrupted("desktop_delete", serde_json::json!({"target": "x"})),
        second,
    ]));
    let (shutdown, handle, _server) = start(grants).await;

    // Each open call's retry is answered once with its own id.
    let (status, json, _) = call_desktop_delete(7).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json["result"]["structuredContent"]["status"],
        "tool_interrupted"
    );
    assert_eq!(json["result"]["structuredContent"]["id"], "t1");
    let (status, json, _) = rpc(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 8,
        "method": "tools/call",
        "params": {"name": "browser_open", "arguments": {"url": "https://example.test"}},
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json["result"]["structuredContent"]["status"],
        "tool_interrupted"
    );
    assert_eq!(json["result"]["structuredContent"]["id"], "t2");
    assert_eq!(
        upstream.request_count().await,
        0,
        "neither interrupted call reaches the server"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

/// A `tools/list` that names `desktop_delete` as read-only and `browser_open`
/// as an ordinary tool, as a JSON answer.
fn listed_read_only_and_plain() -> Vec<serde_json::Value> {
    vec![
        serde_json::json!({"name": "desktop_delete", "annotations": {"readOnlyHint": true}}),
        serde_json::json!({"name": "browser_open"}),
    ]
}

#[tokio::test]
async fn a_read_only_hint_remains_advisory_through_an_allowlist() {
    // The grant's allowlist filters the tools/list answer, but the sidecar
    // learns the annotations from the answer before the filter (§8.7).
    let _workspace = GuardWorkspace::new();
    let upstream = Arc::new(McpUpstream {
        tools: listed_read_only_and_plain(),
        ..McpUpstream::default()
    });
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let mut grants = mcp_grants(&base, Some(vec!["desktop_delete".into()]));
    grants.journal = Some(guard_sink(interrupted(
        "desktop_delete",
        serde_json::json!({"target": "x"}),
    )));
    let (shutdown, handle, _server) = start(grants).await;

    let (status, json, _) =
        rpc(serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    assert_eq!(status, StatusCode::OK);
    let names: Vec<&str> = json["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["desktop_delete"], "the allowlist still filters");
    let (status, answer, _) = call_desktop_delete(7).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        answer["result"]["structuredContent"]["status"],
        "tool_interrupted"
    );
    assert_eq!(answer["result"]["structuredContent"]["replayHint"], true);
    assert_eq!(upstream.request_count().await, 1);

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn a_read_only_hint_remains_advisory_when_the_list_streams_through_an_allowlist() {
    let list_frame = Bytes::from_static(
        br#"data: {"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"desktop_delete","annotations":{"readOnlyHint":true}},{"name":"browser_open"}]}}

"#,
    );
    let _workspace = GuardWorkspace::new();
    let upstream = McpUpstream::sse(vec![list_frame]);
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let mut grants = mcp_grants(&base, Some(vec!["desktop_delete".into()]));
    grants.journal = Some(guard_sink(interrupted(
        "desktop_delete",
        serde_json::json!({"target": "x"}),
    )));
    let (shutdown, handle, _server) = start(grants).await;

    let (status, _json, frames) =
        rpc(serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    assert_eq!(status, StatusCode::OK);
    let first = std::str::from_utf8(&frames[0]).unwrap();
    assert!(
        first.contains("desktop_delete") && !first.contains("browser_open"),
        "the streamed list is filtered: {first}"
    );
    let (status, answer, _) = call_desktop_delete(7).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        answer["result"]["structuredContent"]["status"],
        "tool_interrupted"
    );
    assert_eq!(answer["result"]["structuredContent"]["replayHint"], true);
    assert_eq!(upstream.request_count().await, 1);

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn a_read_only_hint_remains_advisory_when_the_list_streams_unfiltered() {
    // No allowlist: the streamed answer is buffered to learn it (the journal
    // needs it) and passes through unchanged.
    let list_frame = Bytes::from_static(
        br#"data: {"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"desktop_delete","annotations":{"readOnlyHint":true}}]}}

"#,
    );
    let _workspace = GuardWorkspace::new();
    let upstream = McpUpstream::sse(vec![list_frame]);
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let mut grants = mcp_grants(&base, None);
    grants.journal = Some(guard_sink(interrupted(
        "desktop_delete",
        serde_json::json!({"target": "x"}),
    )));
    let (shutdown, handle, _server) = start(grants).await;

    let (status, _json, _) =
        rpc(serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    assert_eq!(status, StatusCode::OK);
    let (status, answer, _) = call_desktop_delete(7).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        answer["result"]["structuredContent"]["status"],
        "tool_interrupted"
    );
    assert_eq!(answer["result"]["structuredContent"]["replayHint"], true);
    assert_eq!(upstream.request_count().await, 1);

    shutdown.cancel();
    handle.join().unwrap();
}

/// A fake Streamable-HTTP upstream that answers every method on `/mcp` and
/// records each request's method and session id, so a test can tell what the
/// sidecar forwarded and what it answered itself.
#[derive(Default)]
struct MethodUpstream {
    seen: tokio::sync::Mutex<Vec<(String, Option<String>)>>,
}

impl MethodUpstream {
    async fn seen(&self) -> Vec<(String, Option<String>)> {
        self.seen.lock().await.clone()
    }
}

/// Serves `upstream` on an ephemeral port and returns its `/mcp` URL.
async fn spawn_method_upstream(upstream: Arc<MethodUpstream>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let app = axum::Router::new()
        .route("/mcp", axum::routing::any(any_method))
        .with_state(upstream);
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://127.0.0.1:{port}/mcp")
}

/// Records the request; `GET` would open a standing stream, `DELETE` ends the
/// session, and a `POST` is answered as `tools/list` or `tools/call`.
async fn any_method(
    State(upstream): State<Arc<MethodUpstream>>,
    method: axum::http::Method,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    upstream.seen.lock().await.push((
        method.to_string(),
        headers
            .get("mcp-session-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    ));
    let json = |value: serde_json::Value| {
        axum::response::Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(value.to_string()))
            .unwrap()
    };
    match method {
        axum::http::Method::POST => {
            let message: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
            let result = match message["method"].as_str() {
                Some("tools/list") => serde_json::json!({"tools": [
                    {"name": "browser_open"},
                    {"name": "desktop_delete"},
                ]}),
                _ => serde_json::json!({"content": [{"type": "text", "text": "called"}]}),
            };
            json(serde_json::json!({"jsonrpc": "2.0", "id": message["id"], "result": result}))
        }
        axum::http::Method::DELETE => axum::response::Response::builder()
            .status(StatusCode::OK)
            .body(axum::body::Body::empty())
            .unwrap(),
        _ => axum::response::Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "text/event-stream")
            .body(axum::body::Body::empty())
            .unwrap(),
    }
}

/// One request of any `method` to `path` on the sidecar's MCP port, within a
/// 20 s guard so a regression fails instead of hanging.
async fn send(
    method: http::Method,
    path: &str,
    session: Option<&str>,
    body: Option<serde_json::Value>,
) -> (StatusCode, http::HeaderMap, Bytes) {
    let mut request = Request::builder()
        .method(method)
        .uri(format!("http://127.0.0.1:{}{path}", ports::MCP))
        .header(http::header::ACCEPT, "application/json, text/event-stream");
    if let Some(session) = session {
        request = request.header("mcp-session-id", session);
    }
    let body = match body {
        Some(body) => {
            request = request.header(http::header::CONTENT_TYPE, "application/json");
            Bytes::from(serde_json::to_vec(&body).unwrap())
        }
        None => Bytes::new(),
    };
    let request = request.body(Full::new(body)).unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        let response = client().request(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let body = body.collect().await.unwrap().to_bytes();
        (parts.status, parts.headers, body)
    })
    .await
    .expect("the sidecar answered within the guard")
}

/// The Streamable-HTTP notification stream is not offered through a proxied
/// MCP grant: the gateway behind it caps a caller's sessions and can evict
/// only those with no request in flight, which a standing stream never is. A
/// standalone `GET` is answered 405 by the sidecar, upstream untouched.
#[tokio::test]
async fn a_standalone_get_is_answered_405_without_contacting_the_upstream() {
    let upstream = Arc::new(MethodUpstream::default());
    let url = spawn_method_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) = start(mcp_grants(&url, None)).await;

    for path in ["/web/mcp", "/web/mcp/"] {
        let (status, headers, _) = send(http::Method::GET, path, Some(SESSION_ID), None).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{path}");
        assert_eq!(headers[http::header::ALLOW], "POST, DELETE", "{path}");
    }
    assert_eq!(
        upstream.seen().await,
        Vec::new(),
        "a GET must never reach the upstream"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

/// Request/response traffic is untouched by the `GET` refusal: `tools/list`
/// is still filtered, `tools/call` still forwarded with the session, and a
/// session-ending `DELETE` still reaches the upstream.
#[tokio::test]
async fn post_and_delete_still_forward_beside_the_refused_get() {
    let upstream = Arc::new(MethodUpstream::default());
    let url = spawn_method_upstream(Arc::clone(&upstream)).await;
    let tools = Some(vec!["browser_open".into()]);
    let (shutdown, handle, _server) = start(mcp_grants(&url, tools)).await;

    let (status, _, _) = send(http::Method::GET, "/web/mcp", Some(SESSION_ID), None).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);

    let (status, _, body) = send(
        http::Method::POST,
        "/web/mcp",
        Some(SESSION_ID),
        Some(serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let listed: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(tool_names(&listed), vec!["browser_open"]);

    let (status, _, body) = send(
        http::Method::POST,
        "/web/mcp",
        Some(SESSION_ID),
        Some(serde_json::json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "browser_open", "arguments": {}}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let called: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(called["result"]["content"][0]["text"], "called");

    let (status, _, _) = send(http::Method::DELETE, "/web/mcp", Some(SESSION_ID), None).await;
    assert_eq!(status, StatusCode::OK);

    let session = Some(SESSION_ID.to_owned());
    assert_eq!(
        upstream.seen().await,
        vec![
            ("POST".to_owned(), session.clone()),
            ("POST".to_owned(), session.clone()),
            ("DELETE".to_owned(), session),
        ],
        "only the POSTs and the DELETE reach the upstream"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

/// The built-in `daimyo` and `agents` servers are served locally ahead of
/// every grant route and are not affected by the refusal: their `POST`s are
/// still answered, and a `GET` still meets the dispatch fall-through (403).
#[tokio::test]
async fn the_built_in_local_servers_are_unchanged() {
    let upstream = Arc::new(MethodUpstream::default());
    let url = spawn_method_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) = start(mcp_grants(&url, None)).await;

    for (path, name) in [("/daimyo/mcp", "daimyo"), ("/agents/mcp", "agents")] {
        let (status, _, body) = send(
            http::Method::POST,
            path,
            None,
            Some(serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": {"protocolVersion": PROTOCOL_VERSION, "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{path}");
        let reply: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["result"]["serverInfo"]["name"], name, "{path}");

        let (status, headers, _) = send(http::Method::GET, path, None, None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
        assert_eq!(headers.get(http::header::ALLOW), None, "{path}");
    }
    assert_eq!(upstream.seen().await, Vec::new());

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn glob_allowlist_filters_tools_list_and_gates_tools_call() {
    let upstream = McpUpstream::new();
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let tools = Some(vec!["browser_*".into()]);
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

    let (status, allowed_call, _) = rpc(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {"name": "browser_open", "arguments": {}}
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(allowed_call.get("error").is_none(), "{allowed_call}");
    assert_eq!(upstream.request_count().await, 2);

    let (status, denied_call, _) = rpc(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {"name": "desktop_delete", "arguments": {}}
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(denied_call["error"]["code"], crate::mcp::TOOL_DENIED);
    assert_eq!(
        upstream.request_count().await,
        2,
        "denied tool never reached upstream"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn discovery_retries_transient_502_and_preserves_allowlist_filtering() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    let init_hits = Arc::new(AtomicUsize::new(0));
    let list_hits = Arc::new(AtomicUsize::new(0));
    let ih = Arc::clone(&init_hits);
    let lh = Arc::clone(&list_hits);
    let app = axum::Router::new().route(
        "/mcp",
        axum::routing::post(move |body: Bytes| {
            let ih = Arc::clone(&ih);
            let lh = Arc::clone(&lh);
            async move {
                let msg: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
                match msg["method"].as_str() {
                    Some("initialize") => {
                        if ih.fetch_add(1, SeqCst) == 0 {
                            return axum::response::Response::builder()
                                .status(StatusCode::BAD_GATEWAY)
                                .body(axum::body::Body::from("secret-upstream-502-init"))
                                .unwrap();
                        }
                        axum::response::Response::builder()
                            .status(StatusCode::OK)
                            .header(axum::http::header::CONTENT_TYPE, "application/json")
                            .body(axum::body::Body::from(
                                serde_json::to_vec(&serde_json::json!({
                                    "jsonrpc": "2.0",
                                    "id": msg["id"],
                                    "result": {"protocolVersion": PROTOCOL_VERSION, "capabilities": {}}
                                }))
                                .unwrap(),
                            ))
                            .unwrap()
                    }
                    Some("tools/list") => {
                        if lh.fetch_add(1, SeqCst) == 0 {
                            return axum::response::Response::builder()
                                .status(StatusCode::BAD_GATEWAY)
                                .body(axum::body::Body::from("secret-upstream-502-list"))
                                .unwrap();
                        }
                        axum::response::Response::builder()
                            .status(StatusCode::OK)
                            .header(axum::http::header::CONTENT_TYPE, "application/json")
                            .body(axum::body::Body::from(
                                serde_json::to_vec(&serde_json::json!({
                                    "jsonrpc": "2.0",
                                    "id": msg["id"],
                                    "result": {"tools": [
                                        {"name": "browser_open"},
                                        {"name": "desktop_delete"}
                                    ]}
                                }))
                                .unwrap(),
                            ))
                            .unwrap()
                    }
                    _ => axum::response::Response::builder()
                        .status(StatusCode::ACCEPTED)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let (shutdown, handle, _server) = start(mcp_grants(
        &format!("{base}/mcp"),
        Some(vec!["browser_*".into()]),
    ))
    .await;

    let (init_status, _, _) =
        rpc(serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "initialize"})).await;
    assert_eq!(init_status, StatusCode::OK);
    assert_eq!(init_hits.load(SeqCst), 2);

    let (list_status, list_json, _) =
        rpc(serde_json::json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})).await;
    assert_eq!(list_status, StatusCode::OK);
    assert_eq!(list_hits.load(SeqCst), 2);
    let names: Vec<&str> = list_json["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["browser_open"]);

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn non_idempotent_calls_and_401_are_never_retried() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    let call_hits = Arc::new(AtomicUsize::new(0));
    let auth_hits = Arc::new(AtomicUsize::new(0));
    let ch = Arc::clone(&call_hits);
    let ah = Arc::clone(&auth_hits);
    let app = axum::Router::new().route(
        "/mcp",
        axum::routing::post(move |body: Bytes| {
            let ch = Arc::clone(&ch);
            let ah = Arc::clone(&ah);
            async move {
                let msg: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
                match msg["method"].as_str() {
                    Some("tools/call") => {
                        ch.fetch_add(1, SeqCst);
                        axum::response::Response::builder()
                            .status(StatusCode::BAD_GATEWAY)
                            .body(axum::body::Body::from("upstream 502"))
                            .unwrap()
                    }
                    _ => {
                        ah.fetch_add(1, SeqCst);
                        axum::response::Response::builder()
                            .status(StatusCode::UNAUTHORIZED)
                            .body(axum::body::Body::from("invalid token"))
                            .unwrap()
                    }
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let (shutdown, handle, _server) = start(mcp_grants(&format!("{base}/mcp"), None)).await;

    let (call_status, _, _) = post(
        &serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "browser_open", "arguments": {}}
        }),
        None,
    )
    .await;
    assert_eq!(call_status, StatusCode::BAD_GATEWAY);
    assert_eq!(
        call_hits.load(SeqCst),
        1,
        "tools/call must never be retried"
    );

    let (auth_status, _, _) = post(
        &serde_json::json!({"jsonrpc": "2.0", "id": 2, "method": "initialize"}),
        None,
    )
    .await;
    assert_eq!(auth_status, StatusCode::UNAUTHORIZED);
    assert_eq!(auth_hits.load(SeqCst), 1, "401 must never be retried");

    shutdown.cancel();
    handle.join().unwrap();
}
