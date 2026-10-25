//! Built-in agents MCP against an ephemeral fake API, through the real API proxy.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{OriginalUri, State};
use bytes::Bytes;
use daimyo_types::contract::ports;
use daimyo_types::grants::{GrantedCall, GrantsFile, IssuedGrant, SecretString};
use daimyo_types::workload::Workload;
use http_body_util::{BodyExt, Full};
use hyper::{Request, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::bin_tests::ServerHandle;

const PARENT: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const OTHER_PARENT: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
const CHILD: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAX";
const CREATE: &str =
    "/v1/orgs/test-org/projects/test-project/agents/trip-planner/operations/ask/tasks";
const WAIT: Duration = Duration::from_secs(5);

type HttpClient = Client<HttpConnector, Full<Bytes>>;

#[derive(Clone, Debug)]
struct Seen {
    method: http::Method,
    path: String,
    headers: http::HeaderMap,
    body: Value,
}

enum EventReply {
    Status(StatusCode),
    Interrupted,
    End,
}

struct Api {
    requests: parking_lot::Mutex<Vec<Seen>>,
    parent_path: String,
    state: &'static str,
    result: Value,
    terminal: CancellationToken,
    events: parking_lot::Mutex<VecDeque<EventReply>>,
    snapshot_status: parking_lot::Mutex<Option<StatusCode>>,
    create_problem: parking_lot::Mutex<Option<Value>>,
}

impl Api {
    fn all(&self) -> Vec<Seen> {
        self.requests.lock().clone()
    }

    async fn wait_for(&self, method: http::Method, path: &str) {
        tokio::time::timeout(WAIT, async {
            loop {
                if self
                    .all()
                    .iter()
                    .any(|seen| seen.method == method && seen.path == path)
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("fake API never saw {method} {path}: {:?}", self.all()));
    }
}

fn json_reply(value: Value) -> axum::response::Response {
    axum::response::Response::builder()
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(serde_json::to_vec(&value).unwrap()))
        .unwrap()
}

async fn api_route(
    State(api): State<Arc<Api>>,
    method: http::Method,
    OriginalUri(uri): OriginalUri,
    headers: http::HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    let path = uri.path();
    api.requests.lock().push(Seen {
        method: method.clone(),
        path: path.to_owned(),
        headers,
        body: if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body).unwrap()
        },
    });
    if method == http::Method::GET && path == api.parent_path {
        return axum::response::Response::builder()
            .status(StatusCode::FORBIDDEN)
            .body(axum::body::Body::from(
                "workload tokens cannot read their parent",
            ))
            .unwrap();
    }
    if method == http::Method::POST && path == CREATE {
        if let Some(problem) = api.create_problem.lock().clone() {
            let mut response = json_reply(problem);
            *response.status_mut() = StatusCode::UNPROCESSABLE_ENTITY;
            response
                .headers_mut()
                .insert("x-secret", "response-header-secret".parse().unwrap());
            return response;
        }
        // The create response deliberately does not carry the final result.
        return json_reply(json!({"id": CHILD, "state": "pending", "result": null}));
    }
    if method == http::Method::GET && path == format!("/v1/tasks/{CHILD}/events") {
        let reply = api.events.lock().pop_front();
        match reply {
            Some(EventReply::End) => {
                return axum::response::Response::builder()
                    .header(http::header::CONTENT_TYPE, "text/event-stream")
                    .body(axum::body::Body::from("id: 1\nevent: daimyo.task.state.v1\ndata: {\"data\":{\"state\":\"running\"}}\n\n"))
                    .unwrap();
            }
            Some(EventReply::Status(status)) => {
                return axum::response::Response::builder()
                    .status(status)
                    .body(axum::body::Body::empty())
                    .unwrap();
            }
            Some(EventReply::Interrupted) => {
                let stream = futures_util::stream::unfold(0, |step| async move {
                    match step {
                        0 => Some((Ok(Bytes::from_static(b"id: 1\nevent: daimyo.task.state.v1\ndata: {\"data\":{\"state\":\"running\"}}\n\nid: 2\nevent: daimyo.task.state.v1\ndata: {")), 1)),
                        1 => {
                            // Let the first frame reach the follower before resetting the body.
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            Some((Err(std::io::Error::other("upstream reset")), 2))
                        }
                        _ => None,
                    }
                });
                return axum::response::Response::builder()
                    .header(http::header::CONTENT_TYPE, "text/event-stream")
                    .body(axum::body::Body::from_stream(stream))
                    .unwrap();
            }
            None => {}
        }
        // Split the terminal frame across chunks to exercise real SSE framing.
        let stream = futures_util::stream::unfold((0, api), |(step, api)| async move {
            let frame = match step {
                0 => Bytes::from_static(b": keepalive\n\nid: 1\nevent: daimyo.task.state.v1\ndata: {\"type\":\"daimyo.task.state.v1\",\"data\":{\"state\":\"running\"}}\n\n"),
                1 => {
                    api.terminal.cancelled().await;
                    Bytes::from_static(b"id: 2\r\nevent: daimyo.task.state.v1\r\ndata: ")
                }
                2 => Bytes::from(format!("{}\r\n\r\n", serde_json::to_string_pretty(&json!({
                    "type": "daimyo.task.state.v1", "data": {"state": api.state}
                })).unwrap().replace('\n', "\r\ndata: "))),
                _ => return None,
            };
            Some((Ok::<_, Infallible>(frame), (step + 1, api)))
        });
        return axum::response::Response::builder()
            .header(http::header::CONTENT_TYPE, "text/event-stream")
            .body(axum::body::Body::from_stream(stream))
            .unwrap();
    }
    if method == http::Method::GET && path == format!("/v1/tasks/{CHILD}") {
        if let Some(status) = *api.snapshot_status.lock() {
            return axum::response::Response::builder()
                .status(status)
                .body(axum::body::Body::empty())
                .unwrap();
        }
        if api.state == "needs_review" {
            return json_reply(json!({
                "id": CHILD, "state": api.state, "result": null,
                "blocked": {"reason": "needs_credentials", "details": "Travel provider credentials are missing"}
            }));
        }
        return json_reply(json!({
            "id": CHILD, "state": api.state, "result": api.result,
            "failureReason": "agent_error", "failureMessage": "specialist could not finish"
        }));
    }
    if method == http::Method::POST && path == format!("/v1/tasks/{CHILD}:cancel") {
        return json_reply(json!({"id": CHILD, "state": "canceling"}));
    }
    axum::response::Response::builder()
        .status(StatusCode::NOT_FOUND)
        .body(axum::body::Body::from("unexpected fake API route"))
        .unwrap()
}

fn calls() -> Vec<GrantedCall> {
    vec![
        GrantedCall {
            call: "trip-planner.ask".into(),
            org: "test-org".into(),
            project: "test-project".into(),
            agent: "trip-planner".into(),
            operation: "ask".into(),
            description: "Plans journeys with local knowledge.".into(),
            input_schema: json!({"type": "object", "properties": {"prompt": {"type": "string"}}, "required": ["prompt"]}),
            deadline: "7m".into(),
        },
        GrantedCall {
            call: "dev.chat".into(),
            org: "test-org".into(),
            project: "test-project".into(),
            agent: "dev".into(),
            operation: "chat".into(),
            description: "Investigates the cluster.".into(),
            input_schema: json!({"type": "object", "properties": {"question": {"type": "string"}}, "required": ["question"], "additionalProperties": false}),
            deadline: "15m".into(),
        },
    ]
}

struct Rig {
    api: Arc<Api>,
    client: HttpClient,
    session: String,
    shutdown: CancellationToken,
    handle: Option<ServerHandle>,
    upstream: tokio::task::JoinHandle<()>,
    _server: tokio::sync::MutexGuard<'static, ()>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        self.upstream.abort();
    }
}

impl Rig {
    async fn new(workload: Workload, state: &'static str, result: Value, held: bool) -> Self {
        let server = crate::test_support::SERVER.lock().await;
        let parent_path = match &workload {
            Workload::Task(id) => format!("/v1/tasks/{id}"),
            Workload::Session(id) => format!("/v1/sessions/{id}"),
        };
        let api = Arc::new(Api {
            requests: parking_lot::Mutex::new(Vec::new()),
            parent_path,
            state,
            result,
            terminal: CancellationToken::new(),
            events: parking_lot::Mutex::new(VecDeque::new()),
            snapshot_status: parking_lot::Mutex::new(None),
            create_problem: parking_lot::Mutex::new(None),
        });
        if !held {
            api.terminal.cancel();
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let router = axum::Router::new()
            .route("/{*path}", axum::routing::any(api_route))
            .with_state(Arc::clone(&api));
        let upstream = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let mut grants = GrantsFile::new(
            workload,
            vec![IssuedGrant::DaimyoApi {
                name: "api".into(),
                upstream: base.parse().unwrap(),
                token: SecretString::new("agents-test-task-token"),
            }],
        );
        grants.calls = calls();
        // No IssuedGrant::Mcp: calls alone must bind the built-in listener.
        let (shutdown, handle) = crate::bin_tests::start_without_lock(grants).await;
        let mut rig = Self {
            api,
            client: Client::builder(TokioExecutor::new()).build(HttpConnector::new()),
            session: String::new(),
            shutdown,
            handle: Some(handle),
            upstream,
            _server: server,
        };
        rig.session = rig.initialize().await;
        rig
    }

    async fn post(&self, body: Value) -> hyper::Response<hyper::body::Incoming> {
        self.post_with_session(body, Some(&self.session)).await
    }

    async fn initialize(&self) -> String {
        let response = self
            .post_with_session(
                json!({
                    "jsonrpc": "2.0", "id": "initialize", "method": "initialize", "params": {
                        "protocolVersion": "2025-06-18", "capabilities": {},
                        "clientInfo": {"name": "test", "version": "0"}
                    }
                }),
                None,
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let session = response.headers()["mcp-session-id"]
            .to_str()
            .unwrap()
            .to_owned();
        assert!(!session.is_empty());
        let bytes = tokio::time::timeout(WAIT, response.into_body().collect())
            .await
            .unwrap()
            .unwrap()
            .to_bytes();
        let reply: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(reply["result"]["serverInfo"]["name"], "agents");
        session
    }

    async fn post_with_session(
        &self,
        body: Value,
        session: Option<&str>,
    ) -> hyper::Response<hyper::body::Incoming> {
        let mut request = Request::builder()
            .method(http::Method::POST)
            .uri(format!("http://127.0.0.1:{}/agents/mcp", ports::MCP))
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::ACCEPT, "application/json, text/event-stream");
        if let Some(session) = session {
            request = request.header("mcp-session-id", session);
        }
        tokio::time::timeout(
            WAIT,
            self.client.request(
                request
                    .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                    .unwrap(),
            ),
        )
        .await
        .expect("MCP response headers were buffered until task completion")
        .unwrap()
    }

    async fn rpc(&self, body: Value) -> Value {
        let response = self.post(body).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response.headers()[http::header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("application/json")
        );
        let bytes = tokio::time::timeout(WAIT, response.into_body().collect())
            .await
            .unwrap()
            .unwrap()
            .to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn creates(&self) -> Vec<Seen> {
        self.api
            .all()
            .into_iter()
            .filter(|seen| seen.method == http::Method::POST && seen.path == CREATE)
            .collect()
    }
}

fn task(id: &str) -> Workload {
    Workload::Task(id.parse().unwrap())
}

fn call(id: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {
        "name": "trip_planner_ask", "arguments": {"prompt": "Plan a train journey"}
    }})
}

fn text(reply: &Value) -> &str {
    reply["result"]["content"][0]["text"].as_str().unwrap()
}

#[tokio::test]
async fn calls_bind_mcp_without_an_mcp_grant_and_list_callee_tools() {
    let rig = Rig::new(task(PARENT), "succeeded", Value::Null, false).await;
    let initialized = rig.rpc(json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}
    }})).await;
    assert_eq!(initialized["result"]["serverInfo"]["name"], "agents");
    let reply = rig
        .rpc(json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}))
        .await;
    assert_eq!(reply["id"], 2);
    let tools = reply["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 2);
    for (grant, name) in calls().iter().zip(["trip_planner_ask", "dev_chat"]) {
        let tool = tools.iter().find(|tool| tool["name"] == name).unwrap();
        assert_eq!(tool["inputSchema"], grant.input_schema);
        assert_eq!(
            tool["description"],
            format!(
                "{}\nRuns the {} agent's {} operation as a child task and returns its answer; may take up to {}.",
                grant.description, grant.agent, grant.operation, grant.deadline
            )
        );
    }
    assert!(
        rig.api.all().is_empty(),
        "listing tools must not call the API"
    );
}

#[tokio::test]
async fn tool_call_streams_json_follows_terminal_event_then_gets_result_text() {
    let rig = Rig::new(
        task(PARENT),
        "succeeded",
        json!({"text": "Take the scenic train", "ignored": true}),
        true,
    )
    .await;
    let response = rig.post(call(json!("request-7"))).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response.headers()[http::header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("application/json")
    );
    rig.api
        .wait_for(http::Method::GET, &format!("/v1/tasks/{CHILD}/events"))
        .await;
    assert!(
        !rig.api
            .all()
            .iter()
            .any(|seen| seen.path == format!("/v1/tasks/{CHILD}")),
        "result fetched before terminal event"
    );
    rig.api.terminal.cancel();
    let bytes = tokio::time::timeout(WAIT, response.into_body().collect())
        .await
        .unwrap()
        .unwrap()
        .to_bytes();
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(reply["id"], "request-7");
    assert_ne!(reply["result"]["isError"], true);
    assert_eq!(text(&reply), "Take the scenic train");
    let requests = rig.api.all();
    assert_eq!(requests[0].path, CREATE);
    assert_eq!(requests[0].method, http::Method::POST);
    let created = rig.creates();
    assert_eq!(created.len(), 1);
    assert_eq!(
        created[0].body["input"],
        json!({"prompt": "Plan a train journey"})
    );
    assert!(created[0].body["endpoint"].is_null() || created[0].body["endpoint"] == "stable");
    assert!(!created[0].headers["idempotency-key"].as_bytes().is_empty());
    assert_eq!(requests.last().unwrap().path, format!("/v1/tasks/{CHILD}"));
    for seen in &requests {
        assert_eq!(
            seen.headers[http::header::AUTHORIZATION],
            "Bearer agents-test-task-token"
        );
    }
    assert!(!requests.iter().any(|seen| seen.path.ends_with(":cancel")));
}

#[tokio::test]
async fn successful_call_without_text_returns_the_result_json() {
    let result = json!({"route": ["Paris", "Lyon"], "transfers": 0});
    let rig = Rig::new(task(PARENT), "succeeded", result.clone(), false).await;
    let reply = rig.rpc(call(json!(3))).await;
    assert_ne!(reply["result"]["isError"], true);
    assert_eq!(serde_json::from_str::<Value>(text(&reply)).unwrap(), result);
}

#[tokio::test]
async fn every_unsuccessful_terminal_state_is_an_error_result_with_failure_details() {
    for state in [
        "needs_review",
        "failed",
        "canceled",
        "timed_out",
        "lost",
        "rejected",
    ] {
        let rig = Rig::new(task(PARENT), state, Value::Null, false).await;
        let reply = rig.rpc(call(json!(4))).await;
        assert_eq!(reply["result"]["isError"], true, "{state}: {reply}");
        let message = text(&reply);
        assert!(message.contains(state), "{message}");
        if state == "needs_review" {
            assert!(message.contains("needs_credentials"), "{message}");
            assert!(
                message.contains("Travel provider credentials are missing"),
                "{message}"
            );
        } else {
            assert!(message.contains("agent_error"), "{message}");
            assert!(message.contains("specialist could not finish"), "{message}");
        }
        assert!(
            !rig.api
                .all()
                .iter()
                .any(|seen| seen.path.ends_with(":cancel"))
        );
    }
}

#[tokio::test]
async fn idempotency_key_is_stable_for_retries_and_scoped_to_workload_and_mcp_id() {
    let first_key = {
        let rig = Rig::new(task(PARENT), "succeeded", json!({"text": "done"}), false).await;
        rig.rpc(call(json!(8))).await;
        rig.rpc(call(json!(8))).await;
        rig.rpc(call(json!(9))).await;
        let creates = rig.creates();
        assert_eq!(creates.len(), 3);
        let keys: Vec<_> = creates
            .iter()
            .map(|seen| seen.headers["idempotency-key"].to_str().unwrap())
            .collect();
        assert_eq!(keys[0], keys[1]);
        assert_ne!(keys[0], keys[2]);
        keys[0].to_owned()
    };
    let rig = Rig::new(
        task(OTHER_PARENT),
        "succeeded",
        json!({"text": "done"}),
        false,
    )
    .await;
    rig.rpc(call(json!(8))).await;
    assert_ne!(rig.creates()[0].headers["idempotency-key"], first_key);
}

#[tokio::test]
async fn session_workload_uses_minted_org_and_project_without_reading_the_parent() {
    let rig = Rig::new(
        Workload::Session(PARENT.parse().unwrap()),
        "succeeded",
        json!({"text": "session child"}),
        false,
    )
    .await;
    let reply = rig.rpc(call(json!(10))).await;
    assert_eq!(text(&reply), "session child");
    assert_eq!(rig.api.all()[0].path, CREATE);
    assert!(
        !rig.api
            .all()
            .iter()
            .any(|seen| seen.path == rig.api.parent_path)
    );
    assert_eq!(rig.creates().len(), 1);
}

#[tokio::test]
async fn dropping_the_json_response_body_cancels_the_child_task() {
    let rig = Rig::new(
        task(PARENT),
        "succeeded",
        json!({"text": "never delivered"}),
        true,
    )
    .await;
    let response = rig.post(call(json!(11))).await;
    assert_eq!(response.status(), StatusCode::OK);
    rig.api
        .wait_for(http::Method::GET, &format!("/v1/tasks/{CHILD}/events"))
        .await;
    drop(response.into_body());
    rig.api
        .wait_for(http::Method::POST, &format!("/v1/tasks/{CHILD}:cancel"))
        .await;
    let cancelled: Vec<_> = rig
        .api
        .all()
        .into_iter()
        .filter(|seen| seen.path.ends_with(":cancel"))
        .collect();
    assert_eq!(cancelled.len(), 1);
    assert_eq!(
        cancelled[0].headers[http::header::AUTHORIZATION],
        "Bearer agents-test-task-token"
    );
}

#[tokio::test]
async fn disconnecting_the_tcp_client_cancels_the_child_task() {
    use tokio::io::AsyncWriteExt;

    let rig = Rig::new(
        task(PARENT),
        "succeeded",
        json!({"text": "never delivered"}),
        true,
    )
    .await;
    let body = serde_json::to_vec(&call(json!(12))).unwrap();
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", ports::MCP))
        .await
        .unwrap();
    let headers = format!(
        "POST /agents/mcp HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nMcp-Session-Id: {}\r\nContent-Length: {}\r\n\r\n",
        ports::MCP,
        rig.session,
        body.len()
    );
    stream.write_all(headers.as_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
    rig.api
        .wait_for(http::Method::GET, &format!("/v1/tasks/{CHILD}/events"))
        .await;
    drop(stream);
    rig.api
        .wait_for(http::Method::POST, &format!("/v1/tasks/{CHILD}:cancel"))
        .await;
    let cancelled: Vec<_> = rig
        .api
        .all()
        .into_iter()
        .filter(|seen| seen.path.ends_with(":cancel"))
        .collect();
    assert_eq!(cancelled.len(), 1);
    assert_eq!(
        cancelled[0].headers[http::header::AUTHORIZATION],
        "Bearer agents-test-task-token"
    );
}

#[tokio::test]
async fn separately_initialized_mcp_sessions_have_distinct_idempotency_keys() {
    let rig = Rig::new(task(PARENT), "succeeded", json!({"text": "done"}), false).await;
    rig.rpc(call(json!(8))).await;
    let other_session = rig.initialize().await;
    assert_ne!(other_session, rig.session);
    let response = rig
        .post_with_session(call(json!(8)), Some(&other_session))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = tokio::time::timeout(WAIT, response.into_body().collect())
        .await
        .unwrap()
        .unwrap()
        .to_bytes();
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(text(&reply), "done");
    let creates = rig.creates();
    assert_eq!(creates.len(), 2);
    assert_ne!(
        creates[0].headers["idempotency-key"],
        creates[1].headers["idempotency-key"]
    );
}

#[tokio::test]
async fn tool_calls_require_a_known_initialized_mcp_session() {
    let rig = Rig::new(task(PARENT), "succeeded", Value::Null, false).await;
    let missing = rig.post_with_session(call(json!(20)), None).await;
    assert_eq!(missing.status(), StatusCode::BAD_REQUEST);
    let _ = missing.into_body().collect().await.unwrap();
    let unknown = rig
        .post_with_session(call(json!(21)), Some("unknown-session"))
        .await;
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    let _ = unknown.into_body().collect().await.unwrap();
    assert!(rig.api.all().is_empty());
}

#[tokio::test]
async fn permanent_event_following_errors_cancel_child_without_retrying() {
    for status in [
        StatusCode::UNAUTHORIZED,
        StatusCode::FORBIDDEN,
        StatusCode::NOT_FOUND,
    ] {
        let rig = Rig::new(task(PARENT), "running", Value::Null, true).await;
        rig.api.events.lock().push_back(EventReply::Status(status));
        let reply = rig.rpc(call(json!(30))).await;
        assert_eq!(reply["result"]["isError"], true);
        assert!(text(&reply).contains(status.as_str()), "{reply}");
        let requests = rig.api.all();
        assert_eq!(
            requests
                .iter()
                .filter(|seen| seen.path.ends_with("/events"))
                .count(),
            1
        );
        assert_eq!(
            requests
                .iter()
                .filter(|seen| seen.path.ends_with(":cancel"))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn transient_event_failures_reconnect_from_last_complete_event() {
    for fault in [
        EventReply::Status(StatusCode::SERVICE_UNAVAILABLE),
        EventReply::Interrupted,
    ] {
        let rig = Rig::new(
            task(PARENT),
            "succeeded",
            json!({"text": "recovered"}),
            false,
        )
        .await;
        let interrupted = matches!(&fault, EventReply::Interrupted);
        rig.api.events.lock().push_back(fault);
        let reply = rig.rpc(call(json!(31))).await;
        assert_ne!(reply["result"]["isError"], true, "{reply}");
        assert_eq!(text(&reply), "recovered");
        let requests = rig.api.all();
        let events: Vec<_> = requests
            .iter()
            .filter(|seen| seen.path.ends_with("/events"))
            .collect();
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[1].headers["last-event-id"],
            if interrupted { "1" } else { "" }
        );
        assert!(!requests.iter().any(|seen| seen.path.ends_with(":cancel")));
        assert_eq!(rig.creates().len(), 1);
    }
}

#[tokio::test]
async fn snapshot_failure_after_terminal_event_does_not_cancel_finished_child() {
    let rig = Rig::new(task(PARENT), "failed", Value::Null, false).await;
    *rig.api.snapshot_status.lock() = Some(StatusCode::FORBIDDEN);
    let reply = rig.rpc(call(json!(32))).await;
    assert_eq!(reply["result"]["isError"], true);
    assert!(
        !rig.api
            .all()
            .iter()
            .any(|seen| seen.path.ends_with(":cancel"))
    );
}

#[tokio::test]
async fn final_snapshot_error_cancels_child_still_running() {
    let rig = Rig::new(task(PARENT), "running", Value::Null, true).await;
    rig.api.events.lock().push_back(EventReply::End);
    *rig.api.snapshot_status.lock() = Some(StatusCode::FORBIDDEN);
    let reply = rig.rpc(call(json!(33))).await;
    assert_eq!(reply["result"]["isError"], true);
    assert_eq!(
        rig.api
            .all()
            .iter()
            .filter(|seen| seen.path.ends_with(":cancel"))
            .count(),
        1
    );
}

#[tokio::test]
async fn api_problem_details_reach_tool_errors_without_headers_or_extra_fields() {
    let rig = Rig::new(task(PARENT), "running", Value::Null, true).await;
    *rig.api.create_problem.lock() = Some(json!({
        "detail": "input.prompt is required",
        "internal": "response-body-secret"
    }));
    let reply = rig.rpc(call(json!(34))).await;
    assert_eq!(reply["result"]["isError"], true);
    let message = text(&reply);
    assert!(message.contains("422"), "{message}");
    assert!(message.contains("input.prompt is required"), "{message}");
    for secret in [
        "response-header-secret",
        "response-body-secret",
        "agents-test-task-token",
    ] {
        assert!(!message.contains(secret), "{message}");
    }
    assert!(
        !rig.api
            .all()
            .iter()
            .any(|seen| seen.path.ends_with(":cancel"))
    );
}

#[tokio::test]
async fn disconnect_during_event_retry_still_cancels_child() {
    let rig = Rig::new(task(PARENT), "running", Value::Null, true).await;
    rig.api
        .events
        .lock()
        .extend((0..20).map(|_| EventReply::Status(StatusCode::SERVICE_UNAVAILABLE)));
    let response = rig.post(call(json!(35))).await;
    rig.api
        .wait_for(http::Method::GET, &format!("/v1/tasks/{CHILD}/events"))
        .await;
    drop(response.into_body());
    rig.api
        .wait_for(http::Method::POST, &format!("/v1/tasks/{CHILD}:cancel"))
        .await;
    assert_eq!(
        rig.api
            .all()
            .iter()
            .filter(|seen| seen.path.ends_with(":cancel"))
            .count(),
        1
    );
}
