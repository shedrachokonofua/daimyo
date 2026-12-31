//! The tool permission policy engine end to end (§9.4).
//!
//! These tests drive the sidecar's MCP port against a fake MCP server and a
//! fake Daimyo API, so the whole `ask` path is exercised: the sidecar parks
//! the call on an approval, polls it, and forwards or refuses the call on the
//! resolution. They cover what the acceptance list names — a denied tool is
//! hidden and refused, an `ask` parks and resumes on approve, a rejection
//! returns the approver's note to the agent, an unresolved approval expires
//! into a denial, and an org-level `deny` beats an agent-level `allow`.
//!
//! The sidecar binds fixed ports, so every test here holds [`SERVER`].

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use daimyo_types::contract::ports;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::tool_policy::{
    McpTool, ToolPolicies, ToolPolicy, ToolPolicyContext, ToolPolicyEntry,
};
use http_body_util::{BodyExt, Full};
use hyper::{Request, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::config::SidecarConfig;
use crate::test_support::SERVER;

/// The task every test's grants file names.
const TASK: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

/// The mcp grant name the tests' tools are served under.
const GRANT: &str = "deskplane";

/// One approval the fake API holds.
#[derive(Clone, Debug)]
struct Approval {
    state: String,
    tool: String,
    policy: String,
    decision: Option<String>,
    note: Option<String>,
    expires_at: DateTime<Utc>,
}

/// The fake Daimyo API: it parks, polls and audits exactly the three routes
/// the sidecar calls (§9.4), and the tests resolve approvals through it.
#[derive(Debug)]
pub(crate) struct Api {
    approvals: Mutex<HashMap<String, Approval>>,
    audits: Mutex<Vec<Value>>,
    audit_status: Mutex<StatusCode>,
    counter: Mutex<u64>,
    /// How long an approval stays open before the API expires it.
    timeout: Duration,
    /// Polls answered so far, injected failures included.
    polls: Mutex<usize>,
    /// Statuses the next polls answer with, before the real answer.
    poll_failures: Mutex<Vec<StatusCode>>,
}

impl Api {
    pub(crate) fn new(timeout: Duration) -> Arc<Self> {
        Arc::new(Self {
            approvals: Mutex::new(HashMap::new()),
            audits: Mutex::new(Vec::new()),
            audit_status: Mutex::new(StatusCode::OK),
            counter: Mutex::new(0),
            timeout,
            polls: Mutex::new(0),
            poll_failures: Mutex::new(Vec::new()),
        })
    }

    /// Makes the next polls answer with `statuses`, one per poll, in order.
    async fn fail_polls(&self, statuses: &[StatusCode]) {
        self.poll_failures.lock().await.extend_from_slice(statuses);
    }

    /// How many polls the sidecar has made.
    async fn poll_count(&self) -> usize {
        *self.polls.lock().await
    }

    /// Resolves an open approval, as `POST /v1/approvals/{id}:resolve` would.
    pub(crate) async fn resolve(&self, decision: &str, note: Option<&str>) -> String {
        let id = self
            .approvals
            .lock()
            .await
            .iter()
            .find(|(_, approval)| approval.state == "open")
            .map(|(id, _)| id.clone())
            .expect("an open approval to resolve");
        self.settle(&id, "resolved", Some(decision), note).await;
        id
    }

    /// Sets an approval's terminal state.
    async fn settle(&self, id: &str, state: &str, decision: Option<&str>, note: Option<&str>) {
        let mut approvals = self.approvals.lock().await;
        if let Some(approval) = approvals.get_mut(id) {
            approval.state = state.to_owned();
            approval.decision = decision.map(str::to_owned);
            approval.note = note.map(str::to_owned);
        }
    }

    /// Waits until one approval is open, returning its id.
    pub(crate) async fn wait_open(&self) -> String {
        for _ in 0..200 {
            if let Some(id) = self
                .approvals
                .lock()
                .await
                .iter()
                .find(|(_, approval)| approval.state == "open")
                .map(|(id, _)| id.clone())
            {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("no approval was ever parked");
    }

    /// The audit records the sidecar wrote.
    pub(crate) async fn audits(&self) -> Vec<Value> {
        self.audits.lock().await.clone()
    }
}

/// `POST /v1/tasks/{task}/tool-approvals`.
async fn park(State(api): State<Arc<Api>>, body: axum::Json<Value>) -> axum::Json<Value> {
    let tool = body.get("tool").and_then(Value::as_str).unwrap_or("");
    if api.approvals.lock().await.values().any(|approval| {
        approval.tool == tool
            && approval.state == "resolved"
            && approval.decision.as_deref() == Some("allow_session")
    }) {
        return axum::Json(json!({ "allowed": true }));
    }
    let mut counter = api.counter.lock().await;
    *counter += 1;
    let id = format!("01APPROVAL{counter:016}");
    api.approvals.lock().await.insert(
        id.clone(),
        Approval {
            state: "open".into(),
            tool: tool.to_owned(),
            policy: body["policy"].as_str().unwrap().to_owned(),
            decision: None,
            note: None,
            expires_at: Utc::now() + chrono::Duration::from_std(api.timeout).unwrap(),
        },
    );
    drop(counter);
    tracing::debug!(tool, approval = %id, "fake API parked a tool call");
    axum::Json(json!({ "approvalId": id, "allowed": false }))
}

/// `GET /v1/tasks/{task}/tool-approvals/{approval}`.
async fn poll(
    State(api): State<Arc<Api>>,
    Path((_, approval)): Path<(String, String)>,
) -> axum::response::Response {
    *api.polls.lock().await += 1;
    let injected = {
        let mut failures = api.poll_failures.lock().await;
        (!failures.is_empty()).then(|| failures.remove(0))
    };
    if let Some(status) = injected {
        return status.into_response();
    }
    let mut approvals = api.approvals.lock().await;
    if let Some(row) = approvals.get_mut(&approval)
        && row.state == "open"
        && Utc::now() >= row.expires_at
    {
        // The real API expires an open approval on the poll that finds it
        // past its timeout (§9.4).
        row.state = "expired".into();
    }
    let row = approvals.get(&approval).expect("a parked approval");
    axum::Json(json!({
        "id": approval,
        "state": row.state,
        "decision": row.decision,
        "note": row.note,
    }))
    .into_response()
}

/// `POST /v1/tasks/{task}/tool-calls`.
async fn audit(State(api): State<Arc<Api>>, body: axum::Json<Value>) -> StatusCode {
    api.audits.lock().await.push(body.0);
    *api.audit_status.lock().await
}

/// Starts the fake Daimyo API and returns its base URL.
pub(crate) async fn spawn_api(api: Arc<Api>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let app = axum::Router::new()
        .route("/v1/tasks/{task}/tool-approvals", post(park))
        .route("/v1/tasks/{task}/tool-approvals/{approval}", get(poll))
        .route("/v1/tasks/{task}/tool-calls", post(audit))
        .with_state(api);
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    base
}

/// The tools the fake MCP server lists; one is denied, one asks, one allows.
const TOOLS: [&str; 3] = ["desktop_open", "desktop_delete", "desktop_screenshot"];

/// What the fake MCP server saw.
#[derive(Default)]
struct Upstream {
    calls: Mutex<Vec<String>>,
}

/// Handles one MCP request: `tools/list` and `tools/call`.
async fn mcp(State(upstream): State<Arc<Upstream>>, body: axum::Json<Value>) -> axum::Json<Value> {
    let id = body.get("id").cloned().unwrap_or(Value::Null);
    match body.get("method").and_then(Value::as_str) {
        Some("tools/list") => axum::Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "tools": TOOLS.map(|name| json!({ "name": name })) },
        })),
        Some("tools/call") => {
            let name = body
                .pointer("/params/name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            upstream.calls.lock().await.push(name);
            axum::Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "content": [{ "type": "text", "text": "done" }] },
            }))
        }
        _ => axum::Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
    }
}

/// Starts the fake MCP server and returns its base URL.
async fn spawn_upstream(upstream: Arc<Upstream>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let app = axum::Router::new()
        .route("/mcp", post(mcp))
        .with_state(upstream);
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    base
}

/// One grants file: an mcp grant for the fake server, the Daimyo API grant
/// the sidecar parks and audits through, and the policy block under test.
fn grants(mcp: &str, api: &str, policies: ToolPolicies, tools: Option<Vec<McpTool>>) -> GrantsFile {
    GrantsFile {
        ask_user: None,
        agent_call_limits: Default::default(),
        background_calls: false,
        workload: daimyo_types::workload::Workload::Task(TASK.parse().unwrap()),
        grants: vec![
            IssuedGrant::Mcp {
                name: GRANT.into(),
                upstream: format!("{mcp}/mcp").parse().unwrap(),
                credential: None,
                tools,
                files: None,
            },
            IssuedGrant::DaimyoApi {
                name: "daimyo_api".into(),
                upstream: api.parse().unwrap(),
                token: SecretString::new("task-token"),
            },
        ],
        tool_policies: Some(policies),
        journal: None,
        memory: None,
        calls: vec![],
        swarm: None,
        session_alarms: false,
        org: None,
        sandboxes: Vec::new(),
        data_stores: Vec::new(),
        revoked: false,
        effective_grant_digest: None,
    }
}

pub(crate) fn context() -> ToolPolicyContext {
    ToolPolicyContext {
        org: "qa".into(),
        project: "e2e".into(),
        agent: "researcher".into(),
        id: TASK.into(),
        workload_kind: daimyo_types::workload::WorkloadKind::Task,
        session: None,
    }
}

fn policies(
    org: Vec<ToolPolicyEntry>,
    mcp_tools: Option<Vec<McpTool>>,
) -> (ToolPolicies, Option<Vec<McpTool>>) {
    (
        ToolPolicies {
            org,
            harness: Vec::new(),
            approval_timeout_secs: 600,
            context: context(),
        },
        mcp_tools,
    )
}

fn entry(name: &str, policy: ToolPolicy) -> McpTool {
    McpTool::Entry(ToolPolicyEntry {
        name: name.to_owned(),
        policy,
        when: None,
        read_only: false,
    })
}

/// A sidecar a test started. Dropping it cancels the server and joins its
/// thread, so the fixed ports are free for the next test: a sidecar left
/// running would keep answering with the previous test's grants.
struct Running {
    shutdown: CancellationToken,
    handle: Option<crate::bin_tests::ServerHandle>,
    _lock: tokio::sync::MutexGuard<'static, ()>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Starts a sidecar serving `grants` and waits for readiness.
async fn start(grants: GrantsFile) -> Running {
    let lock = SERVER.lock().await;
    let config = SidecarConfig::from_grants(grants).unwrap();
    let shutdown = CancellationToken::new();
    let handle = tokio::task::spawn_blocking({
        let shutdown = shutdown.clone();
        move || crate::bin_tests::spawn_server(config, shutdown)
    })
    .await
    .unwrap();
    let ready = format!("http://127.0.0.1:{}/readyz", ports::READINESS);
    for _ in 0..200 {
        if let Ok(response) = client().get(ready.parse::<hyper::Uri>().unwrap()).await
            && response.status() == StatusCode::OK
        {
            return Running {
                shutdown,
                handle: Some(handle),
                _lock: lock,
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("sidecar never became ready");
}

fn client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

/// POSTs one JSON-RPC request to the sidecar's MCP port and reads the whole
/// JSON answer.
async fn rpc(body: Value) -> Value {
    let request = Request::builder()
        .method(hyper::http::Method::POST)
        .uri(format!("http://127.0.0.1:{}/{GRANT}/mcp", ports::MCP))
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();
    let response = client()
        .request(request)
        .await
        .expect("the sidecar answers");
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap_or_else(|err| {
        panic!(
            "the sidecar answered {status} with a body that is not JSON: {:?} ({err})",
            String::from_utf8_lossy(&bytes)
        )
    })
}

/// One `tools/call` request body.
fn call(id: u64, tool: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": { "name": tool, "arguments": { "target": "browser" } },
    })
}

/// A `tools/list` request body.
fn list() -> Value {
    json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" })
}

/// The tool names a `tools/list` answer carries.
fn listed(answer: &Value) -> Vec<String> {
    answer
        .pointer("/result/tools")
        .and_then(Value::as_array)
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| tool.get("name").and_then(Value::as_str))
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

/// A denied tool is hidden from `tools/list` and refused on `tools/call`
/// without ever reaching the server (§9.4).
#[tokio::test]
async fn deny_hides_the_tool_and_refuses_the_call() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let (api_url, mcp_url) = (
        spawn_api(api.clone()).await,
        spawn_upstream(upstream.clone()).await,
    );
    // The fake server answers a direct request from this runtime, so a later
    // 502 is the sidecar's connection to it, not a dead fake.
    let direct = Request::builder()
        .method(hyper::http::Method::POST)
        .uri(format!("{mcp_url}/mcp"))
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(&list()).unwrap())))
        .unwrap();
    let direct = client()
        .request(direct)
        .await
        .expect("the fake MCP answers a direct request");
    let bytes = direct.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        listed(&serde_json::from_slice(&bytes).unwrap()).len(),
        3,
        "the fake MCP lists its tools directly"
    );
    let (policies, tools) = policies(
        Vec::new(),
        Some(vec![
            entry("desktop_open", ToolPolicy::Allow),
            entry("desktop_delete", ToolPolicy::Deny),
            entry("desktop_screenshot", ToolPolicy::Allow),
        ]),
    );
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;

    let names = listed(&rpc(list()).await);
    assert_eq!(
        names,
        ["desktop_open", "desktop_screenshot"],
        "the denied tool is hidden"
    );

    let answer = rpc(call(7, "desktop_delete")).await;
    assert_eq!(answer["id"], json!(7));
    assert_eq!(
        answer["error"]["code"],
        json!(crate::mcp::TOOL_POLICY_DENIED)
    );
    assert!(
        answer["error"]["message"]
            .as_str()
            .unwrap()
            .contains("desktop_delete"),
        "{answer}"
    );
    assert!(
        upstream.calls.lock().await.is_empty(),
        "a denied call never reaches the server"
    );
    let audits = api.audits().await;
    assert_eq!(audits.len(), 1, "the denial is audited");
    assert_eq!(audits[0]["decision"], json!("deny"));
    assert_eq!(audits[0]["tool"], json!("desktop_delete"));
}

/// An `ask` tool parks the call until a person allows it, and the call then
/// reaches the server (§9.4).
#[tokio::test]
async fn ask_parks_the_call_and_resumes_on_approve() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let (api_url, mcp_url) = (
        spawn_api(api.clone()).await,
        spawn_upstream(upstream.clone()).await,
    );
    let (policies, tools) = policies(
        Vec::new(),
        Some(vec![entry("desktop_open", ToolPolicy::Ask)]),
    );
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;

    // The call blocks in the sidecar until the approval resolves.
    let answer = tokio::spawn(async move { rpc(call(3, "desktop_open")).await });
    let approval = api.wait_open().await;
    assert!(
        upstream.calls.lock().await.is_empty(),
        "the call is parked, not forwarded"
    );
    api.resolve("allow_once", None).await;
    let answer = answer.await.unwrap();
    assert_eq!(answer["id"], json!(3));
    assert_eq!(
        answer["result"]["content"][0]["text"],
        json!("done"),
        "{answer}"
    );
    assert_eq!(upstream.calls.lock().await.as_slice(), ["desktop_open"]);
    let audits = api.audits().await;
    assert_eq!(audits.len(), 1);
    assert_eq!(
        audits[0]["policy"],
        json!(format!("approval:{approval}=allow_once"))
    );
    assert_eq!(audits[0]["decision"], json!("allow"));
}

/// A transient approval-poll failure never decides a call: the API fails
/// twice with 503, then answers `approved`, and the call reaches the server
/// (§9.4).
#[tokio::test]
async fn a_transient_poll_failure_is_retried_until_the_approval_answers() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let (api_url, mcp_url) = (
        spawn_api(api.clone()).await,
        spawn_upstream(upstream.clone()).await,
    );
    let (policies, tools) = policies(
        Vec::new(),
        Some(vec![entry("desktop_open", ToolPolicy::Ask)]),
    );
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;
    api.fail_polls(&[StatusCode::SERVICE_UNAVAILABLE, StatusCode::BAD_GATEWAY])
        .await;
    let answer = tokio::spawn(async move { rpc(call(3, "desktop_open")).await });
    api.wait_open().await;
    api.resolve("allow_once", None).await;
    let answer = answer.await.unwrap();
    assert_eq!(
        answer["result"]["content"][0]["text"],
        json!("done"),
        "{answer}"
    );
    assert_eq!(upstream.calls.lock().await.as_slice(), ["desktop_open"]);
    assert_eq!(
        api.poll_count().await,
        3,
        "two failed polls, then the approved one"
    );
}

/// A definitive poll refusal (4xx) fails the call closed at once, without a
/// retry and without reaching the server (§9.4).
#[tokio::test]
async fn a_forbidden_poll_is_refused_at_once() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let (api_url, mcp_url) = (
        spawn_api(api.clone()).await,
        spawn_upstream(upstream.clone()).await,
    );
    let (policies, tools) = policies(
        Vec::new(),
        Some(vec![entry("desktop_open", ToolPolicy::Ask)]),
    );
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;
    api.fail_polls(&[StatusCode::FORBIDDEN]).await;
    let answer = rpc(call(3, "desktop_open")).await;
    assert!(answer.get("error").is_some(), "{answer}");
    assert!(
        upstream.calls.lock().await.is_empty(),
        "a refused call never reaches the server"
    );
    assert_eq!(api.poll_count().await, 1, "no retry after a 4xx");
}

/// A rejection returns the approver's note to the agent, and the call never
/// reaches the server (§9.4).
#[tokio::test]
async fn a_rejection_returns_the_note_to_the_agent() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let (api_url, mcp_url) = (
        spawn_api(api.clone()).await,
        spawn_upstream(upstream.clone()).await,
    );
    let (policies, tools) = policies(
        Vec::new(),
        Some(vec![entry("desktop_open", ToolPolicy::Ask)]),
    );
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;

    let answer = tokio::spawn(async move { rpc(call(9, "desktop_open")).await });
    let approval = api.wait_open().await;
    api.resolve("deny", Some("not while the deploy is running"))
        .await;
    let answer = answer.await.unwrap();
    assert_eq!(
        answer["error"]["code"],
        json!(crate::mcp::TOOL_POLICY_DENIED)
    );
    let message = answer["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("not while the deploy is running"),
        "the agent sees the approver's note: {message}"
    );
    assert!(upstream.calls.lock().await.is_empty());
    let audits = api.audits().await;
    assert_eq!(audits.len(), 1);
    assert_eq!(
        audits[0]["policy"],
        json!(format!("approval:{approval}=deny"))
    );
    assert_eq!(audits[0]["decision"], json!("deny"));
}

/// An approval nobody resolves expires into a denial, and the task keeps
/// running: the answer is a refusal, not a hung call (§9.4).
#[tokio::test]
async fn an_unresolved_approval_expires_into_a_denial() {
    // The API expires the approval after a second; the sidecar polls until
    // it reads that back.
    let api = Api::new(Duration::from_secs(1));
    let upstream = Arc::new(Upstream::default());
    let (api_url, mcp_url) = (
        spawn_api(api.clone()).await,
        spawn_upstream(upstream.clone()).await,
    );
    let (mut policies, tools) = policies(
        Vec::new(),
        Some(vec![entry("desktop_open", ToolPolicy::Ask)]),
    );
    policies.approval_timeout_secs = 1;
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;

    let answer = rpc(call(4, "desktop_open")).await;
    assert_eq!(answer["jsonrpc"], json!("2.0"));
    assert_eq!(answer["id"], json!(4));
    assert!(answer.get("error").is_none(), "{answer}");
    assert_eq!(answer["result"]["isError"], json!(true));
    assert_eq!(answer["result"]["content"][0]["type"], json!("text"));
    assert_eq!(
        answer["result"]["content"][0]["text"],
        json!("approval expired: no decision before the approval timeout")
    );
    let audits = api.audits().await;
    assert_eq!(audits.len(), 1);
    let approval = api.approvals.lock().await.keys().next().unwrap().clone();
    assert_eq!(
        audits[0]["policy"],
        json!(format!("approval:{approval}=expired"))
    );
    assert_eq!(audits[0]["decision"], json!("deny"));
    assert_eq!(
        listed(&rpc(list()).await).len(),
        1,
        "the sidecar still answers after expiry"
    );
    assert!(upstream.calls.lock().await.is_empty());
}

/// An org-level `deny` beats an agent-level `allow` on the same tool (§9.4).
#[tokio::test]
async fn an_org_deny_beats_an_agent_allow() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let (api_url, mcp_url) = (
        spawn_api(api.clone()).await,
        spawn_upstream(upstream.clone()).await,
    );
    let (policies, tools) = policies(
        vec![ToolPolicyEntry {
            name: "*delete*".into(),
            policy: ToolPolicy::Deny,
            when: None,
            read_only: false,
        }],
        // The grant allowlists all three and allows the delete tool; the
        // org's `*delete*` denial must still win (§9.4).
        Some(vec![
            entry("desktop_open", ToolPolicy::Allow),
            entry("desktop_delete", ToolPolicy::Allow),
            entry("desktop_screenshot", ToolPolicy::Allow),
        ]),
    );
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;

    assert_eq!(
        listed(&rpc(list()).await),
        ["desktop_open", "desktop_screenshot"],
        "the org denial hides the tool the agent allowed"
    );
    let answer = rpc(call(5, "desktop_delete")).await;
    assert_eq!(
        answer["error"]["code"],
        json!(crate::mcp::TOOL_POLICY_DENIED)
    );
    assert!(upstream.calls.lock().await.is_empty());
    let audits = api.audits().await;
    assert_eq!(
        audits[0]["policy"],
        json!("org:*delete*=deny"),
        "{audits:?}"
    );
}

/// A tool no entry names on a grant without an allowlist asks by default,
/// and an allowed call is audited (§9.4).
#[tokio::test]
async fn an_unlisted_tool_asks_and_an_allowed_call_is_audited() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let (api_url, mcp_url) = (
        spawn_api(api.clone()).await,
        spawn_upstream(upstream.clone()).await,
    );
    let (policies, tools) = policies(
        Vec::new(),
        Some(vec![entry("desktop_open", ToolPolicy::Allow)]),
    );
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;

    let answer = rpc(call(2, "desktop_open")).await;
    assert_eq!(
        answer["result"]["content"][0]["text"],
        json!("done"),
        "{answer}"
    );
    let audits = api.audits().await;
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0]["decision"], json!("allow"));
    assert_eq!(audits[0]["policy"], json!("agent:desktop_open=allow"));

    // `desktop_screenshot` has no entry: the allowlist denies it before any
    // policy is consulted (§9.1).
    let answer = rpc(call(8, "desktop_screenshot")).await;
    assert_eq!(answer["error"]["code"], json!(crate::mcp::TOOL_DENIED));
}

#[tokio::test]
async fn a_tools_less_mcp_grant_parks_with_the_default_policy() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let api_url = spawn_api(api.clone()).await;
    let mcp_url = spawn_upstream(upstream.clone()).await;
    let (policies, tools) = policies(Vec::new(), None);
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;
    let answer = tokio::spawn(async move { rpc(call(12, "desktop_open")).await });
    let approval = api.wait_open().await;
    assert!(upstream.calls.lock().await.is_empty());
    assert_eq!(
        api.approvals.lock().await[&approval].policy,
        "default:mcp-ask"
    );
    api.resolve("allow_once", None).await;
    assert_eq!(
        answer.await.unwrap()["result"]["content"][0]["text"],
        json!("done")
    );
    let audits = api.audits().await;
    assert_eq!(audits.len(), 1);
    assert_eq!(
        audits[0]["policy"],
        json!(format!("approval:{approval}=allow_once"))
    );
}

#[tokio::test]
async fn a_session_allowed_call_is_audited_without_another_approval() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let api_url = spawn_api(api.clone()).await;
    let mcp_url = spawn_upstream(upstream.clone()).await;
    let (policies, tools) = policies(
        Vec::new(),
        Some(vec![entry("desktop_open", ToolPolicy::Ask)]),
    );
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;
    let answer = tokio::spawn(async move { rpc(call(13, "desktop_open")).await });
    let approval = api.wait_open().await;
    api.resolve("allow_session", None).await;
    assert_eq!(
        answer.await.unwrap()["result"]["content"][0]["text"],
        json!("done")
    );
    assert_eq!(
        rpc(call(14, "desktop_open")).await["result"]["content"][0]["text"],
        json!("done")
    );
    assert_eq!(api.approvals.lock().await.len(), 1);
    assert_eq!(upstream.calls.lock().await.len(), 2);
    let audits = api.audits().await;
    assert_eq!(audits.len(), 2, "one audit post per decision");
    assert_eq!(
        audits[0]["policy"],
        json!(format!("approval:{approval}=allow_session"))
    );
    assert_eq!(audits[1]["policy"], json!("session-allow"));
    assert_eq!(audits[1]["decision"], json!("allow"));
    *api.audit_status.lock().await = StatusCode::SERVICE_UNAVAILABLE;
    let refused = rpc(call(15, "desktop_open")).await;
    assert_eq!(
        refused["error"]["code"],
        json!(crate::mcp::TOOL_POLICY_UNAVAILABLE)
    );
    assert_eq!(
        upstream.calls.lock().await.len(),
        2,
        "an unaudited session allow never forwards"
    );
}

#[tokio::test]
async fn an_unaudited_person_allow_is_refused() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let api_url = spawn_api(api.clone()).await;
    let mcp_url = spawn_upstream(upstream.clone()).await;
    let (policies, tools) = policies(
        Vec::new(),
        Some(vec![entry("desktop_open", ToolPolicy::Ask)]),
    );
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;
    let answer = tokio::spawn(async move { rpc(call(16, "desktop_open")).await });
    api.wait_open().await;
    *api.audit_status.lock().await = StatusCode::SERVICE_UNAVAILABLE;
    api.resolve("allow_once", None).await;
    let refused = answer.await.unwrap();
    assert_eq!(
        refused["error"]["code"],
        json!(crate::mcp::TOOL_POLICY_UNAVAILABLE)
    );
    assert!(upstream.calls.lock().await.is_empty());
}

/// An `ask` call whose arguments are too large to park is refused with that
/// reason, not parked and not forwarded (§9.4).
#[tokio::test]
async fn an_ask_with_oversize_arguments_is_refused_with_the_reason() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let api_url = spawn_api(api.clone()).await;
    let mcp_url = spawn_upstream(upstream.clone()).await;
    let (policies, tools) = policies(
        Vec::new(),
        Some(vec![entry("desktop_open", ToolPolicy::Ask)]),
    );
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;
    let content = "a".repeat(daimyo_types::tool_policy::TOOL_APPROVAL_BODY_LIMIT);
    let refused = rpc(json!({
        "jsonrpc": "2.0",
        "id": 17,
        "method": "tools/call",
        "params": { "name": "desktop_open", "arguments": { "content": content } },
    }))
    .await;
    assert_eq!(
        refused["error"]["code"],
        json!(crate::mcp::TOOL_POLICY_UNAVAILABLE),
        "{}",
        refused["error"]
    );
    let message = refused["error"]["message"].as_str().unwrap();
    assert!(
        message.starts_with(
            "tool 'desktop_open' was refused: the approval request was rejected: 413 payload too large"
        ),
        "{message}"
    );
    assert!(api.approvals.lock().await.is_empty(), "nothing was parked");
    assert!(upstream.calls.lock().await.is_empty());
}

/// POSTs one built-in call to the decision port, as Claude Code's hook does,
/// and reads the decision.
async fn builtin(tool: &str) -> Value {
    let request = Request::builder()
        .method(hyper::http::Method::POST)
        .uri(format!("http://127.0.0.1:{}/permission", ports::DECISION))
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(&json!({"tool": tool, "args": {}})).unwrap(),
        )))
        .unwrap();
    let response = client()
        .request(request)
        .await
        .expect("the decision port answers");
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

/// A built-in call the policy allows is audited, then allowed (§9.4).
#[tokio::test]
async fn a_builtin_allow_is_audited_and_allowed() {
    let api = Api::new(Duration::from_secs(60));
    let (api_url, mcp_url) = (
        spawn_api(api.clone()).await,
        spawn_upstream(Arc::new(Upstream::default())).await,
    );
    let (policies, tools) = policies(Vec::new(), None);
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;
    assert_eq!(builtin("bash").await["decision"], json!("allow"));
    assert_eq!(api.audits().await.len(), 1, "the allow is audited");
}

/// A built-in allow whose audit the API refuses is refused too: no decision
/// escapes the audit (§9.4).
#[tokio::test]
async fn a_builtin_allow_whose_audit_fails_is_refused() {
    let api = Api::new(Duration::from_secs(60));
    let (api_url, mcp_url) = (
        spawn_api(api.clone()).await,
        spawn_upstream(Arc::new(Upstream::default())).await,
    );
    *api.audit_status.lock().await = StatusCode::SERVICE_UNAVAILABLE;
    let (policies, tools) = policies(Vec::new(), None);
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;
    let refused = builtin("bash").await;
    assert_eq!(refused["decision"], json!("deny"));
    assert_eq!(
        refused["reason"],
        json!("the decision could not be audited")
    );
    assert_eq!(api.audits().await.len(), 1, "the audit was attempted");
}

/// A replaced grants file changes the next decision (§9.4). The engine
/// rewrites the grants Secret on a running task's lease heartbeat, and the
/// sidecar's watch rebuilds its policy from the new bytes: an Org `deny`
/// added after launch stops the next call, with no restart.
#[test]
fn a_replaced_grants_file_changes_the_next_decision() {
    let dir = std::env::temp_dir().join(format!("daimyo-policy-watch-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("grants.json");
    let (agent_only, tools) = policies(
        Vec::new(),
        Some(vec![entry("fake_lookup", ToolPolicy::Ask)]),
    );
    let before = grants(
        "http://127.0.0.1:1",
        "http://127.0.0.1:2",
        agent_only,
        tools,
    );
    std::fs::write(&path, serde_json::to_vec(&before).unwrap()).unwrap();
    let watch = crate::policy::PolicyWatch::new(&before);
    let files = crate::grants::GrantsWatch::new(Some(path.clone()), before);
    let decide = || {
        watch
            .current(&files)
            .expect("the grants carry a policy block")
            .gate
            .decide_mcp(GRANT, "fake_lookup", &json!({}))
    };
    assert_eq!(
        decide().decision,
        daimyo_types::tool_policy::ToolDecision::Ask
    );
    let (org_deny, tools) = policies(
        vec![ToolPolicyEntry {
            name: "fake_lookup".to_owned(),
            policy: ToolPolicy::Deny,
            when: None,
            read_only: false,
        }],
        Some(vec![entry("fake_lookup", ToolPolicy::Ask)]),
    );
    let after = grants("http://127.0.0.1:1", "http://127.0.0.1:2", org_deny, tools);
    std::fs::write(&path, serde_json::to_vec(&after).unwrap()).unwrap();
    let decided = decide();
    assert_eq!(
        decided.decision,
        daimyo_types::tool_policy::ToolDecision::Deny
    );
    assert_eq!(decided.policy, "org:fake_lookup=deny");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A grant whose `tools` list ends in `{name: "*", policy: allow}` forwards
/// every non-denied tool from `tools/list` and `tools/call`, while earlier
/// `deny` and `ask` entries still hide or gate matching tools (§9.4).
#[tokio::test]
async fn wildcard_allowlist_forwards_every_tool_except_policy_denies() {
    let api = Api::new(Duration::from_secs(60));
    let upstream = Arc::new(Upstream::default());
    let (api_url, mcp_url) = (
        spawn_api(api.clone()).await,
        spawn_upstream(upstream.clone()).await,
    );
    let (policies, tools) = policies(
        Vec::new(),
        Some(vec![
            entry("desktop_delete", ToolPolicy::Deny),
            entry("desktop_open", ToolPolicy::Ask),
            entry("*", ToolPolicy::Allow),
        ]),
    );
    let _running = start(grants(&mcp_url, &api_url, policies, tools)).await;

    let listed = rpc(json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    let names: Vec<&str> = listed["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["desktop_open", "desktop_screenshot"]);

    // Matches the trailing `*` allow rule.
    let answer = rpc(call(2, "desktop_screenshot")).await;
    assert_eq!(
        answer["result"]["content"][0]["text"],
        json!("done"),
        "{answer}"
    );
    // Matches the earlier `deny` rule before `*`.
    let denied = rpc(call(3, "desktop_delete")).await;
    assert_eq!(
        denied["error"]["code"],
        json!(crate::mcp::TOOL_POLICY_DENIED),
        "{denied}"
    );
}
