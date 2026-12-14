//! The built-in `ask_user` tool on the `daimyo` MCP endpoint (Needs you, §1).
//!
//! The sidecar under test binds its fixed ports and reaches a fake Daimyo API
//! on an ephemeral one through its API proxy, so the turn lookup and the
//! injected task token are exercised too. Every test holds [`SERVER`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use daimyo_types::contract::ports;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::bin_tests::ServerHandle;
use crate::config::SidecarConfig;
use crate::test_support::SERVER;

/// The session whose pod the rig plays.
const SESSION: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
/// Two turns of that session: each one is a task.
const TURN_ONE: &str = "01ARZ3NDEKTSV4RRFFQ69G5FB1";
const TURN_TWO: &str = "01ARZ3NDEKTSV4RRFFQ69G5FB2";

/// The fake Daimyo API: answers `GET /v1/workload/parent` with the turn the
/// test sets, and records the `Authorization` header of every lookup.
struct Api {
    turn: parking_lot::Mutex<String>,
    down: AtomicBool,
    lookups: parking_lot::Mutex<Vec<Option<String>>>,
}

async fn parent(State(api): State<Arc<Api>>, headers: HeaderMap) -> Response {
    api.lookups.lock().push(
        headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    );
    if api.down.load(Ordering::Acquire) {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    Json(json!({
        "task": api.turn.lock().clone(),
        "childCalls": { "total": 0, "concurrent": 0 },
    }))
    .into_response()
}

/// A running sidecar in front of the fake API.
struct Rig {
    api: Arc<Api>,
    shutdown: CancellationToken,
    handle: Option<ServerHandle>,
    _server: tokio::sync::MutexGuard<'static, ()>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Rig {
    fn set_turn(&self, turn: &str) {
        *self.api.turn.lock() = turn.to_owned();
    }
}

fn http() -> reqwest::Client {
    reqwest::Client::builder().no_proxy().build().unwrap()
}

/// Starts a session sidecar whose only grant is the Daimyo API, so the
/// built-in endpoint must be served without any `mcp` grant or memory mount.
async fn rig() -> Rig {
    rig_with_ask(None).await
}

async fn rig_with_ask(allow: Option<bool>) -> Rig {
    let api = Arc::new(Api {
        turn: parking_lot::Mutex::new(TURN_ONE.to_owned()),
        down: AtomicBool::new(false),
        lookups: parking_lot::Mutex::new(Vec::new()),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let app = axum::Router::new()
        .route("/v1/workload/parent", axum::routing::get(parent))
        .with_state(Arc::clone(&api));
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let mut grants = GrantsFile::new(
        Workload::Session(SESSION.parse().unwrap()),
        vec![IssuedGrant::DaimyoApi {
            name: "api".into(),
            upstream: base.parse().unwrap(),
            token: SecretString::new("task-token"),
        }],
    );
    grants.ask_user = allow;
    let config = SidecarConfig::from_grants(grants).unwrap();
    let server = SERVER.lock().await;
    let shutdown = CancellationToken::new();
    // The sidecar runs on its own runtime (see `memory_tests::start_config`).
    let handle = tokio::task::spawn_blocking({
        let shutdown = shutdown.clone();
        move || crate::bin_tests::spawn_server(config, shutdown)
    })
    .await
    .unwrap();
    let ready = format!("http://127.0.0.1:{}/readyz", ports::READINESS);
    for _ in 0..100 {
        if let Ok(response) = http().get(&ready).send().await
            && response.status() == StatusCode::OK
        {
            return Rig {
                api,
                shutdown,
                handle: Some(handle),
                _server: server,
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("sidecar never became ready");
}

/// POSTs one JSON-RPC message to the built-in endpoint on port 15006.
///
/// Sends an explicit `traceparent` so `server::proxy_request` does not perform
/// an ambient §15.4 trace turn lookup on `/v1/workload/parent`: these tests
/// assert the turn lookups performed by `ask_user` itself.
async fn rpc(message: &Value) -> Value {
    http()
        .post(format!(
            "http://127.0.0.1:{}{}",
            ports::MCP,
            crate::memory::MCP_PATH
        ))
        .header(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        )
        .json(message)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

fn ask(id: u64, arguments: Value) -> Value {
    json!({
        "jsonrpc": "2.0", "id": id, "method": "tools/call",
        "params": { "name": "ask_user", "arguments": arguments },
    })
}

fn text(body: &Value) -> &str {
    body["result"]["content"][0]["text"].as_str().unwrap()
}

#[tokio::test]
async fn disabled_questions_are_neither_listed_nor_callable() {
    let rig = rig_with_ask(Some(false)).await;
    let list = rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"})).await;
    assert_eq!(list["result"]["tools"], json!([]));
    let reply = rpc(&ask(2, json!({"question":"placeholder"}))).await;
    assert!(reply.get("error").is_some(), "{reply}");
    assert!(rig.api.lookups.lock().is_empty());
}

#[tokio::test]
async fn ask_user_is_listed_without_memory_or_mcp_grants() {
    let _rig = rig().await;
    let body = rpc(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    let tools = body["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], "ask_user");
    assert!(
        tools[0]["description"]
            .as_str()
            .unwrap()
            .contains("irreversible")
    );
    let schema = &tools[0]["inputSchema"];
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["required"], json!(["question"]));
    let mut properties: Vec<&str> = schema["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    properties.sort();
    assert_eq!(
        properties,
        ["choices", "context", "on_behalf_of", "question"]
    );
    assert_eq!(schema["properties"]["question"]["maxLength"], 500);
    assert_eq!(schema["properties"]["choices"]["minItems"], 2);
    assert_eq!(schema["properties"]["choices"]["maxItems"], 5);
    assert_eq!(schema["properties"]["choices"]["items"]["maxLength"], 60);
    assert_eq!(schema["properties"]["context"]["maxLength"], 1000);
}

#[tokio::test]
async fn the_first_ask_is_recorded_through_the_turn_lookup() {
    let rig = rig().await;
    let body = rpc(&ask(
        2,
        json!({"question": "Which account?", "choices": ["work", "home"], "context": "Two match."}),
    ))
    .await;
    assert_eq!(body["result"]["isError"], false);
    assert_eq!(
        text(&body),
        "Recorded. End your turn now; the user's answer arrives as the next message."
    );
    // The lookup went through the API proxy, which injected the task token.
    assert_eq!(
        *rig.api.lookups.lock(),
        vec![Some("Bearer task-token".to_owned())]
    );
}

#[tokio::test]
async fn a_second_ask_in_the_same_turn_is_refused_and_a_new_turn_may_ask_again() {
    let rig = rig().await;
    let first = rpc(&ask(1, json!({"question": "One?"}))).await;
    assert_eq!(first["result"]["isError"], false);

    let second = rpc(&ask(2, json!({"question": "Two?"}))).await;
    assert_eq!(second["result"]["isError"], true);
    assert_eq!(text(&second), "already asked this turn");

    rig.set_turn(TURN_TWO);
    let next_turn = rpc(&ask(3, json!({"question": "Three?"}))).await;
    assert_eq!(next_turn["result"]["isError"], false);
    assert_eq!(text(&next_turn), crate::ask::REPLY);
}

#[tokio::test]
async fn concurrent_asks_in_one_turn_record_exactly_one() {
    let _rig = rig().await;
    let request_a = ask(1, json!({"question": "A?"}));
    let request_b = ask(2, json!({"question": "B?"}));
    let (a, b) = tokio::join!(rpc(&request_a), rpc(&request_b));
    let recorded = [&a, &b]
        .iter()
        .filter(|body| body["result"]["isError"] == false)
        .count();
    assert_eq!(recorded, 1, "{a} {b}");
    let refused = [&a, &b]
        .iter()
        .filter(|body| body["result"]["isError"] == true && text(body) == "already asked this turn")
        .count();
    assert_eq!(refused, 1, "{a} {b}");
}

#[tokio::test]
async fn an_invalid_ask_is_a_params_error_and_does_not_spend_the_turns_ask() {
    let rig = rig().await;
    let long = |count: usize| "x".repeat(count);
    for arguments in [
        json!({}),
        json!({"question": ""}),
        json!({"question": long(501)}),
        json!({"question": 7}),
        json!({"question": "q", "choices": ["only"]}),
        json!({"question": "q", "choices": ["a", "b", "c", "d", "e", "f"]}),
        json!({"question": "q", "choices": ["a", long(61)]}),
        json!({"question": "q", "choices": "a"}),
        json!({"question": "q", "choices": ["a", 2]}),
        json!({"question": "q", "context": long(1001)}),
        json!({"question": "q", "on_behalf_of": 3}),
    ] {
        let body = rpc(&ask(1, arguments.clone())).await;
        assert_eq!(body["error"]["code"], -32602, "{arguments}: {body}");
    }
    // Validation precedes the turn lookup: the API was never asked.
    assert!(rig.api.lookups.lock().is_empty());
    // Nothing was claimed, so the turn's real ask still goes through.
    let body = rpc(&ask(
        2,
        json!({"question": "q", "context": null, "choices": null}),
    ))
    .await;
    assert_eq!(text(&body), crate::ask::REPLY);
}

#[tokio::test]
async fn a_failed_turn_lookup_is_an_error_result_and_does_not_spend_the_ask() {
    let rig = rig().await;
    rig.api.down.store(true, Ordering::Release);
    let body = rpc(&ask(1, json!({"question": "q"}))).await;
    assert_eq!(body["result"]["isError"], true);
    assert!(
        text(&body).starts_with("could not tell which turn this is"),
        "{body}"
    );
    rig.api.down.store(false, Ordering::Release);
    let body = rpc(&ask(2, json!({"question": "q"}))).await;
    assert_eq!(text(&body), crate::ask::REPLY);
}
