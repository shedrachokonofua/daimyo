//! Fake Daimyo services the kit runs itself (§13.7): an OpenAI- and
//! Anthropic-compatible model endpoint (15001) returning canned responses and
//! the subset of the Daimyo API (15003) an agent may call: task creation,
//! artifact PUTs, and task reads. The fake binds the contract ports when they
//! are free and falls back to ephemeral ports otherwise; the agent learns the
//! endpoints from its environment (§13.3), so it must never hardcode the ports.

use std::collections::BTreeMap;
use std::sync::Mutex;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use chrono::Utc;
use daimyo_types::contract::ports;
use serde_json::{Value, json};

use crate::canary::Canary;
use crate::error::{Error, Result};

/// Daimyo services an agent may call while the kit exercises it.
pub struct FakeServices {
    model_port: u16,
    api_port: u16,
    canary: Canary,
    handles: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl FakeServices {
    /// Starts the model endpoint on 15001 and the API on 15003, falling back
    /// to ephemeral ports when those are taken. The API answers the agent's
    /// child calls from `calls`, keyed `<agent>.<operation>`.
    pub async fn start(canary: Canary, calls: BTreeMap<String, Value>) -> Result<Self> {
        Self::start_on(ports::MODEL, ports::API, canary, calls).await
    }

    /// Starts on the loopback interface; 0 picks an ephemeral port per service.
    pub async fn start_on(
        model_port: u16,
        api_port: u16,
        canary: Canary,
        calls: BTreeMap<String, Value>,
    ) -> Result<Self> {
        Self::start_on_host("127.0.0.1", model_port, api_port, canary, calls).await
    }

    /// Starts on `host`: the loopback interface for an agent beside the kit, or
    /// the host address a container reaches across its runtime's bridge.
    pub async fn start_on_host(
        host: &str,
        model_port: u16,
        api_port: u16,
        canary: Canary,
        calls: BTreeMap<String, Value>,
    ) -> Result<Self> {
        let model_listener = bind(host, model_port)
            .await
            .map_err(|error| Error::Runtime(format!("fake model endpoint: {error}")))?;
        let bound_model = model_listener
            .local_addr()
            .map_err(|error| Error::Runtime(format!("fake model endpoint: {error}")))?
            .port();
        let api_listener = bind(host, api_port)
            .await
            .map_err(|error| Error::Runtime(format!("fake Daimyo API: {error}")))?;
        let bound_api = api_listener
            .local_addr()
            .map_err(|error| Error::Runtime(format!("fake Daimyo API: {error}")))?
            .port();
        let handles = Mutex::new(vec![
            tokio::spawn(async move {
                axum::serve(model_listener, model_router()).await.ok();
            }),
            tokio::spawn(async move {
                axum::serve(api_listener, api_router(calls)).await.ok();
            }),
        ]);
        Ok(Self {
            model_port: bound_model,
            api_port: bound_api,
            canary,
            handles,
        })
    }

    /// The bound model port.
    pub fn model_port(&self) -> u16 {
        self.model_port
    }

    /// The bound API port.
    pub fn api_port(&self) -> u16 {
        self.api_port
    }

    /// This task's canary secrets.
    pub fn canary(&self) -> &Canary {
        &self.canary
    }

    /// Stops both servers; safe to call twice.
    pub fn shutdown(&self) {
        for handle in self.handles.lock().expect("fake locks are clean").iter() {
            handle.abort();
        }
    }
}

impl Drop for FakeServices {
    /// Aborts the servers; safe to call twice.
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Binds `host:port`, retrying on an ephemeral port when `port` is taken.
async fn bind(host: &str, port: u16) -> std::io::Result<tokio::net::TcpListener> {
    match tokio::net::TcpListener::bind((host, port)).await {
        Ok(listener) => Ok(listener),
        Err(error) if port != 0 && error.kind() == std::io::ErrorKind::AddrInUse => {
            tokio::net::TcpListener::bind((host, 0)).await
        }
        Err(error) => Err(error),
    }
}

/// The model endpoint: canned OpenAI- and Anthropic-compatible responses.
fn model_router() -> Router {
    Router::new()
        .route("/readyz", get(|| async { StatusCode::OK }))
        .route("/v1/models", get(models))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/messages", post(anthropic_messages))
        .route("/v1/messages/count_tokens", post(count_tokens))
}

/// The Daimyo API subset an agent may call: task creation and artifacts.
fn api_router(calls: BTreeMap<String, Value>) -> Router {
    Router::new()
        .route("/readyz", get(|| async { StatusCode::OK }))
        .route(
            "/v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/tasks",
            post(create_task),
        )
        .route("/v1/tasks/{task}", get(get_task))
        .route(
            "/v1/tasks/{task}/artifacts/{name}",
            put(put_artifact).get(get_artifact),
        )
        .with_state(ApiState {
            calls: std::sync::Arc::new(calls),
            ..ApiState::default()
        })
}

/// The canned model list.
async fn models() -> impl IntoResponse {
    Json(json!({
        "object": "list",
        "data": [{"id": "daimyo-fake-model", "object": "model", "owned_by": "daimyo"}],
    }))
}

/// The canned reply both protocols return.
const FAKE_MODEL_REPLY: &str = "Daimyo conformance fake model reply.";

/// The canned chat completion, streamed or not.
async fn chat_completions(Json(body): Json<Value>) -> axum::response::Response {
    if !body.is_object() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": "request body must be a JSON object"}})),
        )
            .into_response();
    }
    if body.get("stream").and_then(Value::as_bool) == Some(true) {
        return (
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            openai_sse(),
        )
            .into_response();
    }
    Json(json!({
        "id": "chatcmpl-fake",
        "object": "chat.completion",
        "created": 1_700_000_000_u64,
        "model": "daimyo-fake-model",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": FAKE_MODEL_REPLY},
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
    }))
    .into_response()
}

/// The OpenAI Chat Completions SSE chunks Strands / OpenAI-streaming harnesses
/// read from `/v1/chat/completions` when `stream: true`.
fn openai_sse() -> String {
    let chunk = |delta: Value, finish_reason: Value, usage: Option<Value>| {
        let mut obj = json!({
            "id": "chatcmpl-fake",
            "object": "chat.completion.chunk",
            "created": 1_700_000_000_u64,
            "model": "daimyo-fake-model",
            "choices": [{
                "index": 0,
                "delta": delta,
                "finish_reason": finish_reason,
            }],
        });
        if let Some(u) = usage {
            obj["usage"] = u;
        }
        format!("data: {obj}\n\n")
    };
    format!(
        "{}{}{}data: [DONE]\n\n",
        chunk(
            json!({"role": "assistant", "content": ""}),
            Value::Null,
            None
        ),
        chunk(json!({"content": FAKE_MODEL_REPLY}), Value::Null, None),
        chunk(
            json!({}),
            json!("stop"),
            Some(json!({"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2})),
        ),
    )
}

/// The canned Anthropic message, streamed or not.
async fn anthropic_messages(Json(body): Json<Value>) -> axum::response::Response {
    if !body.is_object() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": "request body must be a JSON object"}})),
        )
            .into_response();
    }
    if body.get("stream").and_then(Value::as_bool) != Some(true) {
        return Json(json!({
            "id": "msg_fake",
            "type": "message",
            "role": "assistant",
            "model": "daimyo-fake-model",
            "content": [{"type": "text", "text": FAKE_MODEL_REPLY}],
            "stop_reason": "end_turn",
            "stop_sequence": null,
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }))
        .into_response();
    }
    (
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        anthropic_sse(),
    )
        .into_response()
}

/// The events Claude Code 2.1.123 reads from `/v1/messages`; one text block,
/// no tools, so a harness turn ends after the model's answer.
fn anthropic_sse() -> String {
    let events = [
        json!({
            "type": "message_start",
            "message": {
                "id": "msg_fake",
                "type": "message",
                "role": "assistant",
                "model": "daimyo-fake-model",
                "content": [],
                "stop_reason": null,
                "stop_sequence": null,
                "usage": {"input_tokens": 1, "output_tokens": 0},
            },
        }),
        json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": {"type": "text", "text": ""},
        }),
        json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": FAKE_MODEL_REPLY},
        }),
        json!({"type": "content_block_stop", "index": 0}),
        json!({
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn", "stop_sequence": null},
            "usage": {"output_tokens": 1},
        }),
        json!({"type": "message_stop"}),
    ];
    events.iter().fold(String::new(), |mut body, event| {
        body.push_str("event: ");
        body.push_str(event["type"].as_str().expect("events have a type"));
        body.push_str("\ndata: ");
        body.push_str(&event.to_string());
        body.push_str("\n\n");
        body
    })
}

/// The canned token count.
async fn count_tokens(Json(body): Json<Value>) -> impl IntoResponse {
    if !body.is_object() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": "request body must be a JSON object"}})),
        )
            .into_response();
    }
    Json(json!({"input_tokens": 1})).into_response()
}

/// What the fake API remembers across calls.
#[derive(Clone, Default)]
struct ApiState {
    tasks: std::sync::Arc<Mutex<BTreeMap<String, Value>>>,
    artifacts: std::sync::Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    /// The child-call answers, keyed `<agent>.<operation>`.
    calls: std::sync::Arc<BTreeMap<String, Value>>,
}

/// Creates a task that succeeds immediately with the callee's result, so SDK
/// agent-call clients finish. A callee with no result is refused with 422: the
/// kit never answers a child call with a made-up value.
async fn create_task(
    State(state): State<ApiState>,
    Path((org, project, agent, op)): Path<(String, String, String, String)>,
    body: Option<Json<Value>>,
) -> impl IntoResponse {
    let callee = format!("{agent}.{op}");
    let Some(result) = state.calls.get(&callee).cloned() else {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({"error": missing_result(&callee)})),
        )
            .into_response();
    };
    let id = ulid::Ulid::generate().to_string();
    let doc = json!({
        "id": id,
        "org": org,
        "project": project,
        "agent": agent,
        "operation": op,
        "state": "succeeded",
        "input": body.map(|body| body.0).unwrap_or(Value::Null),
        "result": result,
        "blocked": Value::Null,
        "failureReason": Value::Null,
        "deadline": (Utc::now() + chrono::TimeDelta::hours(1)).to_rfc3339(),
        "trigger": {"kind": "api", "by": "user:conformance"},
    });
    state
        .tasks
        .lock()
        .expect("fake locks are clean")
        .insert(id, doc.clone());
    (StatusCode::CREATED, Json(doc)).into_response()
}

/// The refusal naming the `--call-result` a child call needs.
fn missing_result(callee: &str) -> String {
    format!(
        "the conformance kit has no result for the child call {callee}: pass --call-result {callee}=<json>"
    )
}

/// Returns a created task, or 404.
async fn get_task(State(state): State<ApiState>, Path(task): Path<String>) -> impl IntoResponse {
    match state
        .tasks
        .lock()
        .expect("fake locks are clean")
        .get(&task)
        .cloned()
    {
        Some(doc) => Json(doc).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "task not found"})),
        )
            .into_response(),
    }
}

/// Accepts an artifact body for a created task.
async fn put_artifact(
    State(state): State<ApiState>,
    Path((task, name)): Path<(String, String)>,
    body: Bytes,
) -> impl IntoResponse {
    let known = state
        .tasks
        .lock()
        .expect("fake locks are clean")
        .contains_key(&task);
    if !known {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "task not found"})),
        )
            .into_response();
    }
    state
        .artifacts
        .lock()
        .expect("fake locks are clean")
        .insert(format!("{task}/{name}"), body.to_vec());
    (
        StatusCode::CREATED,
        Json(json!({"name": name, "bytes": body.len()})),
    )
        .into_response()
}

/// Returns a stored artifact body.
async fn get_artifact(
    State(state): State<ApiState>,
    Path((task, name)): Path<(String, String)>,
) -> impl IntoResponse {
    match state
        .artifacts
        .lock()
        .expect("fake locks are clean")
        .get(&format!("{task}/{name}"))
        .cloned()
    {
        Some(bytes) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/octet-stream")],
            bytes,
        )
            .into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "artifact not found"})),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_fake_model_answers_like_openai() {
        let fake = FakeServices::start_on(0, 0, Canary::generate(), BTreeMap::new())
            .await
            .unwrap();
        let http = reqwest::Client::new();
        let models: Value = http
            .get(format!("http://127.0.0.1:{}/v1/models", fake.model_port()))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(models["data"][0]["id"], "daimyo-fake-model");
        let completion: Value = http
            .post(format!(
                "http://127.0.0.1:{}/v1/chat/completions",
                fake.model_port()
            ))
            .json(&json!({"model": "daimyo-fake-model", "messages": []}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(completion["object"], "chat.completion");
        assert_eq!(completion["choices"][0]["message"]["role"], "assistant");
    }

    #[tokio::test]
    async fn the_fake_model_streams_an_openai_chat_completion_for_strands() {
        let fake = FakeServices::start_on(0, 0, Canary::generate(), BTreeMap::new())
            .await
            .unwrap();
        let http = reqwest::Client::new();
        let response = http
            .post(format!(
                "http://127.0.0.1:{}/v1/chat/completions",
                fake.model_port()
            ))
            .json(&json!({
                "model": "daimyo-fake-model",
                "stream": true,
                "messages": [{"role": "user", "content": "hi"}],
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/event-stream"
        );
        let body = response.text().await.unwrap();
        assert!(body.contains("\"chat.completion.chunk\""));
        assert!(body.contains(FAKE_MODEL_REPLY));
        assert!(body.contains("data: [DONE]"));
    }

    #[tokio::test]
    async fn the_fake_model_streams_an_anthropic_message_for_claude() {
        let fake = FakeServices::start_on(0, 0, Canary::generate(), BTreeMap::new())
            .await
            .unwrap();
        let http = reqwest::Client::new();
        let response = http
            .post(format!(
                "http://127.0.0.1:{}/v1/messages",
                fake.model_port()
            ))
            .json(&json!({
                "model": "daimyo-fake-model",
                "max_tokens": 16,
                "stream": true,
                "messages": [{"role": "user", "content": "hi"}],
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response.headers()[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/event-stream")
        );
        let body = response.text().await.unwrap();
        let events: Vec<Value> = body
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .map(|data| serde_json::from_str(data).expect("event data is JSON"))
            .collect();
        let types: Vec<&str> = events
            .iter()
            .map(|event| event["type"].as_str().expect("events have a type"))
            .collect();
        assert_eq!(
            types,
            [
                "message_start",
                "content_block_start",
                "content_block_delta",
                "content_block_stop",
                "message_delta",
                "message_stop",
            ]
        );
        assert_eq!(events[2]["delta"]["text"], FAKE_MODEL_REPLY);
        assert_eq!(events[4]["delta"]["stop_reason"], "end_turn");
    }

    #[tokio::test]
    async fn the_fake_model_answers_an_anthropic_message_without_streaming() {
        let fake = FakeServices::start_on(0, 0, Canary::generate(), BTreeMap::new())
            .await
            .unwrap();
        let http = reqwest::Client::new();
        let message: Value = http
            .post(format!(
                "http://127.0.0.1:{}/v1/messages",
                fake.model_port()
            ))
            .json(&json!({
                "model": "daimyo-fake-model",
                "max_tokens": 16,
                "messages": [{"role": "user", "content": "hi"}],
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(message["type"], "message");
        assert_eq!(message["content"][0]["text"], FAKE_MODEL_REPLY);
        let count: Value = http
            .post(format!(
                "http://127.0.0.1:{}/v1/messages/count_tokens",
                fake.model_port()
            ))
            .json(&json!({"messages": []}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(count["input_tokens"], 1);
    }

    #[tokio::test]
    async fn the_fake_services_bind_the_requested_host() {
        let fake =
            FakeServices::start_on_host("0.0.0.0", 0, 0, Canary::generate(), BTreeMap::new())
                .await
                .unwrap();
        let ready = reqwest::get(format!("http://127.0.0.1:{}/readyz", fake.model_port()))
            .await
            .unwrap()
            .status();
        assert_eq!(ready, StatusCode::OK);
    }

    #[tokio::test]
    async fn the_fake_api_answers_a_child_call_with_its_result_and_refuses_the_rest() {
        let calls = BTreeMap::from([("echo.say".to_owned(), json!({"echo": {"text": "x"}}))]);
        let fake = FakeServices::start_on(0, 0, Canary::generate(), calls)
            .await
            .unwrap();
        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{}", fake.api_port());
        let task: Value = http
            .post(format!(
                "{base}/v1/orgs/seven30/projects/kit/agents/echo/operations/say/tasks"
            ))
            .json(&json!({"input": {"text": "x"}}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(task["result"], json!({"echo": {"text": "x"}}));
        let refused = http
            .post(format!(
                "{base}/v1/orgs/seven30/projects/kit/agents/echo/operations/shout/tasks"
            ))
            .json(&json!({"input": {}}))
            .send()
            .await
            .unwrap();
        assert_eq!(refused.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);
        let body: Value = refused.json().await.unwrap();
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains("--call-result echo.shout=<json>"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn the_fake_api_accepts_tasks_and_artifacts() {
        let calls = BTreeMap::from([("marrow.say".to_owned(), json!({"ok": true}))]);
        let fake = FakeServices::start_on(0, 0, Canary::generate(), calls)
            .await
            .unwrap();
        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{}", fake.api_port());
        let task: Value = http
            .post(format!(
                "{base}/v1/orgs/seven30/projects/marrow/agents/marrow/operations/say/tasks"
            ))
            .json(&json!({"input": {}}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let id = task["id"].as_str().unwrap();
        http.put(format!("{base}/v1/tasks/{id}/artifacts/out.txt"))
            .body("hello")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let artifact = http
            .get(format!("{base}/v1/tasks/{id}/artifacts/out.txt"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&artifact[..], b"hello");
    }
}
