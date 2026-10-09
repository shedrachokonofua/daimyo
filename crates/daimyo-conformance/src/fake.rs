//! Fake Daimyo services the kit runs itself (§13.7): an OpenAI-compatible
//! model endpoint (15001) returning canned responses and the subset of the
//! Daimyo API (15003) an agent may call: task creation, artifact PUTs, and task
//! reads. The fake binds the contract ports when they are free and falls back
//! to ephemeral ports otherwise; the agent learns the endpoints from its
//! environment (§13.3), so it must never hardcode the ports.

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
    /// to ephemeral ports when those are taken.
    pub async fn start(canary: Canary) -> Result<Self> {
        Self::start_on(ports::MODEL, ports::API, canary).await
    }

    /// Starts on the given ports; 0 picks an ephemeral port per service.
    pub async fn start_on(model_port: u16, api_port: u16, canary: Canary) -> Result<Self> {
        let model_listener = bind("127.0.0.1", model_port)
            .await
            .map_err(|error| Error::Runtime(format!("fake model endpoint: {error}")))?;
        let bound_model = model_listener
            .local_addr()
            .map_err(|error| Error::Runtime(format!("fake model endpoint: {error}")))?
            .port();
        let api_listener = bind("127.0.0.1", api_port)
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
                axum::serve(api_listener, api_router()).await.ok();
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
async fn bind(host: &'static str, port: u16) -> std::io::Result<tokio::net::TcpListener> {
    match tokio::net::TcpListener::bind((host, port)).await {
        Ok(listener) => Ok(listener),
        Err(error) if port != 0 && error.kind() == std::io::ErrorKind::AddrInUse => {
            tokio::net::TcpListener::bind((host, 0)).await
        }
        Err(error) => Err(error),
    }
}

/// The model endpoint: canned OpenAI-compatible responses.
fn model_router() -> Router {
    Router::new()
        .route("/readyz", get(|| async { StatusCode::OK }))
        .route("/v1/models", get(models))
        .route("/v1/chat/completions", post(chat_completions))
}

/// The Daimyo API subset an agent may call: task creation and artifacts.
fn api_router() -> Router {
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
        .with_state(ApiState::default())
}

/// The canned model list.
async fn models() -> impl IntoResponse {
    Json(json!({
        "object": "list",
        "data": [{"id": "daimyo-fake-model", "object": "model", "owned_by": "daimyo"}],
    }))
}

/// The canned chat completion.
async fn chat_completions(Json(body): Json<Value>) -> impl IntoResponse {
    if !body.is_object() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": "request body must be a JSON object"}})),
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
            "message": {"role": "assistant", "content": "Daimyo conformance fake model reply."},
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
    }))
    .into_response()
}

/// What the fake API remembers across calls.
#[derive(Clone, Default)]
struct ApiState {
    tasks: std::sync::Arc<Mutex<BTreeMap<String, Value>>>,
    artifacts: std::sync::Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
}

/// Creates a task that succeeds immediately, so SDK agent-call clients finish.
async fn create_task(
    State(state): State<ApiState>,
    Path((org, project, agent, op)): Path<(String, String, String, String)>,
    body: Option<Json<Value>>,
) -> impl IntoResponse {
    let id = ulid::Ulid::generate().to_string();
    let doc = json!({
        "id": id,
        "org": org,
        "project": project,
        "agent": agent,
        "operation": op,
        "state": "succeeded",
        "input": body.map(|body| body.0).unwrap_or(Value::Null),
        "result": {"ok": true},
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
    (StatusCode::CREATED, Json(doc))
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
        let fake = FakeServices::start_on(0, 0, Canary::generate())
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
    async fn the_fake_api_accepts_tasks_and_artifacts() {
        let fake = FakeServices::start_on(0, 0, Canary::generate())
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
