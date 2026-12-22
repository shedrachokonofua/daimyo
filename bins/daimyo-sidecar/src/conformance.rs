//! `daimyo-sidecar conformance`: the conformance kit's in-pod sidecar (§13.7).
//!
//! The kit's Kubernetes runtime mounts no grants Secret. It hands this
//! container two canary tokens instead ([`env::CONFORMANCE_MODEL_TOKEN`],
//! [`env::CONFORMANCE_API_TOKEN`]), and this mode turns them into in-memory
//! model and Daimyo API grants. The real proxy serves those grants on the
//! contract ports, in front of loopback fake upstreams: a canned
//! OpenAI-compatible model and the Daimyo API subset an agent may call, the
//! same surface as the kit's own `FakeServices`. Each fake answers only a
//! request carrying its canary as the bearer, so the agent reaches the fakes
//! only through the sidecar, which injects the canary; the canaries never
//! enter the agent container, which is what the kit's secret scan checks.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::{Path, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use daimyo_types::contract::env;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::ids::TaskId;
use daimyo_types::workload::Workload;
use serde_json::{Value, json};

use crate::config::{LOOPBACK, SidecarConfig};
use crate::error::Error;

/// Grant name of the canary model grant.
const MODEL_GRANT: &str = "conformance-model";
/// Grant name of the canary Daimyo API grant.
const API_GRANT: &str = "conformance-api";

/// Reads the canaries and the child-call answers from the environment, starts
/// the fake upstreams, and returns the in-memory grants proxying to them.
pub async fn from_env() -> Result<SidecarConfig, Error> {
    let model = canary(env::CONFORMANCE_MODEL_TOKEN)?;
    let api = canary(env::CONFORMANCE_API_TOKEN)?;
    let calls = call_results(std::env::var(env::CONFORMANCE_CALL_RESULTS).ok().as_deref())?;
    start(model, api, calls).await
}

/// Starts the fake upstreams on ephemeral loopback ports and returns fixed
/// grants holding `model` and `api` as their credentials. The API answers the
/// agent's child calls from `calls`, keyed `<agent>.<operation>`. No grants
/// file is read or written. The fakes run until the process exits.
pub async fn start(
    model: SecretString,
    api: SecretString,
    calls: BTreeMap<String, Value>,
) -> Result<SidecarConfig, Error> {
    let model_upstream = serve(model_router(), model.clone()).await?;
    let api_upstream = serve(api_router(calls), api.clone()).await?;
    SidecarConfig::fixed(GrantsFile::new(
        Workload::Task(TaskId::generate()),
        vec![
            IssuedGrant::Model {
                name: MODEL_GRANT.to_owned(),
                upstream: model_upstream,
                token: model,
                fallbacks: Default::default(),
                gateway: false,
                models: Vec::new(),
            },
            IssuedGrant::DaimyoApi {
                name: API_GRANT.to_owned(),
                upstream: api_upstream,
                token: api,
            },
        ],
    ))
}

/// The non-empty value of `name`.
fn canary(name: &'static str) -> Result<SecretString, Error> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(SecretString::new)
        .ok_or(Error::MissingCanary { name })
}

/// The child-call answers the kit passed as a JSON object keyed
/// `<agent>.<operation>`; none when the variable is absent.
fn call_results(text: Option<&str>) -> Result<BTreeMap<String, Value>, Error> {
    match text {
        None => Ok(BTreeMap::new()),
        Some(text) => serde_json::from_str(text).map_err(|source| Error::CallResults { source }),
    }
}

/// Serves `router` on an ephemeral loopback port behind the `token` bearer
/// check and returns its base URL.
async fn serve(router: Router, token: SecretString) -> Result<url::Url, Error> {
    let addr = std::net::SocketAddr::new(LOOPBACK, 0);
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|source| Error::Bind { addr, source })?;
    let bound = listener
        .local_addr()
        .map_err(|source| Error::Bind { addr, source })?;
    let expected = Arc::new(SecretString::new(format!("Bearer {}", token.expose())));
    let router = router.layer(middleware::from_fn_with_state(expected, require_canary));
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, router).await {
            tracing::error!(%error, "a conformance fake upstream stopped");
        }
    });
    let upstream = format!("http://{bound}/");
    upstream.parse().map_err(|_| Error::Upstream {
        name: "conformance".to_owned(),
        upstream,
    })
}

/// Answers 401 unless the request carries the canary bearer the sidecar
/// injects; the agent's own `Authorization` never gets this far.
async fn require_canary(
    State(expected): State<Arc<SecretString>>,
    request: Request,
    next: Next,
) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .map(|value| value.as_bytes());
    if presented == Some(expected.expose().as_bytes()) {
        next.run(request).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "the request did not carry the sidecar's credential"})),
        )
            .into_response()
    }
}

/// The fake model: canned OpenAI- and Anthropic-compatible responses.
fn model_router() -> Router {
    Router::new()
        .route("/v1/models", get(models))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/messages", post(anthropic_messages))
        .route("/v1/messages/count_tokens", post(count_tokens))
}

/// The Daimyo API subset an agent may call: task creation and artifacts. Child
/// calls are answered from `calls`.
fn api_router(calls: BTreeMap<String, Value>) -> Router {
    Router::new()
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
            calls: Arc::new(calls),
            ..ApiState::default()
        })
}

/// The canned model list.
async fn models() -> Json<Value> {
    Json(json!({
        "object": "list",
        "data": [{"id": "daimyo-fake-model", "object": "model", "owned_by": "daimyo"}],
    }))
}

/// The canned reply both protocols return.
const FAKE_MODEL_REPLY: &str = "Daimyo conformance fake model reply.";

/// The canned chat completion, streamed or not.
async fn chat_completions(Json(body): Json<Value>) -> Response {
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
async fn anthropic_messages(Json(body): Json<Value>) -> Response {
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

/// The events Claude Code reads from `/v1/messages`; one text block, no tools,
/// so a harness turn ends after the model's answer.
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
async fn count_tokens(Json(body): Json<Value>) -> Response {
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
    tasks: Arc<Mutex<BTreeMap<String, Value>>>,
    artifacts: Arc<Mutex<BTreeMap<String, Bytes>>>,
    /// The child-call answers, keyed `<agent>.<operation>`.
    calls: Arc<BTreeMap<String, Value>>,
}

/// Creates a task that succeeds immediately with the callee's result, so SDK
/// agent-call clients finish. A callee with no result is refused with 422: the
/// kit never answers a child call with a made-up value.
async fn create_task(
    State(state): State<ApiState>,
    Path((org, project, agent, op)): Path<(String, String, String, String)>,
    body: Option<Json<Value>>,
) -> Response {
    let callee = format!("{agent}.{op}");
    let Some(result) = state.calls.get(&callee).cloned() else {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({"error": missing_result(&callee)})),
        )
            .into_response();
    };
    let id = TaskId::generate().to_string();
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
        "deadline": (chrono::Utc::now() + chrono::TimeDelta::hours(1)).to_rfc3339(),
        "trigger": {"kind": "api", "by": "user:conformance"},
    });
    state
        .tasks
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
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
async fn get_task(State(state): State<ApiState>, Path(task): Path<String>) -> Response {
    let doc = state
        .tasks
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&task)
        .cloned();
    match doc {
        Some(doc) => Json(doc).into_response(),
        None => not_found("task"),
    }
}

/// Accepts an artifact body for a created task.
async fn put_artifact(
    State(state): State<ApiState>,
    Path((task, name)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    let known = state
        .tasks
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(&task);
    if !known {
        return not_found("task");
    }
    let bytes = body.len();
    state
        .artifacts
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(format!("{task}/{name}"), body);
    (
        StatusCode::CREATED,
        Json(json!({"name": name, "bytes": bytes})),
    )
        .into_response()
}

/// Returns a stored artifact body.
async fn get_artifact(
    State(state): State<ApiState>,
    Path((task, name)): Path<(String, String)>,
) -> Response {
    let body = state
        .artifacts
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&format!("{task}/{name}"))
        .cloned();
    match body {
        Some(body) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/octet-stream")],
            body,
        )
            .into_response(),
        None => not_found("artifact"),
    }
}

/// A JSON 404 naming what was missing.
fn not_found(what: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({"error": format!("{what} not found")})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bin_tests::spawn_server;
    use crate::test_support::SERVER;
    use daimyo_types::contract::ports;
    use tokio_util::sync::CancellationToken;

    const MODEL: &str = "model-canary-4f1d";
    const API: &str = "api-canary-9c2e";

    fn upstream_of(config: &SidecarConfig, port: u16) -> String {
        let route = config
            .routes()
            .find(|route| route.bind.port() == port)
            .expect("a route on the port");
        route.upstream.to_string()
    }

    #[tokio::test]
    async fn conformance_mode_needs_no_grants_file() {
        let config = start(
            SecretString::new(MODEL),
            SecretString::new(API),
            BTreeMap::new(),
        )
        .await
        .expect("the conformance grants build");
        assert!(config.grants_path.is_none(), "the grants are in memory");
        let ports: Vec<u16> = config.routes().map(|route| route.bind.port()).collect();
        assert_eq!(ports, vec![ports::MODEL, ports::API]);
    }

    #[tokio::test]
    async fn the_fakes_answer_only_the_canary_bearer() {
        let config = start(
            SecretString::new(MODEL),
            SecretString::new(API),
            BTreeMap::new(),
        )
        .await
        .unwrap();
        let http = reqwest::Client::new();
        let models = format!("{}v1/models", upstream_of(&config, ports::MODEL));
        let bare = http.get(&models).send().await.unwrap();
        assert_eq!(bare.status(), StatusCode::UNAUTHORIZED);
        let wrong = http.get(&models).bearer_auth(API).send().await.unwrap();
        assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);
        let right = http.get(&models).bearer_auth(MODEL).send().await.unwrap();
        assert_eq!(right.status(), StatusCode::OK);
    }

    #[test]
    fn call_results_come_from_the_environment_or_none() {
        assert!(call_results(None).unwrap().is_empty());
        let calls = call_results(Some(r#"{"echo.say": {"echo": {}}}"#)).unwrap();
        assert_eq!(calls["echo.say"], json!({"echo": {}}));
        assert!(call_results(Some("[1]")).is_err());
    }

    #[tokio::test]
    async fn the_proxy_reaches_the_fakes_with_the_injected_canaries() {
        let _guard = SERVER.lock().await;
        let calls = BTreeMap::from([("a.say".to_owned(), json!({"ok": true}))]);
        let config = start(SecretString::new(MODEL), SecretString::new(API), calls)
            .await
            .unwrap();
        let shutdown = CancellationToken::new();
        let serving = spawn_server(config, shutdown.clone());
        let http = reqwest::Client::new();
        let base_model = format!("http://127.0.0.1:{}", ports::MODEL);
        let base_api = format!("http://127.0.0.1:{}", ports::API);
        let mut ready = false;
        for _ in 0..100 {
            if http
                .get(format!("http://127.0.0.1:{}/readyz", ports::READINESS))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                ready = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(ready, "the conformance sidecar became ready");

        // The agent sends no credential (or a wrong one); the sidecar
        // replaces it with the canary the fakes require.
        let completion: Value = http
            .post(format!("{base_model}/v1/chat/completions"))
            .bearer_auth("agent-supplied")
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
        let streamed = http
            .post(format!("{base_model}/v1/chat/completions"))
            .bearer_auth("agent-supplied")
            .json(&json!({"model": "daimyo-fake-model", "messages": [], "stream": true}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert_eq!(
            streamed
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/event-stream"),
        );
        let sse_body = streamed.text().await.unwrap();
        assert!(sse_body.contains(FAKE_MODEL_REPLY));
        assert!(sse_body.contains("data: [DONE]"));
        let anthropic = http
            .post(format!("{base_model}/v1/messages"))
            .bearer_auth("agent-supplied")
            .json(&json!({"model": "daimyo-fake-model", "messages": [], "stream": true}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(
            anthropic
                .text()
                .await
                .unwrap()
                .contains("event: message_stop")
        );
        let task: Value = http
            .post(format!(
                "{base_api}/v1/orgs/o/projects/p/agents/a/operations/say/tasks"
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
        http.put(format!("{base_api}/v1/tasks/{id}/artifacts/out.txt"))
            .body("hello")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let artifact = http
            .get(format!("{base_api}/v1/tasks/{id}/artifacts/out.txt"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&artifact[..], b"hello");

        shutdown.cancel();
        serving.join().unwrap();
    }
}
