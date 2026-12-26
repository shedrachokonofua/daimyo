//! A tiny in-test agent that reports blocked or failed (§13.4).
//!
//! `daimyo-a2a`'s `EchoAgent` only ever completes, so the engine tests that
//! need a `blocked` or a `failed` terminal event point a backend at this one.
//! The mode comes from the task input's `mode` field; anything else echoes.

use std::convert::Infallible;
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use daimyo_a2a::{
    JsonRpcError, JsonRpcRequest, JsonRpcResponse, Message, MessageSendParams, Part, Role,
    StreamResult, Task, TaskState, TaskStatus, TaskStatusUpdateEvent,
};

/// The A2A `kind` discriminators, which `daimyo-a2a` keeps private.
const KIND_MESSAGE: &str = "message";
const KIND_STATUS_UPDATE: &str = "status-update";
const KIND_TASK: &str = "task";
use daimyo_types::contract::TaskMessage;
use futures::StreamExt;
use serde_json::{Value, json};
use url::Url;

/// How the scripted agent answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Emit one text event, then complete with the input echoed back.
    Echo,
    /// Emit one malformed SSE payload before valid progress and completion.
    Malformed,
    /// Emit only malformed SSE payloads, then stall forever.
    Garbage,
    /// Emit one event, then end the stream inside the next event.
    Truncated,
    /// End the body mid-frame `sever` times, then finish the stream.
    ///
    /// The instance stays up the whole time, so a supervisor that checks it
    /// finds it alive and reopens the recorded task. `0` runs straight to
    /// the verdict; `u32::MAX` never runs out of breaks.
    Flap { sever: u32 },
    /// Complete with `{"blocked": {reason, details}}`.
    Blocked,
    /// End the task in state `failed`.
    Failed,
    /// Emit one text event, then never end and ignore `tasks/cancel`.
    Stubborn,
    /// Answer `message/stream` with a JSON-RPC error instead of a stream.
    Refuse,
    /// End the task in state `failed` with reason `budget`.
    Budget,
    /// End the task in state `failed` with reason `budget`, the message a
    /// gateway's refusal carries: it names the virtual key by its tail.
    BudgetKey,
    /// Grade the input's `result`: pass unless it contains `draft`.
    Grade,
    /// Draft on the first attempt; final once the input carries feedback.
    Draft,
}

/// A running scripted agent.
#[derive(Clone, Debug)]
pub struct ScriptedAgent {
    base: Url,
}

impl ScriptedAgent {
    /// Starts the agent and returns its handle.
    pub async fn spawn() -> Self {
        Self::spawn_recording(std::sync::Arc::new(std::sync::Mutex::new(Vec::new())))
            .await
            .0
    }

    /// Starts the agent, recording every [`TaskMessage`] it receives.
    pub async fn spawn_recording(
        seen: std::sync::Arc<std::sync::Mutex<Vec<TaskMessage>>>,
    ) -> (Self, std::sync::Arc<std::sync::Mutex<Vec<TaskMessage>>>) {
        Self::spawn_recording_ids(seen, Default::default()).await
    }

    pub async fn spawn_recording_ids(
        seen: std::sync::Arc<std::sync::Mutex<Vec<TaskMessage>>>,
        ids: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
    ) -> (Self, std::sync::Arc<std::sync::Mutex<Vec<TaskMessage>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("local addr").port();
        let base: Url = format!("http://127.0.0.1:{port}").parse().expect("url");
        let out = std::sync::Arc::clone(&seen);
        tokio::spawn(async move {
            axum::serve(listener, router_with(seen, ids)).await.ok();
        });
        (Self { base }, out)
    }

    /// Starts an agent that answers every message in [`Mode::Stubborn`]: its
    /// stream never ends, and `tasks/cancel` is ignored.
    pub async fn spawn_stubborn() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("local addr").port();
        let base: Url = format!("http://127.0.0.1:{port}").parse().expect("url");
        let router = Router::new()
            .route("/readyz", get(|| async { StatusCode::OK }))
            .route(
                "/",
                post(|headers: HeaderMap, body: String| rpc(headers, body, Some(Mode::Stubborn))),
            );
        tokio::spawn(async move {
            axum::serve(listener, router).await.ok();
        });
        Self { base }
    }

    /// Holds the stream after its opening until the test releases progress.
    #[allow(dead_code)]
    pub async fn spawn_gated() -> (Self, std::sync::Arc<tokio::sync::Notify>) {
        Self::spawn_gated_at(1).await
    }

    /// Holds final text and result after the four `liveDeltas` events.
    #[allow(dead_code)]
    pub async fn spawn_live_final_gated() -> (Self, std::sync::Arc<tokio::sync::Notify>) {
        Self::spawn_gated_at(5).await
    }

    async fn spawn_gated_at(gate_index: usize) -> (Self, std::sync::Arc<tokio::sync::Notify>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("local addr").port();
        let base = format!("http://127.0.0.1:{port}").parse().expect("url");
        let gate = std::sync::Arc::new(tokio::sync::Notify::new());
        let release = gate.clone();
        let router = Router::new()
            .route("/readyz", get(|| async { StatusCode::OK }))
            .route(
                "/",
                post(move |headers: HeaderMap, body: String| {
                    rpc_with_gate(headers, body, None, Some((gate.clone(), gate_index)))
                }),
            );
        tokio::spawn(async move {
            axum::serve(listener, router).await.ok();
        });
        (Self { base }, release)
    }

    /// The base URL, with no trailing slash.
    pub fn url(&self) -> &Url {
        &self.base
    }
}

fn router_with(
    seen: std::sync::Arc<std::sync::Mutex<Vec<TaskMessage>>>,
    ids: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
) -> Router {
    Router::new()
        .route("/readyz", get(|| async { StatusCode::OK }))
        .route(
            "/",
            post(move |headers: HeaderMap, body: String| rpc_recorded(seen, ids, headers, body)),
        )
}

async fn rpc_recorded(
    seen: std::sync::Arc<std::sync::Mutex<Vec<TaskMessage>>>,
    ids: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    // Peek the message for the recorder, then handle it exactly as [`rpc`].
    if let Ok(request) = serde_json::from_str::<JsonRpcRequest<Value>>(&body)
        && let Some(params) = request.params.clone()
        && let Ok(params) = serde_json::from_value::<MessageSendParams>(params)
        && let Some(data) = params
            .message
            .parts
            .iter()
            .find_map(Part::data_value)
            .cloned()
        && let Ok(message) = serde_json::from_value::<TaskMessage>(Value::Object(data))
    {
        ids.lock()
            .expect("lock")
            .push((message.task.id.to_string(), params.message.message_id));
        seen.lock().expect("lock").push(message);
    }
    rpc(headers, body, None).await
}

#[allow(dead_code)]
fn router() -> Router {
    Router::new()
        .route("/readyz", get(|| async { StatusCode::OK }))
        .route(
            "/",
            post(|headers: HeaderMap, body: String| rpc(headers, body, None)),
        )
}

/// Answers one A2A request. `pinned` answers every message in that mode
/// instead of the one its input selects.
async fn rpc(headers: HeaderMap, body: String, pinned: Option<Mode>) -> Response {
    rpc_with_gate(headers, body, pinned, None).await
}

async fn rpc_with_gate(
    headers: HeaderMap,
    body: String,
    pinned: Option<Mode>,
    gate: Option<(std::sync::Arc<tokio::sync::Notify>, usize)>,
) -> Response {
    if !headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .starts_with("application/json")
    {
        return failure(Value::Null, -32600, "content type must be application/json");
    }
    let Ok(request) = serde_json::from_str::<JsonRpcRequest<Value>>(&body) else {
        return failure(Value::Null, -32600, "invalid request");
    };
    if request.method == daimyo_a2a::METHOD_TASKS_RESUBSCRIBE {
        return resubscribe(&request);
    }
    let Ok(params) =
        serde_json::from_value::<MessageSendParams>(request.params.clone().unwrap_or(Value::Null))
    else {
        return failure(request.id.clone(), -32602, "invalid params");
    };
    let Some(data) = params
        .message
        .parts
        .iter()
        .find_map(Part::data_value)
        .cloned()
    else {
        return failure(request.id.clone(), -32602, "message needs one data part");
    };
    let Ok(message) = serde_json::from_value::<TaskMessage>(Value::Object(data)) else {
        return failure(request.id.clone(), -32602, "task message did not decode");
    };
    let mode = pinned.unwrap_or_else(|| mode_of(&message.input));
    if mode == Mode::Refuse {
        return failure(request.id.clone(), -32601, "unknown operation explode");
    }
    if mode == Mode::Garbage {
        return garbage_sse();
    }
    let flap_id = scripted_task_id(&message.input);
    let mut stream = events(mode, message.input);
    if let Some((gate, gate_index)) = gate {
        stream = stream
            .enumerate()
            .then(move |(index, item)| {
                let gate = gate.clone();
                async move {
                    if index == gate_index {
                        gate.notified().await;
                    }
                    item
                }
            })
            .boxed();
    }
    if mode == Mode::Truncated {
        return truncated_sse(request.id, stream);
    }
    if let Mode::Flap { sever } = mode {
        arm_sever(&flap_id, sever);
        return flap_sse(request.id, stream, sever);
    }
    sse(request.id, stream, mode == Mode::Malformed)
}

/// The mode a message's input selects. A grader's input carries the rubric
/// (§6.4), so the test grader scores it without the caller naming a mode.
fn mode_of(input: &Value) -> Mode {
    match input.get("mode").and_then(Value::as_str) {
        Some("blocked") => Mode::Blocked,
        Some("failed") => Mode::Failed,
        Some("budget") => Mode::Budget,
        Some("budget-key") => Mode::BudgetKey,
        Some("stubborn") => Mode::Stubborn,
        Some("refuse") => Mode::Refuse,
        Some("grade") => Mode::Grade,
        Some("draft") => Mode::Draft,
        Some("malformed") => Mode::Malformed,
        Some("garbage") => Mode::Garbage,
        Some("truncated") => Mode::Truncated,
        Some("flap") => Mode::Flap {
            sever: input
                .get("sever")
                .and_then(Value::as_u64)
                .and_then(|sever| u32::try_from(sever).ok())
                .unwrap_or(0),
        },
        _ if input.get("rubric").is_some() => Mode::Grade,
        _ => Mode::Echo,
    }
}

/// The prefix of a scripted task's A2A id. The id names the input the task
/// ran on, so `tasks/resubscribe` replays the same stream without any state.
const SCRIPTED_TASK_PREFIX: &str = "scripted:";

fn scripted_task_id(input: &Value) -> String {
    format!("{SCRIPTED_TASK_PREFIX}{input}")
}

/// `tasks/resubscribe`: the stream of the scripted task whose id names it,
/// replayed from its opening item (§8.5). An id that names no input is not
/// found.
fn resubscribe(request: &JsonRpcRequest<Value>) -> Response {
    let input = request
        .params
        .as_ref()
        .and_then(|params| params.get("id"))
        .and_then(Value::as_str)
        .and_then(|id| id.strip_prefix(SCRIPTED_TASK_PREFIX))
        .and_then(|input| serde_json::from_str::<Value>(input).ok());
    let Some(input) = input else {
        return failure(request.id.clone(), -32001, "task not found");
    };
    let mode = mode_of(&input);
    let stream = events(mode, input);
    if mode == Mode::Truncated {
        return truncated_sse(request.id.clone(), stream);
    }
    if let Mode::Flap { .. } = mode {
        // Each reopen spends one severing of this task. `u32::MAX` never runs
        // out: the agent stays alive and never reaches a verdict.
        let id = request
            .params
            .as_ref()
            .and_then(|params| params.get("id"))
            .and_then(Value::as_str)
            .unwrap_or("");
        return flap_sse(request.id.clone(), stream, take_sever(id));
    }
    sse(request.id.clone(), stream, mode == Mode::Malformed)
}

/// The stream one mode produces: the opening task, one event, one terminal.
fn events(mode: Mode, input: Value) -> futures::stream::BoxStream<'static, StreamResult> {
    let task_id = scripted_task_id(&input);
    let live_deltas = input["liveDeltas"].as_bool().unwrap_or(false);
    let opening = StreamResult::Task(Task {
        kind: KIND_TASK.to_owned(),
        id: task_id.clone(),
        context_id: "ctx".to_owned(),
        status: TaskStatus {
            state: TaskState::Submitted,
            message: None,
            timestamp: None,
        },
        history: None,
        artifacts: None,
        metadata: None,
    });
    let working = status_event(
        &task_id,
        TaskState::Working,
        if live_deltas {
            json!({"type": "text", "msg": "live-msg", "block": 0, "text": "working"})
        } else {
            json!({"type": "text", "text": "working"})
        },
        false,
    );
    let terminal = match mode {
        Mode::Echo
        | Mode::Malformed
        | Mode::Refuse
        | Mode::Garbage
        | Mode::Truncated
        | Mode::Flap { .. } => status_event(
            &task_id,
            TaskState::Completed,
            json!({"result": {"echo": input}}),
            true,
        ),
        Mode::Blocked => status_event(
            &task_id,
            TaskState::Completed,
            json!({"blocked": {"reason": "needs-input", "details": {"field": "target"}}}),
            true,
        ),
        Mode::Failed => status_event(
            &task_id,
            TaskState::Failed,
            json!({"message": "the agent could not continue"}),
            true,
        ),
        Mode::Budget => status_event(
            &task_id,
            TaskState::Failed,
            json!({"message": "Budget has been exceeded", "reason": "budget"}),
            true,
        ),
        Mode::BudgetKey => status_event(
            &task_id,
            TaskState::Failed,
            json!({
                "message": "claude-code: model budget exceeded: Budget has been exceeded! Key=key (sk-...cwaA)",
                "reason": "budget"
            }),
            true,
        ),
        Mode::Grade => {
            // The grade scores the agent's result only: the rubric itself
            // may name the marker word, and the note stays clean so the
            // feedback an agent echoes back cannot poison the next grade.
            let rendered = serde_json::to_string(&input["result"]).unwrap_or_default();
            let passed = !rendered.contains("draft");
            status_event(
                &task_id,
                TaskState::Completed,
                json!({"result": {"passed": passed, "criteria": [
                    {"name": "final", "passed": passed, "note": "scored against the rubric"}
                ]}}),
                true,
            )
        }
        Mode::Draft => {
            // An agent that iterates on feedback (§6.4): the first attempt
            // is a draft, and the revision after the grader's feedback is
            // final.
            let revised = input.get("feedback").is_some();
            status_event(
                &task_id,
                TaskState::Completed,
                json!({"result": {"text": if revised {
                    "the final report"
                } else {
                    "a draft report"
                }}}),
                true,
            )
        }
        Mode::Stubborn => {
            return futures::stream::iter([opening, working])
                .chain(futures::stream::pending())
                .boxed();
        }
    };
    if input["emitNul"].as_bool().unwrap_or(false) {
        // Output holding real U+0000, made up by the agent so that no stored
        // input has already been cleaned.
        let tool_result = status_event(
            &task_id,
            TaskState::Working,
            json!({"type": "tool_result", "id": "call-1", "ok": true, "summary": "done",
                "result": [{"a\0b": "made\0up", "literal": "made\\u0000up", "sentinel-key-7f3a": "made\0up"}]}),
            false,
        );
        let done = status_event(
            &task_id,
            TaskState::Completed,
            json!({"result": {"text": "made\0up"}}),
            true,
        );
        return futures::stream::iter([opening, working, tool_result, done]).boxed();
    }
    if input["emitCollidingNul"].as_bool().unwrap_or(false) {
        let colliding: Value =
            serde_json::from_str(r#"{"sentinel-key-7f3a\u0000":1,"sentinel-key-7f3a\uFFFD":2}"#)
                .unwrap();
        assert!(colliding.to_string().contains("sentinel-key-7f3a"));
        let tool_result = status_event(
            &task_id,
            TaskState::Working,
            json!({"type": "tool_result", "id": "call-1", "ok": true, "summary": "done",
                "result": colliding}),
            false,
        );
        let done = status_event(
            &task_id,
            TaskState::Completed,
            json!({"result": {"text": "done"}}),
            true,
        );
        return futures::stream::iter([opening, working, tool_result, done]).boxed();
    }
    if live_deltas {
        let deltas = ["text", "reasoning", "tool_args", "tool_output"]
            .into_iter()
            .map(|kind| {
                status_event(
                    &task_id,
                    TaskState::Working,
                    json!({"type": "text_delta", "msg": "live-msg", "block": 0,
                        "kind": kind, "offset": 0, "text": "x".repeat(2048), "turn": 999}),
                    false,
                )
            });
        let mut items = vec![opening];
        items.extend(deltas);
        items.extend([working, terminal]);
        return futures::stream::iter(items).boxed();
    }
    futures::stream::iter([opening, working, terminal]).boxed()
}

/// One `status-update` event whose data part is a contract event (§13.4).
fn status_event(task_id: &str, state: TaskState, data: Value, is_final: bool) -> StreamResult {
    let event = TaskStatusUpdateEvent {
        kind: KIND_STATUS_UPDATE.to_owned(),
        task_id: task_id.to_owned(),
        context_id: "ctx".to_owned(),
        status: TaskStatus {
            state,
            message: None,
            timestamp: None,
        },
        is_final,
        metadata: None,
    };
    StreamResult::StatusUpdate(TaskStatusUpdateEvent {
        status: TaskStatus {
            message: Some(Message {
                kind: KIND_MESSAGE.to_owned(),
                message_id: format!("msg-{task_id}"),
                role: Role::Agent,
                parts: vec![Part::data(data).expect("data part")],
                context_id: Some("ctx".to_owned()),
                task_id: Some(task_id.to_owned()),
                metadata: None,
                extensions: Vec::new(),
                reference_task_ids: Vec::new(),
            }),
            ..event.status
        },
        ..event
    })
}

fn failure(id: Value, code: i64, message: &str) -> Response {
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        Json(JsonRpcResponse::<Value>::failure(
            id,
            JsonRpcError::new(code, message),
        )),
    )
        .into_response()
}

fn sse(
    id: Value,
    events: impl futures::Stream<Item = StreamResult> + Send + 'static,
    malformed: bool,
) -> Response {
    let stream = events.enumerate().flat_map(move |(index, item)| {
        let payload = serde_json::to_string(&JsonRpcResponse::success(id.clone(), item))
            .expect("stream result serializes");
        let chunk = Event::default()
            .event("message")
            .id(index.to_string())
            .data(payload);
        let mut chunks = Vec::new();
        if malformed && index == 1 {
            chunks.push(Ok::<_, Infallible>(
                Event::default().event("message").data("{not-json"),
            ));
        }
        chunks.push(Ok(chunk));
        futures::stream::iter(chunks)
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

/// A stream that yields only malformed payloads, then stalls: the shape of
/// an agent whose every frame is garbage.
fn garbage_sse() -> Response {
    let frames =
        (0..8).map(|_| Ok::<_, Infallible>(Event::default().event("message").data("{not-json")));
    Sse::new(futures::stream::iter(frames).chain(futures::stream::pending()))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

/// A stream that ends inside its second event: the opening task arrives,
/// then the body stops mid-frame, as a deleted pod's does.
fn truncated_sse(
    id: Value,
    events: impl futures::Stream<Item = StreamResult> + Send + 'static,
) -> Response {
    use axum::body::Body;
    let body = futures::stream::once(async move {
        let mut items = Box::pin(events);
        let opening = items.next().await.expect("opening");
        let payload = serde_json::to_string(&JsonRpcResponse::success(id, opening))
            .expect("stream result serializes");
        Ok::<_, Infallible>(format!(
            "event: message\ndata: {payload}\n\ndata: {{\"partial\":"
        ))
    });
    axum::response::Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "text/event-stream")
        .body(Body::from_stream(body))
        .expect("response")
}

/// Severings each flapping task still owes, shared by its first stream and
/// every resubscribe of it. Keyed by the scripted task id so parallel tests
/// do not spend each other's breaks.
static SEVERS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, u32>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

fn arm_sever(task_id: &str, sever: u32) {
    SEVERS
        .lock()
        .expect("sever lock")
        .insert(task_id.to_owned(), sever);
}

/// The severings still owed after spending one reopen. `u32::MAX` never spends.
fn take_sever(task_id: &str) -> u32 {
    let mut severs = SEVERS.lock().expect("sever lock");
    let left = severs.get(task_id).copied().unwrap_or(0);
    if left == u32::MAX {
        return u32::MAX;
    }
    let next = left.saturating_sub(1);
    severs.insert(task_id.to_owned(), next);
    next
}

/// A stream that ends mid-frame while `sever` is still owed, and runs to its
/// verdict once nothing is owed. `u32::MAX` ends mid-frame on every open.
fn flap_sse(
    id: Value,
    events: impl futures::Stream<Item = StreamResult> + Send + 'static,
    sever: u32,
) -> Response {
    if sever == 0 {
        return sse(id, events, false);
    }
    truncated_sse(id, events)
}
