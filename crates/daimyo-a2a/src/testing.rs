//! An in-process agent that implements the contract (§13.1) for tests.
//!
//! [`EchoAgent`] binds `127.0.0.1:0` and serves the four endpoints an agent
//! container must serve. Its only operation is `say`: it emits one `text`
//! event and then completes with `{"echo": <input>}`. An input field
//! `sleepMs` delays that completion, so callers can cancel or disconnect and
//! resubscribe while the task is still running. Task state stays in memory
//! for the life of the process, which is what makes `tasks/resubscribe` work.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use daimyo_types::contract::TaskMessage;
use futures::StreamExt;
use futures::stream::{self, Stream};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::{RwLock, broadcast};
use url::Url;

use crate::protocol::{
    AgentCapabilities, AgentCard, AgentSkill, CODE_INVALID_PARAMS, CODE_INVALID_REQUEST,
    CODE_METHOD_NOT_FOUND, CODE_TASK_NOT_CANCELABLE, CODE_TASK_NOT_FOUND, JsonRpcError,
    JsonRpcRequest, JsonRpcResponse, KIND_MESSAGE, KIND_STATUS_UPDATE, KIND_TASK,
    METHOD_MESSAGE_STREAM, METHOD_TASKS_CANCEL, METHOD_TASKS_GET, METHOD_TASKS_RESUBSCRIBE,
    Message, MessageSendParams, Part, Role, StreamResult, Task, TaskIdParams, TaskQueryParams,
    TaskState, TaskStatus, TaskStatusUpdateEvent,
};

const OPERATION: &str = "say";

struct App {
    base: Url,
    tasks: RwLock<Vec<TaskRecord>>,
    ids: AtomicU64,
    /// Whether `daimyo/jobs` answers with a proven-capability handshake.
    jobs: bool,
}

struct TaskRecord {
    task: Task,
    /// Every event emitted so far, replayed by `tasks/resubscribe`.
    events: Vec<StreamResult>,
    live: broadcast::Sender<StreamResult>,
    cancel: tokio::sync::watch::Sender<bool>,
}

/// A running echo agent.
///
/// The server keeps running after this value is dropped; in-process backends
/// need the agent for the whole process.
pub struct EchoAgent {
    base: Url,
}

impl std::fmt::Debug for EchoAgent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EchoAgent")
            .field("base", &self.base.as_str())
            .finish()
    }
}

impl EchoAgent {
    /// Binds `127.0.0.1:0`, serves the contract, and resolves once the port
    /// accepts connections. The URL has no trailing slash.
    pub async fn spawn() -> Result<Url, Box<dyn std::error::Error + Send + Sync>> {
        EchoAgent::start().await.map(|agent| agent.base)
    }

    /// Spawns an agent whose `daimyo/jobs` list answers with a proven
    /// background-job handshake (both kinds) and no live jobs.
    pub async fn spawn_with_jobs() -> Result<Url, Box<dyn std::error::Error + Send + Sync>> {
        Self::start_jobs(true).await.map(|agent| agent.base)
    }

    /// Spawns the agent and returns its handle.
    pub async fn start() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::start_jobs(false).await
    }

    async fn start_jobs(jobs: bool) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let base: Url = format!("http://127.0.0.1:{port}").parse()?;
        let app = Arc::new(App {
            base: base.clone(),
            tasks: RwLock::new(Vec::new()),
            ids: AtomicU64::new(1),
            jobs,
        });
        let router = router(Arc::clone(&app));
        tokio::spawn(async move {
            axum::serve(listener, router).await.ok();
        });
        Ok(Self { base })
    }

    /// The base URL, with no trailing slash.
    pub fn url(&self) -> &Url {
        &self.base
    }
}

fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/readyz", get(|| async { StatusCode::OK }))
        .route("/status", get(status))
        .route("/.well-known/agent-card.json", get(card))
        .route("/", post(rpc))
        .with_state(app)
}

async fn status(State(app): State<Arc<App>>) -> Json<Value> {
    let busy = app
        .tasks
        .read()
        .await
        .iter()
        .any(|task| !task.task.status.state.is_terminal());
    Json(json!({"state": if busy { "busy" } else { "idle" }}))
}

async fn card(State(app): State<Arc<App>>) -> Json<AgentCard> {
    Json(AgentCard {
        protocol_version: "0.3.0".to_owned(),
        name: "echo".to_owned(),
        description: "Echoes its input. Test agent for the Daimyo contract.".to_owned(),
        url: app.base.to_string(),
        preferred_transport: Some("JSONRPC".to_owned()),
        version: "0.1.0".to_owned(),
        capabilities: AgentCapabilities {
            streaming: Some(true),
            push_notifications: None,
            state_transition_history: None,
        },
        default_input_modes: vec!["application/json".to_owned()],
        default_output_modes: vec!["application/json".to_owned()],
        skills: vec![AgentSkill {
            id: OPERATION.to_owned(),
            name: "Say".to_owned(),
            description: "Returns the input unchanged, wrapped as {\"echo\": input}.".to_owned(),
            tags: vec!["test".to_owned()],
            examples: None,
            input_modes: None,
            output_modes: None,
        }],
        supports_authenticated_extended_card: None,
        security_schemes: None,
        security: None,
    })
}

async fn rpc(State(app): State<Arc<App>>, headers: HeaderMap, body: String) -> Response {
    if !headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .starts_with("application/json")
    {
        return json_rpc(JsonRpcResponse::<Value>::failure(
            Value::Null,
            JsonRpcError::new(
                CODE_INVALID_REQUEST,
                "content type must be application/json",
            ),
        ));
    }
    let request = match serde_json::from_str::<JsonRpcRequest<Value>>(&body) {
        Ok(request) if request.jsonrpc == "2.0" && !request.method.is_empty() => request,
        _ => {
            return json_rpc(JsonRpcResponse::<Value>::failure(
                Value::Null,
                JsonRpcError::new(CODE_INVALID_REQUEST, "invalid request"),
            ));
        }
    };
    let id = request.id.clone();
    let result = match request.method.as_str() {
        "daimyo/jobs" if app.jobs => Ok(RpcReply::Value(Box::new(json!({
            "backgroundJobs": {"supported": true, "kinds": ["subagent", "command"]},
            "jobs": [],
        })))),
        METHOD_MESSAGE_STREAM => message_stream(app, &request).await,
        METHOD_TASKS_GET => tasks_get(&app, &request)
            .await
            .map(|task| RpcReply::Json(Box::new(task))),
        METHOD_TASKS_CANCEL => tasks_cancel(&app, &request)
            .await
            .map(|task| RpcReply::Json(Box::new(task))),
        METHOD_TASKS_RESUBSCRIBE => resubscribe(&app, &request).await,
        _ => Err(JsonRpcError::new(CODE_METHOD_NOT_FOUND, "method not found")),
    };
    match result {
        Ok(RpcReply::Json(task)) => json_rpc(JsonRpcResponse::success(id, *task)),
        Ok(RpcReply::Value(value)) => json_rpc(JsonRpcResponse::success(id, *value)),
        Ok(RpcReply::Stream(events)) => sse(id, events),
        Err(error) => json_rpc(JsonRpcResponse::<Value>::failure(id, error)),
    }
}

enum RpcReply {
    Json(Box<Task>),
    Value(Box<Value>),
    Stream(stream::BoxStream<'static, StreamResult>),
}

async fn message_stream(
    app: Arc<App>,
    request: &JsonRpcRequest<Value>,
) -> Result<RpcReply, JsonRpcError> {
    let params: MessageSendParams = decode_params(request.params.as_ref())?;
    let data = params
        .message
        .parts
        .iter()
        .find_map(Part::data_value)
        .cloned()
        .ok_or_else(|| JsonRpcError::new(CODE_INVALID_PARAMS, "message needs one data part"))?;
    let task_message: TaskMessage = serde_json::from_value(Value::Object(data))
        .map_err(|error| JsonRpcError::new(CODE_INVALID_PARAMS, error.to_string()))?;
    if task_message.operation.as_str() != OPERATION {
        return Err(JsonRpcError::new(
            CODE_INVALID_PARAMS,
            format!("unknown operation {}", task_message.operation),
        ));
    }

    let n = app.ids.fetch_add(1, Ordering::Relaxed);
    let task_id = format!("task-{n}");
    let context_id = format!("ctx-{n}");
    let sleep_ms = task_message
        .input
        .get("sleepMs")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let (live, _) = broadcast::channel(64);
    let subscription = live.subscribe();
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let task = Task {
        kind: KIND_TASK.to_owned(),
        id: task_id.clone(),
        context_id: context_id.clone(),
        status: status_of(TaskState::Submitted, None),
        history: Some(vec![params.message]),
        artifacts: None,
        metadata: None,
    };
    let opening = StreamResult::Task(task.clone());
    app.tasks.write().await.push(TaskRecord {
        task,
        events: vec![opening.clone()],
        live: live.clone(),
        cancel: cancel_tx,
    });

    tokio::spawn(task_say(Say {
        app: Arc::clone(&app),
        task_id,
        context_id,
        input: task_message.input,
        sleep_ms,
        live,
        cancel: cancel_rx,
        opening,
    }));
    Ok(RpcReply::Stream(live_stream(subscription)))
}

struct Say {
    app: Arc<App>,
    task_id: String,
    context_id: String,
    input: Value,
    sleep_ms: u64,
    live: broadcast::Sender<StreamResult>,
    cancel: tokio::sync::watch::Receiver<bool>,
    opening: StreamResult,
}

async fn task_say(mut say: Say) {
    let emit = |result: StreamResult| {
        let app = Arc::clone(&say.app);
        let task_id = say.task_id.clone();
        let live = say.live.clone();
        async move {
            record(&app, &task_id, result.clone()).await;
            live.send(result).ok();
        }
    };
    emit(say.opening).await;
    emit(status_event(
        &say.task_id,
        &say.context_id,
        TaskState::Working,
        Some(json!({"type": "text", "text": "echo"})),
        false,
    ))
    .await;
    // A `toolResult` input carries the content blocks a preserved MCP tool
    // result would (§13.4): the call and its result are progress events
    // before the turn settles.
    if let Some(blocks) = say.input.get("toolResult") {
        emit(status_event(
            &say.task_id,
            &say.context_id,
            TaskState::Working,
            Some(json!({"type": "tool_call", "id": "call-1", "name": "write",
                "args": {"path": "xd://mcp__agents_trip_planner_ask"}})),
            false,
        ))
        .await;
        emit(status_event(
            &say.task_id,
            &say.context_id,
            TaskState::Working,
            Some(json!({"type": "tool_result", "id": "call-1", "ok": true,
                "summary": "the delegated agent answered",
                "result": blocks.clone()})),
            false,
        ))
        .await;
    }

    let mut left = Duration::from_millis(say.sleep_ms);
    loop {
        if *say.cancel.borrow() {
            emit(status_event(
                &say.task_id,
                &say.context_id,
                TaskState::Canceled,
                None,
                true,
            ))
            .await;
            return;
        }
        if left.is_zero() {
            break;
        }
        let step = left.min(Duration::from_millis(50));
        tokio::select! {
            _ = tokio::time::sleep(step) => left = left.saturating_sub(step),
            _ = say.cancel.changed() => {}
        }
    }
    let result = json!({"result": {"echo": say.input}});
    emit(status_event(
        &say.task_id,
        &say.context_id,
        TaskState::Completed,
        Some(result),
        true,
    ))
    .await;
}

async fn record(app: &App, task_id: &str, result: StreamResult) {
    let mut tasks = app.tasks.write().await;
    let Some(record) = tasks.iter_mut().find(|record| record.task.id == task_id) else {
        return;
    };
    if let StreamResult::StatusUpdate(update) = &result {
        record.task.status = update.status.clone();
    }
    record.events.push(result);
}

async fn tasks_get(app: &App, request: &JsonRpcRequest<Value>) -> Result<Task, JsonRpcError> {
    let params: TaskQueryParams = decode_params(request.params.as_ref())?;
    let tasks = app.tasks.read().await;
    tasks
        .iter()
        .find(|record| record.task.id == params.id)
        .map(|record| record.task.clone())
        .ok_or_else(|| JsonRpcError::new(CODE_TASK_NOT_FOUND, "task not found"))
}

async fn tasks_cancel(app: &App, request: &JsonRpcRequest<Value>) -> Result<Task, JsonRpcError> {
    let params: TaskIdParams = decode_params(request.params.as_ref())?;
    let tasks = app.tasks.read().await;
    let record = tasks
        .iter()
        .find(|record| record.task.id == params.id)
        .ok_or_else(|| JsonRpcError::new(CODE_TASK_NOT_FOUND, "task not found"))?;
    if record.task.status.state.is_terminal() {
        return Err(JsonRpcError::new(
            CODE_TASK_NOT_CANCELABLE,
            "task cannot be canceled",
        ));
    }
    record.cancel.send(true).ok();
    Ok(record.task.clone())
}

async fn resubscribe(app: &App, request: &JsonRpcRequest<Value>) -> Result<RpcReply, JsonRpcError> {
    let params: TaskIdParams = decode_params(request.params.as_ref())?;
    let tasks = app.tasks.read().await;
    let record = tasks
        .iter()
        .find(|record| record.task.id == params.id)
        .ok_or_else(|| JsonRpcError::new(CODE_TASK_NOT_FOUND, "task not found"))?;
    // The receiver only observes sends made after `subscribe`, and `record`
    // needs the write lock this read lock excludes, so `replay` and the live
    // tail are disjoint and gapless.
    let receiver = record.live.subscribe();
    let replay = record.events.clone();
    let done = record.task.status.state.is_terminal();
    drop(tasks);
    let tail = if done {
        stream::empty().boxed()
    } else {
        live_stream(receiver)
    };
    Ok(RpcReply::Stream(stream::iter(replay).chain(tail).boxed()))
}

fn live_stream(
    receiver: broadcast::Receiver<StreamResult>,
) -> stream::BoxStream<'static, StreamResult> {
    stream::unfold((receiver, false), |(mut receiver, done)| async move {
        if done {
            return None;
        }
        loop {
            match receiver.recv().await {
                Ok(event) => return Some((event.clone(), (receiver, is_final(&event)))),
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    })
    .boxed()
}

fn is_final(result: &StreamResult) -> bool {
    matches!(result, StreamResult::StatusUpdate(event) if event.is_final)
}

fn decode_params<T: serde::de::DeserializeOwned>(value: Option<&Value>) -> Result<T, JsonRpcError> {
    let Some(value) = value else {
        return Err(JsonRpcError::new(CODE_INVALID_PARAMS, "missing params"));
    };
    serde_json::from_value(value.clone())
        .map_err(|error| JsonRpcError::new(CODE_INVALID_PARAMS, error.to_string()))
}

fn status_of(state: TaskState, data: Option<Value>) -> TaskStatus {
    let message = data.map(|data| Message {
        kind: KIND_MESSAGE.to_owned(),
        role: Role::Agent,
        parts: vec![Part::data(data).expect("status data is a json object")],
        message_id: format!("m-{}", Utc::now().timestamp_millis()),
        task_id: None,
        context_id: None,
        metadata: None,
        extensions: Vec::new(),
        reference_task_ids: Vec::new(),
    });
    TaskStatus {
        state,
        message,
        timestamp: Some(Utc::now().to_rfc3339()),
    }
}

fn status_event(
    task_id: &str,
    context_id: &str,
    state: TaskState,
    data: Option<Value>,
    is_final: bool,
) -> StreamResult {
    StreamResult::StatusUpdate(TaskStatusUpdateEvent {
        kind: KIND_STATUS_UPDATE.to_owned(),
        task_id: task_id.to_owned(),
        context_id: context_id.to_owned(),
        status: status_of(state, data),
        is_final,
        metadata: None,
    })
}

fn sse<S>(id: Value, events: S) -> Response
where
    S: Stream<Item = StreamResult> + Send + 'static,
{
    let frames = events.map(move |result| {
        let response = JsonRpcResponse::success(id.clone(), result);
        Ok::<_, Infallible>(
            Event::default()
                .json_data(response)
                .unwrap_or_else(|_| Event::default().comment("unserializable")),
        )
    });
    Sse::new(frames)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

fn json_rpc<T: Serialize>(response: JsonRpcResponse<T>) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        Json(response),
    )
        .into_response()
}
