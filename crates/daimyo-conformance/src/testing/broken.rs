//! A deliberately broken agent: wrong card skills, a non-vocabulary event,
//! and an ignored cancel.
//!
//! The sample-input stream emits a `bogus_event` data part (so the client
//! errors) and then completes. The long-running (sleep-input) stream behaves
//! like a normal agent but ignores `tasks/cancel`, so the cancel check times
//! out. `tasks/resubscribe` replays correctly, and `/status` tracks the
//! long-running task.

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
use daimyo_a2a::{
    AgentCapabilities, AgentCard, AgentSkill, JsonRpcError, JsonRpcRequest, JsonRpcResponse,
    Message, MessageSendParams, Part, Role, StreamResult, Task, TaskIdParams, TaskQueryParams,
    TaskState, TaskStatus, TaskStatusUpdateEvent,
};
use daimyo_types::contract::TaskMessage;
use futures::StreamExt;
use futures::stream::{self, Stream};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::RwLock;
use tokio::sync::broadcast;
use url::Url;

/// A2A method names and wire constants (mirroring `daimyo_a2a::protocol`).
mod consts {
    pub const KIND_MESSAGE: &str = "message";
    pub const KIND_STATUS_UPDATE: &str = "status-update";
    pub const KIND_TASK: &str = "task";
    pub const METHOD_MESSAGE_STREAM: &str = "message/stream";
    pub const METHOD_TASKS_GET: &str = "tasks/get";
    pub const METHOD_TASKS_CANCEL: &str = "tasks/cancel";
    pub const METHOD_TASKS_RESUBSCRIBE: &str = "tasks/resubscribe";
    pub const CODE_INVALID_REQUEST: i64 = -32600;
    pub const CODE_METHOD_NOT_FOUND: i64 = -32601;
    pub const CODE_INVALID_PARAMS: i64 = -32602;
    pub const CODE_TASK_NOT_FOUND: i64 = -32001;
}

use self::consts::*;

struct App {
    base: Url,
    tasks: RwLock<Vec<TaskRecord>>,
    ids: AtomicU64,
}

struct TaskRecord {
    task: Task,
    events: Vec<StreamResult>,
    live: broadcast::Sender<StreamResult>,
}

/// A running broken agent.
pub struct BrokenAgent {
    base: Url,
}

impl BrokenAgent {
    /// Binds `127.0.0.1:0` and serves the broken contract.
    pub async fn start() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let base: Url = format!("http://127.0.0.1:{port}").parse()?;
        let app = Arc::new(App {
            base: base.clone(),
            tasks: RwLock::new(Vec::new()),
            ids: AtomicU64::new(1),
        });
        tokio::spawn(async move {
            axum::serve(listener, router(app)).await.ok();
        });
        Ok(Self { base })
    }

    /// The base URL, with no trailing slash.
    pub fn url(&self) -> &Url {
        &self.base
    }
}

/// Serves the broken contract: card, status, and the JSON-RPC endpoint.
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
        name: "broken".to_owned(),
        description: "A deliberately non-conforming agent.".to_owned(),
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
            id: "shout".to_owned(),
            name: "Shout".to_owned(),
            description: "Declares an operation the spec does not.".to_owned(),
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
        Ok(RpcReply::Stream(events)) => sse(id, events),
        Err(error) => json_rpc(JsonRpcResponse::<Value>::failure(id, error)),
    }
}

enum RpcReply {
    Json(Box<Task>),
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
    if task_message.operation.as_str() != "say" {
        return Err(JsonRpcError::new(
            CODE_INVALID_PARAMS,
            format!("unknown operation {}", task_message.operation),
        ));
    }

    let n = app.ids.fetch_add(1, Ordering::Relaxed);
    let task_id = format!("broken-{n}");
    let context_id = format!("broken-ctx-{n}");
    let sleep_ms = task_message
        .input
        .get("sleepMs")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let (live, _) = broadcast::channel(64);
    let subscription = live.subscribe();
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
    });

    tokio::spawn(run_broken(InFlight {
        app: Arc::clone(&app),
        task_id,
        context_id,
        sleep_ms,
        live,
        opening,
    }));
    Ok(RpcReply::Stream(live_stream(subscription)))
}

struct InFlight {
    app: Arc<App>,
    task_id: String,
    context_id: String,
    sleep_ms: u64,
    live: broadcast::Sender<StreamResult>,
    opening: StreamResult,
}

async fn run_broken(task: InFlight) {
    let emit = |result: StreamResult| {
        let app = Arc::clone(&task.app);
        let task_id = task.task_id.clone();
        let live = task.live.clone();
        async move {
            record(&app, &task_id, result.clone()).await;
            live.send(result).ok();
        }
    };
    emit(task.opening).await;
    if task.sleep_ms > 0 {
        // Behave, but slowly: a valid event, then a long sleep during which
        // `tasks/cancel` is accepted and ignored.
        emit(status_event(
            &task.task_id,
            &task.context_id,
            TaskState::Working,
            Some(json!({"type": "text", "text": "slowly"})),
            false,
        ))
        .await;
        tokio::time::sleep(Duration::from_millis(task.sleep_ms)).await;
        emit(status_event(
            &task.task_id,
            &task.context_id,
            TaskState::Completed,
            Some(json!({"result": {"ok": true}})),
            true,
        ))
        .await;
        return;
    }
    // Break: a status update outside the §13.4 vocabulary.
    emit(status_event(
        &task.task_id,
        &task.context_id,
        TaskState::Working,
        Some(json!({"type": "bogus_event", "x": 1})),
        false,
    ))
    .await;
    emit(status_event(
        &task.task_id,
        &task.context_id,
        TaskState::Completed,
        Some(json!({"result": {"ok": true}})),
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

/// Accepts the cancel and ignores it: the task keeps running.
async fn tasks_cancel(app: &App, request: &JsonRpcRequest<Value>) -> Result<Task, JsonRpcError> {
    tasks_get(app, request).await
}

async fn resubscribe(app: &App, request: &JsonRpcRequest<Value>) -> Result<RpcReply, JsonRpcError> {
    let params: TaskIdParams = decode_params(request.params.as_ref())?;
    let tasks = app.tasks.read().await;
    let record = tasks
        .iter()
        .find(|record| record.task.id == params.id)
        .ok_or_else(|| JsonRpcError::new(CODE_TASK_NOT_FOUND, "task not found"))?;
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
