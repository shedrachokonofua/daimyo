//! Shared A2A 0.3.0 JSON-RPC + SSE server helpers for Axum handlers.
//!
//! Used by `daimyo-molecule`, `daimyo-a2a::testing::EchoAgent`, and
//! `daimyo-conformance::testing::BrokenAgent` so envelope parsing, parameter
//! decoding, SSE streaming, status construction, and in-memory task tracking
//! live in one place.

use std::convert::Infallible;
use std::time::Duration;

use axum::Json;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use futures::StreamExt;
use futures::stream::{self, BoxStream, Stream};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::{RwLock, broadcast, watch};

use crate::protocol::{
    CODE_INVALID_PARAMS, CODE_INVALID_REQUEST, CODE_TASK_NOT_CANCELABLE, CODE_TASK_NOT_FOUND,
    JsonRpcError, JsonRpcRequest, JsonRpcResponse, KIND_MESSAGE, KIND_STATUS_UPDATE, Message, Part,
    Role, StreamResult, Task, TaskState, TaskStatus, TaskStatusUpdateEvent,
};

/// Behavior when a broadcast subscriber falls behind the ring buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LagPolicy {
    /// Drop lagged items and continue streaming subsequent events.
    Skip,
    /// End the stream so the client can resubscribe and replay durable events.
    Close,
}

/// Validates `Content-Type: application/json` and decodes a JSON-RPC 2.0
/// request envelope, returning a ready-made JSON-RPC error HTTP response on
/// failure.
#[allow(clippy::result_large_err)]
pub fn parse_rpc_request(
    headers: &HeaderMap,
    body: &str,
) -> Result<JsonRpcRequest<Value>, Response> {
    if !headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .starts_with("application/json")
    {
        return Err(json_rpc(JsonRpcResponse::<Value>::failure(
            Value::Null,
            JsonRpcError::new(
                CODE_INVALID_REQUEST,
                "content type must be application/json",
            ),
        )));
    }
    match serde_json::from_str::<JsonRpcRequest<Value>>(body) {
        Ok(request) if request.jsonrpc == "2.0" && !request.method.is_empty() => Ok(request),
        _ => Err(json_rpc(JsonRpcResponse::<Value>::failure(
            Value::Null,
            JsonRpcError::new(CODE_INVALID_REQUEST, "invalid request"),
        ))),
    }
}

/// Decodes typed JSON-RPC `params`, returning `-32602` (`INVALID_PARAMS`) when
/// missing or malformed.
pub fn decode_params<T: DeserializeOwned>(value: Option<&Value>) -> Result<T, JsonRpcError> {
    let Some(value) = value else {
        return Err(JsonRpcError::new(CODE_INVALID_PARAMS, "missing params"));
    };
    serde_json::from_value(value.clone())
        .map_err(|error| JsonRpcError::new(CODE_INVALID_PARAMS, error.to_string()))
}

/// Encodes a JSON-RPC 2.0 response as HTTP 200 `application/json`.
pub fn json_rpc<T: Serialize>(response: JsonRpcResponse<T>) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        Json(response),
    )
        .into_response()
}

/// Streams [`StreamResult`] items wrapped as JSON-RPC 2.0 SSE `data:` frames
/// with a 15-second keep-alive comment.
pub fn sse<S>(id: Value, events: S) -> Response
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

/// Whether `result` is a terminal `status-update` frame (`is_final == true`).
pub fn is_final(result: &StreamResult) -> bool {
    matches!(result, StreamResult::StatusUpdate(event) if event.is_final)
}

/// Turns a broadcast receiver into a [`BoxStream`] that stops after the first
/// final event (or channel close), handling lag according to `lag`.
pub fn live_stream(
    receiver: broadcast::Receiver<StreamResult>,
    lag: LagPolicy,
) -> BoxStream<'static, StreamResult> {
    stream::unfold((receiver, false), move |(mut receiver, done)| async move {
        if done {
            return None;
        }
        loop {
            match receiver.recv().await {
                Ok(event) => {
                    let last = is_final(&event);
                    return Some((event, (receiver, last)));
                }
                Err(broadcast::error::RecvError::Lagged(_)) => match lag {
                    LagPolicy::Skip => continue,
                    LagPolicy::Close => return None,
                },
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    })
    .boxed()
}

/// Builds a [`TaskStatus`] with an optional structured agent `data` message
/// and current RFC 3339 timestamp.
pub fn status_of(state: TaskState, data: Option<Value>) -> TaskStatus {
    let message = data.map(|data| Message {
        kind: KIND_MESSAGE.to_owned(),
        role: Role::Agent,
        parts: vec![Part::data(data).expect("status data is a json object")],
        message_id: format!("m-{}", Utc::now().timestamp_nanos_opt().unwrap_or(0)),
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

/// Builds a [`StreamResult::StatusUpdate`] event.
pub fn status_event(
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

/// In-memory A2A task registry supporting `tasks/get`, `tasks/cancel`,
/// `tasks/resubscribe`, and `/status` busy tracking.
#[derive(Default)]
pub struct TaskRegistry {
    tasks: RwLock<Vec<TaskRecord>>,
}

struct TaskRecord {
    task: Task,
    events: Vec<StreamResult>,
    live: broadcast::Sender<StreamResult>,
    cancel: watch::Sender<bool>,
}

/// Handle returned when a task is inserted into [`TaskRegistry`].
pub struct RegisteredTask {
    /// Broadcast sender for live SSE subscribers.
    pub live: broadcast::Sender<StreamResult>,
    /// Initial subscription created before any events are emitted.
    pub subscription: broadcast::Receiver<StreamResult>,
    /// Cancellation watch receiver triggered by [`TaskRegistry::cancel`].
    pub cancel: watch::Receiver<bool>,
}

impl TaskRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `task` with an initial broadcast channel of capacity `cap`,
    /// recording and broadcasting its opening `StreamResult::Task` event.
    pub async fn insert(&self, task: Task, cap: usize) -> RegisteredTask {
        let (live, _) = broadcast::channel(cap);
        let subscription = live.subscribe();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let opening = StreamResult::Task(task.clone());
        let _ = live.send(opening.clone());
        self.tasks.write().await.push(TaskRecord {
            task,
            events: vec![opening],
            live: live.clone(),
            cancel: cancel_tx,
        });
        RegisteredTask {
            live,
            subscription,
            cancel: cancel_rx,
        }
    }

    /// Records `result` for `task_id` (updating stored status on status
    /// updates) and broadcasts it to live subscribers.
    pub async fn emit(&self, task_id: &str, result: StreamResult) {
        let mut tasks = self.tasks.write().await;
        let Some(record) = tasks.iter_mut().find(|record| record.task.id == task_id) else {
            return;
        };
        if let StreamResult::StatusUpdate(update) = &result {
            record.task.status = update.status.clone();
        }
        record.events.push(result.clone());
        record.live.send(result).ok();
    }

    /// Whether any registered task is still in a non-terminal state.
    pub async fn is_busy(&self) -> bool {
        self.tasks
            .read()
            .await
            .iter()
            .any(|record| !record.task.status.state.is_terminal())
    }

    /// Looks up a task snapshot (`tasks/get`).
    pub async fn get(&self, task_id: &str) -> Result<Task, JsonRpcError> {
        self.tasks
            .read()
            .await
            .iter()
            .find(|record| record.task.id == task_id)
            .map(|record| record.task.clone())
            .ok_or_else(|| JsonRpcError::new(CODE_TASK_NOT_FOUND, "task not found"))
    }

    /// Signals cancellation for a non-terminal task (`tasks/cancel`).
    pub async fn cancel(&self, task_id: &str) -> Result<Task, JsonRpcError> {
        let tasks = self.tasks.read().await;
        let record = tasks
            .iter()
            .find(|record| record.task.id == task_id)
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

    /// Returns a gapless replay-plus-live stream for `task_id`
    /// (`tasks/resubscribe`).
    pub async fn resubscribe(
        &self,
        task_id: &str,
        lag: LagPolicy,
    ) -> Result<BoxStream<'static, StreamResult>, JsonRpcError> {
        let tasks = self.tasks.read().await;
        let record = tasks
            .iter()
            .find(|record| record.task.id == task_id)
            .ok_or_else(|| JsonRpcError::new(CODE_TASK_NOT_FOUND, "task not found"))?;
        let receiver = record.live.subscribe();
        let replay = record.events.clone();
        let done = record.task.status.state.is_terminal();
        drop(tasks);
        let tail = if done {
            stream::empty().boxed()
        } else {
            live_stream(receiver, lag)
        };
        Ok(stream::iter(replay).chain(tail).boxed())
    }
}
