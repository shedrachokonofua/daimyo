//! An in-process agent that implements the contract (§13.1) for tests.
//!
//! [`EchoAgent`] binds `127.0.0.1:0` and serves the four endpoints an agent
//! container must serve. Its only operation is `say`: it emits one `text`
//! event and then completes with `{"echo": <input>}`. An input field
//! `sleepMs` delays that completion, so callers can cancel or disconnect and
//! resubscribe while the task is still running. Task state stays in memory
//! for the life of the process, which is what makes `tasks/resubscribe` work.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use daimyo_types::contract::TaskMessage;
use futures::stream::BoxStream;
use serde_json::{Value, json};
use url::Url;

use crate::protocol::{
    AgentCapabilities, AgentCard, AgentSkill, CODE_INVALID_PARAMS, CODE_METHOD_NOT_FOUND,
    JsonRpcError, JsonRpcRequest, JsonRpcResponse, KIND_TASK, METHOD_MESSAGE_STREAM,
    METHOD_TASKS_CANCEL, METHOD_TASKS_GET, METHOD_TASKS_RESUBSCRIBE, MessageSendParams, Part,
    StreamResult, Task, TaskIdParams, TaskQueryParams, TaskState,
};
use crate::server::{
    LagPolicy, TaskRegistry, decode_params, json_rpc, live_stream, parse_rpc_request, sse,
    status_event, status_of,
};

const OPERATION: &str = "say";

struct App {
    base: Url,
    tasks: TaskRegistry,
    ids: AtomicU64,
    /// Whether `daimyo/jobs` answers with a proven-capability handshake.
    jobs: bool,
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
            tasks: TaskRegistry::new(),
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
    let state = if app.tasks.is_busy().await {
        "busy"
    } else {
        "idle"
    };
    Json(json!({"state": state}))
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

enum RpcReply {
    Json(Box<Task>),
    Value(Box<Value>),
    Stream(BoxStream<'static, StreamResult>),
}

async fn rpc(State(app): State<Arc<App>>, headers: HeaderMap, body: String) -> Response {
    let request = match parse_rpc_request(&headers, &body) {
        Ok(request) => request,
        Err(response) => return response,
    };
    let id = request.id.clone();
    let result = match request.method.as_str() {
        "daimyo/jobs" if app.jobs => Ok(RpcReply::Value(Box::new(json!({
            "backgroundJobs": {"supported": true, "kinds": ["subagent", "command"]},
            "jobs": [],
        })))),
        METHOD_MESSAGE_STREAM => message_stream(app, &request).await,
        METHOD_TASKS_GET => match decode_params::<TaskQueryParams>(request.params.as_ref()) {
            Ok(params) => app
                .tasks
                .get(&params.id)
                .await
                .map(|task| RpcReply::Json(Box::new(task))),
            Err(err) => Err(err),
        },
        METHOD_TASKS_CANCEL => match decode_params::<TaskIdParams>(request.params.as_ref()) {
            Ok(params) => app
                .tasks
                .cancel(&params.id)
                .await
                .map(|task| RpcReply::Json(Box::new(task))),
            Err(err) => Err(err),
        },
        METHOD_TASKS_RESUBSCRIBE => match decode_params::<TaskIdParams>(request.params.as_ref()) {
            Ok(params) => app
                .tasks
                .resubscribe(&params.id, LagPolicy::Skip)
                .await
                .map(RpcReply::Stream),
            Err(err) => Err(err),
        },
        _ => Err(JsonRpcError::new(CODE_METHOD_NOT_FOUND, "method not found")),
    };
    match result {
        Ok(RpcReply::Json(task)) => json_rpc(JsonRpcResponse::success(id, *task)),
        Ok(RpcReply::Value(value)) => json_rpc(JsonRpcResponse::success(id, *value)),
        Ok(RpcReply::Stream(events)) => sse(id, events),
        Err(error) => json_rpc(JsonRpcResponse::<Value>::failure(id, error)),
    }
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
    let task = Task {
        kind: KIND_TASK.to_owned(),
        id: task_id.clone(),
        context_id: context_id.clone(),
        status: status_of(TaskState::Submitted, None),
        history: Some(vec![params.message]),
        artifacts: None,
        metadata: None,
    };
    let registered = app.tasks.insert(task, 64).await;

    tokio::spawn(task_say(Say {
        app: Arc::clone(&app),
        task_id,
        context_id,
        input: task_message.input,
        sleep_ms,
        cancel: registered.cancel,
    }));
    Ok(RpcReply::Stream(live_stream(
        registered.subscription,
        LagPolicy::Skip,
    )))
}

struct Say {
    app: Arc<App>,
    task_id: String,
    context_id: String,
    input: Value,
    sleep_ms: u64,
    cancel: tokio::sync::watch::Receiver<bool>,
}

async fn task_say(mut say: Say) {
    let emit = |result: StreamResult| {
        let app = Arc::clone(&say.app);
        let task_id = say.task_id.clone();
        async move {
            app.tasks.emit(&task_id, result).await;
        }
    };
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
