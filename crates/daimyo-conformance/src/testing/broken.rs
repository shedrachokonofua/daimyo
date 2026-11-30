//! A deliberately broken agent: wrong card skills, a malformed known event,
//! and an ignored cancel.
//!
//! The sample-input stream emits a `text` data part missing its required text
//! (so the client errors) and then completes. The long-running stream behaves
//! like a normal agent but ignores `tasks/cancel`, so the cancel check times
//! out. `tasks/resubscribe` replays correctly, and `/status` tracks the
//! long-running task.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use daimyo_a2a::server::{
    LagPolicy, TaskRegistry, decode_params, json_rpc, live_stream, parse_rpc_request, sse,
    status_event, status_of,
};
use daimyo_a2a::{
    AgentCapabilities, AgentCard, AgentSkill, CODE_INVALID_PARAMS, CODE_METHOD_NOT_FOUND,
    JsonRpcError, JsonRpcRequest, JsonRpcResponse, KIND_TASK, METHOD_MESSAGE_STREAM,
    METHOD_TASKS_CANCEL, METHOD_TASKS_GET, METHOD_TASKS_RESUBSCRIBE, MessageSendParams, Part,
    StreamResult, Task, TaskIdParams, TaskQueryParams, TaskState,
};
use daimyo_types::contract::TaskMessage;
use futures::stream::BoxStream;
use serde_json::{Value, json};
use url::Url;

struct App {
    base: Url,
    tasks: TaskRegistry,
    ids: AtomicU64,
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
            tasks: TaskRegistry::new(),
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

enum RpcReply {
    Json(Box<Task>),
    Stream(BoxStream<'static, StreamResult>),
}

async fn rpc(State(app): State<Arc<App>>, headers: HeaderMap, body: String) -> Response {
    let request = match parse_rpc_request(&headers, &body) {
        Ok(request) => request,
        Err(response) => return response,
    };
    let id = request.id.clone();
    let result = match request.method.as_str() {
        METHOD_MESSAGE_STREAM => message_stream(app, &request).await,
        // Deliberately ignore `tasks/cancel`: return the task as-is so it keeps running.
        METHOD_TASKS_GET | METHOD_TASKS_CANCEL => {
            match decode_params::<TaskQueryParams>(request.params.as_ref()) {
                Ok(params) => app
                    .tasks
                    .get(&params.id)
                    .await
                    .map(|task| RpcReply::Json(Box::new(task))),
                Err(err) => Err(err),
            }
        }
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

    tokio::spawn(async move {
        if sleep_ms > 0 {
            app.tasks
                .emit(
                    &task_id,
                    status_event(
                        &task_id,
                        &context_id,
                        TaskState::Working,
                        Some(json!({"type": "text", "text": "slowly"})),
                        false,
                    ),
                )
                .await;
            tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
        } else {
            // Break: a known event missing the required `text` field.
            app.tasks
                .emit(
                    &task_id,
                    status_event(
                        &task_id,
                        &context_id,
                        TaskState::Working,
                        Some(json!({"type": "text"})),
                        false,
                    ),
                )
                .await;
        }
        app.tasks
            .emit(
                &task_id,
                status_event(
                    &task_id,
                    &context_id,
                    TaskState::Completed,
                    Some(json!({"result": {"ok": true}})),
                    true,
                ),
            )
            .await;
    });
    Ok(RpcReply::Stream(live_stream(
        registered.subscription,
        LagPolicy::Skip,
    )))
}
