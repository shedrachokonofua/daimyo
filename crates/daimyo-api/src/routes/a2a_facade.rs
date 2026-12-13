//! The A2A facade: one agent reachable as an A2A 0.3.0 endpoint (§14.2).
//!
//! Each agent is reachable at `/a2a/{org}/{project}/{agent}` with a card
//! generated from its `stable` revision (one A2A skill per operation, with
//! the operation's schemas in the skill metadata). `message/send` and
//! `message/stream` create a task: the message data part must carry
//! `{operation, input}`, the idempotency key is the A2A `messageId`, and the
//! trigger kind is `a2a`. `tasks/get`, `tasks/cancel` and `tasks/resubscribe`
//! map to the task; the A2A task id is the task id. Task events re-encode as A2A
//! status-updates with the §13.4 vocabulary, and the final status carries
//! `{result}` / `{blocked}` or a failed state.
//!
//! For an agent with sessions enabled, a message carrying a `contextId` is a
//! turn of the session that context names: a new context id creates the
//! session against the operation the data part names, and the same context id
//! queues another turn (§14.2). A context id that is a session id (a ULID)
//! names that session; any other client-chosen id (a2a-sdk mints a uuid4)
//! maps to the session the facade created for it, per principal and agent.
//! The task echoes the session id as its `contextId` (§14.2), so the session
//! is addressable as `GET /v1/sessions/{id}`; a later message may send either
//! id and reaches the same session. `message/stream` on a turn streams
//! the turn's events. Agents without sessions ignore the context id, so a
//! client that always sends one keeps working.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::body::Body;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use daimyo_a2a::{
    AgentCapabilities, AgentCard, AgentSkill, CODE_INVALID_PARAMS, CODE_INVALID_REQUEST,
    CODE_METHOD_NOT_FOUND, CODE_PARSE_ERROR, CODE_TASK_NOT_CANCELABLE, CODE_TASK_NOT_FOUND,
    JsonRpcError, JsonRpcRequest, JsonRpcResponse, KIND_MESSAGE, KIND_STATUS_UPDATE, KIND_TASK,
    Message, MessageSendParams, Part, Role, StreamResult, Task, TaskIdParams, TaskQueryParams,
    TaskState as A2aTaskState, TaskStatus, TaskStatusUpdateEvent,
};
use futures::StreamExt;
/// JSON-RPC code for an internal failure (no protocol constant exists).
const CODE_INTERNAL_ERROR: i64 = -32603;
/// JSON-RPC implementation-defined server error for a refused quota: the
/// caller asked for nothing invalid, so it is not `-32602` (no protocol
/// constant exists; the `quota-exceeded` problem rides in `data`).
const CODE_QUOTA_EXCEEDED: i64 = -32000;
use daimyo_config::CompiledRevision;
use daimyo_engine::CreateTask;
use daimyo_store::{a2a_contexts, agents, endpoints, revisions};
use daimyo_types::contract::AgentEvent;
use daimyo_types::events::{CloudEvent, TASK_EVENT_V1, TASK_STATE_V1};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SessionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use serde_json::{Map, Value, json};

use crate::extract::Path;
use crate::state::ApiState;

/// `message/send`: create a task and block until it is terminal (§14.2).
const METHOD_MESSAGE_SEND: &str = "message/send";
use daimyo_a2a::{
    METHOD_MESSAGE_STREAM, METHOD_TASKS_CANCEL, METHOD_TASKS_GET, METHOD_TASKS_RESUBSCRIBE,
};

/// How long `message/send` waits for the terminal event before giving up.
const SEND_TIMEOUT: Duration = Duration::from_secs(600);
/// How often `message/send` re-reads the task while waiting.
const SEND_POLL: Duration = Duration::from_millis(200);

/// The longest client-chosen `contextId` the facade maps onto a session.
const MAX_CONTEXT_ID_LEN: usize = 256;
/// The name of the bearer scheme the agent card declares.
const BEARER_SCHEME: &str = "bearer";

/// Path parameters of the A2A routes: the addressed agent.
#[derive(serde::Deserialize)]
pub struct A2aPath {
    /// Organization owning the agent.
    pub org: OrgName,
    /// Project owning the agent.
    pub project: ProjectName,
    /// Agent name.
    pub agent: AgentName,
}

/// `GET /a2a/{org}/{project}/{agent}/.well-known/agent-card.json`.
///
/// The card is generated from the `stable` revision: one skill per operation
/// with `capabilities.streaming = true`. The operation input/output schemas
/// ride in the skill metadata, because A2A skills carry no schema fields.
#[utoipa::path(
    get,
    path = "/a2a/{org}/{project}/{agent}/.well-known/agent-card.json",
    tag = "a2a",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("project" = String, Path, description = "Project name"),
        ("agent" = String, Path, description = "Agent name"),
    ),
    responses(
        (status = 200, description = "The A2A agent card.", body = crate::dto::JsonDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such agent or no stable revision.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn agent_card(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<A2aPath>,
) -> Response {
    match card_for(&state, &principal, &path).await {
        Ok(card) => Json(card).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /a2a/{org}/{project}/{agent}` — the JSON-RPC endpoint (§14.2).
///
/// Dispatches on `method`. Unknown methods and unparsable envelopes are
/// JSON-RPC errors, never problems: A2A clients speak JSON-RPC, so the
/// transport error must be one too. A body that is not JSON is a parse error
/// (`-32700`); JSON that is not a request object is an invalid request
/// (`-32600`) that still echoes the request's `id` when it carries one.
#[utoipa::path(
    post,
    path = "/a2a/{org}/{project}/{agent}",
    tag = "a2a",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("project" = String, Path, description = "Project name"),
        ("agent" = String, Path, description = "Agent name"),
    ),
    request_body(content = crate::dto::JsonDoc, description = "A JSON-RPC 2.0 request: `message/send`, `message/stream`, `tasks/get`, `tasks/cancel` or `tasks/resubscribe`."),
    responses(
        (status = 200, description = "A JSON-RPC 2.0 response, or server-sent events for `message/stream` and `tasks/resubscribe`.", body = crate::dto::JsonDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn jsonrpc(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<A2aPath>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let raw: Value = match serde_json::from_str(&body) {
        Ok(raw) => raw,
        Err(_) => {
            return rpc_error(Value::Null, CODE_PARSE_ERROR, "the body is not JSON", None);
        }
    };
    let id = envelope_id(&raw);
    let envelope: JsonRpcRequest<Value> = match serde_json::from_value(raw) {
        Ok(envelope) => envelope,
        Err(_) => {
            return rpc_error(
                id,
                CODE_INVALID_REQUEST,
                "the request is not a JSON-RPC 2.0 object",
                None,
            );
        }
    };
    let _ = crate::request_id(&headers);
    dispatch(&state, &principal, &path, envelope).await
}

/// The `id` of a request object, when it carries a valid one (a string or a
/// number); `null` otherwise, as JSON-RPC 2.0 answers then.
fn envelope_id(raw: &Value) -> Value {
    match raw.get("id") {
        Some(id @ (Value::String(_) | Value::Number(_))) => id.clone(),
        _ => Value::Null,
    }
}

/// Dispatches one JSON-RPC envelope to its method handler.
async fn dispatch(
    state: &ApiState,
    principal: &Principal,
    path: &A2aPath,
    envelope: JsonRpcRequest<Value>,
) -> Response {
    let id = envelope.id.clone();
    match envelope.method.as_str() {
        METHOD_MESSAGE_SEND => {
            let params: MessageSendParams = match parse_params(envelope.params) {
                Ok(params) => params,
                Err(error) => return rpc_error(id, error.code, &error.message, error.data),
            };
            send_message(state, principal, path, id, params, false).await
        }
        METHOD_MESSAGE_STREAM => {
            let params: MessageSendParams = match parse_params(envelope.params) {
                Ok(params) => params,
                Err(error) => return rpc_error(id, error.code, &error.message, error.data),
            };
            send_message(state, principal, path, id, params, true).await
        }
        METHOD_TASKS_GET => {
            let params: TaskQueryParams = match parse_params(envelope.params) {
                Ok(params) => params,
                Err(error) => return rpc_error(id, error.code, &error.message, error.data),
            };
            tasks_get(state, principal, path, id, params).await
        }
        METHOD_TASKS_CANCEL => {
            let params: TaskIdParams = match parse_params(envelope.params) {
                Ok(params) => params,
                Err(error) => return rpc_error(id, error.code, &error.message, error.data),
            };
            tasks_cancel(state, principal, path, id, params).await
        }
        METHOD_TASKS_RESUBSCRIBE => {
            let params: TaskIdParams = match parse_params(envelope.params) {
                Ok(params) => params,
                Err(error) => return rpc_error(id, error.code, &error.message, error.data),
            };
            tasks_resubscribe(state, principal, path, id, params).await
        }
        other => rpc_error(
            id,
            CODE_METHOD_NOT_FOUND,
            &format!("unknown method {other:?}"),
            None,
        ),
    }
}

/// Parses the `params` of an envelope into `T`.
fn parse_params<T: serde::de::DeserializeOwned>(params: Option<Value>) -> Result<T, JsonRpcError> {
    let Some(params) = params else {
        return Err(JsonRpcError::new(
            CODE_INVALID_PARAMS,
            "the request carries no params",
        ));
    };
    serde_json::from_value(params).map_err(|err| {
        JsonRpcError::new(
            CODE_INVALID_PARAMS,
            format!("the params do not match the method: {err}"),
        )
    })
}

/// Builds the agent card from the `stable` revision's compiled operations.
async fn card_for(
    state: &ApiState,
    principal: &Principal,
    path: &A2aPath,
) -> Result<AgentCard, Problem> {
    let (agent_row, compiled) = stable_revision(state, principal, path).await?;
    let description = agent_row
        .spec
        .get("description")
        .and_then(Value::as_str)
        .unwrap_or("A Daimyo agent.")
        .to_owned();
    let skills = compiled
        .operations
        .iter()
        .map(|operation| AgentSkill {
            id: operation.name.to_string(),
            name: operation.name.to_string(),
            description: format!(
                "Operation {}. Input schema: {}. Output schema: {}.",
                operation.name,
                canonical(&operation.input_schema),
                canonical(&operation.output_schema)
            ),
            tags: vec!["daimyo".to_owned()],
            examples: None,
            input_modes: None,
            output_modes: None,
        })
        .collect();
    Ok(AgentCard {
        protocol_version: "0.3.0".to_owned(),
        name: path.agent.to_string(),
        description,
        url: facade_url(state, path),
        preferred_transport: Some("JSONRPC".to_owned()),
        version: "0.1.0".to_owned(),
        capabilities: AgentCapabilities {
            streaming: Some(true),
            push_notifications: None,
            state_transition_history: None,
        },
        default_input_modes: vec!["application/json".to_owned()],
        default_output_modes: vec!["application/json".to_owned()],
        skills,
        supports_authenticated_extended_card: None,
        // The endpoint answers 401 without an OIDC bearer token (§14.2): the
        // card says so, so a client knows to send one.
        security_schemes: Some(BTreeMap::from([(
            BEARER_SCHEME.to_owned(),
            json!({
                "type": "http",
                "scheme": "bearer",
                "bearerFormat": "JWT",
                "description": "An OIDC token from an issuer the org trusts.",
            }),
        )])),
        security: Some(vec![BTreeMap::from([(
            BEARER_SCHEME.to_owned(),
            Vec::new(),
        )])]),
    })
}

/// The public URL of this agent's facade endpoint.
fn facade_url(state: &ApiState, path: &A2aPath) -> String {
    format!(
        "{}/a2a/{}/{}/{}",
        state.public_base_url.as_str().trim_end_matches('/'),
        path.org,
        path.project,
        path.agent
    )
}

/// The agent row plus the `stable` revision's compiled operations.
///
/// Authorizes `agent::read` on the agent first, so a principal that may not
/// read the agent gets `policy-denied` rather than the revision contents.
async fn stable_revision(
    state: &ApiState,
    principal: &Principal,
    path: &A2aPath,
) -> Result<(daimyo_store::agents::AgentRow, CompiledRevision), Problem> {
    use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};

    let authorizer = state
        .engine
        .authz
        .authorizer(&path.org)
        .await
        .map_err(|problem| {
            Problem::new(ProblemKind::Unavailable).with_detail(format!("{problem:?}"))
        })?;
    let decision = authorizer
        .authorize(
            state.store(),
            &AuthzRequest {
                principal: principal.clone(),
                action: Action::AgentRead,
                resource: Resource::Agent {
                    org: path.org.clone(),
                    project: path.project.clone(),
                    agent: path.agent.clone(),
                },
                context: AuthzContext::default(),
            },
            None,
        )
        .await
        .map_err(crate::state::unavailable_store)?;
    if !decision.allowed {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail(format!(
                "agent {}/{}/{} may not be read",
                path.org, path.project, path.agent
            ))
            .with_extra("policies", json!(decision.policy_ids)));
    }
    let mut tx = state
        .store()
        .org_tx(&path.org)
        .await
        .map_err(|err| Problem::new(ProblemKind::Unavailable).with_detail(err.to_string()))?;
    let row = agents::get(&mut tx, path.org.as_str(), path.agent.as_str())
        .await
        .map_err(|err| Problem::new(ProblemKind::Unavailable).with_detail(err.to_string()))?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!(
                "agent {}/{}/{} does not exist",
                path.org, path.project, path.agent
            ))
        })?;
    if row.project != path.project.as_str() {
        return Err(Problem::new(ProblemKind::NotFound).with_detail(format!(
            "agent {}/{}/{} does not exist",
            path.org, path.project, path.agent
        )));
    }
    let endpoint = endpoints::get(&mut tx, path.org.as_str(), path.agent.as_str(), "stable")
        .await
        .map_err(|err| Problem::new(ProblemKind::Unavailable).with_detail(err.to_string()))?
        .ok_or_else(|| {
            Problem::new(ProblemKind::RevisionNotReady).with_detail(format!(
                "agent {}/{} has no stable endpoint",
                path.org, path.agent
            ))
        })?;
    let revision = revisions::get(
        &mut tx,
        path.org.as_str(),
        path.agent.as_str(),
        &endpoint.revision,
    )
    .await
    .map_err(|err| Problem::new(ProblemKind::Unavailable).with_detail(err.to_string()))?
    .ok_or_else(|| {
        Problem::new(ProblemKind::RevisionNotReady)
            .with_detail(format!("revision {} is gone", endpoint.revision))
    })?;
    if !revision.ready {
        return Err(Problem::new(ProblemKind::RevisionNotReady)
            .with_detail(format!("revision {} is not ready", endpoint.revision)));
    }
    let compiled: CompiledRevision = serde_json::from_value(revision.compiled).map_err(|err| {
        Problem::new(ProblemKind::Unavailable).with_detail(format!(
            "stored revision {} is not a CompiledRevision: {err}",
            endpoint.revision
        ))
    })?;
    Ok((row, compiled))
}

/// Canonical JSON of `value`, single-line for skill descriptions.
fn canonical(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "{}".to_owned())
}

/// Handles `message/send` and `message/stream`.
///
/// Both create a task from the message's data part `{operation, input}` with
/// the A2A `messageId` as the idempotency key and trigger kind `a2a`.
/// `message/send` blocks until the task is terminal and answers the task;
/// `message/stream` answers the SSE stream of status updates. A session turn
/// streams the same way, while `message/send` answers the accepted turn at
/// once: the session supervisor owns its completion.
async fn send_message(
    state: &ApiState,
    principal: &Principal,
    path: &A2aPath,
    id: Value,
    params: MessageSendParams,
    stream: bool,
) -> Response {
    let (operation, input, message_id, context_id) = match message_payload(&params.message) {
        Ok(payload) => payload,
        Err(error) => return rpc_error(id, error.code, &error.message, error.data),
    };
    let operation = match OperationName::new(&operation) {
        Ok(operation) => operation,
        Err(_) => {
            return rpc_error(
                id,
                CODE_INVALID_PARAMS,
                &format!("operation {operation:?} is not a valid operation name"),
                None,
            );
        }
    };
    // Sessions (§14.2): a context id on a session-enabled agent names the
    // session. A context id that names no session yet creates one; the same
    // context id queues another turn. The task id stays the turn's task id.
    let turn = match session_turn(
        state,
        principal,
        path,
        &operation,
        &input,
        &message_id,
        context_id.as_deref(),
    )
    .await
    {
        Ok(turn) => turn,
        Err(problem) => return rpc_error_from_problem(id, &problem),
    };
    if let Some((turn, context)) = turn {
        return if stream {
            stream_task(state, principal, path, id, &turn.task.id, context).await
        } else {
            rpc_result(id, task_for(state, path, &turn.task, &context))
        };
    }
    let request = CreateTask {
        memory: Vec::new(),
        org: path.org.clone(),
        project: path.project.clone(),
        agent: path.agent.clone(),
        operation,
        input,
        endpoint: Some("stable".to_owned()),
        idempotency_key: format!("a2a:{message_id}"),
        trigger: TriggerInfo::new(TriggerKind::A2a, principal.sub()),
        deadline: None,
        request_id: None,
        files: Vec::new(),
        outcome: None,
        background: false,
        parent_tool_call_id: None,
        model: None,
        reasoning_effort: None,
        ..Default::default()
    };
    let task = match state.admission().create_task(principal, &request).await {
        Ok(view) => view,
        Err(problem) => return rpc_error_from_problem(id, &problem),
    };
    // A one-shot task is its own context.
    let context = task.id.to_string();
    if stream {
        stream_task(state, principal, path, id, &task.id, context).await
    } else {
        send_task(state, principal, path, id, task, &context).await
    }
}

/// The `{operation, input}` data part plus the message and context ids.
fn message_payload(
    message: &Message,
) -> Result<(String, Value, String, Option<String>), JsonRpcError> {
    let data = message
        .parts
        .iter()
        .find_map(Part::data_value)
        .ok_or_else(|| {
            JsonRpcError::new(
                CODE_INVALID_PARAMS,
                "the message must carry a single data part with {operation, input}",
            )
        })?;
    let operation = data
        .get("operation")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            JsonRpcError::new(
                CODE_INVALID_PARAMS,
                "the data part must carry a string field `operation`",
            )
        })?
        .to_owned();
    let input = data.get("input").cloned().unwrap_or(Value::Null);
    Ok((
        operation,
        input,
        message.message_id.clone(),
        message.context_id.clone(),
    ))
}

/// Answers `message/send`: blocks until the task is terminal, then the task.
async fn send_task(
    state: &ApiState,
    principal: &Principal,
    path: &A2aPath,
    id: Value,
    task: daimyo_engine::TaskView,
    context_id: &str,
) -> Response {
    let deadline = tokio::time::Instant::now() + SEND_TIMEOUT;
    let mut view = task;
    loop {
        if view.state.is_terminal() {
            return rpc_result(id, task_for(state, path, &view, context_id));
        }
        if tokio::time::Instant::now() >= deadline {
            return rpc_error(
                id,
                CODE_TASK_NOT_FOUND,
                &format!("task {} did not finish within 600s", view.id),
                None,
            );
        }
        tokio::time::sleep(SEND_POLL).await;
        view = match state.admission().get(principal, &view.id).await {
            Ok(view) => view,
            Err(problem) => return rpc_error_from_problem(id, &problem),
        };
    }
}

/// Answers `message/stream`: the SSE stream of the task's status updates,
/// opened by the task and closed after its terminal event. `context_id` is
/// the context every frame carries.
async fn stream_task(
    state: &ApiState,
    principal: &Principal,
    path: &A2aPath,
    id: Value,
    task_id: &TaskId,
    context_id: String,
) -> Response {
    let view = match state.admission().get(principal, task_id).await {
        Ok(view) => view,
        Err(problem) => return rpc_error_from_problem(id, &problem),
    };
    let a2a_task_id = view.id.to_string();
    let org = view.org.clone();
    let task_id = view.id.clone();
    let store = state.store().share();
    let nats = state.nats.clone();
    let task = task_for(state, path, &view, &context_id);
    let opening = JsonRpcResponse::success(id.clone(), StreamResult::Task(task));
    let frames = async_stream::stream! {
        yield sse_data(&opening);
        let mut tx = match store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                tracing::warn!(error = %err, "a2a facet stream failed");
                return;
            }
        };
        let rows = daimyo_store::task_events::list_after(&mut tx, &task_id, None, i64::MAX)
            .await
            .unwrap_or_default();
        drop(tx);
        for row in rows {
            let event = status_update(&a2a_task_id, &context_id, &row.event);
            yield sse_data(&JsonRpcResponse::success(id.clone(), StreamResult::StatusUpdate(event)));
            if row.event.r#type == TASK_STATE_V1 && is_terminal_state(&row.event) {
                return;
            }
        }
        let stream = daimyo_events::task_event_stream(store, nats, org, task_id, None);
        futures::pin_mut!(stream);
                while let Some(item) = stream.next().await {
            match item {
                Ok(event) => {
                    let terminal = event.r#type == TASK_STATE_V1 && is_terminal_state(&event);
                    let update = status_update(&a2a_task_id, &context_id, &event);
                    yield sse_data(&JsonRpcResponse::success(id.clone(), StreamResult::StatusUpdate(update)));
                    if terminal {
                        return;
                    }
                }
                Err(err) => {
                    tracing::warn!(error = %err, "a2a facet stream failed");
                    return;
                }
            }
        }
    };
    crate::sse_response(Body::from_stream(frames))
}

/// Answers `tasks/get` with the current task.
async fn tasks_get(
    state: &ApiState,
    principal: &Principal,
    path: &A2aPath,
    id: Value,
    params: TaskQueryParams,
) -> Response {
    let task = match TaskId::new(&params.id) {
        Ok(task) => task,
        Err(_) => {
            return rpc_error(
                id,
                CODE_TASK_NOT_FOUND,
                &format!("task {:?} does not exist", params.id),
                None,
            );
        }
    };
    match state.admission().get(principal, &task).await {
        Ok(view) => match check_agent(&id, path, &view) {
            Some(response) => response,
            None => rpc_result(
                id,
                task_for(state, path, &view, &task_context(state, &view).await),
            ),
        },
        Err(problem) => rpc_error_from_problem(id, &problem),
    }
}

/// Answers `tasks/cancel` by cancelling the task.
async fn tasks_cancel(
    state: &ApiState,
    principal: &Principal,
    path: &A2aPath,
    id: Value,
    params: TaskIdParams,
) -> Response {
    let task = match TaskId::new(&params.id) {
        Ok(task) => task,
        Err(_) => {
            return rpc_error(
                id,
                CODE_TASK_NOT_FOUND,
                &format!("task {:?} does not exist", params.id),
                None,
            );
        }
    };
    let view = match state.admission().get(principal, &task).await {
        Ok(view) => view,
        Err(problem) => return rpc_error_from_problem(id, &problem),
    };
    if let Some(response) = check_agent(&id, path, &view) {
        return response;
    }
    if view.state.is_terminal() {
        return rpc_error(
            id,
            CODE_TASK_NOT_CANCELABLE,
            &format!("task {} is {}, which is terminal", params.id, view.state),
            None,
        );
    }
    match state.admission().cancel(principal, &task, None).await {
        Ok(view) => rpc_result(
            id,
            task_for(state, path, &view, &task_context(state, &view).await),
        ),
        Err(problem) => rpc_error_from_problem(id, &problem),
    }
}

/// Answers `tasks/resubscribe` by re-streaming the task's events from the start.
async fn tasks_resubscribe(
    state: &ApiState,
    principal: &Principal,
    path: &A2aPath,
    id: Value,
    params: TaskIdParams,
) -> Response {
    let task = match TaskId::new(&params.id) {
        Ok(task) => task,
        Err(_) => {
            return rpc_error(
                id,
                CODE_TASK_NOT_FOUND,
                &format!("task {:?} does not exist", params.id),
                None,
            );
        }
    };
    let view = match state.admission().get(principal, &task).await {
        Ok(view) => view,
        Err(problem) => return rpc_error_from_problem(id, &problem),
    };
    if let Some(response) = check_agent(&id, path, &view) {
        return response;
    }
    let context = task_context(state, &view).await;
    stream_task(state, principal, path, id, &view.id, context).await
}

/// Rejects a task that names a different agent than the route addresses.
fn check_agent(id: &Value, path: &A2aPath, view: &daimyo_engine::TaskView) -> Option<Response> {
    if view.org != path.org || view.project != path.project || view.agent != path.agent {
        Some(rpc_error(
            id.clone(),
            CODE_TASK_NOT_FOUND,
            &format!("task {} does not belong to this agent", view.id),
            None,
        ))
    } else {
        None
    }
}

/// The current task for a task view (§14.2).
///
/// `context_id` is the A2A context: the client's context id of the session a
/// turn belongs to, or the task id for a one-shot task.
fn task_for(
    state: &ApiState,
    path: &A2aPath,
    view: &daimyo_engine::TaskView,
    context_id: &str,
) -> Task {
    let (task_state, message) = task_status(view, context_id);
    Task {
        kind: KIND_TASK.to_owned(),
        id: view.id.to_string(),
        context_id: context_id.to_owned(),
        status: TaskStatus {
            state: task_state,
            message,
            timestamp: Some(view.updated_at.to_rfc3339()),
        },
        history: None,
        artifacts: artifacts_for(state, path, view),
        metadata: None,
    }
}

/// The A2A context of a task (§14.2): the session id for a session turn, so a
/// client-chosen context id is never echoed; the task id for a one-shot task.
async fn task_context(state: &ApiState, view: &daimyo_engine::TaskView) -> String {
    let session = {
        let Ok(mut tx) = state.store().engine_tx().await else {
            return view.id.to_string();
        };
        match daimyo_store::tasks::get(&mut tx, &view.id).await {
            Ok(Some(row)) => row.session_id,
            _ => None,
        }
    };
    session.unwrap_or_else(|| view.id.to_string())
}

/// Routes a message onto a session when the agent has sessions enabled and
/// the message carries a context id (§14.2).
///
/// Returns the turn and the session id the task echoes as its `contextId`
/// when the message became one, or `None` when the agent does not serve
/// sessions (the caller creates an ordinary task then). A context id that
/// names no session yet creates the session; the same context id, or the
/// session id itself, queues the next turn.
async fn session_turn(
    state: &ApiState,
    principal: &Principal,
    path: &A2aPath,
    operation: &OperationName,
    input: &Value,
    message_id: &str,
    context_id: Option<&str>,
) -> Result<Option<(daimyo_engine::session::TurnView, String)>, Problem> {
    let Some(context_id) = context_id else {
        return Ok(None);
    };
    if !agent_sessions_enabled(state, path).await? {
        return Ok(None);
    }
    let session = context_session(state, principal, path, context_id).await?;
    let key = format!("a2a:{message_id}");
    let turn = match state.sessions().get(principal, &session).await {
        Ok(_) => send_turn(state, principal, &session, input, &key, operation).await?,
        Err(problem) if problem.kind == ProblemKind::NotFound => {
            let created = state
                .sessions()
                .bind(
                    principal,
                    &session,
                    &daimyo_engine::session::CreateSession {
                        memory: Vec::new(),
                        org: path.org.clone(),
                        project: path.project.clone(),
                        agent: path.agent.clone(),
                        operation: operation.clone(),
                        endpoint: Some("stable".to_owned()),
                        idle_ttl: None,
                        max_lifetime: None,
                        message: Some(input.clone()),
                        idempotency_key: key.clone(),
                        trigger: TriggerKind::A2a,
                        outcome: None,
                        key: None,
                        on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                        ..Default::default()
                    },
                )
                .await;
            match created {
                Ok(turn) => turn,
                // A racing first message on the same context created the
                // session between the read and the bind: queue onto it.
                Err(problem) => match state.sessions().get(principal, &session).await {
                    Ok(_) => send_turn(state, principal, &session, input, &key, operation).await?,
                    Err(_) => return Err(problem),
                },
            }
        }
        Err(problem) => return Err(problem),
    };
    Ok(Some((turn, session.as_str().to_owned())))
}

/// Queues one more turn on an existing session.
async fn send_turn(
    state: &ApiState,
    principal: &Principal,
    session: &SessionId,
    input: &Value,
    key: &str,
    operation: &OperationName,
) -> Result<daimyo_engine::session::TurnView, Problem> {
    state
        .sessions()
        .send_for_operation(
            principal,
            session,
            &daimyo_engine::session::SendMessage {
                input: input.clone(),
                interrupt: false,
                steer: None,
                idempotency_key: key.to_owned(),
                trigger: TriggerKind::A2a,
                files: Vec::new(),
                outcome: None,
                ..Default::default()
            },
            operation,
        )
        .await
}

/// The session a client context id names (§14.2).
///
/// A context id that is a session id (a ULID) names that session, so a
/// session created through REST or MCP is reachable by its id. Any other
/// context id (a2a-sdk mints a uuid4) maps to a session id the facade mints
/// on first use and records per org, agent and principal; the same principal
/// sending the same context id again reaches the same session.
async fn context_session(
    state: &ApiState,
    principal: &Principal,
    path: &A2aPath,
    context_id: &str,
) -> Result<SessionId, Problem> {
    if let Ok(session) = SessionId::new(context_id) {
        return Ok(session);
    }
    if context_id.is_empty() || context_id.len() > MAX_CONTEXT_ID_LEN {
        return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
            "contextId must be 1 to {MAX_CONTEXT_ID_LEN} characters"
        )));
    }
    let unavailable = |err: daimyo_store::StoreError| {
        Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
    };
    let owner = principal.sub();
    let mut tx = state.store().org_tx(&path.org).await.map_err(unavailable)?;
    let mapped = match a2a_contexts::get(
        &mut tx,
        path.org.as_str(),
        path.agent.as_str(),
        &owner,
        context_id,
    )
    .await
    .map_err(unavailable)?
    {
        Some(mapped) => mapped,
        None => {
            let claimed = a2a_contexts::claim(
                &mut tx,
                path.org.as_str(),
                path.agent.as_str(),
                &owner,
                context_id,
                SessionId::generate().as_str(),
            )
            .await
            .map_err(unavailable)?;
            tx.commit().await.map_err(|err| {
                Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
            })?;
            claimed
        }
    };
    SessionId::new(mapped).map_err(|err| {
        Problem::new(ProblemKind::Unavailable).with_detail(format!(
            "the stored session of contextId {context_id:?} is invalid: {err}"
        ))
    })
}

/// Whether the agent's spec opts into sessions (§11a.1).
async fn agent_sessions_enabled(state: &ApiState, path: &A2aPath) -> Result<bool, Problem> {
    let mut tx = state
        .store()
        .org_tx(&path.org)
        .await
        .map_err(|err| Problem::new(ProblemKind::Unavailable).with_detail(err.to_string()))?;
    let row = agents::get(&mut tx, path.org.as_str(), path.agent.as_str())
        .await
        .map_err(|err| Problem::new(ProblemKind::Unavailable).with_detail(err.to_string()))?;
    let Some(row) = row else {
        return Ok(false);
    };
    let spec: daimyo_types::crd::AgentSpec = serde_json::from_value(row.spec).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("stored agent spec is unreadable: {err}"))
    })?;
    Ok(spec
        .sessions
        .as_ref()
        .is_some_and(|sessions| sessions.enabled))
}

/// The task status for a task: live tasks are `working`, terminal tasks carry
/// the final message with `{result}` / `{blocked}` / failure text.
fn task_status(
    view: &daimyo_engine::TaskView,
    context_id: &str,
) -> (A2aTaskState, Option<Message>) {
    let agent = |data: Map<String, Value>| Message {
        kind: KIND_MESSAGE.to_owned(),
        role: Role::Agent,
        parts: vec![Part::Data {
            data: Some(data),
            metadata: None,
        }],
        message_id: format!("{}-final", view.id),
        task_id: Some(view.id.to_string()),
        context_id: Some(context_id.to_owned()),
        metadata: None,
        extensions: Vec::new(),
        reference_task_ids: Vec::new(),
    };
    match view.state {
        TaskState::Succeeded => {
            let mut data = Map::new();
            data.insert(
                "result".to_owned(),
                view.result.clone().unwrap_or(Value::Null),
            );
            (A2aTaskState::Completed, Some(agent(data)))
        }
        TaskState::NeedsReview => {
            let mut data = Map::new();
            data.insert(
                "blocked".to_owned(),
                view.blocked
                    .clone()
                    .map(|blocked| serde_json::to_value(&blocked).unwrap_or(Value::Null))
                    .unwrap_or(Value::Null),
            );
            (A2aTaskState::Completed, Some(agent(data)))
        }
        TaskState::Failed | TaskState::TimedOut | TaskState::Lost | TaskState::Rejected => {
            let mut data = Map::new();
            data.insert(
                "message".to_owned(),
                Value::String(
                    view.failure_reason
                        .map(|reason| reason.to_string())
                        .unwrap_or_else(|| "the task failed".to_owned()),
                ),
            );
            (A2aTaskState::Failed, Some(agent(data)))
        }
        TaskState::Canceled => (A2aTaskState::Canceled, None),
        _ => (A2aTaskState::Working, None),
    }
}

/// The artifacts a succeeded task produced, from its result payload.
///
/// The contract has no artifact store of its own: an agent that returns
/// `{"artifacts": [{artifactId, name, parts}]}` in its result has those
/// echoed as the task's artifacts.
fn artifacts_for(
    _state: &ApiState,
    _path: &A2aPath,
    view: &daimyo_engine::TaskView,
) -> Option<Vec<daimyo_a2a::Artifact>> {
    let artifacts = view.result.as_ref()?.get("artifacts")?.as_array()?;
    let mut out = Vec::with_capacity(artifacts.len());
    for artifact in artifacts {
        if let Ok(artifact) = serde_json::from_value::<daimyo_a2a::Artifact>(artifact.clone()) {
            out.push(artifact);
        }
    }
    if out.is_empty() { None } else { Some(out) }
}

/// One SSE `data:` frame carrying a JSON-RPC response.
fn sse_data<T: serde::Serialize>(response: &JsonRpcResponse<T>) -> Result<String, String> {
    let json = serde_json::to_string(response).unwrap_or_else(|_| "{}".to_owned());
    Ok(format!("data: {json}\n\n"))
}

/// Re-encodes one task event as an A2A status update (§13.4).
///
/// Progress events (`daimyo.task.event.v1`) carry the §13.4 vocabulary in
/// `data` already, so they pass through as non-final updates. State events
/// map task states onto task states; the terminal state event is final and
/// carries `{result}` / `{blocked}` / the failure message.
fn status_update(task_id: &str, context_id: &str, event: &CloudEvent) -> TaskStatusUpdateEvent {
    if event.r#type == TASK_EVENT_V1 {
        let message = event_data_message(task_id, context_id, &event.data, false);
        return TaskStatusUpdateEvent {
            kind: KIND_STATUS_UPDATE.to_owned(),
            task_id: task_id.to_owned(),
            context_id: context_id.to_owned(),
            status: TaskStatus {
                state: A2aTaskState::Working,
                message,
                timestamp: Some(event.time.to_rfc3339()),
            },
            is_final: false,
            metadata: None,
        };
    }
    if event.r#type == TASK_STATE_V1 {
        let state = event
            .data
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("running");
        let reason = event
            .data
            .get("reason")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let (task_state, is_final, data) = match state {
            "succeeded" => {
                let mut data = Map::new();
                data.insert("result".to_owned(), event_result(event));
                (A2aTaskState::Completed, true, Some(data))
            }
            "needs_review" => {
                let mut data = Map::new();
                data.insert("blocked".to_owned(), event_blocked(event));
                (A2aTaskState::Completed, true, Some(data))
            }
            "failed" | "timed_out" | "lost" | "rejected" => {
                let mut data = Map::new();
                data.insert(
                    "message".to_owned(),
                    Value::String(reason.unwrap_or_else(|| "the task failed".to_owned())),
                );
                (A2aTaskState::Failed, true, Some(data))
            }
            "canceled" => (A2aTaskState::Canceled, true, None),
            _ => (A2aTaskState::Working, false, None),
        };
        let message = data.map(|data| agent_data_message(task_id, context_id, data));
        return TaskStatusUpdateEvent {
            kind: KIND_STATUS_UPDATE.to_owned(),
            task_id: task_id.to_owned(),
            context_id: context_id.to_owned(),
            status: TaskStatus {
                state: task_state,
                message,
                timestamp: Some(event.time.to_rfc3339()),
            },
            is_final,
            metadata: None,
        };
    }
    TaskStatusUpdateEvent {
        kind: KIND_STATUS_UPDATE.to_owned(),
        task_id: task_id.to_owned(),
        context_id: context_id.to_owned(),
        status: TaskStatus {
            state: A2aTaskState::Working,
            message: None,
            timestamp: Some(event.time.to_rfc3339()),
        },
        is_final: false,
        metadata: None,
    }
}

/// Whether a state event names a terminal task state.
fn is_terminal_state(event: &CloudEvent) -> bool {
    matches!(
        event.data.get("state").and_then(Value::as_str),
        Some("succeeded")
            | Some("needs_review")
            | Some("failed")
            | Some("canceled")
            | Some("timed_out")
            | Some("lost")
            | Some("rejected")
    )
}

/// The result payload a terminal state event should have carried.
///
/// State events carry only `{state, reason}`; the result itself lives on the
/// task row, so `tasks/get` (not the stream) is where the full task renders
/// it. The stream's final event carries an empty result marker that the
/// client's `completed_terminal` still decodes as a result.
fn event_result(_event: &CloudEvent) -> Value {
    Value::Null
}

/// The blocked payload a terminal state event should have carried.
///
/// Like [`event_result`], the full payload lives on the task row; the stream
/// carries the marker shape only.
fn event_blocked(_event: &CloudEvent) -> Value {
    json!({"reason": "", "details": {}})
}

/// An agent message carrying `data` as its single data part.
fn agent_data_message(task_id: &str, context_id: &str, data: Map<String, Value>) -> Message {
    Message {
        kind: KIND_MESSAGE.to_owned(),
        role: Role::Agent,
        parts: vec![Part::Data {
            data: Some(data),
            metadata: None,
        }],
        message_id: format!("{task_id}-status"),
        task_id: Some(task_id.to_owned()),
        context_id: Some(context_id.to_owned()),
        metadata: None,
        extensions: Vec::new(),
        reference_task_ids: Vec::new(),
    }
}

/// An agent message for a progress event: the §13.4 vocabulary passes
/// through untouched when it is an object, else it is wrapped as text.
fn event_data_message(
    task_id: &str,
    context_id: &str,
    data: &Value,
    _final: bool,
) -> Option<Message> {
    match data {
        Value::Object(map) => {
            if is_agent_event(map) {
                Some(agent_data_message(task_id, context_id, map.clone()))
            } else {
                Some(agent_text_message(
                    task_id,
                    context_id,
                    &serde_json::to_string(data).unwrap_or_default(),
                ))
            }
        }
        Value::String(text) => Some(agent_text_message(task_id, context_id, text)),
        _ => Some(agent_text_message(
            task_id,
            context_id,
            &serde_json::to_string(data).unwrap_or_default(),
        )),
    }
}

/// Whether `data` is one of the §13.4 vocabulary shapes.
fn is_agent_event(data: &Map<String, Value>) -> bool {
    match data.get("type").and_then(Value::as_str) {
        Some("text") | Some("reasoning") | Some("tool_call") | Some("tool_result")
        | Some("file_change") | Some("artifact") | Some("checkpoint") | Some("done") => {
            serde_json::from_value::<AgentEvent>(Value::Object(data.clone())).is_ok()
        }
        _ => false,
    }
}

/// An agent message carrying plain text.
fn agent_text_message(task_id: &str, context_id: &str, text: &str) -> Message {
    Message {
        kind: KIND_MESSAGE.to_owned(),
        role: Role::Agent,
        parts: vec![Part::Text {
            text: text.to_owned(),
            metadata: None,
        }],
        message_id: format!("{task_id}-status"),
        task_id: Some(task_id.to_owned()),
        context_id: Some(context_id.to_owned()),
        metadata: None,
        extensions: Vec::new(),
        reference_task_ids: Vec::new(),
    }
}

/// A JSON-RPC success envelope.
fn rpc_result<T: serde::Serialize>(id: Value, result: T) -> Response {
    Json(JsonRpcResponse::success(id, result)).into_response()
}

/// A JSON-RPC error envelope.
fn rpc_error(id: Value, code: i64, message: &str, data: Option<Value>) -> Response {
    let mut error = JsonRpcError::new(code, message);
    error.data = data;
    Json(JsonRpcResponse::<Value>::failure(id, error)).into_response()
}

/// Maps a `Problem` onto a JSON-RPC error code.
///
/// Authentication and authorization failures keep their meaning across the
/// bindings: unauthenticated is `-32600` (the request cannot be served as
/// made), policy-denied is a task-level refusal, missing tasks are
/// task-not-found, a refused quota is the server error `-32000`, and
/// everything else is invalid-params or an internal error. Each carries the
/// problem document in `data`, so the `quota-exceeded` type survives.
fn rpc_error_from_problem(id: Value, problem: &Problem) -> Response {
    let (code, message) = match problem.kind {
        ProblemKind::Unauthenticated => (
            CODE_INVALID_REQUEST,
            problem
                .detail
                .clone()
                .unwrap_or_else(|| "unauthenticated".to_owned()),
        ),
        ProblemKind::PolicyDenied => (
            CODE_TASK_NOT_CANCELABLE,
            problem
                .detail
                .clone()
                .unwrap_or_else(|| "policy denied".to_owned()),
        ),
        ProblemKind::NotFound => (
            CODE_TASK_NOT_FOUND,
            problem
                .detail
                .clone()
                .unwrap_or_else(|| "the task does not exist".to_owned()),
        ),
        ProblemKind::RevisionNotReady
        | ProblemKind::Conflict
        | ProblemKind::PreconditionFailed
        | ProblemKind::Gone
        | ProblemKind::InvalidInput
        | ProblemKind::ImageNotAllowed
        | ProblemKind::PayloadTooLarge
        | ProblemKind::IdempotencyKeyReused => (
            CODE_INVALID_PARAMS,
            problem
                .detail
                .clone()
                .unwrap_or_else(|| "invalid input".to_owned()),
        ),
        ProblemKind::QuotaExceeded => (
            CODE_QUOTA_EXCEEDED,
            problem
                .detail
                .clone()
                .unwrap_or_else(|| "quota exceeded".to_owned()),
        ),
        ProblemKind::BudgetExceeded => (
            CODE_INVALID_PARAMS,
            problem
                .detail
                .clone()
                .unwrap_or_else(|| "budget exceeded".to_owned()),
        ),
        ProblemKind::Unavailable | ProblemKind::Internal => (
            CODE_INTERNAL_ERROR,
            problem
                .detail
                .clone()
                .unwrap_or_else(|| "unavailable".to_owned()),
        ),
    };
    rpc_error(id, code, &message, Some(problem_detail(problem)))
}

/// The problem document, for JSON-RPC `error.data`.
fn problem_detail(problem: &Problem) -> Value {
    let mut extra = BTreeMap::new();
    for (key, value) in &problem.extra {
        extra.insert(key.clone(), value.clone());
    }
    json!({
        "type": problem.type_uri(),
        "title": problem.title,
        "detail": problem.detail,
        "extra": extra,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The `error` member of the JSON-RPC answer `problem` maps to.
    async fn rpc_error_of(problem: &Problem) -> Value {
        let response = rpc_error_from_problem(json!("1"), problem);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("a body");
        serde_json::from_slice::<Value>(&body).expect("JSON")["error"].clone()
    }

    #[tokio::test]
    async fn a_refused_quota_is_a_server_error_not_invalid_params() {
        let quota = Problem::new(ProblemKind::QuotaExceeded)
            .with_detail("the org has no concurrent session slot free")
            .with_extra("limit", json!("sessions"))
            .with_extra("retry_after", json!(30));
        let error = rpc_error_of(&quota).await;
        assert_eq!(error["code"], json!(CODE_QUOTA_EXCEEDED));
        assert_ne!(error["code"], json!(CODE_INVALID_PARAMS));
        let data = &error["data"];
        assert!(
            data["type"]
                .as_str()
                .is_some_and(|kind| kind.ends_with("/quota-exceeded")),
            "{data}"
        );
        assert_eq!(data["extra"]["retry_after"], json!(30));
        assert_eq!(data["extra"]["limit"], json!("sessions"));
    }

    #[tokio::test]
    async fn invalid_input_stays_invalid_params() {
        let error = rpc_error_of(&Problem::new(ProblemKind::InvalidInput)).await;
        assert_eq!(error["code"], json!(CODE_INVALID_PARAMS));
    }
}
