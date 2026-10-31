//! Built-in tools for the caller's declared agent operations (§11a).

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Bytes;
use daimyo_types::contract::ports;
use daimyo_types::grants::{AgentCallLimits, GrantedCall, GrantsFile};
use daimyo_types::workload::Workload;
use http::{Request, Response, StatusCode, header};
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, Incoming};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::proxy::ProxyBody;

/// The built-in agent-tools endpoint, dispatched before grant routes.
pub const MCP_PATH: &str = "/agents/mcp";

const SESSION_HEADER: &str = "mcp-session-id";

/// Process-local MCP identities and budgets, shared across all proxy listeners.
#[derive(Default)]
pub(crate) struct AgentState {
    sessions: Mutex<HashSet<(Workload, String)>>,
    turns: Mutex<HashMap<(Workload, String), TurnBudget>>,
    creation: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Default)]
struct TurnBudget {
    concurrent: u32,
    total: u32,
    requests: HashSet<String>,
}

struct CallPermit {
    state: Arc<AgentState>,
    key: (Workload, String),
    request: Option<String>,
    created: bool,
}

impl AgentState {
    fn admit(
        self: &Arc<Self>,
        workload: &Workload,
        parent: &str,
        request: String,
        persisted: (u32, u32),
        limits: AgentCallLimits,
    ) -> Result<CallPermit, String> {
        let key = (workload.clone(), parent.to_owned());
        let mut turns = self.turns.lock().expect("agent turn budgets poisoned");
        // Sessions have one active turn. Retain in-flight old turns until their
        // permits drop, but do not accumulate a session's completed history.
        turns.retain(|(owner, turn), budget| {
            owner != workload || turn == parent || budget.concurrent != 0
        });
        let budget = turns.entry(key.clone()).or_default();
        if budget.requests.contains(&request) {
            return Ok(CallPermit {
                state: Arc::clone(self),
                key,
                request: None,
                created: false,
            });
        }
        budget.total = budget.total.max(persisted.0);
        if budget.concurrent.max(persisted.1) >= limits.concurrent || budget.total >= limits.total {
            return Err("Too many agent calls in this turn".to_owned());
        }
        budget.concurrent += 1;
        budget.total += 1;
        budget.requests.insert(request.clone());
        Ok(CallPermit {
            state: Arc::clone(self),
            key,
            request: Some(request),
            created: false,
        })
    }
}

impl Drop for CallPermit {
    fn drop(&mut self) {
        let Some(request) = &self.request else {
            return;
        };
        let mut turns = self
            .state
            .turns
            .lock()
            .expect("agent turn budgets poisoned");
        if let Some(budget) = turns.get_mut(&self.key) {
            budget.concurrent -= 1;
            // Only actual children spend the turn's total and retain replay identity.
            if !self.created {
                budget.total -= 1;
                budget.requests.remove(request);
            }
        }
    }
}

fn client() -> &'static reqwest::Client {
    static CLIENT: std::sync::LazyLock<reqwest::Client> =
        std::sync::LazyLock::new(reqwest::Client::new);
    &CLIENT
}

fn tool_name(call: &GrantedCall) -> String {
    format!("{}_{}", call.agent, call.operation).replace('-', "_")
}

fn reply(id: Value, result: Value) -> Value {
    json!({"jsonrpc":"2.0", "id":id, "result":result})
}

fn error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({"jsonrpc":"2.0", "id":id, "error":{"code":code,"message":message.into()}})
}

fn response(value: Value) -> Response<ProxyBody> {
    Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .body(ProxyBody::once(Bytes::from(value.to_string())))
        .expect("static response is valid")
}

/// Answers Streamable HTTP MCP requests using the minted call list.
pub(crate) async fn serve_mcp(
    grants: &GrantsFile,
    state: Arc<AgentState>,
    request: Request<Incoming>,
) -> Response<ProxyBody> {
    let session = request
        .headers()
        .get(SESSION_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let message = match request.into_body().collect().await {
        Ok(body) => match serde_json::from_slice::<Value>(&body.to_bytes()) {
            Ok(message) => message,
            Err(err) => return response(error(Value::Null, -32700, err.to_string())),
        },
        Err(err) => return response(error(Value::Null, -32700, err.to_string())),
    };
    if !message.is_object() {
        return response(error(Value::Null, -32600, "expected one JSON-RPC request"));
    }
    let Some(id) = message.get("id").filter(|id| !id.is_null()).cloned() else {
        return Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(ProxyBody::empty())
            .expect("static response is valid");
    };
    let params = &message["params"];
    match message["method"].as_str() {
        Some("initialize") => {
            let session = daimyo_types::ids::SessionId::generate().to_string();
            state
                .sessions
                .lock()
                .expect("MCP session registry poisoned")
                .insert((grants.workload.clone(), session.clone()));
            let mut initialized = response(reply(
                id,
                json!({
                    "protocolVersion":params["protocolVersion"].as_str().unwrap_or("2025-06-18"),
                    "capabilities":{"tools":{}},
                    "serverInfo":{"name":"agents","version":env!("CARGO_PKG_VERSION")}
                }),
            ));
            initialized.headers_mut().insert(
                SESSION_HEADER,
                session.parse().expect("generated session id is a header"),
            );
            initialized
        }
        Some("ping") => response(reply(id, json!({}))),
        Some("tools/list") => response(reply(
            id,
            json!({"tools": grants.calls.iter().map(|call| {
                let mut description = format!("{}\nRuns the {} agent's {} operation as a child task and returns its answer; may take up to {}.", call.description, call.agent, call.operation, call.deadline);
                if offers_background(grants, call) {
                    description.push_str("\nPass background: true to start it and get the answer in a later message instead of waiting.");
                }
                json!({
                    "name":tool_name(call),
                    "description":description,
                    "inputSchema":input_schema(grants, call),
                })
            }).collect::<Vec<_>>()}),
        )),
        Some("tools/call") => {
            let Some(session) = session else {
                return crate::proxy::problem(
                    StatusCode::BAD_REQUEST,
                    "Mcp-Session-Id is required; initialize first",
                );
            };
            if !state
                .sessions
                .lock()
                .expect("MCP session registry poisoned")
                .contains(&(grants.workload.clone(), session.clone()))
            {
                return crate::proxy::problem(
                    StatusCode::NOT_FOUND,
                    "unknown MCP session; initialize again",
                );
            }
            let Some(call) = grants
                .calls
                .iter()
                .find(|call| Some(tool_name(call).as_str()) == params["name"].as_str())
            else {
                return response(error(id, -32601, "unknown agent tool"));
            };
            let mut arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if !arguments.is_object() {
                return response(error(id, -32602, "arguments must be an object"));
            }
            // `background` is the sidecar's own argument, only when the tool
            // offered it; the callee never sees it.
            let background = if offers_background(grants, call) {
                match arguments
                    .as_object_mut()
                    .and_then(|arguments| arguments.remove("background"))
                {
                    None | Some(Value::Bool(false)) => None,
                    Some(Value::Bool(true)) => match &grants.workload {
                        Workload::Session(session) => Some(session.clone()),
                        Workload::Task(_) => {
                            return response(reply(
                                id,
                                json!({"content":[{"type":"text","text":"background calls need a session"}],"isError":true}),
                            ));
                        }
                    },
                    Some(_) => {
                        return response(reply(
                            id,
                            json!({"content":[{"type":"text","text":"background must be a boolean"}],"isError":true}),
                        ));
                    }
                }
            } else {
                None
            };
            let cancel = CancellationToken::new();
            let (send, receive) = oneshot::channel();
            let workload = grants.workload.clone();
            let call = call.clone();
            let disconnected = cancel.clone();
            let limits = grants.agent_call_limits;
            tokio::spawn(async move {
                let outcome = async {
                    // Serialize only admission and creation, so persisted counts
                    // cannot miss another call reserved but not yet created.
                    let creation = tokio::select! {
                        biased;
                        _ = disconnected.cancelled() => return Err("agent tool client disconnected".to_owned()),
                        creation = Arc::clone(&state.creation).lock_owned() => creation,
                    };
                    if disconnected.is_cancelled() {
                        return Err("agent tool client disconnected".to_owned());
                    }
                    let parent = api_json(client().get(format!("http://127.0.0.1:{}/v1/workload/parent", ports::API))).await?;
                    if disconnected.is_cancelled() {
                        return Err("agent tool client disconnected".to_owned());
                    }
                    let total = parent["childCalls"]["total"].as_u64().and_then(|n| u32::try_from(n).ok()).ok_or("parent response has no child-call total")?;
                    let concurrent = parent["childCalls"]["concurrent"].as_u64().and_then(|n| u32::try_from(n).ok()).ok_or("parent response has no child-call concurrency")?;
                    let parent = parent["task"].as_str().ok_or("workload has no active parent turn")?;
                    let key = hex::encode(Sha256::digest(format!("{workload}\n{parent}\n{session}\n{id}").as_bytes()));
                    let permit = state.admit(&workload, parent, key.clone(), (total, concurrent), limits)?;
                    match background {
                        Some(owner) => {
                            let request = id.as_str().map_or_else(|| id.to_string(), str::to_owned);
                            let parent_tool_call = format!("mcp:{session}:{request}");
                            start_background_call(&call, key, arguments, parent_tool_call, &owner, creation, permit).await
                        }
                        None => run_call(&call, key, arguments, disconnected, creation, permit).await,
                    }
                }.await;
                let result = reply(
                    id,
                    match outcome {
                        Ok(result) => result,
                        Err(message) => {
                            json!({"content":[{"type":"text","text":message}],"isError":true})
                        }
                    },
                );
                let _ = send.send(Bytes::from(result.to_string()));
            });
            // Send headers now, letting Hyper observe disconnects while the
            // child runs. Dropping this pending body cancels the child.
            Response::builder()
                .header(header::CONTENT_TYPE, "application/json")
                .body(ProxyBody::agents(CallBody {
                    receive,
                    cancel,
                    done: false,
                }))
                .expect("static response is valid")
        }
        Some(_) => response(error(id, -32601, "unknown method")),
        None => response(error(id, -32600, "missing method")),
    }
}

/// A pending JSON reply whose lifetime owns the child's cancellation signal.
pub(crate) struct CallBody {
    receive: oneshot::Receiver<Bytes>,
    cancel: CancellationToken,
    done: bool,
}

impl Drop for CallBody {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

impl Body for CallBody {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if self.done {
            return Poll::Ready(None);
        }
        match Pin::new(&mut self.receive).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                self.done = true;
                Poll::Ready(Some(result.map(Frame::data).map_err(Into::into)))
            }
        }
    }
}

async fn api_json(request: reqwest::RequestBuilder) -> Result<Value, String> {
    let response = request.send().await.map_err(|err| err.to_string())?;
    response_json(response).await
}

async fn checked_response(response: reqwest::Response) -> Result<reqwest::Response, String> {
    if let Err(err) = response.error_for_status_ref() {
        let message = err.to_string();
        // Only expose the API's Problem detail, never response headers or raw bodies.
        let problem = response.json::<Value>().await.ok();
        return Err(
            match problem.as_ref().and_then(|value| value["detail"].as_str()) {
                Some(detail) => format!("{message}: {detail}"),
                None => message,
            },
        );
    }
    Ok(response)
}

async fn response_json(response: reqwest::Response) -> Result<Value, String> {
    checked_response(response)
        .await?
        .json()
        .await
        .map_err(|err| err.to_string())
}

/// Creates the child task through the loopback API with `body` and `key`.
async fn create_child(call: &GrantedCall, key: String, body: &Value) -> Result<Value, String> {
    let base = format!("http://127.0.0.1:{}", ports::API);
    let org = &call.org;
    let project = &call.project;
    api_json(
        client()
            .post(format!(
                "{base}/v1/orgs/{org}/projects/{project}/agents/{}/operations/{}/tasks",
                call.agent, call.operation
            ))
            .header("Idempotency-Key", key)
            .json(body),
    )
    .await
}

async fn run_call(
    call: &GrantedCall,
    key: String,
    input: Value,
    cancel: CancellationToken,
    creation: tokio::sync::OwnedMutexGuard<()>,
    mut permit: CallPermit,
) -> Result<Value, String> {
    let base = format!("http://127.0.0.1:{}", ports::API);
    // Do not abandon creation on disconnect: once its id is known we can
    // cancel even a child admitted while the client was going away.
    let mut task = create_child(call, key, &json!({"input":input})).await?;
    let child = task["id"]
        .as_str()
        .ok_or("task creation returned no id")?
        .to_owned();
    permit.created = true;
    drop(creation);
    let result = tokio::select! {
        biased;
        _ = cancel.cancelled() => Err("agent tool client disconnected".to_owned()),
        result = wait_child(&base, &child, &mut task) => result,
    };
    // A final following error relinquishes ownership just like a disconnect.
    // Terminal child failures are outcomes, not a reason to cancel finished work.
    if result.is_err()
        && !terminal(&task)
        && let Err(err) = client()
            .post(format!("{base}/v1/tasks/{child}:cancel"))
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
    {
        tracing::warn!(task = child, error = %err, "could not cancel abandoned agent tool child");
    }
    Ok(child_result(
        call,
        &child,
        task["state"].as_str().unwrap_or("unknown"),
        result,
    ))
}

/// A background call (§11a.8): creates the engine-owned child and its
/// `agent_call` job (§11a.9), then answers at once. The child outlives this
/// request, so nothing follows its events or cancels it on disconnect.
async fn start_background_call(
    call: &GrantedCall,
    key: String,
    input: Value,
    parent_tool_call: String,
    session: &daimyo_types::ids::SessionId,
    creation: tokio::sync::OwnedMutexGuard<()>,
    mut permit: CallPermit,
) -> Result<Value, String> {
    let task = create_child(
        call,
        key,
        &json!({"input":input,"background":true,"parentToolCallId":parent_tool_call}),
    )
    .await?;
    let child = task["id"].as_str().ok_or("task creation returned no id")?;
    permit.created = true;
    drop(creation);
    // The persisted count carries the call from here, so free the local slot.
    drop(permit);
    let job =
        daimyo_types::jobs::scoped_job_id(session, daimyo_types::jobs::ENGINE_GENERATION, child);
    let text = daimyo_types::agent_result::render(
        &call.agent,
        child,
        "running",
        &format!(
            "Started {} {} in the background as job {job}. Its result will arrive in a later message; do not wait for it or call it again.",
            call.agent, call.operation
        ),
    );
    Ok(
        json!({"content":[{"type":"text","text":text}],"isError":false,
        "_meta":{"task":child,"agent":call.agent,"operation":call.operation,"job":job}}),
    )
}

/// Whether this call's tool offers `background` (§11a.8): the grants allow
/// background calls, the callee's input is an object schema, and the callee
/// has no `background` property of its own.
fn offers_background(grants: &GrantsFile, call: &GrantedCall) -> bool {
    let schema = &call.input_schema;
    grants.background_calls
        && schema.is_object()
        && (schema["type"] == "object" || schema.get("properties").is_some())
        && match schema.get("properties") {
            None => true,
            Some(Value::Object(properties)) => !properties.contains_key("background"),
            Some(_) => false,
        }
}

/// The tool's input schema, with the sidecar's `background` property when offered.
fn input_schema(grants: &GrantsFile, call: &GrantedCall) -> Value {
    let mut schema = call.input_schema.clone();
    if offers_background(grants, call) {
        schema["properties"]["background"] = json!({
            "type": "boolean",
            "description": "Start the call and continue without its answer. The result arrives in a later message."
        });
    }
    schema
}

pub(crate) fn child_result(
    call: &GrantedCall,
    child: &str,
    state: &str,
    result: Result<String, String>,
) -> Value {
    let (text, is_error) = match result {
        Ok(text) => (text, false),
        Err(text) => (text, true),
    };
    let text = daimyo_types::agent_result::render(&call.agent, child, state, &text);
    json!({"content":[{"type":"text","text":text}],"isError":is_error,
        "_meta":{"task":child,"agent":call.agent,"operation":call.operation}})
}

fn terminal(task: &Value) -> bool {
    task["state"].as_str().is_some_and(|state| {
        state
            .parse::<daimyo_types::task::TaskState>()
            .is_ok_and(daimyo_types::task::TaskState::is_terminal)
    })
}

async fn follow_get(url: &str, after: Option<&str>) -> Result<reqwest::Response, String> {
    loop {
        let mut request = client().get(url);
        if let Some(after) = after {
            request = request.header("Last-Event-ID", after);
        }
        match request.send().await {
            Ok(response) if response.status().is_server_error() => {}
            Ok(response) => return checked_response(response).await,
            Err(err) if !err.is_builder() => {}
            Err(err) => return Err(err.to_string()),
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

async fn wait_child(base: &str, child: &str, task: &mut Value) -> Result<String, String> {
    let mut after = String::new();
    'follow: while !terminal(task) {
        let mut events =
            follow_get(&format!("{base}/v1/tasks/{child}/events"), Some(&after)).await?;
        let mut pending = Vec::new();
        let mut event = String::new();
        let mut data = String::new();
        let mut sequence = after.clone();
        let mut ended = false;
        loop {
            let chunk = match events.chunk().await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                Err(_) => {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    continue 'follow;
                }
            };
            pending.extend_from_slice(&chunk);
            while let Some(end) = pending.iter().position(|byte| *byte == b'\n') {
                let line = String::from_utf8_lossy(&pending[..end])
                    .trim_end_matches('\r')
                    .to_owned();
                pending.drain(..=end);
                if let Some(kind) = line.strip_prefix("event:") {
                    event = kind.trim().to_owned();
                } else if let Some(value) = line.strip_prefix("id:") {
                    sequence = value.trim().to_owned();
                } else if let Some(part) = line.strip_prefix("data:") {
                    data.push_str(part.strip_prefix(' ').unwrap_or(part));
                    data.push('\n');
                } else if line.is_empty() {
                    // Resume only after complete frames, not a partially received event.
                    after.clone_from(&sequence);
                    if event == "daimyo.task.state.v1"
                        && let Ok(event) = serde_json::from_str::<Value>(&data)
                        && terminal(&event["data"])
                    {
                        *task = event["data"].clone();
                        ended = true;
                        break;
                    }
                    event.clear();
                    data.clear();
                }
            }
            if ended {
                break;
            }
        }
        *task = response_json(follow_get(&format!("{base}/v1/tasks/{child}"), None).await?).await?;
        if !terminal(task) {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }
    if task["state"] == "succeeded" {
        return Ok(task["result"]["text"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| task["result"].to_string()));
    }
    let (reason, message) = if task["state"] == "needs_review" {
        (&task["blocked"]["reason"], &task["blocked"]["details"])
    } else {
        (&task["failureReason"], &task["failureMessage"])
    };
    Err(format!(
        "child task {}: reason {reason}; message {message}",
        task["state"]
    ))
}
