//! Shared delegated agent-call execution (`spec.calls`, §11a).
//!
//! Owns tool naming, schema/description construction (including synthetic
//! `background` injection), per-turn concurrency/total call admission budgets,
//! child task creation, SSE event following with `Last-Event-ID` resume and
//! GET polling fallback, cancel-on-abandon, and canonical result formatting.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use daimyo_types::grants::{AgentCallLimits, GrantedCall, GrantsFile};
use daimyo_types::ids::SessionId;
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::OwnedMutexGuard;
use tokio_util::sync::CancellationToken;

use crate::api::{self, ApiEndpoint};

/// Whether `agent_name` is one of Daimyo's built-in memory agents, which must
/// not be offered `ask_user` ("nobody answers a dream").
pub fn is_memory_agent(agent_name: &str) -> bool {
    matches!(agent_name, "dreamer" | "memory-checker" | "memory-observer")
}

/// Short tool name (`<agent>_<op>` with hyphens normalized to underscores).
pub fn tool_short_name(call: &GrantedCall) -> String {
    format!("{}_{}", call.agent, call.operation).replace('-', "_")
}

/// Whether `call` offers the synthetic `background: boolean` input property
/// (§11a.8): the grants allow background calls, the callee's input is an
/// object schema, and the callee has no `background` property of its own.
pub fn offers_background(grants: &GrantsFile, call: &GrantedCall) -> bool {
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

/// The tool's input schema, with the synthetic `background` property injected
/// when offered.
pub fn input_schema(grants: &GrantsFile, call: &GrantedCall) -> Value {
    let mut schema = call.input_schema.clone();
    if offers_background(grants, call) {
        if !schema.get("properties").is_some_and(Value::is_object) {
            schema["properties"] = json!({});
        }
        schema["properties"]["background"] = json!({
            "type": "boolean",
            "description": "Start the call and continue without its answer. The result arrives in a later message."
        });
    }
    schema
}

/// The tool's model-facing description, including the background hint when
/// offered.
pub fn tool_description(grants: &GrantsFile, call: &GrantedCall) -> String {
    let mut description = format!(
        "{}\nRuns the {} agent's {} operation as a child task and returns its answer; may take up to {}.",
        call.description, call.agent, call.operation, call.deadline
    );
    if offers_background(grants, call) {
        description.push_str(
            "\nPass background: true to start it and get the answer in a later message instead of waiting.",
        );
    }
    description
}

/// Strips and validates the synthetic `background` argument (when offered),
/// returning the owning session when `background: true` is requested.
///
/// The callee never sees the `background` field.
pub fn parse_background_arg(
    grants: &GrantsFile,
    call: &GrantedCall,
    arguments: &mut Value,
) -> Result<Option<SessionId>, String> {
    if !offers_background(grants, call) {
        return Ok(None);
    }
    match arguments
        .as_object_mut()
        .and_then(|obj| obj.remove("background"))
    {
        None | Some(Value::Bool(false)) => Ok(None),
        Some(Value::Bool(true)) => match &grants.workload {
            Workload::Session(session) => Ok(Some(session.clone())),
            Workload::Task(_) => Err("background calls need a session".to_owned()),
        },
        Some(_) => Err("background must be a boolean".to_owned()),
    }
}

/// Outcome of one delegated agent tool call (sync or background).
#[derive(Clone, Debug)]
pub struct CallOutcome {
    /// Rendered `agent_result` text.
    pub text: String,
    /// Whether the tool call ended in an error.
    pub is_error: bool,
    /// Structured `_meta` object (`{task, agent, operation, job?}`).
    pub meta: Value,
}

impl CallOutcome {
    /// Encodes this outcome as an MCP `tools/call` result JSON object.
    pub fn into_mcp_result(self) -> Value {
        json!({
            "content": [{ "type": "text", "text": self.text }],
            "isError": self.is_error,
            "_meta": self.meta,
        })
    }
}

/// Formats a child task result as a [`CallOutcome`].
pub fn child_outcome(
    call: &GrantedCall,
    child: &str,
    state: &str,
    result: Result<String, String>,
) -> CallOutcome {
    let (text, is_error) = match result {
        Ok(text) => (text, false),
        Err(text) => (text, true),
    };
    let text = daimyo_types::agent_result::render(&call.agent, child, state, &text);
    CallOutcome {
        text,
        is_error,
        meta: json!({
            "task": child,
            "agent": call.agent,
            "operation": call.operation,
        }),
    }
}

/// Whether a Daimyo task JSON payload is in a terminal state.
pub fn is_terminal(task: &Value) -> bool {
    task["state"].as_str().is_some_and(|state| {
        state
            .parse::<daimyo_types::task::TaskState>()
            .is_ok_and(daimyo_types::task::TaskState::is_terminal)
    })
}

/// Process-local per-turn call budget tracker and creation serializer.
#[derive(Default)]
pub struct AgentBudget {
    turns: Mutex<HashMap<(Workload, String), TurnBudget>>,
    creation: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Default)]
struct TurnBudget {
    concurrent: u32,
    total: u32,
    requests: HashSet<String>,
}

/// RAII permit holding one concurrent child-call slot until the call finishes
/// or is handed off to the engine as a background job.
pub struct CallPermit {
    budget: Arc<AgentBudget>,
    key: (Workload, String),
    request: Option<String>,
    created: bool,
}

impl AgentBudget {
    /// Creates an empty budget tracker.
    pub fn new() -> Self {
        Self::default()
    }

    /// Reserves a slot for `request` under `(workload, parent)`, respecting
    /// both local in-flight calls and engine-persisted `(total, concurrent)`
    /// counts. Replays of an already-admitted `request` pass idempotently.
    pub fn admit(
        self: &Arc<Self>,
        workload: &Workload,
        parent: &str,
        request: String,
        persisted: (u32, u32),
        limits: AgentCallLimits,
    ) -> Result<CallPermit, String> {
        let key = (workload.clone(), parent.to_owned());
        let mut turns = self
            .turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Sessions have one active turn. Retain in-flight old turns until their
        // permits drop, but do not accumulate a session's completed history.
        turns.retain(|(owner, turn), budget| {
            owner != workload || turn == parent || budget.concurrent != 0
        });
        let budget = turns.entry(key.clone()).or_default();
        if budget.requests.contains(&request) {
            return Ok(CallPermit {
                budget: Arc::clone(self),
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
            budget: Arc::clone(self),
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
            .budget
            .turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(budget) = turns.get_mut(&self.key) {
            budget.concurrent = budget.concurrent.saturating_sub(1);
            // Only actual children spend the turn's total and retain replay identity.
            if !self.created {
                budget.total = budget.total.saturating_sub(1);
                budget.requests.remove(request);
            }
        }
    }
}

/// Caller-supplied identity and cancellation wording for one delegated call.
#[derive(Clone, Debug)]
pub struct CallIdentity<'a> {
    /// Scope component hashed into the `Idempotency-Key` (e.g. MCP session id
    /// or runtime label).
    pub scope: &'a str,
    /// Per-request identifier hashed into the `Idempotency-Key`.
    pub request_id: &'a str,
    /// Explicit `parentToolCallId` for background calls. When `None`, defaults
    /// to `"{scope}:{parent_task}:{request_id}"`.
    pub parent_tool_call: Option<String>,
    /// Error message returned when the call is cancelled before completion.
    pub cancel_message: &'a str,
}

impl CallIdentity<'_> {
    fn idempotency_key(&self, workload: &Workload, parent: &str) -> String {
        let raw = format!("{workload}\n{parent}\n{}\n{}", self.scope, self.request_id);
        hex::encode(Sha256::digest(raw.as_bytes()))
    }

    fn parent_tool_call_id(&self, parent: &str) -> String {
        self.parent_tool_call
            .clone()
            .unwrap_or_else(|| format!("{}:{parent}:{}", self.scope, self.request_id))
    }
}

/// Parameters for one delegated agent call via [`invoke_call`].
pub struct CallRequest<'a> {
    /// Owning workload (task or session).
    pub workload: &'a Workload,
    /// Granted callee operation.
    pub call: &'a GrantedCall,
    /// Per-turn call budget limits from grants.
    pub limits: AgentCallLimits,
    /// Callee input JSON object (with synthetic `background` already stripped).
    pub arguments: Value,
    /// When `Some`, start as an engine-owned background job under this session.
    pub background: Option<SessionId>,
    /// Caller identity for idempotency keys, background correlation, and
    /// cancellation messages.
    pub identity: CallIdentity<'a>,
    /// Optional fallback parent task id used when `/v1/workload/parent` answers
    /// 404.
    pub fallback_parent: Option<&'a str>,
    /// Cancellation token (client disconnect or turn abort).
    pub cancel: CancellationToken,
}

/// Admits, creates, and either returns (background) or follows to completion
/// (synchronous) one delegated child task.
///
/// `endpoint` is called per HTTP request so runtimes with live rotating tokens
/// always pick up fresh credentials across reconnects.
pub async fn invoke_call<F>(
    budget: &Arc<AgentBudget>,
    client: &reqwest::Client,
    endpoint: F,
    request: CallRequest<'_>,
) -> Result<CallOutcome, String>
where
    F: Fn() -> Result<ApiEndpoint, String>,
{
    let cancel_msg = request.identity.cancel_message;
    // Serialize only admission and creation, so persisted counts cannot miss
    // another call reserved but not yet created.
    let creation = tokio::select! {
        biased;
        _ = request.cancel.cancelled() => return Err(cancel_msg.to_owned()),
        guard = Arc::clone(&budget.creation).lock_owned() => guard,
    };
    if request.cancel.is_cancelled() {
        return Err(cancel_msg.to_owned());
    }

    let parent = api::fetch_parent(client, &endpoint()?, request.fallback_parent).await?;
    if request.cancel.is_cancelled() {
        return Err(cancel_msg.to_owned());
    }

    let key = request
        .identity
        .idempotency_key(request.workload, &parent.task);
    let permit = budget.admit(
        request.workload,
        &parent.task,
        key.clone(),
        (parent.total, parent.concurrent),
        request.limits,
    )?;

    match request.background {
        Some(session) => {
            let parent_tool_call = request.identity.parent_tool_call_id(&parent.task);
            start_background_call(
                client,
                &endpoint()?,
                request.call,
                &key,
                request.arguments,
                parent_tool_call,
                &session,
                creation,
                permit,
            )
            .await
        }
        None => {
            run_sync_call(
                client,
                &endpoint,
                request.call,
                &key,
                request.arguments,
                request.cancel,
                cancel_msg,
                creation,
                permit,
            )
            .await
        }
    }
}

async fn create_child(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    call: &GrantedCall,
    key: &str,
    body: &Value,
) -> Result<Value, String> {
    let path = format!(
        "v1/orgs/{}/projects/{}/agents/{}/operations/{}/tasks",
        call.org, call.project, call.agent, call.operation
    );
    api::api_json(
        endpoint
            .post(client, &path)?
            .header("Idempotency-Key", key)
            .json(body),
    )
    .await
}

async fn cancel_child(
    client: &reqwest::Client,
    endpoint: Result<ApiEndpoint, String>,
    child: &str,
) {
    let Ok(endpoint) = endpoint else {
        return;
    };
    let Ok(req) = endpoint.post(client, &format!("v1/tasks/{child}:cancel")) else {
        return;
    };
    if let Err(err) = req
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
    {
        tracing::warn!(task = child, error = %err, "could not cancel abandoned agent tool child");
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_sync_call<F>(
    client: &reqwest::Client,
    endpoint: &F,
    call: &GrantedCall,
    key: &str,
    input: Value,
    cancel: CancellationToken,
    cancel_msg: &str,
    creation: OwnedMutexGuard<()>,
    mut permit: CallPermit,
) -> Result<CallOutcome, String>
where
    F: Fn() -> Result<ApiEndpoint, String>,
{
    // Do not abandon creation on disconnect: once its id is known we can
    // cancel even a child admitted while the client was going away.
    let mut task = create_child(client, &endpoint()?, call, key, &json!({"input": input})).await?;
    let child = task["id"]
        .as_str()
        .ok_or("task creation returned no id")?
        .to_owned();
    permit.created = true;
    drop(creation);

    let result = tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(cancel_msg.to_owned()),
        result = wait_child(client, endpoint, &child, &mut task) => result,
    };
    // A final following error relinquishes ownership just like a disconnect.
    // Terminal child failures are outcomes, not a reason to cancel finished work.
    if result.is_err() && !is_terminal(&task) {
        cancel_child(client, endpoint(), &child).await;
    }
    Ok(child_outcome(
        call,
        &child,
        task["state"].as_str().unwrap_or("unknown"),
        result,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn start_background_call(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    call: &GrantedCall,
    key: &str,
    input: Value,
    parent_tool_call: String,
    session: &SessionId,
    creation: OwnedMutexGuard<()>,
    mut permit: CallPermit,
) -> Result<CallOutcome, String> {
    let task = create_child(
        client,
        endpoint,
        call,
        key,
        &json!({
            "input": input,
            "background": true,
            "parentToolCallId": parent_tool_call,
        }),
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
    Ok(CallOutcome {
        text,
        is_error: false,
        meta: json!({
            "task": child,
            "agent": call.agent,
            "operation": call.operation,
            "job": job,
        }),
    })
}

async fn follow_get<F>(
    client: &reqwest::Client,
    endpoint: &F,
    rel_path: &str,
    after: Option<&str>,
) -> Result<reqwest::Response, String>
where
    F: Fn() -> Result<ApiEndpoint, String>,
{
    loop {
        let mut request = endpoint()?.get(client, rel_path)?;
        if let Some(after) = after {
            request = request.header("Last-Event-ID", after);
        }
        match request.send().await {
            Ok(response) if response.status().is_server_error() => {}
            Ok(response) => return api::checked_response(response).await,
            Err(err) if !err.is_builder() => {}
            Err(err) => return Err(err.to_string()),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn wait_child<F>(
    client: &reqwest::Client,
    endpoint: &F,
    child: &str,
    task: &mut Value,
) -> Result<String, String>
where
    F: Fn() -> Result<ApiEndpoint, String>,
{
    let mut after = String::new();
    'follow: while !is_terminal(task) {
        let mut events = follow_get(
            client,
            endpoint,
            &format!("v1/tasks/{child}/events"),
            Some(&after),
        )
        .await?;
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
                    tokio::time::sleep(Duration::from_millis(200)).await;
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
                        && let Ok(parsed) = serde_json::from_str::<Value>(&data)
                        && is_terminal(&parsed["data"])
                    {
                        *task = parsed["data"].clone();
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
        *task = api::response_json(
            follow_get(client, endpoint, &format!("v1/tasks/{child}"), None).await?,
        )
        .await?;
        if !is_terminal(task) {
            tokio::time::sleep(Duration::from_millis(200)).await;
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
