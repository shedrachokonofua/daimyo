//! Agent-to-agent delegation (`spec.calls`, `mcp__agents__<agent>_<op>`),
//! built-in `ask_user` (`mcp__daimyo__ask_user`, `on_behalf_of`), and unified
//! `Blocked("awaiting_input")` details for both `ask_user` and MCP MRTR/task
//! elicitations.
//!
//! Every Daimyo API call uses the run's live [`GrantsCell`] bearer token
//! (`Current::daimyo_api()`) directly — never a pod loopback proxy.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use daimyo_types::grants::{AgentCallLimits, GrantedCall, GrantsFile};
use daimyo_types::workload::Workload;
use molecule_host::hooks::{ToolOutput, ToolSpec};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::grants::GrantsCell;
use crate::mcp_ext::PendingMrtr;

/// Prefix of delegated agent tools inside the molecule runner.
pub const AGENTS_PREFIX: &str = "mcp__agents__";

/// Built-in `ask_user` tool name on the virtual `daimyo` server.
pub const ASK_USER_TOOL: &str = "mcp__daimyo__ask_user";

/// Whether `agent_name` is one of Daimyo's built-in memory agents, which must
/// not be offered `ask_user` ("nobody answers a dream").
pub fn is_memory_agent(agent_name: &str) -> bool {
    matches!(agent_name, "dreamer" | "memory-checker" | "memory-observer")
}

/// Short tool name (`<agent>_<op>` with hyphens normalized to underscores),
/// matching `daimyo-sidecar`'s built-in `/agents/mcp` server.
pub fn agent_tool_short_name(call: &GrantedCall) -> String {
    format!("{}_{}", call.agent, call.operation).replace('-', "_")
}

/// Full molecule tool name (`mcp__agents__<agent>_<op>`).
pub fn agent_tool_name(call: &GrantedCall) -> String {
    format!("{AGENTS_PREFIX}{}", agent_tool_short_name(call))
}

/// Whether `call` offers the synthetic `background: boolean` input property.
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

/// Builds the input schema for `call`, injecting `background` when offered.
fn call_input_schema(grants: &GrantsFile, call: &GrantedCall) -> Value {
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

/// Builds [`ToolSpec`] entries for all delegated agent calls granted on `grants`.
pub fn agent_tool_specs(grants: &GrantsFile) -> Vec<ToolSpec> {
    grants
        .calls
        .iter()
        .map(|call| {
            let mut description = format!(
                "{}\nRuns the {} agent's {} operation as a child task and returns its answer; may take up to {}.",
                call.description, call.agent, call.operation, call.deadline
            );
            if offers_background(grants, call) {
                description.push_str(
                    "\nPass background: true to start it and get the answer in a later message instead of waiting.",
                );
            }
            ToolSpec {
                name: agent_tool_name(call),
                description,
                parameters_json: call_input_schema(grants, call).to_string(),
                title: Some(format!("{} {}", call.agent, call.operation)),
                output_schema_json: None,
                annotations_json: None,
            }
        })
        .collect()
}

/// Per-turn call budget tracker.
#[derive(Default)]
struct TurnBudget {
    concurrent: u32,
    total: u32,
    requests: HashSet<String>,
}

struct CallPermit {
    turns: Arc<Mutex<HashMap<String, TurnBudget>>>,
    parent: String,
    request: Option<String>,
    created: bool,
}

impl Drop for CallPermit {
    fn drop(&mut self) {
        let Some(request) = &self.request else {
            return;
        };
        let mut turns = self
            .turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(budget) = turns.get_mut(&self.parent) {
            budget.concurrent = budget.concurrent.saturating_sub(1);
            if !self.created {
                budget.total = budget.total.saturating_sub(1);
                budget.requests.remove(request);
            }
        }
    }
}

/// Executes delegated `spec.calls` directly against the run's Daimyo API grant.
pub struct AgentCaller {
    grants: Arc<GrantsCell>,
    client: reqwest::Client,
    turns: Arc<Mutex<HashMap<String, TurnBudget>>>,
    creation: Arc<tokio::sync::Mutex<()>>,
}

impl AgentCaller {
    /// Creates an [`AgentCaller`] backed by live `grants`.
    pub fn new(grants: Arc<GrantsCell>) -> Self {
        Self {
            grants,
            client: reqwest::Client::new(),
            turns: Arc::new(Mutex::new(HashMap::new())),
            creation: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    fn admit(
        &self,
        parent: &str,
        request: String,
        persisted: (u32, u32),
        limits: AgentCallLimits,
    ) -> Result<CallPermit, String> {
        let mut turns = self
            .turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        turns.retain(|turn, budget| turn == parent || budget.concurrent != 0);
        let budget = turns.entry(parent.to_owned()).or_default();
        if budget.requests.contains(&request) {
            return Ok(CallPermit {
                turns: Arc::clone(&self.turns),
                parent: parent.to_owned(),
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
            turns: Arc::clone(&self.turns),
            parent: parent.to_owned(),
            request: Some(request),
            created: false,
        })
    }

    /// Invokes one granted `mcp__agents__<agent>_<op>` tool call.
    pub async fn invoke(
        &self,
        full_name: &str,
        args_json: &str,
        parent_task_id: &str,
        call_seq: u64,
        cancel: CancellationToken,
    ) -> anyhow::Result<ToolOutput> {
        let short = full_name
            .strip_prefix(AGENTS_PREFIX)
            .ok_or_else(|| anyhow::anyhow!("{full_name} is not an agent call tool"))?;
        let current = self.grants.current();
        let Some(call) = current
            .file
            .calls
            .iter()
            .find(|c| agent_tool_short_name(c) == short)
            .cloned()
        else {
            anyhow::bail!("agent tool {short} is not granted");
        };

        let mut arguments: Value = if args_json.trim().is_empty() {
            json!({})
        } else {
            serde_json::from_str(args_json)?
        };
        if !arguments.is_object() {
            return Ok(error_output("arguments must be an object".to_owned()));
        }

        let background = if offers_background(&current.file, &call) {
            match arguments
                .as_object_mut()
                .and_then(|obj| obj.remove("background"))
            {
                None | Some(Value::Bool(false)) => None,
                Some(Value::Bool(true)) => match &current.file.workload {
                    Workload::Session(session) => Some(session.clone()),
                    Workload::Task(_) => {
                        return Ok(error_output("background calls need a session".to_owned()));
                    }
                },
                Some(_) => {
                    return Ok(error_output("background must be a boolean".to_owned()));
                }
            }
        } else {
            None
        };

        let workload = current.file.workload.clone();
        let limits = current.file.agent_call_limits;

        let outcome = async {
            let creation = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err("agent call canceled".to_owned()),
                guard = Arc::clone(&self.creation).lock_owned() => guard,
            };
            if cancel.is_cancelled() {
                return Err("agent call canceled".to_owned());
            }

            let (parent_id, persisted) = self.fetch_parent(parent_task_id).await?;
            if cancel.is_cancelled() {
                return Err("agent call canceled".to_owned());
            }

            let key = hex::encode(Sha256::digest(
                format!("{workload}\n{parent_id}\nmolecule\n{call_seq}").as_bytes(),
            ));
            let permit = self.admit(&parent_id, key.clone(), persisted, limits)?;

            match background {
                Some(session) => {
                    let parent_tool_call = format!("molecule:{parent_id}:{call_seq}");
                    self.start_background_call(
                        &call,
                        key,
                        arguments,
                        parent_tool_call,
                        &session,
                        creation,
                        permit,
                    )
                    .await
                }
                None => {
                    self.run_sync_call(&call, key, arguments, cancel, creation, permit)
                        .await
                }
            }
        }
        .await;

        match outcome {
            Ok(out) => Ok(out),
            Err(msg) => Ok(error_output(msg)),
        }
    }

    fn api_credentials(&self) -> Result<(url::Url, String), String> {
        let current = self.grants.current();
        let (upstream, token) = current
            .daimyo_api()
            .ok_or_else(|| "the run holds no Daimyo API grant".to_owned())?;
        Ok((upstream.clone(), token.expose().to_owned()))
    }

    async fn fetch_parent(&self, fallback_parent: &str) -> Result<(String, (u32, u32)), String> {
        let (base, token) = self.api_credentials()?;
        let url = base
            .join("v1/workload/parent")
            .map_err(|e| format!("parent URL: {e}"))?;
        let resp = self
            .client
            .get(url)
            .bearer_auth(&token)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND && !fallback_parent.is_empty() {
            return Ok((fallback_parent.to_owned(), (0, 0)));
        }
        let body = response_json(resp).await?;
        let total = body["childCalls"]["total"]
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or("parent response has no child-call total")?;
        let concurrent = body["childCalls"]["concurrent"]
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or("parent response has no child-call concurrency")?;
        let task = body["task"]
            .as_str()
            .map(str::to_owned)
            .ok_or("workload has no active parent turn")?;
        Ok((task, (total, concurrent)))
    }

    async fn create_child(
        &self,
        call: &GrantedCall,
        key: &str,
        body: &Value,
    ) -> Result<Value, String> {
        let (base, token) = self.api_credentials()?;
        let path = format!(
            "v1/orgs/{}/projects/{}/agents/{}/operations/{}/tasks",
            call.org, call.project, call.agent, call.operation
        );
        let url = base.join(&path).map_err(|e| format!("child URL: {e}"))?;
        let resp = self
            .client
            .post(url)
            .bearer_auth(&token)
            .header("Idempotency-Key", key)
            .json(body)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        response_json(resp).await
    }

    async fn cancel_child(&self, child: &str) {
        let Ok((base, token)) = self.api_credentials() else {
            return;
        };
        let Ok(url) = base.join(&format!("v1/tasks/{child}:cancel")) else {
            return;
        };
        if let Err(err) = self
            .client
            .post(url)
            .bearer_auth(&token)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
        {
            tracing::warn!(task = child, error = %err, "could not cancel abandoned agent tool child");
        }
    }

    async fn run_sync_call(
        &self,
        call: &GrantedCall,
        key: String,
        input: Value,
        cancel: CancellationToken,
        creation: tokio::sync::OwnedMutexGuard<()>,
        mut permit: CallPermit,
    ) -> Result<ToolOutput, String> {
        let mut task = self
            .create_child(call, &key, &json!({ "input": input }))
            .await?;
        let child = task["id"]
            .as_str()
            .ok_or("task creation returned no id")?
            .to_owned();
        permit.created = true;
        drop(creation);

        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("agent call canceled".to_owned()),
            result = self.wait_child(&child, &mut task) => result,
        };
        if result.is_err() && !is_terminal(&task) {
            self.cancel_child(&child).await;
        }
        Ok(child_tool_output(
            call,
            &child,
            task["state"].as_str().unwrap_or("unknown"),
            result,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_background_call(
        &self,
        call: &GrantedCall,
        key: String,
        input: Value,
        parent_tool_call: String,
        session: &daimyo_types::ids::SessionId,
        creation: tokio::sync::OwnedMutexGuard<()>,
        mut permit: CallPermit,
    ) -> Result<ToolOutput, String> {
        let task = self
            .create_child(
                call,
                &key,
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
        // Free the local concurrency slot; engine persistence tracks it from here.
        drop(permit);
        let job = daimyo_types::jobs::scoped_job_id(
            session,
            daimyo_types::jobs::ENGINE_GENERATION,
            child,
        );
        let text = daimyo_types::agent_result::render(
            &call.agent,
            child,
            "running",
            &format!(
                "Started {} {} in the background as job {job}. Its result will arrive in a later message; do not wait for it or call it again.",
                call.agent, call.operation
            ),
        );
        Ok(ToolOutput {
            text,
            blocks: Vec::new(),
            structured_json: None,
            meta_json: Some(
                json!({
                    "task": child,
                    "agent": call.agent,
                    "operation": call.operation,
                    "job": job,
                })
                .to_string(),
            ),
            is_error: false,
        })
    }

    async fn follow_get(
        &self,
        rel_path: &str,
        after: Option<&str>,
    ) -> Result<reqwest::Response, String> {
        loop {
            let (base, token) = self.api_credentials()?;
            let url = base.join(rel_path).map_err(|e| format!("URL: {e}"))?;
            let mut req = self.client.get(url).bearer_auth(&token);
            if let Some(after) = after {
                req = req.header("Last-Event-ID", after);
            }
            match req.send().await {
                Ok(resp) if resp.status().is_server_error() => {}
                Ok(resp) => return checked_response(resp).await,
                Err(err) if !err.is_builder() => {}
                Err(err) => return Err(err.to_string()),
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    async fn wait_child(&self, child: &str, task: &mut Value) -> Result<String, String> {
        let mut after = String::new();
        'follow: while !is_terminal(task) {
            let mut events = self
                .follow_get(&format!("v1/tasks/{child}/events"), Some(&after))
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
            *task =
                response_json(self.follow_get(&format!("v1/tasks/{child}"), None).await?).await?;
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
}

fn child_tool_output(
    call: &GrantedCall,
    child: &str,
    state: &str,
    result: Result<String, String>,
) -> ToolOutput {
    let (text, is_error) = match result {
        Ok(text) => (text, false),
        Err(text) => (text, true),
    };
    let rendered = daimyo_types::agent_result::render(&call.agent, child, state, &text);
    ToolOutput {
        text: rendered,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: Some(
            json!({
                "task": child,
                "agent": call.agent,
                "operation": call.operation,
            })
            .to_string(),
        ),
        is_error,
    }
}

fn is_terminal(task: &Value) -> bool {
    task["state"].as_str().is_some_and(|state| {
        state
            .parse::<daimyo_types::task::TaskState>()
            .is_ok_and(daimyo_types::task::TaskState::is_terminal)
    })
}

async fn checked_response(response: reqwest::Response) -> Result<reqwest::Response, String> {
    if let Err(err) = response.error_for_status_ref() {
        let message = err.to_string();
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

fn error_output(msg: String) -> ToolOutput {
    ToolOutput {
        text: msg,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: None,
        is_error: true,
    }
}

// ---------------------------------------------------------------------------
// Built-in `ask_user` & Unified Cross-Turn `Blocked("awaiting_input")`
// ---------------------------------------------------------------------------

/// Tool spec for `mcp__daimyo__ask_user`, built directly from `daimyo-sidecar`'s
/// canonical schema so choices, lengths, and `on_behalf_of` match byte-for-byte.
pub fn ask_user_spec() -> ToolSpec {
    let raw = daimyo_sidecar::ask::tool();
    ToolSpec {
        name: ASK_USER_TOOL.to_owned(),
        description: raw["description"].as_str().unwrap_or_default().to_owned(),
        parameters_json: raw["inputSchema"].to_string(),
        title: Some("Ask User".to_owned()),
        output_schema_json: None,
        annotations_json: None,
    }
}

/// Per-turn state tracking whether the turn asked the user a question via
/// `mcp__daimyo__ask_user` or paused on an MCP MRTR / task elicitation.
#[derive(Default)]
pub struct TurnAskState {
    inner: Mutex<TurnAskInner>,
}

#[derive(Default)]
struct TurnAskInner {
    ask_details: Option<Value>,
    pending_mrtr: Option<PendingMrtr>,
}

impl TurnAskState {
    /// Creates a fresh per-turn ask/elicitation tracker.
    pub fn new() -> Self {
        Self::default()
    }

    /// Handles one `mcp__daimyo__ask_user` invocation for this turn.
    ///
    /// Enforces `daimyo_sidecar::ask::validate` and the one-ask-per-turn rule,
    /// storing validated `{question, choices?, context?, on_behalf_of?}` details
    /// so `Turn::settle` transitions a normally-ending turn to
    /// `Blocked("awaiting_input")`.
    pub fn call_ask_user(&self, args_json: &str) -> ToolOutput {
        let parsed: Value = match serde_json::from_str(args_json) {
            Ok(v) => v,
            Err(err) => return error_output(format!("invalid JSON arguments: {err}")),
        };
        if let Err(err) = daimyo_sidecar::ask::validate(Some(&parsed)) {
            return error_output(err);
        }
        let details = extract_ask_details(&parsed);
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.ask_details.is_some() {
            return error_output(daimyo_sidecar::ask::REFUSED.to_owned());
        }
        guard.ask_details = Some(details);
        ToolOutput {
            text: daimyo_sidecar::ask::REPLY.to_owned(),
            blocks: Vec::new(),
            structured_json: None,
            meta_json: None,
            is_error: false,
        }
    }

    /// Records a host-persisted MCP MRTR or Task `ElicitRequest` so this turn
    /// settles as `Blocked("awaiting_input")` if it completes normally.
    pub fn record_elicitation(&self, pending: PendingMrtr) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.pending_mrtr = Some(pending);
    }

    /// Returns the `blocked.details` payload if this turn asked the user or
    /// paused on an MCP elicitation.
    pub fn take_blocked_details(&self) -> Option<Value> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(ask) = guard.ask_details.take() {
            return Some(ask);
        }
        guard.pending_mrtr.take().map(mrtr_blocked_details)
    }
}

/// Extracts the canonical `AskDetails` shape matching `sdk/typescript/daimyo-agent-sdk/src/harness/ask.ts`.
fn extract_ask_details(args: &Value) -> Value {
    let obj = args.as_object().expect("validated object");
    let mut out = serde_json::Map::new();
    if let Some(q) = obj.get("question").and_then(Value::as_str) {
        out.insert("question".to_owned(), Value::String(q.to_owned()));
    }
    if let Some(choices) = obj.get("choices").and_then(Value::as_array) {
        out.insert("choices".to_owned(), Value::Array(choices.clone()));
    }
    if let Some(context) = obj.get("context").and_then(Value::as_str) {
        out.insert("context".to_owned(), Value::String(context.to_owned()));
    }
    if let Some(on_behalf_of) = obj.get("on_behalf_of").and_then(Value::as_str) {
        out.insert(
            "on_behalf_of".to_owned(),
            Value::String(on_behalf_of.to_owned()),
        );
    }
    Value::Object(out)
}

/// Converts a persisted [`PendingMrtr`] elicitation into a `blocked.details`
/// object compatible with Orion's `awaiting_input` UI (`question` + `context`)
/// while carrying full structured `elicitation` metadata.
pub fn mrtr_blocked_details(pending: PendingMrtr) -> Value {
    let question = pending
        .elicitations
        .iter()
        .map(|e| match &e.url {
            Some(url) => format!("{} ({url})", e.message),
            None => e.message.clone(),
        })
        .collect::<Vec<_>>()
        .join("\n");
    let question = if question.is_empty() {
        format!(
            "Tool {}/{} requires your input to continue.",
            pending.server, pending.tool
        )
    } else {
        question
    };
    json!({
        "question": question,
        "context": format!("MCP tool {}/{} requested user input.", pending.server, pending.tool),
        "elicitation": {
            "server": pending.server,
            "tool": pending.tool,
            "taskId": pending.task_id,
            "requests": pending.elicitations,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use daimyo_types::grants::IssuedGrant;
    use daimyo_types::grants::SecretString;
    use daimyo_types::ids::SessionId;

    fn sample_call() -> GrantedCall {
        GrantedCall {
            call: "dev.chat".to_owned(),
            org: "personal".to_owned(),
            project: "personal".to_owned(),
            agent: "dev".to_owned(),
            operation: "chat".to_owned(),
            description: "Ask the dev agent".to_owned(),
            deadline: "30m".to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": { "prompt": { "type": "string" } },
                "required": ["prompt"]
            }),
        }
    }

    #[test]
    fn ask_user_enforces_schema_one_per_turn_and_on_behalf_of() {
        let state = TurnAskState::new();
        // Invalid call does not consume the turn's ask.
        let bad = state.call_ask_user(r#"{"question":""}"#);
        assert!(bad.is_error);
        assert!(state.take_blocked_details().is_none());

        // Valid call with on_behalf_of succeeds and stores canonical AskDetails.
        let ok = state.call_ask_user(
            r#"{"question":"Which account?","choices":["Work","Personal"],"context":"Two match","on_behalf_of":"trip-planner","extra":1}"#,
        );
        assert!(!ok.is_error);
        assert_eq!(ok.text, daimyo_sidecar::ask::REPLY);

        // Second ask in the same turn is refused.
        let second = state.call_ask_user(r#"{"question":"Another?"}"#);
        assert!(second.is_error);
        assert_eq!(second.text, daimyo_sidecar::ask::REFUSED);

        let details = state.take_blocked_details().expect("ask recorded");
        assert_eq!(
            details,
            json!({
                "question": "Which account?",
                "choices": ["Work", "Personal"],
                "context": "Two match",
                "on_behalf_of": "trip-planner",
            })
        );
    }

    #[test]
    fn memory_agents_are_excluded_from_ask_user() {
        assert!(is_memory_agent("dreamer"));
        assert!(is_memory_agent("memory-checker"));
        assert!(is_memory_agent("memory-observer"));
        assert!(!is_memory_agent("orion"));
        assert!(!is_memory_agent("orion-molecule"));
    }

    #[tokio::test]
    async fn agent_caller_runs_sync_background_and_cancels_on_disconnect() {
        let canceled = Arc::new(AtomicUsize::new(0));
        let canceled_c = canceled.clone();
        let created = Arc::new(Mutex::new(Vec::<Value>::new()));
        let created_c = created.clone();
        let counter = Arc::new(AtomicUsize::new(0));
        let counter_c = counter.clone();

        let app = axum::Router::new()
            .route(
                "/v1/workload/parent",
                axum::routing::get(|| async {
                    axum::Json(json!({
                        "task": "parent-1",
                        "childCalls": { "total": 0, "concurrent": 0 }
                    }))
                }),
            )
            .route(
                "/v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/tasks",
                axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
                    let created = created_c.clone();
                    let counter = counter_c.clone();
                    async move {
                        created.lock().unwrap().push(body.clone());
                        let n = counter.fetch_add(1, SeqCst) + 1;
                        let id = format!("child-{n}");
                        if body.get("background").and_then(Value::as_bool) == Some(true) {
                            axum::Json(json!({ "id": id, "state": "queued" }))
                        } else if body["input"]["prompt"] == "hang" {
                            axum::Json(json!({ "id": id, "state": "running" }))
                        } else {
                            axum::Json(json!({
                                "id": id,
                                "state": "succeeded",
                                "result": { "text": "synced answer" }
                            }))
                        }
                    }
                }),
            )
            .route(
                "/v1/tasks/{id}/events",
                axum::routing::get(|| async {
                    // Hold stream open for cancel test.
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    ""
                }),
            )
            .route(
                "/v1/tasks/{action}",
                axum::routing::post(
                    move |axum::extract::Path(action): axum::extract::Path<String>| {
                        let canceled = canceled_c.clone();
                        async move {
                            if action.ends_with(":cancel") {
                                canceled.fetch_add(1, SeqCst);
                            }
                            axum::http::StatusCode::OK
                        }
                    },
                ),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });

        let session = SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
        let mut file = GrantsFile::new(
            Workload::Session(session.clone()),
            vec![IssuedGrant::DaimyoApi {
                name: "api".to_owned(),
                upstream: format!("http://{addr}/").parse().unwrap(),
                token: SecretString::new("tok"),
            }],
        );
        file.calls = vec![sample_call()];
        file.background_calls = true;
        file.agent_call_limits = AgentCallLimits {
            concurrent: 2,
            total: 3,
        };

        let specs = agent_tool_specs(&file);
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].name, "mcp__agents__dev_chat");
        assert!(specs[0].parameters_json.contains("\"background\""));

        let caller = AgentCaller::new(Arc::new(GrantsCell::new(file)));

        // 1. Sync call succeeds and renders wrapped child output.
        let sync_out = caller
            .invoke(
                "mcp__agents__dev_chat",
                r#"{"prompt":"hi"}"#,
                "parent-1",
                1,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(!sync_out.is_error, "{}", sync_out.text);
        assert!(sync_out.text.contains("synced answer"), "{}", sync_out.text);

        // 2. Background call starts immediately and returns scoped engine job id.
        let bg_out = caller
            .invoke(
                "mcp__agents__dev_chat",
                r#"{"prompt":"later","background":true}"#,
                "parent-1",
                2,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(!bg_out.is_error, "{}", bg_out.text);
        assert!(bg_out.text.contains("background as job"), "{}", bg_out.text);
        assert_eq!(created.lock().unwrap()[1]["background"], true);

        // 3. Canceled sync call sends POST /v1/tasks/{child}:cancel.
        let cancel = CancellationToken::new();
        let cancel_trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            cancel_trigger.cancel();
        });
        let canceled_out = caller
            .invoke(
                "mcp__agents__dev_chat",
                r#"{"prompt":"hang"}"#,
                "parent-1",
                3,
                cancel,
            )
            .await
            .unwrap();
        assert!(canceled_out.is_error);
        assert_eq!(canceled.load(SeqCst), 1);

        // 4. Fourth call exceeds total limit (3) and is refused.
        let over_limit = caller
            .invoke(
                "mcp__agents__dev_chat",
                r#"{"prompt":"fourth"}"#,
                "parent-1",
                4,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(over_limit.is_error);
        assert!(over_limit.text.contains("Too many agent calls"));
    }
}
