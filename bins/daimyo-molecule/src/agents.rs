//! Molecule adapters for delegated agent calls (`spec.calls`,
//! `mcp__agents__<agent>_<op>`), built-in `ask_user` (`mcp__daimyo__ask_user`),
//! and unified `Blocked("awaiting_input")` details for `ask_user` and MCP
//! MRTR/task elicitations.
//!
//! Call budgets, child-task creation, SSE event following, background jobs,
//! and `ask_user` validation live in [`daimyo_workload`]. Every Daimyo API
//! call uses the run's live [`GrantsCell`] bearer token directly.

use std::sync::{Arc, Mutex};

use daimyo_types::grants::{GrantedCall, GrantsFile};
use daimyo_workload::agents::{
    AgentBudget, CallIdentity, CallOutcome, CallRequest, input_schema, invoke_call,
    parse_background_arg, tool_description,
};
use daimyo_workload::api::ApiEndpoint;
use molecule_host::hooks::{ToolOutput, ToolSpec};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::grants::GrantsCell;
use crate::mcp_ext::PendingMrtr;

pub use daimyo_workload::agents::{
    is_memory_agent, offers_background, tool_short_name as agent_tool_short_name,
};

/// Prefix of delegated agent tools inside the molecule runner.
pub const AGENTS_PREFIX: &str = "mcp__agents__";

/// Built-in `ask_user` tool name on the virtual `daimyo` server.
pub const ASK_USER_TOOL: &str = "mcp__daimyo__ask_user";

/// Full molecule tool name (`mcp__agents__<agent>_<op>`).
pub fn agent_tool_name(call: &GrantedCall) -> String {
    format!("{AGENTS_PREFIX}{}", agent_tool_short_name(call))
}

/// Builds [`ToolSpec`] entries for all delegated agent calls granted on `grants`.
pub fn agent_tool_specs(grants: &GrantsFile) -> Vec<ToolSpec> {
    grants
        .calls
        .iter()
        .map(|call| ToolSpec {
            name: agent_tool_name(call),
            description: tool_description(grants, call),
            parameters_json: input_schema(grants, call).to_string(),
            title: Some(format!("{} {}", call.agent, call.operation)),
            output_schema_json: None,
            annotations_json: None,
        })
        .collect()
}

/// Executes delegated `spec.calls` directly against the run's Daimyo API grant.
pub struct AgentCaller {
    grants: Arc<GrantsCell>,
    client: reqwest::Client,
    budget: Arc<AgentBudget>,
}

impl AgentCaller {
    /// Creates an [`AgentCaller`] backed by live `grants`.
    pub fn new(grants: Arc<GrantsCell>) -> Self {
        Self {
            grants,
            client: reqwest::Client::new(),
            budget: Arc::new(AgentBudget::new()),
        }
    }

    fn api_endpoint(&self) -> Result<ApiEndpoint, String> {
        let current = self.grants.current();
        let (upstream, token) = current
            .daimyo_api()
            .ok_or_else(|| "the run holds no Daimyo API grant".to_owned())?;
        Ok(ApiEndpoint::direct(upstream.clone(), token.expose()))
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
        let background = match parse_background_arg(&current.file, &call, &mut arguments) {
            Ok(bg) => bg,
            Err(msg) => return Ok(error_output(msg)),
        };

        let request_id = call_seq.to_string();
        let fallback = (!parent_task_id.is_empty()).then_some(parent_task_id);
        let outcome = invoke_call(
            &self.budget,
            &self.client,
            || self.api_endpoint(),
            CallRequest {
                workload: &current.file.workload,
                call: &call,
                limits: current.file.agent_call_limits,
                arguments,
                background,
                identity: CallIdentity {
                    scope: "molecule",
                    request_id: &request_id,
                    parent_tool_call: None,
                    cancel_message: "agent call canceled",
                },
                fallback_parent: fallback,
                cancel,
            },
        )
        .await;

        Ok(match outcome {
            Ok(out) => outcome_to_tool_output(out),
            Err(msg) => error_output(msg),
        })
    }
}

fn outcome_to_tool_output(outcome: CallOutcome) -> ToolOutput {
    ToolOutput {
        text: outcome.text,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: Some(outcome.meta.to_string()),
        is_error: outcome.is_error,
    }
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

/// Tool spec for `mcp__daimyo__ask_user`, built from `daimyo-workload`'s
/// canonical schema so choices, lengths, and `on_behalf_of` match byte-for-byte.
pub fn ask_user_spec() -> ToolSpec {
    let raw = daimyo_workload::ask::tool();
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
    pub fn call_ask_user(&self, args_json: &str) -> ToolOutput {
        let parsed: Value = match serde_json::from_str(args_json) {
            Ok(v) => v,
            Err(err) => return error_output(format!("invalid JSON arguments: {err}")),
        };
        if let Err(err) = daimyo_workload::ask::validate(Some(&parsed)) {
            return error_output(err);
        }
        let details = daimyo_workload::ask::extract_details(&parsed);
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.ask_details.is_some() {
            return error_output(daimyo_workload::ask::REFUSED.to_owned());
        }
        guard.ask_details = Some(details);
        ToolOutput {
            text: daimyo_workload::ask::REPLY.to_owned(),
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
    use std::time::Duration;

    use daimyo_types::grants::{AgentCallLimits, IssuedGrant, SecretString};
    use daimyo_types::ids::SessionId;
    use daimyo_types::workload::Workload;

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
        let bad = state.call_ask_user(r#"{"question":""}"#);
        assert!(bad.is_error);
        assert!(state.take_blocked_details().is_none());

        let ok = state.call_ask_user(
            r#"{"question":"Which account?","choices":["Work","Personal"],"context":"Two match","on_behalf_of":"trip-planner","extra":1}"#,
        );
        assert!(!ok.is_error);
        assert_eq!(ok.text, daimyo_workload::ask::REPLY);

        let second = state.call_ask_user(r#"{"question":"Another?"}"#);
        assert!(second.is_error);
        assert_eq!(second.text, daimyo_workload::ask::REFUSED);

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
