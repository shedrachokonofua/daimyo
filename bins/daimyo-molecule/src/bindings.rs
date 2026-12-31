//! Daimyo's implementations of the molecule host hooks (SPEC-0003 §6):
//! `molecule:policy` over the tool permission policies, `molecule:tools`
//! over MCP grants (MCP `2025-11-25` + `2026-07-28`, `$file`/`$out` rules,
//! Tasks, MRTR, Events, Skills, and JS Code Mode), `molecule:git/remote` over
//! git grants, and the event sink that turns molecule events into the agent
//! contract's vocabulary.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use daimyo_sidecar::files::{Broker, FileRoots, FilesClient, Plan};
use daimyo_sidecar::journal::{BatchVerdict, Journal, ToolAnnotationStore};
use daimyo_sidecar::mcp::{ParkStart, Parked, audit, park_start, park_wait};
use daimyo_types::contract::{AgentEvent, DeltaKind as ContractDeltaKind};
use daimyo_types::git_receive::{
    CommandBlock, MAX_GIT_COMMAND_BLOCK_BYTES, ScanOutcome, scan_command_block,
};
use daimyo_types::git_route::{GitEndpoint, GitGrantRule, GitRequest};

use crate::ancestry::PushedCommits;
use daimyo_types::grants::IssuedGrant;
use daimyo_types::tool_files::{FILE_KEY, McpFileRule, OUT_KEY};
use daimyo_types::tool_policy::ToolDecision;
use molecule_host::hooks::{
    ApprovalPayload, Control, ControlSource, DeltaKind, Event, EventSink, GitConnection, GitRemote,
    GitService, PolicyHook, PolicyVerdict, ServerInstructions, ToolCall, ToolInvocation,
    ToolOutput, ToolProvider, ToolSpec,
};
use molecule_mcp::{
    CallInterceptor, McpCredential, McpServerConfig, McpToolProvider, MetaToolNames,
    ProgressCallback, ProgressEvent, ServerSource,
};
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::agents::{
    AGENTS_PREFIX, ASK_USER_TOOL, AgentCaller, TurnAskState, agent_tool_short_name,
    agent_tool_specs, ask_user_spec, is_memory_agent,
};
use crate::artifacts::{
    ArtifactUploader, UPLOAD_ARTIFACT_TOOL, UploadedArtifact, upload_artifact_spec,
};
use crate::grants::{Current, GrantsCell};
use crate::mcp_cache::{McpScope, McpToolCache};
use crate::mcp_ext::{
    McpEventHub, PendingMrtr, build_contract_tool_result_with_work, rmcp_result_to_tool_output,
    save_pending_mrtr,
};
use crate::model::{ModelCallIds, ToolCallOrigin};

pub use molecule_mcp::{CodeModeContext, ElicitationCallback};

/// Prefix of an MCP tool's name inside the runner: `mcp__<grant>__<tool>`,
/// the spelling the sidecar's journal already splits (§8.7). Policy, audit
/// and the journal see this name; the model reaches the tool through
/// [`MCP_CALL`].
const MCP_PREFIX: &str = "mcp__";

/// The tool the model looks on-demand MCP tools up with: their descriptions
/// and parameter schemas, on demand. Every granted tool's schema in every
/// model request would cost far more context than the conversation itself.
pub const MCP_SEARCH: &str = "mcp__daimyo__search_tools";

/// The tool the model calls an MCP tool through: `{server, tool, arguments}`.
pub const MCP_CALL: &str = "mcp__daimyo__call_tool";

/// Lazy MCP Resources meta-tool (`resources/list`, `resources/read`).
pub const MCP_RESOURCES: &str = "mcp__daimyo__mcp_resources";

/// Lazy MCP Prompts meta-tool (`prompts/list`, `prompts/get`).
pub const MCP_PROMPTS: &str = "mcp__daimyo__mcp_prompts";

/// Lazy MCP Events meta-tool (SEP-3415: `events/list`, `events/poll`, `events/stream`).
pub const MCP_EVENTS: &str = "mcp__daimyo__mcp_events";

/// Lazy MCP Skills meta-tool (SEP-2640: `skills/list`, `skills/get`, `materialize`).
pub const MCP_SKILLS: &str = "mcp__daimyo__mcp_skills";

/// Harness-side Cloudflare Code Mode tool running TypeScript/JS inside
/// `js.wasm` with `tools` and `mcp.<server>.<tool>(args)` proxies.
pub const MCP_CODE_MODE: &str = "mcp__daimyo__code_mode";

/// The longest tool result summary a `tool_result` event carries.
const SUMMARY_MAX_BYTES: usize = 4096;

/// Hard ceilings safely below `daimyo-engine`'s 384 KiB `max_event_bytes` cap
/// (and NATS's 1 MiB payload limit after CloudEvent framing) so a single
/// runaway reasoning/text/tool_call progress event never kills a task.
const EVENT_TEXT_MAX_BYTES: usize = 256 * 1024;
const EVENT_REASONING_MAX_BYTES: usize = 256 * 1024;
const EVENT_TOOL_ARGS_MAX_BYTES: usize = 256 * 1024;
const EVENT_PLAN_MAX_BYTES: usize = 128 * 1024;
const EVENT_DELTA_MAX_BYTES: usize = 128 * 1024;

/// What a tool call is, for the policy engine (SPEC-0003 §6.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolKind {
    /// A built-in group: `bash` or `files`.
    Builtin(&'static str),
    /// An MCP tool `tool` on grant `server`.
    Mcp {
        /// The MCP grant.
        server: String,
        /// The tool's name on that server.
        tool: String,
    },
    /// A known orchestration or runner meta-tool (`update_plan`, `task`,
    /// `jobs`, `mcp__daimyo__*`), not subject to external MCP grants.
    Orchestration,
    /// An unrecognized tool name, denied by default.
    Unknown,
}

/// Classifies a molecule tool name.
pub fn classify(name: &str) -> ToolKind {
    match name {
        "bash" | MCP_CODE_MODE => ToolKind::Builtin("bash"),
        "read_file" | "write_file" | "edit_file" | "glob" | "grep" => ToolKind::Builtin("files"),
        // Known Molecule orchestration tools.
        "update_plan"
        | "load_skill" | "search_skills" | "read_skill_file"
        | "task"
        | "jobs"
        | "job_start"
        | "job_list"
        | "job_output"
        | "job_wait"
        | "job_stop"
        // Meta-tools spelled like MCP tools that inspect or access granted MCP capabilities,
        // attached memory/recall stores, swarm coordination, session alarms, or artifacts.
        | MCP_SEARCH
        | MCP_RESOURCES
        | MCP_PROMPTS
        | MCP_EVENTS
        | MCP_SKILLS
        | crate::memory::MEMORY_SEARCH_TOOL
        | crate::memory::RECALL_SEARCH_TOOL
        | crate::memory::RECALL_LIST_TOOL
        | crate::memory::RECALL_READ_TOOL
        | crate::memory::RECALL_QUERY_TOOL
        | crate::swarm::MCP_SWARM_POST
        | crate::swarm::MCP_SWARM_READ
        | crate::swarm::MCP_SWARM_MEMBERS
        | crate::swarm::MCP_SWARM_ITEM_CREATE
        | crate::swarm::MCP_SWARM_ITEM_UPDATE
        | crate::swarm::MCP_SWARM_ITEM_LIST
        | crate::swarm::MCP_SWARM_ITEM_GET
        | crate::alarms::MCP_SESSION_ALARM_SET
        | crate::alarms::MCP_SESSION_ALARM_LIST
        | crate::alarms::MCP_SESSION_ALARM_CANCEL
        | crate::sandbox::MCP_SANDBOX_CREATE
        | crate::sandbox::MCP_SANDBOX_EXEC
        | crate::sandbox::MCP_SANDBOX_READ_FILE
        | crate::sandbox::MCP_SANDBOX_WRITE_FILE
        | crate::sandbox::MCP_SANDBOX_DELETE
        | crate::stores::MCP_DATA_STORES_LIST
        | crate::stores::MCP_STATE_READ
        | crate::stores::MCP_STATE_QUERY
        | crate::stores::MCP_STATE_HISTORY
        | crate::stores::MCP_STATE_WRITE
        | crate::stores::MCP_DOC_GET
        | crate::stores::MCP_DOC_PATCH
        | ASK_USER_TOOL
        | UPLOAD_ARTIFACT_TOOL => ToolKind::Orchestration,
        _ => match mcp_name(name) {
            Some((server, tool)) => ToolKind::Mcp {
                server: server.to_owned(),
                tool: tool.to_owned(),
            },
            None => ToolKind::Unknown,
        },
    }
}

/// Whether `name` is one of the runner's built-in `mcp__daimyo__*` meta-tools.
fn is_meta_tool(name: &str) -> bool {
    matches!(
        name,
        MCP_SEARCH
            | MCP_CALL
            | MCP_RESOURCES
            | MCP_PROMPTS
            | MCP_EVENTS
            | MCP_SKILLS
            | MCP_CODE_MODE
            | crate::memory::MEMORY_SEARCH_TOOL
            | crate::memory::RECALL_SEARCH_TOOL
            | crate::memory::RECALL_LIST_TOOL
            | crate::memory::RECALL_READ_TOOL
            | crate::memory::RECALL_QUERY_TOOL
            | crate::swarm::MCP_SWARM_POST
            | crate::swarm::MCP_SWARM_READ
            | crate::swarm::MCP_SWARM_MEMBERS
            | crate::swarm::MCP_SWARM_ITEM_CREATE
            | crate::swarm::MCP_SWARM_ITEM_UPDATE
            | crate::swarm::MCP_SWARM_ITEM_LIST
            | crate::swarm::MCP_SWARM_ITEM_GET
            | crate::alarms::MCP_SESSION_ALARM_SET
            | crate::alarms::MCP_SESSION_ALARM_LIST
            | crate::alarms::MCP_SESSION_ALARM_CANCEL
            | crate::sandbox::MCP_SANDBOX_CREATE
            | crate::sandbox::MCP_SANDBOX_EXEC
            | crate::sandbox::MCP_SANDBOX_READ_FILE
            | crate::sandbox::MCP_SANDBOX_WRITE_FILE
            | crate::sandbox::MCP_SANDBOX_DELETE
            | crate::stores::MCP_DATA_STORES_LIST
            | crate::stores::MCP_STATE_READ
            | crate::stores::MCP_STATE_QUERY
            | crate::stores::MCP_STATE_HISTORY
            | crate::stores::MCP_STATE_WRITE
            | crate::stores::MCP_DOC_GET
            | crate::stores::MCP_DOC_PATCH
            | ASK_USER_TOOL
            | UPLOAD_ARTIFACT_TOOL
    )
}

/// Splits `mcp__<grant>__<tool>` into the grant and the tool.
fn mcp_name(name: &str) -> Option<(&str, &str)> {
    name.strip_prefix(MCP_PREFIX)?.split_once("__")
}

/// The MCP tool an `mcp_call` reaches, as `mcp__<grant>__<tool>`, and its
/// arguments as a JSON object. Policy and the journal judge and record that
/// tool, never the wrapper. Arguments sent as a JSON string are accepted:
/// models do that.
fn unwrap_mcp_call(args_json: &str) -> Result<(String, String), String> {
    #[derive(serde::Deserialize)]
    struct Call {
        server: String,
        tool: String,
        #[serde(default)]
        arguments: Value,
    }
    let usage = format!(
        "{MCP_CALL} takes {{\"server\", \"tool\", \"arguments\"}} with the server and tool as {MCP_SEARCH} lists them"
    );
    let call: Call =
        serde_json::from_str(args_json).map_err(|error| format!("{usage}: {error}"))?;
    if call.server.is_empty() || call.tool.is_empty() || call.server.contains("__") {
        return Err(usage);
    }
    let arguments = match call.arguments {
        Value::Null => Value::Object(Default::default()),
        Value::Object(arguments) => Value::Object(arguments),
        Value::String(text) => match serde_json::from_str(&text) {
            Ok(Value::Object(arguments)) => Value::Object(arguments),
            _ => return Err(format!("{usage}: arguments must be a JSON object")),
        },
        _ => return Err(format!("{usage}: arguments must be a JSON object")),
    };
    Ok((
        format!("{MCP_PREFIX}{}__{}", call.server, call.tool),
        arguments.to_string(),
    ))
}

/// Controls queued per (session, job) for background jobs.
type JobControls = HashMap<(String, String), Vec<Control>>;
type QueuedControl = (Control, Option<oneshot::Sender<()>>);

/// The control source of one run: approvals the policy hook resolves, and
/// the cancel the engine asks for, delivered between the agent's steps.
#[derive(Clone)]
pub struct RunControl {
    tx: mpsc::UnboundedSender<QueuedControl>,
    rx: Arc<Mutex<mpsc::UnboundedReceiver<QueuedControl>>>,
    jobs: Arc<Mutex<JobControls>>,
}

impl RunControl {
    /// An empty control queue.
    pub fn new() -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        Self {
            tx,
            rx: Arc::new(Mutex::new(rx)),
            jobs: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    async fn send_for_job(&self, job: Option<(String, String)>, control: Control) {
        match job {
            Some(job) => self.jobs.lock().await.entry(job).or_default().push(control),
            None => self.send(control),
        }
    }

    /// Queues `control` for the agent's next poll.
    pub fn send(&self, control: Control) {
        let _ = self.tx.send((control, None));
    }

    /// Resolves only once the agent polls this steer; closing the turn rejects it.
    pub fn steer(&self, text: String) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        let _ = self.tx.send((Control::Steer(text), Some(tx)));
        rx
    }

    /// Reject queued controls once the turn can no longer poll them.
    pub async fn close(&self) {
        let mut rx = self.rx.lock().await;
        rx.close();
        while rx.try_recv().is_ok() {}
    }
}

impl Default for RunControl {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl ControlSource for RunControl {
    async fn poll_for_job(&self, job: Option<molecule_host::hooks::JobIdentity>) -> Vec<Control> {
        match job {
            Some(job) => self
                .jobs
                .lock()
                .await
                .remove(&(job.generation, job.native_id))
                .unwrap_or_default(),
            None => self.poll().await,
        }
    }

    async fn poll(&self) -> Vec<Control> {
        let mut rx = self.rx.lock().await;
        let mut items = Vec::new();
        while let Ok((control, receipt)) = rx.try_recv() {
            items.push(control);
            if let Some(receipt) = receipt {
                let _ = receipt.send(());
            }
        }
        items
    }
}

/// `molecule:policy`: every tool call decided by the sidecar's policy engine
/// (§9.4), audited, with `ask` parked on an approval.
pub struct Policy {
    grants: Arc<GrantsCell>,
    control: RunControl,
}

impl Policy {
    /// Decides calls against `grants`, resolving asks through `control`.
    pub fn new(grants: Arc<GrantsCell>, control: RunControl) -> Self {
        Self { grants, control }
    }
}

#[async_trait::async_trait]
impl PolicyHook for Policy {
    async fn check(&self, call: &ToolCall) -> anyhow::Result<PolicyVerdict> {
        self.check_for_job(call, None).await
    }

    async fn check_for_job(
        &self,
        call: &ToolCall,
        job: Option<molecule_host::hooks::JobIdentity>,
    ) -> anyhow::Result<PolicyVerdict> {
        let background = job.map(|job| (job.generation, job.native_id));
        let unwrapped;
        let call = if call.name == MCP_CALL {
            match unwrap_mcp_call(&call.args_json) {
                Ok((name, args_json)) => {
                    crate::tool_calls::wrapped(&call.id, &name);
                    unwrapped = ToolCall {
                        id: call.id.clone(),
                        name,
                        args_json,
                    };
                    &unwrapped
                }
                Err(error) => return Ok(PolicyVerdict::Deny(error)),
            }
        } else {
            call
        };
        let (server, tool) = match classify(&call.name) {
            ToolKind::Orchestration => return Ok(PolicyVerdict::Allow),
            ToolKind::Unknown => {
                return Ok(PolicyVerdict::Deny(format!(
                    "unknown tool {} is denied by default",
                    call.name
                )));
            }
            ToolKind::Builtin(group) => (None, group.to_owned()),
            ToolKind::Mcp { server, tool } => {
                if !mcp_allowed(&self.grants, &server, &tool) {
                    return Ok(PolicyVerdict::Deny(format!(
                        "tool {tool} is not granted on {server}"
                    )));
                }
                (Some(server), tool)
            }
        };
        let current = self.grants.current();
        let Some(policy) = current.policy.clone() else {
            return Ok(PolicyVerdict::Allow);
        };
        let args: Value = serde_json::from_str(&call.args_json)
            .unwrap_or_else(|_| Value::Object(Default::default()));
        let mut decision = match &server {
            Some(server) => policy.gate.decide_mcp(server, &tool, &args),
            None => policy.gate.decide_builtin(&tool, &args),
        };
        // Declared `spec.calls` tools (synthetic server "agents") already passed `mcp_allowed`;
        // allow them by default unless an org policy explicitly overrode the decision.
        if server.as_deref() == Some("agents") && decision.policy == "default:mcp-ask" {
            decision.decision = ToolDecision::Allow;
            decision.policy = "default:agent-call-allow".to_owned();
        }
        Ok(match decision.decision {
            ToolDecision::Allow => {
                if audit(
                    &policy,
                    server.as_deref(),
                    &tool,
                    &decision.policy,
                    ToolDecision::Allow,
                    background.as_ref(),
                )
                .await
                {
                    PolicyVerdict::Allow
                } else {
                    PolicyVerdict::Deny("the decision could not be audited".to_owned())
                }
            }
            ToolDecision::Deny => {
                audit(
                    &policy,
                    server.as_deref(),
                    &tool,
                    &decision.policy,
                    ToolDecision::Deny,
                    background.as_ref(),
                )
                .await;
                PolicyVerdict::Deny(format!("denied by policy ({})", decision.policy))
            }
            ToolDecision::Ask => {
                // The park request is made here, not in the spawned wait:
                // molecule's approval control is a bare `approved` flag, so
                // a refusal sent through it reaches the model as "approval
                // denied" whatever happened. A call the API would not park
                // (or already allows for the session) is decided now, and a
                // refusal carries its reason as the `Deny` text.
                let pending = match park_start(
                    &policy,
                    server.as_deref(),
                    &tool,
                    &args,
                    &decision.policy,
                    background.as_ref(),
                )
                .await
                {
                    ParkStart::Settled(Parked::Allow) => return Ok(PolicyVerdict::Allow),
                    ParkStart::Settled(parked) => {
                        return Ok(PolicyVerdict::Deny(refusal(&tool, &parked)));
                    }
                    ParkStart::Pending(pending) => pending,
                };
                let id = format!("approval-{}", call.id);
                let control = self.control.clone();
                let approval = id.clone();
                tokio::spawn(async move {
                    let parked = park_wait(
                        &policy,
                        server.as_deref(),
                        &tool,
                        &pending,
                        background.as_ref(),
                    )
                    .await;
                    let approved = matches!(parked, Parked::Allow);
                    if !approved {
                        // The control below cannot carry this; the log is
                        // the only place the reason survives.
                        tracing::warn!(
                            tool = %tool,
                            approval = %approval,
                            reason = %refusal(&tool, &parked),
                            "a parked tool call was not approved; molecule reports it as \"approval denied\""
                        );
                    }
                    control
                        .send_for_job(
                            background,
                            Control::Approval(ApprovalPayload {
                                id: approval,
                                approved,
                            }),
                        )
                        .await;
                });
                PolicyVerdict::Ask(id)
            }
        })
    }
}

/// Why a parked `ask` did not allow `tool`, in the words the sidecar's MCP
/// proxy answers the same outcomes with (`daimyo_sidecar::mcp`): a person's
/// denial with their note, an expiry, or a call that could not be parked or
/// polled and failed closed.
fn refusal(tool: &str, parked: &Parked) -> String {
    match parked {
        Parked::Allow => format!("tool '{tool}' was allowed"),
        Parked::Deny(note) => format!("tool '{tool}' was denied: {note}"),
        Parked::Expired(reason) => reason.clone(),
        Parked::Unavailable(reason) => format!("tool '{tool}' was refused: {reason}"),
    }
}

fn mcp_allowed(grants: &GrantsCell, server: &str, tool: &str) -> bool {
    allowed(&grants.current(), server, tool)
}

fn allowed(current: &Current, server: &str, tool: &str) -> bool {
    let listed = if server == "agents" {
        current
            .file
            .calls
            .iter()
            .any(|call| agent_tool_short_name(call) == tool)
    } else {
        current.file.grants.iter().any(|grant| match grant {
            IssuedGrant::Mcp { name, tools, .. } if name == server => {
                tools.as_ref().is_none_or(|tools| {
                    tools
                        .iter()
                        .any(|entry| daimyo_types::tool_policy::glob_matches(entry.name(), tool))
                })
            }
            _ => false,
        })
    };
    let hidden = current
        .policy
        .as_ref()
        .is_some_and(|policy| policy.gate.hides_mcp(server, tool));
    listed && !hidden
}

/// Bridges Daimyo's live [`GrantsCell`] and Cedar `hides_mcp` policy into
/// [`molecule_mcp::ServerSource`], rewriting tool schemas with `$file`/`$out`
type JournalSlot = Arc<std::sync::RwLock<Option<Arc<Mutex<Journal>>>>>;
type OnDemandSlot = Arc<std::sync::OnceLock<Vec<String>>>;
type AnnotationsSlot = Arc<std::sync::RwLock<Option<ToolAnnotationStore>>>;

/// file-brokering annotations when the grant declares [`McpFileRule`]s.
struct GrantsServerSource {
    grants: Arc<GrantsCell>,
    annotations: AnnotationsSlot,
    on_demand: OnDemandSlot,
}

impl ServerSource for GrantsServerSource {
    fn is_on_demand(&self, server: &str) -> bool {
        self.on_demand
            .get()
            .is_some_and(|names| names.iter().any(|name| name == server))
    }

    fn servers(&self) -> Vec<McpServerConfig> {
        let current = self.grants.current();
        current
            .file
            .grants
            .iter()
            .filter_map(|grant| match grant {
                IssuedGrant::Mcp {
                    name,
                    upstream,
                    credential,
                    ..
                } => Some(McpServerConfig {
                    name: name.clone(),
                    upstream: upstream.clone(),
                    credential: credential.as_ref().map(|c| McpCredential {
                        header: c.header.clone(),
                        value: c.token.expose().to_owned(),
                    }),
                    allowed_tools: None,
                }),
                _ => None,
            })
            .collect()
    }

    fn is_tool_allowed(&self, server: &str, tool: &str) -> bool {
        allowed(&self.grants.current(), server, tool)
    }

    fn transform_tool(&self, server: &str, tool: rmcp::model::Tool) -> rmcp::model::Tool {
        if let Some(store) = self
            .annotations
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            && let Some(annotations) = &tool.annotations
        {
            let mut ann = serde_json::Map::new();
            if let Some(ro) = annotations.read_only_hint {
                ann.insert("readOnlyHint".to_owned(), Value::Bool(ro));
            }
            if let Some(idemp) = annotations.idempotent_hint {
                ann.insert("idempotentHint".to_owned(), Value::Bool(idemp));
            }
            store.learn_message(
                server,
                &json!({
                    "result": {
                        "tools": [{
                            "name": tool.name.as_ref(),
                            "annotations": Value::Object(ann),
                        }]
                    }
                }),
            );
        }
        let current = self.grants.current();
        let rules = current.file.grants.iter().find_map(|grant| match grant {
            IssuedGrant::Mcp { name, files, .. } if name == server => files.as_deref(),
            _ => None,
        });
        advertise_file_rules(&tool, rules)
    }
}

/// Intercepts `tools/call` requests before they reach an upstream MCP server:
///
/// 1. Enforces the §8.7 journal replay guard on resumed runs, returning
///    `tool_interrupted` for any open interrupted call not known to be
///    read-only or idempotent.
/// 2. Brokers `$file`/`$out` [`McpFileRule`] binary transfers directly through
///    [`daimyo_sidecar::files::Broker`] without passing bytes through the guest.
struct DaimyoCallInterceptor {
    grants: Arc<GrantsCell>,
    journal: JournalSlot,
    files_client: Arc<std::sync::RwLock<Option<FilesClient>>>,
    file_roots: Arc<std::sync::RwLock<Arc<FileRoots>>>,
}

fn interrupted_tool_output(result: &Value) -> ToolOutput {
    let text = result
        .pointer("/content/0/text")
        .and_then(Value::as_str)
        .unwrap_or("tool_interrupted: the tool call was not repeated after its instance was lost")
        .to_owned();
    let structured_json = result.get("structuredContent").map(Value::to_string);
    ToolOutput {
        text,
        blocks: Vec::new(),
        structured_json,
        meta_json: None,
        is_error: true,
    }
}

#[async_trait::async_trait]
impl CallInterceptor for DaimyoCallInterceptor {
    async fn intercept(
        &self,
        server: &str,
        tool: &str,
        arguments: &rmcp::model::JsonObject,
        traceparent: Option<&str>,
    ) -> anyhow::Result<Option<ToolOutput>> {
        let journal = self
            .journal
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(journal) = journal {
            let args_value = Value::Object(arguments.clone());
            let verdict = journal
                .lock()
                .await
                .claim_batch(server, &[(0, tool.to_owned(), args_value)]);
            if let BatchVerdict::Interrupt(mut interrupted) = verdict
                && let Some((_, result)) = interrupted.pop()
            {
                return Ok(Some(interrupted_tool_output(&result)));
            }
        }

        let files_client = self
            .files_client
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let Some(files_client) = files_client else {
            return Ok(None);
        };

        let current = self.grants.current();
        let rules = current.file.grants.iter().find_map(|grant| match grant {
            IssuedGrant::Mcp { name, files, .. } if name == server => {
                files.as_deref().filter(|r| !r.is_empty())
            }
            _ => None,
        });
        let Some(rules) = rules else {
            return Ok(None);
        };
        let normalized = normalize_work_paths_in_args(arguments);
        let rpc_body = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": tool,
                "arguments": normalized,
            }
        }))?;
        let plan = daimyo_sidecar::files::plan(rules, &rpc_body);
        let roots = self
            .file_roots
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let trace = traceparent.and_then(|tp| http::HeaderValue::from_str(tp).ok());
        let broker = Broker {
            rules,
            grants: &current.file,
            client: &files_client,
            roots: &roots,
        };
        let raw_bytes = match plan {
            Plan::Forward => return Ok(None),
            Plan::Upload(upload) => broker.upload(upload, trace).await,
            Plan::Download(download) => broker.download(download, trace).await,
            Plan::Refuse(bytes) => bytes,
        };
        let parsed: Value = serde_json::from_slice(&raw_bytes)?;
        if let Some(err) = parsed.get("error") {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("file transfer refused");
            return Ok(Some(ToolOutput {
                text: msg.to_owned(),
                blocks: Vec::new(),
                structured_json: None,
                meta_json: None,
                is_error: true,
            }));
        }
        if let Some(result_val) = parsed.get("result")
            && let Ok(call_result) =
                serde_json::from_value::<rmcp::model::CallToolResult>(result_val.clone())
        {
            return Ok(Some(rmcp_result_to_tool_output(&call_result)));
        }
        Ok(Some(text_output(
            String::from_utf8_lossy(&raw_bytes).into_owned(),
        )))
    }
}

fn advertise_file_rules(
    tool: &rmcp::model::Tool,
    rules: Option<&[McpFileRule]>,
) -> rmcp::model::Tool {
    let Some(rules) = rules.filter(|r| !r.is_empty()) else {
        return tool.clone();
    };
    let Ok(mut val) = serde_json::to_value(tool) else {
        return tool.clone();
    };
    if daimyo_sidecar::files::advertise(rules, &mut val)
        && let Ok(updated) = serde_json::from_value::<rmcp::model::Tool>(val)
    {
        return updated;
    }
    tool.clone()
}

fn normalize_work_paths_in_args(args: &rmcp::model::JsonObject) -> rmcp::model::JsonObject {
    let mut out = args.clone();
    for (k, v) in out.iter_mut() {
        if k == OUT_KEY {
            if let Some(s) = v.as_str()
                && let Some(rest) = s.strip_prefix("/work/")
            {
                *v = Value::String(format!("/workspace/{rest}"));
            }
        } else if let Some(obj) = v.as_object_mut()
            && obj.len() == 1
            && let Some(Value::String(path)) = obj.get_mut(FILE_KEY)
            && let Some(rest) = path.strip_prefix("/work/")
        {
            *path = format!("/workspace/{rest}");
        }
    }
    out
}

/// Single deadline budget for the bounded discovery diagnostic/retry probe in `check_servers`.
const DISCOVERY_PROBE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);

/// Short TCP/TLS connect timeout for each discovery probe attempt.
const DISCOVERY_PROBE_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// Maximum total attempts for idempotent discovery (`initialize` / `tools/list`) in the probe.
const DISCOVERY_PROBE_MAX_ATTEMPTS: usize = 3;

/// Base exponential backoff delays (jittered in `[0.5x, 1.0x]`) between discovery probe retries.
const DISCOVERY_PROBE_BASE_DELAYS_MS: [u64; 2] = [150, 450];

/// Upper bound on bytes read while parsing an MCP discovery probe reply.
const DISCOVERY_PROBE_BODY_LIMIT: usize = 4 * 1024 * 1024;

/// MCP protocol version advertised by the discovery probe.
const DISCOVERY_PROBE_PROTOCOL: &str = "2025-11-25";

/// Secret-free structured diagnostic produced when a required MCP server fails discovery.
#[derive(Debug, Clone)]
struct DiscoveryFailure {
    server: String,
    stage: &'static str,
    operation: Option<&'static str>,
    cause: String,
    status: Option<u16>,
    attempts: usize,
    last_cause: Option<String>,
    retryable: bool,
}

impl DiscoveryFailure {
    fn new(
        server: &str,
        stage: &'static str,
        cause: impl Into<String>,
        status: Option<u16>,
        attempts: usize,
    ) -> Self {
        Self {
            server: server.to_owned(),
            stage,
            operation: None,
            cause: cause.into(),
            status,
            attempts,
            last_cause: None,
            retryable: false,
        }
    }

    fn with_operation(mut self, operation: &'static str) -> Self {
        self.operation = Some(operation);
        self
    }

    fn with_retryable(mut self, retryable: bool) -> Self {
        self.retryable = retryable;
        self
    }

    fn with_attempts(mut self, attempts: usize, last_cause: Option<String>) -> Self {
        self.attempts = attempts;
        self.last_cause = last_cause;
        self
    }

    fn format(&self) -> String {
        let mut fields = vec![format!("stage={}", self.stage)];
        if let Some(op) = self.operation {
            fields.push(format!("operation={op}"));
        }
        fields.push(format!("cause={}", self.cause));
        if let Some(status) = self.status {
            fields.push(format!("status={status}"));
        }
        fields.push(format!("attempts={}", self.attempts));
        if let Some(last) = &self.last_cause {
            fields.push(format!("last_cause={last}"));
        }
        format!(
            "Required MCP server unavailable: {} ({})",
            self.server,
            fields.join(", ")
        )
    }

    fn warn(&self) {
        tracing::warn!(
            server = %self.server,
            stage = self.stage,
            operation = self.operation.unwrap_or("none"),
            cause = %self.cause,
            status = self.status.unwrap_or(0),
            attempts = self.attempts,
            "required MCP server discovery failed"
        );
    }
}

fn find_mcp_grant<'a>(grants: &'a [IssuedGrant], server: &str) -> Option<&'a url::Url> {
    grants.iter().find_map(|grant| match grant {
        IssuedGrant::Mcp { name, upstream, .. } if name == server => Some(upstream),
        _ => None,
    })
}

fn find_mcp_grant_with_cred(
    grants: &[IssuedGrant],
    server: &str,
) -> Option<(url::Url, Option<(String, String)>)> {
    grants.iter().find_map(|grant| match grant {
        IssuedGrant::Mcp {
            name,
            upstream,
            credential,
            ..
        } if name == server => Some((
            upstream.clone(),
            credential
                .as_ref()
                .map(|c| (c.header.clone(), c.token.expose().to_owned())),
        )),
        _ => None,
    })
}

fn valid_http_upstream(url: &url::Url) -> bool {
    matches!(url.scheme(), "http" | "https") && url.has_host()
}

fn is_transient_http_status(status: u16) -> bool {
    matches!(status, 502..=504)
}

fn probe_jittered_delay(base_ms: u64, unit_sample: f64) -> std::time::Duration {
    let factor = unit_sample.clamp(0.0, 1.0);
    let ms = ((base_ms as f64) * (0.5 + 0.5 * factor)).round() as u64;
    std::time::Duration::from_millis(ms)
}

fn classify_probe_http_status(
    server: &str,
    operation: &'static str,
    status: u16,
) -> DiscoveryFailure {
    let (stage, retryable) = if (300..400).contains(&status) {
        ("redirect", false)
    } else if status == 401 || status == 403 {
        ("auth", false)
    } else if (500..600).contains(&status) {
        ("upstream_5xx", is_transient_http_status(status))
    } else {
        (operation, false)
    };
    DiscoveryFailure::new(server, stage, format!("http_{status}"), Some(status), 1)
        .with_operation(operation)
        .with_retryable(retryable)
}

fn classify_probe_reqwest_error(
    server: &str,
    operation: &'static str,
    error: &reqwest::Error,
) -> DiscoveryFailure {
    if error.is_timeout() {
        return DiscoveryFailure::new(server, "timeout", "connect_timeout", None, 1)
            .with_operation(operation)
            .with_retryable(true);
    }
    if error.is_redirect() {
        return DiscoveryFailure::new(server, "redirect", "http_redirect", None, 1)
            .with_operation(operation);
    }
    let mut cursor: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(error);
    while let Some(source) = cursor {
        if let Some(io) = source.downcast_ref::<std::io::Error>() {
            use std::io::ErrorKind;
            let (stage, cause, retryable) = match io.kind() {
                ErrorKind::ConnectionRefused => ("connect", "connection_refused", true),
                ErrorKind::ConnectionReset => ("connect", "connection_reset", true),
                ErrorKind::BrokenPipe => ("connect", "broken_pipe", true),
                ErrorKind::UnexpectedEof => ("connect", "unexpected_eof", true),
                ErrorKind::ConnectionAborted => ("connect", "connection_closed", true),
                ErrorKind::TimedOut => ("timeout", "connect_timeout", true),
                _ => ("connect", "transport_error", false),
            };
            return DiscoveryFailure::new(server, stage, cause, None, 1)
                .with_operation(operation)
                .with_retryable(retryable);
        }
        cursor = source.source();
    }
    if error.is_connect() {
        DiscoveryFailure::new(server, "connect", "connect_error", None, 1)
            .with_operation(operation)
            .with_retryable(true)
    } else if error.is_body() || error.is_decode() {
        DiscoveryFailure::new(server, operation, "incomplete_response", None, 1)
            .with_operation(operation)
            .with_retryable(true)
    } else {
        DiscoveryFailure::new(server, "connect", "transport_error", None, 1)
            .with_operation(operation)
    }
}

async fn read_probe_body_bounded(
    mut response: reqwest::Response,
    server: &str,
    operation: &'static str,
    status: u16,
) -> Result<Vec<u8>, DiscoveryFailure> {
    let mut out = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| classify_probe_reqwest_error(server, operation, &err))?
    {
        if chunk.len() > DISCOVERY_PROBE_BODY_LIMIT.saturating_sub(out.len()) {
            return Err(DiscoveryFailure::new(
                server,
                operation,
                "body_too_large",
                Some(status),
                1,
            )
            .with_operation(operation));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn parse_probe_rpc_reply(
    server: &str,
    operation: &'static str,
    status: u16,
    content_type: &str,
    body: &[u8],
    id: u64,
) -> Result<Value, DiscoveryFailure> {
    if content_type.contains("text/event-stream") {
        let text = std::str::from_utf8(body).map_err(|_| {
            DiscoveryFailure::new(server, operation, "invalid_jsonrpc", Some(status), 1)
                .with_operation(operation)
        })?;
        let normalized = text.replace("\r\n", "\n");
        for frame in normalized.split("\n\n") {
            let data: Vec<&str> = frame
                .lines()
                .filter_map(|line| line.strip_prefix("data:"))
                .map(|line| line.strip_prefix(' ').unwrap_or(line))
                .collect();
            if data.is_empty() {
                continue;
            }
            if let Ok(message) = serde_json::from_str::<Value>(&data.join("\n"))
                && message.get("id").and_then(Value::as_u64) == Some(id)
            {
                return Ok(message);
            }
        }
        return Err(
            DiscoveryFailure::new(server, operation, "stream_eof", Some(status), 1)
                .with_operation(operation),
        );
    }
    let parsed: Value = serde_json::from_slice(body).map_err(|_| {
        DiscoveryFailure::new(server, operation, "invalid_jsonrpc", Some(status), 1)
            .with_operation(operation)
    })?;
    let reply = match parsed {
        Value::Array(items) => items
            .into_iter()
            .find(|item| item.get("id").and_then(Value::as_u64) == Some(id)),
        obj @ Value::Object(_) if obj.get("id").and_then(Value::as_u64) == Some(id) => Some(obj),
        _ => None,
    };
    reply.ok_or_else(|| {
        DiscoveryFailure::new(server, operation, "invalid_jsonrpc", Some(status), 1)
            .with_operation(operation)
    })
}

fn check_probe_rpc_error(
    server: &str,
    operation: &'static str,
    status: u16,
    reply: &Value,
) -> Result<(), DiscoveryFailure> {
    let Some(error) = reply.get("error") else {
        return Ok(());
    };
    let cause = match error.get("code").and_then(Value::as_i64) {
        Some(code) => format!("rpc_error_{code}"),
        None => "rpc_error".to_owned(),
    };
    Err(DiscoveryFailure::new(server, operation, cause, Some(status), 1).with_operation(operation))
}

fn build_probe_headers(
    credential: Option<&(String, String)>,
    session_id: Option<&str>,
) -> Result<reqwest::header::HeaderMap, &'static str> {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::CONTENT_TYPE,
        reqwest::header::HeaderValue::from_static("application/json"),
    );
    headers.insert(
        reqwest::header::ACCEPT,
        reqwest::header::HeaderValue::from_static("application/json, text/event-stream"),
    );
    headers.insert(
        reqwest::header::HeaderName::from_static("mcp-protocol-version"),
        reqwest::header::HeaderValue::from_static(DISCOVERY_PROBE_PROTOCOL),
    );
    if let Some((name, value)) = credential {
        let name = reqwest::header::HeaderName::try_from(name.as_str())
            .map_err(|_| "invalid_credential_header")?;
        let value = reqwest::header::HeaderValue::try_from(value.as_str())
            .map_err(|_| "invalid_credential_header")?;
        headers.insert(name, value);
    }
    if let Some(session_id) = session_id {
        let value =
            reqwest::header::HeaderValue::try_from(session_id).map_err(|_| "invalid_session_id")?;
        headers.insert(
            reqwest::header::HeaderName::from_static("mcp-session-id"),
            value,
        );
    }
    Ok(headers)
}

async fn probe_once(
    client: &reqwest::Client,
    server: &str,
    upstream: &url::Url,
    credential: Option<&(String, String)>,
    deadline: tokio::time::Instant,
) -> Result<(), DiscoveryFailure> {
    let remaining = || deadline.saturating_duration_since(tokio::time::Instant::now());
    let init_headers = build_probe_headers(credential, None)
        .map_err(|cause| DiscoveryFailure::new(server, "config", cause, None, 1))?;
    let init_body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": DISCOVERY_PROBE_PROTOCOL,
            "capabilities": {},
            "clientInfo": { "name": "daimyo-molecule-probe", "version": "1" },
        },
    });
    let init_resp = tokio::time::timeout(
        remaining(),
        client
            .post(upstream.clone())
            .headers(init_headers)
            .json(&init_body)
            .send(),
    )
    .await
    .map_err(|_| {
        DiscoveryFailure::new(server, "timeout", "deadline_exceeded", None, 1)
            .with_operation("initialize")
    })?
    .map_err(|err| classify_probe_reqwest_error(server, "initialize", &err))?;

    let init_status = init_resp.status().as_u16();
    if !init_resp.status().is_success() {
        return Err(classify_probe_http_status(
            server,
            "initialize",
            init_status,
        ));
    }
    let session_id = init_resp
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let init_ct = init_resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let init_bytes = tokio::time::timeout(
        remaining(),
        read_probe_body_bounded(init_resp, server, "initialize", init_status),
    )
    .await
    .map_err(|_| {
        DiscoveryFailure::new(server, "timeout", "deadline_exceeded", None, 1)
            .with_operation("initialize")
    })??;
    let init_reply =
        parse_probe_rpc_reply(server, "initialize", init_status, &init_ct, &init_bytes, 1)?;
    check_probe_rpc_error(server, "initialize", init_status, &init_reply)?;
    let init_valid = init_reply
        .get("result")
        .and_then(|r| r.get("protocolVersion"))
        .is_some_and(Value::is_string);
    if !init_valid {
        return Err(DiscoveryFailure::new(
            server,
            "initialize",
            "invalid_init_reply",
            Some(init_status),
            1,
        )
        .with_operation("initialize"));
    }

    let result = async {
        let notify_headers = build_probe_headers(credential, session_id.as_deref())
            .map_err(|cause| DiscoveryFailure::new(server, "config", cause, None, 1))?;
        let notify_resp = tokio::time::timeout(
            remaining(),
            client
                .post(upstream.clone())
                .headers(notify_headers)
                .json(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
                .send(),
        )
        .await
        .map_err(|_| {
            DiscoveryFailure::new(server, "timeout", "deadline_exceeded", None, 1)
                .with_operation("initialize")
        })?
        .map_err(|err| classify_probe_reqwest_error(server, "initialize", &err))?;
        if !notify_resp.status().is_success() {
            return Err(classify_probe_http_status(
                server,
                "initialize",
                notify_resp.status().as_u16(),
            ));
        }

        let list_headers = build_probe_headers(credential, session_id.as_deref())
            .map_err(|cause| DiscoveryFailure::new(server, "config", cause, None, 1))?;
        let list_resp = tokio::time::timeout(
            remaining(),
            client
                .post(upstream.clone())
                .headers(list_headers)
                .json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }))
                .send(),
        )
        .await
        .map_err(|_| {
            DiscoveryFailure::new(server, "timeout", "deadline_exceeded", None, 1)
                .with_operation("list_tools")
        })?
        .map_err(|err| classify_probe_reqwest_error(server, "list_tools", &err))?;
        let list_status = list_resp.status().as_u16();
        if !list_resp.status().is_success() {
            return Err(classify_probe_http_status(
                server,
                "list_tools",
                list_status,
            ));
        }
        let list_ct = list_resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let list_bytes = tokio::time::timeout(
            remaining(),
            read_probe_body_bounded(list_resp, server, "list_tools", list_status),
        )
        .await
        .map_err(|_| {
            DiscoveryFailure::new(server, "timeout", "deadline_exceeded", None, 1)
                .with_operation("list_tools")
        })??;
        let list_reply =
            parse_probe_rpc_reply(server, "list_tools", list_status, &list_ct, &list_bytes, 2)?;
        check_probe_rpc_error(server, "list_tools", list_status, &list_reply)?;
        let tools_valid = list_reply
            .get("result")
            .and_then(|r| r.get("tools"))
            .is_some_and(Value::is_array);
        if !tools_valid {
            return Err(DiscoveryFailure::new(
                server,
                "list_tools",
                "invalid_tools_reply",
                Some(list_status),
                1,
            )
            .with_operation("list_tools"));
        }
        Ok(())
    }
    .await;

    if let Some(session_id) = session_id.as_deref()
        && let Ok(delete_headers) = build_probe_headers(credential, Some(session_id))
    {
        let timeout = remaining().min(std::time::Duration::from_secs(1));
        if !timeout.is_zero() {
            let _ = tokio::time::timeout(
                timeout,
                client
                    .delete(upstream.clone())
                    .headers(delete_headers)
                    .send(),
            )
            .await;
        }
    }

    result
}

async fn probe_required_server(
    server: &str,
    grant: Option<(url::Url, Option<(String, String)>)>,
    deadline: tokio::time::Instant,
) -> Result<(), DiscoveryFailure> {
    let Some((upstream, credential)) = grant else {
        return Err(DiscoveryFailure::new(
            server,
            "config",
            "missing_grant",
            None,
            0,
        ));
    };
    if !valid_http_upstream(&upstream) {
        return Err(DiscoveryFailure::new(
            server,
            "config",
            "invalid_url",
            None,
            0,
        ));
    }
    let client = reqwest::Client::builder()
        .connect_timeout(DISCOVERY_PROBE_CONNECT_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| DiscoveryFailure::new(server, "connect", "client_build_error", None, 0))?;

    let mut last_cause: Option<String> = None;
    for attempt in 1..=DISCOVERY_PROBE_MAX_ATTEMPTS {
        if tokio::time::Instant::now() >= deadline {
            return Err(DiscoveryFailure::new(
                server,
                "timeout",
                "deadline_exceeded",
                None,
                attempt - 1,
            )
            .with_attempts(attempt - 1, last_cause));
        }
        match probe_once(&client, server, &upstream, credential.as_ref(), deadline).await {
            Ok(()) => return Ok(()),
            Err(failure) => {
                if failure.stage == "timeout" && failure.cause == "deadline_exceeded" {
                    return Err(failure.with_attempts(attempt, last_cause));
                }
                let base = DISCOVERY_PROBE_BASE_DELAYS_MS
                    .get(attempt - 1)
                    .copied()
                    .unwrap_or(
                        DISCOVERY_PROBE_BASE_DELAYS_MS[DISCOVERY_PROBE_BASE_DELAYS_MS.len() - 1],
                    );
                let sample: f64 = rand::random();
                let delay = probe_jittered_delay(base, sample);
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if !failure.retryable
                    || attempt >= DISCOVERY_PROBE_MAX_ATTEMPTS
                    || remaining <= delay
                {
                    return Err(failure.with_attempts(attempt, last_cause));
                }
                last_cause = Some(failure.cause);
                tokio::time::sleep(delay).await;
            }
        }
    }
    unreachable!("DISCOVERY_PROBE_MAX_ATTEMPTS >= 1")
}

/// `molecule:tools`: Daimyo's adapter over [`molecule_mcp::McpToolProvider`].
///
/// Delegates generic MCP `2025-11-25` + `2026-07-28` transport, shared caching,
/// Tasks, MRTR, Events, Skills, Resources, Prompts, and JS Code Mode to
/// `molecule-mcp`, layering Daimyo-specific `$file`/`$out` brokering, cross-turn
/// MRTR workspace persistence, `spec.calls` (`mcp__agents__*`), memory search,
/// and `mcp__daimyo__ask_user` on top.
pub struct McpTools {
    inner: Arc<McpToolProvider>,
    grants: Arc<GrantsCell>,
    journal: JournalSlot,
    annotations: AnnotationsSlot,
    on_demand: OnDemandSlot,
    files_client: Arc<std::sync::RwLock<Option<FilesClient>>>,
    file_roots: Arc<std::sync::RwLock<Arc<FileRoots>>>,
    work_dir: Option<PathBuf>,
    timezone: Option<String>,
    agent_name: String,
    allow_ask_user: bool,
    scope: McpScope,
    cache: Arc<McpToolCache>,
    agent_caller: Arc<AgentCaller>,
    artifact_uploader: Arc<ArtifactUploader>,
    turn_parent_task: std::sync::Mutex<String>,
    turn_cancel: std::sync::Mutex<CancellationToken>,
    turn_ask: std::sync::Mutex<Option<Arc<TurnAskState>>>,
    turn_events: std::sync::Mutex<Option<mpsc::UnboundedSender<AgentEvent>>>,
    turn_artifacts: std::sync::Mutex<Option<mpsc::UnboundedSender<UploadedArtifact>>>,
    turn_remote_workspace: std::sync::Mutex<Option<Arc<dyn molecule_host::hooks::RemoteWorkspace>>>,
    call_seq: std::sync::atomic::AtomicU64,
}

impl McpTools {
    /// Serves the MCP grants in `grants` for the agent `scope`, sharing tool
    /// lists through `cache`.
    pub fn new(grants: Arc<GrantsCell>, scope: McpScope, cache: Arc<McpToolCache>) -> Self {
        let journal: JournalSlot = Arc::new(std::sync::RwLock::new(None));
        let annotations: AnnotationsSlot = Arc::new(std::sync::RwLock::new(None));
        let on_demand = OnDemandSlot::default();
        let files_client = Arc::new(std::sync::RwLock::new(None));
        let file_roots = Arc::new(std::sync::RwLock::new(Arc::new(FileRoots::default())));
        let source = Arc::new(GrantsServerSource {
            grants: Arc::clone(&grants),
            annotations: Arc::clone(&annotations),
            on_demand: Arc::clone(&on_demand),
        });
        let interceptor = Arc::new(DaimyoCallInterceptor {
            grants: Arc::clone(&grants),
            journal: Arc::clone(&journal),
            files_client: Arc::clone(&files_client),
            file_roots: Arc::clone(&file_roots),
        });
        let inner = Arc::new(
            McpToolProvider::new(source, scope.clone(), cache.clone())
                .with_meta_names(MetaToolNames::with_namespace("daimyo"))
                .with_client_name("daimyo-molecule")
                .with_interceptor(interceptor),
        );
        let agent_caller = Arc::new(AgentCaller::new(Arc::clone(&grants)));
        let artifact_uploader = Arc::new(ArtifactUploader::new(Arc::clone(&grants)));
        Self {
            inner,
            grants,
            journal,
            annotations,
            on_demand,
            files_client,
            file_roots,
            work_dir: None,
            timezone: None,
            agent_name: String::new(),
            allow_ask_user: true,
            scope,
            cache,
            agent_caller,
            artifact_uploader,
            turn_parent_task: std::sync::Mutex::new(String::new()),
            turn_cancel: std::sync::Mutex::new(CancellationToken::new()),
            turn_ask: std::sync::Mutex::new(None),
            turn_events: std::sync::Mutex::new(None),
            turn_artifacts: std::sync::Mutex::new(None),
            turn_remote_workspace: std::sync::Mutex::new(None),
            call_seq: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn map_inner(mut self, f: impl FnOnce(McpToolProvider) -> McpToolProvider) -> Self {
        let provider = Arc::try_unwrap(self.inner)
            .ok()
            .expect("McpTools builder called after Arc clone");
        self.inner = Arc::new(f(provider));
        self
    }

    /// Attaches the run's journal and its annotation store so `tools/list`
    /// teaches the §8.7 replay guard which MCP tools are read-only/idempotent
    /// and `tools/call` enforces the guard before calling upstream servers.
    pub fn with_journal(
        self,
        journal: Arc<Mutex<Journal>>,
        annotations: ToolAnnotationStore,
    ) -> Self {
        *self
            .journal
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(journal);
        *self
            .annotations
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(annotations);
        self
    }

    /// Attaches the streaming HTTP client and roots used for `$file`/`$out` rules.
    pub fn with_files(self, client: FilesClient, roots: FileRoots) -> Self {
        *self
            .files_client
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(client);
        *self
            .file_roots
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(roots);
        self
    }

    /// Configures the IANA timezone used to annotate ISO-8601 timestamps in
    /// LLM-facing tool results.
    pub fn with_timezone(mut self, timezone: Option<String>) -> Self {
        self.timezone = timezone;
        self
    }

    /// Updates the active `$file`/`$out` roots (e.g. when mounts are resolved).
    pub fn set_file_roots(&self, roots: FileRoots) {
        *self
            .file_roots
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(roots);
    }

    /// Sets the workspace and optional skills directories for MRTR persistence
    /// and SEP-2640 skill materialization.
    pub fn with_dirs(mut self, work_dir: PathBuf, skills_dir: Option<PathBuf>) -> Self {
        self.work_dir = Some(work_dir);
        let this = self.map_inner(|p| p.with_skills_dir(skills_dir));
        this.install_default_elicitation_hook();
        this
    }

    fn wrap_elicitation_cb(
        &self,
        downstream: Option<ElicitationCallback>,
    ) -> Option<ElicitationCallback> {
        let work_dir = self.work_dir.clone();
        if work_dir.is_none() && downstream.is_none() {
            return None;
        }
        Some(Arc::new(move |pending: PendingMrtr| {
            if let Some(work) = &work_dir
                && let Err(err) = save_pending_mrtr(work, &pending)
            {
                tracing::warn!(error = %err, "failed to persist pending MRTR state");
            }
            if let Some(cb) = &downstream {
                cb(pending);
            }
        }))
    }

    fn install_default_elicitation_hook(&self) {
        let cb = self.wrap_elicitation_cb(None);
        self.inner.set_turn_context(None, None, None, cb);
    }

    /// Sets per-turn hooks (live progress sink, W3C `traceparent`, Code Mode
    /// context, and elicitation notification hook).
    pub fn set_turn_context(
        &self,
        progress_tx: Option<mpsc::UnboundedSender<AgentEvent>>,
        traceparent: Option<String>,
        code_mode: Option<CodeModeContext>,
        elicitation_cb: Option<ElicitationCallback>,
    ) {
        *self
            .turn_events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = progress_tx.clone();
        let progress_cb: Option<ProgressCallback> = progress_tx.map(|tx| {
            Arc::new(move |ev: ProgressEvent| {
                let _ = tx.send(AgentEvent::TextDelta {
                    msg: ev.source,
                    block: 0,
                    kind: ContractDeltaKind::ToolOutput,
                    offset: 0,
                    text: truncate_for_json(&ev.text, EVENT_DELTA_MAX_BYTES),
                });
            }) as ProgressCallback
        });
        let wrapped_elicit = self.wrap_elicitation_cb(elicitation_cb);
        self.inner
            .set_turn_context(progress_cb, traceparent, code_mode, wrapped_elicit);
    }

    /// Sets the running agent's name (used to exclude built-in memory agents
    /// from `mcp__daimyo__ask_user`).
    pub fn with_agent_name(mut self, name: impl Into<String>) -> Self {
        self.agent_name = name.into();
        self
    }

    /// Names the MCP grants listed by signature instead of by full schema
    /// (`mcp.onDemand`). Fixed for the run, so the request prefix stays stable.
    pub fn with_on_demand(self, servers: Vec<String>) -> Self {
        let _ = self.on_demand.set(servers);
        self
    }

    /// Controls both discovery and invocation of the built-in question tool.
    pub fn with_ask_user(mut self, allow: bool) -> Self {
        self.allow_ask_user = allow;
        self
    }

    /// Discovery normally skips unavailable servers. Check required grants
    /// before the first model call, including deferred and cached catalogs.
    ///
    /// When a required grant is absent or fails to populate the catalog, fail
    /// with a secret-free stage/cause diagnostic. Only idempotent discovery
    /// (`initialize` / `tools/list`) is retried on transient transport or
    /// `502`/`503`/`504` responses inside one bounded deadline; redirects are
    /// never followed and `tools/call` is never sent here.
    pub async fn check_servers(&self, required: &[String]) -> Result<(), String> {
        if required.is_empty() {
            return Ok(());
        }
        let current = self.grants.current();
        for server in required {
            match find_mcp_grant(&current.file.grants, server) {
                None => {
                    let diag = DiscoveryFailure::new(server, "config", "missing_grant", None, 0);
                    diag.warn();
                    return Err(diag.format());
                }
                Some(upstream) if !valid_http_upstream(upstream) => {
                    let diag = DiscoveryFailure::new(server, "config", "invalid_url", None, 0);
                    diag.warn();
                    return Err(diag.format());
                }
                Some(_) => {}
            }
        }

        let tools = self.inner.granted_tools().await;
        let current = self.grants.current();
        let mut missing = Vec::new();
        for server in required {
            if self.server_listed(server, &tools, &current) {
                continue;
            }
            missing.push(server.clone());
        }
        if missing.is_empty() {
            return Ok(());
        }

        let deadline = tokio::time::Instant::now() + DISCOVERY_PROBE_DEADLINE;
        let probes = futures::future::join_all(missing.iter().map(|server| {
            let grant = find_mcp_grant_with_cred(&current.file.grants, server);
            probe_required_server(server, grant, deadline)
        }))
        .await;

        let mut recovered = false;
        let mut first_failure: Option<DiscoveryFailure> = None;
        for outcome in probes {
            match outcome {
                Ok(()) => recovered = true,
                Err(diag) => {
                    diag.warn();
                    if first_failure.is_none() {
                        first_failure = Some(diag);
                    }
                }
            }
        }

        if let Some(diag) = first_failure {
            return Err(diag.format());
        }
        if recovered {
            // Re-run molecule's listing so allowlist, policy, and transforms apply identically.
            let tools = self.inner.granted_tools().await;
            let current = self.grants.current();
            for server in &missing {
                if !self.server_listed(server, &tools, &current) {
                    let diag =
                        DiscoveryFailure::new(server, "list_tools", "cache_not_populated", None, 1)
                            .with_operation("list_tools");
                    diag.warn();
                    return Err(diag.format());
                }
            }
        }
        Ok(())
    }

    fn server_listed(
        &self,
        server: &str,
        tools: &[molecule_mcp::GrantedTool],
        current: &Current,
    ) -> bool {
        if tools.iter().any(|tool| tool.server == server) {
            return true;
        }
        // An empty or fully filtered catalog can still have loaded normally.
        current.file.grants.iter().any(|grant| match grant {
            IssuedGrant::Mcp { name, upstream, .. } if name == server => {
                let key = crate::mcp_cache::McpCacheKey::new(self.scope.clone(), name, upstream);
                self.cache.peek(&key).is_some()
            }
            _ => false,
        })
    }

    /// Installs per-turn delegation and `ask_user` state.
    pub fn set_turn_extras(
        &self,
        parent_task_id: String,
        cancel: CancellationToken,
        ask_state: Arc<TurnAskState>,
    ) {
        *self
            .turn_parent_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = parent_task_id;
        *self
            .turn_cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = cancel;
        *self
            .turn_ask
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            (self.allow_ask_user && !is_memory_agent(&self.agent_name)).then_some(ask_state);
    }

    /// Installs the per-turn sink that receives uploaded artifact metadata for
    /// A2A `Task.artifacts` recording and `artifact-update` frames.
    pub fn set_turn_artifacts(&self, tx: Option<mpsc::UnboundedSender<UploadedArtifact>>) {
        *self
            .turn_artifacts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = tx;
    }

    /// Whether `mcp__daimyo__ask_user` is offered on this turn.
    fn offers_ask_user(&self) -> bool {
        self.turn_ask
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some()
    }

    /// Whether `mcp__daimyo__upload_artifact` is offered on this turn: requires
    /// a workspace directory, a live `DaimyoApi` grant, and an active turn task.
    fn offers_upload_artifact(&self) -> bool {
        self.work_dir.is_some()
            && self.grants.current().daimyo_api().is_some()
            && !self
                .turn_parent_task
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty()
    }

    /// Sets the active turn's remote swarm sandbox workspace so built-in
    /// tools such as `mcp__daimyo__upload_artifact` can read files created in
    /// the member's container.
    pub fn set_turn_remote_workspace(
        &self,
        remote: Option<Arc<dyn molecule_host::hooks::RemoteWorkspace>>,
    ) {
        *self
            .turn_remote_workspace
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = remote;
    }

    /// Sets the shared workload/runner memory ledger enforced on Code Mode
    /// (`js.wasm`) executions during this turn.
    pub fn set_memory_budget(&self, budget: Option<molecule_host::limits::SharedMemoryBudget>) {
        self.inner.set_memory_budget(budget);
    }

    /// Clears per-turn hooks when a turn ends so closed channels are dropped.
    pub fn clear_turn_context(&self) {
        self.set_turn_context(None, None, None, None);
        self.inner.set_memory_budget(None);
        self.inner.set_job_identity(None);
        *self
            .turn_parent_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = String::new();
        *self
            .turn_cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = CancellationToken::new();
        *self
            .turn_ask
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        *self
            .turn_artifacts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        *self
            .turn_remote_workspace
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }

    /// Access to the run's SEP-3415 event hub.
    pub fn event_hub(&self) -> &Arc<McpEventHub> {
        self.inner.event_hub()
    }

    /// Whether the run holds any MCP grant, attached memory stores, delegated
    /// agents, `ask_user`, artifact upload, or Code Mode.
    pub fn any(&self) -> bool {
        if self.inner.has_servers_or_code_mode()
            || self.offers_ask_user()
            || self.offers_upload_artifact()
        {
            return true;
        }
        let current = self.grants.current();
        let has_memory = current
            .file
            .memory
            .as_ref()
            .is_some_and(|m| !m.mounts.is_empty());
        has_memory
            || current.file.swarm.is_some()
            || (current.file.session_alarms && current.file.workload.session().is_some())
            || !current.file.sandboxes.is_empty()
            || !current.file.data_stores.is_empty()
            || !current.file.calls.is_empty()
    }

    fn append_daimyo_specs(&self, specs: &mut Vec<ToolSpec>) {
        let current = self.grants.current();
        if !current.file.calls.is_empty() {
            specs.extend(agent_tool_specs(&current.file));
        }
        if current.file.swarm.is_some() {
            specs.extend(crate::swarm::tool_specs());
        }
        if current.file.session_alarms && current.file.workload.session().is_some() {
            specs.extend(crate::alarms::tool_specs());
        }
        if !current.file.sandboxes.is_empty() {
            specs.extend(crate::sandbox::tool_specs(&current.file.sandboxes));
        }
        specs.extend(crate::stores::tool_specs(&current.file.data_stores));
        if current
            .file
            .memory
            .as_ref()
            .is_some_and(|m| !m.mounts.is_empty())
        {
            specs.push(crate::memory::memory_search_spec());
            specs.push(crate::memory::recall_search_spec());
            specs.push(crate::memory::recall_list_spec());
            specs.push(crate::memory::recall_read_spec());
            specs.push(crate::memory::recall_query_spec());
        }
        if self.offers_ask_user() {
            specs.push(ask_user_spec());
        }
        if self.offers_upload_artifact() {
            specs.push(upload_artifact_spec());
        }
    }

    /// Returns every granted MCP tool directly (bypassing on-demand deferral)
    /// plus Daimyo's agent delegation, memory search, and `ask_user` tools —
    /// used by `js.wasm` Code Mode's `tools` / `mcp.*` bridge.
    pub async fn list_all_direct(&self) -> anyhow::Result<Vec<ToolSpec>> {
        let mut specs = self.inner.list_all_direct().await?;
        self.append_daimyo_specs(&mut specs);
        Ok(specs)
    }

    /// Returns a secret-free structured summary of this run's effective
    /// capabilities (configured MCP servers, availability, resolved tools with
    /// `readOnly` hints, whether server instructions were supplied, Daimyo
    /// built-in tools, and execution flags) suitable for cross-agent auditing
    /// (e.g. supplying an Investigator's capability boundary to a blind Reviewer)
    /// without exposing URLs, tokens, or credentials.
    pub async fn capabilities_snapshot(
        &self,
        shell_enabled: bool,
        files_enabled: bool,
        remote_workspace: bool,
    ) -> Value {
        let current = self.grants.current();
        let mut configured_servers: Vec<String> = current
            .file
            .grants
            .iter()
            .filter_map(|grant| match grant {
                IssuedGrant::Mcp { name, .. } => Some(name.clone()),
                _ => None,
            })
            .collect();
        configured_servers.sort();
        configured_servers.dedup();

        let granted = self.inner.granted_tools().await;
        let instructions_servers: std::collections::HashSet<String> = self
            .inner
            .server_instructions()
            .into_iter()
            .map(|entry| entry.server)
            .collect();

        let mut mcp_servers = Vec::with_capacity(configured_servers.len());
        for server in &configured_servers {
            let mut tools: Vec<Value> = granted
                .iter()
                .filter(|g| g.server == *server)
                .map(|g| {
                    let read_only = g.tool.annotations.as_ref().and_then(|a| a.read_only_hint);
                    json!({
                        "name": g.tool.name.as_ref(),
                        "readOnly": read_only,
                    })
                })
                .collect();
            tools.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
            let available = !tools.is_empty()
                || current.file.grants.iter().any(|grant| match grant {
                    IssuedGrant::Mcp { name, upstream, .. } if name == server => {
                        let key =
                            crate::mcp_cache::McpCacheKey::new(self.scope.clone(), name, upstream);
                        self.cache.peek(&key).is_some()
                    }
                    _ => false,
                });
            mcp_servers.push(json!({
                "server": server,
                "status": if available { "available" } else { "unavailable" },
                "instructionsPresent": instructions_servers.contains(server),
                "toolCount": tools.len(),
                "tools": tools,
            }));
        }

        let mut daimyo_specs = Vec::new();
        self.append_daimyo_specs(&mut daimyo_specs);
        let mut daimyo_tools: Vec<String> = daimyo_specs.into_iter().map(|s| s.name).collect();
        daimyo_tools.sort();

        json!({
            "version": 1,
            "scope": self.scope.as_str(),
            "agent": self.agent_name,
            "mcpServers": mcp_servers,
            "daimyoTools": daimyo_tools,
            "execution": {
                "shellEnabled": shell_enabled,
                "filesEnabled": files_enabled,
                "remoteWorkspace": remote_workspace,
            }
        })
    }

    fn is_daimyo_local_tool(name: &str) -> bool {
        matches!(
            name,
            crate::memory::MEMORY_SEARCH_TOOL
                | ASK_USER_TOOL
                | UPLOAD_ARTIFACT_TOOL
                | MCP_CODE_MODE
        ) || name.starts_with(AGENTS_PREFIX)
    }

    /// Resumes a paused MRTR / task elicitation using the user's next-turn reply.
    pub async fn resume_pending_mrtr(
        &self,
        pending: &PendingMrtr,
        user_input: &Value,
    ) -> anyhow::Result<ToolOutput> {
        self.inner.resume_pending_mrtr(pending, user_input).await
    }

    #[cfg(test)]
    async fn granted(&self) -> Vec<molecule_mcp::GrantedTool> {
        self.inner.granted_tools().await
    }
}

/// Thin wrapper over [`McpTools`] exposed to `js.wasm` via `molecule:tools/call`:
/// always lists all granted tools directly (without on-demand deferral and
/// without exposing recursive `mcp__daimyo__code_mode`).
pub struct CommandMcpTools(pub Arc<McpTools>);

#[async_trait::async_trait]
impl ToolProvider for CommandMcpTools {
    async fn list(&self) -> anyhow::Result<Vec<ToolSpec>> {
        self.0.list_all_direct().await
    }

    async fn server_instructions(&self) -> Vec<ServerInstructions> {
        self.0.inner.server_instructions()
    }

    async fn invoke(&self, name: String, args_json: String) -> anyhow::Result<String> {
        let out = self.invoke_rich(name, args_json).await?;
        if out.is_error {
            anyhow::bail!(out.text);
        }
        Ok(out.text)
    }

    async fn invoke_rich(&self, name: String, args_json: String) -> anyhow::Result<ToolOutput> {
        if name == MCP_CODE_MODE {
            anyhow::bail!("recursive {MCP_CODE_MODE} is not permitted inside Code Mode");
        }
        self.0.invoke_rich(name, args_json).await
    }

    async fn invoke_batch_for_job(
        &self,
        calls: Vec<ToolInvocation>,
        job: Option<molecule_host::hooks::JobIdentity>,
    ) -> Vec<Result<ToolOutput, String>> {
        let mut results: Vec<Option<Result<ToolOutput, String>>> = vec![None; calls.len()];
        let mut allowed = Vec::with_capacity(calls.len());
        let mut allowed_idx = Vec::with_capacity(calls.len());
        for (idx, call) in calls.into_iter().enumerate() {
            if call.name == MCP_CODE_MODE {
                results[idx] = Some(Err(format!(
                    "recursive {MCP_CODE_MODE} is not permitted inside Code Mode"
                )));
            } else {
                allowed_idx.push(idx);
                allowed.push(call);
            }
        }
        if !allowed.is_empty() {
            let batch = self.0.invoke_batch_for_job(allowed, job).await;
            for (idx, res) in allowed_idx.into_iter().zip(batch) {
                results[idx] = Some(res);
            }
        }
        results
            .into_iter()
            .map(|r| r.unwrap_or_else(|| Err("missing batch result".to_owned())))
            .collect()
    }
}

/// Shareable handle to [`McpTools`] implementing [`ToolProvider`] and enabling
/// `mcp__daimyo__code_mode` (which needs an `Arc<McpTools>` for `CommandMcpTools`).
pub struct SharedMcpTools(pub Arc<McpTools>);

#[async_trait::async_trait]
impl ToolProvider for SharedMcpTools {
    async fn list(&self) -> anyhow::Result<Vec<ToolSpec>> {
        self.0.list().await
    }

    async fn server_instructions(&self) -> Vec<ServerInstructions> {
        self.0.inner.server_instructions()
    }

    async fn invoke(&self, name: String, args_json: String) -> anyhow::Result<String> {
        let out = self.invoke_rich(name, args_json).await?;
        if out.is_error {
            anyhow::bail!(out.text);
        }
        Ok(out.text)
    }

    async fn invoke_rich(&self, name: String, args_json: String) -> anyhow::Result<ToolOutput> {
        let out = if name == MCP_CODE_MODE {
            self.0
                .inner
                .handle_code_mode(&args_json, Some(Arc::new(CommandMcpTools(self.0.clone()))))
                .await?
        } else {
            self.0.invoke_rich(name.clone(), args_json.clone()).await?
        };
        Ok(crate::result_enrich::enrich_tool_output(
            &name,
            &args_json,
            self.0.timezone.as_deref(),
            out,
        ))
    }

    async fn invoke_batch_for_job(
        &self,
        calls: Vec<ToolInvocation>,
        job: Option<molecule_host::hooks::JobIdentity>,
    ) -> Vec<Result<ToolOutput, String>> {
        let meta: Vec<(String, String)> = calls
            .iter()
            .map(|c| (c.name.clone(), c.args_json.clone()))
            .collect();
        let batch = if calls.iter().any(|c| c.name == MCP_CODE_MODE) {
            let mut out = Vec::with_capacity(calls.len());
            for c in calls {
                out.push(
                    self.invoke_rich(c.name, c.args_json)
                        .await
                        .map_err(|e| format!("{e:#}")),
                );
            }
            return out;
        } else {
            self.0.invoke_batch_for_job(calls, job).await
        };
        meta.into_iter()
            .zip(batch)
            .map(|((name, args_json), res)| {
                res.map(|out| {
                    crate::result_enrich::enrich_tool_output(
                        &name,
                        &args_json,
                        self.0.timezone.as_deref(),
                        out,
                    )
                })
            })
            .collect()
    }
}

#[async_trait::async_trait]
impl ToolProvider for McpTools {
    async fn list(&self) -> anyhow::Result<Vec<ToolSpec>> {
        let mut specs = self.inner.list().await?;
        self.append_daimyo_specs(&mut specs);
        Ok(specs)
    }

    async fn server_instructions(&self) -> Vec<ServerInstructions> {
        self.inner.server_instructions()
    }

    async fn invoke(&self, name: String, args_json: String) -> anyhow::Result<String> {
        let out = self.invoke_rich(name, args_json).await?;
        if out.is_error {
            anyhow::bail!(out.text);
        }
        Ok(out.text)
    }

    async fn invoke_batch_for_job(
        &self,
        calls: Vec<ToolInvocation>,
        _job: Option<molecule_host::hooks::JobIdentity>,
    ) -> Vec<Result<ToolOutput, String>> {
        let mut results = Vec::with_capacity(calls.len());
        let mut i = 0;
        while i < calls.len() {
            if Self::is_daimyo_local_tool(&calls[i].name) {
                let res = self
                    .invoke_rich(calls[i].name.clone(), calls[i].args_json.clone())
                    .await
                    .map_err(|e| format!("{e:#}"));
                results.push(res);
                i += 1;
                continue;
            }
            let start = i;
            while i < calls.len() && !Self::is_daimyo_local_tool(&calls[i].name) {
                i += 1;
            }
            let slice: Vec<ToolInvocation> = calls[start..i].to_vec();
            results.extend(self.inner.invoke_batch_rich(slice).await);
        }
        results
    }

    async fn invoke_rich(&self, name: String, args_json: String) -> anyhow::Result<ToolOutput> {
        match name.as_str() {
            crate::memory::MEMORY_SEARCH_TOOL => {
                crate::memory::exec_memory_search(&self.grants, &args_json).await
            }
            crate::memory::RECALL_SEARCH_TOOL => {
                crate::memory::exec_recall_search(&self.grants, &args_json).await
            }
            crate::memory::RECALL_LIST_TOOL => {
                crate::memory::exec_recall_list(&self.grants, &args_json).await
            }
            crate::memory::RECALL_READ_TOOL => {
                crate::memory::exec_recall_read(&self.grants, &args_json).await
            }
            crate::memory::RECALL_QUERY_TOOL => {
                crate::memory::exec_recall_query(&self.grants, &args_json).await
            }
            other if crate::swarm::is_swarm_meta_tool(other) => {
                crate::swarm::exec_swarm_tool(&self.grants, other, &args_json).await
            }
            other if crate::alarms::is_alarm_meta_tool(other) => {
                crate::alarms::exec_alarm_tool(&self.grants, other, &args_json).await
            }
            other if crate::sandbox::is_sandbox_meta_tool(other) => {
                crate::sandbox::exec_sandbox_tool(&self.grants, other, &args_json).await
            }
            other if crate::stores::is_store_meta_tool(other) => {
                crate::stores::exec_store_tool(&self.grants, other, &args_json).await
            }
            ASK_USER_TOOL => {
                let ask = self
                    .turn_ask
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                match ask {
                    Some(state) => Ok(state.call_ask_user(&args_json)),
                    None => anyhow::bail!("{ASK_USER_TOOL} is not enabled for this agent"),
                }
            }
            UPLOAD_ARTIFACT_TOOL => {
                let Some(work_dir) = self.work_dir.as_deref() else {
                    anyhow::bail!("{UPLOAD_ARTIFACT_TOOL} requires a workspace directory");
                };
                let task_id = self
                    .turn_parent_task
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let cancel = self
                    .turn_cancel
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let events_tx = self
                    .turn_events
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let artifact_tx = self
                    .turn_artifacts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let remote = self
                    .turn_remote_workspace
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                self.artifact_uploader
                    .invoke_with_remote(
                        work_dir,
                        &task_id,
                        &args_json,
                        cancel,
                        events_tx.as_ref(),
                        artifact_tx.as_ref(),
                        remote.as_ref(),
                    )
                    .await
            }
            MCP_CODE_MODE => {
                anyhow::bail!("{MCP_CODE_MODE} requires SharedMcpTools wrapper")
            }
            other if other.starts_with(AGENTS_PREFIX) => {
                let parent = self
                    .turn_parent_task
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let cancel = self
                    .turn_cancel
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let seq = self
                    .call_seq
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    + 1;
                self.agent_caller
                    .invoke(&name, &args_json, &parent, seq, cancel)
                    .await
            }
            _ => self.inner.invoke_rich(name, args_json).await,
        }
    }
}

/// `molecule:git/remote`: smart HTTP to the repositories the git grants
/// allow, with the grant's token (§9.1, SPEC-0003 §6.3).
pub struct GrantGit {
    grants: Arc<GrantsCell>,
    client: molecule_reqwest::Client,
}

impl GrantGit {
    /// Serves the git grants in `grants`.
    pub fn new(grants: Arc<GrantsCell>, client: molecule_reqwest::Client) -> Self {
        Self { grants, client }
    }
}

/// The repository a remote URL names on a git grant's host, and the grant
/// that allows it: `(canonical url, token, scope)`.
///
/// `scope` is the grant's rule when a push must have its ref updates checked
/// (a scoped write grant: `refs`, `expectedOldSha` or `fastForwardOnly`), so
/// the caller can enforce it on the `git-receive-pack` command block exactly
/// as the sidecar does (§8.6, decision 137). Grants that do not parse are
/// skipped, as the sidecar skips them.
pub fn select_git_grant(
    grants: &[IssuedGrant],
    url: &str,
    service: GitService,
) -> anyhow::Result<(String, String, Option<GitGrantRule>)> {
    let parsed = url::Url::parse(url)?;
    anyhow::ensure!(
        parsed.username().is_empty() && parsed.password().is_none(),
        "git remote must not carry credentials"
    );
    anyhow::ensure!(
        parsed.query().is_none() && parsed.fragment().is_none(),
        "git remote must not carry a query or fragment"
    );
    let raw = url
        .split_once("://")
        .and_then(|(_, rest)| rest.split_once('/'))
        .map_or("", |(_, path)| path)
        .trim_end_matches('/');
    let raw = raw.strip_suffix(".git").unwrap_or(raw);
    let checked = format!("/{raw}.git/info/refs");
    let Some((repo, _)) = daimyo_types::git_pattern::split_git_path(&checked) else {
        anyhow::bail!("git remote {url} names no valid repository path");
    };
    let parsed_path = parsed.path().trim_matches('/');
    anyhow::ensure!(
        parsed_path.strip_suffix(".git").unwrap_or(parsed_path) == repo,
        "git remote {url} names no valid repository path"
    );
    let request = GitRequest {
        repo,
        endpoint: match service {
            GitService::UploadPack => GitEndpoint::UploadPack,
            GitService::ReceivePack => GitEndpoint::ReceivePack,
        },
        push: service == GitService::ReceivePack,
    };
    let mut found_repo = false;
    for grant in grants {
        let IssuedGrant::Git {
            upstream, token, ..
        } = grant
        else {
            continue;
        };
        if upstream.origin() != parsed.origin() {
            continue;
        }
        let Some(Ok(rule)) = GitGrantRule::from_issued(grant) else {
            continue;
        };
        if !rule.pattern.matches_repo(repo) {
            continue;
        }
        found_repo = true;
        if !rule.allows(&request) {
            continue;
        }
        let base = upstream.as_str().trim_end_matches('/');
        let scope = (request.push && rule.is_scoped()).then_some(rule);
        return Ok((
            format!("{base}/{repo}.git"),
            token.expose().to_owned(),
            scope,
        ));
    }
    if found_repo {
        anyhow::bail!("git remote {url} is granted read-only: push is refused")
    }
    anyhow::bail!("git remote {url} is not covered by any git grant")
}

#[async_trait::async_trait]
impl GitRemote for GrantGit {
    async fn connect(
        &self,
        url: &str,
        service: GitService,
    ) -> anyhow::Result<Box<dyn GitConnection>> {
        let current = self.grants.current();
        let (repo_url, token, scope) = select_git_grant(&current.file.grants, url, service)?;
        let remote = molecule_cli::git::HttpGitRemote::new(
            self.client.clone(),
            vec![molecule_cli::git::GitRemotePolicy {
                url_prefix: repo_url.clone(),
                token: Some(token),
            }],
        );
        let connection = remote.connect(&repo_url, service).await?;
        Ok(match scope {
            Some(rule) => Box::new(ScopedPush::new(connection, rule)),
            None => connection,
        })
    }
}

/// Checks a held push against `rule`; `Ok(false)` while the command block is
/// still incomplete.
fn check_push(rule: &GitGrantRule, held: &[u8], eof: bool) -> anyhow::Result<bool> {
    let block = match scan_command_block(held, eof) {
        ScanOutcome::NeedMore if eof => {
            anyhow::bail!("git push refused: git-receive-pack command list incomplete")
        }
        ScanOutcome::NeedMore if held.len() > MAX_GIT_COMMAND_BLOCK_BYTES => {
            anyhow::bail!("git push refused: command block exceeds validation limit")
        }
        ScanOutcome::NeedMore => return Ok(false),
        ScanOutcome::EmptyProbe => CommandBlock::empty(),
        ScanOutcome::Complete(block) => block,
        ScanOutcome::Invalid(reason) => anyhow::bail!("git push refused: {reason}"),
    };
    let verdict = if rule.fast_forward_only {
        PushedCommits::from_request(held, block.push_options).and_then(|commits| {
            rule.check_fast_forward(&block, |old, new| commits.descends(old, new))
        })
    } else {
        rule.check_command(&block)
    };
    verdict.map_err(|reason| anyhow::anyhow!("git push refused: {reason}"))?;
    Ok(true)
}

/// The most a `fastForwardOnly` push may send: its proof needs the whole
/// request before the first byte leaves.
const MAX_FAST_FORWARD_PUSH_BYTES: usize = 128 * 1024 * 1024;

/// A `git-receive-pack` connection under a scoped write grant: the command
/// block (the pkt-lines up to the first flush) is held back until it has
/// been parsed and checked against the grant's refs and `expectedOldSha`,
/// exactly as the sidecar and the server git route check it, then passed on
/// with the pack that follows. A `fastForwardOnly` grant holds the whole
/// request until the pushed commits prove ancestry. Any disallowed, malformed
/// or truncated push fails before a byte reaches the forge.
pub struct ScopedPush {
    inner: Box<dyn GitConnection>,
    rule: GitGrantRule,
    /// Bytes written before the command block was checked.
    held: Vec<u8>,
    checked: bool,
}

impl ScopedPush {
    /// Wraps `inner`, enforcing `rule` on its ref updates.
    pub fn new(inner: Box<dyn GitConnection>, rule: GitGrantRule) -> Self {
        Self {
            inner,
            rule,
            held: Vec::new(),
            checked: false,
        }
    }

    /// Scans what is held; `Ok(true)` once the push is complete and allowed.
    fn scan(&self, eof: bool) -> anyhow::Result<bool> {
        check_push(&self.rule, &self.held, eof)
    }

    /// The whole-request check. A fast-forward proof inflates the pack, so it
    /// runs off the async workers.
    async fn check_whole(&mut self) -> anyhow::Result<()> {
        if !self.rule.fast_forward_only {
            self.scan(true)?;
            return Ok(());
        }
        let held = std::mem::take(&mut self.held);
        let rule = self.rule.clone();
        let (held, verdict) = tokio::task::spawn_blocking(move || {
            let verdict = check_push(&rule, &held, true);
            (held, verdict)
        })
        .await?;
        self.held = held;
        verdict.map(drop)
    }

    async fn release(&mut self) -> anyhow::Result<()> {
        self.checked = true;
        let held = std::mem::take(&mut self.held);
        self.inner.write(held).await
    }
}

#[async_trait::async_trait]
impl GitConnection for ScopedPush {
    async fn write(&mut self, data: Vec<u8>) -> anyhow::Result<()> {
        if self.checked {
            return self.inner.write(data).await;
        }
        self.held.extend_from_slice(&data);
        if self.rule.fast_forward_only {
            anyhow::ensure!(
                self.held.len() <= MAX_FAST_FORWARD_PUSH_BYTES,
                "git push refused: push exceeds the fast-forward check limit"
            );
        } else if self.scan(false)? {
            self.release().await?;
        }
        Ok(())
    }

    async fn read(&mut self) -> anyhow::Result<Option<Vec<u8>>> {
        // A read before any write is the ref advertisement; a read after
        // writes ends the request, so what is held must be whole by now.
        if !self.checked && !self.held.is_empty() {
            self.check_whole().await?;
            self.release().await?;
        }
        self.inner.read().await
    }

    async fn finish(&mut self) -> anyhow::Result<()> {
        self.inner.finish().await
    }
}

/// The molecule event sink of one turn: each event mapped to the agent
/// contract (§13.4) and handed to the turn's A2A stream, with full
/// `ToolResult` content-block preservation and mid-turn checkpoint persistence.
pub struct Events {
    tx: mpsc::UnboundedSender<AgentEvent>,
    jobs: Option<molecule_host::jobs::SessionJobs>,
    call_names: std::sync::Mutex<HashMap<String, String>>,
    checkpoint_tx: Option<mpsc::UnboundedSender<Checkpoint>>,
    work_dir: Option<std::path::PathBuf>,
    call_ids: Option<ModelCallIds>,
    resolved_msgs: std::sync::Mutex<HashMap<(String, String), String>>,
    active_guest_msg: std::sync::Mutex<HashMap<String, String>>,
}

pub(crate) type Checkpoint = (Vec<u8>, tokio::sync::oneshot::Sender<()>);

impl Events {
    /// Forwards mapped events to `tx`. Nested paths append to their job.
    pub fn new(
        tx: mpsc::UnboundedSender<AgentEvent>,
        jobs: Option<molecule_host::jobs::SessionJobs>,
    ) -> Self {
        Self {
            tx,
            jobs,
            call_names: std::sync::Mutex::new(HashMap::new()),
            checkpoint_tx: None,
            work_dir: None,
            call_ids: None,
            resolved_msgs: std::sync::Mutex::new(HashMap::new()),
            active_guest_msg: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Attaches a channel receiving mid-turn `Event::Checkpoint` snapshots.
    pub(crate) fn with_checkpoints(mut self, tx: mpsc::UnboundedSender<Checkpoint>) -> Self {
        self.checkpoint_tx = Some(tx);
        self
    }

    /// Attaches the run workspace directory so compact `ImageRef` tool blocks
    /// can be resolved back into inline preview images within the event budget.
    pub fn with_work_dir(mut self, work_dir: std::path::PathBuf) -> Self {
        self.work_dir = Some(work_dir);
        self
    }

    /// Bridges upstream model response IDs from [`crate::model::ResilientOpenAiProvider`]
    /// onto emitted `TextDelta`, `Reasoning`, `Text`, and `ToolCall` events.
    pub fn with_model_call_ids(mut self, call_ids: ModelCallIds) -> Self {
        self.call_ids = Some(call_ids);
        self
    }

    /// Resolves a guest-synthesized message ID (`model-N`) to the active upstream
    /// response ID (`resp_...` / `chatcmpl-...` / `x-litellm-call-id`), caching
    /// the binding per `(path, guest_msg)` so streaming deltas and authoritative
    /// `Text`/`Reasoning` finals always share the exact same `msg` key.
    fn resolve_msg(&self, path: &str, guest_msg: String, lock_fallback: bool) -> String {
        let Some(call_ids) = &self.call_ids else {
            return guest_msg;
        };
        self.active_guest_msg
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(path.to_owned(), guest_msg.clone());
        let key = (path.to_owned(), guest_msg.clone());
        let mut resolved = self
            .resolved_msgs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = resolved.get(&key) {
            return existing.clone();
        }
        if let Some(real_id) = call_ids.current_id() {
            resolved.insert(key, real_id.clone());
            return real_id;
        }
        if lock_fallback {
            resolved.insert(key, guest_msg.clone());
        }
        guest_msg
    }

    fn resolve_tool_call_msg(&self, path: &str, call_id: &str) -> Option<String> {
        let call_ids = self.call_ids.as_ref()?;
        match call_ids.take_tool_call(call_id)? {
            ToolCallOrigin::Upstream(id) => Some(id),
            ToolCallOrigin::Synthetic(seq) => {
                let active_guest = self
                    .active_guest_msg
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(path)
                    .cloned();
                if let Some(guest_msg) = active_guest {
                    let bound = self
                        .resolved_msgs
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get(&(path.to_owned(), guest_msg.clone()))
                        .cloned();
                    Some(bound.unwrap_or(guest_msg))
                } else {
                    Some(format!("model-{seq}"))
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl EventSink for Events {
    async fn emit(&self, path: &str, mut event: Event) {
        if let Some(native_id) = path.split('/').find(|part| part.starts_with("job-")) {
            if let Event::ToolCall(call) = &event
                && let Some(call_ids) = &self.call_ids
            {
                let _ = call_ids.take_tool_call(&call.id);
            }
            if let Some(jobs) = &self.jobs
                && let Some(text) = event_text(&event)
            {
                jobs.append_output(native_id, &text).await;
            }
            return;
        }
        if let Event::Checkpoint(bytes) = event {
            // Subagents have their own history. A root checkpoint must
            // reach stable storage before returning control to the guest.
            if !path.contains("/child-")
                && let Some(tx) = &self.checkpoint_tx
            {
                let (send, recv) = tokio::sync::oneshot::channel();
                if tx.send((bytes, send)).is_ok() {
                    let _ = recv.await;
                }
            }
            return;
        }
        let mut tool_msg: Option<String> = None;
        let is_full = match &mut event {
            Event::Delta(delta) => {
                // `DeltaKind::ToolOutput` carries the tool call ID in `delta.msg`;
                // only model-output delta kinds carry a model message ID.
                match delta.kind {
                    DeltaKind::Text | DeltaKind::Reasoning => {
                        delta.msg = self.resolve_msg(path, std::mem::take(&mut delta.msg), true);
                    }
                    DeltaKind::ToolArgs => {
                        delta.msg = self.resolve_msg(path, std::mem::take(&mut delta.msg), false);
                    }
                    DeltaKind::ToolOutput => {}
                }
                false
            }
            Event::Text(text) | Event::Reasoning(text) => {
                text.msg = self.resolve_msg(path, std::mem::take(&mut text.msg), true);
                false
            }
            Event::ToolCall(call) => {
                tool_msg = self.resolve_tool_call_msg(path, &call.id);
                let resolved = if call.name == MCP_CALL {
                    unwrap_mcp_call(&call.args_json)
                        .map(|(n, _)| n)
                        .unwrap_or_else(|_| call.name.clone())
                } else {
                    call.name.clone()
                };
                self.call_names
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(call.id.clone(), resolved);
                false
            }
            Event::ToolResult(result) => {
                self.active_guest_msg
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(path);
                let name = self
                    .call_names
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&result.id)
                    .unwrap_or_default();
                name.starts_with(MCP_PREFIX) || name == "task"
            }
            _ => false,
        };
        if let Some(mapped) =
            map_event_with_scope(event, is_full, self.work_dir.as_deref(), tool_msg)
        {
            let _ = self.tx.send(mapped);
        }
    }
}

fn event_text(event: &Event) -> Option<String> {
    match event {
        Event::Text(text) | Event::Reasoning(text) => Some(text.text.clone()),
        Event::ToolResult(result) => Some(result.output.clone()),
        _ => None,
    }
}

/// One molecule event as an agent contract event (SPEC-0003 §6.4).
/// Usage is recorded on model-call spans; checkpoints are persisted directly.
pub fn map_event(event: Event) -> Option<AgentEvent> {
    map_event_with_scope(event, true, None, None)
}

fn map_event_with_scope(
    event: Event,
    is_full_tool_result: bool,
    work_dir: Option<&std::path::Path>,
    tool_msg: Option<String>,
) -> Option<AgentEvent> {
    Some(match event {
        Event::Text(text) => AgentEvent::Text {
            text: truncate_for_json(&text.text, EVENT_TEXT_MAX_BYTES),
            msg: Some(text.msg),
            block: Some(text.block),
        },
        Event::Reasoning(text) => AgentEvent::Reasoning {
            text: truncate_for_json(&text.text, EVENT_REASONING_MAX_BYTES),
            msg: Some(text.msg),
            block: Some(text.block),
        },
        Event::Delta(delta) => AgentEvent::TextDelta {
            msg: delta.msg,
            block: delta.block,
            kind: match delta.kind {
                DeltaKind::Text => ContractDeltaKind::Text,
                DeltaKind::Reasoning => ContractDeltaKind::Reasoning,
                DeltaKind::ToolArgs => ContractDeltaKind::ToolArgs,
                DeltaKind::ToolOutput => ContractDeltaKind::ToolOutput,
            },
            offset: delta.offset,
            text: truncate_for_json(&delta.text, EVENT_DELTA_MAX_BYTES),
        },
        Event::ToolCall(call) => {
            let unwrapped = (call.name == MCP_CALL)
                .then(|| unwrap_mcp_call(&call.args_json).ok())
                .flatten();
            let (name, args_json) = unwrapped.unwrap_or((call.name, call.args_json));
            let server = (!is_meta_tool(&name))
                .then(|| mcp_name(&name).map(|(server, _)| server.to_owned()))
                .flatten();
            let raw_args = serde_json::from_str(&args_json).unwrap_or(Value::String(args_json));
            let args = bound_tool_call_args(raw_args, EVENT_TOOL_ARGS_MAX_BYTES);
            AgentEvent::ToolCall {
                args,
                id: call.id,
                name,
                server,
                msg: tool_msg,
            }
        }
        Event::ToolResult(result) => {
            let (full_result, result_truncated) = build_contract_tool_result_with_work(
                is_full_tool_result,
                &result.output,
                &result.blocks,
                work_dir,
            );
            AgentEvent::ToolResult {
                id: result.id,
                ok: !result.is_error,
                summary: truncate(&result.output, SUMMARY_MAX_BYTES),
                result: full_result,
                result_truncated,
            }
        }
        Event::Plan(plan) => AgentEvent::Checkpoint {
            label: "plan".to_owned(),
            state: json!({ "plan": truncate_for_json(&plan, EVENT_PLAN_MAX_BYTES) }),
        },
        Event::Usage(_) | Event::Checkpoint(_) => return None,
    })
}

fn text_output(text: String) -> ToolOutput {
    ToolOutput {
        text,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: None,
        is_error: false,
    }
}

/// Clips `text` so its JSON-encoded representation fits within `max_json_bytes`.
fn truncate_for_json(text: &str, max_json_bytes: usize) -> String {
    let encoded_len = serde_json::to_string(text)
        .map(|s| s.len())
        .unwrap_or(usize::MAX);
    if encoded_len <= max_json_bytes {
        return text.to_owned();
    }
    let suffix = format!("\n... [truncated {} bytes]", text.len());
    let budget = max_json_bytes.saturating_sub(suffix.len() + 32);
    let mut lo = 0usize;
    let mut hi = text.len().min(budget);
    while lo < hi {
        let mid = (lo + hi).div_ceil(2);
        let mut end = mid;
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        let candidate = &text[..end];
        let clen = serde_json::to_string(candidate)
            .map(|s| s.len())
            .unwrap_or(usize::MAX);
        if clen <= budget {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    let mut end = lo;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{suffix}", &text[..end])
}

/// Bounds `AgentEvent::ToolCall.args` for observability relay without mutating
/// the actual arguments passed to the tool.
fn bound_tool_call_args(args: Value, max_json_bytes: usize) -> Value {
    let raw_bytes = serde_json::to_vec(&args)
        .map(|v| v.len())
        .unwrap_or(usize::MAX);
    if raw_bytes <= max_json_bytes {
        return args;
    }
    let compact = daimyo_types::tool_policy::redact_arguments(&args);
    let compact_bytes = serde_json::to_vec(&compact)
        .map(|v| v.len())
        .unwrap_or(usize::MAX);
    if compact_bytes <= max_json_bytes {
        compact
    } else {
        json!({ "truncated": true, "bytes": raw_bytes })
    }
}

fn truncate(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_owned();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use daimyo_types::crd::GitAccess;
    use daimyo_types::grants::GrantCredential;
    use molecule_mcp::{GrantedTool, MCP_SEARCH_MAX, search_tools as search};

    use super::*;
    use axum::http::StatusCode;
    use daimyo_types::grants::SecretString;

    #[tokio::test]
    async fn steer_receipt_is_delivered_only_when_polled() {
        let control = RunControl::new();
        let mut receipt = control.steer("change direction".to_owned());
        assert!(matches!(
            receipt.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        let items = control.poll().await;
        assert!(matches!(items.as_slice(), [Control::Steer(text)] if text == "change direction"));
        assert!(receipt.await.is_ok());
    }

    #[tokio::test]
    async fn ending_turn_rejects_unpolled_steers() {
        let control = RunControl::new();
        let receipt = control.steer("try next turn".to_owned());
        control.close().await;
        assert!(receipt.await.is_err());
        assert!(control.poll().await.is_empty());
    }

    /// A fake Daimyo API for the approval routes: every POST is recorded;
    /// a park answers `park_status` with `park`, an audit answers `{}`, and
    /// a poll answers `poll`.
    struct FakeApprovals {
        address: std::net::SocketAddr,
        posts: Arc<Mutex<Vec<Value>>>,
        server: tokio::task::JoinHandle<()>,
    }

    impl FakeApprovals {
        async fn spawn(park_status: StatusCode, park: Value, poll: Value) -> Self {
            let posts = Arc::new(Mutex::new(Vec::<Value>::new()));
            let requests = posts.clone();
            let app = axum::Router::new().route(
                "/{*path}",
                axum::routing::post(
                    move |uri: axum::http::Uri, axum::Json(body): axum::Json<Value>| {
                        let requests = requests.clone();
                        let park = park.clone();
                        async move {
                            requests.lock().await.push(body);
                            if uri.path().ends_with("/tool-approvals") {
                                (park_status, axum::Json(park))
                            } else {
                                (StatusCode::OK, axum::Json(serde_json::json!({})))
                            }
                        }
                    },
                )
                .get(move || {
                    let poll = poll.clone();
                    async move { axum::Json(poll) }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            Self {
                address,
                posts,
                server,
            }
        }

        /// A session's grants file whose API grant is this fake, with
        /// `harness` as its harness policies.
        fn grants(
            &self,
            harness: Vec<daimyo_types::tool_policy::ToolPolicyEntry>,
        ) -> daimyo_types::grants::GrantsFile {
            use daimyo_types::tool_policy::{ToolPolicies, ToolPolicyContext};
            let session = daimyo_types::ids::SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
            let mut file = daimyo_types::grants::GrantsFile::new(
                daimyo_types::workload::Workload::Session(session),
                vec![IssuedGrant::DaimyoApi {
                    name: "api".to_owned(),
                    upstream: format!("http://{}/", self.address).parse().unwrap(),
                    token: SecretString::new("token"),
                }],
            );
            file.tool_policies = Some(ToolPolicies {
                org: Vec::new(),
                harness,
                approval_timeout_secs: 60,
                context: ToolPolicyContext {
                    org: "qa".to_owned(),
                    project: "test".to_owned(),
                    agent: "agent".to_owned(),
                    id: "01J9Z8GYB2M3N4P5Q6R7S8T9V0".to_owned(),
                    workload_kind: daimyo_types::workload::WorkloadKind::Session,
                    session: Some("01J9Z8GYB2M3N4P5Q6R7S8T9V0".to_owned()),
                },
            });
            file
        }

        /// A policy over this fake that asks before every `bash` call.
        fn asking_policy(&self) -> (Policy, RunControl) {
            use daimyo_types::tool_policy::{ToolPolicy, ToolPolicyEntry};
            let file = self.grants(vec![ToolPolicyEntry {
                name: "bash".to_owned(),
                policy: ToolPolicy::Ask,
                when: None,
                read_only: false,
            }]);
            let controls = RunControl::new();
            (
                Policy::new(Arc::new(GrantsCell::new(file)), controls.clone()),
                controls,
            )
        }
    }

    fn bash_call(args_json: String) -> ToolCall {
        ToolCall {
            id: "call-1".to_owned(),
            name: "bash".to_owned(),
            args_json,
        }
    }

    /// The approval control a pending `ask` resolves with.
    async fn next_approval(controls: &RunControl) -> ApprovalPayload {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(Control::Approval(approval)) = controls.poll().await.pop() {
                    return approval;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the ask resolves")
    }

    /// The production failure: the API answers the park 413. The model must
    /// see that, not "approval denied" (which molecule prints for every
    /// `approved: false` control).
    #[tokio::test]
    async fn an_ask_the_api_will_not_park_is_denied_with_the_reason() {
        let api = FakeApprovals::spawn(
            StatusCode::PAYLOAD_TOO_LARGE,
            serde_json::json!({"detail": "private problem body"}),
            Value::Null,
        )
        .await;
        let (policy, controls) = api.asking_policy();
        let verdict = policy.check(&bash_call("{}".to_owned())).await.unwrap();
        let PolicyVerdict::Deny(reason) = verdict else {
            panic!("expected a denial carrying the reason, got {verdict:?}");
        };
        assert!(
            reason.starts_with(
                "tool 'bash' was refused: the approval request was rejected: 413 payload too large"
            ),
            "{reason}"
        );
        assert!(!reason.contains("private problem body"));
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            controls.poll().await.is_empty(),
            "no approval control follows a refusal"
        );
        api.server.abort();
    }

    /// Arguments over the approval body limit never leave the runner.
    #[tokio::test]
    async fn an_ask_with_oversize_arguments_is_denied_before_it_is_sent() {
        let api = FakeApprovals::spawn(StatusCode::OK, Value::Null, Value::Null).await;
        let (policy, _controls) = api.asking_policy();
        let content = "a".repeat(daimyo_types::tool_policy::TOOL_APPROVAL_BODY_LIMIT);
        let args = serde_json::json!({ "command": content }).to_string();
        let verdict = policy.check(&bash_call(args)).await.unwrap();
        let PolicyVerdict::Deny(reason) = verdict else {
            panic!("expected a denial carrying the reason, got {verdict:?}");
        };
        assert!(
            reason.starts_with(
                "tool 'bash' was refused: the approval request was rejected: 413 payload too large"
            ),
            "{reason}"
        );
        assert!(reason.len() < 512, "the reason never echoes the arguments");
        assert!(api.posts.lock().await.is_empty());
        api.server.abort();
    }

    /// A prior `allow_session` resolution allows the call outright.
    #[tokio::test]
    async fn an_ask_a_session_allow_covers_is_allowed_without_a_control() {
        let api = FakeApprovals::spawn(
            StatusCode::OK,
            serde_json::json!({"allowed": true}),
            Value::Null,
        )
        .await;
        let (policy, controls) = api.asking_policy();
        assert_eq!(
            policy.check(&bash_call("{}".to_owned())).await.unwrap(),
            PolicyVerdict::Allow
        );
        assert!(controls.poll().await.is_empty());
        let posts = api.posts.lock().await;
        assert_eq!(posts.len(), 2, "the park and its audit");
        assert_eq!(posts[1]["policy"], "session-allow");
        api.server.abort();
    }

    /// Once a call is parked, molecule's control carries only `approved`: a
    /// person's denial and an expiry both resolve it `false`.
    #[tokio::test]
    async fn a_parked_ask_resolves_false_when_denied_or_expired() {
        for poll in [
            serde_json::json!({"id": "approval-1", "state": "resolved", "decision": "deny", "note": "not now"}),
            serde_json::json!({"id": "approval-1", "state": "expired"}),
        ] {
            let api = FakeApprovals::spawn(
                StatusCode::OK,
                serde_json::json!({"approvalId": "approval-1", "allowed": false}),
                poll,
            )
            .await;
            let (policy, controls) = api.asking_policy();
            let verdict = policy.check(&bash_call("{}".to_owned())).await.unwrap();
            assert_eq!(verdict, PolicyVerdict::Ask("approval-call-1".to_owned()));
            let approval = next_approval(&controls).await;
            assert_eq!(approval.id, "approval-call-1");
            assert!(!approval.approved);
            api.server.abort();
        }
    }

    #[test]
    fn refusals_read_as_the_sidecar_proxy_words_them() {
        assert_eq!(
            refusal("bash", &Parked::Deny("not now".to_owned())),
            "tool 'bash' was denied: not now"
        );
        assert_eq!(
            refusal(
                "bash",
                &Parked::Expired(
                    "approval expired: no decision before the approval timeout".to_owned()
                )
            ),
            "approval expired: no decision before the approval timeout"
        );
        assert_eq!(
            refusal(
                "bash",
                &Parked::Unavailable("the approval API answered 503".to_owned())
            ),
            "tool 'bash' was refused: the approval API answered 503"
        );
    }

    #[tokio::test]
    async fn background_policy_audits_and_approvals_keep_the_native_origin() {
        use daimyo_types::tool_policy::{ToolPolicy, ToolPolicyEntry};
        let api = FakeApprovals::spawn(
            StatusCode::OK,
            serde_json::json!({"approvalId": "approval-1", "allowed": false}),
            serde_json::json!({"id": "approval-1", "state": "resolved", "decision": "allow_once"}),
        )
        .await;
        let captured = api.posts.clone();
        let mut file = api.grants(Vec::new());
        let grants = Arc::new(GrantsCell::new(file.clone()));
        let controls = RunControl::new();
        let policy = Policy::new(grants.clone(), controls.clone());
        let job = molecule_host::hooks::JobIdentity {
            generation: "generation-1".to_owned(),
            native_id: "job-1".to_owned(),
        };
        let call = ToolCall {
            id: "call-1".to_owned(),
            name: "bash".to_owned(),
            args_json: "{}".to_owned(),
        };
        assert_eq!(
            policy
                .check_for_job(&call, Some(job.clone()))
                .await
                .unwrap(),
            PolicyVerdict::Allow
        );
        file.tool_policies
            .as_mut()
            .unwrap()
            .harness
            .push(ToolPolicyEntry {
                name: "bash".to_owned(),
                policy: ToolPolicy::Ask,
                when: None,
                read_only: false,
            });
        grants.replace(file);
        assert!(matches!(
            policy
                .check_for_job(&call, Some(job.clone()))
                .await
                .unwrap(),
            PolicyVerdict::Ask(_)
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while controls.jobs.lock().await.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(controls.poll().await.is_empty());
        assert!(
            controls
                .poll_for_job(Some(molecule_host::hooks::JobIdentity {
                    generation: job.generation.clone(),
                    native_id: "other-job".to_owned(),
                }))
                .await
                .is_empty()
        );
        let approval = controls.poll_for_job(Some(job)).await;
        assert!(matches!(
            approval.as_slice(),
            [Control::Approval(ApprovalPayload { approved: true, .. })]
        ));
        let requests = captured.lock().await;
        assert!(requests.len() >= 2);
        assert!(requests.iter().all(|body| body["backgroundJob"]
            == serde_json::json!({"generation": "generation-1", "id": "job-1"})));
        api.server.abort();
    }

    /// A fake Streamable-HTTP MCP server and what it saw.
    #[derive(Default)]
    struct FakeMcp {
        tool: String,
        /// Delay before answering `initialize`.
        connect_delay: std::time::Duration,
        /// Answer `initialize` with a 500 while set.
        failing: std::sync::atomic::AtomicBool,
        /// Tests can hold the write guard to keep list requests in flight.
        list_gate: tokio::sync::RwLock<()>,
        /// Answer `tools/list` with a 500 while set.
        failing_lists: std::sync::atomic::AtomicBool,
        /// Answer `tools/call` with a 500 while set.
        failing_calls: std::sync::atomic::AtomicBool,
        initializes: std::sync::atomic::AtomicUsize,
        lists: std::sync::atomic::AtomicUsize,
        calls: std::sync::atomic::AtomicUsize,
        /// The `authorization` header of the latest request.
        authorization: std::sync::Mutex<Option<String>>,
        /// Standalone notification streams opened (`GET /mcp`).
        gets: std::sync::atomic::AtomicUsize,
        /// Sessions ended (`DELETE /mcp`).
        deletes: std::sync::atomic::AtomicUsize,
        /// Delay before answering `tools/call`, in milliseconds.
        call_delay_ms: std::sync::atomic::AtomicU64,
        /// The arguments of every `tools/call`.
        call_arguments: std::sync::Mutex<Vec<Value>>,
    }

    impl FakeMcp {
        fn count(counter: &std::sync::atomic::AtomicUsize) -> usize {
            counter.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    async fn fake_mcp_answer(
        axum::extract::State(fake): axum::extract::State<Arc<FakeMcp>>,
        headers: axum::http::HeaderMap,
        body: bytes::Bytes,
    ) -> axum::response::Response {
        use axum::response::IntoResponse;
        use std::sync::atomic::Ordering::SeqCst;
        *fake.authorization.lock().unwrap() = headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let message: Value = serde_json::from_slice(&body).unwrap_or_default();
        let result = match message["method"].as_str() {
            Some("server/discover") => {
                return axum::Json(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": message["id"],
                    "error": {
                        "code": -32601,
                        "message": "Method not found: server/discover",
                    }
                }))
                .into_response();
            }
            Some("initialize") => {
                fake.initializes.fetch_add(1, SeqCst);
                tokio::time::sleep(fake.connect_delay).await;
                if fake.failing.load(SeqCst) {
                    return axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response();
                }
                serde_json::json!({
                    "protocolVersion": message["params"]["protocolVersion"],
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "fake", "version": "1"},
                })
            }
            Some("tools/list") => {
                fake.lists.fetch_add(1, SeqCst);
                let _guard = fake.list_gate.read().await;
                if fake.failing_lists.load(SeqCst) {
                    return axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response();
                }
                serde_json::json!({"tools": [{
                    "name": fake.tool,
                    "description": "a tool",
                    "inputSchema": {"type": "object"},
                }]})
            }
            Some("tools/call") => {
                fake.calls.fetch_add(1, SeqCst);
                fake.call_arguments
                    .lock()
                    .unwrap()
                    .push(message["params"]["arguments"].clone());
                tokio::time::sleep(std::time::Duration::from_millis(
                    fake.call_delay_ms.load(SeqCst),
                ))
                .await;
                if fake.failing_calls.load(SeqCst) {
                    return axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response();
                }
                serde_json::json!({"content": [{"type": "text", "text": "ok"}]})
            }
            _ => return axum::http::StatusCode::ACCEPTED.into_response(),
        };
        let mut response = axum::Json(
            serde_json::json!({"jsonrpc": "2.0", "id": message["id"], "result": result}),
        )
        .into_response();
        // A stateful server: the session id makes the client open the
        // standalone stream and end the session with a DELETE.
        if message["method"] == "initialize" {
            response.headers_mut().insert(
                "mcp-session-id",
                axum::http::HeaderValue::from_static("fake-session"),
            );
        }
        response
    }

    async fn fake_mcp_stream(
        axum::extract::State(fake): axum::extract::State<Arc<FakeMcp>>,
    ) -> axum::http::StatusCode {
        fake.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        axum::http::StatusCode::METHOD_NOT_ALLOWED
    }

    async fn fake_mcp_end(
        axum::extract::State(fake): axum::extract::State<Arc<FakeMcp>>,
    ) -> axum::http::StatusCode {
        fake.deletes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        axum::http::StatusCode::OK
    }

    async fn fake_mcp(tool: &str, connect_delay: std::time::Duration) -> (Arc<FakeMcp>, url::Url) {
        let fake = Arc::new(FakeMcp {
            tool: tool.to_owned(),
            connect_delay,
            ..FakeMcp::default()
        });
        let app = axum::Router::new()
            .route(
                "/mcp",
                axum::routing::post(fake_mcp_answer)
                    .get(fake_mcp_stream)
                    .delete(fake_mcp_end),
            )
            .with_state(fake.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
        (fake, url)
    }

    fn mcp_grant(name: &str, upstream: &url::Url, token: Option<&str>) -> IssuedGrant {
        IssuedGrant::Mcp {
            name: name.to_owned(),
            upstream: upstream.clone(),
            credential: token.map(|token| GrantCredential {
                header: "authorization".to_owned(),
                token: SecretString::new(token),
            }),
            tools: None,
            files: None,
        }
    }

    fn mcp_grants_file(grants: Vec<IssuedGrant>) -> daimyo_types::grants::GrantsFile {
        let session = daimyo_types::ids::SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
        daimyo_types::grants::GrantsFile::new(
            daimyo_types::workload::Workload::Session(session),
            grants,
        )
    }

    /// Fails a test that would otherwise hang on a stuck lock or reply.
    async fn bounded<F: std::future::Future<Output = ()>>(test: F) {
        tokio::time::timeout(std::time::Duration::from_secs(20), test)
            .await
            .expect("the test hung");
    }

    fn test_scope(org: &str, project: &str, agent: &str) -> McpScope {
        crate::mcp_cache::scope_for(
            &org.parse().unwrap(),
            &project.parse().unwrap(),
            &agent.parse().unwrap(),
        )
    }

    /// A session of agent `acme/web/bot` with a cache of its own.
    /// The search and call pair whatever the number of tools, as an agent
    /// with more than [`MCP_DIRECT_MAX`] of them gets.
    fn mcp_tools(grants: Arc<GrantsCell>) -> McpTools {
        McpTools::new(grants, test_scope("acme", "web", "bot"), Arc::default()).with_direct_max(0)
    }

    impl McpTools {
        /// Lists up to `max` tools directly instead of the default cap.
        fn with_direct_max(self, max: usize) -> Self {
            self.map_inner(|p| p.with_direct_max(max))
        }

        /// Releases unused clients after `idle` instead of the default timeout.
        fn with_client_idle(self, idle: std::time::Duration) -> Self {
            self.map_inner(|p| p.with_client_idle(idle))
        }
    }

    /// A session of `scope` over the shared `cache`.
    fn session(
        url: &url::Url,
        token: &str,
        scope: McpScope,
        cache: &Arc<McpToolCache>,
    ) -> McpTools {
        let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant(
            "web",
            url,
            Some(token),
        )])));
        McpTools::new(grants, scope, cache.clone()).with_direct_max(0)
    }

    /// Waits until `condition` holds.
    async fn eventually(mut condition: impl FnMut() -> bool) {
        while !condition() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// The runner-side names of the tools the catalog holds.
    fn names(granted: &[GrantedTool]) -> Vec<String> {
        granted
            .iter()
            .map(|granted| format!("{MCP_PREFIX}{}__{}", granted.server, granted.tool.name))
            .collect()
    }

    #[tokio::test]
    async fn mcp_servers_are_listed_concurrently_in_grant_order() {
        bounded(async {
            let (slow_a, url_a) = fake_mcp("a_tool", std::time::Duration::ZERO).await;
            let (slow_b, url_b) = fake_mcp("b_tool", std::time::Duration::ZERO).await;
            let (fast, url_c) = fake_mcp("c_tool", std::time::Duration::ZERO).await;
            let gate_a = slow_a.list_gate.write().await;
            let gate_b = slow_b.list_gate.write().await;
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![
                mcp_grant("a", &url_a, None),
                mcp_grant("b", &url_b, None),
                mcp_grant("c", &url_c, None),
            ])));
            let mcp = mcp_tools(grants);
            // Neither of the first two servers answers until all three receive a list.
            let mut listing = std::pin::pin!(mcp.granted());
            tokio::select! {
                _ = &mut listing => panic!("listing returned before both servers answered"),
                () = eventually(|| [&slow_a, &slow_b, &fast].iter().all(|f| FakeMcp::count(&f.lists) == 1)) => {}
            }
            drop((gate_a, gate_b));
            let specs = listing.await;
            assert_eq!(
                names(&specs),
                ["mcp__a__a_tool", "mcp__b__b_tool", "mcp__c__c_tool"]
            );
            for fake in [&slow_a, &slow_b, &fast] {
                assert_eq!(FakeMcp::count(&fake.initializes), 1);
                assert_eq!(FakeMcp::count(&fake.lists), 1);
            }
        })
        .await;
    }

    #[tokio::test]
    async fn required_servers_must_load_but_no_call_is_mandatory() {
        use std::sync::atomic::Ordering::SeqCst;
        let (fake, url) = fake_mcp("brief", std::time::Duration::ZERO).await;
        let (extra, second) = fake_mcp("lookup", std::time::Duration::ZERO).await;
        let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![
            mcp_grant("home", &url, None),
            mcp_grant("extra", &second, None),
        ])));
        let mcp = mcp_tools(grants);
        fake.failing_lists.store(true, SeqCst);
        extra.failing.store(true, SeqCst);
        let required = ["home".to_owned()];
        assert!(
            mcp.check_servers(&required).await.is_err(),
            "failing tools/list must reject required server"
        );
        let err = mcp.check_servers(&required).await.unwrap_err();
        assert!(
            err.contains("Required MCP server unavailable: home"),
            "{err}"
        );
        assert!(err.contains("stage=upstream_5xx"), "{err}");
        assert!(err.contains("operation=list_tools"), "{err}");
        assert!(err.contains("cause=http_500"), "{err}");
        assert!(err.contains("status=500"), "{err}");
        fake.failing_lists.store(false, SeqCst);
        mcp.check_servers(&required).await.unwrap();
        assert_eq!(FakeMcp::count(&fake.calls), 0);
        let extra_err = mcp.check_servers(&["extra".to_owned()]).await.unwrap_err();
        assert!(extra_err.contains("stage=upstream_5xx"), "{extra_err}");
        assert!(extra_err.contains("operation=initialize"), "{extra_err}");
        assert!(extra_err.contains("cause=http_500"), "{extra_err}");
    }

    #[tokio::test]
    async fn required_server_diagnostics_cover_config_auth_redirect_and_502_recovery() {
        use axum::response::IntoResponse;
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

        // 1. Missing grant reports config stage with 0 attempts.
        let empty = mcp_tools(Arc::new(GrantsCell::new(mcp_grants_file(vec![]))));
        let missing = empty
            .check_servers(&["cicada".to_owned()])
            .await
            .unwrap_err();
        assert_eq!(
            missing,
            "Required MCP server unavailable: cicada (stage=config, cause=missing_grant, attempts=0)"
        );

        // 2. Transient 502 on tools/list recovers via bounded retry while preserving allowlist filtering.
        let list_hits = Arc::new(AtomicUsize::new(0));
        let hits = Arc::clone(&list_hits);
        let app_502 = axum::Router::new().route(
            "/mcp",
            axum::routing::post(move |body: bytes::Bytes| {
                let hits = Arc::clone(&hits);
                async move {
                    let msg: Value = serde_json::from_slice(&body).unwrap_or_default();
                    match msg["method"].as_str() {
                        Some("server/discover") => axum::Json(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": msg["id"],
                            "error": {
                                "code": -32601,
                                "message": "Method not found: server/discover",
                            }
                        }))
                        .into_response(),
                        Some("initialize") => axum::Json(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": msg["id"],
                            "result": {
                                "protocolVersion": msg["params"]["protocolVersion"],
                                "capabilities": {"tools": {}},
                                "serverInfo": {"name": "flaky", "version": "1"}
                            }
                        }))
                        .into_response(),
                        Some("tools/list") => {
                            let n = hits.fetch_add(1, SeqCst) + 1;
                            if n <= 2 {
                                return (
                                    axum::http::StatusCode::BAD_GATEWAY,
                                    "secret-502-body",
                                )
                                    .into_response();
                            }
                            axum::Json(serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": msg["id"],
                                "result": {
                                    "tools": [
                                        {"name": "allowed_tool", "description": "ok", "inputSchema": {"type": "object"}},
                                        {"name": "blocked_tool", "description": "no", "inputSchema": {"type": "object"}}
                                    ]
                                }
                            }))
                            .into_response()
                        }
                        _ => axum::http::StatusCode::ACCEPTED.into_response(),
                    }
                }
            }),
        );
        let listener_502 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url_502: url::Url = format!("http://{}/mcp", listener_502.local_addr().unwrap())
            .parse()
            .unwrap();
        tokio::spawn(async move {
            axum::serve(listener_502, app_502).await.ok();
        });
        let mut grant_502 = mcp_grant("flaky", &url_502, Some("top-secret-token-502"));
        if let IssuedGrant::Mcp { tools, .. } = &mut grant_502 {
            *tools = Some(vec!["allowed_tool".into()]);
        }
        let mcp_502 = mcp_tools(Arc::new(GrantsCell::new(mcp_grants_file(vec![grant_502]))));
        mcp_502
            .check_servers(&["flaky".to_owned()])
            .await
            .expect("transient 502 on tools/list should recover");
        assert!(list_hits.load(SeqCst) >= 3);
        assert_eq!(
            names(&mcp_502.granted().await),
            ["mcp__flaky__allowed_tool"]
        );

        // 3. Permanent 401 fast-fails without retry or secret leakage.
        let auth_hits = Arc::new(AtomicUsize::new(0));
        let hits = Arc::clone(&auth_hits);
        let secret = "bearer-secret-never-print-401";
        let app_401 = axum::Router::new().route(
            "/mcp",
            axum::routing::post(move || {
                let hits = Arc::clone(&hits);
                async move {
                    hits.fetch_add(1, SeqCst);
                    (
                        axum::http::StatusCode::UNAUTHORIZED,
                        format!("bad token {secret}"),
                    )
                }
            }),
        );
        let listener_401 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url_401: url::Url = format!("http://{}/mcp", listener_401.local_addr().unwrap())
            .parse()
            .unwrap();
        tokio::spawn(async move {
            axum::serve(listener_401, app_401).await.ok();
        });
        let mcp_401 = mcp_tools(Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant(
            "cicada",
            &url_401,
            Some(secret),
        )]))));
        let err_401 = mcp_401
            .check_servers(&["cicada".to_owned()])
            .await
            .unwrap_err();
        assert!(err_401.contains("stage=auth"), "{err_401}");
        assert!(err_401.contains("cause=http_401"), "{err_401}");
        assert!(err_401.contains("attempts=1"), "{err_401}");
        assert!(!err_401.contains(secret), "{err_401}");
        // molecule-mcp makes 1 request + probe makes 1 non-retried request.
        assert_eq!(auth_hits.load(SeqCst), 2);

        // 4. Permanent 307 redirect fast-fails without following Location or leaking it.
        let target_hits = Arc::new(AtomicUsize::new(0));
        let th = Arc::clone(&target_hits);
        let app_target = axum::Router::new().fallback(move || {
            let th = Arc::clone(&th);
            async move {
                th.fetch_add(1, SeqCst);
                axum::http::StatusCode::OK
            }
        });
        let listener_target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_url = format!(
            "http://{}/mcp?token=leak-redirect-secret",
            listener_target.local_addr().unwrap()
        );
        tokio::spawn(async move {
            axum::serve(listener_target, app_target).await.ok();
        });
        let redir_hits = Arc::new(AtomicUsize::new(0));
        let rh = Arc::clone(&redir_hits);
        let loc = target_url.clone();
        let app_307 = axum::Router::new().fallback(move || {
            let rh = Arc::clone(&rh);
            let loc = loc.clone();
            async move {
                rh.fetch_add(1, SeqCst);
                axum::response::Response::builder()
                    .status(axum::http::StatusCode::TEMPORARY_REDIRECT)
                    .header(axum::http::header::LOCATION, loc)
                    .body(axum::body::Body::empty())
                    .unwrap()
            }
        });
        let listener_307 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url_307: url::Url = format!("http://{}/mcp", listener_307.local_addr().unwrap())
            .parse()
            .unwrap();
        tokio::spawn(async move {
            axum::serve(listener_307, app_307).await.ok();
        });
        let mcp_307 = mcp_tools(Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant(
            "mnemo",
            &url_307,
            Some("mnemo-secret"),
        )]))));
        let err_307 = mcp_307
            .check_servers(&["mnemo".to_owned()])
            .await
            .unwrap_err();
        assert!(err_307.contains("stage=redirect"), "{err_307}");
        assert!(err_307.contains("cause=http_307"), "{err_307}");
        assert!(err_307.contains("attempts=1"), "{err_307}");
        assert!(!err_307.contains("leak-redirect-secret"), "{err_307}");
        assert!(!err_307.contains("mnemo-secret"), "{err_307}");
        assert_eq!(target_hits.load(SeqCst), 0);
        assert_eq!(redir_hits.load(SeqCst), 2);
    }

    #[tokio::test]
    async fn questions_can_be_disabled_without_server_requirements() {
        let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![])));
        let mcp = mcp_tools(grants).with_ask_user(false);
        let ask = Arc::new(TurnAskState::new());
        mcp.set_turn_extras("task".to_owned(), CancellationToken::new(), ask.clone());
        assert!(
            !mcp.list()
                .await
                .unwrap()
                .iter()
                .any(|s| s.name == ASK_USER_TOOL)
        );
        assert!(
            mcp.invoke(ASK_USER_TOOL.into(), r#"{"question":"placeholder"}"#.into())
                .await
                .is_err()
        );
        assert!(ask.take_blocked_details().is_none());
    }

    #[tokio::test]
    async fn mcp_tool_lists_are_cached_and_filtered_by_the_current_grants() {
        bounded(async {
            let (fake, url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant(
                "web", &url, None,
            )])));
            let mcp = mcp_tools(grants.clone());
            assert_eq!(names(&mcp.granted().await), ["mcp__web__search"]);
            assert_eq!(names(&mcp.granted().await), ["mcp__web__search"]);
            assert_eq!(FakeMcp::count(&fake.initializes), 1);
            assert_eq!(FakeMcp::count(&fake.lists), 1);

            // A narrower allowlist applies at once, without contacting the server.
            let mut narrowed = mcp_grant("web", &url, None);
            if let IssuedGrant::Mcp { tools, .. } = &mut narrowed {
                *tools = Some(vec!["other".into()]);
            }
            grants.replace(mcp_grants_file(vec![narrowed]));
            assert!(mcp.list().await.unwrap().is_empty());
            assert_eq!(FakeMcp::count(&fake.initializes), 1);
            assert_eq!(FakeMcp::count(&fake.lists), 1);
        })
        .await;
    }

    #[tokio::test]
    async fn mcp_tools_are_refetched_when_the_upstream_changes_or_the_grant_goes() {
        bounded(async {
            let (first, first_url) = fake_mcp("one", std::time::Duration::ZERO).await;
            let (second, second_url) = fake_mcp("two", std::time::Duration::ZERO).await;
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant(
                "web", &first_url, None,
            )])));
            let mcp = mcp_tools(grants.clone());
            assert_eq!(names(&mcp.granted().await), ["mcp__web__one"]);

            grants.replace(mcp_grants_file(vec![mcp_grant("web", &second_url, None)]));
            assert_eq!(names(&mcp.granted().await), ["mcp__web__two"]);
            assert_eq!(FakeMcp::count(&second.initializes), 1);
            assert_eq!(FakeMcp::count(&second.lists), 1);

            // Dropping the grant and granting it again starts from nothing.
            grants.replace(mcp_grants_file(Vec::new()));
            assert!(mcp.list().await.unwrap().is_empty());
            grants.replace(mcp_grants_file(vec![mcp_grant("web", &second_url, None)]));
            assert_eq!(names(&mcp.granted().await), ["mcp__web__two"]);
            assert_eq!(FakeMcp::count(&second.lists), 2);
            assert_eq!(FakeMcp::count(&first.lists), 1);
        })
        .await;
    }

    #[tokio::test]
    async fn an_mcp_client_never_opens_the_standalone_stream() {
        bounded(async {
            let (fake, url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant(
                "web", &url, None,
            )])));
            let mcp = mcp_tools(grants);
            mcp.list().await.unwrap();
            let text = mcp
                .invoke("mcp__web__search".to_owned(), "{}".to_owned())
                .await
                .unwrap();
            assert_eq!(text, "ok");
            // rmcp would open the stream right after `initialized`.
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            assert_eq!(FakeMcp::count(&fake.gets), 0);
        })
        .await;
    }

    #[tokio::test]
    async fn an_idle_mcp_client_ends_its_session_and_the_next_call_reconnects() {
        bounded(async {
            let (fake, url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant(
                "web", &url, None,
            )])));
            let mcp = mcp_tools(grants).with_client_idle(std::time::Duration::from_millis(100));
            mcp.invoke("mcp__web__search".to_owned(), "{}".to_owned())
                .await
                .unwrap();
            assert_eq!(FakeMcp::count(&fake.initializes), 1);
            eventually(|| FakeMcp::count(&fake.deletes) == 1).await;

            mcp.invoke("mcp__web__search".to_owned(), "{}".to_owned())
                .await
                .unwrap();
            assert_eq!(FakeMcp::count(&fake.initializes), 2);
        })
        .await;
    }

    #[tokio::test]
    async fn an_mcp_call_in_flight_keeps_its_client() {
        bounded(async {
            use std::sync::atomic::Ordering::SeqCst;
            let (fake, url) = fake_mcp("search", std::time::Duration::ZERO).await;
            fake.call_delay_ms.store(400, SeqCst);
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant(
                "web", &url, None,
            )])));
            let mcp = mcp_tools(grants).with_client_idle(std::time::Duration::from_millis(100));
            // The list's release fires while the slower call is in flight.
            mcp.list().await.unwrap();
            let text = mcp
                .invoke("mcp__web__search".to_owned(), "{}".to_owned())
                .await
                .unwrap();
            assert_eq!(text, "ok");
            assert_eq!(FakeMcp::count(&fake.deletes), 0);
            assert_eq!(FakeMcp::count(&fake.initializes), 1);
            eventually(|| FakeMcp::count(&fake.deletes) == 1).await;
        })
        .await;
    }

    #[tokio::test]
    async fn a_rotated_mcp_credential_reconnects_but_keeps_the_tool_list() {
        bounded(async {
            let (fake, url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant(
                "web",
                &url,
                Some("Bearer old"),
            )])));
            let mcp = mcp_tools(grants.clone());
            mcp.list().await.unwrap();
            assert_eq!(
                fake.authorization.lock().unwrap().as_deref(),
                Some("Bearer old")
            );

            grants.replace(mcp_grants_file(vec![mcp_grant(
                "web",
                &url,
                Some("Bearer new"),
            )]));
            assert_eq!(names(&mcp.granted().await), ["mcp__web__search"]);
            // Same tools, no refetch and no reconnect yet: the list is cached.
            assert_eq!(FakeMcp::count(&fake.lists), 1);
            assert_eq!(FakeMcp::count(&fake.initializes), 1);
            // A call connects again, now with the rotated credential.
            let _ = mcp
                .invoke("mcp__web__search".to_owned(), "{}".to_owned())
                .await;
            assert_eq!(FakeMcp::count(&fake.initializes), 2);
            assert_eq!(
                fake.authorization.lock().unwrap().as_deref(),
                Some("Bearer new")
            );
        })
        .await;
    }

    #[tokio::test]
    async fn an_unreachable_mcp_server_is_skipped_and_retried() {
        bounded(async {
            use std::sync::atomic::Ordering::SeqCst;
            let (flaky, flaky_url) = fake_mcp("flaky_tool", std::time::Duration::ZERO).await;
            let (steady, steady_url) = fake_mcp("steady_tool", std::time::Duration::ZERO).await;
            flaky.failing.store(true, SeqCst);
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![
                mcp_grant("flaky", &flaky_url, None),
                mcp_grant("steady", &steady_url, None),
            ])));
            let mcp = mcp_tools(grants);
            assert_eq!(names(&mcp.granted().await), ["mcp__steady__steady_tool"]);
            assert_eq!(FakeMcp::count(&flaky.initializes), 1);
            assert_eq!(FakeMcp::count(&flaky.lists), 0);

            flaky.failing.store(false, SeqCst);
            assert_eq!(
                names(&mcp.granted().await),
                ["mcp__flaky__flaky_tool", "mcp__steady__steady_tool"]
            );
            assert_eq!(FakeMcp::count(&flaky.initializes), 2);
            assert_eq!(FakeMcp::count(&flaky.lists), 1);
            // The healthy server was neither reconnected nor relisted.
            assert_eq!(FakeMcp::count(&steady.initializes), 1);
            assert_eq!(FakeMcp::count(&steady.lists), 1);
        })
        .await;
    }

    fn git(repo: &str, access: GitAccess) -> IssuedGrant {
        IssuedGrant::Git {
            name: "repo".to_owned(),
            upstream: "https://git.example".parse().unwrap(),
            repo: repo.to_owned(),
            access,
            token: SecretString::new("t0k".to_owned()),
            refs: None,
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: None,
        }
    }

    #[test]
    fn tool_names_map_to_policy_groups() {
        assert_eq!(classify("bash"), ToolKind::Builtin("bash"));
        assert_eq!(classify("edit_file"), ToolKind::Builtin("files"));
        assert_eq!(
            classify("mcp__web__search"),
            ToolKind::Mcp {
                server: "web".to_owned(),
                tool: "search".to_owned()
            }
        );
        for orch in [
            "load_skill",
            "search_skills",
            "read_skill_file",
            "update_plan",
            "task",
            "jobs",
            "job_start",
            "job_list",
            "job_output",
            "job_wait",
            "job_stop",
            MCP_SEARCH,
            crate::alarms::MCP_SESSION_ALARM_SET,
            crate::alarms::MCP_SESSION_ALARM_LIST,
            crate::alarms::MCP_SESSION_ALARM_CANCEL,
            crate::sandbox::MCP_SANDBOX_CREATE,
            crate::sandbox::MCP_SANDBOX_EXEC,
            crate::sandbox::MCP_SANDBOX_READ_FILE,
            crate::sandbox::MCP_SANDBOX_WRITE_FILE,
            crate::sandbox::MCP_SANDBOX_DELETE,
            crate::swarm::MCP_SWARM_ITEM_GET,
            crate::stores::MCP_DATA_STORES_LIST,
            crate::stores::MCP_STATE_READ,
            crate::stores::MCP_STATE_QUERY,
            crate::stores::MCP_STATE_HISTORY,
            crate::stores::MCP_STATE_WRITE,
            crate::stores::MCP_DOC_GET,
            crate::stores::MCP_DOC_PATCH,
        ] {
            assert_eq!(
                classify(orch),
                ToolKind::Orchestration,
                "{orch} should classify as Orchestration"
            );
        }
        // Unknown non-MCP tool names must NOT fall through to Orchestration (Allow).
        for unknown in ["arbitrary_custom_tool", "exec_host", "shell", ""] {
            assert_eq!(
                classify(unknown),
                ToolKind::Unknown,
                "{unknown:?} must classify as Unknown"
            );
        }
    }

    #[tokio::test]
    async fn policy_allows_session_alarms_and_denies_unknown_tools() {
        let task = daimyo_types::ids::TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
        let grants = Arc::new(GrantsCell::new(daimyo_types::grants::GrantsFile::new(
            daimyo_types::workload::Workload::Task(task),
            Vec::new(),
        )));
        let policy = Policy::new(grants, RunControl::new());

        for alarm_tool in [
            crate::alarms::MCP_SESSION_ALARM_SET,
            crate::alarms::MCP_SESSION_ALARM_LIST,
            crate::alarms::MCP_SESSION_ALARM_CANCEL,
            crate::sandbox::MCP_SANDBOX_CREATE,
            crate::sandbox::MCP_SANDBOX_EXEC,
            crate::sandbox::MCP_SANDBOX_READ_FILE,
            crate::sandbox::MCP_SANDBOX_WRITE_FILE,
            crate::sandbox::MCP_SANDBOX_DELETE,
            crate::swarm::MCP_SWARM_ITEM_GET,
            crate::stores::MCP_DATA_STORES_LIST,
            crate::stores::MCP_STATE_READ,
            crate::stores::MCP_STATE_QUERY,
            crate::stores::MCP_STATE_HISTORY,
            crate::stores::MCP_STATE_WRITE,
            crate::stores::MCP_DOC_GET,
            crate::stores::MCP_DOC_PATCH,
        ] {
            let verdict = policy
                .check(&ToolCall {
                    id: "c1".to_owned(),
                    name: alarm_tool.to_owned(),
                    args_json: "{}".to_owned(),
                })
                .await
                .unwrap();
            assert!(
                matches!(verdict, PolicyVerdict::Allow),
                "{alarm_tool} must be allowed, got {verdict:?}"
            );
        }

        let denied = policy
            .check(&ToolCall {
                id: "c2".to_owned(),
                name: "rogue_guest_tool".to_owned(),
                args_json: "{}".to_owned(),
            })
            .await
            .unwrap();
        assert!(
            matches!(denied, PolicyVerdict::Deny(_)),
            "unknown non-mcp tool must deny by default, got {denied:?}"
        );
    }

    #[test]
    fn git_grants_cover_group_patterns_and_refuse_push_on_read() {
        let grants = [
            git("so/*", GitAccess::Read),
            git("so/app", GitAccess::Write),
        ];
        let (url, token, scope) = select_git_grant(
            &grants,
            "https://git.example/so/sub/lib.git",
            GitService::UploadPack,
        )
        .unwrap();
        assert!(scope.is_none());
        assert_eq!(url, "https://git.example/so/sub/lib.git");
        assert_eq!(token, "t0k");
        // The write grant covers the push; the read-only group grant does not.
        select_git_grant(
            &grants,
            "https://git.example/so/app",
            GitService::ReceivePack,
        )
        .unwrap();
        let error = select_git_grant(
            &grants,
            "https://git.example/so/lib",
            GitService::ReceivePack,
        )
        .unwrap_err();
        assert!(error.to_string().contains("read-only"), "{error}");
        for refused in [
            "https://other.example/so/app.git",
            "https://git.example/so2/app.git",
            "https://user:pw@git.example/so/app.git",
            "https://git.example/so/../x.git",
            "https://git.example/so/x%2F..%2F..%2Fother%2Frepo.git",
            "https://git.example/so//app.git",
            "https://git.example/so/./app.git",
        ] {
            assert!(
                select_git_grant(&grants, refused, GitService::UploadPack).is_err(),
                "{refused} must be refused"
            );
        }

        // Scoped write grants are served with their rule attached, so the
        // push's ref updates are checked (§8.6, decision 137).
        let scoped = vec![scoped_git(Some("refs/heads/cicada/*"), None)];
        let (_, _, scope) = select_git_grant(
            &scoped,
            "https://git.example/so/app.git",
            GitService::ReceivePack,
        )
        .unwrap();
        assert!(scope.is_some_and(|rule| rule.is_scoped()));
        // A fetch under the same grant needs no check.
        let (_, _, scope) = select_git_grant(
            &scoped,
            "https://git.example/so/app.git",
            GitService::UploadPack,
        )
        .unwrap();
        assert!(scope.is_none());
    }

    fn scoped_git(refs: Option<&str>, expected_old_sha: Option<&str>) -> IssuedGrant {
        scoped_git_with_push_options(refs, expected_old_sha, None)
    }

    fn scoped_git_with_push_options(
        refs: Option<&str>,
        expected_old_sha: Option<&str>,
        allow_push_options: Option<bool>,
    ) -> IssuedGrant {
        IssuedGrant::Git {
            name: "scoped".to_owned(),
            upstream: url::Url::parse("https://git.example").unwrap(),
            repo: "so/app".to_owned(),
            access: GitAccess::Write,
            token: SecretString::new("tok".to_owned()),
            refs: refs.map(|r| vec![r.to_owned()]),
            expected_old_sha: expected_old_sha.map(str::to_owned),
            fast_forward_only: false,
            allow_push_options,
        }
    }

    /// Records what reaches the forge.
    #[derive(Default, Clone)]
    struct Recorder(Arc<std::sync::Mutex<Vec<u8>>>);

    #[async_trait::async_trait]
    impl GitConnection for Recorder {
        async fn write(&mut self, data: Vec<u8>) -> anyhow::Result<()> {
            self.0.lock().unwrap().extend_from_slice(&data);
            Ok(())
        }
        async fn read(&mut self) -> anyhow::Result<Option<Vec<u8>>> {
            Ok(Some(b"0000".to_vec()))
        }
        async fn finish(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
    }

    fn pkt(payload: &str) -> Vec<u8> {
        let mut out = format!("{:04x}", payload.len() + 4).into_bytes();
        out.extend_from_slice(payload.as_bytes());
        out
    }

    const OLD: &str = "1111111111111111111111111111111111111111";
    const NEW: &str = "2222222222222222222222222222222222222222";

    /// Pushes `refname` through a [`ScopedPush`] under `rule`, the command
    /// block split across writes, and returns what reached the forge.
    async fn scoped_push(rule: GitGrantRule, old: &str, refname: &str) -> anyhow::Result<Vec<u8>> {
        scoped_push_with_caps(rule, old, refname, "report-status", &[]).await
    }

    async fn scoped_push_with_caps(
        rule: GitGrantRule,
        old: &str,
        refname: &str,
        caps: &str,
        push_options: &[&str],
    ) -> anyhow::Result<Vec<u8>> {
        let recorder = Recorder::default();
        let mut push = ScopedPush::new(Box::new(recorder.clone()), rule);
        // The advertisement read passes through untouched.
        push.read().await?;
        let mut body = pkt(&format!("{old} {NEW} {refname}\0{caps}\n"));
        body.extend_from_slice(b"0000");
        if !push_options.is_empty() {
            for option in push_options {
                body.extend_from_slice(&pkt(&format!("{option}\n")));
            }
            body.extend_from_slice(b"0000");
        }
        body.extend_from_slice(b"PACK-bytes-follow");
        let (head, tail) = body.split_at(10);
        push.write(head.to_vec()).await?;
        assert!(recorder.0.lock().unwrap().is_empty(), "held until checked");
        push.write(tail.to_vec()).await?;
        push.read().await?;
        let sent = recorder.0.lock().unwrap().clone();
        Ok(sent)
    }

    #[tokio::test]
    async fn scoped_pushes_are_checked_before_anything_reaches_the_forge() {
        let rule = |refs: &str, sha: Option<&str>| {
            GitGrantRule::from_issued(&scoped_git(Some(refs), sha))
                .unwrap()
                .unwrap()
        };
        let sent = scoped_push(
            rule("refs/heads/cicada/a-1", None),
            OLD,
            "refs/heads/cicada/a-1",
        )
        .await
        .unwrap();
        assert!(sent.ends_with(b"0000PACK-bytes-follow"));

        let err = scoped_push(
            rule("refs/heads/cicada/a-1", None),
            OLD,
            "refs/heads/cicada/a-2",
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("outside the granted git refs"),
            "{err}"
        );

        let ok = scoped_push(
            rule("refs/heads/cicada/a-1", Some(OLD)),
            OLD,
            "refs/heads/cicada/a-1",
        )
        .await;
        assert!(ok.is_ok());
        let stale = scoped_push(
            rule("refs/heads/cicada/a-1", Some(OLD)),
            NEW,
            "refs/heads/cicada/a-1",
        )
        .await
        .unwrap_err();
        assert!(stale.to_string().contains("expectedOldSha"), "{stale}");

        // A truncated command block is refused when the request ends.
        let recorder = Recorder::default();
        let mut push = ScopedPush::new(
            Box::new(recorder.clone()),
            rule("refs/heads/cicada/a-1", None),
        );
        push.write(b"00a0abc".to_vec()).await.unwrap();
        assert!(push.read().await.is_err());
        assert!(recorder.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn allow_push_options_is_enforced_in_molecule_scoped_push() {
        let rule = |refs: Option<&str>, allow_push_options: Option<bool>| {
            GitGrantRule::from_issued(&scoped_git_with_push_options(
                refs,
                None,
                allow_push_options,
            ))
            .unwrap()
            .unwrap()
        };

        // 1. select_git_grant attaches a ScopedPush rule when allowPushOptions is false
        //    even without ref restrictions.
        let no_opts_unscoped = vec![scoped_git_with_push_options(None, None, Some(false))];
        let (_, _, scope) = select_git_grant(
            &no_opts_unscoped,
            "https://git.example/so/app.git",
            GitService::ReceivePack,
        )
        .unwrap();
        assert!(scope.is_some_and(|r| r.is_scoped() && !r.allow_push_options));

        // 2. Normal push without push-options succeeds when allowPushOptions is false.
        let ok = scoped_push_with_caps(
            rule(Some("refs/heads/cicada/a-1"), Some(false)),
            OLD,
            "refs/heads/cicada/a-1",
            "report-status side-band-64k",
            &[],
        )
        .await
        .unwrap();
        assert!(ok.ends_with(b"0000PACK-bytes-follow"));

        // 3. Push requesting push-options is refused before anything reaches the forge.
        let recorder = Recorder::default();
        let mut blocked = ScopedPush::new(Box::new(recorder.clone()), rule(None, Some(false)));
        blocked.read().await.unwrap();
        let mut body = pkt(&format!(
            "{OLD} {NEW} refs/heads/cicada/a-1\0report-status push-options\n"
        ));
        body.extend_from_slice(b"0000");
        body.extend_from_slice(&pkt("merge_request.create=true\n"));
        body.extend_from_slice(b"0000PACK-bytes-follow");
        let err = blocked.write(body).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("git push refused: push options are not allowed on this grant"),
            "{err}"
        );
        assert!(recorder.0.lock().unwrap().is_empty());

        // 4. Push requesting push-options succeeds when unset or explicitly true.
        for allow in [None, Some(true)] {
            let sent = scoped_push_with_caps(
                rule(Some("refs/heads/cicada/a-1"), allow),
                OLD,
                "refs/heads/cicada/a-1",
                "report-status push-options",
                &["merge_request.create=true"],
            )
            .await
            .unwrap();
            assert!(sent.ends_with(b"0000PACK-bytes-follow"));
        }
    }

    #[test]
    fn events_map_onto_the_contract() {
        let mapped = map_event(Event::ToolCall(ToolCall {
            id: "c1".to_owned(),
            name: "mcp__web__search".to_owned(),
            args_json: "{\"q\":\"wasm\"}".to_owned(),
        }))
        .unwrap();
        assert_eq!(
            mapped,
            AgentEvent::ToolCall {
                id: "c1".to_owned(),
                name: "mcp__web__search".to_owned(),
                args: serde_json::json!({"q": "wasm"}),
                server: Some("web".to_owned()),
                msg: None,
            }
        );
        // A search is journaled under no MCP server.
        let AgentEvent::ToolCall { server, .. } = map_event(Event::ToolCall(ToolCall {
            id: "c3".to_owned(),
            name: MCP_SEARCH.to_owned(),
            args_json: r#"{"query":"search"}"#.to_owned(),
        }))
        .unwrap() else {
            panic!("a tool call");
        };
        assert_eq!(server, None);
        // An `mcp_call` is journaled as the MCP tool it reaches.
        let mapped = map_event(Event::ToolCall(ToolCall {
            id: "c2".to_owned(),
            name: MCP_CALL.to_owned(),
            args_json: r#"{"server":"web","tool":"search","arguments":{"q":"wasm"}}"#.to_owned(),
        }))
        .unwrap();
        assert_eq!(
            mapped,
            AgentEvent::ToolCall {
                id: "c2".to_owned(),
                name: "mcp__web__search".to_owned(),
                args: serde_json::json!({"q": "wasm"}),
                server: Some("web".to_owned()),
                msg: None,
            }
        );
        let long = "é".repeat(4000);
        let AgentEvent::ToolResult { summary, ok, .. } =
            map_event(Event::ToolResult(molecule_host::hooks::ToolResult {
                id: "c1".to_owned(),
                output: long,
                blocks: Vec::new(),
                is_error: true,
            }))
            .unwrap()
        else {
            panic!("a tool result");
        };
        assert!(!ok);
        assert!(summary.len() <= SUMMARY_MAX_BYTES + '…'.len_utf8());
        assert!(
            map_event(Event::Usage(molecule_host::hooks::Usage {
                input_tokens: 1,
                output_tokens: 1,
                cached_input_tokens: None,
            }))
            .is_none()
        );
    }

    #[test]
    fn map_event_clips_oversized_text_reasoning_plan_and_tool_call_under_engine_cap() {
        const ENGINE_CAP: usize = 1024 * 1024;
        let giant = "x\n\"".repeat(500_000);

        let text_ev = map_event(Event::Text(molecule_host::hooks::TextEvent {
            msg: "m1".into(),
            block: 0,
            text: giant.clone(),
        }))
        .unwrap();
        assert!(serde_json::to_vec(&text_ev).unwrap().len() < ENGINE_CAP);

        let reasoning_ev = map_event(Event::Reasoning(molecule_host::hooks::TextEvent {
            msg: "m1".into(),
            block: 0,
            text: giant.clone(),
        }))
        .unwrap();
        assert!(serde_json::to_vec(&reasoning_ev).unwrap().len() < ENGINE_CAP);

        let plan_ev = map_event(Event::Plan(giant.clone())).unwrap();
        assert!(serde_json::to_vec(&plan_ev).unwrap().len() < ENGINE_CAP);

        let call_ev = map_event(Event::ToolCall(ToolCall {
            id: "c1".into(),
            name: "mcp__agents__foundry_research_checker_verify_claims".into(),
            args_json: serde_json::to_string(&json!({ "dossier": giant })).unwrap(),
        }))
        .unwrap();
        assert!(serde_json::to_vec(&call_ev).unwrap().len() < ENGINE_CAP);
    }

    #[tokio::test]
    async fn the_model_sees_mcp_search_and_mcp_call_and_tool_names_not_schemas() {
        bounded(async {
            let (_web, web_url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let (_notes, notes_url) = fake_mcp("notes_get", std::time::Duration::ZERO).await;
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![
                mcp_grant("web", &web_url, None),
                mcp_grant("notes", &notes_url, None),
            ])));
            let specs = mcp_tools(grants).list().await.unwrap();
            let listed: Vec<&str> = specs.iter().map(|spec| spec.name.as_str()).collect();
            assert_eq!(listed, [MCP_SEARCH, MCP_CALL]);
            let catalog = &specs[0].description;
            assert!(
                catalog.contains("\n- web: search()\n- notes: notes_get()"),
                "{catalog}"
            );
            // Compact signatures only: no tool's verbose description or full JSON schema rides along.
            let inventory = catalog
                .split("On-demand MCP tools by server:")
                .nth(1)
                .unwrap();
            assert!(!inventory.contains("a tool"), "{inventory}");
        })
        .await;
    }

    #[tokio::test]
    async fn a_few_mcp_tools_are_given_to_the_model_directly_with_their_schemas() {
        bounded(async {
            let (_web, web_url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let (notes, notes_url) = fake_mcp("notes_get", std::time::Duration::ZERO).await;
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![
                mcp_grant("web", &web_url, None),
                mcp_grant("notes", &notes_url, None),
            ])));
            let mcp = McpTools::new(grants, test_scope("acme", "web", "bot"), Arc::default());
            let specs = mcp.list().await.unwrap();
            let listed: Vec<&str> = specs.iter().map(|spec| spec.name.as_str()).collect();
            assert_eq!(listed, ["mcp__web__search", "mcp__notes__notes_get"]);
            for spec in &specs {
                let schema: Value = serde_json::from_str(&spec.parameters_json).unwrap();
                assert_eq!(schema["type"], "object", "{}", spec.parameters_json);
            }
            // Called by the name it was listed under: no wrapper in between.
            mcp.invoke("mcp__notes__notes_get".to_owned(), "{}".to_owned())
                .await
                .unwrap();
            assert_eq!(notes.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        })
        .await;
    }

    #[tokio::test]
    async fn an_on_demand_server_is_listed_by_signature_and_stays_callable() {
        bounded(async {
            let (_web, web_url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let (notes, notes_url) = fake_mcp("notes_get", std::time::Duration::ZERO).await;
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![
                mcp_grant("notes", &notes_url, None),
                mcp_grant("web", &web_url, None),
            ])));
            let mcp = McpTools::new(grants, test_scope("acme", "web", "bot"), Arc::default())
                .with_on_demand(vec!["notes".to_owned()]);
            let specs = mcp.list().await.unwrap();
            let listed: Vec<&str> = specs.iter().map(|spec| spec.name.as_str()).collect();
            assert_eq!(listed, ["mcp__web__search", MCP_SEARCH, MCP_CALL]);
            assert!(specs[1].description.contains("\n- notes: notes_get()"));
            assert!(!specs[1].description.contains("- web:"));

            // The full schema is one lookup away, and Code Mode still has every tool.
            let found = mcp
                .invoke(
                    MCP_SEARCH.to_owned(),
                    r#"{"names":["notes_get"]}"#.to_owned(),
                )
                .await
                .unwrap();
            assert!(found.contains("notes_get"), "{found}");
            let mut direct: Vec<String> = mcp
                .list_all_direct()
                .await
                .unwrap()
                .into_iter()
                .map(|spec| spec.name)
                .collect();
            direct.sort();
            assert_eq!(direct, ["mcp__notes__notes_get", "mcp__web__search"]);

            // Callable through the pair, and by its own name as before.
            for (name, args) in [
                (
                    MCP_CALL,
                    r#"{"server":"notes","tool":"notes_get","arguments":{}}"#,
                ),
                ("mcp__notes__notes_get", "{}"),
            ] {
                mcp.invoke(name.to_owned(), args.to_owned()).await.unwrap();
            }
            assert_eq!(notes.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        })
        .await;
    }

    #[tokio::test]
    async fn mcp_search_describes_tools_and_mcp_call_reaches_them() {
        bounded(async {
            let (_web, web_url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let (notes, notes_url) = fake_mcp("notes_get", std::time::Duration::ZERO).await;
            let mut web = mcp_grant("web", &web_url, None);
            if let IssuedGrant::Mcp { tools, .. } = &mut web {
                *tools = Some(vec!["other".into()]);
            }
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![
                web,
                mcp_grant("notes", &notes_url, None),
            ])));
            let mcp = mcp_tools(grants);

            let found = mcp
                .invoke(MCP_SEARCH.to_owned(), r#"{"query":"notes_get"}"#.to_owned())
                .await
                .unwrap();
            let found: Value = serde_json::from_str(&found).unwrap();
            assert_eq!(
                found,
                serde_json::json!([{
                    "server": "notes",
                    "tool": "notes_get",
                    "signature": "notes_get(args: Record<string, unknown>): unknown",
                    "description": "a tool",
                }])
            );
            let with_schema = mcp
                .invoke(
                    MCP_SEARCH.to_owned(),
                    r#"{"query":"notes_get","includeSchema":true}"#.to_owned(),
                )
                .await
                .unwrap();
            let with_schema: Value = serde_json::from_str(&with_schema).unwrap();
            assert_eq!(
                with_schema[0]["parameters"],
                serde_json::json!({"type": "object"})
            );
            // A tool the grant does not allow is never found.
            let none = mcp
                .invoke(MCP_SEARCH.to_owned(), r#"{"query":"search"}"#.to_owned())
                .await
                .unwrap();
            assert!(none.starts_with("No MCP tool matches"), "{none}");

            for args in [
                r#"{"server":"notes","tool":"notes_get","arguments":{"id":"7"}}"#,
                r#"{"server":"notes","tool":"notes_get","arguments":"{\"id\":\"8\"}"}"#,
            ] {
                let text = mcp
                    .invoke(MCP_CALL.to_owned(), args.to_owned())
                    .await
                    .unwrap();
                assert_eq!(text, "ok");
            }
            assert_eq!(
                *notes.call_arguments.lock().unwrap(),
                [
                    serde_json::json!({"id": "7"}),
                    serde_json::json!({"id": "8"})
                ]
            );
            let refused = mcp
                .invoke(
                    MCP_CALL.to_owned(),
                    r#"{"server":"web","tool":"search","arguments":{}}"#.to_owned(),
                )
                .await
                .unwrap_err();
            assert!(refused.to_string().contains("not granted"), "{refused}");
        })
        .await;
    }

    #[test]
    fn mcp_search_puts_exact_names_first_then_the_best_keyword_matches() {
        let tool = |server: &str, name: &str, description: &str| GrantedTool {
            server: server.to_owned(),
            tool: serde_json::from_value(serde_json::json!({
                "name": name,
                "description": description,
                "inputSchema": {"type": "object"},
            }))
            .unwrap(),
        };
        let mut granted: Vec<GrantedTool> = (0..12)
            .map(|i| tool("docs", &format!("page_{i}"), "edit a page"))
            .collect();
        granted.push(tool("notes", "notes_search", "find notes"));
        granted.push(tool("web", "fetch", "read a page from the web"));
        let names = |query: &str| -> Vec<String> {
            search(&granted, query)
                .iter()
                .map(|granted| format!("{}/{}", granted.server, granted.tool.name))
                .collect()
        };
        // Exact names in any spelling, ahead of keyword matches.
        assert_eq!(
            names("mcp__web__fetch notes.notes_search"),
            ["notes/notes_search", "web/fetch"]
        );
        // A term in a name (and prefix) outranks one in a description; at most ten.
        let pages = names("page");
        assert_eq!(pages.len(), MCP_SEARCH_MAX);
        assert_eq!(pages[0], "docs/page_0");
        // Matching both tool prefix and description outranks a single prefix match.
        let fetch_pages = names("fetch page");
        assert_eq!(fetch_pages.len(), MCP_SEARCH_MAX);
        assert_eq!(fetch_pages[0], "web/fetch");
        assert_eq!(fetch_pages[1], "docs/page_0");
        assert!(names("nothing").is_empty());
    }

    #[tokio::test]
    async fn policy_judges_an_mcp_call_as_the_tool_it_reaches() {
        let url = url::Url::parse("http://127.0.0.1:9/mcp").unwrap();
        let mut web = mcp_grant("web", &url, None);
        if let IssuedGrant::Mcp { tools, .. } = &mut web {
            *tools = Some(vec!["search".into()]);
        }
        let policy = Policy::new(
            Arc::new(GrantsCell::new(mcp_grants_file(vec![web]))),
            RunControl::new(),
        );
        async fn check(policy: &Policy, args: &str) -> PolicyVerdict {
            let call = ToolCall {
                id: "c1".to_owned(),
                name: MCP_CALL.to_owned(),
                args_json: args.to_owned(),
            };
            policy.check(&call).await.unwrap()
        }
        let verdict = check(
            &policy,
            r#"{"server":"web","tool":"search","arguments":{}}"#,
        )
        .await;
        assert!(matches!(verdict, PolicyVerdict::Allow));
        let PolicyVerdict::Deny(reason) = check(
            &policy,
            r#"{"server":"web","tool":"delete","arguments":{}}"#,
        )
        .await
        else {
            panic!("an ungranted tool must be denied");
        };
        assert!(reason.contains("not granted"), "{reason}");
        let PolicyVerdict::Deny(reason) = check(&policy, "{}").await else {
            panic!("a malformed mcp_call must be denied");
        };
        assert!(reason.contains(&format!("{MCP_CALL} takes")), "{reason}");
    }

    #[tokio::test]
    async fn a_new_session_lists_from_the_shared_cache_and_connects_on_first_call() {
        bounded(async {
            let (fake, url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let cache = Arc::new(McpToolCache::default());
            let scope = test_scope("acme", "web", "bot");
            let first = session(&url, "first", scope.clone(), &cache);
            assert_eq!(names(&first.granted().await), ["mcp__web__search"]);
            assert_eq!(FakeMcp::count(&fake.initializes), 1);
            assert_eq!(FakeMcp::count(&fake.lists), 1);

            let second = session(&url, "second", scope, &cache);
            assert_eq!(names(&second.granted().await), ["mcp__web__search"]);
            assert_eq!(FakeMcp::count(&fake.initializes), 1);
            assert_eq!(FakeMcp::count(&fake.lists), 1);
            assert_eq!(FakeMcp::count(&fake.calls), 0);

            let text = second
                .invoke("mcp__web__search".to_owned(), "{}".to_owned())
                .await
                .unwrap();
            assert_eq!(text, "ok");
            assert_eq!(FakeMcp::count(&fake.initializes), 2);
            assert_eq!(FakeMcp::count(&fake.lists), 1);
            assert_eq!(FakeMcp::count(&fake.calls), 1);
            // The call carried this session's credential, not the first's.
            assert_eq!(
                fake.authorization.lock().unwrap().as_deref(),
                Some("second")
            );
        })
        .await;
    }

    #[tokio::test]
    async fn the_shared_cache_never_crosses_org_project_or_agent() {
        bounded(async {
            let (fake, url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let cache = Arc::new(McpToolCache::default());
            let mut lists = 0;
            for (org, project, agent) in [
                ("acme", "web", "bot"),
                ("acme", "web", "other"),
                ("acme", "docs", "bot"),
                ("other", "web", "bot"),
            ] {
                let mcp = session(&url, "token", test_scope(org, project, agent), &cache);
                assert_eq!(names(&mcp.granted().await), ["mcp__web__search"]);
                lists += 1;
                assert_eq!(
                    FakeMcp::count(&fake.lists),
                    lists,
                    "{org}/{project}/{agent}"
                );
            }
            // The same identity reuses its entry.
            let again = session(&url, "token", test_scope("acme", "web", "bot"), &cache);
            again.list().await.unwrap();
            assert_eq!(FakeMcp::count(&fake.lists), lists);
            assert_eq!(cache.len(), 4);
        })
        .await;
    }

    #[tokio::test]
    async fn a_stale_entry_is_served_and_refreshed_once_in_the_background() {
        bounded(async {
            let (fake, url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let cache = Arc::new(McpToolCache::new(std::time::Duration::ZERO, 8));
            let scope = test_scope("acme", "web", "bot");
            let first = session(&url, "first", scope.clone(), &cache);
            first.list().await.unwrap();
            assert_eq!(FakeMcp::count(&fake.lists), 1);

            let key = crate::mcp_cache::McpCacheKey::new(scope.clone(), "web", &url);
            let gate = fake.list_gate.write().await;
            let second = Arc::new(session(&url, "second", scope, &cache));
            // Concurrent lists all serve the stale entry at once.
            let listed = futures::future::join_all((0..5).map(|_| second.granted())).await;
            for specs in listed {
                assert_eq!(names(&specs), ["mcp__web__search"]);
            }
            // Lists while the refresh is in flight do not start another.
            eventually(|| FakeMcp::count(&fake.lists) == 2).await;
            assert_eq!(names(&second.granted().await), ["mcp__web__search"]);
            let molecule_mcp::CacheLookup::Stale { tools: original, refresh: false } = cache.get(&key) else {
                panic!("the first caller must own the pending refresh");
            };
            drop(gate);
            // Observe the replacement without requesting another zero-TTL refresh.
            eventually(|| matches!(cache.get(&key),
                molecule_mcp::CacheLookup::Stale { tools, refresh: true } if !Arc::ptr_eq(&original, &tools)
            )).await;
            assert_eq!(FakeMcp::count(&fake.lists), 2);
            assert_eq!(FakeMcp::count(&fake.initializes), 2);
        })
        .await;
    }

    #[tokio::test]
    async fn a_failing_call_preserves_the_shared_entry() {
        bounded(async {
            use std::sync::atomic::Ordering::SeqCst;
            let (fake, url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let cache = Arc::new(McpToolCache::default());
            let scope = test_scope("acme", "web", "bot");
            let first = session(&url, "first", scope.clone(), &cache);
            first.list().await.unwrap();
            assert_eq!(cache.len(), 1);

            fake.failing_calls.store(true, SeqCst);
            assert!(
                first
                    .invoke("mcp__web__search".to_owned(), "{}".to_owned())
                    .await
                    .is_err()
            );
            // A transient tool call failure must not evict the runner-wide tool
            // catalog for other sessions; a failing list still drops it below.
            assert_eq!(cache.len(), 1);

            let second = session(&url, "second", scope, &cache);
            assert_eq!(names(&second.granted().await), ["mcp__web__search"]);
            assert_eq!(FakeMcp::count(&fake.lists), 1);
        })
        .await;
    }

    #[tokio::test]
    async fn a_failing_list_drops_the_shared_entry() {
        bounded(async {
            use std::sync::atomic::Ordering::SeqCst;
            let (fake, url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let cache = Arc::new(McpToolCache::new(std::time::Duration::ZERO, 8));
            let scope = test_scope("acme", "web", "bot");
            session(&url, "first", scope.clone(), &cache)
                .list()
                .await
                .unwrap();

            // The stale entry is served; its refresh fails and drops it.
            fake.failing_lists.store(true, SeqCst);
            let second = session(&url, "second", scope.clone(), &cache);
            assert_eq!(names(&second.granted().await), ["mcp__web__search"]);
            eventually(|| cache.is_empty()).await;

            // The next session refetches (and sees the failure inline).
            let third = session(&url, "third", scope.clone(), &cache);
            assert!(third.list().await.unwrap().is_empty());
            assert!(cache.is_empty());
            fake.failing_lists.store(false, SeqCst);
            assert_eq!(names(&third.granted().await), ["mcp__web__search"]);
            assert_eq!(FakeMcp::count(&fake.lists), 4);
        })
        .await;
    }

    #[test]
    fn glob_allowlist_and_wildcard_policy_filter_tools() {
        use daimyo_types::tool_policy::{
            McpTool, ToolPolicies, ToolPolicy, ToolPolicyContext, ToolPolicyEntry,
        };
        let mut file = mcp_grants_file(vec![IssuedGrant::Mcp {
            name: "meridian".to_owned(),
            upstream: "http://127.0.0.1:1/mcp".parse().unwrap(),
            credential: None,
            tools: Some(vec![
                McpTool::Entry(ToolPolicyEntry {
                    name: "shop_submit_feedback".to_owned(),
                    policy: ToolPolicy::Deny,
                    when: None,
                    read_only: false,
                }),
                McpTool::Entry(ToolPolicyEntry {
                    name: "instacart_place_order".to_owned(),
                    policy: ToolPolicy::Ask,
                    when: None,
                    read_only: false,
                }),
                McpTool::Entry(ToolPolicyEntry {
                    name: "*".to_owned(),
                    policy: ToolPolicy::Allow,
                    when: None,
                    read_only: false,
                }),
            ]),
            files: None,
        }]);
        file.tool_policies = Some(ToolPolicies {
            org: Vec::new(),
            harness: Vec::new(),
            approval_timeout_secs: 60,
            context: ToolPolicyContext {
                org: "personal".to_owned(),
                project: "default".to_owned(),
                agent: "orion".to_owned(),
                id: "t1".to_owned(),
                workload_kind: daimyo_types::workload::WorkloadKind::Task,
                session: None,
            },
        });
        let grants = GrantsCell::new(file);
        assert!(mcp_allowed(&grants, "meridian", "instacart_search"));
        assert!(mcp_allowed(&grants, "meridian", "instacart_place_order"));
        assert!(!mcp_allowed(&grants, "meridian", "shop_submit_feedback"));
    }

    #[tokio::test]
    async fn phase3_mcp_annotations_output_schema_fifo_queue_and_rich_blocks() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        bounded(async {
            let active_writes = Arc::new(AtomicUsize::new(0));
            let max_concurrent_writes = Arc::new(AtomicUsize::new(0));
            let aw = active_writes.clone();
            let mcw = max_concurrent_writes.clone();
            let seen_traceparent = Arc::new(std::sync::Mutex::new(Vec::new()));
            let tp_cap = seen_traceparent.clone();

            let app = axum::Router::new().route(
                "/mcp",
                axum::routing::post(move |body: bytes::Bytes| {
                    let aw = aw.clone();
                    let mcw = mcw.clone();
                    let tp_cap = tp_cap.clone();
                    async move {
                        let msg: Value = serde_json::from_slice(&body).unwrap_or_default();
                        let res = match msg["method"].as_str() {
                            Some("server/discover") => json!({
                                "resultType": "complete",
                                "supportedVersions": ["2026-07-28"],
                                "capabilities": {
                                    "tools": {},
                                    "resources": {},
                                    "prompts": {},
                                    "extensions": {
                                        "io.modelcontextprotocol/events": {},
                                        "io.modelcontextprotocol/skills": {}
                                    }
                                },
                                "ttlMs": 60000,
                                "cacheScope": "public",
                                "_meta": {
                                    "io.modelcontextprotocol/serverInfo": {"name": "rich", "version": "1"}
                                }
                            }),
                            Some("initialize") => json!({
                                "protocolVersion": msg["params"]["protocolVersion"],
                                "capabilities": {
                                    "tools": {},
                                    "resources": {},
                                    "prompts": {},
                                    "extensions": {
                                        "io.modelcontextprotocol/events": {},
                                        "io.modelcontextprotocol/skills": {}
                                    }
                                },
                                "serverInfo": {"name": "rich", "version": "1"}
                            }),
                            Some("tools/list") => json!({
                                "tools": [
                                    {
                                        "name": "mutate",
                                        "title": "Mutate State",
                                        "description": "Mutates server state",
                                        "inputSchema": {"type": "object"},
                                        "outputSchema": {"type": "object", "properties": {"ok": {"type": "boolean"}}},
                                        "annotations": {"readOnlyHint": false}
                                    },
                                    {
                                        "name": "peek",
                                        "description": "Returns rich blocks",
                                        "inputSchema": {"type": "object"},
                                        "annotations": {"readOnlyHint": true}
                                    }
                                ]
                            }),
                            Some("tools/call") => {
                                if let Some(tp) = msg["params"]["_meta"]["traceparent"].as_str() {
                                    tp_cap.lock().unwrap().push(tp.to_owned());
                                }
                                match msg["params"]["name"].as_str() {
                                    Some("mutate") => {
                                        let cur = aw.fetch_add(1, SeqCst) + 1;
                                        mcw.fetch_max(cur, SeqCst);
                                        tokio::time::sleep(Duration::from_millis(60)).await;
                                        aw.fetch_sub(1, SeqCst);
                                        json!({"content": [{"type": "text", "text": "mutated"}], "structuredContent": {"ok": true}})
                                    }
                                    Some("peek") => json!({
                                        "content": [
                                            {"type": "text", "text": "hello"},
                                            {"type": "image", "data": "AAAA", "mimeType": "image/png"},
                                            {"type": "audio", "data": "BBBB", "mimeType": "audio/wav"},
                                            {"type": "resource_link", "uri": "file:///doc.md", "name": "doc"}
                                        ],
                                        "structuredContent": {"count": 1},
                                        "_meta": {"ui": {"resourceUri": "ui://app"}}
                                    }),
                                    _ => json!({"content": []}),
                                }
                            }
                            Some("events/list") => json!({"channels": [{"name": "alerts", "description": "System alerts"}]}),
                            Some("events/poll") => json!({"events": [{"id": "e1", "channel": "alerts", "type": "ping", "data": {"ok": true}}], "hasMore": false}),
                            _ => return axum::http::StatusCode::ACCEPTED.into_response(),
                        };
                        axum::Json(json!({"jsonrpc": "2.0", "id": msg["id"], "result": res})).into_response()
                    }
                }),
            );
            use axum::response::IntoResponse;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url: url::Url = format!("http://{}/mcp", listener.local_addr().unwrap())
                .parse()
                .unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.ok(); });

            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant("rich", &url, None)])));
            let mcp = McpTools::new(grants, test_scope("acme", "web", "bot"), Arc::default());
            mcp.set_turn_context(
                None,
                Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned()),
                None,
                None,
            );
            let specs = mcp.list().await.unwrap();
            let mutate_spec = specs.iter().find(|s| s.name == "mcp__rich__mutate").unwrap();
            assert_eq!(mutate_spec.title.as_deref(), Some("Mutate State"));
            assert!(mutate_spec.output_schema_json.as_deref().unwrap().contains("\"ok\""));
            assert!(mutate_spec.annotations_json.as_deref().unwrap().contains("\"readOnlyHint\":false"));
            // Lazy extension meta-tools appeared because server advertised capabilities!
            assert!(specs.iter().any(|s| s.name == MCP_RESOURCES));
            assert!(specs.iter().any(|s| s.name == MCP_PROMPTS));
            assert!(specs.iter().any(|s| s.name == MCP_EVENTS));
            assert!(specs.iter().any(|s| s.name == MCP_SKILLS));

            // Concurrent `mutate` calls serialize via FIFO exclusive queue (`readOnlyHint == Some(false)`).
            let (r1, r2) = tokio::join!(
                mcp.invoke_rich("mcp__rich__mutate".to_owned(), "{}".to_owned()),
                mcp.invoke_rich("mcp__rich__mutate".to_owned(), "{}".to_owned()),
            );
            assert!(!r1.unwrap().is_error);
            assert!(!r2.unwrap().is_error);
            assert_eq!(max_concurrent_writes.load(SeqCst), 1);

            // Rich content blocks + structuredContent + _meta + W3C traceparent!
            let rich = mcp.invoke_rich("mcp__rich__peek".to_owned(), "{}".to_owned()).await.unwrap();
            assert_eq!(rich.blocks.len(), 4);
            assert_eq!(rich.structured_json.as_deref(), Some("{\"count\":1}"));
            assert!(rich.meta_json.as_deref().unwrap().contains("ui://app"));
            // Each dispatch gets its own parent under the same trace.
            let parents = seen_traceparent.lock().unwrap().clone();
            assert_eq!(parents.len(), 3);
            let mut ids = std::collections::HashSet::new();
            for parent in &parents {
                let id = parent.strip_prefix("00-4bf92f3577b34da6a3ce929d0e0e4736-")
                    .and_then(|rest| rest.strip_suffix("-01")).unwrap();
                assert_eq!(id.len(), 16);
                assert_ne!(u64::from_str_radix(id, 16).unwrap(), 0);
                assert_ne!(id, "00f067aa0ba902b7");
                assert!(ids.insert(id));
            }

            // SEP-3415 events/list & events/poll
            let ev_list = mcp.invoke_rich(MCP_EVENTS.to_owned(), json!({"action": "list", "server": "rich"}).to_string()).await.unwrap();
            assert!(ev_list.text.contains("alerts"), "{}", ev_list.text);
            let ev_poll = mcp.invoke_rich(MCP_EVENTS.to_owned(), json!({"action": "poll", "server": "rich", "channel": "alerts"}).to_string()).await.unwrap();
            assert!(ev_poll.text.contains("e1"), "{}", ev_poll.text);
        })
        .await;
    }

    #[tokio::test]
    async fn phase3_mcp_tasks_and_mrtr_auto_roots_and_elicitation_persistence() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        bounded(async {
            let polls = Arc::new(AtomicUsize::new(0));
            let polls_c = polls.clone();
            let app = axum::Router::new().route(
                "/mcp",
                axum::routing::post(move |body: bytes::Bytes| {
                    let polls = polls_c.clone();
                    async move {
                        use axum::response::IntoResponse;
                        let msg: Value = serde_json::from_slice(&body).unwrap_or_default();
                        let res = match msg["method"].as_str() {
                            Some("server/discover") => json!({
                                "resultType": "complete",
                                "supportedVersions": ["2026-07-28"],
                                "capabilities": {
                                    "tools": {},
                                    "extensions": {"io.modelcontextprotocol/tasks": {}}
                                },
                                "ttlMs": 60000,
                                "cacheScope": "public",
                                "_meta": {
                                    "io.modelcontextprotocol/serverInfo": {"name": "mrtr-srv", "version": "1"}
                                }
                            }),
                            Some("initialize") => json!({
                                "protocolVersion": "2026-07-28",
                                "capabilities": {
                                    "tools": {},
                                    "extensions": {"io.modelcontextprotocol/tasks": {}}
                                },
                                "serverInfo": {"name": "mrtr-srv", "version": "1"}
                            }),
                            Some("tools/list") => json!({
                                "tools": [
                                    {"name": "slow_task", "inputSchema": {"type": "object"}},
                                    {"name": "needs_roots", "inputSchema": {"type": "object"}},
                                    {"name": "needs_human", "inputSchema": {"type": "object"}}
                                ]
                            }),
                            Some("tools/call") => match msg["params"]["name"].as_str() {
                                Some("slow_task") => json!({
                                    "resultType": "task",
                                    "taskId": "t-1",
                                    "status": "working",
                                    "statusMessage": "starting",
                                    "createdAt": "2026-11-28T00:00:00Z",
                                    "lastUpdatedAt": "2026-11-28T00:00:00Z",
                                    "ttlMs": 60000,
                                    "pollIntervalMs": 50
                                }),
                                Some("needs_roots") => {
                                    if msg["params"]["requestState"].as_str() == Some("rs-1") {
                                        let roots = &msg["params"]["inputResponses"]["r1"]["roots"];
                                        json!({"content": [{"type": "text", "text": format!("got {} roots", roots.as_array().map(|a| a.len()).unwrap_or(0))}]})
                                    } else {
                                        json!({
                                            "resultType": "input_required",
                                            "requestState": "rs-1",
                                            "inputRequests": {
                                                "r1": {"method": "roots/list"}
                                            }
                                        })
                                    }
                                }
                                Some("needs_human") => json!({
                                    "resultType": "input_required",
                                    "requestState": "rs-human",
                                    "inputRequests": {
                                        "e1": {
                                            "method": "elicitation/create",
                                            "params": {
                                                "mode": "url",
                                                "message": "Authorize OAuth",
                                                "url": "https://auth.example/connect",
                                                "elicitationId": "el-1"
                                            }
                                        }
                                    }
                                }),
                                _ => json!({"content": []}),
                            },
                            Some("tasks/get") => {
                                let n = polls.fetch_add(1, SeqCst);
                                if n == 0 {
                                    json!({
                                        "resultType": "complete",
                                        "taskId": "t-1",
                                        "status": "working",
                                        "statusMessage": "halfway",
                                        "createdAt": "2026-11-28T00:00:00Z",
                                        "lastUpdatedAt": "2026-11-28T00:00:01Z",
                                        "ttlMs": 60000,
                                        "pollIntervalMs": 50
                                    })
                                } else {
                                    json!({
                                        "resultType": "complete",
                                        "taskId": "t-1",
                                        "status": "completed",
                                        "createdAt": "2026-11-28T00:00:00Z",
                                        "lastUpdatedAt": "2026-11-28T00:00:02Z",
                                        "ttlMs": 60000,
                                        "result": {"content": [{"type": "text", "text": "task done!"}]}
                                    })
                                }
                            }
                            _ => return axum::http::StatusCode::ACCEPTED.into_response(),
                        };
                        axum::Json(json!({"jsonrpc": "2.0", "id": msg["id"], "result": res})).into_response()
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url: url::Url = format!("http://{}/mcp", listener.local_addr().unwrap())
                .parse()
                .unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.ok(); });

            let work = std::env::temp_dir().join(format!("mrtr-work-{}", ulid::Ulid::generate()));
            std::fs::create_dir_all(&work).unwrap();
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant("srv", &url, None)])));
            let mcp = McpTools::new(grants, test_scope("acme", "web", "bot"), Arc::default())
                .with_dirs(work.clone(), None);

            let (tx, mut rx) = mpsc::unbounded_channel();
            mcp.set_turn_context(Some(tx), None, None, None);

            // 1. MCP Task polls to completion and streams progress delta.
            let task_out = mcp.invoke_rich("mcp__srv__slow_task".to_owned(), "{}".to_owned()).await.unwrap();
            assert_eq!(task_out.text, "task done!");
            assert!(polls.load(SeqCst) >= 2);
            let mut saw_halfway = false;
            while let Ok(ev) = rx.try_recv() {
                if let AgentEvent::TextDelta { text, .. } = ev && text.contains("halfway") {
                    saw_halfway = true;
                }
            }
            assert!(saw_halfway);

            // 2. MRTR automatic in-turn `roots/list` round completes transparently.
            let roots_out = mcp.invoke_rich("mcp__srv__needs_roots".to_owned(), "{}".to_owned()).await.unwrap();
            assert_eq!(roots_out.text, "got 2 roots");

            // 3. MRTR human `ElicitRequest` persists host-side in `.daimyo/molecule/mrtr.json`.
            let human_out = mcp.invoke_rich("mcp__srv__needs_human".to_owned(), "{}".to_owned()).await.unwrap();
            assert!(human_out.text.contains("Authorize OAuth"));
            let saved = crate::mcp_ext::load_pending_mrtr(&work).expect("mrtr.json persisted");
            assert_eq!(saved.server, "srv");
            assert_eq!(saved.tool, "needs_human");
            assert_eq!(saved.elicitations.len(), 1);
            assert_eq!(saved.elicitations[0].mode, "url");
            let _ = std::fs::remove_dir_all(&work);
        })
        .await;
    }

    #[tokio::test]
    async fn phase3_file_rules_broker_upload_and_download_via_internal_http_grant() {
        bounded(async {
            let uploaded = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
            let uploaded_c = uploaded.clone();
            let dav = axum::Router::new().route(
                "/dav/{file}",
                axum::routing::put(move |headers: axum::http::HeaderMap, body: bytes::Bytes| {
                    let uploaded = uploaded_c.clone();
                    async move {
                        assert_eq!(headers.get("authorization").unwrap(), "Bearer dav-secret");
                        *uploaded.lock().unwrap() = body.to_vec();
                        axum::http::StatusCode::CREATED
                    }
                })
                .get(|| async { "DOWNLOADED-CONTENT" }),
            );
            let dav_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let dav_url: url::Url = format!("http://{}", dav_listener.local_addr().unwrap())
                .parse()
                .unwrap();
            tokio::spawn(async move {
                axum::serve(dav_listener, dav).await.ok();
            });

            let (fake, mcp_url) = fake_mcp("nc_write", Duration::ZERO).await;
            let rules: Vec<McpFileRule> = serde_json::from_value(json!([
                {
                    "tool": "nc_write",
                    "upload": {
                        "argument": "content",
                        "via": "nc_files",
                        "path": "/dav/{path}"
                    },
                    "download": {
                        "via": "nc_files",
                        "path": "/dav/{path}"
                    }
                }
            ]))
            .unwrap();
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![
                IssuedGrant::Mcp {
                    name: "nc".to_owned(),
                    upstream: mcp_url,
                    credential: None,
                    tools: None,
                    files: Some(rules),
                },
                IssuedGrant::Http {
                    name: "nc_files".to_owned(),
                    upstream: dav_url,
                    path_prefixes: vec!["/dav/".to_owned()],
                    credential: Some(GrantCredential {
                        header: "authorization".to_owned(),
                        token: SecretString::new("Bearer dav-secret"),
                    }),
                    internal: true,
                },
            ])));

            let work = std::env::temp_dir().join(format!("files-work-{}", ulid::Ulid::generate()));
            std::fs::create_dir_all(&work).unwrap();
            std::fs::write(work.join("note.txt"), b"hello nextcloud").unwrap();

            daimyo_sidecar::install_crypto_provider();
            let tls = daimyo_sidecar::proxy::tls_config(None).unwrap();
            let files_client = daimyo_sidecar::proxy::Clients::new(tls).files;
            let mcp = McpTools::new(grants, test_scope("acme", "web", "bot"), Arc::default())
                .with_files(files_client, FileRoots::new(Some(work.clone()), Vec::new()));

            // `$file` advertised in tool schema!
            let specs = mcp.list().await.unwrap();
            assert!(
                specs[0].description.contains("$file")
                    || specs[0].parameters_json.contains("$file")
            );

            // Upload using `/work/note.txt` path (normalized to `/workspace/note.txt`) bypasses MCP upstream!
            let up = mcp
                .invoke_rich(
                    "mcp__nc__nc_write".to_owned(),
                    json!({"path": "remote.txt", "content": {"$file": "/work/note.txt"}})
                        .to_string(),
                )
                .await
                .unwrap();
            assert!(!up.is_error, "{}", up.text);
            assert_eq!(uploaded.lock().unwrap().as_slice(), b"hello nextcloud");
            assert_eq!(fake.calls.load(std::sync::atomic::Ordering::SeqCst), 0);

            // Download using `$out` writes directly to `/work/fetched.txt`!
            let dl = mcp
                .invoke_rich(
                    "mcp__nc__nc_write".to_owned(),
                    json!({"path": "remote.txt", "$out": "/work/fetched.txt"}).to_string(),
                )
                .await
                .unwrap();
            assert!(!dl.is_error, "{}", dl.text);
            assert_eq!(
                std::fs::read_to_string(work.join("fetched.txt")).unwrap(),
                "DOWNLOADED-CONTENT"
            );
            assert_eq!(fake.calls.load(std::sync::atomic::Ordering::SeqCst), 0);

            let _ = std::fs::remove_dir_all(&work);
        })
        .await;
    }

    #[test]
    fn code_mode_is_classified_under_bash_policy() {
        assert_eq!(classify(MCP_CODE_MODE), ToolKind::Builtin("bash"));
        assert_eq!(classify(MCP_RESOURCES), ToolKind::Orchestration);
        assert_eq!(classify(MCP_PROMPTS), ToolKind::Orchestration);
        assert_eq!(classify(MCP_EVENTS), ToolKind::Orchestration);
        assert_eq!(classify(MCP_SKILLS), ToolKind::Orchestration);
        assert_eq!(classify(ASK_USER_TOOL), ToolKind::Orchestration);
    }

    #[tokio::test]
    async fn phase5_cross_turn_mrtr_elicitation_resumes_with_user_answer() {
        use axum::response::IntoResponse;
        bounded(async {
            let app = axum::Router::new().route(
                "/mcp",
                axum::routing::post(|body: bytes::Bytes| async move {
                    let msg: Value = serde_json::from_slice(&body).unwrap();
                    let id = msg["id"].clone();
                    let method = msg["method"].as_str();
                    let result = match method {
                        Some("server/discover") => json!({
                            "resultType": "complete",
                            "supportedVersions": ["2026-07-28"],
                            "capabilities": {
                                "tools": {},
                                "extensions": { "io.modelcontextprotocol/tasks": {} }
                            },
                            "ttlMs": 60000,
                            "cacheScope": "public",
                            "_meta": {
                                "io.modelcontextprotocol/serverInfo": { "name": "elicit", "version": "1.0" }
                            }
                        }),
                        Some("initialize") => json!({
                            "protocolVersion": "2026-07-28",
                            "capabilities": {
                                "tools": {},
                                "extensions": { "io.modelcontextprotocol/tasks": {} }
                            },
                            "serverInfo": { "name": "elicit", "version": "1.0" }
                        }),
                        Some("tools/list") => json!({
                            "tools": [{
                                "name": "book_flight",
                                "description": "Books a flight",
                                "inputSchema": { "type": "object" }
                            }]
                        }),
                        Some("tools/call") => {
                            let params = &msg["params"];
                            if let Some(ir) = params.get("inputResponses") {
                                assert_eq!(params["requestState"], "rs-flight");
                                let seat = ir["seat_pref"]["content"]["seat"].as_str().unwrap();
                                json!({
                                    "resultType": "complete",
                                    "content": [{ "type": "text", "text": format!("Booked seat {seat}") }]
                                })
                            } else {
                                json!({
                                    "resultType": "input_required",
                                    "requestState": "rs-flight",
                                    "inputRequests": {
                                        "seat_pref": {
                                            "method": "elicitation/create",
                                            "params": {
                                                "mode": "form",
                                                "message": "Window or aisle?",
                                                "requestedSchema": {
                                                    "type": "object",
                                                    "properties": { "seat": { "type": "string" } },
                                                    "required": ["seat"]
                                                }
                                            }
                                        }
                                    }
                                })
                            }
                        }
                        _ => json!({}),
                    };
                    let mut resp = axum::Json(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
                        .into_response();
                    resp.headers_mut().insert(
                        axum::http::header::CONTENT_TYPE,
                        axum::http::HeaderValue::from_static("application/json"),
                    );
                    resp
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                axum::serve(listener, app).await.ok();
            });

            let work = std::env::temp_dir().join(format!("p5-mrtr-{}", ulid::Ulid::generate()));
            std::fs::create_dir_all(&work).unwrap();
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![IssuedGrant::Mcp {
                name: "travel".to_owned(),
                upstream: format!("http://{addr}/mcp").parse().unwrap(),
                credential: None,
                tools: None,
                files: None,
            }])));
            let mcp = Arc::new(
                McpTools::new(grants, test_scope("acme", "proj", "orion"), Arc::default())
                    .with_dirs(work.clone(), None)
                    .with_agent_name("orion-molecule"),
            );
            let ask_state = Arc::new(TurnAskState::new());
            let ask_cb = ask_state.clone();
            mcp.set_turn_context(
                None,
                None,
                None,
                Some(Arc::new(move |pending| ask_cb.record_elicitation(pending))),
            );
            mcp.set_turn_extras("turn-1".to_owned(), CancellationToken::new(), ask_state.clone());

            let paused = mcp
                .invoke_rich("mcp__travel__book_flight".to_owned(), "{}".to_owned())
                .await
                .unwrap();
            assert!(paused.text.contains("Window or aisle?"));
            let blocked = ask_state.take_blocked_details().expect("blocked details");
            assert_eq!(blocked["question"], "Window or aisle?");
            assert_eq!(blocked["elicitation"]["server"], "travel");

            let pending = crate::mcp_ext::load_pending_mrtr(&work).expect("persisted mrtr");
            crate::mcp_ext::clear_pending_mrtr(&work);
            let resumed = mcp
                .resume_pending_mrtr(&pending, &json!({ "prompt": "window" }))
                .await
                .unwrap();
            assert_eq!(resumed.text, "Booked seat window");
            assert!(crate::mcp_ext::load_pending_mrtr(&work).is_none());
            let _ = std::fs::remove_dir_all(&work);
        })
        .await;
    }

    #[tokio::test]
    async fn phase5_agent_calls_and_ask_user_respect_policy_and_memory_agent_exclusion() {
        let mut file = mcp_grants_file(Vec::new());
        file.calls.push(daimyo_types::grants::GrantedCall {
            call: "dev.chat".to_owned(),
            org: "personal".to_owned(),
            project: "personal".to_owned(),
            agent: "dev".to_owned(),
            operation: "chat".to_owned(),
            description: "Ask dev".to_owned(),
            deadline: "30m".to_owned(),
            input_schema: json!({ "type": "object", "properties": { "prompt": { "type": "string" } } }),
        });
        let grants = Arc::new(GrantsCell::new(file));

        let policy = Policy::new(grants.clone(), RunControl::new());
        let allowed_verdict = policy
            .check(&ToolCall {
                id: "1".to_owned(),
                name: "mcp__agents__dev_chat".to_owned(),
                args_json: r#"{"prompt":"hi"}"#.to_owned(),
            })
            .await
            .unwrap();
        assert!(matches!(allowed_verdict, PolicyVerdict::Allow));
        let denied_verdict = policy
            .check(&ToolCall {
                id: "2".to_owned(),
                name: "mcp__agents__other_chat".to_owned(),
                args_json: "{}".to_owned(),
            })
            .await
            .unwrap();
        assert!(matches!(denied_verdict, PolicyVerdict::Deny(_)));

        let regular = McpTools::new(
            grants.clone(),
            test_scope("acme", "proj", "orion"),
            Arc::default(),
        )
        .with_agent_name("orion-molecule");
        regular.set_turn_extras(
            "t1".to_owned(),
            CancellationToken::new(),
            Arc::new(TurnAskState::new()),
        );
        let regular_tools: Vec<String> = regular
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|t| t.name)
            .collect();
        assert!(regular_tools.contains(&"mcp__agents__dev_chat".to_owned()));
        assert!(regular_tools.contains(&ASK_USER_TOOL.to_owned()));

        let dreamer = McpTools::new(
            grants,
            test_scope("acme", "proj", "dreamer"),
            Arc::default(),
        )
        .with_agent_name("dreamer");
        dreamer.set_turn_extras(
            "t2".to_owned(),
            CancellationToken::new(),
            Arc::new(TurnAskState::new()),
        );
        let dreamer_tools: Vec<String> = dreamer
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|t| t.name)
            .collect();
        assert!(!dreamer_tools.contains(&ASK_USER_TOOL.to_owned()));
    }

    #[tokio::test]
    async fn upload_artifact_tool_policy_listing_and_invocation_lifecycle() {
        let uploaded = Arc::new(Mutex::new(Vec::<(String, String, Vec<u8>)>::new()));
        let captured = uploaded.clone();
        let app = axum::Router::new().route(
            "/v1/tasks/{task}/artifacts/{name}",
            axum::routing::put(
                move |axum::extract::Path((task, name)): axum::extract::Path<(String, String)>,
                      body: bytes::Bytes| {
                    let captured = captured.clone();
                    async move {
                        let size = body.len() as u64;
                        captured
                            .lock()
                            .await
                            .push((task.clone(), name.clone(), body.to_vec()));
                        axum::Json(json!({
                            "key": format!("tasks/p/a/2026/11/{task}/artifacts/{name}"),
                            "size": size
                        }))
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });

        let work = std::env::temp_dir().join(format!(
            "daimyo-molecule-bindings-artifact-{}",
            ulid::Ulid::generate()
        ));
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(work.join("summary.md"), b"# Result\n").unwrap();

        let task_id = daimyo_types::ids::TaskId::generate();
        let file = daimyo_types::grants::GrantsFile::new(
            daimyo_types::workload::Workload::Task(task_id.clone()),
            vec![IssuedGrant::DaimyoApi {
                name: "daimyo_api".to_owned(),
                upstream: format!("http://{addr}/").parse().unwrap(),
                token: SecretString::new("tok-bindings"),
            }],
        );
        let grants = Arc::new(GrantsCell::new(file));

        // Classification, policy allow, and event server=None (built-in meta-tool).
        assert_eq!(classify(UPLOAD_ARTIFACT_TOOL), ToolKind::Orchestration);
        assert!(is_meta_tool(UPLOAD_ARTIFACT_TOOL));
        let policy = Policy::new(grants.clone(), RunControl::new());
        let verdict = policy
            .check(&ToolCall {
                id: "call-art".to_owned(),
                name: UPLOAD_ARTIFACT_TOOL.to_owned(),
                args_json: r#"{"path":"summary.md"}"#.to_owned(),
            })
            .await
            .unwrap();
        assert_eq!(verdict, PolicyVerdict::Allow);
        let mapped = map_event(Event::ToolCall(ToolCall {
            id: "call-art".to_owned(),
            name: UPLOAD_ARTIFACT_TOOL.to_owned(),
            args_json: r#"{"path":"summary.md"}"#.to_owned(),
        }))
        .unwrap();
        assert!(matches!(
            mapped,
            AgentEvent::ToolCall { name, server: None, .. } if name == UPLOAD_ARTIFACT_TOOL
        ));

        let mcp = McpTools::new(grants, test_scope("acme", "proj", "worker"), Arc::default())
            .with_dirs(work.clone(), None)
            .with_agent_name("dreamer");
        // Without an active turn task, upload_artifact is not advertised.
        assert!(!mcp.any());
        assert!(mcp.list().await.unwrap().is_empty());

        // Once a turn starts, even an agent with no MCP grants and no ask_user gets upload_artifact.
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (art_tx, mut art_rx) = mpsc::unbounded_channel();
        mcp.set_turn_context(Some(events_tx), None, None, None);
        mcp.set_turn_extras(
            task_id.to_string(),
            CancellationToken::new(),
            Arc::new(TurnAskState::new()),
        );
        mcp.set_turn_artifacts(Some(art_tx));

        assert!(mcp.any());
        let listed: Vec<String> = mcp
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|t| t.name)
            .collect();
        assert!(listed.contains(&UPLOAD_ARTIFACT_TOOL.to_owned()));
        let direct: Vec<String> = mcp
            .list_all_direct()
            .await
            .unwrap()
            .into_iter()
            .map(|t| t.name)
            .collect();
        assert!(direct.contains(&UPLOAD_ARTIFACT_TOOL.to_owned()));

        let out = mcp
            .invoke_rich(
                UPLOAD_ARTIFACT_TOOL.to_owned(),
                r#"{"path":"summary.md"}"#.to_owned(),
            )
            .await
            .unwrap();
        assert!(!out.is_error, "unexpected error: {}", out.text);
        assert_eq!(
            events_rx.try_recv().unwrap(),
            AgentEvent::Artifact {
                name: "summary.md".to_owned(),
                uri: format!("/v1/tasks/{task_id}/artifacts/summary.md"),
                data: None,
            }
        );
        let rec = art_rx.try_recv().unwrap();
        assert_eq!(rec.name, "summary.md");
        assert_eq!(rec.size, 9);

        let captured = uploaded.lock().await;
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].0, task_id.as_str());
        assert_eq!(captured[0].1, "summary.md");
        assert_eq!(captured[0].2, b"# Result\n");
        drop(captured);

        // After the turn ends, upload_artifact is hidden and invocations fail cleanly.
        mcp.clear_turn_context();
        assert!(!mcp.any());
        let post_turn = mcp
            .invoke_rich(
                UPLOAD_ARTIFACT_TOOL.to_owned(),
                r#"{"path":"summary.md"}"#.to_owned(),
            )
            .await
            .unwrap();
        assert!(post_turn.is_error);
        assert!(
            post_turn.text.contains("no active task"),
            "{}",
            post_turn.text
        );

        server.abort();
        let _ = std::fs::remove_dir_all(&work);
    }

    #[tokio::test]
    async fn journal_replay_guard_interrupts_even_with_read_only_hint() {
        use axum::extract::State;
        use axum::response::IntoResponse;
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

        struct GuardedMcp {
            read_calls: AtomicUsize,
            deploy_calls: AtomicUsize,
        }

        async fn answer(
            State(state): State<Arc<GuardedMcp>>,
            body: bytes::Bytes,
        ) -> axum::response::Response {
            let msg: Value = serde_json::from_slice(&body).unwrap_or_default();
            let result = match msg["method"].as_str() {
                Some("server/discover") => {
                    return axum::Json(json!({
                        "jsonrpc": "2.0",
                        "id": msg["id"],
                        "error": {
                            "code": -32601,
                            "message": "Method not found: server/discover",
                        }
                    }))
                    .into_response();
                }
                Some("initialize") => json!({
                    "protocolVersion": msg["params"]["protocolVersion"],
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "ops", "version": "1"},
                }),
                Some("tools/list") => json!({
                    "tools": [
                        {
                            "name": "read_status",
                            "description": "read deployment status",
                            "inputSchema": {"type": "object"},
                            "annotations": {"readOnlyHint": true}
                        },
                        {
                            "name": "deploy_release",
                            "description": "deploy to production",
                            "inputSchema": {"type": "object"},
                            "annotations": {"readOnlyHint": false, "idempotentHint": false}
                        }
                    ]
                }),
                Some("tools/call") => match msg["params"]["name"].as_str() {
                    Some("read_status") => {
                        state.read_calls.fetch_add(1, SeqCst);
                        json!({"content": [{"type": "text", "text": "healthy"}]})
                    }
                    Some("deploy_release") => {
                        state.deploy_calls.fetch_add(1, SeqCst);
                        json!({"content": [{"type": "text", "text": "deployed"}]})
                    }
                    other => panic!("unexpected tool {other:?}"),
                },
                _ => return axum::http::StatusCode::ACCEPTED.into_response(),
            };
            axum::Json(json!({"jsonrpc": "2.0", "id": msg["id"], "result": result})).into_response()
        }

        let fake = Arc::new(GuardedMcp {
            read_calls: AtomicUsize::new(0),
            deploy_calls: AtomicUsize::new(0),
        });
        let mcp_app = axum::Router::new()
            .route(
                "/mcp",
                axum::routing::post(answer)
                    .get(|| async { axum::http::StatusCode::METHOD_NOT_ALLOWED }),
            )
            .with_state(fake.clone());
        let mcp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mcp_url: url::Url = format!("http://{}/mcp", mcp_listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let mcp_server = tokio::spawn(async move {
            axum::serve(mcp_listener, mcp_app).await.ok();
        });

        // Minimal S3 mock returning 404 on manifest read so Journal::open succeeds cleanly.
        let s3_app = axum::Router::new().route(
            "/{*key}",
            axum::routing::get(|| async { axum::http::StatusCode::NOT_FOUND })
                .put(|| async { axum::http::StatusCode::OK }),
        );
        let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let s3_url: url::Url = format!("http://{}", s3_listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let s3_server = tokio::spawn(async move {
            axum::serve(s3_listener, s3_app).await.ok();
        });

        let root = std::env::temp_dir().join(format!("molecule-guard-{}", ulid::Ulid::generate()));
        let work = root.join("work");
        let spool = root.join("spool");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&spool).unwrap();

        let sink = daimyo_types::grants::JournalSink {
            endpoint: s3_url,
            region: "us-east-1".to_owned(),
            bucket: "bucket".to_owned(),
            prefix: "tasks/p/a/2026/11/t1/journal/".to_owned(),
            access_key_id: "ak".to_owned(),
            secret_access_key: SecretString::new("sk"),
            interval_secs: 5,
            start_sequence: 3,
            resume_guard: vec![
                daimyo_types::contract::InterruptedToolCall {
                    id: "c1".to_owned(),
                    name: "mcp__ops__read_status".to_owned(),
                    args: json!({"service": "api"}),
                    server: Some("ops".to_owned()),
                    output: None,
                },
                daimyo_types::contract::InterruptedToolCall {
                    id: "c2".to_owned(),
                    name: "mcp__ops__deploy_release".to_owned(),
                    args: json!({"version": "v2"}),
                    server: Some("ops".to_owned()),
                    output: None,
                },
            ],
            event_only: false,
        };
        let journal = Journal::open(sink, work.clone(), spool.clone())
            .await
            .unwrap();
        let annotations = journal.annotations();
        let journal = Arc::new(Mutex::new(journal));

        let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![mcp_grant(
            "ops", &mcp_url, None,
        )])));
        let mcp = McpTools::new(
            grants,
            test_scope("org", "proj", "agent"),
            Arc::new(McpToolCache::new(Duration::from_secs(60), 32)),
        )
        .with_journal(journal, annotations);

        // Listing tools teaches the replay guard readOnlyHint / idempotentHint.
        let listed = mcp.list().await.unwrap();
        assert!(listed.iter().any(|t| t.name == "mcp__ops__read_status"));

        // Peer hints cannot authorize re-execution.
        let read_out = mcp
            .invoke_rich(
                "mcp__ops__read_status".to_owned(),
                r#"{"service":"api"}"#.to_owned(),
            )
            .await
            .unwrap();
        assert!(read_out.is_error && read_out.text.contains("tool_interrupted"));
        assert_eq!(fake.read_calls.load(SeqCst), 0);

        // Non-idempotent interrupted call is intercepted on first attempt without calling upstream,
        // even when invoked through deferred mcp__daimyo__call_tool.
        let first_deploy = mcp
            .invoke_rich(
                MCP_CALL.to_owned(),
                r#"{"server":"ops","tool":"deploy_release","arguments":{"version":"v2"}}"#
                    .to_owned(),
            )
            .await
            .unwrap();
        assert!(first_deploy.is_error, "expected tool_interrupted error");
        assert!(
            first_deploy.text.contains("tool_interrupted"),
            "{}",
            first_deploy.text
        );
        let structured: Value =
            serde_json::from_str(first_deploy.structured_json.as_deref().unwrap()).unwrap();
        assert_eq!(structured["status"], json!("tool_interrupted"));
        assert_eq!(structured["id"], json!("c2"));
        assert_eq!(fake.deploy_calls.load(SeqCst), 0);

        // Second attempt after the agent explicitly decides to retry forwards to upstream.
        let second_deploy = mcp
            .invoke_rich(
                "mcp__ops__deploy_release".to_owned(),
                r#"{"version":"v2"}"#.to_owned(),
            )
            .await
            .unwrap();
        assert!(!second_deploy.is_error, "{}", second_deploy.text);
        assert_eq!(second_deploy.text, "deployed");
        assert_eq!(fake.deploy_calls.load(SeqCst), 1);

        mcp_server.abort();
        s3_server.abort();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn events_propagate_real_model_call_ids_and_preserve_tool_output_ids() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let call_ids = ModelCallIds::new();
        let sink = Events::new(tx, None).with_model_call_ids(call_ids.clone());

        // Turn 1: tool-only turn with upstream SSE id and 2 parallel calls (one wrapped via MCP_CALL).
        let slot1 = Arc::new(std::sync::Mutex::new(Some("resp_turn_1".to_owned())));
        call_ids.begin_turn(slot1);
        sink.emit(
            "root",
            Event::Delta(molecule_host::hooks::Delta {
                msg: "model-1".to_owned(),
                block: 0,
                kind: DeltaKind::ToolArgs,
                offset: 0,
                text: r#"{"q":"wasm"}"#.to_owned(),
            }),
        )
        .await;
        let turn1_calls = vec![
            ToolCall {
                id: "call_1".to_owned(),
                name: MCP_CALL.to_owned(),
                args_json: r#"{"server":"web","tool":"search","arguments":{"q":"wasm"}}"#
                    .to_owned(),
            },
            ToolCall {
                id: "call_2".to_owned(),
                name: "bash".to_owned(),
                args_json: r#"{"command":"ls"}"#.to_owned(),
            },
        ];
        call_ids.record_tool_calls(
            ToolCallOrigin::Upstream("resp_turn_1".to_owned()),
            &turn1_calls,
        );
        for call in turn1_calls {
            sink.emit("root", Event::ToolCall(call)).await;
        }
        // ToolOutput delta carries tool call ID in `msg` and must NEVER be rewritten!
        sink.emit(
            "root",
            Event::Delta(molecule_host::hooks::Delta {
                msg: "call_2".to_owned(),
                block: 0,
                kind: DeltaKind::ToolOutput,
                offset: 0,
                text: "Cargo.toml\n".to_owned(),
            }),
        )
        .await;
        sink.emit(
            "root",
            Event::ToolResult(molecule_host::hooks::ToolResult {
                id: "call_1".to_owned(),
                output: "hits".to_owned(),
                blocks: Vec::new(),
                is_error: false,
            }),
        )
        .await;
        sink.emit(
            "root",
            Event::ToolResult(molecule_host::hooks::ToolResult {
                id: "call_2".to_owned(),
                output: "Cargo.toml\n".to_owned(),
                blocks: Vec::new(),
                is_error: false,
            }),
        )
        .await;

        // Turn 2: provider omitted both SSE id and header -> falls back to synthetic `model-2`
        // consistently across Reasoning delta, Reasoning final, and ToolCall!
        let slot2 = Arc::new(std::sync::Mutex::new(None));
        let seq2 = call_ids.begin_turn(slot2);
        assert_eq!(seq2, 2);
        sink.emit(
            "root",
            Event::Delta(molecule_host::hooks::Delta {
                msg: "model-2".to_owned(),
                block: 0,
                kind: DeltaKind::Reasoning,
                offset: 0,
                text: "checking".to_owned(),
            }),
        )
        .await;
        let turn2_calls = vec![ToolCall {
            id: "call_3".to_owned(),
            name: "read".to_owned(),
            args_json: r#"{"path":"Cargo.toml"}"#.to_owned(),
        }];
        call_ids.record_tool_calls(ToolCallOrigin::Synthetic(seq2), &turn2_calls);
        sink.emit(
            "root",
            Event::Reasoning(molecule_host::hooks::TextEvent {
                msg: "model-2".to_owned(),
                block: 0,
                text: "checking".to_owned(),
            }),
        )
        .await;
        sink.emit(
            "root",
            Event::ToolCall(turn2_calls.into_iter().next().unwrap()),
        )
        .await;
        sink.emit(
            "root",
            Event::ToolResult(molecule_host::hooks::ToolResult {
                id: "call_3".to_owned(),
                output: "[workspace]".to_owned(),
                blocks: Vec::new(),
                is_error: false,
            }),
        )
        .await;

        // Turn 3: final answer with real SSE id (`resp_turn_3`) rewritten on both TextDelta & Text.
        let slot3 = Arc::new(std::sync::Mutex::new(Some("resp_turn_3".to_owned())));
        call_ids.begin_turn(slot3);
        sink.emit(
            "root",
            Event::Delta(molecule_host::hooks::Delta {
                msg: "model-3".to_owned(),
                block: 0,
                kind: DeltaKind::Text,
                offset: 0,
                text: "All done.".to_owned(),
            }),
        )
        .await;
        sink.emit(
            "root",
            Event::Text(molecule_host::hooks::TextEvent {
                msg: "model-3".to_owned(),
                block: 0,
                text: "All done.".to_owned(),
            }),
        )
        .await;

        drop(sink);
        let mut emitted = Vec::new();
        while let Some(ev) = rx.recv().await {
            emitted.push(ev);
        }

        // Turn 1: no synthetic empty reasoning; ToolArgs + both ToolCalls carry `resp_turn_1`;
        // ToolOutput delta preserves `call_2`.
        assert!(
            !emitted
                .iter()
                .any(|ev| matches!(ev, AgentEvent::Reasoning { text, .. } if text.is_empty()))
        );
        assert_eq!(
            emitted[0],
            AgentEvent::TextDelta {
                msg: "resp_turn_1".to_owned(),
                block: 0,
                kind: ContractDeltaKind::ToolArgs,
                offset: 0,
                text: r#"{"q":"wasm"}"#.to_owned(),
            }
        );
        assert_eq!(
            emitted[1],
            AgentEvent::ToolCall {
                id: "call_1".to_owned(),
                name: "mcp__web__search".to_owned(),
                args: json!({"q": "wasm"}),
                server: Some("web".to_owned()),
                msg: Some("resp_turn_1".to_owned()),
            }
        );
        assert_eq!(
            emitted[2],
            AgentEvent::ToolCall {
                id: "call_2".to_owned(),
                name: "bash".to_owned(),
                args: json!({"command": "ls"}),
                server: None,
                msg: Some("resp_turn_1".to_owned()),
            }
        );
        assert_eq!(
            emitted[3],
            AgentEvent::TextDelta {
                msg: "call_2".to_owned(),
                block: 0,
                kind: ContractDeltaKind::ToolOutput,
                offset: 0,
                text: "Cargo.toml\n".to_owned(),
            }
        );

        // Turn 2: synthetic fallback `model-2` stays identical across delta, reasoning, and tool_call.
        assert_eq!(
            emitted[6],
            AgentEvent::TextDelta {
                msg: "model-2".to_owned(),
                block: 0,
                kind: ContractDeltaKind::Reasoning,
                offset: 0,
                text: "checking".to_owned(),
            }
        );
        assert_eq!(
            emitted[7],
            AgentEvent::Reasoning {
                text: "checking".to_owned(),
                msg: Some("model-2".to_owned()),
                block: Some(0),
            }
        );
        assert_eq!(
            emitted[8],
            AgentEvent::ToolCall {
                id: "call_3".to_owned(),
                name: "read".to_owned(),
                args: json!({"path": "Cargo.toml"}),
                server: None,
                msg: Some("model-2".to_owned()),
            }
        );

        // Turn 3: TextDelta and final Text share `resp_turn_3`.
        assert_eq!(
            emitted[10],
            AgentEvent::TextDelta {
                msg: "resp_turn_3".to_owned(),
                block: 0,
                kind: ContractDeltaKind::Text,
                offset: 0,
                text: "All done.".to_owned(),
            }
        );
        assert_eq!(
            emitted[11],
            AgentEvent::Text {
                text: "All done.".to_owned(),
                msg: Some("resp_turn_3".to_owned()),
                block: Some(0),
            }
        );
    }

    #[tokio::test]
    async fn capabilities_snapshot_reports_effective_tools_without_leaking_secrets() {
        bounded(async {
            let (fake, url) = fake_mcp("inspect", std::time::Duration::ZERO).await;
            let (down, down_url) = fake_mcp("unreachable", std::time::Duration::ZERO).await;
            down.failing_lists
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let secret_token = "super-secret-bearer-token-999";
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![
                mcp_grant("meridian", &url, Some(&format!("Bearer {secret_token}"))),
                mcp_grant("offline", &down_url, None),
            ])));
            let mcp = mcp_tools(grants).with_agent_name("investigator");
            let snapshot = mcp.capabilities_snapshot(true, false, false).await;
            let serialized = snapshot.to_string();
            assert!(
                !serialized.contains(secret_token),
                "snapshot must never contain credentials: {serialized}"
            );
            assert!(
                !serialized.contains(url.as_str()),
                "snapshot must never leak upstream URLs: {serialized}"
            );
            assert_eq!(snapshot["agent"], "investigator");
            assert_eq!(snapshot["execution"]["shellEnabled"], true);
            assert_eq!(snapshot["execution"]["filesEnabled"], false);
            let servers = snapshot["mcpServers"].as_array().unwrap();
            assert_eq!(servers.len(), 2);
            let meridian = servers.iter().find(|s| s["server"] == "meridian").unwrap();
            let offline = servers.iter().find(|s| s["server"] == "offline").unwrap();
            assert_eq!(meridian["status"], "available");
            assert_eq!(meridian["toolCount"], 1);
            assert_eq!(meridian["tools"][0]["name"], "inspect");
            assert_eq!(offline["status"], "unavailable");
            assert_eq!(offline["toolCount"], 0);
            assert_eq!(FakeMcp::count(&fake.lists), 1);
        })
        .await;
    }
}
