//! Daimyo's implementations of the molecule host hooks (SPEC-0003 §6):
//! `molecule:policy` over the tool permission policies, `molecule:tools`
//! over MCP grants (MCP `2025-11-25` + `2026-07-28`, `$file`/`$out` rules,
//! Tasks, MRTR, Events, Skills, and JS Code Mode), `molecule:git/remote` over
//! git grants, and the event sink that turns molecule events into the agent
//! contract's vocabulary.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use daimyo_sidecar::files::{Broker, FileRoots, FilesClient, Plan};
use daimyo_sidecar::mcp::{Parked, audit, park};
use daimyo_types::contract::{AgentEvent, DeltaKind as ContractDeltaKind};
use daimyo_types::crd::GitAccess;
use daimyo_types::git_pattern::RepoPattern;
use daimyo_types::grants::{GrantCredential, IssuedGrant};
use daimyo_types::tool_files::{FILE_KEY, McpFileRule, OUT_KEY};
use daimyo_types::tool_policy::ToolDecision;
use futures::future::Either;
use molecule_host::hooks::{
    ApprovalPayload, CommandCapabilities, Control, ControlSource, DeltaKind, Event, EventSink,
    GitConnection, GitRemote, GitService, PolicyHook, PolicyVerdict, ToolCall, ToolOutput,
    ToolProvider, ToolSpec,
};
use molecule_host::limits::Limits;
use molecule_host::process::{
    CommandHostContext, CommandSpec, OUTPUT_CAP_BYTES, run_command_with_context,
};
use molecule_host::registry::Registry;
use molecule_host::workspace::{Workspace, WorkspaceMode};
use rmcp::model::{
    CacheScope, CallToolRequestParams, CallToolResponse, CancelTaskParams, ClientCapabilities,
    ClientConfig, ClientRequest, CustomRequest, DEFAULT_MRTR_MAX_ROUNDS, ElicitRequestParams,
    ElicitationCapability, ExtensionCapabilities, FormElicitationCapability,
    GetPromptRequestParams, GetSkillRequestParams, GetTaskParams, InputRequest, InputResponses,
    ProtocolVersion, ReadResourceRequestParams, RequestParamsMeta, ResourceContents,
    SKILLS_EXTENSION_ID, ServerCapabilities, ServerNotification, SubscriptionFilter, TaskPayload,
    UrlElicitationCapability,
};
use rmcp::service::{NotificationContext, RoleClient};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClient, StreamableHttpClientTransportConfig, StreamableHttpError,
    StreamableHttpPostResponse,
};
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc};

use tokio_util::sync::CancellationToken;

use crate::agents::{
    AGENTS_PREFIX, ASK_USER_TOOL, AgentCaller, TurnAskState, agent_tool_short_name,
    agent_tool_specs, ask_user_spec, is_memory_agent,
};
use crate::grants::{Current, GrantsCell};
use crate::http_egress::GrantHttpHandler;
use crate::mcp_cache::{McpCacheKey, McpScope, McpToolCache};
use crate::mcp_ext::{
    EVENTS_EXTENSION_ID, EventsListResult, EventsPollResult, McpEvent, McpEventHub,
    PendingElicitation, PendingMrtr, TASKS_EXTENSION_ID, build_contract_tool_result,
    materialize_mcp_skill, rmcp_result_to_tool_output, save_pending_mrtr,
};

/// Prefix of an MCP tool's name inside the runner: `mcp__<grant>__<tool>`,
/// the spelling the sidecar's journal already splits (§8.7). Policy, audit
/// and the journal see this name; the model reaches the tool through
/// [`MCP_CALL`].
const MCP_PREFIX: &str = "mcp__";

/// The tool the model looks MCP tools up with: their descriptions and
/// parameter schemas, on demand. Every granted tool's schema in every model
/// request would cost far more context than the conversation itself.
///
/// All meta-tools are named the way Claude Code names an MCP tool: a request
/// whose tools do not look like Claude Code's is billed by Anthropic as
/// third-party usage, and claude-bridge then fails closed (`wire_names`).
const MCP_SEARCH: &str = "mcp__daimyo__search_tools";

/// The tool the model calls an MCP tool through: `{server, tool, arguments}`.
const MCP_CALL: &str = "mcp__daimyo__call_tool";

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

/// The most tools one [`MCP_SEARCH`] describes.
const MCP_SEARCH_MAX: usize = 10;

/// Up to this many granted MCP tools are given to the model directly, each
/// with its own schema, under its `mcp__<grant>__<tool>` name.
const MCP_DIRECT_MAX: usize = 24;

/// The longest tool result summary a `tool_result` event carries.
const SUMMARY_MAX_BYTES: usize = 4096;

/// Approval-safe MCP HTTP call timeout (65 minutes: human approvals may park up to 60 min).
const MCP_CALL_TIMEOUT: Duration = Duration::from_secs(65 * 60);

/// Default and ceiling polling intervals for SEP-2663 MCP Tasks.
const MCP_TASK_DEFAULT_POLL: Duration = Duration::from_secs(1);
const MCP_TASK_MAX_POLL: Duration = Duration::from_secs(10);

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
    /// An orchestration tool (`update_plan`, `task`), not policy-controlled.
    Orchestration,
}

/// Classifies a molecule tool name.
pub fn classify(name: &str) -> ToolKind {
    match name {
        "bash" | MCP_CODE_MODE => ToolKind::Builtin("bash"),
        "read_file" | "write_file" | "edit_file" | "glob" | "grep" => ToolKind::Builtin("files"),
        // Meta-tools spelled like MCP tools that inspect or access granted MCP capabilities
        // or attached memory/recall stores.
        MCP_SEARCH
        | MCP_RESOURCES
        | MCP_PROMPTS
        | MCP_EVENTS
        | MCP_SKILLS
        | crate::memory::MEMORY_SEARCH_TOOL
        | crate::memory::RECALL_SEARCH_TOOL
        | ASK_USER_TOOL => ToolKind::Orchestration,
        _ => match mcp_name(name) {
            Some((server, tool)) => ToolKind::Mcp {
                server: server.to_owned(),
                tool: tool.to_owned(),
            },
            None => ToolKind::Orchestration,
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
            | ASK_USER_TOOL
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

/// The control source of one run: approvals the policy hook resolves, and
/// the cancel the engine asks for, delivered between the agent's steps.
#[derive(Clone)]
pub struct RunControl {
    tx: mpsc::UnboundedSender<Control>,
    rx: Arc<Mutex<mpsc::UnboundedReceiver<Control>>>,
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
        let _ = self.tx.send(control);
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
        while let Ok(control) = rx.try_recv() {
            items.push(control);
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
        let decision = match &server {
            Some(server) => policy.gate.decide_mcp(server, &tool, &args),
            None => policy.gate.decide_builtin(&tool, &args),
        };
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
                let id = format!("approval-{}", call.id);
                let control = self.control.clone();
                let approval = id.clone();
                tokio::spawn(async move {
                    let approved = matches!(
                        park(
                            &policy,
                            server.as_deref(),
                            &tool,
                            &args,
                            &decision.policy,
                            background.as_ref()
                        )
                        .await,
                        Parked::Allow
                    );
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

#[derive(Clone)]
struct McpClientHandler {
    scope: McpScope,
    grant: String,
    cache: Arc<McpToolCache>,
    event_hub: Arc<McpEventHub>,
    progress_tx: Arc<std::sync::Mutex<Option<mpsc::UnboundedSender<AgentEvent>>>>,
}

impl McpClientHandler {
    fn emit_progress(&self, text: String) {
        let tx = self
            .progress_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(tx) = tx {
            let _ = tx.send(AgentEvent::TextDelta {
                msg: format!("mcp:{}", self.grant),
                block: 0,
                kind: ContractDeltaKind::ToolOutput,
                offset: 0,
                text,
            });
        }
    }
}

impl rmcp::ClientHandler for McpClientHandler {
    fn get_info(&self) -> ClientConfig {
        let mut extensions: ExtensionCapabilities = BTreeMap::new();
        extensions.insert(TASKS_EXTENSION_ID.to_owned(), Default::default());
        extensions.insert(SKILLS_EXTENSION_ID.to_owned(), Default::default());
        extensions.insert(EVENTS_EXTENSION_ID.to_owned(), Default::default());
        let mut caps = ClientCapabilities::default();
        caps.elicitation = Some(
            ElicitationCapability::new()
                .with_form(FormElicitationCapability::default())
                .with_url(UrlElicitationCapability::default()),
        );
        caps.extensions = Some(extensions);
        ClientConfig::new(
            caps,
            rmcp::model::Implementation::new("daimyo-molecule", env!("CARGO_PKG_VERSION")),
        )
    }

    async fn on_tool_list_changed(&self, _context: NotificationContext<RoleClient>) {
        self.cache.invalidate_grant(&self.scope, &self.grant);
    }

    async fn on_progress(
        &self,
        params: rmcp::model::ProgressNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) {
        let line = match (&params.message, params.total) {
            (Some(msg), Some(total)) => format!("[progress {}/{}] {msg}\n", params.progress, total),
            (Some(msg), None) => format!("[progress {}] {msg}\n", params.progress),
            (None, Some(total)) => format!("[progress {}/{}]\n", params.progress, total),
            (None, None) => format!("[progress {}]\n", params.progress),
        };
        self.emit_progress(line);
    }

    async fn on_task_status(
        &self,
        params: rmcp::model::TaskStatusNotificationParams,
        _context: NotificationContext<RoleClient>,
    ) {
        let msg = params
            .task
            .task
            .status_message
            .as_deref()
            .unwrap_or_default();
        self.emit_progress(format!(
            "[task {} {:?}] {}\n",
            params.task.task.task_id, params.task.task.status, msg
        ));
    }

    async fn on_custom_notification(
        &self,
        notification: rmcp::model::CustomNotification,
        _context: NotificationContext<RoleClient>,
    ) {
        if notification.method.starts_with("notifications/events")
            && let Some(params) = notification.params
            && let Ok(event) = serde_json::from_value::<McpEvent>(params)
        {
            self.event_hub.push(self.grant.clone(), event);
        }
    }
}

type McpClient = rmcp::service::RunningService<RoleClient, McpClientHandler>;

const MCP_REFRESH_TIMEOUT: Duration = Duration::from_secs(60);
const MCP_CLIENT_IDLE: Duration = Duration::from_secs(60);

#[derive(Clone)]
struct NoStandaloneStream<C>(C);

impl<C: StreamableHttpClient> StreamableHttpClient for NoStandaloneStream<C> {
    type Error = C::Error;

    fn post_message(
        &self,
        uri: Arc<str>,
        message: rmcp::model::ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<http::HeaderName, http::HeaderValue>,
    ) -> impl Future<Output = Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>>>
    + Send
    + '_ {
        self.0
            .post_message(uri, message, session_id, auth_header, custom_headers)
    }

    fn post_message_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        message: rmcp::model::ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<http::HeaderName, http::HeaderValue>,
        max_sse_event_size: usize,
    ) -> impl Future<Output = Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>>>
    + Send
    + '_ {
        self.0.post_message_with_max_sse_event_size(
            uri,
            message,
            session_id,
            auth_header,
            custom_headers,
            max_sse_event_size,
        )
    }

    fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        auth_header: Option<String>,
        custom_headers: HashMap<http::HeaderName, http::HeaderValue>,
    ) -> impl Future<Output = Result<(), StreamableHttpError<Self::Error>>> + Send + '_ {
        self.0
            .delete_session(uri, session_id, auth_header, custom_headers)
    }

    fn get_stream(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<http::HeaderName, http::HeaderValue>,
    ) -> impl Future<Output = Result<SseStream, StreamableHttpError<Self::Error>>> + Send + '_ {
        if last_event_id.is_none() {
            return Either::Left(futures::future::ready(Err(
                StreamableHttpError::ServerDoesNotSupportSse,
            )));
        }
        Either::Right(self.0.get_stream(
            uri,
            session_id,
            last_event_id,
            auth_header,
            custom_headers,
        ))
    }

    fn get_stream_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<http::HeaderName, http::HeaderValue>,
        max_sse_event_size: usize,
    ) -> impl Future<Output = Result<SseStream, StreamableHttpError<Self::Error>>> + Send + '_ {
        if last_event_id.is_none() {
            return Either::Left(futures::future::ready(Err(
                StreamableHttpError::ServerDoesNotSupportSse,
            )));
        }
        Either::Right(self.0.get_stream_with_max_sse_event_size(
            uri,
            session_id,
            last_event_id,
            auth_header,
            custom_headers,
            max_sse_event_size,
        ))
    }
}

type SseStream = futures::stream::BoxStream<
    'static,
    Result<sse_stream::Sse, rmcp::transport::streamable_http_client::SseError>,
>;

#[derive(Clone)]
struct McpTarget {
    name: String,
    upstream: url::Url,
    credential: Option<GrantCredential>,
    files: Option<Vec<McpFileRule>>,
}

struct McpState {
    upstream: url::Url,
    credential: Option<GrantCredential>,
    client: Option<Arc<McpClient>>,
}

struct PrivateCache {
    tools: Arc<Vec<rmcp::model::Tool>>,
    fetched: Instant,
    ttl: Duration,
}

struct Usage {
    in_flight: usize,
    last_used: tokio::time::Instant,
}

struct McpSlot {
    state: Mutex<McpState>,
    listing: Mutex<()>,
    key: std::sync::Mutex<McpCacheKey>,
    capabilities: std::sync::Mutex<Option<ServerCapabilities>>,
    private_tools: std::sync::Mutex<Option<PrivateCache>>,
    usage: std::sync::Mutex<Usage>,
    idle: Duration,
    handler: McpClientHandler,
}

struct Lease {
    slot: Arc<McpSlot>,
    client: Arc<McpClient>,
}

impl std::ops::Deref for Lease {
    type Target = McpClient;

    fn deref(&self) -> &McpClient {
        &self.client
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        {
            let mut usage = self.slot.usage();
            usage.in_flight -= 1;
            usage.last_used = tokio::time::Instant::now();
        }
        McpSlot::release_when_idle(self.slot.clone(), self.client.clone());
    }
}

impl McpSlot {
    fn key(&self) -> McpCacheKey {
        self.key
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn usage(&self) -> std::sync::MutexGuard<'_, Usage> {
        self.usage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn capabilities(&self) -> Option<ServerCapabilities> {
        self.capabilities
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn sync(state: &mut McpState, target: &McpTarget) {
        if state.upstream != target.upstream {
            state.upstream = target.upstream.clone();
            state.credential = target.credential.clone();
            state.client = None;
        } else if state.credential != target.credential {
            state.credential = target.credential.clone();
            state.client = None;
        }
    }

    async fn lease(self: &Arc<Self>, target: &McpTarget) -> anyhow::Result<Lease> {
        let mut state = self.state.lock().await;
        Self::sync(&mut state, target);
        let client = match &state.client {
            Some(client) => client.clone(),
            None => {
                let client = Arc::new(Self::connect(target, self.handler.clone()).await?);
                if let Some(info) = client.peer_info() {
                    *self
                        .capabilities
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) =
                        Some(info.capabilities.clone());
                    let supports_list_changed = info
                        .capabilities
                        .tools
                        .as_ref()
                        .and_then(|t| t.list_changed)
                        .unwrap_or(false);
                    if supports_list_changed
                        && info.protocol_version >= ProtocolVersion::V_2026_07_28
                    {
                        let key = self.key();
                        if let Some(claim) = self.handler.cache.claim_subscription(key.clone()) {
                            let peer = client.peer().clone();
                            let cache = self.handler.cache.clone();
                            let server_name = target.name.clone();
                            tokio::spawn(async move {
                                let _claim = claim;
                                let filter =
                                    SubscriptionFilter::builder().tools_list_changed().build();
                                match peer.listen(filter).await {
                                    Ok(mut sub) => {
                                        while let Ok(Some(note)) = sub.next().await {
                                            if matches!(
                                                note,
                                                ServerNotification::ToolListChangedNotification(_)
                                            ) {
                                                cache.remove(&key);
                                            }
                                        }
                                    }
                                    Err(err) => {
                                        tracing::debug!(
                                            server = %server_name,
                                            %err,
                                            "subscriptions/listen unavailable; relying on TTL"
                                        );
                                    }
                                }
                            });
                        }
                    }
                }
                state.client = Some(client.clone());
                client
            }
        };
        self.usage().in_flight += 1;
        Ok(Lease {
            slot: self.clone(),
            client,
        })
    }

    async fn connect(target: &McpTarget, handler: McpClientHandler) -> anyhow::Result<McpClient> {
        let mut headers = HashMap::new();
        if let Some(credential) = &target.credential {
            headers.insert(
                http::HeaderName::try_from(credential.header.as_str())?,
                http::HeaderValue::try_from(credential.token.expose())?,
            );
        }
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(0)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(MCP_CALL_TIMEOUT)
            .build()?;
        let config = StreamableHttpClientTransportConfig::with_uri(target.upstream.to_string())
            .custom_headers(headers);
        let transport =
            StreamableHttpClientTransport::with_client(NoStandaloneStream(http), config);
        rmcp::service::serve_client(handler, transport)
            .await
            .map_err(|error| anyhow::anyhow!("connecting to MCP grant {}: {error}", target.name))
    }

    fn release_when_idle(slot: Arc<Self>, client: Arc<McpClient>) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        runtime.spawn(async move {
            tokio::time::sleep(slot.idle).await;
            let mut state = slot.state.lock().await;
            {
                let usage = slot.usage();
                if usage.in_flight > 0 || usage.last_used.elapsed() < slot.idle {
                    return;
                }
            }
            if state
                .client
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &client))
            {
                state.client = None;
                drop(state);
                client.cancellation_token().cancel();
            }
        });
    }

    async fn evict(&self, failed: &Arc<McpClient>) {
        let mut state = self.state.lock().await;
        if state
            .client
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, failed))
        {
            state.client = None;
        }
    }

    async fn fetch(
        self: &Arc<Self>,
        cache: &McpToolCache,
        target: &McpTarget,
        key: &McpCacheKey,
        reuse: bool,
    ) -> anyhow::Result<Arc<Vec<rmcp::model::Tool>>> {
        let client = match self.lease(target).await {
            Ok(client) => client,
            Err(error) => {
                cache.remove(key);
                return Err(error);
            }
        };
        let _listing = self.listing.lock().await;
        if reuse && let Some(tools) = cache.peek(key) {
            return Ok(tools);
        }
        match client.list_all_tools_with_cache_hint().await {
            Ok(merged) => {
                let tools = Arc::new(merged.items);
                if merged.cache_scope == Some(CacheScope::Private) {
                    cache.remove(key);
                    let ttl = merged
                        .ttl_ms
                        .map(Duration::from_millis)
                        .unwrap_or(crate::mcp_cache::MCP_TOOLS_TTL);
                    *self
                        .private_tools
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(PrivateCache {
                        tools: tools.clone(),
                        fetched: Instant::now(),
                        ttl,
                    });
                } else {
                    *self
                        .private_tools
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                    cache.put_with_hint(
                        key.clone(),
                        tools.clone(),
                        merged.ttl_ms,
                        merged.cache_scope,
                    );
                }
                Ok(tools)
            }
            Err(error) => {
                cache.remove(key);
                *self
                    .private_tools
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                self.evict(&client.client).await;
                Err(error.into())
            }
        }
    }
}

/// Execution context needed by `mcp__daimyo__code_mode` to run `js.wasm` with
/// full `tools` + `mcp.<server>.<tool>(args)` proxies and policy enforcement.
#[derive(Clone)]
pub struct CodeModeContext {
    /// Component registry holding `js.wasm`.
    pub registry: Registry,
    /// Run workspace directory.
    pub work_dir: PathBuf,
    /// Extra mounts attached to the workspace.
    pub extra_mounts: Vec<molecule_host::workspace::ExtraMount>,
    /// Agent environment variables (`HOME`, `DAIMYO_HTTP_*_URL`, `TZ`, etc.).
    pub env: Vec<(String, String)>,
    /// Execution limits for one Code Mode invocation.
    pub limits: Limits,
    /// Policy hook enforcing tool allowlists, deny rules, and approvals.
    pub policy: Arc<dyn PolicyHook>,
    /// Control source delivering approval resolutions and cancels.
    pub control: Arc<dyn ControlSource>,
    /// Dynamic HTTP egress handler backed by `GrantsCell`.
    pub http_handler: Arc<GrantHttpHandler>,
}

/// Callback notified when an MCP tool or task pauses awaiting human elicitation.
pub type ElicitationCallback = Arc<dyn Fn(PendingMrtr) + Send + Sync>;

/// `molecule:tools`: the run's MCP grants, `$file`/`$out` brokering,
/// MCP `2026-07-28` extensions (Tasks, MRTR, Events, Skills, Resources,
/// Prompts), and harness-side JS Code Mode.
pub struct McpTools {
    grants: Arc<GrantsCell>,
    scope: McpScope,
    cache: Arc<McpToolCache>,
    client_idle: Duration,
    direct_max: usize,
    slots: std::sync::Mutex<HashMap<String, Arc<McpSlot>>>,
    exclusive: Arc<Mutex<()>>,
    files_client: Option<FilesClient>,
    file_roots: Arc<std::sync::RwLock<Arc<FileRoots>>>,
    work_dir: Option<PathBuf>,
    skills_dir: Option<PathBuf>,
    progress_tx: Arc<std::sync::Mutex<Option<mpsc::UnboundedSender<AgentEvent>>>>,
    traceparent: std::sync::Mutex<Option<String>>,
    code_mode: std::sync::Mutex<Option<CodeModeContext>>,
    elicitation_cb: std::sync::Mutex<Option<ElicitationCallback>>,
    event_hub: Arc<McpEventHub>,
    agent_name: String,
    agent_caller: Arc<AgentCaller>,
    turn_parent_task: std::sync::Mutex<String>,
    turn_cancel: std::sync::Mutex<CancellationToken>,
    turn_ask: std::sync::Mutex<Option<Arc<TurnAskState>>>,
    call_seq: std::sync::atomic::AtomicU64,
}

impl McpTools {
    /// Serves the MCP grants in `grants` for the agent `scope`, sharing tool
    /// lists through `cache`.
    pub fn new(grants: Arc<GrantsCell>, scope: McpScope, cache: Arc<McpToolCache>) -> Self {
        let agent_caller = Arc::new(AgentCaller::new(Arc::clone(&grants)));
        Self {
            grants,
            scope,
            cache,
            client_idle: MCP_CLIENT_IDLE,
            direct_max: MCP_DIRECT_MAX,
            slots: std::sync::Mutex::new(HashMap::new()),
            exclusive: Arc::new(Mutex::new(())),
            files_client: None,
            file_roots: Arc::new(std::sync::RwLock::new(Arc::new(FileRoots::default()))),
            work_dir: None,
            skills_dir: None,
            progress_tx: Arc::new(std::sync::Mutex::new(None)),
            traceparent: std::sync::Mutex::new(None),
            code_mode: std::sync::Mutex::new(None),
            elicitation_cb: std::sync::Mutex::new(None),
            event_hub: Arc::new(McpEventHub::new()),
            agent_name: String::new(),
            agent_caller,
            turn_parent_task: std::sync::Mutex::new(String::new()),
            turn_cancel: std::sync::Mutex::new(CancellationToken::new()),
            turn_ask: std::sync::Mutex::new(None),
            call_seq: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Attaches the streaming HTTP client and roots used for `$file`/`$out` rules.
    pub fn with_files(mut self, client: FilesClient, roots: FileRoots) -> Self {
        self.files_client = Some(client);
        *self
            .file_roots
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(roots);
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
        self.skills_dir = skills_dir;
        self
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
            .progress_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = progress_tx;
        *self
            .traceparent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = traceparent;
        *self
            .code_mode
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = code_mode;
        *self
            .elicitation_cb
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = elicitation_cb;
    }

    /// Sets the running agent's name (used to exclude built-in memory agents
    /// from `mcp__daimyo__ask_user`).
    pub fn with_agent_name(mut self, name: impl Into<String>) -> Self {
        self.agent_name = name.into();
        self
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
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(ask_state);
    }

    /// Whether `mcp__daimyo__ask_user` is offered on this turn.
    fn offers_ask_user(&self) -> bool {
        !is_memory_agent(&self.agent_name)
            && self
                .turn_ask
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_some()
    }

    /// Clears per-turn hooks when a turn ends so closed channels are dropped.
    pub fn clear_turn_context(&self) {
        self.set_turn_context(None, None, None, None);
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
    }

    /// Access to the run's SEP-3415 event hub.
    pub fn event_hub(&self) -> &Arc<McpEventHub> {
        &self.event_hub
    }

    /// Whether the run holds any MCP grant, attached memory stores, or Code Mode.
    pub fn any(&self) -> bool {
        let current = self.grants.current();
        let has_mcp = current
            .file
            .grants
            .iter()
            .any(|grant| matches!(grant, IssuedGrant::Mcp { .. }));
        let has_memory = current
            .file
            .memory
            .as_ref()
            .is_some_and(|m| !m.mounts.is_empty());
        let has_calls = !current.file.calls.is_empty();
        let has_code_mode = self
            .code_mode
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some();
        has_mcp || has_memory || has_calls || self.offers_ask_user() || has_code_mode
    }

    fn targets(current: &Current) -> Vec<McpTarget> {
        current
            .file
            .grants
            .iter()
            .filter_map(|grant| match grant {
                IssuedGrant::Mcp {
                    name,
                    upstream,
                    credential,
                    files,
                    ..
                } => Some(McpTarget {
                    name: name.clone(),
                    upstream: upstream.clone(),
                    credential: credential.clone(),
                    files: files.clone(),
                }),
                _ => None,
            })
            .collect()
    }

    fn key(&self, target: &McpTarget) -> McpCacheKey {
        McpCacheKey::new(&self.scope, &target.name, &target.upstream)
    }

    fn slots(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<McpSlot>>> {
        self.slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn slot(&self, target: &McpTarget, key: &McpCacheKey) -> Arc<McpSlot> {
        let slot = self
            .slots()
            .entry(target.name.clone())
            .or_insert_with(|| {
                Arc::new(McpSlot {
                    state: Mutex::new(McpState {
                        upstream: target.upstream.clone(),
                        credential: target.credential.clone(),
                        client: None,
                    }),
                    listing: Mutex::new(()),
                    key: std::sync::Mutex::new(key.clone()),
                    capabilities: std::sync::Mutex::new(None),
                    private_tools: std::sync::Mutex::new(None),
                    usage: std::sync::Mutex::new(Usage {
                        in_flight: 0,
                        last_used: tokio::time::Instant::now(),
                    }),
                    idle: self.client_idle,
                    handler: McpClientHandler {
                        scope: self.scope.clone(),
                        grant: target.name.clone(),
                        cache: self.cache.clone(),
                        event_hub: self.event_hub.clone(),
                        progress_tx: self.progress_tx.clone(),
                    },
                })
            })
            .clone();
        *slot
            .key
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = key.clone();
        slot
    }

    fn retain_granted(&self, targets: &[McpTarget]) {
        self.slots().retain(|name, slot| {
            let granted = targets.iter().any(|target| target.name == *name);
            if !granted {
                self.cache.remove(&slot.key());
            }
            granted
        });
    }

    async fn tools(&self, target: &McpTarget) -> anyhow::Result<Arc<Vec<rmcp::model::Tool>>> {
        let key = self.key(target);
        let slot = self.slot(target, &key);
        if let Some(priv_hit) = {
            let guard = slot
                .private_tools
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .as_ref()
                .filter(|p| p.fetched.elapsed() < p.ttl)
                .map(|p| p.tools.clone())
        } {
            return Ok(priv_hit);
        }
        if let Some(hit) = self.cache.get(&key) {
            if hit.refresh {
                Self::refresh(slot, self.cache.clone(), target.clone(), key);
            }
            return Ok(hit.tools);
        }
        slot.fetch(&self.cache, target, &key, true).await
    }

    fn refresh(slot: Arc<McpSlot>, cache: Arc<McpToolCache>, target: McpTarget, key: McpCacheKey) {
        tokio::spawn(async move {
            match tokio::time::timeout(
                MCP_REFRESH_TIMEOUT,
                slot.fetch(&cache, &target, &key, false),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => {
                    tracing::warn!(server = %target.name, %error, "an MCP tool list could not be refreshed");
                }
                Err(_) => {
                    cache.remove(&key);
                    tracing::warn!(server = %target.name, "an MCP tool list refresh timed out");
                }
            }
        });
    }

    async fn granted(&self) -> Vec<GrantedTool> {
        let current = self.grants.current();
        let targets = Self::targets(&current);
        self.retain_granted(&targets);
        let listed =
            futures::future::join_all(targets.iter().map(|target| self.tools(target))).await;
        let mut granted = Vec::new();
        for (target, tools) in targets.iter().zip(listed) {
            let tools = match tools {
                Ok(tools) => tools,
                Err(error) => {
                    tracing::warn!(server = %target.name, %error, "an MCP grant could not be listed");
                    continue;
                }
            };
            granted.extend(
                tools
                    .iter()
                    .filter(|tool| allowed(&current, &target.name, &tool.name))
                    .map(|tool| {
                        let tool = advertise_file_rules(tool, target.files.as_deref());
                        GrantedTool {
                            server: target.name.clone(),
                            tool,
                        }
                    }),
            );
        }
        granted
    }

    /// Lists every granted MCP tool directly (used by `CommandMcpTools` inside
    /// `js.wasm` so `tool list` / `tool describe` / `mcp.<server>.<tool>` can
    /// inspect all tools even when > 24 exist).
    pub async fn list_all_direct(&self) -> anyhow::Result<Vec<ToolSpec>> {
        let granted = self.granted().await;
        let mut specs: Vec<ToolSpec> = granted.iter().map(mcp_direct_spec).collect();
        let current = self.grants.current();
        if !current.file.calls.is_empty() {
            specs.extend(agent_tool_specs(&current.file));
        }
        if current
            .file
            .memory
            .as_ref()
            .is_some_and(|m| !m.mounts.is_empty())
        {
            specs.push(crate::memory::memory_search_spec());
            specs.push(crate::memory::recall_search_spec());
        }
        Ok(specs)
    }

    fn capability_servers(&self) -> CapabilityServers {
        let mut out = CapabilityServers::default();
        let slots = self.slots();
        for (name, slot) in slots.iter() {
            let Some(caps) = slot.capabilities() else {
                continue;
            };
            if caps.resources.is_some() {
                out.resources.push(name.clone());
            }
            if caps.prompts.is_some() {
                out.prompts.push(name.clone());
            }
            if caps.supports_skills() {
                out.skills.push(name.clone());
            }
            if caps
                .extensions
                .as_ref()
                .is_some_and(|ext| ext.contains_key(EVENTS_EXTENSION_ID))
            {
                out.events.push(name.clone());
            }
        }
        out.resources.sort();
        out.prompts.sort();
        out.skills.sort();
        out.events.sort();
        out
    }

    async fn search(&self, args_json: &str) -> anyhow::Result<String> {
        #[derive(serde::Deserialize)]
        struct Search {
            query: String,
        }
        let Search { query } = serde_json::from_str(args_json).map_err(|error| {
            anyhow::anyhow!("{MCP_SEARCH} takes {{\"query\": \"tool names or keywords\"}}: {error}")
        })?;
        let granted = self.granted().await;
        let found = search(&granted, &query);
        if found.is_empty() {
            return Ok(format!(
                "No MCP tool matches {query:?}. The tools are listed by server in {MCP_SEARCH}'s description."
            ));
        }
        let found: Vec<Value> = found
            .into_iter()
            .map(|granted| {
                let mut obj = serde_json::Map::new();
                obj.insert("server".to_owned(), Value::String(granted.server.clone()));
                obj.insert(
                    "tool".to_owned(),
                    Value::String(granted.tool.name.to_string()),
                );
                if let Some(title) = &granted.tool.title {
                    obj.insert("title".to_owned(), Value::String(title.clone()));
                }
                obj.insert(
                    "description".to_owned(),
                    granted
                        .tool
                        .description
                        .as_deref()
                        .map(|d| Value::String(d.to_owned()))
                        .unwrap_or(Value::Null),
                );
                obj.insert(
                    "parameters".to_owned(),
                    Value::Object((*granted.tool.input_schema).clone()),
                );
                if let Some(out_schema) = &granted.tool.output_schema {
                    obj.insert(
                        "outputSchema".to_owned(),
                        Value::Object((**out_schema).clone()),
                    );
                }
                if let Some(ann) = &granted.tool.annotations
                    && let Ok(v) = serde_json::to_value(ann)
                {
                    obj.insert("annotations".to_owned(), v);
                }
                Value::Object(obj)
            })
            .collect();
        Ok(serde_json::to_string_pretty(&found)?)
    }

    fn is_explicitly_mutating(&self, key: &McpCacheKey, slot: &McpSlot, tool: &str) -> bool {
        let check = |tools: &[rmcp::model::Tool]| {
            tools.iter().find(|t| t.name == tool).is_some_and(|t| {
                t.annotations.as_ref().and_then(|a| a.read_only_hint) == Some(false)
            })
        };
        if let Some(tools) = self.cache.peek(key) {
            return check(&tools);
        }
        let priv_guard = slot
            .private_tools
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        priv_guard.as_ref().is_some_and(|p| check(&p.tools))
    }

    async fn lease_server(
        &self,
        server: &str,
    ) -> anyhow::Result<(McpTarget, McpCacheKey, Arc<McpSlot>, Lease)> {
        let current = self.grants.current();
        let target = Self::targets(&current)
            .into_iter()
            .find(|t| t.name == server)
            .ok_or_else(|| anyhow::anyhow!("no MCP grant named {server}"))?;
        let key = self.key(&target);
        let slot = self.slot(&target, &key);
        let client = match slot.lease(&target).await {
            Ok(client) => client,
            Err(error) => {
                self.cache.remove(&key);
                return Err(error);
            }
        };
        Ok((target, key, slot, client))
    }

    async fn handle_resources(&self, args_json: &str) -> anyhow::Result<ToolOutput> {
        #[derive(serde::Deserialize)]
        struct Args {
            action: String,
            server: String,
            #[serde(default)]
            uri: Option<String>,
        }
        let args: Args = serde_json::from_str(args_json)?;
        let (_target, _key, _slot, client) = self.lease_server(&args.server).await?;
        match args.action.as_str() {
            "list" => {
                let resources = client.list_all_resources().await?;
                Ok(text_output(serde_json::to_string_pretty(&resources)?))
            }
            "read" => {
                let uri = args
                    .uri
                    .ok_or_else(|| anyhow::anyhow!("resources read requires \"uri\""))?;
                let res = client
                    .read_resource(ReadResourceRequestParams::new(uri))
                    .await?;
                let mut texts = Vec::new();
                let mut blocks = Vec::new();
                for content in res.contents {
                    match content {
                        ResourceContents::TextResourceContents { text, .. } => {
                            texts.push(text.clone());
                            blocks.push(molecule_host::hooks::ContentBlock::Text(text));
                        }
                        ResourceContents::BlobResourceContents {
                            blob,
                            mime_type,
                            uri,
                            ..
                        } => {
                            let mime =
                                mime_type.unwrap_or_else(|| "application/octet-stream".to_owned());
                            if mime.starts_with("image/") {
                                blocks.push(molecule_host::hooks::ContentBlock::Image(
                                    molecule_host::hooks::ImageBlock {
                                        mime_type: mime,
                                        data_base64: blob,
                                    },
                                ));
                            } else if mime.starts_with("audio/") {
                                blocks.push(molecule_host::hooks::ContentBlock::Audio(
                                    molecule_host::hooks::AudioBlock {
                                        mime_type: mime,
                                        data_base64: blob,
                                    },
                                ));
                            } else {
                                let s = format!(
                                    "[binary resource {uri} ({mime}, {} base64 chars)]",
                                    blob.len()
                                );
                                texts.push(s.clone());
                                blocks.push(molecule_host::hooks::ContentBlock::Text(s));
                            }
                        }
                        _ => {}
                    }
                }
                Ok(ToolOutput {
                    text: if texts.is_empty() {
                        format!("[{} resource content block(s)]", blocks.len())
                    } else {
                        texts.join("\n")
                    },
                    blocks,
                    structured_json: None,
                    meta_json: None,
                    is_error: false,
                })
            }
            other => anyhow::bail!("unknown resources action {other:?}; use \"list\" or \"read\""),
        }
    }

    async fn handle_prompts(&self, args_json: &str) -> anyhow::Result<ToolOutput> {
        #[derive(serde::Deserialize)]
        struct Args {
            action: String,
            server: String,
            #[serde(default)]
            name: Option<String>,
            #[serde(default)]
            arguments: Option<rmcp::model::JsonObject>,
        }
        let args: Args = serde_json::from_str(args_json)?;
        let (_target, _key, _slot, client) = self.lease_server(&args.server).await?;
        match args.action.as_str() {
            "list" => {
                let prompts = client.list_all_prompts().await?;
                Ok(text_output(serde_json::to_string_pretty(&prompts)?))
            }
            "get" => {
                let name = args
                    .name
                    .ok_or_else(|| anyhow::anyhow!("prompts get requires \"name\""))?;
                let mut params = GetPromptRequestParams::new(name);
                if let Some(a) = args.arguments {
                    params = params.with_arguments(a);
                }
                let result = client.get_prompt(params).await?;
                Ok(text_output(serde_json::to_string_pretty(&result)?))
            }
            other => anyhow::bail!("unknown prompts action {other:?}; use \"list\" or \"get\""),
        }
    }

    async fn handle_events(&self, args_json: &str) -> anyhow::Result<ToolOutput> {
        #[derive(serde::Deserialize)]
        struct Args {
            action: String,
            #[serde(default)]
            server: Option<String>,
            #[serde(default)]
            channel: Option<String>,
            #[serde(default)]
            cursor: Option<String>,
            #[serde(default)]
            limit: Option<u32>,
        }
        let args: Args = serde_json::from_str(args_json)?;
        if args.action == "drain" {
            let delivered = self.event_hub.drain();
            return Ok(text_output(serde_json::to_string_pretty(&delivered)?));
        }
        let server = args
            .server
            .ok_or_else(|| anyhow::anyhow!("events {} requires \"server\"", args.action))?;
        let (_target, _key, _slot, client) = self.lease_server(&server).await?;
        match args.action.as_str() {
            "list" => {
                let params = args.cursor.map(|c| json!({ "cursor": c }));
                let resp = client
                    .peer()
                    .send_request(ClientRequest::CustomRequest(CustomRequest::new(
                        "events/list",
                        params,
                    )))
                    .await?;
                let val = serde_json::to_value(resp)?;
                let parsed: EventsListResult =
                    serde_json::from_value(val.clone()).unwrap_or_default();
                let out = if parsed.channels.is_empty() && val.is_object() {
                    serde_json::to_string_pretty(&val)?
                } else {
                    serde_json::to_string_pretty(&parsed)?
                };
                Ok(text_output(out))
            }
            "poll" => {
                let mut p = serde_json::Map::new();
                if let Some(ch) = args.channel {
                    p.insert("channel".to_owned(), Value::String(ch));
                }
                if let Some(cur) = args.cursor {
                    p.insert("cursor".to_owned(), Value::String(cur));
                }
                if let Some(lim) = args.limit {
                    p.insert("limit".to_owned(), Value::from(lim));
                }
                let resp = client
                    .peer()
                    .send_request(ClientRequest::CustomRequest(CustomRequest::new(
                        "events/poll",
                        Some(Value::Object(p)),
                    )))
                    .await?;
                let val = serde_json::to_value(resp)?;
                let parsed: EventsPollResult =
                    serde_json::from_value(val.clone()).unwrap_or_default();
                let out = if parsed.events.is_empty() && val.is_object() {
                    serde_json::to_string_pretty(&val)?
                } else {
                    serde_json::to_string_pretty(&parsed)?
                };
                Ok(text_output(out))
            }
            "subscribe" => {
                let mut p = serde_json::Map::new();
                if let Some(ch) = args.channel {
                    p.insert("channel".to_owned(), Value::String(ch));
                }
                if let Some(cur) = args.cursor {
                    p.insert("cursor".to_owned(), Value::String(cur));
                }
                let resp = client
                    .peer()
                    .send_request(ClientRequest::CustomRequest(CustomRequest::new(
                        "events/stream",
                        Some(Value::Object(p)),
                    )))
                    .await?;
                Ok(text_output(serde_json::to_string_pretty(&resp)?))
            }
            other => anyhow::bail!(
                "unknown events action {other:?}; use \"list\", \"poll\", \"subscribe\", or \"drain\""
            ),
        }
    }

    async fn handle_skills(&self, args_json: &str) -> anyhow::Result<ToolOutput> {
        #[derive(serde::Deserialize)]
        struct Args {
            action: String,
            server: String,
            #[serde(default)]
            uri: Option<String>,
        }
        let args: Args = serde_json::from_str(args_json)?;
        let (_target, key, _slot, client) = self.lease_server(&args.server).await?;
        match args.action.as_str() {
            "list" => {
                let merged = client.list_all_skills_with_cache_hint().await?;
                let summaries: Vec<Value> = merged
                    .items
                    .iter()
                    .map(|s| {
                        json!({
                            "uri": s.uri,
                            "name": s.name(),
                            "description": s.frontmatter.description,
                            "fileCount": match &s.resources { rmcp::model::SkillResources::Files(f) => Value::from(f.len()), rmcp::model::SkillResources::Dynamic => Value::String("dynamic".to_owned()), _ => Value::Null },
                        })
                    })
                    .collect();
                Ok(text_output(serde_json::to_string_pretty(&summaries)?))
            }
            "get" | "materialize" => {
                let uri = args
                    .uri
                    .ok_or_else(|| anyhow::anyhow!("skills {} requires \"uri\"", args.action))?;
                let result = client.get_skill(GetSkillRequestParams::new(uri)).await?;
                let skill = &result.skill;
                let mut verified_files: Vec<(String, Vec<u8>)> = Vec::new();
                let mut skill_md = None;
                let skill_files = match &skill.resources {
                    rmcp::model::SkillResources::Files(f) => f.as_slice(),
                    _ => &[],
                };
                for res in skill_files {
                    let bytes = if let Some(cached) =
                        self.cache.skills().get(&key, &res.uri, &res.digest)
                    {
                        cached.to_vec()
                    } else {
                        let read = client
                            .read_resource(ReadResourceRequestParams::new(res.uri.clone()))
                            .await?;
                        let raw = extract_resource_bytes(&read.contents)?;
                        self.cache.skills().verify_and_put(&key, res, raw)?.to_vec()
                    };
                    let rel = res
                        .uri
                        .strip_prefix(&skill.uri)
                        .unwrap_or(&res.uri)
                        .trim_start_matches('/')
                        .to_owned();
                    let rel = if rel.is_empty() {
                        "SKILL.md".to_owned()
                    } else {
                        rel
                    };
                    if rel == "SKILL.md" {
                        skill_md = Some(String::from_utf8_lossy(&bytes).into_owned());
                    }
                    verified_files.push((rel, bytes));
                }
                if args.action == "materialize" {
                    let Some(skills_dir) = &self.skills_dir else {
                        anyhow::bail!("no skills directory is configured for this run");
                    };
                    let path = materialize_mcp_skill(
                        skills_dir,
                        &args.server,
                        skill.name(),
                        &verified_files,
                    )?;
                    return Ok(text_output(
                        json!({
                            "skill": skill.name(),
                            "uri": skill.uri,
                            "materializedAt": format!("/skills/mcp/{}/{}", args.server, skill.name()),
                            "hostFiles": verified_files.len(),
                            "ok": path.exists(),
                        })
                        .to_string(),
                    ));
                }
                Ok(text_output(serde_json::to_string_pretty(&json!({
                    "uri": skill.uri,
                    "name": skill.name(),
                    "description": skill.frontmatter.description,
                    "files": verified_files.iter().map(|(r, b)| json!({"path": r, "bytes": b.len()})).collect::<Vec<_>>(),
                    "skillMd": skill_md,
                }))?))
            }
            other => anyhow::bail!(
                "unknown skills action {other:?}; use \"list\", \"get\", or \"materialize\""
            ),
        }
    }

    async fn handle_code_mode(self: &Arc<Self>, args_json: &str) -> anyhow::Result<ToolOutput> {
        #[derive(serde::Deserialize)]
        struct Args {
            code: String,
            #[serde(default)]
            args: Vec<String>,
        }
        let args: Args = serde_json::from_str(args_json).map_err(|error| {
            anyhow::anyhow!("{MCP_CODE_MODE} takes {{\"code\": \"<js/ts code>\"}}: {error}")
        })?;
        let cm = self
            .code_mode
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or_else(|| anyhow::anyhow!("{MCP_CODE_MODE} is not enabled on this runner"))?;
        let mut ws = Workspace::new(cm.work_dir.clone(), WorkspaceMode::ReadWrite)
            .with_workspace_alias(true)
            .with_mounts(cm.extra_mounts.clone());
        if let Some(skills) = &self.skills_dir
            && let Ok(mount) = molecule_host::workspace::ExtraMount::new(
                "/skills",
                skills.clone(),
                WorkspaceMode::ReadOnly,
            )
        {
            ws = ws.with_mount(mount);
        }
        let mut cmd_args = vec!["-e".to_owned(), args.code];
        cmd_args.extend(args.args);
        let mut spec = CommandSpec::new("js", cmd_args);
        spec.env = cm.env.clone();

        let caps = CommandCapabilities {
            http_outgoing: true,
            tools_call: true,
            ..CommandCapabilities::default()
        };
        let mut command_capabilities = HashMap::new();
        for name in ["js", "bun", "node", "tool"] {
            command_capabilities.insert(name.to_owned(), caps);
        }
        let ctx = CommandHostContext {
            http_handler: cm.http_handler.clone(),
            tool_provider: Some(Arc::new(CommandMcpTools(Arc::clone(self)))),
            policy_hook: cm.policy.clone(),
            control_source: cm.control.clone(),
            command_capabilities,
            ..CommandHostContext::default()
        };
        let out = run_command_with_context(
            &cm.registry,
            &ws,
            &spec,
            &cm.limits,
            None,
            OUTPUT_CAP_BYTES,
            ctx,
        )
        .await?;
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        if out.code != 0 {
            let msg = if stderr.is_empty() {
                format!("code_mode exited with status {}:\n{stdout}", out.code)
            } else if stdout.is_empty() {
                stderr
            } else {
                format!("{stdout}\n{stderr}")
            };
            return Ok(ToolOutput {
                text: msg,
                blocks: Vec::new(),
                structured_json: None,
                meta_json: None,
                is_error: true,
            });
        }
        let text = if stderr.is_empty() {
            stdout
        } else if stdout.is_empty() {
            stderr
        } else {
            format!("{stdout}\n[stderr]\n{stderr}")
        };
        Ok(text_output(text))
    }

    async fn try_broker_file_call(
        &self,
        current: &Current,
        target: &McpTarget,
        tool: &str,
        arguments: &rmcp::model::JsonObject,
    ) -> anyhow::Result<Option<ToolOutput>> {
        let Some(rules) = target.files.as_deref().filter(|r| !r.is_empty()) else {
            return Ok(None);
        };
        let Some(client) = &self.files_client else {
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
        let trace = self
            .traceparent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_deref()
            .and_then(|tp| http::HeaderValue::from_str(tp).ok());
        let broker = Broker {
            rules,
            grants: &current.file,
            client,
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

    async fn poll_task(
        &self,
        client: &Lease,
        server: &str,
        tool: &str,
        arguments: &Value,
        initial: rmcp::model::Task,
    ) -> anyhow::Result<ToolOutput> {
        let task_id = initial.task_id.clone();
        let mut poll_ms = initial.poll_interval_ms;
        let started = Instant::now();
        let mut last_status = initial.status_message.clone().unwrap_or_default();
        loop {
            let sleep_dur = poll_ms
                .map(Duration::from_millis)
                .unwrap_or(MCP_TASK_DEFAULT_POLL)
                .clamp(Duration::from_millis(50), MCP_TASK_MAX_POLL);
            tokio::time::sleep(sleep_dur).await;
            if started.elapsed() > MCP_CALL_TIMEOUT {
                let _ = client
                    .cancel_task(CancelTaskParams::new(task_id.clone()))
                    .await;
                anyhow::bail!("MCP task {task_id} on {server}/{tool} timed out");
            }
            let fetched = client.get_task(GetTaskParams::new(task_id.clone())).await?;
            let detailed = fetched.task;
            poll_ms = detailed.task.poll_interval_ms;
            if let Some(msg) = &detailed.task.status_message
                && msg != &last_status
            {
                last_status = msg.clone();
                if let Some(tx) = self
                    .progress_tx
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
                {
                    let _ = tx.send(AgentEvent::TextDelta {
                        msg: format!("mcp-task:{task_id}"),
                        block: 0,
                        kind: ContractDeltaKind::ToolOutput,
                        offset: 0,
                        text: format!("[task {task_id}] {msg}\n"),
                    });
                }
            }
            match detailed.payload {
                TaskPayload::Working => continue,
                TaskPayload::Completed { result } => {
                    let call_result: rmcp::model::CallToolResult =
                        serde_json::from_value(Value::Object(result))?;
                    return Ok(rmcp_result_to_tool_output(&call_result));
                }
                TaskPayload::Failed { error } => {
                    let msg = error
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("MCP task failed");
                    return Ok(ToolOutput {
                        text: msg.to_owned(),
                        blocks: Vec::new(),
                        structured_json: Some(Value::Object(error).to_string()),
                        meta_json: None,
                        is_error: true,
                    });
                }
                TaskPayload::Cancelled => {
                    return Ok(ToolOutput {
                        text: format!("MCP task {task_id} was cancelled"),
                        blocks: Vec::new(),
                        structured_json: None,
                        meta_json: None,
                        is_error: true,
                    });
                }
                TaskPayload::InputRequired { input_requests } => {
                    let (auto, elicitations) = split_input_requests(&input_requests);
                    if elicitations.is_empty() && !auto.is_empty() {
                        client
                            .update_task(rmcp::model::UpdateTaskParams::new(task_id.clone(), auto))
                            .await?;
                        continue;
                    }
                    let pending = PendingMrtr {
                        server: server.to_owned(),
                        tool: tool.to_owned(),
                        arguments: arguments.clone(),
                        request_state: None,
                        task_id: Some(task_id.clone()),
                        resolved_responses: auto,
                        elicitations,
                    };
                    return Ok(self.record_pending_elicitation(pending));
                }
                _ => {
                    anyhow::bail!("unexpected MCP task payload for {task_id}");
                }
            }
        }
    }

    fn record_pending_elicitation(&self, pending: PendingMrtr) -> ToolOutput {
        if let Some(work) = &self.work_dir
            && let Err(err) = save_pending_mrtr(work, &pending)
        {
            tracing::warn!(%err, "could not persist pending MRTR elicitation");
        }
        let summary = pending
            .elicitations
            .iter()
            .map(|e| match &e.url {
                Some(url) => format!("{} ({url})", e.message),
                None => e.message.clone(),
            })
            .collect::<Vec<_>>()
            .join("; ");
        if let Some(cb) = self
            .elicitation_cb
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
        {
            cb(pending);
        }
        text_output(format!(
            "Recorded elicitation awaiting user input: {summary}. End your turn now; the user's answer will resume this request on the next turn."
        ))
    }

    /// Resumes a host-persisted [`PendingMrtr`] elicitation (either MRTR
    /// `requestState` or SEP-2663 `tasks/update`) using the user's next-turn
    /// input, returning the resumed tool output.
    pub async fn resume_pending_mrtr(
        &self,
        pending: &PendingMrtr,
        user_input: &Value,
    ) -> anyhow::Result<ToolOutput> {
        let current = self.grants.current();
        anyhow::ensure!(
            allowed(&current, &pending.server, &pending.tool),
            "tool {} is no longer granted on {}",
            pending.tool,
            pending.server
        );
        let target = Self::targets(&current)
            .into_iter()
            .find(|t| t.name == pending.server)
            .ok_or_else(|| anyhow::anyhow!("no MCP grant named {}", pending.server))?;
        let key = self.key(&target);
        let slot = self.slot(&target, &key);
        let client = slot.lease(&target).await?;

        let mut responses: InputResponses = pending.resolved_responses.clone();
        for elicit in &pending.elicitations {
            responses.insert(
                elicit.request_key.clone(),
                build_elicitation_response(elicit, user_input),
            );
        }

        if let Some(task_id) = &pending.task_id {
            client
                .update_task(rmcp::model::UpdateTaskParams::new(
                    task_id.clone(),
                    responses,
                ))
                .await?;
            let fetched = client.get_task(GetTaskParams::new(task_id.clone())).await?;
            let detailed = fetched.task;
            return match detailed.payload {
                TaskPayload::Completed { result } => {
                    let call_result: rmcp::model::CallToolResult =
                        serde_json::from_value(Value::Object(result))?;
                    Ok(rmcp_result_to_tool_output(&call_result))
                }
                TaskPayload::Failed { error } => {
                    let msg = error
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("MCP task failed");
                    Ok(ToolOutput {
                        text: msg.to_owned(),
                        blocks: Vec::new(),
                        structured_json: Some(Value::Object(error).to_string()),
                        meta_json: None,
                        is_error: true,
                    })
                }
                TaskPayload::Cancelled => Ok(ToolOutput {
                    text: format!("MCP task {task_id} was cancelled"),
                    blocks: Vec::new(),
                    structured_json: None,
                    meta_json: None,
                    is_error: true,
                }),
                TaskPayload::InputRequired { input_requests } => {
                    let (auto, elicitations) = split_input_requests(&input_requests);
                    if elicitations.is_empty() && !auto.is_empty() {
                        client
                            .update_task(rmcp::model::UpdateTaskParams::new(task_id.clone(), auto))
                            .await?;
                        return self
                            .poll_task(
                                &client,
                                &pending.server,
                                &pending.tool,
                                &pending.arguments,
                                detailed.task,
                            )
                            .await;
                    }
                    Ok(self.record_pending_elicitation(PendingMrtr {
                        server: pending.server.clone(),
                        tool: pending.tool.clone(),
                        arguments: pending.arguments.clone(),
                        request_state: None,
                        task_id: Some(task_id.clone()),
                        resolved_responses: auto,
                        elicitations,
                    }))
                }
                _ => {
                    self.poll_task(
                        &client,
                        &pending.server,
                        &pending.tool,
                        &pending.arguments,
                        detailed.task,
                    )
                    .await
                }
            };
        }

        let arguments: rmcp::model::JsonObject =
            pending.arguments.as_object().cloned().unwrap_or_default();
        let traceparent = self
            .traceparent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut request_state: Option<String> = pending
            .request_state
            .as_ref()
            .and_then(Value::as_str)
            .map(str::to_owned);
        let mut input_responses: Option<InputResponses> = Some(responses);

        for _round in 0..=DEFAULT_MRTR_MAX_ROUNDS {
            let mut params =
                CallToolRequestParams::new(pending.tool.clone()).with_arguments(arguments.clone());
            if let Some(tp) = &traceparent {
                params.set_traceparent(tp);
            }
            if let Some(rs) = request_state.take() {
                params = params.with_request_state(rs);
            }
            if let Some(ir) = input_responses.take() {
                params = params.with_input_responses(ir);
            }
            match client.call_tool_once(params).await? {
                CallToolResponse::Complete(result) => {
                    return Ok(rmcp_result_to_tool_output(&result));
                }
                CallToolResponse::Task(created) => {
                    return self
                        .poll_task(
                            &client,
                            &pending.server,
                            &pending.tool,
                            &pending.arguments,
                            created.task,
                        )
                        .await;
                }
                CallToolResponse::InputRequired(req) => {
                    let empty = rmcp::model::InputRequests::new();
                    let (auto, elicitations) =
                        split_input_requests(req.input_requests.as_ref().unwrap_or(&empty));
                    if elicitations.is_empty() && !auto.is_empty() {
                        request_state = req.request_state;
                        input_responses = Some(auto);
                        continue;
                    }
                    return Ok(self.record_pending_elicitation(PendingMrtr {
                        server: pending.server.clone(),
                        tool: pending.tool.clone(),
                        arguments: pending.arguments.clone(),
                        request_state: req.request_state.map(Value::String),
                        task_id: None,
                        resolved_responses: auto,
                        elicitations,
                    }));
                }
                _ => {
                    anyhow::bail!(
                        "unexpected MCP call_tool_once response while resuming {}/{}",
                        pending.server,
                        pending.tool
                    );
                }
            }
        }
        anyhow::bail!(
            "MCP MRTR resume on {}/{} exceeded {} rounds",
            pending.server,
            pending.tool,
            DEFAULT_MRTR_MAX_ROUNDS
        )
    }

    async fn call_rich(&self, name: &str, args_json: &str) -> anyhow::Result<ToolOutput> {
        let Some((server, tool)) = mcp_name(name) else {
            anyhow::bail!("{name} is not an MCP tool");
        };
        let current = self.grants.current();
        anyhow::ensure!(
            allowed(&current, server, tool),
            "tool {tool} is not granted on {server}"
        );
        let arguments: rmcp::model::JsonObject = if args_json.trim().is_empty() {
            Default::default()
        } else {
            serde_json::from_str(args_json)?
        };
        let target = Self::targets(&current)
            .into_iter()
            .find(|target| target.name == server)
            .ok_or_else(|| anyhow::anyhow!("no MCP grant named {server}"))?;
        let key = self.key(&target);
        let slot = self.slot(&target, &key);

        let _exclusive_guard = if self.is_explicitly_mutating(&key, &slot, tool) {
            Some(self.exclusive.lock().await)
        } else {
            None
        };

        if let Some(brokered) = self
            .try_broker_file_call(&current, &target, tool, &arguments)
            .await?
        {
            return Ok(brokered);
        }

        let client = match slot.lease(&target).await {
            Ok(client) => client,
            Err(error) => {
                self.cache.remove(&key);
                return Err(error);
            }
        };

        let traceparent = self
            .traceparent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let args_value = Value::Object(arguments.clone());
        let mut request_state: Option<String> = None;
        let mut input_responses: Option<InputResponses> = None;

        for _round in 0..=DEFAULT_MRTR_MAX_ROUNDS {
            let mut params =
                CallToolRequestParams::new(tool.to_owned()).with_arguments(arguments.clone());
            if let Some(tp) = &traceparent {
                params.set_traceparent(tp);
            }
            if let Some(rs) = request_state.take() {
                params = params.with_request_state(rs);
            }
            if let Some(ir) = input_responses.take() {
                params = params.with_input_responses(ir);
            }
            let response = match client.call_tool_once(params).await {
                Ok(resp) => resp,
                Err(error) => {
                    self.cache.remove(&key);
                    slot.evict(&client.client).await;
                    return Err(error.into());
                }
            };
            match response {
                CallToolResponse::Complete(result) => {
                    return Ok(rmcp_result_to_tool_output(&result));
                }
                CallToolResponse::Task(created) => {
                    return self
                        .poll_task(&client, server, tool, &args_value, created.task)
                        .await;
                }
                CallToolResponse::InputRequired(req) => {
                    let empty = rmcp::model::InputRequests::new();
                    let (auto, elicitations) =
                        split_input_requests(req.input_requests.as_ref().unwrap_or(&empty));
                    if elicitations.is_empty() && !auto.is_empty() {
                        request_state = req.request_state;
                        input_responses = Some(auto);
                        continue;
                    }
                    let pending = PendingMrtr {
                        server: server.to_owned(),
                        tool: tool.to_owned(),
                        arguments: args_value,
                        request_state: req.request_state.map(Value::String),
                        task_id: None,
                        resolved_responses: auto,
                        elicitations,
                    };
                    return Ok(self.record_pending_elicitation(pending));
                }
                _ => anyhow::bail!("unsupported CallToolResponse variant from {server}/{tool}"),
            }
        }
        anyhow::bail!("MCP tool {server}/{tool} exceeded {DEFAULT_MRTR_MAX_ROUNDS} MRTR rounds")
    }
}

/// Thin wrapper over [`McpTools`] exposed to `js.wasm` via `molecule:tools/call`:
/// always lists all granted tools directly (without the 24-tool collapse and
/// without exposing recursive `mcp__daimyo__code_mode`).
pub struct CommandMcpTools(pub Arc<McpTools>);

#[async_trait::async_trait]
impl ToolProvider for CommandMcpTools {
    async fn list(&self) -> anyhow::Result<Vec<ToolSpec>> {
        self.0.list_all_direct().await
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
}

#[derive(Default)]
struct CapabilityServers {
    resources: Vec<String>,
    prompts: Vec<String>,
    skills: Vec<String>,
    events: Vec<String>,
}

struct GrantedTool {
    server: String,
    tool: rmcp::model::Tool,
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

fn split_input_requests(
    requests: &rmcp::model::InputRequests,
) -> (InputResponses, Vec<PendingElicitation>) {
    let mut auto = InputResponses::new();
    let mut elicitations = Vec::new();
    for (key, req) in requests {
        match req {
            InputRequest::ListRoots(_) => {
                auto.insert(
                    key.clone(),
                    json!({
                        "roots": [
                            {"uri": "file:///work", "name": "work"},
                            {"uri": "file:///workspace", "name": "workspace"},
                        ]
                    }),
                );
            }
            InputRequest::Elicitation(elicit) => match &elicit.params {
                ElicitRequestParams::FormElicitationParams {
                    message,
                    requested_schema,
                    ..
                } => {
                    elicitations.push(PendingElicitation {
                        request_key: key.clone(),
                        message: message.clone(),
                        mode: "form".to_owned(),
                        requested_schema: serde_json::to_value(requested_schema).ok(),
                        url: None,
                        elicitation_id: None,
                    });
                }
                ElicitRequestParams::UrlElicitationParams {
                    message,
                    url,
                    elicitation_id,
                    ..
                } => {
                    elicitations.push(PendingElicitation {
                        request_key: key.clone(),
                        message: message.clone(),
                        mode: "url".to_owned(),
                        requested_schema: None,
                        url: Some(url.clone()),
                        elicitation_id: (!elicitation_id.is_empty())
                            .then(|| elicitation_id.clone()),
                    });
                }
                _ => {}
            },
            _ => {}
        }
    }
    (auto, elicitations)
}

/// Maps the user's next-turn message into an MCP `ElicitResult` JSON object
/// (`{action: "accept", content?: ...}` or `{action: "decline"}`).
fn build_elicitation_response(elicit: &PendingElicitation, user_input: &Value) -> Value {
    let prompt_text = user_input
        .get("prompt")
        .and_then(Value::as_str)
        .or_else(|| user_input.as_str())
        .map(str::trim);
    if let Some(text) = prompt_text {
        let lower = text.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "cancel" | "decline" | "deny" | "no" | "abort"
        ) {
            return json!({ "action": "decline" });
        }
    }
    if elicit.mode == "url" {
        return json!({ "action": "accept" });
    }
    let content = if let Some(text) = prompt_text
        && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(text)
    {
        Value::Object(map)
    } else if let Some(obj) = user_input.as_object()
        && !(obj.len() == 1 && obj.contains_key("prompt"))
    {
        Value::Object(obj.clone())
    } else {
        let answer = prompt_text
            .map(str::to_owned)
            .unwrap_or_else(|| user_input.to_string());
        let single_prop = elicit
            .requested_schema
            .as_ref()
            .and_then(|s| s.get("properties"))
            .and_then(Value::as_object)
            .filter(|props| props.len() == 1)
            .and_then(|props| props.keys().next().cloned());
        let key = single_prop.unwrap_or_else(|| "answer".to_owned());
        let mut map = serde_json::Map::new();
        map.insert(key, Value::String(answer));
        Value::Object(map)
    };
    json!({ "action": "accept", "content": content })
}

fn extract_resource_bytes(contents: &[ResourceContents]) -> anyhow::Result<Vec<u8>> {
    let Some(first) = contents.first() else {
        anyhow::bail!("empty resource response");
    };
    match first {
        ResourceContents::TextResourceContents { text, .. } => Ok(text.as_bytes().to_vec()),
        ResourceContents::BlobResourceContents { blob, .. } => {
            decode_base64(blob).map_err(|e| anyhow::anyhow!("decoding base64 skill resource: {e}"))
        }
        _ => anyhow::bail!("unsupported MCP resource content variant"),
    }
}

fn decode_base64(input: &str) -> Result<Vec<u8>, String> {
    let clean: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let val = |b: u8| -> Result<u8, String> {
        match b {
            b'A'..=b'Z' => Ok(b - b'A'),
            b'a'..=b'z' => Ok(b - b'a' + 26),
            b'0'..=b'9' => Ok(b - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            other => Err(format!("invalid base64 byte {other}")),
        }
    };
    if !clean.len().is_multiple_of(4) {
        return Err("invalid base64 length".to_owned());
    }
    let mut out = Vec::with_capacity(clean.len() / 4 * 3);
    for chunk in clean.chunks_exact(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            let c = val(chunk[2])?;
            out.push((b << 4) | (c >> 2));
            if chunk[3] != b'=' {
                let d = val(chunk[3])?;
                out.push((c << 6) | d);
            }
        }
    }
    Ok(out)
}

fn search<'a>(granted: &'a [GrantedTool], query: &str) -> Vec<&'a GrantedTool> {
    let terms: Vec<String> = query
        .split(|c: char| c.is_whitespace() || c == ',')
        .filter(|term| !term.is_empty())
        .map(|term| term.trim_start_matches(MCP_PREFIX).to_lowercase())
        .collect();
    let mut scored: Vec<(bool, usize, &GrantedTool)> = granted
        .iter()
        .filter_map(|granted| {
            let server = granted.server.to_lowercase();
            let tool = granted.tool.name.to_lowercase();
            let description = granted
                .tool
                .description
                .as_deref()
                .unwrap_or_default()
                .to_lowercase();
            let exact = terms.iter().any(|term| {
                *term == tool
                    || ["__", ".", "/"]
                        .iter()
                        .any(|sep| *term == format!("{server}{sep}{tool}"))
            });
            let score = terms
                .iter()
                .map(|term| {
                    if server.contains(term.as_str()) || tool.contains(term.as_str()) {
                        2
                    } else if description.contains(term.as_str()) {
                        1
                    } else {
                        0
                    }
                })
                .sum::<usize>();
            (exact || score > 0).then_some((exact, score, granted))
        })
        .collect();
    scored.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)));
    scored
        .into_iter()
        .take(MCP_SEARCH_MAX)
        .map(|(_, _, granted)| granted)
        .collect()
}

fn mcp_search_spec(granted: &[GrantedTool]) -> ToolSpec {
    let mut description = format!(
        "Look MCP tools up before calling them with {MCP_CALL}: returns each matching tool's server, name, description, JSON Schema parameters, outputSchema and annotations. Query with tool names from the list below (several at once, space-separated) or with keywords.\n\nMCP tools by server:",
    );
    let mut server: Option<&str> = None;
    for granted in granted {
        if server == Some(granted.server.as_str()) {
            description.push_str(", ");
        } else {
            description.push_str("\n- ");
            description.push_str(&granted.server);
            description.push_str(": ");
            server = Some(&granted.server);
        }
        description.push_str(&granted.tool.name);
    }
    ToolSpec {
        name: MCP_SEARCH.to_owned(),
        title: Some("Search MCP Tools".to_owned()),
        description,
        parameters_json: json!({
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Tool names or keywords, space-separated."
                }
            },
            "required": ["query"]
        })
        .to_string(),
        output_schema_json: None,
        annotations_json: Some(json!({"readOnlyHint": true}).to_string()),
    }
}

fn mcp_direct_spec(granted: &GrantedTool) -> ToolSpec {
    ToolSpec {
        name: format!("{MCP_PREFIX}{}__{}", granted.server, granted.tool.name),
        title: granted.tool.title.clone(),
        description: granted
            .tool
            .description
            .as_deref()
            .unwrap_or_default()
            .to_owned(),
        parameters_json: Value::Object((*granted.tool.input_schema).clone()).to_string(),
        output_schema_json: granted
            .tool
            .output_schema
            .as_ref()
            .map(|s| Value::Object((**s).clone()).to_string()),
        annotations_json: granted
            .tool
            .annotations
            .as_ref()
            .and_then(|a| serde_json::to_string(a).ok()),
    }
}

fn mcp_call_spec() -> ToolSpec {
    ToolSpec {
        name: MCP_CALL.to_owned(),
        title: Some("Call MCP Tool".to_owned()),
        description: format!("Call an MCP tool. Look its parameters up with {MCP_SEARCH} first."),
        parameters_json: json!({
            "type": "object",
            "properties": {
                "server": {"type": "string", "description": format!("The tool's server, as {MCP_SEARCH} lists it.")},
                "tool": {"type": "string", "description": "The tool's name."},
                "arguments": {"type": "object", "description": "The tool's arguments, matching its parameters."}
            },
            "required": ["server", "tool", "arguments"]
        })
        .to_string(),
        output_schema_json: None,
        annotations_json: None,
    }
}

fn mcp_resources_spec(servers: &[String]) -> ToolSpec {
    ToolSpec {
        name: MCP_RESOURCES.to_owned(),
        title: Some("MCP Resources".to_owned()),
        description: format!(
            "List or read MCP resources from servers supporting resources ({}).",
            servers.join(", ")
        ),
        parameters_json: json!({
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["list", "read"]},
                "server": {"type": "string"},
                "uri": {"type": "string", "description": "Resource URI (required for action=\"read\")."}
            },
            "required": ["action", "server"]
        })
        .to_string(),
        output_schema_json: None,
        annotations_json: Some(json!({"readOnlyHint": true}).to_string()),
    }
}

fn mcp_prompts_spec(servers: &[String]) -> ToolSpec {
    ToolSpec {
        name: MCP_PROMPTS.to_owned(),
        title: Some("MCP Prompts".to_owned()),
        description: format!(
            "List or fetch MCP prompt templates from servers supporting prompts ({}).",
            servers.join(", ")
        ),
        parameters_json: json!({
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["list", "get"]},
                "server": {"type": "string"},
                "name": {"type": "string", "description": "Prompt name (required for action=\"get\")."},
                "arguments": {"type": "object"}
            },
            "required": ["action", "server"]
        })
        .to_string(),
        output_schema_json: None,
        annotations_json: Some(json!({"readOnlyHint": true}).to_string()),
    }
}

fn mcp_events_spec(servers: &[String]) -> ToolSpec {
    ToolSpec {
        name: MCP_EVENTS.to_owned(),
        title: Some("MCP Events".to_owned()),
        description: format!(
            "List, poll, subscribe, or drain typed MCP events (SEP-3415) from servers supporting events ({}).",
            servers.join(", ")
        ),
        parameters_json: json!({
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["list", "poll", "subscribe", "drain"]},
                "server": {"type": "string"},
                "channel": {"type": "string"},
                "cursor": {"type": "string"},
                "limit": {"type": "integer"}
            },
            "required": ["action"]
        })
        .to_string(),
        output_schema_json: None,
        annotations_json: Some(json!({"readOnlyHint": true}).to_string()),
    }
}

fn mcp_skills_spec(servers: &[String]) -> ToolSpec {
    ToolSpec {
        name: MCP_SKILLS.to_owned(),
        title: Some("MCP Skills".to_owned()),
        description: format!(
            "Discover, verify, and optionally materialize remote skills (SEP-2640) from servers supporting skills ({}).",
            servers.join(", ")
        ),
        parameters_json: json!({
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["list", "get", "materialize"]},
                "server": {"type": "string"},
                "uri": {"type": "string", "description": "Skill URI (required for action=\"get\" or \"materialize\")."}
            },
            "required": ["action", "server"]
        })
        .to_string(),
        output_schema_json: None,
        annotations_json: Some(json!({"readOnlyHint": true}).to_string()),
    }
}

fn mcp_code_mode_spec() -> ToolSpec {
    ToolSpec {
        name: MCP_CODE_MODE.to_owned(),
        title: Some("Code Mode (TypeScript/JS)".to_owned()),
        description: "Run sandboxed TypeScript/JavaScript inside the Wasm JS runtime with `mcp.<server>.<tool>(args)` proxies, `tools.list()`, `tools.describe(name)`, `fetch()` (subject to HTTP grants), and `/work` filesystem access. Ideal for chaining multiple MCP calls, filtering large results in code, and returning a compact summary.".to_owned(),
        parameters_json: json!({
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "TypeScript or JavaScript body (top-level await and return supported)."},
                "args": {"type": "array", "items": {"type": "string"}, "description": "Optional argv passed to process.argv."}
            },
            "required": ["code"]
        })
        .to_string(),
        output_schema_json: None,
        annotations_json: None,
    }
}

/// Wrapper implementing [`ToolProvider`] for `Arc<McpTools>` so `mcp__daimyo__code_mode`
/// can hand a [`CommandMcpTools`] handle to nested `js.wasm` invocations.
#[derive(Clone)]
pub struct SharedMcpTools(pub Arc<McpTools>);

#[async_trait::async_trait]
impl ToolProvider for SharedMcpTools {
    async fn list(&self) -> anyhow::Result<Vec<ToolSpec>> {
        self.0.list().await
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
            return self.0.handle_code_mode(&args_json).await;
        }
        self.0.invoke_rich(name, args_json).await
    }
}

#[async_trait::async_trait]
impl ToolProvider for McpTools {
    async fn list(&self) -> anyhow::Result<Vec<ToolSpec>> {
        let granted = self.granted().await;
        let mut specs = if granted.is_empty() {
            Vec::new()
        } else if granted.len() <= self.direct_max {
            granted.iter().map(mcp_direct_spec).collect()
        } else {
            vec![mcp_search_spec(&granted), mcp_call_spec()]
        };

        let caps = self.capability_servers();
        if !caps.resources.is_empty() {
            specs.push(mcp_resources_spec(&caps.resources));
        }
        if !caps.prompts.is_empty() {
            specs.push(mcp_prompts_spec(&caps.prompts));
        }
        if !caps.events.is_empty() {
            specs.push(mcp_events_spec(&caps.events));
        }
        if !caps.skills.is_empty() {
            specs.push(mcp_skills_spec(&caps.skills));
        }
        let current = self.grants.current();
        if !current.file.calls.is_empty() {
            specs.extend(agent_tool_specs(&current.file));
        }
        if current
            .file
            .memory
            .as_ref()
            .is_some_and(|m| !m.mounts.is_empty())
        {
            specs.push(crate::memory::memory_search_spec());
            specs.push(crate::memory::recall_search_spec());
        }
        if self.offers_ask_user() {
            specs.push(ask_user_spec());
        }
        if self
            .code_mode
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some()
        {
            specs.push(mcp_code_mode_spec());
        }
        Ok(specs)
    }

    async fn invoke(&self, name: String, args_json: String) -> anyhow::Result<String> {
        let out = self.invoke_rich(name, args_json).await?;
        if out.is_error {
            anyhow::bail!(out.text);
        }
        Ok(out.text)
    }

    async fn invoke_rich(&self, name: String, args_json: String) -> anyhow::Result<ToolOutput> {
        match name.as_str() {
            MCP_SEARCH => Ok(text_output(self.search(&args_json).await?)),
            MCP_CALL => {
                let (name, args_json) = unwrap_mcp_call(&args_json).map_err(anyhow::Error::msg)?;
                self.call_rich(&name, &args_json).await
            }
            MCP_RESOURCES => self.handle_resources(&args_json).await,
            MCP_PROMPTS => self.handle_prompts(&args_json).await,
            MCP_EVENTS => self.handle_events(&args_json).await,
            MCP_SKILLS => self.handle_skills(&args_json).await,
            crate::memory::MEMORY_SEARCH_TOOL => {
                crate::memory::exec_memory_search(&self.grants, &args_json).await
            }
            crate::memory::RECALL_SEARCH_TOOL => {
                crate::memory::exec_recall_search(&self.grants, &args_json).await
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
            _ => self.call_rich(&name, &args_json).await,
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
/// that allows it: `(canonical url, token)`.
pub fn select_git_grant(
    grants: &[IssuedGrant],
    url: &str,
    service: GitService,
) -> anyhow::Result<(String, String)> {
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
    let mut found_repo = false;
    for grant in grants {
        let IssuedGrant::Git {
            upstream,
            repo: pattern,
            access,
            token,
            ..
        } = grant
        else {
            continue;
        };
        if upstream.origin() != parsed.origin() {
            continue;
        }
        let Ok(pattern) = RepoPattern::parse(pattern) else {
            continue;
        };
        if !pattern.matches_repo(repo) {
            continue;
        }
        found_repo = true;
        if service == GitService::ReceivePack && *access != GitAccess::Write {
            continue;
        }
        let base = upstream.as_str().trim_end_matches('/');
        return Ok((format!("{base}/{repo}.git"), token.expose().to_owned()));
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
        let (repo_url, token) = select_git_grant(&current.file.grants, url, service)?;
        let remote = molecule_cli::git::HttpGitRemote::new(
            self.client.clone(),
            vec![molecule_cli::git::GitRemotePolicy {
                url_prefix: repo_url.clone(),
                token: Some(token),
            }],
        );
        remote.connect(&repo_url, service).await
    }
}

/// The molecule event sink of one turn: each event mapped to the agent
/// contract (§13.4) and handed to the turn's A2A stream, with full
/// `ToolResult` content-block preservation and mid-turn checkpoint persistence.
pub struct Events {
    tx: mpsc::UnboundedSender<AgentEvent>,
    jobs: Option<molecule_host::jobs::SessionJobs>,
    call_names: std::sync::Mutex<HashMap<String, String>>,
    checkpoint_tx: Option<mpsc::UnboundedSender<Vec<u8>>>,
}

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
        }
    }

    /// Attaches a channel receiving mid-turn `Event::Checkpoint` snapshots.
    pub fn with_checkpoints(mut self, tx: mpsc::UnboundedSender<Vec<u8>>) -> Self {
        self.checkpoint_tx = Some(tx);
        self
    }
}

#[async_trait::async_trait]
impl EventSink for Events {
    async fn emit(&self, path: &str, event: Event) {
        if let Some(native_id) = path.split('/').find(|part| part.starts_with("job-")) {
            if let Some(jobs) = &self.jobs
                && let Some(text) = event_text(&event)
            {
                jobs.append_output(native_id, &text).await;
            }
            return;
        }
        if let Event::Checkpoint(bytes) = event {
            if let Some(tx) = &self.checkpoint_tx {
                let _ = tx.send(bytes);
            }
            return;
        }
        let is_full = match &event {
            Event::ToolCall(call) => {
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
        if let Some(mapped) = map_event_with_scope(event, is_full) {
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

/// One molecule event as an agent contract event (SPEC-0003 §6.4); `None`
/// for what the contract does not carry (usage: spend comes from LiteLLM;
/// checkpoints: persisted directly by the runner).
pub fn map_event(event: Event) -> Option<AgentEvent> {
    map_event_with_scope(event, true)
}

fn map_event_with_scope(event: Event, is_full_tool_result: bool) -> Option<AgentEvent> {
    Some(match event {
        Event::Text(text) => AgentEvent::Text {
            text: text.text,
            msg: Some(text.msg),
            block: Some(text.block),
        },
        Event::Reasoning(text) => AgentEvent::Reasoning {
            text: text.text,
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
            text: delta.text,
        },
        Event::ToolCall(call) => {
            let unwrapped = (call.name == MCP_CALL)
                .then(|| unwrap_mcp_call(&call.args_json).ok())
                .flatten();
            let (name, args_json) = unwrapped.unwrap_or((call.name, call.args_json));
            let server = (!is_meta_tool(&name))
                .then(|| mcp_name(&name).map(|(server, _)| server.to_owned()))
                .flatten();
            AgentEvent::ToolCall {
                args: serde_json::from_str(&args_json).unwrap_or(Value::String(args_json)),
                id: call.id,
                name,
                server,
            }
        }
        Event::ToolResult(result) => {
            let (full_result, result_truncated) =
                build_contract_tool_result(is_full_tool_result, &result.output, &result.blocks);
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
            state: json!({ "plan": plan }),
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
    use super::*;
    use daimyo_types::grants::SecretString;

    #[tokio::test]
    async fn background_policy_audits_and_approvals_keep_the_native_origin() {
        use daimyo_types::tool_policy::{
            ToolPolicies, ToolPolicy, ToolPolicyContext, ToolPolicyEntry,
        };
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let requests = captured.clone();
        let app = axum::Router::new().route(
            "/{*path}",
            axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
                let requests = requests.clone();
                async move {
                    requests.lock().await.push(body);
                    axum::Json(serde_json::json!({"allowed": true}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let session = daimyo_types::ids::SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
        let mut file = daimyo_types::grants::GrantsFile::new(
            daimyo_types::workload::Workload::Session(session),
            vec![IssuedGrant::DaimyoApi {
                name: "api".to_owned(),
                upstream: format!("http://{address}/").parse().unwrap(),
                token: SecretString::new("token"),
            }],
        );
        file.tool_policies = Some(ToolPolicies {
            org: Vec::new(),
            harness: Vec::new(),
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
        server.abort();
    }

    /// A fake Streamable-HTTP MCP server and what it saw.
    #[derive(Default)]
    struct FakeMcp {
        tool: String,
        /// Delay before answering `initialize`.
        connect_delay: std::time::Duration,
        /// Answer `initialize` with a 500 while set.
        failing: std::sync::atomic::AtomicBool,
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
        McpScope::new(
            org.parse().unwrap(),
            project.parse().unwrap(),
            agent.parse().unwrap(),
        )
    }

    /// A session of agent `acme/web/bot` with a cache of its own.
    /// The search and call pair whatever the number of tools, as an agent
    /// with more than [`MCP_DIRECT_MAX`] of them gets.
    fn mcp_tools(grants: Arc<GrantsCell>) -> McpTools {
        McpTools::new(grants, test_scope("acme", "web", "bot"), Arc::default()).with_direct_max(0)
    }

    impl McpTools {
        /// Lists up to `max` tools directly instead of [`MCP_DIRECT_MAX`].
        fn with_direct_max(mut self, max: usize) -> Self {
            self.direct_max = max;
            self
        }

        /// Releases unused clients after `idle` instead of [`MCP_CLIENT_IDLE`].
        fn with_client_idle(mut self, idle: std::time::Duration) -> Self {
            self.client_idle = idle;
            self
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
            let delay = std::time::Duration::from_millis(400);
            let (slow_a, url_a) = fake_mcp("a_tool", delay).await;
            let (slow_b, url_b) = fake_mcp("b_tool", delay).await;
            let (fast, url_c) = fake_mcp("c_tool", std::time::Duration::ZERO).await;
            let grants = Arc::new(GrantsCell::new(mcp_grants_file(vec![
                mcp_grant("a", &url_a, None),
                mcp_grant("b", &url_b, None),
                mcp_grant("c", &url_c, None),
            ])));
            let mcp = mcp_tools(grants);
            let started = std::time::Instant::now();
            let specs = mcp.granted().await;
            let elapsed = started.elapsed();
            assert!(elapsed >= delay, "{elapsed:?}");
            assert!(elapsed < delay * 2, "serial listing: {elapsed:?}");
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
        assert_eq!(classify("update_plan"), ToolKind::Orchestration);
        // Spelled like an MCP tool on a `daimyo` grant, but no grant's tool.
        assert_eq!(classify(MCP_SEARCH), ToolKind::Orchestration);
    }

    #[test]
    fn git_grants_cover_group_patterns_and_refuse_push_on_read() {
        let grants = [
            git("so/*", GitAccess::Read),
            git("so/app", GitAccess::Write),
        ];
        let (url, token) = select_git_grant(
            &grants,
            "https://git.example/so/sub/lib.git",
            GitService::UploadPack,
        )
        .unwrap();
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
                output_tokens: 1
            }))
            .is_none()
        );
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
                catalog.contains("\n- web: search\n- notes: notes_get"),
                "{catalog}"
            );
            // Names only: no tool's description or schema rides along.
            assert!(!catalog.contains("a tool"), "{catalog}");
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
                    "description": "a tool",
                    "parameters": {"type": "object"},
                }])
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
        // A term in a name outranks one in a description; at most ten.
        let pages = names("page web");
        assert_eq!(pages.len(), MCP_SEARCH_MAX);
        assert_eq!(pages[0], "web/fetch");
        assert_eq!(pages[1], "docs/page_0");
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
            let (fake, url) = fake_mcp("search", std::time::Duration::from_millis(150)).await;
            let cache = Arc::new(McpToolCache::with_limits(std::time::Duration::ZERO, 8));
            let scope = test_scope("acme", "web", "bot");
            let first = session(&url, "first", scope.clone(), &cache);
            first.list().await.unwrap();
            assert_eq!(FakeMcp::count(&fake.lists), 1);

            let second = Arc::new(session(&url, "second", scope, &cache));
            // Concurrent lists all serve the stale entry at once.
            let started = std::time::Instant::now();
            let listed = futures::future::join_all((0..5).map(|_| second.granted())).await;
            assert!(started.elapsed() < std::time::Duration::from_millis(100));
            for specs in listed {
                assert_eq!(names(&specs), ["mcp__web__search"]);
            }
            // Lists while the refresh is in flight do not start another.
            second.list().await.unwrap();
            eventually(|| FakeMcp::count(&fake.lists) == 2).await;
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert_eq!(FakeMcp::count(&fake.lists), 2);
            assert_eq!(FakeMcp::count(&fake.initializes), 2);
        })
        .await;
    }

    #[tokio::test]
    async fn a_failing_call_drops_the_shared_entry() {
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
            assert!(cache.is_empty());

            let second = session(&url, "second", scope, &cache);
            assert_eq!(names(&second.granted().await), ["mcp__web__search"]);
            assert_eq!(FakeMcp::count(&fake.lists), 2);
        })
        .await;
    }

    #[tokio::test]
    async fn a_failing_list_drops_the_shared_entry() {
        bounded(async {
            use std::sync::atomic::Ordering::SeqCst;
            let (fake, url) = fake_mcp("search", std::time::Duration::ZERO).await;
            let cache = Arc::new(McpToolCache::with_limits(std::time::Duration::ZERO, 8));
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
                }),
                McpTool::Entry(ToolPolicyEntry {
                    name: "instacart_place_order".to_owned(),
                    policy: ToolPolicy::Ask,
                    when: None,
                }),
                McpTool::Entry(ToolPolicyEntry {
                    name: "*".to_owned(),
                    policy: ToolPolicy::Allow,
                    when: None,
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
            let seen_traceparent = Arc::new(std::sync::Mutex::new(None::<String>));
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
                                    *tp_cap.lock().unwrap() = Some(tp.to_owned());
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
            assert_eq!(
                seen_traceparent.lock().unwrap().as_deref(),
                Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
            );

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
}
