//! Daimyo's implementations of the molecule host hooks (SPEC-0003 §6):
//! `molecule:policy` over the tool permission policies, `molecule:tools`
//! over MCP grants, `molecule:git/remote` over git grants, and the event
//! sink that turns molecule events into the agent contract's vocabulary.

use std::collections::HashMap;
use std::sync::Arc;

use daimyo_sidecar::mcp::{Parked, audit, park};
use daimyo_types::contract::{AgentEvent, DeltaKind as ContractDeltaKind};
use daimyo_types::crd::GitAccess;
use daimyo_types::git_pattern::RepoPattern;
use daimyo_types::grants::{GrantCredential, IssuedGrant};
use daimyo_types::tool_policy::ToolDecision;
use futures::future::Either;
use molecule_host::hooks::{
    ApprovalPayload, Control, ControlSource, DeltaKind, Event, EventSink, GitConnection, GitRemote,
    GitService, PolicyHook, PolicyVerdict, ToolCall, ToolProvider, ToolSpec,
};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClient, StreamableHttpClientTransportConfig, StreamableHttpError,
    StreamableHttpPostResponse,
};
use serde_json::Value;
use tokio::sync::{Mutex, mpsc};

use crate::grants::{Current, GrantsCell};
use crate::mcp_cache::{McpCacheKey, McpScope, McpToolCache};

/// Prefix of an MCP tool's name inside the runner: `mcp__<grant>__<tool>`,
/// the spelling the sidecar's journal already splits (§8.7). Policy, audit
/// and the journal see this name; the model reaches the tool through
/// [`MCP_CALL`].
const MCP_PREFIX: &str = "mcp__";

/// The tool the model looks MCP tools up with: their descriptions and
/// parameter schemas, on demand. Every granted tool's schema in every model
/// request would cost far more context than the conversation itself.
///
/// Both meta-tools are named the way Claude Code names an MCP tool: a request
/// whose tools do not look like Claude Code's is billed by Anthropic as
/// third-party usage, and claude-bridge then fails closed (`wire_names`).
const MCP_SEARCH: &str = "mcp__daimyo__search_tools";

/// The tool the model calls an MCP tool through: `{server, tool, arguments}`.
const MCP_CALL: &str = "mcp__daimyo__call_tool";

/// The most tools one [`MCP_SEARCH`] describes.
const MCP_SEARCH_MAX: usize = 10;
/// Up to this many granted MCP tools are given to the model directly, each
/// with its own schema, under its `mcp__<grant>__<tool>` name. The search and
/// call pair exists because hundreds of schemas are more context than a
/// conversation; an agent whose whole job is a dozen tools (a tutor, a form
/// filler) pays for the detour on every call and gains nothing from it.
const MCP_DIRECT_MAX: usize = 24;

/// The longest tool result summary a `tool_result` event carries.
const SUMMARY_MAX_BYTES: usize = 4096;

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
        "bash" => ToolKind::Builtin("bash"),
        "read_file" | "write_file" | "edit_file" | "glob" | "grep" => ToolKind::Builtin("files"),
        // Spelled like an MCP tool, but only describes tools already granted.
        MCP_SEARCH => ToolKind::Orchestration,
        _ => match mcp_name(name) {
            Some((server, tool)) => ToolKind::Mcp {
                server: server.to_owned(),
                tool: tool.to_owned(),
            },
            None => ToolKind::Orchestration,
        },
    }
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
        // No policy block: the allowlists alone apply, as in the sidecar.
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
                    // No decision escapes the audit (§9.4).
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
                // The agent waits on this id through its control source, so a
                // cancel still reaches it while a person decides (molecule §2.5).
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

/// Whether `tool` on MCP grant `server` passes the grant's allowlist and is
/// not statically denied (§9.1, §9.4).
fn mcp_allowed(grants: &GrantsCell, server: &str, tool: &str) -> bool {
    allowed(&grants.current(), server, tool)
}

/// [`mcp_allowed`] against one grants set.
fn allowed(current: &Current, server: &str, tool: &str) -> bool {
    let listed = current.file.grants.iter().any(|grant| match grant {
        IssuedGrant::Mcp { name, tools, .. } if name == server => {
            tools.as_ref().is_none_or(|tools| {
                tools
                    .iter()
                    .any(|entry| daimyo_types::tool_policy::glob_matches(entry.name(), tool))
            })
        }
        _ => false,
    });
    let hidden = current
        .policy
        .as_ref()
        .is_some_and(|policy| policy.gate.hides_mcp(server, tool));
    listed && !hidden
}

type McpClient =
    rmcp::service::RunningService<rmcp::service::RoleClient, rmcp::model::ClientConfig>;

/// How long a background refresh may run before its cache entry is dropped
/// instead: an entry whose refresh never ends would never be refreshed again.
const MCP_REFRESH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// How long a session keeps an MCP client it is not using. Releasing it ends
/// the server-side session (rmcp sends the Streamable-HTTP `DELETE`), so an
/// idle run holds no gateway sessions: the LiteLLM MCP gateway caps one
/// caller (every agent of an org shares its key) at 100 live sessions and
/// refuses new `initialize`s once they are all in use.
const MCP_CLIENT_IDLE: std::time::Duration = std::time::Duration::from_secs(60);

/// rmcp's Streamable-HTTP client without the standalone notification stream.
///
/// A standalone `GET` stream stays open for the whole MCP session, and the
/// LiteLLM MCP gateway counts it as a request in flight, so a session holding
/// one can never be evicted and the gateway's per-caller session cap fills.
/// Declining it the way a server's 405 does keeps request/response traffic
/// intact; resuming an interrupted POST response (`last_event_id` set) still
/// goes through. Server-pushed notifications on that stream are given up.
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
        // The inner future is the client's own (`Send`); borrowing `self` in
        // an async block instead would need `C: Sync`.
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

/// One MCP grant as the current set describes it.
#[derive(Clone)]
struct McpTarget {
    name: String,
    upstream: url::Url,
    credential: Option<GrantCredential>,
}

/// What the session holds for one MCP grant: the connection.
struct McpState {
    upstream: url::Url,
    /// The credential the client was connected with.
    credential: Option<GrantCredential>,
    client: Option<Arc<McpClient>>,
}

/// How a slot's client is being used: calls in flight and the last finish.
/// Changed only while `state` is held, so the idle release and a new lease
/// never race.
struct Usage {
    in_flight: usize,
    last_used: tokio::time::Instant,
}

/// One server's slot. `state` is held while connecting, so one server
/// connects at most once at a time and other servers are never blocked by
/// it; it is never held while listing or calling. `listing` makes
/// concurrent lists of one server share a single fetch.
struct McpSlot {
    state: Mutex<McpState>,
    listing: Mutex<()>,
    /// The shared-cache key of the grant's current upstream, readable
    /// without `state`.
    key: std::sync::Mutex<McpCacheKey>,
    usage: std::sync::Mutex<Usage>,
    /// How long an unused client is kept ([`MCP_CLIENT_IDLE`]).
    idle: std::time::Duration,
}

/// A client in use: counted in flight until dropped, then released once the
/// slot has been idle for its idle period.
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
    /// Brings `state` in line with `target`: a new upstream is another
    /// server, so its client goes; a rotated credential also retires the
    /// client, which sends the credential it was connected with.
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

    /// The connected client of `target` for one use, connecting on first use
    /// or after the grant changed. Other servers connect meanwhile.
    async fn lease(self: &Arc<Self>, target: &McpTarget) -> anyhow::Result<Lease> {
        let mut state = self.state.lock().await;
        Self::sync(&mut state, target);
        let client = match &state.client {
            Some(client) => client.clone(),
            None => {
                let client = Arc::new(Self::connect(target).await?);
                state.client = Some(client.clone());
                client
            }
        };
        // Counted under `state`, so an idle release cannot take it now.
        self.usage().in_flight += 1;
        Ok(Lease {
            slot: self.clone(),
            client,
        })
    }

    async fn connect(target: &McpTarget) -> anyhow::Result<McpClient> {
        let mut headers = HashMap::new();
        if let Some(credential) = &target.credential {
            headers.insert(
                http::HeaderName::try_from(credential.header.as_str())?,
                http::HeaderValue::try_from(credential.token.expose())?,
            );
        }
        // rmcp's own reqwest settings: no idle pooling, no redirects (custom
        // headers must not be replayed to a redirect target).
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(0)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let config = StreamableHttpClientTransportConfig::with_uri(target.upstream.to_string())
            .custom_headers(headers);
        let transport =
            StreamableHttpClientTransport::with_client(NoStandaloneStream(http), config);
        rmcp::service::serve_client(rmcp::model::ClientConfig::default(), transport)
            .await
            .map_err(|error| anyhow::anyhow!("connecting to MCP grant {}: {error}", target.name))
    }

    /// After the idle period, releases `client` if nothing used the slot
    /// since: the slot forgets it and its MCP session ends. A client that
    /// was replaced meanwhile is ended once its last user drops it.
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

    /// Forgets the client after a failure of `failed`, unless something
    /// already replaced it.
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

    /// Fetches `target`'s raw tool list through this session's connection
    /// and stores it in `cache`. A failure drops both the client (a server
    /// that restarted reconnects) and the shared entry. With `reuse`, a list
    /// another fetch stored while this one waited is returned instead.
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
        // Concurrent lists share one fetch; the late one finds the cache.
        let _listing = self.listing.lock().await;
        if reuse && let Some(tools) = cache.peek(key) {
            return Ok(tools);
        }
        match client.list_all_tools().await {
            Ok(tools) => {
                let tools = Arc::new(tools);
                cache.put(key.clone(), tools.clone());
                Ok(tools)
            }
            Err(error) => {
                cache.remove(key);
                self.evict(&client.client).await;
                Err(error.into())
            }
        }
    }
}

/// `molecule:tools`: the run's MCP grants, listed and called through an MCP
/// client holding each grant's credential (§9.1).
///
/// Servers connect and list concurrently. Each server's raw tool list lives
/// in the runner-wide [`McpToolCache`], shared by every session of the same
/// org, project and agent: a cached list is served with no network I/O, even
/// before this session has connected, and one older than the cache's TTL is
/// refreshed in the background through this session's connection. The
/// allowlist and policy are applied from the current grants at every list,
/// so they need no refetch. Clients are per session and connect on first
/// use with the session's credential. A list or call that fails drops the
/// server's client and its shared list; a changed upstream is another cache
/// key. A rotated credential reconnects the client (the credential is a
/// header fixed at connect) and keeps the tool list.
pub struct McpTools {
    grants: Arc<GrantsCell>,
    scope: McpScope,
    cache: Arc<McpToolCache>,
    /// How long a session keeps an MCP client it is not using.
    client_idle: std::time::Duration,
    /// The most granted tools given to the model directly ([`MCP_DIRECT_MAX`]).
    direct_max: usize,
    /// Held only to look up or insert a slot, never across an await.
    slots: std::sync::Mutex<HashMap<String, Arc<McpSlot>>>,
}

impl McpTools {
    /// Serves the MCP grants in `grants` for the agent `scope`, sharing tool
    /// lists through `cache`.
    pub fn new(grants: Arc<GrantsCell>, scope: McpScope, cache: Arc<McpToolCache>) -> Self {
        Self {
            grants,
            scope,
            cache,
            client_idle: MCP_CLIENT_IDLE,
            direct_max: MCP_DIRECT_MAX,
            slots: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Whether the run holds any MCP grant.
    pub fn any(&self) -> bool {
        self.grants
            .current()
            .file
            .grants
            .iter()
            .any(|grant| matches!(grant, IssuedGrant::Mcp { .. }))
    }

    /// The MCP grants of `current`, in grant order.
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
                    ..
                } => Some(McpTarget {
                    name: name.clone(),
                    upstream: upstream.clone(),
                    credential: credential.clone(),
                }),
                _ => None,
            })
            .collect()
    }

    /// The shared-cache key of `target`: no credential in it.
    fn key(&self, target: &McpTarget) -> McpCacheKey {
        McpCacheKey::new(&self.scope, &target.name, &target.upstream)
    }

    fn slots(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<McpSlot>>> {
        self.slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The slot of `target`, created empty on first use, and noting the
    /// cache key `target` has now.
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
                    usage: std::sync::Mutex::new(Usage {
                        in_flight: 0,
                        last_used: tokio::time::Instant::now(),
                    }),
                    idle: self.client_idle,
                })
            })
            .clone();
        *slot
            .key
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = key.clone();
        slot
    }

    /// Forgets the servers whose grant is gone, and their shared lists.
    fn retain_granted(&self, targets: &[McpTarget]) {
        self.slots().retain(|name, slot| {
            let granted = targets.iter().any(|target| target.name == *name);
            if !granted {
                self.cache.remove(&slot.key());
            }
            granted
        });
    }

    /// The raw tool list of `target`: the shared cache's, else fetched once.
    async fn tools(&self, target: &McpTarget) -> anyhow::Result<Arc<Vec<rmcp::model::Tool>>> {
        let key = self.key(target);
        let slot = self.slot(target, &key);
        if let Some(hit) = self.cache.get(&key) {
            if hit.refresh {
                Self::refresh(slot, self.cache.clone(), target.clone(), key);
            }
            return Ok(hit.tools);
        }
        slot.fetch(&self.cache, target, &key, true).await
    }

    /// Refreshes the stale entry of `key` in the background through this
    /// session's connection. The cache hands out one refresh per key at a
    /// time; a failed or overlong refresh drops the entry.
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

    /// The tools the grants allow, server by server in grant order. One
    /// unreachable server must not take the others away: it is skipped.
    async fn granted(&self) -> Vec<GrantedTool> {
        let current = self.grants.current();
        let targets = Self::targets(&current);
        self.retain_granted(&targets);
        // Every server at once; `join_all` keeps grant order.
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
                    .map(|tool| GrantedTool {
                        server: target.name.clone(),
                        tool: tool.clone(),
                    }),
            );
        }
        granted
    }

    /// `mcp_search`: the tools `args_json`'s query names or describes, with
    /// their parameter schemas.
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
                serde_json::json!({
                    "server": granted.server,
                    "tool": granted.tool.name,
                    "description": granted.tool.description,
                    "parameters": granted.tool.input_schema,
                })
            })
            .collect();
        Ok(serde_json::to_string_pretty(&found)?)
    }
}

/// One MCP tool a run may call.
struct GrantedTool {
    server: String,
    tool: rmcp::model::Tool,
}

/// The tools `query` names or describes, best first, at most
/// [`MCP_SEARCH_MAX`]: first every tool a term names exactly (`tool`,
/// `server.tool`, `server/tool`, `server__tool` or `mcp__server__tool`), then
/// the tools whose server, name or description hold the most terms, a term
/// in the server or name counting double.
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
    // A stable sort: equal scores keep grant order.
    scored.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)));
    scored
        .into_iter()
        .take(MCP_SEARCH_MAX)
        .map(|(_, _, granted)| granted)
        .collect()
}

/// The `mcp_search` tool. Its description lists every granted tool by
/// server, names only: the model knows what exists without the schemas.
fn mcp_search_spec(granted: &[GrantedTool]) -> ToolSpec {
    let mut description = format!(
        "Look MCP tools up before calling them with {MCP_CALL}: returns each matching tool's server, name, description and JSON Schema parameters. Query with tool names from the list below (several at once, space-separated) or with keywords.\n\nMCP tools by server:",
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
        description,
        parameters_json: serde_json::json!({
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
    }
}

/// One granted MCP tool as the model sees it when tools are listed directly:
/// the name policy and the journal already use, the server's own description
/// and its parameter schema.
fn mcp_direct_spec(granted: &GrantedTool) -> ToolSpec {
    ToolSpec {
        name: format!("{MCP_PREFIX}{}__{}", granted.server, granted.tool.name),
        description: granted
            .tool
            .description
            .as_deref()
            .unwrap_or_default()
            .to_owned(),
        parameters_json: serde_json::Value::Object((*granted.tool.input_schema).clone())
            .to_string(),
    }
}

/// The `mcp_call` tool.
fn mcp_call_spec() -> ToolSpec {
    ToolSpec {
        name: MCP_CALL.to_owned(),
        description: format!("Call an MCP tool. Look its parameters up with {MCP_SEARCH} first."),
        parameters_json: serde_json::json!({
            "type": "object",
            "properties": {
                "server": {"type": "string", "description": format!("The tool's server, as {MCP_SEARCH} lists it.")},
                "tool": {"type": "string", "description": "The tool's name."},
                "arguments": {"type": "object", "description": "The tool's arguments, matching its parameters."}
            },
            "required": ["server", "tool", "arguments"]
        })
        .to_string(),
    }
}

#[async_trait::async_trait]
impl ToolProvider for McpTools {
    /// The granted MCP tools themselves when there are at most
    /// [`MCP_DIRECT_MAX`] of them, else [`MCP_SEARCH`] and [`MCP_CALL`].
    async fn list(&self) -> anyhow::Result<Vec<ToolSpec>> {
        let granted = self.granted().await;
        if granted.is_empty() {
            return Ok(Vec::new());
        }
        if granted.len() <= self.direct_max {
            return Ok(granted.iter().map(mcp_direct_spec).collect());
        }
        Ok(vec![mcp_search_spec(&granted), mcp_call_spec()])
    }

    async fn invoke(&self, name: String, args_json: String) -> anyhow::Result<String> {
        match name.as_str() {
            MCP_SEARCH => self.search(&args_json).await,
            MCP_CALL => {
                let (name, args_json) = unwrap_mcp_call(&args_json).map_err(anyhow::Error::msg)?;
                self.call(&name, &args_json).await
            }
            _ => self.call(&name, &args_json).await,
        }
    }
}

impl McpTools {
    /// Calls the MCP tool `name` (`mcp__<grant>__<tool>`) with `args_json`.
    async fn call(&self, name: &str, args_json: &str) -> anyhow::Result<String> {
        let Some((server, tool)) = mcp_name(name) else {
            anyhow::bail!("{name} is not an MCP tool");
        };
        // The policy hook already decided the call; the allowlist is checked
        // again here because a call can only reach a granted tool.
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
        let client = match slot.lease(&target).await {
            Ok(client) => client,
            Err(error) => {
                self.cache.remove(&key);
                return Err(error);
            }
        };
        let result = match client
            .call_tool(
                rmcp::model::CallToolRequestParams::new(tool.to_owned()).with_arguments(arguments),
            )
            .await
        {
            Ok(result) => result,
            Err(error) => {
                self.cache.remove(&key);
                slot.evict(&client.client).await;
                return Err(error.into());
            }
        };
        let text = tool_text(&result);
        if result.is_error.unwrap_or(false) {
            anyhow::bail!(text);
        }
        Ok(text)
    }
}

/// The readable output of an MCP tool result: its text contents joined, else
/// its structured content as JSON.
fn tool_text(result: &rmcp::model::CallToolResult) -> String {
    let texts: Vec<String> = result
        .content
        .iter()
        .filter_map(|content| {
            serde_json::to_value(content)
                .ok()?
                .get("text")?
                .as_str()
                .map(str::to_owned)
        })
        .collect();
    if !texts.is_empty() {
        return texts.join("\n");
    }
    result
        .structured_content
        .as_ref()
        .map(Value::to_string)
        .unwrap_or_default()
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
    // The repository path is checked on the URL as written, with the
    // sidecar's rules (no `%`, `//` or `..`, GitLab's segment charset):
    // URL parsing would resolve or keep escapes the pattern match must not
    // see.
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
/// contract (§13.4) and handed to the turn's A2A stream.
pub struct Events {
    tx: mpsc::UnboundedSender<AgentEvent>,
    jobs: Option<molecule_host::jobs::SessionJobs>,
}

impl Events {
    /// Forwards mapped events to `tx`. Nested paths append to their job.
    pub fn new(
        tx: mpsc::UnboundedSender<AgentEvent>,
        jobs: Option<molecule_host::jobs::SessionJobs>,
    ) -> Self {
        Self { tx, jobs }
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
        if let Some(mapped) = map_event(event) {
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
/// for what the contract does not carry (usage: spend comes from LiteLLM).
pub fn map_event(event: Event) -> Option<AgentEvent> {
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
            // The journal records the MCP tool an `mcp_call` reaches, as it
            // would a direct call; a malformed one stays as the model sent it.
            let unwrapped = (call.name == MCP_CALL)
                .then(|| unwrap_mcp_call(&call.args_json).ok())
                .flatten();
            let (name, args_json) = unwrapped.unwrap_or((call.name, call.args_json));
            // The meta-tools are spelled like MCP tools but reach no grant.
            let server = (name != MCP_SEARCH && name != MCP_CALL)
                .then(|| mcp_name(&name).map(|(server, _)| server.to_owned()))
                .flatten();
            AgentEvent::ToolCall {
                args: serde_json::from_str(&args_json).unwrap_or(Value::String(args_json)),
                id: call.id,
                name,
                server,
            }
        }
        Event::ToolResult(result) => AgentEvent::ToolResult {
            id: result.id,
            ok: !result.is_error,
            summary: truncate(&result.output, SUMMARY_MAX_BYTES),
            result: None,
            result_truncated: false,
        },
        Event::Plan(plan) => AgentEvent::Checkpoint {
            label: "plan".to_owned(),
            state: serde_json::json!({ "plan": plan }),
        },
        Event::Usage(_) => return None,
    })
}

/// `text` cut to at most `max` bytes on a character boundary, marked when cut.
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
}
