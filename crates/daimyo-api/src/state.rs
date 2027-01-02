//! Shared state for the HTTP layer: dependencies, org lookups and discovery.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use daimyo_authz::{Action, Authorizer, AuthzContext, AuthzRequest, Resource};
use daimyo_config::CompiledRevision;
use daimyo_engine::{AuthzSource, EngineDeps};
use daimyo_events::NatsRouter;
use daimyo_identity::{Authenticator, IssuerConfig, Signer, TaskTokenIssuer};
use daimyo_sandbox::PolicySource;
use daimyo_store::{Store, StoreError, approvals, endpoints, orgs, revisions, workflow_runs};
use daimyo_types::crd::OrgSpec;
use daimyo_types::ids::{OrgName, RevisionId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::workload::Workload;
use daimyo_workflow::{Approvals, WorkflowAdmission, WorkflowDeps};
use serde_json::Value;
use sha2::{Digest, Sha256};
use url::Url;

use crate::dto::{EndpointView, OperationView, RevisionView};

/// Longest an OIDC discovery document is reused without revalidating (§7.1).
const DISCOVERY_TTL: Duration = Duration::from_secs(300);

/// Maximum age a previously fetched `jwks_uri` may still be served when
/// upstream discovery returns a transient transport error, timeout, 429, or 5xx.
const DISCOVERY_STALE_TTL: Duration = Duration::from_secs(86_400);

/// Coalesces concurrent OIDC discovery refreshes per issuer without blocking
/// cache hits for other issuers.
#[derive(Default)]
struct IssuerDiscoveryCache {
    entries: HashMap<String, DiscoveredIssuer>,
    inflight: HashMap<String, Weak<tokio::sync::Mutex<()>>>,
}

/// Everything the HTTP layer needs to serve a request.
pub struct ApiState {
    /// The engine's admission service and its dependencies.
    pub engine: Arc<EngineDeps>,
    /// Signs the task tokens the sidecar presents (§7.2, P4).
    pub signer: Arc<dyn Signer>,
    /// JetStream contexts the SSE routes tail.
    pub nats: NatsRouter,
    /// Base URL of this deployment, used to build absolute links.
    pub public_base_url: Url,
    /// The sandbox service the sandbox routes call (§10).
    pub sandbox: Arc<daimyo_sandbox::SandboxService>,
    /// Starts, reads and cancels workflow runs (§14.1).
    pub workflows: WorkflowAdmission,
    /// Lists and resolves approvals (§11.4).
    pub approvals: Approvals,
    /// Reads webhook verification secrets (§12.4).
    pub secrets: Arc<dyn daimyo_broker::SecretStore>,
    /// The engine's admission service.
    admission: daimyo_engine::Admission,
    /// Bearer authentication and task-token verification.
    authenticator: Authenticator,
    /// The org task-token issuer.
    issuer: Arc<TaskTokenIssuer>,
    /// Whether a revision is `Ready` only with a passing attestation (M5, F3).
    ///
    /// True by default; the server sets it from `requireAttestations`. The
    /// attestation `POST` route re-evaluates the gate with this flag when a
    /// report arrives.
    require_attestations: bool,
    /// Cached OIDC discovery documents, keyed by issuer URL.
    discovery: Mutex<IssuerDiscoveryCache>,
    /// Shared HTTP client for OIDC issuer discovery (reuses TLS/connections).
    discovery_client: reqwest::Client,
    /// The workflow admission M4 wires in (§11, §14.1).
    ///
    /// Always `Some` once M4's [`WorkflowSetup`] builds the services: the MCP
    /// workflow and approval tools call through these same traits, and
    /// answer `unavailable` when absent.
    workflow: Option<Arc<daimyo_workflow::WorkflowAdmission>>,
    /// The approval service M4 wires in (§11.4).
    approval: Option<Arc<daimyo_workflow::Approvals>>,
    /// `Host` values `/mcp` accepts (§14.3): rmcp refuses any other host as
    /// DNS-rebinding protection. Starts as the host of the public base URL
    /// plus loopback; the server adds the in-cluster Service names.
    ///
    /// MCP itself is stateless (no `Mcp-Session-Id`), so the server keeps no
    /// per-client MCP state and any replica answers any request.
    mcp_allowed_hosts: Vec<String>,
    /// Policy and delivery settings for MCP SEP-3415 webhook subscriptions.
    mcp_webhooks: McpWebhookConfig,
    /// Creates, addresses and closes sessions (§11a, §14.1).
    sessions: daimyo_engine::session::Sessions,
    /// Creates and coordinates runtime swarms (SPEC-0005).
    swarms: daimyo_engine::Swarms,
    places: daimyo_engine::Places,
    /// StateStore and DocStore data stores (P1b).
    data_stores: daimyo_engine::stores::DataStores,
    /// Manages organization-owned runtime `Budget` resources (§8.4–8.5).
    budgets: daimyo_engine::Budgets,
    /// The last NATS probe `/readyz` reports; the server's background
    /// checker writes it (see [`crate::NatsHealth::run`]).
    nats_health: Arc<crate::NatsHealth>,
    /// Live configuration writes; absent only in read-only test setups.
    pub(crate) managed_store: Option<Arc<dyn crate::routes::managed::ManagedCrStore>>,
    pub(crate) managed_harness_images: daimyo_config::HarnessImages,
}

/// Configuration for MCP SEP-3415 webhook event subscriptions and delivery.
///
/// Defaults enforce strict public-only SSRF protection (blocking all IANA
/// special-purpose IPv4/IPv6 ranges) and mandatory endpoint verification.
#[derive(Clone, Debug)]
pub struct McpWebhookConfig {
    /// Hostnames or wildcard patterns (e.g. `*.home.shdr.ch`) exempt from
    /// endpoint verification (SEP-3415 allowlist mode).
    pub allowed_hosts: Vec<String>,
    /// Hostnames or wildcard patterns permitted to resolve to private/loopback
    /// IP addresses (e.g. in-cluster receivers or homelab hosts).
    pub private_allowed_hosts: Vec<String>,
    /// When `true`, allows private/loopback IP addresses for any webhook host
    /// (intended for local tests or explicit private-network deployments).
    pub allow_private_hosts: bool,
    /// Optional extra PEM CA bundle trusted for outbound HTTPS webhook calls.
    pub extra_ca_pem: Option<Vec<u8>>,
    /// Maximum non-expired subscriptions per `(org, principal)`.
    pub max_subscriptions_per_principal: usize,
    /// Default subscription TTL when the client omits `ttlMs`.
    pub default_ttl: Duration,
    /// Minimum granted TTL floor when `ttlMs` is specified.
    pub min_ttl: Duration,
    /// Maximum granted TTL ceiling when `ttlMs` is specified.
    pub max_ttl: Duration,
    /// Whether explicit `ttlMs: null` (no-expiry) subscriptions are allowed.
    pub allow_no_expiry: bool,
    /// Per-attempt HTTP timeout for verification and event delivery.
    pub delivery_timeout: Duration,
    /// Dual-sign grace period after secret rotation.
    pub secret_rotation_grace: Duration,
    /// Duration a verified `(org, principal, callback_url)` stays cached.
    pub verification_cache_ttl: Duration,
    /// Duration of sustained failures before suspending a subscription.
    pub suspend_after: Duration,
    /// Maximum retry attempts per occurrence before advancing with a gap.
    pub max_event_attempts: u32,
    /// Initial exponential retry backoff (`base * 2^(attempt - 1)`).
    pub retry_base_backoff: Duration,
    /// Backstop poll interval for the background webhook worker.
    pub worker_poll_interval: Duration,
    /// Minimum allowed heartbeat interval for `events/stream` (SEP-3415).
    pub stream_min_heartbeat: Duration,
    /// Default heartbeat interval for `events/stream` when omitted by the client.
    pub stream_default_heartbeat: Duration,
    /// Maximum allowed heartbeat interval for `events/stream` (SEP-3415).
    pub stream_max_heartbeat: Duration,
}

impl Default for McpWebhookConfig {
    fn default() -> Self {
        Self {
            allowed_hosts: Vec::new(),
            private_allowed_hosts: Vec::new(),
            allow_private_hosts: false,
            extra_ca_pem: None,
            max_subscriptions_per_principal: 100,
            default_ttl: Duration::from_secs(3_600),
            min_ttl: Duration::from_secs(60),
            max_ttl: Duration::from_secs(86_400),
            allow_no_expiry: true,
            delivery_timeout: Duration::from_secs(5),
            secret_rotation_grace: Duration::from_secs(300),
            verification_cache_ttl: Duration::from_secs(86_400),
            suspend_after: Duration::from_secs(600),
            max_event_attempts: 5,
            retry_base_backoff: Duration::from_secs(1),
            worker_poll_interval: Duration::from_secs(1),
            stream_min_heartbeat: Duration::from_secs(5),
            stream_default_heartbeat: Duration::from_secs(25),
            stream_max_heartbeat: Duration::from_secs(45),
        }
    }
}

/// The workflow services the HTTP layer needs (M4 Task C).
///
/// Bundled so [`ApiState::new`] stays under the argument limit: the workflow
/// dependencies, the authorizer workflow admission and approvals share, and
/// the secret store webhook verification reads.
pub struct WorkflowSetup {
    /// The workflow engine's dependencies (store + task launcher).
    pub deps: Arc<WorkflowDeps>,
    /// Authorizes workflow starts, reads, cancels and approval resolution.
    pub authz: Arc<dyn daimyo_workflow::AuthzSource>,
    /// Reads webhook verification secrets (§12.4).
    pub secrets: Arc<dyn daimyo_broker::SecretStore>,
}

/// One issuer's cached `jwks_uri`.
struct DiscoveredIssuer {
    /// The JWKS endpoint the issuer published.
    jwks_uri: Url,
    /// When the document was fetched.
    fetched_at: std::time::Instant,
}

impl ApiState {
    /// Builds the shared state from the engine's dependencies and the pieces
    /// only the HTTP layer needs.
    ///
    /// The task-token verifier reads each org's keys from `signer` and keeps
    /// them per org; the orgs the store knows are loaded up front, and an org
    /// created later is loaded on its first task token. `molecule` is the
    /// runner-pool client for molecule-runtime sessions' workspace routes
    /// (SPEC-0003 §4.3); `None` when this server has no pool.
    pub async fn new(
        engine: Arc<EngineDeps>,
        signer: Arc<dyn Signer>,
        nats: NatsRouter,
        public_base_url: Url,
        sandbox: Arc<daimyo_sandbox::SandboxService>,
        workflow: WorkflowSetup,
        molecule: Option<daimyo_launcher::MoleculeRunners>,
    ) -> Result<Self, Problem> {
        let verifier = task_token_verifier(&engine.store, &signer, public_base_url.clone()).await?;
        let discovery_client = ::reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("reqwest discovery client builds");
        let authenticator = Authenticator::new(discovery_client.clone(), verifier);
        let issuer = Arc::new(TaskTokenIssuer::new(
            public_base_url.clone(),
            signer.clone(),
        ));
        let admission = daimyo_engine::Admission::new(engine.clone());
        // The services are built twice over the same shared dependencies:
        // once owned for the REST routes, once behind `Arc` for the MCP
        // tools' optional hooks. Both constructions are trivial (two `Arc`
        // clones each).
        let workflows = WorkflowAdmission::new(workflow.deps.clone(), workflow.authz.clone());
        let approvals = Approvals::new(workflow.deps.clone(), workflow.authz.clone());
        let mcp_allowed_hosts = public_base_url
            .host_str()
            .into_iter()
            .chain(["localhost", "127.0.0.1", "::1"])
            .map(str::to_owned)
            .collect();
        Ok(Self {
            admission,
            engine: engine.clone(),
            signer,
            nats,
            sandbox: sandbox.clone(),
            workflows,
            approvals,
            secrets: workflow.secrets,
            authenticator,
            issuer,
            public_base_url,
            discovery: Mutex::new(IssuerDiscoveryCache::default()),
            discovery_client,
            workflow: Some(Arc::new(WorkflowAdmission::new(
                workflow.deps.clone(),
                workflow.authz.clone(),
            ))),
            approval: Some(Arc::new(Approvals::new(workflow.deps, workflow.authz))),
            mcp_allowed_hosts,
            mcp_webhooks: McpWebhookConfig::default(),
            require_attestations: true,
            sessions: daimyo_engine::session::Sessions::new(engine.clone()).with_live_workspace(
                std::sync::Arc::new(crate::routes::session_files::SessionPodReader::new(
                    sandbox.clone(),
                    molecule,
                )),
            ),
            swarms: daimyo_engine::Swarms::new(engine.clone()),
            places: daimyo_engine::Places::new(engine.clone()),
            data_stores: daimyo_engine::stores::DataStores::new(engine.clone()),
            budgets: daimyo_engine::Budgets::new(engine),
            nats_health: Arc::new(crate::NatsHealth::new()),
            managed_store: None,
            managed_harness_images: Default::default(),
        })
    }

    /// Configures live CR writes without changing the controller's publication gate.
    pub fn with_managed_store(
        mut self,
        store: Arc<dyn crate::routes::managed::ManagedCrStore>,
        images: daimyo_config::HarnessImages,
    ) -> Self {
        self.managed_store = Some(store);
        self.managed_harness_images = images;
        self
    }

    /// Sets whether revisions need a passing attestation to be `Ready`.
    ///
    /// The server calls this from `requireAttestations`; tests keep the
    /// default.
    pub fn with_attestation_gating(mut self, require: bool) -> Self {
        self.require_attestations = require;
        self
    }

    /// Whether revisions need a passing attestation to be `Ready`.
    pub fn require_attestations(&self) -> bool {
        self.require_attestations
    }

    /// Shares `health` as the NATS status `/readyz` reports; the server
    /// passes the one its background checker writes.
    pub fn with_nats_health(mut self, health: Arc<crate::NatsHealth>) -> Self {
        self.nats_health = health;
        self
    }

    /// The NATS status `/readyz` reports.
    pub fn nats_health(&self) -> &crate::NatsHealth {
        &self.nats_health
    }

    /// The admission service of the engine.
    pub fn admission(&self) -> &daimyo_engine::Admission {
        &self.admission
    }

    /// The organization-owned budget service (§8.4–8.5).
    pub fn budgets(&self) -> &daimyo_engine::Budgets {
        &self.budgets
    }

    /// The sandbox service the sandbox routes call (§10).
    pub fn sandbox(&self) -> &daimyo_sandbox::SandboxService {
        &self.sandbox
    }

    /// The workflow admission the workflow tools call through, when M4 wired it.
    pub fn workflow_admission(&self) -> Option<&daimyo_workflow::WorkflowAdmission> {
        self.workflow.as_deref()
    }

    /// The approval service the approval tools call through, when M4 wired it.
    pub fn approvals(&self) -> Option<&daimyo_workflow::Approvals> {
        self.approval.as_deref()
    }

    /// Wires the workflow admission and approval service (M4).
    pub fn with_workflow(
        mut self,
        workflow: Arc<daimyo_workflow::WorkflowAdmission>,
        approval: Arc<daimyo_workflow::Approvals>,
    ) -> Self {
        self.workflow = Some(workflow);
        self.approval = Some(approval);
        self
    }

    /// Adds `Host` values `/mcp` accepts beyond the public base URL host and
    /// loopback: the in-cluster Service names and configured extras (§14.3).
    pub fn with_mcp_allowed_hosts(mut self, hosts: impl IntoIterator<Item = String>) -> Self {
        for host in hosts {
            if !self.mcp_allowed_hosts.contains(&host) {
                self.mcp_allowed_hosts.push(host);
            }
        }
        self
    }

    /// The `Host` values `/mcp` accepts (§14.3).
    pub fn mcp_allowed_hosts(&self) -> &[String] {
        &self.mcp_allowed_hosts
    }

    /// Configures MCP SEP-3415 webhook subscription policy and delivery settings.
    pub fn with_mcp_webhooks(mut self, config: McpWebhookConfig) -> Self {
        self.mcp_webhooks = config;
        self
    }

    /// The MCP SEP-3415 webhook subscription policy and delivery settings.
    pub fn mcp_webhooks(&self) -> &McpWebhookConfig {
        &self.mcp_webhooks
    }

    /// The session service the session routes, the A2A facade and the MCP
    /// session tools call (§14.1–14.3).
    pub fn sessions(&self) -> &daimyo_engine::session::Sessions {
        &self.sessions
    }

    /// The runtime swarm service the swarm routes and MCP swarm tools call (SPEC-0005).
    pub fn swarms(&self) -> &daimyo_engine::Swarms {
        &self.swarms
    }

    /// The places apps hold in the org's lease groups.
    pub fn places(&self) -> &daimyo_engine::Places {
        &self.places
    }

    /// The data store service (StateStore, DocStore).
    pub fn data_stores(&self) -> &daimyo_engine::stores::DataStores {
        &self.data_stores
    }

    /// The store behind the engine.
    pub fn store(&self) -> &Store {
        &self.engine.store
    }

    /// The authenticator that verifies bearer tokens.
    pub fn authenticator(&self) -> &Authenticator {
        &self.authenticator
    }

    /// The org's spec, or `not-found` when no such org is configured.
    pub async fn org_spec(&self, org: &OrgName) -> Result<OrgSpec, Problem> {
        let mut tx = self.store().org_tx(org).await.map_err(unavailable_store)?;
        let row = orgs::get(&mut tx, org.as_str())
            .await
            .map_err(unavailable_store)?;
        let Some(row) = row else {
            return Err(not_found("organization", org));
        };
        serde_json::from_value(row.spec).map_err(|err| {
            unavailable(format!("stored spec of org {org} is not an OrgSpec: {err}"))
        })
    }

    /// The issuer configurations of `org`, with every `jwks_uri` resolved
    /// through OIDC discovery (§7.1).
    ///
    /// The `Org` CRD names an issuer without its `jwks_uri`, so the endpoint is
    /// read from the issuer's discovery document and cached for five minutes.
    pub async fn issuers(&self, org: &OrgName) -> Result<Vec<IssuerConfig>, Problem> {
        let spec = self.org_spec(org).await?;
        let mut configured = Vec::with_capacity(spec.issuers.len());
        for issuer in &spec.issuers {
            let jwks_uri = self.jwks_uri(&issuer.issuer).await?;
            configured.push(IssuerConfig {
                issuer: issuer.issuer.clone(),
                jwks_uri,
                audiences: issuer.audiences.clone(),
                principal_claim: issuer.principal.claim.clone(),
                principal_prefix: issuer.principal.prefix.clone(),
                required_claims: issuer
                    .required_claims
                    .clone()
                    .unwrap_or_default()
                    .into_iter()
                    .collect(),
                groups_claim: issuer.groups.as_ref().map(|groups| groups.claim.clone()),
            });
        }
        Ok(configured)
    }

    /// The org a task belongs to, read from the task row.
    ///
    /// `/v1/tasks/{id}` carries no org in its path, so the org comes from the
    /// task itself; the engine then authorizes against that org. Sandbox,
    /// workflow run and approval ids are ULID-shaped too, so the auth
    /// middleware routes `/v1/sandboxes/{id}`, `/v1/workflow-runs/{id}`,
    /// `/v1/approvals/{id}` and `/v1/sessions/{id}` here as well: the first
    /// matching row's org is returned (§10.1, §11.4, §14.1).
    pub async fn task_org(&self, id: &str) -> Result<OrgName, Problem> {
        let mut tx = self.store().engine_tx().await.map_err(unavailable_store)?;
        if let Ok(task) = id.parse::<daimyo_types::ids::TaskId>()
            && let Some(row) = daimyo_store::tasks::get(&mut tx, &task)
                .await
                .map_err(unavailable_store)?
        {
            return row.org().map_err(|_| not_found("task", id));
        }
        if let Some(row) = workflow_runs::get(&mut tx, id)
            .await
            .map_err(unavailable_store)?
        {
            return row
                .org_id
                .parse()
                .map_err(|_| not_found("workflow run", id));
        }
        if let Some(row) = approvals::get(&mut tx, id)
            .await
            .map_err(unavailable_store)?
        {
            return row.org_id.parse().map_err(|_| not_found("approval", id));
        }
        if let Ok(session) = id.parse::<daimyo_types::ids::SessionId>()
            && let Some(row) = daimyo_store::sessions::get(&mut tx, &session)
                .await
                .map_err(unavailable_store)?
        {
            return row.org().map_err(|_| not_found("session", id));
        }
        if let Ok(swarm) = id.parse::<daimyo_types::ids::SwarmId>()
            && let Some(row) = daimyo_store::swarms::get(&mut tx, &swarm)
                .await
                .map_err(unavailable_store)?
        {
            return row.org().map_err(|_| not_found("swarm", id));
        }
        let sandbox = daimyo_store::sandboxes::get(&mut tx, id)
            .await
            .map_err(unavailable_store)?;
        let Some(sandbox) = sandbox else {
            return Err(not_found("resource", id));
        };
        OrgName::new(sandbox.org_id).map_err(|_| not_found("resource", id))
    }

    /// Refuses a request naming `resource` in an org other than the
    /// principal's, where the service would otherwise act in the principal's
    /// own org.
    ///
    /// Cedar's org boundary decides the refusal, so it is audited like every
    /// other decision and the problem names the policy that refused it.
    pub async fn refuse_cross_org(
        &self,
        principal: &Principal,
        action: Action,
        resource: Resource,
    ) -> Problem {
        let authorizer = match self.engine.authz.authorizer(principal.org()).await {
            Ok(authorizer) => authorizer,
            Err(problem) => return problem,
        };
        let request = AuthzRequest {
            principal: principal.clone(),
            action,
            resource,
            context: AuthzContext::default(),
        };
        match authorizer.authorize(self.store(), &request, None).await {
            Ok(decision) => Problem::new(ProblemKind::PolicyDenied)
                .with_detail(daimyo_authz::foreign_org_detail(principal))
                .with_extra("policies", serde_json::json!(decision.policy_ids)),
            Err(err) => unavailable_store(err),
        }
    }

    /// The org's issuer document, for `/.well-known/openid-configuration`.
    ///
    /// `not-found` when no such org is configured: only real orgs are issuers.
    pub async fn discovery(&self, org: &OrgName) -> Result<Value, Problem> {
        self.org_spec(org).await?;
        Ok(self.issuer.discovery(org).await)
    }

    /// The org task-token issuer, which also signs exchanged tokens (§7.6).
    pub(crate) fn task_issuer(&self) -> &TaskTokenIssuer {
        &self.issuer
    }

    /// Whether `workload` of `org` can still act: a task that is not
    /// terminal, or a session that is not closed. A workload the store does
    /// not hold, or holds for another org, is not live.
    ///
    /// A workload token can outlive its workload: a task token expires five
    /// minutes after the task's deadline, however early the task ended. So
    /// the token endpoint asks before it issues a token for another audience
    /// (§7.6).
    pub(crate) async fn workload_is_live(
        &self,
        org: &OrgName,
        workload: &Workload,
    ) -> Result<bool, Problem> {
        let mut tx = self.store().engine_tx().await.map_err(unavailable_store)?;
        let live = match workload {
            Workload::Task(task) => daimyo_store::tasks::get(&mut tx, task)
                .await
                .map_err(unavailable_store)?
                .is_some_and(|row| row.org_id == org.as_str() && !row.state.is_terminal()),
            Workload::Session(session) => daimyo_store::sessions::get(&mut tx, session)
                .await
                .map_err(unavailable_store)?
                .is_some_and(|row| row.org_id == org.as_str() && !row.state.is_terminal()),
        };
        Ok(live)
    }

    /// The org's JWKS, for `/jwks.json`.
    ///
    /// `not-found` when no such org is configured, before the signer is asked,
    /// so unauthenticated callers cannot make it look up arbitrary keys. A
    /// signer failure is logged with its cause; the problem names none of it,
    /// since the cause carries internal URLs such as the Transit key's.
    pub async fn jwks(&self, org: &OrgName) -> Result<Value, Problem> {
        self.org_spec(org).await?;
        self.issuer.jwks(org).await.map_err(|err| {
            tracing::warn!(%org, error = %err, "org signing keys are unavailable");
            unavailable(format!("the signing keys of org {org} are unavailable"))
        })
    }

    /// The `jwks_uri` of `issuer`, from the discovery cache when fresh,
    /// coalesced per issuer on refresh, and falling back to a bounded stale
    /// entry only on transient upstream failures.
    async fn jwks_uri(&self, issuer: &Url) -> Result<Url, Problem> {
        resolve_jwks_uri(
            &self.discovery,
            &self.discovery_client,
            issuer,
            DISCOVERY_TTL,
            DISCOVERY_STALE_TTL,
        )
        .await
    }
}

fn discovery_gate(
    cache: &Mutex<IssuerDiscoveryCache>,
    issuer: &str,
    fresh_ttl: Duration,
) -> (Option<Url>, Arc<tokio::sync::Mutex<()>>) {
    let mut guard = cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(entry) = guard
        .entries
        .get(issuer)
        .filter(|entry| entry.fetched_at.elapsed() < fresh_ttl)
    {
        return (
            Some(entry.jwks_uri.clone()),
            Arc::new(tokio::sync::Mutex::new(())),
        );
    }
    let gate = match guard.inflight.get(issuer).and_then(Weak::upgrade) {
        Some(existing) => existing,
        None => {
            let fresh = Arc::new(tokio::sync::Mutex::new(()));
            guard
                .inflight
                .insert(issuer.to_owned(), Arc::downgrade(&fresh));
            fresh
        }
    };
    (None, gate)
}

fn fresh_or_stale_jwks_uri(
    cache: &Mutex<IssuerDiscoveryCache>,
    issuer: &str,
    fresh_ttl: Duration,
    stale_ttl: Duration,
) -> (Option<Url>, Option<Url>) {
    let guard = cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    match guard.entries.get(issuer) {
        Some(entry) if entry.fetched_at.elapsed() < fresh_ttl => {
            (Some(entry.jwks_uri.clone()), None)
        }
        Some(entry) if entry.fetched_at.elapsed() < stale_ttl => {
            (None, Some(entry.jwks_uri.clone()))
        }
        _ => (None, None),
    }
}

fn store_jwks_uri(cache: &Mutex<IssuerDiscoveryCache>, issuer: String, jwks_uri: Url) {
    let mut guard = cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.entries.insert(
        issuer,
        DiscoveredIssuer {
            jwks_uri,
            fetched_at: std::time::Instant::now(),
        },
    );
}

fn clear_discovery_inflight(
    cache: &Mutex<IssuerDiscoveryCache>,
    issuer: &str,
    gate: &Arc<tokio::sync::Mutex<()>>,
) {
    let mut guard = cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if guard
        .inflight
        .get(issuer)
        .and_then(Weak::upgrade)
        .is_some_and(|current| Arc::ptr_eq(&current, gate))
    {
        guard.inflight.remove(issuer);
    }
}

async fn resolve_jwks_uri(
    cache: &Mutex<IssuerDiscoveryCache>,
    client: &reqwest::Client,
    issuer: &Url,
    fresh_ttl: Duration,
    stale_ttl: Duration,
) -> Result<Url, Problem> {
    let key = issuer.to_string();
    let (fresh, _) = fresh_or_stale_jwks_uri(cache, &key, fresh_ttl, stale_ttl);
    if let Some(cached) = fresh {
        return Ok(cached);
    }
    let (cached, gate) = discovery_gate(cache, &key, fresh_ttl);
    if let Some(cached) = cached {
        return Ok(cached);
    }
    let _flight = gate.lock().await;
    let (fresh, stale) = fresh_or_stale_jwks_uri(cache, &key, fresh_ttl, stale_ttl);
    if let Some(cached) = fresh {
        clear_discovery_inflight(cache, &key, &gate);
        return Ok(cached);
    }
    let mut discovery_url = issuer.clone();
    discovery_url.set_path(&format!(
        "{}/.well-known/openid-configuration",
        discovery_url.path().trim_end_matches('/')
    ));
    let fetched = match client.get(discovery_url).send().await {
        Ok(resp) => {
            let status = resp.status();
            if status.is_success() {
                resp.json::<Value>()
                    .await
                    .map_err(|err| {
                        (
                            unavailable(format!("issuer discovery was not JSON: {err}")),
                            false,
                        )
                    })
                    .and_then(|document| {
                        document
                            .get("jwks_uri")
                            .and_then(Value::as_str)
                            .and_then(|uri| Url::parse(uri).ok())
                            .ok_or_else(|| {
                                (
                                    unavailable(format!(
                                        "issuer discovery for {issuer} published no jwks_uri"
                                    )),
                                    false,
                                )
                            })
                    })
            } else {
                let transient =
                    status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS;
                Err((
                    unavailable(format!("issuer discovery for {issuer} returned {status}")),
                    transient,
                ))
            }
        }
        Err(err) => Err((unavailable(format!("issuer discovery failed: {err}")), true)),
    };
    let result = match fetched {
        Ok(jwks_uri) => {
            store_jwks_uri(cache, key.clone(), jwks_uri.clone());
            Ok(jwks_uri)
        }
        Err((problem, true)) => {
            if let Some(fallback) = stale {
                tracing::warn!(
                    issuer = %issuer,
                    detail = problem.detail.as_deref().unwrap_or(problem.title.as_str()),
                    "issuer discovery failed transiently; serving cached jwks_uri within stale window"
                );
                Ok(fallback)
            } else {
                Err(problem)
            }
        }
        Err((problem, false)) => Err(problem),
    };
    clear_discovery_inflight(cache, &key, &gate);
    result
}

impl std::fmt::Debug for ApiState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiState")
            .field("public_base_url", &self.public_base_url.as_str())
            .finish_non_exhaustive()
    }
}

/// Builds a baseline-only authorizer for `org` (M1 has no `Policy` resources).
#[derive(Clone, Debug, Default)]
pub struct BaselineAuthz;

#[async_trait]
impl AuthzSource for BaselineAuthz {
    async fn authorizer(&self, _org: &OrgName) -> Result<Arc<Authorizer>, Problem> {
        Authorizer::new(&[])
            .map(Arc::new)
            .map_err(|err| unavailable(format!("baseline policies failed to load: {err}")))
    }
}

#[async_trait]
impl daimyo_workflow::AuthzSource for BaselineAuthz {
    async fn authorizer(
        &self,
        org: &OrgName,
    ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
        AuthzSource::authorizer(self, org).await
    }
}

/// The authorizer built from an org's mirrored `Policy` rows plus the baseline.
///
/// The same source serves the engine's [`AuthzSource`] and the workflow's
/// [`daimyo_workflow::AuthzSource`] (M4 Task C): the server passes one
/// `StoreAuthz` for both, so workflow admission, approvals and the trigger
/// consumer authorize against the same policies the API uses.
///
/// Every lookup reads the database before consulting the cache: policy writes
/// and revocations are visible on the next lookup, with no TTL or stale fallback.
/// At most 64 orgs are retained, evicting the oldest inserted org (FIFO).
pub struct StoreAuthz {
    store: Store,
    cache: Mutex<OrgAuthorizers>,
}

const ORG_AUTHORIZER_CACHE_CAPACITY: usize = 64;

#[derive(Default)]
struct OrgAuthorizers {
    entries: HashMap<OrgName, ([u8; 32], Arc<Authorizer>)>,
    insertion_order: VecDeque<OrgName>,
    // Weak gates track only active misses. Pruning before every new miss
    // removes completed orgs; expired remnants cannot grow while idle.
    compiling: HashMap<OrgName, Weak<tokio::sync::Mutex<()>>>,
}

impl StoreAuthz {
    /// Reads org policies from `store`.
    pub fn new(store: Store) -> Self {
        Self {
            store,
            cache: Mutex::new(OrgAuthorizers::default()),
        }
    }
}

async fn cached_org_authorizer(
    cache: &Mutex<OrgAuthorizers>,
    org: &OrgName,
    rows: Vec<daimyo_store::policies::PolicyRow>,
) -> Result<Arc<Authorizer>, Problem> {
    // Only name and text reach for_org. Length prefixes preserve field and
    // row boundaries; iteration preserves the store's effective load order.
    let mut digest = Sha256::new();
    for row in &rows {
        for field in [&row.name, &row.text] {
            digest.update((field.len() as u64).to_le_bytes());
            digest.update(field.as_bytes());
        }
    }
    let fingerprint: [u8; 32] = digest.finalize().into();
    let gate = {
        let mut cache = cache
            .lock()
            .map_err(|_| unavailable("org authorizer cache lock poisoned"))?;
        if let Some((cached_fingerprint, authorizer)) = cache.entries.get(org)
            && *cached_fingerprint == fingerprint
        {
            return Ok(authorizer.clone());
        }
        cache.compiling.retain(|_, gate| gate.strong_count() > 0);
        match cache.compiling.get(org).and_then(Weak::upgrade) {
            Some(gate) => gate,
            None => {
                let gate = Arc::new(tokio::sync::Mutex::new(()));
                cache.compiling.insert(org.clone(), Arc::downgrade(&gate));
                gate
            }
        }
    };
    // Only same-org misses wait here. Neither waiting nor compilation holds
    // the global mutex, so unrelated hits cannot queue behind validation.
    let _compiling = gate.lock().await;
    {
        let cache = cache
            .lock()
            .map_err(|_| unavailable("org authorizer cache lock poisoned"))?;
        if let Some((cached_fingerprint, authorizer)) = cache.entries.get(org)
            && *cached_fingerprint == fingerprint
        {
            return Ok(authorizer.clone());
        }
    }
    let policies: Vec<(String, String)> =
        rows.into_iter().map(|row| (row.name, row.text)).collect();
    let authorizer = Arc::new(
        Authorizer::for_org(&policies)
            .map_err(|err| unavailable(format!("org policies failed to load: {err}")))?,
    );
    let mut cache = cache
        .lock()
        .map_err(|_| unavailable("org authorizer cache lock poisoned"))?;
    if let Some(entry) = cache.entries.get_mut(org) {
        *entry = (fingerprint, authorizer.clone());
        return Ok(authorizer);
    }
    if cache.entries.len() == ORG_AUTHORIZER_CACHE_CAPACITY
        && let Some(oldest) = cache.insertion_order.pop_front()
    {
        cache.entries.remove(&oldest);
    }
    cache.insertion_order.push_back(org.clone());
    cache
        .entries
        .insert(org.clone(), (fingerprint, authorizer.clone()));
    Ok(authorizer)
}

#[async_trait]
impl AuthzSource for StoreAuthz {
    async fn authorizer(&self, org: &OrgName) -> Result<Arc<Authorizer>, Problem> {
        let mut tx = self.store.org_tx(org).await.map_err(unavailable_store)?;
        let rows = daimyo_store::policies::list_by_org(&mut tx, org.as_str())
            .await
            .map_err(unavailable_store)?;
        drop(tx);
        cached_org_authorizer(&self.cache, org, rows).await
    }
}

#[async_trait]
impl daimyo_workflow::AuthzSource for StoreAuthz {
    async fn authorizer(
        &self,
        org: &OrgName,
    ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
        AuthzSource::authorizer(self, org).await
    }
}

/// The sandbox service's view of an org's `Policy` resources (§7.4).
///
/// The engine and the sandbox service each read policies through their own
/// source type, so this mirrors the engine's `AuthzSource` for the sandbox
/// crate: rows of the `policies` table become `(policy id, cedar text)` pairs
/// and the baseline policies apply underneath.
#[derive(Clone)]
pub struct StorePolicies {
    store: std::sync::Arc<Store>,
}

impl StorePolicies {
    /// Reads org policies from `store`.
    pub fn new(store: Store) -> Self {
        Self {
            store: std::sync::Arc::new(store),
        }
    }
}

#[async_trait]
impl PolicySource for StorePolicies {
    async fn policies(&self, org: &OrgName) -> daimyo_sandbox::Result<Vec<(String, String)>> {
        let mut tx = self.store.org_tx(org).await?;
        let rows = daimyo_store::policies::list_by_org(&mut tx, org.as_str()).await?;
        Ok(rows.into_iter().map(|row| (row.name, row.text)).collect())
    }
}

/// The task-token verifier, with the keys of every org the store knows
/// already loaded.
///
/// Keys stay per org (§7.2): orgs publish overlapping `kid`s, so a task token
/// is only checked against the keys of the org it is presented for. Orgs
/// whose keys cannot be read now, or that are created later, load on demand.
async fn task_token_verifier(
    store: &Store,
    signer: &Arc<dyn Signer>,
    base_url: Url,
) -> Result<daimyo_identity::TaskTokenVerifier, Problem> {
    let mut tx = store.engine_tx().await.map_err(unavailable_store)?;
    let rows = orgs::list(&mut tx).await.map_err(unavailable_store)?;
    let verifier = daimyo_identity::TaskTokenVerifier::new(base_url, signer.clone());
    for row in rows {
        let Ok(org) = OrgName::new(row.org_id) else {
            continue;
        };
        if let Err(err) = verifier.load(&org).await {
            tracing::warn!(%org, %err, "task-token keys not loaded at startup; loading on demand");
        }
    }
    Ok(verifier)
}

/// A 404 problem for `entity` named `id`.
pub fn not_found(entity: &str, id: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("{entity} {id} does not exist"))
}

/// A 503 problem wrapping `detail`.
pub fn unavailable(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(detail)
}

/// A 503 problem wrapping a store failure.
pub(crate) fn unavailable_store(err: StoreError) -> Problem {
    unavailable(format!("database error: {err}"))
}

/// Reads the revisions of `agent` for the agents routes.
pub(crate) async fn agent_revisions(
    store: &Store,
    org: &OrgName,
    agent: &str,
) -> Result<Vec<RevisionView>, Problem> {
    let mut tx = store.org_tx(org).await.map_err(unavailable_store)?;
    let rows = revisions::list(&mut tx, org.as_str(), agent)
        .await
        .map_err(unavailable_store)?;
    rows.into_iter()
        .map(|row| {
            Ok(RevisionView {
                id: RevisionId::new(row.id).map_err(|err| unavailable(err.to_string()))?,
                content_hash: row.content_hash,
                ready: row.ready && row.retired_at.is_none(),
                conditions: serde_json::from_value(row.conditions)
                    .map_err(|err| unavailable(format!("stored conditions: {err}")))?,
                created_at: row.created_at,
                retired_at: row.retired_at,
            })
        })
        .collect()
}

/// Reads the endpoint rows of `agent` for the agents routes.
pub(crate) async fn agent_endpoints(
    store: &Store,
    org: &OrgName,
    agent: &str,
) -> Result<Vec<EndpointView>, Problem> {
    let mut tx = store.org_tx(org).await.map_err(unavailable_store)?;
    let rows = endpoints::list(&mut tx, org.as_str(), agent)
        .await
        .map_err(unavailable_store)?;
    rows.into_iter()
        .map(|row| {
            Ok(EndpointView {
                name: row.name,
                revision: RevisionId::new(row.revision)
                    .map_err(|err| unavailable(err.to_string()))?,
                canary_revision: row
                    .canary_revision
                    .map(|revision| {
                        RevisionId::new(revision).map_err(|err| unavailable(err.to_string()))
                    })
                    .transpose()?,
                canary_weight: row.canary_weight,
            })
        })
        .collect()
}

/// The operations `stable` serves, read from its revision: what a task created
/// without an endpoint runs (§14.1). Empty when the agent has no stable
/// endpoint or the revision is missing, retired or not ready.
pub(crate) async fn agent_operations(
    store: &Store,
    org: &OrgName,
    agent: &str,
    endpoints: &[EndpointView],
) -> Result<Vec<OperationView>, Problem> {
    let Some(stable) = endpoints.iter().find(|endpoint| endpoint.name == "stable") else {
        return Ok(Vec::new());
    };
    let mut tx = store.org_tx(org).await.map_err(unavailable_store)?;
    let row = revisions::get(&mut tx, org.as_str(), agent, stable.revision.as_str())
        .await
        .map_err(unavailable_store)?;
    let Some(row) = row.filter(|row| row.ready && row.retired_at.is_none()) else {
        return Ok(Vec::new());
    };
    let compiled: CompiledRevision = serde_json::from_value(row.compiled).map_err(|err| {
        unavailable(format!(
            "stored revision {} did not parse: {err}",
            stable.revision
        ))
    })?;
    Ok(compiled
        .operations
        .into_iter()
        .map(|operation| OperationView {
            name: operation.name,
            input_schema: operation.input_schema,
            output_schema: operation.output_schema,
        })
        .collect())
}

#[cfg(test)]
mod org_authorizer_tests {
    use super::*;

    #[tokio::test]
    async fn held_org_compile_gate_does_not_block_another_org_cache_hit() {
        let blocked_org = OrgName::new("blocked").unwrap();
        let ready_org = OrgName::new("ready").unwrap();
        let gate = Arc::new(tokio::sync::Mutex::new(()));
        let held = gate.lock().await;
        let expected = Arc::new(Authorizer::for_org(&[]).unwrap());
        let mut cached = OrgAuthorizers::default();
        cached
            .compiling
            .insert(blocked_org.clone(), Arc::downgrade(&gate));
        cached.entries.insert(
            ready_org.clone(),
            (Sha256::digest([]).into(), expected.clone()),
        );
        cached.insertion_order.push_back(ready_org.clone());
        let cache = Mutex::new(cached);

        let blocked = cached_org_authorizer(&cache, &blocked_org, Vec::new());
        tokio::pin!(blocked);
        assert!(futures::poll!(blocked.as_mut()).is_pending());
        let hit = cached_org_authorizer(&cache, &ready_org, Vec::new());
        tokio::pin!(hit);
        let std::task::Poll::Ready(result) = futures::poll!(hit.as_mut()) else {
            panic!("an unrelated cached org must not wait for the held compile gate");
        };
        assert!(Arc::ptr_eq(&expected, &result.unwrap()));

        drop(held);
        blocked.await.unwrap();
    }
}

#[cfg(test)]
mod issuer_discovery_tests {
    use super::*;
    use axum::{Router, http::StatusCode, routing::get};
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn spawn_discovery_server(
        hits: Arc<AtomicUsize>,
        status: Arc<Mutex<StatusCode>>,
        jwks_uri: String,
    ) -> Url {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route(
            "/.well-known/openid-configuration",
            get(move || {
                let hits = hits.clone();
                let status = status.clone();
                let jwks_uri = jwks_uri.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    let code = *status.lock().unwrap();
                    if code.is_success() {
                        (
                            code,
                            axum::Json(serde_json::json!({ "jwks_uri": jwks_uri })),
                        )
                    } else {
                        (code, axum::Json(serde_json::json!({ "error": "down" })))
                    }
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Url::parse(&format!("http://{addr}")).unwrap()
    }

    #[tokio::test]
    async fn concurrent_discovery_misses_coalesce_to_one_upstream_call() {
        let hits = Arc::new(AtomicUsize::new(0));
        let status = Arc::new(Mutex::new(StatusCode::OK));
        let issuer = spawn_discovery_server(
            hits.clone(),
            status,
            "https://issuer.example/jwks".to_owned(),
        )
        .await;
        let cache = Arc::new(Mutex::new(IssuerDiscoveryCache::default()));
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let futs = (0..8).map(|_| {
            let cache = cache.clone();
            let client = client.clone();
            let issuer = issuer.clone();
            async move {
                resolve_jwks_uri(
                    &cache,
                    &client,
                    &issuer,
                    Duration::from_secs(300),
                    Duration::from_secs(3600),
                )
                .await
                .unwrap()
            }
        });
        let results = futures::future::join_all(futs).await;
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        for url in results {
            assert_eq!(url.as_str(), "https://issuer.example/jwks");
        }
    }

    #[tokio::test]
    async fn stale_if_error_serves_only_transient_failures_within_stale_window() {
        let hits = Arc::new(AtomicUsize::new(0));
        let status = Arc::new(Mutex::new(StatusCode::SERVICE_UNAVAILABLE));
        let issuer = spawn_discovery_server(
            hits.clone(),
            status.clone(),
            "https://issuer.example/jwks".to_owned(),
        )
        .await;
        let cache = Mutex::new(IssuerDiscoveryCache::default());
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();

        // Cold 503 fails closed.
        assert!(
            resolve_jwks_uri(
                &cache,
                &client,
                &issuer,
                Duration::from_secs(60),
                Duration::from_secs(3600),
            )
            .await
            .is_err()
        );

        // Warm entry within stale TTL survives upstream 503.
        let cached = Url::parse("https://issuer.example/cached-jwks").unwrap();
        cache.lock().unwrap().entries.insert(
            issuer.to_string(),
            DiscoveredIssuer {
                jwks_uri: cached.clone(),
                fetched_at: std::time::Instant::now() - Duration::from_secs(120),
            },
        );
        let fallback = resolve_jwks_uri(
            &cache,
            &client,
            &issuer,
            Duration::from_secs(60),
            Duration::from_secs(3600),
        )
        .await
        .unwrap();
        assert_eq!(fallback, cached);

        // Non-transient 404 must not mask a configuration error with stale cache.
        *status.lock().unwrap() = StatusCode::NOT_FOUND;
        assert!(
            resolve_jwks_uri(
                &cache,
                &client,
                &issuer,
                Duration::from_secs(60),
                Duration::from_secs(3600),
            )
            .await
            .is_err()
        );

        // Stale entry older than stale_ttl fails closed even on 503.
        *status.lock().unwrap() = StatusCode::SERVICE_UNAVAILABLE;
        assert!(
            resolve_jwks_uri(
                &cache,
                &client,
                &issuer,
                Duration::from_secs(10),
                Duration::from_secs(60),
            )
            .await
            .is_err()
        );
    }
}
