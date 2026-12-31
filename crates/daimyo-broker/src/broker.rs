//! Minting and revoking the grants a task's sidecar holds (§9.1, §9.3).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use daimyo_identity::{AllowanceCap, AllowanceClaim, AllowanceUnit, TaskClaims, TaskTokenIssuer};
use daimyo_store::Store;
use daimyo_store::grants::{self, GrantRow};
use daimyo_types::contract::InterruptedToolCall;
use daimyo_types::crd::{GrantAuth, GrantSpec, SecretRef};
use daimyo_types::grants::{
    GrantCredential, GrantedCall, GrantsFile, IssuedGrant, JournalSink, SecretString,
};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId};
use daimyo_types::principal::Actor;
use daimyo_types::task::TriggerInfo;
use daimyo_types::tool_policy::{
    DEFAULT_APPROVAL_TIMEOUT_SECS, ToolPolicies, ToolPolicyContext, ToolPolicyEntry,
};
use daimyo_types::workload::Workload;
use rand::SeedableRng;
use sqlx::postgres::PgConnection;
use url::Url;

use crate::error::{BrokerError, Result};
use crate::kubernetes::KubernetesTokens;
use crate::model::{Embedder, ModelKeyRequest, ModelKeys};
use crate::secrets::SecretStore;
use daimyo_types::grants::SecretBinding;

/// How long a credential outlives the task deadline (§7.2, §9.1).
pub(crate) const GRANT_GRACE: Duration = Duration::minutes(5);

/// Audience of the implicit Daimyo API task token (§9.1).
const DAIMYO_AUDIENCE: &str = "daimyo";

/// `grants_issued.kind` for a LiteLLM virtual key.
const KIND_MODEL: &str = "model";

/// `grants_issued.kind` for a git grant.
const KIND_GIT: &str = "git";

/// `grants_issued.kind` for an http grant.
const KIND_HTTP: &str = "http";

/// `grants_issued.kind` for an mcp grant.
const KIND_MCP: &str = "mcp";

/// `grants_issued.kind` for an s3 grant (§9.1).
const KIND_S3: &str = "s3";
/// `grants_issued.kind` for a tunnel grant.
const KIND_TUNNEL: &str = "tunnel";
const KIND_KUBERNETES: &str = "kubernetes";

/// `grants_issued.kind` and grants-file name of the implicit Daimyo API grant.
const KIND_DAIMYO_API: &str = "daimyo_api";

/// The server-held S3 credential an `s3` grant is re-signed with (§9.1).
///
/// It never enters the task VM: the sidecar holds it and re-signs each
/// request the agent makes to `127.0.0.1:15007`.
#[derive(Clone, Debug)]
pub struct S3Upstream {
    /// S3 API endpoint, path-style.
    pub endpoint: Url,
    /// Access key id.
    pub access_key_id: String,
    /// Secret access key.
    pub secret_access_key: String,
    /// Signing region.
    pub region: String,
}

/// Server-level configuration for gateway-mode model grants.
///
/// Upstream URL, token audience, and funding domain are deployment
/// configuration so platform code stays consumer-neutral.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelGatewayConfig {
    /// Base URL written into gateway model grants.
    pub upstream: Url,
    /// `aud` claim on Daimyo task tokens sent to the gateway.
    pub audience: String,
    /// `allowance.domain` claim sent to the gateway.
    pub funding_domain: String,
}

impl ModelGatewayConfig {
    /// Rejects empty audience or funding-domain values.
    pub fn validate(&self) -> std::result::Result<(), String> {
        if self.audience.trim().is_empty() {
            return Err("modelGateway.audience must not be empty".to_owned());
        }
        if self.funding_domain.trim().is_empty() {
            return Err("modelGateway.fundingDomain must not be empty".to_owned());
        }
        Ok(())
    }
}

/// Where the broker sends model, git and Daimyo API grants.
#[derive(Clone, Debug)]
pub struct BrokerConfig {
    /// LiteLLM base URL written into model grants.
    pub litellm_upstream: Url,
    /// Optional server-configured gateway upstream and token claims for
    /// `model.gateway: true` grants. `None` refuses gateway model grants.
    pub model_gateway: Option<ModelGatewayConfig>,
    /// Daimyo API base URL written into the implicit grant.
    pub api_upstream: Url,
    /// Git host base URL used when the org sets no `spec.git.baseUrl` (Q2).
    pub git_upstream: Url,
    /// Server-level OpenBao reference for the GitLab administrator credential.
    pub git_admin_token_secret: Option<SecretRef>,
    /// Email domain for per-agent GitLab identities (default `daimyo.invalid`).
    pub git_identity_email_domain: Option<String>,
    /// The server-held S3 credential an `s3` grant is re-signed with (§9.1):
    /// endpoint, access key id, secret, region. `None` refuses to mint one.
    pub storage: Option<S3Upstream>,
    /// Seconds an `ask` tool approval stays open before it denies (§9.4),
    /// written into every grants file that carries a policy block.
    pub tool_approval_timeout_secs: u32,
    /// Deadline advertised for a call whose operation declares none.
    pub call_deadline_default: std::time::Duration,
    /// Per-parent-turn budgets delivered to every sidecar in its grants file.
    pub agent_call_limits: daimyo_types::grants::AgentCallLimits,
    /// Canonical authenticated Deskplane release endpoint; required for its
    /// task grants. Set it before [`Broker::new`], which builds the reusable
    /// HTTP client once. `None` disables cleanup without creating that client
    /// or accessing the store.
    pub deskplane_release_url: Option<Url>,
}

impl BrokerConfig {
    /// Points model grants at `litellm_upstream`, the API grant at
    /// `api_upstream`, and git grants at the default Git host `git_upstream`.
    pub fn new(litellm_upstream: Url, api_upstream: Url, git_upstream: Url) -> Self {
        Self {
            litellm_upstream,
            model_gateway: None,
            api_upstream,
            git_upstream,
            git_admin_token_secret: None,
            git_identity_email_domain: None,
            storage: None,
            tool_approval_timeout_secs: DEFAULT_APPROVAL_TIMEOUT_SECS,
            call_deadline_default: std::time::Duration::from_secs(60 * 60),
            agent_call_limits: daimyo_types::grants::AgentCallLimits::default(),
            deskplane_release_url: None,
        }
    }

    /// Sets the seconds an `ask` tool approval stays open before it denies
    /// (§9.4), written into every grants file carrying a policy block.
    pub fn with_tool_approval_timeout(mut self, secs: u32) -> Self {
        self.tool_approval_timeout_secs = secs;
        self
    }

    /// Sets the server-held S3 credential `s3` grants and journal sinks
    /// re-sign with (§9.1). Without it, both refuse to mint.
    pub fn with_storage(mut self, storage: S3Upstream) -> Self {
        self.storage = Some(storage);
        self
    }
}

/// The facts a mint is made for: the workload identity, the metadata that
/// names its credentials, and the deadline they expire with.
///
/// A one-shot task and a session pod both mint grants, but only a task has a
/// task id. Carrying the [`Workload`] here keeps a session mint from wearing
/// a fabricated task id.
#[derive(Clone, Debug, PartialEq)]
pub struct MintContext {
    /// Trust boundary from the workload's pinned compiled revision.
    pub trust: daimyo_types::crd::AgentTrust,
    /// The task or session the grants are minted for.
    pub workload: Workload,
    /// Organization that owns the workload.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent the workload executes.
    pub agent: AgentName,
    /// Revision the workload pins.
    pub revision: RevisionId,
    /// When the workload's credentials must stop working.
    pub deadline: DateTime<Utc>,
    /// How the workload was started.
    pub trigger: TriggerInfo,
    /// The session a turn belongs to, or the session itself for a session
    /// pod; `None` for a one-shot task. It widens an `s3` grant's `<self>`
    /// with `sessions/<id>/` (§11c.2) and is what a policy rule sees as the
    /// session.
    pub session: Option<SessionId>,
    /// Effective model alias for a harness workload, tagged on LiteLLM key
    /// metadata (`metadata["model"]`). `None` for image agents.
    pub effective_model: Option<String>,
    /// Narrowed LiteLLM model allowlist for a harness workload (`[effective_model,
    /// ...harness.models, ...harness.fallbackModels]`). `None` for image agents,
    /// which keep their full declared grant `models` list untouched.
    pub narrowed_models: Option<Vec<String>>,
    /// Ordered fallback aliases per requested model alias for the sidecar model
    /// proxy (derived from `harness.fallbackModels`). Empty when unset.
    pub model_fallbacks: std::collections::BTreeMap<String, Vec<String>>,
    /// Optional signed swarm membership for swarm member workloads (SPEC-0005).
    pub swarm: Option<daimyo_types::swarm::SwarmIdentity>,
    /// Optional per-turn spend cap override (in USD) for swarm turns (SPEC-0005 D3).
    pub model_budget_cap_usd: Option<f64>,
    /// Optional explicit LiteLLM shared user bound to a Daimyo `Budget` resource (§8.4).
    pub shared_user: Option<crate::model::SharedUserBudget>,
}

/// Mints per-task grants and revokes them when the task ends (§9).
pub struct Broker {
    models: Arc<dyn ModelKeys>,
    pub(crate) secrets: Arc<dyn SecretStore>,
    pub(crate) issuer: Arc<TaskTokenIssuer>,
    pub(crate) cfg: BrokerConfig,
    embedder: Option<Arc<dyn Embedder>>,
    pub(crate) release_client: Option<reqwest::Client>,
    kubernetes: Option<KubernetesTokens>,
}

impl Broker {
    /// Builds a broker that mints model keys through `models`, reads grant
    /// secrets through `secrets`, and signs task tokens through `issuer`.
    pub fn new(
        models: Arc<dyn ModelKeys>,
        issuer: Arc<TaskTokenIssuer>,
        cfg: BrokerConfig,
        secrets: Arc<dyn SecretStore>,
    ) -> Self {
        let release_client = cfg.deskplane_release_url.as_ref().map(|_| {
            reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .expect("Deskplane release HTTP client")
        });
        Self {
            models,
            secrets,
            issuer,
            cfg,
            embedder: None,
            release_client,
            kubernetes: None,
        }
    }

    /// Sets the gateway memory search embeds through (§11c.3).
    ///
    /// A broker without one answers [`Broker::embed`] with an error, and the
    /// memory indexer then stores chunks without vectors: a store stays
    /// searchable by full text rather than not searchable at all.
    pub fn with_embedder(mut self, embedder: Arc<dyn Embedder>) -> Self {
        self.embedder = Some(embedder);
        self
    }

    /// Reuses the server's Kubernetes client for bound ServiceAccount grants.
    pub fn with_kubernetes(mut self, kubernetes: KubernetesTokens) -> Self {
        self.kubernetes = Some(kubernetes);
        self
    }

    /// Exposes the underlying model-gateway client for budget shared-user sync
    /// and direct key spend reconciliation (§8.4–8.5).
    pub fn model_keys(&self) -> &Arc<dyn ModelKeys> {
        &self.models
    }

    /// Embeds `input` with `model` at the gateway (§11c.3).
    pub async fn embed(&self, model: &str, input: &[String]) -> Result<Vec<Vec<f32>>> {
        match &self.embedder {
            Some(embedder) => embedder.embed(model, input).await,
            None => Err(BrokerError::Model(
                "no embedding gateway is configured".to_owned(),
            )),
        }
    }

    /// Scores how well each of `documents` answers `query` with `model` at
    /// the gateway (§11c.3): one score per document, higher the better.
    pub async fn rerank(&self, model: &str, query: &str, documents: &[String]) -> Result<Vec<f64>> {
        match &self.embedder {
            Some(embedder) => embedder.rerank(model, query, documents).await,
            None => Err(BrokerError::Model(
                "no rerank gateway is configured".to_owned(),
            )),
        }
    }

    /// The model gateway the completion path reads spend from.
    pub fn models(&self) -> &Arc<dyn ModelKeys> {
        &self.models
    }
    /// Lifetime model spend of a background session, in USD.
    ///
    /// Reads the shared LiteLLM user `daimyo-session:<org>:<session>`, the
    /// same id a model key joins. `None` means that user does not exist yet.
    /// A present value is finite and nonnegative. This is not a sum of the
    /// session's keys: a revoked key can omit spend that the user still holds.
    pub async fn background_session_spend(
        &self,
        org: &OrgName,
        session: &SessionId,
    ) -> Result<Option<f64>> {
        self.models.user_spend(&session_user_id(org, session)).await
    }

    /// The Git host a `git` grant points at: the org's `spec.git.baseUrl`, else
    /// the configured default (Q2).
    fn git_upstream_from_row(&self, org_row: Option<&daimyo_store::orgs::OrgRow>) -> Result<Url> {
        if let Some(base) = org_git_base_url_from_row(org_row)? {
            return Ok(base);
        }
        Ok(self.cfg.git_upstream.clone())
    }

    /// Mints one credential per grant, always adds the Daimyo API grant, and
    /// records each credential in `grants_issued` as soon as it exists (§9.1).
    ///
    /// Every grant is checked before anything is minted: it sets exactly one
    /// kind, and every secret it reads lies under the org's OpenBao path
    /// (§7.5). Each row commits on its own engine connection, outside any
    /// caller transaction, so no credential is live without a row that
    /// revoke and the sweep can find; each mint records its rows under fresh
    /// ids, so a second mint for the same task (a launch race, a session
    /// renewal) never collapses onto the first one's rows. When a grant
    /// fails, what this call minted is revoked before the error is returned;
    /// a key the rollback cannot delete stays recorded for the sweep. `act`
    /// is the delegation chain carried into the task token (§7.3). `owner` is
    /// the principal that created the work item: a task's row principal, or a
    /// session's owner for a session's mints. An `s3` grant's `<owner>` names
    /// that principal's `users/<sub>` (§11c.2), and it is refused when absent.
    pub async fn mint(
        &self,
        store: &Store,
        context: &MintContext,
        owner: Option<&str>,
        grants: &[GrantSpec],
        operation: &OperationName,
        act: Option<Actor>,
    ) -> Result<GrantsFile> {
        self.mint_set(store, context, owner, grants, operation, act)
            .await
            .map(|set| set.file)
    }

    /// [`Self::mint`], also returning the id this mint's rows carry, so a
    /// holder that replaces one set with another can revoke the one it
    /// replaced ([`Self::revoke_superseded`]) or the one it could not
    /// deliver ([`Self::revoke_set`]) without touching the other.
    pub async fn mint_set(
        &self,
        store: &Store,
        context: &MintContext,
        owner: Option<&str>,
        grants: &[GrantSpec],
        operation: &OperationName,
        act: Option<Actor>,
    ) -> Result<MintedSet> {
        self.mint_set_inner(store, context, owner, grants, operation, act, None)
            .await
    }

    /// Mints Kubernetes credentials bound to the pre-created task grants Secret.
    #[allow(clippy::too_many_arguments)]
    pub async fn mint_set_for_secret(
        &self,
        store: &Store,
        context: &MintContext,
        owner: Option<&str>,
        grants: &[GrantSpec],
        operation: &OperationName,
        act: Option<Actor>,
        binding: &SecretBinding,
    ) -> Result<MintedSet> {
        self.mint_set_inner(store, context, owner, grants, operation, act, Some(binding))
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn mint_set_inner(
        &self,
        store: &Store,
        context: &MintContext,
        owner: Option<&str>,
        grants: &[GrantSpec],
        operation: &OperationName,
        act: Option<Actor>,
        binding: Option<&SecretBinding>,
    ) -> Result<MintedSet> {
        if grants.iter().any(|grant| grant.kubernetes.is_some()) && binding.is_none() {
            return Err(BrokerError::Grant(
                "Kubernetes grant requires the task grants Secret binding".into(),
            ));
        }
        // Fetch org + revision (+ owning session expiry) once on a single
        // Postgres connection before validating grants or issuing external RPCs.
        let owning_session = match (&context.session, &context.workload) {
            (Some(session_id), _) => Some(session_id),
            (None, Workload::Session(session_id)) => Some(session_id),
            (None, Workload::Task(_)) => None,
        };
        let meta = {
            let mut conn = store.engine_conn().await?;
            let org_row = daimyo_store::orgs::get(&mut conn, context.org.as_str()).await?;
            let rev_row = daimyo_store::revisions::get(
                &mut conn,
                context.org.as_str(),
                context.agent.as_str(),
                context.revision.as_str(),
            )
            .await?;
            let (session_expires_at, session_accounting) = match owning_session {
                Some(session_id) => {
                    let expires = daimyo_store::sessions::get(&mut conn, session_id)
                        .await?
                        .map(|row| row.expires_at);
                    let acct = daimyo_store::budgets::get_session_accounting(&mut conn, session_id)
                        .await?;
                    (expires, acct)
                }
                None => (None, None),
            };
            drop(conn);
            let (session_budget_id, session_background_budget_id) = match session_accounting {
                Some((budget_id, _, background_budget_id)) => (budget_id, background_budget_id),
                None => (None, None),
            };
            MintMetadata {
                org_row,
                rev_row,
                session_expires_at,
                session_budget_id,
                session_background_budget_id,
            }
        };
        check_grants_with_org(meta.org_row.as_ref(), &context.org, grants)?;
        let recorder = Recorder::new(context);
        match self
            .mint_recorded(
                store, context, owner, grants, operation, act, &recorder, binding, &meta,
            )
            .await
        {
            Ok(issued) => {
                let assembled = async {
                    let policies = self.tool_policies_from_meta(&meta, context, &issued)?;
                    let mut file = GrantsFile::new(context.workload.clone(), issued)
                        .with_org(context.org.as_str());
                    file.ask_user = meta
                        .rev_row
                        .as_ref()
                        .and_then(|row| {
                            row.compiled
                                .pointer("/configContents/harness/tools/askUser")
                        })
                        .and_then(serde_json::Value::as_bool);
                    file.agent_call_limits = self.cfg.agent_call_limits;
                    let declared_calls = revision_calls(meta.rev_row.as_ref(), context);
                    if !declared_calls.is_empty() {
                        let mut conn = store.engine_conn().await?;
                        file.calls = resolve_declared_calls(
                            &mut conn,
                            context,
                            declared_calls,
                            self.cfg.call_deadline_default,
                        )
                        .await;
                    }
                    // A background call is a session job (§11a.9): the sidecar
                    // offers it only to a session whose revision enabled background
                    // jobs and that has callees to start.
                    file.background_calls = context.session.is_some()
                        && !file.calls.is_empty()
                        && background_jobs_enabled_from_row(meta.rev_row.as_ref());
                    // Durable session alarms (SPEC-0005 Stage 2) are granted to
                    // non-external session workloads so they can sleep cold and
                    // wake themselves later.
                    file.session_alarms = context.session.is_some()
                        && context.trust != daimyo_types::crd::AgentTrust::External;
                    // Permitted SandboxClass names (WS-9) and attached data stores
                    // (#24) for non-external workloads.
                    if context.trust != daimyo_types::crd::AgentTrust::External {
                        file.sandboxes = revision_sandboxes(meta.rev_row.as_ref(), context)?;
                        let (kind, id) = match &context.workload {
                            Workload::Task(task) => ("task", task.as_str()),
                            Workload::Session(session) => ("session", session.as_str()),
                        };
                        let mut conn = store.engine_conn().await?;
                        file.data_stores = daimyo_store::data_stores::granted_stores(
                            &mut conn,
                            context.org.as_str(),
                            kind,
                            id,
                        )
                        .await?
                        .into_iter()
                        .map(
                            |(name, kind, access)| daimyo_types::grants::DataStoreGrant {
                                name,
                                kind,
                                write: access == "write",
                            },
                        )
                        .collect();
                    }
                    // The policy block is what makes the sidecar enforce tool
                    // permissions at all: without it, only the bare allowlists
                    // apply and no `ask` or `deny` is honoured (§9.4).
                    let file = match policies {
                        Some(policies) => file.with_tool_policies(policies),
                        None => file,
                    };
                    let file = match &context.swarm {
                        Some(swarm) if context.trust != daimyo_types::crd::AgentTrust::External => {
                            file.with_swarm(daimyo_types::swarm::SwarmGrant {
                                id: swarm.id.clone(),
                                alias: swarm.alias.clone(),
                                project: context.project.clone(),
                            })
                        }
                        _ => file,
                    };
                    Ok::<_, BrokerError>(MintedSet {
                        file,
                        id: recorder.mint_id.clone(),
                    })
                }
                .await;
                match assembled {
                    Ok(set) => Ok(set),
                    Err(err) => {
                        self.roll_back(store, &recorder).await;
                        Err(err)
                    }
                }
            }
            Err(err) => {
                self.roll_back(store, &recorder).await;
                Err(err)
            }
        }
    }

    /// The tool permission policies of one workload's grants file (§9.4): the
    /// org's entries, the pinned revision's harness entries and the `mcp`
    /// grants' tool lists, with the timeout an `ask` approval waits and the
    /// call context CEL rules see.
    ///
    /// `None` when [`carries_policy_block`] is false, so an agent with
    /// nothing to enforce carries no block and its sidecar binds no decision
    /// port.
    pub async fn tool_policies(
        &self,
        conn: &mut PgConnection,
        context: &MintContext,
        issued: &[IssuedGrant],
    ) -> Result<Option<ToolPolicies>> {
        let org_row = daimyo_store::orgs::get(conn, context.org.as_str()).await?;
        let rev_row = daimyo_store::revisions::get(
            conn,
            context.org.as_str(),
            context.agent.as_str(),
            context.revision.as_str(),
        )
        .await?;
        let meta = MintMetadata {
            org_row,
            rev_row,
            session_expires_at: None,
            session_budget_id: None,
            session_background_budget_id: None,
        };
        self.tool_policies_from_meta(&meta, context, issued)
    }

    fn tool_policies_from_meta(
        &self,
        meta: &MintMetadata,
        context: &MintContext,
        issued: &[IssuedGrant],
    ) -> Result<Option<ToolPolicies>> {
        let org = org_tool_policies_from_row(meta.org_row.as_ref(), &context.org)?;
        let harness = revision_tool_policies_from_row(meta.rev_row.as_ref(), context)?;
        if !carries_policy_block(&org, &harness, issued) {
            return Ok(None);
        }
        Ok(Some(ToolPolicies {
            org,
            harness,
            approval_timeout_secs: self.cfg.tool_approval_timeout_secs,
            context: ToolPolicyContext {
                org: context.org.to_string(),
                project: context.project.to_string(),
                agent: context.agent.to_string(),
                id: context.workload.to_string(),
                workload_kind: context.workload.kind(),
                session: context.session.as_ref().map(ToString::to_string),
            },
        }))
    }

    /// Mints every grant concurrently, recording each credential through
    /// `recorder` the moment it exists and awaiting all sibling futures so
    /// partial failures roll back every created external credential cleanly.
    #[allow(clippy::too_many_arguments)]
    async fn mint_recorded(
        &self,
        store: &Store,
        context: &MintContext,
        owner: Option<&str>,
        grants: &[GrantSpec],
        operation: &OperationName,
        act: Option<Actor>,
        recorder: &Recorder,
        binding: Option<&SecretBinding>,
        meta: &MintMetadata,
    ) -> Result<Vec<IssuedGrant>> {
        // Validate every gateway model grant before starting any sibling
        // external credential call, so an invalid gateway grant never creates
        // a LiteLLM key or other upstream side effect.
        let mut validated_gateway = Vec::with_capacity(grants.len());
        for spec in grants {
            let entry = match (
                &spec.model,
                &spec.git,
                &spec.http,
                &spec.mcp,
                &spec.s3,
                &spec.tunnel,
                &spec.kubernetes,
            ) {
                (Some(model), None, None, None, None, None, None) if model.gateway => {
                    Some(self.validate_gateway_model_grant(context, &spec.name, model, meta)?)
                }
                _ => None,
            };
            validated_gateway.push(entry);
        }

        let git_identity = crate::git_identity::GitIdentityCell::default();
        let grant_futs = grants.iter().zip(validated_gateway).map(|(spec, pre_gw)| {
            let act = act.clone();
            let git_identity = &git_identity;
            async move {
                match (
                    &spec.model,
                    &spec.git,
                    &spec.http,
                    &spec.mcp,
                    &spec.s3,
                    &spec.tunnel,
                    &spec.kubernetes,
                ) {
                    (Some(model), None, None, None, None, None, None) => {
                        if model.gateway {
                            let validated = pre_gw.expect("gateway grant validated upfront");
                            let issued = self
                                .mint_gateway_model_grant(
                                    store, context, &spec.name, validated, operation, act, recorder,
                                )
                                .await?;
                            return Ok(issued);
                        }
                        let shared_user = match &context.shared_user {
                            Some(bound) => Some(bound.clone()),
                            None => session_model_budget_from_row(meta.rev_row.as_ref(), context)?,
                        };
                        let team_id =
                            org_litellm_team_from_row(meta.org_row.as_ref(), &context.org)?;
                        let models = effective_models(model, context);
                        let allowed_set: std::collections::HashSet<&str> =
                            models.iter().map(String::as_str).collect();
                        let fallbacks: std::collections::BTreeMap<String, Vec<String>> = context
                            .model_fallbacks
                            .iter()
                            .filter_map(|(primary, chain)| {
                                let filtered: Vec<String> = chain
                                    .iter()
                                    .filter(|alias| {
                                        alias.as_str() != primary.as_str()
                                            && allowed_set.contains(alias.as_str())
                                    })
                                    .cloned()
                                    .collect();
                                (!filtered.is_empty()).then(|| (primary.clone(), filtered))
                            })
                            .collect();
                        let effective_budget =
                            match (model.budget_usd, context.model_budget_cap_usd) {
                                (Some(grant_cap), Some(swarm_cap)) => {
                                    Some(grant_cap.min(swarm_cap))
                                }
                                (None, Some(swarm_cap)) => Some(swarm_cap),
                                (grant_cap, None) => grant_cap,
                            };
                        let mut request = ModelKeyRequest::new(
                            effective_budget,
                            duration_seconds(context.deadline),
                            models,
                            workload_metadata(context),
                        );
                        request.shared_user = shared_user;
                        request.team_id = team_id;
                        let (key_id, token) = self.models.create(request).await?;
                        recorder
                            .record(store, &spec.name, KIND_MODEL, Some(key_id))
                            .await?;
                        Ok(IssuedGrant::Model {
                            name: spec.name.clone(),
                            upstream: self.cfg.litellm_upstream.clone(),
                            token,
                            fallbacks,
                            gateway: false,
                            models: Vec::new(),
                        })
                    }
                    (None, Some(git_grant), None, None, None, None, None) => {
                        git_grant.validate().map_err(|error| {
                            BrokerError::Grant(format!("grant {}: {error}", spec.name))
                        })?;
                        let (token, external_ref) = self
                            .git_identity(
                                store,
                                context,
                                grants,
                                meta.org_row.as_ref(),
                                git_identity,
                            )
                            .await?;
                        recorder
                            .record(store, &spec.name, KIND_GIT, external_ref)
                            .await?;
                        let upstream = self.git_upstream_from_row(meta.org_row.as_ref())?;
                        Ok(IssuedGrant::Git {
                            name: spec.name.clone(),
                            upstream,
                            repo: git_grant.repo.clone(),
                            access: git_grant.access,
                            token,
                            refs: git_grant.refs.clone(),
                            expected_old_sha: git_grant.expected_old_sha.clone(),
                            fast_forward_only: git_grant.fast_forward_only,
                            allow_push_options: git_grant.allow_push_options,
                        })
                    }
                    (None, None, Some(http), None, None, None, None) => {
                        let (credential, external_ref) = self
                            .grant_credential(
                                store,
                                context,
                                grants,
                                http.auth.as_ref(),
                                operation,
                                act.clone(),
                                meta.org_row.as_ref(),
                                git_identity,
                            )
                            .await?;
                        recorder
                            .record(store, &spec.name, KIND_HTTP, external_ref)
                            .await?;
                        self.record_deskplane_cleanup(
                            store,
                            recorder,
                            context,
                            operation,
                            act,
                            http.auth.as_ref(),
                        )
                        .await?;
                        Ok(IssuedGrant::Http {
                            name: spec.name.clone(),
                            upstream: http.base_url.clone(),
                            path_prefixes: http.path_prefixes.clone(),
                            credential,
                            internal: http.internal,
                        })
                    }
                    (None, None, None, Some(mcp), None, None, None) => {
                        let (credential, external_ref) = self
                            .grant_credential(
                                store,
                                context,
                                grants,
                                mcp.auth.as_ref(),
                                operation,
                                act.clone(),
                                meta.org_row.as_ref(),
                                git_identity,
                            )
                            .await?;
                        recorder
                            .record(store, &spec.name, KIND_MCP, external_ref)
                            .await?;
                        self.record_deskplane_cleanup(
                            store,
                            recorder,
                            context,
                            operation,
                            act,
                            mcp.auth.as_ref(),
                        )
                        .await?;
                        Ok(IssuedGrant::Mcp {
                            name: spec.name.clone(),
                            upstream: mcp.url.clone(),
                            credential,
                            tools: mcp.tools.clone(),
                            files: mcp.files.clone(),
                        })
                    }
                    (None, None, None, None, Some(s3), None, None) => {
                        let grant =
                            self.s3_grant(context, owner, spec, s3, meta.org_row.as_ref())?;
                        recorder.record(store, &spec.name, KIND_S3, None).await?;
                        Ok(grant)
                    }
                    (None, None, None, None, None, Some(tunnel), None) => {
                        let (aud, upstream) = Self::tunnel_info(tunnel);
                        let token = self.mint_task_token(context, aud, operation, act).await?;
                        recorder
                            .record(store, &spec.name, KIND_TUNNEL, None)
                            .await?;
                        Ok(IssuedGrant::Tunnel {
                            name: spec.name.clone(),
                            upstream: upstream.clone(),
                            token: SecretString::new(token),
                            ports: tunnel.ports.clone(),
                        })
                    }
                    (None, None, None, None, None, None, Some(kubernetes)) => {
                        let issuer = self.kubernetes.as_ref().ok_or_else(|| {
                            BrokerError::Grant(
                                "Kubernetes grant requires server Kubernetes configuration".into(),
                            )
                        })?;
                        let binding = binding.ok_or_else(|| {
                            BrokerError::Grant(
                                "Kubernetes grant requires the task grants Secret binding".into(),
                            )
                        })?;
                        let token = issuer
                            .mint(
                                context.org.as_str(),
                                &kubernetes.service_account,
                                binding,
                                context.deadline,
                            )
                            .await?;
                        recorder
                            .record(
                                store,
                                &spec.name,
                                KIND_KUBERNETES,
                                Some(format!(
                                    "{}-tasks/{}",
                                    context.org, kubernetes.service_account
                                )),
                            )
                            .await?;
                        Ok(IssuedGrant::Kubernetes {
                            name: spec.name.clone(),
                            upstream: issuer.upstream.clone(),
                            ca_pem: issuer.ca_pem.clone(),
                            token,
                        })
                    }
                    _ => Err(BrokerError::AmbiguousGrant {
                        name: spec.name.clone(),
                    }),
                }
            }
        });

        // Join all declared grant futures without early cancellation so every
        // external credential minted by a sibling future reaches `recorder`
        // and is revoked if any sibling fails.
        let grant_results = futures_util::future::join_all(grant_futs).await;
        let mut issued = Vec::with_capacity(grants.len() + 1);
        for res in grant_results {
            issued.push(res?);
        }

        // Issue the local Daimyo API task token only after every declared grant
        // succeeded, so a failed mint never inserts a superfluous daimyo_api row.
        let token = self
            .issuer
            .issue(TaskClaims {
                trust: context.trust,
                org: context.org.clone(),
                project: context.project.clone(),
                agent: context.agent.clone(),
                workload: context.workload.clone(),
                revision: context.revision.clone(),
                operation: operation.clone(),
                trigger: context.trigger.clone(),
                aud: DAIMYO_AUDIENCE.to_owned(),
                exp: recorder.expires_at,
                act,
                swarm: context.swarm.clone(),
            })
            .await?;
        recorder
            .record(store, KIND_DAIMYO_API, KIND_DAIMYO_API, None)
            .await?;
        issued.push(IssuedGrant::DaimyoApi {
            name: KIND_DAIMYO_API.to_owned(),
            upstream: self.cfg.api_upstream.clone(),
            token: SecretString::new(token),
        });
        Ok(issued)
    }

    /// Revokes what a failed mint created: deletes its model keys and marks
    /// its rows revoked. A key whose delete fails keeps its unrevoked row, so
    /// the sweep deletes it once the workload ends or the grant expires (§9.3).
    async fn roll_back(&self, store: &Store, recorder: &Recorder) {
        let minted = recorder.snapshot_minted();
        let mut deleted = BTreeSet::new();
        for row in &minted {
            if let Err(err) = self.delete_external(row, &mut deleted).await {
                tracing::warn!(
                    workload = %row.workload,
                    grant = %row.name,
                    error = %err,
                    "a failed mint could not delete its external credential; persisting it for the sweep"
                );
                if let Err(err) = self.persist_unrecorded(store, recorder, row).await {
                    tracing::warn!(
                        workload = %row.workload,
                        grant = %row.name,
                        error = %err,
                        "a failed mint could not persist rollback bookkeeping; the external credential may be unrecorded"
                    );
                }
                continue;
            }
            match store.engine_conn().await {
                Ok(mut conn) => {
                    if let Err(err) = grants::mark_revoked(&mut conn, &row.id).await {
                        tracing::warn!(
                            workload = %row.workload,
                            grant = %row.name,
                            error = %err,
                            "a failed mint could not mark its grant revoked"
                        );
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        workload = %row.workload,
                        grant = %row.name,
                        error = %err,
                        "a failed mint could not persist rollback bookkeeping; the external credential may be unrecorded"
                    );
                }
            }
        }
    }
    async fn persist_unrecorded(
        &self,
        store: &Store,
        recorder: &Recorder,
        row: &GrantRow,
    ) -> Result<()> {
        let mut conn = store.engine_conn().await?;
        grants::insert(&mut conn, recorder.org.as_str(), row).await?;
        Ok(())
    }

    /// Deletes every external key of the workload and marks its grants revoked.
    ///
    /// Calling it again, or on a workload that never had grants, does nothing.
    pub async fn revoke(&self, conn: &mut PgConnection, workload: &Workload) -> Result<()> {
        self.revoke_where(conn, workload, |_| true).await
    }

    /// Marks every unrevoked grant of the workload revoked except its model
    /// grants, whose LiteLLM keys stay live (§8.4).
    ///
    /// The engine uses this while the task's spend is still provisional: the
    /// sweeper reads those keys to settle the ledger row, then revokes them.
    pub async fn revoke_except_models(
        &self,
        conn: &mut PgConnection,
        workload: &Workload,
    ) -> Result<()> {
        let rows = grants::list_unrevoked_for(conn, workload).await?;
        let mut deleted = BTreeSet::new();
        for row in rows.iter().filter(|row| row.kind != KIND_MODEL) {
            self.delete_external(row, &mut deleted).await?;
            grants::mark_revoked(conn, &row.id).await?;
        }
        Ok(())
    }

    /// Revokes the one set [`Self::mint_set`] returned as `set`.
    pub async fn revoke_set(
        &self,
        conn: &mut PgConnection,
        workload: &Workload,
        set: &str,
    ) -> Result<()> {
        self.revoke_where(conn, workload, |mint| mint == set).await
    }

    /// Revokes every set of the workload except `keep`: what a renewed or
    /// relaunched holder no longer uses.
    pub async fn revoke_superseded(
        &self,
        conn: &mut PgConnection,
        workload: &Workload,
        keep: &str,
    ) -> Result<()> {
        self.revoke_where(conn, workload, |mint| mint != keep).await
    }

    /// Revokes the sets of the workload minted before `keep`. A set minted
    /// since belongs to a newer holder and is left alone: mint ids are ULIDs,
    /// which sort by time.
    pub async fn revoke_older(
        &self,
        conn: &mut PgConnection,
        workload: &Workload,
        keep: &str,
    ) -> Result<()> {
        self.revoke_where(conn, workload, |mint| mint < keep).await
    }

    /// Deletes the external keys and marks revoked the workload's unrevoked
    /// rows whose mint id `pick` selects.
    async fn revoke_where(
        &self,
        conn: &mut PgConnection,
        workload: &Workload,
        pick: impl Fn(&str) -> bool,
    ) -> Result<()> {
        let rows = grants::list_unrevoked_for(conn, workload).await?;
        let mut deleted = BTreeSet::new();
        for row in rows.iter().filter(|row| pick(mint_of(&row.id))) {
            self.delete_external(row, &mut deleted).await?;
            grants::mark_revoked(conn, &row.id).await?;
        }
        Ok(())
    }

    pub(super) async fn delete_external(
        &self,
        row: &GrantRow,
        deleted: &mut BTreeSet<String>,
    ) -> Result<()> {
        if let Some(reference) = &row.external_ref {
            // A git, `http` or `mcp` row with a reference shares the task's
            // one per-agent PAT; it is revoked once.
            if matches!(row.kind.as_str(), KIND_GIT | KIND_HTTP | KIND_MCP) {
                if !deleted.contains(reference) {
                    self.revoke_git_pat(reference).await?;
                    deleted.insert(reference.clone());
                }
            } else if row.kind == KIND_MODEL {
                self.models.delete(reference).await?;
            }
        }
        Ok(())
    }

    // Keep identity, not the signed bearer, outside the grant/archive records.
    async fn record_deskplane_cleanup(
        &self,
        store: &Store,
        recorder: &Recorder,
        context: &MintContext,
        operation: &OperationName,
        act: Option<Actor>,
        auth: Option<&GrantAuth>,
    ) -> Result<()> {
        if !matches!(auth, Some(GrantAuth::TaskToken { audience }) if audience == "deskplane") {
            return Ok(());
        }
        let target = self.cfg.deskplane_release_url.as_ref().ok_or_else(|| {
            BrokerError::Grant("deskplaneReleaseUrl is required for Deskplane task grants".into())
        })?;
        if !crate::cleanup::valid_release_target(target) {
            return Err(BrokerError::Grant("invalid deskplaneReleaseUrl".into()));
        }
        let claims = TaskClaims {
            trust: context.trust,
            org: context.org.clone(),
            project: context.project.clone(),
            agent: context.agent.clone(),
            workload: context.workload.clone(),
            revision: context.revision.clone(),
            operation: operation.clone(),
            trigger: context.trigger.clone(),
            aud: "deskplane".into(),
            exp: recorder.expires_at,
            act,
            swarm: context.swarm.clone(),
        };
        let claims = serde_json::to_value(claims).map_err(|_| {
            BrokerError::Grant("could not encode Deskplane cleanup identity".into())
        })?;
        let mut conn = store.engine_conn().await?;
        daimyo_store::deskplane_cleanup::upsert(
            &mut conn,
            context.org.as_str(),
            &context.workload,
            target.as_str(),
            &claims,
        )
        .await?;
        Ok(())
    }

    /// The header an `http` or `mcp` grant's sidecar route injects (§9.1),
    /// or `None` for an upstream without client auth, with the external
    /// reference its `grants_issued` row records.
    ///
    /// `secret` auth reads the OpenBao secret and applies the optional
    /// prefix (`Bearer`); `taskToken` auth mints a task token whose `aud` is
    /// the configured audience, sent as `Authorization: Bearer <token>`;
    /// `gitlab` auth sends the task's per-agent PAT the same way and records
    /// its reference, so revocation covers it; no `auth` reads and mints
    /// nothing.
    #[allow(clippy::too_many_arguments)]
    async fn grant_credential(
        &self,
        store: &Store,
        context: &MintContext,
        grants: &[GrantSpec],
        auth: Option<&GrantAuth>,
        operation: &OperationName,
        act: Option<Actor>,
        org_row: Option<&daimyo_store::orgs::OrgRow>,
        git_identity: &crate::git_identity::GitIdentityCell,
    ) -> Result<(Option<GrantCredential>, Option<String>)> {
        let Some(auth) = auth else {
            return Ok((None, None));
        };
        match auth {
            GrantAuth::Secret {
                secret,
                header,
                prefix,
            } => {
                let value = self.secrets.read(&secret.path, &secret.key).await?;
                let value = match prefix {
                    Some(prefix) => SecretString::new(format!("{prefix} {}", value.expose())),
                    None => value,
                };
                let credential = GrantCredential {
                    header: header.name.clone(),
                    token: value,
                };
                Ok((Some(credential), None))
            }
            GrantAuth::TaskToken { audience } => {
                let token = self
                    .mint_task_token(context, audience, operation, act)
                    .await?;
                let credential = GrantCredential {
                    header: "Authorization".to_owned(),
                    token: SecretString::new(format!("Bearer {token}")),
                };
                Ok((Some(credential), None))
            }
            GrantAuth::Gitlab {} => {
                let (token, external_ref) = self
                    .git_identity(store, context, grants, org_row, git_identity)
                    .await?;
                let credential = GrantCredential {
                    header: "Authorization".to_owned(),
                    token: SecretString::new(format!("Bearer {}", token.expose())),
                };
                Ok((Some(credential), external_ref))
            }
            GrantAuth::OAuth2ClientCredentials { .. } => Err(BrokerError::Grant(
                "oauth2ClientCredentials auth is only supported on workflow call grants".into(),
            )),
        }
    }

    fn validate_gateway_model_grant<'a>(
        &'a self,
        context: &MintContext,
        grant_name: &str,
        model: &daimyo_types::crd::ModelGrant,
        meta: &MintMetadata,
    ) -> Result<ValidatedGatewayGrant<'a>> {
        let gw = self.cfg.model_gateway.as_ref().ok_or_else(|| {
            BrokerError::Grant(format!(
                "grant {grant_name}: model gateway is not configured on this server"
            ))
        })?;
        gw.validate()
            .map_err(|err| BrokerError::Grant(format!("grant {grant_name}: {err}")))?;
        let budget_usd = match model.budget_usd {
            Some(amount) if amount.is_finite() && amount > 0.0 => amount,
            _ => {
                return Err(BrokerError::Grant(format!(
                    "grant {grant_name}: gateway model grant requires a positive finite budgetUsd"
                )));
            }
        };
        if context.swarm.is_some() {
            return Err(BrokerError::Grant(format!(
                "grant {grant_name}: gateway model grants are not supported for swarm members"
            )));
        }
        let owning_session = match (&context.session, &context.workload) {
            (Some(session_id), _) => Some(session_id),
            (None, Workload::Session(session_id)) => Some(session_id),
            (None, Workload::Task(_)) => None,
        };
        let has_session_budget =
            meta.session_budget_id.is_some() || meta.session_background_budget_id.is_some();
        let has_bg_budget =
            owning_session.is_some() && background_jobs_enabled_from_row(meta.rev_row.as_ref());
        if context.shared_user.is_some()
            || context.model_budget_cap_usd.is_some()
            || has_bg_budget
            || has_session_budget
        {
            return Err(BrokerError::Grant(format!(
                "grant {grant_name}: gateway model grants are not supported with shared Daimyo budgets"
            )));
        }
        let models = effective_models(model, context);
        if models.is_empty() {
            return Err(BrokerError::Grant(format!(
                "grant {grant_name}: gateway model grant requires at least one allowed model"
            )));
        }
        let owner_deadline = match owning_session {
            Some(session_id) => meta.session_expires_at.ok_or_else(|| {
                BrokerError::Grant(format!(
                    "grant {grant_name}: session {session_id} is not stored; cannot determine allowance expiry"
                ))
            })?,
            None => context.deadline,
        };
        let allowance_exp_dt = owner_deadline + GRANT_GRACE;
        if allowance_exp_dt <= Utc::now() {
            return Err(BrokerError::Grant(format!(
                "grant {grant_name}: owning workload deadline has already expired"
            )));
        }
        let allowance_exp = u64::try_from(allowance_exp_dt.timestamp()).map_err(|_| {
            BrokerError::Grant(format!(
                "grant {grant_name}: allowance expiry is before the Unix epoch"
            ))
        })?;
        let allowance_id =
            model_allowance_id(&context.org, &context.workload, owning_session, grant_name);
        Ok(ValidatedGatewayGrant {
            gw,
            models,
            allowance_id,
            budget_usd,
            allowance_exp,
        })
    }

    /// Mints a gateway-mode model grant authenticated with a Daimyo task token
    /// carrying a stable `allowance` claim. Never creates a LiteLLM key or
    /// falls back to LiteLLM.
    #[allow(clippy::too_many_arguments)]
    async fn mint_gateway_model_grant(
        &self,
        store: &Store,
        context: &MintContext,
        grant_name: &str,
        validated: ValidatedGatewayGrant<'_>,
        operation: &OperationName,
        act: Option<Actor>,
        recorder: &Recorder,
    ) -> Result<IssuedGrant> {
        let allowance = AllowanceClaim {
            id: validated.allowance_id,
            cap: AllowanceCap {
                unit: AllowanceUnit::Usd,
                amount: validated.budget_usd,
            },
            exp: validated.allowance_exp,
            domain: validated.gw.funding_domain.clone(),
        };
        let token = self
            .issuer
            .issue_with_allowance(
                TaskClaims {
                    trust: context.trust,
                    org: context.org.clone(),
                    project: context.project.clone(),
                    agent: context.agent.clone(),
                    workload: context.workload.clone(),
                    revision: context.revision.clone(),
                    operation: operation.clone(),
                    trigger: context.trigger.clone(),
                    aud: validated.gw.audience.clone(),
                    exp: recorder.expires_at,
                    act,
                    swarm: None,
                },
                allowance,
            )
            .await?;
        recorder.record(store, grant_name, KIND_MODEL, None).await?;
        Ok(IssuedGrant::Model {
            name: grant_name.to_owned(),
            upstream: validated.gw.upstream.clone(),
            token: SecretString::new(token),
            fallbacks: BTreeMap::new(),
            gateway: true,
            models: validated.models,
        })
    }

    /// Mints a task token for the context's workload with `aud` = `audience`,
    /// expiring at `deadline + GRANT_GRACE`.
    async fn mint_task_token(
        &self,
        context: &MintContext,
        audience: &str,
        operation: &OperationName,
        act: Option<Actor>,
    ) -> Result<String> {
        let token = self
            .issuer
            .issue(TaskClaims {
                trust: context.trust,
                org: context.org.clone(),
                project: context.project.clone(),
                agent: context.agent.clone(),
                workload: context.workload.clone(),
                revision: context.revision.clone(),
                operation: operation.clone(),
                trigger: context.trigger.clone(),
                aud: audience.to_owned(),
                exp: context.deadline + GRANT_GRACE,
                act,
                swarm: context.swarm.clone(),
            })
            .await?;
        Ok(token)
    }

    /// Upstream WebSocket URL and audience of a tunnel grant.
    fn tunnel_info(grant: &daimyo_types::crd::TunnelGrant) -> (&str, &url::Url) {
        let aud = match &grant.auth {
            daimyo_types::crd::TunnelAuth::TaskToken { audience } => audience.as_str(),
        };
        (aud, &grant.url)
    }
}

/// LiteLLM `duration`: whole seconds from now until the deadline plus five minutes.
fn duration_seconds(deadline: DateTime<Utc>) -> String {
    let seconds = (deadline + GRANT_GRACE - Utc::now()).num_seconds().max(0);
    format!("{seconds}s")
}

/// Metadata LiteLLM stores on the key (§9.1).
///
/// The `task` key keeps its name and the bare workload id for a session pod
/// too, so an existing dashboard or key alias keeps resolving.
fn workload_metadata(context: &MintContext) -> BTreeMap<String, String> {
    let mut meta = BTreeMap::from([
        ("org".to_owned(), context.org.to_string()),
        ("project".to_owned(), context.project.to_string()),
        ("agent".to_owned(), context.agent.to_string()),
        ("task".to_owned(), context.workload.to_string()),
    ]);
    if let Some(model) = &context.effective_model {
        meta.insert("model".to_owned(), model.clone());
    }
    if let Some(swarm) = &context.swarm {
        meta.insert("swarm_id".to_owned(), swarm.id.to_string());
        meta.insert("swarm_alias".to_owned(), swarm.alias.clone());
    }
    meta
}
/// Stable LiteLLM user id for one session's shared model budget.
pub fn session_user_id(org: &OrgName, session: &SessionId) -> String {
    format!("daimyo-session:{org}:{session}")
}

/// Stable allowance identifier for one gateway model grant.
///
/// A turn inside a session uses the owning session ID (never the turn's task
/// ID) so every re-issue keeps the same allowance ID and renewal never refills
/// spend.
pub fn model_allowance_id(
    org: &OrgName,
    workload: &Workload,
    session: Option<&SessionId>,
    grant_name: &str,
) -> String {
    match (session, workload) {
        (Some(session_id), _) | (None, Workload::Session(session_id)) => {
            format!("daimyo:{org}:session:{session_id}:{grant_name}")
        }
        (None, Workload::Task(task_id)) => format!("daimyo:{org}:task:{task_id}:{grant_name}"),
    }
}

/// Pre-validated inputs for one gateway model grant, computed before any
/// external credential call begins.
struct ValidatedGatewayGrant<'a> {
    gw: &'a ModelGatewayConfig,
    models: Vec<String>,
    allowance_id: String,
    budget_usd: f64,
    allowance_exp: u64,
}

/// Org, revision, and optional owning session metadata pre-fetched once per mint.
struct MintMetadata {
    org_row: Option<daimyo_store::orgs::OrgRow>,
    rev_row: Option<daimyo_store::revisions::RevisionRow>,
    session_expires_at: Option<DateTime<Utc>>,
    session_budget_id: Option<String>,
    session_background_budget_id: Option<String>,
}

/// Computes the effective model allowlist for a grant, intersected with
/// `context.narrowed_models` when the harness narrows it.
fn effective_models(model: &daimyo_types::crd::ModelGrant, context: &MintContext) -> Vec<String> {
    match &context.narrowed_models {
        Some(allowed) => {
            let narrowed: Vec<String> = allowed
                .iter()
                .filter(|alias| model.models.iter().any(|g| g == *alias))
                .cloned()
                .collect();
            if narrowed.is_empty() {
                model.models.clone()
            } else {
                narrowed
            }
        }
        None => model.models.clone(),
    }
}

/// The pinned session budget a model key must join, when background jobs are enabled.
///
/// A session without the flag, or a one-shot task, keeps the per-key budget.
/// An enabled flag without a positive finite cap fails closed.
fn session_model_budget_from_row(
    rev_row: Option<&daimyo_store::revisions::RevisionRow>,
    context: &MintContext,
) -> Result<Option<crate::model::SharedUserBudget>> {
    let Some(session) = &context.session else {
        return Ok(None);
    };
    let Some(row) = rev_row else {
        return Err(BrokerError::Grant(format!(
            "revision {} is not stored",
            context.revision
        )));
    };
    let jobs = row
        .compiled
        .get("configContents")
        .and_then(|contents| contents.get("harness"))
        .and_then(|harness| harness.get("backgroundJobs"));
    let Some(jobs) = jobs else {
        return Ok(None);
    };
    if jobs.get("enabled").and_then(serde_json::Value::as_bool) != Some(true) {
        return Ok(None);
    }
    let budget = jobs.get("budgetUsd").and_then(serde_json::Value::as_f64);
    match budget {
        Some(max_budget) if max_budget.is_finite() && max_budget > 0.0 => {
            Ok(Some(crate::model::SharedUserBudget {
                id: session_user_id(&context.org, session),
                max_budget,
            }))
        }
        _ => Err(BrokerError::Grant(
            "background jobs require a positive finite sessions.budgetUsd".into(),
        )),
    }
}

/// Whether the revision's compiled config enables background jobs (§11a.9).
fn background_jobs_enabled_from_row(
    rev_row: Option<&daimyo_store::revisions::RevisionRow>,
) -> bool {
    rev_row.is_some_and(|row| {
        row.compiled
            .pointer("/configContents/harness/backgroundJobs/enabled")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
    })
}

/// The org's `spec.git.baseUrl` from the mirrored org row, if it sets one.
fn org_git_base_url_from_row(org_row: Option<&daimyo_store::orgs::OrgRow>) -> Result<Option<Url>> {
    let Some(row) = org_row else {
        return Ok(None);
    };
    let base = row
        .spec
        .get("git")
        .and_then(|git| git.get("baseUrl"))
        .and_then(serde_json::Value::as_str)
        .map(Url::parse)
        .transpose()
        .map_err(|err| BrokerError::Grant(format!("org git baseUrl does not parse: {err}")))?;
    Ok(base)
}

/// The org's `spec.litellm.team` from the mirrored org row, if it sets one.
fn org_litellm_team_from_row(
    org_row: Option<&daimyo_store::orgs::OrgRow>,
    org: &OrgName,
) -> Result<Option<String>> {
    let Some(row) = org_row else {
        return Ok(None);
    };
    let Some(litellm) = row.spec.get("litellm").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    match litellm.get("team").and_then(serde_json::Value::as_str) {
        Some(team) if !team.is_empty() => Ok(Some(team.to_owned())),
        _ => Err(BrokerError::Grant(format!(
            "org {org} spec.litellm.team is not a non-empty string"
        ))),
    }
}

/// The org's `spec.toolPolicies` from the mirrored org row (§9.4).
fn org_tool_policies_from_row(
    org_row: Option<&daimyo_store::orgs::OrgRow>,
    org: &OrgName,
) -> Result<Vec<ToolPolicyEntry>> {
    let Some(row) = org_row else {
        return Ok(Vec::new());
    };
    let Some(value) = row.spec.get("toolPolicies") else {
        return Ok(Vec::new());
    };
    serde_json::from_value(value.clone()).map_err(|err| {
        BrokerError::Grant(format!("org {org} spec.toolPolicies does not parse: {err}"))
    })
}

/// Extracts declared `calls` from a pre-fetched revision row.
fn revision_calls(
    rev_row: Option<&daimyo_store::revisions::RevisionRow>,
    context: &MintContext,
) -> Vec<String> {
    match rev_row
        .and_then(|row| row.compiled.get("calls").cloned())
        .map(serde_json::from_value::<Vec<String>>)
        .transpose()
    {
        Ok(Some(calls)) => calls,
        Ok(None) => Vec::new(),
        Err(error) => {
            tracing::warn!(%error, revision = %context.revision, "skipping unresolved agent calls");
            Vec::new()
        }
    }
}

/// Extracts declared `sandboxes` (SandboxClass names) from a pre-fetched revision row (WS-9).
fn revision_sandboxes(
    rev_row: Option<&daimyo_store::revisions::RevisionRow>,
    context: &MintContext,
) -> Result<Vec<String>> {
    let Some(value) = rev_row.and_then(|row| row.compiled.get("sandboxes")) else {
        return Ok(Vec::new());
    };
    serde_json::from_value(value.clone()).map_err(|err| {
        BrokerError::Grant(format!(
            "revision {} sandboxes do not parse: {err}",
            context.revision
        ))
    })
}

/// Call discovery is best effort: unavailable callees never prevent launch.
async fn resolve_declared_calls(
    conn: &mut PgConnection,
    context: &MintContext,
    calls: Vec<String>,
    deadline_default: std::time::Duration,
) -> Vec<GrantedCall> {
    let mut resolved = Vec::with_capacity(calls.len());
    let mut rng = rand::rngs::StdRng::seed_from_u64(rand::random());
    for call in calls {
        match resolve_call(conn, context, &call, &mut rng, deadline_default).await {
            Ok(target) => resolved.push(target),
            Err(error) => {
                tracing::warn!(%error, %call, org = %context.org, "skipping unresolved agent call")
            }
        }
    }
    resolved
}

async fn resolve_call(
    conn: &mut PgConnection,
    context: &MintContext,
    call: &str,
    rng: &mut rand::rngs::StdRng,
    deadline_default: std::time::Duration,
) -> Result<GrantedCall> {
    let (agent, operation) = call
        .split_once('.')
        .ok_or_else(|| BrokerError::Grant(format!("invalid call {call:?}")))?;
    let revision =
        daimyo_config::resolve_endpoint(conn, context.org.as_str(), agent, "stable", rng)
            .await
            .map_err(|error| BrokerError::Grant(error.to_string()))?;
    let row = daimyo_store::revisions::get(conn, context.org.as_str(), agent, revision.as_str())
        .await?
        .ok_or_else(|| BrokerError::Grant(format!("target revision {revision} not found")))?;
    let target = row
        .compiled
        .get("operations")
        .and_then(serde_json::Value::as_array)
        .and_then(|operations| {
            operations
                .iter()
                .find(|item| item["name"].as_str() == Some(operation))
        })
        .ok_or_else(|| BrokerError::Grant(format!("operation {call} not found")))?;
    let input_schema = target.get("inputSchema").cloned().ok_or_else(|| {
        BrokerError::Grant(format!("operation {call} has no compiled input schema"))
    })?;
    let target_agent = daimyo_store::agents::get(conn, context.org.as_str(), agent)
        .await?
        .ok_or_else(|| BrokerError::Grant(format!("target agent {agent} not found")))?;
    let description = target_agent
        .spec
        .get("description")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let description = external_call_description(&row.compiled, &description);
    Ok(GrantedCall {
        call: call.to_owned(),
        org: context.org.to_string(),
        project: target_agent.project,
        agent: agent.to_owned(),
        operation: operation.to_owned(),
        description,
        input_schema,
        deadline: target
            .get("deadline")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{}s", deadline_default.as_secs())),
    })
}

/// The pinned revision's harness built-in entries (§9.4): one per enabled
/// group. An image agent, or a harness agent with every group off, has none.
fn revision_tool_policies_from_row(
    rev_row: Option<&daimyo_store::revisions::RevisionRow>,
    context: &MintContext,
) -> Result<Vec<ToolPolicyEntry>> {
    let Some(row) = rev_row else {
        return Ok(Vec::new());
    };
    let Some(value) = row.compiled.get("toolPolicies") else {
        return Ok(Vec::new());
    };
    serde_json::from_value(value.clone()).map_err(|err| {
        BrokerError::Grant(format!(
            "revision {} toolPolicies does not parse: {err}",
            context.revision
        ))
    })
}

impl Broker {
    /// Resolves an `s3` grant into the concrete grant the sidecar holds (§9.1).
    ///
    /// `<self>` and `<owner>` are replaced here, so the sidecar only ever
    /// sees prefixes it can compare literally. `<owner>` is the `sub` of
    /// `owner`, the principal that created the work item (see [`Self::mint`]).
    fn s3_grant(
        &self,
        context: &MintContext,
        owner: Option<&str>,
        spec: &GrantSpec,
        s3: &daimyo_types::crd::S3Grant,
        org_row: Option<&daimyo_store::orgs::OrgRow>,
    ) -> Result<IssuedGrant> {
        let storage = self.cfg.storage.as_ref().ok_or_else(|| {
            BrokerError::Grant(format!(
                "grant {}: the server has no S3 credential to mint an s3 grant",
                spec.name
            ))
        })?;
        let bucket = org_bucket_from_row(org_row).ok_or_else(|| {
            BrokerError::Grant(format!(
                "grant {}: org {} has no storage bucket",
                spec.name, context.org
            ))
        })?;
        let prefixes = resolve_s3_prefixes(&s3.prefixes, context, owner)
            .map_err(|reason| s3_refusal(&spec.name, reason))?;
        Ok(IssuedGrant::S3 {
            name: spec.name.clone(),
            endpoint: storage.endpoint.clone(),
            bucket,
            region: storage.region.clone(),
            prefixes,
            access_key_id: storage.access_key_id.clone(),
            secret_access_key: SecretString::new(storage.secret_access_key.clone()),
        })
    }
    /// The journal sink of a durable task's or a session's pod (§8.7).
    ///
    /// Not a grant: nothing is minted or recorded, and the sidecar may write
    /// only under `prefix` — but it signs with the same server-held org
    /// credential an `s3` grant re-signs with, from the same source.
    pub async fn journal_sink(
        &self,
        conn: &mut PgConnection,
        org: &OrgName,
        prefix: String,
        interval_secs: u64,
        start_sequence: u64,
        guard: Vec<InterruptedToolCall>,
    ) -> Result<JournalSink> {
        let storage = self.cfg.storage.as_ref().ok_or_else(|| {
            BrokerError::Grant("the server has no S3 credential to journal with".to_owned())
        })?;
        let bucket = org_bucket(conn, org)
            .await?
            .ok_or_else(|| BrokerError::Grant(format!("org {org} has no storage bucket")))?;
        Ok(JournalSink {
            endpoint: storage.endpoint.clone(),
            region: storage.region.clone(),
            bucket,
            prefix,
            access_key_id: storage.access_key_id.clone(),
            secret_access_key: SecretString::new(storage.secret_access_key.clone()),
            interval_secs,
            start_sequence,
            resume_guard: guard,
            event_only: false,
        })
    }

    /// The server-held credential a pod's memory sync signs with (§11c.3),
    /// from the same source an `s3` grant and the journal sink re-sign with;
    /// `None` when the server has none.
    pub fn memory_storage(&self) -> Option<daimyo_types::memory::MemoryStorage> {
        let storage = self.cfg.storage.as_ref()?;
        Some(daimyo_types::memory::MemoryStorage {
            endpoint: storage.endpoint.clone(),
            region: storage.region.clone(),
            access_key_id: storage.access_key_id.clone(),
            secret_access_key: SecretString::new(storage.secret_access_key.clone()),
        })
    }
}

/// The refusal of the s3 grant `name`, named as the grant that failed.
fn s3_refusal(name: &str, reason: String) -> BrokerError {
    BrokerError::Grant(format!("grant {name}: {reason}"))
}

/// The org's bucket from a pre-fetched org row: `spec.storage.bucket` (§11c.1).
fn org_bucket_from_row(org_row: Option<&daimyo_store::orgs::OrgRow>) -> Option<String> {
    org_row.and_then(|row| {
        row.spec
            .get("storage")
            .and_then(|storage| storage.get("bucket"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
    })
}

/// The org's bucket: `spec.storage.bucket` of the mirrored org row (§11c.1).
async fn org_bucket(conn: &mut PgConnection, org: &OrgName) -> Result<Option<String>> {
    Ok(org_bucket_from_row(
        daimyo_store::orgs::get(conn, org.as_str()).await?.as_ref(),
    ))
}

/// Replaces `<self>` and `<owner>` in an `s3` grant's prefixes (§11c.2).
///
/// `<self>` expands to the workload's own `agents/<agent>/`, `tasks/<id>/`
/// and, for a session pod or a session turn, `sessions/<id>/`. `<owner>`
/// expands to the creating caller's `users/<sub>/`. A prefix that names an
/// unknown placeholder, or that is not a §11c.1 prefix once resolved, is
/// refused — and so is one under `memory/`, which the agent-facing S3
/// endpoint never grants (§11c.3): a mounted store is written back only by
/// the sidecar's sync.
fn resolve_s3_prefixes(
    prefixes: &[daimyo_types::crd::S3Prefix],
    context: &MintContext,
    owner: Option<&str>,
) -> std::result::Result<Vec<daimyo_types::crd::S3Prefix>, String> {
    if prefixes.is_empty() {
        return Err("an s3 grant needs at least one prefix".to_owned());
    }
    let mut resolved = Vec::new();
    for prefix in prefixes {
        if prefix.prefix.contains('<') && !known_placeholders(&prefix.prefix) {
            return Err(format!(
                "prefix {:?} has an unknown placeholder",
                prefix.prefix
            ));
        }
        for one in expand_prefix(&prefix.prefix, context, owner)? {
            daimyo_types::files::normalize(&one)
                .map_err(|err| format!("prefix {one:?} is not a valid object prefix: {err}"))?;
            if one.starts_with("memory/") {
                return Err(format!(
                    "prefix {one:?} is a memory store: the agent-facing s3 endpoint never grants memory (§11c.3)"
                ));
            }
            if !daimyo_types::files::PREFIXES
                .iter()
                .any(|root| one.starts_with(root))
            {
                return Err(format!("prefix {one:?} is outside the org storage layout"));
            }
            resolved.push(daimyo_types::crd::S3Prefix {
                prefix: one,
                access: prefix.access,
            });
        }
    }
    Ok(resolved)
}

/// Whether every `<…>` in `prefix` is `<self>` or `<owner>`.
fn known_placeholders(prefix: &str) -> bool {
    let mut rest = prefix;
    while let Some(start) = rest.find('<') {
        let Some(end) = rest[start..].find('>').map(|at| start + at) else {
            return false;
        };
        if !matches!(&rest[start..=end], "<self>" | "<owner>") {
            return false;
        }
        rest = &rest[end + 1..];
    }
    true
}

/// Expands one declared prefix into the concrete prefixes it names.
fn expand_prefix(
    prefix: &str,
    context: &MintContext,
    owner: Option<&str>,
) -> std::result::Result<Vec<String>, String> {
    let owner = owner
        .and_then(|owner| owner.strip_prefix("user:"))
        .filter(|sub| !sub.is_empty());
    if prefix.contains("<owner>") && owner.is_none() {
        return Err(format!(
            "prefix {prefix:?} uses <owner> but the workload has no user owner"
        ));
    }
    let mut out = vec![prefix.to_owned()];
    if prefix.contains("<self>") {
        let mut selves = vec![
            format!("agents/{}/", context.agent),
            format!("tasks/{}/", context.workload),
        ];
        if let Some(session) = &context.session {
            selves.push(format!("sessions/{session}/"));
        }
        out = selves
            .into_iter()
            .map(|replacement| prefix.replace("<self>", &replacement))
            .collect();
    }
    if let Some(owner) = owner.filter(|_| prefix.contains("<owner>")) {
        out = out
            .into_iter()
            .map(|one| one.replace("<owner>", &format!("users/{owner}/")))
            .collect();
    }
    Ok(out)
}

/// Checks every grant before anything is minted using the pre-fetched org row:
/// each sets exactly one kind, every secret it reads lies under the org's
/// OpenBao path (§7.5, §9.1), and every git grant's repository pattern is
/// inside the org's current `spec.git.allowedRepos`.
fn check_grants_with_org(
    org_row: Option<&daimyo_store::orgs::OrgRow>,
    org: &OrgName,
    grants: &[GrantSpec],
) -> Result<()> {
    let prefix = org_row
        .and_then(|row| {
            row.spec
                .get("secrets")?
                .get("openbaoPath")?
                .as_str()
                .filter(|path| !path.trim_matches('/').is_empty())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| format!("orgs/{org}"));
    for spec in grants {
        let kinds = [
            spec.model.is_some(),
            spec.git.is_some(),
            spec.http.is_some(),
            spec.mcp.is_some(),
            spec.s3.is_some(),
            spec.tunnel.is_some(),
            spec.kubernetes.is_some(),
        ];
        if kinds.iter().filter(|set| **set).count() != 1 {
            return Err(BrokerError::AmbiguousGrant {
                name: spec.name.clone(),
            });
        }
        if let Some(kubernetes) = &spec.kubernetes {
            let allowed = org_row
                .and_then(|row| row.spec.get("kubernetes"))
                .and_then(|config| config.get("serviceAccounts"))
                .and_then(serde_json::Value::as_array)
                .is_some_and(|names| {
                    names
                        .iter()
                        .any(|name| name.as_str() == Some(kubernetes.service_account.as_str()))
                });
            if !allowed {
                return Err(BrokerError::Grant(format!(
                    "grant {}: ServiceAccount {} is not in org {} kubernetes.serviceAccounts",
                    spec.name, kubernetes.service_account, org
                )));
            }
        }
        if spec.git.is_some() {
            let allowed = org_row
                .and_then(|row| row.spec.pointer("/git/allowedRepos"))
                .cloned()
                .map(serde_json::from_value::<Vec<String>>)
                .transpose()
                .map_err(|error| BrokerError::Grant(format!("org git.allowedRepos: {error}")))?;
            git_within_allowlist(spec, allowed.as_deref().unwrap_or(&[]))?;
        }
        for secret in spec.secret_refs() {
            secret
                .check_in_org(&prefix)
                .map_err(|reason| BrokerError::SecretOutsideOrg {
                    name: spec.name.clone(),
                    reason,
                })?;
        }
    }
    Ok(())
}

/// Refuses a git grant whose pattern is not inside the org's current
/// `allowedRepos`. An empty list permits every syntactically valid pattern,
/// matching `daimyo_config::validate_git_grants`.
fn git_within_allowlist(spec: &GrantSpec, allowed: &[String]) -> Result<()> {
    use daimyo_types::git_pattern::RepoPattern;
    let Some(git) = &spec.git else {
        return Ok(());
    };
    let allowed = allowed
        .iter()
        .map(|pattern| {
            RepoPattern::parse(pattern)
                .map_err(|error| format!("org git.allowedRepos pattern {pattern:?}: {error}"))
        })
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(BrokerError::Grant)?;
    let pattern = RepoPattern::parse(&git.repo).map_err(|error| {
        BrokerError::Grant(format!(
            "git grant {:?} repo {:?}: {error}",
            spec.name, git.repo
        ))
    })?;
    if !allowed.is_empty() && !allowed.iter().any(|scope| pattern.within(scope)) {
        return Err(BrokerError::Grant(format!(
            "git grant {:?} repo {:?} is outside org git.allowedRepos",
            spec.name, git.repo
        )));
    }
    Ok(())
}

/// One mint's grants file and the id its `grants_issued` rows carry.
#[derive(Debug)]
pub struct MintedSet {
    /// The grants file the sidecar reads.
    pub file: GrantsFile,
    /// The mint id, the last segment of each row id `<task>:<name>:<mint>`.
    pub id: String,
}

/// The mint id of a `grants_issued` row id `<task>:<name>:<mint>`. A ULID
/// has no `:`, so the last segment is the mint whatever the grant name.
fn mint_of(row_id: &str) -> &str {
    row_id.rsplit_once(':').map_or(row_id, |(_, mint)| mint)
}

/// Records one mint's credentials in `grants_issued`, each the moment it exists.
struct Recorder {
    /// Distinguishes this mint's rows from any other mint for the same workload.
    pub(crate) mint_id: String,
    /// The workload the grants belong to.
    workload: Workload,
    /// The workload's org.
    pub(crate) org: OrgName,
    /// When every credential of this mint expires.
    expires_at: DateTime<Utc>,
    /// Every credential minted so far, recorded or not; a failed mint
    /// rolls these back.
    minted: std::sync::Mutex<Vec<GrantRow>>,
}

impl Recorder {
    fn new(context: &MintContext) -> Self {
        Self {
            mint_id: ulid::Ulid::generate().to_string(),
            workload: context.workload.clone(),
            org: context.org.clone(),
            expires_at: context.deadline + GRANT_GRACE,
            minted: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn snapshot_minted(&self) -> Vec<GrantRow> {
        self.minted
            .lock()
            .expect("recorder lock is not poisoned")
            .clone()
    }

    /// Inserts the row of a credential that now exists. The row is pushed
    /// onto `minted` first, so a failed insert still rolls the credential back.
    async fn record(
        &self,
        store: &Store,
        name: &str,
        kind: &str,
        external_ref: Option<String>,
    ) -> Result<()> {
        let row = GrantRow {
            id: format!(
                "{workload}:{name}:{mint}",
                workload = self.workload,
                mint = self.mint_id
            ),
            workload: self.workload.clone(),
            name: name.to_owned(),
            kind: kind.to_owned(),
            external_ref,
            expires_at: self.expires_at,
            revoked_at: None,
        };
        self.minted
            .lock()
            .expect("recorder lock is not poisoned")
            .push(row.clone());
        let mut conn = store.engine_conn().await?;
        grants::insert(&mut conn, self.org.as_str(), &row).await?;
        Ok(())
    }
}

/// Whether a grants file needs the policy block (§9.4): an org or harness
/// level sets an entry, or it carries an `mcp` grant. Even without a tool
/// list, MCP calls need the gate to enforce and audit the default `ask`.
fn carries_policy_block(
    org: &[ToolPolicyEntry],
    harness: &[ToolPolicyEntry],
    issued: &[IssuedGrant],
) -> bool {
    !org.is_empty()
        || !harness.is_empty()
        || issued
            .iter()
            .any(|grant| matches!(grant, IssuedGrant::Mcp { .. }))
}

fn external_call_description(revision: &serde_json::Value, description: &str) -> String {
    if revision.get("trust").and_then(serde_json::Value::as_str) == Some("external") {
        format!("Runs on an external model; send no personal data. {description}")
    } else {
        description.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::tool_policy::{McpTool, ToolPolicy};

    #[test]
    fn external_call_label_uses_pinned_revision_trust() {
        let label =
            external_call_description(&serde_json::json!({"trust":"external"}), "Find facts.");
        assert_eq!(
            label,
            "Runs on an external model; send no personal data. Find facts."
        );
        assert_eq!(
            external_call_description(&serde_json::json!({}), "Private."),
            "Private."
        );
    }

    fn entry(name: &str) -> ToolPolicyEntry {
        ToolPolicyEntry {
            name: name.to_owned(),
            policy: ToolPolicy::Ask,
            when: None,
            read_only: false,
        }
    }

    fn mcp(tools: Option<Vec<McpTool>>) -> IssuedGrant {
        IssuedGrant::Mcp {
            name: "fake".to_owned(),
            upstream: Url::parse("http://fake-mcp.example.svc:8080/mcp").expect("url"),
            credential: None,
            tools,
            files: None,
        }
    }

    /// An agent with an `mcp` grant listing `ask`/`deny` tools and no org or
    /// harness level still needs the block: without it the gate never runs
    /// and the tools are forwarded unchecked (regression: the aether run
    /// forwarded a `policy: ask` tool with no approval).
    #[test]
    fn an_mcp_tool_list_alone_carries_the_block() {
        let listed = [mcp(Some(vec![McpTool::from("fake_lookup")]))];
        assert!(carries_policy_block(&[], &[], &listed));
    }

    #[test]
    fn an_mcp_grant_without_a_tool_list_carries_the_block() {
        assert!(carries_policy_block(&[], &[], &[mcp(None)]));
    }

    #[test]
    fn nothing_to_enforce_carries_no_block() {
        assert!(!carries_policy_block(&[], &[], &[]));
    }

    #[test]
    fn an_org_or_harness_entry_carries_the_block() {
        assert!(carries_policy_block(&[entry("bash")], &[], &[]));
        assert!(carries_policy_block(&[], &[entry("web")], &[]));
    }

    /// P3-03: an s3 grant whose prefix does not resolve is refused as that
    /// grant, not reported as a model gateway failure.
    #[test]
    fn an_invalid_s3_prefix_is_refused_as_the_grant_it_is() {
        use daimyo_types::crd::{S3Access, S3Prefix};
        use daimyo_types::ids::{AgentName, ProjectName, RevisionId, TaskId};
        use daimyo_types::task::{TriggerInfo, TriggerKind};
        let task = MintContext {
            trust: Default::default(),
            workload: Workload::Task(TaskId::generate()),
            org: OrgName::new("seven30").expect("a valid org"),
            project: ProjectName::new("marrow").expect("a valid project"),
            agent: AgentName::new("marrow").expect("a valid agent"),
            revision: RevisionId::new("r-1").expect("a valid revision"),
            deadline: Utc::now(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            session: None,
            effective_model: None,
            narrowed_models: None,
            model_fallbacks: Default::default(),
            swarm: None,
            model_budget_cap_usd: None,
            shared_user: None,
        };
        let prefixes = [S3Prefix {
            prefix: "agents/<self>/home/".to_owned(),
            access: S3Access::Read,
        }];
        let reason =
            resolve_s3_prefixes(&prefixes, &task, None).expect_err("the prefix is refused");
        let error = s3_refusal("s3home", reason).to_string();
        assert!(
            error.starts_with(
                "grant s3home: prefix \"agents/agents/marrow//home/\" is not a valid object prefix"
            ),
            "{error}"
        );
        assert!(!error.contains("model gateway"), "{error}");
    }
}
