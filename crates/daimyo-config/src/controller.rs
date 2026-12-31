//! The config controller: mirror CRDs, compile revisions, publish status (§6.1–6.2).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration as StdDuration;

use futures::{FutureExt, Stream, StreamExt};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::api::{Api, ListParams, Patch, PatchParams};
use kube::runtime::watcher::{self, Event};
use kube::{Resource, ResourceExt};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use sqlx::PgConnection;

use daimyo_store::mirror::{MirroredKind, Origin};
use daimyo_store::{LockKey, Store};
use daimyo_types::crd::{
    Agent, AgentSpec, Condition, ConfigBundle, ConfigBundleSpec, EndpointSpec, HarnessKind, Org,
    Policy, Project, RevisionRef, SandboxClass, Status, Workflow, config_namespace,
};
use daimyo_types::git_route::{RunnerGitSupport, restriction_names};
use daimyo_types::ids::{AgentName, OrgName, RevisionId};

use crate::compile::{self, KubeConfigMapSchemas, SchemaResolver, compile_revision};
use crate::harness::HarnessImages;
use crate::platform;
use crate::watched::{Invalid, Watched};

/// What [`reconcile_agent`] did with one agent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReconcileOutcome {
    /// The compiled hash matches a stored revision, so none was created.
    Unchanged {
        /// The revision that already had this hash.
        revision: RevisionId,
    },
    /// A new revision row was inserted.
    Compiled {
        /// The new revision id, `r-<n>`.
        revision: RevisionId,
        /// Whether validation passed.
        ready: bool,
    },
    /// The store already holds a newer generation of the agent than the one
    /// passed, so nothing was compiled and the stored spec was left alone.
    Superseded,
    /// The name belongs to a built-in platform agent (§11.5), so the `Agent`
    /// is not mirrored; its conditions say why.
    Reserved,
}

impl ReconcileOutcome {
    /// The revision the reconciled spec compiled to, unless superseded.
    pub fn revision(&self) -> Option<&RevisionId> {
        match self {
            Self::Unchanged { revision } | Self::Compiled { revision, .. } => Some(revision),
            Self::Superseded | Self::Reserved => None,
        }
    }
}

/// The label naming the install whose controller reconciles a CR (§18).
///
/// Every install watches only CRs whose label equals its
/// [`ControllerConfig::instance`], so several installs share one cluster's
/// cluster-scoped CRDs without mirroring each other's resources.
pub const INSTANCE_LABEL: &str = "daimyo.shdr.ch/instance";

/// The finalizer the controller holds on every served `Org` (§6.1): an `Org`
/// deletion waits until the operator confirms it with
/// [`CONFIRM_DELETE_ANNOTATION`].
pub const ORG_FINALIZER: &str = "daimyo.shdr.ch/org";

/// The annotation an operator sets to the org's own name before deleting the
/// `Org` (§6.1). Without it the delete stays `Terminating` with `DeleteBlocked`
/// and the org keeps serving.
pub const CONFIRM_DELETE_ANNOTATION: &str = "daimyo.shdr.ch/confirm-delete";

/// The controller instance when the server config names none.
pub const DEFAULT_INSTANCE: &str = "daimyo";

/// Best-effort hook notified when an `Org` CR is deleted from the cluster, so
/// external subsystems (such as Delphi search collections) can clean up
/// org-scoped state.
#[async_trait::async_trait]
pub trait OrgCleanupHook: Send + Sync + std::fmt::Debug {
    /// Called after the deleted `Org` row has been removed from the store.
    async fn on_org_deleted(&self, org: &str);
}

/// The controller's gating behavior (M5, F3), built-in harness images (§6.3)
/// and install scoping (§18).
#[derive(Clone, Debug)]
pub struct ControllerConfig {
    /// Optional task-network policy management.
    pub egress: Option<crate::egress::Config>,
    /// When true (the default), a revision is `Ready` only if a passing
    /// attestation exists for its image digest and contract; otherwise it
    /// carries `Ready=False` with reason `AttestationMissing`. Revisions on
    /// the server's own harness images are not gated; one on an agent's
    /// `harness.image` is.
    pub require_attestations: bool,
    /// How often the controller re-evaluates revisions against newly arrived
    /// attestations, so revisions compiled before their attestation landed
    /// still become `Ready` without a spec change.
    pub attestation_recheck_interval: std::time::Duration,
    /// The built-in harness image per kind, pinned to a digest, that harness
    /// agents compile onto when they pin no `harness.image` (§6.3).
    pub harness_images: HarnessImages,
    /// This install's instance: only CRs labelled [`INSTANCE_LABEL`] with
    /// this value are reconciled (§18). Must be a Kubernetes label value.
    pub instance: String,
    /// Object stores used to read storage-backed `ConfigBundle` versions from
    /// each org's S3 bucket. `None` in tests that only use inline bundles.
    pub object_stores: Option<Arc<daimyo_archive::ObjectStores>>,
    /// Best-effort external cleanup invoked when an `Org` CR is deleted.
    pub org_cleanup: Option<Arc<dyn OrgCleanupHook>>,
    /// What the molecule runner pool enforces on Git writes: a molecule agent
    /// whose grants set a restriction no runner reports is not `Ready`.
    pub molecule_git: Arc<dyn MoleculeGitSupport>,
    /// How often agents with restricted Git write grants are reconciled
    /// again, so `Ready` follows the runners without a spec change.
    pub molecule_git_recheck_interval: std::time::Duration,
}

/// The molecule runner pool's support report.
#[async_trait::async_trait]
pub trait MoleculeGitSupport: Send + Sync + std::fmt::Debug {
    /// What each live runner reports it enforces.
    async fn git_support(&self) -> RunnerGitSupport;
}

/// An install without a molecule runner pool enforces nothing there.
#[derive(Debug)]
pub struct NoMoleculeRunners;

#[async_trait::async_trait]
impl MoleculeGitSupport for NoMoleculeRunners {
    async fn git_support(&self) -> RunnerGitSupport {
        RunnerGitSupport::default()
    }
}

impl Default for ControllerConfig {
    /// Attestations required; recheck every five minutes; no harness images;
    /// instance [`DEFAULT_INSTANCE`].
    fn default() -> Self {
        Self {
            egress: None,
            require_attestations: true,
            attestation_recheck_interval: std::time::Duration::from_secs(300),
            harness_images: HarnessImages::new(),
            instance: DEFAULT_INSTANCE.to_owned(),
            object_stores: None,
            org_cleanup: None,
            molecule_git: Arc::new(NoMoleculeRunners),
            molecule_git_recheck_interval: std::time::Duration::from_secs(30),
        }
    }
}

/// Failures of the controller loop and of [`reconcile_agent`].
#[derive(Debug, thiserror::Error)]
pub enum ControllerError {
    /// The store rejected a query.
    #[error(transparent)]
    Store(#[from] daimyo_store::StoreError),
    /// The Kubernetes API rejected a call.
    #[error("kubernetes api: {0}")]
    Kube(#[from] kube::Error),
    /// A resource name or namespace is not a Daimyo identifier.
    #[error("invalid {entity} {value:?}: {source}")]
    InvalidId {
        /// What was being parsed.
        entity: &'static str,
        /// The offending value.
        value: String,
        /// Why it was rejected.
        source: daimyo_types::ids::IdError,
    },
    /// The configured instance is not a Kubernetes label value (§18).
    #[error(
        "invalid controller instance {0:?}: want 1-63 characters of [A-Za-z0-9-_.], alphanumeric at both ends"
    )]
    InvalidInstance(String),
    /// A built-in platform agent (the runner or the dreamer) cannot run from
    /// the server's configured image (§11.5, §11c.3).
    #[error("the built-in platform agent is not ready: {0}")]
    PlatformNotReady(String),
    /// A storage-backed `ConfigBundle` version could not be fetched or verified.
    #[error("bundle storage: {0}")]
    BundleStorage(String),
}

/// Mirrors one agent and compiles a revision when its content changed.
///
/// `bundle` is the `ConfigBundle` the agent pins; pass it so a version bump is
/// visible here. A content hash equal to a stored revision creates nothing.
/// The returned conditions are what the caller writes back onto the `Agent`
/// (`Ready` and `Compiled`). When the store already holds a newer generation
/// than `generation`, nothing is written or compiled and the outcome is
/// [`ReconcileOutcome::Superseded`] with no conditions: the reconcile of the
/// newer generation owns the result. An agent that is otherwise ready but
/// whose grants its runtime cannot enforce reports `Ready=False` here; the
/// stored revision keeps its own gate, and admission refuses the launch.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_agent(
    store: &Store,
    schemas: &dyn SchemaResolver,
    org: &OrgName,
    agent_name: &AgentName,
    generation: i64,
    agent: &AgentSpec,
    bundle: Option<&ConfigBundleSpec>,
    config: &ControllerConfig,
) -> Result<(ReconcileOutcome, Vec<Condition>), ControllerError> {
    if platform::is_platform_agent(agent_name.as_str()) {
        let message = format!(
            "{agent_name} is the name of a built-in platform agent (spec §11.5); choose another name"
        );
        return Ok((
            ReconcileOutcome::Reserved,
            vec![
                Condition::new(
                    "Compiled",
                    "False",
                    compile::ConditionReason::ReservedAgentName.as_str(),
                    message.clone(),
                ),
                compile::not_ready(compile::ConditionReason::ReservedAgentName, message),
            ],
        ));
    }
    let (outcome, mut conditions) = mirror_agent(
        store,
        schemas,
        org,
        agent_name,
        generation,
        agent,
        bundle,
        config,
        Origin::Crd,
    )
    .await?;
    if restricts_git_writes(agent)
        && let Some(revision) = outcome.revision()
        && let Some(gap) = unenforced_git(store, org, agent_name, revision, config).await?
    {
        for condition in &mut conditions {
            if condition.r#type == "Ready" && condition.status == "True" {
                *condition = gap.clone();
            }
        }
    }
    Ok((outcome, conditions))
}

fn restricts_git_writes(agent: &AgentSpec) -> bool {
    daimyo_types::grant_scope::has_scoped_git_write_spec(&agent.grants)
}

/// The `Ready=False` condition of a molecule revision whose Git write grants
/// set a restriction no live runner reports.
async fn unenforced_git(
    store: &Store,
    org: &OrgName,
    agent_name: &AgentName,
    revision: &RevisionId,
    config: &ControllerConfig,
) -> Result<Option<Condition>, ControllerError> {
    let mut tx = store.engine_tx().await?;
    let row = daimyo_store::revisions::get(
        &mut tx,
        org.as_str(),
        agent_name.as_str(),
        revision.as_str(),
    )
    .await?;
    drop(tx);
    let Some(compiled) =
        row.and_then(|row| serde_json::from_value::<compile::CompiledRevision>(row.compiled).ok())
    else {
        return Ok(None);
    };
    if !compiled.harness.is_some_and(|kind| kind.is_molecule()) {
        return Ok(None);
    }
    let required = daimyo_types::grant_scope::git_restrictions_spec(&compiled.grants);
    let missing = config.molecule_git.git_support().await.missing(&required);
    Ok((!missing.is_empty()).then(|| {
        Condition::new(
            "Ready",
            "False",
            compile::reason::GIT_RESTRICTION_UNSUPPORTED,
            format!(
                "no molecule runner enforces the git write restriction(s): {}",
                restriction_names(&missing)
            ),
        )
    }))
}

/// Mirrors and compiles one agent: what [`reconcile_agent`] does for an
/// `Agent` object, and what [`ensure_runner`] and [`ensure_dreamer`] do for
/// the built-in agents.
#[allow(clippy::too_many_arguments)]
async fn mirror_agent(
    store: &Store,
    schemas: &dyn SchemaResolver,
    org: &OrgName,
    agent_name: &AgentName,
    generation: i64,
    agent: &AgentSpec,
    bundle: Option<&ConfigBundleSpec>,
    config: &ControllerConfig,
    origin: Origin,
) -> Result<(ReconcileOutcome, Vec<Condition>), ControllerError> {
    let mut tx = store.engine_tx().await?;
    let written = daimyo_store::agents::upsert(
        &mut tx,
        org.as_str(),
        agent.project.as_str(),
        agent_name.as_str(),
        &serde_json::to_value(agent).expect("agent spec is JSON"),
        generation,
        origin,
    )
    .await?;
    if !written {
        // A newer generation is stored; its own reconcile compiles it. When
        // the row was written, its lock is held until commit, so a concurrent
        // reconcile of a newer generation waits and then compiles after us.
        return Ok((ReconcileOutcome::Superseded, Vec::new()));
    }

    daimyo_store::schedules::replace_owner(
        &mut tx,
        org.as_str(),
        daimyo_store::schedules::KIND_AGENT,
        agent_name.as_str(),
        agent.project.as_str(),
        &crate::schedules::entries(&agent.schedules, chrono::Utc::now()),
    )
    .await?;
    for sched in &agent.schedules {
        let sess_json = sched
            .session
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .ok()
            .flatten();
        let swarm_json = sched
            .swarm
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .ok()
            .flatten();
        let pol_json = sched
            .policy
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .ok()
            .flatten();
        // Always write all three columns (including NULLs) so removing a target
        // or policy in Git immediately clears the mirrored row (H22).
        daimyo_store::schedules::set_extra_targets(
            &mut tx,
            org.as_str(),
            daimyo_store::schedules::KIND_AGENT,
            agent_name.as_str(),
            &sched.name,
            sess_json.as_ref(),
            swarm_json.as_ref(),
            pol_json.as_ref(),
        )
        .await?;
    }
    sync_agent_spec_triggers(&mut tx, org, agent_name.as_str(), agent).await?;
    if let (Some(bundle), Some(config_ref)) = (bundle, &agent.config) {
        mirror_versions(
            &mut tx,
            org.as_str(),
            &config_ref.bundle,
            bundle,
            config.object_stores.as_deref(),
        )
        .await?;
    }
    let contents = bundle_contents(&mut tx, org.as_str(), agent, bundle).await?;

    let org_row = daimyo_store::orgs::get(&mut tx, org.as_str()).await?;
    let external_hosts = org_row
        .as_ref()
        .and_then(|row| row.spec.pointer("/externalAgents/allowedHosts"))
        .map(|value| serde_json::from_value::<Vec<String>>(value.clone()))
        .transpose();
    let compiled = match external_hosts {
        Ok(hosts) => {
            compile_revision(
                agent,
                contents.as_ref(),
                schemas,
                &config.harness_images,
                hosts.as_deref().unwrap_or(&[]),
            )
            .await
        }
        Err(error) => Err(vec![compile::not_ready(
            compile::ConditionReason::ExternalAgentGrantDenied,
            format!("org externalAgents.allowedHosts: {error}"),
        )]),
    };
    let mut spec_failures = crate::cel::validate_agent_cel(agent);
    spec_failures.extend(crate::schedules::conditions(&agent.schedules, true));
    spec_failures.extend(memory_mount_conditions(&mut tx, org, agent).await?);
    // Grant secrets stay inside the org's OpenBao path (§7.5); the broker
    // refuses the same paths again at mint.
    let openbao_path = daimyo_store::orgs::openbao_path(&mut tx, org.as_str()).await?;
    spec_failures.extend(compile::validate_grant_secrets(agent, &openbao_path));
    let allowed_repos = org_row
        .as_ref()
        .and_then(|row| row.spec.pointer("/git/allowedRepos"))
        .map(|value| serde_json::from_value::<Vec<String>>(value.clone()))
        .transpose();
    let git_validation = match allowed_repos {
        Ok(allowed) => {
            compile::validate_git_grants(&agent.grants, allowed.as_deref().unwrap_or(&[]))
        }
        Err(error) => Err(format!("org git.allowedRepos: {error}")),
    };
    if let Err(message) = git_validation {
        spec_failures.push(compile::not_ready(
            compile::ConditionReason::GitGrantInvalid,
            message,
        ));
    }
    let service_accounts = org_row
        .as_ref()
        .and_then(|row| row.spec.pointer("/kubernetes/serviceAccounts"))
        .map(|value| serde_json::from_value::<Vec<String>>(value.clone()))
        .transpose();
    let kubernetes_validation = match service_accounts {
        Ok(allowed) => {
            compile::validate_kubernetes_grants(&agent.grants, allowed.as_deref().unwrap_or(&[]))
        }
        Err(error) => Err(format!("org kubernetes.serviceAccounts: {error}")),
    };
    if let Err(message) = kubernetes_validation {
        spec_failures.push(compile::not_ready(
            compile::ConditionReason::KubernetesGrantInvalid,
            message,
        ));
    }
    if let Err(message) = compile::validate_grant_names(&agent.grants) {
        spec_failures.push(compile::not_ready(
            compile::ConditionReason::GrantNameReserved,
            message,
        ));
    }
    let compiled = match compiled {
        Ok(revision) if spec_failures.is_empty() => Ok(revision),
        Ok(_) => Err(spec_failures),
        Err(mut failed) => {
            failed.extend(spec_failures);
            Err(failed)
        }
    };
    let (ready, document, conditions) = match &compiled {
        Ok(revision) => {
            // Compilation passed; the attestation gate (M5, F3) still holds
            // the revision out of `Ready` until a passing attestation for its
            // image digest and contract arrives. The stored document is the
            // full compiled revision, so a later attestation flips the row
            // ready without recompiling. A revision on the server's own
            // harness image (§6.3) or the built-in runner (§11.5) is not
            // gated; one on an agent's `harness.image` is, like an image
            // agent.
            let digest = image_digest(&revision.image);
            let attested = (revision.harness.is_some() && !revision.harness_image_custom)
                || platform::is_platform_agent(agent_name.as_str())
                || match digest.as_deref() {
                    Some(digest) => {
                        daimyo_store::attestations::has_passing(
                            &mut tx,
                            org.as_str(),
                            digest,
                            &revision.contract,
                        )
                        .await?
                    }
                    None => false,
                };
            if config.require_attestations && !attested {
                (
                    false,
                    serde_json::to_value(revision).expect("compiled revision is JSON"),
                    vec![
                        Condition::new(
                            "Compiled",
                            "True",
                            compile::reason::VALID,
                            "revision compiled",
                        ),
                        attestation_gap(
                            &mut tx,
                            org.as_str(),
                            digest.as_deref(),
                            &revision.contract,
                        )
                        .await?,
                    ],
                )
            } else {
                (
                    true,
                    serde_json::to_value(revision).expect("compiled revision is JSON"),
                    vec![
                        Condition::new(
                            "Compiled",
                            "True",
                            compile::reason::VALID,
                            "revision compiled",
                        ),
                        Condition::new(
                            "Ready",
                            "True",
                            compile::reason::VALID,
                            "revision is ready",
                        ),
                    ],
                )
            }
        }
        Err(failed) => {
            let mut bare = serde_json::json!({
                "image": agent.image,
                "contract": agent.contract,
                "operations": agent.operations,
                "config": agent.config,
                "contents": contents,
                "reasons": failed.iter().map(|condition| &condition.reason).collect::<Vec<_>>(),
            });
            if let Some(harness) = &agent.harness {
                bare["harness"] = serde_json::to_value(harness).expect("harness spec is JSON");
            }
            let hash = compile::content_hash(&bare);
            let mut document = bare;
            if let Value::Object(map) = &mut document {
                map.insert("contentHash".to_owned(), Value::String(hash));
            }
            let mut conditions = vec![Condition::new(
                "Compiled",
                "False",
                failed
                    .first()
                    .map(|condition| condition.reason.clone())
                    .unwrap_or_else(|| compile::reason::SCHEMA_INVALID.to_owned()),
                "revision failed validation",
            )];
            conditions.extend(failed.iter().cloned());
            (false, document, conditions)
        }
    };
    let hash = document
        .get("contentHash")
        .and_then(Value::as_str)
        .expect("compiled document carries contentHash")
        .to_owned();
    let existing =
        daimyo_store::revisions::status_by_hash(&mut tx, org.as_str(), agent_name.as_str(), &hash)
            .await?;
    let outcome = match existing {
        Some((existing, was_ready, previous)) => {
            // An attestation can change readiness without changing the content.
            let id = parse_revision(existing)?;
            let fresh = serde_json::to_value(&conditions).expect("conditions are JSON");
            if was_ready != ready || previous != fresh {
                daimyo_store::revisions::set_ready(
                    &mut tx,
                    org.as_str(),
                    agent_name.as_str(),
                    id.as_str(),
                    ready,
                    &fresh,
                )
                .await?;
            }
            ReconcileOutcome::Unchanged { revision: id }
        }
        None => {
            let id = alloc_revision(&mut tx, org.as_str(), agent_name.as_str()).await?;
            daimyo_store::revisions::insert(
                &mut tx,
                org.as_str(),
                agent_name.as_str(),
                id.as_str(),
                &hash,
                &document,
            )
            .await?;
            daimyo_store::revisions::set_ready(
                &mut tx,
                org.as_str(),
                agent_name.as_str(),
                id.as_str(),
                ready,
                &serde_json::to_value(&conditions).expect("conditions are JSON"),
            )
            .await?;
            ReconcileOutcome::Compiled {
                revision: id,
                ready,
            }
        }
    };
    // `revision: latest` follows the spec's own revision, which a revert to
    // earlier content dedups to an older id than the newest one (§6.2).
    if let Some(current) = outcome.revision() {
        daimyo_store::agents::set_current_revision(
            &mut tx,
            org.as_str(),
            agent_name.as_str(),
            current.as_str(),
        )
        .await?;
    }
    upsert_endpoints(&mut tx, org.as_str(), agent_name.as_str(), &agent.endpoints).await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    Ok((outcome, conditions))
}

/// The memory mounts that name a store another project owns (§11c.3).
///
/// A store is project-scoped: the first agent that mounts a name creates it in
/// that agent's project, so a later agent in another project may not attach
/// it. Such a mount is `Ready=False` with reason `MemoryMountInvalid`.
async fn memory_mount_conditions(
    conn: &mut PgConnection,
    org: &OrgName,
    agent: &AgentSpec,
) -> Result<Vec<Condition>, ControllerError> {
    let mut failures = Vec::new();
    for mount in &agent.memory {
        // A name that is no valid store is `MemoryStoreInvalid`, reported by compile.
        let Ok(name) = daimyo_types::memory::validate_store(&mount.store) else {
            continue;
        };
        let Some(row) = daimyo_store::memory::get_store(conn, org.as_str(), &name).await? else {
            continue;
        };
        if row.project != agent.project.as_str() {
            failures.push(compile::not_ready(
                compile::ConditionReason::MemoryMountInvalid,
                format!(
                    "memory store {name} belongs to project {}; an agent in {} may mount only its own project's stores (§11c.3)",
                    row.project, agent.project
                ),
            ));
        }
    }
    Ok(failures)
}

/// Mirrors the built-in runner onto `image` in `org` (§11.5).
///
/// The engine calls this before it admits a runner task, so the org's
/// platform row always runs the server's configured image: a new image
/// reaches every org on its next script run. The runner has no attestation
/// gate, since the server owns its image. An image that does not compile
/// (not pinned to a digest) is [`ControllerError::PlatformNotReady`].
pub async fn ensure_runner(
    store: &Store,
    org: &OrgName,
    image: &str,
    deadline: std::time::Duration,
) -> Result<(), ControllerError> {
    let name =
        AgentName::new(platform::RUNNER_AGENT).expect("the runner name is a valid agent name");
    let generation = platform_generation(store, org, &name).await?;
    let (outcome, conditions) = mirror_agent(
        store,
        &compile::InMemorySchemas::new(),
        org,
        &name,
        generation,
        &platform::runner_spec(image, deadline),
        None,
        &ControllerConfig::default(),
        Origin::Platform,
    )
    .await?;
    platform_ready(outcome, &conditions)
}

/// Mirrors the built-in dreamer for `org` (§11c.3).
///
/// The engine calls this before it admits a dreamer task. The dreamer is a
/// claude-code harness agent on the server's own claude-code `image` (pinned
/// by digest), running `model` under a model grant capped at `budget_usd`.
/// Like the runner it has no attestation gate, and its name is reserved.
pub async fn ensure_dreamer(
    store: &Store,
    org: &OrgName,
    image: &str,
    model: &str,
    budget_usd: f64,
) -> Result<(), ControllerError> {
    ensure_memory_agent(
        store,
        org,
        image,
        platform::DREAMER_AGENT,
        &platform::dreamer_spec(model, budget_usd),
    )
    .await
}

/// Mirrors the built-in checker for `org` (§11c.3), as [`ensure_dreamer`]
/// does the dreamer: the same image, model and budget.
pub async fn ensure_checker(
    store: &Store,
    org: &OrgName,
    image: &str,
    model: &str,
    budget_usd: f64,
) -> Result<(), ControllerError> {
    ensure_memory_agent(
        store,
        org,
        image,
        platform::CHECKER_AGENT,
        &platform::checker_spec(model, budget_usd),
    )
    .await
}

/// Mirrors the built-in observer for `org` (§11c.3), on the memory agents'
/// image with its own model and budget.
pub async fn ensure_observer(
    store: &Store,
    org: &OrgName,
    image: &str,
    model: &str,
    budget_usd: f64,
) -> Result<(), ControllerError> {
    ensure_memory_agent(
        store,
        org,
        image,
        platform::OBSERVER_AGENT,
        &platform::observer_spec(model, budget_usd),
    )
    .await
}

/// Mirrors one of the built-in memory agents for `org` on `image`.
async fn ensure_memory_agent(
    store: &Store,
    org: &OrgName,
    image: &str,
    name: &str,
    spec: &AgentSpec,
) -> Result<(), ControllerError> {
    let name = AgentName::new(name).expect("a platform agent name is a valid agent name");
    let generation = platform_generation(store, org, &name).await?;
    let config = ControllerConfig {
        harness_images: HarnessImages::from([(HarnessKind::ClaudeCode, image.to_owned())]),
        ..ControllerConfig::default()
    };
    let (outcome, conditions) = mirror_agent(
        store,
        &compile::InMemorySchemas::new(),
        org,
        &name,
        generation,
        spec,
        None,
        &config,
        Origin::Platform,
    )
    .await?;
    platform_ready(outcome, &conditions)
}

/// The generation a platform row is rewritten at: the one it already has.
/// No `Agent` object owns the row, so nothing else moves that generation.
async fn platform_generation(
    store: &Store,
    org: &OrgName,
    name: &AgentName,
) -> Result<i64, ControllerError> {
    let mut tx = store.engine_tx().await?;
    let generation = daimyo_store::agents::get(&mut tx, org.as_str(), name.as_str())
        .await?
        .map_or(1, |row| row.generation);
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    Ok(generation)
}

/// Whether a platform agent's mirror is ready, and if not, why.
fn platform_ready(
    outcome: ReconcileOutcome,
    conditions: &[Condition],
) -> Result<(), ControllerError> {
    if outcome == ReconcileOutcome::Superseded {
        return Err(ControllerError::PlatformNotReady(
            "a newer generation of the built-in agent is stored".to_owned(),
        ));
    }
    let failed: Vec<String> = conditions
        .iter()
        .filter(|condition| condition.r#type == "Ready" && condition.status == "False")
        .map(|condition| condition.message.clone())
        .collect();
    if failed.is_empty() {
        Ok(())
    } else {
        Err(ControllerError::PlatformNotReady(failed.join("; ")))
    }
}

/// The `sha256:<hex>` digest of an image reference, when it is pinned.
///
/// Compiled revisions always carry a digest (§6.2), so `None` only means the
/// document did not come from a successful compile.
pub fn image_digest(image: &str) -> Option<String> {
    let (_, hex) = image.rsplit_once("@sha256:")?;
    (hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| format!("sha256:{hex}"))
}

/// The `Ready=False` condition of a revision with no passing, unrevoked
/// attestation for its image digest and contract (M5, F3, I-D3):
/// `AttestationRevoked` when a passing attestation for them was revoked,
/// else `AttestationMissing`.
async fn attestation_gap(
    conn: &mut PgConnection,
    org: &str,
    digest: Option<&str>,
    contract: &str,
) -> Result<Condition, ControllerError> {
    let shown = digest.unwrap_or("unknown");
    let revoked = match digest {
        Some(digest) => {
            daimyo_store::attestations::has_revoked_passing(conn, org, digest, contract).await?
        }
        None => false,
    };
    Ok(if revoked {
        Condition::new(
            "Ready",
            "False",
            compile::reason::ATTESTATION_REVOKED,
            format!(
                "the passing attestation for image digest {shown} and contract {contract} was revoked"
            ),
        )
    } else {
        Condition::new(
            "Ready",
            "False",
            compile::reason::ATTESTATION_MISSING,
            format!("no passing attestation for image digest {shown} and contract {contract}"),
        )
    })
}

/// Re-evaluates the attestation gate for one agent's revisions (M5, F3).
///
/// Revisions that compiled before their attestation arrived carry
/// `Ready=False` with reason `AttestationMissing`; once a passing
/// attestation for their image digest and contract exists they flip to
/// `Ready`. When `require` is false every compiled revision is ready.
/// Returns how many rows changed.
pub async fn recheck_attestations(
    store: &Store,
    org: &OrgName,
    agent_name: &AgentName,
    require: bool,
) -> Result<usize, ControllerError> {
    let mut tx = store.engine_tx().await?;
    let rows = daimyo_store::revisions::list(&mut tx, org.as_str(), agent_name.as_str()).await?;
    let mut changed = 0;
    for row in &rows {
        if row.retired_at.is_some() {
            // A deleted agent's revision stays retired (§6.5).
            continue;
        }
        let Ok(compiled): Result<compile::CompiledRevision, _> =
            serde_json::from_value(row.compiled.clone())
        else {
            // A failed-compile document, not a gated revision.
            continue;
        };
        let Some(digest) = image_digest(&compiled.image) else {
            continue;
        };
        // The server's harness and runner images are its own and never
        // gated; an agent's `harness.image` needs an attestation (§6.3,
        // §11.5).
        let attested = (compiled.harness.is_some() && !compiled.harness_image_custom)
            || platform::is_platform_agent(agent_name.as_str())
            || daimyo_store::attestations::has_passing(
                &mut tx,
                org.as_str(),
                &digest,
                &compiled.contract,
            )
            .await?;
        let ready = !require || attested;
        if ready == row.ready {
            continue;
        }
        let conditions = if ready {
            vec![
                Condition::new(
                    "Compiled",
                    "True",
                    compile::reason::VALID,
                    "revision compiled",
                ),
                Condition::new("Ready", "True", compile::reason::VALID, "revision is ready"),
            ]
        } else {
            vec![
                Condition::new(
                    "Compiled",
                    "True",
                    compile::reason::VALID,
                    "revision compiled",
                ),
                attestation_gap(&mut tx, org.as_str(), Some(&digest), &compiled.contract).await?,
            ]
        };
        daimyo_store::revisions::set_ready(
            &mut tx,
            org.as_str(),
            agent_name.as_str(),
            &row.id,
            ready,
            &serde_json::to_value(&conditions).expect("conditions are JSON"),
        )
        .await?;
        changed += 1;
    }
    if changed > 0 {
        // `revision: latest` endpoints resolve only to ready revisions, so a
        // revision that just became ready must be routed now, not at the
        // next spec change (§6.3).
        if let Some(row) =
            daimyo_store::agents::get(&mut tx, org.as_str(), agent_name.as_str()).await?
            && let Ok(spec) = serde_json::from_value::<AgentSpec>(row.spec)
        {
            upsert_endpoints(&mut tx, org.as_str(), agent_name.as_str(), &spec.endpoints).await?;
        }
        // The controller may run on another replica: tell it the gate moved
        // so it refreshes the `Agent` status now (delivered on commit).
        daimyo_store::attestations::notify_gate_changed(&mut tx, org.as_str(), agent_name.as_str())
            .await?;
    }
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    Ok(changed)
}

/// Re-evaluates the attestation gate for every agent of every org (M5, F3).
///
/// The controller runs this on an interval so revisions compiled before
/// their attestation landed still become `Ready` without a spec change;
/// the attestation `POST` route calls [`recheck_attestations`] directly for
/// immediacy. Returns how many rows changed.
pub async fn recheck_all_attestations(
    store: &Store,
    require: bool,
) -> Result<usize, ControllerError> {
    let mut tx = store.engine_tx().await?;
    let orgs = daimyo_store::orgs::list(&mut tx).await?;
    let mut agents = Vec::new();
    for org in &orgs {
        for agent in daimyo_store::agents::list(&mut tx, &org.org_id).await? {
            agents.push((org.org_id.clone(), agent.name.clone()));
        }
    }
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    let mut changed = 0;
    for (org_id, agent) in agents {
        let Ok(org) = OrgName::new(&org_id) else {
            continue;
        };
        let Ok(name) = AgentName::new(&agent) else {
            continue;
        };
        changed += recheck_attestations(store, &org, &name, require).await?;
    }
    Ok(changed)
}

async fn mirror_versions(
    conn: &mut PgConnection,
    org: &str,
    name: &str,
    bundle: &ConfigBundleSpec,
    object_stores: Option<&daimyo_archive::ObjectStores>,
) -> Result<(), ControllerError> {
    let mut cached_bucket: Option<String> = None;
    for version in &bundle.versions {
        let ver = i32::try_from(version.version).unwrap_or(i32::MAX);
        match (&version.contents, &version.storage) {
            (Some(contents), None) => {
                daimyo_store::config_bundles::upsert_version(conn, org, name, ver, &contents.0)
                    .await?;
            }
            (None, Some(storage)) => {
                crate::bundles::validate_bundle_storage_ref(name, storage)
                    .map_err(ControllerError::BundleStorage)?;
                if let Some(existing) =
                    daimyo_store::config_bundles::get(conn, org, name, ver).await?
                    && compile::content_hash(&existing.contents) == storage.sha256
                {
                    continue;
                }
                let stores = object_stores.ok_or_else(|| {
                    ControllerError::BundleStorage(format!(
                        "bundle {name} version {} uses object storage, but object storage is not configured",
                        version.version
                    ))
                })?;
                let bucket = match cached_bucket.as_deref() {
                    Some(bucket) => bucket,
                    None => {
                        let org_row = daimyo_store::orgs::get(conn, org).await?.ok_or_else(|| {
                            ControllerError::BundleStorage(format!(
                                "org {org} is not mirrored yet; cannot resolve storage bucket for bundle {name}"
                            ))
                        })?;
                        let bucket = org_row
                            .spec
                            .pointer("/storage/bucket")
                            .and_then(Value::as_str)
                            .filter(|bucket| !bucket.is_empty())
                            .ok_or_else(|| {
                                ControllerError::BundleStorage(format!(
                                    "org {org} has no spec.storage.bucket configured for bundle {name}"
                                ))
                            })?
                            .to_owned();
                        cached_bucket = Some(bucket);
                        cached_bucket.as_deref().expect("bucket set above")
                    }
                };
                let contents =
                    crate::bundles::read_bundle_from_storage(stores, bucket, name, storage)
                        .await
                        .map_err(ControllerError::BundleStorage)?;
                daimyo_store::config_bundles::upsert_version(conn, org, name, ver, &contents)
                    .await?;
            }
            _ => {
                return Err(ControllerError::BundleStorage(format!(
                    "bundle {name} version {} must set exactly one of contents or storage",
                    version.version
                )));
            }
        }
    }
    Ok(())
}

/// The contents of the version the agent pins, from the passed bundle or the
/// store; `None` when it does not exist or the agent pins no bundle.
async fn bundle_contents(
    conn: &mut PgConnection,
    org: &str,
    agent: &AgentSpec,
    bundle: Option<&ConfigBundleSpec>,
) -> Result<Option<Value>, daimyo_store::StoreError> {
    let Some(config_ref) = &agent.config else {
        return Ok(None);
    };
    if let Some(contents) = bundle.and_then(|bundle| {
        bundle
            .versions
            .iter()
            .find(|version| version.version == config_ref.version)
            .and_then(|version| version.contents.clone())
    }) {
        return Ok(Some(contents.into()));
    }
    Ok(daimyo_store::config_bundles::get(
        conn,
        org,
        &config_ref.bundle,
        i32::try_from(config_ref.version).unwrap_or(i32::MAX),
    )
    .await?
    .map(|row| row.contents))
}

async fn alloc_revision(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
) -> Result<RevisionId, ControllerError> {
    let number = daimyo_store::agents::alloc_revision_number(conn, org, agent).await?;
    let id = u32::try_from(number).unwrap_or(1);
    RevisionId::from_number(id).map_err(|source| ControllerError::InvalidId {
        entity: "revision",
        value: format!("r-{number}"),
        source,
    })
}

fn parse_revision(id: String) -> Result<RevisionId, ControllerError> {
    let value = id.clone();
    id.parse().map_err(|source| ControllerError::InvalidId {
        entity: "revision",
        value,
        source,
    })
}

/// Mirrors the agent's endpoints into the store (§15.3): rows for endpoints
/// no longer in the spec are deleted. An agent that declares none (the §6.3
/// example) gets `{stable: {revision: latest}}`, so it is reachable once it
/// compiles.
async fn upsert_endpoints(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    endpoints: &std::collections::BTreeMap<String, EndpointSpec>,
) -> Result<(), ControllerError> {
    let defaulted;
    let endpoints = if endpoints.is_empty() {
        defaulted = std::collections::BTreeMap::from([(
            "stable".to_owned(),
            EndpointSpec {
                revision: RevisionRef::Latest,
                weight: None,
            },
        )]);
        &defaulted
    } else {
        endpoints
    };
    // An endpoint removed from the spec must stop routing.
    let names: Vec<String> = endpoints.keys().cloned().collect();
    daimyo_store::endpoints::delete_except(conn, org, agent, &names).await?;
    let Some(stable) = endpoints
        .keys()
        .find(|name| name.as_str() == "stable")
        .map(String::as_str)
        .or_else(|| endpoints.keys().next().map(String::as_str))
    else {
        return Ok(());
    };
    let canary = crate::resolve::canary_of(endpoints, conn, org, agent, stable).await?;
    for (name, spec) in endpoints {
        let Some(resolved) = crate::resolve::resolve_spec(conn, org, agent, spec).await? else {
            // `revision: latest` and nothing is ready yet: keep the previous row.
            continue;
        };
        let (canary_revision, canary_weight) = if name == stable {
            match &canary {
                Some((revision, weight)) => (Some(revision.as_str()), Some(*weight)),
                None => (None, None),
            }
        } else {
            (None, None)
        };
        daimyo_store::endpoints::upsert(
            conn,
            org,
            agent,
            name,
            &resolved.revision,
            canary_revision,
            canary_weight,
        )
        .await?;
    }
    Ok(())
}

/// Watches Org, Project, Agent, ConfigBundle, SandboxClass, Workflow and
/// Policy and mirrors them into the store.
pub struct Controller {
    client: kube::Client,
    store: Store,
    config: ControllerConfig,
}

impl Controller {
    /// Builds a controller from an existing client and store.
    pub fn new(kube: kube::Client, store: Store, config: ControllerConfig) -> Self {
        Self {
            client: kube,
            store,
            config,
        }
    }

    /// Runs until `shutdown` is cancelled.
    ///
    /// Holds [`LockKey::Controller`] for the whole loop (D17). A replica that
    /// cannot take the lock waits and retries until shutdown; a holder whose
    /// lock is lost (its session died) stops every watch and the attestation
    /// recheck and goes back to acquiring. `Org` is
    /// cluster-scoped; `Project`, `Agent`, `ConfigBundle`, `SandboxClass`,
    /// `Workflow` and `Policy` are watched in namespaces matching `org-*`,
    /// and namespace `org-<org>` is the org. Every watch selects only CRs
    /// labelled [`INSTANCE_LABEL`] with this install's instance (§18), and
    /// an object is reconciled once per `metadata.generation`: status-only
    /// updates, the controller's own patches among them, do not retrigger it.
    /// A new `Org` or `ConfigBundle` generation also recompiles the agents it
    /// feeds (see [`apply_org`], [`apply_bundle`]). A reconcile that fails or
    /// waits on a missing dependency (a bundle version, ConfigMap or harness
    /// image) is retried with backoff.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), ControllerError> {
        // Reject a bad instance before taking the lock.
        watcher_config(&self.config.instance)?;
        loop {
            let guard = loop {
                if shutdown.is_cancelled() {
                    return Ok(());
                }
                if let Some(guard) = self.store.try_advisory_lock(LockKey::Controller).await? {
                    break guard;
                }
                tokio::select! {
                    () = shutdown.cancelled() => return Ok(()),
                    () = tokio::time::sleep(StdDuration::from_secs(2)) => {}
                }
            };
            tracing::info!(instance = %self.config.instance, "config controller holds the lock");
            let mut tasks = self.spawn_loops(&shutdown);
            let lost = loop {
                tokio::select! {
                    () = shutdown.cancelled() => break false,
                    () = guard.lost() => break true,
                    joined = tasks.join_next() => if joined.is_none() { break false },
                }
            };
            if !lost {
                drop(guard);
                return Ok(());
            }
            tracing::warn!(
                instance = %self.config.instance,
                "config controller lost its lock; stopping its watches and re-acquiring"
            );
            tasks.shutdown().await;
        }
    }

    /// Spawns the watches and the attestation recheck the lock holder runs.
    fn spawn_loops(&self, shutdown: &CancellationToken) -> JoinSet<()> {
        // Each watch runs supervised: a panic or an error (the store or the
        // API server briefly unreachable) restarts that kind's watch after a
        // backoff, and never stops the controller or its siblings.
        let mut tasks = JoinSet::new();
        self.spawn_watch(&mut tasks, shutdown, apply_org_owned);
        self.spawn_watch(&mut tasks, shutdown, apply_project_owned);
        self.spawn_watch(&mut tasks, shutdown, apply_bundle_owned);
        self.spawn_watch(&mut tasks, shutdown, apply_agent_owned);
        self.spawn_watch(&mut tasks, shutdown, apply_sandbox_class_owned);
        self.spawn_watch(&mut tasks, shutdown, apply_workflow_owned);
        self.spawn_watch(&mut tasks, shutdown, apply_policy_owned);
        self.spawn_watch(&mut tasks, shutdown, apply_schedule_owned);
        // The attestation recheck (M5, F3): revisions compiled before their
        // attestation arrived become `Ready` without a spec change.
        let (client, store, config, recheck_shutdown) = (
            self.client.clone(),
            self.store.share(),
            self.config.clone(),
            shutdown.clone(),
        );
        tasks.spawn(async move {
            daimyo_supervise::supervise_fallible("attestation recheck", &recheck_shutdown, || {
                attestation_recheck_loop(
                    client.clone(),
                    store.share(),
                    config.clone(),
                    recheck_shutdown.clone(),
                )
            })
            .await;
        });
        let (client, store, config, recheck_shutdown) = (
            self.client.clone(),
            self.store.share(),
            self.config.clone(),
            shutdown.clone(),
        );
        tasks.spawn(async move {
            daimyo_supervise::supervise_fallible(
                "runner support recheck",
                &recheck_shutdown,
                || {
                    runner_support_recheck_loop(
                        client.clone(),
                        store.share(),
                        config.clone(),
                        recheck_shutdown.clone(),
                    )
                },
            )
            .await;
        });
        tasks
    }

    /// Spawns the supervised watch of `K`.
    fn spawn_watch<K>(
        &self,
        tasks: &mut JoinSet<()>,
        shutdown: &CancellationToken,
        on_apply: fn(Store, kube::Client, K, ControllerConfig) -> WatchFut,
    ) where
        K: Mirrored + Clone + DeserializeOwned + std::fmt::Debug + Send + 'static,
    {
        let name = format!("config watch {}", K::kind(&()));
        let (client, store, config, shutdown) = (
            self.client.clone(),
            self.store.share(),
            self.config.clone(),
            shutdown.clone(),
        );
        tasks.spawn(async move {
            daimyo_supervise::supervise_fallible(&name, &shutdown, || {
                watch_kind(
                    client.clone(),
                    store.share(),
                    shutdown.clone(),
                    config.clone(),
                    on_apply,
                )
            })
            .await;
        });
    }
}

/// Reconciles agents with restricted Git write grants on an interval until
/// shutdown: runners are replaced without any watched object changing.
async fn runner_support_recheck_loop(
    client: kube::Client,
    store: Store,
    config: ControllerConfig,
    shutdown: CancellationToken,
) -> Result<(), ControllerError> {
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            () = tokio::time::sleep(config.molecule_git_recheck_interval) => {}
        }
        // Undecodable agents are skipped; their watch reports them.
        let api: Api<Watched<Agent>> = Api::all(client.clone());
        let selector = ListParams::default().labels(&instance_selector(&config.instance)?);
        let agents = match api.list(&selector).await {
            Ok(agents) => agents,
            Err(err) => {
                tracing::warn!(error = %err, "runner support recheck failed");
                continue;
            }
        };
        for agent in agents {
            let Watched::Valid(agent) = agent else {
                continue;
            };
            if !in_org_namespace(&agent) || !restricts_git_writes(&agent.spec) {
                continue;
            }
            if let Err(err) = reconcile_live_agent(&store, client.clone(), &agent, &config).await {
                tracing::warn!(agent = %agent.name_any(), error = %err, "runner support status refresh failed");
            }
        }
    }
}

/// Re-evaluates the attestation gate on an interval until shutdown (M5, F3).
///
/// Failures are logged and retried on the next tick: a missed tick only
/// delays `Ready`. The attestation `POST` route rechecks the store at once
/// and announces each flip as a gate wake
/// ([`daimyo_store::attestations::notify_gate_changed`]); the loop wakes on
/// that too, so the `Agent` status follows within moments rather than at the
/// next tick. Agents whose status still says `AttestationMissing` are then
/// reconciled again, so their `Ready` condition follows the store without a
/// spec change. The agent a wake names is reconciled whatever its status, so
/// a revocation that closes a ready revision's gate shows at once (I3-01).
async fn attestation_recheck_loop(
    client: kube::Client,
    store: Store,
    config: ControllerConfig,
    shutdown: CancellationToken,
) -> Result<(), ControllerError> {
    let mut gates = daimyo_store::log_wake::LogWake::gate(&store);
    loop {
        let mut moved: Option<String> = None;
        tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            () = tokio::time::sleep(config.attestation_recheck_interval) => {}
            gate = gates.next_gate() => moved = gate,
        }
        match recheck_all_attestations(&store, config.require_attestations).await {
            Ok(changed) => {
                if changed > 0 {
                    tracing::info!(changed, "attestation recheck flipped revisions");
                }
            }
            Err(err) => tracing::warn!(error = %err, "attestation recheck failed"),
        }
        if config.require_attestations
            && let Err(err) = refresh_unattested_agents(&store, &client, &config).await
        {
            tracing::warn!(error = %err, "attestation status refresh failed");
        }
        if let Some(gate) = &moved
            && let Err(err) = refresh_gated_agent(&store, &client, &config, gate).await
        {
            tracing::warn!(error = %err, "attestation gate status refresh failed");
        }
        if let Err(err) = refresh_schedule_targets(&store, &client, &config, None).await {
            tracing::warn!(error = %err, "schedule target refresh failed");
        }
    }
}

/// Reconciles this install's agents whose `Ready` condition is
/// `AttestationMissing`, patching their status only where it changed.
async fn refresh_unattested_agents(
    store: &Store,
    client: &kube::Client,
    config: &ControllerConfig,
) -> Result<(), ControllerError> {
    // Undecodable agents are skipped; their watch reports them.
    let api: Api<Watched<Agent>> = Api::all(client.clone());
    let agents = api
        .list(&ListParams::default().labels(&instance_selector(&config.instance)?))
        .await?;
    for agent in agents {
        let Watched::Valid(agent) = agent else {
            continue;
        };
        let waiting = agent
            .status
            .as_ref()
            .and_then(|status| status.get("Ready"))
            .is_some_and(|ready| {
                ready.reason == compile::reason::ATTESTATION_MISSING
                    || ready.reason == compile::reason::ATTESTATION_REVOKED
            });
        if !waiting || !in_org_namespace(&agent) {
            continue;
        }
        if let Err(err) = reconcile_live_agent(store, client.clone(), &agent, config).await {
            tracing::warn!(agent = %agent.name_any(), error = %err, "attestation status refresh failed");
        }
    }
    Ok(())
}

/// Reconciles the agent a gate notification names, whatever its `Ready`
/// reason (I3-01). A revision revoked after it was ready still reads
/// `Ready=True` in the `Agent` status, which the waiting-only refresh above
/// never reconciles; the revocation would otherwise show only at the next
/// interval tick.
async fn refresh_gated_agent(
    store: &Store,
    client: &kube::Client,
    config: &ControllerConfig,
    gate: &str,
) -> Result<(), ControllerError> {
    let api: Api<Watched<Agent>> = Api::all(client.clone());
    let agents = api
        .list(&ListParams::default().labels(&instance_selector(&config.instance)?))
        .await?;
    for agent in agents {
        let Watched::Valid(agent) = agent else {
            continue;
        };
        if !in_org_namespace(&agent) || !gate_moved(&agent, gate) {
            continue;
        }
        if let Err(err) = reconcile_live_agent(store, client.clone(), &agent, config).await {
            tracing::warn!(agent = %agent.name_any(), error = %err, "gated agent status refresh failed");
        }
    }
    Ok(())
}

/// Whether `gate`, a notification payload `<org>/<agent>`, names `agent` (I3-01).
fn gate_moved(agent: &Agent, gate: &str) -> bool {
    let namespace = agent.namespace().unwrap_or_default();
    org_from_namespace(&namespace)
        .is_ok_and(|org| gate == format!("{}/{}", org.as_str(), agent.name_any()))
}

/// Re-reads this install's Schedule CRs so a target that became ready, or
/// lost its operation, updates status without a Schedule spec change.
///
/// The live object is reconciled, never a cached copy: a deleted or recreated
/// CR cannot be resurrected by an older target event.
async fn refresh_schedule_targets(
    store: &Store,
    client: &kube::Client,
    config: &ControllerConfig,
    target: Option<(&str, &str)>,
) -> Result<(), ControllerError> {
    let api: Api<Watched<daimyo_types::crd::Schedule>> = match target {
        Some((namespace, _)) => Api::namespaced_with(client.clone(), namespace, &()),
        None => Api::all(client.clone()),
    };
    let schedules = api
        .list(&ListParams::default().labels(&instance_selector(&config.instance)?))
        .await?;
    for schedule in schedules {
        let Watched::Valid(schedule) = schedule else {
            continue;
        };
        if !in_org_namespace(&schedule)
            || !has_instance(&schedule.metadata, &config.instance)
            || target.is_some_and(|(_, agent)| schedule.spec.target.agent.as_str() != agent)
        {
            continue;
        }
        if let Err(err) = apply_schedule(store, client.clone(), &schedule).await {
            tracing::warn!(
                schedule = %schedule.name_any(),
                error = %err,
                "schedule target refresh failed"
            );
        }
    }
    Ok(())
}

/// Refreshes this installation's schedules affected by an Agent change.
pub async fn refresh_agent_schedules(
    store: &Store,
    client: &kube::Client,
    config: &ControllerConfig,
    org: &OrgName,
    agent: &str,
) -> Result<(), ControllerError> {
    refresh_schedule_targets(store, client, config, Some((&config_namespace(org), agent))).await
}

type WatchFut = Pin<Box<dyn Future<Output = Result<Settled, ControllerError>> + Send>>;

fn apply_org_owned(
    store: Store,
    client: kube::Client,
    org: Org,
    config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move {
        if org.metadata.deletion_timestamp.is_some() {
            return finish_org_deletion(client, &org).await;
        }
        ensure_org_finalizer(client.clone(), &org).await?;
        apply_org(&store, client, &org, &config).await?;
        Ok(Settled::Done)
    })
}

fn apply_project_owned(
    store: Store,
    client: kube::Client,
    project: Project,
    _config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move {
        apply_project(&store, client, &project).await?;
        Ok(Settled::Done)
    })
}

fn apply_bundle_owned(
    store: Store,
    client: kube::Client,
    bundle: ConfigBundle,
    config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move {
        apply_bundle(&store, client, &bundle, &config).await?;
        Ok(Settled::Done)
    })
}

fn apply_agent_owned(
    store: Store,
    client: kube::Client,
    agent: Agent,
    config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move { apply_agent(&store, client, &agent, &config).await })
}

fn apply_sandbox_class_owned(
    store: Store,
    client: kube::Client,
    class: SandboxClass,
    config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move {
        apply_sandbox_class(&store, client, &class, &config).await?;
        Ok(Settled::Done)
    })
}
fn apply_workflow_owned(
    store: Store,
    client: kube::Client,
    workflow: Workflow,
    _config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move { apply_workflow(&store, client, &workflow).await })
}

fn apply_policy_owned(
    store: Store,
    client: kube::Client,
    policy: Policy,
    config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move {
        apply_policy(&store, client, &policy, &config.instance).await?;
        Ok(Settled::Done)
    })
}
fn apply_schedule_owned(
    store: Store,
    client: kube::Client,
    schedule: daimyo_types::crd::Schedule,
    _config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move { apply_schedule(&store, client, &schedule).await })
}

/// The label selector scoping every watch to `instance` (§18).
///
/// `instance` must be a Kubernetes label value: 1–63 characters of
/// `[A-Za-z0-9-_.]`, alphanumeric at both ends.
pub fn instance_selector(instance: &str) -> Result<String, ControllerError> {
    let bytes = instance.as_bytes();
    let valid = (1..=63).contains(&bytes.len())
        && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));
    if !valid {
        return Err(ControllerError::InvalidInstance(instance.to_owned()));
    }
    Ok(format!("{INSTANCE_LABEL}={instance}"))
}

/// The watcher configuration of every kind: only this install's CRs (§18).
pub fn watcher_config(instance: &str) -> Result<watcher::Config, ControllerError> {
    Ok(watcher::Config::default().labels(&instance_selector(instance)?))
}

/// Whether `meta` carries [`INSTANCE_LABEL`] with `instance`.
fn has_instance(meta: &ObjectMeta, instance: &str) -> bool {
    meta.labels
        .as_ref()
        .and_then(|labels| labels.get(INSTANCE_LABEL))
        .is_some_and(|value| value == instance)
}

/// Cluster-scoped objects, or namespaced ones in an `org-*` namespace.
fn in_org_namespace<K: Resource>(object: &K) -> bool {
    object
        .meta()
        .namespace
        .as_deref()
        .is_none_or(|namespace| namespace.starts_with("org-"))
}

/// Whether `org` is an `Org` this install serves: it exists and carries this
/// install's instance label (§6.1, §18.1).
pub async fn org_served(
    client: &kube::Client,
    org: &OrgName,
    instance: &str,
) -> Result<bool, ControllerError> {
    let api: Api<Org> = Api::all(client.clone());
    Ok(api
        .get_opt(org.as_str())
        .await?
        .is_some_and(|org| has_instance(&org.metadata, instance)))
}

/// Runs `apply` for a CR of this install only when its org is one this
/// install serves (§6.1, §18.1). Otherwise `apply` never runs, so nothing is
/// written to the store: the CR's status reads `Ready=False` with reason
/// `OrgNotServed`, and the reconcile waits and is retried until the org
/// appears. Cluster-scoped objects (the `Org` itself) are not gated.
pub async fn gate_org<K, F>(
    client: kube::Client,
    object: K,
    instance: String,
    apply: F,
) -> Result<Settled, ControllerError>
where
    K: Mirrored + Clone + DeserializeOwned + std::fmt::Debug + Send + 'static,
    F: Future<Output = Result<Settled, ControllerError>> + Send,
{
    let Some(namespace) = object.namespace() else {
        return apply.await;
    };
    let org = org_from_namespace(&namespace)?;
    if org_served(&client, &org, &instance).await? {
        return apply.await;
    }
    let name = object.name_any();
    let current = object.current_status().cloned();
    let status = status_from(&[Condition::new(
        "Ready",
        "False",
        compile::reason::ORG_NOT_SERVED,
        format!(
            "org `{org}` is not served by this install: its Org is absent or carries another instance's label"
        ),
    )]);
    let api: Api<Watched<K>> = Api::namespaced_with(client, &namespace, &());
    patch_status(&api, &name, current.as_ref(), status).await?;
    Ok(Settled::Waiting)
}

/// Identifies one watched object across events: `(namespace, name)`.
pub type ObjectKey = (Option<String>, String);

fn object_key<K: Resource>(object: &K) -> ObjectKey {
    let meta = object.meta();
    (
        meta.namespace.clone(),
        meta.name.clone().unwrap_or_default(),
    )
}

/// A watched kind the controller mirrors into the store (§6.1).
pub trait Mirrored: Resource<DynamicType = ()> {
    /// The store's name for this kind's rows.
    const KIND: MirroredKind;
    /// Whether an object's status can depend on the other objects of its kind
    /// in its namespace (a policy id conflict, §7.4). A created, changed or
    /// removed object then also reconciles its namespace's siblings.
    const SIBLINGS_DEPEND: bool = false;
    /// The object's status as last observed, to keep condition transition
    /// times stable.
    fn current_status(&self) -> Option<&Status>;
}

impl Mirrored for Org {
    const KIND: MirroredKind = MirroredKind::Org;
    fn current_status(&self) -> Option<&Status> {
        self.status.as_ref()
    }
}
impl Mirrored for Project {
    const KIND: MirroredKind = MirroredKind::Project;
    fn current_status(&self) -> Option<&Status> {
        self.status.as_ref()
    }
}
impl Mirrored for Agent {
    const KIND: MirroredKind = MirroredKind::Agent;
    fn current_status(&self) -> Option<&Status> {
        self.status.as_ref()
    }
}
impl Mirrored for ConfigBundle {
    const KIND: MirroredKind = MirroredKind::ConfigBundle;
    fn current_status(&self) -> Option<&Status> {
        self.status.as_ref()
    }
}
impl Mirrored for SandboxClass {
    const KIND: MirroredKind = MirroredKind::SandboxClass;
    fn current_status(&self) -> Option<&Status> {
        self.status.as_ref()
    }
}
impl Mirrored for Workflow {
    const KIND: MirroredKind = MirroredKind::Workflow;
    fn current_status(&self) -> Option<&Status> {
        self.status.as_ref()
    }
}
impl Mirrored for Policy {
    const KIND: MirroredKind = MirroredKind::Policy;
    /// A policy id conflict depends on the org's other policies (§7.4).
    const SIBLINGS_DEPEND: bool = true;
    fn current_status(&self) -> Option<&Status> {
        self.status.as_ref()
    }
}
impl Mirrored for daimyo_types::crd::Schedule {
    const KIND: MirroredKind = MirroredKind::Schedule;
    fn current_status(&self) -> Option<&Status> {
        self.status.as_ref()
    }
}

/// The `(org, name)` the store mirrors the object `key` under: a
/// cluster-scoped object is the org itself, a namespaced one lives in
/// `org-<org>`. `None` for objects the controller never mirrors.
fn store_key((namespace, name): &ObjectKey) -> Option<(String, String)> {
    let org = match namespace {
        None => OrgName::new(name).ok()?,
        Some(namespace) => org_from_namespace(namespace).ok()?,
    };
    Some((org.as_str().to_owned(), name.clone()))
}

/// Removes the store rows mirrored from the deleted `K` object `key`, so
/// authorization, routing and triggers stop using it.
pub async fn remove_deleted<K: Mirrored>(
    store: &Store,
    key: &ObjectKey,
) -> Result<(), ControllerError> {
    let Some((org, name)) = store_key(key) else {
        return Ok(());
    };
    let mut tx = store.engine_tx().await?;
    daimyo_store::mirror::delete(&mut tx, K::KIND, &org, &name).await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    Ok(())
}

/// Removes an observed deletion without deleting a recreated Schedule's row.
pub async fn remove_deleted_with_uid<K: Mirrored>(
    store: &Store,
    key: &ObjectKey,
    uid: Option<&str>,
) -> Result<(), ControllerError> {
    if K::KIND != MirroredKind::Schedule {
        return remove_deleted::<K>(store, key).await;
    }
    let Some((org, name)) = store_key(key) else {
        return Ok(());
    };
    let Some(uid) = uid else {
        return Ok(());
    };
    let mut tx = store.engine_tx().await?;
    daimyo_store::schedules::delete_resource(&mut tx, &org, &name, Some(uid)).await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    Ok(())
}

/// Removes the store rows of every `K` object absent from `live`, the keys
/// of a complete list of this install's `K` objects: deletes missed while no
/// controller watched. Returns the `(org, name)` of each removed object.
pub async fn resync_deleted<K: Mirrored>(
    store: &Store,
    live: &HashSet<ObjectKey>,
) -> Result<Vec<(String, String)>, ControllerError> {
    let live: HashSet<(String, String)> = live.iter().filter_map(store_key).collect();
    let mut tx = store.engine_tx().await?;
    let stale: Vec<(String, String)> = daimyo_store::mirror::list_keys(&mut tx, K::KIND)
        .await?
        .into_iter()
        .filter(|key| !live.contains(key))
        .collect();
    for (org, name) in &stale {
        daimyo_store::mirror::delete(&mut tx, K::KIND, org, name).await?;
    }
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    Ok(stale)
}

/// What one successful reconcile left behind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settled {
    /// The object's current generation is fully reconciled.
    Done,
    /// Reconciled, but the result waits on something outside the object's
    /// own spec (a bundle version, a ConfigMap, a harness image). Its
    /// generation is not marked reconciled, and it is retried with backoff
    /// until that dependency appears.
    Waiting,
}

/// Reasons that name a missing dependency rather than a bad spec: the same
/// generation can become valid without being edited, so it is retried.
pub const DEPENDENCY_REASONS: &[&str] = &[
    compile::reason::BUNDLE_VERSION_MISSING,
    compile::reason::SCHEMA_REF_MISSING,
    compile::reason::PROMPT_REF_MISSING,
    compile::reason::HARNESS_IMAGE_MISSING,
];

/// Whether `conditions` say a reconcile waits on a missing dependency.
pub fn waits_on_dependency(conditions: &[Condition]) -> bool {
    conditions.iter().any(|condition| {
        condition.status != "True" && DEPENDENCY_REASONS.contains(&condition.reason.as_str())
    })
}

/// The first retry delay; each further attempt doubles it.
const RETRY_INITIAL: StdDuration = StdDuration::from_secs(2);
/// The longest delay between two retries of one object.
const RETRY_MAX: StdDuration = StdDuration::from_secs(300);

/// The delay before retry number `attempt` (1-based).
fn retry_delay(attempt: u32) -> StdDuration {
    RETRY_INITIAL
        .saturating_mul(1 << attempt.saturating_sub(1).min(16))
        .min(RETRY_MAX)
}

/// The identity, spec generation, deletion state and labels a reconcile is
/// about. Label-only changes must mirror metadata without creating a revision.
type Revision = (Option<String>, Option<i64>, bool, BTreeMap<String, String>);

fn revision_of<K: Resource>(object: &K) -> Revision {
    let meta = object.meta();
    (
        meta.uid.clone(),
        meta.generation,
        meta.deletion_timestamp.is_some(),
        meta.labels.clone().unwrap_or_default(),
    )
}

/// One object waiting for its next attempt.
#[derive(Debug)]
struct Retry<K> {
    /// The latest observed object, so a retry sees its current status.
    object: K,
    attempt: u32,
    due: Instant,
}

/// Decides which watch events need a reconcile, and when to retry.
///
/// An object is reconciled once per identity, generation and labels: status
/// patches are skipped, while label changes, spec changes and recreated
/// objects reconcile at once. A reconcile that failed
/// or [`Settled::Waiting`] is retried with exponential backoff
/// ([`RETRY_INITIAL`] doubling up to [`RETRY_MAX`]) until it settles
/// [`Settled::Done`] or a newer generation replaces it. Objects outside this
/// install's instance label or outside `org-*` namespaces are never admitted.
#[derive(Debug)]
struct WatchQueue<K> {
    instance: String,
    reconciled: HashMap<ObjectKey, Revision>,
    retries: HashMap<ObjectKey, Retry<K>>,
}

impl<K: Resource + Clone> WatchQueue<K> {
    fn new(instance: &str) -> Self {
        Self {
            instance: instance.to_owned(),
            reconciled: HashMap::new(),
            retries: HashMap::new(),
        }
    }

    /// Handles an applied object; returns it when it needs a reconcile now.
    fn observe(&mut self, object: K) -> Option<K> {
        let key = object_key(&object);
        if !has_instance(object.meta(), &self.instance) || !in_org_namespace(&object) {
            // Out of scope (or it left the selector): drop all state.
            self.reconciled.remove(&key);
            self.retries.remove(&key);
            return None;
        }
        let revision = revision_of(&object);
        if self.reconciled.get(&key) == Some(&revision) {
            return None;
        }
        if let Some(retry) = self.retries.get_mut(&key)
            && revision_of(&retry.object) == revision
        {
            // Same generation already scheduled (e.g. our own status patch
            // of a waiting object): keep the backoff, refresh the object.
            retry.object = object;
            return None;
        }
        self.retries.remove(&key);
        Some(object)
    }

    /// Drops a deleted object.
    fn delete(&mut self, object: &K) {
        let key = object_key(object);
        self.reconciled.remove(&key);
        self.retries.remove(&key);
    }

    /// Drops the state of every object absent from `live`, the keys of a
    /// complete relist: objects deleted while the watch was down.
    fn retain_listed(&mut self, live: &HashSet<ObjectKey>) {
        self.reconciled.retain(|key, _| live.contains(key));
        self.retries.retain(|key, _| live.contains(key));
    }

    /// Records the result of reconciling `object`; `None` means it failed.
    fn settle(&mut self, object: K, settled: Option<Settled>, now: Instant) {
        let key = object_key(&object);
        if settled == Some(Settled::Done) {
            self.retries.remove(&key);
            self.reconciled.insert(key, revision_of(&object));
            return;
        }
        self.reconciled.remove(&key);
        let attempt = self
            .retries
            .get(&key)
            .filter(|retry| revision_of(&retry.object) == revision_of(&object))
            .map_or(1, |retry| retry.attempt.saturating_add(1));
        // A retry keeps the freshest object observed meanwhile.
        let object = match self.retries.remove(&key) {
            Some(retry) if revision_of(&retry.object) == revision_of(&object) => retry.object,
            _ => object,
        };
        self.retries.insert(
            key,
            Retry {
                object,
                attempt,
                due: now + retry_delay(attempt),
            },
        );
    }

    /// When the next retry is due, if any is scheduled.
    fn next_due(&self) -> Option<Instant> {
        self.retries.values().map(|retry| retry.due).min()
    }

    /// The objects whose retry is due at `now`. They stay scheduled until
    /// [`Self::settle`] records the attempt's result.
    fn take_due(&mut self, now: Instant) -> Vec<K> {
        self.retries
            .values_mut()
            .filter(|retry| retry.due <= now)
            .map(|retry| {
                // Not due again before it is settled.
                retry.due = now + RETRY_MAX;
                retry.object.clone()
            })
            .collect()
    }
}

/// Sleeps until `due`, or forever when nothing is scheduled.
async fn sleep_until(due: Option<Instant>) {
    match due {
        Some(due) => tokio::time::sleep_until(due).await,
        None => std::future::pending().await,
    }
}

/// The watch of this install's CRs of kind `K` (§18).
///
/// Each object decodes on its own: one that does not decode as `K` arrives
/// as [`Watched::Invalid`] instead of failing the list or watch, which would
/// stall every other object of the kind.
fn watch_events<K>(
    client: kube::Client,
    instance: &str,
) -> Result<impl Stream<Item = watcher::Result<Event<Watched<K>>>> + Send, ControllerError>
where
    K: kube::Resource<DynamicType = ()>
        + Clone
        + DeserializeOwned
        + std::fmt::Debug
        + Send
        + 'static,
{
    let api: Api<Watched<K>> = Api::all(client);
    Ok(watcher::watcher(api, watcher_config(instance)?))
}

/// Records `key`'s namespace for a sibling refresh, when `K`'s objects depend
/// on each other (see [`Mirrored::SIBLINGS_DEPEND`]).
fn mark_siblings<K: Mirrored>(siblings: &mut HashSet<String>, key: &ObjectKey) {
    if K::SIBLINGS_DEPEND
        && let Some(namespace) = &key.0
    {
        siblings.insert(namespace.clone());
    }
}

/// Lists this instance's `K` objects in each namespace of `pending`, the
/// siblings a reconcile must refresh. A namespace that lists is taken out of
/// `pending`; one that fails stays in. Returns the objects listed and the
/// error that stopped the listing, if any.
async fn list_siblings<K>(
    client: &kube::Client,
    instance: &str,
    pending: &mut HashSet<String>,
) -> (Vec<Watched<K>>, Result<(), ControllerError>)
where
    K: kube::Resource<DynamicType = ()>
        + Clone
        + DeserializeOwned
        + std::fmt::Debug
        + Send
        + 'static,
{
    let params = match instance_selector(instance) {
        Ok(selector) => ListParams::default().labels(&selector),
        Err(err) => return (Vec::new(), Err(err)),
    };
    let mut objects = Vec::new();
    for namespace in pending.clone() {
        let api: Api<Watched<K>> = Api::namespaced_with(client.clone(), &namespace, &());
        match api.list(&params).await {
            Ok(list) => {
                objects.extend(list.items);
                pending.remove(&namespace);
            }
            Err(err) => return (objects, Err(err.into())),
        }
    }
    (objects, Ok(()))
}

/// Watches one kind of this install's CRs and reconciles each admitted event.
///
/// Reconciles that fail or settle [`Settled::Waiting`] are retried with
/// backoff (see [`WatchQueue`]); the generation gate would otherwise leave
/// them unreconciled until the next spec change. An object that does not
/// decode as `K`, or whose reconcile panics, is logged and reported (see
/// [`report_invalid`]) once per generation, and the others keep reconciling.
///
/// A deleted object's store rows are removed at once ([`remove_deleted`]).
/// After every complete list (the first one and each relist), rows of
/// objects absent from it are removed too ([`resync_deleted`]): deletes
/// missed while no controller watched. A failed removal schedules that
/// resync with backoff.
async fn watch_kind<K>(
    client: kube::Client,
    store: Store,
    shutdown: CancellationToken,
    config: ControllerConfig,
    on_apply: fn(Store, kube::Client, K, ControllerConfig) -> WatchFut,
) -> Result<(), ControllerError>
where
    K: Mirrored + Clone + DeserializeOwned + std::fmt::Debug + Send + 'static,
{
    let mut stream = Box::pin(watch_events::<K>(client.clone(), &config.instance)?);
    let mut queue = WatchQueue::new(&config.instance);
    // Every listed or applied object; complete once the list is done.
    let mut live: HashSet<ObjectKey> = HashSet::new();
    let mut live_uids = HashMap::new();
    let mut deleted_policies = HashSet::<(String, String)>::new();
    let mut listing = false;
    // `(attempt, due)` of the pending resync, if any.
    let mut resync: Option<(u32, Instant)> = None;
    // Namespaces whose siblings a reconcile must refresh (see `Mirrored`).
    let mut siblings: HashSet<String> = HashSet::new();
    loop {
        let next = match (queue.next_due(), resync) {
            (Some(due), Some((_, resync_due))) => Some(due.min(resync_due)),
            (due, resync) => due.or(resync.map(|(_, due)| due)),
        };
        let mut batch = tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            () = sleep_until(next) => queue.take_due(Instant::now()),
            event = stream.next() => {
                let Some(event) = event else { return Ok(()) };
                match event {
                    Ok(Event::Apply(object) | Event::InitApply(object)) => {
                        let key = object_key(&object);
                        live.insert(key.clone());
                        live_uids.insert(key.clone(), object.meta().uid.clone());
                        let changed = queue.observe(object);
                        if changed.is_some() && !listing {
                            mark_siblings::<K>(&mut siblings, &key);
                        }
                        changed.into_iter().collect()
                    }
                    Ok(Event::Delete(object)) => {
                        let key = object_key(&object);
                        if live_uids.get(&key).is_some_and(|uid| uid != &object.meta().uid) {
                            continue;
                        }
                        live_uids.remove(&key);
                        live.remove(&key);
                        queue.delete(&object);
                        if let Some((org,name))=store_key(&key)
                            && !crate::egress::remove(client.clone(),&config,K::KIND,&org,&name).await {
                            deleted_policies.insert((org,name));
                            resync.get_or_insert((1,Instant::now()+retry_delay(1)));
                        }
                        mark_siblings::<K>(&mut siblings, &key);
                        let uid = object.meta().uid.clone();
                        if let Err(err) = remove_deleted_with_uid::<K>(&store, &key, uid.as_deref()).await {
                            tracing::warn!(
                                kind = %K::kind(&()),
                                namespace = key.0.as_deref().unwrap_or_default(),
                                name = %key.1,
                                error = %err,
                                "removing a deleted object's rows failed; resyncing"
                            );
                            resync.get_or_insert((1, Instant::now() + retry_delay(1)));
                        }
                        if K::KIND == MirroredKind::Org
                            && let Some((org, _)) = store_key(&key)
                            && let Some(hook) = &config.org_cleanup
                        {
                            hook.on_org_deleted(&org).await;
                        }
                        if K::KIND == MirroredKind::Agent
                            && let Some((org, name)) = store_key(&key)
                            && let Ok(org) = OrgName::new(org)
                            && let Err(err) = refresh_agent_schedules(&store, &client, &config, &org, &name).await
                        {
                            tracing::warn!(error = %err, "deleted agent schedule refresh failed");
                        }
                        Vec::new()
                    }
                    Ok(Event::Init) => {
                        live.clear();
                        live_uids.clear();
                        listing = true;
                        resync = None;
                        Vec::new()
                    }
                    Ok(Event::InitDone) => {
                        listing = false;
                        queue.retain_listed(&live);
                        resync = Some((0, Instant::now()));
                        Vec::new()
                    }
                    Err(err) => {
                        tracing::warn!(kind = %K::kind(&()), error = %err, "watch error");
                        tokio::time::sleep(StdDuration::from_secs(2)).await;
                        Vec::new()
                    }
                }
            }
        };
        if let Some((attempt, due)) = resync
            && !listing
            && due <= Instant::now()
        {
            resync = match resync_deleted::<K>(&store, &live).await {
                Ok(removed) => {
                    if K::SIBLINGS_DEPEND {
                        siblings.extend(
                            removed
                                .iter()
                                .filter_map(|(org, _)| OrgName::new(org).ok())
                                .map(|org| config_namespace(&org)),
                        );
                    }
                    deleted_policies.extend(removed.iter().cloned());
                    for (org, name) in std::mem::take(&mut deleted_policies) {
                        if !live.contains(&(Some(format!("org-{org}")), name.clone()))
                            && !crate::egress::remove(client.clone(), &config, K::KIND, &org, &name)
                                .await
                        {
                            deleted_policies.insert((org, name));
                        }
                    }
                    for (org, name) in removed {
                        if K::KIND == MirroredKind::Org
                            && let Some(hook) = &config.org_cleanup
                        {
                            hook.on_org_deleted(&org).await;
                        }
                        if K::KIND == MirroredKind::Agent
                            && let Ok(org_name) = OrgName::new(org.clone())
                            && let Err(err) =
                                refresh_agent_schedules(&store, &client, &config, &org_name, &name)
                                    .await
                        {
                            tracing::warn!(error = %err, "relisted agent schedule refresh failed");
                        }
                        tracing::info!(
                            kind = %K::kind(&()),
                            %org,
                            %name,
                            "removed the rows of an object deleted while unwatched"
                        );
                    }
                    (!deleted_policies.is_empty())
                        .then(|| (attempt + 1, Instant::now() + retry_delay(attempt + 1)))
                }
                Err(err) => {
                    let attempt = attempt.saturating_add(1);
                    tracing::warn!(kind = %K::kind(&()), error = %err, "resync failed; retrying");
                    Some((attempt, Instant::now() + retry_delay(attempt)))
                }
            };
        }
        // A change can alter the status of its namespace's other objects (see
        // `Mirrored::SIBLINGS_DEPEND`): refresh them, except those already queued.
        if !siblings.is_empty() && !listing {
            let (refreshed, outcome) =
                list_siblings::<K>(&client, &config.instance, &mut siblings).await;
            let queued: HashSet<ObjectKey> = batch.iter().map(object_key).collect();
            batch.extend(
                refreshed
                    .into_iter()
                    .filter(|object| !queued.contains(&object_key(object))),
            );
            if let Err(err) = outcome {
                tracing::warn!(
                    kind = %K::kind(&()),
                    error = %err,
                    "listing a policy's siblings failed; retrying"
                );
                resync.get_or_insert((1, Instant::now() + retry_delay(1)));
            }
        }
        for object in batch {
            let result = match &object {
                Watched::Valid(valid) => {
                    // Taken before the await: `&K` is not `Send`.
                    let metadata = valid.meta().clone();
                    let apply =
                        on_apply(store.share(), client.clone(), valid.clone(), config.clone());
                    // Only an org this install serves reaches `on_apply` (§6.1).
                    let apply = gate_org(
                        client.clone(),
                        valid.clone(),
                        config.instance.clone(),
                        apply,
                    );
                    // A panic reconciling one object marks that object, like
                    // one that does not decode, and the others keep going.
                    match std::panic::AssertUnwindSafe(apply).catch_unwind().await {
                        Ok(result) => result,
                        Err(payload) => {
                            let panic = daimyo_supervise::panic_message(payload.as_ref());
                            tracing::error!(
                                kind = %K::kind(&()),
                                namespace = metadata.namespace.as_deref().unwrap_or_default(),
                                name = metadata.name.as_deref().unwrap_or_default(),
                                panic,
                                "reconcile panicked; object reported not ready"
                            );
                            let invalid = Invalid {
                                metadata,
                                status: None,
                                error: format!("the controller failed on this object: {panic}"),
                            };
                            report_invalid::<K>(client.clone(), &invalid)
                                .await
                                .map(|()| Settled::Done)
                        }
                    }
                }
                Watched::Invalid(invalid) => {
                    tracing::warn!(
                        kind = %K::kind(&()),
                        namespace = object.namespace().unwrap_or_default(),
                        name = %object.name_any(),
                        resource_version = object.resource_version().unwrap_or_default(),
                        error = %invalid.error,
                        "object does not decode; skipped"
                    );
                    report_invalid::<K>(client.clone(), invalid)
                        .await
                        .map(|()| Settled::Done)
                }
            };
            let settled = match result {
                Ok(settled) => {
                    if settled == Settled::Waiting {
                        tracing::info!(
                            kind = %K::kind(&()),
                            namespace = object.namespace().unwrap_or_default(),
                            name = %object.name_any(),
                            "reconcile waits on a dependency (a missing dependency or an org this install does not serve, or a deletion awaiting confirmation); retrying"
                        );
                    }
                    Some(settled)
                }
                Err(err) => {
                    tracing::warn!(
                        kind = %K::kind(&()),
                        namespace = object.namespace().unwrap_or_default(),
                        name = %object.name_any(),
                        error = %err,
                        "reconcile failed; retrying"
                    );
                    None
                }
            };
            // Recheck drift and renew the short-lived placement receipt
            // without depending on spec changes or an attestation event.
            if settled == Some(Settled::Done)
                && config.egress.as_ref().is_some_and(|c| c.enabled)
                && matches!(K::KIND, MirroredKind::Agent | MirroredKind::SandboxClass)
                && matches!(&object, Watched::Valid(_))
            {
                let key = object_key(&object);
                queue.reconciled.remove(&key);
                queue.retries.insert(
                    key,
                    Retry {
                        object,
                        attempt: 0,
                        due: Instant::now() + StdDuration::from_secs(60),
                    },
                );
            } else {
                queue.settle(object, settled, Instant::now());
            }
        }
    }
}

/// Reports an object that does not decode as `K` (or whose reconcile
/// panicked) on its status: `Ready=False` with reason `InvalidSpec` and the
/// error as message. An `Agent` also reads `Compiled=False` (see
/// [`patch_invalid`]).
async fn report_invalid<K>(client: kube::Client, invalid: &Invalid) -> Result<(), ControllerError>
where
    K: kube::Resource<DynamicType = ()>
        + Clone
        + DeserializeOwned
        + std::fmt::Debug
        + Send
        + 'static,
{
    if K::kind(&()) == "Agent" {
        report_invalid_agent(client, invalid).await?;
        return Ok(());
    }
    let api: Api<Watched<K>> = match &invalid.metadata.namespace {
        Some(namespace) => Api::namespaced_with(client, namespace, &()),
        None => Api::all(client),
    };
    let status = Status {
        conditions: vec![invalid_spec("Ready", &invalid.error)],
    };
    let name = invalid.metadata.name.as_deref().unwrap_or_default();
    patch_status(&api, name, invalid.status.as_ref(), status).await?;
    Ok(())
}

fn same_live_agent(observed: &ObjectMeta, live: &ObjectMeta) -> bool {
    fn instance(meta: &ObjectMeta) -> Option<&String> {
        meta.labels.as_ref()?.get(INSTANCE_LABEL)
    }
    live.deletion_timestamp.is_none()
        && live.uid.is_some()
        && live.uid == observed.uid
        && live.resource_version.is_some()
        && live.generation.is_some_and(|generation| generation > 0)
        && instance(live) == instance(observed)
}

/// [`report_invalid`] for an `Agent`: the failure is written only onto the
/// object that failed, at the generation that failed.
async fn report_invalid_agent(client: kube::Client, invalid: &Invalid) -> Result<(), kube::Error> {
    let namespace = invalid.metadata.namespace.as_deref().unwrap_or_default();
    let api: Api<Watched<Agent>> = Api::namespaced_with(client, namespace, &());
    let name = invalid.metadata.name.as_deref().unwrap_or_default();
    let mut conflicts = 0;
    loop {
        let Some(live) = api.get_opt(name).await? else {
            return Ok(());
        };
        // A newer or recreated object is reported by its own watch event.
        if !same_live_agent(&invalid.metadata, live.meta())
            || live.meta().generation != invalid.metadata.generation
        {
            return Ok(());
        }
        let live = match live {
            Watched::Invalid(live) => live,
            // It decodes, but reconciling this generation panicked.
            Watched::Valid(live) => Invalid {
                metadata: live.metadata,
                status: live.status,
                error: invalid.error.clone(),
            },
        };
        match patch_invalid(&api, &live, &invalid.error).await {
            Err(error) if is_conflict(&error) && conflicts < STATUS_CONFLICT_RETRIES => {
                conflicts += 1;
            }
            result => {
                result?;
                return Ok(());
            }
        }
    }
}

fn invalid_spec(r#type: &str, error: &str) -> Condition {
    Condition::new(r#type, "False", compile::reason::INVALID_SPEC, error)
}

/// Writes that the live `Agent` neither compiled nor is ready, replacing any
/// earlier success.
async fn patch_invalid<K>(api: &Api<K>, live: &Invalid, error: &str) -> Result<bool, kube::Error>
where
    K: kube::Resource<DynamicType = ()>
        + Clone
        + DeserializeOwned
        + std::fmt::Debug
        + Send
        + 'static,
{
    let mut compiled = invalid_spec("Compiled", error);
    compiled.observed_generation = live.metadata.generation;
    let status = status_from(&[compiled, invalid_spec("Ready", error)]);
    patch_observed_status(api, &live.metadata, live.status.as_ref(), status).await
}

/// Whether `org` carries the confirmation annotation naming it (§6.1).
fn org_delete_confirmed(org: &Org) -> bool {
    org.annotations()
        .get(CONFIRM_DELETE_ANNOTATION)
        .is_some_and(|value| *value == org.name_any())
}

/// Whether `org` carries this controller's finalizer.
fn holds_org_finalizer(org: &Org) -> bool {
    org.finalizers()
        .iter()
        .any(|finalizer| finalizer == ORG_FINALIZER)
}

/// Adds the finalizer to a live `Org` that lacks it, so that a delete waits
/// for the confirmation (§6.1). The patch carries the object's
/// resourceVersion: a concurrent change fails it and the reconcile retries.
pub async fn ensure_org_finalizer(client: kube::Client, org: &Org) -> Result<(), ControllerError> {
    if holds_org_finalizer(org) {
        return Ok(());
    }
    let mut finalizers = org.finalizers().to_vec();
    finalizers.push(ORG_FINALIZER.to_owned());
    patch_org_finalizers(client, org, finalizers).await
}

/// Replaces the finalizers of `org`, guarded by its resourceVersion.
async fn patch_org_finalizers(
    client: kube::Client,
    org: &Org,
    finalizers: Vec<String>,
) -> Result<(), ControllerError> {
    let mut metadata = serde_json::json!({"finalizers": finalizers});
    if let Some(version) = &org.metadata.resource_version {
        metadata["resourceVersion"] = Value::String(version.clone());
    }
    let api: Api<Org> = Api::all(client);
    api.patch(
        &org.name_any(),
        &PatchParams::default(),
        &Patch::Merge(serde_json::json!({ "metadata": metadata })),
    )
    .await?;
    Ok(())
}

/// Settles an `Org` that is being deleted (§6.1). Without the confirmation
/// annotation the finalizer holds the delete: the org's condition is
/// `Ready=False` with reason `DeleteBlocked`, its store rows stay, the org
/// keeps serving, and the reconcile waits and is retried. With the annotation
/// the finalizer is dropped and the delete completes; the watch's delete event
/// then removes the org's rows, as any delete does.
pub async fn finish_org_deletion(
    client: kube::Client,
    org: &Org,
) -> Result<Settled, ControllerError> {
    if !holds_org_finalizer(org) {
        return Ok(Settled::Done);
    }
    if org_delete_confirmed(org) {
        let finalizers = org
            .finalizers()
            .iter()
            .filter(|finalizer| finalizer.as_str() != ORG_FINALIZER)
            .cloned()
            .collect();
        patch_org_finalizers(client, org, finalizers).await?;
        return Ok(Settled::Done);
    }
    let name = org.name_any();
    let status = status_from(&[Condition::new(
        "Ready",
        "False",
        compile::reason::DELETE_BLOCKED,
        format!(
            "org `{name}` is being deleted but not confirmed: set the annotation `{CONFIRM_DELETE_ANNOTATION}={name}` for the delete to proceed; the org keeps serving until then"
        ),
    )]);
    let api: Api<Org> = Api::all(client);
    patch_status(&api, &name, org.status.as_ref(), status).await?;
    Ok(Settled::Waiting)
}

/// Mirrors one org into the store, then recompiles every live `Agent` of
/// this install in the org's config namespace, patching an agent's status
/// only when it changed.
///
/// An agent's compile reads org-wide inputs from the store, including the
/// grant secret scope `spec.secrets.openbaoPath` and `spec.git.allowedRepos`.
/// A new Org generation must reach its agents: narrowing either scope makes
/// an affected agent `Ready=False` immediately. Agents are recompiled as in
/// [`apply_bundle`]; the first error is returned so the org
/// is retried.
pub async fn apply_org(
    store: &Store,
    client: kube::Client,
    org: &Org,
    config: &ControllerConfig,
) -> Result<(), ControllerError> {
    let name = org.name_any();
    let org_name = OrgName::new(&name).map_err(|source| ControllerError::InvalidId {
        entity: "org",
        value: name.clone(),
        source,
    })?;
    let generation = org.metadata.generation.unwrap_or(1);
    let mut tx = store.engine_tx().await?;
    daimyo_store::orgs::upsert(
        &mut tx,
        org_name.as_str(),
        &serde_json::to_value(&org.spec).expect("org spec is JSON"),
        generation,
    )
    .await?;
    // A group's size or projects may have changed: whoever fits goes on now.
    daimyo_store::log_wake::notify_work(&mut tx, daimyo_store::lease_groups::WAKE_TOPIC).await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;

    recompile_agents(
        store,
        &client,
        &config_namespace(&org_name),
        config,
        "org",
        |_| true,
    )
    .await?;

    let mut failures = crate::cel::validate_org_tool_policies(&org.spec);
    failures.extend(validate_org_token_exchange(&org.spec));
    failures.extend(validate_org_lease_groups(&org.spec));
    let status = if failures.is_empty() {
        ready_status("org mirrored")
    } else {
        status_from(&failures)
    };
    let api: Api<Org> = Api::all(client);
    patch_status(&api, &name, org.status.as_ref(), status).await?;
    Ok(())
}

/// Validates `Org.spec.tokenExchange` at reconcile time (§7.6): one
/// `Ready=False` condition naming every rule the token endpoint does not
/// honour, or none when every rule is valid.
///
/// The org is mirrored either way; the token endpoint applies the same check
/// to each rule ([`daimyo_types::crd::TokenExchangeRule::permits`]), so an
/// invalid rule permits no exchange while the condition reports it.
fn validate_org_token_exchange(org: &daimyo_types::crd::OrgSpec) -> Option<Condition> {
    let invalid: Vec<String> = org
        .token_exchange
        .iter()
        .enumerate()
        .filter_map(|(index, rule)| {
            rule.validate()
                .err()
                .map(|reason| format!("tokenExchange[{index}]: {reason}"))
        })
        .collect();
    if invalid.is_empty() {
        return None;
    }
    Some(Condition::new(
        "Ready",
        "False",
        compile::reason::TOKEN_EXCHANGE_INVALID,
        invalid.join("; "),
    ))
}

/// Validates `Org.spec.leaseGroups`. The org is mirrored either way; the
/// turns of a project named by two groups go to the first by name.
fn validate_org_lease_groups(org: &daimyo_types::crd::OrgSpec) -> Option<Condition> {
    let problems = daimyo_types::crd::validate_lease_groups(&org.lease_groups);
    (!problems.is_empty()).then(|| {
        Condition::new(
            "Ready",
            "False",
            compile::reason::LEASE_GROUPS_INVALID,
            problems.join("; "),
        )
    })
}

/// Applies one project into the store. Namespace `org-<org>` is the org.
pub async fn apply_project(
    store: &Store,
    client: kube::Client,
    project: &Project,
) -> Result<(), ControllerError> {
    let namespace = project.namespace().unwrap_or_default();
    let org = org_from_namespace(&namespace)?;
    let name = project.name_any();
    let project_name = daimyo_types::ids::ProjectName::new(&name).map_err(|source| {
        ControllerError::InvalidId {
            entity: "project",
            value: name.clone(),
            source,
        }
    })?;
    let generation = project.metadata.generation.unwrap_or(1);
    let mut tx = store.engine_tx().await?;
    daimyo_store::projects::upsert(
        &mut tx,
        org.as_str(),
        project_name.as_str(),
        &serde_json::to_value(&project.spec).expect("project spec is JSON"),
        generation,
    )
    .await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    let api: Api<Project> = Api::namespaced(client, &namespace);
    patch_status(
        &api,
        &name,
        project.status.as_ref(),
        ready_status("project mirrored"),
    )
    .await?;
    Ok(())
}

/// Mirrors every version of a bundle, then recompiles every live `Agent` of
/// this install that pins it, patching an agent's status only when it
/// changed.
///
/// Agents are read from the cluster, not the store, so an agent whose first
/// reconcile ran before this bundle existed (and so may not be compiled or
/// stored yet) still recompiles here. The first error is returned so the
/// bundle is retried.
pub async fn apply_bundle(
    store: &Store,
    client: kube::Client,
    bundle: &ConfigBundle,
    config: &ControllerConfig,
) -> Result<(), ControllerError> {
    let namespace = bundle.namespace().unwrap_or_default();
    let org = org_from_namespace(&namespace)?;
    let name = bundle.name_any();
    let mut tx = store.engine_tx().await?;
    if let Err(err) = mirror_versions(
        &mut tx,
        org.as_str(),
        &name,
        &bundle.spec,
        config.object_stores.as_deref(),
    )
    .await
    {
        drop(tx);
        let api: Api<ConfigBundle> = Api::namespaced(client, &namespace);
        let status = status_from(&[Condition::new(
            "Ready",
            "False",
            compile::reason::BUNDLE_STORAGE_ERROR,
            err.to_string(),
        )]);
        let _ = patch_status(&api, &name, bundle.status.as_ref(), status).await;
        return Err(err);
    }
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;

    recompile_agents(store, &client, &namespace, config, "bundle", |agent| {
        pins_bundle(&agent.spec, &name)
    })
    .await?;

    let api: Api<ConfigBundle> = Api::namespaced(client, &namespace);
    patch_status(
        &api,
        &name,
        bundle.status.as_ref(),
        ready_status("bundle versions mirrored"),
    )
    .await?;
    Ok(())
}

/// Recompiles this install's live agents in `namespace` that `selected`
/// keeps after a dependency change. Read the pinned bundle from the store:
/// the live Agent can select a different bundle after this list.
///
/// Each agent compiles from its live spec and generation; the store's
/// generation guard keeps a concurrent reconcile of a newer generation from
/// being reverted. Undecodable agents are skipped (their watch reports
/// them). A failing agent does not stop the others; the first error is
/// returned.
async fn recompile_agents(
    store: &Store,
    client: &kube::Client,
    namespace: &str,
    config: &ControllerConfig,
    trigger: &str,
    selected: impl Fn(&Agent) -> bool,
) -> Result<(), ControllerError> {
    let api: Api<Watched<Agent>> = Api::namespaced_with(client.clone(), namespace, &());
    let agents = api
        .list(&ListParams::default().labels(&instance_selector(&config.instance)?))
        .await?;
    let mut first_error = None;
    for agent in agents.into_iter().filter_map(|agent| match agent {
        Watched::Valid(agent) if selected(&agent) => Some(agent),
        _ => None,
    }) {
        match reconcile_live_agent(store, client.clone(), &agent, config).await {
            Ok((outcome, patched, _)) => tracing::info!(
                agent = %agent.name_any(),
                trigger,
                ?outcome,
                patched,
                "recompiled after a dependency changed"
            ),
            Err(err) => {
                tracing::warn!(
                    agent = %agent.name_any(),
                    trigger,
                    error = %err,
                    "recompile after a dependency changed failed"
                );
                first_error.get_or_insert(err);
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}

/// Whether `agent` pins a version of bundle `name`.
fn pins_bundle(agent: &AgentSpec, name: &str) -> bool {
    agent
        .config
        .as_ref()
        .is_some_and(|config_ref| config_ref.bundle == name)
}

/// Reconciles one watched agent and writes its status conditions back.
///
/// Settles [`Settled::Waiting`] when the result names a missing dependency
/// (see [`DEPENDENCY_REASONS`]), so the watch retries it until the bundle
/// version, ConfigMap or harness image appears.
/// Metadata is mirrored only here, on the serialized object watch. Dependency
/// and attestation refreshes can carry older labels at the same generation.
pub async fn apply_agent(
    store: &Store,
    client: kube::Client,
    agent: &Agent,
    config: &ControllerConfig,
) -> Result<Settled, ControllerError> {
    let (settled, _patched, outcome) = reconcile_live_agent(store, client, agent, config).await?;
    if !matches!(
        outcome,
        ReconcileOutcome::Reserved | ReconcileOutcome::Superseded
    ) {
        let org = org_from_namespace(&agent.namespace().unwrap_or_default())?;
        let mut tx = store.engine_tx().await?;
        daimyo_store::agents::set_labels(
            &mut tx,
            org.as_str(),
            &agent.name_any(),
            &serde_json::to_value(agent.labels()).expect("metadata labels are JSON"),
            agent.metadata.generation.unwrap_or(1),
        )
        .await?;
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    }
    Ok(settled)
}

/// How often one reconcile starts over after its status write conflicted.
const STATUS_CONFLICT_RETRIES: u32 = 3;

/// Compiles the live Agent and patches changed status. The write carries the UID
/// and resourceVersion that were compiled, so a result never lands on a
/// changed or recreated object: the conflict starts over from a fresh read.
/// Returns how the reconcile settled, whether status was patched, and the
/// compilation outcome ([`ReconcileOutcome::Superseded`] when nothing was
/// compiled). Does not mirror metadata from a refresh's stale list.
async fn reconcile_live_agent(
    store: &Store,
    client: kube::Client,
    observed: &Agent,
    config: &ControllerConfig,
) -> Result<(Settled, bool, ReconcileOutcome), ControllerError> {
    let mut conflicts = 0;
    loop {
        match reconcile_agent_once(store, client.clone(), observed, config).await {
            Err(ControllerError::Kube(error))
                if is_conflict(&error) && conflicts < STATUS_CONFLICT_RETRIES =>
            {
                conflicts += 1;
            }
            result => return result,
        }
    }
}

async fn reconcile_agent_once(
    store: &Store,
    client: kube::Client,
    observed: &Agent,
    config: &ControllerConfig,
) -> Result<(Settled, bool, ReconcileOutcome), ControllerError> {
    let namespace = observed.namespace().unwrap_or_default();
    let org = org_from_namespace(&namespace)?;
    let name = observed.name_any();
    let agent_name = AgentName::new(&name).map_err(|source| ControllerError::InvalidId {
        entity: "agent",
        value: name.clone(),
        source,
    })?;
    let api: Api<Watched<Agent>> = Api::namespaced_with(client.clone(), &namespace, &());
    let gone = (Settled::Done, false, ReconcileOutcome::Superseded);
    let Some(live) = api.get_opt(&name).await? else {
        return Ok(gone);
    };
    // A recreated or relabelled object has its own watch event.
    if !same_live_agent(&observed.metadata, live.meta()) {
        return Ok(gone);
    }
    let agent = match &live {
        Watched::Valid(agent) => agent,
        Watched::Invalid(invalid) => {
            let patched = patch_invalid(&api, invalid, &invalid.error).await?;
            return Ok((Settled::Done, patched, ReconcileOutcome::Superseded));
        }
    };
    let generation = agent
        .metadata
        .generation
        .expect("same_live_agent checked generation");
    let schemas = compile::KubeConfigMapSchemas::new(client.clone(), &namespace);
    let (outcome, conditions) = reconcile_agent(
        store,
        &schemas,
        &org,
        &agent_name,
        generation,
        &agent.spec,
        None,
        config,
    )
    .await?;
    if outcome == ReconcileOutcome::Superseded {
        // Within one object generations only grow, so a newer stored row
        // means either a concurrent reconcile of a newer generation (which
        // owns the result) or a deleted and recreated Agent, whose stored
        // spec stays until the new object's generation catches up.
        tracing::warn!(
            agent = %name,
            generation,
            "stored agent row has a newer generation than the Agent; not reconciled"
        );
        return Ok((Settled::Done, false, outcome));
    }
    let mut conditions = conditions;
    if outcome != ReconcileOutcome::Reserved {
        let network = crate::egress::agent(store, client.clone(), config, &org, agent).await?;
        if !agent.spec.requirements.is_empty()
            && !network
                .iter()
                .any(|v| v.r#type == "MediatedEgress" && v.status == "True")
        {
            conditions.retain(|v| v.r#type != "Ready");
            conditions.push(Condition::new(
                "Ready",
                "False",
                "PlacementUnsatisfied",
                "requires mediated_egress",
            ));
        }
        conditions.extend(network);
    }
    for condition in &mut conditions {
        if condition.r#type == "Compiled" {
            condition.observed_generation = agent.metadata.generation;
        }
    }
    let patched = patch_observed_status(
        &api,
        &agent.metadata,
        agent.status.as_ref(),
        status_from(&conditions),
    )
    .await?;
    let settled = if waits_on_dependency(&conditions) {
        Settled::Waiting
    } else {
        Settled::Done
    };
    refresh_agent_schedules(store, &client, config, &org, &name).await?;
    Ok((settled, patched, outcome))
}

/// Mirrors one sandbox class into the store (S1).
///
/// A class whose image source is unusable, or that exceeds the §17 maxima
/// (see [`compile::sandbox_class_not_ready`]), is stored but reported
/// `Ready=False` (`ImageNotDigest`, `ImageRepositoryInvalid`,
/// `LimitExceeded`, `InvalidSpec`), so the sandbox service refuses to create
/// pods from it.
pub async fn apply_sandbox_class(
    store: &Store,
    client: kube::Client,
    class: &SandboxClass,
    config: &ControllerConfig,
) -> Result<(), ControllerError> {
    let namespace = class.namespace().unwrap_or_default();
    let org = org_from_namespace(&namespace)?;
    let name = class.name_any();
    let generation = class.metadata.generation.unwrap_or(1);
    let mut not_ready = compile::sandbox_class_not_ready(&class.spec);
    let egress = crate::egress::class(client.clone(), config, &org, class).await;
    if not_ready.is_none()
        && config.egress.as_ref().is_some_and(|c| c.enabled)
        && egress.status != "True"
    {
        not_ready = Some(Condition::new(
            "Ready",
            "False",
            "EgressUnavailable",
            "Sandbox egress has not been verified",
        ));
    }
    let mut tx = store.engine_tx().await?;
    daimyo_store::sandboxes::upsert_class(
        &mut tx,
        org.as_str(),
        &name,
        &serde_json::to_value(&class.spec).expect("sandbox class spec is JSON"),
        generation,
        not_ready.is_none(),
    )
    .await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    let mut status = match not_ready {
        None => ready_status("sandbox class mirrored"),
        Some(condition) => Status {
            conditions: vec![condition],
        },
    };
    status.set(egress);
    let api: Api<SandboxClass> = Api::namespaced(client, &namespace);
    patch_status(&api, &name, class.status.as_ref(), status).await?;
    Ok(())
}
/// Mirrors one workflow and reports CEL and shape errors on its status.
///
/// The row stores the spec, CR generation and validation failures atomically
/// (§11). Invalid specs remain mirrored for inspection, but admission refuses
/// to start them. The CR status carries the same `Ready=False` failures,
/// including `CelInvalid`, `WorkflowInvalid` and unresolved references.
///
/// A form or script source whose ConfigMap is missing settles
/// [`Settled::Waiting`], so the watch retries it until the ConfigMap appears.
pub async fn apply_workflow(
    store: &Store,
    client: kube::Client,
    workflow: &Workflow,
) -> Result<Settled, ControllerError> {
    let namespace = workflow.namespace().unwrap_or_default();
    let org = org_from_namespace(&namespace)?;
    let name = workflow.name_any();
    let generation = workflow.metadata.generation.unwrap_or(1);
    // Resolve ConfigMap-backed forms and script source into the stored spec;
    // the workflow engine has no kube access.
    let schemas = KubeConfigMapSchemas::new(client.clone(), &namespace);
    let (mut stored, mut failures) =
        crate::forms::resolve_workflow_forms(&workflow.spec, &schemas).await;
    if let Some(script) = stored.script.as_mut()
        && let daimyo_types::crd::ScriptSource::ConfigMap(reference) = &script.source
    {
        let name = &reference.config_map;
        let key = &reference.key;
        match schemas.resolve_text(name, key).await {
            Ok(Some(code)) => script.source = daimyo_types::crd::ScriptSource::Code { code },
            Ok(None) | Err(_) => failures.push(Condition::new(
                "Ready",
                "False",
                compile::reason::SCHEMA_REF_MISSING,
                format!("script source configmap://{name}/{key} does not exist"),
            )),
        }
    }
    // Report unresolved references rather than the empty-source shape error.
    failures.splice(0..0, crate::cel::validate_workflow(&stored));
    failures.extend(crate::schedules::conditions(
        &workflow.spec.schedules,
        false,
    ));
    let status = if failures.is_empty() {
        ready_status("workflow mirrored")
    } else {
        status_from(&failures)
    };
    let not_ready_reason = status
        .get("Ready")
        .filter(|condition| condition.status != "True")
        .map(|condition| condition.message.as_str());
    let mut tx = store.engine_tx().await?;
    daimyo_store::schedules::replace_owner(
        &mut tx,
        org.as_str(),
        daimyo_store::schedules::KIND_WORKFLOW,
        &name,
        workflow.spec.project.as_str(),
        &crate::schedules::entries(&workflow.spec.schedules, chrono::Utc::now()),
    )
    .await?;
    for sched in &workflow.spec.schedules {
        let sess_json = sched
            .session
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .ok()
            .flatten();
        let swarm_json = sched
            .swarm
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .ok()
            .flatten();
        let pol_json = sched
            .policy
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .ok()
            .flatten();
        daimyo_store::schedules::set_extra_targets(
            &mut tx,
            org.as_str(),
            daimyo_store::schedules::KIND_WORKFLOW,
            &name,
            &sched.name,
            sess_json.as_ref(),
            swarm_json.as_ref(),
            pol_json.as_ref(),
        )
        .await?;
    }
    sync_workflow_spec_triggers(
        &mut tx,
        &org,
        workflow.spec.project.as_str(),
        &name,
        &workflow.spec.triggers,
    )
    .await?;
    daimyo_store::workflows::upsert_with_readiness(
        &mut tx,
        org.as_str(),
        workflow.spec.project.as_str(),
        &name,
        &serde_json::to_value(&stored).expect("workflow spec is JSON"),
        generation,
        not_ready_reason,
    )
    .await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    let settled = if waits_on_dependency(&failures) {
        Settled::Waiting
    } else {
        Settled::Done
    };
    let api: Api<Workflow> = Api::namespaced(client, &namespace);
    patch_status(&api, &name, workflow.status.as_ref(), status).await?;
    Ok(settled)
}

/// Mirrors one policy's Cedar text for `AuthzSource` (§6.1, §7.4).
///
/// Text that does not validate on its own is not stored, and the status is
/// `Ready=False` with reason `PolicyInvalid`. A previously mirrored generation
/// stays in place until a valid one replaces it. A valid CR whose policy id an
/// earlier CR of its org holds is stored too, with status `Ready=False` and
/// reason `PolicyIdConflict`: the org's authorizer leaves it out.
pub async fn apply_policy(
    store: &Store,
    client: kube::Client,
    policy: &Policy,
    instance: &str,
) -> Result<(), ControllerError> {
    let namespace = policy.namespace().unwrap_or_default();
    let org = org_from_namespace(&namespace)?;
    let name = policy.name_any();
    let generation = policy.metadata.generation.unwrap_or(1);
    let api: Api<Policy> = Api::namespaced(client, &namespace);
    let status = if let Some(invalid) = crate::cel::validate_policy(&policy.spec) {
        status_from(&[invalid])
    } else {
        let mut tx = store.engine_tx().await?;
        daimyo_store::policies::upsert(
            &mut tx,
            org.as_str(),
            &name,
            policy.spec.project.as_deref(),
            &policy.spec.text,
            creation_time(policy),
            generation,
        )
        .await?;
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        let siblings = api
            .list(&ListParams::default().labels(&instance_selector(instance)?))
            .await?
            .items;
        match policy_id_conflict(&name, &siblings) {
            Some(conflict) => status_from(&[conflict]),
            None => ready_status("policy mirrored"),
        }
    };
    patch_status(&api, &name, policy.status.as_ref(), status).await?;
    Ok(())
}
/// Mirrors one standalone `Schedule` and reports target readiness on its status.
///
/// The CR stays the definition. A missing or not-ready target keeps the row
/// and returns [`Settled::Waiting`] so the watch retries until the target can
/// fire. Validation and name collisions settle: retrying the same spec cannot
/// succeed until the CR changes.
pub async fn apply_schedule(
    store: &Store,
    client: kube::Client,
    schedule: &daimyo_types::crd::Schedule,
) -> Result<Settled, ControllerError> {
    let namespace = schedule.namespace().unwrap_or_default();
    let org = org_from_namespace(&namespace)?;
    let name = schedule.name_any();
    let api: Api<daimyo_types::crd::Schedule> = Api::namespaced(client, &namespace);
    let mut tx = store.engine_tx().await?;
    daimyo_store::schedules::lock_config(&mut tx, org.as_str()).await?;
    let Some(live) = api.get_opt(&name).await? else {
        return Ok(Settled::Done);
    };
    // Delayed target refreshes and retries may refer to a deleted incarnation.
    if live.metadata.uid != schedule.metadata.uid
        || live
            .metadata
            .labels
            .as_ref()
            .and_then(|labels| labels.get(INSTANCE_LABEL))
            != schedule
                .metadata
                .labels
                .as_ref()
                .and_then(|labels| labels.get(INSTANCE_LABEL))
    {
        return Ok(Settled::Done);
    }
    let conditions = crate::schedule_resource::reconcile_current_schedule(
        &mut tx,
        &org,
        &live,
        chrono::Utc::now(),
        true,
    )
    .await?;
    let waiting = conditions.iter().any(|condition| {
        condition.r#type == "Ready"
            && condition.status != "True"
            && matches!(
                condition.reason.as_str(),
                crate::schedule_resource::TARGET_NOT_FOUND
                    | crate::schedule_resource::TARGET_NOT_READY
            )
    });
    patch_observed_status(
        &api,
        &live.metadata,
        live.status.as_ref(),
        status_from(&conditions),
    )
    .await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    Ok(if waiting {
        Settled::Waiting
    } else {
        Settled::Done
    })
}

/// When a CR was created: the order its org's policies load in.
fn creation_time(policy: &Policy) -> chrono::DateTime<chrono::Utc> {
    policy
        .metadata
        .creation_timestamp
        .as_ref()
        .and_then(|time| chrono::DateTime::from_timestamp(time.0.as_second(), 0))
        .unwrap_or(chrono::DateTime::UNIX_EPOCH)
}

/// The `Ready=False` condition of `name` when an earlier CR of its org holds
/// one of its policy ids. `siblings` are the org's Policy CRs, `name`'s
/// included. They are ordered by creation time, then name, the order the
/// org's authorizer loads them in.
fn policy_id_conflict(name: &str, siblings: &[Policy]) -> Option<Condition> {
    let mut ordered: Vec<&Policy> = siblings.iter().collect();
    ordered.sort_by_key(|policy| (creation_time(policy), policy.name_any()));
    let pairs: Vec<(String, String)> = ordered
        .iter()
        .map(|policy| (policy.name_any(), policy.spec.text.clone()))
        .collect();
    let conflicts = match daimyo_authz::policy_conflicts(&pairs) {
        Ok(conflicts) => conflicts,
        // The schema is embedded in the build, so this only fails on a broken build.
        Err(err) => {
            return Some(Condition::new(
                "Ready",
                "False",
                "PolicyInvalid",
                format!("policy text is invalid: {err}"),
            ));
        }
    };
    conflicts
        .into_iter()
        .find(|conflict| conflict.name == name)
        .map(|conflict| {
            Condition::new(
                "Ready",
                "False",
                compile::reason::POLICY_ID_CONFLICT,
                format!(
                    "policy id `{}` is already claimed by `{}`; this policy is left out of the org's policy set",
                    conflict.policy_id, conflict.holder
                ),
            )
        })
}

fn ready_status(message: &str) -> Status {
    Status {
        conditions: vec![Condition::new(
            "Ready",
            "True",
            compile::reason::VALID,
            message,
        )],
    }
}

fn status_from(conditions: &[Condition]) -> Status {
    let mut status = Status::default();
    for condition in conditions {
        status.set(condition.clone());
    }
    status
}

/// Maps namespace `org-<org>` to the org (§6.1).
pub fn org_from_namespace(namespace: &str) -> Result<OrgName, ControllerError> {
    let Some(raw) = namespace.strip_prefix("org-") else {
        return Err(ControllerError::InvalidId {
            entity: "namespace",
            value: namespace.to_owned(),
            source: OrgName::new("-").unwrap_err(),
        });
    };
    let org = OrgName::new(raw).map_err(|source| ControllerError::InvalidId {
        entity: "namespace",
        value: namespace.to_owned(),
        source,
    })?;
    if config_namespace(&org) != namespace {
        return Err(ControllerError::InvalidId {
            entity: "namespace",
            value: namespace.to_owned(),
            source: OrgName::new("-").unwrap_err(),
        });
    }
    Ok(org)
}

/// A status document for a server-side apply against the status subresource.
#[derive(Debug, Serialize)]
struct StatusPatch<'a> {
    #[serde(rename = "apiVersion")]
    api_version: String,
    kind: String,
    metadata: ObjectMeta,
    status: &'a Status,
}

/// The status to write over `current`, or `None` when `current` already says
/// the same.
///
/// A desired condition whose status, reason and message match the current
/// condition of its type keeps the current `lastTransitionTime`, so
/// reconciling the same inputs again changes nothing and patches nothing.
fn status_update(current: Option<&Status>, mut desired: Status) -> Option<Status> {
    if let Some(current) = current {
        for condition in &mut desired.conditions {
            if let Some(previous) = current.get(&condition.r#type)
                && previous.status == condition.status
                && previous.reason == condition.reason
                && previous.message == condition.message
            {
                condition.last_transition_time = previous.last_transition_time;
            }
        }
    }
    (current != Some(&desired)).then_some(desired)
}

/// Server-side applies `desired` onto `name`'s status subresource unless
/// `current` (the object's status as last observed) already says the same.
/// Returns whether a patch was sent.
async fn patch_status<K>(
    api: &Api<K>,
    name: &str,
    current: Option<&Status>,
    desired: Status,
) -> Result<bool, kube::Error>
where
    K: kube::Resource<DynamicType = ()>
        + Clone
        + DeserializeOwned
        + std::fmt::Debug
        + Send
        + 'static,
{
    let metadata = ObjectMeta {
        name: Some(name.to_owned()),
        ..ObjectMeta::default()
    };
    apply_status(api, metadata, current, desired).await
}

/// [`patch_status`], refused with a conflict unless the object still has the
/// UID and resourceVersion of `observed`, the metadata `desired` was computed
/// from.
async fn patch_observed_status<K>(
    api: &Api<K>,
    observed: &ObjectMeta,
    current: Option<&Status>,
    desired: Status,
) -> Result<bool, kube::Error>
where
    K: kube::Resource<DynamicType = ()>
        + Clone
        + DeserializeOwned
        + std::fmt::Debug
        + Send
        + 'static,
{
    let metadata = ObjectMeta {
        name: observed.name.clone(),
        uid: observed.uid.clone(),
        resource_version: observed.resource_version.clone(),
        ..ObjectMeta::default()
    };
    apply_status(api, metadata, current, desired).await
}

async fn apply_status<K>(
    api: &Api<K>,
    metadata: ObjectMeta,
    current: Option<&Status>,
    desired: Status,
) -> Result<bool, kube::Error>
where
    K: kube::Resource<DynamicType = ()>
        + Clone
        + DeserializeOwned
        + std::fmt::Debug
        + Send
        + 'static,
{
    let Some(status) = status_update(current, desired) else {
        return Ok(false);
    };
    let name = metadata.name.clone().unwrap_or_default();
    let patch = StatusPatch {
        api_version: K::api_version(&()).to_string(),
        kind: K::kind(&()).to_string(),
        metadata,
        status: &status,
    };
    let params = PatchParams::apply("daimyo-config").force();
    api.patch_status(&name, &params, &Patch::Apply(&patch))
        .await
        .map(|_: K| true)
}

fn is_conflict(error: &kube::Error) -> bool {
    matches!(error, kube::Error::Api(status) if status.code == 409)
}

/// Materializes non-NATS typed `Agent.spec.triggers` into `event_subscriptions`
/// (and fences stale rows by retained ID so target/key edits never leave old
/// rows active — H9; digests only the grant used by each trigger — H10).
async fn sync_agent_spec_triggers(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org: &OrgName,
    agent_name: &str,
    agent: &AgentSpec,
) -> Result<(), ControllerError> {
    let created_by = format!("controller:agent:{agent_name}");
    let owner_sub = format!("trigger:{}/{}", agent.project, agent_name);
    let owner_principal = daimyo_types::principal::Principal::Service {
        org: org.clone(),
        id: owner_sub.clone(),
    };
    let owner_json = serde_json::to_value(&owner_principal).map_err(|e| {
        daimyo_store::StoreError::InvalidValue {
            entity: "agent trigger principal",
            value: e.to_string(),
        }
    })?;
    let mut keep_ids = Vec::new();
    let now = chrono::Utc::now();

    for (idx, trigger) in agent.triggers.iter().enumerate() {
        let resolved =
            trigger
                .resolved_source()
                .map_err(|err| daimyo_store::StoreError::InvalidValue {
                    entity: "agent trigger source",
                    value: err,
                })?;
        if resolved.nats_subject().is_some() {
            continue;
        }
        let src_json = serde_json::to_value(&resolved).map_err(|e| {
            daimyo_store::StoreError::InvalidValue {
                entity: "agent trigger source json",
                value: e.to_string(),
            }
        })?;
        let raw_name = format!("spec-{idx}-{}", trigger.operation);
        let sub_name: String = raw_name
            .to_ascii_lowercase()
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '-'
                }
            })
            .take(64)
            .collect();
        let (target_kind, target_ref) = if let Some(ref session) = trigger.session {
            (
                "session",
                serde_json::json!({
                    "agent": agent_name,
                    "operation": trigger.operation,
                    "session": session,
                    "grantsFrom": agent_name,
                }),
            )
        } else if let Some(ref swarm) = trigger.swarm {
            (
                "swarm",
                serde_json::json!({
                    "agent": agent_name,
                    "operation": trigger.operation,
                    "swarm": swarm,
                    "grantsFrom": agent_name,
                }),
            )
        } else {
            (
                "agent_operation",
                serde_json::json!({
                    "agent": agent_name,
                    "operation": trigger.operation,
                    "grantsFrom": agent_name,
                }),
            )
        };
        let target_ref_key = daimyo_types::trigger_source::canonical_json_digest(&target_ref);
        let policy_json = trigger
            .heartbeat
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .ok()
            .flatten();
        let expires_at = trigger.heartbeat.as_ref().and_then(|h| h.expires_at);
        // Digest only the grant(s) referenced by this trigger so unrelated grant edits
        // never reset cursors or re-emit observed baselines (H10).
        let used_grant_name = match &resolved {
            daimyo_types::trigger_source::TriggerSource::McpEvent(ev) => Some(ev.grant.as_str()),
            daimyo_types::trigger_source::TriggerSource::ObservedRead(obs) => match &obs.reader {
                daimyo_types::trigger_source::ObservedReader::Mcp { grant, .. }
                | daimyo_types::trigger_source::ObservedReader::Http { grant, .. } => {
                    Some(grant.as_str())
                }
            },
            _ => None,
        };
        let auth_eq = if let Some(gn) = used_grant_name {
            let grant_val = agent
                .grants
                .iter()
                .find(|g| g.name == gn)
                .map(|g| serde_json::to_value(g).unwrap_or(serde_json::Value::Null))
                .unwrap_or(serde_json::Value::Null);
            let dg = daimyo_types::trigger_source::canonical_json_digest(&grant_val);
            format!("{owner_sub}|{agent_name}|{dg}")
        } else {
            owner_sub.clone()
        };
        let reader_key = daimyo_store::event_subscriptions::compute_reader_key(
            org.as_str(),
            &auth_eq,
            &src_json,
            target_kind,
            "incremental",
        );
        let sub_id = format!(
            "spec_{}",
            &daimyo_types::trigger_source::canonical_json_digest(&serde_json::json!([
                org.as_str(),
                created_by,
                sub_name,
                now.timestamp_nanos_opt().unwrap_or_default(),
            ]))[..21]
        );
        match daimyo_store::event_subscriptions::upsert(
            tx,
            &daimyo_store::event_subscriptions::UpsertEventSubscription {
                id: &sub_id,
                org_id: org.as_str(),
                project: agent.project.as_str(),
                name: &sub_name,
                owner_sub: &owner_sub,
                owner_principal: &owner_json,
                created_by: &created_by,
                target_kind,
                target_ref: &target_ref,
                target_ref_key: &target_ref_key,
                source: &src_json,
                reader_key: &reader_key,
                filter: trigger.filter.as_deref(),
                input_expr: trigger.input.as_deref(),
                policy: policy_json.as_ref(),
                expires_at,
                next_check_at: Some(now),
                expected_revision: None,
                bound_agent: Some(agent_name),
                bound_task_id: None,
                max_per_owner: 256,
                max_per_agent: Some(256),
            },
        )
        .await?
        {
            daimyo_store::event_subscriptions::UpsertResult::Saved { row, .. } => {
                keep_ids.push(row.id);
            }
            daimyo_store::event_subscriptions::UpsertResult::LimitReached => {
                return Err(daimyo_store::StoreError::InvalidValue {
                    entity: "agent trigger subscription",
                    value: "maximum runtime subscriptions reached for agent".to_owned(),
                }
                .into());
            }
            daimyo_store::event_subscriptions::UpsertResult::RevisionConflict { actual } => {
                return Err(daimyo_store::StoreError::InvalidValue {
                    entity: "agent trigger subscription",
                    value: format!("revision conflict ({actual})"),
                }
                .into());
            }
        }
    }
    if !keep_ids.is_empty() {
        let _ = daimyo_store::log_wake::notify_work(tx, "observations").await;
    }
    daimyo_store::event_subscriptions::delete_stale_controller_trigger_ids(
        tx,
        org.as_str(),
        &created_by,
        &keep_ids,
    )
    .await?;
    Ok(())
}

/// Materializes non-NATS typed `Workflow.spec.triggers` into `event_subscriptions`
/// (preserving CEL `key`, `cooldown`, `onOverlap`, `signalName` — H1 — and
/// fencing stale rows by retained ID — H9).
async fn sync_workflow_spec_triggers(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org: &OrgName,
    project: &str,
    workflow_name: &str,
    triggers: &[daimyo_types::crd::WorkflowTrigger],
) -> Result<(), ControllerError> {
    let created_by = format!("controller:workflow:{workflow_name}");
    let owner_sub = format!("trigger:workflow:{project}/{workflow_name}");
    let owner_principal = daimyo_types::principal::Principal::Service {
        org: org.clone(),
        id: owner_sub.clone(),
    };
    let owner_json = serde_json::to_value(&owner_principal).map_err(|e| {
        daimyo_store::StoreError::InvalidValue {
            entity: "workflow trigger principal",
            value: e.to_string(),
        }
    })?;
    let mut keep_ids = Vec::new();
    let now = chrono::Utc::now();

    for (idx, trigger) in triggers.iter().enumerate() {
        let resolved =
            trigger
                .resolved_source()
                .map_err(|err| daimyo_store::StoreError::InvalidValue {
                    entity: "workflow trigger source",
                    value: err,
                })?;
        if resolved.nats_subject().is_some() {
            continue;
        }
        let src_json = serde_json::to_value(&resolved).map_err(|e| {
            daimyo_store::StoreError::InvalidValue {
                entity: "workflow trigger source json",
                value: e.to_string(),
            }
        })?;
        let sub_name = format!("spec-{idx}");
        let target_ref = serde_json::json!({
            "workflow": workflow_name,
            "key": trigger.key,
            "signalName": trigger.signal_name,
            "onOverlap": trigger.on_overlap,
            "cooldown": trigger.cooldown,
        });
        let target_ref_key = daimyo_types::trigger_source::canonical_json_digest(&target_ref);
        let policy_json = trigger
            .heartbeat
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .ok()
            .flatten();
        let expires_at = trigger.heartbeat.as_ref().and_then(|h| h.expires_at);
        let reader_key = daimyo_store::event_subscriptions::compute_reader_key(
            org.as_str(),
            &owner_sub,
            &src_json,
            "workflow",
            "incremental",
        );
        let sub_id = format!(
            "spec_{}",
            &daimyo_types::trigger_source::canonical_json_digest(&serde_json::json!([
                org.as_str(),
                created_by,
                sub_name,
                now.timestamp_nanos_opt().unwrap_or_default(),
            ]))[..21]
        );
        match daimyo_store::event_subscriptions::upsert(
            tx,
            &daimyo_store::event_subscriptions::UpsertEventSubscription {
                id: &sub_id,
                org_id: org.as_str(),
                project,
                name: &sub_name,
                owner_sub: &owner_sub,
                owner_principal: &owner_json,
                created_by: &created_by,
                target_kind: "workflow",
                target_ref: &target_ref,
                target_ref_key: &target_ref_key,
                source: &src_json,
                reader_key: &reader_key,
                filter: trigger.filter.as_deref(),
                input_expr: trigger.input.as_deref(),
                policy: policy_json.as_ref(),
                expires_at,
                next_check_at: Some(now),
                expected_revision: None,
                bound_agent: None,
                bound_task_id: None,
                max_per_owner: 256,
                max_per_agent: None,
            },
        )
        .await?
        {
            daimyo_store::event_subscriptions::UpsertResult::Saved { row, .. } => {
                keep_ids.push(row.id);
            }
            daimyo_store::event_subscriptions::UpsertResult::LimitReached => {
                return Err(daimyo_store::StoreError::InvalidValue {
                    entity: "workflow trigger subscription",
                    value: "maximum runtime subscriptions reached for workflow".to_owned(),
                }
                .into());
            }
            daimyo_store::event_subscriptions::UpsertResult::RevisionConflict { actual } => {
                return Err(daimyo_store::StoreError::InvalidValue {
                    entity: "workflow trigger subscription",
                    value: format!("revision conflict ({actual})"),
                }
                .into());
            }
        }
    }
    if !keep_ids.is_empty() {
        let _ = daimyo_store::log_wake::notify_work(tx, "observations").await;
    }
    daimyo_store::event_subscriptions::delete_stale_controller_trigger_ids(
        tx,
        org.as_str(),
        &created_by,
        &keep_ids,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::gate_moved;
    use std::collections::BTreeMap;

    use chrono::{Duration, Utc};
    use daimyo_types::crd::{Agent, AgentSpec, Condition, Org, RevisionRef, Status};
    use futures::StreamExt;
    use http::{Request, Response, StatusCode};
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
    use kube::client::Body;
    use kube::runtime::watcher::Event;
    use serde_json::{Value, json};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::mpsc;

    use super::{
        INSTANCE_LABEL, Instant, ORG_FINALIZER, RETRY_INITIAL, RETRY_MAX, Settled, WatchQueue,
        compile, ensure_org_finalizer, finish_org_deletion, gate_org, instance_selector,
        report_invalid, retry_delay, status_update, waits_on_dependency, watch_events,
        watcher_config,
    };
    use crate::watched::Watched;

    fn agent(instance: Option<&str>, uid: &str, generation: i64) -> Agent {
        let spec: AgentSpec =
            serde_json::from_value(serde_json::json!({"project": "marrow"})).expect("agent spec");
        let mut agent = Agent::new("echo", spec);
        agent.metadata = ObjectMeta {
            name: Some("echo".to_owned()),
            namespace: Some("org-seven30".to_owned()),
            uid: Some(uid.to_owned()),
            generation: Some(generation),
            resource_version: Some("1".to_owned()),
            labels: instance
                .map(|instance| BTreeMap::from([(INSTANCE_LABEL.to_owned(), instance.to_owned())])),
            ..ObjectMeta::default()
        };
        agent
    }

    fn ready(message: &str) -> Status {
        Status {
            conditions: vec![Condition::new("Ready", "True", "Valid", message)],
        }
    }

    #[test]
    fn watcher_config_selects_the_instance_label() {
        let config = watcher_config("daimyo-e2e-abc").expect("valid instance");
        assert_eq!(
            config.label_selector.as_deref(),
            Some("daimyo.shdr.ch/instance=daimyo-e2e-abc")
        );
        assert_eq!(
            instance_selector("daimyo").expect("valid"),
            "daimyo.shdr.ch/instance=daimyo"
        );
        for invalid in ["", "-daimyo", "daimyo-", "a,b", "a=b", &"x".repeat(64)] {
            assert!(
                watcher_config(invalid).is_err(),
                "{invalid:?} is not a label value"
            );
        }
    }

    #[test]
    fn status_only_update_is_not_reconciled_again() {
        let now = Instant::now();
        let mut queue = WatchQueue::new("daimyo");
        let first = agent(Some("daimyo"), "uid-1", 1);
        let run = queue
            .observe(first.clone())
            .expect("first event reconciles");
        queue.settle(run, Some(Settled::Done), now);

        // Our own status patch: new resourceVersion and status, same generation.
        let mut patched = first.clone();
        patched.metadata.resource_version = Some("2".to_owned());
        patched.status = Some(ready("agent reconciled"));
        assert!(
            queue.observe(patched).is_none(),
            "a status-only update must not reconcile"
        );
        assert_eq!(queue.next_due(), None, "nothing is scheduled");

        // A spec change bumps the generation.
        let changed = agent(Some("daimyo"), "uid-1", 2);
        let run = queue.observe(changed.clone()).expect("new generation");
        queue.settle(run, Some(Settled::Done), now);
        assert!(queue.observe(changed.clone()).is_none());

        // A recreated object is new even at a generation seen before.
        assert!(queue.observe(agent(Some("daimyo"), "uid-2", 2)).is_some());

        // A deleted object is forgotten.
        queue.delete(&changed);
        assert!(queue.observe(changed).is_some());
    }

    #[test]
    fn other_instances_and_unlabelled_objects_are_ignored() {
        let mut queue = WatchQueue::new("daimyo");
        assert!(queue.observe(agent(None, "uid-1", 1)).is_none());
        assert!(
            queue
                .observe(agent(Some("daimyo-e2e-abc"), "uid-1", 1))
                .is_none()
        );
        let mut elsewhere = agent(Some("daimyo"), "uid-1", 1);
        elsewhere.metadata.namespace = Some("default".to_owned());
        assert!(queue.observe(elsewhere).is_none());
    }

    /// The aether regression: an Agent compiled before its ConfigBundle was
    /// mirrored settled `BundleVersionMissing` and was never revisited.
    #[test]
    fn waiting_on_a_dependency_is_retried_with_backoff_until_done() {
        let t0 = Instant::now();
        let mut queue = WatchQueue::new("daimyo");
        let first = agent(Some("daimyo"), "uid-1", 1);
        let run = queue.observe(first.clone()).expect("first event");
        queue.settle(run, Some(Settled::Waiting), t0);
        assert_eq!(queue.next_due(), Some(t0 + RETRY_INITIAL));

        // Our own BundleVersionMissing status patch neither reconciles at
        // once nor resets the backoff; the retry sees the fresh status.
        let mut patched = first.clone();
        patched.metadata.resource_version = Some("2".to_owned());
        patched.status = Some(Status {
            conditions: vec![Condition::new(
                "Ready",
                "False",
                compile::reason::BUNDLE_VERSION_MISSING,
                "bundle echo has no version 1",
            )],
        });
        assert!(queue.observe(patched.clone()).is_none());
        assert_eq!(queue.next_due(), Some(t0 + RETRY_INITIAL));

        assert!(queue.take_due(t0).is_empty(), "not due yet");
        let due = queue.take_due(t0 + RETRY_INITIAL);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].status, patched.status);

        // Still waiting: the delay doubles.
        let t1 = t0 + RETRY_INITIAL;
        queue.settle(due[0].clone(), Some(Settled::Waiting), t1);
        assert_eq!(queue.next_due(), Some(t1 + RETRY_INITIAL * 2));

        // The bundle landed: the retry settles Done and the generation is
        // now reconciled, so the next status-only event is skipped.
        let t2 = t1 + RETRY_INITIAL * 2;
        let due = queue.take_due(t2);
        assert_eq!(due.len(), 1);
        queue.settle(due[0].clone(), Some(Settled::Done), t2);
        assert_eq!(queue.next_due(), None);
        assert!(queue.observe(patched).is_none());
    }

    #[tokio::test]
    async fn live_agent_labels_mirror_without_changing_the_spec_generation_or_revision() {
        let base = std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL");
        let owner = daimyo_store::create_test_database(&base).await.unwrap();
        daimyo_store::Store::migrate(&owner).await.unwrap();
        let store = daimyo_store::Store::connect(&owner, &owner).await.unwrap();
        let mut object = agent(Some("daimyo"), "uid-1", 1);
        let schedules = json!({"apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": "ScheduleList", "metadata": {}, "items": []});
        let config = super::ControllerConfig::default();
        let mut initial_revision = None;
        for thread_operation in [None, Some("chat"), None] {
            let labels = object.metadata.labels.as_mut().unwrap();
            if let Some(operation) = thread_operation {
                labels.insert("orion.shdr.ch/thread".to_owned(), operation.to_owned());
            } else {
                labels.remove("orion.shdr.ch/thread");
            }
            let response = serde_json::to_value(&object).unwrap();
            let (client, _requests) = scripted(vec![response.clone(), response, schedules.clone()]);
            super::apply_agent(&store, client, &object, &config)
                .await
                .unwrap();
            let mut tx = store.engine_tx().await.unwrap();
            let row = daimyo_store::agents::get(&mut tx, "seven30", "echo")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.labels, *object.metadata.labels.as_ref().unwrap());
            assert_eq!(row.generation, 1);
            assert_eq!(row.spec, serde_json::to_value(&object.spec).unwrap());
            if let Some(revision) = &initial_revision {
                assert_eq!(
                    &row.next_revision, revision,
                    "labels do not compile a new revision"
                );
            } else {
                initial_revision = Some(row.next_revision);
            }
            tx.commit().await.unwrap();
        }
    }

    #[tokio::test]
    async fn dependency_refresh_does_not_overwrite_newer_same_generation_labels() {
        let base = std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL");
        let owner = daimyo_store::create_test_database(&base).await.unwrap();
        daimyo_store::Store::migrate(&owner).await.unwrap();
        let store = daimyo_store::Store::connect(&owner, &owner).await.unwrap();
        let stale = agent(Some("daimyo"), "uid-1", 1);
        let mut current = stale.clone();
        current
            .metadata
            .labels
            .as_mut()
            .unwrap()
            .insert("orion.shdr.ch/thread".to_owned(), "chat".to_owned());
        let response = serde_json::to_value(&current).unwrap();
        let schedules = json!({"apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": "ScheduleList", "metadata": {}, "items": []});
        let (client, _requests) = scripted(vec![
            response.clone(),
            response.clone(),
            schedules.clone(),
            response.clone(),
            response,
            schedules,
        ]);
        let config = super::ControllerConfig::default();
        super::apply_agent(&store, client.clone(), &current, &config)
            .await
            .unwrap();
        super::reconcile_live_agent(&store, client, &stale, &config)
            .await
            .unwrap();
        let mut tx = store.engine_tx().await.unwrap();
        let row = daimyo_store::agents::get(&mut tx, "seven30", "echo")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.labels, *current.metadata.labels.as_ref().unwrap());
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn reserved_agent_cr_cannot_replace_platform_labels() {
        let base = std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL");
        let owner = daimyo_store::create_test_database(&base).await.unwrap();
        daimyo_store::Store::migrate(&owner).await.unwrap();
        let store = daimyo_store::Store::connect(&owner, &owner).await.unwrap();
        for name in [
            crate::platform::RUNNER_AGENT,
            crate::platform::DREAMER_AGENT,
        ] {
            let mut object = agent(Some("daimyo"), "uid-1", 1);
            object.metadata.name = Some(name.to_owned());
            object
                .metadata
                .labels
                .as_mut()
                .unwrap()
                .insert("orion.shdr.ch/thread".to_owned(), "chat".to_owned());
            let mut tx = store.engine_tx().await.unwrap();
            daimyo_store::agents::upsert(
                &mut tx,
                "seven30",
                "platform",
                name,
                &json!({}),
                1,
                daimyo_store::mirror::Origin::Platform,
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
            let (client, _requests) = scripted(vec![
                serde_json::to_value(&object).unwrap(),
                serde_json::to_value(&object).unwrap(),
                json!({"apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": "ScheduleList", "metadata": {}, "items": []}),
            ]);
            super::apply_agent(&store, client, &object, &super::ControllerConfig::default())
                .await
                .unwrap();
            let mut tx = store.engine_tx().await.unwrap();
            let row = daimyo_store::agents::get(&mut tx, "seven30", name)
                .await
                .unwrap()
                .unwrap();
            assert!(row.labels.is_empty(), "reserved CR cannot label {name}");
            assert_eq!(row.project, "platform");
            tx.commit().await.unwrap();
        }
    }

    #[test]
    fn label_only_changes_reconcile_without_a_new_generation() {
        let mut queue = WatchQueue::new("daimyo");
        let mut object = agent(Some("daimyo"), "uid-1", 1);
        let first = queue.observe(object.clone()).expect("initial reconcile");
        queue.settle(first, Some(Settled::Done), Instant::now());
        object
            .metadata
            .labels
            .as_mut()
            .unwrap()
            .insert("orion.shdr.ch/thread".to_owned(), "chat".to_owned());
        let changed = queue
            .observe(object.clone())
            .expect("label-only edit reconciles");
        queue.settle(changed, Some(Settled::Done), Instant::now());
        assert!(
            queue.observe(object.clone()).is_none(),
            "unchanged labels skip"
        );
        object
            .metadata
            .labels
            .as_mut()
            .unwrap()
            .remove("orion.shdr.ch/thread");
        assert!(queue.observe(object).is_some(), "label removal reconciles");
    }

    #[test]
    fn a_failed_or_waiting_object_is_replaced_by_its_next_generation() {
        let t0 = Instant::now();
        let mut queue = WatchQueue::new("daimyo");
        let run = queue
            .observe(agent(Some("daimyo"), "uid-1", 1))
            .expect("first");
        queue.settle(run, None, t0);
        assert!(queue.next_due().is_some());
        let run = queue
            .observe(agent(Some("daimyo"), "uid-1", 2))
            .expect("a new generation reconciles at once");
        assert_eq!(queue.next_due(), None, "the stale retry is dropped");
        queue.settle(run, Some(Settled::Done), t0);
        assert_eq!(queue.next_due(), None);
    }

    #[test]
    fn retry_delay_doubles_up_to_the_cap() {
        assert_eq!(retry_delay(1), RETRY_INITIAL);
        assert_eq!(retry_delay(2), RETRY_INITIAL * 2);
        assert_eq!(retry_delay(3), RETRY_INITIAL * 4);
        assert_eq!(retry_delay(40), RETRY_MAX);
    }

    #[test]
    fn missing_dependencies_wait_and_spec_errors_do_not() {
        let missing = [
            Condition::new(
                "Compiled",
                "False",
                compile::reason::BUNDLE_VERSION_MISSING,
                "revision failed validation",
            ),
            Condition::new(
                "Ready",
                "False",
                compile::reason::BUNDLE_VERSION_MISSING,
                "no version",
            ),
        ];
        assert!(waits_on_dependency(&missing));
        for reason in [
            compile::reason::SCHEMA_REF_MISSING,
            compile::reason::PROMPT_REF_MISSING,
            compile::reason::HARNESS_IMAGE_MISSING,
        ] {
            assert!(waits_on_dependency(&[Condition::new(
                "Ready", "False", reason, "missing"
            )]));
        }
        assert!(!waits_on_dependency(&[Condition::new(
            "Ready",
            "False",
            compile::reason::IMAGE_NOT_DIGEST,
            "tag"
        )]));
        assert!(!waits_on_dependency(&[Condition::new(
            "Ready",
            "False",
            compile::reason::ATTESTATION_MISSING,
            "the attestation recheck handles this"
        )]));
        assert!(!waits_on_dependency(&[Condition::new(
            "Ready", "True", "Valid", "ready"
        )]));
    }

    #[test]
    fn reconciling_the_same_inputs_twice_patches_once() {
        let first = status_update(None, ready("revision is ready")).expect("first patch");
        // The second reconcile builds fresh conditions stamped later.
        let mut again = ready("revision is ready");
        again.conditions[0].last_transition_time = Utc::now() + Duration::seconds(5);
        assert_eq!(status_update(Some(&first), again), None);
    }

    #[test]
    fn a_changed_condition_is_patched_with_a_new_transition_time() {
        let mut current = ready("revision is ready");
        current.conditions[0].last_transition_time = Utc::now() - Duration::hours(1);
        let then = current.conditions[0].last_transition_time;
        let desired = Status {
            conditions: vec![
                Condition::new("Compiled", "True", "Valid", "revision compiled"),
                Condition::new("Ready", "False", "AttestationMissing", "no attestation"),
            ],
        };
        let patch = status_update(Some(&current), desired).expect("changed");
        assert_ne!(patch.conditions[1].last_transition_time, then);

        // An unchanged condition keeps its time while another one changes.
        let desired = Status {
            conditions: vec![
                Condition::new("Ready", "True", "Valid", "revision is ready"),
                Condition::new("Compiled", "True", "Valid", "revision compiled"),
            ],
        };
        let patch = status_update(Some(&current), desired).expect("a condition was added");
        assert_eq!(patch.conditions[0].last_transition_time, then);
    }

    /// I3-01: the agent a gate notification names is selected whatever its
    /// `Ready` reason. A revision revoked after it was ready still reads
    /// `Ready=True`, so selection by the waiting reasons alone never reached it.
    #[test]
    fn a_gate_notification_selects_the_agent_it_names() {
        let mut revoked = agent(Some("qa"), "uid-1", 1);
        revoked.status = Some(Status {
            conditions: vec![Condition::new(
                "Ready",
                "True",
                "Valid",
                "revision is ready",
            )],
        });
        assert!(gate_moved(&revoked, "seven30/echo"));
        assert!(!gate_moved(&revoked, "seven30/other"));
        assert!(!gate_moved(&revoked, "other-org/echo"));
    }

    /// A kube client answering requests with `responses` in order (then
    /// 404s), recording each request as `METHOD uri body`.
    pub(crate) fn scripted(
        responses: Vec<Value>,
    ) -> (kube::Client, mpsc::UnboundedReceiver<String>) {
        let (service, mut handle) = tower_test::mock::pair::<Request<Body>, Response<Body>>();
        handle.allow(64);
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut responses = responses.into_iter();
            while let Some((request, send)) = handle.next_request().await {
                let line = format!("{} {}", request.method(), request.uri());
                let body = request.into_body().collect_bytes().await.unwrap();
                let _ = tx.send(format!("{line} {}", String::from_utf8_lossy(&body)));
                let (status, body) = match responses.next() {
                    Some(body) => (
                        body.get("code")
                            .and_then(Value::as_u64)
                            .and_then(|code| StatusCode::from_u16(code as u16).ok())
                            .unwrap_or(StatusCode::OK),
                        body,
                    ),
                    None => (
                        StatusCode::NOT_FOUND,
                        json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "NotFound", "code": 404}),
                    ),
                };
                send.send_response(
                    Response::builder()
                        .status(status)
                        .body(Body::from(serde_json::to_vec(&body).unwrap()))
                        .unwrap(),
                );
            }
        });
        (kube::Client::new(service, "default"), rx)
    }

    /// An `Org` as the cluster holds it: labelled with `instance` when given,
    /// with `finalizers`, the confirm annotation `confirm` when given, and
    /// deleting when `deleting`.
    fn org_json(
        name: &str,
        instance: Option<&str>,
        finalizers: &[&str],
        confirm: Option<&str>,
        deleting: bool,
    ) -> Value {
        let mut metadata = json!({
            "name": name,
            "uid": "org-uid",
            "generation": 3,
            "resourceVersion": "7",
            "finalizers": finalizers,
        });
        if let Some(instance) = instance {
            metadata["labels"] = json!({"daimyo.shdr.ch/instance": instance});
        }
        if let Some(confirm) = confirm {
            metadata["annotations"] = json!({"daimyo.shdr.ch/confirm-delete": confirm});
        }
        if deleting {
            metadata["deletionTimestamp"] = json!("2026-10-11T08:00:00Z");
        }
        json!({
            "apiVersion": "daimyo.shdr.ch/v1alpha1",
            "kind": "Org",
            "metadata": metadata,
            "spec": {
                "issuers": [],
                "namespaces": {"config": "org-seven30", "tasks": "seven30-tasks"},
                "storage": {"bucket": "daimyo"},
                "secrets": {"openbaoPath": "orgs/seven30"},
            },
        })
    }

    fn org_at(json: Value) -> Org {
        serde_json::from_value(json).expect("org")
    }

    #[test]
    fn token_exchange_rules_into_daimyo_or_with_an_empty_side_are_not_ready() {
        let org_with = |rules: Value| {
            let mut json = org_json("seven30", None, &[], None, false);
            json["spec"]["tokenExchange"] = rules;
            org_at(json)
        };
        let absent = org_at(org_json("seven30", None, &[], None, false));
        assert!(super::validate_org_token_exchange(&absent.spec).is_none());
        let valid = org_with(json!([{"from": "meridian", "to": ["deskplane", "pop"]}]));
        assert!(super::validate_org_token_exchange(&valid.spec).is_none());

        let invalid = org_with(json!([
            {"from": "meridian", "to": ["pop"]},
            {"from": "meridian", "to": ["daimyo"]},
            {"from": "", "to": ["pop"]},
            {"from": "meridian", "to": []},
        ]));
        let condition =
            super::validate_org_token_exchange(&invalid.spec).expect("the org is not ready");
        assert_eq!(condition.r#type, "Ready");
        assert_eq!(condition.status, "False");
        assert_eq!(condition.reason, compile::reason::TOKEN_EXCHANGE_INVALID);
        assert!(
            !condition.message.contains("tokenExchange[0]"),
            "the valid rule is not named: {}",
            condition.message
        );
        for index in 1..=3 {
            assert!(
                condition
                    .message
                    .contains(&format!("tokenExchange[{index}]")),
                "rule {index} is named: {}",
                condition.message
            );
        }
    }

    /// A `Policy` CR of org seven30's namespace.
    fn namespaced_policy() -> daimyo_types::crd::Policy {
        let mut policy = policy_at("baseline", 0, "permit(principal, action, resource);");
        policy.metadata.namespace = Some("org-seven30".to_owned());
        policy
    }

    fn not_found() -> Value {
        json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "NotFound", "code": 404})
    }

    #[tokio::test]
    async fn a_cr_of_an_org_another_install_serves_is_refused_and_never_applied() {
        let other = org_json(
            "seven30",
            Some("daimyo-e2e-6a2e0b51"),
            &[ORG_FINALIZER],
            None,
            false,
        );
        let policy = namespaced_policy();
        let (client, mut requests) = scripted(vec![other, serde_json::to_value(&policy).unwrap()]);
        let applied = Arc::new(AtomicBool::new(false));
        let flag = applied.clone();
        let apply = async move {
            flag.store(true, Ordering::SeqCst);
            Ok(Settled::Done)
        };
        let settled = gate_org(client, policy, "daimyo".to_owned(), apply)
            .await
            .expect("refused, not failed");
        assert_eq!(settled, Settled::Waiting);
        assert!(!applied.load(Ordering::SeqCst), "nothing is mirrored");
        let get = requests.recv().await.unwrap();
        assert!(
            get.starts_with("GET /apis/daimyo.shdr.ch/v1alpha1/orgs/seven30"),
            "{get}"
        );
        let patch = requests.recv().await.unwrap();
        assert!(
            patch.starts_with(
                "PATCH /apis/daimyo.shdr.ch/v1alpha1/namespaces/org-seven30/policies/baseline/status?"
            ),
            "{patch}"
        );
        assert!(patch.contains(r#""reason":"OrgNotServed""#), "{patch}");
    }

    #[tokio::test]
    async fn a_cr_of_an_absent_org_is_refused_and_never_applied() {
        let policy = namespaced_policy();
        let (client, mut requests) =
            scripted(vec![not_found(), serde_json::to_value(&policy).unwrap()]);
        let applied = Arc::new(AtomicBool::new(false));
        let flag = applied.clone();
        let apply = async move {
            flag.store(true, Ordering::SeqCst);
            Ok(Settled::Done)
        };
        let settled = gate_org(client, policy, "daimyo".to_owned(), apply)
            .await
            .expect("refused, not failed");
        assert_eq!(settled, Settled::Waiting);
        assert!(!applied.load(Ordering::SeqCst), "nothing is mirrored");
        let _get = requests.recv().await.unwrap();
        let patch = requests.recv().await.unwrap();
        assert!(patch.contains(r#""reason":"OrgNotServed""#), "{patch}");
    }

    #[tokio::test]
    async fn a_cr_of_an_org_this_install_serves_is_applied() {
        let served = org_json(
            "seven30",
            Some("daimyo-test"),
            &[ORG_FINALIZER],
            None,
            false,
        );
        let policy = namespaced_policy();
        let (client, mut requests) = scripted(vec![served]);
        let applied = Arc::new(AtomicBool::new(false));
        let flag = applied.clone();
        let apply = async move {
            flag.store(true, Ordering::SeqCst);
            Ok(Settled::Done)
        };
        let settled = gate_org(client, policy, "daimyo-test".to_owned(), apply)
            .await
            .expect("applied");
        assert_eq!(settled, Settled::Done);
        assert!(applied.load(Ordering::SeqCst));
        let _get = requests.recv().await.unwrap();
        assert!(requests.try_recv().is_err(), "only the org is read");
    }

    #[tokio::test]
    async fn a_deleting_org_without_the_confirmation_is_blocked_and_keeps_its_finalizer() {
        for confirm in [None, Some("seven3O")] {
            let deleting = org_json(
                "seven30",
                Some("daimyo-test"),
                &[ORG_FINALIZER],
                confirm,
                true,
            );
            let (client, mut requests) = scripted(vec![deleting.clone()]);
            let settled = finish_org_deletion(client, &org_at(deleting))
                .await
                .expect("blocked, not failed");
            assert_eq!(settled, Settled::Waiting);
            let patch = requests.recv().await.unwrap();
            assert!(
                patch.starts_with("PATCH /apis/daimyo.shdr.ch/v1alpha1/orgs/seven30/status?"),
                "{patch}"
            );
            assert!(patch.contains(r#""reason":"DeleteBlocked""#), "{patch}");
            assert!(
                patch.contains("daimyo.shdr.ch/confirm-delete=seven30"),
                "the message names the annotation: {patch}"
            );
            assert!(requests.try_recv().is_err(), "the finalizer is not dropped");
        }
    }

    #[tokio::test]
    async fn a_deleting_org_with_the_confirmation_drops_its_finalizer() {
        let deleting = org_json(
            "seven30",
            Some("daimyo-test"),
            &[ORG_FINALIZER, "other.example/keep"],
            Some("seven30"),
            true,
        );
        let (client, mut requests) = scripted(vec![deleting.clone()]);
        let settled = finish_org_deletion(client, &org_at(deleting))
            .await
            .expect("the delete proceeds");
        assert_eq!(settled, Settled::Done);
        let patch = requests.recv().await.unwrap();
        assert!(
            patch.starts_with("PATCH /apis/daimyo.shdr.ch/v1alpha1/orgs/seven30?"),
            "{patch}"
        );
        assert!(
            patch.contains(r#""finalizers":["other.example/keep"]"#),
            "only the controller's finalizer goes: {patch}"
        );
        assert!(patch.contains(r#""resourceVersion":"7""#), "{patch}");
    }

    #[tokio::test]
    async fn an_org_gets_the_finalizer_once() {
        let bare = org_json("seven30", Some("daimyo-test"), &[], None, false);
        let (client, mut requests) = scripted(vec![bare.clone()]);
        ensure_org_finalizer(client, &org_at(bare))
            .await
            .expect("the finalizer is added");
        let patch = requests.recv().await.unwrap();
        assert!(
            patch.contains(r#""finalizers":["daimyo.shdr.ch/org"]"#),
            "{patch}"
        );

        let held = org_json(
            "seven30",
            Some("daimyo-test"),
            &[ORG_FINALIZER],
            None,
            false,
        );
        let (client, mut requests) = scripted(vec![]);
        ensure_org_finalizer(client, &org_at(held))
            .await
            .expect("already held");
        assert!(requests.try_recv().is_err(), "no patch when it is held");
    }

    #[test]
    fn a_delete_request_that_keeps_the_generation_is_reconciled() {
        let live = org_at(org_json(
            "seven30",
            Some("daimyo-test"),
            &[ORG_FINALIZER],
            None,
            false,
        ));
        let deleting = org_at(org_json(
            "seven30",
            Some("daimyo-test"),
            &[ORG_FINALIZER],
            None,
            true,
        ));
        let mut queue = WatchQueue::new("daimyo-test");
        assert!(queue.observe(live.clone()).is_some());
        queue.settle(live, Some(Settled::Done), Instant::now());
        assert!(
            queue.observe(deleting).is_some(),
            "a deletion at the same generation must reconcile"
        );
    }

    async fn reconcile_configmap_script(map: Value, resolved: bool) {
        let url =
            std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL is set");
        let owner = daimyo_store::create_test_database(&url).await.unwrap();
        daimyo_store::Store::migrate(&owner).await.unwrap();
        let store = daimyo_store::Store::connect(&owner, &owner).await.unwrap();
        let mut workflow = daimyo_types::crd::Workflow::new(
            "script-cm",
            serde_json::from_value(json!({
                "project": "marrow",
                "input": {"schema": {"type": "object"}},
                "script": {
                    "language": "python",
                    "source": {"configMap": "workflow-source", "key": "script.py"},
                    "phases": ["plan"],
                    "concurrency": 3
                }
            }))
            .unwrap(),
        );
        workflow.metadata.namespace = Some("org-seven30".to_owned());
        workflow.metadata.generation = Some(2);
        let original = serde_json::to_value(&workflow.spec).unwrap();
        let (client, mut requests) = scripted(vec![map, serde_json::to_value(&workflow).unwrap()]);
        let settled = super::apply_workflow(&store, client, &workflow)
            .await
            .unwrap();
        assert_eq!(
            settled,
            if resolved {
                Settled::Done
            } else {
                Settled::Waiting
            }
        );
        let get = requests.recv().await.unwrap();
        assert!(
            get.starts_with("GET /api/v1/namespaces/org-seven30/configmaps/workflow-source "),
            "{get}"
        );
        let patch = requests.recv().await.unwrap();
        let body: Value = serde_json::from_str(patch.splitn(3, ' ').nth(2).unwrap()).unwrap();
        let ready = &body["status"]["conditions"][0];
        assert_eq!(ready["type"], "Ready");
        assert_eq!(ready["status"], if resolved { "True" } else { "False" });
        assert_eq!(
            ready["reason"],
            if resolved {
                "Valid"
            } else {
                "SchemaRefMissing"
            }
        );
        if !resolved {
            assert_eq!(
                ready["message"],
                "script source configmap://workflow-source/script.py does not exist"
            );
        }
        let mut tx = store.engine_tx().await.unwrap();
        let mirrored = daimyo_store::workflows::get(&mut tx, "seven30", "script-cm")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(mirrored.generation, 2);
        assert_eq!(
            mirrored.not_ready_reason.as_deref(),
            if resolved {
                None
            } else {
                Some("script source configmap://workflow-source/script.py does not exist")
            }
        );
        let mut expected = original;
        if resolved {
            expected["script"]["source"] = json!({"code": "return input\n"});
        }
        assert_eq!(mirrored.spec, expected);
    }

    #[tokio::test]
    async fn configmap_script_source_is_mirrored_inline_and_ready() {
        reconcile_configmap_script(
            json!({
                "apiVersion": "v1", "kind": "ConfigMap",
                "metadata": {"name": "workflow-source"},
                "data": {"script.py": "return input\n"}
            }),
            true,
        )
        .await;
    }

    #[tokio::test]
    async fn missing_script_configmap_is_not_ready_and_names_reference() {
        reconcile_configmap_script(
            json!({
                "kind": "Status", "apiVersion": "v1", "status": "Failure",
                "reason": "NotFound", "code": 404
            }),
            false,
        )
        .await;
    }

    #[tokio::test]
    async fn missing_script_configmap_key_is_not_ready_and_names_reference() {
        reconcile_configmap_script(
            json!({
                "apiVersion": "v1", "kind": "ConfigMap",
                "metadata": {"name": "workflow-source"},
                "data": {"other.py": "return input\n"}
            }),
            false,
        )
        .await;
    }

    /// An agent of instance `daimyo-test` routing `stable` to `revision`.
    fn agent_json(name: &str, uid: &str, revision: Value) -> Value {
        let mut object = serde_json::to_value(agent(Some("daimyo-test"), uid, 1)).unwrap();
        object["metadata"]["name"] = json!(name);
        object["spec"]["endpoints"] = json!({"stable": {"revision": revision}});
        object
    }

    #[tokio::test]
    async fn an_undecodable_agent_does_not_stall_the_others() {
        let list = json!({
            "apiVersion": "daimyo.shdr.ch/v1alpha1",
            "kind": "AgentList",
            "metadata": {"resourceVersion": "10"},
            "items": [
                agent_json("one", "u1", json!("latest")),
                agent_json("bad", "u2", json!({"newest": true})),
                agent_json("two", "u3", json!("r-2")),
            ],
        });
        let (client, mut requests) = scripted(vec![list]);
        let mut events = Box::pin(watch_events::<Agent>(client, "daimyo-test").unwrap());
        let mut queue = WatchQueue::new("daimyo-test");
        let mut admitted = Vec::new();
        loop {
            match events.next().await.expect("the watch goes on") {
                Ok(Event::InitApply(object)) => admitted.extend(queue.observe(object)),
                Ok(Event::Init) => {}
                Ok(Event::InitDone) => break,
                other => panic!("the list must decode, got {other:?}"),
            }
        }
        let request = requests.recv().await.unwrap();
        assert!(
            request.starts_with("GET /apis/daimyo.shdr.ch/v1alpha1/agents?"),
            "{request}"
        );
        let mut valid = Vec::new();
        let mut invalid = Vec::new();
        for object in admitted {
            match object {
                Watched::Valid(agent) => valid.push(agent),
                Watched::Invalid(object) => invalid.push(object),
            }
        }
        let names: Vec<_> = valid
            .iter()
            .map(|agent| agent.metadata.name.as_deref().unwrap())
            .collect();
        assert_eq!(names, ["one", "two"], "the valid agents are reconciled");
        assert_eq!(
            valid[1].spec.endpoints["stable"].revision,
            RevisionRef::Pinned("r-2".parse().unwrap())
        );
        let [bad] = invalid.as_slice() else {
            panic!("one undecodable agent, got {invalid:?}")
        };
        assert_eq!(bad.metadata.name.as_deref(), Some("bad"));
        assert!(bad.error.contains("newest"), "{}", bad.error);
    }

    #[tokio::test]
    async fn an_undecodable_agent_is_reported_invalid_spec() {
        let mut bad = agent_json("bad", "u2", json!({"newest": true}));
        bad["metadata"]["generation"] = json!(52);
        bad["metadata"]["resourceVersion"] = json!("700");
        // An earlier spec of this object compiled.
        bad["status"] = json!({"conditions": [{"type": "Compiled", "status": "True",
            "reason": "Valid", "message": "revision compiled",
            "lastTransitionTime": "2026-01-01T00:00:00Z", "observedGeneration": 51}]});
        let Watched::Invalid(invalid) = Watched::<Agent>::decode(&bad) else {
            panic!("the agent must not decode")
        };
        let (client, mut requests) = scripted(vec![bad.clone(), bad.clone()]);
        report_invalid::<Agent>(client, &invalid)
            .await
            .expect("the status is patched");
        let get = requests.recv().await.unwrap();
        assert!(get.starts_with("GET "), "{get}");
        let request = requests.recv().await.unwrap();
        assert!(
            request.starts_with(
                "PATCH /apis/daimyo.shdr.ch/v1alpha1/namespaces/org-seven30/agents/bad/status?"
            ),
            "{request}"
        );
        for expected in [
            r#""type":"Ready""#,
            r#""status":"False""#,
            r#""reason":"InvalidSpec""#,
            "unknown field `newest`",
            r#""type":"Compiled""#,
            r#""observedGeneration":52"#,
            r#""uid":"u2""#,
            r#""resourceVersion":"700""#,
        ] {
            assert!(request.contains(expected), "{expected} in {request}");
        }
        assert!(!request.contains(r#""status":"True""#), "{request}");

        // The object that failed is gone or has moved on: nothing is written.
        for (field, value) in [("generation", json!(53)), ("uid", json!("u3"))] {
            let mut newer = bad.clone();
            newer["metadata"][field] = value;
            let (client, mut requests) = scripted(vec![newer]);
            report_invalid::<Agent>(client, &invalid).await.unwrap();
            requests.recv().await.unwrap();
            assert!(requests.try_recv().is_err(), "{field} changed");
        }
    }

    /// A `Policy` CR created `secs` seconds after the epoch, with Cedar `text`.
    fn policy_at(name: &str, secs: i64, text: &str) -> daimyo_types::crd::Policy {
        let mut policy = daimyo_types::crd::Policy::new(
            name,
            daimyo_types::crd::PolicySpec {
                project: None,
                text: text.to_owned(),
            },
        );
        policy.metadata.namespace = Some("org-seven30".to_owned());
        policy.metadata.creation_timestamp =
            Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
                k8s_openapi::jiff::Timestamp::from_second(secs).expect("a valid timestamp"),
            ));
        policy
    }

    #[test]
    fn a_later_policy_with_a_taken_id_conflicts_and_names_the_earlier_one() {
        let shared =
            r#"@id("shared") permit(principal, action == Action::"task::read", resource);"#;
        let first = policy_at("z-first", 100, shared);
        let second = policy_at("a-second", 200, shared);
        let condition = super::policy_id_conflict("a-second", &[first.clone(), second.clone()])
            .expect("the later CR conflicts");
        assert_eq!(condition.r#type, "Ready");
        assert_eq!(condition.status, "False");
        assert_eq!(condition.reason, "PolicyIdConflict");
        assert!(
            condition.message.contains("`z-first`") && condition.message.contains("`shared`"),
            "{}",
            condition.message
        );
        assert!(
            super::policy_id_conflict("z-first", &[first, second]).is_none(),
            "the earlier CR keeps the id"
        );
    }

    #[test]
    fn a_tied_creation_time_orders_by_name() {
        let shared =
            r#"@id("shared") permit(principal, action == Action::"task::read", resource);"#;
        let a = policy_at("a-second", 100, shared);
        let z = policy_at("z-first", 100, shared);
        let condition = super::policy_id_conflict("z-first", &[a, z])
            .expect("the name orders the tie, so z-first is later");
        assert!(
            condition.message.contains("`a-second`"),
            "{}",
            condition.message
        );
    }

    #[test]
    fn deleting_the_earlier_policy_clears_the_conflict() {
        let shared =
            r#"@id("shared") permit(principal, action == Action::"task::read", resource);"#;
        let late = policy_at("a-second", 200, shared);
        assert!(super::policy_id_conflict("a-second", &[late]).is_none());
    }
}
