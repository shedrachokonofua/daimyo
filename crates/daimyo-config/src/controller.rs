//! The config controller: mirror CRDs, compile revisions, publish status (§6.1–6.2).

use std::future::Future;
use std::pin::Pin;
use std::time::Duration as StdDuration;

use futures::StreamExt;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::ResourceExt;
use kube::api::{Api, Patch, PatchParams};
use kube::runtime::watcher::{self, Event};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use sqlx::PgConnection;

use daimyo_store::{LockKey, Store};
use daimyo_types::crd::{
    Agent, AgentSpec, Condition, ConfigBundle, ConfigBundleSpec, EndpointSpec, Org, Policy,
    Project, SandboxClass, Status, Workflow, config_namespace,
};
use daimyo_types::ids::{AgentName, OrgName, RevisionId};

use crate::compile::{self, KubeConfigMapSchemas, SchemaResolver, compile_revision};
use crate::harness::HarnessImages;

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
}

/// The controller's gating behavior (M5, F3) and built-in harness images (§6.3).
#[derive(Clone, Debug)]
pub struct ControllerConfig {
    /// When true (the default), a revision is `Ready` only if a passing
    /// attestation exists for its image digest and contract; otherwise it
    /// carries `Ready=False` with reason `AttestationMissing`. Harness
    /// revisions run the server's own harness images and are not gated.
    pub require_attestations: bool,
    /// How often the controller re-evaluates revisions against newly arrived
    /// attestations, so revisions compiled before their attestation landed
    /// still become `Ready` without a spec change.
    pub attestation_recheck_interval: std::time::Duration,
    /// The harness image per kind, pinned to a digest, that harness agents
    /// compile onto (§6.3).
    pub harness_images: HarnessImages,
}

impl Default for ControllerConfig {
    /// Attestations required; recheck every five minutes; no harness images.
    fn default() -> Self {
        Self {
            require_attestations: true,
            attestation_recheck_interval: std::time::Duration::from_secs(300),
            harness_images: HarnessImages::new(),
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
}

/// Mirrors one agent and compiles a revision when its content changed.
///
/// `bundle` is the `ConfigBundle` the agent pins; pass it so a version bump is
/// visible here. A content hash equal to a stored revision creates nothing.
/// The returned conditions are what the caller writes back onto the `Agent`
/// (`Ready` and `Compiled`).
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
    let mut tx = store.engine_tx().await?;
    daimyo_store::agents::upsert(
        &mut tx,
        org.as_str(),
        agent.project.as_str(),
        agent_name.as_str(),
        &serde_json::to_value(agent).expect("agent spec is JSON"),
        generation,
    )
    .await?;

    if let (Some(bundle), Some(config_ref)) = (bundle, &agent.config) {
        mirror_versions(&mut tx, org.as_str(), &config_ref.bundle, bundle).await?;
    }
    let contents = bundle_contents(&mut tx, org.as_str(), agent, bundle).await?;

    let compiled =
        compile_revision(agent, contents.as_ref(), schemas, &config.harness_images).await;
    let cel_failures = crate::cel::validate_agent_cel(agent);
    let compiled = match compiled {
        Ok(revision) if cel_failures.is_empty() => Ok(revision),
        Ok(_) => Err(cel_failures),
        Err(mut failed) => {
            failed.extend(cel_failures);
            Err(failed)
        }
    };
    let (ready, document, conditions) = match &compiled {
        Ok(revision) => {
            // Compilation passed; the attestation gate (M5, F3) still holds
            // the revision out of `Ready` until a passing attestation for its
            // image digest and contract arrives. The stored document is the
            // full compiled revision, so a later attestation flips the row
            // ready without recompiling. A harness revision runs the
            // server's own harness image (§6.3), which no org attests.
            let digest = image_digest(&revision.image);
            let attested = revision.harness.is_some()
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
                        Condition::new(
                            "Ready",
                            "False",
                            compile::reason::ATTESTATION_MISSING,
                            format!(
                                "no passing attestation for image digest {} and contract {}",
                                digest.as_deref().unwrap_or("unknown"),
                                revision.contract,
                            ),
                        ),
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
    let outcome = match find_by_hash(&mut tx, org.as_str(), agent_name.as_str(), &hash).await? {
        Some(existing) => {
            // The content did not change, but the attestation gate may have:
            // an attestation that arrived after compilation flips the stored
            // row ready here, so a reconcile re-evaluates the gate.
            let id = parse_revision(existing)?;
            let stored = daimyo_store::revisions::get(
                &mut tx,
                org.as_str(),
                agent_name.as_str(),
                id.as_str(),
            )
            .await?;
            let fresh = serde_json::to_value(&conditions).expect("conditions are JSON");
            if stored.as_ref().map(|row| row.ready) != Some(ready)
                || stored.as_ref().map(|row| &row.conditions) != Some(&fresh)
            {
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

    upsert_endpoints(&mut tx, org.as_str(), agent_name.as_str(), &agent.endpoints).await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    Ok((outcome, conditions))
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
        let Ok(compiled): Result<compile::CompiledRevision, _> =
            serde_json::from_value(row.compiled.clone())
        else {
            // A failed-compile document, not a gated revision.
            continue;
        };
        let Some(digest) = image_digest(&compiled.image) else {
            continue;
        };
        // Harness revisions are never gated (§6.3): the server pins its own image.
        let attested = compiled.harness.is_some()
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
                Condition::new(
                    "Ready",
                    "False",
                    compile::reason::ATTESTATION_MISSING,
                    format!(
                        "no passing attestation for image digest {digest} and contract {}",
                        compiled.contract,
                    ),
                ),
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
) -> Result<(), daimyo_store::StoreError> {
    for version in &bundle.versions {
        daimyo_store::config_bundles::upsert_version(
            conn,
            org,
            name,
            i32::try_from(version.version).unwrap_or(i32::MAX),
            &version.contents,
        )
        .await?;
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
            .map(|version| version.contents.clone())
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

/// Walks an agent's revisions from `r-1` upward; agents accumulate few of them.
async fn find_by_hash(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    hash: &str,
) -> Result<Option<String>, daimyo_store::StoreError> {
    let mut found = None;
    let mut number = 1u32;
    while let Ok(id) = RevisionId::from_number(number) {
        match daimyo_store::revisions::get(conn, org, agent, id.as_str()).await? {
            Some(row) => {
                if row.content_hash == hash {
                    found = Some(row.id);
                }
                number += 1;
            }
            None => break,
        }
    }
    Ok(found)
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

async fn upsert_endpoints(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    endpoints: &std::collections::BTreeMap<String, EndpointSpec>,
) -> Result<(), ControllerError> {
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
    /// cannot take the lock waits and retries until shutdown. `Org` is
    /// cluster-scoped; `Project`, `Agent`, `ConfigBundle`, `SandboxClass`,
    /// `Workflow` and `Policy` are watched in namespaces matching `org-*`,
    /// and namespace `org-<org>` is the org.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), ControllerError> {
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
        tracing::info!("config controller holds the lock");

        let mut tasks = JoinSet::new();
        tasks.spawn(watch_orgs(
            self.client.clone(),
            self.store.share(),
            shutdown.clone(),
        ));
        tasks.spawn(watch_namespaced(
            self.client.clone(),
            self.store.share(),
            shutdown.clone(),
            self.config.clone(),
            apply_project_owned,
        ));
        tasks.spawn(watch_namespaced(
            self.client.clone(),
            self.store.share(),
            shutdown.clone(),
            self.config.clone(),
            apply_bundle_owned,
        ));
        tasks.spawn(watch_namespaced(
            self.client.clone(),
            self.store.share(),
            shutdown.clone(),
            self.config.clone(),
            apply_agent_owned,
        ));
        tasks.spawn(watch_namespaced(
            self.client.clone(),
            self.store.share(),
            shutdown.clone(),
            self.config.clone(),
            apply_sandbox_class_owned,
        ));
        tasks.spawn(watch_namespaced(
            self.client.clone(),
            self.store.share(),
            shutdown.clone(),
            self.config.clone(),
            apply_workflow_owned,
        ));
        tasks.spawn(watch_namespaced(
            self.client.clone(),
            self.store.share(),
            shutdown.clone(),
            self.config.clone(),
            apply_policy_owned,
        ));
        // The attestation recheck (M5, F3): revisions compiled before their
        // attestation arrived become `Ready` without a spec change.
        tasks.spawn(attestation_recheck_loop(
            self.store.share(),
            self.config.clone(),
            shutdown.clone(),
        ));

        let mut first_error = None;
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                joined = tasks.join_next() => {
                    match joined {
                        None => break,
                        Some(Ok(Ok(()))) => {}
                        Some(Ok(Err(err))) => {
                            tracing::error!(error = %err, "config watch failed");
                            first_error.get_or_insert(err);
                            shutdown.cancel();
                        }
                        Some(Err(err)) => {
                            tracing::error!(error = %err, "config watch task panicked");
                            shutdown.cancel();
                        }
                    }
                }
            }
        }
        drop(guard);
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

/// Re-evaluates the attestation gate on an interval until shutdown (M5, F3).
///
/// Failures are logged and retried on the next tick: a missed tick only
/// delays `Ready`, and the attestation `POST` route rechecks immediately.
async fn attestation_recheck_loop(
    store: Store,
    config: ControllerConfig,
    shutdown: CancellationToken,
) -> Result<(), ControllerError> {
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            () = tokio::time::sleep(config.attestation_recheck_interval) => {}
        }
        match recheck_all_attestations(&store, config.require_attestations).await {
            Ok(changed) => {
                if changed > 0 {
                    tracing::info!(changed, "attestation recheck flipped revisions");
                }
            }
            Err(err) => tracing::warn!(error = %err, "attestation recheck failed"),
        }
    }
}

type WatchFut = Pin<Box<dyn Future<Output = Result<(), ControllerError>> + Send>>;

fn apply_project_owned(
    store: Store,
    client: kube::Client,
    project: Project,
    _config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move { apply_project(&store, client, &project).await })
}

fn apply_bundle_owned(
    store: Store,
    client: kube::Client,
    bundle: ConfigBundle,
    config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move { apply_bundle(&store, client, &bundle, &config).await })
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
    _config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move { apply_sandbox_class(&store, client, &class).await })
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
    _config: ControllerConfig,
) -> WatchFut {
    Box::pin(async move { apply_policy(&store, client, &policy).await })
}

async fn watch_orgs(
    client: kube::Client,
    store: Store,
    shutdown: CancellationToken,
) -> Result<(), ControllerError> {
    let api: Api<Org> = Api::all(client);
    let mut stream = Box::pin(watcher::watcher(api.clone(), watcher::Config::default()));
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            event = stream.next() => {
                let Some(event) = event else { return Ok(()) };
                match event {
                    Ok(Event::Apply(org) | Event::InitApply(org)) => {
                        if let Err(err) = mirror_org(&store, &api, &org).await {
                            tracing::warn!(error = %err, "org reconcile failed");
                        }
                    }
                    Ok(Event::Delete(_) | Event::Init | Event::InitDone) => {}
                    Err(err) => {
                        tracing::warn!(error = %err, "org watch error");
                        tokio::time::sleep(StdDuration::from_secs(2)).await;
                    }
                }
            }
        }
    }
}

async fn mirror_org(store: &Store, api: &Api<Org>, org: &Org) -> Result<(), ControllerError> {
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
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    patch_status(api, &name, &ready_status("org mirrored")).await?;
    Ok(())
}

async fn watch_namespaced<K>(
    client: kube::Client,
    store: Store,
    shutdown: CancellationToken,
    config: ControllerConfig,
    on_apply: fn(Store, kube::Client, K, ControllerConfig) -> WatchFut,
) -> Result<(), ControllerError>
where
    K: kube::Resource<DynamicType = ()>
        + Clone
        + DeserializeOwned
        + std::fmt::Debug
        + Send
        + 'static,
{
    let api: Api<K> = Api::all(client.clone());
    let mut stream = Box::pin(watcher::watcher(api, watcher::Config::default()));
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            event = stream.next() => {
                let Some(event) = event else { return Ok(()) };
                match event {
                    Ok(Event::Apply(object) | Event::InitApply(object)) => {
                        let namespace = object.namespace().unwrap_or_default();
                        if !namespace.starts_with("org-") {
                            continue;
                        }
                        if let Err(err) = on_apply(store.share(), client.clone(), object, config.clone()).await {
                            tracing::warn!(error = %err, namespace, "reconcile failed");
                        }
                    }
                    Ok(Event::Delete(_) | Event::Init | Event::InitDone) => {}
                    Err(err) => {
                        tracing::warn!(error = %err, "watch error");
                        tokio::time::sleep(StdDuration::from_secs(2)).await;
                    }
                }
            }
        }
    }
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
    patch_status(&api, &name, &ready_status("project mirrored")).await?;
    Ok(())
}

/// Mirrors every version of a bundle, then recompiles agents that pin it.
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
    mirror_versions(&mut tx, org.as_str(), &name, &bundle.spec).await?;
    let agents = daimyo_store::agents::list(&mut tx, org.as_str()).await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;

    let schemas = compile::KubeConfigMapSchemas::new(client.clone(), &namespace);
    for row in agents {
        let spec: AgentSpec = match serde_json::from_value(row.spec) {
            Ok(spec) => spec,
            Err(err) => {
                tracing::warn!(agent = %row.name, error = %err, "stored agent spec is unreadable");
                continue;
            }
        };
        if spec
            .config
            .as_ref()
            .is_none_or(|config_ref| config_ref.bundle != name)
        {
            continue;
        }
        let Ok(agent_name) = AgentName::new(&row.name) else {
            tracing::warn!(agent = %row.name, "stored agent name is invalid");
            continue;
        };
        let (outcome, conditions) = reconcile_agent(
            store,
            &schemas,
            &org,
            &agent_name,
            row.generation,
            &spec,
            Some(&bundle.spec),
            config,
        )
        .await?;
        tracing::info!(agent = %agent_name, ?outcome, "recompiled after bundle change");
        let api: Api<Agent> = Api::namespaced(client.clone(), &namespace);
        patch_status(&api, agent_name.as_str(), &status_from(&conditions)).await?;
    }

    let api: Api<ConfigBundle> = Api::namespaced(client, &namespace);
    patch_status(&api, &name, &ready_status("bundle versions mirrored")).await?;
    Ok(())
}

/// Reconciles one watched agent and writes its status conditions back.
pub async fn apply_agent(
    store: &Store,
    client: kube::Client,
    agent: &Agent,
    config: &ControllerConfig,
) -> Result<(), ControllerError> {
    let namespace = agent.namespace().unwrap_or_default();
    let org = org_from_namespace(&namespace)?;
    let name = agent.name_any();
    let agent_name = AgentName::new(&name).map_err(|source| ControllerError::InvalidId {
        entity: "agent",
        value: name.clone(),
        source,
    })?;
    let generation = agent.metadata.generation.unwrap_or(1);
    let schemas = compile::KubeConfigMapSchemas::new(client.clone(), &namespace);
    let (_outcome, conditions) = reconcile_agent(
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
    let api: Api<Agent> = Api::namespaced(client, &namespace);
    patch_status(&api, &name, &status_from(&conditions)).await?;
    Ok(())
}

/// Mirrors one sandbox class into the store (S1).
///
/// A class whose image is not pinned to a digest is stored but reported
/// `Ready=False` with reason `ImageNotDigest`, so the sandbox service refuses
/// to create pods from it.
pub async fn apply_sandbox_class(
    store: &Store,
    client: kube::Client,
    class: &SandboxClass,
) -> Result<(), ControllerError> {
    let namespace = class.namespace().unwrap_or_default();
    let org = org_from_namespace(&namespace)?;
    let name = class.name_any();
    let generation = class.metadata.generation.unwrap_or(1);
    let digest = class.spec.image_is_digest();
    let mut tx = store.engine_tx().await?;
    daimyo_store::sandboxes::upsert_class(
        &mut tx,
        org.as_str(),
        &name,
        &serde_json::to_value(&class.spec).expect("sandbox class spec is JSON"),
        generation,
        digest,
    )
    .await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    let status = if digest {
        ready_status("sandbox class mirrored")
    } else {
        Status {
            conditions: vec![Condition::new(
                "Ready",
                "False",
                compile::reason::IMAGE_NOT_DIGEST,
                format!(
                    "image {:?} is not pinned to a sha256 digest",
                    class.spec.image
                ),
            )],
        }
    };
    let api: Api<SandboxClass> = Api::namespaced(client, &namespace);
    patch_status(&api, &name, &status).await?;
    Ok(())
}
/// Mirrors one workflow and reports CEL and shape errors on its status.
///
/// The row stores the spec and the CR generation (§11). A spec whose
/// expressions do not compile, or whose graph shape is invalid, is still
/// mirrored — the engine refuses to start it — and the status carries
/// `Ready=False` with reason `CelInvalid` (naming the expression path) or
/// `WorkflowInvalid`.
pub async fn apply_workflow(
    store: &Store,
    client: kube::Client,
    workflow: &Workflow,
) -> Result<(), ControllerError> {
    let namespace = workflow.namespace().unwrap_or_default();
    let org = org_from_namespace(&namespace)?;
    let name = workflow.name_any();
    let generation = workflow.metadata.generation.unwrap_or(1);
    // Approval forms may reference ConfigMaps (P3); the stored row carries
    // the resolved schemas because the workflow engine has no kube access.
    let schemas = KubeConfigMapSchemas::new(client.clone(), &namespace);
    let (stored, mut failures) =
        crate::forms::resolve_workflow_forms(&workflow.spec, &schemas).await;
    let mut tx = store.engine_tx().await?;
    daimyo_store::workflows::upsert(
        &mut tx,
        org.as_str(),
        workflow.spec.project.as_str(),
        &name,
        &serde_json::to_value(&stored).expect("workflow spec is JSON"),
        generation,
    )
    .await?;
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    failures.extend(crate::cel::validate_workflow(&workflow.spec));
    let status = if failures.is_empty() {
        ready_status("workflow mirrored")
    } else {
        status_from(&failures)
    };
    let api: Api<Workflow> = Api::namespaced(client, &namespace);
    patch_status(&api, &name, &status).await?;
    Ok(())
}

/// Mirrors one policy's Cedar text for `AuthzSource` (§6.1).
///
/// Text that [`daimyo_authz::Authorizer::new`] rejects is not stored, and the
/// status is `Ready=False` with reason `PolicyInvalid`. A previously mirrored
/// generation stays in place until a valid one replaces it.
pub async fn apply_policy(
    store: &Store,
    client: kube::Client,
    policy: &Policy,
) -> Result<(), ControllerError> {
    let namespace = policy.namespace().unwrap_or_default();
    let org = org_from_namespace(&namespace)?;
    let name = policy.name_any();
    let generation = policy.metadata.generation.unwrap_or(1);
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
            generation,
        )
        .await?;
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        ready_status("policy mirrored")
    };
    let api: Api<Policy> = Api::namespaced(client, &namespace);
    patch_status(&api, &name, &status).await?;
    Ok(())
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

async fn patch_status<K>(api: &Api<K>, name: &str, status: &Status) -> Result<(), kube::Error>
where
    K: kube::Resource<DynamicType = ()>
        + Clone
        + DeserializeOwned
        + std::fmt::Debug
        + Send
        + 'static,
{
    let patch = StatusPatch {
        api_version: K::api_version(&()).to_string(),
        kind: K::kind(&()).to_string(),
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            ..ObjectMeta::default()
        },
        status,
    };
    let params = PatchParams::apply("daimyo-config").force();
    api.patch_status(name, &params, &Patch::Apply(&patch))
        .await
        .map(|_: K| ())
}
