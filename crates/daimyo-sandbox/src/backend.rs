//! Pluggable sandbox launch backends: direct Kata pods and `agent-sandbox`
//! `SandboxWarmPool` claims (`extensions.agents.x-k8s.io/v1alpha1`).

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use k8s_openapi::api::core::v1::Pod;
use kube::Api;
use kube::api::{
    ApiResource, DeleteParams, DynamicObject, GroupVersionKind, ListParams, PostParams, ResourceExt,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::Instant;

use daimyo_types::crd::Resources;
use daimyo_types::ids::OrgName;

use crate::error::{Result, SandboxError};
use crate::manifest::{self, PodRequest};
use crate::service::{SandboxConfig, pod_failed, pod_running};

/// How long `launch` waits for a sandbox Pod to reach `Running`.
pub(crate) const READY_TIMEOUT: Duration = Duration::from_secs(120);
/// Polling cadence for direct Kata sandbox Pods.
const KATA_POLL_INTERVAL: Duration = Duration::from_millis(200);
/// Polling cadence for `agent-sandbox` `SandboxClaim` readiness + Pod resolution.
const AGENT_SANDBOX_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// API group for `agent-sandbox` extensions (`SandboxClaim`, `SandboxTemplate`,
/// `SandboxWarmPool`).
pub const EXTENSIONS_API_GROUP: &str = "extensions.agents.x-k8s.io";
/// API version for `agent-sandbox` extensions.
pub const EXTENSIONS_API_VERSION: &str = "v1alpha1";
/// API group for core `agent-sandbox` `Sandbox` CRs.
pub const CORE_API_GROUP: &str = "agents.x-k8s.io";
/// API version for core `agent-sandbox` `Sandbox` CRs.
pub const CORE_API_VERSION: &str = "v1alpha1";

/// Operator mapping from a sandbox class (`"<org>/<class>"` or `"*/<class>"`)
/// to an `agent-sandbox` `SandboxTemplate` and optional `SandboxWarmPool` in
/// `<org>-tasks`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WarmPoolSpec {
    /// Name of the `SandboxTemplate` (`extensions.agents.x-k8s.io/v1alpha1`)
    /// inside `<org>-tasks`.
    pub template: String,
    /// Optional `SandboxWarmPool` name written to `SandboxClaim.spec.warmpool`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warmpool: Option<String>,
}

/// Resolves the warm-pool mapping for `(org, class)`: exact `"<org>/<class>"`
/// first, then wildcard `"*/<class>"`.
pub fn resolve_warm_pool<'a>(
    warm_pools: &'a BTreeMap<String, WarmPoolSpec>,
    org: &OrgName,
    class: &str,
) -> Option<&'a WarmPoolSpec> {
    let exact = format!("{org}/{class}");
    warm_pools
        .get(&exact)
        .or_else(|| warm_pools.get(&format!("*/{class}")))
}

/// Everything a [`SandboxBackend`] needs to create one sandbox.
pub struct SandboxLaunchRequest<'a> {
    /// Owning org.
    pub org: &'a OrgName,
    /// Sandbox id (ULID).
    pub id: &'a str,
    /// SandboxClass name.
    pub class: &'a str,
    /// Resolved container image digest.
    pub image: &'a str,
    /// `true` when the caller supplied a custom per-create `image`
    /// (`imageRepository` class); warm pools only serve fixed-image templates.
    pub custom_image: bool,
    /// CPU, memory, and workspace limits/requests from the class.
    pub resources: &'a Resources,
    /// Clamped TTL in seconds (used as `activeDeadlineSeconds`).
    pub ttl_seconds: i64,
    /// Absolute expiration timestamp (used as `SandboxClaim.spec.lifecycle.shutdownTime`).
    pub expires_at: DateTime<Utc>,
    /// Owning task or session workload id, when workload-owned.
    pub owner_task: Option<&'a str>,
    /// Optional non-secret static environment variables from `SandboxClassSpec.env`.
    pub env: &'a BTreeMap<String, String>,
    /// `SandboxClassSpec.nix`: the class opted in to the server's Nix runtime.
    pub nix: bool,
}

/// Launches and cleans up sandbox compute in `<org>-tasks`.
#[async_trait]
pub trait SandboxBackend: Send + Sync {
    /// Provisions the sandbox described by `req` and waits until its backing
    /// Pod is `Running`, returning the resolved Kubernetes Pod name.
    async fn launch(&self, req: &SandboxLaunchRequest<'_>) -> Result<String>;

    /// Deletes the sandbox's backing Kubernetes objects (Pod and any
    /// `SandboxClaim`); missing objects are treated as success.
    async fn delete(&self, org: &OrgName, id: &str, pod_name: Option<&str>) -> Result<()>;

    /// Lists labelled `SandboxClaim`s in `<org>-tasks` as `(claim_name, sandbox_id)`
    /// for orphan reaping. Direct-Pod backends return an empty list.
    async fn list_claims(&self, _org: &OrgName) -> Result<Vec<(String, String)>> {
        Ok(Vec::new())
    }

    /// Deletes one `SandboxClaim` by name in `<org>-tasks`; missing is success.
    async fn delete_claim(&self, _org: &OrgName, _name: &str) -> Result<()> {
        Ok(())
    }
}

/// Direct-Pod Kata sandbox backend (polling at 200 ms).
#[derive(Clone)]
pub struct KataPodSandboxBackend {
    kube: kube::Client,
    cfg: SandboxConfig,
    ready_timeout: Duration,
    poll_interval: Duration,
}

impl KataPodSandboxBackend {
    /// Creates a direct-Pod backend targeting `kube` with `cfg`.
    pub fn new(kube: kube::Client, cfg: SandboxConfig) -> Self {
        Self {
            kube,
            cfg,
            ready_timeout: READY_TIMEOUT,
            poll_interval: KATA_POLL_INTERVAL,
        }
    }

    /// Overrides the readiness timeout and poll cadence (used in tests).
    #[cfg(test)]
    pub(crate) fn with_timings(mut self, ready_timeout: Duration, poll_interval: Duration) -> Self {
        self.ready_timeout = ready_timeout;
        self.poll_interval = poll_interval;
        self
    }

    fn pods(&self, org: &OrgName) -> Api<Pod> {
        Api::namespaced(self.kube.clone(), &daimyo_types::crd::tasks_namespace(org))
    }
}

#[async_trait]
impl SandboxBackend for KataPodSandboxBackend {
    async fn launch(&self, req: &SandboxLaunchRequest<'_>) -> Result<String> {
        let pod = manifest::sandbox_pod(
            &PodRequest {
                org: req.org,
                id: req.id,
                class: req.class,
                image: req.image,
                resources: req.resources,
                ttl_seconds: req.ttl_seconds,
                owner_task: req.owner_task,
                env: req.env,
                nix: req.nix,
            },
            &self.cfg,
        );
        let pods = self.pods(req.org);
        let name = manifest::pod_name(req.id);
        match pods.create(&PostParams::default(), &pod).await {
            Ok(_) => {}
            Err(kube::Error::Api(status)) if status.code == 409 => {}
            Err(err) => return Err(err.into()),
        }
        let deadline = Instant::now() + self.ready_timeout;
        loop {
            if Instant::now() >= deadline {
                return Err(SandboxError::Exec(format!("pod {name} did not start")));
            }
            match pods.get(&name).await {
                Ok(pod) if pod_running(&pod) => return Ok(name),
                Ok(pod) if pod_failed(&pod) => {
                    return Err(SandboxError::Exec(format!("pod {name} failed to start")));
                }
                Ok(_) => {}
                Err(err) => return Err(err.into()),
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }

    async fn delete(&self, org: &OrgName, id: &str, pod_name: Option<&str>) -> Result<()> {
        let fallback_name = manifest::pod_name(id);
        let name = pod_name.unwrap_or(&fallback_name);
        match self.pods(org).delete(name, &DeleteParams::default()).await {
            Ok(_) => Ok(()),
            Err(kube::Error::Api(status)) if status.code == 404 => Ok(()),
            Err(err) => Err(err.into()),
        }
    }
}

/// `kubernetes-sigs/agent-sandbox` warm-pool backend.
///
/// Claims a pre-warmed Pod via `extensions.agents.x-k8s.io/v1alpha1`
/// `SandboxClaim` for mapped fixed-image classes, polling at 100 ms until
/// `status.sandbox.name` is assigned and the backing Pod is `Running`. Falls
/// back to [`KataPodSandboxBackend`] for unmapped classes, custom `req.image`
/// requests (`imageRepository` classes) and Nix classes while the server has
/// Nix configured (a warm-pool template's pod carries no Nix runtime).
#[derive(Clone)]
pub struct AgentSandboxBackend {
    kube: kube::Client,
    warm_pools: BTreeMap<String, WarmPoolSpec>,
    nix_configured: bool,
    fallback: KataPodSandboxBackend,
    ready_timeout: Duration,
    poll_interval: Duration,
}

impl AgentSandboxBackend {
    /// Creates an `agent-sandbox` backend using `cfg.warm_pools` and falling
    /// back to direct Kata pods for unmapped classes or custom images.
    pub fn new(kube: kube::Client, cfg: SandboxConfig) -> Self {
        let warm_pools = cfg.warm_pools.clone();
        let nix_configured = cfg.nix.is_some();
        let fallback = KataPodSandboxBackend::new(kube.clone(), cfg);
        Self {
            kube,
            warm_pools,
            nix_configured,
            fallback,
            ready_timeout: READY_TIMEOUT,
            poll_interval: AGENT_SANDBOX_POLL_INTERVAL,
        }
    }

    /// Overrides readiness timeout and poll intervals (used in tests).
    #[cfg(test)]
    pub(crate) fn with_timings(mut self, ready_timeout: Duration, poll_interval: Duration) -> Self {
        self.ready_timeout = ready_timeout;
        self.poll_interval = poll_interval;
        self.fallback = self.fallback.with_timings(ready_timeout, poll_interval);
        self
    }

    /// Resolves the configured warm pool for `req`, returning `None` when the
    /// request must fall back to direct Pod creation (custom `image`, a Nix
    /// class while Nix is configured, or an unmapped class).
    pub fn match_warm_pool(&self, req: &SandboxLaunchRequest<'_>) -> Option<&WarmPoolSpec> {
        if req.custom_image || (req.nix && self.nix_configured) {
            return None;
        }
        resolve_warm_pool(&self.warm_pools, req.org, req.class)
    }

    fn claims(&self, org: &OrgName) -> Api<DynamicObject> {
        let ar = ApiResource::from_gvk(&GroupVersionKind::gvk(
            EXTENSIONS_API_GROUP,
            EXTENSIONS_API_VERSION,
            "SandboxClaim",
        ));
        Api::namespaced_with(
            self.kube.clone(),
            &daimyo_types::crd::tasks_namespace(org),
            &ar,
        )
    }

    fn sandboxes(&self, org: &OrgName) -> Api<DynamicObject> {
        let ar = ApiResource::from_gvk(&GroupVersionKind::gvk(
            CORE_API_GROUP,
            CORE_API_VERSION,
            "Sandbox",
        ));
        Api::namespaced_with(
            self.kube.clone(),
            &daimyo_types::crd::tasks_namespace(org),
            &ar,
        )
    }

    fn pods(&self, org: &OrgName) -> Api<Pod> {
        Api::namespaced(self.kube.clone(), &daimyo_types::crd::tasks_namespace(org))
    }

    /// Resolves the running Pod name backing `sandbox_name` / `sandbox_id`.
    async fn resolve_running_pod(
        &self,
        org: &OrgName,
        sandbox_id: &str,
        sandbox_name: &str,
    ) -> Result<Option<String>> {
        let pods = self.pods(org);
        // Primary path: `SandboxClaim.spec.additionalPodMetadata.labels` stamps
        // `daimyo.shdr.ch/sandbox=<id>` onto the claimed Pod (including adopted
        // warm-pool pods whose generated names differ from `sandbox_name`).
        let by_label = pods
            .list(
                &ListParams::default().labels(&format!("{}={sandbox_id}", manifest::LABEL_SANDBOX)),
            )
            .await?;
        for pod in &by_label.items {
            if pod_running(pod) {
                return Ok(Some(pod.name_any()));
            }
            if pod_failed(pod) {
                return Err(SandboxError::Exec(format!(
                    "pod {} failed to start",
                    pod.name_any()
                )));
            }
        }

        // Fallback 1: direct Pod named after `status.sandbox.name`.
        if let Some(pod) = pods.get_opt(sandbox_name).await? {
            if pod_running(&pod) {
                return Ok(Some(pod.name_any()));
            }
            if pod_failed(&pod) {
                return Err(SandboxError::Exec(format!(
                    "pod {} failed to start",
                    pod.name_any()
                )));
            }
        }

        // Fallback 2: read `Sandbox.status.selector` from `agents.x-k8s.io/v1alpha1`.
        if let Ok(Some(sandbox)) = self.sandboxes(org).get_opt(sandbox_name).await
            && let Some(selector) = sandbox
                .data
                .get("status")
                .and_then(|s| s.get("selector"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        {
            let matched = pods.list(&ListParams::default().labels(selector)).await?;
            for pod in &matched.items {
                if pod_running(pod) {
                    return Ok(Some(pod.name_any()));
                }
                if pod_failed(pod) {
                    return Err(SandboxError::Exec(format!(
                        "pod {} failed to start",
                        pod.name_any()
                    )));
                }
            }
        }

        Ok(None)
    }
}

/// Builds the `extensions.agents.x-k8s.io/v1alpha1` `SandboxClaim` manifest
/// for one warm-pool sandbox request.
pub fn sandbox_claim_manifest(
    req: &SandboxLaunchRequest<'_>,
    pool: &WarmPoolSpec,
) -> DynamicObject {
    let claim_name = manifest::pod_name(req.id);
    let namespace = daimyo_types::crd::tasks_namespace(req.org);
    let labels = manifest::sandbox_labels(req.org, req.id, req.class, req.owner_task);
    let shutdown_time = req.expires_at.to_rfc3339_opts(SecondsFormat::Secs, true);

    let mut spec = json!({
        "sandboxTemplateRef": {
            "name": pool.template,
        },
        "additionalPodMetadata": {
            "labels": labels,
        },
        "lifecycle": {
            "shutdownPolicy": "Delete",
            "shutdownTime": shutdown_time,
        },
    });
    if let Some(warmpool) = pool.warmpool.as_deref().filter(|w| !w.is_empty()) {
        spec["warmpool"] = Value::String(warmpool.to_owned());
    }

    serde_json::from_value(json!({
        "apiVersion": format!("{EXTENSIONS_API_GROUP}/{EXTENSIONS_API_VERSION}"),
        "kind": "SandboxClaim",
        "metadata": {
            "name": claim_name,
            "namespace": namespace,
            "labels": labels,
        },
        "spec": spec,
    }))
    .expect("static SandboxClaim manifest deserializes")
}

fn claim_sandbox_name(claim: &DynamicObject) -> Option<&str> {
    claim
        .data
        .get("status")
        .and_then(|status| status.get("sandbox"))
        .and_then(|sandbox| sandbox.get("name"))
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
}

#[async_trait]
impl SandboxBackend for AgentSandboxBackend {
    async fn launch(&self, req: &SandboxLaunchRequest<'_>) -> Result<String> {
        let Some(pool) = self.match_warm_pool(req) else {
            return self.fallback.launch(req).await;
        };

        let claim = sandbox_claim_manifest(req, pool);
        let claim_name = manifest::pod_name(req.id);
        let claims = self.claims(req.org);
        match claims.create(&PostParams::default(), &claim).await {
            Ok(_) => {}
            Err(kube::Error::Api(status)) if status.code == 409 => {}
            Err(err) => return Err(err.into()),
        }

        let deadline = Instant::now() + self.ready_timeout;
        loop {
            if Instant::now() >= deadline {
                return Err(SandboxError::Exec(format!(
                    "sandbox claim {claim_name} did not become ready"
                )));
            }
            let current = claims.get(&claim_name).await?;
            if let Some(sandbox_name) = claim_sandbox_name(&current)
                && let Some(pod_name) = self
                    .resolve_running_pod(req.org, req.id, sandbox_name)
                    .await?
            {
                return Ok(pod_name);
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }

    async fn delete(&self, org: &OrgName, id: &str, pod_name: Option<&str>) -> Result<()> {
        let claim_name = manifest::pod_name(id);
        // Delete the SandboxClaim first so the controller does not recreate the
        // backing Sandbox/Pod; tolerate 404 (including direct-Pod fallback sandboxes).
        match self
            .claims(org)
            .delete(&claim_name, &DeleteParams::default())
            .await
        {
            Ok(_) => {}
            Err(kube::Error::Api(status)) if status.code == 404 => {}
            Err(err) => return Err(err.into()),
        }
        // Also clean up any direct-Pod fallback (or pod already detached).
        self.fallback.delete(org, id, pod_name).await
    }

    async fn list_claims(&self, org: &OrgName) -> Result<Vec<(String, String)>> {
        match self
            .claims(org)
            .list(&ListParams::default().labels(manifest::LABEL_SANDBOX))
            .await
        {
            Ok(listed) => Ok(listed
                .items
                .into_iter()
                .filter_map(|claim| {
                    let id = claim.labels().get(manifest::LABEL_SANDBOX)?.clone();
                    Some((claim.name_any(), id))
                })
                .collect()),
            Err(kube::Error::Api(status)) if status.code == 403 || status.code == 404 => {
                Ok(Vec::new())
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn delete_claim(&self, org: &OrgName, name: &str) -> Result<()> {
        match self
            .claims(org)
            .delete(name, &DeleteParams::default())
            .await
        {
            Ok(_) => Ok(()),
            Err(kube::Error::Api(status)) if status.code == 404 => Ok(()),
            Err(err) => Err(err.into()),
        }
    }
}
