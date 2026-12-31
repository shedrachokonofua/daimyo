//! The sandbox service: create, exec, transfer, delete and reap (§10).

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use k8s_openapi::api::core::v1::{Namespace, Pod};
use kube::Api;
use kube::api::{ListParams, ResourceExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use daimyo_authz::{Action, Authorizer, AuthzContext, AuthzRequest, Decision, Resource};
use daimyo_store::idempotency::{self, Claim, KeyRef};
use daimyo_store::sandboxes::{self, OwnerKind, SandboxRow, SandboxState};
use daimyo_store::{LockKey, Store};
use daimyo_types::crd::{Quotas, SandboxClassSpec};
use daimyo_types::events::{CloudEvent, SANDBOX_V1, sandbox_subject};
use daimyo_types::ids::OrgName;
use daimyo_types::nix::NixConfig;
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;

use crate::backend::{
    AgentSandboxBackend, KataPodSandboxBackend, SandboxBackend, SandboxLaunchRequest, WarmPoolSpec,
};
use crate::error::{Result, SandboxError};
use crate::exec::{BoxStream, Target};
use crate::manifest;

#[cfg(test)]
mod kata_exec_tests;
mod swarm_launch;
#[cfg(test)]
mod swarm_launch_tests;
mod swarm_sandbox;
mod swarm_sandbox_prepare;
mod swarm_sandbox_vfs;
pub use swarm_sandbox::{MAX_MEMBER_CONTAINERS, SwarmTunnelRequest, container_count};
pub use swarm_sandbox_prepare::{
    PREPARE_OUTPUT_TAIL_BYTES, PrepareCommandResult, PrepareFailure, PrepareFailureKind,
    PrepareRequest, PrepareResult, PrepareSandboxInfo, trim_tail_utf8,
};

/// How long an exec runs unless the caller asks for less (S3).
pub const DEFAULT_EXEC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);
/// How often the reaper looks for expired sandboxes.
pub const REAPER_INTERVAL: std::time::Duration = std::time::Duration::from_secs(15);
/// How long the swarm sandbox sweep lets wakes gather.
const SWEEP_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);
/// How long past its launch timeout a `creating` sandbox waits before the
/// reaper resolves it: a launch still alive fails its own row at
/// its launch timeout, so the margin only covers that failure (G18).
const STALE_CREATE_MARGIN: std::time::Duration = std::time::Duration::from_secs(60);
/// How long an expired swarm pod is kept while a member's work in it is not
/// saved. Its `activeDeadlineSeconds` allows for it.
pub(crate) const UNSAVED_GRACE: TimeDelta = TimeDelta::hours(1);
/// Fallback `retry_after` when nothing more specific is known (§16).
pub const DEFAULT_RETRY_AFTER: u64 = 30;
/// The idempotency scope sandbox creates share (§10.1).
const IDEMPOTENCY_SCOPE: &str = "sandbox";
/// The pod status reason the kubelet gives a pod ended by its
/// `activeDeadlineSeconds` (G3-01).
const DEADLINE_EXCEEDED: &str = "DeadlineExceeded";

/// The Cedar policies of one org, as `(policy id, cedar text)` pairs (§7.4).
///
/// Injected so the service does not depend on how policies are stored; the
/// baseline policies of `daimyo-authz` are always applied as well.
#[async_trait]
pub trait PolicySource: Send + Sync {
    /// The org's policies, or empty when it has none.
    async fn policies(&self, org: &OrgName) -> Result<Vec<(String, String)>>;
}

/// A [`PolicySource`] with a fixed set of policies per org, for tests and dev.
#[derive(Debug, Default, Clone)]
pub struct StaticPolicies {
    /// The policies, keyed by org name.
    by_org: std::collections::BTreeMap<String, Vec<(String, String)>>,
}

impl StaticPolicies {
    /// A source with no policies at all, which leaves only the baseline.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Adds one policy to an org.
    pub fn with(
        mut self,
        org: impl Into<String>,
        id: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        self.by_org
            .entry(org.into())
            .or_default()
            .push((id.into(), text.into()));
        self
    }
}

#[async_trait]
impl PolicySource for StaticPolicies {
    async fn policies(&self, org: &OrgName) -> Result<Vec<(String, String)>> {
        Ok(self.by_org.get(org.as_str()).cloned().unwrap_or_default())
    }
}

/// How sandbox pods are placed.
#[derive(Clone, Debug)]
pub struct SandboxConfig {
    /// `runtimeClassName` for sandbox pods; `kata` in production (§10.1).
    pub runtime_class: String,
    /// `priorityClassName` for sandbox pods.
    ///
    /// Empty leaves the field unset, so the pod takes the cluster default.
    pub priority_class: String,
    /// `imagePullPolicy` applied to the class image.
    pub image_pull_policy: String,
    /// `imagePullSecrets` set on the pod so private registries resolve.
    ///
    /// Empty means no pull secrets; the server falls back to the launcher's
    /// secrets when its own `[sandbox]` section names none.
    pub image_pull_secrets: Vec<String>,
    /// Operator warm-pool mappings (`"<org>/<class>"` or `"*/<class>"`) backed
    /// by `agent-sandbox` `SandboxClaim` + `SandboxWarmPool`.
    pub warm_pools: BTreeMap<String, WarmPoolSpec>,
    /// The server's static Nix runtime (`[nix]`), given to pods of classes
    /// with `nix: true`; `None` leaves every sandbox without Nix.
    pub nix: Option<NixConfig>,
    /// The image holding the static `daimyo-exec` at
    /// [`crate::manifest::EXEC_IMAGE_BIN`] (the sidecar image), which a
    /// swarm sandbox pod installs; empty leaves swarms without one.
    pub exec_image: String,
    /// How long a launch waits for its pod to run when no image is pulling.
    pub ready_timeout: std::time::Duration,
    /// How long, from the same start, a launch waits while the pod's image is
    /// still pulling (a cold multi-hundred-MB image). Never below
    /// `ready_timeout`.
    pub image_pull_timeout: std::time::Duration,
}

impl SandboxConfig {
    /// The longest a launch may wait for its pod.
    pub fn launch_timeout(&self) -> std::time::Duration {
        self.ready_timeout.max(self.image_pull_timeout)
    }
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            runtime_class: "kata".to_owned(),
            priority_class: String::new(),
            image_pull_policy: "IfNotPresent".to_owned(),
            image_pull_secrets: Vec::new(),
            warm_pools: BTreeMap::new(),
            nix: None,
            exec_image: String::new(),
            ready_timeout: crate::readiness::DEFAULT_READY_TIMEOUT,
            image_pull_timeout: crate::readiness::DEFAULT_IMAGE_PULL_TIMEOUT,
        }
    }
}

/// A request to create a sandbox (§10.1).
#[derive(Clone, Debug, PartialEq)]
pub struct CreateSandbox {
    /// The sandbox class.
    pub class: String,
    /// The image to run, `<repository>@sha256:<64 hex>`. Required for a class
    /// with `imageRepository` (its repository must equal the class's, or lie
    /// under it when that is a prefix ending in `/`), and refused for a class
    /// with a fixed `image`.
    pub image: Option<String>,
    /// Requested TTL; the class default applies when absent.
    pub ttl: Option<TimeDelta>,
    /// Caller-supplied labels, stored and returned as-is.
    pub labels: Value,
    /// The `Idempotency-Key`; a repeat returns the existing sandbox.
    pub idempotency_key: Option<String>,
}

/// What `GET` and `POST` return (§10.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxView {
    /// Sandbox id.
    pub id: String,
    /// Current state.
    pub state: String,
    /// The class the sandbox was created from.
    pub class: String,
    /// The image the sandbox's pod runs.
    pub image: String,
    /// The owner: the task id for a task-owned sandbox, else the principal `sub`.
    pub owner: String,
    /// When the sandbox expires.
    pub expires_at: DateTime<Utc>,
    /// Caller-supplied labels.
    pub labels: Value,
    /// Why the sandbox failed, when its pod was lost (§10.1, G2-D1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// A request to run a command (S3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecRequest {
    /// The command and its arguments, run without a shell.
    pub command: Vec<String>,
    /// Working directory relative to `/workspace`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Environment variables added for the command.
    #[serde(default)]
    pub env: Vec<(String, String)>,
    /// How long the command may run, in seconds; clamped to the remaining TTL (S3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,
    /// A lease fence to bind into the exec's git proxy token (§10.3): pushes
    /// through the server git route are refused once the lease is no longer
    /// held with this fencing token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_fence: Option<ExecFence>,
}

/// A lease's fencing token, as an exec caller presents it (roadmap #16, D7).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecFence {
    /// The leased resource key.
    pub resource: String,
    /// The token the lease grant carried.
    pub fencing_token: i64,
}

/// What an [`ExecEnv`] hook is told about one exec it may add variables to.
#[derive(Clone, Copy, Debug)]
pub struct ExecEnvContext<'a> {
    /// The authorized caller.
    pub principal: &'a Principal,
    /// The sandbox the command runs in.
    pub sandbox: &'a str,
    /// A fresh id naming this one exec.
    pub exec: &'a str,
    /// How long the command may run, already clamped to the sandbox's TTL.
    pub timeout: std::time::Duration,
    /// The lease fence the caller asked to bind, if any.
    pub git_fence: Option<&'a ExecFence>,
    /// Bind the exclusive leases the caller holds now, found by the hook
    /// (a swarm sandbox call whose swarm fences pushes by lease), instead of
    /// a fence the caller names: pushes then need a held lease.
    pub held_leases: bool,
    /// The environment the caller asked for.
    pub env: &'a [(String, String)],
}

/// Adds server-minted variables to an exec's environment after the exec
/// is authorized, such as the exec-scoped git proxy credential (§10.3).
///
/// The variables reach only the one command; nothing is written to the
/// sandbox. They travel on the exec's stdin, never its argv
/// ([`crate::exec_command`]), so a credential shows up in neither
/// `/proc/<pid>/cmdline` nor the Kubernetes API audit log. Values must be
/// single lines. An error refuses the exec before anything runs.
#[async_trait]
pub trait ExecEnv: Send + Sync {
    /// The variables to set, in order; later ones win over earlier ones and
    /// over the caller's.
    async fn env(&self, ctx: ExecEnvContext<'_>) -> Result<Vec<(String, String)>>;
}

/// One event of an exec stream (S3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ExecEvent {
    /// Bytes from stdout; `encoding` is `base64` when `data` is not UTF-8.
    Stdout {
        /// The chunk, text or base64.
        data: String,
        /// `base64` when `data` is encoded, otherwise absent.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        encoding: Option<String>,
    },
    /// Bytes from stderr; `encoding` is `base64` when `data` is not UTF-8.
    Stderr {
        /// The chunk, text or base64.
        data: String,
        /// `base64` when `data` is encoded, otherwise absent.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        encoding: Option<String>,
    },
    /// The command finished.
    Exit {
        /// The process exit code, absent when the command was killed.
        #[serde(rename = "exitCode")]
        exit_code: Option<i32>,
        /// Whether the command was killed for exceeding its timeout.
        #[serde(rename = "timedOut")]
        timed_out: bool,
    },
}

/// The `grants` a compiled revision declares.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RevisionGrants {
    #[serde(default)]
    grants: Vec<daimyo_types::crd::GrantSpec>,
}

/// The `calls` and `sandboxes` a compiled revision permits (§7.4 rule 2).
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RevisionPermits {
    /// Operations of other agents the task may invoke.
    #[serde(default)]
    calls: Vec<String>,
    /// Sandbox classes the task may create.
    #[serde(default)]
    sandboxes: Vec<String>,
}

/// Creates, uses and deletes sandbox pods (§10).
#[derive(Clone)]
pub struct SandboxService {
    kube: kube::Client,
    store: Store,
    backend: Arc<dyn SandboxBackend>,
    policies: Arc<dyn PolicySource>,
    /// The longest a launch waits for its pod ([`SandboxConfig::launch_timeout`]):
    /// a `creating` row older than this (plus a margin) has no live launch.
    launch_timeout: std::time::Duration,
    exec_env: Option<Arc<dyn ExecEnv>>,
    /// The hook of member calls: [`Self::exec_env`], or one only member calls
    /// get ([`Self::with_member_exec_env`]).
    member_exec_env: Option<Arc<dyn ExecEnv>>,
    /// The server runs Nix ([`SandboxConfig::nix`]), so a Nix class's
    /// member commands may enter `nix develop`.
    nix: bool,
    /// Where the orgs' session workspaces (roadmap #42) live, so a swarm sandbox
    /// member's mounts can be materialized in its container
    /// ([`Self::with_workspace_stores`]).
    workspace_stores: Option<Arc<daimyo_archive::ObjectStores>>,
    /// One bucket for every org's workspaces, instead of the orgs' own
    /// ([`Self::with_workspace_bucket`]).
    workspace_bucket: Option<Arc<dyn object_store::ObjectStore>>,
    /// The running workspace saves of this process, by session.
    syncs: Arc<std::sync::Mutex<SyncTurns>>,
}

type SyncTurns = std::collections::HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>;

impl SandboxService {
    /// Builds a service with no org policies: only the Cedar baseline applies.
    pub fn new(kube: kube::Client, store: Store, cfg: SandboxConfig) -> Self {
        Self::with_policies(kube, store, cfg, Arc::new(StaticPolicies::empty()))
    }

    /// Builds a service whose authorization consults `policies` (§7.4).
    pub fn with_policies(
        kube: kube::Client,
        store: Store,
        cfg: SandboxConfig,
        policies: Arc<dyn PolicySource>,
    ) -> Self {
        let launch_timeout = cfg.launch_timeout();
        let nix = cfg.nix.is_some();
        let backend: Arc<dyn SandboxBackend> = if cfg.warm_pools.is_empty() {
            Arc::new(KataPodSandboxBackend::new(kube.clone(), cfg))
        } else {
            Arc::new(AgentSandboxBackend::new(kube.clone(), cfg))
        };
        Self {
            kube,
            store,
            backend,
            policies,
            launch_timeout,
            exec_env: None,
            member_exec_env: None,
            nix,
            workspace_stores: None,
            workspace_bucket: None,
            syncs: Arc::default(),
        }
    }

    /// Adds `hook`'s variables to every exec this service runs (§10.3).
    pub fn with_exec_env(mut self, hook: Arc<dyn ExecEnv>) -> Self {
        self.exec_env = Some(hook.clone());
        self.member_exec_env = Some(hook);
        self
    }

    /// Adds `hook`'s variables to member calls only, leaving plain
    /// sandbox execs without them.
    pub fn with_member_exec_env(mut self, hook: Arc<dyn ExecEnv>) -> Self {
        self.member_exec_env = Some(hook);
        self
    }

    /// Materializes swarm sandbox members' session mounts from the orgs'
    /// buckets in `stores`.
    pub fn with_workspace_stores(mut self, stores: Arc<daimyo_archive::ObjectStores>) -> Self {
        self.workspace_stores = Some(stores);
        self
    }

    /// Keeps every org's session workspaces in `bucket`.
    pub fn with_workspace_bucket(mut self, bucket: Arc<dyn object_store::ObjectStore>) -> Self {
        self.workspace_bucket = Some(bucket);
        self
    }

    /// Builds a service backed by a caller-supplied [`SandboxBackend`].
    pub fn with_backend(
        kube: kube::Client,
        store: Store,
        backend: Arc<dyn SandboxBackend>,
        policies: Arc<dyn PolicySource>,
    ) -> Self {
        Self {
            kube,
            store,
            backend,
            policies,
            launch_timeout: SandboxConfig::default().launch_timeout(),
            exec_env: None,
            member_exec_env: None,
            nix: false,
            workspace_stores: None,
            workspace_bucket: None,
            syncs: Arc::default(),
        }
    }

    /// Creates a sandbox, idempotently on `req.idempotency_key` (§10.1).
    ///
    /// Authorizes `sandbox::create` against the class, clamps the TTL (S2),
    /// refuses with `quota-exceeded` past the org's concurrency (S6), then
    /// creates the pod and waits for it to run.
    pub async fn create(
        &self,
        principal: &Principal,
        req: CreateSandbox,
    ) -> std::result::Result<SandboxView, Problem> {
        self.create_inner(principal, req).await.map_err(Into::into)
    }

    /// Reads one sandbox after authorizing `sandbox::use`.
    ///
    /// Unlike the operations that need a running pod, a read answers in every
    /// state, so a deleted sandbox reads back with state `deleted` (§10.1).
    pub async fn get(
        &self,
        principal: &Principal,
        id: &str,
    ) -> std::result::Result<SandboxView, Problem> {
        self.visible(principal, id, Action::SandboxUse)
            .await
            .map(|row| view(&row))
            .map_err(Into::into)
    }

    /// Runs a command and streams its output (S3).
    pub async fn exec(
        &self,
        principal: &Principal,
        id: &str,
        req: ExecRequest,
        stdin: Option<BoxStream<std::result::Result<Bytes, SandboxError>>>,
    ) -> std::result::Result<BoxStream<std::result::Result<ExecEvent, SandboxError>>, Problem> {
        self.exec_stream(principal, id, req, stdin)
            .await
            .map_err(Into::into)
    }

    /// Reads one file relative to `/workspace` (S4).
    pub async fn read_file(
        &self,
        principal: &Principal,
        id: &str,
        path: &str,
    ) -> std::result::Result<BoxStream<std::result::Result<Bytes, SandboxError>>, Problem> {
        self.read_file_stream(principal, id, path)
            .await
            .map_err(Into::into)
    }

    /// Writes one file relative to `/workspace` (S4).
    pub async fn write_file(
        &self,
        principal: &Principal,
        id: &str,
        path: &str,
        contents: BoxStream<std::result::Result<Bytes, SandboxError>>,
    ) -> std::result::Result<(), Problem> {
        self.write_file_once(principal, id, path, contents)
            .await
            .map_err(Into::into)
    }

    /// Downloads a tar archive of a workspace directory (S4).
    pub async fn get_archive(
        &self,
        principal: &Principal,
        id: &str,
        path: Option<&str>,
    ) -> std::result::Result<BoxStream<std::result::Result<Bytes, SandboxError>>, Problem> {
        self.archive_out_stream(principal, id, path)
            .await
            .map_err(Into::into)
    }

    /// Reads one file from a session pod's `/workspace` (§11a).
    ///
    /// The caller has authorized `session::read`; this only resolves the
    /// pod handle to the pod and runs the sandbox file read against its
    /// `agent` container. The path is normalized with the sandbox rules.
    pub async fn read_session_file(
        &self,
        handle: &serde_json::Value,
        session: &str,
        path: &str,
    ) -> std::result::Result<Vec<u8>, Problem> {
        let relative = crate::path::normalize(path).map_err(Problem::from)?;
        crate::session_pod::read_file(&self.kube, handle, session, &relative)
            .await
            .map_err(Into::into)
    }

    /// Writes one file into a session pod's `/workspace` (§11a).
    ///
    /// The caller has authorized `session::use`; this only resolves the
    /// pod handle to the pod and runs the sandbox file write against its
    /// `agent` container. The path is normalized with the sandbox rules,
    /// and the body streams straight through as it lands.
    pub async fn write_session_file(
        &self,
        handle: &serde_json::Value,
        session: &str,
        path: &str,
        contents: BoxStream<std::result::Result<Bytes, SandboxError>>,
    ) -> std::result::Result<(), Problem> {
        let relative = crate::path::normalize(path).map_err(Problem::from)?;
        crate::session_pod::write_file(&self.kube, handle, session, &relative, contents)
            .await
            .map_err(Into::into)
    }

    /// Tars one directory of a session pod's `/workspace` (§11a).
    pub async fn session_archive(
        &self,
        handle: &serde_json::Value,
        session: &str,
        path: Option<&str>,
    ) -> std::result::Result<Vec<u8>, Problem> {
        let relative = path
            .map(crate::path::normalize)
            .transpose()
            .map_err(Problem::from)?;
        crate::session_pod::archive(&self.kube, handle, session, relative.as_deref())
            .await
            .map_err(Into::into)
    }

    /// Lists one directory of a session pod's `/workspace` (§11a).
    pub async fn list_session_files(
        &self,
        handle: &serde_json::Value,
        session: &str,
        path: Option<&str>,
        recursive: bool,
    ) -> std::result::Result<Vec<crate::exec::ListingEntry>, Problem> {
        let relative = path
            .map(crate::path::normalize)
            .transpose()
            .map_err(Problem::from)?;
        crate::session_pod::list(&self.kube, handle, session, relative.as_deref(), recursive)
            .await
            .map_err(Into::into)
    }

    /// Extracts a tar archive into a workspace directory (S4).
    pub async fn put_archive(
        &self,
        principal: &Principal,
        id: &str,
        path: Option<&str>,
        archive: BoxStream<std::result::Result<Bytes, SandboxError>>,
    ) -> std::result::Result<(), Problem> {
        self.archive_in_once(principal, id, path, archive)
            .await
            .map_err(Into::into)
    }

    /// Deletes a sandbox after authorizing `sandbox::delete` (§10.1).
    ///
    /// A ready sandbox is torn down, and so is a failed one (G2-D2): whatever
    /// pod it left behind is removed and the row moves to `deleted`.
    pub async fn delete(
        &self,
        principal: &Principal,
        id: &str,
    ) -> std::result::Result<(), Problem> {
        let row = self
            .visible(principal, id, Action::SandboxDelete)
            .await
            .map_err(Problem::from)?;
        if !matches!(row.state, SandboxState::Ready | SandboxState::Failed) {
            return Err(conflict(&row).into());
        }
        self.destroy(&row).await.map_err(Into::into)
    }

    /// Deletes every sandbox a workload owns.
    ///
    /// The engine calls this on every terminal transition of a task and when
    /// a session closes, so it authorizes nothing: the workload ending is
    /// the authority (§10).
    pub async fn delete_owned_by(&self, workload: &daimyo_types::workload::Workload) -> Result<()> {
        let mut tx = self.store.engine_tx().await?;
        let owned = sandboxes::list_owned_by_workload(&mut tx, workload).await?;
        drop(tx);
        for row in owned {
            self.destroy(&row).await?;
        }
        Ok(())
    }

    /// Deletes every sandbox whose TTL has passed and returns how many
    /// finished as `deleted`.
    ///
    /// [`SandboxService::task_reaper`] is this in a loop under its own lock;
    /// it is public so a caller (or a test) can run one pass directly.
    pub async fn reap_expired(&self) -> Result<usize> {
        let mut tx = self.store.engine_tx().await?;
        let expired = sandboxes::list_expired(&mut tx, Utc::now()).await?;
        drop(tx);
        let mut reaped = 0;
        for row in &expired {
            if self.keeps_unsaved_work(row).await? {
                continue;
            }
            match self.destroy(row).await {
                Ok(()) => reaped += 1,
                Err(err) => {
                    tracing::warn!(sandbox = %row.id, error = %err, "reaping sandbox failed");
                }
            }
        }
        Ok(reaped)
    }

    /// Whether an expired sandbox is a running swarm pod that still holds
    /// unsaved work and has [`UNSAVED_GRACE`] left to save it in.
    async fn keeps_unsaved_work(&self, row: &SandboxRow) -> Result<bool> {
        if row.state != SandboxState::Ready {
            return Ok(false);
        }
        let mut conn = self.store.engine_conn().await?;
        if !daimyo_store::swarm_sandbox_slots::unsaved(&mut conn, &row.id).await? {
            return Ok(false);
        }
        let keep = Utc::now() < row.expires_at + UNSAVED_GRACE;
        if !keep {
            tracing::error!(org = %row.org_id, sandbox = %row.id,
                "an expired swarm pod goes with work that could neither be saved nor archived");
        }
        Ok(keep)
    }

    /// Deletes sandbox pods no live row accounts for and returns how many.
    ///
    /// A pod labelled `daimyo.shdr.ch/sandbox=<id>` whose row is missing or
    /// `deleted` is an orphan: its replica died mid-create, or a delete raced
    /// the create. [`SandboxService::task_reaper`] runs this on every pass;
    /// one org's failure does not stop the others.
    pub async fn reap_orphans(&self) -> Result<usize> {
        let orgs = {
            let mut conn = self.store.engine_conn().await?;
            daimyo_store::orgs::list(&mut conn).await?
        };
        let mut reaped = 0;
        for row in orgs {
            let Ok(org) = OrgName::new(&row.org_id) else {
                continue;
            };
            match self.reap_org_orphans(&org).await {
                Ok(count) => reaped += count,
                Err(err) => {
                    tracing::warn!(%org, error = %err, "reaping orphan sandbox pods failed");
                }
            }
        }
        Ok(reaped)
    }

    /// Resolves `creating` sandboxes no live launch owns and returns how many
    /// (G18).
    ///
    /// A launch gives up its launch timeout after it starts and fails its own
    /// row, so a row still `creating` a margin later belonged to a replica that
    /// died mid-create: nothing would ever move it, and its quota slot, CPU and
    /// pod would stay held. A pod that is genuinely running makes the sandbox
    /// `ready`; a pod that is gone, finished or still pending fails it through
    /// the launch's own failure path, which removes the pod. One org's failure
    /// does not stop the others.
    ///
    /// [`SandboxService::task_reaper`] runs this on every pass, so replicas do
    /// not race on it: it holds [`LockKey::SandboxReaper`] while it runs.
    pub async fn resolve_stale_creating(&self) -> Result<usize> {
        let stale_before = Utc::now()
            - TimeDelta::seconds((self.launch_timeout + STALE_CREATE_MARGIN).as_secs() as i64);
        let mut tx = self.store.engine_tx().await?;
        let mut stale = sandboxes::list_creating_before(&mut tx, stale_before).await?;
        // The start of a swarm pod may wait for room, and is adopted, not failed.
        let launching = daimyo_store::workspace_queue::launching(&mut tx).await?;
        stale.retain(|row| !launching.contains(&row.id));
        drop(tx);
        let mut by_org: BTreeMap<String, Vec<SandboxRow>> = BTreeMap::new();
        for row in stale {
            by_org.entry(row.org_id.clone()).or_default().push(row);
        }
        let mut resolved = 0;
        for (org_id, rows) in by_org {
            let Ok(org) = OrgName::new(&org_id) else {
                continue;
            };
            match self.resolve_org_creating(&org, &rows).await {
                Ok(count) => resolved += count,
                Err(err) => {
                    tracing::warn!(%org, error = %err, "resolving stale sandbox creates failed");
                }
            }
        }
        Ok(resolved)
    }

    /// One org's stale `creating` sandboxes, judged against one listing of its
    /// pods: a pod that is running means the launch had started it, so the row
    /// catches up to `ready`; every other row goes through `fail`.
    ///
    /// Never finishes rows on a missing `orgs` row alone: a transient Org CR
    /// delete/recreate must not mark live sandboxes `deleted`. Only a
    /// confirmed-absent tasks namespace (HTTP 404) finishes rows without
    /// deleting pods.
    async fn resolve_org_creating(&self, org: &OrgName, rows: &[SandboxRow]) -> Result<usize> {
        let listed = match self
            .pods(org)
            .list(&ListParams::default().labels(manifest::LABEL_SANDBOX))
            .await
        {
            Ok(listed) => listed,
            Err(err) => {
                if self.tasks_namespace_missing(org).await {
                    let reason = self.missing_namespace_reason(org).await;
                    return self
                        .finish_rows_without_pod_delete(org, rows, &reason)
                        .await;
                }
                return Err(err.into());
            }
        };
        let mut by_name: BTreeMap<String, Pod> = BTreeMap::new();
        let mut by_sandbox_id: BTreeMap<String, Pod> = BTreeMap::new();
        for pod in listed.items {
            if let Some(id) = pod.labels().get(manifest::LABEL_SANDBOX)
                && id != manifest::WARMPOOL_SENTINEL
            {
                by_sandbox_id.insert(id.clone(), pod.clone());
            }
            by_name.insert(pod.name_any(), pod);
        }
        let mut resolved = 0;
        for row in rows {
            let name = pod_of(row);
            let matched = by_sandbox_id.get(&row.id).or_else(|| by_name.get(&name));
            let done = if let Some(pod) = matched.filter(|pod| pod_running(pod)) {
                self.mark_ready(&row.id, org, &pod.name_any()).await?
            } else {
                self.fail(&row.id, org).await
            };
            if done {
                tracing::info!(%org, sandbox = %row.id, "resolved a stale sandbox create");
                resolved += 1;
            }
        }
        Ok(resolved)
    }

    /// Deletes sandboxes whose TTL has passed, resolves creates no live launch
    /// owns, and deletes pods no live row accounts for, forever, under
    /// `LockKey::SandboxReaper`.
    ///
    /// A replica that cannot take the lock waits and retries until `shutdown`
    /// (D17); expiry is re-checked on every pass, so a sandbox is reaped at most
    /// a [`REAPER_INTERVAL`] late. A holder whose lock is lost (its session
    /// died) stops reaping and goes back to retrying the lock.
    pub async fn task_reaper(self: Arc<Self>, shutdown: CancellationToken) {
        loop {
            if shutdown.is_cancelled() {
                return;
            }
            match self.store.try_advisory_lock(LockKey::SandboxReaper).await {
                Ok(Some(guard)) => {
                    tracing::info!("sandbox reaper holds its lock");
                    let lost = tokio::select! {
                        () = guard.lost() => true,
                        _ = async {
                            tokio::join!(self.reap_loop(&shutdown), self.sweep_loop(&shutdown))
                        } => false,
                    };
                    if !lost {
                        if let Err(err) = guard.release().await {
                            tracing::warn!(error = %err, "releasing the sandbox reaper lock failed");
                        }
                        return;
                    }
                    tracing::warn!(
                        "sandbox reaper lost its lock; stopping until it takes it again"
                    );
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(error = %err, "sandbox reaper could not take its lock");
                }
            }
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(REAPER_INTERVAL) => {}
            }
        }
    }
}

impl SandboxService {
    async fn create_inner(&self, principal: &Principal, req: CreateSandbox) -> Result<SandboxView> {
        let org = principal.org();
        self.authorize(
            principal,
            Action::SandboxCreate,
            Resource::SandboxClass {
                org: org.clone(),
                class: req.class.clone(),
            },
        )
        .await?;

        let mut tx = self.store.org_tx(org).await?;
        let id = ulid::Ulid::generate().to_string();
        if let Some(key) = &req.idempotency_key {
            // Claimed before the row exists, as task admission claims its key
            // (§8.2): a concurrent repeat waits on this claim and gets this
            // sandbox back, and a repeat of a different request is refused.
            let hash = request_hash(&req);
            let key_ref = KeyRef {
                org_id: org.as_str(),
                scope: IDEMPOTENCY_SCOPE,
                principal: "",
                key: key.as_str(),
            };
            match idempotency::claim(&mut tx, key_ref, &id, &hash).await? {
                Claim::Owned => {}
                Claim::Held {
                    resource_id,
                    request_hash: held,
                } => {
                    if held.is_some_and(|held| held != hash) {
                        return Err(SandboxError::KeyReused);
                    }
                    let row = sandboxes::get(&mut tx, &resource_id)
                        .await?
                        .ok_or(SandboxError::NotFound { id: resource_id })?;
                    return Ok(view(&row));
                }
            }
        }

        let class = self.class_of(&mut tx, org, &req.class).await?;
        if class.swarm.is_some() {
            return Err(SandboxError::Invalid {
                detail: format!(
                    "sandbox class {} is swarm-shared: declare it as a swarm's `sandbox` instead",
                    req.class
                ),
            });
        }
        let image = resolve_image(&class, req.image.as_deref())?;
        let ttl = self.clamp_ttl(principal, req.ttl, &class, &mut tx).await?;
        self.enforce_quota(&mut tx, org).await?;
        let launch_remote_browser = self.workload_has_remote_browser(&mut tx, principal).await?;

        let expires_at = Utc::now() + ttl;
        let (owner_kind, owner) = owner_of(principal);
        sandboxes::insert(
            &mut tx,
            &sandboxes::NewSandbox {
                id: id.clone(),
                org: org.clone(),
                class: req.class.clone(),
                owner_kind,
                owner,
                image: image.clone(),
                expires_at,
                labels: req.labels.clone(),
                pod: manifest::pod_name(&id),
            },
        )
        .await?;
        self.emit(&mut tx, org, &id, SandboxState::Creating, None)
            .await?;
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;

        let custom_image = req.image.is_some();
        let owner_task = principal.workload().map(|workload| workload.to_string());
        let launch_class = req.class.clone();
        let launch_image = image.clone();
        let launch_resources = class.resources.clone();
        let launch_env = class.env.clone();
        let launch_nix = class.nix;
        let launch_runtime_class = class.runtime_class_name.clone();
        let ttl_seconds = ttl.num_seconds();
        // The launch runs in its own task: a caller that goes away (an MCP
        // client timing out, a proxy closing the request) drops this future,
        // and a launch dropped mid-way left the row `creating` with its pod
        // running, holding quota and refusing deletion (409 "is creating").
        let service = self.clone();
        let (launch_id, launch_org) = (id.clone(), org.clone());
        let launched = tokio::spawn(async move {
            let req = SandboxLaunchRequest {
                org: &launch_org,
                id: &launch_id,
                class: &launch_class,
                image: &launch_image,
                custom_image,
                resources: &launch_resources,
                ttl_seconds,
                expires_at,
                owner_task: owner_task.as_deref(),
                env: &launch_env,
                nix: launch_nix,
                runtime_class: launch_runtime_class.as_deref(),
                remote_browser: launch_remote_browser,
                swarm_pod: None,
            };
            let result = match service.backend.launch(&req).await {
                Ok(pod_name) => service
                    .mark_ready(&launch_id, &launch_org, &pod_name)
                    .await
                    .map(|_| ()),
                Err(err) => Err(err),
            };
            if result.is_err() {
                service.fail(&launch_id, &launch_org).await;
            }
            result
        })
        .await
        .map_err(|err| SandboxError::Exec(format!("sandbox launch task ended: {err}")))?;
        launched?;
        let mut tx = self.store.org_tx(org).await?;
        let row = sandboxes::get(&mut tx, &id)
            .await?
            .ok_or(SandboxError::NotFound { id: id.clone() })?;
        Ok(view(&row))
    }

    /// Authorizes `action` against the sandbox and requires it to be usable.
    async fn usable(&self, principal: &Principal, id: &str, action: Action) -> Result<SandboxRow> {
        let row = self.visible(principal, id, action).await?;
        if row.state != SandboxState::Ready {
            return Err(conflict(&row));
        }
        Ok(row)
    }

    /// Loads the sandbox and authorizes `action` against it, in any state.
    async fn visible(&self, principal: &Principal, id: &str, action: Action) -> Result<SandboxRow> {
        let mut tx = self.store.org_tx(principal.org()).await?;
        let row = sandboxes::get(&mut tx, id)
            .await?
            .ok_or_else(|| SandboxError::NotFound { id: id.to_owned() })?;
        let attached = daimyo_store::swarm_sandboxes::of_sandbox(&mut tx, id).await?;
        drop(tx);
        self.authorize(
            principal,
            action,
            Resource::Sandbox {
                org: principal.org().clone(),
                id: row.id.clone(),
                owner: row.owner.clone(),
                class: row.class.clone(),
                swarm: attached.as_ref().map(|a| a.swarm_id.clone()),
                swarm_members: attached.map(|a| a.members).unwrap_or_default(),
            },
        )
        .await?;
        Ok(row)
    }

    /// The `exec` body: authorize, clamp, then attach.
    async fn exec_stream(
        &self,
        principal: &Principal,
        id: &str,
        mut req: ExecRequest,
        stdin: Option<BoxStream<std::result::Result<Bytes, SandboxError>>>,
    ) -> Result<BoxStream<std::result::Result<ExecEvent, SandboxError>>> {
        let row = self.usable(principal, id, Action::SandboxUse).await?;
        if let Some(cwd) = &req.cwd {
            crate::path::normalize(cwd)?;
        }
        let timeout = crate::ttl::clamp_exec_timeout(
            req.timeout_seconds.map(std::time::Duration::from_secs),
            Utc::now(),
            row.expires_at,
        )
        .ok_or_else(|| SandboxError::Conflict {
            id: row.id.clone(),
            state: "expired".to_owned(),
            message: None,
        })?;
        req.timeout_seconds = Some(timeout.as_secs());
        let mut hidden_env = Vec::new();
        if let Some(hook) = &self.exec_env {
            let exec_id = ulid::Ulid::generate().to_string();
            hidden_env = hook
                .env(ExecEnvContext {
                    principal,
                    sandbox: &row.id,
                    exec: &exec_id,
                    timeout,
                    git_fence: req.git_fence.as_ref(),
                    held_leases: false,
                    env: &req.env,
                })
                .await?;
        }
        let pods = self.pods(principal.org());
        // Wrap in `timeout -k 5` so expiration kills the process group instead
        // of only detaching the exec stream.
        req.command = crate::exec::bounded_argv(req.command, timeout);
        let result =
            crate::exec::exec(target(&pods, &row), &req, &hidden_env, stdin, timeout).await;
        self.on_pod(&row, result).await
    }

    /// The `read_file` body: authorize, then `cat` the path.
    async fn read_file_stream(
        &self,
        principal: &Principal,
        id: &str,
        path: &str,
    ) -> Result<BoxStream<std::result::Result<Bytes, SandboxError>>> {
        let row = self.usable(principal, id, Action::SandboxUse).await?;
        let relative = crate::path::normalize(path)?;
        let pods = self.pods(principal.org());
        let result = crate::exec::read_file(target(&pods, &row), &relative).await;
        self.on_pod(&row, result).await
    }

    /// The `write_file` body: authorize, then `tee` the path.
    async fn write_file_once(
        &self,
        principal: &Principal,
        id: &str,
        path: &str,
        contents: BoxStream<std::result::Result<Bytes, SandboxError>>,
    ) -> Result<()> {
        let row = self.usable(principal, id, Action::SandboxUse).await?;
        let relative = crate::path::normalize(path)?;
        let pods = self.pods(principal.org());
        let result = crate::exec::write_file(target(&pods, &row), &relative, contents).await;
        self.on_pod(&row, result).await
    }

    /// The `get_archive` body: authorize, then `tar -c` the directory.
    async fn archive_out_stream(
        &self,
        principal: &Principal,
        id: &str,
        path: Option<&str>,
    ) -> Result<BoxStream<std::result::Result<Bytes, SandboxError>>> {
        let row = self.usable(principal, id, Action::SandboxUse).await?;
        let relative = path.map(crate::path::normalize).transpose()?;
        let pods = self.pods(principal.org());
        let result = crate::exec::get_archive(target(&pods, &row), relative.as_deref()).await;
        self.on_pod(&row, result).await
    }

    /// The `put_archive` body: authorize, then `tar -x` into the directory.
    async fn archive_in_once(
        &self,
        principal: &Principal,
        id: &str,
        path: Option<&str>,
        archive: BoxStream<std::result::Result<Bytes, SandboxError>>,
    ) -> Result<()> {
        let row = self.usable(principal, id, Action::SandboxUse).await?;
        let relative = path.map(crate::path::normalize).transpose()?;
        let pods = self.pods(principal.org());
        let result =
            crate::exec::put_archive(target(&pods, &row), relative.as_deref(), archive).await;
        self.on_pod(&row, result).await
    }

    /// Evaluates and audits `action` through Cedar and refuses with the
    /// determining policies.
    async fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: Resource,
    ) -> Result<Decision> {
        let policies = self.policies.policies(principal.org()).await?;
        let authorizer = Authorizer::for_org(&policies).map_err(|err| SandboxError::Invalid {
            detail: format!("org policies failed to load: {err}"),
        })?;
        let resource_name = resource.to_string();
        let decision = authorizer
            .authorize(
                &self.store,
                &AuthzRequest {
                    principal: principal.clone(),
                    action,
                    resource,
                    context: self.task_context(principal).await?,
                },
                None,
            )
            .await?;
        if decision.allowed {
            Ok(decision)
        } else {
            tracing::warn!(
                org = %principal.org(),
                principal = %principal.sub(),
                action = %action,
                resource = %resource_name,
                policies = ?decision.policy_ids,
                "sandbox action denied by policy"
            );
            Err(SandboxError::Denied {
                policies: decision.policy_ids,
            })
        }
    }

    /// Reports whether the compiled revision `revision` declares a remote
    /// browser grant.
    pub(super) async fn revision_has_remote_browser(
        conn: &mut sqlx::PgConnection,
        org: &OrgName,
        agent: &str,
        revision: &str,
    ) -> Result<bool> {
        let Some(row) = daimyo_store::revisions::get(conn, org.as_str(), agent, revision).await?
        else {
            return Ok(false);
        };
        let declared: RevisionGrants = serde_json::from_value(row.compiled).unwrap_or_default();
        Ok(manifest::has_remote_browser_grant(&declared.grants))
    }

    /// Reports whether `principal` holds a remote browser grant, honoring any
    /// narrowed `effective_grants` stored for the workload.
    async fn workload_has_remote_browser(
        &self,
        conn: &mut sqlx::PgConnection,
        principal: &Principal,
    ) -> Result<bool> {
        let Principal::Workload {
            org,
            agent,
            revision,
            workload,
            ..
        } = principal
        else {
            return Ok(false);
        };
        if let Some(state) = daimyo_store::grant_state::get_workload(conn, workload).await?
            && let Some(grants) = state.effective_grants
        {
            return Ok(manifest::has_remote_browser_grant(&grants));
        }
        Self::revision_has_remote_browser(conn, org, agent.as_str(), revision.as_str()).await
    }

    /// The `calls` and `sandboxes` a workload principal's revision permits (§7.4).
    async fn task_context(&self, principal: &Principal) -> Result<AuthzContext> {
        let Principal::Workload {
            org,
            agent,
            revision,
            ..
        } = principal
        else {
            return Ok(AuthzContext::default());
        };
        let mut tx = self.store.org_tx(org).await?;
        let compiled =
            daimyo_store::revisions::get(&mut tx, org.as_str(), agent.as_str(), revision.as_str())
                .await?
                .map(|row| row.compiled);
        let permits: RevisionPermits = compiled
            .and_then(|compiled| serde_json::from_value(compiled).ok())
            .unwrap_or_default();
        Ok(AuthzContext {
            calls: permits.calls,
            sandboxes: permits.sandboxes,
            ..AuthzContext::default()
        })
    }

    /// The class spec. An unknown class is `does not exist`; a known one that
    /// is not ready (its image is not a digest, or its limits are out of
    /// bounds) is `not ready`.
    async fn class_of(
        &self,
        conn: &mut sqlx::PgConnection,
        org: &OrgName,
        name: &str,
    ) -> Result<SandboxClassSpec> {
        let row = sandboxes::get_class(conn, org.as_str(), name)
            .await?
            .ok_or_else(|| SandboxError::ClassNotFound {
                class: name.to_owned(),
            })?;
        if !row.ready {
            return Err(SandboxError::ClassNotReady {
                class: name.to_owned(),
            });
        }
        serde_json::from_value(row.spec).map_err(|err| SandboxError::Invalid {
            detail: format!("sandbox class {name} has an unreadable spec: {err}"),
        })
    }

    /// Refuses once the org's non-deleted sandboxes reach its quota (S6).
    async fn enforce_quota(&self, conn: &mut sqlx::PgConnection, org: &OrgName) -> Result<()> {
        self.enforce_quota_excluding(conn, org, None).await
    }

    /// Like [`Self::enforce_quota`], excluding `exclude_sandbox_id` so a queued
    /// swarm pod launch never counts against itself.
    async fn enforce_quota_excluding(
        &self,
        conn: &mut sqlx::PgConnection,
        org: &OrgName,
        exclude_sandbox_id: Option<&str>,
    ) -> Result<()> {
        let count = sandboxes::count_active_by_org_excluding(conn, org, exclude_sandbox_id).await?;
        let quotas: Quotas = daimyo_store::orgs::get(conn, org.as_str())
            .await?
            .and_then(|row| {
                row.spec
                    .get("quotas")
                    .and_then(|quotas| serde_json::from_value(quotas.clone()).ok())
            })
            .unwrap_or_default();
        let limit = i64::from(quotas.concurrent_sandboxes());
        if count >= limit {
            return Err(SandboxError::Quota {
                retry_after: DEFAULT_RETRY_AFTER,
            });
        }
        Ok(())
    }

    /// The TTL actually granted (S2).
    async fn clamp_ttl(
        &self,
        principal: &Principal,
        requested: Option<TimeDelta>,
        class: &SandboxClassSpec,
        conn: &mut sqlx::PgConnection,
    ) -> Result<TimeDelta> {
        let deadline = match principal {
            Principal::Workload {
                workload: daimyo_types::workload::Workload::Task(task),
                ..
            } => Some(
                daimyo_store::tasks::get(conn, task)
                    .await?
                    .ok_or_else(|| SandboxError::NotFound {
                        id: task.to_string(),
                    })?
                    .deadline,
            ),
            Principal::Workload {
                workload: daimyo_types::workload::Workload::Session(session),
                ..
            } => Some(
                daimyo_store::sessions::get(conn, session)
                    .await?
                    .ok_or_else(|| SandboxError::NotFound {
                        id: session.to_string(),
                    })?
                    .expires_at,
            ),
            _ => None,
        };
        crate::ttl::clamp_ttl(requested, class, principal, Utc::now(), deadline).ok_or_else(|| {
            SandboxError::Invalid {
                detail: "the owning workload has no time left".to_owned(),
            }
        })
    }

    /// Records `ready` for a sandbox whose pod is running and emits the change,
    /// returning whether the row moved: `false` when it was no longer
    /// `creating`, since a delete or the stale-create sweep got there first.
    async fn mark_ready(&self, id: &str, org: &OrgName, pod: &str) -> Result<bool> {
        let pod_uid = self
            .pods(org)
            .get_opt(pod)
            .await
            .ok()
            .flatten()
            .and_then(|p| p.metadata.uid);
        let mut tx = self.store.org_tx(org).await?;
        let changed = sandboxes::transition(
            &mut tx,
            id,
            SandboxState::Creating,
            SandboxState::Ready,
            Some(pod),
        )
        .await?;
        if changed {
            if let Some(uid) = pod_uid.as_deref() {
                sandboxes::set_pod_uid(&mut tx, id, uid).await?;
            }
            self.emit(&mut tx, org, id, SandboxState::Ready, None)
                .await?;
        }
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        Ok(changed)
    }

    /// Records `failed` when a pod could not be started, returning whether the
    /// row moved. The pod (or SandboxClaim) it may have left behind goes first:
    /// a failed sandbox holds no quota slot, so nothing may keep running for it (G2-D2).
    async fn fail(&self, id: &str, org: &OrgName) -> bool {
        self.remove_sandbox_objects(org, id, None).await;
        let Ok(mut tx) = self.store.org_tx(org).await else {
            return false;
        };
        let changed = sandboxes::transition(
            &mut tx,
            id,
            SandboxState::Creating,
            SandboxState::Failed,
            None,
        )
        .await
        .unwrap_or(false);
        if changed
            && let Err(err) = self
                .emit(&mut tx, org, id, SandboxState::Failed, None)
                .await
        {
            tracing::warn!(sandbox = %id, error = %err, "could not record the failure event");
            return false;
        }
        if let Err(err) = tx.commit().await {
            tracing::warn!(sandbox = %id, error = %err, "could not record the failure state");
            return false;
        }
        changed
    }

    /// Whether `org` is configured on this server (present in the mirrored
    /// `orgs` table).
    async fn org_configured(&self, org: &OrgName) -> Result<bool> {
        let mut conn = self.store.engine_conn().await?;
        Ok(daimyo_store::orgs::get(&mut conn, org.as_str())
            .await?
            .is_some())
    }

    /// Whether `org`'s tasks namespace (`<org>-tasks`) is confirmed absent
    /// (HTTP 404 on `GET /api/v1/namespaces/<org>-tasks`).
    ///
    /// Any other outcome — namespace exists (200), RBAC denial (403), or a
    /// transient API error — returns `false`, so a 403 inside a namespace that
    /// does exist (or cannot be confirmed absent) remains an error.
    async fn tasks_namespace_missing(&self, org: &OrgName) -> bool {
        let ns = daimyo_types::crd::tasks_namespace(org);
        let namespaces: Api<Namespace> = Api::all(self.kube.clone());
        matches!(namespaces.get_opt(&ns).await, Ok(None))
    }

    /// Finishes `row` as `deleted` with `reason` without calling Kubernetes,
    /// logging once when the transition is applied.
    async fn finish_without_pod_delete(
        &self,
        row: &SandboxRow,
        org: &OrgName,
        from: SandboxState,
        reason: &str,
    ) -> Result<bool> {
        let mut tx = self.store.org_tx(org).await?;
        let changed = sandboxes::finish_deleted_with_reason(&mut tx, &row.id, from, reason).await?;
        if changed {
            self.emit(&mut tx, org, &row.id, SandboxState::Deleted, Some(reason))
                .await?;
        }
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        if changed {
            tracing::info!(
                %org,
                sandbox = %row.id,
                %reason,
                "finished sandbox as deleted"
            );
        }
        Ok(changed)
    }

    async fn finish_rows_without_pod_delete(
        &self,
        org: &OrgName,
        rows: &[SandboxRow],
        reason: &str,
    ) -> Result<usize> {
        let mut finished = 0;
        for row in rows {
            if self
                .finish_without_pod_delete(row, org, row.state, reason)
                .await?
            {
                finished += 1;
            }
        }
        Ok(finished)
    }

    /// Explains why a sandbox was finished without a Kubernetes pod delete
    /// after confirming `<org>-tasks` is absent (404).
    async fn missing_namespace_reason(&self, org: &OrgName) -> String {
        let ns = daimyo_types::crd::tasks_namespace(org);
        match self.org_configured(org).await {
            Ok(false) => {
                format!("org {org} is not configured and tasks namespace {ns} does not exist")
            }
            _ => format!("tasks namespace {ns} does not exist"),
        }
    }

    /// Deletes the pod (and any SandboxClaim) and records `deleted`, emitting
    /// both state changes.
    ///
    /// Always attempts the Kubernetes delete first so expired sandboxes in an
    /// existing tasks namespace still have their pods removed (even if the
    /// org's mirrored row briefly disappeared). Only when the delete fails and
    /// `GET /api/v1/namespaces/<org>-tasks` confirms the tasks namespace does
    /// not exist (404) is the sandbox finished as `deleted` with a reason,
    /// once, with one log line. A 403 in an existing namespace stays an error.
    async fn destroy(&self, row: &SandboxRow) -> Result<()> {
        let org = OrgName::new(&row.org_id).map_err(|source| {
            daimyo_store::StoreError::invalid_id("org", row.org_id.clone(), source)
        })?;
        let mut tx = self.store.org_tx(&org).await?;
        // A retry after a failed pod delete is already in `deleting`.
        let changed = if row.state == SandboxState::Deleting {
            false
        } else {
            sandboxes::transition(&mut tx, &row.id, row.state, SandboxState::Deleting, None).await?
        };
        if changed {
            self.emit(&mut tx, &org, &row.id, SandboxState::Deleting, None)
                .await?;
        }
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;

        if let Err(err) = self.backend.delete(&org, &row.id, row.pod.as_deref()).await {
            if self.tasks_namespace_missing(&org).await {
                let reason = self.missing_namespace_reason(&org).await;
                self.finish_without_pod_delete(row, &org, SandboxState::Deleting, &reason)
                    .await?;
                return Ok(());
            }
            return Err(err);
        }
        let mut tx = self.store.org_tx(&org).await?;
        let changed = sandboxes::transition(
            &mut tx,
            &row.id,
            SandboxState::Deleting,
            SandboxState::Deleted,
            None,
        )
        .await?;
        if changed {
            self.emit(&mut tx, &org, &row.id, SandboxState::Deleted, None)
                .await?;
        }
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        Ok(())
    }

    /// One pass of expiry, stale-create resolution and orphan deletion,
    /// repeating until `shutdown`.
    async fn reap_loop(&self, shutdown: &CancellationToken) {
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(REAPER_INTERVAL) => {}
            }
            if let Err(err) = self.reconcile_lost().await {
                tracing::warn!(error = %err, "sandbox pod reconciliation failed");
            }
            if let Err(err) = self.resolve_stale_creating().await {
                tracing::warn!(error = %err, "stale sandbox create pass failed");
            }
            if let Err(err) = self.reap_once().await {
                tracing::warn!(error = %err, "sandbox reap pass failed");
            }
            if let Err(err) = self.reap_orphans().await {
                tracing::warn!(error = %err, "orphan sandbox pod pass failed");
            }
        }
    }

    /// Releases and retires swarm sandboxes until `shutdown`. A release saves
    /// a whole workspace, so it runs beside [`Self::reap_loop`], not in it.
    async fn sweep_loop(&self, shutdown: &CancellationToken) {
        let mut wake = daimyo_store::log_wake::LogWake::work(
            &self.store,
            daimyo_store::workspace_queue::WAKE_TOPIC,
        );
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = wake.changed() => {
                    // One sweep for a burst of changes.
                    tokio::time::sleep(SWEEP_PAUSE).await;
                    wake.drain();
                }
                () = tokio::time::sleep(REAPER_INTERVAL) => {}
            }
            if let Err(err) = self.sweep_swarm_pods().await {
                tracing::warn!(error = %err, "swarm sandbox sweep failed");
            }
        }
    }

    /// Deletes every sandbox whose TTL has passed.
    async fn reap_once(&self) -> Result<()> {
        self.reap_expired().await.map(|_| ())
    }

    /// Deletes one org's sandbox pods (and claims) that no live row accounts for.
    async fn reap_org_orphans(&self, org: &OrgName) -> Result<usize> {
        let pods = self.pods(org);
        let listed = pods
            .list(&ListParams::default().labels(manifest::LABEL_SANDBOX))
            .await?;
        let mut reaped = 0;
        for pod in listed.items {
            let Some(id) = pod.labels().get(manifest::LABEL_SANDBOX) else {
                continue;
            };
            // Pre-warmed `SandboxWarmPool` pods carry the sentinel label so
            // `daimyo-sandbox-egress-deny` matches them before claim; they are
            // owned by the agent-sandbox controller, never orphans.
            if id == manifest::WARMPOOL_SENTINEL {
                continue;
            }
            let mut conn = self.store.engine_conn().await?;
            let row = sandboxes::get(&mut conn, id).await?;
            drop(conn);
            if !row.is_none_or(|row| row.state == SandboxState::Deleted) {
                continue;
            }
            let name = pod.name_any();
            match self.backend.delete(org, id, Some(&name)).await {
                Ok(()) => {
                    tracing::info!(%org, sandbox = %id, pod = %name, "deleted an orphan sandbox pod");
                    reaped += 1;
                }
                Err(err) => {
                    tracing::warn!(%org, sandbox = %id, pod = %name, error = %err, "deleting an orphan sandbox pod failed");
                }
            }
        }
        for (claim_name, id) in self.backend.list_claims(org).await? {
            if id == manifest::WARMPOOL_SENTINEL {
                continue;
            }
            let mut conn = self.store.engine_conn().await?;
            let row = sandboxes::get(&mut conn, &id).await?;
            drop(conn);
            if !row.is_none_or(|row| row.state == SandboxState::Deleted) {
                continue;
            }
            match self.backend.delete_claim(org, &claim_name).await {
                Ok(()) => {
                    tracing::info!(%org, sandbox = %id, claim = %claim_name, "deleted an orphan SandboxClaim");
                    reaped += 1;
                }
                Err(err) => {
                    tracing::warn!(%org, sandbox = %id, claim = %claim_name, error = %err, "deleting an orphan SandboxClaim failed");
                }
            }
        }
        Ok(reaped)
    }

    /// Appends a `daimyo.sandbox.v1` event to the outbox (§12.1).
    ///
    /// The sequence and the class come from the sandbox row, which the caller
    /// has just inserted or transitioned in the same transaction: the
    /// per-sandbox sequence counts up from 1 and every event names the class.
    async fn emit(
        &self,
        conn: &mut sqlx::PgConnection,
        org: &OrgName,
        id: &str,
        state: SandboxState,
        message: Option<&str>,
    ) -> Result<()> {
        let head = sandboxes::next_event(conn, id).await?;
        let mut data = json!({ "id": id, "state": state.as_str(), "class": head.class });
        if let Some(message) = message {
            data["message"] = json!(message);
        }
        let event = CloudEvent::new(
            format!("/orgs/{org}"),
            format!("sandboxes/{id}"),
            SANDBOX_V1,
            head.sequence,
            data,
        );
        daimyo_store::outbox::insert(conn, org.as_str(), &sandbox_subject(org, id), &json!(event))
            .await?;
        Ok(())
    }

    /// Deletes a sandbox's pod and any `SandboxClaim`, tolerating objects
    /// already gone. A failure is logged: the reaper removes what this misses
    /// when the row expires.
    async fn remove_sandbox_objects(&self, org: &OrgName, id: &str, pod_name: Option<&str>) {
        if let Err(err) = self.backend.delete(org, id, pod_name).await {
            tracing::warn!(%org, sandbox = %id, pod = ?pod_name, error = %err, "deleting sandbox objects failed");
        }
    }

    /// Marks each sandbox whose pod is gone, or has finished, as `failed`, and
    /// returns how many (G2-D1). A pod that ended `DeadlineExceeded` past its
    /// sandbox's TTL is left to the reaper, which deletes it (G3-01).
    ///
    /// Checked for every `ready` sandbox, and for each `creating` one older than
    /// twice a launch's start timeout (its replica died mid-create; a live launch
    /// is never that old). Each org's pods are listed once. A `creating` sandbox
    /// with a recorded swarm pod start is skipped however old it is: it may wait
    /// with no pod, and only its launch task knows whether one was created.
    /// [`SandboxService::task_reaper`] runs this on every pass.
    pub async fn reconcile_lost(&self) -> Result<usize> {
        let creating_before =
            Utc::now() - TimeDelta::seconds(2 * self.launch_timeout.as_secs() as i64);
        let mut tx = self.store.engine_tx().await?;
        let candidates = sandboxes::list_unreconciled(&mut tx, creating_before).await?;
        let launching = daimyo_store::workspace_queue::launching(&mut tx).await?;
        drop(tx);
        let mut by_org: BTreeMap<String, Vec<SandboxRow>> = BTreeMap::new();
        for row in candidates {
            if row.state == SandboxState::Creating && launching.contains(&row.id) {
                continue;
            }
            by_org.entry(row.org_id.clone()).or_default().push(row);
        }
        let mut lost = 0;
        for (org_id, rows) in by_org {
            let Ok(org) = OrgName::new(&org_id) else {
                continue;
            };
            match self.reconcile_org(&org, &rows).await {
                Ok(count) => lost += count,
                Err(err) => tracing::warn!(%org, error = %err, "checking sandbox pods failed"),
            }
        }
        Ok(lost)
    }

    /// The lost sandboxes of one org, judged against one listing of its pods.
    ///
    /// Never finishes live `ready` or `creating` rows just because the org's
    /// mirrored `orgs` row is absent (e.g. a transient Org CR recreate): only a
    /// confirmed-absent tasks namespace (HTTP 404) finishes them as `deleted`.
    async fn reconcile_org(&self, org: &OrgName, rows: &[SandboxRow]) -> Result<usize> {
        let listed = match self
            .pods(org)
            .list(&ListParams::default().labels(manifest::LABEL_SANDBOX))
            .await
        {
            Ok(listed) => listed,
            Err(err) => {
                if self.tasks_namespace_missing(org).await {
                    let reason = self.missing_namespace_reason(org).await;
                    return self
                        .finish_rows_without_pod_delete(org, rows, &reason)
                        .await;
                }
                return Err(err.into());
            }
        };
        let pods: BTreeMap<String, Pod> = listed
            .items
            .into_iter()
            .map(|pod| (pod.name_any(), pod))
            .collect();
        let mut lost = 0;
        let now = Utc::now();
        for row in rows {
            let Some(reason) = lost_reason(pods.get(&pod_of(row))) else {
                continue;
            };
            if ttl_ran_out(row, &reason, now) {
                // The reaper deletes it, with no failure (G3-01).
                continue;
            }
            if self.mark_lost(row, org, &reason).await? {
                lost += 1;
            }
        }
        Ok(lost)
    }

    /// Records `failed` on a sandbox whose pod was lost, emits the change and
    /// removes what is left of the pod. Returns `false` when the sandbox had
    /// already moved on.
    async fn mark_lost(&self, row: &SandboxRow, org: &OrgName, reason: &str) -> Result<bool> {
        let message = lost_message(reason);
        let mut tx = self.store.org_tx(org).await?;
        let changed = sandboxes::fail_lost(&mut tx, &row.id, row.state, &message).await?;
        if changed {
            self.emit(
                &mut tx,
                org,
                &row.id,
                SandboxState::Failed,
                Some(message.as_str()),
            )
            .await?;
        }
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        if changed {
            tracing::warn!(%org, sandbox = %row.id, reason, "a sandbox pod was lost");
            self.remove_sandbox_objects(org, &row.id, Some(&pod_of(row)))
                .await;
        }
        Ok(changed)
    }

    /// Explains a failed pod call. When the pod is gone or has finished, the
    /// sandbox is recorded as lost and the caller gets the `failed` conflict,
    /// unless its TTL ran out: then the sandbox is `expired` and the reaper
    /// deletes it (G2-D1, G3-01). Otherwise the original failure stands.
    async fn pod_failure(&self, row: &SandboxRow, err: SandboxError) -> SandboxError {
        let Ok(org) = OrgName::new(&row.org_id) else {
            return err;
        };
        let Ok(pod) = self.pods(&org).get_opt(&pod_of(row)).await else {
            return err;
        };
        let Some(reason) = lost_reason(pod.as_ref()) else {
            return err;
        };
        if ttl_ran_out(row, &reason, Utc::now()) {
            return SandboxError::Conflict {
                id: row.id.clone(),
                state: "expired".to_owned(),
                message: None,
            };
        }
        match self.mark_lost(row, &org, &reason).await {
            Ok(true) => SandboxError::Conflict {
                id: row.id.clone(),
                state: SandboxState::Failed.to_string(),
                message: Some(lost_message(&reason)),
            },
            _ => err,
        }
    }

    /// Passes a pod call's result through, checking a failure against the pod.
    async fn on_pod<T>(&self, row: &SandboxRow, result: Result<T>) -> Result<T> {
        match result {
            Ok(value) => Ok(value),
            Err(err) => Err(self.pod_failure(row, err).await),
        }
    }

    fn pods(&self, org: &OrgName) -> Api<Pod> {
        Api::namespaced(self.kube.clone(), &daimyo_types::crd::tasks_namespace(org))
    }
}

/// The image a sandbox of `class` runs, resolving the create's `image`
/// against the class (§10.1). A repository class requires an image
/// `<repository>@sha256:<64 hex>` whose repository equals `imageRepository`,
/// or lies under it when `imageRepository` is a prefix ending in `/`; a
/// fixed-image class refuses any named image and runs its own.
fn resolve_image(class: &SandboxClassSpec, requested: Option<&str>) -> Result<String> {
    match (&class.image, &class.image_repository) {
        (Some(fixed), None) => {
            if let Some(image) = requested {
                return Err(SandboxError::ImageNotAllowed {
                    detail: format!(
                        "sandbox class has a fixed image; image {image:?} must not be named"
                    ),
                });
            }
            Ok(fixed.clone())
        }
        (None, Some(repository)) => {
            let Some(image) = requested else {
                return Err(SandboxError::ImageNotAllowed {
                    detail: format!(
                        "sandbox class requires an image from repository {repository}; none was named"
                    ),
                });
            };
            let admitted = daimyo_types::crd::is_strict_digest_image(image)
                && daimyo_types::crd::image_repository_of(image)
                    .is_some_and(|named| daimyo_types::crd::repository_allows(repository, named));
            if !admitted {
                let expected = if repository.ends_with('/') {
                    format!("{repository}<repository>")
                } else {
                    repository.clone()
                };
                return Err(SandboxError::ImageNotAllowed {
                    detail: format!("image {image:?} is not {expected}@sha256:<64 hex digits>"),
                });
            }
            Ok(image.to_owned())
        }
        // A ready class always takes one of the arms above; the mirror marks
        // both/neither not ready, so `class_of` already refused it.
        _ => Err(SandboxError::ClassNotReady {
            class: String::new(),
        }),
    }
}

/// The hash an `Idempotency-Key` is bound to: the class, image, TTL and
/// labels the create names, so a repeat of the key with another body is
/// refused (§8.2).
fn request_hash(req: &CreateSandbox) -> String {
    daimyo_store::idempotency::request_hash(&json!({
        "class": req.class,
        "image": req.image,
        "ttl": req.ttl.map(|ttl| ttl.num_milliseconds()),
        "labels": req.labels,
    }))
}

/// The row's owner: a task or session owns as itself, anyone else as their
/// `sub`.
fn owner_of(principal: &Principal) -> (OwnerKind, String) {
    match principal {
        Principal::Workload {
            workload: daimyo_types::workload::Workload::Task(task),
            ..
        } => (OwnerKind::Task, task.to_string()),
        Principal::Workload {
            workload: daimyo_types::workload::Workload::Session(session),
            ..
        } => (OwnerKind::Session, session.to_string()),
        other => (OwnerKind::Principal, other.sub()),
    }
}

/// The pod a usable sandbox row execs into.
fn target<'a>(pods: &'a Api<Pod>, row: &'a SandboxRow) -> Target<'a> {
    Target {
        pods,
        sandbox: &row.id,
        pod: row.pod.as_deref().unwrap_or(""),
        container: crate::manifest::CONTAINER,
    }
}

fn view(row: &SandboxRow) -> SandboxView {
    SandboxView {
        id: row.id.clone(),
        state: row.state.to_string(),
        class: row.class.clone(),
        // Rows written before the image was recorded carry none; they were
        // created from a fixed-image class, whose spec is the only source.
        // The service never reads those rows back through a class lookup, so
        // an empty image there is the honest answer.
        image: row.image.clone().unwrap_or_default(),
        owner: row.owner.clone(),
        expires_at: row.expires_at,
        labels: row.labels.clone(),
        message: row.failure_message.clone(),
    }
}

pub(crate) fn pod_running(pod: &Pod) -> bool {
    pod.status
        .as_ref()
        .and_then(|status| status.phase.as_deref())
        == Some("Running")
}

/// The pod a sandbox row names, or the name its id derives for a row that
/// predates recording it.
fn pod_of(row: &SandboxRow) -> String {
    row.pod
        .clone()
        .unwrap_or_else(|| manifest::pod_name(&row.id))
}

/// Why a sandbox pod can no longer serve, or `None` while it can: the pod is
/// gone, or it has finished (a preempted or evicted pod ends `Failed`).
fn lost_reason(pod: Option<&Pod>) -> Option<String> {
    let Some(pod) = pod else {
        return Some("pod not found".to_owned());
    };
    let status = pod.status.as_ref()?;
    match status.phase.as_deref() {
        Some(phase @ ("Failed" | "Succeeded")) => {
            Some(status.reason.clone().unwrap_or_else(|| phase.to_owned()))
        }
        _ => None,
    }
}

/// Whether a pod that `reason` ends has run out of its sandbox's TTL. The pod
/// carries `activeDeadlineSeconds` equal to the TTL, so the kubelet ends it
/// `DeadlineExceeded` at expiry: an expiry the reaper completes, not a loss
/// (G3-01).
fn ttl_ran_out(row: &SandboxRow, reason: &str, now: DateTime<Utc>) -> bool {
    reason == DEADLINE_EXCEEDED && row.expires_at <= now
}

/// The failure message of a sandbox whose pod was lost (G2-D1).
fn lost_message(reason: &str) -> String {
    format!("the sandbox pod was lost ({reason})")
}

/// The conflict a sandbox in the wrong state answers an operation with.
fn conflict(row: &SandboxRow) -> SandboxError {
    SandboxError::Conflict {
        id: row.id.clone(),
        state: row.state.to_string(),
        message: row.failure_message.clone(),
    }
}
