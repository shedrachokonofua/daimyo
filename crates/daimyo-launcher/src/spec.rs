//! What the engine hands a backend to start one task.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use daimyo_types::crd::Resources;
use daimyo_types::grants::GrantsFile;
use daimyo_types::ids::{AgentName, OrgName, ProjectName};
use daimyo_types::workload::Workload;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

/// Adds non-secret Git attribution: the commit author and committer.
///
/// The first of these that exists names them: the agent's own `git.author`
/// (`agent_author`), the org's `git.author`, and, in a `perAgent` org, the
/// agent's GitLab user with its `<agent>.<org>@<domain>` email. With none,
/// nothing is set. Push authentication is unaffected: a `perAgent` org still
/// pushes as the agent's user whatever the attribution. The variables
/// override any git config the agent writes.
pub fn git_identity_env(
    env: &mut BTreeMap<String, String>,
    target: &LaunchTarget,
    git: Option<&daimyo_types::crd::GitConfig>,
    agent_author: Option<&daimyo_types::crd::GitAuthor>,
    email_domain: Option<&str>,
) {
    let (name, email) = if let Some(author) = agent_author {
        (author.name.clone(), author.email.clone())
    } else if let Some(author) = git.and_then(|git| git.author.as_ref()) {
        (author.name.clone(), author.email.clone())
    } else if git.is_some_and(|git| git.identity == daimyo_types::crd::GitIdentityMode::PerAgent) {
        (
            format!("daimyo_{}_{}", target.org, target.agent),
            format!(
                "{}.{}@{}",
                target.agent,
                target.org,
                email_domain.unwrap_or("daimyo.invalid")
            ),
        )
    } else {
        return;
    };
    env.insert("GIT_AUTHOR_NAME".to_owned(), name.clone());
    env.insert("GIT_COMMITTER_NAME".to_owned(), name);
    env.insert("GIT_AUTHOR_EMAIL".to_owned(), email.clone());
    env.insert("GIT_COMMITTER_EMAIL".to_owned(), email);
}

/// The workload a launch starts, and the metadata that names its objects.
///
/// A session pod's object names use the session id, so the identity is a
/// [`Workload`], never a task id standing in for one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchTarget {
    /// The task or session being launched.
    pub workload: Workload,
    /// Organization that owns the workload.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent the workload executes.
    pub agent: AgentName,
}

/// Where a launch runs: a pod, or a wasm run in the molecule runner pool.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Runtime {
    /// A pod: the agent container plus `daimyo-sidecar` (§8.3).
    #[default]
    Pod,
    /// A molecule run: a wasm component instance per task or turn in the
    /// runner pool (SPEC-0003).
    Molecule,
}

/// How a pod's `/workspace` volume is backed.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkspaceVolume {
    /// Ephemeral `emptyDir` bounded by `resources.workspace` (default).
    #[default]
    EmptyDir,
    /// Persistent thin-provisioned block volume (`PersistentVolumeClaim`, e.g.
    /// Ceph RBD attached via `virtio-blk`) surviving cold/hot transitions.
    Pvc {
        /// PVC name inside the task namespace (`ws-<session_id_lower>`).
        claim_name: String,
        /// Optional `VolumeSnapshot` name to thin-clone from when creating the
        /// PVC for the first time (e.g. post-compaction resume, fork, rewind).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from_snapshot: Option<String>,
        /// StorageClass name (e.g. `ceph-rbd`).
        storage_class: String,
        /// Virtual capacity requested for the PVC (e.g. `20Gi`).
        size: String,
    },
}

impl WorkspaceVolume {
    /// Whether this workspace is backed by a persistent block PVC.
    pub fn is_pvc(&self) -> bool {
        matches!(self, Self::Pvc { .. })
    }
}

/// Deterministic PVC name for a session's persistent workspace: `ws-<id>`,
/// lowercased for RFC 1123 DNS-label validity.
pub fn workspace_pvc_name(workload: &Workload) -> String {
    format!("ws-{workload}").to_lowercase()
}

/// Deterministic `VolumeSnapshot` name for a session checkpoint or compaction:
/// `ws-<id>-<suffix>`, lowercased for RFC 1123 validity.
pub fn workspace_snapshot_name(workload: &Workload, suffix: &str) -> String {
    format!("ws-{workload}-{suffix}").to_lowercase()
}

/// Everything a backend needs to start one task (§8.3).
///
/// `grants` holds secrets, so this type's `Debug` output redacts it.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct LaunchSpec {
    /// Where the launch runs. Image agents and pod harnesses are `pod`; a
    /// `molecule` harness runs in the runner pool.
    #[serde(default)]
    pub runtime: Runtime,
    /// The workload whose pod is launched.
    pub target: LaunchTarget,
    /// The revision image, addressed by digest.
    pub image: String,
    /// CPU, memory, and workspace size for the agent container.
    pub resources: Resources,
    /// Non-secret environment for the agent container (§13.3).
    pub env: BTreeMap<String, String>,
    /// The grants file written into the per-task Secret.
    pub grants: GrantsFile,
    /// The resolved config bundle written to `/run/config/bundle.json`.
    pub config_bundle: Value,
    /// When the task must be finished by; the pod deadline is this plus 300 s.
    pub deadline: DateTime<Utc>,
    /// Image of the `daimyo-sidecar` native sidecar.
    pub sidecar_image: String,
    /// The `<org>-tasks` namespace the task lands in.
    pub namespace: String,
    /// Presigned GET of a saved workspace. When set, an init container runs
    /// `daimyo-sidecar restore` into `/workspace` before the agent starts (§11a.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restore: Option<Url>,
    /// The journal chain a relaunched pod restores before the agent starts
    /// (§8.7); `None` on a first launch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub journal_restore: Option<JournalRestore>,
    /// File inputs fetched into `/workspace/inputs` before the agent starts
    /// (§11c.2): each entry is a presigned GET and the relative path it
    /// lands at, as JSON `[{"url", "path"}]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<String>,
    /// Memory store documents fetched into `/memory` before the agent starts
    /// (§11c.3): each entry is a presigned GET and the path it lands at,
    /// relative to `/memory`, as JSON `[{"url", "path"}]`. A different field
    /// from `files`, so a session's typed mount list can grow later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_fetch: Option<String>,
    /// Mount `/workspace` read-only into the sidecar so it can snapshot it.
    ///
    /// Session pods set this; one-shot tasks leave the sidecar off the workspace.
    #[serde(default)]
    pub workspace_readonly_in_sidecar: bool,
    /// Relative slot paths beneath `/workspace/inputs` holding immutable
    /// verified `fileSet` inputs (§8.6). Each slot gets a dedicated `emptyDir`
    /// mounted read-only at `/workspace/inputs/<slot>` in the workload
    /// container and read-write in `fetch-inputs`/`bootstrap`, leaving
    /// `/workspace/inputs` itself on the session's persistent workspace volume
    /// so legacy `key`/`prefix` inputs are never hidden or lost.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub readonly_input_slots: Vec<String>,
    /// PersistentVolumeClaims of the task namespace mounted at `/mnt/<name>`
    /// (§11c.4) in the agent container, and in the sidecar so a tool call
    /// can name a file there (§9.6). A molecule run takes none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<daimyo_types::mounts::AgentMount>,
    /// How `/workspace` itself is backed (`emptyDir` by default, or a
    /// persistent block `PersistentVolumeClaim` for Pod coding sessions).
    #[serde(default, skip_serializing_if = "is_empty_dir")]
    pub workspace: WorkspaceVolume,
    /// Root session identifier used for LLM prompt-cache / router affinity
    /// across forked and child sessions. When `None`, runners fall back to
    /// the session's own id (or task id for one-shot tasks).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_affinity: Option<String>,
}

fn is_empty_dir(volume: &WorkspaceVolume) -> bool {
    matches!(volume, WorkspaceVolume::EmptyDir)
}

/// The presigned journal objects a relaunched pod restores (§8.7).
///
/// The engine reads the journal's manifest, presigns a GET for the manifest
/// and for every archive of the chain it names, and hands the URLs to the
/// `restore-journal` init container: the same presigned-restore path as
/// sessions (§11a.2), so the VM never holds an S3 credential for the restore.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct JournalRestore {
    /// Presigned GET of the journal's `manifest.json`.
    pub manifest: Url,
    /// Presigned GETs of the chain's archives; the container matches each to
    /// its manifest entry by the key its path ends with.
    pub objects: Vec<Url>,
}

impl std::fmt::Debug for LaunchSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaunchSpec")
            .field("runtime", &self.runtime)
            .field("target", &self.target)
            .field("image", &self.image)
            .field("resources", &self.resources)
            .field("env", &self.env)
            .field("grants", &"***")
            .field("config_bundle", &self.config_bundle)
            .field("deadline", &self.deadline)
            .field("sidecar_image", &self.sidecar_image)
            .field("namespace", &self.namespace)
            .field("restore", &self.restore.as_ref().map(|_| "<url>"))
            .field(
                "journal_restore",
                &self.journal_restore.as_ref().map(|_| "<urls>"),
            )
            .field("files", &self.files.as_ref().map(|_| "<files>"))
            .field(
                "memory_fetch",
                &self.memory_fetch.as_ref().map(|_| "<memory_fetch>"),
            )
            .field(
                "workspace_readonly_in_sidecar",
                &self.workspace_readonly_in_sidecar,
            )
            .field("readonly_input_slots", &self.readonly_input_slots)
            .field("mounts", &self.mounts)
            .field("workspace", &self.workspace)
            .field("cache_affinity", &self.cache_affinity)
            .finish()
    }
}

/// Default Kubernetes `sizeLimit` for a pod's writable `/nix` emptyDir.
pub const DEFAULT_NIX_STORE_SIZE_LIMIT: &str = "10Gi";

/// Always-on static Nix runtime configuration injected into every Kata task
/// and session pod.
///
/// When present on [`KataConfig`], every pod-backed task/session container gets
/// an `install-nix` initContainer, a read-only `/opt/daimyo/nix` binary mount,
/// a writable `/nix` store emptyDir outside `/workspace`, `/etc/nix/nix.conf`,
/// and `NIX_CONF_DIR=/etc/nix` + `/opt/daimyo/nix/bin` on `PATH`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NixConfig {
    /// OCI image carrying the static `nix` binary, symlinks, CA certs, and
    /// `/install-nix` helper script.
    pub image: String,
    /// Binary cache URLs written to `substituters` in `/etc/nix/nix.conf`.
    pub substituters: Vec<String>,
    /// Public keys written to `trusted-public-keys` in `/etc/nix/nix.conf`.
    pub trusted_public_keys: Vec<String>,
    /// Kubernetes quantity (`sizeLimit`) for the pod's `/nix` emptyDir
    /// (defaults to [`DEFAULT_NIX_STORE_SIZE_LIMIT`], `"10Gi"`).
    pub store_size_limit: String,
}

impl NixConfig {
    /// A Nix config for `image` with the default `"10Gi"` store limit and no
    /// custom substituters.
    pub fn new(image: impl Into<String>) -> Self {
        Self {
            image: image.into(),
            substituters: Vec::new(),
            trusted_public_keys: Vec::new(),
            store_size_limit: DEFAULT_NIX_STORE_SIZE_LIMIT.to_owned(),
        }
    }
}

/// How [`crate::KataPodBackend`] places task pods.
#[derive(Clone, Debug)]
pub struct KataConfig {
    /// `runtimeClassName` for task pods.
    pub runtime_class: String,
    /// `priorityClassName` for task and session pods.
    ///
    /// Empty leaves the field unset, so the pod takes the cluster default
    /// priority and can be preempted by higher-priority work.
    pub priority_class: String,
    /// Default image of the `daimyo-sidecar` native sidecar.
    pub sidecar_image: String,
    /// `imagePullPolicy` applied to the sidecar and the agent.
    pub image_pull_policy: String,
    /// `imagePullSecrets` set on the task pod so private registries resolve.
    pub image_pull_secrets: Vec<String>,
    /// Port the agent serves `/readyz` and A2A on.
    pub agent_port: u16,
    /// How long `start` waits for sidecar + agent `/readyz` (default 300 s:
    /// first-pull + Kata VM boot can exceed two minutes).
    pub start_timeout_secs: u64,
    /// OTLP/HTTP traces endpoint the sidecar exports its proxy spans to
    /// (§15.4); `None` keeps the sidecar's spans local.
    pub otlp_traces_endpoint: Option<String>,
    /// Always-on static Nix configuration injected into every Kata task and
    /// session pod; `None` leaves Nix unconfigured.
    pub nix: Option<NixConfig>,
    /// Collapse 2+ sidecar init steps (`restore`, `restore-journal`,
    /// `fetch-memory`, `fetch-inputs`) into one combined `bootstrap` init
    /// container that runs workspace restore and memory fetch in parallel.
    pub combined_bootstrap: bool,
}

impl Default for KataConfig {
    fn default() -> Self {
        Self {
            runtime_class: "kata".to_owned(),
            priority_class: String::new(),
            sidecar_image: String::new(),
            image_pull_policy: "IfNotPresent".to_owned(),
            image_pull_secrets: Vec::new(),
            agent_port: daimyo_types::contract::ports::AGENT,
            start_timeout_secs: 300,
            otlp_traces_endpoint: None,
            nix: None,
            combined_bootstrap: true,
        }
    }
}

impl KataConfig {
    /// A config with the given sidecar image and the spec defaults.
    pub fn new(sidecar_image: impl Into<String>) -> Self {
        Self {
            sidecar_image: sidecar_image.into(),
            ..Self::default()
        }
    }
}

/// The base URL the engine dials for an agent at `ip`.
pub(crate) fn agent_url(ip: &str, port: u16) -> Result<Url, String> {
    Url::parse(&format!("http://{ip}:{port}")).map_err(|error| error.to_string())
}
