//! What the engine hands a backend to start one task.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use daimyo_types::contract::TaskContext;
use daimyo_types::crd::Resources;
use daimyo_types::grants::GrantsFile;
use serde::Serialize;
use serde_json::Value;
use url::Url;

/// Everything a backend needs to start one task (§8.3).
///
/// `grants` holds secrets, so this type's `Debug` output redacts it.
#[derive(Clone, PartialEq, Serialize)]
pub struct LaunchSpec {
    /// The task context the agent receives.
    pub task: TaskContext,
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
    /// File inputs fetched into `/workspace/inputs` before the agent starts
    /// (§11c.2): each entry is a presigned GET and the relative path it
    /// lands at, as JSON `[{"url", "path"}]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<String>,
    /// Mount `/workspace` read-only into the sidecar so it can snapshot it.
    ///
    /// Session pods set this; one-shot tasks leave the sidecar off the workspace.
    #[serde(default)]
    pub workspace_readonly_in_sidecar: bool,
}

impl std::fmt::Debug for LaunchSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaunchSpec")
            .field("task", &self.task)
            .field("image", &self.image)
            .field("resources", &self.resources)
            .field("env", &self.env)
            .field("grants", &"***")
            .field("config_bundle", &self.config_bundle)
            .field("deadline", &self.deadline)
            .field("sidecar_image", &self.sidecar_image)
            .field("namespace", &self.namespace)
            .field("restore", &self.restore.as_ref().map(|_| "<url>"))
            .field("files", &self.files.as_ref().map(|_| "<files>"))
            .field(
                "workspace_readonly_in_sidecar",
                &self.workspace_readonly_in_sidecar,
            )
            .finish()
    }
}

/// How [`crate::KataPodBackend`] places task pods.
#[derive(Clone, Debug)]
pub struct KataConfig {
    /// `runtimeClassName` for task pods.
    pub runtime_class: String,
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
}

impl Default for KataConfig {
    fn default() -> Self {
        Self {
            runtime_class: "kata".to_owned(),
            sidecar_image: String::new(),
            image_pull_policy: "IfNotPresent".to_owned(),
            image_pull_secrets: Vec::new(),
            agent_port: daimyo_types::contract::ports::AGENT,
            start_timeout_secs: 300,
            otlp_traces_endpoint: None,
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
