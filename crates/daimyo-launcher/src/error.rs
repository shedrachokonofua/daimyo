//! Failures of a launch backend.

use std::time::Duration;

/// Why a backend refused to start, find, or finish a task.
#[derive(Debug, thiserror::Error)]
pub enum LaunchError {
    /// The pod never became ready, or Kubernetes reported it failed, within the
    /// start timeout. The engine maps this to failure reason `start`.
    #[error("task {task} did not start within {timeout:?}: {detail}")]
    Start {
        /// The task the pod belonged to.
        task: String,
        /// How long readiness was waited for.
        timeout: Duration,
        /// What was observed instead of readiness.
        detail: String,
    },
    /// Every molecule runner in the pool refused the launch because none holds
    /// the pinned agent component digest (SPEC-0003 D-M4).
    ///
    /// When the missing digest belongs to a retired revision superseded by the
    /// server's current `[harness.images].molecule`, the engine can relaunch
    /// the pinned revision on the current pool component; otherwise it fails
    /// `start` naming the component.
    #[error("task {task} did not start within {timeout:?}: {detail}")]
    MissingComponent {
        /// The task or session workload the launch belonged to.
        task: String,
        /// The pinned agent component (`molecule-agent@sha256:...`) no runner held.
        component: String,
        /// How long readiness was waited for.
        timeout: Duration,
        /// What was observed across the runner pool.
        detail: String,
    },
    /// No runtime that could take the workload enforces every restriction its
    /// Git write grants set, so none of them was sent the grants.
    #[error("{0}")]
    GitRestrictionsUnsupported(String),
    /// A workspace restore init container exited unsuccessfully. Retrying the
    /// same saved state cannot safely produce a usable workspace.
    #[error("workspace restore {container} failed (exit {exit_code}): {detail}")]
    Restore {
        /// The workspace or journal restore init container that exited.
        container: String,
        /// Its unsuccessful process exit code.
        exit_code: i32,
        /// The termination message and available bounded container logs.
        detail: String,
    },
    /// The Kubernetes API rejected a call.
    #[error("kubernetes api: {0}")]
    Kubernetes(#[source] kube::Error),
    /// The cluster has no room for the task right now, e.g. a namespace
    /// `ResourceQuota` rejected the pod ("exceeded quota"). Transient: the
    /// engine retries the launch with backoff until the task's deadline.
    #[error("no capacity for the task: {0}")]
    Capacity(String),
    /// The task's pod disappeared while it was starting: deleted before it
    /// became ready, or no longer listed. Nothing can start on it, so the
    /// engine treats it as a lost pod at once.
    #[error("the task's pod {0} disappeared before it became ready")]
    PodVanished(String),
    /// The agent could not be reached for a readiness probe.
    #[error("agent readiness probe: {0}")]
    Probe(#[source] reqwest::Error),
    /// A molecule runner pool call failed in a way that says nothing about
    /// the run's liveness: DNS, transport, or the runner's own error answer
    /// (SPEC-0003 D-M10). The engine retries rather than losing the run.
    #[error("molecule runner: {0}")]
    Molecule(String),
    /// The in-process fake agent could not be started.
    #[error("fake agent: {0}")]
    Fake(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// A persisted handle did not have the shape this backend wrote.
    #[error("backend handle: {0}")]
    Handle(String),
    /// A sidecar command was still running when its timeout ran out.
    #[error("sidecar command did not finish within {0:?}")]
    ExecTimeout(Duration),
    /// Delivering a grants file to a running pod failed after the install
    /// command may have reached the sidecar, so the pod may hold the file.
    /// The caller MUST NOT revoke the credentials it tried to deliver: they
    /// may be the ones the proxy now enforces. A later renewal that installs
    /// over the file the pod actually holds supersedes them.
    #[error("grants delivery is uncertain: {0}")]
    GrantsDeliveryUncertain(#[source] Box<LaunchError>),
    /// The backend or sidecar image does not support live input delivery.
    #[error("live input delivery is unsupported")]
    InputsUnsupported,
    /// A live input request failed without proving the pod unusable.
    #[error("live input delivery: {0}")]
    Inputs(String),
    /// A revoked grants file was installed on a pre-deploy (legacy) sidecar via
    /// the two-argument `install-grants` path, which blocks new requests but
    /// does not wait for in-flight Git pushes to drain (R3 New 1).
    #[error("revoked grants installed on legacy sidecar without push drain confirmation")]
    LegacyRevocationNotDrained,
}

impl LaunchError {
    /// Whether the launch may succeed later without any change to the task.
    pub fn is_capacity(&self) -> bool {
        matches!(self, Self::Capacity(_))
    }

    /// Whether the connection to the Kubernetes API server failed under the
    /// call: it was dropped, reset or never made. That says nothing about
    /// the task, and a failed start removes what it created, so the launch
    /// may be tried again.
    pub fn is_transport(&self) -> bool {
        matches!(
            self,
            Self::Kubernetes(kube::Error::Service(_) | kube::Error::HyperError(_))
        )
    }
}
