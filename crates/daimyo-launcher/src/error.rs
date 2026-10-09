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
    /// The Kubernetes API rejected a call.
    #[error("kubernetes api: {0}")]
    Kubernetes(#[source] kube::Error),
    /// The agent could not be reached for a readiness probe.
    #[error("agent readiness probe: {0}")]
    Probe(#[source] reqwest::Error),
    /// The in-process fake agent could not be started.
    #[error("fake agent: {0}")]
    Fake(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// A persisted handle did not have the shape this backend wrote.
    #[error("backend handle: {0}")]
    Handle(String),
}
