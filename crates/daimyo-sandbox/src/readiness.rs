//! Waiting for a sandbox pod to run: a base deadline for ordinary startup,
//! extended while an image is still being pulled, failing fast on a pod the
//! scheduler cannot place and riding out transient Kubernetes API errors.

use std::future::Future;
use std::time::Duration;

use k8s_openapi::api::core::v1::{ContainerStatus, Pod};
use kube::ResourceExt;
use tokio::time::Instant;

use crate::error::{Result, SandboxError};

/// Default base wait for a sandbox pod to reach `Running`.
pub const DEFAULT_READY_TIMEOUT: Duration = Duration::from_secs(120);
/// Default longest wait while the pod's image is still being pulled.
pub const DEFAULT_IMAGE_PULL_TIMEOUT: Duration = Duration::from_secs(600);
/// Longest pause between polls after consecutive transient API errors.
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// How long a launch waits, and how often it looks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timings {
    /// Base deadline: a pod that is not pulling an image must run by then.
    pub ready: Duration,
    /// Extended deadline, from the same start, while an image pull is in
    /// progress; never shorter than `ready`.
    pub image_pull: Duration,
    /// Pause between polls while nothing goes wrong.
    pub poll: Duration,
}

/// What one look at the sandbox's pod saw.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Probe {
    /// The pod runs under this name.
    Ready(String),
    /// Not yet; `pulling` when a container is still being created (its image
    /// pulling), which earns the extended deadline.
    Pending {
        /// Whether an image pull is in progress.
        pulling: bool,
    },
}

/// Polls `probe` until it reports [`Probe::Ready`] or fails, or the deadline
/// passes. `what` names the object in the timeout error.
///
/// A transient Kubernetes API error (see [`is_transient`]) is logged and
/// retried with exponential backoff until the deadline, where it is returned
/// if it was the last thing seen. Every other error returns at once.
pub async fn wait_ready<F, Fut>(timings: Timings, what: &str, mut probe: F) -> Result<String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Probe>>,
{
    let start = Instant::now();
    let base = start + timings.ready;
    let extended = start + timings.ready.max(timings.image_pull);
    let mut pulling = false;
    let mut backoff = timings.poll;
    // The transient error of the latest probe, if that is what it saw.
    let mut transient: Option<kube::Error>;
    loop {
        match probe().await {
            Ok(Probe::Ready(name)) => return Ok(name),
            Ok(Probe::Pending { pulling: now }) => {
                pulling = now;
                transient = None;
                backoff = timings.poll;
            }
            Err(SandboxError::Kube(err)) if is_transient(&err) => {
                tracing::warn!(object = what, error = %err, "transient kubernetes api error while waiting for a sandbox; retrying");
                transient = Some(err);
                backoff = (backoff * 2).clamp(timings.poll, MAX_BACKOFF.max(timings.poll));
            }
            Err(err) => return Err(err),
        }
        let deadline = if pulling { extended } else { base };
        let now = Instant::now();
        if now >= deadline {
            return Err(match transient {
                Some(err) => SandboxError::Kube(err),
                None => SandboxError::Exec(format!(
                    "{what} did not start within {}s{}",
                    deadline.duration_since(start).as_secs(),
                    if pulling {
                        " (image still pulling)"
                    } else {
                        ""
                    }
                )),
            });
        }
        let pause = if transient.is_some() {
            backoff
        } else {
            timings.poll
        };
        tokio::time::sleep(pause.min(deadline - now)).await;
    }
}

/// Whether `err` is worth retrying: a connection-level failure (the client
/// could not send the request or read its answer) or an API status that
/// means "try again" (429, 500, 502, 503, 504).
pub fn is_transient(err: &kube::Error) -> bool {
    match err {
        kube::Error::HyperError(_) | kube::Error::Service(_) => true,
        kube::Error::Api(status) => matches!(status.code, 429 | 500 | 502 | 503 | 504),
        _ => false,
    }
}

/// What one sandbox pod's status says: ready, failed for good, unschedulable,
/// or still pending (and whether it is pulling).
pub fn classify(pod: &Pod) -> Result<Probe> {
    let name = pod.name_any();
    let Some(status) = pod.status.as_ref() else {
        return Ok(Probe::Pending { pulling: false });
    };
    match status.phase.as_deref() {
        Some("Running") => return Ok(Probe::Ready(name)),
        Some("Failed" | "Succeeded") => {
            return Err(SandboxError::Exec(format!("pod {name} failed to start")));
        }
        _ => {}
    }
    let scheduled = status
        .conditions
        .iter()
        .flatten()
        .find(|condition| condition.type_ == "PodScheduled");
    if let Some(condition) = scheduled
        && condition.status == "False"
        && condition.reason.as_deref() == Some("Unschedulable")
    {
        return Err(SandboxError::Unschedulable {
            pod: name,
            message: condition
                .message
                .clone()
                .unwrap_or_else(|| "no node fits the pod".to_owned()),
        });
    }
    let creating = |statuses: &Option<Vec<ContainerStatus>>| {
        statuses.iter().flatten().any(|container| {
            container
                .state
                .as_ref()
                .and_then(|state| state.waiting.as_ref())
                .and_then(|waiting| waiting.reason.as_deref())
                .is_some_and(|reason| matches!(reason, "ContainerCreating" | "PodInitializing"))
        })
    };
    let pulling = scheduled.is_some_and(|condition| condition.status == "True")
        && (creating(&status.init_container_statuses) || creating(&status.container_statuses));
    Ok(Probe::Pending { pulling })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pod(status: serde_json::Value) -> Pod {
        serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": { "name": "sandbox-x" },
            "status": status,
        }))
        .unwrap()
    }

    #[test]
    fn classify_reads_phase_scheduling_and_container_creation() {
        assert_eq!(
            classify(&pod(json!({ "phase": "Running" }))).unwrap(),
            Probe::Ready("sandbox-x".to_owned())
        );
        assert!(classify(&pod(json!({ "phase": "Failed" }))).is_err());
        assert!(matches!(
            classify(&pod(json!({ "phase": "Pending", "conditions": [
                { "type": "PodScheduled", "status": "False", "reason": "Unschedulable", "message": "no room" }
            ]}))),
            Err(SandboxError::Unschedulable { message, .. }) if message == "no room"
        ));
        // Not yet considered by the scheduler: pending, not unschedulable.
        assert_eq!(
            classify(&pod(json!({ "phase": "Pending", "conditions": [
                { "type": "PodScheduled", "status": "False", "reason": "SchedulingGated" }
            ]})))
            .unwrap(),
            Probe::Pending { pulling: false }
        );
        let creating = |field: &str, reason: &str| {
            let mut status = json!({ "phase": "Pending", "conditions": [{ "type": "PodScheduled", "status": "True" }] });
            status[field] = json!([{ "name": "c", "image": "i", "imageID": "", "ready": false,
                "restartCount": 0, "state": { "waiting": { "reason": reason } } }]);
            classify(&pod(status)).unwrap()
        };
        assert_eq!(
            creating("containerStatuses", "ContainerCreating"),
            Probe::Pending { pulling: true }
        );
        assert_eq!(
            creating("initContainerStatuses", "PodInitializing"),
            Probe::Pending { pulling: true }
        );
        // A failed pull backs off: it does not earn the extended deadline.
        assert_eq!(
            creating("containerStatuses", "ImagePullBackOff"),
            Probe::Pending { pulling: false }
        );
    }

    #[test]
    fn only_connection_failures_and_retryable_statuses_are_transient() {
        let status = |code| {
            kube::Error::Api(Box::new(kube::core::Status {
                code,
                ..Default::default()
            }))
        };
        assert!(is_transient(&kube::Error::Service(Box::new(
            std::io::Error::other("reset")
        ))));
        for code in [429, 500, 502, 503, 504] {
            assert!(is_transient(&status(code)), "{code}");
        }
        for code in [400, 403, 404, 409, 422] {
            assert!(!is_transient(&status(code)), "{code}");
        }
    }
}
