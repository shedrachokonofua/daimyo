//! Failures of the sandbox service, mapped onto RFC 9457 problems (§16).

use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::json;

use crate::service::DEFAULT_RETRY_AFTER;

/// Every failure [`crate::SandboxService`] can report to a caller.
#[derive(Debug, thiserror::Error)]
pub enum SandboxError {
    /// A trusted check confirmed that the volume disappeared before dispatch.
    #[error("workspace volume disappeared")]
    SlotMissing,
    /// Cedar denied the action.
    #[error("policy denied")]
    Denied {
        /// The policy ids that determined the decision.
        policies: Vec<String>,
    },
    /// No such sandbox.
    #[error("sandbox {id} not found")]
    NotFound {
        /// The sandbox id that was looked up.
        id: String,
    },
    /// No such file or directory inside the sandbox workspace.
    #[error("path {path} not found in the sandbox")]
    PathNotFound {
        /// The workspace-relative path.
        path: String,
    },
    /// No sandbox class of that name in the org.
    #[error("sandbox class {class} does not exist")]
    ClassNotFound {
        /// The class name.
        class: String,
    },
    /// A sandbox class that exists but whose image is not a digest, or whose
    /// limits are out of bounds (§17).
    #[error("sandbox class {class} is not ready")]
    ClassNotReady {
        /// The class name.
        class: String,
    },
    /// The request named an image the sandbox class does not allow (§10.1).
    #[error("image not allowed: {detail}")]
    ImageNotAllowed {
        /// Why the image is refused.
        detail: String,
    },
    /// The request failed validation (a bad path, an empty command, …).
    #[error("invalid input: {detail}")]
    Invalid {
        /// What was wrong.
        detail: String,
    },
    /// The org already has its quota of sandboxes (S6).
    #[error("sandbox quota exceeded")]
    Quota {
        /// Seconds a caller should wait before retrying.
        retry_after: u64,
    },
    /// The `Idempotency-Key` was already used for a different request (§8.2).
    #[error("idempotency key reused for a different request")]
    KeyReused,
    /// The sandbox is not in a state that accepts the operation.
    #[error("sandbox {id} is {state}, not usable")]
    Conflict {
        /// The sandbox id.
        id: String,
        /// The state it is in.
        state: String,
        /// Why the sandbox failed, when its pod was lost (G2-D1).
        message: Option<String>,
    },
    /// The store rejected a query.
    #[error("store: {0}")]
    Store(#[from] daimyo_store::StoreError),
    /// The Kubernetes API rejected a call.
    #[error("kubernetes api: {0}")]
    Kube(#[from] kube::Error),
    /// An exec finished without a usable exit status.
    #[error("exec failed: {0}")]
    Exec(String),
    /// The scheduler cannot place the sandbox's pod (`PodScheduled=False`,
    /// `Unschedulable`): no node has the room or matches its constraints.
    #[error("pod {pod} cannot be scheduled: {message}")]
    Unschedulable {
        /// The pod name.
        pod: String,
        /// The scheduler's message, e.g. `0/8 nodes are available: ...`.
        message: String,
    },
    /// The exec environment hook ([`crate::ExecEnv`]) refused the exec.
    #[error("exec environment refused")]
    Refused(Box<Problem>),
}

impl SandboxError {
    /// The problem a caller sees for this failure (§16).
    pub fn problem(&self) -> Problem {
        match self {
            SandboxError::SlotMissing => {
                Problem::new(ProblemKind::Conflict).with_detail(self.to_string())
            }
            SandboxError::Denied { policies } => {
                Problem::new(ProblemKind::PolicyDenied).with_extra("policies", json!(policies))
            }
            SandboxError::NotFound { .. } => Problem::new(ProblemKind::NotFound),
            SandboxError::PathNotFound { path } => Problem::new(ProblemKind::NotFound)
                .with_detail(format!("path {path} not found in the sandbox")),
            SandboxError::ClassNotReady { class } => Problem::new(ProblemKind::NotFound)
                .with_detail(format!("sandbox class {class} is not ready")),
            SandboxError::ClassNotFound { class } => Problem::new(ProblemKind::NotFound)
                .with_detail(format!("sandbox class {class} does not exist")),
            SandboxError::KeyReused => Problem::new(ProblemKind::IdempotencyKeyReused).with_detail(
                "this Idempotency-Key was already used for a different request; send a new key",
            ),
            SandboxError::ImageNotAllowed { detail } => {
                Problem::new(ProblemKind::ImageNotAllowed).with_detail(detail.clone())
            }
            SandboxError::Invalid { detail } => {
                Problem::new(ProblemKind::InvalidInput).with_detail(detail.clone())
            }
            SandboxError::Quota { retry_after } => Problem::new(ProblemKind::QuotaExceeded)
                .with_extra("limit", json!("sandboxes"))
                .with_extra("retry_after", json!(retry_after)),
            SandboxError::Conflict { id, state, message } => {
                let detail = format!("sandbox {id} is {state}");
                Problem::new(ProblemKind::Conflict).with_detail(match message {
                    Some(message) => format!("{detail}: {message}"),
                    None => detail,
                })
            }
            SandboxError::Store(_) => Problem::new(ProblemKind::Unavailable)
                .with_extra("retry_after", json!(DEFAULT_RETRY_AFTER)),
            SandboxError::Kube(err) => Problem::new(ProblemKind::Unavailable)
                .with_detail(kube_cause(err))
                .with_extra("retry_after", json!(DEFAULT_RETRY_AFTER)),
            SandboxError::Exec(cause) => Problem::new(ProblemKind::Unavailable)
                .with_detail(truncate(cause))
                .with_extra("retry_after", json!(DEFAULT_RETRY_AFTER)),
            SandboxError::Unschedulable { pod, message } => Problem::new(ProblemKind::Unavailable)
                .with_detail(truncate(&format!(
                    "pod {pod} cannot be scheduled: {message}"
                )))
                .with_extra("retry_after", json!(UNSCHEDULABLE_RETRY_AFTER)),
            SandboxError::Refused(problem) => (**problem).clone(),
        }
    }
}

/// `retry_after` for an unschedulable sandbox: capacity frees as other
/// sandboxes and tasks finish, which takes longer than a transient fault.
const UNSCHEDULABLE_RETRY_AFTER: u64 = 60;

/// Longest cause a problem detail quotes.
const DETAIL_MAX: usize = 512;

/// The caller-safe cause of a Kubernetes failure: an API status by code,
/// reason and message, an exec upgrade by what went wrong; never a URL or a
/// transport internals dump.
fn kube_cause(err: &kube::Error) -> String {
    match err {
        kube::Error::Api(status) => truncate(&format!(
            "kubernetes api returned {} {}: {}",
            status.code, status.reason, status.message
        )),
        kube::Error::UpgradeConnection(err) => truncate(&format!("exec upgrade failed: {err}")),
        kube::Error::HyperError(_) | kube::Error::Service(_) => {
            "kubernetes api connection failed".to_owned()
        }
        _ => "kubernetes api request failed".to_owned(),
    }
}

fn truncate(text: &str) -> String {
    match text.char_indices().nth(DETAIL_MAX) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

/// `err` and every source under it, joined with `: `, each layer only when
/// its text is not already in the message above it.
pub(crate) fn chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        let layer = cause.to_string();
        if !text.contains(&layer) {
            text.push_str(": ");
            text.push_str(&layer);
        }
        source = cause.source();
    }
    text
}

/// The service's result alias: every error carries its problem document.
pub type Result<T, E = SandboxError> = std::result::Result<T, E>;

impl From<SandboxError> for Problem {
    fn from(error: SandboxError) -> Self {
        error.problem()
    }
}
