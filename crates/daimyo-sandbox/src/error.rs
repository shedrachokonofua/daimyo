//! Failures of the sandbox service, mapped onto RFC 9457 problems (§16).

use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::json;

use crate::service::DEFAULT_RETRY_AFTER;

/// Every failure [`crate::SandboxService`] can report to a caller.
#[derive(Debug, thiserror::Error)]
pub enum SandboxError {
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
    /// No such sandbox class, or one whose image is not a digest.
    #[error("sandbox class {class} is not ready")]
    ClassNotReady {
        /// The class name.
        class: String,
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
    /// The sandbox is not in a state that accepts the operation.
    #[error("sandbox {id} is {state}, not usable")]
    Conflict {
        /// The sandbox id.
        id: String,
        /// The state it is in.
        state: String,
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
}

impl SandboxError {
    /// The problem a caller sees for this failure (§16).
    pub fn problem(&self) -> Problem {
        match self {
            SandboxError::Denied { policies } => {
                Problem::new(ProblemKind::PolicyDenied).with_extra("policies", json!(policies))
            }
            SandboxError::NotFound { .. } => Problem::new(ProblemKind::NotFound),
            SandboxError::ClassNotReady { class } => Problem::new(ProblemKind::NotFound)
                .with_detail(format!("sandbox class {class} is not ready")),
            SandboxError::Invalid { detail } => {
                Problem::new(ProblemKind::InvalidInput).with_detail(detail.clone())
            }
            SandboxError::Quota { retry_after } => Problem::new(ProblemKind::QuotaExceeded)
                .with_extra("limit", json!("sandboxes"))
                .with_extra("retry_after", json!(retry_after)),
            SandboxError::Conflict { id, state } => {
                Problem::new(ProblemKind::Conflict).with_detail(format!("sandbox {id} is {state}"))
            }
            SandboxError::Store(_) | SandboxError::Kube(_) | SandboxError::Exec(_) => {
                Problem::new(ProblemKind::Unavailable)
                    .with_extra("retry_after", json!(DEFAULT_RETRY_AFTER))
            }
        }
    }
}

/// The service's result alias: every error carries its problem document.
pub type Result<T, E = SandboxError> = std::result::Result<T, E>;

impl From<SandboxError> for Problem {
    fn from(error: SandboxError) -> Self {
        error.problem()
    }
}
