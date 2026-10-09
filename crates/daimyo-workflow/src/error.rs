//! Mapping store and evaluation failures onto RFC 9457 problems (§16).

use daimyo_types::problem::{Problem, ProblemKind};

/// A store failure the caller cannot fix, reported as `unavailable`.
pub fn into_problem(err: impl std::fmt::Display) -> Problem {
    tracing::warn!(error = %err, "workflow store error");
    Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed")
}

/// A 404 for `entity` named `id`.
pub fn not_found(entity: &str, id: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("{entity} {id} does not exist"))
}

/// A 409 for a resource that is already in a terminal state.
pub fn conflict(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::Conflict).with_detail(detail)
}

/// A 422 whose `errors` extension lists what failed validation (§16).
pub fn invalid_input(detail: impl Into<String>, errors: Vec<String>) -> Problem {
    Problem::new(ProblemKind::InvalidInput)
        .with_detail(detail)
        .with_extra("errors", serde_json::json!(errors))
}

/// A 403 naming the policies that refused the request (§16).
pub fn denied(policy_ids: &[String]) -> Problem {
    Problem::new(ProblemKind::PolicyDenied)
        .with_detail("the request is not permitted")
        .with_extra("policies", serde_json::json!(policy_ids))
}

/// Why the trigger consumer could not serve a request (§12.3).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TriggerError {
    /// The store rejected a query.
    #[error("database error: {0}")]
    Store(String),
    /// JetStream was unreachable or the consumer could not be created.
    #[error("messaging error: {0}")]
    Messaging(String),
}
