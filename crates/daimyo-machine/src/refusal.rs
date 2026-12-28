//! Why the kernel refused something, as a closed vocabulary that may leave
//! the database.
//!
//! The detail text can quote definitions, expressions and event values, so it
//! stays with the host's private records. [`Cause`] is set where the refusal
//! is decided and carries nothing else.

use serde::{Deserialize, Serialize};

/// The safe cause of a refusal, serialized as `reasonCode` (and `grant`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reasonCode", rename_all = "camelCase")]
pub enum Cause {
    /// A grant outside the state's capabilities was asked for.
    GrantRefused {
        /// The grant the definition or the narrowed list names; absent when
        /// the name is not a plain identifier. Build with [`Cause::grant`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        grant: Option<String>,
    },
    /// Another capability (tool, operation, target, profile) was refused.
    CapabilityRefused,
    /// An expression or the definition could not be evaluated.
    EvaluationFailed,
    /// The causal hop cap was exceeded.
    HopLimit,
    /// A failed action that no handler took.
    UnhandledFailure,
    /// None of the above.
    Other,
}

impl Cause {
    /// A grant refusal. `name` must come from a definition or a capability
    /// list, never from an event or an expression result.
    pub fn grant(name: &str) -> Self {
        let safe = name.len() <= 63
            && name.starts_with(|c: char| c.is_ascii_alphanumeric())
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
        Self::GrantRefused {
            grant: safe.then(|| name.to_owned()),
        }
    }
}

/// A refused step: the safe cause and the private detail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// What may be published.
    pub cause: Cause,
    /// What happened, for journals, traces and callers.
    pub detail: String,
}

impl Refusal {
    /// A refusal with a known cause.
    pub fn new(cause: Cause, detail: impl Into<String>) -> Self {
        Self {
            cause,
            detail: detail.into(),
        }
    }
}

/// An error nothing classified further is an evaluation failure.
impl From<String> for Refusal {
    fn from(detail: String) -> Self {
        Self::new(Cause::EvaluationFailed, detail)
    }
}

impl From<&str> for Refusal {
    fn from(detail: &str) -> Self {
        Self::from(detail.to_owned())
    }
}

impl From<Refusal> for String {
    fn from(refusal: Refusal) -> Self {
        refusal.detail
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}
