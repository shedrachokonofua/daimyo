//! Failures while loading the schema or an org's Cedar policies.

use cedar_policy::{CedarSchemaError, ParseErrors, PolicySetError, ValidationError};

/// Why [`crate::Authorizer::new`] rejected its inputs.
#[derive(Debug, thiserror::Error)]
pub enum AuthzError {
    /// The embedded Cedar schema failed to parse.
    #[error("cedar schema failed to parse: {0}")]
    Schema(#[from] Box<CedarSchemaError>),
    /// An org policy failed to parse as Cedar.
    #[error("policy {id} failed to parse: {source}")]
    Parse {
        /// The caller-supplied policy id.
        id: String,
        /// The Cedar parse errors.
        #[source]
        source: Box<ParseErrors>,
    },
    /// An org policy holds a template with slots, which nothing links.
    #[error("policy {id} holds template {template_id}, which has slots and cannot be authorized")]
    Template {
        /// The caller-supplied policy id.
        id: String,
        /// The template's position in the text (0-based statement index).
        template_id: String,
    },
    /// An org policy could not be added to the policy set.
    #[error("policy {id} could not be added to the policy set: {source}")]
    PolicySet {
        /// The caller-supplied policy id.
        id: String,
        /// The policy-set error.
        #[source]
        source: Box<PolicySetError>,
    },
    /// An org policy does not type-check against the schema.
    #[error("policy {id} failed schema validation: {detail}")]
    Invalid {
        /// The caller-supplied policy id.
        id: String,
        /// The validator's description of the problem.
        detail: String,
    },
}

impl AuthzError {
    pub(crate) fn invalid(error: &ValidationError) -> Self {
        Self::Invalid {
            id: error.policy_id().to_string(),
            detail: error.to_string(),
        }
    }
}
