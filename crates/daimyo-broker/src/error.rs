//! Failures from minting and revoking per-task grants.

use daimyo_identity::IssueError;
use daimyo_store::StoreError;

/// Why the broker could not mint or revoke a task's grants.
#[derive(Debug, thiserror::Error)]
pub enum BrokerError {
    /// The model gateway rejected a key create or delete.
    #[error("model gateway request failed: {0}")]
    Model(String),
    /// A grant or journal sink the broker refuses to mint, or an org setting
    /// one needs that does not parse. The message names the cause.
    #[error("{0}")]
    Grant(String),

    /// A task token could not be issued.
    #[error("task token could not be issued: {0}")]
    Issue(#[from] IssueError),

    /// Recording or reading `grants_issued` failed.
    #[error(transparent)]
    Store(#[from] StoreError),

    /// A grant declaration names more than one kind, or none.
    #[error("grant {name} must set exactly one of model, git, http, mcp, s3, tunnel, kubernetes")]
    AmbiguousGrant {
        /// The grant's name.
        name: String,
    },

    /// A grant reads a secret outside the org's OpenBao path (§7.5, §9.1).
    #[error("grant {name}: {reason}")]
    SecretOutsideOrg {
        /// The grant's name.
        name: String,
        /// Why the path is refused; names the path, never a secret value.
        reason: String,
    },

    /// A secret the grant needs could not be read.
    #[error("reading secret {path} key {key}: {reason}")]
    Secret {
        /// The secret path.
        path: String,
        /// The key inside the secret.
        key: String,
        /// Why the read failed; never a secret value.
        reason: String,
    },
}

/// The broker's result alias.
pub type Result<T, E = BrokerError> = std::result::Result<T, E>;
