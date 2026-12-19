//! Errors of the workspace layer.

use daimyo_kernel::vfs::{ClaimRefusal, MountRefusal, WriteRefusal};

use crate::version::VersionId;

/// Why a workspace operation failed.
#[derive(Debug, thiserror::Error)]
pub enum VfsError {
    /// No ceiling the session holds contains the requested mount.
    #[error("mount {path} ({source_key}, {mode}) is outside the session's workspace ceilings")]
    NotAuthorized {
        /// The requested path.
        path: String,
        /// The requested source key.
        source_key: String,
        /// `ro` or `rw`.
        mode: &'static str,
    },
    /// The mount table refused the path.
    #[error("mount {path} refused: {reason:?}")]
    Refused {
        /// The requested path.
        path: String,
        /// The kernel's reason.
        reason: MountRefusal,
    },
    /// No mount at the path.
    #[error("no mount at {0}")]
    NoMount(String),
    /// The live-copy claim was refused.
    #[error("live copy of {path} refused: {reason:?}")]
    Claim {
        /// The mount path.
        path: String,
        /// The kernel's reason.
        reason: ClaimRefusal,
    },
    /// The fenced write was refused (a stale live copy, epoch or base).
    #[error("write to {path} refused: {reason:?}")]
    Fenced {
        /// The mount path.
        path: String,
        /// The kernel's reason.
        reason: WriteRefusal,
    },
    /// The mount's source is local-only (`scratch`, `cache`): it has no
    /// versions, so it cannot be snapshotted, forked or claimed.
    #[error("mount {0} is local-only and never snapshotted")]
    LocalOnly(String),
    /// A version the operation names does not exist in the backend.
    #[error("version {0} not found")]
    VersionNotFound(VersionId),
    /// Stored bytes do not match their content address.
    #[error("corrupt object {key}: {detail}")]
    Corrupt {
        /// The object key.
        key: String,
        /// What did not match.
        detail: String,
    },
    /// `materialize` needs an empty target.
    #[error("materialization target {0} is not empty")]
    TargetNotEmpty(String),
    /// A path would leave the materialization root.
    #[error("path {0} escapes the materialization root")]
    PathEscape(String),
    /// The backend lacks a feature the operation needs.
    #[error("backend {backend} does not support {feature}")]
    Unsupported {
        /// The backend name.
        backend: &'static str,
        /// The missing feature.
        feature: &'static str,
    },
    /// Object storage failed.
    #[error("object store: {0}")]
    Store(#[from] object_store::Error),
    /// Local I/O failed.
    #[error("{context}: {source}")]
    Io {
        /// What was being done.
        context: String,
        /// The underlying error.
        #[source]
        source: std::io::Error,
    },
    /// A record did not (de)serialize.
    #[error("record: {0}")]
    Json(#[from] serde_json::Error),
    /// The database failed.
    #[error("store: {0}")]
    Db(#[from] daimyo_store::StoreError),
}

impl VfsError {
    pub(crate) fn io(context: impl Into<String>, source: std::io::Error) -> Self {
        VfsError::Io {
            context: context.into(),
            source,
        }
    }
}

/// The workspace layer's result.
pub type Result<T, E = VfsError> = std::result::Result<T, E>;
