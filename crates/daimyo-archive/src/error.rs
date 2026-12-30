//! Failures from writing the task archive and exporting the audit log.

use std::io;

use chrono::NaiveDate;
use daimyo_store::StoreError;

/// Why an archive write or audit export failed.
#[derive(Debug, thiserror::Error)]
pub enum ArchiveError {
    /// The object store rejected a request.
    #[error("object store error: {0}")]
    Store(#[from] object_store::Error),

    /// A record could not be serialized.
    #[error("serialization error: {0}")]
    Serialize(#[from] serde_json::Error),

    /// An artifact name does not match `^[A-Za-z0-9._-]{1,128}$`.
    #[error("invalid artifact name {name:?}")]
    InvalidName {
        /// The rejected name.
        name: String,
    },

    /// An artifact exceeds the 1 GiB cap (§17).
    #[error("artifact exceeds the 1 GiB limit")]
    TooLarge,

    /// Reading the artifact body failed.
    #[error("reading artifact body: {0}")]
    Body(#[from] io::Error),

    /// The endpoint, bucket or credentials are not valid configuration.
    #[error("invalid storage configuration: {0}")]
    Config(String),

    /// Reading the audit chain failed.
    #[error(transparent)]
    Audit(#[from] StoreError),

    /// A day's compressed audit archive passed the exporter's memory bound.
    /// Nothing was uploaded and the day stays unexported.
    #[error("audit export of {org} on {day} exceeds {limit} compressed bytes")]
    AuditTooLarge {
        /// Org whose day did not fit.
        org: String,
        /// The UTC day.
        day: NaiveDate,
        /// The maximum compressed size.
        limit: usize,
    },

    /// Unlinked audit rows still exist on or before the UTC day being exported.
    #[error("audit export deferred for {org} on {day}: {unlinked} unlinked record(s) pending")]
    AuditUnlinked {
        /// Org whose day could not advance.
        org: String,
        /// UTC day blocked by unlinked records.
        day: NaiveDate,
        /// Number of unlinked records on or before `day`.
        unlinked: u64,
    },

    /// A session workspace key is not
    /// `sessions/<project>/<agent>/<session_id>/workspace-<n>.tar.zst`.
    #[error("invalid session workspace key {key:?}")]
    InvalidKey {
        /// The rejected key.
        key: String,
    },
    /// A dataset body is not JSON Lines.
    #[error("dataset line {line} is not valid JSON: {detail}")]
    InvalidJsonLines {
        /// The 1-based number of the first invalid line.
        line: usize,
        /// The parser's complaint.
        detail: String,
    },
}

/// The archive's result alias.
pub type Result<T, E = ArchiveError> = std::result::Result<T, E>;
