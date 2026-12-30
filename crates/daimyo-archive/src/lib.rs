//! Task archive and audit export to S3-compatible object storage.
//!
//! [`TaskArchive`] writes a finished task, and a closed session's transcript,
//! to its org bucket (§15.1) and stores the task's artifacts;
//! [`AuditExporter`] writes one UTC day of the audit chain to
//! `audit/<yyyy>/<mm>/<dd>.jsonl.zst` and reports whether the chain verifies
//! (§15.2).
#![warn(missing_docs)]

mod archive;
mod audit;
mod compare;
mod error;
pub mod journal;
mod jsonl;
mod record;
mod schedule;
mod session;
mod store;
mod workspace;

pub use archive::{
    DatasetMeta, MAX_ARTIFACT_BYTES, TaskArchive, hash_and_copy_object, read_jsonl, read_object,
    read_object_capped, validate_name, verify_object_sha256, write_object,
};
pub use audit::{ArchiveResult, AuditExporter, CompletionResult, DayReport};
pub use error::{ArchiveError, Result};
pub use record::{
    ArchiveRef, ArchivedGrant, ArchivedRevision, ArchivedTurn, ArtifactRef, Cost, JSONL_ZST,
    SessionRecord, TaskKey, TaskRecord, Timings, VerifiedArtifactRef, events_key,
};
pub use schedule::run_export_schedule;
pub use session::{
    DEFAULT_PRESIGN_TTL, MAX_WORKSPACE_BYTES, SessionWorkspace, session_workspace_key,
};
pub use store::{ObjectStores, StorageCheckError, StorageConfig, check_create_only};
