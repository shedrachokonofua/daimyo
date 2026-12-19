//! Session workspaces (roadmap #42, D15): the filesystem counterpart to
//! `daimyo-machine`. No daemon, no CRD, no live mounting in this slice.
//!
//! - A session owns a [`MountTable`]: mounts of a [`MountSource`] (a repo, a
//!   file set, an artifact, or local-only scratch and caches) at a path, at
//!   a [`VersionId`], read-only or read-write. The table is a plain value,
//!   so a checkpoint stores it.
//! - A [`WorkspaceBackend`] stores versions and moves files between them
//!   and a [`MaterializationTarget`]: `snapshot`, `sync` (incremental,
//!   content-compared, deletions applied, uncovered paths untouched),
//!   `diff`. [`backends::journal::JournalBackend`] keeps versions as the
//!   sidecar journal's state chains in the org bucket.
//! - A writable mount has exactly one live copy, fenced by an epoch from
//!   the lease fencing sequence; a snapshot from any other copy, epoch or
//!   base is refused. The rules are `daimyo_kernel::vfs` (`INV-VFS-1..5`);
//!   [`MountTable`] and `daimyo_store::vfs` both apply them.
//! - [`Workspace`] ties a table to a backend: mount, unmount, list,
//!   attach (claim the live copy), snapshot, materialize, sync, fork, diff,
//!   checkpoint and restore.
#![warn(missing_docs)]

mod backend;
pub mod backends;
mod error;
mod filter;
mod mount;
pub mod rows;
pub mod tarball;
mod target;
mod version;
mod workspace;

pub use backend::{BackendProfile, Features, Snapshot, SyncReport, WorkspaceBackend};
pub use error::{Result, VfsError};
pub use filter::{Exclusions, Filter, clean_relative};
pub use mount::{LiveAt, Mount, MountCeiling, MountMode, MountSource, MountSpec, MountTable};
pub use target::{LocalDir, MaterializationTarget, TargetTree};
pub use version::{
    Diff, FileIndex, FileKind, FileMeta, IndexEntry, RECORD_FORMAT, VersionId, VersionRecord,
    diff_indexes, sha256_hex,
};
pub use workspace::Workspace;
