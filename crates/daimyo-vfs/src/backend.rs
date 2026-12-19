//! The storage contract behind a workspace (D15, D16).

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::filter::Filter;
use crate::target::MaterializationTarget;
use crate::version::{Diff, VersionId, VersionRecord};

/// What a backend can do (the `features` half of D16's `BackendProfile`).
///
/// A feature says what the backend supports, never what a session may do:
/// grants and mount ceilings decide that separately.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Features {
    /// Immutable versions can be taken of a materialization.
    pub snapshots: bool,
    /// A version can be forked into another mount without copying bytes.
    pub branching: bool,
    /// A sync transfers only what differs between target and version.
    pub incremental_sync: bool,
    /// A materialization fetches file bodies on first access instead of
    /// up front. (Every backend can read one file of a version through
    /// [`WorkspaceBackend::read_file`]; this is about materializations.)
    pub lazy_reads: bool,
    /// A version can be mounted in place (FUSE, CSI, virtio-fs) instead of
    /// materialized by copying.
    pub native_mounting: bool,
}

/// A backend's self-description.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackendProfile {
    /// The backend name (`journal`, later `pvc`, `ephemeral`, `layerfs`).
    pub name: &'static str,
    /// What it supports.
    pub features: Features,
}

/// What a sync or materialization did.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncReport {
    /// Files and links written (new or changed).
    pub written: Vec<String>,
    /// Files and links removed.
    pub removed: Vec<String>,
    /// Covered files already matching the version, left alone.
    pub unchanged: u64,
    /// Bytes of archives downloaded to do it.
    pub downloaded_bytes: u64,
}

/// What a snapshot produced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Snapshot {
    /// The new version, or the base when nothing changed.
    pub version: VersionId,
    /// What changed relative to the base.
    pub diff: Diff,
    /// Bytes of archives uploaded (0 when every archive already existed).
    pub uploaded_bytes: u64,
}

/// Versioned workspace storage (roadmap #42).
///
/// Every method is safe to call concurrently. Fencing is not the backend's
/// job: a snapshot only produces an immutable version, and publishing it
/// as a mount's current version is the fenced step
/// ([`crate::Workspace::snapshot`], `daimyo_store::vfs::commit_version`).
#[async_trait]
pub trait WorkspaceBackend: Send + Sync {
    /// The backend's profile.
    fn profile(&self) -> BackendProfile;

    /// Captures the files `filter` covers in `source` as a version on top of
    /// `base` (`None`: from nothing). Unchanged content is never uploaded
    /// again; when nothing differs from `base`, returns `base` itself.
    async fn snapshot(
        &self,
        base: Option<&VersionId>,
        source: &dyn MaterializationTarget,
        filter: &Filter,
    ) -> Result<Snapshot>;

    /// Makes the files `filter` covers in `target` equal `version` (`None`:
    /// empty): writes only what is missing or differs, deletes what the
    /// version lacks, and never touches an uncovered path.
    async fn sync(
        &self,
        target: &dyn MaterializationTarget,
        version: Option<&VersionId>,
        filter: &Filter,
    ) -> Result<SyncReport>;

    /// A version's record.
    async fn record(&self, version: &VersionId) -> Result<std::sync::Arc<VersionRecord>>;

    /// What differs from `a` to `b` (`None`: empty).
    async fn diff(&self, a: Option<&VersionId>, b: Option<&VersionId>) -> Result<Diff>;

    /// One file's bytes from a version, without materializing it; `None`
    /// when the version has no regular file at `path`.
    async fn read_file(&self, version: &VersionId, path: &str) -> Result<Option<Vec<u8>>>;
}
