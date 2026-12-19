//! A session's workspace: its mount table over one backend.
//!
//! This is the in-process form of the operations the engine and executor
//! will call (`workspace_mount/unmount/list/fork/diff/checkpoint`, roadmap
//! #42). The table here is authoritative for one process; when the table is
//! persisted, `daimyo_store::vfs` applies the same kernel rules under a row
//! lock, and its `commit_version` is the fence that matters across
//! processes.

use std::sync::Arc;

use crate::backend::{Snapshot, SyncReport, WorkspaceBackend};
use crate::error::{Result, VfsError};
use crate::filter::Filter;
use crate::mount::{LiveAt, Mount, MountCeiling, MountMode, MountSpec, MountTable};
use crate::target::MaterializationTarget;
use crate::version::{Diff, VersionId};

/// A session's mount table and the backend its versions live in.
pub struct Workspace {
    table: MountTable,
    backend: Arc<dyn WorkspaceBackend>,
}

impl Workspace {
    /// An empty workspace owned by session `owner`.
    pub fn new(owner: impl Into<String>, backend: Arc<dyn WorkspaceBackend>) -> Workspace {
        Workspace {
            table: MountTable::new(owner),
            backend,
        }
    }

    /// A workspace restored from a checkpointed table for session `owner`
    /// (the same session after a rewind, or a fork): mounts and versions
    /// kept, live copies dropped (`INV-VFS-4`).
    pub fn restore(
        table: &MountTable,
        owner: impl Into<String>,
        backend: Arc<dyn WorkspaceBackend>,
    ) -> Workspace {
        Workspace {
            table: table.restored(owner),
            backend,
        }
    }

    /// The backend.
    pub fn backend(&self) -> &Arc<dyn WorkspaceBackend> {
        &self.backend
    }

    /// The table, for a checkpoint: a plain serializable value.
    pub fn checkpoint(&self) -> MountTable {
        self.table.clone()
    }

    /// Mounts `spec` within `ceilings`. A starting version must exist.
    pub async fn mount(&mut self, spec: MountSpec, ceilings: &[MountCeiling]) -> Result<&Mount> {
        if let Some(version) = &spec.version {
            self.backend.record(version).await?;
        }
        self.table.mount(spec, ceilings)
    }

    /// Unmounts `path`.
    pub fn unmount(&mut self, path: &str) -> Result<Mount> {
        self.table.unmount(path)
    }

    /// The mounts, sorted by path.
    pub fn list(&self) -> &[Mount] {
        &self.table.mounts
    }

    /// The mount at `path`.
    pub fn get(&self, path: &str) -> Option<&Mount> {
        self.table.get(path)
    }

    /// Makes `target` the live copy of the writable mount at `path` under
    /// `epoch` (from the lease fencing sequence) and syncs the mount's
    /// version into it. Whatever was the live copy is fenced from then on.
    pub async fn attach(
        &mut self,
        path: &str,
        target: &dyn MaterializationTarget,
        epoch: u64,
    ) -> Result<(LiveAt, SyncReport)> {
        let live = LiveAt {
            location: target.location().to_owned(),
            epoch,
        };
        let mount = self.table.claim(path, live.clone())?.clone();
        let filter = self.table.filter(path)?;
        let report = self
            .backend
            .sync(target, mount.version.as_ref(), &filter)
            .await?;
        Ok((live, report))
    }

    /// Releases the live copy of `path` when `writer` is it.
    pub fn detach(&mut self, path: &str, writer: &LiveAt) -> Result<bool> {
        self.table.release(path, writer)
    }

    /// Snapshots the live copy `target` of the writable mount at `path`
    /// and publishes the result as the mount's version, fenced
    /// (`INV-VFS-3`): `target` must be the live location with the live
    /// `epoch`, before the upload (so a stale copy wastes nothing) and
    /// again at the commit (so a claim that lands during the upload wins).
    pub async fn snapshot(
        &mut self,
        path: &str,
        target: &dyn MaterializationTarget,
        epoch: u64,
    ) -> Result<Snapshot> {
        let writer = LiveAt {
            location: target.location().to_owned(),
            epoch,
        };
        let base = self
            .table
            .get(path)
            .ok_or_else(|| VfsError::NoMount(path.to_owned()))?
            .version
            .clone();
        self.table.check_write(path, &writer, base.as_ref())?;
        let filter = self.table.filter(path)?;
        let snapshot = self
            .backend
            .snapshot(base.as_ref(), target, &filter)
            .await?;
        self.table
            .commit(path, &writer, base.as_ref(), snapshot.version.clone())?;
        Ok(snapshot)
    }

    /// Materializes `version` (`None`: empty) into an empty `target`, read
    /// only: any number of these may exist, none is a live copy.
    pub async fn materialize(
        &self,
        version: Option<&VersionId>,
        target: &dyn MaterializationTarget,
        filter: &Filter,
    ) -> Result<SyncReport> {
        if !target.scan(filter).await?.is_empty() {
            return Err(VfsError::TargetNotEmpty(target.location().to_owned()));
        }
        self.backend.sync(target, version, filter).await
    }

    /// Brings `target` to `version`: writes only changed files, applies
    /// deletions, leaves uncovered paths (build outputs, nested mounts)
    /// untouched. Writing into a target publishes nothing; only a fenced
    /// [`snapshot`](Self::snapshot) does.
    pub async fn sync(
        &self,
        target: &dyn MaterializationTarget,
        version: Option<&VersionId>,
        filter: &Filter,
    ) -> Result<SyncReport> {
        self.backend.sync(target, version, filter).await
    }

    /// The filter of the mount at `path`.
    pub fn filter(&self, path: &str) -> Result<Filter> {
        self.table.filter(path)
    }

    /// Forks the mount at `from` into a new mount at `to` on the same
    /// version: zero-copy.
    pub fn fork(
        &mut self,
        from: &str,
        to: &str,
        mode: MountMode,
        ceilings: &[MountCeiling],
    ) -> Result<&Mount> {
        self.table.fork(from, to, mode, ceilings)
    }

    /// What differs from `a` to `b`.
    pub async fn diff(&self, a: Option<&VersionId>, b: Option<&VersionId>) -> Result<Diff> {
        self.backend.diff(a, b).await
    }
}
