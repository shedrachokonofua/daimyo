//! Access to a session's `/workspace` (§11a, §8.7).
//!
//! A hot session is served from its live pod through the same `pods/exec`
//! mechanism sandboxes use (§10.1); a cold or closed session is read from
//! its journal in the org bucket — the manifest and state chain the
//! sidecar's `restore-journal` replays (§8.7) — without starting a pod.
//! The journal reconstruction lives in [`daimyo_archive::journal`] so the
//! tar/delta parsing is shared, not duplicated. A hot session whose pod
//! read fails (other than a definitive missing/wrong-kind answer, which
//! the live workspace is authoritative for) falls back to the journal.
//! A hot session whose pod has not launched yet — created, warmed or
//! resumed moments ago, the supervisor still recording the handle — is
//! waited for, bounded (§11a.5). An expired wait answers 503 with
//! `retry_after`, except that no pod and no journal means an empty
//! listing or a missing file. Writes are live-pod only (§11a.5): the
//! next journal sync after the pod write persists them.
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use daimyo_types::ids::{OrgName, SessionId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::SessionState;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::session::Sessions;

/// How often a file route waiting for a launching pod re-reads the
/// session row (§11a.5). No connection or lock is held between polls,
/// so the supervisor can record the handle while the wait runs.
const POD_WAIT_POLL: Duration = Duration::from_millis(250);

/// The `retry_after` (§16) a write names when its wait for a launching
/// pod ran out: the handle lands as soon as the launch completes, so a
/// caller that already waited the whole bound should retry promptly.
const POD_WAIT_RETRY_AFTER_SECS: u64 = 1;

/// A stream of request-body bytes for a workspace write — the shape the
/// sandbox file write streams (§10.1); the engine streams it straight
/// through to the pod.
pub type ByteStream =
    daimyo_sandbox::BoxStream<std::result::Result<bytes::Bytes, daimyo_sandbox::SandboxError>>;

/// Where a workspace read was served from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkspaceSource {
    /// The session's live pod.
    Live,
    /// The session's journal in the org bucket.
    Journal,
}

impl WorkspaceSource {
    /// The `X-Daimyo-Workspace-Source` header value.
    pub fn as_str(self) -> &'static str {
        match self {
            WorkspaceSource::Live => "live",
            WorkspaceSource::Journal => "journal",
        }
    }
}

/// One workspace entry of a listing (§11a).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceEntry {
    /// Workspace-relative path.
    pub path: String,
    /// `file` or `dir`.
    #[serde(rename = "type")]
    pub kind: WorkspaceEntryKind,
    /// Size in bytes; 0 for a directory.
    pub size: u64,
    /// Last modification time, when the source records one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modified: Option<DateTime<Utc>>,
    /// The link target, for a `symlink` entry whose source carried one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

/// Whether a listing entry is a file or a directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkspaceEntryKind {
    /// A regular file.
    File,
    /// A directory.
    Dir,
    /// A symbolic or hard link.
    Symlink,
}

/// One file read from a session workspace, with its provenance.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkspaceFile {
    /// The file bytes.
    pub bytes: Vec<u8>,
    /// Where the bytes were read from.
    pub source: WorkspaceSource,
    /// For a journal read, when the journal last committed (its manifest's
    /// `updated`); `None` for a live read.
    pub synced_at: Option<DateTime<Utc>>,
}

/// A tar of a workspace directory, with its provenance.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkspaceArchive {
    /// The tar bytes (uncompressed, as the sandbox archive route streams).
    pub bytes: Vec<u8>,
    /// Where the bytes were read from.
    pub source: WorkspaceSource,
    /// For a journal read, when the journal last committed.
    pub synced_at: Option<DateTime<Utc>>,
}

/// A directory listing, with its provenance.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkspaceListing {
    /// The entries, sorted by path.
    pub entries: Vec<WorkspaceEntry>,
    /// Where the entries were read from.
    pub source: WorkspaceSource,
    /// For a journal read, when the journal last committed.
    pub synced_at: Option<DateTime<Utc>>,
}

/// A live-pod workspace reader: the seam between the session service and
/// `pods/exec`.
///
/// The production reader is the sandbox service's session-pod reader; tests
/// substitute a double. Every method takes the session row's stored pod
/// handle (the launcher handle JSON) and a workspace-relative path already
/// normalized by [`daimyo_sandbox::normalize_path`].
#[async_trait::async_trait]
pub trait LiveWorkspace: Send + Sync {
    /// Reads one file from the pod's `/workspace`.
    async fn read_file(
        &self,
        org: &OrgName,
        handle: &serde_json::Value,
        session: &str,
        relative: &str,
    ) -> Result<Vec<u8>, Problem>;
    /// Tars one directory (or the workspace root) from the pod.
    async fn archive(
        &self,
        org: &OrgName,
        handle: &serde_json::Value,
        session: &str,
        relative: Option<&str>,
    ) -> Result<Vec<u8>, Problem>;
    /// Lists one directory from the pod; `recursive` walks the whole tree.
    async fn list(
        &self,
        org: &OrgName,
        handle: &serde_json::Value,
        session: &str,
        relative: Option<&str>,
        recursive: bool,
    ) -> Result<Vec<WorkspaceEntry>, Problem>;
    /// Writes one file into the pod's `/workspace`, streaming the body
    /// through; missing parent directories are created, as the sandbox
    /// write does (§10.1).
    async fn write_file(
        &self,
        org: &OrgName,
        handle: &serde_json::Value,
        session: &str,
        relative: &str,
        contents: ByteStream,
    ) -> Result<(), Problem>;
}

impl Sessions {
    /// Writes one file of a hot session's workspace (§11a.5).
    ///
    /// Authorized as `session::use`, like [`Sessions::send`]. Only a `hot`
    /// session's live pod is written: a `cold` session is a conflict that
    /// names `:warm`, a `closed` session is the same conflict it is for a
    /// message, and a session past `expires_at` is closed on the spot and
    /// answered the same. Nothing is written here to the journal: the next
    /// sync after the pod write persists it. The write is activity, so it
    /// restarts the idle timer like a message does.
    pub async fn write_workspace_file(
        &self,
        principal: &Principal,
        id: &SessionId,
        path: &str,
        contents: ByteStream,
    ) -> Result<(), Problem> {
        let relative = normalize(path)?;
        // Admission splits in two transactions so a launching session can
        // be waited for with no transaction, connection or row lock held
        // (§11a.5): the supervisor could never record the pod handle
        // under the write's lock. The lock taken below re-validates
        // everything the first phase decided.
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(super::unavailable)?;
        let first = super::load_row(&mut tx, id).await?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        super::authorize_session(
            &self.deps,
            principal,
            daimyo_authz::Action::SessionUse,
            &first,
            &caller,
        )
        .await?;
        drop(tx);
        // A hot session whose pod is still launching: wait for the
        // handle (§11a.5). A wait that ends cold or closed falls through
        // to the checks below; a write has no journal to fall back on, so
        // a wait that ends still launching answers 503 naming its retry.
        let waited = self.await_pod(id, first).await?;
        if waited.state == SessionState::Hot && waited.pod_handle.is_none() {
            return Err(Problem::new(ProblemKind::Unavailable)
                .with_detail("the session's live pod is not reachable")
                .with_extra("retry_after", json!(POD_WAIT_RETRY_AFTER_SECS)));
        }
        // The final cooling check takes this same lock: either our touch
        // commits first and cooling aborts, or we observe cold and refuse.
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(super::unavailable)?;
        let (state, stamped) = daimyo_store::sessions::lock_state(&mut tx, id)
            .await
            .map_err(super::unavailable)?
            .ok_or_else(|| super::not_found(id))?;
        let mut row = super::load_row(&mut tx, id).await?;
        row.state = state;
        if row.state.is_terminal() {
            return Err(super::closed(id));
        }
        if super::expired(&mut tx, &row).await? {
            // Past `max_lifetime`: finish closing it, then answer closed.
            let ended = super::close_in(&mut tx, id, &row).await?;
            tx.commit().await.map_err(super::unavailable)?;
            crate::session::supervise::release_closed(&self.deps, id.clone(), ended);
            return Err(super::closed(id));
        }
        if row.state == SessionState::Cold {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "session {id} is cold; warm it first (POST /v1/sessions/{id}:warm) and retry"
            )));
        }
        if stamped {
            let org = row.org().map_err(super::row_unreadable)?;
            super::readmit_stamped(&self.deps, &mut tx, &org, &row.runtime, id).await?;
        }
        // The write is activity: restart the idle timer as a message does.
        daimyo_store::sessions::touch(&mut tx, id)
            .await
            .map_err(super::unavailable)?;
        let (live, handle, org) = self.live_target(&row).ok_or_else(|| {
            Problem::new(ProblemKind::Unavailable)
                .with_detail("the session's live pod is not reachable")
        })?;
        tx.commit().await.map_err(super::unavailable)?;
        live.write_file(&org, &handle, &row.id, &relative, contents)
            .await?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(super::unavailable)?;
        let (state, _) = daimyo_store::sessions::lock_state(&mut tx, id)
            .await
            .map_err(super::unavailable)?
            .ok_or_else(|| super::not_found(id))?;
        let current = super::load_row(&mut tx, id).await?;
        if state != SessionState::Hot || current.pod_handle.as_ref() != Some(&handle) {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "session {id} went cold during the upload; warm it (POST /v1/sessions/{id}:warm) and retry"
            )));
        }
        daimyo_store::sessions::touch(&mut tx, id)
            .await
            .map_err(super::unavailable)?;
        tx.commit().await.map_err(super::unavailable)?;
        Ok(())
    }

    /// Reads one file of the session's workspace (§11a).
    ///
    /// Authorized as `session::read`, like [`Sessions::get`]. Hot sessions
    /// read from the live pod and fall back to the journal when the pod
    /// read fails; cold and closed sessions read from the journal.
    pub async fn read_workspace_file(
        &self,
        principal: &Principal,
        id: &SessionId,
        path: &str,
    ) -> Result<WorkspaceFile, Problem> {
        let relative = normalize(path)?;
        let row = self.authorized_row(principal, id).await?;
        let row = self.await_pod(id, row).await?;
        if row.state == SessionState::Hot {
            match self.live_file(&row, &relative).await {
                Ok(Some(bytes)) => {
                    return Ok(WorkspaceFile {
                        bytes,
                        source: WorkspaceSource::Live,
                        synced_at: None,
                    });
                }
                Ok(None) => {}
                // A definitive live answer (missing, wrong kind) stands.
                Err(problem) => return Err(problem),
            }
        }
        let Some((tree, synced_at)) = self
            .journal_tree(
                &row,
                &daimyo_archive::journal::WorkspaceQuery::File(&relative),
            )
            .await?
        else {
            // No pod, no journal: the file cannot exist (§11a.5).
            return Err(no_journal());
        };
        match tree.kind_of(&relative) {
            Some(daimyo_archive::journal::EntryKind::File) => Ok(WorkspaceFile {
                bytes: tree.file(&relative).unwrap_or(&[]).to_vec(),
                source: WorkspaceSource::Journal,
                synced_at,
            }),
            // A link is not a regular file: the live path answers the same
            // 422 for a non-regular file (its preflight), so do not serve
            // the target's bytes or an empty body (§11a).
            Some(daimyo_archive::journal::EntryKind::Symlink) => Err(invalid(format!(
                "{relative} is a symlink, not a regular file"
            ))),
            Some(daimyo_archive::journal::EntryKind::Dir) => {
                Err(invalid(format!("{relative} is a directory, not a file")))
            }
            None => Err(not_found_path(&relative)),
        }
    }

    /// Tars one directory of the session's workspace (§11a).
    pub async fn workspace_archive(
        &self,
        principal: &Principal,
        id: &SessionId,
        path: Option<&str>,
    ) -> Result<WorkspaceArchive, Problem> {
        let relative = path.map(normalize).transpose()?;
        let row = self.authorized_row(principal, id).await?;
        let row = self.await_pod(id, row).await?;
        if self.live.is_some() && row.state == SessionState::Hot && row.pod_handle.is_none() {
            return Err(pod_pending());
        }
        if row.state == SessionState::Hot {
            match self.live_archive(&row, relative.as_deref()).await {
                Ok(Some(bytes)) => {
                    return Ok(WorkspaceArchive {
                        bytes,
                        source: WorkspaceSource::Live,
                        synced_at: None,
                    });
                }
                Ok(None) => {}
                Err(problem) => return Err(problem),
            }
        }
        let Some((tree, synced_at)) = self
            .journal_tree(
                &row,
                &daimyo_archive::journal::WorkspaceQuery::Archive(relative.as_deref()),
            )
            .await?
        else {
            // No pod, no journal: nothing to tar (§11a.5).
            return Err(no_journal());
        };
        let bytes = tree.archive(relative.as_deref()).map_err(map_tree_error)?;
        Ok(WorkspaceArchive {
            bytes,
            source: WorkspaceSource::Journal,
            synced_at,
        })
    }

    /// Lists one directory of the session's workspace (§11a).
    pub async fn list_workspace(
        &self,
        principal: &Principal,
        id: &SessionId,
        path: Option<&str>,
        recursive: bool,
    ) -> Result<WorkspaceListing, Problem> {
        let relative = path.map(normalize).transpose()?;
        let row = self.authorized_row(principal, id).await?;
        let row = self.await_pod(id, row).await?;
        if row.state == SessionState::Hot {
            match self.live_list(&row, relative.as_deref(), recursive).await {
                Ok(Some(entries)) => {
                    return Ok(WorkspaceListing {
                        entries,
                        source: WorkspaceSource::Live,
                        synced_at: None,
                    });
                }
                Ok(None) => {}
                Err(problem) => return Err(problem),
            }
        }
        let Some((tree, synced_at)) = self
            .journal_tree(
                &row,
                &daimyo_archive::journal::WorkspaceQuery::Listing {
                    root: relative.as_deref(),
                    recursive,
                },
            )
            .await?
        else {
            if row.pod_handle.is_some() {
                return Err(no_journal());
            }
            // A session with neither a pod nor a journal has an empty
            // workspace: the listing answers empty rather than 404, the
            // way it will once the pod syncs (§11a.5). A single file
            // stays 404 — it cannot exist.
            return Ok(WorkspaceListing {
                entries: Vec::new(),
                source: WorkspaceSource::Journal,
                synced_at: None,
            });
        };
        let entries = tree
            .list(relative.as_deref(), recursive)
            .map_err(map_tree_error)?
            .into_iter()
            .map(|entry| WorkspaceEntry {
                path: entry.path,
                kind: match entry.kind {
                    daimyo_archive::journal::EntryKind::File => WorkspaceEntryKind::File,
                    daimyo_archive::journal::EntryKind::Dir => WorkspaceEntryKind::Dir,
                    daimyo_archive::journal::EntryKind::Symlink => WorkspaceEntryKind::Symlink,
                },
                size: entry.size,
                modified: entry.modified,
                target: entry.target,
            })
            .collect();
        Ok(WorkspaceListing {
            entries,
            source: WorkspaceSource::Journal,
            synced_at,
        })
    }

    /// The session row, after `session::read` on it.
    async fn authorized_row(
        &self,
        principal: &Principal,
        id: &SessionId,
    ) -> Result<daimyo_store::sessions::SessionRow, Problem> {
        // `get` performs the same authorization as every other session read
        // (owner-only baseline, §11a.5); the row is then loaded for its
        // state, pod handle and journal coordinates.
        self.get(principal, id).await?;
        super::rewind::finish_restore(&self.deps, id.as_str()).await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        daimyo_store::sessions::get(&mut tx, id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound).with_detail(format!("session {id} not found"))
            })
    }

    /// Waits without a connection or lock until a hot session has a pod,
    /// leaves hot, or the configured bound expires (§11a.5). The caller
    /// applies the resulting state's read/write behavior. No live reader
    /// means journal-only operation, so there is nothing to wait for.
    async fn await_pod(
        &self,
        id: &SessionId,
        row: daimyo_store::sessions::SessionRow,
    ) -> Result<daimyo_store::sessions::SessionRow, Problem> {
        if row.state != SessionState::Hot || row.pod_handle.is_some() || self.live.is_none() {
            return Ok(row);
        }
        let deadline = Instant::now() + self.deps.cfg.session_pod_wait;
        let mut row = row;
        loop {
            if row.state != SessionState::Hot || row.pod_handle.is_some() {
                return Ok(row);
            }
            if Instant::now() >= deadline {
                return Ok(row);
            }
            tokio::time::sleep(
                POD_WAIT_POLL.min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
            row = self.fresh_row(id).await?;
        }
    }

    /// The session row re-read on a pooled connection: the wait's poll,
    /// which must never hold a transaction or a row lock across its
    /// sleeps, or the supervisor could not record the handle.
    async fn fresh_row(
        &self,
        id: &SessionId,
    ) -> Result<daimyo_store::sessions::SessionRow, Problem> {
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        daimyo_store::sessions::get(&mut conn, id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| super::not_found(id))
    }

    /// A live file read: `Ok(None)` falls back to the journal, `Err` is a
    /// definitive live answer the caller must surface.
    async fn live_file(
        &self,
        row: &daimyo_store::sessions::SessionRow,
        relative: &str,
    ) -> Result<Option<Vec<u8>>, Problem> {
        let Some((live, handle, org)) = self.live_target(row) else {
            return Ok(None);
        };
        match live.read_file(&org, &handle, &row.id, relative).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(problem) if is_definitive(&problem) => Err(problem),
            Err(problem) => {
                tracing::warn!(session = %row.id, kind = %problem.kind, "live workspace read failed; falling back to the journal");
                Ok(None)
            }
        }
    }

    async fn live_archive(
        &self,
        row: &daimyo_store::sessions::SessionRow,
        relative: Option<&str>,
    ) -> Result<Option<Vec<u8>>, Problem> {
        let Some((live, handle, org)) = self.live_target(row) else {
            return Ok(None);
        };
        match live.archive(&org, &handle, &row.id, relative).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(problem) if is_definitive(&problem) => Err(problem),
            Err(problem) => {
                tracing::warn!(session = %row.id, kind = %problem.kind, "live workspace archive failed; falling back to the journal");
                Ok(None)
            }
        }
    }

    async fn live_list(
        &self,
        row: &daimyo_store::sessions::SessionRow,
        relative: Option<&str>,
        recursive: bool,
    ) -> Result<Option<Vec<WorkspaceEntry>>, Problem> {
        let Some((live, handle, org)) = self.live_target(row) else {
            return Ok(None);
        };
        match live.list(&org, &handle, &row.id, relative, recursive).await {
            Ok(entries) => Ok(Some(entries)),
            Err(problem) if is_definitive(&problem) => Err(problem),
            Err(problem) => {
                tracing::warn!(session = %row.id, kind = %problem.kind, "live workspace listing failed; falling back to the journal");
                Ok(None)
            }
        }
    }

    /// The live reader, pod handle and org of a hot row, when all exist.
    fn live_target(
        &self,
        row: &daimyo_store::sessions::SessionRow,
    ) -> Option<(Arc<dyn LiveWorkspace>, serde_json::Value, OrgName)> {
        let live = self.live.clone()?;
        let handle = row.pod_handle.clone()?;
        let org = row.org_id.parse().ok()?;
        Some((live, handle, org))
    }

    /// The journal workspace of the row's session, walked keeping only
    /// what `query` selects (§8.7). `Ok(None)` when the session has no
    /// journal yet (no manifest: its pod has never synced, §8.7): the
    /// listing answers empty, the file reads 404 (§11a.5).
    async fn journal_tree(
        &self,
        row: &daimyo_store::sessions::SessionRow,
        query: &daimyo_archive::journal::WorkspaceQuery<'_>,
    ) -> Result<
        Option<(
            daimyo_archive::journal::WorkspaceTree,
            Option<DateTime<Utc>>,
        )>,
        Problem,
    > {
        let Some(archive) = &self.deps.archive else {
            return Err(unavailable("no archive is configured"));
        };
        let bucket = crate::journal::org_bucket(&self.deps, &row.org_id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| unavailable("the org names no bucket"))?;
        let prefix = daimyo_archive::journal::session_prefix(&row.project, &row.agent, &row.id);
        let Some(manifest) = crate::journal::read_manifest(&self.deps, &bucket, &prefix).await
        else {
            return Ok(None);
        };
        // A launching pod timed out: only manifest existence is needed
        // for the no-journal exception; do not download a stale tree.
        if self.live.is_some() && row.state == SessionState::Hot && row.pod_handle.is_none() {
            return Err(pod_pending());
        }
        let synced_at = DateTime::parse_from_rfc3339(&manifest.updated)
            .map(|time| time.with_timezone(&Utc))
            .ok();
        let tree =
            daimyo_archive::journal::query_workspace(archive.stores(), &bucket, &manifest, query)
                .await
                .map_err(|err| unavailable(format!("the journal could not be read: {err}")))?;
        Ok(Some((tree, synced_at)))
    }
}

/// Whether a live-pod failure is the pod's definitive answer about the
/// path (missing, or a directory where a file was asked for, and vice
/// versa) rather than a pod/transport failure worth a journal fallback.
fn is_definitive(problem: &Problem) -> bool {
    matches!(
        problem.kind,
        ProblemKind::NotFound | ProblemKind::InvalidInput
    )
}

/// Normalizes a workspace-relative path with the sandbox rules (§10.1):
/// `..` and absolute paths are `invalid-input`.
fn normalize(path: &str) -> Result<String, Problem> {
    daimyo_sandbox::normalize_path(path).map_err(|err| err.problem())
}

fn invalid(detail: String) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

fn not_found_path(path: &str) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("path {path} not found"))
}

/// The 404 for a session with no journal yet (§11a.5): a single file or a
/// directory tar cannot exist — only the listing answers empty.
fn no_journal() -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail("the session has no journal yet")
}

fn pod_pending() -> Problem {
    Problem::new(ProblemKind::Unavailable)
        .with_detail("the session's live pod is not reachable")
        .with_extra("retry_after", json!(POD_WAIT_RETRY_AFTER_SECS))
}

fn unavailable(detail: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(detail.to_string())
}

fn map_tree_error(err: daimyo_archive::journal::TreeError) -> Problem {
    use daimyo_archive::journal::TreeError;
    match err {
        TreeError::NotFound(path) => not_found_path(&path),
        TreeError::NotDirectory(path) => invalid(format!("{path} is not a directory")),
        TreeError::IsDirectory(path) => invalid(format!("{path} is a directory")),
        TreeError::NotFile(path) => invalid(format!("{path} is a directory, not a file")),
        TreeError::Archive(detail) => unavailable(format!("the journal archive failed: {detail}")),
    }
}
