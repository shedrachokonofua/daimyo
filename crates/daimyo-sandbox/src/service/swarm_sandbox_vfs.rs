//! A swarm sandbox member's session workspace (roadmap #42) in its container.
//!
//! When a member binds a container, the mounts of its session under `/work`
//! are materialized into the container's work directory: a read-only mount
//! is synced to its version, and the live copy of a writable mount is
//! claimed (under a fresh epoch from the lease fencing sequence) and synced.
//! At each sync point (the end of a member's turn, `sandbox/sync`, and its
//! release) the writable mounts whose live copy is still this container are
//! snapshotted and committed, fenced by that epoch. Local-only mounts
//! (scratch, caches) and mounts outside `/work` are not materialized.
//!
//! [`MemberTarget`] is the `daimyo_vfs` materialization target of one mount
//! in one container: `daimyo-exec target` scans, puts, removes and pulls
//! files there under the member's own Landlock policy.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;

use daimyo_archive::journal::{EXCLUDED_WORKSPACE_DIRS, EXCLUDED_WORKSPACE_PATHS};
use daimyo_exec::proto::{Entry, TargetReply, TargetRequest};
use daimyo_exec::{
    WORK_DIR,
    marker::{self, Marker},
};
use daimyo_store::Store;
use daimyo_store::sandboxes::SandboxRow;
use daimyo_store::swarm_sandbox_slots::{self as slots, Slot};
use daimyo_store::vfs::{self, Decided, MountRow};
use daimyo_types::ids::OrgName;
use daimyo_vfs::backends::journal::{DEFAULT_PREFIX, JournalBackend};
use daimyo_vfs::rows::{mount_row, new_version, table_from_rows};
use daimyo_vfs::tarball::{TarFile, TarWriter, read_tar};
use daimyo_vfs::{
    Exclusions, FileKind, FileMeta, Filter, MaterializationTarget, TargetTree, VersionId, VfsError,
    WorkspaceBackend,
};
use daimyo_vfs::{MountCeiling, MountMode, MountSource, MountSpec};
use object_store::{ObjectStore, ObjectStoreExt, WriteMultipart};

use super::{ExecEvent, ExecRequest, SandboxService};
use crate::error::{Result, SandboxError};
use crate::exec::{BoxStream, Target};
use crate::manifest::{self, EXEC_BIN};

/// The agent's view of the work root, where member mounts live.
const WORK_MOUNT: &str = "/work";
/// The most bytes of file bodies one `put` or `pull` carries, past which only
/// a single larger file takes it.
pub(super) const BODY_BATCH: usize = 16 * 1024 * 1024;
/// The most JSON bytes of paths one `pull` or `remove` names, so that the
/// request fits [`super::swarm_sandbox::INLINE_STDIN_MAX`].
const PATH_BATCH: usize = 24 * 1024;
/// The size of one part of an archive upload.
const UPLOAD_PART: usize = 8 * 1024 * 1024;
/// How long one target operation may run. Every operation is one batch, so
/// this bounds a stall, not the size of a workspace.
const TARGET_TIMEOUT: Duration = Duration::from_secs(180);
/// The most bytes a target operation's reply may hold.
const TARGET_REPLY_CAP: usize = 512 * 1024 * 1024;

/// How long archiving an unsavable work directory may take.
const RESCUE_TIMEOUT: Duration = Duration::from_secs(900);
/// Where those archives go in an org's bucket.
const RESCUE_PREFIX: &str = "workspace-rescues/";

/// Archives the work directory on stdout, leaving out what no save covers.
fn rescue_argv() -> Vec<String> {
    let mut argv = vec!["tar".to_owned()];
    argv.extend(
        EXCLUDED_WORKSPACE_DIRS
            .iter()
            .map(|name| format!("--exclude={name}")),
    );
    argv.extend(
        EXCLUDED_WORKSPACE_PATHS
            .iter()
            .map(|path| format!("--exclude=./{path}")),
    );
    argv.extend(["-cz", "-C", WORK_DIR, "."].map(str::to_owned));
    argv
}

/// Streams an exec's stdout into `key` and returns its size once the bucket
/// confirms it. Anything less than a whole archive is an error.
async fn store_archive(
    bucket: &dyn ObjectStore,
    key: &str,
    mut events: BoxStream<std::result::Result<ExecEvent, SandboxError>>,
) -> Result<u64> {
    let failed = |err: &dyn std::fmt::Display| {
        SandboxError::Exec(format!("keeping an unsaved workspace: {err}"))
    };
    let path = object_store::path::Path::from(key);
    let upload = bucket.put_multipart(&path).await.map_err(|e| failed(&e))?;
    let mut upload = WriteMultipart::new_with_chunk_size(upload, UPLOAD_PART);
    let (mut sent, mut stderr, mut exit) = (0u64, Vec::new(), None);
    let copied = async {
        while let Some(event) = events.next().await {
            match event? {
                ExecEvent::Stdout { data, encoding } => {
                    let data = super::swarm_sandbox::chunk(data, encoding);
                    upload.wait_for_capacity(4).await.map_err(|e| failed(&e))?;
                    upload.write(&data);
                    sent += data.len() as u64;
                }
                ExecEvent::Stderr { data, encoding } => super::swarm_sandbox::push_tail_capped(
                    &mut stderr,
                    &super::swarm_sandbox::chunk(data, encoding),
                    8192,
                    &mut 0u64,
                ),
                ExecEvent::Exit { exit_code, .. } => exit = exit_code,
            }
        }
        // 1: a file changed while it was read. The archive is whole.
        if !matches!(exit, Some(0 | 1)) || sent == 0 {
            return Err(failed(&format_args!(
                "tar exited {exit:?}: {}",
                String::from_utf8_lossy(&stderr).trim()
            )));
        }
        Ok(())
    }
    .await;
    if let Err(err) = copied {
        let _ = upload.abort().await;
        return Err(err);
    }
    upload.finish().await.map_err(|e| failed(&e))?;
    let stored = bucket.head(&path).await.map_err(|e| failed(&e))?.size;
    if stored != sent {
        return Err(failed(&format_args!("stored {stored} of {sent} bytes")));
    }
    Ok(sent)
}

/// The work-relative directory of a mount at `path`, or `None` for a
/// mount outside `/work`.
pub fn work_relative(path: &str) -> Option<String> {
    if path == WORK_MOUNT {
        return Some(String::new());
    }
    let rest = path.strip_prefix(WORK_MOUNT)?.strip_prefix('/')?;
    let clean = rest
        .split('/')
        .all(|part| !part.is_empty() && part != "." && part != "..");
    clean.then(|| rest.to_owned())
}

/// The live-copy location of mount `path` in a member's container: unique
/// per tenancy (a session binds one container once).
pub fn location(sandbox: &str, slot: i32, session: &str, path: &str) -> String {
    format!("swarm-sandbox:{sandbox}/{slot}/{session}:{path}")
}

/// What `daimyo-exec target` skips while scanning a mount with `filter`;
/// the filter itself still decides what is covered.
pub fn scan_skips(filter: &Filter) -> (Vec<String>, Vec<String>) {
    let mut paths: Vec<String> = filter.nested.clone();
    let names = match filter.exclusions {
        Exclusions::Workspace => {
            paths.extend(EXCLUDED_WORKSPACE_PATHS.iter().map(|p| (*p).to_owned()));
            EXCLUDED_WORKSPACE_DIRS
                .iter()
                .map(|n| (*n).to_owned())
                .collect()
        }
        Exclusions::None => Vec::new(),
    };
    (names, paths)
}

fn vfs_err(context: &str, err: impl std::fmt::Display) -> VfsError {
    VfsError::Io {
        context: context.to_owned(),
        source: std::io::Error::other(err.to_string()),
    }
}

fn sandbox_err(err: VfsError) -> SandboxError {
    SandboxError::Exec(format!("workspace: {err}"))
}

/// Runs `daimyo-exec target` requests in one container.
#[async_trait]
pub trait TargetRunner: Send + Sync {
    /// Runs `req` and returns its reply.
    async fn run(&self, req: TargetRequest) -> std::result::Result<TargetReply, String>;
}

/// One mount's directory in one container, as a `daimyo_vfs` target.
pub struct MemberTarget {
    runner: Arc<dyn TargetRunner>,
    root: String,
    location: String,
    /// File sizes of the last scan, by which `read` cuts its batches.
    sizes: Mutex<HashMap<String, u64>>,
}

impl MemberTarget {
    /// The directory `root` (work-relative) reached through `runner`.
    pub fn new(runner: Arc<dyn TargetRunner>, root: String, location: String) -> Self {
        Self {
            runner,
            root,
            location,
            sizes: Mutex::default(),
        }
    }

    /// Cuts `paths` into requests of bounded path and body bytes.
    fn batches(&self, paths: Vec<String>) -> Vec<Vec<String>> {
        let sizes = self.sizes.lock().unwrap_or_else(PoisonError::into_inner);
        let mut batches = Vec::new();
        let mut batch = Vec::new();
        let (mut named, mut body) = (0, 0);
        for path in paths {
            let name = serde_json::to_string(&path).map_or(path.len(), |json| json.len()) + 1;
            let size = sizes
                .get(&path)
                .map_or(0, |size| usize::try_from(*size).unwrap_or(usize::MAX));
            if !batch.is_empty()
                && (named + name > PATH_BATCH || size.saturating_add(body) > BODY_BATCH)
            {
                batches.push(std::mem::take(&mut batch));
                (named, body) = (0, 0);
            }
            named += name;
            body = size.saturating_add(body);
            batch.push(path);
        }
        if !batch.is_empty() {
            batches.push(batch);
        }
        batches
    }

    async fn call(&self, req: TargetRequest) -> daimyo_vfs::Result<TargetReply> {
        match self.runner.run(req).await {
            Ok(TargetReply::Failed { message }) => Err(vfs_err(&self.location, message)),
            Ok(reply) => Ok(reply),
            Err(message) => Err(vfs_err(&self.location, message)),
        }
    }
}

#[async_trait]
impl MaterializationTarget for MemberTarget {
    fn location(&self) -> &str {
        &self.location
    }

    async fn scan(&self, filter: &Filter) -> daimyo_vfs::Result<TargetTree> {
        let (skip_names, skip_paths) = scan_skips(filter);
        let reply = self
            .call(TargetRequest::Scan {
                root: self.root.clone(),
                skip_names,
                skip_paths,
            })
            .await?;
        let TargetReply::Tree { entries } = reply else {
            return Err(vfs_err(&self.location, "a scan answered no tree"));
        };
        *self.sizes.lock().unwrap_or_else(PoisonError::into_inner) =
            entries.iter().map(|e| (e.path.clone(), e.size)).collect();
        Ok(entries
            .into_iter()
            .filter(|e| filter.covers_file(&e.path))
            .map(|e| {
                let meta = FileMeta {
                    kind: if e.link.is_some() {
                        FileKind::Symlink
                    } else {
                        FileKind::File
                    },
                    size: e.size,
                    sha256: e.sha256,
                    executable: e.executable,
                    link: e.link,
                };
                (e.path, meta)
            })
            .collect())
    }

    async fn write(&self, tar: Vec<u8>) -> daimyo_vfs::Result<()> {
        let files = read_tar(tar.as_slice(), |_| true)?;
        let mut batch = Vec::new();
        let mut bytes = 0;
        for file in files {
            bytes += file.body.len();
            batch.push(Entry {
                path: file.path,
                executable: file.meta.executable,
                link: file.meta.link,
                content: file.body,
            });
            if bytes >= BODY_BATCH {
                self.call(TargetRequest::Put {
                    root: self.root.clone(),
                    entries: std::mem::take(&mut batch),
                })
                .await?;
                bytes = 0;
            }
        }
        if !batch.is_empty() {
            self.call(TargetRequest::Put {
                root: self.root.clone(),
                entries: batch,
            })
            .await?;
        }
        Ok(())
    }

    async fn remove(&self, paths: Vec<String>) -> daimyo_vfs::Result<()> {
        for paths in self.batches(paths) {
            self.call(TargetRequest::Remove {
                root: self.root.clone(),
                paths,
            })
            .await?;
        }
        Ok(())
    }

    async fn read(&self, paths: Vec<String>) -> daimyo_vfs::Result<Vec<u8>> {
        let mut tar = TarWriter::new();
        for paths in self.batches(paths) {
            let reply = self
                .call(TargetRequest::Pull {
                    root: self.root.clone(),
                    paths,
                })
                .await?;
            let TargetReply::Entries { entries } = reply else {
                return Err(vfs_err(&self.location, "a pull answered no entries"));
            };
            for entry in entries {
                let meta = match &entry.link {
                    Some(target) => FileMeta::symlink(target),
                    None => FileMeta::file(&entry.content, entry.executable),
                };
                tar.append(&TarFile {
                    path: entry.path,
                    meta,
                    body: entry.content,
                    mtime: 0,
                })?;
            }
        }
        tar.finish()
    }
}

pub(super) fn identity(slot: &Slot) -> Option<Marker> {
    slot.marker_binding.map(|binding| Marker {
        sandbox: slot.sandbox_id.clone(),
        slot: slot.slot,
        binding,
    })
}

fn marker_args(mode: &str, id: &Marker) -> [String; 3] {
    [
        mode.into(),
        marker::PATH.into(),
        serde_json::to_string(id).expect("slot identity is JSON"),
    ]
}

/// Prefix the helper itself, inside all stdin and timeout wrappers.
pub(super) fn checked(mut argv: Vec<String>, expected: Option<&Marker>) -> Vec<String> {
    if let Some(id) = expected {
        if argv[0] == "tar" {
            argv[0] = "archive".into();
            argv.insert(0, EXEC_BIN.into());
        }
        debug_assert_eq!(argv[0], EXEC_BIN);
        argv.splice(1..1, marker_args("check-slot", id));
    }
    argv
}

/// `daimyo-exec target` in one member container, over `pods/exec`, under
/// Landlock with the work directory alone writable.
pub(super) struct ExecRunner {
    pub(super) service: SandboxService,
    pub(super) pod: SandboxRow,
    pub(super) slot: i32,
    pub(super) expected: Option<Marker>,
}

#[async_trait]
impl TargetRunner for ExecRunner {
    async fn run(&self, req: TargetRequest) -> std::result::Result<TargetReply, String> {
        let input = serde_json::to_vec(&req).map_err(|e| e.to_string())?;
        let mut argv = vec![EXEC_BIN.to_owned(), "target".to_owned()];
        argv.extend(["--work".to_owned(), WORK_DIR.to_owned()]);
        let argv = crate::exec::bounded_argv(checked(argv, self.expected.as_ref()), TARGET_TIMEOUT);
        let (argv, input) = super::swarm_sandbox::inline_stdin_argv(argv, input);
        let stdout = self
            .service
            .exec_plain(
                &self.pod,
                self.slot,
                argv,
                input,
                TARGET_TIMEOUT,
                TARGET_REPLY_CAP,
            )
            .await
            .map_err(|e| e.to_string())?;
        serde_json::from_slice(&stdout).map_err(|e| format!("daimyo-exec target answered {e}"))
    }
}

impl SandboxService {
    /// Only this server-only invocation can confirm a loss. Exit codes
    /// and output from member commands are not trustworthy.
    pub(super) async fn intact(&self, pod: &SandboxRow, slot: &Slot) -> Result<bool> {
        let Some(expected) = identity(slot) else {
            return Ok(true);
        };
        let cmd = checked(vec![EXEC_BIN.into()], Some(&expected));
        let (exit, out, err) = self
            .exec_output(pod, slot.slot, cmd, vec![], Duration::from_secs(15), 256)
            .await?;
        match exit {
            Some(0) if out == b"present\n" => Ok(true),
            Some(marker::LOST) if err.is_empty() => Ok(false),
            _ => Err(SandboxError::Exec(format!(
                "slot check exited {exit:?}: {}",
                String::from_utf8_lossy(&err)
            ))),
        }
    }

    async fn install_identity(&self, pod: &SandboxRow, slot: &mut Slot) -> Result<()> {
        slot.marker_binding = Some(slot.generation);
        let mut cmd = vec![EXEC_BIN.into()];
        cmd.extend(marker_args(
            "mark-slot",
            &identity(slot).expect("binding just set"),
        ));
        let (exit, _, err) = self
            .exec_output(pod, slot.slot, cmd, vec![], Duration::from_secs(15), 256)
            .await?;
        match exit {
            Some(0) => Ok(()),
            // A pod keeps the binary it started with. Any release answers an
            // unknown command with its usage, whose text changes between releases.
            Some(daimyo_exec::EXIT_SETUP) if err.starts_with(b"daimyo-exec: usage:") => {
                slot.marker_binding = None;
                Ok(())
            }
            _ => Err(SandboxError::Exec(format!(
                "slot marker write exited {exit:?}: {}",
                String::from_utf8_lossy(&err)
            ))),
        }
    }

    /// The slot row, report, jobs and live writer epochs change together.
    pub(super) async fn invalidate(&self, org: &OrgName, slot: &Slot) -> Result<Option<Slot>> {
        let mut tx = self.store.org_tx(org).await?;
        let Some(lost) = slots::lose_workspace(&mut tx, slot).await? else {
            return Ok(None);
        };
        let session = slot.session_id.as_deref().expect("lost slot has holder");
        vfs::lock_table(&mut tx, org.as_str(), session).await?;
        for row in vfs::mounts(&mut tx, org.as_str(), session).await? {
            let here = location(&slot.sandbox_id, slot.slot, session, &row.path);
            if live_here(&row, &here) {
                vfs::release_live(
                    &mut tx,
                    org.as_str(),
                    session,
                    &row.path,
                    &here,
                    row.live_epoch.unwrap_or_default(),
                )
                .await?;
            }
        }
        daimyo_store::session_jobs::lose_remote_commands(&mut tx, session).await?;
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        Ok(Some(lost))
    }

    /// Runs `argv` in the slot's container with `stdin` and no hidden
    /// variables; its stdout (failing on a nonzero exit or on more than
    /// `cap` bytes).
    pub(super) async fn exec_plain(
        &self,
        pod: &SandboxRow,
        slot: i32,
        argv: Vec<String>,
        stdin: Vec<u8>,
        timeout: Duration,
        cap: usize,
    ) -> Result<Vec<u8>> {
        let (exit, stdout, stderr) = self
            .exec_output(pod, slot, argv, stdin, timeout, cap)
            .await?;
        if exit != Some(0) {
            return Err(SandboxError::Exec(format!(
                "daimyo-exec exited {exit:?}: {}",
                String::from_utf8_lossy(&stderr).trim()
            )));
        }
        Ok(stdout)
    }

    async fn exec_output(
        &self,
        pod: &SandboxRow,
        slot: i32,
        argv: Vec<String>,
        stdin: Vec<u8>,
        timeout: Duration,
        cap: usize,
    ) -> Result<(Option<i32>, Vec<u8>, Vec<u8>)> {
        let org = OrgName::new(&pod.org_id).map_err(|source| {
            daimyo_store::StoreError::invalid_id("org", pod.org_id.clone(), source)
        })?;
        let pods = self.pods(&org);
        let container = manifest::slot_container(u32::try_from(slot).unwrap_or(0));
        let req = ExecRequest {
            command: argv,
            cwd: None,
            env: Vec::new(),
            timeout_seconds: Some(timeout.as_secs()),
            git_fence: None,
        };
        let target = Target {
            pods: &pods,
            sandbox: &pod.id,
            pod: pod.pod.as_deref().unwrap_or(""),
            container: &container,
        };
        let mut events = if stdin.is_empty() {
            crate::exec::exec(target, &req, &[], None, timeout).await?
        } else {
            crate::exec::exec_framed(target, &req, &[], stdin.into(), timeout).await?
        };
        let (mut stdout, mut stderr, mut exit) = (Vec::new(), Vec::new(), None);
        let mut dropped = 0u64;
        while let Some(event) = events.next().await {
            match event? {
                ExecEvent::Stdout { data, encoding } => {
                    super::swarm_sandbox::push_tail_capped(
                        &mut stdout,
                        &super::swarm_sandbox::chunk(data, encoding),
                        cap,
                        &mut dropped,
                    );
                }
                ExecEvent::Stderr { data, encoding } => {
                    let mut ignored = 0u64;
                    super::swarm_sandbox::push_tail_capped(
                        &mut stderr,
                        &super::swarm_sandbox::chunk(data, encoding),
                        8192,
                        &mut ignored,
                    );
                }
                ExecEvent::Exit { exit_code, .. } => exit = exit_code,
            }
        }
        if dropped > 0 {
            return Err(SandboxError::Exec(format!(
                "daimyo-exec answered over {cap} bytes"
            )));
        }
        Ok((exit, stdout, stderr))
    }

    /// The org's workspace backend, or `None` when the server keeps no
    /// workspace storage.
    async fn workspace_backend(&self, org: &OrgName) -> Result<Option<Arc<dyn WorkspaceBackend>>> {
        Ok(self
            .workspace_bucket(org)
            .await?
            .map(|bucket| Arc::new(JournalBackend::new(bucket, DEFAULT_PREFIX)) as _))
    }

    /// The bucket that keeps the org's workspaces, if there is one.
    async fn workspace_bucket(&self, org: &OrgName) -> Result<Option<Arc<dyn ObjectStore>>> {
        if let Some(bucket) = &self.workspace_bucket {
            return Ok(Some(bucket.clone()));
        }
        let Some(stores) = &self.workspace_stores else {
            return Ok(None);
        };
        let mut conn = self.store.engine_conn().await?;
        let Some(bucket) = daimyo_store::orgs::get(&mut conn, org.as_str())
            .await?
            .and_then(|row| {
                row.spec
                    .get("storage")
                    .and_then(|s| s.get("bucket"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
            })
            .filter(|b| !b.trim().is_empty())
        else {
            return Ok(None);
        };
        let bucket = stores.for_bucket(&bucket).map_err(|err| {
            SandboxError::Exec(format!("workspace: opening the org bucket: {err}"))
        })?;
        Ok(Some(bucket))
    }

    /// Keeps the work directory of a slot whose save keeps failing as one
    /// archive in the org's bucket, then gives up its live mounts, whose
    /// version stays the last one saved. `tar` writes straight to the bucket:
    /// nothing is hashed, held in memory or sent to the container, so this
    /// works where the ordinary save cannot.
    pub(super) async fn rescue(
        &self,
        org: &OrgName,
        pod: &SandboxRow,
        slot: &Slot,
        reason: &str,
    ) -> Result<()> {
        let bucket = self
            .workspace_bucket(org)
            .await?
            .ok_or_else(|| SandboxError::Invalid {
                detail: "cannot keep an unsaved workspace without workspace storage".to_owned(),
            })?;
        let session = slot.session_id.as_deref().unwrap_or("");
        let id = ulid::Ulid::generate().to_string();
        let key = format!("{RESCUE_PREFIX}{session}/{id}.tar.gz");
        let pods = self.pods(org);
        let container = manifest::slot_container(u32::try_from(slot.slot).unwrap_or(0));
        let target = Target {
            pods: &pods,
            sandbox: &pod.id,
            pod: pod.pod.as_deref().unwrap_or(""),
            container: &container,
        };
        let req = ExecRequest {
            command: crate::exec::bounded_argv(
                checked(rescue_argv(), identity(slot).as_ref()),
                RESCUE_TIMEOUT,
            ),
            cwd: None,
            env: Vec::new(),
            timeout_seconds: Some(RESCUE_TIMEOUT.as_secs()),
            git_fence: None,
        };
        let events = crate::exec::exec(target, &req, &[], None, RESCUE_TIMEOUT).await?;
        let bytes = store_archive(bucket.as_ref(), &key, events).await?;

        let rows = session_mounts(&self.store, org, session).await?;
        let mut tx = self.store.org_tx(org).await?;
        slots::record_rescue(
            &mut tx,
            org.as_str(),
            &slot.swarm_id,
            &slots::Rescue {
                id,
                session_id: session.to_owned(),
                alias: slot.alias.clone(),
                sandbox_id: pod.id.clone(),
                object_key: key.clone(),
                bytes: i64::try_from(bytes).unwrap_or(i64::MAX),
                reason: reason.to_owned(),
            },
        )
        .await?;
        for row in &rows {
            let here = location(&pod.id, slot.slot, session, &row.path);
            if live_here(row, &here) {
                let epoch = row.live_epoch.unwrap_or_default();
                vfs::release_live(&mut tx, org.as_str(), session, &row.path, &here, epoch).await?;
            }
        }
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        tracing::error!(
            %org, swarm = %slot.swarm_id, %session, sandbox = %pod.id, slot = slot.slot,
            %key, bytes, %reason,
            "a member workspace could not be saved; its files are kept as an archive"
        );
        Ok(())
    }

    fn target_of(
        &self,
        pod: &SandboxRow,
        slot: &Slot,
        session: &str,
        mount: &MountRow,
        root: String,
    ) -> MemberTarget {
        MemberTarget::new(
            Arc::new(ExecRunner {
                service: self.clone(),
                pod: pod.clone(),
                slot: slot.slot,
                expected: identity(slot),
            }),
            root,
            location(&pod.id, slot.slot, session, &mount.path),
        )
    }

    /// Materializes the member's mounts under `/work` into its container:
    /// read-only ones at their version, writable ones as their live copy.
    pub(super) async fn prepare_mounts(
        &self,
        org: &OrgName,
        session: &str,
        pod: &SandboxRow,
        slot: &Slot,
        probe: bool,
    ) -> Result<Slot> {
        let mut current = slot.clone();
        let mut lost = false;
        if probe && !self.intact(pod, slot).await? {
            match self.invalidate(org, slot).await? {
                Some(invalidated) => {
                    current = invalidated;
                    lost = true;
                }
                // Another call recorded this loss first. Continue with its row.
                None => {
                    let mut tx = self.store.org_tx(org).await?;
                    current = slots::held_by(&mut tx, &slot.swarm_id, session)
                        .await?
                        .filter(|s| s.sandbox_id == slot.sandbox_id && s.slot == slot.slot)
                        .ok_or_else(|| SandboxError::Exec("workspace binding changed".into()))?;
                }
            }
        }
        let result = self.restore_mounts(org, session, pod, current).await;
        if lost {
            let outcome = match &result {
                Ok((_, true)) => "restored",
                Ok(_) => "no_version",
                Err(_) => "failed",
            };
            log_loss(slot, outcome);
        }
        result.map(|(current, _)| current)
    }

    async fn restore_mounts(
        &self,
        org: &OrgName,
        session: &str,
        pod: &SandboxRow,
        mut slot: Slot,
    ) -> Result<(Slot, bool)> {
        if slot.prepared
            && ((self.workspace_stores.is_none() && self.workspace_bucket.is_none())
                || session_mounts(&self.store, org, session)
                    .await?
                    .iter()
                    .any(|r| r.path == WORK_MOUNT))
        {
            return Ok((slot, false));
        }
        let guard = workspace_guard(&self.store, session).await?;
        let result = tokio::select! {
            biased;
            ()=guard.lost()=>Err(SandboxError::Exec("workspace preparation lock lost".into())),
            result=async {
                let mut tx=self.store.org_tx(org).await?;
                slot=slots::held_by(&mut tx,&slot.swarm_id,session).await?.filter(|s|s.sandbox_id==pod.id && s.generation==slot.generation && s.slot==slot.slot && s.state==slots::SlotState::Bound).ok_or_else(||SandboxError::Exec("workspace binding changed".into()))?;
                drop(tx);
                let backend=self.workspace_backend(org).await?;
                if !slot.prepared { self.install_identity(pod,&mut slot).await?; }
                let (mounts,restored)=restore_plan(&self.store,org,session,&slot,backend.as_deref(),&|row,rel|self.target_of(pod,&slot,session,row,rel)).await?;
                if !slot.prepared {
                    if !self.intact(pod,&slot).await?{return Err(SandboxError::Exec("slot emptied during restore".into()))}
                    publish(&self.store,org,&slot,restored).await?;
                    slot.prepared=true;
                    tracing::info!(%org,swarm=%slot.swarm_id,%session,sandbox=%pod.id,slot=slot.slot,mounts,marker=slot.marker_binding.is_some(),"materialized a member's workspace in its container");
                }
                Ok((slot,restored))
            }=>result,
        };
        guard.release().await?;
        result
    }

    /// Snapshots and commits every writable mount whose live copy is still
    /// this container (a sync point), and with `release` gives the live
    /// copies up. Returns how many mounts got a new version.
    pub(super) async fn sync_mounts(
        &self,
        org: &OrgName,
        session: &str,
        pod: &SandboxRow,
        slot: &Slot,
        release: bool,
    ) -> Result<usize> {
        let rows = session_mounts(&self.store, org, session).await?;
        let here = |row: &MountRow| location(&pod.id, slot.slot, session, &row.path);
        if !rows.iter().any(|row| live_here(row, &here(row))) {
            return Ok(0);
        }
        let backend = self
            .workspace_backend(org)
            .await?
            .ok_or_else(|| SandboxError::Invalid {
                detail: "cannot sync live workspace mounts without workspace storage".to_owned(),
            })?;
        commit_live(
            &self.store,
            org,
            session,
            &rows,
            backend.as_ref(),
            &|row, rel| self.target_of(pod, slot, session, row, rel),
            release,
        )
        .await
    }
}

/// A session's mount rows.
async fn session_mounts(store: &Store, org: &OrgName, session: &str) -> Result<Vec<MountRow>> {
    let mut tx = store.org_tx(org).await?;
    Ok(vfs::mounts(&mut tx, org.as_str(), session).await?)
}

/// Whether a mount is materialized in a member container: under `/work` and not
/// local-only (scratch and caches stay wherever they are).
fn materialized(row: &MountRow) -> bool {
    !matches!(row.source_kind.as_str(), "scratch" | "cache") && work_relative(&row.path).is_some()
}

/// Whether `location` holds a writable mount's live copy.
fn live_here(row: &MountRow, location: &str) -> bool {
    row.mode == "rw" && row.live_epoch.is_some() && row.live_at.as_deref() == Some(location)
}

/// The target of one mount at its work-relative directory.
type TargetOf<'a> = dyn Fn(&MountRow, String) -> MemberTarget + Send + Sync + 'a;

/// Serialize the destructive restore with other preparers and the reset
/// worker across replicas. No SQL transaction spans target or bucket I/O.
#[cfg(test)]
async fn prepare_workspace(
    store: &Store,
    org: &OrgName,
    session: &str,
    slot: &Slot,
    backend: Option<&dyn WorkspaceBackend>,
    target_of: &TargetOf<'_>,
) -> Result<usize> {
    let guard = workspace_guard(store, session).await?;
    let result = tokio::select! {
        biased;
        () = guard.lost() => Err(SandboxError::Exec("workspace preparation lock lost".into())),
        result = materialize(store, org, session, slot, backend, target_of) => result,
    };
    guard.release().await?;
    result
}

pub(super) async fn workspace_guard(
    store: &Store,
    session: &str,
) -> Result<daimyo_store::AdvisoryLockGuard> {
    store
        .try_advisory_lock(daimyo_store::LockKey::member_workspace(session))
        .await?
        .ok_or_else(|| {
            super::swarm_sandbox::retry(
                daimyo_types::problem::ProblemKind::Conflict,
                "workspace preparation in progress",
                1,
            )
        })
}

/// The authorized binding grants exactly this private session source.
/// Parent filters automatically exclude explicitly mounted subtrees.
fn workspace_row(org: &OrgName, session: &str, rows: &[MountRow]) -> Result<MountRow> {
    let mut table = table_from_rows(session, rows).map_err(sandbox_err)?;
    let mount = table
        .mount(
            MountSpec {
                path: WORK_MOUNT.into(),
                source: MountSource::Workspace,
                mode: MountMode::Rw,
                version: None,
                exclusions: Exclusions::Workspace,
            },
            &[MountCeiling {
                path: WORK_MOUNT.into(),
                source: "workspace:session".into(),
                mode: MountMode::Rw,
            }],
        )
        .map_err(sandbox_err)?;
    Ok(mount_row(org.as_str(), mount))
}

pub(super) fn log_loss(slot: &Slot, restore: &str) {
    tracing::warn!(org=%slot.org_id,swarm=%slot.swarm_id,session=slot.session_id.as_deref().unwrap_or_default(),sandbox=%slot.sandbox_id,slot=slot.slot,restore,"swarm slot files lost");
}

#[cfg(test)]
async fn materialize(
    store: &Store,
    org: &OrgName,
    session: &str,
    slot: &Slot,
    backend: Option<&dyn WorkspaceBackend>,
    target_of: &TargetOf<'_>,
) -> Result<usize> {
    let (mounts, restored) = restore_plan(store, org, session, slot, backend, target_of).await?;
    if !slot.prepared && mounts > 0 || (!slot.prepared && backend.is_none()) {
        publish(store, org, slot, restored).await?;
    }
    Ok(mounts)
}

async fn restore_plan(
    store: &Store,
    org: &OrgName,
    session: &str,
    slot: &Slot,
    backend: Option<&dyn WorkspaceBackend>,
    target_of: &TargetOf<'_>,
) -> Result<(usize, bool)> {
    let mut tx = store.org_tx(org).await?;
    let prepared = slots::lock_preparation(&mut tx, slot, session)
        .await?
        .ok_or_else(|| SandboxError::Exec("workspace binding changed".into()))?;
    vfs::lock_table(&mut tx, org.as_str(), session).await?;
    let mut rows = vfs::mounts(&mut tx, org.as_str(), session).await?;
    let seed = backend.is_some() && !rows.iter().any(|r| r.path == WORK_MOUNT);
    if prepared && !seed {
        return Ok((0, false));
    }
    if seed {
        let root = workspace_row(org, session, &rows)?;
        let root = vfs::insert_mount(&mut tx, &root)
            .await?
            .map_err(|reason| SandboxError::Exec(format!("workspace mount refused: {reason:?}")))?;
        rows.insert(0, root);
    }
    let table = table_from_rows(session, &rows).map_err(sandbox_err)?;
    let mut plan = Vec::new();
    for row in rows
        .iter()
        .filter(|row| materialized(row) && (!prepared || row.path == WORK_MOUNT))
    {
        let backend = backend.ok_or_else(|| SandboxError::Invalid {
            detail: "session mounts require workspace storage".into(),
        })?;
        let target = target_of(row, work_relative(&row.path).unwrap_or_default());
        if row.mode == "rw" {
            let claim =
                vfs::claim_live(&mut tx, org.as_str(), session, &row.path, target.location())
                    .await?;
            if !matches!(claim, Decided::Applied(_)) {
                return Err(SandboxError::Exec(format!(
                    "cannot claim {}: {claim:?}",
                    row.path
                )));
            }
        }
        if !prepared {
            plan.push((
                backend,
                target,
                row.version.as_deref().and_then(VersionId::parse),
                table.filter(&row.path).map_err(sandbox_err)?,
            ));
        }
    }
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    for (backend, target, version, filter) in &plan {
        backend
            .sync(target, version.as_ref(), filter)
            .await
            .map_err(sandbox_err)?;
    }
    Ok((
        plan.len(),
        plan.iter().any(|(_, _, version, _)| version.is_some()),
    ))
}

async fn publish(store: &Store, org: &OrgName, slot: &Slot, restored: bool) -> Result<()> {
    let mut tx = store.org_tx(org).await?;
    if !slots::prepared_workspace(&mut tx, slot, restored).await? {
        return Err(SandboxError::Exec(
            "workspace binding changed during restore".into(),
        ));
    }
    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    Ok(())
}

/// Snapshots and commits, fenced by its epoch, every writable mount of
/// `rows` whose live copy is its target; with `release`, gives the live
/// copies up. Returns how many got a new version.
async fn commit_live(
    store: &Store,
    org: &OrgName,
    session: &str,
    rows: &[MountRow],
    backend: &dyn WorkspaceBackend,
    target_of: &TargetOf<'_>,
    release: bool,
) -> Result<usize> {
    let table = table_from_rows(session, rows).map_err(sandbox_err)?;
    let mut changed = 0;
    for row in rows.iter().filter(|row| materialized(row)) {
        let rel = work_relative(&row.path).unwrap_or_default();
        let target = target_of(row, rel);
        if !live_here(row, target.location()) {
            continue;
        }
        let epoch = row.live_epoch.unwrap_or_default();
        let filter = table.filter(&row.path).map_err(sandbox_err)?;
        let base = row.version.as_deref().and_then(VersionId::parse);
        let snapshot = backend
            .snapshot(base.as_ref(), &target, &filter)
            .await
            .map_err(sandbox_err)?;
        let record = if !snapshot.diff.is_empty() && Some(&snapshot.version) != base.as_ref() {
            Some(
                backend
                    .record(&snapshot.version)
                    .await
                    .map_err(sandbox_err)?,
            )
        } else {
            None
        };
        let mut tx = store.org_tx(org).await?;
        if let Some(record) = record {
            vfs::record_version(
                &mut tx,
                &new_version(
                    org.as_str(),
                    &snapshot.version,
                    &record,
                    backend.profile().name,
                    session,
                ),
            )
            .await?;
            let committed = vfs::commit_version(
                &mut tx,
                org.as_str(),
                session,
                &row.path,
                target.location(),
                epoch,
                row.version.as_deref(),
                snapshot.version.as_str(),
            )
            .await?;
            if !matches!(committed, Decided::Applied(_)) {
                return Err(SandboxError::Exec(format!(
                    "mount {} was not committed: {committed:?}",
                    row.path
                )));
            }
            changed += 1;
        }
        if release {
            vfs::release_live(
                &mut tx,
                org.as_str(),
                session,
                &row.path,
                target.location(),
                epoch,
            )
            .await?;
        }
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
    }
    Ok(changed)
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use daimyo_vfs::LocalDir;

    use super::*;

    #[test]
    fn only_mounts_under_work_are_materialized() {
        assert_eq!(work_relative("/work").as_deref(), Some(""));
        assert_eq!(work_relative("/work/app").as_deref(), Some("app"));
        assert_eq!(work_relative("/work/a/b").as_deref(), Some("a/b"));
        for outside in [
            "/tmp",
            "/workspace",
            "/work/",
            "/work/../etc",
            "/work//a",
            "work/a",
        ] {
            assert_eq!(work_relative(outside), None, "{outside}");
        }
    }

    #[test]
    fn a_scan_skips_what_the_filter_excludes() {
        let filter = Filter {
            exclusions: Exclusions::Workspace,
            nested: vec!["vendor/cache".to_owned()],
        };
        let (names, paths) = scan_skips(&filter);
        assert!(names.iter().any(|n| n == "target"));
        assert!(names.iter().any(|n| n == "node_modules"));
        assert!(paths.contains(&"vendor/cache".to_owned()));
        let (names, paths) = scan_skips(&Filter::new(Exclusions::None));
        assert!(names.is_empty() && paths.is_empty());
    }

    /// A runner serving target requests from memory, as `daimyo-exec
    /// target` would from a directory.
    #[derive(Default)]
    struct Memory {
        files: Mutex<BTreeMap<String, Entry>>,
    }

    #[async_trait]
    impl TargetRunner for Memory {
        async fn run(&self, req: TargetRequest) -> std::result::Result<TargetReply, String> {
            let mut files = self.files.lock().unwrap();
            Ok(match req {
                TargetRequest::Scan {
                    skip_names,
                    skip_paths,
                    ..
                } => TargetReply::Tree {
                    entries: files
                        .values()
                        .filter(|e| {
                            let dirs: Vec<&str> = e.path.split('/').collect();
                            !dirs[..dirs.len() - 1]
                                .iter()
                                .any(|d| skip_names.iter().any(|n| n == d))
                                && !skip_paths
                                    .iter()
                                    .any(|p| e.path.starts_with(&format!("{p}/")))
                        })
                        .map(|e| {
                            let meta = match &e.link {
                                Some(t) => FileMeta::symlink(t),
                                None => FileMeta::file(&e.content, e.executable),
                            };
                            daimyo_exec::proto::EntryMeta {
                                path: e.path.clone(),
                                size: meta.size,
                                sha256: meta.sha256,
                                executable: meta.executable,
                                link: meta.link,
                            }
                        })
                        .collect(),
                },
                TargetRequest::Put { entries, .. } => {
                    for e in entries {
                        files.insert(e.path.clone(), e);
                    }
                    TargetReply::Done
                }
                TargetRequest::Remove { paths, .. } => {
                    for p in paths {
                        files.remove(&p);
                    }
                    TargetReply::Done
                }
                TargetRequest::Pull { paths, .. } => TargetReply::Entries {
                    entries: paths.iter().filter_map(|p| files.get(p).cloned()).collect(),
                },
            })
        }
    }

    /// The member target and a local directory agree on what a sync writes
    /// and what a snapshot reads, through a real journal backend.
    #[tokio::test]
    async fn a_member_target_round_trips_a_version_like_a_local_directory() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let backend = JournalBackend::new(store, "ws/");
        let dir = tempfile::tempdir().unwrap();
        let local = LocalDir::new(dir.path().join("src"), "local").unwrap();
        std::fs::create_dir_all(dir.path().join("src/app/target/debug")).unwrap();
        std::fs::write(dir.path().join("src/app/main.rs"), "fn main() {}\n").unwrap();
        std::fs::write(dir.path().join("src/app/target/debug/out"), "built").unwrap();
        std::fs::write(dir.path().join("src/run.sh"), "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(
            dir.path().join("src/run.sh"),
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        std::os::unix::fs::symlink("app/main.rs", dir.path().join("src/latest")).unwrap();
        let filter = Filter::new(Exclusions::Workspace);
        let v1 = backend
            .snapshot(None, &local, &filter)
            .await
            .unwrap()
            .version;

        let memory = Arc::new(Memory::default());
        let member = MemberTarget::new(memory.clone(), "app".into(), "swarm-sandbox:x".into());
        let report = backend.sync(&member, Some(&v1), &filter).await.unwrap();
        assert_eq!(report.written.len(), 3, "{report:?}");
        let files = memory.files.lock().unwrap().clone();
        assert_eq!(
            files.keys().collect::<Vec<_>>(),
            ["app/main.rs", "latest", "run.sh"]
        );
        assert!(files["run.sh"].executable);
        assert_eq!(files["latest"].link.as_deref(), Some("app/main.rs"));
        assert!(!files.contains_key("app/target/debug/out"), "excluded");

        // Unchanged, a snapshot of the member copy is the same version.
        let same = backend.snapshot(Some(&v1), &member, &filter).await.unwrap();
        assert_eq!(same.version, v1);
        // A change there becomes a new version a local sync reproduces;
        // build outputs in the container stay out of it.
        member
            .write({
                let mut tar = TarWriter::new();
                tar.append(&TarFile {
                    path: "app/lib.rs".into(),
                    meta: FileMeta::file(b"pub fn f() {}\n", false),
                    body: b"pub fn f() {}\n".to_vec(),
                    mtime: 0,
                })
                .unwrap();
                tar.append(&TarFile {
                    path: "app/target/x".into(),
                    meta: FileMeta::file(b"junk", false),
                    body: b"junk".to_vec(),
                    mtime: 0,
                })
                .unwrap();
                tar.finish().unwrap()
            })
            .await
            .unwrap();
        member.remove(vec!["run.sh".into()]).await.unwrap();
        let v2 = backend
            .snapshot(Some(&v1), &member, &filter)
            .await
            .unwrap()
            .version;
        assert_ne!(v2, v1);
        backend.sync(&local, Some(&v2), &filter).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("src/app/lib.rs")).unwrap(),
            "pub fn f() {}\n"
        );
        assert!(!dir.path().join("src/run.sh").exists());
        assert!(!dir.path().join("src/app/target/x").exists());
        assert!(
            dir.path().join("src/app/target/debug/out").exists(),
            "untouched"
        );
    }

    /// A store on a fresh database with the migrations applied.
    async fn store() -> Store {
        let base = std::env::var("DAIMYO_TEST_DATABASE_URL")
            .expect("DAIMYO_TEST_DATABASE_URL must point to the dev Postgres");
        let owner = daimyo_store::create_test_database(&base).await.unwrap();
        Store::migrate(&owner).await.unwrap();
        let database = owner.rsplit('/').next().unwrap().to_owned();
        let (scheme, rest) = base.split_once("://").unwrap();
        let (creds, tail) = rest.split_once('@').unwrap();
        let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
        let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
        Store::connect(
            &format!("{scheme}://daimyo_api:{password}@{hostport}/{database}"),
            &owner,
        )
        .await
        .unwrap()
    }

    pub(in crate::service) async fn member_store() -> (Store, OrgName) {
        let store = store().await;
        let org = OrgName::new("acme").unwrap();
        let mut tx = store.engine_tx().await.unwrap();
        daimyo_store::orgs::upsert(&mut tx, "acme", &serde_json::json!({}), 1)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, \
             state, idle_ttl_s, max_lifetime_s, expires_at) VALUES ('s1', 'acme', 'p', 'a', \
             'r1', 'turn', 'user:test', 'hot', 60, 600, now() + interval '1 hour')",
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();

        let mut conn = store.engine_conn().await.unwrap();
        sqlx::query(
            "INSERT INTO swarms(id,org_id,project,owner,state,ttl_s,expires_at)
            VALUES('sw','acme','p','user:test','open',3600,now()+interval '1 hour')",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        (store, org)
    }

    pub(in crate::service) async fn bind(store: &Store, id: &str) -> Slot {
        let mut tx = store.engine_tx().await.unwrap();
        sqlx::query("INSERT INTO sandboxes(id,org_id,class,owner_kind,owner,state,image,expires_at,labels,pod)
            VALUES($1,'acme','vm','principal','user:test','ready','image',now()+interval '1 hour','{}',$1)")
            .bind(id).execute(&mut *tx).await.unwrap();
        slots::set_pod(&mut tx, "sw", "acme", id, 1, 900)
            .await
            .unwrap();
        let slots::Bind::Bound(slot) = slots::bind(&mut tx, "sw", id, "s1", "builder")
            .await
            .unwrap()
        else {
            panic!("no slot")
        };
        tx.commit().await.unwrap();
        slot
    }

    #[tokio::test]
    async fn member_workspace_survives_eviction_and_fences_the_lost_container() {
        let (store, org) = member_store().await;
        let backend = JournalBackend::new(Arc::new(object_store::memory::InMemory::new()), "ws/");
        let a = bind(&store, "pod-a").await;
        let disk = Arc::new(Memory::default());
        let at_a = |row: &MountRow, rel: String| {
            MemberTarget::new(disk.clone(), rel, location("pod-a", 0, "s1", &row.path))
        };
        // A stale first caller must serialize with a competing preparer.
        let guard = workspace_guard(&store, "s1").await.unwrap();
        assert!(
            prepare_workspace(&store, &org, "s1", &a, Some(&backend), &at_a)
                .await
                .is_err()
        );
        guard.release().await.unwrap();
        assert_eq!(
            prepare_workspace(&store, &org, "s1", &a, Some(&backend), &at_a)
                .await
                .unwrap(),
            1
        );
        let first = session_mounts(&store, &org, "s1").await.unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].source_kind, "workspace");
        assert_eq!(first[0].path, "/work");
        assert_eq!(first[0].mode, "rw");
        let files = [
            ".git/HEAD",
            ".git/index",
            "src/dirty.rs",
            "untracked",
            "target/debug/app",
            "ui/node_modules/lib/index.js",
            ".daimyo/harness/tmp/file",
        ];
        for path in files {
            disk.files.lock().unwrap().insert(
                path.into(),
                Entry {
                    path: path.into(),
                    content: path.as_bytes().to_vec(),
                    executable: false,
                    link: None,
                },
            );
        }
        // Replaying the stale unprepared binding must not wipe edits or claim again.
        assert_eq!(
            materialize(&store, &org, "s1", &a, Some(&backend), &at_a)
                .await
                .unwrap(),
            0
        );
        assert_eq!(session_mounts(&store, &org, "s1").await.unwrap(), first);
        assert_eq!(
            commit_live(&store, &org, "s1", &first, &backend, &at_a, false)
                .await
                .unwrap(),
            1
        );
        let saved = session_mounts(&store, &org, "s1").await.unwrap();
        assert!(saved[0].version.is_some());
        assert_eq!(
            commit_live(&store, &org, "s1", &saved, &backend, &at_a, false)
                .await
                .unwrap(),
            0
        );
        disk.files
            .lock()
            .unwrap()
            .get_mut("untracked")
            .unwrap()
            .content = b"late".to_vec();
        // Replace without a release or a last sync.
        let b = bind(&store, "pod-b").await;
        assert!(
            session_mounts(&store, &org, "s1").await.unwrap()[0]
                .live_epoch
                .is_none()
        );
        let replacement = Arc::new(Memory::default());
        let at_b = |row: &MountRow, rel: String| {
            MemberTarget::new(
                replacement.clone(),
                rel,
                location("pod-b", 0, "s1", &row.path),
            )
        };
        prepare_workspace(&store, &org, "s1", &b, Some(&backend), &at_b)
            .await
            .unwrap();
        let restored = session_mounts(&store, &org, "s1").await.unwrap();
        assert!(restored[0].live_epoch > saved[0].live_epoch);
        assert_eq!(restored[0].version, saved[0].version);
        {
            let got = replacement.files.lock().unwrap();
            assert_eq!(got.len(), 4);
            for path in &files[..4] {
                assert_eq!(got[*path].content, path.as_bytes());
            }
        }
        assert!(
            commit_live(&store, &org, "s1", &saved, &backend, &at_a, false)
                .await
                .is_err()
        );
        assert!(
            materialize(&store, &org, "s1", &a, Some(&backend), &at_a)
                .await
                .is_err()
        );
        assert_eq!(session_mounts(&store, &org, "s1").await.unwrap(), restored);
        commit_live(&store, &org, "s1", &restored, &backend, &at_b, true)
            .await
            .unwrap();
        assert!(
            session_mounts(&store, &org, "s1").await.unwrap()[0]
                .live_epoch
                .is_none()
        );
    }

    #[tokio::test]
    async fn idle_bound_member_can_repin_but_only_a_released_workspace_can_rewind() {
        use daimyo_store::execution::{boundary, upgrade_boundary};
        let (store, org) = member_store().await;
        let backend = JournalBackend::new(Arc::new(object_store::memory::InMemory::new()), "ws/");
        let slot = bind(&store, "pod").await;
        let disk = Arc::new(Memory::default());
        let target = |row: &MountRow, rel: String| {
            MemberTarget::new(disk.clone(), rel, location("pod", 0, "s1", &row.path))
        };
        prepare_workspace(&store, &org, "s1", &slot, Some(&backend), &target)
            .await
            .unwrap();
        let mut tx = store.engine_tx().await.unwrap();
        sqlx::query(
            "INSERT INTO machine_instances (id, org_id, project, host_kind, host_id, def,
            def_hash, snapshot, state, ceiling, principal)
            VALUES ('m','acme','p','session','s1','{}','hash','{}','idle','{}','{}')",
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        assert!(boundary(&mut tx, "m").await.unwrap().is_none());
        let cut = upgrade_boundary(&mut tx, "m").await.unwrap().unwrap();
        assert_eq!(cut["resources"]["previewOnly"], true);
        sqlx::query("DELETE FROM swarm_sandbox_slots WHERE session_id='s1'")
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(boundary(&mut tx, "m").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn storage_can_be_enabled_after_bind_without_erasing_local_files() {
        let (store, org) = member_store().await;
        let slot = bind(&store, "pod").await;
        let disk = Arc::new(Memory::default());
        let target = |row: &MountRow, rel: String| {
            MemberTarget::new(disk.clone(), rel, location("pod", 0, "s1", &row.path))
        };
        assert_eq!(
            materialize(&store, &org, "s1", &slot, None, &target)
                .await
                .unwrap(),
            0
        );
        assert!(session_mounts(&store, &org, "s1").await.unwrap().is_empty());
        disk.files.lock().unwrap().insert(
            "existing".into(),
            Entry {
                path: "existing".into(),
                content: b"mine".to_vec(),
                executable: false,
                link: None,
            },
        );
        let backend = JournalBackend::new(Arc::new(object_store::memory::InMemory::new()), "ws/");
        materialize(&store, &org, "s1", &slot, Some(&backend), &target)
            .await
            .unwrap();
        assert_eq!(disk.files.lock().unwrap()["existing"].content, b"mine");
        let rows = session_mounts(&store, &org, "s1").await.unwrap();
        assert_eq!(
            commit_live(&store, &org, "s1", &rows, &backend, &target, false)
                .await
                .unwrap(),
            1
        );
    }

    fn row(path: &str, kind: &str, mode: &str, version: Option<&VersionId>) -> MountRow {
        MountRow {
            org_id: "acme".into(),
            session_id: "s1".into(),
            path: path.into(),
            source_kind: kind.into(),
            source_name: (kind != "scratch").then(|| "app".into()),
            version: version.map(|v| v.as_str().to_owned()),
            mode: mode.into(),
            exclusions: "workspace".into(),
            live_at: None,
            live_epoch: None,
        }
    }

    /// The bind-time materialization and the fenced sync points against
    /// Postgres and a journal backend: read-only and writable mounts land,
    /// local-only and non-`/work` ones do not; a change becomes the
    /// writable mount's version; a superseded live copy is refused.
    #[tokio::test]
    async fn a_members_mounts_materialize_at_bind_and_commit_fenced_at_sync_points() {
        let (store, org) = member_store().await;
        let backend = JournalBackend::new(Arc::new(object_store::memory::InMemory::new()), "ws/");
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("README.md"), "v1\n").unwrap();
        let local = LocalDir::new(dir.path(), "local").unwrap();
        let filter = Filter::new(Exclusions::Workspace);
        let v1 = backend
            .snapshot(None, &local, &filter)
            .await
            .unwrap()
            .version;
        let record = backend.record(&v1).await.unwrap();

        let mut tx = store.org_tx(&org).await.unwrap();
        vfs::record_version(&mut tx, &new_version("acme", &v1, &record, "journal", "s1"))
            .await
            .unwrap();
        for mount in [
            row("/work/app", "repo", "rw", Some(&v1)),
            row("/work/docs", "fileset", "ro", Some(&v1)),
            row("/work/tmp", "scratch", "rw", None),
            row("/data", "repo", "ro", Some(&v1)),
        ] {
            vfs::insert_mount(&mut tx, &mount).await.unwrap().unwrap();
        }
        tx.commit().await.unwrap();

        let disks: BTreeMap<String, Arc<Memory>> =
            ["/work", "/work/app", "/work/docs", "/work/tmp", "/data"]
                .iter()
                .map(|p| ((*p).to_owned(), Arc::new(Memory::default())))
                .collect();
        let at = |n: u32| {
            let disks = disks.clone();
            move |row: &MountRow, rel: String| {
                MemberTarget::new(
                    disks[&row.path].clone(),
                    rel,
                    location(if n == 0 { "hp" } else { "hp2" }, 0, "s1", &row.path),
                )
            }
        };

        let slot = bind(&store, "hp").await;
        let n = prepare_workspace(&store, &org, "s1", &slot, Some(&backend), &at(0))
            .await
            .unwrap();
        assert_eq!(n, 3);
        for path in ["/work/app", "/work/docs"] {
            let files = disks[path].files.lock().unwrap();
            assert_eq!(files["README.md"].content, b"v1\n", "{path}");
        }
        for path in ["/work/tmp", "/data"] {
            assert!(disks[path].files.lock().unwrap().is_empty(), "{path}");
        }

        // A sync point with nothing changed commits nothing.
        let rows = session_mounts(&store, &org, "s1").await.unwrap();
        let app = rows.iter().find(|r| r.path == "/work/app").unwrap();
        assert_eq!(
            app.live_at.as_deref(),
            Some(location("hp", 0, "s1", "/work/app").as_str())
        );
        assert_eq!(
            commit_live(&store, &org, "s1", &rows, &backend, &at(0), false)
                .await
                .unwrap(),
            0
        );

        // The member edits both; only the writable mount gets a version.
        for path in ["/work/app", "/work/docs"] {
            disks[path].files.lock().unwrap().insert(
                "NEW.md".into(),
                Entry {
                    path: "NEW.md".into(),
                    content: b"mine".to_vec(),
                    executable: false,
                    link: None,
                },
            );
        }
        assert_eq!(
            commit_live(&store, &org, "s1", &rows, &backend, &at(0), false)
                .await
                .unwrap(),
            1
        );
        let after = session_mounts(&store, &org, "s1").await.unwrap();
        let app = after.iter().find(|r| r.path == "/work/app").unwrap();
        let v2 = VersionId::parse(app.version.as_deref().unwrap()).unwrap();
        assert_ne!(v2, v1);
        assert_eq!(
            backend.read_file(&v2, "NEW.md").await.unwrap().as_deref(),
            Some(&b"mine"[..])
        );
        let docs = after.iter().find(|r| r.path == "/work/docs").unwrap();
        assert_eq!(docs.version.as_deref(), Some(v1.as_str()));

        // A later binding (another container) claims the live copy: the
        // old one is fenced off, whether it acts on stale rows or fresh.
        let replacement = bind(&store, "hp2").await;
        prepare_workspace(&store, &org, "s1", &replacement, Some(&backend), &at(1))
            .await
            .unwrap();
        disks["/work/app"].files.lock().unwrap().insert(
            "ZOMBIE.md".into(),
            Entry {
                path: "ZOMBIE.md".into(),
                content: b"late".to_vec(),
                executable: false,
                link: None,
            },
        );
        assert!(
            commit_live(&store, &org, "s1", &after, &backend, &at(0), true)
                .await
                .is_err(),
            "a superseded live copy must not commit"
        );
        let fresh = session_mounts(&store, &org, "s1").await.unwrap();
        assert_eq!(
            commit_live(&store, &org, "s1", &fresh, &backend, &at(0), true)
                .await
                .unwrap(),
            0
        );
        // The current one commits and, released, gives the live copy up.
        assert_eq!(
            commit_live(&store, &org, "s1", &fresh, &backend, &at(1), true)
                .await
                .unwrap(),
            1
        );
        let released = session_mounts(&store, &org, "s1").await.unwrap();
        let app = released.iter().find(|r| r.path == "/work/app").unwrap();
        assert_eq!(app.live_at, None);
        assert_ne!(app.version.as_deref(), Some(v2.as_str()));
    }
}
