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

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;

use daimyo_archive::journal::{EXCLUDED_WORKSPACE_DIRS, EXCLUDED_WORKSPACE_PATHS};
use daimyo_exec::WORK_DIR;
use daimyo_exec::proto::{Entry, TargetReply, TargetRequest};
use daimyo_store::Store;
use daimyo_store::sandboxes::SandboxRow;
use daimyo_store::swarm_sandbox_slots::Slot;
use daimyo_store::vfs::{self, Decided, MountRow};
use daimyo_types::ids::OrgName;
use daimyo_vfs::backends::journal::JournalBackend;
use daimyo_vfs::rows::{new_version, table_from_rows};
use daimyo_vfs::tarball::{TarFile, TarWriter, read_tar};
use daimyo_vfs::{
    Exclusions, FileKind, FileMeta, Filter, MaterializationTarget, TargetTree, VersionId, VfsError,
    WorkspaceBackend,
};

use super::{ExecEvent, ExecRequest, SandboxService};
use crate::error::{Result, SandboxError};
use crate::exec::{BoxStream, Target};
use crate::manifest::{self, EXEC_BIN};

/// The agent's view of the work root, where member mounts live.
const WORK_MOUNT: &str = "/work";
/// The most bytes of file bodies one `put` carries.
const PUT_BATCH: usize = 16 * 1024 * 1024;
/// How long one target operation may run.
const TARGET_TIMEOUT: Duration = Duration::from_secs(600);
/// The most bytes a target operation's reply may hold.
const TARGET_REPLY_CAP: usize = 512 * 1024 * 1024;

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
}

impl MemberTarget {
    /// The directory `root` (work-relative) reached through `runner`.
    pub fn new(runner: Arc<dyn TargetRunner>, root: String, location: String) -> Self {
        Self {
            runner,
            root,
            location,
        }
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
            if bytes >= PUT_BATCH {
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
        if paths.is_empty() {
            return Ok(());
        }
        self.call(TargetRequest::Remove {
            root: self.root.clone(),
            paths,
        })
        .await
        .map(|_| ())
    }

    async fn read(&self, paths: Vec<String>) -> daimyo_vfs::Result<Vec<u8>> {
        let mut tar = TarWriter::new();
        if !paths.is_empty() {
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

/// `daimyo-exec target` in one member container, over `pods/exec`, under
/// Landlock with the work directory alone writable.
struct ExecRunner {
    service: SandboxService,
    pod: SandboxRow,
    slot: i32,
}

#[async_trait]
impl TargetRunner for ExecRunner {
    async fn run(&self, req: TargetRequest) -> std::result::Result<TargetReply, String> {
        let input = serde_json::to_vec(&req).map_err(|e| e.to_string())?;
        let mut argv = vec![EXEC_BIN.to_owned(), "target".to_owned()];
        argv.extend(["--work".to_owned(), WORK_DIR.to_owned()]);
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
        let stdin: Option<BoxStream<std::result::Result<Bytes, SandboxError>>> = (!stdin
            .is_empty())
        .then(|| Box::pin(futures::stream::iter([Ok(Bytes::from(stdin))])) as _);
        let mut events = crate::exec::exec(target, &req, &[], stdin, timeout).await?;
        let (mut stdout, mut stderr, mut exit) = (Vec::new(), Vec::new(), None);
        let mut over = false;
        while let Some(event) = events.next().await {
            match event? {
                ExecEvent::Stdout { data, encoding } => {
                    super::swarm_sandbox::push_capped(
                        &mut stdout,
                        &super::swarm_sandbox::chunk(data, encoding),
                        cap,
                        &mut over,
                    );
                }
                ExecEvent::Stderr { data, encoding } => {
                    let mut ignored = false;
                    super::swarm_sandbox::push_capped(
                        &mut stderr,
                        &super::swarm_sandbox::chunk(data, encoding),
                        8192,
                        &mut ignored,
                    );
                }
                ExecEvent::Exit { exit_code, .. } => exit = exit_code,
            }
        }
        if over {
            return Err(SandboxError::Exec(format!(
                "{} answered over {cap} bytes",
                req.command.get(1).map_or("daimyo-exec", String::as_str)
            )));
        }
        if exit != Some(0) {
            return Err(SandboxError::Exec(format!(
                "{} exited {exit:?}: {}",
                req.command.get(1).map_or("daimyo-exec", String::as_str),
                String::from_utf8_lossy(&stderr).trim()
            )));
        }
        Ok(stdout)
    }

    /// The org's workspace backend, or `None` when the server keeps no
    /// workspace storage.
    async fn workspace_backend(&self, org: &OrgName) -> Result<Option<Arc<dyn WorkspaceBackend>>> {
        let Some(stores) = &self.workspace_stores else {
            return Ok(None);
        };
        let mut conn = self.store.engine_conn().await?;
        let bucket = daimyo_store::orgs::get(&mut conn, org.as_str())
            .await?
            .and_then(|row| {
                row.spec
                    .get("storage")
                    .and_then(|s| s.get("bucket"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
            })
            .ok_or_else(|| SandboxError::Invalid {
                detail: format!("organization {org} has no storage bucket for its workspaces"),
            })?;
        let backend = JournalBackend::for_org_bucket(stores, &bucket).map_err(sandbox_err)?;
        Ok(Some(Arc::new(backend)))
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
    ) -> Result<usize> {
        let rows = session_mounts(&self.store, org, session).await?;
        if !rows.iter().any(materialized) {
            return Ok(0);
        }
        let backend = self
            .workspace_backend(org)
            .await?
            .ok_or_else(|| SandboxError::Invalid {
                detail: "this server keeps no workspace storage, so the session's mounts cannot \
                         be materialized in its container"
                    .to_owned(),
            })?;
        materialize(
            &self.store,
            org,
            session,
            &rows,
            backend.as_ref(),
            &|row, rel| self.target_of(pod, slot, session, row, rel),
        )
        .await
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

/// Syncs every materialized mount of `rows` into its target, claiming the
/// live copy of each writable one first.
async fn materialize(
    store: &Store,
    org: &OrgName,
    session: &str,
    rows: &[MountRow],
    backend: &dyn WorkspaceBackend,
    target_of: &TargetOf<'_>,
) -> Result<usize> {
    let table = table_from_rows(session, rows).map_err(sandbox_err)?;
    let mut count = 0;
    for row in rows.iter().filter(|row| materialized(row)) {
        let rel = work_relative(&row.path).unwrap_or_default();
        let filter = table.filter(&row.path).map_err(sandbox_err)?;
        let target = target_of(row, rel);
        if row.mode == "rw" {
            let mut tx = store.org_tx(org).await?;
            let claimed =
                vfs::claim_live(&mut tx, org.as_str(), session, &row.path, target.location())
                    .await?;
            if !matches!(claimed, Decided::Applied(_)) {
                return Err(SandboxError::Exec(format!(
                    "the live copy of mount {} could not be claimed: {claimed:?}",
                    row.path
                )));
            }
            tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        }
        let version = row.version.as_deref().and_then(VersionId::parse);
        backend
            .sync(&target, version.as_ref(), &filter)
            .await
            .map_err(sandbox_err)?;
        count += 1;
    }
    Ok(count)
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
        let mut tx = store.org_tx(org).await?;
        if Some(&snapshot.version) != base.as_ref() {
            let record = backend
                .record(&snapshot.version)
                .await
                .map_err(sandbox_err)?;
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
mod tests {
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
            ["/work/app", "/work/docs", "/work/tmp", "/data"]
                .iter()
                .map(|p| ((*p).to_owned(), Arc::new(Memory::default())))
                .collect();
        let at = |n: u32| {
            let disks = disks.clone();
            move |row: &MountRow, rel: String| {
                MemberTarget::new(
                    disks[&row.path].clone(),
                    rel,
                    location("hp", n as i32, "s1", &row.path),
                )
            }
        };

        let rows = session_mounts(&store, &org, "s1").await.unwrap();
        let n = materialize(&store, &org, "s1", &rows, &backend, &at(0))
            .await
            .unwrap();
        assert_eq!(n, 2);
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
        materialize(&store, &org, "s1", &after, &backend, &at(1))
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
