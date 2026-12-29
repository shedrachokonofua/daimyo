//! The journal backend against an in-memory object store and local
//! directory targets: snapshots, materialization, incremental sync, the
//! existing `restore-journal` replay, forks, fencing and corruption.

use std::collections::BTreeMap;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;
use std::sync::Arc;

use daimyo_vfs::backends::journal::{ARCHIVE_BYTES, JournalBackend};
use daimyo_vfs::tarball::{TarFile, read_tar};
use daimyo_vfs::{
    Exclusions, FileKind, Filter, LocalDir, MaterializationTarget, MountCeiling, MountMode,
    MountSource, MountSpec, TargetTree, VersionId, VfsError, Workspace, WorkspaceBackend,
};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt as _};
use proptest::prelude::*;

fn backend() -> (Arc<InMemory>, Arc<JournalBackend>) {
    let store = Arc::new(InMemory::new());
    let backend = Arc::new(JournalBackend::new(
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        "vfs/",
    ));
    (store, backend)
}

fn write(root: &Path, rel: &str, body: &str) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, body).unwrap();
}

fn filter() -> Filter {
    Filter::new(Exclusions::Workspace)
}

async fn object_count(store: &InMemory) -> usize {
    use futures::TryStreamExt as _;
    store
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .len()
}

/// Replays a version's chain the way the sidecar's `restore-journal` does:
/// each archive extracted in order, then the paths it records as deleted
/// removed.
async fn replay(store: &InMemory, backend: &JournalBackend, version: &VersionId, into: &LocalDir) {
    let record = backend.record(version).await.unwrap();
    let manifest = record.journal_manifest();
    let chain = manifest.restore_chain().unwrap();
    for object in std::iter::once(&chain.base).chain(&chain.increments) {
        let bytes = store
            .get(&ObjectPath::from(object.key.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let tar = zstd::decode_all(&bytes[..]).unwrap();
        into.write(read_tar(tar.as_slice(), |_| true).unwrap())
            .await
            .unwrap();
        into.remove(object.deleted.clone()).await.unwrap();
    }
}

async fn files_of(target: &LocalDir) -> BTreeMap<String, daimyo_vfs::FileMeta> {
    target.scan(&filter()).await.unwrap()
}

#[tokio::test]
async fn a_snapshot_materializes_back_with_git_and_without_build_outputs() {
    let (store, backend) = backend();
    let src = tempfile::tempdir().unwrap();
    let root = src.path();
    write(root, "src/main.rs", "fn main() {}");
    write(root, ".git/HEAD", "ref: refs/heads/main\n");
    write(root, ".git/objects/ab/cdef", "blob");
    write(root, "target/debug/app", "binary");
    write(root, "web/node_modules/x/index.js", "x");
    write(root, "scripts/build", "#!/bin/sh\n");
    std::fs::set_permissions(
        root.join("scripts/build"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    std::os::unix::fs::symlink("src/main.rs", root.join("main")).unwrap();
    let source = LocalDir::new(root, "host:src").unwrap();

    let snap = backend.snapshot(None, &source, &filter()).await.unwrap();
    let record = backend.record(&snap.version).await.unwrap();
    let paths: Vec<&str> = record.files.keys().map(String::as_str).collect();
    assert_eq!(
        paths,
        [
            ".git/HEAD",
            ".git/objects/ab/cdef",
            "main",
            "scripts/build",
            "src/main.rs"
        ]
    );
    assert!(record.files["scripts/build"].meta.executable);
    assert_eq!(record.files["main"].meta.kind, FileKind::Symlink);
    assert_eq!(snap.diff.added.len(), 5);

    let out = tempfile::tempdir().unwrap();
    let target = LocalDir::new(out.path(), "host:out").unwrap();
    let ws = Workspace::new("s1", backend.clone());
    let report = ws
        .materialize(Some(&snap.version), &target, &filter())
        .await
        .unwrap();
    assert_eq!(report.written.len(), 5);
    assert_eq!(files_of(&target).await, files_of(&source).await);
    assert!(!out.path().join("target").exists());
    assert_eq!(
        std::fs::read_link(out.path().join("main")).unwrap(),
        Path::new("src/main.rs")
    );
    // A second materialization into the same place is refused.
    assert!(matches!(
        ws.materialize(Some(&snap.version), &target, &filter())
            .await,
        Err(VfsError::TargetNotEmpty(_))
    ));
    // The existing restore-journal replay reproduces the same files.
    let replayed = tempfile::tempdir().unwrap();
    let replayed = LocalDir::new(replayed.path(), "pod").unwrap();
    replay(&store, &backend, &snap.version, &replayed).await;
    assert_eq!(files_of(&replayed).await, files_of(&source).await);
    assert_eq!(
        backend.read_file(&snap.version, ".git/HEAD").await.unwrap(),
        Some(b"ref: refs/heads/main\n".to_vec())
    );
    assert_eq!(
        backend.read_file(&snap.version, "nope").await.unwrap(),
        None
    );
}

#[tokio::test]
async fn increments_carry_only_changes_and_sync_leaves_the_rest_alone() {
    let (store, backend) = backend();
    let src = tempfile::tempdir().unwrap();
    let root = src.path();
    for i in 0..20 {
        write(
            root,
            &format!(".git/objects/{i:02}/obj"),
            &format!("object {i}"),
        );
    }
    write(root, "a.txt", "a");
    write(root, "b.txt", "b");
    let source = LocalDir::new(root, "vm-a:/work/app").unwrap();
    let v1 = backend.snapshot(None, &source, &filter()).await.unwrap();

    // An unchanged snapshot is the same version and uploads nothing.
    let objects = object_count(&store).await;
    let same = backend
        .snapshot(Some(&v1.version), &source, &filter())
        .await
        .unwrap();
    assert_eq!(same.version, v1.version);
    assert_eq!(same.uploaded_bytes, 0);
    assert_eq!(object_count(&store).await, objects);

    // A materialization of v1 with build outputs of its own.
    let out = tempfile::tempdir().unwrap();
    let copy = LocalDir::new(out.path(), "vm-b:/work/app").unwrap();
    backend
        .sync(&copy, Some(&v1.version), &filter())
        .await
        .unwrap();
    write(out.path(), "target/debug/app", "built");
    let kept = std::fs::metadata(out.path().join(".git/objects/00/obj")).unwrap();

    write(root, "a.txt", "a2");
    std::fs::remove_file(root.join("b.txt")).unwrap();
    write(root, "c/new.txt", "c");
    let v2 = backend
        .snapshot(Some(&v1.version), &source, &filter())
        .await
        .unwrap();
    assert_eq!(v2.diff.added, ["c/new.txt"]);
    assert_eq!(v2.diff.modified, ["a.txt"]);
    assert_eq!(v2.diff.removed, ["b.txt"]);
    let record = backend.record(&v2.version).await.unwrap();
    assert_eq!(record.parent.as_ref(), Some(&v1.version));
    assert_eq!(record.chain.increments.len(), 1);
    let inc = &record.chain.increments[0];
    assert_eq!(inc.deleted, ["b.txt"]);
    let bytes = store
        .get(&ObjectPath::from(inc.key.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let carried: Vec<String> = read_tar(zstd::decode_all(&bytes[..]).unwrap().as_slice(), |_| true)
        .unwrap()
        .into_iter()
        .map(|f| f.path)
        .collect();
    assert_eq!(carried, ["a.txt", "c/new.txt"], "only changes are uploaded");
    assert_eq!(
        inc.key,
        format!("vfs/objects/{}.tar.zst", inc.sha256),
        "archives are content-addressed"
    );
    // The base is shared, not copied.
    assert_eq!(
        record.chain.base,
        backend.record(&v1.version).await.unwrap().chain.base
    );

    let report = backend
        .sync(&copy, Some(&v2.version), &filter())
        .await
        .unwrap();
    assert_eq!(report.written, ["a.txt", "c/new.txt"]);
    assert_eq!(report.removed, ["b.txt"]);
    assert_eq!(report.unchanged, 20);
    assert_eq!(report.downloaded_bytes, inc.bytes, "only the increment");
    assert_eq!(files_of(&copy).await, files_of(&source).await);
    assert_eq!(
        std::fs::read_to_string(out.path().join("target/debug/app")).unwrap(),
        "built",
        "build outputs are untouched"
    );
    let after = std::fs::metadata(out.path().join(".git/objects/00/obj")).unwrap();
    assert_eq!(
        (kept.ino(), kept.mtime()),
        (after.ino(), after.mtime()),
        "unchanged files are not rewritten"
    );
    let diff = backend
        .diff(Some(&v1.version), Some(&v2.version))
        .await
        .unwrap();
    assert_eq!(diff, v2.diff);
}

#[tokio::test]
async fn a_file_that_becomes_a_directory_replays_in_order() {
    let (store, backend) = backend();
    let src = tempfile::tempdir().unwrap();
    let root = src.path();
    write(root, "a", "file");
    write(root, "d/x", "x");
    let source = LocalDir::new(root, "src").unwrap();
    let v1 = backend.snapshot(None, &source, &filter()).await.unwrap();
    std::fs::remove_file(root.join("a")).unwrap();
    write(root, "a/b", "now a dir");
    std::fs::remove_dir_all(root.join("d")).unwrap();
    write(root, "d", "now a file");
    let v2 = backend
        .snapshot(Some(&v1.version), &source, &filter())
        .await
        .unwrap();
    let record = backend.record(&v2.version).await.unwrap();
    assert_eq!(record.chain.increments.len(), 2, "deletions go first");
    let replayed = tempfile::tempdir().unwrap();
    let replayed = LocalDir::new(replayed.path(), "pod").unwrap();
    replay(&store, &backend, &v2.version, &replayed).await;
    assert_eq!(files_of(&replayed).await, files_of(&source).await);
    let out = tempfile::tempdir().unwrap();
    let copy = LocalDir::new(out.path(), "copy").unwrap();
    backend
        .sync(&copy, Some(&v1.version), &filter())
        .await
        .unwrap();
    backend
        .sync(&copy, Some(&v2.version), &filter())
        .await
        .unwrap();
    assert_eq!(files_of(&copy).await, files_of(&source).await);
}

fn ceilings() -> Vec<MountCeiling> {
    vec![
        MountCeiling {
            path: "/work".into(),
            source: "repo:*".into(),
            mode: MountMode::Rw,
        },
        MountCeiling {
            path: "/".into(),
            source: "cache:*".into(),
            mode: MountMode::Rw,
        },
    ]
}

#[tokio::test]
async fn only_the_live_copy_publishes_and_forks_copy_nothing() {
    let (store, backend) = backend();
    let mut ws = Workspace::new("s1", backend.clone());
    ws.mount(
        MountSpec {
            path: "/work/app".into(),
            source: MountSource::Repo { name: "app".into() },
            version: None,
            mode: MountMode::Rw,
            exclusions: Exclusions::Workspace,
        },
        &ceilings(),
    )
    .await
    .unwrap();
    ws.mount(
        MountSpec {
            path: "/work/app/vendor".into(),
            source: MountSource::Cache {
                name: "vendor".into(),
            },
            version: None,
            mode: MountMode::Rw,
            exclusions: Exclusions::None,
        },
        &ceilings(),
    )
    .await
    .unwrap();

    let a = tempfile::tempdir().unwrap();
    let vm_a = LocalDir::new(a.path(), "vm-a:/work/app").unwrap();
    ws.attach("/work/app", &vm_a, 10).await.unwrap();
    write(a.path(), "src/lib.rs", "pub fn a() {}");
    write(a.path(), "vendor/big.bin", "nested cache mount");
    let first = ws.snapshot("/work/app", &vm_a, 10).await.unwrap();
    let record = backend.record(&first.version).await.unwrap();
    assert!(
        !record.files.contains_key("vendor/big.bin"),
        "a nested mount belongs to its own mount"
    );
    assert_eq!(
        ws.get("/work/app").unwrap().version,
        Some(first.version.clone())
    );

    // A new VM claims the mount; it receives the published version.
    let b = tempfile::tempdir().unwrap();
    let vm_b = LocalDir::new(b.path(), "vm-b:/work/app").unwrap();
    let (live, report) = ws.attach("/work/app", &vm_b, 11).await.unwrap();
    assert_eq!(live.epoch, 11);
    assert_eq!(report.written, ["src/lib.rs"]);

    // The old VM's late edits are refused before anything is uploaded.
    write(a.path(), "src/lib.rs", "pub fn zombie() {}");
    let objects = object_count(&store).await;
    let late = ws.snapshot("/work/app", &vm_a, 10).await;
    assert!(matches!(late, Err(VfsError::Fenced { .. })), "{late:?}");
    let spoofed = ws.snapshot("/work/app", &vm_a, 11).await;
    assert!(matches!(spoofed, Err(VfsError::Fenced { .. })));
    assert_eq!(object_count(&store).await, objects);
    assert!(matches!(
        ws.attach("/work/app", &vm_a, 10).await,
        Err(VfsError::Claim { .. })
    ));

    // A fork names the same version and copies no object.
    let fork = ws
        .fork("/work/app", "/work/review", MountMode::Ro, &ceilings())
        .unwrap()
        .clone();
    assert_eq!(fork.version, Some(first.version.clone()));
    assert_eq!(object_count(&store).await, objects);
    assert!(matches!(
        ws.attach("/work/review", &vm_a, 12).await,
        Err(VfsError::Claim { .. })
    ));
    // Read-only materializations of a version are unlimited.
    for _ in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let ro = LocalDir::new(dir.path(), "reader").unwrap();
        ws.materialize(
            fork.version.as_ref(),
            &ro,
            &ws.filter("/work/review").unwrap(),
        )
        .await
        .unwrap();
    }

    // A restored table keeps versions and fences every live copy.
    let restored = Workspace::restore(&ws.checkpoint(), "s1", backend.clone());
    let mount = restored.get("/work/app").unwrap();
    assert!(mount.live_at.is_none());
    let mut restored = restored;
    assert!(matches!(
        restored.snapshot("/work/app", &vm_b, 11).await,
        Err(VfsError::Fenced { .. })
    ));
    // Local-only mounts are never snapshotted.
    assert!(matches!(
        restored.snapshot("/work/app/vendor", &vm_b, 11).await,
        Err(VfsError::LocalOnly(_))
    ));
}

#[tokio::test]
async fn an_existing_journal_chain_becomes_a_version_in_place() {
    let (store, backend) = backend();
    let src = tempfile::tempdir().unwrap();
    write(src.path(), "notes.md", "hello");
    let source = LocalDir::new(src.path(), "src").unwrap();
    let v1 = backend.snapshot(None, &source, &filter()).await.unwrap();
    write(src.path(), "notes.md", "hello again");
    let v2 = backend
        .snapshot(Some(&v1.version), &source, &filter())
        .await
        .unwrap();
    // A session journal's manifest naming the same chain.
    let manifest = backend
        .record(&v2.version)
        .await
        .unwrap()
        .journal_manifest();
    let objects = object_count(&store).await;
    let imported = backend.import_journal(&manifest).await.unwrap().unwrap();
    assert_eq!(object_count(&store).await, objects + 1, "only the record");
    assert!(
        backend
            .diff(Some(&v2.version), Some(&imported))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        backend.read_file(&imported, "notes.md").await.unwrap(),
        Some(b"hello again".to_vec())
    );
}

#[tokio::test]
async fn corrupt_archives_and_records_are_refused() {
    let (store, backend) = backend();
    let src = tempfile::tempdir().unwrap();
    write(src.path(), "f", "body");
    let source = LocalDir::new(src.path(), "src").unwrap();
    let v1 = backend.snapshot(None, &source, &filter()).await.unwrap();
    let key = backend
        .record(&v1.version)
        .await
        .unwrap()
        .chain
        .base
        .key
        .clone();
    store
        .put(&ObjectPath::from(key.as_str()), b"tampered".to_vec().into())
        .await
        .unwrap();
    let out = tempfile::tempdir().unwrap();
    let copy = LocalDir::new(out.path(), "copy").unwrap();
    let err = backend.sync(&copy, Some(&v1.version), &filter()).await;
    assert!(matches!(err, Err(VfsError::Corrupt { .. })), "{err:?}");

    let fresh = JournalBackend::new(Arc::clone(&store) as Arc<dyn ObjectStore>, "vfs/");
    let record_key = fresh.record_key(&v1.version);
    let other = zstd::encode_all(&b"{}"[..], 3).unwrap();
    store
        .put(&ObjectPath::from(record_key.as_str()), other.into())
        .await
        .unwrap();
    assert!(matches!(
        fresh.record(&v1.version).await,
        Err(VfsError::Corrupt { .. })
    ));
}

/// One edit of a generated tree.
#[derive(Clone, Debug)]
enum Edit {
    Write(String, u8, bool),
    Link(String, String),
    Remove(String),
}

fn rel() -> impl Strategy<Value = String> {
    prop::collection::vec(
        prop_oneof![Just("a"), Just("b"), Just("target"), Just(".git")],
        1..4,
    )
    .prop_map(|s| s.join("/"))
}

fn edit() -> impl Strategy<Value = Edit> {
    prop_oneof![
        3 => (rel(), any::<u8>(), any::<bool>()).prop_map(|(p, b, x)| Edit::Write(p, b, x)),
        1 => (rel(), rel()).prop_map(|(p, t)| Edit::Link(p, t)),
        2 => rel().prop_map(Edit::Remove),
    ]
}

/// Applies an edit, replacing whatever is in the way.
fn apply(root: &Path, edit: &Edit) {
    let clear = |path: &Path| {
        // Remove ancestors that are not directories, then the leaf itself.
        let mut cur = root.to_path_buf();
        for comp in path
            .strip_prefix(root)
            .unwrap()
            .parent()
            .unwrap()
            .components()
        {
            cur.push(comp);
            if let Ok(meta) = std::fs::symlink_metadata(&cur)
                && !meta.is_dir()
            {
                std::fs::remove_file(&cur).unwrap();
            }
        }
        match std::fs::symlink_metadata(path) {
            Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(path).unwrap(),
            Ok(_) => std::fs::remove_file(path).unwrap(),
            Err(_) => {}
        }
    };
    match edit {
        Edit::Write(p, byte, exec) => {
            let path = root.join(p);
            clear(&path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, [*byte]).unwrap();
            let mode = if *exec { 0o755 } else { 0o644 };
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        Edit::Link(p, t) => {
            let path = root.join(p);
            clear(&path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::os::unix::fs::symlink(t, &path).unwrap();
        }
        Edit::Remove(p) => {
            let path = root.join(p);
            match std::fs::symlink_metadata(&path) {
                Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(&path).unwrap(),
                Ok(_) => std::fs::remove_file(&path).unwrap(),
                Err(_) => {}
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 32, ..ProptestConfig::default() })]

    /// INV-VFS-6: after any edits, a snapshot's version materializes, syncs
    /// over the previous materialization, and replays through the journal
    /// chain to exactly the source's covered files; uncovered paths in the
    /// synced copy survive.
    #[test]
    fn every_path_to_a_version_reaches_the_same_files(
        rounds in prop::collection::vec(prop::collection::vec(edit(), 1..6), 1..5),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let (store, backend) = backend();
            let src = tempfile::tempdir().unwrap();
            let source = LocalDir::new(src.path(), "src").unwrap();
            let out = tempfile::tempdir().unwrap();
            let copy = LocalDir::new(out.path(), "copy").unwrap();
            write(out.path(), "target/keep", "build output");
            let mut version: Option<VersionId> = None;
            let mut clobbered = false;
            for round in &rounds {
                for e in round {
                    apply(src.path(), e);
                }
                let snap = backend.snapshot(version.as_ref(), &source, &filter()).await.unwrap();
                let expected = files_of(&source).await;
                backend.sync(&copy, Some(&snap.version), &filter()).await.unwrap();
                prop_assert_eq!(&files_of(&copy).await, &expected);
                let fresh = tempfile::tempdir().unwrap();
                let fresh = LocalDir::new(fresh.path(), "fresh").unwrap();
                backend.sync(&fresh, Some(&snap.version), &filter()).await.unwrap();
                prop_assert_eq!(&files_of(&fresh).await, &expected);
                let replayed = tempfile::tempdir().unwrap();
                let replayed = LocalDir::new(replayed.path(), "pod").unwrap();
                replay(&store, &backend, &snap.version, &replayed).await;
                prop_assert_eq!(&files_of(&replayed).await, &expected);
                let record = backend.record(&snap.version).await.unwrap();
                let indexed: BTreeMap<_, _> = record.files.iter().map(|(p, e)| (p.clone(), e.meta.clone())).collect();
                prop_assert_eq!(&indexed, &expected);
                version = Some(snap.version);
                clobbered |= expected.contains_key("target");
            }
            // Unless a version itself put a file where the build output was.
            if !clobbered {
                prop_assert_eq!(
                std::fs::read_to_string(out.path().join("target/keep")).ok(),
                Some("build output".to_owned())
                );
            }
            Ok(())
        })?;
    }
}

#[tokio::test]
async fn a_long_chain_compacts_into_a_fresh_base() {
    let (_store, backend) = backend();
    let src = tempfile::tempdir().unwrap();
    write(src.path(), "keep", "k");
    let source = LocalDir::new(src.path(), "src").unwrap();
    let mut version = backend
        .snapshot(None, &source, &filter())
        .await
        .unwrap()
        .version;
    for i in 0..daimyo_archive::journal::COMPACT_AFTER {
        write(src.path(), "counter", &i.to_string());
        version = backend
            .snapshot(Some(&version), &source, &filter())
            .await
            .unwrap()
            .version;
    }
    let long = backend.record(&version).await.unwrap();
    assert_eq!(long.chain.generation, 1);
    assert_eq!(
        long.chain.increments.len(),
        daimyo_archive::journal::COMPACT_AFTER
    );
    write(src.path(), "counter", "last");
    let compacted = backend
        .snapshot(Some(&version), &source, &filter())
        .await
        .unwrap();
    let record = backend.record(&compacted.version).await.unwrap();
    assert_eq!(record.chain.generation, 2);
    assert!(record.chain.increments.is_empty());
    assert_eq!(compacted.diff.modified, ["counter"]);
    assert_eq!(record.files.len(), 2);
}

/// A local target that records the most file bytes one call carried.
struct Metered {
    dir: LocalDir,
    most: std::sync::atomic::AtomicU64,
}

impl Metered {
    fn new(root: &Path, location: &str) -> Metered {
        Metered {
            dir: LocalDir::new(root, location).unwrap(),
            most: 0.into(),
        }
    }

    fn saw(&self, files: &[TarFile]) {
        let bytes = files.iter().map(|f| f.body.len() as u64).sum();
        self.most
            .fetch_max(bytes, std::sync::atomic::Ordering::SeqCst);
    }

    fn most(&self) -> u64 {
        self.most.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl MaterializationTarget for Metered {
    fn location(&self) -> &str {
        self.dir.location()
    }
    async fn scan(&self, filter: &Filter) -> daimyo_vfs::Result<TargetTree> {
        self.dir.scan(filter).await
    }
    async fn write(&self, files: Vec<TarFile>) -> daimyo_vfs::Result<()> {
        self.saw(&files);
        self.dir.write(files).await
    }
    async fn remove(&self, paths: Vec<String>) -> daimyo_vfs::Result<()> {
        self.dir.remove(paths).await
    }
    async fn read(&self, paths: Vec<String>) -> daimyo_vfs::Result<Vec<TarFile>> {
        let files = self.dir.read(paths).await?;
        self.saw(&files);
        Ok(files)
    }
}

/// What a transfer holds does not grow with the workspace, saving or
/// restoring; the version still replays as one chain.
#[tokio::test]
async fn a_large_workspace_moves_in_bounded_archives() {
    let (store, backend) = backend();
    let src = tempfile::tempdir().unwrap();
    let part = "x".repeat(usize::try_from(ARCHIVE_BYTES).unwrap() / 4);
    for i in 0..10 {
        write(src.path(), &format!("part-{i}"), &format!("{i}{part}"));
    }
    write(src.path(), "old/x", "gone later");
    let source = Metered::new(src.path(), "src");
    let v1 = backend.snapshot(None, &source, &filter()).await.unwrap();
    let chain = backend.record(&v1.version).await.unwrap().chain.clone();
    assert_eq!(1 + chain.increments.len(), 4, "three parts an archive");

    // A large change on top: one deletion nests with a written path, one not.
    for i in 0..10 {
        write(src.path(), &format!("part-{i}"), &format!("{i}+{part}"));
    }
    std::fs::remove_file(src.path().join("part-9")).unwrap();
    std::fs::remove_dir_all(src.path().join("old")).unwrap();
    write(src.path(), "old", "now a file");
    let v2 = backend
        .snapshot(Some(&v1.version), &source, &filter())
        .await
        .unwrap();
    assert_eq!(v2.diff.removed, ["old/x", "part-9"]);
    assert!(source.most() <= ARCHIVE_BYTES, "{}", source.most());

    let out = tempfile::tempdir().unwrap();
    let copy = Metered::new(out.path(), "copy");
    for version in [&v1.version, &v2.version] {
        backend.sync(&copy, Some(version), &filter()).await.unwrap();
    }
    assert!(copy.most() <= ARCHIVE_BYTES, "{}", copy.most());
    assert_eq!(files_of(&copy.dir).await, files_of(&source.dir).await);
    let pod = tempfile::tempdir().unwrap();
    let pod = LocalDir::new(pod.path(), "pod").unwrap();
    replay(&store, &backend, &v2.version, &pod).await;
    assert_eq!(files_of(&pod).await, files_of(&source.dir).await);
}

/// A tagged cache is left out whatever it is called, on both sides; a file
/// that only has the tag's name hides nothing.
#[tokio::test]
async fn a_tagged_cache_is_never_saved_or_touched() {
    let (_store, backend) = backend();
    let src = tempfile::tempdir().unwrap();
    let tag = "Signature: 8a477f597d28d172789f06886806bc55\n# cargo\n";
    write(src.path(), "src/main.rs", "fn main() {}");
    write(src.path(), "scratch/target-sim/CACHEDIR.TAG", tag);
    write(src.path(), "scratch/target-sim/debug/app", "binary");
    write(src.path(), "scratch/target-sim.md", "notes");
    write(src.path(), "docs/CACHEDIR.TAG", "about cache tags");
    write(src.path(), "docs/a.md", "a");
    let source = LocalDir::new(src.path(), "src").unwrap();
    let v1 = backend.snapshot(None, &source, &filter()).await.unwrap();
    assert_eq!(
        v1.diff.added,
        [
            "docs/CACHEDIR.TAG",
            "docs/a.md",
            "scratch/target-sim.md",
            "src/main.rs"
        ]
    );
    let report = backend
        .sync(&source, Some(&v1.version), &filter())
        .await
        .unwrap();
    assert!(report.removed.is_empty(), "{report:?}");
    assert!(src.path().join("scratch/target-sim/debug/app").exists());

    let all = Filter::new(Exclusions::None);
    let every = backend.snapshot(None, &source, &all).await.unwrap();
    assert_eq!(every.diff.added.len(), 6);
}
