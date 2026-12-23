//! Snapshot and restore against the dev S3, plus tar path checks.
//!
//! `DAIMYO_TEST_S3_URL` (default `http://127.0.0.1:9000`) and the dev bucket
//! `daimyo-dev` must be reachable. Each test uses its own session key.
//! The Linux bounded-transfer regression instead uses a local disk-backed
//! HTTP server and fresh single-test subprocesses; it needs no S3 service.

use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;

use daimyo_archive::{SessionWorkspace, session_workspace_key};
use sha2::{Digest, Sha256};

use crate::archive::{self, MAX_ARCHIVE_BYTES};

use crate::snapshot;

const BUCKET: &str = "daimyo-dev";

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "daimyo-snap-{}-{}-{}",
            label,
            std::process::id(),
            ulid::Ulid::generate()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn workspace() -> SessionWorkspace {
    SessionWorkspace::new(daimyo_archive::ObjectStores::new(
        &daimyo_archive::StorageConfig::from_env(),
    ))
}

/// A tree: nested dirs, a mode-0755 file, a symlink, and 20 MiB of data.
fn seed(root: &Path) {
    let nested = root.join("notes").join("drafts");
    std::fs::create_dir_all(&nested).unwrap();
    let script = root.join("task.sh");
    std::fs::write(&script, b"#!/bin/sh\necho hi\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::os::unix::fs::symlink("notes/drafts", root.join("latest")).unwrap();
    std::fs::write(nested.join("a.txt"), b"alpha").unwrap();
    let mut big = vec![0_u8; 20 * 1024 * 1024];
    for (i, byte) in big.iter_mut().enumerate() {
        *byte = (i % 251) as u8;
    }
    std::fs::write(root.join("blob.bin"), &big).unwrap();
}

#[tokio::test]
async fn snapshot_then_restore_round_trips_modes_symlink_and_a_large_file() {
    let src = TempDir::new("src");
    let spool = TempDir::new("spool");
    let restored = TempDir::new("restored");
    seed(src.path());

    let session = ulid::Ulid::generate().to_string();
    let key = session_workspace_key("marrow", "notes", &session, 1);
    let put = workspace()
        .presign_put(BUCKET, &key, daimyo_archive::DEFAULT_PRESIGN_TTL)
        .await
        .unwrap();

    unsafe {
        std::env::set_var(snapshot::SPOOL_ENV, spool.path());
    }
    // The engine runs `daimyo-sidecar snapshot` through `pods/exec`. The test
    // binary is the harness, so it calls the same command in-process.
    snapshot::snapshot_command(&[
        "--url".to_owned(),
        put.to_string(),
        "--dir".to_owned(),
        src.path().to_str().unwrap().to_owned(),
    ])
    .await
    .unwrap();

    let get = workspace()
        .presign_get(BUCKET, &key, daimyo_archive::DEFAULT_PRESIGN_TTL)
        .await
        .unwrap();
    snapshot::restore(&get, restored.path(), spool.path())
        .await
        .unwrap();

    let script = restored.path().join("task.sh");
    assert_eq!(std::fs::metadata(&script).unwrap().mode() & 0o777, 0o755);
    let link = std::fs::read_link(restored.path().join("latest")).unwrap();
    assert_eq!(link, Path::new("notes/drafts"));
    assert_eq!(
        std::fs::read(restored.path().join("notes/drafts/a.txt")).unwrap(),
        b"alpha"
    );
    let blob = std::fs::read(restored.path().join("blob.bin")).unwrap();
    assert_eq!(blob.len(), 20 * 1024 * 1024);
    let mut hasher = Sha256::new();
    hasher.update(&blob);
    let mut original = Sha256::new();
    original.update(std::fs::read(src.path().join("blob.bin")).unwrap());
    assert_eq!(hasher.finalize(), original.finalize());
}

#[tokio::test]
async fn an_oversized_tree_is_refused_before_any_upload() {
    let root = TempDir::new("huge");
    // A sparse file reports a size over the cap without occupying the bytes.
    let big = root.path().join("big.bin");
    let file = std::fs::File::create(&big).unwrap();
    file.set_len(MAX_ARCHIVE_BYTES + 1).unwrap();
    assert!(file.metadata().unwrap().size() > MAX_ARCHIVE_BYTES);
    let spool = TempDir::new("huge-spool");
    let error = archive::pack(root.path(), spool.path()).expect_err("over the cap");
    assert!(matches!(error, crate::error::Error::TooLarge));
    assert!(std::fs::read_dir(spool.path()).unwrap().next().is_none());
}

/// The E3 warm-start regression: a snapshot's first entry is `./`, the
/// workspace root, and restoring its mode onto `/workspace` (a root-owned
/// emptyDir) failed with EPERM. The root keeps the volume's own mode; the
/// entries under it keep theirs.
#[test]
fn a_restore_leaves_the_destination_root_mode_alone() {
    let src = TempDir::new("root-src");
    let spool = TempDir::new("root-spool");
    let dest = TempDir::new("root-dest");
    std::fs::create_dir(src.path().join("private")).unwrap();
    std::fs::write(src.path().join("private/key.txt"), b"k").unwrap();
    std::fs::set_permissions(
        src.path().join("private"),
        std::fs::Permissions::from_mode(0o750),
    )
    .unwrap();
    std::fs::set_permissions(src.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    // The mount root is world-writable, as the pod's emptyDir is.
    std::fs::set_permissions(dest.path(), std::fs::Permissions::from_mode(0o777)).unwrap();

    let packed = archive::pack(src.path(), spool.path()).unwrap();
    let first = {
        let file = std::fs::File::open(&packed.path).unwrap();
        let mut tar = tar::Archive::new(zstd::stream::read::Decoder::new(file).unwrap());
        let mut entries = tar.entries().unwrap();
        let entry = entries.next().unwrap().unwrap();
        (
            entry.path().unwrap().into_owned(),
            entry.header().mode().unwrap() & 0o7777,
        )
    };
    assert_eq!(
        first,
        (Path::new("./").to_path_buf(), 0o700),
        "the archive carries its root"
    );

    archive::unpack(&packed.path, dest.path()).unwrap();
    packed.remove();
    assert_eq!(
        std::fs::metadata(dest.path()).unwrap().mode() & 0o7777,
        0o777,
        "the destination root keeps its own mode"
    );
    assert_eq!(
        std::fs::metadata(dest.path().join("private"))
            .unwrap()
            .mode()
            & 0o777,
        0o750
    );
    assert_eq!(
        std::fs::read(dest.path().join("private/key.txt")).unwrap(),
        b"k"
    );
}

#[test]
fn a_tar_entry_that_escapes_the_destination_is_rejected() {
    let dest = TempDir::new("escape");
    let archive_dir = TempDir::new("escape-tar");
    let archive_path = archive_dir.path().join("bad.tar.zst");
    // GNU tar stores the name in the header. `tar::Builder` refuses `..`
    // itself, so the header is written directly and its checksum recomputed.
    let mut header = tar::Header::new_gnu();
    header.set_size(4);
    header.set_mode(0o644);
    header.set_entry_type(tar::EntryType::Regular);
    header.set_cksum();
    let name = b"../outside.txt";
    let mut raw = header.as_bytes().to_vec();
    raw[..name.len()].copy_from_slice(name);
    raw[148..156].fill(b' ');
    let sum: u32 = raw.iter().map(|byte| u32::from(*byte)).sum();
    let checksum = format!("{sum:06o}\0 ");
    raw[148..156].copy_from_slice(checksum.as_bytes());
    raw.extend_from_slice(b"nope");
    raw.resize(raw.len().div_ceil(512) * 512, 0);
    raw.resize(raw.len() + 1024, 0);
    let file = std::fs::File::create(&archive_path).unwrap();
    let mut encoder = zstd::stream::write::Encoder::new(file, 3).unwrap();
    std::io::Write::write_all(&mut encoder, &raw).unwrap();
    encoder.finish().unwrap();

    let error = archive::unpack(&archive_path, dest.path()).unwrap_err();
    assert!(matches!(error, crate::error::Error::PathEscape { .. }));
    assert!(!dest.path().join("outside.txt").exists());
    assert!(!dest.path().parent().unwrap().join("outside.txt").exists());
}

#[test]
fn a_symlink_targeting_outside_the_destination_is_rejected() {
    let dest = TempDir::new("link-escape");
    let archive_dir = TempDir::new("link-tar");
    let archive_path = archive_dir.path().join("bad.tar.zst");
    let file = std::fs::File::create(&archive_path).unwrap();
    let encoder = zstd::stream::write::Encoder::new(file, 3).unwrap();
    let mut builder = tar::Builder::new(encoder);
    let mut header = tar::Header::new_gnu();
    header.set_entry_type(tar::EntryType::Symlink);
    header.set_size(0);
    header.set_mode(0o777);
    header.set_link_name("../outside").unwrap();
    header.set_cksum();
    builder
        .append_data(&mut header, "escape", std::io::empty())
        .unwrap();
    let encoder = builder.into_inner().unwrap();
    encoder.finish().unwrap();

    let error = archive::unpack(&archive_path, dest.path()).unwrap_err();
    assert!(matches!(error, crate::error::Error::PathEscape { .. }));
}

#[cfg(target_os = "linux")]
mod large_transfer {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    use sha2::{Digest, Sha256};

    use super::{TempDir, archive, snapshot};

    const FILE_BYTES: u64 = 150 * 1024 * 1024;
    const CHUNK_BYTES: usize = 64 * 1024;
    const MEMORY_LIMIT_KIB: u64 = 48 * 1024;
    const PHASE_ENV: &str = "DAIMYO_LARGE_SNAPSHOT_TEST_PHASE";
    const ROOT_ENV: &str = "DAIMYO_LARGE_SNAPSHOT_TEST_ROOT";

    fn hash_file(path: &Path) -> String {
        let mut file = std::fs::File::open(path).unwrap();
        let mut chunk = [0_u8; CHUNK_BYTES];
        let mut hash = Sha256::new();
        loop {
            let bytes = file.read(&mut chunk).unwrap();
            if bytes == 0 {
                break;
            }
            hash.update(&chunk[..bytes]);
        }
        hex::encode(hash.finalize())
    }

    fn high_water_kib() -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        status
            .lines()
            .find_map(|line| line.strip_prefix("VmHWM:"))
            .expect("Linux reports VmHWM")
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }

    fn assert_bounded_memory(before: u64, phase: &str) {
        let after = high_water_kib();
        let growth = after.saturating_sub(before);
        println!("{phase}: VmHWM before={before} KiB after={after} KiB growth={growth} KiB");
        assert!(
            growth < MEMORY_LIMIT_KIB,
            "{phase} VmHWM grew {growth} KiB (before {before}, after {after}); limit is {MEMORY_LIMIT_KIB} KiB"
        );
    }

    // Serve one request, streaming directly between a socket and an on-disk
    // object. No body collection or in-memory copy can inflate the measurement.
    fn object_server(
        object: PathBuf,
        upload: bool,
        expected_bytes: u64,
    ) -> (url::Url, std::thread::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/object", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let server = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(120)))
                .unwrap();
            socket
                .set_write_timeout(Some(Duration::from_secs(120)))
                .unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).unwrap();
            let method = if upload { "PUT" } else { "GET" };
            assert_eq!(line, format!("{method} /object HTTP/1.1\r\n"));
            let mut content_length = None;
            let mut header_bytes = line.len();
            loop {
                line.clear();
                assert_ne!(socket.read_line(&mut line).unwrap(), 0);
                header_bytes += line.len();
                assert!(header_bytes < CHUNK_BYTES, "unexpectedly large headers");
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                assert!(
                    !name.eq_ignore_ascii_case("transfer-encoding"),
                    "presigned object requests must not use Transfer-Encoding"
                );
                if name.eq_ignore_ascii_case("content-length") {
                    assert!(content_length.is_none(), "duplicate Content-Length");
                    content_length = Some(value.trim().parse::<u64>().unwrap());
                }
            }
            if upload {
                assert_eq!(content_length, Some(expected_bytes));
                let mut file = std::fs::File::create(&object).unwrap();
                let mut remaining = expected_bytes;
                let mut hash = Sha256::new();
                let mut chunk = [0_u8; CHUNK_BYTES];
                while remaining > 0 {
                    let capacity = remaining.min(CHUNK_BYTES as u64) as usize;
                    let bytes = socket.read(&mut chunk[..capacity]).unwrap();
                    assert_ne!(bytes, 0, "upload ended before Content-Length");
                    file.write_all(&chunk[..bytes]).unwrap();
                    hash.update(&chunk[..bytes]);
                    remaining -= bytes as u64;
                }
                file.flush().unwrap();
                socket
                    .get_mut()
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .unwrap();
                hex::encode(hash.finalize())
            } else {
                let mut file = std::fs::File::open(&object).unwrap();
                assert_eq!(file.metadata().unwrap().len(), expected_bytes);
                write!(
                    socket.get_mut(),
                    "HTTP/1.1 200 OK\r\nContent-Length: {expected_bytes}\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                let mut chunk = [0_u8; CHUNK_BYTES];
                let mut hash = Sha256::new();
                loop {
                    let bytes = file.read(&mut chunk).unwrap();
                    if bytes == 0 {
                        break;
                    }
                    socket.get_mut().write_all(&chunk[..bytes]).unwrap();
                    hash.update(&chunk[..bytes]);
                }
                socket.get_mut().flush().unwrap();
                hex::encode(hash.finalize())
            }
        });
        (url, server)
    }

    async fn run_phase(root: &Path, phase: &str) {
        let object = root.join("object.tar.zst");
        match phase {
            "upload" => {
                let before = high_water_kib();
                let packed = archive::pack(&root.join("source"), &root.join("spool")).unwrap();
                assert!(
                    packed.bytes > 149 * 1024 * 1024,
                    "random input must remain incompressible"
                );
                let (url, server) = object_server(object.clone(), true, packed.bytes);
                snapshot::upload(&url, &packed).await.unwrap();
                assert_eq!(server.join().unwrap(), packed.sha256);
                assert_eq!(std::fs::metadata(object).unwrap().len(), packed.bytes);
                packed.remove();
                assert_bounded_memory(before, "packing and upload");
            }
            "restore" => {
                let bytes = std::fs::metadata(&object).unwrap().len();
                let before = high_water_kib();
                let (url, server) = object_server(object, false, bytes);
                let result =
                    snapshot::restore(&url, &root.join("restored"), &root.join("restore-spool"))
                        .await
                        .unwrap();
                assert_eq!(result.bytes, bytes);
                assert_eq!(result.sha256, server.join().unwrap());
                assert_bounded_memory(before, "download and restore");
            }
            other => panic!("unknown isolated phase {other}"),
        }
    }

    #[test]
    fn large_snapshot_transfers_have_bounded_memory() {
        if let Ok(phase) = std::env::var(PHASE_ENV) {
            let root = PathBuf::from(std::env::var_os(ROOT_ENV).unwrap());
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(run_phase(&root, &phase));
            return;
        }

        let root = TempDir::new("bounded-transfer");
        std::fs::create_dir(root.path().join("source")).unwrap();
        let original = root.path().join("source/random.bin");
        let mut random = std::fs::File::open("/dev/urandom").unwrap();
        let mut file = std::fs::File::create(&original).unwrap();
        let mut chunk = [0_u8; CHUNK_BYTES];
        for _ in 0..FILE_BYTES / CHUNK_BYTES as u64 {
            random.read_exact(&mut chunk).unwrap();
            file.write_all(&chunk).unwrap();
        }
        file.flush().unwrap();
        drop(file);

        // Separate execs reset VmHWM and isolate allocator state, the runtime,
        // and environment from all other tests (and from the other phase).
        let module = module_path!().split_once("::").unwrap().1;
        let test = format!("{module}::large_snapshot_transfers_have_bounded_memory");
        for phase in ["upload", "restore"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &test, "--test-threads=1", "--nocapture"])
                .env(PHASE_ENV, phase)
                .env(ROOT_ENV, root.path())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "isolated {phase} failed: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(
                String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "isolated {phase} must actually execute the exact test"
            );
            print!("{}", String::from_utf8_lossy(&output.stdout));
        }
        let restored = root.path().join("restored/random.bin");
        assert_eq!(std::fs::metadata(&original).unwrap().len(), FILE_BYTES);
        assert_eq!(std::fs::metadata(&restored).unwrap().len(), FILE_BYTES);
        assert_eq!(hash_file(&original), hash_file(&restored));
    }
}

/// A save that runs out of time is dropped in the middle of its upload.
#[tokio::test]
async fn an_abandoned_upload_leaves_no_archive_behind() {
    let src = TempDir::new("abandoned-src");
    let spool = TempDir::new("abandoned-spool");
    std::fs::write(src.path().join("notes.txt"), b"unsaved").unwrap();
    // Accepts the upload and never answers.
    let store = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/save", store.local_addr().unwrap())
        .parse()
        .unwrap();
    let packed = archive::pack(src.path(), spool.path()).unwrap();
    assert_eq!(std::fs::read_dir(spool.path()).unwrap().count(), 1);

    let save = async move { snapshot::upload(&url, &packed).await };
    let limit = std::time::Duration::from_millis(300);
    assert!(tokio::time::timeout(limit, save).await.is_err());

    assert_eq!(std::fs::read_dir(spool.path()).unwrap().count(), 0);
}
