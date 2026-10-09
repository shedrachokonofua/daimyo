//! Snapshot and restore against the dev S3, plus tar path checks.
//!
//! `DAIMYO_TEST_S3_URL` (default `http://127.0.0.1:9000`) and the dev bucket
//! `daimyo-dev` must be reachable. Each test uses its own session key.

use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;

use daimyo_archive::{SessionWorkspace, session_workspace_key};
use daimyo_types::contract::ports;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};

use http_body_util::{BodyExt, Full};
use hyper::{Request, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use sha2::{Digest, Sha256};

use crate::archive::{self, MAX_ARCHIVE_BYTES};
use crate::config::SidecarConfig;
use crate::server;
use crate::snapshot::{self, SnapshotResult};
use crate::test_support::SERVER;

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
    let script = root.join("run.sh");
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

fn grants() -> GrantsFile {
    GrantsFile::new(
        "01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
        vec![IssuedGrant::Model {
            name: "primary".to_owned(),
            upstream: "http://127.0.0.1:9".parse().unwrap(),
            token: SecretString::new("unused"),
        }],
    )
}

fn client() -> Client<HttpConnector, Full<bytes::Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

#[tokio::test]
async fn snapshot_then_restore_round_trips_modes_symlink_and_a_large_file() {
    let _guard = SERVER.lock().await;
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

    // SAFETY: the test process is the only writer of these vars, and the
    // server lock keeps other sidecar tests from running alongside.
    unsafe {
        std::env::set_var(snapshot::WORKSPACE_ENV, src.path());
        std::env::set_var(snapshot::SPOOL_ENV, spool.path());
    }
    let config = SidecarConfig::from_grants(grants()).unwrap();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let server_shutdown = shutdown.clone();
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(server::serve(config, server_shutdown))
    });
    let ready = format!("http://127.0.0.1:{}/readyz", ports::READINESS);
    for _ in 0..100 {
        if client()
            .get(ready.parse::<http::Uri>().unwrap())
            .await
            .ok()
            .is_some_and(|response| response.status() == StatusCode::OK)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let request = Request::builder()
        .method("POST")
        .uri(format!("http://127.0.0.1:{}/snapshot", ports::READINESS))
        .body(Full::new(bytes::Bytes::from(
            serde_json::json!({ "url": put.as_str() }).to_string(),
        )))
        .unwrap();
    let response = client().request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let result: SnapshotResult = serde_json::from_slice(&body).unwrap();
    assert!(result.bytes > 0);
    assert_eq!(result.sha256.len(), 64);

    shutdown.cancel();
    thread.join().unwrap().unwrap();

    let get = workspace()
        .presign_get(BUCKET, &key, daimyo_archive::DEFAULT_PRESIGN_TTL)
        .await
        .unwrap();
    snapshot::restore(&get, restored.path(), spool.path())
        .await
        .unwrap();

    let script = restored.path().join("run.sh");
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
