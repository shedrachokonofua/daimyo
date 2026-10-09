//! `daimyo-sidecar snapshot` and `daimyo-sidecar restore` (§11a.2).
//!
//! The engine cannot reach the sidecar's loopback, so snapshot is a
//! subcommand the engine runs through `pods/exec` into the sidecar container.
//! It packs `/workspace` into a tar.zst on the sidecar's own spool (an
//! emptyDir, never the workspace itself) and PUTs that file to the presigned
//! URL with a known `Content-Length`. Crossing the 5 GiB cap never starts the
//! upload. Restore is the session init container: it downloads a presigned
//! GET and extracts it into `/workspace`.

use std::path::{Path, PathBuf};

use daimyo_archive::MAX_WORKSPACE_BYTES;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::archive;
use crate::error::Error;

/// Default workspace the snapshot reads and restore writes.
pub const DEFAULT_WORKSPACE: &str = "/workspace";

/// Default directory the snapshot spools its archive into.
///
/// The launcher mounts an emptyDir here; the workspace mount is read-only.
pub const DEFAULT_SPOOL: &str = "/sidecar-spool";

/// Environment variable overriding [`DEFAULT_WORKSPACE`].
pub const WORKSPACE_ENV: &str = "DAIMYO_SIDECAR_WORKSPACE";

/// Environment variable overriding [`DEFAULT_SPOOL`].
pub const SPOOL_ENV: &str = "DAIMYO_SIDECAR_SPOOL";

/// What a snapshot reports once the object is stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotResult {
    /// Size of the uploaded archive, in bytes.
    pub bytes: u64,
    /// Lowercase hex SHA-256 of the uploaded bytes.
    pub sha256: String,
}

/// Runs `snapshot --url <presigned PUT> [--dir <path>]`.
///
/// Packs `dir` (default [`DEFAULT_WORKSPACE`]) and PUTs it. On success prints
/// `{bytes, sha256}` as one JSON line on stdout.
pub async fn snapshot_command(args: &[String]) -> Result<(), Error> {
    let (url, dir) = parse_url_dir(args, "snapshot")?;
    let packed = archive::pack(&dir, &spool_dir())?;
    if packed.bytes > MAX_WORKSPACE_BYTES {
        packed.remove();
        return Err(Error::TooLarge);
    }
    let result = SnapshotResult {
        bytes: packed.bytes,
        sha256: packed.sha256.clone(),
    };
    let uploaded = upload(&url, &packed).await;
    packed.remove();
    uploaded?;
    println!(
        "{}",
        serde_json::to_string(&result).map_err(|error| Error::Io {
            context: "encoding the snapshot result".to_owned(),
            source: std::io::Error::other(error),
        })?
    );

    Ok(())
}

/// Runs `restore --url <presigned GET> [--dir <path>]`.
///
/// `--dir` defaults to [`DEFAULT_WORKSPACE`]. The download is spooled under
/// [`spool_dir`] before it is extracted.
pub async fn restore_command(args: &[String]) -> Result<(), Error> {
    let (url, dir) = parse_url_dir(args, "restore")?;
    let result = restore(&url, &dir, &spool_dir()).await?;
    tracing::info!(
        bytes = result.bytes,
        sha256 = %result.sha256,
        dir = %dir.display(),
        "restored workspace"
    );
    Ok(())
}

/// `--url` is required; `--dir` defaults to [`workspace_dir`].
fn parse_url_dir(args: &[String], command: &str) -> Result<(Url, PathBuf), Error> {
    let mut url = None;
    let mut dir = None;
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--url" => url = rest.next().cloned(),
            "--dir" => dir = rest.next().cloned(),
            other => {
                return Err(Error::SnapshotRequest(format!(
                    "unknown {command} argument {other}"
                )));
            }
        }
    }
    let Some(url) = url else {
        return Err(Error::SnapshotRequest(format!(
            "{command} requires --url <presigned URL>"
        )));
    };
    let url: Url = url
        .parse()
        .map_err(|error: url::ParseError| Error::SnapshotRequest(error.to_string()))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(Error::SnapshotRequest(format!(
            "{command} url must be http(s)"
        )));
    }
    let dir = dir.map(PathBuf::from).unwrap_or_else(workspace_dir);
    Ok((url, dir))
}

/// PUTs `packed` to `url` with a known `Content-Length`.
///
/// The body is the file's bytes, not a chunked stream: a presigned single PUT
/// is signed without a payload hash, and MinIO rejects a chunked body
/// (`STREAMING-AWS4-HMAC-SHA256-PAYLOAD`) the signature did not name. The
/// spool already bounds the body at 5 GiB, so holding it once is the cost of
/// a length the signature can stand behind.
async fn upload(url: &Url, packed: &archive::Packed) -> Result<(), Error> {
    let bytes = tokio::fs::read(&packed.path)
        .await
        .map_err(|source| Error::Io {
            context: format!("reading {}", packed.path.display()),
            source,
        })?;
    let response = reqwest::Client::builder()
        .build()
        .map_err(|error| Error::Upload(error.to_string()))?
        .put(url.as_str())
        .header(http::header::CONTENT_TYPE, "application/zstd")
        .body(bytes)
        .send()
        .await
        .map_err(|error| Error::Upload(error.to_string()))?;
    if response.status().is_success() {
        Ok(())
    } else {
        let status = response.status();
        let detail = response.text().await.unwrap_or_default();
        Err(Error::Upload(format!(
            "presigned PUT returned {status}: {detail}"
        )))
    }
}

/// Downloads `url`, checks it is a tar.zst that stays inside `dir`, and extracts it.
///
/// The download lands in `spool_dir` first so a failed download never touches
/// `dir`, and so the extract sees a complete file.
pub async fn restore(url: &Url, dir: &Path, spool_dir: &Path) -> Result<SnapshotResult, Error> {
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(Error::SnapshotRequest(
            "restore url must be http(s)".to_owned(),
        ));
    }
    std::fs::create_dir_all(spool_dir).map_err(|source| Error::Io {
        context: "creating the restore spool directory".to_owned(),
        source,
    })?;
    let spool = spool_dir.join(format!("restore-{}.tar.zst", std::process::id()));
    let outcome = download_and_unpack(url, dir, &spool).await;
    let _ = std::fs::remove_file(&spool);
    outcome
}

async fn download_and_unpack(url: &Url, dir: &Path, spool: &Path) -> Result<SnapshotResult, Error> {
    let response = reqwest::Client::builder()
        .build()
        .map_err(|error| Error::Upload(error.to_string()))?
        .get(url.as_str())
        .send()
        .await
        .map_err(|error| Error::Upload(error.to_string()))?;
    if !response.status().is_success() {
        return Err(Error::Upload(format!(
            "presigned GET returned {}",
            response.status()
        )));
    }
    let mut stream = response.bytes_stream();
    let mut file = tokio::fs::File::create(spool)
        .await
        .map_err(|source| Error::Io {
            context: format!("creating {}", spool.display()),
            source,
        })?;
    let mut hasher = sha2::Sha256::new();
    let mut bytes: u64 = 0;
    use futures_util::StreamExt;
    use sha2::Digest;
    use tokio::io::AsyncWriteExt;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| Error::Upload(error.to_string()))?;
        bytes = bytes.saturating_add(chunk.len() as u64);
        if bytes > MAX_WORKSPACE_BYTES {
            return Err(Error::TooLarge);
        }
        hasher.update(&chunk);
        file.write_all(&chunk).await.map_err(|source| Error::Io {
            context: "writing the restore download".to_owned(),
            source,
        })?;
    }
    file.flush().await.map_err(|source| Error::Io {
        context: "flushing the restore download".to_owned(),
        source,
    })?;
    drop(file);
    // unpack is synchronous and walks the tree; keep it off the runtime's
    // budget by running it as blocking work.
    let spool = spool.to_path_buf();
    let dir = dir.to_path_buf();
    tokio::task::spawn_blocking(move || archive::unpack(&spool, &dir))
        .await
        .map_err(|error| Error::Io {
            context: "extracting the workspace".to_owned(),
            source: std::io::Error::other(error),
        })??;
    Ok(SnapshotResult {
        bytes,
        sha256: hex::encode(hasher.finalize()),
    })
}

/// `DAIMYO_SIDECAR_WORKSPACE`, else [`DEFAULT_WORKSPACE`].
pub fn workspace_dir() -> PathBuf {
    std::env::var_os(WORKSPACE_ENV)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_WORKSPACE))
}

/// `DAIMYO_SIDECAR_SPOOL`, else [`DEFAULT_SPOOL`].
pub fn spool_dir() -> PathBuf {
    std::env::var_os(SPOOL_ENV)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_SPOOL))
}
