//! `POST /snapshot` and `daimyo-sidecar restore` (§11a.2).
//!
//! The snapshot packs `/workspace` into a tar.zst on the sidecar's own spool
//! (an emptyDir, never the workspace itself), then PUTs that file to the
//! presigned URL with a known `Content-Length`. Crossing the 5 GiB cap deletes
//! the spool and never starts the upload, so no object is left behind.

use std::path::{Path, PathBuf};

use bytes::Bytes;
use daimyo_archive::MAX_WORKSPACE_BYTES;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use serde::{Deserialize, Serialize};

use url::Url;

use crate::archive::{self, Packed};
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

/// What `POST /snapshot` returns once the object is stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotResult {
    /// Size of the uploaded archive, in bytes.
    pub bytes: u64,
    /// Lowercase hex SHA-256 of the uploaded bytes.
    pub sha256: String,
}

/// Body of `POST /snapshot`.
#[derive(Debug, Deserialize)]
struct SnapshotRequest {
    /// Presigned PUT URL the archive is written to.
    url: String,
}
/// Runs `restore --url <presigned GET> --dir <path>`.
///
/// `--dir` defaults to [`DEFAULT_WORKSPACE`]. The download is spooled under
/// [`spool_dir`] before it is extracted.
pub async fn restore_command(args: &[String]) -> Result<(), Error> {
    let mut url = None;
    let mut dir = None;
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--url" => url = rest.next().cloned(),
            "--dir" => dir = rest.next().cloned(),
            other => {
                return Err(Error::SnapshotRequest(format!(
                    "unknown restore argument {other}"
                )));
            }
        }
    }
    let Some(url) = url else {
        return Err(Error::SnapshotRequest(
            "restore requires --url <presigned GET>".to_owned(),
        ));
    };
    let url: Url = url
        .parse()
        .map_err(|error: url::ParseError| Error::SnapshotRequest(error.to_string()))?;
    let dir = dir.map(PathBuf::from).unwrap_or_else(workspace_dir);
    let result = restore(&url, &dir, &spool_dir()).await?;
    tracing::info!(
        bytes = result.bytes,
        sha256 = %result.sha256,
        dir = %dir.display(),
        "restored workspace"
    );
    Ok(())
}

/// Handles `POST /snapshot` on the readiness listener, or `None` for other paths.
///
/// `workspace` is the directory to archive. `spool_dir` is the sidecar's own
/// writable emptyDir; the packed archive is removed before this returns.
pub async fn handle(
    workspace: &Path,
    spool_dir: &Path,
    request: Request<Incoming>,
) -> Result<Option<Response<Full<Bytes>>>, Error> {
    if request.method() != http::Method::POST || request.uri().path() != "/snapshot" {
        return Ok(None);
    }
    let body = request
        .into_body()
        .collect()
        .await
        .map_err(|source| Error::Io {
            context: "reading the snapshot request".to_owned(),
            source: std::io::Error::other(source),
        })?
        .to_bytes();
    let parsed: SnapshotRequest = serde_json::from_slice(&body)
        .map_err(|source| Error::SnapshotRequest(source.to_string()))?;
    let url: Url = parsed
        .url
        .parse()
        .map_err(|error: url::ParseError| Error::SnapshotRequest(error.to_string()))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Ok(Some(json_error(
            StatusCode::BAD_REQUEST,
            "snapshot url must be http(s)",
        )));
    }

    let packed = match archive::pack(workspace, spool_dir) {
        Ok(packed) => packed,
        Err(Error::TooLarge) => {
            return Ok(Some(json_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "workspace archive exceeds 5 GiB",
            )));
        }
        Err(error) => return Err(error),
    };
    if packed.bytes > MAX_WORKSPACE_BYTES {
        packed.remove();
        return Ok(Some(json_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "workspace archive exceeds 5 GiB",
        )));
    }

    let result = upload(&url, &packed).await;
    packed.remove();
    match result {
        Ok(()) => {
            let body = SnapshotResult {
                bytes: packed.bytes,
                sha256: packed.sha256,
            };
            Ok(Some(json_ok(&body)?))
        }
        Err(error) => {
            tracing::warn!(%error, "snapshot upload failed");
            Ok(Some(json_error(
                StatusCode::BAD_GATEWAY,
                "snapshot upload failed",
            )))
        }
    }
}

/// PUTs `packed` to `url` with a known `Content-Length`.
///
/// The body is the file's bytes, not a chunked stream: a presigned single PUT
/// is signed without a payload hash, and MinIO rejects a chunked body
/// (`STREAMING-AWS4-HMAC-SHA256-PAYLOAD`) the signature did not name. The
/// spool already bounds the body at 5 GiB, so holding it once is the cost of
/// a length the signature can stand behind.
async fn upload(url: &Url, packed: &Packed) -> Result<(), Error> {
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

fn json_ok(body: &SnapshotResult) -> Result<Response<Full<Bytes>>, Error> {
    let bytes = serde_json::to_vec(body).map_err(|error| Error::Io {
        context: "encoding the snapshot response".to_owned(),
        source: std::io::Error::other(error),
    })?;
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(bytes)))
        .expect("static response is valid"))
}

fn json_error(status: StatusCode, message: &'static str) -> Response<Full<Bytes>> {
    let body = serde_json::json!({ "error": message });
    Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("static response is valid")
}
