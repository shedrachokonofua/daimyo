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
    /// Files that changed while packing the crash-consistent snapshot.
    #[serde(default)]
    pub changed_files: u64,
    /// Present only when the committed recovery point stayed fixed throughout
    /// packing and upload. Old sidecars and unavailable journals prove nothing.
    #[serde(default)]
    pub journal_position: Option<daimyo_archive::journal::JournalPosition>,
}

/// Runs `snapshot --url <presigned PUT> [--dir <path>]`.
///
/// Packs `dir` (default [`DEFAULT_WORKSPACE`]) and PUTs it. On success prints
/// `{bytes, sha256, changed_files, journal_position}` as one JSON line on stdout.
pub async fn snapshot_command(args: &[String]) -> Result<(), Error> {
    let (url, dir) = parse_url_dir(args, "snapshot")?;
    let before = committed_position().await;
    let packed = archive::pack(&dir, &spool_dir())?;
    if packed.bytes > MAX_WORKSPACE_BYTES {
        packed.remove();
        return Err(Error::TooLarge);
    }
    let mut result = SnapshotResult {
        bytes: packed.bytes,
        sha256: packed.sha256.clone(),
        changed_files: packed.changed_files.len() as u64,
        journal_position: None,
    };
    let uploaded = upload(&url, &packed).await;
    packed.remove();
    uploaded?;
    let after = committed_position().await;
    result.journal_position = stable_position(before, after);
    println!(
        "{}",
        serde_json::to_string(&result).map_err(|error| Error::Io {
            context: "encoding the snapshot result".to_owned(),
            source: std::io::Error::other(error),
        })?
    );

    Ok(())
}

async fn committed_position() -> Option<daimyo_archive::journal::JournalPosition> {
    committed_position_at("http://127.0.0.1:15000/journal/position").await
}

async fn committed_position_at(endpoint: &str) -> Option<daimyo_archive::journal::JournalPosition> {
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(2))
        .build()
        .ok()?
        .get(endpoint)
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json::<Option<daimyo_archive::journal::JournalPosition>>()
        .await
        .ok()?
}

fn stable_position(
    before: Option<daimyo_archive::journal::JournalPosition>,
    after: Option<daimyo_archive::journal::JournalPosition>,
) -> Option<daimyo_archive::journal::JournalPosition> {
    before.filter(|position| after.as_ref() == Some(position))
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
/// A presigned single PUT must not use chunked transfer encoding: MinIO
/// rejects a streaming signature the presigned URL did not name. Stream the
/// spool file with its known length, keeping memory independent of its size.
pub async fn upload(url: &Url, packed: &archive::Packed) -> Result<(), Error> {
    let file = tokio::fs::File::open(&packed.path)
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
        .header(http::header::CONTENT_LENGTH, packed.bytes)
        .body(reqwest::Body::wrap_stream(
            tokio_util::io::ReaderStream::new(file),
        ))
        .send()
        .await
        .map_err(|error| Error::Upload(error.to_string()))?;
    if response.status().is_success() {
        Ok(())
    } else {
        let status = response.status();
        Err(Error::Upload(format!("presigned PUT returned {status}")))
    }
}

/// Downloads `url`, checks it is a tar.zst that stays inside `dir`, and extracts it.
///
/// Streams the HTTP body directly through zstd and tar into `dir` over a
/// bounded in-memory channel, avoiding a full spool write/read cycle over
/// Kata `virtio-fs` while keeping memory bounded independent of archive size.
pub async fn restore(url: &Url, dir: &Path, _spool_dir: &Path) -> Result<SnapshotResult, Error> {
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(Error::SnapshotRequest(
            "restore url must be http(s)".to_owned(),
        ));
    }
    download_and_unpack(url, dir).await
}

/// Bounded streaming bridge from an async HTTP chunk producer into synchronous
/// `std::io::Read` (zstd + tar unpack on a blocking thread).
struct ChannelReader {
    rx: tokio::sync::mpsc::Receiver<Result<bytes::Bytes, String>>,
    buf: bytes::Bytes,
}

impl std::io::Read for ChannelReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        while self.buf.is_empty() {
            match self.rx.blocking_recv() {
                Some(Ok(chunk)) => self.buf = chunk,
                Some(Err(message)) => {
                    return Err(std::io::Error::other(message));
                }
                None => return Ok(0),
            }
        }
        let n = out.len().min(self.buf.len());
        out[..n].copy_from_slice(&self.buf[..n]);
        let _ = self.buf.split_to(n);
        Ok(n)
    }
}

async fn download_and_unpack(url: &Url, dir: &Path) -> Result<SnapshotResult, Error> {
    use futures_util::StreamExt;
    use sha2::Digest;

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
    if response
        .content_length()
        .is_some_and(|length| length > MAX_WORKSPACE_BYTES)
    {
        return Err(Error::TooLarge);
    }

    // 16 chunks keeps memory bounded (~1-2 MiB) while overlapping network I/O
    // with zstd decompression and filesystem extraction.
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, String>>(16);
    let dest = dir.to_path_buf();
    let unpack_handle = tokio::task::spawn_blocking(move || {
        let mut reader = ChannelReader {
            rx,
            buf: bytes::Bytes::new(),
        };
        let result = archive::unpack_reader(&mut reader, &dest);
        // Drain any remaining chunks after a clean unpack so the producer does
        // not mistake zstd's frame-end stop for an unpack error.
        if result.is_ok() {
            while let Some(item) = reader.rx.blocking_recv() {
                if let Err(message) = item {
                    return Err(Error::Upload(message));
                }
            }
        }
        result
    });

    let mut stream = response.bytes_stream();
    let mut hasher = sha2::Sha256::new();
    let mut bytes: u64 = 0;
    let mut stream_err: Option<Error> = None;
    while let Some(next) = stream.next().await {
        let chunk = match next {
            Ok(chunk) => chunk,
            Err(error) => {
                let message = error.to_string();
                let _ = tx.send(Err(message.clone())).await;
                stream_err = Some(Error::Upload(message));
                break;
            }
        };
        if chunk.is_empty() {
            continue;
        }
        bytes = bytes.saturating_add(chunk.len() as u64);
        if bytes > MAX_WORKSPACE_BYTES {
            let _ = tx
                .send(Err("workspace archive exceeds maximum size".to_owned()))
                .await;
            stream_err = Some(Error::TooLarge);
            break;
        }
        hasher.update(&chunk);
        if tx.send(Ok(chunk)).await.is_err() {
            // The unpack task already failed and dropped its receiver.
            break;
        }
    }
    drop(tx);

    let unpack_result = unpack_handle.await.map_err(|error| Error::Io {
        context: "extracting the workspace".to_owned(),
        source: std::io::Error::other(error),
    })?;
    if let Some(error) = stream_err {
        return Err(error);
    }
    unpack_result?;

    Ok(SnapshotResult {
        bytes,
        sha256: hex::encode(hasher.finalize()),
        changed_files: 0,
        journal_position: None,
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

#[cfg(test)]
mod watermark_tests {
    use super::*;
    use daimyo_archive::journal::JournalPosition;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn sample_pair(bodies: [String; 2]) -> Option<JournalPosition> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/journal/position", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for body in bodies {
                let (mut connection, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 1024];
                let mut used = 0;
                loop {
                    assert!(
                        used < request.len(),
                        "test request headers exceed bounded buffer"
                    );
                    let received = connection.read(&mut request[used..]).await.unwrap();
                    assert!(received > 0, "test request ended before complete headers");
                    used += received;
                    if request[..used].windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                        break;
                    }
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                connection.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let before = committed_position_at(&endpoint).await;
        let after = committed_position_at(&endpoint).await;
        server.await.unwrap();
        stable_position(before, after)
    }

    #[tokio::test]
    async fn stable_committed_samples_prove_snapshot_coverage() {
        let position = JournalPosition {
            last_sequence: 9,
            generation: 2,
            increments: 1,
            base_sha256: "base-sha".to_owned(),
            state_lineage: vec!["base".to_owned(), "inc-1".to_owned()],
        };
        let body = serde_json::to_string(&position).unwrap();
        assert_eq!(sample_pair([body.clone(), body]).await, Some(position));
    }

    #[tokio::test]
    async fn state_only_commit_during_snapshot_invalidates_watermark() {
        let before = JournalPosition {
            last_sequence: 9,
            generation: 2,
            increments: 1,
            base_sha256: "base-sha".to_owned(),
            state_lineage: vec!["base".to_owned(), "inc-1".to_owned()],
        };
        let mut after = before.clone();
        after.increments = 2;
        after.state_lineage.push("inc-2".to_owned());
        assert_eq!(
            sample_pair([
                serde_json::to_string(&before).unwrap(),
                serde_json::to_string(&after).unwrap(),
            ])
            .await,
            None
        );
    }

    #[tokio::test]
    async fn absent_or_invalid_journal_samples_never_prove_coverage() {
        assert_eq!(
            sample_pair(["null".to_owned(), "null".to_owned()]).await,
            None
        );
        assert_eq!(
            sample_pair(["invalid JSON".to_owned(), "null".to_owned()]).await,
            None
        );
        let legacy: SnapshotResult = serde_json::from_str(r#"{"bytes":1,"sha256":"abc"}"#).unwrap();
        assert_eq!(legacy.journal_position, None);
        assert_eq!(legacy.changed_files, 0);
    }

    #[test]
    fn snapshot_result_preserves_changed_file_count() {
        let result: SnapshotResult =
            serde_json::from_str(r#"{"bytes":1,"sha256":"abc","changed_files":3}"#).unwrap();
        assert_eq!(result.changed_files, 3);
        let encoded = serde_json::to_string(&result).unwrap();
        assert_eq!(
            serde_json::from_str::<SnapshotResult>(&encoded).unwrap(),
            result
        );
    }
}
