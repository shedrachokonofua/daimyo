//! Fetches initial and live file inputs for the agent's `/workspace/inputs` (§11c.2).
//!
//! The engine passes a list of presigned GETs and the relative path each
//! lands at. Every path is checked to stay inside the destination, so a
//! `..` segment cannot write elsewhere in the workspace.
//! Initial fetches use the CLI's `--dir`; live delivery writes only beneath
//! `/live-workspace/inputs`, through a disjoint alias of the whole workspace.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::os::fd::OwnedFd;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use daimyo_types::file_sets::{VerifiedFileSetEntry, file_set_index_digest};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use rustix::fs::{AtFlags, Mode, OFlags};
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use url::Url;

use crate::error::Error;

const MAX_BYTES: u64 = 1024 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(5 * 60);
/// Maximum concurrent presigned GET downloads during initial/live input fetch.
const FETCH_CONCURRENCY: usize = 16;
static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

#[derive(serde::Serialize)]
struct FileResult {
    path: String,
    bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// Shares the journal's loopback-only HTTP surface; no separate credentials.
pub async fn serve<B>(request: Request<B>) -> Response<Full<Bytes>>
where
    B: hyper::body::Body<Data = Bytes>,
{
    let dir = live_inputs_dir();
    serve_at(request, &dir, MAX_BYTES, TIMEOUT).await
}

fn live_inputs_dir() -> PathBuf {
    if let Ok(explicit) = std::env::var("DAIMYO_LIVE_INPUTS_DIR")
        && !explicit.is_empty()
    {
        return PathBuf::from(explicit);
    }
    let dedicated = Path::new("/live-inputs");
    if dedicated.exists() {
        return dedicated.to_path_buf();
    }
    PathBuf::from("/live-workspace/inputs")
}

async fn serve_at<B>(
    request: Request<B>,
    dir: &Path,
    limit: u64,
    timeout: Duration,
) -> Response<Full<Bytes>>
where
    B: hyper::body::Body<Data = Bytes>,
{
    if request.method() != Method::POST {
        return json_response(
            StatusCode::METHOD_NOT_ALLOWED,
            serde_json::json!({"error": "POST required"}),
        );
    }
    let deadline = Instant::now() + timeout;
    let body = match tokio::time::timeout_at(deadline, request.into_body().collect()).await {
        Ok(Ok(body)) => body.to_bytes(),
        Ok(Err(_)) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                serde_json::json!({"error": "unreadable body"}),
            );
        }
        Err(_) => {
            return json_response(
                StatusCode::REQUEST_TIMEOUT,
                serde_json::json!({"error": "input request timed out"}),
            );
        }
    };
    let payload = match InputsPayload::parse_bytes(&body) {
        Ok(payload) => payload,
        Err(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                serde_json::json!({"error": "expected input list of {url,path} or inputs envelope"}),
            );
        }
    };
    if let Err(err) = apply_prune(dir, &payload) {
        return json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            serde_json::json!({"error": format!("pruning stale inputs failed: {err}")}),
        );
    }
    let client = reqwest::Client::new();
    let remaining = Arc::new(AtomicU64::new(limit));
    let needs_root = !payload.files.is_empty() || !payload.verified_slots.is_empty();
    let root = if !needs_root {
        Ok(None)
    } else {
        open_inputs_root(dir).map(|fd| Some(Arc::new(fd)))
    };
    use futures_util::StreamExt;
    let indexed = futures_util::stream::iter(payload.files.iter().cloned().enumerate())
        .map(|(index, file)| {
            let client = client.clone();
            let remaining = remaining.clone();
            let root = root.clone();
            async move {
                let result = match root {
                    Ok(Some(root)) => {
                        fetch_atomic(&client, &file, &root, &remaining, deadline).await
                    }
                    Ok(None) => Ok(FetchedFile {
                        bytes: 0,
                        sha256: String::new(),
                    }),
                    Err(message) => Err(Error::SnapshotRequest(message)),
                };
                match result {
                    Ok(fetched) => (
                        index,
                        FileResult {
                            path: file.path.clone(),
                            bytes: fetched.bytes,
                            error: None,
                        },
                        Some((file, fetched)),
                    ),
                    Err(error) => (
                        index,
                        FileResult {
                            path: file.path,
                            bytes: 0,
                            error: Some(error.to_string()),
                        },
                        None,
                    ),
                }
            }
        })
        .buffer_unordered(FETCH_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    let mut ordered = indexed;
    ordered.sort_by_key(|(index, _, _)| *index);
    let mut results = Vec::with_capacity(ordered.len());
    let mut verified_fetched = Vec::new();
    let mut any_error = false;
    for (_, result, fetched) in ordered {
        if result.error.is_some() {
            any_error = true;
        }
        if let Some(pair) = fetched {
            verified_fetched.push(pair);
        }
        results.push(result);
    }
    if any_error {
        // Never leave partial unverified slot contents visible on verification failure.
        for slot in &payload.verified_slots {
            let _ = remove_slot_dir(dir, &slot.slot);
        }
        return json_response(StatusCode::OK, serde_json::json!({"files": results}));
    }
    if let Err(err) =
        verify_slots_and_materialize_empty(dir, &payload.verified_slots, &verified_fetched)
    {
        for slot in &payload.verified_slots {
            let _ = remove_slot_dir(dir, &slot.slot);
        }
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            serde_json::json!({
                "error": format!("availability hold: {err}"),
                "availabilityHold": true,
            }),
        );
    }
    json_response(StatusCode::OK, serde_json::json!({"files": results}))
}

fn json_response(status: StatusCode, body: serde_json::Value) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("static response is valid")
}

/// One file to fetch.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InputFile {
    /// A presigned GET for the object.
    pub url: Url,
    /// Where it lands, relative to the inputs directory.
    pub path: String,
    /// When the object's content was written, in Unix seconds: the file's
    /// modification time, so a memory mount shows how old each document is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified: Option<i64>,
    /// Expected lowercase hex SHA-256 of the downloaded bytes (§8.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// Expected exact byte size of the downloaded bytes (§8.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// Verified file-set destination slot root (e.g. `<assignment>/<slot>`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<String>,
    /// Relative path inside the file set (for §4.2 index digest verification).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_path: Option<String>,
    /// Media type inside the file set (for §4.2 index digest verification).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media: Option<String>,
}

/// Expected §4.2 index digest and entry count for one staged file-set slot (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedSlotSpec {
    /// Destination slot directory relative to `/workspace/inputs`.
    pub slot: String,
    /// Expected §4.2 canonical SHA-256 digest of the slot's sorted entries.
    pub index_digest: String,
    /// Expected number of entries staged into this slot.
    pub expected_count: usize,
}

/// Inputs wire payload supporting both legacy `[InputFile]` lists and verified
/// file-set envelopes with stale-slot pruning (§8.6).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InputsPayload {
    /// Files to fetch and verify.
    #[serde(default)]
    pub files: Vec<InputFile>,
    /// When `true`, prune all pre-existing entries in the inputs root before
    /// staging so stale assignment slots become unreachable (§8.6).
    #[serde(default)]
    pub prune_stale: bool,
    /// Specific stale file-set slot directories (relative to the inputs root)
    /// to remove before staging without touching sibling legacy inputs (§8.6).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prune_slots: Vec<String>,
    /// File-set slots whose §4.2 index digest must verify after download (§8.6).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verified_slots: Vec<VerifiedSlotSpec>,
}

impl InputsPayload {
    /// Parses either a legacy JSON array of [`InputFile`] or an [`InputsPayload`] object.
    pub fn parse_str(raw: &str) -> std::result::Result<Self, Error> {
        Self::parse_bytes(raw.as_bytes())
    }

    /// Parses either a legacy JSON array of [`InputFile`] or an [`InputsPayload`] object.
    pub fn parse_bytes(raw: &[u8]) -> std::result::Result<Self, Error> {
        let value: serde_json::Value = serde_json::from_slice(raw)
            .map_err(|error| Error::SnapshotRequest(error.to_string()))?;
        Self::parse_value(value)
    }

    /// Parses from a JSON value.
    pub fn parse_value(value: serde_json::Value) -> std::result::Result<Self, Error> {
        if value.is_array() {
            let files: Vec<InputFile> = serde_json::from_value(value)
                .map_err(|error| Error::SnapshotRequest(error.to_string()))?;
            Ok(Self {
                files,
                prune_stale: false,
                prune_slots: Vec::new(),
                verified_slots: Vec::new(),
            })
        } else {
            serde_json::from_value(value).map_err(|error| Error::SnapshotRequest(error.to_string()))
        }
    }
}

/// Runs initial `inputs (--list <json> | --list-file <path>) --dir <path>` or
/// live `inputs --live --list <json>`.
pub async fn inputs_command(args: &[String]) -> std::result::Result<(), Error> {
    // Old images reject --live in their existing parser before doing any I/O.
    if args.first().is_some_and(|arg| arg == "--live") {
        return live_inputs_command(&args[1..]).await;
    }
    let (list, dir) = parse(args)?;
    let payload = InputsPayload::parse_str(&list)?;
    fetch_payload(&payload, &dir).await?;
    tracing::info!(
        count = payload.files.len(),
        slots = payload.verified_slots.len(),
        dir = %dir.display(),
        "fetched file inputs"
    );
    Ok(())
}

/// Fetches a legacy slice of files into `dir`.
pub async fn fetch_all(files: &[InputFile], dir: &Path) -> std::result::Result<(), Error> {
    let payload = InputsPayload {
        files: files.to_vec(),
        prune_stale: false,
        prune_slots: Vec::new(),
        verified_slots: Vec::new(),
    };
    fetch_payload(&payload, dir).await
}

/// Fetches and verifies every file and file-set slot in `payload` into `dir`
/// under the per-delivery byte and time budget, pruning stale slots when
/// requested and cleaning up on any verification failure (§11c.2, §8.6).
pub async fn fetch_payload(payload: &InputsPayload, dir: &Path) -> std::result::Result<(), Error> {
    apply_prune(dir, payload)?;
    if payload.files.is_empty() && payload.verified_slots.is_empty() {
        return Ok(());
    }
    let root = Arc::new(open_inputs_root(dir).map_err(Error::SnapshotRequest)?);
    let client = reqwest::Client::new();
    let remaining = Arc::new(AtomicU64::new(MAX_BYTES));
    let deadline = Instant::now() + TIMEOUT;
    use futures_util::StreamExt;
    let results = futures_util::stream::iter(payload.files.iter().cloned())
        .map(|file| {
            let client = client.clone();
            let remaining = remaining.clone();
            let root = root.clone();
            async move {
                let fetched = fetch_atomic(&client, &file, &root, &remaining, deadline).await?;
                Ok::<_, Error>((file, fetched))
            }
        })
        .buffer_unordered(FETCH_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    let mut verified_fetched = Vec::with_capacity(results.len());
    for res in results {
        match res {
            Ok(pair) => verified_fetched.push(pair),
            Err(err) => {
                for slot in &payload.verified_slots {
                    let _ = remove_slot_dir(dir, &slot.slot);
                }
                if !payload.verified_slots.is_empty()
                    && !err.to_string().contains("availability hold:")
                {
                    return Err(Error::SnapshotRequest(format!("availability hold: {err}")));
                }
                return Err(err);
            }
        }
    }
    if let Err(err) =
        verify_slots_and_materialize_empty(dir, &payload.verified_slots, &verified_fetched)
    {
        for slot in &payload.verified_slots {
            let _ = remove_slot_dir(dir, &slot.slot);
        }
        return Err(Error::SnapshotRequest(format!("availability hold: {err}")));
    }
    Ok(())
}

/// Parses a JSON input list or envelope passed inline (`list`) or on disk
/// (`list_file`, optionally `.zst` compressed).
pub(crate) fn load_payload_arg(
    list: Option<&str>,
    list_file: Option<&str>,
) -> std::result::Result<InputsPayload, Error> {
    let raw = match (list, list_file) {
        (Some(list), None) => list.to_owned(),
        (None, Some(path)) => read_list(Path::new(path))?,
        (None, None) => {
            return Err(Error::SnapshotRequest("inputs requires --list".to_owned()));
        }
        (Some(_), Some(_)) => {
            return Err(Error::SnapshotRequest(
                "inputs takes --list or --list-file, not both".to_owned(),
            ));
        }
    };
    InputsPayload::parse_str(&raw)
}

/// Forwards `inputs --live --list <json>` to the guest's loopback sidecar.
/// Prints `{status,body}` even for HTTP errors; only transport/protocol failures exit nonzero.
async fn live_inputs_command(args: &[String]) -> Result<(), Error> {
    let list = match args {
        [flag, list] if flag == "--list" => list,
        _ => {
            return Err(Error::SnapshotRequest(
                "delivering inputs: expected --list <json>".to_owned(),
            ));
        }
    };
    let result = deliver_inputs_at(list, "http://127.0.0.1:15000/inputs").await?;
    println!("{result}");
    Ok(())
}

async fn deliver_inputs_at(list: &str, endpoint: &str) -> Result<serde_json::Value, Error> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(310))
        .build()
        .map_err(|error| {
            Error::SnapshotRequest(format!("delivering inputs: {}", error.without_url()))
        })?;
    let response = client
        .post(endpoint)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(list.to_owned())
        .send()
        .await
        .map_err(|error| {
            Error::SnapshotRequest(format!("delivering inputs: {}", error.without_url()))
        })?;
    let status = response.status().as_u16();
    let body: serde_json::Value = response.json().await.map_err(|_| {
        Error::SnapshotRequest("delivering inputs: invalid JSON response".to_owned())
    })?;
    Ok(serde_json::json!({"status": status, "body": body}))
}

/// `--list` is the JSON list, or `--list-file` a file that holds it; `--dir`
/// is where the files land.
///
/// A list of a few hundred presigned URLs is longer than one argument may
/// be, so the launcher mounts such a list and names the file. A file whose
/// name ends `.zst` is zstd-compressed.
fn parse(args: &[String]) -> std::result::Result<(String, PathBuf), Error> {
    let mut list = None;
    let mut list_file = None;
    let mut dir = None;
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--list" => list = rest.next().cloned(),
            "--list-file" => list_file = rest.next().cloned(),
            "--dir" => dir = rest.next().cloned(),
            other => {
                return Err(Error::SnapshotRequest(format!(
                    "unknown inputs argument {other}"
                )));
            }
        }
    }
    let list = match (list, list_file) {
        (Some(list), None) => list,
        (None, Some(path)) => read_list(Path::new(&path))?,
        (None, None) => {
            return Err(Error::SnapshotRequest("inputs requires --list".to_owned()));
        }
        (Some(_), Some(_)) => {
            return Err(Error::SnapshotRequest(
                "inputs takes --list or --list-file, not both".to_owned(),
            ));
        }
    };
    let dir = dir.ok_or_else(|| Error::SnapshotRequest("inputs requires --dir".to_owned()))?;
    Ok((list, PathBuf::from(dir)))
}

/// Reads the JSON list a `--list-file` names, decompressing a `.zst` file.
fn read_list(path: &Path) -> std::result::Result<String, Error> {
    let unreadable = |error: &dyn std::fmt::Display| {
        Error::SnapshotRequest(format!(
            "reading the input list {}: {error}",
            path.display()
        ))
    };
    let bytes = std::fs::read(path).map_err(|error| unreadable(&error))?;
    let bytes = if path.extension().is_some_and(|extension| extension == "zst") {
        zstd::decode_all(bytes.as_slice()).map_err(|error| unreadable(&error))?
    } else {
        bytes
    };
    String::from_utf8(bytes).map_err(|error| unreadable(&error))
}

/// Ensures `dir` exists and opens it as a directory handle without following a
/// symlink at the final component (`inputs`).
fn open_inputs_root(dir: &Path) -> Result<OwnedFd, String> {
    std::fs::create_dir_all(dir).map_err(|error| format!("creating input directory: {error}"))?;
    rustix::fs::open(
        dir,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|error| format!("opening input directory: {error}"))
}

/// Validates `path` as a relative path with only normal components (no `/`, no
/// `..`, no empty segments) and returns its components.
fn safe_relative_components(path: &str) -> std::result::Result<Vec<OsString>, Error> {
    if path.is_empty() || path.starts_with('/') {
        return Err(Error::SnapshotRequest(format!(
            "input path {path:?} must be relative"
        )));
    }
    if path
        .split('/')
        .any(|segment| segment.is_empty() || segment == "..")
    {
        return Err(Error::SnapshotRequest(format!(
            "input path {path:?} escapes the inputs directory"
        )));
    }
    let mut parts = Vec::new();
    for component in Path::new(path).components() {
        match component {
            Component::Normal(part) => parts.push(part.to_os_string()),
            _ => {
                return Err(Error::SnapshotRequest(format!(
                    "input path {path:?} escapes the inputs directory"
                )));
            }
        }
    }
    if parts.is_empty() {
        return Err(Error::SnapshotRequest(format!(
            "input path {path:?} escapes the inputs directory"
        )));
    }
    Ok(parts)
}

/// Joins `path` onto `dir`, refusing anything that escapes `dir`.
#[cfg(test)]
fn safe_join(dir: &Path, path: &str) -> std::result::Result<PathBuf, Error> {
    let parts = safe_relative_components(path)?;
    let mut out = dir.to_path_buf();
    for part in parts {
        out.push(part);
    }
    Ok(out)
}

#[derive(Clone, Debug)]
struct FetchedFile {
    bytes: u64,
    sha256: String,
}

fn apply_prune(dir: &Path, payload: &InputsPayload) -> std::result::Result<(), Error> {
    if !payload.prune_slots.is_empty() {
        for slot in &payload.prune_slots {
            remove_slot_dir(dir, slot)?;
        }
    } else if payload.prune_stale {
        clear_directory_contents(dir)?;
    }
    Ok(())
}

#[cfg(test)]
std::thread_local! {
    /// Deterministic test hook fired right after opening a child directory fd
    /// during pruning (before `fchmod` and `Dir::read_from`), proving that
    /// replacing the path with a symlink at that window never redirects chmod
    /// or deletion to the symlink target.
    static BEFORE_DIR_MUTATION: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

fn open_existing_inputs_root(dir: &Path) -> std::result::Result<Option<OwnedFd>, Error> {
    match rustix::fs::open(
        dir,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => Ok(Some(fd)),
        Err(rustix::io::Errno::NOENT) => Ok(None),
        Err(rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR) => Err(Error::SnapshotRequest(
            "inputs dir is not a real directory".to_owned(),
        )),
        Err(err) => Err(Error::SnapshotRequest(format!("opening inputs dir: {err}"))),
    }
}

fn clear_directory_contents(dir: &Path) -> std::result::Result<(), Error> {
    let Some(root_fd) = open_existing_inputs_root(dir)? else {
        return Ok(());
    };
    clear_dir_fd(&root_fd)
}

/// Removes all children inside an already-opened directory fd using strictly
/// fd-relative `fchmod` / `openat(O_DIRECTORY | O_NOFOLLOW)` / `unlinkat`
/// operations so concurrent symlink replacement can never escape `dir_fd`.
fn clear_dir_fd(dir_fd: &OwnedFd) -> std::result::Result<(), Error> {
    use std::os::unix::ffi::OsStringExt;
    let _ = rustix::fs::fchmod(dir_fd, Mode::from_raw_mode(0o700));
    let dup_fd = dir_fd
        .try_clone()
        .map_err(|err| Error::SnapshotRequest(format!("duplicating inputs dir fd: {err}")))?;
    let mut names = Vec::new();
    let dir = rustix::fs::Dir::read_from(dup_fd)
        .map_err(|err| Error::SnapshotRequest(format!("reading inputs dir: {err}")))?;
    for entry in dir {
        let entry = match entry {
            Ok(entry) => entry,
            Err(rustix::io::Errno::NOENT) => continue,
            Err(err) => {
                return Err(Error::SnapshotRequest(format!(
                    "iterating inputs dir: {err}"
                )));
            }
        };
        let raw = entry.file_name().to_bytes();
        if raw == b"." || raw == b".." {
            continue;
        }
        names.push(OsString::from_vec(raw.to_vec()));
    }
    for name in names {
        remove_child_nofollow(dir_fd, name.as_os_str())?;
    }
    Ok(())
}

/// Atomically removes one child entry beneath `parent_fd` using fd-relative
/// `unlinkat` and `openat(O_DIRECTORY | O_NOFOLLOW)` + `fchmod`, never
/// following symlinks even under concurrent replacement.
fn remove_child_nofollow(
    parent_fd: &OwnedFd,
    name: &std::ffi::OsStr,
) -> std::result::Result<(), Error> {
    for _ in 0..8 {
        match rustix::fs::unlinkat(parent_fd, name, AtFlags::empty()) {
            Ok(()) | Err(rustix::io::Errno::NOENT) => return Ok(()),
            Err(rustix::io::Errno::ISDIR | rustix::io::Errno::PERM | rustix::io::Errno::ACCESS) => {
            }
            Err(err) => {
                return Err(Error::SnapshotRequest(format!(
                    "removing stale input: {err}"
                )));
            }
        }
        let child_fd = match rustix::fs::openat(
            parent_fd,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => fd,
            Err(rustix::io::Errno::NOENT) => return Ok(()),
            // Replaced concurrently by a symlink or non-directory; loop back to
            // unlink it directly without following.
            Err(rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR) => continue,
            Err(err) => {
                return Err(Error::SnapshotRequest(format!(
                    "opening stale slot dir: {err}"
                )));
            }
        };
        #[cfg(test)]
        BEFORE_DIR_MUTATION.with(|hook| {
            if let Some(cb) = hook.borrow_mut().take() {
                cb();
            }
        });
        clear_dir_fd(&child_fd)?;
        drop(child_fd);
        match rustix::fs::unlinkat(parent_fd, name, AtFlags::REMOVEDIR) {
            // `BUSY` occurs only if `name` is an active mountpoint whose
            // contents were just emptied above.
            Ok(()) | Err(rustix::io::Errno::NOENT | rustix::io::Errno::BUSY) => return Ok(()),
            // Swapped concurrently to a symlink/file or populated while rmdir raced.
            Err(
                rustix::io::Errno::NOTDIR | rustix::io::Errno::NOTEMPTY | rustix::io::Errno::EXIST,
            ) => continue,
            Err(err) => {
                return Err(Error::SnapshotRequest(format!(
                    "removing stale slot dir: {err}"
                )));
            }
        }
    }
    Err(Error::SnapshotRequest(
        "stale input entry changed concurrently during removal".to_owned(),
    ))
}

fn remove_slot_dir(dir: &Path, slot: &str) -> std::result::Result<(), Error> {
    let Some(mut cur_fd) = open_existing_inputs_root(dir)? else {
        return Ok(());
    };
    let parts = safe_relative_components(slot)?;
    let mut ancestors: Vec<(OwnedFd, OsString)> = Vec::new();
    for seg in &parts[..parts.len() - 1] {
        match rustix::fs::openat(
            &cur_fd,
            seg.as_os_str(),
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(next_fd) => {
                ancestors.push((cur_fd, seg.clone()));
                cur_fd = next_fd;
            }
            Err(rustix::io::Errno::NOENT) => return Ok(()),
            Err(rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR) => {
                return Err(Error::SnapshotRequest(format!(
                    "refusing to traverse non-directory or symlink while pruning slot {slot}"
                )));
            }
            Err(err) => {
                return Err(Error::SnapshotRequest(format!(
                    "inspecting stale slot {slot}: {err}"
                )));
            }
        }
    }
    let _ = rustix::fs::fchmod(&cur_fd, Mode::from_raw_mode(0o700));
    remove_child_nofollow(&cur_fd, parts.last().expect("non-empty slot").as_os_str())?;
    drop(cur_fd);
    // Clean up now-empty parent directories (e.g. `<assignment>/`) fd-relatively
    // without touching non-empty siblings.
    for (parent_fd, child_name) in ancestors.into_iter().rev() {
        if rustix::fs::unlinkat(&parent_fd, child_name.as_os_str(), AtFlags::REMOVEDIR).is_err() {
            break;
        }
    }
    Ok(())
}

fn verify_slots_and_materialize_empty(
    dir: &Path,
    slots: &[VerifiedSlotSpec],
    fetched: &[(InputFile, FetchedFile)],
) -> std::result::Result<(), String> {
    if slots.is_empty() {
        return Ok(());
    }
    let mut by_slot: BTreeMap<&str, Vec<VerifiedFileSetEntry>> = BTreeMap::new();
    for (file, actual) in fetched {
        let Some(slot) = file.slot.as_deref() else {
            continue;
        };
        let entry_path = file.entry_path.clone().unwrap_or_else(|| file.path.clone());
        let media = file
            .media
            .clone()
            .unwrap_or_else(|| "application/octet-stream".to_owned());
        by_slot.entry(slot).or_default().push(VerifiedFileSetEntry {
            path: entry_path,
            media,
            size: actual.bytes,
            sha256: actual.sha256.clone(),
        });
    }
    for spec in slots {
        let entries = by_slot.remove(spec.slot.as_str()).unwrap_or_default();
        if entries.len() != spec.expected_count {
            return Err(format!(
                "slot {:?} staged {} files, expected {}",
                spec.slot,
                entries.len(),
                spec.expected_count
            ));
        }
        let computed = file_set_index_digest(&entries);
        if computed != spec.index_digest {
            return Err(format!(
                "slot {:?} index digest mismatch: expected {}, computed {}",
                spec.slot, spec.index_digest, computed
            ));
        }
        // Materialize the slot directory even when the verified file set is empty.
        if entries.is_empty() {
            let parts = safe_relative_components(&spec.slot).map_err(|e| e.to_string())?;
            let root = open_inputs_root(dir)?;
            let _ = ensure_parent_dir(&root, &parts).map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

async fn fetch_atomic(
    client: &reqwest::Client,
    file: &InputFile,
    root: &OwnedFd,
    remaining: &AtomicU64,
    deadline: Instant,
) -> Result<FetchedFile, Error> {
    let parts = safe_relative_components(&file.path)?;
    match tokio::time::timeout_at(
        deadline,
        download_atomic(
            client,
            &file.url,
            root,
            &parts,
            &file.path,
            file.modified,
            file.sha256.as_deref(),
            file.size,
            remaining,
            deadline,
        ),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(Error::SnapshotRequest("input request timed out".to_owned())),
    }
}

/// Sets an open file handle's modification time to `unix_secs`, best effort:
/// setting it on the fd before `renameat` eliminates any path-based TOCTOU.
fn set_modified_fd(file: &std::fs::File, unix_secs: i64, label: &str) {
    let Ok(secs) = u64::try_from(unix_secs) else {
        return;
    };
    let time = std::time::UNIX_EPOCH + Duration::from_secs(secs);
    if let Err(error) = file.set_modified(time) {
        tracing::warn!(%error, path = %label, "a fetched file kept its download time");
    }
}

/// Removes the sibling temporary file beneath `dir` on errors, timeout, or cancellation.
struct Temporary {
    dir: OwnedFd,
    name: OsString,
    committed: bool,
}

impl Drop for Temporary {
    fn drop(&mut self) {
        if !self.committed {
            let _ = rustix::fs::unlinkat(&self.dir, &self.name, AtFlags::empty());
        }
    }
}

/// Walks/creates parent directories beneath `root` using `mkdirat` + `openat`
/// with `O_DIRECTORY | O_NOFOLLOW`, refusing any symlink component.
fn ensure_parent_dir(root: &OwnedFd, parents: &[OsString]) -> Result<OwnedFd, Error> {
    let mut dir = root
        .try_clone()
        .map_err(|error| Error::SnapshotRequest(format!("opening input directory: {error}")))?;
    for segment in parents {
        match rustix::fs::mkdirat(&dir, segment.as_os_str(), Mode::from_raw_mode(0o755)) {
            Ok(()) | Err(rustix::io::Errno::EXIST) => {}
            Err(error) => {
                return Err(Error::SnapshotRequest(format!(
                    "creating input directory: {error}"
                )));
            }
        }
        dir = rustix::fs::openat(
            &dir,
            segment.as_os_str(),
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|error| Error::SnapshotRequest(format!("opening input directory: {error}")))?;
    }
    Ok(dir)
}

/// Atomically deducts `length` from `remaining`, zeroing and failing if `length`
/// exceeds the remaining budget.
fn consume_budget(remaining: &AtomicU64, length: u64) -> Result<(), Error> {
    let mut current = remaining.load(Ordering::Relaxed);
    loop {
        if length > current {
            let _ =
                remaining.compare_exchange_weak(current, 0, Ordering::Relaxed, Ordering::Relaxed);
            return Err(Error::SnapshotRequest(
                "input byte limit exceeded".to_owned(),
            ));
        }
        match remaining.compare_exchange_weak(
            current,
            current - length,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return Ok(()),
            Err(observed) => current = observed,
        }
    }
}

/// Streams into a private sibling, then replaces the destination in one rename.
#[cfg(test)]
async fn download(
    client: &reqwest::Client,
    url: &Url,
    target: &Path,
    remaining: &mut u64,
    deadline: Instant,
) -> Result<u64, Error> {
    let parent = target.parent().expect("test target has a parent");
    let leaf = target
        .file_name()
        .expect("test target has a name")
        .to_os_string();
    let root = open_inputs_root(parent).map_err(Error::SnapshotRequest)?;
    let budget = AtomicU64::new(*remaining);
    let label = leaf.to_string_lossy().into_owned();
    let result = download_atomic(
        client,
        url,
        &root,
        &[leaf],
        &label,
        None,
        None,
        None,
        &budget,
        deadline,
    )
    .await;
    *remaining = budget.load(Ordering::Relaxed);
    result.map(|f| f.bytes)
}

#[allow(clippy::too_many_arguments)]
async fn download_atomic(
    client: &reqwest::Client,
    url: &Url,
    root: &OwnedFd,
    parts: &[OsString],
    label: &str,
    modified: Option<i64>,
    expected_sha256: Option<&str>,
    expected_size: Option<u64>,
    remaining: &AtomicU64,
    deadline: Instant,
) -> Result<FetchedFile, Error> {
    use futures_util::StreamExt;
    use tokio::io::AsyncWriteExt;

    if Instant::now() >= deadline {
        return Err(Error::SnapshotRequest("input request timed out".to_owned()));
    }
    let response = client.get(url.clone()).send().await.map_err(|error| {
        Error::SnapshotRequest(format!("fetching input: {}", error.without_url()))
    })?;
    if !response.status().is_success() {
        return Err(Error::SnapshotRequest(format!(
            "fetching input: {}",
            response.status()
        )));
    }
    if response
        .content_length()
        .is_some_and(|length| length > remaining.load(Ordering::Relaxed))
    {
        return Err(Error::SnapshotRequest(
            "input byte limit exceeded".to_owned(),
        ));
    }
    let (leaf, parents) = parts
        .split_last()
        .ok_or_else(|| Error::SnapshotRequest("input path is empty".to_owned()))?;
    let parent_fd = ensure_parent_dir(root, parents)?;
    // `EXCL | NOFOLLOW` prevents following a pre-existing temporary-file symlink.
    let (mut temporary, std_file) = loop {
        let sequence = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let temp_name = OsString::from(format!(
            ".daimyo-input-{}-{sequence}.tmp",
            std::process::id()
        ));
        match rustix::fs::openat(
            &parent_fd,
            temp_name.as_os_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o644),
        ) {
            Ok(fd) => {
                let cleanup_dir = parent_fd.try_clone().map_err(|error| {
                    Error::SnapshotRequest(format!("cloning input directory handle: {error}"))
                })?;
                break (
                    Temporary {
                        dir: cleanup_dir,
                        name: temp_name,
                        committed: false,
                    },
                    std::fs::File::from(fd),
                );
            }
            Err(rustix::io::Errno::EXIST) => continue,
            Err(error) => {
                return Err(Error::SnapshotRequest(format!(
                    "creating input temporary file: {error}"
                )));
            }
        }
    };
    let mut file = tokio::fs::File::from_std(std_file);
    let mut stream = response.bytes_stream();
    let mut bytes = 0;
    let mut hasher = Sha256::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| {
            Error::SnapshotRequest(format!("reading input: {}", error.without_url()))
        })?;
        let length = chunk.len() as u64;
        // Failed transfers still consume their share of the request's byte budget.
        consume_budget(remaining, length)?;
        hasher.update(&chunk);
        file.write_all(&chunk)
            .await
            .map_err(|error| Error::SnapshotRequest(format!("writing input: {error}")))?;
        bytes += length;
    }
    file.flush()
        .await
        .map_err(|error| Error::SnapshotRequest(format!("flushing input: {error}")))?;
    let actual_sha256 = hex::encode(hasher.finalize());
    if let Some(expected) = expected_size
        && bytes != expected
    {
        return Err(Error::SnapshotRequest(format!(
            "availability hold: input size mismatch for {label}: expected {expected}, got {bytes}"
        )));
    }
    if let Some(expected) = expected_sha256
        && actual_sha256 != expected
    {
        return Err(Error::SnapshotRequest(format!(
            "availability hold: input sha256 mismatch for {label}: expected {expected}, got {actual_sha256}"
        )));
    }
    let std_file = file.into_std().await;
    if let Some(modified) = modified {
        set_modified_fd(&std_file, modified, label);
    }
    if expected_sha256.is_some() {
        use std::os::unix::fs::PermissionsExt;
        let _ = std_file.set_permissions(std::fs::Permissions::from_mode(0o444));
    }
    drop(std_file);
    if Instant::now() >= deadline {
        return Err(Error::SnapshotRequest("input request timed out".to_owned()));
    }
    // Synchronous renameat beneath parent_fd has no cancellation point and
    // never follows symlinks in parent or destination leaf.
    rustix::fs::renameat(
        &parent_fd,
        temporary.name.as_os_str(),
        &parent_fd,
        leaf.as_os_str(),
    )
    .map_err(|error| Error::SnapshotRequest(format!("replacing input: {error}")))?;
    temporary.committed = true;
    Ok(FetchedFile {
        bytes,
        sha256: actual_sha256,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn downloads_streamed_input_exactly() {
        use axum::{Router, body::Body, routing::get};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}/input", listener.local_addr().unwrap())).unwrap();
        let app = Router::new().route(
            "/input",
            get(|| async {
                Body::from_stream(futures_util::stream::iter((0..128).map(|_| {
                    Ok::<_, std::io::Error>(bytes::Bytes::from(vec![0xa5; 64 * 1024]))
                })))
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let target = std::env::temp_dir().join(format!("daimyo-input-{}", ulid::Ulid::generate()));
        let mut remaining = MAX_BYTES;
        download(
            &reqwest::Client::new(),
            &url,
            &target,
            &mut remaining,
            Instant::now() + TIMEOUT,
        )
        .await
        .unwrap();
        use std::io::Read;
        let mut file = std::fs::File::open(&target).unwrap();
        let mut buffer = [0; 64 * 1024];
        let mut bytes = 0;
        loop {
            let read = file.read(&mut buffer).unwrap();
            if read == 0 {
                break;
            }
            assert!(buffer[..read].iter().all(|byte| *byte == 0xa5));
            bytes += read;
        }
        assert_eq!(bytes, 128 * 64 * 1024);
        std::fs::remove_file(target).unwrap();
        server.abort();
    }

    #[test]
    fn a_relative_path_lands_inside_the_directory() {
        let joined = safe_join(Path::new("/live-workspace/inputs"), "notes/a.txt").unwrap();
        assert_eq!(joined, Path::new("/live-workspace/inputs/notes/a.txt"));
    }

    #[test]
    fn dotdot_and_absolute_paths_are_refused() {
        for path in ["../secret", "/etc/passwd", "notes/../../secret", "a//b"] {
            assert!(
                safe_join(Path::new("/live-workspace/inputs"), path).is_err(),
                "{path}"
            );
        }
    }

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("daimyo-inputs-{}", ulid::Ulid::generate()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn assert_no_temporary_files(&self) {
            for entry in std::fs::read_dir(&self.0).unwrap() {
                assert!(
                    !entry
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".daimyo-input-")
                );
            }
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    async fn upstream(app: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, server)
    }

    async fn post(
        dir: &Path,
        body: serde_json::Value,
        limit: u64,
        timeout: Duration,
    ) -> serde_json::Value {
        let request = Request::post("/inputs")
            .body(Full::new(Bytes::from(body.to_string())))
            .unwrap();
        let response = serve_at(request, dir, limit, timeout).await;
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
    }

    #[tokio::test]
    async fn endpoint_writes_expanded_inputs_and_reports_traversal_per_file() {
        let dir = TestDir::new();
        let (url, server) =
            upstream(axum::Router::new().route("/file", axum::routing::get(|| async { "new" })))
                .await;
        // A single prefix can expand beyond the spec's 32 input-entry limit.
        let mut files: Vec<_> = (0..40).map(|index| serde_json::json!({"url": format!("{url}/file"), "path": format!("nested/{index}.txt")})).collect();
        files.push(serde_json::json!({"url": format!("{url}/file"), "path": "../outside"}));
        let result = post(&dir.0, serde_json::json!(files), MAX_BYTES, TIMEOUT).await;
        assert_eq!(result["files"].as_array().unwrap().len(), 41);
        for index in 0..40 {
            assert_eq!(result["files"][index]["bytes"], 3);
            assert!(result["files"][index].get("error").is_none());
            assert_eq!(
                std::fs::read(dir.0.join(format!("nested/{index}.txt"))).unwrap(),
                b"new"
            );
        }
        assert_eq!(result["files"][40]["path"], "../outside");
        assert_eq!(result["files"][40]["bytes"], 0);
        assert!(
            result["files"][40]["error"]
                .as_str()
                .unwrap()
                .contains("escapes")
        );
        dir.assert_no_temporary_files();
        server.abort();
    }

    #[tokio::test]
    async fn endpoint_rejects_bad_request_and_wrong_method() {
        let dir = TestDir::new();
        let request = Request::post("/inputs")
            .body(Full::new(Bytes::from_static(b"not JSON")))
            .unwrap();
        assert_eq!(
            serve_at(request, &dir.0, MAX_BYTES, TIMEOUT).await.status(),
            StatusCode::BAD_REQUEST
        );
        let request = Request::get("/inputs")
            .body(Full::new(Bytes::new()))
            .unwrap();
        assert_eq!(
            serve_at(request, &dir.0, MAX_BYTES, TIMEOUT).await.status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
    }

    #[tokio::test]
    async fn total_limit_and_http_errors_preserve_old_files_without_urls() {
        let dir = TestDir::new();
        std::fs::write(dir.0.join("old"), b"old").unwrap();
        let app = axum::Router::new()
            .route("/file", axum::routing::get(|| async { "1234" }))
            .route(
                "/failed",
                axum::routing::get(|| async { StatusCode::FORBIDDEN }),
            );
        let (url, server) = upstream(app).await;
        let result = post(
            &dir.0,
            serde_json::json!([
                {"url": format!("{url}/file"), "path": "first"},
                {"url": format!("{url}/file"), "path": "old"},
                {"url": format!("{url}/failed?secret=credential"), "path": "old"}
            ]),
            6,
            TIMEOUT,
        )
        .await;
        assert_eq!(result["files"][0]["bytes"], 4);
        assert!(
            result["files"][1]["error"]
                .as_str()
                .unwrap()
                .contains("byte limit")
        );
        let error = result["files"][2]["error"].as_str().unwrap();
        assert!(error.contains("403"));
        assert!(!error.contains("credential"));
        assert!(!error.contains(&url));
        assert_eq!(std::fs::read(dir.0.join("old")).unwrap(), b"old");
        dir.assert_no_temporary_files();
        server.abort();
    }

    async fn streamed_case(finish: &str) {
        let dir = TestDir::new();
        std::fs::write(dir.0.join("old"), b"old").unwrap();
        let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(2);
        let receiver = std::sync::Arc::new(tokio::sync::Mutex::new(Some(receiver)));
        let app = axum::Router::new().route(
            "/file",
            axum::routing::get(move || {
                let receiver = receiver.clone();
                async move {
                    let receiver = receiver.lock().await.take().unwrap();
                    axum::body::Body::from_stream(futures_util::stream::unfold(
                        receiver,
                        |mut receiver| async move {
                            receiver.recv().await.map(|chunk| (chunk, receiver))
                        },
                    ))
                }
            }),
        );
        let (url, server) = upstream(app).await;
        let path = dir.0.clone();
        let timeout = if finish == "timeout" {
            Duration::from_secs(2)
        } else {
            TIMEOUT
        };
        let limit = if finish == "limit" { 4 } else { MAX_BYTES };
        let pending = tokio::spawn(async move {
            post(&path, serde_json::json!([{"url": format!("{url}/file?secret=credential"), "path": "old"}]), limit, timeout).await
        });
        sender.send(Ok(Bytes::from_static(b"new"))).await.unwrap();
        // Wait for the first chunk to actually reach the sibling temporary file.
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let written = std::fs::read_dir(&dir.0).unwrap().any(|entry| {
                    let entry = entry.unwrap();
                    entry
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".daimyo-input-")
                        && entry.metadata().unwrap().len() == 3
                });
                if written {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(std::fs::read(dir.0.join("old")).unwrap(), b"old");
        match finish {
            "success" => drop(sender),
            "failure" => {
                sender
                    .send(Err(std::io::Error::other("broken upstream")))
                    .await
                    .unwrap();
                drop(sender);
            }
            "limit" => {
                sender
                    .send(Ok(Bytes::from_static(b"too much")))
                    .await
                    .unwrap();
                drop(sender);
            }
            "timeout" => {}
            _ => unreachable!(),
        }
        let result = pending.await.unwrap();
        if finish == "success" {
            assert_eq!(result["files"][0]["bytes"], 3);
            assert_eq!(std::fs::read(dir.0.join("old")).unwrap(), b"new");
        } else {
            let error = result["files"][0]["error"].as_str().unwrap();
            assert!(!error.contains("credential"));
            assert_eq!(result["files"][0]["bytes"], 0);
            assert_eq!(std::fs::read(dir.0.join("old")).unwrap(), b"old");
            if finish == "limit" {
                assert!(error.contains("byte limit"));
            }
            if finish == "timeout" {
                assert!(error.contains("timed out"));
            }
        }
        dir.assert_no_temporary_files();
        server.abort();
    }

    #[tokio::test]
    async fn replaces_old_file_only_after_complete_download() {
        streamed_case("success").await;
    }

    #[tokio::test]
    async fn broken_stream_preserves_old_file_and_cleans_temporary_file() {
        streamed_case("failure").await;
    }

    #[tokio::test]
    async fn streaming_limit_preserves_old_file_and_cleans_temporary_file() {
        streamed_case("limit").await;
    }

    #[tokio::test]
    async fn deadline_preserves_old_file_and_cleans_temporary_file() {
        streamed_case("timeout").await;
    }

    #[tokio::test]
    async fn request_body_must_arrive_before_deadline() {
        let dir = TestDir::new();
        let body = axum::body::Body::from_stream(futures_util::stream::pending::<
            Result<Bytes, std::io::Error>,
        >());
        let request = Request::post("/inputs").body(body).unwrap();
        let response = serve_at(request, &dir.0, MAX_BYTES, Duration::from_millis(10)).await;
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
        dir.assert_no_temporary_files();
    }

    #[tokio::test]
    async fn delivery_helper_forwards_to_http_endpoint_and_preserves_status() {
        let dir = TestDir::new();
        let (source, source_server) = upstream(
            axum::Router::new().route("/file", axum::routing::get(|| async { "delivered" })),
        )
        .await;
        let directory = dir.0.clone();
        let app = axum::Router::new().route(
            "/inputs",
            axum::routing::post(move |request: Request<axum::body::Body>| {
                let directory = directory.clone();
                async move { serve_at(request, &directory, MAX_BYTES, TIMEOUT).await }
            }),
        );
        let (sidecar, sidecar_server) = upstream(app).await;
        let endpoint = format!("{sidecar}/inputs");
        let list =
            serde_json::json!([{"url": format!("{source}/file"), "path": "forwarded"}]).to_string();
        let result = deliver_inputs_at(&list, &endpoint).await.unwrap();
        assert_eq!(
            result,
            serde_json::json!({"status": 200, "body": {"files": [{"path": "forwarded", "bytes": 9}]}})
        );
        assert_eq!(
            std::fs::read(dir.0.join("forwarded")).unwrap(),
            b"delivered"
        );
        let malformed = deliver_inputs_at("not JSON", &endpoint).await.unwrap();
        assert_eq!(malformed["status"], 400);
        assert!(malformed["body"]["error"].is_string());
        dir.assert_no_temporary_files();
        sidecar_server.abort();
        source_server.abort();
    }

    #[tokio::test]
    async fn delivery_helper_distinguishes_transport_and_non_json_failures() {
        let (url, server) = upstream(
            axum::Router::new().route("/inputs", axum::routing::post(|| async { "not JSON" })),
        )
        .await;
        let error = deliver_inputs_at("[]", &format!("{url}/inputs"))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("delivering inputs: invalid JSON response"));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let unreachable = format!("http://{}/inputs", listener.local_addr().unwrap());
        drop(listener);
        let error = deliver_inputs_at("[]", &unreachable)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("delivering inputs:"));
        server.abort();
    }

    #[tokio::test]
    async fn live_flag_dispatches_before_initial_input_parser() {
        let error = inputs_command(&["--live".to_owned()])
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("delivering inputs: expected --list <json>"));
        let legacy_error = parse(&["--live".to_owned(), "--list".to_owned(), "[]".to_owned()])
            .unwrap_err()
            .to_string();
        assert!(legacy_error.contains("unknown inputs argument --live"));
    }

    #[test]
    fn a_list_too_long_for_an_argument_is_read_from_a_file() {
        let list = r#"[{"url":"https://s3.example/a?X-Amz-Signature=abc","path":"a.txt"}]"#;
        let dir = std::env::temp_dir().join(format!("daimyo-list-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&dir).unwrap();
        let plain = dir.join("inputs.json");
        std::fs::write(&plain, list).unwrap();
        let packed = dir.join("inputs.json.zst");
        std::fs::write(&packed, zstd::encode_all(list.as_bytes(), 19).unwrap()).unwrap();
        for file in [&plain, &packed] {
            let args = [
                "--list-file".to_owned(),
                file.display().to_string(),
                "--dir".to_owned(),
                "/workspace/inputs".to_owned(),
            ];
            let (read, target) = parse(&args).expect("the list file parses");
            assert_eq!(read, list);
            assert_eq!(target, PathBuf::from("/workspace/inputs"));
        }
        // A list is given one way, and a file that is not there is named.
        let both = parse(&[
            "--list".to_owned(),
            "[]".to_owned(),
            "--list-file".to_owned(),
            plain.display().to_string(),
            "--dir".to_owned(),
            "/x".to_owned(),
        ])
        .unwrap_err()
        .to_string();
        assert!(both.contains("not both"), "{both}");
        let missing = parse(&[
            "--list-file".to_owned(),
            dir.join("absent.json").display().to_string(),
            "--dir".to_owned(),
            "/x".to_owned(),
        ])
        .unwrap_err()
        .to_string();
        assert!(missing.contains("reading the input list"), "{missing}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn fetch_all_refuses_symlink_ancestor_and_symlink_root_and_replaces_leaf_symlink() {
        let root = TestDir::new();
        let inputs_dir = root.0.join("inputs");
        let outside = root.0.join("outside");
        std::fs::create_dir_all(&inputs_dir).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let host_file = outside.join("victim.txt");
        std::fs::write(&host_file, b"original").unwrap();
        let original_mtime = std::fs::metadata(&host_file).unwrap().modified().unwrap();

        std::os::unix::fs::symlink(&outside, inputs_dir.join("escape")).unwrap();
        std::os::unix::fs::symlink(&host_file, inputs_dir.join("leaf-link.txt")).unwrap();
        let symlink_root = root.0.join("symlink-inputs");
        std::os::unix::fs::symlink(&outside, &symlink_root).unwrap();

        let (url, server) = upstream(
            axum::Router::new().route("/file", axum::routing::get(|| async { "injected" })),
        )
        .await;

        // 1. Symlink parent inside inputs/ is refused; nothing lands outside.
        let escape_err = fetch_all(
            &[InputFile {
                url: Url::parse(&format!("{url}/file")).unwrap(),
                path: "escape/pwned.txt".to_owned(),
                modified: Some(1_700_000_000),
                sha256: None,
                size: None,
                slot: None,
                entry_path: None,
                media: None,
            }],
            &inputs_dir,
        )
        .await
        .unwrap_err();
        assert!(
            escape_err.to_string().contains("input directory"),
            "{escape_err}"
        );
        assert!(!outside.join("pwned.txt").exists());

        // 2. Symlink as the inputs root directory itself is refused.
        let root_err = fetch_all(
            &[InputFile {
                url: Url::parse(&format!("{url}/file")).unwrap(),
                path: "root-pwn.txt".to_owned(),
                modified: None,
                sha256: None,
                size: None,
                slot: None,
                entry_path: None,
                media: None,
            }],
            &symlink_root,
        )
        .await
        .unwrap_err();
        assert!(
            root_err.to_string().contains("input directory"),
            "{root_err}"
        );
        assert!(!outside.join("root-pwn.txt").exists());

        // 3. Leaf symlink is atomically replaced without modifying the host target or its mtime.
        fetch_all(
            &[InputFile {
                url: Url::parse(&format!("{url}/file")).unwrap(),
                path: "leaf-link.txt".to_owned(),
                modified: Some(1_600_000_000),
                sha256: None,
                size: None,
                slot: None,
                entry_path: None,
                media: None,
            }],
            &inputs_dir,
        )
        .await
        .unwrap();
        assert!(
            !inputs_dir
                .join("leaf-link.txt")
                .symlink_metadata()
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            std::fs::read(inputs_dir.join("leaf-link.txt")).unwrap(),
            b"injected"
        );
        assert_eq!(std::fs::read(&host_file).unwrap(), b"original");
        assert_eq!(
            std::fs::metadata(&host_file).unwrap().modified().unwrap(),
            original_mtime
        );

        server.abort();
    }

    #[tokio::test]
    async fn verified_file_set_staging_enforces_byte_and_index_digests_and_prunes_stale_slots() {
        use daimyo_types::file_sets::{VerifiedFileSetEntry, file_set_index_digest};
        use sha2::{Digest, Sha256};
        use std::os::unix::fs::PermissionsExt;

        let doc_a = b"# Design Spec\nhello verified world\n";
        let doc_b = b"{\"ok\":true}";
        let doc_a_corrupt = b"# Design Spec\nhello verified worle\n"; // same length, 1 byte flipped
        assert_eq!(doc_a.len(), doc_a_corrupt.len());

        let sha = |bytes: &[u8]| hex::encode(Sha256::digest(bytes));
        let sha_a = sha(doc_a);
        let sha_b = sha(doc_b);

        let (url, server) = upstream(
            axum::Router::new()
                .route(
                    "/a",
                    axum::routing::get(move || async move { doc_a.to_vec() }),
                )
                .route(
                    "/b",
                    axum::routing::get(move || async move { doc_b.to_vec() }),
                )
                .route(
                    "/a-corrupt",
                    axum::routing::get(move || async move { doc_a_corrupt.to_vec() }),
                )
                .route(
                    "/missing",
                    axum::routing::get(|| async { axum::http::StatusCode::NOT_FOUND }),
                ),
        )
        .await;

        let expected_index_digest = file_set_index_digest(&[
            VerifiedFileSetEntry {
                path: "meta.json".to_owned(),
                media: "application/json".to_owned(),
                size: doc_b.len() as u64,
                sha256: sha_b.clone(),
            },
            VerifiedFileSetEntry {
                path: "spec.md".to_owned(),
                media: "text/markdown".to_owned(),
                size: doc_a.len() as u64,
                sha256: sha_a.clone(),
            },
        ]);

        let root = TestDir::new();
        let inputs_dir = root.0.join("inputs");
        std::fs::create_dir_all(&inputs_dir).unwrap();

        // 1. Valid verified payload stages under <assignment>/<slot>/ with 0444 perms.
        let payload1 = InputsPayload {
            files: vec![
                InputFile {
                    url: Url::parse(&format!("{url}/a")).unwrap(),
                    path: "asgn-1/design/spec.md".to_owned(),
                    modified: None,
                    sha256: Some(sha_a.clone()),
                    size: Some(doc_a.len() as u64),
                    slot: Some("asgn-1/design".to_owned()),
                    entry_path: Some("spec.md".to_owned()),
                    media: Some("text/markdown".to_owned()),
                },
                InputFile {
                    url: Url::parse(&format!("{url}/b")).unwrap(),
                    path: "asgn-1/design/meta.json".to_owned(),
                    modified: None,
                    sha256: Some(sha_b.clone()),
                    size: Some(doc_b.len() as u64),
                    slot: Some("asgn-1/design".to_owned()),
                    entry_path: Some("meta.json".to_owned()),
                    media: Some("application/json".to_owned()),
                },
            ],
            prune_stale: false,
            prune_slots: Vec::new(),
            verified_slots: vec![VerifiedSlotSpec {
                slot: "asgn-1/design".to_owned(),
                index_digest: expected_index_digest.clone(),
                expected_count: 2,
            }],
        };
        fetch_payload(&payload1, &inputs_dir).await.unwrap();
        assert_eq!(
            std::fs::read(inputs_dir.join("asgn-1/design/spec.md")).unwrap(),
            doc_a
        );
        assert_eq!(
            std::fs::read(inputs_dir.join("asgn-1/design/meta.json")).unwrap(),
            doc_b
        );
        let mode = std::fs::metadata(inputs_dir.join("asgn-1/design/spec.md"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o444, "verified staged files must be read-only 0444");

        // 2. Corrupt byte (same length!) is refused with availability hold and stages nothing.
        let bad_dir = root.0.join("corrupt");
        std::fs::create_dir_all(&bad_dir).unwrap();
        let corrupt_payload = InputsPayload {
            files: vec![InputFile {
                url: Url::parse(&format!("{url}/a-corrupt")).unwrap(),
                path: "asgn-bad/design/spec.md".to_owned(),
                modified: None,
                sha256: Some(sha_a.clone()),
                size: Some(doc_a.len() as u64),
                slot: Some("asgn-bad/design".to_owned()),
                entry_path: Some("spec.md".to_owned()),
                media: Some("text/markdown".to_owned()),
            }],
            prune_stale: false,
            prune_slots: Vec::new(),
            verified_slots: vec![VerifiedSlotSpec {
                slot: "asgn-bad/design".to_owned(),
                index_digest: file_set_index_digest(&[VerifiedFileSetEntry {
                    path: "spec.md".to_owned(),
                    media: "text/markdown".to_owned(),
                    size: doc_a.len() as u64,
                    sha256: sha_a.clone(),
                }]),
                expected_count: 1,
            }],
        };
        let err = fetch_payload(&corrupt_payload, &bad_dir).await.unwrap_err();
        assert!(
            err.to_string().contains("availability hold:"),
            "expected availability hold, got {err}"
        );
        assert!(
            !bad_dir.join("asgn-bad/design/spec.md").exists(),
            "corrupt file must never land in the slot"
        );

        // 3. Missing object (404) is refused and cleans up any sibling file already staged in that slot.
        let missing_dir = root.0.join("missing");
        std::fs::create_dir_all(&missing_dir).unwrap();
        let missing_payload = InputsPayload {
            files: vec![
                InputFile {
                    url: Url::parse(&format!("{url}/a")).unwrap(),
                    path: "asgn-miss/design/spec.md".to_owned(),
                    modified: None,
                    sha256: Some(sha_a.clone()),
                    size: Some(doc_a.len() as u64),
                    slot: Some("asgn-miss/design".to_owned()),
                    entry_path: Some("spec.md".to_owned()),
                    media: Some("text/markdown".to_owned()),
                },
                InputFile {
                    url: Url::parse(&format!("{url}/missing")).unwrap(),
                    path: "asgn-miss/design/meta.json".to_owned(),
                    modified: None,
                    sha256: Some(sha_b.clone()),
                    size: Some(doc_b.len() as u64),
                    slot: Some("asgn-miss/design".to_owned()),
                    entry_path: Some("meta.json".to_owned()),
                    media: Some("application/json".to_owned()),
                },
            ],
            prune_stale: false,
            prune_slots: Vec::new(),
            verified_slots: vec![VerifiedSlotSpec {
                slot: "asgn-miss/design".to_owned(),
                index_digest: expected_index_digest.clone(),
                expected_count: 2,
            }],
        };
        let err = fetch_payload(&missing_payload, &missing_dir)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("availability hold:"), "{err}");
        assert!(
            !missing_dir.join("asgn-miss/design").exists(),
            "partial slot must be cleaned up on missing object"
        );

        // 4. Index digest mismatch refuses staging and removes slot.
        let mismatch_dir = root.0.join("mismatch");
        std::fs::create_dir_all(&mismatch_dir).unwrap();
        let mismatch_payload = InputsPayload {
            files: payload1.files.clone(),
            prune_stale: false,
            prune_slots: Vec::new(),
            verified_slots: vec![VerifiedSlotSpec {
                slot: "asgn-1/design".to_owned(),
                index_digest: "f".repeat(64),
                expected_count: 2,
            }],
        };
        let err = fetch_payload(&mismatch_payload, &mismatch_dir)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("availability hold:"), "{err}");
        assert!(
            !mismatch_dir.join("asgn-1/design").exists(),
            "slot must be removed on index digest mismatch"
        );

        // 5. Assignment change with targeted pruneSlots removes old slot and empty parent.
        let payload2 = InputsPayload {
            files: vec![InputFile {
                url: Url::parse(&format!("{url}/b")).unwrap(),
                path: "asgn-2/kit/meta.json".to_owned(),
                modified: None,
                sha256: Some(sha_b.clone()),
                size: Some(doc_b.len() as u64),
                slot: Some("asgn-2/kit".to_owned()),
                entry_path: Some("meta.json".to_owned()),
                media: Some("application/json".to_owned()),
            }],
            prune_stale: false,
            prune_slots: vec!["asgn-1/design".to_owned()],
            verified_slots: vec![VerifiedSlotSpec {
                slot: "asgn-2/kit".to_owned(),
                index_digest: file_set_index_digest(&[VerifiedFileSetEntry {
                    path: "meta.json".to_owned(),
                    media: "application/json".to_owned(),
                    size: doc_b.len() as u64,
                    sha256: sha_b.clone(),
                }]),
                expected_count: 1,
            }],
        };
        fetch_payload(&payload2, &inputs_dir).await.unwrap();
        assert!(
            !inputs_dir.join("asgn-1").exists(),
            "stale slot and its empty assignment dir must be unreachable"
        );
        assert_eq!(
            std::fs::read(inputs_dir.join("asgn-2/kit/meta.json")).unwrap(),
            doc_b
        );

        // 6. Targeted pruneSlots with empty files clears only the named slot.
        let empty_prune = InputsPayload {
            files: Vec::new(),
            prune_stale: false,
            prune_slots: vec!["asgn-2/kit".to_owned()],
            verified_slots: Vec::new(),
        };
        fetch_payload(&empty_prune, &inputs_dir).await.unwrap();
        assert!(
            !inputs_dir.join("asgn-2").exists(),
            "targeted pruneSlots must clear previous slot"
        );

        // 7. Empty verified file set still materializes its slot directory.
        let empty_set = InputsPayload {
            files: Vec::new(),
            prune_stale: false,
            prune_slots: Vec::new(),
            verified_slots: vec![VerifiedSlotSpec {
                slot: "asgn-3/empty".to_owned(),
                index_digest: file_set_index_digest(&[]),
                expected_count: 0,
            }],
        };
        fetch_payload(&empty_set, &inputs_dir).await.unwrap();
        assert!(inputs_dir.join("asgn-3/empty").is_dir());

        server.abort();
    }

    #[tokio::test]
    async fn prune_slots_preserves_legacy_files_and_never_chmods_or_follows_symlinks() {
        use std::os::unix::fs::PermissionsExt;

        let root = TestDir::new();
        let outside = root.0.join("outside");
        let inputs_dir = root.0.join("inputs");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::create_dir_all(inputs_dir.join("asgn-1/design")).unwrap();
        std::fs::create_dir_all(inputs_dir.join("asgn-1/keep")).unwrap();

        // Legacy file and sibling slot that must survive targeted slot pruning.
        std::fs::write(inputs_dir.join("brief.txt"), b"legacy brief").unwrap();
        std::fs::write(inputs_dir.join("asgn-1/design/spec.md"), b"stale spec").unwrap();
        std::fs::set_permissions(
            inputs_dir.join("asgn-1/design/spec.md"),
            std::fs::Permissions::from_mode(0o444),
        )
        .unwrap();
        std::fs::write(inputs_dir.join("asgn-1/keep/other.md"), b"keep me").unwrap();

        // Outside secret file (0400) and dir (0500) pointed to by symlinks inside inputs/.
        let secret_file = outside.join("secret.txt");
        let secret_dir = outside.join("secret-dir");
        std::fs::write(&secret_file, b"do not touch").unwrap();
        std::fs::set_permissions(&secret_file, std::fs::Permissions::from_mode(0o400)).unwrap();
        std::fs::create_dir_all(&secret_dir).unwrap();
        std::fs::write(secret_dir.join("nested.txt"), b"intact").unwrap();
        std::fs::set_permissions(&secret_dir, std::fs::Permissions::from_mode(0o500)).unwrap();

        std::os::unix::fs::symlink(&secret_file, inputs_dir.join("asgn-1/design/link-file"))
            .unwrap();
        std::os::unix::fs::symlink(&secret_dir, inputs_dir.join("asgn-1/design/link-dir")).unwrap();

        // 1. Targeted pruneSlots removes only asgn-1/design, preserves brief.txt
        //    and asgn-1/keep, and never chmods or follows symlinks.
        let payload = InputsPayload {
            files: Vec::new(),
            prune_stale: false,
            prune_slots: vec!["asgn-1/design".to_owned()],
            verified_slots: Vec::new(),
        };
        fetch_payload(&payload, &inputs_dir).await.unwrap();
        assert!(!inputs_dir.join("asgn-1/design").exists());
        assert_eq!(
            std::fs::read(inputs_dir.join("brief.txt")).unwrap(),
            b"legacy brief"
        );
        assert_eq!(
            std::fs::read(inputs_dir.join("asgn-1/keep/other.md")).unwrap(),
            b"keep me"
        );
        assert_eq!(
            std::fs::metadata(&secret_file)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o400,
            "symlink target file permissions must never be modified"
        );
        assert_eq!(
            std::fs::metadata(&secret_dir).unwrap().permissions().mode() & 0o777,
            0o500,
            "symlink target dir permissions must never be modified"
        );
        assert_eq!(std::fs::read(&secret_file).unwrap(), b"do not touch");

        // 2. Intermediate symlink in pruneSlots is refused without touching outside dir.
        std::os::unix::fs::symlink(&outside, inputs_dir.join("escape-asgn")).unwrap();
        let escape_payload = InputsPayload {
            files: Vec::new(),
            prune_stale: false,
            prune_slots: vec!["escape-asgn/secret-dir".to_owned()],
            verified_slots: Vec::new(),
        };
        assert!(fetch_payload(&escape_payload, &inputs_dir).await.is_err());
        assert!(secret_dir.exists());

        // 3. Full clear_directory_contents unlinks symlinks without chmodding targets.
        std::os::unix::fs::symlink(&secret_file, inputs_dir.join("top-link")).unwrap();
        clear_directory_contents(&inputs_dir).unwrap();
        assert!(!inputs_dir.join("top-link").exists());
        assert!(!inputs_dir.join("escape-asgn").exists());
        assert_eq!(
            std::fs::metadata(&secret_file)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o400
        );
        assert_eq!(
            std::fs::metadata(&secret_dir).unwrap().permissions().mode() & 0o777,
            0o500
        );
        // Restore write bit on secret_dir so TestDir drop can clean up cleanly.
        std::fs::set_permissions(&secret_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&secret_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    #[test]
    fn prune_resists_toctou_symlink_swap_between_open_and_chmod_or_walk() {
        use std::os::unix::fs::PermissionsExt;

        let root = TestDir::new();
        let outside = root.0.join("outside");
        let victim_dir = outside.join("victim");
        let victim_file = victim_dir.join("secret.txt");
        std::fs::create_dir_all(&victim_dir).unwrap();
        std::fs::write(&victim_file, b"untouched victim bytes").unwrap();
        std::fs::set_permissions(&victim_file, std::fs::Permissions::from_mode(0o400)).unwrap();
        std::fs::set_permissions(&victim_dir, std::fs::Permissions::from_mode(0o500)).unwrap();

        let inputs_dir = root.0.join("inputs");
        let slot_path = inputs_dir.join("asgn-1/design");
        let displaced = root.0.join("displaced-slot");
        std::fs::create_dir_all(&slot_path).unwrap();
        std::fs::write(slot_path.join("spec.md"), b"stale").unwrap();
        std::fs::set_permissions(
            slot_path.join("spec.md"),
            std::fs::Permissions::from_mode(0o444),
        )
        .unwrap();

        // Arm deterministic TOCTOU hook: the instant `asgn-1/design` is opened,
        // swap the path `asgn-1/design` for a symlink to `outside/victim`.
        // Path-based check-then-use would chmod & delete `outside/victim/secret.txt`!
        let swap_slot = slot_path.clone();
        let swap_displaced = displaced.clone();
        let swap_victim = victim_dir.clone();
        BEFORE_DIR_MUTATION.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                std::fs::rename(&swap_slot, &swap_displaced).unwrap();
                std::os::unix::fs::symlink(&swap_victim, &swap_slot).unwrap();
            }));
        });

        remove_slot_dir(&inputs_dir, "asgn-1/design").unwrap();

        // The symlink swapped into `asgn-1/design` was unlinked, while `outside/victim`
        // and its contents + permissions remain 100% untouched!
        assert!(slot_path.symlink_metadata().is_err());
        assert_eq!(
            std::fs::metadata(&victim_dir).unwrap().permissions().mode() & 0o777,
            0o500,
            "victim_dir permissions must never be chmodded via TOCTOU symlink swap"
        );
        assert_eq!(
            std::fs::metadata(&victim_file)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o400,
            "victim_file permissions must never be chmodded via TOCTOU symlink swap"
        );
        assert_eq!(
            std::fs::read(&victim_file).unwrap(),
            b"untouched victim bytes"
        );
        // The real directory that was opened before the swap had its file removed via dir_fd.
        assert!(!displaced.join("spec.md").exists());

        // Also stress-test concurrent multithreaded directory/symlink swapping.
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let race_root = root.0.join("race-inputs");
        let race_parent = race_root.join("asgn-race");
        let race_slot = race_parent.join("slot");
        let race_victim = victim_dir.clone();
        std::fs::create_dir_all(&race_parent).unwrap();
        let swapper = std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop_bg.load(std::sync::atomic::Ordering::Relaxed) {
                i += 1;
                let tmp_dir = race_parent.join(format!("tmp-d-{i}"));
                if std::fs::create_dir_all(&tmp_dir).is_ok() {
                    let _ = std::fs::write(tmp_dir.join("f.txt"), b"x");
                    let _ = std::fs::rename(&tmp_dir, &race_slot);
                }
                let _ = std::fs::remove_dir_all(&race_slot);
                let _ = std::fs::remove_file(&race_slot);
                let _ = std::os::unix::fs::symlink(&race_victim, &race_slot);
            }
        });
        for _ in 0..100 {
            let _ = remove_slot_dir(&race_root, "asgn-race/slot");
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        swapper.join().unwrap();

        assert_eq!(
            std::fs::metadata(&victim_dir).unwrap().permissions().mode() & 0o777,
            0o500
        );
        assert_eq!(
            std::fs::metadata(&victim_file)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o400
        );
        assert_eq!(
            std::fs::read(&victim_file).unwrap(),
            b"untouched victim bytes"
        );

        // Restore write bits so TestDir drop can clean up cleanly.
        std::fs::set_permissions(&victim_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&victim_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}
