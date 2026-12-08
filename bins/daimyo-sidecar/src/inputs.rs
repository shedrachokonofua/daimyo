//! Fetches initial and live file inputs for the agent's `/workspace/inputs` (§11c.2).
//!
//! The engine passes a list of presigned GETs and the relative path each
//! lands at. Every path is checked to stay inside the destination, so a
//! `..` segment cannot write elsewhere in the workspace.
//! Initial fetches use the CLI's `--dir`; live delivery writes only beneath
//! `/live-workspace/inputs`, through a disjoint alias of the whole workspace.

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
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
    serve_at(
        request,
        Path::new("/live-workspace/inputs"),
        MAX_BYTES,
        TIMEOUT,
    )
    .await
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
    let files: Vec<InputFile> = match serde_json::from_slice(&body) {
        Ok(files) => files,
        Err(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                serde_json::json!({"error": "expected input list of {url,path}"}),
            );
        }
    };
    let client = reqwest::Client::new();
    let remaining = Arc::new(AtomicU64::new(limit));
    use futures_util::StreamExt;
    let indexed = futures_util::stream::iter(files.into_iter().enumerate())
        .map(|(index, file)| {
            let client = client.clone();
            let remaining = remaining.clone();
            let dir = dir.to_path_buf();
            async move {
                let result = fetch_atomic(&client, &file, &dir, &remaining, deadline).await;
                let (bytes, error) = match result {
                    Ok(bytes) => (bytes, None),
                    Err(error) => (0, Some(error.to_string())),
                };
                (
                    index,
                    FileResult {
                        path: file.path,
                        bytes,
                        error,
                    },
                )
            }
        })
        .buffer_unordered(FETCH_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    let mut ordered = indexed;
    ordered.sort_by_key(|(index, _)| *index);
    let results: Vec<FileResult> = ordered.into_iter().map(|(_, result)| result).collect();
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
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
pub struct InputFile {
    /// A presigned GET for the object.
    pub url: Url,
    /// Where it lands, relative to the inputs directory.
    pub path: String,
    /// When the object's content was written, in Unix seconds: the file's
    /// modification time, so a memory mount shows how old each document is.
    #[serde(default)]
    pub modified: Option<i64>,
}

/// Runs initial `inputs (--list <json> | --list-file <path>) --dir <path>` or
/// live `inputs --live --list <json>`.
pub async fn inputs_command(args: &[String]) -> std::result::Result<(), Error> {
    // Old images reject --live in their existing parser before doing any I/O.
    if args.first().is_some_and(|arg| arg == "--live") {
        return live_inputs_command(&args[1..]).await;
    }
    let (list, dir) = parse(args)?;
    let files: Vec<InputFile> =
        serde_json::from_str(&list).map_err(|error| Error::SnapshotRequest(error.to_string()))?;
    fetch_all(&files, &dir).await?;
    tracing::info!(count = files.len(), dir = %dir.display(), "fetched file inputs");
    Ok(())
}

/// Fetches every file into `dir` under the per-delivery byte and time
/// budget, each path checked to stay inside `dir` (§11c.2).
///
/// Downloads run concurrently (up to [`FETCH_CONCURRENCY`]) against a shared
/// atomic byte budget so large memory mounts do not pay one serial RTT per
/// document.
pub async fn fetch_all(files: &[InputFile], dir: &Path) -> std::result::Result<(), Error> {
    if files.is_empty() {
        return Ok(());
    }
    let client = reqwest::Client::new();
    let remaining = Arc::new(AtomicU64::new(MAX_BYTES));
    let deadline = Instant::now() + TIMEOUT;
    let dir = dir.to_path_buf();
    use futures_util::{StreamExt, TryStreamExt};
    futures_util::stream::iter(files.to_vec())
        .map(|file| {
            let client = client.clone();
            let remaining = remaining.clone();
            let dir = dir.clone();
            async move { fetch_atomic(&client, &file, &dir, &remaining, deadline).await }
        })
        .buffer_unordered(FETCH_CONCURRENCY)
        .try_for_each(|_| async { Ok(()) })
        .await
}

/// Parses a JSON input list passed inline (`list`) or on disk (`list_file`,
/// optionally `.zst` compressed).
pub(crate) fn load_list_arg(
    list: Option<&str>,
    list_file: Option<&str>,
) -> std::result::Result<Vec<InputFile>, Error> {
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
    serde_json::from_str(&raw).map_err(|error| Error::SnapshotRequest(error.to_string()))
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

/// Joins `path` onto `dir`, refusing anything that escapes `dir`.
fn safe_join(dir: &Path, path: &str) -> std::result::Result<PathBuf, Error> {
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
    let mut out = dir.to_path_buf();
    for component in Path::new(path).components() {
        match component {
            Component::Normal(part) => out.push(part),
            _ => {
                return Err(Error::SnapshotRequest(format!(
                    "input path {path:?} escapes the inputs directory"
                )));
            }
        }
    }
    Ok(out)
}

async fn fetch_atomic(
    client: &reqwest::Client,
    file: &InputFile,
    dir: &Path,
    remaining: &AtomicU64,
    deadline: Instant,
) -> Result<u64, Error> {
    let target = safe_join(dir, &file.path)?;
    let bytes = match tokio::time::timeout_at(
        deadline,
        download_atomic(client, &file.url, &target, remaining, deadline),
    )
    .await
    {
        Ok(result) => result?,
        Err(_) => return Err(Error::SnapshotRequest("input request timed out".to_owned())),
    };
    if let Some(modified) = file.modified {
        set_modified(&target, modified);
    }
    Ok(bytes)
}

/// Sets a file's modification time to `unix_secs`, best effort: a file
/// whose time cannot be set still holds the right content.
pub(crate) fn set_modified(target: &Path, unix_secs: i64) {
    let Ok(secs) = u64::try_from(unix_secs) else {
        return;
    };
    let time = std::time::UNIX_EPOCH + Duration::from_secs(secs);
    let result = std::fs::File::options()
        .write(true)
        .open(target)
        .and_then(|file| file.set_modified(time));
    if let Err(error) = result {
        tracing::warn!(%error, path = %target.display(), "a fetched file kept its download time");
    }
}

/// Removes the sibling temporary file on errors, timeout, or cancellation.
struct Temporary(PathBuf);

impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Atomically deducts `length` from `remaining`, zeroing and failing if `length`
/// exceeds the remaining budget.
fn consume_budget(remaining: &AtomicU64, length: u64) -> Result<(), Error> {
    let mut current = remaining.load(Ordering::Relaxed);
    loop {
        if length > current {
            let _ = remaining.compare_exchange_weak(
                current,
                0,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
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
    let budget = AtomicU64::new(*remaining);
    let result = download_atomic(client, url, target, &budget, deadline).await;
    *remaining = budget.load(Ordering::Relaxed);
    result
}

async fn download_atomic(
    client: &reqwest::Client,
    url: &Url,
    target: &Path,
    remaining: &AtomicU64,
    deadline: Instant,
) -> Result<u64, Error> {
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
    let parent = target.parent().expect("joined input has a parent");
    std::fs::create_dir_all(parent)
        .map_err(|error| Error::SnapshotRequest(format!("creating input directory: {error}")))?;
    // create_new prevents following a pre-existing temporary-file symlink.
    let (temporary, file) = loop {
        let sequence = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let path = parent.join(format!(
            ".daimyo-input-{}-{sequence}.tmp",
            std::process::id()
        ));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(file) => break (Temporary(path), file),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(Error::SnapshotRequest(format!(
                    "creating input temporary file: {error}"
                )));
            }
        }
    };
    let mut file = tokio::fs::File::from_std(file);
    let mut stream = response.bytes_stream();
    let mut bytes = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| {
            Error::SnapshotRequest(format!("reading input: {}", error.without_url()))
        })?;
        let length = chunk.len() as u64;
        // Failed transfers still consume their share of the request's byte budget.
        consume_budget(remaining, length)?;
        file.write_all(&chunk)
            .await
            .map_err(|error| Error::SnapshotRequest(format!("writing input: {error}")))?;
        bytes += length;
    }
    file.flush()
        .await
        .map_err(|error| Error::SnapshotRequest(format!("flushing input: {error}")))?;
    drop(file);
    if Instant::now() >= deadline {
        return Err(Error::SnapshotRequest("input request timed out".to_owned()));
    }
    // Synchronous rename has no cancellation point that could commit after timeout.
    std::fs::rename(&temporary.0, target)
        .map_err(|error| Error::SnapshotRequest(format!("replacing input: {error}")))?;
    Ok(bytes)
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
}
