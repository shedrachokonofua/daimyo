//! Memory sync and the built-in MCP endpoint (§11c.3).
//!
//! The fake org-bucket and API upstreams run in-process on ephemeral ports;
//! the sidecar under test binds its fixed ports — the sync uploads through
//! its own S3 proxy on 15007 and reports through its API proxy on 15003, so
//! the granted prefix and the injected task token are exercised too. Every
//! test here holds [`SERVER`].

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::extract::{OriginalUri, Path as AxumPath, State};
use bytes::Bytes;
use daimyo_types::contract::ports;
use daimyo_types::crd::{S3Access, S3Prefix};
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::memory::{
    BaselineDoc, MAX_DOC_BYTES, MemoryAccess, MemoryStorage, MemorySync, SyncMount,
};
use http_body_util::{BodyExt, Full};
use hyper::{Request, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::bin_tests::ServerHandle;
use crate::config::SidecarConfig;
use crate::memory::{self, SyncResult, Syncer};
use crate::test_support::SERVER;

/// The org bucket the fake S3 upstream serves.
const BUCKET: &str = "daimyo-test";
/// The store every fake mount syncs.
const STORE: &str = "notes";
/// That store's live prefix.
const PREFIX: &str = "memory/notes/";
/// The sync's internal credential: the grants file carries it, the agent
/// process never learns it (§11c.3).
const SYNC_TOKEN: &str = "sync-token";

/// The task whose grants the rig serves.
const TASK: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
/// The body the fake `:search` answers with.
const SEARCH_BODY: &str =
    r#"{"items":[{"path":"a.md","score":1.5,"snippet":"hello","version":2,"matched":"text"}]}"#;

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "daimyo-memory-{}-{}-{}",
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

/// One request a fake upstream saw.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Seen {
    method: String,
    path: String,
    authorization: Option<String>,
    body: Bytes,
}

/// The recorded requests of one fake upstream.
#[derive(Default)]
struct Requests(parking_lot::Mutex<Vec<Seen>>);

impl Requests {
    fn push(&self, seen: Seen) {
        self.0.lock().push(seen);
    }

    fn all(&self) -> Vec<Seen> {
        self.0.lock().clone()
    }

    fn ending_with(&self, suffix: &str) -> Vec<Seen> {
        self.all()
            .into_iter()
            .filter(|seen| seen.path.ends_with(suffix))
            .collect()
    }
}

/// The fake org-bucket endpoint behind the sidecar's S3 proxy.
#[derive(Default)]
struct S3Upstream {
    requests: Requests,
}

/// The fake Daimyo API behind the sidecar's API proxy: answers `:sync` and
/// `:search`, and fails `:sync` reports while told to.
#[derive(Default)]
struct ApiUpstream {
    requests: Requests,
    fail_syncs: AtomicBool,
    /// The next `:sync` never answers, as a wedged engine would not.
    hang_next_sync: AtomicBool,
    /// `:search` answers the 422 problem of a store created with search off.
    search_disabled: AtomicBool,
    /// The store's current documents a `:sync` answers, as a merging engine
    /// does; unset, it answers as an engine older than merging.
    current: std::sync::Mutex<Option<Value>>,
    /// Bodies served at `GET /bodies/<name>`, standing in for presigned GETs.
    bodies: std::sync::Mutex<HashMap<String, String>>,
}

/// Records one request as the fake upstreams see it.
fn see(method: &http::Method, headers: &http::HeaderMap, path: &str, body: &Bytes) -> Seen {
    Seen {
        method: method.to_string(),
        path: format!("/{path}"),
        authorization: headers
            .get(http::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        body: body.clone(),
    }
}

/// One object request through the S3 proxy: record it, answer like a bucket.
async fn s3_object(
    State(upstream): State<Arc<S3Upstream>>,
    method: http::Method,
    headers: http::HeaderMap,
    OriginalUri(uri): OriginalUri,
    body: Bytes,
) -> axum::response::Response {
    upstream.requests.push(see(
        &method,
        &headers,
        uri.path().trim_start_matches('/'),
        &body,
    ));
    let status = if method == http::Method::DELETE {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::OK
    };
    axum::response::Response::builder()
        .status(status)
        .body(axum::body::Body::empty())
        .unwrap()
}

/// One API request through the API proxy: record it, answer the verbs.
async fn api_route(
    State(upstream): State<Arc<ApiUpstream>>,
    method: http::Method,
    headers: http::HeaderMap,
    AxumPath(path): AxumPath<String>,
    body: Bytes,
) -> axum::response::Response {
    upstream.requests.push(see(&method, &headers, &path, &body));
    let full = format!("/{path}");
    if method == http::Method::GET
        && let Some(name) = full.strip_prefix("/bodies/")
    {
        let body = upstream.bodies.lock().unwrap().get(name).cloned();
        return match body {
            Some(body) => axum::response::Response::builder()
                .status(StatusCode::OK)
                .body(axum::body::Body::from(body))
                .unwrap(),
            None => json_reply(StatusCode::NOT_FOUND, json!({"error": "no body"})),
        };
    }
    if full.ends_with(":sync") {
        if upstream.hang_next_sync.swap(false, Ordering::AcqRel) {
            // Longer than any test waits; the sidecar must give up before this.
            tokio::time::sleep(Duration::from_secs(600)).await;
        }
        if upstream.fail_syncs.load(Ordering::Acquire) {
            return json_reply(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "failing on purpose"}),
            );
        }
        let versions = serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|value| value.get("changes").and_then(Value::as_array).map(Vec::len))
            .unwrap_or(0);
        let mut summary = json!({"versions": versions, "unchanged": 0, "refused": 0});
        if let Some(current) = upstream.current.lock().unwrap().clone() {
            summary["current"] = current;
        }
        return json_reply(StatusCode::OK, summary);
    }
    if full.ends_with(":search") {
        if upstream.search_disabled.load(Ordering::Acquire) {
            return json_reply(
                StatusCode::UNPROCESSABLE_ENTITY,
                json!({
                    "title": "Invalid input",
                    "status": 422,
                    "detail": "search is disabled for memory store notes: it was created with search off, so memory_search cannot answer; list and read its documents instead",
                }),
            );
        }
        return axum::response::Response::builder()
            .status(StatusCode::OK)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(SEARCH_BODY))
            .unwrap();
    }
    if full.ends_with(":list") {
        return json_reply(
            StatusCode::OK,
            json!({ "items": [{ "conversation": "s1", "kind": "session", "agent": "planner", "turnCount": 2 }] }),
        );
    }
    if full.ends_with(":read") {
        return json_reply(
            StatusCode::OK,
            json!({ "conversation": "s1", "totalTurns": 2, "fromTurn": 1, "toTurn": 2, "truncated": false, "text": "user: hi" }),
        );
    }
    if full.ends_with(":query") {
        return json_reply(
            StatusCode::OK,
            json!({ "columns": ["n"], "rows": [[2]], "rowCount": 1, "truncated": false, "snapshotTruncated": false }),
        );
    }
    json_reply(StatusCode::NOT_FOUND, json!({"error": "unexpected route"}))
}

/// One JSON answer of a fake upstream.
fn json_reply(status: StatusCode, body: Value) -> axum::response::Response {
    axum::response::Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap()
}

/// Serves a fake upstream on an ephemeral port and returns its base URL.
async fn spawn(router: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, router).await.ok();
    });
    base
}

/// The fake org-bucket endpoint.
async fn spawn_s3(upstream: Arc<S3Upstream>) -> String {
    spawn(
        axum::Router::new()
            .route("/{*path}", axum::routing::any(s3_object))
            .with_state(upstream),
    )
    .await
}

/// The fake Daimyo API endpoint.
async fn spawn_api(upstream: Arc<ApiUpstream>) -> String {
    spawn(
        axum::Router::new()
            .route("/{*path}", axum::routing::any(api_route))
            .with_state(upstream),
    )
    .await
}

/// A running sidecar between two fake upstreams, plus a memory mount dir.
struct Rig {
    s3: Arc<S3Upstream>,
    api: Arc<ApiUpstream>,
    s3_base: String,
    api_base: String,
    mount: TempDir,
    spool: TempDir,
    shutdown: CancellationToken,
    handle: Option<ServerHandle>,
    _server: tokio::sync::MutexGuard<'static, ()>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Rig {
    /// A `MemorySync` with one `write` mount over this rig's dir.
    fn memory(&self, access: MemoryAccess, baseline: Vec<BaselineDoc>) -> MemorySync {
        MemorySync {
            bucket: BUCKET.into(),
            token: SecretString::new(SYNC_TOKEN),
            interval_secs: 60,
            storage: None,
            mounts: vec![SyncMount {
                store: STORE.into(),
                dir: self.mount.path().display().to_string(),
                access,
                prefix: PREFIX.into(),
                baseline,
            }],
        }
    }

    /// A `memory` section the sidecar's grants carry, with a mount the test
    /// host has no directory of: the sync loop's writes find nothing, while
    /// a `Syncer` the test drives itself walks a real directory and reaches
    /// the bucket through the endpoint's memory credential (§11c.3).
    fn agent_memory() -> MemorySync {
        MemorySync {
            bucket: BUCKET.into(),
            token: SecretString::new(SYNC_TOKEN),
            interval_secs: 3600,
            storage: None,
            mounts: vec![SyncMount {
                store: STORE.into(),
                dir: "/memory/notes".to_owned(),
                access: MemoryAccess::Write,
                prefix: PREFIX.into(),
                baseline: Vec::new(),
            }],
        }
    }

    /// A grants file for this rig's upstreams, with `memory` when given.
    fn grants(&self, memory: Option<MemorySync>) -> GrantsFile {
        grants(&self.s3_base, &self.api_base, memory)
    }

    /// Writes `grants` into the rig's spool and returns the file's path.
    fn grants_file(&self, grants: &GrantsFile) -> PathBuf {
        let path = self.spool.path().join("grants.json");
        std::fs::write(&path, serde_json::to_vec(grants).unwrap()).unwrap();
        path
    }
}

/// Starts a rig. With `memory`, the sidecar also spawns the sync loop; the
/// built-in MCP endpoint is served whether or not memory is mounted.
async fn rig(memory: Option<MemorySync>) -> Rig {
    let s3 = Arc::new(S3Upstream::default());
    let api = Arc::new(ApiUpstream::default());
    let s3_base = spawn_s3(Arc::clone(&s3)).await;
    let api_base = spawn_api(Arc::clone(&api)).await;
    let mount = TempDir::new("mount");
    let spool = TempDir::new("spool");
    let grants = grants(&s3_base, &api_base, memory);
    let (shutdown, handle, server) = start_sidecar(grants).await;
    Rig {
        s3,
        api,
        s3_base,
        api_base,
        mount,
        spool,
        shutdown,
        handle: Some(handle),
        _server: server,
    }
}

/// A grants file for the upstreams at `s3_base` and `api_base`: the API and
/// S3 proxies every memory sync talks through, with `memory` when given.
fn grants(s3_base: &str, api_base: &str, memory: Option<MemorySync>) -> GrantsFile {
    let grants = GrantsFile::new(
        daimyo_types::workload::Workload::Task(TASK.parse().unwrap()),
        vec![
            IssuedGrant::DaimyoApi {
                name: "api".into(),
                upstream: api_base.parse().unwrap(),
                token: SecretString::new("task-token"),
            },
            IssuedGrant::S3 {
                name: "org".into(),
                endpoint: s3_base.parse().unwrap(),
                bucket: BUCKET.into(),
                region: "us-east-1".into(),
                prefixes: vec![S3Prefix {
                    prefix: PREFIX.into(),
                    access: S3Access::Write,
                }],
                access_key_id: "test-key".into(),
                secret_access_key: SecretString::new("test-secret"),
            },
        ],
    );
    match memory {
        Some(memory) => grants.with_memory(memory),
        None => grants,
    }
}

/// Starts a sidecar serving `grants` and waits for readiness.
///
/// Returns the server lock with the handle: the sidecar binds fixed ports,
/// so the test must hold the lock for the server's whole life.
async fn start_sidecar(
    grants: GrantsFile,
) -> (
    CancellationToken,
    ServerHandle,
    tokio::sync::MutexGuard<'static, ()>,
) {
    let config = SidecarConfig::from_grants(grants).unwrap();
    start_config(config).await
}

/// Starts a sidecar from `config` and waits for readiness; see [`start_sidecar`].
async fn start_config(
    config: SidecarConfig,
) -> (
    CancellationToken,
    ServerHandle,
    tokio::sync::MutexGuard<'static, ()>,
) {
    let server = SERVER.lock().await;
    let shutdown = CancellationToken::new();
    // `spawn_server` runs the sidecar on its own current-thread runtime. It
    // must not run on a multi-thread test worker whose thread the axum
    // upstreams share: parking that thread starves them (see `mcp_tests`).
    let handle = tokio::task::spawn_blocking({
        let shutdown = shutdown.clone();
        move || crate::bin_tests::spawn_server(config, shutdown)
    })
    .await
    .unwrap();
    let ready = format!("http://127.0.0.1:{}/readyz", ports::READINESS);
    for _ in 0..100 {
        if let Ok(response) = client().get(ready.parse().unwrap()).await
            && response.status() == StatusCode::OK
        {
            return (shutdown, handle, server);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("sidecar never became ready");
}

/// The test client.
fn client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

/// The baseline document of `body` at `path`.
fn baseline_doc(path: &str, body: &str) -> BaselineDoc {
    BaselineDoc {
        path: path.into(),
        sha256: sha256_of(body.as_bytes()),
        size_bytes: body.len() as i64,
    }
}

/// The lowercase hex sha256 of `bytes`.
fn sha256_of(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// The `:sync` reports that carried changes: a merge-aware sync also reports
/// on ticks with none, to learn what other writers recorded.
fn change_reports(api: &ApiUpstream) -> Vec<Seen> {
    api.requests
        .ending_with(":sync")
        .into_iter()
        .filter(|seen| {
            serde_json::from_slice::<Value>(&seen.body)
                .ok()
                .and_then(|report| {
                    report["changes"]
                        .as_array()
                        .map(|changes| !changes.is_empty())
                })
                .unwrap_or(false)
        })
        .collect()
}

#[tokio::test]
async fn a_changed_file_is_uploaded_and_reported() {
    let rig = rig(Some(Rig::agent_memory())).await;
    std::fs::write(rig.mount.path().join("a.md"), "# hello").unwrap();
    let mut syncer = Syncer::new(rig.memory(MemoryAccess::Write, vec![]));

    let result = syncer.sync_once().await;
    assert_eq!(
        result,
        SyncResult {
            mounts: 1,
            uploaded: 1,
            versions: 1,
            ..SyncResult::default()
        }
    );

    let seen = rig.s3.requests.all();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "PUT");
    assert_eq!(seen[0].path, format!("/{BUCKET}/{PREFIX}a.md"));
    assert_eq!(&seen[0].body[..], b"# hello");
    // The S3 proxy re-signed the sync's own upload with the grant credential.
    assert!(
        seen[0]
            .authorization
            .as_deref()
            .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256 ")),
        "{seen:?}"
    );

    let syncs = rig.api.requests.ending_with(":sync");
    assert_eq!(syncs.len(), 1);
    assert_eq!(syncs[0].path, "/v1/memory-stores/notes:sync");
    assert_eq!(syncs[0].authorization.as_deref(), Some("Bearer task-token"));
    let report: Value = serde_json::from_slice(&syncs[0].body).unwrap();
    assert_eq!(report["changes"].as_array().unwrap().len(), 1);
    assert_eq!(report["changes"][0]["path"], "a.md");
    assert_eq!(report["changes"][0]["sha256"], sha256_of(b"# hello"));
    assert_eq!(report["changes"][0]["sizeBytes"], 7);
    assert!(
        report["changes"][0].get("deleted").is_none(),
        "a live change omits deleted"
    );
    // A new document starts from no stored version, and the report says
    // what the mount knows of the store: nothing yet.
    assert!(report["changes"][0].get("baseSha256").is_none());
    assert_eq!(report["known"], json!([]));

    // The successful report moved the baseline: the next sync uploads
    // nothing and reports no change, only what the mount now knows.
    let second = syncer.sync_once().await;
    assert_eq!(
        second,
        SyncResult {
            mounts: 1,
            ..SyncResult::default()
        }
    );
    assert_eq!(rig.s3.requests.all().len(), 1);
    let syncs = rig.api.requests.ending_with(":sync");
    assert_eq!(syncs.len(), 2);
    let report: Value = serde_json::from_slice(&syncs[1].body).unwrap();
    assert_eq!(report["changes"], json!([]));
    assert_eq!(report["known"][0]["path"], "a.md");
    assert_eq!(report["known"][0]["sha256"], sha256_of(b"# hello"));
}

/// The agent-facing S3 endpoint never opens `memory/`, read or write: a
/// direct PUT, DELETE, GET or LIST under the store is refused, while the
/// mount's own sync — the only write-back path — records the same store
/// (§11c.3).
#[tokio::test]
async fn a_direct_memory_write_is_refused_while_the_mount_still_syncs() {
    let rig = rig(Some(Rig::agent_memory())).await;
    std::fs::write(rig.mount.path().join("a.md"), "# hello").unwrap();
    let mut syncer = Syncer::new(rig.memory(MemoryAccess::Write, vec![]));
    let result = syncer.sync_once().await;
    assert_eq!(result.uploaded, 1, "{result:?}");
    assert_eq!(result.versions, 1, "{result:?}");
    let seen = rig.s3.requests.all();
    assert_eq!(seen.len(), 1, "{seen:?}");

    // The same keys, written from the agent's side of the endpoint: refused,
    // because the mount's sync holds the credential and the agent does not.
    let target = |path: String| format!("http://127.0.0.1:{}/{path}", ports::S3);
    for (method, target) in [
        ("PUT", target(format!("{BUCKET}/{PREFIX}x.md"))),
        ("DELETE", target(format!("{BUCKET}/{PREFIX}x.md"))),
        ("GET", target(format!("{BUCKET}/{PREFIX}x.md"))),
        (
            "GET",
            target(format!("{BUCKET}?list-type=2&prefix={PREFIX}")),
        ),
    ] {
        let response = client()
            .request(
                Request::builder()
                    .method(method)
                    .uri(&target)
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .expect("the sidecar answers");
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "{method} {target}"
        );
    }
    // No refused request reached the bucket.
    assert_eq!(rig.s3.requests.all().len(), 1, "no refused write landed");
}

#[tokio::test]
async fn a_write_in_a_live_session_is_synced_without_an_exec_or_a_close() {
    // A session pod boots with an empty baseline and one `write` mount, and
    // its sync loop ticks every second. A document the agent writes mid-session
    // must reach the bucket and the engine within a few seconds, with no
    // `memory-sync` exec and no session close (§11c.3).
    let mount = TempDir::new("session-mount");
    let memory = MemorySync {
        bucket: BUCKET.into(),
        token: SecretString::new(SYNC_TOKEN),
        interval_secs: 1,
        storage: None,
        mounts: vec![SyncMount {
            store: STORE.into(),
            dir: mount.path().display().to_string(),
            access: MemoryAccess::Write,
            prefix: PREFIX.into(),
            baseline: vec![],
        }],
    };
    let rig = rig(Some(memory)).await;
    // Let the loop's first tick run over the still-empty mount.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(rig.s3.requests.all().is_empty());
    std::fs::write(mount.path().join("session.md"), "# mid-session").unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline && change_reports(&rig.api).is_empty() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let uploads = rig.s3.requests.all();
    assert_eq!(uploads.len(), 1, "{uploads:?}");
    assert_eq!(uploads[0].method, "PUT");
    assert_eq!(uploads[0].path, format!("/{BUCKET}/{PREFIX}session.md"));
    let syncs = change_reports(&rig.api);
    assert_eq!(syncs.len(), 1, "{syncs:?}");
    let report: Value = serde_json::from_slice(&syncs[0].body).unwrap();
    assert_eq!(report["changes"][0]["path"], "session.md");
}

#[tokio::test]
async fn a_renewed_session_grants_file_keeps_the_sync_running() {
    // A session pod's sidecar re-reads its grants file, which a renewal
    // rewrites with a fresh token and keys while the sync loop runs (§9.1).
    let s3 = Arc::new(S3Upstream::default());
    let api = Arc::new(ApiUpstream::default());
    let s3_base = spawn_s3(Arc::clone(&s3)).await;
    let api_base = spawn_api(Arc::clone(&api)).await;
    let mount = TempDir::new("session-mount");
    let spool = TempDir::new("session-spool");
    let memory = MemorySync {
        bucket: BUCKET.into(),
        token: SecretString::new(SYNC_TOKEN),
        interval_secs: 1,
        storage: None,
        mounts: vec![SyncMount {
            store: STORE.into(),
            dir: mount.path().display().to_string(),
            access: MemoryAccess::Write,
            prefix: PREFIX.into(),
            baseline: vec![],
        }],
    };
    let path = spool.path().join("grants.json");
    let launch = grants(&s3_base, &api_base, Some(memory.clone()));
    let launch_memory = Some(memory);
    std::fs::write(&path, serde_json::to_vec(&launch).unwrap()).unwrap();
    let config = SidecarConfig::from_grants_at(path.clone(), launch).unwrap();
    let (shutdown, handle, _server) = start_config(config).await;
    let renewed = serde_json::to_string(&grants(&s3_base, &api_base, launch_memory))
        .unwrap()
        .replace("\"task-token\"", "\"task-token-2\"");
    std::fs::write(&path, renewed.as_bytes()).unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    std::fs::write(mount.path().join("session.md"), "# renewed").unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline && change_reports(&api).is_empty() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    shutdown.cancel();
    let _ = handle.join();
    let syncs = change_reports(&api);
    assert_eq!(syncs.len(), 1, "{syncs:?}");
    assert_eq!(
        syncs[0].authorization.as_deref(),
        Some("Bearer task-token-2")
    );
}

#[tokio::test]
async fn a_report_that_never_answers_does_not_stop_the_sync_loop() {
    // Run the real server and its worker on this current-thread runtime so
    // advancing its clock expires the actual request, not just the test timer.
    tokio::task::LocalSet::new()
        .run_until(async {
            let _server = SERVER.lock().await;
            let s3 = Arc::new(S3Upstream::default());
            let api = Arc::new(ApiUpstream::default());
            api.hang_next_sync.store(true, Ordering::Release);
            let s3_base = spawn_s3(s3).await;
            let api_base = spawn_api(Arc::clone(&api)).await;
            let mount = TempDir::new("session-mount");
            std::fs::write(mount.path().join("session.md"), "# wedged").unwrap();
            let memory = MemorySync {
                bucket: BUCKET.into(),
                token: SecretString::new(SYNC_TOKEN),
                interval_secs: 1,
                storage: None,
                mounts: vec![SyncMount {
                    store: STORE.into(),
                    dir: mount.path().display().to_string(),
                    access: MemoryAccess::Write,
                    prefix: PREFIX.into(),
                    baseline: vec![],
                }],
            };
            let config =
                SidecarConfig::from_grants(grants(&s3_base, &api_base, Some(memory))).unwrap();
            let shutdown = CancellationToken::new();
            let server = tokio::task::spawn_local(crate::server::serve(config, shutdown.clone()));
            let ready = format!("http://127.0.0.1:{}/readyz", ports::READINESS);
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Ok(response) = client().get(ready.parse().unwrap()).await
                        && response.status() == StatusCode::OK
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                while api.requests.ending_with(":sync").is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("sidecar starts and sends the first report");

            let first = api.requests.ending_with(":sync");
            assert_eq!(first.len(), 1, "the first report is still hung");
            let first_report: Value = serde_json::from_slice(&first[0].body).unwrap();
            assert_eq!(first_report["changes"][0]["path"], "session.md");

            tokio::time::pause();
            tokio::time::advance(
                daimyo_workload::memory::SYNC_REQUEST_TIMEOUT + Duration::from_secs(1),
            )
            .await;
            tokio::time::resume();
            tokio::time::timeout(Duration::from_secs(10), async {
                while api.requests.ending_with(":sync").len() < 2 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the loop retries after the hung report times out");
            let syncs = api.requests.ending_with(":sync");
            let report: Value = serde_json::from_slice(&syncs[1].body).unwrap();
            assert_eq!(report["changes"], first_report["changes"]);
            assert_eq!(report["changes"][0]["path"], "session.md");

            shutdown.cancel();
            server.await.unwrap().unwrap();
        })
        .await;
}

#[tokio::test]
async fn a_per_user_mount_is_uploaded_under_the_callers_namespace() {
    // A per-user namespace is `users/<person>`, and a service's person carries
    // a `:` (`ci:marrow`). The key is signed and sent with the `:` spelled
    // `%3A`, which is what the bucket computes its signature over; unencoded,
    // the upload is refused and the document is never recorded (§11c.3).
    let rig = rig(Some(Rig::agent_memory())).await;
    std::fs::write(rig.mount.path().join("profile.md"), "# ada").unwrap();
    let mut syncer = Syncer::new(MemorySync {
        bucket: BUCKET.into(),
        token: SecretString::new(SYNC_TOKEN),
        interval_secs: 60,
        storage: None,
        mounts: vec![SyncMount {
            store: STORE.into(),
            dir: rig.mount.path().display().to_string(),
            access: MemoryAccess::Write,
            prefix: "memory/notes/users/ci:marrow/".into(),
            baseline: Vec::new(),
        }],
    });

    let result = syncer.sync_once().await;
    assert_eq!(result.uploaded, 1, "{result:?}");
    assert_eq!(result.versions, 1, "{result:?}");
    let seen = rig.s3.requests.all();
    assert_eq!(
        seen[0].path,
        format!("/{BUCKET}/memory/notes/users/ci%3Amarrow/profile.md")
    );
    let syncs = rig.api.requests.ending_with(":sync");
    assert_eq!(syncs.len(), 1);
    let report: Value = serde_json::from_slice(&syncs[0].body).unwrap();
    assert_eq!(report["changes"][0]["path"], "profile.md");
}

#[tokio::test]
async fn an_unchanged_file_is_not_uploaded_and_reports_no_change() {
    let rig = rig(Some(Rig::agent_memory())).await;
    std::fs::write(rig.mount.path().join("a.md"), "# hello").unwrap();
    let mut syncer =
        Syncer::new(rig.memory(MemoryAccess::Write, vec![baseline_doc("a.md", "# hello")]));

    let result = syncer.sync_once().await;
    assert_eq!(
        result,
        SyncResult {
            mounts: 1,
            ..SyncResult::default()
        }
    );
    assert!(rig.s3.requests.all().is_empty());
    let syncs = rig.api.requests.ending_with(":sync");
    assert_eq!(syncs.len(), 1);
    let report: Value = serde_json::from_slice(&syncs[0].body).unwrap();
    assert_eq!(report["changes"], json!([]));
    assert_eq!(report["known"][0]["path"], "a.md");
}

#[tokio::test]
async fn a_removed_baseline_file_is_deleted_and_reported() {
    let rig = rig(Some(Rig::agent_memory())).await;
    let mut syncer = Syncer::new(rig.memory(
        MemoryAccess::Write,
        vec![
            baseline_doc("gone.md", "bye"),
            baseline_doc("kept.md", "stay"),
        ],
    ));
    std::fs::write(rig.mount.path().join("kept.md"), "stay").unwrap();

    let result = syncer.sync_once().await;
    assert_eq!(
        result,
        SyncResult {
            mounts: 1,
            uploaded: 0,
            deleted: 1,
            versions: 1,
            unchanged: 0,
            refused: 0,
            failed: 0,
            merged: 0,
            pulled: 0,
        }
    );

    let seen = rig.s3.requests.all();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "DELETE");
    assert_eq!(seen[0].path, format!("/{BUCKET}/{PREFIX}gone.md"));

    let syncs = rig.api.requests.ending_with(":sync");
    assert_eq!(syncs.len(), 1);
    let report: Value = serde_json::from_slice(&syncs[0].body).unwrap();
    assert_eq!(report["changes"].as_array().unwrap().len(), 1);
    assert_eq!(report["changes"][0]["path"], "gone.md");
    assert_eq!(report["changes"][0]["deleted"], true);
    assert!(report["changes"][0].get("sha256").is_none());
}

#[tokio::test]
async fn a_read_only_mount_is_never_synced() {
    let rig = rig(Some(Rig::agent_memory())).await;
    std::fs::write(rig.mount.path().join("a.md"), "changed").unwrap();
    let mut syncer =
        Syncer::new(rig.memory(MemoryAccess::Read, vec![baseline_doc("gone.md", "bye")]));

    let result = syncer.sync_once().await;
    assert_eq!(result, SyncResult::default());
    assert!(rig.s3.requests.all().is_empty());
    assert!(rig.api.requests.all().is_empty());
    assert!(memory::open(Some(rig.memory(MemoryAccess::Read, vec![]))).is_none());
}

#[tokio::test]
async fn an_oversized_file_is_refused_and_not_uploaded() {
    let rig = rig(Some(Rig::agent_memory())).await;
    std::fs::write(
        rig.mount.path().join("big.md"),
        vec![b'a'; MAX_DOC_BYTES + 1],
    )
    .unwrap();
    std::fs::write(rig.mount.path().join("small.md"), "ok").unwrap();
    // The oversized file stands in for a live document: refusing it must
    // neither upload it nor delete what the store already holds.
    let mut syncer =
        Syncer::new(rig.memory(MemoryAccess::Write, vec![baseline_doc("big.md", "old")]));

    let result = syncer.sync_once().await;
    assert_eq!(
        result,
        SyncResult {
            mounts: 1,
            uploaded: 1,
            deleted: 0,
            versions: 1,
            unchanged: 0,
            refused: 1,
            failed: 0,
            merged: 0,
            pulled: 0,
        }
    );

    let seen = rig.s3.requests.all();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "PUT");
    assert_eq!(seen[0].path, format!("/{BUCKET}/{PREFIX}small.md"));

    let syncs = rig.api.requests.ending_with(":sync");
    assert_eq!(syncs.len(), 1);
    let report: Value = serde_json::from_slice(&syncs[0].body).unwrap();
    assert_eq!(report["changes"].as_array().unwrap().len(), 1);
    assert_eq!(report["changes"][0]["path"], "small.md");
}

#[tokio::test]
async fn a_failing_report_keeps_the_baseline_for_the_next_sync() {
    let rig = rig(Some(Rig::agent_memory())).await;
    std::fs::write(rig.mount.path().join("a.md"), "# hello").unwrap();
    let mut syncer = Syncer::new(rig.memory(MemoryAccess::Write, vec![]));

    rig.api.fail_syncs.store(true, Ordering::Release);
    let first = syncer.sync_once().await;
    assert_eq!(first.uploaded, 1);
    assert_eq!(first.versions, 0);
    assert_eq!(first.failed, 1);

    rig.api.fail_syncs.store(false, Ordering::Release);
    let second = syncer.sync_once().await;
    assert_eq!(
        second,
        SyncResult {
            mounts: 1,
            uploaded: 1,
            deleted: 0,
            versions: 1,
            unchanged: 0,
            refused: 0,
            failed: 0,
            merged: 0,
            pulled: 0,
        }
    );
    // The failed report left the baseline alone, so the retry re-uploaded
    // the body and reported it again.
    assert_eq!(rig.s3.requests.all().len(), 2);
    assert_eq!(rig.api.requests.ending_with(":sync").len(), 2);
}

/// The production shape: the agent declares no `s3` grant, so the pod's only
/// way to the org bucket is the memory section's own storage credential.
/// Before it, no listener ever bound the S3 port, every upload was refused
/// at connect, and no document was ever recorded.
#[tokio::test]
async fn a_pod_without_an_s3_grant_syncs_through_the_memory_storage_credential() {
    let s3 = Arc::new(S3Upstream::default());
    let api = Arc::new(ApiUpstream::default());
    let s3_base = spawn_s3(Arc::clone(&s3)).await;
    let api_base = spawn_api(Arc::clone(&api)).await;
    let mount = TempDir::new("mount");
    let spool = TempDir::new("spool");
    let memory = MemorySync {
        storage: Some(MemoryStorage {
            endpoint: s3_base.parse().unwrap(),
            region: "us-east-1".into(),
            access_key_id: "test-key".into(),
            secret_access_key: SecretString::new("test-secret"),
        }),
        ..Rig::agent_memory()
    };
    let grants = GrantsFile::new(
        daimyo_types::workload::Workload::Task(TASK.parse().unwrap()),
        vec![IssuedGrant::DaimyoApi {
            name: "api".into(),
            upstream: api_base.parse().unwrap(),
            token: SecretString::new("task-token"),
        }],
    )
    .with_memory(memory);
    let (shutdown, handle, server) = start_sidecar(grants).await;
    let rig = Rig {
        s3,
        api,
        s3_base,
        api_base,
        mount,
        spool,
        shutdown,
        handle: Some(handle),
        _server: server,
    };
    std::fs::write(rig.mount.path().join("a.md"), "# hello").unwrap();
    let mut syncer = Syncer::new(rig.memory(MemoryAccess::Write, vec![]));

    let result = syncer.sync_once().await;

    assert_eq!(result.uploaded, 1, "{result:?}");
    assert_eq!(result.versions, 1, "{result:?}");
    assert_eq!(result.failed, 0, "{result:?}");
    let seen = rig.s3.requests.all();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "PUT");
    assert_eq!(seen[0].path, format!("/{BUCKET}/{PREFIX}a.md"));
    assert_eq!(rig.api.requests.ending_with(":sync").len(), 1);
}

#[tokio::test]
async fn the_memory_sync_result_line_is_one_json_object() {
    let result = SyncResult {
        mounts: 1,
        uploaded: 2,
        deleted: 3,
        versions: 4,
        unchanged: 5,
        refused: 6,
        failed: 7,
        merged: 8,
        pulled: 9,
    };
    let line = serde_json::to_string(&result).unwrap();
    assert_eq!(
        line,
        r#"{"mounts":1,"uploaded":2,"deleted":3,"versions":4,"unchanged":5,"refused":6,"failed":7,"merged":8,"pulled":9}"#
    );
    let parsed: Value = serde_json::from_str(&line).unwrap();
    let mut keys: Vec<&str> = parsed
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "deleted",
            "failed",
            "merged",
            "mounts",
            "pulled",
            "refused",
            "unchanged",
            "uploaded",
            "versions"
        ]
    );
    assert_eq!(
        serde_json::from_value::<SyncResult>(parsed).unwrap(),
        result
    );
}

#[tokio::test]
async fn a_one_shot_sync_replaces_as_before_merging() {
    // `memory-sync` falls back to this when the pod's syncer cannot answer:
    // it only knows the launch baseline, so it claims no base version and
    // the engine replaces rather than merges.
    let rig = rig(Some(Rig::agent_memory())).await;
    std::fs::write(rig.mount.path().join("a.md"), "# hello").unwrap();
    let mut syncer =
        Syncer::one_shot(rig.memory(MemoryAccess::Write, vec![baseline_doc("a.md", "old")]));

    let result = syncer.sync_once().await;

    assert_eq!(result.uploaded, 1, "{result:?}");
    let syncs = rig.api.requests.ending_with(":sync");
    assert_eq!(syncs.len(), 1);
    let report: Value = serde_json::from_slice(&syncs[0].body).unwrap();
    assert!(report.get("known").is_none(), "{report}");
    assert!(report["changes"][0].get("baseSha256").is_none(), "{report}");

    // An unknown argument is refused.
    let error = memory::sync_command(&["--nonsense".into()])
        .await
        .unwrap_err();
    assert!(matches!(error, crate::error::Error::MemoryRequest(_)));
}

#[tokio::test]
async fn the_memory_sync_subcommand_asks_the_running_syncer() {
    // The engine execs `memory-sync` at turn end. The pod's own syncer holds
    // the baseline as it moved; a one-shot sync from the launch baseline
    // would name a stale base and merge the session's edit with its own
    // earlier version (§11c.3).
    let mount = TempDir::new("exec-mount");
    let memory = MemorySync {
        bucket: BUCKET.into(),
        token: SecretString::new(SYNC_TOKEN),
        interval_secs: 3600,
        storage: None,
        mounts: vec![SyncMount {
            store: STORE.into(),
            dir: mount.path().display().to_string(),
            access: MemoryAccess::Write,
            prefix: PREFIX.into(),
            baseline: vec![baseline_doc("a.md", "v1")],
        }],
    };
    std::fs::write(mount.path().join("a.md"), "v1").unwrap();
    let rig = rig(Some(memory.clone())).await;
    std::fs::write(mount.path().join("a.md"), "v2").unwrap();
    let file = rig.grants_file(&rig.grants(Some(memory)));
    memory::sync_command(&["--grants".into(), file.display().to_string()])
        .await
        .unwrap();
    std::fs::write(mount.path().join("a.md"), "v3").unwrap();
    memory::sync_command(&["--grants".into(), file.display().to_string()])
        .await
        .unwrap();

    // The second exec's change starts from the version the first one
    // recorded, not from the launch baseline.
    let reports = change_reports(&rig.api);
    let last: Value = serde_json::from_slice(&reports.last().unwrap().body).unwrap();
    assert_eq!(last["changes"][0]["path"], "a.md");
    assert_eq!(last["changes"][0]["baseSha256"], sha256_of(b"v2"));
    assert!(last.get("known").is_some(), "{last}");
}

#[tokio::test]
async fn a_newer_store_version_replaces_an_untouched_copy_and_becomes_the_base() {
    // Another session recorded a newer `a.md`, and the engine merged this
    // mount's edit of `b.md` with a newer `b.md`. The sync brings both into
    // the mount with their write times; the agent's next edit of `a.md`
    // starts from the version it now holds (§11c.3).
    let rig = rig(Some(Rig::agent_memory())).await;
    std::fs::write(rig.mount.path().join("a.md"), "old").unwrap();
    std::fs::write(rig.mount.path().join("b.md"), "mine").unwrap();
    let mut syncer = Syncer::new(rig.memory(
        MemoryAccess::Write,
        vec![baseline_doc("a.md", "old"), baseline_doc("b.md", "base")],
    ));
    let api = &rig.api_base;
    rig.api.bodies.lock().unwrap().extend([
        ("a".to_owned(), "new".to_owned()),
        ("b".to_owned(), "theirs\nmine".to_owned()),
    ]);
    let current = json!([
        {"path": "a.md", "sha256": sha256_of(b"new"), "sizeBytes": 3,
         "modified": 1_763_000_000, "url": format!("{api}/bodies/a")},
        {"path": "b.md", "sha256": sha256_of(b"theirs\nmine"), "sizeBytes": 11,
         "modified": 1_763_000_100, "url": format!("{api}/bodies/b")},
    ]);
    *rig.api.current.lock().unwrap() = Some(current);

    let result = syncer.sync_once().await;
    assert_eq!(result.pulled, 2, "{result:?}");
    assert_eq!(result.failed, 0, "{result:?}");
    let report: Value = serde_json::from_slice(&change_reports(&rig.api)[0].body).unwrap();
    assert_eq!(report["changes"][0]["path"], "b.md");
    assert_eq!(report["changes"][0]["baseSha256"], sha256_of(b"base"));
    let a = rig.mount.path().join("a.md");
    assert_eq!(std::fs::read_to_string(&a).unwrap(), "new");
    assert_eq!(
        std::fs::read_to_string(rig.mount.path().join("b.md")).unwrap(),
        "theirs\nmine"
    );
    let modified = std::fs::metadata(&a).unwrap().modified().unwrap();
    assert_eq!(
        modified,
        std::time::UNIX_EPOCH + Duration::from_secs(1_763_000_000)
    );

    std::fs::write(&a, "new\nmore").unwrap();
    syncer.sync_once().await;
    let reports = change_reports(&rig.api);
    let report: Value = serde_json::from_slice(&reports.last().unwrap().body).unwrap();
    assert_eq!(report["changes"][0]["path"], "a.md");
    assert_eq!(report["changes"][0]["baseSha256"], sha256_of(b"new"));
}

#[tokio::test]
async fn an_edit_the_store_did_not_take_is_kept_and_retried() {
    // The engine refused the edit: the store still holds the version the
    // copy started from. Fetching it over the copy would lose the edit.
    let rig = rig(Some(Rig::agent_memory())).await;
    std::fs::write(rig.mount.path().join("a.md"), "edited").unwrap();
    let mut syncer =
        Syncer::new(rig.memory(MemoryAccess::Write, vec![baseline_doc("a.md", "old")]));
    rig.api
        .bodies
        .lock()
        .unwrap()
        .insert("a".to_owned(), "old".to_owned());
    *rig.api.current.lock().unwrap() = Some(json!([
        {"path": "a.md", "sha256": sha256_of(b"old"), "sizeBytes": 3,
         "modified": 1_763_000_000, "url": format!("{}/bodies/a", rig.api_base)},
    ]));

    let result = syncer.sync_once().await;
    assert_eq!(result.pulled, 0, "{result:?}");
    assert_eq!(
        std::fs::read_to_string(rig.mount.path().join("a.md")).unwrap(),
        "edited"
    );
    syncer.sync_once().await;
    assert_eq!(
        change_reports(&rig.api).len(),
        2,
        "the edit is offered again"
    );
}

#[tokio::test]
async fn the_built_in_mcp_endpoint_searches_the_mounted_store() {
    // The sidecar's own grants carry the memory section, and no `mcp` grant:
    // port 15006 must still answer the built-in endpoint (§11c.3).
    let rig = rig(Some(MemorySync {
        bucket: BUCKET.into(),
        token: SecretString::new(SYNC_TOKEN),
        interval_secs: 3600,
        storage: None,
        mounts: vec![SyncMount {
            store: STORE.into(),
            dir: "/memory/notes".into(),
            access: MemoryAccess::Write,
            prefix: PREFIX.into(),
            baseline: vec![],
        }],
    }))
    .await;

    let (status, _, body) = post_mcp(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": { "name": "test", "version": "0" },
        },
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["jsonrpc"], "2.0");
    assert_eq!(body["id"], 1);
    assert_eq!(body["result"]["serverInfo"]["name"], "daimyo");
    assert_eq!(body["result"]["protocolVersion"], "2025-06-18");

    // The initialized notification is answered 202 with an empty body.
    let request = Request::builder()
        .method(http::Method::POST)
        .uri(format!(
            "http://127.0.0.1:{}{}",
            ports::MCP,
            memory::MCP_PATH
        ))
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from_static(
            b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}",
        )))
        .unwrap();
    let response = client().request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert!(bytes.is_empty());

    let (status, headers, body) = post_mcp(&json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "memory_search",
            "arguments": { "query": "hello", "limit": 5 },
        },
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers.get(http::header::CONTENT_TYPE).unwrap(),
        "application/json"
    );
    assert_eq!(body["result"]["isError"], false);
    assert_eq!(body["result"]["content"][0]["type"], "text");
    // The answer is the store's, with what was said beside its documents:
    // the fake answers the recall route with the same list.
    let answer: Value =
        serde_json::from_str(body["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let fake: Value = serde_json::from_str(SEARCH_BODY).unwrap();
    assert_eq!(answer["items"], fake["items"]);
    assert_eq!(answer["conversations"], fake["items"]);

    // The calls went to the mounted store's `:search` and to the recall
    // route through the API proxy, with the task token the proxy injected.
    let searches = rig.api.requests.ending_with(":search");
    assert_eq!(searches.len(), 2);
    let to = |path: &str| {
        searches
            .iter()
            .find(|request| request.path == path)
            .unwrap_or_else(|| panic!("no search of {path}"))
    };
    let store = to("/v1/memory-stores/notes:search");
    assert_eq!(store.authorization.as_deref(), Some("Bearer task-token"));
    let sent: Value = serde_json::from_slice(&store.body).unwrap();
    assert_eq!(sent, json!({ "query": "hello", "limit": 5 }));
    let said = to("/v1/recall:search");
    assert_eq!(said.authorization.as_deref(), Some("Bearer task-token"));
    let sent: Value = serde_json::from_slice(&said.body).unwrap();
    assert_eq!(sent, json!({ "query": "hello", "limit": 4 }));

    // The sync loop the grants also spawned stays out of the object store:
    // the mount dir does not even exist on this host.
    assert!(rig.s3.requests.all().is_empty());
}

/// A store created with search off answers 422 with a problem document; the
/// tool must carry its detail to the agent instead of a bare status.
#[tokio::test]
async fn a_search_on_a_store_with_search_off_says_why() {
    let rig = rig(Some(Rig::agent_memory())).await;
    rig.api.search_disabled.store(true, Ordering::Release);

    let (status, _, body) = post_mcp(&json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": { "name": "memory_search", "arguments": { "query": "hello" } },
    }))
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"]["isError"], true);
    let text = body["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("422"), "{text}");
    assert!(
        text.contains("search is disabled for memory store notes"),
        "{text}"
    );
}

/// `recall_search` posts the question to the recall route through the API
/// proxy, with the task token, and names no person or agent: the engine
/// reads both from the token (§11c.3). A malformed call is a JSON-RPC error.
#[tokio::test]
async fn the_built_in_mcp_endpoint_searches_past_conversations() {
    let rig = rig(Some(Rig::agent_memory())).await;

    let (status, _, body) = post_mcp(&json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "tools/call",
        "params": {
            "name": "recall_search",
            "arguments": { "query": "the site you mentioned", "limit": 3, "since": "2026-11-01" },
        },
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"]["isError"], false);
    assert_eq!(body["result"]["content"][0]["text"], SEARCH_BODY);
    let searches = rig.api.requests.ending_with(":search");
    assert_eq!(searches.len(), 1);
    assert_eq!(searches[0].path, "/v1/recall:search");
    assert_eq!(
        searches[0].authorization.as_deref(),
        Some("Bearer task-token")
    );
    let sent: Value = serde_json::from_slice(&searches[0].body).unwrap();
    assert_eq!(
        sent,
        json!({ "query": "the site you mentioned", "limit": 3, "since": "2026-11-01" })
    );

    for arguments in [
        json!({}),
        json!({ "query": "x", "limit": "three" }),
        json!({ "query": "x", "until": 5 }),
    ] {
        let (_, _, body) = post_mcp(&json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "recall_search", "arguments": arguments },
        }))
        .await;
        assert_eq!(body["error"]["code"], -32602, "{body}");
    }

    // Filtered recall_search forwards agent, conversation, and tool.
    let (status, _, body) = post_mcp(&json!({
        "jsonrpc": "2.0",
        "id": 6,
        "method": "tools/call",
        "params": {
            "name": "recall_search",
            "arguments": {
                "query": "deploy",
                "agent": "ops",
                "conversation": "s1",
                "tool": "k8s_status"
            },
        },
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"]["isError"], false);
    let searches = rig.api.requests.ending_with(":search");
    let last_sent: Value = serde_json::from_slice(&searches.last().unwrap().body).unwrap();
    assert_eq!(
        last_sent,
        json!({ "query": "deploy", "agent": "ops", "conversation": "s1", "tool": "k8s_status" })
    );

    // recall_list, recall_read, recall_query proxy cleanly through the API with bearer token.
    let (status, _, body) = post_mcp(&json!({
        "jsonrpc": "2.0",
        "id": 7,
        "method": "tools/call",
        "params": {
            "name": "recall_list",
            "arguments": { "groupBy": "agent", "status": "ok", "limit": 10 },
        },
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"]["isError"], false);
    let lists = rig.api.requests.ending_with(":list");
    assert_eq!(lists.len(), 1);
    assert_eq!(lists[0].path, "/v1/recall:list");
    assert_eq!(
        serde_json::from_slice::<Value>(&lists[0].body).unwrap(),
        json!({ "groupBy": "agent", "status": "ok", "limit": 10 })
    );

    let (status, _, body) = post_mcp(&json!({
        "jsonrpc": "2.0",
        "id": 8,
        "method": "tools/call",
        "params": {
            "name": "recall_read",
            "arguments": { "conversation": "s1", "fromTurn": 1, "toTurn": 2, "includeTools": false },
        },
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"]["isError"], false);
    let reads = rig.api.requests.ending_with(":read");
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0].path, "/v1/recall:read");
    assert_eq!(
        serde_json::from_slice::<Value>(&reads[0].body).unwrap(),
        json!({ "conversation": "s1", "fromTurn": 1, "toTurn": 2, "includeTools": false })
    );

    let (status, _, body) = post_mcp(&json!({
        "jsonrpc": "2.0",
        "id": 9,
        "method": "tools/call",
        "params": {
            "name": "recall_query",
            "arguments": { "sql": "SELECT COUNT(*) AS n FROM turns", "since": "2026-11-01" },
        },
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"]["isError"], false);
    let queries = rig.api.requests.ending_with(":query");
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0].path, "/v1/recall:query");
    assert_eq!(
        serde_json::from_slice::<Value>(&queries[0].body).unwrap(),
        json!({ "sql": "SELECT COUNT(*) AS n FROM turns", "since": "2026-11-01" })
    );
}

/// The path a grant route would take for this server must be the built-in
/// endpoint's path: the compiler's reserved-name check and the dispatch
/// interception both key off `daimyo_types::contract::BUILTIN_MCP_SERVER`.
#[test]
fn the_built_in_endpoint_path_names_the_built_in_server() {
    assert_eq!(
        crate::memory::MCP_PATH,
        format!("/{}/mcp", daimyo_types::contract::BUILTIN_MCP_SERVER)
    );
}

#[tokio::test]
async fn tools_list_advertises_memory_search_then_ask_user() {
    let rig = rig(Some(MemorySync {
        bucket: BUCKET.into(),
        token: SecretString::new(SYNC_TOKEN),
        interval_secs: 3600,
        storage: None,
        mounts: vec![SyncMount {
            store: STORE.into(),
            dir: "/memory/notes".into(),
            access: MemoryAccess::Read,
            prefix: PREFIX.into(),
            baseline: vec![],
        }],
    }))
    .await;

    let (status, _, body) =
        post_mcp(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    assert_eq!(status, StatusCode::OK);
    let tools = body["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "memory_search",
            "recall_search",
            "recall_list",
            "recall_read",
            "recall_query",
            "ask_user"
        ]
    );
    let schema = &tools[0]["inputSchema"];
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["required"], json!(["query"]));
    let mut properties: Vec<&str> = schema["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    properties.sort();
    assert_eq!(properties, ["limit", "query", "store"]);
    assert_eq!(schema["properties"]["query"]["type"], "string");
    assert_eq!(schema["properties"]["store"]["type"], "string");
    assert_eq!(schema["properties"]["limit"]["type"], "integer");
    drop(rig);

    // Without memory mounts the built-in server lists only `ask_user`, on the
    // 15006 port an ordinary `mcp` grant binds.
    let grants = GrantsFile::new(
        daimyo_types::workload::Workload::Task(TASK.parse().unwrap()),
        vec![IssuedGrant::Mcp {
            name: "web".into(),
            upstream: "http://127.0.0.1:9/mcp".parse().unwrap(),
            credential: None,
            tools: None,
            files: None,
        }],
    );
    let (shutdown, handle, _server) = start_sidecar(grants).await;
    let (_, _, body) = post_mcp(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    let names: Vec<&str> = body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["ask_user"]);
    // With no mount there is nothing to search: a JSON-RPC error, not a crash.
    let (_, _, body) = post_mcp(&json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": { "name": "memory_search", "arguments": { "query": "hello" } },
    }))
    .await;
    assert_eq!(body["error"]["code"], -32602);
    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn attached_data_stores_offer_their_tools_and_only_them() {
    let mut grants = GrantsFile::new(
        daimyo_types::workload::Workload::Task(TASK.parse().unwrap()),
        vec![IssuedGrant::Mcp {
            name: "web".into(),
            upstream: "http://127.0.0.1:9/mcp".parse().unwrap(),
            credential: None,
            tools: None,
            files: None,
        }],
    );
    grants.data_stores = vec![daimyo_types::grants::DataStoreGrant {
        name: "facts".into(),
        kind: "state".into(),
        write: false,
    }];
    let (shutdown, handle, _server) = start_sidecar(grants).await;
    let (_, _, body) = post_mcp(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    let names: Vec<&str> = body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "data_stores_list",
            "state_read",
            "state_query",
            "state_history",
            "ask_user"
        ]
    );
    // A write to the read-only store is a tool error the model can read.
    let (_, _, body) = post_mcp(&json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "state_write",
            "arguments": { "store": "facts", "collection": "c", "id": "1", "data": {} },
        },
    }))
    .await;
    assert_eq!(body["result"]["isError"], true, "{body}");
    shutdown.cancel();
    handle.join().unwrap();
}

/// POSTs one JSON-RPC message to the built-in endpoint on port 15006.
async fn post_mcp(message: &Value) -> (StatusCode, http::HeaderMap, Value) {
    let request = Request::builder()
        .method(http::Method::POST)
        .uri(format!(
            "http://127.0.0.1:{}{}",
            ports::MCP,
            memory::MCP_PATH
        ))
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(message).unwrap())))
        .unwrap();
    let response = client().request(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, headers, body)
}
