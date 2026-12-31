//! Tool files end to end (§9.6): the sidecar's MCP port against a fake MCP
//! server, a fake HTTP upstream standing in for a WebDAV server, and — for
//! the policy tests — the fake Daimyo API of [`crate::policy_tests`].
//!
//! A call that names a file must move its exact bytes through the `http`
//! grant with that grant's credential and never reach the MCP server; a
//! call that names none must reach the MCP server untouched; and nothing
//! may move before the allowlist, the policy and the replay guard have let
//! the call through. The sidecar binds fixed ports, so every test here
//! holds [`SERVER`].

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use bytes::Bytes;
use daimyo_types::contract::ports;
use daimyo_types::grants::{GrantCredential, GrantsFile, IssuedGrant, SecretString};
use daimyo_types::tool_files::McpFileRule;
use daimyo_types::tool_policy::{McpTool, ToolPolicies, ToolPolicy, ToolPolicyEntry};
use http_body_util::{BodyExt, Full};
use hyper::{Request, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::config::SidecarConfig;
use crate::files::{FileRoots, MountRoot};
use crate::policy_tests::{Api, spawn_api};
use crate::test_support::SERVER;

/// The task every test's grants file names.
const TASK: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

/// The mcp grant the tools are served under.
const GRANT: &str = "nextcloud";

/// The http grant the files travel through.
const VIA: &str = "nextcloud_files";

/// The credential of the http grant: the only one the upstream may see.
const FILES_TOKEN: &str = "files-secret-do-not-log";

/// The credential of the mcp grant, which must never reach the http upstream.
const MCP_TOKEN: &str = "mcp-secret-do-not-log";

/// The tool with an upload rule.
const WRITE: &str = "nc_webdav_write_file";

/// The tool with a download rule.
const READ: &str = "nc_webdav_read_file";

/// A temporary directory holding a workspace and two mounts.
struct Dirs(PathBuf);

impl Dirs {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("daimyo-tool-files-{}", ulid::Ulid::generate()));
        for name in ["workspace", "media", "out", "secret"] {
            std::fs::create_dir_all(path.join(name)).unwrap();
        }
        Self(path)
    }

    fn workspace(&self) -> PathBuf {
        self.0.join("workspace")
    }

    /// The workspace alias, a read-only mount `media` and a writable `out`.
    fn roots(&self) -> FileRoots {
        self.roots_with(Some(self.workspace()))
    }

    fn roots_with(&self, workspace: Option<PathBuf>) -> FileRoots {
        FileRoots::new(
            workspace,
            vec![
                MountRoot {
                    name: "media".to_owned(),
                    dir: self.0.join("media"),
                    read_only: true,
                },
                MountRoot {
                    name: "out".to_owned(),
                    dir: self.0.join("out"),
                    read_only: false,
                },
            ],
        )
    }
}

impl Drop for Dirs {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Every entry below `dir`, relative, sorted. A symlink is listed, not
/// followed.
fn tree(dir: &Path) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, found: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.symlink_metadata().unwrap().is_dir() {
                walk(root, &path, found);
            }
            found.push(path.strip_prefix(root).unwrap().display().to_string());
        }
    }
    let mut found = Vec::new();
    walk(dir, dir, &mut found);
    found.sort();
    found
}

/// One request the fake HTTP upstream received.
#[derive(Clone, Debug)]
struct Seen {
    method: String,
    /// The path exactly as it arrived, percent-encoding included.
    path: String,
    headers: axum::http::HeaderMap,
    body: Bytes,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|value| value.to_str().ok())
    }
}

/// How the fake HTTP upstream answers.
#[derive(Clone)]
enum Reply {
    /// This status with this content type and body.
    Fixed(u16, &'static str, Bytes),
    /// 200 declaring `Content-Length` but closing after half the body.
    Truncated(Bytes),
}

/// The fake HTTP upstream: it records every request and answers as told.
struct HttpUpstream {
    seen: Mutex<Vec<Seen>>,
    reply: Mutex<Reply>,
}

impl HttpUpstream {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            seen: Mutex::new(Vec::new()),
            reply: Mutex::new(Reply::Fixed(201, "text/plain", Bytes::new())),
        })
    }

    async fn answer_with(&self, status: u16, content_type: &'static str, body: impl Into<Bytes>) {
        *self.reply.lock().await = Reply::Fixed(status, content_type, body.into());
    }

    async fn seen(&self) -> Vec<Seen> {
        self.seen.lock().await.clone()
    }

    async fn count(&self) -> usize {
        self.seen.lock().await.len()
    }
}

async fn http_answer(
    State(upstream): State<Arc<HttpUpstream>>,
    method: axum::http::Method,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    upstream.seen.lock().await.push(Seen {
        method: method.to_string(),
        path: uri
            .path_and_query()
            .map(|path| path.as_str().to_owned())
            .unwrap_or_default(),
        headers,
        body,
    });
    match upstream.reply.lock().await.clone() {
        Reply::Fixed(status, content_type, body) => axum::response::Response::builder()
            .status(status)
            .header(axum::http::header::CONTENT_TYPE, content_type)
            .body(axum::body::Body::from(body))
            .unwrap(),
        Reply::Truncated(body) => {
            let half = body.slice(..body.len() / 2);
            let stream = futures_util::stream::iter([
                Ok::<_, std::io::Error>(half),
                Err(std::io::Error::other("the upstream went away")),
            ]);
            axum::response::Response::builder()
                .status(200)
                .header(axum::http::header::CONTENT_LENGTH, body.len())
                .body(axum::body::Body::from_stream(stream))
                .unwrap()
        }
    }
}

async fn spawn_http(upstream: Arc<HttpUpstream>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let app = axum::Router::new()
        .fallback(http_answer)
        .layer(axum::extract::DefaultBodyLimit::disable())
        .with_state(upstream);
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    base
}

/// The fake MCP server: it records every body and lists three tools.
#[derive(Default)]
struct McpUpstream {
    bodies: Mutex<Vec<Value>>,
    /// Answer `tools/list` as an SSE stream instead of JSON.
    sse: bool,
}

/// The tool list the fake MCP server serves, with real input schemas.
fn listed_tools() -> Value {
    json!([
        {"name": WRITE, "inputSchema": {
            "type": "object",
            "properties": {
                "path": {"type": "string"},
                "content": {"type": "string", "description": "The file's text"},
            },
            "required": ["path", "content"],
        }},
        {"name": READ, "inputSchema": {
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"],
        }},
        {"name": "nc_webdav_list", "inputSchema": {"type": "object"}},
    ])
}

async fn mcp_answer(
    State(upstream): State<Arc<McpUpstream>>,
    body: Bytes,
) -> axum::response::Response {
    let message: Value = serde_json::from_slice(&body).unwrap_or_default();
    let id = message.get("id").cloned().unwrap_or(Value::Null);
    let method = message
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    upstream.bodies.lock().await.push(message);
    let result = if method == "tools/list" {
        json!({"tools": listed_tools()})
    } else {
        json!({"content": [{"type": "text", "text": "forwarded"}]})
    };
    let answer = json!({"jsonrpc": "2.0", "id": id, "result": result});
    if upstream.sse && method == "tools/list" {
        return axum::response::Response::builder()
            .header(axum::http::header::CONTENT_TYPE, "text/event-stream")
            .body(axum::body::Body::from(format!("data: {answer}\n\n")))
            .unwrap();
    }
    axum::response::Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(answer.to_string()))
        .unwrap()
}

async fn spawn_mcp(upstream: Arc<McpUpstream>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let app = axum::Router::new()
        .route("/mcp", axum::routing::post(mcp_answer))
        .with_state(upstream);
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    base
}

/// The grant's file rules as an Agent spec writes them: a conditional
/// WebDAV write and a read, both below one user's files.
fn rules() -> Vec<McpFileRule> {
    serde_json::from_value(json!([
        {"tool": WRITE, "upload": {
            "argument": "content",
            "via": VIA,
            "method": "PUT",
            "path": "/remote.php/dav/files/{user}/{path}",
            "headers": [
                {"name": "If-Match", "argument": "if_match"},
                {"name": "If-None-Match", "value": "*", "unlessArgument": "if_match"},
            ],
        }},
        {"tool": READ, "download": {
            "via": VIA,
            "path": "/remote.php/dav/files/{user}/{path}",
        }},
    ]))
    .unwrap()
}

/// The mcp grant with the file rules, and the internal http grant they
/// name, allowed below `abc`'s files only.
fn grants(mcp: &str, http: &str, tools: Option<Vec<McpTool>>) -> GrantsFile {
    GrantsFile::new(
        daimyo_types::workload::Workload::Task(TASK.parse().unwrap()),
        vec![
            IssuedGrant::Mcp {
                name: GRANT.into(),
                upstream: format!("{mcp}/mcp").parse().unwrap(),
                credential: Some(GrantCredential {
                    header: "Authorization".into(),
                    token: SecretString::new(format!("Bearer {MCP_TOKEN}")),
                }),
                tools,
                files: Some(rules()),
            },
            IssuedGrant::Http {
                name: VIA.into(),
                upstream: format!("{http}/nc").parse().unwrap(),
                path_prefixes: vec!["/remote.php/dav/files/abc/".into()],
                credential: Some(GrantCredential {
                    header: "Authorization".into(),
                    token: SecretString::new(format!("Basic {FILES_TOKEN}")),
                }),
                internal: true,
            },
        ],
    )
}

/// A sidecar a test started; dropping it frees the fixed ports.
struct Running {
    shutdown: CancellationToken,
    handle: Option<crate::bin_tests::ServerHandle>,
    _lock: tokio::sync::MutexGuard<'static, ()>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Starts a sidecar serving `grants` with file paths resolved in `roots`.
async fn start(grants: GrantsFile, roots: FileRoots) -> Running {
    let lock = SERVER.lock().await;
    let mut config = SidecarConfig::from_grants(grants).unwrap();
    config.file_roots = Some(roots);
    let shutdown = CancellationToken::new();
    let handle = tokio::task::spawn_blocking({
        let shutdown = shutdown.clone();
        move || crate::bin_tests::spawn_server(config, shutdown)
    })
    .await
    .unwrap();
    let ready = format!("http://127.0.0.1:{}/readyz", ports::READINESS);
    for _ in 0..200 {
        if let Ok(response) = client().get(ready.parse::<hyper::Uri>().unwrap()).await
            && response.status() == StatusCode::OK
        {
            return Running {
                shutdown,
                handle: Some(handle),
                _lock: lock,
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("sidecar never became ready");
}

fn client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

/// POSTs one JSON-RPC body to the grant's MCP endpoint; returns the answer
/// as JSON when it is JSON, and its raw bytes.
async fn post(body: &Value) -> (Value, Bytes) {
    let request = Request::builder()
        .method(hyper::http::Method::POST)
        .uri(format!("http://127.0.0.1:{}/{GRANT}/mcp", ports::MCP))
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(body).unwrap())))
        .unwrap();
    let response = client()
        .request(request)
        .await
        .expect("the sidecar answers");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (serde_json::from_slice(&bytes).unwrap_or(Value::Null), bytes)
}

/// One `tools/call` body.
fn call(tool: &str, arguments: Value) -> Value {
    json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": tool, "arguments": arguments},
    })
}

/// Calls `tool` and returns `(isError, the result's text block as JSON)`.
async fn tool(tool: &str, arguments: Value) -> (bool, Value) {
    let (answer, _) = post(&call(tool, arguments)).await;
    assert_eq!(answer["id"], json!(7), "{answer}");
    let result = answer
        .get("result")
        .unwrap_or_else(|| panic!("expected a tool result, got {answer}"));
    let blocks = result["content"].as_array().unwrap();
    assert_eq!(blocks.len(), 1, "one text block: {answer}");
    let text = blocks[0]["text"].as_str().unwrap();
    (
        result["isError"].as_bool().unwrap(),
        serde_json::from_str(text).unwrap_or_else(|_| panic!("the text is JSON: {text}")),
    )
}

/// The fixtures most tests start from.
struct Fixture {
    dirs: Dirs,
    http: Arc<HttpUpstream>,
    mcp: Arc<McpUpstream>,
    _running: Running,
}

async fn fixture() -> Fixture {
    let dirs = Dirs::new();
    let roots = dirs.roots();
    fixture_in(dirs, roots, McpUpstream::default()).await
}

async fn fixture_in(dirs: Dirs, roots: FileRoots, mcp: McpUpstream) -> Fixture {
    let http = HttpUpstream::new();
    let mcp = Arc::new(mcp);
    let grants = grants(
        &spawn_mcp(Arc::clone(&mcp)).await,
        &spawn_http(Arc::clone(&http)).await,
        None,
    );
    let running = start(grants, roots).await;
    Fixture {
        dirs,
        http,
        mcp,
        _running: running,
    }
}

/// Bytes no text encoding survives, 3 MiB of them, so the body is far
/// larger than one read of the file.
fn binary() -> Vec<u8> {
    (0..3 * 1024 * 1024u32).map(|n| (n % 251) as u8).collect()
}

#[tokio::test]
async fn an_upload_streams_the_exact_bytes_through_the_http_grant() {
    let fixture = fixture().await;
    let bytes = binary();
    std::fs::create_dir_all(fixture.dirs.workspace().join("out")).unwrap();
    std::fs::write(fixture.dirs.workspace().join("out/report.pdf"), &bytes).unwrap();
    fixture
        .http
        .answer_with(201, "application/json", r#"{"etag":"abc123"}"#)
        .await;

    let (is_error, result) = tool(
        WRITE,
        json!({
            "user": "abc",
            "path": "/Documents/Réunion été/rapport final.pdf",
            "content": {"$file": "out/report.pdf"},
        }),
    )
    .await;
    assert!(!is_error, "{result}");
    assert_eq!(
        result,
        json!({
            "path": "/workspace/out/report.pdf",
            "bytes": bytes.len(),
            "status": 201,
            "response": {"etag": "abc123"},
        })
    );

    let seen = fixture.http.seen().await;
    assert_eq!(seen.len(), 1);
    let request = &seen[0];
    assert_eq!(request.method, "PUT");
    assert_eq!(
        request.path,
        "/nc/remote.php/dav/files/abc/Documents/R%C3%A9union%20%C3%A9t%C3%A9/rapport%20final.pdf",
        "each segment of the path argument is percent-encoded below the grant's base URL"
    );
    assert_eq!(request.body.len(), bytes.len());
    assert!(request.body[..] == bytes[..], "the exact bytes arrive");
    assert_eq!(
        request.header("content-length"),
        Some(bytes.len().to_string().as_str())
    );
    assert_eq!(
        request.header("authorization"),
        Some(format!("Basic {FILES_TOKEN}").as_str()),
        "the http grant's credential, not the mcp grant's"
    );
    assert_eq!(
        request.header("content-type"),
        Some("application/octet-stream")
    );
    assert_eq!(request.header("if-none-match"), Some("*"));
    assert!(
        fixture.mcp.bodies.lock().await.is_empty(),
        "the call never reaches the MCP server"
    );
}

#[tokio::test]
async fn conditional_headers_follow_the_calls_arguments() {
    let fixture = fixture().await;
    std::fs::write(fixture.dirs.workspace().join("a.txt"), b"v2").unwrap();
    let arguments = |extra: Value| {
        let mut arguments = json!({
            "user": "abc", "path": "a.txt", "content": {"$file": "/workspace/a.txt"},
        });
        arguments
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        arguments
    };

    // Without `if_match` the write may only create.
    let (is_error, _) = tool(WRITE, arguments(json!({}))).await;
    assert!(!is_error);
    // With it, the header carries the argument and the create-only one is gone.
    let (is_error, _) = tool(WRITE, arguments(json!({"if_match": "\"etag-1\""}))).await;
    assert!(!is_error);
    // A value that cannot be a header is refused before any request.
    let (is_error, result) = tool(WRITE, arguments(json!({"if_match": "a\r\nX-Evil: 1"}))).await;
    assert!(is_error);
    assert!(
        result["error"].as_str().unwrap().contains("If-Match"),
        "{result}"
    );

    let seen = fixture.http.seen().await;
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].header("if-none-match"), Some("*"));
    assert_eq!(seen[0].header("if-match"), None);
    assert_eq!(seen[1].header("if-match"), Some("\"etag-1\""));
    assert_eq!(seen[1].header("if-none-match"), None);
    assert_eq!(seen[1].body, Bytes::from_static(b"v2"));
}

#[tokio::test]
async fn an_upstream_refusal_is_a_tool_error_in_plain_words() {
    let fixture = fixture().await;
    std::fs::write(fixture.dirs.workspace().join("a.txt"), b"text").unwrap();
    let arguments = json!({"user": "abc", "path": "a.txt", "content": {"$file": "a.txt"}});

    fixture
        .http
        .answer_with(
            412,
            "application/xml",
            "<d:error><s:message>exists</s:message></d:error>",
        )
        .await;
    let (is_error, result) = tool(WRITE, arguments.clone()).await;
    assert!(is_error);
    assert_eq!(result["status"], json!(412));
    assert!(
        result["error"].as_str().unwrap().contains("already exists"),
        "{result}"
    );
    assert_eq!(
        result["response"],
        json!("<d:error><s:message>exists</s:message></d:error>")
    );

    fixture.http.answer_with(409, "text/plain", "").await;
    let (is_error, result) = tool(WRITE, arguments.clone()).await;
    assert!(is_error);
    assert!(
        result["error"]
            .as_str()
            .unwrap()
            .contains("parent folder does not exist"),
        "{result}"
    );
    assert!(
        result.get("response").is_none(),
        "an empty answer is omitted"
    );

    // A long answer is bounded.
    fixture
        .http
        .answer_with(500, "text/plain", "x".repeat(100_000))
        .await;
    let (is_error, result) = tool(WRITE, arguments).await;
    assert!(is_error);
    assert!(result["response"].as_str().unwrap().len() < 17_000);
}

#[tokio::test]
async fn a_path_outside_the_workspace_moves_nothing() {
    let fixture = fixture().await;
    let workspace = fixture.dirs.workspace();
    std::fs::write(fixture.dirs.0.join("secret/grants.json"), b"token").unwrap();
    std::fs::write(fixture.dirs.0.join("media/film.mkv"), b"film").unwrap();
    std::os::unix::fs::symlink(fixture.dirs.0.join("secret"), workspace.join("escape")).unwrap();
    std::os::unix::fs::symlink(fixture.dirs.0.join("media"), workspace.join("media")).unwrap();
    let secret = fixture.dirs.0.join("secret/grants.json");

    for (path, why) in [
        ("../secret/grants.json".to_owned(), ".."),
        ("/workspace/../secret/grants.json".to_owned(), ".."),
        (secret.display().to_string(), "outside /workspace"),
        ("/grants/grants.json".to_owned(), "outside /workspace"),
        ("escape/grants.json".to_owned(), "through a symlink"),
        // A symlink into a mount leaves the workspace, its own root.
        ("media/film.mkv".to_owned(), "through a symlink"),
        ("/mnt/nowhere/film.mkv".to_owned(), "no mount named"),
        ("missing.pdf".to_owned(), "no such file"),
    ] {
        let (is_error, result) = tool(
            WRITE,
            json!({"user": "abc", "path": "x", "content": {"$file": path}}),
        )
        .await;
        assert!(is_error, "{path}");
        let error = result["error"].as_str().unwrap();
        assert!(error.contains(why), "{path}: {error}");
    }
    assert_eq!(fixture.http.count().await, 0, "no request was made");
    assert!(fixture.mcp.bodies.lock().await.is_empty());
}

#[tokio::test]
async fn a_remote_path_outside_the_grants_prefixes_is_refused() {
    let fixture = fixture().await;
    std::fs::write(fixture.dirs.workspace().join("a.txt"), b"text").unwrap();
    for (user, path) in [
        // Another user's files: outside the grant's one prefix.
        ("eve", "a.txt"),
        // A parent reference is refused, never sent for the upstream to resolve.
        ("abc", "../eve/a.txt"),
        ("abc", "a/../../eve/a.txt"),
    ] {
        let (is_error, result) = tool(
            WRITE,
            json!({"user": user, "path": path, "content": {"$file": "a.txt"}}),
        )
        .await;
        assert!(is_error, "{user} {path}: {result}");
    }
    // A missing template argument too.
    let (is_error, result) = tool(WRITE, json!({"path": "a", "content": {"$file": "a.txt"}})).await;
    assert!(is_error);
    assert!(
        result["error"].as_str().unwrap().contains("\"user\""),
        "{result}"
    );
    assert_eq!(fixture.http.count().await, 0);
    // An encoded parent reference stays one literal segment.
    let (is_error, _) = tool(
        WRITE,
        json!({"user": "abc", "path": "%2e%2e/eve", "content": {"$file": "a.txt"}}),
    )
    .await;
    assert!(!is_error);
    let seen = fixture.http.seen().await;
    assert_eq!(seen.len(), 1, "only the last call reached the upstream");
    assert_eq!(seen[0].path, "/nc/remote.php/dav/files/abc/%252e%252e/eve");
}

#[tokio::test]
async fn a_download_is_written_whole_with_its_digest() {
    let fixture = fixture().await;
    let bytes = binary();
    fixture
        .http
        .answer_with(200, "application/pdf", bytes.clone())
        .await;
    let workspace = fixture.dirs.workspace();
    std::fs::create_dir_all(workspace.join("inputs")).unwrap();
    std::fs::write(workspace.join("inputs/old.pdf"), b"stale").unwrap();

    for (out, landed) in [
        (
            "inputs/nextcloud/Facture 740.pdf",
            "inputs/nextcloud/Facture 740.pdf",
        ),
        // An existing file is replaced.
        ("/workspace/inputs/old.pdf", "inputs/old.pdf"),
    ] {
        let (is_error, result) = tool(
            READ,
            json!({"user": "abc", "path": "Documents/Facture 740.pdf", "$out": out}),
        )
        .await;
        assert!(!is_error, "{result}");
        assert_eq!(
            result,
            json!({
                "path": format!("/workspace/{landed}"),
                "bytes": bytes.len(),
                "sha256": hex::encode(Sha256::digest(&bytes)),
                "contentType": "application/pdf",
            })
        );
        assert!(std::fs::read(workspace.join(landed)).unwrap() == bytes);
    }
    assert_eq!(
        tree(&workspace),
        [
            "inputs",
            "inputs/nextcloud",
            "inputs/nextcloud/Facture 740.pdf",
            "inputs/old.pdf"
        ],
        "the temporary files were renamed away"
    );
    let seen = fixture.http.seen().await;
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].method, "GET");
    assert_eq!(
        seen[0].path,
        "/nc/remote.php/dav/files/abc/Documents/Facture%20740.pdf"
    );
    assert_eq!(
        seen[0].header("authorization"),
        Some(format!("Basic {FILES_TOKEN}").as_str())
    );
    assert!(seen[0].body.is_empty());
    assert!(fixture.mcp.bodies.lock().await.is_empty());
}

#[tokio::test]
async fn a_failed_download_leaves_nothing_behind() {
    let fixture = fixture().await;
    let workspace = fixture.dirs.workspace();
    std::fs::write(workspace.join("kept.pdf"), b"previous").unwrap();
    std::fs::create_dir_all(workspace.join("folder")).unwrap();

    // The upstream refuses: no file, and no directory made for it.
    fixture
        .http
        .answer_with(404, "text/plain", "Not Found")
        .await;
    let (is_error, result) = tool(
        READ,
        json!({"user": "abc", "path": "gone.pdf", "$out": "new/dir/gone.pdf"}),
    )
    .await;
    assert!(is_error);
    assert_eq!(result["status"], json!(404));
    assert_eq!(result["response"], json!("Not Found"));

    // The body breaks half-way: the previous file is still whole.
    *fixture.http.reply.lock().await = Reply::Truncated(Bytes::from(binary()));
    let (is_error, result) = tool(
        READ,
        json!({"user": "abc", "path": "big.pdf", "$out": "kept.pdf"}),
    )
    .await;
    assert!(is_error, "{result}");
    assert_eq!(
        std::fs::read(workspace.join("kept.pdf")).unwrap(),
        b"previous"
    );

    // Refused before any request: a directory, a traversal, a symlink out.
    std::os::unix::fs::symlink(fixture.dirs.0.join("secret"), workspace.join("escape")).unwrap();
    let before = fixture.http.count().await;
    for out in ["folder", "../secret/x", "escape/x", "/etc/x"] {
        let (is_error, _) = tool(READ, json!({"user": "abc", "path": "a", "$out": out})).await;
        assert!(is_error, "{out}");
    }
    assert_eq!(fixture.http.count().await, before);
    assert_eq!(tree(&workspace), ["escape", "folder", "kept.pdf"]);
    assert!(tree(&fixture.dirs.0.join("secret")).is_empty());
}

#[tokio::test]
async fn mounts_are_addressed_by_their_own_paths() {
    let fixture = fixture().await;
    std::fs::write(fixture.dirs.0.join("media/film.mkv"), b"film").unwrap();

    // `$file` from a read-only mount.
    let (is_error, result) = tool(
        WRITE,
        json!({"user": "abc", "path": "film.mkv", "content": {"$file": "/mnt/media/film.mkv"}}),
    )
    .await;
    assert!(!is_error, "{result}");
    assert_eq!(result["path"], json!("/mnt/media/film.mkv"));
    assert_eq!(
        fixture.http.seen().await[0].body,
        Bytes::from_static(b"film")
    );

    // `$out` into a writable mount.
    fixture.http.answer_with(200, "text/plain", "notes").await;
    let (is_error, result) = tool(
        READ,
        json!({"user": "abc", "path": "notes.txt", "$out": "/mnt/out/exports/notes.txt"}),
    )
    .await;
    assert!(!is_error, "{result}");
    assert_eq!(result["path"], json!("/mnt/out/exports/notes.txt"));
    assert_eq!(
        std::fs::read(fixture.dirs.0.join("out/exports/notes.txt")).unwrap(),
        b"notes"
    );

    // `$out` into a read-only mount, and an unknown mount: refused before
    // any request.
    let before = fixture.http.count().await;
    for (out, why) in [
        ("/mnt/media/notes.txt", "mounted read-only"),
        ("/mnt/library/notes.txt", "no mount named \"library\""),
    ] {
        let (is_error, result) = tool(
            READ,
            json!({"user": "abc", "path": "notes.txt", "$out": out}),
        )
        .await;
        assert!(is_error);
        let error = result["error"].as_str().unwrap();
        assert!(error.contains(why), "{out}: {error}");
    }
    assert_eq!(fixture.http.count().await, before);
    assert_eq!(tree(&fixture.dirs.0.join("media")), ["film.mkv"]);
}

#[tokio::test]
async fn a_pod_without_the_workspace_alias_serves_only_its_mounts() {
    let dirs = Dirs::new();
    std::fs::write(dirs.workspace().join("a.txt"), b"text").unwrap();
    std::fs::write(dirs.0.join("media/film.mkv"), b"film").unwrap();
    let roots = dirs.roots_with(None);
    let fixture = fixture_in(dirs, roots, McpUpstream::default()).await;

    for arguments in [
        json!({"user": "abc", "path": "a.txt", "content": {"$file": "a.txt"}}),
        json!({"user": "abc", "path": "a.txt", "content": {"$file": "/workspace/a.txt"}}),
    ] {
        let (is_error, result) = tool(WRITE, arguments).await;
        assert!(is_error);
        assert!(
            result["error"]
                .as_str()
                .unwrap()
                .contains("no writable view of /workspace"),
            "{result}"
        );
    }
    let (is_error, _) = tool(READ, json!({"user": "abc", "path": "a", "$out": "a.txt"})).await;
    assert!(is_error);
    assert_eq!(fixture.http.count().await, 0);

    let (is_error, _) = tool(
        WRITE,
        json!({"user": "abc", "path": "film.mkv", "content": {"$file": "/mnt/media/film.mkv"}}),
    )
    .await;
    assert!(!is_error, "a mount path still works");
    assert_eq!(fixture.http.count().await, 1);
}

#[tokio::test]
async fn a_call_that_names_no_file_is_forwarded_untouched() {
    let fixture = fixture().await;
    let bodies = [
        call(
            WRITE,
            json!({"user": "abc", "path": "a.txt", "content": "plain text"}),
        ),
        call(READ, json!({"user": "abc", "path": "a.txt"})),
        call("nc_webdav_list", json!({"path": "/"})),
    ];
    for body in &bodies {
        let (answer, _) = post(body).await;
        assert_eq!(answer["result"]["content"][0]["text"], json!("forwarded"));
    }
    // Untouched but for the run's trace context, which every call carries.
    let forwarded: Vec<Value> = fixture
        .mcp
        .bodies
        .lock()
        .await
        .iter()
        .cloned()
        .map(|mut body| {
            body["params"].as_object_mut().unwrap().remove("_meta");
            body
        })
        .collect();
    assert_eq!(forwarded, bodies);
    assert_eq!(fixture.http.count().await, 0);
}

#[tokio::test]
async fn batches_and_stray_file_arguments_are_refused() {
    let fixture = fixture().await;
    std::fs::write(fixture.dirs.workspace().join("a.txt"), b"text").unwrap();
    let upload = call(
        WRITE,
        json!({"user": "abc", "path": "a.txt", "content": {"$file": "a.txt"}}),
    );
    let mut plain = call("nc_webdav_list", json!({"path": "/"}));
    plain["id"] = json!(8);

    let (answer, _) = post(&json!([upload, plain])).await;
    let answers = answer.as_array().expect("a batch answers with an array");
    assert_eq!(answers.len(), 2);
    for answer in answers {
        assert_eq!(answer["error"]["code"], json!(-32600));
        assert!(
            answer["error"]["message"]
                .as_str()
                .unwrap()
                .contains("not supported in a batch"),
            "{answer}"
        );
    }

    for (tool, arguments, why) in [
        (
            WRITE,
            json!({"user": "abc", "path": {"$file": "a.txt"}, "content": "x"}),
            "only as its 'content' argument",
        ),
        (
            "nc_webdav_list",
            json!({"path": {"$file": "a.txt"}}),
            "takes no workspace file",
        ),
        (
            "nc_webdav_list",
            json!({"path": "/", "$out": "listing.json"}),
            "$out is not supported",
        ),
    ] {
        let (answer, _) = post(&call(tool, arguments)).await;
        assert_eq!(answer["error"]["code"], json!(-32602), "{answer}");
        let message = answer["error"]["message"].as_str().unwrap();
        assert!(message.contains(why), "{message}");
    }
    assert!(fixture.mcp.bodies.lock().await.is_empty());
    assert_eq!(fixture.http.count().await, 0);
}

/// The advertised schema of the upload argument and of `$out`.
fn assert_advertised(tools: &Value) {
    let tools = tools.as_array().unwrap();
    assert_eq!(tools.len(), 3);
    let content = &tools[0]["inputSchema"]["properties"]["content"];
    assert_eq!(
        content["anyOf"],
        json!([
            {"type": "string", "description": "The file's text"},
            {"type": "object", "properties": {"$file": {"type": "string"}},
             "required": ["$file"], "additionalProperties": false},
        ])
    );
    assert!(
        content["description"]
            .as_str()
            .unwrap()
            .contains("{\"$file\": \"<path>\"}")
    );
    assert_eq!(
        tools[1]["inputSchema"]["properties"]["$out"]["type"],
        json!("string")
    );
    assert_eq!(
        tools[1]["inputSchema"]["required"],
        json!(["path"]),
        "$out stays optional"
    );
    assert_eq!(
        tools[2],
        listed_tools()[2],
        "a tool without a rule is untouched"
    );
}

#[tokio::test]
async fn tools_list_advertises_the_convention_in_json() {
    // No allowlist and no policy block: the rules alone make the sidecar
    // inspect the list.
    let _fixture = fixture().await;
    let (answer, _) = post(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    assert_advertised(&answer["result"]["tools"]);
}

#[tokio::test]
async fn tools_list_advertises_the_convention_over_sse() {
    let dirs = Dirs::new();
    let roots = dirs.roots();
    let _fixture = fixture_in(
        dirs,
        roots,
        McpUpstream {
            sse: true,
            ..McpUpstream::default()
        },
    )
    .await;
    let (_, raw) = post(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await;
    let text = std::str::from_utf8(&raw).unwrap();
    let payload = text
        .strip_prefix("data: ")
        .and_then(|rest| rest.strip_suffix("\n\n"))
        .unwrap_or_else(|| panic!("one SSE frame: {text}"));
    let answer: Value = serde_json::from_str(payload).unwrap();
    assert_advertised(&answer["result"]["tools"]);
}

/// The fixture's grants with a policy block and the Daimyo API grant the
/// sidecar parks and audits through; `write` is the upload tool's policy.
async fn policy_fixture(write: ToolPolicy) -> (Fixture, Arc<Api>) {
    let dirs = Dirs::new();
    let http = HttpUpstream::new();
    let mcp = Arc::new(McpUpstream::default());
    let api = Api::new(Duration::from_secs(600));
    let entry = |name: &str, policy| {
        McpTool::Entry(ToolPolicyEntry {
            name: name.to_owned(),
            policy,
            when: None,
            read_only: false,
        })
    };
    let mut grants = grants(
        &spawn_mcp(Arc::clone(&mcp)).await,
        &spawn_http(Arc::clone(&http)).await,
        Some(vec![entry(WRITE, write), entry(READ, ToolPolicy::Allow)]),
    );
    grants.grants.push(IssuedGrant::DaimyoApi {
        name: "daimyo_api".into(),
        upstream: spawn_api(Arc::clone(&api)).await.parse().unwrap(),
        token: SecretString::new("task-token"),
    });
    grants.tool_policies = Some(ToolPolicies {
        org: Vec::new(),
        harness: Vec::new(),
        approval_timeout_secs: 600,
        context: crate::policy_tests::context(),
    });
    std::fs::write(dirs.workspace().join("a.txt"), b"text").unwrap();
    let running = start(grants, dirs.roots()).await;
    (
        Fixture {
            dirs,
            http,
            mcp,
            _running: running,
        },
        api,
    )
}

fn upload_arguments() -> Value {
    json!({"user": "abc", "path": "a.txt", "content": {"$file": "a.txt"}})
}

#[tokio::test]
async fn a_denied_call_moves_no_bytes() {
    let (fixture, api) = policy_fixture(ToolPolicy::Deny).await;
    let (answer, _) = post(&call(WRITE, upload_arguments())).await;
    assert_eq!(
        answer["error"]["code"],
        json!(crate::mcp::TOOL_POLICY_DENIED),
        "{answer}"
    );
    assert_eq!(
        fixture.http.count().await,
        0,
        "the http upstream was not contacted"
    );
    let audits = api.audits().await;
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0]["tool"], json!(WRITE));
    assert_eq!(audits[0]["server"], json!(GRANT));
    assert_eq!(audits[0]["decision"], json!("deny"));
    assert!(fixture.dirs.workspace().join("a.txt").exists());
}

#[tokio::test]
async fn an_asked_call_waits_for_its_approval_before_any_byte_moves() {
    let (fixture, api) = policy_fixture(ToolPolicy::Ask).await;
    let pending = tokio::spawn(async { tool(WRITE, upload_arguments()).await });
    let approval = api.wait_open().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        fixture.http.count().await,
        0,
        "nothing moves while the approval is open"
    );
    api.resolve("allow_once", None).await;
    let (is_error, result) = pending.await.unwrap();
    assert!(!is_error, "{result}");
    assert_eq!(fixture.http.count().await, 1);
    assert_eq!(
        fixture.http.seen().await[0].body,
        Bytes::from_static(b"text")
    );
    let audits = api.audits().await;
    assert_eq!(
        audits.len(),
        1,
        "the brokered call is audited as the tool it is"
    );
    assert_eq!(audits[0]["tool"], json!(WRITE));
    assert_eq!(
        audits[0]["policy"],
        json!(format!("approval:{approval}=allow_once"))
    );
    assert!(fixture.mcp.bodies.lock().await.is_empty());

    // A denied approval moves nothing either.
    let pending = tokio::spawn(async { post(&call(WRITE, upload_arguments())).await });
    api.wait_open().await;
    api.resolve("deny", Some("not that folder")).await;
    let (answer, _) = pending.await.unwrap();
    assert!(
        answer["error"]["message"]
            .as_str()
            .unwrap()
            .contains("not that folder"),
        "{answer}"
    );
    assert_eq!(fixture.http.count().await, 1);
}

#[tokio::test]
async fn an_internal_http_grant_is_not_served_on_the_http_port() {
    let dirs = Dirs::new();
    let http = HttpUpstream::new();
    let mcp = Arc::new(McpUpstream::default());
    let base = spawn_http(Arc::clone(&http)).await;
    let mut grants = grants(&spawn_mcp(mcp).await, &base, None);
    // A second, ordinary http grant keeps the port bound.
    grants.grants.push(IssuedGrant::Http {
        name: "public".into(),
        upstream: format!("{base}/public").parse().unwrap(),
        path_prefixes: vec!["/".into()],
        credential: None,
        internal: false,
    });
    assert_eq!(
        daimyo_types::contract::env::http_grant_vars(&grants.grants),
        vec![(
            "DAIMYO_HTTP_PUBLIC_URL".to_owned(),
            format!("http://127.0.0.1:{}/public", ports::HTTP)
        )],
        "the internal grant has no environment variable"
    );
    let _running = start(grants, dirs.roots()).await;

    let get = |path: &'static str| async move {
        let request = Request::builder()
            .uri(format!("http://127.0.0.1:{}{path}", ports::HTTP))
            .body(Full::new(Bytes::new()))
            .unwrap();
        client().request(request).await.unwrap().status()
    };
    assert_eq!(
        get("/nextcloud_files/remote.php/dav/files/abc/a.txt").await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        http.count().await,
        0,
        "its upstream and credential stay out of reach"
    );
    assert_ne!(get("/public/x").await, StatusCode::FORBIDDEN);
    assert_eq!(http.count().await, 1);
}

/// Points the journal's workspace at a fresh empty directory for one test,
/// as the replay-guard tests of [`crate::mcp_tests`] do.
struct GuardWorkspace(PathBuf);

impl GuardWorkspace {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("daimyo-guard-ws-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&path).unwrap();
        unsafe {
            std::env::set_var("DAIMYO_SIDECAR_WORKSPACE", &path);
        }
        Self(path)
    }
}

impl Drop for GuardWorkspace {
    fn drop(&mut self) {
        unsafe {
            std::env::remove_var("DAIMYO_SIDECAR_WORKSPACE");
        }
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// §8.7: an upload the lost pod left open is not repeated on the resumed
/// pod. The replay guard answers the retry `tool_interrupted` before the
/// file rules run, exactly as it answers a forwarded call that is not known
/// to be read-only or idempotent; the agent's own next call goes through.
/// The journal setup is that of the replay-guard tests in
/// [`crate::mcp_tests`].
#[tokio::test]
async fn an_interrupted_upload_is_answered_not_repeated() {
    let _workspace = GuardWorkspace::new();
    let dirs = Dirs::new();
    std::fs::write(dirs.workspace().join("a.txt"), b"text").unwrap();
    let http = HttpUpstream::new();
    let mcp = Arc::new(McpUpstream::default());
    let mut grants = grants(
        &spawn_mcp(Arc::clone(&mcp)).await,
        &spawn_http(Arc::clone(&http)).await,
        None,
    );
    let storage = daimyo_archive::StorageConfig::from_env();
    grants.journal = Some(daimyo_types::grants::JournalSink {
        endpoint: storage.endpoint.parse().unwrap(),
        region: storage.region,
        bucket: "daimyo-dev".into(),
        prefix: format!("tasks/test/guard/{}/journal/", ulid::Ulid::generate()),
        access_key_id: storage.access_key_id,
        secret_access_key: SecretString::new(storage.secret_access_key),
        interval_secs: 3600,
        start_sequence: 1,
        resume_guard: vec![daimyo_types::contract::InterruptedToolCall {
            id: "t1".into(),
            name: WRITE.into(),
            args: upload_arguments(),
            server: Some(GRANT.into()),
            output: None,
        }],
        event_only: false,
    });
    let _running = start(grants, dirs.roots()).await;

    let (answer, _) = post(&call(WRITE, upload_arguments())).await;
    assert_eq!(
        answer["result"]["structuredContent"]["status"],
        json!("tool_interrupted"),
        "{answer}"
    );
    assert_eq!(
        http.count().await,
        0,
        "the upload was not sent a second time"
    );

    let (is_error, result) = tool(WRITE, upload_arguments()).await;
    assert!(!is_error, "{result}");
    assert_eq!(
        http.count().await,
        1,
        "the agent's own retry is its decision"
    );
    assert!(mcp.bodies.lock().await.is_empty());
}
