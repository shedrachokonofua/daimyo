//! What the runner's end-to-end tests share: the real agent component, a
//! scripted model and MCP server, and the logs.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::extract::State;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use daimyo_molecule::config::RunnerConfig;
use daimyo_molecule::pool::Pool;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tracing_subscriber::fmt::MakeWriter;

/// The logs of the test process, once installed.
static LOGS: OnceLock<Logs> = OnceLock::new();

/// A temporary directory, removed with the value.
pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new() -> Self {
        let path = std::env::temp_dir().join(format!("molecule-test-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&path).expect("temp dir");
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

/// The agent component's components directory, precompiled once as the runner
/// image precompiles its own, and the image that names the agent. None when
/// the component is not built; with `MOLECULE_REQUIRE_COMPONENTS=1` that fails
/// the test instead.
pub fn agent() -> Option<(&'static Path, &'static str)> {
    static AGENT: OnceLock<Option<(TempDir, String)>> = OnceLock::new();
    AGENT
        .get_or_init(|| {
            let bytes = molecule_host::testing::require_component("molecule-agent")?;
            let dir = TempDir::new();
            std::fs::create_dir_all(dir.0.join("agents")).expect("components");
            std::fs::write(dir.0.join("agents/molecule-agent.wasm"), &bytes).expect("agent");
            Pool::precompile_components(&dir.0).expect("precompile the agent");
            let image = format!(
                "molecule-agent@sha256:{}",
                hex::encode(Sha256::digest(&bytes))
            );
            Some((dir, image))
        })
        .as_ref()
        .map(|(dir, image)| (dir.0.as_path(), image.as_str()))
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("components");
    for entry in std::fs::read_dir(from).expect("components") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy");
        }
    }
}

/// A runner over its own directories.
pub struct Runner {
    pub pool: Arc<Pool>,
    #[allow(dead_code)]
    pub runs: PathBuf,
    _tmp: TempDir,
}

pub fn runner(components: &Path, name: &str, max_run_disk_bytes: u64) -> Runner {
    let tmp = TempDir::new();
    let own = tmp.0.join("components");
    copy_dir(components, &own);
    let runs = tmp.0.join("runs");
    let config = RunnerConfig {
        listen: "127.0.0.1:0".parse().expect("address"),
        metrics_addr: None,
        token_file: PathBuf::from("/dev/null"),
        name: name.to_owned(),
        components: own,
        runs: runs.clone(),
        max_runs: 8,
        context_window: 200_000,
        spawn_max_depth: 2,
        spawn_max_concurrency: 4,
        drain_timeout_secs: 150,
        max_run_disk_bytes,
        max_total_memory_bytes: 0,
        mounts: Vec::new(),
        cache: Default::default(),
    };
    Runner {
        pool: Arc::new(Pool::load(&config).expect("runner")),
        runs,
        _tmp: tmp,
    }
}

/// What the scripted model answers one request with.
pub enum Reply {
    Text(&'static str),
    /// A tool call with these arguments.
    Call(&'static str, Value),
}

/// Decides the reply from the request's messages.
pub type Script = fn(&[Value]) -> Reply;

/// The model gateway and one MCP server, named `fake`, with the tools `echo`,
/// which answers at once, and `hang`, which answers once its `key` argument is
/// released.
pub struct Upstream {
    pub url: String,
    state: Arc<Served>,
}

struct Served {
    script: Script,
    calls: AtomicUsize,
    released: watch::Sender<BTreeSet<String>>,
    hanging: Mutex<Vec<String>>,
}

impl Upstream {
    pub async fn start(script: Script) -> Self {
        let state = Arc::new(Served {
            script,
            calls: AtomicUsize::new(0),
            released: watch::channel(BTreeSet::new()).0,
            hanging: Mutex::default(),
        });
        let app = axum::Router::new()
            .route("/v1/chat/completions", post(complete))
            .route("/mcp", post(mcp))
            // The API stores a job report and answers with the job.
            .route(
                "/v1/sessions/{session}/job-events",
                post(|axum::Json(report): axum::Json<Value>| async move {
                    axum::Json(report["job"].clone())
                }),
            )
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("address"));
        tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
        Self { url, state }
    }

    /// Lets the `hang` call with `key` answer.
    pub fn release(&self, key: &str) {
        self.state.released.send_modify(|keys| {
            keys.insert(key.to_owned());
        });
    }

    /// Whether a `hang` call with `key` arrived.
    pub fn hanging(&self, key: &str) -> bool {
        self.state
            .hanging
            .lock()
            .expect("lock")
            .iter()
            .any(|held| held == key)
    }
}

async fn complete(
    State(served): State<Arc<Served>>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let messages = body["messages"].as_array().cloned().unwrap_or_default();
    let number = served.calls.fetch_add(1, SeqCst);
    let (delta, finish) = match (served.script)(&messages) {
        Reply::Text(text) => (json!({"role": "assistant", "content": text}), "stop"),
        Reply::Call(name, arguments) => (
            json!({"role": "assistant", "tool_calls": [{
                "index": 0, "id": format!("call_{number}"), "type": "function",
                "function": {"name": name, "arguments": arguments.to_string()},
            }]}),
            "tool_calls",
        ),
    };
    let chunk = |delta: Value, finish: Value| {
        json!({"id": format!("chatcmpl-{number}"), "object": "chat.completion.chunk",
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14}})
    };
    let sse = format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        chunk(delta, Value::Null),
        chunk(json!({}), json!(finish)),
    );
    (
        [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
        sse,
    )
        .into_response()
}

async fn mcp(
    State(served): State<Arc<Served>>,
    axum::Json(message): axum::Json<Value>,
) -> Response {
    let result = match message["method"].as_str() {
        Some("initialize") => json!({
            "protocolVersion": message["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fake", "version": "1"},
        }),
        // Enough tools that the runner lists none directly: the model reaches
        // them through its wrapper call.
        Some("tools/list") => {
            let tools: Vec<Value> = ["echo".to_owned(), "hang".to_owned()]
                .into_iter()
                .chain((0..40).map(|n| format!("filler_{n}")))
                .map(|name| {
                    json!({"name": name, "description": "a tool",
                        "inputSchema": {"type": "object"}})
                })
                .collect();
            json!({ "tools": tools })
        }
        Some("tools/call") => {
            if message["params"]["name"] == "hang" {
                let key = message["params"]["arguments"]["key"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                served.hanging.lock().expect("lock").push(key.clone());
                served
                    .released
                    .subscribe()
                    .wait_for(|keys| keys.contains(&key))
                    .await
                    .ok();
            }
            json!({"content": [{"type": "text", "text": "ok"}]})
        }
        Some(_) if message.get("id").is_some() => {
            return axum::Json(json!({"jsonrpc": "2.0", "id": message["id"],
                "error": {"code": -32601, "message": "Method not found"}}))
            .into_response();
        }
        _ => return axum::http::StatusCode::ACCEPTED.into_response(),
    };
    axum::Json(json!({"jsonrpc": "2.0", "id": message["id"], "result": result})).into_response()
}

/// The JSON log lines of the test process.
#[derive(Clone, Default)]
pub struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("lock").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'w> MakeWriter<'w> for Logs {
    type Writer = Self;

    fn make_writer(&'w self) -> Self::Writer {
        self.clone()
    }
}

impl Logs {
    /// Installs the runner's subscriber, with its tool-call layer reporting
    /// every `every`, for the whole test process.
    pub fn install(every: Duration) -> &'static Self {
        LOGS.get_or_init(|| {
            let logs = Logs::default();
            let subscriber = daimyo_telemetry::subscriber_with(
                "daimyo-molecule",
                logs.clone(),
                None,
                daimyo_molecule::tool_calls::layer(every),
            );
            tracing::subscriber::set_global_default(subscriber).expect("subscriber");
            logs
        })
    }

    /// The lines with `message`, oldest first.
    pub fn lines(&self, message: &str) -> Vec<Value> {
        let bytes = self.0.lock().expect("lock").clone();
        String::from_utf8_lossy(&bytes)
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|line| line["message"] == message)
            .collect()
    }
}

/// Polls until `done`, for at most a minute.
#[allow(dead_code)]
pub async fn until(what: &str, done: impl Fn() -> bool) {
    let waited = tokio::time::timeout(Duration::from_secs(60), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    if waited.await.is_err() {
        let logs = LOGS.get().map(|logs| logs.0.lock().expect("lock").clone());
        eprintln!("{}", String::from_utf8_lossy(&logs.unwrap_or_default()));
        panic!("timed out waiting for {what}");
    }
}
