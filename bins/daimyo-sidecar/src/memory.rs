//! Memory-store sync loop, CLI command, and built-in `/daimyo/mcp` endpoint (§11c.3).
//!
//! Core scan/diff/merge-reconciliation and search logic lives in
//! [`daimyo_workload::memory`]. This module supplies the pod loopback S3
//! transport ([`LoopbackS3Store`]), the periodic/shutdown sync loop, the
//! `POST /memory/sync` readiness route, the `daimyo-sidecar memory-sync` CLI,
//! and the stateless JSON-RPC Streamable-HTTP wrapper on `/daimyo/mcp`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use daimyo_types::contract::ports;
use daimyo_types::grants::GrantsFile;
use daimyo_types::memory::{MAX_DOC_BYTES, MemorySync, validate_store};
use daimyo_workload::api::ApiEndpoint;
use daimyo_workload::memory::{
    DOC_CONTENT_TYPE, MemoryObjectStore, MemorySyncer, RECALL_LIST_TOOL, RECALL_QUERY_TOOL,
    RECALL_READ_TOOL, RECALL_TOOL, RecallListParams, RecallSearchParams, SEARCH_TOOL, list_recall,
    memory_search_tool, open_file_nofollow, open_mount_root, query_recall, read_recall,
    recall_list_tool, recall_query_tool, recall_read_tool, recall_search_tool, search_memory,
    search_recall, stores, sync_client,
};
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;
use tokio::sync::Mutex;
use tokio_util::io::ReaderStream;
use tokio_util::sync::CancellationToken;

use crate::ask::AskState;
use crate::config::SidecarConfig;
use crate::error::Error;
use crate::proxy::{ProxyBody, record};

pub use daimyo_workload::memory::{DEFAULT_INTERVAL_SECS, SyncResult};

/// The path of the built-in MCP endpoint on the `mcp` proxy port (§11c.3).
pub const MCP_PATH: &str = "/daimyo/mcp";

const SERVER_NAME: &str = daimyo_types::contract::BUILTIN_MCP_SERVER;
const PROTOCOL_VERSION: &str = "2025-06-18";

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;

/// Object-storage adapter talking to the sidecar's own loopback S3 proxy
/// (`127.0.0.1:15007`) under the internal sync credential.
struct LoopbackS3Store<'a> {
    client: reqwest::Client,
    token: &'a str,
}

impl LoopbackS3Store<'_> {
    fn object_url(bucket: &str, key: &str) -> Result<url::Url, String> {
        let port = ports::S3;
        url::Url::parse(&format!("http://127.0.0.1:{port}/{bucket}/{key}"))
            .map_err(|error| error.to_string())
    }
}

impl MemoryObjectStore for LoopbackS3Store<'_> {
    async fn put_object(&self, bucket: &str, key: &str, path: &Path) -> Result<(), String> {
        let url = Self::object_url(bucket, key)?;
        put_loopback(&self.client, url, path, self.token).await
    }

    async fn put_object_beneath(
        &self,
        bucket: &str,
        key: &str,
        root: &std::fs::File,
        relative: &Path,
    ) -> Result<(), String> {
        let url = Self::object_url(bucket, key)?;
        let file = open_file_nofollow(root, relative)
            .map_err(|error| format!("reading {}: {error}", relative.display()))?;
        put_loopback_file(&self.client, url, file, relative, self.token).await
    }

    async fn delete_object(&self, bucket: &str, key: &str) -> Result<(), String> {
        let url = Self::object_url(bucket, key)?;
        let response = self
            .client
            .delete(url.clone())
            .header(crate::s3::SYNC_HEADER, self.token)
            .send()
            .await
            .map_err(|error| format!("deleting {url}: {error}"))?;
        let status = response.status();
        drop(response);
        if status.is_success() {
            Ok(())
        } else {
            Err(format!("deleting {url} answered {status}"))
        }
    }
}

async fn put_loopback(
    client: &reqwest::Client,
    url: url::Url,
    path: &Path,
    token: &str,
) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("reading {}: missing parent directory", path.display()))?;
    let leaf = path
        .file_name()
        .ok_or_else(|| format!("reading {}: missing file name", path.display()))?;
    let parent_dir =
        open_mount_root(parent).map_err(|error| format!("reading {}: {error}", path.display()))?;
    let file = open_file_nofollow(&parent_dir, Path::new(leaf))
        .map_err(|error| format!("reading {}: {error}", path.display()))?;
    put_loopback_file(client, url, file, path, token).await
}

async fn put_loopback_file(
    client: &reqwest::Client,
    url: url::Url,
    std_file: std::fs::File,
    display_path: &Path,
    token: &str,
) -> Result<(), String> {
    let file = tokio::fs::File::from_std(std_file);
    let size = file
        .metadata()
        .await
        .map_err(|error| error.to_string())?
        .len();
    if size > MAX_DOC_BYTES as u64 {
        return Err(format!(
            "{} exceeds the {MAX_DOC_BYTES} byte cap",
            display_path.display()
        ));
    }
    let response = client
        .put(url.clone())
        .header(header::CONTENT_TYPE, DOC_CONTENT_TYPE)
        .header(header::CONTENT_LENGTH, size)
        .header(crate::s3::SYNC_HEADER, token)
        .body(reqwest::Body::wrap_stream(ReaderStream::new(
            file.take(size),
        )))
        .send()
        .await
        .map_err(|error| format!("uploading {url}: {error}"))?;
    let status = response.status();
    drop(response);
    if status.is_success() {
        Ok(())
    } else {
        Err(format!("uploading {url} answered {status}"))
    }
}

/// The pod's memory sync: its mounted stores and their live baselines (§11c.3).
pub struct Syncer {
    config: MemorySync,
    inner: MemorySyncer,
    client: reqwest::Client,
}

/// One [`Syncer`], shared like the journal handle.
pub type MemoryHandle = Arc<Mutex<Syncer>>;

/// Opens the pod's memory sync when the grants file carries at least one
/// `write` mount (§11c.3); a pod with none has nothing to sync back.
pub fn open(memory: Option<MemorySync>) -> Option<MemoryHandle> {
    let memory = memory?;
    if !memory.mounts.iter().any(|mount| mount.access.is_write()) {
        return None;
    }
    Some(Arc::new(Mutex::new(Syncer::new(memory))))
}

impl Syncer {
    /// The pod's long-lived syncer for `config`, holding every `write`
    /// mount's fetched baseline and merging against the store (§11c.3).
    pub fn new(config: MemorySync) -> Self {
        Self::with_merge(config, true)
    }

    /// A syncer that replaces stored versions as every sync did before
    /// merging: for a one-shot sync that cannot reach the pod's own syncer.
    pub fn one_shot(config: MemorySync) -> Self {
        Self::with_merge(config, false)
    }

    fn with_merge(config: MemorySync, merge_aware: bool) -> Self {
        let mut inner = MemorySyncer::new(merge_aware);
        inner.seed_baselines(&config);
        Self {
            config,
            inner,
            client: sync_client(),
        }
    }

    fn interval(&self) -> Duration {
        MemorySyncer::interval_for(Some(&self.config))
    }

    /// Syncs every `write` mount once (§11c.3).
    pub async fn sync_once(&mut self) -> SyncResult {
        let store = LoopbackS3Store {
            client: self.client.clone(),
            token: self.config.token.expose(),
        };
        self.inner
            .sync_once(&self.config, &ApiEndpoint::Loopback, &store, |mount| {
                Ok(PathBuf::from(&mount.dir))
            })
            .await
    }
}

/// Syncs the memory stores every `intervalSecs` and once more on shutdown (§11c.3).
pub async fn run(syncer: MemoryHandle, shutdown: CancellationToken) {
    let interval = syncer.lock().await.interval();
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tick.tick() => {
                let result = syncer.lock().await.sync_once().await;
                tracing::debug!(
                    mounts = result.mounts,
                    uploaded = result.uploaded,
                    deleted = result.deleted,
                    versions = result.versions,
                    "a memory sync tick finished"
                );
            }
        }
    }
    let result = syncer.lock().await.sync_once().await;
    tracing::info!(
        uploaded = result.uploaded,
        deleted = result.deleted,
        versions = result.versions,
        refused = result.refused,
        "the final memory sync finished"
    );
}

/// Runs `memory-sync [--grants <path>]`: one sync, one result line (§11c.3).
pub async fn sync_command(args: &[String]) -> Result<(), Error> {
    let config = SidecarConfig::load(parse_grants_arg(args)?.as_deref())?;
    let result = match config.grants.memory {
        Some(memory) => match sync_through_pod().await {
            Some(result) => result,
            None => Syncer::one_shot(memory).sync_once().await,
        },
        None => SyncResult::default(),
    };
    println!(
        "{}",
        serde_json::to_string(&result).map_err(|error| Error::Io {
            context: "encoding the memory sync result".to_owned(),
            source: std::io::Error::other(error),
        })?
    );
    Ok(())
}

async fn sync_through_pod() -> Option<SyncResult> {
    let port = ports::READINESS;
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(2))
        .build()
        .ok()?;
    let response = client
        .post(format!("http://127.0.0.1:{port}/memory/sync"))
        .send()
        .await
        .ok()?;
    if !response.status().is_success() {
        return None;
    }
    response.json::<SyncResult>().await.ok()
}

/// Answers `POST /memory/sync` on the readiness port (§11c.3).
pub async fn serve_sync(memory: Option<&MemoryHandle>) -> Response<http_body_util::Full<Bytes>> {
    let (status, body) = match memory {
        Some(memory) => {
            let result = memory.lock().await.sync_once().await;
            (
                StatusCode::OK,
                serde_json::to_vec(&result).expect("a sync result encodes"),
            )
        }
        None => (
            StatusCode::NOT_FOUND,
            b"{\"error\":\"no memory mounts\"}".to_vec(),
        ),
    };
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(http_body_util::Full::new(Bytes::from(body)))
        .expect("a static response is valid")
}

fn parse_grants_arg(args: &[String]) -> Result<Option<PathBuf>, Error> {
    let mut path = None;
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--grants" => match rest.next() {
                Some(value) => path = Some(PathBuf::from(value)),
                None => {
                    return Err(Error::MemoryRequest("--grants requires a path".to_owned()));
                }
            },
            other => {
                return Err(Error::MemoryRequest(format!(
                    "unknown memory-sync argument {other}"
                )));
            }
        }
    }
    Ok(path)
}

fn http_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::LazyLock<reqwest::Client> =
        std::sync::LazyLock::new(reqwest::Client::new);
    &CLIENT
}

/// Answers one `POST /daimyo/mcp` request: the built-in Streamable-HTTP MCP
/// server of the pod (§11c.3).
pub async fn serve_mcp(
    grants: &GrantsFile,
    ask: &AskState,
    request: Request<Incoming>,
) -> Response<ProxyBody> {
    let started = Instant::now();
    let body = match request.into_body().collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(error) => {
            return json_response(
                StatusCode::OK,
                error_reply(
                    Value::Null,
                    PARSE_ERROR,
                    format!("the request body was unreadable: {error}"),
                ),
                started,
            );
        }
    };
    let message: Value = match serde_json::from_slice(&body) {
        Ok(message) => message,
        Err(error) => {
            return json_response(
                StatusCode::OK,
                error_reply(Value::Null, PARSE_ERROR, error.to_string()),
                started,
            );
        }
    };
    match answer(grants, ask, &message).await {
        None => {
            record(&Method::POST, MCP_PATH, StatusCode::ACCEPTED, 0, started);
            Response::builder()
                .status(StatusCode::ACCEPTED)
                .body(ProxyBody::empty())
                .expect("static response is valid")
        }
        Some(reply) => json_response(StatusCode::OK, reply, started),
    }
}

async fn answer(grants: &GrantsFile, ask: &AskState, message: &Value) -> Option<Value> {
    if !message.is_object() {
        return Some(error_reply(
            Value::Null,
            INVALID_REQUEST,
            "the built-in server answers single JSON-RPC requests only",
        ));
    }
    let id = message.get("id").filter(|id| !id.is_null()).cloned()?;
    let params = message.get("params").cloned().unwrap_or(Value::Null);
    match message.get("method").and_then(Value::as_str) {
        Some("initialize") => Some(ok_reply(id, initialize(&params))),
        Some("ping") => Some(ok_reply(id, json!({}))),
        Some("tools/list") => Some(ok_reply(
            id,
            json!({
                "tools": tools(
                    grants.memory.as_ref(),
                    grants.swarm.is_some(),
                    grants.session_alarms && grants.workload.session().is_some(),
                    &grants.sandboxes,
                    &grants.data_stores,
                    grants.ask_user != Some(false),
                )
            }),
        )),
        Some("tools/call") => Some(tool_call(grants, ask, id, &params).await),
        Some(other) => Some(error_reply(
            id,
            METHOD_NOT_FOUND,
            format!("'{other}' is not a method the built-in server answers"),
        )),
        None => Some(error_reply(
            id,
            INVALID_REQUEST,
            "the message names no method",
        )),
    }
}

fn initialize(params: &Value) -> Value {
    let version = params
        .get("protocolVersion")
        .and_then(Value::as_str)
        .unwrap_or(PROTOCOL_VERSION);
    json!({
        "protocolVersion": version,
        "capabilities": { "tools": {} },
        "serverInfo": { "name": SERVER_NAME, "version": env!("CARGO_PKG_VERSION") },
    })
}

fn tools(
    memory: Option<&MemorySync>,
    in_swarm: bool,
    session_alarms: bool,
    sandboxes: &[String],
    data_stores: &[daimyo_types::grants::DataStoreGrant],
    ask_user: bool,
) -> Vec<Value> {
    let mut tools = Vec::new();
    if !stores(memory).is_empty() {
        tools.push(memory_search_tool());
        tools.push(recall_search_tool());
        tools.push(recall_list_tool());
        tools.push(recall_read_tool());
        tools.push(recall_query_tool());
    }
    if in_swarm {
        tools.extend(daimyo_workload::swarm::tools());
    }
    if session_alarms {
        tools.extend(daimyo_workload::alarms::tools());
    }
    if !sandboxes.is_empty() {
        tools.extend(daimyo_workload::sandbox::tools(sandboxes));
    }
    tools.extend(daimyo_workload::stores::tools(data_stores));
    if ask_user {
        tools.push(crate::ask::tool());
    }
    tools
}

async fn tool_call(grants: &GrantsFile, ask: &AskState, id: Value, params: &Value) -> Value {
    let name = params.get("name").and_then(Value::as_str).unwrap_or("");
    if name == crate::ask::TOOL && grants.ask_user != Some(false) {
        return match crate::ask::call(ask, &grants.workload, params.get("arguments")).await {
            Ok((text, is_error)) => ok_reply(
                id,
                json!({ "content": [{ "type": "text", "text": text }], "isError": is_error }),
            ),
            Err(message) => error_reply(id, INVALID_PARAMS, message),
        };
    }
    if daimyo_workload::swarm::is_swarm_tool(name) {
        let Some(swarm) = grants.swarm.as_ref() else {
            return error_reply(
                id,
                METHOD_NOT_FOUND,
                format!("'{name}' is only available to swarm member sessions"),
            );
        };
        return match daimyo_workload::swarm::call(
            http_client(),
            &ApiEndpoint::Loopback,
            swarm,
            name,
            params.get("arguments"),
        )
        .await
        {
            Ok(text) => ok_reply(
                id,
                json!({ "content": [{ "type": "text", "text": text }], "isError": false }),
            ),
            Err(error) => ok_reply(
                id,
                json!({ "content": [{ "type": "text", "text": error }], "isError": true }),
            ),
        };
    }
    if daimyo_workload::alarms::is_alarm_tool(name) {
        let Some(session_id) = grants.workload.session() else {
            return error_reply(
                id,
                METHOD_NOT_FOUND,
                format!("'{name}' is only available to session workloads"),
            );
        };
        if !grants.session_alarms {
            return error_reply(
                id,
                METHOD_NOT_FOUND,
                format!("'{name}' is not enabled for this session"),
            );
        }
        return match daimyo_workload::alarms::call(
            http_client(),
            &ApiEndpoint::Loopback,
            session_id,
            name,
            params.get("arguments"),
        )
        .await
        {
            Ok(text) => ok_reply(
                id,
                json!({ "content": [{ "type": "text", "text": text }], "isError": false }),
            ),
            Err(error) => ok_reply(
                id,
                json!({ "content": [{ "type": "text", "text": error }], "isError": true }),
            ),
        };
    }
    if daimyo_workload::sandbox::is_sandbox_tool(name) {
        if grants.sandboxes.is_empty() {
            return error_reply(
                id,
                METHOD_NOT_FOUND,
                format!("'{name}' is not granted to this workload"),
            );
        }
        return match daimyo_workload::sandbox::call(
            daimyo_workload::sandbox::sandbox_http_client(),
            &ApiEndpoint::Loopback,
            grants,
            name,
            params.get("arguments"),
        )
        .await
        {
            Ok(text) => ok_reply(
                id,
                json!({ "content": [{ "type": "text", "text": text }], "isError": false }),
            ),
            Err(error) => ok_reply(
                id,
                json!({ "content": [{ "type": "text", "text": error }], "isError": true }),
            ),
        };
    }
    if daimyo_workload::stores::is_store_tool(name) {
        if grants.data_stores.is_empty() {
            return error_reply(
                id,
                METHOD_NOT_FOUND,
                format!("'{name}' is not available: no data store is attached to this workload"),
            );
        }
        return match daimyo_workload::stores::call(
            http_client(),
            &ApiEndpoint::Loopback,
            &grants.data_stores,
            name,
            params.get("arguments"),
        )
        .await
        {
            Ok(text) => ok_reply(
                id,
                json!({ "content": [{ "type": "text", "text": text }], "isError": false }),
            ),
            Err(error) => ok_reply(
                id,
                json!({ "content": [{ "type": "text", "text": error }], "isError": true }),
            ),
        };
    }
    if name == RECALL_TOOL {
        return recall_call(id, params.get("arguments")).await;
    }
    if name == RECALL_LIST_TOOL {
        return recall_list_call(id, params.get("arguments")).await;
    }
    if name == RECALL_READ_TOOL {
        return recall_read_call(id, params.get("arguments")).await;
    }
    if name == RECALL_QUERY_TOOL {
        return recall_query_call(id, params.get("arguments")).await;
    }
    if name != SEARCH_TOOL {
        return error_reply(
            id,
            METHOD_NOT_FOUND,
            format!("'{name}' is not a tool the built-in server serves"),
        );
    }
    let arguments = params.get("arguments");
    let Some(query) = arguments
        .and_then(|arguments| arguments.get("query"))
        .and_then(Value::as_str)
    else {
        return error_reply(
            id,
            INVALID_PARAMS,
            format!("'{SEARCH_TOOL}' needs a string 'query' argument"),
        );
    };
    let limit = match arguments.and_then(|arguments| arguments.get("limit")) {
        None | Some(Value::Null) => None,
        Some(value) => match value.as_u64() {
            Some(n) => Some(n),
            None => {
                return error_reply(
                    id,
                    INVALID_PARAMS,
                    format!("'{SEARCH_TOOL}' wants an integer 'limit' argument"),
                );
            }
        },
    };
    let mounted = stores(grants.memory.as_ref());
    let targets: Vec<String> = match arguments
        .and_then(|arguments| arguments.get("store"))
        .and_then(Value::as_str)
    {
        Some(store) => match validate_store(store) {
            Ok(store) => vec![store],
            Err(error) => return error_reply(id, INVALID_PARAMS, error.to_string()),
        },
        None if mounted.is_empty() => {
            return error_reply(id, INVALID_PARAMS, "this pod mounts no memory store");
        }
        None if mounted.len() == 1 => vec![mounted[0].to_owned()],
        None => mounted.iter().map(|store| (*store).to_owned()).collect(),
    };
    match search_memory(
        http_client(),
        &ApiEndpoint::Loopback,
        &targets,
        query,
        limit,
    )
    .await
    {
        Ok(body) => ok_reply(
            id,
            json!({ "content": [{ "type": "text", "text": body }], "isError": false }),
        ),
        Err(error) => ok_reply(
            id,
            json!({ "content": [{ "type": "text", "text": error }], "isError": true }),
        ),
    }
}

async fn recall_call(id: Value, arguments: Option<&Value>) -> Value {
    let Some(query) = arguments
        .and_then(|arguments| arguments.get("query"))
        .and_then(Value::as_str)
    else {
        return error_reply(
            id,
            INVALID_PARAMS,
            format!("'{RECALL_TOOL}' needs a string 'query' argument"),
        );
    };
    let limit = match arguments.and_then(|arguments| arguments.get("limit")) {
        None | Some(Value::Null) => None,
        Some(value) => match value.as_u64() {
            Some(n) => Some(n),
            None => {
                return error_reply(
                    id,
                    INVALID_PARAMS,
                    format!("'{RECALL_TOOL}' wants an integer 'limit' argument"),
                );
            }
        },
    };
    let parse_opt_str = |name: &str| -> Result<Option<&str>, Value> {
        match arguments.and_then(|arguments| arguments.get(name)) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(value)) => Ok(Some(value.as_str())),
            Some(_) => Err(error_reply(
                id.clone(),
                INVALID_PARAMS,
                format!("'{RECALL_TOOL}' wants a string '{name}' argument"),
            )),
        }
    };
    let since = match parse_opt_str("since") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let until = match parse_opt_str("until") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let agent = match parse_opt_str("agent") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let conversation = match parse_opt_str("conversation") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let tool = match parse_opt_str("tool") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let params = RecallSearchParams {
        limit,
        since,
        until,
        agent,
        conversation,
        tool,
    };
    match search_recall(http_client(), &ApiEndpoint::Loopback, query, params).await {
        Ok(text) => ok_reply(
            id,
            json!({ "content": [{ "type": "text", "text": text }], "isError": false }),
        ),
        Err(error) => ok_reply(
            id,
            json!({ "content": [{ "type": "text", "text": error }], "isError": true }),
        ),
    }
}

async fn recall_list_call(id: Value, arguments: Option<&Value>) -> Value {
    let parse_opt_str = |name: &str| -> Result<Option<&str>, Value> {
        match arguments.and_then(|arguments| arguments.get(name)) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(value)) => Ok(Some(value.as_str())),
            Some(_) => Err(error_reply(
                id.clone(),
                INVALID_PARAMS,
                format!("'{RECALL_LIST_TOOL}' wants a string '{name}' argument"),
            )),
        }
    };
    let since = match parse_opt_str("since") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let until = match parse_opt_str("until") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let agent = match parse_opt_str("agent") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let tool = match parse_opt_str("tool") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let status = match parse_opt_str("status") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let group_by = match parse_opt_str("groupBy") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let limit = match arguments.and_then(|arguments| arguments.get("limit")) {
        None | Some(Value::Null) => None,
        Some(value) => match value.as_u64() {
            Some(n) => Some(n),
            None => {
                return error_reply(
                    id,
                    INVALID_PARAMS,
                    format!("'{RECALL_LIST_TOOL}' wants an integer 'limit' argument"),
                );
            }
        },
    };
    let params = RecallListParams {
        since,
        until,
        agent,
        tool,
        status,
        limit,
        group_by,
    };
    match list_recall(http_client(), &ApiEndpoint::Loopback, params).await {
        Ok(text) => ok_reply(
            id,
            json!({ "content": [{ "type": "text", "text": text }], "isError": false }),
        ),
        Err(error) => ok_reply(
            id,
            json!({ "content": [{ "type": "text", "text": error }], "isError": true }),
        ),
    }
}

async fn recall_read_call(id: Value, arguments: Option<&Value>) -> Value {
    let Some(conversation) = arguments
        .and_then(|arguments| arguments.get("conversation"))
        .and_then(Value::as_str)
    else {
        return error_reply(
            id,
            INVALID_PARAMS,
            format!("'{RECALL_READ_TOOL}' needs a string 'conversation' argument"),
        );
    };
    let parse_opt_u64 = |name: &str| -> Result<Option<u64>, Value> {
        match arguments.and_then(|arguments| arguments.get(name)) {
            None | Some(Value::Null) => Ok(None),
            Some(value) => match value.as_u64() {
                Some(n) => Ok(Some(n)),
                None => Err(error_reply(
                    id.clone(),
                    INVALID_PARAMS,
                    format!("'{RECALL_READ_TOOL}' wants an integer '{name}' argument"),
                )),
            },
        }
    };
    let from_turn = match parse_opt_u64("fromTurn") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let to_turn = match parse_opt_u64("toTurn") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let include_tools = match arguments.and_then(|arguments| arguments.get("includeTools")) {
        None | Some(Value::Null) => None,
        Some(Value::Bool(v)) => Some(*v),
        Some(_) => {
            return error_reply(
                id,
                INVALID_PARAMS,
                format!("'{RECALL_READ_TOOL}' wants a boolean 'includeTools' argument"),
            );
        }
    };
    match read_recall(
        http_client(),
        &ApiEndpoint::Loopback,
        conversation,
        from_turn,
        to_turn,
        include_tools,
    )
    .await
    {
        Ok(text) => ok_reply(
            id,
            json!({ "content": [{ "type": "text", "text": text }], "isError": false }),
        ),
        Err(error) => ok_reply(
            id,
            json!({ "content": [{ "type": "text", "text": error }], "isError": true }),
        ),
    }
}

async fn recall_query_call(id: Value, arguments: Option<&Value>) -> Value {
    let Some(sql) = arguments
        .and_then(|arguments| arguments.get("sql"))
        .and_then(Value::as_str)
    else {
        return error_reply(
            id,
            INVALID_PARAMS,
            format!("'{RECALL_QUERY_TOOL}' needs a string 'sql' argument"),
        );
    };
    let parse_opt_str = |name: &str| -> Result<Option<&str>, Value> {
        match arguments.and_then(|arguments| arguments.get(name)) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(value)) => Ok(Some(value.as_str())),
            Some(_) => Err(error_reply(
                id.clone(),
                INVALID_PARAMS,
                format!("'{RECALL_QUERY_TOOL}' wants a string '{name}' argument"),
            )),
        }
    };
    let since = match parse_opt_str("since") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let until = match parse_opt_str("until") {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    match query_recall(http_client(), &ApiEndpoint::Loopback, sql, since, until).await {
        Ok(text) => ok_reply(
            id,
            json!({ "content": [{ "type": "text", "text": text }], "isError": false }),
        ),
        Err(error) => ok_reply(
            id,
            json!({ "content": [{ "type": "text", "text": error }], "isError": true }),
        ),
    }
}

fn ok_reply(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn error_reply(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message.into() },
    })
}

fn json_response(status: StatusCode, body: Value, started: Instant) -> Response<ProxyBody> {
    let bytes = serde_json::to_vec(&body).expect("built-in MCP replies serialize");
    record(&Method::POST, MCP_PATH, status, bytes.len() as u64, started);
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(ProxyBody::once(Bytes::from(bytes)))
        .expect("static response is valid")
}

#[cfg(test)]
mod streaming_tests {
    use super::*;

    #[tokio::test]
    async fn upload_rechecks_document_cap_after_scan() {
        let path = std::env::temp_dir().join(format!(
            "daimyo-memory-cap-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        let file = std::fs::File::create(&path).unwrap();
        file.set_len(MAX_DOC_BYTES as u64 + 1).unwrap();
        drop(file);
        let error = put_loopback(
            &sync_client(),
            "http://127.0.0.1:1/document".parse().unwrap(),
            &path,
            "test",
        )
        .await
        .unwrap_err();
        assert!(error.contains("byte cap"), "{error}");
        std::fs::remove_file(path).unwrap();
    }
}
