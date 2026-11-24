//! Memory-store sync and the built-in MCP endpoint (§11c.3).
//!
//! A task or session that attaches memory stores carries a `memory` section
//! in its grants file ([`MemorySync`]): one entry per mounted store with its
//! directory, the S3 prefix its live documents sit under, and the baseline
//! the mount was fetched with. This module writes the agent's changes back:
//!
//! - [`run`] syncs every `intervalSecs` while the pod lives and once more
//!   after SIGTERM, exactly like the journal loop (§8.7).
//! - `daimyo-sidecar memory-sync` ([`sync_command`]) asks that loop's syncer
//!   to sync now through `POST /memory/sync` on the readiness port and prints
//!   one JSON result line on stdout; the engine execs it at task and turn end
//!   and before a session snapshot. Without a running syncer it syncs once
//!   from the launch baseline, replacing stored versions as before merging.
//!
//! A sync walks every `write` mount, sha256s each regular file within the
//! document cap, streams changed and new bodies with their current length and
//! `DELETE`s the live keys of removed documents —
//! all through the sidecar's own S3 proxy on port [`ports::S3`], which never
//! grants `memory/` to the agent and opens it for the sync alone under the
//! internal credential the grants file carries — then reports the changes as
//! a [`SyncRequest`] to `POST /v1/memory-stores/<store>:sync` through the API
//! proxy on port [`ports::API`], which adds the task token. Each change names
//! the version its copy started from and the report names every document the
//! mount knows, so the engine merges an edit of a document another writer
//! changed meanwhile rather than replacing it, and answers the store's
//! current documents. The sync then brings the mount up to date with them
//! (a newer document is fetched over an untouched local copy, with the time
//! it was written as its modification time) and they become the baseline, so
//! the next tick reports only new changes. Reports are split at
//! [`MAX_SYNC_CHANGES`]. Failures are per mount and never fatal: a failed
//! upload or report leaves the baseline alone and the next sync retries it.
//! A request that gets no answer within [`SYNC_REQUEST_TIMEOUT`] is a failure
//! too, so the loop is never held.
//!
//! The module also answers `POST` [`MCP_PATH`] on the `mcp` proxy port: a
//! stateless Streamable-HTTP MCP server named `daimyo` that exposes
//! `memory_search` and `recall_search` when the pod mounts a store and
//! `ask_user` on every pod. The engine advertises this server in
//! `DAIMYO_MCP_SERVERS`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use daimyo_types::contract::ports;
use daimyo_types::grants::GrantsFile;
use daimyo_types::memory::{
    BaselineDoc, CurrentDoc, MAX_DOC_BYTES, MAX_SYNC_CHANGES, MemorySync, SyncChange, SyncMount,
    SyncRequest, SyncSummary, validate_path, validate_store,
};
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::sync::Mutex;
use tokio_util::io::ReaderStream;
use tokio_util::sync::CancellationToken;

use crate::ask::AskState;
use crate::config::SidecarConfig;
use crate::error::Error;
use crate::proxy::{ProxyBody, record};

/// The sync interval used when the grants file names none (§11c.3).
pub const DEFAULT_INTERVAL_SECS: u64 = 60;

/// The longest one sync request may take. An upload or report that has not
/// answered by then is abandoned and the next tick retries the same changes,
/// so a request the engine never answers cannot hold the loop (§11c.3).
const SYNC_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// The path of the built-in MCP endpoint on the `mcp` proxy port (§11c.3).
///
/// The engine advertises this URL as the server named
/// [`daimyo_types::contract::BUILTIN_MCP_SERVER`] in `DAIMYO_MCP_SERVERS`.
/// The compiler reserves that name: `proxy::dispatch` answers this path
/// before every grant route, so a grant of that name would be unreachable.
pub const MCP_PATH: &str = "/daimyo/mcp";

/// The server name the built-in endpoint reports on `initialize`.
const SERVER_NAME: &str = daimyo_types::contract::BUILTIN_MCP_SERVER;

/// The MCP protocol version answered when the client names none.
const PROTOCOL_VERSION: &str = "2025-06-18";

/// The memory tool the built-in endpoint serves (§11c.3).
const SEARCH_TOOL: &str = "memory_search";

/// The tool that searches the caller's past conversations (§11c.3).
const RECALL_TOOL: &str = "recall_search";

/// The content type a synced document body carries.
const DOC_CONTENT_TYPE: &str = "text/markdown; charset=utf-8";

/// JSON-RPC: the body was not parseable JSON.
const PARSE_ERROR: i64 = -32700;
/// JSON-RPC: the message was not a request the server can act on.
const INVALID_REQUEST: i64 = -32600;
/// JSON-RPC: the method or tool is not served here.
const METHOD_NOT_FOUND: i64 = -32601;
/// JSON-RPC: the arguments were rejected.
const INVALID_PARAMS: i64 = -32602;

/// What one memory sync did, as the result line the engine parses (§11c.3).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncResult {
    /// The `write` mounts the sync walked.
    pub mounts: u64,
    /// Document bodies uploaded to the org bucket.
    pub uploaded: u64,
    /// Live keys deleted from the org bucket.
    pub deleted: u64,
    /// New versions the engine recorded.
    pub versions: u64,
    /// Reported documents whose content had not changed.
    pub unchanged: u64,
    /// Documents refused: over [`MAX_DOC_BYTES`] or unreadable locally, plus
    /// the ones the engine refused.
    pub refused: u64,
    /// Mounts whose sync failed (an upload, the report, or the directory):
    /// their changes are retried by the next sync, and the engine counts the
    /// run as failed rather than synced.
    pub failed: u64,
    /// Reported documents the store had changed since the mount's copy
    /// started: recorded as a merge of both, or, for a deletion, kept.
    #[serde(default)]
    pub merged: u64,
    /// Documents brought into the mount from the store: written there by
    /// another writer, or the merge of the mount's own edit. Deleted
    /// documents removed from the mount count too.
    #[serde(default)]
    pub pulled: u64,
}

/// The pod's memory sync: its mounted stores and their live baselines (§11c.3).
pub struct Syncer {
    config: MemorySync,
    /// Per store, the documents the mount last agreed with the store on:
    /// the version each local copy started from. Starts as the fetched
    /// mounts' baseline.
    baselines: HashMap<String, HashMap<String, BaselineDoc>>,
    /// Whether reports carry each change's base version and what the mount
    /// knows, so the engine merges rather than replaces a document the store
    /// changed meanwhile, and the mount is brought up to date afterwards.
    /// Only the pod's long-lived syncer tracks the baseline as it moves; a
    /// one-shot syncer starting from the launch baseline must not claim it.
    merge_aware: bool,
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
    /// merging: for a one-shot sync that cannot reach the pod's own syncer
    /// and so only knows the launch baseline.
    pub fn one_shot(config: MemorySync) -> Self {
        Self::with_merge(config, false)
    }

    fn with_merge(config: MemorySync, merge_aware: bool) -> Self {
        let mut baselines = HashMap::new();
        for mount in &config.mounts {
            if !mount.access.is_write() {
                continue;
            }
            baselines.insert(
                mount.store.clone(),
                mount
                    .baseline
                    .iter()
                    .map(|doc| (doc.path.clone(), doc.clone()))
                    .collect(),
            );
        }
        Self {
            config,
            baselines,
            merge_aware,
        }
    }

    /// The sync interval: `intervalSecs`, or [`DEFAULT_INTERVAL_SECS`] when
    /// the grants file names none, never below one second (§11c.3).
    fn interval(&self) -> Duration {
        let seconds = match self.config.interval_secs {
            0 => DEFAULT_INTERVAL_SECS,
            seconds => seconds,
        };
        Duration::from_secs(seconds)
    }

    /// Syncs every `write` mount once (§11c.3).
    ///
    /// Failures are per mount and never fatal: a mount whose upload or
    /// report failed keeps its baseline, is counted as far as it got, and is
    /// retried by the next sync.
    pub async fn sync_once(&mut self) -> SyncResult {
        let mut result = SyncResult::default();
        let mounts: Vec<SyncMount> = self
            .config
            .mounts
            .iter()
            .filter(|mount| mount.access.is_write())
            .cloned()
            .collect();
        for mount in mounts {
            result.mounts += 1;
            if let Err(error) = self.sync_mount(&mount, &mut result).await {
                result.failed += 1;
                tracing::warn!(store = %mount.store, error = %error, "a memory sync failed; the next one retries");
            }
        }
        result
    }

    /// Syncs one `write` mount and folds its counts into `result` (§11c.3).
    ///
    /// Each changed document is reported with the version its copy started
    /// from, so the engine merges a document another writer changed
    /// meanwhile instead of replacing it. The answer names the store's
    /// current documents; [`reconcile`] brings the mount up to date with
    /// them and makes them the next baseline. Any failure leaves the
    /// baseline alone, so the next sync retries the whole mount. Uploads the
    /// engine never saw a report for are idempotent: the engine hashes the
    /// live body itself and counts an unchanged document.
    async fn sync_mount(
        &mut self,
        mount: &SyncMount,
        result: &mut SyncResult,
    ) -> Result<(), String> {
        let dir = Path::new(&mount.dir);
        if !dir.is_dir() {
            // Without the directory every baseline document would look
            // removed and empty the live store: a missing mount is a pod
            // fault, never an edit.
            return Err(format!("{} is not a directory", mount.dir));
        }
        let scan = scan_mount(dir)?;
        result.refused += scan.refused.len() as u64;
        let baseline = self
            .baselines
            .get(&mount.store)
            .cloned()
            .unwrap_or_default();
        let changes = changes_of(&scan, &baseline, self.merge_aware);
        // A merge-aware sync reports even without changes: the answer says
        // what other writers recorded since.
        if changes.is_empty() && !self.merge_aware {
            return Ok(());
        }
        let token = self.config.token.expose();

        for change in &changes {
            let key = format!("{}{}", mount.prefix, change.path);
            let url = object_url(&self.config.bucket, &key)?;
            if change.deleted {
                delete_object(url, token).await?;
                result.deleted += 1;
            } else {
                put_object(url, &dir.join(&change.path), token).await?;
                result.uploaded += 1;
            }
        }
        let known: Option<Vec<BaselineDoc>> = self
            .merge_aware
            .then(|| baseline.values().cloned().collect());
        let mut current = None;
        let chunks: Vec<&[SyncChange]> = if changes.is_empty() {
            vec![&[]]
        } else {
            changes.chunks(MAX_SYNC_CHANGES).collect()
        };
        for chunk in chunks {
            let summary = report(&mount.store, chunk, known.clone()).await?;
            result.versions += summary.versions;
            result.unchanged += summary.unchanged;
            result.refused += summary.refused;
            result.merged += summary.merged;
            current = summary.current;
        }
        let next = match current {
            Some(current) => reconcile(dir, &scan, &baseline, current, result).await,
            None => scanned_baseline(&scan, &baseline),
        };
        self.baselines.insert(mount.store.clone(), next);
        Ok(())
    }
}

/// The changes a walk found against the mount's baseline (§11c.3), each
/// carrying the version its copy started from when `merge_aware`.
fn changes_of(
    scan: &Scan,
    baseline: &HashMap<String, BaselineDoc>,
    merge_aware: bool,
) -> Vec<SyncChange> {
    let base_of = |path: &str| {
        merge_aware
            .then(|| baseline.get(path).map(|doc| doc.sha256.clone()))
            .flatten()
    };
    let mut changes: Vec<SyncChange> = Vec::new();
    for (path, state) in &scan.files {
        let unchanged = baseline
            .get(path)
            .is_some_and(|doc| doc.sha256 == state.sha256 && doc.size_bytes == state.size_bytes);
        if !unchanged {
            changes.push(SyncChange {
                path: path.clone(),
                sha256: Some(state.sha256.clone()),
                size_bytes: state.size_bytes,
                deleted: false,
                base_sha256: base_of(path),
            });
        }
    }
    for path in baseline.keys() {
        // A refused file is still there: skipping it must not delete its
        // live document.
        if !scan.files.contains_key(path) && !scan.refused.contains(path) {
            changes.push(SyncChange {
                path: path.clone(),
                sha256: None,
                size_bytes: 0,
                deleted: true,
                base_sha256: base_of(path),
            });
        }
    }
    changes
}

/// The next baseline when the engine answers no current state (an engine
/// older than merging): the walked state, refused documents keeping their
/// last known live state so the next sync neither re-uploads nor deletes them.
fn scanned_baseline(
    scan: &Scan,
    baseline: &HashMap<String, BaselineDoc>,
) -> HashMap<String, BaselineDoc> {
    let mut next: HashMap<String, BaselineDoc> = scan
        .files
        .iter()
        .map(|(path, state)| (path.clone(), state.baseline(path)))
        .collect();
    for path in &scan.refused {
        if let Some(doc) = baseline.get(path) {
            next.insert(path.clone(), doc.clone());
        }
    }
    next
}

/// Brings the mount up to date with the store's `current` documents after a
/// report, and returns the next baseline (§11c.3).
///
/// A document the store holds differently from the mount — written by
/// another writer, or the merge of this mount's own edit — is fetched over
/// the local file, and one the store deleted is removed, but only while the
/// file still holds what the walk saw: an edit the agent made during the
/// sync is never overwritten, and its baseline stays the version it grew
/// from so the next sync merges it. A change the store did not take (the
/// engine refused it) keeps the old baseline, so the next sync retries it
/// rather than fetching the store's version over it.
async fn reconcile(
    dir: &Path,
    scan: &Scan,
    baseline: &HashMap<String, BaselineDoc>,
    current: Vec<CurrentDoc>,
    result: &mut SyncResult,
) -> HashMap<String, BaselineDoc> {
    let mut next: HashMap<String, BaselineDoc> = HashMap::new();
    let mut live: BTreeSet<String> = BTreeSet::new();
    for doc in current {
        live.insert(doc.path.clone());
        let local = scan.files.get(&doc.path);
        let base = baseline.get(&doc.path);
        let agreed = BaselineDoc {
            path: doc.path.clone(),
            sha256: doc.sha256.clone(),
            size_bytes: doc.size_bytes,
        };
        if local.is_some_and(|local| local.sha256 == doc.sha256) {
            next.insert(doc.path.clone(), agreed);
            continue;
        }
        if scan.refused.contains(&doc.path) {
            if let Some(base) = base {
                next.insert(doc.path.clone(), base.clone());
            }
            continue;
        }
        let edited = local.map(|local| &local.sha256) != base.map(|base| &base.sha256);
        if edited && base.is_some_and(|base| base.sha256 == doc.sha256) {
            // The store still holds the version this copy started from: the
            // edit did not land, and the next sync retries it.
            if let Some(base) = base {
                next.insert(doc.path.clone(), base.clone());
            }
            continue;
        }
        if untouched(dir, &doc.path, local) {
            match pull(dir, &doc).await {
                Ok(()) => {
                    result.pulled += 1;
                    next.insert(doc.path.clone(), agreed);
                    continue;
                }
                Err(error) => {
                    tracing::warn!(path = %doc.path, %error, "a newer memory document was not fetched; the next sync retries");
                }
            }
        }
        // The local copy stays: its baseline is the version it grew from,
        // which the store holds (its own body is kept by a merge).
        if let Some(local) = local {
            next.insert(doc.path.clone(), local.baseline(&doc.path));
        }
    }
    for (path, local) in &scan.files {
        if live.contains(path) {
            continue;
        }
        let Some(base) = baseline.get(path) else {
            // New here and not in the store: the engine refused it, and the
            // next sync offers it again.
            continue;
        };
        if base.sha256 != local.sha256 {
            // Edited here but not in the store: retried by the next sync.
            next.insert(path.clone(), base.clone());
            continue;
        }
        // Deleted in the store since the mount had it, untouched here.
        if untouched(dir, path, Some(local)) {
            match std::fs::remove_file(dir.join(path)) {
                Ok(()) => result.pulled += 1,
                Err(error) => {
                    tracing::warn!(%path, %error, "a deleted memory document stayed in the mount");
                    next.insert(path.clone(), base.clone());
                }
            }
        } else {
            next.insert(path.clone(), base.clone());
        }
    }
    for path in &scan.refused {
        if !live.contains(path)
            && let Some(base) = baseline.get(path)
        {
            next.insert(path.clone(), base.clone());
        }
    }
    next
}

/// Whether the mount's file at `path` still holds what the walk saw:
/// `scanned`'s content, or no file when the walk found none.
fn untouched(dir: &Path, path: &str, scanned: Option<&DocState>) -> bool {
    let file = dir.join(path);
    match scanned {
        None => !file.exists(),
        Some(scanned) => hash_file(&file).is_ok_and(|(sha256, _)| sha256 == scanned.sha256),
    }
}

/// Fetches the store's current version of a document over the mount's copy,
/// with the time it was written as the file's modification time.
async fn pull(dir: &Path, doc: &CurrentDoc) -> Result<(), String> {
    let path = validate_path(&doc.path).map_err(|error| error.to_string())?;
    let url = doc
        .url
        .as_deref()
        .ok_or("the store answered no URL for it")?;
    let url = url::Url::parse(url).map_err(|error| error.to_string())?;
    let target = dir.join(&path);
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    let mut remaining = MAX_DOC_BYTES as u64;
    let deadline = tokio::time::Instant::now() + SYNC_REQUEST_TIMEOUT;
    crate::inputs::download(sync_client(), &url, &target, &mut remaining, deadline)
        .await
        .map_err(|error| error.to_string())?;
    crate::inputs::set_modified(&target, doc.modified);
    Ok(())
}

/// Syncs the memory stores every `intervalSecs` and once more on shutdown (§11c.3).
pub async fn run(syncer: MemoryHandle, shutdown: CancellationToken) {
    let interval = syncer.lock().await.interval();
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick fires at once: edits the agent made before the sidecar
    // came up are written back without waiting an interval.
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
///
/// The engine execs this through `Backend::exec_in_sidecar` at task and turn
/// end and before a session snapshot, and parses the single JSON line on
/// stdout; logs go to stderr and the exit code is 0 unless the grants could
/// not be loaded. A pod without memory mounts prints an all-zero line.
pub async fn sync_command(args: &[String]) -> Result<(), Error> {
    let config = SidecarConfig::load(parse_grants_arg(args)?.as_deref())?;
    let result = match config.grants.memory {
        // The pod's own syncer holds the baseline as it moved; a one-shot
        // syncer only knows the launch baseline and replaces as before.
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

/// Asks the pod's running sidecar to sync now through its local port
/// ([`serve_sync`]); `None` when it cannot answer.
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

/// Answers `POST /memory/sync` on the readiness port: one sync by the pod's
/// syncer, as the `memory-sync` command prints it (§11c.3).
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

/// `--grants <path>`, else the default grants path; anything else is refused.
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

/// One hashed document a mount walk found.
struct DocState {
    /// Lowercase hex sha256 of the body.
    sha256: String,
    /// The body's size, in bytes.
    size_bytes: i64,
}

impl DocState {
    /// This content as the baseline entry of `path`.
    fn baseline(&self, path: &str) -> BaselineDoc {
        BaselineDoc {
            path: path.to_owned(),
            sha256: self.sha256.clone(),
            size_bytes: self.size_bytes,
        }
    }
}

/// What one walk of a mount directory found (§11c.3).
#[derive(Default)]
struct Scan {
    /// The hashable documents, keyed by their store-relative path.
    files: BTreeMap<String, DocState>,
    /// Paths of regular files that exist but were refused: a name that is no
    /// valid document path, a body over [`MAX_DOC_BYTES`], or an unreadable
    /// file. They are kept so a refused file never counts as deleted.
    refused: BTreeSet<String>,
}

/// Walks `dir` and hashes every regular file in it (§11c.3).
///
/// Symlinks and directories are skipped — a memory document is a regular
/// file only — and a file that is too large, unreadable or not a valid
/// document path is counted as refused and logged.
fn scan_mount(dir: &Path) -> Result<Scan, String> {
    let mut scan = Scan::default();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(current) = pending.pop() {
        for entry in std::fs::read_dir(&current).map_err(|error| error.to_string())? {
            let entry = entry.map_err(|error| error.to_string())?;
            let path = entry.path();
            // DirEntry metadata does not follow symlinks: a link is never a
            // document, and a link to a directory is never walked.
            let meta = entry.metadata().map_err(|error| error.to_string())?;
            if meta.is_dir() {
                pending.push(path);
                continue;
            }
            if !meta.is_file() {
                continue;
            }
            let relative = path
                .strip_prefix(dir)
                .map_err(|error| error.to_string())?
                .to_string_lossy()
                .to_string();
            if validate_path(&relative).is_err() {
                tracing::warn!(path = %relative, "a memory mount file is not a valid document path; refusing it");
                scan.refused.insert(relative);
                continue;
            }
            if meta.len() > MAX_DOC_BYTES as u64 {
                tracing::warn!(path = %relative, bytes = meta.len(), "a memory document exceeds the {MAX_DOC_BYTES} byte cap; refusing it");
                scan.refused.insert(relative);
                continue;
            }
            match hash_file(&path) {
                Ok((sha256, size_bytes)) => {
                    scan.files.insert(
                        relative,
                        DocState {
                            sha256,
                            size_bytes: size_bytes as i64,
                        },
                    );
                }
                Err(error) => {
                    tracing::warn!(path = %relative, error = %error, "a memory document could not be read; refusing it");
                    scan.refused.insert(relative);
                }
            }
        }
    }
    Ok(scan)
}

/// Hashes a document while enforcing the cap even if it grows during a scan.
fn hash_file(path: &Path) -> std::io::Result<(String, u64)> {
    hash_document(std::fs::File::open(path)?)
}

fn hash_document(reader: impl std::io::Read) -> std::io::Result<(String, u64)> {
    use std::io::Read;
    let mut reader = reader.take(MAX_DOC_BYTES as u64 + 1);
    let mut hasher = Sha256::new();
    let mut size = 0;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        size += read as u64;
        if size > MAX_DOC_BYTES as u64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "memory document exceeds the byte cap",
            ));
        }
        hasher.update(&buffer[..read]);
    }
    Ok((hex::encode(hasher.finalize()), size))
}

/// The URL of one live key on the sidecar's own S3 proxy (§11c.3).
fn object_url(bucket: &str, key: &str) -> Result<url::Url, String> {
    let port = ports::S3;
    url::Url::parse(&format!("http://127.0.0.1:{port}/{bucket}/{key}"))
        .map_err(|error| error.to_string())
}

/// `PUT`s one document body to its live key through the S3 proxy, presenting
/// the sync's internal credential the agent process cannot use (§11c.3).
async fn put_object(url: url::Url, path: &Path, token: &str) -> Result<(), String> {
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|error| format!("reading {}: {error}", path.display()))?;
    let size = file
        .metadata()
        .await
        .map_err(|error| error.to_string())?
        .len();
    if size > MAX_DOC_BYTES as u64 {
        return Err(format!(
            "{} exceeds the {MAX_DOC_BYTES} byte cap",
            path.display()
        ));
    }
    // Bound reads to the advertised length even if the agent grows the file.
    let response = sync_client()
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

/// `DELETE`s one live key through the S3 proxy, presenting the sync's
/// internal credential (§11c.3).
async fn delete_object(url: url::Url, token: &str) -> Result<(), String> {
    let response = sync_client()
        .delete(url.clone())
        .header(crate::s3::SYNC_HEADER, token)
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

/// `POST`s one split of a mount's sync report through the API proxy, which
/// adds the task token, and reads the [`SyncSummary`] answer (§11c.3).
async fn report(
    store: &str,
    changes: &[SyncChange],
    known: Option<Vec<BaselineDoc>>,
) -> Result<SyncSummary, String> {
    let port = ports::API;
    let url = format!("http://127.0.0.1:{port}/v1/memory-stores/{store}:sync");
    let body = SyncRequest {
        changes: changes.to_vec(),
        known,
    };
    let response = sync_client()
        .post(url.as_str())
        .json(&body)
        .send()
        .await
        .map_err(|error| format!("reporting the sync of '{store}': {error}"))?;
    let status = response.status();
    if !status.is_success() {
        drop(response);
        return Err(format!("the sync report for '{store}' answered {status}"));
    }
    response
        .json::<SyncSummary>()
        .await
        .map_err(|error| format!("the sync report for '{store}' answered no summary: {error}"))
}

/// The HTTP client the sync's uploads, deletes and reports share: loopback
/// only, and every request bounded by [`SYNC_REQUEST_TIMEOUT`].
fn sync_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::LazyLock<reqwest::Client> = std::sync::LazyLock::new(|| {
        reqwest::Client::builder()
            .timeout(SYNC_REQUEST_TIMEOUT)
            .build()
            .expect("the sync client builds")
    });
    &CLIENT
}

/// The HTTP client the built-in endpoint's searches share; loopback only.
fn http_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::LazyLock<reqwest::Client> =
        std::sync::LazyLock::new(reqwest::Client::new);
    &CLIENT
}

/// Answers one `POST /daimyo/mcp` request: the built-in Streamable-HTTP MCP
/// server of the pod (§11c.3).
///
/// Every answer is `application/json` (no SSE) and there is no session to
/// keep; notifications are answered 202 with an empty body.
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

/// Decides one JSON-RPC message; `None` is a notification, answered 202.
async fn answer(grants: &GrantsFile, ask: &AskState, message: &Value) -> Option<Value> {
    if !message.is_object() {
        return Some(error_reply(
            Value::Null,
            INVALID_REQUEST,
            "the built-in server answers single JSON-RPC requests only",
        ));
    }
    let Some(id) = message.get("id").filter(|id| !id.is_null()).cloned() else {
        // Without an id the message is a notification —
        // `notifications/initialized` and its kind — which Streamable-HTTP
        // answers 202 with an empty body.
        return None;
    };
    let params = message.get("params").cloned().unwrap_or(Value::Null);
    match message.get("method").and_then(Value::as_str) {
        Some("initialize") => Some(ok_reply(id, initialize(&params))),
        Some("ping") => Some(ok_reply(id, json!({}))),
        Some("tools/list") => Some(ok_reply(
            id,
            json!({ "tools": tools(grants.memory.as_ref()) }),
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

/// The `initialize` answer: the built-in server's name and capabilities.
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

/// The `tools/list` answer: `memory_search` and `recall_search` when a store
/// is mounted, then `ask_user`.
fn tools(memory: Option<&MemorySync>) -> Vec<Value> {
    let mut tools = Vec::new();
    if !stores(memory).is_empty() {
        tools.push(json!({
        "name": SEARCH_TOOL,
        "description": "Searches what is known about the person you are working for: the memory stores mounted in this pod and your past conversations with them. 'items' are memory documents, best first (with no 'store' and several mounts, every mount merged by score): open one to read it whole. 'conversations' are passages of what was said, each with when. Search here before you say you do not know something about them.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": { "type": "string", "description": "What to search for." },
                "store": { "type": "string", "description": "The mounted store to search; defaults to the single mount." },
                "limit": { "type": "integer", "description": "Most hits to return." },
            },
            "required": ["query"],
            "additionalProperties": false,
        },
        "annotations": { "readOnlyHint": true, "idempotentHint": true },
        }));
        tools.push(json!({
        "name": RECALL_TOOL,
        "description": "Searches your past conversations with the person you are working for, and nothing else: what they said and what was answered, by you or by another agent that shares this memory. memory_search already returns the best few passages; use this one for more of them or for a span of dates. Each hit is a passage with when it was said.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": { "type": "string", "description": "What to look for, as a question or as words." },
                "limit": { "type": "integer", "description": "Most passages to return (default 8, at most 20)." },
                "since": { "type": "string", "description": "Only what was said on or after this date (2026-11-01) or RFC 3339 time." },
                "until": { "type": "string", "description": "Only what was said before this date or time." },
            },
            "required": ["query"],
            "additionalProperties": false,
        },
        "annotations": { "readOnlyHint": true, "idempotentHint": true },
        }));
    }
    tools.push(crate::ask::tool());
    tools
}

/// The stores the pod mounts, in grants-file order.
fn stores(memory: Option<&MemorySync>) -> Vec<&str> {
    memory
        .map(|memory| {
            memory
                .mounts
                .iter()
                .map(|mount| mount.store.as_str())
                .collect()
        })
        .unwrap_or_default()
}

/// Answers one `tools/call` of `ask_user` or `memory_search` (§11c.3).
///
/// The store is the `store` argument, else the single mounted store, else —
/// with several mounts and no argument — every mount merged by score. A tool
/// failure is an `isError` result, as MCP wants it; only a malformed call is
/// a JSON-RPC error.
async fn tool_call(grants: &GrantsFile, ask: &AskState, id: Value, params: &Value) -> Value {
    let name = params.get("name").and_then(Value::as_str).unwrap_or("");
    if name == crate::ask::TOOL {
        return match crate::ask::call(ask, &grants.workload, params.get("arguments")).await {
            Ok((text, is_error)) => ok_reply(
                id,
                json!({ "content": [{ "type": "text", "text": text }], "isError": is_error }),
            ),
            Err(message) => error_reply(id, INVALID_PARAMS, message),
        };
    }
    let memory = grants.memory.as_ref();
    if name == RECALL_TOOL {
        return recall_call(id, params.get("arguments")).await;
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
        Some(value) if value.is_u64() => Some(value.clone()),
        Some(_) => {
            return error_reply(
                id,
                INVALID_PARAMS,
                format!("'{SEARCH_TOOL}' wants an integer 'limit' argument"),
            );
        }
    };
    let mounted = stores(memory);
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
    // The documents and what was said are searched at once: an agent reaches
    // for this tool, and the documents alone held under half of the lasting
    // facts a person had stated (see `SAID_HITS`).
    let (documents, said) = tokio::join!(
        search(&targets, query, limit.as_ref()),
        conversations(query)
    );
    match documents {
        Ok(body) => ok_reply(
            id,
            json!({
                "content": [{ "type": "text", "text": with_conversations(body, said) }],
                "isError": false,
            }),
        ),
        Err(error) => ok_reply(
            id,
            json!({ "content": [{ "type": "text", "text": error }], "isError": true }),
        ),
    }
}

/// How many passages of past conversations `memory_search` answers with,
/// beside the documents.
///
/// Measured 2026-11-24 on one person's history. Of 89 lasting facts the
/// person had stated, the index and the two best documents of a search held
/// 40, the eight best recall passages 77, and the two together 83: an agent
/// that searched the documents alone missed half. Of 213 questions about
/// what was said, a passage with the answer was among the first four for
/// 93% and among the first eight for 95%, so four carry nearly all of it at
/// half the text.
const SAID_HITS: u64 = 4;

/// The passages of past conversations that answer `query` (§11c.3), for
/// `memory_search`: the recall route's `items`. A search that fails, as it
/// does for a task that may not recall, is logged and answers none: the
/// documents are still worth returning.
async fn conversations(query: &str) -> Vec<Value> {
    let port = ports::API;
    let url = format!("http://127.0.0.1:{port}/v1/recall:search");
    let body = json!({ "query": query, "limit": SAID_HITS });
    match search_one(&url, &body).await {
        Ok(text) => serde_json::from_str::<Value>(&text)
            .ok()
            .and_then(|value| value.get("items")?.as_array().cloned())
            .unwrap_or_default(),
        Err(error) => {
            tracing::debug!(error = %error, "memory_search answers without conversations");
            Vec::new()
        }
    }
}

/// A `:search` answer with `conversations` beside its `items`. An answer
/// that is no JSON object, or a search that found nothing said, is returned
/// as it came.
fn with_conversations(body: String, said: Vec<Value>) -> String {
    if said.is_empty() {
        return body;
    }
    match serde_json::from_str::<Value>(&body) {
        Ok(Value::Object(mut answer)) => {
            answer.insert("conversations".to_owned(), Value::Array(said));
            serde_json::to_string(&Value::Object(answer)).unwrap_or(body)
        }
        _ => body,
    }
}

/// Answers one `tools/call` of `recall_search`: `POST`s `{query, limit?,
/// since?, until?}` to `/v1/recall:search` through the API proxy, which adds
/// the task token, and answers the API's body (§11c.3). The engine decides
/// whose conversations are read from that token, so the tool takes no
/// person and no agent.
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
    let mut body = json!({ "query": query });
    match arguments.and_then(|arguments| arguments.get("limit")) {
        None | Some(Value::Null) => {}
        Some(value) if value.is_u64() => body["limit"] = value.clone(),
        Some(_) => {
            return error_reply(
                id,
                INVALID_PARAMS,
                format!("'{RECALL_TOOL}' wants an integer 'limit' argument"),
            );
        }
    }
    for name in ["since", "until"] {
        match arguments.and_then(|arguments| arguments.get(name)) {
            None | Some(Value::Null) => {}
            Some(Value::String(value)) => body[name] = json!(value),
            Some(_) => {
                return error_reply(
                    id,
                    INVALID_PARAMS,
                    format!("'{RECALL_TOOL}' wants a string '{name}' argument"),
                );
            }
        }
    }
    let port = ports::API;
    let url = format!("http://127.0.0.1:{port}/v1/recall:search");
    match search_one(&url, &body).await {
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

/// `POST`s `{query, limit?}` to every target store's `:search` through the
/// API proxy (§11c.3).
///
/// One store returns the API's body as it answered; several stores have
/// their hit lists merged by descending score. Stores that fail are logged
/// and skipped; the call fails only when no store answered.
async fn search(stores: &[String], query: &str, limit: Option<&Value>) -> Result<String, String> {
    let mut hits: Vec<Value> = Vec::new();
    let mut answered = 0usize;
    let mut last_error = None;
    for store in stores {
        let mut body = json!({ "query": query });
        if let Some(limit) = limit {
            body["limit"] = limit.clone();
        }
        let port = ports::API;
        let url = format!("http://127.0.0.1:{port}/v1/memory-stores/{store}:search");
        match search_one(&url, &body).await {
            Ok(text) if stores.len() == 1 => return Ok(text),
            Ok(text) => {
                answered += 1;
                if let Ok(value) = serde_json::from_str::<Value>(&text)
                    && let Some(items) = value.get("items").and_then(Value::as_array)
                {
                    hits.extend(items.iter().cloned());
                }
            }
            Err(error) => {
                tracing::warn!(store = %store, error = %error, "a built-in memory search failed");
                last_error = Some(error);
            }
        }
    }
    if answered == 0 {
        return Err(last_error.unwrap_or_else(|| "no memory store answered the search".to_owned()));
    }
    hits.sort_by(|a, b| {
        let left = a.get("score").and_then(Value::as_f64).unwrap_or(0.0);
        let right = b.get("score").and_then(Value::as_f64).unwrap_or(0.0);
        right
            .partial_cmp(&left)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    serde_json::to_string(&json!({ "items": hits })).map_err(|error| error.to_string())
}

/// One `:search` call: the answer body when it succeeded, else why it failed.
async fn search_one(url: &str, body: &Value) -> Result<String, String> {
    let response = http_client()
        .post(url)
        .json(body)
        .send()
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status();
    if status.is_success() {
        response.text().await.map_err(|error| error.to_string())
    } else {
        // The API's problem document says why (a store with search off, a
        // bad query); a bare status would not.
        let detail = response
            .json::<Value>()
            .await
            .ok()
            .and_then(|problem| problem.get("detail")?.as_str().map(str::to_owned));
        Err(match detail {
            Some(detail) => format!("the search answered {status}: {detail}"),
            None => format!("the search answered {status}"),
        })
    }
}

/// One JSON-RPC success reply.
fn ok_reply(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

/// One JSON-RPC error reply, the shape `mcp::error_object` uses (§9.1).
fn error_reply(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message.into() },
    })
}

/// One `application/json` answer of the built-in endpoint, recorded like any
/// other proxied request (§15.4).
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
    use std::io::Read;

    #[test]
    fn document_hash_counts_actual_bytes() {
        let body = b"a memory document\n";
        let (hash, size) = hash_document(&body[..]).unwrap();
        assert_eq!(size, body.len() as u64);
        assert_eq!(hash, hex::encode(Sha256::digest(body)));
    }

    #[test]
    fn document_hash_accepts_cap_and_refuses_growth() {
        let (hash, size) = hash_document(std::io::repeat(b'x').take(MAX_DOC_BYTES as u64)).unwrap();
        assert_eq!(size, MAX_DOC_BYTES as u64);
        assert_eq!(hash.len(), 64);
        let error = hash_document(std::io::repeat(b'x')).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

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
        let error = put_object(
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
