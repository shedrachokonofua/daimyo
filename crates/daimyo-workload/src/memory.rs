//! Shared memory-store sync, built-in `memory_search` / `recall_search`, and
//! `memoryBrief` rendering (§11c.3).
//!
//! Object storage transport is abstracted behind [`MemoryObjectStore`] (with a
//! direct S3 implementation [`DirectS3Store`] backed by `object_store`) so
//! `daimyo-sidecar` can supply its loopback S3 proxy while `daimyo-molecule`
//! writes directly to S3.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use daimyo_types::memory::{
    BaselineDoc, CurrentDoc, MAX_DOC_BYTES, MAX_SYNC_CHANGES, MemoryAccess, MemoryStorage,
    MemorySync, SyncChange, SyncMount, SyncRequest, SyncSummary, validate_path,
};
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use object_store::{ClientOptions, ObjectStoreExt, PutPayload};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::api::ApiEndpoint;

/// The sync interval used when the grants file names none (§11c.3).
pub const DEFAULT_INTERVAL_SECS: u64 = 60;

/// Longest one sync request may take before failing and retrying on the next tick.
pub const SYNC_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// Built-in memory search tool name.
pub const SEARCH_TOOL: &str = "memory_search";

/// Built-in conversation recall search tool name.
pub const RECALL_TOOL: &str = "recall_search";

/// Built-in conversation recall list tool name.
pub const RECALL_LIST_TOOL: &str = "recall_list";

/// Built-in conversation recall verbatim read tool name.
pub const RECALL_READ_TOOL: &str = "recall_read";

/// Built-in conversation recall read-only SQL query tool name.
pub const RECALL_QUERY_TOOL: &str = "recall_query";

/// Content type carried by synced memory document uploads.
pub const DOC_CONTENT_TYPE: &str = "text/markdown; charset=utf-8";

/// How many passages of past conversations `memory_search` returns beside the
/// documents (measured 2026-11-24: 4 passages capture 93% of stated facts at
/// half the text of 8).
const SAID_HITS: u64 = 4;

const MAX_LISTED: usize = 40;
const MAX_WALKED: usize = 5000;
const INDEX_FILE: &str = "MEMORY.md";
const INDEX_MAX_LINES: usize = 200;
const INDEX_MAX_BYTES: usize = 25 * 1024;
const JOURNAL_DIR: &str = "journal";
const JOURNALS_GIVEN: usize = 3;
const JOURNAL_MAX_LINES: usize = 150;
const JOURNAL_MAX_BYTES: usize = 12 * 1024;
const GIVEN_AGAIN_AFTER_TURNS: usize = 30;

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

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
    /// their changes are retried by the next sync.
    pub failed: u64,
    /// Reported documents the store had changed since the mount's copy
    /// started: recorded as a merge of both, or, for a deletion, kept.
    #[serde(default)]
    pub merged: u64,
    /// Documents brought into the mount from the store (new, merged, or
    /// deleted documents removed from the mount).
    #[serde(default)]
    pub pulled: u64,
}

/// Object-storage backend used by [`MemorySyncer`] to upload and delete live
/// document bodies in the org bucket.
pub trait MemoryObjectStore: Send + Sync {
    /// Uploads the document file at `path` to `bucket`/`key`.
    fn put_object(
        &self,
        bucket: &str,
        key: &str,
        path: &Path,
    ) -> impl Future<Output = Result<(), String>> + Send;

    /// Deletes the live document at `bucket`/`key`.
    fn delete_object(
        &self,
        bucket: &str,
        key: &str,
    ) -> impl Future<Output = Result<(), String>> + Send;
}

/// Direct S3 object-storage backend backed by `object_store::aws::AmazonS3`.
pub struct DirectS3Store<'a> {
    storage: Option<&'a MemoryStorage>,
}

impl<'a> DirectS3Store<'a> {
    /// Creates a direct S3 backend from the optional `MemoryStorage` section of
    /// a grants file. Missing storage fails lazily only when an upload/delete
    /// is actually needed.
    pub fn new(storage: Option<&'a MemoryStorage>) -> Self {
        Self { storage }
    }

    fn build(&self, bucket: &str) -> Result<object_store::aws::AmazonS3, String> {
        let storage = self
            .storage
            .ok_or_else(|| "memory sync has no S3 storage credential".to_owned())?;
        let client_options = ClientOptions::new()
            .with_allow_http(true)
            .with_timeout(SYNC_REQUEST_TIMEOUT);
        AmazonS3Builder::new()
            .with_endpoint(storage.endpoint.as_str().trim_end_matches('/'))
            .with_bucket_name(bucket)
            .with_access_key_id(&storage.access_key_id)
            .with_secret_access_key(storage.secret_access_key.expose())
            .with_region(&storage.region)
            .with_virtual_hosted_style_request(false)
            .with_client_options(client_options)
            .build()
            .map_err(|err| format!("building S3 client: {err}"))
    }
}

impl MemoryObjectStore for DirectS3Store<'_> {
    async fn put_object(&self, bucket: &str, key: &str, path: &Path) -> Result<(), String> {
        let meta = tokio::fs::metadata(path)
            .await
            .map_err(|e| format!("stat {}: {e}", path.display()))?;
        if meta.len() > MAX_DOC_BYTES as u64 {
            return Err(format!(
                "{} exceeds the {MAX_DOC_BYTES} byte cap",
                path.display()
            ));
        }
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|e| format!("reading {}: {e}", path.display()))?;
        if bytes.len() > MAX_DOC_BYTES {
            return Err(format!(
                "{} exceeds the {MAX_DOC_BYTES} byte cap",
                path.display()
            ));
        }
        let store = self.build(bucket)?;
        let object_path = ObjectPath::from(key);
        store
            .put(&object_path, PutPayload::from(bytes))
            .await
            .map_err(|e| format!("S3 PUT {key}: {e}"))?;
        Ok(())
    }

    async fn delete_object(&self, bucket: &str, key: &str) -> Result<(), String> {
        let store = self.build(bucket)?;
        let object_path = ObjectPath::from(key);
        match store.delete(&object_path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(format!("S3 DELETE {key}: {e}")),
        }
    }
}

/// Tracks per-store baselines and syncs `write` mounts against object storage
/// and the Daimyo API.
pub struct MemorySyncer {
    baselines: HashMap<String, HashMap<String, BaselineDoc>>,
    merge_aware: bool,
    client: reqwest::Client,
}

impl MemorySyncer {
    /// Creates a new syncer. Set `merge_aware = true` for long-lived syncers
    /// that track live baselines across ticks, or `false` for one-shot syncers
    /// that only know the launch baseline.
    pub fn new(merge_aware: bool) -> Self {
        Self {
            baselines: HashMap::new(),
            merge_aware,
            client: sync_client(),
        }
    }

    /// Seeds baselines for any newly attached `write` mount not yet tracked.
    pub fn seed_baselines(&mut self, memory: &MemorySync) {
        for mount in &memory.mounts {
            if mount.access.is_write() && !self.baselines.contains_key(&mount.store) {
                self.baselines.insert(
                    mount.store.clone(),
                    mount
                        .baseline
                        .iter()
                        .map(|doc| (doc.path.clone(), doc.clone()))
                        .collect(),
                );
            }
        }
    }

    /// Effective sync interval for `memory` (`intervalSecs` or
    /// [`DEFAULT_INTERVAL_SECS`]).
    pub fn interval_for(memory: Option<&MemorySync>) -> Duration {
        let seconds = memory
            .map(|m| m.interval_secs)
            .unwrap_or(DEFAULT_INTERVAL_SECS);
        Duration::from_secs(if seconds == 0 {
            DEFAULT_INTERVAL_SECS
        } else {
            seconds
        })
    }

    /// Syncs every `write` mount in `memory` once against `api` and `objects`,
    /// resolving each mount's host directory via `dir_for`.
    ///
    /// Failures are per mount and never fatal: a failed mount keeps its
    /// baseline and retries on the next sync.
    pub async fn sync_once<S, F>(
        &mut self,
        memory: &MemorySync,
        api: &ApiEndpoint,
        objects: &S,
        dir_for: F,
    ) -> SyncResult
    where
        S: MemoryObjectStore,
        F: Fn(&SyncMount) -> Result<PathBuf, String>,
    {
        self.seed_baselines(memory);
        let mut result = SyncResult::default();
        for mount in &memory.mounts {
            if !mount.access.is_write() {
                continue;
            }
            result.mounts += 1;
            if let Err(error) = self
                .sync_mount(memory, mount, api, objects, &dir_for, &mut result)
                .await
            {
                result.failed += 1;
                tracing::warn!(store = %mount.store, error = %error, "a memory sync failed; the next one retries");
            }
        }
        result
    }

    async fn sync_mount<S, F>(
        &mut self,
        memory: &MemorySync,
        mount: &SyncMount,
        api: &ApiEndpoint,
        objects: &S,
        dir_for: &F,
        result: &mut SyncResult,
    ) -> Result<(), String>
    where
        S: MemoryObjectStore,
        F: Fn(&SyncMount) -> Result<PathBuf, String>,
    {
        let dir = dir_for(mount)?;
        if !dir.is_dir() {
            // Without the directory every baseline document would look
            // removed and empty the live store: a missing mount is a host
            // fault, never an edit.
            return Err(format!("{} is not a directory", dir.display()));
        }
        let scan = scan_mount(&dir)?;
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

        for change in &changes {
            let key = format!("{}{}", mount.prefix, change.path);
            if change.deleted {
                objects.delete_object(&memory.bucket, &key).await?;
                result.deleted += 1;
            } else {
                objects
                    .put_object(&memory.bucket, &key, &dir.join(&change.path))
                    .await?;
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
            let summary = report(&self.client, api, &mount.store, chunk, known.clone()).await?;
            result.versions += summary.versions;
            result.unchanged += summary.unchanged;
            result.refused += summary.refused;
            result.merged += summary.merged;
            current = summary.current;
        }
        let next = match current {
            Some(current) => reconcile(&self.client, &dir, &scan, &baseline, current, result).await,
            None => scanned_baseline(&scan, &baseline),
        };
        self.baselines.insert(mount.store.clone(), next);
        Ok(())
    }
}

/// Shared reqwest client bounded by [`SYNC_REQUEST_TIMEOUT`].
pub fn sync_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(SYNC_REQUEST_TIMEOUT)
        .build()
        .expect("the memory sync client builds")
}

/// One hashed document a mount walk found.
struct DocState {
    sha256: String,
    size_bytes: i64,
}

impl DocState {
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
    files: BTreeMap<String, DocState>,
    refused: BTreeSet<String>,
}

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

fn hash_file(path: &Path) -> std::io::Result<(String, u64)> {
    hash_document(std::fs::File::open(path)?)
}

/// Streams and SHA-256 hashes a document while enforcing [`MAX_DOC_BYTES`]
/// even if the file grows while being read.
pub fn hash_document(reader: impl std::io::Read) -> std::io::Result<(String, u64)> {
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
        // A refused file is still there: skipping it must not delete its live document.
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

async fn reconcile(
    client: &reqwest::Client,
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
            match pull(client, dir, &doc).await {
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
        // The local copy stays: its baseline is the version it grew from.
        if let Some(local) = local {
            next.insert(doc.path.clone(), local.baseline(&doc.path));
        }
    }
    for (path, local) in &scan.files {
        if live.contains(path) {
            continue;
        }
        let Some(base) = baseline.get(path) else {
            // New here and not in the store: the engine refused it; retry next sync.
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

fn untouched(dir: &Path, path: &str, scanned: Option<&DocState>) -> bool {
    let file = dir.join(path);
    match scanned {
        None => !file.exists(),
        Some(scanned) => hash_file(&file).is_ok_and(|(sha256, _)| sha256 == scanned.sha256),
    }
}

struct TempFile(PathBuf);

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Sets a file's modification time to `unix_secs`, best effort.
pub fn set_modified(target: &Path, unix_secs: i64) {
    let Ok(secs) = u64::try_from(unix_secs) else {
        return;
    };
    let time = UNIX_EPOCH + Duration::from_secs(secs);
    let result = std::fs::File::options()
        .write(true)
        .open(target)
        .and_then(|file| file.set_modified(time));
    if let Err(error) = result {
        tracing::warn!(%error, path = %target.display(), "a fetched file kept its download time");
    }
}

async fn pull(client: &reqwest::Client, dir: &Path, doc: &CurrentDoc) -> Result<(), String> {
    use futures_util::StreamExt;
    use tokio::io::AsyncWriteExt;

    let path = validate_path(&doc.path).map_err(|error| error.to_string())?;
    let url = doc
        .url
        .as_deref()
        .ok_or("the store answered no URL for it")?;
    let url = url::Url::parse(url).map_err(|error| error.to_string())?;
    let target = dir.join(&path);
    let parent = target.parent().ok_or("memory document has no parent")?;
    std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;

    let response = client
        .get(url)
        .send()
        .await
        .map_err(|error| error.without_url().to_string())?;
    if !response.status().is_success() {
        return Err(format!("fetching memory document: {}", response.status()));
    }
    let limit = MAX_DOC_BYTES as u64;
    if response.content_length().is_some_and(|len| len > limit) {
        return Err("memory document exceeds the byte cap".to_owned());
    }

    let (temp, std_file) = loop {
        let seq = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".daimyo-mem-{}-{seq}.tmp", std::process::id()));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(file) => break (TempFile(candidate), file),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err.to_string()),
        }
    };
    let mut file = tokio::fs::File::from_std(std_file);
    let mut stream = response.bytes_stream();
    let mut written = 0u64;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| error.without_url().to_string())?;
        written = written.saturating_add(chunk.len() as u64);
        if written > limit {
            return Err("memory document exceeds the byte cap".to_owned());
        }
        file.write_all(&chunk)
            .await
            .map_err(|error| error.to_string())?;
    }
    file.flush().await.map_err(|error| error.to_string())?;
    drop(file);
    std::fs::rename(&temp.0, &target).map_err(|error| error.to_string())?;
    set_modified(&target, doc.modified);
    Ok(())
}

async fn report(
    client: &reqwest::Client,
    api: &ApiEndpoint,
    store: &str,
    changes: &[SyncChange],
    known: Option<Vec<BaselineDoc>>,
) -> Result<SyncSummary, String> {
    let body = SyncRequest {
        changes: changes.to_vec(),
        known,
    };
    let response = api
        .post(client, &format!("v1/memory-stores/{store}:sync"))?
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

// ---------------------------------------------------------------------------
// Built-in `memory_search` & `recall_search`
// ---------------------------------------------------------------------------

/// The mounted store names in grants-file order.
pub fn stores(memory: Option<&MemorySync>) -> Vec<&str> {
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

/// Canonical MCP `tools/list` entry for `memory_search`.
pub fn memory_search_tool() -> Value {
    json!({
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
    })
}

/// Canonical MCP `tools/list` entry for `recall_search`.
pub fn recall_search_tool() -> Value {
    json!({
        "name": RECALL_TOOL,
        "description": "Searches past conversations and tool summaries within your authorized memory circle. Returns ranked passages with timestamps, turn numbers, and compact `conv:<id>#t<n>` refs you can pass to `recall_read`. Supports optional date, agent, conversation, and tool filters.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": { "type": "string", "description": "What to look for, as a question or keywords." },
                "limit": { "type": "integer", "description": "Most passages to return (default 8, at most 20)." },
                "since": { "type": "string", "description": "Only turns ending on or after this date (YYYY-MM-DD) or RFC 3339 time." },
                "until": { "type": "string", "description": "Only turns ending before this date or time." },
                "agent": { "type": "string", "description": "Optional agent name filter within your authorized circle." },
                "conversation": { "type": "string", "description": "Optional conversation id (or conv:<id>) to search within." },
                "tool": { "type": "string", "description": "Optional tool name filter (only turns that invoked this tool)." },
            },
            "required": ["query"],
            "additionalProperties": false,
        },
        "annotations": { "readOnlyHint": true, "idempotentHint": true },
    })
}

/// Canonical MCP `tools/list` entry for `recall_list`.
pub fn recall_list_tool() -> Value {
    json!({
        "name": RECALL_LIST_TOOL,
        "description": "Lists past conversations within your authorized memory circle (newest first), or returns grouped rollup counts when `groupBy` is set (`agent`, `day`, or `tool`). Use this to discover conversation IDs for `recall_read` or summarize activity across time, agents, or tools.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "since": { "type": "string", "description": "Only conversations ending on or after this date (YYYY-MM-DD) or RFC 3339 time." },
                "until": { "type": "string", "description": "Only conversations ending before this date or time." },
                "agent": { "type": "string", "description": "Optional agent name filter within your authorized circle." },
                "tool": { "type": "string", "description": "Optional tool name filter (only conversations that invoked this tool)." },
                "status": { "type": "string", "enum": ["ok", "error"], "description": "Optional status filter (`ok` or `error`)." },
                "limit": { "type": "integer", "description": "Maximum conversations or groups to return (default 20, max 100)." },
                "groupBy": { "type": "string", "enum": ["agent", "day", "tool"], "description": "Optional rollup grouping dimension instead of listing individual conversations." },
            },
            "additionalProperties": false,
        },
        "annotations": { "readOnlyHint": true, "idempotentHint": true },
    })
}

/// Canonical MCP `tools/list` entry for `recall_read`.
pub fn recall_read_tool() -> Value {
    json!({
        "name": RECALL_READ_TOOL,
        "description": "Reads verbatim turns of one authorized past conversation (accepts a bare conversation id or `conv:<id>#t<n>` ref), including scrubbed and fenced historical tool calls/results when `includeTools` is true.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "conversation": { "type": "string", "description": "Conversation id (session id, standalone task id, or `conv:<id>`)." },
                "fromTurn": { "type": "integer", "minimum": 1, "description": "1-based starting turn number (inclusive). Default 1." },
                "toTurn": { "type": "integer", "minimum": 1, "description": "1-based ending turn number (inclusive)." },
                "includeTools": { "type": "boolean", "description": "Whether to include scrubbed & fenced tool calls/results (default true)." },
            },
            "required": ["conversation"],
            "additionalProperties": false,
        },
        "annotations": { "readOnlyHint": true, "idempotentHint": true },
    })
}

/// Canonical MCP `tools/list` entry for `recall_query`.
pub fn recall_query_tool() -> Value {
    json!({
        "name": RECALL_QUERY_TOOL,
        "description": "Runs a single read-only Postgres SELECT query directly across your full authorized recall history (no snapshot cap). Tables: `conversations(conversation, kind, agent, started_at, ended_at, turn_count)`, `turns(conversation, kind, task_id, turn_seq, agent, at, text)`, `tool_calls(conversation, task_id, turn_seq, call_index, agent, at, tool_name, ok, args_summary, result_summary)`. Supports full-text search `fts([col,] 'query')`, `fts_rank([col,] 'query')`, `snippet(col, 'query')`, trigram substring `ILIKE` & `fuzzy(col, 'term')`, pgvector `semantic_score([task_id,] 'natural language query')`, window functions (`ROW_NUMBER`, `LAG`, `LEAD`, `OVER`), CTEs, JOINs, `GROUP BY`, `FILTER`, `DISTINCT ON`, `DATE_TRUNC`, `INTERVAL`, and regex (`~*`). Output capped at 2000 rows, 240 KiB, and 2s timeout (use LIMIT/OFFSET to paginate).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "sql": { "type": "string", "description": "A single read-only Postgres SELECT statement." },
                "since": { "type": "string", "description": "Optional start of time window (YYYY-MM-DD or RFC 3339)." },
                "until": { "type": "string", "description": "Optional end of time window (YYYY-MM-DD or RFC 3339)." },
            },
            "required": ["sql"],
            "additionalProperties": false,
        },
        "annotations": { "readOnlyHint": true, "idempotentHint": true },
    })
}

/// Optional filter parameters for [`search_recall`].
#[derive(Clone, Copy, Debug, Default)]
pub struct RecallSearchParams<'a> {
    /// Most passages to return.
    pub limit: Option<u64>,
    /// Start of date/time window.
    pub since: Option<&'a str>,
    /// End of date/time window.
    pub until: Option<&'a str>,
    /// Optional agent name filter.
    pub agent: Option<&'a str>,
    /// Optional conversation id filter.
    pub conversation: Option<&'a str>,
    /// Optional tool name filter.
    pub tool: Option<&'a str>,
}

/// Optional parameters for [`list_recall`].
#[derive(Clone, Copy, Debug, Default)]
pub struct RecallListParams<'a> {
    /// Start of date/time window.
    pub since: Option<&'a str>,
    /// End of date/time window.
    pub until: Option<&'a str>,
    /// Optional agent filter.
    pub agent: Option<&'a str>,
    /// Optional tool filter.
    pub tool: Option<&'a str>,
    /// Optional status filter (`ok` or `error`).
    pub status: Option<&'a str>,
    /// Maximum conversations or groups to return.
    pub limit: Option<u64>,
    /// Optional rollup grouping (`agent`, `day`, `tool`).
    pub group_by: Option<&'a str>,
}

/// Searches `stores` and past conversations in parallel, merging multi-store
/// document hits by descending score and attaching `conversations` when found.
pub async fn search_memory(
    client: &reqwest::Client,
    api: &ApiEndpoint,
    stores: &[String],
    query: &str,
    limit: Option<u64>,
) -> Result<String, String> {
    let (documents, said) = tokio::join!(
        search_stores(client, api, stores, query, limit),
        search_conversations_for_memory(client, api, query),
    );
    documents.map(|body| with_conversations(body, said))
}

/// Searches past conversations via `POST /v1/recall:search`.
pub async fn search_recall(
    client: &reqwest::Client,
    api: &ApiEndpoint,
    query: &str,
    params: RecallSearchParams<'_>,
) -> Result<String, String> {
    let mut body = json!({ "query": query });
    if let Some(limit) = params.limit {
        body["limit"] = json!(limit);
    }
    if let Some(since) = params.since {
        body["since"] = json!(since);
    }
    if let Some(until) = params.until {
        body["until"] = json!(until);
    }
    if let Some(agent) = params.agent {
        body["agent"] = json!(agent);
    }
    if let Some(conversation) = params.conversation {
        body["conversation"] = json!(conversation);
    }
    if let Some(tool) = params.tool {
        body["tool"] = json!(tool);
    }
    search_one(client, api, "v1/recall:search", &body).await
}

/// Lists past conversations (or grouped rollups) via `POST /v1/recall:list`.
pub async fn list_recall(
    client: &reqwest::Client,
    api: &ApiEndpoint,
    params: RecallListParams<'_>,
) -> Result<String, String> {
    let mut body = json!({});
    if let Some(since) = params.since {
        body["since"] = json!(since);
    }
    if let Some(until) = params.until {
        body["until"] = json!(until);
    }
    if let Some(agent) = params.agent {
        body["agent"] = json!(agent);
    }
    if let Some(tool) = params.tool {
        body["tool"] = json!(tool);
    }
    if let Some(status) = params.status {
        body["status"] = json!(status);
    }
    if let Some(limit) = params.limit {
        body["limit"] = json!(limit);
    }
    if let Some(group_by) = params.group_by {
        body["groupBy"] = json!(group_by);
    }
    search_one(client, api, "v1/recall:list", &body).await
}

/// Reads verbatim turns of one conversation via `POST /v1/recall:read`.
pub async fn read_recall(
    client: &reqwest::Client,
    api: &ApiEndpoint,
    conversation: &str,
    from_turn: Option<u64>,
    to_turn: Option<u64>,
    include_tools: Option<bool>,
) -> Result<String, String> {
    let mut body = json!({ "conversation": conversation });
    if let Some(from_turn) = from_turn {
        body["fromTurn"] = json!(from_turn);
    }
    if let Some(to_turn) = to_turn {
        body["toTurn"] = json!(to_turn);
    }
    if let Some(include_tools) = include_tools {
        body["includeTools"] = json!(include_tools);
    }
    search_one(client, api, "v1/recall:read", &body).await
}

/// Runs a read-only SQL query over the caller's authorized recall history via `POST /v1/recall:query`.
pub async fn query_recall(
    client: &reqwest::Client,
    api: &ApiEndpoint,
    sql: &str,
    since: Option<&str>,
    until: Option<&str>,
) -> Result<String, String> {
    let mut body = json!({ "sql": sql });
    if let Some(since) = since {
        body["since"] = json!(since);
    }
    if let Some(until) = until {
        body["until"] = json!(until);
    }
    search_one(client, api, "v1/recall:query", &body).await
}

async fn search_stores(
    client: &reqwest::Client,
    api: &ApiEndpoint,
    stores: &[String],
    query: &str,
    limit: Option<u64>,
) -> Result<String, String> {
    let mut hits: Vec<Value> = Vec::new();
    let mut answered = 0usize;
    let mut last_error = None;
    for store in stores {
        let mut body = json!({ "query": query });
        if let Some(limit) = limit {
            body["limit"] = json!(limit);
        }
        let path = format!("v1/memory-stores/{store}:search");
        match search_one(client, api, &path, &body).await {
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

async fn search_conversations_for_memory(
    client: &reqwest::Client,
    api: &ApiEndpoint,
    query: &str,
) -> Vec<Value> {
    let body = json!({ "query": query, "limit": SAID_HITS });
    match search_one(client, api, "v1/recall:search", &body).await {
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

async fn search_one(
    client: &reqwest::Client,
    api: &ApiEndpoint,
    rel_path: &str,
    body: &Value,
) -> Result<String, String> {
    let response = api
        .post(client, rel_path)?
        .json(body)
        .send()
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status();
    if status.is_success() {
        response.text().await.map_err(|error| error.to_string())
    } else {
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

// ---------------------------------------------------------------------------
// `memoryBrief` rendering
// ---------------------------------------------------------------------------

/// One mounted memory store as seen by [`render_memory_brief`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BriefMount {
    /// Guest path shown to the model (e.g. `/memory/personal`).
    pub guest_path: String,
    /// Host directory holding the store's files.
    pub host_dir: PathBuf,
    /// Read vs. write access.
    pub access: MemoryAccess,
}

/// Tracks when each `MEMORY.md` / `journal/*.md` file was last shown in full.
#[derive(Clone, Debug, Default)]
pub struct IndexShown {
    entries: HashMap<String, ShownEntry>,
}

#[derive(Clone, Debug)]
struct ShownEntry {
    modified_ms: i64,
    turns_ago: usize,
}

#[derive(Clone, Debug)]
struct MemoryFile {
    path: String,
    modified_ms: i64,
    description: Option<String>,
}

/// Maximum byte length of a frontmatter `description:` shown in the memory brief.
const MAX_FRONTMATTER_DESC_CHARS: usize = 150;
/// Only inspect the opening bytes of a markdown file when reading frontmatter.
const MAX_FRONTMATTER_READ_BYTES: usize = 2048;

/// Reads a single-line `description:` field from optional YAML frontmatter
/// (`---\n...\n---`) at the start of a markdown file.
fn frontmatter_description(path: &Path) -> Option<String> {
    if path.extension().and_then(|e| e.to_str()) != Some("md") {
        return None;
    }
    let mut file = std::fs::File::open(path).ok()?;
    let mut buf = [0u8; MAX_FRONTMATTER_READ_BYTES];
    let n = std::io::Read::read(&mut file, &mut buf).ok()?;
    let head = std::str::from_utf8(&buf[..n]).ok()?;
    parse_frontmatter_description(head)
}

fn parse_frontmatter_description(text: &str) -> Option<String> {
    let rest = text
        .strip_prefix("---\n")
        .or_else(|| text.strip_prefix("---\r\n"))?;
    for raw_line in rest.lines() {
        let line = raw_line.trim_end_matches('\r');
        if line == "---" || line == "..." {
            return None;
        }
        if let Some(value) = line.strip_prefix("description:") {
            let trimmed = value.trim();
            let unquoted = trimmed
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .or_else(|| {
                    trimmed
                        .strip_prefix('\'')
                        .and_then(|s| s.strip_suffix('\''))
                })
                .unwrap_or(trimmed);
            let single_line: String = unquoted.split_whitespace().collect::<Vec<_>>().join(" ");
            if single_line.is_empty() {
                return None;
            }
            let capped: String = single_line
                .chars()
                .take(MAX_FRONTMATTER_DESC_CHARS)
                .collect();
            return Some(capped);
        }
    }
    None
}

/// Renders the `[Your memory: ...]` block prepended to a turn prompt when one
/// or more memory stores are attached. Returns `None` when `mounts` is empty.
pub fn render_memory_brief(mounts: &[BriefMount], shown: &mut IndexShown) -> Option<String> {
    if mounts.is_empty() {
        return None;
    }
    let mut sections = Vec::with_capacity(mounts.len());
    let mut given = Vec::new();
    for mount in mounts {
        let access_label = match mount.access {
            MemoryAccess::Write => "you can write it",
            MemoryAccess::Read => "read-only",
        };
        let heading = format!("{}/ ({access_label})", mount.guest_path);
        let files = walk_memory_files(&mount.host_dir);
        collect_given_sections(mount, &files, shown, &mut given);
        let lines = store_lines(&files);
        if lines.is_empty() {
            sections.push(format!("{heading}: empty"));
        } else {
            let mut block = Vec::with_capacity(lines.len() + 1);
            block.push(format!("{heading}:"));
            block.extend(lines);
            sections.push(block.join("\n"));
        }
    }
    let mut parts = Vec::with_capacity(1 + sections.len() + given.len());
    parts.push(format!(
        "[Your memory: the files in your memory stores, each with when it was last written. \
         A store's {INDEX_FILE} is its index: what is worth knowing before any file is opened and what each file holds. \
         Its {JOURNAL_DIR}/ files hold what recent conversations added and no other file holds yet, the newest things known. \
         Both are given in full below when they are new to this conversation. \
         Open the files a request touches before you answer; searching them for its words misses what they hold. \
         A line of memory is a claim with a date: what it says was true when it was written, which is not always now, \
         and a newer conversation beats an older line. Before you act on a line where a mistake would be costly, \
         open the file it comes from and check it, and when you find a line wrong, correct it in the same turn where you can write.]"
    ));
    parts.extend(sections);
    parts.extend(given);
    Some(parts.join("\n"))
}

fn walk_memory_files(root: &Path) -> Vec<MemoryFile> {
    let mut files = Vec::new();
    let mut pending = vec![String::new()];
    while let Some(rel) = pending.pop() {
        if files.len() >= MAX_WALKED {
            break;
        }
        let dir = if rel.is_empty() {
            root.to_path_buf()
        } else {
            root.join(&rel)
        };
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            let path = if rel.is_empty() {
                name
            } else {
                format!("{rel}/{name}")
            };
            let Ok(meta) = std::fs::symlink_metadata(root.join(&path)) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.is_dir() {
                pending.push(path);
            } else if meta.is_file() {
                let full_path = root.join(&path);
                let modified_ms = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);
                let description = frontmatter_description(&full_path);
                files.push(MemoryFile {
                    path,
                    modified_ms,
                    description,
                });
            }
            if files.len() >= MAX_WALKED {
                break;
            }
        }
    }
    files
}

fn format_stamp(modified_ms: i64) -> String {
    let dt = DateTime::<Utc>::from_timestamp_millis(modified_ms)
        .unwrap_or_else(|| DateTime::<Utc>::from_timestamp(0, 0).expect("epoch"));
    dt.format("%Y-%m-%d %H:%M UTC").to_string()
}

fn store_lines(files: &[MemoryFile]) -> Vec<String> {
    let mut top: Vec<&MemoryFile> = files.iter().filter(|f| !f.path.contains('/')).collect();
    top.sort_by(|a, b| {
        b.modified_ms
            .cmp(&a.modified_ms)
            .then_with(|| a.path.cmp(&b.path))
    });
    let mut folders: BTreeMap<String, Vec<&MemoryFile>> = BTreeMap::new();
    for file in files {
        if let Some(slash) = file.path.find('/') {
            folders
                .entry(file.path[..=slash].to_owned())
                .or_default()
                .push(file);
        }
    }
    let mut lines: Vec<String> = top
        .iter()
        .take(MAX_LISTED)
        .map(|f| match f.description.as_deref() {
            Some(desc) => format!(
                "- {} — {} (written {})",
                f.path,
                desc,
                format_stamp(f.modified_ms)
            ),
            None => format!("- {}, written {}", f.path, format_stamp(f.modified_ms)),
        })
        .collect();
    if top.len() > MAX_LISTED {
        lines.push(format!(
            "- {} older files not listed",
            top.len() - MAX_LISTED
        ));
    }
    for (folder, mut inside) in folders {
        inside.sort_by(|a, b| {
            b.modified_ms
                .cmp(&a.modified_ms)
                .then_with(|| a.path.cmp(&b.path))
        });
        let latest = inside[0];
        let noun = if inside.len() == 1 { "file" } else { "files" };
        lines.push(format!(
            "- {folder}: {} {noun}, last written {}",
            inside.len(),
            format_stamp(latest.modified_ms)
        ));
    }
    lines
}

fn bounded_file_text(path: &Path, max_lines: usize, max_bytes: usize) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    let trimmed = text.trim_end_matches('\n');
    let lines: Vec<&str> = trimmed.split('\n').collect();
    let mut kept = Vec::new();
    let mut bytes = 0usize;
    for line in &lines {
        bytes += line.len() + 1;
        if kept.len() == max_lines || bytes > max_bytes {
            break;
        }
        kept.push(*line);
    }
    let omitted = lines.len().saturating_sub(kept.len());
    let mut out = kept.join("\n");
    if omitted > 0 {
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&format!(
            "[{omitted} more lines are not shown; open the file for them]"
        ));
    }
    Some(out)
}

fn collect_given_sections(
    mount: &BriefMount,
    files: &[MemoryFile],
    shown: &mut IndexShown,
    out: &mut Vec<String>,
) {
    let mut candidates: Vec<(&MemoryFile, usize, usize)> = Vec::new();
    for file in files {
        if file.path == INDEX_FILE {
            candidates.push((file, INDEX_MAX_LINES, INDEX_MAX_BYTES));
        }
    }
    let mut journals: Vec<&MemoryFile> = files
        .iter()
        .filter(|f| f.path.starts_with(&format!("{JOURNAL_DIR}/")) && f.path.ends_with(".md"))
        .collect();
    journals.sort_by(|a, b| b.path.cmp(&a.path));
    journals.truncate(JOURNALS_GIVEN);
    journals.reverse();
    for file in journals {
        candidates.push((file, JOURNAL_MAX_LINES, JOURNAL_MAX_BYTES));
    }

    for (file, max_lines, max_bytes) in candidates {
        let guest_file = format!("{}/{}", mount.guest_path, file.path);
        if let Some(prev) = shown.entries.get_mut(&guest_file)
            && prev.modified_ms == file.modified_ms
            && prev.turns_ago + 1 < GIVEN_AGAIN_AFTER_TURNS
        {
            prev.turns_ago += 1;
            continue;
        }
        let Some(text) = bounded_file_text(&mount.host_dir.join(&file.path), max_lines, max_bytes)
        else {
            continue;
        };
        shown.entries.insert(
            guest_file.clone(),
            ShownEntry {
                modified_ms: file.modified_ms,
                turns_ago: 0,
            },
        );
        out.push(format!(
            "--- {guest_file}, written {} ---\n{text}\n--- end of {guest_file} ---",
            format_stamp(file.modified_ms)
        ));
    }
}

#[cfg(test)]
mod tests {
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

    #[test]
    fn frontmatter_description_parses_and_caps_safely() {
        assert_eq!(
            parse_frontmatter_description(
                "---\ndescription: \"Project architecture notes\"\n---\n# Body\n"
            )
            .as_deref(),
            Some("Project architecture notes")
        );
        assert_eq!(
            parse_frontmatter_description("# No frontmatter\ndescription: ignored\n"),
            None
        );
        let long = format!("---\ndescription: {}\n---\n", "a".repeat(200));
        assert_eq!(
            parse_frontmatter_description(&long)
                .unwrap()
                .chars()
                .count(),
            MAX_FRONTMATTER_DESC_CHARS
        );
    }

    #[test]
    fn recall_tool_schemas_expose_all_v2_filters_and_tools() {
        let search = recall_search_tool();
        assert_eq!(search["name"], RECALL_TOOL);
        let search_props = search["inputSchema"]["properties"].as_object().unwrap();
        for key in [
            "query",
            "limit",
            "since",
            "until",
            "agent",
            "conversation",
            "tool",
        ] {
            assert!(
                search_props.contains_key(key),
                "recall_search missing {key}"
            );
        }

        let list = recall_list_tool();
        assert_eq!(list["name"], RECALL_LIST_TOOL);
        let list_props = list["inputSchema"]["properties"].as_object().unwrap();
        for key in [
            "since", "until", "agent", "tool", "status", "limit", "groupBy",
        ] {
            assert!(list_props.contains_key(key), "recall_list missing {key}");
        }

        let read = recall_read_tool();
        assert_eq!(read["name"], RECALL_READ_TOOL);
        assert_eq!(read["inputSchema"]["required"], json!(["conversation"]));
        let read_props = read["inputSchema"]["properties"].as_object().unwrap();
        for key in ["conversation", "fromTurn", "toTurn", "includeTools"] {
            assert!(read_props.contains_key(key), "recall_read missing {key}");
        }

        let query = recall_query_tool();
        assert_eq!(query["name"], RECALL_QUERY_TOOL);
        assert_eq!(query["inputSchema"]["required"], json!(["sql"]));
        let query_props = query["inputSchema"]["properties"].as_object().unwrap();
        for key in ["sql", "since", "until"] {
            assert!(query_props.contains_key(key), "recall_query missing {key}");
        }
    }
}
