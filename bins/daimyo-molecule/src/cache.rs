//! Tenant-isolated local LRU warm cache under `<runs>/.cache/`.
//!
//! Caches two strictly org-partitioned classes of immutable/content-verified
//! state so cold session resumes skip redundant S3 downloads:
//!
//! 1. **Session workspaces** (`<runs>/.cache/workspaces/<org>/<workload>/`):
//!    Only `Workload::Session` workspaces are cached, moved atomically on
//!    retire (`rename`) and moved back on resume only when the remote journal
//!    manifest SHA-256 or canonical snapshot object path matches. Grants,
//!    secrets, and spool directories never enter the cache.
//! 2. **Memory documents** (`<runs>/.cache/memory/<org>/<sha256>`):
//!    Keyed by `(org, url.path(), modified)` for `InputFile`s that carry an
//!    explicit `modified` Unix timestamp. Served by copying into `/memory`
//!    (never hardlinked, since memory mounts may be read-write). Entries with
//!    `modified: None` always fetch fresh from S3.
//!
//! Every cache operation is best-effort: I/O errors or corruption log a warning
//! and fall back cleanly to S3 so a cache fault never fails run creation.

use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use daimyo_sidecar::inputs::InputFile;
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;
use url::Url;

use crate::config::CacheConfig;

/// Directory name under `runs` holding the tenant-isolated warm cache.
/// Preserved across runner restarts when `runs` is backed by a PVC.
pub const CACHE_DIR_NAME: &str = ".cache";

const WORKSPACES_DIR: &str = "workspaces";
const MEMORY_DIR: &str = "memory";
const META_FILE: &str = "meta.json";
const WORK_SUBDIR: &str = "work";

/// Maximum journal manifest size fetched for SHA-256 verification (16 MiB).
const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;
/// Timeout for the manifest SHA-256 check GET.
const MANIFEST_FETCH_TIMEOUT: Duration = Duration::from_secs(30);

/// Total byte limit for one run's memory document fetch (1 GiB, matching `daimyo-sidecar`).
const MEMORY_FETCH_MAX_BYTES: u64 = 1024 * 1024 * 1024;
/// Total timeout for one run's memory document fetch (5 min, matching `daimyo-sidecar`).
const MEMORY_FETCH_TIMEOUT: Duration = Duration::from_secs(5 * 60);
/// Maximum parallel S3 GETs for uncached memory documents.
const MEMORY_FETCH_CONCURRENCY: usize = 8;

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

/// Metadata persisted beside a cached session workspace (`meta.json`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceCacheMeta {
    /// Organization owning this cached workspace.
    pub org: String,
    /// Session workload id.
    pub workload: String,
    /// Lowercase hex SHA-256 of the committed journal `manifest.json`, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_sha256: Option<String>,
    /// Canonical S3 object path (`url.path()`) of the last snapshot matching this workspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_key: Option<String>,
    /// Total regular-file bytes accounted for LRU eviction.
    pub bytes: u64,
    /// When this entry was placed into the cache.
    pub cached_at: DateTime<Utc>,
}

/// Cache hit/miss statistics for one run's `memory_fetch` hydration.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryFetchStats {
    /// Documents served from the local org-scoped memory cache.
    pub hits: usize,
    /// Documents downloaded from S3 (cache miss or `modified: None`).
    pub misses: usize,
}

#[derive(Debug)]
struct WorkspaceIndexEntry {
    meta: WorkspaceCacheMeta,
    entry_dir: PathBuf,
    lru_tick: u64,
}

#[derive(Debug)]
struct MemoryIndexEntry {
    path: PathBuf,
    bytes: u64,
    lru_tick: u64,
}

#[derive(Default)]
struct CacheState {
    workspaces: HashMap<(String, String), WorkspaceIndexEntry>,
    workspace_bytes: u64,
    memory: HashMap<(String, String), MemoryIndexEntry>,
    memory_bytes: u64,
    next_tick: u64,
}

impl CacheState {
    fn bump_tick(&mut self) -> u64 {
        self.next_tick = self.next_tick.saturating_add(1);
        self.next_tick
    }
}

/// Tenant-isolated on-disk LRU warm cache rooted at `<runs>/.cache/`.
pub struct WarmCache {
    root: PathBuf,
    config: CacheConfig,
    state: StdMutex<CacheState>,
}

impl WarmCache {
    /// Opens or initializes the cache at `root`, removing partial `.tmp-*`
    /// leftovers, pruning corrupt entries, and enforcing configured byte caps.
    pub fn open(root: PathBuf, config: CacheConfig) -> anyhow::Result<Self> {
        if let Ok(meta) = std::fs::symlink_metadata(&root)
            && !meta.is_dir()
        {
            std::fs::remove_file(&root)?;
        }
        std::fs::create_dir_all(&root)?;

        let workspaces_root = root.join(WORKSPACES_DIR);
        let memory_root = root.join(MEMORY_DIR);
        let mut state = CacheState::default();

        if config.workspaces_enabled() {
            std::fs::create_dir_all(&workspaces_root)?;
            scan_workspaces(&workspaces_root, &mut state);
            let evicted = evict_workspaces_locked(&mut state, config.max_bytes, None);
            remove_paths(&evicted);
        } else if workspaces_root.exists()
            && let Err(error) = std::fs::remove_dir_all(&workspaces_root)
        {
            tracing::warn!(%error, path = %workspaces_root.display(), "could not clear disabled workspace cache");
        }

        if config.memory_enabled() {
            std::fs::create_dir_all(&memory_root)?;
            scan_memory(&memory_root, &mut state);
            let evicted = evict_memory_locked(&mut state, config.memory_max_bytes, None);
            remove_paths(&evicted);
        } else if memory_root.exists()
            && let Err(error) = std::fs::remove_dir_all(&memory_root)
        {
            tracing::warn!(%error, path = %memory_root.display(), "could not clear disabled memory cache");
        }

        tracing::info!(
            root = %root.display(),
            workspaces_enabled = config.workspaces_enabled(),
            memory_enabled = config.memory_enabled(),
            cached_workspaces = state.workspaces.len(),
            cached_workspace_bytes = state.workspace_bytes,
            cached_memory_docs = state.memory.len(),
            cached_memory_bytes = state.memory_bytes,
            "warm cache initialized"
        );

        Ok(Self {
            root,
            config,
            state: StdMutex::new(state),
        })
    }

    /// Whether session workspace caching is enabled.
    pub fn workspaces_enabled(&self) -> bool {
        self.config.workspaces_enabled()
    }

    /// Whether org-scoped memory document caching is enabled.
    pub fn memory_enabled(&self) -> bool {
        self.config.memory_enabled()
    }

    /// Root directory of this cache (`<runs>/.cache`).
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Current total bytes indexed in the workspace cache.
    pub fn workspace_bytes(&self) -> u64 {
        self.state.lock().expect("cache lock").workspace_bytes
    }

    /// Current total bytes indexed in the memory document cache.
    pub fn memory_bytes(&self) -> u64 {
        self.state.lock().expect("cache lock").memory_bytes
    }

    /// Non-destructive metadata lookup for `(org, workload)`.
    pub fn peek_workspace(&self, org: &str, workload: &str) -> Option<WorkspaceCacheMeta> {
        if !self.workspaces_enabled() {
            return None;
        }
        self.state
            .lock()
            .expect("cache lock")
            .workspaces
            .get(&(org.to_owned(), workload.to_owned()))
            .map(|entry| entry.meta.clone())
    }

    /// Atomically moves a retired session's `source_work` directory into the
    /// org-scoped workspace cache and enforces `max_bytes` via LRU eviction.
    ///
    /// Returns `Ok(true)` when cached, `Ok(false)` when skipped (disabled,
    /// oversized, or missing both manifest digest and snapshot key).
    pub async fn put_workspace(
        self: &Arc<Self>,
        org: &str,
        workload: &str,
        source_work: &Path,
        manifest_sha256: Option<String>,
        snapshot_key: Option<String>,
    ) -> anyhow::Result<bool> {
        if !self.workspaces_enabled() || (manifest_sha256.is_none() && snapshot_key.is_none()) {
            return Ok(false);
        }
        validate_cache_segment(org).map_err(anyhow::Error::msg)?;
        validate_cache_segment(workload).map_err(anyhow::Error::msg)?;

        let cache = Arc::clone(self);
        let org = org.to_owned();
        let workload = workload.to_owned();
        let source_work = source_work.to_path_buf();

        tokio::task::spawn_blocking(move || {
            cache.put_workspace_blocking(
                &org,
                &workload,
                &source_work,
                manifest_sha256,
                snapshot_key,
            )
        })
        .await
        .map_err(|error| anyhow::anyhow!("joining workspace cache put: {error}"))?
    }

    fn put_workspace_blocking(
        &self,
        org: &str,
        workload: &str,
        source_work: &Path,
        manifest_sha256: Option<String>,
        snapshot_key: Option<String>,
    ) -> anyhow::Result<bool> {
        if !source_work.is_dir() {
            return Ok(false);
        }
        let bytes = dir_bytes(source_work)?;
        if bytes > self.config.max_bytes {
            tracing::debug!(
                %org,
                %workload,
                bytes,
                max_bytes = self.config.max_bytes,
                "skipping workspace cache put: workspace exceeds maxBytes"
            );
            return Ok(false);
        }

        let org_dir = self.root.join(WORKSPACES_DIR).join(org);
        std::fs::create_dir_all(&org_dir)?;
        let stage = unique_temp_path(&org_dir, &format!("stage-{workload}"));
        std::fs::create_dir_all(&stage)?;

        let staged_work = stage.join(WORK_SUBDIR);
        if let Err(error) = std::fs::rename(source_work, &staged_work) {
            let _ = std::fs::remove_dir_all(&stage);
            return Err(error.into());
        }

        let meta = WorkspaceCacheMeta {
            org: org.to_owned(),
            workload: workload.to_owned(),
            manifest_sha256,
            snapshot_key,
            bytes,
            cached_at: Utc::now(),
        };
        let meta_bytes = serde_json::to_vec(&meta)?;
        if let Err(error) = std::fs::write(stage.join(META_FILE), &meta_bytes) {
            // Best-effort restore so caller's teardown still cleans up cleanly.
            let _ = std::fs::rename(&staged_work, source_work);
            let _ = std::fs::remove_dir_all(&stage);
            return Err(error.into());
        }

        let key = (org.to_owned(), workload.to_owned());
        let dest = org_dir.join(workload);
        let mut to_remove = Vec::new();
        {
            let mut state = self.state.lock().expect("cache lock");
            if let Some(old) = state.workspaces.remove(&key) {
                state.workspace_bytes = state.workspace_bytes.saturating_sub(old.meta.bytes);
                if let Some(moved) = move_aside_for_removal(&old.entry_dir) {
                    to_remove.push(moved);
                }
            } else if dest.exists()
                && let Some(moved) = move_aside_for_removal(&dest)
            {
                to_remove.push(moved);
            }

            if let Err(error) = std::fs::rename(&stage, &dest) {
                drop(state);
                let _ = std::fs::rename(&staged_work, source_work);
                let _ = std::fs::remove_dir_all(&stage);
                remove_paths(&to_remove);
                return Err(error.into());
            }

            let tick = state.bump_tick();
            state.workspace_bytes = state.workspace_bytes.saturating_add(bytes);
            state.workspaces.insert(
                key.clone(),
                WorkspaceIndexEntry {
                    meta,
                    entry_dir: dest,
                    lru_tick: tick,
                },
            );
            to_remove.extend(evict_workspaces_locked(
                &mut state,
                self.config.max_bytes,
                Some(&key),
            ));
        }

        remove_paths(&to_remove);
        tracing::debug!(%org, %workload, bytes, "cached retired session workspace");
        Ok(true)
    }

    /// Atomically claims a cached workspace into `dest_work` when its stored
    /// `manifest_sha256` equals `expected_manifest_sha256`.
    ///
    /// Returns `Ok(true)` on hit (ownership moved to `dest_work`), `Ok(false)`
    /// on miss, or `Err` on an unexpected filesystem error (caller should log
    /// and fall back to S3).
    pub async fn take_workspace_for_journal(
        self: &Arc<Self>,
        org: &str,
        workload: &str,
        expected_manifest_sha256: &str,
        dest_work: &Path,
    ) -> Result<bool, String> {
        let expected = expected_manifest_sha256.to_owned();
        self.take_workspace_matching(org, workload, dest_work, move |meta| {
            meta.manifest_sha256.as_deref() == Some(expected.as_str())
        })
        .await
    }

    /// Atomically claims a cached workspace into `dest_work` when its stored
    /// `snapshot_key` equals `expected_snapshot_key`.
    ///
    /// If a cached entry exists with a different (stale) snapshot key, it is
    /// invalidated and `Ok(false)` is returned.
    pub async fn take_workspace_for_snapshot(
        self: &Arc<Self>,
        org: &str,
        workload: &str,
        expected_snapshot_key: &str,
        dest_work: &Path,
    ) -> Result<bool, String> {
        let expected = expected_snapshot_key.to_owned();
        self.take_workspace_matching(org, workload, dest_work, move |meta| {
            meta.snapshot_key.as_deref() == Some(expected.as_str())
        })
        .await
    }

    async fn take_workspace_matching<F>(
        self: &Arc<Self>,
        org: &str,
        workload: &str,
        dest_work: &Path,
        predicate: F,
    ) -> Result<bool, String>
    where
        F: FnOnce(&WorkspaceCacheMeta) -> bool + Send + 'static,
    {
        if !self.workspaces_enabled() {
            return Ok(false);
        }
        validate_cache_segment(org)?;
        validate_cache_segment(workload)?;

        let cache = Arc::clone(self);
        let org = org.to_owned();
        let workload = workload.to_owned();
        let dest_work = dest_work.to_path_buf();

        tokio::task::spawn_blocking(move || {
            let key = (org, workload);
            let mut to_remove = Vec::new();
            let outcome = {
                let mut state = cache.state.lock().expect("cache lock");
                let Some(entry) = state.workspaces.get(&key) else {
                    return Ok(false);
                };
                if !predicate(&entry.meta) {
                    // Drop the stale entry so we don't retain outdated bytes.
                    if let Some(stale) = state.workspaces.remove(&key) {
                        state.workspace_bytes =
                            state.workspace_bytes.saturating_sub(stale.meta.bytes);
                        if let Some(moved) = move_aside_for_removal(&stale.entry_dir) {
                            to_remove.push(moved);
                        }
                    }
                    Ok(false)
                } else {
                    let entry = state.workspaces.remove(&key).expect("checked present");
                    state.workspace_bytes = state.workspace_bytes.saturating_sub(entry.meta.bytes);
                    let src_work = entry.entry_dir.join(WORK_SUBDIR);
                    let moved = std::fs::rename(&src_work, &dest_work)
                        .map(|()| true)
                        .map_err(|error| {
                            format!(
                                "moving cached workspace {} to {}: {error}",
                                src_work.display(),
                                dest_work.display()
                            )
                        });
                    if let Some(aside) = move_aside_for_removal(&entry.entry_dir) {
                        to_remove.push(aside);
                    }
                    moved
                }
            };
            remove_paths(&to_remove);
            outcome
        })
        .await
        .map_err(|error| format!("joining workspace cache claim: {error}"))?
    }

    /// Removes any cached workspace entry for `(org, workload)`.
    pub async fn invalidate_workspace(self: &Arc<Self>, org: &str, workload: &str) {
        if !self.workspaces_enabled() {
            return;
        }
        let cache = Arc::clone(self);
        let key = (org.to_owned(), workload.to_owned());
        let _ = tokio::task::spawn_blocking(move || {
            let to_remove = {
                let mut state = cache.state.lock().expect("cache lock");
                state.workspaces.remove(&key).and_then(|entry| {
                    state.workspace_bytes = state.workspace_bytes.saturating_sub(entry.meta.bytes);
                    move_aside_for_removal(&entry.entry_dir)
                })
            };
            if let Some(path) = to_remove {
                remove_paths(&[path]);
            }
        })
        .await;
    }

    /// Downloads a presigned journal `manifest.json` and returns its lowercase
    /// hex SHA-256 digest without leaking presigned query parameters on error.
    pub async fn fetch_manifest_sha256(
        client: &reqwest::Client,
        manifest_url: &Url,
    ) -> Result<String, String> {
        let response = tokio::time::timeout(
            MANIFEST_FETCH_TIMEOUT,
            client.get(manifest_url.as_str()).send(),
        )
        .await
        .map_err(|_| "manifest digest check timed out".to_owned())?
        .map_err(|error| format!("fetching journal manifest: {}", error.without_url()))?;
        if !response.status().is_success() {
            return Err(format!(
                "fetching journal manifest returned {}",
                response.status()
            ));
        }
        if response
            .content_length()
            .is_some_and(|len| len > MAX_MANIFEST_BYTES as u64)
        {
            return Err("journal manifest exceeds size cap".to_owned());
        }
        let mut stream = response.bytes_stream();
        let mut hasher = Sha256::new();
        let mut total = 0usize;
        while let Some(chunk) = tokio::time::timeout(MANIFEST_FETCH_TIMEOUT, stream.next())
            .await
            .map_err(|_| "reading journal manifest timed out".to_owned())?
        {
            let chunk = chunk
                .map_err(|error| format!("reading journal manifest: {}", error.without_url()))?;
            total = total.saturating_add(chunk.len());
            if total > MAX_MANIFEST_BYTES {
                return Err("journal manifest exceeds size cap".to_owned());
            }
            hasher.update(&chunk);
        }
        Ok(hex::encode(hasher.finalize()))
    }

    /// Hydrates `files` into `dest_dir`, serving org-scoped cache hits for
    /// entries carrying `modified: Some(ts)` and downloading uncached entries
    /// (plus all `modified: None` entries) from S3.
    pub async fn fetch_memory_files(
        self: &Arc<Self>,
        client: &reqwest::Client,
        org: &str,
        files: &[InputFile],
        dest_dir: &Path,
    ) -> Result<MemoryFetchStats, String> {
        if files.is_empty() {
            return Ok(MemoryFetchStats::default());
        }
        validate_cache_segment(org)?;

        // Validate every destination path up front and detect duplicates.
        let mut resolved = Vec::with_capacity(files.len());
        let mut seen_paths = HashSet::with_capacity(files.len());
        let mut has_duplicates = false;
        for file in files {
            let target = safe_join_input(dest_dir, &file.path)?;
            if !seen_paths.insert(target.clone()) {
                has_duplicates = true;
            }
            resolved.push((file.clone(), target));
        }

        let mut hits = 0usize;
        let mut misses = Vec::new();
        let memory_enabled = self.memory_enabled();

        if memory_enabled && !has_duplicates {
            for (file, target) in resolved {
                if let Some(modified) = file.modified {
                    let key = memory_cache_key(org, &file.url, modified);
                    match self.try_copy_memory_hit(org, &key, &target, modified).await {
                        Ok(true) => {
                            hits += 1;
                            continue;
                        }
                        Ok(false) => {}
                        Err(error) => {
                            tracing::warn!(
                                %org,
                                path = %file.path,
                                %error,
                                "memory cache hit failed; falling back to S3"
                            );
                        }
                    }
                }
                misses.push((file, target));
            }
        } else if memory_enabled && has_duplicates {
            // Preserve exact last-write-wins sequential semantics when duplicate
            // target paths appear in the same fetch list.
            let remaining = Arc::new(AtomicU64::new(MEMORY_FETCH_MAX_BYTES));
            let deadline = Instant::now() + MEMORY_FETCH_TIMEOUT;
            let mut miss_count = 0usize;
            for (file, target) in resolved {
                if let Some(modified) = file.modified {
                    let key = memory_cache_key(org, &file.url, modified);
                    if matches!(
                        self.try_copy_memory_hit(org, &key, &target, modified).await,
                        Ok(true)
                    ) {
                        hits += 1;
                        continue;
                    }
                }
                miss_count += 1;
                let bytes =
                    download_input_file(client, &file, &target, &remaining, deadline).await?;
                if let Some(modified) = file.modified
                    && let Err(error) = self
                        .put_memory_from_file(org, &file.url, modified, &target, bytes)
                        .await
                {
                    tracing::warn!(%org, path = %file.path, %error, "could not populate memory cache");
                }
            }
            return Ok(MemoryFetchStats {
                hits,
                misses: miss_count,
            });
        } else {
            misses = resolved;
        }

        let miss_count = misses.len();
        if !misses.is_empty() {
            let remaining = Arc::new(AtomicU64::new(MEMORY_FETCH_MAX_BYTES));
            let deadline = Instant::now() + MEMORY_FETCH_TIMEOUT;
            let org_owned = org.to_owned();
            let cache = Arc::clone(self);

            let mut downloads = stream::iter(misses.into_iter().map(|(file, target)| {
                let client = client.clone();
                let remaining = Arc::clone(&remaining);
                let cache = Arc::clone(&cache);
                let org_name = org_owned.clone();
                async move {
                    let bytes =
                        download_input_file(&client, &file, &target, &remaining, deadline).await?;
                    if memory_enabled
                        && let Some(modified) = file.modified
                        && let Err(error) = cache
                            .put_memory_from_file(&org_name, &file.url, modified, &target, bytes)
                            .await
                    {
                        tracing::warn!(
                            org = %org_name,
                            path = %file.path,
                            %error,
                            "could not populate memory cache"
                        );
                    }
                    Ok::<(), String>(())
                }
            }))
            .buffer_unordered(MEMORY_FETCH_CONCURRENCY);

            while let Some(result) = downloads.next().await {
                result?;
            }
        }

        Ok(MemoryFetchStats {
            hits,
            misses: miss_count,
        })
    }

    async fn try_copy_memory_hit(
        self: &Arc<Self>,
        org: &str,
        key: &str,
        target: &Path,
        modified: i64,
    ) -> Result<bool, String> {
        let lookup_key = (org.to_owned(), key.to_owned());
        let cached_path = {
            let mut state = self.state.lock().expect("cache lock");
            let tick = state.bump_tick();
            match state.memory.get_mut(&lookup_key) {
                Some(entry) => {
                    entry.lru_tick = tick;
                    entry.path.clone()
                }
                None => return Ok(false),
            }
        };

        let cache = Arc::clone(self);
        let target = target.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let Some(parent) = target.parent() else {
                return Err("input target has no parent directory".to_owned());
            };
            std::fs::create_dir_all(parent)
                .map_err(|error| format!("creating memory directory: {error}"))?;
            let temp = unique_temp_path(parent, "memhit");
            let copied = std::fs::copy(&cached_path, &temp);
            if let Err(error) = copied {
                let _ = std::fs::remove_file(&temp);
                if error.kind() == std::io::ErrorKind::NotFound {
                    // Evicted concurrently or missing on disk; drop stale index entry.
                    let mut state = cache.state.lock().expect("cache lock");
                    if let Some(removed) = state.memory.remove(&lookup_key) {
                        state.memory_bytes = state.memory_bytes.saturating_sub(removed.bytes);
                    }
                    return Ok(false);
                }
                return Err(format!("copying cached memory document: {error}"));
            }
            if let Err(error) = std::fs::rename(&temp, &target) {
                let _ = std::fs::remove_file(&temp);
                return Err(format!("placing cached memory document: {error}"));
            }
            set_modified(&target, modified);
            // Best-effort mtime touch so restart scans retain LRU order.
            let _ = std::fs::File::options()
                .write(true)
                .open(&cached_path)
                .and_then(|file| file.set_modified(SystemTime::now()));
            Ok(true)
        })
        .await
        .map_err(|error| format!("joining memory cache copy: {error}"))?
    }

    async fn put_memory_from_file(
        self: &Arc<Self>,
        org: &str,
        url: &Url,
        modified: i64,
        source: &Path,
        bytes: u64,
    ) -> anyhow::Result<()> {
        if !self.memory_enabled() || bytes > self.config.memory_max_bytes {
            return Ok(());
        }
        validate_cache_segment(org).map_err(anyhow::Error::msg)?;
        let key = memory_cache_key(org, url, modified);
        let cache = Arc::clone(self);
        let org = org.to_owned();
        let source = source.to_path_buf();

        tokio::task::spawn_blocking(move || {
            let org_dir = cache.root.join(MEMORY_DIR).join(&org);
            std::fs::create_dir_all(&org_dir)?;
            let temp = unique_temp_path(&org_dir, "mem");
            if let Err(error) = std::fs::copy(&source, &temp) {
                let _ = std::fs::remove_file(&temp);
                return Err(error.into());
            }
            let dest = org_dir.join(&key);
            if let Err(error) = std::fs::rename(&temp, &dest) {
                let _ = std::fs::remove_file(&temp);
                return Err(error.into());
            }
            let map_key = (org, key);
            let evicted = {
                let mut state = cache.state.lock().expect("cache lock");
                if let Some(old) = state.memory.remove(&map_key) {
                    state.memory_bytes = state.memory_bytes.saturating_sub(old.bytes);
                }
                let tick = state.bump_tick();
                state.memory_bytes = state.memory_bytes.saturating_add(bytes);
                state.memory.insert(
                    map_key.clone(),
                    MemoryIndexEntry {
                        path: dest,
                        bytes,
                        lru_tick: tick,
                    },
                );
                evict_memory_locked(&mut state, cache.config.memory_max_bytes, Some(&map_key))
            };
            remove_paths(&evicted);
            Ok(())
        })
        .await
        .map_err(|error| anyhow::anyhow!("joining memory cache put: {error}"))?
    }
}

/// Extracts the canonical S3 object path (`url.path()`, stripping presigned
/// query parameters). Returns `None` when the URL carries no object path.
pub fn canonical_object_path(url: &Url) -> Option<String> {
    let path = url.path();
    (path.len() > 1).then(|| path.to_owned())
}

/// Derives a collision-resistant, filesystem-safe cache key for an org-scoped
/// memory document from `(org, url.path(), modified)`.
pub fn memory_cache_key(org: &str, url: &Url, modified: i64) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"daimyo-molecule-memory-v1\0");
    hasher.update(org.as_bytes());
    hasher.update(b"\0");
    hasher.update(url.path().as_bytes());
    hasher.update(b"\0");
    hasher.update(modified.to_be_bytes());
    hex::encode(hasher.finalize())
}

/// Validates a single cache directory segment (`org` or `workload`).
/// Refuses empty names, dotfiles/`.`/`..`, and any path separator.
pub fn validate_cache_segment(segment: &str) -> Result<(), String> {
    if segment.is_empty() || segment.starts_with('.') || segment.contains(['/', '\\']) {
        return Err(format!("{segment:?} is not a valid cache path segment"));
    }
    Ok(())
}

/// Joins `relative` onto `dir`, matching `daimyo_sidecar::inputs::safe_join`:
/// refuses empty, absolute, `..`, `.`, and empty-segment (`a//b`) paths.
fn safe_join_input(dir: &Path, relative: &str) -> Result<PathBuf, String> {
    if relative.is_empty() || relative.starts_with('/') {
        return Err(format!("input path {relative:?} must be relative"));
    }
    if relative
        .split('/')
        .any(|segment| segment.is_empty() || segment == "..")
    {
        return Err(format!(
            "input path {relative:?} escapes the memory directory"
        ));
    }
    let mut out = dir.to_path_buf();
    for component in Path::new(relative).components() {
        match component {
            Component::Normal(part) => out.push(part),
            _ => {
                return Err(format!(
                    "input path {relative:?} escapes the memory directory"
                ));
            }
        }
    }
    Ok(out)
}

/// Removes a temporary file on drop if it was not renamed into place.
struct TempFileGuard(PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Reserves `amount` bytes from the shared `remaining` budget atomically.
fn reserve_budget(remaining: &AtomicU64, amount: u64) -> Result<(), String> {
    let mut current = remaining.load(Ordering::Relaxed);
    loop {
        if amount > current {
            remaining.store(0, Ordering::Relaxed);
            return Err("input byte limit exceeded".to_owned());
        }
        match remaining.compare_exchange_weak(
            current,
            current - amount,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return Ok(()),
            Err(observed) => current = observed,
        }
    }
}

/// Downloads one `InputFile` atomically into `target` and sets its `modified`
/// timestamp when provided, enforcing the shared byte budget and deadline.
async fn download_input_file(
    client: &reqwest::Client,
    file: &InputFile,
    target: &Path,
    remaining: &AtomicU64,
    deadline: Instant,
) -> Result<u64, String> {
    if Instant::now() >= deadline {
        return Err("input request timed out".to_owned());
    }
    let response = tokio::time::timeout_at(deadline, client.get(file.url.clone()).send())
        .await
        .map_err(|_| "input request timed out".to_owned())?
        .map_err(|error| format!("fetching input: {}", error.without_url()))?;
    if !response.status().is_success() {
        return Err(format!("fetching input: {}", response.status()));
    }
    if response
        .content_length()
        .is_some_and(|length| length > remaining.load(Ordering::Relaxed))
    {
        return Err("input byte limit exceeded".to_owned());
    }
    let parent = target
        .parent()
        .ok_or_else(|| "joined input has no parent".to_owned())?;
    tokio::fs::create_dir_all(parent)
        .await
        .map_err(|error| format!("creating input directory: {error}"))?;

    let (temp_guard, std_file) = loop {
        let path = unique_temp_path(parent, "daimyo-mem");
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(file) => break (TempFileGuard(path), file),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(format!("creating input temporary file: {error}")),
        }
    };

    let mut out = tokio::fs::File::from_std(std_file);
    let mut stream = response.bytes_stream();
    let mut bytes = 0u64;
    while let Some(chunk) = tokio::time::timeout_at(deadline, stream.next())
        .await
        .map_err(|_| "input request timed out".to_owned())?
    {
        let chunk = chunk.map_err(|error| format!("reading input: {}", error.without_url()))?;
        let len = chunk.len() as u64;
        reserve_budget(remaining, len)?;
        out.write_all(&chunk)
            .await
            .map_err(|error| format!("writing input: {error}"))?;
        bytes = bytes.saturating_add(len);
    }
    out.flush()
        .await
        .map_err(|error| format!("flushing input: {error}"))?;
    drop(out);

    if Instant::now() >= deadline {
        return Err("input request timed out".to_owned());
    }
    std::fs::rename(&temp_guard.0, target).map_err(|error| format!("replacing input: {error}"))?;
    if let Some(modified) = file.modified {
        set_modified(target, modified);
    }
    Ok(bytes)
}

fn set_modified(target: &Path, unix_secs: i64) {
    let Ok(secs) = u64::try_from(unix_secs) else {
        return;
    };
    let time = UNIX_EPOCH + Duration::from_secs(secs);
    let result = std::fs::File::options()
        .write(true)
        .open(target)
        .and_then(|file| file.set_modified(time));
    if let Err(error) = result {
        tracing::warn!(%error, path = %target.display(), "a cached memory file kept its write time");
    }
}

fn unique_temp_path(parent: &Path, tag: &str) -> PathBuf {
    let seq = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
    parent.join(format!(".tmp-{tag}-{}-{seq}", std::process::id()))
}

/// Renames `path` to a hidden `.tmp-evict-*` sibling so deletion can happen
/// outside the cache lock without colliding with new puts for the same key.
fn move_aside_for_removal(path: &Path) -> Option<PathBuf> {
    if !path.exists() && std::fs::symlink_metadata(path).is_err() {
        return None;
    }
    let parent = path.parent()?;
    let aside = unique_temp_path(parent, "evict");
    match std::fs::rename(path, &aside) {
        Ok(()) => Some(aside),
        Err(_) => Some(path.to_path_buf()),
    }
}

fn remove_paths(paths: &[PathBuf]) {
    for path in paths {
        let Ok(meta) = std::fs::symlink_metadata(path) else {
            continue;
        };
        let result = if meta.is_dir() {
            std::fs::remove_dir_all(path)
        } else {
            std::fs::remove_file(path)
        };
        if let Err(error) = result
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%error, path = %path.display(), "could not remove evicted cache path");
        }
    }
}

/// Evicts least-recently-used workspace entries until `workspace_bytes <= max_bytes`,
/// never evicting `protect`.
fn evict_workspaces_locked(
    state: &mut CacheState,
    max_bytes: u64,
    protect: Option<&(String, String)>,
) -> Vec<PathBuf> {
    let mut removed = Vec::new();
    while state.workspace_bytes > max_bytes {
        let victim = state
            .workspaces
            .iter()
            .filter(|(k, _)| protect != Some(*k))
            .min_by_key(|(_, entry)| entry.lru_tick)
            .map(|(k, _)| k.clone());
        let Some(victim) = victim else {
            break;
        };
        if let Some(entry) = state.workspaces.remove(&victim) {
            state.workspace_bytes = state.workspace_bytes.saturating_sub(entry.meta.bytes);
            tracing::debug!(
                org = %entry.meta.org,
                workload = %entry.meta.workload,
                bytes = entry.meta.bytes,
                "evicting LRU cached workspace"
            );
            if let Some(aside) = move_aside_for_removal(&entry.entry_dir) {
                removed.push(aside);
            }
        }
    }
    removed
}

/// Evicts least-recently-used memory document entries until `memory_bytes <= max_bytes`,
/// never evicting `protect`.
fn evict_memory_locked(
    state: &mut CacheState,
    max_bytes: u64,
    protect: Option<&(String, String)>,
) -> Vec<PathBuf> {
    let mut removed = Vec::new();
    while state.memory_bytes > max_bytes {
        let victim = state
            .memory
            .iter()
            .filter(|(k, _)| protect != Some(*k))
            .min_by_key(|(_, entry)| entry.lru_tick)
            .map(|(k, _)| k.clone());
        let Some(victim) = victim else {
            break;
        };
        if let Some(entry) = state.memory.remove(&victim) {
            state.memory_bytes = state.memory_bytes.saturating_sub(entry.bytes);
            if let Some(aside) = move_aside_for_removal(&entry.path) {
                removed.push(aside);
            }
        }
    }
    removed
}

/// Walks `<cache>/workspaces/<org>/<workload>` on boot, dropping partial or
/// corrupt entries and populating the in-memory LRU index.
fn scan_workspaces(workspaces_root: &Path, state: &mut CacheState) {
    let Ok(orgs) = std::fs::read_dir(workspaces_root) else {
        return;
    };
    let mut found: Vec<(WorkspaceCacheMeta, PathBuf)> = Vec::new();
    for org_entry in orgs.flatten() {
        let org_path = org_entry.path();
        let org_name = org_entry.file_name().to_string_lossy().into_owned();
        let Ok(meta) = std::fs::symlink_metadata(&org_path) else {
            continue;
        };
        if !meta.is_dir() || validate_cache_segment(&org_name).is_err() {
            remove_paths(&[org_path]);
            continue;
        }
        let Ok(workloads) = std::fs::read_dir(&org_path) else {
            continue;
        };
        for wl_entry in workloads.flatten() {
            let entry_dir = wl_entry.path();
            let wl_name = wl_entry.file_name().to_string_lossy().into_owned();
            let Ok(wl_meta) = std::fs::symlink_metadata(&entry_dir) else {
                continue;
            };
            if !wl_meta.is_dir() || validate_cache_segment(&wl_name).is_err() {
                remove_paths(&[entry_dir]);
                continue;
            }
            match load_workspace_entry(&entry_dir, &org_name, &wl_name) {
                Ok(parsed) => found.push((parsed, entry_dir)),
                Err(reason) => {
                    tracing::warn!(
                        org = %org_name,
                        workload = %wl_name,
                        %reason,
                        "pruning corrupt cached workspace on boot"
                    );
                    remove_paths(&[entry_dir]);
                }
            }
        }
    }

    found.sort_by_key(|(meta, _)| meta.cached_at);
    for (meta, entry_dir) in found {
        let tick = state.bump_tick();
        state.workspace_bytes = state.workspace_bytes.saturating_add(meta.bytes);
        state.workspaces.insert(
            (meta.org.clone(), meta.workload.clone()),
            WorkspaceIndexEntry {
                meta,
                entry_dir,
                lru_tick: tick,
            },
        );
    }
}

fn load_workspace_entry(
    entry_dir: &Path,
    expected_org: &str,
    expected_workload: &str,
) -> Result<WorkspaceCacheMeta, String> {
    let work_dir = entry_dir.join(WORK_SUBDIR);
    let work_meta =
        std::fs::symlink_metadata(&work_dir).map_err(|error| format!("work dir: {error}"))?;
    if !work_meta.is_dir() {
        return Err("work entry is not a directory".to_owned());
    }
    let meta_bytes =
        std::fs::read(entry_dir.join(META_FILE)).map_err(|error| format!("meta.json: {error}"))?;
    let meta: WorkspaceCacheMeta = serde_json::from_slice(&meta_bytes)
        .map_err(|error| format!("invalid meta.json: {error}"))?;
    if meta.org != expected_org || meta.workload != expected_workload {
        return Err("meta org/workload disagrees with directory path".to_owned());
    }
    if meta.manifest_sha256.is_none() && meta.snapshot_key.is_none() {
        return Err("meta has neither manifestSha256 nor snapshotKey".to_owned());
    }
    Ok(meta)
}

/// Walks `<cache>/memory/<org>/<sha256>` on boot, pruning temp/corrupt files
/// and populating the in-memory LRU index ordered by mtime.
fn scan_memory(memory_root: &Path, state: &mut CacheState) {
    let Ok(orgs) = std::fs::read_dir(memory_root) else {
        return;
    };
    let mut found: Vec<(String, String, PathBuf, u64, SystemTime)> = Vec::new();
    for org_entry in orgs.flatten() {
        let org_path = org_entry.path();
        let org_name = org_entry.file_name().to_string_lossy().into_owned();
        let Ok(meta) = std::fs::symlink_metadata(&org_path) else {
            continue;
        };
        if !meta.is_dir() || validate_cache_segment(&org_name).is_err() {
            remove_paths(&[org_path]);
            continue;
        }
        let Ok(entries) = std::fs::read_dir(&org_path) else {
            continue;
        };
        for file_entry in entries.flatten() {
            let path = file_entry.path();
            let key = file_entry.file_name().to_string_lossy().into_owned();
            let Ok(file_meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if !file_meta.is_file() || !is_hex_sha256(&key) {
                remove_paths(&[path]);
                continue;
            }
            let modified = file_meta.modified().unwrap_or(UNIX_EPOCH);
            found.push((org_name.clone(), key, path, file_meta.len(), modified));
        }
    }

    found.sort_by_key(|(_, _, _, _, modified)| *modified);
    for (org, key, path, bytes, _) in found {
        let tick = state.bump_tick();
        state.memory_bytes = state.memory_bytes.saturating_add(bytes);
        state.memory.insert(
            (org, key),
            MemoryIndexEntry {
                path,
                bytes,
                lru_tick: tick,
            },
        );
    }
}

fn is_hex_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Sums regular-file sizes beneath `dir` without following symlinks.
fn dir_bytes(dir: &Path) -> std::io::Result<u64> {
    let mut total = 0u64;
    let mut pending = vec![dir.to_path_buf()];
    while let Some(current) = pending.pop() {
        let entries = match std::fs::read_dir(&current) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && current != dir => {
                continue;
            }
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let path = entry.path();
            let meta = match std::fs::symlink_metadata(&path) {
                Ok(meta) => meta,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if meta.is_dir() {
                pending.push(path);
            } else if meta.is_file() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    use axum::Router;
    use axum::extract::{Path as AxumPath, State};
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::get;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir()
                .join(format!("daimyo-mol-cache-{tag}-{}", ulid::Ulid::generate()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[derive(Clone, Default)]
    struct MockMemoryServer {
        bodies: Arc<StdMutex<HashMap<String, Vec<u8>>>>,
        hits: Arc<StdMutex<HashMap<String, usize>>>,
    }

    impl MockMemoryServer {
        fn set(&self, key: &str, body: impl Into<Vec<u8>>) {
            self.bodies
                .lock()
                .unwrap()
                .insert(key.to_owned(), body.into());
        }

        fn hit_count(&self, key: &str) -> usize {
            *self.hits.lock().unwrap().get(key).unwrap_or(&0)
        }

        async fn start(&self) -> (String, tokio::task::JoinHandle<()>) {
            let app =
                Router::new()
                    .route(
                        "/{*key}",
                        get(
                            |State(state): State<MockMemoryServer>,
                             AxumPath(key): AxumPath<String>| async move {
                                *state.hits.lock().unwrap().entry(key.clone()).or_insert(0) += 1;
                                match state.bodies.lock().unwrap().get(&key).cloned() {
                                    Some(body) => (StatusCode::OK, body).into_response(),
                                    None => StatusCode::NOT_FOUND.into_response(),
                                }
                            },
                        ),
                    )
                    .with_state(self.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let handle = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            (base, handle)
        }
    }

    #[tokio::test]
    async fn memory_cache_hits_misses_org_isolation_and_unmodified_skip() {
        let tmp = TempDir::new("mem-basic");
        let cache =
            Arc::new(WarmCache::open(tmp.0.join(CACHE_DIR_NAME), CacheConfig::default()).unwrap());
        let server = MockMemoryServer::default();
        server.set("bucket/memory/doc.md", b"v1 memory content".to_vec());
        server.set("bucket/memory/live.md", b"always fresh v1".to_vec());
        let (base, handle) = server.start().await;
        let client = reqwest::Client::new();

        // 1. Initial fetch for `personal`: both miss (doc.md cached, live.md uncached).
        let run1 = tmp.0.join("run1");
        let files1 = vec![
            InputFile {
                url: Url::parse(&format!("{base}/bucket/memory/doc.md?X-Amz-Signature=sig1"))
                    .unwrap(),
                path: "notes/doc.md".to_owned(),
                modified: Some(1_700_000_000),
                sha256: None,
                size: None,
                slot: None,
                entry_path: None,
                media: None,
            },
            InputFile {
                url: Url::parse(&format!(
                    "{base}/bucket/memory/live.md?X-Amz-Signature=sig1"
                ))
                .unwrap(),
                path: "notes/live.md".to_owned(),
                modified: None,
                sha256: None,
                size: None,
                slot: None,
                entry_path: None,
                media: None,
            },
        ];
        let stats1 = cache
            .fetch_memory_files(&client, "personal", &files1, &run1)
            .await
            .unwrap();
        assert_eq!(stats1, MemoryFetchStats { hits: 0, misses: 2 });
        assert_eq!(server.hit_count("bucket/memory/doc.md"), 1);
        assert_eq!(server.hit_count("bucket/memory/live.md"), 1);
        assert_eq!(
            std::fs::read(run1.join("notes/doc.md")).unwrap(),
            b"v1 memory content"
        );
        let mtime = std::fs::metadata(run1.join("notes/doc.md"))
            .unwrap()
            .modified()
            .unwrap()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert_eq!(mtime, 1_700_000_000);

        // Mutating run1's hydrated file must NEVER mutate the cached copy (copy, not hardlink).
        std::fs::write(run1.join("notes/doc.md"), b"agent edited locally").unwrap();

        // 2. Second fetch for `personal` with a NEW presigned query string:
        //    doc.md hits cache; live.md (modified: None) fetches fresh.
        server.set("bucket/memory/live.md", b"always fresh v2".to_vec());
        let run2 = tmp.0.join("run2");
        let files2 = vec![
            InputFile {
                url: Url::parse(&format!("{base}/bucket/memory/doc.md?X-Amz-Signature=sig2"))
                    .unwrap(),
                path: "notes/doc.md".to_owned(),
                modified: Some(1_700_000_000),
                sha256: None,
                size: None,
                slot: None,
                entry_path: None,
                media: None,
            },
            InputFile {
                url: Url::parse(&format!(
                    "{base}/bucket/memory/live.md?X-Amz-Signature=sig2"
                ))
                .unwrap(),
                path: "notes/live.md".to_owned(),
                modified: None,
                sha256: None,
                size: None,
                slot: None,
                entry_path: None,
                media: None,
            },
        ];
        let stats2 = cache
            .fetch_memory_files(&client, "personal", &files2, &run2)
            .await
            .unwrap();
        assert_eq!(stats2, MemoryFetchStats { hits: 1, misses: 1 });
        assert_eq!(
            server.hit_count("bucket/memory/doc.md"),
            1,
            "cache hit must skip HTTP download"
        );
        assert_eq!(
            server.hit_count("bucket/memory/live.md"),
            2,
            "modified: None must always fetch fresh"
        );
        assert_eq!(
            std::fs::read(run2.join("notes/doc.md")).unwrap(),
            b"v1 memory content",
            "local edits to run1 must not corrupt cached copy"
        );
        assert_eq!(
            std::fs::read(run2.join("notes/live.md")).unwrap(),
            b"always fresh v2"
        );

        // 3. Different org (`seven30`) with the exact same URL path & timestamp MUST miss.
        let run3 = tmp.0.join("run3");
        let files3 = vec![InputFile {
            url: Url::parse(&format!("{base}/bucket/memory/doc.md?X-Amz-Signature=sig3")).unwrap(),
            path: "notes/doc.md".to_owned(),
            modified: Some(1_700_000_000),
            sha256: None,
            size: None,
            slot: None,
            entry_path: None,
            media: None,
        }];
        let stats3 = cache
            .fetch_memory_files(&client, "seven30", &files3, &run3)
            .await
            .unwrap();
        assert_eq!(
            stats3,
            MemoryFetchStats { hits: 0, misses: 1 },
            "memory cache must never cross org boundaries"
        );
        assert_eq!(server.hit_count("bucket/memory/doc.md"), 2);

        // 4. Updated `modified` timestamp for `personal` MUST miss and download fresh bytes.
        server.set("bucket/memory/doc.md", b"v2 updated memory".to_vec());
        let run4 = tmp.0.join("run4");
        let files4 = vec![InputFile {
            url: Url::parse(&format!("{base}/bucket/memory/doc.md?X-Amz-Signature=sig4")).unwrap(),
            path: "notes/doc.md".to_owned(),
            modified: Some(1_700_000_099),
            sha256: None,
            size: None,
            slot: None,
            entry_path: None,
            media: None,
        }];
        let stats4 = cache
            .fetch_memory_files(&client, "personal", &files4, &run4)
            .await
            .unwrap();
        assert_eq!(stats4, MemoryFetchStats { hits: 0, misses: 1 });
        assert_eq!(server.hit_count("bucket/memory/doc.md"), 3);
        assert_eq!(
            std::fs::read(run4.join("notes/doc.md")).unwrap(),
            b"v2 updated memory"
        );

        handle.abort();
    }

    #[tokio::test]
    async fn memory_cache_enforces_lru_eviction() {
        let tmp = TempDir::new("mem-lru");
        let cache = Arc::new(
            WarmCache::open(
                tmp.0.join(CACHE_DIR_NAME),
                CacheConfig {
                    enabled: true,
                    max_bytes: 1024 * 1024,
                    memory_max_bytes: 250,
                },
            )
            .unwrap(),
        );
        let server = MockMemoryServer::default();
        server.set("b/a.md", vec![b'a'; 100]);
        server.set("b/b.md", vec![b'b'; 100]);
        server.set("b/c.md", vec![b'c'; 100]);
        let (base, handle) = server.start().await;
        let client = reqwest::Client::new();

        let mk = |name: &str| InputFile {
            url: Url::parse(&format!("{base}/b/{name}")).unwrap(),
            path: name.to_owned(),
            modified: Some(1_700_000_001),
            sha256: None,
            size: None,
            slot: None,
            entry_path: None,
            media: None,
        };

        // Populate A (100B) then B (100B). Total = 200B <= 250B.
        cache
            .fetch_memory_files(&client, "personal", &[mk("a.md")], &tmp.0.join("r1"))
            .await
            .unwrap();
        cache
            .fetch_memory_files(&client, "personal", &[mk("b.md")], &tmp.0.join("r2"))
            .await
            .unwrap();
        assert_eq!(cache.memory_bytes(), 200);

        // Touch A so B becomes least-recently-used.
        let hit_a = cache
            .fetch_memory_files(&client, "personal", &[mk("a.md")], &tmp.0.join("r3"))
            .await
            .unwrap();
        assert_eq!(hit_a, MemoryFetchStats { hits: 1, misses: 0 });

        // Populate C (100B): 300B > 250B, so B must be evicted while A and C remain.
        cache
            .fetch_memory_files(&client, "personal", &[mk("c.md")], &tmp.0.join("r4"))
            .await
            .unwrap();
        assert_eq!(cache.memory_bytes(), 200);

        // A and C hit; B misses (re-fetches).
        let check_ac = cache
            .fetch_memory_files(
                &client,
                "personal",
                &[mk("a.md"), mk("c.md")],
                &tmp.0.join("r5"),
            )
            .await
            .unwrap();
        assert_eq!(check_ac, MemoryFetchStats { hits: 2, misses: 0 });
        assert_eq!(server.hit_count("b/a.md"), 1);
        assert_eq!(server.hit_count("b/c.md"), 1);

        let check_b = cache
            .fetch_memory_files(&client, "personal", &[mk("b.md")], &tmp.0.join("r6"))
            .await
            .unwrap();
        assert_eq!(check_b, MemoryFetchStats { hits: 0, misses: 1 });
        assert_eq!(server.hit_count("b/b.md"), 2);

        handle.abort();
    }

    #[tokio::test]
    async fn workspace_cache_enforces_lru_eviction_and_boot_pruning() {
        let tmp = TempDir::new("ws-lru");
        let cache_root = tmp.0.join(CACHE_DIR_NAME);
        let cache = Arc::new(
            WarmCache::open(
                cache_root.clone(),
                CacheConfig {
                    enabled: true,
                    max_bytes: 2_500,
                    memory_max_bytes: 1024,
                },
            )
            .unwrap(),
        );

        for (wl, byte) in [("sess-1", b'1'), ("sess-2", b'2'), ("sess-3", b'3')] {
            let work = tmp.0.join(format!("src-{wl}"));
            std::fs::create_dir_all(&work).unwrap();
            std::fs::write(work.join("blob.bin"), vec![byte; 1_000]).unwrap();
            let cached = cache
                .put_workspace("personal", wl, &work, Some(format!("sha-{wl}")), None)
                .await
                .unwrap();
            assert!(cached);
            assert!(!work.exists(), "put_workspace moves work dir atomically");
        }

        // 3 * 1000B > 2500B -> sess-1 evicted, sess-2 and sess-3 retained.
        assert_eq!(cache.workspace_bytes(), 2_000);
        assert!(cache.peek_workspace("personal", "sess-1").is_none());
        assert!(cache.peek_workspace("personal", "sess-2").is_some());
        assert!(cache.peek_workspace("personal", "sess-3").is_some());
        // Strict org isolation: seven30 cannot see personal's cached sessions.
        assert!(cache.peek_workspace("seven30", "sess-2").is_none());

        // Plant a corrupt workspace entry and a leftover temp dir on disk, then
        // reopen with a tighter cap (1200B) to verify boot cleanup & pruning.
        let corrupt = cache_root
            .join(WORKSPACES_DIR)
            .join("personal")
            .join("corrupt-sess");
        std::fs::create_dir_all(corrupt.join(WORK_SUBDIR)).unwrap();
        std::fs::write(corrupt.join(META_FILE), b"not valid json").unwrap();
        let temp_leftover = cache_root
            .join(WORKSPACES_DIR)
            .join("personal")
            .join(".tmp-crash-1");
        std::fs::create_dir_all(&temp_leftover).unwrap();

        drop(cache);
        let reopened = WarmCache::open(
            cache_root.clone(),
            CacheConfig {
                enabled: true,
                max_bytes: 1_200,
                memory_max_bytes: 1024,
            },
        )
        .unwrap();
        assert!(!corrupt.exists(), "corrupt entry must be pruned on boot");
        assert!(
            !temp_leftover.exists(),
            "partial temp dir must be pruned on boot"
        );
        assert!(reopened.workspace_bytes() <= 1_200);
        assert!(reopened.peek_workspace("personal", "sess-2").is_none());
        assert!(reopened.peek_workspace("personal", "sess-3").is_some());
    }

    #[tokio::test]
    async fn memory_cache_falls_back_cleanly_if_cached_file_vanishes() {
        let tmp = TempDir::new("mem-vanish");
        let cache =
            Arc::new(WarmCache::open(tmp.0.join(CACHE_DIR_NAME), CacheConfig::default()).unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);
        let app = Router::new().route(
            "/doc.md",
            get(move || {
                let hits = Arc::clone(&hits_srv);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    "recovered content"
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = reqwest::Client::new();
        let input = vec![InputFile {
            url: Url::parse(&format!("{base}/doc.md")).unwrap(),
            path: "store/doc.md".to_owned(),
            modified: Some(1_700_000_010),
            sha256: None,
            size: None,
            slot: None,
            entry_path: None,
            media: None,
        }];
        cache
            .fetch_memory_files(&client, "personal", &input, &tmp.0.join("r1"))
            .await
            .unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Delete the cached file behind the cache's back.
        let key = memory_cache_key("personal", &input[0].url, 1_700_000_010);
        std::fs::remove_file(cache.root().join(MEMORY_DIR).join("personal").join(key)).unwrap();

        // Next fetch must fall back cleanly to S3 and succeed.
        let stats = cache
            .fetch_memory_files(&client, "personal", &input, &tmp.0.join("r2"))
            .await
            .unwrap();
        assert_eq!(stats, MemoryFetchStats { hits: 0, misses: 1 });
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        assert_eq!(
            std::fs::read(tmp.0.join("r2/store/doc.md")).unwrap(),
            b"recovered content"
        );
        server.abort();
    }
}
