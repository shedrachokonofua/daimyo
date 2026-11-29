//! Per-run attachment-resolved memory mounts, `memoryBrief`, direct S3+API
//! memory syncing, built-in `memory_search` / `recall_search`, and org-scoped
//! read-only PVC mount resolution (`spec.mounts`).
//!
//! **No owner-derived scoping (`scope: perUser` / `<owner>` prefix expansion)**
//! lives here: the set of attached memory stores comes purely from the run's
//! live attachments (`GrantsFile.memory` + `LaunchSpec.memory_fetch`) and is
//! resolved dynamically per run / turn, never fixed at pool or session
//! creation.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use daimyo_types::grants::GrantsFile;
use daimyo_types::memory::{
    BaselineDoc, CurrentDoc, MAX_DOC_BYTES, MAX_SYNC_CHANGES, MemoryAccess, MemoryStorage,
    MemorySync, PodMount, SyncChange, SyncMount, SyncRequest, SyncSummary, mount_dir,
    validate_path, validate_store,
};
use daimyo_types::mounts::AgentMount;
use hmac::{Hmac, KeyInit, Mac};
use molecule_host::workspace::{ExtraMount, WorkspaceMode};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::config::RunnerMount;
use crate::grants::GrantsCell;

/// Built-in MCP tool name for searching attached memory stores + past conversations.
pub const MEMORY_SEARCH_TOOL: &str = "mcp__daimyo__memory_search";

/// Built-in MCP tool name for searching past conversations alone.
pub const RECALL_SEARCH_TOOL: &str = "mcp__daimyo__recall_search";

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
const SAID_HITS: u64 = 4;
const DEFAULT_INTERVAL_SECS: u64 = 60;
const SYNC_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------------------
// Org-scoped Read-Only PVC Mount Resolution (`spec.mounts`)
// ---------------------------------------------------------------------------

/// One resolved read-only PVC mount backed by an org-scoped [`RunnerMount`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedPvcMount {
    /// Mount name (`/mnt/<name>`).
    pub name: String,
    /// Validated host directory inside the runner container.
    pub host_dir: PathBuf,
}

impl ResolvedPvcMount {
    /// Converts into a read-only molecule [`ExtraMount`] at `/mnt/<name>`.
    pub fn to_extra_mount(&self) -> anyhow::Result<ExtraMount> {
        ExtraMount::new(
            format!("/mnt/{}", self.name),
            self.host_dir.clone(),
            WorkspaceMode::ReadOnly,
        )
    }

    /// Converts into a read-only sidecar [`MountRoot`] for `$file`/`$out`.
    pub fn to_file_root(&self) -> daimyo_sidecar::files::MountRoot {
        daimyo_sidecar::files::MountRoot {
            name: self.name.clone(),
            dir: self.host_dir.clone(),
            read_only: true,
        }
    }
}

/// Validates and resolves `spec_mounts` against the runner's org-scoped
/// `allowlist`. Strictly fail-closed:
///
/// - Any read-write mount (`!mount.read_only`) is rejected.
/// - Only an entry in `allowlist` matching BOTH `org` AND `mount.claim` with
///   `read_only == true` is accepted.
/// - Optional `sub_path` is checked to stay strictly inside the allowed host
///   directory after canonicalization (no `..` or escaping symlink).
pub fn resolve_pvc_mounts(
    org: &str,
    spec_mounts: &[AgentMount],
    allowlist: &[RunnerMount],
) -> Result<Vec<ResolvedPvcMount>, String> {
    daimyo_types::mounts::validate_mounts(spec_mounts)?;
    let mut resolved = Vec::with_capacity(spec_mounts.len());
    for mount in spec_mounts {
        if !mount.read_only {
            return Err(format!(
                "mount {:?} is read-write; molecule only supports read-only PVC mounts",
                mount.name
            ));
        }
        let Some(allowed) = allowlist
            .iter()
            .find(|entry| entry.org == org && entry.claim == mount.claim && entry.read_only)
        else {
            return Err(format!(
                "mount {:?} (claim {:?}) is not allowed for org {org:?} on this runner",
                mount.name, mount.claim
            ));
        };
        let base = std::fs::canonicalize(&allowed.path).map_err(|err| {
            format!(
                "mount {:?} host path {} is unavailable: {err}",
                mount.name,
                allowed.path.display()
            )
        })?;
        if !base.is_dir() {
            return Err(format!(
                "mount {:?} host path {} is not a directory",
                mount.name,
                allowed.path.display()
            ));
        }
        let host_dir = if let Some(sub) = &mount.sub_path {
            let mut candidate = base.clone();
            for comp in Path::new(sub).components() {
                match comp {
                    Component::Normal(part) => candidate.push(part),
                    Component::CurDir => {}
                    _ => {
                        return Err(format!(
                            "mount {:?} subPath {sub:?} escapes its claim",
                            mount.name
                        ));
                    }
                }
            }
            let real = std::fs::canonicalize(&candidate).map_err(|err| {
                format!(
                    "mount {:?} subPath {sub:?} is unavailable: {err}",
                    mount.name
                )
            })?;
            if !real.starts_with(&base) || !real.is_dir() {
                return Err(format!(
                    "mount {:?} subPath {sub:?} leaves its claim or is not a directory",
                    mount.name
                ));
            }
            real
        } else {
            base
        };
        resolved.push(ResolvedPvcMount {
            name: mount.name.clone(),
            host_dir,
        });
    }
    Ok(resolved)
}

// ---------------------------------------------------------------------------
// Per-Run Memory Mount Resolution (Attachment-Driven, No Owner Scoping)
// ---------------------------------------------------------------------------

/// One attached memory store resolved for a turn on disk under
/// `<run.dirs.root>/memory/<store>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedMemoryMount {
    /// Attached store id.
    pub store: String,
    /// Guest path `/memory/<store>`.
    pub guest_path: String,
    /// Host path `<run.dirs.root>/memory/<store>`.
    pub host_dir: PathBuf,
    /// Access level (`read` or `write`).
    pub access: MemoryAccess,
}

impl ResolvedMemoryMount {
    /// Converts into a molecule [`ExtraMount`] with RO/RW matching `access`.
    pub fn to_extra_mount(&self) -> anyhow::Result<ExtraMount> {
        let mode = match self.access {
            MemoryAccess::Read => WorkspaceMode::ReadOnly,
            MemoryAccess::Write => WorkspaceMode::ReadWrite,
        };
        ExtraMount::new(self.guest_path.clone(), self.host_dir.clone(), mode)
    }
}

/// Resolves the active memory store mounts from `grants` for this run/turn,
/// ensuring each attached store directory exists under `memory_root`.
pub fn resolve_memory_mounts(
    memory_root: &Path,
    grants: &GrantsFile,
) -> anyhow::Result<Vec<ResolvedMemoryMount>> {
    let Some(memory) = &grants.memory else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(memory.mounts.len());
    for mount in &memory.mounts {
        let store = validate_store(&mount.store).map_err(|e| anyhow::anyhow!("{e}"))?;
        let host_dir = memory_root.join(&store);
        std::fs::create_dir_all(&host_dir)?;
        out.push(ResolvedMemoryMount {
            guest_path: mount_dir(&store),
            store,
            host_dir,
            access: mount.access,
        });
    }
    Ok(out)
}

/// Builds the `DAIMYO_MEMORY` environment variable for `mounts`, if non-empty.
pub fn memory_env_var(mounts: &[ResolvedMemoryMount]) -> Option<(String, String)> {
    if mounts.is_empty() {
        return None;
    }
    let pod_mounts: Vec<PodMount> = mounts
        .iter()
        .map(|m| PodMount {
            store: m.store.clone(),
            path: m.guest_path.clone(),
            access: m.access,
            scope: "shared".to_owned(),
            description: None,
            instructions: None,
        })
        .collect();
    daimyo_types::memory::pod_mounts_json(&pod_mounts)
        .map(|json| (daimyo_types::contract::env::MEMORY.to_owned(), json))
}

// ---------------------------------------------------------------------------
// memoryBrief (Port of sdk/typescript/daimyo-agent-sdk/src/harness/memory-brief.ts)
// ---------------------------------------------------------------------------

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
}

/// Renders the `[Your memory: ...]` block prepended to a turn prompt when one
/// or more memory stores are attached. Returns `None` when `mounts` is empty.
pub fn render_memory_brief(
    mounts: &[ResolvedMemoryMount],
    shown: &mut IndexShown,
) -> Option<String> {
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
                let modified_ms = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);
                files.push(MemoryFile { path, modified_ms });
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
        .map(|f| format!("- {}, written {}", f.path, format_stamp(f.modified_ms)))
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
    mount: &ResolvedMemoryMount,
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

// ---------------------------------------------------------------------------
// Direct S3 + Daimyo API Memory Syncer
// ---------------------------------------------------------------------------

/// Counts returned by [`MoleculeMemorySyncer::sync_once`] (matches sidecar JSON).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncResult {
    /// Write mounts examined.
    pub mounts: u64,
    /// Objects uploaded to S3.
    pub uploaded: u64,
    /// Objects deleted from S3.
    pub deleted: u64,
    /// New versions recorded by the engine.
    pub versions: u64,
    /// Unchanged documents reported.
    pub unchanged: u64,
    /// Refused files (too big, invalid path, etc.).
    pub refused: u64,
    /// Documents merged with concurrent writers.
    pub merged: u64,
    /// Remote documents pulled locally during reconciliation.
    pub pulled: u64,
    /// Local files removed during reconciliation.
    pub removed: u64,
    /// Mounts whose sync failed (retried next tick).
    pub failed: u64,
}

/// Per-run memory syncer: reads attached stores and credentials dynamically
/// from `grants`, uploads changed files directly to S3 with AWS SigV4, reports
/// changes to Daimyo API `/v1/memory-stores/{store}:sync`, and reconciles
/// concurrent remote writes back to disk.
pub struct MoleculeMemorySyncer {
    memory_root: PathBuf,
    grants: Arc<GrantsCell>,
    baselines: HashMap<String, HashMap<String, BaselineDoc>>,
    client: reqwest::Client,
}

impl MoleculeMemorySyncer {
    /// Creates a new syncer rooted at `<run.dirs.root>/memory`.
    pub fn new(memory_root: PathBuf, grants: Arc<GrantsCell>) -> Self {
        let client = reqwest::Client::builder()
            .timeout(SYNC_REQUEST_TIMEOUT)
            .build()
            .expect("memory sync HTTP client");
        Self {
            memory_root,
            grants,
            baselines: HashMap::new(),
            client,
        }
    }

    /// Configured periodic sync interval from live grants (default 60s, min 1s).
    pub fn interval(&self) -> Duration {
        let secs = self
            .grants
            .current()
            .file
            .memory
            .as_ref()
            .map(|m| m.interval_secs)
            .unwrap_or(DEFAULT_INTERVAL_SECS);
        Duration::from_secs(if secs == 0 {
            DEFAULT_INTERVAL_SECS
        } else {
            secs
        })
    }

    /// Syncs every attached `write` store once. Failures are per-store and
    /// never fatal; failed stores retain their baseline and retry next tick.
    pub async fn sync_once(&mut self) -> SyncResult {
        let mut result = SyncResult::default();
        let current = self.grants.current();
        let Some(memory) = current.file.memory.clone() else {
            return result;
        };
        let Some((api_url, api_token)) = current.daimyo_api() else {
            return result;
        };
        let api_url = api_url.clone();
        let api_token = api_token.expose().to_owned();

        // Seed baselines for any newly attached store.
        for mount in &memory.mounts {
            if mount.access.is_write() && !self.baselines.contains_key(&mount.store) {
                let map = mount
                    .baseline
                    .iter()
                    .map(|doc| (doc.path.clone(), doc.clone()))
                    .collect();
                self.baselines.insert(mount.store.clone(), map);
            }
        }

        for mount in &memory.mounts {
            if !mount.access.is_write() {
                continue;
            }
            result.mounts += 1;
            if let Err(err) = self
                .sync_mount(&memory, mount, &api_url, &api_token, &mut result)
                .await
            {
                result.failed += 1;
                tracing::warn!(store = %mount.store, error = %err, "molecule memory sync failed");
            }
        }
        result
    }

    async fn sync_mount(
        &mut self,
        memory: &MemorySync,
        mount: &SyncMount,
        api_url: &url::Url,
        api_token: &str,
        result: &mut SyncResult,
    ) -> Result<(), String> {
        let store = validate_store(&mount.store).map_err(|e| e.to_string())?;
        let dir = self.memory_root.join(&store);
        if !dir.is_dir() {
            return Err(format!("memory mount {} does not exist", dir.display()));
        }
        let scan = scan_mount(&dir)?;
        result.refused += scan.refused.len() as u64;
        let baseline = self.baselines.get(&store).cloned().unwrap_or_default();
        let changes = diff_changes(&scan, &baseline);

        if !changes.is_empty() {
            let storage = memory
                .storage
                .as_ref()
                .ok_or_else(|| "memory sync has no S3 storage credential".to_owned())?;
            for change in &changes {
                let key = format!("{}{}", mount.prefix, change.path);
                if change.deleted {
                    s3_delete(&self.client, storage, &memory.bucket, &key).await?;
                    result.deleted += 1;
                } else {
                    let bytes = tokio::fs::read(dir.join(&change.path))
                        .await
                        .map_err(|e| format!("reading {}: {e}", change.path))?;
                    s3_put(&self.client, storage, &memory.bucket, &key, bytes).await?;
                    result.uploaded += 1;
                }
            }
        }

        let known = Some(baseline.values().cloned().collect::<Vec<_>>());
        let mut current_docs = None;
        let chunks: Vec<&[SyncChange]> = if changes.is_empty() {
            vec![&[]]
        } else {
            changes.chunks(MAX_SYNC_CHANGES).collect()
        };
        for chunk in chunks {
            let url = api_url
                .join(&format!("v1/memory-stores/{store}:sync"))
                .map_err(|e| e.to_string())?;
            let req = SyncRequest {
                changes: chunk.to_vec(),
                known: known.clone(),
            };
            let resp = self
                .client
                .post(url)
                .bearer_auth(api_token)
                .json(&req)
                .send()
                .await
                .map_err(|e| format!("reporting sync for {store}: {e}"))?;
            if !resp.status().is_success() {
                return Err(format!(
                    "sync report for {store} returned {}",
                    resp.status()
                ));
            }
            let summary: SyncSummary = resp
                .json()
                .await
                .map_err(|e| format!("decoding sync summary for {store}: {e}"))?;
            result.versions += summary.versions;
            result.unchanged += summary.unchanged;
            result.refused += summary.refused;
            result.merged += summary.merged;
            current_docs = summary.current;
        }

        let next = match current_docs {
            Some(docs) => reconcile(&self.client, &dir, &scan, &baseline, docs, result).await,
            None => scanned_baseline(&scan, &baseline),
        };
        self.baselines.insert(store, next);
        Ok(())
    }
}

struct DocState {
    sha256: String,
    size_bytes: i64,
}

struct Scan {
    files: HashMap<String, DocState>,
    refused: BTreeSet<String>,
}

fn scan_mount(root: &Path) -> Result<Scan, String> {
    let mut scan = Scan {
        files: HashMap::new(),
        refused: BTreeSet::new(),
    };
    let mut pending = vec![String::new()];
    while let Some(rel) = pending.pop() {
        let dir = if rel.is_empty() {
            root.to_path_buf()
        } else {
            root.join(&rel)
        };
        let entries =
            std::fs::read_dir(&dir).map_err(|e| format!("reading {}: {e}", dir.display()))?;
        for entry in entries {
            let entry = entry.map_err(|e| e.to_string())?;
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
            let full = root.join(&path);
            let meta = std::fs::symlink_metadata(&full)
                .map_err(|e| format!("stat {}: {e}", full.display()))?;
            if meta.file_type().is_symlink() {
                scan.refused.insert(path);
                continue;
            }
            if meta.is_dir() {
                pending.push(path);
            } else if meta.is_file() {
                if validate_path(&path).is_err() || meta.len() as usize > MAX_DOC_BYTES {
                    scan.refused.insert(path);
                    continue;
                }
                let bytes =
                    std::fs::read(&full).map_err(|e| format!("reading {}: {e}", full.display()))?;
                if bytes.len() > MAX_DOC_BYTES {
                    scan.refused.insert(path);
                    continue;
                }
                let sha256 = hex::encode(Sha256::digest(&bytes));
                scan.files.insert(
                    path,
                    DocState {
                        sha256,
                        size_bytes: bytes.len() as i64,
                    },
                );
            }
        }
    }
    Ok(scan)
}

fn diff_changes(scan: &Scan, baseline: &HashMap<String, BaselineDoc>) -> Vec<SyncChange> {
    let mut changes = Vec::new();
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
                base_sha256: baseline.get(path).map(|d| d.sha256.clone()),
            });
        }
    }
    for (path, base) in baseline {
        if !scan.files.contains_key(path) && !scan.refused.contains(path) {
            changes.push(SyncChange {
                path: path.clone(),
                sha256: None,
                size_bytes: 0,
                deleted: true,
                base_sha256: Some(base.sha256.clone()),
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
        .map(|(path, st)| {
            (
                path.clone(),
                BaselineDoc {
                    path: path.clone(),
                    sha256: st.sha256.clone(),
                    size_bytes: st.size_bytes,
                },
            )
        })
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
    let mut next = HashMap::new();
    let mut live = BTreeSet::new();
    for doc in current {
        live.insert(doc.path.clone());
        let local = scan.files.get(&doc.path);
        let base = baseline.get(&doc.path);
        let agreed = BaselineDoc {
            path: doc.path.clone(),
            sha256: doc.sha256.clone(),
            size_bytes: doc.size_bytes,
        };
        if local.is_some_and(|l| l.sha256 == doc.sha256) {
            next.insert(doc.path.clone(), agreed);
            continue;
        }
        if scan.refused.contains(&doc.path) {
            if let Some(b) = base {
                next.insert(doc.path.clone(), b.clone());
            }
            continue;
        }
        let edited = local.map(|l| &l.sha256) != base.map(|b| &b.sha256);
        if edited && base.is_some_and(|b| b.sha256 == doc.sha256) {
            if let Some(b) = base {
                next.insert(doc.path.clone(), b.clone());
            }
            continue;
        }
        if !file_still_matches(dir, &doc.path, local) {
            if let Some(b) = base {
                next.insert(doc.path.clone(), b.clone());
            }
            continue;
        }
        if let Some(url_str) = doc.url.as_deref()
            && validate_path(&doc.path).is_ok()
            && let Ok(resp) = client.get(url_str).send().await
            && resp.status().is_success()
            && let Ok(bytes) = resp.bytes().await
            && bytes.len() <= MAX_DOC_BYTES
        {
            let target = dir.join(&doc.path);
            if let Some(parent) = target.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if std::fs::write(&target, &bytes).is_ok() {
                set_mtime(&target, doc.modified);
                result.pulled += 1;
                next.insert(doc.path.clone(), agreed);
                continue;
            }
        }
        if let Some(b) = base {
            next.insert(doc.path.clone(), b.clone());
        }
    }
    for (path, base) in baseline {
        if live.contains(path) || scan.refused.contains(path) {
            continue;
        }
        let local = scan.files.get(path);
        if local.is_some_and(|l| l.sha256 == base.sha256) && file_still_matches(dir, path, local) {
            if std::fs::remove_file(dir.join(path)).is_ok() {
                result.removed += 1;
            } else {
                next.insert(path.clone(), base.clone());
            }
        } else if local.is_some() {
            next.insert(path.clone(), base.clone());
        }
    }
    next
}

fn file_still_matches(dir: &Path, path: &str, scanned: Option<&DocState>) -> bool {
    let full = dir.join(path);
    match scanned {
        None => !full.exists(),
        Some(st) => std::fs::read(&full)
            .map(|b| hex::encode(Sha256::digest(&b)) == st.sha256)
            .unwrap_or(false),
    }
}

fn set_mtime(path: &Path, modified_unix: i64) {
    if modified_unix >= 0 {
        let time = UNIX_EPOCH + Duration::from_secs(modified_unix as u64);
        let _ = std::fs::File::options()
            .write(true)
            .open(path)
            .and_then(|f| f.set_modified(time));
    }
}

// ---------------------------------------------------------------------------
// Direct AWS SigV4 Path-Style S3 PUT & DELETE
// ---------------------------------------------------------------------------

type HmacSha256 = Hmac<Sha256>;

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = <HmacSha256 as KeyInit>::new_from_slice(key).expect("HMAC accepts any key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sigv4_encode_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for b in path.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn build_s3_request(
    client: &reqwest::Client,
    method: reqwest::Method,
    storage: &MemoryStorage,
    bucket: &str,
    key: &str,
    body: Vec<u8>,
) -> Result<reqwest::RequestBuilder, String> {
    let base = storage.endpoint.as_str().trim_end_matches('/');
    let encoded_key = sigv4_encode_path(key.trim_start_matches('/'));
    let full_url = format!("{base}/{bucket}/{encoded_key}");
    let parsed = url::Url::parse(&full_url).map_err(|e| format!("invalid S3 URL: {e}"))?;
    let host = match parsed.port() {
        Some(port) => format!("{}:{port}", parsed.host_str().unwrap_or("")),
        None => parsed.host_str().unwrap_or("").to_owned(),
    };
    let canonical_uri = parsed.path().to_owned();
    let payload_hash = hex::encode(Sha256::digest(&body));
    let now = Utc::now();
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();

    let canonical_headers =
        format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_request = format!(
        "{}\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}",
        method.as_str()
    );
    let scope = format!("{date_stamp}/{}/s3/aws4_request", storage.region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical_request.as_bytes()))
    );
    let k_date = hmac_sha256(
        format!("AWS4{}", storage.secret_access_key.expose()).as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, storage.region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        storage.access_key_id
    );

    let mut req = client
        .request(method, parsed)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .header("authorization", authorization);
    if !body.is_empty() {
        req = req.body(body);
    }
    Ok(req)
}

async fn s3_put(
    client: &reqwest::Client,
    storage: &MemoryStorage,
    bucket: &str,
    key: &str,
    bytes: Vec<u8>,
) -> Result<(), String> {
    let resp = build_s3_request(client, reqwest::Method::PUT, storage, bucket, key, bytes)?
        .send()
        .await
        .map_err(|e| format!("S3 PUT {key}: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("S3 PUT {key} returned {}", resp.status()));
    }
    Ok(())
}

async fn s3_delete(
    client: &reqwest::Client,
    storage: &MemoryStorage,
    bucket: &str,
    key: &str,
) -> Result<(), String> {
    let resp = build_s3_request(
        client,
        reqwest::Method::DELETE,
        storage,
        bucket,
        key,
        Vec::new(),
    )?
    .send()
    .await
    .map_err(|e| format!("S3 DELETE {key}: {e}"))?;
    if !resp.status().is_success() && resp.status() != reqwest::StatusCode::NOT_FOUND {
        return Err(format!("S3 DELETE {key} returned {}", resp.status()));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Built-in `mcp__daimyo__memory_search` & `mcp__daimyo__recall_search`
// ---------------------------------------------------------------------------

/// Tool spec for `mcp__daimyo__memory_search`.
pub fn memory_search_spec() -> molecule_host::hooks::ToolSpec {
    molecule_host::hooks::ToolSpec {
        name: MEMORY_SEARCH_TOOL.to_owned(),
        title: Some("Search Memory".to_owned()),
        description: "Searches what is known about the person you are working for: the memory stores attached to this run and your past conversations with them. 'items' are memory documents, best first (with no 'store' and several mounts, every mount merged by score): open one to read it whole. 'conversations' are passages of what was said, each with when. Search here before you say you do not know something about them.".to_owned(),
        parameters_json: json!({
            "type": "object",
            "properties": {
                "query": { "type": "string", "description": "What to search for." },
                "store": { "type": "string", "description": "The mounted store to search; defaults to all attached mounts." },
                "limit": { "type": "integer", "description": "Most hits to return." }
            },
            "required": ["query"],
            "additionalProperties": false
        })
        .to_string(),
        output_schema_json: None,
        annotations_json: Some(json!({"readOnlyHint": true, "idempotentHint": true}).to_string()),
    }
}

/// Tool spec for `mcp__daimyo__recall_search`.
pub fn recall_search_spec() -> molecule_host::hooks::ToolSpec {
    molecule_host::hooks::ToolSpec {
        name: RECALL_SEARCH_TOOL.to_owned(),
        title: Some("Search Past Conversations".to_owned()),
        description: "Searches your past conversations with the person you are working for, and nothing else: what they said and what was answered, by you or by another agent that shares this memory. memory_search already returns the best few passages; use this one for more of them or for a span of dates. Each hit is a passage with when it was said.".to_owned(),
        parameters_json: json!({
            "type": "object",
            "properties": {
                "query": { "type": "string", "description": "What to look for, as a question or as words." },
                "limit": { "type": "integer", "description": "Most passages to return (default 8, at most 20)." },
                "since": { "type": "string", "description": "Only what was said on or after this date (2026-11-01) or RFC 3339 time." },
                "until": { "type": "string", "description": "Only what was said before this date or time." }
            },
            "required": ["query"],
            "additionalProperties": false
        })
        .to_string(),
        output_schema_json: None,
        annotations_json: Some(json!({"readOnlyHint": true, "idempotentHint": true}).to_string()),
    }
}

/// Executes `mcp__daimyo__memory_search` against the run's live attached stores
/// and Daimyo API token.
pub async fn exec_memory_search(
    grants: &GrantsCell,
    args_json: &str,
) -> anyhow::Result<molecule_host::hooks::ToolOutput> {
    let args: Value = serde_json::from_str(args_json)?;
    let query = args
        .get("query")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("memory_search requires a string 'query'"))?;
    let limit = args.get("limit").and_then(Value::as_u64);
    let current = grants.current();
    let (api_url, api_token) = current
        .daimyo_api()
        .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
    let attached: Vec<String> = current
        .file
        .memory
        .as_ref()
        .map(|m| m.mounts.iter().map(|s| s.store.clone()).collect())
        .unwrap_or_default();
    let targets: Vec<String> = match args.get("store").and_then(Value::as_str) {
        Some(store) => vec![validate_store(store).map_err(|e| anyhow::anyhow!("{e}"))?],
        None if attached.is_empty() => anyhow::bail!("this run attaches no memory store"),
        None => attached,
    };
    let client = reqwest::Client::builder()
        .timeout(SYNC_REQUEST_TIMEOUT)
        .build()?;
    let token = api_token.expose();

    let docs_fut = async {
        let mut hits: Vec<Value> = Vec::new();
        let mut answered = 0usize;
        let mut last_err = None;
        for store in &targets {
            let mut body = json!({ "query": query });
            if let Some(lim) = limit {
                body["limit"] = json!(lim);
            }
            let url = api_url.join(&format!("v1/memory-stores/{store}:search"))?;
            let resp = client.post(url).bearer_auth(token).json(&body).send().await;
            match resp {
                Ok(r) if r.status().is_success() => {
                    let text = r.text().await.unwrap_or_default();
                    if targets.len() == 1 {
                        return Ok(text);
                    }
                    answered += 1;
                    if let Ok(val) = serde_json::from_str::<Value>(&text)
                        && let Some(items) = val.get("items").and_then(Value::as_array)
                    {
                        hits.extend(items.iter().cloned());
                    }
                }
                Ok(r) => {
                    last_err = Some(format!("memory search for {store} answered {}", r.status()));
                }
                Err(e) => {
                    last_err = Some(e.to_string());
                }
            }
        }
        if answered == 0 {
            anyhow::bail!(
                "{}",
                last_err.unwrap_or_else(|| "no memory store answered".to_owned())
            );
        }
        hits.sort_by(|a, b| {
            let l = a.get("score").and_then(Value::as_f64).unwrap_or(0.0);
            let r = b.get("score").and_then(Value::as_f64).unwrap_or(0.0);
            r.partial_cmp(&l).unwrap_or(std::cmp::Ordering::Equal)
        });
        Ok(serde_json::to_string(&json!({ "items": hits }))?)
    };

    let recall_fut = async {
        let Ok(url) = api_url.join("v1/recall:search") else {
            return Vec::new();
        };
        let Ok(resp) = client
            .post(url)
            .bearer_auth(token)
            .json(&json!({ "query": query, "limit": SAID_HITS }))
            .send()
            .await
        else {
            return Vec::new();
        };
        if !resp.status().is_success() {
            return Vec::new();
        }
        resp.json::<Value>()
            .await
            .ok()
            .and_then(|v| v.get("items")?.as_array().cloned())
            .unwrap_or_default()
    };

    let (docs_res, said) = tokio::join!(docs_fut, recall_fut);
    let mut body = docs_res?;
    if !said.is_empty()
        && let Ok(Value::Object(mut obj)) = serde_json::from_str::<Value>(&body)
    {
        obj.insert("conversations".to_owned(), Value::Array(said));
        body = serde_json::to_string(&Value::Object(obj)).unwrap_or(body);
    }
    Ok(molecule_host::hooks::ToolOutput {
        text: body,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: None,
        is_error: false,
    })
}

/// Executes `mcp__daimyo__recall_search` against Daimyo API `/v1/recall:search`.
pub async fn exec_recall_search(
    grants: &GrantsCell,
    args_json: &str,
) -> anyhow::Result<molecule_host::hooks::ToolOutput> {
    let args: Value = serde_json::from_str(args_json)?;
    let query = args
        .get("query")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("recall_search requires a string 'query'"))?;
    let mut body = json!({ "query": query });
    if let Some(limit) = args.get("limit").and_then(Value::as_u64) {
        body["limit"] = json!(limit);
    }
    for key in ["since", "until"] {
        if let Some(val) = args.get(key).and_then(Value::as_str) {
            body[key] = json!(val);
        }
    }
    let current = grants.current();
    let (api_url, api_token) = current
        .daimyo_api()
        .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
    let url = api_url.join("v1/recall:search")?;
    let client = reqwest::Client::builder()
        .timeout(SYNC_REQUEST_TIMEOUT)
        .build()?;
    let resp = client
        .post(url)
        .bearer_auth(api_token.expose())
        .json(&body)
        .send()
        .await?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        anyhow::bail!("recall_search answered {status}: {text}");
    }
    Ok(molecule_host::hooks::ToolOutput {
        text,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: None,
        is_error: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::grants::{IssuedGrant, SecretString};
    use daimyo_types::ids::SessionId;
    use daimyo_types::workload::Workload;

    #[test]
    fn pvc_mount_resolution_is_org_scoped_and_fail_closed() {
        let dir = std::env::temp_dir().join(format!("pvc-test-{}", ulid::Ulid::generate()));
        let annas = dir.join("annas");
        std::fs::create_dir_all(annas.join("books")).unwrap();

        let allowlist = vec![RunnerMount {
            org: "personal".to_owned(),
            claim: "annas-downloads".to_owned(),
            path: annas.clone(),
            read_only: true,
        }];
        let ro = AgentMount {
            name: "annas".to_owned(),
            claim: "annas-downloads".to_owned(),
            read_only: true,
            sub_path: Some("books".to_owned()),
        };
        let ok = resolve_pvc_mounts("personal", std::slice::from_ref(&ro), &allowlist).unwrap();
        assert_eq!(ok.len(), 1);
        assert_eq!(ok[0].name, "annas");
        assert!(ok[0].host_dir.ends_with("books"));

        // Cross-org access is refused.
        assert!(resolve_pvc_mounts("other-org", std::slice::from_ref(&ro), &allowlist).is_err());

        // Read-write mount is refused.
        let mut rw = ro.clone();
        rw.read_only = false;
        assert!(resolve_pvc_mounts("personal", &[rw], &allowlist).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn memory_brief_shows_index_and_three_newest_journals_with_30_turn_dedup() {
        let dir = std::env::temp_dir().join(format!("mem-brief-{}", ulid::Ulid::generate()));
        let store_dir = dir.join("personal");
        std::fs::create_dir_all(store_dir.join("journal")).unwrap();
        std::fs::write(
            store_dir.join("MEMORY.md"),
            "# Index\nPrefers concise replies.\n",
        )
        .unwrap();
        for day in [
            "2026-11-24.md",
            "2026-11-25.md",
            "2026-11-26.md",
            "2026-11-27.md",
        ] {
            std::fs::write(
                store_dir.join("journal").join(day),
                format!("Notes for {day}\n"),
            )
            .unwrap();
        }
        let mounts = vec![ResolvedMemoryMount {
            store: "personal".to_owned(),
            guest_path: "/memory/personal".to_owned(),
            host_dir: store_dir.clone(),
            access: MemoryAccess::Write,
        }];
        let mut shown = IndexShown::default();
        let first = render_memory_brief(&mounts, &mut shown).unwrap();
        assert!(first.contains("[Your memory:"));
        assert!(first.contains("Prefers concise replies."));
        assert!(first.contains("Notes for 2026-11-27.md"));
        assert!(first.contains("Notes for 2026-11-25.md"));
        assert!(!first.contains("Notes for 2026-11-24.md"));

        // Next turn does not repeat unchanged MEMORY.md / journals.
        let second = render_memory_brief(&mounts, &mut shown).unwrap();
        assert!(!second.contains("Prefers concise replies."));

        // After 29 more turns (30 total), it is shown again.
        let mut reshown = false;
        for _ in 0..30 {
            let b = render_memory_brief(&mounts, &mut shown).unwrap();
            if b.contains("Prefers concise replies.") {
                reshown = true;
                break;
            }
        }
        assert!(reshown);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn direct_s3_and_api_memory_syncer_uploads_and_reconciles() {
        let uploaded = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let uploaded_c = uploaded.clone();
        let reported = Arc::new(std::sync::Mutex::new(Vec::<SyncRequest>::new()));
        let reported_c = reported.clone();

        let app = axum::Router::new()
            .route(
                "/bucket/{*key}",
                axum::routing::put(
                    move |axum::extract::Path(key): axum::extract::Path<String>,
                          headers: axum::http::HeaderMap,
                          body: bytes::Bytes| {
                        let uploaded = uploaded_c.clone();
                        async move {
                            assert!(
                                headers
                                    .get("authorization")
                                    .unwrap()
                                    .to_str()
                                    .unwrap()
                                    .starts_with("AWS4-HMAC-SHA256")
                            );
                            uploaded
                                .lock()
                                .unwrap()
                                .push((key, String::from_utf8_lossy(&body).into_owned()));
                            axum::http::StatusCode::OK
                        }
                    },
                )
                .delete(|| async { axum::http::StatusCode::NO_CONTENT }),
            )
            .route(
                "/v1/memory-stores/{action}",
                axum::routing::post(
                    move |axum::extract::Path(action): axum::extract::Path<String>,
                          axum::Json(body): axum::Json<Value>| {
                        let reported = reported_c.clone();
                        async move {
                            if action.ends_with(":sync") {
                                let req: SyncRequest = serde_json::from_value(body).unwrap();
                                reported.lock().unwrap().push(req);
                                axum::Json(
                                    json!({"versions": 1, "unchanged": 0, "refused": 0, "merged": 0}),
                                )
                            } else if action.ends_with(":search") {
                                axum::Json(
                                    json!({"items": [{"path": "MEMORY.md", "score": 0.9}]}),
                                )
                            } else {
                                panic!("unexpected route: {action}");
                            }
                        }
                    },
                ),
            )
            .route(
                "/v1/recall:search",
                axum::routing::post(|| async {
                    axum::Json(json!({"items": [{"text": "earlier chat"}]}))
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });

        let dir = std::env::temp_dir().join(format!("mem-sync-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(dir.join("personal")).unwrap();
        std::fs::write(
            dir.join("personal/MEMORY.md"),
            "# Fact\nLives in Toronto.\n",
        )
        .unwrap();

        let session = SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
        let file = GrantsFile::new(
            Workload::Session(session),
            vec![IssuedGrant::DaimyoApi {
                name: "api".to_owned(),
                upstream: format!("http://{addr}/").parse().unwrap(),
                token: SecretString::new("api-tok"),
            }],
        )
        .with_memory(MemorySync {
            bucket: "bucket".to_owned(),
            token: SecretString::new("internal-tok"),
            interval_secs: 60,
            mounts: vec![SyncMount {
                store: "personal".to_owned(),
                dir: "/memory/personal".to_owned(),
                access: MemoryAccess::Write,
                prefix: "memory/personal/".to_owned(),
                baseline: Vec::new(),
            }],
            storage: Some(MemoryStorage {
                endpoint: format!("http://{addr}").parse().unwrap(),
                region: "us-east-1".to_owned(),
                access_key_id: "AKIAEXAMPLE".to_owned(),
                secret_access_key: SecretString::new("SECRETKEY"),
            }),
        });
        let cell = Arc::new(GrantsCell::new(file));
        let mut syncer = MoleculeMemorySyncer::new(dir.clone(), cell.clone());
        let res = syncer.sync_once().await;
        assert_eq!(res.mounts, 1);
        assert_eq!(res.uploaded, 1);
        assert_eq!(res.versions, 1);
        assert_eq!(res.failed, 0);
        assert_eq!(uploaded.lock().unwrap()[0].0, "memory/personal/MEMORY.md");
        assert_eq!(reported.lock().unwrap().len(), 1);

        // Built-in memory_search & recall_search work directly against Daimyo API.
        let search_out = exec_memory_search(&cell, r#"{"query":"Toronto"}"#)
            .await
            .unwrap();
        assert!(search_out.text.contains("MEMORY.md"));
        assert!(search_out.text.contains("earlier chat"));
        let recall_out = exec_recall_search(&cell, r#"{"query":"Toronto","limit":5}"#)
            .await
            .unwrap();
        assert!(recall_out.text.contains("earlier chat"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
