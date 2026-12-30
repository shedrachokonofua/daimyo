//! The sidecar journal: progress streamed to the org bucket as it happens (§8.7).
//!
//! A durable task's and a session's pod carry a journal sink in their grants
//! file (§9.1). The sidecar serves it on the readiness port:
//!
//! - `POST /journal/events` appends agent events; the body is a JSON array of
//!   `{"turn"?, "event"}` objects and the answer is `{"lastSequence"}`.
//! - `POST /journal/turn` starts turn `{"turn"}`: it archives what the previous
//!   turn left, then tags later archives with the new turn; the answer is
//!   `{"turn"}`.
//! - `POST /journal/sync` archives the workspace's changes into the journal;
//!   the answer is `{"synced": true}`.
//! - `GET /journal/manifest` returns the manifest the pod holds.
//!
//! Events are buffered and flushed through a hashed spool file at most every
//! `intervalSecs` and at every tool result, so serialization never duplicates
//! a whole segment in memory and the journal is never more than one interval behind the
//! agent. The manifest is rewritten after the objects it names are stored, so
//! a crash between a data PUT and the manifest loses only the uncommitted
//! flush: the recovery point is always a consistent prefix.
//!
//! A pod whose workspace `restore-journal` replayed adopts it as the
//! journal's baseline: the restored state is already the committed chain,
//! so the first sync archives only what the agent changes, not the whole
//! restore. The restore leaves a marker naming the manifest it replayed,
//! and the sidecar adopts only while that names the manifest it just read
//! — a sidecar that restarts mid-pod, or a manifest that moved since the
//! restore, re-bases the workspace instead of adopting changes the
//! journal has not committed.
//!
//! On a resumed pod the replay guard answers every tool call the crash left
//! open, each once. Tool annotations are advisory. An interrupted answer
//! includes those hints and any output already
//! journaled, so the agent decides. The answer is journaled as the call's
//! `tool_result` (§8.7).

use std::collections::{HashMap, HashSet};
use std::io::{BufWriter, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use daimyo_archive::journal::{
    CHAINS_KEPT, COMPACT_AFTER, Chain, JournalLine, JournalPosition, MANIFEST_KEY,
    MANIFEST_VERSION, Manifest, SEGMENTS_KEPT, Segment, StateObject,
    has_excluded_workspace_ancestor, is_excluded_workspace_path, now_rfc3339,
};
use daimyo_types::contract::{AgentEvent, InterruptedToolCall};
use daimyo_types::grants::JournalSink;
use http::header::HeaderValue;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Method, Request, Response, StatusCode, header};
use object_store::aws::{AwsAuthorizer, AwsCredential};
use object_store::client::HttpRequestBody;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::archive;
use crate::error::Error;
use crate::measurements::{SaveClock, SaveMeasurement, SaveStage, SystemClock};
use crate::snapshot::{spool_dir, workspace_dir};

/// One journal, shared by the readiness service, the MCP proxy and the sync loop.
pub type JournalHandle = Arc<SharedJournal>;

/// In-memory journal metadata guarded by a short-lived synchronous mutex.
///
/// This lock is NEVER held across `spawn_blocking` workspace scans/packing or
/// S3 network I/O, so MCP replay-guard checks, `/journal/position`, and
/// `/journal/manifest` stay responsive even while a workspace archive uploads.
struct JournalState {
    manifest: Manifest,
    /// Advances only after the manifest PUT succeeds, never on a failed sync.
    committed_position: Option<JournalPosition>,
    /// Lowercase hex SHA-256 of the exact `manifest.json` bytes last read on
    /// open or uploaded by `commit_manifest`.
    committed_manifest_sha256: Option<String>,
    /// Events accepted since the last flush, in order.
    pending: Vec<JournalLine>,
    /// The sequence the next accepted event gets.
    next_sequence: u64,
    /// Highest event sequence known to have completed both flush and workspace
    /// scan (used to coalesce back-to-back tool-result sync requests).
    synced_through: u64,
    /// The interrupted calls the pod armed the replay guard with, not yet
    /// answered (§8.7). Each is claimed once.
    guard: Vec<InterruptedToolCall>,
    /// The workspace as the last sync archived it, keyed by relative path.
    snapshot: HashMap<String, FileState>,
    /// Entries captured during a write must be archived again, even if stat is unchanged.
    dirty: HashSet<String>,
    /// The session turn the pod is serving, when it serves turns.
    turn: Option<u32>,
    /// Whether the first archive of this pod was written.
    based: bool,
}

/// Concurrent-safe pod journal shared between HTTP routes, MCP replay guard,
/// and the background sync loop (§8.7).
pub struct SharedJournal {
    sink: JournalSink,
    client: reqwest::Client,
    /// MCP tool annotations learned from `tools/list`, keyed `server/tool`.
    annotations: ToolAnnotationStore,
    workspace: PathBuf,
    staging: PathBuf,
    /// Short-lived lock for in-memory state; never held across blocking or S3 I/O.
    state: std::sync::Mutex<JournalState>,
    /// Serializes S3 flushes, workspace archiving, and turn transitions.
    sync_lock: Mutex<()>,
    /// What workspace saves are measured with.
    clock: Arc<dyn SaveClock>,
}

/// The journal of one pod (§8.7).
pub struct Journal {
    shared: SharedJournal,
    /// Latest manifest snapshot for `&self` callers (`Journal::manifest`).
    manifest: Manifest,
}

/// The annotations of one MCP tool, as its server advertised them (§8.7).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ToolAnnotations {
    read_only: bool,
    idempotent: bool,
}

impl ToolAnnotations {
    /// What the peer claims about repeating this tool.
    fn suggests_replay(self) -> bool {
        self.read_only || self.idempotent
    }
}

/// The MCP tool annotations learned from `tools/list` answers, keyed
/// `server/tool` (§8.7).
///
/// Held apart from the journal's lock: a streamed `tools/list` answer is
/// learned frame by frame as it passes, and the lock of the journal is an
/// async one.
#[derive(Clone, Default)]
pub struct ToolAnnotationStore(Arc<std::sync::Mutex<HashMap<String, ToolAnnotations>>>);

impl ToolAnnotationStore {
    /// Records the annotations one `tools/list` answer advertised.
    pub(crate) fn learn(&self, server: &str, tools: &[ListedTool]) {
        let mut known = self.0.lock().expect("the tool annotations lock");
        for tool in tools {
            known.insert(
                format!("{server}/{}", tool.name),
                ToolAnnotations {
                    read_only: tool.annotations.read_only_hint.unwrap_or(false),
                    idempotent: tool.annotations.idempotent_hint.unwrap_or(false),
                },
            );
        }
    }

    /// Records the tools of a JSON-RPC message that is a `tools/list` answer;
    /// any other message is ignored, so every response may be offered here.
    pub fn learn_message(&self, server: &str, message: &Value) {
        let Some(tools) = message.pointer("/result/tools") else {
            return;
        };
        if let Ok(tools) = serde_json::from_value::<Vec<ListedTool>>(tools.clone()) {
            self.learn(server, &tools);
        }
    }

    /// Whether the peer suggests a retry. A tool
    /// whose annotations were never learned is not.
    fn suggests_replay(&self, server: &str, name: &str) -> bool {
        self.0
            .lock()
            .expect("the tool annotations lock")
            .get(&format!("{server}/{name}"))
            .is_some_and(|annotations| annotations.suggests_replay())
    }
}

/// One workspace file as the last sync saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct FileState {
    len: u64,
    modified: SystemTime,
    /// Also moves on a mode change and on a rewrite that keeps `modified`.
    changed: (i64, i64),
}

/// One event of a `POST /journal/events` body.
#[derive(Deserialize)]
pub struct IncomingEvent {
    /// The session turn the event belongs to, when the pod serves turns.
    #[serde(default)]
    pub turn: Option<u32>,
    /// The event itself (§13.4 vocabulary).
    pub event: AgentEvent,
}

/// The body of a `POST /journal/turn`.
#[derive(Deserialize)]
struct TurnStart {
    turn: u32,
}

/// One tool of a `tools/list` answer, with the annotations the guard reads.
#[derive(Deserialize)]
pub(crate) struct ListedTool {
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) annotations: ListedAnnotations,
}

/// The MCP tool annotations the replay guard reads (§8.7).
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ListedAnnotations {
    #[serde(default)]
    pub(crate) read_only_hint: Option<bool>,
    #[serde(default)]
    pub(crate) idempotent_hint: Option<bool>,
}

impl SharedJournal {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, JournalState> {
        self.state.lock().expect("the journal state lock")
    }

    /// Opens the shared journal, starting fresh only when S3 reports NotFound.
    async fn open(sink: JournalSink, workspace: PathBuf, staging: PathBuf) -> Result<Self, Error> {
        let client = reqwest::Client::new();
        let manifest_key = format!("{}{MANIFEST_KEY}", sink.prefix);
        let (manifest, manifest_sha) = match get_object(&client, &sink, &manifest_key).await? {
            Some(bytes) => {
                let manifest: Manifest = serde_json::from_slice(&bytes).map_err(|error| {
                    Error::Upload(format!("journal manifest {manifest_key}: {error}"))
                })?;
                if manifest.version != MANIFEST_VERSION {
                    return Err(Error::Upload(format!(
                        "journal manifest {manifest_key}: unsupported version {}",
                        manifest.version
                    )));
                }
                (manifest, Some(hex::encode(Sha256::digest(&bytes))))
            }
            None => (Manifest::default(), None),
        };
        let guard = sink.resume_guard.iter().cloned().map(normalized).collect();
        // The marker is consumed whichever way it answers: a journal opened
        // again over the same pod — a sidecar restarted mid-turn — must
        // re-base the workspace, never adopt changes the journal has not
        // committed.
        let mut snapshot = HashMap::new();
        let mut based = false;
        if manifest.restore_chain().is_some()
            && let Some(sha) = manifest_sha.clone()
        {
            let ws_for_scan = workspace.clone();
            let staging_for_check = staging.clone();
            let baseline = tokio::task::spawn_blocking(move || {
                if !restored_baseline(&staging_for_check, &sha) {
                    return Ok(None);
                }
                scan(&ws_for_scan).map(Some).map_err(|detail| Error::Io {
                    context: "scanning the restored workspace for the journal".to_owned(),
                    source: std::io::Error::other(detail),
                })
            })
            .await
            .map_err(|error| Error::Io {
                context: "joining the restored workspace scan".to_owned(),
                source: std::io::Error::other(error),
            })??;
            if let Some(scanned) = baseline {
                snapshot = scanned;
                based = true;
                tracing::info!(
                    files = snapshot.len(),
                    "the restored workspace is the journal baseline"
                );
            }
        }
        let next_sequence = sink.start_sequence.max(manifest.last_sequence + 1);
        let committed_position = manifest.committed_position();
        let synced_through = manifest.last_sequence;
        Ok(Self {
            sink,
            client,
            annotations: ToolAnnotationStore::default(),
            workspace,
            staging,
            state: std::sync::Mutex::new(JournalState {
                manifest,
                committed_position,
                committed_manifest_sha256: manifest_sha,
                pending: Vec::new(),
                next_sequence,
                synced_through,
                guard,
                snapshot,
                dirty: HashSet::new(),
                turn: None,
                based,
            }),
            sync_lock: Mutex::new(()),
            clock: Arc::new(SystemClock),
        })
    }

    /// Snapshot of the current manifest without waiting on an in-flight sync.
    pub fn manifest_clone(&self) -> Manifest {
        self.lock_state().manifest.clone()
    }

    /// The recovery point the last committed manifest names without waiting on
    /// an in-flight sync.
    pub fn committed_position(&self) -> Option<JournalPosition> {
        self.lock_state().committed_position.clone()
    }

    /// Lowercase hex SHA-256 of the exact `manifest.json` bytes last committed
    /// (or read on open), without waiting on an in-flight sync.
    pub fn committed_manifest_sha256(&self) -> Option<String> {
        self.lock_state().committed_manifest_sha256.clone()
    }

    /// Returns the last committed `manifest.json` SHA-256 only when the journal
    /// has an established baseline, no dirty mid-write files, and the on-disk
    /// workspace still matches the last archived snapshot.
    pub async fn committed_manifest_sha256_if_clean(&self) -> Option<String> {
        let _sync_guard = self.sync_lock.lock().await;
        let (sha256, snapshot) = {
            let state = self.lock_state();
            if !state.based || !state.dirty.is_empty() {
                return None;
            }
            let sha256 = state.committed_manifest_sha256.clone()?;
            (sha256, state.snapshot.clone())
        };
        let workspace = self.workspace.clone();
        let current = tokio::task::spawn_blocking(move || scan(&workspace))
            .await
            .ok()?
            .ok()?;
        (current == snapshot).then_some(sha256)
    }

    /// The annotation store the journal learns `tools/list` answers into.
    pub fn annotations(&self) -> ToolAnnotationStore {
        self.annotations.clone()
    }

    /// Appends events; a tool result flushes and syncs at once (§8.7).
    pub async fn append(&self, events: Vec<IncomingEvent>) -> Result<u64, Error> {
        if events
            .iter()
            .any(|event| matches!(event.event, AgentEvent::TextDelta { .. }))
        {
            return Err(Error::SnapshotRequest(
                "text_delta events are live-only and cannot be journaled".to_owned(),
            ));
        }
        let has_intent = events.iter().any(|e| {
            matches!(
                e.event,
                AgentEvent::ToolCall { .. } | AgentEvent::Checkpoint { .. }
            )
        });
        let has_tool_result = events
            .iter()
            .any(|event| matches!(event.event, AgentEvent::ToolResult { .. }));
        let advances_turn = {
            let current_turn = self.lock_state().turn;
            events.iter().any(|event| {
                event
                    .turn
                    .is_some_and(|turn| !current_turn.is_some_and(|current| current >= turn))
            })
        };
        if advances_turn {
            // Serialize turn transitions before queuing the new turn's events so
            // the previous turn's workspace archive carries `turn - 1` (§8.7).
            let sync_guard = self.sync_lock.lock().await;
            for event in events {
                if let Some(turn) = event.turn {
                    self.begin_turn_locked(&sync_guard, turn).await?;
                }
                let mut state = self.lock_state();
                let seq = state.next_sequence;
                let turn = event.turn.or(state.turn);
                state.pending.push(JournalLine {
                    sequence: seq,
                    turn,
                    event: serde_json::to_value(&event.event).expect("an event is JSON"),
                });
                state.next_sequence += 1;
            }
            if has_tool_result {
                self.sync_locked(&sync_guard).await?;
            } else if has_intent {
                self.flush_locked(&sync_guard).await?;
            }
            return Ok(self.lock_state().manifest.last_sequence);
        }

        // Fast path: push events under the short-lived state lock so concurrent
        // tool results coalesce into a single flush + workspace scan.
        let (target_seq, last_seq) = {
            let mut state = self.lock_state();
            let mut target = state.manifest.last_sequence;
            for event in events {
                let seq = state.next_sequence;
                let turn = event.turn.or(state.turn);
                state.pending.push(JournalLine {
                    sequence: seq,
                    turn,
                    event: serde_json::to_value(&event.event).expect("an event is JSON"),
                });
                state.next_sequence += 1;
                target = seq;
            }
            (target, state.manifest.last_sequence)
        };
        if has_tool_result {
            let sync_guard = self.sync_lock.lock().await;
            let already_synced = self.lock_state().synced_through >= target_seq;
            if !already_synced {
                self.sync_locked(&sync_guard).await?;
            }
            return Ok(self.lock_state().manifest.last_sequence);
        }
        if has_intent {
            let guard = self.sync_lock.lock().await;
            self.flush_locked(&guard).await?;
            return Ok(self.lock_state().manifest.last_sequence);
        }
        Ok(last_seq)
    }

    /// Starts `turn`: archives what the previous turn left, then tags every
    /// later archive with `turn` (§8.7).
    pub async fn begin_turn(&self, turn: u32) -> Result<(), Error> {
        if self
            .lock_state()
            .turn
            .is_some_and(|current| current >= turn)
        {
            return Ok(());
        }
        let sync_guard = self.sync_lock.lock().await;
        self.begin_turn_locked(&sync_guard, turn).await
    }

    async fn begin_turn_locked(
        &self,
        sync_guard: &tokio::sync::MutexGuard<'_, ()>,
        turn: u32,
    ) -> Result<(), Error> {
        if self
            .lock_state()
            .turn
            .is_some_and(|current| current >= turn)
        {
            return Ok(());
        }
        self.sync_locked(sync_guard).await?;
        self.lock_state().turn = Some(turn);
        Ok(())
    }

    /// Flushes the buffered events and archives the workspace's changes.
    pub async fn sync(&self) -> Result<(), Error> {
        let sync_guard = self.sync_lock.lock().await;
        self.sync_locked(&sync_guard).await
    }

    async fn sync_locked(&self, sync_guard: &tokio::sync::MutexGuard<'_, ()>) -> Result<(), Error> {
        // Capture the sequence ceiling observed before flush+scan starts so
        // coalesced waiters can tell whether their events were covered.
        let covered_seq = self.lock_state().next_sequence.saturating_sub(1);
        self.flush_locked(sync_guard).await?;
        if !self.sink.event_only {
            self.archive_state_locked(sync_guard).await?;
        }
        let mut state = self.lock_state();
        if covered_seq > state.synced_through {
            state.synced_through = covered_seq;
        }
        Ok(())
    }

    /// Writes the buffered events as one segment and commits the manifest.
    async fn flush_locked(
        &self,
        _sync_guard: &tokio::sync::MutexGuard<'_, ()>,
    ) -> Result<(), Error> {
        let (lines, first, last, turn) = {
            let state = self.lock_state();
            if state.pending.is_empty() {
                return Ok(());
            }
            let first = state.pending[0].sequence;
            let last = state.pending.last().expect("non-empty").sequence;
            (state.pending.clone(), first, last, state.turn)
        };
        let flush_count = lines.len();

        let staging = self.staging.clone();
        let (packed, lines) = tokio::task::spawn_blocking(move || {
            spool_events(&staging, &lines).map(|packed| (packed, lines))
        })
        .await
        .map_err(|error| Error::Io {
            context: "joining the journal event spool".to_owned(),
            source: std::io::Error::other(error),
        })??;
        // A rewind can reuse a sequence, never an immutable object key.
        let key = format!(
            "{}events-{first:012}-{}.jsonl.zst",
            self.sink.prefix, packed.sha256
        );
        let uploaded = put_file(&self.client, &self.sink, &key, &packed).await;
        packed.remove();
        uploaded?;

        let candidate = {
            let state = self.lock_state();
            let mut manifest = state.manifest.clone();
            manifest.index_calls(&key, &lines);
            manifest.segments.push(Segment {
                key,
                first_sequence: first,
                last_sequence: last,
                turn,
            });
            if manifest.segments.len() > SEGMENTS_KEPT {
                let drop = manifest.segments.len() - SEGMENTS_KEPT;
                manifest.segments.drain(..drop);
            }
            manifest.last_sequence = last;
            manifest.version = MANIFEST_VERSION;
            manifest.updated = now_rfc3339();
            manifest
        };
        let manifest_sha256 = self.commit_manifest(&candidate).await?;

        let mut state = self.lock_state();
        state.manifest = candidate;
        state.committed_position = state.manifest.committed_position();
        state.committed_manifest_sha256 = Some(manifest_sha256);
        let drain = flush_count.min(state.pending.len());
        state.pending.drain(..drain);
        Ok(())
    }

    /// Archives the files that changed since the last sync, and records what
    /// that cost ([`crate::measurements`]).
    async fn archive_state_locked(
        &self,
        sync_guard: &tokio::sync::MutexGuard<'_, ()>,
    ) -> Result<(), Error> {
        let mut save = SaveMeasurement::start(Arc::clone(&self.clock));
        let archived = self.archive_changes_locked(sync_guard, &mut save).await;
        save.end(archived.as_ref().copied().ok());
        archived.map(|_| ())
    }

    /// Archives the files that changed since the last sync; `false` if there
    /// was nothing to archive.
    ///
    /// Runs all filesystem scanning and tar+zstd compression inside
    /// `spawn_blocking` without holding `self.state`, so loopback proxy
    /// traffic, MCP replay-guard calls, and `/journal/manifest` stay
    /// responsive throughout.
    async fn archive_changes_locked(
        &self,
        _sync_guard: &tokio::sync::MutexGuard<'_, ()>,
        save: &mut SaveMeasurement,
    ) -> Result<bool, Error> {
        let workspace = self.workspace.clone();
        let current = save
            .blocking(move || {
                scan(&workspace).map_err(|detail| Error::Io {
                    context: "scanning the workspace for the journal".to_owned(),
                    source: std::io::Error::other(detail),
                })
            })
            .await
            .map_err(|error| Error::Io {
                context: "joining the journal workspace scan".to_owned(),
                source: std::io::Error::other(error),
            })??;
        save.files_scanned = u64::try_from(current.len()).ok();

        let (changed, deleted, fresh, generation, index, turn) = {
            let state = self.lock_state();
            let changed: Vec<String> = current
                .iter()
                .filter(|(path, file_state)| {
                    state.dirty.contains(*path) || state.snapshot.get(*path) != Some(*file_state)
                })
                .map(|(path, _)| path.clone())
                .collect();
            let deleted: Vec<String> = state
                .snapshot
                .keys()
                .filter(|path| !current.contains_key(*path))
                .cloned()
                .collect();
            let fresh = !state.based
                || state
                    .manifest
                    .chains
                    .last()
                    .is_some_and(|chain| chain.increments.len() >= COMPACT_AFTER);
            if !fresh && changed.is_empty() && deleted.is_empty() {
                return Ok(false);
            }
            let generation = state
                .manifest
                .chains
                .last()
                .map_or(1, |chain| chain.generation + 1);
            let index = if fresh {
                0
            } else {
                state
                    .manifest
                    .chains
                    .last()
                    .map_or(0, |chain| chain.increments.len())
                    + 1
            };
            (changed, deleted, fresh, generation, index, state.turn)
        };

        let name = if fresh {
            format!("base-{generation}")
        } else {
            format!("inc-{generation}-{index}")
        };
        let workspace = self.workspace.clone();
        let staging = self.staging.clone();
        save.full = Some(fresh);
        save.stage = SaveStage::Pack;
        let packed = save
            .blocking(move || {
                if fresh {
                    archive::pack(&workspace, &staging)
                } else {
                    pack_changed(&workspace, &staging, &changed)
                }
            })
            .await
            .map_err(|error| Error::Io {
                context: "joining the journal workspace archive".to_owned(),
                source: std::io::Error::other(error),
            })??;
        save.bytes_packed = Some(packed.bytes);
        // Rewinding can reuse a generation and index while a fork still
        // references the original archive.
        let key = format!("{}state/{name}-{}.tar.zst", self.sink.prefix, packed.sha256);
        let stored = StateObject {
            key: key.clone(),
            bytes: packed.bytes,
            sha256: packed.sha256.clone(),
            turn,
            deleted,
        };
        save.stage = SaveStage::Upload;
        let uploaded = put_file(&self.client, &self.sink, &key, &packed).await;
        packed.remove();
        uploaded?;

        let candidate = {
            let state = self.lock_state();
            let mut manifest = state.manifest.clone();
            if fresh {
                manifest.chains.push(Chain {
                    generation,
                    base: stored,
                    increments: Vec::new(),
                });
                if manifest.chains.len() > CHAINS_KEPT {
                    let drop = manifest.chains.len() - CHAINS_KEPT;
                    manifest.chains.drain(..drop);
                }
            } else if let Some(chain) = manifest.chains.last_mut() {
                chain.increments.push(stored);
            }
            manifest.version = MANIFEST_VERSION;
            manifest.updated = now_rfc3339();
            manifest
        };
        let dirty: HashSet<String> = packed.changed_files.iter().cloned().collect();
        save.stage = SaveStage::Manifest;
        match self.commit_manifest(&candidate).await {
            Ok(manifest_sha256) => {
                let mut state = self.lock_state();
                state.manifest = candidate;
                state.committed_position = state.manifest.committed_position();
                state.committed_manifest_sha256 = Some(manifest_sha256);
                if fresh {
                    state.based = true;
                }
                state.snapshot = current;
                state.dirty = dirty;
                Ok(true)
            }
            Err(error) => {
                self.lock_state().dirty.extend(dirty);
                Err(error)
            }
        }
    }

    /// Rewrites the manifest after the objects it names are stored, returning
    /// the lowercase hex SHA-256 of the uploaded manifest bytes.
    async fn commit_manifest(&self, manifest: &Manifest) -> Result<String, Error> {
        let body = serde_json::to_vec(manifest).expect("a manifest is JSON");
        let sha256 = hex::encode(Sha256::digest(&body));
        put_object(
            &self.client,
            &self.sink,
            &format!("{}{MANIFEST_KEY}", self.sink.prefix),
            Bytes::from(body),
            "application/json",
        )
        .await?;
        Ok(sha256)
    }

    /// The replay guard's verdict on one request's `tools/call`s (§8.7).
    ///
    /// Runs under the short-lived state lock only, never blocking on S3 or
    /// archive packing.
    pub fn claim_batch(&self, server: &str, calls: &[(usize, String, Value)]) -> BatchVerdict {
        let mut state = self.lock_state();
        // (index in the guard, position in the request)
        let mut matched: Vec<(usize, usize)> = Vec::new();
        for (position, name, args) in calls {
            let index = state.guard.iter().enumerate().position(|(index, call)| {
                !matched.iter().any(|(claimed, _)| *claimed == index)
                    && matches_call(call, server, name, args)
            });
            if let Some(index) = index {
                matched.push((index, *position));
            }
        }
        if matched.is_empty() {
            return BatchVerdict::Pass;
        }
        // Descending index order: each removal leaves the lower indexes in place.
        matched.sort_unstable_by_key(|b| std::cmp::Reverse(b.0));
        let claimed: Vec<(usize, InterruptedToolCall)> = matched
            .into_iter()
            .map(|(index, position)| (position, state.guard.remove(index)))
            .collect();
        let mut interrupted = Vec::with_capacity(claimed.len());
        for (position, call) in claimed {
            close_interrupted(&mut state, &call);
            let mut answer = interrupted_result(&call);
            answer["structuredContent"]["replayHint"] =
                json!(self.annotations.suggests_replay(server, &call.name));
            interrupted.push((position, answer));
        }
        BatchVerdict::Interrupt(interrupted)
    }
}

/// Closes an interrupted call in the journal. Its `tool_result` is the
/// `tool_interrupted` answer the agent received, so a later resume does not
/// find the call still open (§8.7).
fn close_interrupted(state: &mut JournalState, call: &InterruptedToolCall) {
    let event = AgentEvent::ToolResult {
        id: call.id.clone(),
        ok: false,
        summary: format!(
            "tool_interrupted: the {} call was not repeated after its instance was lost",
            call.name
        ),
        result: None,
        result_truncated: false,
    };
    state.pending.push(JournalLine {
        sequence: state.next_sequence,
        turn: state.turn,
        event: serde_json::to_value(&event).expect("an event is JSON"),
    });
    state.next_sequence += 1;
}

impl Journal {
    /// Opens the journal, starting fresh only when S3 reports NotFound.
    /// An unreadable or invalid existing manifest must never reset its chain.
    ///
    /// A workspace this pod restored from the manifest — `restore-journal`
    /// left its marker, and the marker names the manifest just read — is
    /// adopted as the baseline: the restored state is already the committed
    /// chain, so the first sync archives only what the agent changes (§8.7).
    pub async fn open(
        sink: JournalSink,
        workspace: PathBuf,
        staging: PathBuf,
    ) -> Result<Self, Error> {
        let shared = SharedJournal::open(sink, workspace, staging).await?;
        let manifest = shared.manifest_clone();
        Ok(Self { shared, manifest })
    }

    /// The manifest the journal holds.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// The recovery point the last committed manifest names; a snapshot
    /// samples it before and after packing (§11a.2).
    pub fn committed_position(&self) -> Option<JournalPosition> {
        self.shared.committed_position()
    }

    /// Lowercase hex SHA-256 of the exact `manifest.json` bytes last committed
    /// (or read on open).
    pub fn committed_manifest_sha256(&self) -> Option<String> {
        self.shared.committed_manifest_sha256()
    }

    /// Returns the last committed `manifest.json` SHA-256 only when the on-disk
    /// workspace still matches the journal's last committed baseline/sync.
    pub async fn committed_manifest_sha256_if_clean(&self) -> Option<String> {
        self.shared.committed_manifest_sha256_if_clean().await
    }

    /// Appends events; a tool result flushes and syncs at once (§8.7).
    pub async fn append(&mut self, events: Vec<IncomingEvent>) -> Result<u64, Error> {
        let result = self.shared.append(events).await;
        self.manifest = self.shared.manifest_clone();
        result
    }

    /// Starts `turn`: archives what the previous turn left, then tags every
    /// later archive with `turn` (§8.7).
    ///
    /// A state archive carries the turn that was in progress when it was
    /// taken, and a fork at turn `k` restores only the archives tagged at or
    /// before `k`. So the archive taken here must hold exactly what turn
    /// `turn - 1` left: the runner calls this before it starts the turn's CLI,
    /// and the turn's first events can arrive only after the CLI has already
    /// written to the workspace. A turn that is not newer is a no-op.
    pub async fn begin_turn(&mut self, turn: u32) -> Result<(), Error> {
        let result = self.shared.begin_turn(turn).await;
        self.manifest = self.shared.manifest_clone();
        result
    }

    /// Flushes the buffered events and archives the workspace's changes.
    pub async fn sync(&mut self) -> Result<(), Error> {
        let result = self.shared.sync().await;
        self.manifest = self.shared.manifest_clone();
        result
    }

    /// The annotation store the journal learns `tools/list` answers into.
    pub fn annotations(&self) -> ToolAnnotationStore {
        self.shared.annotations()
    }

    /// The replay guard's verdict on one request's `tools/call`s (§8.7).
    ///
    /// Every matched call is answered once, with peer hints as metadata.
    pub fn claim_batch(&mut self, server: &str, calls: &[(usize, String, Value)]) -> BatchVerdict {
        self.shared.claim_batch(server, calls)
    }
}

/// The replay guard's verdict on one request (§8.7).
#[derive(Debug, PartialEq)]
pub enum BatchVerdict {
    /// No armed call is in the request: forward it.
    Pass,
    /// An armed call is not known to be safe: run nothing, and answer each
    /// interrupted call with its `tool_interrupted` result, by the position
    /// it holds in the request.
    Interrupt(Vec<(usize, Value)>),
}

/// Whether an armed call is this `tools/call`: the same server, name and arguments (§8.7).
fn matches_call(call: &InterruptedToolCall, server: &str, name: &str, args: &Value) -> bool {
    call.server.as_deref() == Some(server) && call.name == name && call.args == *args
}

/// Splits the name a harness gives an MCP tool into its server and tool (§8.7).
///
/// Claude Code names one `mcp__<server>__<tool>`; omp names one
/// `<server>/<tool>`. Any other name is not an MCP tool.
fn split_mcp_name(name: &str) -> Option<(&str, &str)> {
    let split = match name.strip_prefix("mcp__") {
        Some(rest) => rest.split_once("__"),
        None => name.split_once('/'),
    };
    split.filter(|(server, tool)| !server.is_empty() && !tool.is_empty())
}

/// The interrupted call with its MCP name normalized to the server's own tool
/// name, so it matches the `tools/call` the proxy sees (§8.7).
fn normalized(mut call: InterruptedToolCall) -> InterruptedToolCall {
    if let Some((server, tool)) = split_mcp_name(&call.name)
        && call.server.as_deref().is_none_or(|known| known == server)
    {
        call.server = Some(server.to_owned());
        call.name = tool.to_owned();
    }
    call
}

/// The `tool_interrupted` result the agent receives for an unsafe retry (§8.7).
///
/// A valid MCP tool result: a tool error, since the call did not run, whose
/// structured content names the call and any output already journaled.
fn interrupted_result(call: &InterruptedToolCall) -> Value {
    json!({
        "content": [{
            "type": "text",
            "text": format!(
                "tool_interrupted: the {} call was in flight when its instance was lost and was not repeated. Its effect may already exist; verify it before retrying.",
                call.name
            ),
        }],
        "isError": true,
        "structuredContent": {
            "status": "tool_interrupted",
            "id": call.id,
            "name": call.name,
            "args": call.args,
            "output": call.output,
        },
    })
}

/// Opens the pod's journal when the grants file carries a sink (§8.7).
/// Failed reads remain not-ready and retry using the approval poll's capped
/// exponential-backoff convention (200 ms to 2 s), until shutdown.
pub async fn open(
    sink: Option<JournalSink>,
    shutdown: CancellationToken,
) -> Result<Option<JournalHandle>, Error> {
    let Some(sink) = sink else {
        return Ok(None);
    };
    let mut retry = Duration::from_millis(200);
    loop {
        let result = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Ok(None),
            result = SharedJournal::open(sink.clone(), workspace_dir(), staging_dir(&spool_dir())) => result,
        };
        match result {
            Ok(journal) => return Ok(Some(Arc::new(journal))),
            Err(error) => {
                tracing::warn!(%error, retry_ms = retry.as_millis() as u64, "opening the journal failed; retrying without resetting the manifest");
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return Ok(None),
                    _ = tokio::time::sleep(retry) => {}
                }
                retry = (retry * 2).min(Duration::from_secs(2));
            }
        }
    }
}

/// Serves one `/journal/…` request on the readiness port (§8.7).
///
/// The caller routes only `/journal/` paths here.
pub async fn serve(
    journal: &Option<JournalHandle>,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    if request.method() == Method::GET && request.uri().path() == "/journal/position" {
        let position = match journal {
            Some(journal) => journal.committed_position(),
            None => None,
        };
        return json_response(
            StatusCode::OK,
            serde_json::to_value(position).expect("JSON"),
        );
    }
    let Some(journal) = journal else {
        return json_response(StatusCode::NOT_FOUND, json!({"error": "no journal"}));
    };
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let body = match request.into_body().collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            return json_response(StatusCode::BAD_REQUEST, json!({"error": "unreadable body"}));
        }
    };
    let result = match (method, path.as_str()) {
        (Method::POST, "/journal/events") => append(journal, &body).await,
        (Method::POST, "/journal/sync") => journal.sync().await.map(|()| json!({"synced": true})),
        (Method::POST, "/journal/turn") => start_turn(journal, &body).await,
        (Method::GET, "/journal/manifest") => {
            Ok(serde_json::to_value(journal.manifest_clone()).expect("JSON"))
        }
        _ => {
            return json_response(
                StatusCode::NOT_FOUND,
                json!({"error": "unknown journal route"}),
            );
        }
    };
    match result {
        Ok(value) => json_response(StatusCode::OK, value),
        Err(error) => {
            tracing::warn!(%error, route = %path, "a journal request failed");
            json_response(StatusCode::BAD_GATEWAY, json!({"error": error.to_string()}))
        }
    }
}

/// Appends the posted events.
async fn append(journal: &SharedJournal, body: &Bytes) -> Result<Value, Error> {
    let events: Vec<IncomingEvent> =
        serde_json::from_slice(body).map_err(|error| Error::SnapshotRequest(error.to_string()))?;
    let last = journal.append(events).await?;
    Ok(json!({"lastSequence": last}))
}

/// Starts the posted turn: the archive of the turn before it, then the tag.
async fn start_turn(journal: &SharedJournal, body: &Bytes) -> Result<Value, Error> {
    let start: TurnStart =
        serde_json::from_slice(body).map_err(|error| Error::SnapshotRequest(error.to_string()))?;
    journal.begin_turn(start.turn).await?;
    Ok(json!({"turn": start.turn}))
}

/// Syncs the journal every `intervalSecs` and once more on shutdown (§8.7).
pub async fn run(journal: JournalHandle, shutdown: CancellationToken) {
    let interval = Duration::from_secs(journal.sink.interval_secs.max(1));
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick fires at once: a pod that dies before the agent posts
    // anything still leaves its starting state behind.
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tick.tick() => {
                if let Err(error) = journal.sync().await {
                    tracing::warn!(%error, "a journal sync failed; the next one retries");
                }
            }
        }
    }
    if let Err(error) = journal.sync().await {
        tracing::warn!(%error, "the final journal sync failed");
    }
}

/// The replay guard's verdict on one request the agent sends: a `tools/call`
/// or a JSON-RPC batch of them (§8.7). `calls` are the request's `tools/call`
/// entries with their position in the request.
pub async fn claim_batch(
    journal: &JournalHandle,
    server: &str,
    calls: &[(usize, String, Value)],
) -> BatchVerdict {
    journal.claim_batch(server, calls)
}

/// A JSON response.
fn json_response(status: StatusCode, body: Value) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("static response is valid")
}

/// GETs one object; `None` when the bucket says it does not exist.
async fn get_object(
    client: &reqwest::Client,
    sink: &JournalSink,
    key: &str,
) -> Result<Option<Bytes>, Error> {
    let response = client
        .execute(signed(sink, Method::GET, key, None, "")?)
        .await
        .map_err(|error| Error::Upload(format!("journal GET {key}: {error}")))?;
    match response.status().as_u16() {
        200 => Ok(Some(response.bytes().await.map_err(|error| {
            Error::Upload(format!("journal GET {key}: {error}"))
        })?)),
        404 => Ok(None),
        status => Err(Error::Upload(format!(
            "journal GET {key} returned {status}"
        ))),
    }
}

/// PUTs one object from memory.
async fn put_object(
    client: &reqwest::Client,
    sink: &JournalSink,
    key: &str,
    bytes: Bytes,
    content_type: &str,
) -> Result<(), Error> {
    let response = client
        .execute(signed(sink, Method::PUT, key, Some(bytes), content_type)?)
        .await
        .map_err(|error| Error::Upload(format!("journal PUT {key}: {error}")))?;
    if response.status().is_success() {
        Ok(())
    } else {
        Err(Error::Upload(format!(
            "journal PUT {key} returned {}",
            response.status()
        )))
    }
}

/// Only the content-addressed event and state objects can be safely replayed
/// after a lost response. Never replay the mutable manifest here.
async fn put_file(
    client: &reqwest::Client,
    sink: &JournalSink,
    key: &str,
    packed: &archive::Packed,
) -> Result<(), Error> {
    let policy = object_store::RetryConfig::default();
    let started = tokio::time::Instant::now();
    let mut backoff = policy.backoff.init_backoff;
    let mut retries = 0;
    loop {
        let request = signed_file(sink, key, packed).await?;
        let (transient, reason) = match client.execute(request).await {
            Ok(response) if response.status().is_success() => return Ok(()),
            Ok(response) => {
                let status = response.status();
                (
                    matches!(status.as_u16(), 408 | 429 | 500 | 502 | 503 | 504),
                    format!("returned {status}"),
                )
            }
            Err(error) => (error.is_timeout() || error.is_request(), error.to_string()),
        };
        let delay = backoff + crate::jitter(backoff / 4);
        if !transient
            || retries >= policy.max_retries
            || started.elapsed() + delay >= policy.retry_timeout
        {
            return Err(Error::Upload(format!("journal PUT {key} {reason}")));
        }
        retries += 1;
        tracing::warn!(%reason, retries, ?delay, "retrying immutable journal upload");
        tokio::time::sleep(delay).await;
        backoff = backoff
            .mul_f64(policy.backoff.base)
            .min(policy.backoff.max_backoff);
    }
}

/// Reopen the spool and sign a fresh request for every attempt.
async fn signed_file(
    sink: &JournalSink,
    key: &str,
    packed: &archive::Packed,
) -> Result<reqwest::Request, Error> {
    let file = tokio::fs::File::open(&packed.path)
        .await
        .map_err(|source| Error::Io {
            context: format!("reading {}", packed.path.display()),
            source,
        })?;
    // S3 requires the signed payload hash and a known Content-Length, but
    // neither requires retaining the spooled object in memory.
    let mut request = bare_request(sink, Method::PUT, key, "application/zstd")?;
    request
        .headers_mut()
        .insert(header::CONTENT_LENGTH, HeaderValue::from(packed.bytes));
    re_sign_payload(&mut request, sink, &packed.sha256)?;
    *request.body_mut() = Some(reqwest::Body::wrap_stream(
        tokio_util::io::ReaderStream::new(file),
    ));
    Ok(request)
}

/// One SigV4-signed request against the sink's bucket (§9.1).
///
/// `body` is the in-memory payload; `None` signs an empty one (a GET, or a
/// PUT whose body is set afterwards).
fn signed(
    sink: &JournalSink,
    method: Method,
    key: &str,
    body: Option<Bytes>,
    content_type: &str,
) -> Result<reqwest::Request, Error> {
    let bytes = body.unwrap_or_default();
    let payload = hex::encode(Sha256::digest(&bytes));
    let mut request = bare_request(sink, method, key, content_type)?;
    re_sign_payload(&mut request, sink, &payload)?;
    *request.body_mut() = Some(bytes.into());
    Ok(request)
}

/// A request to the sink's bucket without its authorization header.
fn bare_request(
    sink: &JournalSink,
    method: Method,
    key: &str,
    content_type: &str,
) -> Result<reqwest::Request, Error> {
    let host = sink
        .endpoint
        .host_str()
        .map(|host| match sink.endpoint.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_owned(),
        })
        .ok_or_else(|| Error::Upstream {
            name: "journal".to_owned(),
            upstream: sink.endpoint.to_string(),
        })?;
    let url = format!("{}://{host}/{}/{key}", sink.endpoint.scheme(), sink.bucket)
        .parse()
        .map_err(|error: url::ParseError| Error::Upstream {
            name: "journal".to_owned(),
            upstream: error.to_string(),
        })?;
    let mut request = reqwest::Request::new(method, url);
    if !content_type.is_empty() {
        request.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_str(content_type).expect("a content type is a header value"),
        );
    }
    Ok(request)
}

/// Signs `request` for the hex SHA-256 payload digest `payload` using
/// `object_store`'s SigV4 authorizer.
fn re_sign_payload(
    request: &mut reqwest::Request,
    sink: &JournalSink,
    payload: &str,
) -> Result<(), Error> {
    let upstream_err = |error: &dyn std::fmt::Display| Error::Upstream {
        name: "journal".to_owned(),
        upstream: error.to_string(),
    };
    let digest = hex::decode(payload).map_err(|error| upstream_err(&error))?;
    let mut signable = http::Request::builder()
        .method(request.method().clone())
        .uri(request.url().as_str())
        .body(HttpRequestBody::empty())
        .map_err(|error| upstream_err(&error))?;
    if let Some(content_type) = request.headers().get(header::CONTENT_TYPE) {
        signable
            .headers_mut()
            .insert(header::CONTENT_TYPE, content_type.clone());
    }
    let cred = AwsCredential {
        key_id: sink.access_key_id.clone(),
        secret_key: sink.secret_access_key.expose().to_owned(),
        token: None,
    };
    AwsAuthorizer::new(&cred, "s3", &sink.region)
        .try_authorize(&mut signable, Some(&digest))
        .map_err(|error| upstream_err(&error))?;
    let headers = request.headers_mut();
    for name in [
        header::AUTHORIZATION,
        http::HeaderName::from_static("x-amz-date"),
        http::HeaderName::from_static("x-amz-content-sha256"),
    ] {
        if let Some(value) = signable.headers().get(&name) {
            headers.insert(name, value.clone());
        }
    }
    Ok(())
}

/// The files under `workspace`, keyed by their relative path.
///
/// Transient entries that vanish between directory enumeration and `stat`
/// (`NotFound`) are skipped rather than failing the scan.
fn scan(workspace: &Path) -> Result<HashMap<String, FileState>, String> {
    let mut found = HashMap::new();
    if !workspace.exists() {
        return Ok(found);
    }
    let mut pending = vec![workspace.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && dir != workspace => {
                continue;
            }
            Err(error) => return Err(error.to_string()),
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.to_string()),
            };
            let path = entry.path();
            // DirEntry metadata does not follow symlinks, so a link to a
            // directory is journaled as the link it is.
            let meta = match entry.metadata() {
                Ok(meta) => meta,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.to_string()),
            };
            let relative_path = path
                .strip_prefix(workspace)
                .map_err(|error| error.to_string())?;
            if meta.is_dir() {
                if !is_excluded_workspace_path(relative_path) {
                    pending.push(path);
                }
                continue;
            }
            if !meta.is_file() && !meta.is_symlink() {
                continue;
            }
            let relative = relative_path.to_string_lossy().to_string();
            found.insert(
                relative,
                FileState {
                    len: meta.len(),
                    modified: meta.modified().unwrap_or(UNIX_EPOCH),
                    changed: (meta.ctime(), meta.ctime_nsec()),
                },
            );
        }
    }
    Ok(found)
}

/// Serializes events directly to disk without duplicating the pending segment.
fn spool_events(staging: &Path, lines: &[JournalLine]) -> Result<archive::Packed, Error> {
    std::fs::create_dir_all(staging).map_err(|source| Error::Io {
        context: "creating the journal staging directory".to_owned(),
        source,
    })?;
    let spool = staging.join(format!(
        "events-{}-{}.jsonl",
        std::process::id(),
        archive::next_spool_id()
    ));
    let result = (|| {
        let file = std::fs::File::create(&spool).map_err(|source| Error::Io {
            context: format!("creating {}", spool.display()),
            source,
        })?;
        let sink = SegmentWriter {
            inner: BufWriter::new(file),
            hash: Sha256::new(),
            bytes: 0,
        };
        let mut writer =
            zstd::stream::write::Encoder::new(sink, 3).map_err(|source| Error::Io {
                context: "opening journal compression".into(),
                source,
            })?;
        for line in lines {
            serde_json::to_writer(&mut writer, line).map_err(|error| Error::Io {
                context: "encoding a journal event".to_owned(),
                source: std::io::Error::other(error),
            })?;
            writer.write_all(b"\n").map_err(|source| Error::Io {
                context: "writing a journal event".to_owned(),
                source,
            })?;
        }
        let mut writer = writer.finish().map_err(|source| Error::Io {
            context: "compressing journal events".into(),
            source,
        })?;
        writer.flush().map_err(|source| Error::Io {
            context: "finishing the journal segment".to_owned(),
            source,
        })?;
        Ok(archive::Packed {
            path: spool.clone(),
            bytes: writer.bytes,
            sha256: hex::encode(writer.hash.finalize()),
            changed_files: Vec::new(),
        })
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&spool);
    }
    result
}

/// Unlike archive packing, event segments have no configured byte cap.
struct SegmentWriter<W> {
    inner: W,
    hash: Sha256,
    bytes: u64,
}

impl<W: Write> Write for SegmentWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(bytes)?;
        self.hash.update(&bytes[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// Packs `paths` of `workspace` into one tar.zst under `staging`.
fn pack_changed(
    workspace: &Path,
    staging: &Path,
    paths: &[String],
) -> Result<archive::Packed, Error> {
    std::fs::create_dir_all(staging).map_err(|source| Error::Io {
        context: "creating the journal staging directory".to_owned(),
        source,
    })?;
    let spool = staging.join(format!(
        "inc-{}-{}.tar.zst",
        std::process::id(),
        archive::next_spool_id()
    ));
    let result = pack_changed_into(workspace, paths, &spool);
    if result.is_err() {
        let _ = std::fs::remove_file(&spool);
    }
    result
}

fn pack_changed_into(
    workspace: &Path,
    paths: &[String],
    spool: &Path,
) -> Result<archive::Packed, Error> {
    let workspace_fd = archive::open_dir_root(workspace).map_err(|source| Error::Io {
        context: format!("opening {}", workspace.display()),
        source,
    })?;
    let file = std::fs::File::create(spool).map_err(|source| Error::Io {
        context: format!("creating {}", spool.display()),
        source,
    })?;
    let hashing = archive::HashingWriter::new(file);
    let mut encoder =
        zstd::stream::write::Encoder::new(hashing, 3).map_err(|source| Error::Io {
            context: "starting zstd".to_owned(),
            source,
        })?;
    let mut changed_files = Vec::new();
    let result = (|| {
        let mut builder = tar::Builder::new(&mut encoder);
        builder.follow_symlinks(false);
        for relative in paths {
            let rel = archive::safe_relative(Path::new(relative)).map_err(|source| {
                Error::PathEscape {
                    entry: relative.clone(),
                    source,
                }
            })?;
            if rel.as_os_str().is_empty() {
                return Err(Error::PathEscape {
                    entry: relative.clone(),
                    source: std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "journal entry names the workspace root",
                    ),
                });
            }
            if has_excluded_workspace_ancestor(&rel) {
                continue;
            }
            let display_path = workspace.join(&rel);
            match archive::append_entry_at(
                &mut builder,
                &workspace_fd,
                &rel,
                &rel,
                Some(&display_path),
            ) {
                Ok(true) => changed_files.push(relative.clone()),
                Ok(false) => {}
                Err(source) if source.kind() == std::io::ErrorKind::NotFound => continue,
                Err(source) => {
                    return Err(Error::Io {
                        context: format!("archiving {relative}"),
                        source,
                    });
                }
            }
        }
        builder.finish().map_err(|source| Error::Io {
            context: "finishing the journal archive".to_owned(),
            source,
        })
    })();
    let hashing = encoder.finish().map_err(|source| Error::Io {
        context: "finishing zstd".to_owned(),
        source,
    })?;
    let (bytes, sha256) = hashing.finish()?;
    result?;
    Ok(archive::Packed {
        path: spool.to_path_buf(),
        bytes,
        sha256,
        changed_files,
    })
}

/// Runs `restore-journal --manifest <presigned GET> [--object <presigned GET>]… [--dir <path>]`.
///
/// Downloads the manifest, then replays the chain it names — base first, then
/// each increment in order — extracting every archive into `--dir` (default
/// `/workspace`) and removing the paths each increment records as deleted
/// (§8.7). Each `--object` URL is matched to its manifest entry by the key
/// its path ends with, so the engine may hand the URLs over in any order.
pub async fn restore_journal_command(args: &[String]) -> Result<(), Error> {
    let (manifest_url, objects, dir) = parse_restore_args(args)?;
    let summary = restore_journal(&manifest_url, &objects, &dir, &spool_dir()).await?;
    println!(
        "{}",
        serde_json::to_string(&json!({"objects": summary.objects, "bytes": summary.bytes}))
            .expect("the result is JSON")
    );
    Ok(())
}

/// What one journal restore replayed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoreSummary {
    /// Archives extracted.
    pub objects: u64,
    /// Archive bytes downloaded.
    pub bytes: u64,
}

/// Replays the chain the manifest names into `dir` (§8.7).
///
/// The base is extracted first, then each increment in manifest order; the
/// paths an increment records as deleted are removed after it. Every archive
/// is checked against the manifest's SHA-256 before the next one is applied.
/// A successful replay leaves the baseline marker (see [`RESTORED_MARKER`])
/// in the spool's staging directory, naming the manifest it replayed.
pub async fn restore_journal(
    manifest_url: &Url,
    objects: &[Url],
    dir: &Path,
    spool: &Path,
) -> Result<RestoreSummary, Error> {
    std::fs::create_dir_all(dir).map_err(|source| Error::Io {
        context: format!("creating {}", dir.display()),
        source,
    })?;
    let dir = dir.canonicalize().map_err(|source| Error::Io {
        context: format!("resolving {}", dir.display()),
        source,
    })?;
    let client = reqwest::Client::new();
    let body = download(&client, manifest_url).await?;
    let manifest: Manifest = serde_json::from_slice(&body)
        .map_err(|error| Error::SnapshotRequest(format!("the journal manifest: {error}")))?;
    let manifest_sha = hex::encode(Sha256::digest(&body));
    let Some(chain) = manifest.restore_chain() else {
        return Ok(RestoreSummary {
            objects: 0,
            bytes: 0,
        });
    };
    let root_fd = archive::open_dir_root(&dir).map_err(|source| Error::Io {
        context: format!("opening {}", dir.display()),
        source,
    })?;
    let mut bytes = 0_u64;
    let mut restored_objects = 0_u64;
    for object in std::iter::once(&chain.base).chain(chain.increments.iter()) {
        let url = object_url(objects, &object.key)?;
        let restored = crate::snapshot::restore(&url, &dir, spool)
            .await
            .map_err(|error| {
                Error::Upload(format!(
                    "journal object {} restore failed: {error}",
                    object.key
                ))
            })?;
        if restored.sha256 != object.sha256 {
            return Err(Error::Upload(format!(
                "journal object {} restored as {}, the manifest says {}",
                object.key, restored.sha256, object.sha256
            )));
        }
        bytes += restored.bytes;
        restored_objects += 1;
        for path in &object.deleted {
            remove_restored_beneath(&root_fd, path)?;
        }
    }
    tracing::info!(
        objects = restored_objects,
        bytes,
        dir = %dir.display(),
        "restored the journal chain"
    );
    // The restored workspace is exactly the chain this manifest commits.
    // Leave the marker naming it, so the sidecar adopts the workspace as
    // the journal's baseline instead of re-archiving the whole restore on
    // its first sync (§8.7). The staging directory is on the spool volume
    // this init container shares with the sidecar.
    write_restored_marker(&staging_dir(spool), &manifest_sha)?;
    Ok(RestoreSummary {
        objects: restored_objects,
        bytes,
    })
}

/// Writes the journal restore baseline marker (`restored.json`) into `staging`
/// naming `manifest_sha256`, so [`Journal::open`] adopts the workspace as its
/// committed baseline without re-archiving the whole tree (§8.7).
pub fn write_restored_marker(staging: &Path, manifest_sha256: &str) -> Result<(), Error> {
    std::fs::create_dir_all(staging).map_err(|source| Error::Io {
        context: format!("creating {}", staging.display()),
        source,
    })?;
    let marker = serde_json::to_vec(&RestoredBaseline {
        manifest_sha256: manifest_sha256.to_owned(),
    })
    .expect("the restore marker is JSON");
    std::fs::write(staging.join(RESTORED_MARKER), marker).map_err(|source| Error::Io {
        context: "writing the journal restore marker".to_owned(),
        source,
    })
}

/// Reads the manifest SHA-256 recorded in the restore baseline marker in
/// `staging` without consuming it.
pub fn read_restored_marker(staging: &Path) -> Option<String> {
    let bytes = std::fs::read(staging.join(RESTORED_MARKER)).ok()?;
    serde_json::from_slice::<RestoredBaseline>(&bytes)
        .ok()
        .map(|restored| restored.manifest_sha256)
}

/// The journal's staging directory under a pod's spool root: the sidecar
/// spools its uploads there, and a `restore-journal` replay leaves its
/// baseline marker there for the sidecar of the same pod to consume — the
/// spool volume is shared between the init container and the sidecar.
pub fn staging_dir(spool: &Path) -> PathBuf {
    spool.join("journal")
}

/// The file a successful `restore-journal` leaves in [`staging_dir`]: the
/// SHA-256 of the manifest it replayed. The sidecar adopts the restored
/// workspace as its baseline only while this names the manifest it reads
/// (§8.7).
const RESTORED_MARKER: &str = "restored.json";

/// The marker a restore leaves (see [`RESTORED_MARKER`]).
#[derive(Serialize, Deserialize)]
struct RestoredBaseline {
    /// The SHA-256 of the manifest bytes the restore replayed.
    manifest_sha256: String,
}

/// Whether the restore marker in `staging` names the manifest the journal
/// just read — whether this pod's `restore-journal` replayed exactly the
/// committed chain into the workspace. The marker is consumed either way:
/// it must never adopt a second time (§8.7).
fn restored_baseline(staging: &Path, manifest_sha: &str) -> bool {
    let marker = staging.join(RESTORED_MARKER);
    let Ok(bytes) = std::fs::read(&marker) else {
        return false;
    };
    let _ = std::fs::remove_file(&marker);
    serde_json::from_slice::<RestoredBaseline>(&bytes)
        .is_ok_and(|restored| restored.manifest_sha256 == manifest_sha)
}

/// `--manifest` is required; `--object` repeats; `--dir` defaults to `/workspace`.
fn parse_restore_args(args: &[String]) -> Result<(Url, Vec<Url>, PathBuf), Error> {
    let mut manifest = None;
    let mut objects = Vec::new();
    let mut dir = None;
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--manifest" => manifest = rest.next().cloned(),
            "--object" => objects.push(
                rest.next()
                    .cloned()
                    .ok_or_else(|| Error::SnapshotRequest("--object needs a URL".to_owned()))?,
            ),
            "--dir" => dir = rest.next().cloned(),
            other => {
                return Err(Error::SnapshotRequest(format!(
                    "unknown restore-journal argument {other}"
                )));
            }
        }
    }
    let manifest = parse_url(
        manifest.ok_or_else(|| {
            Error::SnapshotRequest("restore-journal requires --manifest <presigned URL>".to_owned())
        })?,
        "manifest",
    )?;
    let objects = objects
        .into_iter()
        .map(|url| parse_url(url, "object"))
        .collect::<Result<Vec<_>, _>>()?;
    let dir = dir.map(PathBuf::from).unwrap_or_else(workspace_dir);
    Ok((manifest, objects, dir))
}

/// One http(s) URL argument.
fn parse_url(raw: String, what: &str) -> Result<Url, Error> {
    let url: Url = raw.parse().map_err(|error: url::ParseError| {
        Error::SnapshotRequest(format!("the {what} URL: {error}"))
    })?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(Error::SnapshotRequest(format!(
            "the {what} URL must be http(s)"
        )));
    }
    Ok(url)
}

/// The presigned URL whose path ends with `key`.
fn object_url(objects: &[Url], key: &str) -> Result<Url, Error> {
    objects
        .iter()
        .find(|url| url.path().ends_with(&format!("/{key}")))
        .cloned()
        .ok_or_else(|| Error::SnapshotRequest(format!("no --object URL names {key}")))
}

/// GETs a presigned URL's body.
async fn download(client: &reqwest::Client, url: &Url) -> Result<Bytes, Error> {
    let response = client
        .get(url.as_str())
        .send()
        .await
        .map_err(|error| Error::Upload(format!("the journal manifest download: {error}")))?;
    if !response.status().is_success() {
        return Err(Error::Upload(format!(
            "the journal manifest download returned {}",
            response.status()
        )));
    }
    response
        .bytes()
        .await
        .map_err(|error| Error::Upload(format!("the journal manifest download: {error}")))
}

/// Removes one path an increment recorded as deleted, strictly beneath `root_fd`
/// and never following any ancestor symlink.
fn remove_restored_beneath(root_fd: &std::os::fd::OwnedFd, relative: &str) -> Result<(), Error> {
    let rel = archive::safe_relative(Path::new(relative)).map_err(|source| Error::PathEscape {
        entry: relative.to_owned(),
        source,
    })?;
    if rel.as_os_str().is_empty() {
        return Err(Error::PathEscape {
            entry: relative.to_owned(),
            source: std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "a journaled deletion escapes the workspace",
            ),
        });
    }
    let (parent_fd, leaf) = match archive::open_parent_nofollow(root_fd, &rel) {
        Ok(pair) => pair,
        Err(rustix::io::Errno::NOENT) => return Ok(()),
        Err(rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR) => {
            return Err(Error::PathEscape {
                entry: relative.to_owned(),
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "a journaled deletion traverses a symlink",
                ),
            });
        }
        Err(errno) => {
            return Err(Error::Io {
                context: format!("resolving {relative}"),
                source: std::io::Error::from(errno),
            });
        }
    };
    match rustix::fs::unlinkat(&parent_fd, &leaf, rustix::fs::AtFlags::empty()) {
        Ok(()) | Err(rustix::io::Errno::NOENT) => Ok(()),
        Err(errno) => Err(Error::Io {
            context: format!("removing {relative}"),
            source: std::io::Error::from(errno),
        }),
    }
}

/// Removes one path an increment recorded as deleted, refusing to leave `dir`.
#[cfg(test)]
fn remove_restored(dir: &Path, relative: &str) -> Result<(), Error> {
    let root_fd = archive::open_dir_root(dir).map_err(|source| Error::Io {
        context: format!("opening {}", dir.display()),
        source,
    })?;
    remove_restored_beneath(&root_fd, relative)
}

#[cfg(test)]
mod streaming_tests {
    use super::*;

    #[test]
    fn spooled_segment_preserves_json_lines_hash_and_length() {
        let staging = std::env::temp_dir().join(format!(
            "daimyo-journal-segment-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        let lines = vec![
            JournalLine {
                sequence: 10,
                turn: Some(2),
                event: json!({"text": "first\nline"}),
            },
            JournalLine {
                sequence: 11,
                turn: Some(2),
                event: json!({"text": "second"}),
            },
        ];
        let packed = spool_events(&staging, &lines).unwrap();
        let body = std::fs::read(&packed.path).unwrap();
        let expected = lines
            .iter()
            .map(|line| format!("{}\n", serde_json::to_string(line).unwrap()))
            .collect::<String>();
        assert_eq!(
            zstd::decode_all(body.as_slice()).unwrap(),
            expected.as_bytes()
        );
        assert_eq!(packed.bytes, body.len() as u64);
        assert_eq!(packed.sha256, hex::encode(Sha256::digest(&body)));
        assert_eq!(lines.len(), 2, "spooling retains pending events for retry");
        packed.remove();
        assert!(!packed.path.exists());
        std::fs::remove_dir(staging).unwrap();
    }

    #[test]
    fn segment_writer_hashes_only_bytes_accepted_by_inner_writer() {
        struct ShortWriter;
        impl Write for ShortWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                Ok(bytes.len().min(2))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut writer = SegmentWriter {
            inner: ShortWriter,
            hash: Sha256::new(),
            bytes: 0,
        };
        assert_eq!(writer.write(b"abcd").unwrap(), 2);
        assert_eq!(writer.bytes, 2);
        assert_eq!(
            hex::encode(writer.hash.finalize()),
            hex::encode(Sha256::digest(b"ab"))
        );
    }

    #[test]
    fn remove_restored_refuses_ancestor_symlink_deletion() {
        let root = std::env::temp_dir().join(format!("dmy-rmrest-{}", ulid::Ulid::generate()));
        let work = root.join("work");
        let outside = root.join("outside");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let victim = outside.join("victim.txt");
        std::fs::write(&victim, b"precious").unwrap();
        std::os::unix::fs::symlink(&outside, work.join("escape")).unwrap();

        let error = remove_restored(&work, "escape/victim.txt").unwrap_err();
        assert!(
            matches!(error, Error::PathEscape { .. }),
            "expected PathEscape, got {error:?}"
        );
        assert_eq!(
            std::fs::read(&victim).unwrap(),
            b"precious",
            "host file outside workspace must not be unlinked"
        );
        // Deleting a symlink entry itself (leaf, not ancestor) still unlinks only the link.
        remove_restored(&work, "escape").unwrap();
        assert!(work.join("escape").symlink_metadata().is_err());
        assert_eq!(std::fs::read(&victim).unwrap(), b"precious");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn pack_changed_into_refuses_ancestor_symlink_escape() {
        let root = std::env::temp_dir().join(format!("dmy-packsym-{}", ulid::Ulid::generate()));
        let work = root.join("work");
        let outside = root.join("outside");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("secret.txt"), b"top-secret").unwrap();
        std::os::unix::fs::symlink(&outside, work.join("escape")).unwrap();

        let spool = root.join("inc.tar.zst");
        let error =
            pack_changed_into(&work, &["escape/secret.txt".to_owned()], &spool).unwrap_err();
        assert!(
            matches!(error, Error::Io { .. }),
            "expected Io error refusing symlink ancestor, got {error:?}"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn journal_base_and_incremental_archives_omit_excluded_dirs_and_keep_daimyo_state() {
        use daimyo_types::grants::SecretString;
        use http_body_util::{BodyExt, Full};
        use hyper::service::service_fn;
        use hyper_util::rt::TokioIo;
        use std::collections::BTreeMap;
        use std::sync::Mutex as StdMutex;

        // In-memory S3 stub capturing every PUT body by key.
        let objects: Arc<StdMutex<BTreeMap<String, Vec<u8>>>> =
            Arc::new(StdMutex::new(BTreeMap::new()));
        let store = objects.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let store = store.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let store = store.clone();
                        async move {
                            let method = req.method().clone();
                            let path = req.uri().path().to_owned();
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            let resp = match method {
                                Method::GET => match store.lock().unwrap().get(&path).cloned() {
                                    Some(bytes) => Response::builder()
                                        .status(StatusCode::OK)
                                        .body(Full::new(Bytes::from(bytes)))
                                        .unwrap(),
                                    None => Response::builder()
                                        .status(StatusCode::NOT_FOUND)
                                        .body(Full::new(Bytes::new()))
                                        .unwrap(),
                                },
                                Method::PUT => {
                                    store.lock().unwrap().insert(path, body.to_vec());
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .body(Full::new(Bytes::new()))
                                        .unwrap()
                                }
                                _ => Response::builder()
                                    .status(StatusCode::METHOD_NOT_ALLOWED)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap(),
                            };
                            Ok::<_, std::convert::Infallible>(resp)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(socket), svc)
                        .await;
                });
            }
        });

        let root = std::env::temp_dir().join(format!("dmy-jexcl-{}", ulid::Ulid::generate()));
        let ws = root.join("ws");
        let staging = root.join("staging");
        std::fs::create_dir_all(ws.join("src")).unwrap();
        std::fs::write(ws.join("src/lib.rs"), b"pub fn a() {}").unwrap();
        std::fs::create_dir_all(ws.join(".daimyo/harness")).unwrap();
        std::fs::write(ws.join(".daimyo/harness/sessions.json"), b"{\"v\":1}").unwrap();
        std::fs::create_dir_all(ws.join(".daimyo/harness/tmp/nix-shell.abc")).unwrap();
        std::fs::write(
            ws.join(".daimyo/harness/tmp/nix-shell.abc/miniflare.sqlite"),
            b"scratch",
        )
        .unwrap();
        std::fs::create_dir_all(ws.join("tmp")).unwrap();
        std::fs::write(ws.join("tmp/keep.txt"), b"user tmp").unwrap();
        for dir in daimyo_archive::journal::EXCLUDED_WORKSPACE_DIRS {
            let nested = ws.join("app").join(dir);
            std::fs::create_dir_all(&nested).unwrap();
            std::fs::write(nested.join("base.bin"), b"ignored").unwrap();
        }

        let sink = JournalSink {
            endpoint: endpoint.parse().unwrap(),
            region: "us-east-1".to_owned(),
            bucket: "b".to_owned(),
            prefix: "p/".to_owned(),
            access_key_id: "k".to_owned(),
            secret_access_key: SecretString::new("s"),
            interval_secs: 60,
            start_sequence: 1,
            resume_guard: Vec::new(),
            event_only: false,
        };
        let mut journal = Journal::open(sink, ws.clone(), staging.clone())
            .await
            .unwrap();

        // 1) Base sync: excluded dirs & harness TMPDIR must be absent; source,
        // user `tmp/`, and `.daimyo/` state preserved.
        journal.sync().await.unwrap();
        let base_key = format!("/b/{}", journal.manifest().chains[0].base.key);
        let base_bytes = objects.lock().unwrap()[&base_key].clone();
        let base_entries = tar_entry_paths(&base_bytes);
        assert!(
            base_entries.iter().any(|p| p == "src/lib.rs"),
            "{base_entries:?}"
        );
        assert!(
            base_entries.iter().any(|p| p == "tmp/keep.txt"),
            "{base_entries:?}"
        );
        assert!(
            base_entries
                .iter()
                .any(|p| p == ".daimyo/harness/sessions.json"),
            "{base_entries:?}"
        );
        assert!(
            base_entries
                .iter()
                .all(|p| !p.starts_with(".daimyo/harness/tmp")),
            "base archive must omit harness TMPDIR: {base_entries:?}"
        );
        for dir in daimyo_archive::journal::EXCLUDED_WORKSPACE_DIRS {
            assert!(
                base_entries
                    .iter()
                    .all(|p| !p.contains(&format!("/{dir}")) && p != dir),
                "base archive must omit {dir}: {base_entries:?}"
            );
        }

        // 2) Mutating ONLY excluded dirs or harness TMPDIR produces no incremental archive at all.
        std::fs::write(ws.join("app/node_modules/added.js"), b"more junk").unwrap();
        std::fs::create_dir_all(ws.join("target/debug")).unwrap();
        std::fs::write(ws.join("target/debug/bin"), b"elf").unwrap();
        std::fs::create_dir_all(ws.join(".daimyo/harness/home/.cache/bun")).unwrap();
        std::fs::write(ws.join(".daimyo/harness/home/.cache/bun/x"), b"cache").unwrap();
        std::fs::write(
            ws.join(".daimyo/harness/tmp/nix-shell.abc/more.sqlite"),
            b"more scratch",
        )
        .unwrap();
        std::fs::create_dir_all(ws.join("e2e/test-results/run1")).unwrap();
        std::fs::write(ws.join("e2e/test-results/run1/trace.zip"), b"trace").unwrap();
        std::fs::create_dir_all(ws.join("apps/api/.wrangler/state")).unwrap();
        std::fs::write(ws.join("apps/api/.wrangler/state/d1.sqlite"), b"d1").unwrap();
        journal.sync().await.unwrap();
        assert!(
            journal.manifest().chains[0].increments.is_empty(),
            "changes inside excluded dirs must not emit an increment"
        );

        // 3) Mutating both source/.daimyo and excluded dirs archives ONLY source/.daimyo.
        std::fs::write(ws.join("src/new.rs"), b"pub fn b() {}").unwrap();
        std::fs::write(ws.join(".daimyo/harness/sessions.json"), b"{\"v\":2}").unwrap();
        std::fs::write(ws.join("app/dist/bundle.js"), b"compiled").unwrap();
        std::fs::create_dir_all(ws.join(".venv/lib")).unwrap();
        std::fs::write(ws.join(".venv/lib/site.py"), b"venv").unwrap();
        journal.sync().await.unwrap();
        assert_eq!(journal.manifest().chains[0].increments.len(), 1);
        let inc_key = format!("/b/{}", journal.manifest().chains[0].increments[0].key);
        let inc_bytes = objects.lock().unwrap()[&inc_key].clone();
        let inc_entries = tar_entry_paths(&inc_bytes);
        assert!(
            inc_entries.iter().any(|p| p == "src/new.rs"),
            "{inc_entries:?}"
        );
        assert!(
            inc_entries
                .iter()
                .any(|p| p == ".daimyo/harness/sessions.json"),
            "{inc_entries:?}"
        );
        for dir in daimyo_archive::journal::EXCLUDED_WORKSPACE_DIRS {
            assert!(
                inc_entries
                    .iter()
                    .all(|p| !p.contains(&format!("{dir}/")) && p != dir),
                "incremental archive must omit {dir}: {inc_entries:?}"
            );
        }

        server.abort();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn manifest_position_and_claim_batch_do_not_block_during_slow_sync() {
        use daimyo_types::grants::SecretString;
        use http_body_util::{BodyExt, Full};
        use hyper::service::service_fn;
        use hyper_util::rt::TokioIo;
        use tokio::sync::Notify;

        // S3 stub that parks state-archive PUTs on `release` so we can verify
        // readers and MCP replay-guard checks never stall behind an in-flight sync.
        let put_started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let put_started_srv = Arc::clone(&put_started);
        let release_srv = Arc::clone(&release);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let put_started = Arc::clone(&put_started_srv);
                let release = Arc::clone(&release_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let put_started = Arc::clone(&put_started);
                        let release = Arc::clone(&release);
                        async move {
                            let method = req.method().clone();
                            let path = req.uri().path().to_owned();
                            let _ = req.into_body().collect().await.unwrap();
                            if method == Method::PUT && path.contains("/state/") {
                                put_started.notify_one();
                                release.notified().await;
                            }
                            let status = if method == Method::GET {
                                StatusCode::NOT_FOUND
                            } else {
                                StatusCode::OK
                            };
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(status)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(socket), svc)
                        .await;
                });
            }
        });

        let root = std::env::temp_dir().join(format!("dmy-jconc-{}", ulid::Ulid::generate()));
        let ws = root.join("ws");
        let staging = root.join("staging");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::write(ws.join("hello.txt"), b"hello").unwrap();

        let sink = JournalSink {
            endpoint: endpoint.parse().unwrap(),
            region: "us-east-1".to_owned(),
            bucket: "b".to_owned(),
            prefix: "p/".to_owned(),
            access_key_id: "k".to_owned(),
            secret_access_key: SecretString::new("s"),
            interval_secs: 60,
            start_sequence: 1,
            resume_guard: Vec::new(),
            event_only: false,
        };
        let handle = Arc::new(
            SharedJournal::open(sink, ws.clone(), staging.clone())
                .await
                .unwrap(),
        );

        let sync_handle = Arc::clone(&handle);
        let sync_task = tokio::spawn(async move { sync_handle.sync().await });

        // Wait until the archive PUT is actively in flight against the parked stub.
        tokio::time::timeout(Duration::from_secs(5), put_started.notified())
            .await
            .expect("sync should reach state archive PUT");

        // While sync holds `sync_lock` across S3 upload, all read/guard/non-sync
        // operations must complete immediately instead of blocking behind sync.
        let quick = tokio::time::timeout(Duration::from_millis(200), async {
            let _ = handle.manifest_clone();
            let _ = handle.committed_position();
            assert_eq!(
                claim_batch(&handle, "cicada", &[(0, "note".to_owned(), json!({}))]).await,
                BatchVerdict::Pass
            );
            let seq = handle
                .append(vec![IncomingEvent {
                    turn: None,
                    event: AgentEvent::Text {
                        text: "still responsive".to_owned(),
                        msg: None,
                        block: None,
                    },
                }])
                .await
                .unwrap();
            assert_eq!(seq, 0);
        })
        .await;
        assert!(
            quick.is_ok(),
            "manifest/position/claim_batch/append must not block behind an in-flight sync"
        );

        release.notify_waiters();
        sync_task.await.unwrap().unwrap();
        assert_eq!(handle.manifest_clone().chains.len(), 1);

        server.abort();
        std::fs::remove_dir_all(root).unwrap();
    }

    fn tar_entry_paths(zst_bytes: &[u8]) -> Vec<String> {
        let decoder = zstd::stream::read::Decoder::new(zst_bytes).unwrap();
        let mut archive = tar::Archive::new(decoder);
        archive
            .entries()
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let raw = entry.path().unwrap();
                raw.strip_prefix(".")
                    .unwrap_or(&raw)
                    .to_string_lossy()
                    .into_owned()
            })
            .collect()
    }
}

#[cfg(test)]
mod scan_tests {
    use std::os::unix::fs::PermissionsExt;

    use super::scan;

    #[test]
    fn a_scan_sees_changes_that_keep_size_and_mtime() {
        let dir = std::env::temp_dir().join(format!("journal-scan-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("run.sh");
        std::fs::write(&file, b"one").unwrap();
        let mtime = std::fs::metadata(&file).unwrap().modified().unwrap();
        let before = scan(&dir).unwrap();

        std::thread::sleep(std::time::Duration::from_millis(20));
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o755)).unwrap();
        let executable = scan(&dir).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        std::fs::write(&file, b"two").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        let rewritten = scan(&dir).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();

        assert!(before != executable, "a mode change is a change");
        assert!(
            executable != rewritten,
            "a rewrite with a kept mtime is a change"
        );
    }
}

#[cfg(test)]
mod save_record_tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    use daimyo_types::grants::SecretString;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use tracing_subscriber::fmt::format::JsonFields;

    use super::*;

    /// Everything logged on this thread, as the sidecar formats it.
    #[derive(Clone, Default)]
    struct Log(Arc<StdMutex<Vec<u8>>>);

    impl Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Log {
        fn install(&self) -> tracing::subscriber::DefaultGuard {
            let log = self.clone();
            tracing::subscriber::set_default(
                tracing_subscriber::fmt()
                    .fmt_fields(JsonFields::new())
                    .event_format(daimyo_telemetry::FlatJson)
                    .with_writer(move || log.clone())
                    .finish(),
            )
        }

        /// The save records since the last call.
        fn saves(&self) -> Vec<Value> {
            let bytes = std::mem::take(&mut *self.0.lock().unwrap());
            String::from_utf8(bytes)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .filter(|line| line["event"] == "workspace_save")
                .collect()
        }

        fn save(&self) -> Value {
            let mut saves = self.saves();
            assert_eq!(saves.len(), 1, "{saves:?}");
            saves.remove(0)
        }
    }

    /// Time that moves only when the test says so.
    struct FakeClock {
        base: Instant,
        elapsed: StdMutex<Duration>,
        cpu_reads: AtomicUsize,
        /// Thread CPU readings in milliseconds; `None` for an unavailable clock.
        cpu: Vec<Option<u64>>,
    }

    impl FakeClock {
        fn new(cpu: &[Option<u64>]) -> Arc<Self> {
            Arc::new(Self {
                base: Instant::now(),
                elapsed: StdMutex::new(Duration::ZERO),
                cpu_reads: AtomicUsize::new(0),
                cpu: cpu.to_vec(),
            })
        }

        fn advance(&self, millis: u64) {
            *self.elapsed.lock().unwrap() += Duration::from_millis(millis);
        }
    }

    impl SaveClock for FakeClock {
        fn now(&self) -> Instant {
            self.base + *self.elapsed.lock().unwrap()
        }

        fn thread_cpu(&self) -> Option<Duration> {
            let read = self.cpu_reads.fetch_add(1, Ordering::SeqCst);
            // The second reading ends the scan: 400 ms passed during it.
            if read == 1 {
                self.advance(400);
            }
            self.cpu[read].map(Duration::from_millis)
        }
    }

    /// An in-memory S3 that can fail a single matching PUT.
    #[derive(Default)]
    struct Store {
        objects: StdMutex<BTreeMap<String, Bytes>>,
        puts: StdMutex<Vec<(String, Bytes)>>,
        fail_next: StdMutex<Option<(&'static str, std::io::Result<StatusCode>)>>,
        /// Told of a state archive that is then never answered.
        stall: StdMutex<Option<Arc<tokio::sync::Notify>>>,
        /// Advanced by 900 ms when a state archive arrives, after packing.
        clock: StdMutex<Option<Arc<FakeClock>>>,
    }

    impl Store {
        async fn serve(self: &Arc<Self>) -> Url {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let store = Arc::clone(self);
            tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let store = Arc::clone(&store);
                    let service = service_fn(move |request: Request<Incoming>| {
                        let store = Arc::clone(&store);
                        async move { store.answer(request).await }
                    });
                    tokio::spawn(
                        hyper::server::conn::http1::Builder::new()
                            .serve_connection(TokioIo::new(socket), service),
                    );
                }
            });
            url.parse().unwrap()
        }

        async fn answer(
            &self,
            request: Request<Incoming>,
        ) -> std::io::Result<Response<Full<Bytes>>> {
            let method = request.method().clone();
            let path = request.uri().path().to_owned();
            let body = request.into_body().collect().await.unwrap().to_bytes();
            let mut status = StatusCode::OK;
            let mut answer = Bytes::new();
            if method == Method::PUT {
                if path.contains("/state/")
                    && let Some(clock) = self.clock.lock().unwrap().as_ref()
                {
                    clock.advance(900);
                }
                let stall = self.stall.lock().unwrap().clone();
                if let Some(stalled) = stall.filter(|_| path.contains("/state/")) {
                    stalled.notify_one();
                    std::future::pending::<()>().await;
                }
                self.puts.lock().unwrap().push((path.clone(), body.clone()));
                if let Some((_, failure)) = self
                    .fail_next
                    .lock()
                    .unwrap()
                    .take_if(|(part, _)| path.contains(*part))
                {
                    status = failure?;
                } else {
                    self.objects.lock().unwrap().insert(path, body);
                }
            } else {
                match self.objects.lock().unwrap().get(&path) {
                    Some(bytes) => answer = bytes.clone(),
                    None => status = StatusCode::NOT_FOUND,
                }
            }
            Ok(Response::builder()
                .status(status)
                .body(Full::new(answer))
                .unwrap())
        }
    }

    struct Pod {
        root: PathBuf,
        store: Arc<Store>,
        journal: SharedJournal,
    }

    impl Pod {
        async fn new() -> Self {
            let root = std::env::temp_dir().join(format!("dmy-save-{}", ulid::Ulid::generate()));
            std::fs::create_dir_all(root.join("work/private-dir")).unwrap();
            let store = Arc::new(Store::default());
            let sink = JournalSink {
                endpoint: store.serve().await,
                region: "us-east-1".to_owned(),
                bucket: "bucket".to_owned(),
                prefix: "journal/".to_owned(),
                access_key_id: "private-key-id".to_owned(),
                secret_access_key: SecretString::new("private-secret".to_owned()),
                interval_secs: 5,
                start_sequence: 1,
                resume_guard: Vec::new(),
                event_only: false,
            };
            let journal = SharedJournal::open(sink, root.join("work"), root.join("staging"))
                .await
                .unwrap();
            Self {
                root,
                store,
                journal,
            }
        }

        fn write(&self, path: &str, content: &str) {
            std::fs::write(self.root.join("work").join(path), content).unwrap();
        }

        fn timed(&mut self, cpu: &[Option<u64>]) -> Arc<FakeClock> {
            let clock = FakeClock::new(cpu);
            self.journal.clock = Arc::clone(&clock) as Arc<dyn SaveClock>;
            *self.store.clock.lock().unwrap() = Some(Arc::clone(&clock));
            clock
        }

        fn stored_bytes(&self, key: &str) -> u64 {
            self.store.objects.lock().unwrap()[&format!("/bucket/{key}")].len() as u64
        }
    }

    impl Drop for Pod {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    #[tokio::test]
    async fn a_lost_reply_or_gateway_error_replays_the_same_archive_before_one_manifest_commit() {
        for failure in [
            Err(std::io::ErrorKind::ConnectionReset.into()),
            Ok(StatusCode::BAD_GATEWAY),
        ] {
            let pod = Pod::new().await;
            pod.write("a.txt", "saved");
            *pod.store.fail_next.lock().unwrap() = Some(("/state/", failure));

            pod.journal.sync().await.unwrap();

            let puts = pod.store.puts.lock().unwrap();
            assert_eq!(puts.len(), 3);
            assert!(puts[0].0.contains("/state/"));
            assert!(!puts[0].1.is_empty());
            assert_eq!(puts[0], puts[1]);
            assert!(puts[2].0.ends_with("/manifest.json"));
        }
    }

    const CPU: [Option<u64>; 4] = [Some(0), Some(30), Some(100), Some(101)];

    #[tokio::test]
    async fn each_working_save_records_its_kind_and_sizes_and_an_unchanged_one_nothing() {
        let log = Log::default();
        let _log = log.install();
        let pod = Pod::new().await;
        pod.write("a.txt", "private-content");
        pod.write("b.txt", "b");
        pod.write("private-dir/c.txt", "c");
        let check = |save: &Value, kind: &str, files: u64| {
            let manifest = pod.journal.manifest_clone();
            let chain = manifest.chains.last().unwrap();
            let stored = chain.increments.last().unwrap_or(&chain.base);
            assert_eq!(save["outcome"], "success", "{save}");
            assert_eq!(save["save_kind"], kind, "{save}");
            assert_eq!(save["files_scanned"], files, "{save}");
            assert_eq!(save["bytes_packed"], pod.stored_bytes(&stored.key));
            assert_eq!(save["cpu_scope"], "scan_pack_threads");
            assert_eq!(save["unavailable_fields"], "[]");
            assert_eq!(save["level"], "INFO");
            assert!(save["duration_us"].is_u64() && save["cpu_us"].is_u64());
            assert!(save["timestamp"].is_string() && save.get("failure_stage").is_none());
            let text = save.to_string();
            assert!(
                !text.contains("private") && !text.contains("a.txt"),
                "{text}"
            );
        };

        pod.journal.sync().await.unwrap();
        check(&log.save(), "full", 3);
        pod.journal.sync().await.unwrap();
        assert_eq!(log.saves(), Vec::<Value>::new());

        pod.write("a.txt", "changed");
        pod.journal.sync().await.unwrap();
        check(&log.save(), "incremental", 3);
        std::fs::remove_file(pod.root.join("work/b.txt")).unwrap();
        pod.journal.sync().await.unwrap();
        check(&log.save(), "incremental", 2);

        for round in 2..COMPACT_AFTER {
            pod.write("a.txt", &"x".repeat(round));
            pod.journal.sync().await.unwrap();
            check(&log.save(), "incremental", 2);
        }
        // Compaction rewrites a full archive although nothing changed.
        pod.journal.sync().await.unwrap();
        check(&log.save(), "full", 2);
    }

    #[tokio::test]
    async fn duration_spans_scan_to_commit_and_cpu_is_the_blocking_threads_own() {
        let log = Log::default();
        let _log = log.install();
        let mut pod = Pod::new().await;
        pod.write("a.txt", "a");
        pod.timed(&CPU);

        pod.journal.sync().await.unwrap();

        let save = log.save();
        // 400 ms during the scan and 900 ms after packing.
        assert_eq!(save["duration_us"], 1_300_000, "{save}");
        assert_eq!(save["cpu_us"], 31_000, "{save}");
    }

    #[tokio::test]
    async fn a_late_failure_keeps_what_was_measured_and_commits_nothing() {
        let log = Log::default();
        let _log = log.install();
        let mut pod = Pod::new().await;
        pod.write("a.txt", "a");
        pod.journal.sync().await.unwrap();
        log.saves();
        let committed = pod.journal.committed_position();
        let manifest = pod.journal.committed_manifest_sha256();

        for (refused, stage) in [("/state/", "upload"), ("manifest.json", "manifest")] {
            pod.write("a.txt", stage);
            pod.timed(&CPU);
            *pod.store.fail_next.lock().unwrap() = Some((refused, Ok(StatusCode::FORBIDDEN)));

            let error = pod.journal.sync().await.unwrap_err();

            assert!(
                matches!(&error, Error::Upload(text) if text.contains("403")),
                "{error:?}"
            );
            let save = log.save();
            // Only the stage may describe the failure. A timestamp or a byte
            // count can legitimately contain the digits of the HTTP status.
            let timestamp = save["timestamp"].as_str().unwrap();
            chrono::DateTime::parse_from_rfc3339(timestamp).unwrap();
            let bytes = save["bytes_packed"].as_u64().unwrap();
            assert!(bytes > 0, "{save}");
            assert_eq!(
                save,
                json!({
                    "timestamp": timestamp,
                    "level": "INFO",
                    "target": "daimyo_sidecar::measurements",
                    "event": "workspace_save",
                    "outcome": "failure",
                    "failure_stage": stage,
                    "save_kind": "incremental",
                    "files_scanned": 1,
                    "bytes_packed": bytes,
                    "duration_us": 1_300_000,
                    "cpu_us": 31_000,
                    "cpu_scope": "scan_pack_threads",
                    "unavailable_fields": "[]",
                })
            );
            assert_eq!(pod.journal.committed_position(), committed);
            assert_eq!(pod.journal.committed_manifest_sha256(), manifest);
            assert!(pod.journal.manifest_clone().chains[0].increments.is_empty());
        }
    }

    #[tokio::test]
    async fn a_save_its_caller_abandons_is_recorded_as_a_failure() {
        let log = Log::default();
        let _log = log.install();
        let mut pod = Pod::new().await;
        pod.write("a.txt", "a");
        pod.timed(&CPU);
        let stalled = Arc::new(tokio::sync::Notify::new());
        *pod.store.stall.lock().unwrap() = Some(Arc::clone(&stalled));

        tokio::select! {
            saved = pod.journal.sync() => panic!("the upload was answered: {saved:?}"),
            () = stalled.notified() => {}
        }

        let save = log.save();
        assert_eq!(save["outcome"], "failure", "{save}");
        assert_eq!(save["failure_stage"], "upload", "{save}");
        assert_eq!(save["files_scanned"], 1);
        assert!(save["bytes_packed"].as_u64().unwrap() > 0, "{save}");
        assert_eq!(save["duration_us"], 1_300_000, "{save}");
        assert_eq!(save["cpu_us"], 31_000, "{save}");
        assert_eq!(pod.journal.committed_position(), None);
    }

    #[tokio::test]
    async fn a_failure_before_upload_names_what_it_could_not_measure() {
        let log = Log::default();
        let _log = log.install();
        let pod = Pod::new().await;
        pod.write("a.txt", "a");

        // A staging path that is a file fails the pack.
        std::fs::write(pod.root.join("staging"), "").unwrap();
        assert!(pod.journal.sync().await.is_err());
        let save = log.save();
        assert_eq!(save["failure_stage"], "pack", "{save}");
        assert_eq!(save["save_kind"], "full");
        assert_eq!(save["files_scanned"], 1);
        assert_eq!(save["unavailable_fields"], r#"["bytes_packed"]"#);
        assert!(save.get("bytes_packed").is_none() && save["cpu_us"].is_u64());

        // A workspace that is a file fails the scan.
        std::fs::remove_dir_all(pod.root.join("work")).unwrap();
        std::fs::write(pod.root.join("work"), "").unwrap();
        assert!(pod.journal.sync().await.is_err());
        let save = log.save();
        assert_eq!(save["failure_stage"], "scan", "{save}");
        assert_eq!(save["save_kind"], "unknown");
        assert_eq!(
            save["unavailable_fields"],
            r#"["files_scanned","bytes_packed"]"#
        );
        assert!(save.get("files_scanned").is_none());
        assert_eq!(pod.journal.committed_position(), None);
    }

    #[tokio::test]
    async fn an_unavailable_cpu_clock_does_not_stop_a_save() {
        let log = Log::default();
        let _log = log.install();
        let mut pod = Pod::new().await;
        pod.write("a.txt", "a");
        // The scan is measured, the pack is not: no partial sum.
        pod.timed(&[Some(0), Some(30), None, None]);

        pod.journal.sync().await.unwrap();

        let save = log.save();
        assert_eq!(save["outcome"], "success", "{save}");
        assert!(save.get("cpu_us").is_none(), "{save}");
        assert_eq!(save["unavailable_fields"], r#"["cpu_us"]"#);
        assert_eq!(pod.journal.manifest_clone().chains.len(), 1);
    }
}
