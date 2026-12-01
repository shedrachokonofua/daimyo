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
//! open, each once. The agent retries a call exactly as before; the sidecar
//! forwards it only when it is known to be safe — an MCP tool whose
//! `tools/list` annotations say `readOnlyHint` or `idempotentHint` — and
//! otherwise answers `tool_interrupted` with the call and any output already
//! journaled, so the agent decides. The answer is journaled as the call's
//! `tool_result` (§8.7).

use std::collections::{HashMap, HashSet};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use daimyo_archive::journal::{
    CHAINS_KEPT, COMPACT_AFTER, Chain, JournalLine, JournalPosition, MANIFEST_KEY,
    MANIFEST_VERSION, Manifest, SEGMENTS_KEPT, Segment, StateObject,
    has_excluded_workspace_ancestor, is_excluded_workspace_dir, now_rfc3339,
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
use crate::snapshot::{spool_dir, workspace_dir};

/// One journal, shared by the readiness service, the MCP proxy and the sync loop.
pub type JournalHandle = Arc<Mutex<Journal>>;

/// The journal of one pod (§8.7).
pub struct Journal {
    sink: JournalSink,
    client: reqwest::Client,
    manifest: Manifest,
    /// Advances only after the manifest PUT succeeds, never on a failed sync.
    committed_position: Option<JournalPosition>,
    /// Events accepted since the last flush, in order.
    pending: Vec<JournalLine>,
    /// The sequence the next accepted event gets.
    next_sequence: u64,
    /// The interrupted calls the pod armed the replay guard with, not yet
    /// answered (§8.7). Each is claimed once.
    guard: Vec<InterruptedToolCall>,
    /// MCP tool annotations learned from `tools/list`, keyed `server/tool`.
    annotations: ToolAnnotationStore,
    /// The workspace as the last sync archived it, keyed by relative path.
    snapshot: HashMap<String, FileState>,
    /// Entries captured during a write must be archived again, even if stat is unchanged.
    dirty: HashSet<String>,
    workspace: PathBuf,
    staging: PathBuf,
    /// The session turn the pod is serving, when it serves turns.
    turn: Option<u32>,
    /// Whether the first archive of this pod was written.
    based: bool,
}

/// The annotations of one MCP tool, as its server advertised them (§8.7).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ToolAnnotations {
    read_only: bool,
    idempotent: bool,
}

impl ToolAnnotations {
    /// Whether re-running the tool is known to be safe (§8.7).
    fn replay_safe(self) -> bool {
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

    /// Whether `server`'s tool `name` is known to be safe to repeat. A tool
    /// whose annotations were never learned is not.
    fn replay_safe(&self, server: &str, name: &str) -> bool {
        self.0
            .lock()
            .expect("the tool annotations lock")
            .get(&format!("{server}/{name}"))
            .is_some_and(|annotations| annotations.replay_safe())
    }
}

/// One workspace file as the last sync saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct FileState {
    len: u64,
    modified: SystemTime,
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
                (manifest, hex::encode(Sha256::digest(&bytes)))
            }
            None => (Manifest::default(), String::new()),
        };
        let guard = sink.resume_guard.iter().cloned().map(normalized).collect();
        // The marker is consumed whichever way it answers: a journal opened
        // again over the same pod — a sidecar restarted mid-turn — must
        // re-base the workspace, never adopt changes the journal has not
        // committed.
        let mut snapshot = HashMap::new();
        let mut based = false;
        if manifest.restore_chain().is_some() && restored_baseline(&staging, &manifest_sha) {
            snapshot = scan(&workspace).map_err(|detail| Error::Io {
                context: "scanning the restored workspace for the journal".to_owned(),
                source: std::io::Error::other(detail),
            })?;
            based = true;
            tracing::info!(
                files = snapshot.len(),
                "the restored workspace is the journal baseline"
            );
        }
        Ok(Self {
            next_sequence: sink.start_sequence.max(manifest.last_sequence + 1),
            sink,
            client,
            committed_position: manifest.committed_position(),
            manifest,
            pending: Vec::new(),
            guard,
            annotations: ToolAnnotationStore::default(),
            snapshot,
            dirty: HashSet::new(),
            workspace,
            staging,
            turn: None,
            based,
        })
    }

    /// The manifest the journal holds.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// The recovery point the last committed manifest names; a snapshot
    /// samples it before and after packing (§11a.2).
    pub fn committed_position(&self) -> Option<JournalPosition> {
        self.committed_position.clone()
    }

    /// Appends events; a tool result flushes and syncs at once (§8.7).
    pub async fn append(&mut self, events: Vec<IncomingEvent>) -> Result<u64, Error> {
        if events
            .iter()
            .any(|event| matches!(event.event, AgentEvent::TextDelta { .. }))
        {
            return Err(Error::SnapshotRequest(
                "text_delta events are live-only and cannot be journaled".to_owned(),
            ));
        }
        let has_tool_result = events
            .iter()
            .any(|event| matches!(event.event, AgentEvent::ToolResult { .. }));
        for event in events {
            if let Some(turn) = event.turn {
                self.begin_turn(turn).await?;
            }
            self.pending.push(JournalLine {
                sequence: self.next_sequence,
                turn: event.turn.or(self.turn),
                event: serde_json::to_value(&event.event).expect("an event is JSON"),
            });
            self.next_sequence += 1;
        }
        if has_tool_result {
            self.sync().await?;
        }
        Ok(self.manifest.last_sequence)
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
        if self.turn.is_some_and(|current| current >= turn) {
            return Ok(());
        }
        self.sync().await?;
        self.turn = Some(turn);
        Ok(())
    }

    /// Flushes the buffered events and archives the workspace's changes.
    pub async fn sync(&mut self) -> Result<(), Error> {
        self.flush().await?;
        self.archive_state().await
    }

    /// Writes the buffered events as one segment and commits the manifest.
    async fn flush(&mut self) -> Result<(), Error> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let first = self.pending[0].sequence;
        let last = self.pending.last().expect("non-empty").sequence;
        let key = format!("{}events-{first:012}.jsonl", self.sink.prefix);
        let packed = spool_events(&self.staging, &self.pending)?;
        let uploaded = put_file(
            &self.client,
            &self.sink,
            &key,
            &packed,
            "application/x-ndjson",
        )
        .await;
        packed.remove();
        uploaded?;
        self.manifest.segments.push(Segment {
            key,
            first_sequence: first,
            last_sequence: last,
            turn: self.turn,
        });
        if self.manifest.segments.len() > SEGMENTS_KEPT {
            let drop = self.manifest.segments.len() - SEGMENTS_KEPT;
            self.manifest.segments.drain(..drop);
        }
        self.manifest.last_sequence = last;
        let flushed = std::mem::take(&mut self.pending);
        match self.commit().await {
            Ok(()) => Ok(()),
            Err(error) => {
                // The segment is stored but not listed: re-buffer so the next
                // flush retries it under the same key (an idempotent overwrite).
                let mut pending = flushed;
                pending.append(&mut self.pending);
                self.pending = pending;
                Err(error)
            }
        }
    }

    /// Archives the files that changed since the last sync.
    ///
    /// The first archive of a pod is a full base; later ones are increments
    /// until the chain reaches [`COMPACT_AFTER`], then a fresh base starts a
    /// new generation. A pod that adopted its restored baseline never
    /// writes that first base: its increments continue the restored chain.
    /// Deletions ride on the manifest entry, not the archive.
    async fn archive_state(&mut self) -> Result<(), Error> {
        let current = scan(&self.workspace).map_err(|detail| Error::Io {
            context: "scanning the workspace for the journal".to_owned(),
            source: std::io::Error::other(detail),
        })?;
        let changed: Vec<String> = current
            .iter()
            .filter(|(path, state)| {
                self.dirty.contains(*path) || self.snapshot.get(*path) != Some(*state)
            })
            .map(|(path, _)| path.clone())
            .collect();
        let deleted: Vec<String> = self
            .snapshot
            .keys()
            .filter(|path| !current.contains_key(*path))
            .cloned()
            .collect();
        let fresh = !self.based
            || self
                .manifest
                .chains
                .last()
                .is_some_and(|chain| chain.increments.len() >= COMPACT_AFTER);
        if !fresh && changed.is_empty() && deleted.is_empty() {
            return Ok(());
        }
        let generation = self
            .manifest
            .chains
            .last()
            .map_or(1, |chain| chain.generation + 1);
        let index = if fresh {
            0
        } else {
            self.manifest
                .chains
                .last()
                .map_or(0, |chain| chain.increments.len())
                + 1
        };
        let name = if fresh {
            format!("base-{generation}.tar.zst")
        } else {
            format!("inc-{generation}-{index}.tar.zst")
        };
        let key = format!("{}state/{name}", self.sink.prefix);
        let packed = if fresh {
            archive::pack(&self.workspace, &self.staging)?
        } else {
            pack_changed(&self.workspace, &self.staging, &changed)?
        };
        let stored = StateObject {
            key: key.clone(),
            bytes: packed.bytes,
            sha256: packed.sha256.clone(),
            turn: self.turn,
            deleted: deleted.clone(),
        };
        let uploaded = put_file(&self.client, &self.sink, &key, &packed, "application/zstd").await;
        packed.remove();
        uploaded?;
        if fresh {
            self.manifest.chains.push(Chain {
                generation,
                base: stored,
                increments: Vec::new(),
            });
            if self.manifest.chains.len() > CHAINS_KEPT {
                let drop = self.manifest.chains.len() - CHAINS_KEPT;
                self.manifest.chains.drain(..drop);
            }
            self.based = true;
        } else if let Some(chain) = self.manifest.chains.last_mut() {
            chain.increments.push(stored);
        }
        let dirty = packed.changed_files.into_iter().collect();
        match self.commit().await {
            Ok(()) => {
                self.snapshot = current;
                self.dirty = dirty;
                Ok(())
            }
            Err(error) => {
                self.dirty.extend(dirty);
                Err(error)
            }
        }
    }

    /// Rewrites the manifest after the objects it names are stored.
    async fn commit(&mut self) -> Result<(), Error> {
        self.manifest.version = MANIFEST_VERSION;
        self.manifest.updated = now_rfc3339();
        let body = serde_json::to_vec(&self.manifest).expect("a manifest is JSON");
        put_object(
            &self.client,
            &self.sink,
            &format!("{}{MANIFEST_KEY}", self.sink.prefix),
            Bytes::from(body),
            "application/json",
        )
        .await?;
        self.committed_position = self.manifest.committed_position();
        Ok(())
    }

    /// The annotation store the journal learns `tools/list` answers into.
    pub fn annotations(&self) -> ToolAnnotationStore {
        self.annotations.clone()
    }

    /// The replay guard's verdict on one request's `tools/call`s (§8.7).
    ///
    /// Each request call claims the armed call it matches, and each armed call
    /// is claimed at most once. When any claimed call is not known to be safe,
    /// only the unsafe ones are claimed — each answered `tool_interrupted` and
    /// closed in the journal — and nothing in the request runs; the safe ones
    /// stay armed for the agent's resend. When every claimed call is safe, all
    /// are claimed and the request is forwarded. Annotations are read at the
    /// claim, so a `tools/list` answered after the resume still counts.
    pub fn claim_batch(&mut self, server: &str, calls: &[(usize, String, Value)]) -> BatchVerdict {
        // (index in the guard, position in the request)
        let mut matched: Vec<(usize, usize)> = Vec::new();
        for (position, name, args) in calls {
            let index = self.guard.iter().enumerate().position(|(index, call)| {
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
        let any_unsafe = matched
            .iter()
            .any(|(index, _)| !self.is_safe(server, *index));
        if any_unsafe {
            matched.retain(|(index, _)| !self.is_safe(server, *index));
        }
        // Descending index order: each removal leaves the lower indexes in place.
        matched.sort_unstable_by_key(|b| std::cmp::Reverse(b.0));
        let claimed: Vec<(usize, InterruptedToolCall)> = matched
            .into_iter()
            .map(|(index, position)| (position, self.guard.remove(index)))
            .collect();
        if !any_unsafe {
            return BatchVerdict::Forward;
        }
        let mut interrupted = Vec::with_capacity(claimed.len());
        for (position, call) in claimed {
            self.close_interrupted(&call);
            interrupted.push((position, interrupted_result(&call)));
        }
        BatchVerdict::Interrupt(interrupted)
    }

    /// Whether the guard's call at `index` is known to be safe to repeat.
    fn is_safe(&self, server: &str, index: usize) -> bool {
        self.annotations
            .replay_safe(server, &self.guard[index].name)
    }

    /// Closes an interrupted call in the journal. Its `tool_result` is the
    /// `tool_interrupted` answer the agent received, so a later resume does not
    /// find the call still open (§8.7).
    fn close_interrupted(&mut self, call: &InterruptedToolCall) {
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
        self.pending.push(JournalLine {
            sequence: self.next_sequence,
            turn: self.turn,
            event: serde_json::to_value(&event).expect("an event is JSON"),
        });
        self.next_sequence += 1;
    }
}

/// The replay guard's verdict on one request (§8.7).
#[derive(Debug, PartialEq)]
pub enum BatchVerdict {
    /// No armed call is in the request: forward it.
    Pass,
    /// Every armed call it carries is known to be safe: forward it.
    Forward,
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
            result = Journal::open(sink.clone(), workspace_dir(), staging_dir(&spool_dir())) => result,
        };
        match result {
            Ok(journal) => return Ok(Some(Arc::new(Mutex::new(journal)))),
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
            Some(journal) => journal.lock().await.committed_position.clone(),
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
    let mut journal = journal.lock().await;
    let result = match (method, path.as_str()) {
        (Method::POST, "/journal/events") => append(&mut journal, &body).await,
        (Method::POST, "/journal/sync") => journal.sync().await.map(|()| json!({"synced": true})),
        (Method::POST, "/journal/turn") => start_turn(&mut journal, &body).await,
        (Method::GET, "/journal/manifest") => {
            Ok(serde_json::to_value(journal.manifest()).expect("JSON"))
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
async fn append(journal: &mut Journal, body: &Bytes) -> Result<Value, Error> {
    let events: Vec<IncomingEvent> =
        serde_json::from_slice(body).map_err(|error| Error::SnapshotRequest(error.to_string()))?;
    let last = journal.append(events).await?;
    Ok(json!({"lastSequence": last}))
}

/// Starts the posted turn: the archive of the turn before it, then the tag.
async fn start_turn(journal: &mut Journal, body: &Bytes) -> Result<Value, Error> {
    let start: TurnStart =
        serde_json::from_slice(body).map_err(|error| Error::SnapshotRequest(error.to_string()))?;
    journal.begin_turn(start.turn).await?;
    Ok(json!({"turn": start.turn}))
}

/// Syncs the journal every `intervalSecs` and once more on shutdown (§8.7).
pub async fn run(journal: JournalHandle, shutdown: CancellationToken) {
    let interval = {
        let seconds = journal.lock().await.sink.interval_secs.max(1);
        Duration::from_secs(seconds)
    };
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick fires at once: a pod that dies before the agent posts
    // anything still leaves its starting state behind.
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tick.tick() => {
                if let Err(error) = journal.lock().await.sync().await {
                    tracing::warn!(%error, "a journal sync failed; the next one retries");
                }
            }
        }
    }
    if let Err(error) = journal.lock().await.sync().await {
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
    journal.lock().await.claim_batch(server, calls)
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

/// PUTs one spooled object, streaming it with its precomputed hash and length.
async fn put_file(
    client: &reqwest::Client,
    sink: &JournalSink,
    key: &str,
    packed: &archive::Packed,
    content_type: &str,
) -> Result<(), Error> {
    let file = tokio::fs::File::open(&packed.path)
        .await
        .map_err(|source| Error::Io {
            context: format!("reading {}", packed.path.display()),
            source,
        })?;
    // S3 requires the signed payload hash and a known Content-Length, but
    // neither requires retaining the spooled object in memory.
    let mut request = bare_request(sink, Method::PUT, key, content_type)?;
    request
        .headers_mut()
        .insert(header::CONTENT_LENGTH, HeaderValue::from(packed.bytes));
    re_sign_payload(&mut request, sink, &packed.sha256)?;
    *request.body_mut() = Some(reqwest::Body::wrap_stream(
        tokio_util::io::ReaderStream::new(file),
    ));
    let response = client
        .execute(request)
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
fn scan(workspace: &Path) -> Result<HashMap<String, FileState>, String> {
    let mut found = HashMap::new();
    if !workspace.exists() {
        return Ok(found);
    }
    let mut pending = vec![workspace.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).map_err(|error| error.to_string())? {
            let entry = entry.map_err(|error| error.to_string())?;
            let path = entry.path();
            // DirEntry metadata does not follow symlinks, so a link to a
            // directory is journaled as the link it is.
            let meta = entry.metadata().map_err(|error| error.to_string())?;
            if meta.is_dir() {
                if !is_excluded_workspace_dir(&entry.file_name()) {
                    pending.push(path);
                }
                continue;
            }
            if !meta.is_file() && !meta.is_symlink() {
                continue;
            }
            let relative = path
                .strip_prefix(workspace)
                .map_err(|error| error.to_string())?
                .to_string_lossy()
                .to_string();
            found.insert(
                relative,
                FileState {
                    len: meta.len(),
                    modified: meta.modified().unwrap_or(UNIX_EPOCH),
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
    let spool = staging.join(format!("events-{}.jsonl", std::process::id()));
    let result = (|| {
        let file = std::fs::File::create(&spool).map_err(|source| Error::Io {
            context: format!("creating {}", spool.display()),
            source,
        })?;
        let mut writer = SegmentWriter {
            inner: BufWriter::new(file),
            hash: Sha256::new(),
            bytes: 0,
        };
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
    let spool = staging.join(format!("inc-{}.tar.zst", std::process::id()));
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
            if has_excluded_workspace_ancestor(Path::new(relative)) {
                continue;
            }
            let path = workspace.join(relative);
            // A path already gone before open has no body to tear; retain
            // the existing preflight behavior for transient workspace files.
            if path.symlink_metadata().is_ok()
                && archive::append_entry(&mut builder, &path, Path::new(relative)).map_err(
                    |source| Error::Io {
                        context: format!("archiving {relative}"),
                        source,
                    },
                )?
            {
                changed_files.push(relative.clone());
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
            remove_restored(&dir, path)?;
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
    let staging = staging_dir(spool);
    std::fs::create_dir_all(&staging).map_err(|source| Error::Io {
        context: format!("creating {}", staging.display()),
        source,
    })?;
    let marker = serde_json::to_vec(&RestoredBaseline {
        manifest_sha256: manifest_sha,
    })
    .expect("the restore marker is JSON");
    std::fs::write(staging.join(RESTORED_MARKER), marker).map_err(|source| Error::Io {
        context: "writing the journal restore marker".to_owned(),
        source,
    })?;
    Ok(RestoreSummary {
        objects: restored_objects,
        bytes,
    })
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

/// Removes one path an increment recorded as deleted, refusing to leave `dir`.
fn remove_restored(dir: &Path, relative: &str) -> Result<(), Error> {
    let path = dir.join(relative);
    if !path.starts_with(dir) || relative.split('/').any(|segment| segment == "..") {
        return Err(Error::PathEscape {
            entry: relative.to_owned(),
            source: std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "a journaled deletion escapes the workspace",
            ),
        });
    }
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(Error::Io {
            context: format!("removing {relative}"),
            source,
        }),
    }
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
        assert_eq!(body, expected.as_bytes());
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
        };
        let mut journal = Journal::open(sink, ws.clone(), staging.clone())
            .await
            .unwrap();

        // 1) Base sync: excluded dirs must be absent; source + .daimyo/ preserved.
        journal.sync().await.unwrap();
        let base_key = format!("/b/{}", journal.manifest().chains[0].base.key);
        let base_bytes = objects.lock().unwrap()[&base_key].clone();
        let base_entries = tar_entry_paths(&base_bytes);
        assert!(
            base_entries.iter().any(|p| p == "src/lib.rs"),
            "{base_entries:?}"
        );
        assert!(
            base_entries
                .iter()
                .any(|p| p == ".daimyo/harness/sessions.json"),
            "{base_entries:?}"
        );
        for dir in daimyo_archive::journal::EXCLUDED_WORKSPACE_DIRS {
            assert!(
                base_entries
                    .iter()
                    .all(|p| !p.contains(&format!("/{dir}")) && p != dir),
                "base archive must omit {dir}: {base_entries:?}"
            );
        }

        // 2) Mutating ONLY excluded dirs produces no incremental archive at all.
        std::fs::write(ws.join("app/node_modules/added.js"), b"more junk").unwrap();
        std::fs::create_dir_all(ws.join("target/debug")).unwrap();
        std::fs::write(ws.join("target/debug/bin"), b"elf").unwrap();
        std::fs::create_dir_all(ws.join(".daimyo/harness/home/.cache/bun")).unwrap();
        std::fs::write(ws.join(".daimyo/harness/home/.cache/bun/x"), b"cache").unwrap();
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
