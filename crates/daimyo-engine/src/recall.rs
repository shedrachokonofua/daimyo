//! Recall: searching, listing, reading, and querying past conversations (§11c.3).
//!
//! Memory documents hold what was worth keeping as L0/L1 working context.
//! Recall is L2: the lossless archive of past conversations and tool calls.
//! Every finished turn of a memory-mounting workload is cut into chunks (with
//! scrubbed tool call/result summaries) and indexed in `transcript_chunks` and
//! `transcript_tool_calls`.
//!
//! Whose conversations recall reads is decided here and never by the caller.
//! The owner is the person the caller acts for. For a task or session, the
//! agents are the ones that share a memory store with its agent: the same
//! circle a dream of that store reads, so an agent recalls what was said to
//! the agents it shares memory with and nothing said elsewhere. A person
//! asking for themselves reads every agent's.
#![allow(clippy::result_large_err)]

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use daimyo_store::agents as agent_rows;
use daimyo_store::task_events;
use daimyo_store::transcripts as rows;
use daimyo_types::ids::{OrgName, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::Serialize;
use serde_json::Value;
use tracing::warn;

use crate::deps::EngineDeps;
use crate::memory::caller_sub;
use crate::memory_index::{chunk, embed_texts, read_jsonl_in};
use crate::memory_transcript::{asked, turn_text as transcript_turn_text, without_shared_opening};
use crate::recall_scrub::{fence_chunk_tool_lines, scrub_and_fence_tool_result, scrub_secrets};
use crate::recall_sql::{
    DEFAULT_TIMEOUT_MS, MAX_QUERY_BYTES, MAX_QUERY_ROWS, RecallSqlOutput, SqlQueryError,
    finalize_output, plan_query,
};

/// The reciprocal rank fusion constant, as memory search uses it.
const RRF_K: f64 = 60.0;

/// Most hits one search answers.
pub const MAX_HITS: i64 = 20;

/// Default number of conversations `recall_list` returns.
pub const DEFAULT_LIST_LIMIT: i64 = 20;
/// Most conversations or groups `recall_list` returns.
pub const MAX_LIST_LIMIT: i64 = 100;

/// Most turns `recall_read` returns in one call.
pub const MAX_READ_TURNS: usize = 50;
/// Hard byte cap on rendered transcript text in `recall_read`.
pub const MAX_READ_BYTES: usize = 128 * 1024;

/// Maximum events read per turn when extracting tool calls / rendering turns.
const MAX_TURN_EVENTS: i64 = 2_000;
/// Character cap for scrubbed tool argument summaries stored in Postgres.
const MAX_TOOL_ARGS_CHARS: usize = 500;
/// Character cap for scrubbed tool result summaries stored in Postgres.
const MAX_TOOL_RESULT_CHARS: usize = 1_000;
/// Character cap for compact tool lines embedded inside `transcript_chunks`.
const MAX_CHUNK_TOOL_CHARS: usize = 300;
/// Character cap for conversation previews in `recall_list`.
const MAX_PREVIEW_CHARS: usize = 160;

/// A recall search.
#[derive(Clone, Debug, PartialEq)]
pub struct RecallQuery {
    /// What to look for, as a question or as words.
    pub query: String,
    /// Most hits to answer, at most [`MAX_HITS`].
    pub limit: i64,
    /// Only what was said at or after this.
    pub since: Option<DateTime<Utc>>,
    /// Only what was said before this.
    pub until: Option<DateTime<Utc>>,
    /// Optional agent name filter (must still lie within the caller's circle).
    pub agent: Option<String>,
    /// Optional conversation id filter.
    pub conversation: Option<String>,
    /// Optional tool name filter (only turns that invoked this tool).
    pub tool: Option<String>,
}

/// One passage of a past conversation that a search found.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecallHit {
    /// When the turn it is from ended.
    pub at: DateTime<Utc>,
    /// The agent the conversation was with.
    pub agent: String,
    /// `session` or `task`.
    pub kind: String,
    /// The session id, or the task id of a task outside a session.
    pub conversation: String,
    /// The turn's task.
    pub task: String,
    /// 1-based turn number within the conversation, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn: Option<i32>,
    /// Compact provenance reference (`conv:<conversation>#t<n>`).
    #[serde(rename = "ref")]
    pub reference: String,
    /// The fused score: reciprocal rank fusion over both passes.
    pub score: f64,
    /// The passage: what the person said, tool summaries (fenced), and what the agent answered.
    pub text: String,
}

/// Request parameters for `recall_list`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RecallListQuery {
    /// Only conversations whose last turn ended at or after this.
    pub since: Option<DateTime<Utc>>,
    /// Only conversations whose last turn ended before this.
    pub until: Option<DateTime<Utc>>,
    /// Optional agent filter (intersected with the caller's authorized circle).
    pub agent: Option<String>,
    /// Optional tool filter (only conversations invoking this tool).
    pub tool: Option<String>,
    /// Optional status filter: `"ok"` or `"error"`.
    pub status: Option<String>,
    /// Maximum conversations or groups to return (default 20, max 100).
    pub limit: Option<i64>,
    /// Optional rollup grouping: `"agent"`, `"day"`, or `"tool"`.
    pub group_by: Option<String>,
}

/// One conversation summary returned by [`list`].
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecallConversation {
    /// Session id or standalone task id.
    pub conversation: String,
    /// `session` or `task`.
    pub kind: String,
    /// Agent name.
    pub agent: String,
    /// When the conversation started.
    pub started_at: DateTime<Utc>,
    /// When the conversation's last finished turn ended.
    pub ended_at: DateTime<Utc>,
    /// Number of finished turns.
    pub turn_count: i64,
    /// Scrubbed short preview of the opening prompt.
    pub preview: String,
}

/// One grouped rollup bucket returned by [`list`] when `group_by` is set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecallGroup {
    /// Group key (agent name, `YYYY-MM-DD`, or tool name).
    pub key: String,
    /// Number of distinct conversations in this bucket.
    pub conversations: i64,
    /// Number of finished turns in this bucket.
    pub turns: i64,
    /// Number of tool calls (present when `groupBy = "tool"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub calls: Option<i64>,
}

/// Response payload of [`list`].
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecallListResult {
    /// Listed conversations when `groupBy` is omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub items: Option<Vec<RecallConversation>>,
    /// Grouping dimension when `groupBy` was specified.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_by: Option<String>,
    /// Grouped counts when `groupBy` was specified.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub groups: Option<Vec<RecallGroup>>,
}

/// Request parameters for `recall_read`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecallReadQuery {
    /// Conversation id (session id, task id, or `conv:<id>` / `conv:<id>#t<n>`).
    pub conversation: String,
    /// 1-based starting turn number (inclusive). Defaults to 1.
    pub from_turn: Option<usize>,
    /// 1-based ending turn number (inclusive). Defaults to the end (capped).
    pub to_turn: Option<usize>,
    /// Whether to include scrubbed & fenced tool calls/results. Defaults to `true`.
    pub include_tools: bool,
}

/// One full scrubbed & fenced tool call returned alongside [`RecallReadResult`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecallReadToolCall {
    /// 1-based turn number.
    pub turn: usize,
    /// 1-based tool call index within the turn.
    pub call_index: usize,
    /// Tool name.
    pub tool_name: String,
    /// Whether the tool call succeeded.
    pub ok: bool,
    /// Scrubbed tool arguments JSON/text.
    pub args: String,
    /// Scrubbed and `<untrusted_tool_result>` fenced tool result.
    pub result: String,
}

/// Verbatim conversation transcript returned by [`read`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecallReadResult {
    /// Conversation id.
    pub conversation: String,
    /// `session` or `task`.
    pub kind: String,
    /// Agent name.
    pub agent: String,
    /// Total finished turns in this conversation.
    pub total_turns: usize,
    /// First turn included (1-based).
    pub from_turn: usize,
    /// Last turn included (1-based).
    pub to_turn: usize,
    /// `true` when additional turns exist beyond the returned slice or byte cap.
    pub truncated: bool,
    /// Rendered verbatim turns (secrets scrubbed, historical tool results fenced).
    pub text: String,
    /// Full scrubbed & fenced tool calls for the returned turns (when `includeTools = true`).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<RecallReadToolCall>,
}

/// Request parameters for `recall_query`.
#[derive(Clone, Debug, PartialEq)]
pub struct RecallSqlQuery {
    /// Read-only Postgres `SELECT` statement over `conversations`, `turns`,
    /// and `tool_calls` (supports `fts()`, `fts_rank()`, `snippet()`, `fuzzy()`,
    /// `semantic_score()`, window functions, CTEs, and `ILIKE`).
    pub sql: String,
    /// Optional start of time window.
    pub since: Option<DateTime<Utc>>,
    /// Optional end of time window.
    pub until: Option<DateTime<Utc>>,
}

/// How many turns are embedded at once.
const EMBED_CONCURRENCY: usize = 8;

/// What one pass over the queue did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Pass {
    /// Turns taken from the queue, wanted by the index or not.
    taken: usize,
    /// Turns read into the index.
    indexed: u64,
    /// Of those, the turns whose embedding could not be had.
    degraded: u64,
}

/// One round of the recall indexer: reads the queue of finished turns,
/// batch after batch until it is empty or `budget` has passed, then gives
/// vectors to turns an earlier round had to index without them. Returns how
/// many turns it read and how many it gave vectors.
pub async fn round(deps: &EngineDeps, batch: i64, budget: std::time::Duration) -> (u64, u64) {
    let started = std::time::Instant::now();
    let mut indexed = 0;
    let embedder_up = loop {
        let pass = index_pass(deps, batch).await;
        indexed += pass.indexed;
        let embedder_up = pass.degraded == 0;
        let full = i64::try_from(pass.taken).is_ok_and(|taken| taken >= batch);
        if !full || !embedder_up || started.elapsed() >= budget {
            break embedder_up;
        }
    };
    let healed = if embedder_up && deps.search.uses_local_embeddings() {
        embed_pending(deps, batch).await
    } else {
        0
    };
    (indexed, healed)
}

/// Queues the finished turns the index would want and the ledger lacks
/// (§11c.3). Returns how many it queued.
pub async fn queue_backlog(deps: &EngineDeps) -> u64 {
    let queued = async {
        let mut tx = deps.store.engine_tx().await?;
        let queued = rows::queue_backlog(&mut tx).await?;
        tx.commit().await?;
        Ok::<u64, daimyo_store::StoreError>(queued)
    }
    .await;
    match queued {
        Ok(queued) => queued,
        Err(err) => {
            warn!(error = %err, "the recall indexer could not queue its backlog");
            0
        }
    }
}

/// Reads one batch of the queue. Returns how many turns it read into the index.
pub async fn index_pending(deps: &EngineDeps, limit: i64) -> u64 {
    index_pass(deps, limit).await.indexed
}

/// One batch of [`index_pending`], extracting scrubbed tool calls from
/// `task_events` (falling back to S3 `events.jsonl`) and indexing both
/// `transcript_chunks` and `transcript_tool_calls`.
async fn index_pass(deps: &EngineDeps, limit: i64) -> Pass {
    let queued = async {
        let mut tx = deps.store.engine_tx().await?;
        let queued = rows::list_unindexed(&mut tx, limit).await?;
        let unwanted: Vec<String> = queued
            .iter()
            .filter(|turn| !turn.owed)
            .map(|turn| turn.task_id.clone())
            .collect();
        rows::dequeue(&mut tx, &unwanted).await?;
        tx.commit().await?;
        Ok::<Vec<rows::UnindexedTurn>, daimyo_store::StoreError>(queued)
    }
    .await;
    let queued = match queued {
        Ok(queued) => queued,
        Err(err) => {
            warn!(error = %err, "the recall indexer could not read its queue");
            return Pass::default();
        }
    };
    let mut pass = Pass {
        taken: queued.len(),
        ..Pass::default()
    };
    let owed: Vec<rows::UnindexedTurn> = queued.into_iter().filter(|turn| turn.owed).collect();
    if owed.is_empty() {
        return pass;
    }

    let task_ids: Vec<String> = owed.iter().map(|turn| turn.task_id.clone()).collect();
    let meta_map = match deps.store.engine_tx().await {
        Ok(mut tx) => rows::turn_metadata(&mut tx, &task_ids)
            .await
            .unwrap_or_default(),
        Err(_) => HashMap::new(),
    };

    // Extract scrubbed tool calls per turn before chunking & embedding so tool
    // summaries are searchable via FTS + embeddings + reranker too.
    let mut turn_tools: Vec<(i32, Vec<rows::NewToolCall>)> = Vec::with_capacity(owed.len());
    for turn in &owed {
        let meta = meta_map.get(&turn.task_id);
        let turn_seq = meta.map_or(1, |m| m.turn_seq);
        let created_at = meta.map_or(turn.ended_at, |m| m.created_at);
        let events_jsonl = load_turn_events_jsonl(
            deps,
            &turn.org_id,
            &turn.project,
            &turn.agent,
            &turn.task_id,
            created_at,
        )
        .await;
        let calls = extract_tool_calls(&events_jsonl);
        turn_tools.push((turn_seq, calls));
    }

    if !deps.search.uses_local_embeddings() {
        for (turn, (turn_seq, calls)) in owed.iter().zip(turn_tools) {
            let full_text =
                turn_text_with_tools(&turn.owner, &turn.input, turn.result.as_ref(), &calls);
            let (kind, conversation) = match &turn.session_id {
                Some(session) => ("session".to_owned(), session.clone()),
                None => ("task".to_owned(), turn.task_id.clone()),
            };
            let turn_doc = crate::search::RecallTurnDoc {
                org: turn.org_id.clone(),
                owner: turn.owner.clone(),
                agent: turn.agent.clone(),
                kind,
                task_id: turn.task_id.clone(),
                conversation,
                turn_seq,
                at: turn.ended_at,
                text: full_text.clone(),
            };
            if let Err(err) = deps
                .search
                .index_recall_turns(&turn.org_id, vec![turn_doc])
                .await
            {
                warn!(
                    error = ?err.detail,
                    task = %turn.task_id,
                    backend = deps.search.backend_name(),
                    "a turn was not indexed in external search backend; the next round retries"
                );
                continue;
            }
            let text_chunks = chunk(&full_text);
            let written = async {
                let mut tx = deps.store.engine_tx().await?;
                let recorded =
                    rows::index_turn_without_embeddings(&mut tx, turn, text_chunks).await?;
                if recorded && !calls.is_empty() {
                    rows::insert_tool_calls(&mut tx, turn, turn_seq, &calls).await?;
                }
                rows::dequeue(&mut tx, std::slice::from_ref(&turn.task_id)).await?;
                tx.commit().await?;
                Ok::<bool, daimyo_store::StoreError>(recorded)
            }
            .await;
            match written {
                Ok(true) => pass.indexed += 1,
                Ok(false) => {}
                Err(err) => {
                    warn!(error = %err, task = %turn.task_id, "a turn's recall ledger was not written; the next round retries");
                }
            }
        }
        return pass;
    }

    let mut embedded: Vec<Vec<rows::TurnChunk>> = Vec::with_capacity(owed.len());
    for (group_idx, group) in owed.chunks(EMBED_CONCURRENCY).enumerate() {
        let base = group_idx * EMBED_CONCURRENCY;
        let texts: Vec<Vec<String>> = group
            .iter()
            .enumerate()
            .map(|(offset, turn)| {
                let (_, calls) = &turn_tools[base + offset];
                let full_text =
                    turn_text_with_tools(&turn.owner, &turn.input, turn.result.as_ref(), calls);
                chunk(&full_text)
            })
            .collect();
        let vectors =
            futures::future::join_all(texts.iter().map(|chunks| embed_texts(deps, chunks))).await;
        for (chunks, vectors) in texts.into_iter().zip(vectors) {
            embedded.push(
                chunks
                    .into_iter()
                    .enumerate()
                    .map(|(index, content)| rows::TurnChunk {
                        content,
                        embedding: vectors.get(index).cloned().unwrap_or_default(),
                    })
                    .collect(),
            );
        }
    }

    for ((turn, chunks), (turn_seq, calls)) in owed.iter().zip(embedded).zip(turn_tools) {
        let degraded = chunks.iter().any(|chunk| chunk.embedding.is_empty());
        let written = async {
            let mut tx = deps.store.engine_tx().await?;
            let recorded = rows::index_turn(&mut tx, turn, chunks).await?;
            if recorded && !calls.is_empty() {
                rows::insert_tool_calls(&mut tx, turn, turn_seq, &calls).await?;
            }
            rows::dequeue(&mut tx, std::slice::from_ref(&turn.task_id)).await?;
            tx.commit().await?;
            Ok::<bool, daimyo_store::StoreError>(recorded)
        }
        .await;
        match written {
            Ok(true) => {
                pass.indexed += 1;
                pass.degraded += u64::from(degraded);
            }
            Ok(false) => {}
            Err(err) => {
                warn!(error = %err, task = %turn.task_id, "a turn was not indexed for recall; the next round retries");
            }
        }
    }
    pass
}

/// Gives vectors to turns that were indexed without them, oldest first, at
/// most `limit` turns.
pub async fn embed_pending(deps: &EngineDeps, limit: i64) -> u64 {
    let owed = {
        let mut tx = match deps.store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                warn!(error = %err, "the recall indexer could not open a transaction");
                return 0;
            }
        };
        match rows::list_unembedded(&mut tx, limit).await {
            Ok(owed) => owed,
            Err(err) => {
                warn!(error = %err, "the recall indexer could not list unembedded turns");
                return 0;
            }
        }
    };
    let mut healed = 0;
    for turn in owed {
        let vectors = embed_texts(deps, &turn.chunks).await;
        if vectors.is_empty() {
            break;
        }
        let written = async {
            let mut tx = deps.store.engine_tx().await?;
            rows::set_embeddings(&mut tx, &turn, &vectors).await?;
            tx.commit().await?;
            Ok::<(), daimyo_store::StoreError>(())
        }
        .await;
        match written {
            Ok(()) => healed += 1,
            Err(err) => {
                warn!(error = %err, task = %turn.task_id, "a turn's vectors were not written; the next round retries");
            }
        }
    }
    healed
}

/// Loads a turn's event JSONL from Postgres `task_events`, falling back to the
/// archived S3 `events.jsonl` when `task_events` is empty.
async fn load_turn_events_jsonl(
    deps: &EngineDeps,
    org_id: &str,
    project: &str,
    agent: &str,
    task_id_str: &str,
    created_at: DateTime<Utc>,
) -> String {
    if let Ok(task_id) = TaskId::new(task_id_str)
        && let Ok(mut tx) = deps.store.engine_tx().await
        && let Ok(events) = task_events::list_after(&mut tx, &task_id, None, MAX_TURN_EVENTS).await
        && !events.is_empty()
    {
        let mut out = String::new();
        for row in events {
            if let Ok(line) = serde_json::to_string(&row.event) {
                out.push_str(&line);
                out.push('\n');
            }
        }
        return out;
    }

    if deps.archive.is_some()
        && let Ok(org) = OrgName::new(org_id)
    {
        let key = daimyo_archive::events_key(project, agent, task_id_str, created_at);
        if let Ok(Some(bytes)) = read_jsonl_in(deps, &org, &key).await {
            return String::from_utf8_lossy(&bytes).into_owned();
        }
    }

    String::new()
}

/// Extracts structured, secret-scrubbed tool calls from a turn's `events.jsonl`.
pub(crate) fn extract_tool_calls(events_jsonl: &str) -> Vec<rows::NewToolCall> {
    if events_jsonl.is_empty() {
        return Vec::new();
    }
    let mut by_id: BTreeMap<String, usize> = BTreeMap::new();
    let mut calls: Vec<rows::NewToolCall> = Vec::new();
    for line in events_jsonl.lines() {
        let Ok(event) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let Some(data) = event.get("data").and_then(Value::as_object) else {
            continue;
        };
        match data.get("type").and_then(Value::as_str) {
            Some("tool_call") => {
                let name = data
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("tool")
                    .to_owned();
                let args_raw = data
                    .get("args")
                    .map(Value::to_string)
                    .unwrap_or_else(|| "{}".to_owned());
                let args_summary = cut(&scrub_secrets(&args_raw), MAX_TOOL_ARGS_CHARS);
                let idx = calls.len();
                if let Some(id) = data.get("id").and_then(Value::as_str) {
                    by_id.insert(id.to_owned(), idx);
                }
                calls.push(rows::NewToolCall {
                    call_index: (idx + 1) as i32,
                    tool_name: name,
                    ok: true,
                    args_summary,
                    result_summary: String::new(),
                });
            }
            Some("tool_result") => {
                let idx = data
                    .get("id")
                    .and_then(Value::as_str)
                    .and_then(|id| by_id.get(id).copied())
                    .or(calls.len().checked_sub(1));
                let Some(idx) = idx else { continue };
                let ok = data.get("ok").and_then(Value::as_bool) != Some(false);
                let shown = match data.get("summary").and_then(Value::as_str) {
                    Some(summary) => summary.to_owned(),
                    None => data.get("result").map(Value::to_string).unwrap_or_default(),
                };
                calls[idx].ok = ok;
                calls[idx].result_summary =
                    cut(&scrub_secrets(shown.trim_end()), MAX_TOOL_RESULT_CHARS);
            }
            _ => {}
        }
    }
    calls
}

/// One turn as the index holds it: what was asked, then what was answered.
fn turn_text(owner: &str, input: &Value, result: Option<&Value>) -> String {
    let said = asked(input);
    let answered = match result {
        Some(result) => match result.get("text").and_then(Value::as_str) {
            Some(text) => text.to_owned(),
            None => result.to_string(),
        },
        None => String::new(),
    };
    let who = if owner.starts_with("user:") {
        "user".to_owned()
    } else {
        format!("input ({owner})")
    };
    if answered.trim().is_empty() {
        format!("{who}: {said}")
    } else {
        format!("{who}: {said}\n\nassistant: {answered}")
    }
}

/// One turn rendered for chunking into `transcript_chunks`, with secrets
/// scrubbed and compact scrubbed tool call/result summary lines included so
/// hybrid recall search finds tool-discovered facts too.
fn turn_text_with_tools(
    owner: &str,
    input: &Value,
    result: Option<&Value>,
    calls: &[rows::NewToolCall],
) -> String {
    let base = scrub_secrets(&turn_text(owner, input, result));
    if calls.is_empty() {
        return base;
    }
    let mut lines = String::new();
    for call in calls {
        lines.push_str(&format!(
            "tool {} ({}): {}\n",
            call.call_index,
            call.tool_name,
            cut(&call.args_summary, MAX_CHUNK_TOOL_CHARS)
        ));
        if !call.result_summary.is_empty() {
            let label = if call.ok { "result" } else { "error" };
            lines.push_str(&format!(
                "tool {} {label} ({}): {}\n",
                call.call_index,
                call.tool_name,
                cut(&call.result_summary, MAX_CHUNK_TOOL_CHARS)
            ));
        }
    }
    let trimmed = lines.trim_end();
    if trimmed.is_empty() {
        base
    } else if let Some(split) = base.find("\n\nassistant: ") {
        format!("{}\n\n{trimmed}{}", &base[..split], &base[split..])
    } else {
        format!("{base}\n\n{trimmed}")
    }
}

/// Searches the caller's own past conversations (§11c.3).
pub async fn search(
    deps: &EngineDeps,
    principal: &Principal,
    query: &RecallQuery,
) -> Result<Vec<RecallHit>, Problem> {
    let text = query.query.trim();
    if text.is_empty() {
        return Err(invalid("a recall search needs a query".to_owned()));
    }
    validate_window(query.since, query.until)?;
    let (org, owner, circle_agents) = authorize_scope(deps, principal).await?;
    let Some(agents) = narrow_agents(circle_agents, query.agent.as_deref()) else {
        return Ok(Vec::new());
    };
    let conversation = query
        .conversation
        .as_deref()
        .map(normalize_conversation_id)
        .filter(|s| !s.is_empty());
    let tool = query
        .tool
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let limit = query.limit.clamp(1, MAX_HITS) as usize;
    let allowed_task_ids = if let Some(tool_name) = tool
        && !deps.search.uses_local_embeddings()
    {
        let scope = rows::Scope {
            org_id: org.as_str(),
            owner: &owner,
            agents: agents.as_deref(),
            since: query.since,
            until: query.until,
        };
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let task_ids =
            rows::task_ids_for_tool(&mut tx, &scope, conversation.as_deref(), tool_name, 1000)
                .await
                .map_err(unavailable)?;
        if task_ids.is_empty() {
            return Ok(Vec::new());
        }
        Some(task_ids)
    } else {
        None
    };

    let outcome = deps
        .search
        .search_recall(crate::search::RecallSearchRequest {
            org: org.as_str().to_owned(),
            owner,
            agents,
            kind: None,
            conversation,
            tool: tool.map(str::to_owned),
            allowed_task_ids,
            since: query.since,
            until: query.until,
            query: text.to_owned(),
            limit,
        })
        .await?;
    let mut hits = outcome.hits;
    if !hits.is_empty() {
        let missing_turn_tasks: Vec<String> = hits
            .iter()
            .filter(|hit| hit.turn.is_none())
            .map(|hit| hit.task.clone())
            .collect();
        let seqs = if missing_turn_tasks.is_empty() {
            HashMap::new()
        } else {
            match deps.store.engine_tx().await {
                Ok(mut tx) => rows::turn_seqs_for_tasks(&mut tx, org.as_str(), &missing_turn_tasks)
                    .await
                    .unwrap_or_default(),
                Err(_) => HashMap::new(),
            }
        };
        for hit in &mut hits {
            if hit.turn.is_none() {
                hit.turn = seqs.get(&hit.task).copied();
            }
            hit.reference = format_ref(&hit.conversation, hit.turn);
            let scrubbed = scrub_secrets(&hit.text);
            hit.text = fence_chunk_tool_lines(&hit.agent, &scrubbed);
        }
    }
    Ok(hits)
}

/// Lists the caller's authorized past conversations (or grouped counts).
pub async fn list(
    deps: &EngineDeps,
    principal: &Principal,
    query: &RecallListQuery,
) -> Result<RecallListResult, Problem> {
    validate_window(query.since, query.until)?;
    let status = match query
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None => None,
        Some("ok") => Some("ok"),
        Some("error") => Some("error"),
        Some(other) => {
            return Err(invalid(format!(
                "status must be 'ok' or 'error', not {other:?}"
            )));
        }
    };
    let group_by = match query
        .group_by
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None => None,
        Some(g @ ("agent" | "day" | "tool")) => Some(g),
        Some(other) => {
            return Err(invalid(format!(
                "groupBy must be 'agent', 'day', or 'tool', not {other:?}"
            )));
        }
    };
    let (org, owner, circle_agents) = authorize_scope(deps, principal).await?;
    let Some(agents) = narrow_agents(circle_agents, query.agent.as_deref()) else {
        return Ok(match group_by {
            Some(g) => RecallListResult {
                items: None,
                group_by: Some(g.to_owned()),
                groups: Some(Vec::new()),
            },
            None => RecallListResult {
                items: Some(Vec::new()),
                group_by: None,
                groups: None,
            },
        });
    };
    let tool = query
        .tool
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let limit = query
        .limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT);
    let scope = rows::Scope {
        org_id: org.as_str(),
        owner: &owner,
        agents: agents.as_deref(),
        since: query.since,
        until: query.until,
    };
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    if let Some(group_by) = group_by {
        let groups =
            rows::list_conversations_grouped(&mut tx, &scope, tool, status, group_by, limit)
                .await
                .map_err(unavailable)?;
        return Ok(RecallListResult {
            items: None,
            group_by: Some(group_by.to_owned()),
            groups: Some(
                groups
                    .into_iter()
                    .map(|g| RecallGroup {
                        key: g.key,
                        conversations: g.conversations,
                        turns: g.turns,
                        calls: g.calls,
                    })
                    .collect(),
            ),
        });
    }
    let convs = rows::list_conversations(&mut tx, &scope, tool, status, limit)
        .await
        .map_err(unavailable)?;
    let items = convs
        .into_iter()
        .map(|row| {
            let prompt = asked(&row.first_input);
            let single_line: String = scrub_secrets(&prompt)
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            RecallConversation {
                conversation: row.conversation,
                kind: row.kind,
                agent: row.agent,
                started_at: row.started_at,
                ended_at: row.ended_at,
                turn_count: row.turn_count,
                preview: cut(&single_line, MAX_PREVIEW_CHARS),
            }
        })
        .collect();
    Ok(RecallListResult {
        items: Some(items),
        group_by: None,
        groups: None,
    })
}

/// Reads verbatim turns of one authorized conversation, with secret scrubbing
/// and untrusted tool-output fencing.
pub async fn read(
    deps: &EngineDeps,
    principal: &Principal,
    query: &RecallReadQuery,
) -> Result<RecallReadResult, Problem> {
    let conversation = normalize_conversation_id(&query.conversation);
    if conversation.is_empty() {
        return Err(invalid("recall_read requires a conversation id".to_owned()));
    }
    let from_turn = query.from_turn.unwrap_or(1);
    if from_turn == 0 {
        return Err(invalid("fromTurn is 1-based and must be >= 1".to_owned()));
    }
    if let Some(to_turn) = query.to_turn
        && to_turn < from_turn
    {
        return Err(invalid("toTurn must be >= fromTurn".to_owned()));
    }

    let (org, owner, agents) = authorize_scope(deps, principal).await?;
    let scope = rows::Scope {
        org_id: org.as_str(),
        owner: &owner,
        agents: agents.as_deref(),
        since: None,
        until: None,
    };
    let turns = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        rows::conversation_turns(&mut tx, &scope, &conversation)
            .await
            .map_err(unavailable)?
    };
    if turns.is_empty() {
        return Err(Problem::new(ProblemKind::NotFound).with_detail(format!(
            "conversation {conversation} not found in caller recall scope"
        )));
    }

    let total_turns = turns.len();
    let kind = turns[0].kind.clone();
    let agent = turns[0].agent.clone();
    if from_turn > total_turns {
        return Err(invalid(format!(
            "fromTurn {from_turn} exceeds conversation length ({total_turns} turns)"
        )));
    }
    let requested_end = query.to_turn.unwrap_or(total_turns).min(total_turns);
    let max_end = from_turn
        .saturating_add(MAX_READ_TURNS)
        .saturating_sub(1)
        .min(requested_end);

    let mut rendered_text = String::new();
    let mut tools_out: Vec<RecallReadToolCall> = Vec::new();
    let mut previous_prompt: Option<String> = None;
    let mut actual_end = from_turn;
    let mut truncated = max_end < requested_end || requested_end < total_turns;

    for (idx, turn) in turns
        .iter()
        .enumerate()
        .skip(from_turn - 1)
        .take(max_end - from_turn + 1)
    {
        let turn_num = idx + 1;
        let prompt = asked(&turn.input);
        let said = match &previous_prompt {
            Some(prev) => without_shared_opening(prev, &prompt),
            None => prompt.clone(),
        };
        let scrubbed_said = scrub_secrets(&said);
        let mut turn_block = format!("## turn {turn_num}, ended {}\n", turn.ended_at.to_rfc3339());
        if query.include_tools {
            let events_jsonl = load_turn_events_jsonl(
                deps,
                org.as_str(),
                &turn.project,
                &turn.agent,
                &turn.task_id,
                turn.created_at,
            )
            .await;
            if !events_jsonl.is_empty() {
                let rendered = transcript_turn_text(
                    &turn.by,
                    &scrubbed_said,
                    &events_jsonl,
                    turn_num,
                    "tools",
                );
                let safe_turn = render_fenced_transcript_turn(&turn.agent, &rendered.text);
                turn_block.push_str(&safe_turn);
                if !safe_turn.ends_with('\n') {
                    turn_block.push('\n');
                }
                for line in rendered.tools.lines() {
                    if let Ok(call) = serde_json::from_str::<Value>(line) {
                        let call_index =
                            call.get("n").and_then(Value::as_u64).unwrap_or(0) as usize;
                        let tool_name = call
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("tool")
                            .to_owned();
                        let ok = call.get("ok").and_then(Value::as_bool) != Some(false);
                        let args = scrub_secrets(
                            &call
                                .get("args")
                                .map(Value::to_string)
                                .unwrap_or_else(|| "{}".to_owned()),
                        );
                        let raw_result = call
                            .get("result")
                            .map(Value::to_string)
                            .or_else(|| {
                                call.get("summary")
                                    .and_then(Value::as_str)
                                    .map(str::to_owned)
                            })
                            .unwrap_or_default();
                        let fenced_result =
                            scrub_and_fence_tool_result(&turn.agent, &tool_name, &raw_result);
                        tools_out.push(RecallReadToolCall {
                            turn: turn_num,
                            call_index,
                            tool_name,
                            ok,
                            args,
                            result: fenced_result,
                        });
                    }
                }
            } else {
                let fallback =
                    scrub_secrets(&turn_text(&turn.by, &turn.input, turn.result.as_ref()));
                turn_block.push_str(&fallback);
                turn_block.push('\n');
            }
        } else {
            let plain = scrub_secrets(&turn_text(&turn.by, &turn.input, turn.result.as_ref()));
            turn_block.push_str(&plain);
            turn_block.push('\n');
        }
        turn_block.push('\n');

        if !rendered_text.is_empty()
            && rendered_text.len().saturating_add(turn_block.len()) > MAX_READ_BYTES
        {
            truncated = true;
            break;
        }
        rendered_text.push_str(&turn_block);
        actual_end = turn_num;
        previous_prompt = Some(prompt);
    }

    Ok(RecallReadResult {
        conversation,
        kind,
        agent,
        total_turns,
        from_turn,
        to_turn: actual_end,
        truncated,
        text: rendered_text.trim_end().to_owned(),
        tools: tools_out,
    })
}

/// Compiles a read-only SQL `SELECT` statement through the AST allowlist
/// compiler and runs it directly in Postgres against the caller's authorized
/// recall scope (`org_id` RLS + `owner` + `circle()` agents).
pub async fn query(
    deps: &EngineDeps,
    principal: &Principal,
    req: &RecallSqlQuery,
) -> Result<RecallSqlOutput, Problem> {
    if req.sql.trim().is_empty() {
        return Err(invalid(
            "recall_query requires a non-empty SQL SELECT statement".to_owned(),
        ));
    }
    validate_window(req.since, req.until)?;
    let plan = plan_query(&req.sql).map_err(map_sql_err)?;
    let (org, owner, agents) = authorize_scope(deps, principal).await?;

    let compiled = if plan.semantic_queries.is_empty() {
        plan.finalize(&[], MAX_QUERY_ROWS).map_err(map_sql_err)?
    } else if deps.search.uses_local_embeddings() {
        let embeddings = embed_texts(deps, &plan.semantic_queries).await;
        plan.finalize(&embeddings, MAX_QUERY_ROWS)
            .map_err(map_sql_err)?
    } else {
        let futs = plan.semantic_queries.iter().map(|q| {
            deps.search
                .score_recall_tasks(crate::search::RecallTaskScoreRequest {
                    org: org.as_str().to_owned(),
                    owner: owner.clone(),
                    agents: agents.clone(),
                    since: req.since,
                    until: req.until,
                    query: q.clone(),
                    limit: 100,
                })
        });
        let task_scores = futures::future::try_join_all(futs).await?;
        plan.finalize_with_task_scores(&task_scores, MAX_QUERY_ROWS)
            .map_err(map_sql_err)?
    };

    let scope = rows::Scope {
        org_id: org.as_str(),
        owner: &owner,
        agents: agents.as_deref(),
        since: req.since,
        until: req.until,
    };

    let raw = {
        let mut tx = deps.store.org_tx(&org).await.map_err(unavailable)?;
        rows::execute_recall_sql(
            &mut tx,
            &scope,
            &compiled.sql,
            &compiled.params,
            DEFAULT_TIMEOUT_MS,
        )
        .await
        .map_err(map_pg_query_err)?
    };

    Ok(finalize_output(
        raw.columns,
        raw.rows,
        &compiled.fenced_result_cols,
        compiled.references_tool_results,
        MAX_QUERY_ROWS,
        MAX_QUERY_BYTES,
    ))
}

fn map_sql_err(err: SqlQueryError) -> Problem {
    match err {
        SqlQueryError::Invalid(msg) | SqlQueryError::Timeout(msg) => invalid(msg),
        SqlQueryError::Internal(msg) => unavailable(msg),
    }
}

fn map_pg_query_err(err: daimyo_store::StoreError) -> Problem {
    if let daimyo_store::StoreError::Sql(sqlx::Error::Database(ref db_err)) = err {
        match db_err.code().as_deref() {
            Some("57014") => {
                return invalid(format!(
                    "recall_query exceeded the {DEFAULT_TIMEOUT_MS}ms execution timeout"
                ));
            }
            Some(code) if code.starts_with("42") || code.starts_with("22") || code == "25006" => {
                return invalid(format!("SQL query error: {}", db_err.message()));
            }
            _ => {}
        }
    }
    unavailable(err)
}

/// Scrubs secrets and fences `tool N result:` / `tool N error:` lines produced
/// by `memory_transcript::turn_text`, mapping each call index back to its tool
/// name from the preceding `tool N: <name> ...` line.
fn render_fenced_transcript_turn(agent: &str, rendered: &str) -> String {
    let mut tool_names: HashMap<usize, String> = HashMap::new();
    let mut out = String::with_capacity(rendered.len() + 64);
    for line in rendered.lines() {
        // Strip the dreamer-only footer line pointing to a sidecar tools file.
        if line.starts_with("tools of this turn in full") {
            continue;
        }
        let scrubbed = scrub_secrets(line);
        if let Some(rest) = scrubbed.strip_prefix("tool ")
            && let Some(space) = rest.find(|c: char| !c.is_ascii_digit())
            && let Ok(num) = rest[..space].parse::<usize>()
        {
            let tail = &rest[space..];
            if let Some(after_colon) = tail.strip_prefix(": ") {
                let name = after_colon
                    .split_whitespace()
                    .next()
                    .unwrap_or("tool")
                    .to_owned();
                tool_names.insert(num, name);
                out.push_str(&scrubbed);
                out.push('\n');
                continue;
            }
            if let Some(payload) = tail.strip_prefix(" result: ") {
                let name = tool_names.get(&num).map(String::as_str).unwrap_or("tool");
                out.push_str(&format!(
                    "tool {num} result ({name}): {}\n",
                    crate::recall_scrub::fence_tool_result(agent, name, payload)
                ));
                continue;
            }
            if let Some(payload) = tail.strip_prefix(" error: ") {
                let name = tool_names.get(&num).map(String::as_str).unwrap_or("tool");
                out.push_str(&format!(
                    "tool {num} error ({name}): {}\n",
                    crate::recall_scrub::fence_tool_result(agent, name, payload)
                ));
                continue;
            }
        }
        out.push_str(&scrubbed);
        out.push('\n');
    }
    out
}

/// The fewest characters a forget's `containing` may have.
const MIN_FORGET_CHARS: usize = 3;

/// Takes passages of the caller's own conversations out of recall (§11c.3).
pub async fn forget(
    deps: &EngineDeps,
    principal: &Principal,
    conversation: Option<&str>,
    containing: Option<&str>,
    everything: bool,
) -> Result<rows::Forgotten, Problem> {
    if matches!(principal, Principal::Workload { .. }) {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("a task or session searches recall but cannot forget from it"));
    }
    let conversation = conversation.map(str::trim).filter(|id| !id.is_empty());
    let containing = containing.map(str::trim).filter(|text| !text.is_empty());
    let named = conversation.is_some() || containing.is_some();
    if !named && !everything {
        return Err(invalid(
            "a forget names a conversation, text the passages to forget contain, or everything"
                .to_owned(),
        ));
    }
    if named && everything {
        return Err(invalid(
            "everything is asked for alone, without a conversation or a text".to_owned(),
        ));
    }
    if let Some(text) = containing
        && text.chars().count() < MIN_FORGET_CHARS
    {
        return Err(invalid(format!(
            "containing must be at least {MIN_FORGET_CHARS} characters"
        )));
    }
    let org = principal.org().clone();
    let owner = principal.sub();
    if !deps.search.uses_local_embeddings() {
        let external_ids: Vec<String> = {
            let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
            rows::list_forget_turns(
                &mut tx,
                org.as_str(),
                &owner,
                conversation,
                containing,
                everything,
            )
            .await
            .map_err(unavailable)?
            .into_iter()
            .map(|(task_id, turn_seq)| format!("turn:{task_id}:{turn_seq}"))
            .collect()
        };
        if !external_ids.is_empty() {
            deps.search
                .delete_recall_turns(org.as_str(), external_ids)
                .await?;
        }
    }
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let forgotten = rows::forget(
        &mut tx,
        org.as_str(),
        &owner,
        conversation,
        containing,
        everything,
    )
    .await
    .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;
    tracing::info!(
        org = %org,
        owner,
        passages = forgotten.passages,
        turns = forgotten.turns,
        "a forget took conversations out of recall"
    );
    Ok(forgotten)
}

/// Resolves `(org, owner, authorized_agents)` for any recall operation.
async fn authorize_scope(
    deps: &EngineDeps,
    principal: &Principal,
) -> Result<(OrgName, String, Option<Vec<String>>), Problem> {
    let org = principal.org().clone();
    let owner = caller_sub(principal).ok_or_else(|| {
        invalid("the caller acts for nobody whose conversations it could recall".to_owned())
    })?;
    let agents = circle(deps, principal).await?;
    Ok((org, owner, agents))
}

/// Intersects an optional caller-requested `agent` filter with the authorized
/// circle. Returns `None` when the requested agent is outside the circle (the
/// caller gets an empty result rather than bypassing authorization).
fn narrow_agents(
    circle: Option<Vec<String>>,
    requested: Option<&str>,
) -> Option<Option<Vec<String>>> {
    let requested = requested.map(str::trim).filter(|s| !s.is_empty());
    match (circle, requested) {
        (agents, None) => Some(agents),
        (None, Some(agent)) => Some(Some(vec![agent.to_owned()])),
        (Some(allowed), Some(agent)) => {
            if allowed.iter().any(|a| a == agent) {
                Some(Some(vec![agent.to_owned()]))
            } else {
                None
            }
        }
    }
}

/// Normalizes a conversation id, accepting bare `<id>` as well as `conv:<id>`
/// or `conv:<id>#t<n>`.
pub(crate) fn normalize_conversation_id(raw: &str) -> String {
    let trimmed = raw.trim();
    let without_prefix = trimmed.strip_prefix("conv:").unwrap_or(trimmed);
    let without_turn = without_prefix
        .split_once('#')
        .map_or(without_prefix, |(id, _)| id);
    without_turn.trim().to_owned()
}

pub(crate) fn format_ref(conversation: &str, turn: Option<i32>) -> String {
    match turn {
        Some(n) => format!("conv:{conversation}#t{n}"),
        None => format!("conv:{conversation}"),
    }
}

fn validate_window(
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
) -> Result<(), Problem> {
    if let (Some(since), Some(until)) = (since, until)
        && until <= since
    {
        return Err(invalid(
            "the window of a recall request ends before it starts".to_owned(),
        ));
    }
    Ok(())
}

/// The agents whose conversations the caller may recall.
async fn circle(deps: &EngineDeps, principal: &Principal) -> Result<Option<Vec<String>>, Problem> {
    let Principal::Workload {
        org,
        project,
        agent,
        ..
    } = principal
    else {
        return Ok(None);
    };
    let agents = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        agent_rows::list(&mut tx, org.as_str())
            .await
            .map_err(unavailable)?
    };
    let own: Vec<String> = crate::memory::principal_mounts(deps, principal)
        .await?
        .into_iter()
        .map(|mount| mount.store)
        .collect();
    if own.is_empty() {
        return Err(invalid(format!(
            "agent {agent} mounts no memory store, so it has no past conversations to recall"
        )));
    }
    let mut readable: Vec<String> = Vec::new();
    for store in own {
        match crate::memory::authorize_read(deps, principal, &store, "").await {
            Ok(()) => readable.push(store),
            Err(problem)
                if matches!(
                    problem.kind,
                    ProblemKind::PolicyDenied | ProblemKind::NotFound
                ) => {}
            Err(problem) => return Err(problem),
        }
    }
    if readable.is_empty() {
        return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
            "agent {agent} may read none of the memory stores it mounts, so it may not search the conversations they are made from"
        )));
    }
    let mut circle: Vec<String> = agents
        .iter()
        .filter(|row| row.project == project.as_str())
        .filter(|row| {
            mounts(&row.spec)
                .iter()
                .any(|store| readable.contains(store))
        })
        .map(|row| row.name.clone())
        .collect();
    let attached = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        daimyo_store::memory::attached_agents(&mut tx, org.as_str(), project.as_str(), &readable)
            .await
            .map_err(unavailable)?
    };
    for agent in attached {
        if !circle.contains(&agent) {
            circle.push(agent);
        }
    }
    Ok(Some(circle))
}

/// The stores a mirrored `Agent` spec lists for every workload.
fn mounts(spec: &Value) -> Vec<String> {
    spec.get("memory")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|mount| {
            mount.get("scope").and_then(Value::as_str)
                != Some(daimyo_types::memory::LEGACY_PER_USER_SCOPE)
        })
        .filter_map(|mount| mount.get("store").and_then(Value::as_str))
        .map(str::to_owned)
        .collect()
}

/// Fuses the two passes by reciprocal rank.
pub(crate) fn fuse(lexical: Vec<rows::Hit>, vector: Vec<rows::Hit>) -> Vec<RecallHit> {
    let mut fused: Vec<RecallHit> = Vec::new();
    for pass in [lexical, vector] {
        for (rank, hit) in pass.into_iter().enumerate() {
            let score = 1.0 / (RRF_K + rank as f64 + 1.0);
            match fused
                .iter_mut()
                .find(|known| known.task == hit.task_id && known.text == hit.content)
            {
                Some(known) => known.score += score,
                None => {
                    let reference = format_ref(&hit.conversation, None);
                    fused.push(RecallHit {
                        at: hit.at,
                        agent: hit.agent,
                        kind: hit.kind,
                        conversation: hit.conversation,
                        task: hit.task_id,
                        turn: None,
                        reference,
                        score,
                        text: hit.content,
                    });
                }
            }
        }
    }
    fused.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then(b.at.cmp(&a.at))
            .then(a.task.cmp(&b.task))
    });
    fused
}

fn cut(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

fn invalid(detail: String) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn hit(task: &str, chunk: i32, content: &str, at: &str) -> rows::Hit {
        rows::Hit {
            task_id: task.to_owned(),
            chunk,
            agent: "keeper".to_owned(),
            kind: "session".to_owned(),
            conversation: "s1".to_owned(),
            at: DateTime::parse_from_rfc3339(at)
                .expect("a time")
                .with_timezone(&Utc),
            score: 0.0,
            content: content.to_owned(),
        }
    }

    #[test]
    fn a_turn_is_indexed_as_what_was_asked_and_what_was_answered() {
        assert_eq!(
            turn_text(
                "user:ada",
                &json!({"prompt": "Any site for guided imagery?"}),
                Some(&json!({"text": "Try Mindful.org."})),
            ),
            "user: Any site for guided imagery?\n\nassistant: Try Mindful.org."
        );
        assert_eq!(
            turn_text("ci:marrow", &json!({"n": 1}), Some(&json!({"ok": true}))),
            "input (ci:marrow): {\"n\":1}\n\nassistant: {\"ok\":true}"
        );
        assert_eq!(
            turn_text("user:ada", &json!({"prompt": "Hello"}), None),
            "user: Hello"
        );
    }

    #[test]
    fn tool_calls_are_extracted_scrubbed_and_included_in_turn_chunks() {
        let events = [
            json!({
                "type": "daimyo.task.event.v1",
                "data": {
                    "type": "tool_call",
                    "id": "c1",
                    "name": "http_get",
                    "args": { "url": "https://api.example.com", "token": "sk-proj-1234567890abcdef1234567890" }
                }
            })
            .to_string(),
            json!({
                "type": "daimyo.task.event.v1",
                "data": {
                    "type": "tool_result",
                    "id": "c1",
                    "ok": true,
                    "summary": "status=200 Authorization: Bearer secret_token_value_99"
                }
            })
            .to_string(),
        ]
        .join("\n");
        let calls = extract_tool_calls(&events);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].tool_name, "http_get");
        assert!(calls[0].ok);
        assert!(!calls[0].args_summary.contains("sk-proj-"));
        assert!(calls[0].args_summary.contains("[REDACTED]"));
        assert!(!calls[0].result_summary.contains("secret_token_value_99"));
        assert!(calls[0].result_summary.contains("Bearer [REDACTED]"));

        let text = turn_text_with_tools(
            "user:ada",
            &json!({"prompt": "Check endpoint"}),
            Some(&json!({"text": "Endpoint returned 200."})),
            &calls,
        );
        assert!(text.contains("tool 1 (http_get):"));
        assert!(
            text.contains("tool 1 result (http_get): status=200 Authorization: Bearer [REDACTED]")
        );

        let fenced = fence_chunk_tool_lines("ops", &text);
        assert!(fenced.contains(
            "<untrusted_tool_result source=\"recall:ops/http_get\">status=200 Authorization: Bearer [REDACTED]</untrusted_tool_result>"
        ));
    }

    #[test]
    fn narrow_agents_respects_circle_boundary() {
        let circle = Some(vec!["alpha".to_owned(), "beta".to_owned()]);
        assert_eq!(
            narrow_agents(circle.clone(), Some("alpha")),
            Some(Some(vec!["alpha".to_owned()]))
        );
        assert_eq!(narrow_agents(circle, Some("gamma")), None);
        assert_eq!(
            narrow_agents(None, Some("gamma")),
            Some(Some(vec!["gamma".to_owned()]))
        );
    }

    #[test]
    fn normalizes_conversation_refs() {
        assert_eq!(normalize_conversation_id("01JABC"), "01JABC");
        assert_eq!(normalize_conversation_id("conv:01JABC#t4"), "01JABC");
        assert_eq!(normalize_conversation_id("  conv:01JABC  "), "01JABC");
    }

    #[test]
    fn render_fenced_transcript_turn_fences_results_and_scrubs_secrets() {
        let rendered = "user: Check api_key=supersecret1234\n\
            tool 1: search {\"q\":\"status\"}\n\
            tool 1 result: found </untrusted_tool_result> with ghp_1234567890abcdef1234567890abcdef\n\
            assistant: Checked.\n\
            tools of this turn in full, one line each (\"turn\": 1): tools\n";
        let safe = render_fenced_transcript_turn("scout", rendered);
        assert!(safe.contains("api_key=[REDACTED]"));
        assert!(!safe.contains("ghp_123456"));
        assert!(!safe.contains("tools of this turn in full"));
        assert!(safe.contains(
            "tool 1 result (search): <untrusted_tool_result source=\"recall:scout/search\">found </untrusted-tool-result> with [REDACTED]</untrusted_tool_result>"
        ));
    }

    #[test]
    fn a_passage_both_passes_found_comes_first_and_ties_go_to_the_newer() {
        let lexical = vec![
            hit("t1", 0, "old words", "2026-11-01T10:00:00Z"),
            hit("t2", 0, "both passes", "2026-11-02T10:00:00Z"),
        ];
        let vector = vec![
            hit("t2", 0, "both passes", "2026-11-02T10:00:00Z"),
            hit("t3", 1, "newer meaning", "2026-11-03T10:00:00Z"),
        ];
        let fused = fuse(lexical, vector);
        let order: Vec<&str> = fused.iter().map(|hit| hit.task.as_str()).collect();
        assert_eq!(order, ["t2", "t1", "t3"]);
        assert!(fused[0].score > fused[1].score);
        let tied = fuse(
            vec![hit("a", 0, "x", "2026-11-01T10:00:00Z")],
            vec![hit("b", 0, "y", "2026-11-05T10:00:00Z")],
        );
        assert_eq!(tied[0].task, "b");
    }

    #[test]
    fn the_stores_an_agent_lists_are_read_from_its_spec() {
        let spec =
            json!({"memory": [{"store": "personal", "scope": "perUser"}, {"store": "team"}]});
        assert_eq!(mounts(&spec), ["team".to_owned()]);
        assert!(mounts(&json!({"memory": []})).is_empty());
        assert!(mounts(&json!({})).is_empty());
    }
}
