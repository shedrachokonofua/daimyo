//! Pluggable search backend abstraction for `memory_search`, `recall_search`,
//! and `recall_query`'s `semantic_score()`.
//!
//! Standalone OSS deployments default to [`PostgresSearchBackend`], which uses
//! PostgreSQL full-text search and `pgvector` cosine similarity over local
//! `memory_chunks` and `transcript_chunks`. Deployments running Delphi can set
//! `DAIMYO_SEARCH_BACKEND=delphi` to delegate indexing, hybrid retrieval, and
//! calibrated reranking to [`crate::search_delphi::DelphiSearchBackend`].
#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use daimyo_broker::Broker;
use daimyo_store::{Store, memory as memory_rows, transcripts as recall_rows};
use daimyo_types::problem::{Problem, ProblemKind};
use tracing::warn;

use crate::config::EngineConfig;
use crate::memory::{Matched, SearchHit};
use crate::memory_index::chunk;
use crate::recall::{MAX_HITS, RecallHit};

/// How many chunks each Postgres pass hands the cross-encoder reranker when
/// `[memory] rerankModel` is configured.
const RERANK_PER_PASS: i64 = 15;

/// Outcome of indexing one or more documents or transcript turns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexOutcome {
    /// Indexed cleanly with both lexical and semantic representations.
    Indexed,
    /// Indexed in degraded mode (e.g. local embedder unreachable, lexical only).
    Degraded,
}

/// Deterministic identity of one memory document inside a search backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryDocKey {
    /// Organization name.
    pub org: String,
    /// Memory store name.
    pub store: String,
    /// Namespace inside the store (empty for shared stores, `users/<person>` for legacy per-user).
    pub namespace: String,
    /// Document path inside the store.
    pub path: String,
    /// Monotonic document version (tombstone version for deletions).
    pub version: i64,
}

impl MemoryDocKey {
    /// Deterministic external record ID (`<store>/<namespace>/<path>`).
    pub fn external_id(&self) -> String {
        format!("{}/{}/{}", self.store, self.namespace, self.path)
    }
}

/// One memory document to index in a search backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryIndexDoc {
    /// Organization name.
    pub org: String,
    /// Memory store name.
    pub store: String,
    /// Namespace inside the store.
    pub namespace: String,
    /// Project owning the store.
    pub project: String,
    /// Store owner (empty for shared stores).
    pub owner: String,
    /// Document path inside the store.
    pub path: String,
    /// Monotonic document version (`current_version`).
    pub version: i64,
    /// SHA-256 hex digest of the raw document body.
    pub content_sha256: String,
    /// Full UTF-8 document text.
    pub text: String,
    /// Last modification timestamp.
    pub updated_at: DateTime<Utc>,
}

impl MemoryIndexDoc {
    /// Deterministic external record ID (`<store>/<namespace>/<path>`).
    pub fn external_id(&self) -> String {
        format!("{}/{}/{}", self.store, self.namespace, self.path)
    }
}

/// Authorized search request against one memory store and namespace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemorySearchRequest {
    /// Organization name.
    pub org: String,
    /// Authorized memory store name.
    pub store: String,
    /// Authorized namespace (empty for shared stores).
    pub namespace: String,
    /// Validated path prefix filter (empty matches all paths).
    pub path_prefix: String,
    /// Trimmed query text.
    pub query: String,
    /// Maximum hits to return (1..=50).
    pub limit: usize,
}

/// Result of searching a memory store.
#[derive(Clone, Debug, PartialEq)]
pub struct MemorySearchOutcome {
    /// Ranked hits, best first.
    pub hits: Vec<SearchHit>,
}

/// One finished conversation turn to index for recall search.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecallTurnDoc {
    /// Organization name.
    pub org: String,
    /// Principal owning the conversation.
    pub owner: String,
    /// Agent that answered the turn.
    pub agent: String,
    /// `"session"` or `"task"`.
    pub kind: String,
    /// Turn task ID.
    pub task_id: String,
    /// Session ID, or task ID for standalone tasks.
    pub conversation: String,
    /// 1-based chronological turn number inside the conversation.
    pub turn_seq: i32,
    /// Timestamp when the turn ended.
    pub at: DateTime<Utc>,
    /// Scrubbed full turn text (prompt, compact tool summaries, answer).
    pub text: String,
}

impl RecallTurnDoc {
    /// Deterministic external record ID (`turn:<task_id>:<turn_seq>`).
    pub fn external_id(&self) -> String {
        format!("turn:{}:{}", self.task_id, self.turn_seq)
    }

    /// Parent task external ID (`task:<task_id>`).
    pub fn parent_external_id(&self) -> String {
        format!("task:{}", self.task_id)
    }
}

/// Authorized search request over past conversation transcripts.
#[derive(Clone, Debug, PartialEq)]
pub struct RecallSearchRequest {
    /// Organization name.
    pub org: String,
    /// Principal whose conversations are searched.
    pub owner: String,
    /// Authorized agent names (`None` = all agents for a human caller).
    pub agents: Option<Vec<String>>,
    /// Optional kind filter (`"session"` or `"task"`).
    pub kind: Option<String>,
    /// Optional conversation ID filter.
    pub conversation: Option<String>,
    /// Optional tool name filter (exact or `<server>__<tool>` suffix).
    pub tool: Option<String>,
    /// Optional pre-resolved allowed task IDs (used by external backends for `tool` filtering).
    pub allowed_task_ids: Option<Vec<String>>,
    /// Inclusive lower bound on turn end timestamp.
    pub since: Option<DateTime<Utc>>,
    /// Exclusive/upper bound on turn end timestamp.
    pub until: Option<DateTime<Utc>>,
    /// Trimmed query text.
    pub query: String,
    /// Maximum hits to return (1..=MAX_HITS).
    pub limit: usize,
}

/// Result of searching recall transcripts.
#[derive(Clone, Debug, PartialEq)]
pub struct RecallSearchOutcome {
    /// Ranked hits, best first.
    pub hits: Vec<RecallHit>,
}

/// Request to score recall tasks semantically for `recall_query`'s
/// `semantic_score()` macro.
#[derive(Clone, Debug, PartialEq)]
pub struct RecallTaskScoreRequest {
    /// Organization name.
    pub org: String,
    /// Principal whose conversations are scoped.
    pub owner: String,
    /// Authorized agent names (`None` = all agents).
    pub agents: Option<Vec<String>>,
    /// Optional lower bound on turn end timestamp.
    pub since: Option<DateTime<Utc>>,
    /// Optional upper bound on turn end timestamp.
    pub until: Option<DateTime<Utc>>,
    /// Query text passed to `semantic_score(...)`.
    pub query: String,
    /// Maximum task candidates to retrieve from the backend.
    pub limit: usize,
}

/// Pluggable search & indexing backend for memory documents and recall transcripts.
#[async_trait]
pub trait SearchBackend: Send + Sync {
    /// Indexes or updates one memory document.
    async fn index_memory_doc(&self, doc: MemoryIndexDoc) -> Result<IndexOutcome, Problem>;

    /// Removes a deleted memory document from the search index.
    async fn delete_memory_doc(&self, key: MemoryDocKey) -> Result<(), Problem>;

    /// Searches one authorized memory store and namespace.
    async fn search_memory(&self, req: MemorySearchRequest)
    -> Result<MemorySearchOutcome, Problem>;

    /// Indexes one or more finished recall turns for `org`.
    async fn index_recall_turns(
        &self,
        org: &str,
        turns: Vec<RecallTurnDoc>,
    ) -> Result<IndexOutcome, Problem>;

    /// Deletes recall turn records (by external ID `turn:<task_id>:<turn_seq>`) for `org`.
    async fn delete_recall_turns(
        &self,
        org: &str,
        external_ids: Vec<String>,
    ) -> Result<(), Problem>;

    /// Searches authorized recall transcripts.
    async fn search_recall(&self, req: RecallSearchRequest)
    -> Result<RecallSearchOutcome, Problem>;

    /// Returns `(task_id, score)` pairs ranked by semantic relevance for
    /// `recall_query`'s `semantic_score()` CTE.
    async fn score_recall_tasks(
        &self,
        req: RecallTaskScoreRequest,
    ) -> Result<Vec<(String, f64)>, Problem>;

    /// Best-effort cleanup of per-org search collections when an `Org` is deleted.
    async fn delete_org_collections(&self, _org: &str) {}

    /// Whether this backend relies on local LiteLLM embeddings stored in
    /// PostgreSQL `memory_chunks` / `transcript_chunks` (`true` for
    /// [`PostgresSearchBackend`], `false` for external engines like Delphi).
    fn uses_local_embeddings(&self) -> bool {
        false
    }

    /// Short identifier of this backend (`"postgres"`, `"delphi"`, etc.).
    fn backend_name(&self) -> &'static str;
}

/// Standalone built-in PostgreSQL FTS + `pgvector` search backend.
///
/// Preserves the exact standalone OSS behavior: local chunking, LiteLLM
/// embeddings stored in `memory_chunks` / `transcript_chunks`, reciprocal rank
/// fusion across lexical + vector passes, and optional LiteLLM cross-encoder
/// reranking.
pub struct PostgresSearchBackend {
    store: Store,
    broker: Arc<Broker>,
    embedding_model: String,
    embedding_query_prefix: Option<String>,
    rerank_model: Option<String>,
}

impl PostgresSearchBackend {
    /// Creates a [`PostgresSearchBackend`] from the engine's store, broker, and config.
    pub fn new(store: Store, broker: Arc<Broker>, cfg: &EngineConfig) -> Self {
        Self {
            store,
            broker,
            embedding_model: cfg.memory_embedding_model.clone(),
            embedding_query_prefix: cfg.memory_embedding_query_prefix.clone(),
            rerank_model: cfg.memory_rerank_model.clone(),
        }
    }

    async fn embed_texts(&self, texts: &[String]) -> Vec<Vec<f32>> {
        if texts.is_empty() {
            return Vec::new();
        }
        match self.broker.embed(&self.embedding_model, texts).await {
            Ok(vectors) if vectors.len() == texts.len() => vectors,
            Ok(vectors) => {
                warn!(
                    expected = texts.len(),
                    answered = vectors.len(),
                    model = %self.embedding_model,
                    "the embedding gateway answered the wrong number of vectors"
                );
                Vec::new()
            }
            Err(err) => {
                warn!(
                    error = %err,
                    model = %self.embedding_model,
                    "the embedding gateway was not reached"
                );
                Vec::new()
            }
        }
    }

    async fn rerank_memory(
        &self,
        model: &str,
        query: &str,
        candidates: &mut [crate::memory::Candidate],
    ) {
        if candidates.len() < 2 {
            return;
        }
        let passages: Vec<String> = candidates
            .iter_mut()
            .map(|candidate| std::mem::take(&mut candidate.content))
            .collect();
        match self.broker.rerank(model, query, &passages).await {
            Ok(scores) if scores.len() == candidates.len() => {
                for (candidate, score) in candidates.iter_mut().zip(scores) {
                    candidate.score = score;
                }
                candidates.sort_by(|a, b| {
                    b.score
                        .total_cmp(&a.score)
                        .then_with(|| a.path.cmp(&b.path))
                        .then(a.chunk.cmp(&b.chunk))
                });
            }
            Ok(scores) => {
                warn!(
                    model,
                    chunks = candidates.len(),
                    scores = scores.len(),
                    "the reranker answered the wrong number of scores; memory search keeps the fused order"
                );
            }
            Err(err) => {
                warn!(
                    error = %err,
                    model,
                    "the reranker was not reached; memory search keeps the fused order"
                );
            }
        }
    }

    async fn rerank_recall(
        &self,
        model: &str,
        query: &str,
        mut hits: Vec<RecallHit>,
    ) -> Vec<RecallHit> {
        if hits.len() < 2 {
            return hits;
        }
        let passages: Vec<String> = hits
            .iter_mut()
            .map(|hit| std::mem::take(&mut hit.text))
            .collect();
        let scored = self.broker.rerank(model, query, &passages).await;
        for (hit, passage) in hits.iter_mut().zip(passages) {
            hit.text = passage;
        }
        match scored {
            Ok(scores) if scores.len() == hits.len() => {
                for (hit, score) in hits.iter_mut().zip(scores) {
                    hit.score = score;
                }
                hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| b.at.cmp(&a.at)));
            }
            Ok(scores) => {
                warn!(
                    model,
                    passages = hits.len(),
                    scores = scores.len(),
                    "the reranker answered the wrong number of scores; recall keeps the fused order"
                );
            }
            Err(err) => {
                warn!(
                    error = %err,
                    model,
                    "the reranker was not reached; recall keeps the fused order"
                );
            }
        }
        hits
    }
}

/// Builds the default standalone [`PostgresSearchBackend`] wrapped in an `Arc`.
pub fn postgres_search_backend(
    store: Store,
    broker: Arc<Broker>,
    cfg: &EngineConfig,
) -> Arc<dyn SearchBackend> {
    Arc::new(PostgresSearchBackend::new(store, broker, cfg))
}

#[async_trait]
impl SearchBackend for PostgresSearchBackend {
    async fn index_memory_doc(&self, doc: MemoryIndexDoc) -> Result<IndexOutcome, Problem> {
        let chunks = chunk(&doc.text);
        let vectors = self.embed_texts(&chunks).await;
        let degraded = !chunks.is_empty() && vectors.len() != chunks.len();
        let indexed: Vec<memory_rows::Chunk> = chunks
            .into_iter()
            .enumerate()
            .map(|(index, content)| memory_rows::Chunk {
                content,
                embedding: vectors.get(index).cloned().unwrap_or_default(),
            })
            .collect();
        let mut tx = self.store.engine_tx().await.map_err(unavailable)?;
        memory_rows::replace_chunks(
            &mut tx,
            &doc.org,
            &doc.store,
            &doc.namespace,
            &doc.path,
            doc.version,
            indexed,
        )
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(if degraded {
            IndexOutcome::Degraded
        } else {
            IndexOutcome::Indexed
        })
    }

    async fn delete_memory_doc(&self, key: MemoryDocKey) -> Result<(), Problem> {
        let mut tx = self.store.engine_tx().await.map_err(unavailable)?;
        memory_rows::delete_chunks(&mut tx, &key.org, &key.store, &key.namespace, &key.path)
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(())
    }

    async fn search_memory(
        &self,
        req: MemorySearchRequest,
    ) -> Result<MemorySearchOutcome, Problem> {
        let limit = (req.limit as i64).clamp(1, 50);
        let rerank_model = self.rerank_model.as_deref();
        let per_pass = match rerank_model {
            Some(_) => RERANK_PER_PASS.max(limit),
            None => limit.saturating_mul(2).max(10),
        };
        let mut tx = self.store.engine_tx().await.map_err(unavailable)?;
        let lexical = memory_rows::search_lexical(
            &mut tx,
            &req.org,
            &req.store,
            &req.namespace,
            &req.path_prefix,
            &req.query,
            per_pass,
        )
        .await
        .map_err(unavailable)?;
        let asked = match &self.embedding_query_prefix {
            Some(instruction) => format!("{instruction}{}", req.query),
            None => req.query.clone(),
        };
        let embedding = self
            .embed_texts(&[asked])
            .await
            .into_iter()
            .next()
            .filter(|vector| !vector.is_empty());
        let vector = match embedding {
            Some(vector) => memory_rows::search_vector(
                &mut tx,
                &req.org,
                &req.store,
                &req.namespace,
                &req.path_prefix,
                per_pass,
                vector,
            )
            .await
            .map_err(unavailable)?,
            None => Vec::new(),
        };
        drop(tx);
        let mut candidates = crate::memory::fuse(lexical, vector);
        if let Some(model) = rerank_model {
            self.rerank_memory(model, &req.query, &mut candidates).await;
        }
        Ok(MemorySearchOutcome {
            hits: crate::memory::documents(candidates, limit as usize),
        })
    }

    async fn index_recall_turns(
        &self,
        _org: &str,
        _turns: Vec<RecallTurnDoc>,
    ) -> Result<IndexOutcome, Problem> {
        // Postgres recall indexing writes `transcript_turns`, `transcript_chunks`,
        // `transcript_tool_calls`, and `transcript_queue` atomically in
        // `crate::recall::index_pass`.
        Ok(IndexOutcome::Indexed)
    }

    async fn delete_recall_turns(
        &self,
        _org: &str,
        _external_ids: Vec<String>,
    ) -> Result<(), Problem> {
        // Postgres recall deletion is performed directly by `daimyo_store::transcripts::forget`.
        Ok(())
    }

    async fn search_recall(
        &self,
        req: RecallSearchRequest,
    ) -> Result<RecallSearchOutcome, Problem> {
        let limit = (req.limit as i64).clamp(1, MAX_HITS);
        let rerank_model = self.rerank_model.as_deref();
        let per_pass = match rerank_model {
            Some(_) => RERANK_PER_PASS.max(limit),
            None => limit.saturating_mul(2).max(10),
        };
        let scope = recall_rows::Scope {
            org_id: &req.org,
            owner: &req.owner,
            agents: req.agents.as_deref(),
            since: req.since,
            until: req.until,
        };
        let filters = recall_rows::SearchFilters {
            conversation: req.conversation.as_deref(),
            tool: req.tool.as_deref(),
        };
        let asked = match &self.embedding_query_prefix {
            Some(prefix) => format!("{prefix}{}", req.query),
            None => req.query.clone(),
        };
        let embedding = self
            .embed_texts(&[asked])
            .await
            .into_iter()
            .next()
            .filter(|vector| !vector.is_empty());
        let mut tx = self.store.engine_tx().await.map_err(unavailable)?;
        let lexical =
            recall_rows::search_lexical_filtered(&mut tx, &scope, &filters, &req.query, per_pass)
                .await
                .map_err(unavailable)?;
        let vector = match &embedding {
            Some(embedding) => {
                recall_rows::search_vector_filtered(&mut tx, &scope, &filters, embedding, per_pass)
                    .await
                    .map_err(unavailable)?
            }
            None => Vec::new(),
        };
        drop(tx);
        let fused = crate::recall::fuse(lexical, vector);
        let ordered = match rerank_model {
            Some(model) => self.rerank_recall(model, &req.query, fused).await,
            None => fused,
        };
        let hits = ordered.into_iter().take(limit as usize).collect();
        Ok(RecallSearchOutcome { hits })
    }

    async fn score_recall_tasks(
        &self,
        req: RecallTaskScoreRequest,
    ) -> Result<Vec<(String, f64)>, Problem> {
        let asked = match &self.embedding_query_prefix {
            Some(prefix) => format!("{prefix}{}", req.query),
            None => req.query.clone(),
        };
        let Some(embedding) = self
            .embed_texts(&[asked])
            .await
            .into_iter()
            .next()
            .filter(|vector| !vector.is_empty())
        else {
            return Ok(Vec::new());
        };
        let scope = recall_rows::Scope {
            org_id: &req.org,
            owner: &req.owner,
            agents: req.agents.as_deref(),
            since: req.since,
            until: req.until,
        };
        let mut tx = self.store.engine_tx().await.map_err(unavailable)?;
        let hits = recall_rows::search_vector(&mut tx, &scope, &embedding, req.limit as i64)
            .await
            .map_err(unavailable)?;
        let mut best: HashMap<String, f64> = HashMap::new();
        for hit in hits {
            if !hit.score.is_finite() {
                continue;
            }
            best.entry(hit.task_id)
                .and_modify(|s| {
                    if hit.score > *s {
                        *s = hit.score;
                    }
                })
                .or_insert(hit.score);
        }
        let mut pairs: Vec<(String, f64)> = best.into_iter().collect();
        pairs.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(pairs)
    }

    fn uses_local_embeddings(&self) -> bool {
        true
    }

    fn backend_name(&self) -> &'static str {
        "postgres"
    }
}

/// Maps a backend mode string (`"lexical"`, `"semantic"`, `"hybrid"`) into [`Matched`].
pub(crate) fn matched_from_mode(mode: Option<&str>, degraded: bool) -> Matched {
    match mode.map(|m| m.to_ascii_lowercase()).as_deref() {
        Some("lexical") => Matched::Text,
        Some("semantic") => Matched::Vector,
        _ if degraded => Matched::Text,
        _ => Matched::Both,
    }
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
}
