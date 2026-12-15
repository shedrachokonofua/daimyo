//! Delphi HTTP search backend (`so/delphi`).
//!
//! Implements [`SearchBackend`] over Delphi's collection, record, and search
//! HTTP API using projected Kubernetes ServiceAccount JWTs (cached 60s) or an
//! optional static bearer token for local development and tests.
#![allow(clippy::result_large_err)]

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use daimyo_types::problem::{Problem, ProblemKind};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;
use tracing::warn;

use crate::config::DelphiConfig;
use crate::memory::SearchHit;
use crate::recall::{RecallHit, format_ref};
use crate::search::{
    IndexOutcome, MemoryDocKey, MemoryIndexDoc, MemorySearchOutcome, MemorySearchRequest,
    RecallSearchOutcome, RecallSearchRequest, RecallTaskScoreRequest, RecallTurnDoc, SearchBackend,
    matched_from_mode,
};

/// Source epoch tag sent on all Delphi collections and record mutations.
pub const SOURCE_EPOCH: &str = "daimyo-v1";

/// How long a projected ServiceAccount JWT read from `token_file` stays cached.
const TOKEN_CACHE_TTL: Duration = Duration::from_secs(60);

/// Delphi's `SearchRequest.limit` bounds enforced by Huma (`1..=100`).
const MIN_SEARCH_LIMIT: usize = 1;
const MAX_SEARCH_LIMIT: usize = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CollectionKind {
    Memory,
    Recall,
}

struct CachedToken {
    token: String,
    loaded_at: Instant,
}

struct TokenProvider {
    static_token: Option<String>,
    token_file: Option<PathBuf>,
    cache: RwLock<Option<CachedToken>>,
}

impl TokenProvider {
    fn new(static_token: Option<String>, token_file: Option<PathBuf>) -> Self {
        let static_token = static_token
            .map(|t| t.trim().to_owned())
            .filter(|t| !t.is_empty());
        Self {
            static_token,
            token_file,
            cache: RwLock::new(None),
        }
    }

    async fn bearer_token(&self) -> Result<Option<String>, Problem> {
        if let Some(token) = &self.static_token {
            return Ok(Some(token.clone()));
        }
        let Some(path) = &self.token_file else {
            return Ok(None);
        };
        {
            let guard = self.cache.read().await;
            if let Some(cached) = guard.as_ref()
                && cached.loaded_at.elapsed() < TOKEN_CACHE_TTL
            {
                return Ok(Some(cached.token.clone()));
            }
        }
        let mut guard = self.cache.write().await;
        if let Some(cached) = guard.as_ref()
            && cached.loaded_at.elapsed() < TOKEN_CACHE_TTL
        {
            return Ok(Some(cached.token.clone()));
        }
        let raw = tokio::fs::read_to_string(path).await.map_err(|err| {
            unavailable(format!(
                "failed to read Delphi token file {}: {err}",
                path.display()
            ))
        })?;
        let token = raw.trim().to_owned();
        if token.is_empty() {
            return Err(unavailable(format!(
                "Delphi token file {} is empty",
                path.display()
            )));
        }
        *guard = Some(CachedToken {
            token: token.clone(),
            loaded_at: Instant::now(),
        });
        Ok(Some(token))
    }
}

/// Search backend delegating indexing, hybrid retrieval, and calibrated
/// reranking to a Delphi HTTP service.
pub struct DelphiSearchBackend {
    cfg: DelphiConfig,
    base_url: String,
    http: reqwest::Client,
    tokens: TokenProvider,
    ensured: RwLock<HashSet<String>>,
}

impl DelphiSearchBackend {
    /// Builds a [`DelphiSearchBackend`] after validating `cfg`.
    pub fn new(cfg: DelphiConfig) -> Result<Self, String> {
        cfg.validate()?;
        let base_url = cfg.url.trim().trim_end_matches('/').to_owned();
        let http = reqwest::Client::builder()
            .timeout(cfg.timeout)
            .build()
            .map_err(|err| format!("failed to build Delphi HTTP client: {err}"))?;
        let tokens = TokenProvider::new(cfg.token.clone(), cfg.token_file.clone());
        Ok(Self {
            cfg,
            base_url,
            http,
            tokens,
            ensured: RwLock::new(HashSet::new()),
        })
    }

    fn collection_name(&self, org: &str, kind: CollectionKind) -> String {
        let suffix = match kind {
            CollectionKind::Memory => "memory",
            CollectionKind::Recall => "recall",
        };
        format!("{}{org}.{suffix}", self.cfg.collection_prefix)
    }

    fn collection_payload(&self, org: &str, kind: CollectionKind) -> Value {
        let egress = self.cfg.egress_allowed_for_org(org);
        let judge_provider = if egress { "decision" } else { "local_rerank" };
        let router_provider = if egress { "decision" } else { "none" };
        match kind {
            CollectionKind::Memory => json!({
                "trust_domain": org,
                "description": format!("Daimyo memory documents for org {org}"),
                "egress_allowed": egress,
                "source_epoch": SOURCE_EPOCH,
                "field_schema": {
                    "store": {"type": "keyword", "slot": "slot_k1", "filterable": true, "facetable": true},
                    "namespace": {"type": "keyword", "slot": "slot_k2", "filterable": true, "facetable": true},
                    "project": {"type": "keyword", "slot": "slot_k3", "filterable": true, "facetable": true},
                    "owner": {"type": "keyword", "slot": "slot_k4", "filterable": true},
                    "path": {"type": "keyword", "slot": "group_key", "filterable": true},
                    "updated_at": {"type": "timestamptz", "slot": "occurred_at", "filterable": true, "sortable": true}
                },
                "profiles": {
                    "default": {
                        "mode": "hybrid",
                        "target": "passages",
                        "judge_provider": judge_provider,
                        "judge_on_failure": "return_rrf",
                        "judge_max_candidates": 25,
                        "judge_deadline_ms": 4000,
                        "router_provider": router_provider
                    },
                    "fast": {
                        "mode": "hybrid",
                        "target": "passages",
                        "judge_provider": "none"
                    },
                    "lexical": {
                        "mode": "lexical",
                        "target": "passages",
                        "judge_provider": "none"
                    }
                }
            }),
            CollectionKind::Recall => json!({
                "trust_domain": org,
                "description": format!("Daimyo recall transcripts for org {org}"),
                "egress_allowed": egress,
                "source_epoch": SOURCE_EPOCH,
                "field_schema": {
                    "owner": {"type": "keyword", "slot": "slot_k1", "filterable": true, "facetable": true},
                    "agent": {"type": "keyword", "slot": "slot_k2", "filterable": true, "facetable": true},
                    "kind": {"type": "keyword", "slot": "slot_k3", "filterable": true, "facetable": true},
                    "task_id": {"type": "keyword", "slot": "slot_k4", "filterable": true},
                    "conversation": {"type": "keyword", "slot": "group_key", "filterable": true},
                    "turn_seq": {"type": "int64", "slot": "slot_i1", "filterable": true, "sortable": true},
                    "at": {"type": "timestamptz", "slot": "occurred_at", "filterable": true, "sortable": true}
                },
                "profiles": {
                    "default": {
                        "mode": "hybrid",
                        "target": "passages",
                        "judge_provider": judge_provider,
                        "judge_on_failure": "return_rrf",
                        "judge_max_candidates": 25,
                        "judge_deadline_ms": 4000,
                        "router_provider": router_provider
                    },
                    "fast": {
                        "mode": "hybrid",
                        "target": "records",
                        "judge_provider": "none"
                    },
                    "lexical": {
                        "mode": "lexical",
                        "target": "passages",
                        "judge_provider": "none"
                    }
                }
            }),
        }
    }

    async fn apply_auth(
        &self,
        req: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, Problem> {
        match self.tokens.bearer_token().await? {
            Some(token) => Ok(req.bearer_auth(token)),
            None => Ok(req),
        }
    }

    async fn ensure_collection(
        &self,
        org: &str,
        kind: CollectionKind,
        force: bool,
    ) -> Result<String, Problem> {
        let col = self.collection_name(org, kind);
        if !force && self.ensured.read().await.contains(&col) {
            return Ok(col);
        }
        let url = format!("{}/v1/collections/{col}", self.base_url);
        let payload = self.collection_payload(org, kind);
        let req = self.apply_auth(self.http.put(&url).json(&payload)).await?;
        let resp = req
            .send()
            .await
            .map_err(|err| unavailable(format!("Delphi ensure collection {col} failed: {err}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(unavailable(format!(
                "Delphi ensure collection {col} returned {status}: {body}"
            )));
        }
        self.ensured.write().await.insert(col.clone());
        Ok(col)
    }

    async fn put_record(
        &self,
        org: &str,
        kind: CollectionKind,
        payload: &Value,
    ) -> Result<(), Problem> {
        let mut col = self.ensure_collection(org, kind, false).await?;
        for attempt in 0..2 {
            let url = format!("{}/v1/collections/{col}/records/upsert", self.base_url);
            let req = self.apply_auth(self.http.post(&url).json(payload)).await?;
            let resp = req.send().await.map_err(|err| {
                unavailable(format!("Delphi upsert record in {col} failed: {err}"))
            })?;
            if resp.status().is_success() {
                return Ok(());
            }
            if resp.status() == StatusCode::NOT_FOUND && attempt == 0 {
                self.ensured.write().await.remove(&col);
                col = self.ensure_collection(org, kind, true).await?;
                continue;
            }
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(unavailable(format!(
                "Delphi upsert record in {col} returned {status}: {body}"
            )));
        }
        Err(unavailable(format!(
            "Delphi upsert record in {col} failed after re-ensuring collection"
        )))
    }

    async fn delete_record(
        &self,
        org: &str,
        kind: CollectionKind,
        external_id: &str,
        version: &str,
    ) -> Result<(), Problem> {
        let col = self.collection_name(org, kind);
        let url = format!("{}/v1/collections/{col}/records/delete", self.base_url);
        let payload = json!({
            "external_id": external_id,
            "source_epoch": SOURCE_EPOCH,
            "version": version,
        });
        let req = self.apply_auth(self.http.post(&url).json(&payload)).await?;
        let resp = req
            .send()
            .await
            .map_err(|err| unavailable(format!("Delphi delete record in {col} failed: {err}")))?;
        if resp.status().is_success() || resp.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        Err(unavailable(format!(
            "Delphi delete record in {col} returned {status}: {body}"
        )))
    }

    async fn search_collection(
        &self,
        org: &str,
        kind: CollectionKind,
        body: &SearchRequestBody<'_>,
    ) -> Result<DelphiSearchResponse, Problem> {
        let mut col = self.ensure_collection(org, kind, false).await?;
        for attempt in 0..2 {
            let url = format!("{}/v1/collections/{col}/search", self.base_url);
            let req = self.apply_auth(self.http.post(&url).json(body)).await?;
            let resp = req
                .send()
                .await
                .map_err(|err| unavailable(format!("Delphi search in {col} failed: {err}")))?;
            if resp.status().is_success() {
                return resp.json::<DelphiSearchResponse>().await.map_err(|err| {
                    unavailable(format!(
                        "Delphi search in {col} returned invalid JSON: {err}"
                    ))
                });
            }
            if resp.status() == StatusCode::NOT_FOUND && attempt == 0 {
                self.ensured.write().await.remove(&col);
                col = self.ensure_collection(org, kind, true).await?;
                continue;
            }
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(unavailable(format!(
                "Delphi search in {col} returned {status}: {text}"
            )));
        }
        Err(unavailable(format!(
            "Delphi search in {col} failed after re-ensuring collection"
        )))
    }
}

#[async_trait]
impl SearchBackend for DelphiSearchBackend {
    async fn index_memory_doc(&self, doc: MemoryIndexDoc) -> Result<IndexOutcome, Problem> {
        let content_hash = if doc.content_sha256.is_empty() {
            sha256_hex(doc.text.as_bytes())
        } else {
            doc.content_sha256.clone()
        };
        let meta_hash = hash_fields(&[
            &doc.store,
            &doc.namespace,
            &doc.project,
            &doc.owner,
            &doc.path,
        ]);
        let payload = json!({
            "external_id": doc.external_id(),
            "source_epoch": SOURCE_EPOCH,
            "version": doc.version.to_string(),
            "content_hash": content_hash,
            "meta_hash": meta_hash,
            "title": doc.path,
            "text": doc.text,
            "fields": {
                "store": doc.store,
                "namespace": doc.namespace,
                "project": doc.project,
                "owner": doc.owner,
                "path": doc.path,
                "updated_at": doc.updated_at.to_rfc3339(),
            }
        });
        self.put_record(&doc.org, CollectionKind::Memory, &payload)
            .await?;
        Ok(IndexOutcome::Indexed)
    }

    async fn delete_memory_doc(&self, key: MemoryDocKey) -> Result<(), Problem> {
        self.delete_record(
            &key.org,
            CollectionKind::Memory,
            &key.external_id(),
            &key.version.to_string(),
        )
        .await
    }

    async fn search_memory(
        &self,
        req: MemorySearchRequest,
    ) -> Result<MemorySearchOutcome, Problem> {
        let mut clauses = vec![
            FilterNode::eq("store", &req.store),
            FilterNode::eq("namespace", &req.namespace),
        ];
        if !req.path_prefix.is_empty() {
            clauses.push(FilterNode::prefix("path", &req.path_prefix));
        }
        let limit = clamp_search_limit(req.limit);
        let body = SearchRequestBody {
            query: &req.query,
            mode: None,
            profile: Some("default"),
            target: None,
            view: Some("compact"),
            limit: Some(limit),
            r#where: Some(FilterNode::and(clauses)),
        };
        let resp = self
            .search_collection(&req.org, CollectionKind::Memory, &body)
            .await?;
        let matched = matched_from_mode(
            resp.execution.mode.as_deref(),
            resp.execution.degraded.unwrap_or(false),
        );
        let id_prefix = format!("{}/{}/", req.store, req.namespace);
        let mut hits: Vec<SearchHit> = Vec::with_capacity(resp.hits.len().min(limit));
        let mut seen_paths: HashSet<String> = HashSet::new();
        for hit in resp.hits {
            let path = hit
                .field_str("path")
                .map(str::to_owned)
                .or_else(|| hit.title.clone().filter(|t| !t.is_empty()))
                .unwrap_or_else(|| {
                    hit.record_external_id
                        .strip_prefix(&id_prefix)
                        .unwrap_or(&hit.record_external_id)
                        .to_owned()
                });
            if !seen_paths.insert(path.clone()) {
                continue;
            }
            let score = hit.judge_prob.unwrap_or(hit.score);
            let snippet = non_empty(hit.snippet)
                .or_else(|| non_empty(hit.text))
                .unwrap_or_default();
            let version = hit
                .version
                .as_deref()
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(0);
            hits.push(SearchHit {
                path,
                score,
                snippet,
                version,
                matched,
            });
            if hits.len() >= limit {
                break;
            }
        }
        Ok(MemorySearchOutcome { hits })
    }

    async fn index_recall_turns(
        &self,
        org: &str,
        turns: Vec<RecallTurnDoc>,
    ) -> Result<IndexOutcome, Problem> {
        for turn in turns {
            let at_rfc3339 = turn.at.to_rfc3339();
            let turn_seq_str = turn.turn_seq.to_string();
            let content_hash = sha256_hex(turn.text.as_bytes());
            let meta_hash = hash_fields(&[
                &turn.owner,
                &turn.agent,
                &turn.kind,
                &turn.task_id,
                &turn.conversation,
                &turn_seq_str,
                &at_rfc3339,
            ]);
            let title = format!(
                "{} conv:{}#t{}",
                turn.agent, turn.conversation, turn.turn_seq
            );
            let payload = json!({
                "external_id": turn.external_id(),
                "parent_external_id": turn.parent_external_id(),
                "source_epoch": SOURCE_EPOCH,
                "version": "1",
                "content_hash": content_hash,
                "meta_hash": meta_hash,
                "title": title,
                "text": turn.text,
                "fields": {
                    "owner": turn.owner,
                    "agent": turn.agent,
                    "kind": turn.kind,
                    "task_id": turn.task_id,
                    "conversation": turn.conversation,
                    "turn_seq": turn_seq_str,
                    "at": at_rfc3339,
                }
            });
            self.put_record(org, CollectionKind::Recall, &payload)
                .await?;
        }
        Ok(IndexOutcome::Indexed)
    }

    async fn delete_recall_turns(
        &self,
        org: &str,
        external_ids: Vec<String>,
    ) -> Result<(), Problem> {
        for external_id in external_ids {
            self.delete_record(org, CollectionKind::Recall, &external_id, "2")
                .await?;
        }
        Ok(())
    }

    async fn search_recall(
        &self,
        req: RecallSearchRequest,
    ) -> Result<RecallSearchOutcome, Problem> {
        if req.agents.as_ref().is_some_and(Vec::is_empty) {
            return Ok(RecallSearchOutcome { hits: Vec::new() });
        }
        if req.allowed_task_ids.as_ref().is_some_and(Vec::is_empty) {
            return Ok(RecallSearchOutcome { hits: Vec::new() });
        }
        let mut clauses = vec![FilterNode::eq("owner", &req.owner)];
        if let Some(agents) = &req.agents {
            clauses.push(FilterNode::r#in("agent", agents.clone()));
        }
        if let Some(kind) = &req.kind {
            clauses.push(FilterNode::eq("kind", kind));
        }
        if let Some(conversation) = &req.conversation {
            clauses.push(FilterNode::eq("conversation", conversation));
        }
        if let Some(task_ids) = &req.allowed_task_ids {
            clauses.push(FilterNode::r#in("task_id", task_ids.clone()));
        }
        if let Some(since) = req.since {
            clauses.push(FilterNode::gte_time("at", since));
        }
        if let Some(until) = req.until {
            clauses.push(FilterNode::lte_time("at", until));
        }
        let limit = clamp_search_limit(req.limit);
        let body = SearchRequestBody {
            query: &req.query,
            mode: None,
            profile: Some("default"),
            target: None,
            view: Some("compact"),
            limit: Some(limit),
            r#where: Some(FilterNode::and(clauses)),
        };
        let resp = self
            .search_collection(&req.org, CollectionKind::Recall, &body)
            .await?;
        let mut hits: Vec<RecallHit> = Vec::with_capacity(resp.hits.len().min(limit));
        for hit in resp.hits.into_iter().take(limit) {
            let (parsed_task, parsed_turn) = parse_turn_external_id(&hit.record_external_id);
            let task = hit
                .field_str("task_id")
                .map(str::to_owned)
                .or(parsed_task)
                .unwrap_or_else(|| hit.record_external_id.clone());
            let turn = hit.field_i32("turn_seq").or(parsed_turn);
            let conversation = hit
                .field_str("conversation")
                .map(str::to_owned)
                .unwrap_or_else(|| task.clone());
            let agent = hit.field_str("agent").unwrap_or_default().to_owned();
            let kind = hit.field_str("kind").map(str::to_owned).unwrap_or_else(|| {
                if conversation == task {
                    "task".to_owned()
                } else {
                    "session".to_owned()
                }
            });
            let at = hit
                .field_str("at")
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc))
                .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
            let reference = format_ref(&conversation, turn);
            let score = hit.judge_prob.unwrap_or(hit.score);
            let text = non_empty(hit.text)
                .or_else(|| non_empty(hit.snippet))
                .unwrap_or_default();
            hits.push(RecallHit {
                at,
                agent,
                kind,
                conversation,
                task,
                turn,
                reference,
                score,
                text,
            });
        }
        Ok(RecallSearchOutcome { hits })
    }

    async fn score_recall_tasks(
        &self,
        req: RecallTaskScoreRequest,
    ) -> Result<Vec<(String, f64)>, Problem> {
        if req.agents.as_ref().is_some_and(Vec::is_empty) {
            return Ok(Vec::new());
        }
        let mut clauses = vec![FilterNode::eq("owner", &req.owner)];
        if let Some(agents) = &req.agents {
            clauses.push(FilterNode::r#in("agent", agents.clone()));
        }
        if let Some(since) = req.since {
            clauses.push(FilterNode::gte_time("at", since));
        }
        if let Some(until) = req.until {
            clauses.push(FilterNode::lte_time("at", until));
        }
        let body = SearchRequestBody {
            query: &req.query,
            mode: Some("semantic"),
            profile: Some("fast"),
            target: None,
            view: Some("ids_only"),
            limit: Some(clamp_search_limit(req.limit)),
            r#where: Some(FilterNode::and(clauses)),
        };
        let resp = self
            .search_collection(&req.org, CollectionKind::Recall, &body)
            .await?;
        let mut best: HashMap<String, f64> = HashMap::new();
        for hit in resp.hits {
            if !hit.score.is_finite() {
                continue;
            }
            let (parsed_task, _) = parse_turn_external_id(&hit.record_external_id);
            let task_id = hit
                .field_str("task_id")
                .map(str::to_owned)
                .or(parsed_task)
                .unwrap_or(hit.record_external_id);
            if task_id.is_empty() {
                continue;
            }
            best.entry(task_id)
                .and_modify(|existing| {
                    if hit.score > *existing {
                        *existing = hit.score;
                    }
                })
                .or_insert(hit.score);
        }
        let mut pairs: Vec<(String, f64)> = best.into_iter().collect();
        pairs.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(pairs)
    }

    async fn delete_org_collections(&self, org: &str) {
        for kind in [CollectionKind::Memory, CollectionKind::Recall] {
            let col = self.collection_name(org, kind);
            self.ensured.write().await.remove(&col);
            let url = format!("{}/v1/collections/{col}", self.base_url);
            let req = match self.apply_auth(self.http.delete(&url)).await {
                Ok(req) => req,
                Err(err) => {
                    warn!(org, collection = %col, error = ?err.detail, "failed to authenticate Delphi collection delete");
                    continue;
                }
            };
            match req.send().await {
                Ok(resp)
                    if resp.status().is_success() || resp.status() == StatusCode::NOT_FOUND => {}
                Ok(resp) => {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    warn!(org, collection = %col, %status, body, "best-effort Delphi collection delete failed");
                }
                Err(err) => {
                    warn!(org, collection = %col, error = %err, "best-effort Delphi collection delete failed");
                }
            }
        }
    }

    fn backend_name(&self) -> &'static str {
        "delphi"
    }
}

#[derive(Serialize)]
struct SearchRequestBody<'a> {
    query: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    profile: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    view: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    r#where: Option<FilterNode>,
}

#[derive(Serialize)]
struct FilterNode {
    #[serde(skip_serializing_if = "Option::is_none")]
    and: Option<Vec<FilterNode>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    field: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    op: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    string_value: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    strings: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    time_value: Option<String>,
}

impl FilterNode {
    fn and(nodes: Vec<FilterNode>) -> Self {
        Self {
            and: Some(nodes),
            field: None,
            op: None,
            string_value: None,
            strings: None,
            time_value: None,
        }
    }

    fn eq(field: &str, value: &str) -> Self {
        Self {
            and: None,
            field: Some(field.to_owned()),
            op: Some("eq"),
            string_value: Some(value.to_owned()),
            strings: None,
            time_value: None,
        }
    }

    fn prefix(field: &str, value: &str) -> Self {
        Self {
            and: None,
            field: Some(field.to_owned()),
            op: Some("prefix"),
            string_value: Some(value.to_owned()),
            strings: None,
            time_value: None,
        }
    }

    fn r#in(field: &str, values: Vec<String>) -> Self {
        Self {
            and: None,
            field: Some(field.to_owned()),
            op: Some("in"),
            string_value: None,
            strings: Some(values),
            time_value: None,
        }
    }

    fn gte_time(field: &str, dt: DateTime<Utc>) -> Self {
        Self {
            and: None,
            field: Some(field.to_owned()),
            op: Some("gte"),
            string_value: None,
            strings: None,
            time_value: Some(dt.to_rfc3339()),
        }
    }

    fn lte_time(field: &str, dt: DateTime<Utc>) -> Self {
        Self {
            and: None,
            field: Some(field.to_owned()),
            op: Some("lte"),
            string_value: None,
            strings: None,
            time_value: Some(dt.to_rfc3339()),
        }
    }
}

#[derive(Deserialize)]
struct DelphiSearchResponse {
    #[serde(default)]
    hits: Vec<DelphiSearchHit>,
    #[serde(default)]
    execution: DelphiExecution,
}

#[derive(Default, Deserialize)]
struct DelphiExecution {
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    degraded: Option<bool>,
}

#[derive(Deserialize)]
struct DelphiSearchHit {
    record_external_id: String,
    #[serde(default)]
    version: Option<String>,
    #[serde(default)]
    score: f64,
    #[serde(default)]
    judge_prob: Option<f64>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    snippet: Option<String>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    fields: Option<Value>,
}

impl DelphiSearchHit {
    fn field_str(&self, key: &str) -> Option<&str> {
        self.fields.as_ref()?.get(key)?.as_str()
    }

    fn field_i32(&self, key: &str) -> Option<i32> {
        let val = self.fields.as_ref()?.get(key)?;
        if let Some(n) = val.as_i64() {
            return i32::try_from(n).ok();
        }
        val.as_str()?.parse::<i32>().ok()
    }
}

/// Parses `"turn:<task_id>:<turn_seq>"` or `"task:<task_id>"` into `(task_id, turn_seq)`.
fn parse_turn_external_id(external_id: &str) -> (Option<String>, Option<i32>) {
    if let Some(rest) = external_id.strip_prefix("turn:") {
        if let Some((task_id, seq_str)) = rest.rsplit_once(':')
            && let Ok(seq) = seq_str.parse::<i32>()
        {
            return (Some(task_id.to_owned()), Some(seq));
        }
        if !rest.is_empty() {
            return (Some(rest.to_owned()), None);
        }
    } else if let Some(task_id) = external_id.strip_prefix("task:")
        && !task_id.is_empty()
    {
        return (Some(task_id.to_owned()), None);
    }
    (None, None)
}

fn clamp_search_limit(limit: usize) -> usize {
    limit.clamp(MIN_SEARCH_LIMIT, MAX_SEARCH_LIMIT)
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|s| !s.is_empty())
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn hash_fields(fields: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for field in fields {
        hasher.update((field.len() as u64).to_le_bytes());
        hasher.update(field.as_bytes());
    }
    hex::encode(hasher.finalize())
}

fn unavailable(detail: String) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(detail)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::extract::{Path, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::{post, put};
    use axum::{Json, Router};

    use super::*;
    use crate::memory::Matched;

    #[derive(Clone, Debug)]
    struct RecordedRequest {
        method: String,
        path: String,
        auth: Option<String>,
        body: Value,
    }

    #[derive(Default)]
    struct MockState {
        requests: Mutex<Vec<RecordedRequest>>,
        collections: Mutex<HashMap<String, Value>>,
        search_response: Mutex<Option<Value>>,
        fail_first_search_404: Mutex<bool>,
    }

    fn auth_header(headers: &HeaderMap) -> Option<String> {
        headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    }

    async fn put_collection(
        State(state): State<Arc<MockState>>,
        Path(col): Path<String>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> StatusCode {
        state.requests.lock().unwrap().push(RecordedRequest {
            method: "PUT".to_owned(),
            path: format!("/v1/collections/{col}"),
            auth: auth_header(&headers),
            body: body.clone(),
        });
        state.collections.lock().unwrap().insert(col, body);
        StatusCode::OK
    }

    async fn delete_collection(
        State(state): State<Arc<MockState>>,
        Path(col): Path<String>,
        headers: HeaderMap,
    ) -> StatusCode {
        state.requests.lock().unwrap().push(RecordedRequest {
            method: "DELETE".to_owned(),
            path: format!("/v1/collections/{col}"),
            auth: auth_header(&headers),
            body: Value::Null,
        });
        state.collections.lock().unwrap().remove(&col);
        StatusCode::NO_CONTENT
    }

    async fn upsert_record_handler(
        State(state): State<Arc<MockState>>,
        Path(col): Path<String>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> StatusCode {
        state.requests.lock().unwrap().push(RecordedRequest {
            method: "POST".to_owned(),
            path: format!("/v1/collections/{col}/records/upsert"),
            auth: auth_header(&headers),
            body,
        });
        StatusCode::OK
    }

    async fn delete_record_handler(
        State(state): State<Arc<MockState>>,
        Path(col): Path<String>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> StatusCode {
        state.requests.lock().unwrap().push(RecordedRequest {
            method: "POST".to_owned(),
            path: format!("/v1/collections/{col}/records/delete"),
            auth: auth_header(&headers),
            body,
        });
        StatusCode::OK
    }

    async fn search_handler(
        State(state): State<Arc<MockState>>,
        Path(col): Path<String>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        if let Some(limit) = body.get("limit").and_then(Value::as_u64)
            && !(1..=100).contains(&limit)
        {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({"error": format!("limit {limit} outside 1..=100")})),
            );
        }
        state.requests.lock().unwrap().push(RecordedRequest {
            method: "POST".to_owned(),
            path: format!("/v1/collections/{col}/search"),
            auth: auth_header(&headers),
            body,
        });
        let mut fail_once = state.fail_first_search_404.lock().unwrap();
        if *fail_once {
            *fail_once = false;
            return (StatusCode::NOT_FOUND, Json(json!({"error": "missing"})));
        }
        let resp = state
            .search_response
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| json!({"hits": [], "execution": {"mode": "hybrid"}}));
        (StatusCode::OK, Json(resp))
    }

    async fn spawn_mock() -> (String, Arc<MockState>) {
        let state = Arc::new(MockState::default());
        let app = Router::new()
            .route(
                "/v1/collections/{col}",
                put(put_collection).delete(delete_collection),
            )
            .route(
                "/v1/collections/{col}/records/upsert",
                post(upsert_record_handler),
            )
            .route(
                "/v1/collections/{col}/records/delete",
                post(delete_record_handler),
            )
            .route("/v1/collections/{col}/search", post(search_handler))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), state)
    }

    #[tokio::test]
    async fn provisions_collections_lazily_with_per_org_egress_and_projected_token() {
        let (url, state) = spawn_mock().await;
        let token_path = std::env::temp_dir().join(format!(
            "daimyo-delphi-token-{}.jwt",
            ulid::Ulid::generate()
        ));
        std::fs::write(&token_path, "  jwt-projected-abc  \n").unwrap();

        let backend = DelphiSearchBackend::new(DelphiConfig {
            url,
            token_file: Some(token_path.clone()),
            token: None,
            egress_allowed: false,
            egress_orgs: vec!["personal".to_owned()],
            collection_prefix: "daimyo.".to_owned(),
            timeout: Duration::from_secs(5),
        })
        .expect("backend builds");

        let now = DateTime::parse_from_rfc3339("2026-12-01T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        // Index in `personal` (egress allowed via allowlist) and `seven30` (egress disallowed).
        for org in ["personal", "seven30"] {
            backend
                .index_memory_doc(MemoryIndexDoc {
                    org: org.to_owned(),
                    store: "notes".to_owned(),
                    namespace: String::new(),
                    project: "core".to_owned(),
                    owner: String::new(),
                    path: "ops/runbook.md".to_owned(),
                    version: 3,
                    content_sha256: "abc123".to_owned(),
                    text: "restart service carefully".to_owned(),
                    updated_at: now,
                })
                .await
                .expect("memory index succeeds");
        }

        // Second index in `personal` must reuse the cached collection (no second PUT /v1/collections).
        backend
            .index_memory_doc(MemoryIndexDoc {
                org: "personal".to_owned(),
                store: "notes".to_owned(),
                namespace: String::new(),
                project: "core".to_owned(),
                owner: String::new(),
                path: "ops/second.md".to_owned(),
                version: 1,
                content_sha256: "def456".to_owned(),
                text: "second note".to_owned(),
                updated_at: now,
            })
            .await
            .expect("second memory index succeeds");

        let collections = state.collections.lock().unwrap().clone();
        let personal = &collections["daimyo.personal.memory"];
        assert_eq!(personal["trust_domain"], "personal");
        assert_eq!(personal["egress_allowed"], true);
        assert_eq!(personal["source_epoch"], "daimyo-v1");
        assert_eq!(
            personal["profiles"]["default"]["judge_provider"],
            "decision"
        );
        assert_eq!(
            personal["profiles"]["default"]["router_provider"],
            "decision"
        );
        assert_eq!(personal["field_schema"]["path"]["slot"], "group_key");

        let seven30 = &collections["daimyo.seven30.memory"];
        assert_eq!(seven30["trust_domain"], "seven30");
        assert_eq!(seven30["egress_allowed"], false);
        assert_eq!(
            seven30["profiles"]["default"]["judge_provider"],
            "local_rerank"
        );
        assert_eq!(seven30["profiles"]["default"]["router_provider"], "none");

        let reqs = state.requests.lock().unwrap().clone();
        let ensure_personal_count = reqs
            .iter()
            .filter(|r| r.method == "PUT" && r.path == "/v1/collections/daimyo.personal.memory")
            .count();
        assert_eq!(
            ensure_personal_count, 1,
            "collection provisioning is cached"
        );
        assert!(
            reqs.iter()
                .all(|r| r.auth.as_deref() == Some("Bearer jwt-projected-abc")),
            "every request carries the trimmed projected token"
        );

        let record_req = reqs
            .iter()
            .find(|r| {
                r.method == "POST"
                    && r.path == "/v1/collections/daimyo.personal.memory/records/upsert"
            })
            .expect("record upsert POST recorded");
        assert_eq!(record_req.body["external_id"], "notes//ops/runbook.md");
        assert_eq!(record_req.body["version"], "3");
        assert_eq!(record_req.body["content_hash"], "abc123");
        assert_eq!(record_req.body["title"], "ops/runbook.md");
        assert_eq!(record_req.body["fields"]["project"], "core");

        // Delete memory doc.
        backend
            .delete_memory_doc(MemoryDocKey {
                org: "personal".to_owned(),
                store: "notes".to_owned(),
                namespace: String::new(),
                path: "ops/runbook.md".to_owned(),
                version: 4,
            })
            .await
            .expect("delete memory doc");
        let del_req = state
            .requests
            .lock()
            .unwrap()
            .iter()
            .find(|r| {
                r.method == "POST"
                    && r.path == "/v1/collections/daimyo.personal.memory/records/delete"
            })
            .cloned()
            .expect("delete record POST sent");
        assert_eq!(del_req.body["external_id"], "notes//ops/runbook.md");
        assert_eq!(del_req.body["source_epoch"], "daimyo-v1");
        assert_eq!(del_req.body["version"], "4");

        // Delete org collections cleans both memory and recall.
        backend.delete_org_collections("personal").await;
        let reqs = state.requests.lock().unwrap().clone();
        assert!(
            reqs.iter()
                .any(|r| r.method == "DELETE" && r.path == "/v1/collections/daimyo.personal.memory")
        );
        assert!(
            reqs.iter()
                .any(|r| r.method == "DELETE" && r.path == "/v1/collections/daimyo.personal.recall")
        );

        let _ = std::fs::remove_file(&token_path);
    }

    #[tokio::test]
    async fn memory_search_sends_compact_view_exact_filters_and_maps_hits_with_404_retry() {
        let (url, state) = spawn_mock().await;
        *state.fail_first_search_404.lock().unwrap() = true;
        *state.search_response.lock().unwrap() = Some(json!({
            "hits": [
                {
                    "record_external_id": "notes/users/ada/ops/deploy.md",
                    "version": "7",
                    "score": 0.032,
                    "judge_prob": 0.94,
                    "title": "ops/deploy.md",
                    "snippet": "blue-green rollout",
                    "fields": {"path": "ops/deploy.md"}
                },
                {
                    "record_external_id": "notes/users/ada/ops/deploy.md",
                    "version": "7",
                    "score": 0.021,
                    "judge_prob": 0.61,
                    "title": "ops/deploy.md",
                    "snippet": "second passage of same doc",
                    "fields": {"path": "ops/deploy.md"}
                },
                {
                    "record_external_id": "notes/users/ada/ops/rollback.md",
                    "version": "2",
                    "score": 0.015,
                    "text": "rollback steps",
                    "fields": {"path": "ops/rollback.md"}
                }
            ],
            "execution": {
                "search_id": "s-1",
                "outcome": "ok",
                "mode": "hybrid",
                "degraded": false,
                "judged_count": 3,
                "resolved_profile": "default"
            }
        }));

        let backend = DelphiSearchBackend::new(DelphiConfig {
            url,
            token: Some("static-dev-token".to_owned()),
            ..DelphiConfig::default()
        })
        .unwrap();

        let outcome = backend
            .search_memory(MemorySearchRequest {
                org: "seven30".to_owned(),
                store: "notes".to_owned(),
                namespace: "users/ada".to_owned(),
                path_prefix: "ops/".to_owned(),
                query: "how to deploy".to_owned(),
                limit: 150,
            })
            .await
            .expect("memory search succeeds after 404 re-ensure");

        assert_eq!(
            outcome.hits.len(),
            2,
            "duplicate passages of one doc collapse"
        );
        assert_eq!(outcome.hits[0].path, "ops/deploy.md");
        assert_eq!(outcome.hits[0].score, 0.94);
        assert_eq!(outcome.hits[0].snippet, "blue-green rollout");
        assert_eq!(outcome.hits[0].version, 7);
        assert_eq!(outcome.hits[0].matched, Matched::Both);
        assert_eq!(outcome.hits[1].path, "ops/rollback.md");
        assert_eq!(outcome.hits[1].score, 0.015);
        assert_eq!(outcome.hits[1].snippet, "rollback steps");

        let reqs = state.requests.lock().unwrap().clone();
        let ensure_count = reqs
            .iter()
            .filter(|r| r.method == "PUT" && r.path == "/v1/collections/daimyo.seven30.memory")
            .count();
        assert_eq!(
            ensure_count, 2,
            "404 triggered automatic collection re-ensure"
        );

        let search_req = reqs
            .iter()
            .rfind(|r| {
                r.method == "POST" && r.path == "/v1/collections/daimyo.seven30.memory/search"
            })
            .expect("search POST recorded");
        assert_eq!(search_req.auth.as_deref(), Some("Bearer static-dev-token"));
        assert_eq!(search_req.body["view"], "compact");
        assert_eq!(search_req.body["profile"], "default");
        assert_eq!(search_req.body["limit"], 100);
        assert_eq!(search_req.body["query"], "how to deploy");
        assert_eq!(
            search_req.body["where"],
            json!({
                "and": [
                    {"field": "store", "op": "eq", "string_value": "notes"},
                    {"field": "namespace", "op": "eq", "string_value": "users/ada"},
                    {"field": "path", "op": "prefix", "string_value": "ops/"}
                ]
            })
        );
    }

    #[tokio::test]
    async fn recall_index_delete_search_and_fast_task_scoring() {
        let (url, state) = spawn_mock().await;
        let backend = DelphiSearchBackend::new(DelphiConfig {
            url,
            token: Some("tok".to_owned()),
            ..DelphiConfig::default()
        })
        .unwrap();

        let t1_at = DateTime::parse_from_rfc3339("2026-12-01T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let since = DateTime::parse_from_rfc3339("2026-11-30T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let until = DateTime::parse_from_rfc3339("2026-12-05T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        backend
            .index_recall_turns(
                "personal",
                vec![RecallTurnDoc {
                    org: "personal".to_owned(),
                    owner: "user:ada".to_owned(),
                    agent: "keeper".to_owned(),
                    kind: "session".to_owned(),
                    task_id: "01JTASK1".to_owned(),
                    conversation: "01JSESS1".to_owned(),
                    turn_seq: 3,
                    at: t1_at,
                    text: "user: fix 413 error\n\nassistant: raised body limit".to_owned(),
                }],
            )
            .await
            .expect("index recall turn");

        let collections = state.collections.lock().unwrap().clone();
        let recall_col = &collections["daimyo.personal.recall"];
        assert_eq!(
            recall_col["field_schema"]["conversation"]["slot"],
            "group_key"
        );
        assert_eq!(recall_col["field_schema"]["turn_seq"]["type"], "int64");
        assert_eq!(recall_col["profiles"]["fast"]["target"], "records");
        assert_eq!(recall_col["profiles"]["fast"]["judge_provider"], "none");

        let upsert_req = state
            .requests
            .lock()
            .unwrap()
            .iter()
            .find(|r| {
                r.method == "POST"
                    && r.path == "/v1/collections/daimyo.personal.recall/records/upsert"
            })
            .cloned()
            .expect("recall upsert POST");
        assert_eq!(upsert_req.body["external_id"], "turn:01JTASK1:3");
        assert_eq!(upsert_req.body["parent_external_id"], "task:01JTASK1");
        assert_eq!(upsert_req.body["fields"]["turn_seq"], "3");
        assert_eq!(upsert_req.body["fields"]["owner"], "user:ada");

        // Recall search with circle agents + since/until.
        *state.search_response.lock().unwrap() = Some(json!({
            "hits": [
                {
                    "record_external_id": "turn:01JTASK1:3",
                    "version": "1",
                    "score": 0.04,
                    "judge_prob": 0.89,
                    "text": "user: fix 413 error\n\nassistant: raised body limit",
                    "snippet": "raised body limit",
                    "fields": {
                        "owner": "user:ada",
                        "agent": "keeper",
                        "kind": "session",
                        "task_id": "01JTASK1",
                        "conversation": "01JSESS1",
                        "turn_seq": "3",
                        "at": "2026-12-01T10:00:00+00:00"
                    }
                }
            ],
            "execution": {"mode": "hybrid", "degraded": false}
        }));

        let recall_out = backend
            .search_recall(RecallSearchRequest {
                org: "personal".to_owned(),
                owner: "user:ada".to_owned(),
                agents: Some(vec!["keeper".to_owned(), "scout".to_owned()]),
                kind: None,
                conversation: None,
                tool: None,
                allowed_task_ids: None,
                since: Some(since),
                until: Some(until),
                query: "payload limit 413".to_owned(),
                limit: 0,
            })
            .await
            .expect("recall search");

        assert_eq!(recall_out.hits.len(), 1);
        assert_eq!(recall_out.hits[0].reference, "conv:01JSESS1#t3");
        assert_eq!(recall_out.hits[0].turn, Some(3));
        assert_eq!(recall_out.hits[0].agent, "keeper");
        assert_eq!(recall_out.hits[0].score, 0.89);
        assert_eq!(
            recall_out.hits[0].text,
            "user: fix 413 error\n\nassistant: raised body limit"
        );

        let recall_req = state
            .requests
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("recall search POST");
        assert_eq!(recall_req.body["view"], "compact");
        assert_eq!(recall_req.body["profile"], "default");
        assert_eq!(recall_req.body["limit"], 1);
        assert_eq!(
            recall_req.body["where"],
            json!({
                "and": [
                    {"field": "owner", "op": "eq", "string_value": "user:ada"},
                    {"field": "agent", "op": "in", "strings": ["keeper", "scout"]},
                    {"field": "at", "op": "gte", "time_value": since.to_rfc3339()},
                    {"field": "at", "op": "lte", "time_value": until.to_rfc3339()}
                ]
            })
        );

        // Fast semantic scoring for recall_query collapses max score per task_id.
        *state.search_response.lock().unwrap() = Some(json!({
            "hits": [
                {"record_external_id": "turn:t1:1", "score": 0.42},
                {"record_external_id": "turn:t1:2", "score": 0.91},
                {"record_external_id": "turn:t2:1", "score": 0.65}
            ],
            "execution": {"mode": "semantic"}
        }));

        let scores = backend
            .score_recall_tasks(RecallTaskScoreRequest {
                org: "personal".to_owned(),
                owner: "user:ada".to_owned(),
                agents: Some(vec!["keeper".to_owned()]),
                since: None,
                until: None,
                query: "413 body limit".to_owned(),
                limit: 200,
            })
            .await
            .expect("score_recall_tasks");

        assert_eq!(
            scores,
            vec![("t1".to_owned(), 0.91), ("t2".to_owned(), 0.65)]
        );
        let score_req = state
            .requests
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("score POST");
        assert_eq!(score_req.body["view"], "ids_only");
        assert_eq!(score_req.body["profile"], "fast");
        assert_eq!(score_req.body["mode"], "semantic");
        assert_eq!(score_req.body["limit"], 100);

        // Delete recall turns.
        backend
            .delete_recall_turns("personal", vec!["turn:01JTASK1:3".to_owned()])
            .await
            .expect("delete recall turn");
        let del_req = state
            .requests
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("recall delete POST");
        assert_eq!(del_req.method, "POST");
        assert_eq!(
            del_req.path,
            "/v1/collections/daimyo.personal.recall/records/delete"
        );
        assert_eq!(del_req.body["external_id"], "turn:01JTASK1:3");
        assert_eq!(del_req.body["source_epoch"], "daimyo-v1");
    }
}
