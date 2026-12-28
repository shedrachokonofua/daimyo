//! In-process resilient OpenAI-compatible [`ModelProvider`] for `daimyo-molecule`
//! (WS-3 & WS-7a).
//!
//! Replaces the legacy per-turn loopback `TemperatureProxy` TCP server with
//! direct HTTP streaming, adding:
//!
//! - Distinct `User-Agent: daimyo-molecule/<version>` for LiteLLM spend attribution.
//! - Runner-wide scoped [`ModelCooldowns`]: shared Moira tier exhaustion
//!   (`moira/*` `tier_exhausted`) cools across orgs on `(upstream, alias)`, while
//!   org/key/unknown-scoped refusals stay strictly local to `(upstream, alias, scope_hash)`.
//! - Concurrency-429 (`max_parallel_requests` / `slots in use` / structured
//!   `concurrency`) retries on the **same** model with deadline-bounded jittered
//!   exponential backoff honoring `Retry-After` — **without** cooling the tier,
//!   burning fallbacks, or maintaining per-model concurrency semaphores/AIMD.
//! - Pre-first-delta 1× retry then failover on 5xx / 529 / transport errors /
//!   empty `content_filter`.
//! - Fallback context-window re-resolution via [`ModelLimitsCache`].
//! - Accurate `served_model` and `was_fallback` recording on tracing spans,
//!   metrics, and terminal turn metadata.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures::{StreamExt, stream};
use molecule_host::bindings::molecule::model::chat::{DeltaKind as ModelDeltaKind, ErrorKind};
use molecule_host::hooks::{
    ChatRequest, Completion, ContentBlock, Message, ModelCompletionStream, ModelDelta,
    ModelFailure, ModelProvider, Role, ToolCall, ToolChoice, ToolSpec, Usage,
};
use rand::RngExt;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::metrics::RunnerMetrics;
use crate::model_limits::ModelLimitsCache;

/// Distinct HTTP `User-Agent` sent on outbound model requests for clean
/// attribution in `LiteLLM_SpendLogs`.
pub const MODEL_USER_AGENT: &str = concat!("daimyo-molecule/", env!("CARGO_PKG_VERSION"));

const CONNECT_TIMEOUT: Duration = Duration::from_secs(60);
const READ_TIMEOUT: Duration = Duration::from_secs(300);

/// Maximum runner-wide cooldown recorded for a quota-exhausted tier (15 min).
const MAX_COOLDOWN: Duration = Duration::from_secs(15 * 60);
/// Minimum cooldown recorded when a quota refusal gives a tiny/zero reset.
const MIN_COOLDOWN: Duration = Duration::from_secs(1);
/// Default cooldown when a quota 429 carries neither `earliest_reset` nor `Retry-After`.
const DEFAULT_QUOTA_COOLDOWN: Duration = Duration::from_secs(60);
/// Short cooldown for persistent 5xx / transport errors after same-model retry.
const SERVER_ERROR_COOLDOWN: Duration = Duration::from_secs(15);
/// Scoped cooldown for 401/403 authentication/authorization failures.
const AUTH_ERROR_COOLDOWN: Duration = Duration::from_secs(300);
/// Maximum length (in Unicode scalar values) accepted by OpenAI-compatible
/// `prompt_cache_key` fields before hashing to a 64-hex-char SHA-256 digest.
const MAX_CACHE_KEY_CHARS: usize = 64;

/// Builds the shared outbound HTTP client for model calls with a distinct
/// `daimyo-molecule/<version>` `User-Agent`.
pub fn build_model_client() -> anyhow::Result<molecule_reqwest::Client> {
    Ok(molecule_reqwest::Client::builder()
        .use_rustls_tls()
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(READ_TIMEOUT)
        .user_agent(MODEL_USER_AGENT)
        .build()?)
}

/// Builds the outbound HTTP client for gateway model grants: no redirects and
/// no automatic transport retries, so one logical call sends at most one request.
pub fn build_gateway_model_client() -> anyhow::Result<molecule_reqwest::Client> {
    Ok(molecule_reqwest::Client::builder()
        .use_rustls_tls()
        .redirect(molecule_reqwest::redirect::Policy::none())
        .retry(molecule_reqwest::retry::never())
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(READ_TIMEOUT)
        .user_agent(MODEL_USER_AGENT)
        .build()?)
}

/// Computes a stable, non-secret hash of `(org, api_key)` used to scope
/// tenant/key-bound cooldowns so one org's exhausted key never blocks another.
pub fn scope_hash(org: &str, api_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(org.as_bytes());
    hasher.update(b":");
    hasher.update(api_key.as_bytes());
    let digest = hasher.finalize();
    hex::encode(&digest[..16])
}

/// Key for an entry in [`ModelCooldowns`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum CooldownKey {
    /// Shared Moira tier exhaustion (`moira/*` `tier_exhausted`): applies across orgs.
    SharedTier {
        /// Normalized upstream base URL.
        upstream: String,
        /// Model alias (e.g. `moira/strong`).
        alias: String,
    },
    /// Org-, key-, or unknown-scoped refusal: applies only to matching callers.
    Scoped {
        /// Normalized upstream base URL.
        upstream: String,
        /// Model alias.
        alias: String,
        /// Hash of `(org, api_key)`.
        scope_hash: String,
    },
}

/// Process-wide scoped model cooldown registry shared across all runs on a runner.
#[derive(Default)]
pub struct ModelCooldowns {
    entries: Mutex<HashMap<CooldownKey, Instant>>,
}

impl ModelCooldowns {
    /// Creates an empty cooldown registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a shared-tier cooldown for `(upstream, alias)`.
    pub fn cool_shared(&self, upstream: &str, alias: &str, duration: Duration) {
        self.insert(
            CooldownKey::SharedTier {
                upstream: normalize_base(upstream),
                alias: alias.to_owned(),
            },
            duration,
        );
    }

    /// Records an org/key-scoped cooldown for `(upstream, alias, scope)`.
    pub fn cool_scoped(&self, upstream: &str, alias: &str, scope: &str, duration: Duration) {
        self.insert(
            CooldownKey::Scoped {
                upstream: normalize_base(upstream),
                alias: alias.to_owned(),
                scope_hash: scope.to_owned(),
            },
            duration,
        );
    }

    fn insert(&self, key: CooldownKey, duration: Duration) {
        let clamped = duration.clamp(MIN_COOLDOWN, MAX_COOLDOWN);
        let until = Instant::now() + clamped;
        let mut guard = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.entry(key).or_insert(until);
        if until > *entry {
            *entry = until;
        }
    }

    /// Active cooldown deadline for `(upstream, scope, alias)`, if either a
    /// shared-tier or caller-scoped cooldown is still in effect.
    pub fn active_until(&self, upstream: &str, scope: &str, alias: &str) -> Option<Instant> {
        let now = Instant::now();
        let base = normalize_base(upstream);
        let guard = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let shared = guard
            .get(&CooldownKey::SharedTier {
                upstream: base.clone(),
                alias: alias.to_owned(),
            })
            .copied()
            .filter(|until| *until > now);
        let scoped = guard
            .get(&CooldownKey::Scoped {
                upstream: base,
                alias: alias.to_owned(),
                scope_hash: scope.to_owned(),
            })
            .copied()
            .filter(|until| *until > now);
        match (shared, scoped) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        }
    }

    /// Orders `primary` and `fallbacks` with uncooled candidates first (in
    /// declared priority order), followed by cooled candidates sorted by
    /// earliest expiry so all-cooled requests still attempt the soonest-resetting
    /// candidate rather than immediately failing.
    pub fn ordered_candidates(
        &self,
        upstream: &str,
        scope: &str,
        primary: &str,
        fallbacks: &[String],
    ) -> Vec<String> {
        let mut chain = Vec::with_capacity(1 + fallbacks.len());
        chain.push(primary.to_owned());
        for alias in fallbacks {
            if !chain.iter().any(|existing| existing == alias) {
                chain.push(alias.clone());
            }
        }
        let now = Instant::now();
        let base = normalize_base(upstream);
        let mut guard = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Opportunistically prune expired entries.
        guard.retain(|_, until| *until > now);
        let mut active = Vec::new();
        let mut benched: Vec<(Instant, String)> = Vec::new();
        for alias in chain {
            let shared = guard
                .get(&CooldownKey::SharedTier {
                    upstream: base.clone(),
                    alias: alias.clone(),
                })
                .copied();
            let scoped = guard
                .get(&CooldownKey::Scoped {
                    upstream: base.clone(),
                    alias: alias.clone(),
                    scope_hash: scope.to_owned(),
                })
                .copied();
            let until = match (shared, scoped) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (Some(a), None) | (None, Some(a)) => Some(a),
                (None, None) => None,
            };
            match until {
                Some(until) if until > now => benched.push((until, alias)),
                _ => active.push(alias),
            }
        }
        benched.sort_by_key(|(until, _)| *until);
        active.extend(benched.into_iter().map(|(_, alias)| alias));
        active
    }
}

/// Actual model attribution recorded for a completed model call / turn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServedModelInfo {
    /// Model alias requested by the agent/operation.
    pub requested: String,
    /// Model alias actually dispatched and served.
    pub served: String,
    /// Whether `served` was a fallback alias rather than `requested`.
    pub was_fallback: bool,
}

/// Thread-safe handle capturing the most recent [`ServedModelInfo`] on a turn.
#[derive(Clone, Default)]
pub struct ServedModelTracker {
    latest: Arc<Mutex<Option<ServedModelInfo>>>,
}

impl ServedModelTracker {
    /// Creates an empty tracker.
    pub fn new() -> Self {
        Self::default()
    }

    /// Records the latest served model attribution.
    pub fn record(&self, info: ServedModelInfo) {
        *self
            .latest
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(info);
    }

    /// Returns the last recorded attribution, if any model call ran.
    pub fn latest(&self) -> Option<ServedModelInfo> {
        self.latest
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

/// Origin of a tool call's parent model completion recorded by [`ModelCallIds`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolCallOrigin {
    /// Upstream gateway/provider response ID (SSE chunk `"id"` or `x-litellm-call-id`).
    Upstream(String),
    /// 1-based synthetic sequence number when the upstream omitted both IDs.
    Synthetic(u64),
}

#[derive(Default)]
struct ModelCallIdsInner {
    active_slot: Option<Arc<Mutex<Option<String>>>>,
    next_synthetic: u64,
    tool_calls: HashMap<String, ToolCallOrigin>,
}

/// Thread-safe bridge carrying upstream model response IDs (SSE `"id"` or
/// `x-litellm-call-id`) from [`ResilientOpenAiProvider`] to
/// [`crate::bindings::Events`].
#[derive(Clone, Default)]
pub struct ModelCallIds {
    inner: Arc<Mutex<ModelCallIdsInner>>,
}

impl ModelCallIds {
    /// Creates an empty tracker.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a newly primed `ToolChoice::Auto` call as the active turn slot
    /// and returns its 1-based synthetic sequence fallback.
    pub fn begin_turn(&self, slot: Arc<Mutex<Option<String>>>) -> u64 {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.active_slot = Some(slot);
        guard.next_synthetic = guard.next_synthetic.saturating_add(1);
        guard.next_synthetic
    }

    /// Returns the active `ToolChoice::Auto` call's captured upstream response ID,
    /// if the upstream provided one (SSE `"id"` or `x-litellm-call-id`).
    pub fn current_id(&self) -> Option<String> {
        let slot = {
            let guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.active_slot.clone()
        }?;
        slot.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Records the parent completion origin for every non-empty tool call ID in `calls`.
    pub fn record_tool_calls(&self, origin: ToolCallOrigin, calls: &[ToolCall]) {
        if calls.is_empty() {
            return;
        }
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for call in calls {
            if !call.id.is_empty() {
                guard.tool_calls.insert(call.id.clone(), origin.clone());
            }
        }
    }

    /// Removes and returns the recorded parent origin for `call_id`.
    pub fn take_tool_call(&self, call_id: &str) -> Option<ToolCallOrigin> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .tool_calls
            .remove(call_id)
    }
}

/// Backoff tuning parameters for [`ResilientOpenAiProvider`].
#[derive(Clone, Copy, Debug)]
pub struct RetryTiming {
    /// Initial backoff delay for concurrency 429s before exponential growth.
    pub concurrency_base: Duration,
    /// Maximum single sleep duration for concurrency 429s.
    pub concurrency_max_sleep: Duration,
    /// Hard cap on total time spent retrying concurrency 429s on one call.
    pub concurrency_max_total: Duration,
    /// Delay before the single same-model retry on 5xx / transport / content_filter.
    pub server_retry_base: Duration,
}

impl Default for RetryTiming {
    fn default() -> Self {
        Self {
            concurrency_base: Duration::from_millis(500),
            concurrency_max_sleep: Duration::from_secs(15),
            concurrency_max_total: Duration::from_secs(90),
            server_retry_base: Duration::from_secs(1),
        }
    }
}

/// Construction parameters for [`ResilientOpenAiProvider`].
pub struct ProviderConfig {
    /// Shared outbound HTTP client (carries `daimyo-molecule/<version>` User-Agent).
    pub client: molecule_reqwest::Client,
    /// Gateway base URL (e.g. `http://litellm.litellm.svc.cluster.local:4000/v1`).
    pub upstream_base: String,
    /// Requested primary model alias.
    pub primary_model: String,
    /// Bearer API key for the gateway.
    pub api_key: String,
    /// Organization owning this run (used for tenant-scoped cooldown keys).
    pub org: String,
    /// Optional pinned sampling temperature.
    pub temperature: Option<f64>,
    /// Declared fallback aliases keyed by requested model alias.
    pub fallbacks: BTreeMap<String, Vec<String>>,
    /// The upstream is a model gateway: send one request per logical model call
    /// and return its typed error unchanged without retrying, failing over, or
    /// cooling down models.
    pub gateway: bool,
    /// Runner-wide scoped cooldown registry.
    pub cooldowns: Arc<ModelCooldowns>,
    /// Runner-wide model context-window cache (for fallback window re-checks).
    pub model_limits: Arc<ModelLimitsCache>,
    /// Primary model's resolved context window.
    pub primary_context_window: u32,
    /// Runner fallback default context window when `/models` omits a model.
    pub default_context_window: u32,
    /// Absolute deadline for this turn (bounds retry backoff).
    pub deadline: Instant,
    /// Runner-wide Prometheus metrics.
    pub metrics: Arc<RunnerMetrics>,
    /// Captures actual `served_model` and `was_fallback` for spans & terminal metadata.
    pub served: ServedModelTracker,
    /// Bridges captured upstream response IDs (`id` / `x-litellm-call-id`) to event emission.
    pub call_ids: ModelCallIds,
    /// Backoff timing bounds.
    pub timing: RetryTiming,
}

/// Direct in-process OpenAI-compatible [`ModelProvider`] with temperature
/// injection, concurrency-429 deadline-bounded backoff, scoped quota cooldowns,
/// fallback context-window re-checking, and zero loopback TCP listeners.
pub struct ResilientOpenAiProvider {
    live_grants: Option<(Arc<crate::grants::GrantsCell>, BTreeMap<String, String>)>,
    secondary: bool,
    client: molecule_reqwest::Client,
    upstream_base: String,
    upstream_endpoint: String,
    primary_model: String,
    api_key: String,
    scope: String,
    temperature: Option<f64>,
    fallbacks: Vec<String>,
    gateway: bool,
    cooldowns: Arc<ModelCooldowns>,
    model_limits: Arc<ModelLimitsCache>,
    primary_context_window: u32,
    default_context_window: u32,
    deadline: Instant,
    metrics: Arc<RunnerMetrics>,
    served: ServedModelTracker,
    call_ids: ModelCallIds,
    timing: RetryTiming,
}

impl ResilientOpenAiProvider {
    /// Builds a direct resilient provider from `cfg`.
    pub fn new(cfg: ProviderConfig) -> Self {
        let base = normalize_base(&cfg.upstream_base);
        let upstream_endpoint = format!("{base}/chat/completions");
        let fallbacks = cfg
            .fallbacks
            .get(&cfg.primary_model)
            .cloned()
            .unwrap_or_default();
        let scope = scope_hash(&cfg.org, &cfg.api_key);
        Self {
            live_grants: None,
            secondary: false,
            client: cfg.client,
            upstream_base: base,
            upstream_endpoint,
            primary_model: cfg.primary_model,
            api_key: cfg.api_key,
            scope,
            temperature: cfg.temperature,
            fallbacks,
            gateway: cfg.gateway,
            cooldowns: cfg.cooldowns,
            model_limits: cfg.model_limits,
            primary_context_window: cfg.primary_context_window,
            default_context_window: cfg.default_context_window,
            deadline: cfg.deadline,
            metrics: cfg.metrics,
            served: cfg.served,
            call_ids: cfg.call_ids,
            timing: cfg.timing,
        }
    }

    /// Follow key rotation for the exact grant named by each candidate.
    pub(crate) fn with_grants(
        mut self,
        grants: Arc<crate::grants::GrantsCell>,
        names: BTreeMap<String, String>,
        secondary: bool,
    ) -> Self {
        self.live_grants = Some((grants, names));
        self.secondary = secondary;
        self
    }

    fn key_for(&self, alias: &str) -> anyhow::Result<String> {
        let Some((grants, names)) = &self.live_grants else {
            return Ok(self.api_key.clone());
        };
        let current = grants.current();
        let grant = current
            .model_grant_named(names.get(alias).map(String::as_str))
            .ok_or_else(|| anyhow::anyhow!("model grant unavailable"))?;
        anyhow::ensure!(
            normalize_base(grant.upstream.as_str()) == self.upstream_base,
            "model gateway changed during turn"
        );
        anyhow::ensure!(
            grant.gateway == self.gateway,
            "model gateway mode changed during turn"
        );
        anyhow::ensure!(
            grant.allows_model(alias),
            "requested model {alias} is not permitted by this gateway grant"
        );
        Ok(grant.token.expose().to_owned())
    }

    fn remaining_deadline(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }

    #[cfg(test)]
    fn build_request_body(&self, model: &str, request: &ChatRequest) -> Value {
        let wire_names = WireToolNames::from_request(request);
        self.build_request_body_with_names(model, request, &wire_names)
    }

    fn build_request_body_with_names(
        &self,
        model: &str,
        request: &ChatRequest,
        wire_names: &WireToolNames,
    ) -> Value {
        let is_fallback = model != self.primary_model;
        let mut body = serde_json::json!({
            "model": model,
            "messages": openai_messages(&request.messages, !is_fallback, wire_names),
            "stream": true,
            "stream_options": { "include_usage": true },
        });
        if let Some(temp) = self.temperature {
            body["temperature"] = serde_json::json!(temp);
        }
        if let Some(key) = request.cache_key.as_deref().and_then(normalize_cache_key) {
            body["prompt_cache_key"] = Value::String(key);
        }
        let has_tool_history = request
            .messages
            .iter()
            .any(|m| m.role == Role::Tool || !m.tool_calls.is_empty());
        if !request.tools.is_empty() {
            body["tools"] = openai_tools(&request.tools, wire_names);
            match request.tool_choice {
                ToolChoice::Auto => {}
                ToolChoice::None => {
                    body["tool_choice"] = Value::String("none".to_owned());
                }
            }
        } else if has_tool_history {
            // OpenAI-compatible proxies backed by Anthropic/Bedrock reject
            // histories with tool_calls/tool results unless `tools` is present.
            body["tools"] = Value::Array(Vec::new());
        }
        if let Some(effort) = &request.reasoning_effort
            && !effort.is_empty()
        {
            body["reasoning_effort"] = Value::String(effort.clone());
        }
        if let Some(max_tokens) = request.max_tokens {
            body["max_tokens"] = serde_json::json!(max_tokens);
        }
        body
    }

    fn record_served(&self, served: &str, outcome: &str) {
        let was_fallback = served != self.primary_model;
        self.served.record(ServedModelInfo {
            requested: self.primary_model.clone(),
            served: served.to_owned(),
            was_fallback,
        });
        let span = tracing::Span::current();
        span.record("requested_model", self.primary_model.as_str());
        span.record("served_model", served);
        span.record("was_fallback", was_fallback);
        self.metrics
            .model_calls_total
            .with_label_values(&[self.primary_model.as_str(), served, outcome])
            .inc();
    }
}

#[async_trait::async_trait]
impl ModelProvider for ResilientOpenAiProvider {
    fn model_name(&self) -> Option<&str> {
        Some(&self.primary_model)
    }

    async fn complete(
        &self,
        request: ChatRequest,
    ) -> anyhow::Result<Box<dyn ModelCompletionStream>> {
        // The model gateway owns retry, failover, and tier cooldowns. Bypass
        // the local registry so cooldown state never skips the primary or
        // triggers a second request.
        let candidates = if self.gateway {
            vec![self.primary_model.clone()]
        } else {
            self.cooldowns.ordered_candidates(
                &self.upstream_base,
                &self.scope,
                &self.primary_model,
                &self.fallbacks,
            )
        };
        if let Some(first) = candidates.first()
            && first != &self.primary_model
        {
            self.metrics
                .model_failovers_total
                .with_label_values(&[self.primary_model.as_str(), first.as_str(), "cooldown_skip"])
                .inc();
            tracing::info!(
                requested = %self.primary_model,
                selected = %first,
                "primary model is in cooldown; dispatching directly to fallback"
            );
        }

        let wire_names = WireToolNames::from_request(&request);
        let estimated_tokens = estimate_request_tokens(&request);
        let mut last_error: Option<anyhow::Error> = None;
        let mut overflow_skipped_any = false;
        let total = candidates.len();

        for (idx, candidate) in candidates.iter().enumerate() {
            let is_last = idx + 1 == total;
            let next_candidate = candidates.get(idx + 1).map(String::as_str);

            // Re-resolve context window for fallback aliases so smaller fallback
            // windows trigger clean compaction rather than an oversized dispatch.
            if !self.gateway && (self.secondary || candidate != &self.primary_model) {
                let fallback_window = self
                    .model_limits
                    .resolve_context_window(
                        &self.client,
                        &self.upstream_base,
                        &self.key_for(candidate)?,
                        candidate,
                        self.default_context_window,
                    )
                    .await;
                if (self.secondary || fallback_window < self.primary_context_window)
                    && estimated_tokens > u64::from(fallback_window)
                {
                    tracing::warn!(
                        requested = %self.primary_model,
                        fallback = %candidate,
                        estimated_tokens,
                        fallback_window,
                        primary_window = self.primary_context_window,
                        "fallback model context window is too small for prompt"
                    );
                    overflow_skipped_any = true;
                    continue;
                }
            }

            let body = self.build_request_body_with_names(candidate, &request, &wire_names);
            let affinity_header = request
                .cache_key
                .as_deref()
                .and_then(normalize_cache_key)
                .map(|key| cache_key_header_value(&key));
            let call_started = Instant::now();
            let concurrency_budget = self
                .timing
                .concurrency_max_total
                .min(self.remaining_deadline() / 2);
            let mut concurrency_attempt: u32 = 0;
            // A gateway provider never gets the same-model retry. With only the
            // primary candidate, every terminal error returns directly instead
            // of failing over or recording a cooldown.
            let mut server_retried = self.gateway;

            loop {
                let mut req = self
                    .client
                    .post(&self.upstream_endpoint)
                    .header("Accept", "text/event-stream")
                    .bearer_auth(self.key_for(candidate)?);
                if let Some(ref key) = affinity_header {
                    req = req
                        .header("x-session-affinity", key)
                        .header("x-session-id", key);
                }
                let send_result = req.json(&body).send().await;

                match send_result {
                    Ok(response) if response.status().is_success() => {
                        let header_call_id = header_raw(response.headers(), "x-litellm-call-id");
                        let mut stream = OpenAiSseStream::new(
                            response.bytes_stream(),
                            candidate.clone(),
                            header_call_id,
                            Some(self.call_ids.clone()),
                            wire_names.clone(),
                        );
                        stream.gateway = self.gateway;
                        // Peek before returning so a pre-first-delta empty
                        // `content_filter` can be retried once cleanly.
                        match stream.prime().await {
                            PrimeOutcome::Ready => {
                                if request.tool_choice == ToolChoice::Auto {
                                    let seq = self.call_ids.begin_turn(stream.id_slot());
                                    stream.set_synthetic_seq(seq);
                                }
                                self.record_served(candidate, "ok");
                                return Ok(Box::new(stream));
                            }
                            PrimeOutcome::EmptyContentFilter => {
                                if !server_retried {
                                    server_retried = true;
                                    self.metrics
                                        .model_retries_total
                                        .with_label_values(&["content_filter"])
                                        .inc();
                                    let sleep_for = jittered(self.timing.server_retry_base)
                                        .min(self.remaining_deadline() / 2);
                                    tracing::warn!(
                                        model = %candidate,
                                        sleep_ms = sleep_for.as_millis() as u64,
                                        "empty content_filter before first delta; retrying once"
                                    );
                                    if !sleep_for.is_zero() {
                                        tokio::time::sleep(sleep_for).await;
                                    }
                                    continue;
                                }
                                let err: anyhow::Error = ModelFailure {
                                    kind: ErrorKind::Other,
                                    message: format!(
                                        "model {candidate} ended with content_filter and no output"
                                    ),
                                    partial_text: None,
                                }
                                .into();
                                if let Some(next) = next_candidate {
                                    self.metrics
                                        .model_failovers_total
                                        .with_label_values(&[
                                            candidate.as_str(),
                                            next,
                                            "content_filter",
                                        ])
                                        .inc();
                                    last_error = Some(err);
                                    break;
                                }
                                self.record_served(candidate, "error");
                                return Err(err);
                            }
                        }
                    }
                    Ok(response) => {
                        let status = response.status();
                        let code = status.as_u16();
                        let retry_after = parse_retry_after(response.headers());
                        let kind_hdr = header_str(
                            response.headers(),
                            &["x-ratelimit-kind", "x-rate-limit-kind"],
                        );
                        let scope_hdr = header_str(
                            response.headers(),
                            &["x-ratelimit-scope", "x-rate-limit-scope"],
                        );
                        let gateway_retry_after = header_raw(response.headers(), "retry-after");
                        let err_body = response.text().await.unwrap_or_default();
                        let action = classify_http_error(
                            code,
                            candidate,
                            kind_hdr.as_deref(),
                            scope_hdr.as_deref(),
                            retry_after,
                            &err_body,
                        );
                        let message =
                            format!("model endpoint returned {status}: {}", err_body.trim());

                        if self.gateway {
                            // Preserve the gateway's status, raw body, and
                            // Retry-After unchanged without local retry,
                            // failover, or cooldown classification.
                            let message = match gateway_retry_after {
                                Some(value) => format!("{message}; Retry-After: {value}"),
                                None => message,
                            };
                            let outcome = match code {
                                429 => "throttled",
                                402 => "budget",
                                _ => "error",
                            };
                            self.record_served(candidate, outcome);
                            return Err(ModelFailure {
                                kind: if code == 429 {
                                    ErrorKind::Throttled
                                } else {
                                    ErrorKind::Other
                                },
                                message,
                                partial_text: None,
                            }
                            .into());
                        }

                        match action {
                            ErrorAction::BudgetExhausted => {
                                self.record_served(candidate, "budget");
                                return Err(ModelFailure {
                                    kind: ErrorKind::Other,
                                    message,
                                    partial_text: None,
                                }
                                .into());
                            }
                            ErrorAction::Overflow => {
                                self.record_served(candidate, "overflow");
                                return Err(ModelFailure {
                                    kind: ErrorKind::Overflow,
                                    message,
                                    partial_text: None,
                                }
                                .into());
                            }
                            ErrorAction::Concurrency429 { retry_after } => {
                                // Never cool the tier and never burn through fallbacks
                                // while retry budget remains.
                                let elapsed = call_started.elapsed();
                                let budget_left = concurrency_budget.saturating_sub(elapsed);
                                let exp = self.timing.concurrency_base.saturating_mul(
                                    1u32.checked_shl(concurrency_attempt.min(10))
                                        .unwrap_or(1024),
                                );
                                if let Some(sleep_for) = compute_retry_delay(
                                    retry_after,
                                    exp,
                                    self.timing.concurrency_max_sleep,
                                    budget_left,
                                ) {
                                    concurrency_attempt = concurrency_attempt.saturating_add(1);
                                    self.metrics
                                        .model_retries_total
                                        .with_label_values(&["concurrency_429"])
                                        .inc();
                                    tracing::warn!(
                                        model = %candidate,
                                        attempt = concurrency_attempt,
                                        retry_after_ms = retry_after.map(|d| d.as_millis() as u64),
                                        sleep_ms = sleep_for.as_millis() as u64,
                                        "concurrency 429; backing off and retrying same model"
                                    );
                                    if !sleep_for.is_zero() {
                                        tokio::time::sleep(sleep_for).await;
                                    }
                                    continue;
                                }
                                if retry_after.is_some_and(|d| d > budget_left) {
                                    tracing::warn!(
                                        model = %candidate,
                                        retry_after_ms = retry_after.map(|d| d.as_millis() as u64),
                                        budget_left_ms = budget_left.as_millis() as u64,
                                        "concurrency 429 Retry-After exceeds remaining retry budget; stopping retries"
                                    );
                                }
                                let err: anyhow::Error = ModelFailure {
                                    kind: ErrorKind::Throttled,
                                    message,
                                    partial_text: None,
                                }
                                .into();
                                if let Some(next) = next_candidate {
                                    // Exhausted concurrency retry budget: try fallback as
                                    // last resort WITHOUT cooling primary.
                                    self.metrics
                                        .model_failovers_total
                                        .with_label_values(&[
                                            candidate.as_str(),
                                            next,
                                            "concurrency_429_exhausted",
                                        ])
                                        .inc();
                                    last_error = Some(err);
                                    break;
                                }
                                self.record_served(candidate, "throttled");
                                return Err(err);
                            }
                            ErrorAction::Quota429 { cooldown, shared } => {
                                if shared {
                                    self.cooldowns.cool_shared(
                                        &self.upstream_base,
                                        candidate,
                                        cooldown,
                                    );
                                } else {
                                    self.cooldowns.cool_scoped(
                                        &self.upstream_base,
                                        candidate,
                                        &self.scope,
                                        cooldown,
                                    );
                                }
                                let err: anyhow::Error = ModelFailure {
                                    kind: ErrorKind::Throttled,
                                    message,
                                    partial_text: None,
                                }
                                .into();
                                if let Some(next) = next_candidate {
                                    self.metrics
                                        .model_failovers_total
                                        .with_label_values(&[candidate.as_str(), next, "quota_429"])
                                        .inc();
                                    tracing::warn!(
                                        model = %candidate,
                                        next,
                                        cooldown_secs = cooldown.as_secs(),
                                        shared,
                                        "quota 429; cooling model and failing over"
                                    );
                                    last_error = Some(err);
                                    break;
                                }
                                self.record_served(candidate, "throttled");
                                return Err(err);
                            }
                            ErrorAction::ServerError { retry_after } => {
                                if !server_retried {
                                    let budget_left = self.remaining_deadline() / 2;
                                    if let Some(sleep_for) = compute_retry_delay(
                                        retry_after,
                                        self.timing.server_retry_base,
                                        Duration::from_secs(5),
                                        budget_left,
                                    ) {
                                        server_retried = true;
                                        self.metrics
                                            .model_retries_total
                                            .with_label_values(&["server_error"])
                                            .inc();
                                        tracing::warn!(
                                            model = %candidate,
                                            status = code,
                                            retry_after_ms = retry_after.map(|d| d.as_millis() as u64),
                                            sleep_ms = sleep_for.as_millis() as u64,
                                            "upstream 5xx/529; retrying once before failover"
                                        );
                                        if !sleep_for.is_zero() {
                                            tokio::time::sleep(sleep_for).await;
                                        }
                                        continue;
                                    }
                                    if retry_after.is_some_and(|d| d > budget_left) {
                                        tracing::warn!(
                                            model = %candidate,
                                            status = code,
                                            retry_after_ms = retry_after.map(|d| d.as_millis() as u64),
                                            budget_left_ms = budget_left.as_millis() as u64,
                                            "upstream 5xx/529 Retry-After exceeds remaining retry budget; skipping retry"
                                        );
                                    }
                                }
                                let err: anyhow::Error = ModelFailure {
                                    kind: ErrorKind::Other,
                                    message,
                                    partial_text: None,
                                }
                                .into();
                                if let Some(next) = next_candidate {
                                    self.cooldowns.cool_scoped(
                                        &self.upstream_base,
                                        candidate,
                                        &self.scope,
                                        SERVER_ERROR_COOLDOWN,
                                    );
                                    self.metrics
                                        .model_failovers_total
                                        .with_label_values(&[
                                            candidate.as_str(),
                                            next,
                                            "server_error",
                                        ])
                                        .inc();
                                    tracing::warn!(
                                        model = %candidate,
                                        status = code,
                                        next,
                                        "upstream 5xx/529 persisted; failing over"
                                    );
                                    last_error = Some(err);
                                    break;
                                }
                                self.record_served(candidate, "error");
                                return Err(err);
                            }
                            ErrorAction::AuthError => {
                                self.cooldowns.cool_scoped(
                                    &self.upstream_base,
                                    candidate,
                                    &self.scope,
                                    AUTH_ERROR_COOLDOWN,
                                );
                                let err: anyhow::Error = ModelFailure {
                                    kind: ErrorKind::Other,
                                    message,
                                    partial_text: None,
                                }
                                .into();
                                if let Some(next) = next_candidate {
                                    self.metrics
                                        .model_failovers_total
                                        .with_label_values(&[
                                            candidate.as_str(),
                                            next,
                                            "auth_error",
                                        ])
                                        .inc();
                                    tracing::warn!(
                                        model = %candidate,
                                        status = code,
                                        next,
                                        "scoped auth failure; failing over"
                                    );
                                    last_error = Some(err);
                                    break;
                                }
                                self.record_served(candidate, "error");
                                return Err(err);
                            }
                            ErrorAction::NonRetryable => {
                                self.record_served(candidate, "error");
                                return Err(ModelFailure {
                                    kind: ErrorKind::Other,
                                    message,
                                    partial_text: None,
                                }
                                .into());
                            }
                        }
                    }
                    Err(error) => {
                        if !server_retried {
                            let budget_left = self.remaining_deadline() / 2;
                            if !budget_left.is_zero() {
                                server_retried = true;
                                let sleep_for = jittered(self.timing.server_retry_base)
                                    .min(Duration::from_secs(5))
                                    .min(budget_left);
                                self.metrics
                                    .model_retries_total
                                    .with_label_values(&["transport"])
                                    .inc();
                                tracing::warn!(
                                    model = %candidate,
                                    error = %error,
                                    sleep_ms = sleep_for.as_millis() as u64,
                                    "model transport error; retrying once before failover"
                                );
                                if !sleep_for.is_zero() {
                                    tokio::time::sleep(sleep_for).await;
                                }
                                continue;
                            }
                        }
                        let err = network_error(error);
                        if !is_last && let Some(next) = next_candidate {
                            self.cooldowns.cool_scoped(
                                &self.upstream_base,
                                candidate,
                                &self.scope,
                                SERVER_ERROR_COOLDOWN,
                            );
                            self.metrics
                                .model_failovers_total
                                .with_label_values(&[candidate.as_str(), next, "transport"])
                                .inc();
                            tracing::warn!(
                                model = %candidate,
                                next,
                                error = %err,
                                "model transport error persisted; failing over"
                            );
                            last_error = Some(err);
                            break;
                        }
                        self.record_served(candidate, "error");
                        return Err(err);
                    }
                }
            }
        }

        if overflow_skipped_any {
            self.record_served(&self.primary_model, "overflow");
            return Err(ModelFailure {
                kind: ErrorKind::Overflow,
                message: "prompt exceeds available fallback model context windows".to_owned(),
                partial_text: None,
            }
            .into());
        }
        Err(last_error.unwrap_or_else(|| {
            ModelFailure {
                kind: ErrorKind::Other,
                message: "no model candidates available".to_owned(),
                partial_text: None,
            }
            .into()
        }))
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ErrorAction {
    BudgetExhausted,
    Overflow,
    Concurrency429 { retry_after: Option<Duration> },
    Quota429 { cooldown: Duration, shared: bool },
    ServerError { retry_after: Option<Duration> },
    AuthError,
    NonRetryable,
}

fn normalize_base(url: &str) -> String {
    url.trim_end_matches('/').to_owned()
}

/// Normalizes a prompt-cache / session-affinity key so it never exceeds
/// providers' 64-character `prompt_cache_key` limit. Keys longer than 64
/// Unicode scalar values are hashed to a deterministic 64-char SHA-256 hex
/// digest.
fn normalize_cache_key(key: &str) -> Option<String> {
    let trimmed = key.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.chars().count() <= MAX_CACHE_KEY_CHARS {
        Some(trimmed.to_owned())
    } else {
        Some(hex::encode(Sha256::digest(trimmed.as_bytes())))
    }
}

/// Returns a header-safe affinity token derived from an already-normalized
/// cache key (hashing to ASCII hex only if the key contains non-HTTP-header
/// bytes).
fn cache_key_header_value(normalized_key: &str) -> String {
    if http::HeaderValue::from_str(normalized_key).is_ok() {
        normalized_key.to_owned()
    } else {
        hex::encode(Sha256::digest(normalized_key.as_bytes()))
    }
}

fn header_str(headers: &http::HeaderMap, names: &[&str]) -> Option<String> {
    for name in names {
        if let Some(val) = headers.get(*name).and_then(|v| v.to_str().ok()) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_ascii_lowercase());
            }
        }
    }
    None
}

/// Case-preserving trimmed header value lookup (used for response/request IDs
/// that must match `LiteLLM_SpendLogs.request_id` verbatim).
fn header_raw(headers: &http::HeaderMap, name: &str) -> Option<String> {
    let val = headers.get(name)?.to_str().ok()?.trim();
    (!val.is_empty()).then(|| val.to_owned())
}

/// Parses an HTTP `Retry-After` header (seconds or RFC 2822 HTTP-date).
pub(crate) fn parse_retry_after(headers: &http::HeaderMap) -> Option<Duration> {
    let raw = headers
        .get(http::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())?
        .trim();
    if let Ok(secs) = raw.parse::<f64>()
        && secs.is_finite()
        && secs >= 0.0
    {
        return Duration::try_from_secs_f64(secs).ok();
    }
    if let Ok(dt) = DateTime::parse_from_rfc2822(raw) {
        let delta = dt.with_timezone(&Utc) - Utc::now();
        if let Ok(dur) = delta.to_std() {
            return Some(dur);
        }
    }
    None
}

fn parse_earliest_reset(doc: &Value) -> Option<Duration> {
    let raw = doc
        .pointer("/error/earliest_reset")
        .or_else(|| doc.get("earliest_reset"))
        .or_else(|| doc.pointer("/error/earliestReset"))
        .or_else(|| doc.get("earliestReset"))?;
    if let Some(ts) = raw.as_str() {
        if let Ok(dt) = DateTime::parse_from_rfc3339(ts.trim()) {
            let delta = dt.with_timezone(&Utc) - Utc::now();
            return delta.to_std().ok();
        }
        if let Ok(epoch) = ts.trim().parse::<i64>()
            && let Some(dt) = DateTime::<Utc>::from_timestamp(epoch, 0)
        {
            return (dt - Utc::now()).to_std().ok();
        }
    } else if let Some(epoch) = raw.as_i64()
        && let Some(dt) = DateTime::<Utc>::from_timestamp(epoch, 0)
    {
        return (dt - Utc::now()).to_std().ok();
    } else if let Some(epoch) = raw.as_f64()
        && epoch.is_finite()
        && epoch > 0.0
        && let Some(dt) = DateTime::<Utc>::from_timestamp(epoch as i64, 0)
    {
        return (dt - Utc::now()).to_std().ok();
    }
    None
}

fn parse_body_retry_after(doc: &Value) -> Option<Duration> {
    let raw = doc
        .pointer("/error/retry_after")
        .or_else(|| doc.get("retry_after"))
        .or_else(|| doc.pointer("/error/retryAfter"))
        .or_else(|| doc.get("retryAfter"))?;
    raw.as_f64()
        .filter(|s| s.is_finite() && *s >= 0.0)
        .and_then(|s| Duration::try_from_secs_f64(s).ok())
}

fn is_budget_exhausted(lower: &str) -> bool {
    lower.contains("budget has been exceeded")
        || lower.contains("exceededbudget")
        || lower.contains("exceededtokenbudget")
        || lower.contains("budget_exceeded")
}

fn is_context_overflow(lower: &str) -> bool {
    // Never mistake rate-limit / TPM throttling messages for context overflow.
    if lower.contains("please wait")
        || lower.contains("tokens per min")
        || lower.contains("rate_limit")
        || lower.contains("rate limit")
        || lower.contains("too many tokens")
        || lower.contains("too many requests")
    {
        return false;
    }
    lower.contains("context_length")
        || lower.contains("context length")
        || lower.contains("maximum context length")
        || lower.contains("context window exceeded")
        || lower.contains("prompt is too long")
        || lower.contains("prompt too long")
        || lower.contains("prompt 超长")
        || lower.contains("configured input limit")
        || lower.contains("input is too long")
}

fn classify_http_error(
    status: u16,
    alias: &str,
    kind_header: Option<&str>,
    scope_header: Option<&str>,
    retry_after_header: Option<Duration>,
    body: &str,
) -> ErrorAction {
    let lower = body.to_ascii_lowercase();
    if is_budget_exhausted(&lower) {
        return ErrorAction::BudgetExhausted;
    }
    if status != 429 && is_context_overflow(&lower) {
        return ErrorAction::Overflow;
    }

    match status {
        429 => {
            let doc = serde_json::from_str::<Value>(body).ok();
            let json_kind = doc.as_ref().and_then(|d| {
                d.pointer("/error/rate_limit_kind")
                    .or_else(|| d.get("rate_limit_kind"))
                    .or_else(|| d.pointer("/error/type"))
                    .or_else(|| d.get("type"))
                    .or_else(|| d.pointer("/error/code"))
                    .or_else(|| d.get("code"))
                    .and_then(Value::as_str)
                    .map(str::to_ascii_lowercase)
            });
            let json_scope = doc.as_ref().and_then(|d| {
                d.pointer("/error/scope")
                    .or_else(|| d.get("scope"))
                    .and_then(Value::as_str)
                    .map(str::to_ascii_lowercase)
            });
            let kind = kind_header.or(json_kind.as_deref());
            let scope = scope_header.or(json_scope.as_deref());
            let retry_after =
                retry_after_header.or_else(|| doc.as_ref().and_then(parse_body_retry_after));

            // 1. Prefer structured classification; fall back to stopgap prose matching.
            let is_concurrency = matches!(
                kind,
                Some("concurrency" | "max_parallel_requests" | "concurrency_limit")
            ) || (kind.is_none()
                || !matches!(kind, Some("quota" | "tier_exhausted")))
                && (lower.contains("max_parallel_requests")
                    || lower.contains("slots in use")
                    || lower.contains("concurrent request")
                    || lower.contains("concurrency limit"));

            if is_concurrency {
                return ErrorAction::Concurrency429 { retry_after };
            }

            let is_tier_exhausted =
                matches!(kind, Some("tier_exhausted")) || lower.contains("tier_exhausted");
            let explicit_local_scope = matches!(scope, Some("org" | "key" | "user" | "team"));
            let explicit_shared_scope = matches!(scope, Some("shared" | "tier"));

            // Only shared Moira tiers (`moira/*` `tier_exhausted`, not org/key-scoped)
            // may cool across orgs; everything else stays strictly caller-scoped.
            let shared = alias.starts_with("moira/")
                && !explicit_local_scope
                && (explicit_shared_scope || is_tier_exhausted);

            let cooldown = doc
                .as_ref()
                .and_then(parse_earliest_reset)
                .or(retry_after)
                .unwrap_or(DEFAULT_QUOTA_COOLDOWN)
                .clamp(MIN_COOLDOWN, MAX_COOLDOWN);

            ErrorAction::Quota429 { cooldown, shared }
        }
        402 => {
            // HTTP 402 Payment Required indicates quota/credit exhaustion,
            // never an authentication failure: cool scoped and allow failover.
            let doc = serde_json::from_str::<Value>(body).ok();
            let retry_after =
                retry_after_header.or_else(|| doc.as_ref().and_then(parse_body_retry_after));
            let cooldown = doc
                .as_ref()
                .and_then(parse_earliest_reset)
                .or(retry_after)
                .unwrap_or(DEFAULT_QUOTA_COOLDOWN)
                .clamp(MIN_COOLDOWN, MAX_COOLDOWN);
            ErrorAction::Quota429 {
                cooldown,
                shared: false,
            }
        }
        500 | 502..=504 | 529 => ErrorAction::ServerError {
            retry_after: retry_after_header,
        },
        401 | 403 => ErrorAction::AuthError,
        _ => ErrorAction::NonRetryable,
    }
}

/// Maximum upward jitter added on top of an explicit server `Retry-After` floor.
const MAX_SERVER_WAIT_JITTER: Duration = Duration::from_secs(5);

/// Computes the retry delay for a retryable provider response.
///
/// - Positive server `Retry-After` values are preserved as strict lower bounds
///   (never shortened by local caps or downward jitter), jittered upward only
///   within `budget_left`. If `server_wait > budget_left`, returns `None` so
///   the caller fails fast or fails over rather than retrying early.
/// - Missing, zero, or malformed hints fall back to `local_delay` capped at
///   `local_cap` and jittered downward (50%–100%), clamped to `budget_left`.
fn compute_retry_delay(
    retry_after: Option<Duration>,
    local_delay: Duration,
    local_cap: Duration,
    budget_left: Duration,
) -> Option<Duration> {
    match retry_after.filter(|d| !d.is_zero()) {
        Some(server_wait) => {
            if server_wait > budget_left {
                return None;
            }
            let headroom = budget_left.saturating_sub(server_wait);
            let jitter_cap = (server_wait / 5).min(MAX_SERVER_WAIT_JITTER).min(headroom);
            let extra = if jitter_cap.is_zero() {
                Duration::ZERO
            } else {
                Duration::from_secs_f64(rand::rng().random_range(0.0..=jitter_cap.as_secs_f64()))
            };
            Some(server_wait.saturating_add(extra))
        }
        None => {
            if budget_left.is_zero() {
                return None;
            }
            let capped = local_delay.min(local_cap);
            Some(jittered(capped).min(budget_left))
        }
    }
}

/// Applies decorrelated 50%–100% jitter to locally chosen `target` delays so
/// retrying runners do not stampede a busy backend in lockstep.
fn jittered(target: Duration) -> Duration {
    if target.is_zero() {
        return Duration::ZERO;
    }
    let factor: f64 = rand::rng().random_range(0.5..=1.0);
    Duration::from_secs_f64(target.as_secs_f64() * factor)
}

/// Conservative token estimate for fallback context-window safety checks.
fn estimate_request_tokens(request: &ChatRequest) -> u64 {
    let mut chars: usize = 0;
    for msg in &request.messages {
        chars = chars.saturating_add(msg.content.len() + 16);
        for call in &msg.tool_calls {
            chars = chars.saturating_add(call.name.len() + call.args_json.len() + 16);
        }
        for block in &msg.blocks {
            match block {
                ContentBlock::Text(t) => chars = chars.saturating_add(t.len()),
                ContentBlock::Image(_) | ContentBlock::ImageRef(_) => {
                    chars = chars.saturating_add(4_000);
                }
                ContentBlock::Audio(a) => chars = chars.saturating_add(a.data_base64.len() / 4),
                ContentBlock::ResourceLink(r) => chars = chars.saturating_add(r.uri.len() + 32),
            }
        }
    }
    for tool in &request.tools {
        chars = chars
            .saturating_add(tool.name.len() + tool.description.len() + tool.parameters_json.len());
    }
    (chars as u64) / 4
}

fn network_error(error: impl std::fmt::Display) -> anyhow::Error {
    ModelFailure {
        kind: ErrorKind::Network,
        message: error.to_string(),
        partial_text: None,
    }
    .into()
}

/// Maximum tool function name length accepted by OpenAI/Anthropic/Bedrock (`^[a-zA-Z0-9_-]{1,64}$`).
const MAX_WIRE_TOOL_NAME_LEN: usize = 64;

fn is_valid_wire_tool_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_WIRE_TOOL_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn sanitize_wire_tool_base(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let cleaned = if cleaned.is_empty() {
        "tool".to_owned()
    } else {
        cleaned
    };
    if cleaned.len() <= MAX_WIRE_TOOL_NAME_LEN {
        return cleaned;
    }
    let digest = Sha256::digest(raw.as_bytes());
    let suffix = hex::encode(&digest[..4]);
    let prefix_len = MAX_WIRE_TOOL_NAME_LEN - suffix.len() - 1;
    format!("{}_{suffix}", &cleaned[..prefix_len])
}

/// Deterministic, bijective mapping between Molecule's canonical tool names
/// (e.g. `mcp__mnemo__mnemo.search_messages`, or overlong agent/MCP names) and
/// OpenAI-compatible wire function names (`^[a-zA-Z0-9_-]{1,64}$`).
///
/// Built per request so outbound `tools[]` and historical `messages[].tool_calls[]`
/// always carry valid wire names while inbound `Completion.message.tool_calls[]`
/// restore canonical names for policy, audit, journal, and MCP dispatch.
#[derive(Clone, Debug, Default)]
struct WireToolNames {
    to_wire: HashMap<String, String>,
    to_canonical: HashMap<String, String>,
}

impl WireToolNames {
    fn from_request(request: &ChatRequest) -> Self {
        let mut names = Self::default();
        // Pass 1: reserve already-valid active tool names so they are never displaced.
        for tool in &request.tools {
            if is_valid_wire_tool_name(&tool.name) {
                names.reserve_identity(&tool.name);
            }
        }
        // Pass 2: sanitize invalid/overlong active tool names.
        for tool in &request.tools {
            names.register(&tool.name);
        }
        // Pass 3: register historical assistant tool_calls (valid first, then sanitized)
        // so replay histories stay valid even if a server overflowed or disconnected.
        for msg in &request.messages {
            for call in &msg.tool_calls {
                if is_valid_wire_tool_name(&call.name) {
                    names.reserve_identity(&call.name);
                }
            }
        }
        for msg in &request.messages {
            for call in &msg.tool_calls {
                names.register(&call.name);
            }
        }
        names
    }

    fn reserve_identity(&mut self, canonical: &str) {
        if self.to_wire.contains_key(canonical) || self.to_canonical.contains_key(canonical) {
            return;
        }
        self.to_wire
            .insert(canonical.to_owned(), canonical.to_owned());
        self.to_canonical
            .insert(canonical.to_owned(), canonical.to_owned());
    }

    fn register(&mut self, canonical: &str) {
        if self.to_wire.contains_key(canonical) {
            return;
        }
        let base = sanitize_wire_tool_base(canonical);
        let wire = if !self.to_canonical.contains_key(&base) {
            base
        } else {
            let mut n = 2usize;
            loop {
                let tag = format!("_{n}");
                let keep = base.len().min(MAX_WIRE_TOOL_NAME_LEN - tag.len());
                let candidate = format!("{}{tag}", &base[..keep]);
                if !self.to_canonical.contains_key(&candidate) {
                    break candidate;
                }
                n += 1;
            }
        };
        self.to_wire.insert(canonical.to_owned(), wire.clone());
        self.to_canonical.insert(wire, canonical.to_owned());
    }

    fn to_wire<'a>(&'a self, canonical: &'a str) -> &'a str {
        self.to_wire
            .get(canonical)
            .map(String::as_str)
            .unwrap_or(canonical)
    }

    fn to_canonical<'a>(&'a self, wire: &'a str) -> Option<&'a str> {
        self.to_canonical.get(wire).map(String::as_str)
    }
}

fn openai_tools(tools: &[ToolSpec], wire_names: &WireToolNames) -> Value {
    Value::Array(
        tools
            .iter()
            .map(|t| {
                serde_json::json!({
                    "type": "function",
                    "function": {
                        "name": wire_names.to_wire(&t.name),
                        "description": t.description,
                        "parameters": loose_json(&t.parameters_json),
                    },
                })
            })
            .collect(),
    )
}

fn loose_json(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned()))
}

fn openai_blocks_value(fallback_text: &str, blocks: &[ContentBlock]) -> Value {
    let mut parts = Vec::with_capacity(blocks.len() + 1);
    if !fallback_text.is_empty() {
        parts.push(serde_json::json!({ "type": "text", "text": fallback_text }));
    }
    for block in blocks {
        match block {
            ContentBlock::Text(t) => {
                if !t.is_empty() && t != fallback_text {
                    parts.push(serde_json::json!({ "type": "text", "text": t }));
                }
            }
            ContentBlock::Image(img) => {
                parts.push(serde_json::json!({
                    "type": "image_url",
                    "image_url": {
                        "url": format!("data:{};base64,{}", img.mime_type, img.data_base64),
                    },
                }));
            }
            ContentBlock::ImageRef(img_ref) => {
                parts.push(serde_json::json!({
                    "type": "text",
                    "text": format!("[image unavailable: {} ({} bytes)]", img_ref.mime_type, img_ref.bytes),
                }));
            }
            ContentBlock::Audio(aud) => {
                let format = aud.mime_type.rsplit('/').next().unwrap_or("wav");
                parts.push(serde_json::json!({
                    "type": "input_audio",
                    "input_audio": {
                        "data": aud.data_base64,
                        "format": format,
                    },
                }));
            }
            ContentBlock::ResourceLink(res) => {
                parts.push(serde_json::json!({
                    "type": "text",
                    "text": format!("[resource: {} ({})]", res.name.as_deref().unwrap_or(&res.uri), res.uri),
                }));
            }
        }
    }
    Value::Array(parts)
}

fn parse_reasoning_blocks(raw: Option<&str>) -> Option<Vec<Value>> {
    let raw = raw?.trim();
    if raw.is_empty() {
        return None;
    }
    let Value::Array(blocks) = serde_json::from_str(raw).ok()? else {
        return None;
    };
    (!blocks.is_empty()).then_some(blocks)
}

fn openai_messages(
    messages: &[Message],
    replay_reasoning: bool,
    wire_names: &WireToolNames,
) -> Value {
    Value::Array(
        messages
            .iter()
            .filter_map(|m| match m.role {
                Role::System => Some(serde_json::json!({ "role": "system", "content": m.content })),
                Role::User => Some(serde_json::json!({ "role": "user", "content": m.content })),
                Role::Assistant => {
                    let mut msg = serde_json::json!({ "role": "assistant" });
                    if !m.content.is_empty() {
                        msg["content"] = Value::String(m.content.clone());
                    }
                    let has_thinking_blocks = if replay_reasoning
                        && let Some(blocks) =
                            parse_reasoning_blocks(m.reasoning_blocks_json.as_deref())
                    {
                        msg["thinking_blocks"] = Value::Array(blocks);
                        true
                    } else {
                        false
                    };
                    if !m.tool_calls.is_empty() {
                        if replay_reasoning
                            && !has_thinking_blocks
                            && let Some(reasoning) = m.reasoning.as_deref()
                            && !reasoning.is_empty()
                        {
                            msg["reasoning_content"] = Value::String(reasoning.to_owned());
                        }
                        msg["tool_calls"] = Value::Array(
                            m.tool_calls
                                .iter()
                                .map(|c| {
                                    serde_json::json!({
                                        "id": c.id,
                                        "type": "function",
                                        "function": {
                                            "name": wire_names.to_wire(&c.name),
                                            "arguments": c.args_json,
                                        },
                                    })
                                })
                                .collect(),
                        );
                    }
                    Some(msg)
                }
                Role::Tool => m.tool_call_id.as_ref().map(|id| {
                    let content = if m.blocks.is_empty() {
                        Value::String(m.content.clone())
                    } else {
                        openai_blocks_value(&m.content, &m.blocks)
                    };
                    serde_json::json!({ "role": "tool", "tool_call_id": id, "content": content })
                }),
            })
            .collect(),
    )
}

// --- OpenAI SSE streaming ---------------------------------------------------

struct SseEvent {
    event: String,
    data: Value,
}

/// Incremental SSE frame splitter operating on raw bytes before UTF-8 decoding
/// so multibyte UTF-8 characters split across TCP chunks never corrupt frames.
#[derive(Default)]
struct SseParser {
    buf: Vec<u8>,
    queue: VecDeque<anyhow::Result<SseEvent>>,
}

impl SseParser {
    fn feed(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
        while let Some(end) = find_frame_end(&self.buf) {
            let frame: Vec<u8> = self.buf.drain(..end).collect();
            let decoded = String::from_utf8_lossy(&frame);
            match parse_sse_frame(&decoded) {
                Ok(Some(ev)) => self.queue.push_back(Ok(ev)),
                Ok(None) => {}
                Err(err) => self.queue.push_back(Err(err)),
            }
        }
    }

    fn flush(&mut self, require_frame_end: bool) {
        if !self.buf.is_empty() {
            let frame = std::mem::take(&mut self.buf);
            if require_frame_end {
                // A gateway SSE frame is complete only at its blank line.
                self.queue.push_back(Err(network_error(
                    "gateway stream ended with an incomplete SSE frame",
                )));
                return;
            }
            let decoded = String::from_utf8_lossy(&frame);
            match parse_sse_frame(&decoded) {
                Ok(Some(ev)) => self.queue.push_back(Ok(ev)),
                Ok(None) => {}
                Err(err) => self.queue.push_back(Err(err)),
            }
        }
    }

    fn pop(&mut self) -> Option<anyhow::Result<SseEvent>> {
        self.queue.pop_front()
    }
}

/// Index just past the first blank line (two adjacent CR/LF/CRLF line
/// terminators), or `None` while the frame is still partial.
fn find_frame_end(buf: &[u8]) -> Option<usize> {
    let mut i = 0;
    let mut broke = false;
    while i < buf.len() {
        let next = match buf[i] {
            b'\r' if buf.get(i + 1) == Some(&b'\n') => i + 2,
            b'\r' | b'\n' => i + 1,
            _ => {
                broke = false;
                i += 1;
                continue;
            }
        };
        if broke {
            return Some(next);
        }
        broke = true;
        i = next;
    }
    None
}

fn parse_sse_frame(frame: &str) -> anyhow::Result<Option<SseEvent>> {
    let mut event = String::new();
    let mut data = Vec::new();
    for line in frame.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("data:") {
            data.push(rest.strip_prefix(' ').unwrap_or(rest));
        } else if let Some(rest) = line.strip_prefix("event:") {
            event = rest.trim().to_owned();
        }
    }
    let text = data.join("\n");
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed == "[DONE]" {
        return Ok(Some(SseEvent {
            event: "done".to_owned(),
            data: Value::Null,
        }));
    }
    if trimmed == "null" {
        return Ok(None);
    }
    let data: Value = serde_json::from_str(trimmed)
        .map_err(|err| network_error(format!("malformed SSE JSON frame: {err}")))?;
    if data.is_null() {
        return Ok(None);
    }
    Ok(Some(SseEvent { event, data }))
}

enum OpenThinkingBlock {
    Thinking { thinking: String, signature: String },
    Redacted { data: String },
}

#[derive(Default)]
struct Accumulated {
    response_id: Option<String>,
    text: String,
    reasoning: String,
    open_thinking: BTreeMap<u32, OpenThinkingBlock>,
    tool_calls: Vec<ToolCall>,
    input_tokens: u64,
    output_tokens: u64,
    usage_reported: bool,
    cached_input_tokens: Option<u64>,
    cache_write_tokens: Option<u64>,
    truncated: bool,
    finish_reason: Option<String>,
    open_tools: BTreeMap<u32, ToolCall>,
    next_tool_index: u32,
    last_tool_index: Option<u32>,
}

impl Accumulated {
    fn resolve_tool_index(
        &mut self,
        explicit_index: Option<u32>,
        batch_pos: u32,
        batch_len: usize,
        id: &str,
        name: &str,
    ) -> u32 {
        if let Some(idx) = explicit_index {
            self.next_tool_index = self.next_tool_index.max(idx.saturating_add(1));
            self.last_tool_index = Some(idx);
            return idx;
        }
        if !id.is_empty()
            && let Some((&idx, _)) = self
                .open_tools
                .iter()
                .find(|(_, call)| !call.id.is_empty() && call.id == id)
        {
            self.last_tool_index = Some(idx);
            return idx;
        }
        // Continuation fragments with neither `index` nor `id`/`name` attach
        // to the matching batch slot or the most recently opened tool call.
        if id.is_empty() && name.is_empty() {
            if batch_len > 1 && self.open_tools.contains_key(&batch_pos) {
                self.last_tool_index = Some(batch_pos);
                return batch_pos;
            }
            if let Some(last) = self.last_tool_index {
                return last;
            }
        }
        let idx = if !self.open_tools.contains_key(&batch_pos) && batch_pos >= self.next_tool_index
        {
            batch_pos
        } else {
            self.next_tool_index
        };
        self.next_tool_index = idx.saturating_add(1);
        self.last_tool_index = Some(idx);
        idx
    }

    fn push_args_at(&mut self, block: u32, id: &str, name: &str, args: &str) {
        let call = self.open_tools.entry(block).or_insert_with(|| ToolCall {
            id: String::new(),
            name: String::new(),
            args_json: String::new(),
        });
        if !id.is_empty() {
            call.id = id.to_owned();
        }
        if !name.is_empty() {
            call.name = name.to_owned();
        }
        call.args_json.push_str(args);
    }

    fn has_output(&self) -> bool {
        !self.text.is_empty() || !self.tool_calls.is_empty() || !self.open_tools.is_empty()
    }

    fn close_tools(&mut self) -> anyhow::Result<()> {
        for (position, call) in std::mem::take(&mut self.open_tools) {
            if call.name.trim().is_empty() {
                return Err(ModelFailure {
                    kind: ErrorKind::Network,
                    message: format!(
                        "incomplete tool call at index {position}: missing function name"
                    ),
                    partial_text: (!self.text.is_empty()).then(|| self.text.clone()),
                }
                .into());
            }
            self.tool_calls.push(call);
        }
        Ok(())
    }

    fn push_thinking_blocks(&mut self, blocks: &[Value]) {
        for block in blocks {
            let idx = block
                .get("index")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok())
                .unwrap_or(0);
            match block.get("type").and_then(Value::as_str) {
                Some("thinking") => {
                    let text = block
                        .get("thinking")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let sig = block
                        .get("signature")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if text.is_empty() && sig.is_empty() {
                        continue;
                    }
                    match self.open_thinking.entry(idx) {
                        std::collections::btree_map::Entry::Occupied(mut e) => {
                            if let OpenThinkingBlock::Thinking {
                                thinking,
                                signature,
                            } = e.get_mut()
                            {
                                thinking.push_str(text);
                                signature.push_str(sig);
                            } else {
                                e.insert(OpenThinkingBlock::Thinking {
                                    thinking: text.to_owned(),
                                    signature: sig.to_owned(),
                                });
                            }
                        }
                        std::collections::btree_map::Entry::Vacant(e) => {
                            e.insert(OpenThinkingBlock::Thinking {
                                thinking: text.to_owned(),
                                signature: sig.to_owned(),
                            });
                        }
                    }
                }
                Some("redacted_thinking") => {
                    if let Some(data) = block.get("data").and_then(Value::as_str)
                        && !data.is_empty()
                    {
                        self.open_thinking.insert(
                            idx,
                            OpenThinkingBlock::Redacted {
                                data: data.to_owned(),
                            },
                        );
                    }
                }
                _ => {}
            }
        }
    }

    fn take_reasoning_blocks_json(&mut self) -> Option<String> {
        let mut finalized = Vec::new();
        for (_, block) in std::mem::take(&mut self.open_thinking) {
            match block {
                OpenThinkingBlock::Thinking {
                    thinking,
                    signature,
                } if !signature.is_empty() => {
                    finalized.push(serde_json::json!({
                        "type": "thinking",
                        "thinking": thinking,
                        "signature": signature,
                    }));
                }
                OpenThinkingBlock::Redacted { data } if !data.is_empty() => {
                    finalized.push(serde_json::json!({
                        "type": "redacted_thinking",
                        "data": data,
                    }));
                }
                _ => {}
            }
        }
        (!finalized.is_empty())
            .then(|| serde_json::to_string(&finalized).ok())
            .flatten()
    }

    fn completion(&mut self, fallback_id: Option<&str>) -> anyhow::Result<Completion> {
        self.close_tools()?;
        let id = self
            .response_id
            .take()
            .or_else(|| fallback_id.map(str::to_owned))
            .unwrap_or_default();
        let reasoning_blocks_json = self.take_reasoning_blocks_json();
        Ok(Completion {
            id,
            message: Message {
                role: Role::Assistant,
                content: std::mem::take(&mut self.text),
                blocks: Vec::new(),
                reasoning: (!self.reasoning.is_empty())
                    .then(|| std::mem::take(&mut self.reasoning)),
                reasoning_blocks_json,
                tool_calls: std::mem::take(&mut self.tool_calls),
                tool_call_id: None,
                is_error: false,
            },
            usage: Usage {
                input_tokens: self.input_tokens,
                output_tokens: self.output_tokens,
                cached_input_tokens: self.cached_input_tokens,
            },
        })
    }
}

fn parse_cached_input_tokens(usage: &Value) -> Option<u64> {
    usage
        .pointer("/prompt_tokens_details/cached_tokens")
        .or_else(|| usage.pointer("/prompt_cache_hit_tokens"))
        .or_else(|| usage.pointer("/cached_tokens"))
        .or_else(|| usage.pointer("/cache_read_input_tokens"))
        .and_then(Value::as_u64)
}

enum Mapped {
    Deltas(Vec<ModelDelta>),
    Nothing,
    End(anyhow::Result<()>),
}

fn map_openai_event(event: &str, data: &Value, acc: &mut Accumulated) -> Mapped {
    if event == "done" {
        return Mapped::End(Ok(()));
    }
    if let Some(err) = data.get("error").filter(|e| !e.is_null()) {
        return Mapped::End(Err(anyhow::anyhow!("model error: {err}")));
    }
    if acc.response_id.is_none()
        && let Some(id) = data
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        acc.response_id = Some(id.to_owned());
    }
    let choice = data.get("choices").and_then(|c| c.get(0));
    if let Some(usage) = data
        .get("usage")
        .filter(|u| !u.is_null())
        .or_else(|| choice.and_then(|c| c.get("usage")).filter(|u| !u.is_null()))
    {
        if let Some(input) = usage
            .get("prompt_tokens")
            .or_else(|| usage.get("input_tokens"))
            .and_then(Value::as_u64)
        {
            acc.usage_reported = true;
            acc.input_tokens = input;
        }
        if let Some(output) = usage
            .get("completion_tokens")
            .or_else(|| usage.get("output_tokens"))
            .and_then(Value::as_u64)
        {
            acc.usage_reported = true;
            acc.output_tokens = output;
        }
        if let Some(writes) = usage
            .get("cache_creation_input_tokens")
            .and_then(Value::as_u64)
        {
            acc.cache_write_tokens = Some(writes);
        }
        if let Some(cached) = parse_cached_input_tokens(usage) {
            acc.cached_input_tokens = Some(cached);
        }
    }
    let Some(choice) = choice else {
        return Mapped::Nothing;
    };
    let finish_reason = choice.get("finish_reason").and_then(Value::as_str);
    if let Some(reason) = finish_reason {
        acc.finish_reason = Some(reason.to_owned());
        if reason == "length" {
            acc.truncated = true;
        }
    }
    let block = choice.get("index").and_then(Value::as_u64).unwrap_or(0) as u32;
    let mut deltas = Vec::new();
    if let Some(calls) = choice
        .pointer("/delta/tool_calls")
        .and_then(Value::as_array)
    {
        for (batch_idx, call) in calls.iter().enumerate() {
            let id = call.get("id").and_then(Value::as_str).unwrap_or_default();
            let name = call
                .pointer("/function/name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let args = call
                .pointer("/function/arguments")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if id.is_empty() && name.is_empty() && args.is_empty() {
                continue;
            }
            let explicit_index = call
                .get("index")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok());
            let position =
                acc.resolve_tool_index(explicit_index, batch_idx as u32, calls.len(), id, name);
            acc.push_args_at(position, id, name, args);
            if !args.is_empty() {
                deltas.push(ModelDelta {
                    block: position,
                    kind: ModelDeltaKind::ToolArgs,
                    text: args.to_owned(),
                });
            }
        }
    }
    if let Some(blocks) = choice
        .pointer("/delta/thinking_blocks")
        .or_else(|| choice.pointer("/delta/provider_specific_fields/thinking_blocks"))
        .and_then(Value::as_array)
    {
        acc.push_thinking_blocks(blocks);
    }
    let reasoning = choice
        .pointer("/delta/reasoning_content")
        .or_else(|| choice.pointer("/delta/reasoning"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !reasoning.is_empty() {
        acc.reasoning.push_str(reasoning);
        deltas.push(ModelDelta {
            block,
            kind: ModelDeltaKind::Reasoning,
            text: reasoning.to_owned(),
        });
    }
    let text = choice
        .pointer("/delta/content")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !text.is_empty() {
        acc.text.push_str(text);
        deltas.push(ModelDelta {
            block,
            kind: ModelDeltaKind::Text,
            text: text.to_owned(),
        });
    }
    let refusal = choice
        .pointer("/delta/refusal")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !refusal.is_empty() {
        acc.text.push_str(refusal);
        deltas.push(ModelDelta {
            block,
            kind: ModelDeltaKind::Text,
            text: refusal.to_owned(),
        });
    }
    if let Some(reason @ ("error" | "network_error")) = finish_reason {
        return Mapped::End(Err(ModelFailure {
            kind: ErrorKind::Network,
            message: format!("model stream terminated with finish_reason {reason}"),
            partial_text: (!acc.text.is_empty()).then(|| acc.text.clone()),
        }
        .into()));
    }
    if !deltas.is_empty() {
        return Mapped::Deltas(deltas);
    }
    Mapped::Nothing
}

enum PrimeOutcome {
    Ready,
    EmptyContentFilter,
}

struct OpenAiSseStream {
    bytes: tokio::sync::Mutex<stream::BoxStream<'static, anyhow::Result<Vec<u8>>>>,
    parser: SseParser,
    acc: Accumulated,
    done: bool,
    pending: VecDeque<ModelDelta>,
    error: Option<anyhow::Error>,
    served_model: String,
    header_call_id: Option<String>,
    id_slot: Arc<Mutex<Option<String>>>,
    call_ids: Option<ModelCallIds>,
    synthetic_seq: Option<u64>,
    wire_names: WireToolNames,
    /// Gateway streams are terminal only at a complete `[DONE]` frame.
    gateway: bool,
    saw_done: bool,
}

impl OpenAiSseStream {
    fn new<E>(
        bytes: impl futures::Stream<Item = Result<bytes::Bytes, E>> + Send + 'static,
        served_model: String,
        header_call_id: Option<String>,
        call_ids: Option<ModelCallIds>,
        wire_names: WireToolNames,
    ) -> Self
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        let bytes = bytes
            .map(|chunk| chunk.map(|b| b.to_vec()).map_err(network_error))
            .boxed();
        let initial_id = header_call_id.clone();
        Self {
            bytes: tokio::sync::Mutex::new(bytes),
            parser: SseParser::default(),
            acc: Accumulated::default(),
            done: false,
            pending: VecDeque::new(),
            error: None,
            served_model,
            header_call_id,
            id_slot: Arc::new(Mutex::new(initial_id)),
            call_ids,
            synthetic_seq: None,
            wire_names,
            gateway: false,
            saw_done: false,
        }
    }

    fn map_event(&mut self, event: &SseEvent) -> Mapped {
        if self.gateway
            && event.event != "done"
            && let Some(error) = event.data.get("error").filter(|e| !e.is_null())
        {
            return Mapped::End(Err(ModelFailure {
                kind: ErrorKind::Network,
                message: format!("gateway model stream failed: {error}"),
                partial_text: (!self.acc.text.is_empty()).then(|| self.acc.text.clone()),
            }
            .into()));
        }
        map_openai_event(&event.event, &event.data, &mut self.acc)
    }

    fn id_slot(&self) -> Arc<Mutex<Option<String>>> {
        Arc::clone(&self.id_slot)
    }

    fn set_synthetic_seq(&mut self, seq: u64) {
        self.synthetic_seq = Some(seq);
    }

    fn sync_response_id(&self) {
        let resolved = self
            .acc
            .response_id
            .as_deref()
            .or(self.header_call_id.as_deref())
            .map(str::to_owned);
        *self
            .id_slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = resolved;
    }

    async fn next_event(&mut self) -> Option<SseEvent> {
        loop {
            if let Some(item) = self.parser.pop() {
                match item {
                    Ok(event) => {
                        if event.event == "done" {
                            self.saw_done = true;
                        }
                        return Some(event);
                    }
                    Err(err) => {
                        self.error = Some(err);
                        return None;
                    }
                }
            }
            let bytes = self.bytes.get_mut();
            match bytes.next().await {
                Some(Ok(chunk)) => self.parser.feed(&chunk),
                Some(Err(err)) => {
                    self.error = Some(err);
                    return None;
                }
                None => {
                    self.parser.flush(self.gateway);
                    return match self.parser.pop() {
                        Some(Ok(event)) => {
                            if event.event == "done" {
                                self.saw_done = true;
                            }
                            Some(event)
                        }
                        Some(Err(err)) => {
                            self.error = Some(err);
                            None
                        }
                        None => None,
                    };
                }
            }
        }
    }

    /// Reads until the first delta or stream end so an empty `content_filter`
    /// response can be retried cleanly before handing the stream to the guest.
    async fn prime(&mut self) -> PrimeOutcome {
        while self.pending.is_empty() && !self.done {
            let Some(event) = self.next_event().await else {
                self.done = true;
                break;
            };
            match self.map_event(&event) {
                Mapped::Deltas(deltas) => {
                    self.pending.extend(deltas);
                    break;
                }
                Mapped::Nothing => continue,
                Mapped::End(result) => {
                    self.done = true;
                    if let Err(err) = result {
                        self.error = Some(err);
                    }
                    break;
                }
            }
        }
        if self.done
            && self.error.is_none()
            && !self.acc.has_output()
            && self.acc.finish_reason.as_deref() == Some("content_filter")
        {
            return PrimeOutcome::EmptyContentFilter;
        }
        self.sync_response_id();
        PrimeOutcome::Ready
    }
}

#[async_trait::async_trait]
impl ModelCompletionStream for OpenAiSseStream {
    fn usage_reported(&self) -> bool {
        self.acc.usage_reported
            || self.acc.cached_input_tokens.is_some()
            || self.acc.cache_write_tokens.is_some()
    }

    fn cache_write_tokens(&self) -> Option<u64> {
        self.acc.cache_write_tokens
    }

    fn reported_usage(&self) -> Option<Usage> {
        self.usage_reported().then_some(Usage {
            input_tokens: self.acc.input_tokens,
            output_tokens: self.acc.output_tokens,
            cached_input_tokens: self.acc.cached_input_tokens,
        })
    }

    async fn next_delta(&mut self) -> anyhow::Result<Option<ModelDelta>> {
        loop {
            if let Some(delta) = self.pending.pop_front() {
                return Ok(Some(delta));
            }
            if self.done {
                return Ok(None);
            }
            let Some(event) = self.next_event().await else {
                self.done = true;
                return Ok(None);
            };
            let had_id = self.acc.response_id.is_some();
            let mapped = self.map_event(&event);
            if !had_id && self.acc.response_id.is_some() {
                self.sync_response_id();
            }
            match mapped {
                Mapped::Deltas(deltas) => self.pending.extend(deltas),
                Mapped::Nothing => continue,
                Mapped::End(result) => {
                    self.done = true;
                    if let Err(err) = result {
                        self.error = Some(err);
                        return Ok(None);
                    }
                }
            }
        }
    }

    async fn finish(&mut self) -> anyhow::Result<Completion> {
        if !self.done {
            self.done = true;
            while let Some(event) = self.next_event().await {
                match self.map_event(&event) {
                    Mapped::End(Ok(())) => break,
                    Mapped::End(Err(err)) => {
                        self.error = Some(err);
                        break;
                    }
                    _ => continue,
                }
            }
        }
        self.sync_response_id();
        if let Some(mut err) = self.error.take() {
            if !self.acc.text.is_empty()
                && let Some(failure) = err.downcast_mut::<ModelFailure>()
                && failure.partial_text.is_none()
            {
                failure.partial_text = Some(std::mem::take(&mut self.acc.text));
            }
            return Err(err);
        }
        if self.gateway && !self.saw_done {
            return Err(ModelFailure {
                kind: ErrorKind::Network,
                message: format!(
                    "gateway model {} stream closed before a complete [DONE] frame",
                    self.served_model
                ),
                partial_text: (!self.acc.text.is_empty()).then(|| self.acc.text.clone()),
            }
            .into());
        }
        if self.acc.finish_reason.is_none() {
            return Err(ModelFailure {
                kind: ErrorKind::Network,
                message: format!(
                    "model {} stream ended cleanly without finish_reason",
                    self.served_model
                ),
                partial_text: (!self.acc.text.is_empty()).then(|| self.acc.text.clone()),
            }
            .into());
        }
        if self.acc.truncated {
            return Err(ModelFailure {
                kind: ErrorKind::Truncated,
                message: "model stopped at its output limit".to_owned(),
                partial_text: Some(std::mem::take(&mut self.acc.text)),
            }
            .into());
        }
        let mut completion = self.acc.completion(self.header_call_id.as_deref())?;
        for call in &mut completion.message.tool_calls {
            if let Some(canonical) = self.wire_names.to_canonical(&call.name) {
                call.name = canonical.to_owned();
            }
        }
        if !completion.message.tool_calls.is_empty()
            && let Some(ref call_ids) = self.call_ids
        {
            if !completion.id.is_empty() {
                call_ids.record_tool_calls(
                    ToolCallOrigin::Upstream(completion.id.clone()),
                    &completion.message.tool_calls,
                );
            } else if let Some(seq) = self.synthetic_seq {
                call_ids.record_tool_calls(
                    ToolCallOrigin::Synthetic(seq),
                    &completion.message.tool_calls,
                );
            }
        }
        Ok(completion)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::{get, post};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    fn simple_request(prompt: &str) -> ChatRequest {
        ChatRequest {
            messages: vec![Message {
                role: Role::User,
                content: prompt.to_owned(),
                blocks: Vec::new(),
                reasoning: None,
                reasoning_blocks_json: None,
                tool_calls: Vec::new(),
                tool_call_id: None,
                is_error: false,
            }],
            tools: Vec::new(),
            max_tokens: None,
            tool_choice: molecule_host::hooks::ToolChoice::Auto,
            reasoning_effort: None,
            cache_key: None,
        }
    }

    fn ok_sse(text: &str) -> axum::response::Response {
        let body = format!(
            "data: {{\"choices\":[{{\"delta\":{{\"content\":{:?}}},\"finish_reason\":null}}]}}\n\n\
             data: {{\"choices\":[{{\"delta\":{{}},\"finish_reason\":\"stop\"}}],\"usage\":{{\"prompt_tokens\":10,\"completion_tokens\":2}}}}\n\n\
             data: [DONE]\n\n",
            text
        );
        axum::response::Response::builder()
            .status(StatusCode::OK)
            .header(http::header::CONTENT_TYPE, "text/event-stream")
            .body(axum::body::Body::from(body))
            .unwrap()
    }

    fn fast_timing() -> RetryTiming {
        RetryTiming {
            concurrency_base: Duration::from_millis(5),
            concurrency_max_sleep: Duration::from_millis(20),
            concurrency_max_total: Duration::from_secs(2),
            server_retry_base: Duration::from_millis(5),
        }
    }

    #[tokio::test]
    async fn concurrency_429_burst_retries_and_succeeds_on_primary_without_cooling() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen_models = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_ua = Arc::new(Mutex::new(Vec::<String>::new()));

        let att = attempts.clone();
        let sm = seen_models.clone();
        let sua = seen_ua.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(
                move |headers: http::HeaderMap, axum::Json(body): axum::Json<Value>| {
                    let att = att.clone();
                    let sm = sm.clone();
                    let sua = sua.clone();
                    async move {
                        let model = body["model"].as_str().unwrap().to_owned();
                        sm.lock().unwrap().push(model);
                        if let Some(ua) = headers
                            .get(http::header::USER_AGENT)
                            .and_then(|v| v.to_str().ok())
                        {
                            sua.lock().unwrap().push(ua.to_owned());
                        }
                        let n = att.fetch_add(1, SeqCst);
                        if n < 3 {
                            return (
                                StatusCode::TOO_MANY_REQUESTS,
                                [(http::header::RETRY_AFTER, "0")],
                                axum::Json(json!({
                                    "error": {
                                        "message": "max_parallel_requests reached: all slots in use",
                                        "rate_limit_kind": "concurrency"
                                    }
                                })),
                            )
                                .into_response();
                        }
                        ok_sse("primary-ok")
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cooldowns = Arc::new(ModelCooldowns::new());
        let metrics = Arc::new(RunnerMetrics::new());
        let served = ServedModelTracker::new();
        let mut fallbacks = BTreeMap::new();
        fallbacks.insert("moira/frontier".to_owned(), vec!["moira/strong".to_owned()]);

        let provider = ResilientOpenAiProvider::new(ProviderConfig {
            gateway: false,
            client: build_model_client().unwrap(),
            upstream_base: base.clone(),
            primary_model: "moira/frontier".to_owned(),
            api_key: "sk-org-a".to_owned(),
            org: "seven30".to_owned(),
            temperature: Some(0.2),
            fallbacks,
            cooldowns: cooldowns.clone(),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 131_072,
            deadline: Instant::now() + Duration::from_secs(30),
            metrics: metrics.clone(),
            served: served.clone(),
            call_ids: ModelCallIds::new(),
            timing: fast_timing(),
        });

        let mut stream = provider.complete(simple_request("hi")).await.unwrap();
        while stream.next_delta().await.unwrap().is_some() {}
        let done = stream.finish().await.unwrap();
        assert_eq!(done.message.content, "primary-ok");

        // All 4 attempts stayed on primary (never burned fallback) and set no cooldown.
        assert_eq!(
            *seen_models.lock().unwrap(),
            vec![
                "moira/frontier",
                "moira/frontier",
                "moira/frontier",
                "moira/frontier"
            ]
        );
        assert!(
            cooldowns
                .active_until(&base, &scope_hash("seven30", "sk-org-a"), "moira/frontier")
                .is_none(),
            "concurrency 429 must never cool the tier"
        );
        assert_eq!(
            served.latest(),
            Some(ServedModelInfo {
                requested: "moira/frontier".to_owned(),
                served: "moira/frontier".to_owned(),
                was_fallback: false,
            })
        );
        assert!(
            seen_ua
                .lock()
                .unwrap()
                .iter()
                .all(|ua| ua == MODEL_USER_AGENT),
            "every outbound request must carry daimyo-molecule User-Agent"
        );
        assert_eq!(
            metrics
                .model_retries_total
                .with_label_values(&["concurrency_429"])
                .get(),
            3
        );
        server.abort();
    }

    #[tokio::test]
    async fn tier_exhausted_sets_shared_cooldown_and_skips_primary_on_next_turn() {
        let seen_models = Arc::new(Mutex::new(Vec::<String>::new()));
        let sm = seen_models.clone();
        let reset = (Utc::now() + chrono::TimeDelta::minutes(5)).to_rfc3339();
        let reset_c = reset.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |axum::Json(body): axum::Json<Value>| {
                let sm = sm.clone();
                let reset = reset_c.clone();
                async move {
                    let model = body["model"].as_str().unwrap().to_owned();
                    sm.lock().unwrap().push(model.clone());
                    if model == "moira/strong" {
                        return (
                            StatusCode::TOO_MANY_REQUESTS,
                            axum::Json(json!({
                                "error": {
                                    "type": "tier_exhausted",
                                    "message": "tier_exhausted: all accounts on moira/strong exhausted",
                                    "earliest_reset": reset
                                }
                            })),
                        )
                            .into_response();
                    }
                    ok_sse("balanced-ok")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cooldowns = Arc::new(ModelCooldowns::new());
        let metrics = Arc::new(RunnerMetrics::new());
        let mut fallbacks = BTreeMap::new();
        fallbacks.insert("moira/strong".to_owned(), vec!["moira/balanced".to_owned()]);

        // Turn 1 (org A): hits tier_exhausted on moira/strong, fails over to moira/balanced.
        let served1 = ServedModelTracker::new();
        let p1 = ResilientOpenAiProvider::new(ProviderConfig {
            gateway: false,
            client: build_model_client().unwrap(),
            upstream_base: base.clone(),
            primary_model: "moira/strong".to_owned(),
            api_key: "sk-org-a".to_owned(),
            org: "personal".to_owned(),
            temperature: None,
            fallbacks: fallbacks.clone(),
            cooldowns: cooldowns.clone(),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 200_000,
            deadline: Instant::now() + Duration::from_secs(30),
            metrics: metrics.clone(),
            served: served1.clone(),
            call_ids: ModelCallIds::new(),
            timing: fast_timing(),
        });
        let mut s1 = p1.complete(simple_request("turn 1")).await.unwrap();
        while s1.next_delta().await.unwrap().is_some() {}
        assert_eq!(s1.finish().await.unwrap().message.content, "balanced-ok");
        assert_eq!(
            served1.latest(),
            Some(ServedModelInfo {
                requested: "moira/strong".to_owned(),
                served: "moira/balanced".to_owned(),
                was_fallback: true,
            })
        );

        // Turn 2 (org B): skips cooled shared tier moira/strong and dispatches directly to moira/balanced!
        let served2 = ServedModelTracker::new();
        let p2 = ResilientOpenAiProvider::new(ProviderConfig {
            gateway: false,
            client: build_model_client().unwrap(),
            upstream_base: base.clone(),
            primary_model: "moira/strong".to_owned(),
            api_key: "sk-org-b".to_owned(),
            org: "seven30".to_owned(),
            temperature: None,
            fallbacks,
            cooldowns: cooldowns.clone(),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 200_000,
            deadline: Instant::now() + Duration::from_secs(30),
            metrics: metrics.clone(),
            served: served2.clone(),
            call_ids: ModelCallIds::new(),
            timing: fast_timing(),
        });
        let mut s2 = p2.complete(simple_request("turn 2")).await.unwrap();
        while s2.next_delta().await.unwrap().is_some() {}
        assert_eq!(s2.finish().await.unwrap().message.content, "balanced-ok");
        assert_eq!(
            served2.latest(),
            Some(ServedModelInfo {
                requested: "moira/strong".to_owned(),
                served: "moira/balanced".to_owned(),
                was_fallback: true,
            })
        );

        assert_eq!(
            *seen_models.lock().unwrap(),
            vec!["moira/strong", "moira/balanced", "moira/balanced"]
        );
        server.abort();
    }

    #[tokio::test]
    async fn org_scoped_429_does_not_cool_another_org() {
        let seen = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let seen_c = seen.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(
                move |headers: http::HeaderMap, axum::Json(body): axum::Json<Value>| {
                    let seen = seen_c.clone();
                    async move {
                        let auth = headers
                            .get(http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        let model = body["model"].as_str().unwrap().to_owned();
                        seen.lock().unwrap().push((auth.clone(), model.clone()));
                        if auth == "Bearer sk-org-a" && model == "moira/strong" {
                            return (
                                StatusCode::TOO_MANY_REQUESTS,
                                [("x-ratelimit-scope", "org"), ("retry-after", "120")],
                                axum::Json(json!({
                                    "error": {
                                        "type": "rate_limit_exceeded",
                                        "message": "org key rate limit exceeded"
                                    }
                                })),
                            )
                                .into_response();
                        }
                        ok_sse("ok")
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cooldowns = Arc::new(ModelCooldowns::new());
        let metrics = Arc::new(RunnerMetrics::new());
        let mut fallbacks = BTreeMap::new();
        fallbacks.insert("moira/strong".to_owned(), vec!["moira/balanced".to_owned()]);

        // Org A gets org-scoped 429 on moira/strong and fails over.
        let p_a = ResilientOpenAiProvider::new(ProviderConfig {
            gateway: false,
            client: build_model_client().unwrap(),
            upstream_base: base.clone(),
            primary_model: "moira/strong".to_owned(),
            api_key: "sk-org-a".to_owned(),
            org: "org-a".to_owned(),
            temperature: None,
            fallbacks: fallbacks.clone(),
            cooldowns: cooldowns.clone(),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 200_000,
            deadline: Instant::now() + Duration::from_secs(30),
            metrics: metrics.clone(),
            served: ServedModelTracker::new(),
            call_ids: ModelCallIds::new(),
            timing: fast_timing(),
        });
        let mut s_a = p_a.complete(simple_request("a")).await.unwrap();
        while s_a.next_delta().await.unwrap().is_some() {}
        s_a.finish().await.unwrap();

        // Org B MUST still dispatch directly to moira/strong!
        let served_b = ServedModelTracker::new();
        let p_b = ResilientOpenAiProvider::new(ProviderConfig {
            gateway: false,
            client: build_model_client().unwrap(),
            upstream_base: base.clone(),
            primary_model: "moira/strong".to_owned(),
            api_key: "sk-org-b".to_owned(),
            org: "org-b".to_owned(),
            temperature: None,
            fallbacks,
            cooldowns: cooldowns.clone(),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 200_000,
            deadline: Instant::now() + Duration::from_secs(30),
            metrics,
            served: served_b.clone(),
            call_ids: ModelCallIds::new(),
            timing: fast_timing(),
        });
        let mut s_b = p_b.complete(simple_request("b")).await.unwrap();
        while s_b.next_delta().await.unwrap().is_some() {}
        s_b.finish().await.unwrap();

        assert_eq!(
            served_b.latest(),
            Some(ServedModelInfo {
                requested: "moira/strong".to_owned(),
                served: "moira/strong".to_owned(),
                was_fallback: false,
            })
        );
        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                ("Bearer sk-org-a".to_owned(), "moira/strong".to_owned()),
                ("Bearer sk-org-a".to_owned(), "moira/balanced".to_owned()),
                ("Bearer sk-org-b".to_owned(), "moira/strong".to_owned()),
            ]
        );
        server.abort();
    }

    #[tokio::test]
    async fn fallback_with_smaller_context_window_triggers_overflow_instead_of_oversized_dispatch()
    {
        #[derive(Clone, Default)]
        struct Seen(Arc<Mutex<Vec<String>>>);

        let seen = Seen::default();
        let app = Router::new()
            .route(
                "/v1/models",
                get(|| async {
                    axum::Json(json!({
                        "data": [
                            { "id": "moira/large", "max_input_tokens": 200000 },
                            { "id": "moira/tiny", "max_input_tokens": 100 }
                        ]
                    }))
                }),
            )
            .route(
                "/v1/chat/completions",
                post(
                    |State(seen): State<Seen>, axum::Json(body): axum::Json<Value>| async move {
                        let model = body["model"].as_str().unwrap().to_owned();
                        seen.0.lock().unwrap().push(model.clone());
                        (
                            StatusCode::TOO_MANY_REQUESTS,
                            axum::Json(json!({ "error": { "type": "tier_exhausted" } })),
                        )
                            .into_response()
                    },
                ),
            )
            .with_state(seen.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut fallbacks = BTreeMap::new();
        fallbacks.insert("moira/large".to_owned(), vec!["moira/tiny".to_owned()]);
        let provider = ResilientOpenAiProvider::new(ProviderConfig {
            gateway: false,
            client: build_model_client().unwrap(),
            upstream_base: base,
            primary_model: "moira/large".to_owned(),
            api_key: "sk-1".to_owned(),
            org: "personal".to_owned(),
            temperature: None,
            fallbacks,
            cooldowns: Arc::new(ModelCooldowns::new()),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 131_072,
            deadline: Instant::now() + Duration::from_secs(30),
            metrics: Arc::new(RunnerMetrics::new()),
            served: ServedModelTracker::new(),
            call_ids: ModelCallIds::new(),
            timing: fast_timing(),
        });

        // 2,000 chars ~= 500 tokens > moira/tiny's 100 token window.
        let err = provider
            .complete(simple_request(&"x".repeat(2_000)))
            .await
            .err()
            .expect("must fail with Overflow");
        let failure = err
            .downcast_ref::<ModelFailure>()
            .expect("ModelFailure error");
        assert_eq!(failure.kind, ErrorKind::Overflow);
        // Never dispatched to moira/tiny!
        assert_eq!(*seen.0.lock().unwrap(), vec!["moira/large"]);
        server.abort();
    }

    #[tokio::test]
    async fn role_chains_with_identical_first_choice_fail_over_independently() {
        use crate::harness::HarnessDoc;
        let doc = HarnessDoc::from_bundle(&json!({"harness":{"kind":"molecule","model":"shared","models":{"compaction":"shared","subagent":"worker"},"fallbackModels":["main-backup"],"roleFallbacks":{"compaction":["summary-backup"]}}})).unwrap();
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let log = seen.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |axum::Json(body): axum::Json<Value>| {
                let log = log.clone();
                async move {
                    let model = body["model"].as_str().unwrap();
                    log.lock().unwrap().push(model.into());
                    if model == "shared" {
                        return (StatusCode::SERVICE_UNAVAILABLE, "overloaded").into_response();
                    }
                    ok_sse(model)
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for (role, route, expected) in [
            ("primary", None, "main-backup"),
            (
                "compaction",
                doc.models.compaction.as_ref(),
                "summary-backup",
            ),
            ("subagent", doc.models.subagent.as_ref(), "worker"),
            ("subagent", None, "main-backup"),
        ] {
            let (model, backups) =
                doc.secondary_chain(role, route, &doc.model, &doc.fallback_models);
            let provider = test_provider(
                base.clone(),
                model,
                backups.iter().map(String::as_str).collect(),
            );
            let mut stream = provider.complete(simple_request("hello")).await.unwrap();
            assert_eq!(stream.finish().await.unwrap().message.content, expected);
        }
        assert_eq!(
            *seen.lock().unwrap(),
            [
                "shared",
                "shared",
                "main-backup",
                "shared",
                "shared",
                "summary-backup",
                "worker",
                "shared",
                "shared",
                "main-backup"
            ]
        );
        server.abort();
    }

    #[tokio::test]
    async fn gateway_errors_leave_cooldowns_and_retry_metrics_untouched() {
        for status in [429, 402, 503, 529] {
            let app = Router::new().route(
                "/v1/chat/completions",
                post(move || async move {
                    (
                        StatusCode::from_u16(status).unwrap(),
                        [("retry-after", "30")],
                        "{\"error\":{\"type\":\"quota\",\"code\":\"allowance/expired\"}}",
                    )
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}/v1", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            let cooldowns = Arc::new(ModelCooldowns::new());
            let metrics = Arc::new(RunnerMetrics::new());
            let provider = ResilientOpenAiProvider::new(ProviderConfig {
                gateway: true,
                client: build_model_client().unwrap(),
                upstream_base: base,
                primary_model: "tier/strong".to_owned(),
                api_key: "tok-test".to_owned(),
                org: "personal".to_owned(),
                temperature: None,
                fallbacks: [("tier/strong".to_owned(), vec!["tier/balanced".to_owned()])].into(),
                cooldowns: cooldowns.clone(),
                model_limits: Arc::new(ModelLimitsCache::new()),
                primary_context_window: 200_000,
                default_context_window: 200_000,
                deadline: Instant::now() + Duration::from_secs(30),
                metrics: metrics.clone(),
                served: ServedModelTracker::new(),
                call_ids: ModelCallIds::new(),
                timing: fast_timing(),
            });
            let error = match provider.complete(simple_request("hi")).await {
                Ok(_) => panic!("gateway error status {status} unexpectedly succeeded"),
                Err(error) => error,
            };
            assert!(error.to_string().contains("allowance/expired"));
            assert!(
                cooldowns.entries.lock().unwrap().is_empty(),
                "status {status}"
            );
            for reason in [
                "concurrency_429",
                "server_error",
                "transport",
                "content_filter",
            ] {
                assert_eq!(
                    metrics
                        .model_retries_total
                        .with_label_values(&[reason])
                        .get(),
                    0,
                    "status {status} recorded {reason}"
                );
            }
            server.abort();
        }
    }

    #[tokio::test]
    async fn gateway_model_allowlist_denies_disallowed_and_allows_permitted_alias() {
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let seen = seen.clone();
                async move {
                    seen.fetch_add(1, SeqCst);
                    ok_sse("ok")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let file = daimyo_types::grants::GrantsFile::new(
            daimyo_types::workload::Workload::Session(
                daimyo_types::ids::SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
            ),
            vec![daimyo_types::grants::IssuedGrant::Model {
                name: "gw".into(),
                token: daimyo_types::grants::SecretString::new("tok-gw"),
                upstream: base.parse().unwrap(),
                fallbacks: Default::default(),
                gateway: true,
                models: vec!["tier/balanced".into()],
            }],
        );
        let grants = Arc::new(crate::grants::GrantsCell::new(file));
        let make_provider = |alias: &str, secondary: bool| {
            ResilientOpenAiProvider::new(ProviderConfig {
                gateway: true,
                client: build_model_client().unwrap(),
                upstream_base: base.clone(),
                primary_model: alias.to_owned(),
                api_key: "tok-gw".to_owned(),
                org: "personal".to_owned(),
                temperature: None,
                fallbacks: BTreeMap::new(),
                cooldowns: Arc::new(ModelCooldowns::new()),
                model_limits: Arc::new(ModelLimitsCache::new()),
                primary_context_window: 200_000,
                default_context_window: 200_000,
                deadline: Instant::now() + Duration::from_secs(30),
                metrics: Arc::new(RunnerMetrics::new()),
                served: ServedModelTracker::new(),
                call_ids: ModelCallIds::new(),
                timing: fast_timing(),
            })
            .with_grants(grants.clone(), BTreeMap::new(), secondary)
        };

        let denied = match make_provider("tier/strong", false)
            .complete(simple_request("hi"))
            .await
        {
            Ok(_) => panic!("disallowed primary model must fail"),
            Err(error) => error,
        };
        assert!(
            denied
                .to_string()
                .contains("not permitted by this gateway grant"),
            "{denied}"
        );
        let denied_secondary = match make_provider("tier/strong", true)
            .complete(simple_request("hi"))
            .await
        {
            Ok(_) => panic!("disallowed secondary model must fail"),
            Err(error) => error,
        };
        assert!(
            denied_secondary
                .to_string()
                .contains("not permitted by this gateway grant"),
            "{denied_secondary}"
        );
        assert_eq!(requests.load(SeqCst), 0);

        let mut stream = make_provider("tier/balanced", false)
            .complete(simple_request("hi"))
            .await
            .expect("allowed model succeeds");
        assert_eq!(stream.finish().await.unwrap().message.content, "ok");
        assert_eq!(requests.load(SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn server_503_retries_once_then_fails_over() {
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_c = seen.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |axum::Json(body): axum::Json<Value>| {
                let seen = seen_c.clone();
                async move {
                    let model = body["model"].as_str().unwrap().to_owned();
                    seen.lock().unwrap().push(model.clone());
                    if model == "moira/strong" {
                        return (StatusCode::SERVICE_UNAVAILABLE, "overloaded").into_response();
                    }
                    ok_sse("fallback-ok")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let metrics = Arc::new(RunnerMetrics::new());
        let mut fallbacks = BTreeMap::new();
        fallbacks.insert("moira/strong".to_owned(), vec!["moira/balanced".to_owned()]);
        let provider = ResilientOpenAiProvider::new(ProviderConfig {
            gateway: false,
            client: build_model_client().unwrap(),
            upstream_base: base,
            primary_model: "moira/strong".to_owned(),
            api_key: "sk-1".to_owned(),
            org: "personal".to_owned(),
            temperature: None,
            fallbacks,
            cooldowns: Arc::new(ModelCooldowns::new()),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 200_000,
            deadline: Instant::now() + Duration::from_secs(30),
            metrics: metrics.clone(),
            served: ServedModelTracker::new(),
            call_ids: ModelCallIds::new(),
            timing: fast_timing(),
        });

        let mut stream = provider.complete(simple_request("hi")).await.unwrap();
        while stream.next_delta().await.unwrap().is_some() {}
        assert_eq!(
            stream.finish().await.unwrap().message.content,
            "fallback-ok"
        );
        // Primary attempted twice (initial + 1x retry), then failed over once to fallback.
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["moira/strong", "moira/strong", "moira/balanced"]
        );
        assert_eq!(
            metrics
                .model_retries_total
                .with_label_values(&["server_error"])
                .get(),
            1
        );
        server.abort();
    }

    fn test_provider(base: String, primary: &str, fallbacks: Vec<&str>) -> ResilientOpenAiProvider {
        let mut fb_map = BTreeMap::new();
        if !fallbacks.is_empty() {
            fb_map.insert(
                primary.to_owned(),
                fallbacks.into_iter().map(str::to_owned).collect(),
            );
        }
        ResilientOpenAiProvider::new(ProviderConfig {
            gateway: false,
            client: build_model_client().unwrap(),
            upstream_base: base,
            primary_model: primary.to_owned(),
            api_key: "sk-test".to_owned(),
            org: "personal".to_owned(),
            temperature: None,
            fallbacks: fb_map,
            cooldowns: Arc::new(ModelCooldowns::new()),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 200_000,
            deadline: Instant::now() + Duration::from_secs(30),
            metrics: Arc::new(RunnerMetrics::new()),
            served: ServedModelTracker::new(),
            call_ids: ModelCallIds::new(),
            timing: fast_timing(),
        })
    }

    fn sse_stream_from_chunks(chunks: Vec<Vec<u8>>) -> OpenAiSseStream {
        let byte_stream = stream::iter(
            chunks
                .into_iter()
                .map(|c| Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(c))),
        );
        OpenAiSseStream::new(
            byte_stream,
            "test-model".to_owned(),
            None,
            None,
            WireToolNames::default(),
        )
    }

    #[tokio::test]
    async fn sse_split_multibyte_utf8_across_chunks_decodes_cleanly() {
        // 🦀 is 4 UTF-8 bytes: F0 9F A6 80; split 2+2 across TCP chunks.
        let frame = "data: {\"choices\":[{\"delta\":{\"content\":\"hi 🦀!\"},\"finish_reason\":\"stop\"}]}\r\n\r\ndata: [DONE]\r\n\r\n";
        let raw = frame.as_bytes();
        let emoji_pos = raw.windows(4).position(|w| w == "🦀".as_bytes()).unwrap();
        let split_at = emoji_pos + 2;
        let mut stream =
            sse_stream_from_chunks(vec![raw[..split_at].to_vec(), raw[split_at..].to_vec()]);

        let mut seen = String::new();
        while let Some(delta) = stream.next_delta().await.unwrap() {
            if delta.kind == ModelDeltaKind::Text {
                seen.push_str(&delta.text);
            }
        }
        let completion = stream.finish().await.unwrap();
        assert_eq!(seen, "hi 🦀!");
        assert_eq!(completion.message.content, "hi 🦀!");
        assert!(!completion.message.content.contains('\u{FFFD}'));
    }

    #[tokio::test]
    async fn sse_ignores_keepalives_and_errors_on_malformed_json() {
        // Valid stream with comment keepalive, blank lines, and `data: null`.
        let valid_chunks = vec![
            b": keepalive\n\n\n\ndata: null\n\ndata:   \n\n".to_vec(),
            b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n"
                .to_vec(),
            b"data: [DONE]\n\n".to_vec(),
        ];
        let mut ok_stream = sse_stream_from_chunks(valid_chunks);
        while ok_stream.next_delta().await.unwrap().is_some() {}
        assert_eq!(ok_stream.finish().await.unwrap().message.content, "ok");

        // Malformed non-keepalive JSON in `data:` must fail as ErrorKind::Network.
        let bad_chunks = vec![
            b"data: {\"choices\":[{\"delta\":{\"content\":\"part\"},\"finish_reason\":null}]}\n\n"
                .to_vec(),
            b"data: {\"choices\":[broken\n\n".to_vec(),
        ];
        let mut bad_stream = sse_stream_from_chunks(bad_chunks);
        while bad_stream.next_delta().await.unwrap().is_some() {}
        let err = bad_stream.finish().await.unwrap_err();
        let failure = err
            .downcast_ref::<ModelFailure>()
            .expect("expected ModelFailure");
        assert_eq!(failure.kind, ErrorKind::Network);
        assert_eq!(failure.partial_text.as_deref(), Some("part"));
    }

    #[test]
    fn build_request_body_serializes_tool_choice_and_empty_tools_guard() {
        let provider = test_provider(
            "http://127.0.0.1:4000/v1".to_owned(),
            "moira/strong",
            vec![],
        );
        let tool = ToolSpec {
            name: "read_file".to_owned(),
            title: None,
            description: "Read a file".to_owned(),
            parameters_json: r#"{"type":"object"}"#.to_owned(),
            output_schema_json: None,
            annotations_json: None,
        };

        // ToolChoice::None with tools -> emits "tool_choice": "none".
        let mut req_none = simple_request("wrap up");
        req_none.tools = vec![tool.clone()];
        req_none.tool_choice = ToolChoice::None;
        let body_none = provider.build_request_body("moira/strong", &req_none);
        assert!(body_none.get("tools").is_some());
        assert_eq!(body_none["tool_choice"], json!("none"));

        // ToolChoice::Auto with tools -> emits tools and omits default tool_choice.
        let mut req_auto = simple_request("go");
        req_auto.tools = vec![tool];
        req_auto.tool_choice = ToolChoice::Auto;
        let body_auto = provider.build_request_body("moira/strong", &req_auto);
        assert!(body_auto.get("tools").is_some());
        assert!(body_auto.get("tool_choice").is_none());

        // Empty tools WITHOUT tool history -> omits "tools".
        let req_plain = simple_request("hello");
        let body_plain = provider.build_request_body("moira/strong", &req_plain);
        assert!(body_plain.get("tools").is_none());

        // Empty tools WITH tool history -> explicitly emits "tools": [].
        let mut req_hist = simple_request("summarize");
        req_hist.messages.push(Message {
            role: Role::Assistant,
            content: String::new(),
            blocks: Vec::new(),
            reasoning: None,
            reasoning_blocks_json: None,
            tool_calls: vec![ToolCall {
                id: "call_1".to_owned(),
                name: "read_file".to_owned(),
                args_json: r#"{"path":"a"}"#.to_owned(),
            }],
            tool_call_id: None,
            is_error: false,
        });
        req_hist.messages.push(Message {
            role: Role::Tool,
            content: "contents".to_owned(),
            blocks: Vec::new(),
            reasoning: None,
            reasoning_blocks_json: None,
            tool_calls: Vec::new(),
            tool_call_id: Some("call_1".to_owned()),
            is_error: false,
        });
        let body_hist = provider.build_request_body("moira/strong", &req_hist);
        assert_eq!(body_hist["tools"], json!([]));
    }

    #[tokio::test]
    async fn missing_tool_call_index_does_not_collide_and_nameless_call_fails_finish() {
        // Two parallel tool calls without `index` (across separate chunks + continuation by id).
        let chunks = vec![
            b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"id\":\"c1\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"a\\\":\"}}]},\"finish_reason\":null}]}\n\n".to_vec(),
            b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"id\":\"c2\",\"function\":{\"name\":\"write\",\"arguments\":\"{\\\"b\\\":2}\"}}]},\"finish_reason\":null}]}\n\n".to_vec(),
            b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"id\":\"c1\",\"function\":{\"arguments\":\"1}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n".to_vec(),
            b"data: [DONE]\n\n".to_vec(),
        ];
        let mut stream = sse_stream_from_chunks(chunks);
        while stream.next_delta().await.unwrap().is_some() {}
        let completion = stream.finish().await.unwrap();
        assert_eq!(completion.message.tool_calls.len(), 2);
        assert_eq!(completion.message.tool_calls[0].id, "c1");
        assert_eq!(completion.message.tool_calls[0].name, "read");
        assert_eq!(completion.message.tool_calls[0].args_json, r#"{"a":1}"#);
        assert_eq!(completion.message.tool_calls[1].id, "c2");
        assert_eq!(completion.message.tool_calls[1].name, "write");
        assert_eq!(completion.message.tool_calls[1].args_json, r#"{"b":2}"#);

        // Same-chunk parallel calls with no `index`.
        let same_chunk = vec![
            b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"id\":\"p1\",\"function\":{\"name\":\"foo\",\"arguments\":\"{}\"}},{\"id\":\"p2\",\"function\":{\"name\":\"bar\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n".to_vec(),
            b"data: [DONE]\n\n".to_vec(),
        ];
        let mut stream2 = sse_stream_from_chunks(same_chunk);
        while stream2.next_delta().await.unwrap().is_some() {}
        let comp2 = stream2.finish().await.unwrap();
        assert_eq!(comp2.message.tool_calls.len(), 2);
        assert_eq!(comp2.message.tool_calls[0].name, "foo");
        assert_eq!(comp2.message.tool_calls[1].name, "bar");

        // Nameless tool call must NOT invent `"tool"`; must fail finish() as ErrorKind::Network.
        let nameless = vec![
            b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"bad1\",\"function\":{\"arguments\":\"{\\\"x\\\":1}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n".to_vec(),
            b"data: [DONE]\n\n".to_vec(),
        ];
        let mut bad_stream = sse_stream_from_chunks(nameless);
        while bad_stream.next_delta().await.unwrap().is_some() {}
        let err = bad_stream.finish().await.unwrap_err();
        let failure = err
            .downcast_ref::<ModelFailure>()
            .expect("expected ModelFailure");
        assert_eq!(failure.kind, ErrorKind::Network);
        assert!(failure.message.contains("missing function name"));
    }

    #[tokio::test]
    async fn finish_reason_error_and_delta_refusal_handled_properly() {
        for reason in ["error", "network_error"] {
            let payload = format!(
                "data: {{\"choices\":[{{\"delta\":{{\"content\":\"partial\"}},\"finish_reason\":{reason:?}}}]}}\n\n\
                 data: [DONE]\n\n"
            );
            let mut stream = sse_stream_from_chunks(vec![payload.into_bytes()]);
            while stream.next_delta().await.unwrap().is_some() {}
            let err = stream.finish().await.unwrap_err();
            let failure = err
                .downcast_ref::<ModelFailure>()
                .expect("expected ModelFailure");
            assert_eq!(failure.kind, ErrorKind::Network);
            assert_eq!(failure.partial_text.as_deref(), Some("partial"));
        }

        // delta.refusal surfaces into visible assistant text.
        let refusal = b"data: {\"choices\":[{\"delta\":{\"refusal\":\"Cannot comply.\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
        let mut stream = sse_stream_from_chunks(vec![refusal.to_vec()]);
        let mut text_deltas = Vec::new();
        while let Some(delta) = stream.next_delta().await.unwrap() {
            if delta.kind == ModelDeltaKind::Text {
                text_deltas.push(delta.text);
            }
        }
        let done = stream.finish().await.unwrap();
        assert_eq!(text_deltas, vec!["Cannot comply."]);
        assert_eq!(done.message.content, "Cannot comply.");
    }

    #[tokio::test]
    async fn usage_survives_a_truncated_stream_and_missing_usage_stays_unknown() {
        let frame = r#"{"choices":[{"delta":{"content":"a"},"finish_reason":"length"}],"usage":{"prompt_tokens":13,"completion_tokens":0,"cache_creation_input_tokens":4}}"#;
        let mut stream = sse_stream_from_chunks(vec![
            format!("data: {frame}\n\ndata: [DONE]\n\n").into_bytes(),
        ]);
        assert!(stream.reported_usage().is_none());
        assert!(stream.finish().await.is_err());
        assert_eq!(stream.reported_usage().unwrap().input_tokens, 13);
        assert_eq!(stream.cache_write_tokens(), Some(4));
    }

    #[tokio::test]
    async fn usage_parses_multi_provider_cached_tokens_and_choice_usage() {
        let cases = [
            (
                "openai",
                r#"{"choices":[{"delta":{"content":"a"},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":10,"prompt_tokens_details":{"cached_tokens":80}}}"#,
                100,
                10,
                Some(80),
            ),
            (
                "deepseek",
                r#"{"choices":[{"delta":{"content":"a"},"finish_reason":"stop"}],"usage":{"prompt_tokens":200,"completion_tokens":20,"prompt_cache_hit_tokens":150}}"#,
                200,
                20,
                Some(150),
            ),
            (
                "zai",
                r#"{"choices":[{"delta":{"content":"a"},"finish_reason":"stop"}],"usage":{"prompt_tokens":300,"completion_tokens":30,"cached_tokens":250}}"#,
                300,
                30,
                Some(250),
            ),
            (
                "anthropic_proxy",
                r#"{"choices":[{"delta":{"content":"a"},"finish_reason":"stop"}],"usage":{"prompt_tokens":400,"completion_tokens":40,"cache_read_input_tokens":350}}"#,
                400,
                40,
                Some(350),
            ),
            (
                "moonshot_choice_usage",
                r#"{"choices":[{"delta":{"content":"a"},"finish_reason":"stop","usage":{"prompt_tokens":500,"completion_tokens":50,"cached_tokens":450}}]}"#,
                500,
                50,
                Some(450),
            ),
        ];

        for (label, json_frame, want_in, want_out, want_cached) in cases {
            let body = format!("data: {json_frame}\n\ndata: [DONE]\n\n");
            let mut stream = sse_stream_from_chunks(vec![body.into_bytes()]);
            while stream.next_delta().await.unwrap().is_some() {}
            let done = stream.finish().await.unwrap();
            assert_eq!(done.usage.input_tokens, want_in, "{label}");
            assert_eq!(done.usage.output_tokens, want_out, "{label}");
            assert_eq!(done.usage.cached_input_tokens, want_cached, "{label}");
        }
    }

    #[test]
    fn http_402_and_overflow_classification_rules() {
        // 402 is quota/billing (scoped Quota429), NEVER AuthError.
        assert_eq!(
            classify_http_error(
                402,
                "moira/strong",
                None,
                None,
                None,
                "insufficient credits"
            ),
            ErrorAction::Quota429 {
                cooldown: DEFAULT_QUOTA_COOLDOWN,
                shared: false,
            }
        );
        assert_eq!(
            classify_http_error(
                402,
                "moira/strong",
                None,
                None,
                Some(Duration::from_secs(120)),
                "payment required"
            ),
            ErrorAction::Quota429 {
                cooldown: Duration::from_secs(120),
                shared: false,
            }
        );
        // 401 and 403 remain AuthError.
        assert_eq!(
            classify_http_error(401, "moira/strong", None, None, None, "invalid api key"),
            ErrorAction::AuthError
        );
        assert_eq!(
            classify_http_error(403, "moira/strong", None, None, None, "forbidden"),
            ErrorAction::AuthError
        );

        // HTTP 429 is NEVER Overflow even if body mentions tokens or length.
        for body in [
            "too many tokens",
            "Rate limit reached: tokens per min exceeded, please wait",
            "rate_limit: maximum context length reached",
        ] {
            let action = classify_http_error(429, "moira/strong", None, None, None, body);
            assert!(
                matches!(action, ErrorAction::Quota429 { .. }),
                "429 body `{body}` must not be Overflow, got {action:?}"
            );
        }

        // Non-429 rate-limit/TPM prose is also excluded from Overflow.
        assert_eq!(
            classify_http_error(
                400,
                "moira/strong",
                None,
                None,
                None,
                "tokens per min limit exceeded, please wait"
            ),
            ErrorAction::NonRetryable
        );

        // Broadened overflow taxonomy triggers Overflow on 400/413.
        for msg in [
            "prompt too long",
            "Prompt 超长, please reduce input",
            "request exceeds configured input limit",
            "context window exceeded",
            "maximum context length is 128000 tokens",
            "input is too long for requested model",
        ] {
            assert_eq!(
                classify_http_error(400, "moira/strong", None, None, None, msg),
                ErrorAction::Overflow,
                "expected Overflow for `{msg}`"
            );
        }
    }

    #[tokio::test]
    async fn reasoning_content_replayed_on_primary_tool_turn_and_stripped_on_fallback() {
        let seen_bodies = Arc::new(Mutex::new(Vec::<Value>::new()));
        let sb = seen_bodies.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |axum::Json(body): axum::Json<Value>| {
                let sb = sb.clone();
                async move {
                    let model = body["model"].as_str().unwrap().to_owned();
                    sb.lock().unwrap().push(body);
                    if model == "moira/kimi" {
                        return (
                            StatusCode::PAYMENT_REQUIRED,
                            axum::Json(json!({ "error": { "message": "insufficient credits" } })),
                        )
                            .into_response();
                    }
                    ok_sse("fallback-succeeded")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let provider = test_provider(base, "moira/kimi", vec!["moira/claude"]);
        let mut req = simple_request("continue");
        req.messages.push(Message {
            role: Role::Assistant,
            content: String::new(),
            blocks: Vec::new(),
            reasoning: Some("chain of thought for tool".to_owned()),
            reasoning_blocks_json: None,
            tool_calls: vec![ToolCall {
                id: "call_1".to_owned(),
                name: "read".to_owned(),
                args_json: r#"{"path":"a"}"#.to_owned(),
            }],
            tool_call_id: None,
            is_error: false,
        });
        req.messages.push(Message {
            role: Role::Tool,
            content: "file contents".to_owned(),
            blocks: Vec::new(),
            reasoning: None,
            reasoning_blocks_json: None,
            tool_calls: Vec::new(),
            tool_call_id: Some("call_1".to_owned()),
            is_error: false,
        });
        // Non-tool-call assistant turn should NOT replay reasoning_content even on primary.
        req.messages.push(Message {
            role: Role::Assistant,
            content: "done".to_owned(),
            blocks: Vec::new(),
            reasoning: Some("plain turn reasoning".to_owned()),
            reasoning_blocks_json: None,
            tool_calls: Vec::new(),
            tool_call_id: None,
            is_error: false,
        });

        let mut stream = provider.complete(req).await.unwrap();
        while stream.next_delta().await.unwrap().is_some() {}
        assert_eq!(
            stream.finish().await.unwrap().message.content,
            "fallback-succeeded"
        );

        let bodies = seen_bodies.lock().unwrap();
        assert_eq!(bodies.len(), 2);
        // Primary attempt (moira/kimi) replays reasoning_content on the tool-call assistant turn only.
        assert_eq!(bodies[0]["model"], "moira/kimi");
        assert_eq!(
            bodies[0]["messages"][1]["reasoning_content"],
            json!("chain of thought for tool")
        );
        assert!(bodies[0]["messages"][3].get("reasoning_content").is_none());

        // Fallback attempt (moira/claude) strips reasoning_content completely.
        assert_eq!(bodies[1]["model"], "moira/claude");
        assert!(bodies[1]["messages"][1].get("reasoning_content").is_none());
        assert!(bodies[1]["messages"][3].get("reasoning_content").is_none());
        server.abort();
    }

    #[tokio::test]
    async fn thinking_blocks_streamed_reassembled_and_replayed_on_primary_only() {
        let seen_bodies = Arc::new(Mutex::new(Vec::<Value>::new()));
        let sb = seen_bodies.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |axum::Json(body): axum::Json<Value>| {
                let sb = sb.clone();
                async move {
                    let model = body["model"].as_str().unwrap().to_owned();
                    sb.lock().unwrap().push(body);
                    if model == "moira/strong" && sb.lock().unwrap().len() == 1 {
                        // Turn 1: stream split signed thinking block + redacted block + unsigned block.
                        let sse = concat!(
                            "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"reasoning_content\":\"step 1 \",\"thinking_blocks\":[{\"type\":\"thinking\",\"thinking\":\"step 1 \",\"index\":0}]}}]}\n\n",
                            "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"step 2\",\"thinking_blocks\":[{\"type\":\"thinking\",\"thinking\":\"step 2\",\"index\":0}]}}]}\n\n",
                            "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"\",\"thinking_blocks\":[{\"type\":\"thinking\",\"thinking\":\"\",\"signature\":\"sig_valid_0\",\"index\":0}]}}]}\n\n",
                            "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"thinking_blocks\":[{\"type\":\"redacted_thinking\",\"data\":\"opaque_1\",\"index\":1}]}}]}\n\n",
                            "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"thinking_blocks\":[{\"type\":\"thinking\",\"thinking\":\"unsigned\",\"index\":2}]}}]}\n\n",
                            "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\\\"a\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
                            "data: [DONE]\n\n"
                        );
                        (
                            StatusCode::OK,
                            [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                            sse.to_owned(),
                        )
                    } else if model == "moira/strong" {
                        // Turn 2 primary returns 429 so fallback runs and we inspect both bodies.
                        (
                            StatusCode::TOO_MANY_REQUESTS,
                            [(axum::http::header::CONTENT_TYPE, "application/json")],
                            r#"{"error":{"message":"rate limit"}}"#.to_owned(),
                        )
                    } else {
                        let sse = concat!(
                            "data: {\"id\":\"chatcmpl-2\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\n",
                            "data: [DONE]\n\n"
                        );
                        (
                            StatusCode::OK,
                            [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                            sse.to_owned(),
                        )
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let base = format!("http://{addr}/v1");

        let provider = test_provider(base, "moira/strong", vec!["moira/balanced"]);

        // Turn 1: stream thinking_blocks and verify reassembly.
        let mut s1 = provider.complete(simple_request("plan")).await.unwrap();
        while s1.next_delta().await.unwrap().is_some() {}
        let c1 = s1.finish().await.unwrap();
        assert_eq!(c1.message.reasoning.as_deref(), Some("step 1 step 2"));
        let parsed: Value =
            serde_json::from_str(c1.message.reasoning_blocks_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            parsed,
            json!([
                {"type": "thinking", "thinking": "step 1 step 2", "signature": "sig_valid_0"},
                {"type": "redacted_thinking", "data": "opaque_1"}
            ])
        );

        // Turn 2: feed Turn 1's assistant message + tool observation back in.
        let mut req2 = simple_request("plan");
        req2.messages.push(c1.message);
        req2.messages.push(Message {
            role: Role::Tool,
            content: "file contents".to_owned(),
            blocks: Vec::new(),
            reasoning: None,
            reasoning_blocks_json: None,
            tool_calls: Vec::new(),
            tool_call_id: Some("call_1".to_owned()),
            is_error: false,
        });
        let mut s2 = provider.complete(req2).await.unwrap();
        while s2.next_delta().await.unwrap().is_some() {}
        assert_eq!(s2.finish().await.unwrap().message.content, "done");

        let bodies = seen_bodies.lock().unwrap();
        assert_eq!(bodies.len(), 3);
        // Primary attempt (bodies[1]) replays signed thinking_blocks and omits duplicate reasoning_content.
        assert_eq!(bodies[1]["model"], "moira/strong");
        assert_eq!(bodies[1]["messages"][1]["thinking_blocks"], parsed);
        assert!(bodies[1]["messages"][1].get("reasoning_content").is_none());
        // Fallback attempt (bodies[2]) strips both thinking_blocks and reasoning_content.
        assert_eq!(bodies[2]["model"], "moira/balanced");
        assert!(bodies[2]["messages"][1].get("thinking_blocks").is_none());
        assert!(bodies[2]["messages"][1].get("reasoning_content").is_none());

        // Text-only assistant turn (no tool_calls) also replays signed thinking_blocks on primary
        // and omits them on fallback, matching Anthropic Messages API / pi-ai semantics.
        let text_only_msgs = vec![
            Message {
                role: Role::User,
                content: "summarize".to_owned(),
                blocks: Vec::new(),
                reasoning: None,
                reasoning_blocks_json: None,
                tool_calls: Vec::new(),
                tool_call_id: None,
                is_error: false,
            },
            Message {
                role: Role::Assistant,
                content: "summary".to_owned(),
                blocks: Vec::new(),
                reasoning: Some("step 1 step 2".to_owned()),
                reasoning_blocks_json: Some(parsed.to_string()),
                tool_calls: Vec::new(),
                tool_call_id: None,
                is_error: false,
            },
        ];
        let wire_names = WireToolNames::default();
        let primary_wire = openai_messages(&text_only_msgs, true, &wire_names);
        assert_eq!(primary_wire[1]["thinking_blocks"], parsed);
        assert!(primary_wire[1].get("reasoning_content").is_none());
        let fallback_wire = openai_messages(&text_only_msgs, false, &wire_names);
        assert!(fallback_wire[1].get("thinking_blocks").is_none());
        assert!(fallback_wire[1].get("reasoning_content").is_none());
        server.abort();
    }

    #[tokio::test]
    async fn prompt_cache_key_clamped_to_64_chars_and_sent_as_affinity_headers() {
        let seen = Arc::new(Mutex::new(
            Vec::<(Value, Option<String>, Option<String>)>::new(),
        ));
        let seen_c = seen.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(
                move |headers: http::HeaderMap, axum::Json(body): axum::Json<Value>| {
                    let seen = seen_c.clone();
                    async move {
                        let aff = headers
                            .get("x-session-affinity")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        let sid = headers
                            .get("x-session-id")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        seen.lock().unwrap().push((body, aff, sid));
                        ok_sse("ok")
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let provider = test_provider(base, "moira/strong", vec![]);

        // Short key (<= 64 chars) passed through verbatim in body + both headers.
        let mut short_req = simple_request("short");
        short_req.cache_key = Some("01JROOTSESSION000000000000".to_owned());
        let mut s1 = provider.complete(short_req).await.unwrap();
        while s1.next_delta().await.unwrap().is_some() {}
        s1.finish().await.unwrap();

        // Long key (> 64 chars) hashed to 64-char SHA-256 hex in body + both headers.
        let long_key = "session-".repeat(12); // 96 chars
        let expected_hash = hex::encode(Sha256::digest(long_key.as_bytes()));
        assert_eq!(expected_hash.len(), 64);
        let mut long_req = simple_request("long");
        long_req.cache_key = Some(long_key);
        let mut s2 = provider.complete(long_req).await.unwrap();
        while s2.next_delta().await.unwrap().is_some() {}
        s2.finish().await.unwrap();

        let recorded = seen.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert_eq!(
            recorded[0].0["prompt_cache_key"],
            json!("01JROOTSESSION000000000000")
        );
        assert_eq!(recorded[0].1.as_deref(), Some("01JROOTSESSION000000000000"));
        assert_eq!(recorded[0].2.as_deref(), Some("01JROOTSESSION000000000000"));

        assert_eq!(recorded[1].0["prompt_cache_key"], json!(expected_hash));
        assert_eq!(recorded[1].1.as_deref(), Some(expected_hash.as_str()));
        assert_eq!(recorded[1].2.as_deref(), Some(expected_hash.as_str()));
        assert!(
            recorded[1].0["prompt_cache_key"]
                .as_str()
                .unwrap()
                .chars()
                .count()
                <= 64
        );
        server.abort();
    }

    #[tokio::test]
    async fn response_id_capture_prefers_sse_id_falls_back_to_header_then_synthetic() {
        let turn_num = Arc::new(AtomicUsize::new(0));
        let tn = turn_num.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let tn = tn.clone();
                async move {
                    let n = tn.fetch_add(1, SeqCst);
                    match n {
                        // Call 0: empty content_filter (retried) with decoy id that must NOT stick.
                        0 => axum::response::Response::builder()
                            .status(StatusCode::OK)
                            .header(http::header::CONTENT_TYPE, "text/event-stream")
                            .header("x-litellm-call-id", "decoy-retry-id")
                            .body(axum::body::Body::from(
                                "data: {\"id\":\"resp_decoy\",\"choices\":[{\"delta\":{},\"finish_reason\":\"content_filter\"}]}\n\n\
                                 data: [DONE]\n\n",
                            ))
                            .unwrap(),
                        // Call 1 (retry winner): both SSE id AND x-litellm-call-id; SSE id wins.
                        // Tool-only response with two parallel calls.
                        1 => axum::response::Response::builder()
                            .status(StatusCode::OK)
                            .header(http::header::CONTENT_TYPE, "text/event-stream")
                            .header("x-litellm-call-id", "Header-Fallback-Ignored")
                            .body(axum::body::Body::from(
                                "data: {\"id\":\"resp_06693f_sse\",\"choices\":[{\"delta\":{\"role\":\"assistant\"},\"finish_reason\":null}]}\n\n\
                                 data: {\"id\":\"resp_06693f_sse\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_a\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"p\\\":1}\"}}]},\"finish_reason\":null}]}\n\n\
                                 data: {\"id\":\"resp_06693f_sse\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":1,\"id\":\"call_b\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"p\\\":2}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n\
                                 data: [DONE]\n\n",
                            ))
                            .unwrap(),
                        // Call 2 (ToolChoice::None compaction): must NOT clobber active turn slot.
                        2 => axum::response::Response::builder()
                            .status(StatusCode::OK)
                            .header(http::header::CONTENT_TYPE, "text/event-stream")
                            .body(axum::body::Body::from(
                                "data: {\"id\":\"resp_compaction\",\"choices\":[{\"delta\":{\"content\":\"summary\"},\"finish_reason\":\"stop\"}]}\n\n\
                                 data: [DONE]\n\n",
                            ))
                            .unwrap(),
                        // Call 3: SSE omits id -> case-preserved x-litellm-call-id wins.
                        3 => axum::response::Response::builder()
                            .status(StatusCode::OK)
                            .header(http::header::CONTENT_TYPE, "text/event-stream")
                            .header("X-LiteLLM-Call-Id", "Call-MixedCase-99")
                            .body(axum::body::Body::from(
                                "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_c\",\"function\":{\"name\":\"bash\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n\
                                 data: [DONE]\n\n",
                            ))
                            .unwrap(),
                        // Call 4: neither SSE id nor header -> clears previous slot, records synthetic seq 3.
                        _ => axum::response::Response::builder()
                            .status(StatusCode::OK)
                            .header(http::header::CONTENT_TYPE, "text/event-stream")
                            .body(axum::body::Body::from(
                                "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_d\",\"function\":{\"name\":\"bash\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n\
                                 data: [DONE]\n\n",
                            ))
                            .unwrap(),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let call_ids = ModelCallIds::new();
        let provider = ResilientOpenAiProvider::new(ProviderConfig {
            gateway: false,
            client: build_model_client().unwrap(),
            upstream_base: base,
            primary_model: "chatgpt/gpt-6.2-sol".to_owned(),
            api_key: "sk-test".to_owned(),
            org: "personal".to_owned(),
            temperature: None,
            fallbacks: BTreeMap::new(),
            cooldowns: Arc::new(ModelCooldowns::new()),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 200_000,
            deadline: Instant::now() + Duration::from_secs(30),
            metrics: Arc::new(RunnerMetrics::new()),
            served: ServedModelTracker::new(),
            call_ids: call_ids.clone(),
            timing: fast_timing(),
        });

        // 1) Retry after content_filter + SSE id available immediately after prime() (before next_delta).
        let mut s1 = provider.complete(simple_request("turn 1")).await.unwrap();
        assert_eq!(call_ids.current_id().as_deref(), Some("resp_06693f_sse"));
        while s1.next_delta().await.unwrap().is_some() {}
        let c1 = s1.finish().await.unwrap();
        assert_eq!(c1.id, "resp_06693f_sse");
        assert_eq!(
            call_ids.take_tool_call("call_a"),
            Some(ToolCallOrigin::Upstream("resp_06693f_sse".to_owned()))
        );
        assert_eq!(
            call_ids.take_tool_call("call_b"),
            Some(ToolCallOrigin::Upstream("resp_06693f_sse".to_owned()))
        );

        // 2) Compaction call (ToolChoice::None) must NOT overwrite active turn id or bump synthetic seq.
        let mut compact_req = simple_request("compact");
        compact_req.tool_choice = ToolChoice::None;
        let mut s_compact = provider.complete(compact_req).await.unwrap();
        assert_eq!(call_ids.current_id().as_deref(), Some("resp_06693f_sse"));
        while s_compact.next_delta().await.unwrap().is_some() {}
        assert_eq!(s_compact.finish().await.unwrap().id, "resp_compaction");
        assert_eq!(call_ids.current_id().as_deref(), Some("resp_06693f_sse"));

        // 3) Header fallback preserves exact case.
        let mut s2 = provider.complete(simple_request("turn 2")).await.unwrap();
        assert_eq!(call_ids.current_id().as_deref(), Some("Call-MixedCase-99"));
        while s2.next_delta().await.unwrap().is_some() {}
        let c2 = s2.finish().await.unwrap();
        assert_eq!(c2.id, "Call-MixedCase-99");
        assert_eq!(
            call_ids.take_tool_call("call_c"),
            Some(ToolCallOrigin::Upstream("Call-MixedCase-99".to_owned()))
        );

        // 4) No SSE id and no header -> active slot clears to None (no Call 2 leakage),
        //    Completion.id is empty, and tool call gets Synthetic(3) (since compaction did not bump seq).
        let mut s3 = provider.complete(simple_request("turn 3")).await.unwrap();
        assert_eq!(call_ids.current_id(), None);
        while s3.next_delta().await.unwrap().is_some() {}
        let c3 = s3.finish().await.unwrap();
        assert!(c3.id.is_empty());
        assert_eq!(
            call_ids.take_tool_call("call_d"),
            Some(ToolCallOrigin::Synthetic(3))
        );

        server.abort();
    }

    #[tokio::test]
    async fn wire_tool_names_sanitize_invalid_and_overlong_and_round_trip() {
        let dotted = "mcp__mnemo__mnemo.search_messages";
        let already_valid = "mcp__mnemo__mnemo_get_message";
        let colliding_dotted = "mcp__mnemo__mnemo.get_message";
        let overlong =
            "mcp__very_long_server_name__extremely_long_upstream_mcp_tool_name_past_64_chars";

        let make_spec = |name: &str| ToolSpec {
            name: name.to_owned(),
            title: None,
            description: format!("Tool {name}"),
            parameters_json: r#"{"type":"object"}"#.to_owned(),
            output_schema_json: None,
            annotations_json: None,
        };

        let mut req = simple_request("check messages");
        req.tools = vec![
            make_spec("bash"),
            make_spec(dotted),
            make_spec(already_valid),
            make_spec(colliding_dotted),
            make_spec(overlong),
        ];
        req.messages.push(Message {
            role: Role::Assistant,
            content: String::new(),
            blocks: Vec::new(),
            reasoning: None,
            reasoning_blocks_json: None,
            tool_calls: vec![
                ToolCall {
                    id: "h1".to_owned(),
                    name: dotted.to_owned(),
                    args_json: "{}".to_owned(),
                },
                ToolCall {
                    id: "h2".to_owned(),
                    name: "mcp__disconnected__foo.bar".to_owned(),
                    args_json: "{}".to_owned(),
                },
            ],
            tool_call_id: None,
            is_error: false,
        });

        let provider = test_provider(
            "http://127.0.0.1:4000/v1".to_owned(),
            "moira/frontier",
            vec![],
        );
        let wire_names = WireToolNames::from_request(&req);
        let body = provider.build_request_body_with_names("moira/frontier", &req, &wire_names);

        let sent_tools: Vec<String> = body["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["function"]["name"].as_str().unwrap().to_owned())
            .collect();
        for name in &sent_tools {
            assert!(
                is_valid_wire_tool_name(name),
                "sent tool name `{name}` must match ^[a-zA-Z0-9_-]{{1,64}}$"
            );
        }
        assert_eq!(sent_tools[0], "bash");
        assert_eq!(sent_tools[1], "mcp__mnemo__mnemo_search_messages");
        // Already-valid name keeps its identity; dotted sibling gets collision suffix _2.
        assert_eq!(sent_tools[2], already_valid);
        assert_eq!(sent_tools[3], "mcp__mnemo__mnemo_get_message_2");
        assert_eq!(sent_tools[4].len(), MAX_WIRE_TOOL_NAME_LEN);

        // Historical tool_calls in messages[] are sanitized identically.
        let hist_calls = body["messages"][1]["tool_calls"].as_array().unwrap();
        assert_eq!(
            hist_calls[0]["function"]["name"],
            "mcp__mnemo__mnemo_search_messages"
        );
        assert_eq!(
            hist_calls[1]["function"]["name"],
            "mcp__disconnected__foo_bar"
        );

        // End-to-end streaming round-trip restores canonical names on Completion.
        let seen_body = Arc::new(Mutex::new(None::<Value>));
        let seen_body_srv = Arc::clone(&seen_body);
        let overlong_wire = sent_tools[4].clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |axum::Json(payload): axum::Json<Value>| {
                let seen_body_srv = Arc::clone(&seen_body_srv);
                let overlong_wire = overlong_wire.clone();
                async move {
                    *seen_body_srv.lock().unwrap() = Some(payload);
                    let sse = format!(
                        "data: {{\"id\":\"resp_wire_1\",\"choices\":[{{\"delta\":{{\"tool_calls\":[{{\"index\":0,\"id\":\"c1\",\"function\":{{\"name\":\"mcp__mnemo__mnemo_search_messages\",\"arguments\":\"{{\\\"q\\\":\\\"hi\\\"}}\"}}}},{{\"index\":1,\"id\":\"c2\",\"function\":{{\"name\":\"mcp__mnemo__mnemo_get_message_2\",\"arguments\":\"{{}}\"}}}},{{\"index\":2,\"id\":\"c3\",\"function\":{{\"name\":\"{overlong_wire}\",\"arguments\":\"{{}}\"}}}}]}},\"finish_reason\":\"tool_calls\"}}]}}\n\ndata: [DONE]\n\n"
                    );
                    (
                        StatusCode::OK,
                        [("content-type", "text/event-stream")],
                        sse,
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let live_provider = test_provider(base, "moira/frontier", vec![]);
        let mut stream = live_provider.complete(req).await.unwrap();
        while stream.next_delta().await.unwrap().is_some() {}
        let completion = stream.finish().await.unwrap();
        assert_eq!(completion.message.tool_calls.len(), 3);
        assert_eq!(completion.message.tool_calls[0].name, dotted);
        assert_eq!(completion.message.tool_calls[1].name, colliding_dotted);
        assert_eq!(completion.message.tool_calls[2].name, overlong);
        assert!(seen_body.lock().unwrap().is_some());
        server.abort();
    }

    #[test]
    fn parse_retry_after_handles_http_date_zero_large_seconds_and_malformed() {
        let header_with = |value: &str| {
            let mut headers = http::HeaderMap::new();
            headers.insert(
                http::header::RETRY_AFTER,
                http::HeaderValue::from_str(value).unwrap(),
            );
            headers
        };

        assert_eq!(parse_retry_after(&header_with("0")), Some(Duration::ZERO));
        assert_eq!(
            parse_retry_after(&header_with("60")),
            Some(Duration::from_secs(60))
        );
        // No 3600 s clip on explicit numeric seconds.
        assert_eq!(
            parse_retry_after(&header_with("7200")),
            Some(Duration::from_secs(7200))
        );
        let future_date = (Utc::now() + chrono::Duration::seconds(60)).to_rfc2822();
        let parsed = parse_retry_after(&header_with(&future_date)).expect("future HTTP-date");
        assert!(
            parsed >= Duration::from_secs(55) && parsed <= Duration::from_secs(61),
            "unexpected HTTP-date wait: {parsed:?}"
        );
        let past_date = (Utc::now() - chrono::Duration::seconds(60)).to_rfc2822();
        assert_eq!(parse_retry_after(&header_with(&past_date)), None);
        assert_eq!(parse_retry_after(&header_with("not-a-date")), None);
        assert_eq!(parse_retry_after(&header_with("-5")), None);
    }

    #[test]
    fn compute_retry_delay_preserves_positive_server_floor_and_rejects_over_budget() {
        for local_cap in [Duration::from_secs(15), Duration::from_secs(5)] {
            for _ in 0..20 {
                let wait = compute_retry_delay(
                    Some(Duration::from_secs(60)),
                    Duration::from_millis(500),
                    local_cap,
                    Duration::from_secs(100),
                )
                .expect("60s fits in 100s budget");
                assert!(
                    wait >= Duration::from_secs(60) && wait <= Duration::from_secs(65),
                    "server wait must stay in [60s, 65s], got {wait:?} (local_cap={local_cap:?})"
                );
            }
        }

        // Exact boundary fits with zero upward jitter.
        assert_eq!(
            compute_retry_delay(
                Some(Duration::from_secs(60)),
                Duration::from_millis(500),
                Duration::from_secs(15),
                Duration::from_secs(60),
            ),
            Some(Duration::from_secs(60))
        );

        // Out-of-budget positive Retry-After stops retrying instead of shortening.
        assert_eq!(
            compute_retry_delay(
                Some(Duration::from_secs(60)),
                Duration::from_millis(500),
                Duration::from_secs(15),
                Duration::from_secs(45),
            ),
            None
        );

        // Zero and missing hints use bounded local fallback (never immediate 0 ms spin).
        for hint in [Some(Duration::ZERO), None] {
            let wait = compute_retry_delay(
                hint,
                Duration::from_secs(30),
                Duration::from_secs(15),
                Duration::from_secs(100),
            )
            .expect("local fallback fits");
            assert!(
                wait >= Duration::from_millis(7_500) && wait <= Duration::from_secs(15),
                "local fallback must be in [7.5s, 15s], got {wait:?} (hint={hint:?})"
            );
        }
    }

    #[tokio::test]
    async fn provider_fails_fast_when_retry_after_exceeds_budget() {
        let attempts_429 = Arc::new(AtomicUsize::new(0));
        let a429 = attempts_429.clone();
        let app_429 = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let a = a429.clone();
                async move {
                    a.fetch_add(1, SeqCst);
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [("retry-after", "60")],
                        axum::Json(json!({
                            "error": { "type": "concurrency", "message": "slots in use" }
                        })),
                    )
                }
            }),
        );
        let l1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base1 = format!("http://{}/v1", l1.local_addr().unwrap());
        let s1 = tokio::spawn(async move {
            let _ = axum::serve(l1, app_429).await;
        });

        let provider_429 = ResilientOpenAiProvider::new(ProviderConfig {
            client: build_model_client().unwrap(),
            upstream_base: base1,
            primary_model: "moira/strong".to_owned(),
            api_key: "sk-1".to_owned(),
            org: "personal".to_owned(),
            temperature: None,
            fallbacks: BTreeMap::new(),
            gateway: false,
            cooldowns: Arc::new(ModelCooldowns::new()),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 200_000,
            deadline: Instant::now() + Duration::from_secs(4),
            metrics: Arc::new(RunnerMetrics::new()),
            served: ServedModelTracker::new(),
            call_ids: ModelCallIds::new(),
            timing: fast_timing(),
        });
        let started = Instant::now();
        let err = provider_429
            .complete(simple_request("hi"))
            .await
            .err()
            .expect("must fail fast");
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(
            err.downcast_ref::<ModelFailure>().map(|f| f.kind),
            Some(ErrorKind::Throttled)
        );
        assert_eq!(attempts_429.load(SeqCst), 1);
        s1.abort();

        let attempts_503 = Arc::new(AtomicUsize::new(0));
        let a503 = attempts_503.clone();
        let app_503 = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let a = a503.clone();
                async move {
                    a.fetch_add(1, SeqCst);
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        [("retry-after", "60")],
                        "overloaded",
                    )
                }
            }),
        );
        let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base2 = format!("http://{}/v1", l2.local_addr().unwrap());
        let s2 = tokio::spawn(async move {
            let _ = axum::serve(l2, app_503).await;
        });

        let provider_503 = ResilientOpenAiProvider::new(ProviderConfig {
            client: build_model_client().unwrap(),
            upstream_base: base2,
            primary_model: "moira/strong".to_owned(),
            api_key: "sk-1".to_owned(),
            org: "personal".to_owned(),
            temperature: None,
            fallbacks: BTreeMap::new(),
            gateway: false,
            cooldowns: Arc::new(ModelCooldowns::new()),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 200_000,
            deadline: Instant::now() + Duration::from_secs(4),
            metrics: Arc::new(RunnerMetrics::new()),
            served: ServedModelTracker::new(),
            call_ids: ModelCallIds::new(),
            timing: fast_timing(),
        });
        let started = Instant::now();
        let err = provider_503
            .complete(simple_request("hi"))
            .await
            .err()
            .expect("must fail fast");
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(
            err.downcast_ref::<ModelFailure>().map(|f| f.kind),
            Some(ErrorKind::Other)
        );
        assert_eq!(attempts_503.load(SeqCst), 1);
        s2.abort();
    }

    #[tokio::test]
    async fn provider_uses_bounded_fallback_for_zero_retry_after() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let a = attempts.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let a = a.clone();
                async move {
                    if a.fetch_add(1, SeqCst) == 0 {
                        (
                            StatusCode::TOO_MANY_REQUESTS,
                            [("retry-after", "0")],
                            axum::Json(json!({
                                "error": { "type": "concurrency", "message": "slots in use" }
                            })),
                        )
                            .into_response()
                    } else {
                        ok_sse("ok").into_response()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let provider = ResilientOpenAiProvider::new(ProviderConfig {
            client: build_model_client().unwrap(),
            upstream_base: base,
            primary_model: "moira/strong".to_owned(),
            api_key: "sk-1".to_owned(),
            org: "personal".to_owned(),
            temperature: None,
            fallbacks: BTreeMap::new(),
            gateway: false,
            cooldowns: Arc::new(ModelCooldowns::new()),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 200_000,
            deadline: Instant::now() + Duration::from_secs(10),
            metrics: Arc::new(RunnerMetrics::new()),
            served: ServedModelTracker::new(),
            call_ids: ModelCallIds::new(),
            timing: RetryTiming {
                concurrency_base: Duration::from_millis(40),
                concurrency_max_sleep: Duration::from_millis(100),
                concurrency_max_total: Duration::from_secs(2),
                server_retry_base: Duration::from_millis(40),
            },
        });
        let started = Instant::now();
        let mut stream = provider.complete(simple_request("hi")).await.unwrap();
        while stream.next_delta().await.unwrap().is_some() {}
        assert_eq!(stream.finish().await.unwrap().message.content, "ok");
        assert!(
            started.elapsed() >= Duration::from_millis(20),
            "zero Retry-After must still apply bounded fallback (>= 50% of 40ms)"
        );
        assert_eq!(attempts.load(SeqCst), 2);
        server.abort();
    }
}
