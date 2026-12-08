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
    ModelFailure, ModelProvider, Role, ToolCall, ToolSpec, Usage,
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
    /// Backoff timing bounds.
    pub timing: RetryTiming,
}

/// Direct in-process OpenAI-compatible [`ModelProvider`] with temperature
/// injection, concurrency-429 deadline-bounded backoff, scoped quota cooldowns,
/// fallback context-window re-checking, and zero loopback TCP listeners.
pub struct ResilientOpenAiProvider {
    client: molecule_reqwest::Client,
    upstream_base: String,
    upstream_endpoint: String,
    primary_model: String,
    api_key: String,
    scope: String,
    temperature: Option<f64>,
    fallbacks: Vec<String>,
    cooldowns: Arc<ModelCooldowns>,
    model_limits: Arc<ModelLimitsCache>,
    primary_context_window: u32,
    default_context_window: u32,
    deadline: Instant,
    metrics: Arc<RunnerMetrics>,
    served: ServedModelTracker,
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
            client: cfg.client,
            upstream_base: base,
            upstream_endpoint,
            primary_model: cfg.primary_model,
            api_key: cfg.api_key,
            scope,
            temperature: cfg.temperature,
            fallbacks,
            cooldowns: cfg.cooldowns,
            model_limits: cfg.model_limits,
            primary_context_window: cfg.primary_context_window,
            default_context_window: cfg.default_context_window,
            deadline: cfg.deadline,
            metrics: cfg.metrics,
            served: cfg.served,
            timing: cfg.timing,
        }
    }

    fn remaining_deadline(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }

    fn build_request_body(&self, model: &str, request: &ChatRequest) -> Value {
        let mut body = serde_json::json!({
            "model": model,
            "messages": openai_messages(&request.messages),
            "stream": true,
            "stream_options": { "include_usage": true },
        });
        if let Some(temp) = self.temperature {
            body["temperature"] = serde_json::json!(temp);
        }
        if let Some(key) = &request.cache_key {
            body["prompt_cache_key"] = Value::String(key.clone());
        }
        if !request.tools.is_empty() {
            body["tools"] = openai_tools(&request.tools);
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
        let candidates = self.cooldowns.ordered_candidates(
            &self.upstream_base,
            &self.scope,
            &self.primary_model,
            &self.fallbacks,
        );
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

        let estimated_tokens = estimate_request_tokens(&request);
        let mut last_error: Option<anyhow::Error> = None;
        let mut overflow_skipped_any = false;
        let total = candidates.len();

        for (idx, candidate) in candidates.iter().enumerate() {
            let is_last = idx + 1 == total;
            let next_candidate = candidates.get(idx + 1).map(String::as_str);

            // Re-resolve context window for fallback aliases so smaller fallback
            // windows trigger clean compaction rather than an oversized dispatch.
            if candidate != &self.primary_model {
                let fallback_window = self
                    .model_limits
                    .resolve_context_window(
                        &self.client,
                        &self.upstream_base,
                        &self.api_key,
                        candidate,
                        self.default_context_window,
                    )
                    .await;
                if fallback_window < self.primary_context_window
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

            let body = self.build_request_body(candidate, &request);
            let call_started = Instant::now();
            let concurrency_budget = self
                .timing
                .concurrency_max_total
                .min(self.remaining_deadline() / 2);
            let mut concurrency_attempt: u32 = 0;
            let mut server_retried = false;

            loop {
                let send_result = self
                    .client
                    .post(&self.upstream_endpoint)
                    .header("Accept", "text/event-stream")
                    .bearer_auth(&self.api_key)
                    .json(&body)
                    .send()
                    .await;

                match send_result {
                    Ok(response) if response.status().is_success() => {
                        let mut stream =
                            OpenAiSseStream::new(response.bytes_stream(), candidate.clone());
                        // Peek before returning so a pre-first-delta empty
                        // `content_filter` can be retried once cleanly.
                        match stream.prime().await {
                            PrimeOutcome::Ready => {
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
                                if !budget_left.is_zero() {
                                    let exp = self.timing.concurrency_base.saturating_mul(
                                        1u32.checked_shl(concurrency_attempt.min(10))
                                            .unwrap_or(1024),
                                    );
                                    let target = retry_after
                                        .unwrap_or(exp)
                                        .min(self.timing.concurrency_max_sleep);
                                    let sleep_for = jittered(target).min(budget_left);
                                    concurrency_attempt = concurrency_attempt.saturating_add(1);
                                    self.metrics
                                        .model_retries_total
                                        .with_label_values(&["concurrency_429"])
                                        .inc();
                                    tracing::warn!(
                                        model = %candidate,
                                        attempt = concurrency_attempt,
                                        sleep_ms = sleep_for.as_millis() as u64,
                                        "concurrency 429; backing off and retrying same model"
                                    );
                                    if !sleep_for.is_zero() {
                                        tokio::time::sleep(sleep_for).await;
                                    }
                                    continue;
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
                                    if !budget_left.is_zero() {
                                        server_retried = true;
                                        let target = retry_after
                                            .unwrap_or(self.timing.server_retry_base)
                                            .min(Duration::from_secs(5));
                                        let sleep_for = jittered(target).min(budget_left);
                                        self.metrics
                                            .model_retries_total
                                            .with_label_values(&["server_error"])
                                            .inc();
                                        tracing::warn!(
                                            model = %candidate,
                                            status = code,
                                            sleep_ms = sleep_for.as_millis() as u64,
                                            "upstream 5xx/529; retrying once before failover"
                                        );
                                        if !sleep_for.is_zero() {
                                            tokio::time::sleep(sleep_for).await;
                                        }
                                        continue;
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
        return Some(Duration::from_secs_f64(secs.min(3600.0)));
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
        .map(|s| Duration::from_secs_f64(s.min(3600.0)))
}

fn is_budget_exhausted(lower: &str) -> bool {
    lower.contains("budget has been exceeded")
        || lower.contains("exceededbudget")
        || lower.contains("exceededtokenbudget")
        || lower.contains("budget_exceeded")
}

fn is_context_overflow(lower: &str) -> bool {
    lower.contains("context_length")
        || lower.contains("context length")
        || lower.contains("prompt is too long")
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
    if is_context_overflow(&lower) {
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
        500 | 502..=504 | 529 => ErrorAction::ServerError {
            retry_after: retry_after_header,
        },
        401..=403 => ErrorAction::AuthError,
        _ => ErrorAction::NonRetryable,
    }
}

/// Applies decorrelated 50%–100% jitter to `target` so retrying runners do not
/// stampede a busy backend in lockstep.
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

fn openai_tools(tools: &[ToolSpec]) -> Value {
    Value::Array(
        tools
            .iter()
            .map(|t| {
                serde_json::json!({
                    "type": "function",
                    "function": {
                        "name": t.name,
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

fn openai_messages(messages: &[Message]) -> Value {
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
                    if !m.tool_calls.is_empty() {
                        msg["tool_calls"] = Value::Array(
                            m.tool_calls
                                .iter()
                                .map(|c| {
                                    serde_json::json!({
                                        "id": c.id,
                                        "type": "function",
                                        "function": {
                                            "name": c.name,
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

#[derive(Default)]
struct SseParser {
    buf: String,
    queue: VecDeque<SseEvent>,
}

impl SseParser {
    fn feed(&mut self, bytes: &[u8]) {
        self.buf.push_str(&String::from_utf8_lossy(bytes));
        while let Some((idx, sep_len)) = find_frame_sep(&self.buf) {
            let frame = self.buf[..idx].to_owned();
            self.buf.drain(..idx + sep_len);
            if let Some(ev) = parse_sse_frame(&frame) {
                self.queue.push_back(ev);
            }
        }
    }

    fn flush(&mut self) {
        if !self.buf.is_empty() {
            let frame = std::mem::take(&mut self.buf);
            if let Some(ev) = parse_sse_frame(&frame) {
                self.queue.push_back(ev);
            }
        }
    }

    fn pop(&mut self) -> Option<SseEvent> {
        self.queue.pop_front()
    }
}

fn find_frame_sep(buf: &str) -> Option<(usize, usize)> {
    let lf = buf.find("\n\n").map(|i| (i, 2));
    let crlf = buf.find("\r\n\r\n").map(|i| (i, 4));
    match (lf, crlf) {
        (Some(a), Some(b)) => Some(if a.0 <= b.0 { a } else { b }),
        (Some(a), None) | (None, Some(a)) => Some(a),
        (None, None) => None,
    }
}

fn parse_sse_frame(frame: &str) -> Option<SseEvent> {
    let mut event = String::new();
    let mut data = Vec::new();
    for line in frame.lines() {
        let line = line.trim_end_matches('\r');
        if let Some(rest) = line.strip_prefix("data:") {
            data.push(rest.strip_prefix(' ').unwrap_or(rest));
        } else if let Some(rest) = line.strip_prefix("event:") {
            event = rest.trim().to_owned();
        }
    }
    let text = data.join("\n");
    if text.is_empty() {
        return None;
    }
    if text == "[DONE]" {
        return Some(SseEvent {
            event: "done".to_owned(),
            data: Value::Null,
        });
    }
    let data = serde_json::from_str(&text).unwrap_or(Value::Null);
    Some(SseEvent { event, data })
}

#[derive(Default)]
struct Accumulated {
    text: String,
    reasoning: String,
    tool_calls: Vec<ToolCall>,
    input_tokens: u64,
    output_tokens: u64,
    cached_input_tokens: Option<u64>,
    truncated: bool,
    finish_reason: Option<String>,
    open_tools: BTreeMap<u32, ToolCall>,
}

impl Accumulated {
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

    fn close_tools(&mut self) {
        for (_, mut call) in std::mem::take(&mut self.open_tools) {
            if call.name.is_empty() {
                call.name = "tool".to_owned();
            }
            self.tool_calls.push(call);
        }
    }

    fn completion(&mut self) -> Completion {
        self.close_tools();
        Completion {
            id: String::new(),
            message: Message {
                role: Role::Assistant,
                content: std::mem::take(&mut self.text),
                blocks: Vec::new(),
                reasoning: (!self.reasoning.is_empty())
                    .then(|| std::mem::take(&mut self.reasoning)),
                tool_calls: std::mem::take(&mut self.tool_calls),
                tool_call_id: None,
            },
            usage: Usage {
                input_tokens: self.input_tokens,
                output_tokens: self.output_tokens,
                cached_input_tokens: self.cached_input_tokens,
            },
        }
    }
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
    if let Some(err) = data.get("error") {
        return Mapped::End(Err(anyhow::anyhow!("model error: {err}")));
    }
    if let Some(usage) = data.get("usage").filter(|u| !u.is_null()) {
        acc.input_tokens = usage
            .get("prompt_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        acc.output_tokens = usage
            .get("completion_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        acc.cached_input_tokens = usage
            .pointer("/prompt_tokens_details/cached_tokens")
            .and_then(Value::as_u64);
    }
    let Some(choice) = data.get("choices").and_then(|c| c.get(0)) else {
        return Mapped::Nothing;
    };
    if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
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
        for call in calls {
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
            let position = call.get("index").and_then(Value::as_u64).unwrap_or(0) as u32;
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
}

impl OpenAiSseStream {
    fn new<E>(
        bytes: impl futures::Stream<Item = Result<bytes::Bytes, E>> + Send + 'static,
        served_model: String,
    ) -> Self
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        let bytes = bytes
            .map(|chunk| chunk.map(|b| b.to_vec()).map_err(network_error))
            .boxed();
        Self {
            bytes: tokio::sync::Mutex::new(bytes),
            parser: SseParser::default(),
            acc: Accumulated::default(),
            done: false,
            pending: VecDeque::new(),
            error: None,
            served_model,
        }
    }

    async fn next_event(&mut self) -> Option<SseEvent> {
        if let Some(event) = self.parser.pop() {
            return Some(event);
        }
        let bytes = self.bytes.get_mut();
        while let Some(chunk) = bytes.next().await {
            match chunk {
                Ok(chunk) => self.parser.feed(&chunk),
                Err(err) => {
                    self.error = Some(err);
                    return None;
                }
            }
            if let Some(event) = self.parser.pop() {
                return Some(event);
            }
        }
        self.parser.flush();
        self.parser.pop()
    }

    /// Reads until the first delta or stream end so an empty `content_filter`
    /// response can be retried cleanly before handing the stream to the guest.
    async fn prime(&mut self) -> PrimeOutcome {
        while self.pending.is_empty() && !self.done {
            let Some(event) = self.next_event().await else {
                self.done = true;
                break;
            };
            match map_openai_event(&event.event, &event.data, &mut self.acc) {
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
        PrimeOutcome::Ready
    }
}

#[async_trait::async_trait]
impl ModelCompletionStream for OpenAiSseStream {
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
            match map_openai_event(&event.event, &event.data, &mut self.acc) {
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
                match map_openai_event(&event.event, &event.data, &mut self.acc) {
                    Mapped::End(Ok(())) => break,
                    Mapped::End(Err(err)) => {
                        self.error = Some(err);
                        break;
                    }
                    _ => continue,
                }
            }
        }
        if let Some(err) = self.error.take() {
            return Err(err);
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
        Ok(self.acc.completion())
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
                tool_calls: Vec::new(),
                tool_call_id: None,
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
            timing: fast_timing(),
        });
        let mut s_a = p_a.complete(simple_request("a")).await.unwrap();
        while s_a.next_delta().await.unwrap().is_some() {}
        s_a.finish().await.unwrap();

        // Org B MUST still dispatch directly to moira/strong!
        let served_b = ServedModelTracker::new();
        let p_b = ResilientOpenAiProvider::new(ProviderConfig {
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
}
