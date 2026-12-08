//! Dynamic per-model context-window discovery from the model gateway's
//! OpenAI-compatible `GET <base>/models` endpoint (`max_input_tokens`),
//! matching the TypeScript harness runner (`sdk/typescript/daimyo-agent-sdk`).
//!
//! Results are cached across runs on the runner process so warm turns incur
//! zero extra latency, and any failure or missing field falls back to the
//! runner's configured `contextWindow`.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::watch;

/// Maximum wait for `GET <base>/models` before falling back to the runner default.
const FETCH_TIMEOUT: Duration = Duration::from_secs(3);

/// How long a discovered `max_input_tokens` value is cached per `(base, model)`.
const HIT_TTL: Duration = Duration::from_secs(10 * 60);

/// How long a miss or gateway error is cached per `(base, model)` so repeated
/// turns do not hammer a gateway that omits `max_input_tokens` or `/models`.
const MISS_TTL: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug)]
struct Entry {
    context_window: Option<u32>,
    expires_at: Instant,
}

/// Process-wide cache of gateway-reported model context windows with
/// per-endpoint singleflight coalescing so concurrent cold starts share one
/// `GET <base>/models` round trip.
#[derive(Default)]
pub struct ModelLimitsCache {
    entries: Mutex<HashMap<(String, String), Entry>>,
    inflight: Mutex<HashMap<String, watch::Receiver<bool>>>,
}

struct InflightGuard<'a> {
    inflight: &'a Mutex<HashMap<String, watch::Receiver<bool>>>,
    base: String,
    tx: watch::Sender<bool>,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        let mut guard = self
            .inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(&self.base);
        let _ = self.tx.send(true);
    }
}

impl ModelLimitsCache {
    /// Creates an empty cache.
    pub fn new() -> Self {
        Self::default()
    }

    fn lookup_fresh(&self, key: &(String, String), fallback: u32) -> Option<u32> {
        let now = Instant::now();
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(key)
            .copied()
            .filter(|entry| entry.expires_at > now)
            .map(|entry| entry.context_window.unwrap_or(fallback))
    }

    /// Resolves `model`'s context window from `base_url`'s `/models` endpoint,
    /// falling back to `fallback` when the gateway omits `max_input_tokens` or
    /// the lookup fails. Concurrent cold lookups against the same `base_url`
    /// coalesce onto a single upstream request.
    pub async fn resolve_context_window(
        &self,
        client: &molecule_reqwest::Client,
        base_url: &str,
        api_key: &str,
        model: &str,
        fallback: u32,
    ) -> u32 {
        let base = base_url.trim_end_matches('/');
        let key = (base.to_owned(), model.to_owned());

        loop {
            if let Some(window) = self.lookup_fresh(&key, fallback) {
                return window;
            }

            let wait_or_lead = {
                let mut inflight = self
                    .inflight
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // Re-check cache under lock before claiming leadership.
                if let Some(window) = self.lookup_fresh(&key, fallback) {
                    return window;
                }
                if let Some(rx) = inflight.get(base).cloned() {
                    Err(rx)
                } else {
                    let (tx, rx) = watch::channel(false);
                    inflight.insert(base.to_owned(), rx);
                    Ok(InflightGuard {
                        inflight: &self.inflight,
                        base: base.to_owned(),
                        tx,
                    })
                }
            };

            let _guard = match wait_or_lead {
                Ok(guard) => guard,
                Err(mut rx) => {
                    let _ = rx.wait_for(|done| *done).await;
                    continue;
                }
            };

            let fetched = fetch_model_windows(client, base, api_key).await;
            let now = Instant::now();
            let mut guard = self
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);

            return match fetched {
                Ok(windows) => {
                    for (id, window) in &windows {
                        guard.insert(
                            (base.to_owned(), id.clone()),
                            Entry {
                                context_window: Some(*window),
                                expires_at: now + HIT_TTL,
                            },
                        );
                    }
                    if let Some(&window) = windows.get(model) {
                        window
                    } else {
                        guard.insert(
                            key,
                            Entry {
                                context_window: None,
                                expires_at: now + MISS_TTL,
                            },
                        );
                        fallback
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        model,
                        base,
                        error = %error,
                        fallback,
                        "model limits unavailable from /models; using runner default contextWindow"
                    );
                    guard.insert(
                        key,
                        Entry {
                            context_window: None,
                            expires_at: now + MISS_TTL,
                        },
                    );
                    fallback
                }
            };
        }
    }
}

async fn fetch_model_windows(
    client: &molecule_reqwest::Client,
    base: &str,
    api_key: &str,
) -> anyhow::Result<HashMap<String, u32>> {
    let url = format!("{base}/models");
    let response = client
        .get(&url)
        .header("authorization", format!("Bearer {api_key}"))
        .timeout(FETCH_TIMEOUT)
        .send()
        .await?;
    if !response.status().is_success() {
        anyhow::bail!("HTTP {}", response.status());
    }
    let body: Value = response.json().await?;
    let Some(data) = body.get("data").and_then(Value::as_array) else {
        anyhow::bail!("missing data array in /models response");
    };
    let mut windows = HashMap::new();
    for item in data {
        let Some(id) = item.get("id").and_then(Value::as_str) else {
            continue;
        };
        let Some(raw) = item.get("max_input_tokens").and_then(Value::as_u64) else {
            continue;
        };
        if raw > 0 {
            let clamped = u32::try_from(raw).unwrap_or(u32::MAX);
            windows.insert(id.to_owned(), clamped);
        }
    }
    Ok(windows)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use axum::Json;
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn resolves_and_caches_max_input_tokens_with_fallback() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_c = hits.clone();
        let app = axum::Router::new().route(
            "/v1/models",
            axum::routing::get(move || {
                let hits = hits_c.clone();
                async move {
                    hits.fetch_add(1, SeqCst);
                    Json(json!({
                        "data": [
                            { "id": "moira/strong", "max_input_tokens": 272000 },
                            { "id": "moira/zero", "max_input_tokens": 0 },
                            { "id": "moira/missing" }
                        ]
                    }))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });

        let client = molecule_cli::model::client().unwrap();
        let cache = ModelLimitsCache::new();
        let base = format!("http://{addr}/v1");

        // First call fetches and caches all reported models.
        let strong = cache
            .resolve_context_window(&client, &base, "k", "moira/strong", 131_072)
            .await;
        assert_eq!(strong, 272_000);
        assert_eq!(hits.load(SeqCst), 1);

        // Second call uses cache without hitting the gateway again.
        let cached = cache
            .resolve_context_window(&client, &base, "k", "moira/strong", 131_072)
            .await;
        assert_eq!(cached, 272_000);
        assert_eq!(hits.load(SeqCst), 1);

        // Zero or missing max_input_tokens falls back to runner default.
        let zero = cache
            .resolve_context_window(&client, &base, "k", "moira/zero", 200_000)
            .await;
        assert_eq!(zero, 200_000);
        let missing = cache
            .resolve_context_window(&client, &base, "k", "moira/missing", 200_000)
            .await;
        assert_eq!(missing, 200_000);
    }

    #[tokio::test]
    async fn gateway_error_falls_back_cleanly() {
        let app = axum::Router::new().route(
            "/v1/models",
            axum::routing::get(|| async { axum::http::StatusCode::INTERNAL_SERVER_ERROR }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });

        let client = molecule_cli::model::client().unwrap();
        let cache = ModelLimitsCache::new();
        let base = format!("http://{addr}/v1");

        let window = cache
            .resolve_context_window(&client, &base, "k", "moira/strong", 200_000)
            .await;
        assert_eq!(window, 200_000);
    }

    #[tokio::test]
    async fn concurrent_cold_lookups_coalesce_via_singleflight() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_c = hits.clone();
        let app = axum::Router::new().route(
            "/v1/models",
            axum::routing::get(move || {
                let hits = hits_c.clone();
                async move {
                    hits.fetch_add(1, SeqCst);
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    Json(json!({
                        "data": [
                            { "id": "moira/strong", "max_input_tokens": 256000 },
                            { "id": "moira/balanced", "max_input_tokens": 128000 }
                        ]
                    }))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });

        let client = molecule_cli::model::client().unwrap();
        let cache = Arc::new(ModelLimitsCache::new());
        let base = format!("http://{addr}/v1");

        let mut tasks = Vec::new();
        for i in 0..8 {
            let cache = Arc::clone(&cache);
            let client = client.clone();
            let base = base.clone();
            let model = if i % 2 == 0 {
                "moira/strong"
            } else {
                "moira/balanced"
            };
            tasks.push(tokio::spawn(async move {
                cache
                    .resolve_context_window(&client, &base, "k", model, 131_072)
                    .await
            }));
        }
        let mut results = Vec::new();
        for t in tasks {
            results.push(t.await.unwrap());
        }
        assert_eq!(
            hits.load(SeqCst),
            1,
            "8 concurrent cold lookups must coalesce into a single /models HTTP call"
        );
        for (i, w) in results.into_iter().enumerate() {
            assert_eq!(w, if i % 2 == 0 { 256_000 } else { 128_000 });
        }
        server.abort();
    }
}
