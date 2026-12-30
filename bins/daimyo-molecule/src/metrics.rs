//! Runner-wide Prometheus metrics (`GET /metrics` on `metricsAddr`).

use std::sync::Arc;

use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use prometheus::{
    Encoder, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
    TextEncoder,
};

/// Prometheus metrics exported by a `daimyo-molecule` runner process.
#[derive(Clone)]
pub struct RunnerMetrics {
    registry: Registry,
    /// Number of active/preparing runs currently held by the pool.
    pub active_runs: IntGauge,
    /// Wall-clock duration of `pool::prepare()` in seconds.
    pub prepare_seconds: Histogram,
    /// Local warm cache lookups (`kind`: `workspace`|`memory`, `result`: `hit`|`miss`).
    pub warm_cache_total: IntCounterVec,
    /// Outbound LLM calls (`requested`, `served`, `outcome`).
    pub model_calls_total: IntCounterVec,
    /// Same-model retries (`reason`: `concurrency_429`|`server_error`|`transport`|`content_filter`).
    pub model_retries_total: IntCounterVec,
    /// Model failovers (`from`, `to`, `reason`).
    pub model_failovers_total: IntCounterVec,
    /// Runs canceled and evicted for exceeding the per-run disk usage cap.
    pub disk_evictions_total: IntCounter,
    /// Reads of a remote job repeated from the same cursor (`reason`: `unavailable`|`transport`).
    pub sandbox_read_retries_total: IntCounterVec,
}

impl Default for RunnerMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl RunnerMetrics {
    /// Creates a fresh isolated metrics registry with all runner collectors registered.
    pub fn new() -> Self {
        let registry = Registry::new();

        let active_runs = IntGauge::with_opts(Opts::new(
            "daimyo_molecule_active_runs",
            "Number of active or preparing runs currently held by this molecule runner.",
        ))
        .expect("daimyo_molecule_active_runs");

        let prepare_seconds = Histogram::with_opts(
            HistogramOpts::new(
                "daimyo_molecule_prepare_seconds",
                "Duration of run preparation (workspace restore, memory hydration, journal open).",
            )
            .buckets(vec![
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
            ]),
        )
        .expect("daimyo_molecule_prepare_seconds");

        let warm_cache_total = IntCounterVec::new(
            Opts::new(
                "daimyo_molecule_warm_cache_total",
                "Warm cache lookups by kind (workspace, memory) and result (hit, miss).",
            ),
            &["kind", "result"],
        )
        .expect("daimyo_molecule_warm_cache_total");

        let model_calls_total = IntCounterVec::new(
            Opts::new(
                "daimyo_molecule_model_calls_total",
                "Outbound model completion requests by requested model, served model, and outcome.",
            ),
            &["requested", "served", "outcome"],
        )
        .expect("daimyo_molecule_model_calls_total");

        let model_retries_total = IntCounterVec::new(
            Opts::new(
                "daimyo_molecule_model_retries_total",
                "Same-model retries performed by the runner before failing over or failing.",
            ),
            &["reason"],
        )
        .expect("daimyo_molecule_model_retries_total");

        let model_failovers_total = IntCounterVec::new(
            Opts::new(
                "daimyo_molecule_model_failovers_total",
                "Model failover transitions from one alias to a fallback alias.",
            ),
            &["from", "to", "reason"],
        )
        .expect("daimyo_molecule_model_failovers_total");

        let disk_evictions_total = IntCounter::with_opts(Opts::new(
            "daimyo_molecule_disk_evictions_total",
            "Runs canceled and removed for exceeding the per-run disk usage limit.",
        ))
        .expect("daimyo_molecule_disk_evictions_total");

        let sandbox_read_retries_total = IntCounterVec::new(
            Opts::new(
                "daimyo_molecule_sandbox_read_retries_total",
                "Reads of a running sandbox job repeated from the same cursor after the server or its exec stream failed.",
            ),
            &["reason"],
        )
        .expect("daimyo_molecule_sandbox_read_retries_total");

        registry
            .register(Box::new(active_runs.clone()))
            .expect("register active_runs");
        registry
            .register(Box::new(prepare_seconds.clone()))
            .expect("register prepare_seconds");
        registry
            .register(Box::new(warm_cache_total.clone()))
            .expect("register warm_cache_total");
        registry
            .register(Box::new(model_calls_total.clone()))
            .expect("register model_calls_total");
        registry
            .register(Box::new(model_retries_total.clone()))
            .expect("register model_retries_total");
        registry
            .register(Box::new(model_failovers_total.clone()))
            .expect("register model_failovers_total");
        registry
            .register(Box::new(disk_evictions_total.clone()))
            .expect("register disk_evictions_total");
        registry
            .register(Box::new(sandbox_read_retries_total.clone()))
            .expect("register sandbox_read_retries_total");

        Self {
            registry,
            active_runs,
            prepare_seconds,
            warm_cache_total,
            model_calls_total,
            model_retries_total,
            model_failovers_total,
            disk_evictions_total,
            sandbox_read_retries_total,
        }
    }

    /// Encodes all registered metrics in Prometheus text exposition format.
    pub fn encode(&self) -> Result<Vec<u8>, prometheus::Error> {
        let families = self.registry.gather();
        let mut buffer = Vec::new();
        TextEncoder::new().encode(&families, &mut buffer)?;
        Ok(buffer)
    }
}

/// Axum router exposing `GET /metrics`.
pub fn router(metrics: Arc<RunnerMetrics>) -> Router {
    Router::new()
        .route("/metrics", get(scrape))
        .with_state(metrics)
}

async fn scrape(State(metrics): State<Arc<RunnerMetrics>>) -> Response {
    match metrics.encode() {
        Ok(body) => (
            StatusCode::OK,
            [(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )],
            body,
        )
            .into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("encoding metrics: {error}"),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower::ServiceExt;

    #[tokio::test]
    async fn metrics_endpoint_exposes_all_runner_series() {
        let metrics = Arc::new(RunnerMetrics::new());
        metrics.active_runs.set(3);
        metrics.prepare_seconds.observe(0.125);
        metrics
            .warm_cache_total
            .with_label_values(&["workspace", "hit"])
            .inc();
        metrics
            .model_calls_total
            .with_label_values(&["moira/strong", "moira/balanced", "ok"])
            .inc();
        metrics
            .model_retries_total
            .with_label_values(&["concurrency_429"])
            .inc();
        metrics
            .model_failovers_total
            .with_label_values(&["moira/strong", "moira/balanced", "quota_429"])
            .inc();
        metrics.disk_evictions_total.inc();
        metrics
            .sandbox_read_retries_total
            .with_label_values(&["unavailable"])
            .inc();

        let resp = router(metrics)
            .oneshot(
                axum::http::Request::builder()
                    .uri("/metrics")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        for name in [
            "daimyo_molecule_active_runs 3",
            "daimyo_molecule_prepare_seconds_count 1",
            "daimyo_molecule_warm_cache_total{kind=\"workspace\",result=\"hit\"} 1",
            "daimyo_molecule_model_calls_total{outcome=\"ok\",requested=\"moira/strong\",served=\"moira/balanced\"} 1",
            "daimyo_molecule_model_retries_total{reason=\"concurrency_429\"} 1",
            "daimyo_molecule_model_failovers_total{from=\"moira/strong\",reason=\"quota_429\",to=\"moira/balanced\"} 1",
            "daimyo_molecule_disk_evictions_total 1",
            "daimyo_molecule_sandbox_read_retries_total{reason=\"unavailable\"} 1",
        ] {
            assert!(text.contains(name), "missing `{name}` in:\n{text}");
        }
    }
}
