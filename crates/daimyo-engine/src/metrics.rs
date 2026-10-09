//! Prometheus metrics with exactly the §15.4 names.
//!
//! [`Metrics`] registers every §15.4 instrument on one registry (prefix
//! `daimyo_`) and renders it for `GET /metrics`. Counters and gauges hold
//! their label values; `run_duration_seconds` and `outbox_lag_seconds` are
//! histograms with the default buckets.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use prometheus::{Encoder, HistogramVec, IntCounterVec, IntGaugeVec, Registry, TextEncoder};

/// Every §15.4 instrument: exposition name, help and type.
const INSTRUMENTS: [(&str, &str, &str); 12] = [
    (
        "daimyo_runs_total",
        "Runs by org, project, agent, state and reason.",
        "counter",
    ),
    (
        "daimyo_run_duration_seconds",
        "Terminal run duration in seconds.",
        "histogram",
    ),
    (
        "daimyo_admission_rejections_total",
        "Admission rejections by limit.",
        "counter",
    ),
    ("daimyo_active_runs", "Non-terminal runs.", "gauge"),
    ("daimyo_active_sandboxes", "Live sandboxes.", "gauge"),
    ("daimyo_active_sessions", "Hot sessions.", "gauge"),
    (
        "daimyo_spend_usd_total",
        "Recorded spend in USD cents by org, project and agent.",
        "counter",
    ),
    (
        "daimyo_lease_adoptions_total",
        "Lease adoptions.",
        "counter",
    ),
    (
        "daimyo_outbox_lag_seconds",
        "Age of the oldest unpublished outbox row in seconds.",
        "histogram",
    ),
    (
        "daimyo_trigger_consumer_pending",
        "Unacknowledged trigger messages.",
        "gauge",
    ),
    (
        "daimyo_workflow_steps_total",
        "Workflow steps by type and state.",
        "counter",
    ),
    ("daimyo_humantasks_open", "Open human tasks.", "gauge"),
];
/// One terminal run's metric labels and values (§15.4).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TerminalObservation<'a> {
    /// Owning org.
    pub org: &'a str,
    /// Project the agent belongs to.
    pub project: &'a str,
    /// Agent that executed the run.
    pub agent: &'a str,
    /// Terminal state the run reached.
    pub state: &'a str,
    /// Failure reason, or `"none"`.
    pub reason: &'a str,
    /// Seconds from creation to the terminal state.
    pub duration_secs: f64,
    /// Recorded spend in USD, when known.
    pub spend_usd: Option<f64>,
}

/// Every §15.4 metric, on one registry.
#[derive(Clone, Debug)]
pub struct Metrics {
    registry: Registry,
    runs_total: IntCounterVec,
    admission_rejections_total: IntCounterVec,
    spend_usd_total: IntCounterVec,
    lease_adoptions_total: IntCounterVec,
    workflow_steps_total: IntCounterVec,
    active_runs: IntGaugeVec,
    active_sandboxes: IntGaugeVec,
    active_sessions: IntGaugeVec,
    trigger_consumer_pending: IntGaugeVec,
    humantasks_open: IntGaugeVec,
    run_duration_seconds: HistogramVec,
    outbox_lag_seconds: HistogramVec,
    last_values: Arc<Mutex<HashMap<String, f64>>>,
}

impl Metrics {
    /// Registers every §15.4 instrument on a fresh registry.
    pub fn new() -> Self {
        let registry = Registry::new();
        let runs_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_runs_total",
                "Runs by org, project, agent, state and reason.",
            ),
            &["org", "project", "agent", "state", "reason"],
        )
        .expect("metric names are valid");
        let admission_rejections_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_admission_rejections_total",
                "Admission rejections by limit.",
            ),
            &["limit"],
        )
        .expect("metric names are valid");
        let spend_usd_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_spend_usd_total",
                "Recorded spend in USD cents by org, project and agent.",
            ),
            &["org", "project", "agent"],
        )
        .expect("metric names are valid");
        let lease_adoptions_total = IntCounterVec::new(
            prometheus::Opts::new("daimyo_lease_adoptions_total", "Lease adoptions."),
            &["result"],
        )
        .expect("metric names are valid");
        let workflow_steps_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_workflow_steps_total",
                "Workflow steps by type and state.",
            ),
            &["type", "state"],
        )
        .expect("metric names are valid");
        let active_runs = IntGaugeVec::new(
            prometheus::Opts::new("daimyo_active_runs", "Non-terminal runs."),
            &["org"],
        )
        .expect("metric names are valid");
        let active_sandboxes = IntGaugeVec::new(
            prometheus::Opts::new("daimyo_active_sandboxes", "Live sandboxes."),
            &["org"],
        )
        .expect("metric names are valid");
        let active_sessions = IntGaugeVec::new(
            prometheus::Opts::new("daimyo_active_sessions", "Hot sessions."),
            &["org"],
        )
        .expect("metric names are valid");
        let trigger_consumer_pending = IntGaugeVec::new(
            prometheus::Opts::new(
                "daimyo_trigger_consumer_pending",
                "Unacknowledged trigger messages.",
            ),
            &["org"],
        )
        .expect("metric names are valid");
        let humantasks_open = IntGaugeVec::new(
            prometheus::Opts::new("daimyo_humantasks_open", "Open human tasks."),
            &["org"],
        )
        .expect("metric names are valid");
        let run_duration_seconds = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "daimyo_run_duration_seconds",
                "Terminal run duration in seconds.",
            ),
            &["org", "project", "agent"],
        )
        .expect("metric names are valid");
        let outbox_lag_seconds = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "daimyo_outbox_lag_seconds",
                "Age of the oldest unpublished outbox row in seconds.",
            ),
            &["org"],
        )
        .expect("metric names are valid");
        for collector in [
            runs_total.clone(),
            admission_rejections_total.clone(),
            spend_usd_total.clone(),
            lease_adoptions_total.clone(),
            workflow_steps_total.clone(),
        ] {
            registry
                .register(Box::new(collector))
                .expect("metric names are unique");
        }
        for collector in [
            active_runs.clone(),
            active_sandboxes.clone(),
            active_sessions.clone(),
            trigger_consumer_pending.clone(),
            humantasks_open.clone(),
        ] {
            registry
                .register(Box::new(collector))
                .expect("metric names are unique");
        }
        for collector in [run_duration_seconds.clone(), outbox_lag_seconds.clone()] {
            registry
                .register(Box::new(collector))
                .expect("metric names are unique");
        }
        Self {
            registry,
            runs_total,
            admission_rejections_total,
            spend_usd_total,
            lease_adoptions_total,
            workflow_steps_total,
            active_runs,
            active_sandboxes,
            active_sessions,
            trigger_consumer_pending,
            humantasks_open,
            run_duration_seconds,
            outbox_lag_seconds,
            last_values: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Records one terminal run: state, duration and spend.
    pub fn observe_terminal(&self, observation: TerminalObservation<'_>) {
        let TerminalObservation {
            org,
            project,
            agent,
            state,
            reason,
            duration_secs,
            spend_usd,
        } = observation;
        self.runs_total
            .with_label_values(&[org, project, agent, state, reason])
            .inc();
        self.run_duration_seconds
            .with_label_values(&[org, project, agent])
            .observe(duration_secs);
        if let Some(usd) = spend_usd {
            let cents = (usd * 100.0).round().max(0.0) as u64;
            if cents > 0 {
                self.spend_usd_total
                    .with_label_values(&[org, project, agent])
                    .inc_by(cents);
            }
            self.set_last(
                format!("spend_usd{{org={org},project={project},agent={agent}}}"),
                usd,
            );
        }
    }

    /// Records one admission rejection under `limit` (quota scope or budget scope).
    pub fn observe_rejection(&self, limit: &str) {
        self.admission_rejections_total
            .with_label_values(&[limit])
            .inc();
    }

    /// Records one lease adoption under `result` (`adopted` or `lost`).
    pub fn observe_adoption(&self, result: &str) {
        self.lease_adoptions_total
            .with_label_values(&[result])
            .inc();
    }

    /// Records one workflow step transition.
    pub fn observe_workflow_step(&self, step_type: &str, state: &str) {
        self.workflow_steps_total
            .with_label_values(&[step_type, state])
            .inc();
    }

    /// Sets the active-run gauge for `org`.
    pub fn set_active_runs(&self, org: &str, count: i64) {
        self.active_runs.with_label_values(&[org]).set(count);
    }

    /// Sets the active-sandbox gauge for `org`.
    pub fn set_active_sandboxes(&self, org: &str, count: i64) {
        self.active_sandboxes.with_label_values(&[org]).set(count);
    }

    /// Sets the hot-session gauge for `org` (§11a).
    pub fn set_active_sessions(&self, org: &str, count: i64) {
        self.active_sessions.with_label_values(&[org]).set(count);
    }

    /// Sets the pending-trigger gauge for `org`.
    pub fn set_trigger_pending(&self, org: &str, count: i64) {
        self.trigger_consumer_pending
            .with_label_values(&[org])
            .set(count);
    }

    /// Sets the open-human-task gauge for `org`.
    pub fn set_humantasks_open(&self, org: &str, count: i64) {
        self.humantasks_open.with_label_values(&[org]).set(count);
    }

    /// Observes the outbox lag for `org` in seconds.
    pub fn observe_outbox_lag(&self, org: &str, lag_secs: f64) {
        self.outbox_lag_seconds
            .with_label_values(&[org])
            .observe(lag_secs.max(0.0));
    }

    /// Renders the registry in the Prometheus text exposition format.
    ///
    /// Every §15.4 family is exposed even before its first sample: `gather`
    /// omits families with no children, so families without samples get a
    /// `# HELP`/`# TYPE` stub and no samples. Scrapers accept stubs, and the
    /// stub vanishes the moment a real sample lands.
    pub fn render(&self) -> String {
        let mut buffer = Vec::new();
        TextEncoder::new()
            .encode(&self.registry.gather(), &mut buffer)
            .expect("encoding metrics succeeds");
        let mut body = String::from_utf8(buffer).expect("metrics are UTF-8");
        for (name, help, kind) in INSTRUMENTS {
            if !body.contains(name) {
                body.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
            }
        }
        body
    }

    /// The last exact value recorded under `key`, for tests that need exact
    /// spend assertions histograms cannot give.
    #[cfg(test)]
    pub fn last_value(&self, key: &str) -> Option<f64> {
        self.last_values
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key)
            .copied()
    }

    /// Records an exact last value under `key`.
    fn set_last(&self, key: String, value: f64) {
        self.last_values
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key, value);
    }
}

impl Default for Metrics {
    /// A fresh registry with every §15.4 instrument.
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_section_15_4_name_is_exposed() {
        let metrics = Metrics::new();
        metrics.observe_terminal(TerminalObservation {
            org: "o",
            project: "p",
            agent: "a",
            state: "succeeded",
            reason: "none",
            duration_secs: 1.0,
            spend_usd: Some(0.5),
        });
        metrics.observe_rejection("org");
        metrics.observe_adoption("adopted");
        metrics.observe_workflow_step("agent", "done");
        metrics.set_active_runs("o", 3);
        metrics.set_active_sandboxes("o", 1);
        metrics.set_trigger_pending("o", 2);
        metrics.set_humantasks_open("o", 4);
        metrics.observe_outbox_lag("o", 0.5);
        let body = metrics.render();
        for name in [
            "daimyo_runs_total",
            "daimyo_run_duration_seconds",
            "daimyo_admission_rejections_total",
            "daimyo_active_runs",
            "daimyo_active_sandboxes",
            "daimyo_spend_usd_total",
            "daimyo_lease_adoptions_total",
            "daimyo_outbox_lag_seconds",
            "daimyo_trigger_consumer_pending",
            "daimyo_workflow_steps_total",
            "daimyo_humantasks_open",
        ] {
            assert!(body.contains(name), "metrics expose {name}");
        }
    }
}
