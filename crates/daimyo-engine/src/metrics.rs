//! Prometheus metrics with exactly the §15.4 names.
//!
//! [`Metrics`] registers every §15.4 instrument on one registry (prefix
//! `daimyo_`) and renders it for `GET /metrics`. Counters and gauges hold
//! their label values; `task_duration_seconds`, `outbox_lag_seconds` and
//! `memory_search_duration_seconds` are histograms with the default
//! buckets, and `session_cold_resume_seconds` spans cold resumes with its
//! own buckets (see [`COLD_RESUME_BUCKETS`]).
//!
//! Where each instrument moves:
//! - `tasks_total`, `task_duration_seconds`, `spend_usd_total`: terminal
//!   settlement ([`Metrics::observe_terminal`]);
//! - `admission_rejections_total{limit}`: admission's quota (`org`,
//!   `project`, `agent`), budget (`budget`) and session (`sessions`)
//!   rejections;
//! - `lease_adoptions_total{result}`: the adoption scan's claims;
//! - `session_snapshots_total{org,outcome}`: every session workspace
//!   snapshot the engine asked a sidecar for ([`Metrics::observe_snapshot`]);
//! - `session_snapshot_changed_files_total{org}`: files changed while packing
//!   successfully uploaded crash-consistent session snapshots;
//! - `session_snapshot_failures_total{org,reason}`: failed snapshot attempts,
//!   including preparation before sidecar exec, by bounded failure stage;
//! - `session_evictions_total{org,result}`: every idle hot session evicted to
//!   free a hot slot at the org limit ([`Metrics::observe_eviction`]);
//! - `session_cold_resume_seconds{org,workspace,trigger}`: the supervisor,
//!   once per cold resume — from the cold→hot transition to the first agent
//!   event of the resumed pod's first turn, or to the pod being ready when a
//!   `:warm` with no turn woke the session ([`Metrics::observe_cold_resume`]);
//! - `session_cold_resume_stage_seconds{org,agent,trigger,stage}`: the
//!   supervisor, once per stage of each cold resume it served — `claim`,
//!   `launch` and, for a message, `first_event`
//!   ([`Metrics::observe_cold_resume_stage`]);
//! - `launch_stage_seconds{org,agent,workload,stage}`: once per stage of each
//!   launch that reached readiness — the Kata backend's own stages through
//!   [`daimyo_launcher::LaunchObserver`], and the task and session
//!   supervisors' `prepare` and `total` ([`Metrics::observe_launch_stage`]);
//! - `token_exchanges_total{org,result}`: every request the org's token
//!   endpoint answered ([`Metrics::observe_token_exchange`]);
//! - `outbox_lag_seconds`, `workflow_steps_total{type,state}`: the outbox
//!   publisher, once per acknowledged row, and `outbox_dead_rows_total` once
//!   per dead-lettered row ([`daimyo_events::PublishObserver`]);
//! - `lease_group_wait_seconds{org,group}`: once per place given out;
//! - the gauges: refreshed from the store and JetStream on every scrape.

use std::time::Duration;

use daimyo_types::events::CloudEvent;
use prometheus::{
    CounterVec, Encoder, HistogramVec, IntCounterVec, IntGaugeVec, Registry, TextEncoder,
};

/// Every §15.4 instrument: exposition name, help and type.
const INSTRUMENTS: [(&str, &str, &str); 35] = [
    (
        "daimyo_authz_policy_errors_total",
        "Cedar policy evaluation errors",
        "counter",
    ),
    (
        "daimyo_tasks_total",
        "Tasks by org, project, agent, state and reason.",
        "counter",
    ),
    (
        "daimyo_task_duration_seconds",
        "Terminal task duration in seconds.",
        "histogram",
    ),
    (
        "daimyo_admission_rejections_total",
        "Admission rejections by limit.",
        "counter",
    ),
    ("daimyo_active_tasks", "Non-terminal tasks.", "gauge"),
    (
        "daimyo_lease_group_places",
        "Places of an org's lease group by org, group and state.",
        "gauge",
    ),
    (
        "daimyo_lease_group_wait_seconds",
        "Seconds waited for a place in a lease group, by org and group.",
        "histogram",
    ),
    (
        "daimyo_lease_group_operation_wait_seconds",
        "Seconds waited for a place in a lease group, by org, group and operation.",
        "histogram",
    ),
    ("daimyo_active_sandboxes", "Live sandboxes.", "gauge"),
    ("daimyo_active_sessions", "Hot sessions.", "gauge"),
    (
        "daimyo_spend_usd_total",
        "Recorded spend in USD by org, project and agent.",
        "counter",
    ),
    (
        "daimyo_lease_adoptions_total",
        "Lease adoptions.",
        "counter",
    ),
    (
        "daimyo_session_snapshots_total",
        "Session workspace snapshots by org and outcome.",
        "counter",
    ),
    (
        "daimyo_session_snapshot_changed_files_total",
        "Files changed while packing successfully uploaded session workspace snapshots by org.",
        "counter",
    ),
    (
        "daimyo_session_snapshot_failures_total",
        "Session workspace snapshot failures by org and failure stage.",
        "counter",
    ),
    (
        "daimyo_session_restore_failures_total",
        "Session restore failures by org and recovery outcome.",
        "counter",
    ),
    (
        "daimyo_session_evictions_total",
        "Idle hot sessions evicted to free a hot slot by org.",
        "counter",
    ),
    (
        "daimyo_session_cold_resume_seconds",
        "Cold session resume in seconds, by trigger and restored-workspace size bucket.",
        "histogram",
    ),
    (
        "daimyo_session_cold_resume_stage_seconds",
        "Seconds each stage of a cold session resume took, by org, agent, trigger and stage.",
        "histogram",
    ),
    (
        "daimyo_launch_stage_seconds",
        "Seconds each stage of a successful launch took, by org, agent, workload and stage.",
        "histogram",
    ),
    (
        "daimyo_outbox_lag_seconds",
        "Seconds from an outbox row's commit to its JetStream acknowledgement.",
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
    ("daimyo_approvals_open", "Open approvals.", "gauge"),
    (
        "daimyo_outcome_grades_total",
        "Outcome grades by org and verdict.",
        "counter",
    ),
    (
        "daimyo_token_exchanges_total",
        "Token exchange requests by org and result.",
        "counter",
    ),
    (
        "daimyo_outbox_failing_rows",
        "Unpublished outbox rows whose last publish attempt failed.",
        "gauge",
    ),
    (
        "daimyo_outbox_dead_rows_total",
        "Outbox rows dead-lettered because a retry cannot fix them, by org.",
        "counter",
    ),
    (
        "daimyo_schedule_fires_total",
        "Schedule fires by result.",
        "counter",
    ),
    (
        "daimyo_schedule_slots_skipped_total",
        "Schedule slots dropped by the missed-slot rule.",
        "counter",
    ),
    (
        "daimyo_memory_versions_total",
        "Memory versions recorded by org and outcome.",
        "counter",
    ),
    (
        "daimyo_memory_sync_total",
        "Memory mount syncs a pod's sidecar was asked for, by outcome.",
        "counter",
    ),
    (
        "daimyo_memory_index_total",
        "Memory documents the search indexer handled, by outcome.",
        "counter",
    ),
    (
        "daimyo_memory_dreams_total",
        "Memory consolidation runs by org and state.",
        "counter",
    ),
    (
        "daimyo_memory_search_duration_seconds",
        "Hybrid memory search duration in seconds.",
        "histogram",
    ),
];

/// The buckets of `daimyo_lease_group_wait_seconds`: from no wait to a day,
/// after which whoever waits is overdue.
const LEASE_WAIT_BUCKETS: [f64; 10] = [
    1.0, 5.0, 30.0, 120.0, 600.0, 1800.0, 3600.0, 14400.0, 43200.0, 86400.0,
];

/// The buckets of `daimyo_session_cold_resume_seconds` (§15.4): a cold
/// resume spans the pod launch and workspace restore, well over the default
/// histogram buckets' 10 s ceiling and well under task durations, so the
/// 0.5–180 s range gets roughly logarithmic steps.
const COLD_RESUME_BUCKETS: [f64; 16] = [
    0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 5.0, 8.0, 13.0, 20.0, 30.0, 45.0, 60.0, 90.0, 120.0, 180.0,
];

/// The stages of a cold resume, in order (§15.4):
/// - `claim`: from the cold→hot transition until a supervisor starts the
///   launch that serves it;
/// - `launch`: from there until the resumed pod is ready, launch retries
///   included (`launch_stage_seconds{workload="resume"}` splits it further);
/// - `first_event`: from the pod being ready until the first agent event of
///   its first turn — the message's delivery, the harness starting and the
///   model's first output. A `:warm` resume ends at `launch` and has none.
pub const COLD_RESUME_STAGES: [&str; 3] = ["claim", "launch", "first_event"];

/// The buckets of `daimyo_task_duration_seconds`: agent tasks run from seconds
/// to an hour, so default HTTP `[0.005..10.0]` buckets clip ~99% into `+Inf`.
const TASK_DURATION_BUCKETS: [f64; 10] = [
    1.0, 5.0, 15.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0, 3600.0,
];

/// The buckets of `daimyo_launch_stage_seconds` (§15.4): a stage of a healthy
/// launch takes tens of milliseconds to a few seconds, and a pod waiting for
/// a node takes up to the 300 s start timeout, so the range is 50 ms–300 s.
const LAUNCH_STAGE_BUCKETS: [f64; 15] = [
    0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 3.0, 5.0, 8.0, 13.0, 20.0, 30.0, 60.0, 120.0, 300.0,
];

/// The `workspace` label of `daimyo_session_cold_resume_seconds` (§15.4):
/// a low-cardinality bucket of the restored workspace's saved size. `bytes`
/// is what the restore already knows — the journal chain's archives, or the
/// saved snapshot's recorded size — and `0` is an empty workspace, including
/// a session whose snapshot never landed.
pub fn workspace_bucket(bytes: u64) -> &'static str {
    const TEN_MB: u64 = 10 * 1024 * 1024;
    const HUNDRED_MB: u64 = 100 * 1024 * 1024;
    const ONE_GB: u64 = 1024 * 1024 * 1024;
    match bytes {
        0 => "empty",
        1..TEN_MB => "lt_10mb",
        TEN_MB..HUNDRED_MB => "lt_100mb",
        HUNDRED_MB..ONE_GB => "lt_1gb",
        ONE_GB.. => "ge_1gb",
    }
}
/// One terminal task's metric labels and values (§15.4).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TerminalObservation<'a> {
    /// Owning org.
    pub org: &'a str,
    /// Project the agent belongs to.
    pub project: &'a str,
    /// Agent that executed the task.
    pub agent: &'a str,
    /// Terminal state the task reached.
    pub state: &'a str,
    /// Failure reason, or `"none"`.
    pub reason: &'a str,
    /// Seconds from creation to the terminal state.
    pub duration_secs: f64,
    /// Recorded spend in USD, when known.
    pub spend_usd: Option<f64>,
}

/// Bounded failure stages; error messages never become metric labels.
#[derive(Clone, Copy)]
pub(crate) enum SnapshotFailureReason {
    Session,
    Bucket,
    Presign,
    Exec,
    Timeout,
    Result,
    Record,
}

impl SnapshotFailureReason {
    fn label(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Bucket => "bucket",
            Self::Presign => "presign",
            Self::Exec => "exec",
            Self::Timeout => "timeout",
            Self::Result => "result",
            Self::Record => "record",
        }
    }
}

/// Every §15.4 metric, on one registry.
#[derive(Clone, Debug)]
pub struct Metrics {
    registry: Registry,
    tasks_total: IntCounterVec,
    admission_rejections_total: IntCounterVec,
    spend_usd_total: CounterVec,
    lease_adoptions_total: IntCounterVec,
    session_snapshots_total: IntCounterVec,
    session_snapshot_changed_files_total: IntCounterVec,
    session_snapshot_failures_total: IntCounterVec,
    session_restore_failures_total: IntCounterVec,
    session_evictions_total: IntCounterVec,
    session_cold_resume_seconds: HistogramVec,
    session_cold_resume_stage_seconds: HistogramVec,
    launch_stage_seconds: HistogramVec,
    workflow_steps_total: IntCounterVec,
    schedule_fires_total: IntCounterVec,
    schedule_slots_skipped_total: IntCounterVec,
    memory_versions_total: IntCounterVec,
    memory_sync_total: IntCounterVec,
    memory_index_total: IntCounterVec,
    memory_dreams_total: IntCounterVec,
    memory_search_duration_seconds: HistogramVec,
    active_tasks: IntGaugeVec,
    lease_group_places: IntGaugeVec,
    lease_group_wait_seconds: HistogramVec,
    lease_group_operation_wait_seconds: HistogramVec,
    active_sandboxes: IntGaugeVec,
    active_sessions: IntGaugeVec,
    trigger_consumer_pending: IntGaugeVec,
    approvals_open: IntGaugeVec,
    outcome_grades_total: IntCounterVec,
    token_exchanges_total: IntCounterVec,
    outbox_failing_rows: IntGaugeVec,
    trigger_events_failing: IntGaugeVec,
    outbox_dead_rows_total: IntCounterVec,
    pub(crate) supervision: IntGaugeVec,
    /// Cluster-wide harness counts read to staff a role under a harness cap.
    pub harness_load_counts_total: prometheus::IntCounter,
    nats_up: prometheus::IntGauge,
    task_duration_seconds: HistogramVec,
    outbox_lag_seconds: HistogramVec,
}

impl Metrics {
    /// Returns the shared Prometheus registry so sibling runners register on `/metrics`.
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Registers every §15.4 instrument on a fresh registry.
    pub fn new() -> Self {
        let registry = Registry::new();
        daimyo_authz::register_metrics(&registry).expect("authz metric names are valid");
        let tasks_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_tasks_total",
                "Tasks by org, project, agent, state and reason.",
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
        let spend_usd_total = CounterVec::new(
            prometheus::Opts::new(
                "daimyo_spend_usd_total",
                "Recorded spend in USD by org, project and agent.",
            ),
            &["org", "project", "agent"],
        )
        .expect("metric names are valid");
        let lease_adoptions_total = IntCounterVec::new(
            prometheus::Opts::new("daimyo_lease_adoptions_total", "Lease adoptions."),
            &["result"],
        )
        .expect("metric names are valid");
        let session_snapshots_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_session_snapshots_total",
                "Session workspace snapshots by org and outcome.",
            ),
            &["org", "outcome"],
        )
        .expect("metric names are valid");
        let session_snapshot_changed_files_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_session_snapshot_changed_files_total",
                "Files changed while packing successfully uploaded session workspace snapshots by org.",
            ),
            &["org"],
        )
        .expect("metric names are valid");
        let session_snapshot_failures_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_session_snapshot_failures_total",
                "Session workspace snapshot failures by org and failure stage.",
            ),
            &["org", "reason"],
        )
        .expect("metric names are valid");
        let session_restore_failures_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_session_restore_failures_total",
                "Session restore failures by org and recovery outcome.",
            ),
            &["org", "outcome"],
        )
        .expect("metric names are valid");
        let session_evictions_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_session_evictions_total",
                "Idle hot sessions evicted to free a hot slot by org.",
            ),
            &["org", "result"],
        )
        .expect("metric names are valid");
        let session_cold_resume_seconds = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "daimyo_session_cold_resume_seconds",
                "Cold session resume in seconds, by trigger and restored-workspace size bucket.",
            )
            .buckets(COLD_RESUME_BUCKETS.to_vec()),
            &["org", "workspace", "trigger"],
        )
        .expect("metric names are valid");
        let session_cold_resume_stage_seconds = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "daimyo_session_cold_resume_stage_seconds",
                "Seconds each stage of a cold session resume took, by org, agent, trigger and stage.",
            )
            .buckets(COLD_RESUME_BUCKETS.to_vec()),
            &["org", "agent", "trigger", "stage"],
        )
        .expect("metric names are valid");
        let launch_stage_seconds = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "daimyo_launch_stage_seconds",
                "Seconds each stage of a successful launch took, by org, agent, workload and stage.",
            )
            .buckets(LAUNCH_STAGE_BUCKETS.to_vec()),
            &["org", "agent", "workload", "stage"],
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
        let schedule_fires_total = IntCounterVec::new(
            prometheus::Opts::new("daimyo_schedule_fires_total", "Schedule fires by result."),
            &["org", "kind", "result"],
        )
        .expect("metric names are valid");
        let schedule_slots_skipped_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_schedule_slots_skipped_total",
                "Schedule slots dropped by the missed-slot rule.",
            ),
            &["org"],
        )
        .expect("metric names are valid");
        let memory_versions_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_memory_versions_total",
                "Memory versions recorded by org and outcome.",
            ),
            &["org", "outcome"],
        )
        .expect("metric names are valid");
        let memory_sync_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_memory_sync_total",
                "Memory mount syncs a pod's sidecar was asked for, by outcome.",
            ),
            &["org", "outcome"],
        )
        .expect("metric names are valid");
        let memory_index_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_memory_index_total",
                "Memory documents the search indexer handled, by outcome.",
            ),
            &["org", "outcome"],
        )
        .expect("metric names are valid");
        let memory_dreams_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_memory_dreams_total",
                "Memory consolidation runs by org and state.",
            ),
            &["org", "state"],
        )
        .expect("metric names are valid");
        let memory_search_duration_seconds = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "daimyo_memory_search_duration_seconds",
                "Hybrid memory search duration in seconds.",
            ),
            &["org"],
        )
        .expect("metric names are valid");
        let lease_group_places = IntGaugeVec::new(
            prometheus::Opts::new(
                "daimyo_lease_group_places",
                "Places of an org's lease group by org, group and state.",
            ),
            &["org", "group", "state"],
        )
        .expect("metric names are valid");
        let lease_group_wait_seconds = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "daimyo_lease_group_wait_seconds",
                "Seconds waited for a place in a lease group, by org and group.",
            )
            .buckets(LEASE_WAIT_BUCKETS.to_vec()),
            &["org", "group"],
        )
        .expect("metric names are valid");
        let lease_group_operation_wait_seconds = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "daimyo_lease_group_operation_wait_seconds",
                "Seconds waited for a place in a lease group, by org, group and operation.",
            )
            .buckets(LEASE_WAIT_BUCKETS.to_vec()),
            &["org", "group", "operation"],
        )
        .expect("metric names are valid");
        let active_tasks = IntGaugeVec::new(
            prometheus::Opts::new("daimyo_active_tasks", "Non-terminal tasks."),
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
        let approvals_open = IntGaugeVec::new(
            prometheus::Opts::new("daimyo_approvals_open", "Open approvals."),
            &["org"],
        )
        .expect("metric names are valid");
        let outcome_grades_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_outcome_grades_total",
                "Outcome grades by org and verdict.",
            ),
            &["org", "verdict"],
        )
        .expect("metric names are valid");
        let token_exchanges_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_token_exchanges_total",
                "Token exchange requests by org and result.",
            ),
            &["org", "result"],
        )
        .expect("metric names are valid");
        let outbox_failing_rows = IntGaugeVec::new(
            prometheus::Opts::new(
                "daimyo_outbox_failing_rows",
                "Unpublished outbox rows whose last publish attempt failed.",
            ),
            &["org"],
        )
        .expect("metric names are valid");
        let trigger_events_failing = IntGaugeVec::new(
            prometheus::Opts::new(
                "daimyo_trigger_events_failing",
                "Events a trigger consumer has failed on ten times or more, in the last 30 days.",
            ),
            &["org"],
        )
        .expect("metric names are valid");
        let outbox_dead_rows_total = IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_outbox_dead_rows_total",
                "Outbox rows dead-lettered because a retry cannot fix them, by org.",
            ),
            &["org"],
        )
        .expect("metric names are valid");
        let task_duration_seconds = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "daimyo_task_duration_seconds",
                "Terminal task duration in seconds.",
            )
            .buckets(TASK_DURATION_BUCKETS.to_vec()),
            &["org", "project", "agent"],
        )
        .expect("metric names are valid");
        let outbox_lag_seconds = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "daimyo_outbox_lag_seconds",
                "Seconds from an outbox row's commit to its JetStream acknowledgement.",
            ),
            &["org"],
        )
        .expect("metric names are valid");
        let supervision = IntGaugeVec::new(
            prometheus::Opts::new(
                "daimyo_machine_supervision",
                "Machine host heartbeat (Unix seconds) and durable backlog counts.",
            ),
            &["measure"],
        )
        .expect("metric names");
        registry
            .register(Box::new(supervision.clone()))
            .expect("unique metric");
        let harness_load_counts_total = prometheus::IntCounter::new(
            "daimyo_harness_load_counts_total",
            "Cluster-wide harness counts read to staff a role under a harness cap.",
        )
        .expect("metric names are valid");
        registry
            .register(Box::new(harness_load_counts_total.clone()))
            .expect("unique metric");
        let nats_up = prometheus::IntGauge::new(
            "daimyo_nats_up",
            "1 when NATS answered the last readiness check, else 0.",
        )
        .expect("metric names are valid");
        registry
            .register(Box::new(nats_up.clone()))
            .expect("metric names are unique");
        registry
            .register(Box::new(spend_usd_total.clone()))
            .expect("metric names are unique");
        for collector in [
            tasks_total.clone(),
            admission_rejections_total.clone(),
            lease_adoptions_total.clone(),
            session_snapshots_total.clone(),
            session_snapshot_changed_files_total.clone(),
            session_snapshot_failures_total.clone(),
            session_restore_failures_total.clone(),
            session_evictions_total.clone(),
            workflow_steps_total.clone(),
            schedule_fires_total.clone(),
            schedule_slots_skipped_total.clone(),
            outcome_grades_total.clone(),
            token_exchanges_total.clone(),
            memory_versions_total.clone(),
            memory_sync_total.clone(),
            memory_index_total.clone(),
            memory_dreams_total.clone(),
            outbox_dead_rows_total.clone(),
        ] {
            registry
                .register(Box::new(collector))
                .expect("metric names are unique");
        }
        for collector in [
            active_tasks.clone(),
            lease_group_places.clone(),
            active_sandboxes.clone(),
            active_sessions.clone(),
            trigger_consumer_pending.clone(),
            approvals_open.clone(),
            outbox_failing_rows.clone(),
            trigger_events_failing.clone(),
        ] {
            registry
                .register(Box::new(collector))
                .expect("metric names are unique");
        }
        for collector in [
            task_duration_seconds.clone(),
            outbox_lag_seconds.clone(),
            memory_search_duration_seconds.clone(),
            session_cold_resume_seconds.clone(),
            session_cold_resume_stage_seconds.clone(),
            launch_stage_seconds.clone(),
            lease_group_wait_seconds.clone(),
            lease_group_operation_wait_seconds.clone(),
        ] {
            registry
                .register(Box::new(collector))
                .expect("metric names are unique");
        }
        Self {
            registry,
            tasks_total,
            admission_rejections_total,
            spend_usd_total,
            lease_adoptions_total,
            session_snapshots_total,
            session_snapshot_changed_files_total,
            session_snapshot_failures_total,
            session_restore_failures_total,
            session_evictions_total,
            session_cold_resume_seconds,
            session_cold_resume_stage_seconds,
            launch_stage_seconds,
            workflow_steps_total,
            schedule_fires_total,
            schedule_slots_skipped_total,
            memory_versions_total,
            memory_sync_total,
            memory_index_total,
            memory_dreams_total,
            memory_search_duration_seconds,
            active_tasks,
            lease_group_places,
            lease_group_wait_seconds,
            lease_group_operation_wait_seconds,
            active_sandboxes,
            active_sessions,
            trigger_consumer_pending,
            approvals_open,
            outcome_grades_total,
            token_exchanges_total,
            outbox_failing_rows,
            trigger_events_failing,
            outbox_dead_rows_total,
            supervision,
            harness_load_counts_total,
            nats_up,
            task_duration_seconds,
            outbox_lag_seconds,
        }
    }

    /// Records one terminal task: state, duration and spend.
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
        self.tasks_total
            .with_label_values(&[org, project, agent, state, reason])
            .inc();
        self.task_duration_seconds
            .with_label_values(&[org, project, agent])
            .observe(duration_secs);
        if let Some(usd) = spend_usd {
            self.observe_spend(org, project, agent, usd);
        }
    }

    /// Adds one task's final spend to `daimyo_spend_usd_total` (§15.4).
    ///
    /// A counter only grows: negative or non-finite spend is never added.
    pub fn observe_spend(&self, org: &str, project: &str, agent: &str, usd: f64) {
        if usd.is_finite() && usd > 0.0 {
            self.spend_usd_total
                .with_label_values(&[org, project, agent])
                .inc_by(usd);
        }
    }

    /// Records one admission rejection under `limit` (quota scope or budget scope).
    pub fn observe_rejection(&self, limit: &str) {
        self.admission_rejections_total
            .with_label_values(&[limit])
            .inc();
    }

    /// Records one adoption claim under `result`: `adopted` when the claim
    /// took the lease, `missed` when another writer got there first.
    pub fn observe_adoption(&self, result: &str) {
        self.lease_adoptions_total
            .with_label_values(&[result])
            .inc();
    }

    /// Records one session workspace snapshot under `outcome`: `saved`,
    /// `failed`, or `timed_out` when the sidecar did not finish in time.
    pub fn observe_snapshot(&self, org: &str, outcome: &str) {
        self.session_snapshots_total
            .with_label_values(&[org, outcome])
            .inc();
    }

    /// Adds files changed during packing once the sidecar reports a successful upload.
    pub(crate) fn observe_snapshot_changed_files(&self, org: &str, count: u64) {
        self.session_snapshot_changed_files_total
            .with_label_values(&[org])
            .inc_by(count);
    }

    /// `snapshot_fallback` bypasses a broken journal; `cold` refuses an unsafe save.
    pub(crate) fn observe_restore_failure(&self, org: &str, outcome: &str) {
        self.session_restore_failures_total
            .with_label_values(&[org, outcome])
            .inc();
    }

    /// Records a failed attempt, including bucket lookup and presigning.
    pub(crate) fn observe_snapshot_failure(&self, org: &str, reason: SnapshotFailureReason) {
        self.session_snapshot_failures_total
            .with_label_values(&[org, reason.label()])
            .inc();
    }

    /// Records one idle hot session evicted to free a hot slot at the
    /// org's concurrent-session limit (§11a.2).
    pub fn observe_eviction(&self, org: &str) {
        self.session_evictions_total
            .with_label_values(&[org, "evicted"])
            .inc();
    }

    /// Records one eviction canceled because a message reached the
    /// stamped session while it was still hot (§11a.2).
    pub fn observe_eviction_canceled(&self, org: &str) {
        self.session_evictions_total
            .with_label_values(&[org, "canceled"])
            .inc();
    }

    /// Records one cold resume (§15.4): `seconds` from the cold→hot
    /// transition that woke the session — a queued message or `:warm` — to
    /// the first agent event of the resumed pod's first turn, or to the pod
    /// being ready when a `:warm` with no turn woke it. `workspace` is the
    /// [`workspace_bucket`] of the restored workspace's saved size.
    ///
    /// The transition is stamped by the database and the end is the
    /// supervisor's clock, so clock skew can make a span negative; it is
    /// clamped to zero, as the outbox lag is.
    pub fn observe_cold_resume(&self, org: &str, trigger: &str, workspace: &str, seconds: f64) {
        self.session_cold_resume_seconds
            .with_label_values(&[org, workspace, trigger])
            .observe(seconds.max(0.0));
    }

    /// Records how long one stage of a cold resume took (§15.4). `stage` is
    /// one of [`COLD_RESUME_STAGES`]; together they add up to the span
    /// [`Self::observe_cold_resume`] records.
    ///
    /// `claim` starts at the database's transition stamp and ends on the
    /// supervisor's clock, so skew can make it negative; it is clamped to
    /// zero, as the whole span is.
    pub fn observe_cold_resume_stage(
        &self,
        org: &str,
        agent: &str,
        trigger: &str,
        stage: &str,
        seconds: f64,
    ) {
        debug_assert!(COLD_RESUME_STAGES.contains(&stage), "unknown stage {stage}");
        self.session_cold_resume_stage_seconds
            .with_label_values(&[org, agent, trigger, stage])
            .observe(seconds.max(0.0));
    }

    /// Records how long one stage of a successful launch took (§15.4).
    ///
    /// The Kata backend reports its own stages through
    /// [`daimyo_launcher::LaunchObserver`]; the task and session supervisors
    /// add `prepare` (grants minted, inputs presigned, memory mounts
    /// resolved) and `total` (the whole launch, capacity retries included).
    pub fn observe_launch_stage(
        &self,
        launch: daimyo_launcher::LaunchLabels<'_>,
        stage: &str,
        seconds: f64,
    ) {
        self.launch_stage_seconds
            .with_label_values(&[launch.org, launch.agent, launch.workload, stage])
            .observe(seconds.max(0.0));
    }

    /// Records one workflow step transition.
    pub fn observe_workflow_step(&self, step_type: &str, state: &str) {
        self.workflow_steps_total
            .with_label_values(&[step_type, state])
            .inc();
    }

    /// Records one schedule fire by its result (section 12.6).
    pub fn observe_schedule_fire(&self, org: &str, kind: &str, result: &str) {
        self.schedule_fires_total
            .with_label_values(&[org, kind, result])
            .inc();
    }

    /// Records `count` schedule fires by their result (section 12.6).
    pub fn observe_schedule_fires(&self, org: &str, kind: &str, result: &str, count: u64) {
        self.schedule_fires_total
            .with_label_values(&[org, kind, result])
            .inc_by(count);
    }

    /// Records slots an outage skipped, keeping only the newest.
    pub fn observe_schedule_slots_skipped(&self, org: &str, skipped: u64) {
        self.schedule_slots_skipped_total
            .with_label_values(&[org])
            .inc_by(skipped);
    }

    /// Records one memory version recorded, by outcome (§11c.3).
    pub fn observe_memory_version(&self, org: &str, outcome: &str) {
        self.memory_versions_total
            .with_label_values(&[org, outcome])
            .inc();
    }

    /// Records one memory mount sync the engine asked a sidecar for (§11c.3).
    pub fn observe_memory_sync(&self, org: &str, outcome: &str) {
        self.memory_sync_total
            .with_label_values(&[org, outcome])
            .inc();
    }

    /// Records one document the search indexer handled (§11c.3).
    pub fn observe_memory_index(&self, org: &str, outcome: &str) {
        self.memory_index_total
            .with_label_values(&[org, outcome])
            .inc();
    }

    /// Records a memory consolidation run reaching `state` (§11c.3).
    pub fn observe_memory_dream(&self, org: &str, state: &str) {
        self.memory_dreams_total
            .with_label_values(&[org, state])
            .inc();
    }

    /// Records how long a hybrid memory search took (§11c.3).
    pub fn observe_memory_search(&self, org: &str, seconds: f64) {
        self.memory_search_duration_seconds
            .with_label_values(&[org])
            .observe(seconds);
    }

    /// Sets the active-task gauge for `org`.
    pub fn set_active_tasks(&self, org: &str, count: i64) {
        self.active_tasks.with_label_values(&[org]).set(count);
    }

    /// Records that someone got a place in `group` after `seconds`.
    pub fn observe_lease_wait(&self, org: &str, group: &str, seconds: f64) {
        self.lease_group_wait_seconds
            .with_label_values(&[org, group])
            .observe(seconds.max(0.0));
    }

    /// Records a lease-group wait attributed to a specific turn `operation`
    /// while preserving [`Self::observe_lease_wait`] for existing dashboards.
    pub fn observe_lease_wait_for_operation(
        &self,
        org: &str,
        group: &str,
        operation: &str,
        seconds: f64,
    ) {
        let secs = seconds.max(0.0);
        self.lease_group_wait_seconds
            .with_label_values(&[org, group])
            .observe(secs);
        self.lease_group_operation_wait_seconds
            .with_label_values(&[org, group, operation])
            .observe(secs);
    }

    /// Sets how many places of `group` are in `state`: `used`, `waiting`,
    /// `resting`, or the group's `capacity`.
    pub fn set_lease_places(&self, org: &str, group: &str, state: &str, count: usize) {
        self.lease_group_places
            .with_label_values(&[org, group, state])
            .set(i64::try_from(count).unwrap_or(i64::MAX));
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

    /// Sets the open-approval gauge for `org`.
    pub fn set_approvals_open(&self, org: &str, count: i64) {
        self.approvals_open.with_label_values(&[org]).set(count);
    }

    /// Records one outcome grade (§6.4).
    pub fn observe_grade(&self, org: &str, passed: bool) {
        self.outcome_grades_total
            .with_label_values(&[org, if passed { "passed" } else { "failed" }])
            .inc();
    }

    /// Records one request the token endpoint of `org` answered (§7.6):
    /// `result` is `issued`, or the OAuth error code it was refused with.
    pub fn observe_token_exchange(&self, org: &str, result: &str) {
        self.token_exchanges_total
            .with_label_values(&[org, result])
            .inc();
    }

    /// Sets the failing-outbox-row gauge for `org`.
    pub fn set_outbox_failing_rows(&self, org: &str, count: i64) {
        self.outbox_failing_rows
            .with_label_values(&[org])
            .set(count);
    }

    /// Sets the failing-trigger-event gauge for `org`.
    pub fn set_trigger_events_failing(&self, org: &str, count: i64) {
        self.trigger_events_failing
            .with_label_values(&[org])
            .set(count);
    }

    /// Records whether NATS answered the last readiness check.
    pub fn set_nats_up(&self, up: bool) {
        self.nats_up.set(i64::from(up));
    }

    /// Observes one row's outbox lag for `org` in seconds.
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
}

impl daimyo_launcher::LaunchObserver for Metrics {
    fn launch_stage(
        &self,
        launch: daimyo_launcher::LaunchLabels<'_>,
        stage: &'static str,
        elapsed: Duration,
    ) {
        self.observe_launch_stage(launch, stage, elapsed.as_secs_f64());
    }
}

impl daimyo_events::PublishObserver for Metrics {
    /// Every acknowledged outbox row moves `outbox_lag_seconds`; a workflow
    /// step event also counts one `workflow_steps_total{type,state}`.
    fn published(&self, org: &str, lag: Duration, event: &CloudEvent) {
        self.observe_outbox_lag(org, lag.as_secs_f64());
        if event.r#type == daimyo_types::events::WORKFLOW_STEP_V1
            && let (Some(step_type), Some(state)) =
                (event.data["type"].as_str(), event.data["state"].as_str())
        {
            self.observe_workflow_step(step_type, state);
        }
    }

    /// A row that cannot publish is dead-lettered (§12.2): counted per org.
    fn dead_lettered(&self, org: &str) {
        self.outbox_dead_rows_total.with_label_values(&[org]).inc();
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
    fn launch_stages_are_counted_per_org_agent_workload_and_stage() {
        use daimyo_launcher::{LaunchLabels, LaunchObserver};

        let task = LaunchLabels {
            org: "seven30",
            agent: "marrow",
            workload: "task",
        };
        let resume = LaunchLabels {
            workload: "resume",
            ..task
        };
        let metrics = Metrics::new();
        metrics.launch_stage(task, "sandbox", Duration::from_millis(2_400));
        metrics.launch_stage(task, "sandbox", Duration::from_millis(1_600));
        metrics.launch_stage(resume, "sandbox", Duration::from_millis(3_000));
        metrics.observe_launch_stage(task, "total", 6.5);
        let body = metrics.render();
        for line in [
            "daimyo_launch_stage_seconds_count{agent=\"marrow\",org=\"seven30\",stage=\"sandbox\",workload=\"task\"} 2",
            "daimyo_launch_stage_seconds_sum{agent=\"marrow\",org=\"seven30\",stage=\"sandbox\",workload=\"task\"} 4",
            "daimyo_launch_stage_seconds_bucket{agent=\"marrow\",org=\"seven30\",stage=\"sandbox\",workload=\"task\",le=\"2\"} 1",
            "daimyo_launch_stage_seconds_count{agent=\"marrow\",org=\"seven30\",stage=\"sandbox\",workload=\"resume\"} 1",
            "daimyo_launch_stage_seconds_count{agent=\"marrow\",org=\"seven30\",stage=\"total\",workload=\"task\"} 1",
        ] {
            assert!(body.contains(line), "metrics hold {line}:\n{body}");
        }
    }

    #[test]
    fn cold_resume_stages_are_counted_per_stage() {
        let metrics = Metrics::new();
        metrics.observe_cold_resume_stage("seven30", "marrow", "message", "claim", -0.2);
        metrics.observe_cold_resume_stage("seven30", "marrow", "message", "launch", 9.0);
        metrics.observe_cold_resume_stage("seven30", "marrow", "message", "first_event", 20.0);
        let body = metrics.render();
        for line in [
            "daimyo_session_cold_resume_stage_seconds_sum{agent=\"marrow\",org=\"seven30\",stage=\"claim\",trigger=\"message\"} 0",
            "daimyo_session_cold_resume_stage_seconds_count{agent=\"marrow\",org=\"seven30\",stage=\"launch\",trigger=\"message\"} 1",
            "daimyo_session_cold_resume_stage_seconds_sum{agent=\"marrow\",org=\"seven30\",stage=\"first_event\",trigger=\"message\"} 20",
        ] {
            assert!(body.contains(line), "metrics hold {line}:\n{body}");
        }
    }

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
        metrics.set_active_tasks("o", 3);
        metrics.set_active_sandboxes("o", 1);
        metrics.set_lease_places("o", "g", "used", 1);
        metrics.observe_lease_wait("o", "g", 1.0);
        metrics.set_trigger_pending("o", 2);
        metrics.set_approvals_open("o", 4);
        metrics.set_outbox_failing_rows("o", 1);
        metrics.set_trigger_events_failing("o", 1);
        metrics.observe_outbox_lag("o", 0.5);
        metrics.observe_schedule_fire("o", "agent", "fired");
        metrics.observe_schedule_slots_skipped("o", 2);
        metrics.observe_memory_version("o", "written");
        metrics.observe_memory_sync("o", "synced");
        metrics.observe_memory_index("o", "indexed");
        metrics.observe_memory_dream("o", "candidate");
        metrics.observe_memory_search("o", 0.01);
        metrics.observe_eviction("o");
        metrics.observe_eviction("o");
        metrics.observe_cold_resume("o", "message", "lt_10mb", 1.5);
        let body = metrics.render();
        for name in [
            "daimyo_tasks_total",
            "daimyo_task_duration_seconds",
            "daimyo_admission_rejections_total",
            "daimyo_active_tasks",
            "daimyo_active_sandboxes",
            "daimyo_spend_usd_total",
            "daimyo_lease_adoptions_total",
            "daimyo_session_snapshots_total",
            "daimyo_session_evictions_total",
            "daimyo_outbox_lag_seconds",
            "daimyo_trigger_consumer_pending",
            "daimyo_workflow_steps_total",
            "daimyo_approvals_open",
            "daimyo_outbox_failing_rows",
            "daimyo_trigger_events_failing",
            "daimyo_schedule_fires_total",
            "daimyo_schedule_slots_skipped_total",
            "daimyo_memory_versions_total",
            "daimyo_memory_sync_total",
            "daimyo_memory_index_total",
            "daimyo_memory_dreams_total",
            "daimyo_memory_search_duration_seconds",
            "daimyo_session_cold_resume_seconds",
            "daimyo_session_cold_resume_stage_seconds",
            "daimyo_launch_stage_seconds",
        ] {
            assert!(body.contains(name), "metrics expose {name}");
        }
    }

    #[test]
    fn snapshot_changed_files_count_files_per_org() {
        let metrics = Metrics::new();
        assert!(
            metrics
                .render()
                .contains("# TYPE daimyo_session_snapshot_changed_files_total counter")
        );
        metrics.observe_snapshot_changed_files("o", 3);
        metrics.observe_snapshot_changed_files("o", 2);
        metrics.observe_snapshot_changed_files("other", 1);
        metrics.observe_snapshot_changed_files("legacy", 0);
        let body = metrics.render();
        for sample in [
            "daimyo_session_snapshot_changed_files_total{org=\"o\"} 5",
            "daimyo_session_snapshot_changed_files_total{org=\"other\"} 1",
            "daimyo_session_snapshot_changed_files_total{org=\"legacy\"} 0",
        ] {
            assert!(body.contains(sample), "missing {sample} in:\n{body}");
        }
    }

    /// The §12.6 counters must be registered, not only stubbed: a stub proves
    /// the name, only a registered collector exposes the samples.
    #[test]
    fn schedule_fires_expose_their_samples() {
        let metrics = Metrics::new();
        metrics.observe_schedule_fire("o", "agent", "fired");
        metrics.observe_schedule_fires("o", "agent", "skipped_missed", 3);
        metrics.observe_schedule_slots_skipped("o", 3);
        let body = metrics.render();
        for sample in [
            "daimyo_schedule_fires_total{kind=\"agent\",org=\"o\",result=\"fired\"} 1",
            "daimyo_schedule_fires_total{kind=\"agent\",org=\"o\",result=\"skipped_missed\"} 3",
            "daimyo_schedule_slots_skipped_total{org=\"o\"} 3",
        ] {
            assert!(body.contains(sample), "missing {sample} in:\n{body}");
        }
    }

    #[test]
    fn session_evictions_expose_their_samples() {
        let metrics = Metrics::new();
        metrics.observe_eviction("seven30");
        metrics.observe_eviction("seven30");
        metrics.observe_eviction("other");
        metrics.observe_eviction_canceled("seven30");
        let body = metrics.render();
        for sample in [
            "daimyo_session_evictions_total{org=\"seven30\",result=\"evicted\"} 2",
            "daimyo_session_evictions_total{org=\"other\",result=\"evicted\"} 1",
            "daimyo_session_evictions_total{org=\"seven30\",result=\"canceled\"} 1",
        ] {
            assert!(body.contains(sample), "missing {sample} in:\n{body}");
        }
    }

    #[test]
    fn cold_resumes_expose_their_samples() {
        let metrics = Metrics::new();
        metrics.observe_cold_resume("seven30", "message", "lt_10mb", 3.0);
        metrics.observe_cold_resume("seven30", "warm", "empty", -1.0);
        let body = metrics.render();
        for sample in [
            "daimyo_session_cold_resume_seconds_count{org=\"seven30\",trigger=\"message\",workspace=\"lt_10mb\"} 1",
            "daimyo_session_cold_resume_seconds_count{org=\"seven30\",trigger=\"warm\",workspace=\"empty\"} 1",
            "daimyo_session_cold_resume_seconds_sum{org=\"seven30\",trigger=\"warm\",workspace=\"empty\"} 0",
        ] {
            assert!(body.contains(sample), "missing {sample} in:\n{body}");
        }
        let warm = metrics
            .session_cold_resume_seconds
            .with_label_values(&["seven30", "empty", "warm"]);
        assert_eq!(warm.get_sample_count(), 1);
        assert_eq!(warm.get_sample_sum(), 0.0, "skew is clamped to zero");
    }

    #[test]
    fn workspace_buckets_cover_the_saved_sizes() {
        let ten_mb = 10 * 1024 * 1024;
        assert_eq!(workspace_bucket(0), "empty");
        assert_eq!(workspace_bucket(1), "lt_10mb");
        assert_eq!(workspace_bucket(ten_mb - 1), "lt_10mb");
        assert_eq!(workspace_bucket(ten_mb), "lt_100mb");
        assert_eq!(workspace_bucket(100 * 1024 * 1024), "lt_1gb");
        assert_eq!(workspace_bucket(1024 * 1024 * 1024), "ge_1gb");
    }

    #[test]
    fn spend_counts_fractions_of_a_cent_in_usd() {
        let metrics = Metrics::new();
        let observe = |usd: f64| {
            metrics.observe_terminal(TerminalObservation {
                org: "o",
                project: "p",
                agent: "a",
                state: "succeeded",
                reason: "none",
                duration_secs: 1.0,
                spend_usd: Some(usd),
            })
        };
        observe(0.001);
        let spend = metrics.spend_usd_total.with_label_values(&["o", "p", "a"]);
        assert!((spend.get() - 0.001).abs() < 1e-12, "{}", spend.get());
        assert!(
            metrics
                .render()
                .contains(r#"daimyo_spend_usd_total{agent="a",org="o",project="p"} 0.001"#),
            "the exposition carries USD, not cents"
        );
        observe(0.0005);
        observe(-1.0);
        assert!((spend.get() - 0.0015).abs() < 1e-12, "{}", spend.get());
    }

    #[test]
    fn published_rows_move_outbox_lag_and_workflow_steps() {
        use daimyo_events::PublishObserver;

        let metrics = Metrics::new();
        let event = |kind: &str, data: serde_json::Value| {
            CloudEvent::new(
                "/orgs/o/projects/p".to_owned(),
                "workflows/w/runs/r".to_owned(),
                kind,
                0,
                data,
            )
        };
        metrics.published(
            "o",
            Duration::from_millis(250),
            &event(
                daimyo_types::events::WORKFLOW_STEP_V1,
                serde_json::json!({"type": "agent", "state": "succeeded"}),
            ),
        );
        metrics.published(
            "o",
            Duration::from_secs(2),
            &event(
                daimyo_types::events::TASK_STATE_V1,
                serde_json::json!({"state": "running"}),
            ),
        );
        let lag = metrics.outbox_lag_seconds.with_label_values(&["o"]);
        assert_eq!(lag.get_sample_count(), 2);
        assert!((lag.get_sample_sum() - 2.25).abs() < 1e-9);
        assert_eq!(
            metrics
                .workflow_steps_total
                .with_label_values(&["agent", "succeeded"])
                .get(),
            1
        );
    }

    #[test]
    fn dead_lettered_rows_count_per_org() {
        use daimyo_events::PublishObserver;

        let metrics = Metrics::new();
        metrics.dead_lettered("o");
        metrics.dead_lettered("o");
        assert_eq!(
            metrics
                .outbox_dead_rows_total
                .with_label_values(&["o"])
                .get(),
            2
        );
        assert!(
            metrics
                .render()
                .contains(r#"daimyo_outbox_dead_rows_total{org="o"} 2"#),
            "the dead-letter counter is exposed"
        );
    }

    #[test]
    fn task_duration_uses_long_running_task_buckets() {
        let metrics = Metrics::new();
        metrics.observe_terminal(TerminalObservation {
            org: "seven30",
            project: "marrow",
            agent: "marrow-author",
            state: "succeeded",
            reason: "none",
            duration_secs: 45.0,
            spend_usd: None,
        });
        let body = metrics.render();
        for expected in [
            r#"daimyo_task_duration_seconds_bucket{agent="marrow-author",org="seven30",project="marrow",le="1"} 0"#,
            r#"daimyo_task_duration_seconds_bucket{agent="marrow-author",org="seven30",project="marrow",le="30"} 0"#,
            r#"daimyo_task_duration_seconds_bucket{agent="marrow-author",org="seven30",project="marrow",le="60"} 1"#,
            r#"daimyo_task_duration_seconds_bucket{agent="marrow-author",org="seven30",project="marrow",le="3600"} 1"#,
        ] {
            assert!(body.contains(expected), "missing {expected} in:\n{body}");
        }
        assert!(
            !body.contains(r#"daimyo_task_duration_seconds_bucket{agent="marrow-author",org="seven30",project="marrow",le="0.005"}"#),
            "default HTTP buckets must not be used for task duration:\n{body}"
        );
    }

    #[test]
    fn lease_wait_by_operation_exposes_operation_label() {
        let metrics = Metrics::new();
        metrics.observe_lease_wait_for_operation(
            "personal",
            "cicada-agents",
            "verify-outcome",
            42.0,
        );
        let body = metrics.render();
        for expected in [
            r#"daimyo_lease_group_wait_seconds_count{group="cicada-agents",org="personal"} 1"#,
            r#"daimyo_lease_group_operation_wait_seconds_count{group="cicada-agents",operation="verify-outcome",org="personal"} 1"#,
            r#"daimyo_lease_group_operation_wait_seconds_sum{group="cicada-agents",operation="verify-outcome",org="personal"} 42"#,
        ] {
            assert!(body.contains(expected), "missing {expected} in:\n{body}");
        }
    }
}
