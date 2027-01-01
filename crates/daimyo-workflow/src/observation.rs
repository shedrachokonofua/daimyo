//! Unified durable observation runner driving native lifecycle events,
//! startup & periodic approval reconciliation, external MCP SEP-3415 event
//! consumers, observed HTTP/MCP diff readers, progress-driven inactivity
//! escalations, pre-admission checks, bounded reader sharing, and replayable
//! findings — with zero model calls when idle and zero resident agent pods.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};
use daimyo_broker::SecretStore;
use daimyo_events::NatsRouter;
use daimyo_expr::{Expr, Scope};
use daimyo_identity::TaskTokenIssuer;
use daimyo_store::event_subscriptions::{self, CheckpointUpdate, EventSubscriptionRow};
use daimyo_store::log_wake::LogWake;
use daimyo_types::crd::{GrantAuth, GrantSpec, SessionTargetSpec, SwarmTriggerTarget};
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SessionId, SwarmId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use daimyo_types::trigger_source::{
    DeliveryDisposition, FindingState, HeartbeatPolicy, InitialSampleMode, MissedDeadlinePolicy,
    NativeEventKind, ObservedReadSource, ProgressMatcher, SubscriptionTargetKind, TriggerSource,
    canonical_json_digest,
};
use futures::stream::{self, StreamExt};
use prometheus::{Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, Opts, Registry};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::admission::{AuthzSource, TriggerKeyPolicy, WorkflowAdmission};
use crate::call::{CallIdentity, check_mcp_unattended_read, execute_observed_read};
use crate::engine::WorkflowDeps;
use crate::launcher::{CreateTaskRequest, SwarmTriggerRequest};
use crate::mcp_event_client::{McpEventError, authorize_mcp_event, fetch_mcp_events};
use crate::native_events::{
    NativeEventError, approval_finding_value, authorize_native_source, canonical_approval_event,
    head_native_cursor, read_native_page, reconcile_approvals,
};
use crate::view::StartWorkflow;

/// Default background scan backstop.
pub const DEFAULT_BACKSTOP: Duration = Duration::from_secs(2);
/// Default claim lease duration (exceeds max 300s upstream read timeout — H2).
const CLAIM_LEASE_SECS: i64 = 360;
/// Maximum subscriptions claimed per tick.
const CLAIM_BATCH: i64 = 64;
/// Default periodic approval reconciliation cadence when omitted.
const DEFAULT_RECONCILE_SECS: i64 = 60;
/// Default poll interval independent from `reconcileEvery`.
const DEFAULT_POLL_SECS: i64 = 5;
/// Maximum bounded concurrency across reader groups per tick.
const DEFAULT_GROUP_CONCURRENCY: usize = 8;
/// Maximum causal hop count before suppressing potential self-triggering loops.
pub const MAX_CAUSAL_HOP: i32 = 8;
/// Retention window for settled delivery ledger rows (days).
const DELIVERY_RETENTION_DAYS: i64 = 30;
/// Maximum retry attempts on a single pending delivery before quarantining it
/// as `failed` so persistent errors (e.g. `Conflict`) never wedge a subscription (R4-1).
const MAX_DELIVERY_ATTEMPTS: i32 = 8;

/// Prometheus operational metrics for durable observations.
#[derive(Clone)]
pub struct ObservationMetrics {
    /// Event occurrence-to-delivery latency distribution (p50/p95).
    pub delivery_latency_seconds: Histogram,
    /// Upstream reads executed with zero resulting wakes/changes.
    pub idle_reads_total: IntCounter,
    /// Distinct active upstream readers after equivalent-subscriber sharing.
    pub upstream_connections: IntGauge,
    /// Suppressed wakes broken down by disposition reason.
    pub suppressed_wakes_total: IntCounterVec,
    /// Maximum observed replay lag across active readers (seconds).
    pub replay_lag_seconds: IntGauge,
    /// Model turns admitted via observation triggers/heartbeats.
    pub turn_admissions_total: IntCounter,
    /// Observation read/delivery failures broken down by category.
    pub failures_total: IntCounterVec,
}

impl ObservationMetrics {
    /// Registers observation metrics into `registry` (or standalone defaults).
    pub fn register(registry: Option<&Registry>) -> Self {
        let delivery_latency_seconds = Histogram::with_opts(
            HistogramOpts::new(
                "daimyo_observation_delivery_latency_seconds",
                "Event-to-delivery latency for durable observations",
            )
            .buckets(vec![0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 60.0]),
        )
        .expect("valid histogram");
        let idle_reads_total = IntCounter::new(
            "daimyo_observation_idle_reads_total",
            "Observation reads that yielded zero changes or wakes",
        )
        .expect("valid counter");
        let upstream_connections = IntGauge::new(
            "daimyo_observation_upstream_connections",
            "Distinct active upstream readers after sharing",
        )
        .expect("valid gauge");
        let suppressed_wakes_total = IntCounterVec::new(
            Opts::new(
                "daimyo_observation_suppressed_wakes_total",
                "Observation occurrences suppressed before target admission",
            ),
            &["reason"],
        )
        .expect("valid counter vec");
        let replay_lag_seconds = IntGauge::new(
            "daimyo_observation_replay_lag_seconds",
            "Observed replay lag across active subscriptions in seconds",
        )
        .expect("valid gauge");
        let turn_admissions_total = IntCounter::new(
            "daimyo_observation_turn_admissions_total",
            "Model turns admitted from observations and heartbeats",
        )
        .expect("valid counter");
        let failures_total = IntCounterVec::new(
            Opts::new(
                "daimyo_observation_failures_total",
                "Observation read, authz, and delivery failures",
            ),
            &["reason"],
        )
        .expect("valid counter vec");

        if let Some(reg) = registry {
            let _ = reg.register(Box::new(delivery_latency_seconds.clone()));
            let _ = reg.register(Box::new(idle_reads_total.clone()));
            let _ = reg.register(Box::new(upstream_connections.clone()));
            let _ = reg.register(Box::new(suppressed_wakes_total.clone()));
            let _ = reg.register(Box::new(replay_lag_seconds.clone()));
            let _ = reg.register(Box::new(turn_admissions_total.clone()));
            let _ = reg.register(Box::new(failures_total.clone()));
        }
        Self {
            delivery_latency_seconds,
            idle_reads_total,
            upstream_connections,
            suppressed_wakes_total,
            replay_lag_seconds,
            turn_admissions_total,
            failures_total,
        }
    }
}

/// Dependencies needed to run durable observations.
#[derive(Clone)]
pub struct ObservationDeps {
    /// Workflow/store/launcher dependencies.
    pub workflow: Arc<WorkflowDeps>,
    /// Cedar authorizer provider.
    pub authz: Arc<dyn AuthzSource>,
    /// Optional JetStream router (required for `workflow.events` and `machine.events`).
    pub nats: Option<NatsRouter>,
    /// Redirect-free outbound HTTP client for approved HTTP/MCP reads and events.
    pub http: reqwest::Client,
    /// Secret store for grant credentials.
    pub secrets: Arc<dyn SecretStore>,
    /// Optional task-token issuer for `TaskToken` grant auth.
    pub task_issuer: Option<Arc<TaskTokenIssuer>>,
    /// Prometheus metrics.
    pub metrics: ObservationMetrics,
    /// Backstop wake interval.
    pub backstop: Duration,
}

/// Outcome of dry-run evaluating one sample occurrence against a subscription
/// or trigger definition (zero inference, zero target contact).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExplainOutcome {
    /// Would this occurrence be routed to the destination?
    pub would_deliver: bool,
    /// Predicted disposition name (`delivered`, `suppressed_filter`, etc.).
    pub disposition: String,
    /// Human-readable reason explaining the decision.
    pub reason: String,
    /// Whether this occurrence qualifies as forward progress for inactivity clocks.
    pub counts_as_progress: bool,
    /// Whether this occurrence matches a terminal completion event.
    pub is_terminal: bool,
    /// Projected input value if delivered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projected_input: Option<Value>,
}

/// Supervised background runner for runtime subscriptions & heartbeats.
pub struct ObservationRunner {
    deps: ObservationDeps,
}

impl ObservationRunner {
    /// Constructs a new runner.
    pub fn new(deps: ObservationDeps) -> Self {
        Self { deps }
    }

    /// Runs continuously until `shutdown` is canceled.
    pub async fn run(self, shutdown: CancellationToken) {
        let mut wake = LogWake::work(&self.deps.workflow.store, "observations");
        let mut last_prune = Utc::now();
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            let now = Utc::now();
            if let Err(err) = self.tick(now).await {
                warn!(error = %problem_msg(&err), "observation tick failed");
            }
            if (now - last_prune).num_seconds() >= 3600 {
                last_prune = now;
                self.prune_old_deliveries(now).await;
            }
            tokio::select! {
                () = shutdown.cancelled() => break,
                () = wake.changed() => { wake.drain(); }
                () = tokio::time::sleep(self.deps.backstop) => {}
            }
        }
    }

    async fn prune_old_deliveries(&self, now: DateTime<Utc>) {
        let cutoff = now - chrono::Duration::days(DELIVERY_RETENTION_DAYS);
        if let Ok(mut conn) = self.deps.workflow.store.engine_conn().await {
            match event_subscriptions::prune_deliveries_before(&mut conn, cutoff, 2_000).await {
                Ok(n) if n > 0 => debug!(pruned = n, "pruned old observation delivery rows"),
                Ok(_) => {}
                Err(err) => warn!(error = %err, "failed to prune old observation deliveries"),
            }
        }
    }

    /// Executes one bounded tick: expires overdue and terminal-task subscriptions,
    /// claims due subscriptions with monotonic lease tokens, groups equivalent
    /// readers by `reader_key`, and processes groups with bounded concurrency.
    pub async fn tick(&self, now: DateTime<Utc>) -> Result<usize, Problem> {
        let mut tx = self
            .deps
            .workflow
            .store
            .engine_tx()
            .await
            .map_err(unavailable)?;
        let expired = event_subscriptions::expire_due(&mut tx, now)
            .await
            .map_err(unavailable)?;
        let expired_tasks = event_subscriptions::expire_bound_tasks(&mut tx)
            .await
            .map_err(unavailable)?;
        if expired > 0 || expired_tasks > 0 {
            debug!(
                expired,
                expired_tasks, "expired overdue or terminal-task event subscriptions"
            );
        }
        let lease_until = now + chrono::Duration::seconds(CLAIM_LEASE_SECS);
        let claimed = event_subscriptions::claim_due(&mut tx, now, lease_until, CLAIM_BATCH)
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;

        let mut groups: BTreeMap<String, Vec<EventSubscriptionRow>> = BTreeMap::new();
        for sub in claimed {
            groups.entry(sub.reader_key.clone()).or_default().push(sub);
        }
        // Keep distinct upstream reader gauge reflecting all active/degraded readers in store.
        let total_readers = match self.deps.workflow.store.engine_conn().await {
            Ok(mut conn) => sqlx::query_scalar::<_, i64>(
                "SELECT count(DISTINCT reader_key) FROM event_subscriptions WHERE status IN ('active','degraded')",
            )
            .fetch_one(&mut *conn)
            .await
            .unwrap_or(groups.len() as i64),
            Err(_) => groups.len() as i64,
        };
        self.deps.metrics.upstream_connections.set(total_readers);

        let group_list: Vec<(String, Vec<EventSubscriptionRow>)> = groups.into_iter().collect();
        let results: Vec<usize> = stream::iter(group_list)
            .map(|(reader_key, subs)| async move {
                self.process_reader_group(&reader_key, subs, now).await
            })
            .buffer_unordered(DEFAULT_GROUP_CONCURRENCY)
            .collect()
            .await;

        Ok(results.into_iter().sum())
    }

    async fn process_reader_group(
        &self,
        reader_key: &str,
        subs: Vec<EventSubscriptionRow>,
        now: DateTime<Utc>,
    ) -> usize {
        let mut shared_mcp_cache: HashMap<
            Option<String>,
            Result<crate::mcp_event_client::McpEventBatch, McpEventError>,
        > = HashMap::new();
        let mut shared_obs_cache: Option<Result<Value, String>> = None;
        let mut handled = 0usize;

        for sub in subs {
            // Renew lease before each subscription in the group and confirm fence.
            let lease_until = Utc::now() + chrono::Duration::seconds(CLAIM_LEASE_SECS);
            let live = match self.deps.workflow.store.engine_conn().await {
                Ok(mut conn) => event_subscriptions::renew_lease(
                    &mut conn,
                    &sub.id,
                    sub.generation,
                    sub.lease_token,
                    lease_until,
                )
                .await
                .unwrap_or(false),
                Err(_) => false,
            };
            if !live {
                continue;
            }
            self.evaluate_subscription(
                &sub,
                reader_key,
                &mut shared_mcp_cache,
                &mut shared_obs_cache,
                now,
            )
            .await;
            handled += 1;
        }
        handled
    }

    async fn evaluate_subscription(
        &self,
        sub: &EventSubscriptionRow,
        reader_key: &str,
        shared_mcp_cache: &mut HashMap<
            Option<String>,
            Result<crate::mcp_event_client::McpEventBatch, McpEventError>,
        >,
        shared_obs_cache: &mut Option<Result<Value, String>>,
        now: DateTime<Utc>,
    ) {
        let source: TriggerSource = match serde_json::from_value(sub.source.clone()) {
            Ok(s) => s,
            Err(err) => {
                self.mark_degraded(sub, "invalid_source", &err.to_string(), now)
                    .await;
                return;
            }
        };
        // Fail closed on corrupt policy JSON instead of dropping budgets/hours/checks.
        let policy: HeartbeatPolicy = match &sub.policy {
            None => HeartbeatPolicy::default(),
            Some(v) => match serde_json::from_value(v.clone()) {
                Ok(p) => p,
                Err(err) => {
                    self.mark_degraded(sub, "invalid_policy", &err.to_string(), now)
                        .await;
                    return;
                }
            },
        };
        let owner: Principal = match serde_json::from_value(sub.owner_principal.clone()) {
            Ok(p) => p,
            Err(err) => {
                self.mark_degraded(sub, "invalid_owner_principal", &err.to_string(), now)
                    .await;
                return;
            }
        };

        // Drain any crash-recovered `pending` delivery intents BEFORE reading new
        // occurrences or advancing cursors (commit-before-advance!).
        let mut tracker = InactivityTracker::from_sub(sub, &policy);
        // Track a single `last_delivered_at` across drain + all read loops so
        // cooldown stops bursts within a page too (R4-3).
        let mut last_delivered_at = sub.last_delivered_at;
        if !self
            .drain_pending_deliveries(
                sub,
                &owner,
                &policy,
                &mut tracker,
                &mut last_delivered_at,
                now,
            )
            .await
        {
            return;
        }

        // Check lifetime budget for reads.
        if let Some(max_reads) = policy.max_reads
            && (sub.reads_count as u64) >= max_reads
        {
            self.deps
                .metrics
                .suppressed_wakes_total
                .with_label_values(&["budget_reads"])
                .inc();
            self.record_suppression_only(
                sub,
                DeliveryDisposition::SuppressedBudget,
                "maxReads budget exhausted",
                now + chrono::Duration::seconds(300),
            )
            .await;
            return;
        }

        // Report missed explicit deadline after downtime.
        if let Some(due) = sub.next_check_at
            && (now - due).num_seconds() > 60
            && policy.missed_deadline == MissedDeadlinePolicy::ReportMissed
        {
            warn!(
                subscription = %sub.id,
                due = %due,
                "observation missed explicit deadline; reconciling once"
            );
        }

        // Honor shared upstream `retry_after_at` backoff persisted in `event_reader_states`.
        if matches!(
            source,
            TriggerSource::McpEvent(_) | TriggerSource::ObservedRead(_)
        ) && let Ok(mut conn) = self.deps.workflow.store.engine_conn().await
            && let Ok(Some(rs)) = event_subscriptions::get_reader_state(&mut conn, reader_key).await
            && let Some(retry_at) = rs.retry_after_at
            && retry_at > now
        {
            self.commit_simple_update(
                sub,
                CheckpointUpdate {
                    next_check_at: Some(retry_at),
                    ..Default::default()
                },
            )
            .await;
            return;
        }

        // Read new events FIRST so progress arriving during a poll gap or outage
        // advances the inactivity deadline before escalation is checked!
        match &source {
            TriggerSource::Nats { .. } => {
                // NATS delivery runs in `TriggerConsumer`; advance heartbeat so expiry/inactivity run.
                let next = next_heartbeat_time(&policy, now);
                if !self
                    .finalize_inactivity(
                        sub,
                        &owner,
                        &policy,
                        &mut tracker,
                        &mut last_delivered_at,
                        now,
                    )
                    .await
                {
                    return;
                }
                self.commit_simple_update(
                    sub,
                    tracker.apply_to(CheckpointUpdate {
                        next_check_at: Some(next),
                        last_success_at: Some(now),
                        ..Default::default()
                    }),
                )
                .await;
            }
            TriggerSource::Native(native_src) => {
                self.evaluate_native(
                    sub,
                    &owner,
                    native_src,
                    &policy,
                    &mut tracker,
                    &mut last_delivered_at,
                    now,
                )
                .await;
            }
            TriggerSource::McpEvent(mcp_src) => {
                self.evaluate_mcp_event(
                    sub,
                    reader_key,
                    &owner,
                    mcp_src,
                    &policy,
                    shared_mcp_cache,
                    &mut tracker,
                    &mut last_delivered_at,
                    now,
                )
                .await;
            }
            TriggerSource::ObservedRead(obs_src) => {
                self.evaluate_observed_read(
                    sub,
                    reader_key,
                    &owner,
                    obs_src,
                    &policy,
                    shared_obs_cache,
                    &mut tracker,
                    &mut last_delivered_at,
                    now,
                )
                .await;
            }
        }
    }

    /// Attempts to dispatch every durable `pending` delivery intent for this
    /// subscription through the unified policy gate (`activeHours`, `cooldown`,
    /// `check`, hop limit, self-loop), settling machine targets in-tx (N-1) and
    /// quarantining permanent `ProblemKind` failures without blocking healthy
    /// events behind them (N-4).
    ///
    /// Returns `false` only if a transient error leaves a row `pending`
    /// (preventing cursor advancement until durable delivery succeeds).
    async fn drain_pending_deliveries(
        &self,
        sub: &EventSubscriptionRow,
        owner: &Principal,
        policy: &HeartbeatPolicy,
        tracker: &mut InactivityTracker,
        last_delivered_at: &mut Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> bool {
        let pending = match self.deps.workflow.store.engine_conn().await {
            Ok(mut conn) => match event_subscriptions::list_pending_deliveries(
                &mut conn,
                &sub.id,
                sub.generation,
                50,
            )
            .await
            {
                Ok(rows) => rows,
                Err(err) => {
                    self.mark_degraded(sub, "pending_read_failed", &err.to_string(), now)
                        .await;
                    return false;
                }
            },
            Err(err) => {
                self.mark_degraded(sub, "store_unavailable", &err.to_string(), now)
                    .await;
                return false;
            }
        };
        if pending.is_empty() {
            return true;
        }
        let target_kind = SubscriptionTargetKind::parse(&sub.target_kind)
            .unwrap_or(SubscriptionTargetKind::FindingOnly);
        for row in pending {
            let Some(payload) = row.payload.as_ref() else {
                if let Ok(mut conn) = self.deps.workflow.store.engine_conn().await {
                    let _ = event_subscriptions::record_delivery_attempt_error(
                        &mut conn,
                        row.id,
                        "pending delivery missing payload",
                        true,
                    )
                    .await;
                }
                continue;
            };
            let subject = payload["subject"].as_str().unwrap_or_default();
            let Ok(event) = serde_json::from_value::<CloudEvent>(payload["event"].clone()) else {
                if let Ok(mut conn) = self.deps.workflow.store.engine_conn().await {
                    let _ = event_subscriptions::record_delivery_attempt_error(
                        &mut conn,
                        row.id,
                        "pending delivery has unreadable event payload",
                        true,
                    )
                    .await;
                }
                continue;
            };
            let input = payload["input"].clone();
            if row.source_key != "inactivity" {
                tracker.observe(sub, policy, &event, Some(subject));
            }
            // Enforce unified policy gate (`hop`, self-loop, `activeHours`, `cooldown`, `check`)
            // on queued rows too (N-3 / H-4).
            let mut gated_sub = sub.clone();
            gated_sub.last_delivered_at = *last_delivered_at;
            match self
                .evaluate_policy_gate(
                    &gated_sub,
                    owner,
                    policy,
                    &row.source_key,
                    row.occurrence_time,
                    &event,
                    None,
                    target_kind,
                    now,
                )
                .await
            {
                Ok(PolicyGate::Allow) => {}
                Ok(PolicyGate::Suppress {
                    disposition,
                    reason,
                }) => {
                    if let Ok(mut conn) = self.deps.workflow.store.engine_conn().await {
                        let _ = event_subscriptions::settle_delivery_suppressed(
                            &mut conn,
                            row.id,
                            disposition.as_str(),
                            &reason,
                        )
                        .await;
                    }
                    continue;
                }
                Err(err) if err.is_permanent() || row.attempts + 1 >= MAX_DELIVERY_ATTEMPTS => {
                    if let Ok(mut conn) = self.deps.workflow.store.engine_conn().await {
                        let _ = event_subscriptions::record_delivery_attempt_error(
                            &mut conn,
                            row.id,
                            &err.message,
                            true,
                        )
                        .await;
                    }
                    self.commit_simple_update(
                        sub,
                        CheckpointUpdate {
                            failures_delta: 1,
                            last_disposition: Some(DeliveryDisposition::Failed.as_str()),
                            last_error: Some(Some(&err.message)),
                            keep_lease: true,
                            ..Default::default()
                        },
                    )
                    .await;
                    continue;
                }
                Err(err) => {
                    if let Ok(mut conn) = self.deps.workflow.store.engine_conn().await {
                        let _ = event_subscriptions::record_delivery_attempt_error(
                            &mut conn,
                            row.id,
                            &err.message,
                            false,
                        )
                        .await;
                    }
                    let backoff_secs = (5i64 * (1i64 << row.attempts.clamp(0, 6))).min(300);
                    self.commit_simple_update(
                        sub,
                        CheckpointUpdate {
                            status: Some("degraded"),
                            degraded_reason: Some(Some("policy_check_failed")),
                            last_disposition: Some(DeliveryDisposition::Degraded.as_str()),
                            last_error: Some(Some(&err.message)),
                            next_check_at: Some(now + chrono::Duration::seconds(backoff_secs)),
                            failures_delta: 1,
                            ..Default::default()
                        },
                    )
                    .await;
                    return false;
                }
            }

            let dispatch_result: Result<DispatchOutcome, DispatchError> = match target_kind {
                SubscriptionTargetKind::FindingOnly => {
                    if let Ok(mut tx) = self.deps.workflow.store.engine_tx().await {
                        if let Err(err) =
                            event_subscriptions::settle_delivery_done(&mut tx, row.id, None).await
                        {
                            warn!(error = %err, delivery = row.id, "failed to settle finding-only pending row");
                            return false;
                        }
                        if let Err(err) = tx.commit().await {
                            warn!(error = %err, "failed committing finding-only pending row");
                            return false;
                        }
                    } else {
                        return false;
                    }
                    continue;
                }
                SubscriptionTargetKind::SessionMachine | SubscriptionTargetKind::SwarmMachine => {
                    // Deliver machine targets atomically inside the fenced transaction (N-1).
                    let ev_json = serde_json::to_value(&event).unwrap_or(Value::Null);
                    let ev_hop = event.data.get("hop").and_then(Value::as_i64).unwrap_or(0) as i32;
                    let mut tx = match self.deps.workflow.store.engine_tx().await {
                        Ok(t) => t,
                        Err(e) => {
                            let err = DispatchError::new(ProblemKind::Unavailable, e.to_string());
                            let backoff_secs = (5i64 * (1i64 << row.attempts.clamp(0, 6))).min(300);
                            self.commit_simple_update(
                                sub,
                                CheckpointUpdate {
                                    status: Some("degraded"),
                                    degraded_reason: Some(Some("store_unavailable")),
                                    last_error: Some(Some(&err.message)),
                                    next_check_at: Some(
                                        now + chrono::Duration::seconds(backoff_secs),
                                    ),
                                    failures_delta: 1,
                                    ..Default::default()
                                },
                            )
                            .await;
                            return false;
                        }
                    };
                    match event_subscriptions::lock_fenced_live(
                        &mut tx,
                        &sub.id,
                        sub.generation,
                        sub.lease_token,
                    )
                    .await
                    {
                        Ok(true) => {}
                        Ok(false) => return false,
                        Err(e) => {
                            warn!(error = %e, "failed locking subscription during machine drain");
                            return false;
                        }
                    }
                    match self
                        .deliver_machine_in_tx(
                            &mut tx,
                            sub,
                            owner,
                            target_kind,
                            subject,
                            &ev_json,
                            &row.upstream_event_id,
                            ev_hop + 1,
                        )
                        .await
                    {
                        Ok(()) => {
                            if let Err(err) =
                                event_subscriptions::settle_delivery_done(&mut tx, row.id, None)
                                    .await
                            {
                                warn!(error = %err, delivery = row.id, "failed settling machine delivery");
                                return false;
                            }
                            let _ = event_subscriptions::commit_checkpoint(
                                &mut tx,
                                &sub.id,
                                sub.generation,
                                sub.lease_token,
                                &tracker.apply_to(CheckpointUpdate {
                                    last_delivered_at: Some(now),
                                    deliveries_delta: 1,
                                    keep_lease: true,
                                    ..Default::default()
                                }),
                            )
                            .await;
                            if let Err(err) = tx.commit().await {
                                warn!(error = %err, "failed committing settled machine delivery");
                                return false;
                            }
                            *last_delivered_at = Some(now);
                            continue;
                        }
                        Err(err) => Err(err),
                    }
                }
                _ => {
                    self.dispatch_to_target(sub, owner, target_kind, subject, &event, input)
                        .await
                }
            };

            match dispatch_result {
                Ok(DispatchOutcome::Suppressed {
                    disposition,
                    reason,
                }) => {
                    if let Ok(mut tx) = self.deps.workflow.store.engine_tx().await {
                        if let Err(err) = event_subscriptions::settle_delivery_suppressed(
                            &mut tx,
                            row.id,
                            disposition.as_str(),
                            &reason,
                        )
                        .await
                        {
                            warn!(error = %err, delivery = row.id, "failed to settle suppressed delivery");
                            return false;
                        }
                        let _ = event_subscriptions::commit_checkpoint(
                            &mut tx,
                            &sub.id,
                            sub.generation,
                            sub.lease_token,
                            &tracker.apply_to(CheckpointUpdate {
                                suppressions_delta: 1,
                                last_disposition: Some(disposition.as_str()),
                                keep_lease: true,
                                ..Default::default()
                            }),
                        )
                        .await;
                        if let Err(err) = tx.commit().await {
                            warn!(error = %err, "failed committing suppressed delivery");
                            return false;
                        }
                    } else {
                        return false;
                    }
                }
                Ok(DispatchOutcome::Delivered { admitted_turn }) => {
                    if let Ok(mut tx) = self.deps.workflow.store.engine_tx().await {
                        if let Err(err) =
                            event_subscriptions::settle_delivery_done(&mut tx, row.id, None).await
                        {
                            warn!(error = %err, delivery = row.id, "failed to settle pending delivery");
                            return false;
                        }
                        if admitted_turn {
                            self.deps.metrics.turn_admissions_total.inc();
                        }
                        let _ = event_subscriptions::commit_checkpoint(
                            &mut tx,
                            &sub.id,
                            sub.generation,
                            sub.lease_token,
                            &tracker.apply_to(CheckpointUpdate {
                                last_delivered_at: Some(now),
                                deliveries_delta: 1,
                                turns_delta: i64::from(admitted_turn),
                                keep_lease: true,
                                ..Default::default()
                            }),
                        )
                        .await;
                        if let Err(err) = tx.commit().await {
                            warn!(error = %err, "failed committing settled delivery");
                            return false;
                        }
                        *last_delivered_at = Some(now);
                    } else {
                        return false;
                    }
                }
                Err(err) if err.is_permanent() || row.attempts + 1 >= MAX_DELIVERY_ATTEMPTS => {
                    // Quarantine permanent `ProblemKind` failures (e.g. schema mismatch,
                    // forbidden, not found) so one bad event never blocks healthy events
                    // behind it (N-4 / H-7).
                    if let Ok(mut conn) = self.deps.workflow.store.engine_conn().await {
                        let _ = event_subscriptions::record_delivery_attempt_error(
                            &mut conn,
                            row.id,
                            &err.message,
                            true,
                        )
                        .await;
                    }
                    self.deps
                        .metrics
                        .failures_total
                        .with_label_values(&["dispatch_permanent"])
                        .inc();
                    self.commit_simple_update(
                        sub,
                        CheckpointUpdate {
                            failures_delta: 1,
                            last_disposition: Some(DeliveryDisposition::Failed.as_str()),
                            last_error: Some(Some(&err.message)),
                            keep_lease: true,
                            ..Default::default()
                        },
                    )
                    .await;
                    continue;
                }
                Err(err) => {
                    if let Ok(mut conn) = self.deps.workflow.store.engine_conn().await {
                        let _ = event_subscriptions::record_delivery_attempt_error(
                            &mut conn,
                            row.id,
                            &err.message,
                            false,
                        )
                        .await;
                    }
                    let backoff_secs = (5i64 * (1i64 << row.attempts.clamp(0, 6))).min(300);
                    self.commit_simple_update(
                        sub,
                        CheckpointUpdate {
                            status: Some("degraded"),
                            degraded_reason: Some(Some("dispatch_retry_failed")),
                            last_disposition: Some(DeliveryDisposition::Degraded.as_str()),
                            last_error: Some(Some(&err.message)),
                            next_check_at: Some(now + chrono::Duration::seconds(backoff_secs)),
                            failures_delta: 1,
                            ..Default::default()
                        },
                    )
                    .await;
                    return false;
                }
            }
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_native(
        &self,
        sub: &EventSubscriptionRow,
        owner: &Principal,
        native_src: &daimyo_types::trigger_source::NativeEventSource,
        policy: &HeartbeatPolicy,
        tracker: &mut InactivityTracker,
        last_delivered_at: &mut Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) {
        let org: OrgName = match sub.org_id.parse() {
            Ok(o) => o,
            Err(_) => {
                self.mark_degraded(sub, "invalid_org", "invalid org id", now)
                    .await;
                return;
            }
        };
        let authorizer = match self.deps.authz.authorizer(&org).await {
            Ok(a) => a,
            Err(err) => {
                self.mark_degraded(sub, "authz_unavailable", &problem_msg(&err), now)
                    .await;
                return;
            }
        };
        let resolved = match authorize_native_source(
            &self.deps.workflow.store,
            &authorizer,
            owner,
            native_src,
        )
        .await
        {
            Ok(r) => r,
            Err(NativeEventError::Forbidden(msg)) => {
                self.mark_degraded(sub, "access_revoked", &msg, now).await;
                return;
            }
            Err(err) => {
                self.mark_degraded(sub, "native_source_error", &err.to_string(), now)
                    .await;
                return;
            }
        };

        // If watching a task that is already terminal before any new events arrive,
        // move inactivity state directly to `terminal` so no false stall fires!
        if let crate::native_events::ResolvedNativeSource::Task { ref task_id, .. } = resolved
            && let Ok(mut conn) = self.deps.workflow.store.engine_conn().await
            && let Ok(Some(task_row)) = daimyo_store::tasks::get(&mut conn, task_id).await
            && task_row.state.is_terminal()
        {
            tracker.mark_terminal();
        }

        // Approval monitors establish checkpoint FIRST, then reconcile all open
        // approvals so there is zero startup gap!
        if native_src.event == NativeEventKind::ApprovalEvents {
            let reconcile_interval = policy
                .reconcile_every
                .map(|d| d.as_secs() as i64)
                .unwrap_or(DEFAULT_RECONCILE_SECS);
            let need_reconcile = !sub.checkpoint_established
                || sub
                    .last_reconciled_at
                    .map(|ts| (now - ts).num_seconds())
                    .unwrap_or(i64::MAX)
                    >= reconcile_interval;

            let head_cursor = if !sub.checkpoint_established {
                if self.deps.nats.is_some() {
                    match head_native_cursor(
                        &self.deps.workflow.store,
                        self.deps.nats.as_ref(),
                        &resolved,
                    )
                    .await
                    {
                        Ok((c, _)) => c,
                        Err(err) => {
                            self.mark_degraded(sub, "checkpoint_error", &err.to_string(), now)
                                .await;
                            return;
                        }
                    }
                } else {
                    String::new()
                }
            } else {
                sub.cursor.clone().unwrap_or_default()
            };

            let mut degraded_reason: Option<String> = None;
            let mut reconciled_now: Option<DateTime<Utc>> = None;
            let mut reconcile_deliveries = 0i64;
            let mut reconcile_turns = 0i64;
            if need_reconcile {
                let snap = reconcile_approvals(
                    &self.deps.workflow.store,
                    &authorizer,
                    owner,
                    &org,
                    native_src.assignee.as_deref(),
                    2_000,
                    Duration::from_secs(15),
                )
                .await;
                match self
                    .apply_approval_snapshot(
                        sub,
                        owner,
                        policy,
                        tracker,
                        last_delivered_at,
                        &snap,
                        now,
                    )
                    .await
                {
                    Ok((drained_ok, d, t)) => {
                        reconcile_deliveries += d;
                        reconcile_turns += t;
                        if !drained_ok {
                            // Preserve backoff/degraded state set by drain (M-4).
                            return;
                        }
                    }
                    Err(err) => {
                        self.mark_degraded(sub, "reconcile_commit_failed", &err, now)
                            .await;
                        return;
                    }
                }
                if snap.complete {
                    reconciled_now = Some(now);
                } else {
                    if snap.degraded_reason.as_deref() == Some("approval_access_denied") {
                        // Throttle rescans to `reconcile_every` when an ordinary user simply has
                        // unreadable approvals alongside their own, while keeping status `degraded`.
                        reconciled_now = Some(now);
                    }
                    degraded_reason = snap
                        .degraded_reason
                        .or_else(|| Some("incomplete_snapshot".into()));
                }
            }

            // Only defer checkpoint establishment when the snapshot itself failed
            // (timeout/truncation/store error). When an ordinary user simply has
            // unreadable approvals alongside their own (`approval_access_denied`),
            // establish the checkpoint while keeping status `degraded` and refusing
            // to resolve absences (H-8).
            if !sub.checkpoint_established
                && degraded_reason
                    .as_deref()
                    .is_some_and(|r| r != "approval_access_denied")
            {
                let next = now + chrono::Duration::seconds(10);
                self.commit_simple_update(
                    sub,
                    CheckpointUpdate {
                        status: Some("degraded"),
                        degraded_reason: Some(degraded_reason.as_deref()),
                        next_check_at: Some(next),
                        reads_delta: 1,
                        failures_delta: 1,
                        ..Default::default()
                    },
                )
                .await;
                return;
            }

            // When JetStream is configured, also consume incremental retained `approval.events`
            // from `WORKFLOWS-<org>`. Without JetStream, reconciliation against PostgreSQL
            // stays authoritative.
            if self.deps.nats.is_some() && !head_cursor.is_empty() {
                let active_cursor = if !sub.checkpoint_established {
                    head_cursor
                } else {
                    sub.cursor.clone().unwrap_or(head_cursor)
                };
                match read_native_page(
                    &self.deps.workflow.store,
                    self.deps.nats.as_ref(),
                    &authorizer,
                    owner,
                    &resolved,
                    Some(&active_cursor),
                    100,
                )
                .await
                {
                    Ok(page) => {
                        let mut deliveries = reconcile_deliveries;
                        let mut suppressions = 0i64;
                        let mut turns = reconcile_turns;
                        let mut lag_ms: Option<i64> = None;
                        for occ in &page.events {
                            let ev_lag = (now - occ.event.time).num_milliseconds().max(0);
                            lag_ms = Some(lag_ms.map_or(ev_lag, |cur| cur.max(ev_lag)));
                            tracker.observe(sub, policy, &occ.event, Some(&occ.subject));
                            // Build the SAME canonical payload from the approval row that
                            // `apply_approval_snapshot` builds so filters never mismatch and
                            // lose wakes on the shared `approval:{id}:{state}` key (R4-2).
                            let (occ_source_key, occ_event_id, occ_event) = match (
                                occ.event.data.get("id").and_then(Value::as_str),
                                occ.event.data.get("state").and_then(Value::as_str),
                            ) {
                                (Some(aid), Some(state_str)) => {
                                    let canonical =
                                        match self.deps.workflow.store.engine_conn().await {
                                            Ok(mut conn) => {
                                                daimyo_store::approvals::get(&mut conn, aid)
                                                    .await
                                                    .ok()
                                                    .flatten()
                                                    .map(|row| {
                                                        canonical_approval_event(
                                                            &sub.org_id,
                                                            &row,
                                                            Some(state_str),
                                                            Some(&occ.event.data),
                                                            occ.sequence,
                                                            occ.event.time,
                                                        )
                                                    })
                                            }
                                            Err(_) => None,
                                        };
                                    (
                                        "approval_lifecycle".to_owned(),
                                        format!("approval:{aid}:{state_str}"),
                                        canonical.unwrap_or_else(|| occ.event.clone()),
                                    )
                                }
                                _ => (sub.source_key(), occ.event.id.clone(), occ.event.clone()),
                            };
                            let mut eval_sub = sub.clone();
                            eval_sub.last_delivered_at = *last_delivered_at;
                            match self
                                .process_occurrence(
                                    &eval_sub,
                                    owner,
                                    policy,
                                    &occ_source_key,
                                    &occ_event_id,
                                    occ_event.time,
                                    &occ.subject,
                                    &occ_event,
                                    None,
                                    now,
                                )
                                .await
                            {
                                Ok(ProcessOutcome::Delivered { admitted_turn }) => {
                                    *last_delivered_at = Some(now);
                                    deliveries += 1;
                                    if admitted_turn {
                                        turns += 1;
                                    }
                                    self.deps
                                        .metrics
                                        .delivery_latency_seconds
                                        .observe((ev_lag as f64) / 1000.0);
                                }
                                Ok(ProcessOutcome::Suppressed) => suppressions += 1,
                                Err(err) => {
                                    self.mark_degraded(sub, "delivery_failed", &err, now).await;
                                    return;
                                }
                            }
                        }
                        if deliveries == 0 {
                            self.deps.metrics.idle_reads_total.inc();
                        }
                        if let Some(ms) = lag_ms {
                            self.deps.metrics.replay_lag_seconds.set(ms / 1000);
                        }
                        // Preserve degraded state if a prior incomplete reconciliation hasn't healed.
                        let final_degraded =
                            degraded_reason.or(page.degraded_reason).or_else(|| {
                                if reconciled_now.is_none() && sub.status == "degraded" {
                                    sub.degraded_reason.clone()
                                } else {
                                    None
                                }
                            });
                        let status = if final_degraded.is_some() {
                            "degraded"
                        } else {
                            "active"
                        };
                        if !self
                            .finalize_inactivity(
                                sub,
                                owner,
                                policy,
                                tracker,
                                last_delivered_at,
                                now,
                            )
                            .await
                        {
                            return;
                        }
                        let next = next_heartbeat_time(policy, now);
                        self.commit_simple_update(
                            sub,
                            tracker.apply_to(CheckpointUpdate {
                                cursor: Some(&page.cursor),
                                mark_checkpoint_established: true,
                                status: Some(status),
                                degraded_reason: Some(final_degraded.as_deref()),
                                next_check_at: Some(next),
                                last_success_at: Some(now),
                                last_reconciled_at: reconciled_now,
                                last_error: if final_degraded.is_none() {
                                    Some(None)
                                } else {
                                    None
                                },
                                lag_ms,
                                reads_delta: 1,
                                deliveries_delta: deliveries,
                                suppressions_delta: suppressions,
                                turns_delta: turns,
                                ..Default::default()
                            }),
                        )
                        .await;
                    }
                    Err(err) => {
                        self.mark_degraded(sub, "native_read_failed", &err.to_string(), now)
                            .await;
                    }
                }
            } else {
                let final_degraded = degraded_reason.or_else(|| {
                    if reconciled_now.is_none() && sub.status == "degraded" {
                        sub.degraded_reason.clone()
                    } else {
                        None
                    }
                });
                let status = if final_degraded.is_some() {
                    "degraded"
                } else {
                    "active"
                };
                if !self
                    .finalize_inactivity(sub, owner, policy, tracker, last_delivered_at, now)
                    .await
                {
                    return;
                }
                let next = next_heartbeat_time(policy, now);
                self.commit_simple_update(
                    sub,
                    tracker.apply_to(CheckpointUpdate {
                        mark_checkpoint_established: reconciled_now.is_some(),
                        status: Some(status),
                        degraded_reason: Some(final_degraded.as_deref()),
                        next_check_at: Some(next),
                        last_success_at: Some(now),
                        last_reconciled_at: reconciled_now,
                        last_error: if final_degraded.is_none() {
                            Some(None)
                        } else {
                            None
                        },
                        reads_delta: 1,
                        deliveries_delta: reconcile_deliveries,
                        turns_delta: reconcile_turns,
                        ..Default::default()
                    }),
                )
                .await;
            }
            return;
        }

        // For workflow `waitEvent` subscriptions without an established cursor,
        // capture the JetStream head cursor FIRST, THEN check whether the target
        // workflow run is already terminal (using the real `WORKFLOW_RUN_V1` type)
        // so completions racing the check are never missed (R4-4).
        let mut initial_wf_cursor: Option<String> = None;
        if sub.target_kind == "wait_event"
            && !sub.checkpoint_established
            && let crate::native_events::ResolvedNativeSource::Workflow { ref run_id, .. } =
                resolved
        {
            if self.deps.nats.is_some() {
                match head_native_cursor(
                    &self.deps.workflow.store,
                    self.deps.nats.as_ref(),
                    &resolved,
                )
                .await
                {
                    Ok((c, _)) => initial_wf_cursor = Some(c),
                    Err(err) => {
                        self.mark_degraded(sub, "checkpoint_error", &err.to_string(), now)
                            .await;
                        return;
                    }
                }
            }
            let run_opt = match self.deps.workflow.store.engine_conn().await {
                Ok(mut conn) => daimyo_store::workflow_runs::get(&mut conn, run_id)
                    .await
                    .map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            };
            let run_row = match run_opt {
                Ok(r) => r,
                Err(err) => {
                    self.mark_degraded(sub, "workflow_read_failed", &err, now)
                        .await;
                    return;
                }
            };
            if let Some(run_row) = run_row
                && run_row.state.is_terminal()
            {
                let term_ev = CloudEvent::new(
                    format!("/orgs/{}/workflows/{run_id}", sub.org_id),
                    format!("workflows/{run_id}"),
                    daimyo_types::events::WORKFLOW_RUN_V1,
                    0,
                    json!({
                        "id": run_id,
                        "workflow": run_row.workflow,
                        "state": run_row.state.as_str(),
                    }),
                );
                let mut eval_sub = sub.clone();
                eval_sub.last_delivered_at = *last_delivered_at;
                match self
                    .process_occurrence(
                        &eval_sub,
                        owner,
                        policy,
                        &sub.source_key(),
                        &format!("workflow:{run_id}:{}", run_row.state.as_str()),
                        run_row.updated_at,
                        &format!("daimyo.{}.workflows.{run_id}", sub.org_id),
                        &term_ev,
                        None,
                        now,
                    )
                    .await
                {
                    Ok(ProcessOutcome::Delivered { .. }) => *last_delivered_at = Some(now),
                    Ok(ProcessOutcome::Suppressed) => {}
                    Err(err) => {
                        self.mark_degraded(sub, "delivery_failed", &err, now).await;
                        return;
                    }
                }
                tracker.mark_terminal();
            }
        }

        // Other native streams (`task.events`, `session.events`, `workflow.events`, `machine.events`).
        let read_cursor = sub.cursor.as_deref().or(initial_wf_cursor.as_deref());
        let page = match read_native_page(
            &self.deps.workflow.store,
            self.deps.nats.as_ref(),
            &authorizer,
            owner,
            &resolved,
            read_cursor,
            100,
        )
        .await
        {
            Ok(p) => p,
            Err(err) => {
                self.mark_degraded(sub, "native_read_failed", &err.to_string(), now)
                    .await;
                return;
            }
        };

        let mut deliveries = 0i64;
        let mut suppressions = 0i64;
        let mut turns = 0i64;
        let mut lag_ms: Option<i64> = None;

        for occ in &page.events {
            let ev_lag = (now - occ.event.time).num_milliseconds().max(0);
            lag_ms = Some(lag_ms.map_or(ev_lag, |cur| cur.max(ev_lag)));
            tracker.observe(sub, policy, &occ.event, Some(&occ.subject));
            let mut eval_sub = sub.clone();
            eval_sub.last_delivered_at = *last_delivered_at;
            match self
                .process_occurrence(
                    &eval_sub,
                    owner,
                    policy,
                    &sub.source_key(),
                    &occ.event.id,
                    occ.event.time,
                    &occ.subject,
                    &occ.event,
                    None,
                    now,
                )
                .await
            {
                Ok(ProcessOutcome::Delivered { admitted_turn }) => {
                    *last_delivered_at = Some(now);
                    deliveries += 1;
                    if admitted_turn {
                        turns += 1;
                    }
                    self.deps
                        .metrics
                        .delivery_latency_seconds
                        .observe((ev_lag as f64) / 1000.0);
                }
                Ok(ProcessOutcome::Suppressed) => suppressions += 1,
                Err(err) => {
                    self.mark_degraded(sub, "delivery_failed", &err, now).await;
                    return;
                }
            }
        }
        if deliveries == 0 {
            self.deps.metrics.idle_reads_total.inc();
        }
        if let Some(ms) = lag_ms {
            self.deps.metrics.replay_lag_seconds.set(ms / 1000);
        }
        if !self
            .finalize_inactivity(sub, owner, policy, tracker, last_delivered_at, now)
            .await
        {
            return;
        }
        let status = if page.degraded_reason.is_some() {
            "degraded"
        } else {
            "active"
        };
        let next = if page.has_more {
            now + chrono::Duration::milliseconds(200)
        } else {
            next_heartbeat_time(policy, now)
        };
        self.commit_simple_update(
            sub,
            tracker.apply_to(CheckpointUpdate {
                cursor: Some(&page.cursor),
                mark_checkpoint_established: true,
                status: Some(status),
                degraded_reason: Some(page.degraded_reason.as_deref()),
                next_check_at: Some(next),
                last_success_at: Some(now),
                lag_ms,
                reads_delta: 1,
                deliveries_delta: deliveries,
                suppressions_delta: suppressions,
                turns_delta: turns,
                ..Default::default()
            }),
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_mcp_event(
        &self,
        sub: &EventSubscriptionRow,
        reader_key: &str,
        owner: &Principal,
        mcp_src: &daimyo_types::trigger_source::McpEventSource,
        policy: &HeartbeatPolicy,
        shared_cache: &mut HashMap<
            Option<String>,
            Result<crate::mcp_event_client::McpEventBatch, McpEventError>,
        >,
        tracker: &mut InactivityTracker,
        last_delivered_at: &mut Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) {
        let (grants, org_openbao_path) = match self.load_authorized_grants(sub, owner).await {
            Ok(g) => g,
            Err(err) => {
                self.mark_degraded(sub, "grant_unavailable", &err.message, now)
                    .await;
                return;
            }
        };
        let Some(mcp_grant) = grants
            .iter()
            .find(|g| g.name == mcp_src.grant)
            .and_then(|g| g.mcp.as_ref())
        else {
            self.mark_degraded(
                sub,
                "grant_revoked",
                &format!("mcp grant {:?} not found or revoked", mcp_src.grant),
                now,
            )
            .await;
            return;
        };
        // Always authorize against this subscriber's live grant BEFORE reading cache!
        if let Err(err) = authorize_mcp_event(mcp_grant, mcp_src) {
            self.mark_degraded(sub, "access_revoked", &err.to_string(), now)
                .await;
            return;
        }
        if matches!(mcp_grant.auth, Some(GrantAuth::TaskToken { .. })) {
            self.mark_degraded(
                sub,
                "task_token_unsupported",
                "taskToken grants are not yet supported for unattended MCP event readers",
                now,
            )
            .await;
            return;
        }

        let cache_key = sub.cursor.clone();
        let batch_res = if let Some(cached) = shared_cache.get(&cache_key) {
            cached.clone()
        } else {
            let res = fetch_mcp_events(
                &self.deps.http,
                self.deps.secrets.as_ref(),
                Some(org_openbao_path.as_str()),
                self.deps.task_issuer.as_deref(),
                None,
                mcp_grant,
                mcp_src,
                sub.cursor.as_deref(),
                Duration::from_secs(15),
            )
            .await;
            shared_cache.insert(cache_key, res.clone());
            res
        };

        let batch = match batch_res {
            Ok(b) => b,
            Err(McpEventError::Forbidden(msg)) => {
                self.mark_degraded(sub, "access_revoked", &msg, now).await;
                return;
            }
            Err(McpEventError::Degraded { code, message }) => {
                self.mark_degraded(sub, &code, &message, now).await;
                return;
            }
            Err(McpEventError::Retryable {
                retry_after_ms,
                message,
            }) => {
                self.deps
                    .metrics
                    .failures_total
                    .with_label_values(&["mcp_retryable"])
                    .inc();
                let retry_at = now + chrono::Duration::milliseconds(retry_after_ms as i64);
                if let Ok(mut conn) = self.deps.workflow.store.engine_conn().await {
                    let _ = event_subscriptions::upsert_reader_state(
                        &mut conn,
                        reader_key,
                        &sub.org_id,
                        &sub.source,
                        None,
                        false,
                        None,
                        None,
                        Some(&message),
                        Some("upstream_retryable"),
                        None,
                        Some(retry_at),
                    )
                    .await;
                }
                self.commit_simple_update(
                    sub,
                    CheckpointUpdate {
                        status: Some("degraded"),
                        degraded_reason: Some(Some("upstream_retryable")),
                        last_error: Some(Some(&message)),
                        next_check_at: Some(retry_at),
                        reads_delta: 1,
                        failures_delta: 1,
                        ..Default::default()
                    },
                )
                .await;
                return;
            }
            Err(McpEventError::StreamUnsupported(msg)) => {
                self.mark_degraded(sub, "stream_unsupported", &msg, now)
                    .await;
                return;
            }
        };

        let mut deliveries = 0i64;
        let mut suppressions = 0i64;
        let mut turns = 0i64;
        let mut lag_ms: Option<i64> = None;
        for ev in &batch.events {
            let ev_lag = (now - ev.occurred_at).num_milliseconds().max(0);
            lag_ms = Some(lag_ms.map_or(ev_lag, |cur| cur.max(ev_lag)));
            let subj = format!("mcp.{}.{}", mcp_src.grant, mcp_src.event);
            tracker.observe(sub, policy, &ev.event, Some(&subj));
            let mut eval_sub = sub.clone();
            eval_sub.last_delivered_at = *last_delivered_at;
            match self
                .process_occurrence(
                    &eval_sub,
                    owner,
                    policy,
                    &sub.source_key(),
                    &ev.upstream_id,
                    ev.occurred_at,
                    &subj,
                    &ev.event,
                    Some(&grants),
                    now,
                )
                .await
            {
                Ok(ProcessOutcome::Delivered { admitted_turn }) => {
                    *last_delivered_at = Some(now);
                    deliveries += 1;
                    if admitted_turn {
                        turns += 1;
                    }
                    self.deps
                        .metrics
                        .delivery_latency_seconds
                        .observe((ev_lag as f64) / 1000.0);
                }
                Ok(ProcessOutcome::Suppressed) => suppressions += 1,
                Err(err) => {
                    self.mark_degraded(sub, "page_commit_failed", &err, now)
                        .await;
                    return;
                }
            }
        }
        if deliveries == 0 {
            self.deps.metrics.idle_reads_total.inc();
        }
        if let Some(ms) = lag_ms {
            self.deps.metrics.replay_lag_seconds.set(ms / 1000);
        }
        if !self
            .finalize_inactivity(sub, owner, policy, tracker, last_delivered_at, now)
            .await
        {
            return;
        }
        let degraded = batch.truncated.then_some("upstream_truncated");
        let status = if degraded.is_some() {
            "degraded"
        } else {
            "active"
        };
        let next = now + chrono::Duration::milliseconds(batch.next_poll_ms as i64);
        if let Ok(mut conn) = self.deps.workflow.store.engine_conn().await {
            let _ = event_subscriptions::upsert_reader_state(
                &mut conn,
                reader_key,
                &sub.org_id,
                &sub.source,
                batch.next_cursor.as_deref(),
                true,
                Some(batch.mode),
                Some(now),
                None,
                degraded,
                lag_ms,
                None,
            )
            .await;
        }
        self.commit_simple_update(
            sub,
            tracker.apply_to(CheckpointUpdate {
                cursor: batch.next_cursor.as_deref(),
                mark_checkpoint_established: true,
                status: Some(status),
                degraded_reason: Some(degraded),
                last_error: if degraded.is_none() { Some(None) } else { None },
                next_check_at: Some(next),
                last_success_at: Some(now),
                lag_ms,
                reads_delta: 1,
                deliveries_delta: deliveries,
                suppressions_delta: suppressions,
                turns_delta: turns,
                ..Default::default()
            }),
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_observed_read(
        &self,
        sub: &EventSubscriptionRow,
        reader_key: &str,
        owner: &Principal,
        obs: &ObservedReadSource,
        policy: &HeartbeatPolicy,
        shared_cache: &mut Option<Result<Value, String>>,
        tracker: &mut InactivityTracker,
        last_delivered_at: &mut Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) {
        let (grants, org_openbao_path) = match self.load_authorized_grants(sub, owner).await {
            Ok(g) => g,
            Err(err) => {
                self.mark_degraded(sub, "grant_unavailable", &err.message, now)
                    .await;
                return;
            }
        };
        // Always authorize against this subscriber's live grants BEFORE reading cache!
        if let Err(msg) = check_reader_grant(&grants, &obs.reader) {
            self.mark_degraded(sub, "access_revoked", &msg, now).await;
            return;
        }
        let timeout = obs
            .timeout
            .map(|d| d.to_std())
            .unwrap_or(Duration::from_secs(30));
        let identity = CallIdentity {
            org: sub.org_id.clone(),
            project: sub.project.clone(),
            kind: "subscription",
            caller: sub.owner_sub.clone(),
            run: sub.id.clone(),
            swarm_id: None,
        };
        let read_res = if let Some(cached) = shared_cache {
            cached.clone()
        } else {
            let r = execute_observed_read(
                &self.deps.http,
                self.deps.secrets.as_ref(),
                Some(org_openbao_path.as_str()),
                self.deps.task_issuer.as_deref(),
                Some(&identity),
                &grants,
                &obs.reader,
                timeout,
                &format!("subscription.{}", sub.name),
            )
            .await
            .map_err(|e| e.to_string());
            *shared_cache = Some(r.clone());
            r
        };

        let sample_raw = match read_res {
            Ok(v) => v,
            Err(err) => {
                // Never interpret a failed read as an empty result!
                self.mark_degraded(sub, "observed_read_failed", &err, now)
                    .await;
                return;
            }
        };

        let current_map = match extract_observed_items(obs, &sample_raw) {
            Ok(m) => m,
            Err((code, msg)) => {
                self.mark_degraded(sub, code, &msg, now).await;
                return;
            }
        };
        let new_baseline = serde_json::to_value(&current_map).unwrap_or(json!({}));
        let next = now + obs.every.to_time_delta();
        let next_sample_seq = sub.sample_seq + 1;

        let prev_map: Option<BTreeMap<String, Value>> = sub
            .baseline
            .as_ref()
            .and_then(|v| serde_json::from_value(v.clone()).ok());
        let Some(prev_map) = prev_map else {
            let mut deliveries = 0i64;
            let mut suppressions = 0i64;
            let mut turns = 0i64;
            if obs.initial == InitialSampleMode::Snapshot {
                for (key, value) in &current_map {
                    let digest = canonical_json_digest(value);
                    let ev = CloudEvent::new(
                        format!("/orgs/{}/projects/{}", sub.org_id, sub.project),
                        format!("observations/{}/{}", sub.name, key),
                        "daimyo.observation.opened.v1",
                        next_sample_seq,
                        json!({"key": key, "change": "opened", "digest": digest, "sampleSeq": next_sample_seq, "item": value}),
                    );
                    let up_id = format!("{key}:opened:s{next_sample_seq}:{digest}");
                    let subj = format!("observation.{}.opened", sub.name);
                    tracker.observe(sub, policy, &ev, Some(&subj));
                    let mut eval_sub = sub.clone();
                    eval_sub.last_delivered_at = *last_delivered_at;
                    match self
                        .process_occurrence(
                            &eval_sub,
                            owner,
                            policy,
                            &sub.source_key(),
                            &up_id,
                            now,
                            &subj,
                            &ev,
                            Some(&grants),
                            now,
                        )
                        .await
                    {
                        Ok(ProcessOutcome::Delivered { admitted_turn }) => {
                            *last_delivered_at = Some(now);
                            deliveries += 1;
                            if admitted_turn {
                                turns += 1;
                            }
                        }
                        Ok(ProcessOutcome::Suppressed) => suppressions += 1,
                        Err(err) => {
                            self.mark_degraded(sub, "snapshot_commit_failed", &err, now)
                                .await;
                            return;
                        }
                    }
                }
            }
            if deliveries == 0 {
                self.deps.metrics.idle_reads_total.inc();
            }
            if !self
                .finalize_inactivity(sub, owner, policy, tracker, last_delivered_at, now)
                .await
            {
                return;
            }
            if let Ok(mut conn) = self.deps.workflow.store.engine_conn().await {
                let _ = event_subscriptions::upsert_reader_state(
                    &mut conn,
                    reader_key,
                    &sub.org_id,
                    &sub.source,
                    None,
                    true,
                    Some("observed_read"),
                    Some(now),
                    None,
                    None,
                    None,
                    None,
                )
                .await;
            }
            self.commit_simple_update(
                sub,
                tracker.apply_to(CheckpointUpdate {
                    mark_checkpoint_established: true,
                    baseline: Some(&new_baseline),
                    status: Some("active"),
                    degraded_reason: Some(None),
                    last_error: Some(None),
                    next_check_at: Some(next),
                    last_success_at: Some(now),
                    sample_seq_delta: 1,
                    reads_delta: 1,
                    deliveries_delta: deliveries,
                    suppressions_delta: suppressions,
                    turns_delta: turns,
                    ..Default::default()
                }),
            )
            .await;
            return;
        };

        // Diff previous complete sample against current complete sample.
        // Include `next_sample_seq` in event IDs so A -> B -> A -> B never deduplicates!
        let mut diffs = Vec::new();
        for (key, cur_val) in &current_map {
            let cur_digest = canonical_json_digest(cur_val);
            match prev_map.get(key) {
                None => diffs.push(("opened", key.clone(), cur_val.clone(), cur_digest)),
                Some(old_val) => {
                    if canonical_json_digest(old_val) != cur_digest {
                        diffs.push(("updated", key.clone(), cur_val.clone(), cur_digest));
                    }
                }
            }
        }
        for (key, old_val) in &prev_map {
            if !current_map.contains_key(key) {
                let old_digest = canonical_json_digest(old_val);
                diffs.push(("resolved", key.clone(), Value::Null, old_digest));
            }
        }

        let mut deliveries = 0i64;
        let mut suppressions = 0i64;
        let mut turns = 0i64;
        for (change, key, val, digest) in diffs {
            let ev = CloudEvent::new(
                format!("/orgs/{}/projects/{}", sub.org_id, sub.project),
                format!("observations/{}/{}", sub.name, key),
                format!("daimyo.observation.{change}.v1"),
                next_sample_seq,
                json!({"key": key, "change": change, "digest": digest, "sampleSeq": next_sample_seq, "item": val}),
            );
            let up_id = format!("{key}:{change}:s{next_sample_seq}:{digest}");
            let subj = format!("observation.{}.{change}", sub.name);
            tracker.observe(sub, policy, &ev, Some(&subj));
            let mut eval_sub = sub.clone();
            eval_sub.last_delivered_at = *last_delivered_at;
            match self
                .process_occurrence(
                    &eval_sub,
                    owner,
                    policy,
                    &sub.source_key(),
                    &up_id,
                    now,
                    &subj,
                    &ev,
                    Some(&grants),
                    now,
                )
                .await
            {
                Ok(ProcessOutcome::Delivered { admitted_turn }) => {
                    *last_delivered_at = Some(now);
                    deliveries += 1;
                    if admitted_turn {
                        turns += 1;
                    }
                }
                Ok(ProcessOutcome::Suppressed) => suppressions += 1,
                Err(err) => {
                    self.mark_degraded(sub, "diff_commit_failed", &err, now)
                        .await;
                    return;
                }
            }
        }
        if deliveries == 0 {
            self.deps.metrics.idle_reads_total.inc();
        }
        if !self
            .finalize_inactivity(sub, owner, policy, tracker, last_delivered_at, now)
            .await
        {
            return;
        }
        self.commit_simple_update(
            sub,
            tracker.apply_to(CheckpointUpdate {
                mark_checkpoint_established: true,
                baseline: Some(&new_baseline),
                status: Some("active"),
                degraded_reason: Some(None),
                last_error: Some(None),
                next_check_at: Some(next),
                last_success_at: Some(now),
                sample_seq_delta: 1,
                reads_delta: 1,
                deliveries_delta: deliveries,
                suppressions_delta: suppressions,
                turns_delta: turns,
                ..Default::default()
            }),
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_approval_snapshot(
        &self,
        sub: &EventSubscriptionRow,
        owner: &Principal,
        policy: &HeartbeatPolicy,
        tracker: &mut InactivityTracker,
        last_delivered_at: &mut Option<DateTime<Utc>>,
        snap: &crate::native_events::ApprovalSnapshot,
        now: DateTime<Utc>,
    ) -> Result<(bool, i64, i64), String> {
        let mut tx = self
            .deps
            .workflow
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        if !event_subscriptions::lock_fenced_live(&mut tx, &sub.id, sub.generation, sub.lease_token)
            .await
            .map_err(|e| e.to_string())?
        {
            return Ok((true, 0, 0));
        }
        let mut seen_keys = HashSet::new();
        let mut newly_opened = Vec::new();
        for row in &snap.items {
            let (key, payload, observed_at) = approval_finding_value(row, now);
            seen_keys.insert(key.clone());
            let digest = canonical_json_digest(&payload);
            let refs = json!([{"kind": "approval", "id": row.id}]);
            let outcome = event_subscriptions::upsert_finding(
                &mut tx,
                &sub.org_id,
                &sub.project,
                &sub.owner_sub,
                &sub.id,
                &key,
                &format!("approvals/{}", row.id),
                FindingState::Open.as_str(),
                &digest,
                &payload,
                &refs,
                observed_at,
            )
            .await
            .map_err(|e| e.to_string())?;
            if let event_subscriptions::FindingUpsertOutcome::Changed(f) = outcome {
                newly_opened.push((row.clone(), observed_at, f.revision));
            }
        }
        // Only resolve missing findings when the snapshot was COMPLETE AND the
        // approval row itself is confirmed terminal by ID!
        if snap.complete {
            let open_existing = event_subscriptions::list_open_findings(&mut tx, &sub.id)
                .await
                .map_err(|e| e.to_string())?;
            let missing_ids: Vec<String> = open_existing
                .iter()
                .filter_map(|f| {
                    if !seen_keys.contains(&f.finding_key) {
                        f.finding_key.strip_prefix("approval:").map(str::to_owned)
                    } else {
                        None
                    }
                })
                .collect();
            let by_id: HashMap<String, daimyo_store::approvals::ApprovalRow> =
                if missing_ids.is_empty() {
                    HashMap::new()
                } else {
                    daimyo_store::approvals::get_many(&mut tx, &missing_ids)
                        .await
                        .map_err(|e| e.to_string())?
                        .into_iter()
                        .map(|r| (r.id.clone(), r))
                        .collect()
                };
            for existing in open_existing {
                if let Some(aid) = existing.finding_key.strip_prefix("approval:")
                    && !seen_keys.contains(&existing.finding_key)
                {
                    let confirmed_terminal = by_id
                        .get(aid)
                        .map(|r| r.state.as_str() != "open")
                        .unwrap_or(true);
                    if !confirmed_terminal {
                        continue;
                    }
                    let obs_at = by_id
                        .get(aid)
                        .and_then(|r| r.resolved_at.or(Some(r.updated_at)))
                        .unwrap_or(now);
                    let resolved_payload = json!({
                        "key": existing.finding_key,
                        "state": by_id.get(aid).map(|r| r.state.as_str()).unwrap_or("resolved"),
                        "resolvedByReconciliation": true,
                    });
                    let digest = canonical_json_digest(&resolved_payload);
                    let _ = event_subscriptions::upsert_finding(
                        &mut tx,
                        &sub.org_id,
                        &sub.project,
                        &sub.owner_sub,
                        &sub.id,
                        &existing.finding_key,
                        &existing.subject_ref,
                        FindingState::Resolved.as_str(),
                        &digest,
                        &resolved_payload,
                        &existing.source_refs,
                        obs_at,
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                }
            }
        }
        // Atomically enqueue `pending` deliveries for newly opened approvals in
        // the same transaction as the findings so crashes never lose wakes (H-6),
        // sharing one occurrence key (`approval:{id}:{state}`) with the stream (H-14).
        let target_kind = SubscriptionTargetKind::parse(&sub.target_kind)
            .unwrap_or(SubscriptionTargetKind::FindingOnly);
        let mut enqueued_any = false;
        if target_kind != SubscriptionTargetKind::FindingOnly {
            for (row, observed_at, rev) in newly_opened {
                let aid = row.id.clone();
                let ev = canonical_approval_event(&sub.org_id, &row, None, None, rev, observed_at);
                let occ_id = ev.id.clone();
                let ev_json = serde_json::to_value(&ev).map_err(|e| e.to_string())?;
                if let Some(ref filter) = sub.filter {
                    let mut scope = Scope::new().with_event(ev_json.clone());
                    if matches!(
                        target_kind,
                        SubscriptionTargetKind::SessionMachine
                            | SubscriptionTargetKind::SwarmMachine
                    ) && let Some(inst_id) =
                        sub.target_ref.get("instanceId").and_then(Value::as_str)
                        && let Ok(Some((data, input))) =
                            daimyo_store::machine_triggers::scope_of(&mut tx, inst_id).await
                    {
                        scope.add("data", data);
                        scope.add("input", input);
                    }
                    match Expr::compile(filter)
                        .and_then(|e| e.eval_bool(&scope, "subscription.filter"))
                    {
                        Ok(true) => {}
                        Ok(false) => continue,
                        Err(err) => {
                            let _ = event_subscriptions::record_delivery_once(
                                &mut tx,
                                &sub.org_id,
                                &sub.id,
                                sub.generation,
                                "approval_lifecycle",
                                &occ_id,
                                observed_at,
                                DeliveryDisposition::SuppressedFilter.as_str(),
                                Some(&format!("filter error: {err}")),
                                None,
                            )
                            .await;
                            continue;
                        }
                    }
                }
                let input = if let Some(ref expr_src) = sub.input_expr {
                    match Expr::compile(expr_src).and_then(|e| {
                        let scope = Scope::new().with_event(ev_json.clone());
                        e.eval(&scope, "subscription.input")
                    }) {
                        Ok(v) => v,
                        Err(err) => {
                            let _ = event_subscriptions::record_delivery_once(
                                &mut tx,
                                &sub.org_id,
                                &sub.id,
                                sub.generation,
                                "approval_lifecycle",
                                &occ_id,
                                observed_at,
                                DeliveryDisposition::Failed.as_str(),
                                Some(&format!("inputExpr error: {err}")),
                                None,
                            )
                            .await;
                            continue;
                        }
                    }
                } else {
                    ev_json.clone()
                };
                let pending_payload = json!({
                    "subject": format!("daimyo.{}.approvals.{aid}", sub.org_id),
                    "event": ev_json,
                    "input": input,
                });
                let inserted = event_subscriptions::record_pending_delivery(
                    &mut tx,
                    &sub.org_id,
                    &sub.id,
                    sub.generation,
                    "approval_lifecycle",
                    &occ_id,
                    observed_at,
                    DeliveryDisposition::Delivered.as_str(),
                    &pending_payload,
                )
                .await
                .map_err(|e| e.to_string())?;
                if inserted.is_some() {
                    enqueued_any = true;
                }
            }
        }
        tx.commit().await.map_err(|e| e.to_string())?;

        // Immediately drain newly enqueued pending approval wakes (safe on crash/503,
        // enforces unified policy gate and atomic machine delivery!). Propagate
        // `drained_ok = false` so caller never overwrites backoff with `active` (M-4).
        let mut deliveries = 0i64;
        let mut drained_ok = true;
        if enqueued_any {
            drained_ok = self
                .drain_pending_deliveries(sub, owner, policy, tracker, last_delivered_at, now)
                .await;
            if drained_ok {
                deliveries = 1;
            }
        }
        Ok((drained_ok, deliveries, 0))
    }

    /// Evaluates the inactivity state machine AFTER reading the current page.
    /// Returns `false` if a degraded error already finalized the tick.
    async fn finalize_inactivity(
        &self,
        sub: &EventSubscriptionRow,
        owner: &Principal,
        policy: &HeartbeatPolicy,
        tracker: &mut InactivityTracker,
        last_delivered_at: &mut Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> bool {
        let Some(inactivity) = &policy.inactivity else {
            return true;
        };
        match tracker.state {
            "terminal" | "escalated" => true,
            "idle" => {
                // Arm once when unset (never re-arms after `terminal` or `escalated`).
                tracker.arm(
                    sub.last_progress_at.unwrap_or(now) + inactivity.threshold.to_time_delta(),
                );
                true
            }
            "armed" => {
                let Some(deadline) = tracker.deadline else {
                    tracker.arm(
                        sub.last_progress_at.unwrap_or(now) + inactivity.threshold.to_time_delta(),
                    );
                    return true;
                };
                if now < deadline {
                    return true;
                }
                let base_key = inactivity
                    .escalation_key
                    .as_deref()
                    .unwrap_or(sub.id.as_str());
                let progress_marker = tracker
                    .last_progress
                    .map(|ts| ts.timestamp().to_string())
                    .unwrap_or_else(|| "init".to_owned());
                let incident_key = format!("{base_key}:stall:{progress_marker}");
                if sub.active_incident_key.as_deref() == Some(incident_key.as_str()) {
                    tracker.mark_escalated(incident_key);
                    return true;
                }
                if let Some(max_esc) = policy.max_escalations
                    && (sub.escalations_count as u64) >= max_esc
                {
                    self.deps
                        .metrics
                        .suppressed_wakes_total
                        .with_label_values(&["budget_escalations"])
                        .inc();
                    tracker.mark_escalated(incident_key);
                    return true;
                }
                if let Some(recheck) = &inactivity.recheck {
                    let (grants, org_openbao_path) = match self
                        .load_authorized_grants(sub, owner)
                        .await
                    {
                        Ok(g) => g,
                        Err(err) => {
                            self.mark_degraded(sub, "inactivity_recheck_failed", &err.message, now)
                                .await;
                            return false;
                        }
                    };
                    let check_event = json!({
                        "id": incident_key,
                        "type": "daimyo.observation.inactivity.v1",
                        "time": now,
                        "data": {"lastProgressAt": tracker.last_progress, "incidentKey": incident_key},
                    });
                    match self
                        .run_pre_admission_check(
                            sub,
                            &grants,
                            &org_openbao_path,
                            recheck,
                            &check_event,
                        )
                        .await
                    {
                        Ok(true) => {}
                        Ok(false) => {
                            tracker.mark_escalated(incident_key);
                            self.commit_simple_update(
                                sub,
                                tracker.apply_to(CheckpointUpdate {
                                    suppressions_delta: 1,
                                    last_disposition: Some(
                                        DeliveryDisposition::SuppressedCheck.as_str(),
                                    ),
                                    keep_lease: true,
                                    ..Default::default()
                                }),
                            )
                            .await;
                            return true;
                        }
                        Err(err) => {
                            self.mark_degraded(sub, "inactivity_recheck_failed", &err.message, now)
                                .await;
                            return false;
                        }
                    }
                }
                let mut ev = CloudEvent::new(
                    format!("observations/{}", sub.id),
                    format!("observations/{}/inactivity", sub.name),
                    "daimyo.observation.inactivity.v1",
                    0,
                    json!({
                        "incidentKey": incident_key,
                        "subscriptionId": sub.id,
                        "lastProgressAt": tracker.last_progress,
                        "thresholdSecs": inactivity.threshold.as_secs(),
                    }),
                );
                ev.id = incident_key.clone();
                ev.time = now;
                let mut eval_sub = sub.clone();
                eval_sub.last_delivered_at = *last_delivered_at;
                match self
                    .process_occurrence(
                        &eval_sub,
                        owner,
                        policy,
                        "inactivity",
                        &incident_key,
                        now,
                        &format!("observation.{}.inactivity", sub.name),
                        &ev,
                        None,
                        now,
                    )
                    .await
                {
                    Ok(ProcessOutcome::Delivered { admitted_turn }) => {
                        *last_delivered_at = Some(now);
                        tracker.mark_escalated(incident_key);
                        self.commit_simple_update(
                            sub,
                            tracker.apply_to(CheckpointUpdate {
                                escalations_delta: 1,
                                turns_delta: i64::from(admitted_turn),
                                last_disposition: Some(DeliveryDisposition::Delivered.as_str()),
                                keep_lease: true,
                                ..Default::default()
                            }),
                        )
                        .await;
                        true
                    }
                    Ok(ProcessOutcome::Suppressed) => {
                        tracker.mark_escalated(incident_key);
                        true
                    }
                    Err(err) => {
                        self.mark_degraded(sub, "inactivity_dispatch_failed", &err, now)
                            .await;
                        false
                    }
                }
            }
            _ => true,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_policy_gate(
        &self,
        sub: &EventSubscriptionRow,
        owner: &Principal,
        policy: &HeartbeatPolicy,
        source_key: &str,
        occurrence_time: DateTime<Utc>,
        event: &CloudEvent,
        grants: Option<&[GrantSpec]>,
        target_kind: SubscriptionTargetKind,
        now: DateTime<Utc>,
    ) -> Result<PolicyGate, DispatchError> {
        let ev_json = serde_json::to_value(event)
            .map_err(|e| DispatchError::new(ProblemKind::InvalidInput, e.to_string()))?;
        let ev_hop = event.data.get("hop").and_then(Value::as_i64).unwrap_or(0) as i32;
        if ev_hop >= MAX_CAUSAL_HOP {
            self.deps
                .metrics
                .suppressed_wakes_total
                .with_label_values(&["hop_limit"])
                .inc();
            return Ok(PolicyGate::Suppress {
                disposition: DeliveryDisposition::SuppressedSelf,
                reason: "causal hop limit exceeded".to_owned(),
            });
        }
        let origin_sub = event.data.get("subscriptionId").and_then(Value::as_str);
        if (event.source == format!("observations/{}", sub.id) && source_key != "inactivity")
            || (origin_sub == Some(sub.id.as_str()) && source_key != "inactivity")
        {
            self.deps
                .metrics
                .suppressed_wakes_total
                .with_label_values(&["self_loop"])
                .inc();
            return Ok(PolicyGate::Suppress {
                disposition: DeliveryDisposition::SuppressedSelf,
                reason: "self-triggered event suppressed".to_owned(),
            });
        }

        let is_inactivity_escalation = source_key == "inactivity";
        let finding_candidate = extract_finding_from_event(event, occurrence_time);

        if !is_inactivity_escalation && let Some(hours) = &policy.active_hours {
            let (start, end) = hours
                .bounds_minutes()
                .map_err(|e| DispatchError::new(ProblemKind::InvalidInput, e))?;
            match daimyo_cron::active_hours_contains(&hours.timezone, &hours.days, start, end, now)
            {
                Ok(true) => {}
                Ok(false) => {
                    let _ = self
                        .persist_finding_if_any(sub, finding_candidate.as_ref(), occurrence_time)
                        .await;
                    self.deps
                        .metrics
                        .suppressed_wakes_total
                        .with_label_values(&["active_hours"])
                        .inc();
                    return Ok(PolicyGate::Suppress {
                        disposition: DeliveryDisposition::SuppressedActiveHours,
                        reason: "outside configured activeHours".to_owned(),
                    });
                }
                Err(err) => {
                    return Err(DispatchError::new(
                        ProblemKind::InvalidInput,
                        err.to_string(),
                    ));
                }
            }
        }

        if !is_inactivity_escalation
            && let Some(cooldown) = policy.cooldown
            && let Some(last_del) = sub.last_delivered_at
            && now < last_del + cooldown.to_time_delta()
        {
            let _ = self
                .persist_finding_if_any(sub, finding_candidate.as_ref(), occurrence_time)
                .await;
            self.deps
                .metrics
                .suppressed_wakes_total
                .with_label_values(&["cooldown"])
                .inc();
            return Ok(PolicyGate::Suppress {
                disposition: DeliveryDisposition::SuppressedCooldown,
                reason: "within cooldown window".to_owned(),
            });
        }

        if target_kind != SubscriptionTargetKind::FindingOnly
            && let Some(check) = &policy.check
        {
            let loaded_pair;
            let (live_grants, org_path) = match grants {
                Some(g) => {
                    let p = self
                        .load_org_openbao_path(&sub.org_id)
                        .await
                        .map_err(|e| DispatchError::new(ProblemKind::Unavailable, e))?;
                    (g, p)
                }
                None => {
                    loaded_pair = self.load_authorized_grants(sub, owner).await?;
                    (loaded_pair.0.as_slice(), loaded_pair.1)
                }
            };
            match self
                .run_pre_admission_check(sub, live_grants, &org_path, check, &ev_json)
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    let _ = self
                        .persist_finding_if_any(sub, finding_candidate.as_ref(), occurrence_time)
                        .await;
                    self.deps
                        .metrics
                        .suppressed_wakes_total
                        .with_label_values(&["check"])
                        .inc();
                    return Ok(PolicyGate::Suppress {
                        disposition: DeliveryDisposition::SuppressedCheck,
                        reason: "pre-admission check evaluated to false".to_owned(),
                    });
                }
                Err(err) => return Err(err),
            }
        }
        Ok(PolicyGate::Allow)
    }

    #[allow(clippy::too_many_arguments)]
    async fn process_occurrence(
        &self,
        sub: &EventSubscriptionRow,
        owner: &Principal,
        policy: &HeartbeatPolicy,
        source_key: &str,
        upstream_event_id: &str,
        occurrence_time: DateTime<Utc>,
        subject: &str,
        event: &CloudEvent,
        grants: Option<&[GrantSpec]>,
        now: DateTime<Utc>,
    ) -> Result<ProcessOutcome, String> {
        let ev_json = serde_json::to_value(event).map_err(|e| e.to_string())?;
        let ev_hop = event.data.get("hop").and_then(Value::as_i64).unwrap_or(0) as i32;
        let finding_candidate = extract_finding_from_event(event, occurrence_time);
        let is_inactivity_escalation = source_key == "inactivity";
        let target_kind = SubscriptionTargetKind::parse(&sub.target_kind)
            .unwrap_or(SubscriptionTargetKind::FindingOnly);

        // Evaluate CEL filter (bypassed for inactivity escalations — H-11; include
        // machine `data`/`input` for machine targets). Compile/eval errors are
        // recorded per event so one bad event never wedges the cursor (N-4).
        if !is_inactivity_escalation && let Some(filter) = &sub.filter {
            let expr = match Expr::compile(filter) {
                Ok(e) => e,
                Err(err) => {
                    self.record_disposition_once(
                        sub,
                        source_key,
                        upstream_event_id,
                        occurrence_time,
                        DeliveryDisposition::SuppressedFilter,
                        Some(&format!("filter compile error: {err}")),
                        None,
                    )
                    .await?;
                    return Ok(ProcessOutcome::Suppressed);
                }
            };
            let mut scope = Scope::new().with_event(ev_json.clone());
            if matches!(
                target_kind,
                SubscriptionTargetKind::SessionMachine | SubscriptionTargetKind::SwarmMachine
            ) && let Some(inst_id) = sub.target_ref.get("instanceId").and_then(Value::as_str)
                && let Ok(mut conn) = self.deps.workflow.store.engine_conn().await
                && let Ok(Some((data, input))) =
                    daimyo_store::machine_triggers::scope_of(&mut conn, inst_id).await
            {
                scope.add("data", data);
                scope.add("input", input);
            }
            match expr.eval_bool(&scope, "subscription.filter") {
                Ok(true) => {}
                Ok(false) => {
                    self.deps
                        .metrics
                        .suppressed_wakes_total
                        .with_label_values(&["filter"])
                        .inc();
                    self.record_disposition_once(
                        sub,
                        source_key,
                        upstream_event_id,
                        occurrence_time,
                        DeliveryDisposition::SuppressedFilter,
                        Some("filter evaluated to false"),
                        None,
                    )
                    .await?;
                    return Ok(ProcessOutcome::Suppressed);
                }
                Err(err) => {
                    self.record_disposition_once(
                        sub,
                        source_key,
                        upstream_event_id,
                        occurrence_time,
                        DeliveryDisposition::SuppressedFilter,
                        Some(&format!("filter error: {err}")),
                        None,
                    )
                    .await?;
                    return Ok(ProcessOutcome::Suppressed);
                }
            }
        }

        // Run unified policy gate (`hop`, self-loop, `activeHours`, `cooldown`, `check`).
        match self
            .evaluate_policy_gate(
                sub,
                owner,
                policy,
                source_key,
                occurrence_time,
                event,
                grants,
                target_kind,
                now,
            )
            .await
        {
            Ok(PolicyGate::Allow) => {}
            Ok(PolicyGate::Suppress {
                disposition,
                reason,
            }) => {
                self.record_disposition_once(
                    sub,
                    source_key,
                    upstream_event_id,
                    occurrence_time,
                    disposition,
                    Some(&reason),
                    None,
                )
                .await?;
                return Ok(ProcessOutcome::Suppressed);
            }
            Err(err) => return Err(err.message),
        }

        // Compute optional input projection BEFORE committing the ledger row;
        // record compile/eval errors per event so one bad event advances cursor (N-4).
        let input = if let Some(expr_src) = &sub.input_expr {
            let compiled = Expr::compile(expr_src).and_then(|expr| {
                let scope = Scope::new().with_event(ev_json.clone());
                expr.eval(&scope, "subscription.input")
            });
            match compiled {
                Ok(v) => v,
                Err(err) => {
                    self.record_disposition_once(
                        sub,
                        source_key,
                        upstream_event_id,
                        occurrence_time,
                        DeliveryDisposition::Failed,
                        Some(&format!("inputExpr error: {err}")),
                        None,
                    )
                    .await?;
                    return Ok(ProcessOutcome::Suppressed);
                }
            }
        } else {
            ev_json.clone()
        };

        // Atomic fenced transaction: lock subscription row `FOR UPDATE`, check
        // `(generation, lease_token)`, persist finding, and either:
        // - deliver directly into `machine_inbox` in-tx (atomic, zero loss!)
        // - record `delivered` for `FindingOnly`
        // - record durable `pending` intent for external targets (dispatch AFTER commit!)
        let mut tx = self
            .deps
            .workflow
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        if !event_subscriptions::lock_fenced_live(&mut tx, &sub.id, sub.generation, sub.lease_token)
            .await
            .map_err(|e| e.to_string())?
        {
            return Ok(ProcessOutcome::Suppressed);
        }

        if let Some(finding_update) = &finding_candidate {
            let digest = canonical_json_digest(&finding_update.result);
            let _ = event_subscriptions::upsert_finding(
                &mut tx,
                &sub.org_id,
                &sub.project,
                &sub.owner_sub,
                &sub.id,
                &finding_update.key,
                &finding_update.subject_ref,
                finding_update.state.as_str(),
                &digest,
                &finding_update.result,
                &finding_update.source_refs,
                occurrence_time,
            )
            .await
            .map_err(|e| e.to_string())?;
        }

        match target_kind {
            SubscriptionTargetKind::FindingOnly => {
                let inserted = event_subscriptions::record_delivery_once(
                    &mut tx,
                    &sub.org_id,
                    &sub.id,
                    sub.generation,
                    source_key,
                    upstream_event_id,
                    occurrence_time,
                    DeliveryDisposition::Delivered.as_str(),
                    None,
                    None,
                )
                .await
                .map_err(|e| e.to_string())?;
                tx.commit().await.map_err(|e| e.to_string())?;
                if !inserted {
                    self.deps
                        .metrics
                        .suppressed_wakes_total
                        .with_label_values(&["duplicate"])
                        .inc();
                    return Ok(ProcessOutcome::Suppressed);
                }
                Ok(ProcessOutcome::Delivered {
                    admitted_turn: false,
                })
            }
            SubscriptionTargetKind::SessionMachine | SubscriptionTargetKind::SwarmMachine => {
                let inserted = event_subscriptions::record_delivery_once(
                    &mut tx,
                    &sub.org_id,
                    &sub.id,
                    sub.generation,
                    source_key,
                    upstream_event_id,
                    occurrence_time,
                    DeliveryDisposition::Delivered.as_str(),
                    None,
                    None,
                )
                .await
                .map_err(|e| e.to_string())?;
                if !inserted {
                    tx.commit().await.map_err(|e| e.to_string())?;
                    self.deps
                        .metrics
                        .suppressed_wakes_total
                        .with_label_values(&["duplicate"])
                        .inc();
                    return Ok(ProcessOutcome::Suppressed);
                }
                self.deliver_machine_in_tx(
                    &mut tx,
                    sub,
                    owner,
                    target_kind,
                    subject,
                    &ev_json,
                    upstream_event_id,
                    ev_hop + 1,
                )
                .await
                .map_err(|e| e.message)?;
                let _ = event_subscriptions::commit_checkpoint(
                    &mut tx,
                    &sub.id,
                    sub.generation,
                    sub.lease_token,
                    &CheckpointUpdate {
                        last_delivered_at: Some(now),
                        keep_lease: true,
                        ..Default::default()
                    },
                )
                .await;
                tx.commit().await.map_err(|e| e.to_string())?;
                Ok(ProcessOutcome::Delivered {
                    admitted_turn: false,
                })
            }
            _ => {
                let pending_payload = json!({
                    "subject": subject,
                    "event": ev_json,
                    "input": input,
                });
                let pending_id = event_subscriptions::record_pending_delivery(
                    &mut tx,
                    &sub.org_id,
                    &sub.id,
                    sub.generation,
                    source_key,
                    upstream_event_id,
                    occurrence_time,
                    DeliveryDisposition::Delivered.as_str(),
                    &pending_payload,
                )
                .await
                .map_err(|e| e.to_string())?;
                tx.commit().await.map_err(|e| e.to_string())?;
                let Some(pending_id) = pending_id else {
                    self.deps
                        .metrics
                        .suppressed_wakes_total
                        .with_label_values(&["duplicate"])
                        .inc();
                    return Ok(ProcessOutcome::Suppressed);
                };
                match self
                    .dispatch_to_target(sub, owner, target_kind, subject, event, input)
                    .await
                {
                    Ok(DispatchOutcome::Suppressed {
                        disposition,
                        reason,
                    }) => {
                        if let Ok(mut settle_tx) = self.deps.workflow.store.engine_tx().await {
                            event_subscriptions::settle_delivery_suppressed(
                                &mut settle_tx,
                                pending_id,
                                disposition.as_str(),
                                &reason,
                            )
                            .await
                            .map_err(|e| e.to_string())?;
                            settle_tx.commit().await.map_err(|e| e.to_string())?;
                        }
                        Ok(ProcessOutcome::Suppressed)
                    }
                    Ok(DispatchOutcome::Delivered { admitted_turn }) => {
                        if let Ok(mut settle_tx) = self.deps.workflow.store.engine_tx().await {
                            event_subscriptions::settle_delivery_done(
                                &mut settle_tx,
                                pending_id,
                                None,
                            )
                            .await
                            .map_err(|e| e.to_string())?;
                            let _ = event_subscriptions::commit_checkpoint(
                                &mut settle_tx,
                                &sub.id,
                                sub.generation,
                                sub.lease_token,
                                &CheckpointUpdate {
                                    last_delivered_at: Some(now),
                                    keep_lease: true,
                                    ..Default::default()
                                },
                            )
                            .await;
                            settle_tx.commit().await.map_err(|e| e.to_string())?;
                        }
                        if admitted_turn {
                            self.deps.metrics.turn_admissions_total.inc();
                        }
                        Ok(ProcessOutcome::Delivered { admitted_turn })
                    }
                    Err(err) => {
                        let permanent = err.is_permanent();
                        if let Ok(mut err_conn) = self.deps.workflow.store.engine_conn().await {
                            let _ = event_subscriptions::record_delivery_attempt_error(
                                &mut err_conn,
                                pending_id,
                                &err.message,
                                permanent,
                            )
                            .await;
                        }
                        if permanent {
                            self.deps
                                .metrics
                                .failures_total
                                .with_label_values(&["dispatch_permanent"])
                                .inc();
                            return Ok(ProcessOutcome::Suppressed);
                        }
                        Err(err.message)
                    }
                }
            }
        }
    }

    async fn persist_finding_if_any(
        &self,
        sub: &EventSubscriptionRow,
        finding: Option<&FindingCandidate>,
        occurrence_time: DateTime<Utc>,
    ) -> Result<(), String> {
        let Some(f) = finding else { return Ok(()) };
        let mut tx = self
            .deps
            .workflow
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        let digest = canonical_json_digest(&f.result);
        let _ = event_subscriptions::upsert_finding(
            &mut tx,
            &sub.org_id,
            &sub.project,
            &sub.owner_sub,
            &sub.id,
            &f.key,
            &f.subject_ref,
            f.state.as_str(),
            &digest,
            &f.result,
            &f.source_refs,
            occurrence_time,
        )
        .await
        .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn deliver_machine_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        sub: &EventSubscriptionRow,
        owner: &Principal,
        target_kind: SubscriptionTargetKind,
        subject: &str,
        ev_json: &Value,
        upstream_event_id: &str,
        hop: i32,
    ) -> Result<(), DispatchError> {
        let org: OrgName = sub
            .org_id
            .parse()
            .map_err(|_| DispatchError::new(ProblemKind::InvalidInput, "invalid org"))?;
        let project: ProjectName = sub
            .project
            .parse()
            .map_err(|_| DispatchError::new(ProblemKind::InvalidInput, "invalid project"))?;
        let authorizer = self
            .deps
            .authz
            .authorizer(&org)
            .await
            .map_err(DispatchError::from_problem)?;

        // Re-resolve and re-authorize the host machine inside the delivery tx!
        let instance_id = match target_kind {
            SubscriptionTargetKind::SessionMachine => {
                let sid: SessionId = sub.target_ref["sessionId"]
                    .as_str()
                    .ok_or_else(|| {
                        DispatchError::new(ProblemKind::InvalidInput, "targetRef.sessionId missing")
                    })?
                    .parse()
                    .map_err(|_| {
                        DispatchError::new(ProblemKind::InvalidInput, "invalid targetRef.sessionId")
                    })?;
                let session = daimyo_store::sessions::get(tx, &sid)
                    .await
                    .map_err(|e| DispatchError::new(ProblemKind::Unavailable, e.to_string()))?
                    .ok_or_else(|| {
                        DispatchError::new(ProblemKind::NotFound, "target session not found")
                    })?;
                if session.org_id != org.as_str() || session.project != project.as_str() {
                    return Err(DispatchError::new(
                        ProblemKind::PolicyDenied,
                        "target session org/project mismatch",
                    ));
                }
                let agent: AgentName = session.agent.parse().map_err(|_| {
                    DispatchError::new(ProblemKind::InvalidInput, "invalid session agent")
                })?;
                if !authorizer
                    .evaluate(&AuthzRequest {
                        principal: owner.clone(),
                        action: Action::SessionUse,
                        resource: Resource::Session {
                            org: org.clone(),
                            project,
                            agent,
                            session: sid.clone(),
                            owner: session.owner,
                            call: String::new(),
                        },
                        context: AuthzContext::default(),
                    })
                    .allowed
                {
                    return Err(DispatchError::new(
                        ProblemKind::PolicyDenied,
                        "owner no longer authorized for SessionUse",
                    ));
                }
                let inst = daimyo_store::machines::get_by_host(tx, "session", sid.as_str())
                    .await
                    .map_err(|e| DispatchError::new(ProblemKind::Unavailable, e.to_string()))?
                    .ok_or_else(|| {
                        DispatchError::new(
                            ProblemKind::NotFound,
                            "target session has no attached machine",
                        )
                    })?;
                if inst.org_id != org.as_str() {
                    return Err(DispatchError::new(
                        ProblemKind::PolicyDenied,
                        "machine org mismatch",
                    ));
                }
                inst.id
            }
            SubscriptionTargetKind::SwarmMachine => {
                let sid: SwarmId = sub.target_ref["swarmId"]
                    .as_str()
                    .ok_or_else(|| {
                        DispatchError::new(ProblemKind::InvalidInput, "targetRef.swarmId missing")
                    })?
                    .parse()
                    .map_err(|_| {
                        DispatchError::new(ProblemKind::InvalidInput, "invalid targetRef.swarmId")
                    })?;
                let swarm = daimyo_store::swarms::get(tx, &sid)
                    .await
                    .map_err(|e| DispatchError::new(ProblemKind::Unavailable, e.to_string()))?
                    .ok_or_else(|| {
                        DispatchError::new(ProblemKind::NotFound, "target swarm not found")
                    })?;
                if swarm.org_id != org.as_str() || swarm.project != project.as_str() {
                    return Err(DispatchError::new(
                        ProblemKind::PolicyDenied,
                        "target swarm org/project mismatch",
                    ));
                }
                if !authorizer
                    .evaluate(&AuthzRequest {
                        principal: owner.clone(),
                        action: Action::SwarmManage,
                        resource: Resource::Swarm {
                            org: org.clone(),
                            project,
                            swarm: sid.clone(),
                            owner: swarm.owner,
                            state: swarm.state.as_str().to_owned(),
                        },
                        context: AuthzContext::default(),
                    })
                    .allowed
                {
                    return Err(DispatchError::new(
                        ProblemKind::PolicyDenied,
                        "owner no longer authorized for SwarmManage",
                    ));
                }
                let inst = daimyo_store::machines::get_by_host(tx, "swarm", sid.as_str())
                    .await
                    .map_err(|e| DispatchError::new(ProblemKind::Unavailable, e.to_string()))?
                    .ok_or_else(|| {
                        DispatchError::new(
                            ProblemKind::NotFound,
                            "target swarm has no attached machine",
                        )
                    })?;
                if inst.org_id != org.as_str() {
                    return Err(DispatchError::new(
                        ProblemKind::PolicyDenied,
                        "machine org mismatch",
                    ));
                }
                inst.id
            }
            _ => {
                return Err(DispatchError::new(
                    ProblemKind::InvalidInput,
                    "unexpected machine target kind",
                ));
            }
        };

        let payload = daimyo_machine::triggers::payload(&sub.name, subject, ev_json);
        let dedupe = format!("sub:{}:{upstream_event_id}", sub.id);
        let sender = format!("observations/{}", sub.id);
        let new_item = daimyo_store::machines::NewItem {
            id: ulid::Ulid::generate().to_string(),
            kind: "external".to_owned(),
            name: Some(sub.name.clone()),
            payload,
            author_kind: "service".to_owned(),
            trust: "external".to_owned(),
            sender: Some(sender),
            hop,
            dedupe_key: Some(dedupe),
        };
        daimyo_store::machines::deliver(tx, &instance_id, &sub.org_id, &new_item)
            .await
            .map_err(|e| DispatchError::new(ProblemKind::Unavailable, e.to_string()))?;
        Ok(())
    }

    async fn dispatch_to_target(
        &self,
        sub: &EventSubscriptionRow,
        owner: &Principal,
        target_kind: SubscriptionTargetKind,
        _subject: &str,
        event: &CloudEvent,
        input: Value,
    ) -> Result<DispatchOutcome, DispatchError> {
        let org: OrgName = sub
            .org_id
            .parse()
            .map_err(|_| DispatchError::new(ProblemKind::InvalidInput, "invalid org"))?;
        let project: ProjectName = sub
            .project
            .parse()
            .map_err(|_| DispatchError::new(ProblemKind::InvalidInput, "invalid project"))?;
        let idem_key = format!("sub:{}:{}", sub.id, event.id);
        let trigger = TriggerInfo::new(TriggerKind::Trigger, format!("subscription:{}", sub.id));

        match target_kind {
            SubscriptionTargetKind::FindingOnly => Ok(DispatchOutcome::Delivered {
                admitted_turn: false,
            }),
            SubscriptionTargetKind::AgentOperation => {
                let agent: AgentName = sub.target_ref["agent"]
                    .as_str()
                    .ok_or_else(|| {
                        DispatchError::new(ProblemKind::InvalidInput, "targetRef.agent missing")
                    })?
                    .parse()
                    .map_err(|_| {
                        DispatchError::new(ProblemKind::InvalidInput, "invalid agent name")
                    })?;
                let operation: OperationName = sub.target_ref["operation"]
                    .as_str()
                    .ok_or_else(|| {
                        DispatchError::new(ProblemKind::InvalidInput, "targetRef.operation missing")
                    })?
                    .parse()
                    .map_err(|_| {
                        DispatchError::new(ProblemKind::InvalidInput, "invalid operation name")
                    })?;
                self.deps
                    .workflow
                    .tasks
                    .start_task(
                        owner,
                        CreateTaskRequest {
                            org,
                            project,
                            agent,
                            operation,
                            endpoint: None,
                            input,
                            idempotency_key: idem_key,
                            trigger,
                            memory: Vec::new(),
                            model: None,
                            reasoning_effort: None,
                            deadline: None,
                            deadline_cap: None,
                            priority: None,
                            fairness_key: None,
                        },
                    )
                    .await
                    .map_err(DispatchError::from_problem)?;
                Ok(DispatchOutcome::Delivered {
                    admitted_turn: true,
                })
            }
            SubscriptionTargetKind::Session => {
                let agent: AgentName = sub.target_ref["agent"]
                    .as_str()
                    .ok_or_else(|| {
                        DispatchError::new(ProblemKind::InvalidInput, "targetRef.agent missing")
                    })?
                    .parse()
                    .map_err(|_| {
                        DispatchError::new(ProblemKind::InvalidInput, "invalid agent name")
                    })?;
                let operation: OperationName = sub.target_ref["operation"]
                    .as_str()
                    .ok_or_else(|| {
                        DispatchError::new(ProblemKind::InvalidInput, "targetRef.operation missing")
                    })?
                    .parse()
                    .map_err(|_| {
                        DispatchError::new(ProblemKind::InvalidInput, "invalid operation name")
                    })?;
                let session_spec: SessionTargetSpec =
                    serde_json::from_value(sub.target_ref["session"].clone()).map_err(|e| {
                        DispatchError::new(
                            ProblemKind::InvalidInput,
                            format!("invalid targetRef.session: {e}"),
                        )
                    })?;
                let ev_json = serde_json::to_value(event).unwrap_or(Value::Null);
                let key = resolve_cel_string_required(&session_spec.key, &ev_json, "session.key")
                    .map_err(|m| DispatchError::new(ProblemKind::InvalidInput, m))?;
                match self
                    .deps
                    .workflow
                    .tasks
                    .start_session_turn(
                        owner,
                        crate::launcher::SessionTurnRequest {
                            org,
                            project,
                            agent,
                            operation,
                            endpoint: None,
                            key,
                            on_missing: session_spec.on_missing.unwrap_or_default(),
                            on_closed: session_spec.on_closed.unwrap_or_default(),
                            idle_ttl: session_spec.idle_ttl.map(|d| d.to_std()),
                            max_lifetime: session_spec.max_lifetime.map(|d| d.to_std()),
                            input,
                            idempotency_key: idem_key,
                            trigger,
                            memory: Vec::new(),
                        },
                    )
                    .await
                    .map_err(DispatchError::from_problem)?
                {
                    crate::launcher::SessionTurnOutcome::Started(_) => {
                        Ok(DispatchOutcome::Delivered {
                            admitted_turn: true,
                        })
                    }
                    crate::launcher::SessionTurnOutcome::Dropped { reason } => {
                        Ok(DispatchOutcome::Suppressed {
                            disposition: DeliveryDisposition::SuppressedPolicy,
                            reason: format!("session turn dropped by policy: {reason}"),
                        })
                    }
                }
            }
            SubscriptionTargetKind::Swarm => {
                let swarm_target: SwarmTriggerTarget =
                    serde_json::from_value(sub.target_ref["swarm"].clone()).map_err(|e| {
                        DispatchError::new(
                            ProblemKind::InvalidInput,
                            format!("invalid targetRef.swarm: {e}"),
                        )
                    })?;
                let ev_json = serde_json::to_value(event).unwrap_or(Value::Null);
                let swarm_id = swarm_target
                    .id
                    .as_deref()
                    .map(|raw| {
                        // Accept literal ULID directly (H-12), falling back to CEL expression.
                        if let Ok(id) = raw.parse::<SwarmId>() {
                            Ok(id)
                        } else {
                            let resolved = resolve_cel_string_required(raw, &ev_json, "swarm.id")
                                .map_err(|m| {
                                DispatchError::new(ProblemKind::InvalidInput, m)
                            })?;
                            resolved.parse::<SwarmId>().map_err(|_| {
                                DispatchError::new(
                                    ProblemKind::InvalidInput,
                                    "invalid resolved targetRef.swarm.id",
                                )
                            })
                        }
                    })
                    .transpose()?;
                let swarm_key = swarm_target
                    .key
                    .as_deref()
                    .map(|raw| {
                        resolve_cel_string_required(raw, &ev_json, "swarm.key")
                            .map_err(|m| DispatchError::new(ProblemKind::InvalidInput, m))
                    })
                    .transpose()?;
                let body = input.to_string();
                let posted = self
                    .deps
                    .workflow
                    .tasks
                    .post_swarm_trigger(
                        owner,
                        SwarmTriggerRequest {
                            org,
                            project,
                            swarm_id,
                            swarm_key,
                            to: swarm_target.to,
                            body,
                            metadata: Some(input),
                            idempotency_key: idem_key,
                        },
                    )
                    .await
                    .map_err(DispatchError::from_problem)?;
                if posted {
                    Ok(DispatchOutcome::Delivered {
                        admitted_turn: false,
                    })
                } else {
                    Ok(DispatchOutcome::Suppressed {
                        disposition: DeliveryDisposition::SuppressedPolicy,
                        reason: "target swarm missing or closed".to_owned(),
                    })
                }
            }
            SubscriptionTargetKind::Workflow => {
                let workflow = sub.target_ref["workflow"]
                    .as_str()
                    .ok_or_else(|| {
                        DispatchError::new(ProblemKind::InvalidInput, "targetRef.workflow missing")
                    })?
                    .to_owned();
                let admission =
                    WorkflowAdmission::new(self.deps.workflow.clone(), self.deps.authz.clone());
                let ev_json = serde_json::to_value(event).unwrap_or(Value::Null);
                let cooldown = sub
                    .target_ref
                    .get("cooldown")
                    .filter(|v| !v.is_null())
                    .and_then(|v| serde_json::from_value(v.clone()).ok());
                let on_overlap: Option<daimyo_types::crd::TriggerOverlap> = sub
                    .target_ref
                    .get("onOverlap")
                    .filter(|v| !v.is_null())
                    .and_then(|v| serde_json::from_value(v.clone()).ok());
                // Evaluate `key` as CEL per event (H-1) instead of passing raw expression text!
                let key_policy = match sub.target_ref.get("key").and_then(Value::as_str) {
                    Some(raw_key) => {
                        let resolved_key =
                            resolve_cel_string_required(raw_key, &ev_json, "workflow.key")
                                .map_err(|m| DispatchError::new(ProblemKind::InvalidInput, m))?;
                        Some(TriggerKeyPolicy {
                            key: resolved_key,
                            signal_name: sub
                                .target_ref
                                .get("signalName")
                                .and_then(Value::as_str)
                                .map(str::to_owned)
                                .filter(|_| {
                                    on_overlap == Some(daimyo_types::crd::TriggerOverlap::Signal)
                                }),
                            cooldown,
                        })
                    }
                    None => None,
                };
                match admission
                    .start_with_trigger_key(
                        owner,
                        StartWorkflow {
                            org,
                            project,
                            workflow,
                            input,
                            idempotency_key: Some(idem_key),
                            trigger,
                        },
                        key_policy,
                    )
                    .await
                    .map_err(DispatchError::from_problem)?
                {
                    crate::admission::StartTriggeredOutcome::Started(_) => {
                        Ok(DispatchOutcome::Delivered {
                            admitted_turn: false,
                        })
                    }
                    crate::admission::StartTriggeredOutcome::InCooldown { .. } => {
                        Ok(DispatchOutcome::Suppressed {
                            disposition: DeliveryDisposition::SuppressedCooldown,
                            reason: "workflow trigger key in cooldown".to_owned(),
                        })
                    }
                    crate::admission::StartTriggeredOutcome::ActiveOverlap { active_run_id } => {
                        match on_overlap.unwrap_or_default() {
                            daimyo_types::crd::TriggerOverlap::Defer
                            | daimyo_types::crd::TriggerOverlap::Queue => Err(DispatchError::new(
                                ProblemKind::Unavailable,
                                format!("workflow run {active_run_id} overlaps trigger key"),
                            )),
                            _ => Ok(DispatchOutcome::Suppressed {
                                disposition: DeliveryDisposition::SuppressedPolicy,
                                reason: format!(
                                    "workflow run {active_run_id} overlaps trigger key"
                                ),
                            }),
                        }
                    }
                }
            }
            SubscriptionTargetKind::WaitEvent => {
                let wait_id = sub.target_ref["waitId"].as_str().ok_or_else(|| {
                    DispatchError::new(
                        ProblemKind::InvalidInput,
                        "targetRef.waitId missing for waitEvent subscription",
                    )
                })?;
                let engine = crate::engine::WorkflowEngine::new(self.deps.workflow.clone());
                engine
                    .on_typed_event_wait(&org, wait_id, event)
                    .await
                    .map_err(DispatchError::from_problem)?;
                Ok(DispatchOutcome::Delivered {
                    admitted_turn: false,
                })
            }
            SubscriptionTargetKind::SessionMachine | SubscriptionTargetKind::SwarmMachine => {
                Err(DispatchError::new(
                    ProblemKind::Internal,
                    "machine targets must deliver inside the fenced transaction",
                ))
            }
        }
    }

    async fn run_pre_admission_check(
        &self,
        sub: &EventSubscriptionRow,
        grants: &[GrantSpec],
        org_openbao_path: &str,
        check: &daimyo_types::trigger_source::PreAdmissionCheck,
        event: &Value,
    ) -> Result<bool, DispatchError> {
        let timeout = check
            .timeout
            .map(|d| d.to_std())
            .unwrap_or(Duration::from_secs(15));
        let identity = CallIdentity {
            org: sub.org_id.clone(),
            project: sub.project.clone(),
            kind: "subscription",
            caller: sub.owner_sub.clone(),
            run: sub.id.clone(),
            swarm_id: None,
        };
        let result = execute_observed_read(
            &self.deps.http,
            self.deps.secrets.as_ref(),
            Some(org_openbao_path),
            self.deps.task_issuer.as_deref(),
            Some(&identity),
            grants,
            &check.reader,
            timeout,
            &format!("subscription.{}.check", sub.name),
        )
        .await
        .map_err(|e| match e {
            daimyo_types::machine::CallFailure::Refused(msg) => {
                DispatchError::new(ProblemKind::PolicyDenied, msg)
            }
            daimyo_types::machine::CallFailure::Retryable(msg)
            | daimyo_types::machine::CallFailure::Ambiguous(msg) => {
                DispatchError::new(ProblemKind::Unavailable, msg)
            }
        })?;
        let expr = Expr::compile(&check.predicate)
            .map_err(|e| DispatchError::new(ProblemKind::InvalidInput, e.to_string()))?;
        let mut scope = Scope::new().with_event(event.clone());
        scope.add("result", result);
        expr.eval_bool(&scope, "heartbeat.check.predicate")
            .map_err(|e| DispatchError::new(ProblemKind::InvalidInput, e.to_string()))
    }

    async fn load_org_openbao_path(&self, org_id: &str) -> Result<String, String> {
        let mut conn = self
            .deps
            .workflow
            .store
            .engine_conn()
            .await
            .map_err(|e| e.to_string())?;
        daimyo_store::orgs::openbao_path(&mut conn, org_id)
            .await
            .map_err(|e| e.to_string())
    }

    async fn load_authorized_grants(
        &self,
        sub: &EventSubscriptionRow,
        owner: &Principal,
    ) -> Result<(Vec<GrantSpec>, String), DispatchError> {
        let agent_name = sub
            .target_ref
            .get("agent")
            .and_then(Value::as_str)
            .or_else(|| sub.target_ref.get("grantsFrom").and_then(Value::as_str))
            .ok_or_else(|| {
                DispatchError::new(
                    ProblemKind::InvalidInput,
                    "subscription has no agent/grantsFrom bound for MCP/HTTP grant lookup",
                )
            })?;
        let org: OrgName = sub
            .org_id
            .parse()
            .map_err(|_| DispatchError::new(ProblemKind::InvalidInput, "invalid org"))?;
        let project: ProjectName = sub
            .project
            .parse()
            .map_err(|_| DispatchError::new(ProblemKind::InvalidInput, "invalid project"))?;
        let parsed_agent: AgentName = agent_name
            .parse()
            .map_err(|_| DispatchError::new(ProblemKind::InvalidInput, "invalid agent name"))?;
        if let Principal::Workload {
            project: wp,
            agent: wa,
            ..
        } = owner
            && (wp != &project || wa != &parsed_agent)
        {
            return Err(DispatchError::new(
                ProblemKind::PolicyDenied,
                "workload cannot read grants of another agent or project",
            ));
        }
        let authorizer = self
            .deps
            .authz
            .authorizer(&org)
            .await
            .map_err(DispatchError::from_problem)?;
        let is_own_workload = matches!(
            owner,
            Principal::Workload {
                project: wp,
                agent: wa,
                ..
            } if wp == &project && wa == &parsed_agent
        );
        // Declarative controller-owned agent triggers run as `Service trigger:<project>/<agent>`
        // and are authorized to read their own agent's grants (N-2 / H-5).
        let is_own_controller_trigger = sub.created_by == format!("controller:agent:{agent_name}")
            && sub.owner_sub == format!("trigger:{}/{agent_name}", sub.project)
            && matches!(owner, Principal::Service { id, .. } if id == &sub.owner_sub);
        if !is_own_workload
            && !is_own_controller_trigger
            && !authorizer
                .evaluate(&AuthzRequest {
                    principal: owner.clone(),
                    action: Action::AgentUseGrants,
                    resource: Resource::Agent {
                        org: org.clone(),
                        project: project.clone(),
                        agent: parsed_agent,
                    },
                    context: AuthzContext::default(),
                })
                .allowed
        {
            return Err(DispatchError::new(
                ProblemKind::PolicyDenied,
                format!("owner no longer authorized for agent::use_grants on {agent_name:?}"),
            ));
        }

        let mut conn = self
            .deps
            .workflow
            .store
            .engine_conn()
            .await
            .map_err(|e| DispatchError::new(ProblemKind::Unavailable, e.to_string()))?;
        let openbao_path = daimyo_store::orgs::openbao_path(&mut conn, &sub.org_id)
            .await
            .map_err(|e| DispatchError::new(ProblemKind::Unavailable, e.to_string()))?;
        let agent = daimyo_store::agents::get(&mut conn, &sub.org_id, agent_name)
            .await
            .map_err(|e| DispatchError::new(ProblemKind::Unavailable, e.to_string()))?
            .ok_or_else(|| {
                DispatchError::new(
                    ProblemKind::NotFound,
                    format!("agent {agent_name:?} not found"),
                )
            })?;
        if agent.project != sub.project {
            return Err(DispatchError::new(
                ProblemKind::PolicyDenied,
                "granting agent belongs to a different project",
            ));
        }
        let mut grants: Vec<GrantSpec> = serde_json::from_value(agent.spec["grants"].clone())
            .map_err(|e| DispatchError::new(ProblemKind::Internal, e.to_string()))?;

        // Enforce workload effective grant narrowing and revocation at read time too.
        if let Principal::Workload { workload, .. } = owner {
            let gs = daimyo_store::grant_state::get_workload(&mut conn, workload)
                .await
                .map_err(|e| DispatchError::new(ProblemKind::Unavailable, e.to_string()))?
                .ok_or_else(|| {
                    DispatchError::new(ProblemKind::PolicyDenied, "workload grant state missing")
                })?;
            if gs.drain_state != daimyo_store::grant_state::GrantDrainState::Active {
                return Err(DispatchError::new(
                    ProblemKind::PolicyDenied,
                    "workload grants are revoked or draining",
                ));
            }
            if let Some(effective) = gs.effective_grants {
                grants = effective;
            }
        }
        Ok((grants, openbao_path))
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_disposition_once(
        &self,
        sub: &EventSubscriptionRow,
        source_key: &str,
        upstream_event_id: &str,
        occurrence_time: DateTime<Utc>,
        disposition: DeliveryDisposition,
        reason: Option<&str>,
        dispatch_ref: Option<&Value>,
    ) -> Result<(), String> {
        let mut conn = self
            .deps
            .workflow
            .store
            .engine_conn()
            .await
            .map_err(|e| e.to_string())?;
        event_subscriptions::record_delivery_once(
            &mut conn,
            &sub.org_id,
            &sub.id,
            sub.generation,
            source_key,
            upstream_event_id,
            occurrence_time,
            disposition.as_str(),
            reason,
            dispatch_ref,
        )
        .await
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    async fn record_suppression_only(
        &self,
        sub: &EventSubscriptionRow,
        disposition: DeliveryDisposition,
        reason: &str,
        next_check_at: DateTime<Utc>,
    ) {
        self.commit_simple_update(
            sub,
            CheckpointUpdate {
                next_check_at: Some(next_check_at),
                last_disposition: Some(disposition.as_str()),
                last_error: Some(Some(reason)),
                suppressions_delta: 1,
                ..Default::default()
            },
        )
        .await;
    }

    async fn mark_degraded(
        &self,
        sub: &EventSubscriptionRow,
        reason_code: &str,
        detail: &str,
        now: DateTime<Utc>,
    ) {
        self.deps
            .metrics
            .failures_total
            .with_label_values(&[reason_code])
            .inc();
        let next = now + chrono::Duration::seconds(30);
        self.commit_simple_update(
            sub,
            CheckpointUpdate {
                status: Some("degraded"),
                degraded_reason: Some(Some(reason_code)),
                last_disposition: Some(DeliveryDisposition::Degraded.as_str()),
                last_error: Some(Some(detail)),
                next_check_at: Some(next),
                failures_delta: 1,
                ..Default::default()
            },
        )
        .await;
    }

    async fn commit_simple_update(&self, sub: &EventSubscriptionRow, upd: CheckpointUpdate<'_>) {
        match self.deps.workflow.store.engine_conn().await {
            Ok(mut conn) => {
                if let Err(err) = event_subscriptions::commit_checkpoint(
                    &mut conn,
                    &sub.id,
                    sub.generation,
                    sub.lease_token,
                    &upd,
                )
                .await
                {
                    warn!(subscription = %sub.id, error = %err, "failed committing observation checkpoint");
                }
            }
            Err(err) => {
                warn!(subscription = %sub.id, error = %err, "failed acquiring connection to commit checkpoint");
            }
        }
    }
}

struct InactivityTracker {
    state: &'static str,
    last_progress: Option<DateTime<Utc>>,
    deadline: Option<DateTime<Utc>>,
    incident_key: Option<String>,
    dirty_state: bool,
    dirty_deadline: bool,
    dirty_incident: bool,
}

impl InactivityTracker {
    fn from_sub(sub: &EventSubscriptionRow, _policy: &HeartbeatPolicy) -> Self {
        let state = match sub.inactivity_state.as_str() {
            "armed" => "armed",
            "escalated" => "escalated",
            "terminal" => "terminal",
            _ => "idle",
        };
        Self {
            state,
            last_progress: sub.last_progress_at,
            deadline: sub.inactivity_deadline_at,
            incident_key: sub.active_incident_key.clone(),
            dirty_state: false,
            dirty_deadline: false,
            dirty_incident: false,
        }
    }

    fn arm(&mut self, deadline: DateTime<Utc>) {
        self.state = "armed";
        self.deadline = Some(deadline);
        self.dirty_state = true;
        self.dirty_deadline = true;
    }

    fn mark_terminal(&mut self) {
        self.state = "terminal";
        self.deadline = None;
        self.incident_key = None;
        self.dirty_state = true;
        self.dirty_deadline = true;
        self.dirty_incident = true;
    }

    fn mark_escalated(&mut self, incident: String) {
        self.state = "escalated";
        self.deadline = None;
        self.incident_key = Some(incident);
        self.dirty_state = true;
        self.dirty_deadline = true;
        self.dirty_incident = true;
    }

    fn observe(
        &mut self,
        sub: &EventSubscriptionRow,
        policy: &HeartbeatPolicy,
        event: &CloudEvent,
        sender: Option<&str>,
    ) {
        let Some(inact) = &policy.inactivity else {
            return;
        };
        if self.state == "terminal" {
            return;
        }
        if inact.progress.is_terminal(event) {
            self.mark_terminal();
            return;
        }
        if is_qualifying_progress(&inact.progress, event, sender, Some(&self_sender(sub))) {
            let candidate = event.time + inact.threshold.to_time_delta();
            self.last_progress = Some(self.last_progress.map_or(event.time, |p| p.max(event.time)));
            self.deadline = Some(self.deadline.map_or(candidate, |d| d.max(candidate)));
            self.state = "armed";
            self.incident_key = None;
            self.dirty_state = true;
            self.dirty_deadline = true;
            self.dirty_incident = true;
        }
    }

    fn apply_to<'a>(&'a self, mut upd: CheckpointUpdate<'a>) -> CheckpointUpdate<'a> {
        if self.last_progress.is_some() {
            upd.last_progress_at = self.last_progress;
        }
        if self.dirty_state {
            upd.inactivity_state = Some(self.state);
        }
        if self.dirty_deadline {
            upd.inactivity_deadline_at = Some(self.deadline);
        }
        if self.dirty_incident {
            upd.active_incident_key = Some(self.incident_key.as_deref());
        }
        // Keep `next_check_at` waking at or before an armed inactivity deadline
        // now that `claim_due` honors `next_check_at` strictly (H-10).
        if self.state == "armed"
            && let Some(deadline) = self.deadline
        {
            upd.next_check_at = Some(match upd.next_check_at {
                Some(existing) => existing.min(deadline),
                None => deadline,
            });
        }
        upd
    }
}

#[derive(Debug)]
struct DispatchError {
    kind: ProblemKind,
    message: String,
}

impl DispatchError {
    fn new(kind: ProblemKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    fn from_problem(problem: Problem) -> Self {
        let kind = problem.kind;
        let message = problem_msg(&problem);
        Self { kind, message }
    }

    /// Structured classification on `ProblemKind` (never substring matching — N-4).
    fn is_permanent(&self) -> bool {
        matches!(
            self.kind,
            ProblemKind::InvalidInput
                | ProblemKind::PolicyDenied
                | ProblemKind::NotFound
                | ProblemKind::Unauthenticated
        )
    }
}

enum DispatchOutcome {
    Delivered {
        admitted_turn: bool,
    },
    Suppressed {
        disposition: DeliveryDisposition,
        reason: String,
    },
}

enum PolicyGate {
    Allow,
    Suppress {
        disposition: DeliveryDisposition,
        reason: String,
    },
}

enum ProcessOutcome {
    Delivered { admitted_turn: bool },
    Suppressed,
}

trait SubExt {
    fn source_key(&self) -> String;
}

impl SubExt for EventSubscriptionRow {
    fn source_key(&self) -> String {
        serde_json::from_value::<TriggerSource>(self.source.clone())
            .map(|s| s.identity_key())
            .unwrap_or_else(|_| self.reader_key.clone())
    }
}

fn self_sender(sub: &EventSubscriptionRow) -> String {
    format!("observations/{}", sub.id)
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
}

fn problem_msg(problem: &Problem) -> String {
    problem
        .detail
        .clone()
        .unwrap_or_else(|| problem.title.clone())
}

fn next_heartbeat_time(_policy: &HeartbeatPolicy, now: DateTime<Utc>) -> DateTime<Utc> {
    now + chrono::Duration::seconds(DEFAULT_POLL_SECS)
}

fn resolve_cel_string_required(raw: &str, ev_json: &Value, label: &str) -> Result<String, String> {
    let expr = Expr::compile(raw).map_err(|e| format!("{label} compile error: {e}"))?;
    let scope = Scope::new().with_event(ev_json.clone());
    match expr.eval(&scope, label) {
        Ok(Value::String(s)) if !s.trim().is_empty() => Ok(s),
        Ok(other) => Err(format!(
            "{label} evaluated to {other}, expected non-empty string"
        )),
        Err(err) => Err(format!("{label} eval error: {err}")),
    }
}

fn check_reader_grant(
    grants: &[GrantSpec],
    reader: &daimyo_types::trigger_source::ObservedReader,
) -> Result<(), String> {
    match reader {
        daimyo_types::trigger_source::ObservedReader::Mcp { grant, tool, .. } => {
            let mcp = grants
                .iter()
                .find(|g| g.name == *grant)
                .and_then(|g| g.mcp.as_ref())
                .ok_or_else(|| format!("mcp grant {grant:?} not found or revoked"))?;
            if matches!(mcp.auth, Some(GrantAuth::TaskToken { .. })) {
                return Err(
                    "taskToken grants are not yet supported for unattended MCP reads".into(),
                );
            }
            check_mcp_unattended_read(mcp, tool, grant)
        }
        daimyo_types::trigger_source::ObservedReader::Http { grant, .. } => {
            let http = grants
                .iter()
                .find(|g| g.name == *grant)
                .and_then(|g| g.http.as_ref())
                .ok_or_else(|| format!("http grant {grant:?} not found or revoked"))?;
            if matches!(http.auth, Some(GrantAuth::TaskToken { .. })) {
                return Err(
                    "taskToken grants are not yet supported for unattended HTTP reads".into(),
                );
            }
            Ok(())
        }
    }
}

/// Checks whether `event` counts as qualifying progress (structurally rejecting
/// keepalives, retries, reconnects, observer traffic, and self-messages).
pub fn is_qualifying_progress(
    matcher: &ProgressMatcher,
    event: &CloudEvent,
    sender: Option<&str>,
    self_sender: Option<&str>,
) -> bool {
    if !matcher.matches_shape(event, sender, self_sender) {
        return false;
    }
    if let Some(filter) = &matcher.filter {
        let Ok(expr) = Expr::compile(filter) else {
            return false;
        };
        let Ok(ev_json) = serde_json::to_value(event) else {
            return false;
        };
        let scope = Scope::new().with_event(ev_json);
        return expr
            .eval_bool(&scope, "inactivity.progress.filter")
            .unwrap_or(false);
    }
    true
}

/// Dry-run explains a stored subscription including status, budgets, cooldown,
/// pre-admission check presence, and sample evaluation.
pub fn explain_sample_for_subscription(
    sub: &EventSubscriptionRow,
    policy: Option<&HeartbeatPolicy>,
    self_sender: Option<&str>,
    sample: &CloudEvent,
    sender: Option<&str>,
    now: DateTime<Utc>,
) -> ExplainOutcome {
    if sub.status != "active" && sub.status != "degraded" {
        return ExplainOutcome {
            would_deliver: false,
            disposition: DeliveryDisposition::SuppressedCheck.as_str().to_owned(),
            reason: format!("subscription status is {}", sub.status),
            counts_as_progress: false,
            is_terminal: false,
            projected_input: None,
        };
    }
    if let Some(exp) = sub.expires_at
        && exp <= now
    {
        return ExplainOutcome {
            would_deliver: false,
            disposition: DeliveryDisposition::SuppressedBudget.as_str().to_owned(),
            reason: "subscription has expired".to_owned(),
            counts_as_progress: false,
            is_terminal: false,
            projected_input: None,
        };
    }
    if let Some(cooldown) = policy.and_then(|p| p.cooldown)
        && let Some(last) = sub.last_delivered_at
        && now < last + cooldown.to_time_delta()
    {
        return ExplainOutcome {
            would_deliver: false,
            disposition: DeliveryDisposition::SuppressedCooldown.as_str().to_owned(),
            reason: "currently inside cooldown window".to_owned(),
            counts_as_progress: false,
            is_terminal: false,
            projected_input: None,
        };
    }
    if let Some(max_reads) = policy.and_then(|p| p.max_reads)
        && (sub.reads_count as u64) >= max_reads
    {
        return ExplainOutcome {
            would_deliver: false,
            disposition: DeliveryDisposition::SuppressedBudget.as_str().to_owned(),
            reason: "maxReads budget exhausted".to_owned(),
            counts_as_progress: false,
            is_terminal: false,
            projected_input: None,
        };
    }
    let mut outcome = explain_sample(
        sub.filter.as_deref(),
        sub.input_expr.as_deref(),
        policy,
        self_sender,
        sample,
        sender,
        now,
    );
    if outcome.would_deliver && policy.and_then(|p| p.check.as_ref()).is_some() {
        outcome.reason =
            "matched source, policy, and filter (live pre-admission check not executed in dry run)"
                .to_owned();
    }
    outcome
}

/// Dry-run explains how a trigger or subscription would classify `sample`
/// without spending inference or contacting any target.
pub fn explain_sample(
    filter: Option<&str>,
    input_expr: Option<&str>,
    policy: Option<&HeartbeatPolicy>,
    self_sender: Option<&str>,
    sample: &CloudEvent,
    sender: Option<&str>,
    now: DateTime<Utc>,
) -> ExplainOutcome {
    let ev_json = serde_json::to_value(sample).unwrap_or(Value::Null);
    let counts_as_progress = policy
        .and_then(|p| p.inactivity.as_ref())
        .is_some_and(|i| is_qualifying_progress(&i.progress, sample, sender, self_sender));
    let is_terminal = policy
        .and_then(|p| p.inactivity.as_ref())
        .is_some_and(|i| i.progress.is_terminal(sample));

    if let Some(me) = self_sender
        && sample.source == me
    {
        return ExplainOutcome {
            would_deliver: false,
            disposition: DeliveryDisposition::SuppressedSelf.as_str().to_owned(),
            reason: "self-triggered event suppressed".to_owned(),
            counts_as_progress: false,
            is_terminal,
            projected_input: None,
        };
    }
    if let Some(hours) = policy.and_then(|p| p.active_hours.as_ref()) {
        match hours.bounds_minutes().and_then(|(s, e)| {
            daimyo_cron::active_hours_contains(&hours.timezone, &hours.days, s, e, now)
                .map_err(|err| err.to_string())
        }) {
            Ok(true) => {}
            Ok(false) => {
                return ExplainOutcome {
                    would_deliver: false,
                    disposition: DeliveryDisposition::SuppressedActiveHours
                        .as_str()
                        .to_owned(),
                    reason: "outside configured activeHours".to_owned(),
                    counts_as_progress,
                    is_terminal,
                    projected_input: None,
                };
            }
            Err(err) => {
                return ExplainOutcome {
                    would_deliver: false,
                    disposition: DeliveryDisposition::Failed.as_str().to_owned(),
                    reason: err,
                    counts_as_progress,
                    is_terminal,
                    projected_input: None,
                };
            }
        }
    }
    if let Some(src) = filter {
        let expr = match Expr::compile(src) {
            Ok(e) => e,
            Err(err) => {
                return ExplainOutcome {
                    would_deliver: false,
                    disposition: DeliveryDisposition::SuppressedFilter.as_str().to_owned(),
                    reason: format!("filter compile error: {err}"),
                    counts_as_progress,
                    is_terminal,
                    projected_input: None,
                };
            }
        };
        let scope = Scope::new().with_event(ev_json.clone());
        match expr.eval_bool(&scope, "trigger.filter") {
            Ok(true) => {}
            Ok(false) => {
                return ExplainOutcome {
                    would_deliver: false,
                    disposition: DeliveryDisposition::SuppressedFilter.as_str().to_owned(),
                    reason: "filter evaluated to false".to_owned(),
                    counts_as_progress,
                    is_terminal,
                    projected_input: None,
                };
            }
            Err(err) => {
                return ExplainOutcome {
                    would_deliver: false,
                    disposition: DeliveryDisposition::SuppressedFilter.as_str().to_owned(),
                    reason: format!("filter evaluation error: {err}"),
                    counts_as_progress,
                    is_terminal,
                    projected_input: None,
                };
            }
        }
    }
    let projected_input = if let Some(src) = input_expr {
        match Expr::compile(src).and_then(|e| {
            let scope = Scope::new().with_event(ev_json.clone());
            e.eval(&scope, "trigger.input")
        }) {
            Ok(v) => Some(v),
            Err(err) => {
                return ExplainOutcome {
                    would_deliver: false,
                    disposition: DeliveryDisposition::Failed.as_str().to_owned(),
                    reason: format!("input projection failed: {err}"),
                    counts_as_progress,
                    is_terminal,
                    projected_input: None,
                };
            }
        }
    } else {
        Some(ev_json)
    };
    ExplainOutcome {
        would_deliver: true,
        disposition: DeliveryDisposition::Delivered.as_str().to_owned(),
        reason: "matched source, policy, and filter".to_owned(),
        counts_as_progress,
        is_terminal,
        projected_input,
    }
}

/// Unwraps MCP tool call envelopes (`structuredContent` or JSON text inside
/// `content`), rejects pagination/truncation markers so partial results never
/// resolve absences, and extracts keyed items cleanly.
fn extract_observed_items(
    obs: &ObservedReadSource,
    raw: &Value,
) -> Result<BTreeMap<String, Value>, (&'static str, String)> {
    // Unwrap MCP `tools/call` envelope if present.
    let unwrapped_owned;
    let payload = if let Some(obj) = raw.as_object() {
        if let Some(sc) = obj.get("structuredContent") {
            sc
        } else if let Some(Value::Array(content)) = obj.get("content") {
            if let Some(text) = content.iter().find_map(|c| {
                (c.get("type").and_then(Value::as_str) == Some("text"))
                    .then(|| c.get("text").and_then(Value::as_str))
                    .flatten()
            }) {
                unwrapped_owned = serde_json::from_str::<Value>(text).map_err(|_| {
                    (
                        "uncomparable_sample",
                        "MCP tool text content is not valid JSON".into(),
                    )
                })?;
                &unwrapped_owned
            } else {
                raw
            }
        } else {
            raw
        }
    } else {
        raw
    };

    // Refuse partial / paginated responses so absences never become false resolutions.
    if let Some(map) = payload.as_object()
        && (map.get("hasMore").and_then(Value::as_bool) == Some(true)
            || map.get("truncated").and_then(Value::as_bool) == Some(true)
            || map.get("nextCursor").is_some_and(|v| !v.is_null())
            || map.get("nextPageToken").is_some_and(|v| !v.is_null()))
    {
        return Err((
            "sample_truncated",
            "observed read response indicated pagination or truncation".into(),
        ));
    }

    let max_items = obs.max_items.unwrap_or(500).clamp(1, 2_000) as usize;
    let items: Vec<Value> = match payload {
        Value::Array(arr) => arr.clone(),
        Value::Object(map) => {
            if let Some(Value::Array(arr)) = map.get("items") {
                arr.clone()
            } else {
                return Err((
                    "uncomparable_sample",
                    "observed read must return a JSON array or an object with an `items` array"
                        .into(),
                ));
            }
        }
        Value::Null => {
            return Err((
                "uncomparable_sample",
                "observed read returned null; refusing to treat as empty".into(),
            ));
        }
        _ => {
            return Err((
                "uncomparable_sample",
                "observed read must return a JSON array or `{ items: [...] }`".into(),
            ));
        }
    };
    if items.len() > max_items {
        return Err((
            "sample_truncated",
            format!(
                "observed read returned {} items (> maxItems {max_items})",
                items.len()
            ),
        ));
    }
    let id_expr =
        Expr::compile(&obs.identity).map_err(|e| ("invalid_identity_expr", e.to_string()))?;
    let proj_expr = obs
        .project
        .as_deref()
        .map(|s| Expr::compile(s).map_err(|e| ("invalid_project_expr", e.to_string())))
        .transpose()?;
    let mut out = BTreeMap::new();
    for item in items {
        let mut scope = Scope::new();
        scope.add("item", item.clone());
        let key = match id_expr.eval(&scope, "observedRead.identity") {
            Ok(Value::String(s)) if !s.trim().is_empty() => s,
            Ok(Value::Number(n)) => n.to_string(),
            Ok(other) => {
                return Err((
                    "invalid_identity_value",
                    format!("observedRead.identity produced {other}, expected string or number"),
                ));
            }
            Err(e) => return Err(("identity_eval_failed", e.to_string())),
        };
        let projected = if let Some(ref expr) = proj_expr {
            expr.eval(&scope, "observedRead.project")
                .map_err(|e| ("project_eval_failed", e.to_string()))?
        } else {
            item
        };
        out.insert(key, projected);
    }
    Ok(out)
}

struct FindingCandidate {
    key: String,
    subject_ref: String,
    state: FindingState,
    result: Value,
    source_refs: Value,
}

fn extract_finding_from_event(event: &CloudEvent, _at: DateTime<Utc>) -> Option<FindingCandidate> {
    if event.r#type == "daimyo.approval.v1" {
        let id = event.data.get("id")?.as_str()?;
        let raw_state = event
            .data
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("open");
        let state = match raw_state {
            "open" => FindingState::Open,
            "resolved" | "expired" | "canceled" => FindingState::Resolved,
            _ => FindingState::Updated,
        };
        return Some(FindingCandidate {
            key: format!("approval:{id}"),
            subject_ref: format!("approvals/{id}"),
            state,
            result: event.data.clone(),
            source_refs: json!([{"kind": "approvalEvent", "id": event.id, "approvalId": id}]),
        });
    }
    if event.r#type == "daimyo.machine.v1"
        && let Some(finding) = event.data.pointer("/input/finding")
    {
        let key = finding.get("key")?.as_str()?.to_owned();
        let state = finding
            .get("state")
            .and_then(Value::as_str)
            .and_then(FindingState::parse)
            .unwrap_or(FindingState::Open);
        return Some(FindingCandidate {
            key: key.clone(),
            subject_ref: format!("findings/{key}"),
            state,
            result: finding
                .get("result")
                .cloned()
                .unwrap_or_else(|| finding.clone()),
            source_refs: json!([{"kind": "machineEvent", "id": event.id}]),
        });
    }
    if event.r#type.starts_with("daimyo.observation.")
        && let Some(key) = event.data.get("key").and_then(Value::as_str)
    {
        let state = match event.data.get("change").and_then(Value::as_str) {
            Some("opened") => FindingState::Open,
            Some("updated") => FindingState::Updated,
            Some("resolved") => FindingState::Resolved,
            Some("withdrawn") => FindingState::Withdrawn,
            _ => FindingState::Open,
        };
        return Some(FindingCandidate {
            key: format!("obs:{key}"),
            subject_ref: format!("observations/{key}"),
            state,
            result: event.data.clone(),
            source_refs: json!([{"kind": "observedRead", "id": event.id}]),
        });
    }
    None
}
