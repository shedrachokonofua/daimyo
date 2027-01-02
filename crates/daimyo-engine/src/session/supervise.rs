//! One supervisor per hot session (X2, X3, §11a.2).
//!
//! The supervisor holds the session's lease and is the only thing that moves
//! it. It launches one pod whose deadline is the session's `expires_at` and
//! whose task id is the session id, then drains the session's `pending` turns
//! in order: each turn is a task the supervisor admits and streams itself,
//! never the task engine. After the last turn it starts the idle timer; when
//! that fires it snapshots `/workspace`, finishes the pod, revokes the grants
//! and leaves the session `cold`.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_a2a::{A2aClient, A2aStream, StreamItem, Terminal};
use daimyo_broker::{MintContext, MintedSet};
use daimyo_config::CompiledRevision;
use daimyo_launcher::{Handle, LaunchTarget};
use daimyo_store::lease_groups::{self, Standing};
use daimyo_store::{log_wake::LogWake, revisions, session_steers, sessions, tasks};
use daimyo_types::contract::{
    SessionCheckpoint, SessionContext, SessionHistoryEntry, SessionRole, TaskContext, TaskMessage,
    TaskResume, env, ports,
};
use daimyo_types::events::{CloudEvent, SESSION_V1, session_resource, session_subject, source};
use daimyo_types::grants::GrantsFile;
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId,
};
use daimyo_types::interruption::Interruption;
use daimyo_types::workload::Workload;

use daimyo_types::session::SessionState;
use daimyo_types::task::{FailureReason, TaskState};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::deps::EngineDeps;
use crate::events::TaskEvents;
use crate::journal::UNRESUMABLE;
use crate::machine::{TaskInput, next_state};
use crate::session::{GRANT_RENEW_LEAD, GRANT_WINDOW, HISTORY_CAP_BYTES, PRESIGN_TTL};
use daimyo_store::tasks::TaskPatch;

/// Best-effort archives drain on shutdown, but cannot hold the engine open.
const ARCHIVE_DRAIN_GRACE: Duration = Duration::from_secs(5);

/// Failure inside a session supervisor, preserving deterministic database data
/// errors (`SQLSTATE` class `22` or `StoreError::JsonbKeyCollision`) without
/// carrying raw database messages, details, or session content.
#[derive(Clone, Debug)]
pub(crate) enum SupError {
    /// Non-data failure (network, lock/pool timeout, `25P02`, runner errors, etc.).
    Other(String),
    /// Deterministic data error carrying only fixed text and optional SQLSTATE.
    Data(daimyo_store::DataError),
}

impl std::fmt::Display for SupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Other(msg) => f.write_str(msg),
            Self::Data(err) => f.write_str(&err.safe_message()),
        }
    }
}

impl From<daimyo_store::DataError> for SupError {
    fn from(err: daimyo_store::DataError) -> Self {
        Self::Data(err)
    }
}

impl From<daimyo_store::StoreError> for SupError {
    fn from(err: daimyo_store::StoreError) -> Self {
        match err.data_error() {
            Some(data) => Self::Data(data),
            None => Self::Other(err.to_string()),
        }
    }
}

impl From<SupError> for NextTurnInputsError {
    fn from(err: SupError) -> Self {
        Self::Supervision(err)
    }
}

impl From<String> for SupError {
    fn from(msg: String) -> Self {
        Self::Other(msg)
    }
}

impl From<daimyo_broker::BrokerError> for SupError {
    fn from(err: daimyo_broker::BrokerError) -> Self {
        match err {
            daimyo_broker::BrokerError::Store(err) => err.into(),
            other => Self::Other(other.to_string()),
        }
    }
}

impl From<sqlx::Error> for SupError {
    fn from(err: sqlx::Error) -> Self {
        Self::from(daimyo_store::StoreError::from(err))
    }
}

enum DriveTurnError {
    /// The runner refused an unstarted turn with `CODE_RUNNER_DRAINING` (-32004).
    Draining(String),
    /// Deterministic data error raised while driving the turn.
    Data(daimyo_store::DataError),
    Other(String),
}

impl From<String> for DriveTurnError {
    fn from(value: String) -> Self {
        Self::Other(value)
    }
}

impl From<SupError> for DriveTurnError {
    fn from(err: SupError) -> Self {
        match err {
            SupError::Data(data) => Self::Data(data),
            SupError::Other(msg) => Self::Other(msg),
        }
    }
}

impl From<daimyo_store::StoreError> for DriveTurnError {
    fn from(err: daimyo_store::StoreError) -> Self {
        Self::from(SupError::from(err))
    }
}

impl From<sqlx::Error> for DriveTurnError {
    fn from(err: sqlx::Error) -> Self {
        Self::from(SupError::from(err))
    }
}

/// How a turn reaches the pod its supervisor drives (§8.5).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Delivery {
    /// A queued turn: admitted, then sent.
    Fresh,
    /// A turn a dead supervisor left in flight on the live pod.
    Adopt,
}

enum LiveInputs {
    Loaded,
    Restart,
    Failed,
}

enum NextTurnInputsError {
    Supervision(SupError),
    AvailabilityHold {
        turn: Option<Box<tasks::TaskRow>>,
        message: String,
    },
    Other(String),
}

struct SnapshotTarget {
    bucket: String,
    key: String,
}

#[derive(Default)]
struct NextTurnInputs {
    legacy_files: Option<Value>,
    downloads: crate::files::Downloads,
    readonly_input_slots: Vec<String>,
    mounted_file_set_inputs: Vec<Value>,
    assignment: Option<String>,
    assignment_explicit: bool,
}

#[derive(Default)]
struct ActiveFileSetState {
    source_turn: Option<tasks::TaskRow>,
    file_set_inputs: Vec<Value>,
    slots: Vec<String>,
    assignment: Option<String>,
    assignment_explicit: bool,
    stale_slots: Vec<String>,
}

/// Whether a session turn actually passed input staging and reached the agent.
///
/// Turns that failed during pod launch (`fail_start`) or live input delivery
/// (`fail_pending_input_turn`) transition to `Failed` with `a2a_task_id = None`
/// and must never be treated as having staged their inputs onto the pod.
fn turn_reached_agent(turn: &tasks::TaskRow) -> bool {
    turn.a2a_task_id.is_some()
        || matches!(
            turn.state,
            TaskState::Starting
                | TaskState::Running
                | TaskState::Succeeded
                | TaskState::NeedsReview
        )
}

fn assignment_has_changed(prev: Option<&str>, prev_explicit: bool, next: Option<&str>) -> bool {
    match (prev, prev_explicit, next) {
        (Some(prev), _, Some(next)) => next != prev,
        (Some(_), true, None) => true,
        (None, _, Some(_)) => true,
        _ => false,
    }
}

/// Extracts the shared leading `<assignment>` path component when every staged
/// slot follows `<assignment>/<slot>` (at least two segments).
fn slots_assignment_prefix(slots: &[String]) -> Option<String> {
    let mut prefix: Option<&str> = None;
    for slot in slots {
        let (first, rest) = slot.split_once('/')?;
        if first.is_empty() || rest.is_empty() {
            return None;
        }
        match prefix {
            None => prefix = Some(first),
            Some(existing) if existing == first => {}
            Some(_) => return None,
        }
    }
    prefix.map(str::to_owned)
}

/// The cold resume in flight (§15.4): the session moved `cold` → `hot`, and
/// this supervisor is serving the wake. Stamped by [`crate::session::warm`]
/// in the store before the claim; the pod its launch serves owes an
/// observation the moment it is ready (a `:warm`) or produces its first
/// agent event (a queued message).
struct ColdResume {
    /// When the cold→hot transition happened — the histogram's span start.
    warmed_at: DateTime<Utc>,
    /// `message` or `warm`: what woke the session.
    trigger: String,
    /// The `workspace` label: the restored workspace's saved size bucket.
    workspace: &'static str,
    /// When this supervisor started the launch that serves the resume: the
    /// end of the `claim` stage and the start of `launch`.
    claimed: Instant,
    /// Measured wait from `warmed_at` to `claimed_at` on the first launch
    /// attempt; emitted alongside `launch` once the pod starts so failed
    /// start attempts and exponential retry backoff never inflate `claim`.
    claim_seconds: f64,
    /// When the resumed pod was ready: the end of `launch` and the start of
    /// `first_event`. `None` until then.
    ready: Option<Instant>,
}

/// The `workspace` label of a cold resume (§15.4), from the size the restore
/// already knows: the journal chain's archives when the launch replays a
/// journal, else the saved snapshot's recorded size, else nothing saved.
fn restored_bucket(
    journal: Option<&daimyo_archive::journal::Manifest>,
    row: &sessions::SessionRow,
) -> &'static str {
    let bytes = match journal.and_then(daimyo_archive::journal::Manifest::restore_chain) {
        Some(chain) => chain.base.bytes.saturating_add(
            chain
                .increments
                .iter()
                .map(|increment| increment.bytes)
                .sum::<u64>(),
        ),
        None => row
            .workspace_ref
            .as_ref()
            .map_or(0, |_| row.workspace_bytes.unwrap_or(0).max(0) as u64),
    };
    crate::metrics::workspace_bucket(bytes)
}

/// How an idle session leaves its hot period (§11a.2, see [`Guard::go_cold`]).
#[derive(Clone, Copy, PartialEq, Eq)]
enum IdleExit {
    /// The session is cold and its supervisor is done.
    Cold,
    /// Activity or a turn won the cooling race: the existing pod stays up.
    Pod,
}

/// Session turns keep delivery context in their otherwise-unused task handle.
/// The launch marker and pod handle commit together; the message is saved
/// before network delivery so an ambiguous resend keeps its original context.
#[derive(serde::Serialize, serde::Deserialize)]
struct SessionDelivery {
    resumed: bool,
    message: Option<TaskMessage>,
    #[serde(default)]
    durable_resume_pending: bool,
}

/// Whether a turn ended or keeps running on its pod (§6.4).
#[derive(Clone, Copy, PartialEq, Eq)]
enum TurnFlow {
    /// The turn reached a terminal state (or was lost).
    Ended,
    /// The outcome loop keeps the turn running: resend with the feedback.
    Retry,
}
/// What the outcome loop decided for a turn's result (§6.4).
enum TurnGrade {
    /// The turn carries no outcome.
    None,
    /// The feedback went into the turn's input; it retries in its pod.
    Retry,
    /// The caller's cancel landed while the result was graded: the turn ends
    /// `canceled` (§6.4, §8.5).
    Canceled,
    /// The turn ends with this edge.
    Edge(Box<(TaskInput, TaskPatch, Option<String>)>),
}
/// Consecutive malformed stream items after which the stream is treated as
/// severed (§8.5): a stream that yields only garbage cannot spin forever.
/// A single malformed item between good ones is still skipped; any good
/// item resets the count.
const MALFORMED_BOUND: u32 = 3;
/// How many sessions one claim round takes.
const CLAIM_BATCH: i64 = 8;
/// How often a supervisor looks for an interrupt while a turn streams.
const CANCEL_POLL: Duration = Duration::from_millis(250);
/// Live traffic must not hold up durable turn supervision during a NATS outage.
const LIVE_PUBLISH_TIMEOUT: Duration = Duration::from_millis(100);
/// The longest a session waits before it is claimed again after its
/// supervisor failed; the base is capped at 250 ms and doubles per failure.
const RETRY_BACKOFF_CAP: Duration = Duration::from_secs(60);
/// The cap for a session on a molecule runner. A runner that cuts a run keeps
/// it for 20 s: a supervision that failed has to reattach inside that window.
const RUNNER_BACKOFF_CAP: Duration = Duration::from_secs(5);
/// How many times in a row a session's pod may fail to start before its
/// queued turns fail (`start`). Retry bases remain at most 250 ms even when
/// the idle scan backstop is configured much longer.
const START_ATTEMPTS: u32 = 10;
/// How long a grant renewal that failed waits before it is tried again.
const RENEW_RETRY: Duration = Duration::from_secs(60);

/// How one session supervision ended.
#[derive(Clone, Debug)]
enum SuperviseExit {
    /// Went cold, closed, or stopped on shutdown.
    Clean,
    /// Data-error close committed; release resources after clearing pending state.
    Closed { ended: Vec<TaskId> },
    /// Molecule runner pool had no compatible capacity; defer without
    /// counting against [`START_ATTEMPTS`].
    CapacityWait(Duration),
}

/// Result of waiting for a pending turn's lease-group place before launching a pod.
enum PlaceOutcome {
    Ready,
    Done,
    CapacityWait(Duration),
}

/// Result of [`Guard::ensure_pod`].
enum EnsurePod {
    Ready(url::Url),
    Done,
    CapacityWait(Duration),
}

/// The session half of an engine replica.
pub struct SessionEngine {
    deps: Arc<EngineDeps>,
}

impl SessionEngine {
    /// A session engine over `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self { deps }
    }

    /// Claims hot sessions and supervises them until `shutdown`.
    ///
    /// A supervisor that ends lets go of its session: a clean end (cold,
    /// closed) forgets it, so a later warm-up is claimed afresh; a failure
    /// pushes the lease out by a backoff, after which any replica, this one
    /// included, claims and supervises it again.
    pub async fn run(self, shutdown: CancellationToken) {
        let backstop = self
            .deps
            .cfg
            .poll_interval
            .min((self.deps.cfg.lease_ttl / 2).max(Duration::from_nanos(1)));
        // A session wake means there's work to claim. Board leases and
        // swarm expiry are time driven. Neither sweep may block admission.
        tokio::select! {
            () = self.drive_sessions(shutdown, backstop) => {}
            () = async {
                loop {
                    self.sweep_expired_swarms().await;
                    tokio::time::sleep(backstop).await;
                }
            } => {}
            () = async {
                loop {
                    super::rewind::recover(&self.deps).await;
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            } => {}
        }
    }

    async fn drive_sessions(&self, shutdown: CancellationToken, backstop: Duration) {
        let mut supervisors = JoinSet::new();
        let (completed_tx, mut completed_rx) = tokio::sync::mpsc::unbounded_channel();
        // The session each live supervisor drives, by its tokio task id.
        let mut held: HashMap<tokio::task::Id, SessionId> = HashMap::new();
        // Lent to each session's supervisor, so this loop keeps what the
        // supervisor recorded even when it fails or panics.
        let mut retries: HashMap<SessionId, Arc<RetryRecord>> = HashMap::new();
        let mut deferred: HashMap<SessionId, Instant> = HashMap::new();
        let mut wake = LogWake::work(&self.deps.store, "sessions");
        let mut scan = true;
        let wait = tokio::time::sleep(backstop);
        tokio::pin!(wait);
        loop {
            if scan {
                wake.drain();
                // Claim newly warmed / hot sessions first so `:warm` and queued
                // messages start their supervisors immediately without waiting
                // behind cold-wake or swarm expiry scans.
                let excluded: Vec<&str> = held.values().map(|id| id.as_str()).collect();
                let batch = tokio::select! {
                    _ = shutdown.cancelled() => break,
                    batch = self.claim(&excluded) => batch,
                };
                let mut rescan = batch.len() as i64 >= CLAIM_BATCH;
                for session in batch {
                    deferred.remove(&session);
                    let retry = retries.entry(session.clone()).or_default().clone();
                    let task = supervisors.spawn(supervise(
                        self.deps.clone(),
                        session.clone(),
                        shutdown.clone(),
                        retry,
                        completed_tx.clone(),
                    ));
                    held.insert(task.id(), session);
                }
                // A cold parent whose background call finished is warmed after
                // the immediate claim pass; if anything woke, trigger an
                // immediate rescan so it is claimed on the very next pass (§11a.9).
                let woke_any = tokio::select! {
                    _ = shutdown.cancelled() => break,
                    woke = self.wake_cold() => woke,
                };
                if woke_any {
                    rescan = true;
                }
                scan = rescan;
                let next = deferred_claim_deadline(&mut deferred, Instant::now(), backstop);
                wait.as_mut().reset(next);
                continue;
            }
            tokio::select! {
                _ = shutdown.cancelled() => break,
                Some((id, outcome)) = completed_rx.recv() => {
                    if let Some(session) = held.remove(&id) {
                        if let Some(due) = self.finished(&mut retries, session.clone(), outcome).await {
                            deferred.insert(session, due);
                        }
                        scan = true;
                    }
                }
                Some(done) = supervisors.join_next_with_id() => {
                    let (id, outcome) = match done {
                        Ok((id, outcome)) => (id, outcome),
                        Err(err) => (
                            err.id(),
                            Err(format!(
                                "supervisor panicked: {err}"
                            )),
                        ),
                    };
                    let Some(session) = held.remove(&id) else {
                        continue;
                    };
                    if let Some(due) = self.finished(&mut retries, session.clone(), outcome).await {
                        deferred.insert(session, due);
                    }
                    scan = true;
                }
                _ = wake.changed() => scan = true,
                _ = &mut wait => scan = true,
            }
        }
        if tokio::time::timeout(ARCHIVE_DRAIN_GRACE, async {
            while supervisors.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            warn!("session shutdown grace expired; aborting remaining work");
        }
        supervisors.shutdown().await;
    }

    async fn finished(
        &self,
        retries: &mut HashMap<SessionId, Arc<RetryRecord>>,
        session: SessionId,
        outcome: Result<SuperviseExit, String>,
    ) -> Option<Instant> {
        match outcome {
            Ok(SuperviseExit::Clean) => {
                retries.remove(&session);
                None
            }
            Ok(SuperviseExit::Closed { ended }) => {
                retries.remove(&session);
                release_closed(&self.deps, session, ended);
                None
            }
            Ok(SuperviseExit::CapacityWait(backoff)) => {
                // Physical runner saturation is a bounded wait, never a broken
                // startup: forget both failure streaks.
                retries.remove(&session);
                warn!(%session, ?backoff, "molecule runner pool full; deferring session launch");
                self.defer(&session, backoff).await
            }
            Err(err) => {
                let attempt = retries
                    .entry(session.clone())
                    .or_default()
                    .supervision_failed();
                let mut backoff = retry_backoff(self.deps.cfg.poll_interval, attempt);
                if backoff > RUNNER_BACKOFF_CAP && self.on_a_runner(&session).await {
                    backoff = RUNNER_BACKOFF_CAP;
                }
                warn!(%session, error = %err, attempt, ?backoff, "session supervision failed, retrying");
                self.defer(&session, backoff).await
            }
        }
    }

    /// Whether the session's pod is a run on a molecule runner.
    async fn on_a_runner(&self, session: &SessionId) -> bool {
        let Ok(mut conn) = self.deps.store.engine_conn().await else {
            return false;
        };
        let row = sessions::get(&mut conn, session).await.ok().flatten();
        row.is_some_and(|row| crate::interruption::on_a_runner(row.pod_handle.as_ref()))
    }

    /// Warms cold sessions that hold a pending job completion (§11a.9).
    ///
    /// A finished background agent call notifies `w:sessions` in its own
    /// transaction; this scan also runs on the poll backstop, so a crash
    /// between the child's terminal commit and the wake is recovered. A
    /// session the hot-slot limit refuses stays cold with its completion
    /// pending and is retried on the next pass.
    async fn wake_cold(&self) -> bool {
        let pending = match self.deps.store.engine_tx().await {
            Ok(mut tx) => {
                let pending = sessions_with_pending(&mut tx).await;
                let _ = tx.commit().await;
                pending
            }
            Err(err) => {
                warn!(error = %SupError::from(err), "cold session discovery could not open a transaction");
                return false;
            }
        };
        let mut woke = false;
        for session in pending {
            match crate::session::jobs::wake_cold_sup(&self.deps, &session).await {
                Ok(true) => woke = true,
                Ok(false) => {}
                Err(err) => {
                    warn!(%session, error = %err, "waking a cold session for a job completion failed");
                }
            }
        }
        woke
    }

    /// Closes open runtime swarms whose TTL deadline has passed (SPEC-0005).
    async fn sweep_expired_swarms(&self) {
        if let Err(err) = crate::swarm::sweep_board(&self.deps).await {
            warn!(?err, "board lease sweep failed");
        }
        // Catch-up for owned swarms whose run ended while the engine was
        // down between that end and the close (INV-SWARM-OWN-1).
        if let Err(err) = crate::swarm::close_owned(&self.deps, None).await {
            warn!(?err, "owned swarm sweep failed");
        }
        let expired = match self.deps.store.engine_tx().await {
            Ok(mut tx) => {
                let rows = daimyo_store::swarms::expired_open(&mut tx, Utc::now())
                    .await
                    .unwrap_or_default();
                let _ = tx.commit().await;
                rows
            }
            Err(_) => return,
        };
        for row in expired {
            if let Ok(id) = row.swarm_id() {
                crate::swarm::Swarms::close_expired(&self.deps, &id).await;
            }
        }
    }

    /// Claims unsupervised hot sessions.
    async fn claim(&self, excluded: &[&str]) -> Vec<SessionId> {
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return Vec::new();
        };
        let expires = Utc::now() + chrono_duration(self.deps.cfg.lease_ttl);
        let close_grace = chrono_duration(self.deps.cfg.snapshot_timeout)
            .checked_add(&crate::completion::SESSION_REAP_MARGIN)
            .unwrap_or(chrono::Duration::MAX);
        let closed_before = Utc::now()
            .checked_sub_signed(close_grace)
            .unwrap_or(chrono::DateTime::<Utc>::MIN_UTC);
        let Ok(retiring) = sessions::claim_retiring(
            &mut tx,
            &self.deps.cfg.replica_id,
            expires,
            CLAIM_BATCH,
            excluded,
            closed_before,
        )
        .await
        else {
            return Vec::new();
        };
        let Ok(hot) = sessions::claim_hot(
            &mut tx,
            &self.deps.cfg.replica_id,
            expires,
            CLAIM_BATCH,
            excluded,
        )
        .await
        else {
            return Vec::new();
        };
        if tx.commit().await.is_err() {
            return Vec::new();
        }
        retiring
            .into_iter()
            .chain(hot)
            .filter_map(|id| SessionId::new(id).ok())
            .collect()
    }

    /// Lets this replica's lease on `session` run out `backoff` from now, so
    /// the session is claimable again then and not before. A lease another
    /// replica took meanwhile is left alone.
    async fn defer(&self, session: &SessionId, backoff: Duration) -> Option<Instant> {
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return None;
        };
        let until = Utc::now() + chrono_duration(backoff);
        let due = Instant::now() + backoff;
        if !sessions::renew_lease(&mut tx, session, &self.deps.cfg.replica_id, until)
            .await
            .ok()?
        {
            return None;
        }
        tx.commit().await.ok()?;
        Some(due)
    }
}

/// Cold sessions with a pending completion, at most [`CLAIM_BATCH`] per pass.
async fn sessions_with_pending(conn: &mut sqlx::PgConnection) -> Vec<SessionId> {
    daimyo_store::session_jobs::cold_with_pending(conn, CLAIM_BATCH)
        .await
        .unwrap_or_else(|err| {
            warn!(error = %SupError::from(err), "cold session discovery failed");
            Vec::new()
        })
}

/// What one session's earlier supervisions on this replica still count
/// against it. Held in memory: the engine loop owns it and lends it to the
/// session's one live supervisor, so the counters need no ordering between
/// threads beyond the hand-over of the task itself.
#[derive(Default)]
struct RetryRecord {
    /// Failed supervisions since the last turn committed as succeeded, clean
    /// end or capacity wait. Sets the delay before the next claim.
    delay_streak: AtomicU32,
    /// Failed pod starts since the last launch or success. Bounded by
    /// [`START_ATTEMPTS`].
    start_streak: AtomicU32,
}

impl RetryRecord {
    fn delay_streak(&self) -> u32 {
        self.delay_streak.load(Ordering::Relaxed)
    }

    /// Counts a failed supervision and returns its attempt number.
    fn supervision_failed(&self) -> u32 {
        self.delay_streak.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Counts a failed pod start and returns whether another may follow.
    fn start_failed(&self) -> bool {
        self.start_streak.fetch_add(1, Ordering::Relaxed) + 1 < START_ATTEMPTS
    }

    /// A pod launched: the next one gets the whole start allowance.
    fn launched(&self) {
        self.start_streak.store(0, Ordering::Relaxed);
    }

    /// A turn committed as succeeded: later failures are unrelated to earlier ones.
    fn turn_succeeded(&self) {
        self.delay_streak.store(0, Ordering::Relaxed);
        self.start_streak.store(0, Ordering::Relaxed);
    }

    /// Whether a failure has delayed the session since it last did well.
    fn delayed(&self) -> bool {
        self.delay_streak() > 0
    }
}

/// Start at the poll interval or 250 ms, whichever is shorter, then double
/// for each earlier failure up to [`RETRY_BACKOFF_CAP`].
fn retry_backoff(poll_interval: Duration, attempt: u32) -> Duration {
    let base = poll_interval.min(Duration::from_millis(250));
    let doublings = attempt.saturating_sub(1).min(16);
    base.saturating_mul(1 << doublings).min(RETRY_BACKOFF_CAP)
}

fn deferred_claim_deadline(
    deferred: &mut HashMap<SessionId, Instant>,
    now: Instant,
    backstop: Duration,
) -> Instant {
    // A just-expired lease can miss PostgreSQL's transaction clock or a failed
    // claim. Keep one bounded follow-up scan instead of losing the deadline.
    let grace = Duration::from_millis(250);
    deferred.retain(|_, due| now < *due + grace);
    deferred
        .values()
        .map(|due| if *due > now { *due } else { *due + grace })
        .min()
        .map_or(now + backstop, |due| due.min(now + backstop))
}

/// Commits a `Hot -> Closed` transition for `session` after a deterministic
/// data error, strictly fenced by active hot-lease ownership.
///
/// Returns `Ok(Some((ended, admitted_calls)))` when the close committed (the
/// caller must settle `admitted_calls` and call [`release_closed`]), `Ok(None)`
/// when the session is missing, no longer `Hot`, or leased to another replica,
/// and `Err(SupError)` when persistence fails (preserving pod and workspace).
async fn try_commit_data_error_close(
    deps: &EngineDeps,
    session: &SessionId,
    err: &daimyo_store::DataError,
) -> Result<Option<(Vec<TaskId>, Vec<TaskId>)>, SupError> {
    let message = err.safe_message();
    let mut tx = deps.store.engine_tx().await?;
    sessions::lock_state(&mut tx, session).await?;
    let Some(row) = sessions::get(&mut tx, session).await? else {
        return Ok(None);
    };
    if !owns_hot_lease(deps, &row) {
        warn!(
            %session,
            state = ?row.state,
            lease_owner = ?row.lease_owner,
            replica = %deps.cfg.replica_id,
            "skipping data-error close without active hot lease ownership"
        );
        return Ok(None);
    }
    let moved =
        sessions::transition(&mut tx, session, SessionState::Hot, SessionState::Closed).await?;
    if !moved {
        return Ok(None);
    }
    Guard::clear_capacity_wait_tx(&mut tx, session).await?;
    let (ended, admitted_calls) =
        end_open_turns_with_message(&mut tx, session, Some(&message)).await?;
    for job in
        crate::session::jobs::end_live(&mut tx, session, daimyo_types::jobs::JobState::Canceled)
            .await?
    {
        crate::session::job_approvals::cancel(&mut tx, &job.id, "session:data_error").await?;
        daimyo_store::session_jobs::append_job_event(&mut tx, &row, &job).await?;
    }
    crate::session::jobs::stop_agent_calls(&mut tx, &row).await?;
    crate::session::jobs::suppress_wakes(&mut tx, session).await?;
    crate::machine_host::close_host_store(&mut tx, crate::machine_host::HOST, session.as_str())
        .await
        .map_err(|e| match e {
            crate::machine_host::CloseError::Store(err) => SupError::from(err),
            crate::machine_host::CloseError::Host(_) => {
                SupError::Other("closing the session machine failed".into())
            }
        })?;
    daimyo_store::timers::cancel_all_session_alarms(&mut tx, session.as_str()).await?;
    let org = row.org().map_err(|e| SupError::Other(e.to_string()))?;
    let project = row
        .project
        .parse::<ProjectName>()
        .map_err(|e| SupError::Other(e.to_string()))?;
    let agent = row
        .agent
        .parse::<AgentName>()
        .map_err(|e| SupError::Other(e.to_string()))?;
    sessions::append_event(
        &mut tx,
        session,
        super::state_event_with_reason(
            &org,
            &project,
            &agent,
            session,
            SessionState::Closed,
            Some(&message),
        ),
        Some(&session_subject(&org, &project, &agent, session)),
    )
    .await?;
    sessions::release_lease(&mut tx, session, &deps.cfg.replica_id).await?;
    tx.commit().await?;
    Ok(Some((ended, admitted_calls)))
}

fn owns_hot_lease(deps: &EngineDeps, row: &sessions::SessionRow) -> bool {
    row.state == SessionState::Hot
        && row.lease_owner.as_deref() == Some(deps.cfg.replica_id.as_str())
        && row
            .lease_expires_at
            .is_some_and(|expires| expires > Utc::now())
}

/// Supervises one session until it goes cold or closed, or the lease is lost.
///
/// The lease is renewed on its own clock beside the supervision, so a turn
/// that streams for minutes, a slow pod start or a snapshot never lets it
/// lapse: a lapsed lease hands the session to another replica, which would
/// end the running turn `lost` under this supervisor (X3).
async fn supervise(
    deps: Arc<EngineDeps>,
    session: SessionId,
    shutdown: CancellationToken,
    retry: Arc<RetryRecord>,
    completed: tokio::sync::mpsc::UnboundedSender<(tokio::task::Id, Result<SuperviseExit, String>)>,
) -> Result<SuperviseExit, String> {
    let (archive_tx, mut archive_rx) = tokio::sync::mpsc::unbounded_channel();
    let lost = CancellationToken::new();
    // Keep renewing the original claim during recovery. Releasing it for
    // backoff would let a second replica deliver the still-open turn.
    let work = async {
        let result = match Guard::load(&deps, &session, retry.clone(), archive_tx.clone()).await {
            Ok(mut guard) => {
                guard.lost = lost.clone();
                Box::pin(guard.run(&shutdown)).await
            }
            Err(err) => Err(err),
        };
        match result {
            Ok(exit) => Ok(exit),
            Err(SupError::Other(msg)) => Err(msg),
            Err(SupError::Data(original)) => {
                let mut attempt = retry.delay_streak();
                loop {
                    let delay = match Box::pin(try_commit_data_error_close(
                        &deps, &session, &original,
                    ))
                    .await
                    {
                        Ok(Some((ended, calls))) => {
                            crate::completion::settle_admitted_calls(&deps, &calls).await;
                            return Ok(SuperviseExit::Closed { ended });
                        }
                        Ok(None) => return Ok(SuperviseExit::Clean),
                        Err(SupError::Data(err)) => {
                            tracing::error!(%session, sqlstate = err.sqlstate(), "database rejected session close, retrying only the close in 60 seconds");
                            RETRY_BACKOFF_CAP
                        }
                        Err(SupError::Other(_)) => {
                            attempt = attempt.saturating_add(1);
                            warn!(%session, attempt, "temporary failure closing session, retrying only the close");
                            retry_backoff(deps.cfg.poll_interval, attempt)
                        }
                    };
                    tokio::select! {
                        _ = lost.cancelled() => return Ok(SuperviseExit::Clean),
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
            }
        }
    };
    // One worker per supervisor serializes archives without blocking turns.
    // Keeping it in this future makes cancellation drop any in-flight PUT.
    let archives = async {
        while let Some(archive) = archive_rx.recv().await {
            archive.write(&deps).await;
        }
    };
    tokio::pin!(archives);
    let outcome = tokio::select! {
        biased;
        outcome = Box::pin(work) => outcome,
        never = hold_lease(&deps, &session, &lost) => match never {},
        () = &mut archives => unreachable!("sender still held"),
    };
    drop(archive_tx);
    // Archive draining is tracked, but no longer owns the session's claim.
    // Keep the join result too, covering a join racing this notification.
    let _ = completed.send((tokio::task::id(), outcome.clone()));
    if tokio::time::timeout(ARCHIVE_DRAIN_GRACE, archives)
        .await
        .is_err()
    {
        warn!(%session, "session archive drain grace expired; dropping remaining writes");
    }
    outcome
}

/// Renews `session`'s lease every `lease_renew` while its supervisor runs.
///
/// A renewal that finds the lease gone cancels `lost`, which the supervisor
/// checks between steps and while a turn streams; it then stops without
/// touching the turn, which the new holder settles. A failed renewal is
/// retried on the next tick; the TTL is three renewals long.
async fn hold_lease(
    deps: &EngineDeps,
    session: &SessionId,
    lost: &CancellationToken,
) -> std::convert::Infallible {
    let mut tick = tokio::time::interval(deps.cfg.lease_renew);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The claim that started this supervisor set a fresh lease.
    tick.tick().await;
    loop {
        tick.tick().await;
        let expires = Utc::now() + chrono_duration(deps.cfg.lease_ttl);
        let renewed = match deps.store.engine_tx().await {
            Ok(mut tx) => {
                match sessions::renew_lease(&mut tx, session, &deps.cfg.replica_id, expires).await {
                    Ok(held) => tx.commit().await.map(|()| held).map_err(SupError::from),
                    Err(err) => Err(SupError::from(err)),
                }
            }
            Err(err) => Err(SupError::from(err)),
        };
        match renewed {
            Ok(true) => {}
            Ok(false) => {
                lost.cancel();
                return std::future::pending().await;
            }
            Err(err) => warn!(%session, error = %err, "renewing the session lease failed"),
        }
    }
}

/// Cancel only requests a stop. A terminal replay confirms that the agent
/// has stopped, including agents that finished before cancellation arrived.
async fn agent_stopped(client: &A2aClient, id: &str) -> bool {
    use daimyo_a2a::{A2aError, CODE_TASK_NOT_CANCELABLE, CODE_TASK_NOT_FOUND};
    if matches!(
        client.cancel(id).await,
        Err(A2aError::Rpc {
            code: CODE_TASK_NOT_FOUND | CODE_TASK_NOT_CANCELABLE,
            ..
        })
    ) {
        return true;
    }
    let replay = async {
        let mut stream = match client.resubscribe(id).await {
            Ok(stream) => stream,
            Err(A2aError::Rpc {
                code: CODE_TASK_NOT_FOUND,
                ..
            }) => return true,
            Err(_) => return false,
        };
        while let Some(Ok(item)) = stream.next().await {
            if matches!(item, StreamItem::Terminal(_)) {
                return true;
            }
        }
        false
    };
    tokio::time::timeout(CANCEL_POLL, replay)
        .await
        .unwrap_or(false)
}

/// The leased view of one session.
struct Guard {
    deps: Arc<EngineDeps>,
    row: sessions::SessionRow,
    compiled: CompiledRevision,
    /// Revision loaded into `compiled` and used by the live pod.
    pod_revision: String,
    /// Revision whose grants are currently installed on the live pod.
    grants_revision: String,
    /// Last candidate revision inspected for grant changes (avoids re-parsing
    /// unchanged image/prompt-only revisions on every heartbeat).
    grants_checked_revision: String,
    /// Canonical SHA-256 digest of `grants_revision`'s grants.
    grants_digest: String,
    /// The next turn resumes a workspace this supervisor just restored.
    resumed: bool,
    /// The engine loop's record of this session's failure streaks.
    retry: Arc<RetryRecord>,
    /// Cancelled once a lease renewal finds another replica holds the session.
    lost: CancellationToken,
    /// The mint id of the grant set the pod holds, once this supervisor
    /// minted it; every other set of the session is superseded.
    grants_set: Option<String>,
    /// When the sets the pod's current one replaced are revoked: the backend
    /// has delivered the renewed set to the running sidecar by then, and the
    /// handoff only lets requests already in flight finish on the old key.
    revoke_superseded_at: Option<Instant>,
    /// No renewal is tried before this, after one failed.
    renew_after: Option<Instant>,
    /// The idle loop asks the backend whether the pod is still there no more
    /// often than the lease heartbeat (§11a.2). A turn in flight does not
    /// use this: it already confirms a vanished pod on its own path.
    pod_watch_after: Option<Instant>,
    /// Policies are polled on the lease heartbeat, also while a turn streams.
    policy_refresh_after: Option<Instant>,
    /// The legacy (`key`/`prefix`) `files` most recently fetched successfully by
    /// the live pod. Cleared on pod adoption so a retry after a pre-deploy live
    /// delivery failure never skips delivery.
    inputs_loaded: Option<Value>,
    /// Serialized `fileSet` entries currently mounted read-only on the live pod.
    mounted_file_set_inputs: Vec<Value>,
    /// Destination slot paths currently mounted read-only on the live pod.
    mounted_file_set_slots: Vec<String>,
    /// Effective assignment of `mounted_file_set_slots` (explicit turn assignment
    /// or common `<assignment>` path prefix of mounted slots).
    mounted_assignment: Option<String>,
    /// Whether `mounted_assignment` came from an explicit `assignment` UUID on a turn.
    mounted_assignment_explicit: bool,
    /// Turns a dead supervisor left in flight on the pod this supervisor
    /// found, oldest first: they finish here before any queued turn (§8.5).
    adopt: Vec<tasks::TaskRow>,
    /// Replayed agent events a reattach skips, those already stored (§8.5).
    replay_skip: u64,
    /// Why the pod's run was lost, from the report or the confirmation until
    /// the turns it left are settled.
    interruption: Option<Interruption>,
    /// Persisted resume intent awaiting a replacement pod.
    resume_turn: Option<tasks::TaskRow>,
    resume: Option<TaskResume>,
    /// The cold resume whose first turn is in flight (§15.4).
    cold_resume: Option<ColdResume>,
    /// An old pod detached by a cold commit whose cleanup was interrupted.
    retiring_pod: Option<Value>,
    /// Root session ID resolved across `forked_from` / `parent_session` for
    /// prompt-cache affinity; `None` for original root sessions.
    cache_affinity: Option<String>,
    /// Task ID of the turn currently executing on the pod, so mid-turn grant
    /// renewals preserve the turn's effective grant restrictions (INV-CAPS-4).
    active_turn: Option<TaskId>,
    /// True while the live pod holds a turn-scoped grant set narrower than the
    /// session's grant set.
    turn_scoped_grants: bool,
    /// Set when [`Self::ensure_pod_inner`] defers on Molecule pool capacity.
    capacity_wait: Option<Duration>,
    /// Consecutive unstarted deliveries refused with `CODE_RUNNER_DRAINING`.
    draining_handoffs: u32,
    /// Earliest retry after a failed snapshot prevented releasing an idle
    /// waiting Molecule runner slot.
    slot_release_retry_after: Option<Instant>,
    // From selection through delivery, including before Started commits.
    selected: Option<TaskId>,
    agent_work: Option<(url::Url, String)>,
    delivery_url: Option<url::Url>,
    archive_tx: tokio::sync::mpsc::UnboundedSender<crate::completion::TerminalArchive>,
}

impl Guard {
    /// Loads the session and checks the lease is still this replica's.
    async fn load(
        deps: &Arc<EngineDeps>,
        session: &SessionId,
        retry: Arc<RetryRecord>,
        archive_tx: tokio::sync::mpsc::UnboundedSender<crate::completion::TerminalArchive>,
    ) -> Result<Self, SupError> {
        let mut tx = deps.store.engine_tx().await?;
        let row = sessions::get(&mut tx, session)
            .await?
            .ok_or_else(|| SupError::Other(format!("session {session} not found")))?;
        if row.lease_owner.as_deref() != Some(deps.cfg.replica_id.as_str()) {
            return Err(SupError::Other(format!(
                "session {session} is leased to another replica"
            )));
        }
        let retiring_pod = sessions::retiring_pod(&mut tx, session).await?;
        let (pod_revision, refreshed_revision, refreshed_digest): (
            Option<String>,
            Option<String>,
            Option<String>,
        ) = sqlx::query_as(
            "SELECT pod_revision, grants_revision, effective_grant_digest \
             FROM sessions WHERE id = $1",
        )
        .bind(session.as_str())
        .fetch_one(&mut *tx)
        .await?;
        let mut pod_row = row.clone();
        // Resume intent clears the handle before relaunch. A hot session
        // must still recover the old bundle if that launch is retried.
        if (row.pod_handle.is_some() || row.state == SessionState::Hot)
            && let Some(revision) = &pod_revision
        {
            pod_row.revision = revision.clone();
        }
        let compiled = load_compiled(&mut tx, &pod_row).await?;
        let cache_affinity = resolve_cache_affinity(
            &mut *tx,
            &row.id,
            row.forked_from.as_deref(),
            row.parent_session.as_deref(),
        )
        .await;
        drop(tx);
        let pod_rev = if pod_row.pod_handle.is_some() && pod_revision.is_none() {
            String::new()
        } else {
            pod_row.revision
        };
        // A live refresh outlives the supervisor that made it. A restored
        // revision is checked once more: a server without this record may
        // have refreshed the pod again since.
        let (grants_revision, grants_checked_revision, grants_digest) =
            match (refreshed_revision, refreshed_digest) {
                (Some(revision), Some(digest)) => (revision, String::new(), digest),
                _ => (
                    pod_rev.clone(),
                    pod_rev.clone(),
                    daimyo_types::grant_scope::effective_grant_digest(&compiled.grants),
                ),
            };
        Ok(Self {
            deps: deps.clone(),
            row,
            compiled,
            // Unknown legacy pod revisions must cycle at the next fresh turn.
            grants_checked_revision,
            grants_revision,
            grants_digest,
            pod_revision: pod_rev,
            resumed: false,
            retry,
            lost: CancellationToken::new(),
            grants_set: None,
            revoke_superseded_at: None,
            renew_after: None,
            pod_watch_after: None,
            policy_refresh_after: None,
            inputs_loaded: None,
            mounted_file_set_inputs: Vec::new(),
            mounted_file_set_slots: Vec::new(),
            mounted_assignment: None,
            mounted_assignment_explicit: false,
            adopt: Vec::new(),
            replay_skip: 0,
            interruption: None,
            resume_turn: None,
            resume: None,
            cold_resume: None,
            retiring_pod,
            cache_affinity,
            active_turn: None,
            turn_scoped_grants: false,
            capacity_wait: None,
            draining_handoffs: 0,
            slot_release_retry_after: None,
            selected: None,
            agent_work: None,
            delivery_url: None,
            archive_tx,
        })
    }

    /// Drives the session: launch, drain turns, go cold or close.
    async fn run(&mut self, shutdown: &CancellationToken) -> Result<SuperviseExit, SupError> {
        loop {
            self.selected = None;
            self.agent_work = None;
            self.delivery_url = None;
            let error = match Box::pin(self.run_session(shutdown)).await {
                Err(SupError::Data(err)) => err,
                other => return other,
            };
            let Some(task) = self.selected.take() else {
                return Err(error.into());
            };
            tracing::error!(session = %self.row.id, %task, sqlstate = error.sqlstate(), "database rejected turn data");
            let mut attempt = self.retry.delay_streak();
            let stopping = Instant::now();
            loop {
                self.check_lease()?;
                // A close ends the turn itself and keeps the lease, so only
                // the row says there is nothing left to record.
                if self.closed_elsewhere().await {
                    self.release_lease().await;
                    return Ok(SuperviseExit::Clean);
                }
                if let Some((url, id)) = &self.agent_work {
                    let client = A2aClient::new(self.deps.a2a_http.clone(), url.clone());
                    if agent_stopped(&client, id).await {
                        self.agent_work = None;
                    } else if self.agent_pod_gone().await {
                        // No agent is left to stop. The next run calls
                        // `ensure_pod`, which takes the lost-pod path.
                        self.agent_work = None;
                    } else if stopping.elapsed() >= self.deps.cfg.cancel_grace {
                        warn!(%task, "the agent did not stop in time; removing its pod");
                        self.remove_agent_pod().await;
                    } else {
                        warn!(%task, "could not confirm agent cancellation");
                    }
                }
                if self.agent_work.is_none() {
                    match Box::pin(self.fail_turn_id_data_error(&task, &error)).await {
                        Ok(true) => break,
                        // A close can commit after the check above.
                        Ok(false) => {
                            self.closed_elsewhere().await;
                            self.release_lease().await;
                            return Ok(SuperviseExit::Clean);
                        }
                        Err(SupError::Data(err)) => return Err(err.into()),
                        Err(SupError::Other(_)) => {
                            warn!(%task, "retrying only the failed turn record")
                        }
                    }
                }
                attempt = attempt.saturating_add(1);
                tokio::select! {
                    _ = self.lost.cancelled() => return Ok(SuperviseExit::Clean),
                    _ = tokio::time::sleep(retry_backoff(self.deps.cfg.poll_interval, attempt)) => {}
                }
            }
            self.adopt.retain(|t| t.id != task.as_str());
            self.cold_resume = None;
            self.draining_handoffs = 0;
            self.reload().await?;
        }
    }

    /// Whether the session was closed while a failed turn waited for its
    /// agent to stop. Releases what the close left behind (§8.5). A read
    /// error answers `false`: the wait reads again after its backoff.
    async fn closed_elsewhere(&self) -> bool {
        let Ok(session) = self.session() else {
            return false;
        };
        let row = async {
            let mut conn = self.deps.store.engine_conn().await?;
            sessions::get(&mut conn, &session).await
        }
        .await;
        match row {
            Ok(Some(row)) if row.state == SessionState::Closed => {
                release_closed_resources(&self.deps, &session).await;
                true
            }
            Ok(_) => false,
            Err(err) => {
                warn!(%session, error = %SupError::from(err), "reading the session before stopping its agent failed");
                false
            }
        }
    }

    /// Whether `locate` confirms that the session pod no longer exists, so its
    /// agent cannot be running. A locate error is not proof (§8.5).
    async fn agent_pod_gone(&self) -> bool {
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return false;
        };
        match self.deps.backend.locate(&handle).await {
            Ok(found) => found.is_none(),
            Err(err) => {
                warn!(
                    session = %self.row.id,
                    error = %err,
                    "locating the session pod of a failed turn failed"
                );
                false
            }
        }
    }

    /// Removes the pod of an agent that ignored its cancel. The wait only
    /// ends once `locate` confirms the pod is gone.
    async fn remove_agent_pod(&self) {
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return;
        };
        if let Err(err) = self.deps.backend.finish(&handle).await {
            warn!(session = %self.row.id, error = %err, "removing the pod of a failed turn failed");
        }
    }

    async fn run_session(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseExit, SupError> {
        if let Some(handle) = self.retiring_pod.take() {
            let cleaned = tear_down_pod(
                &self.deps,
                &self.session().map_err(SupError::Other)?,
                Some(handle),
            )
            .await;
            let outcome = if cleaned {
                self.clear_retiring_pod().await
            } else {
                Err(SupError::Other(
                    "retiring session pod cleanup failed".to_owned(),
                ))
            };
            // Retain ownership on a recovery error so the engine's
            // owner-guarded defer can apply its normal retry backoff.
            outcome?;
            self.reload().await?;
        }
        if self.row.state != SessionState::Hot {
            self.release_lease().await;
            return Ok(SuperviseExit::Clean);
        }
        if self.expired().await? {
            self.close_expired().await?;
            return Ok(SuperviseExit::Clean);
        }
        self.recover_steers().await?;
        match self.place_before_pod(shutdown).await? {
            PlaceOutcome::Ready => {}
            PlaceOutcome::Done => return Ok(SuperviseExit::Clean),
            PlaceOutcome::CapacityWait(backoff) => {
                return Ok(SuperviseExit::CapacityWait(backoff));
            }
        }
        let mut url = match Box::pin(self.ensure_pod()).await? {
            EnsurePod::Ready(url) => url,
            EnsurePod::Done => return Ok(SuperviseExit::Clean),
            EnsurePod::CapacityWait(backoff) => {
                return Ok(SuperviseExit::CapacityWait(backoff));
            }
        };
        // Subscribe before the first reload/pending-turn scan.
        let mut wake = LogWake::work(&self.deps.store, "sessions");
        loop {
            if shutdown.is_cancelled() {
                self.release_lease().await;
                return Ok(SuperviseExit::Clean);
            }
            self.check_lease().map_err(SupError::Other)?;
            self.selected = None;
            self.agent_work = None;
            self.delivery_url = None;
            wake.drain();
            self.reload().await?;
            if self.row.state == SessionState::Closed {
                // The closing call releases the pod as well; whichever side
                // takes it saves and tears down, the other leaves it alone.
                // Trying here covers a closing replica that died first.
                release_closed_resources(&self.deps, &self.session().map_err(SupError::Other)?)
                    .await;
                return Ok(SuperviseExit::Clean);
            }
            if self.expired().await? {
                self.close_expired().await?;
                return Ok(SuperviseExit::Clean);
            }
            if self.active_turn.is_none()
                && let Some(adopted) = self.adopt.first()
            {
                self.active_turn = adopted.task_id().ok();
            }
            self.maintain_grants().await?;
            let session = self.session().map_err(SupError::Other)?;
            self.recover_steers().await?;
            // A turn the dead supervisor left in flight runs before any queued
            // turn, so the next one never races it (§8.5).
            let next = if self.adopt.is_empty() {
                let mut tx = self.deps.store.engine_tx().await?;
                let enabled = self.deliveries_enabled();
                let turn =
                    crate::session::jobs::select_next_sup(&self.deps, &mut tx, &session, enabled)
                        .await?;
                tx.commit().await?;
                turn.map(|turn| (turn, Delivery::Fresh))
            } else {
                Some((self.adopt.remove(0), Delivery::Adopt))
            };
            match next {
                Some((mut turn, delivery)) => {
                    self.selected = Some(turn.task_id()?);
                    self.delivery_url = Some(url.clone());
                    self.agent_work = turn.a2a_task_id.clone().map(|id| (url.clone(), id));
                    if delivery == Delivery::Fresh {
                        let mut place = LogWake::task(&self.deps.store, &turn.id);
                        if self.cancel_pending_if_requested(&mut turn).await? {
                            continue;
                        }
                        match self.stand(&turn).await? {
                            Standing::Go => {
                                if self.timeout_pending_if_expired(&mut turn, false).await? {
                                    continue;
                                }
                            }
                            // Its deadline moved: read it again.
                            Standing::Begun { .. } => continue,
                            Standing::Wait => {
                                if self.timeout_pending_if_expired(&mut turn, true).await? {
                                    continue;
                                }
                                if self.release_slot_while_waiting(&turn).await? {
                                    match self.place_before_pod(shutdown).await? {
                                        PlaceOutcome::Ready => {}
                                        PlaceOutcome::Done => return Ok(SuperviseExit::Clean),
                                        PlaceOutcome::CapacityWait(backoff) => {
                                            return Ok(SuperviseExit::CapacityWait(backoff));
                                        }
                                    }
                                    url = match Box::pin(self.ensure_pod()).await? {
                                        EnsurePod::Ready(url) => url,
                                        EnsurePod::Done => return Ok(SuperviseExit::Clean),
                                        EnsurePod::CapacityWait(backoff) => {
                                            return Ok(SuperviseExit::CapacityWait(backoff));
                                        }
                                    };
                                    continue;
                                }
                                self.pause(&mut place, shutdown).await;
                                continue;
                            }
                        }
                    }
                    if delivery == Delivery::Fresh && self.row.revision != self.pod_revision {
                        if crate::session::jobs::opted_in(&self.compiled.config_contents)
                            && self.jobs_pin().await?
                        {
                            return Err(SupError::Other(
                                crate::session::jobs::rotation_conflict(&session)
                                    .detail
                                    .unwrap_or_else(|| {
                                        "session has live background jobs".to_owned()
                                    }),
                            ));
                        }
                        if !self.cycle_revision().await? {
                            continue;
                        }
                        url = match Box::pin(self.ensure_pod()).await? {
                            EnsurePod::Ready(url) => url,
                            EnsurePod::Done => return Ok(SuperviseExit::Clean),
                            EnsurePod::CapacityWait(backoff) => {
                                return Ok(SuperviseExit::CapacityWait(backoff));
                            }
                        };
                    }
                    if delivery == Delivery::Fresh {
                        let turn_assignment = self.turn_assignment(&turn).await?;
                        if self.inputs_stale(&turn, turn_assignment.as_deref()) {
                            match self
                                .load_live_inputs(&turn, turn_assignment, shutdown)
                                .await?
                            {
                                LiveInputs::Loaded => {}
                                LiveInputs::Failed => {
                                    self.cold_resume = None;
                                    continue;
                                }
                                LiveInputs::Restart => {
                                    if shutdown.is_cancelled()
                                        || !self.input_turn_pending(&turn).await?
                                    {
                                        continue;
                                    }
                                    if self.row.pod_handle.is_some() {
                                        self.snapshot().await?;
                                        if shutdown.is_cancelled()
                                            || !self.input_turn_pending(&turn).await?
                                        {
                                            continue;
                                        }
                                        self.tear_down().await;
                                    }
                                    self.row.pod_handle = None;
                                    self.clear_loaded_inputs();
                                    url = match Box::pin(self.ensure_pod()).await? {
                                        EnsurePod::Ready(url) => url,
                                        EnsurePod::Done => return Ok(SuperviseExit::Clean),
                                        EnsurePod::CapacityWait(backoff) => {
                                            return Ok(SuperviseExit::CapacityWait(backoff));
                                        }
                                    };
                                }
                            }
                        }
                    }
                    if crate::session::jobs::opted_in(&self.compiled.config_contents) {
                        crate::session::jobs::reconcile(&self.deps, &session, &url).await?;
                        crate::session::jobs::flush_stops(&self.deps, &session, &url).await?;
                    }
                    self.delivery_url = Some(url.clone());
                    let turn_result =
                        Box::pin(self.drive_turn(&url, turn.clone(), delivery, shutdown)).await;
                    self.active_turn = None;
                    match turn_result {
                        // The runner cut the turn's run and said why: the pod is
                        // lost, whatever the runner still answers.
                        Ok(()) if self.interruption.is_some() => {
                            self.cold_resume = None;
                            self.adopt.clear();
                            let resuming = self.note_pod_gone().await?;
                            if !resuming && self.go_cold_unless_queued(None).await? {
                                return Ok(SuperviseExit::Clean);
                            }
                            url = match self.ensure_pod().await? {
                                EnsurePod::Ready(url) => url,
                                EnsurePod::Done => return Ok(SuperviseExit::Clean),
                                EnsurePod::CapacityWait(backoff) => {
                                    return Ok(SuperviseExit::CapacityWait(backoff));
                                }
                            };
                        }
                        Ok(()) => {
                            // The cold-resume span's first turn is over (§15.4): if
                            // no agent event ended it — a canceled turn, a lost pod —
                            // the resume records nothing, and a later turn of the hot
                            // session never does. A delivery that found the pod gone
                            // leaves the stamp: the relaunched turn is still that resume.
                            self.cold_resume = None;
                            self.draining_handoffs = 0;
                        }
                        Err(DriveTurnError::Draining(message)) => {
                            url = match self
                                .handle_draining_runner(&turn, &message, shutdown)
                                .await?
                            {
                                EnsurePod::Ready(url) => url,
                                EnsurePod::Done => return Ok(SuperviseExit::Clean),
                                EnsurePod::CapacityWait(backoff) => {
                                    return Ok(SuperviseExit::CapacityWait(backoff));
                                }
                            };
                        }
                        Err(DriveTurnError::Data(err)) => return Err(err.into()),
                        // The cached URL did not answer. A locate that finds
                        // the pod gone is the vanished-pod path, not a
                        // supervision failure. The turn just driven never
                        // reached an agent, so it is queued again before the
                        // cold decision and delivered on the relaunch
                        // (§11a.2, §8.5).
                        Err(DriveTurnError::Other(err)) if self.delivery_pod_gone(&err).await? => {
                            warn!(
                                session = %self.row.id,
                                error = %err,
                                "the session pod did not answer; locating it again"
                            );
                            self.requeue_undelivered(std::slice::from_ref(&turn))
                                .await?;
                            // A turn the dead pod accepted either resumes on
                            // the replacement pod (§8.7) or has just ended
                            // `lost`. Only the latter leaves nothing to run:
                            // going cold under a staged resume would strand it
                            // `running` with no pod to redeliver it.
                            let resuming = self.note_pod_gone().await?;
                            if !resuming && self.go_cold_unless_queued(None).await? {
                                return Ok(SuperviseExit::Clean);
                            }
                            url = match Box::pin(self.ensure_pod()).await? {
                                EnsurePod::Ready(url) => url,
                                EnsurePod::Done => return Ok(SuperviseExit::Clean),
                                EnsurePod::CapacityWait(backoff) => {
                                    return Ok(SuperviseExit::CapacityWait(backoff));
                                }
                            };
                        }
                        Err(DriveTurnError::Other(err)) => return Err(SupError::Other(err)),
                    }
                }
                None if self.evict_requested() && !self.jobs_pin().await? => {
                    match self.go_cold().await? {
                        IdleExit::Cold => return Ok(SuperviseExit::Clean),
                        IdleExit::Pod => {}
                    }
                }
                None if self.idle() && !self.jobs_pin().await? => match self.go_cold().await? {
                    IdleExit::Cold => return Ok(SuperviseExit::Clean),
                    IdleExit::Pod => {}
                },
                None if self.pod_vanished().await? => {
                    // The pod is already gone: the same lost-pod path a turn
                    // takes (D-K2-4), not a snapshot of a pod that is not there.
                    // A staged durable resume needs a replacement pod (§8.7);
                    // otherwise a turn queued since the check keeps the session
                    // hot and relaunches, and with nothing queued the session
                    // goes cold and the next message cold-resumes from the
                    // journal.
                    // `note_pod_gone` cleared the handle, so `url` names the
                    // dead pod: anything but going cold relaunches before the
                    // next turn is driven. Driving a turn at the stale URL
                    // leaves it `starting` with no handle to locate, and the
                    // next holder neither redelivers nor adopts it.
                    let resuming = self.note_pod_gone().await?;
                    if !resuming && self.go_cold_unless_queued(None).await? {
                        return Ok(SuperviseExit::Clean);
                    }
                    url = match Box::pin(self.ensure_pod()).await? {
                        EnsurePod::Ready(url) => url,
                        EnsurePod::Done => return Ok(SuperviseExit::Clean),
                        EnsurePod::CapacityWait(backoff) => {
                            return Ok(SuperviseExit::CapacityWait(backoff));
                        }
                    };
                }
                None => {
                    let now = Utc::now();
                    let mut deadline = self.row.expires_at;
                    if self.row.idle_ttl_s > 0 {
                        deadline = deadline.min(
                            self.row.last_activity_at
                                + chrono::Duration::seconds(self.row.idle_ttl_s),
                        );
                    }
                    if let Some(expires) = self.row.grants_expires_at {
                        let renewal = expires - chrono_duration(GRANT_RENEW_LEAD);
                        if expires < self.row.expires_at && renewal > now {
                            deadline = deadline.min(renewal);
                        }
                    }
                    let mut wait = self
                        .deps
                        .cfg
                        .poll_interval
                        .min((deadline - now).to_std().unwrap_or(Duration::ZERO));
                    if wait.is_zero() && self.jobs_pin().await? {
                        // The idle deadline already passed but live jobs pin
                        // the session hot: poll on the interval instead of
                        // spinning on a zero-length sleep.
                        wait = self.deps.cfg.poll_interval;
                    }
                    let clock = Instant::now();
                    for maintenance in [
                        self.renew_after,
                        self.revoke_superseded_at,
                        self.pod_watch_after,
                        self.policy_refresh_after,
                    ]
                    .into_iter()
                    .flatten()
                    .filter(|at| *at > clock)
                    {
                        wait = wait.min(maintenance.saturating_duration_since(clock));
                    }
                    tokio::select! {
                        _ = shutdown.cancelled() => {}
                        _ = self.lost.cancelled() => {}
                        _ = wake.changed() => {}
                        _ = tokio::time::sleep(wait) => {}
                    }
                }
            }
        }
    }

    /// Whether the session's lifetime is over. A turn that waits for a place
    /// has it still to be moved.
    async fn expired(&self) -> Result<bool, SupError> {
        if self.row.expires_at > Utc::now() {
            return Ok(false);
        }
        let mut tx = self.deps.store.engine_tx().await?;
        let waits = lease_groups::session_waits(&mut tx, &self.row.id).await?;
        Ok(!waits)
    }

    /// Settles a pending turn immediately as `canceled` when cancellation was
    /// already requested (for example, withdrawn on machine state exit), so it
    /// neither waits for a lease-group place nor launches a pod.
    async fn cancel_pending_if_requested(
        &self,
        turn: &mut tasks::TaskRow,
    ) -> Result<bool, SupError> {
        let task = turn.task_id().map_err(|e| SupError::Other(e.to_string()))?;
        let mut tx = self.deps.store.engine_tx().await?;
        let canceled = tasks::cancel_requested(&mut tx, &task).await?;
        tx.commit().await?;
        if !canceled {
            return Ok(false);
        }
        let events = turn_events(turn).map_err(SupError::Other)?;
        let admitted = self.admit_pending_input_turn(turn, &events).await?;
        Ok(!admitted)
    }

    /// Takes the place of `turn` in the project's lease group, or tells where
    /// it stands (INV-LEASE-11).
    async fn stand(&self, turn: &tasks::TaskRow) -> Result<Standing, SupError> {
        let task: TaskId = turn
            .id
            .parse()
            .map_err(|e| SupError::Other(format!("{e}")))?;
        let mut tx = self.deps.store.engine_tx().await?;
        let standing = lease_groups::stand(&mut tx, &task).await?;
        tx.commit().await?;
        if let Standing::Begun { group, waited } = &standing {
            let metrics = &self.deps.metrics;
            metrics.observe_lease_wait_for_operation(
                &self.row.org_id,
                group,
                turn.operation.as_str(),
                *waited,
            );
        }
        Ok(standing)
    }

    /// A grant or cancellation wakes this turn. Subscribe before checking both
    /// so an unrelated session never sends the whole queue back to Postgres.
    async fn pause(&self, wake: &mut LogWake, shutdown: &CancellationToken) {
        tokio::select! {
            _ = shutdown.cancelled() => {}
            _ = self.lost.cancelled() => {}
            _ = wake.changed() => {}
            _ = tokio::time::sleep(self.deps.cfg.poll_interval) => {}
        }
    }

    async fn clear_capacity_wait_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        session: &SessionId,
    ) -> Result<(), SupError> {
        sqlx::query(
            "UPDATE sessions
             SET capacity_wait_until = NULL,
                 capacity_wait_since = NULL,
                 capacity_attempts = 0
             WHERE id = $1
               AND (capacity_wait_until IS NOT NULL
                    OR capacity_wait_since IS NOT NULL
                    OR capacity_attempts <> 0)",
        )
        .bind(session.as_str())
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Honors a persisted Molecule capacity backoff across replica handoffs.
    ///
    /// Returns `Some(remaining)` while `capacity_wait_until` is still in the
    /// future. Once elapsed, clears `capacity_wait_until` (preserving
    /// `capacity_wait_since` and `capacity_attempts` until a start succeeds)
    /// and wakes the lease-group filler so released turns can re-enter line.
    async fn check_capacity_wait(&self) -> Result<Option<Duration>, SupError> {
        if self.row.runtime != "molecule" {
            return Ok(None);
        }
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        let row: Option<(Option<DateTime<Utc>>, DateTime<Utc>)> =
            sqlx::query_as("SELECT capacity_wait_until, now() FROM sessions WHERE id = $1")
                .bind(session.as_str())
                .fetch_optional(&mut *tx)
                .await?;
        let Some((Some(until), db_now)) = row else {
            return Ok(None);
        };
        if until > db_now {
            let remaining = (until - db_now)
                .to_std()
                .unwrap_or(Duration::from_millis(50))
                .max(Duration::from_millis(10));
            return Ok(Some(remaining));
        }
        sqlx::query("UPDATE sessions SET capacity_wait_until = NULL WHERE id = $1")
            .bind(session.as_str())
            .execute(&mut *tx)
            .await?;
        daimyo_store::log_wake::notify_work(&mut tx, lease_groups::WAKE_TOPIC).await?;
        tx.commit().await?;
        Ok(None)
    }

    async fn has_capacity_wait_since(&self) -> Result<bool, SupError> {
        if self.row.runtime != "molecule" {
            return Ok(false);
        }
        let mut tx = self.deps.store.engine_tx().await?;
        let waiting: Option<bool> = sqlx::query_scalar(
            "SELECT capacity_wait_since IS NOT NULL FROM sessions WHERE id = $1",
        )
        .bind(&self.row.id)
        .fetch_optional(&mut *tx)
        .await?;
        Ok(waiting == Some(true))
    }

    /// Persists a bounded Molecule capacity wait, releases any unusable held
    /// turn lease back to `'waiting'` without losing rank or seniority, and
    /// leaves pending turns queued past [`START_ATTEMPTS`].
    async fn defer_molecule_capacity(&mut self, error: &str) -> Result<Option<Duration>, SupError> {
        self.tear_down().await;
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        let row: Option<(i32, Option<DateTime<Utc>>, DateTime<Utc>)> = sqlx::query_as(
            "SELECT capacity_attempts, capacity_wait_since, now()
             FROM sessions WHERE id = $1 FOR UPDATE",
        )
        .bind(session.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let Some((attempts, since, db_now)) = row else {
            return Ok(None);
        };
        let since = since.unwrap_or(db_now);
        let elapsed = (db_now - since).num_seconds().max(0);
        if elapsed >= lease_groups::MIN_NO_PLACE_SECS {
            drop(tx);
            let message = format!(
                "waiting for a compatible molecule runner timed out after {elapsed}s: {error}"
            );
            self.fail_start_with_reason(&message, Some(FailureReason::NoPlace))
                .await?;
            return Ok(None);
        }
        let next_attempt = attempts.saturating_add(1);
        let backoff = retry_backoff(self.deps.cfg.poll_interval, next_attempt.max(1) as u32);
        let retry_at = db_now + chrono_duration(backoff);
        sqlx::query(
            "UPDATE sessions
             SET capacity_wait_until = $2,
                 capacity_wait_since = COALESCE(capacity_wait_since, $3),
                 capacity_attempts = $4,
                 updated_at = $3
             WHERE id = $1",
        )
        .bind(session.as_str())
        .bind(retry_at)
        .bind(db_now)
        .bind(next_attempt)
        .execute(&mut *tx)
        .await?;
        let released =
            lease_groups::release_unusable_turn_places(&mut tx, session.as_str()).await?;
        tx.commit().await?;
        warn!(
            %session,
            attempt = next_attempt,
            released_places = released,
            ?backoff,
            %error,
            "molecule runner pool saturated; waiting with durable backoff"
        );
        Ok(Some(backoff))
    }

    /// Settles a pending turn as `timed_out` when its hard bound or started
    /// post-grant deadline has already passed before launch/delivery.
    async fn timeout_pending_if_expired(
        &self,
        turn: &mut tasks::TaskRow,
        waiting_for_place: bool,
    ) -> Result<bool, SupError> {
        let task = turn
            .task_id()
            .map_err(|e| SupError::Other(format!("{e}")))?;
        let mut tx = self.deps.store.engine_tx().await?;
        let session = self.session().map_err(SupError::Other)?;
        sessions::lock_state(&mut tx, &session).await?;
        let Some(current) = tasks::get_for_update(&mut tx, &task).await? else {
            return Ok(false);
        };
        if current.state != TaskState::Pending {
            return Ok(false);
        }
        if tasks::cancel_requested(&mut tx, &task).await? {
            // Let explicit cancellation win over deadline settlement.
            return Ok(false);
        }
        let expired = if waiting_for_place {
            lease_groups::parent_deadline_passed(&mut tx, &task).await?
        } else {
            lease_groups::session_turn_expired_before_start(&mut tx, &task).await?
        };
        let Some(effective_deadline) = expired else {
            return Ok(false);
        };
        let events = turn_events(&current).map_err(SupError::Other)?;
        self.timeout_locked_pending_turn(
            tx,
            turn,
            &task,
            &events,
            effective_deadline,
            "the task's deadline passed before the turn could start",
        )
        .await
    }

    async fn timeout_locked_pending_turn(
        &self,
        mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
        turn: &mut tasks::TaskRow,
        task: &TaskId,
        events: &TaskEvents,
        effective_deadline: DateTime<Utc>,
        message: &str,
    ) -> Result<bool, SupError> {
        sqlx::query(
            "UPDATE tasks
             SET deadline = LEAST(deadline, $2),
                 queue_started = COALESCE(queue_started, false),
                 updated_at = now()
             WHERE id = $1",
        )
        .bind(task.as_str())
        .bind(effective_deadline)
        .execute(&mut *tx)
        .await?;
        let mut state = TaskState::Pending;
        let mut admitted_calls = Vec::new();
        for input in [TaskInput::Admit, TaskInput::Cancel { deadline: true }] {
            self.check_lease().map_err(SupError::Other)?;
            let (to, reason) =
                next_state(state, input).map_err(|e| SupError::Other(e.to_string()))?;
            let mut event = events.state(to, reason);
            if to.is_terminal() {
                event.data["message"] = json!(message);
            }
            let transitioned = match tasks::transition(
                &mut tx,
                task,
                state,
                to,
                reason,
                TaskPatch {
                    ended: to.is_terminal(),
                    failure_reason: reason,
                    failure_message: to.is_terminal().then(|| message.to_owned()),
                    ..TaskPatch::default()
                },
                event,
                &events.state_subject(),
            )
            .await
            {
                Ok(transitioned) => transitioned,
                Err(daimyo_store::StoreError::StaleState) => return Ok(false),
                Err(e) => return Err(e.into()),
            };
            admitted_calls.extend(transitioned.admitted_calls);
            state = to;
        }
        self.check_lease().map_err(SupError::Other)?;
        tx.commit().await?;
        crate::completion::settle_admitted_calls(&self.deps, &admitted_calls).await;
        turn.state = state;
        turn.deadline = turn.deadline.min(effective_deadline);
        self.settle_terminal(task).await;
        Ok(true)
    }

    /// Waits, while the session has no pod, until the turn that would start
    /// one has its place.
    async fn place_before_pod(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<PlaceOutcome, SupError> {
        let mut settled_any = false;
        while self.row.pod_handle.is_none() && self.in_flight_turns().await?.is_empty() {
            self.selected = None;
            if let Some(remaining) = self.check_capacity_wait().await? {
                return Ok(PlaceOutcome::CapacityWait(remaining));
            }
            let session = self.session().map_err(SupError::Other)?;
            let mut tx = self.deps.store.engine_tx().await?;
            let next = sessions::next_pending_turn(&mut tx, &session).await?;
            drop(tx);
            let Some(mut turn) = next else {
                // If all queued turns were canceled or expired while waiting
                // for runner capacity or a lease place, go cold instead of
                // launching an idle pod.
                if (settled_any || self.has_capacity_wait_since().await?)
                    && self.go_cold_unless_queued(None).await?
                {
                    return Ok(PlaceOutcome::Done);
                }
                break;
            };
            self.selected = Some(turn.task_id()?);
            let mut place = LogWake::task(&self.deps.store, &turn.id);
            if self.cancel_pending_if_requested(&mut turn).await? {
                settled_any = true;
                continue;
            }
            match self.stand(&turn).await? {
                Standing::Go => {
                    if self.timeout_pending_if_expired(&mut turn, false).await? {
                        settled_any = true;
                        continue;
                    }
                    break;
                }
                Standing::Begun { .. } => continue,
                Standing::Wait => {
                    if self.timeout_pending_if_expired(&mut turn, true).await? {
                        settled_any = true;
                        continue;
                    }
                }
            }
            self.pause(&mut place, shutdown).await;
            if shutdown.is_cancelled() {
                self.release_lease().await;
                return Ok(PlaceOutcome::Done);
            }
            self.check_lease().map_err(SupError::Other)?;
            self.reload().await?;
            match self.row.state {
                SessionState::Hot => {}
                SessionState::Closed => {
                    release_closed_resources(&self.deps, &session).await;
                    return Ok(PlaceOutcome::Done);
                }
                _ => {
                    self.release_lease().await;
                    return Ok(PlaceOutcome::Done);
                }
            }
        }
        Ok(PlaceOutcome::Ready)
    }

    /// Starts the pod when the session has none, restoring a saved workspace.
    async fn ensure_pod(&mut self) -> Result<EnsurePod, SupError> {
        self.capacity_wait = None;
        match self.ensure_pod_inner().await? {
            Some(url) => Ok(EnsurePod::Ready(url)),
            None => match self.capacity_wait.take() {
                Some(backoff) => Ok(EnsurePod::CapacityWait(backoff)),
                None => Ok(EnsurePod::Done),
            },
        }
    }

    /// Inner body of [`Self::ensure_pod`]: `None` means either the session
    /// ended or [`Self::capacity_wait`] was armed.
    async fn ensure_pod_inner(&mut self) -> Result<Option<url::Url>, SupError> {
        super::rewind::finish_restore_checked(&self.deps, &self.row.id).await?;
        // Capture claim timestamps before any S3 `journal_manifest()` or locate
        // I/O so the cold-resume `claim` metric measures real claim latency.
        let claimed_at = Utc::now();
        let claimed_instant = Instant::now();
        self.resume = None;
        if let Some(handle) = self.row.pod_handle.clone().map(Handle) {
            match self.deps.backend.locate(&handle).await {
                Ok(Some(url)) => {
                    // A pod that outlived the supervisor which drove its turns
                    // still holds them: they finish here instead (§8.5).
                    self.adopt = self.in_flight_turns().await?;
                    self.active_turn = self.adopt.first().and_then(|turn| turn.task_id().ok());
                    self.restore_live_inputs_state().await?;
                    debug!(session = %self.row.id, in_flight = self.adopt.len(), "adopted the live session pod");
                    return Ok(Some(url));
                }
                Ok(None) => {
                    self.interruption = crate::interruption::unreachable(&handle);
                    // Durable turns resume first (§8.7); otherwise apply the
                    // established lost/cold behavior (D-K2-4).
                    for turn in self.in_flight_turns().await? {
                        self.fallback_steers(&turn.id, None).await?;
                    }
                    let resuming = self.prepare_resume().await?;
                    debug!(session = %self.row.id, resuming, "the session pod is gone");
                    let cold = if resuming {
                        false
                    } else {
                        self.lose_inflight().await?
                    };
                    // What is left of a failed pod (the pod object, its
                    // grants Secret) goes before the relaunch reuses the
                    // names; its grants are revoked once the new pod is up.
                    if let Err(err) = self.deps.backend.finish(&handle).await {
                        warn!(session = %self.row.id, error = %err, "cleaning up the gone session pod failed");
                    }
                    self.interruption = None;
                    // Going cold is decided again under the session's lock: a
                    // turn queued since `lose_inflight` keeps the session hot,
                    // and this pod is relaunched for it.
                    if cold && self.go_cold_unless_queued(None).await? {
                        return Ok(None);
                    }
                }
                Err(err) => return Err(SupError::Other(err.to_string())),
            }
        }
        // A missing handle with pending intent is not another pod loss.
        self.recover_resume().await?;
        // Legacy pods have no recorded revision. Their compiled fallback is
        // the pointer revision; never persist the fresh-turn cycle sentinel.
        if self.pod_revision.is_empty() {
            self.pod_revision = self.row.revision.clone();
        }
        // A vanished pod needs no upgrade cycle. Durable in-flight work still
        // resumes on its original revision; an idle replacement starts current.
        if self.resume_turn.is_none() && self.row.revision != self.pod_revision {
            let mut tx = self.deps.store.engine_tx().await?;
            self.compiled = load_compiled(&mut tx, &self.row).await?;
            drop(tx);
            self.pod_revision = self.row.revision.clone();
        }
        // The new pod starts from its own revision's grants: whatever a live
        // refresh put into an earlier pod went with that pod.
        self.sync_grants_to_compiled();
        if let Some(remaining) = self.check_capacity_wait().await? {
            self.capacity_wait = Some(remaining);
            return Ok(None);
        }
        // Where this launch spends its time (§15.4): `prepare` runs from here
        // to the backend call, `total` to the pod being ready.
        let launch_started = Instant::now();
        let pvc_cfg = self.uses_pvc_workspace().cloned();
        let pvc_backed = pvc_cfg.is_some()
            && (self.row.workspace_pvc.is_some() || self.row.workspace_snapshot.is_some());
        let skip_s3_restore = pvc_backed
            || (pvc_cfg.is_some()
                && self.row.workspace_ref.is_none()
                && self.row.forked_from.is_none());
        let fresh_pvc_without_history = pvc_cfg.is_some()
            && self.resume_turn.is_none()
            && self.row.workspace_pvc.is_none()
            && self.row.workspace_snapshot.is_none()
            && self.row.workspace_ref.is_none()
            && self.row.forked_from.is_none();
        let journal_manifest = if fresh_pvc_without_history {
            None
        } else {
            self.journal_manifest().await?
        };
        // On a normal cold resume (no in-flight turn recovery), when a session's
        // journal chain has accumulated increments and a proven covering cold
        // snapshot (`workspace-N.tar.zst`) is strictly smaller than the full
        // chain, restore that single clean snapshot instead of downloading and
        // replaying stale increments. The next workspace write will open a new
        // compacted base generation automatically.
        let mut restore = None;
        let mut journal_restore = None;
        if !skip_s3_restore {
            if self.resume_turn.is_none()
                && let Some(manifest) = journal_manifest.as_ref()
                && let Some(chain) = manifest.restore_chain()
                && !chain.increments.is_empty()
            {
                let chain_bytes = chain.base.bytes.saturating_add(
                    chain
                        .increments
                        .iter()
                        .map(|increment| increment.bytes)
                        .sum::<u64>(),
                );
                let snapshot_bytes = self.row.workspace_bytes.unwrap_or(0);
                if snapshot_bytes > 0
                    && (snapshot_bytes as u64) < chain_bytes
                    && let Some(target) = self.covered_snapshot().await?
                {
                    tracing::info!(
                        session = %self.row.id,
                        chain_bytes,
                        chain_increments = chain.increments.len(),
                        snapshot_bytes,
                        "preferring proven covering cold snapshot over multi-increment journal chain",
                    );
                    restore = Some(target);
                }
            }
            if restore.is_none() {
                journal_restore = match &journal_manifest {
                    Some(manifest) => crate::journal::Restore::select(
                        &self.bucket().await?,
                        &self.journal_prefix(),
                        manifest,
                    ),
                    None => None,
                };
            }
        }
        if let Some(turn) = self.resume_turn.clone() {
            match self
                .resume_context(&turn, journal_manifest.as_ref())
                .await?
            {
                Some(resume) => self.resume = Some(resume),
                // The turn ended lost: nothing resumes it. With no turn
                // queued behind it the session goes cold, as any loss with
                // nothing to run does (D-K2-4).
                None => {
                    self.resume_turn = None;
                    if self.go_cold_unless_queued(None).await? {
                        return Ok(None);
                    }
                }
            }
        }
        // A fork restores its copied journal chain; otherwise the saved
        // workspace snapshot remains the cold path (§11a.2, §8.7).
        if !skip_s3_restore && restore.is_none() && journal_restore.is_none() {
            restore = self.snapshot_target().await?;
        }
        let resumed = restore.is_some() || journal_restore.is_some() || pvc_backed;
        // A cold→hot transition this supervisor is the first to serve
        // starts the cold-resume span (§15.4): the stamp names when the
        // turn or `:warm` woke the session, and the restore names the size
        // bucket. Fresh creates carry no stamp, and a relaunched pod of a
        // session already hot never does — the stamp was cleared by the
        // launch that served the resume — so hot turns never record.
        if self.cold_resume.is_none()
            && let (Some(warmed_at), Some(trigger)) = (self.row.warmed_at, &self.row.warm_trigger)
        {
            let resume = ColdResume {
                warmed_at,
                trigger: trigger.clone(),
                workspace: restored_bucket(
                    journal_restore.as_ref().and(journal_manifest.as_ref()),
                    &self.row,
                ),
                claimed: claimed_instant,
                claim_seconds: (claimed_at - warmed_at)
                    .to_std()
                    .map_or(0.0, |span| span.as_secs_f64()),
                ready: None,
            };
            // `claim` is recorded alongside `launch` once the pod starts (only
            // when no earlier failure delayed this launch), so failed start retries
            // never emit orphaned or backoff-inflated `claim` samples.
            self.cold_resume = Some(resume);
        }
        // Run independent launch preparation I/O in parallel: selecting the
        // next turn's file inputs, minting grants, and resolving memory mounts.
        // Using `tokio::join!` (rather than cancelling mid-flight) ensures any
        // successfully minted credentials are explicitly torn down on error.
        let memory_fut = async {
            let mut tx = self
                .deps
                .store
                .engine_tx()
                .await
                .map_err(|e| (false, SupError::from(e)))?;
            let org = self.org().map_err(|e| (false, e.into()))?;
            let project = self.project().map_err(|e| (false, e.into()))?;
            let session = self.session().map_err(|e| (false, e.into()))?;
            let mounts = crate::memory::workload_mounts(
                &mut tx,
                &org,
                &self.compiled.memory,
                &Workload::Session(session),
            )
            .await
            .map_err(|e| (false, SupError::from(e)))?;
            drop(tx);
            crate::memory::resolve_mounts(&self.deps, &org, &project, &mounts)
                .await
                .map_err(|e| (true, SupError::Other(e.to_string())))
        };
        let (inputs_res, mint_res, memory_res) =
            tokio::join!(self.next_turn_inputs(), self.mint_set(), memory_fut);
        let mut next_inputs = match inputs_res {
            Ok(next) => next,
            Err(NextTurnInputsError::AvailabilityHold { turn, message }) => {
                if mint_res.is_ok() {
                    self.tear_down().await;
                }
                if let Some(turn) = turn
                    && turn.state == TaskState::Pending
                {
                    self.fail_pending_input_turn(
                        &turn,
                        &message,
                        Some(FailureReason::AvailabilityHold),
                    )
                    .await?;
                } else {
                    self.fail_start_with_reason(&message, Some(FailureReason::AvailabilityHold))
                        .await?;
                    return Ok(None);
                }
                self.resume_turn = None;
                if self.go_cold_unless_queued(None).await? {
                    return Ok(None);
                }
                return Err(SupError::Other(
                    "retrying session launch for next queued turn after availability hold"
                        .to_owned(),
                ));
            }
            Err(NextTurnInputsError::Supervision(err)) => return Err(err),
            Err(NextTurnInputsError::Other(err)) => {
                if mint_res.is_ok() {
                    self.tear_down().await;
                }
                return Err(SupError::Other(err));
            }
        };
        let (set, grants_expire) = match mint_res {
            Ok(minted) => minted,
            Err(err @ SupError::Data(_)) => return Err(err),
            // The broker rolled back what it minted; a mint failure is a
            // start failure, retried like one and then failing the turns.
            Err(err) => {
                if self.retry.start_failed() {
                    return Err(SupError::Other(format!(
                        "minting the session's grants failed: {err}"
                    )));
                }
                self.fail_start(&format!("minting the session's grants failed: {err}"))
                    .await?;
                return Ok(None);
            }
        };
        let set = self
            .with_journal_sink(set, &journal_manifest, pvc_cfg.is_some())
            .await?;
        if set.file.journal.is_none()
            && self
                .resume
                .as_ref()
                .is_some_and(|resume| !resume.interrupted.is_empty())
        {
            let error = "session resume replay guard cannot be armed";
            if !self.retry.start_failed() {
                self.fail_start(error).await?;
                return Ok(None);
            }
            self.tear_down().await;
            return Err(SupError::Other(error.to_owned()));
        }
        let mut memory = match memory_res {
            Ok(memory) => memory,
            Err((true, err)) => {
                self.fail_start(&format!("resolving the memory mounts failed: {err}"))
                    .await?;
                return Ok(None);
            }
            Err((false, err)) => {
                self.tear_down().await;
                return Err(err);
            }
        };
        let generation = if self.deliveries_enabled() {
            let session = self.session().map_err(SupError::Other)?;
            let mut tx = self.deps.store.engine_tx().await?;
            sessions::lock_state(&mut tx, &session).await?;
            // The previous process is already gone on this path: ensure_pod
            // only launches when locate returned none or there was no handle.
            let generation =
                crate::session::jobs::assign_launch_generation(&mut tx, &session, true, &self.row)
                    .await?;
            tx.commit().await?;
            Some(generation)
        } else {
            None
        };
        let workspace = if let Some(pvc_cfg) = &pvc_cfg {
            let workload = Workload::Session(self.session().map_err(SupError::Other)?);
            let claim_name = self
                .row
                .workspace_pvc
                .clone()
                .unwrap_or_else(|| daimyo_launcher::workspace_pvc_name(&workload));
            let from_snapshot = if self.row.workspace_pvc.is_some() {
                None
            } else {
                self.row.workspace_snapshot.clone()
            };
            let size = daimyo_launcher::max_storage_quantity(
                &self.compiled.resources.workspace,
                &pvc_cfg.default_size,
            )
            .to_owned();
            daimyo_launcher::WorkspaceVolume::Pvc {
                claim_name,
                from_snapshot,
                storage_class: pvc_cfg.storage_class.clone(),
                size,
            }
        } else {
            daimyo_launcher::WorkspaceVolume::EmptyDir
        };
        let mut links = crate::supervisor::LaunchLinks {
            files: std::mem::take(&mut next_inputs.downloads),
            memory: std::mem::take(&mut memory.fetch),
            journal: journal_restore,
        };
        let mut spec = self
            .launch_spec(
                set.file.clone(),
                next_inputs.readonly_input_slots.clone(),
                memory,
                generation.as_deref(),
                workspace,
            )
            .map_err(SupError::Other)?;
        crate::config::configure_git_identity(&self.deps, &self.compiled, &mut spec).await?;
        // Re-check session grant revocation right before starting the pod (1.4, R2 §2.3);
        // fail closed on DB errors without marking drained.
        let session_id_pre = self.session().map_err(SupError::Other)?;
        let pre_start_revoked = match self.deps.store.engine_conn().await {
            Ok(mut conn) => {
                match daimyo_store::grant_state::get_session(&mut conn, &session_id_pre).await {
                    Ok(Some(s)) => Ok(s.grant_revoked_epoch.is_some()),
                    Ok(None) => Err(SupError::Other(
                        "session row missing before launch".to_owned(),
                    )),
                    Err(err) => Err(err.into()),
                }
            }
            Err(err) => Err(err.into()),
        };
        match pre_start_revoked {
            Ok(true) => {
                if let Ok(mut conn) = self.deps.store.engine_conn().await {
                    let _ = self
                        .deps
                        .broker
                        .revoke_set(
                            &mut conn,
                            &Workload::Session(session_id_pre.clone()),
                            &set.id,
                        )
                        .await;
                    let _ =
                        daimyo_store::grant_state::mark_session_drained(&mut conn, &session_id_pre)
                            .await;
                }
                self.fail_start("session grants were revoked before launch")
                    .await?;
                return Ok(None);
            }
            Err(reason) => {
                if let Ok(mut conn) = self.deps.store.engine_conn().await {
                    let _ = self
                        .deps
                        .broker
                        .revoke_set(&mut conn, &Workload::Session(session_id_pre), &set.id)
                        .await;
                }
                let SupError::Other(reason) = reason else {
                    return Err(reason);
                };
                self.fail_start(&reason).await?;
                return Ok(None);
            }
            Ok(false) => {}
        }
        // A pod's sidecar is probed before it gets scoped Git write grants; the
        // molecule backend proves its runner before it sends a launch.
        let full_grants_if_scoped = (spec.runtime == daimyo_launcher::Runtime::Pod
            && spec.grants.has_scoped_git_write())
        .then(|| spec.grants.clone());
        if full_grants_if_scoped.is_some() {
            spec.grants = spec.grants.without_scoped_git_writes();
        }
        let prepared = Instant::now();
        let mut retired_retry = false;
        let mut restore_failure = None;
        let (handle, url) = loop {
            let signed = async {
                links.sign(&mut spec, self.deps.as_ref()).await?;
                spec.restore = match &restore {
                    Some(target) => {
                        let archive = self
                            .deps
                            .archive
                            .as_ref()
                            .ok_or("workspace storage is not configured")?;
                        let workspace =
                            daimyo_archive::SessionWorkspace::new(archive.stores().clone());
                        Some(
                            workspace
                                .presign_get(&target.bucket, &target.key, PRESIGN_TTL)
                                .await
                                .map_err(|e| e.to_string())?,
                        )
                    }
                    None => None,
                };
                Ok::<_, String>(())
            }
            .await;
            if let Err(reason) = signed {
                self.fail_start(&reason).await?;
                return Ok(None);
            }
            match self.deps.backend.start(&spec).await {
                Ok(started) => {
                    if restore_failure.is_some() {
                        self.deps
                            .metrics
                            .observe_restore_failure(&self.row.org_id, "snapshot_fallback");
                    }
                    break started;
                }
                Err(fallback_error) if restore_failure.is_some() => {
                    let err = restore_failure.expect("checked above");
                    self.deps
                        .metrics
                        .observe_restore_failure(&self.row.org_id, "cold");
                    self.fail_start(&format!("workspace restore failed: {err}; covering snapshot restore failed: {fallback_error}; saved workspace preserved")).await?;
                    return Ok(None);
                }
                Err(daimyo_launcher::LaunchError::MissingComponent { .. })
                    if !retired_retry && self.deps.retired_molecule_fallback(&spec).is_some() =>
                {
                    let current = self
                        .deps
                        .retired_molecule_fallback(&spec)
                        .expect("checked above");
                    warn!(session = %self.row.id, revision = %self.pod_revision, retired = %spec.image, current, "launching on the pool's current component");
                    spec.image = current.to_owned();
                    retired_retry = true;
                }
                Err(err @ daimyo_launcher::LaunchError::Restore { .. }) => {
                    let fallback = if matches!(
                        &err,
                        daimyo_launcher::LaunchError::Restore { container, .. }
                            if container == "restore-journal"
                                || (container == daimyo_launcher::BOOTSTRAP_CONTAINER
                                    && spec.journal_restore.is_some())
                    ) {
                        match self.covered_snapshot().await {
                            Ok(fallback) => fallback,
                            Err(err @ SupError::Data(_)) => return Err(err),
                            Err(proof_error) => {
                                warn!(session = %self.row.id, error = %proof_error, "covering snapshot could not be proven");
                                None
                            }
                        }
                    } else {
                        None
                    };
                    if let Some(target) = fallback {
                        warn!(session = %self.row.id, error = %err, workspace = ?self.row.workspace_ref,
                        "bypassing failed journal restore with a covering complete snapshot");
                        links.journal = None;
                        restore = Some(target);
                        restore_failure = Some(err);
                        if let Some(resume) = &mut self.cold_resume {
                            resume.workspace = restored_bucket(None, &self.row);
                        }
                    } else {
                        self.deps
                            .metrics
                            .observe_restore_failure(&self.row.org_id, "cold");
                        self.fail_start(&format!("workspace restore failed; no proven covering snapshot; saved workspace preserved: {err}")).await?;
                        return Ok(None);
                    }
                }
                Err(err) if err.to_string().contains("availability hold:") => {
                    self.fail_start_with_reason(
                        &err.to_string(),
                        Some(FailureReason::AvailabilityHold),
                    )
                    .await?;
                    return Ok(None);
                }
                Err(err) if self.row.runtime == "molecule" && err.is_capacity() => {
                    self.capacity_wait = self.defer_molecule_capacity(&err.to_string()).await?;
                    return Ok(None);
                }
                Err(err) => {
                    if self.retry.start_failed() {
                        // Usually transient (a full ResourceQuota, a node short of
                        // memory): hand the grants back and let the run loop retry
                        // after a backoff, the turns still queued.
                        self.tear_down().await;
                        return Err(SupError::Other(format!("session pod did not start: {err}")));
                    }
                    self.fail_start(&err.to_string()).await?;
                    return Ok(None);
                }
            }
        };
        // Fail closed on DB errors when re-checking session revocation after `start` (R2 §2.3, R3 G2).
        // Zero DB connections or locks are held across backend I/O.
        let session_id = self.session().map_err(SupError::Other)?;
        let session_workload = Workload::Session(session_id.clone());
        let revoked_during_start = match self.deps.store.engine_conn().await {
            Ok(mut conn) => {
                match daimyo_store::grant_state::get_session(&mut conn, &session_id).await {
                    Ok(Some(s)) => s.grant_revoked_epoch.is_some(),
                    Ok(None) => true,
                    Err(err) => {
                        warn!(session = %session_id, %err, "failing closed: session grant_state read failed after launch");
                        true
                    }
                }
            }
            Err(err) => {
                warn!(session = %session_id, %err, "failing closed: DB unavailable for session grant_state recheck");
                true
            }
        };
        if revoked_during_start {
            self.abort_revoked_session_launch(&handle, &session_id, &session_workload, &set.id)
                .await?;
            return Ok(None);
        }
        if let Some(full_grants) = full_grants_if_scoped
            && let Err(err) = self.deps.install_scoped_grants(&handle, &full_grants).await
        {
            // Only a failed probe or read is known to be pre-install.
            // An uncertain delivery must never enter this retry path.
            let retryable = err.is_transport()
                || matches!(
                    err,
                    daimyo_launcher::LaunchError::ExecTimeout(_)
                        | daimyo_launcher::LaunchError::PodVanished(_)
                );
            if retryable && self.retry.start_failed() {
                self.row.pod_handle = Some(handle.0.clone());
                if self.tear_down().await {
                    return Err(format!("checking scoped git grants before launch: {err}").into());
                }
            }
            // fail_start tears down the pod, including a second attempt if
            // we could not confirm it stopped. Never relaunch on that path.
            self.row.pod_handle = Some(handle.0);
            self.fail_start(&format!("installing scoped git grants failed: {err}"))
                .await?;
            return Ok(None);
        }
        // The backend reported its own stages; these two bracket them, as
        // the task supervisor's do. A failed attempt records nothing, so
        // `total` is the attempt that reached readiness, not its retries.
        let labels = daimyo_launcher::LaunchLabels::of(&spec);
        self.deps.metrics.observe_launch_stage(
            labels,
            "prepare",
            prepared.duration_since(launch_started).as_secs_f64(),
        );
        self.deps.metrics.observe_launch_stage(
            labels,
            "total",
            launch_started.elapsed().as_secs_f64(),
        );
        let session = session_id;
        let mut tx = self.deps.store.engine_tx().await?;
        let (state, owner, revoked_epoch): (String, Option<String>, Option<i64>) = sqlx::query_as(
            "SELECT state, lease_owner, grant_revoked_epoch FROM sessions WHERE id = $1 FOR UPDATE",
        )
        .bind(session.as_str())
        .fetch_one(&mut *tx)
        .await?;
        if revoked_epoch.is_some() {
            drop(tx);
            self.abort_revoked_session_launch(&handle, &session, &session_workload, &set.id)
                .await?;
            return Ok(None);
        }
        if state != "hot" || owner.as_deref() != Some(self.deps.cfg.replica_id.as_str()) {
            drop(tx);
            if state == "closed" {
                self.row.pod_handle = Some(handle.0);
                self.tear_down().await;
                return Ok(None);
            }
            return Err(SupError::Other(
                "session lost its hot lease during pod launch".to_owned(),
            ));
        }
        debug!(%session, revision = %self.pod_revision, "the session pod started");
        sessions::set_pod_handle(&mut tx, &session, Some(&handle.0))
            .await
            .map_err(SupError::from)?;
        sqlx::query(
            "UPDATE sessions
             SET pod_revision = $2,
                 capacity_wait_until = NULL,
                 capacity_wait_since = NULL,
                 capacity_attempts = 0
             WHERE id = $1",
        )
        .bind(session.as_str())
        .bind(&self.pod_revision)
        .execute(&mut *tx)
        .await
        .map_err(SupError::from)?;
        sessions::set_grants_expires_at(&mut tx, &session, Some(grants_expire))
            .await
            .map_err(SupError::from)?;
        if let daimyo_launcher::WorkspaceVolume::Pvc { claim_name, .. } = &spec.workspace {
            sessions::set_workspace_pvc(&mut tx, &session, claim_name)
                .await
                .map_err(SupError::from)?;
        }
        if self.cold_resume.is_some() {
            // The resumed pod is up: the stamp has been served, so its
            // relaunch while hot never starts a second span (§15.4).
            sessions::clear_warm(&mut tx, &session)
                .await
                .map_err(SupError::from)?;
        }
        let queued = if self.resume_turn.is_none() {
            sessions::next_pending_turn(&mut tx, &session)
                .await
                .map_err(SupError::from)?
        } else {
            None
        };
        if let Some(turn) = queued {
            let context = daimyo_store::jsonb::encode(&SessionDelivery {
                resumed,
                message: None,
                durable_resume_pending: false,
            })
            .map_err(SupError::from)?;
            sqlx::query("UPDATE tasks SET backend_handle = $2 WHERE id = $1")
                .bind(&turn.id)
                .bind(context)
                .execute(&mut *tx)
                .await
                .map_err(SupError::from)?;
        }
        tx.commit().await.map_err(SupError::from)?;
        self.retry.launched();
        if self.cold_resume.is_some() {
            self.row.warmed_at = None;
            self.row.warm_trigger = None;
        }
        self.row.pod_handle = Some(handle.0);
        self.row.grants_expires_at = Some(grants_expire);
        if let daimyo_launcher::WorkspaceVolume::Pvc { claim_name, .. } = &spec.workspace {
            self.row.workspace_pvc = Some(claim_name.clone());
            self.row.workspace_snapshot = None;
            self.row.workspace_pvc_detached_at = None;
        }
        self.record_launched_inputs(next_inputs);
        self.resumed = resumed;
        self.adopt.extend(self.resume_turn.take());
        // The pod read its grants at start: whatever an earlier pod of this
        // session held is superseded now.
        self.sync_grants_to_compiled();
        self.grants_set = Some(set.id);
        self.revoke_superseded().await?;
        // The resumed pod is ready: `launch` ends here for either trigger.
        if let Some(resume) = &mut self.cold_resume {
            let now = Instant::now();
            resume.ready = Some(now);
            let launch = now.duration_since(resume.claimed).as_secs_f64();
            if let Some(resume) = &self.cold_resume {
                if !self.retry.delayed() {
                    self.observe_cold_resume_stage(resume, "claim", resume.claim_seconds);
                }
                self.observe_cold_resume_stage(resume, "launch", launch);
            }
        }
        // A `:warm` resume ends with the pod ready (§15.4); a message resume
        // stays armed until its first turn's first agent event.
        if let Some(resume) = self
            .cold_resume
            .take_if(|resume| resume.trigger == crate::session::WARMED_BY_WARM)
        {
            self.observe_cold_resume(&resume);
        }
        Ok(Some(url))
    }

    /// Re-read the current committed manifest: a snapshot must cover state-only
    /// flushes too, and its proof must name exactly the object being restored.
    async fn covered_snapshot(&self) -> Result<Option<SnapshotTarget>, SupError> {
        let Some(key) = &self.row.workspace_ref else {
            return Ok(None);
        };
        let mut tx = self.deps.store.engine_tx().await?;
        let saved: Option<Value> = sqlx::query_scalar(
            "SELECT workspace_journal_position FROM sessions WHERE id = $1 AND workspace_ref = $2",
        )
        .bind(&self.row.id)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await?
        .flatten();
        drop(tx);
        let Some(current) = self
            .journal_manifest()
            .await?
            .and_then(|manifest| manifest.committed_position())
        else {
            return Ok(None);
        };
        if !snapshot_covers(saved.as_ref(), key, &current) {
            return Ok(None);
        }
        self.snapshot_target().await
    }

    /// Runs one turn against the session pod and settles it.
    ///
    /// A queued turn is admitted and sent. A turn a dead supervisor left in
    /// flight on this pod is adopted instead (§8.5): a cancel it was under way
    /// is finished, an acknowledged turn is reattached to the agent's stream,
    /// and a turn the pod never acknowledged is sent again.
    async fn drive_turn(
        &mut self,
        url: &url::Url,
        mut turn: tasks::TaskRow,
        delivery: Delivery,
        shutdown: &CancellationToken,
    ) -> Result<(), DriveTurnError> {
        if !self.compiled.requirements.is_empty() {
            let mut conn = self.deps.store.engine_conn().await?;
            daimyo_config::egress::check_placement(
                &mut conn,
                &turn.org_id,
                &turn.agent,
                &turn.revision,
                &self.compiled,
            )
            .await?;
        }
        let task = turn.task_id().map_err(|e| e.to_string())?;
        if delivery == Delivery::Adopt {
            // Readiness and grant maintenance can outlive a close or cancel.
            // Do not deliver the stale pre-launch turn snapshot.
            self.reload().await?;
            if self.row.state != SessionState::Hot {
                return Ok(());
            }
            let mut tx = self.deps.store.engine_tx().await?;
            turn = tasks::get(&mut tx, &task)
                .await?
                .ok_or_else(|| format!("turn {task} disappeared"))?;
            tx.commit().await?;
            if turn.state.is_terminal() {
                return Ok(());
            }
        }
        let events = turn_events(&turn)?;
        // Each turn is its own trace, linked to the session's (§15.4).
        let trace = crate::TraceContext::for_task(&task);
        let client = A2aClient::new(self.deps.a2a_http.clone(), url.clone())
            .with_traceparent(trace.traceparent());
        if delivery == Delivery::Adopt && turn.state == TaskState::Canceling {
            return self
                .finish_cancel(&client, &task, &mut turn, &events)
                .await
                .map_err(DriveTurnError::from);
        }
        // A live pod may refuse resubscription forever; cancellation and the
        // deadline must still settle its turn before any network reattach.
        if delivery == Delivery::Adopt {
            let canceled = self.turn_canceled(&task).await?;
            let deadline = Utc::now() >= turn.deadline;
            if canceled || deadline {
                return self
                    .cancel_turn(&client, &task, &mut turn, &events, !canceled && deadline)
                    .await
                    .map_err(DriveTurnError::from);
            }
        }
        // Fail before any model call when a guarded turn's sandbox pod was replaced.
        let required_pod_uid = {
            let mut conn = self
                .deps
                .store
                .engine_conn()
                .await
                .map_err(|e| e.to_string())?;
            tasks::required_sandbox_pod_uid(&mut conn, &task)
                .await
                .map_err(|e| e.to_string())?
        };
        if let Some(expected_uid) = required_pod_uid.as_deref() {
            let guard_err = match (self.row.swarm_id.as_deref(), self.deps.sandbox.as_ref()) {
                (Some(swarm_id), Some(sandbox)) => match self.org() {
                    Ok(org) => sandbox
                        .verify_required_sandbox(&org, swarm_id, &self.row.id, expected_uid)
                        .await
                        .err(),
                    Err(err) => Some(format!(
                        "sandbox_replaced: expected pod {expected_uid}, invalid org: {err}"
                    )),
                },
                (None, _) => Some(format!(
                    "sandbox_replaced: expected pod {expected_uid}, session is not a swarm member"
                )),
                (_, None) => Some(format!(
                    "sandbox_replaced: expected pod {expected_uid}, sandbox service unavailable"
                )),
            };
            if let Some(message) = guard_err {
                let message = crate::redact::failure_message(&message);
                if matches!(turn.state, TaskState::Pending | TaskState::Admitted) {
                    // End unstarted guarded turns atomically via the existing
                    // Launched -> StartFailed kernel steps (no Admitted -> AgentFailed edge).
                    return self
                        .fail_unstarted_turn(&turn, &message, None, true)
                        .await
                        .map_err(DriveTurnError::from);
                }
                return self
                    .finish_turn(
                        &client,
                        &task,
                        &mut turn,
                        &events,
                        Terminal::Failed {
                            message,
                            reason: None,
                        },
                    )
                    .await
                    .map(|_| ())
                    .map_err(DriveTurnError::from);
            }
        }
        if delivery == Delivery::Fresh && !self.admit_pending_input_turn(&mut turn, &events).await?
        {
            return Ok(());
        }
        let gate = if turn.state == TaskState::Admitted {
            self.background_budget_gate(turn.created_at).await?
        } else {
            BudgetGate::Open
        };
        if let BudgetGate::Retry(error) = gate {
            // The spend could not be read (the model gateway restarting, say):
            // supervision retries the admitted turn after its backoff rather
            // than fail it as over budget.
            return Err(format!("the session spend could not be read yet: {error}").into());
        }
        if let Some((message, reason)) = gate.refusal() {
            // Both a turn admitted from `pending` and one adopted in
            // `admitted` state start new model work only inside the session
            // budget. A spend reading still missing after the grace fails
            // closed, saying so rather than calling the budget spent.
            // The refusal is recorded on any claimed deliveries themselves:
            // refused rows stop pinning the session and stop waking turns
            // until a later admission re-evaluates them (§11a.9).
            if let Ok(mut conn) = self.deps.store.engine_conn().await {
                let session = self.session()?;
                let _ = crate::session::jobs::refuse_turn_claims(
                    &mut conn,
                    &session,
                    task.as_str(),
                    &message,
                )
                .await;
            }
            return self
                .finish_turn(
                    &client,
                    &task,
                    &mut turn,
                    &events,
                    Terminal::Failed {
                        message,
                        reason: Some(reason),
                    },
                )
                .await
                .map(|_| ())
                .map_err(DriveTurnError::from);
        }
        if turn.state == TaskState::Admitted {
            self.transition_turn(
                &task,
                &mut turn,
                &events,
                TaskInput::Launched,
                TaskPatch::default(),
            )
            .await?;
        }

        // Recorded once, as a fresh turn is first sent; an adopted one has it.
        if delivery == Delivery::Fresh {
            trace.record_turn_root(
                &self.session()?,
                &task,
                &self.row.org_id,
                &self.row.project,
                &self.row.agent,
            );
        }
        let mut resumed = std::mem::take(&mut self.resumed);
        let mut reattach = delivery == Delivery::Adopt;
        // Track the active turn while it runs so mid-turn grant renewals never
        // restore gateway authority removed by the turn's scope (INV-CAPS-4).
        // An outcome retry (§6.4) keeps the turn running on the same pod: the
        // feedback is now the turn's input, and the next message carries it.
        self.active_turn = Some(task.clone());
        let loop_res = loop {
            let turn_resumed = std::mem::take(&mut resumed);
            let adopted = std::mem::take(&mut reattach);
            let stream = match turn.a2a_task_id.clone() {
                Some(a2a_task_id) if adopted => {
                    match self.reattach(&client, &mut turn, &a2a_task_id).await {
                        Ok(s) => s,
                        Err(e) => break Err(e.into()),
                    }
                }
                _ => match self.send(&client, &turn, turn_resumed).await {
                    Ok(s) => s,
                    Err(e) => break Err(e),
                },
            };
            let flow =
                match Box::pin(self.consume(&client, stream, &task, &mut turn, &events, shutdown))
                    .await
                {
                    Ok(f) => f,
                    Err(e) => break Err(e.into()),
                };
            if self.interruption.is_some() {
                // Nothing else is asked of a cut pod: its run waits for the
                // delete that follows the stored reason.
                self.active_turn = None;
                return Ok(());
            }
            if flow == TurnFlow::Ended {
                break Ok(());
            }
            if let Err(e) = self.maintain_grants().await {
                break Err(e.into());
            }
            let mut tx = match self.deps.store.engine_tx().await {
                Ok(tx) => tx,
                Err(e) => break Err(e.into()),
            };
            turn = match tasks::get(&mut tx, &task).await {
                Ok(Some(t)) => t,
                Ok(None) => break Err(format!("turn {task} disappeared").into()),
                Err(e) => break Err(e.into()),
            };
            if let Err(e) = tx.commit().await {
                break Err(SupError::from(e).into());
            }
        };
        self.active_turn = None;
        loop_res?;
        // The turn's last memory writes reach the store before the next turn
        // starts (§11c.3). Best effort and metered.
        self.sync_memory().await;
        // Async best-effort turn-boundary VolumeSnapshot for O(1) rewind/fork.
        if let (Some(turn_num), Some(pvc), Some(pvc_cfg)) = (
            turn.turn
                .and_then(|n| u32::try_from(n).ok())
                .filter(|&n| n > 0),
            self.row.workspace_pvc.clone(),
            self.uses_pvc_workspace().cloned(),
        ) && !pvc_cfg.snapshot_class.is_empty()
            && let Ok(target) = self.launch_target()
            && let Ok(org) = self.org()
        {
            let namespace = daimyo_types::crd::tasks_namespace(&org);
            let snap_name =
                daimyo_launcher::workspace_snapshot_name(&target.workload, &format!("t{turn_num}"));
            let snapshot_class = pvc_cfg.snapshot_class;
            let backend = self.deps.backend.clone();
            let session_id = self.row.id.clone();
            tokio::spawn(async move {
                if let Err(err) = backend
                    .snapshot_workspace_pvc(
                        &namespace,
                        &target,
                        &pvc,
                        &snap_name,
                        &snapshot_class,
                        false,
                    )
                    .await
                {
                    warn!(
                        session = %session_id,
                        turn = turn_num,
                        snapshot = %snap_name,
                        error = %err,
                        "async turn-boundary VolumeSnapshot failed"
                    );
                }
            });
        }
        let mut tx = self.deps.store.engine_tx().await?;
        sessions::touch(&mut tx, &self.session()?).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn settle_terminal(&self, task: &TaskId) {
        if let Some(archive) = crate::completion::settle_session_terminal(&self.deps, task).await
            && self.archive_tx.send(archive).is_err()
        {
            warn!(%task, "session archive worker unavailable");
        }
    }

    /// Records the cold-resume span this supervisor served (§15.4): seconds
    /// since the cold→hot transition that woke the session.
    fn observe_cold_resume(&self, resume: &ColdResume) {
        let seconds = (Utc::now() - resume.warmed_at)
            .to_std()
            .map_or(0.0, |span| span.as_secs_f64());
        self.deps.metrics.observe_cold_resume(
            &self.row.org_id,
            &resume.trigger,
            resume.workspace,
            seconds,
        );
    }

    /// Records one stage of the cold resume this supervisor served (§15.4).
    fn observe_cold_resume_stage(&self, resume: &ColdResume, stage: &str, seconds: f64) {
        self.deps.metrics.observe_cold_resume_stage(
            &self.row.org_id,
            &self.row.agent,
            &resume.trigger,
            stage,
            seconds,
        );
    }

    /// Sends the turn's message to the pod under the turn's delivery id (§8.5).
    async fn send(
        &mut self,
        client: &A2aClient,
        turn: &tasks::TaskRow,
        resumed: bool,
    ) -> Result<A2aStream, DriveTurnError> {
        // A new stream replays nothing, so no replayed event is left to skip.
        self.replay_skip = 0;
        let saved = turn
            .backend_handle
            .clone()
            .map(serde_json::from_value::<SessionDelivery>)
            .transpose()
            .map_err(|e| e.to_string())?;
        let resumed = resumed || saved.as_ref().is_some_and(|saved| saved.resumed);
        let durable_resume_pending = saved
            .as_ref()
            .is_some_and(|saved| saved.durable_resume_pending);
        let message = match saved.and_then(|saved| saved.message) {
            Some(message) => message,
            None => self.turn_message(turn, resumed).await?,
        };
        self.resume = None;
        let context = daimyo_store::jsonb::encode(&SessionDelivery {
            resumed,
            message: Some(message),
            durable_resume_pending,
        })?;
        // Send what is stored, so a resend of this delivery id is identical.
        let message: TaskMessage =
            serde_json::from_value(context["message"].clone()).map_err(|e| e.to_string())?;
        let mut tx = self.deps.store.engine_tx().await?;
        sqlx::query("UPDATE tasks SET backend_handle = $2 WHERE id = $1")
            .bind(&turn.id)
            .bind(context)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        self.install_turn_budget_grants(turn).await?;
        debug!(task_id = %turn.id, resumed, "grants in place; delivering the turn");
        client
            .message_stream_as(&delivery_id(turn)?, &message)
            .await
            .map_err(|err| match err {
                daimyo_a2a::A2aError::Rpc {
                    code: daimyo_a2a::CODE_RUNNER_DRAINING,
                    message,
                } => DriveTurnError::Draining(message),
                other => DriveTurnError::Other(other.to_string()),
            })
    }

    /// For a turn bound to a `Budget` resource, mints a distinct per-turn
    /// LiteLLM virtual key attached to the budget's shared user, records it in
    /// `task_budget_keys`, and pushes the grants file to the live sidecar via
    /// `replace_grants` before delivering the turn input (§8.5).
    ///
    /// For an unbudgeted turn whose effective grant set differs from the
    /// session ceiling when gateway model grants are present (or when
    /// restoring after a prior turn-scoped install), replaces the sidecar's
    /// grants with the turn's effective set before delivery (INV-CAPS-4).
    async fn install_turn_budget_grants(&mut self, turn: &tasks::TaskRow) -> Result<(), SupError> {
        let task_id = turn.task_id()?;
        let session = self.session().map_err(SupError::Other)?;
        let (acct, turn_gs, session_gs) = {
            let mut conn = self.deps.store.engine_conn().await?;
            let acct = daimyo_store::budgets::get_task_accounting(&mut conn, &task_id).await?;
            let gs = daimyo_store::grant_state::get_task(&mut conn, &task_id).await?;
            let sgs = daimyo_store::grant_state::get_session(&mut conn, &session).await?;
            (acct, gs, sgs)
        };
        if turn_gs
            .as_ref()
            .is_some_and(|s| s.grant_revoked_epoch.is_some())
        {
            return Err(SupError::Other(
                "turn grants have been revoked; refusing delivery".to_owned(),
            ));
        }
        let (revision, live_compiled) = self.live_grants_revision().await?;
        let session_grants = session_gs
            .as_ref()
            .and_then(|s| s.effective_grants.as_deref())
            .unwrap_or(live_compiled.grants.as_slice());
        let effective_grants = turn_gs
            .and_then(|s| s.effective_grants)
            .map(|grants| self.turn_grants_on(&live_compiled, grants));
        let Some(budget_id) = acct.and_then(|a| a.budget_id) else {
            let turn_grants = effective_grants.as_deref().unwrap_or(session_grants);
            let gateway_involved =
                has_gateway_model(session_grants) || has_gateway_model(turn_grants);
            if !self.turn_scoped_grants && !gateway_involved {
                return Ok(());
            }
            let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
                return Ok(());
            };
            let turn_digest = daimyo_types::grant_scope::effective_grant_digest(turn_grants);
            let narrowed =
                turn_digest != daimyo_types::grant_scope::effective_grant_digest(session_grants);
            let live = self
                .deps
                .backend
                .read_grants(&handle)
                .await
                .map_err(|e| format!("reading live grants before turn install failed: {e}"))?;
            if live.revoked {
                return Err(SupError::Other(
                    "session grants are revoked; refusing turn delivery".to_owned(),
                ));
            }
            let live_mismatch = gateway_involved
                && live.effective_grant_digest.as_deref() != Some(turn_digest.as_str());
            if !self.turn_scoped_grants && !narrowed && !live_mismatch {
                return Ok(());
            }
            let expires = grant_expiry(self.row.expires_at, Utc::now());
            let ctx = self.grant_context_for(expires, revision, &live_compiled)?;
            let operation = self.operation()?;
            let act = daimyo_types::principal::Actor::new(self.row.owner.clone(), None);
            let mut set = if turn_grants.iter().any(|grant| grant.kubernetes.is_some()) {
                let binding = self
                    .deps
                    .backend
                    .grant_binding(&handle)
                    .await
                    .map_err(|err| format!("binding the grants Secret: {err}"))?;
                self.deps
                    .broker
                    .mint_set_for_secret(
                        &self.deps.store,
                        &ctx,
                        Some(self.row.owner.as_str()),
                        turn_grants,
                        &operation,
                        Some(act),
                        &binding,
                    )
                    .await
            } else {
                self.deps
                    .broker
                    .mint_set(
                        &self.deps.store,
                        &ctx,
                        Some(self.row.owner.as_str()),
                        turn_grants,
                        &operation,
                        Some(act),
                    )
                    .await
            }?;
            set.file.journal = live.journal;
            set.file.memory = live.memory;
            if gateway_involved {
                set.file.effective_grant_digest = Some(turn_digest);
            }
            let session_workload = Workload::Session(session.clone());
            let revoked_before = {
                let mut conn = self.deps.store.engine_conn().await?;
                daimyo_store::grant_state::get_session(&mut conn, &session)
                    .await?
                    .is_none_or(|s| s.grant_revoked_epoch.is_some())
            };
            if revoked_before {
                if let Ok(mut conn) = self.deps.store.engine_conn().await {
                    let _ = self
                        .deps
                        .broker
                        .revoke_set(&mut conn, &session_workload, &set.id)
                        .await;
                }
                return Err(SupError::Other(
                    "session grants were revoked before installing turn-scoped grants".to_owned(),
                ));
            }
            self.deps
                .backend
                .replace_grants(&handle, &set.file)
                .await
                .map_err(|e| format!("installing turn-scoped grants failed: {e}"))?;
            let revoked_after = {
                let mut tx = self.deps.store.engine_tx().await?;
                let revoked = daimyo_store::grant_state::get_session_for_update(&mut tx, &session)
                    .await?
                    .is_none_or(|s| s.grant_revoked_epoch.is_some());
                if !revoked {
                    let _ = daimyo_store::grant_state::bump_session_grant_epoch(&mut tx, &session)
                        .await;
                }
                let _ = tx.commit().await;
                revoked
            };
            if revoked_after {
                let empty = daimyo_types::grants::GrantsFile::revoked(session_workload.clone());
                let fence_res = self.deps.backend.replace_grants(&handle, &empty).await;
                if let Ok(mut conn) = self.deps.store.engine_conn().await {
                    let _ = self
                        .deps
                        .broker
                        .revoke_set(&mut conn, &session_workload, &set.id)
                        .await;
                    if matches!(
                        fence_res,
                        Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
                    ) {
                        let _ =
                            daimyo_store::grant_state::mark_session_drained(&mut conn, &session)
                                .await;
                    }
                }
                return Err(SupError::Other(
                    "session grants were revoked during turn-scoped grant install".to_owned(),
                ));
            }
            self.grants_set = Some(set.id);
            self.revoke_superseded_at = Some(Instant::now() + self.deps.cfg.grant_handoff);
            self.turn_scoped_grants = narrowed;
            return Ok(());
        };
        let grants = effective_grants.as_deref().unwrap_or(session_grants);
        if !grants.iter().any(|g| g.model.is_some()) {
            return Ok(());
        }
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return Ok(());
        };
        let org = self.org()?;
        let info = {
            let mut conn = self.deps.store.engine_conn().await?;
            crate::budgets::active_mint_info(&mut conn, &org, &budget_id, &task_id)
                .await
                .map_err(|p| {
                    p.detail
                        .unwrap_or_else(|| "bound budget unavailable".to_owned())
                })?
        };
        let mut ctx = self.grant_context_for(turn.deadline, revision, &live_compiled)?;
        ctx.workload = Workload::Task(task_id.clone());
        ctx.shared_user = Some(crate::budgets::shared_user_for_mint(&info));
        ctx.model_budget_cap_usd = Some(daimyo_types::budget::microusd_to_usd_f64(
            info.turn_cap_microusd,
        ));
        let operation = self.operation()?;
        let mut set = self
            .deps
            .broker
            .mint_set(
                &self.deps.store,
                &ctx,
                Some(self.row.owner.as_str()),
                grants,
                &operation,
                None,
            )
            .await?;
        if let Ok(live) = self.deps.backend.read_grants(&handle).await {
            set.file.journal = live.journal;
            set.file.memory = live.memory;
        }
        {
            let mut conn = self.deps.store.engine_conn().await?;
            let issued = daimyo_store::grants::list_unrevoked_for(&mut conn, &ctx.workload).await?;
            for row in issued {
                if row.kind == "model"
                    && let Some(key_id) = row.external_ref.as_deref()
                {
                    daimyo_store::budgets::record_task_key(
                        &mut conn,
                        key_id,
                        org.as_str(),
                        &info.budget_id,
                        &task_id,
                        info.period_start,
                        &info.litellm_user_id,
                    )
                    .await?;
                }
            }
        }
        // Fail-closed revocation check before I/O, one-way latch inside
        // `replace_grants`, and transaction-scoped `FOR UPDATE` post-check after
        // I/O (zero DB locks held across backend I/O, R3 G2).
        let session = self.session()?;
        let session_workload = Workload::Session(session.clone());
        let revoked_before = {
            let mut conn = self.deps.store.engine_conn().await?;
            daimyo_store::grant_state::get_session(&mut conn, &session)
                .await?
                .is_none_or(|s| s.grant_revoked_epoch.is_some())
        };
        if revoked_before {
            if let Ok(mut conn) = self.deps.store.engine_conn().await {
                let _ = self
                    .deps
                    .broker
                    .revoke_set(&mut conn, &session_workload, &set.id)
                    .await;
            }
            return Err(SupError::Other(
                "session grants were revoked before installing per-turn keys".to_owned(),
            ));
        }
        self.deps
            .backend
            .replace_grants(&handle, &set.file)
            .await
            .map_err(|e| format!("installing per-turn budget grants failed: {e}"))?;
        let revoked_after = {
            let mut tx = self.deps.store.engine_tx().await?;
            let revoked = daimyo_store::grant_state::get_session_for_update(&mut tx, &session)
                .await?
                .is_none_or(|s| s.grant_revoked_epoch.is_some());
            if !revoked {
                daimyo_store::grant_state::bump_session_grant_epoch(&mut tx, &session).await?;
            }
            tx.commit().await?;
            revoked
        };
        if revoked_after {
            let empty = daimyo_types::grants::GrantsFile::revoked(session_workload.clone());
            let fence_res = self.deps.backend.replace_grants(&handle, &empty).await;
            if let Ok(mut conn) = self.deps.store.engine_conn().await {
                let _ = self
                    .deps
                    .broker
                    .revoke_set(&mut conn, &session_workload, &set.id)
                    .await;
                if matches!(
                    fence_res,
                    Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
                ) {
                    let _ =
                        daimyo_store::grant_state::mark_session_drained(&mut conn, &session).await;
                }
            }
            return Err(SupError::Other(
                "session grants were revoked during per-turn key install".to_owned(),
            ));
        }
        Ok(())
    }

    /// Reattaches to the stream of a turn the dead supervisor sent and the
    /// agent acknowledged (§8.5). The resubscribe replays the agent task's
    /// events from the start: the ones this attempt already stored are skipped
    /// rather than appended again, and the stream runs on to the agent's own
    /// verdict. Protocol or transport errors leave the turn in flight; only
    /// a confirmed-gone pod loses it.
    async fn reattach(
        &mut self,
        client: &A2aClient,
        turn: &mut tasks::TaskRow,
        a2a_task_id: &str,
    ) -> Result<A2aStream, SupError> {
        let task = turn.task_id().map_err(|e| e.to_string())?;
        // A protocol or transport failure is not proof that the pod is gone.
        // Leave the turn in flight for the next lease holder to retry.
        let mut stream = client
            .resubscribe(a2a_task_id)
            .await
            .map_err(|err| err.to_string())?;
        let opening = match stream.next().await {
            Some(Ok(StreamItem::Started { task_id }))
                if daimyo_store::jsonb::text(&task_id)
                    == daimyo_store::jsonb::text(a2a_task_id) =>
            {
                StreamItem::Started { task_id }
            }
            Some(Ok(_)) => {
                return Err(SupError::Other(
                    "the replay does not open with the turn's agent task".to_owned(),
                ));
            }
            Some(Err(err)) => return Err(SupError::Other(err.to_string())),
            None => {
                return Err(SupError::Other(
                    "the resubscribe ended before its opening".to_owned(),
                ));
            }
        };
        let stored = self.stored_progress(&task).await?;
        let mut baseline =
            crate::outcome::resolved_of(turn).map_or(0, |outcome| outcome.progress_before);
        if turn.resumes_used > 0 {
            baseline = baseline.max(self.progress_before_resume(&task).await?);
        }
        self.replay_skip = stored.saturating_sub(baseline);
        Ok(stream.prepend(opening))
    }

    /// The agent events of `task` the store holds (§8.5).
    async fn stored_progress(&self, task: &TaskId) -> Result<u64, SupError> {
        let mut tx = self.deps.store.engine_tx().await?;
        let stored = daimyo_store::task_events::count_of_type(
            &mut tx,
            task,
            daimyo_types::events::TASK_EVENT_V1,
        )
        .await?;
        tx.commit().await?;
        u64::try_from(stored).map_err(|e| e.to_string().into())
    }

    /// Old-pod events do not appear in the replacement pod's A2A replay.
    async fn progress_before_resume(&self, task: &TaskId) -> Result<u64, SupError> {
        let mut tx = self.deps.store.engine_tx().await?;
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM task_events WHERE task_id = $1 AND event->>'type' = $2 \
             AND sequence < COALESCE((SELECT max(sequence) FROM task_events \
             WHERE task_id = $1 AND event->>'type' = $3), 0)",
        )
        .bind(task.as_str())
        .bind(daimyo_types::events::TASK_EVENT_V1)
        .bind(daimyo_types::events::TASK_RESUMED_V1)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        u64::try_from(count).map_err(|e| e.to_string().into())
    }

    /// Finishes a cancel the dead supervisor left under way (§11a.3): the agent
    /// task is asked to stop, and the turn ends `canceled`, or `timed_out` when
    /// the cancel came from its deadline. The stream is not reattached: a
    /// canceling turn takes no agent verdict, only the end of its cancel.
    async fn finish_cancel(
        &self,
        client: &A2aClient,
        task: &TaskId,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
    ) -> Result<(), SupError> {
        if let Some(a2a_task_id) = &turn.a2a_task_id {
            let _ = client.cancel(a2a_task_id).await;
        }
        let deadline = turn.failure_reason == Some(FailureReason::Timeout);
        self.transition_turn(
            task,
            turn,
            events,
            TaskInput::CancelDone { deadline },
            TaskPatch {
                ended: true,
                ..TaskPatch::default()
            },
        )
        .await?;
        self.settle_terminal(task).await;
        Ok(())
    }

    /// Returns completions claimed by a turn that ended without consuming
    /// them, so a later admitted turn can deliver the same receipts.
    async fn release_job_claims(&self, task: &TaskId) {
        let Ok(mut conn) = self.deps.store.engine_conn().await else {
            return;
        };
        let Ok(session) = self.session() else {
            return;
        };
        let _ = crate::session::jobs::release_turn(&mut conn, &session, task.as_str()).await;
    }

    /// Refuses the batch a job turn held when it ended without a result.
    async fn refuse_job_claims(&self, task: &TaskId, reason: &str) {
        let Ok(mut conn) = self.deps.store.engine_conn().await else {
            return;
        };
        let Ok(session) = self.session() else {
            return;
        };
        let _ =
            crate::session::jobs::refuse_turn_claims(&mut conn, &session, task.as_str(), reason)
                .await;
    }

    /// Relays the turn's stream until it ends, is interrupted, or the deadline hits.
    async fn consume(
        &mut self,
        client: &A2aClient,
        mut stream: A2aStream,
        task: &TaskId,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
        shutdown: &CancellationToken,
    ) -> Result<TurnFlow, SupError> {
        let number = self.turn_number(turn).await?;
        let live = if let Some(router) = &self.deps.live {
            let org = self.org().map_err(SupError::Other)?;
            let session = self.session().map_err(SupError::Other)?;
            Some((
                router.client_for_org(&org).clone(),
                daimyo_types::events::session_live_subject(&org, &session),
            ))
        } else {
            None
        };
        let mut cancel_poll = tokio::time::interval(CANCEL_POLL);
        cancel_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let lost = self.lost.clone();
        // Consecutive malformed items with no good item between (§8.5).
        let mut malformed = 0_u32;
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(TurnFlow::Ended),
                // The replica that took the lease ends this turn; touching
                // it here would race that replica's transition.
                _ = lost.cancelled() => return self.check_lease().map(|_| TurnFlow::Ended).map_err(SupError::Other),
                _ = cancel_poll.tick() => {
                    self.check_lease().map_err(SupError::Other)?;
                    self.maintain_grants().await?;
                    self.dispatch_steers(client, turn).await?;
                    if self.turn_canceled(task).await? {
                        self.cancel_turn(client, task, turn, events, false).await?;
                        return Ok(TurnFlow::Ended);
                    }
                    if Utc::now() >= turn.deadline {
                        self.cancel_turn(client, task, turn, events, true).await?;
                        return Ok(TurnFlow::Ended);
                    }
                }
                item = stream.next() => {
                    let Some(item) = item else { return Err(SupError::Other("the agent stream ended before its verdict".to_owned())) };
                    let item = match item {
                        Ok(item) => {
                            malformed = 0;
                            item
                        }
                        Err(err @ daimyo_a2a::A2aError::Malformed(_)) => {
                            malformed += 1;
                            if malformed > MALFORMED_BOUND {
                                warn!(error = %err, consecutive = malformed, "too many malformed agent events in a row; treating the stream as severed");
                                return Err(SupError::Other(format!(
                                    "the agent stream yielded {malformed} malformed events in a row: {err}"
                                )));
                            }
                            warn!(error = %err, "skipping malformed agent event");
                            continue;
                        }
                        Err(err) => return Err(SupError::Other(err.to_string())),
                    };
                    match item {
                        StreamItem::Started { task_id: a2a_task_id } => {
                            self.agent_work = self.delivery_url.clone().map(|url| (url, a2a_task_id.clone()));
                            self.note_a2a_task(task, &a2a_task_id).await?;
                            turn.a2a_task_id = Some(a2a_task_id);
                            // An outcome retry (§6.4) opens a second stream on
                            // a turn that is already running: only the first
                            // acknowledgement moves it.
                            if turn.state == TaskState::Starting {
                                self.transition_turn(task, turn, events, TaskInput::Streamed, TaskPatch::default()).await?;
                                turn.state = TaskState::Running;
                            }
                        }
                        StreamItem::TextDelta(event) => {
                            // Live traffic is never replay-counted or persisted.
                            if let Some((client, subject)) = &live {
                                if client.connection_state() != async_nats::connection::State::Connected {
                                    continue;
                                }
                                let delta = daimyo_types::events::SessionLiveDelta {
                                    turn: number,
                                    event,
                                };
                                let payload = serde_json::to_vec(&delta).expect("session delta serializes");
                                match tokio::time::timeout(
                                    LIVE_PUBLISH_TIMEOUT,
                                    client.publish(subject.clone(), payload.into()),
                                ).await {
                                    Ok(Ok(())) => {}
                                    Ok(Err(err)) => warn!(task_id = %task, error = %err, "publishing live session delta failed"),
                                    Err(_) => warn!(task_id = %task, "publishing live session delta timed out"),
                                }
                            }
                        }
                        StreamItem::Event(mut event) => {
                            if self.replay_skip > 0 {
                                self.replay_skip -= 1;
                                continue;
                            }
                            // The resumed pod's first agent event ends a
                            // message-triggered cold resume (§15.4).
                            if let Some(resume) = self.cold_resume.take() {
                                if let Some(ready) = resume.ready {
                                    self.observe_cold_resume_stage(
                                        &resume,
                                        "first_event",
                                        ready.elapsed().as_secs_f64(),
                                    );
                                }
                                self.observe_cold_resume(&resume);
                            }
                            if let daimyo_types::contract::AgentEvent::Checkpoint { label, state } = &event
                                && label != "steer_delivered" {
                                self.note_checkpoint(label, state).await?;
                            }
                            if let daimyo_types::contract::AgentEvent::Artifact {
                                name,
                                uri,
                                data: Some(payload),
                            } = &mut event
                                && uri.is_empty()
                                && let Some(stored_uri) = crate::artifacts::persist_inline_artifact(
                                    &self.deps,
                                    turn,
                                    task,
                                    name,
                                    payload,
                                )
                                .await
                            {
                                *uri = stored_uri;
                            }
                            let mut data = serde_json::to_value(&event).expect("agent event serializes");
                            if matches!(event, daimyo_types::contract::AgentEvent::Text { .. } | daimyo_types::contract::AgentEvent::Reasoning { .. }) {
                                data["turn"] = Value::from(number);
                            }
                            self.relay(task, events, &data).await?;
                        }
                        StreamItem::Terminal(terminal) => {
                            self.agent_work = None;
                            if terminal == Terminal::Canceled
                                && let Some(cut) = stream.runner_cut()
                            {
                                self.interruption = Some(cut.interruption.clone());
                                return Ok(TurnFlow::Ended);
                            }
                            return Box::pin(
                                self.finish_turn(client, task, turn, events, terminal),
                            )
                            .await;
                        }
                    }
                }
            }
        }
    }

    /// Moves the turn to its terminal state and settles it.
    ///
    /// A schema-valid result goes through the outcome loop first (§6.4): a
    /// failing grade ends the turn failed/outcome, and a retry keeps the
    /// turn running on the same pod — `TurnFlow::Retry` asks
    /// `Self::drive_turn` to send the feedback as the next message.
    async fn finish_turn(
        &self,
        client: &A2aClient,
        task: &TaskId,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
        terminal: Terminal,
    ) -> Result<TurnFlow, SupError> {
        debug!(task_id = %task, "settling the turn");
        let mut effective_turn_budget = self.turn_budget();
        if self.row.swarm_id.is_some()
            && let Ok(mut conn) = self.deps.store.engine_conn().await
            && let Ok(Some((_, Some(reserved), _))) = tasks::swarm_turn_info(&mut conn, task).await
        {
            effective_turn_budget = Some(match effective_turn_budget {
                Some(grant) => grant.min(reserved),
                None => reserved,
            });
        }
        let over_budget = matches!(&terminal, Terminal::Result(_))
            && self.turn_spent().await > effective_turn_budget.unwrap_or(f64::INFINITY);
        let (input, patch) = match &terminal {
            _ if over_budget => (
                TaskInput::BudgetExceeded,
                TaskPatch {
                    ended: true,
                    ..TaskPatch::default()
                },
            ),
            Terminal::Result(result) => {
                if let Err(err @ SupError::Data(_)) =
                    crate::session::jobs::acknowledge_turn_sup(&self.deps, turn).await
                {
                    return Err(err);
                }
                let valid = self.result_valid(turn, result);
                if valid {
                    match self.grade_turn(task, turn, result).await? {
                        TurnGrade::Retry => return Ok(TurnFlow::Retry),
                        TurnGrade::Canceled => {
                            return self
                                .cancel_turn(client, task, turn, events, false)
                                .await
                                .map(|()| TurnFlow::Ended);
                        }
                        TurnGrade::Edge(edge) => {
                            let (input, patch, message) = *edge;
                            let patch = TaskPatch {
                                failure_message: message
                                    .map(|message| crate::redact::failure_message(&message)),
                                ended: true,
                                ..patch
                            };
                            self.transition_turn(task, turn, events, input, patch)
                                .await?;
                            self.settle_terminal(task).await;
                            return Ok(TurnFlow::Ended);
                        }
                        TurnGrade::None => {}
                    }
                }
                (
                    TaskInput::Result { valid },
                    TaskPatch {
                        result: Some(result.clone()),
                        failure_message: if valid {
                            None
                        } else {
                            self.schema_failure(turn, result)
                        },
                        ended: true,
                        ..TaskPatch::default()
                    },
                )
            }
            Terminal::Blocked(blocked) => (
                TaskInput::Blocked,
                TaskPatch {
                    blocked: Some(json!({"reason": "awaiting_input", "details": blocked.details})),
                    ended: true,
                    ..TaskPatch::default()
                },
            ),
            // An agent stopped by its model budget reports `budget` (§8.6);
            // every other failure is the agent's own error. Its message is
            // the turn's failure message either way.
            Terminal::Failed { message, reason } => (
                match reason {
                    Some(FailureReason::Budget) => TaskInput::BudgetExceeded,
                    _ => TaskInput::AgentFailed,
                },
                TaskPatch {
                    failure_message: (!message.is_empty())
                        .then(|| crate::redact::failure_message(message)),
                    ended: true,
                    ..TaskPatch::default()
                },
            ),
            // Every cancel this supervisor asks for ends the turn itself
            // (`cancel_turn`); a stream that ends `canceled` without one is
            // the agent's own doing, which fails the turn, as for a task.
            Terminal::Canceled => (
                TaskInput::AgentFailed,
                TaskPatch {
                    failure_message: Some("the agent canceled the turn unasked".to_owned()),
                    ended: true,
                    ..TaskPatch::default()
                },
            ),
        };
        if over_budget || !matches!(terminal, Terminal::Result(_)) {
            if crate::session::jobs::is_job_turn(turn) {
                // A completion turn that ends without a result, or whose
                // result is over budget, must not be re-queued at once: its
                // batch is refused and retried only by an explicit
                // authorized admission.
                self.refuse_job_claims(task, "the completion turn ended without a result")
                    .await;
            } else {
                self.release_job_claims(task).await;
            }
        }
        // A blocked turn is `needs_review` with the awaiting-input reason the
        // spec fixes (§11a.3), whatever reason the agent reported.
        if matches!(terminal, Terminal::Blocked(_)) {
            self.force_needs_review(task, turn, events, patch).await?;
        } else {
            self.transition_turn(task, turn, events, input, patch)
                .await?;
        }
        if let Terminal::Failed { message, .. } = &terminal
            && crate::swarm::machine::is_quota_exhausted_error(message)
            && let (Some(swarm_id), Some(alias)) = (
                self.row.swarm_id.as_deref(),
                self.row.swarm_alias.as_deref(),
            )
        {
            crate::swarm::machine::record_agent_quota_exhausted(
                &self.deps,
                swarm_id,
                &self.row.agent,
                alias,
            )
            .await;
        }
        self.settle_terminal(task).await;
        Ok(TurnFlow::Ended)
    }
    /// Grades a turn's schema-valid result and applies the outcome loop (§6.4).
    ///
    /// A turn always retries in its own pod: the session shares it across
    /// turns, so a follow-up task would start cold.
    async fn grade_turn(
        &self,
        task: &TaskId,
        turn: &tasks::TaskRow,
        result: &Value,
    ) -> Result<TurnGrade, SupError> {
        if crate::outcome::resolved_of(turn).is_none() {
            return Ok(TurnGrade::None);
        }
        let heart = crate::outcome::Heart::Session {
            session: self.session().map_err(SupError::Other)?,
            owner: self.row.lease_owner.clone().unwrap_or_default(),
        };
        let verdict = crate::outcome::judge(&self.deps, turn, result, &heart).await;
        if matches!(verdict, crate::outcome::Verdict::Canceled) {
            return Ok(TurnGrade::Canceled);
        }
        if let crate::outcome::Verdict::RetrySamePod { feedback } = &verdict {
            crate::outcome::store_feedback(&self.deps, task, feedback).await?;
            return Ok(TurnGrade::Retry);
        }
        let edge = crate::outcome::terminal_edge(&verdict, result.clone()).ok_or_else(|| {
            SupError::Other("a session turn never retries in a follow-up".to_owned())
        })?;
        Ok(TurnGrade::Edge(Box::new(edge)))
    }

    /// Writes `needs_review` with `blocked.reason = "awaiting_input"` (§11a.3).
    async fn force_needs_review(
        &self,
        task: &TaskId,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
        patch: TaskPatch,
    ) -> Result<(), SupError> {
        self.transition_turn(task, turn, events, TaskInput::Blocked, patch)
            .await
    }

    /// Cancels the turn's task and ends it `canceled` or `timed_out`.
    async fn cancel_turn(
        &self,
        client: &A2aClient,
        task: &TaskId,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
        deadline: bool,
    ) -> Result<(), SupError> {
        if let Some(task) = &turn.a2a_task_id {
            let _ = client.cancel(task).await;
        }
        let ends = next_state(turn.state, TaskInput::Cancel { deadline })
            .map_err(|e| SupError::Other(e.to_string()))?
            .0
            .is_terminal();
        // A user's or a cascade's cancel names its reason on the turn, as it
        // does on a task (§8.5).
        let failure_message = if deadline {
            None
        } else {
            self.turn_cancel_message(task).await?
        };
        self.transition_turn(
            task,
            turn,
            events,
            TaskInput::Cancel { deadline },
            TaskPatch {
                ended: ends,
                failure_message: failure_message.clone(),
                ..TaskPatch::default()
            },
        )
        .await?;
        if !turn.state.is_terminal() {
            self.transition_turn(
                task,
                turn,
                events,
                TaskInput::CancelDone { deadline },
                TaskPatch {
                    ended: true,
                    failure_message,
                    ..TaskPatch::default()
                },
            )
            .await?;
        }
        self.release_job_claims(task).await;
        self.settle_terminal(task).await;
        Ok(())
    }

    /// The reason a cancel of this turn recorded, when a caller or a cascade
    /// asked for it (§8.5).
    async fn turn_cancel_message(&self, task: &TaskId) -> Result<Option<String>, SupError> {
        let mut tx = self.deps.store.engine_tx().await?;
        let message = tasks::cancel_message(&mut tx, task).await?;
        tx.commit().await?;
        Ok(message)
    }

    /// Applies one edge of the task state machine to a turn.
    async fn transition_turn(
        &self,
        task: &TaskId,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
        input: TaskInput,
        patch: TaskPatch,
    ) -> Result<(), SupError> {
        let (to, reason) =
            next_state(turn.state, input).map_err(|err| SupError::Other(err.to_string()))?;
        let ends = patch.ended;
        let mut tx = self.deps.store.engine_tx().await?;
        if ends {
            let session = self.session().map_err(SupError::Other)?;
            sessions::touch(&mut tx, &session).await?;
        }
        let transitioned = tasks::transition(
            &mut tx,
            task,
            turn.state,
            to,
            reason,
            patch,
            events.state(to, reason),
            &events.state_subject(),
        )
        .await?;
        tx.commit().await?;
        if to == TaskState::Succeeded {
            self.retry.turn_succeeded();
        }
        crate::completion::settle_admitted_calls(&self.deps, &transitioned.admitted_calls).await;
        turn.state = to;
        Ok(())
    }

    /// Ends `task` terminally after a deterministic data error without writing
    /// any rejected result payload or database message. Checks active lease
    /// ownership inside the same transaction and preserves error classification
    /// so callers can distinguish temporary failures from data errors.
    async fn fail_turn_id_data_error(
        &self,
        task: &TaskId,
        err: &daimyo_store::DataError,
    ) -> Result<bool, SupError> {
        let session = self.session().map_err(SupError::Other)?;
        let message = err.safe_message();
        let mut tx = self.deps.store.engine_tx().await?;
        sessions::lock_state(&mut tx, &session).await?;
        let Some(row) = sessions::get(&mut tx, &session).await? else {
            return Ok(false);
        };
        if !owns_hot_lease(&self.deps, &row) {
            return Ok(false);
        }
        let current = tasks::get(&mut tx, task).await?;
        if let Some(current) = current
            && !current.state.is_terminal()
        {
            sessions::touch(&mut tx, &session).await?;
            let admitted = fail_turn_row(&mut tx, &current, &message).await?;
            tx.commit().await?;
            crate::completion::settle_admitted_calls(&self.deps, &admitted).await;
            if crate::session::jobs::is_job_turn(&current) {
                self.refuse_job_claims(task, "the turn failed on rejected session data")
                    .await;
            } else {
                self.release_job_claims(task).await;
            }
            self.settle_terminal(task).await;
        }
        Ok(true)
    }

    /// Relays one progress event onto the turn's task.
    async fn relay(
        &self,
        task: &TaskId,
        events: &TaskEvents,
        data: &Value,
    ) -> Result<(), SupError> {
        let mut tx = self.deps.store.engine_tx().await?;
        if data.get("type").and_then(Value::as_str) == Some("checkpoint")
            && data.get("label").and_then(Value::as_str) == Some("steer_delivered")
            && let Some(message_id) = data
                .get("state")
                .and_then(|s| s.get("messageId"))
                .and_then(Value::as_str)
        {
            let session = self.session().map_err(SupError::Other)?;
            if session_steers::mark_delivered(&mut tx, &session, message_id).await? {
                let turn_num = tasks::get(&mut tx, task).await?.and_then(|row| row.turn);
                self.append_steer_delivered(&mut tx, &session, task.as_str(), turn_num, message_id)
                    .await?;
            }
        }
        let event = events.progress(data);
        daimyo_store::task_events::append_progress(&mut tx, task, event, &events.event_subject())
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn append_steer_delivered(
        &self,
        conn: &mut sqlx::PgConnection,
        session: &SessionId,
        task: &str,
        turn: Option<i32>,
        message_id: &str,
    ) -> Result<(), SupError> {
        let org = self.org().map_err(SupError::Other)?;
        let project = self.project().map_err(SupError::Other)?;
        let agent = self.agent().map_err(SupError::Other)?;
        sessions::append_event(
            conn,
            session,
            CloudEvent::new(
                source(&org, &project),
                session_resource(&agent, session),
                SESSION_V1,
                0,
                json!({
                    "session": session.to_string(),
                    "task": task,
                    "turn": turn,
                    "messageId": message_id,
                    "action": "steer_delivered",
                }),
            ),
            Some(&session_subject(&org, &project, &agent, session)),
        )
        .await?;
        Ok(())
    }

    async fn dispatch_steers(
        &self,
        client: &A2aClient,
        turn: &tasks::TaskRow,
    ) -> Result<(), SupError> {
        let session = self.session().map_err(SupError::Other)?;
        let mut conn = self.deps.store.engine_conn().await?;
        let steers = session_steers::for_turn(&mut conn, &session, &turn.id).await?;
        drop(conn);
        for steer in steers.into_iter().filter(|s| s.state == "pending") {
            let result: Result<Value, _> = client
                .call(
                    "daimyo/steer",
                    &json!({
                        "taskId": steer.runner_task_id, "messageId": steer.message_id,
                        "operation": turn.operation, "input": steer.input,
                    }),
                )
                .await;
            match result {
                Ok(result)
                    if matches!(
                        result.get("state").and_then(Value::as_str),
                        Some("queued" | "delivered")
                    ) =>
                {
                    if result.get("state").and_then(Value::as_str) == Some("delivered") {
                        let mut tx = self.deps.store.engine_tx().await?;
                        if session_steers::mark_delivered(&mut tx, &session, &steer.message_id)
                            .await?
                        {
                            self.append_steer_delivered(
                                &mut tx,
                                &session,
                                &turn.id,
                                turn.turn,
                                &steer.message_id,
                            )
                            .await?;
                        }
                        tx.commit().await?;
                    } else {
                        let mut conn = self.deps.store.engine_conn().await?;
                        session_steers::mark_queued(&mut conn, &session, &steer.message_id).await?;
                    }
                }
                Err(daimyo_a2a::A2aError::Rpc {
                    code: -32003..=-32001,
                    ..
                }) => {
                    self.fallback_steers(&turn.id, Some(&steer.message_id))
                        .await?;
                }
                Err(error) => warn!(error = %error, "steer delivery will be retried"),
                Ok(_) => return Err(SupError::Other("invalid steer response".to_owned())),
            }
        }
        Ok(())
    }

    async fn recover_steers(&self) -> Result<(), SupError> {
        let session = self.session().map_err(SupError::Other)?;
        let mut conn = self.deps.store.engine_conn().await?;
        let steers = session_steers::for_session(&mut conn, &session).await?;
        for steer in steers {
            let id: TaskId = steer
                .task_id
                .parse()
                .map_err(|e: daimyo_types::ids::IdError| SupError::Other(e.to_string()))?;
            let task = tasks::get(&mut conn, &id).await?;
            if task.as_ref().is_none_or(|task| task.state.is_terminal()) {
                drop(conn);
                self.fallback_steers(&steer.task_id, None).await?;
                conn = self.deps.store.engine_conn().await?;
            }
        }
        Ok(())
    }

    async fn fallback_steers(&self, task: &str, only: Option<&str>) -> Result<(), SupError> {
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        sessions::lock_state(&mut tx, &session).await?;
        let row = sessions::get(&mut tx, &session)
            .await?
            .ok_or_else(|| SupError::Other(format!("session {session} disappeared")))?;
        let original_turn = match task.parse::<TaskId>() {
            Ok(id) => tasks::get(&mut tx, &id).await?.and_then(|row| row.turn),
            Err(_) => None,
        };
        let org = self.org().map_err(SupError::Other)?;
        let project = self.project().map_err(SupError::Other)?;
        let agent = self.agent().map_err(SupError::Other)?;
        for steer in session_steers::lock_for_turn(&mut tx, &session, task).await? {
            if only.is_some_and(|id| id != steer.message_id) {
                continue;
            }
            let admission: super::SteerAdmission = serde_json::from_value(steer.principal.clone())
                .map_err(|e| SupError::Other(format!("invalid steer admission: {e}")))?;
            let principal = admission.principal;
            let trigger = serde_json::from_value(steer.trigger.clone())
                .map_err(|e| SupError::Other(format!("invalid steer trigger: {e}")))?;
            let parent = admission.parent_task;
            let fallback = super::queue_turn_inner(
                &self.deps,
                &mut tx,
                &principal,
                &row,
                &steer.input,
                false,
                &steer.idempotency_key,
                trigger,
                &[],
                None,
                Some(parent),
                0,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .map_err(|e| SupError::Other(format!("steer fallback admission: {e:?}")))?;
            session_steers::claim_fallback(
                &mut tx,
                &session,
                &steer.message_id,
                fallback.task.id.as_str(),
            )
            .await?;
            sessions::append_event(
                &mut tx,
                &session,
                CloudEvent::new(
                    source(&org, &project),
                    session_resource(&agent, &session),
                    SESSION_V1,
                    0,
                    json!({
                        "session": session.to_string(),
                        "task": task,
                        "turn": original_turn,
                        "messageId": steer.message_id,
                        "fallbackTask": fallback.task.id.to_string(),
                        "fallbackTurn": fallback.turn,
                        "input": steer.input,
                        "action": "steer_fallback",
                    }),
                ),
                Some(&session_subject(&org, &project, &agent, &session)),
            )
            .await?;
            crate::audit::append_in(&mut tx, &crate::audit::AuditRecord {
                org: org.clone(), principal: principal.sub(), act: daimyo_authz::act_chain(&principal),
                action: "session::steer_fallback".to_owned(), resource: format!("agents/{}/sessions/{session}", row.agent),
                decision: crate::audit::Decision::Allow, policy_ids: Vec::new(), request_id: None,
                detail: json!({"messageId": steer.message_id, "task": fallback.task.id.to_string()}),
            }).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Records the agent-side task id, so an interrupt can cancel it.
    async fn note_a2a_task(&self, task: &TaskId, a2a_task_id: &str) -> Result<(), SupError> {
        let mut tx = self.deps.store.engine_tx().await?;
        sqlx::query(
            "UPDATE tasks SET a2a_task_id = $2, \
             backend_handle = jsonb_set(backend_handle, '{durable_resume_pending}', 'false'::jsonb), \
             updated_at = now() WHERE id = $1",
        )
        .bind(task.as_str())
        .bind(&*daimyo_store::jsonb::text(a2a_task_id))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        debug!(task_id = %task, a2a_task_id, "the agent accepted the turn");
        Ok(())
    }

    /// Keeps the agent's latest checkpoint for the next resume (§11a.4).
    async fn note_checkpoint(&self, label: &str, state: &Value) -> Result<(), SupError> {
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        sessions::set_checkpoint(&mut tx, &session, &json!({"label": label, "state": state}))
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Whether the caller asked this turn to stop.
    async fn turn_canceled(&self, task: &TaskId) -> Result<bool, SupError> {
        let mut tx = self.deps.store.engine_tx().await?;
        let requested = tasks::cancel_requested(&mut tx, task).await?;
        tx.commit().await?;
        Ok(requested)
    }

    /// The model spend against the session's grants so far (X5).
    ///
    /// The grants live under the session's own workload identity, not the
    /// turn's: one set covers the whole hot period.
    async fn turn_spent(&self) -> f64 {
        let Ok(session) = self.session() else {
            return 0.0;
        };
        let grants_workload = Workload::Session(session);
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return 0.0;
        };
        let Ok(grants) = daimyo_store::grants::list_unrevoked_for(&mut tx, &grants_workload).await
        else {
            return 0.0;
        };
        let mut spent = 0.0;
        for grant in &grants {
            if grant.kind == "model"
                && let Some(key) = &grant.external_ref
                && let Ok(amount) = self.deps.broker.models().spend(key).await
            {
                spent += amount.unwrap_or(0.0);
            }
        }
        spent
    }

    /// Whether new parent model work may start inside the session budget,
    /// for a turn admitted at `admitted`.
    ///
    /// Native children are capped by the provider identity. A spend reading
    /// that fails is retried for [`SPEND_READING_GRACE`] after admission and
    /// fails closed after that ([`budget_gate`]).
    async fn background_budget_gate(
        &self,
        admitted: DateTime<Utc>,
    ) -> Result<BudgetGate, SupError> {
        if !crate::session::jobs::opted_in(&self.compiled.config_contents) {
            return Ok(BudgetGate::Open);
        }
        let session = self.session()?;
        let reading =
            crate::completion::refresh_background_session_spend(&self.deps, &session).await;
        // Gate directly on the session's `session-bg:<id>` Budget resource when
        // present (0.2 #9, review 4.1 & 5.2).
        let org = self.org()?;
        let bg_budget = {
            let mut conn = self.deps.store.engine_conn().await?;
            if let Ok(Some((_, _, Some(bg_id)))) =
                daimyo_store::budgets::get_session_accounting(&mut conn, &session).await
            {
                daimyo_store::budgets::get(&mut conn, org.as_str(), &bg_id).await?
            } else {
                None
            }
        };
        if let Some(bg) = bg_budget {
            if !bg.enabled {
                return Ok(BudgetGate::Spent);
            }
            let effective_limit =
                daimyo_types::budget::microusd_to_usd_f64(bg.limit_microusd.max(0));
            return match reading {
                Ok(spent) => {
                    let spent_micro =
                        daimyo_types::budget::usd_f64_to_microusd(spent.max(0.0)).unwrap_or(0);
                    let effective_spent = bg
                        .settled_microusd
                        .max(bg.provider_spend_microusd)
                        .max(spent_micro);
                    if effective_spent < bg.limit_microusd {
                        Ok(BudgetGate::Open)
                    } else {
                        Ok(BudgetGate::Spent)
                    }
                }
                Err(error) => Ok(budget_gate(
                    Err(error),
                    effective_limit,
                    Utc::now() - admitted,
                )),
            };
        }
        let Some(budget) =
            crate::completion::background_session_budget(&self.deps, &session).await?
        else {
            return Ok(BudgetGate::Open);
        };
        Ok(budget_gate(reading, budget, Utc::now() - admitted))
    }

    /// The model grant's `budgetUsd`, the per-turn cap (X5).
    fn turn_budget(&self) -> Option<f64> {
        self.compiled
            .grants
            .iter()
            .find_map(|grant| grant.model.as_ref().and_then(|model| model.budget_usd))
    }

    /// Whether the result satisfies the turn operation's output schema.
    fn result_valid(&self, turn: &tasks::TaskRow, result: &Value) -> bool {
        let Ok(operation) = turn.operation.parse::<OperationName>() else {
            return false;
        };
        let Some(operation) = self
            .compiled
            .operations
            .iter()
            .find(|op| op.name == operation)
        else {
            return false;
        };
        jsonschema::validate(&operation.output_schema, result).is_ok()
    }

    /// The message of a turn result that breaks the output schema (§8.6).
    fn schema_failure(&self, turn: &tasks::TaskRow, result: &Value) -> Option<String> {
        let operation = turn.operation.parse::<OperationName>().ok()?;
        let operation = self
            .compiled
            .operations
            .iter()
            .find(|op| op.name == operation)?;
        crate::completion::schema_failure(&operation.output_schema, result)
    }

    /// The message the agent receives, with the session object (§11a.4).
    async fn turn_message(
        &self,
        turn: &tasks::TaskRow,
        resumed: bool,
    ) -> Result<TaskMessage, SupError> {
        let session = self.session().map_err(SupError::Other)?;
        let resume = if turn.state == TaskState::Running && resume_pending(turn) {
            match &self.resume {
                Some(resume) => Some(resume.clone()),
                None => {
                    let manifest = self.journal_manifest().await?;
                    match self.resume_context(turn, manifest.as_ref()).await? {
                        Some(resume) => Some(resume),
                        None => return Err(SupError::Other(UNRESUMABLE.to_owned())),
                    }
                }
            }
        } else {
            None
        };
        let resumed = resumed || resume.is_some();
        // A turn with a context policy (D9) is delivered as resumed with the
        // transcript cut at it: the agent seeds its conversation from that
        // instead of the one it holds.
        let resumed = self.apply_context_policy(turn).await? || resumed;
        let mut context = TaskContext {
            id: turn.task_id().map_err(|e| SupError::Other(e.to_string()))?,
            org: self.org().map_err(SupError::Other)?,
            project: self.project().map_err(SupError::Other)?,
            agent: self.agent().map_err(SupError::Other)?,
            revision: self.revision().map_err(SupError::Other)?,
            config_version: self.compiled.config_version(),
            deadline: turn.deadline,
            trigger: serde_json::from_value(turn.trigger.clone()).unwrap_or_else(|_| {
                daimyo_types::task::TriggerInfo::new(
                    daimyo_types::task::TriggerKind::Api,
                    turn.principal.clone(),
                )
            }),
            session: Some(SessionContext {
                id: session.clone(),
                turn: self.turn_number(turn).await?,
                resumed,
                checkpoint: self.checkpoint(),
                history: if resumed {
                    Some(self.history().await?)
                } else {
                    None
                },
                background_jobs: None,
            }),
            resume,
            model: turn.model.clone(),
            reasoning_effort: turn.reasoning_effort.clone(),
            attribution: std::collections::BTreeMap::new(),
        };
        if let Some(session_context) = context.session.as_mut() {
            let mut tx = self.deps.store.engine_tx().await?;
            crate::session::jobs::attach_context_sup(
                &self.deps,
                &mut tx,
                &session,
                turn,
                session_context,
                self.deliveries_enabled(),
            )
            .await?;
            if let Some(swarm_id_raw) = self.row.swarm_id.as_deref() {
                match swarm_id_raw.parse::<daimyo_types::ids::SwarmId>() {
                    Ok(swarm_id) => match daimyo_store::swarms::get(&mut tx, &swarm_id).await {
                        Ok(Some(swarm)) => {
                            let (mut attrs, dropped) =
                                daimyo_types::contract::extract_attribution(&swarm.metadata);
                            if dropped > 0 {
                                warn!(
                                    swarm_id = %swarm_id,
                                    dropped,
                                    "dropped invalid or reserved entries in swarm metadata.attribution"
                                );
                            }
                            attrs.insert("daimyo.swarm.id".to_owned(), swarm_id.to_string());
                            if let Some(alias) = self.row.swarm_alias.as_deref() {
                                attrs.insert("daimyo.swarm.alias".to_owned(), alias.to_owned());
                                let role = daimyo_types::swarm::role_of_alias(alias);
                                if !role.is_empty() {
                                    attrs.insert("daimyo.swarm.role".to_owned(), role.to_owned());
                                }
                            }
                            context.attribution = attrs;
                        }
                        Ok(None) => {
                            warn!(
                                swarm_id = %swarm_id,
                                "swarm row missing when attaching turn span attribution"
                            );
                        }
                        Err(err) => {
                            warn!(
                                swarm_id = %swarm_id,
                                error = %err,
                                "failed to load swarm metadata for turn span attribution"
                            );
                        }
                    },
                    Err(err) => {
                        warn!(
                            swarm_id = swarm_id_raw,
                            error = %err,
                            "invalid swarm_id on session row when attaching turn span attribution"
                        );
                    }
                }
            }
            tx.commit().await?;
        }
        Ok(TaskMessage {
            operation: turn
                .operation
                .parse()
                .map_err(|e: daimyo_types::ids::IdError| SupError::Other(e.to_string()))?,
            input: turn.input.clone(),
            task: context,
        })
    }

    /// Applies `turn`'s context policy, once: `isolated` cuts the
    /// conversation at the turn, `compact` cuts it and keeps a bounded
    /// digest of what the agent saw. Returns whether the turn carries one.
    async fn apply_context_policy(&self, turn: &tasks::TaskRow) -> Result<bool, SupError> {
        let mut tx = self.deps.store.engine_tx().await?;
        let policy: Option<String> =
            sqlx::query_scalar("SELECT context_policy FROM tasks WHERE id = $1")
                .bind(&turn.id)
                .fetch_optional(&mut *tx)
                .await?
                .flatten();
        let Some(policy) = policy
            .as_deref()
            .and_then(crate::session::context::Policy::parse)
        else {
            return Ok(false);
        };
        let number = self.turn_number(turn).await?;
        let floor: Option<i32> =
            sqlx::query_scalar("SELECT context_floor FROM sessions WHERE id = $1 FOR UPDATE")
                .bind(&self.row.id)
                .fetch_one(&mut *tx)
                .await?;
        if floor == i32::try_from(number).ok() {
            // Already cut for this turn (a redelivery): keep the same cut.
            return Ok(true);
        }
        let digest = match policy {
            crate::session::context::Policy::Isolated => None,
            crate::session::context::Policy::Compact => {
                let seen = self.history().await?;
                Some(daimyo_store::jsonb::encode(
                    &crate::session::context::digest(&seen, number),
                )?)
            }
        };
        sqlx::query("UPDATE sessions SET context_floor = $2, context_digest = $3 WHERE id = $1")
            .bind(&self.row.id)
            .bind(i32::try_from(number).unwrap_or(i32::MAX))
            .bind(digest)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    /// The turn number stored on the turn task (§11a.7).
    ///
    /// A turn queued before the number was stored falls back to its
    /// position, so a supervisor running through a migration still numbers
    /// the turn it was handed.
    async fn turn_number(&self, turn: &tasks::TaskRow) -> Result<u32, SupError> {
        if let Some(stored) = turn.turn {
            return Ok(u32::try_from(stored).unwrap_or(0));
        }
        let mut tx = self.deps.store.engine_tx().await?;
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM tasks WHERE session_id = $1 AND created_at <= $2",
        )
        .bind(self.session()?.as_str())
        .bind(turn.created_at)
        .fetch_one(&mut *tx)
        .await?;
        let offset = self
            .row
            .forked_from
            .as_ref()
            .and(self.row.forked_at_turn)
            .unwrap_or(0)
            .max(0) as u32;
        Ok(u32::try_from(count).unwrap_or(1) + offset)
    }

    /// The transcript, oldest turns dropped until it fits 256 KiB (§11a.4).
    ///
    /// A turn the agent finished — `succeeded` or `needs_review` — is what
    /// the transcript carries; a turn that ended `failed`, `lost` or
    /// `canceled` before a result, or that is still queued, is not a turn
    /// the agent saw and is left out (§11a.7). A forked session replays its
    /// whole lineage, oldest ancestor first, not only its immediate parent.
    async fn history(&self) -> Result<Vec<SessionHistoryEntry>, SupError> {
        let session = self.session()?;
        let mut tx = self.deps.store.engine_tx().await?;
        let rows = sqlx::query!(
            r#"WITH RECURSIVE lineage AS (
                   SELECT id, forked_from, forked_at_turn,
                          NULL::integer AS child_at_turn, 0 AS depth
                   FROM sessions WHERE id = $1
                   UNION ALL
                   SELECT parent.id, parent.forked_from, parent.forked_at_turn,
                          lineage.forked_at_turn, lineage.depth + 1
                   FROM sessions parent
                   JOIN lineage ON parent.id = lineage.forked_from
               )
               SELECT tasks.id, tasks.turn, tasks.input, tasks.result, tasks.trigger
               FROM lineage
               JOIN tasks ON tasks.session_id = lineage.id
               WHERE tasks.superseded_at IS NULL
                 AND tasks.state IN ('succeeded', 'needs_review')
                 AND (lineage.child_at_turn IS NULL
                      OR tasks.turn <= lineage.child_at_turn)
               ORDER BY lineage.depth DESC, tasks.turn"#,
            session.as_str(),
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut entries = Vec::new();
        for row in &rows {
            let turn = u32::try_from(row.turn.unwrap_or(0)).unwrap_or(0);
            let provenance =
                serde_json::from_value::<daimyo_types::task::TriggerInfo>(row.trigger.clone())
                    .ok()
                    .filter(|trigger| trigger.kind == daimyo_types::task::TriggerKind::Job)
                    .map(|_| daimyo_types::jobs::SessionHistoryProvenance {
                        origin: daimyo_types::jobs::SessionTurnOrigin::Job,
                        task: row.id.clone(),
                        job_ids: row
                            .input
                            .get("jobIds")
                            .and_then(|ids| ids.as_array())
                            .map(|ids| {
                                ids.iter()
                                    .filter_map(|id| id.as_str().map(str::to_owned))
                                    .collect()
                            })
                            .unwrap_or_default(),
                    });
            entries.push(SessionHistoryEntry {
                turn,
                role: SessionRole::User,
                input: Some(row.input.clone()),
                result: None,
                provenance,
            });
            if let Some(result) = &row.result {
                entries.push(SessionHistoryEntry {
                    turn,
                    role: SessionRole::Agent,
                    input: None,
                    result: Some(result.clone()),
                    provenance: None,
                });
            }
        }
        // A context policy (D9) cut the conversation: rebuild from the cut.
        let (floor, digest): (Option<i32>, Option<Value>) =
            sqlx::query_as("SELECT context_floor, context_digest FROM sessions WHERE id = $1")
                .bind(session.as_str())
                .fetch_one(&mut *tx)
                .await?;
        let mut entries = crate::session::context::cut(
            entries,
            floor.and_then(|f| u32::try_from(f).ok()),
            digest.and_then(|d| serde_json::from_value(d).ok()),
        );
        while serde_json::to_vec(&entries)
            .map(|bytes| bytes.len())
            .unwrap_or(0)
            > HISTORY_CAP_BYTES
            && !entries.is_empty()
        {
            entries.remove(0);
        }
        Ok(entries)
    }
    /// The checkpoint the row stores, when it has the contract shape.
    fn checkpoint(&self) -> Option<SessionCheckpoint> {
        self.row
            .checkpoint
            .clone()
            .and_then(|value| serde_json::from_value(value).ok())
    }

    /// The journal prefix of this session (§8.7).
    fn journal_prefix(&self) -> String {
        daimyo_archive::journal::session_prefix(&self.row.project, &self.row.agent, &self.row.id)
    }

    /// The session's journal manifest, when it has one.
    async fn journal_manifest(
        &self,
    ) -> Result<Option<daimyo_archive::journal::Manifest>, SupError> {
        let bucket = match self.bucket().await {
            Ok(b) => b,
            Err(err @ SupError::Data(_)) => return Err(err),
            Err(_) => return Ok(None),
        };
        Ok(crate::journal::read_manifest(&self.deps, &bucket, &self.journal_prefix()).await)
    }

    /// Attaches the journal sink to a freshly minted set: session pods
    /// journal continuously (§8.7), so a crash mid-turn and a fork both have
    /// the context. A sink that cannot be built launches the pod without a
    /// journal; the warning names why.
    async fn with_journal_sink(
        &self,
        mut set: MintedSet,
        manifest: &Option<daimyo_archive::journal::Manifest>,
        event_only: bool,
    ) -> Result<MintedSet, SupError> {
        let start_sequence = manifest.as_ref().map_or(1, |m| m.last_sequence + 1);
        let mut tx = match self.deps.store.engine_tx().await.map_err(SupError::from) {
            Ok(tx) => tx,
            Err(err @ SupError::Data(_)) => return Err(err),
            Err(_) => {
                warn!("no session journal sink: the store is unreachable");
                return Ok(set);
            }
        };
        let org = match self.org() {
            Ok(org) => org,
            Err(err) => {
                warn!(error = %err, "no session journal sink: the grant context is unreadable");
                return Ok(set);
            }
        };
        match self
            .deps
            .broker
            .journal_sink(
                &mut tx,
                &org,
                self.journal_prefix(),
                crate::supervisor::JOURNAL_INTERVAL_SECS,
                start_sequence,
                self.resume
                    .as_ref()
                    .map_or_else(Vec::new, |resume| resume.interrupted.clone()),
            )
            .await
        {
            Ok(mut sink) => {
                sink.event_only = event_only;
                set.file = set.file.clone().with_journal(sink);
            }
            Err(err) => {
                let err = SupError::from(err);
                if matches!(err, SupError::Data(_)) {
                    return Err(err);
                }
                warn!(error = %err, "no session journal sink");
            }
        }
        Ok(set)
    }

    async fn snapshot_target(&self) -> Result<Option<SnapshotTarget>, SupError> {
        let Some(key) = &self.row.workspace_ref else {
            return Ok(None);
        };
        if self.deps.archive.is_none() {
            return Ok(None);
        }
        Ok(Some(SnapshotTarget {
            bucket: self.bucket().await?,
            key: key.clone(),
        }))
    }

    /// A queued turn forces a cold/hot cycle rather than vetoing idle cooling.
    /// Retain the lease across both edges and persist retirement before cleanup,
    /// so a replacement supervisor cannot adopt the old revision after a crash.
    async fn cycle_revision(&mut self) -> Result<bool, SupError> {
        self.sync_memory().await;
        let decided_activity = self.row.last_activity_at;
        self.snapshot().await?;
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        sessions::lock_state(&mut tx, &session).await?;
        let current = sessions::get(&mut tx, &session)
            .await?
            .ok_or_else(|| SupError::Other(format!("session {session} is gone")))?;
        if current.state != SessionState::Hot
            || current.lease_owner.as_deref() != Some(self.deps.cfg.replica_id.as_str())
        {
            return Err(SupError::Other(format!(
                "session {session} is no longer held hot"
            )));
        }
        // Workspace PUTs touch activity before writing and validate the handle
        // afterward. A successful write since the snapshot must be saved again.
        if current.last_activity_at > decided_activity {
            return Ok(false);
        }
        sessions::transition(&mut tx, &session, SessionState::Hot, SessionState::Cold).await?;
        sessions::retire_pod(&mut tx, &session).await?;
        self.emit(&mut tx, SessionState::Cold).await?;
        sessions::transition(&mut tx, &session, SessionState::Cold, SessionState::Hot).await?;
        self.emit(&mut tx, SessionState::Hot).await?;
        tx.commit().await?;
        if !self.tear_down().await {
            return Err(SupError::Other(
                "retiring upgraded session pod cleanup failed".to_owned(),
            ));
        }
        self.clear_retiring_pod().await?;
        self.clear_loaded_inputs();
        self.reload().await?;
        Ok(true)
    }

    /// Takes the session cold (§11a.2). Idle expiry and eviction share this
    /// path: snapshot, then re-check pending turns and activity under the
    /// session lock before committing cold and clearing the eviction stamp.
    /// An abort preserves the live pod, including writes made after the
    /// snapshot. The cold commit retains the renewed lease until teardown
    /// and grant revocation finish: a concurrent warm/send may admit hot,
    /// but `claim_hot` cannot launch its replacement during cleanup.
    async fn go_cold(&mut self) -> Result<IdleExit, SupError> {
        let decided_activity = self.row.last_activity_at;
        self.snapshot().await?;
        if self.go_cold_unless_queued(Some(decided_activity)).await? {
            Ok(IdleExit::Cold)
        } else {
            Ok(IdleExit::Pod)
        }
    }

    /// Hands an unstarted turn off from a draining runner (`CODE_RUNNER_DRAINING`,
    /// -32004) to a non-draining runner without burning retry backoff on the
    /// draining handle or losing task ID, execution budget, or lease seniority.
    async fn handle_draining_runner(
        &mut self,
        turn: &tasks::TaskRow,
        message: &str,
        shutdown: &CancellationToken,
    ) -> Result<EnsurePod, SupError> {
        let session = self.session().map_err(SupError::Other)?;
        let task = turn.task_id().map_err(|e| SupError::Other(e.to_string()))?;
        let mut tx = self.deps.store.engine_tx().await?;
        sessions::lock_state(&mut tx, &session).await?;
        let current = tasks::get_for_update(&mut tx, &task)
            .await?
            .ok_or_else(|| {
                SupError::Other(format!("turn {task} disappeared during draining handoff"))
            })?;
        if current.a2a_task_id.is_some() {
            return Err(SupError::Other(format!(
                "runner returned draining ({message}) after turn {task} recorded a2a_task_id"
            )));
        }
        let is_durable_resume = current.state == TaskState::Running && resume_pending(&current);
        if !is_durable_resume {
            if !matches!(
                current.state,
                TaskState::Pending | TaskState::Admitted | TaskState::Starting
            ) {
                return Err(SupError::Other(format!(
                    "runner returned draining ({message}) for turn {task} in state {}",
                    current.state
                )));
            }
            // Return the unstarted turn to `pending` while leaving its lease
            // row (`created_at`, `since`, `priority`, `fairness_key`,
            // `order_key`, `status = 'held'`, `begun_at`), `execution_budget_secs`,
            // `deadline`, `queue_started`, and `queue_credited_at` intact.
            sqlx::query(
                "UPDATE tasks SET state = 'pending', a2a_task_id = NULL, \
                 backend_handle = NULL, updated_at = now() \
                 WHERE id = $1 AND state = $2 AND a2a_task_id IS NULL",
            )
            .bind(&current.id)
            .bind(current.state.to_string())
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        warn!(
            session = %self.row.id,
            task_id = %task,
            durable_resume = is_durable_resume,
            error = %message,
            "session runner is draining; handing unstarted turn off to another runner"
        );
        if !is_durable_resume
            && let Some(handle) = self.row.pod_handle.clone().map(Handle)
            && let Err(snap_err) = self.snapshot().await
        {
            if let SupError::Data(_) = snap_err {
                return Err(snap_err);
            }
            match self.deps.backend.locate(&handle).await {
                Ok(None) => {
                    warn!(
                        session = %self.row.id,
                        error = %snap_err,
                        "draining runner vanished before snapshot; taking lost-pod path"
                    );
                    let resuming = self.note_pod_gone().await?;
                    if !resuming && self.go_cold_unless_queued(None).await? {
                        return Ok(EnsurePod::Done);
                    }
                    self.clear_loaded_inputs();
                    return self.ensure_pod().await;
                }
                _ => {
                    return Err(SupError::Other(format!(
                        "snapshotting draining session before handoff failed: {snap_err}"
                    )));
                }
            }
        }
        self.tear_down().await;
        self.clear_loaded_inputs();
        self.draining_handoffs = self.draining_handoffs.saturating_add(1);
        if self.draining_handoffs >= 3 && self.row.runtime == "molecule" {
            return match self
                .defer_molecule_capacity("molecule runners kept draining on turn delivery")
                .await?
            {
                Some(backoff) => Ok(EnsurePod::CapacityWait(backoff)),
                None => Ok(EnsurePod::Done),
            };
        }
        if self.draining_handoffs >= 2 {
            let lost = self.lost.clone();
            tokio::select! {
                _ = shutdown.cancelled() => {
                    self.release_lease().await;
                    return Ok(EnsurePod::Done);
                }
                _ = lost.cancelled() => {
                    self.check_lease().map_err(SupError::Other)?;
                }
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
        }
        self.ensure_pod().await
    }

    /// Releases an idle Molecule session's runner slot while its next turn
    /// waits in `Standing::Wait`, keeping the session `hot` with
    /// `pod_handle = NULL` (so `count_hot_by_org_runtime` frees the slot and
    /// `place_before_pod` / `ensure_pod` restore with `resumed = true` once a
    /// lease place opens).
    ///
    /// Never gates on `sessions.checkpoint`: Molecule stores exact binary
    /// state in `/work/.daimyo/molecule/turns/<turn>.bin`, so whenever any
    /// completed agent turn exists in the lineage, durable release requires
    /// either a PVC-backed workspace or a successful `save_workspace` snapshot.
    async fn release_slot_while_waiting(
        &mut self,
        turn: &tasks::TaskRow,
    ) -> Result<bool, SupError> {
        if self.row.runtime != "molecule" || !self.idle() || self.row.pod_handle.is_none() {
            return Ok(false);
        }
        if !self.adopt.is_empty() || self.resume_turn.is_some() {
            return Ok(false);
        }
        if self
            .slot_release_retry_after
            .is_some_and(|at| Instant::now() < at)
        {
            return Ok(false);
        }
        let session = self.session()?;
        let turn_id = turn.task_id().map_err(|e| e.to_string())?;
        let decided_activity = self.row.last_activity_at;
        let expected_pod_handle = self
            .row
            .pod_handle
            .clone()
            .expect("checked pod_handle.is_some()");

        // Read-only pre-check before running any snapshot I/O.
        let (eligible, has_completed_agent_turn) = {
            let mut tx = self.deps.store.engine_tx().await?;
            let res = self
                .waiting_slot_release_eligible(
                    &mut tx,
                    &session,
                    &turn_id,
                    decided_activity,
                    &expected_pod_handle,
                    None,
                    false,
                )
                .await?;
            tx.rollback().await.ok();
            res
        };
        if !eligible {
            return Ok(false);
        }

        let durable_snapshot_saved = match self.snapshot_for_slot_release().await {
            Ok(saved) => saved,
            Err(err @ SupError::Data(_)) => return Err(err),
            Err(err) => {
                warn!(
                    %session,
                    task_id = %turn_id,
                    error = %err,
                    "snapshotting idle waiting molecule session failed; keeping runner slot pinned"
                );
                self.slot_release_retry_after = Some(Instant::now() + self.deps.cfg.lease_renew);
                return Ok(false);
            }
        };
        if has_completed_agent_turn && !durable_snapshot_saved {
            warn!(
                %session,
                task_id = %turn_id,
                "no durable workspace snapshot backend available for waiting molecule session with completed turns; keeping runner slot pinned"
            );
            self.slot_release_retry_after = Some(Instant::now() + self.deps.cfg.lease_renew);
            return Ok(false);
        }

        // Fenced re-check and retirement under global lock order:
        // session -> task -> lease.
        let mut tx = self.deps.store.engine_tx().await?;
        sessions::lock_state(&mut tx, &session).await?;
        let (still_eligible, _) = self
            .waiting_slot_release_eligible(
                &mut tx,
                &session,
                &turn_id,
                decided_activity,
                &expected_pod_handle,
                Some(durable_snapshot_saved),
                true,
            )
            .await?;
        if !still_eligible {
            tx.rollback().await.ok();
            return Ok(false);
        }
        sessions::retire_pod(&mut tx, &session).await?;
        let detached_at = self.row.workspace_pvc.is_some().then(Utc::now);
        if let Some(at) = detached_at {
            sessions::mark_workspace_pvc_detached(&mut tx, &session, at).await?;
        }
        tx.commit().await?;

        self.slot_release_retry_after = None;
        self.clear_loaded_inputs();
        if let Some(at) = detached_at {
            self.row.workspace_pvc_detached_at = Some(at);
        }
        if !self.tear_down().await {
            return Err(SupError::Other(format!(
                "session {session} retiring waiting molecule runner cleanup failed"
            )));
        }
        if let Err(err) = self.clear_retiring_pod().await {
            warn!(%session, error = %err, "completing retiring waiting molecule runner cleanup failed");
        }
        Ok(true)
    }

    /// Saves the workspace and reports whether durable state is guaranteed
    /// (`true` for PVC-backed workspaces or an uploaded snapshot object).
    async fn snapshot_for_slot_release(&mut self) -> Result<bool, SupError> {
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return Ok(false);
        };
        if self.row.workspace_pvc.is_some() {
            self.sync_memory().await;
            return Ok(true);
        }
        match save_workspace(&self.deps, &self.row, &handle).await? {
            Some((key, seq)) => {
                self.row.workspace_ref = Some(key);
                self.row.snapshot_seq = seq;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Checks every invariant required to release an idle Molecule runner slot
    /// while `turn_id` waits for its lease place. Returns
    /// `(eligible, has_completed_agent_turn)`.
    #[allow(clippy::too_many_arguments)]
    async fn waiting_slot_release_eligible(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        session: &SessionId,
        turn_id: &TaskId,
        decided_activity: DateTime<Utc>,
        expected_pod_handle: &Value,
        durable_snapshot_saved: Option<bool>,
        lock_rows: bool,
    ) -> Result<(bool, bool), SupError> {
        type SessionSlotRow = (
            String,
            Option<String>,
            String,
            i64,
            DateTime<Utc>,
            Option<Value>,
            DateTime<Utc>,
        );
        let session_row: Option<SessionSlotRow> = sqlx::query_as(
            "SELECT state, lease_owner, runtime, idle_ttl_s, last_activity_at, pod_handle, now()
             FROM sessions WHERE id = $1",
        )
        .bind(session.as_str())
        .fetch_optional(&mut **tx)
        .await?;
        let Some((state, lease_owner, runtime, idle_ttl_s, last_activity_at, pod_handle, db_now)) =
            session_row
        else {
            return Ok((false, false));
        };
        if state != SessionState::Hot.as_str()
            || lease_owner.as_deref() != Some(self.deps.cfg.replica_id.as_str())
            || runtime != "molecule"
            || idle_ttl_s <= 0
            || last_activity_at > decided_activity
            || last_activity_at + chrono::Duration::seconds(idle_ttl_s) >= db_now
            || pod_handle.as_ref() != Some(expected_pod_handle)
        {
            return Ok((false, false));
        }
        let waiting_sql = if lock_rows {
            "SELECT t.id
             FROM tasks t
             JOIN leases l ON l.holder_task_id = t.id
             WHERE t.id = $1
               AND t.session_id = $2
               AND t.state = 'pending'
               AND t.ended_at IS NULL
               AND t.a2a_task_id IS NULL
               AND (
                   t.backend_handle IS NULL
                   OR (
                       COALESCE((t.backend_handle->>'durable_resume_pending')::boolean, false) = false
                       AND (
                           NOT (t.backend_handle ? 'message')
                           OR jsonb_typeof(t.backend_handle->'message') = 'null'
                       )
                   )
               )
               AND l.scope_kind = 'group'
               AND l.status = 'waiting'
               AND l.begun_at IS NULL
             FOR UPDATE OF t, l"
        } else {
            "SELECT t.id
             FROM tasks t
             JOIN leases l ON l.holder_task_id = t.id
             WHERE t.id = $1
               AND t.session_id = $2
               AND t.state = 'pending'
               AND t.ended_at IS NULL
               AND t.a2a_task_id IS NULL
               AND (
                   t.backend_handle IS NULL
                   OR (
                       COALESCE((t.backend_handle->>'durable_resume_pending')::boolean, false) = false
                       AND (
                           NOT (t.backend_handle ? 'message')
                           OR jsonb_typeof(t.backend_handle->'message') = 'null'
                       )
                   )
               )
               AND l.scope_kind = 'group'
               AND l.status = 'waiting'
               AND l.begun_at IS NULL"
        };
        let waiting: Option<String> = sqlx::query_scalar(waiting_sql)
            .bind(turn_id.as_str())
            .bind(session.as_str())
            .fetch_optional(&mut **tx)
            .await?;
        if waiting.is_none() {
            return Ok((false, false));
        }
        let has_active_or_resume: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM tasks
                 WHERE session_id = $1
                   AND (
                       state IN ('admitted', 'starting', 'running', 'canceling')
                       OR COALESCE((backend_handle->>'durable_resume_pending')::boolean, false) = true
                   )
             )",
        )
        .bind(session.as_str())
        .fetch_one(&mut **tx)
        .await
        ?;
        if has_active_or_resume || crate::session::jobs::pins_hot(&mut *tx, session).await? {
            return Ok((false, false));
        }
        // Matches `history()`'s lineage query: any completed agent turn means
        // Molecule wrote `/work/.daimyo/molecule/turns/<turn>.bin`, which must
        // be durably saved before releasing the runner slot.
        let has_completed_agent_turn: bool = sqlx::query_scalar(
            "WITH RECURSIVE lineage AS (
                 SELECT id, forked_from, forked_at_turn,
                        NULL::integer AS child_at_turn, 0 AS depth
                 FROM sessions WHERE id = $1
                 UNION ALL
                 SELECT parent.id, parent.forked_from, parent.forked_at_turn,
                        lineage.forked_at_turn, lineage.depth + 1
                 FROM sessions parent
                 JOIN lineage ON parent.id = lineage.forked_from
             )
             SELECT EXISTS (
                 SELECT 1
                 FROM lineage
                 JOIN tasks ON tasks.session_id = lineage.id
                 WHERE tasks.superseded_at IS NULL
                   AND tasks.state IN ('succeeded', 'needs_review')
                   AND (lineage.child_at_turn IS NULL
                        OR tasks.turn <= lineage.child_at_turn)
             )",
        )
        .bind(session.as_str())
        .fetch_one(&mut **tx)
        .await?;
        if let Some(saved) = durable_snapshot_saved
            && has_completed_agent_turn
            && !saved
        {
            return Ok((false, has_completed_agent_turn));
        }
        Ok((true, has_completed_agent_turn))
    }

    /// Packs `/workspace` through the sidecar and records the new object (§11a.2).
    async fn snapshot(&mut self) -> Result<(), SupError> {
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return Ok(());
        };
        if self.row.workspace_pvc.is_some() {
            // PVC-backed workspace survives pod teardown in place; skip S3
            // tar.zst archive upload and only flush memory mounts.
            self.sync_memory().await;
            return Ok(());
        }
        if let Some((key, seq)) = save_workspace(&self.deps, &self.row, &handle).await? {
            self.row.workspace_ref = Some(key);
            self.row.snapshot_seq = seq;
        }
        Ok(())
    }

    /// Syncs the pod's memory mounts now (§11c.3), best effort and metered:
    /// a turn's last writes must reach the store before the next one runs.
    /// A session whose revision declares no mounts, or that has no pod, is a
    /// no-op: its sidecar holds no sync configuration to run.
    async fn sync_memory(&self) {
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return;
        };
        let (Ok(org), Ok(session)) = (self.org(), self.session()) else {
            return;
        };
        if !crate::memory::holds_memory(
            &self.deps,
            &org,
            &self.compiled.memory,
            &Workload::Session(session),
        )
        .await
        {
            return;
        }
        crate::memory::sync_mount(&self.deps, &org, &handle).await;
    }

    /// Finishes the pod and revokes the grants minted for this hot period.
    async fn tear_down(&mut self) -> bool {
        let Ok(session) = self.session() else {
            return false;
        };
        let cleaned = tear_down_pod(&self.deps, &session, self.row.pod_handle.clone()).await;
        self.row.pod_handle = None;
        // Every set of the session is revoked now; none is left to supersede.
        self.grants_set = None;
        self.revoke_superseded_at = None;
        self.sync_grants_to_compiled();
        cleaned
    }

    /// Commit the attempt, event and obsolete delivery/pod removal together.
    /// Recovery of this intent never spends the same pod loss twice.
    async fn prepare_resume(&mut self) -> Result<bool, SupError> {
        let Some(durability) = self.compiled.durability.as_ref().filter(|d| d.resumes()) else {
            return Ok(false);
        };
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        let owner: Option<String> = sqlx::query_scalar(
            "SELECT lease_owner FROM sessions WHERE id = $1 AND state = 'hot' FOR UPDATE",
        )
        .bind(session.as_str())
        .fetch_one(&mut *tx)
        .await?;
        if owner.as_deref() != Some(self.deps.cfg.replica_id.as_str()) {
            return Err(SupError::Other("session resume lease was lost".to_owned()));
        }
        let turns = sessions::turns(&mut tx, &session).await?;
        let Some(turn) = turns
            .into_iter()
            .find(|turn| turn.state == TaskState::Running)
        else {
            return Ok(false);
        };
        if turn.deadline <= Utc::now()
            || turn.resumes_used >= i32::from(durability.max_resumes_or_default())
        {
            return Ok(false);
        }
        let task = turn.task_id().map_err(|e| SupError::Other(e.to_string()))?;
        let events = turn_events(&turn).map_err(SupError::Other)?;
        let used = tasks::bump_resumes(&mut tx, &task).await?;
        let context = daimyo_store::jsonb::encode(&SessionDelivery {
            resumed: true,
            message: None,
            durable_resume_pending: true,
        })?;
        sqlx::query("UPDATE tasks SET a2a_task_id = NULL, backend_handle = $2 WHERE id = $1")
            .bind(task.as_str())
            .bind(context)
            .execute(&mut *tx)
            .await?;
        daimyo_store::task_events::append_progress(
            &mut tx,
            &task,
            events.resumed(used, self.interruption.as_ref()),
            &events.event_subject(),
        )
        .await?;
        sessions::set_pod_handle(&mut tx, &session, None).await?;
        tx.commit().await?;
        if let Some(why) = &self.interruption {
            crate::interruption::log_stored(&task, why);
        }
        self.row.pod_handle = None;
        Ok(true)
    }

    async fn recover_resume(&mut self) -> Result<(), SupError> {
        self.resume_turn = self
            .in_flight_turns()
            .await?
            .into_iter()
            .find(|turn| turn.state == TaskState::Running && resume_pending(turn));
        Ok(())
    }

    /// The recovery point a resumed turn is delivered with (§8.7). `None`
    /// when the journal could not be read: the calls it held are unknown to
    /// the replay guard, so the turn has been ended `lost` instead, exactly
    /// as a task's would be, and must not be delivered again.
    async fn resume_context(
        &self,
        turn: &tasks::TaskRow,
        manifest: Option<&daimyo_archive::journal::Manifest>,
    ) -> Result<Option<TaskResume>, SupError> {
        let interrupted = match manifest {
            Some(manifest) => {
                let bucket = self.bucket().await?;
                let number = self.turn_number(turn).await?;
                match crate::journal::interrupted_calls(&self.deps, &bucket, manifest, Some(number))
                    .await
                {
                    Ok(calls) => calls,
                    Err(reason) => {
                        warn!(session = %self.row.id, task_id = %turn.id, error = %reason, "the journal could not be read; the turn is not resumed");
                        let task = turn.task_id().map_err(|e| e.to_string())?;
                        let mut conn = self
                            .deps
                            .store
                            .engine_conn()
                            .await
                            .map_err(|e| e.to_string())?;
                        let why = crate::interruption::last_resumed(&mut conn, &task)
                            .await
                            .map_err(|e| e.to_string())?;
                        drop(conn);
                        self.lose_turns(
                            std::slice::from_ref(turn),
                            why.as_ref(),
                            Some(UNRESUMABLE),
                        )
                        .await?;
                        return Ok(None);
                    }
                }
            }
            None => Vec::new(),
        };
        Ok(Some(TaskResume {
            last_event: manifest.map_or(0, |manifest| manifest.last_sequence),
            interrupted,
            journal: self.journal_prefix(),
        }))
    }

    /// Ends the turns a vanished pod left in flight and clears the handle (X3).
    ///
    /// Only a turn the dead pod accepted (`a2a_task_id` set, so the agent
    /// opened its stream) is ended `lost`. A turn still `admitted` or
    /// `starting`, or otherwise unacknowledged, never reached an agent: it
    /// goes back to `pending` and is delivered on the relaunched pod. `true`
    /// when nothing is queued behind the loss: the session has nothing to
    /// relaunch a pod for (D-K2-4).
    async fn lose_inflight(&mut self) -> Result<bool, SupError> {
        let turns = self.in_flight_turns().await?;
        for turn in &turns {
            self.fallback_steers(&turn.id, None).await?;
        }
        let (accepted, undelivered): (Vec<_>, Vec<_>) = turns
            .into_iter()
            .partition(|turn| turn.a2a_task_id.is_some());
        self.lose_turns(&accepted, self.interruption.as_ref(), None)
            .await?;
        self.requeue_undelivered(&undelivered).await?;
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        sessions::set_pod_handle(&mut tx, &session, None).await?;
        if let Some(generation) = daimyo_store::sessions::job_generation(&mut tx, &session).await? {
            crate::session::jobs::lose_generation(&mut tx, &self.row, &generation).await?;
        }
        let queued = sessions::next_pending_turn(&mut tx, &session)
            .await?
            .is_some();
        tx.commit().await?;
        self.row.pod_handle = None;
        Ok(!queued)
    }

    /// Puts turns the vanished pod never accepted back in the queue (§8.5).
    ///
    /// The delivery context saved before the send is cleared with the agent
    /// task id, so the relaunch delivers the turn again rather than treating
    /// the unacknowledged attempt as the pod's. This is not a §8.1 edge —
    /// `starting` has none back to `pending` — so the row is updated in
    /// place, and only while it is still the unacknowledged state just read.
    /// Records a single turn's failure on the old pod path, etc.
    async fn requeue_undelivered(&self, turns: &[tasks::TaskRow]) -> Result<(), SupError> {
        if turns.is_empty() {
            return Ok(());
        }
        let mut tx = self.deps.store.engine_tx().await?;
        for turn in turns {
            debug!(task_id = %turn.id, state = %turn.state, "queueing a turn the pod never accepted again");
            sqlx::query(
                "UPDATE tasks SET state = 'pending', a2a_task_id = NULL, \
                 backend_handle = NULL, updated_at = now() \
                 WHERE id = $1 AND state = $2 AND a2a_task_id IS NULL",
            )
            .bind(&turn.id)
            .bind(turn.state.to_string())
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Whether `error` from delivering a turn is the session pod being gone.
    ///
    /// A connection failure to the cached URL is not proof by itself (§8.5).
    /// It is when `locate` then answers none. A locate error leaves the
    /// delivery failure as a supervision error, retried by the next holder.
    async fn delivery_pod_gone(&self, error: &str) -> Result<bool, SupError> {
        if !delivery_unreachable(error) {
            return Ok(false);
        }
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return Ok(false);
        };
        match self.deps.backend.locate(&handle).await {
            Ok(None) => Ok(true),
            Ok(Some(_)) => Ok(false),
            Err(err) => {
                warn!(
                    session = %self.row.id,
                    error = %err,
                    "locating the session pod after a delivery failure failed"
                );
                Ok(false)
            }
        }
    }

    /// Whether an idle hot session's pod has vanished (§11a.2).
    ///
    /// Asked at most once per lease heartbeat, and only when no turn is in
    /// flight: a running turn confirms a lost pod on its own path. `Ok(None)`
    /// is a loss. A locate error is not: it is logged and the session stays
    /// hot until the next heartbeat. `false` also when the check is not due
    /// yet, so the idle loop keeps sleeping on the poll interval.
    async fn pod_vanished(&mut self) -> Result<bool, SupError> {
        if self.pod_watch_after.is_some_and(|at| Instant::now() < at) {
            return Ok(false);
        }
        self.pod_watch_after = Some(Instant::now() + self.deps.cfg.lease_renew);
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return Ok(false);
        };
        match self.deps.backend.locate(&handle).await {
            Ok(Some(_)) => Ok(false),
            Ok(None) => Ok(true),
            Err(err) => {
                warn!(
                    session = %self.row.id,
                    error = %err,
                    "checking whether the idle session pod still exists failed"
                );
                Ok(false)
            }
        }
    }

    /// Records that the idle watch or a failed delivery confirmed the pod
    /// gone, the same way a turn's launch does: durable resume when a running
    /// turn is eligible, otherwise end in-flight turns `lost` and clear the
    /// handle. `true` when a resume is staged: the caller must relaunch the
    /// pod for it, and must not go cold. Otherwise the caller goes cold unless
    /// a turn is queued (§11a.2, §8.7, D-K2-4).
    async fn note_pod_gone(&mut self) -> Result<bool, SupError> {
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return Ok(false);
        };
        if self.interruption.is_none() {
            self.interruption = crate::interruption::unreachable(&handle);
        }
        for turn in self.in_flight_turns().await? {
            self.fallback_steers(&turn.id, None).await?;
        }
        let resuming = self.prepare_resume().await?;
        debug!(session = %self.row.id, resuming, "the session pod is gone");
        if !resuming {
            self.lose_inflight().await?;
        }
        // Leftover pod objects go before a relaunch reuses the names. The
        // grants of a session that goes cold are revoked by that path.
        if let Err(err) = self.deps.backend.finish(&handle).await {
            warn!(
                session = %self.row.id,
                error = %err,
                "cleaning up the gone idle session pod failed"
            );
        }
        self.interruption = None;
        Ok(resuming)
    }

    /// Clears the durable cleanup intent only after pod finish and grant
    /// revocation succeed, and only while this supervisor retains the lease.
    async fn clear_retiring_pod(&self) -> Result<(), SupError> {
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        if !sessions::clear_retiring_pod(&mut tx, &session, &self.deps.cfg.replica_id).await? {
            return Err(SupError::Other(format!(
                "session {session} cleanup lease was lost"
            )));
        }
        tx.commit().await?;
        Ok(())
    }

    /// Commits cold under the session lock unless a pending turn or activity
    /// invalidates the decision, then tears down before releasing the lease.
    /// Pod-loss callers have no live workspace to preserve and pass `None`;
    /// on abort they relaunch for the pending turn instead of stranding it.
    async fn go_cold_unless_queued(
        &mut self,
        decided_activity: Option<chrono::DateTime<Utc>>,
    ) -> Result<bool, SupError> {
        let session = self.session().map_err(SupError::Other)?;
        let has_pod = self.row.pod_handle.is_some();
        // Pod loss has no handle to retire durably. Revoke while the row is
        // still hot, so a crash/failure remains claimable for cleanup retry.
        if !has_pod && !self.tear_down().await {
            return Err(SupError::Other(format!(
                "session {session} lost-pod cleanup failed"
            )));
        }
        let mut tx = self.deps.store.engine_tx().await?;
        sessions::lock_state(&mut tx, &session).await?;
        let current = sessions::get(&mut tx, &session)
            .await?
            .ok_or_else(|| SupError::Other(format!("session {session} is gone")))?;
        if current.state != SessionState::Hot
            || current.lease_owner.as_deref() != Some(self.deps.cfg.replica_id.as_str())
        {
            return Err(SupError::Other(format!(
                "session {session} is no longer held hot"
            )));
        }
        if decided_activity.is_some_and(|at| current.last_activity_at > at) {
            return Ok(false);
        }
        if sessions::next_pending_turn(&mut tx, &session)
            .await?
            .is_some()
            || crate::session::jobs::pins_hot(&mut tx, &session).await?
        {
            return Ok(false);
        }
        sessions::transition(&mut tx, &session, SessionState::Hot, SessionState::Cold).await?;
        sessions::clear_eviction(&mut tx, &session).await?;
        Self::clear_capacity_wait_tx(&mut tx, &session).await?;
        // Hide the dying pod from live workspace requests after a warm;
        // the guard retains its private handle until teardown completes.
        if has_pod {
            sessions::retire_pod(&mut tx, &session).await?;
        }
        let detached_at = current.workspace_pvc.is_some().then(Utc::now);
        if let Some(at) = detached_at {
            sessions::mark_workspace_pvc_detached(&mut tx, &session, at).await?;
        }
        self.emit(&mut tx, SessionState::Cold).await?;
        tx.commit().await?;
        // A warmed row remains unclaimable while this lease is renewed, even
        // after the cold event commits. Cleanup must precede lease release.
        if has_pod
            && self.tear_down().await
            && let Err(err) = self.clear_retiring_pod().await
        {
            warn!(%session, error = %err, "completing retiring session pod cleanup failed");
        }
        self.release_lease().await;
        self.row.state = SessionState::Cold;
        self.row.evict_requested_at = None;
        if let Some(at) = detached_at {
            self.row.workspace_pvc_detached_at = Some(at);
        }
        Ok(true)
    }

    /// The session's turns a supervisor left in flight, oldest first (§11a.2).
    async fn in_flight_turns(&self) -> Result<Vec<tasks::TaskRow>, SupError> {
        let session = self.session()?;
        let mut tx = self.deps.store.engine_tx().await?;
        let turns = sessions::turns(&mut tx, &session).await?;
        tx.commit().await?;
        Ok(turns
            .into_iter()
            .filter(|turn| {
                matches!(
                    turn.state,
                    TaskState::Admitted
                        | TaskState::Starting
                        | TaskState::Running
                        | TaskState::Canceling
                )
            })
            .collect())
    }

    /// Ends the given in-flight turns `lost` (§8.5) after the backend confirmed
    /// their pod is gone, with `message` as their failure message. The lost
    /// turns' end restarts the idle timer, as every turn's end does: the
    /// session was in use until then, not since the turn was queued (§11a.2).
    async fn lose_turns(
        &self,
        turns: &[tasks::TaskRow],
        why: Option<&Interruption>,
        message: Option<&str>,
    ) -> Result<(), SupError> {
        let message = match (why, message) {
            (Some(why), Some(message)) => Some(format!("{}; {message}", why.message())),
            (Some(why), None) => Some(why.message()),
            (None, message) => message.map(str::to_owned),
        };
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        // Existing-session writes take S before T, as queue/interrupt/close do.
        sessions::lock_state(&mut tx, &session).await?;
        let mut lost = Vec::new();
        let mut calls = Vec::new();
        for turn in turns {
            let (Ok(task), Ok(events)) = (turn.task_id(), turn_events(turn)) else {
                continue;
            };
            let ended = tasks::transition(
                &mut tx,
                &task,
                turn.state,
                TaskState::Lost,
                Some(FailureReason::Lost),
                TaskPatch {
                    ended: true,
                    failure_message: message.clone(),
                    ..TaskPatch::default()
                },
                events.state(TaskState::Lost, Some(FailureReason::Lost)),
                &events.state_subject(),
            )
            .await;
            if let Ok(transitioned) = ended {
                calls.extend(transitioned.admitted_calls);
                lost.push(task);
            }
        }
        if !lost.is_empty() {
            sessions::touch(&mut tx, &session).await?;
        }
        tx.commit().await?;
        if let Some(why) = why {
            for task in &lost {
                crate::interruption::log_stored(task, why);
            }
        }
        crate::completion::settle_admitted_calls(&self.deps, &calls).await;
        for task in &lost {
            self.settle_terminal(task).await;
            self.release_job_claims(task).await;
        }
        Ok(())
    }

    /// The pod did not start [`START_ATTEMPTS`] times in a row: a quota that
    /// stays full, an image that never pulls, a pod that never gets ready.
    ///
    /// Nothing would ever run the queued turns, so each ends `failed`
    /// (`start`); the grants are revoked and the session goes `cold`, so the
    /// next message warms it and launches again.
    async fn fail_start(&mut self, error: &str) -> Result<(), SupError> {
        self.fail_start_with_reason(error, None).await
    }

    async fn fail_start_with_reason(
        &mut self,
        error: &str,
        reason_override: Option<FailureReason>,
    ) -> Result<(), SupError> {
        let session = self.session().map_err(SupError::Other)?;
        warn!(%session, %error, "session pod did not start");
        self.lose_turns(&self.in_flight_turns().await?, None, None)
            .await?;
        self.tear_down().await;
        let mut tx = self.deps.store.engine_tx().await?;
        // Cold before the turns are read: a turn queued under the session's
        // row lock ahead of this transition is read and failed below.
        if sessions::transition(&mut tx, &session, SessionState::Hot, SessionState::Cold).await? {
            sessions::clear_eviction(&mut tx, &session).await?;
            Self::clear_capacity_wait_tx(&mut tx, &session).await?;
            if self.row.workspace_pvc.is_some() {
                sessions::mark_workspace_pvc_detached(&mut tx, &session, Utc::now()).await?;
            }
            self.emit(&mut tx, SessionState::Cold).await?;
        }
        let turns = sessions::turns(&mut tx, &session).await?;
        let mut failed = Vec::new();
        for turn in turns {
            if turn.state != TaskState::Pending {
                continue;
            }
            let task = turn.task_id().map_err(|e| SupError::Other(e.to_string()))?;
            let job_turn = crate::session::jobs::is_job_turn(&turn);
            let events = turn_events(&turn).map_err(SupError::Other)?;
            let mut state = turn.state;
            for input in [
                TaskInput::Admit,
                TaskInput::Launched,
                TaskInput::StartFailed,
            ] {
                let (to, mut reason) =
                    next_state(state, input).map_err(|err| SupError::Other(err.to_string()))?;
                if to.is_terminal()
                    && let Some(override_reason) = reason_override
                {
                    reason = Some(override_reason);
                }
                tasks::transition(
                    &mut tx,
                    &task,
                    state,
                    to,
                    reason,
                    TaskPatch {
                        ended: to.is_terminal(),
                        failure_reason: reason,
                        failure_message: to.is_terminal().then(|| error.to_owned()),
                        ..TaskPatch::default()
                    },
                    events.state(to, reason),
                    &events.state_subject(),
                )
                .await?;
                state = to;
            }
            daimyo_store::machines::certify_launch_failure(&mut tx, task.as_str()).await?;
            failed.push((task, job_turn));
        }
        sessions::release_lease(&mut tx, &session, &self.deps.cfg.replica_id).await?;
        tx.commit().await?;
        self.row.state = SessionState::Cold;
        self.row.evict_requested_at = None;
        for (task, job_turn) in &failed {
            if *job_turn {
                self.refuse_job_claims(task, "the session pod did not start")
                    .await;
            } else {
                self.release_job_claims(task).await;
            }
            self.settle_terminal(task).await;
        }
        Ok(())
    }

    /// Closes a session whose lifetime ran out (§11a.2), then releases its
    /// pod like any close: the save, the teardown and the revocation happen
    /// once, on whichever side takes the pod.
    async fn close_expired(&mut self) -> Result<(), SupError> {
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        let moved =
            sessions::transition(&mut tx, &session, self.row.state, SessionState::Closed).await?;
        // A close that committed first ends the turns and logs the event.
        let ended = if moved {
            Self::clear_capacity_wait_tx(&mut tx, &session).await?;
            // The closed event follows the turns it ends in the session log.
            let ended = end_open_turns(&mut tx, &session).await?;
            for job in crate::session::jobs::end_live(
                &mut tx,
                &session,
                daimyo_types::jobs::JobState::Canceled,
            )
            .await?
            {
                crate::session::job_approvals::cancel(&mut tx, &job.id, "session:expiry").await?;
                daimyo_store::session_jobs::append_job_event(&mut tx, &self.row, &job).await?;
            }
            crate::session::jobs::stop_agent_calls(&mut tx, &self.row).await?;
            crate::session::jobs::suppress_wakes(&mut tx, &session).await?;
            self.emit(&mut tx, SessionState::Closed).await?;
            ended
        } else {
            Vec::new()
        };
        tx.commit().await?;
        self.row.state = SessionState::Closed;
        if moved {
            // The ended turns settle while the session's keys still read.
            for task in &ended {
                self.settle_terminal(task).await;
            }
        }
        if moved {
            Box::pin(crate::session::jobs::cancel_stopping_children(
                &self.deps,
                &session,
                &format!("session {session} expired"),
            ))
            .await;
        }
        release_closed_resources(&self.deps, &session).await;
        if moved {
            super::transcript::archive(&self.deps, &session).await;
        }
        Ok(())
    }

    /// Mints a grant set for the session, expiring at the shorter of the
    /// lifetime and 8 h (X5). Nothing is persisted here: the caller records
    /// the expiry once the pod holds the set.
    async fn mint_set(&self) -> Result<(MintedSet, DateTime<Utc>), SupError> {
        self.mint_set_for(None).await
    }

    /// The revision whose grants the live pod holds, with its bundle. It is
    /// the pod revision until a live refresh installs a newer one.
    async fn live_grants_revision(
        &self,
    ) -> Result<(RevisionId, Cow<'_, CompiledRevision>), SupError> {
        if self.grants_revision == self.pod_revision {
            return Ok((self.revision()?, Cow::Borrowed(&self.compiled)));
        }
        let mut conn = self.deps.store.engine_conn().await?;
        let stored = revisions::get(
            &mut conn,
            &self.row.org_id,
            &self.row.agent,
            &self.grants_revision,
        )
        .await?
        .filter(|rev| rev.ready && rev.retired_at.is_none())
        .ok_or_else(|| {
            format!(
                "live grant revision {} of {} is not ready",
                self.grants_revision, self.row.agent
            )
        })?;
        let compiled: CompiledRevision =
            serde_json::from_value(stored.compiled).map_err(|e| e.to_string())?;
        if compiled.trust != self.compiled.trust {
            return Err(SupError::Other(format!(
                "live grant revision {} changed agent trust class",
                self.grants_revision
            )));
        }
        if daimyo_types::grant_scope::effective_grant_digest(&compiled.grants) != self.grants_digest
        {
            return Err(SupError::Other(format!(
                "the pod's grants are newer than revision {}; waiting for a grant refresh",
                self.grants_revision
            )));
        }
        let revision = self
            .grants_revision
            .parse::<RevisionId>()
            .map_err(|e| e.to_string())?;
        Ok((revision, Cow::Owned(compiled)))
    }

    /// A turn's stored grants, held to what `live` grants. They were cut at
    /// admission from the pod revision, which a live refresh leaves behind.
    fn turn_grants_on(
        &self,
        live: &CompiledRevision,
        turn: Vec<daimyo_types::crd::GrantSpec>,
    ) -> Vec<daimyo_types::crd::GrantSpec> {
        daimyo_types::grant_scope::rebase_grants(&self.compiled.grants, &live.grants, turn)
    }

    async fn mint_set_for(
        &self,
        refresh: Option<&GrantRefresh>,
    ) -> Result<(MintedSet, DateTime<Utc>), SupError> {
        let expires = grant_expiry(self.row.expires_at, Utc::now());
        let (target_revision, target_compiled) = match refresh {
            Some(refresh) => (
                refresh
                    .revision
                    .parse::<RevisionId>()
                    .map_err(|e| e.to_string())?,
                Cow::Borrowed(&refresh.compiled),
            ),
            None => self.live_grants_revision().await?,
        };
        let target_compiled: &CompiledRevision = &target_compiled;
        let mut context =
            self.grant_context_for(expires, target_revision.clone(), target_compiled)?;
        if let Some(swarm_id_str) = self.row.swarm_id.as_deref()
            && let Ok(swarm_id) = daimyo_types::ids::SwarmId::new(swarm_id_str)
            && let Ok(mut conn) = self.deps.store.engine_conn().await
        {
            // Clamp LiteLLM virtual key cap to the queued turn's reservation
            // (or remaining swarm budget) per SPEC-0005 D3.
            let session = self.session()?;
            let mut cap = self.row.swarm_turn_budget_usd;
            if let Ok(Some(next_turn)) = sessions::next_pending_turn(&mut conn, &session).await
                && let Ok(tid) = next_turn.task_id()
                && let Ok(Some((_, Some(reserved), _))) =
                    tasks::swarm_turn_info(&mut conn, &tid).await
            {
                cap = Some(reserved);
            } else if let Ok(Some(swarm)) = daimyo_store::swarms::get(&mut conn, &swarm_id).await {
                let settled = crate::swarm::swarm_settled_spend_usd(&mut conn, &swarm)
                    .await
                    .unwrap_or(swarm.settled_spend_usd);
                let member_cap = cap.or(swarm.member_turn_budget_usd);
                cap = match (member_cap, swarm.budget_usd) {
                    (Some(m), Some(total)) => {
                        let rem = (total - settled).max(0.0);
                        Some(m.min(rem))
                    }
                    (Some(m), None) => Some(m),
                    (None, Some(total)) => Some((total - settled).max(0.0)),
                    (None, None) => None,
                };
            }
            context.model_budget_cap_usd = cap;
        }
        let operation = self.operation()?;
        // The session pod acts for the session's owner, so the task token's
        // chain names them: the file read rule (§11c.2) walks it to the
        // caller the session was opened by.
        let act = daimyo_types::principal::Actor::new(self.row.owner.clone(), None);
        let (grant_state, turn_grant_state) = {
            let mut conn = self.deps.store.engine_conn().await?;
            daimyo_config::egress::check_placement(
                &mut conn,
                &self.row.org_id,
                &self.row.agent,
                target_revision.as_str(),
                target_compiled,
            )
            .await?;
            let session_gs =
                daimyo_store::grant_state::get_session(&mut conn, &self.session()?).await?;
            let turn_gs = match self.active_turn.as_ref() {
                Some(task_id) => daimyo_store::grant_state::get_task(&mut conn, task_id).await?,
                None => None,
            };
            (session_gs, turn_gs)
        };
        if grant_state
            .as_ref()
            .is_some_and(|state| state.grant_revoked_epoch.is_some())
        {
            return Err(SupError::Other(
                "session grants have been revoked; refusing to mint or renew credentials"
                    .to_owned(),
            ));
        }
        if turn_grant_state
            .as_ref()
            .is_some_and(|state| state.grant_revoked_epoch.is_some())
        {
            return Err(SupError::Other(
                "active turn grants have been revoked; refusing to renew credentials".to_owned(),
            ));
        }
        let session_effective = grant_state.and_then(|state| state.effective_grants);
        if refresh.is_some() && session_effective.is_some() {
            return Err(SupError::Other(
                "session grants are narrowed; refusing to refresh from a newer revision".to_owned(),
            ));
        }
        let session_grants = session_effective
            .as_deref()
            .unwrap_or(target_compiled.grants.as_slice());
        let turn_effective = turn_grant_state
            .and_then(|state| state.effective_grants)
            .map(|grants| self.turn_grants_on(target_compiled, grants));
        let grants = match turn_effective.as_deref() {
            Some(turn_grants)
                if self.turn_scoped_grants
                    || has_gateway_model(session_grants)
                    || has_gateway_model(turn_grants) =>
            {
                turn_grants
            }
            _ => session_grants,
        };
        // The broker records each credential on its own connection as it
        // mints it, so nothing here can roll a live key's row back.
        let mut set = if grants.iter().any(|grant| grant.kubernetes.is_some()) {
            // A renewal must only read the live Secret; reserving a replacement
            // would invalidate the current bound token before minting succeeds.
            let binding = if let Some(handle) = self.row.pod_handle.clone().map(Handle) {
                self.deps.backend.grant_binding(&handle).await
            } else {
                self.deps
                    .backend
                    .prepare_grants(&self.launch_target()?)
                    .await
            }
            .map_err(|err| format!("binding the grants Secret: {err}"))?;
            self.deps
                .broker
                .mint_set_for_secret(
                    &self.deps.store,
                    &context,
                    Some(self.row.owner.as_str()),
                    grants,
                    &operation,
                    Some(act),
                    &binding,
                )
                .await
        } else {
            self.deps
                .broker
                .mint_set(
                    &self.deps.store,
                    &context,
                    Some(self.row.owner.as_str()),
                    grants,
                    &operation,
                    Some(act),
                )
                .await
        }?;
        if has_gateway_model(session_grants) || has_gateway_model(grants) {
            set.file.effective_grant_digest =
                Some(daimyo_types::grant_scope::effective_grant_digest(grants));
        }
        Ok((set, expires))
    }

    fn sync_grants_to_compiled(&mut self) {
        self.grants_revision = self.pod_revision.clone();
        self.grants_checked_revision = self.pod_revision.clone();
        self.grants_digest =
            daimyo_types::grant_scope::effective_grant_digest(&self.compiled.grants);
    }

    /// Checks whether the Agent CR's current ready revision (or an upgraded
    /// `self.row.revision`) carries a different grant set than the live pod.
    /// Never widens explicitly narrowed (`effective_grants.is_some()`) or
    /// revoked sessions, never downgrades canary sessions to `stable`, and
    /// never crosses a trust-class boundary.
    async fn grant_refresh_target(&mut self) -> Result<Option<GrantRefresh>, SupError> {
        if self.row.pod_handle.is_none() {
            return Ok(None);
        }
        let sess_id = self.session()?;
        let mut conn = self.deps.store.engine_conn().await?;
        let Some(state) = daimyo_store::grant_state::get_session(&mut conn, &sess_id).await? else {
            return Ok(None);
        };
        if state.grant_revoked_epoch.is_some() || state.effective_grants.is_some() {
            return Ok(None);
        }
        let stable = if self.row.revision != self.pod_revision {
            None
        } else {
            daimyo_store::endpoints::get(&mut conn, &self.row.org_id, &self.row.agent, "stable")
                .await?
        };
        let stable_ref = stable
            .as_ref()
            .map(|row| (row.revision.as_str(), row.canary_revision.as_deref()));
        let Some(candidate) =
            grant_candidate_revision(&self.row.revision, &self.pod_revision, stable_ref)
        else {
            return Ok(None);
        };
        if candidate == self.grants_checked_revision {
            return Ok(None);
        }
        let Some(stored) =
            revisions::get(&mut conn, &self.row.org_id, &self.row.agent, &candidate).await?
        else {
            return Ok(None);
        };
        if !stored.ready || stored.retired_at.is_some() {
            return Ok(None);
        }
        let compiled: CompiledRevision = serde_json::from_value(stored.compiled)
            .map_err(|e| format!("parsing revision {candidate} for grant refresh: {e}"))?;
        if compiled.trust != self.compiled.trust {
            warn!(
                session = %self.row.id,
                revision = %candidate,
                "skipping live grant refresh across agent trust class change"
            );
            self.grants_checked_revision = candidate;
            return Ok(None);
        }
        let digest = daimyo_types::grant_scope::effective_grant_digest(&compiled.grants);
        if digest == self.grants_digest {
            self.grants_revision.clone_from(&candidate);
            self.grants_checked_revision = candidate;
            return Ok(None);
        }
        Ok(Some(GrantRefresh {
            revision: candidate,
            compiled,
            digest,
        }))
    }

    /// Applies mirrored Org policies to idle sessions and active turns alike.
    async fn refresh_tool_policies_now(&mut self) -> Result<(), SupError> {
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return Ok(());
        };
        let context = self
            .live_grants_revision()
            .await
            .and_then(|(revision, live)| {
                self.grant_context_for(self.row.expires_at, revision, &live)
                    .map_err(SupError::Other)
            });
        match context {
            Ok(context) => {
                if let Err(err) = self.deps.refresh_tool_policies(&handle, &context).await {
                    if matches!(err, SupError::Data(_)) {
                        return Err(err);
                    }
                    warn!(session = %self.row.id, error = %err, "refreshing the session's tool policies failed");
                }
            }
            Err(err @ SupError::Data(_)) => return Err(err),
            Err(err) => {
                warn!(session = %self.row.id, error = %err, "building the session's policy context failed")
            }
        }
        Ok(())
    }

    /// Keeps the pod's grants current (X5): refreshes mirrored Org policies
    /// and updated Agent CR grant sets on the lease heartbeat, revokes the
    /// sets a renewal replaced once their handoff has passed, and renews when
    /// [`renewal_due`] says so. Runs for idle sessions and active turns alike;
    /// a failed renewal waits [`RENEW_RETRY`] without aborting a running turn.
    async fn maintain_grants(&mut self) -> Result<(), SupError> {
        let check_updates = !self
            .policy_refresh_after
            .is_some_and(|at| Instant::now() < at)
            && self.row.pod_handle.is_some();
        if check_updates {
            self.policy_refresh_after = Some(Instant::now() + self.deps.cfg.lease_renew);
        }
        if self
            .revoke_superseded_at
            .is_some_and(|at| Instant::now() >= at)
        {
            self.revoke_superseded().await?;
        }
        let mut backoff = self.renew_after.is_some_and(|at| Instant::now() < at);
        let refresh = if check_updates && !backoff {
            match self.grant_refresh_target().await {
                Ok(target) => target,
                Err(err @ SupError::Data(_)) => return Err(err),
                Err(err) => {
                    warn!(session = %self.row.id, error = %err, "checking for updated agent grants failed");
                    self.renew_after = Some(Instant::now() + RENEW_RETRY);
                    backoff = true;
                    None
                }
            }
        } else {
            None
        };
        if check_updates && refresh.is_none() {
            self.refresh_tool_policies_now().await?;
        }
        if backoff {
            return Ok(());
        }
        let due = renewal_due(self.row.grants_expires_at, self.row.expires_at, Utc::now());
        if refresh.is_none() && !due {
            return Ok(());
        }
        match self.renew_grants(refresh).await {
            Ok(()) => self.renew_after = None,
            Err(err @ SupError::Data(_)) => return Err(err),
            Err(err) => {
                warn!(session = %self.row.id, error = %err, "renewing the session's grants failed");
                self.renew_after = Some(Instant::now() + RENEW_RETRY);
            }
        }
        Ok(())
    }

    /// Mints a new set, has the backend deliver it to the running pod
    /// (`Backend::replace_grants` is a compare-and-swap on the file the pod
    /// enforces and returns once the sidecar holds the new one) and records
    /// its expiry. The set it replaces is revoked after
    /// [`EngineConfig::grant_handoff`], once requests in flight on the old key
    /// have finished.
    ///
    /// A delivery that fails with `GrantsDeliveryUncertain` may have
    /// installed the new set, so nothing is revoked: both sets stay valid
    /// until a later renewal succeeds over the file the pod really holds (it
    /// then revokes every other set) or the session ends. Any other delivery
    /// failure means the pod never saw the set and it is revoked at once.
    ///
    /// The launch layers the journal sink (§8.7) and the memory sync block
    /// (§11c.3) onto the minted file, and a fresh mint carries neither, so
    /// both are copied from the file the pod holds: a renewal changes only
    /// credentials and expiry, and the sidecar's journal sequence and memory
    /// baseline stay as they are. When the pod's file cannot be read the
    /// renewal fails and is retried; the current set is still valid.
    ///
    /// [`EngineConfig::grant_handoff`]: crate::EngineConfig::grant_handoff
    async fn abort_revoked_session_launch(
        &mut self,
        handle: &Handle,
        session_id: &SessionId,
        session_workload: &Workload,
        set_id: &str,
    ) -> Result<(), SupError> {
        let empty = daimyo_types::grants::GrantsFile::revoked(session_workload.clone());
        let replace_res = self.deps.backend.replace_grants(handle, &empty).await;
        let finish_res = self.deps.backend.finish(handle).await;
        let fence_confirmed = matches!(
            replace_res,
            Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
        ) || matches!(
            finish_res,
            Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
        );
        if let Ok(mut conn) = self.deps.store.engine_conn().await {
            let _ = self
                .deps
                .broker
                .revoke_set(&mut conn, session_workload, set_id)
                .await;
            if fence_confirmed {
                let _ =
                    daimyo_store::grant_state::mark_session_drained(&mut conn, session_id).await;
            }
        }
        let res = self
            .fail_start("session grants were revoked during launch")
            .await;
        if !fence_confirmed && let Ok(mut tx) = self.deps.store.engine_tx().await {
            // Pod is still alive and unfenced: retain its handle as retiring
            // so the grant-revocation reconciler keeps retrying fence/teardown.
            let _ = sessions::set_pod_handle(&mut tx, session_id, Some(&handle.0)).await;
            let _ = sessions::retire_pod(&mut tx, session_id).await;
            let _ = tx.commit().await;
        }
        res
    }

    async fn renew_grants(&mut self, refresh: Option<GrantRefresh>) -> Result<(), SupError> {
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return Ok(());
        };
        let workload = self.grants_workload()?;
        let sess_id = self.session()?;
        let pre_state = {
            let mut conn = self.deps.store.engine_conn().await?;
            daimyo_store::grant_state::get_session(&mut conn, &sess_id).await?
        };
        if pre_state
            .as_ref()
            .is_none_or(|s| s.grant_revoked_epoch.is_some())
        {
            return Ok(());
        }
        if refresh.is_some()
            && pre_state
                .as_ref()
                .is_some_and(|s| s.effective_grants.is_some())
        {
            return Ok(());
        }
        let live = self
            .deps
            .backend
            .read_grants(&handle)
            .await
            .map_err(|err| format!("reading the pod's grants before renewal failed: {err}"))?;
        if live.revoked {
            return Ok(());
        }
        let (mut set, expires) = self.mint_set_for(refresh.as_ref()).await?;
        set.file.journal = live.journal;
        set.file.memory = live.memory;
        if let Err(err) = self.deps.backend.replace_grants(&handle, &set.file).await {
            if matches!(
                err,
                daimyo_launcher::LaunchError::GrantsDeliveryUncertain(_)
            ) {
                self.revoke_superseded_at = None;
                warn!(session = %self.row.id, error = %err, "delivering the renewed grants is uncertain; keeping every set valid until a later renewal or the sweep");
                return Err(SupError::Other(format!(
                    "writing the renewed grants into the pod may have succeeded: {err}"
                )));
            }
            if let Ok(mut conn) = self.deps.store.engine_conn().await
                && let Err(revoke) = self
                    .deps
                    .broker
                    .revoke_set(&mut conn, &workload, &set.id)
                    .await
            {
                let revoke = SupError::from(revoke);
                if matches!(revoke, SupError::Data(_)) {
                    return Err(revoke);
                }
                warn!(session = %self.row.id, error = %revoke, "revoking an undelivered grant set failed; the sweep revokes it");
            }
            return Err(SupError::Other(format!(
                "writing the renewed grants into the pod failed: {err}"
            )));
        }
        // Post-install check under transaction-scoped `FOR UPDATE` row lock (R3 G2).
        let (revoked_after, narrowed_after) = {
            let mut tx = self.deps.store.engine_tx().await?;
            let state =
                daimyo_store::grant_state::get_session_for_update(&mut tx, &sess_id).await?;
            let revoked = state
                .as_ref()
                .is_none_or(|s| s.grant_revoked_epoch.is_some());
            let narrowed =
                refresh.is_some() && state.as_ref().is_some_and(|s| s.effective_grants.is_some());
            if !revoked && !narrowed {
                sessions::set_grants_expires_at(&mut tx, &sess_id, Some(expires)).await?;
                daimyo_store::grant_state::bump_session_grant_epoch(&mut tx, &sess_id).await?;
                if let Some(ref r) = refresh {
                    daimyo_store::grant_state::set_session_live_grants(
                        &mut tx,
                        &sess_id,
                        &r.revision,
                        &r.digest,
                    )
                    .await?;
                }
            }
            tx.commit().await?;
            (revoked, narrowed)
        };
        if revoked_after {
            let empty = daimyo_types::grants::GrantsFile::revoked(workload.clone());
            let fence_res = self.deps.backend.replace_grants(&handle, &empty).await;
            if let Ok(mut conn) = self.deps.store.engine_conn().await {
                let _ = self
                    .deps
                    .broker
                    .revoke_set(&mut conn, &workload, &set.id)
                    .await;
                if matches!(
                    fence_res,
                    Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
                ) {
                    let _ =
                        daimyo_store::grant_state::mark_session_drained(&mut conn, &sess_id).await;
                }
            }
            return Ok(());
        }
        if narrowed_after {
            if let Ok(mut conn) = self.deps.store.engine_conn().await {
                let _ = self
                    .deps
                    .broker
                    .revoke_set(&mut conn, &workload, &set.id)
                    .await;
            }
            return Err(SupError::Other(
                "session grants were narrowed during refresh".to_owned(),
            ));
        }
        self.grants_set = Some(set.id);
        self.revoke_superseded_at = Some(Instant::now() + self.deps.cfg.grant_handoff);
        if self.active_turn.is_none() {
            self.turn_scoped_grants = false;
        }
        self.row.grants_expires_at = Some(expires);
        if let Some(r) = refresh {
            self.grants_revision = r.revision.clone();
            self.grants_checked_revision = r.revision;
            self.grants_digest = r.digest;
        }
        Ok(())
    }

    /// Revokes every grant set of the session but the one the pod holds.
    /// A failure is retried after [`RENEW_RETRY`]; the sweep is the backstop.
    async fn revoke_superseded(&mut self) -> Result<(), SupError> {
        let Some(keep) = self.grants_set.clone() else {
            return Ok(());
        };
        if let Ok(session) = self.session() {
            crate::completion::settle_session_spend(&self.deps, &session, false).await;
        }
        let revoked = match (self.grants_workload(), self.deps.store.engine_conn().await) {
            (Ok(workload), Ok(mut conn)) => self
                .deps
                .broker
                .revoke_superseded(&mut conn, &workload, &keep)
                .await
                .map_err(SupError::from),
            (Err(err), _) => Err(err.into()),
            (_, Err(err)) => Err(err.into()),
        };
        match revoked {
            Ok(()) => {
                self.revoke_superseded_at = None;
                if let Ok(session) = self.session() {
                    crate::completion::rebase_session_spend(&self.deps, &session).await;
                }
            }
            Err(err @ SupError::Data(_)) => return Err(err),
            Err(err) => {
                warn!(session = %self.row.id, error = %err, "revoking superseded session grants failed");
                self.revoke_superseded_at = Some(Instant::now() + RENEW_RETRY);
            }
        }
        Ok(())
    }

    /// The workload the session's grants are recorded under: the session.
    fn grants_workload(&self) -> Result<Workload, String> {
        Ok(Workload::Session(self.session()?))
    }

    /// Re-sign each attempt: queued inputs or a slow download may outlive a URL.
    /// Only unsupported images, read-only `fileSet` slot mount changes, or a
    /// confirmed lost pod justify a relaunch.
    async fn load_live_inputs(
        &mut self,
        turn: &tasks::TaskRow,
        turn_assignment: Option<String>,
        shutdown: &CancellationToken,
    ) -> Result<LiveInputs, SupError> {
        let handle =
            self.row.pod_handle.clone().map(Handle).ok_or_else(|| {
                SupError::Other("live input delivery has no pod handle".to_owned())
            })?;
        // Adding, replacing, or removing per-slot read-only `fileSet` mounts
        // requires recreating the pod with the exact new mount table while
        // snapshotting the persistent workspace (preserving legacy inputs).
        if self.needs_slot_restart(turn, turn_assignment.as_deref()) {
            return Ok(LiveInputs::Restart);
        }
        let legacy = crate::files::legacy_inputs_only(&turn.files);
        if legacy.is_empty() {
            return Ok(LiveInputs::Loaded);
        }
        let legacy_value = Value::Array(legacy);
        let turn_id = turn
            .task_id()
            .map_err(|err| SupError::Other(err.to_string()))?;
        let mut error = String::new();
        for attempt in 0..3 {
            self.check_lease().map_err(SupError::Other)?;
            if shutdown.is_cancelled() || !self.input_turn_pending(turn).await? {
                return Ok(LiveInputs::Failed);
            }
            let org = self.org().map_err(SupError::Other)?;
            let operation = async {
                Ok::<_, SupError>(
                    match crate::files::presign_inputs_for_task(
                        &self.deps,
                        &org,
                        Some(&turn_id),
                        &legacy_value,
                        &[],
                    )
                    .await
                    {
                        Ok(Some(files)) => match serde_json::from_str::<Value>(&files) {
                            Ok(files) => self.deps.backend.fetch_inputs(&handle, &files).await,
                            Err(_) => Err(daimyo_launcher::LaunchError::Inputs(
                                "invalid presigned input list".into(),
                            )),
                        },
                        Ok(None) => Ok(()),
                        Err(crate::files::PresignInputsError::AvailabilityHold(msg)) => {
                            Err(daimyo_launcher::LaunchError::Inputs(format!(
                                "availability hold: {msg}"
                            )))
                        }
                        Err(crate::files::PresignInputsError::Data(err)) => return Err(err.into()),
                        Err(crate::files::PresignInputsError::Other(err)) => {
                            Err(daimyo_launcher::LaunchError::Inputs(err))
                        }
                    },
                )
            };
            let result = tokio::select! {
                biased;
                _ = self.lost.cancelled() => return self.check_lease().map(|_| LiveInputs::Failed).map_err(SupError::Other),
                _ = shutdown.cancelled() => return Ok(LiveInputs::Failed),
                result = operation => result?,
            };
            self.check_lease().map_err(SupError::Other)?;
            if !self.input_turn_pending(turn).await? {
                return Ok(LiveInputs::Failed);
            }
            match result {
                Ok(()) => {
                    self.inputs_loaded = Some(legacy_value);
                    return Ok(LiveInputs::Loaded);
                }
                Err(daimyo_launcher::LaunchError::InputsUnsupported) => {
                    return Ok(LiveInputs::Restart);
                }
                Err(err) => {
                    let err_str = err.to_string();
                    if err_str.contains("availability hold:") {
                        let message = crate::redact::failure_message(&err_str);
                        self.fail_pending_input_turn(
                            turn,
                            &message,
                            Some(FailureReason::AvailabilityHold),
                        )
                        .await?;
                        return Ok(LiveInputs::Failed);
                    }
                    error = err_str;
                }
            }
            let located = tokio::select! {
                biased;
                _ = self.lost.cancelled() => return self.check_lease().map(|_| LiveInputs::Failed).map_err(SupError::Other),
                _ = shutdown.cancelled() => return Ok(LiveInputs::Failed),
                result = self.deps.backend.locate(&handle) => result,
            };
            self.check_lease().map_err(SupError::Other)?;
            if !self.input_turn_pending(turn).await? {
                return Ok(LiveInputs::Failed);
            }
            if matches!(located, Ok(None)) {
                self.check_lease().map_err(SupError::Other)?;
                self.note_pod_gone().await?;
                return Ok(LiveInputs::Restart);
            }
            if attempt < 2 {
                tokio::select! {
                    biased;
                    _ = self.lost.cancelled() => return self.check_lease().map(|_| LiveInputs::Failed).map_err(SupError::Other),
                    _ = shutdown.cancelled() => return Ok(LiveInputs::Failed),
                    _ = tokio::time::sleep(Duration::from_secs(1 << attempt)) => {}
                }
            }
        }
        let paths = turn
            .files
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|file| file["path"].as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let message = crate::redact::failure_message(&format!(
            "input delivery failed after 3 attempts for {paths}: {error}"
        ));
        self.fail_pending_input_turn(turn, &message, None).await?;
        Ok(LiveInputs::Failed)
    }

    async fn input_turn_pending(&self, turn: &tasks::TaskRow) -> Result<bool, SupError> {
        self.check_lease().map_err(SupError::Other)?;
        let task = turn
            .task_id()
            .map_err(|error| SupError::Other(error.to_string()))?;
        let mut tx = self.deps.store.engine_tx().await?;
        let current = tasks::get(&mut tx, &task).await?;
        self.check_lease().map_err(SupError::Other)?;
        Ok(current.is_some_and(|turn| turn.state == TaskState::Pending))
    }

    async fn admit_pending_input_turn(
        &self,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
    ) -> Result<bool, SupError> {
        let task = turn
            .task_id()
            .map_err(|error| SupError::Other(error.to_string()))?;
        let mut tx = self.deps.store.engine_tx().await?;
        // Serialize admission with :upgrade, taking the session before the task
        // as close and interrupt do. The loop's snapshot predates turn selection.
        let can_admit: bool = sqlx::query_scalar(
            "SELECT state = 'hot' AND lease_owner IS NOT DISTINCT FROM $2 AND revision = $3 \
             FROM sessions WHERE id = $1 FOR UPDATE",
        )
        .bind(&self.row.id)
        .bind(&self.deps.cfg.replica_id)
        .bind(&self.pod_revision)
        .fetch_one(&mut *tx)
        .await?;
        let Some(current) = tasks::get_for_update(&mut tx, &task).await? else {
            return Ok(false);
        };
        if current.state != TaskState::Pending {
            return Ok(false);
        }
        self.check_lease().map_err(SupError::Other)?;
        // A parent's cascade can commit before its post-commit settlement.
        // Decide cancellation and hard-deadline expiry under the turn lock
        // before admitting/delivering it.
        let canceled = tasks::cancel_requested(&mut tx, &task).await?;
        if canceled {
            let message = tasks::cancel_message(&mut tx, &task).await?;
            let (to, reason) =
                next_state(TaskState::Pending, TaskInput::Cancel { deadline: false })
                    .map_err(|error| SupError::Other(error.to_string()))?;
            let mut event = events.state(to, reason);
            if let Some(message) = &message {
                event.data["message"] = json!(message);
            }
            let transitioned = match tasks::transition(
                &mut tx,
                &task,
                TaskState::Pending,
                to,
                reason,
                TaskPatch {
                    ended: true,
                    failure_reason: reason,
                    failure_message: message,
                    ..TaskPatch::default()
                },
                event,
                &events.state_subject(),
            )
            .await
            {
                Ok(transitioned) => transitioned,
                Err(daimyo_store::StoreError::StaleState) => return Ok(false),
                Err(error) => return Err(error.into()),
            };
            self.check_lease().map_err(SupError::Other)?;
            tx.commit().await?;
            crate::completion::settle_admitted_calls(&self.deps, &transitioned.admitted_calls)
                .await;
            turn.state = to;
            self.settle_terminal(&task).await;
            return Ok(false);
        }
        if let Some(expired_deadline) =
            lease_groups::session_turn_expired_before_start(&mut tx, &task).await?
        {
            return self
                .timeout_locked_pending_turn(
                    tx,
                    turn,
                    &task,
                    events,
                    expired_deadline,
                    "the task's deadline passed before the turn could start",
                )
                .await
                .map(|_| false);
        }
        if !can_admit {
            // Leave it pending. The next pass reloads the session and cycles
            // a stale pod. Cancellation and expiry settle even before pod launch.
            return Ok(false);
        }
        let Some((effective_deadline, db_now)) =
            lease_groups::start_session_turn_clock(&mut tx, &task).await?
        else {
            return Ok(false);
        };
        if effective_deadline <= db_now {
            return self
                .timeout_locked_pending_turn(
                    tx,
                    turn,
                    &task,
                    events,
                    effective_deadline,
                    "the task's deadline passed before the turn could start",
                )
                .await
                .map(|_| false);
        }
        let (to, reason) = next_state(TaskState::Pending, TaskInput::Admit)
            .map_err(|error| SupError::Other(error.to_string()))?;
        let event = events.state(to, reason);
        let transitioned = match tasks::transition(
            &mut tx,
            &task,
            TaskState::Pending,
            to,
            reason,
            TaskPatch::default(),
            event,
            &events.state_subject(),
        )
        .await
        {
            Ok(transitioned) => transitioned,
            Err(daimyo_store::StoreError::StaleState) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        self.check_lease().map_err(SupError::Other)?;
        tx.commit().await?;
        crate::completion::settle_admitted_calls(&self.deps, &transitioned.admitted_calls).await;
        turn.state = to;
        turn.deadline = effective_deadline;
        Ok(true)
    }

    /// All failure edges commit together: adoption must never see a half-failed turn.
    async fn fail_pending_input_turn(
        &self,
        turn: &tasks::TaskRow,
        message: &str,
        reason_override: Option<FailureReason>,
    ) -> Result<(), SupError> {
        self.fail_unstarted_turn(turn, message, reason_override, false)
            .await
    }

    /// Ends a `Pending` turn (or an `Admitted` turn when `allow_admitted` is true)
    /// through the existing `Launched` -> `StartFailed` kernel steps in one transaction.
    async fn fail_unstarted_turn(
        &self,
        turn: &tasks::TaskRow,
        message: &str,
        reason_override: Option<FailureReason>,
        allow_admitted: bool,
    ) -> Result<(), SupError> {
        let task = turn
            .task_id()
            .map_err(|error| SupError::Other(error.to_string()))?;
        let events = turn_events(turn).map_err(SupError::Other)?;
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        sessions::lock_state(&mut tx, &session).await?;
        let current = tasks::get(&mut tx, &task).await?;
        let mut state = match current.map(|turn| turn.state) {
            Some(TaskState::Pending) => TaskState::Pending,
            Some(TaskState::Admitted) if allow_admitted => TaskState::Admitted,
            _ => return Ok(()),
        };
        let steps: &[TaskInput] = match state {
            TaskState::Pending => &[
                TaskInput::Admit,
                TaskInput::Launched,
                TaskInput::StartFailed,
            ],
            TaskState::Admitted => &[TaskInput::Launched, TaskInput::StartFailed],
            _ => return Ok(()),
        };
        let mut admitted_calls = Vec::new();
        for &input in steps {
            self.check_lease().map_err(SupError::Other)?;
            let (to, mut reason) =
                next_state(state, input).map_err(|error| SupError::Other(error.to_string()))?;
            if to.is_terminal()
                && let Some(override_reason) = reason_override
            {
                reason = Some(override_reason);
            }
            let transitioned = match tasks::transition(
                &mut tx,
                &task,
                state,
                to,
                reason,
                TaskPatch {
                    ended: to.is_terminal(),
                    failure_reason: reason,
                    failure_message: to.is_terminal().then(|| message.to_owned()),
                    ..TaskPatch::default()
                },
                events.state(to, reason),
                &events.state_subject(),
            )
            .await
            {
                Ok(transitioned) => transitioned,
                Err(daimyo_store::StoreError::StaleState) => return Ok(()),
                Err(error) => return Err(error.into()),
            };
            admitted_calls.extend(transitioned.admitted_calls);
            state = to;
        }
        sessions::touch(&mut tx, &session).await?;
        self.check_lease().map_err(SupError::Other)?;
        tx.commit().await?;
        crate::completion::settle_admitted_calls(&self.deps, &admitted_calls).await;
        self.settle_terminal(&task).await;
        Ok(())
    }

    fn clear_loaded_inputs(&mut self) {
        self.inputs_loaded = None;
        self.mounted_file_set_inputs.clear();
        self.mounted_file_set_slots.clear();
        self.mounted_assignment = None;
        self.mounted_assignment_explicit = false;
    }

    fn record_launched_inputs(&mut self, next: NextTurnInputs) {
        self.inputs_loaded = next.legacy_files;
        self.mounted_file_set_inputs = next.mounted_file_set_inputs;
        self.mounted_file_set_slots = next.readonly_input_slots;
        if !self.mounted_file_set_slots.is_empty() {
            self.mounted_assignment_explicit = next.assignment_explicit;
            self.mounted_assignment = next
                .assignment
                .or_else(|| slots_assignment_prefix(&self.mounted_file_set_slots));
        } else {
            self.mounted_assignment = None;
            self.mounted_assignment_explicit = false;
        }
    }

    /// Reconstructs the session's active read-only `fileSet` mount state by
    /// folding chronologically over all non-superseded turns that actually
    /// reached the agent (ignoring `Pending`/`Rejected` and pre-delivery
    /// `Failed`/`Canceled` turns).
    async fn active_file_set_state(
        &self,
        exclude_task: Option<&TaskId>,
    ) -> Result<ActiveFileSetState, SupError> {
        let session = self.session()?;
        let mut tx = self.deps.store.engine_tx().await?;
        let turns = sessions::turns(&mut tx, &session).await?;
        let assignment_rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT id, assignment_id FROM tasks \
             WHERE session_id = $1 AND assignment_id IS NOT NULL",
        )
        .bind(session.as_str())
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        let assignments: HashMap<String, String> = assignment_rows.into_iter().collect();

        let mut state = ActiveFileSetState::default();
        for turn in turns {
            if exclude_task.is_some_and(|ex| ex.as_str() == turn.id) {
                continue;
            }
            if turn.superseded_at.is_some() || !turn_reached_agent(&turn) {
                continue;
            }
            let turn_assignment = assignments.get(&turn.id).cloned();
            let turn_fs = crate::files::file_set_inputs_only(&turn.files);
            if !turn_fs.is_empty() {
                let next_slots = crate::files::file_set_slots(&turn.files);
                for prev in state.slots.drain(..) {
                    if !next_slots.contains(&prev) && !state.stale_slots.contains(&prev) {
                        state.stale_slots.push(prev);
                    }
                }
                state.stale_slots.retain(|slot| !next_slots.contains(slot));
                state.assignment_explicit = turn_assignment.is_some();
                state.assignment = turn_assignment.or_else(|| slots_assignment_prefix(&next_slots));
                state.slots = next_slots;
                state.file_set_inputs = turn_fs;
                state.source_turn = Some(turn);
            } else if !state.slots.is_empty()
                && assignment_has_changed(
                    state.assignment.as_deref(),
                    state.assignment_explicit,
                    turn_assignment.as_deref(),
                )
            {
                for prev in state.slots.drain(..) {
                    if !state.stale_slots.contains(&prev) {
                        state.stale_slots.push(prev);
                    }
                }
                state.source_turn = None;
                state.file_set_inputs.clear();
                state.assignment = None;
                state.assignment_explicit = false;
            }
        }
        Ok(state)
    }

    /// Reconstructs mounted `fileSet` slot state when adopting an already-running
    /// pod while leaving `inputs_loaded = None` so retries after a pre-deploy
    /// live input delivery failure are never skipped.
    async fn restore_live_inputs_state(&mut self) -> Result<(), SupError> {
        let active = self.active_file_set_state(None).await?;
        self.inputs_loaded = None;
        self.mounted_file_set_inputs = active.file_set_inputs;
        self.mounted_file_set_slots = active.slots;
        self.mounted_assignment = active.assignment;
        self.mounted_assignment_explicit = active.assignment_explicit;
        Ok(())
    }

    async fn turn_assignment(&self, turn: &tasks::TaskRow) -> Result<Option<String>, SupError> {
        let tid = turn.task_id().map_err(|e| e.to_string())?;
        let mut tx = self.deps.store.engine_tx().await?;
        let assignment = daimyo_store::budgets::get_task_accounting(&mut tx, &tid)
            .await?
            .and_then(|acct| acct.assignment_id);
        tx.commit().await?;
        Ok(assignment)
    }

    /// Whether serving `turn` on the live pod requires recreating the pod with
    /// an updated per-slot read-only `fileSet` mount table (§8.6).
    fn needs_slot_restart(&self, turn: &tasks::TaskRow, turn_assignment: Option<&str>) -> bool {
        let turn_fs = crate::files::file_set_inputs_only(&turn.files);
        if !turn_fs.is_empty() {
            turn_fs != self.mounted_file_set_inputs
        } else if !self.mounted_file_set_slots.is_empty() {
            assignment_has_changed(
                self.mounted_assignment.as_deref(),
                self.mounted_assignment_explicit,
                turn_assignment,
            )
        } else {
            false
        }
    }

    /// Whether `turn` requires updating the pod's per-slot read-only `fileSet`
    /// mounts or delivering legacy `key`/`prefix` inputs the live pod has not
    /// fetched yet (§11c.2, §8.6).
    fn inputs_stale(&self, turn: &tasks::TaskRow, turn_assignment: Option<&str>) -> bool {
        if self.needs_slot_restart(turn, turn_assignment) {
            return true;
        }
        let legacy = crate::files::legacy_inputs_only(&turn.files);
        if legacy.is_empty() {
            return false;
        }
        self.inputs_loaded.as_ref() != Some(&Value::Array(legacy))
    }

    /// The next pending turn's file inputs, inherited active `fileSet` mounts,
    /// stale slot prunes, and selected downloads (§11c.2, §8.6).
    ///
    /// A pod launch copies the inputs of the turn it is about to serve and
    /// re-stages any active `fileSet` inherited from an earlier delivered turn
    /// in the same assignment (for example on cold resume after hibernation), so
    /// the agent sees both persisted workspace inputs and read-only file sets
    /// before it starts.
    async fn next_turn_inputs(&self) -> Result<NextTurnInputs, NextTurnInputsError> {
        let turn = match &self.resume_turn {
            Some(turn) => Some(turn.clone()),
            None => {
                let mut tx = self.deps.store.engine_tx().await.map_err(SupError::from)?;
                let turn = sessions::next_pending_turn(
                    &mut tx,
                    &self.session().map_err(NextTurnInputsError::Other)?,
                )
                .await
                .map_err(SupError::from)?;
                tx.commit().await.map_err(SupError::from)?;
                turn
            }
        };
        let turn_id = turn
            .as_ref()
            .map(tasks::TaskRow::task_id)
            .transpose()
            .map_err(|e| NextTurnInputsError::Other(e.to_string()))?;
        let prior = self.active_file_set_state(turn_id.as_ref()).await?;
        let turn_assignment = match &turn {
            Some(t) => self.turn_assignment(t).await?,
            None => None,
        };
        let turn_files = turn
            .as_ref()
            .map(|t| t.files.clone())
            .unwrap_or_else(|| json!([]));
        let turn_fs = crate::files::file_set_inputs_only(&turn_files);
        let turn_legacy = crate::files::legacy_inputs_only(&turn_files);

        let (
            readonly_input_slots,
            mounted_file_set_inputs,
            assignment,
            assignment_explicit,
            prune_slots,
            inherited_source,
        ) = if !turn_fs.is_empty() {
            let slots = crate::files::file_set_slots(&turn_files);
            let mut prune = prior.stale_slots;
            for prev in prior.slots {
                if !slots.contains(&prev) && !prune.contains(&prev) {
                    prune.push(prev);
                }
            }
            prune.retain(|slot| !slots.contains(slot));
            let explicit = turn_assignment.is_some();
            let effective = turn_assignment.or_else(|| slots_assignment_prefix(&slots));
            (slots, turn_fs, effective, explicit, prune, None)
        } else if !prior.slots.is_empty()
            && (turn.is_none()
                || !assignment_has_changed(
                    prior.assignment.as_deref(),
                    prior.assignment_explicit,
                    turn_assignment.as_deref(),
                ))
        {
            let slots = prior.slots;
            let mut prune = prior.stale_slots;
            prune.retain(|slot| !slots.contains(slot));
            let inherited = match prior.source_turn {
                Some(src) => {
                    let src_id = src
                        .task_id()
                        .map_err(|e| NextTurnInputsError::Other(e.to_string()))?;
                    Some((src_id, Value::Array(prior.file_set_inputs.clone())))
                }
                None => None,
            };
            (
                slots,
                prior.file_set_inputs,
                prior.assignment,
                prior.assignment_explicit,
                prune,
                inherited,
            )
        } else {
            let mut prune = prior.stale_slots;
            for prev in prior.slots {
                if !prune.contains(&prev) {
                    prune.push(prev);
                }
            }
            (Vec::new(), Vec::new(), None, false, prune, None)
        };

        if turn_legacy.is_empty() && readonly_input_slots.is_empty() && prune_slots.is_empty() {
            return Ok(NextTurnInputs::default());
        }

        let org = self.org().map_err(NextTurnInputsError::Other)?;
        let inherited_ref = inherited_source.as_ref().map(|(tid, files)| (tid, files));
        let downloads = crate::files::resolve_inputs(
            &self.deps,
            &org,
            turn_id.as_ref(),
            &turn_files,
            &prune_slots,
            inherited_ref,
        )
        .await
        .map_err(|err| match err {
            crate::files::PresignInputsError::AvailabilityHold(msg) => {
                NextTurnInputsError::AvailabilityHold {
                    turn: turn.clone().map(Box::new),
                    message: format!("availability hold: {msg}"),
                }
            }
            crate::files::PresignInputsError::Data(err) => {
                NextTurnInputsError::Supervision(err.into())
            }
            crate::files::PresignInputsError::Other(msg) => NextTurnInputsError::Other(msg),
        })?;
        Ok(NextTurnInputs {
            legacy_files: (!turn_legacy.is_empty()).then_some(Value::Array(turn_legacy)),
            downloads,
            readonly_input_slots,
            mounted_file_set_inputs,
            assignment,
            assignment_explicit,
        })
    }
    fn launch_target(&self) -> Result<LaunchTarget, String> {
        Ok(LaunchTarget {
            workload: Workload::Session(self.session()?),
            org: self.org()?,
            project: self.project()?,
            agent: self.agent()?,
        })
    }

    /// Whether this Pod session should use persistent block PVC workspaces.
    fn uses_pvc_workspace(&self) -> Option<&crate::config::WorkspacePvcConfig> {
        if crate::supervisor::launch_runtime(&self.compiled) != daimyo_launcher::Runtime::Pod {
            return None;
        }
        if !self.deps.backend.supports_workspace_pvc() {
            return None;
        }
        self.deps.cfg.workspace_pvc.as_ref()
    }

    /// The launch spec: the session id is the pod's workload identity (X2).
    fn launch_spec(
        &self,
        grants: GrantsFile,
        readonly_input_slots: Vec<String>,
        memory: crate::memory::ResolvedMounts,
        generation: Option<&str>,
        workspace: daimyo_launcher::WorkspaceVolume,
    ) -> Result<daimyo_launcher::LaunchSpec, String> {
        let mut env = agent_env(&self.session()?, &grants, &memory.pod, generation);
        crate::supervisor::mounts_env(&mut env, &self.compiled.mounts);
        let grants = match memory.sync {
            Some(sync) => grants.with_memory(sync),
            None => grants,
        };
        let grants = if grants.sandboxes.is_empty()
            && !self.compiled.sandboxes.is_empty()
            && self.compiled.trust != daimyo_types::crd::AgentTrust::External
        {
            grants.with_sandboxes(self.compiled.sandboxes.clone())
        } else {
            grants
        };
        Ok(daimyo_launcher::LaunchSpec {
            runtime: crate::supervisor::launch_runtime(&self.compiled),
            target: self.launch_target()?,
            image: self.compiled.image.clone(),
            resources: self.compiled.resources.clone(),
            env,
            grants,
            config_bundle: self.compiled.config_contents.clone(),
            deadline: self.row.expires_at,
            sidecar_image: self.deps.cfg.sidecar_image.clone(),
            namespace: daimyo_types::crd::tasks_namespace(&self.org()?),
            restore: None,
            journal_restore: None,
            files: None,
            memory_fetch: None,
            workspace_readonly_in_sidecar: true,
            readonly_input_slots,
            mounts: self.compiled.mounts.clone(),
            workspace,
            cache_affinity: self.cache_affinity.clone(),
        })
    }

    /// Whether this session uses the engine completion-batch delivery channel
    /// (native background jobs opted in, or member of a runtime swarm).
    fn deliveries_enabled(&self) -> bool {
        crate::session::jobs::opted_in(&self.compiled.config_contents)
            || self.row.swarm_id.is_some()
    }

    fn grant_context_for(
        &self,
        deadline: chrono::DateTime<Utc>,
        revision: RevisionId,
        compiled: &CompiledRevision,
    ) -> Result<MintContext, String> {
        let session = self.session()?;
        let swarm = match (&self.row.swarm_id, &self.row.swarm_alias) {
            (Some(id), Some(alias)) => daimyo_types::ids::SwarmId::new(id).ok().map(|id| {
                daimyo_types::swarm::SwarmIdentity {
                    id,
                    alias: alias.clone(),
                }
            }),
            _ => None,
        };
        Ok(MintContext {
            trust: self.compiled.trust,
            workload: Workload::Session(session.clone()),
            org: self.org()?,
            project: self.project()?,
            agent: self.agent()?,
            revision,
            deadline,
            trigger: daimyo_types::task::TriggerInfo::new(
                daimyo_types::task::TriggerKind::Api,
                self.row.owner.clone(),
            ),
            session: Some(session),
            effective_model: None,
            narrowed_models: None,
            model_fallbacks: compiled.harness_model_fallbacks(None, None),
            swarm,
            model_budget_cap_usd: self.row.swarm_turn_budget_usd,
            shared_user: None,
        })
    }

    /// The org bucket the workspace objects live in.
    async fn bucket(&self) -> Result<String, SupError> {
        org_bucket(&self.deps, &self.row.org_id).await
    }

    /// Records a session state change on the session log and the outbox.
    async fn emit(
        &self,
        conn: &mut sqlx::PgConnection,
        state: SessionState,
    ) -> Result<(), SupError> {
        let (org, project, agent, session) = (
            self.org().map_err(SupError::Other)?,
            self.project().map_err(SupError::Other)?,
            self.agent().map_err(SupError::Other)?,
            self.session().map_err(SupError::Other)?,
        );
        sessions::append_event(
            conn,
            &session,
            super::state_event(&org, &project, &agent, &session, state),
            Some(&daimyo_types::events::session_subject(
                &org, &project, &agent, &session,
            )),
        )
        .await?;
        Ok(())
    }

    /// Rereads the row, so a close or an upgrade lands before the next turn.
    async fn reload(&mut self) -> Result<(), SupError> {
        let session = self.session().map_err(SupError::Other)?;
        let mut tx = self.deps.store.engine_tx().await?;
        let row = sessions::get(&mut tx, &session)
            .await?
            .ok_or_else(|| SupError::Other(format!("session {session} is gone")))?;
        if row.lease_owner.as_deref() != Some(self.deps.cfg.replica_id.as_str()) {
            return Err(SupError::Other(format!("session {session} lost its lease")));
        }
        if row.revision != self.pod_revision && self.row.pod_handle.is_none() {
            self.compiled = load_compiled(&mut tx, &row).await?;
            drop(tx);
            self.pod_revision = row.revision.clone();
            self.sync_grants_to_compiled();
        }
        self.row = row;
        Ok(())
    }

    /// Whether the idle window has passed with no turn running.
    fn idle(&self) -> bool {
        self.row.idle_ttl_s > 0
            && self.row.last_activity_at + chrono::Duration::seconds(self.row.idle_ttl_s)
                < Utc::now()
    }

    /// Whether hot-slot admission stamped this session for eviction
    /// (§11a.2): the row is re-read every loop iteration (`reload`), and
    /// the run loop calls `go_cold` before the idle check, so a stamped
    /// session goes cold promptly instead of at its idle deadline. A
    /// queued turn still wins: the run loop only reaches here with no
    /// turn pending, and `go_cold` re-checks under the row lock.
    fn evict_requested(&self) -> bool {
        self.row.evict_requested_at.is_some()
    }

    /// Live jobs or runnable deliveries pin the pod even when the parent is idle.
    async fn jobs_pin(&self) -> Result<bool, SupError> {
        let mut tx = self.deps.store.engine_tx().await?;
        let session = self.session().map_err(SupError::Other)?;
        let pinned = crate::session::jobs::pins_hot(&mut tx, &session).await?;
        tx.commit().await?;
        Ok(pinned)
    }

    /// Fails once a lease renewal found another replica holding the session.
    fn check_lease(&self) -> Result<(), String> {
        if self.lost.is_cancelled() {
            Err(format!("session {} lost its lease", self.row.id))
        } else {
            Ok(())
        }
    }

    /// Drops the lease so another replica adopts the session at once.
    async fn release_lease(&self) {
        let Ok(session) = self.session() else { return };
        let result = async {
            let mut tx = self.deps.store.engine_tx().await?;
            sessions::release_lease(&mut tx, &session, &self.deps.cfg.replica_id).await?;
            tx.commit().await?;
            Ok::<_, daimyo_store::StoreError>(())
        }
        .await;
        if let Err(err) = result {
            warn!(%session, error = %SupError::from(err), "releasing the session lease failed");
        }
    }

    fn session(&self) -> Result<SessionId, String> {
        self.row.session_id().map_err(|e| e.to_string())
    }
    fn org(&self) -> Result<OrgName, String> {
        self.row
            .org_id
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())
    }
    fn project(&self) -> Result<ProjectName, String> {
        self.row
            .project
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())
    }
    fn agent(&self) -> Result<AgentName, String> {
        self.row
            .agent
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())
    }
    fn operation(&self) -> Result<OperationName, String> {
        self.row
            .turn_operation
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())
    }
    fn revision(&self) -> Result<RevisionId, String> {
        // The pointer can advance while a turn still runs (or resumes) on
        // the old bundle. Unknown legacy pods retain the pointer fallback.
        let revision = if self.pod_revision.is_empty() {
            &self.row.revision
        } else {
            &self.pod_revision
        };
        revision
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())
    }
}

/// A newer ready revision whose grants should be pushed to the live session.
struct GrantRefresh {
    revision: String,
    compiled: CompiledRevision,
    digest: String,
}

/// Selects which revision (if any) a live session should inspect for updated
/// grants. An explicit session upgrade (`row_revision != pod_revision`)
/// always wins; otherwise follow the agent's `stable` endpoint unless the
/// session is running on a distinct canary revision.
fn grant_candidate_revision(
    row_revision: &str,
    pod_revision: &str,
    stable_endpoint: Option<(&str, Option<&str>)>,
) -> Option<String> {
    if row_revision != pod_revision {
        return Some(row_revision.to_owned());
    }
    let (stable, canary) = stable_endpoint?;
    if canary == Some(row_revision) && stable != row_revision {
        return None;
    }
    Some(stable.to_owned())
}

fn has_gateway_model(grants: &[daimyo_types::crd::GrantSpec]) -> bool {
    grants
        .iter()
        .any(|g| g.model.as_ref().is_some_and(|m| m.gateway))
}

/// The grant expiry: the session's lifetime, but never more than 8 h out (X5).
fn grant_expiry(session_expires: DateTime<Utc>, now: DateTime<Utc>) -> DateTime<Utc> {
    session_expires.min(now + chrono_duration(GRANT_WINDOW))
}

/// Whether grants expiring at `grants_expire` are due for renewal (X5):
/// they lapse within [`GRANT_RENEW_LEAD`] and a set minted `now` would
/// outlive them. Grants that already last as long as the session never
/// are, so a session that lives under 8 h mints once per pod, and a longer
/// one once per 7.5 h window.
fn renewal_due(
    grants_expire: Option<DateTime<Utc>>,
    session_expires: DateTime<Utc>,
    now: DateTime<Utc>,
) -> bool {
    let Some(expires) = grants_expire else {
        return false;
    };
    expires - now <= chrono_duration(GRANT_RENEW_LEAD)
        && grant_expiry(session_expires, now) > expires
}

/// The non-secret environment the agent container receives (§13.3).
fn agent_env(
    session: &SessionId,
    grants: &daimyo_types::grants::GrantsFile,
    memory: &[daimyo_types::memory::PodMount],
    generation: Option<&str>,
) -> std::collections::BTreeMap<String, String> {
    let mut vars = std::collections::BTreeMap::new();
    vars.insert(env::TASK_ID.to_owned(), session.to_string());
    // Session pods also name the session: the harness pre-spawns that
    // session's CLI at pod start, so the first message after `:warm`
    // reuses a ready process instead of paying the CLI's cold start.
    vars.insert(env::SESSION_ID.to_owned(), session.to_string());
    // The session's root span (§15.4), the same on every launch.
    vars.insert(
        env::TRACEPARENT.to_owned(),
        crate::TraceContext::for_session(session).traceparent(),
    );
    if let Some(generation) = generation {
        vars.insert(
            crate::session::jobs::GENERATION_ENV.to_owned(),
            generation.to_owned(),
        );
    }
    vars.insert(
        env::MODEL_BASE_URL.to_owned(),
        format!("http://127.0.0.1:{}/v1", ports::MODEL),
    );
    vars.insert(
        env::GIT_BASE_URL.to_owned(),
        format!("http://127.0.0.1:{}", ports::GIT),
    );
    vars.insert(
        env::API_URL.to_owned(),
        format!("http://127.0.0.1:{}", ports::API),
    );
    vars.insert(env::WORKSPACE.to_owned(), "/workspace".to_owned());
    vars.insert(env::CONFIG.to_owned(), "/run/config/bundle.json".to_owned());
    // The session's local MCP endpoints (§9.1, §13.3).
    let mut names: Vec<&str> = grants
        .grants
        .iter()
        .filter_map(|grant| match grant {
            daimyo_types::grants::IssuedGrant::Mcp { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .chain((!grants.calls.is_empty()).then_some("agents"))
        .collect();
    // Every session pod gets ask_user, and memory_search when it has memory mounts.
    names.push(daimyo_types::contract::BUILTIN_MCP_SERVER);
    if let Some(servers) = env::mcp_servers_json(&names) {
        vars.insert(env::MCP_SERVERS.to_owned(), servers);
    }
    if let Some(mounts) = daimyo_types::memory::pod_mounts_json(memory) {
        vars.insert(env::MEMORY.to_owned(), mounts);
    }
    // One local reverse-proxy URL per `http` grant (§9.1, §13.3).
    vars.extend(env::http_grant_vars(&grants.grants));
    // An `s3` grant points the AWS SDK at the sidecar (§9.1). The
    // credentials are dummies the sidecar strips; the real key stays server-side.
    if grants
        .grants
        .iter()
        .any(|grant| matches!(grant, daimyo_types::grants::IssuedGrant::S3 { .. }))
    {
        let region = grants.grants.iter().find_map(|grant| match grant {
            daimyo_types::grants::IssuedGrant::S3 { region, .. } => Some(region.clone()),
            _ => None,
        });
        vars.insert(
            env::AWS_ENDPOINT_URL.to_owned(),
            format!("http://127.0.0.1:{}", ports::S3),
        );
        vars.insert(
            env::AWS_ACCESS_KEY_ID.to_owned(),
            env::S3_DUMMY_KEY.to_owned(),
        );
        vars.insert(
            env::AWS_SECRET_ACCESS_KEY.to_owned(),
            env::S3_DUMMY_SECRET.to_owned(),
        );
        if let Some(region) = region {
            vars.insert(env::AWS_REGION.to_owned(), region);
        }
    }
    // A journalling pod tells its agent so: the SDK posts its events, and the
    // sidecar tags each archived state with the turn it was captured in (§8.7).
    if grants.journal.is_some() {
        vars.insert(env::JOURNAL.to_owned(), "1".to_owned());
    }
    vars
}

/// Finishes a session's pod and revokes the grants minted for its hot
/// period. Failures are logged; the pod's own deadline is the backstop.
async fn tear_down_pod(deps: &EngineDeps, session: &SessionId, pod_handle: Option<Value>) -> bool {
    let mut finished = true;
    if let Some(handle) = pod_handle.map(Handle)
        && let Err(err) = deps.backend.finish(&handle).await
    {
        warn!(%session, error = %err, "finishing the session pod failed");
        finished = false;
    }
    // The session's last spend is read before its keys are revoked (§8.4).
    crate::completion::settle_session_spend(deps, session, true).await;
    let cleanup = async {
        let workload = Workload::Session(session.clone());
        let mut tx = deps.store.engine_tx().await?;
        deps.broker.revoke(&mut tx, &workload).await?;
        sessions::set_pod_handle(&mut tx, session, None).await?;
        sessions::set_grants_expires_at(&mut tx, session, None).await?;
        if finished
            && daimyo_store::grant_state::get_session(&mut tx, session)
                .await
                .ok()
                .flatten()
                .is_some_and(|gs| gs.grant_revoked_epoch.is_some())
        {
            let _ = daimyo_store::grant_state::mark_session_drained(&mut tx, session).await;
        }
        tx.commit().await?;
        Ok::<_, SupError>(())
    }
    .await;
    if let Err(err) = &cleanup {
        warn!(%session, error = %err, "revoking the session grants and clearing its pod failed");
    }
    crate::completion::rebase_session_spend(deps, session).await;
    finished && cleanup.is_ok()
}

/// Moves a single non-terminal turn row to a terminal failure state with
/// `failure_message`, writing no rejected result payload, and returns any
/// admitted child calls to settle after commit.
async fn fail_turn_row(
    conn: &mut sqlx::PgConnection,
    turn: &tasks::TaskRow,
    failure_message: &str,
) -> Result<Vec<TaskId>, SupError> {
    let task = turn.task_id().map_err(|e| SupError::Other(e.to_string()))?;
    let events = turn_events(turn).map_err(SupError::Other)?;
    let mut state = turn.state;
    let mut admitted = Vec::new();
    while !state.is_terminal() {
        let input = match state {
            TaskState::Pending => TaskInput::Admit,
            TaskState::Admitted => TaskInput::Launched,
            TaskState::Starting | TaskState::Running => TaskInput::AgentFailed,
            TaskState::Canceling => TaskInput::CancelDone { deadline: false },
            _ => break,
        };
        let (to, reason) =
            next_state(state, input).map_err(|err| SupError::Other(err.to_string()))?;
        let transitioned = tasks::transition(
            conn,
            &task,
            state,
            to,
            reason,
            TaskPatch {
                failure_message: to.is_terminal().then(|| failure_message.to_owned()),
                ended: to.is_terminal(),
                ..TaskPatch::default()
            },
            events.state(to, reason),
            &events.state_subject(),
        )
        .await?;
        admitted.extend(transitioned.admitted_calls);
        state = to;
    }
    Ok(admitted)
}

/// Ends every open turn of a closing session, in the caller's transaction
/// (§11a.2): queued turns are canceled before they launch, in-flight ones
/// pass through `canceling` to `canceled`. Returns the ended turns, to be
/// settled once the transaction commits.
pub(super) async fn end_open_turns(
    conn: &mut sqlx::PgConnection,
    session: &SessionId,
) -> Result<Vec<TaskId>, SupError> {
    let (ended, _admitted) = end_open_turns_with_message(conn, session, None).await?;
    Ok(ended)
}

/// [`end_open_turns`] recording an optional fixed, content-free
/// `failure_message` on each ended turn and returning admitted child calls.
async fn end_open_turns_with_message(
    conn: &mut sqlx::PgConnection,
    session: &SessionId,
    failure_message: Option<&str>,
) -> Result<(Vec<TaskId>, Vec<TaskId>), SupError> {
    let turns = sessions::turns(conn, session).await?;
    let mut ended = Vec::new();
    let mut admitted = Vec::new();
    for turn in turns {
        if turn.state.is_terminal() {
            continue;
        }
        let task = turn.task_id().map_err(|e| SupError::Other(e.to_string()))?;
        let events = turn_events(&turn).map_err(SupError::Other)?;
        let mut state = turn.state;
        while !state.is_terminal() {
            let input = match state {
                TaskState::Canceling => TaskInput::CancelDone { deadline: false },
                _ => TaskInput::Cancel { deadline: false },
            };
            let (to, reason) =
                next_state(state, input).map_err(|err| SupError::Other(err.to_string()))?;
            let transitioned = tasks::transition(
                conn,
                &task,
                state,
                to,
                reason,
                TaskPatch {
                    ended: to.is_terminal(),
                    failure_message: to
                        .is_terminal()
                        .then(|| failure_message.map(str::to_owned))
                        .flatten(),
                    ..TaskPatch::default()
                },
                events.state(to, reason),
                &events.state_subject(),
            )
            .await?;
            admitted.extend(transitioned.admitted_calls);
            state = to;
        }
        ended.push(task);
    }
    Ok((ended, admitted))
}

/// Finishes what a committed close left (§11a.2): the pod and sandboxes are
/// released ([`release_closed_resources`]) whether or not a supervisor holds
/// the session, the turns [`end_open_turns`] ended are settled and the session
/// is archived.
///
/// It runs off the closing request: the close has committed, and the save
/// alone may take up to [`EngineConfig::snapshot_timeout`].
///
/// [`EngineConfig::snapshot_timeout`]: crate::EngineConfig::snapshot_timeout
pub(crate) fn release_closed(deps: &Arc<EngineDeps>, session: SessionId, ended: Vec<TaskId>) {
    let deps = deps.clone();
    tokio::spawn(async move { release(&deps, &session, &ended).await });
}

/// [`release_closed`]'s work, awaited.
async fn release(deps: &Arc<EngineDeps>, session: &SessionId, ended: &[TaskId]) {
    // The ended turns settle first: their spend is read from keys the pod release revokes.
    for task in ended {
        crate::completion::settle_flagged_calls(deps, task).await;
        crate::completion::settle_terminal(deps, task).await;
    }
    crate::session::jobs::cancel_stopping_children(
        deps,
        session,
        &format!("session {session} closed"),
    )
    .await;
    release_closed_resources(deps, session).await;
    super::transcript::archive(deps, session).await;
}

/// Releases resources for every committed close, even a cold session with
/// no pod. Concurrent API and supervisor callers may repeat sandbox cleanup;
/// the cleaner is idempotent, independently of which caller takes the pod.
///
/// Refuses to tear down pods or delete workspace PVCs unless the session row
/// is durably in [`SessionState::Closed`].
async fn release_closed_resources(deps: &EngineDeps, session: &SessionId) {
    let is_closed = match deps.store.engine_conn().await {
        Ok(mut conn) => match sessions::get(&mut conn, session).await {
            Ok(Some(row)) if row.state == SessionState::Closed => true,
            Ok(Some(row)) => {
                warn!(
                    %session,
                    state = ?row.state,
                    "refusing to release closed-session resources for non-closed session"
                );
                false
            }
            Ok(None) => false,
            Err(err) => {
                warn!(%session, error = %SupError::from(err), "reading session state before resource cleanup failed");
                false
            }
        },
        Err(err) => {
            warn!(%session, error = %SupError::from(err), "acquiring connection before resource cleanup failed");
            false
        }
    };
    if !is_closed {
        return;
    }
    release_pod(deps, session).await;
    // Cooling, a vanished pod and a rewind use tear_down_pod instead: the
    // sandboxes outlive the pod and only closing authorizes their removal.
    crate::completion::cleanup_workload_sandboxes(deps, &Workload::Session(session.clone())).await;
    release_workspace_volume(deps, session).await;
}

/// Deletes the persistent workspace PVC (and any unreferenced VolumeSnapshot)
/// belonging to a closed session. Failures are logged and retried by the
/// orphan task-object reaper.
async fn release_workspace_volume(deps: &EngineDeps, session: &SessionId) {
    let row = match deps.store.engine_tx().await {
        Ok(mut tx) => match sessions::get(&mut tx, session).await {
            Ok(row) => {
                let _ = tx.commit().await;
                row
            }
            Err(err) => {
                warn!(%session, error = %SupError::from(err), "reading closed session for workspace cleanup failed");
                return;
            }
        },
        Err(err) => {
            warn!(%session, error = %SupError::from(err), "opening transaction for workspace cleanup failed");
            return;
        }
    };
    let Some(row) = row else {
        return;
    };
    if row.state != SessionState::Closed {
        warn!(
            %session,
            state = ?row.state,
            "refusing to delete workspace volume for non-closed session"
        );
        return;
    }
    let Ok(org) = row.org() else {
        return;
    };
    let namespace = daimyo_types::crd::tasks_namespace(&org);
    let mut pvc_ok = true;
    if let Some(pvc) = &row.workspace_pvc {
        if let Err(err) = deps.backend.delete_workspace_pvc(&namespace, pvc).await {
            warn!(%session, %pvc, error = %err, "deleting closed session workspace PVC failed");
            pvc_ok = false;
        }
    } else if deps.cfg.workspace_pvc.is_some()
        && deps.backend.supports_workspace_pvc()
        && row.runtime == "pod"
    {
        // Best-effort cleanup if a first start created the PVC before failing.
        let deterministic =
            daimyo_launcher::workspace_pvc_name(&Workload::Session(session.clone()));
        if let Err(err) = deps
            .backend
            .delete_workspace_pvc(&namespace, &deterministic)
            .await
        {
            warn!(%session, pvc = %deterministic, error = %err, "deleting closed session workspace PVC failed");
            pvc_ok = false;
        }
    }
    if let Some(snap) = &row.workspace_snapshot {
        let referenced = match deps.store.engine_tx().await {
            Ok(mut tx) => {
                match sessions::any_referencing_snapshot(&mut tx, &org, snap, Some(session)).await {
                    Ok(referenced) => {
                        let _ = tx.commit().await;
                        referenced
                    }
                    Err(err) => {
                        warn!(%session, snapshot = %snap, error = %SupError::from(err), "checking snapshot references failed; preserving snapshot");
                        true
                    }
                }
            }
            Err(err) => {
                warn!(%session, snapshot = %snap, error = %SupError::from(err), "opening tx for snapshot reference check failed; preserving snapshot");
                true
            }
        };
        if !referenced
            && let Err(err) = deps
                .backend
                .delete_workspace_snapshot(&namespace, snap)
                .await
        {
            warn!(%session, snapshot = %snap, error = %err, "deleting closed session workspace VolumeSnapshot failed");
        }
    }
    if pvc_ok
        && (row.workspace_pvc.is_some() || row.workspace_snapshot.is_some())
        && let Ok(mut tx) = deps.store.engine_tx().await
    {
        if let Err(err) = sessions::clear_workspace_volume(&mut tx, session).await {
            warn!(%session, error = %SupError::from(err), "clearing closed session workspace columns failed");
        } else {
            let _ = tx.commit().await;
        }
    }
}

/// Releases a closed session's pod exactly once across replicas: takes the
/// pod handle ([`sessions::take_pod_handle`]), saves the workspace through
/// it, deletes the pod and revokes the grants. A caller that finds the pod
/// already taken (the closing call and the supervisor both try) does
/// nothing; the sweep revokes a closed session's grants if no one releases
/// it. A failed or timed-out save is logged and counted, and the pod still
/// goes.
async fn release_pod(deps: &EngineDeps, session: &SessionId) {
    // The last spend is read before the keys are revoked below (§8.4).
    crate::completion::settle_session_spend(deps, session, true).await;
    let taken = match deps.store.engine_tx().await {
        Ok(mut tx) => match sessions::take_pod_handle(&mut tx, session).await {
            Ok(handle) => tx.commit().await.ok().and(handle),
            Err(err) => {
                warn!(%session, error = %SupError::from(err), "taking the closed session's pod failed");
                None
            }
        },
        Err(err) => {
            warn!(%session, error = %SupError::from(err), "taking the closed session's pod failed");
            None
        }
    };
    let Some(handle) = taken.map(Handle) else {
        return;
    };
    let row = match deps.store.engine_tx().await {
        Ok(mut tx) => sessions::get(&mut tx, session).await.ok().flatten(),
        Err(_) => None,
    };
    if let Some(row) = &row
        && let Err(err) = save_workspace(deps, row, &handle).await
    {
        warn!(%session, error = %err, "saving the workspace on close failed");
    }
    if tear_down_pod(deps, session, Some(handle.0.clone())).await {
        let cleared = async {
            let mut conn = deps.store.engine_conn().await?;
            sessions::clear_finished_closed_pod(&mut conn, session, &handle.0).await
        }
        .await;
        if let Err(error) = cleared {
            warn!(%session, %error, "clearing finished closed pod failed; retiring cleanup retries");
        }
    }
}

/// Syncs a session pod's memory mounts before its workspace is packed
/// (§11c.3). A session whose revision declares no mounts is a no-op: its
/// sidecar holds no sync configuration. Failures are logged and metered
/// inside [`crate::memory::sync_mount`] and never block the snapshot.
async fn sync_pod_memory(deps: &EngineDeps, row: &sessions::SessionRow, handle: &Handle) {
    let compiled = match deps.store.engine_tx().await {
        Ok(mut tx) => load_compiled(&mut tx, row).await,
        Err(err) => {
            warn!(session = %row.id, error = %SupError::from(err), "memory sync skipped: no transaction");
            return;
        }
    };
    let Ok(compiled) = compiled else {
        return;
    };
    let Ok(org) = row.org_id.parse::<OrgName>() else {
        warn!(session = %row.id, "memory sync skipped: bad org id");
        return;
    };
    // A session pod mounts memory exactly when the session holds a store.
    let Ok(session) = row.id.parse::<SessionId>() else {
        warn!(session = %row.id, "memory sync skipped: bad session id");
        return;
    };
    if !crate::memory::holds_memory(deps, &org, &compiled.memory, &Workload::Session(session)).await
    {
        return;
    }
    crate::memory::sync_mount(deps, &org, handle).await;
}

/// Packs the session's `/workspace` through its pod's sidecar into the org
/// bucket and records the object (§11a.2). Returns the new key and
/// sequence; `None` when the session has no pod or the replica no archive.
/// The pod's memory mounts are synced before the packing starts (§11c.3).
async fn save_workspace(
    deps: &EngineDeps,
    row: &sessions::SessionRow,
    handle: &Handle,
) -> Result<Option<(String, i32)>, SupError> {
    if row.workspace_pvc.is_some() {
        sync_pod_memory(deps, row, handle).await;
        return Ok(None);
    }
    let Some(archive) = &deps.archive else {
        return Ok(None);
    };
    use crate::metrics::SnapshotFailureReason;

    let failed = |reason, error| {
        SupError::Other(snapshot_failure(&deps.metrics, &row.org_id, reason, error))
    };
    sync_pod_memory(deps, row, handle).await;
    let session = row
        .session_id()
        .map_err(|e| failed(SnapshotFailureReason::Session, e.to_string()))?;
    let seq = row.snapshot_seq + 1;
    let key = daimyo_archive::session_workspace_key(
        &row.project,
        &row.agent,
        session.as_ref(),
        u64::try_from(seq).unwrap_or(0),
    );
    let bucket = org_bucket(deps, &row.org_id).await.map_err(|err| {
        snapshot_failure(
            &deps.metrics,
            &row.org_id,
            SnapshotFailureReason::Bucket,
            err,
        )
    })?;
    let workspace = daimyo_archive::SessionWorkspace::new(archive.stores().clone());
    let url = workspace
        .presign_put(&bucket, &key, PRESIGN_TTL)
        .await
        .map_err(|err| failed(SnapshotFailureReason::Presign, err.to_string()))?;
    let args = vec![
        "snapshot".to_owned(),
        "--url".to_owned(),
        url.to_string(),
        "--dir".to_owned(),
        "/workspace".to_owned(),
    ];
    let recorded = match deps
        .backend
        .exec_in_sidecar(handle, &args, deps.cfg.snapshot_timeout)
        .await
    {
        // The exec status says the command exited 0; the result line on
        // stdout says what it stored. Logs go to stderr and are ignored.
        Ok(output) => match snapshot_result(&output.stdout) {
            Some(result) => {
                deps.metrics
                    .observe_snapshot_changed_files(&row.org_id, result.changed_files);
                tracing::info!(%session, %key, bytes = result.bytes, sha256 = %result.sha256, "saved the session workspace");
                record_workspace(
                    deps,
                    &session,
                    &key,
                    seq,
                    result.bytes,
                    result.journal_position,
                )
                .await
                .map_err(|err| {
                    snapshot_failure(
                        &deps.metrics,
                        &row.org_id,
                        SnapshotFailureReason::Record,
                        err,
                    )
                })
            }
            None => Err(failed(
                SnapshotFailureReason::Result,
                format!(
                    "the snapshot exited 0 but printed no result: {}",
                    String::from_utf8_lossy(&output.stdout)
                ),
            )),
        },
        Err(daimyo_launcher::LaunchError::ExecTimeout(timeout)) => {
            deps.metrics.observe_snapshot(&row.org_id, "timed_out");
            return Err(failed(
                SnapshotFailureReason::Timeout,
                format!("the workspace snapshot did not finish within {timeout:?}"),
            ));
        }
        Err(err) => Err(failed(SnapshotFailureReason::Exec, err.to_string())),
    };
    deps.metrics.observe_snapshot(
        &row.org_id,
        if recorded.is_ok() { "saved" } else { "failed" },
    );
    recorded.map(|()| Some((key, seq)))
}

/// Count failures without changing the error or the supervisor's retry path.
fn snapshot_failure<T>(
    metrics: &crate::metrics::Metrics,
    org: &str,
    reason: crate::metrics::SnapshotFailureReason,
    error: T,
) -> T {
    metrics.observe_snapshot_failure(org, reason);
    error
}

/// What `daimyo-sidecar snapshot` prints on stdout once the object is
/// stored: one JSON line `{bytes, sha256, changed_files, journal_position}` (§11a.2).
#[derive(serde::Deserialize)]
struct SnapshotResult {
    bytes: u64,
    sha256: String,
    #[serde(default)]
    changed_files: u64,
    #[serde(default)]
    journal_position: Option<daimyo_archive::journal::JournalPosition>,
}

/// The last stdout line that is a snapshot result.
fn snapshot_result(stdout: &[u8]) -> Option<SnapshotResult> {
    String::from_utf8_lossy(stdout)
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str(line.trim()).ok())
}

/// Records the saved workspace object `key` as the session's latest, with
/// the size the sidecar printed: the cold-resume histogram's `workspace`
/// bucket comes from it (§15.4).
async fn record_workspace(
    deps: &EngineDeps,
    session: &SessionId,
    key: &str,
    seq: i32,
    bytes: u64,
    position: Option<daimyo_archive::journal::JournalPosition>,
) -> Result<(), SupError> {
    let mut tx = deps.store.engine_tx().await?;
    sessions::set_workspace(
        &mut tx,
        session,
        key,
        seq,
        Some(i64::try_from(bytes).unwrap_or(i64::MAX)),
    )
    .await?;
    let watermark = position
        .map(|position| {
            daimyo_store::jsonb::encode(&json!({"workspace": key, "position": position}))
        })
        .transpose()?;
    sqlx::query("UPDATE sessions SET workspace_journal_position = $2 WHERE id = $1")
        .bind(session.as_str())
        .bind(watermark)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

fn snapshot_covers(
    saved: Option<&Value>,
    key: &str,
    current: &daimyo_archive::journal::JournalPosition,
) -> bool {
    let Some(saved) = saved else { return false };
    if saved.get("workspace").and_then(Value::as_str) != Some(key) {
        return false;
    }
    saved
        .get("position")
        .and_then(|position| {
            serde_json::from_value::<daimyo_archive::journal::JournalPosition>(position.clone())
                .ok()
        })
        .is_some_and(|position| position.covers(current))
}

/// The bucket an org's workspace objects live in.
pub(crate) async fn org_bucket(deps: &EngineDeps, org: &str) -> Result<String, SupError> {
    let mut tx = deps.store.engine_tx().await?;
    let row = daimyo_store::orgs::get(&mut tx, org)
        .await?
        .ok_or_else(|| "org is gone".to_owned())?;
    let spec: daimyo_types::crd::OrgSpec =
        serde_json::from_value(row.spec).map_err(|e| e.to_string())?;
    Ok(spec.storage.bucket)
}

/// The events a turn emits, named like a one-shot task's.
fn turn_events(row: &tasks::TaskRow) -> Result<TaskEvents, String> {
    Ok(TaskEvents::new(
        &row.org_id
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())?,
        &row.project
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())?,
        &row.agent
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())?,
        &row.task_id().map_err(|e| e.to_string())?,
    ))
}

/// Only an explicit intent resumes; outcome feedback also clears its A2A id.
fn resume_pending(turn: &tasks::TaskRow) -> bool {
    turn.backend_handle
        .as_ref()
        .and_then(|value| value.get("durable_resume_pending"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// A turn's task id plus its outcome and durable-resume attempt numbers.
/// Resends within that attempt keep the id; a replacement pod starts a new
/// delivery without confusing it with the lost pod's message (§8.5, §8.7).
fn delivery_id(turn: &tasks::TaskRow) -> Result<String, String> {
    let task = turn.task_id().map_err(|e| e.to_string())?;
    let delivery = match crate::outcome::resolved_of(turn).map_or(0, |outcome| outcome.iteration) {
        0 => task.to_string(),
        attempt => format!("{task}:{attempt}"),
    };
    Ok(if turn.resumes_used > 0 {
        format!("{delivery}:resume:{}", turn.resumes_used)
    } else {
        delivery
    })
}

/// Loads the revision the session pins.
async fn load_compiled(
    conn: &mut sqlx::PgConnection,
    row: &sessions::SessionRow,
) -> Result<CompiledRevision, SupError> {
    let stored = revisions::get(conn, &row.org_id, &row.agent, &row.revision)
        .await?
        .ok_or_else(|| format!("revision {} of {} is gone", row.revision, row.agent))?;
    serde_json::from_value(stored.compiled).map_err(|e| e.to_string().into())
}

fn chrono_duration(duration: Duration) -> chrono::Duration {
    chrono::Duration::from_std(duration).unwrap_or(chrono::Duration::MAX)
}

/// Whether delivering a turn failed before the agent could answer, so the
/// cached pod URL is worth locating again (§8.5). A protocol or agent error
/// is not: the pod answered.
fn delivery_unreachable(error: &str) -> bool {
    let error = error.to_ascii_lowercase();
    const MARKERS: &[&str] = &[
        "error sending request",
        "connection refused",
        "connection reset",
        "connect error",
        "tcp connect",
        "dns error",
        "timed out",
        "operation timed out",
        "network is unreachable",
        "no route to host",
        "broken pipe",
    ];
    MARKERS.iter().any(|marker| error.contains(marker))
}

/// How long after a turn's admission an unreadable session spend is retried
/// before the turn fails closed: longer than a model gateway restart.
const SPEND_READING_GRACE: chrono::Duration = chrono::Duration::minutes(5);

/// What the background-budget gate decides for one admitted turn (§11a.9).
#[derive(Debug, PartialEq)]
enum BudgetGate {
    /// The turn may start.
    Open,
    /// The session's background budget is spent.
    Spent,
    /// The spend could not be read; supervision retries the turn.
    Retry(String),
    /// The spend stayed unreadable past [`SPEND_READING_GRACE`].
    Unreadable(String),
}

impl BudgetGate {
    /// The failure a refused turn ends with, `None` for a turn that starts or
    /// is retried.
    fn refusal(&self) -> Option<(String, daimyo_types::task::FailureReason)> {
        use daimyo_types::task::FailureReason;
        match self {
            BudgetGate::Open | BudgetGate::Retry(_) => None,
            BudgetGate::Spent => Some((
                "the session background budget is spent".to_owned(),
                FailureReason::Budget,
            )),
            BudgetGate::Unreadable(error) => Some((
                format!(
                    "the session spend could not be read for {} minutes, so the turn did not start: {error}",
                    SPEND_READING_GRACE.num_minutes()
                ),
                FailureReason::Start,
            )),
        }
    }
}

/// Decides the gate from a spend `reading` against `budget`, `waited` after
/// the turn's admission: a reading that fails is retried within the grace
/// and fails closed after it, never as a spent budget.
fn budget_gate(reading: Result<f64, String>, budget: f64, waited: chrono::Duration) -> BudgetGate {
    match reading {
        Ok(spent) if spent < budget => BudgetGate::Open,
        Ok(_) => BudgetGate::Spent,
        Err(error) if waited < SPEND_READING_GRACE => BudgetGate::Retry(error),
        Err(error) => BudgetGate::Unreadable(error),
    }
}

/// Maximum hops followed through `forked_from` / `parent_session` when
/// resolving a session's root cache affinity key.
const MAX_CACHE_AFFINITY_DEPTH: usize = 32;

/// Abstraction over session lineage lookup so root cache-affinity resolution
/// can be unit tested without a database.
trait SessionLinkLookup {
    async fn parent_links(&mut self, id: &str) -> Option<(Option<String>, Option<String>)>;
}

impl SessionLinkLookup for sqlx::PgConnection {
    async fn parent_links(&mut self, id: &str) -> Option<(Option<String>, Option<String>)> {
        let session_id = SessionId::new(id).ok()?;
        match sessions::get(self, &session_id).await {
            Ok(Some(parent)) => Some((parent.forked_from, parent.parent_session)),
            Ok(None) => None,
            Err(err) => {
                warn!(ancestor = %id, error = %SupError::from(err), "failed to load ancestor session for cache affinity");
                None
            }
        }
    }
}

/// Walks `forked_from` / `parent_session` pointers up to the root session ID
/// so forked and child sessions inherit their root session's prompt-cache
/// affinity shard while keeping distinct `session.id`s for billing and logs.
///
/// Returns `None` when neither link is set (or on a self-link), keeping
/// original root sessions' `LaunchSpec` unchanged so the runner falls back to
/// `session.id`.
async fn resolve_cache_affinity<L: SessionLinkLookup + ?Sized>(
    lookup: &mut L,
    session_id: &str,
    forked_from: Option<&str>,
    parent_session: Option<&str>,
) -> Option<String> {
    let first = forked_from
        .filter(|s| !s.is_empty())
        .or_else(|| parent_session.filter(|s| !s.is_empty()))?;
    let mut visited = std::collections::HashSet::with_capacity(8);
    visited.insert(session_id.to_owned());
    let mut root = session_id.to_owned();
    let mut cursor = first.to_owned();
    for _ in 0..MAX_CACHE_AFFINITY_DEPTH {
        if !visited.insert(cursor.clone()) {
            break;
        }
        root = cursor.clone();
        let Some((next_forked, next_parent)) = lookup.parent_links(&cursor).await else {
            break;
        };
        let Some(next) = next_forked
            .filter(|s| !s.is_empty())
            .or_else(|| next_parent.filter(|s| !s.is_empty()))
        else {
            break;
        };
        cursor = next;
    }
    (root != session_id).then_some(root)
}

#[cfg(test)]
mod tests {
    use super::{
        BudgetGate, RETRY_BACKOFF_CAP, SPEND_READING_GRACE, budget_gate, grant_expiry, renewal_due,
        retry_backoff,
    };
    use chrono::{Duration as Span, Utc};
    use std::collections::HashMap;
    use std::time::Duration;

    #[test]
    fn session_env_always_exposes_builtin_mcp_server() {
        let session =
            daimyo_types::ids::SessionId::new(ulid::Ulid::generate().to_string()).unwrap();
        let grants = daimyo_types::grants::GrantsFile::new(
            daimyo_types::workload::Workload::Session(session.clone()),
            vec![],
        );
        let env = super::agent_env(&session, &grants, &[], None);
        assert_eq!(
            env.get("DAIMYO_MCP_SERVERS").map(String::as_str),
            Some(r#"[{"name":"daimyo","url":"http://127.0.0.1:15006/daimyo/mcp"}]"#)
        );
        assert_eq!(
            env.get("TRACEPARENT"),
            Some(&crate::TraceContext::for_session(&session).traceparent()),
            "the session pod continues the session's trace"
        );
    }

    #[test]
    fn missed_deferred_claim_gets_a_bounded_follow_up_without_busy_polling() {
        let now = tokio::time::Instant::now();
        let due = now + Duration::from_millis(250);
        let session =
            daimyo_types::ids::SessionId::new(ulid::Ulid::generate().to_string()).unwrap();
        let mut deferred = std::collections::HashMap::from([(session, due)]);
        let backstop = Duration::from_secs(60);
        assert_eq!(
            super::deferred_claim_deadline(&mut deferred, now, backstop),
            due
        );
        let missed = due + Duration::from_millis(1);
        assert_eq!(
            super::deferred_claim_deadline(&mut deferred, missed, backstop),
            due + Duration::from_millis(250)
        );
        assert_eq!(
            deferred.len(),
            1,
            "an elapsed deadline survives a missed claim"
        );
        let expired = due + Duration::from_millis(250);
        assert_eq!(
            super::deferred_claim_deadline(&mut deferred, expired, backstop),
            expired + backstop
        );
        assert!(deferred.is_empty(), "retry grace is bounded");
    }

    #[test]
    fn journal_restore_fallback_requires_covering_snapshot_bound_to_object() {
        use daimyo_archive::journal::JournalPosition;
        use serde_json::json;

        let current = JournalPosition {
            last_sequence: 12,
            generation: 3,
            increments: 2,
            base_sha256: "base-sha".to_owned(),
            state_lineage: vec!["base".to_owned(), "inc-1".to_owned(), "inc-2".to_owned()],
        };
        let saved = |position: &JournalPosition| json!({"workspace": "workspace-2.tar.zst", "position": position});
        assert!(!super::snapshot_covers(
            None,
            "workspace-2.tar.zst",
            &current
        ));
        assert!(super::snapshot_covers(
            Some(&saved(&current)),
            "workspace-2.tar.zst",
            &current
        ));
        let mut newer = current.clone();
        newer.last_sequence = 13;
        newer.increments = 3;
        newer.state_lineage.push("inc-3".to_owned());
        assert!(super::snapshot_covers(
            Some(&saved(&newer)),
            "workspace-2.tar.zst",
            &current
        ));
        let mut older_event = current.clone();
        older_event.last_sequence = 11;
        let mut older_state = current.clone();
        older_state.increments = 1;
        older_state.state_lineage.pop();
        let mut different_base = newer.clone();
        different_base.base_sha256 = "other-base-sha".to_owned();
        let mut divergent_increment = newer.clone();
        divergent_increment.state_lineage[1] = "different-inc-1".to_owned();
        let mut missing_lineage = newer.clone();
        missing_lineage.state_lineage.clear();
        for unsafe_position in [
            older_event,
            older_state,
            different_base,
            divergent_increment,
            missing_lineage,
        ] {
            assert!(!super::snapshot_covers(
                Some(&saved(&unsafe_position)),
                "workspace-2.tar.zst",
                &current
            ));
        }
        assert!(!super::snapshot_covers(
            Some(&saved(&current)),
            "different-snapshot",
            &current
        ));
        let legacy = json!({"workspace": "workspace-2.tar.zst", "position": {
            "lastSequence": 99, "generation": 99, "increments": 99
        }});
        assert!(!super::snapshot_covers(
            Some(&legacy),
            "workspace-2.tar.zst",
            &current
        ));
    }

    #[test]
    fn old_snapshot_results_do_not_prove_journal_coverage() {
        let result = super::snapshot_result(br#"{"bytes":4,"sha256":"abc"}"#).unwrap();
        assert!(result.journal_position.is_none());
        assert_eq!(result.changed_files, 0);
    }

    #[test]
    fn snapshot_results_parse_changed_file_counts() {
        let result =
            super::snapshot_result(br#"{"bytes":4,"sha256":"abc","changed_files":3}"#).unwrap();
        assert_eq!(result.changed_files, 3);
        assert!(result.journal_position.is_none());
        assert!(
            super::snapshot_result(br#"{"bytes":4,"sha256":"abc","changed_files":-1}"#,).is_none()
        );
    }

    #[test]
    fn restore_recovery_outcomes_are_visible_in_metrics() {
        let metrics = crate::metrics::Metrics::new();
        metrics.observe_restore_failure("org", "cold");
        metrics.observe_restore_failure("org", "snapshot_fallback");
        let body = metrics.render();
        assert!(
            body.contains("daimyo_session_restore_failures_total{org=\"org\",outcome=\"cold\"} 1")
        );
        assert!(body.contains(
            "daimyo_session_restore_failures_total{org=\"org\",outcome=\"snapshot_fallback\"} 1"
        ));
    }

    #[test]
    fn snapshot_failures_expose_preparation_and_exec_reasons_without_changing_errors() {
        use crate::metrics::{Metrics, SnapshotFailureReason};

        let metrics = Metrics::new();
        for (reason, label) in [
            (SnapshotFailureReason::Session, "session"),
            (SnapshotFailureReason::Bucket, "bucket"),
            (SnapshotFailureReason::Presign, "presign"),
            (SnapshotFailureReason::Exec, "exec"),
            (SnapshotFailureReason::Timeout, "timeout"),
            (SnapshotFailureReason::Result, "result"),
            (SnapshotFailureReason::Record, "record"),
        ] {
            let error = format!("snapshot {label} failed: original detail");
            assert_eq!(
                super::snapshot_failure(&metrics, "o", reason, error.clone()),
                error
            );
            assert!(metrics.render().contains(&format!(
                "daimyo_session_snapshot_failures_total{{org=\"o\",reason=\"{label}\"}} 1"
            )));
        }
        assert!(!metrics.render().contains("original detail"));
    }

    #[test]
    fn the_retry_backoff_doubles_up_to_its_cap() {
        let short = Duration::from_millis(20);
        assert_eq!(retry_backoff(short, 1), short);
        assert_eq!(retry_backoff(short, 2), short * 2);
        let slow = Duration::from_secs(60);
        assert_eq!(retry_backoff(slow, 1), Duration::from_millis(250));
        assert_eq!(retry_backoff(slow, 2), Duration::from_millis(500));
        assert_eq!(retry_backoff(slow, 4), Duration::from_secs(2));
        assert_eq!(retry_backoff(slow, 30), RETRY_BACKOFF_CAP);
        assert_eq!(retry_backoff(slow, u32::MAX), RETRY_BACKOFF_CAP);
    }

    #[test]
    fn an_unreadable_spend_is_retried_then_fails_as_unreadable_not_spent() {
        use daimyo_types::task::FailureReason;
        assert_eq!(budget_gate(Ok(1.0), 5.0, Span::zero()), BudgetGate::Open);
        assert_eq!(budget_gate(Ok(5.0), 5.0, Span::zero()), BudgetGate::Spent);
        // The model gateway restarting: the reading fails for a while.
        let down = || Err("connection refused".to_owned());
        assert_eq!(
            budget_gate(down(), 5.0, Span::seconds(30)),
            BudgetGate::Retry("connection refused".to_owned())
        );
        let late = budget_gate(down(), 5.0, SPEND_READING_GRACE);
        let (message, reason) = late.refusal().expect("it fails closed");
        assert_eq!(reason, FailureReason::Start);
        assert!(!message.contains("budget is spent"), "{message}");
        assert_eq!(
            BudgetGate::Spent.refusal().map(|(_, reason)| reason),
            Some(FailureReason::Budget)
        );
    }

    /// The prod mint loop: a 30-minute session's grants expire with the
    /// session, inside the renewal lead from the start. A new set could not
    /// outlive them, so they are never due.
    #[test]
    fn grants_that_last_as_long_as_the_session_are_never_renewed() {
        let now = Utc::now();
        let session_expires = now + Span::minutes(30);
        let grants = grant_expiry(session_expires, now);
        assert_eq!(grants, session_expires);
        for later in [0, 1, 10, 29] {
            let at = now + Span::minutes(later);
            assert!(
                !renewal_due(Some(grants), session_expires, at),
                "{later} min"
            );
        }
    }

    #[test]
    fn eight_hour_grants_of_a_longer_session_renew_once_per_window() {
        let now = Utc::now();
        let session_expires = now + Span::days(7);
        let grants = grant_expiry(session_expires, now);
        assert_eq!(grants, now + Span::hours(8));
        assert!(!renewal_due(Some(grants), session_expires, now));
        assert!(!renewal_due(
            Some(grants),
            session_expires,
            now + Span::minutes(7 * 60 + 29)
        ));
        let due = now + Span::minutes(7 * 60 + 31);
        assert!(renewal_due(Some(grants), session_expires, due));
        // The renewal's set is a fresh 8 h window: not due again at once.
        let renewed = grant_expiry(session_expires, due);
        assert!(!renewal_due(Some(renewed), session_expires, due));
    }

    #[test]
    fn the_last_renewal_runs_to_the_session_end_and_is_the_last() {
        let now = Utc::now();
        let session_expires = now + Span::hours(1);
        let grants = now + Span::minutes(20);
        assert!(renewal_due(Some(grants), session_expires, now));
        let renewed = grant_expiry(session_expires, now);
        assert_eq!(renewed, session_expires);
        assert!(!renewal_due(
            Some(renewed),
            session_expires,
            now + Span::minutes(45)
        ));
    }

    #[test]
    fn a_session_without_grants_has_nothing_to_renew() {
        let now = Utc::now();
        assert!(!renewal_due(None, now + Span::hours(1), now));
    }

    #[test]
    fn grant_candidate_revision_prefers_upgrade_and_skips_canary_downgrade() {
        // Explicit session upgrade wins over stable endpoint.
        assert_eq!(
            super::grant_candidate_revision("r-3", "r-1", Some(("r-2", None))).as_deref(),
            Some("r-3")
        );
        // Live session on stable picks up Agent CR update moving stable to r-2.
        assert_eq!(
            super::grant_candidate_revision("r-1", "r-1", Some(("r-2", None))).as_deref(),
            Some("r-2")
        );
        // Session on a distinct canary revision is not downgraded to stable.
        assert_eq!(
            super::grant_candidate_revision("r-2", "r-2", Some(("r-1", Some("r-2")))),
            None
        );
        // Missing stable endpoint leaves the session untouched.
        assert_eq!(super::grant_candidate_revision("r-1", "r-1", None), None);
    }

    #[test]
    fn the_snapshot_result_is_the_last_json_line_on_stdout() {
        let stdout = b"note: packing /workspace\n{\"bytes\":92,\"sha256\":\"ab12\"}\n";
        let result = super::snapshot_result(stdout).expect("a result");
        assert_eq!((result.bytes, result.sha256.as_str()), (92, "ab12"));
        assert!(super::snapshot_result(b"").is_none());
        assert!(super::snapshot_result(b"{\"level\":\"INFO\"}\n").is_none());
    }

    #[tokio::test]
    async fn resolve_cache_affinity_walks_forks_and_parents_safely() {
        struct MapLookup(HashMap<String, (Option<String>, Option<String>)>);

        impl super::SessionLinkLookup for MapLookup {
            async fn parent_links(&mut self, id: &str) -> Option<(Option<String>, Option<String>)> {
                self.0.get(id).cloned()
            }
        }

        let mut links = HashMap::new();
        links.insert("root".to_owned(), (None, None));
        links.insert("fork-1".to_owned(), (Some("root".to_owned()), None));
        links.insert("child-2".to_owned(), (None, Some("fork-1".to_owned())));
        links.insert("fork-3".to_owned(), (Some("child-2".to_owned()), None));
        links.insert(
            "fork-with-parent".to_owned(),
            (Some("fork-1".to_owned()), Some("other".to_owned())),
        );
        // Cycle: cyc-a -> cyc-b -> cyc-a
        links.insert("cyc-a".to_owned(), (Some("cyc-b".to_owned()), None));
        links.insert("cyc-b".to_owned(), (Some("cyc-a".to_owned()), None));
        // Deep chain (> MAX_CACHE_AFFINITY_DEPTH = 32)
        for i in 1..=40 {
            links.insert(format!("deep-{i}"), (Some(format!("deep-{}", i - 1)), None));
        }
        links.insert("deep-0".to_owned(), (None, None));

        let mut lookup = MapLookup(links);

        // Original root session has no affinity override (runner falls back to session.id).
        assert_eq!(
            super::resolve_cache_affinity(&mut lookup, "root", None, None).await,
            None
        );
        // Direct fork and direct child resolve to root.
        assert_eq!(
            super::resolve_cache_affinity(&mut lookup, "fork-1", Some("root"), None).await,
            Some("root".to_owned())
        );
        assert_eq!(
            super::resolve_cache_affinity(&mut lookup, "child-2", None, Some("fork-1")).await,
            Some("root".to_owned())
        );
        // Multi-hop mixed fork + parent chain resolves all the way to root.
        assert_eq!(
            super::resolve_cache_affinity(&mut lookup, "fork-3", Some("child-2"), None).await,
            Some("root".to_owned())
        );
        // When both forked_from and parent_session are present, forked_from lineage wins.
        assert_eq!(
            super::resolve_cache_affinity(
                &mut lookup,
                "fork-with-parent",
                Some("fork-1"),
                Some("other")
            )
            .await,
            Some("root".to_owned())
        );
        // Deleted/missing ancestor still returns the ancestor id so sibling forks share it.
        assert_eq!(
            super::resolve_cache_affinity(&mut lookup, "orphan-fork", Some("deleted-root"), None)
                .await,
            Some("deleted-root".to_owned())
        );
        // Self-loop returns None.
        assert_eq!(
            super::resolve_cache_affinity(&mut lookup, "self", Some("self"), None).await,
            None
        );
        // Two-node cycle terminates safely without infinite loop.
        assert_eq!(
            super::resolve_cache_affinity(&mut lookup, "cyc-a", Some("cyc-b"), None).await,
            Some("cyc-b".to_owned())
        );
        // Chain deeper than MAX_CACHE_AFFINITY_DEPTH (32) terminates after 32 hops.
        assert_eq!(
            super::resolve_cache_affinity(&mut lookup, "deep-40", Some("deep-39"), None).await,
            Some("deep-8".to_owned())
        );
    }

    #[test]
    fn sup_error_preserves_data_error_without_raw_message() {
        let collision = super::SupError::from(daimyo_store::StoreError::JsonbKeyCollision);
        assert!(matches!(
            collision,
            super::SupError::Data(daimyo_store::DataError::JsonbKeyCollision)
        ));
        assert_eq!(
            collision.to_string(),
            "replacing NUL characters made two object keys collide"
        );

        let pool_timeout =
            super::SupError::from(daimyo_store::StoreError::Sql(sqlx::Error::PoolTimedOut));
        assert!(matches!(pool_timeout, super::SupError::Other(_)));

        let sqlstate = daimyo_store::DataError::SqlState("22P05".to_owned());
        assert_eq!(sqlstate.sqlstate(), Some("22P05"));
        assert_eq!(
            sqlstate.safe_message(),
            "the database rejected session data (SQLSTATE 22P05)"
        );
    }
}
