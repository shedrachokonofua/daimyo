//! The engine replica: claim and adoption loops (§8.3–8.5).
//!
//! [`Engine::task`] drives two loops until shutdown. The claim loop takes
//! admitted tasks whose deadline is still ahead. The adoption loop, gated by the
//! `Adoption` advisory lock (D17), takes tasks no replica is supervising: a
//! lease that expired, or an admitted task whose deadline passed while every
//! replica was down. Both hand the task to a supervisor, which owns the
//! deadline, the cancellation and the terminal transition.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chrono::Utc;
use daimyo_store::{AdvisoryLockGuard, LockKey, log_wake::LogWake};
use daimyo_types::ids::TaskId;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::deps::EngineDeps;
use crate::supervisor::{self, SuperviseOutcome};

/// How many tasks one claim round takes.
const CLAIM_BATCH: i64 = 8;

pub(crate) type ReattachTimer =
    Arc<dyn Fn(Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// One claim of a task: the supervision it starts holds the lease under this
/// name and no other.
///
/// The name is the replica's plus an id of the claim. A replica that claims a
/// task again, after a pause that outlasted the lease, therefore looks to its
/// own earlier supervisor like any other replica: its renewals, its release and
/// its writes no longer match the row (§8.5).
#[derive(Clone, Debug)]
pub struct Claim {
    /// The claimed task.
    pub task: TaskId,
    /// What `tasks.lease_owner` says while the claim holds.
    pub owner: String,
}

/// A lease owner nobody has used before, starting with the replica's name.
fn new_owner(replica: &str) -> String {
    format!("{replica}#{}", ulid::Ulid::generate())
}

/// The tasks this process supervises. It never claims one of them again: their
/// supervisor renews the lease itself once whatever held it up is over.
#[derive(Clone, Default)]
struct Running(Arc<Mutex<HashSet<TaskId>>>);

impl Running {
    /// Adds `task` until the guard is dropped; `None` when it is there already.
    fn enter(&self, task: &TaskId) -> Option<RunningGuard> {
        self.lock().insert(task.clone()).then(|| RunningGuard {
            running: self.clone(),
            task: task.clone(),
        })
    }

    fn contains(&self, task: &TaskId) -> bool {
        self.lock().contains(task)
    }

    fn ids(&self) -> Vec<String> {
        self.lock().iter().map(ToString::to_string).collect()
    }

    fn lock(&self) -> MutexGuard<'_, HashSet<TaskId>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

struct RunningGuard {
    running: Running,
    task: TaskId,
}

impl Drop for RunningGuard {
    fn drop(&mut self) {
        self.running.lock().remove(&self.task);
    }
}

/// One engine replica.
pub struct Engine {
    deps: Arc<EngineDeps>,
    reattach_timer: Option<ReattachTimer>,
}

impl Engine {
    /// An engine over `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self {
            deps,
            reattach_timer: None,
        }
    }

    /// Overrides only severed-stream backoff waits for integration tests.
    #[doc(hidden)]
    pub fn with_reattach_timer_for_test<F, Fut>(mut self, timer: F) -> Self
    where
        F: Fn(Duration) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.reattach_timer = Some(Arc::new(move |wait| Box::pin(timer(wait))));
        self
    }

    /// Runs the claim and adoption loops until `shutdown` is cancelled.
    pub async fn run(self, shutdown: CancellationToken) {
        let (adopted, mut adopted_tasks) = mpsc::channel::<Claim>(CLAIM_BATCH as usize);
        let running = Running::default();
        // The adoption loop lives in a `JoinSet` so that dropping this future —
        // on shutdown, a hard kill of the replica, or a panic in the claim
        // loop — aborts it and releases the advisory lock with it, instead of
        // leaving the lock held. A panic inside it restarts only that loop.
        let mut loops = JoinSet::new();
        let adoption_deps = self.deps.clone();
        let adoption_shutdown = shutdown.clone();
        let adoption_running = running.clone();
        loops.spawn(async move {
            daimyo_supervise::supervise("adoption loop", &adoption_shutdown, || {
                adoption_loop(
                    adoption_deps.clone(),
                    adoption_shutdown.clone(),
                    adopted.clone(),
                    adoption_running.clone(),
                )
            })
            .await;
        });

        let mut supervisors = JoinSet::new();
        let mut wake = LogWake::work(&self.deps.store, "tasks");
        let mut scan = true;
        let backstop = self.deps.cfg.poll_interval;
        let wait = tokio::time::sleep(backstop);
        tokio::pin!(wait);
        loop {
            if scan {
                // Clear only before reading; commits racing the scan stay pending.
                wake.drain();
                let claimed = tokio::select! {
                    _ = shutdown.cancelled() => break,
                    claimed = self.claim_round(&running) => claimed,
                };
                scan = claimed.len() as i64 == CLAIM_BATCH;
                spawn(
                    &mut supervisors,
                    self.deps.clone(),
                    shutdown.clone(),
                    self.reattach_timer.clone(),
                    &running,
                    claimed,
                );
                while let Ok(claim) = adopted_tasks.try_recv() {
                    spawn(
                        &mut supervisors,
                        self.deps.clone(),
                        shutdown.clone(),
                        self.reattach_timer.clone(),
                        &running,
                        vec![claim],
                    );
                }
                wait.as_mut().reset(tokio::time::Instant::now() + backstop);
                continue;
            }
            tokio::select! {
                _ = shutdown.cancelled() => break,
                Some(claim) = adopted_tasks.recv() => {
                    spawn(
                        &mut supervisors,
                        self.deps.clone(),
                        shutdown.clone(),
                        self.reattach_timer.clone(),
                        &running,
                        vec![claim],
                    );
                }
                Some(_) = supervisors.join_next() => {}
                _ = wake.changed() => scan = true,
                _ = &mut wait => scan = true,
            }
        }
        // Releasing the leases lets another replica adopt the tasks at once
        // instead of waiting out the lease TTL. Dropping `loops` aborts the
        // adoption loop, which drops its advisory-lock guard.
        supervisors.shutdown().await;
        loops.shutdown().await;
        info!(replica = %self.deps.cfg.replica_id, "engine stopped");
    }

    /// One round: claim admitted tasks without waiting between full batches.
    async fn claim_round(&self, running: &Running) -> Vec<Claim> {
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return Vec::new();
        };
        let expires = Utc::now() + chrono_duration(self.deps.cfg.lease_ttl);
        let owner = new_owner(&self.deps.cfg.replica_id);
        let Ok(claimed) = daimyo_store::tasks::claim_admitted(
            &mut tx,
            &owner,
            expires,
            CLAIM_BATCH,
            &running.ids(),
        )
        .await
        else {
            return Vec::new();
        };
        if tx.commit().await.is_err() {
            return Vec::new();
        }
        claimed
            .into_iter()
            .map(|claimed| {
                info!(task_id = %claimed.task, lease_owner = ?claimed.previous, new_owner = %owner, "claimed task");
                Claim {
                    task: claimed.task,
                    owner: owner.clone(),
                }
            })
            .collect()
    }
}

/// Takes the `Adoption` lock and keeps adopting unsupervised tasks (D17, §8.5).
///
/// The lock is taken once and held for the life of the loop, so a second
/// replica neither scans nor opens a lock connection per round. If another
/// replica holds it, this one waits and retries. If the lock is lost (its
/// session died), adoption stops and this replica competes for it again.
async fn adoption_loop(
    deps: Arc<EngineDeps>,
    shutdown: CancellationToken,
    adopted: mpsc::Sender<Claim>,
    running: Running,
) {
    loop {
        let guard = loop {
            if shutdown.is_cancelled() {
                return;
            }
            match deps.store.try_advisory_lock(LockKey::Adoption).await {
                Ok(Some(guard)) => break guard,
                Ok(None) => {}
                Err(err) => warn!(error = %err, "adoption lock failed"),
            }
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(adoption_backstop(&deps)) => {}
            }
        };
        info!(replica = %deps.cfg.replica_id, "holding the adoption lock");
        if !adopt_while_held(&deps, &shutdown, &adopted, &running, &guard).await {
            let _ = guard.release().await;
            return;
        }
        warn!(replica = %deps.cfg.replica_id, "lost the adoption lock; stopping adoption and re-acquiring");
    }
}

/// Scans on task changes or the backstop, bounded by the lease TTL.
///
/// Returns `true` once the lock is lost and `false` on shutdown. Loss is
/// checked between scans, never inside one: a scan whose claims committed
/// always hands its tasks to a supervisor.
async fn adopt_while_held(
    deps: &Arc<EngineDeps>,
    shutdown: &CancellationToken,
    adopted: &mpsc::Sender<Claim>,
    running: &Running,
    guard: &AdvisoryLockGuard,
) -> bool {
    // Run grant-revocation reconciliation in its own background loop while this
    // replica holds leadership so slow/failing pod fences never delay adoption
    // of orphaned tasks (R3 Final Blocker 1).
    struct CancelOnDrop(CancellationToken);
    impl Drop for CancelOnDrop {
        fn drop(&mut self) {
            self.0.cancel();
        }
    }
    let reconcile_cancel = shutdown.child_token();
    let _reconcile_guard = CancelOnDrop(reconcile_cancel.clone());
    tokio::spawn(run_revoking_reconciler(Arc::clone(deps), reconcile_cancel));

    // The first scan runs immediately: a task whose lease already expired
    // must not wait out a full interval before it is adopted.
    let mut first = true;
    let mut wake = LogWake::work(&deps.store, "tasks");
    let backstop = adoption_backstop(deps);
    let mut next_backfill_at = tokio::time::Instant::now();
    loop {
        if first {
            first = false;
        } else {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                () = guard.lost() => return true,
                _ = wake.changed() => {}
                _ = tokio::time::sleep(backstop) => {}
            }
        }
        if guard.is_lost() {
            return true;
        }
        wake.drain();
        // Reconcile any terminal budget-bound tasks that still hold unsettled
        // reservation legs or non-final virtual keys (§8.5, 1.3).
        crate::completion::reconcile_unsettled_budgets(deps).await;
        // Batched post-deploy backfill of `idempotency_keys.key_digest` on the
        // dedicated cleanup pool (non-blocking `FOR UPDATE SKIP LOCKED`, R3 New 4).
        if tokio::time::Instant::now() >= next_backfill_at {
            let drained = backfill_idempotency_key_digests(deps, shutdown).await;
            next_backfill_at = tokio::time::Instant::now()
                + if drained {
                    std::time::Duration::from_secs(30)
                } else {
                    std::time::Duration::from_millis(100)
                };
        }
        let mut tx = match deps.store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                warn!(error = %err, "adoption scan could not start a transaction");
                continue;
            }
        };
        let replica = deps.cfg.replica_id.clone();
        let owner = new_owner(&replica);
        let ttl = deps.cfg.lease_ttl;
        match daimyo_store::tasks::expired_unleased(&mut tx).await {
            Ok(mut candidates) => {
                candidates.retain(|row| !row.task_id().is_ok_and(|task| running.contains(&task)));
                // An empty scan runs every interval on the lock holder: only
                // a scan that found something is worth INFO.
                if candidates.is_empty() {
                    debug!(replica = %replica, "adoption scan found no candidates");
                    let _ = tx.commit().await;
                    continue;
                }
                info!(
                    replica = %replica,
                    candidates = candidates.len(),
                    "adoption scan"
                );
                let expires = Utc::now() + chrono_duration(ttl);
                let mut claimed = Vec::new();
                for row in &candidates {
                    let Ok(task) = row.task_id() else { continue };
                    match daimyo_store::tasks::claim_expired(&mut tx, &task, &owner, expires).await
                    {
                        Ok(true) => {
                            info!(task_id = %task, state = ?row.state, lease_owner = ?row.lease_owner, new_owner = %owner, "adopted task");
                            claimed.push(Claim {
                                task,
                                owner: owner.clone(),
                            });
                        }
                        Ok(false) => {
                            warn!(task_id = %task, "adoption claim did not apply");
                            deps.metrics.observe_adoption("missed");
                        }
                        Err(err) => warn!(task_id = %task, error = %err, "adoption claim failed"),
                    }
                }
                if tx.commit().await.is_err() {
                    warn!("adoption claim did not commit");
                    continue;
                }
                for _ in &claimed {
                    deps.metrics.observe_adoption("adopted");
                }
                for claim in claimed {
                    if adopted.send(claim).await.is_err() {
                        break;
                    }
                }
            }
            Err(err) => warn!(error = %err, "adoption scan failed"),
        };
    }
    false
}

/// Dedicated background reconciler loop for workloads still durably in
/// `grant_drain_state = 'revoking'` (R3 Final Blocker 1).
///
/// Runs off the task-adoption loop with its own interval, a per-tick time
/// budget, bounded concurrency, per-workload exponential backoff, and a
/// legacy-sidecar cooldown so a legacy pod is NOT re-fenced every tick during
/// its 60s push drain window.
async fn run_revoking_reconciler(deps: Arc<EngineDeps>, cancel: CancellationToken) {
    use futures::StreamExt as _;
    use std::collections::{HashMap, HashSet};

    const LIST_LIMIT: i64 = 50;
    const MAX_CONCURRENT_FENCES: usize = 8;
    const TICK_BUDGET: Duration = Duration::from_secs(5);
    const INITIAL_BACKOFF: Duration = Duration::from_millis(250);
    const MAX_BACKOFF: Duration = Duration::from_secs(30);
    const LEGACY_WINDOW_SECS: i64 = 60;

    enum RevokingItem {
        Task(TaskId),
        Session(daimyo_types::ids::SessionId),
    }

    impl RevokingItem {
        fn key(&self) -> String {
            match self {
                Self::Task(id) => format!("task:{id}"),
                Self::Session(id) => format!("session:{id}"),
            }
        }
    }

    struct BackoffState {
        failures: u32,
        next_try: tokio::time::Instant,
    }

    let interval = deps
        .cfg
        .poll_interval
        .clamp(Duration::from_millis(50), Duration::from_millis(500));
    let mut backoff: HashMap<String, BackoffState> = HashMap::new();

    loop {
        if cancel.is_cancelled() {
            return;
        }
        let tick_start = tokio::time::Instant::now();
        let tick_deadline = tick_start + TICK_BUDGET;

        let (revoking_tasks, revoking_sessions) = match deps.store.cleanup_conn().await {
            Ok(mut conn) => {
                let tasks = daimyo_store::grant_state::list_revoking_tasks(&mut conn, LIST_LIMIT)
                    .await
                    .unwrap_or_default();
                let sessions =
                    daimyo_store::grant_state::list_revoking_sessions(&mut conn, LIST_LIMIT)
                        .await
                        .unwrap_or_default();
                (tasks, sessions)
            }
            Err(_) => (Vec::new(), Vec::new()),
        };

        let mut all_items = Vec::with_capacity(revoking_tasks.len() + revoking_sessions.len());
        let mut active_keys =
            HashSet::with_capacity(revoking_tasks.len() + revoking_sessions.len());
        for task in revoking_tasks {
            let item = RevokingItem::Task(task);
            active_keys.insert(item.key());
            all_items.push(item);
        }
        for session in revoking_sessions {
            let item = RevokingItem::Session(session);
            active_keys.insert(item.key());
            all_items.push(item);
        }
        backoff.retain(|k, _| active_keys.contains(k));

        let now = tokio::time::Instant::now();
        let due_items: Vec<RevokingItem> = all_items
            .into_iter()
            .filter(|item| backoff.get(&item.key()).is_none_or(|b| b.next_try <= now))
            .collect();

        if !due_items.is_empty() {
            let mut in_flight = futures::stream::iter(due_items.into_iter().map(|item| {
                let deps = Arc::clone(&deps);
                async move {
                    let key = item.key();
                    let outcome = match item {
                        RevokingItem::Task(task) => {
                            crate::admission::fence_task_grants_for(&deps, &task).await
                        }
                        RevokingItem::Session(session) => {
                            crate::session::fence_session_grants_for(&deps, &session).await
                        }
                    };
                    (key, outcome)
                }
            }))
            .buffer_unordered(MAX_CONCURRENT_FENCES);

            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep_until(tick_deadline) => break,
                    next = in_flight.next() => {
                        let Some((key, result)) = next else { break; };
                        match result {
                            Ok(crate::admission::FenceOutcome::Drained(_)) => {
                                backoff.remove(&key);
                            }
                            Ok(crate::admission::FenceOutcome::LegacyInstalled(state)) => {
                                // Revoked grants file is already installed on the legacy
                                // sidecar; do not re-fence every tick—wait until the 60s
                                // push drain window elapses (pod teardown marks drained sooner).
                                let remaining = state
                                    .revoked_at
                                    .map(|at| {
                                        let target = at + chrono::Duration::seconds(LEGACY_WINDOW_SECS);
                                        (target - Utc::now()).to_std().unwrap_or(Duration::from_millis(250))
                                    })
                                    .unwrap_or(Duration::from_secs(LEGACY_WINDOW_SECS as u64))
                                    .max(Duration::from_millis(250));
                                backoff.insert(
                                    key,
                                    BackoffState {
                                        failures: 0,
                                        next_try: tokio::time::Instant::now() + remaining,
                                    },
                                );
                            }
                            Ok(crate::admission::FenceOutcome::Pending(_)) | Err(()) => {
                                let entry = backoff.entry(key).or_insert(BackoffState {
                                    failures: 0,
                                    next_try: tokio::time::Instant::now(),
                                });
                                entry.failures = entry.failures.saturating_add(1);
                                let shift = entry.failures.saturating_sub(1).min(8);
                                let delay = INITIAL_BACKOFF
                                    .saturating_mul(1u32 << shift)
                                    .min(MAX_BACKOFF);
                                entry.next_try = tokio::time::Instant::now() + delay;
                            }
                        }
                    }
                }
            }
        }

        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(interval) => {}
        }
    }
}

/// Backfills up to a few small batches of pre-deploy `idempotency_keys` rows
/// whose `key_digest` is NULL on the dedicated cleanup pool (`FOR UPDATE SKIP
/// LOCKED`), returning `true` once 0 rows remain (R3 New 4).
async fn backfill_idempotency_key_digests(deps: &EngineDeps, shutdown: &CancellationToken) -> bool {
    const BATCH_SIZE: i64 = 1_000;
    const MAX_BATCHES_PER_TICK: usize = 5;

    let mut conn = match deps.store.cleanup_conn().await {
        Ok(conn) => conn,
        Err(err) => {
            warn!(error = %err, "idempotency key_digest backfill could not acquire cleanup conn");
            return false;
        }
    };
    let mut total = 0u64;
    for _ in 0..MAX_BATCHES_PER_TICK {
        if shutdown.is_cancelled() {
            return false;
        }
        match daimyo_store::idempotency::backfill_key_digest_batch(&mut conn, BATCH_SIZE).await {
            Ok(0) => {
                if total > 0 {
                    info!(rows = total, "backfilled idempotency_keys.key_digest");
                }
                return true;
            }
            Ok(n) => {
                total += n;
                if n < BATCH_SIZE as u64 {
                    info!(rows = total, "backfilled idempotency_keys.key_digest");
                    return true;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Err(err) => {
                warn!(error = %err, "idempotency key_digest backfill batch failed");
                return false;
            }
        }
    }
    if total > 0 {
        info!(rows = total, "backfilled idempotency_keys.key_digest batch");
    }
    false
}

/// Spawns a supervisor per claimed task.
fn spawn(
    supervisors: &mut JoinSet<()>,
    deps: Arc<EngineDeps>,
    shutdown: CancellationToken,
    reattach_timer: Option<ReattachTimer>,
    running: &Running,
    claims: Vec<Claim>,
) {
    for claim in claims {
        let task = claim.task.clone();
        let guard = running.enter(&task);
        let deps = deps.clone();
        let token = shutdown.clone();
        let reattach_timer = reattach_timer.clone();
        supervisors.spawn(async move {
            let Some(_running) = guard else {
                // Its supervisor finds the claim gone and stops; without this
                // one the task is free for the next scan.
                warn!(task_id = %task, "claimed a task that is still supervised here; giving it back");
                supervisor::release_claim(&deps, &task, &claim.owner).await;
                return;
            };
            let outcome = supervisor::supervise(deps, claim, token, reattach_timer).await;
            info!(task_id = %task, terminal = ?outcome.terminal_state(), "supervision ended");
        });
    }
}

fn adoption_backstop(deps: &EngineDeps) -> std::time::Duration {
    deps.cfg
        .poll_interval
        .min(deps.cfg.adoption_interval)
        .min((deps.cfg.lease_ttl / 2).max(std::time::Duration::from_nanos(1)))
}

fn chrono_duration(duration: std::time::Duration) -> chrono::Duration {
    chrono::Duration::from_std(duration).unwrap_or(chrono::Duration::MAX)
}

/// Names the supervision outcome, so the claim loop's log stays typed.
type _Outcome = SuperviseOutcome;
