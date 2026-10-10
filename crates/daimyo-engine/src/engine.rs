//! The engine replica: claim and adoption loops (§8.3–8.5).
//!
//! [`Engine::task`] drives two loops until shutdown. The claim loop takes
//! admitted tasks whose deadline is still ahead. The adoption loop, gated by the
//! `Adoption` advisory lock (D17), takes tasks no replica is supervising: a
//! lease that expired, or an admitted task whose deadline passed while every
//! replica was down. Both hand the task to a supervisor, which owns the
//! deadline, the cancellation and the terminal transition.

use std::sync::Arc;

use chrono::Utc;
use daimyo_store::{AdvisoryLockGuard, LockKey};
use daimyo_types::ids::TaskId;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::deps::EngineDeps;
use crate::supervisor::{self, SuperviseOutcome};

/// How many tasks one claim round takes.
const CLAIM_BATCH: i64 = 8;

/// One engine replica.
pub struct Engine {
    deps: Arc<EngineDeps>,
}

impl Engine {
    /// An engine over `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self { deps }
    }

    /// Runs the claim and adoption loops until `shutdown` is cancelled.
    pub async fn run(self, shutdown: CancellationToken) {
        let (adopted, mut adopted_tasks) = mpsc::channel::<TaskId>(CLAIM_BATCH as usize);
        // The adoption loop lives in a `JoinSet` so that dropping this future —
        // on shutdown, a hard kill of the replica, or a panic in the claim
        // loop — aborts it and releases the advisory lock with it, instead of
        // leaving the lock held. A panic inside it restarts only that loop.
        let mut loops = JoinSet::new();
        let adoption_deps = self.deps.clone();
        let adoption_shutdown = shutdown.clone();
        loops.spawn(async move {
            daimyo_supervise::supervise("adoption loop", &adoption_shutdown, || {
                adoption_loop(
                    adoption_deps.clone(),
                    adoption_shutdown.clone(),
                    adopted.clone(),
                )
            })
            .await;
        });

        let mut supervisors = JoinSet::new();
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                claimed = self.claim_round() => {
                    // The adoption loop reports through the same channel, so
                    // drain it on every claim round without waiting for it.
                    let mut batch = claimed;
                    while let Ok(task) = adopted_tasks.try_recv() {
                        batch.push(task);
                    }
                    spawn(&mut supervisors, self.deps.clone(), shutdown.clone(), batch);
                }
            }
        }
        // Releasing the leases lets another replica adopt the tasks at once
        // instead of waiting out the lease TTL. Dropping `loops` aborts the
        // adoption loop, which drops its advisory-lock guard.
        supervisors.abort_all();
        loops.abort_all();
        info!(replica = %self.deps.cfg.replica_id, "engine stopped");
    }

    /// One round: wait out the poll interval, then claim admitted tasks.
    async fn claim_round(&self) -> Vec<TaskId> {
        tokio::time::sleep(self.deps.cfg.poll_interval).await;
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return Vec::new();
        };
        let expires = Utc::now() + chrono_duration(self.deps.cfg.lease_ttl);
        let Ok(rows) = daimyo_store::tasks::claim_admitted(
            &mut tx,
            &self.deps.cfg.replica_id,
            expires,
            CLAIM_BATCH,
        )
        .await
        else {
            return Vec::new();
        };
        if tx.commit().await.is_err() {
            return Vec::new();
        }
        rows.into_iter()
            .filter_map(|row| row.task_id().ok())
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
    adopted: mpsc::Sender<TaskId>,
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
                _ = tokio::time::sleep(deps.cfg.adoption_interval) => {}
            }
        };
        info!(replica = %deps.cfg.replica_id, "holding the adoption lock");
        if !adopt_while_held(&deps, &shutdown, &adopted, &guard).await {
            let _ = guard.release().await;
            return;
        }
        warn!(replica = %deps.cfg.replica_id, "lost the adoption lock; stopping adoption and re-acquiring");
    }
}

/// Scans and adopts every adoption interval while `guard` holds the lock.
///
/// Returns `true` once the lock is lost and `false` on shutdown. Loss is
/// checked between scans, never inside one: a scan whose claims committed
/// always hands its tasks to a supervisor.
async fn adopt_while_held(
    deps: &EngineDeps,
    shutdown: &CancellationToken,
    adopted: &mpsc::Sender<TaskId>,
    guard: &AdvisoryLockGuard,
) -> bool {
    // The first scan runs immediately: a task whose lease already expired
    // must not wait out a full interval before it is adopted.
    let mut first = true;
    loop {
        if first {
            first = false;
        } else {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                () = guard.lost() => return true,
                _ = tokio::time::sleep(deps.cfg.adoption_interval) => {}
            }
        }
        if guard.is_lost() {
            return true;
        }
        let mut tx = match deps.store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                warn!(error = %err, "adoption scan could not start a transaction");
                continue;
            }
        };
        let replica = deps.cfg.replica_id.clone();
        let ttl = deps.cfg.lease_ttl;
        match daimyo_store::tasks::expired_unleased(&mut tx, &replica).await {
            Ok(candidates) => {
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
                    match daimyo_store::tasks::claim_expired(&mut tx, &task, &replica, expires)
                        .await
                    {
                        Ok(true) => {
                            info!(task_id = %task, state = ?row.state, lease_owner = ?row.lease_owner, "adopted task");
                            claimed.push(task);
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
                for task in claimed {
                    if adopted.send(task).await.is_err() {
                        break;
                    }
                }
            }
            Err(err) => warn!(error = %err, "adoption scan failed"),
        };
    }
    false
}

/// Spawns a supervisor per claimed task.
fn spawn(
    supervisors: &mut JoinSet<()>,
    deps: Arc<EngineDeps>,
    shutdown: CancellationToken,
    tasks: Vec<TaskId>,
) {
    for task in tasks {
        let deps = deps.clone();
        let token = shutdown.clone();
        supervisors.spawn(async move {
            let outcome = supervisor::supervise(deps, task.clone(), token).await;
            info!(task_id = %task, terminal = ?outcome.terminal_state(), "supervision ended");
        });
    }
}

fn chrono_duration(duration: std::time::Duration) -> chrono::Duration {
    chrono::Duration::from_std(duration).unwrap_or(chrono::Duration::MAX)
}

/// Names the supervision outcome, so the claim loop's log stays typed.
type _Outcome = SuperviseOutcome;
