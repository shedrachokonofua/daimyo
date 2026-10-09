//! The engine replica: claim and adoption loops (§8.3–8.5).
//!
//! [`Engine::run`] drives two loops until shutdown. The claim loop takes
//! admitted runs whose deadline is still ahead. The adoption loop, gated by the
//! `Adoption` advisory lock (D17), takes runs no replica is supervising: a
//! lease that expired, or an admitted run whose deadline passed while every
//! replica was down. Both hand the run to a supervisor, which owns the
//! deadline, the cancellation and the terminal transition.

use std::sync::Arc;

use chrono::Utc;
use daimyo_store::LockKey;
use daimyo_types::ids::RunId;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::deps::EngineDeps;
use crate::supervisor::{self, SuperviseOutcome};

/// How many runs one claim round takes.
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
        let (adopted, mut adopted_runs) = mpsc::channel::<RunId>(CLAIM_BATCH as usize);
        // The adoption loop lives in a `JoinSet` so that dropping this future —
        // on shutdown or on a hard kill of the replica — aborts it and releases
        // the advisory lock with it, instead of leaving the lock held.
        let mut loops = JoinSet::new();
        loops.spawn(adoption_loop(self.deps.clone(), shutdown.clone(), adopted));

        let mut supervisors = JoinSet::new();
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                claimed = self.claim_round() => {
                    // The adoption loop reports through the same channel, so
                    // drain it on every claim round without waiting for it.
                    let mut batch = claimed;
                    while let Ok(run) = adopted_runs.try_recv() {
                        batch.push(run);
                    }
                    spawn(&mut supervisors, self.deps.clone(), shutdown.clone(), batch);
                }
            }
        }
        // Releasing the leases lets another replica adopt the runs at once
        // instead of waiting out the lease TTL. Dropping `loops` aborts the
        // adoption loop, which drops its advisory-lock guard.
        supervisors.abort_all();
        loops.abort_all();
        info!(replica = %self.deps.cfg.replica_id, "engine stopped");
    }

    /// One round: wait out the poll interval, then claim admitted runs.
    async fn claim_round(&self) -> Vec<RunId> {
        tokio::time::sleep(self.deps.cfg.poll_interval).await;
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return Vec::new();
        };
        let expires = Utc::now() + chrono_duration(self.deps.cfg.lease_ttl);
        let Ok(rows) = daimyo_store::runs::claim_admitted(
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
            .filter_map(|row| row.run_id().ok())
            .collect()
    }
}

/// Takes the `Adoption` lock and keeps adopting unsupervised runs (D17, §8.5).
///
/// The lock is taken once and held for the life of the loop, so a second
/// replica neither scans nor opens a lock connection per round. If another
/// replica holds it, this one waits and retries.
async fn adoption_loop(
    deps: Arc<EngineDeps>,
    shutdown: CancellationToken,
    adopted: mpsc::Sender<RunId>,
) {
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

    // The first scan runs immediately: a run whose lease already expired
    // must not wait out a full interval before it is adopted.
    let mut first = true;
    loop {
        if first {
            first = false;
        } else {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tokio::time::sleep(deps.cfg.adoption_interval) => {}
            }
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
        match daimyo_store::runs::expired_unleased(&mut tx, &replica).await {
            Ok(candidates) => {
                info!(
                    replica = %replica,
                    candidates = candidates.len(),
                    "adoption scan"
                );
                if candidates.is_empty() {
                    let _ = tx.commit().await;
                    continue;
                }
                let expires = Utc::now() + chrono_duration(ttl);
                let mut claimed = Vec::new();
                for row in &candidates {
                    let Ok(run) = row.run_id() else { continue };
                    match daimyo_store::runs::claim_expired(&mut tx, &run, &replica, expires).await
                    {
                        Ok(true) => {
                            info!(%run, state = ?row.state, lease_owner = ?row.lease_owner, "adopted run");
                            claimed.push(run);
                        }
                        Ok(false) => warn!(%run, "adoption claim did not apply"),
                        Err(err) => warn!(%run, error = %err, "adoption claim failed"),
                    }
                }
                if tx.commit().await.is_err() {
                    warn!("adoption claim did not commit");
                    continue;
                }
                for run in claimed {
                    if adopted.send(run).await.is_err() {
                        break;
                    }
                }
            }
            Err(err) => warn!(error = %err, "adoption scan failed"),
        };
    }
    let _ = guard.release().await;
}

/// Spawns a supervisor per claimed run.
fn spawn(
    supervisors: &mut JoinSet<()>,
    deps: Arc<EngineDeps>,
    shutdown: CancellationToken,
    runs: Vec<RunId>,
) {
    for run in runs {
        let deps = deps.clone();
        let token = shutdown.clone();
        supervisors.spawn(async move {
            let outcome = supervisor::supervise(deps, run.clone(), token).await;
            info!(%run, terminal = ?outcome.terminal_state(), "supervision ended");
        });
    }
}

fn chrono_duration(duration: std::time::Duration) -> chrono::Duration {
    chrono::Duration::from_std(duration).unwrap_or(chrono::Duration::MAX)
}

/// Names the supervision outcome, so the claim loop's log stays typed.
type _Outcome = SuperviseOutcome;
