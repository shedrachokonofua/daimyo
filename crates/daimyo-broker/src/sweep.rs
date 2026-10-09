//! The periodic revocation sweep (§9.3).
//!
//! [`Broker::sweep`] revokes every unrevoked grant whose run is terminal or
//! whose expiry has passed, and finishes the backend resources of terminal
//! runs whose finish did not complete. [`Broker::run_sweeper`] repeats that
//! under [`LockKey::Sweeps`].

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use daimyo_store::LockKey;
use daimyo_store::grants;
use daimyo_types::ids::RunId;
use tokio_util::sync::CancellationToken;

use crate::broker::Broker;
use crate::error::Result;

/// How often the sweeper runs when nothing else is configured (§9.3).
pub const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// Finishes the backend resources of one terminal run (§8.4).
///
/// The engine supplies this: deleting the pod, the grants Secret and the
/// config ConfigMap, then clearing the run's backend handle so the sweep
/// finishes each run exactly once. Errors are the engine's to log.
pub type FinishRuns = Arc<dyn Fn(&RunId) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// What one sweep revoked and finished.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Grants whose `revoked_at` this sweep set.
    pub revoked: usize,
    /// Distinct runs those grants belong to.
    pub runs: usize,
    /// Terminal runs whose backend resources were finished.
    pub finished: usize,
}

impl Broker {
    /// Revokes every grant past its expiry or whose run is terminal, then
    /// finishes backend resources for terminal runs whose finish did not
    /// complete (§9.3).
    ///
    /// A grant is revoked exactly once: a second sweep finds it already
    /// revoked and skips it. Model grants also have their LiteLLM key deleted;
    /// git and http grants hold no external reference.
    pub async fn sweep(
        &self,
        store: &daimyo_store::Store,
        finish: &FinishRuns,
    ) -> Result<SweepReport> {
        let mut report = SweepReport::default();
        let mut conn = store.engine_conn().await?;

        let candidates = grants::list_sweep_candidates(&mut conn).await?;
        let mut run_ids = BTreeSet::new();
        for candidate in &candidates {
            run_ids.insert(candidate.grant.run_id.clone());
        }
        report.runs = run_ids.len();
        drop(conn);

        // One revoke per run reuses the idempotent path, including the LiteLLM
        // delete for model grants.
        for run_id in run_ids {
            let run = run_id.parse::<RunId>().map_err(|source| {
                crate::error::BrokerError::Store(daimyo_store::StoreError::invalid_id(
                    "run",
                    run_id.clone(),
                    source,
                ))
            })?;
            let mut tx = store.engine_tx().await?;
            let before = grants::list_unrevoked_for_run(&mut tx, &run).await?.len();
            self.revoke(&mut tx, &run).await?;
            tx.commit().await.map_err(daimyo_store::StoreError::from)?;
            report.revoked += before;
        }
        let mut conn = store.engine_conn().await?;

        // Revocations are durable before the engine is asked to delete anything,
        // so a crash mid-finish leaves the next sweep to retry the finish only.
        let unfinished = grants::list_unfinished_terminal_runs(&mut conn).await?;

        for run in unfinished {
            finish(&run).await;
            report.finished += 1;
        }
        Ok(report)
    }

    /// Holds [`LockKey::Sweeps`] and sweeps every `every` until `shutdown`.
    ///
    /// When another replica already holds the lock this returns immediately;
    /// the holder keeps sweeping until shutdown, then releases the lock.
    pub async fn run_sweeper(
        self: Arc<Self>,
        store: daimyo_store::Store,
        every: Duration,
        finish: FinishRuns,
        shutdown: CancellationToken,
    ) -> Result<()> {
        let Some(guard) = store.try_advisory_lock(LockKey::Sweeps).await? else {
            tracing::info!("sweep lock is held by another replica");
            return Ok(());
        };
        tracing::info!(every_secs = every.as_secs(), "sweeper started");
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                _ = tokio::time::sleep(every) => {}
            }
            if shutdown.is_cancelled() {
                break;
            }
            match self.sweep(&store, &finish).await {
                Ok(report) => tracing::info!(
                    revoked = report.revoked,
                    runs = report.runs,
                    finished = report.finished,
                    "sweep complete"
                ),
                Err(error) => tracing::error!(error = %error, "sweep failed"),
            }
        }
        guard.release().await?;
        tracing::info!("sweeper stopped");
        Ok(())
    }
}
