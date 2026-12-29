//! The periodic revocation sweep (§9.3).
//!
//! [`Broker::sweep`] revokes every unrevoked grant whose task is terminal or
//! whose expiry has passed, and finishes the backend resources of terminal
//! tasks whose finish did not complete. [`Broker::task_sweeper`] repeats that
//! under [`LockKey::Sweeps`], which no other loop shares.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use daimyo_store::LockKey;
use daimyo_store::grants;
use daimyo_types::ids::TaskId;
use tokio_util::sync::CancellationToken;

use crate::broker::Broker;
use crate::error::Result;

/// How often the sweeper runs when nothing else is configured (§9.3).
pub const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// Finishes the backend resources of one terminal task (§8.4).
///
/// The engine supplies this: deleting the pod, the grants Secret and the
/// config ConfigMap, then clearing the task's backend handle so the sweep
/// finishes each task exactly once. Errors are the engine's to log.
pub type FinishTasks =
    Arc<dyn Fn(&TaskId) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// Extra work one sweep tick runs while the lock is held (§11c.2).
///
/// The engine supplies this: the files expiry sweep rides along on the
/// broker's lock, so exactly one replica sweeps it. Errors are the
/// callback's to log.
pub type SweepTick = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// What one sweep revoked and finished.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Grants whose `revoked_at` this sweep set.
    pub revoked: usize,
    /// Distinct workloads those grants belong to.
    pub workloads: usize,
    /// Terminal tasks whose backend resources were finished.
    pub finished: usize,
}

impl Broker {
    /// Revokes every grant past its expiry or whose workload is terminal,
    /// then finishes backend resources for terminal tasks whose finish did
    /// not complete (§9.3).
    ///
    /// A grant is revoked exactly once: a second sweep finds it already
    /// revoked and skips it. Model grants have their LiteLLM key deleted;
    /// per-agent git grants have their GitLab PAT deleted.
    pub async fn sweep(
        &self,
        store: &daimyo_store::Store,
        finish: &FinishTasks,
    ) -> Result<SweepReport> {
        let mut report = SweepReport::default();
        let mut conn = store.engine_conn().await?;

        let candidates = grants::list_sweep_candidates(&mut conn).await?;
        drop(conn);

        // A live session can hold an expired set and its replacement.
        // Group for failure isolation, but revoke only the rows selected.
        let mut workloads = BTreeMap::new();
        for candidate in candidates {
            let grant = candidate.grant;
            workloads
                .entry(grant.workload.clone())
                .or_insert_with(Vec::new)
                .push(grant);
        }
        report.workloads = workloads.len();
        for (workload, rows) in workloads {
            match self.revoke_candidates(store, &rows).await {
                Ok(()) => report.revoked += rows.len(),
                Err(error) => {
                    tracing::warn!(%workload, error = %error, "sweep could not revoke the workload's grants");
                }
            }
        }
        if let Err(error) = self.sweep_git_pats(store).await {
            tracing::warn!(%error, "sweep could not clean up GitLab PATs; next sweep retries");
        }
        let mut conn = store.engine_conn().await?;

        // Revocations are durable before the engine is asked to delete anything,
        // so a crash mid-finish leaves the next sweep to retry the finish only.
        let unfinished = grants::list_unfinished_terminal_tasks(&mut conn).await?;
        drop(conn);

        for task in unfinished {
            finish(&task).await;
            report.finished += 1;
        }
        Ok(report)
    }

    /// Delete external credentials before checking out a database connection.
    async fn revoke_candidates(
        &self,
        store: &daimyo_store::Store,
        rows: &[grants::GrantRow],
    ) -> Result<()> {
        let mut deleted = BTreeSet::new();
        for row in rows {
            self.delete_external(row, &mut deleted).await?;
        }
        let mut tx = store.engine_tx().await?;
        for row in rows {
            grants::mark_revoked(&mut tx, &row.id).await?;
        }
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        Ok(())
    }

    /// Holds [`LockKey::Sweeps`] and sweeps every `every` until `shutdown`.
    ///
    /// A replica that cannot take the lock retries every `every`, so the
    /// sweep resumes on another replica when the holder dies. The holder
    /// sweeps as soon as it takes the lock and then every `every`: grants a
    /// crashed replica left behind are revoked within one interval of the
    /// next replica starting. A holder whose lock is lost (its session died,
    /// D17) stops sweeping and goes back to retrying the lock. On shutdown
    /// the lock is released.
    pub async fn task_sweeper(
        self: Arc<Self>,
        store: daimyo_store::Store,
        every: Duration,
        finish: FinishTasks,
        on_sweep: SweepTick,
        shutdown: CancellationToken,
    ) -> Result<()> {
        loop {
            match store.try_advisory_lock(LockKey::Sweeps).await {
                Ok(Some(guard)) => {
                    tracing::info!(every_secs = every.as_secs(), "sweeper started");
                    let lost = tokio::select! {
                        () = guard.lost() => true,
                        () = self.sweep_until(&store, every, &finish, &on_sweep, &shutdown) => false,
                    };
                    if !lost {
                        guard.release().await?;
                        tracing::info!("sweeper stopped");
                        return Ok(());
                    }
                    tracing::warn!("sweeper lost its lock; stopping until it takes it again");
                }
                Ok(None) => tracing::info!("sweep lock is held by another replica; retrying"),
                Err(error) => tracing::warn!(error = %error, "sweeper could not take its lock"),
            }
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep(every) => {}
            }
        }
    }

    /// Sweeps now and then every `every` until `shutdown`; the caller holds the lock.
    async fn sweep_until(
        &self,
        store: &daimyo_store::Store,
        every: Duration,
        finish: &FinishTasks,
        on_sweep: &SweepTick,
        shutdown: &CancellationToken,
    ) {
        loop {
            match self.sweep(store, finish).await {
                Ok(report) => tracing::info!(
                    revoked = report.revoked,
                    workloads = report.workloads,
                    finished = report.finished,
                    "sweep complete"
                ),
                Err(error) => tracing::error!(error = %error, "sweep failed"),
            }
            on_sweep().await;
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(every) => {}
            }
        }
    }
}
