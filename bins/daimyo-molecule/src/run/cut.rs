//! Cutting a run: before the runner removes a run that is still working, it
//! stops the run, syncs its journal, reports why and waits for the engine to
//! store the reason.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::Utc;
use daimyo_a2a::server::status_event;
use daimyo_a2a::{StreamResult, TaskState};
use daimyo_types::interruption::{
    Interruption, InterruptionCause, RUNNER_CUT_METADATA_KEY, RunnerCut,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{Run, TaskRecord};

/// How long a cut turn has to stop by itself before the host kills it.
pub(super) const CANCEL_GRACE: Duration = Duration::from_secs(2);
/// How long the cut waits for the turns and jobs to stop.
const STOP_BOUND: Duration = Duration::from_secs(4);
/// The longest the cut waits for the journal sync.
const SYNC_BOUND: Duration = Duration::from_secs(8);
/// How long after the cut began the runner still waits for the server's
/// DELETE. The rest of the 20 s is for removing the run.
const ACK_DEADLINE: Duration = Duration::from_secs(18);
/// The longest the removal of a cut run waits for its last flushes.
pub(crate) const TIDY_BOUND: Duration = Duration::from_millis(1500);

/// Where a run is in its cut.
#[derive(Default)]
pub(super) struct CutState {
    /// The run is closed: it takes no new turn or steer, and only the cut
    /// syncs its journal.
    claimed: AtomicBool,
    /// The reports are recorded, so a DELETE now acknowledges them.
    reported: AtomicBool,
    /// Canceled by the DELETE that acknowledges the reports.
    acknowledged: CancellationToken,
    /// Canceled when no journal sync may write any more.
    pub(super) abandoned: CancellationToken,
    /// Canceled once the run is gone from the runner.
    removed: CancellationToken,
}

/// Where one A2A task of a cut run is.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CutMark {
    /// The cut is stopping the turn, whose own final status is withheld.
    Claimed,
    /// The report is the task's final status; nothing follows it.
    Reported,
}

impl CutMark {
    /// Whether `record` must not take `result`.
    pub(super) fn withholds(record: &TaskRecord, result: &StreamResult) -> bool {
        match record.cut {
            None => false,
            Some(Self::Reported) => true,
            // A turn that finished on its own keeps its result. One that the
            // cut stopped ends with the report instead.
            Some(Self::Claimed) => matches!(
                result,
                StreamResult::StatusUpdate(update) if update.is_final
                    && matches!(update.status.state, TaskState::Canceled | TaskState::Failed)
            ),
        }
    }
}

impl Run {
    /// Whether the run is cut, or being cut.
    pub(crate) fn is_cut(&self) -> bool {
        self.cut.claimed.load(Ordering::SeqCst)
    }

    /// Closes the run for a cut and stops its running turns. False when
    /// another cut already owns the run.
    pub(crate) async fn claim_cut(&self) -> bool {
        let mut state = self.tasks.write().await;
        if self.cut.claimed.swap(true, Ordering::SeqCst) {
            return false;
        }
        for record in &mut state.tasks {
            // A turn somebody already canceled is not the runner's cut.
            if !record.task.status.state.is_terminal() && !*record.cancel.borrow() {
                record.cut = Some(CutMark::Claimed);
                record.accepting_steers = false;
                record.cancel.send(true).ok();
            }
        }
        true
    }

    /// Sees a claimed cut through: stops the run, syncs its journal and, for
    /// each turn it stopped, reports why and waits until the server's DELETE
    /// or the deadline. The caller then removes the run.
    pub(crate) async fn deliver_cut(&self, cause: InterruptionCause, runner: &str) {
        let started = Instant::now();
        let stop = async {
            if let Some(jobs) = &self.jobs {
                jobs.stop_session().await;
            }
            if let Some(reporter) = &self.reporter {
                reporter.flush().await;
            }
            drop(self.turn.lock().await);
        };
        if tokio::time::timeout(STOP_BOUND, stop).await.is_err() {
            tracing::warn!(workload = %self.workload, "a cut run did not stop in time");
        }
        let synced = self.sync_for_cut().await;
        let reports = self.report_cut(cause, runner, synced).await;
        if reports.is_empty() {
            return;
        }
        let acknowledged =
            tokio::time::timeout_at(started + ACK_DEADLINE, self.cut.acknowledged.cancelled())
                .await
                .is_ok();
        for (task_id, a2a_task_id, report) in reports {
            let Interruption { at, cause, runner } = &report.interruption;
            let (at, cause) = (at.to_rfc3339(), cause.as_str());
            if acknowledged {
                tracing::info!(%task_id, %a2a_task_id, cause, %runner, %at,
                    "runner cut report acknowledged");
            } else {
                tracing::warn!(%task_id, %a2a_task_id, cause, %runner, %at,
                    "runner cut report not acknowledged");
            }
        }
    }

    /// The cut's journal sync, after which nothing writes the journal. False
    /// when it failed or did not finish in [`SYNC_BOUND`].
    async fn sync_for_cut(&self) -> bool {
        let synced = match &self.journal {
            None => true,
            Some(journal) => {
                let sync = async { journal.lock().await.sync().await };
                match tokio::time::timeout(SYNC_BOUND, sync).await {
                    Ok(Ok(())) => true,
                    Ok(Err(error)) => {
                        tracing::warn!(workload = %self.workload, %error, "cut journal sync failed");
                        false
                    }
                    Err(_) => {
                        tracing::warn!(workload = %self.workload, "cut journal sync timed out");
                        false
                    }
                }
            }
        };
        // A sync a turn began before the cut is dropped with this one.
        self.cut.abandoned.cancel();
        synced
    }

    /// Records the report as the final status of each turn the cut stopped.
    /// Returns the engine task, the A2A task and the report of each.
    async fn report_cut(
        &self,
        cause: InterruptionCause,
        runner: &str,
        journal_synced: bool,
    ) -> Vec<(String, String, RunnerCut)> {
        let report = RunnerCut {
            interruption: Interruption::new(cause, runner, Utc::now()),
            journal_synced,
        };
        let value = serde_json::to_value(&report).expect("a cut report serializes");
        let mut reports = Vec::new();
        let mut state = self.tasks.write().await;
        let state = &mut *state;
        for record in &mut state.tasks {
            if record.cut != Some(CutMark::Claimed) || record.task.status.state.is_terminal() {
                continue;
            }
            let mut update = status_event(
                &record.task.id,
                &record.task.context_id,
                TaskState::Canceled,
                None,
                true,
            );
            if let StreamResult::StatusUpdate(update) = &mut update {
                update.metadata = Some(BTreeMap::from([(
                    RUNNER_CUT_METADATA_KEY.to_owned(),
                    value.clone(),
                )]));
            }
            record.apply(&update);
            record.events.push(update.clone());
            // Logged before the send: the report is on record either way.
            tracing::info!(
                task_id = %record.engine_task,
                a2a_task_id = %record.task.id,
                cause = cause.as_str(),
                runner,
                at = %report.interruption.at_rfc3339(),
                journal_synced,
                "runner cut report"
            );
            record.cut = Some(CutMark::Reported);
            record.live.send(update.clone()).ok();
            for delivery in state.deliveries.values_mut() {
                if delivery.task_id == record.task.id {
                    delivery.fallback_events.push(update.clone());
                }
            }
            reports.push((
                record.engine_task.clone(),
                record.task.id.clone(),
                report.clone(),
            ));
        }
        self.cut
            .reported
            .store(!reports.is_empty(), Ordering::SeqCst);
        reports
    }

    /// The server deleted the run: once the reports are recorded, that says
    /// it stored them.
    pub(crate) fn acknowledge_cut(&self) {
        if self.cut.reported.load(Ordering::SeqCst) {
            self.cut.acknowledged.cancel();
        }
    }

    /// Marks the cut run as removed from the runner.
    pub(crate) fn finish_cut(&self) {
        self.cut.removed.cancel();
    }

    /// Waits until the cut run is removed from the runner.
    pub(crate) async fn cut_removed(&self) {
        self.cut.removed.cancelled().await;
    }
}
