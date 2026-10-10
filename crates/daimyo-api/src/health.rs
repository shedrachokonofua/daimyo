//! The NATS status `/readyz` reports, kept by a background checker (§18).
//!
//! Readiness never waits on NATS: the outbox and the engine tolerate an
//! outage, and a probe that blocks on an unreachable server would outlast the
//! kubelet's readiness timeout and take every replica out of the Service.
//! [`NatsHealth::run`] probes NATS every [`NATS_CHECK_EVERY`] and records the
//! outcome; `/readyz` only reads the last one.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use daimyo_events::NatsRouter;
use tokio_util::sync::CancellationToken;

/// How often the checker probes NATS.
pub const NATS_CHECK_EVERY: Duration = Duration::from_secs(5);

/// How long one probe waits for NATS before recording it unavailable.
const NATS_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// The last NATS probe outcome, shared by the checker and `/readyz`.
#[derive(Debug, Default)]
pub struct NatsHealth {
    /// `None` until the first probe finishes.
    last: Mutex<Option<Result<(), String>>>,
}

impl NatsHealth {
    /// A status no probe has written yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// The last probe outcome; `Err` until the first probe finishes.
    pub fn status(&self) -> Result<(), String> {
        self.lock()
            .clone()
            .unwrap_or_else(|| Err("not checked yet".to_owned()))
    }

    /// Records one probe outcome, logging when NATS goes down or comes back.
    pub fn record(&self, outcome: Result<(), String>) {
        let mut last = self.lock();
        match (last.as_ref(), &outcome) {
            (None | Some(Ok(())), Err(err)) => {
                tracing::warn!(error = %err, "nats is unavailable; readiness unaffected");
            }
            (Some(Err(_)), Ok(())) => tracing::info!("nats is reachable again"),
            _ => {}
        }
        *last = Some(outcome);
    }

    /// Probes `nats` now and then every [`NATS_CHECK_EVERY`] until
    /// `shutdown`, recording each outcome here and as `daimyo_nats_up`.
    pub async fn run(
        self: Arc<Self>,
        nats: NatsRouter,
        metrics: daimyo_engine::Metrics,
        shutdown: CancellationToken,
    ) {
        loop {
            let outcome = match tokio::time::timeout(
                NATS_PROBE_TIMEOUT,
                nats.default_context().query_account(),
            )
            .await
            {
                Ok(Ok(_)) => Ok(()),
                Ok(Err(err)) => Err(err.to_string()),
                Err(_) => Err(format!("timed out after {NATS_PROBE_TIMEOUT:?}")),
            };
            metrics.set_nats_up(outcome.is_ok());
            self.record(outcome);
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(NATS_CHECK_EVERY) => {}
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Result<(), String>>> {
        self.last
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_is_unavailable_until_the_first_probe_and_then_the_last_outcome() {
        let health = NatsHealth::new();
        assert!(health.status().is_err());
        health.record(Ok(()));
        assert_eq!(health.status(), Ok(()));
        health.record(Err("connection refused".to_owned()));
        assert_eq!(health.status(), Err("connection refused".to_owned()));
    }
}
