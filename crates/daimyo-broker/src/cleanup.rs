//! Owner-scoped Deskplane release after backend teardown, independent of grant revocation.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use daimyo_identity::TaskClaims;
use daimyo_store::{LockKey, Store, deskplane_cleanup};
use tokio_util::sync::CancellationToken;

use crate::{Broker, BrokerError, Result};

/// How often an idle sweeper sleeps between passes. The store's claim query
/// separately leases a claimed row for 30 seconds while its attempt runs.
const EVERY: Duration = Duration::from_secs(30);
/// Total work one sweep tick may run before the next tick starts.
const TICK_BUDGET: Duration = Duration::from_secs(20);
/// Per-task bound covering the claim, token mint, HTTP call and completion.
const ATTEMPT_BUDGET: Duration = Duration::from_secs(12);
/// First retry delay. The claim query currently uses the same 30-second lease.
const RETRY_BASE_SECS: i32 = 30;
/// Retry delay ceiling.
const RETRY_MAX_SECS: i32 = 300;
const MAX_WORKERS: usize = 16;
/// Release-worker budget after backend teardown makes the identity eligible,
/// under healthy bounded database latency and bounded backlog. Hung teardown
/// falls back to Deskplane idle leases rather than this worker guarantee.
const TERMINAL_RELEASE_BOUND: Duration = Duration::from_secs(120);

const _: () = assert!(ATTEMPT_BUDGET.as_secs() <= TICK_BUDGET.as_secs());
const _: () = assert!(RETRY_BASE_SECS as u64 <= EVERY.as_secs());

// One sweep wait, the first attempt, one retry backoff, the next sweep wait
// and the retry attempt must fit the post-teardown release-worker budget.
const _: () = assert!(
    EVERY.as_secs()
        + ATTEMPT_BUDGET.as_secs()
        + RETRY_BASE_SECS as u64
        + EVERY.as_secs()
        + ATTEMPT_BUDGET.as_secs()
        <= TERMINAL_RELEASE_BOUND.as_secs()
);

// A tick already in progress adds its budget before the first attempt, and
// the next tick starts at most one budget-plus-interval later.
const _: () = assert!(
    TICK_BUDGET.as_secs()
        + EVERY.as_secs()
        + TICK_BUDGET.as_secs()
        + EVERY.as_secs()
        + ATTEMPT_BUDGET.as_secs()
        <= TERMINAL_RELEASE_BOUND.as_secs()
);

/// Exponential retry delay for a failed attempt, based on attempts spent.
fn retry_delay(attempts: i32) -> i32 {
    RETRY_BASE_SECS
        .saturating_mul(1_i32 << (attempts - 1).clamp(0, 4))
        .min(RETRY_MAX_SECS)
}

pub(crate) fn valid_release_target(target: &url::Url) -> bool {
    let loopback = target.scheme() == "http"
        && matches!(target.host_str(), Some("127.0.0.1" | "[::1]" | "localhost"));
    (target.scheme() == "https" || loopback)
        && target.username().is_empty()
        && target.password().is_none()
        && target.path() == "/api/sessions/release"
        && target.query().is_none()
        && target.fragment().is_none()
}

impl Broker {
    /// Releases this workload only after its backend is gone. Errors affect
    /// only the retry row. The durable due-time claim prevents overlapping
    /// workers from duplicating work. Terminal completion never calls this;
    /// only the independent sweeper does. Without a configured release
    /// endpoint, returns without accessing the store or its cleanup pool.
    pub async fn cleanup_workload(
        &self,
        store: &Store,
        workload: &daimyo_types::workload::Workload,
    ) -> Result<()> {
        let Some(client) = self.release_client.as_ref() else {
            return Ok(());
        };
        let mut conn = store.cleanup_conn().await?;
        let rows = deskplane_cleanup::claim(&mut conn, workload).await?;
        drop(conn);
        for deskplane_cleanup::CleanupAttempt {
            release_url: target,
            claims: snapshot,
            generation,
            attempts,
        } in rows
        {
            // Claims, not the cleanup row's workload kind, define the release
            // subject: migrated session rows retain their original task: identity.
            let mut claims: TaskClaims = serde_json::from_value(snapshot)
                .map_err(|_| BrokerError::Grant("invalid Deskplane cleanup identity".into()))?;
            claims.exp = Utc::now() + chrono::Duration::minutes(2);
            let endpoint = self
                .cfg
                .deskplane_release_url
                .clone()
                .or_else(|| url::Url::parse(&target).ok())
                .filter(valid_release_target)
                .ok_or_else(|| BrokerError::Grant("invalid deskplaneReleaseUrl".into()))?;
            let release = async {
                let token = self.issuer.issue_deskplane_release(claims).await?;
                client
                    .post(endpoint)
                    .bearer_auth(token)
                    .send()
                    .await
                    .map_err(|_| {
                        BrokerError::Grant("Deskplane release request failed; retry pending".into())
                    })
            }
            .await;
            let permanent = release.as_ref().is_ok_and(|response| {
                response.status().is_client_error()
                    && response.status().as_u16() != 408
                    && response.status().as_u16() != 429
            });
            let mut conn = store.cleanup_conn().await?;
            match release {
                Ok(response) if response.status().is_success() => {
                    deskplane_cleanup::complete(&mut conn, workload, &target, generation).await?;
                }
                result => {
                    // Park, rather than discard, exhausted identities for operator recovery.
                    let exhausted = attempts >= if permanent { 3 } else { 24 };
                    let delay = retry_delay(attempts);
                    deskplane_cleanup::defer(
                        &mut conn,
                        workload,
                        &target,
                        generation,
                        exhausted,
                        delay as f64,
                    )
                    .await?;
                    if exhausted {
                        tracing::error!(%workload, "Deskplane cleanup parked after retry exhaustion; idle lease remains fallback");
                    }
                    return Err(match result {
                        Ok(response) => BrokerError::Grant(format!(
                            "Deskplane release returned {}; cleanup retained",
                            response.status()
                        )),
                        Err(error) => error,
                    });
                }
            }
        }
        Ok(())
    }

    /// Runs one bounded batch; no grant revocation, backend teardown or general
    /// sweep lock is held. Every statement uses the dedicated cleanup pool, so
    /// a slow release or retry burst cannot consume engine-pool connections.
    /// Disabled cleanup returns without accessing either pool.
    pub async fn cleanup_once(self: &Arc<Self>, store: &Store) -> Result<()> {
        if self.release_client.is_none() {
            return Ok(());
        }
        let mut conn = store.cleanup_conn().await?;
        let workloads = deskplane_cleanup::due_workloads(&mut conn).await?;
        drop(conn);
        let mut jobs = tokio::task::JoinSet::new();
        for workload in workloads {
            if jobs.len() >= MAX_WORKERS {
                let _ = jobs.join_next().await;
            }
            let broker = self.clone();
            let store = store.share();
            jobs.spawn(async move {
                match tokio::time::timeout(
                    ATTEMPT_BUDGET,
                    broker.cleanup_workload(&store, &workload),
                )
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => {
                        tracing::warn!(%workload, %error, "Deskplane cleanup remains pending")
                    }
                    Err(_) => {
                        tracing::warn!(%workload, "Deskplane cleanup timed out; retry pending")
                    }
                }
            });
        }
        while jobs.join_next().await.is_some() {}
        Ok(())
    }

    /// Dedicated singleton cleanup loop. It owns every post-teardown release:
    /// terminal completion only clears the backend handle. It takes the lock
    /// and works immediately, then sleeps 30 seconds between passes; a first
    /// release completes within one in-progress tick budget, one interval and
    /// one attempt, and one recoverable failure within the documented
    /// two-minute bound. Each tick has a 20-second total budget and 16 workers.
    pub async fn cleanup_sweeper(
        self: Arc<Self>,
        store: Store,
        shutdown: CancellationToken,
    ) -> Result<()> {
        if self.release_client.is_none() {
            return Ok(());
        }
        loop {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            if let Some(guard) = store.try_advisory_lock(LockKey::DeskplaneCleanup).await? {
                let work = async {
                    loop {
                        match tokio::time::timeout(TICK_BUDGET, self.cleanup_once(&store)).await {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => {
                                tracing::warn!(%error, "Deskplane cleanup tick failed")
                            }
                            Err(_) => tracing::warn!("Deskplane cleanup tick budget exhausted"),
                        }
                        tokio::time::sleep(EVERY).await;
                    }
                };
                tokio::select! {
                    _ = shutdown.cancelled() => { guard.release().await?; return Ok(()); }
                    _ = guard.lost() => {}
                    _ = work => {}
                }
            }
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep(EVERY) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_success_and_one_retry_fit_the_terminal_bound() {
        let attempt = ATTEMPT_BUDGET;
        let first_success = TICK_BUDGET + EVERY + attempt;
        let first_retry = EVERY
            + attempt
            + Duration::from_secs(retry_delay(1).try_into().unwrap())
            + EVERY
            + attempt;
        // A tick already in progress adds its budget before the first attempt,
        // and the next tick starts at most one budget-plus-interval later.
        let with_in_progress_tick = TICK_BUDGET + EVERY + TICK_BUDGET + EVERY + attempt;
        assert!(first_success <= TERMINAL_RELEASE_BOUND);
        assert!(first_retry <= TERMINAL_RELEASE_BOUND);
        assert!(with_in_progress_tick <= TERMINAL_RELEASE_BOUND);
    }

    #[test]
    fn retry_delay_starts_at_the_claim_lease_and_stays_capped() {
        assert_eq!(retry_delay(1), RETRY_BASE_SECS);
        assert_eq!(EVERY.as_secs(), RETRY_BASE_SECS as u64);
        assert_eq!(retry_delay(24), RETRY_MAX_SECS);
        assert!(retry_delay(1) < retry_delay(2));
    }
}
