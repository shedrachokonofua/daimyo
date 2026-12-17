//! The session log pump: copies turn events into session logs as they happen,
//! so the session log subject is live (§12.2).
//!
//! A turn's task events commit to `task_events` alone; they are copied into
//! the session's log (`session_events`, which numbers them and queues each on
//! `daimyo.<org>.sessionlog.<session>`) only when something calls
//! [`sessions::sync_log`] or appends a session event. Readers of the session
//! SSE do that on every wake, but a JetStream consumer of the log subject has
//! no reader in front of it. This loop is that reader for every session: each
//! task event of a session's turn marks a session wake in its transaction, and
//! the pump syncs that session's log once the wake arrives.
//!
//! The copy runs in its own transaction after the task event committed, never
//! inside it, so the turn's writers never wait on (or deadlock with) the
//! session row lock. Wakes are hints: a lost or lagged wake is caught by a
//! slow backstop that syncs every `hot` session, the only ones whose turns
//! can still add events.

use std::collections::BTreeSet;
use std::time::Duration;

use daimyo_store::log_wake::LogWake;
use daimyo_store::{LockKey, Store, sessions};
use daimyo_types::ids::SessionId;
use tokio::time::{Instant, sleep, sleep_until};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::error::Result;

/// Default interval of the backstop sync over every hot session.
const BACKSTOP: Duration = Duration::from_secs(30);
/// Wait between attempts at the lock, and after a failed pass.
const RETRY: Duration = Duration::from_secs(5);
/// Session wakes drained into one pass at most, so a busy session cannot
/// starve the backstop.
const MAX_PASS: usize = 256;

/// Keeps every session's log, and so its log subject, current (§12.2).
///
/// One replica runs it at a time, under [`LockKey::SessionLog`]; the others
/// wait to take over. Syncing a log twice is harmless (the copy is idempotent
/// under the session row lock), so the lock only saves the duplicate work.
pub struct SessionLogPump {
    store: Store,
    backstop: Duration,
}

impl SessionLogPump {
    /// A pump over `store`.
    pub fn new(store: Store) -> Self {
        Self {
            store,
            backstop: BACKSTOP,
        }
    }

    /// Sets the interval of the backstop sync over every hot session.
    pub fn with_backstop(mut self, backstop: Duration) -> Self {
        self.backstop = backstop;
        self
    }

    /// Holds [`LockKey::SessionLog`] and syncs session logs until `shutdown`.
    pub async fn run(self, shutdown: CancellationToken) {
        loop {
            if shutdown.is_cancelled() {
                return;
            }
            let guard = match self.store.try_advisory_lock(LockKey::SessionLog).await {
                Ok(Some(guard)) => guard,
                Ok(None) => {
                    debug!("session log lock held elsewhere; waiting");
                    sleep_or_shutdown(&shutdown, RETRY).await;
                    continue;
                }
                Err(err) => {
                    warn!(error = %err, "session log lock failed");
                    sleep_or_shutdown(&shutdown, RETRY).await;
                    continue;
                }
            };
            info!("session log pump holds the lock");
            let lost = tokio::select! {
                () = guard.lost() => true,
                () = self.pump_until(&shutdown) => false,
            };
            if lost {
                warn!("session log pump lost its lock; re-acquiring");
                continue;
            }
            if let Err(err) = guard.release().await {
                warn!(error = %err, "releasing the session log lock failed");
            }
            return;
        }
    }

    /// Syncs woken sessions, and every hot one each backstop, until `shutdown`.
    async fn pump_until(&self, shutdown: &CancellationToken) {
        // Subscribed before the first backstop pass, so a turn event that
        // commits while that pass runs still wakes the next one.
        let mut wake = LogWake::all_sessions(&self.store);
        let mut sweep = true;
        let mut next_sweep = Instant::now();
        while !shutdown.is_cancelled() {
            if sweep || Instant::now() >= next_sweep {
                if let Err(err) = self.sync_hot().await {
                    warn!(error = %err, "session log backstop failed");
                    sleep_or_shutdown(shutdown, RETRY).await;
                    continue;
                }
                sweep = false;
                // A fixed deadline, so a steady stream of wakes cannot put
                // the sweep off forever.
                next_sweep = Instant::now() + self.backstop;
            }
            let first = tokio::select! {
                () = shutdown.cancelled() => return,
                () = sleep_until(next_sweep) => continue,
                next = wake.next_session() => next,
            };
            // `None`: this subscriber lagged and lost wakes; sweep instead.
            let Some(first) = first else {
                sweep = true;
                continue;
            };
            let mut due = BTreeSet::from([first]);
            while due.len() < MAX_PASS {
                match tokio::time::timeout(Duration::ZERO, wake.next_session()).await {
                    Ok(Some(next)) => {
                        due.insert(next);
                    }
                    Ok(None) => {
                        sweep = true;
                        break;
                    }
                    Err(_) => break,
                }
            }
            for session in due {
                let Ok(session) = SessionId::new(session.clone()) else {
                    debug!(session, "ignoring a wake for a malformed session id");
                    continue;
                };
                if let Err(err) = sync(&self.store, &session).await {
                    // The next wake or the backstop retries it.
                    warn!(error = %err, %session, "syncing a session log failed");
                }
            }
        }
    }

    async fn sync_hot(&self) -> Result<()> {
        let hot = {
            let mut tx = self.store.engine_tx().await?;
            let hot = sessions::hot_ids(&mut tx).await?;
            tx.commit().await.map_err(daimyo_store::StoreError::Sql)?;
            hot
        };
        for session in hot {
            if let Err(err) = sync(&self.store, &session).await {
                warn!(error = %err, %session, "syncing a session log failed");
            }
        }
        Ok(())
    }
}

/// Copies `session`'s missing turn events into its log, in one transaction.
async fn sync(store: &Store, session: &SessionId) -> Result<()> {
    let mut tx = store.engine_tx().await?;
    match sessions::sync_log(&mut tx, session).await {
        Ok(()) => {}
        // Deleted since the wake (or never a session of this database).
        Err(daimyo_store::StoreError::NotFound { .. }) => return Ok(()),
        Err(err) => return Err(err.into()),
    }
    tx.commit().await.map_err(daimyo_store::StoreError::Sql)?;
    Ok(())
}

async fn sleep_or_shutdown(shutdown: &CancellationToken, duration: Duration) {
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = sleep(duration) => {}
    }
}
