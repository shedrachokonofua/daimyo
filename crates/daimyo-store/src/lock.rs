//! PostgreSQL advisory locks gating the singleton loops (D17).
//!
//! A session-level lock lives exactly as long as the session holding it. When
//! that session dies (a Postgres restart or failover, `pg_terminate_backend`,
//! a network blip) the server releases the lock and another replica takes
//! it, while the process that held it has not noticed. Each
//! [`AdvisoryLockGuard`] therefore watches its dedicated connection: every
//! [`LOCK_CHECK_EVERY`] it asks the server whether this session still holds the
//! key, and when the check fails, times out or answers no, the guard reports
//! the lock lost through [`AdvisoryLockGuard::lost`]. Every singleton loop
//! races its work against `lost()` and goes back to acquiring when it fires,
//! so two replicas never run one loop for longer than one check.
use std::time::Duration;

use sqlx::Connection;
use sqlx::postgres::PgConnection;
use tokio::task::JoinHandle;
use tokio_util::sync::{CancellationToken, WaitForCancellationFuture};

use crate::error::Result;

/// How often a guard checks that its session still holds the lock.
///
/// Bounds how long a replica keeps running a singleton loop after its session
/// died and another replica could take the lock.
pub const LOCK_CHECK_EVERY: Duration = Duration::from_secs(1);

/// How long one check may take before the lock counts as lost: a session
/// behind a dead network path never answers.
const CHECK_TIMEOUT: Duration = Duration::from_secs(3);

/// Whether this session holds the bigint advisory lock `$1`: `pg_locks`
/// splits a bigint key into `classid` (high 32 bits) and `objid` (low 32
/// bits), with `objsubid = 1`.
const STILL_HELD: &str = "SELECT EXISTS (SELECT 1 FROM pg_locks \
     WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND granted \
     AND objsubid = 1 AND ((classid::bigint << 32) | objid::bigint) = $1)";

/// The singleton loops that may only run on one replica at a time (D17).
///
/// Every loop has its own key: a loop holds its lock for its whole life, so
/// two loops sharing a key would leave one of them never running.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LockKey {
    /// The outbox publisher.
    Outbox,
    /// The config controller.
    Controller,
    /// The durable timer loop.
    Timers,
    /// The adoption loop.
    Adoption,
    /// The broker's grant revocation sweep (§9.3).
    Sweeps,
    /// The sandbox TTL reaper (§10).
    SandboxReaper,
    /// The cron schedule loop (§12.6).
    Schedules,
    /// The tool-approval sweep (§9.4).
    ToolApprovals,
    /// The memory loops: the search indexer and the dream reconciler (§11c.3).
    Memory,
    /// Authenticated Deskplane cleanup, independent of grant/backend sweeps.
    DeskplaneCleanup,
    /// The memory upkeep loop: what is due for a store, with nobody asking
    /// (§11c.3). Its own key, so a long round never holds up the indexer.
    MemoryUpkeep,
    /// The MCP SEP-3415 webhook event delivery worker.
    McpWebhooks,
    /// The asynchronous audit-chain linker (§15.2, Q6).
    AuditLinker,
    /// The session log publisher, which copies turn events into session logs
    /// as they happen (§12.2).
    SessionLog,
    /// Serialize preparation and teardown for a member session across replicas.
    MemberWorkspace(i64),
}

impl LockKey {
    /// A distinct key space from the positive singleton IDs. Collisions
    /// only serialize unrelated work. The slot and epoch fence writes.
    pub fn member_workspace(session: &str) -> Self {
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(session.as_bytes());
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&digest[..8]);
        Self::MemberWorkspace(i64::from_be_bytes(bytes))
    }

    /// The stable 64-bit key used with `pg_advisory_lock`.
    pub fn as_i64(self) -> i64 {
        match self {
            LockKey::Outbox => 1,
            LockKey::Controller => 2,
            LockKey::Timers => 3,
            LockKey::Adoption => 4,
            LockKey::Sweeps => 5,
            LockKey::SandboxReaper => 6,
            LockKey::Schedules => 7,
            LockKey::ToolApprovals => 8,
            LockKey::Memory => 9,
            LockKey::DeskplaneCleanup => 10,
            LockKey::MemoryUpkeep => 11,
            LockKey::McpWebhooks => 12,
            LockKey::AuditLinker => 13,
            LockKey::SessionLog => 14,
            LockKey::MemberWorkspace(key) => key | i64::MIN,
        }
    }
}

/// A held session-level advisory lock.
///
/// The lock is released by [`AdvisoryLockGuard::release`], or by the
/// connection closing when the guard is dropped. A background task owns the
/// connection and checks the lock every [`LOCK_CHECK_EVERY`]; once the session is
/// gone, [`AdvisoryLockGuard::lost`] resolves and the holder must stop the
/// work the lock gates.
pub struct AdvisoryLockGuard {
    key: LockKey,
    /// Cancelled by the watcher once the lock is no longer held.
    lost: CancellationToken,
    /// Asks the watcher to hand the connection back for the unlock.
    stop: CancellationToken,
    /// The watcher; yields the connection back, or `None` when the lock was lost.
    watch: Option<JoinHandle<Option<PgConnection>>>,
}

impl AdvisoryLockGuard {
    /// Wraps a connection that already holds `key` and starts watching it.
    pub(crate) fn new(conn: PgConnection, key: LockKey) -> Self {
        let lost = CancellationToken::new();
        let stop = CancellationToken::new();
        let watch = tokio::spawn(watch(conn, key, stop.clone(), lost.clone()));
        Self {
            key,
            lost,
            stop,
            watch: Some(watch),
        }
    }

    /// The key this guard holds.
    pub fn key(&self) -> LockKey {
        self.key
    }

    /// Resolves once the lock is lost: the session holding it died, or no
    /// longer holds it. Never resolves while the lock is held.
    pub fn lost(&self) -> WaitForCancellationFuture<'_> {
        self.lost.cancelled()
    }

    /// Whether the lock has been lost (see [`AdvisoryLockGuard::lost`]).
    pub fn is_lost(&self) -> bool {
        self.lost.is_cancelled()
    }

    /// Releases the lock now instead of waiting for the connection to close.
    ///
    /// A lost lock has nothing left to release and returns `Ok`.
    pub async fn release(mut self) -> Result<()> {
        let Some(watch) = self.watch.take() else {
            return Ok(());
        };
        self.stop.cancel();
        // The watcher hands the connection back between checks.
        let Ok(Some(mut conn)) = watch.await else {
            return Ok(());
        };
        let _: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(self.key.as_i64())
            .fetch_one(&mut conn)
            .await?;
        let _ = conn.close().await;
        Ok(())
    }
}

impl Drop for AdvisoryLockGuard {
    fn drop(&mut self) {
        // Aborting the watcher drops its connection, and closing the
        // connection releases every session-level lock it holds.
        if let Some(watch) = self.watch.take() {
            watch.abort();
        }
    }
}

/// Checks every [`LOCK_CHECK_EVERY`] that `conn` still holds `key`.
///
/// Returns the connection when `stop` is cancelled. When a check fails,
/// times out or finds the lock gone, cancels `lost`, drops the connection
/// (closing the session, so a lock the server still credits it with goes
/// too) and returns `None`.
async fn watch(
    mut conn: PgConnection,
    key: LockKey,
    stop: CancellationToken,
    lost: CancellationToken,
) -> Option<PgConnection> {
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return Some(conn),
            () = tokio::time::sleep(LOCK_CHECK_EVERY) => {}
        }
        let held = tokio::time::timeout(
            CHECK_TIMEOUT,
            sqlx::query_scalar::<_, bool>(STILL_HELD)
                .bind(key.as_i64())
                .fetch_one(&mut conn),
        )
        .await;
        let cause = match held {
            Ok(Ok(true)) => continue,
            Ok(Ok(false)) => "the session no longer holds the lock".to_owned(),
            Ok(Err(err)) => format!("the lock connection failed: {err}"),
            Err(_) => format!("the lock check took longer than {CHECK_TIMEOUT:?}"),
        };
        tracing::warn!(lock = ?key, %cause, "advisory lock lost");
        lost.cancel();
        return None;
    }
}
