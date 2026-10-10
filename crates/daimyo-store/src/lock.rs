//! PostgreSQL advisory locks gating the singleton loops (D17).

use sqlx::postgres::PgConnection;

use crate::error::Result;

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
}

impl LockKey {
    /// The stable 64-bit key used with `pg_advisory_lock`.
    pub fn as_i64(self) -> i64 {
        match self {
            LockKey::Outbox => 1,
            LockKey::Controller => 2,
            LockKey::Timers => 3,
            LockKey::Adoption => 4,
            LockKey::Sweeps => 5,
            LockKey::SandboxReaper => 6,
        }
    }
}

/// A held session-level advisory lock; the lock is released when the guard is
/// dropped (explicitly with [`AdvisoryLockGuard::release`], otherwise by the
/// connection closing).
pub struct AdvisoryLockGuard {
    conn: Option<PgConnection>,
    key: LockKey,
}

impl AdvisoryLockGuard {
    /// Wraps a connection that already holds `key`.
    pub(crate) fn new(conn: PgConnection, key: LockKey) -> Self {
        Self {
            conn: Some(conn),
            key,
        }
    }

    /// The key this guard holds.
    pub fn key(&self) -> LockKey {
        self.key
    }

    /// Releases the lock now instead of waiting for the connection to close.
    pub async fn release(mut self) -> Result<()> {
        if let Some(mut conn) = self.conn.take() {
            let _: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
                .bind(self.key.as_i64())
                .fetch_one(&mut conn)
                .await?;
        }
        Ok(())
    }
}

impl Drop for AdvisoryLockGuard {
    fn drop(&mut self) {
        // Closing the connection releases every session-level lock it holds.
        drop(self.conn.take());
    }
}
