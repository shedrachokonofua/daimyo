//! Audit records the engine writes: admission decisions and mutations.
//!
//! [`AuditRecord`] and [`Decision`] re-export the store's shapes so engine
//! modules name one type. [`append_in`] joins the caller's transaction, so a
//! rolled-back admission leaves no audit row behind.

pub use daimyo_store::audit::{AuditRecord, Decision};

use daimyo_store::audit::{self, AuditRow};
use sqlx::postgres::PgConnection;

/// Appends `rec` inside the caller's transaction.
///
/// Unlike [`audit::append`] this never commits on its own: the caller owns the
/// transaction, and the hash chain still serializes per org through the
/// transaction-scoped advisory lock, because the lock lives until the caller
/// commits.
pub async fn append_in(
    conn: &mut PgConnection,
    rec: &AuditRecord,
) -> Result<AuditRow, daimyo_store::StoreError> {
    audit::append_in(conn, rec).await
}
