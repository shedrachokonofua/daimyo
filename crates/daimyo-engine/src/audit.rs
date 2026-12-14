//! Audit records the engine writes: admission outcomes and mutations.
//!
//! [`AuditRecord`] and [`Decision`] re-export the store's shapes so engine
//! modules name one type. [`append_in`] joins the caller's transaction, so a
//! rolled-back admission leaves no audit row behind. Cedar decisions are not
//! written here: [`daimyo_authz::Authorizer::authorize`] audits each one itself.

pub use daimyo_store::audit::{AuditRecord, Decision};

use daimyo_store::audit::{self, AuditRow};
use sqlx::postgres::PgConnection;

/// Appends `rec` inside the caller's transaction.
///
/// Unlike [`audit::append`] this never commits on its own: the caller owns the
/// transaction, so a rolled-back caller leaves no row behind. No org-wide
/// advisory lock is taken; the leader-elected audit linker links committed rows
/// asynchronously off the request path.
pub async fn append_in(
    conn: &mut PgConnection,
    rec: &AuditRecord,
) -> Result<AuditRow, daimyo_store::StoreError> {
    audit::append_in(conn, rec).await
}
