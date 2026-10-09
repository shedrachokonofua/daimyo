//! sqlx queries, migrations and row-level-security session setup for Daimyo.
//!
//! All SQL in Daimyo lives in this crate and is checked at compile time; the
//! committed `.sqlx/` cache lets CI build with `SQLX_OFFLINE=true`.
#![warn(missing_docs)]

pub mod agents;
pub mod audit;
pub mod config_bundles;
pub mod endpoints;
pub mod grants;
pub mod idempotency;
pub mod ledger;
pub mod orgs;
pub mod outbox;
pub mod projects;
pub mod revisions;
pub mod run_events;
pub mod runs;
pub mod sandboxes;

mod error;
mod lock;
mod store;

pub use error::{Result, StoreError};
pub use lock::{AdvisoryLockGuard, LockKey};
pub use store::{Store, create_test_database};
