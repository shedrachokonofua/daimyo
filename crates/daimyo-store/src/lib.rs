//! sqlx queries, migrations and row-level-security session setup for Daimyo.
//!
//! All SQL in Daimyo lives in this crate and is checked at compile time; the
//! committed `.sqlx/` cache lets CI build with `SQLX_OFFLINE=true`.
#![warn(missing_docs)]

pub mod a2a_contexts;
pub mod agents;
pub mod approvals;
pub mod attestations;
pub mod audit;
pub mod board;
pub mod board_members;
pub mod budgets;
pub mod command_tasks;
pub mod config_bundles;
pub mod data_stores;
pub mod deskplane_cleanup;
pub mod egress;
pub mod endpoints;
pub mod event_subscriptions;
pub mod event_waits;
pub mod execution;
pub mod file_sets;
pub mod files;
pub mod git_identities;
pub mod grades;
pub mod grant_state;
pub mod grants;
pub mod idempotency;
pub mod jsonb;
pub mod lease_groups;
pub mod leases;
pub mod ledger;
pub mod log_wake;
pub mod machine_approvals;
pub mod machine_continuation;
pub mod machine_triggers;
pub mod machine_wait;
pub mod machines;
pub mod mcp_subscriptions;
pub mod memory;
pub mod mirror;
pub mod orgs;
pub mod outbox;
pub mod policies;
pub mod projects;
pub mod revisions;
pub mod sandboxes;
pub mod schedules;
pub mod session_jobs;
pub mod session_steers;
pub mod sessions;
pub mod supervision;
pub mod swarm_governance;
pub mod swarm_ownership;
pub mod swarm_persistence;
pub mod swarm_roles;
pub mod swarm_sandbox_slots;
pub mod swarm_sandboxes;
pub mod swarms;
pub mod task_events;
pub mod tasks;
pub mod timers;
pub mod transcripts;
pub mod trigger_failures;
pub mod vfs;
pub mod workflow_runs;
pub mod workflow_steps;
pub mod workflow_trigger_batches;
pub mod workflow_trigger_keys;
pub mod workflows;
pub mod workspace_queue;

mod error;
mod lock;
mod store;

pub use error::{DataError, Result, StoreError};
pub use lock::{AdvisoryLockGuard, LOCK_CHECK_EVERY, LockKey};
pub use store::{Store, StreamCopies, TestDatabase, create_test_database};
