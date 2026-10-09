//! Run state machine, admission, leases, adoption and deadline timers.
//!
//! [`next_state`] is the pure §8.1 diagram. [`Admission`] applies the §8.2
//! admission order and serves the authorized reads. [`Engine`] supervises the
//! admitted runs: it claims them, streams their agent events, adopts the ones
//! whose lease expired and cancels the ones past their deadline (§8.3–8.5).
#![warn(missing_docs)]

pub(crate) mod admission;
mod artifacts;
mod audit;
mod completion;
mod config;
mod datasets;
mod deps;
mod engine;
mod events;
mod machine;
mod metrics;
mod store_rows;
mod supervisor;
mod trace;
mod view;
pub mod session;

pub use admission::Admission;
pub use artifacts::{ArtifactWritten, read_artifact, write_artifact};
pub use audit::{AuditRecord, Decision, append_in};
pub use completion::{cleanup_run_sandboxes, reconcile_provisional, settle_terminal};
pub use config::{Caps, EngineConfig};
pub use datasets::{DatasetWritten, read_dataset, write_dataset};
pub use deps::{AuthzSource, EngineDeps, RunTerminal, SandboxCleaner};
pub use engine::Engine;
pub use machine::{Illegal, RunInput, next_state};
pub use metrics::{Metrics, TerminalObservation};
pub use trace::TraceContext;
pub use view::{CreateRun, ListRuns, Page, RunView};

/// The failure reason a quota rejection carries (§8.6).
pub const QUOTA_REJECTION_REASON: daimyo_types::run::FailureReason =
    daimyo_types::run::FailureReason::Limits;
