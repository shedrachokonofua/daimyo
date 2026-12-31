//! Task state machine, admission, leases, adoption and deadline timers.
//!
//! [`next_state`] is the pure §8.1 diagram. [`Admission`] applies the §8.2
//! admission order and serves the authorized reads. [`Engine`] supervises the
//! admitted tasks: it claims them, streams their agent events, adopts the ones
//! whose lease expired and cancels the ones past their deadline (§8.3–8.5).
#![warn(missing_docs)]

pub(crate) mod admission;
mod artifacts;
mod audit;
pub mod budgets;
pub mod command_task;
mod completion;
mod config;
mod datasets;
mod deps;
mod engine;
mod events;
pub mod file_sets;
pub mod files;
mod interruption;
pub(crate) mod journal;
mod machine;
pub mod machine_host;
pub mod memory;
pub mod memory_dream;
pub mod memory_index;
pub mod memory_merge;
mod memory_transcript;
pub mod memory_upkeep;
mod metrics;
mod outcome;
pub mod places;
pub mod recall;
pub mod recall_scrub;
pub mod recall_sql;
mod redact;
pub mod search;
pub mod search_delphi;
pub mod session;
mod store_rows;
pub mod stores;
pub mod supervisor;
pub mod swarm;
mod trace;
mod view;

pub use admission::Admission;
pub use artifacts::{ArtifactWritten, read_artifact, write_artifact};
pub use audit::{AuditRecord, Decision, append_in};
pub use budgets::Budgets;
pub use command_task::CreateCommandTask;
pub use completion::{
    cleanup_workload_sandboxes, reap_orphan_task_objects, reconcile_provisional, settle_terminal,
};
#[doc(hidden)]
pub async fn refresh_background_session_spend_for_test(
    deps: &EngineDeps,
    session: &daimyo_types::ids::SessionId,
) -> Result<f64, String> {
    completion::refresh_background_session_spend(deps, session).await
}
pub use config::{
    Caps, DEFAULT_DELPHI_COLLECTION_PREFIX, DEFAULT_DELPHI_TIMEOUT_MS, DelphiConfig, EngineConfig,
    SearchBackendKind, SearchConfig, WorkspacePvcConfig, default_harness_max_concurrent,
};
pub use datasets::{DatasetEntry, DatasetWritten, list_datasets, read_dataset, write_dataset};
pub use deps::{AuthzSource, EngineDeps, SandboxCleaner, TaskTerminal};
pub use engine::Engine;
pub use machine::{Illegal, TaskInput, next_state};
pub use memory_dream::DreamView;
pub use metrics::{Metrics, TerminalObservation};
pub use outcome::grades_of;
pub use places::Places;
pub use search::{
    IndexOutcome, MemoryDocKey, MemoryIndexDoc, MemorySearchOutcome, MemorySearchRequest,
    PostgresSearchBackend, RecallSearchOutcome, RecallSearchRequest, RecallTaskScoreRequest,
    RecallTurnDoc, SearchBackend, postgres_search_backend,
};
pub use search_delphi::DelphiSearchBackend;
pub use swarm::Swarms;
pub use trace::TraceContext;
pub use view::{
    AdmissionLookupView, CreateTask, GrantStateView, ListTasks, Page, RevokeGrants, TaskView,
};

/// The failure reason a quota rejection carries (§8.6).
pub const QUOTA_REJECTION_REASON: daimyo_types::task::FailureReason =
    daimyo_types::task::FailureReason::Limits;
