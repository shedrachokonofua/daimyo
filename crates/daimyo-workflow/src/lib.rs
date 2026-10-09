//! Workflow and human-task engine: steps, durable timers and event waits.
//!
//! [`WorkflowEngine`] advances workflow runs inside PostgreSQL transactions
//! (§11.3). [`WorkflowAdmission`] starts, reads and cancels them.
//! [`HumanTasks`] lists and resolves human tasks (§11.4). Agent steps create
//! runs through [`RunLauncher`], which the server implements over the run
//! engine; this crate never imports `daimyo-engine`.
#![warn(missing_docs)]
#![allow(clippy::result_large_err)]
mod admission;
mod engine;
mod error;
mod events;
mod graph;
mod human;
mod launcher;
mod triggers;
mod view;

pub use admission::{AuthzSource, WorkflowAdmission};
pub use engine::{WorkflowDeps, WorkflowEngine, advance_until_idle, reconcile_terminal_runs};
pub use error::TriggerError;
pub use human::HumanTasks;
pub use launcher::{CreateRunRequest, RunLauncher, RunRef};
pub use triggers::TriggerConsumer;
pub use view::{HumanTaskQuery, HumanTaskView, Page, Resolution, StartWorkflow, WorkflowRunView};
