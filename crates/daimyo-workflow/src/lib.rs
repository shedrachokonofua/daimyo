//! Workflow and approval engine: steps, durable timers and event waits.
//!
//! [`WorkflowEngine`] advances workflow runs inside PostgreSQL transactions
//! (§11.3). [`WorkflowAdmission`] starts, reads and cancels them.
//! [`Approvals`] lists and resolves approvals (§11.4). Agent steps create
//! tasks through [`TaskLauncher`], which the server implements over the task
//! engine; this crate never imports `daimyo-engine`.
#![warn(missing_docs)]
#![allow(clippy::result_large_err)]
mod admission;
mod approvals;
pub mod board_members;
pub mod call;
mod continuation;
mod engine;
mod error;
mod events;
mod explain;
mod grants;
mod graph;
mod launcher;
pub mod mcp_event_client;
pub mod native_events;
pub mod observation;
mod schedule;
mod script;
mod signals;
mod triggers;
mod view;
mod wait;

pub use admission::{
    AuthzSource, RunScript, StartTriggeredOutcome, TriggerKeyPolicy, WorkflowAdmission,
};
pub use approvals::{Approvals, ToolApprovalSweep, ToolCall, ToolCallOutcome};
pub use call::default_http_client as default_call_http_client;
pub use engine::{
    WorkflowDeps, WorkflowEngine, advance_one, advance_until_idle, fire_due_timers,
    reconcile_terminal_tasks,
};
pub use error::TriggerError;
pub use explain::{
    BlockedStep, Check as ExplainCheck, ExplainProbe, ExplainReport, Verdict as ExplainVerdict,
    WaiterExplanation,
};
pub use grants::{tell_grants, tell_next};
pub use launcher::{
    CreateTaskRequest, SessionTurnOutcome, SessionTurnRequest, StartSwarmStepRequest,
    SwarmStepMemberSpec, SwarmStepRef, SwarmStepSnapshot, SwarmStepStartOutcome,
    SwarmTriggerRequest, TaskLauncher, TaskRef, TaskSnapshot,
};
pub use observation::{ObservationDeps, ObservationMetrics, ObservationRunner};
pub use schedule::{
    Fire, ScheduleDeps, ScheduleMetrics, Skip, fire_due, run as run_schedules,
    run_with_backstop as run_schedules_with_backstop, schedule_input, schedule_principal,
};
pub use script::{
    DEFAULT_RETRYABLE_REASONS, ScriptAgentRetry, ScriptCall, ScriptCallOutcome, ScriptCallSite,
    poll_call, report_call,
};
pub use triggers::{TriggerConsumer, subject_matches};
pub use view::{
    ApprovalQuery, ApprovalView, MachineHostView, Page, Resolution, StartWorkflow, StepOutputView,
    StepTaskView, ToolApprovalView, WorkflowRunQuery, WorkflowRunView,
};
