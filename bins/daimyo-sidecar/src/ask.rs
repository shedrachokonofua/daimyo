//! The built-in `ask_user` tool (Needs you, §1).
//!
//! Re-exported from [`daimyo_workload::ask`] so the sidecar and `daimyo-molecule`
//! share one schema, validator, and per-turn state machine.

pub use daimyo_workload::ask::{AskState, REFUSED, REPLY, TOOL, call, tool, validate};
