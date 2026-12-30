//! The pure machine kernel (roadmap D1, #1).
//!
//! One kernel drives session, swarm and workflow machines: [`eval`] decides
//! transitions over a durable inbox without launching agent compute (#8),
//! [`validate`] checks definitions at admission (#9), [`caps`] narrows
//! capabilities monotonically (#7), [`edges`] holds the edge and budget rule
//! the workflow host shares, and [`testing`] runs machines headlessly.
//! Nothing here performs I/O: hosts persist snapshots, inbox items and the
//! journal, and apply the effects a [`eval::Decision`] lists.

pub mod caps;
pub mod edges;
pub mod eval;
pub mod refusal;
pub mod testing;
pub mod triggers;
pub mod validate;

pub use eval::{
    Arrival, Decision, Effect, HostContext, InboxItem, Settled, Settlement, Snapshot, TraceEntry,
    evaluate, settle, start,
};
pub use refusal::{Cause, Refusal};
pub use validate::{Environment, Issue, Severity, validate};
mod contracts;
mod groups;
