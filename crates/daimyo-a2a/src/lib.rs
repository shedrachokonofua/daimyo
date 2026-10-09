//! A2A 0.3.0 JSON-RPC types, client and in-process test agent.
//!
//! [`A2aClient`] speaks the JSON-RPC binding to an agent container (§13.1) and
//! maps its stream onto the agent contract (§13.4). [`testing::EchoAgent`] is
//! an in-process agent implementing that contract, used by tests and by the
//! launcher's fake backend.
#![warn(missing_docs)]

mod client;
mod error;
mod protocol;
mod sse;

pub mod testing;

pub use client::{A2aClient, A2aStream, StreamItem, Terminal};
pub use error::A2aError;
pub use protocol::{
    AgentCapabilities, AgentCard, AgentSkill, Artifact, FileContent, JsonRpcError, JsonRpcRequest,
    JsonRpcResponse, Message, MessageSendConfiguration, MessageSendParams, Part, Role,
    StreamResult, Task, TaskArtifactUpdateEvent, TaskIdParams, TaskQueryParams, TaskState,
    TaskStatus, TaskStatusUpdateEvent,
};
