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
pub mod server;
mod sse;

pub mod testing;

pub use client::{A2aClient, A2aStream, StreamItem, Terminal, UNARY_TIMEOUT, agent_http_client};
pub use error::A2aError;
pub use protocol::{
    AgentCapabilities, AgentCard, AgentSkill, Artifact, CODE_INVALID_PARAMS, CODE_INVALID_REQUEST,
    CODE_METHOD_NOT_FOUND, CODE_PARSE_ERROR, CODE_RUNNER_DRAINING, CODE_TASK_NOT_CANCELABLE,
    CODE_TASK_NOT_FOUND, FileContent, JsonRpcError, JsonRpcRequest, JsonRpcResponse,
    KIND_ARTIFACT_UPDATE, KIND_MESSAGE, KIND_STATUS_UPDATE, KIND_TASK, METHOD_MESSAGE_STREAM,
    METHOD_TASKS_CANCEL, METHOD_TASKS_GET, METHOD_TASKS_RESUBSCRIBE, Message,
    MessageSendConfiguration, MessageSendParams, Part, Role, StreamResult, Task,
    TaskArtifactUpdateEvent, TaskIdParams, TaskQueryParams, TaskState, TaskStatus,
    TaskStatusUpdateEvent,
};
