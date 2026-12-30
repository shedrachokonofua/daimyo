//! A2A 0.3.0 JSON-RPC wire types.
//!
//! Field names are the protocol's camelCase and object kinds use the `kind`
//! discriminator exactly as the JSON-RPC binding specifies. Only the objects
//! the agent contract (§13.1) exchanges are modeled; push notifications and
//! the authenticated extended card are not part of that contract.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// `kind` of a [`Message`].
pub const KIND_MESSAGE: &str = "message";
/// `kind` of a [`Task`].
pub const KIND_TASK: &str = "task";
/// `kind` of a [`TaskStatusUpdateEvent`].
pub const KIND_STATUS_UPDATE: &str = "status-update";
/// `kind` of a [`TaskArtifactUpdateEvent`].
pub const KIND_ARTIFACT_UPDATE: &str = "artifact-update";
/// JSON-RPC method that opens a task and streams its events.
pub const METHOD_MESSAGE_STREAM: &str = "message/stream";
/// JSON-RPC method that returns the current task.
pub const METHOD_TASKS_GET: &str = "tasks/get";
/// JSON-RPC method that requests cancellation of a task.
pub const METHOD_TASKS_CANCEL: &str = "tasks/cancel";
/// JSON-RPC method that resumes a task's event stream.
pub const METHOD_TASKS_RESUBSCRIBE: &str = "tasks/resubscribe";

/// JSON-RPC code for a body that is not valid JSON.
pub const CODE_PARSE_ERROR: i64 = -32700;
/// JSON-RPC code for valid JSON that is not a JSON-RPC request object.
pub const CODE_INVALID_REQUEST: i64 = -32600;
/// JSON-RPC code for a method the server does not implement.
pub const CODE_METHOD_NOT_FOUND: i64 = -32601;
/// JSON-RPC code for parameters that fail validation.
pub const CODE_INVALID_PARAMS: i64 = -32602;
/// A2A code: the task id does not exist.
pub const CODE_TASK_NOT_FOUND: i64 = -32001;
/// A2A code: the task is not in a cancelable state.
pub const CODE_TASK_NOT_CANCELABLE: i64 = -32002;
/// A2A extension code: the runner is draining and refused a fresh turn.
pub const CODE_RUNNER_DRAINING: i64 = -32004;

/// Role of a [`Message`] sender.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// The client (Daimyo).
    User,
    /// The agent.
    Agent,
}

/// One piece of a [`Message`] or [`Artifact`], discriminated by `kind`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Part {
    /// Plain text.
    Text {
        /// The text.
        text: String,
        /// Part-specific metadata.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<BTreeMap<String, Value>>,
    },
    /// Structured JSON. A `null` `data` is a part with no data, not a malformed one.
    Data {
        /// The JSON object; `None` when the part's `data` is `null` or absent.
        #[serde(default)]
        data: Option<Map<String, Value>>,
        /// Part-specific metadata.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<BTreeMap<String, Value>>,
    },
    /// File content, either inline bytes or a URI.
    File {
        /// The file.
        file: FileContent,
        /// Part-specific metadata.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<BTreeMap<String, Value>>,
    },
}

impl Part {
    /// A data part carrying `data`, which must serialize as a JSON object.
    pub fn data(data: impl Serialize) -> Result<Self, serde_json::Error> {
        match serde_json::to_value(data)? {
            Value::Object(data) => Ok(Self::Data {
                data: Some(data),
                metadata: None,
            }),
            other => Err(serde::de::Error::custom(format!(
                "data part must be an object, got {other}"
            ))),
        }
    }

    /// The JSON object of a data part, when it carries one.
    pub fn data_value(&self) -> Option<&Map<String, Value>> {
        match self {
            Self::Data { data, .. } => data.as_ref(),
            _ => None,
        }
    }
}

/// The `file` object of a [`Part::File`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileContent {
    /// File name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// MIME type.
    #[serde(default, rename = "mimeType", skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    /// Base64-encoded bytes; mutually exclusive with [`Self::uri`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<String>,
    /// Location of the file; mutually exclusive with [`Self::bytes`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
}

/// A single turn between client and agent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    /// The type of this object. Always [`KIND_MESSAGE`].
    pub kind: String,
    /// Who sent the message.
    pub role: Role,
    /// The content.
    pub parts: Vec<Part>,
    /// Sender-generated identifier.
    pub message_id: String,
    /// Task this message belongs to, omitted on the first message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Context grouping related interactions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_id: Option<String>,
    /// Extension-specific metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<BTreeMap<String, Value>>,
    /// Extension URIs relevant to this message.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extensions: Vec<String>,
    /// Other task ids this message references.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reference_task_ids: Vec<String>,
}

impl Message {
    /// A user message whose single data part is `data`.
    pub fn user_data(
        message_id: impl Into<String>,
        data: impl Serialize,
    ) -> Result<Self, serde_json::Error> {
        Ok(Self {
            kind: KIND_MESSAGE.to_owned(),
            role: Role::User,
            parts: vec![Part::data(data)?],
            message_id: message_id.into(),
            task_id: None,
            context_id: None,
            metadata: None,
            extensions: Vec::new(),
            reference_task_ids: Vec::new(),
        })
    }
}

/// Lifecycle state of a [`Task`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TaskState {
    /// Accepted, not yet executing.
    Submitted,
    /// The agent is working on it.
    Working,
    /// Paused until the client sends more input.
    InputRequired,
    /// Finished successfully. Terminal.
    Completed,
    /// Canceled by the client. Terminal.
    Canceled,
    /// Failed while executing. Terminal.
    Failed,
    /// Refused by the agent. Terminal.
    Rejected,
    /// Needs out-of-band authentication.
    AuthRequired,
    /// Indeterminate.
    Unknown,
}

impl TaskState {
    /// Whether the state ends the task (`completed`, `canceled`, `failed`, `rejected`).
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Canceled | Self::Failed | Self::Rejected
        )
    }
}

/// The status of a task at one point in time.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskStatus {
    /// The lifecycle state.
    pub state: TaskState,
    /// A message explaining the state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<Message>,
    /// When this status was recorded, RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

/// A product of a task, as opposed to a conversational message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Artifact {
    /// Identifier unique within the task.
    pub artifact_id: String,
    /// Human-readable name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Human-readable description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The content.
    pub parts: Vec<Part>,
    /// Extension-specific metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<BTreeMap<String, Value>>,
    /// Extension URIs relevant to this artifact.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extensions: Vec<String>,
}

/// The stateful unit of work an agent runs for one request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Task {
    /// The type of this object. Always [`KIND_TASK`].
    pub kind: String,
    /// Server-generated task id.
    pub id: String,
    /// Server-generated context id.
    pub context_id: String,
    /// The current status.
    pub status: TaskStatus,
    /// Conversation history, oldest first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<Vec<Message>>,
    /// Artifacts the task produced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifacts: Option<Vec<Artifact>>,
    /// Extension-specific metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<BTreeMap<String, Value>>,
}

/// A change of a task's status, streamed while the task runs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskStatusUpdateEvent {
    /// The type of this object. Always [`KIND_STATUS_UPDATE`].
    pub kind: String,
    /// The task that changed.
    pub task_id: String,
    /// The task's context.
    pub context_id: String,
    /// The new status.
    pub status: TaskStatus,
    /// Whether this ends the stream for this interaction.
    #[serde(rename = "final")]
    pub is_final: bool,
    /// Extension-specific metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<BTreeMap<String, Value>>,
}

/// A new or updated artifact streamed while the task runs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskArtifactUpdateEvent {
    /// The type of this object. Always [`KIND_ARTIFACT_UPDATE`].
    pub kind: String,
    /// The task the artifact belongs to.
    pub task_id: String,
    /// The task's context.
    pub context_id: String,
    /// The artifact, or a chunk of it.
    pub artifact: Artifact,
    /// Whether to append this chunk to the artifact with the same id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub append: Option<bool>,
    /// Whether this is the artifact's last chunk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_chunk: Option<bool>,
    /// Extension-specific metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<BTreeMap<String, Value>>,
}

/// One `result` of a streaming method: a message, a task, or an update event.
///
/// Serialized as the payload itself. Each payload already carries the `kind`
/// discriminator, so the enum adds none of its own.
#[derive(Clone, Debug, PartialEq)]
pub enum StreamResult {
    /// A conversational message.
    Message(Message),
    /// The task, sent once when the stream opens.
    Task(Task),
    /// A status change.
    StatusUpdate(TaskStatusUpdateEvent),
    /// An artifact change.
    ArtifactUpdate(TaskArtifactUpdateEvent),
}

impl Serialize for StreamResult {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Message(message) => message.serialize(serializer),
            Self::Task(task) => task.serialize(serializer),
            Self::StatusUpdate(event) => event.serialize(serializer),
            Self::ArtifactUpdate(event) => event.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for StreamResult {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        let kind = value.get("kind").and_then(Value::as_str).unwrap_or("");
        match kind {
            KIND_MESSAGE => Ok(Self::Message(
                serde_json::from_value(value).map_err(serde::de::Error::custom)?,
            )),
            KIND_TASK => Ok(Self::Task(
                serde_json::from_value(value).map_err(serde::de::Error::custom)?,
            )),
            KIND_STATUS_UPDATE => Ok(Self::StatusUpdate(
                serde_json::from_value(value).map_err(serde::de::Error::custom)?,
            )),
            KIND_ARTIFACT_UPDATE => Ok(Self::ArtifactUpdate(
                serde_json::from_value(value).map_err(serde::de::Error::custom)?,
            )),
            other => Err(serde::de::Error::custom(format!(
                "unknown stream result kind {other:?}"
            ))),
        }
    }
}

/// Parameters of `message/send` and `message/stream`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MessageSendParams {
    /// The message to deliver.
    pub message: Message,
    /// Send options.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub configuration: Option<MessageSendConfiguration>,
    /// Extension-specific metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<BTreeMap<String, Value>>,
}

/// Options shared by `message/send` and `message/stream`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageSendConfiguration {
    /// Output MIME types the client accepts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_output_modes: Option<Vec<String>>,
    /// How much history to include in responses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_length: Option<u32>,
    /// Whether to block until the task completes (`message/send` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocking: Option<bool>,
}

/// Parameters of `tasks/get`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskQueryParams {
    /// The task id.
    pub id: String,
    /// How much history to include.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_length: Option<u32>,
}

/// Parameters of `tasks/cancel` and `tasks/resubscribe`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskIdParams {
    /// The task id.
    pub id: String,
    /// Extension-specific metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<BTreeMap<String, Value>>,
}

/// A JSON-RPC 2.0 request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcRequest<P> {
    /// Always `"2.0"`.
    pub jsonrpc: String,
    /// Client-chosen correlation id.
    pub id: Value,
    /// The method name.
    pub method: String,
    /// The method parameters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<P>,
}

impl<P> JsonRpcRequest<P> {
    /// A request with a string correlation id.
    pub fn new(id: impl Into<String>, method: impl Into<String>, params: P) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id: Value::String(id.into()),
            method: method.into(),
            params: Some(params),
        }
    }
}

/// A JSON-RPC 2.0 error object.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcError {
    /// The error code.
    pub code: i64,
    /// A short description.
    pub message: String,
    /// Structured extra detail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl JsonRpcError {
    /// An error without extra data.
    pub fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }
}

/// A JSON-RPC 2.0 response: exactly one of `result` or `error`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JsonRpcResponse<T> {
    /// Always `"2.0"`.
    pub jsonrpc: String,
    /// The request's correlation id, or `null` when the request could not be read.
    pub id: Value,
    /// The method's result.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<T>,
    /// The failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

impl<T> JsonRpcResponse<T> {
    /// A success response.
    pub fn success(id: Value, result: T) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id,
            result: Some(result),
            error: None,
        }
    }

    /// A failure response.
    pub fn failure(id: Value, error: JsonRpcError) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id,
            result: None,
            error: Some(error),
        }
    }
}

/// Optional protocol features an agent declares.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCapabilities {
    /// Whether the agent serves `message/stream` and `tasks/resubscribe`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streaming: Option<bool>,
    /// Whether the agent accepts push notification configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub push_notifications: Option<bool>,
    /// Whether `tasks/get` returns the history of state transitions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_transition_history: Option<bool>,
}

/// One operation an agent can perform, rendered as an A2A skill.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSkill {
    /// Skill id; the operation name in the agent contract.
    pub id: String,
    /// Human-readable name.
    pub name: String,
    /// What the skill does.
    pub description: String,
    /// Keywords describing the skill.
    pub tags: Vec<String>,
    /// Example prompts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub examples: Option<Vec<String>>,
    /// Input MIME types overriding the card defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_modes: Option<Vec<String>>,
    /// Output MIME types overriding the card defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_modes: Option<Vec<String>>,
}

/// The agent card served at `/.well-known/agent-card.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCard {
    /// A2A protocol version. `"0.3.0"` for this contract.
    pub protocol_version: String,
    /// Human-readable agent name.
    pub name: String,
    /// What the agent does.
    pub description: String,
    /// Preferred endpoint URL.
    pub url: String,
    /// Transport of `url`; omitted means `JSONRPC`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_transport: Option<String>,
    /// The agent's own version.
    pub version: String,
    /// Declared protocol features.
    pub capabilities: AgentCapabilities,
    /// Default input MIME types.
    pub default_input_modes: Vec<String>,
    /// Default output MIME types.
    pub default_output_modes: Vec<String>,
    /// The operations the agent serves.
    pub skills: Vec<AgentSkill>,
    /// Whether an authenticated extended card exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_authenticated_extended_card: Option<bool>,
    /// The authentication schemes the endpoint accepts, by name: OpenAPI
    /// security scheme objects (`{"type": "http", "scheme": "bearer"}`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security_schemes: Option<BTreeMap<String, Value>>,
    /// The security requirements: each entry names schemes from
    /// `security_schemes` with their scopes; any one entry suffices.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security: Option<Vec<BTreeMap<String, Vec<String>>>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_update_round_trips_with_kind_and_final() {
        let event = TaskStatusUpdateEvent {
            kind: KIND_STATUS_UPDATE.to_owned(),
            task_id: "t-1".to_owned(),
            context_id: "c-1".to_owned(),
            status: TaskStatus {
                state: TaskState::Completed,
                message: None,
                timestamp: None,
            },
            is_final: true,
            metadata: None,
        };
        let json = serde_json::to_value(&event).unwrap();
        assert_eq!(json["kind"], "status-update");
        assert_eq!(json["final"], true);
        assert_eq!(json["taskId"], "t-1");
        assert!(json.get("is_final").is_none());
        let back: TaskStatusUpdateEvent = serde_json::from_value(json).unwrap();
        assert!(back.is_final);
        assert_eq!(back.status.state, TaskState::Completed);
    }

    #[test]
    fn data_part_uses_kind_discriminator() {
        let part = Part::data(serde_json::json!({"operation": "say"})).unwrap();
        let json = serde_json::to_value(&part).unwrap();
        assert_eq!(json["kind"], "data");
        assert_eq!(json["data"]["operation"], "say");
    }

    #[test]
    fn a_null_data_part_is_a_part_without_data() {
        let part: Part =
            serde_json::from_value(serde_json::json!({"kind": "data", "data": null})).unwrap();
        assert_eq!(part.data_value(), None);
    }

    #[test]
    fn a_canceled_artifact_with_a_null_data_part_still_parses() {
        let frame = serde_json::json!({
            "jsonrpc": "2.0",
            "id": "1",
            "result": {
                "kind": "artifact-update",
                "taskId": "t-1",
                "contextId": "c-1",
                "artifact": {
                    "artifactId": "t-1-result",
                    "name": "result",
                    "parts": [{"kind": "data", "data": null}]
                },
                "append": false,
                "lastChunk": true
            }
        });
        let response: JsonRpcResponse<StreamResult> = serde_json::from_value(frame).unwrap();
        assert!(matches!(
            response.result,
            Some(StreamResult::ArtifactUpdate(_))
        ));
    }

    #[test]
    fn task_states_serialize_kebab_case() {
        assert_eq!(
            serde_json::to_value(TaskState::InputRequired).unwrap(),
            "input-required"
        );
        assert_eq!(
            serde_json::to_value(TaskState::AuthRequired).unwrap(),
            "auth-required"
        );
        assert!(TaskState::Completed.is_terminal());
        assert!(!TaskState::Working.is_terminal());
    }
}
