//! The agent contract v1 (§13): the message Daimyo sends, the events agents
//! emit, and the environment and ports they run in.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, RunId};
use crate::run::TriggerInfo;

/// The message Daimyo sends once per run on `message/stream` (§13.2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunMessage {
    /// The operation to execute.
    pub operation: OperationName,
    /// The validated run input.
    pub input: Value,
    /// The run context.
    pub run: RunContext,
}

/// The per-run context the agent receives (§13.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunContext {
    /// The run's ID.
    pub id: RunId,
    /// Organization that owns the run.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent executing the run.
    pub agent: AgentName,
    /// Revision the run pins.
    pub revision: RevisionId,
    /// Config bundle version the run uses (`configVersion`).
    #[serde(rename = "configVersion")]
    pub config_version: u32,
    /// When the run must be finished by.
    pub deadline: DateTime<Utc>,
    /// How the run was started.
    pub trigger: TriggerInfo,
}

/// What kind of change a `file_change` event describes (§13.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileChangeKind {
    /// The file was created.
    Create,
    /// The file was modified.
    Modify,
    /// The file was deleted.
    Delete,
}

/// One progress event of the shared agent vocabulary (§13.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentEvent {
    /// Free-form assistant text.
    Text {
        /// The text.
        text: String,
    },
    /// Model reasoning trace.
    Reasoning {
        /// The reasoning text.
        text: String,
    },
    /// A tool call started.
    ToolCall {
        /// Client-chosen id, echoed by the matching `tool_result`.
        id: String,
        /// Tool name.
        name: String,
        /// Tool arguments.
        args: Value,
    },
    /// A tool call finished.
    ToolResult {
        /// Id of the matching `tool_call`.
        id: String,
        /// Whether the call succeeded.
        ok: bool,
        /// Short human-readable summary.
        summary: String,
    },
    /// A file in the workspace changed.
    FileChange {
        /// Path relative to `/workspace`.
        path: String,
        /// What happened to the file.
        kind: FileChangeKind,
    },
    /// An artifact was stored.
    Artifact {
        /// Artifact name.
        name: String,
        /// URI the artifact was stored at.
        uri: String,
    },
    /// A resumable checkpoint.
    Checkpoint {
        /// Checkpoint label.
        label: String,
        /// Free-form checkpoint state.
        state: Value,
    },
    /// The terminal event: a result or a blocked report (§13.4).
    Done {
        /// The schema-valid result, when the operation succeeded.
        result: Option<Value>,
        /// Why the agent could not finish, when it is blocked.
        blocked: Option<Blocked>,
    },
}

/// The agent reporting that it cannot finish (§13.4); maps to `needs_review`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blocked {
    /// Short machine-readable reason.
    pub reason: String,
    /// Free-form details for the human reviewing the run.
    pub details: Value,
}

/// Environment variables every agent container receives (§13.3).
///
/// No variable holds a secret.
pub mod env {
    /// The run ID.
    pub const RUN_ID: &str = "DAIMYO_RUN_ID";
    /// OpenAI-compatible model endpoint, `http://127.0.0.1:15001/v1`.
    pub const MODEL_BASE_URL: &str = "DAIMYO_MODEL_BASE_URL";
    /// Git endpoint, `http://127.0.0.1:15002`.
    pub const GIT_BASE_URL: &str = "DAIMYO_GIT_BASE_URL";
    /// Daimyo API endpoint, `http://127.0.0.1:15003`.
    pub const API_URL: &str = "DAIMYO_API_URL";
    /// `/workspace`.
    pub const WORKSPACE: &str = "DAIMYO_WORKSPACE";
    /// Path of the resolved config bundle, `/run/config/bundle.json`.
    pub const CONFIG: &str = "DAIMYO_CONFIG";
    /// W3C trace context of the run's root span.
    pub const TRACEPARENT: &str = "TRACEPARENT";

    /// Environment variable name for an `http` grant (`DAIMYO_HTTP_<GRANT>_URL`).
    pub fn http_grant_url(name: &str) -> String {
        format!("DAIMYO_HTTP_{}_URL", name.to_uppercase().replace('-', "_"))
    }
}

/// The ports the sidecar and the agent listen on (§9, §13.1).
pub mod ports {
    /// Sidecar model proxy port.
    pub const MODEL: u16 = 15001;
    /// Sidecar git proxy port.
    pub const GIT: u16 = 15002;
    /// Sidecar Daimyo API proxy port.
    pub const API: u16 = 15003;
    /// Sidecar http grant proxy port.
    pub const HTTP: u16 = 15004;
    /// Sidecar readiness port.
    pub const READINESS: u16 = 15000;
    /// Agent A2A and readiness port.
    pub const AGENT: u16 = 8080;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::RevisionId;
    use crate::run::TriggerKind;
    use serde_json::json;

    fn context() -> RunContext {
        RunContext {
            id: RunId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            revision: RevisionId::new("r-12").unwrap(),
            config_version: 7,
            deadline: "2026-10-06T21:15:00Z".parse().unwrap(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
        }
    }

    #[test]
    fn run_message_matches_the_spec_shape() {
        let message = RunMessage {
            operation: OperationName::new("shape").unwrap(),
            input: json!({"opportunity": "0550-renewal-command-center"}),
            run: context(),
        };
        let json = serde_json::to_value(&message).unwrap();
        assert_eq!(json["operation"], "shape");
        assert_eq!(json["input"]["opportunity"], "0550-renewal-command-center");
        assert_eq!(json["run"]["configVersion"], 7);
        assert_eq!(json["run"]["deadline"], "2026-10-06T21:15:00Z");
        assert_eq!(json["run"]["trigger"]["kind"], "api");
        assert_eq!(json["run"]["revision"], "r-12");
    }

    #[test]
    fn agent_events_use_the_spec_tag_and_fields() {
        let cases: Vec<(AgentEvent, &str)> = vec![
            (
                AgentEvent::Text {
                    text: "thinking".into(),
                },
                "text",
            ),
            (
                AgentEvent::Reasoning {
                    text: "because".into(),
                },
                "reasoning",
            ),
            (
                AgentEvent::ToolCall {
                    id: "t1".into(),
                    name: "read".into(),
                    args: json!({"path": "a"}),
                },
                "tool_call",
            ),
            (
                AgentEvent::ToolResult {
                    id: "t1".into(),
                    ok: true,
                    summary: "ok".into(),
                },
                "tool_result",
            ),
            (
                AgentEvent::FileChange {
                    path: "a.md".into(),
                    kind: FileChangeKind::Modify,
                },
                "file_change",
            ),
            (
                AgentEvent::Artifact {
                    name: "kit".into(),
                    uri: "s3://b/kit".into(),
                },
                "artifact",
            ),
            (
                AgentEvent::Checkpoint {
                    label: "l1".into(),
                    state: json!({"step": 1}),
                },
                "checkpoint",
            ),
            (
                AgentEvent::Done {
                    result: Some(json!({"echo": "hi"})),
                    blocked: None,
                },
                "done",
            ),
        ];
        for (event, tag) in cases {
            let json = serde_json::to_value(&event).unwrap();
            assert_eq!(json["type"], tag);
            let back: AgentEvent = serde_json::from_value(json).unwrap();
            assert_eq!(back, event);
        }
        let blocked = serde_json::to_value(AgentEvent::Done {
            result: None,
            blocked: Some(Blocked {
                reason: "needs-input".into(),
                details: json!({"field": "sha"}),
            }),
        })
        .unwrap();
        assert_eq!(blocked["type"], "done");
        assert_eq!(blocked["blocked"]["reason"], "needs-input");
        assert_eq!(
            serde_json::to_string(&FileChangeKind::Delete).unwrap(),
            "\"delete\""
        );
    }

    #[test]
    fn env_and_ports_match_the_spec() {
        assert_eq!(env::RUN_ID, "DAIMYO_RUN_ID");
        assert_eq!(env::MODEL_BASE_URL, "DAIMYO_MODEL_BASE_URL");
        assert_eq!(env::GIT_BASE_URL, "DAIMYO_GIT_BASE_URL");
        assert_eq!(env::API_URL, "DAIMYO_API_URL");
        assert_eq!(env::WORKSPACE, "DAIMYO_WORKSPACE");
        assert_eq!(env::CONFIG, "DAIMYO_CONFIG");
        assert_eq!(env::TRACEPARENT, "TRACEPARENT");
        assert_eq!(
            env::http_grant_url("gitlab-issues"),
            "DAIMYO_HTTP_GITLAB_ISSUES_URL"
        );
        assert_eq!(ports::MODEL, 15001);
        assert_eq!(ports::GIT, 15002);
        assert_eq!(ports::API, 15003);
        assert_eq!(ports::HTTP, 15004);
        assert_eq!(ports::AGENT, 8080);
    }
}
