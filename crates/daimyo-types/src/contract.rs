//! The agent contract v1 (§13): the message Daimyo sends, the events agents
//! emit, and the environment and ports they run in.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId};
use crate::jobs::{SessionBackgroundContext, SessionHistoryProvenance};
use crate::task::TriggerInfo;

/// The message Daimyo sends once per task on `message/stream` (§13.2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskMessage {
    /// The operation to execute.
    pub operation: OperationName,
    /// The validated task input.
    pub input: Value,
    /// The task context.
    pub task: TaskContext,
}

/// The per-task context the agent receives (§13.2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskContext {
    /// The task's ID.
    pub id: TaskId,
    /// Organization that owns the task.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent executing the task.
    pub agent: AgentName,
    /// Revision the task pins.
    pub revision: RevisionId,
    /// Config bundle version the task uses (`configVersion`).
    #[serde(rename = "configVersion")]
    pub config_version: u32,
    /// When the task must be finished by.
    pub deadline: DateTime<Utc>,
    /// How the task was started.
    pub trigger: TriggerInfo,
    /// The session the turn belongs to, for turns of a session-enabled
    /// agent (§11a.4). One-shot tasks never see `session`: the key is absent
    /// rather than null.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionContext>,
    /// Resume information for a durable task or session turn whose instance
    /// was lost and relaunched (§8.7). Absent on a first launch: the key is
    /// absent rather than null.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<TaskResume>,
    /// Optional per-task model override admitted against the revision's model
    /// grants. Absent when the task uses its operation/agent default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Optional per-task reasoning effort override admitted against the
    /// revision's harness capabilities. Absent when inherited.
    #[serde(
        default,
        rename = "reasoningEffort",
        skip_serializing_if = "Option::is_none"
    )]
    pub reasoning_effort: Option<String>,
    /// Optional bounded, validated trace attribution attributes propagated onto
    /// the turn span and descendant model/tool spans. Absent when unattributed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attribution: BTreeMap<String, String>,
}

/// Maximum number of caller-supplied attribution entries extracted from metadata.
pub const MAX_ATTRIBUTION_ENTRIES: usize = 16;
/// Maximum UTF-8 byte length of an attribution key.
pub const MAX_ATTRIBUTION_KEY_BYTES: usize = 64;
/// Maximum UTF-8 byte length of an attribution value.
pub const MAX_ATTRIBUTION_VALUE_BYTES: usize = 128;

fn is_valid_attribution_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= MAX_ATTRIBUTION_KEY_BYTES
        && key.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-')
        })
}

fn is_reserved_attribution_key(key: &str) -> bool {
    matches!(
        key,
        "org" | "task" | "task_id" | "agent" | "workload" | "turn"
    ) || key.starts_with("daimyo.swarm.")
        || key.starts_with("gen_ai.")
}

/// Extracts bounded, scalar trace attribution attributes from a JSON metadata
/// object's optional `"attribution"` object.
///
/// Returns `(accepted, dropped_count)` so callers can warn on malformed or
/// reserved keys without failing task execution.
pub fn extract_attribution(metadata: &Value) -> (BTreeMap<String, String>, usize) {
    let mut out = BTreeMap::new();
    let mut dropped = 0;
    let Some(map) = metadata.get("attribution").and_then(Value::as_object) else {
        return (out, 0);
    };
    for (key, value) in map {
        if out.len() >= MAX_ATTRIBUTION_ENTRIES
            || !is_valid_attribution_key(key)
            || is_reserved_attribution_key(key)
        {
            dropped += 1;
            continue;
        }
        let scalar = match value {
            Value::String(s) => {
                let trimmed = s.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_owned())
            }
            Value::Bool(b) => Some(b.to_string()),
            Value::Number(n) => n.as_f64().filter(|f| f.is_finite()).map(|_| n.to_string()),
            _ => None,
        };
        match scalar {
            Some(v) if v.len() <= MAX_ATTRIBUTION_VALUE_BYTES => {
                out.insert(key.clone(), v);
            }
            _ => dropped += 1,
        }
    }
    (out, dropped)
}

/// The `session` object of a session turn's `TaskContext` (§11a.4).
///
/// It carries the turn number, whether the turn resumes a `cold` session,
/// the agent's last `checkpoint` event, and the transcript `history` (the
/// latter only when `resumed` is true, capped at 256 KiB).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionContext {
    /// The session the turn belongs to.
    pub id: SessionId,
    /// This turn's number, assigned from the session's `next_turn`.
    pub turn: u32,
    /// Whether this turn resumes a `cold` session (§11a.2).
    pub resumed: bool,
    /// The agent's last `checkpoint` event state, when it emitted one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<SessionCheckpoint>,
    /// The transcript, sent only when `resumed` is true (§11a.4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<Vec<SessionHistoryEntry>>,
    /// Completions and the runtime generation for an enabled session (§11a.9).
    /// Absent when background jobs are off: the key is absent rather than null.
    #[serde(
        default,
        rename = "backgroundJobs",
        skip_serializing_if = "Option::is_none"
    )]
    pub background_jobs: Option<SessionBackgroundContext>,
}

/// The agent's last `checkpoint` event state (§11a.4): the `label` it
/// reported with its free-form `state`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionCheckpoint {
    /// Checkpoint label.
    pub label: String,
    /// Free-form checkpoint state.
    pub state: Value,
}

/// Who spoke in one transcript entry (§11a.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionRole {
    /// The user's message for that turn.
    User,
    /// The agent's result for that turn.
    Agent,
}

/// One entry of the transcript sent on resume (§11a.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionHistoryEntry {
    /// The turn this entry belongs to.
    pub turn: u32,
    /// Which side this entry records.
    pub role: SessionRole,
    /// The turn's input, on user entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    /// The turn's result, on agent entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// Why this entry exists when it was not a human turn (§11a.9).
    /// Absent on a human turn: the key is absent rather than null.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<SessionHistoryProvenance>,
}

/// The `resume` object of a relaunched durable task's `TaskContext` (§8.7).
///
/// It names the journal the pod restores from, the last committed event
/// sequence, and every tool call the crash left open. Event sequence numbers
/// continue without gaps or repeats: the resumed agent's first event is
/// `last_event + 1`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskResume {
    /// The sequence of the last event the journal committed.
    pub last_event: u64,
    /// Every tool call left open when the instance was lost: a `tool_call`
    /// with no matching `tool_result` in the journal (§8.7). Empty when
    /// nothing was in flight. A single object, as written before the list,
    /// is read as a one-element list.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "one_or_many"
    )]
    pub interrupted: Vec<InterruptedToolCall>,
    /// The journal's location in the org bucket, e.g.
    /// `tasks/<project>/<agent>/<yyyy>/<mm>/<task_id>/journal/`.
    pub journal: String,
}

/// Reads a list of interrupted calls, or one call written before the list
/// existed (§8.7); `null` reads as an empty list.
pub(crate) fn one_or_many<'de, D>(deserializer: D) -> Result<Vec<InterruptedToolCall>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OneOrMany {
        Many(Vec<InterruptedToolCall>),
        One(InterruptedToolCall),
    }
    Ok(match Option::<OneOrMany>::deserialize(deserializer)? {
        None => Vec::new(),
        Some(OneOrMany::Many(calls)) => calls,
        Some(OneOrMany::One(call)) => vec![call],
    })
}

/// A tool call the crash interrupted, as the resumed agent receives it (§8.7).
///
/// The call is re-run only when it is known to be safe; otherwise the agent
/// receives a `tool_interrupted` result naming the call and any output
/// already journaled, and decides itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InterruptedToolCall {
    /// The call's id, as its `tool_call` event carried it.
    pub id: String,
    /// Tool name.
    pub name: String,
    /// Tool arguments.
    pub args: Value,
    /// The MCP grant the call targeted, when it was an MCP tool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server: Option<String>,
    /// Any output already journaled for the call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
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

/// The content carried by an incremental, live-only text event.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeltaKind {
    /// Assistant text.
    Text,
    /// Model reasoning.
    Reasoning,
    /// Incremental tool arguments.
    ToolArgs,
    /// Incremental tool output.
    ToolOutput,
}

/// One progress event of the shared agent vocabulary (§13.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentEvent {
    /// Free-form assistant text.
    Text {
        /// The text.
        text: String,
        /// Message identity shared with its live deltas.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        msg: Option<String>,
        /// Content block identity shared with its live deltas.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        block: Option<u32>,
    },
    /// Model reasoning trace.
    Reasoning {
        /// The reasoning text.
        text: String,
        /// Message identity shared with its live deltas.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        msg: Option<String>,
        /// Content block identity shared with its live deltas.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        block: Option<u32>,
    },
    /// Incremental content for live delivery only, never durable progress.
    TextDelta {
        /// Message identity, chosen by the agent.
        msg: String,
        /// Content block within the message.
        block: u32,
        /// Content kind.
        kind: DeltaKind,
        /// Unicode scalar offset in the content block.
        offset: u64,
        /// The incremental content.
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
        /// The MCP grant the call targets, when it is an MCP tool; the
        /// replay guard of a resumed pod matches on it (§8.7).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        server: Option<String>,
        /// Model response/message identity that requested this call, matching
        /// `msg` on `text` / `reasoning` events from the same completion.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        msg: Option<String>,
    },
    /// A tool call finished.
    ToolResult {
        /// Id of the matching `tool_call`.
        id: String,
        /// Whether the call succeeded.
        ok: bool,
        /// Short human-readable summary.
        summary: String,
        /// Full MCP text/image content blocks, bounded by the harness.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<Value>,
        /// Whether content was dropped or cut to fit the result limit.
        #[serde(
            default,
            rename = "resultTruncated",
            skip_serializing_if = "std::ops::Not::not"
        )]
        result_truncated: bool,
    },
    /// A file in the workspace changed.
    FileChange {
        /// Path relative to `/workspace`.
        path: String,
        /// What happened to the file.
        kind: FileChangeKind,
    },
    /// An artifact was stored or emitted inline (e.g. `capabilities_snapshot`).
    Artifact {
        /// Artifact name.
        name: String,
        /// URI the artifact was stored at (empty when inline-only without object storage).
        #[serde(default)]
        uri: String,
        /// Optional inline JSON payload for structured A2A data artifacts.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        data: Option<Value>,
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
    /// Free-form details for the human reviewing the task.
    pub details: Value,
}

/// Environment variables every agent container receives (§13.3).
///
/// No variable holds a secret.
pub mod env {
    /// The task ID.
    pub const TASK_ID: &str = "DAIMYO_TASK_ID";
    /// The session ID, on session pods only: the harness pre-spawns that
    /// session's CLI process at pod start (`:warm`), so the first turn
    /// reuses it instead of paying the CLI's cold start (§11a.2).
    pub const SESSION_ID: &str = "DAIMYO_SESSION_ID";
    /// Runtime generation fencing this launch's background jobs (§11a.9).
    /// Non-secret. Absent when the session has background jobs disabled.
    pub const JOB_GENERATION: &str = "DAIMYO_JOB_GENERATION";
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
    /// Credential-free Kubernetes client configuration, only with a Kubernetes grant.
    pub const KUBECONFIG: &str = "KUBECONFIG";
    /// `1` when the pod journals its progress (§8.7); absent otherwise.
    pub const JOURNAL: &str = "DAIMYO_JOURNAL";
    /// W3C trace context of the task's root span, on the agent and the sidecar.
    pub const TRACEPARENT: &str = "TRACEPARENT";
    /// OTLP/HTTP traces endpoint the sidecar exports its proxy spans to,
    /// set on the sidecar container only when the server exports (§15.4).
    pub const OTLP_TRACES_ENDPOINT: &str = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT";
    /// The conformance kit's model canary, on the `daimyo-sidecar conformance`
    /// container only (§13.7): the credential its proxy injects upstream.
    pub const CONFORMANCE_MODEL_TOKEN: &str = "DAIMYO_FAKE_MODEL_TOKEN";
    /// The conformance kit's Daimyo API canary, on the `daimyo-sidecar
    /// conformance` container only (§13.7).
    pub const CONFORMANCE_API_TOKEN: &str = "DAIMYO_FAKE_API_TOKEN";
    /// The conformance kit's canned results for the agent's child calls, a JSON
    /// object keyed `<agent>.<operation>`, on the `daimyo-sidecar conformance`
    /// container only (§13.7). Absent when the kit has none.
    pub const CONFORMANCE_CALL_RESULTS: &str = "DAIMYO_FAKE_CALL_RESULTS";

    /// Environment variable name for an `http` grant (`DAIMYO_HTTP_<GRANT>_URL`).
    pub fn http_grant_url(name: &str) -> String {
        format!("DAIMYO_HTTP_{}_URL", name.to_uppercase().replace('-', "_"))
    }

    /// One `DAIMYO_HTTP_<GRANT>_URL` variable per `http` grant (§9.1, §13.3),
    /// valued with the sidecar's local reverse proxy for the grant,
    /// `http://127.0.0.1:15004/<grant>`. An `internal` grant gets none: the
    /// http port does not serve it (§9.6).
    pub fn http_grant_vars(grants: &[crate::grants::IssuedGrant]) -> Vec<(String, String)> {
        grants
            .iter()
            .filter_map(|grant| match grant {
                crate::grants::IssuedGrant::Http {
                    name,
                    internal: false,
                    ..
                } => Some((
                    http_grant_url(name),
                    format!("http://127.0.0.1:{}/{name}", crate::contract::ports::HTTP),
                )),
                _ => None,
            })
            .collect()
    }

    /// `DAIMYO_MCP_SERVERS`: JSON list of the task's local MCP endpoints (§13.3).
    pub const MCP_SERVERS: &str = "DAIMYO_MCP_SERVERS";

    /// `DAIMYO_MEMORY`: the JSON list of mounted memory stores (§11c.3), each
    /// `{"store", "path", "access", "scope", "description?"}`. Absent when the
    /// agent attaches none.
    pub const MEMORY: &str = "DAIMYO_MEMORY";

    /// `DAIMYO_MOUNTS`: the JSON list of mounted claims (§11c.4), each
    /// `{"name", "path", "readOnly"}`. Absent when the agent declares none.
    /// The sidecar container gets the same value, which is how it knows the
    /// mounts a `$file` or `$out` path may name (§9.6).
    pub const MOUNTS: &str = "DAIMYO_MOUNTS";

    /// The `DAIMYO_MCP_SERVERS` value for the task's `mcp` grants (§13.3):
    /// `[{"name": "<grant>", "url": "http://127.0.0.1:15006/<grant>/mcp"}]`,
    /// one entry per grant in spec order. Empty yields `None` so the
    /// variable is absent when a task has no `mcp` grants.
    pub fn mcp_servers_json<S: AsRef<str>>(names: &[S]) -> Option<String> {
        if names.is_empty() {
            return None;
        }
        let servers: Vec<_> = names
            .iter()
            .map(|name| {
                serde_json::json!({
                    "name": name.as_ref(),
                    "url": format!("http://127.0.0.1:{}/{}/mcp", crate::contract::ports::MCP, name.as_ref()),
                })
            })
            .collect();
        Some(serde_json::to_string(&servers).expect("the JSON list is serializable"))
    }

    /// `AWS_ENDPOINT_URL` for an `s3` grant: the sidecar endpoint (section 9.1).
    pub const AWS_ENDPOINT_URL: &str = "AWS_ENDPOINT_URL";
    /// `AWS_REGION` for an `s3` grant.
    pub const AWS_REGION: &str = "AWS_REGION";
    /// `AWS_ACCESS_KEY_ID` for an `s3` grant. A dummy: the sidecar never
    /// forwards it and re-signs with the server-held credential (section 9.1).
    pub const AWS_ACCESS_KEY_ID: &str = "AWS_ACCESS_KEY_ID";
    /// `AWS_SECRET_ACCESS_KEY` for an `s3` grant. A dummy, like the key id.
    pub const AWS_SECRET_ACCESS_KEY: &str = "AWS_SECRET_ACCESS_KEY";
    /// The dummy credentials an `s3` grant puts in the agent environment.
    ///
    /// They authenticate the agent to its own sidecar only. The sidecar
    /// strips them and re-signs upstream, so they grant nothing elsewhere.
    pub const S3_DUMMY_KEY: &str = "daimyo";
    /// The dummy secret paired with [`S3_DUMMY_KEY`].
    pub const S3_DUMMY_SECRET: &str = "daimyo";
}

/// Name of the sidecar's built-in memory MCP server (§11c.3).
///
/// The sidecar answers `POST /<name>/mcp` on its `mcp` port for this server
/// before every grant route (`bins/daimyo-sidecar/src/proxy.rs`), so an `mcp`
/// grant may not take the name: the compiler refuses it with
/// `GrantNameReserved`, because the grant's tools would never be reachable.
pub const BUILTIN_MCP_SERVER: &str = "daimyo";

/// Names whose MCP routes are owned by the sidecar, never upstream grants.
pub const BUILTIN_MCP_SERVER_NAMES: &[&str] = &[BUILTIN_MCP_SERVER, "agents"];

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
    /// Sidecar mcp grant proxy port.
    pub const MCP: u16 = 15006;
    /// Sidecar s3 grant proxy port (section 9.1).
    pub const S3: u16 = 15007;
    /// Sidecar Kubernetes API proxy port (§9.1).
    pub const KUBERNETES: u16 = 15009;
    /// Sidecar tool-decision port (§9.4): the endpoint the harness runner's
    /// permission hooks ask about built-in tool calls.
    pub const DECISION: u16 = 15008;
    /// Sidecar readiness port.
    pub const READINESS: u16 = 15000;
    /// Agent A2A and readiness port.
    pub const AGENT: u16 = 8080;
    /// Every loopback port the platform owns in a task pod: the sidecar's
    /// 15000-15009 (15005 is held unassigned) and the agent's 8080. A tunnel
    /// grant never relays to them (§9.5).
    pub const RESERVED: [u16; 11] = [
        READINESS, MODEL, GIT, API, HTTP, 15005, MCP, S3, DECISION, KUBERNETES, AGENT,
    ];

    /// Whether `port` is one of [`RESERVED`].
    pub const fn is_reserved(port: u16) -> bool {
        let mut i = 0;
        while i < RESERVED.len() {
            if RESERVED[i] == port {
                return true;
            }
            i += 1;
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::RevisionId;
    use crate::task::TriggerKind;
    use serde_json::json;
    #[test]
    fn kubernetes_proxy_has_a_distinct_reserved_port() {
        assert_eq!(ports::KUBERNETES, 15009);
        assert_ne!(ports::KUBERNETES, ports::DECISION);
        assert!(ports::is_reserved(ports::KUBERNETES));
    }

    fn context() -> TaskContext {
        TaskContext {
            id: TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            revision: RevisionId::new("r-12").unwrap(),
            config_version: 7,
            deadline: "2026-10-06T21:15:00Z".parse().unwrap(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            session: None,
            resume: None,
            model: None,
            reasoning_effort: None,
            attribution: BTreeMap::new(),
        }
    }

    #[test]
    fn task_message_matches_the_spec_shape() {
        let message = TaskMessage {
            operation: OperationName::new("shape").unwrap(),
            input: json!({"opportunity": "0550-renewal-command-center"}),
            task: context(),
        };
        let json = serde_json::to_value(&message).unwrap();
        assert_eq!(json["operation"], "shape");
        assert_eq!(json["input"]["opportunity"], "0550-renewal-command-center");
        assert_eq!(json["task"]["configVersion"], 7);
        assert_eq!(json["task"]["deadline"], "2026-10-06T21:15:00Z");
        assert_eq!(json["task"]["trigger"]["kind"], "api");
        assert_eq!(json["task"]["revision"], "r-12");
    }

    #[test]
    fn live_deltas_round_trip_all_content_kinds() {
        for (kind, wire) in [
            (DeltaKind::Text, "text"),
            (DeltaKind::Reasoning, "reasoning"),
            (DeltaKind::ToolArgs, "tool_args"),
            (DeltaKind::ToolOutput, "tool_output"),
        ] {
            let event = AgentEvent::TextDelta {
                msg: "m1".into(),
                block: 2,
                kind,
                offset: u64::MAX,
                text: "chunk".into(),
            };
            let value = serde_json::to_value(&event).unwrap();
            assert_eq!(
                value,
                json!({
                    "type": "text_delta", "msg": "m1", "block": 2,
                    "kind": wire, "offset": u64::MAX, "text": "chunk"
                })
            );
            assert_eq!(serde_json::from_value::<AgentEvent>(value).unwrap(), event);
        }
    }

    #[test]
    fn final_text_identity_is_optional_and_preserved() {
        for tag in ["text", "reasoning"] {
            let legacy = json!({"type": tag, "text": "complete"});
            let event: AgentEvent = serde_json::from_value(legacy.clone()).unwrap();
            assert_eq!(serde_json::to_value(event).unwrap(), legacy);
            let identified = json!({"type": tag, "text": "complete", "msg": "m1", "block": 0});
            let event: AgentEvent = serde_json::from_value(identified.clone()).unwrap();
            assert_eq!(serde_json::to_value(event).unwrap(), identified);
        }
        let legacy_call =
            json!({"type": "tool_call", "id": "t1", "name": "read", "args": {"path": "a"}});
        let event: AgentEvent = serde_json::from_value(legacy_call.clone()).unwrap();
        assert_eq!(serde_json::to_value(event).unwrap(), legacy_call);
        let identified_call = json!({"type": "tool_call", "id": "t1", "name": "read", "args": {"path": "a"}, "msg": "resp_123"});
        let event: AgentEvent = serde_json::from_value(identified_call.clone()).unwrap();
        assert_eq!(serde_json::to_value(event).unwrap(), identified_call);
    }

    #[test]
    fn agent_events_use_the_spec_tag_and_fields() {
        let old = json!({"type": "tool_result", "id": "t1", "ok": true, "summary": "ok"});
        let old_event: AgentEvent = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(serde_json::to_value(old_event).unwrap(), old);
        let full = json!({
            "type": "tool_result", "id": "t1", "ok": true, "summary": "ok",
            "result": [{"type": "text", "text": "complete"}, {"type": "image", "data": "aGVsbG8=", "mimeType": "image/png"}],
            "resultTruncated": true
        });
        let full_event: AgentEvent = serde_json::from_value(full.clone()).unwrap();
        assert_eq!(serde_json::to_value(full_event).unwrap(), full);
        let cases: Vec<(AgentEvent, &str)> = vec![
            (
                AgentEvent::Text {
                    text: "thinking".into(),
                    msg: None,
                    block: None,
                },
                "text",
            ),
            (
                AgentEvent::Reasoning {
                    text: "because".into(),
                    msg: None,
                    block: None,
                },
                "reasoning",
            ),
            (
                AgentEvent::ToolCall {
                    id: "t1".into(),
                    name: "read".into(),
                    args: json!({"path": "a"}),
                    server: None,
                    msg: None,
                },
                "tool_call",
            ),
            (
                AgentEvent::ToolResult {
                    id: "t1".into(),
                    ok: true,
                    summary: "ok".into(),
                    result: None,
                    result_truncated: false,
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
                    data: None,
                },
                "artifact",
            ),
            (
                AgentEvent::Artifact {
                    name: "capabilities_snapshot".into(),
                    uri: "/v1/tasks/t1/artifacts/capabilities_snapshot.json".into(),
                    data: Some(json!({"agent": "investigator", "mcpServers": []})),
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

    fn session_context() -> SessionContext {
        SessionContext {
            id: SessionId::new("01JA0EXK2CHVARG90P8QW3S7D5").unwrap(),
            turn: 7,
            resumed: true,
            checkpoint: Some(SessionCheckpoint {
                label: "plan-drafted".into(),
                state: json!({}),
            }),
            history: Some(vec![
                SessionHistoryEntry {
                    turn: 6,
                    role: SessionRole::User,
                    input: Some(json!({})),
                    result: None,
                    provenance: None,
                },
                SessionHistoryEntry {
                    turn: 6,
                    role: SessionRole::Agent,
                    input: None,
                    result: Some(json!({})),
                    provenance: None,
                },
            ]),
            background_jobs: None,
        }
    }

    #[test]
    fn session_context_matches_11a4_exactly() {
        let json = serde_json::to_value(session_context()).unwrap();
        assert_eq!(
            json,
            json!({
                "id": "01JA0EXK2CHVARG90P8QW3S7D5",
                "turn": 7,
                "resumed": true,
                "checkpoint": {"label": "plan-drafted", "state": {}},
                "history": [
                    {"turn": 6, "role": "user", "input": {}},
                    {"turn": 6, "role": "agent", "result": {}},
                ],
            })
        );
        let back: SessionContext = serde_json::from_value(json).unwrap();
        assert_eq!(back, session_context());
    }

    #[test]
    fn session_context_is_absent_for_one_shot_tasks() {
        let json = serde_json::to_value(context()).unwrap();
        assert!(
            json.get("session").is_none(),
            "one-shot tasks carry no session key"
        );
        let message = TaskMessage {
            operation: OperationName::new("shape").unwrap(),
            input: json!({}),
            task: TaskContext {
                session: Some(session_context()),
                ..context()
            },
        };
        let json = serde_json::to_value(&message).unwrap();
        assert_eq!(json["task"]["session"]["turn"], 7);
        assert_eq!(json["task"]["session"]["resumed"], true);
        assert_eq!(json["task"]["session"]["history"][0]["role"], "user");
        let back: TaskMessage = serde_json::from_value(json).unwrap();
        assert_eq!(back.task.session, Some(session_context()));
    }

    #[test]
    fn env_and_ports_match_the_spec() {
        assert_eq!(env::TASK_ID, "DAIMYO_TASK_ID");
        assert_eq!(env::SESSION_ID, "DAIMYO_SESSION_ID");
        assert_eq!(env::MODEL_BASE_URL, "DAIMYO_MODEL_BASE_URL");
        assert_eq!(env::GIT_BASE_URL, "DAIMYO_GIT_BASE_URL");
        assert_eq!(env::API_URL, "DAIMYO_API_URL");
        assert_eq!(env::WORKSPACE, "DAIMYO_WORKSPACE");
        assert_eq!(env::CONFIG, "DAIMYO_CONFIG");
        assert_eq!(env::TRACEPARENT, "TRACEPARENT");
        assert_eq!(
            env::OTLP_TRACES_ENDPOINT,
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
        );
        assert_eq!(
            env::http_grant_url("gitlab-issues"),
            "DAIMYO_HTTP_GITLAB_ISSUES_URL"
        );
        let grants = [
            crate::grants::IssuedGrant::Http {
                name: "gitlab-issues".into(),
                upstream: url::Url::parse("https://gitlab.home.shdr.ch/api/v4").unwrap(),
                path_prefixes: vec!["/projects".into()],
                credential: Some(crate::grants::GrantCredential {
                    header: "PRIVATE-TOKEN".into(),
                    token: crate::grants::SecretString::new("glpat-issues"),
                }),
                internal: false,
            },
            crate::grants::IssuedGrant::Http {
                name: "pagerduty".into(),
                upstream: url::Url::parse("https://api.pagerduty.com").unwrap(),
                path_prefixes: vec!["/incidents".into()],
                credential: Some(crate::grants::GrantCredential {
                    header: "Authorization".into(),
                    token: crate::grants::SecretString::new("pd"),
                }),
                internal: false,
            },
            // An internal grant only carries file rules (§9.6): no variable.
            crate::grants::IssuedGrant::Http {
                name: "nextcloud_files".into(),
                upstream: url::Url::parse("http://nextcloud.example").unwrap(),
                path_prefixes: vec!["/remote.php/dav/".into()],
                credential: None,
                internal: true,
            },
        ];
        assert_eq!(
            env::http_grant_vars(&grants),
            vec![
                (
                    "DAIMYO_HTTP_GITLAB_ISSUES_URL".to_owned(),
                    "http://127.0.0.1:15004/gitlab-issues".to_owned()
                ),
                (
                    "DAIMYO_HTTP_PAGERDUTY_URL".to_owned(),
                    "http://127.0.0.1:15004/pagerduty".to_owned()
                ),
            ]
        );
        assert_eq!(env::MCP_SERVERS, "DAIMYO_MCP_SERVERS");
        assert_eq!(env::MOUNTS, "DAIMYO_MOUNTS");
        assert_eq!(ports::MODEL, 15001);
        assert_eq!(ports::GIT, 15002);
        assert_eq!(ports::API, 15003);
        assert_eq!(ports::HTTP, 15004);
        assert_eq!(ports::MCP, 15006);
        assert_eq!(ports::AGENT, 8080);
    }

    #[test]
    fn mcp_servers_json_matches_the_spec_shape() {
        assert_eq!(env::mcp_servers_json(&[] as &[&str]), None);
        let json = env::mcp_servers_json(&["web", "second-one"]).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!([
                {
                    "name": "web",
                    "url": "http://127.0.0.1:15006/web/mcp"
                },
                {
                    "name": "second-one",
                    "url": "http://127.0.0.1:15006/second-one/mcp"
                }
            ])
        );
    }

    #[test]
    fn a_resume_names_every_open_call_and_reads_one_from_before_the_list() {
        let call = json!({"id": "t1", "name": "shell", "args": {"command": "true"}});
        let listed: TaskResume = serde_json::from_value(json!({
            "lastEvent": 4,
            "journal": "j/",
            "interrupted": [call.clone(), {"id": "t2", "name": "deploy", "args": {}}],
        }))
        .unwrap();
        let names: Vec<&str> = listed.interrupted.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["shell", "deploy"]);

        // A single object, as written before the list, is one call.
        let single: TaskResume = serde_json::from_value(json!({
            "lastEvent": 4,
            "journal": "j/",
            "interrupted": call,
        }))
        .unwrap();
        assert_eq!(single.interrupted.len(), 1);
        assert_eq!(single.interrupted[0].id, "t1");

        // Nothing in flight: absent on the wire, empty in memory.
        let none: TaskResume =
            serde_json::from_value(json!({"lastEvent": 4, "journal": "j/"})).unwrap();
        assert!(none.interrupted.is_empty());
        assert!(
            serde_json::to_value(&none)
                .unwrap()
                .get("interrupted")
                .is_none()
        );
        // Written as a list.
        assert_eq!(
            serde_json::to_value(&single).unwrap()["interrupted"][0]["id"],
            "t1"
        );
    }

    #[test]
    fn a_journal_sink_arms_a_list_and_reads_one_call_from_before_the_list() {
        let mut sink = json!({
            "endpoint": "http://127.0.0.1:9000/",
            "region": "us-east-1",
            "bucket": "b",
            "prefix": "tasks/p/a/2026/10/01J/journal/",
            "accessKeyId": "k",
            "secretAccessKey": "s",
            "intervalSecs": 5,
            "startSequence": 5,
        });
        let fresh: crate::grants::JournalSink = serde_json::from_value(sink.clone()).unwrap();
        assert!(fresh.resume_guard.is_empty());

        sink["resumeGuard"] = json!({"id": "t1", "name": "shell", "args": {}});
        let legacy: crate::grants::JournalSink = serde_json::from_value(sink.clone()).unwrap();
        assert_eq!(legacy.resume_guard.len(), 1);

        sink["resumeGuard"] = json!([
            {"id": "t1", "name": "shell", "args": {}},
            {"id": "t2", "name": "deploy", "args": {}},
        ]);
        let listed: crate::grants::JournalSink = serde_json::from_value(sink).unwrap();
        assert_eq!(listed.resume_guard.len(), 2);
    }

    #[test]
    fn extract_attribution_filters_reserved_and_malformed_entries() {
        let mut obj = serde_json::Map::new();
        obj.insert("cicada.intent_id".to_owned(), json!(42));
        obj.insert("cicada.epoch".to_owned(), json!(" 3 "));
        obj.insert("cicada.routine".to_owned(), json!(false));
        obj.insert("cicada.dispatch_kind".to_owned(), json!("intent"));
        // Reserved keys (must be dropped).
        obj.insert("org".to_owned(), json!("spoofed"));
        obj.insert("task_id".to_owned(), json!("spoofed"));
        obj.insert("task".to_owned(), json!("spoofed"));
        obj.insert("agent".to_owned(), json!("spoofed"));
        obj.insert("workload".to_owned(), json!("spoofed"));
        obj.insert("turn".to_owned(), json!(99));
        obj.insert("daimyo.swarm.role".to_owned(), json!("spoofed"));
        obj.insert("gen_ai.request.model".to_owned(), json!("spoofed"));
        // Malformed keys/values (must be dropped).
        obj.insert("BadKey".to_owned(), json!("x"));
        obj.insert("empty".to_owned(), json!("   "));
        obj.insert("nested".to_owned(), json!({"a": 1}));
        obj.insert(
            "too_long".to_owned(),
            json!("x".repeat(MAX_ATTRIBUTION_VALUE_BYTES + 1)),
        );

        let (attrs, dropped) = extract_attribution(&json!({"attribution": obj}));
        assert_eq!(attrs.len(), 4);
        assert_eq!(attrs["cicada.intent_id"], "42");
        assert_eq!(attrs["cicada.epoch"], "3");
        assert_eq!(attrs["cicada.routine"], "false");
        assert_eq!(attrs["cicada.dispatch_kind"], "intent");
        assert_eq!(dropped, 12);

        // Missing or non-object attribution yields empty without drops.
        assert_eq!(extract_attribution(&json!({})), (BTreeMap::new(), 0));
        assert_eq!(
            extract_attribution(&json!({"attribution": "nope"})),
            (BTreeMap::new(), 0)
        );

        // Cap at MAX_ATTRIBUTION_ENTRIES.
        let mut many = serde_json::Map::new();
        for i in 0..(MAX_ATTRIBUTION_ENTRIES + 3) {
            many.insert(format!("k.{i}"), json!(i));
        }
        let (capped, dropped) = extract_attribution(&json!({"attribution": many}));
        assert_eq!(capped.len(), MAX_ATTRIBUTION_ENTRIES);
        assert_eq!(dropped, 3);

        // Wire format omits empty attribution and round-trips when populated.
        let plain = serde_json::to_value(context()).unwrap();
        assert!(plain.get("attribution").is_none());
        let mut with_attr = context();
        with_attr.attribution = attrs.clone();
        let roundtrip: TaskContext =
            serde_json::from_value(serde_json::to_value(&with_attr).unwrap()).unwrap();
        assert_eq!(roundtrip.attribution, attrs);
    }

    #[test]
    fn role_of_alias_matches_alias_in_role() {
        for (alias, expected) in [
            ("builder-1", "builder"),
            ("reviewer-12", "reviewer"),
            ("lead", "lead"),
            ("code-reviewer-2", "code-reviewer"),
            ("agent-v2", "agent-v2"),
            ("-1", "-1"),
            ("", ""),
        ] {
            let role = crate::swarm::role_of_alias(alias);
            assert_eq!(role, expected, "{alias}");
            assert!(
                crate::swarm::alias_in_role(alias, role),
                "{alias} -> {role}"
            );
        }
    }
}
