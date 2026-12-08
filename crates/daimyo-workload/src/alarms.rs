//! Built-in durable `session_alarm` tools (SPEC-0005 Stage 2).
//!
//! Both `daimyo-sidecar` (`/daimyo/mcp`) and `daimyo-molecule` (`mcp__daimyo__*`)
//! advertise these 3 tools when [`daimyo_types::grants::GrantsFile::session_alarms`]
//! is `true` (non-external session workloads). Alarms are persisted in Postgres
//! and wake the session (even if it went `cold`) when `dueAt` arrives.

use daimyo_types::ids::SessionId;
use serde_json::{Map, Value, json};

use crate::api::{ApiEndpoint, api_json, checked_response};

/// Schedule a durable alarm that will wake this session later.
pub const SESSION_ALARM_SET_TOOL: &str = "session_alarm_set";
/// List open (unfired, uncanceled) alarms scheduled on this session.
pub const SESSION_ALARM_LIST_TOOL: &str = "session_alarm_list";
/// Cancel an open alarm before it fires.
pub const SESSION_ALARM_CANCEL_TOOL: &str = "session_alarm_cancel";

/// All 3 built-in session alarm tool names (without `mcp__daimyo__` prefix).
pub const ALARM_TOOLS: &[&str] = &[
    SESSION_ALARM_SET_TOOL,
    SESSION_ALARM_LIST_TOOL,
    SESSION_ALARM_CANCEL_TOOL,
];

/// Whether `name` is one of the built-in session alarm tools (bare name without prefix).
pub fn is_alarm_tool(name: &str) -> bool {
    ALARM_TOOLS.contains(&name)
}

/// Returns MCP `tools/list` definitions for all 3 session alarm tools.
pub fn tools() -> Vec<Value> {
    vec![
        json!({
            "name": SESSION_ALARM_SET_TOOL,
            "description": "Schedule a durable alarm that wakes this session (even if it sleeps cold) after `delaySeconds` or at an RFC3339 UTC timestamp `fireAt`. Delay must be between 5 seconds and 30 days, and at most 32 open alarms may exist per session.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "delaySeconds": {
                        "type": ["integer", "null"],
                        "minimum": 5,
                        "maximum": 2592000,
                        "description": "Seconds from now until the alarm fires (mutually exclusive with `fireAt`)."
                    },
                    "fireAt": {
                        "type": ["string", "null"],
                        "description": "Absolute UTC RFC3339 timestamp when the alarm fires (mutually exclusive with `delaySeconds`)."
                    },
                    "message": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 4096,
                        "description": "Message delivered back to this session when the alarm fires."
                    },
                    "payload": {
                        "type": ["object", "null"],
                        "description": "Optional opaque structured JSON payload echoed in the alarm delivery (<= 8 KiB)."
                    }
                },
                "required": ["message"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": SESSION_ALARM_LIST_TOOL,
            "description": "List open (unfired, uncanceled) alarms scheduled for this session, soonest first.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }
        }),
        json!({
            "name": SESSION_ALARM_CANCEL_TOOL,
            "description": "Cancel an open alarm scheduled for this session before it fires.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "alarmId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Identifier of the alarm to cancel."
                    }
                },
                "required": ["alarmId"],
                "additionalProperties": false
            }
        }),
    ]
}

/// Dispatches one session alarm tool call against the Daimyo REST API and returns
/// pretty JSON text on success or an error string on failure.
pub async fn call(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    session_id: &SessionId,
    name: &str,
    arguments: Option<&Value>,
) -> Result<String, String> {
    let args = arguments.and_then(Value::as_object);
    match name {
        SESSION_ALARM_SET_TOOL => call_set(client, endpoint, session_id, args).await,
        SESSION_ALARM_LIST_TOOL => call_list(client, endpoint, session_id).await,
        SESSION_ALARM_CANCEL_TOOL => call_cancel(client, endpoint, session_id, args).await,
        other => Err(format!("unknown session alarm tool '{other}'")),
    }
}

async fn call_set(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    session_id: &SessionId,
    args: Option<&Map<String, Value>>,
) -> Result<String, String> {
    let args = args.ok_or_else(|| "arguments must be an object".to_owned())?;
    let message = args
        .get("message")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "message must be a non-empty string".to_owned())?;
    let mut body = Map::new();
    body.insert("message".to_owned(), Value::String(message.to_owned()));
    if let Some(delay) = args.get("delaySeconds").and_then(Value::as_u64) {
        body.insert("delaySeconds".to_owned(), Value::Number(delay.into()));
    }
    if let Some(fire_at) = args.get("fireAt").and_then(Value::as_str) {
        body.insert("fireAt".to_owned(), Value::String(fire_at.to_owned()));
    }
    if let Some(payload) = args.get("payload").filter(|v| !v.is_null()) {
        body.insert("payload".to_owned(), payload.clone());
    }
    let path = format!("v1/sessions/{session_id}/alarms");
    let res = api_json(endpoint.post(client, &path)?.json(&Value::Object(body))).await?;
    serde_json::to_string_pretty(&res).map_err(|err| err.to_string())
}

async fn call_list(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    session_id: &SessionId,
) -> Result<String, String> {
    let path = format!("v1/sessions/{session_id}/alarms");
    let res = api_json(endpoint.get(client, &path)?).await?;
    serde_json::to_string_pretty(&res).map_err(|err| err.to_string())
}

async fn call_cancel(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    session_id: &SessionId,
    args: Option<&Map<String, Value>>,
) -> Result<String, String> {
    let args = args.ok_or_else(|| "arguments must be an object".to_owned())?;
    let alarm_id = args
        .get("alarmId")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "alarmId must be a non-empty string".to_owned())?;
    let path = format!("v1/sessions/{session_id}/alarms/{alarm_id}");
    let resp = endpoint
        .delete(client, &path)?
        .send()
        .await
        .map_err(|err| err.to_string())?;
    checked_response(resp).await?;
    serde_json::to_string_pretty(&json!({ "canceled": true, "alarmId": alarm_id }))
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advertises_all_three_alarm_tools() {
        let defs = tools();
        assert_eq!(defs.len(), 3);
        let names: Vec<&str> = defs.iter().filter_map(|d| d["name"].as_str()).collect();
        assert_eq!(
            names,
            vec![
                SESSION_ALARM_SET_TOOL,
                SESSION_ALARM_LIST_TOOL,
                SESSION_ALARM_CANCEL_TOOL
            ]
        );
        for name in names {
            assert!(is_alarm_tool(name));
        }
        assert!(!is_alarm_tool("other_tool"));
    }
}
