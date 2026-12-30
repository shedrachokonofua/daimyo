//! Session lifecycle states (§11a.1, §11a.2).
//!
//! [`SessionState`] is the shared contract for the session row the store
//! keeps, the states the engine supervisor walks through, and the state the
//! API surfaces: `hot` (a pod exists), `cold` (only a saved workspace,
//! checkpoint and transcript exist), `closed` (retained per §17).

use std::fmt;
use std::str::FromStr;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Maximum UTF-8 byte length of a session or swarm lookup `key` (SPEC-0005 Stage 2).
pub const MAX_SESSION_KEY_BYTES: usize = 128;

/// Maximum concurrent open (unfired, uncanceled) alarms per session.
pub const MAX_SESSION_ALARMS: usize = 32;

/// Minimum delay in seconds for a `session_alarm` timer.
pub const MIN_SESSION_ALARM_SECS: u64 = 5;

/// Maximum delay in seconds for a `session_alarm` timer (30 days).
pub const MAX_SESSION_ALARM_SECS: u64 = 30 * 24 * 60 * 60;

/// Maximum UTF-8 byte length of a `session_alarm` message string (4 KiB).
pub const MAX_ALARM_MESSAGE_BYTES: usize = 4 * 1024;

/// What to do when a keyed-session trigger or workflow step targets a key with
/// no existing session (SPEC-0005 Stage 2).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SessionMissingPolicy {
    /// Create a new session bound to `key` and deliver the turn (default).
    #[default]
    Create,
    /// Silently drop without creating a session or burning model tokens.
    Drop,
}

impl SessionMissingPolicy {
    /// Wire representation.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Drop => "drop",
        }
    }
}

/// What to do when a keyed session or keyed swarm already exists for `key` but
/// its latest row is `closed` (or expired) (SPEC-0005 Stage 2).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SessionClosedPolicy {
    /// Start a fresh session/swarm bound to `key` (default).
    #[default]
    Recreate,
    /// Silently drop without creating a new session or burning model tokens.
    Drop,
    /// Refuse with `409 Conflict`.
    Reject,
}

impl SessionClosedPolicy {
    /// Wire representation.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Recreate => "recreate",
            Self::Drop => "drop",
            Self::Reject => "reject",
        }
    }
}

/// What to do when a workflow `swarm` step targets a keyed swarm that is
/// currently busy (non-quiescent or already awaited by another running
/// workflow step).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SwarmBusyPolicy {
    /// Hold the step `pending` until the active swarm settles, then post the
    /// kickoff and start the step's timeout clock (default for keyed swarms).
    #[default]
    Queue,
    /// Post the kickoff into the active swarm immediately (explicit steer /
    /// injection into an in-flight swarm).
    Inject,
    /// Silently drop without posting a message or burning model tokens
    /// (`{"dropped": true, "reason": "busy"}`).
    Drop,
}

impl SwarmBusyPolicy {
    /// Wire representation.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queue => "queue",
            Self::Inject => "inject",
            Self::Drop => "drop",
        }
    }
}

/// Validates a caller- or CEL-supplied session/swarm `key`.
///
/// Keys must be non-empty, at most 128 bytes, and contain only printable
/// non-whitespace ASCII characters (`0x21..=0x7E`).
pub fn validate_session_key(key: &str) -> Result<(), String> {
    if key.is_empty() {
        return Err("key must not be empty".to_owned());
    }
    if key.len() > MAX_SESSION_KEY_BYTES {
        return Err(format!("key exceeds {MAX_SESSION_KEY_BYTES} bytes"));
    }
    if !key.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        return Err("key must contain only printable non-whitespace ASCII characters".to_owned());
    }
    Ok(())
}

/// Renders a fired `session_alarm` delivery in a fenced XML envelope.
pub fn format_session_alarm(
    alarm_id: &str,
    due_at: &str,
    message: &str,
    payload: Option<&serde_json::Value>,
) -> String {
    let safe_id = alarm_id.replace(['"', '<', '>', '\r', '\n'], "");
    let safe_due = due_at.replace(['"', '<', '>', '\r', '\n'], "");
    let safe_msg = message.replace("</session_alarm>", "</session-alarm>");
    let mut out = format!("<session_alarm id=\"{safe_id}\" due_at=\"{safe_due}\">\n{safe_msg}");
    if let Some(p) = payload
        && !p.is_null()
        && let Ok(text) = serde_json::to_string_pretty(p)
    {
        let safe_payload = text.replace("</session_alarm>", "</session-alarm>");
        out.push_str("\n\npayload:\n");
        out.push_str(&safe_payload);
    }
    out.push_str("\n</session_alarm>");
    out
}

/// Returns the message text when `input` is a plain-text mid-turn steer
/// (`{"text": "<non-empty>"}` with no other fields).
///
/// Mid-turn steers append guidance to an already-started turn instead of
/// starting a new operation, so `admit_steer` and Molecule's `daimyo/steer`
/// handler accept them without requiring the operation's start input schema.
pub fn plain_text_steer(input: &serde_json::Value) -> Option<&str> {
    input
        .as_object()
        .filter(|obj| obj.len() == 1)
        .and_then(|obj| obj.get("text"))
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.trim().is_empty())
}

/// Whether a session's runtime can accept an in-turn steer message (§14.1).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SteerCapability {
    /// True when the pinned runtime delivers steers into a running turn.
    pub supported: bool,
}

/// State of a session (§11a.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    /// A pod exists and turns run against it.
    Hot,
    /// No pod and no grants; the workspace, checkpoint and transcript do.
    Cold,
    /// Terminal: transcript and last workspace retained per §17.
    Closed,
}

impl SessionState {
    /// The text stored in the `state` column.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hot => "hot",
            Self::Cold => "cold",
            Self::Closed => "closed",
        }
    }

    /// Whether the session will never carry another turn.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Closed)
    }
}

impl fmt::Display for SessionState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SessionState {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "hot" => Ok(Self::Hot),
            "cold" => Ok(Self::Cold),
            "closed" => Ok(Self::Closed),
            other => Err(format!("unknown session state {other:?}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_states_round_trip() {
        for (state, text) in [
            (SessionState::Hot, "hot"),
            (SessionState::Cold, "cold"),
            (SessionState::Closed, "closed"),
        ] {
            assert_eq!(state.as_str(), text);
            assert_eq!(state.to_string(), text);
            assert_eq!(SessionState::from_str(text).unwrap(), state);
            let json = serde_json::to_string(&state).unwrap();
            assert_eq!(json, format!("\"{text}\""));
            let back: SessionState = serde_json::from_str(&json).unwrap();
            assert_eq!(back, state);
        }
        assert!(!SessionState::Hot.is_terminal());
        assert!(!SessionState::Cold.is_terminal());
        assert!(SessionState::Closed.is_terminal());
        assert!(SessionState::from_str("warm").is_err());
    }

    #[test]
    fn plain_text_steer_matches_only_nonempty_text_objects() {
        assert_eq!(
            plain_text_steer(&serde_json::json!({"text": "switch to Marked original"})),
            Some("switch to Marked original")
        );
        assert_eq!(plain_text_steer(&serde_json::json!({"text": "   "})), None);
        assert_eq!(
            plain_text_steer(&serde_json::json!({"text": "hi", "extra": 1})),
            None
        );
        assert_eq!(plain_text_steer(&serde_json::json!({"n": 1})), None);
        assert_eq!(plain_text_steer(&serde_json::json!("hi")), None);
    }
}
