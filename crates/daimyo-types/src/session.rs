//! Session lifecycle states (§11a.1, §11a.2).
//!
//! [`SessionState`] is the shared contract for the session row the store
//! keeps, the states the engine supervisor walks through, and the state the
//! API surfaces: `hot` (a pod exists), `cold` (only a saved workspace,
//! checkpoint and transcript exist), `closed` (retained per §17).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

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
}
