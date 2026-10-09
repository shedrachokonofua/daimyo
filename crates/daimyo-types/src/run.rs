//! Run lifecycle states, failure reasons and triggers (§8.1, §8.6, §12).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// State of a run (§8.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    /// Created and awaiting admission.
    Pending,
    /// Passed admission, waiting for the engine to launch it.
    Admitted,
    /// Grants minted and the pod is starting.
    Starting,
    /// The A2A stream is open.
    Running,
    /// A cancel was requested and is being honoured.
    Canceling,
    /// Terminal: the agent returned a schema-valid result.
    Succeeded,
    /// Terminal: the agent reported it is blocked.
    NeedsReview,
    /// Terminal: the run failed.
    Failed,
    /// Terminal: cancelled on request.
    Canceled,
    /// Terminal: the deadline expired.
    TimedOut,
    /// Terminal: the pod disappeared without a terminal event.
    Lost,
    /// Terminal: admission rejected the run.
    Rejected,
}

impl RunState {
    /// Every run state, in declaration order.
    pub const ALL: [RunState; 12] = [
        RunState::Pending,
        RunState::Admitted,
        RunState::Starting,
        RunState::Running,
        RunState::Canceling,
        RunState::Succeeded,
        RunState::NeedsReview,
        RunState::Failed,
        RunState::Canceled,
        RunState::TimedOut,
        RunState::Lost,
        RunState::Rejected,
    ];

    /// Whether no further transition is legal from this state (§8.1).
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            RunState::Succeeded
                | RunState::NeedsReview
                | RunState::Failed
                | RunState::Canceled
                | RunState::TimedOut
                | RunState::Lost
                | RunState::Rejected
        )
    }
}

impl FromStr for RunState {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(RunState::Pending),
            "admitted" => Ok(RunState::Admitted),
            "starting" => Ok(RunState::Starting),
            "running" => Ok(RunState::Running),
            "canceling" => Ok(RunState::Canceling),
            "succeeded" => Ok(RunState::Succeeded),
            "needs_review" => Ok(RunState::NeedsReview),
            "failed" => Ok(RunState::Failed),
            "canceled" => Ok(RunState::Canceled),
            "timed_out" => Ok(RunState::TimedOut),
            "lost" => Ok(RunState::Lost),
            "rejected" => Ok(RunState::Rejected),
            other => Err(format!("unknown run state {other:?}")),
        }
    }
}

impl fmt::Display for RunState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            RunState::Pending => "pending",
            RunState::Admitted => "admitted",
            RunState::Starting => "starting",
            RunState::Running => "running",
            RunState::Canceling => "canceling",
            RunState::Succeeded => "succeeded",
            RunState::NeedsReview => "needs_review",
            RunState::Failed => "failed",
            RunState::Canceled => "canceled",
            RunState::TimedOut => "timed_out",
            RunState::Lost => "lost",
            RunState::Rejected => "rejected",
        };
        f.write_str(text)
    }
}

/// Why a run failed (§8.6); the same enum appears in the API, events, metrics
/// and the archive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureReason {
    /// The pod or the agent never became ready.
    Start,
    /// The agent container crashed.
    Crash,
    /// The pod disappeared without a terminal event.
    Lost,
    /// The run deadline expired.
    Timeout,
    /// The run exceeded its budget.
    Budget,
    /// The result did not validate against the output schema.
    Schema,
    /// The agent reported a failure.
    AgentError,
    /// A caller cancelled the run.
    Canceled,
    /// Authorization refused the run.
    Policy,
    /// An output cap (size or event count) was exceeded.
    Limits,
}

impl FailureReason {
    /// Every failure reason, in declaration order.
    pub const ALL: [FailureReason; 10] = [
        FailureReason::Start,
        FailureReason::Crash,
        FailureReason::Lost,
        FailureReason::Timeout,
        FailureReason::Budget,
        FailureReason::Schema,
        FailureReason::AgentError,
        FailureReason::Canceled,
        FailureReason::Policy,
        FailureReason::Limits,
    ];
}

impl FromStr for FailureReason {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "start" => Ok(FailureReason::Start),
            "crash" => Ok(FailureReason::Crash),
            "lost" => Ok(FailureReason::Lost),
            "timeout" => Ok(FailureReason::Timeout),
            "budget" => Ok(FailureReason::Budget),
            "schema" => Ok(FailureReason::Schema),
            "agent_error" => Ok(FailureReason::AgentError),
            "canceled" => Ok(FailureReason::Canceled),
            "policy" => Ok(FailureReason::Policy),
            "limits" => Ok(FailureReason::Limits),
            other => Err(format!("unknown failure reason {other:?}")),
        }
    }
}

impl fmt::Display for FailureReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            FailureReason::Start => "start",
            FailureReason::Crash => "crash",
            FailureReason::Lost => "lost",
            FailureReason::Timeout => "timeout",
            FailureReason::Budget => "budget",
            FailureReason::Schema => "schema",
            FailureReason::AgentError => "agent_error",
            FailureReason::Canceled => "canceled",
            FailureReason::Policy => "policy",
            FailureReason::Limits => "limits",
        };
        f.write_str(text)
    }
}

/// How a run was started (§8.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerKind {
    /// A REST or CLI call.
    Api,
    /// An A2A message.
    #[serde(rename = "a2a")]
    A2a,
    /// An MCP tool call.
    Mcp,
    /// A trigger matched an event.
    Trigger,
    /// A workflow step.
    Workflow,
}

impl fmt::Display for TriggerKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            TriggerKind::Api => "api",
            TriggerKind::A2a => "a2a",
            TriggerKind::Mcp => "mcp",
            TriggerKind::Trigger => "trigger",
            TriggerKind::Workflow => "workflow",
        };
        f.write_str(text)
    }
}

/// Who or what started a run; `by` is the principal's `sub`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggerInfo {
    /// The channel the run came in on.
    pub kind: TriggerKind,
    /// The `sub` of the principal that started the run.
    pub by: String,
}

impl TriggerInfo {
    /// Builds trigger info for `kind` and principal subject `by`.
    pub fn new(kind: TriggerKind, by: impl Into<String>) -> Self {
        Self {
            kind,
            by: by.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_states_are_exactly_the_seven() {
        let terminal: Vec<_> = RunState::ALL
            .into_iter()
            .filter(|state| state.is_terminal())
            .collect();
        assert_eq!(
            terminal,
            vec![
                RunState::Succeeded,
                RunState::NeedsReview,
                RunState::Failed,
                RunState::Canceled,
                RunState::TimedOut,
                RunState::Lost,
                RunState::Rejected,
            ]
        );
        assert_eq!(RunState::ALL.len(), 12);
    }

    #[test]
    fn states_and_reasons_use_snake_case() {
        assert_eq!(
            serde_json::to_string(&RunState::NeedsReview).unwrap(),
            "\"needs_review\""
        );
        assert_eq!(
            serde_json::to_string(&RunState::TimedOut).unwrap(),
            "\"timed_out\""
        );
        assert_eq!(
            serde_json::to_string(&FailureReason::AgentError).unwrap(),
            "\"agent_error\""
        );
        assert_eq!(serde_json::to_string(&TriggerKind::A2a).unwrap(), "\"a2a\"");
        assert_eq!(RunState::Running.to_string(), "running");
        assert_eq!(FailureReason::Limits.to_string(), "limits");
    }

    #[test]
    fn trigger_info_round_trips() {
        let info = TriggerInfo::new(TriggerKind::Api, "user:shdrch");
        let json = serde_json::to_string(&info).unwrap();
        assert_eq!(json, r#"{"kind":"api","by":"user:shdrch"}"#);
        let back: TriggerInfo = serde_json::from_str(&json).unwrap();
        assert_eq!(back, info);
    }
}
