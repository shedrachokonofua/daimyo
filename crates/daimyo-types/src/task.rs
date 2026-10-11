//! Task lifecycle states, failure reasons and triggers (§8.1, §8.6, §12).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// How long a cancelled task's agent has to end before its pod is deleted, and
/// so how far past a task's deadline its sandboxes may live (§8.5, §10.1).
pub const CANCEL_GRACE: std::time::Duration = std::time::Duration::from_secs(60);

/// State of a task (§8.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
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
    /// Terminal: the task failed.
    Failed,
    /// Terminal: cancelled on request.
    Canceled,
    /// Terminal: the deadline expired.
    TimedOut,
    /// Terminal: the pod disappeared without a terminal event.
    Lost,
    /// Terminal: admission rejected the task.
    Rejected,
}

impl TaskState {
    /// Every task state, in declaration order.
    pub const ALL: [TaskState; 12] = [
        TaskState::Pending,
        TaskState::Admitted,
        TaskState::Starting,
        TaskState::Running,
        TaskState::Canceling,
        TaskState::Succeeded,
        TaskState::NeedsReview,
        TaskState::Failed,
        TaskState::Canceled,
        TaskState::TimedOut,
        TaskState::Lost,
        TaskState::Rejected,
    ];

    /// Whether no further transition is legal from this state (§8.1).
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            TaskState::Succeeded
                | TaskState::NeedsReview
                | TaskState::Failed
                | TaskState::Canceled
                | TaskState::TimedOut
                | TaskState::Lost
                | TaskState::Rejected
        )
    }
}

impl FromStr for TaskState {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(TaskState::Pending),
            "admitted" => Ok(TaskState::Admitted),
            "starting" => Ok(TaskState::Starting),
            "running" => Ok(TaskState::Running),
            "canceling" => Ok(TaskState::Canceling),
            "succeeded" => Ok(TaskState::Succeeded),
            "needs_review" => Ok(TaskState::NeedsReview),
            "failed" => Ok(TaskState::Failed),
            "canceled" => Ok(TaskState::Canceled),
            "timed_out" => Ok(TaskState::TimedOut),
            "lost" => Ok(TaskState::Lost),
            "rejected" => Ok(TaskState::Rejected),
            other => Err(format!("unknown task state {other:?}")),
        }
    }
}

impl fmt::Display for TaskState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            TaskState::Pending => "pending",
            TaskState::Admitted => "admitted",
            TaskState::Starting => "starting",
            TaskState::Running => "running",
            TaskState::Canceling => "canceling",
            TaskState::Succeeded => "succeeded",
            TaskState::NeedsReview => "needs_review",
            TaskState::Failed => "failed",
            TaskState::Canceled => "canceled",
            TaskState::TimedOut => "timed_out",
            TaskState::Lost => "lost",
            TaskState::Rejected => "rejected",
        };
        f.write_str(text)
    }
}

/// Why a task failed (§8.6); the same enum appears in the API, events, metrics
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
    /// The task deadline expired.
    Timeout,
    /// The task exceeded its budget.
    Budget,
    /// The result did not validate against the output schema.
    Schema,
    /// The agent reported a failure.
    AgentError,
    /// A caller cancelled the task.
    Canceled,
    /// Authorization refused the task.
    Policy,
    /// An output cap (size or event count) was exceeded.
    Limits,
    /// The outcome's grader rejected the result, or the grader task itself
    /// failed (§6.4).
    Outcome,
}

impl FailureReason {
    /// Every failure reason, in declaration order.
    pub const ALL: [FailureReason; 11] = [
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
        FailureReason::Outcome,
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
            "outcome" => Ok(FailureReason::Outcome),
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
            FailureReason::Outcome => "outcome",
        };
        f.write_str(text)
    }
}

/// How a task was started (§8.2).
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
    /// A cron schedule (section 12.6).
    Schedule,
}

impl fmt::Display for TriggerKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            TriggerKind::Api => "api",
            TriggerKind::A2a => "a2a",
            TriggerKind::Mcp => "mcp",
            TriggerKind::Trigger => "trigger",
            TriggerKind::Workflow => "workflow",
            TriggerKind::Schedule => "schedule",
        };
        f.write_str(text)
    }
}

/// Who or what started a task; `by` is the principal's `sub`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggerInfo {
    /// The channel the task came in on.
    pub kind: TriggerKind,
    /// The `sub` of the principal that started the task.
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
        let terminal: Vec<_> = TaskState::ALL
            .into_iter()
            .filter(|state| state.is_terminal())
            .collect();
        assert_eq!(
            terminal,
            vec![
                TaskState::Succeeded,
                TaskState::NeedsReview,
                TaskState::Failed,
                TaskState::Canceled,
                TaskState::TimedOut,
                TaskState::Lost,
                TaskState::Rejected,
            ]
        );
        assert_eq!(TaskState::ALL.len(), 12);
    }

    #[test]
    fn states_and_reasons_use_snake_case() {
        assert_eq!(
            serde_json::to_string(&TaskState::NeedsReview).unwrap(),
            "\"needs_review\""
        );
        assert_eq!(
            serde_json::to_string(&TaskState::TimedOut).unwrap(),
            "\"timed_out\""
        );
        assert_eq!(
            serde_json::to_string(&FailureReason::AgentError).unwrap(),
            "\"agent_error\""
        );
        assert_eq!(serde_json::to_string(&TriggerKind::A2a).unwrap(), "\"a2a\"");
        assert_eq!(TaskState::Running.to_string(), "running");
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
