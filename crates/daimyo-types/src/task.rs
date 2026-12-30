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
        daimyo_kernel::task::State::from(self).is_terminal()
    }
}

impl From<TaskState> for daimyo_kernel::task::State {
    fn from(s: TaskState) -> Self {
        use daimyo_kernel::task::State as K;
        match s {
            TaskState::Pending => K::Pending,
            TaskState::Admitted => K::Admitted,
            TaskState::Starting => K::Starting,
            TaskState::Running => K::Running,
            TaskState::Canceling => K::Canceling,
            TaskState::Succeeded => K::Succeeded,
            TaskState::NeedsReview => K::NeedsReview,
            TaskState::Failed => K::Failed,
            TaskState::Canceled => K::Canceled,
            TaskState::TimedOut => K::TimedOut,
            TaskState::Lost => K::Lost,
            TaskState::Rejected => K::Rejected,
        }
    }
}

impl From<daimyo_kernel::task::State> for TaskState {
    fn from(s: daimyo_kernel::task::State) -> Self {
        use daimyo_kernel::task::State as K;
        match s {
            K::Pending => TaskState::Pending,
            K::Admitted => TaskState::Admitted,
            K::Starting => TaskState::Starting,
            K::Running => TaskState::Running,
            K::Canceling => TaskState::Canceling,
            K::Succeeded => TaskState::Succeeded,
            K::NeedsReview => TaskState::NeedsReview,
            K::Failed => TaskState::Failed,
            K::Canceled => TaskState::Canceled,
            K::TimedOut => TaskState::TimedOut,
            K::Lost => TaskState::Lost,
            K::Rejected => TaskState::Rejected,
        }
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
    /// The agent container crashed (explicitly recorded; the normal task state
    /// machine currently maps runtime disappearance and reported failures to
    /// `lost`, `start`, or `agent_error`).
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
    /// A required pinned input (file set or verified object) was missing or
    /// corrupt at launch (§8.6).
    AvailabilityHold,
    /// Waiting for an agent place in a lease group exceeded at least 2 days
    /// (or twice `overdueAfter` when longer).
    NoPlace,
}

impl FailureReason {
    /// Every failure reason, in declaration order.
    pub const ALL: [FailureReason; 13] = [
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
        FailureReason::AvailabilityHold,
        FailureReason::NoPlace,
    ];

    /// The message a failure of this reason carries when its cause gave none
    /// (§8.6). The store fills it in for every terminal failure.
    pub fn default_message(self) -> &'static str {
        match self {
            FailureReason::Start => "the task could not be started",
            FailureReason::Crash => "the agent's container crashed",
            FailureReason::Lost => "the task's pod disappeared",
            FailureReason::Timeout => "the task's deadline passed",
            FailureReason::Budget => "the task's model budget is exhausted",
            FailureReason::Schema => "the result does not match the output schema",
            FailureReason::AgentError => "the agent reported a failure without a message",
            FailureReason::Canceled => "the task was canceled",
            FailureReason::Policy => "a policy denied the task",
            FailureReason::Limits => "the task exceeded an output limit",
            FailureReason::Outcome => "the outcome was not met",
            FailureReason::AvailabilityHold => "a required input is missing or corrupt",
            FailureReason::NoPlace => "waiting for an agent place timed out",
        }
    }
}

/// The longest failure message kept on a task, in characters (§8.6).
pub const FAILURE_MESSAGE_MAX_CHARS: usize = 512;

/// Cuts `text` to [`FAILURE_MESSAGE_MAX_CHARS`] characters; a cut message ends in `…`.
pub fn fit_failure_message(text: &str) -> String {
    if text.chars().count() <= FAILURE_MESSAGE_MAX_CHARS {
        return text.to_owned();
    }
    let mut cut: String = text.chars().take(FAILURE_MESSAGE_MAX_CHARS - 1).collect();
    cut.push('…');
    cut
}

/// The message of a task that ran past its deadline of `deadline` (§8.5).
pub fn timeout_message(deadline: std::time::Duration) -> String {
    format!("the deadline of {} passed", human_duration(deadline))
}

/// A duration as whole hours, minutes or seconds, the way the API names
/// deadlines (`20s`, `5m`, `2h`).
pub fn human_duration(duration: std::time::Duration) -> String {
    let secs = duration.as_secs();
    if secs > 0 && secs.is_multiple_of(3600) {
        format!("{}h", secs / 3600)
    } else if secs > 0 && secs.is_multiple_of(60) {
        format!("{}m", secs / 60)
    } else {
        format!("{secs}s")
    }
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
            "availability_hold" => Ok(FailureReason::AvailabilityHold),
            "no_place" => Ok(FailureReason::NoPlace),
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
            FailureReason::AvailabilityHold => "availability_hold",
            FailureReason::NoPlace => "no_place",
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
    /// Pending background-job completions coalesced by the engine (§11a.9).
    Job,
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
            TriggerKind::Job => "job",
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
    /// Owning workflow run identifier when started by a workflow step or
    /// script call, persisted atomically in `tasks.trigger` at admission so
    /// supervisors do not race `workflow_steps` insertion for cache affinity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_run_id: Option<String>,
}

impl TriggerInfo {
    /// Builds trigger info for `kind` and principal subject `by`.
    pub fn new(kind: TriggerKind, by: impl Into<String>) -> Self {
        Self {
            kind,
            by: by.into(),
            workflow_run_id: None,
        }
    }

    /// Attaches the owning workflow run identifier for workflow-spawned tasks.
    #[must_use]
    pub fn with_workflow_run_id(mut self, workflow_run_id: impl Into<String>) -> Self {
        self.workflow_run_id = Some(workflow_run_id.into());
        self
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
        assert_eq!(
            serde_json::to_string(&FailureReason::NoPlace).unwrap(),
            "\"no_place\""
        );
        assert_eq!(
            "no_place".parse::<FailureReason>().unwrap(),
            FailureReason::NoPlace
        );
        assert_eq!(FailureReason::NoPlace.to_string(), "no_place");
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

        let wf =
            TriggerInfo::new(TriggerKind::Workflow, "user:shdrch").with_workflow_run_id("01JRUN");
        let wf_json = serde_json::to_string(&wf).unwrap();
        assert_eq!(
            wf_json,
            r#"{"kind":"workflow","by":"user:shdrch","workflow_run_id":"01JRUN"}"#
        );
        assert_eq!(serde_json::from_str::<TriggerInfo>(&wf_json).unwrap(), wf);
    }

    #[test]
    fn every_failure_reason_has_a_specific_message() {
        // Each reason says what happened, and no two reasons share a message.
        let mut seen = std::collections::BTreeSet::new();
        for reason in FailureReason::ALL {
            let message = reason.default_message();
            assert!(
                message.split_whitespace().count() >= 4,
                "{reason} says too little: {message:?}"
            );
            assert!(
                seen.insert(message),
                "{reason} repeats another reason's message"
            );
        }
        assert_eq!(seen.len(), FailureReason::ALL.len());
    }

    #[test]
    fn a_timeout_message_names_the_deadline() {
        assert_eq!(
            timeout_message(std::time::Duration::from_secs(20)),
            "the deadline of 20s passed"
        );
        assert_eq!(
            timeout_message(std::time::Duration::from_secs(3600)),
            "the deadline of 1h passed"
        );
    }

    #[test]
    fn a_failure_message_longer_than_the_limit_is_cut() {
        let long = "x".repeat(FAILURE_MESSAGE_MAX_CHARS + 40);
        let cut = fit_failure_message(&long);
        assert_eq!(cut.chars().count(), FAILURE_MESSAGE_MAX_CHARS);
        assert!(cut.ends_with('…'));
        assert_eq!(fit_failure_message("short"), "short");
    }
}
