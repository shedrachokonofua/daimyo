//! The task state machine (§8.1, `INV-BOARD-5`). [`next`] is the only place
//! the legal edges live; `daimyo-engine` persists through it and
//! `daimyo-types` asks it which states are terminal.

/// A task state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum State {
    /// Created and awaiting admission.
    Pending,
    /// Passed admission.
    Admitted,
    /// Grants minted, pod starting.
    Starting,
    /// The stream is open.
    Running,
    /// A cancel is being honoured.
    Canceling,
    /// Terminal: a schema-valid result.
    Succeeded,
    /// Terminal: the agent is blocked.
    NeedsReview,
    /// Terminal: failed.
    Failed,
    /// Terminal: cancelled.
    Canceled,
    /// Terminal: the deadline expired.
    TimedOut,
    /// Terminal: the pod vanished.
    Lost,
    /// Terminal: admission rejected it.
    Rejected,
}

impl State {
    /// Every state.
    pub const ALL: [State; 12] = [
        State::Pending,
        State::Admitted,
        State::Starting,
        State::Running,
        State::Canceling,
        State::Succeeded,
        State::NeedsReview,
        State::Failed,
        State::Canceled,
        State::TimedOut,
        State::Lost,
        State::Rejected,
    ];

    /// Whether no transition leaves this state.
    ///
    /// Postcondition: `is_terminal(s)` iff `next(s, i)` is `Err` for every `i`.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            State::Succeeded
                | State::NeedsReview
                | State::Failed
                | State::Canceled
                | State::TimedOut
                | State::Lost
                | State::Rejected
        )
    }
}

/// Why a task ended unsuccessfully, as the machine assigns it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Reason {
    /// The reason the `Reject` input carried.
    Given,
    /// Cancelled.
    Canceled,
    /// Timed out.
    Timeout,
    /// Over budget.
    Budget,
    /// Failed to start.
    Start,
    /// The agent reported an error.
    AgentError,
    /// The result failed its schema.
    Schema,
    /// An output limit was exceeded.
    Limits,
    /// The pod vanished.
    Lost,
}

/// What happened to a task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Input {
    /// Admission passed.
    Admit,
    /// Admission rejected it (its reason is the caller's).
    Reject,
    /// Grants minted, the backend accepted the launch.
    Launched,
    /// The backend failed to start it.
    StartFailed,
    /// The stream opened.
    Streamed,
    /// A result arrived; `valid` is the schema verdict.
    Result {
        /// Schema verdict.
        valid: bool,
    },
    /// The agent reported it is blocked.
    Blocked,
    /// The agent reported failure.
    AgentFailed,
    /// A cancel was requested; `deadline` when the deadline triggered it.
    Cancel {
        /// Deadline-triggered.
        deadline: bool,
    },
    /// The cancellation finished.
    CancelDone {
        /// Deadline-triggered.
        deadline: bool,
    },
    /// The pod is gone without a terminal event.
    PodGone,
    /// An output cap was exceeded.
    LimitExceeded,
    /// Spend passed the budget.
    BudgetExceeded,
}

/// A `(state, input)` pair the diagram does not draw.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Illegal {
    /// The state.
    pub from: State,
    /// The input.
    pub input: Input,
}

/// The next state and reason for one edge of the §8.1 diagram; `Err` for
/// every pair it does not draw. Terminal states have no outgoing edge.
pub fn next(from: State, input: Input) -> Result<(State, Option<Reason>), Illegal> {
    use Input::*;
    let edge = match (from, input) {
        (State::Pending, Admit) => (State::Admitted, None),
        (State::Pending, Reject) => (State::Rejected, Some(Reason::Given)),
        // A task that never launched has no agent to stop.
        (State::Pending | State::Admitted, Cancel { deadline: false }) => {
            (State::Canceled, Some(Reason::Canceled))
        }
        // A deadline before the task runs leaves no agent to stop.
        (State::Admitted | State::Starting, Cancel { deadline: true }) => {
            (State::TimedOut, Some(Reason::Timeout))
        }
        (State::Admitted, BudgetExceeded) => (State::Failed, Some(Reason::Budget)),
        (State::Admitted, Launched) => (State::Starting, None),
        (State::Starting, StartFailed) => (State::Failed, Some(Reason::Start)),
        // The agent refused the stream itself.
        (State::Starting, AgentFailed) => (State::Failed, Some(Reason::AgentError)),
        (State::Starting, Cancel { deadline: false }) => (State::Canceling, None),
        (State::Starting, Streamed) => (State::Running, None),
        (State::Running, Result { valid: true }) => (State::Succeeded, None),
        (State::Running, Result { valid: false }) => (State::Failed, Some(Reason::Schema)),
        (State::Running, Blocked) => (State::NeedsReview, None),
        (State::Running, AgentFailed) => (State::Failed, Some(Reason::AgentError)),
        (State::Running, LimitExceeded) => (State::Failed, Some(Reason::Limits)),
        (State::Running, BudgetExceeded) => (State::Failed, Some(Reason::Budget)),
        (State::Running, PodGone) => (State::Lost, Some(Reason::Lost)),
        (State::Running, Cancel { deadline: false }) => (State::Canceling, None),
        (State::Running, Cancel { deadline: true }) => (State::Canceling, Some(Reason::Timeout)),
        (State::Canceling, CancelDone { deadline: false }) => {
            (State::Canceled, Some(Reason::Canceled))
        }
        (State::Canceling, CancelDone { deadline: true }) => {
            (State::TimedOut, Some(Reason::Timeout))
        }
        _ => return Err(Illegal { from, input }),
    };
    Ok(edge)
}
