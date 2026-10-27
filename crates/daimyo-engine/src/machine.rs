//! The pure task state machine (§8.1).
//!
//! [`next_state`] is the only place the legal edges live: every transition the
//! engine persists goes through it, and the tests exhaust it with `proptest`.

use daimyo_types::task::{FailureReason, TaskState};

/// What happened to a task, as the state machine sees it (§8.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskInput {
    /// Admission passed: authz, schema, idempotency, quota and budget all held.
    Admit,
    /// Admission rejected the task for a quota or budget reason.
    Reject(FailureReason),
    /// The grants were minted and the backend accepted the launch.
    Launched,
    /// The backend failed to start the task.
    StartFailed,
    /// The agent acknowledged the stream and the first event is flowing.
    Streamed,
    /// The agent returned a result; `valid` is the output-schema verdict.
    Result {
        /// Whether the result satisfies the operation's output schema.
        valid: bool,
    },
    /// The agent reported it cannot finish (`blocked`).
    Blocked,
    /// The agent reported the task failed.
    AgentFailed,
    /// A cancel was requested; `deadline` distinguishes the deadline timer.
    Cancel {
        /// Whether the task's deadline, rather than a caller, triggered it.
        deadline: bool,
    },
    /// The cancellation finished; `deadline` selects `timed_out` over `canceled`.
    CancelDone {
        /// Whether the cancellation was deadline-triggered.
        deadline: bool,
    },
    /// The backend instance is gone and no terminal event was recorded.
    PodGone,
    /// A task exceeded an output cap (§8.5).
    LimitExceeded,
    /// The task spent past its budget.
    BudgetExceeded,
}

/// A `(from, input)` pair the §8.1 diagram does not contain.
#[derive(Debug, thiserror::Error)]
#[error("no transition from {from} on {input:?}")]
pub struct Illegal {
    /// The state the task was in.
    pub from: TaskState,
    /// The input that does not apply there.
    pub input: TaskInput,
}

/// The next state and failure reason for one edge of the §8.1 diagram.
///
/// `Err(Illegal)` for every pair the diagram does not draw. Terminal states
/// absorb nothing: they have no outgoing edge at all.
pub fn next_state(
    from: TaskState,
    input: TaskInput,
) -> Result<(TaskState, Option<FailureReason>), Illegal> {
    use TaskInput::{
        Admit, AgentFailed, Blocked, BudgetExceeded, Cancel, CancelDone, Launched, LimitExceeded,
        PodGone, Reject, Result, StartFailed, Streamed,
    };
    let edge = match (from, input) {
        (TaskState::Pending, Admit) => (TaskState::Admitted, None),
        (TaskState::Pending, Reject(reason)) => (TaskState::Rejected, Some(reason)),
        // A task that never launched has no agent to stop.
        (TaskState::Pending | TaskState::Admitted, Cancel { deadline: false }) => {
            (TaskState::Canceled, Some(FailureReason::Canceled))
        }
        // A deadline that passes before the task runs leaves no agent to
        // stop: it times out at once, without a cancel grace (§8.5).
        (TaskState::Admitted | TaskState::Starting, Cancel { deadline: true }) => {
            (TaskState::TimedOut, Some(FailureReason::Timeout))
        }
        (TaskState::Admitted, BudgetExceeded) => {
            (TaskState::Failed, Some(FailureReason::Budget))
        }
        (TaskState::Admitted, Launched) => (TaskState::Starting, None),
        (TaskState::Starting, StartFailed) => (TaskState::Failed, Some(FailureReason::Start)),
        // The agent refused the stream itself (a JSON-RPC error answer): the
        // diagram's `starting → failed`, with the agent's own verdict.
        (TaskState::Starting, AgentFailed) => (TaskState::Failed, Some(FailureReason::AgentError)),
        (TaskState::Starting, Cancel { deadline: false }) => (TaskState::Canceling, None),
        (TaskState::Starting, Streamed) => (TaskState::Running, None),
        (TaskState::Running, Result { valid: true }) => (TaskState::Succeeded, None),
        (TaskState::Running, Result { valid: false }) => {
            (TaskState::Failed, Some(FailureReason::Schema))
        }
        (TaskState::Running, Blocked) => (TaskState::NeedsReview, None),
        (TaskState::Running, AgentFailed) => (TaskState::Failed, Some(FailureReason::AgentError)),
        (TaskState::Running, LimitExceeded) => (TaskState::Failed, Some(FailureReason::Limits)),
        (TaskState::Running, BudgetExceeded) => (TaskState::Failed, Some(FailureReason::Budget)),
        (TaskState::Running, PodGone) => (TaskState::Lost, Some(FailureReason::Lost)),
        (TaskState::Running, Cancel { deadline: false }) => (TaskState::Canceling, None),
        (TaskState::Running, Cancel { deadline: true }) => {
            (TaskState::Canceling, Some(FailureReason::Timeout))
        }
        (TaskState::Canceling, CancelDone { deadline: false }) => {
            (TaskState::Canceled, Some(FailureReason::Canceled))
        }
        (TaskState::Canceling, CancelDone { deadline: true }) => {
            (TaskState::TimedOut, Some(FailureReason::Timeout))
        }
        _ => return Err(Illegal { from, input }),
    };
    Ok(edge)
}

#[cfg(test)]
mod tests {
    use super::{TaskInput, next_state};
    use daimyo_types::task::{FailureReason, TaskState};

    /// Every edge the §8.1 diagram draws, plus the failure reasons it implies.
    fn legal_edges() -> Vec<(TaskState, TaskInput, TaskState, Option<FailureReason>)> {
        let mut edges = vec![
            (
                TaskState::Pending,
                TaskInput::Admit,
                TaskState::Admitted,
                None,
            ),
            (
                TaskState::Admitted,
                TaskInput::Launched,
                TaskState::Starting,
                None,
            ),
            (
                TaskState::Starting,
                TaskInput::StartFailed,
                TaskState::Failed,
                Some(FailureReason::Start),
            ),
            (
                TaskState::Starting,
                TaskInput::AgentFailed,
                TaskState::Failed,
                Some(FailureReason::AgentError),
            ),
            (
                TaskState::Starting,
                TaskInput::Streamed,
                TaskState::Running,
                None,
            ),
            (
                TaskState::Running,
                TaskInput::Result { valid: true },
                TaskState::Succeeded,
                None,
            ),
            (
                TaskState::Running,
                TaskInput::Result { valid: false },
                TaskState::Failed,
                Some(FailureReason::Schema),
            ),
            (
                TaskState::Running,
                TaskInput::Blocked,
                TaskState::NeedsReview,
                None,
            ),
            (
                TaskState::Running,
                TaskInput::AgentFailed,
                TaskState::Failed,
                Some(FailureReason::AgentError),
            ),
            (
                TaskState::Running,
                TaskInput::LimitExceeded,
                TaskState::Failed,
                Some(FailureReason::Limits),
            ),
            (
                TaskState::Admitted,
                TaskInput::BudgetExceeded,
                TaskState::Failed,
                Some(FailureReason::Budget),
            ),
            (
                TaskState::Running,
                TaskInput::BudgetExceeded,
                TaskState::Failed,
                Some(FailureReason::Budget),
            ),
            (
                TaskState::Running,
                TaskInput::PodGone,
                TaskState::Lost,
                Some(FailureReason::Lost),
            ),
            (
                TaskState::Running,
                TaskInput::Cancel { deadline: false },
                TaskState::Canceling,
                None,
            ),
            (
                TaskState::Running,
                TaskInput::Cancel { deadline: true },
                TaskState::Canceling,
                Some(FailureReason::Timeout),
            ),
            (
                TaskState::Canceling,
                TaskInput::CancelDone { deadline: false },
                TaskState::Canceled,
                Some(FailureReason::Canceled),
            ),
            (
                TaskState::Canceling,
                TaskInput::CancelDone { deadline: true },
                TaskState::TimedOut,
                Some(FailureReason::Timeout),
            ),
            (
                TaskState::Pending,
                TaskInput::Cancel { deadline: false },
                TaskState::Canceled,
                Some(FailureReason::Canceled),
            ),
            (
                TaskState::Admitted,
                TaskInput::Cancel { deadline: false },
                TaskState::Canceled,
                Some(FailureReason::Canceled),
            ),
            (
                TaskState::Starting,
                TaskInput::Cancel { deadline: false },
                TaskState::Canceling,
                None,
            ),
            (
                TaskState::Admitted,
                TaskInput::Cancel { deadline: true },
                TaskState::TimedOut,
                Some(FailureReason::Timeout),
            ),
            (
                TaskState::Starting,
                TaskInput::Cancel { deadline: true },
                TaskState::TimedOut,
                Some(FailureReason::Timeout),
            ),
        ];
        // Admission may reject for any failure reason (§8.2, §8.6).
        edges.extend(FailureReason::ALL.into_iter().map(|reason| {
            (
                TaskState::Pending,
                TaskInput::Reject(reason),
                TaskState::Rejected,
                Some(reason),
            )
        }));
        edges
    }

    #[test]
    fn the_diagram_edges_are_exactly_the_legal_ones() {
        fn rank(state: TaskState) -> u8 {
            TaskState::ALL
                .iter()
                .position(|candidate| *candidate == state)
                .expect("state is one of ALL") as u8
        }
        fn input_rank(input: TaskInput) -> u8 {
            all_inputs()
                .iter()
                .position(|candidate| *candidate == input)
                .expect("input is one of the variants") as u8
        }
        let mut edges = legal_edges();
        edges.sort_by_key(|(from, input, ..)| (rank(*from), input_rank(*input)));

        let mut seen = Vec::new();
        for from in TaskState::ALL {
            for input in all_inputs() {
                match next_state(from, input) {
                    Ok((to, reason)) => seen.push((from, input, to, reason)),
                    Err(illegal) => {
                        assert_eq!(illegal.from, from);
                    }
                }
            }
        }
        assert_eq!(seen, edges, "the legal edges drifted from the §8.1 diagram");
    }

    #[test]
    fn terminal_states_absorb_every_input() {
        for from in TaskState::ALL
            .into_iter()
            .filter(|state| state.is_terminal())
        {
            for input in all_inputs() {
                assert!(
                    next_state(from, input).is_err(),
                    "{from} must not move on {input:?}"
                );
            }
        }
    }

    mod proptests {
        use super::{TaskInput, all_inputs, legal_edges, next_state};
        use daimyo_types::task::{FailureReason, TaskState};
        use proptest::prelude::*;

        /// Any task input, including every rejection reason.
        fn any_input() -> impl Strategy<Value = TaskInput> {
            prop_oneof![
                Just(TaskInput::Admit),
                Just(TaskInput::Launched),
                Just(TaskInput::StartFailed),
                Just(TaskInput::Streamed),
                any::<bool>().prop_map(|valid| TaskInput::Result { valid }),
                Just(TaskInput::Blocked),
                Just(TaskInput::AgentFailed),
                any::<bool>().prop_map(|deadline| TaskInput::Cancel { deadline }),
                any::<bool>().prop_map(|deadline| TaskInput::CancelDone { deadline }),
                Just(TaskInput::PodGone),
                Just(TaskInput::LimitExceeded),
                Just(TaskInput::BudgetExceeded),
                prop::sample::select(FailureReason::ALL.to_vec()).prop_map(TaskInput::Reject),
            ]
        }

        proptest! {
            /// A random walk only ever takes an edge the diagram draws.
            #[test]
            fn random_walks_stay_on_the_diagram(inputs in prop::collection::vec(any_input(), 0..64)) {
                let edges = legal_edges();
                let mut state = TaskState::Pending;
                for input in inputs {
                    if state.is_terminal() {
                        prop_assert!(next_state(state, input).is_err(), "{state} is terminal and must absorb");
                        continue;
                    }
                    match next_state(state, input) {
                        Ok((to, reason)) => {
                            prop_assert!(
                                edges.iter().any(|(from, edge, to_expected, reason_expected)| {
                                    *from == state && *edge == input && *to_expected == to && *reason_expected == reason
                                }),
                                "{state} --{input:?}--> {to} is not a §8.1 edge"
                            );
                            state = to;
                        }
                        Err(illegal) => {
                            prop_assert_eq!(illegal.from, state);
                            prop_assert_eq!(illegal.input, input);
                        }
                    }
                }
            }

            /// Terminal states are absorbing for every input, not just sampled ones.
            #[test]
            fn terminal_states_absorb(seed in any::<u64>()) {
                let _ = seed;
                for state in TaskState::ALL.into_iter().filter(|state| state.is_terminal()) {
                    for input in all_inputs() {
                        prop_assert!(next_state(state, input).is_err());
                    }
                }
            }

            /// The walk never moves backwards: the only flat edge is the
            /// `running` self-loop that carries progress events.
            #[test]
            fn the_walk_never_moves_backwards(inputs in prop::collection::vec(any_input(), 1..64)) {
                fn rank(state: TaskState) -> u8 {
                    match state {
                        TaskState::Pending => 0,
                        TaskState::Admitted => 1,
                        TaskState::Starting => 2,
                        TaskState::Running => 3,
                        TaskState::Canceling => 4,
                        _ => 5,
                    }
                }
                let mut state = TaskState::Pending;
                for input in inputs {
                    if let Ok((to, _)) = next_state(state, input) {
                        prop_assert!(
                            rank(to) >= rank(state),
                            "{state} --{input:?}--> {to} moves backwards"
                        );
                        state = to;
                    }
                }
            }
        }
    }

    /// Every `TaskInput` variant, with both boolean shapes where it has one.
    fn all_inputs() -> Vec<TaskInput> {
        let mut inputs = vec![
            TaskInput::Admit,
            TaskInput::Launched,
            TaskInput::StartFailed,
            TaskInput::Streamed,
            TaskInput::Result { valid: true },
            TaskInput::Result { valid: false },
            TaskInput::Blocked,
            TaskInput::AgentFailed,
            TaskInput::PodGone,
            TaskInput::LimitExceeded,
            TaskInput::BudgetExceeded,
            TaskInput::Cancel { deadline: false },
            TaskInput::Cancel { deadline: true },
            TaskInput::CancelDone { deadline: false },
            TaskInput::CancelDone { deadline: true },
        ];
        for reason in FailureReason::ALL {
            inputs.push(TaskInput::Reject(reason));
        }
        inputs
    }
}
