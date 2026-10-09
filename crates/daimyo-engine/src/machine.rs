//! The pure run state machine (§8.1).
//!
//! [`next_state`] is the only place the legal edges live: every transition the
//! engine persists goes through it, and the tests exhaust it with `proptest`.

use daimyo_types::run::{FailureReason, RunState};

/// What happened to a run, as the state machine sees it (§8.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunInput {
    /// Admission passed: authz, schema, idempotency, quota and budget all held.
    Admit,
    /// Admission rejected the run for a quota or budget reason.
    Reject(FailureReason),
    /// The grants were minted and the backend accepted the launch.
    Launched,
    /// The backend failed to start the run.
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
        /// Whether the run's deadline, rather than a caller, triggered it.
        deadline: bool,
    },
    /// The cancellation finished; `deadline` selects `timed_out` over `canceled`.
    CancelDone {
        /// Whether the cancellation was deadline-triggered.
        deadline: bool,
    },
    /// The backend instance is gone and no terminal event was recorded.
    PodGone,
    /// A run exceeded an output cap (§8.5).
    LimitExceeded,
    /// The run spent past its budget.
    BudgetExceeded,
}

/// A `(from, input)` pair the §8.1 diagram does not contain.
#[derive(Debug, thiserror::Error)]
#[error("no transition from {from} on {input:?}")]
pub struct Illegal {
    /// The state the run was in.
    pub from: RunState,
    /// The input that does not apply there.
    pub input: RunInput,
}

/// The next state and failure reason for one edge of the §8.1 diagram.
///
/// `Err(Illegal)` for every pair the diagram does not draw. Terminal states
/// absorb nothing: they have no outgoing edge at all.
pub fn next_state(
    from: RunState,
    input: RunInput,
) -> Result<(RunState, Option<FailureReason>), Illegal> {
    use RunInput::{
        Admit, AgentFailed, Blocked, BudgetExceeded, Cancel, CancelDone, Launched, LimitExceeded,
        PodGone, Reject, Result, StartFailed, Streamed,
    };
    let edge = match (from, input) {
        (RunState::Pending, Admit) => (RunState::Admitted, None),
        (RunState::Pending, Reject(reason)) => (RunState::Rejected, Some(reason)),
        (RunState::Admitted, Launched) => (RunState::Starting, None),
        (RunState::Starting, StartFailed) => (RunState::Failed, Some(FailureReason::Start)),
        (RunState::Starting, Streamed) => (RunState::Running, None),
        (RunState::Running, Result { valid: true }) => (RunState::Succeeded, None),
        (RunState::Running, Result { valid: false }) => {
            (RunState::Failed, Some(FailureReason::Schema))
        }
        (RunState::Running, Blocked) => (RunState::NeedsReview, None),
        (RunState::Running, AgentFailed) => (RunState::Failed, Some(FailureReason::AgentError)),
        (RunState::Running, LimitExceeded) => (RunState::Failed, Some(FailureReason::Limits)),
        (RunState::Running, BudgetExceeded) => (RunState::Failed, Some(FailureReason::Budget)),
        (RunState::Running, PodGone) => (RunState::Lost, Some(FailureReason::Lost)),
        (RunState::Running, Cancel { deadline: false }) => (RunState::Canceling, None),
        (RunState::Running, Cancel { deadline: true }) => {
            (RunState::Canceling, Some(FailureReason::Timeout))
        }
        (RunState::Canceling, CancelDone { deadline: false }) => {
            (RunState::Canceled, Some(FailureReason::Canceled))
        }
        (RunState::Canceling, CancelDone { deadline: true }) => {
            (RunState::TimedOut, Some(FailureReason::Timeout))
        }
        _ => return Err(Illegal { from, input }),
    };
    Ok(edge)
}

#[cfg(test)]
mod tests {
    use super::{RunInput, next_state};
    use daimyo_types::run::{FailureReason, RunState};

    /// Every edge the §8.1 diagram draws, plus the failure reasons it implies.
    fn legal_edges() -> Vec<(RunState, RunInput, RunState, Option<FailureReason>)> {
        let mut edges = vec![
            (RunState::Pending, RunInput::Admit, RunState::Admitted, None),
            (
                RunState::Admitted,
                RunInput::Launched,
                RunState::Starting,
                None,
            ),
            (
                RunState::Starting,
                RunInput::StartFailed,
                RunState::Failed,
                Some(FailureReason::Start),
            ),
            (
                RunState::Starting,
                RunInput::Streamed,
                RunState::Running,
                None,
            ),
            (
                RunState::Running,
                RunInput::Result { valid: true },
                RunState::Succeeded,
                None,
            ),
            (
                RunState::Running,
                RunInput::Result { valid: false },
                RunState::Failed,
                Some(FailureReason::Schema),
            ),
            (
                RunState::Running,
                RunInput::Blocked,
                RunState::NeedsReview,
                None,
            ),
            (
                RunState::Running,
                RunInput::AgentFailed,
                RunState::Failed,
                Some(FailureReason::AgentError),
            ),
            (
                RunState::Running,
                RunInput::LimitExceeded,
                RunState::Failed,
                Some(FailureReason::Limits),
            ),
            (
                RunState::Running,
                RunInput::BudgetExceeded,
                RunState::Failed,
                Some(FailureReason::Budget),
            ),
            (
                RunState::Running,
                RunInput::PodGone,
                RunState::Lost,
                Some(FailureReason::Lost),
            ),
            (
                RunState::Running,
                RunInput::Cancel { deadline: false },
                RunState::Canceling,
                None,
            ),
            (
                RunState::Running,
                RunInput::Cancel { deadline: true },
                RunState::Canceling,
                Some(FailureReason::Timeout),
            ),
            (
                RunState::Canceling,
                RunInput::CancelDone { deadline: false },
                RunState::Canceled,
                Some(FailureReason::Canceled),
            ),
            (
                RunState::Canceling,
                RunInput::CancelDone { deadline: true },
                RunState::TimedOut,
                Some(FailureReason::Timeout),
            ),
        ];
        // Admission may reject for any failure reason (§8.2, §8.6).
        edges.extend(FailureReason::ALL.into_iter().map(|reason| {
            (
                RunState::Pending,
                RunInput::Reject(reason),
                RunState::Rejected,
                Some(reason),
            )
        }));
        edges
    }

    #[test]
    fn the_diagram_edges_are_exactly_the_legal_ones() {
        fn rank(state: RunState) -> u8 {
            RunState::ALL
                .iter()
                .position(|candidate| *candidate == state)
                .expect("state is one of ALL") as u8
        }
        fn input_rank(input: RunInput) -> u8 {
            all_inputs()
                .iter()
                .position(|candidate| *candidate == input)
                .expect("input is one of the variants") as u8
        }
        let mut edges = legal_edges();
        edges.sort_by_key(|(from, input, ..)| (rank(*from), input_rank(*input)));

        let mut seen = Vec::new();
        for from in RunState::ALL {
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
        for from in RunState::ALL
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
        use super::{RunInput, all_inputs, legal_edges, next_state};
        use daimyo_types::run::{FailureReason, RunState};
        use proptest::prelude::*;

        /// Any run input, including every rejection reason.
        fn any_input() -> impl Strategy<Value = RunInput> {
            prop_oneof![
                Just(RunInput::Admit),
                Just(RunInput::Launched),
                Just(RunInput::StartFailed),
                Just(RunInput::Streamed),
                any::<bool>().prop_map(|valid| RunInput::Result { valid }),
                Just(RunInput::Blocked),
                Just(RunInput::AgentFailed),
                any::<bool>().prop_map(|deadline| RunInput::Cancel { deadline }),
                any::<bool>().prop_map(|deadline| RunInput::CancelDone { deadline }),
                Just(RunInput::PodGone),
                Just(RunInput::LimitExceeded),
                Just(RunInput::BudgetExceeded),
                prop::sample::select(FailureReason::ALL.to_vec()).prop_map(RunInput::Reject),
            ]
        }

        proptest! {
            /// A random walk only ever takes an edge the diagram draws.
            #[test]
            fn random_walks_stay_on_the_diagram(inputs in prop::collection::vec(any_input(), 0..64)) {
                let edges = legal_edges();
                let mut state = RunState::Pending;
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
                for state in RunState::ALL.into_iter().filter(|state| state.is_terminal()) {
                    for input in all_inputs() {
                        prop_assert!(next_state(state, input).is_err());
                    }
                }
            }

            /// The walk never moves backwards: the only flat edge is the
            /// `running` self-loop that carries progress events.
            #[test]
            fn the_walk_never_moves_backwards(inputs in prop::collection::vec(any_input(), 1..64)) {
                fn rank(state: RunState) -> u8 {
                    match state {
                        RunState::Pending => 0,
                        RunState::Admitted => 1,
                        RunState::Starting => 2,
                        RunState::Running => 3,
                        RunState::Canceling => 4,
                        _ => 5,
                    }
                }
                let mut state = RunState::Pending;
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

    /// Every `RunInput` variant, with both boolean shapes where it has one.
    fn all_inputs() -> Vec<RunInput> {
        let mut inputs = vec![
            RunInput::Admit,
            RunInput::Launched,
            RunInput::StartFailed,
            RunInput::Streamed,
            RunInput::Result { valid: true },
            RunInput::Result { valid: false },
            RunInput::Blocked,
            RunInput::AgentFailed,
            RunInput::PodGone,
            RunInput::LimitExceeded,
            RunInput::BudgetExceeded,
            RunInput::Cancel { deadline: false },
            RunInput::Cancel { deadline: true },
            RunInput::CancelDone { deadline: false },
            RunInput::CancelDone { deadline: true },
        ];
        for reason in FailureReason::ALL {
            inputs.push(RunInput::Reject(reason));
        }
        inputs
    }
}
