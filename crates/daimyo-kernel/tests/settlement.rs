//! INV-BOARD-1..5 and INV-INBOX-7, 8: the task and board settlement
//! machines and edge selection, exhausted or sampled over every input.

use daimyo_kernel::board::{self, EVENTS, Status, Update};
use daimyo_kernel::edges::{OverBudget, budgeted, first_passing};
use daimyo_kernel::task::{self, Input, State};
use proptest::prelude::*;

fn task_input() -> impl Strategy<Value = Input> {
    prop_oneof![
        Just(Input::Admit),
        Just(Input::Reject),
        Just(Input::Launched),
        Just(Input::StartFailed),
        Just(Input::Streamed),
        any::<bool>().prop_map(|valid| Input::Result { valid }),
        Just(Input::Blocked),
        Just(Input::AgentFailed),
        any::<bool>().prop_map(|deadline| Input::Cancel { deadline }),
        any::<bool>().prop_map(|deadline| Input::CancelDone { deadline }),
        Just(Input::PodGone),
        Just(Input::LimitExceeded),
        Just(Input::BudgetExceeded),
    ]
}

fn status() -> impl Strategy<Value = Status> {
    prop::sample::select(Status::ALL.to_vec())
}

proptest! {
    /// INV-BOARD-5: terminal task states absorb nothing; a run of inputs
    /// from `Pending` only ever takes drawn edges and, once terminal, stays.
    #[test]
    fn task_runs_follow_the_diagram(inputs in prop::collection::vec(task_input(), 0..12)) {
        let mut state = State::Pending;
        for input in inputs {
            match task::next(state, input) {
                Ok((to, _)) => {
                    prop_assert!(!state.is_terminal());
                    prop_assert_ne!(to, state, "every edge moves");
                    state = to;
                }
                Err(e) => prop_assert_eq!(e.from, state),
            }
        }
        for s in State::ALL {
            if s.is_terminal() {
                prop_assert!(task::next(s, Input::Admit).is_err());
            }
        }
    }

    /// INV-BOARD-1: a settled item absorbs every update and every event.
    #[test]
    fn settled_items_are_immutable(
        from in status(), to in status(),
        lease_active: bool, by_owner: bool, by_assignee: bool, reassigns: bool, sets_result: bool,
    ) {
        let u = Update { from, to, lease_active, by_owner, by_assignee, reassigns, sets_result };
        if from.is_settled() && board::update(&u).is_ok() {
            prop_assert_eq!(to, from);
            prop_assert!(!sets_result);
        }
        if from.is_settled() {
            for e in EVENTS {
                prop_assert_eq!(board::next(from, e), None);
            }
            prop_assert!(Status::ALL.iter().all(|&t| !board::legal(from, t) || t == from));
        }
    }

    /// INV-BOARD-2: under an active lease only the owner or the assignee
    /// changes an item, and no caller enters `CancelRequested`.
    #[test]
    fn leases_and_reserved_status_hold(
        from in status(), to in status(),
        lease_active: bool, by_owner: bool, by_assignee: bool, reassigns: bool, sets_result: bool,
    ) {
        let u = Update { from, to, lease_active, by_owner, by_assignee, reassigns, sets_result };
        if board::update(&u).is_ok() {
            prop_assert!(!lease_active || by_owner || by_assignee);
            prop_assert_ne!(to, Status::CancelRequested);
            if from == Status::CancelRequested {
                prop_assert!(matches!(to, Status::Done | Status::Canceled) && !reassigns);
            }
        }
    }
}

/// INV-BOARD-3, 4: the engine's settlements, exhaustively.
#[test]
fn engine_settlements_follow_the_rules() {
    use board::{Event, RunEnd};
    for s in Status::ALL {
        let stopped = |attempts_left| board::next(s, Event::Stopped { attempts_left });
        if matches!(s, Status::Open | Status::InProgress) {
            assert_eq!(
                stopped(true),
                Some(Status::Open),
                "retry while attempts remain"
            );
            assert_eq!(
                stopped(false),
                Some(Status::Failed),
                "exhaustion is terminal"
            );
        }
        if s == Status::InProgress {
            assert_eq!(
                board::next(s, Event::Cancel { wait: true }),
                Some(Status::CancelRequested),
                "cooperative cancel waits for the worker"
            );
        }
        if s == Status::CancelRequested {
            assert_eq!(board::next(s, Event::CancelSettled), Some(Status::Canceled));
            assert_eq!(
                board::next(s, Event::Cancel { wait: true }),
                None,
                "a waiting cancel is not repeated"
            );
        }
        // An item nobody works on cancels at once, cooperative or not.
        if matches!(s, Status::Open | Status::Blocked) {
            assert_eq!(
                board::next(s, Event::Cancel { wait: true }),
                Some(Status::Canceled)
            );
            assert_eq!(
                board::next(s, Event::Cancel { wait: false }),
                Some(Status::Canceled)
            );
        }
        if !s.is_settled() {
            assert_eq!(
                board::next(s, Event::RunEnded(RunEnd::Succeeded)),
                Some(Status::Done)
            );
            assert_eq!(
                board::next(s, Event::RunEnded(RunEnd::TimedOut)),
                Some(Status::Failed)
            );
        }
    }
}

proptest! {
    /// INV-INBOX-7: the first passing guard wins; absent guards pass; an
    /// error stops the scan at that guard.
    #[test]
    fn the_first_passing_guard_wins(guards in prop::collection::vec(prop::option::of(prop_oneof![Just(Ok(true)), Just(Ok(false)), Just(Err(()))]), 0..8)) {
        let mut evaluated = Vec::new();
        let chosen = first_passing(guards.iter().cloned().enumerate().map(|(i, g)| g.map(|r| (i, r))), |(i, r)| {
            evaluated.push(i);
            r
        });
        let expected = guards.iter().position(|g| matches!(g, None | Some(Ok(true)) | Some(Err(()))));
        match chosen {
            Ok(Some(i)) => {
                prop_assert_eq!(Some(i), expected);
                prop_assert!(matches!(guards[i], None | Some(Ok(true))));
            }
            Ok(None) => prop_assert_eq!(expected, None),
            Err(()) => prop_assert!(matches!(guards[expected.unwrap()], Some(Err(())))),
        }
        // Nothing after the decision point is evaluated.
        prop_assert!(evaluated.iter().all(|&i| expected.is_none_or(|e| i <= e)));
    }

    /// INV-INBOX-8: a non-terminal target is reached only within budget;
    /// over budget the machine diverts to `onLimit` or fails.
    #[test]
    fn the_transition_budget_holds(
        terminal: bool, transitions in 0u64..10, max in 0u32..10,
        on_limit in prop::option::of(prop_oneof![Just("a"), Just("b"), Just("cur")]),
    ) {
        match budgeted("cur", "b", terminal, transitions, max, on_limit) {
            Ok((target, None)) => {
                prop_assert_eq!(target, "b");
                prop_assert!(terminal || transitions < u64::from(max));
            }
            Ok((target, Some(diverted))) => {
                prop_assert_eq!(diverted, "b");
                prop_assert_eq!(Some(target), on_limit);
                prop_assert_ne!(target, "cur");
                prop_assert!(!terminal && transitions >= u64::from(max));
            }
            Err(OverBudget) => {
                prop_assert!(!terminal && transitions >= u64::from(max));
                prop_assert!(on_limit.is_none_or(|l| l == "cur"));
            }
        }
    }
}
