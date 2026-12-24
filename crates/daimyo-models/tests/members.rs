//! Workflow swarm members against their swarm's close (INV-BOARD-8), as
//! `daimyo-workflow/src/board_members.rs` runs them: the dispatcher starts a
//! run for each open item assigned to a member (`dispatchable`, deciding by
//! the kernel's `member::starts_run`) and cancels the active runs that
//! `member::cancels_run` selects (`canceled_runs`); a run's end settles its
//! item (the `board_member_run_settlement` trigger). The owner may cancel an
//! item while the swarm is open; the swarm closes once, by its owner or
//! because its machine completed (`claim_completed`, which waits for the runs
//! that `member::delays_completion` names).
//!
//! On HEAD the dispatcher ignored the swarm: it started runs for items of a
//! closed swarm, and a close cancelled no member's run, so a member could
//! not tie its runs to the swarm's lifetime.
//!
//! Bounds: one `abandon` member and one `cancel` member; three items (two
//! for the first, one for the second); one close.

mod common;

use daimyo_kernel::board::Status;
use daimyo_kernel::member::{ClosePolicy, cancels_run, delays_completion, starts_run};
use stateright::{Model, Property};

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Run {
    None,
    Active,
    Canceled,
    Finished,
}

/// Each item's member policy.
const POLICY: [ClosePolicy; 3] = [
    ClosePolicy::Abandon,
    ClosePolicy::Abandon,
    ClosePolicy::Cancel,
];

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct State {
    swarm_open: bool,
    status: [Status; 3],
    run: [Run; 3],
    /// Ghost: the owner cancelled the item explicitly.
    explicit: [bool; 3],
    /// Ghost: a run started after the swarm closed.
    late_start: bool,
    /// Ghost: a completed machine closed the swarm over work whose run was to
    /// outlive it.
    dropped: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum Action {
    Dispatch(usize),
    /// The dispatcher cancels a selected run; the run's end settles the
    /// item `canceled`.
    CancelRun(usize),
    /// A run finishes on its own and settles its item `done`.
    Finish(usize),
    /// The owner cancels an item (only while the swarm is open).
    CancelItem(usize),
    Close,
    /// The swarm closes because its machine completed.
    Complete,
}

struct Members {
    head: bool,
}

impl Members {
    fn starts(&self, s: &State, i: usize) -> bool {
        let open = self.head || s.swarm_open;
        starts_run(s.status[i], s.run[i] != Run::None, open)
    }

    fn cancels(&self, s: &State, i: usize) -> bool {
        let open = self.head || s.swarm_open;
        s.run[i] == Run::Active && cancels_run(s.status[i], open, POLICY[i])
    }

    /// Nothing left for the dispatcher (it runs fairly, so it gets here).
    fn dispatcher_idle(&self, s: &State) -> bool {
        (0..3).all(|i| !self.starts(s, i) && !self.cancels(s, i))
    }
}

impl Model for Members {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            swarm_open: true,
            status: [Status::Open; 3],
            run: [Run::None; 3],
            explicit: [false; 3],
            late_start: false,
            dropped: false,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        for i in 0..3 {
            if self.starts(s, i) {
                out.push(Action::Dispatch(i));
            }
            if self.cancels(s, i) {
                out.push(Action::CancelRun(i));
            }
            if s.run[i] == Run::Active {
                out.push(Action::Finish(i));
            }
            if s.swarm_open && matches!(s.status[i], Status::Open | Status::InProgress) {
                out.push(Action::CancelItem(i));
            }
        }
        if s.swarm_open {
            out.push(Action::Close);
            if self.head
                || (0..3).all(|i| !delays_completion(s.status[i], s.run[i] != Run::None, POLICY[i]))
            {
                out.push(Action::Complete);
            }
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::Dispatch(i) => {
                n.run[i] = Run::Active;
                n.status[i] = Status::InProgress;
                n.late_start |= !s.swarm_open;
            }
            Action::CancelRun(i) => {
                n.run[i] = Run::Canceled;
                if !s.status[i].is_settled() {
                    n.status[i] = Status::Canceled;
                }
            }
            Action::Finish(i) => {
                n.run[i] = Run::Finished;
                if !s.status[i].is_settled() {
                    n.status[i] = Status::Done;
                }
            }
            Action::CancelItem(i) => {
                n.explicit[i] = true;
                n.status[i] = if s.status[i] == Status::InProgress {
                    Status::CancelRequested
                } else {
                    Status::Canceled
                };
            }
            Action::Close => n.swarm_open = false,
            Action::Complete => {
                n.swarm_open = false;
                n.dropped = (0..3)
                    .any(|i| POLICY[i] == ClosePolicy::Abandon && s.status[i] == Status::Open);
            }
        }
        (n != *s).then_some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("a closed swarm starts no run", |_: &Members, s: &State| {
                !s.late_start
            }),
            Property::always(
                "a completed swarm leaves no abandoned run unstarted",
                |_: &Members, s: &State| !s.dropped,
            ),
            // Ownership: only an explicit cancel ends an abandoned run early.
            Property::always(
                "a close never cancels an abandoned run",
                |_: &Members, s: &State| {
                    (0..3).all(|i| {
                        POLICY[i] != ClosePolicy::Abandon
                            || s.run[i] != Run::Canceled
                            || s.explicit[i]
                    })
                },
            ),
            // With the dispatcher caught up, a closed swarm has no running
            // run of a `cancel` member.
            Property::always(
                "no cancel member's run outlives its swarm",
                |m: &Members, s: &State| {
                    s.swarm_open
                        || !m.dispatcher_idle(s)
                        || (0..3)
                            .all(|i| POLICY[i] != ClosePolicy::Cancel || s.run[i] != Run::Active)
                },
            ),
            // An explicit cancel always reaches the run, whatever the policy.
            Property::always(
                "an explicit cancel reaches the run",
                |m: &Members, s: &State| {
                    !m.dispatcher_idle(s)
                        || (0..3).all(|i| !s.explicit[i] || s.run[i] != Run::Active)
                },
            ),
            Property::sometimes(
                "an abandoned run finishes after the close",
                |_: &Members, s: &State| {
                    !s.swarm_open && s.run[0] == Run::Finished && s.status[0] == Status::Done
                },
            ),
            // (HEAD never cancels on a close; there the example is waived.)
            Property::sometimes(
                "the close cancels a cancel member's run",
                |m: &Members, s: &State| {
                    m.head || (!s.swarm_open && s.run[2] == Run::Canceled && !s.explicit[2])
                },
            ),
        ]
    }
}

#[test]
fn member_runs_follow_their_swarm_close_policy() {
    common::verify("members", Members { head: false });
}

#[test]
fn the_head_dispatcher_ignored_the_swarm_close() {
    let e = common::explore("members-head", Members { head: true });
    let mut found = e.violated.clone();
    found.sort_unstable();
    assert_eq!(
        found,
        [
            "a closed swarm starts no run",
            "a completed swarm leaves no abandoned run unstarted",
            "no cancel member's run outlives its swarm"
        ]
    );
}
