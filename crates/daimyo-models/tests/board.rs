//! One board item between two members and the owner (INV-BOARD-1..4), as
//! `daimyo-engine/src/swarm/mod.rs` `update_item` (CAS on `version`) and
//! `daimyo-store/src/board.rs` (`cancel_with_mode`, `end_turn`, `sweep`,
//! the `board_settle` trigger) run it.
//!
//! Caller updates are decided by the kernel's `board::update`; the engine's
//! own settlements by `board::next` and `board::retryable`. The SQL
//! statements are modelled with their `WHERE` guards, and every write goes
//! through the trigger, which freezes a recorded completion. Each status
//! change is cross-checked against the kernel's `board::legal`.
//!
//! Bounds: `max_attempts` 2; each actor makes at most two updates from a
//! version it read earlier (so stale CAS writes are explored); each member
//! runs at most two turns; turns end recoverably or not.

mod common;

use daimyo_kernel::board::{self, Event, Status, Update};
use stateright::{Model, Property};

const MAX_ATTEMPTS: u8 = 2;
const OWNER: usize = 2;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Turn {
    Idle,
    Running,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct State {
    status: Status,
    version: u8,
    assignee: Option<usize>,
    lease_live: bool,
    attempts: u8,
    completion: Option<Status>,
    /// The member whose running turn must end a cooperative cancel.
    cancel_task: Option<usize>,
    turns: [Turn; 2],
    turns_run: [u8; 2],
    /// The version each actor last read (members 0, 1; owner 2).
    read: [Option<u8>; 3],
    patches: [u8; 3],
    cancels: u8,
    /// Ghost: completions written (the trigger must keep it at one).
    completions: u8,
    /// Ghost: a status change the kernel does not call legal.
    illegal: Option<(Status, Status)>,
}

#[derive(Clone, Debug, PartialEq)]
enum Action {
    Read(usize),
    Patch(usize, Status),
    TurnStart(usize),
    TurnEnd(usize, bool),
    Lapse,
    SweepExpire,
    SweepCancel,
    Cancel(bool),
}

struct Board;

impl Board {
    /// A write through the `board_settle` trigger: a recorded completion
    /// freezes the status; settling records one.
    fn write(n: &mut State, to: Status) {
        if n.completion.is_some() {
            return;
        }
        if !board::legal(n.status, to) && n.illegal.is_none() {
            n.illegal = Some((n.status, to));
        }
        n.status = to;
        if to.is_settled() {
            n.completion = Some(to);
            n.completions += 1;
            n.lease_live = false;
        }
        n.version += 1;
    }

    /// `settle`: retry a recoverable stop while attempts remain, else fail.
    fn settle(n: &mut State, reason: &str) {
        let left = n.attempts + 1 < MAX_ATTEMPTS;
        match board::next(n.status, board::stop_event(reason, left)) {
            Some(Status::Open) if n.completion.is_none() => {
                n.attempts += 1;
                n.lease_live = false;
                Self::write(n, Status::Open);
            }
            Some(to) => Self::write(n, to),
            None => {}
        }
    }

    fn quiet(&self, s: &State) -> bool {
        let mut a = vec![];
        self.actions(s, &mut a);
        a.is_empty()
    }
}

impl Model for Board {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            status: Status::Open,
            version: 0,
            assignee: None,
            lease_live: false,
            attempts: 0,
            completion: None,
            cancel_task: None,
            turns: [Turn::Idle; 2],
            turns_run: [0; 2],
            read: [None; 3],
            patches: [0; 3],
            cancels: 0,
            completions: 0,
            illegal: None,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        for actor in 0..3 {
            if s.patches[actor] < 2 && s.read[actor] != Some(s.version) {
                out.push(Action::Read(actor));
            }
            if s.read[actor].is_some() && s.patches[actor] < 2 {
                let targets: &[Status] = if actor == OWNER {
                    &[Status::Open, Status::Canceled]
                } else {
                    &[Status::InProgress, Status::Done, Status::Failed]
                };
                for &to in targets {
                    out.push(Action::Patch(actor, to));
                }
            }
        }
        for m in 0..2 {
            if s.turns[m] == Turn::Idle
                && s.turns_run[m] < 2
                && s.assignee == Some(m)
                && matches!(s.status, Status::InProgress | Status::Open)
            {
                out.push(Action::TurnStart(m));
            }
            if s.turns[m] == Turn::Running {
                out.push(Action::TurnEnd(m, true));
                out.push(Action::TurnEnd(m, false));
            }
        }
        // `sweep` renews the lease while the holder's turn runs.
        let holder_running = s.assignee.is_some_and(|m| s.turns[m] == Turn::Running);
        if s.status == Status::InProgress && s.lease_live && !holder_running {
            out.push(Action::Lapse);
        }
        if s.status == Status::InProgress && !s.lease_live {
            out.push(Action::SweepExpire);
        }
        if s.status == Status::CancelRequested
            && s.cancel_task.is_none_or(|m| s.turns[m] != Turn::Running)
        {
            out.push(Action::SweepCancel);
        }
        if s.cancels < 1 && s.completion.is_none() {
            out.push(Action::Cancel(true));
            out.push(Action::Cancel(false));
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::Read(actor) => n.read[actor] = Some(s.version),
            Action::Patch(actor, to) => {
                n.patches[actor] += 1;
                // CAS on the version read.
                if n.read[actor] != Some(s.version) {
                    n.read[actor] = None;
                    return Some(n);
                }
                let lease_active = s.status == Status::InProgress && s.lease_live;
                let update = Update {
                    from: s.status,
                    to,
                    lease_active,
                    by_owner: actor == OWNER,
                    by_assignee: s.assignee == Some(actor),
                    reassigns: false,
                    sets_result: false,
                };
                if board::update(&update).is_err() {
                    return Some(n);
                }
                // A member moving an unassigned or lapsed item to
                // `in_progress` claims it.
                if actor != OWNER
                    && to == Status::InProgress
                    && (s.assignee.is_none() || !lease_active)
                {
                    n.assignee = Some(actor);
                }
                n.lease_live = to == Status::InProgress;
                if s.status == Status::CancelRequested {
                    n.cancel_task = None;
                }
                Board::write(&mut n, to);
                n.read[actor] = None;
            }
            Action::TurnStart(m) => {
                n.turns[m] = Turn::Running;
                n.turns_run[m] += 1;
            }
            Action::TurnEnd(m, recoverable) => {
                n.turns[m] = Turn::Idle;
                // `end_turn`: its pending cancellation settles…
                if n.status == Status::CancelRequested
                    && n.cancel_task == Some(m)
                    && let Some(to) = board::next(n.status, Event::CancelSettled)
                {
                    Board::write(&mut n, to);
                }
                // …and an item it still holds is settled by the stop.
                if n.assignee == Some(m) && n.status == Status::InProgress {
                    Board::settle(&mut n, if recoverable { "abandoned" } else { "failed" });
                }
            }
            Action::Lapse => n.lease_live = false,
            Action::SweepExpire => Board::settle(&mut n, "lease_expired"),
            Action::SweepCancel => {
                if let Some(to) = board::next(n.status, Event::CancelSettled) {
                    Board::write(&mut n, to);
                }
            }
            Action::Cancel(wait) => {
                n.cancels += 1;
                if let Some(to) = board::next(s.status, Event::Cancel { wait }) {
                    if to == Status::CancelRequested {
                        n.cancel_task = s.assignee.filter(|m| s.turns[*m] == Turn::Running);
                        n.lease_live = false;
                    }
                    Board::write(&mut n, to);
                }
            }
        }
        (n != *s).then_some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            // INV-BOARD-1.
            Property::always(
                "a completion is written once and frozen",
                |_: &Board, s: &State| {
                    s.completions <= 1 && s.completion.is_none_or(|c| c == s.status)
                },
            ),
            // The SQL moves only along edges the kernel calls legal.
            Property::always("every status change is legal", |_: &Board, s: &State| {
                s.illegal.is_none()
            }),
            // INV-BOARD-3: attempts are bounded; an item is retried only
            // while attempts remain.
            Property::always("attempts stay below the cap", |_: &Board, s: &State| {
                s.attempts < MAX_ATTEMPTS
            }),
            // INV-BOARD-2: an `in_progress` item has its one assignee.
            Property::always("in progress means assigned", |_: &Board, s: &State| {
                s.status != Status::InProgress || s.assignee.is_some()
            }),
            // INV-BOARD-4 (liveness at quiescence): a cooperative cancel
            // always ends in `canceled`; nothing is left in progress
            // without a live lease.
            Property::always(
                "quiescence leaves no pending cancel",
                |m: &Board, s: &State| {
                    !m.quiet(s)
                        || (s.status != Status::CancelRequested
                            && !(s.status == Status::InProgress && !s.lease_live))
                },
            ),
            Property::sometimes("a cooperative cancel completes", |_: &Board, s: &State| {
                s.completion == Some(Status::Canceled) && s.cancels == 1
            }),
            Property::sometimes("an expired lease is retried", |_: &Board, s: &State| {
                s.attempts == 1 && s.status == Status::Open
            }),
            Property::sometimes("a member finishes the item", |_: &Board, s: &State| {
                s.completion == Some(Status::Done)
            }),
        ]
    }
}

#[test]
fn the_board_protocol_holds() {
    common::verify("board", Board);
}
