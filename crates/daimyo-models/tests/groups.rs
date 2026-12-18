//! The board's group barrier (INV-BOARD-11) as the store runs it: each
//! transaction that settles a grouped item runs `board_group_settle` at
//! commit, which locks the swarm machine's row, reads the group, and, if
//! `daimyo_kernel::fanout::group_outcome` says it settled and no earlier
//! announcement holds the group's dedupe key, puts `board/group_settled`
//! in the inbox. Under READ COMMITTED a read sees only committed items
//! (and its own).
//!
//! Variants: `Fixed`; `ReadFirst` (the group read before the lock: two
//! transactions settling the last two items each miss the other's
//! uncommitted settlement, and the barrier is never announced);
//! `NoDedupe` (every settling transaction that sees the group settled
//! announces it again).
//!
//! Bounds: one group of three items, each settled `done` or `failed` by
//! its own transaction.

mod common;

use daimyo_kernel::board::Status;
use daimyo_kernel::fanout::{GroupOutcome, group_outcome};
use stateright::{Model, Property};

const N: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Variant {
    Fixed,
    ReadFirst,
    NoDedupe,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Tx {
    Idle,
    /// The item's settlement is written, uncommitted.
    Written(Status),
    /// The commit-time trigger has run its first step: the lock (`Fixed`)
    /// or the read (`ReadFirst`), carrying what the read decided.
    Half(Status, Option<GroupOutcome>),
    /// Both steps ran: the lock is held and the decision made.
    Decided(Status, Option<GroupOutcome>),
    Committed,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct State {
    items: [Status; N],
    tx: [Tx; N],
    lock: Option<usize>,
    announced: u8,
    first: Option<GroupOutcome>,
}

#[derive(Clone, Debug, PartialEq)]
enum Action {
    Settle(usize, Status),
    First(usize),
    Second(usize),
    Commit(usize),
}

struct Groups {
    v: Variant,
}

impl Groups {
    /// What transaction `i`'s read of the group decides.
    fn read(s: &State, i: usize, mine: Status) -> Option<GroupOutcome> {
        let mut seen = s.items;
        seen[i] = mine;
        group_outcome(seen)
    }

    fn quiescent(s: &State) -> bool {
        s.tx.iter().all(|t| matches!(t, Tx::Idle | Tx::Committed))
    }
}

impl Model for Groups {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            items: [Status::InProgress; N],
            tx: [Tx::Idle; N],
            lock: None,
            announced: 0,
            first: None,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        for i in 0..N {
            match s.tx[i] {
                Tx::Idle => {
                    out.push(Action::Settle(i, Status::Done));
                    out.push(Action::Settle(i, Status::Failed));
                }
                Tx::Written(_) if self.v == Variant::ReadFirst || s.lock.is_none() => {
                    out.push(Action::First(i));
                }
                Tx::Half(..) if self.v != Variant::ReadFirst || s.lock.is_none() => {
                    out.push(Action::Second(i));
                }
                Tx::Decided(..) => out.push(Action::Commit(i)),
                _ => {}
            }
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::Settle(i, st) => n.tx[i] = Tx::Written(st),
            Action::First(i) => {
                let Tx::Written(st) = s.tx[i] else {
                    return None;
                };
                if self.v == Variant::ReadFirst {
                    n.tx[i] = Tx::Half(st, Self::read(s, i, st));
                } else {
                    n.lock = Some(i);
                    n.tx[i] = Tx::Half(st, None);
                }
            }
            Action::Second(i) => {
                let Tx::Half(st, early) = s.tx[i] else {
                    return None;
                };
                let decided = if self.v == Variant::ReadFirst {
                    n.lock = Some(i);
                    early
                } else {
                    Self::read(s, i, st)
                };
                n.tx[i] = Tx::Decided(st, decided);
            }
            Action::Commit(i) => {
                let Tx::Decided(st, decided) = s.tx[i] else {
                    return None;
                };
                n.items[i] = st;
                // The dedupe probe runs under the lock, so it sees every
                // earlier holder's announcement.
                let dedupe = self.v != Variant::NoDedupe && s.announced > 0;
                if let Some(o) = decided
                    && !dedupe
                {
                    n.announced += 1;
                    n.first.get_or_insert(o);
                }
                n.tx[i] = Tx::Committed;
                n.lock = None;
            }
        }
        Some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("a settled group is announced", |_: &Groups, s: &State| {
                !Groups::quiescent(s) || group_outcome(s.items).is_none() || s.announced > 0
            }),
            Property::always(
                "a group is announced at most once",
                |_: &Groups, s: &State| s.announced <= 1,
            ),
            Property::always(
                "the announced outcome is the group's",
                |_: &Groups, s: &State| {
                    !Groups::quiescent(s)
                        || s.tx.contains(&Tx::Idle)
                        || s.first == group_outcome(s.items)
                },
            ),
            Property::sometimes(
                "a failure settles the group early",
                |_: &Groups, s: &State| {
                    s.first == Some(GroupOutcome::Failed) && s.items.contains(&Status::InProgress)
                },
            ),
            Property::sometimes(
                "every item done is announced done",
                |_: &Groups, s: &State| s.first == Some(GroupOutcome::Done),
            ),
        ]
    }
}

#[test]
fn a_group_barrier_is_announced_exactly_once() {
    common::verify("groups", Groups { v: Variant::Fixed });
}

fn violated(name: &str, v: Variant) -> Vec<&'static str> {
    let mut found = common::explore(name, Groups { v }).violated;
    found.sort_unstable();
    found
}

#[test]
fn reading_the_group_before_the_lock_loses_the_barrier() {
    assert_eq!(
        violated("groups-read-first", Variant::ReadFirst),
        [
            "a settled group is announced",
            "the announced outcome is the group's"
        ]
    );
}

#[test]
fn without_the_dedupe_key_a_group_is_announced_again() {
    assert_eq!(
        violated("groups-no-dedupe", Variant::NoDedupe),
        ["a group is announced at most once"]
    );
}
