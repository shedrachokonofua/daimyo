//! Places of agent turns in a lease group (INV-LEASE-6, 8..10), as
//! `daimyo-store/src/lease_groups.rs` and the loops around it run them. Who
//! gets a free place is the kernel's `places`.
//!
//! Transactions, each one atomic step:
//!
//! - a turn asks: its row goes in as waiting and the group is filled, under
//!   the group's lock. Asking again changes nothing;
//! - a turn ends or is cancelled: its row goes, without the group's lock,
//!   and the filler is told. The message may be lost;
//! - a turn calls an agent, or stops for a person: it no longer counts;
//! - the filler: on a message, or on its backstop.
//!
//! Bounds: a group of one that may grow to two and shrink back; `a` (priority 3)
//! calls the agent `c`, which inherits its priority, key and age; `b`
//! (priority 3) shares `a`'s key and may stop once for a person; `d`
//! (priority 1) comes at any time. One supervisor crash, one cancel, one lost
//! message, and time that passes three times; who waits twice is overdue.

mod common;

use std::collections::BTreeMap;

use daimyo_kernel::lease::{Rules, Waiter, places};
use stateright::{Model, Property};

const A: usize = 0;
const B: usize = 1;
const C: usize = 2;
const KEY: [&str; 4] = ["x", "x", "x", "y"];
const PRIORITY: [i16; 4] = [3, 3, 3, 1];
const OVERDUE: u8 = 2;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Turn {
    /// Nobody asked yet.
    New,
    Waiting,
    /// Has a place; its supervisor has not started the agent.
    Granted,
    Running,
    /// Its agent stopped until a person answers.
    Person,
    Ended,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct State {
    turns: [Turn; 4],
    /// Rows of the table: a second row for one turn would be a double place.
    rows: Vec<usize>,
    asked: [u8; 4],
    since: [u8; 4],
    now: u8,
    size: u8,
    resized: u8,
    /// The filler has a message to act on.
    told: bool,
    lost: bool,
    crashed: bool,
    canceled: bool,
    asked_person: bool,
    /// Ghosts.
    called: bool,
    over_granted: bool,
    passed_over: bool,
    /// Turns that went on after a person answered, or past a shrink.
    excess: u8,
}

#[derive(Clone, Debug, PartialEq)]
enum Action {
    Ask(usize),
    Start(usize),
    Call,
    AskPerson,
    Answer,
    End(usize),
    Cancel(usize),
    Crash(usize),
    LoseMessage,
    Fill,
    Resize,
    Tick,
}

struct Groups {
    /// A naive count: a parent keeps its place while its child waits.
    naive: bool,
}

impl Groups {
    fn holds(t: Turn) -> bool {
        matches!(t, Turn::Granted | Turn::Running | Turn::Person)
    }

    fn calls(s: &State) -> bool {
        s.called && s.turns[C] != Turn::Ended
    }

    /// The turns whose places count.
    fn counted(&self, s: &State) -> Vec<usize> {
        s.rows
            .iter()
            .copied()
            .filter(|&t| Self::holds(s.turns[t]))
            .filter(|&t| self.naive || (s.turns[t] != Turn::Person && !(t == A && Self::calls(s))))
            .collect()
    }

    fn fill(&self, n: &mut State) {
        let counted = self.counted(n);
        let running: Vec<&str> = counted.iter().map(|&t| KEY[t]).collect();
        let ids: Vec<usize> = n
            .rows
            .iter()
            .copied()
            .filter(|&t| n.turns[t] == Turn::Waiting)
            .collect();
        let waiting: Vec<Waiter<'_>> = ids
            .iter()
            .map(|&t| Waiter {
                preferred: false,
                order_key: None,
                priority: PRIORITY[t],
                key: KEY[t],
                waited: i64::from(n.now - n.asked[t]),
                age: i64::from(n.now - n.since[t]),
            })
            .collect();
        let rules = Rules {
            capacity: n.size.into(),
            extra: 0,
            extra_for: &[],
            overdue: OVERDUE.into(),
        };
        for i in places(&rules, &running, &BTreeMap::new(), &waiting) {
            let t = ids[i];
            n.turns[t] = Turn::Granted;
            n.over_granted |= self.counted(n).len() > n.size.into();
            n.passed_over |= ids.iter().any(|&w| {
                n.turns[w] == Turn::Waiting
                    && n.now - n.asked[w] >= OVERDUE
                    && n.asked[t] > n.asked[w]
            });
        }
        n.told = false;
    }

    fn end(n: &mut State, t: usize) {
        n.turns[t] = Turn::Ended;
        n.rows.retain(|r| *r != t);
        n.told = true;
        if t == A && !n.called {
            n.turns[C] = Turn::Ended;
        }
    }

    fn settled(s: &State) -> bool {
        s.turns.iter().all(|t| *t == Turn::Ended)
    }
}

impl Model for Groups {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            turns: [Turn::New; 4],
            rows: vec![],
            asked: [0; 4],
            since: [0; 4],
            now: 0,
            size: 1,
            resized: 0,
            told: false,
            lost: false,
            crashed: false,
            canceled: false,
            asked_person: false,
            called: false,
            over_granted: false,
            passed_over: false,
            excess: 0,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        for t in 0..4 {
            match s.turns[t] {
                Turn::New if t != C || s.called => out.push(Action::Ask(t)),
                Turn::Granted => out.push(Action::Start(t)),
                Turn::Running if t != A || (s.called && s.turns[C] == Turn::Ended) => {
                    out.push(Action::End(t));
                }
                _ => {}
            }
            // A supervisor that died while its turn waited asks again.
            if !s.crashed && s.turns[t] == Turn::Waiting {
                out.push(Action::Crash(t));
            }
            if !s.canceled && t != A && s.turns[t] != Turn::New && s.turns[t] != Turn::Ended {
                out.push(Action::Cancel(t));
            }
        }
        if s.turns[A] == Turn::Running && !s.called {
            out.push(Action::Call);
        }
        if s.turns[B] == Turn::Running && !s.asked_person {
            out.push(Action::AskPerson);
        }
        if s.turns[B] == Turn::Person {
            out.push(Action::Answer);
        }
        if s.told && !s.lost {
            out.push(Action::LoseMessage);
        }
        if s.told || s.lost {
            out.push(Action::Fill);
        }
        if s.resized < 2 {
            out.push(Action::Resize);
        }
        if s.now < 3 {
            out.push(Action::Tick);
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::Ask(t) | Action::Crash(t) => {
                if s.turns[t] == Turn::New {
                    n.turns[t] = Turn::Waiting;
                    n.rows.push(t);
                    n.asked[t] = s.now;
                    // A called agent is as old as its caller.
                    n.since[t] = if t == C { s.since[A] } else { s.now };
                } else {
                    n.crashed = true;
                }
                self.fill(&mut n);
            }
            Action::Start(t) => n.turns[t] = Turn::Running,
            Action::Call => {
                n.called = true;
                n.told = true;
            }
            Action::AskPerson => {
                n.asked_person = true;
                n.turns[B] = Turn::Person;
                n.told = true;
            }
            Action::Answer => {
                n.turns[B] = Turn::Running;
                if self.counted(&n).len() > n.size.into() {
                    n.excess += 1;
                }
            }
            Action::End(t) => Self::end(&mut n, t),
            Action::Cancel(t) => {
                n.canceled = true;
                let waited = s.turns[t] == Turn::Waiting;
                Self::end(&mut n, t);
                // Its caller goes on although no place was given back.
                if t == C && waited && self.counted(&n).len() > n.size.into() {
                    n.excess += 1;
                }
            }
            Action::LoseMessage => {
                n.told = false;
                n.lost = true;
            }
            Action::Fill => self.fill(&mut n),
            Action::Resize => {
                n.resized += 1;
                n.size = if n.size == 1 { 2 } else { 1 };
                n.told = true;
                if n.size == 1 && self.counted(&n).len() > 1 {
                    n.excess += 1;
                }
            }
            Action::Tick => n.now += 1,
        }
        (n != *s).then_some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("a grant never passes the size", |_: &Groups, s: &State| {
                !s.over_granted
            }),
            Property::always(
                "more run than the size only after an answer, a cancel or a shrink",
                |m: &Groups, s: &State| {
                    m.counted(s).len() <= usize::from(s.size) + usize::from(s.excess)
                },
            ),
            Property::always(
                "one row per live turn that asked",
                |_: &Groups, s: &State| {
                    (0..4).all(|t| {
                        let rows = s.rows.iter().filter(|r| **r == t).count();
                        rows == usize::from(!matches!(s.turns[t], Turn::New | Turn::Ended))
                    })
                },
            ),
            Property::always("nobody overdue is passed over", |_: &Groups, s: &State| {
                !s.passed_over
            }),
            // Nothing left to happen, and yet a turn waits: a frozen group.
            Property::always("the group never freezes", |m: &Groups, s: &State| {
                let mut a = vec![];
                m.actions(s, &mut a);
                let stuck = a
                    .into_iter()
                    .filter(|a| !matches!(a, Action::Cancel(_) | Action::Resize | Action::Tick))
                    .all(|a| m.next_state(s, a).is_none());
                !stuck || Groups::settled(s)
            }),
            Property::sometimes(
                "the child runs in a group of one",
                |m: &Groups, s: &State| {
                    m.naive || s.size == 1 && s.resized == 0 && s.turns[C] == Turn::Running
                },
            ),
            Property::sometimes(
                "an answer makes one more than the size",
                |m: &Groups, s: &State| m.naive || s.excess > 0 && s.resized == 0,
            ),
            Property::sometimes("every turn ends", |_: &Groups, s: &State| {
                Groups::settled(s)
            }),
        ]
    }
}

#[test]
fn turns_in_a_group_hold() {
    common::verify("lease-groups", Groups { naive: false });
}

#[test]
fn a_parent_that_kept_its_place_would_freeze_the_group() {
    let e = common::explore("lease-groups-naive", Groups { naive: true });
    assert_eq!(e.violated, ["the group never freezes"]);
}
