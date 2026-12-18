//! Hierarchical budgets under concurrent tasks (INV-BUDGET-1, 3, 5), as
//! `daimyo-engine/src/budgets.rs` runs them: `reserve_for_task`,
//! `record_task_cost_in_tx` and cancellation, each under `lock_sorted`
//! (`FOR UPDATE` on the whole chain, in one global order) and so atomic
//! with respect to each other; provider spend reports are row updates that
//! serialize with them. Every amount is decided by the kernel
//! (`budget::reserve`, `cost_step`, `turn_cap`, `report`).
//!
//! Bounds: a parent `p` (limit 10) over leaves `a` (limit 8) and `b`
//! (limit 6); one task on each leaf asking 5; cumulative cost readings in
//! {0, 3, 7} (7 overruns its reservation), a final reading closes the task;
//! one provider report per budget, at {0, 9}.

mod common;

use daimyo_kernel::budget::{self, Account, CostEntry, CostStep};
use stateright::{Model, Property};

const LIMITS: [i64; 3] = [10, 8, 6];
const P: usize = 0;
const CHAINS: [[usize; 2]; 2] = [[1, P], [2, P]];
const ASK: i64 = 5;
const READINGS: [i64; 3] = [0, 3, 7];

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Task {
    New,
    /// Holds a reservation leg of this amount on each chain budget.
    Reserved(i64),
    Refused,
    /// Final cost recorded (legs settled) or cancelled (legs released).
    Closed,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct State {
    settled: [i64; 3],
    provider: [i64; 3],
    reported_once: [bool; 3],
    tasks: [Task; 2],
    latest: [Option<CostEntry>; 2],
    /// Ghost: a reservation was taken beyond a budget's balance.
    overcommitted: bool,
    /// Ghost: a turn cap outside `[1, smallest remaining]`.
    bad_turn_cap: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum Action {
    Reserve(usize),
    Cost(usize, i64, bool),
    Cancel(usize),
    Provider(usize, i64),
    MintTurn(usize),
}

struct Budgets;

impl Budgets {
    fn reserved(s: &State, b: usize) -> i64 {
        (0..2)
            .filter(|t| CHAINS[*t].contains(&b))
            .map(|t| match s.tasks[t] {
                Task::Reserved(leg) => leg,
                _ => 0,
            })
            .sum()
    }

    fn account(s: &State, b: usize, with_reserved: bool) -> Account {
        Account {
            enabled: true,
            synced: true,
            limit: LIMITS[b],
            settled: s.settled[b],
            provider: s.provider[b],
            reserved: if with_reserved {
                Self::reserved(s, b)
            } else {
                0
            },
        }
    }

    fn chain(s: &State, t: usize, with_reserved: bool) -> Vec<Account> {
        CHAINS[t]
            .iter()
            .map(|&b| Self::account(s, b, with_reserved))
            .collect()
    }

    /// What every task has recorded, per budget: settled spend's ledger.
    fn recorded(s: &State, b: usize) -> i64 {
        (0..2)
            .filter(|t| CHAINS[*t].contains(&b))
            .map(|t| s.latest[t].map_or(0, |e| e.amount))
            .sum()
    }
}

impl Model for Budgets {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            settled: [0; 3],
            provider: [0; 3],
            reported_once: [false; 3],
            tasks: [Task::New; 2],
            latest: [None; 2],
            overcommitted: false,
            bad_turn_cap: false,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        for t in 0..2 {
            match s.tasks[t] {
                Task::New => out.push(Action::Reserve(t)),
                Task::Reserved(_) => {
                    out.push(Action::Cancel(t));
                    out.push(Action::MintTurn(t));
                    for &amount in &READINGS {
                        if s.latest[t].is_none_or(|e| amount >= e.amount) {
                            out.push(Action::Cost(t, amount, false));
                            out.push(Action::Cost(t, amount, true));
                        }
                    }
                }
                _ => {}
            }
        }
        for b in 0..3 {
            if !s.reported_once[b] {
                out.push(Action::Provider(b, 9));
            }
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::Reserve(t) => {
                match budget::reserve(&Budgets::chain(s, t, true), Some(ASK), ASK) {
                    Ok(cap) => {
                        n.tasks[t] = Task::Reserved(cap);
                        for &b in &CHAINS[t] {
                            let a = Budgets::account(&n, b, true);
                            if a.reported() + a.reserved > a.limit {
                                n.overcommitted = true;
                            }
                        }
                    }
                    Err(_) => n.tasks[t] = Task::Refused,
                }
            }
            Action::Cost(t, amount, is_final) => {
                match budget::cost_step(s.latest[t], amount, is_final) {
                    CostStep::Record {
                        version,
                        amount,
                        delta,
                        settle_legs,
                    } => {
                        for &b in &CHAINS[t] {
                            n.settled[b] = n.settled[b].saturating_add(delta);
                        }
                        n.latest[t] = Some(CostEntry {
                            version,
                            amount,
                            is_final,
                        });
                        if settle_legs {
                            n.tasks[t] = Task::Closed;
                        }
                    }
                    CostStep::Closed { .. } | CostStep::Unchanged => return None,
                }
            }
            Action::Cancel(t) => n.tasks[t] = Task::Closed,
            Action::Provider(b, amount) => {
                n.provider[b] = amount;
                n.reported_once[b] = true;
            }
            Action::MintTurn(t) => {
                let reservation = match s.tasks[t] {
                    Task::Reserved(leg) => Some(leg),
                    _ => None,
                };
                let chain = Budgets::chain(s, t, false);
                if let Ok(cap) = budget::turn_cap(&chain, reservation) {
                    let smallest = budget::smallest_remaining(&chain).expect("funded");
                    if cap < 1 || cap > smallest {
                        n.bad_turn_cap = true;
                    }
                }
                return (n != *s).then_some(n);
            }
        }
        Some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            // INV-BUDGET-1: a reservation never takes a budget past its
            // balance at the moment it is taken.
            Property::always("no reservation overcommits", |_: &Budgets, s: &State| {
                !s.overcommitted
            }),
            // INV-BUDGET-3: settled spend is exactly the recorded costs of
            // the tasks beneath each budget (no double count, no loss).
            Property::always(
                "settled spend equals recorded cost",
                |_: &Budgets, s: &State| (0..3).all(|b| s.settled[b] == Budgets::recorded(s, b)),
            ),
            // INV-BUDGET-3: a closed task holds no leg.
            Property::always(
                "closed tasks hold no reservation",
                |_: &Budgets, s: &State| {
                    (0..3).all(|b| {
                        Budgets::reserved(s, b)
                            == (0..2)
                                .filter(|t| CHAINS[*t].contains(&b))
                                .filter_map(|t| match s.tasks[t] {
                                    Task::Reserved(l) => Some(l),
                                    _ => None,
                                })
                                .sum::<i64>()
                    })
                },
            ),
            // INV-BUDGET-5.
            Property::always("turn caps are bounded", |_: &Budgets, s: &State| {
                !s.bad_turn_cap
            }),
            // INV-BUDGET-4 on every reachable position.
            Property::always("reports are one-sided", |_: &Budgets, s: &State| {
                (0..3).all(|b| {
                    let r = budget::report(LIMITS[b], s.settled[b], s.provider[b]);
                    r.available >= 0 && r.overrun >= 0 && (r.available == 0 || r.overrun == 0)
                })
            }),
            Property::sometimes(
                "the parent refuses the second task",
                |_: &Budgets, s: &State| {
                    s.tasks.contains(&Task::Refused)
                        && s.tasks.iter().any(|t| matches!(t, Task::Reserved(_)))
                },
            ),
            Property::sometimes(
                "a task overruns its reservation",
                |_: &Budgets, s: &State| s.latest.iter().flatten().any(|e| e.amount > ASK),
            ),
        ]
    }
}

#[test]
fn the_budget_protocol_holds() {
    common::verify("budget", Budgets);
}
