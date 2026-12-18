//! Workflow-owned swarms against their owner's continuations and end
//! (INV-SWARM-OWN-1), as the engine runs them: a run may continue as a new
//! run (`daimyo-workflow/src/continuation.rs`, which hands its swarms to the
//! successor in the same transaction) or end (`finish_run`, which queues
//! an immediate close of its `cancel` swarms after commit); the engine may
//! crash between that commit and the close, and the sweep
//! (`swarm::close_owned(None)`) catches up, deciding by the kernel's
//! `member::owner_closes`.
//!
//! Variants: `Fixed`; `Head` (no ownership: a swarm outlives its owner);
//! `NoTransfer` (a continuation keeps the old run as owner, so the chain's
//! real end never reaches the swarm); `ContinuedEnds` (a continuation
//! counted as an end, closing a swarm its successor still uses).
//!
//! Bounds: a chain of three runs; one `cancel` and one `abandon` swarm,
//! both owned by the first run; one crash.

mod common;

use daimyo_kernel::member::{ClosePolicy, RunEnd, owner_closes};
use stateright::{Model, Property};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Variant {
    Fixed,
    Head,
    NoTransfer,
    ContinuedEnds,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Run {
    Absent,
    Live,
    Continued,
    Ended,
}

const POLICY: [ClosePolicy; 2] = [ClosePolicy::Cancel, ClosePolicy::Abandon];

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct State {
    run: [Run; 3],
    owner: [usize; 2],
    open: [bool; 2],
    /// An immediate close queued after the end committed.
    queued: [bool; 2],
    crashed: bool,
    /// Ghost: a swarm closed while its chain still had a live run.
    early_close: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum Action {
    Continue(usize),
    End(usize),
    CloseQueued(usize),
    Crash,
    Sweep(usize),
}

struct Ownership {
    v: Variant,
}

impl Ownership {
    fn end_of(&self, r: Run) -> RunEnd {
        match r {
            Run::Ended => RunEnd::Ended,
            Run::Continued if self.v == Variant::ContinuedEnds => RunEnd::Ended,
            Run::Continued => RunEnd::Continued,
            Run::Absent | Run::Live => RunEnd::Live,
        }
    }

    fn sweeps(&self, s: &State, j: usize) -> bool {
        self.v != Variant::Head
            && owner_closes(POLICY[j], self.end_of(s.run[s.owner[j]]), s.open[j])
    }

    fn engine_idle(&self, s: &State) -> bool {
        (0..2).all(|j| !s.queued[j] && !self.sweeps(s, j))
    }

    fn chain_live(s: &State) -> bool {
        s.run.contains(&Run::Live)
    }
}

impl Model for Ownership {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            run: [Run::Live, Run::Absent, Run::Absent],
            owner: [0, 0],
            open: [true, true],
            queued: [false, false],
            crashed: false,
            early_close: false,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        for i in 0..3 {
            if s.run[i] == Run::Live {
                if i < 2 {
                    out.push(Action::Continue(i));
                }
                out.push(Action::End(i));
            }
        }
        for j in 0..2 {
            if s.queued[j] {
                out.push(Action::CloseQueued(j));
            }
            if self.sweeps(s, j) {
                out.push(Action::Sweep(j));
            }
        }
        if !s.crashed && s.queued.contains(&true) {
            out.push(Action::Crash);
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        let close = |n: &mut State, j: usize| {
            n.open[j] = false;
            n.queued[j] = false;
            n.early_close |= Self::chain_live(n);
        };
        match action {
            Action::Continue(i) => {
                n.run[i] = Run::Continued;
                n.run[i + 1] = Run::Live;
                for (j, &policy) in POLICY.iter().enumerate() {
                    if n.owner[j] == i && self.v != Variant::NoTransfer {
                        n.owner[j] = i + 1;
                    }
                    // The flawed variant ends (and so closes) on continue.
                    if self.v == Variant::ContinuedEnds
                        && s.owner[j] == i
                        && owner_closes(policy, RunEnd::Ended, n.open[j])
                    {
                        n.queued[j] = true;
                    }
                }
            }
            Action::End(i) => {
                n.run[i] = Run::Ended;
                for (j, &policy) in POLICY.iter().enumerate() {
                    if self.v != Variant::Head
                        && n.owner[j] == i
                        && owner_closes(policy, RunEnd::Ended, n.open[j])
                    {
                        n.queued[j] = true;
                    }
                }
            }
            Action::CloseQueued(j) => close(&mut n, j),
            // The queued closes are lost with the process.
            Action::Crash => {
                n.crashed = true;
                n.queued = [false, false];
            }
            Action::Sweep(j) => close(&mut n, j),
        }
        (n != *s).then_some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "a continuation never closes an owned swarm",
                |_: &Ownership, s: &State| !s.early_close,
            ),
            Property::always(
                "an abandon swarm outlives its owner",
                |_: &Ownership, s: &State| s.open[1],
            ),
            // With the engine caught up, a `cancel` swarm is closed once its
            // chain has ended.
            Property::always(
                "no cancel swarm outlives its ended chain",
                |m: &Ownership, s: &State| {
                    !m.engine_idle(s) || Ownership::chain_live(s) || !s.open[0]
                },
            ),
            Property::sometimes(
                "the sweep closes after a crash",
                |m: &Ownership, s: &State| {
                    m.v != Variant::Fixed || (s.crashed && !s.open[0] && s.run[2] == Run::Ended)
                },
            ),
        ]
    }
}

#[test]
fn owned_swarms_follow_continuations_and_close_at_the_end() {
    common::verify("ownership", Ownership { v: Variant::Fixed });
}

fn violated(name: &str, v: Variant) -> Vec<&'static str> {
    let mut found = common::explore(name, Ownership { v }).violated;
    found.sort_unstable();
    found
}

#[test]
fn without_ownership_a_cancel_swarm_outlives_its_run() {
    assert_eq!(
        violated("ownership-head", Variant::Head),
        ["no cancel swarm outlives its ended chain"]
    );
}

#[test]
fn without_the_transfer_the_real_end_never_reaches_the_swarm() {
    assert_eq!(
        violated("ownership-no-transfer", Variant::NoTransfer),
        ["no cancel swarm outlives its ended chain"]
    );
}

#[test]
fn counting_a_continuation_as_an_end_closes_a_live_swarm() {
    assert_eq!(
        violated("ownership-continued-ends", Variant::ContinuedEnds),
        ["a continuation never closes an owned swarm"]
    );
}
