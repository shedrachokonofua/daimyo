//! Fenced leases in one scope (INV-LEASE-1..7, INV-STORE-5), as
//! `daimyo-store/src/leases.rs`, `machine_host/swarm.rs` and the expiry
//! sweep in `machine_host/reconcile.rs` run them. Every decision is the
//! kernel's: `grantable`/`promotion` pick grants, `conflicts` relates
//! resources, `cycles` reports deadlocks.
//!
//! Locks, as HEAD takes them:
//!
//! - a machine's acquire or release runs in its pump: the instance row,
//!   then the scope's advisory lock; other instances hear of grants
//!   through the effects outbox (no second instance lock);
//! - the expiry sweep: the scope lock (and the held lease rows its renewal
//!   UPDATE touched), then each holder's instance row to deliver
//!   `expired` / `granted`;
//! - a fenced write: the lease row `FOR SHARE` with the token it names.
//!
//! Bounds: two machines, one scope. `a` takes `r` then `q`; `b` takes `q`
//! then `r/x` (a lease deadlock is reachable); every acquire is exclusive
//! except `b`'s second, which is shared. An agent keeps the token of each
//! grant and may write with it at any later point. `a` may close once
//! (its leases expire), and each machine backs off once on `deadlock`.

mod common;

use daimyo_kernel::lease::{Claim, Mode, conflicts, consistent, cycles, promotion};
use stateright::{Model, Property};

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Lease {
    id: u8,
    holder: usize,
    resource: &'static str,
    mode: Mode,
    /// `None` while waiting; the fencing token once held.
    token: Option<u8>,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Step {
    Acquire(&'static str, Mode),
    ReleaseAll,
    Done,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Pump {
    Idle,
    /// Holds its instance row; waits for the scope lock.
    Locked,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Sweep {
    Idle,
    /// Holds the scope (and the expired holder's rows); delivering to
    /// these instances, in order.
    Delivering,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct State {
    leases: Vec<Lease>,
    next_id: u8,
    next_token: u8,
    /// Script position per machine.
    pc: [usize; 2],
    /// A machine waiting for `granted` on lease `id`.
    waiting_for: [Option<u8>; 2],
    pumps: [Pump; 2],
    scope_lock: Option<Who>,
    sweep: Sweep,
    /// Instances the sweep must still deliver to, and those whose rows it
    /// already holds.
    sweep_targets: Vec<usize>,
    sweep_locked: Vec<usize>,
    /// HEAD only: the sweep is blocked on its next target's row lock.
    sweep_waiting: bool,
    /// What an aborted sweep restores.
    sweep_undo: Option<Box<Undo>>,
    /// Grants the sweep delivers when it commits.
    sweep_grants: Vec<(usize, u8)>,
    /// Outbox `deliver granted` effects: (instance, lease id).
    outbox: Vec<(usize, u8)>,
    closed: [bool; 2],
    backed_off: [bool; 2],
    /// Pumps for other events (a turn end releasing `release_on: turn`
    /// leases) that still take the scope lock: one per machine.
    extra_pumps: [bool; 2],
    /// Tokens agents remember, per machine: (resource, mode, token).
    remembered: Vec<(usize, &'static str, Mode, u8)>,
    /// Committed fenced writes: (resource, mode, token).
    writes: Vec<(&'static str, Mode, u8)>,
    /// Ghost: grant order, for FIFO.
    granted_order: Vec<u8>,
    /// Ghost: a waiter was granted while an earlier conflicting one waited.
    overtaken: bool,
}

/// The state a sweep transaction may change.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Undo {
    leases: Vec<Lease>,
    next_token: u8,
    granted_order: Vec<u8>,
    overtaken: bool,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Who {
    Sweep,
}

#[derive(Clone, Debug, PartialEq)]
enum Action {
    PumpLock(usize),
    PumpStep(usize),
    Close(usize),
    SweepExpire,
    SweepDeliver,
    /// HEAD: the sweep blocks on a target instance a pump holds.
    SweepWait,
    SweepAbort,
    Dispatch(usize),
    ReportDeadlock(usize),
    Write(usize),
}

struct Leases {
    head: bool,
    scripts: [[Step; 3]; 2],
}

impl Leases {
    fn new(head: bool) -> Self {
        Leases {
            head,
            scripts: [
                [
                    Step::Acquire("r", Mode::Exclusive),
                    Step::Acquire("q", Mode::Exclusive),
                    Step::ReleaseAll,
                ],
                [
                    Step::Acquire("q", Mode::Exclusive),
                    Step::Acquire("r/x", Mode::Shared),
                    Step::ReleaseAll,
                ],
            ],
        }
    }

    fn step(&self, s: &State, m: usize) -> Step {
        self.scripts[m].get(s.pc[m]).copied().unwrap_or(Step::Done)
    }

    fn claim(l: &Lease) -> Claim<'static> {
        Claim {
            mode: l.mode,
            resource: l.resource,
            capacity: None,
        }
    }

    fn held(s: &State) -> Vec<&Lease> {
        s.leases.iter().filter(|l| l.token.is_some()).collect()
    }

    /// `promote`: the kernel picks the waiters, FIFO; each gets the next
    /// token and an outbox notification.
    fn promote(n: &mut State) {
        let held: Vec<Claim<'_>> = Self::held(n).into_iter().map(Self::claim).collect();
        let waiting: Vec<&Lease> = n.leases.iter().filter(|l| l.token.is_none()).collect();
        let claims: Vec<Claim<'_>> = waiting.iter().map(|l| Self::claim(l)).collect();
        let chosen: Vec<u8> = promotion(&held, &claims)
            .into_iter()
            .map(|i| waiting[i].id)
            .collect();
        for id in chosen {
            // Ghost FIFO: an earlier conflicting waiter still waiting.
            let me = n
                .leases
                .iter()
                .find(|l| l.id == id)
                .cloned()
                .expect("waiter");
            if n.leases.iter().any(|l| {
                l.token.is_none()
                    && l.id < id
                    && !l.id.eq(&id)
                    && conflicts(l.resource, me.resource)
            }) {
                n.overtaken = true;
            }
            let token = n.next_token;
            n.next_token += 1;
            let lease = n.leases.iter_mut().find(|l| l.id == id).expect("waiter");
            lease.token = Some(token);
            n.granted_order.push(id);
            n.outbox.push((lease.holder, id));
        }
    }

    /// The machine hears `granted` for lease `id`; its agent keeps the token.
    fn hear_grant(n: &mut State, m: usize, id: u8) {
        if let Some(l) = n.leases.iter().find(|l| l.id == id && l.token.is_some()) {
            n.remembered
                .push((m, l.resource, l.mode, l.token.expect("held")));
        }
        if n.waiting_for[m] == Some(id) {
            n.waiting_for[m] = None;
        }
    }

    fn wait_edges(s: &State) -> Vec<(String, String)> {
        let mut edges = vec![];
        for w in s.leases.iter().filter(|l| l.token.is_none()) {
            for h in Self::held(s) {
                if h.holder != w.holder && conflicts(w.resource, h.resource) {
                    edges.push((format!("m{}", w.holder), format!("m{}", h.holder)));
                }
            }
        }
        edges
    }

    fn deadlocked(s: &State) -> Vec<Vec<String>> {
        let edges = Self::wait_edges(s);
        let refs: Vec<(&str, &str)> = edges
            .iter()
            .map(|(a, b)| (a.as_str(), b.as_str()))
            .collect();
        cycles(&refs)
            .into_iter()
            .map(|c| c.into_iter().map(str::to_owned).collect())
            .collect()
    }

    /// A lock cycle: the sweep waits on an instance whose pump waits on the
    /// scope the sweep holds. (Fixed: the sweep only try-locks an instance
    /// and rolls back when it is busy, so it never waits.)
    fn lock_cycle(&self, s: &State) -> bool {
        s.sweep_waiting
            && s.sweep_targets
                .first()
                .is_some_and(|&m| s.pumps[m] == Pump::Locked)
    }

    fn abort_sweep(n: &mut State) {
        let undo = n.sweep_undo.take().expect("sweeping");
        n.leases = undo.leases;
        n.next_token = undo.next_token;
        n.granted_order = undo.granted_order;
        n.overtaken = undo.overtaken;
        n.sweep = Sweep::Idle;
        n.scope_lock = None;
        n.sweep_targets.clear();
        n.sweep_locked.clear();
        n.sweep_grants.clear();
        n.sweep_waiting = false;
    }

    fn quiet(&self, s: &State) -> bool {
        let mut a = vec![];
        self.actions(s, &mut a);
        // Writes with remembered tokens can always be attempted; ignore.
        a.iter().all(|x| matches!(x, Action::Write(_)))
    }
}

impl Model for Leases {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            leases: vec![],
            next_id: 0,
            next_token: 1,
            pc: [0; 2],
            waiting_for: [None; 2],
            pumps: [Pump::Idle; 2],
            scope_lock: None,
            sweep: Sweep::Idle,
            sweep_targets: vec![],
            sweep_locked: vec![],
            sweep_waiting: false,
            sweep_undo: None,
            sweep_grants: vec![],
            outbox: vec![],
            closed: [false; 2],
            backed_off: [false; 2],
            extra_pumps: [false; 2],
            remembered: vec![],
            writes: vec![],
            granted_order: vec![],
            overtaken: false,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        let sweep_holds = |m: usize| s.sweep_locked.contains(&m);
        for m in 0..2 {
            let runnable =
                !s.closed[m] && s.waiting_for[m].is_none() && self.step(s, m) != Step::Done;
            let extra = !s.closed[m] && !s.extra_pumps[m] && !runnable;
            if (runnable || extra) && s.pumps[m] == Pump::Idle && !sweep_holds(m) {
                out.push(Action::PumpLock(m));
            }
            if s.pumps[m] == Pump::Locked && s.scope_lock.is_none() {
                out.push(Action::PumpStep(m));
            }
            if !s.closed[m] && s.pumps[m] == Pump::Idle && m == 0 {
                out.push(Action::Close(m));
            }
            if !s.backed_off[m]
                && !s.closed[m]
                && s.pumps[m] == Pump::Idle
                && s.scope_lock.is_none()
                && !sweep_holds(m)
                && Self::deadlocked(s)
                    .iter()
                    .any(|c| c.contains(&format!("m{m}")))
            {
                out.push(Action::ReportDeadlock(m));
            }
        }
        let expirable = s.leases.iter().any(|l| s.closed[l.holder]);
        if s.sweep == Sweep::Idle && s.scope_lock.is_none() && expirable {
            out.push(Action::SweepExpire);
        }
        if s.sweep == Sweep::Delivering {
            match s.sweep_targets.first() {
                Some(&m) if s.pumps[m] == Pump::Idle => out.push(Action::SweepDeliver),
                // The target is busy: HEAD blocks on its row lock; the fix
                // try-locks it and rolls back (`machines::try_lock`).
                Some(_) if self.head => {
                    if !s.sweep_waiting {
                        out.push(Action::SweepWait);
                    }
                }
                Some(_) => out.push(Action::SweepDeliver),
                None => out.push(Action::SweepDeliver),
            }
            if self.lock_cycle(s) {
                // Postgres aborts one side of the cycle.
                out.push(Action::SweepAbort);
            }
        }
        for (i, (m, _)) in s.outbox.iter().enumerate() {
            if s.pumps[*m] == Pump::Idle && !sweep_holds(*m) {
                out.push(Action::Dispatch(i));
            }
        }
        for (i, _) in s.remembered.iter().enumerate() {
            if !s.writes.iter().any(|w| w.2 == s.remembered[i].3) {
                out.push(Action::Write(i));
            }
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::PumpLock(m) => n.pumps[m] = Pump::Locked,
            Action::PumpStep(m) if s.waiting_for[m].is_some() || self.step(s, m) == Step::Done => {
                // Another event's pump: it releases nothing it holds here
                // (its `release_on: turn` set is empty) but locks the scope.
                n.extra_pumps[m] = true;
                n.pumps[m] = Pump::Idle;
            }
            Action::PumpStep(m) => {
                match self.step(s, m) {
                    Step::Acquire(resource, mode) => {
                        let id = n.next_id;
                        n.next_id += 1;
                        n.leases.push(Lease {
                            id,
                            holder: m,
                            resource,
                            mode,
                            token: None,
                        });
                        Self::promote(&mut n);
                        // The acquirer hears its own grant in this pump.
                        if n.outbox.contains(&(m, id)) {
                            n.outbox.retain(|o| *o != (m, id));
                            Self::hear_grant(&mut n, m, id);
                        } else {
                            n.waiting_for[m] = Some(id);
                        }
                    }
                    Step::ReleaseAll => {
                        n.leases.retain(|l| l.holder != m);
                        Self::promote(&mut n);
                    }
                    Step::Done => {}
                }
                n.pc[m] += 1;
                n.pumps[m] = Pump::Idle;
            }
            Action::Close(m) => n.closed[m] = true,
            Action::ReportDeadlock(m) => {
                // The machine hears `lease/deadlock`, releases and backs off.
                n.backed_off[m] = true;
                n.leases.retain(|l| l.holder != m);
                n.waiting_for[m] = None;
                n.pc[m] = self.scripts[m].len();
                Self::promote(&mut n);
            }
            Action::SweepExpire => {
                n.scope_lock = Some(Who::Sweep);
                n.sweep = Sweep::Delivering;
                n.sweep_undo = Some(Box::new(Undo {
                    leases: n.leases.clone(),
                    next_token: n.next_token,
                    granted_order: n.granted_order.clone(),
                    overtaken: n.overtaken,
                }));
                let expired: Vec<usize> = n
                    .leases
                    .iter()
                    .filter(|l| n.closed[l.holder])
                    .map(|l| l.holder)
                    .collect();
                n.leases.retain(|l| !n.closed[l.holder]);
                let outbox_before = n.outbox.len();
                Self::promote(&mut n);
                // The sweep delivers to holders itself, not via the outbox.
                let granted: Vec<(usize, u8)> = n.outbox.drain(outbox_before..).collect();
                n.sweep_grants = granted.clone();
                let mut targets: Vec<usize> = expired
                    .into_iter()
                    .chain(granted.iter().map(|g| g.0))
                    .collect();
                targets.sort_unstable();
                targets.dedup();
                n.sweep_targets = targets;
            }
            Action::SweepWait => n.sweep_waiting = true,
            Action::SweepDeliver
                if n.sweep_targets
                    .first()
                    .is_some_and(|&m| n.pumps[m] != Pump::Idle) =>
            {
                Self::abort_sweep(&mut n);
            }
            Action::SweepDeliver => {
                n.sweep_waiting = false;
                if n.sweep_targets.is_empty() {
                    // Commit: every delivery lands with it.
                    for (m, id) in std::mem::take(&mut n.sweep_grants) {
                        Self::hear_grant(&mut n, m, id);
                    }
                    n.sweep = Sweep::Idle;
                    n.scope_lock = None;
                    n.sweep_undo = None;
                    n.sweep_locked.clear();
                } else {
                    let m = n.sweep_targets.remove(0);
                    n.sweep_locked.push(m);
                }
            }
            Action::SweepAbort => Self::abort_sweep(&mut n),
            Action::Dispatch(i) => {
                let (m, id) = n.outbox.remove(i);
                Self::hear_grant(&mut n, m, id);
            }
            Action::Write(i) => {
                let (_, resource, mode, token) = n.remembered[i];
                // `check_fence`: the lease with this token is still held.
                if n.leases
                    .iter()
                    .any(|l| l.token == Some(token) && l.resource == resource)
                {
                    n.writes.push((resource, mode, token));
                } else {
                    n.remembered.remove(i);
                }
            }
        }
        (n != *s).then_some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            // INV-LEASE-1, 2.
            Property::always("held leases are consistent", |_: &Leases, s: &State| {
                let held: Vec<Claim<'_>> = Leases::held(s).into_iter().map(Leases::claim).collect();
                consistent(&held)
            }),
            // INV-LEASE-4.
            Property::always(
                "no waiter overtakes a conflicting one",
                |_: &Leases, s: &State| !s.overtaken,
            ),
            // INV-LEASE-5: tokens strictly increase across grants.
            Property::always("tokens increase", |_: &Leases, s: &State| {
                let mut tokens: Vec<u8> = s.leases.iter().filter_map(|l| l.token).collect();
                tokens.sort_unstable();
                tokens.windows(2).all(|w| w[0] < w[1])
            }),
            // INV-LEASE-5 / INV-STORE-5: exclusive writes on conflicting
            // resources commit in token order; a zombie token never writes
            // after its successor.
            Property::always("fenced writes are ordered", |_: &Leases, s: &State| {
                s.writes.iter().enumerate().all(|(i, (r, m, t))| {
                    s.writes[i + 1..].iter().all(|(r2, m2, t2)| {
                        !(conflicts(r, r2) && *m == Mode::Exclusive && *m2 == Mode::Exclusive)
                            || t2 >= t
                    })
                })
            }),
            // INV-LEASE-6: no stranded waiter — whenever no transaction is
            // in flight, every waiter that fits has been granted.
            Property::always(
                "no waiter that fits is stranded",
                |_: &Leases, s: &State| {
                    s.scope_lock.is_some() || {
                        let held: Vec<Claim<'_>> =
                            Leases::held(s).into_iter().map(Leases::claim).collect();
                        let waiting: Vec<Claim<'_>> = s
                            .leases
                            .iter()
                            .filter(|l| l.token.is_none())
                            .map(Leases::claim)
                            .collect();
                        promotion(&held, &waiting).is_empty()
                    }
                },
            ),
            Property::always("no lock cycle", |m: &Leases, s: &State| !m.lock_cycle(s)),
            // INV-LEASE-7 with liveness: when nothing else can happen, no
            // machine is left waiting unless it is in a reported cycle it
            // already backed off from (bounded back-off).
            Property::always("no machine waits forever", |m: &Leases, s: &State| {
                !m.quiet(s)
                    || (0..2).all(|i| s.waiting_for[i].is_none() || s.closed[i] || s.backed_off[i])
            }),
            Property::sometimes("a lease deadlock is reported", |_: &Leases, s: &State| {
                s.backed_off.iter().any(|b| *b)
            }),
            Property::sometimes(
                "a zombie token is refused after expiry",
                |_: &Leases, s: &State| s.closed[0] && s.writes.iter().any(|w| w.0 == "r"),
            ),
            Property::sometimes("both machines finish", |m: &Leases, s: &State| {
                (0..2).all(|i| m.step(s, i) == Step::Done)
            }),
        ]
    }
}

#[test]
fn the_lease_protocol_holds() {
    common::verify("leases", Leases::new(false));
}

#[test]
fn the_head_expiry_sweep_closed_a_lock_cycle() {
    let e = common::explore("leases-head", Leases::new(true));
    assert_eq!(e.violated, ["no lock cycle"]);
}
