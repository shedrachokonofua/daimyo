//! Inbox, pump, turn ends, state timeouts and the effects outbox of one
//! machine instance (INV-INBOX-1..4, 6), as `daimyo-store/src/machines.rs`
//! and `daimyo-engine/src/machine_host/{pump,turns,reconcile}.rs` run them.
//!
//! Every decision is the production evaluator's: a pump calls
//! `daimyo_machine::settle` on the committed snapshot and pending inbox.
//! Each transaction is abstracted to the row locks it takes, in order:
//!
//! - `deliver`: a dedupe probe, then `UPDATE machine_instances` (the
//!   instance row lock) and the insert, guarded by `UNIQUE (instance_id,
//!   dedupe_key)`;
//! - pump: `lock` (instance row), `settle`, then `commit`, which also
//!   cancels or sets the state-timeout row in `machine_timers`;
//! - turn end: `lock`, drop unless `turn_task` is the ended task, deliver
//!   `turnEnded`, clear `turn_task`, pump;
//! - timer: `take_due_timers` locks and deletes the timer row (`SKIP
//!   LOCKED`), then delivers `timeout` (instance row);
//! - effects: claim, apply (idempotent by key), finish; a crash between
//!   apply and finish leaves the effect pending; failures retry up to
//!   `EFFECT_ATTEMPTS`.
//!
//! Postgres aborts one transaction of a lock cycle; the model lets it
//! abort either.
//!
//! Bounds: one instance, the two-state turn/timeout machine of
//! `kernel.rs`, two clients delivering the same dedupe key, at most two
//! turns, one crash and two failures per effect.

mod common;

use daimyo_machine::eval::{Effect, HostContext, InboxItem, Settlement, Snapshot};
use daimyo_types::crd::AgentTrust;
use daimyo_types::machine::{AuthorKind, EventKind, MachineDef};
use serde_json::json;
use stateright::{Model, Property};

const EFFECT_ATTEMPTS: u8 = 2;
const MAX_TURNS: usize = 2;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Kind {
    Message,
    TurnEnded(u8),
    Timeout(u64),
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Item {
    seq: u8,
    kind: Kind,
    /// For a timeout: the state it was armed for.
    state: String,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Task {
    Queued,
    Running,
    Ended,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Client {
    Ready,
    /// HEAD: probed the dedupe key outside the lock.
    Probed(bool),
    Delivered,
    Duplicate,
    /// The unique constraint refused the insert: an error, not a receipt.
    Error,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum EffectRow {
    Pending { attempts: u8, crashed: bool },
    Applied,
    Failed,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum TimerOp {
    None,
    Cancel,
    Set(u64),
}

/// A pump that holds the instance lock, with the commit it will write.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Pump {
    snap: String,
    settled: Vec<u8>,
    timer: TimerOp,
    timer_state: String,
    turns: u8,
    transitions: u8,
    clears: bool,
    /// Turn ends this commit consumes (ghost: which task each named).
    consumed_ends: Vec<u8>,
    /// The committed state to restore if Postgres aborts this transaction.
    before: Box<Committed>,
}

/// What a transaction can change; restored when it aborts.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Committed {
    inbox: Vec<Item>,
    keys: Vec<String>,
    next_seq: u8,
    needs_pump: bool,
    turn_task: Option<u8>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct State {
    snap: String,
    db: Committed,
    tasks: Vec<Task>,
    /// The armed state timeout `(state, visit)`.
    timer: Option<(String, u64)>,
    /// The timer transaction holding the timer row (HEAD: before it has
    /// the instance lock).
    timer_tx: Option<(String, u64)>,
    pump: Option<Pump>,
    clients: [Client; 2],
    effects: Vec<EffectRow>,
    /// Ghost: the task the machine's current turn runs as.
    awaited: Option<u8>,
    /// Ghost: a turn end was consumed for a task the machine no longer awaits.
    stale_end: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum Action {
    Probe(usize),
    Deliver(usize),
    TaskStart(u8),
    TaskEnd(u8),
    TurnEnd(u8),
    PumpLock,
    PumpCommit,
    TimerTake,
    TimerDeliver,
    AbortPump,
    AbortTimer,
    EffectApply(usize),
    EffectCrash(usize),
    EffectFail(usize),
}

struct Inbox {
    head: bool,
    def: MachineDef,
    host: HostContext,
}

impl Inbox {
    fn new(head: bool) -> Self {
        Inbox {
            head,
            def: serde_json::from_value(json!({
                "initial": "working",
                "capabilities": {"operations": ["work", "retry"]},
                "states": {
                    "working": {
                        "operation": "work",
                        "enter": [{"runTurn": {"input": "'go'"}}],
                        "timeout": {"after": "1m", "to": "retrying"},
                        "on": [{"event": {"kind": "turnEnded"}, "to": "done"}]
                    },
                    "retrying": {
                        "operation": "retry",
                        "enter": [{"runTurn": {"input": "'again'"}}],
                        "on": [{"event": {"kind": "turnEnded"}, "to": "done"}]
                    },
                    "done": {"terminal": true}
                }
            }))
            .expect("definition"),
            host: HostContext {
                now: "2026-01-01T00:00:00Z".parse().expect("epoch"),
                ceiling: Default::default(),
            },
        }
    }

    fn snapshot(s: &str) -> Snapshot {
        serde_json::from_str(s).expect("snapshot")
    }

    fn items(inbox: &[Item]) -> Vec<InboxItem> {
        inbox
            .iter()
            .map(|i| {
                let (kind, name, payload) = match i.kind {
                    Kind::Message => (EventKind::Message, None, json!({"text": "hi"})),
                    Kind::TurnEnded(t) => (
                        EventKind::TurnEnded,
                        Some("succeeded".to_owned()),
                        json!({"outcome": "succeeded", "taskId": format!("t{t}")}),
                    ),
                    Kind::Timeout(visit) => (
                        EventKind::Timeout,
                        None,
                        json!({"state": i.state, "visit": visit}),
                    ),
                };
                InboxItem {
                    id: format!("i{}", i.seq),
                    seq: i64::from(i.seq),
                    kind,
                    name,
                    payload,
                    author_kind: if i.kind == Kind::Message {
                        AuthorKind::User
                    } else {
                        AuthorKind::Engine
                    },
                    trust: AgentTrust::Private,
                    sender: None,
                    hop: 0,
                    at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                }
            })
            .collect()
    }

    /// Whether the evaluator would settle anything of `inbox` now.
    fn would_progress(&self, snap: &str, inbox: &[Item]) -> bool {
        !inbox.is_empty()
            && !daimyo_machine::settle(
                &self.def,
                &Self::snapshot(snap),
                &Self::items(inbox),
                &self.host,
                8,
            )
            .expect("settle")
            .is_empty()
    }

    fn deliver(db: &mut Committed, kind: Kind, state: &str, key: String) {
        if db.keys.contains(&key) {
            return;
        }
        db.keys.push(key);
        db.inbox.push(Item {
            seq: db.next_seq,
            kind,
            state: state.to_owned(),
        });
        db.next_seq += 1;
        db.needs_pump = true;
    }

    /// `pump_locked`: what the pump will commit, decided by the evaluator.
    fn plan(&self, s: &State, before: Committed) -> Pump {
        let snap = Self::snapshot(&s.snap);
        let mut pump = Pump {
            snap: s.snap.clone(),
            settled: vec![],
            timer: TimerOp::None,
            timer_state: String::new(),
            turns: 0,
            transitions: 0,
            clears: false,
            consumed_ends: vec![],
            before: Box::new(before),
        };
        if snap.completed {
            // HEAD: a non-active instance only clears the flag; fixed:
            // it rejects what is pending, as the evaluator would.
            if !self.head {
                pump.settled = s.db.inbox.iter().map(|i| i.seq).collect();
            }
            pump.clears = true;
            return pump;
        }
        let decisions =
            daimyo_machine::settle(&self.def, &snap, &Self::items(&s.db.inbox), &self.host, 8)
                .expect("settle");
        pump.clears = decisions.is_empty();
        for d in &decisions {
            for settled in &d.settled {
                let seq: u8 = settled.id[1..].parse().expect("seq");
                pump.settled.push(seq);
                if let Some(Item {
                    kind: Kind::TurnEnded(t),
                    ..
                }) = s.db.inbox.iter().find(|i| i.seq == seq)
                    && settled.status == Settlement::Consumed
                {
                    pump.consumed_ends.push(*t);
                }
            }
            for e in &d.effects {
                match e {
                    Effect::ExitState { .. } => pump.timer = TimerOp::Cancel,
                    Effect::EnterState {
                        state,
                        visit,
                        timeout_at: Some(_),
                        ..
                    } => {
                        pump.timer = TimerOp::Set(*visit);
                        pump.timer_state = state.clone();
                    }
                    Effect::RunTurn { .. } => pump.turns += 1,
                    _ => {}
                }
            }
            if d.transition.is_some() {
                pump.transitions += 1;
            }
            pump.snap = serde_json::to_string(&d.snapshot).expect("snapshot");
        }
        pump
    }

    fn locked(s: &State) -> bool {
        s.pump.is_some()
    }

    /// Postgres finds a cycle: the pump waits on the timer row the timer
    /// transaction holds, which waits on the instance row the pump holds.
    fn lock_cycle(s: &State) -> bool {
        matches!(&s.pump, Some(p) if p.timer != TimerOp::None) && s.timer_tx.is_some()
    }

    fn quiet(&self, s: &State) -> bool {
        let mut actions = vec![];
        self.actions(s, &mut actions);
        actions.is_empty()
    }
}

impl Model for Inbox {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let first = daimyo_machine::start(&self.def, json!({}), &self.host).expect("start");
        let timer = first.effects.iter().find_map(|e| match e {
            Effect::EnterState {
                state,
                visit,
                timeout_at: Some(_),
                ..
            } => Some((state.clone(), *visit)),
            _ => None,
        });
        vec![State {
            snap: serde_json::to_string(&first.snapshot).expect("snapshot"),
            db: Committed {
                inbox: vec![],
                keys: vec![],
                next_seq: 0,
                needs_pump: false,
                turn_task: Some(0),
            },
            tasks: vec![Task::Running],
            timer,
            timer_tx: None,
            pump: None,
            clients: [Client::Ready; 2],
            effects: vec![],
            awaited: Some(0),
            stale_end: false,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        let free = !Self::locked(s);
        for (c, client) in s.clients.iter().enumerate() {
            match client {
                Client::Ready if self.head => out.push(Action::Probe(c)),
                Client::Ready | Client::Probed(_) if free => out.push(Action::Deliver(c)),
                _ => {}
            }
        }
        let running = s.tasks.contains(&Task::Running);
        for (t, task) in s.tasks.iter().enumerate() {
            let t = t as u8;
            match task {
                Task::Queued if !running => out.push(Action::TaskStart(t)),
                Task::Running => out.push(Action::TaskEnd(t)),
                // `waiting_on` / `ended_turns` find it only while awaited.
                Task::Ended if free && s.db.turn_task == Some(t) => out.push(Action::TurnEnd(t)),
                _ => {}
            }
        }
        if free && s.db.needs_pump {
            out.push(Action::PumpLock);
        }
        if let Some(p) = &s.pump
            && (p.timer == TimerOp::None || s.timer_tx.is_none())
        {
            out.push(Action::PumpCommit);
        }
        if s.timer.is_some() && s.timer_tx.is_none() && (self.head || free) {
            out.push(Action::TimerTake);
        }
        if s.timer_tx.is_some() && free {
            out.push(Action::TimerDeliver);
        }
        if Self::lock_cycle(s) {
            out.push(Action::AbortPump);
            out.push(Action::AbortTimer);
        }
        for (i, e) in s.effects.iter().enumerate() {
            if let EffectRow::Pending { crashed, .. } = e {
                out.push(Action::EffectApply(i));
                out.push(Action::EffectFail(i));
                if !crashed {
                    out.push(Action::EffectCrash(i));
                }
            }
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::Probe(c) => n.clients[c] = Client::Probed(s.db.keys.contains(&"msg".into())),
            Action::Deliver(c) => {
                let probed = match s.clients[c] {
                    Client::Probed(found) => found,
                    // Fixed: probe under the instance lock.
                    _ => s.db.keys.contains(&"msg".into()),
                };
                n.clients[c] = if probed {
                    Client::Duplicate
                } else if s.db.keys.contains(&"msg".into()) {
                    Client::Error
                } else {
                    Self::deliver(&mut n.db, Kind::Message, "", "msg".into());
                    Client::Delivered
                };
            }
            Action::TaskStart(t) => n.tasks[t as usize] = Task::Running,
            Action::TaskEnd(t) => n.tasks[t as usize] = Task::Ended,
            Action::TurnEnd(t) => {
                let before = s.db.clone();
                Self::deliver(&mut n.db, Kind::TurnEnded(t), "", format!("turn:{t}"));
                n.db.turn_task = None;
                n.pump = Some(self.plan(&n, before));
            }
            Action::PumpLock => n.pump = Some(self.plan(s, s.db.clone())),
            Action::PumpCommit => {
                let p = n.pump.take().expect("locked");
                n.db.inbox.retain(|i| !p.settled.contains(&i.seq));
                if p.clears {
                    n.db.needs_pump = false;
                }
                if p.consumed_ends.iter().any(|t| Some(*t) != s.awaited) {
                    n.stale_end = true;
                }
                match p.timer {
                    TimerOp::None => {}
                    TimerOp::Cancel => n.timer = None,
                    TimerOp::Set(v) => n.timer = Some((p.timer_state.clone(), v)),
                }
                for _ in 0..p.turns {
                    if n.tasks.len() >= MAX_TURNS {
                        break;
                    }
                    let t = n.tasks.len() as u8;
                    let busy = n.tasks.iter().any(|x| *x != Task::Ended);
                    n.tasks
                        .push(if busy { Task::Queued } else { Task::Running });
                    n.db.turn_task = Some(t);
                    n.awaited = Some(t);
                }
                for _ in 0..p.transitions {
                    n.effects.push(EffectRow::Pending {
                        attempts: 0,
                        crashed: false,
                    });
                }
                n.snap = p.snap;
            }
            Action::TimerTake => {
                let armed = n.timer.clone().expect("armed");
                if self.head {
                    n.timer_tx = Some(armed);
                } else {
                    // Fixed: timer and instance rows locked together or
                    // skipped, then delivered in one step.
                    n.timer = None;
                    Self::deliver(
                        &mut n.db,
                        Kind::Timeout(armed.1),
                        &armed.0,
                        format!("timer:{}", armed.1),
                    );
                }
            }
            Action::TimerDeliver => {
                let (state, visit) = n.timer_tx.take().expect("taken");
                if n.timer.as_ref() == Some(&(state.clone(), visit)) {
                    n.timer = None;
                }
                Self::deliver(
                    &mut n.db,
                    Kind::Timeout(visit),
                    &state,
                    format!("timer:{visit}"),
                );
            }
            Action::AbortPump => {
                let p = n.pump.take().expect("locked");
                n.db = *p.before;
            }
            Action::AbortTimer => n.timer_tx = None,
            Action::EffectApply(i) => n.effects[i] = EffectRow::Applied,
            Action::EffectCrash(i) => {
                if let EffectRow::Pending { attempts, .. } = n.effects[i] {
                    n.effects[i] = EffectRow::Pending {
                        attempts,
                        crashed: true,
                    };
                }
            }
            Action::EffectFail(i) => {
                if let EffectRow::Pending { attempts, crashed } = n.effects[i] {
                    n.effects[i] = if attempts + 1 >= EFFECT_ATTEMPTS {
                        EffectRow::Failed
                    } else {
                        EffectRow::Pending {
                            attempts: attempts + 1,
                            crashed,
                        }
                    };
                }
            }
        }
        (n != *s).then_some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            // INV-INBOX-2: a repeated dedupe key returns the first receipt.
            Property::always(
                "a duplicate delivery gets a receipt",
                |_: &Inbox, s: &State| !s.clients.contains(&Client::Error),
            ),
            // INV-INBOX-3 (safety form): with the flag down and no pump in
            // flight, nothing pending is something the machine would settle.
            Property::always("no lost wakeup", |m: &Inbox, s: &State| {
                s.db.needs_pump || s.pump.is_some() || {
                    let snap = Inbox::snapshot(&s.snap);
                    if snap.completed {
                        s.db.inbox.is_empty()
                    } else {
                        !m.would_progress(&s.snap, &s.db.inbox)
                    }
                }
            }),
            // INV-INBOX-4.
            Property::always(
                "a stale turn end never ends a later turn",
                |_: &Inbox, s: &State| !s.stale_end,
            ),
            // The lock order is acyclic: no transaction waits on another
            // that waits on it.
            Property::always("no lock cycle", |_: &Inbox, s: &State| {
                !Inbox::lock_cycle(s)
            }),
            // INV-INBOX-3, 6 (liveness, in the terminal states of the
            // bounded model): when nothing can happen, the inbox is settled
            // as far as the machine wants and no effect is left pending.
            Property::always("quiescence settles everything", |m: &Inbox, s: &State| {
                !m.quiet(s)
                    || (!s
                        .effects
                        .iter()
                        .any(|e| matches!(e, EffectRow::Pending { .. }))
                        && !m.would_progress(&s.snap, &s.db.inbox)
                        && (!Inbox::snapshot(&s.snap).completed || s.db.inbox.is_empty()))
            }),
            Property::sometimes("the machine completes", |_: &Inbox, s: &State| {
                Inbox::snapshot(&s.snap).completed
            }),
            Property::sometimes("a timeout starts the retry turn", |_: &Inbox, s: &State| {
                Inbox::snapshot(&s.snap).state == "retrying"
            }),
            Property::sometimes("an effect applies", |_: &Inbox, s: &State| {
                s.effects.contains(&EffectRow::Applied)
            }),
        ]
    }
}

#[test]
fn the_inbox_protocol_holds() {
    common::verify("inbox", Inbox::new(false));
}

/// The protocol as it was on HEAD (9f1f53c9): each counterexample is a
/// defect the model found, fixed in this change and pinned by a Postgres
/// regression test.
#[test]
fn the_head_inbox_protocol_had_three_defects() {
    let e = common::explore("inbox-head", Inbox::new(true));
    let mut found = e.violated.clone();
    found.sort_unstable();
    assert_eq!(
        found,
        [
            "a duplicate delivery gets a receipt",
            "no lock cycle",
            "no lost wakeup",
            "quiescence settles everything",
        ]
    );
}
