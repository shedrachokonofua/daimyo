//! A headless, deterministic harness for machines (roadmap #9).
//!
//! Drives a machine without a database or agents: a simulated clock,
//! recorded effects, mock turn completion, alarms and state timeouts that
//! fire when the clock passes them, and helpers to check that a burst of
//! concurrent events settles the same way in every arrival order.

use chrono::{DateTime, TimeDelta, Utc};
use daimyo_types::crd::AgentTrust;
use daimyo_types::machine::{AuthorKind, EventKind, MachineDef};
use serde_json::{Value, json};

use crate::eval::{self, Decision, Effect, HostContext, InboxItem, Snapshot};

/// A running machine under test.
pub struct Harness {
    /// The definition.
    pub def: MachineDef,
    /// The current snapshot.
    pub snapshot: Snapshot,
    /// Host inputs; `host.now` is the simulated clock.
    pub host: HostContext,
    /// Items not yet settled.
    pub inbox: Vec<InboxItem>,
    /// Every effect applied so far, in order.
    pub effects: Vec<Effect>,
    /// Every decision so far.
    pub decisions: Vec<Decision>,
    alarms: Vec<(String, DateTime<Utc>)>,
    timeout: Option<(String, u64, DateTime<Utc>)>,
    seq: i64,
}

/// An inbox item from a test.
pub fn item(kind: EventKind, name: Option<&str>, payload: Value) -> InboxItem {
    InboxItem {
        id: String::new(),
        seq: 0,
        kind,
        name: name.map(str::to_owned),
        payload,
        author_kind: AuthorKind::User,
        trust: AgentTrust::Private,
        sender: None,
        hop: 0,
        at: DateTime::<Utc>::UNIX_EPOCH,
    }
}

impl Harness {
    /// Starts `def` with `input` at a fixed epoch.
    pub fn start(def: MachineDef, input: Value) -> Result<Self, String> {
        let host = HostContext {
            now: "2026-01-01T00:00:00Z".parse().expect("epoch"),
            ceiling: Default::default(),
        };
        let first = eval::start(&def, input, &host)?;
        let mut h = Self {
            snapshot: first.snapshot.clone(),
            def,
            host,
            inbox: vec![],
            effects: vec![],
            decisions: vec![],
            alarms: vec![],
            timeout: None,
            seq: 0,
        };
        h.apply(first);
        Ok(h)
    }

    /// The active state.
    pub fn state(&self) -> &str {
        &self.snapshot.state
    }

    /// `data`.
    pub fn data(&self) -> &Value {
        &self.snapshot.data
    }

    fn apply(&mut self, decision: Decision) {
        for effect in &decision.effects {
            match effect {
                Effect::Alarm { name, at } => {
                    self.alarms.retain(|(n, _)| n != name);
                    self.alarms.push((name.clone(), *at));
                }
                Effect::CancelAlarm { name } => self.alarms.retain(|(n, _)| n != name),
                Effect::EnterState {
                    state,
                    visit,
                    timeout_at,
                    ..
                } => {
                    self.timeout = timeout_at.map(|at| (state.clone(), *visit, at));
                }
                Effect::Signal {
                    to,
                    name,
                    input,
                    hop,
                } if to == "self" => {
                    let mut it = item(EventKind::Signal, Some(name), input.clone());
                    it.author_kind = AuthorKind::Machine;
                    it.hop = *hop;
                    self.push(it);
                }
                _ => {}
            }
        }
        self.inbox
            .retain(|i| !decision.settled.iter().any(|s| s.id == i.id));
        self.snapshot = decision.snapshot.clone();
        self.effects.extend(decision.effects.iter().cloned());
        self.decisions.push(decision);
    }

    fn push(&mut self, mut it: InboxItem) {
        self.seq += 1;
        it.seq = self.seq;
        if it.id.is_empty() {
            it.id = format!("i{}", self.seq);
        }
        it.at = self.host.now;
        self.inbox.push(it);
    }

    /// Delivers one item and runs the machine until it is quiet.
    pub fn send(&mut self, it: InboxItem) -> Result<&mut Self, String> {
        self.push(it);
        self.run()
    }

    /// Delivers several items at once (a burst) and runs until quiet.
    pub fn burst(&mut self, items: Vec<InboxItem>) -> Result<&mut Self, String> {
        for it in items {
            self.push(it);
        }
        self.run()
    }

    /// Runs until no decision makes progress (at most 256 steps).
    pub fn run(&mut self) -> Result<&mut Self, String> {
        for _ in 0..256 {
            if self.def.supervised()
                && self.decisions.last().is_some_and(|d| {
                    d.settled
                        .iter()
                        .any(|s| s.status == eval::Settlement::DeadLetter)
                })
            {
                return Ok(self);
            }
            let decision = eval::evaluate(&self.def, &self.snapshot, &self.inbox, &self.host)?;
            if !decision.progressed() {
                return Ok(self);
            }
            self.apply(decision);
        }
        Err("the machine did not settle within 256 steps".into())
    }

    /// Ends the running turn with `outcome` (`succeeded`, `failed`, ...) and
    /// `result`, as a mock operation would.
    pub fn end_turn(&mut self, outcome: &str, result: Value) -> Result<&mut Self, String> {
        let mut it = item(
            EventKind::TurnEnded,
            Some(outcome),
            json!({"outcome": outcome, "result": result}),
        );
        it.author_kind = AuthorKind::Engine;
        self.send(it)
    }

    /// Advances the simulated clock, firing due alarms and timeouts in time order.
    pub fn advance(&mut self, by: TimeDelta) -> Result<&mut Self, String> {
        self.host.now += by;
        let now = self.host.now;
        let mut due: Vec<(DateTime<Utc>, InboxItem)> = vec![];
        self.alarms.retain(|(name, at)| {
            if *at <= now {
                let mut it = item(EventKind::Alarm, Some(name), json!({"name": name}));
                it.author_kind = AuthorKind::Engine;
                due.push((*at, it));
                false
            } else {
                true
            }
        });
        if let Some((state, visit, at)) = self.timeout.clone()
            && at <= now
        {
            self.timeout = None;
            let mut it = item(
                EventKind::Timeout,
                None,
                json!({"state": state, "visit": visit}),
            );
            it.author_kind = AuthorKind::Engine;
            due.push((at, it));
        }
        due.sort_by_key(|(at, _)| *at);
        for (_, it) in due {
            self.push(it);
        }
        self.run()
    }

    /// The `RunTurn` effects applied so far.
    pub fn turns(&self) -> Vec<&Effect> {
        self.effects
            .iter()
            .filter(|e| matches!(e, Effect::RunTurn { .. }))
            .collect()
    }
}

/// Every permutation of `items` (for small bursts).
pub fn permutations<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut out = vec![];
    for i in 0..items.len() {
        let mut rest = items.to_vec();
        let head = rest.remove(i);
        for mut tail in permutations(&rest) {
            tail.insert(0, head.clone());
            out.push(tail);
        }
    }
    out
}

/// Delivers `burst` in every arrival order from a fresh start and returns
/// the distinct final `(state, data)` pairs: one entry means the machine is
/// order-insensitive for that burst.
pub fn race(
    def: &MachineDef,
    input: Value,
    burst: &[InboxItem],
) -> Result<Vec<(String, Value)>, String> {
    let mut outcomes: Vec<(String, Value)> = vec![];
    for order in permutations(burst) {
        let mut h = Harness::start(def.clone(), input.clone())?;
        h.burst(order)?;
        let outcome = (h.snapshot.state.clone(), h.snapshot.data.clone());
        if !outcomes.contains(&outcome) {
            outcomes.push(outcome);
        }
    }
    Ok(outcomes)
}
