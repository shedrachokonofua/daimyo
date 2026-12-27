//! Places that an app holds by its own key (INV-LEASE-8..12), as Cicada uses
//! them for an intent: two records in two databases.
//!
//! Daimyo's record is the place. Cicada's is the epoch of the intent. What is
//! true after a crash:
//!
//! - **who may start** is Daimyo's to say. The swarm is created in the
//!   transaction that checks the place and lets it follow the swarm, so no
//!   work starts without one, whatever Cicada missed;
//! - **whether work rests** is Cicada's to say. Its regular look gives back
//!   the place of an epoch that rests, and goes on with one that works without
//!   it. Work that goes on never waits, and may put the group above its
//!   capacity. Only a key that held a place in the group before can do so, or
//!   one whose swarm runs already: work from before the group had a limit,
//!   which is the second initial state.
//!
//! One intent in full, another (`other`) that only asks, works and ends, and
//! one group of each kind with one place. Any call may arrive twice, the
//! second time at any later moment. One crash of the waiting run, one lost
//! call, one change of swarm with a gap in which the `ttl` may pass, and one
//! agent turn in its own group.

mod common;

use std::collections::BTreeMap;

use daimyo_kernel::lease::{Rules, Waiter, places};
use stateright::{Model, Property};

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Group {
    Investigations,
    Intents,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Follows {
    Run,
    Swarm(u8),
    /// Ends when the `ttl` passes.
    Nothing,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Status {
    Waiting,
    Held,
    /// Given back or lost by work that may go on.
    Resting,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
struct Place {
    group: Group,
    status: Status,
    number: u8,
    follows: Follows,
}

/// Cicada's record.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Epoch {
    /// Its investigation has a place and runs.
    Investigating,
    /// A run asks, or waits, for the intent's place.
    Asking,
    Working,
    /// Its first swarm failed; the next is to come.
    Changing,
    /// Only the owner can bring it on.
    Resting,
    /// The owner answered, or its place was lost: it goes on.
    Resuming,
    Closed,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Call {
    Rest(u8),
    /// A handover or ask that names the number it knew.
    Put(Group, u8),
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct State {
    place: Option<Place>,
    numbers: u8,
    run: bool,
    /// Swarms alive.
    swarms: Vec<u8>,
    made: u8,
    epoch: Epoch,
    /// The number Cicada was last told.
    known: u8,
    /// Copies of calls that are still on their way.
    late: Vec<Call>,
    /// `None`: not asked yet or over; else whether it holds the intent place.
    other: Option<bool>,
    other_left: bool,
    crashed: bool,
    lost: bool,
    changed: bool,
    rested: bool,
    /// Ghosts.
    turn: bool,
    unplaced_start: bool,
    /// New work that got round the line by saying that it goes on.
    cheated: bool,
    late_hit: bool,
    /// A place ended although Cicada did not ask.
    ended: bool,
    went_on: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum Action {
    /// The run asks for the intent place: a handover when it has one.
    Ask,
    Fill,
    RunCrash,
    RunEnds,
    NewRun,
    CreateSwarm,
    Finish,
    Detach,
    CloseSwarm,
    TtlPasses,
    Rest,
    GiveBack,
    LoseGiveBack,
    OwnerAnswers,
    GoOn,
    Look,
    Late(usize),
    OtherAsks,
    OtherEnds,
    TurnStarts,
    TurnEnds,
}

struct Places {
    /// Whether calls carry the number (`false`: as in the first design).
    numbered: bool,
}

impl Places {
    fn rest(&self, n: &mut State, number: u8, late: bool) {
        if let Some(p) = &mut n.place
            && (!self.numbered || p.number == number)
            && p.status == Status::Held
        {
            n.late_hit |= late && p.number != number;
            p.status = Status::Resting;
        }
    }

    /// `continuing: true`. Refused for a key that never held a place here,
    /// unless its swarm runs already.
    fn go_on(n: &mut State) -> bool {
        if n.place.is_none()
            && let Some(swarm) = n.swarms.first()
        {
            n.numbers += 1;
            n.place = Some(Place {
                group: Group::Intents,
                status: Status::Held,
                number: n.numbers,
                follows: Follows::Swarm(*swarm),
            });
            n.went_on = true;
            return true;
        }
        let Some(p) = &mut n.place else { return false };
        if p.group != Group::Intents || p.status == Status::Waiting {
            return false;
        }
        if p.status == Status::Resting {
            n.numbers += 1;
            p.number = n.numbers;
            p.status = Status::Held;
            n.went_on = true;
            n.cheated |= n.made == 0;
        }
        true
    }

    fn put(&self, n: &mut State, group: Group, number: Option<u8>, late: bool) {
        match &mut n.place {
            Some(p) if p.group == group => {}
            Some(p) => {
                if !self.numbered || number == Some(p.number) {
                    n.late_hit |= late && number != Some(p.number);
                    n.numbers += 1;
                    p.group = group;
                    p.status = Status::Waiting;
                    p.number = n.numbers;
                }
            }
            // A copy that names a place that is gone asks for nothing.
            None if number.is_some() => {}
            None => {
                n.numbers += 1;
                n.place = Some(Place {
                    group,
                    status: Status::Waiting,
                    number: n.numbers,
                    follows: Follows::Run,
                });
            }
        }
    }

    /// Ends a place that Cicada did not give back.
    fn end(n: &mut State) {
        n.ended = true;
        match &mut n.place {
            Some(p) if p.status != Status::Waiting => {
                p.status = Status::Resting;
                p.follows = Follows::Nothing;
            }
            _ => n.place = None,
        }
    }

    fn held(n: &State) -> bool {
        n.place
            .is_some_and(|p| p.status == Status::Held && p.group == Group::Intents)
    }

    /// Whether the intent has, or waits for, its place.
    fn mine(s: &State) -> bool {
        s.place
            .is_some_and(|p| p.group == Group::Intents && p.status != Status::Resting)
    }

    fn close(n: &mut State, swarm: u8) {
        n.swarms.retain(|s| *s != swarm);
        if n.place.is_some_and(|p| p.follows == Follows::Swarm(swarm)) {
            Self::end(n);
        }
    }

    fn fill(n: &mut State) {
        if let Some(p) = &mut n.place
            && p.group == Group::Investigations
        {
            p.status = Status::Held;
        }
        let mine = n
            .place
            .filter(|p| p.group == Group::Intents && p.status != Status::Resting)
            .map(|p| p.status == Status::Held);
        let running: Vec<&str> = [(mine, "mine"), (n.other, "other")]
            .iter()
            .filter(|(p, _)| *p == Some(true))
            .map(|(_, k)| *k)
            .collect();
        // The intent under way is the older work.
        let waiting: Vec<Waiter<'_>> = [(mine, "mine", 2), (n.other, "other", 1)]
            .iter()
            .filter(|(p, _, _)| *p == Some(false))
            .map(|&(_, key, age)| Waiter {
                preferred: false,
                order_key: None,
                priority: 3,
                key,
                waited: 0,
                age,
            })
            .collect();
        let rules = Rules {
            capacity: 1,
            extra: 0,
            extra_for: &[],
            overdue: 9,
        };
        for i in places(&rules, &running, &BTreeMap::new(), &waiting) {
            if waiting[i].key == "other" {
                n.other = Some(true);
            } else if let Some(p) = &mut n.place {
                p.status = Status::Held;
            }
        }
    }

    fn settled(s: &State) -> bool {
        s.epoch == Epoch::Closed && s.place.is_none() && s.other_left && !s.turn
    }
}

impl Model for Places {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let new = State {
            place: Some(Place {
                group: Group::Investigations,
                status: Status::Held,
                number: 1,
                follows: Follows::Run,
            }),
            numbers: 1,
            run: true,
            swarms: vec![],
            made: 0,
            epoch: Epoch::Investigating,
            known: 1,
            late: vec![],
            other: None,
            other_left: false,
            crashed: false,
            lost: false,
            changed: false,
            rested: false,
            unplaced_start: false,
            late_hit: false,
            ended: false,
            went_on: false,
            turn: false,
            cheated: false,
        };
        let from_before = State {
            place: None,
            numbers: 0,
            known: 0,
            run: false,
            swarms: vec![1],
            made: 1,
            epoch: Epoch::Working,
            ..new.clone()
        };
        vec![new, from_before]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        out.push(Action::Fill);
        out.push(Action::Look);
        if s.run {
            if s.epoch == Epoch::Investigating || (s.epoch == Epoch::Asking && !Self::mine(s)) {
                out.push(Action::Ask);
            }
            if s.epoch == Epoch::Asking && s.swarms.is_empty() && Self::held(s) {
                out.push(Action::CreateSwarm);
            }
            if !s.crashed {
                out.push(Action::RunCrash);
            }
            if s.epoch == Epoch::Working {
                out.push(Action::RunEnds);
            }
        } else if matches!(s.epoch, Epoch::Investigating | Epoch::Asking) {
            out.push(Action::NewRun);
        }
        if s.epoch == Epoch::Working {
            out.push(Action::Finish);
            if !s.turn {
                out.push(Action::TurnStarts);
            }
            if !s.changed && Self::held(s) {
                out.push(Action::Detach);
            }
            if !s.rested {
                out.push(Action::Rest);
            }
        }
        if s.epoch == Epoch::Changing {
            if s.swarms.is_empty() {
                out.push(Action::CreateSwarm);
            } else {
                out.push(Action::CloseSwarm);
            }
            if Self::held(s) && s.place.is_some_and(|p| p.follows == Follows::Nothing) {
                out.push(Action::TtlPasses);
            }
        }
        if s.epoch == Epoch::Resting {
            if Self::held(s) {
                out.push(Action::GiveBack);
                if !s.lost {
                    out.push(Action::LoseGiveBack);
                }
            }
            out.push(Action::OwnerAnswers);
        }
        if s.epoch == Epoch::Resuming {
            out.push(Action::GoOn);
        }
        if s.turn {
            out.push(Action::TurnEnds);
        }
        for i in 0..s.late.len() {
            out.push(Action::Late(i));
        }
        match s.other {
            None if !s.other_left => out.push(Action::OtherAsks),
            Some(true) => out.push(Action::OtherEnds),
            _ => {}
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::Ask => {
                let number = s.place.map(|p| p.number);
                if s.place.is_some_and(|p| p.status == Status::Resting) && s.made > 0 {
                    n.epoch = Epoch::Resuming;
                    return Some(n);
                }
                self.put(&mut n, Group::Intents, number, false);
                n.epoch = Epoch::Asking;
                n.known = n.numbers;
                if let Some(number) = number {
                    // The first call may come again, late.
                    n.late.push(Call::Put(Group::Investigations, number));
                }
            }
            Action::Fill => Self::fill(&mut n),
            Action::RunCrash | Action::RunEnds => {
                n.crashed |= action == Action::RunCrash;
                n.run = false;
                if s.place.is_some_and(|p| p.follows == Follows::Run) {
                    Self::end(&mut n);
                }
            }
            Action::NewRun => n.run = true,
            // One transaction in Daimyo: refused without a held place.
            Action::CreateSwarm => {
                if !Self::held(s) {
                    // Refused: it asks again, as work under way.
                    n.epoch = Epoch::Resuming;
                    return Some(n);
                }
                n.made += 1;
                n.swarms.push(n.made);
                n.unplaced_start |= !Self::held(s);
                if let Some(p) = &mut n.place {
                    p.follows = Follows::Swarm(n.made);
                }
                n.epoch = Epoch::Working;
            }
            Action::Finish => {
                n.epoch = Epoch::Closed;
                for swarm in s.swarms.clone() {
                    Self::close(&mut n, swarm);
                }
            }
            Action::Detach => {
                n.changed = true;
                n.epoch = Epoch::Changing;
                if let Some(p) = &mut n.place {
                    p.follows = Follows::Nothing;
                }
            }
            Action::CloseSwarm => {
                for swarm in s.swarms.clone() {
                    Self::close(&mut n, swarm);
                }
            }
            Action::TtlPasses => Self::end(&mut n),
            Action::Rest => {
                n.rested = true;
                n.epoch = Epoch::Resting;
            }
            Action::GiveBack => {
                let number = s.place?.number;
                self.rest(&mut n, number, false);
                n.late.push(Call::Rest(number));
            }
            Action::LoseGiveBack => {
                n.lost = true;
                n.epoch = Epoch::Resuming;
            }
            Action::OwnerAnswers => n.epoch = Epoch::Resuming,
            Action::GoOn => {
                if !Self::go_on(&mut n) {
                    n.epoch = Epoch::Asking;
                    n.run = true;
                    return Some(n);
                }
                n.epoch = Epoch::Working;
                if let Some(p) = &mut n.place {
                    match s.swarms.first() {
                        Some(swarm) => p.follows = Follows::Swarm(*swarm),
                        // Between two swarms: a run carries it to the next.
                        None => {
                            n.run = true;
                            n.epoch = Epoch::Asking;
                            p.follows = Follows::Run;
                        }
                    }
                }
            }
            // Cicada compares both records every two minutes.
            Action::Look => match s.epoch {
                Epoch::Resting => {
                    if let Some(p) = s.place {
                        self.rest(&mut n, p.number, false);
                    }
                }
                Epoch::Working if !Self::held(s) => {
                    Self::go_on(&mut n);
                    if let (Some(p), Some(swarm)) = (&mut n.place, s.swarms.first()) {
                        p.follows = Follows::Swarm(*swarm);
                    }
                }
                Epoch::Closed => n.place = None,
                _ => {}
            },
            Action::Late(i) => match n.late.remove(i) {
                Call::Rest(number) => self.rest(&mut n, number, true),
                Call::Put(group, number) => self.put(&mut n, group, Some(number), true),
            },
            Action::OtherAsks => n.other = Some(false),
            Action::OtherEnds => {
                n.other = None;
                n.other_left = true;
            }
            Action::TurnStarts => n.turn = true,
            Action::TurnEnds => n.turn = false,
        }
        (n != *s).then_some(n)
    }

    fn within_boundary(&self, s: &State) -> bool {
        s.numbers <= 7 && s.late.len() <= 2
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "no swarm starts without a place",
                |_: &Places, s: &State| !s.unplaced_start,
            ),
            Property::always(
                "the capacity holds unless work under way went on",
                |_: &Places, s: &State| {
                    usize::from(Places::held(s)) + usize::from(s.other == Some(true)) <= 1
                        || s.went_on
                },
            ),
            Property::always(
                "a late call never touches a newer place",
                |_: &Places, s: &State| !s.late_hit,
            ),
            Property::always("work under way has its place", |m: &Places, s: &State| {
                // As soon as Cicada looked, and always while no copy was late.
                s.epoch != Epoch::Working
                    || Places::held(s)
                    || m.next_state(s, Action::Look)
                        .is_some_and(|n| Places::held(&n))
            }),
            Property::always("only work under way goes on", |_: &Places, s: &State| {
                !s.cheated
            }),
            Property::always(
                "nothing freezes and nothing leaks",
                |m: &Places, s: &State| {
                    let mut a = vec![];
                    m.actions(s, &mut a);
                    a.into_iter().any(|a| m.next_state(s, a).is_some()) || Places::settled(s)
                },
            ),
            Property::sometimes(
                "the place passes from the run to the swarm",
                |_: &Places, s: &State| !s.run && Places::held(s) && !s.ended,
            ),
            Property::sometimes(
                "a second swarm carries on in the same place",
                |_: &Places, s: &State| s.made == 2 && !s.ended,
            ),
            Property::sometimes("rested work comes back", |_: &Places, s: &State| {
                s.rested && s.epoch == Epoch::Working
            }),
            Property::sometimes(
                "an intent keeps its place between turns",
                |_: &Places, s: &State| s.epoch == Epoch::Working && Places::held(s) && !s.turn,
            ),
            Property::sometimes("everything ends", |_: &Places, s: &State| {
                Places::settled(s)
            }),
        ]
    }
}

#[test]
fn places_held_by_an_app_hold() {
    common::verify("lease-places", Places { numbered: true });
}

#[test]
fn a_call_without_a_number_could_end_a_newer_place() {
    let e = common::explore("lease-places-unnumbered", Places { numbered: false });
    assert!(
        e.violated
            .contains(&"a late call never touches a newer place")
    );
}

/// A group of one, with one extra place, three overdue waiters and urgent work
/// that keeps coming. Its owner may pause it once, with capacity 0.
#[derive(Clone)]
struct Urgent;

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Line {
    old: [Old; 3],
    urgent_waits: u8,
    urgent_runs: u8,
    urgent_left: u8,
    paused: Pause,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Pause {
    NotYet,
    Now,
    Over,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Old {
    Waits,
    Has,
    Over,
}

#[derive(Clone, Debug, PartialEq)]
enum Move {
    Urgent,
    Fill,
    OldEnds(usize),
    UrgentEnds,
    Pause,
    GoOn,
}

impl Model for Urgent {
    type State = Line;
    type Action = Move;

    fn init_states(&self) -> Vec<Line> {
        vec![Line {
            old: [Old::Waits; 3],
            urgent_waits: 0,
            urgent_runs: 1,
            urgent_left: 5,
            paused: Pause::NotYet,
        }]
    }

    fn actions(&self, s: &Line, out: &mut Vec<Move>) {
        out.push(Move::Fill);
        match s.paused {
            Pause::NotYet => out.push(Move::Pause),
            Pause::Now => out.push(Move::GoOn),
            Pause::Over => {}
        }
        if s.urgent_left > 0 {
            out.push(Move::Urgent);
        }
        if s.urgent_runs > 0 {
            out.push(Move::UrgentEnds);
        }
        for i in 0..3 {
            if s.old[i] == Old::Has {
                out.push(Move::OldEnds(i));
            }
        }
    }

    fn next_state(&self, s: &Line, action: Move) -> Option<Line> {
        let mut n = s.clone();
        match action {
            Move::Urgent => {
                n.urgent_left -= 1;
                n.urgent_waits += 1;
            }
            Move::Pause => n.paused = Pause::Now,
            Move::GoOn => n.paused = Pause::Over,
            Move::UrgentEnds => n.urgent_runs -= 1,
            Move::OldEnds(i) => n.old[i] = Old::Over,
            Move::Fill => {
                let mut running = vec!["u"; s.urgent_runs.into()];
                running.extend(s.old.iter().filter(|o| **o == Old::Has).map(|_| "o"));
                let old: Vec<usize> = (0..3).filter(|&i| s.old[i] == Old::Waits).collect();
                let mut waiting: Vec<Waiter<'_>> = old
                    .iter()
                    .map(|&i| Waiter {
                        preferred: false,
                        order_key: None,
                        priority: 3,
                        key: "o",
                        waited: 30 - i64::try_from(i).unwrap_or(0),
                        age: 30,
                    })
                    .collect();
                waiting.extend((0..s.urgent_waits).map(|_| Waiter {
                    preferred: false,
                    order_key: None,
                    priority: 1,
                    key: "u",
                    waited: 0,
                    age: 0,
                }));
                let rules = Rules {
                    capacity: usize::from(s.paused != Pause::Now),
                    extra: 1,
                    extra_for: &[1, 2],
                    overdue: 10,
                };
                for i in places(&rules, &running, &BTreeMap::new(), &waiting) {
                    match old.get(i) {
                        Some(&i) => n.old[i] = Old::Has,
                        None => {
                            n.urgent_waits -= 1;
                            n.urgent_runs += 1;
                        }
                    }
                }
            }
        }
        (n != *s).then_some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        fn used(s: &Line) -> usize {
            usize::from(s.urgent_runs) + s.old.iter().filter(|o| **o == Old::Has).count()
        }
        vec![
            Property::always(
                "never more than the capacity and the extra",
                |_: &Urgent, s: &Line| used(s) <= 2,
            ),
            Property::always(
                "urgent work never passes overdue work",
                |_: &Urgent, s: &Line| {
                    // The first place that is free goes to who is overdue.
                    let n = Urgent.next_state(s, Move::Fill);
                    n.is_none_or(|n| n.urgent_runs == s.urgent_runs || !n.old.contains(&Old::Waits))
                },
            ),
            Property::always(
                "overdue work starts the oldest first",
                |_: &Urgent, s: &Line| {
                    s.old
                        .windows(2)
                        .all(|w| w[0] != Old::Waits || w[1] == Old::Waits)
                },
            ),
            Property::always("a paused group starts nobody", |_: &Urgent, s: &Line| {
                s.paused != Pause::Now || Urgent.next_state(s, Move::Fill).is_none()
            }),
            Property::sometimes(
                "what ran ends while the group is paused",
                |_: &Urgent, s: &Line| s.paused == Pause::Now && used(s) == 0,
            ),
            Property::always("the group never freezes", |m: &Urgent, s: &Line| {
                let mut a = vec![];
                m.actions(s, &mut a);
                a.into_iter()
                    .any(|a| a != Move::Pause && m.next_state(s, a).is_some())
                    || (s.urgent_waits == 0 && s.old.iter().all(|o| *o == Old::Over))
            }),
            Property::sometimes(
                "urgent work takes the extra place",
                |_: &Urgent, s: &Line| s.urgent_runs == 2,
            ),
            Property::sometimes(
                "overdue work takes the extra place",
                |_: &Urgent, s: &Line| s.urgent_runs == 1 && s.old.contains(&Old::Has),
            ),
        ]
    }
}

#[test]
fn urgent_work_uses_the_extra_places_and_starves_nobody() {
    common::verify("lease-urgent", Urgent);
}

/// Triage batches need one exclusive lease and one of two places in a group
/// that single signals use as well.
struct Batches {
    /// The lease first, then the place; or some the other way round.
    lease_first: [bool; 3],
}

/// What each batch has: `(lease, place, over)`.
type Held = Vec<(bool, bool, bool)>;

impl Model for Batches {
    type State = Held;
    type Action = (usize, bool);

    fn init_states(&self) -> Vec<Held> {
        vec![vec![(false, false, false); 3]]
    }

    fn actions(&self, _: &Held, out: &mut Vec<(usize, bool)>) {
        out.extend((0..3).flat_map(|i| [(i, false), (i, true)]));
    }

    fn next_state(&self, s: &Held, (i, lease): (usize, bool)) -> Option<Held> {
        let (has_lease, has_place, over) = s[i];
        if over {
            return None;
        }
        let mut n = s.clone();
        if has_lease && has_place {
            n[i] = (false, false, true);
        } else if lease && !has_lease && (self.lease_first[i] || has_place) {
            if s.iter().any(|b| b.0) {
                return None;
            }
            n[i].0 = true;
        } else if !lease && !has_place && (!self.lease_first[i] || has_lease) {
            if s.iter().filter(|b| b.1).count() >= 2 {
                return None;
            }
            n[i].1 = true;
        } else {
            return None;
        }
        Some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("batches never block each other", |m: &Batches, s: &Held| {
                let mut a = vec![];
                m.actions(s, &mut a);
                a.into_iter().any(|a| m.next_state(s, a).is_some()) || s.iter().all(|b| b.2)
            }),
            Property::always(
                "waiting batches leave a place for single signals",
                |_: &Batches, s: &Held| s.iter().filter(|b| b.1).count() <= 1,
            ),
        ]
    }
}

#[test]
fn a_batch_takes_its_lease_before_its_place() {
    let lease_first = [true; 3];
    common::verify("lease-batches", Batches { lease_first });
    let lease_first = [true, false, false];
    let e = common::explore("lease-batches-mixed", Batches { lease_first });
    assert_eq!(e.violated.len(), 2, "{:?}", e.violated);
}

/// Three intents of one priority share one agent place. Each asks again as
/// soon as its turn ends, as an intent with many agents does.
struct Turns {
    /// Whether the last grant of each key counts (`false`: the first design,
    /// in which the oldest work went first among keys with equal places).
    by_last_grant: bool,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Served {
    runs: Option<usize>,
    waits: [bool; 3],
    /// Rank of the last grant, from 1; `0`: never.
    last: [u8; 3],
    /// Grants to others since the key began to wait, by key.
    since: [[u8; 3]; 3],
}

impl Model for Turns {
    type State = Served;
    /// A key asks, or `None`: the running turn ends and the place is given on.
    type Action = Option<usize>;

    fn init_states(&self) -> Vec<Served> {
        vec![Served {
            runs: None,
            waits: [false; 3],
            last: [0; 3],
            since: [[0; 3]; 3],
        }]
    }

    fn actions(&self, s: &Served, out: &mut Vec<Option<usize>>) {
        out.push(None);
        out.extend((0..3).filter(|&k| !s.waits[k]).map(Some));
    }

    fn next_state(&self, s: &Served, action: Option<usize>) -> Option<Served> {
        const KEYS: [&str; 3] = ["oldest", "middle", "newest"];
        let mut n = s.clone();
        if let Some(key) = action {
            n.waits[key] = true;
            n.since[key] = [0; 3];
            return Some(n);
        }
        let keys: Vec<usize> = (0..3).filter(|&k| s.waits[k]).collect();
        let waiting: Vec<Waiter<'_>> = keys
            .iter()
            .map(|&k| Waiter {
                preferred: false,
                order_key: None,
                priority: 3,
                key: KEYS[k],
                waited: 0,
                age: 3 - i64::try_from(k).unwrap_or(0),
            })
            .collect();
        let last: BTreeMap<&str, i64> = (0..3)
            .filter(|&k| self.by_last_grant && s.last[k] > 0)
            .map(|k| (KEYS[k], i64::from(s.last[k])))
            .collect();
        let rules = Rules {
            capacity: 1,
            extra: 0,
            extra_for: &[],
            overdue: 1,
        };
        n.runs = places(&rules, &[], &last, &waiting)
            .first()
            .map(|&i| keys[i]);
        if let Some(key) = n.runs {
            n.waits[key] = false;
            // Only the order of the last grants matters, so ranks stay small.
            let old = s.last[key];
            for rank in &mut n.last {
                *rank -= u8::from(old > 0 && *rank > old);
            }
            n.last[key] = 0;
            n.last[key] = n.last.iter().copied().max().unwrap_or(0) + 1;
            for other in (0..3).filter(|&k| k != key && s.waits[k]) {
                n.since[other][key] = (n.since[other][key] + 1).min(2);
            }
        }
        (n != *s).then_some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "no key gets a second place while another waits for its first",
                |_: &Turns, s: &Served| {
                    (0..3).all(|k| !s.waits[k] || s.since[k].iter().all(|n| *n < 2))
                },
            ),
            Property::sometimes("all three wait while one runs", |_: &Turns, s: &Served| {
                s.runs.is_some() && s.waits == [true; 3]
            }),
        ]
    }
}

#[test]
fn keys_that_ask_again_take_turns() {
    common::verify(
        "lease-turns",
        Turns {
            by_last_grant: true,
        },
    );
    let e = common::explore(
        "lease-turns-oldest-first",
        Turns {
            by_last_grant: false,
        },
    );
    assert_eq!(
        e.violated,
        ["no key gets a second place while another waits for its first"]
    );
}
