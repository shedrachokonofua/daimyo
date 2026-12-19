//! INV-APPROVAL-1: a machine approval moves out of `open` once, and its end
//! reaches an active machine exactly once.

use daimyo_kernel::approval::{
    Event, Request, State, delivers, keeps_open, overdue, request, step, valid_assignee,
    valid_decisions, valid_key,
};
use proptest::prelude::*;

fn event() -> impl Strategy<Value = Event> {
    proptest::sample::select(Event::ALL.to_vec())
}

fn state() -> impl Strategy<Value = State> {
    proptest::sample::select(State::ALL.to_vec())
}

proptest! {
    /// Only an open approval moves, and only into a terminal state.
    #[test]
    fn only_open_moves_and_only_to_an_end(from in state(), e in event()) {
        match step(from, e) {
            Some(to) => {
                prop_assert_eq!(from, State::Open);
                prop_assert!(to.is_terminal());
            }
            None => prop_assert!(from.is_terminal()),
        }
    }

    /// Whatever races (resolutions, expiries, cancellations, replays) and
    /// whenever the machine stops, an approval ends once, and the machine
    /// hears at most one end: exactly one when it was active at the move,
    /// and that end is the state the approval holds.
    #[test]
    fn an_end_is_delivered_at_most_once_and_is_the_stored_one(
        events in proptest::collection::vec((event(), any::<bool>()), 0..24),
    ) {
        let mut stored = State::Open;
        let mut moves = 0;
        let mut heard: Vec<State> = Vec::new();
        let mut active_at_move = None;
        for (e, active) in events {
            let next = step(stored, e);
            let moved = next.is_some();
            if let Some(to) = next {
                stored = to;
                moves += 1;
                active_at_move = Some(active);
            }
            if delivers(moved, active) {
                heard.push(stored);
            }
        }
        prop_assert!(moves <= 1);
        prop_assert!(heard.len() <= 1);
        prop_assert_eq!(heard.len() == 1, active_at_move == Some(true));
        if let Some(end) = heard.first() {
            prop_assert_eq!(*end, stored);
        }
    }

    /// A deadline is inclusive and no deadline never expires.
    #[test]
    fn overdue_is_inclusive(at in any::<i32>(), now in any::<i32>()) {
        let (at, now) = (i64::from(at), i64::from(now));
        prop_assert_eq!(overdue(Some(at), now), now >= at);
        prop_assert!(!overdue(None, now));
    }

    /// A repeated key keeps the open request; a free key creates one.
    #[test]
    fn a_repeated_key_is_the_same_request(open in any::<bool>()) {
        prop_assert_eq!(request(open) == Request::Keep, open);
    }

    /// Keys are bounded and drawn from a safe alphabet.
    #[test]
    fn keys_are_bounded(key in "[A-Za-z0-9_.:-]{1,128}", junk in "[ /*>\u{e9}]{1,4}") {
        prop_assert!(valid_key(&key));
        let bad = format!("{key}{junk}");
        prop_assert!(!valid_key(&bad));
        prop_assert!(!valid_key(&"k".repeat(129)));
        prop_assert!(!valid_key(""));
    }

    /// Decisions are distinct, non-empty and bounded.
    #[test]
    fn decisions_are_distinct(names in proptest::collection::vec("[a-z]{1,8}", 0..20)) {
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let distinct = refs.iter().enumerate().all(|(i, d)| !refs[..i].contains(d));
        prop_assert_eq!(
            valid_decisions(&refs),
            !refs.is_empty() && refs.len() <= 16 && distinct
        );
    }

    /// Assignees are users or groups, as Cedar's assignee rule matches them.
    #[test]
    fn assignees_are_users_or_groups(id in "[a-z0-9-]{1,16}", other in "[a-z]{1,8}") {
        let (user, group, foreign) =
            (format!("user:{id}"), format!("group:{id}"), format!("{other}:{id}"));
        prop_assert!(valid_assignee(&user));
        prop_assert!(valid_assignee(&group));
        prop_assume!(other != "user" && other != "group");
        prop_assert!(!valid_assignee(&foreign));
        prop_assert!(!valid_assignee("user:"));
    }
}

#[test]
fn only_an_active_machine_keeps_its_approvals() {
    assert!(keeps_open("active"));
    for status in ["closed", "completed", "failed"] {
        assert!(!keeps_open(status));
    }
    for s in State::ALL {
        assert_eq!(State::parse(s.as_str()), Some(s));
    }
}
