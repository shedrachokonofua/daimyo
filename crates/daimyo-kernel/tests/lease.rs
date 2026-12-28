//! INV-LEASE-1..4, 7..9: conflicts, grantability, FIFO promotion, wait
//! cycles and the places of a group, for generated scopes. Resources come from a small segment
//! alphabet so prefixes (`a`, `a/b`) and near-prefixes (`a/bb`) collide.

use daimyo_kernel::lease::{
    Claim, Mode, Rules, Waiter, conflicts, consistent, cycles, grantable, places, promotion,
};
use proptest::prelude::*;
use std::collections::BTreeMap;

fn resource() -> impl Strategy<Value = String> {
    prop::collection::vec(prop_oneof!["a", "b", "bb"], 1..4).prop_map(|s| s.join("/"))
}

fn mode() -> impl Strategy<Value = Mode> {
    prop_oneof![
        Just(Mode::Exclusive),
        Just(Mode::Shared),
        Just(Mode::Capacity)
    ]
}

fn request() -> impl Strategy<Value = (Mode, String, Option<i32>)> {
    (mode(), resource(), prop::option::of(-1i32..4))
}

fn claims(v: &[(Mode, String, Option<i32>)]) -> Vec<Claim<'_>> {
    v.iter()
        .map(|(mode, resource, capacity)| Claim {
            mode: *mode,
            resource,
            capacity: *capacity,
        })
        .collect()
}

/// A scope built by granting requests one at a time through `grantable`.
fn granted_scope(requests: &[(Mode, String, Option<i32>)]) -> Vec<Claim<'_>> {
    let mut held = Vec::new();
    for c in claims(requests) {
        if grantable(&c, &held) {
            held.push(c);
        }
    }
    held
}

proptest! {
    /// INV-LEASE-3: conflict is symmetric, reflexive, and holds exactly on
    /// equality or a `/`-segment prefix.
    #[test]
    fn conflicts_on_segment_prefixes_only(a in resource(), b in resource()) {
        prop_assert_eq!(conflicts(&a, &b), conflicts(&b, &a));
        prop_assert!(conflicts(&a, &a));
        let segs = |s: &str| s.split('/').map(str::to_owned).collect::<Vec<_>>();
        let (sa, sb) = (segs(&a), segs(&b));
        let prefix = sa.len() <= sb.len() && sb[..sa.len()] == sa[..]
            || sb.len() <= sa.len() && sa[..sb.len()] == sb[..];
        prop_assert_eq!(conflicts(&a, &b), prefix);
    }

    /// INV-LEASE-1, 2: any sequence of grants keeps the scope consistent.
    #[test]
    fn grants_keep_exclusion_and_capacity(reqs in prop::collection::vec(request(), 0..10)) {
        let held = granted_scope(&reqs);
        prop_assert!(consistent(&held));
    }

    /// INV-LEASE-2: a later, larger capacity request cannot widen a pool a
    /// holder sized smaller.
    #[test]
    fn capacity_is_the_smallest_declared(small in 1i32..3, large in 3i32..6, n in 0usize..6) {
        let mut held: Vec<Claim<'_>> = Vec::new();
        for i in 0..n {
            let cap = if i == 0 { small } else { large };
            let c = Claim { mode: Mode::Capacity, resource: "pool", capacity: Some(cap) };
            if grantable(&c, &held) { held.push(c); }
        }
        prop_assert!(held.len() <= usize::try_from(small).unwrap());
    }

    /// INV-LEASE-1, 4: promotion keeps the scope consistent, grants in
    /// order, and never lets a waiter overtake an earlier conflicting one.
    #[test]
    fn promotion_is_fifo_and_consistent(
        held_reqs in prop::collection::vec(request(), 0..5),
        waiting_reqs in prop::collection::vec(request(), 0..8),
    ) {
        let held = granted_scope(&held_reqs);
        let waiting = claims(&waiting_reqs);
        let granted = promotion(&held, &waiting);
        prop_assert!(granted.windows(2).all(|w| w[0] < w[1]));
        let mut all = held.clone();
        all.extend(granted.iter().map(|&i| waiting[i]));
        prop_assert!(consistent(&all));
        for &g in &granted {
            for earlier in 0..g {
                if !granted.contains(&earlier) {
                    prop_assert!(
                        !conflicts(waiting[earlier].resource, waiting[g].resource),
                        "waiter {} overtook conflicting waiter {}", g, earlier
                    );
                }
            }
        }
    }

    /// INV-LEASE-6 (decision side): promotion is maximal — a waiter left
    /// waiting either does not fit or sits behind a conflicting waiter.
    #[test]
    fn promotion_strands_no_waiter_that_fits(
        held_reqs in prop::collection::vec(request(), 0..5),
        waiting_reqs in prop::collection::vec(request(), 0..8),
    ) {
        let held = granted_scope(&held_reqs);
        let waiting = claims(&waiting_reqs);
        let granted = promotion(&held, &waiting);
        let mut now = held.clone();
        for (i, w) in waiting.iter().enumerate() {
            if granted.contains(&i) {
                now.push(*w);
                continue;
            }
            let behind = (0..i).any(|e| !granted.contains(&e)
                && conflicts(waiting[e].resource, w.resource));
            prop_assert!(behind || !grantable(w, &now));
        }
    }

    /// INV-LEASE-7: every reported cycle is a real closed walk, and a
    /// graph whose edges all point "forward" has none.
    #[test]
    fn cycles_are_real(edges in prop::collection::vec((0u8..5, 0u8..5), 0..10)) {
        let names: Vec<(String, String)> =
            edges.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect();
        let refs: Vec<(&str, &str)> = names.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
        for cycle in cycles(&refs) {
            // Strongly connected: each member reaches every other.
            for a in &cycle {
                for b in &cycle {
                    prop_assert!(reaches(&refs, a, b), "{} does not reach {}", a, b);
                }
            }
        }
        let forward: Vec<(&str, &str)> = refs.iter().copied().filter(|(a, b)| a < b).collect();
        prop_assert!(cycles(&forward).is_empty());
    }

    /// INV-LEASE-7: any graph with a closed walk reports some cycle.
    #[test]
    fn a_closed_walk_is_reported(edges in prop::collection::vec((0u8..5, 0u8..5), 0..10)) {
        let names: Vec<(String, String)> =
            edges.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect();
        let refs: Vec<(&str, &str)> = names.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
        let has_walk = refs.iter().any(|(a, b)| reaches(&refs, b, a));
        prop_assert_eq!(has_walk, !cycles(&refs).is_empty());
    }
}

/// Whether `to` is reachable from `from` in one or more steps (or `from ==
/// to` for the trivial case within a cycle).
const KEYS: [&str; 3] = ["a", "b", "c"];

fn waiters() -> impl Strategy<Value = Vec<Waiter<'static>>> {
    let one =
        (1i16..=5, 0usize..3, 0i64..20, 0i64..20).prop_map(|(priority, key, waited, more)| {
            Waiter {
                preferred: false,
                order_key: None,
                priority,
                key: KEYS[key],
                waited,
                age: waited + more,
            }
        });
    prop::collection::vec(one, 0..8)
}

/// When each key last got a place, if ever.
fn last() -> impl Strategy<Value = BTreeMap<&'static str, i64>> {
    prop::collection::btree_map(prop::sample::select(&KEYS[..]), 1i64..4, 0..4)
}

prop_compose! {
    fn rules()(
        capacity in 0usize..5,
        extra in 0usize..3,
        extra_for in prop_oneof![Just(&[][..]), Just(&[1][..]), Just(&[1, 2][..])],
    ) -> Rules<'static> {
        Rules { capacity, extra, extra_for, overdue: 10 }
    }
}

fn may_take_extra(rules: &Rules<'_>, w: &Waiter<'_>) -> bool {
    rules.capacity > 0 && (w.waited >= rules.overdue || rules.extra_for.contains(&w.priority))
}

proptest! {
    /// INV-LEASE-6, 8: no waiter gets two places, no grant passes what its
    /// work may use, and whoever may start does.
    #[test]
    fn places_fill_the_group_exactly(
        rules in rules(),
        running in prop::collection::vec(0usize..3, 0..8),
        last in last(),
        waiting in waiters(),
    ) {
        let running: Vec<&str> = running.into_iter().map(|k| KEYS[k]).collect();
        let granted = places(&rules, &running, &last, &waiting);
        let mut once = granted.clone();
        once.sort_unstable();
        once.dedup();
        prop_assert_eq!(once.len(), granted.len());
        for (n, i) in granted.iter().enumerate() {
            let used = running.len() + n;
            let extra = may_take_extra(&rules, &waiting[*i]);
            prop_assert!(used < rules.capacity || (extra && used < rules.capacity + rules.extra));
        }
        let used = running.len() + granted.len();
        for (_, w) in waiting.iter().enumerate().filter(|(i, _)| !granted.contains(i)) {
            let extra = if may_take_extra(&rules, w) { rules.extra } else { 0 };
            prop_assert!(used >= rules.capacity + extra);
        }
    }

    /// The first place goes to the longest overdue; without one to the lowest
    /// priority, then the key with the fewest places, then the key served longest
    /// ago, then the oldest work of that key.
    #[test]
    fn places_go_in_the_order_the_rules_say(
        running in prop::collection::vec(0usize..3, 0..5),
        last in last(),
        waiting in waiters(),
    ) {
        let running: Vec<&str> = running.into_iter().map(|k| KEYS[k]).collect();
        let rules = Rules { capacity: running.len() + 1, extra: 0, extra_for: &[], overdue: 10 };
        if let [first] = places(&rules, &running, &last, &waiting)[..] {
            let held = |w: &Waiter<'_>| running.iter().filter(|k| **k == w.key).count();
            let chosen = &waiting[first];
            for w in &waiting {
                if w.waited >= rules.overdue {
                    prop_assert!(chosen.waited >= w.waited);
                } else if chosen.waited < rules.overdue {
                    prop_assert!(chosen.priority <= w.priority);
                    if chosen.priority == w.priority {
                        prop_assert!(held(chosen) <= held(w));
                        if held(chosen) == held(w) {
                            prop_assert!(last.get(chosen.key) <= last.get(w.key));
                            if chosen.key == w.key {
                                prop_assert!(chosen.age >= w.age);
                            }
                        }
                    }
                }
            }
        }
    }

    /// INV-LEASE-9: once overdue, a waiter is passed over only by one that
    /// waited longer. Only finitely many did, so each waiter gets its turn.
    #[test]
    fn nobody_starves(
        rules in rules(),
        running in prop::collection::vec(0usize..3, 0..5),
        last in last(),
        waiting in waiters(),
    ) {
        let running: Vec<&str> = running.into_iter().map(|k| KEYS[k]).collect();
        let granted = places(&rules, &running, &last, &waiting);
        for (i, w) in waiting.iter().enumerate().filter(|(_, w)| w.waited >= rules.overdue) {
            for other in granted.iter().take_while(|g| **g != i) {
                prop_assert!(waiting[*other].waited >= w.waited);
            }
        }
    }
}

fn reaches(edges: &[(&str, &str)], from: &str, to: &str) -> bool {
    let mut seen = vec![from];
    let mut frontier = vec![from];
    while let Some(n) = frontier.pop() {
        for (a, b) in edges {
            if *a == n {
                if *b == to {
                    return true;
                }
                if !seen.contains(b) {
                    seen.push(b);
                    frontier.push(b);
                }
            }
        }
    }
    from == to && edges.iter().any(|(a, _)| *a == from)
}

/// Every claim over the resources that exercise each relation `conflicts`
/// distinguishes (equal, `/`-segment prefix either way, a non-segment
/// prefix, disjoint), any mode, and no capacity or one of the capacities a
/// scope of at most three claims tells apart (every capacity of 3 or more
/// admits the same pools, every one of 1 or less floors to 1) plus the
/// `i32` extremes.
fn every_claim() -> Vec<Claim<'static>> {
    let resources = ["a", "a/b", "ab", "b"];
    let capacities = [
        None,
        Some(i32::MIN),
        Some(-1),
        Some(0),
        Some(1),
        Some(2),
        Some(3),
        Some(i32::MAX),
    ];
    let mut all = Vec::new();
    for mode in [Mode::Exclusive, Mode::Shared, Mode::Capacity] {
        for resource in resources {
            for capacity in capacities {
                all.push(Claim {
                    mode,
                    resource,
                    capacity,
                });
            }
        }
    }
    all
}

/// INV-LEASE-1, 2, exhaustively for scopes of up to three claims (884,736
/// cases): granting what `grantable` allows keeps a consistent scope
/// consistent. (Kani's proof of this harness is not qualified: see
/// docs/invariants.md, *Exploration bounds*.)
#[test]
fn grants_keep_exclusion_and_capacity_exhaustively() {
    let all = every_claim();
    let check = |held: &[Claim<'static>], want: Claim<'static>| {
        if consistent(held) && grantable(&want, held) {
            let mut after = held.to_vec();
            after.push(want);
            assert!(consistent(&after), "held {held:?}, granted {want:?}");
        }
    };
    for &want in &all {
        check(&[], want);
        for &a in &all {
            check(&[a], want);
            for &b in &all {
                check(&[a, b], want);
            }
        }
    }
}

/// INV-LEASE-1, 4, exhaustively for one held claim and two waiters
/// (884,736 cases): promotion grants in order, never past an earlier
/// conflicting waiter, and leaves the scope consistent.
#[test]
fn promotion_is_fifo_and_consistent_exhaustively() {
    let all = every_claim();
    let held_sets: Vec<Vec<Claim<'static>>> = std::iter::once(Vec::new())
        .chain(all.iter().map(|&h| vec![h]))
        .filter(|h| consistent(h))
        .collect();
    for held in &held_sets {
        for &w0 in &all {
            for &w1 in &all {
                let waiting = [w0, w1];
                let granted = promotion(held, &waiting);
                assert!(granted.windows(2).all(|w| w[0] < w[1]));
                let mut after = held.clone();
                after.extend(granted.iter().map(|&i| waiting[i]));
                assert!(consistent(&after), "held {held:?}, waiting {waiting:?}");
                if granted == [1] {
                    assert!(
                        !conflicts(w0.resource, w1.resource),
                        "{w1:?} overtook {w0:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn explicit_order_cannot_fake_or_suppress_wait_time() {
    let rules = Rules {
        capacity: 5,
        extra: 0,
        extra_for: &[],
        overdue: 10,
    };
    let ordered = |priority, key, order_key, waited| Waiter {
        preferred: false,
        priority,
        key,
        order_key: Some(order_key),
        waited,
        age: waited,
    };
    let waiting = [
        ordered(3, "new", "2026-12-25", 10),
        ordered(4, "low", "2026-12-20", 99),
        ordered(3, "old", "2026-12-21", 1),
        ordered(2, "urgent", "2026-12-26", 0),
    ];
    let last = BTreeMap::from([("old", 42)]);
    assert_eq!(places(&rules, &["old"], &last, &waiting), [1, 0, 3, 2]);
    let full = Rules {
        capacity: 1,
        extra: 1,
        ..rules
    };
    assert_eq!(places(&full, &["old"], &last, &waiting), [1]);
    assert!(places(&full, &["old"], &last, &waiting[2..]).is_empty());
    // Existing unkeyed work retains overdue protection in a mixed group.
    let mut mixed = waiting;
    mixed[1].order_key = None;
    assert_eq!(places(&full, &["old"], &last, &mixed), [1]);
}

proptest! {
    #[test]
    fn explicit_order_is_lexicographic_in_priority_and_key(
        mut waiting in waiters(),
        last in last(),
    ) {
        for w in &mut waiting {
            w.order_key = Some(w.key);
            w.waited %= 10;
        }
        let rules = Rules { capacity: 10, extra: 0, extra_for: &[], overdue: 10 };
        let key = |i: usize| (waiting[i].priority, waiting[i].order_key);
        let mut expected: Vec<_> = (0..waiting.len()).map(key).collect();
        expected.sort_unstable();
        let got: Vec<_> = places(&rules, &["a","a"], &last, &waiting).into_iter().map(key).collect();
        prop_assert_eq!(got, expected);
    }
}

#[test]
fn preference_orders_but_never_reserves_places() {
    let rules = Rules {
        capacity: 10,
        extra: 0,
        extra_for: &[],
        overdue: 10,
    };
    let start = Waiter {
        preferred: false,
        priority: 1,
        key: "plan",
        order_key: Some("a"),
        waited: 0,
        age: 0,
    };
    let finish = Waiter {
        preferred: true,
        priority: 4,
        key: "release",
        order_key: Some("z"),
        ..start
    };
    for n in 0..=10 {
        let mut queue = vec![start; 10];
        queue.extend(vec![finish; n]);
        let granted = places(&rules, &[], &BTreeMap::new(), &queue);
        assert_eq!(granted.len(), 10);
        assert_eq!(granted.iter().filter(|&&i| queue[i].preferred).count(), n);
        assert!(places(&rules, &["active"; 10], &BTreeMap::new(), &queue).is_empty());
    }
    let queue = [
        start,
        finish,
        Waiter {
            priority: 2,
            ..finish
        },
        Waiter {
            order_key: Some("b"),
            ..finish
        },
        Waiter {
            waited: 10,
            ..start
        },
    ];
    assert_eq!(
        places(&rules, &[], &BTreeMap::new(), &queue),
        [4, 2, 3, 1, 0]
    );
}

#[test]
fn explicit_order_key_sorts_ahead_of_missing_order_key() {
    let rules = Rules {
        capacity: 10,
        extra: 0,
        extra_for: &[],
        overdue: 24 * 60 * 60,
    };
    let waiter = |preferred, priority, key, order_key, waited| Waiter {
        preferred,
        priority,
        key,
        order_key,
        waited,
        age: waited,
    };
    let waiting = [
        waiter(false, 3, "unranked", None, 100),
        waiter(false, 3, "later", Some("2026-12-22"), 10),
        waiter(false, 3, "earlier", Some("2026-12-21"), 0),
        waiter(true, 1, "pref-none", None, 50),
        waiter(true, 1, "pref-ordered", Some("b"), 0),
        waiter(false, 5, "starved", None, 24 * 60 * 60),
    ];
    // Overdue unkeyed work still beats everything (24h anti-starvation floor),
    // and within equal (preferred, priority) tiers explicit order keys sort
    // ascending ahead of missing order keys.
    assert_eq!(
        places(&rules, &[], &BTreeMap::new(), &waiting),
        [5, 4, 3, 2, 1, 0]
    );
}
