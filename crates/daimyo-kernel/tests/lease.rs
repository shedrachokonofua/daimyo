//! INV-LEASE-1..4, 7: conflicts, grantability, FIFO promotion and wait
//! cycles, for generated scopes. Resources come from a small segment
//! alphabet so prefixes (`a`, `a/b`) and near-prefixes (`a/bb`) collide.

use daimyo_kernel::lease::{Claim, Mode, conflicts, consistent, cycles, grantable, promotion};
use proptest::prelude::*;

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
