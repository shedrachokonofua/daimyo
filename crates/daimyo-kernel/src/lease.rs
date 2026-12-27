//! Lease decisions (`INV-LEASE-1..4, 7`): which resources conflict, whether
//! a request fits beside what is held, which waiters a scope promotes, and
//! the cycles of a wait-for graph. Persistence, fencing tokens and locking
//! stay in `daimyo-store` (`leases.rs`), which calls these.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

/// How a lease shares its resource.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Mode {
    /// Nothing else conflicting may be held.
    Exclusive,
    /// Other `shared` leases may be held beside it.
    Shared,
    /// Up to a capacity of `capacity` leases on the identical resource.
    Capacity,
}

impl Mode {
    /// Parses the stored name; `None` for anything else.
    pub fn parse(s: &str) -> Option<Mode> {
        match s {
            "exclusive" => Some(Mode::Exclusive),
            "shared" => Some(Mode::Shared),
            "capacity" => Some(Mode::Capacity),
            _ => None,
        }
    }

    /// The stored name.
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Exclusive => "exclusive",
            Mode::Shared => "shared",
            Mode::Capacity => "capacity",
        }
    }
}

/// A lease held or requested, as the decisions see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Claim<'a> {
    /// Sharing mode.
    pub mode: Mode,
    /// Resource key (`/`-separated).
    pub resource: &'a str,
    /// Declared capacity (`Capacity` mode; `None` counts as 1).
    pub capacity: Option<i32>,
}

/// Whether two resources conflict: equal, or one is a `/`-segment prefix of
/// the other (`INV-LEASE-3`). Symmetric and reflexive.
pub fn conflicts(a: &str, b: &str) -> bool {
    a == b
        || a.strip_prefix(b).is_some_and(|rest| rest.starts_with('/'))
        || b.strip_prefix(a).is_some_and(|rest| rest.starts_with('/'))
}

/// The effective capacity of a pool: the smallest capacity declared by a
/// holder that declared one, or by the requester (`None` counts as 1 for
/// the requester), each at least 1 (`INV-LEASE-2`). A later caller asking
/// for more slots cannot widen a pool a holder sized smaller.
fn pool_capacity(held: impl Iterator<Item = Option<i32>>, want: Option<i32>) -> usize {
    let smallest = held
        .flatten()
        .chain(want.or(Some(1)))
        .map(|c| c.max(1))
        .min()
        .unwrap_or(1);
    usize::try_from(smallest).unwrap_or(1)
}

/// Whether `want` can be granted beside `held` (every lease held in its
/// scope).
///
/// - `Exclusive`: nothing conflicting is held;
/// - `Shared`: everything conflicting is `Shared`;
/// - `Capacity`: everything conflicting is `Capacity` on the identical
///   resource, and fewer of them are held than the smallest capacity
///   declared by them or by `want`.
///
/// Postcondition (`INV-LEASE-1, 2`): if `held` satisfies mutual exclusion
/// and capacity, so does `held + [want]` whenever this returns `true`.
pub fn grantable(want: &Claim<'_>, held: &[Claim<'_>]) -> bool {
    let mut conflicting = held.iter().filter(|h| conflicts(h.resource, want.resource));
    match want.mode {
        Mode::Exclusive => conflicting.next().is_none(),
        Mode::Shared => conflicting.all(|h| h.mode == Mode::Shared),
        Mode::Capacity => {
            let pool: Vec<&Claim<'_>> = conflicting.collect();
            if !pool
                .iter()
                .all(|h| h.mode == Mode::Capacity && h.resource == want.resource)
            {
                return false;
            }
            let cap = pool_capacity(pool.iter().map(|h| h.capacity), want.capacity);
            pool.len() < cap
        }
    }
}

/// The waiters (indices into `waiting`, oldest first) a scope grants now,
/// in order: each waiter is granted when it fits beside everything held
/// and everything granted before it, and no earlier waiter whose resource
/// conflicts with it is still waiting (`INV-LEASE-4`, no overtaking).
///
/// Postcondition: the returned indices are strictly increasing, and
/// `held` plus the granted claims still satisfy `INV-LEASE-1, 2`.
pub fn promotion(held: &[Claim<'_>], waiting: &[Claim<'_>]) -> Vec<usize> {
    let mut now: Vec<Claim<'_>> = held.to_vec();
    let mut granted = Vec::new();
    let mut blocked: Vec<&str> = Vec::new();
    for (i, w) in waiting.iter().enumerate() {
        let behind = blocked.iter().any(|b| conflicts(b, w.resource));
        if !behind && grantable(w, &now) {
            now.push(*w);
            granted.push(i);
        } else {
            blocked.push(w.resource);
        }
    }
    granted
}

/// Whether `held` satisfies mutual exclusion and capacity (`INV-LEASE-1,
/// 2`): every conflicting pair is shared/shared or capacity/capacity on one
/// resource, and no capacity pool exceeds its smallest declared capacity.
pub fn consistent(held: &[Claim<'_>]) -> bool {
    for (i, a) in held.iter().enumerate() {
        for b in &held[i + 1..] {
            if !conflicts(a.resource, b.resource) {
                continue;
            }
            let ok = (a.mode == Mode::Shared && b.mode == Mode::Shared)
                || (a.mode == Mode::Capacity
                    && b.mode == Mode::Capacity
                    && a.resource == b.resource);
            if !ok {
                return false;
            }
        }
        if a.mode == Mode::Capacity {
            let pool: Vec<&Claim<'_>> = held
                .iter()
                .filter(|h| h.mode == Mode::Capacity && h.resource == a.resource)
                .collect();
            // Bounded by every declared capacity; a pool where none was
            // declared holds one lease.
            let declared = pool.iter().map(|h| h.capacity);
            let bound = if pool.iter().any(|h| h.capacity.is_some()) {
                pool_capacity(declared, Some(i32::MAX))
            } else {
                1
            };
            if pool.len() > bound {
                return false;
            }
        }
    }
    true
}

/// The simple cycles of a wait-for graph (`waiter → holder` edges), each as
/// its sorted, de-duplicated member list, once per member set
/// (`INV-LEASE-7`). A self-loop is a cycle of one.
///
/// Postcondition: a node set is reported iff some closed walk visits
/// exactly those nodes without repeating one.
pub fn cycles<'a>(edges: &[(&'a str, &'a str)]) -> Vec<Vec<&'a str>> {
    let mut graph: BTreeMap<&'a str, Vec<&'a str>> = BTreeMap::new();
    for (from, to) in edges {
        graph.entry(*from).or_default().push(*to);
    }
    let mut found: BTreeSet<Vec<&'a str>> = BTreeSet::new();
    for &start in graph.keys() {
        // Depth-first from each node, bounded by the node count.
        let mut stack: Vec<(&'a str, Vec<&'a str>)> = vec![(start, vec![start])];
        while let Some((node, path)) = stack.pop() {
            for &next in graph.get(node).into_iter().flatten() {
                if next == start {
                    let mut cycle = path.clone();
                    cycle.sort_unstable();
                    cycle.dedup();
                    found.insert(cycle);
                } else if !path.contains(&next) && path.len() < graph.len() {
                    let mut longer = path.clone();
                    longer.push(next);
                    stack.push((next, longer));
                }
            }
        }
    }
    found.into_iter().collect()
}

/// The priority of work that nobody ranked; 1 goes first, 5 last.
pub const DEFAULT_PRIORITY: i16 = 3;

/// The rules of a lease group: the Org's settings, and nothing of who holds
/// or waits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Rules<'a> {
    /// Places anyone may take; at 0 the group is paused, extra places and all.
    pub capacity: usize,
    /// Places on top of `capacity`, for the priorities in `extra_for` and for
    /// who is overdue.
    pub extra: usize,
    /// The priorities that may take an extra place.
    pub extra_for: &'a [i16],
    /// Seconds after which a waiter goes before any that is not overdue.
    pub overdue: i64,
}

/// One waiter for a place in a lease group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Waiter<'a> {
    /// Prefer this operation within the existing pool. Never reserves capacity.
    pub preferred: bool,
    /// 1 (first) to 5.
    pub priority: i16,
    /// Shares the places of one priority evenly between keys. Everyone without
    /// a key has the empty one, so they count as one key together.
    pub key: &'a str,
    /// Explicit order within a priority. Applies until overdue.
    /// Explicit keys sort ahead of missing keys in ascending byte order.
    pub order_key: Option<&'a str>,
    /// Seconds since it asked.
    pub waited: i64,
    /// Seconds since its work began, which may be long before it asked.
    pub age: i64,
}

impl Waiter<'_> {
    /// Only elapsed queue time counts, never the caller-provided ordering key.
    fn overdue(&self, rules: &Rules<'_>) -> bool {
        self.waited >= rules.overdue
    }
}

/// The waiters (indices into `waiting`) that take a place now, in order, when
/// `running` lists the fairness key of each place in use and `last` a number
/// that grew with each grant, by the key that got it. This alone decides the
/// order in a group:
///
/// 1. an overdue waiter, the longest waiting first;
/// 2. preferred operations first, then the lowest priority number;
/// 3. explicit order keys in ascending byte order, then ordinary work;
/// 4. the fairness key with the fewest places;
/// 5. the key that got a place longest ago, before that one that never did;
/// 6. within a key, the oldest work, then the longest waiting, then the first
///    in `waiting`.
///
/// Postconditions:
/// - a group of capacity 0 gives no place to anyone, overdue or not;
/// - the places in use never exceed `capacity + extra` by a grant, nor
///   `capacity` by one for work that may not take an extra place
///   (`INV-LEASE-8`);
/// - no other waiter that may start is left waiting, whoever is before it
///   (`INV-LEASE-6`);
/// - an overdue waiter is passed over only for one that waited longer
///   (`INV-LEASE-9`).
pub fn places<'a>(
    rules: &Rules<'_>,
    running: &[&'a str],
    last: &BTreeMap<&'a str, i64>,
    waiting: &[Waiter<'a>],
) -> Vec<usize> {
    if rules.capacity == 0 {
        return Vec::new();
    }
    let mut last = last.clone();
    let mut newest = last.values().copied().max().unwrap_or(0);
    let mut holders: BTreeMap<&str, usize> = BTreeMap::new();
    for key in running {
        *holders.entry(key).or_default() += 1;
    }
    let mut left: Vec<usize> = (0..waiting.len()).collect();
    let mut granted: Vec<usize> = Vec::new();
    loop {
        let used = running.len() + granted.len();
        let next = left
            .iter()
            .copied()
            .enumerate()
            .filter(|&(_, i)| {
                let w = &waiting[i];
                let extra = w.overdue(rules) || rules.extra_for.contains(&w.priority);
                used < rules.capacity
                    || (extra && used < rules.capacity.saturating_add(rules.extra))
            })
            .min_by_key(|&(_, i)| {
                let w = &waiting[i];
                let held = holders.get(w.key).copied().unwrap_or(0);
                let in_turn = (!w.overdue(rules)).then_some((
                    !w.preferred,
                    w.priority,
                    (w.order_key.is_none(), w.order_key),
                    held,
                    last.get(w.key).copied(),
                    Reverse(w.age),
                ));
                (in_turn, Reverse(w.waited), i)
            });
        let Some((at, i)) = next else { break };
        left.remove(at);
        *holders.entry(waiting[i].key).or_default() += 1;
        newest += 1;
        last.insert(waiting[i].key, newest);
        granted.push(i);
    }
    granted
}
