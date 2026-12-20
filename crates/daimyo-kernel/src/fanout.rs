//! Board fan-out (`requestBoardMany`) and group barriers (INV-BOARD-10,
//! INV-BOARD-11): the pure decisions the swarm host and the store apply.
//!
//! A fan-out is a batch of items, each with a caller-chosen key, that may
//! wait on each other by key (a DAG inside the batch) or on items that
//! already exist. Only edges inside the batch can close a cycle: an item
//! that exists never waits on one that does not yet.

use std::collections::BTreeMap;

use crate::board::Status;

/// Most items one fan-out creates.
pub const MAX_FANOUT: usize = 100;

/// Longest item key or group name.
pub const MAX_KEY_LEN: usize = 128;

/// One item of a fan-out, as far as planning sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Spec {
    /// The item's key, unique in its swarm.
    pub key: String,
    /// What it waits on: keys in this batch, keys of existing items, or
    /// existing item ids.
    pub blocked_by: Vec<String>,
}

/// Whether `s` is a well-formed item key or group name: 1 to 128 of
/// `A-Z a-z 0-9 _ . : -` (the store's check constraint says the same).
pub fn valid_key(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_KEY_LEN
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
}

/// Plans a fan-out: the order to create its items in, so that each
/// in-batch dependency is created before its dependents (stable: input
/// order among independent items). Refuses an empty or oversized batch, a
/// malformed or repeated key, an item waiting on itself, and a cycle.
pub fn plan(specs: &[Spec], cap: usize) -> Result<Vec<usize>, String> {
    if specs.is_empty() {
        return Err("a fan-out creates at least one item".into());
    }
    if specs.len() > cap {
        return Err(format!(
            "a fan-out creates at most {cap} items, not {}",
            specs.len()
        ));
    }
    let mut index = BTreeMap::new();
    for (i, s) in specs.iter().enumerate() {
        if !valid_key(&s.key) {
            return Err(format!("item key {:?} is malformed", s.key));
        }
        if index.insert(s.key.as_str(), i).is_some() {
            return Err(format!("item key {:?} appears twice", s.key));
        }
    }
    // In-batch edges: `deps[i]` are the batch items `i` waits on.
    let mut deps: Vec<Vec<usize>> = vec![Vec::new(); specs.len()];
    for (i, s) in specs.iter().enumerate() {
        for b in &s.blocked_by {
            if let Some(&j) = index.get(b.as_str()) {
                if i == j {
                    return Err(format!("item {:?} waits on itself", s.key));
                }
                if !deps[i].contains(&j) {
                    deps[i].push(j);
                }
            }
        }
    }
    // Kahn's algorithm, always taking the lowest ready index.
    let mut waiting: Vec<usize> = deps.iter().map(Vec::len).collect();
    let mut order = Vec::with_capacity(specs.len());
    let mut done = vec![false; specs.len()];
    while order.len() < specs.len() {
        let Some(next) = (0..specs.len()).find(|&i| !done[i] && waiting[i] == 0) else {
            let stuck: Vec<&str> = (0..specs.len())
                .filter(|&i| !done[i])
                .map(|i| specs[i].key.as_str())
                .collect();
            return Err(format!("the items {stuck:?} wait on each other in a cycle"));
        };
        done[next] = true;
        order.push(next);
        for (i, d) in deps.iter().enumerate() {
            if !done[i] && d.contains(&next) {
                waiting[i] -= 1;
            }
        }
    }
    Ok(order)
}

/// How a group of board items settled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum GroupOutcome {
    /// Every item is `done`.
    Done,
    /// Some item failed (it wins over a cancellation).
    Failed,
    /// Some item was canceled and none failed.
    Canceled,
}

impl GroupOutcome {
    /// The stored name.
    pub fn as_str(self) -> &'static str {
        match self {
            GroupOutcome::Done => "done",
            GroupOutcome::Failed => "failed",
            GroupOutcome::Canceled => "canceled",
        }
    }
}

/// The barrier of a group (INV-BOARD-11): settled once every item is
/// `done`, or as soon as any item settles failed or canceled (its
/// dependents would otherwise wait forever); open while it is empty.
/// The `board_group_settle` trigger in the store applies the same rule.
pub fn group_outcome(statuses: impl IntoIterator<Item = Status>) -> Option<GroupOutcome> {
    let (mut any, mut all_done, mut failed, mut canceled) = (false, true, false, false);
    for s in statuses {
        any = true;
        all_done &= s == Status::Done;
        failed |= s == Status::Failed;
        canceled |= s == Status::Canceled;
    }
    if failed {
        Some(GroupOutcome::Failed)
    } else if canceled {
        Some(GroupOutcome::Canceled)
    } else if any && all_done {
        Some(GroupOutcome::Done)
    } else {
        None
    }
}

/// Work that remains in a group, independent of its settlement barrier.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Activity {
    /// Running work, including cooperative cancellation still in flight.
    pub running: usize,
    /// Open items with all dependencies satisfied.
    pub runnable: usize,
    /// Items waiting on still-satisfiable dependencies.
    pub waiting: usize,
    /// Idle items obstructed by immutable terminal causes.
    pub impossible: usize,
}

impl Activity {
    /// Count each item once. An explicitly paused, dependency-ready item
    /// needs an external change to become runnable. It contributes no work.
    pub fn observe(&mut self, status: Status, deps: crate::board::DependencyState) {
        use crate::board::DependencyState::*;
        use Status::*;
        let count = match (status, deps) {
            (InProgress | CancelRequested, _) => &mut self.running,
            (Open, Ready) => &mut self.runnable,
            (Open | Blocked, Waiting) => &mut self.waiting,
            (Open | Blocked, Impossible) => &mut self.impossible,
            (Blocked, Ready) | (Done | Failed | Canceled, _) => return,
        };
        *count = count.saturating_add(1);
    }

    /// A live observation. An open group may gain work later.
    pub fn quiescent(&self) -> bool {
        self.running == 0 && self.runnable == 0 && self.waiting == 0
    }
}
