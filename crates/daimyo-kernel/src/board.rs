//! Board item decisions (`INV-BOARD-1..4, 9`): which updates a caller may
//! make, where the engine's own settlements (lease expiry, cooperative
//! cancel, member runs) move an item, and who may accept finished work. The SQL in `daimyo-store/src/board.rs`
//! applies these; the `board_settle` trigger additionally freezes a settled
//! item in the database.

/// A board item's status.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Status {
    /// Ready to be claimed.
    Open,
    /// Waiting on dependencies or paused.
    Blocked,
    /// Worked on by its assignee.
    InProgress,
    /// A cancel waits for the worker's acknowledgement or turn end.
    CancelRequested,
    /// Settled: done.
    Done,
    /// Settled: failed.
    Failed,
    /// Settled: cancelled.
    Canceled,
}

impl Status {
    /// Every status.
    pub const ALL: [Status; 7] = [
        Status::Open,
        Status::Blocked,
        Status::InProgress,
        Status::CancelRequested,
        Status::Done,
        Status::Failed,
        Status::Canceled,
    ];

    /// Whether the item is settled (its completion is recorded and frozen).
    pub fn is_settled(self) -> bool {
        matches!(self, Status::Done | Status::Failed | Status::Canceled)
    }

    /// Parses the stored name.
    pub fn parse(s: &str) -> Option<Status> {
        Some(match s {
            "open" => Status::Open,
            "blocked" => Status::Blocked,
            "in_progress" => Status::InProgress,
            "cancel_requested" => Status::CancelRequested,
            "done" => Status::Done,
            "failed" => Status::Failed,
            "canceled" => Status::Canceled,
            _ => return None,
        })
    }
}

/// A caller's update to an item (`PATCH` of a swarm item).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Update {
    /// Current status.
    pub from: Status,
    /// Requested status (the current one when unchanged).
    pub to: Status,
    /// The item is `InProgress` under an unexpired lease.
    pub lease_active: bool,
    /// The caller owns the swarm.
    pub by_owner: bool,
    /// The caller is the item's assignee.
    pub by_assignee: bool,
    /// The update reassigns the item.
    pub reassigns: bool,
    /// The update sets a result.
    pub sets_result: bool,
}

/// Why an update is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Refusal {
    /// Another member holds the lease.
    Leased,
    /// `CancelRequested` is reserved for `board.cancel`.
    Reserved,
    /// A pending cancellation ends only in `Done` or `Canceled`, by the
    /// assignee or owner, without reassigning.
    PendingCancel,
    /// A settled item is immutable.
    Settled,
}

/// Whether a caller may make `u`, checked in this order: lease, reserved
/// status, pending cancellation, settlement.
///
/// Postconditions: a settled item never changes status or result
/// (`INV-BOARD-1`); only the owner or the assignee changes an item under an
/// active lease (`INV-BOARD-2`); no caller enters `CancelRequested`.
pub fn update(u: &Update) -> Result<(), Refusal> {
    if u.lease_active && !u.by_owner && !u.by_assignee {
        return Err(Refusal::Leased);
    }
    if u.to == Status::CancelRequested {
        return Err(Refusal::Reserved);
    }
    if u.from == Status::CancelRequested
        && (!matches!(u.to, Status::Done | Status::Canceled)
            || u.reassigns
            || !(u.by_owner || u.by_assignee))
    {
        return Err(Refusal::PendingCancel);
    }
    if u.from.is_settled() && (u.to != u.from || u.sets_result) {
        return Err(Refusal::Settled);
    }
    Ok(())
}

/// How a member workflow run ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RunEnd {
    /// Succeeded.
    Succeeded,
    /// Failed.
    Failed,
    /// Cancelled.
    Canceled,
    /// Timed out.
    TimedOut,
}

/// A settlement the engine makes on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Event {
    /// `board.cancel`; `wait` asks for a cooperative cancel.
    Cancel {
        /// Cooperative.
        wait: bool,
    },
    /// The cancel turn ended (or is gone).
    CancelSettled,
    /// The holder's turn stopped recoverably (lease expired, abandoned,
    /// out of turns); `attempts_left` when another attempt remains.
    Stopped {
        /// Another attempt remains.
        attempts_left: bool,
    },
    /// The holder's turn stopped for a reason that is not retried.
    StoppedFinal,
    /// Delivery to the assignee was refused, or the assignee is gone.
    Undeliverable,
    /// The assignee session closed: its leases return to the pool.
    MemberReleased,
    /// A member workflow run ended.
    RunEnded(RunEnd),
}

/// Where `event` moves an item in `from`; `None` when it does not apply
/// (the SQL's `WHERE` excludes the row).
///
/// Postcondition (`INV-BOARD-1`): `next(s, e) == None` for every settled
/// `s` and every `e`.
pub fn next(from: Status, event: Event) -> Option<Status> {
    if from.is_settled() {
        return None;
    }
    match event {
        Event::Cancel { wait } => match from {
            Status::InProgress if wait => Some(Status::CancelRequested),
            Status::CancelRequested if wait => None,
            _ => Some(Status::Canceled),
        },
        Event::CancelSettled => (from == Status::CancelRequested).then_some(Status::Canceled),
        Event::Stopped { attempts_left } => matches!(from, Status::Open | Status::InProgress)
            .then_some(if attempts_left {
                Status::Open
            } else {
                Status::Failed
            }),
        Event::StoppedFinal | Event::Undeliverable => {
            matches!(from, Status::Open | Status::InProgress).then_some(Status::Failed)
        }
        Event::MemberReleased => (from == Status::InProgress).then_some(Status::Open),
        Event::RunEnded(end) => Some(match end {
            RunEnd::Succeeded => Status::Done,
            RunEnd::Canceled => Status::Canceled,
            RunEnd::Failed | RunEnd::TimedOut => Status::Failed,
        }),
    }
}

/// Whether any decision moves an item from `from` to `to`: a caller's
/// [`update`] or an engine [`next`]. A status may always stay put.
///
/// Postcondition: `legal(s, t)` with `s` settled implies `s == t`.
pub fn legal(from: Status, to: Status) -> bool {
    if from == to {
        return true;
    }
    let by_caller = [true, false].iter().any(|&owner| {
        update(&Update {
            from,
            to,
            lease_active: false,
            by_owner: owner,
            by_assignee: !owner,
            reassigns: false,
            sets_result: false,
        })
        .is_ok()
    });
    let by_engine = EVENTS.iter().any(|&e| next(from, e) == Some(to));
    by_caller || by_engine
}

/// Every engine event, for [`legal`] and exhaustive checks.
pub const EVENTS: [Event; 12] = [
    Event::Cancel { wait: false },
    Event::Cancel { wait: true },
    Event::CancelSettled,
    Event::Stopped {
        attempts_left: false,
    },
    Event::Stopped {
        attempts_left: true,
    },
    Event::StoppedFinal,
    Event::Undeliverable,
    Event::MemberReleased,
    Event::RunEnded(RunEnd::Succeeded),
    Event::RunEnded(RunEnd::Failed),
    Event::RunEnded(RunEnd::Canceled),
    Event::RunEnded(RunEnd::TimedOut),
];

/// Whether a turn that stopped for `reason` may retry its item (another
/// attempt, when one remains): lease expiry, abandonment and running out
/// of turns are recoverable; every other stop is final (`INV-BOARD-3`).
pub fn retryable(reason: &str) -> bool {
    matches!(reason, "lease_expired" | "abandoned" | "max_turns")
}

/// The engine event for a holder's turn that stopped for `reason`.
pub fn stop_event(reason: &str, attempts_left: bool) -> Event {
    if retryable(reason) {
        Event::Stopped { attempts_left }
    } else {
        Event::StoppedFinal
    }
}

/// Whether `acceptor` may accept an item (`INV-BOARD-9`): acceptance is a
/// ruling on finished work by someone other than whoever did it, so the
/// item is `done` and the acceptor is neither its assignee nor the author
/// of its completion. An acceptance is written once (see the store).
///
/// Acceptors are named like completion authors: `owner`, a member alias,
/// `machine:<instance>`, `workflow:<run>`.
pub fn acceptable(
    status: Status,
    assignee: Option<&str>,
    author: Option<&str>,
    acceptor: &str,
) -> bool {
    status == Status::Done
        && !acceptor.is_empty()
        && assignee != Some(acceptor)
        && author != Some(acceptor)
}

/// Maximum number of distinct terminal causes reported for an item.
pub const MAX_CAUSES: usize = 32;

/// Whether the direct prerequisites of an item can all be done.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DependencyState {
    /// Every direct predecessor is done (including an empty set).
    Ready,
    /// At least one outstanding predecessor and no known terminal obstruction.
    Waiting,
    /// A failed or canceled predecessor prevents satisfaction.
    Impossible,
}

impl DependencyState {
    /// Wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Waiting => "waiting",
            Self::Impossible => "impossible",
        }
    }
}

/// Snapshot of a board DAG. Settlement cuts off propagation: a done item
/// satisfies its dependents regardless of its own historical dependencies.
pub struct Dependencies<'a> {
    statuses: std::collections::BTreeMap<&'a str, Status>,
    causes: std::collections::BTreeMap<&'a str, Vec<&'a str>>,
}

impl<'a> Dependencies<'a> {
    /// Build once over the whole swarm, before filtering or windowing.
    /// Walk terminal roots in lexical order. Each node forwards a given
    /// root once and at most MAX_CAUSES roots in total. No recursive DFS.
    pub fn new(items: impl IntoIterator<Item = (&'a str, Status, &'a [String])>) -> Self {
        use std::collections::BTreeMap;
        let mut statuses = BTreeMap::new();
        let mut children = BTreeMap::<&str, Vec<&str>>::new();
        let mut causes = BTreeMap::<&str, Vec<&str>>::new();
        for (id, status, deps) in items {
            statuses.insert(id, status);
            for dep in deps {
                children.entry(dep).or_default().push(id);
            }
        }
        for (&root, status) in &statuses {
            if !matches!(status, Status::Failed | Status::Canceled) {
                continue;
            }
            let mut stack = vec![root];
            while let Some(parent) = stack.pop() {
                for &child in children.get(parent).into_iter().flatten() {
                    let roots = causes.entry(child).or_default();
                    if roots.len() == MAX_CAUSES || roots.last() == Some(&root) {
                        continue;
                    }
                    roots.push(root);
                    if !statuses[child].is_settled() {
                        stack.push(child);
                    }
                }
            }
        }
        Self { statuses, causes }
    }

    /// Resolve the given direct edges, including proposed edges before a
    /// write. Unknown IDs never count as done. Only terminal causes are
    /// returned, sorted, distinct, and bounded even for converging paths.
    pub fn resolve(&self, deps: &[String]) -> (DependencyState, Vec<String>) {
        use std::collections::BTreeSet;
        let mut roots = BTreeSet::new();
        let mut state = DependencyState::Ready;
        for id in deps {
            match self.statuses.get(id.as_str()) {
                Some(Status::Done) => continue,
                Some(Status::Failed | Status::Canceled) => {
                    roots.insert(id.as_str());
                }
                _ => {
                    roots.extend(self.causes.get(id.as_str()).into_iter().flatten().copied());
                }
            }
            state = DependencyState::Waiting;
        }
        if roots.is_empty() {
            (state, Vec::new())
        } else {
            (
                DependencyState::Impossible,
                roots
                    .into_iter()
                    .take(MAX_CAUSES)
                    .map(str::to_owned)
                    .collect(),
            )
        }
    }
}
