//! Workflow swarm members against their swarm's lifetime (`INV-BOARD-8`):
//! when a board item starts a member's run, and when the dispatcher cancels
//! one. Lifetime follows ownership: an explicit item cancel always cancels
//! the item's run; a swarm closing is a cascade, and cancels a run only
//! when the member declared `onParentClose: cancel`.

use crate::board::Status;

/// What a swarm closing does to a workflow member's running runs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ClosePolicy {
    /// The runs go on and still record their outcome on their items.
    #[default]
    Abandon,
    /// The runs are cancelled.
    Cancel,
}

impl ClosePolicy {
    /// Parses the stored name.
    pub fn parse(s: &str) -> Option<ClosePolicy> {
        match s {
            "abandon" => Some(ClosePolicy::Abandon),
            "cancel" => Some(ClosePolicy::Cancel),
            _ => None,
        }
    }

    /// The stored name.
    pub fn as_str(self) -> &'static str {
        match self {
            ClosePolicy::Abandon => "abandon",
            ClosePolicy::Cancel => "cancel",
        }
    }
}

/// Whether an item assigned to a workflow member starts a run: it is open,
/// has no run yet, and its swarm is open. A closed swarm starts nothing.
pub fn starts_run(item: Status, has_run: bool, swarm_open: bool) -> bool {
    item == Status::Open && !has_run && swarm_open
}

/// Whether a swarm that would close because its machine completed stays open
/// for this item: a run is still to start for it, and that run is to outlive
/// the swarm. A [`ClosePolicy::Cancel`] run would end with the close anyway.
pub fn delays_completion(item: Status, has_run: bool, policy: ClosePolicy) -> bool {
    policy == ClosePolicy::Abandon && starts_run(item, has_run, true)
}

/// Whether the dispatcher cancels a member's active run: its item was
/// cancelled (whatever the policy), or its swarm is no longer open and the
/// member's policy is [`ClosePolicy::Cancel`].
pub fn cancels_run(item: Status, swarm_open: bool, policy: ClosePolicy) -> bool {
    matches!(item, Status::CancelRequested | Status::Canceled)
        || (!swarm_open && policy == ClosePolicy::Cancel)
}

/// Where a workflow run stands for what it owns (INV-SWARM-OWN-1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RunEnd {
    /// Pending or running: it still owns its swarms.
    Live,
    /// Continued as a new run, which took its swarms over in the same
    /// transaction. Not an end.
    Continued,
    /// Succeeded, failed, canceled or timed out.
    Ended,
}

impl RunEnd {
    /// Classifies a stored workflow run state; `None` for an unknown one.
    pub fn of(state: &str) -> Option<RunEnd> {
        match state {
            "pending" | "running" => Some(RunEnd::Live),
            "continued" => Some(RunEnd::Continued),
            "succeeded" | "failed" | "canceled" | "timed_out" => Some(RunEnd::Ended),
            _ => None,
        }
    }
}

/// Whether a swarm owned by a workflow run closes with it: it is open, its
/// policy is [`ClosePolicy::Cancel`], and its owner has ended. A
/// continuation hands the swarm on and never closes it; an `abandon` swarm
/// outlives its owner (until its own TTL or an explicit close).
pub fn owner_closes(policy: ClosePolicy, owner: RunEnd, swarm_open: bool) -> bool {
    swarm_open && policy == ClosePolicy::Cancel && owner == RunEnd::Ended
}
