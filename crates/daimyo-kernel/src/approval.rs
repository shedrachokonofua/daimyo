//! A machine's approvals (`INV-APPROVAL-1`): the lifecycle of one approval
//! a machine's `requestApproval` opened, and when its end reaches the
//! machine as `approvalResolved`. The table, the resolve path (Cedar
//! `approval::resolve`, allowed decisions, form values) and the inbox stay
//! in `daimyo-store`, `daimyo-workflow` and `daimyo-engine`; this module is
//! what they decide with.

/// Where an approval stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum State {
    /// Awaiting a person.
    Open,
    /// A person decided it.
    Resolved,
    /// Its deadline passed first.
    Expired,
    /// The machine stopped or withdrew the question before a decision.
    Canceled,
}

impl State {
    /// Every state.
    pub const ALL: [State; 4] = [
        State::Open,
        State::Resolved,
        State::Expired,
        State::Canceled,
    ];

    /// Parses the stored name.
    pub fn parse(s: &str) -> Option<State> {
        match s {
            "open" => Some(State::Open),
            "resolved" => Some(State::Resolved),
            "expired" => Some(State::Expired),
            "canceled" => Some(State::Canceled),
            _ => None,
        }
    }

    /// The stored name.
    pub fn as_str(self) -> &'static str {
        match self {
            State::Open => "open",
            State::Resolved => "resolved",
            State::Expired => "expired",
            State::Canceled => "canceled",
        }
    }

    /// Whether nothing moves it any more.
    pub fn is_terminal(self) -> bool {
        self != State::Open
    }
}

/// What can happen to an approval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Event {
    /// An authorized person resolves it (the resolve path checked Cedar,
    /// the decision and the form before asking).
    Resolve,
    /// Its deadline passed (the resolve path or the sweep noticed).
    Expire,
    /// Its machine stopped or withdrew this question.
    Cancel,
}

impl Event {
    /// Every event.
    pub const ALL: [Event; 3] = [Event::Resolve, Event::Expire, Event::Cancel];
}

/// The state `event` moves an approval in `from` to, or `None` when it
/// does not apply: only an open approval moves, and it moves once.
///
/// Postcondition (`INV-APPROVAL-1`): `Some(to)` implies `from == Open` and
/// `to.is_terminal()`.
pub fn step(from: State, event: Event) -> Option<State> {
    match (from, event) {
        (State::Open, Event::Resolve) => Some(State::Resolved),
        (State::Open, Event::Expire) => Some(State::Expired),
        (State::Open, Event::Cancel) => Some(State::Canceled),
        _ => None,
    }
}

/// Whether a resolution attempt at `now` meets an approval past its
/// deadline, so it expires instead (times are seconds on one clock; no
/// deadline never expires).
pub fn overdue(expires_at: Option<i64>, now: i64) -> bool {
    expires_at.is_some_and(|at| now >= at)
}

/// Whether a transition is delivered to the machine as `approvalResolved`:
/// it happened (`moved`: this caller won the move out of `open`, so no
/// other end of the same approval is ever delivered), and the machine is
/// still active. A machine that stopped hears nothing more
/// (`INV-INBOX-3`).
pub fn delivers(moved: bool, machine_active: bool) -> bool {
    moved && machine_active
}

/// Whether a machine in `status` keeps its open approvals: only an active
/// one does. A closed, completed or failed machine's are canceled.
pub fn keeps_open(status: &str) -> bool {
    matches!(status, "active" | "faulted")
}

/// What a `requestApproval` does given the machine's open approvals: a key
/// already open names the same request (`Keep`, nothing new is created),
/// otherwise one is created.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Request {
    /// Open a new approval.
    Create,
    /// The key is open: keep that approval.
    Keep,
}

/// See [`Request`].
pub fn request(key_open: bool) -> Request {
    if key_open {
        Request::Keep
    } else {
        Request::Create
    }
}

/// Default allowed decisions.
pub const DEFAULT_DECISIONS: [&str; 2] = ["approve", "deny"];

/// The longest `timeout`, seconds (30 days).
pub const MAX_TIMEOUT_SECS: u64 = 30 * 24 * 3600;

/// Most allowed decisions.
pub const MAX_DECISIONS: usize = 16;

/// Most literal assignees.
pub const MAX_ASSIGNEES: usize = 32;

/// Whether a correlation key is well-formed: 1-128 of `A-Z a-z 0-9 _ . : -`.
pub fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 128
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
}

/// Whether a decision list is usable: 1 to [`MAX_DECISIONS`] distinct,
/// non-empty names.
pub fn valid_decisions(decisions: &[&str]) -> bool {
    !decisions.is_empty()
        && decisions.len() <= MAX_DECISIONS
        && decisions.iter().all(|d| !d.is_empty() && d.len() <= 64)
        && decisions
            .iter()
            .enumerate()
            .all(|(i, d)| !decisions[..i].contains(d))
}

/// Whether a literal assignee is one Cedar's `baseline-approval-assignee`
/// can match: `user:<id>` or `group:<id>`.
pub fn valid_assignee(assignee: &str) -> bool {
    let rest = assignee
        .strip_prefix("user:")
        .or_else(|| assignee.strip_prefix("group:"));
    rest.is_some_and(|r| !r.is_empty() && r.len() <= 256 && !r.contains(char::is_whitespace))
}
