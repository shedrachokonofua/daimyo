//! Hierarchical budget arithmetic in integer micro-USD (`INV-BUDGET-1..5`).
//!
//! A budget chain runs leaf first, then each ancestor. Every amount is
//! `i64` micro-USD; every sum and difference saturates, so no input can
//! overflow (`INV-BUDGET-2`). Reading the rows, locking them in a global
//! order and writing reservation legs stay in `daimyo-engine/src/budgets.rs`.

/// One budget on a chain, as the decisions see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Account {
    /// Enabled by its owner.
    pub enabled: bool,
    /// Provider enforcement is in sync.
    pub synced: bool,
    /// Spend limit.
    pub limit: i64,
    /// Spend settled in Daimyo.
    pub settled: i64,
    /// Spend the provider reported.
    pub provider: i64,
    /// Reserved by in-flight tasks and turns (0 where it does not apply).
    pub reserved: i64,
}

impl Account {
    /// Reported spend: the larger of settled and provider spend.
    pub fn reported(&self) -> i64 {
        self.settled.max(self.provider)
    }

    /// What is left after reported spend and reservations (may be negative).
    pub fn remaining(&self) -> i64 {
        self.limit
            .saturating_sub(self.reported().saturating_add(self.reserved))
    }
}

/// Why a chain cannot fund a call, naming the budget (index on the chain).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Refusal {
    /// The budget is disabled.
    Disabled(usize),
    /// Its provider enforcement is not synced.
    Unsynced(usize),
    /// It has no balance left; `remaining` is clamped at 0.
    Exhausted {
        /// The budget.
        index: usize,
        /// Its remaining balance, at least 0.
        remaining: i64,
    },
    /// The chain is empty.
    Empty,
    /// The request rounds to nothing (only when the precondition
    /// `default > 0` is broken).
    Insufficient,
}

/// The smallest remaining balance on `chain`, checking each budget in chain
/// order: disabled, then unsynced, then exhausted (`limit ≤ 0` or nothing
/// remaining).
///
/// Postcondition: `Ok(m)` implies `m > 0` and `m ≤ chain[i].remaining()`
/// for every `i`.
pub fn smallest_remaining(chain: &[Account]) -> Result<i64, Refusal> {
    let mut smallest: Option<i64> = None;
    for (index, account) in chain.iter().enumerate() {
        if !account.enabled {
            return Err(Refusal::Disabled(index));
        }
        if !account.synced {
            return Err(Refusal::Unsynced(index));
        }
        let remaining = account.remaining();
        if account.limit <= 0 || remaining <= 0 {
            return Err(Refusal::Exhausted {
                index,
                remaining: remaining.max(0),
            });
        }
        smallest = Some(smallest.map_or(remaining, |s| s.min(remaining)));
    }
    smallest.ok_or(Refusal::Empty)
}

/// The reservation a task takes on `chain`: what it asked for (`desired`
/// when positive, else `default`), never more than the smallest remaining
/// balance (`INV-BUDGET-1`).
///
/// Precondition: `default > 0`.
/// Postcondition: `Ok(cap)` implies `0 < cap ≤ chain[i].remaining()` for
/// every `i`, and `cap ≤ desired` when `desired > 0`.
pub fn reserve(chain: &[Account], desired: Option<i64>, default: i64) -> Result<i64, Refusal> {
    let smallest = smallest_remaining(chain)?;
    let wanted = desired.filter(|d| *d > 0).unwrap_or(default);
    let cap = wanted.min(smallest);
    if cap <= 0 {
        return Err(Refusal::Insufficient);
    }
    Ok(cap)
}

/// The per-turn cap a minted key carries: the task's reservation (or, when
/// it holds none, the chain's balance), never more than the chain's
/// smallest remaining balance before reservations, and at least 1
/// (`INV-BUDGET-5`). The accounts' `reserved` should be 0 here: a turn
/// spends against its own reservation.
///
/// Postcondition: `Ok(c)` implies `1 ≤ c ≤ smallest_remaining(chain)`.
pub fn turn_cap(chain: &[Account], reservation: Option<i64>) -> Result<i64, Refusal> {
    let smallest = smallest_remaining(chain)?;
    Ok(reservation.unwrap_or(smallest).min(smallest).max(1))
}

/// A budget's reported position (`INV-BUDGET-4`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Report {
    /// Reported spend.
    pub reported: i64,
    /// `max(0, limit − reported)`.
    pub available: i64,
    /// `max(0, reported − limit)`.
    pub overrun: i64,
    /// Provider spend not yet settled: `max(0, provider − settled)`.
    pub unallocated: i64,
}

/// The reported position of `limit` against `settled` and `provider` spend.
///
/// Postcondition: `available ≥ 0`, `overrun ≥ 0`, and at most one of them
/// is positive.
pub fn report(limit: i64, settled: i64, provider: i64) -> Report {
    let reported = settled.max(provider);
    Report {
        reported,
        available: limit.saturating_sub(reported).max(0),
        overrun: reported.saturating_sub(limit).max(0),
        unallocated: provider.saturating_sub(settled).max(0),
    }
}

/// The latest cost entry of a task on a budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CostEntry {
    /// Version (1, 2, …).
    pub version: i64,
    /// Cumulative amount at that version.
    pub amount: i64,
    /// Whether it was the final reading.
    pub is_final: bool,
}

/// What recording a cumulative cost reading does (`INV-BUDGET-3`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CostStep {
    /// The task's cost is already final: nothing changes (a final reading
    /// still settles any reservation leg left over).
    Closed {
        /// Settle leftover legs.
        settle_legs: bool,
    },
    /// An unchanged non-final reading: nothing to write.
    Unchanged,
    /// Write version `version`, roll `delta` up the chain, and settle the
    /// task's reservation legs when `settle_legs`.
    Record {
        /// The new entry's version.
        version: i64,
        /// The amount (clamped at 0) the entry records.
        amount: i64,
        /// What settled spend moves by.
        delta: i64,
        /// Whether the reading is final (settles the legs).
        settle_legs: bool,
    },
}

/// The step that records a cumulative `amount` after `latest`.
///
/// Postconditions: a final entry is never followed by a `Record`; versions
/// increase by one; over any sequence of `Record`s the deltas sum to the
/// last recorded amount (settled spend never double counts).
pub fn cost_step(latest: Option<CostEntry>, amount: i64, is_final: bool) -> CostStep {
    let amount = amount.max(0);
    match latest {
        Some(entry) if entry.is_final => CostStep::Closed {
            settle_legs: is_final,
        },
        Some(entry) if !is_final && entry.amount == amount => CostStep::Unchanged,
        _ => {
            let (version, prev) = latest.map_or((0, 0), |e| (e.version, e.amount.max(0)));
            CostStep::Record {
                version: version.saturating_add(1),
                amount,
                delta: amount.saturating_sub(prev),
                settle_legs: is_final,
            }
        }
    }
}
