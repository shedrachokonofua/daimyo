//! INV-BUDGET-1..5: budget arithmetic over generated chains, including
//! amounts near `i64` bounds (`INV-BUDGET-2`).

use daimyo_kernel::budget::{
    Account, CostEntry, CostStep, Refusal, cost_step, report, reserve, smallest_remaining, turn_cap,
};
use proptest::prelude::*;

fn amount() -> impl Strategy<Value = i64> {
    prop_oneof![
        -10i64..2_000,
        Just(i64::MAX),
        Just(i64::MIN),
        Just(i64::MAX - 1),
        any::<i64>(),
    ]
}

fn account() -> impl Strategy<Value = Account> {
    (
        prop::bool::weighted(0.9),
        prop::bool::weighted(0.9),
        amount(),
        amount(),
        amount(),
        amount(),
    )
        .prop_map(
            |(enabled, synced, limit, settled, provider, reserved)| Account {
                enabled,
                synced,
                limit,
                settled,
                provider,
                reserved,
            },
        )
}

fn chain() -> impl Strategy<Value = Vec<Account>> {
    prop::collection::vec(account(), 0..5)
}

proptest! {
    /// INV-BUDGET-1: a reservation is positive, within what was asked, and
    /// within every budget's remaining balance; a refusal names the first
    /// budget that cannot fund it.
    #[test]
    fn reservations_fit_every_ancestor(c in chain(), desired in prop::option::of(amount()), default in 1i64..10_000) {
        match reserve(&c, desired, default) {
            Ok(cap) => {
                prop_assert!(cap > 0);
                for a in &c {
                    prop_assert!(a.enabled && a.synced && a.limit > 0);
                    prop_assert!(cap <= a.remaining());
                }
                match desired.filter(|d| *d > 0) {
                    Some(d) => prop_assert!(cap <= d),
                    None => prop_assert!(cap <= default),
                }
            }
            Err(Refusal::Empty) => prop_assert!(c.is_empty()),
            Err(Refusal::Insufficient) => prop_assert!(false, "default > 0 always funds"),
            Err(Refusal::Disabled(i)) => {
                prop_assert!(!c[i].enabled);
                prop_assert!(c[..i].iter().all(|a| a.enabled && a.synced && a.limit > 0 && a.remaining() > 0));
            }
            Err(Refusal::Unsynced(i)) => prop_assert!(c[i].enabled && !c[i].synced),
            Err(Refusal::Exhausted { index, remaining }) => {
                prop_assert!(remaining >= 0);
                prop_assert!(c[index].limit <= 0 || c[index].remaining() <= 0);
            }
        }
    }

    /// INV-BUDGET-5: a turn cap is at least 1 and never above the chain's
    /// smallest remaining balance.
    #[test]
    fn turn_caps_are_bounded(c in chain(), reservation in prop::option::of(amount())) {
        if let Ok(cap) = turn_cap(&c, reservation) {
            let smallest = smallest_remaining(&c).unwrap();
            prop_assert!(cap >= 1);
            prop_assert!(cap <= smallest);
        }
    }

    /// INV-BUDGET-4: available and overrun are never negative and never
    /// both positive; they account for the gap exactly when nothing
    /// saturates.
    #[test]
    fn reports_are_one_sided(limit in amount(), settled in amount(), provider in amount()) {
        let r = report(limit, settled, provider);
        prop_assert!(r.available >= 0 && r.overrun >= 0 && r.unallocated >= 0);
        prop_assert!(r.available == 0 || r.overrun == 0);
        prop_assert_eq!(r.reported, settled.max(provider));
        // Exact when neither direction saturates (INV-BUDGET-2 clamps
        // instead of overflowing: e.g. limit -1 against i64::MAX spend).
        if let (Some(gap), Some(_)) = (limit.checked_sub(r.reported), r.reported.checked_sub(limit)) {
            prop_assert_eq!(r.available - r.overrun, gap);
        } else {
            prop_assert!(r.available == i64::MAX || r.overrun == i64::MAX);
        }
    }

    /// INV-BUDGET-3: over any sequence of readings, a final entry closes the
    /// task, versions count up by one, and settled spend (the sum of
    /// deltas) equals the last recorded amount.
    #[test]
    fn cost_settlement_is_exactly_once(readings in prop::collection::vec((0i64..5_000, prop::bool::weighted(0.2)), 0..12)) {
        let mut latest: Option<CostEntry> = None;
        let mut settled: i64 = 0;
        let mut legs_settled = 0u32;
        for (amount, is_final) in readings {
            match cost_step(latest, amount, is_final) {
                CostStep::Closed { .. } => prop_assert!(latest.unwrap().is_final),
                CostStep::Unchanged => prop_assert!(!is_final && latest.unwrap().amount == amount),
                CostStep::Record { version, amount, delta, settle_legs } => {
                    prop_assert!(latest.is_none_or(|e| !e.is_final));
                    prop_assert_eq!(version, latest.map_or(0, |e| e.version) + 1);
                    settled += delta;
                    if settle_legs { legs_settled += 1; }
                    latest = Some(CostEntry { version, amount, is_final });
                }
            }
            prop_assert_eq!(settled, latest.map_or(0, |e| e.amount));
        }
        prop_assert!(legs_settled <= 1, "reservation legs settle once");
    }
}
