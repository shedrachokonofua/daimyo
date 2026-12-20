//! INV-BOARD-10 (a fan-out is a DAG created in dependency order) and
//! INV-BOARD-11 (a group settles once all items are done, or at its first
//! failure or cancellation).

use daimyo_kernel::board::Status;
use daimyo_kernel::fanout::{GroupOutcome, MAX_FANOUT, Spec, group_outcome, plan};
use proptest::prelude::*;

fn spec(key: &str, blocked_by: &[&str]) -> Spec {
    Spec {
        key: key.into(),
        blocked_by: blocked_by.iter().map(|s| (*s).into()).collect(),
    }
}

/// Random batches over keys k0..kn with arbitrary edges (cycles included)
/// and some references outside the batch.
fn batches() -> impl Strategy<Value = Vec<Spec>> {
    (1usize..8).prop_flat_map(|n| {
        prop::collection::vec(prop::collection::vec(0usize..n + 2, 0..4), n).prop_map(move |e| {
            e.into_iter()
                .enumerate()
                .map(|(i, deps)| Spec {
                    key: format!("k{i}"),
                    blocked_by: deps
                        .into_iter()
                        .map(|d| {
                            if d < n {
                                format!("k{d}")
                            } else {
                                format!("existing{d}")
                            }
                        })
                        .collect(),
                })
                .collect()
        })
    })
}

/// Whether the in-batch edges are acyclic (by repeated leaf removal).
fn acyclic(specs: &[Spec]) -> bool {
    let mut left: Vec<&Spec> = specs.iter().collect();
    loop {
        let keys: Vec<&str> = left.iter().map(|s| s.key.as_str()).collect();
        let before = left.len();
        left.retain(|s| s.blocked_by.iter().any(|b| keys.contains(&b.as_str())));
        if left.is_empty() {
            return true;
        }
        if left.len() == before {
            return false;
        }
    }
}

proptest! {
    #[test]
    fn a_plan_exists_exactly_for_acyclic_batches_and_orders_dependencies_first(specs in batches()) {
        match plan(&specs, MAX_FANOUT) {
            Ok(order) => {
                prop_assert!(acyclic(&specs));
                let mut sorted = order.clone();
                sorted.sort_unstable();
                prop_assert_eq!(sorted, (0..specs.len()).collect::<Vec<_>>());
                let pos = |key: &str| specs.iter().position(|s| s.key == key)
                    .and_then(|i| order.iter().position(|&o| o == i));
                for (i, s) in specs.iter().enumerate() {
                    let me = order.iter().position(|&o| o == i).unwrap();
                    for b in &s.blocked_by {
                        if let Some(p) = pos(b) {
                            prop_assert!(p < me, "{b} is created before {}", s.key);
                        }
                    }
                }
            }
            Err(_) => prop_assert!(!acyclic(&specs)),
        }
    }

    #[test]
    fn a_group_settles_on_all_done_or_its_first_failure_or_cancellation(
        statuses in prop::collection::vec(prop::sample::select(Status::ALL.to_vec()), 0..6)
    ) {
        let outcome = group_outcome(statuses.iter().copied());
        let all_done = !statuses.is_empty() && statuses.iter().all(|s| *s == Status::Done);
        let failed = statuses.contains(&Status::Failed);
        let canceled = statuses.contains(&Status::Canceled);
        prop_assert_eq!(outcome.is_some(), all_done || failed || canceled);
        if failed { prop_assert_eq!(outcome, Some(GroupOutcome::Failed)); }
        // Once settled, settling more items never unsettles it.
        if let Some(o) = outcome {
            for s in Status::ALL.into_iter().filter(|s| s.is_settled()) {
                let more = group_outcome(statuses.iter().copied().chain([s]));
                prop_assert!(more.is_some());
                if o == GroupOutcome::Failed { prop_assert_eq!(more, Some(o)); }
            }
        }
    }
}

#[test]
fn malformed_batches_are_refused() {
    assert!(plan(&[], MAX_FANOUT).is_err(), "empty");
    let many: Vec<Spec> = (0..=MAX_FANOUT)
        .map(|i| spec(&format!("k{i}"), &[]))
        .collect();
    assert!(plan(&many, MAX_FANOUT).is_err(), "over the cap");
    assert!(
        plan(&[spec("a", &[]), spec("a", &[])], MAX_FANOUT).is_err(),
        "repeated key"
    );
    assert!(
        plan(&[spec("a b", &[])], MAX_FANOUT).is_err(),
        "malformed key"
    );
    assert!(plan(&[spec("a", &["a"])], MAX_FANOUT).is_err(), "self edge");
    assert!(
        plan(&[spec("a", &["b"]), spec("b", &["a"])], MAX_FANOUT).is_err(),
        "cycle"
    );
    assert_eq!(
        plan(
            &[
                spec("review", &["build", "lint"]),
                spec("build", &[]),
                spec("lint", &["01HZY"])
            ],
            MAX_FANOUT
        ),
        Ok(vec![1, 2, 0])
    );
}

#[test]
fn quiescence_and_settlement_are_independent() {
    use daimyo_kernel::board::{DependencyState::*, Status::*};
    use daimyo_kernel::fanout::{Activity, group_outcome};
    let mut activity = Activity::default();
    for status in [Done, Failed, Canceled] {
        activity.observe(status, Waiting);
    }
    activity.observe(Blocked, Ready);
    activity.observe(Blocked, Impossible);
    assert_eq!(activity.impossible, 1);
    assert!(activity.quiescent());
    assert!(group_outcome([Blocked]).is_none());
    for (status, dep) in [
        (Open, Ready),
        (Blocked, Waiting),
        (Open, Waiting),
        (CancelRequested, Impossible),
        (InProgress, Ready),
    ] {
        let mut next = activity;
        next.observe(status, dep);
        assert!(!next.quiescent());
        assert!(group_outcome([Failed, status]).is_some());
    }
}
