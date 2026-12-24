//! INV-BOARD-8: member runs follow ownership across a swarm's close.

use daimyo_kernel::board::Status;
use daimyo_kernel::member::{ClosePolicy, cancels_run, delays_completion, starts_run};
use proptest::prelude::*;

fn status() -> impl Strategy<Value = Status> {
    proptest::sample::select(Status::ALL.to_vec())
}

fn policy() -> impl Strategy<Value = ClosePolicy> {
    prop_oneof![Just(ClosePolicy::Abandon), Just(ClosePolicy::Cancel)]
}

proptest! {
    /// A closed swarm starts no run, and a run starts once per item.
    #[test]
    fn a_closed_swarm_starts_nothing(item in status(), has_run in any::<bool>()) {
        prop_assert!(!starts_run(item, has_run, false));
        prop_assert!(!starts_run(item, true, true));
        prop_assert_eq!(starts_run(item, false, true), item == Status::Open);
    }

    /// Only a run that is still to start and outlives the swarm delays its
    /// close; one that never starts, or has started, does not.
    #[test]
    fn only_a_start_that_outlives_the_swarm_delays_its_close(
        item in status(), has_run in any::<bool>(), p in policy()
    ) {
        let delays = delays_completion(item, has_run, p);
        prop_assert_eq!(delays, item == Status::Open && !has_run && p == ClosePolicy::Abandon);
    }

    /// An explicit item cancel cancels the run whatever the policy or the
    /// swarm; an abandoned member's run is never cancelled by a close.
    #[test]
    fn cancels_follow_ownership(item in status(), open in any::<bool>(), p in policy()) {
        let explicit = matches!(item, Status::CancelRequested | Status::Canceled);
        if explicit {
            prop_assert!(cancels_run(item, open, p));
        }
        if !explicit && p == ClosePolicy::Abandon {
            prop_assert!(!cancels_run(item, open, p));
        }
        if open {
            prop_assert_eq!(cancels_run(item, open, p), explicit);
        }
        if !open && p == ClosePolicy::Cancel {
            prop_assert!(cancels_run(item, open, p));
        }
    }

    /// The stored names round-trip.
    #[test]
    fn policies_round_trip(p in policy()) {
        prop_assert_eq!(ClosePolicy::parse(p.as_str()), Some(p));
    }
}

mod ownership {
    use daimyo_kernel::member::{ClosePolicy, RunEnd, owner_closes};
    use proptest::prelude::*;

    fn end() -> impl Strategy<Value = RunEnd> {
        prop_oneof![
            Just(RunEnd::Live),
            Just(RunEnd::Continued),
            Just(RunEnd::Ended)
        ]
    }

    proptest! {
        /// Only an ended owner closes, only a `cancel` swarm, only once.
        #[test]
        fn only_an_ended_owner_closes_a_cancel_swarm(e in end(), open in any::<bool>()) {
            prop_assert!(!owner_closes(ClosePolicy::Abandon, e, open));
            prop_assert!(!owner_closes(ClosePolicy::Cancel, e, false));
            prop_assert_eq!(owner_closes(ClosePolicy::Cancel, e, true), e == RunEnd::Ended);
        }
    }

    /// `continued` is not an end; every terminal state but it is.
    #[test]
    fn a_continuation_is_not_an_end() {
        assert_eq!(RunEnd::of("continued"), Some(RunEnd::Continued));
        for s in ["succeeded", "failed", "canceled", "timed_out"] {
            assert_eq!(RunEnd::of(s), Some(RunEnd::Ended), "{s}");
        }
        for s in ["pending", "running"] {
            assert_eq!(RunEnd::of(s), Some(RunEnd::Live), "{s}");
        }
        assert_eq!(RunEnd::of("nope"), None);
    }
}
