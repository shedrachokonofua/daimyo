//! INV-AUTH-2, 3: grant actions nest strictly and reuse is exact.

use daimyo_kernel::grant::{Access, actions, reusable};
use proptest::prelude::*;

fn access() -> impl Strategy<Value = Access> {
    prop_oneof![Just(Access::Read), Just(Access::Write), Just(Access::Admin)]
}

fn name() -> impl Strategy<Value = &'static str> {
    prop_oneof![Just("read"), Just("write"), Just("admin"), Just("owner")]
}

proptest! {
    /// INV-AUTH-2: a lower access never carries an action a higher one
    /// lacks, and each step adds something.
    #[test]
    fn actions_nest_strictly(a in access(), b in access()) {
        let (sa, sb) = (actions(a), actions(b));
        if a <= b {
            prop_assert!(sa.iter().all(|x| sb.contains(x)));
        }
        if a < b {
            prop_assert!(sb.len() > sa.len());
        }
        prop_assert!(sa.iter().all(|x| x.starts_with("state::")));
    }

    /// INV-AUTH-3: reuse needs the identical access and epoch and enough
    /// life left; any difference forces a reissue.
    #[test]
    fn reuse_is_exact(
        held in name(), want in name(),
        held_epoch in 0i64..4, epoch in 0i64..4,
        expires in prop_oneof![Just(i64::MIN), -10i64..200, Just(i64::MAX)],
        now in -10i64..200, refresh in 0i64..50,
    ) {
        let ok = reusable(held, held_epoch, expires, want, epoch, now, refresh);
        if ok {
            prop_assert_eq!(held, want);
            prop_assert_eq!(held_epoch, epoch);
            prop_assert!(expires > now);
        }
        if held == want && held_epoch == epoch && expires.checked_sub(refresh).is_some_and(|e| e > now) {
            prop_assert!(ok);
        }
    }
}

#[test]
fn a_write_grant_never_serves_a_read() {
    assert!(!reusable("write", 1, 1_000, "read", 1, 0, 10));
    assert!(!reusable("read", 1, 1_000, "write", 1, 0, 10));
    assert!(reusable("read", 1, 1_000, "read", 1, 0, 10));
}
