//! INV-BOARD-9: only finished work is accepted, and never by its worker.

use daimyo_kernel::board::{Status, acceptable};
use proptest::prelude::*;

fn who() -> impl Strategy<Value = &'static str> {
    prop_oneof![
        Just(""),
        Just("owner"),
        Just("designer"),
        Just("reviewer"),
        Just("machine:m1"),
        Just("workflow:r1")
    ]
}

proptest! {
    #[test]
    fn acceptance_is_a_ruling_by_another(
        status in proptest::sample::select(Status::ALL.to_vec()),
        assignee in proptest::option::of(who()),
        author in proptest::option::of(who()),
        acceptor in who(),
    ) {
        let ok = acceptable(status, assignee, author, acceptor);
        if ok {
            prop_assert_eq!(status, Status::Done);
            prop_assert!(!acceptor.is_empty());
            prop_assert_ne!(Some(acceptor), assignee);
            prop_assert_ne!(Some(acceptor), author);
        }
        if status == Status::Done && !acceptor.is_empty()
            && assignee != Some(acceptor) && author != Some(acceptor) {
            prop_assert!(ok);
        }
    }
}

/// The reported case: a Designer marks its own draft done; that is not an
/// acceptance, and the owner's is.
#[test]
fn a_worker_cannot_accept_its_own_draft() {
    assert!(!acceptable(
        Status::Done,
        Some("designer"),
        Some("designer"),
        "designer"
    ));
    assert!(acceptable(
        Status::Done,
        Some("designer"),
        Some("designer"),
        "owner"
    ));
    assert!(!acceptable(
        Status::InProgress,
        Some("designer"),
        None,
        "owner"
    ));
}
