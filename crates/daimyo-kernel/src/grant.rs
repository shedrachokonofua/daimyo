//! Data-store grants (`INV-AUTH-2, 3`): which database actions an access
//! level carries, and when a held grant may serve a call. Issuing,
//! binding and revoking stay in `daimyo-engine/src/stores/cedar.rs`.

/// An access level on a data store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Access {
    /// Read, list, history.
    Read,
    /// Read, plus create, update, delete, restore.
    Write,
    /// Write, plus delegate.
    Admin,
}

impl Access {
    /// Parses the stored name.
    pub fn parse(s: &str) -> Option<Access> {
        match s {
            "read" => Some(Access::Read),
            "write" => Some(Access::Write),
            "admin" => Some(Access::Admin),
            _ => None,
        }
    }
}

const READ: [&str; 3] = ["state::read", "state::list", "state::history"];
const WRITE: [&str; 4] = [
    "state::create",
    "state::update",
    "state::delete",
    "state::restore",
];
const ADMIN: [&str; 1] = ["state::delegate"];

/// The pg_cedar actions a grant for `access` carries.
///
/// Postcondition (`INV-AUTH-2`): `actions(Read) ⊂ actions(Write) ⊂
/// actions(Admin)`, strictly.
pub fn actions(access: Access) -> Vec<&'static str> {
    let mut out = READ.to_vec();
    if access >= Access::Write {
        out.extend(WRITE);
    }
    if access >= Access::Admin {
        out.extend(ADMIN);
    }
    out
}

/// Whether a held grant may serve a call (`INV-AUTH-3`): exactly the same
/// access (authority only narrows by reissue, never by reuse), issued at
/// the store's current authority epoch, with more than `refresh_secs` of
/// life left. Times are seconds on one clock.
pub fn reusable(
    held_access: &str,
    held_epoch: i64,
    expires_at: i64,
    access: &str,
    epoch: i64,
    now: i64,
    refresh_secs: i64,
) -> bool {
    held_access == access && held_epoch == epoch && expires_at.saturating_sub(refresh_secs) > now
}
