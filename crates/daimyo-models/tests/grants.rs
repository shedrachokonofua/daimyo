//! Data-store grants against revocation (INV-AUTH-3, 5), as
//! `daimyo-engine/src/stores/{mod,cedar}.rs` run them: a call resolves its
//! authority (the store row and the caller's attachment), then
//! `ensure_grant` (the `cedar_grants` row `FOR UPDATE`; reuse when the
//! kernel's `grant::reusable` says so, else revoke and issue), then binds
//! and writes; `detach` deletes the attachment and the grants and revokes
//! them in pg_cedar; `close` also bumps the authority epoch.
//!
//! On HEAD the authority read takes no lock. The fix takes a per-store
//! authority lock: shared for a call, exclusive for detach and close.
//!
//! `close_scope` (a closing swarm or session) bumped the epoch on HEAD but
//! revoked nothing: the database grants outlived the store.
//!
//! Bounds: one store, one workload recipient attached once; two calls
//! (read, write); one detach and one close (direct or by scope).

mod common;

use daimyo_kernel::grant::reusable;
use stateright::{Model, Property};

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Call {
    Idle,
    /// Passed the engine's check at this epoch.
    Authed(u8),
    /// Holds the `cedar_grants` row and this pg_cedar grant.
    Granted(u8),
    Wrote,
    Refused,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct State {
    attached: bool,
    active: bool,
    epoch: u8,
    /// `cedar_grants`: (access, epoch, pg grant id).
    recorded: Option<(&'static str, u8, u8)>,
    /// Live pg_cedar grants: (id, epoch issued at).
    live: Vec<(u8, u8)>,
    next_id: u8,
    calls: [Call; 2],
    row_lock: Option<usize>,
    detached: bool,
    closed: bool,
    /// Ghost: a write committed after its authority was revoked.
    stale_write: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum Action {
    Auth(usize),
    Ensure(usize),
    Write(usize),
    Detach,
    Close,
    /// The host closed: `close_scope` (HEAD bumped the epoch only).
    CloseScope,
}

const ACCESS: [&str; 2] = ["read", "write"];

struct Grants {
    head: bool,
}

impl Grants {
    /// Calls between authority check and commit (holding the shared
    /// authority lock, in the fixed protocol).
    fn in_flight(s: &State) -> bool {
        s.calls
            .iter()
            .any(|c| matches!(c, Call::Authed(_) | Call::Granted(_)))
    }

    fn revoke_all(n: &mut State) {
        if let Some((_, _, id)) = n.recorded.take() {
            n.live.retain(|(g, _)| *g != id);
        }
    }

    fn quiet(&self, s: &State) -> bool {
        let mut a = vec![];
        self.actions(s, &mut a);
        a.is_empty()
    }
}

impl Model for Grants {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            attached: true,
            active: true,
            epoch: 1,
            recorded: None,
            live: vec![],
            next_id: 0,
            calls: [Call::Idle; 2],
            row_lock: None,
            detached: false,
            closed: false,
            stale_write: false,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        for c in 0..2 {
            match s.calls[c] {
                Call::Idle => out.push(Action::Auth(c)),
                Call::Authed(_) if s.row_lock.is_none() => out.push(Action::Ensure(c)),
                Call::Granted(_) => out.push(Action::Write(c)),
                _ => {}
            }
        }
        // Both delete the `cedar_grants` row (waiting on its lock); fixed,
        // both also wait for the calls holding the authority lock.
        let free = s.row_lock.is_none() && (self.head || !Self::in_flight(s));
        if !s.detached && free {
            out.push(Action::Detach);
        }
        if !s.closed && free {
            out.push(Action::Close);
            out.push(Action::CloseScope);
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::Auth(c) => {
                n.calls[c] = if s.attached && s.active {
                    Call::Authed(s.epoch)
                } else {
                    Call::Refused
                };
            }
            Action::Ensure(c) => {
                let Call::Authed(epoch) = s.calls[c] else {
                    return None;
                };
                n.row_lock = Some(c);
                let access = ACCESS[c];
                let id = match s.recorded {
                    // Same clock; a fresh grant has life left.
                    Some((held, held_epoch, id))
                        if reusable(
                            held,
                            i64::from(held_epoch),
                            100,
                            access,
                            i64::from(epoch),
                            0,
                            10,
                        ) =>
                    {
                        id
                    }
                    _ => {
                        Grants::revoke_all(&mut n);
                        let id = n.next_id;
                        n.next_id += 1;
                        n.live.push((id, epoch));
                        n.recorded = Some((access, epoch, id));
                        id
                    }
                };
                n.calls[c] = Call::Granted(id);
            }
            Action::Write(c) => {
                let Call::Granted(id) = s.calls[c] else {
                    return None;
                };
                // pg_cedar decides on the bound grant.
                n.calls[c] = if s.live.iter().any(|(g, _)| *g == id) {
                    if !(s.attached && s.active) {
                        n.stale_write = true;
                    }
                    Call::Wrote
                } else {
                    Call::Refused
                };
                n.row_lock = None;
            }
            Action::Detach => {
                n.detached = true;
                n.attached = false;
                Grants::revoke_all(&mut n);
            }
            Action::CloseScope => {
                n.closed = true;
                n.active = false;
                n.epoch += 1;
                if !self.head {
                    n.attached = false;
                    Grants::revoke_all(&mut n);
                }
            }
            Action::Close => {
                n.closed = true;
                n.active = false;
                n.attached = false;
                n.epoch += 1;
                Grants::revoke_all(&mut n);
            }
        }
        (n != *s).then_some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            // INV-AUTH-5: no write commits after its authority was revoked.
            Property::always(
                "no write outlives its revocation",
                |_: &Grants, s: &State| !s.stale_write,
            ),
            // INV-AUTH-5: once nothing is in flight, every live database
            // grant is backed by a live attachment at the current epoch.
            Property::always(
                "no live grant without authority",
                |_: &Grants, s: &State| {
                    Grants::in_flight(s)
                        || s.live
                            .iter()
                            .all(|(_, e)| s.attached && s.active && *e == s.epoch)
                },
            ),
            // Every live database grant is the one recorded (none orphaned).
            Property::always("no orphaned database grant", |m: &Grants, s: &State| {
                !m.quiet(s)
                    || s.live
                        .iter()
                        .all(|(g, _)| s.recorded.is_some_and(|r| r.2 == *g))
            }),
            Property::sometimes("a call writes", |_: &Grants, s: &State| {
                s.calls.contains(&Call::Wrote)
            }),
            Property::sometimes(
                "a call is refused after revocation",
                |_: &Grants, s: &State| s.calls.contains(&Call::Refused),
            ),
        ]
    }
}

#[test]
fn the_grant_protocol_holds() {
    common::verify("grants", Grants { head: false });
}

#[test]
fn the_head_grant_protocol_let_a_call_outlive_its_revocation() {
    let e = common::explore("grants-head", Grants { head: true });
    let mut found = e.violated.clone();
    found.sort_unstable();
    assert_eq!(
        found,
        [
            "no live grant without authority",
            "no write outlives its revocation"
        ]
    );
}
