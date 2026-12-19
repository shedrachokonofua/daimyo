//! The pure decisions of the Daimyo runtime, in one place, each the one
//! implementation production calls (roadmap *Layered verification*, V2).
//!
//! | Module | Decides | Invariants (`docs/invariants.md`) |
//! |---|---|---|
//! | [`approval`] | a machine approval's lifecycle and its delivery | `INV-APPROVAL-1` |
//! | [`caps`] | capability coverage and narrowing | `INV-CAPS-1..4` |
//! | [`lease`] | resource conflicts, grantability, FIFO promotion, wait cycles | `INV-LEASE-1..4, 7` |
//! | [`budget`] | reservation caps, turn caps, cost settlement, reporting | `INV-BUDGET-1..5` |
//! | [`task`] | the task state machine (§8.1) | `INV-BOARD-5` |
//! | [`board`] | board item updates, settlements and acceptance | `INV-BOARD-1..4, 9` |
//! | [`edges`] | edge selection and the transition budget | `INV-INBOX-7, 8` |
//! | [`grant`] | data-store grant actions and reuse | `INV-AUTH-2, 3` |
//! | [`member`] | workflow member runs across a swarm's close | `INV-BOARD-8` |
//! | [`pool`] | role pool growth for `scaleOn: board` | `INV-BOARD-6` |
//! | [`vfs`] | workspace mount narrowing, single live copy and fencing | `INV-VFS-1..5` |
//!
//! Rules every module keeps, so Verus can check the same source rustc
//! builds: no dependencies, no clocks, randomness, I/O or globals; inputs
//! are plain values and slices; integer arithmetic is checked or
//! saturating; every precondition and postcondition is stated on the
//! function and exercised by the crate's property tests.
//!
//! Included in both the server and Molecule runner CI build inputs.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod approval;
pub mod board;
pub mod budget;
pub mod caps;
pub mod edges;
pub mod fanout;
pub mod grant;
pub mod lease;
pub mod member;
pub mod pool;
pub mod task;
pub mod vfs;
