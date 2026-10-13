//! Test agents for the conformance kit: the deliberately broken agent.
//!
//! [`BrokenAgent`] serves a contract with wrong card skills, a
//! malformed known event, and an ignored cancel, so the kit names those
//! failures. `daimyoctl`'s CLI tests use it for the failing exit-code case.

mod broken;

pub use broken::BrokenAgent;
