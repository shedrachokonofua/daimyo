//! Launch backend trait, the Kubernetes Kata pod backend and a fake backend for tests.
//!
//! A backend turns a [`LaunchSpec`] into a running agent: [`Backend::start`]
//! creates it and waits for `/readyz`, [`Backend::locate`] finds it again
//! after a restart, and [`Backend::finish`] deletes it. [`KataPodBackend`] is
//! the v1 implementation (§8.3); [`FakeBackend`] runs the in-process echo
//! agent so the engine can be tested without a cluster.
#![warn(missing_docs)]

mod backend;
mod error;
mod fake;
mod kata;
mod manifest;
mod spec;

pub use backend::{Backend, Handle, TaskObject, TaskObjectKind};
pub use error::LaunchError;
pub use fake::FakeBackend;
pub use kata::{KataPodBackend, START_TIMEOUT};
pub use manifest::SIDECAR_BIN;
pub use spec::{JournalRestore, KataConfig, LaunchSpec, LaunchTarget, git_identity_env};
#[cfg(test)]
mod tests;
