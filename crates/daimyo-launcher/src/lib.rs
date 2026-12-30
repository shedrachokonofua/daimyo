//! Launch backend trait, the Kubernetes Kata pod backend, the molecule
//! runner-pool backend and a fake backend for tests.
//!
//! A backend turns a [`LaunchSpec`] into a running agent: [`Backend::start`]
//! creates it and waits for `/readyz`, [`Backend::locate`] finds it again
//! after a restart, and [`Backend::finish`] deletes it. [`KataPodBackend`] is
//! the v1 implementation (§8.3); [`FakeBackend`] runs the in-process echo
//! agent so the engine can be tested without a cluster; [`MoleculeBackend`]
//! runs molecule-harness launches in the runner pool, and [`RoutedBackend`]
//! dispatches between pod and molecule by the launch's runtime (SPEC-0003).
#![warn(missing_docs)]

mod backend;
mod error;
mod fake;
mod kata;
mod manifest;
mod molecule;
mod routed;
mod spec;

pub use backend::{Backend, FoundObject, Handle, TaskObject, TaskObjectKind};
pub use error::LaunchError;
pub use fake::{CommandRunnerFn, FakeBackend};
pub use kata::{
    KataPodBackend, LAUNCH_STAGES, LAUNCH_WORKLOADS, LaunchLabels, LaunchObserver, START_TIMEOUT,
};
pub use manifest::{BOOTSTRAP_CONTAINER, INSTALL_NIX_CONTAINER, SIDECAR_BIN, max_storage_quantity};
pub use molecule::{
    ExecOutput, MOLECULE_RUNTIME, MoleculeBackend, MoleculeHandle, MoleculeRunners, RunInfo,
    RunnerEntry, RunnerEntryKind, RunnerError, RunnerHealth, SCOPED_GIT_WRITES_CAPABILITY,
};
pub use routed::RoutedBackend;
pub use spec::{
    DEFAULT_NIX_STORE_SIZE_LIMIT, JournalRestore, KataConfig, LaunchSpec, LaunchTarget, NixConfig,
    Runtime, WorkspaceVolume, git_identity_env, workspace_pvc_name, workspace_snapshot_name,
};
#[cfg(test)]
mod tests;
