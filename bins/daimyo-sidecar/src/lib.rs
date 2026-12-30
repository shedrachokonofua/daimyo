//! The sidecar's grant enforcement, as a library (§9.2).
//!
//! The `daimyo-sidecar` binary serves it in every task pod. The molecule
//! runner (`daimyo-molecule`) embeds the same policy engine, approval and
//! audit client, journal and snapshot code in-process for the wasm runs it
//! hosts, so a decision or a journal is the same whichever runtime made it.
#![warn(missing_docs)]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub mod agents;
pub mod answer;
pub mod approval;
pub mod archive;
pub mod ask;
pub mod bootstrap;
pub mod config;
pub mod conformance;
pub mod decision;
pub mod error;
pub mod files;
pub mod git_receive;
pub mod grants;
pub mod inputs;
pub mod install_grants;
pub mod journal;
pub mod mcp;
pub mod measurements;
pub mod memory;
pub mod policy;
pub mod proxy;
pub mod result_capture;
pub mod s3;
pub mod server;
pub mod snapshot;
pub mod tunnel;
pub mod turn;

#[cfg(test)]
mod agents_tests;

#[cfg(test)]
mod ask_tests;

#[cfg(test)]
#[path = "bin_tests.rs"]
mod bin_tests;

#[cfg(test)]
#[path = "files_tests.rs"]
mod files_tests;

#[cfg(test)]
#[path = "git_tests.rs"]
mod git_tests;

#[cfg(test)]
#[path = "mcp_tests.rs"]
mod mcp_tests;

#[cfg(test)]
#[path = "policy_tests.rs"]
mod policy_tests;

#[cfg(test)]
mod test_support;

#[cfg(test)]
#[path = "journal_tests.rs"]
mod journal_tests;
#[cfg(test)]
#[path = "memory_tests.rs"]
mod memory_tests;
#[cfg(test)]
#[path = "s3_tests.rs"]
mod s3_tests;
#[cfg(test)]
#[path = "snapshot_tests.rs"]
mod snapshot_tests;
#[cfg(test)]
#[path = "tunnel_tests.rs"]
mod tunnel_tests;

/// Installs the workspace-wide rustls crypto provider (aws-lc-rs) before any
/// TLS client is built.
///
/// Every TLS dependency unifies on aws-lc-rs via the workspace `Cargo.toml`,
/// but Cargo feature unification is global and fragile: if a future
/// dependency reintroduced a second provider, rustls would panic at the first
/// TLS handshake instead of reporting an error. Installing the default
/// explicitly pins the choice for this process; an `Err` only means another
/// early initializer already installed it.
pub fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// Up to `max` of jitter, from the clock: enough to spread retries.
fn jitter(max: Duration) -> Duration {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    let max_nanos = max.as_nanos().max(1);
    Duration::from_nanos((u128::from(nanos) % max_nanos) as u64)
}
