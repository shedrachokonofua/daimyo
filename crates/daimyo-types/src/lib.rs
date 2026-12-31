//! Shared Daimyo domain types: identifiers, task states, principals, RFC 9457
//! problems, CloudEvents, the agent contract, grants and CRDs.
//!
//! Every type in this crate is a shared contract consumed by the other Daimyo
//! crates; it must stay dependency-light and stable across a release.
#![warn(missing_docs)]

pub mod agent_result;
pub mod budget;
pub mod command_task;
pub mod contract;
pub mod crd;
pub mod crd_yaml;
pub mod events;
pub mod file_sets;
pub mod files;
pub mod git_pattern;
pub mod git_receive;
pub mod git_route;
pub mod grant_scope;
pub mod grants;
pub mod ids;
pub mod interruption;
pub mod jobs;
pub mod machine;
pub mod memory;
pub mod mounts;
pub mod nix;
pub mod outcome;
pub mod principal;
pub mod problem;
pub mod quantity;
pub mod session;
pub mod swarm;
pub mod task;
pub mod tool_files;
pub mod tool_policy;
pub mod trigger_source;
pub mod workload;
pub use workload::{Workload, WorkloadKind};
