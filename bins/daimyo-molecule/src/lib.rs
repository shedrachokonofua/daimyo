//! The molecule runner (SPEC-0003): hosts molecule agents for daimyo, one
//! wasm component instance per task or session turn, in a pool separate
//! from the control plane.
//!
//! The engine reaches it through `daimyo_launcher::MoleculeBackend`: a run
//! is created with the task's `LaunchSpec`, serves the agent contract (§13)
//! at a capability URL, and is deleted at the task's end. Grants are
//! enforced here with the sidecar's own policy engine, approval client,
//! journal and snapshot code, so a molecule run is decided, audited and
//! persisted exactly as a pod would be.
#![warn(missing_docs)]

pub mod agents;
pub mod alarms;
mod ancestry;
pub mod api;
pub mod artifacts;
pub mod bindings;
pub mod cache;
pub mod config;
mod decision;
pub mod files;
pub mod grants;
pub mod harness;
pub mod http_egress;
pub mod mcp_cache;
pub mod mcp_ext;
pub mod memory;
pub mod metrics;
pub mod model;
pub mod model_limits;
pub mod pool;
pub mod result_enrich;
pub mod run;
pub mod s3;
pub mod sandbox;
pub mod stores;
pub mod swarm;
pub mod swarm_sandbox;
pub mod tool_calls;
pub mod verify;
