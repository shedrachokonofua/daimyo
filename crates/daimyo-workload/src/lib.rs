//! Shared workload capabilities for Daimyo runtimes (`daimyo-sidecar` and
//! `daimyo-molecule`).
//!
//! Both runtimes expose the same built-in tools (`ask_user`, `memory_search`,
//! `recall_search`, and delegated `spec.calls` agent tools) and the same
//! memory-store sync protocol. Transport differences are isolated behind
//! [`api::ApiEndpoint`] and [`memory::MemoryObjectStore`] so every contract,
//! schema, budget rule, merge reconciliation step, and SSE follow loop lives
//! in one place.
#![warn(missing_docs)]

pub mod agents;
pub mod alarms;
pub mod api;
pub mod ask;
pub mod memory;
pub mod sandbox;
pub mod stores;
pub mod swarm;
