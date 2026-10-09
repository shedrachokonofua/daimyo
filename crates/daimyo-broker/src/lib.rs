//! Per-run grants: minting, delivery and revocation (§9).
//!
//! [`Broker::mint`] turns an agent's `model` grants into LiteLLM virtual keys
//! and always adds the implicit Daimyo API grant. [`Broker::revoke`] deletes
//! those keys and records `revoked_at`; calling it twice is a no-op. Git and
//! http grants, and the expiry sweep, arrive in M2.
#![warn(missing_docs)]

mod broker;
mod error;
mod model;

pub use broker::{Broker, BrokerConfig};
pub use error::{BrokerError, Result};
pub use model::{LiteLlm, ModelKeyRequest, ModelKeys};
