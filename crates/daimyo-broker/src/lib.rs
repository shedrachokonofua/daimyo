//! Per-task grants: minting, delivery and revocation (§9).
//!
//! [`Broker::mint`] turns an agent's `model` grants into LiteLLM virtual keys
//! and always adds the implicit Daimyo API grant. [`Broker::revoke`] deletes
//! those keys and records `revoked_at`; calling it twice is a no-op. Git and
//! http grants, and the expiry sweep, arrive in M2.
#![warn(missing_docs)]

mod broker;
mod cleanup;
mod error;
mod git_identity;
pub mod gitlab;
mod kubernetes;
mod model;
mod secrets;
mod sweep;

pub use broker::{
    Broker, BrokerConfig, MintContext, MintedSet, ModelGatewayConfig, S3Upstream,
    model_allowance_id, session_user_id,
};
pub use daimyo_types::grants::SecretString;
pub use error::{BrokerError, Result};
pub use kubernetes::KubernetesTokens;
pub use model::{Embedder, LiteLlm, ModelKeyRequest, ModelKeys, SharedUserBudget, SharedUserInfo};
pub use secrets::{OpenBaoKv, SecretStore, StaticSecrets};
pub use sweep::{DEFAULT_SWEEP_INTERVAL, FinishTasks, SweepReport, SweepTick};
