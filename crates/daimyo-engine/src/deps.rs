//! The services the engine is wired with.

use std::sync::Arc;

use async_trait::async_trait;
use daimyo_authz::Authorizer;
use daimyo_broker::Broker;
use daimyo_launcher::Backend;
use daimyo_store::Store;
use daimyo_types::ids::OrgName;
use daimyo_types::problem::Problem;

use crate::config::EngineConfig;

/// Where the engine reads an org's Cedar policies from.
///
/// M1 implementations return the baseline authorizer; later milestones load the
/// org and project `Policy` resources here without the engine changing.
#[async_trait]
pub trait AuthzSource: Send + Sync {
    /// The authorizer for `org`, built from its policies.
    async fn authorizer(&self, org: &OrgName) -> Result<Arc<Authorizer>, Problem>;
}

/// Deletes the sandboxes a run owns when the run ends (§10).
///
/// This is the port the engine settles through: [`daimyo_sandbox::SandboxService`]
/// implements it, and the sweeper path calls it too, so a crash still cleans up.
#[async_trait]
pub trait SandboxCleaner: Send + Sync {
    /// Deletes every sandbox owned by `run`; idempotent.
    async fn delete_owned_by_run(&self, run: &daimyo_types::ids::RunId);
}

#[async_trait]
impl SandboxCleaner for daimyo_sandbox::SandboxService {
    async fn delete_owned_by_run(&self, run: &daimyo_types::ids::RunId) {
        if let Err(err) = daimyo_sandbox::SandboxService::delete_owned_by_run(self, run).await {
            tracing::warn!(%run, error = %err, "run-owned sandbox cleanup failed");
        }
    }
}

/// Everything one engine replica needs.
pub struct EngineDeps {
    /// The database, engine pool for the loops and API pool for admission.
    pub store: Store,
    /// The runtime that starts and finishes agent instances.
    pub backend: Arc<dyn Backend>,
    /// Mints and revokes the run's grants.
    pub broker: Arc<Broker>,
    /// Writes finished runs to the org bucket (§15.1).
    pub archive: Option<Arc<daimyo_archive::RunArchive>>,
    /// Prometheus instruments (§15.4).
    pub metrics: crate::metrics::Metrics,
    /// HTTP client for the A2A streams.
    pub a2a_http: reqwest::Client,
    /// Cedar policies per org.
    pub authz: Arc<dyn AuthzSource>,
    /// Timing, caps and defaults.
    pub cfg: EngineConfig,
    /// Deletes run-owned sandboxes on every terminal transition (§10).
    ///
    /// `None` disables cleanup (no cluster); the server wires `Some` when the
    /// sandbox service is built. Failures are logged inside the port, never returned.
    pub sandbox: Option<Arc<dyn SandboxCleaner>>,
}
