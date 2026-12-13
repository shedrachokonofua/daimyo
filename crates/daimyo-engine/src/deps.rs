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

/// Notified when a task reaches a terminal state (§11.3).
///
/// The server implements this by flagging the workflow run that owns the
/// agent step which created the task (`WorkflowEngine::on_task_terminal`),
/// so a workflow step completes instead of waiting forever. The hook is
/// best-effort — a periodic reconciliation in the workflow engine covers a
/// crash between the terminal commit and this call — so implementations
/// log failures instead of returning them.
#[async_trait]
pub trait TaskTerminal: Send + Sync {
    /// Flags the workflow that owns `task_id`; safe to call repeatedly.
    async fn on_task_terminal(&self, task_id: &str);
}

/// Deletes the sandboxes a workload owns when it ends or closes (§10).
///
/// This is the port the engine settles through: [`daimyo_sandbox::SandboxService`]
/// implements it, and the sweeper path calls it too, so a crash still cleans up.
#[async_trait]
pub trait SandboxCleaner: Send + Sync {
    /// Deletes every sandbox owned by `workload`; idempotent.
    async fn delete_owned_by(&self, workload: &daimyo_types::workload::Workload);
}

#[async_trait]
impl SandboxCleaner for daimyo_sandbox::SandboxService {
    async fn delete_owned_by(&self, workload: &daimyo_types::workload::Workload) {
        if let Err(err) = daimyo_sandbox::SandboxService::delete_owned_by(self, workload).await {
            tracing::warn!(%workload, error = %err, "workload-owned sandbox cleanup failed");
        }
    }
}

/// Everything one engine replica needs.
pub struct EngineDeps {
    /// The database, engine pool for the loops and API pool for admission.
    pub store: Store,
    /// Best-effort core NATS delivery for session deltas; no durable outbox.
    /// `None` disables live delivery in deployments without messaging.
    pub live: Option<daimyo_events::NatsRouter>,
    /// The runtime that starts and finishes agent instances.
    pub backend: Arc<dyn Backend>,
    /// Mints and revokes the task's grants.
    pub broker: Arc<Broker>,
    /// Writes finished tasks to the org bucket (§15.1).
    pub archive: Option<Arc<daimyo_archive::TaskArchive>>,
    /// Prometheus instruments (§15.4).
    pub metrics: crate::metrics::Metrics,
    /// HTTP client for the A2A streams.
    pub a2a_http: reqwest::Client,
    /// Cedar policies per org.
    pub authz: Arc<dyn AuthzSource>,
    /// Timing, caps and defaults.
    pub cfg: EngineConfig,
    /// Deletes task-owned sandboxes on every terminal transition (§10).
    ///
    /// `None` disables cleanup (no cluster); the server wires `Some` when the
    /// sandbox service is built. Failures are logged inside the port, never returned.
    pub sandbox: Option<Arc<dyn SandboxCleaner>>,
    /// Flags the workflow that owns a finished task (§11.3, M4 Task C).
    ///
    /// Every terminal transition of a task created by a workflow step
    /// (`trigger.kind == "workflow"`) calls this hook in the same replica.
    /// `None` disables the hook (no workflows served); the server wires
    /// `Some` when the workflow engine is built. Failures are logged inside
    /// the port, never returned.
    pub workflow: Option<Arc<dyn TaskTerminal>>,
}

impl EngineDeps {
    /// Refreshes policies without rotating credentials or the journal/memory sinks.
    ///
    /// Never overwrites an explicitly revoked grants file or a workload whose
    /// durable `grant_revoked_epoch` is set (1.4).
    pub(crate) async fn refresh_tool_policies(
        &self,
        handle: &daimyo_launcher::Handle,
        context: &daimyo_broker::MintContext,
    ) -> Result<(), String> {
        // Hold the per-workload grant lock across the check + read + replace
        // so tool-policy refresh cannot overwrite a freshly installed revoked
        // grants file (R2 §2.3), and fail closed on DB errors.
        let _grant_lock = self
            .store
            .lock_workload_grants(&context.workload)
            .await
            .map_err(|e| e.to_string())?;
        let mut conn = self.store.engine_conn().await.map_err(|e| e.to_string())?;
        let revoked = match &context.workload {
            daimyo_types::workload::Workload::Task(task_id) => {
                daimyo_store::grant_state::get_task(&mut conn, task_id)
                    .await
                    .map_err(|e| e.to_string())?
                    .is_none_or(|s| s.grant_revoked_epoch.is_some())
            }
            daimyo_types::workload::Workload::Session(session_id) => {
                daimyo_store::grant_state::get_session(&mut conn, session_id)
                    .await
                    .map_err(|e| e.to_string())?
                    .is_none_or(|s| s.grant_revoked_epoch.is_some())
            }
        };
        if revoked {
            return Ok(());
        }
        let mut file = self
            .backend
            .read_grants(handle)
            .await
            .map_err(|e| e.to_string())?;
        if file.revoked {
            return Ok(());
        }
        let policies = self
            .broker
            .tool_policies(&mut conn, context, &file.grants)
            .await
            .map_err(|e| e.to_string())?;
        if file.tool_policies != policies {
            file.tool_policies = policies;
            self.backend
                .replace_grants(handle, &file)
                .await
                .map_err(|e| e.to_string())?;
            match &context.workload {
                daimyo_types::workload::Workload::Task(id) => {
                    let _ = daimyo_store::grant_state::bump_task_grant_epoch(&mut conn, id).await;
                }
                daimyo_types::workload::Workload::Session(id) => {
                    let _ =
                        daimyo_store::grant_state::bump_session_grant_epoch(&mut conn, id).await;
                }
            }
        }
        Ok(())
    }

    /// Returns the server's current molecule agent component when `spec` is a
    /// molecule launch whose pinned component has been retired (`!= current`).
    ///
    /// Returns `None` when the launch is not molecule, when no current
    /// component is configured, or when `spec.image` already names the current
    /// component (so a misconfigured or in-progress rollout still fails or
    /// retries rather than looping).
    pub(crate) fn retired_molecule_fallback<'a>(
        &'a self,
        spec: &daimyo_launcher::LaunchSpec,
    ) -> Option<&'a str> {
        if spec.runtime != daimyo_launcher::Runtime::Molecule {
            return None;
        }
        let current = self.cfg.molecule_agent_component.as_deref()?;
        (current != spec.image).then_some(current)
    }
}
