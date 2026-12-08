//! Hybrid grace-period compaction of cold session workspace PVCs into CSI
//! `VolumeSnapshot`s.
//!
//! While a Pod session cools within the grace window (default 24 h), its block
//! PVC stays intact so resumes reattach in place with zero copy or S3 restore.
//! Once a cold session has been detached past `pvc_grace`, this sweeper creates
//! a `VolumeSnapshot` (`wait_ready = true`), verifies atomically under
//! `sessions::lock_state` that the session is still cold with no pod, commits
//! `compact_workspace_pvc`, and deletes the PVC — rolling back the snapshot if
//! the session woke up in the meantime.

use std::sync::Arc;

use chrono::Utc;
use daimyo_launcher::{LaunchTarget, workspace_snapshot_name};
use daimyo_store::sessions;
use daimyo_types::ids::{AgentName, ProjectName};
use daimyo_types::session::SessionState;
use daimyo_types::workload::Workload;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tracing::{info, warn};

use crate::deps::EngineDeps;

/// Default batch size per compaction pass.
pub const DEFAULT_COMPACTION_BATCH: i64 = 64;

/// Rate-limits compaction passes inside the shared broker sweep tick according
/// to `WorkspacePvcConfig::compaction_interval`.
#[derive(Default)]
pub struct WorkspaceCompactor {
    last_run: Mutex<Option<Instant>>,
}

impl WorkspaceCompactor {
    /// Creates a new compactor whose first tick runs immediately.
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs one compaction pass if PVC workspaces + snapshot class are enabled
    /// and `compaction_interval` has elapsed since the previous pass.
    pub async fn tick(&self, deps: &Arc<EngineDeps>) {
        let Some(pvc_cfg) = deps.cfg.workspace_pvc.as_ref() else {
            return;
        };
        if pvc_cfg.snapshot_class.is_empty() || !deps.backend.supports_workspace_pvc() {
            return;
        }
        {
            let mut last = self.last_run.lock().await;
            if let Some(prev) = *last
                && prev.elapsed() < pvc_cfg.compaction_interval
            {
                return;
            }
            *last = Some(Instant::now());
        }
        match sweep_compactable_pvcs(deps, DEFAULT_COMPACTION_BATCH).await {
            Ok(0) => {}
            Ok(compacted) => info!(
                compacted,
                "compacted cold workspace PVCs into VolumeSnapshots"
            ),
            Err(error) => warn!(%error, "workspace PVC compaction sweep failed"),
        }
    }
}

/// Compacts up to `limit` cold sessions whose workspace PVC has been detached
/// longer than `deps.cfg.workspace_pvc.pvc_grace`. Returns how many sessions
/// were compacted.
pub async fn sweep_compactable_pvcs(deps: &Arc<EngineDeps>, limit: i64) -> Result<usize, String> {
    let Some(pvc_cfg) = deps.cfg.workspace_pvc.as_ref() else {
        return Ok(0);
    };
    if pvc_cfg.snapshot_class.is_empty() || !deps.backend.supports_workspace_pvc() {
        return Ok(0);
    }
    let grace = chrono::Duration::from_std(pvc_cfg.pvc_grace).unwrap_or(chrono::Duration::MAX);
    let cutoff = Utc::now() - grace;

    let candidates = {
        let mut tx = deps
            .store
            .engine_tx()
            .await
            .map_err(|err| err.to_string())?;
        let rows = sessions::list_compactable_pvcs(&mut tx, cutoff, limit)
            .await
            .map_err(|err| err.to_string())?;
        tx.commit().await.map_err(|err| err.to_string())?;
        rows
    };

    let mut compacted = 0;
    for row in candidates {
        let Some(pvc) = row.workspace_pvc.clone() else {
            continue;
        };
        let (Ok(session), Ok(org), Ok(project), Ok(agent)) = (
            row.session_id(),
            row.org(),
            ProjectName::new(row.project.clone()),
            AgentName::new(row.agent.clone()),
        ) else {
            warn!(session = %row.id, "skipping workspace PVC compaction: malformed session identifiers");
            continue;
        };
        let target = LaunchTarget {
            workload: Workload::Session(session.clone()),
            org: org.clone(),
            project,
            agent,
        };
        let namespace = daimyo_types::crd::tasks_namespace(&org);
        // Unique suffix across repeated cold/hot/compact cycles; total length <= 48 chars.
        let suffix = format!("cold-{}", Utc::now().timestamp_millis());
        let snap_name = workspace_snapshot_name(&target.workload, &suffix);

        // Create and await CSI snapshot readiness OUTSIDE any Postgres row lock.
        if let Err(err) = deps
            .backend
            .snapshot_workspace_pvc(
                &namespace,
                &target,
                &pvc,
                &snap_name,
                &pvc_cfg.snapshot_class,
                true,
            )
            .await
        {
            warn!(
                %session,
                %pvc,
                snapshot = %snap_name,
                error = %err,
                "creating VolumeSnapshot for cold workspace PVC failed"
            );
            continue;
        }

        // Re-check atomically under the session row lock before switching the
        // session over to the snapshot and deleting the PVC.
        let committed = match commit_compaction(deps, &session, &pvc, &snap_name, cutoff).await {
            Ok(committed) => committed,
            Err(err) => {
                warn!(
                    %session,
                    %pvc,
                    snapshot = %snap_name,
                    error = %err,
                    "committing workspace PVC compaction failed; rolling back VolumeSnapshot"
                );
                rollback_snapshot(deps, &namespace, &snap_name).await;
                continue;
            }
        };

        if !committed {
            // Session woke up, closed, or was compacted concurrently.
            rollback_snapshot(deps, &namespace, &snap_name).await;
            continue;
        }

        if let Err(err) = deps.backend.delete_workspace_pvc(&namespace, &pvc).await {
            warn!(
                %session,
                %pvc,
                snapshot = %snap_name,
                error = %err,
                "deleting compacted workspace PVC failed; session already references VolumeSnapshot"
            );
        }
        compacted += 1;
    }

    Ok(compacted)
}

async fn commit_compaction(
    deps: &Arc<EngineDeps>,
    session: &daimyo_types::ids::SessionId,
    expected_pvc: &str,
    snap_name: &str,
    cutoff: chrono::DateTime<Utc>,
) -> Result<bool, String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let Some((state, _)) = sessions::lock_state(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?
    else {
        return Ok(false);
    };
    if state != SessionState::Cold {
        return Ok(false);
    }
    let Some(current) = sessions::get(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?
    else {
        return Ok(false);
    };
    if current.state != SessionState::Cold
        || current.pod_handle.is_some()
        || current.workspace_pvc.as_deref() != Some(expected_pvc)
        || !current
            .workspace_pvc_detached_at
            .is_some_and(|at| at <= cutoff)
    {
        return Ok(false);
    }
    let committed = sessions::compact_workspace_pvc(&mut tx, session, snap_name)
        .await
        .map_err(|err| err.to_string())?;
    if committed {
        tx.commit().await.map_err(|err| err.to_string())?;
    }
    Ok(committed)
}

async fn rollback_snapshot(deps: &Arc<EngineDeps>, namespace: &str, snap_name: &str) {
    if let Err(err) = deps
        .backend
        .delete_workspace_snapshot(namespace, snap_name)
        .await
    {
        warn!(
            %namespace,
            snapshot = %snap_name,
            error = %err,
            "rolling back unused compaction VolumeSnapshot failed"
        );
    }
}
