//! Workflow members of a swarm (roadmap #12).
//!
//! Board items assigned to a workflow member start one run each, as the
//! principal that added the member, idempotently keyed on the item; the
//! store trigger settles the item when the run ends. Canceling an item
//! cancels its run.

use std::sync::Arc;
use std::time::Duration;

use daimyo_store::board_members;
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::task::{TriggerInfo, TriggerKind};
use serde_json::json;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::admission::{AuthzSource, WorkflowAdmission};
use crate::engine::WorkflowDeps;
use crate::view::StartWorkflow;

const BATCH: i64 = 32;

/// One dispatch pass: starts runs for waiting items and cancels runs whose
/// items were canceled. Returns how many items it moved.
pub async fn dispatch_once(admission: &WorkflowAdmission) -> Result<usize, String> {
    let deps = admission.deps();
    let mut tx = deps.store.engine_tx().await.map_err(|e| e.to_string())?;
    let waiting = board_members::dispatchable(&mut tx, BATCH)
        .await
        .map_err(|e| e.to_string())?;
    let mut moved = 0;
    // Governance `maxConcurrentRuns` per swarm (#18): (cap, active).
    let mut caps: std::collections::HashMap<String, (Option<i64>, i64)> = Default::default();
    for item in waiting {
        if !caps.contains_key(&item.swarm_id) {
            let cap = daimyo_store::swarm_governance::get(&mut tx, &item.swarm_id)
                .await
                .map_err(|e| e.to_string())?
                .and_then(|spec| {
                    spec.get("maxConcurrentRuns")
                        .and_then(serde_json::Value::as_i64)
                });
            let active = daimyo_store::swarm_governance::active_runs(&mut tx, &item.swarm_id)
                .await
                .map_err(|e| e.to_string())?;
            caps.insert(item.swarm_id.clone(), (cap, active));
        }
        let slot = caps.get_mut(&item.swarm_id).expect("inserted above");
        if slot.0.is_some_and(|cap| slot.1 >= cap) {
            continue;
        }
        slot.1 += 1;
        let started = start(admission, &item).await;
        match started {
            Ok(run) => {
                board_members::bind_run(&mut tx, &item.item_id, &run)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            Err(detail) => {
                board_members::refuse(&mut tx, &item.item_id, &detail)
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
        moved += 1;
    }
    let canceled = board_members::canceled_runs(&mut tx, BATCH)
        .await
        .map_err(|e| e.to_string())?;
    tx.commit().await.map_err(|e| e.to_string())?;
    for (run, item, principal) in canceled {
        let Ok(principal) = serde_json::from_value::<Principal>(principal) else {
            warn!(%run, %item, "workflow member principal unreadable");
            continue;
        };
        if let Err(problem) = admission.cancel(&principal, &run).await {
            warn!(%run, %item, ?problem, "canceling a member run failed");
        } else {
            moved += 1;
        }
    }
    Ok(moved)
}

async fn start(
    admission: &WorkflowAdmission,
    item: &board_members::Dispatch,
) -> Result<String, String> {
    let principal: Principal =
        serde_json::from_value(item.principal.clone()).map_err(|e| e.to_string())?;
    let org = OrgName::new(&item.org_id).map_err(|e| e.to_string())?;
    let project = ProjectName::new(&item.project).map_err(|e| e.to_string())?;
    let view = admission
        .start(
            &principal,
            StartWorkflow {
                org,
                project,
                workflow: item.workflow.clone(),
                input: json!({
                    "item": {"id": item.item_id, "title": item.title, "swarm": item.swarm_id,
                             "assignee": item.alias},
                    "input": item.input,
                }),
                idempotency_key: Some(format!("board-member/{}", item.item_id)),
                trigger: TriggerInfo::new(TriggerKind::Workflow, principal.sub()),
            },
        )
        .await
        .map_err(|p| p.detail.unwrap_or_else(|| p.title.clone()))?;
    Ok(view.id)
}

/// The dispatcher loop.
pub async fn run(
    deps: Arc<WorkflowDeps>,
    authz: Arc<dyn AuthzSource>,
    shutdown: CancellationToken,
) {
    let admission = WorkflowAdmission::new(deps, authz);
    loop {
        let pause = match dispatch_once(&admission).await {
            Ok(0) => Duration::from_secs(1),
            Ok(_) => Duration::from_millis(50),
            Err(error) => {
                warn!(%error, "workflow member dispatch failed");
                Duration::from_secs(5)
            }
        };
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(pause) => {}
        }
    }
}
