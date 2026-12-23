//! Tells workflow runs that a place they asked for is theirs: each grant once,
//! as the signal the ask named (INV-LEASE-13).

use std::sync::Arc;
use std::time::Duration;

use daimyo_store::lease_groups::{GRANTS_TOPIC, untold};
use daimyo_store::log_wake::LogWake;
use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::json;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::engine::WorkflowDeps;
use crate::error::into_problem;

/// Whom the signals come from.
const SENDER: &str = "daimyo:lease-groups";
/// How often grants are looked for without a wake.
const BACKSTOP: Duration = Duration::from_secs(5);

/// Tells runs of their grants until `shutdown`.
pub async fn tell_grants(deps: Arc<WorkflowDeps>, shutdown: CancellationToken) {
    let mut wake = LogWake::work(&deps.store, GRANTS_TOPIC);
    loop {
        wake.drain();
        loop {
            match tell_next(&deps).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(problem) => {
                    warn!(?problem, "a run was not told of its place");
                    break;
                }
            }
        }
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = wake.changed() => {}
            () = tokio::time::sleep(BACKSTOP) => {}
        }
    }
}

/// Tells one run of its grant; `false` when nobody is left to tell. The signal
/// and the note that it was sent commit together.
pub async fn tell_next(deps: &WorkflowDeps) -> Result<bool, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(into_problem)?;
    let Some(grant) = untold(&mut tx).await.map_err(into_problem)? else {
        return Ok(false);
    };
    let told = crate::signals::deliver(
        &mut tx,
        grant.wake["run"].as_str().unwrap_or_default(),
        SENDER,
        Some(&format!("place:{}", grant.number)),
        grant.wake["name"].as_str().unwrap_or_default(),
        &json!({"kind": "place.granted", "key": grant.key, "group": grant.group,
                "number": grant.number}),
        false,
    )
    .await;
    match told {
        Ok(_) => {}
        // It ended, or takes no such signal: asking again would not help. The
        // place shows as held, and ends with what it follows.
        Err(problem)
            if matches!(
                problem.kind,
                ProblemKind::Conflict | ProblemKind::NotFound | ProblemKind::InvalidInput
            ) =>
        {
            warn!(key = %grant.key, org = %grant.org_id, ?problem, "a run refused the signal of its place");
        }
        Err(problem) => return Err(problem),
    }
    tx.commit().await.map_err(into_problem)?;
    Ok(true)
}
