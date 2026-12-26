//! Keeps why a runner lost a task's run, so the turn can say it.

use chrono::Utc;
use daimyo_launcher::{Backend, Handle, MoleculeHandle};
use daimyo_store::{StoreError, task_events};
use daimyo_types::events::TASK_RESUMED_V1;
use daimyo_types::ids::TaskId;
use daimyo_types::interruption::{Interruption, InterruptionCause};
use serde::Deserialize as _;
use sqlx::PgConnection;

/// `runner unreachable` for the run `handle` names, which the backend has
/// just confirmed gone with no report. None for a backend without runners.
pub(crate) fn unreachable(handle: &Handle) -> Option<Interruption> {
    let runner = MoleculeHandle::from_json(&handle.0).ok()?.runner_label();
    Some(Interruption::new(
        InterruptionCause::RunnerUnreachable,
        runner,
        Utc::now(),
    ))
}

/// [`unreachable`], once a locate confirms the run gone. None while it is
/// there or cannot be located: an error is no proof of loss.
pub(crate) async fn unreported(backend: &dyn Backend, handle: &Handle) -> Option<Interruption> {
    match backend.locate(handle).await {
        Ok(None) => unreachable(handle),
        Ok(Some(_)) | Err(_) => None,
    }
}

/// Whether `handle` names a run on a molecule runner, which keeps a cut run
/// readable for a few seconds only.
pub(crate) fn on_a_runner(handle: Option<&serde_json::Value>) -> bool {
    handle.is_some_and(|handle| MoleculeHandle::from_json(handle).is_ok())
}

/// The interruptions the task's resumes recorded, oldest first.
async fn resumes(conn: &mut PgConnection, task: &TaskId) -> Result<Vec<Interruption>, StoreError> {
    Ok(task_events::list_after(conn, task, None, i64::MAX)
        .await?
        .into_iter()
        .filter(|row| row.event.r#type == TASK_RESUMED_V1)
        .filter_map(|row| Interruption::deserialize(row.event.data.get("interruption")?).ok())
        .collect())
}

/// Whether the task already resumed for `why`: a server that stopped before it
/// deleted the run receives the same report again, and must not spend a second
/// resume on it.
pub(crate) async fn resumed_for(
    conn: &mut PgConnection,
    task: &TaskId,
    why: &Interruption,
) -> Result<bool, StoreError> {
    Ok(resumes(conn, task).await?.contains(why))
}

/// Why the task's latest resume happened, when that is known.
pub(crate) async fn last_resumed(
    conn: &mut PgConnection,
    task: &TaskId,
) -> Result<Option<Interruption>, StoreError> {
    Ok(resumes(conn, task).await?.pop())
}

/// Says that `why` is now stored on `task`.
pub(crate) fn log_stored(task: &TaskId, why: &Interruption) {
    tracing::info!(
        task_id = %task,
        cause = why.cause.as_str(),
        runner = %why.runner,
        at = %why.at_rfc3339(),
        "run interruption stored"
    );
}
