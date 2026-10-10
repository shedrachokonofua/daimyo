//! The archive a session leaves when it closes (§11a.2, §15.1).
//!
//! `transcript.jsonl` is the session log — the same events, ids and
//! sequences the session SSE replays (§14.1) — and `session.json` the session
//! row with its turns. Each turn's own archive stays under its task prefix.

use std::sync::Arc;

use daimyo_archive::{ArchivedTurn, SessionRecord};
use daimyo_store::{orgs, sessions, tasks};
use daimyo_types::crd::OrgSpec;
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{IdError, SessionId};
use tracing::warn;

use crate::deps::EngineDeps;

/// Archives a closed session under
/// `sessions/<project>/<agent>/<yyyy>/<mm>/<id>/` in the org bucket.
///
/// Called once the close committed and its ended turns were settled, so the
/// transcript holds every turn's final events. Failures are logged: the
/// database keeps the session and its log either way.
pub(super) async fn archive(deps: &Arc<EngineDeps>, session: &SessionId) {
    let Some(archive) = deps.archive.clone() else {
        return;
    };
    let (bucket, record, transcript) = match load(deps, session).await {
        Ok(Some(loaded)) => loaded,
        Ok(None) => return,
        Err(err) => {
            warn!(%session, error = %err, "reading the closed session for its archive failed");
            return;
        }
    };
    if let Err(err) = archive.write_session(&bucket, &record, &transcript).await {
        warn!(%session, error = %err, "session archive write failed");
    }
}

/// The bucket, record and transcript of a closed session; `None` while the
/// session is open.
async fn load(
    deps: &EngineDeps,
    session: &SessionId,
) -> Result<Option<(String, SessionRecord, Vec<CloudEvent>)>, String> {
    let mut tx = deps.store.engine_tx().await.map_err(|e| e.to_string())?;
    let Some(row) = sessions::get(&mut tx, session)
        .await
        .map_err(|e| e.to_string())?
    else {
        return Ok(None);
    };
    if !row.state.is_terminal() {
        return Ok(None);
    }
    let org = orgs::get(&mut tx, &row.org_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("org {} is gone", row.org_id))?;
    let spec: OrgSpec = serde_json::from_value(org.spec).map_err(|e| e.to_string())?;
    sessions::sync_log(&mut tx, session)
        .await
        .map_err(|e| e.to_string())?;
    let transcript = sessions::log_after(&mut tx, session, 0, i64::MAX)
        .await
        .map_err(|e| e.to_string())?;
    let turns = sessions::turns(&mut tx, session)
        .await
        .map_err(|e| e.to_string())?;
    tx.commit().await.map_err(|e| e.to_string())?;
    Ok(Some((
        spec.storage.bucket,
        record(&row, &turns)?,
        transcript,
    )))
}

/// The archived record of a session row and its turns, oldest first.
fn record(row: &sessions::SessionRow, turns: &[tasks::TaskRow]) -> Result<SessionRecord, String> {
    let turns = turns
        .iter()
        .zip(1_u32..)
        .map(|(turn, number)| {
            Ok(ArchivedTurn {
                turn: number,
                task: turn.task_id().map_err(|e| e.to_string())?,
                state: turn.state,
                failure_reason: turn.failure_reason,
                created_at: turn.created_at,
                ended_at: turn.ended_at,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let id = |err: IdError| err.to_string();
    Ok(SessionRecord {
        session: row.session_id().map_err(|e| e.to_string())?,
        org: row.org().map_err(|e| e.to_string())?,
        project: row.project.parse().map_err(id)?,
        agent: row.agent.parse().map_err(id)?,
        revision: row.revision.parse().map_err(id)?,
        turn_operation: row.turn_operation.parse().map_err(id)?,
        owner: row.owner.clone(),
        state: row.state,
        workspace_ref: row.workspace_ref.clone(),
        checkpoint: row.checkpoint.clone(),
        turns,
        created_at: row.created_at,
        ended_at: row.ended_at,
    })
}
