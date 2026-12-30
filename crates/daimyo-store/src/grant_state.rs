//! Durable narrowed grants, grant epoch, and revocation/drain state for tasks
//! and sessions (§8.6, decisions 137, 168, 175).

use chrono::{DateTime, Utc};
use daimyo_types::crd::GrantSpec;
use daimyo_types::ids::{SessionId, TaskId};
use daimyo_types::workload::Workload;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

/// Durable revocation/drain state of a workload's grants.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrantDrainState {
    /// Grants have not been revoked.
    Active,
    /// Revocation is durably recorded; live sidecar drain is still in progress.
    Revoking,
    /// No further writes may begin and all admitted writes have drained.
    Drained,
}

impl GrantDrainState {
    /// Wire / DB string spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Revoking => "revoking",
            Self::Drained => "drained",
        }
    }

    /// Parses the stored column value.
    pub fn parse(raw: &str) -> Self {
        match raw {
            "revoking" => Self::Revoking,
            "drained" => Self::Drained,
            _ => Self::Active,
        }
    }
}

/// Persisted grant projection and revocation/drain state for one workload.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkloadGrantState {
    /// Narrowed grants when `grantScope` was applied (`None` = use revision grants).
    pub effective_grants: Option<Vec<GrantSpec>>,
    /// Canonical SHA-256 hex digest of the effective grants.
    pub effective_grant_digest: Option<String>,
    /// Current grant epoch (starts at 1).
    pub grant_epoch: i64,
    /// Revoked epoch when revocation has been persisted.
    pub grant_revoked_epoch: Option<i64>,
    /// Current drain state (`active`, `revoking`, `drained`).
    pub drain_state: GrantDrainState,
    /// Timestamp revocation was persisted.
    pub revoked_at: Option<DateTime<Utc>>,
    /// Timestamp drain was confirmed.
    pub drained_at: Option<DateTime<Utc>>,
}

/// Stores the narrowed effective grants and digest on a task row.
pub async fn set_task_grants(
    conn: &mut PgConnection,
    task_id: &TaskId,
    effective_grants: Option<&[GrantSpec]>,
    effective_digest: &str,
) -> Result<()> {
    let grants_json = effective_grants.map(jsonb::encode).transpose()?;
    sqlx::query(
        r#"
        UPDATE tasks
        SET effective_grants = $2, effective_grant_digest = $3
        WHERE id = $1
        "#,
    )
    .bind(task_id.as_str())
    .bind(grants_json)
    .bind(effective_digest)
    .execute(conn)
    .await?;
    Ok(())
}

/// Stores the narrowed effective grants and digest on a session row.
pub async fn set_session_grants(
    conn: &mut PgConnection,
    session_id: &SessionId,
    effective_grants: Option<&[GrantSpec]>,
    effective_digest: &str,
) -> Result<()> {
    let grants_json = effective_grants.map(jsonb::encode).transpose()?;
    sqlx::query(
        r#"
        UPDATE sessions
        SET effective_grants = $2, effective_grant_digest = $3
        WHERE id = $1
        "#,
    )
    .bind(session_id.as_str())
    .bind(grants_json)
    .bind(effective_digest)
    .execute(conn)
    .await?;
    Ok(())
}

/// Records a live refresh: the session's pod now holds the whole grant set of
/// `revision`. The database forgets the revision when the pod changes.
pub async fn set_session_live_grants(
    conn: &mut PgConnection,
    session_id: &SessionId,
    revision: &str,
    digest: &str,
) -> Result<()> {
    sqlx::query(
        r#"
        UPDATE sessions
        SET grants_revision = $2, effective_grant_digest = $3
        WHERE id = $1 AND effective_grants IS NULL
        "#,
    )
    .bind(session_id.as_str())
    .bind(revision)
    .bind(digest)
    .execute(conn)
    .await?;
    Ok(())
}

/// Increments a task's `grant_epoch` after a live grant rotation/renewal (§8.6).
/// No-op if the task's grants have already been revoked.
pub async fn bump_task_grant_epoch(
    conn: &mut PgConnection,
    task_id: &TaskId,
) -> Result<Option<i64>> {
    let epoch = sqlx::query_scalar::<_, i64>(
        r#"
        UPDATE tasks
        SET grant_epoch = grant_epoch + 1
        WHERE id = $1 AND grant_revoked_epoch IS NULL
        RETURNING grant_epoch
        "#,
    )
    .bind(task_id.as_str())
    .fetch_optional(conn)
    .await?;
    Ok(epoch)
}

/// Increments a session's `grant_epoch` after a live grant rotation/renewal (§8.6).
/// No-op if the session's grants have already been revoked.
pub async fn bump_session_grant_epoch(
    conn: &mut PgConnection,
    session_id: &SessionId,
) -> Result<Option<i64>> {
    let epoch = sqlx::query_scalar::<_, i64>(
        r#"
        UPDATE sessions
        SET grant_epoch = grant_epoch + 1
        WHERE id = $1 AND grant_revoked_epoch IS NULL
        RETURNING grant_epoch
        "#,
    )
    .bind(session_id.as_str())
    .fetch_optional(conn)
    .await?;
    Ok(epoch)
}

/// Reads the grant state of a task.
pub async fn get_task(
    conn: &mut PgConnection,
    task_id: &TaskId,
) -> Result<Option<WorkloadGrantState>> {
    let row = sqlx::query(
        r#"
        SELECT effective_grants, effective_grant_digest, grant_epoch,
               grant_revoked_epoch, grant_drain_state, grant_revoked_at, grant_drained_at
        FROM tasks
        WHERE id = $1
        "#,
    )
    .bind(task_id.as_str())
    .fetch_optional(conn)
    .await?;
    row.map(parse_row).transpose()
}

/// Reads the grant state of a session.
pub async fn get_session(
    conn: &mut PgConnection,
    session_id: &SessionId,
) -> Result<Option<WorkloadGrantState>> {
    let row = sqlx::query(
        r#"
        SELECT effective_grants, effective_grant_digest, grant_epoch,
               grant_revoked_epoch, grant_drain_state, grant_revoked_at, grant_drained_at
        FROM sessions
        WHERE id = $1
        "#,
    )
    .bind(session_id.as_str())
    .fetch_optional(conn)
    .await?;
    row.map(parse_row).transpose()
}

/// Reads the grant state of a task or session workload.
pub async fn get_workload(
    conn: &mut PgConnection,
    workload: &Workload,
) -> Result<Option<WorkloadGrantState>> {
    match workload {
        Workload::Task(id) => get_task(conn, id).await,
        Workload::Session(id) => get_session(conn, id).await,
    }
}

/// Persists grant revocation on a task (`revoking`), idempotently preserving an
/// already-`drained` state for the same epoch.
pub async fn mark_task_revoking(
    conn: &mut PgConnection,
    task_id: &TaskId,
) -> Result<Option<WorkloadGrantState>> {
    let row = sqlx::query(
        r#"
        UPDATE tasks
        SET grant_revoked_epoch = COALESCE(grant_revoked_epoch, grant_epoch),
            grant_drain_state = CASE WHEN grant_drain_state = 'drained' THEN 'drained' ELSE 'revoking' END,
            grant_revoked_at = COALESCE(grant_revoked_at, now())
        WHERE id = $1
        RETURNING effective_grants, effective_grant_digest, grant_epoch,
                  grant_revoked_epoch, grant_drain_state, grant_revoked_at, grant_drained_at
        "#,
    )
    .bind(task_id.as_str())
    .fetch_optional(conn)
    .await?;
    row.map(parse_row).transpose()
}

/// Persists confirmed grant drain on a task (`drained`).
pub async fn mark_task_drained(
    conn: &mut PgConnection,
    task_id: &TaskId,
) -> Result<Option<WorkloadGrantState>> {
    let row = sqlx::query(
        r#"
        UPDATE tasks
        SET grant_revoked_epoch = COALESCE(grant_revoked_epoch, grant_epoch),
            grant_drain_state = 'drained',
            grant_revoked_at = COALESCE(grant_revoked_at, now()),
            grant_drained_at = COALESCE(grant_drained_at, now())
        WHERE id = $1
        RETURNING effective_grants, effective_grant_digest, grant_epoch,
                  grant_revoked_epoch, grant_drain_state, grant_revoked_at, grant_drained_at
        "#,
    )
    .bind(task_id.as_str())
    .fetch_optional(conn)
    .await?;
    row.map(parse_row).transpose()
}

/// Persists grant revocation on a session (`revoking`), idempotently preserving
/// an already-`drained` state for the same epoch.
pub async fn mark_session_revoking(
    conn: &mut PgConnection,
    session_id: &SessionId,
) -> Result<Option<WorkloadGrantState>> {
    let row = sqlx::query(
        r#"
        UPDATE sessions
        SET grant_revoked_epoch = COALESCE(grant_revoked_epoch, grant_epoch),
            grant_drain_state = CASE WHEN grant_drain_state = 'drained' THEN 'drained' ELSE 'revoking' END,
            grant_revoked_at = COALESCE(grant_revoked_at, now())
        WHERE id = $1
        RETURNING effective_grants, effective_grant_digest, grant_epoch,
                  grant_revoked_epoch, grant_drain_state, grant_revoked_at, grant_drained_at
        "#,
    )
    .bind(session_id.as_str())
    .fetch_optional(conn)
    .await?;
    row.map(parse_row).transpose()
}

/// Reads the grant state of a task while holding a `FOR UPDATE` row lock inside
/// the caller's transaction (R3 G2).
pub async fn get_task_for_update(
    conn: &mut PgConnection,
    task_id: &TaskId,
) -> Result<Option<WorkloadGrantState>> {
    let row = sqlx::query(
        r#"
        SELECT effective_grants, effective_grant_digest, grant_epoch,
               grant_revoked_epoch, grant_drain_state, grant_revoked_at, grant_drained_at
        FROM tasks
        WHERE id = $1
        FOR UPDATE
        "#,
    )
    .bind(task_id.as_str())
    .fetch_optional(conn)
    .await?;
    row.map(parse_row).transpose()
}

/// Reads the grant state of a session while holding a `FOR UPDATE` row lock
/// inside the caller's transaction (R3 G2).
pub async fn get_session_for_update(
    conn: &mut PgConnection,
    session_id: &SessionId,
) -> Result<Option<WorkloadGrantState>> {
    let row = sqlx::query(
        r#"
        SELECT effective_grants, effective_grant_digest, grant_epoch,
               grant_revoked_epoch, grant_drain_state, grant_revoked_at, grant_drained_at
        FROM sessions
        WHERE id = $1
        FOR UPDATE
        "#,
    )
    .bind(session_id.as_str())
    .fetch_optional(conn)
    .await?;
    row.map(parse_row).transpose()
}

/// Lists tasks whose grants are durably `revoking` and still need fencing /
/// drain confirmation by the background reconciler (R3 G2 New 2).
pub async fn list_revoking_tasks(conn: &mut PgConnection, limit: i64) -> Result<Vec<TaskId>> {
    let rows: Vec<String> = sqlx::query_scalar(
        r#"
        SELECT id
        FROM tasks
        WHERE grant_drain_state = 'revoking'
        ORDER BY grant_revoked_at ASC NULLS LAST
        LIMIT $1
        "#,
    )
    .bind(limit.max(1))
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|raw| raw.parse::<TaskId>().ok())
        .collect())
}

/// Lists sessions whose grants are durably `revoking` and still need fencing /
/// drain confirmation by the background reconciler (R3 G2 New 2).
pub async fn list_revoking_sessions(conn: &mut PgConnection, limit: i64) -> Result<Vec<SessionId>> {
    let rows: Vec<String> = sqlx::query_scalar(
        r#"
        SELECT id
        FROM sessions
        WHERE grant_drain_state = 'revoking'
        ORDER BY grant_revoked_at ASC NULLS LAST
        LIMIT $1
        "#,
    )
    .bind(limit.max(1))
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|raw| raw.parse::<SessionId>().ok())
        .collect())
}

/// Persists confirmed grant drain on a session (`drained`).
pub async fn mark_session_drained(
    conn: &mut PgConnection,
    session_id: &SessionId,
) -> Result<Option<WorkloadGrantState>> {
    let row = sqlx::query(
        r#"
        UPDATE sessions
        SET grant_revoked_epoch = COALESCE(grant_revoked_epoch, grant_epoch),
            grant_drain_state = 'drained',
            grant_revoked_at = COALESCE(grant_revoked_at, now()),
            grant_drained_at = COALESCE(grant_drained_at, now())
        WHERE id = $1
        RETURNING effective_grants, effective_grant_digest, grant_epoch,
                  grant_revoked_epoch, grant_drain_state, grant_revoked_at, grant_drained_at
        "#,
    )
    .bind(session_id.as_str())
    .fetch_optional(conn)
    .await?;
    row.map(parse_row).transpose()
}

fn parse_row(row: sqlx::postgres::PgRow) -> Result<WorkloadGrantState> {
    let grants_val: Option<serde_json::Value> = row.try_get("effective_grants")?;
    let effective_grants = grants_val
        .map(serde_json::from_value::<Vec<GrantSpec>>)
        .transpose()
        .map_err(|e| crate::StoreError::from(sqlx::Error::Decode(Box::new(e))))?;
    let drain_raw: String = row.try_get("grant_drain_state")?;
    Ok(WorkloadGrantState {
        effective_grants,
        effective_grant_digest: row.try_get("effective_grant_digest")?,
        grant_epoch: row.try_get("grant_epoch")?,
        grant_revoked_epoch: row.try_get("grant_revoked_epoch")?,
        drain_state: GrantDrainState::parse(&drain_raw),
        revoked_at: row.try_get("grant_revoked_at")?,
        drained_at: row.try_get("grant_drained_at")?,
    })
}
