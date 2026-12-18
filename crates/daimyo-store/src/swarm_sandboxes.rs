//! Sandboxes attached to a swarm (roadmap #17).

use chrono::{DateTime, Utc};
use sqlx::{PgConnection, Row};

use crate::Result;

/// One attachment.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmSandbox {
    /// The sandbox.
    pub sandbox_id: String,
    /// The swarm.
    pub swarm_id: String,
    /// Its name within the swarm.
    pub name: String,
    /// Member aliases that may use it; `*` for all.
    pub members: Vec<String>,
    /// Who attached it.
    pub attached_by: String,
    /// The sandbox's state.
    pub state: String,
    /// The sandbox's class.
    pub class: String,
    /// When the sandbox expires.
    pub expires_at: DateTime<Utc>,
}

macro_rules! columns {
    () => {
        "a.sandbox_id, a.swarm_id, a.name, a.members, a.attached_by, s.state, s.class, s.expires_at"
    };
}

fn row(row: sqlx::postgres::PgRow) -> Result<SwarmSandbox> {
    Ok(SwarmSandbox {
        sandbox_id: row.try_get("sandbox_id")?,
        swarm_id: row.try_get("swarm_id")?,
        name: row.try_get("name")?,
        members: row.try_get("members")?,
        attached_by: row.try_get("attached_by")?,
        state: row.try_get("state")?,
        class: row.try_get("class")?,
        expires_at: row.try_get("expires_at")?,
    })
}

/// Attaches (or re-scopes) `sandbox` as `name`; `false` when the name or
/// the sandbox is already attached elsewhere.
pub async fn attach(
    conn: &mut PgConnection,
    org: &str,
    swarm: &str,
    name: &str,
    sandbox: &str,
    members: &[String],
    attached_by: &str,
) -> Result<bool> {
    let done = sqlx::query(
        "INSERT INTO swarm_sandboxes (sandbox_id, org_id, swarm_id, name, members, attached_by) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (sandbox_id) DO UPDATE SET members = EXCLUDED.members \
         WHERE swarm_sandboxes.swarm_id = EXCLUDED.swarm_id AND swarm_sandboxes.name = EXCLUDED.name",
    )
    .bind(sandbox)
    .bind(org)
    .bind(swarm)
    .bind(name)
    .bind(members)
    .bind(attached_by)
    .execute(conn)
    .await;
    match done {
        Ok(done) => Ok(done.rows_affected() == 1),
        Err(sqlx::Error::Database(e)) if e.is_unique_violation() => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Detaches `name`; `false` when nothing was attached under it.
pub async fn detach(conn: &mut PgConnection, swarm: &str, name: &str) -> Result<bool> {
    Ok(
        sqlx::query("DELETE FROM swarm_sandboxes WHERE swarm_id = $1 AND name = $2")
            .bind(swarm)
            .bind(name)
            .execute(conn)
            .await?
            .rows_affected()
            == 1,
    )
}

/// Detaches every sandbox of a closing swarm and returns their ids.
pub async fn detach_all(conn: &mut PgConnection, swarm: &str) -> Result<Vec<String>> {
    Ok(
        sqlx::query_scalar("DELETE FROM swarm_sandboxes WHERE swarm_id = $1 RETURNING sandbox_id")
            .bind(swarm)
            .fetch_all(conn)
            .await?,
    )
}

/// A swarm's sandboxes.
pub async fn list(conn: &mut PgConnection, swarm: &str) -> Result<Vec<SwarmSandbox>> {
    sqlx::query(concat!(
        "SELECT ",
        columns!(),
        " FROM swarm_sandboxes a JOIN sandboxes s ON s.id = a.sandbox_id \
         WHERE a.swarm_id = $1 ORDER BY a.name"
    ))
    .bind(swarm)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(row)
    .collect()
}

/// The attachment of one sandbox, if any.
pub async fn of_sandbox(conn: &mut PgConnection, sandbox: &str) -> Result<Option<SwarmSandbox>> {
    sqlx::query(concat!(
        "SELECT ",
        columns!(),
        " FROM swarm_sandboxes a JOIN sandboxes s ON s.id = a.sandbox_id WHERE a.sandbox_id = $1"
    ))
    .bind(sandbox)
    .fetch_optional(conn)
    .await?
    .map(row)
    .transpose()
}
