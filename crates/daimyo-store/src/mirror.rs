//! Removal of rows mirrored from deleted CRs (§6.1).
//!
//! The config controller is the only writer of the mirrored tables. When a
//! CR is deleted (or was deleted while no controller watched), its rows go,
//! so authorization, routing and triggers stop using them.
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// The `Ready` reason of a revision retired because its agent was deleted
/// (§6.5).
pub const AGENT_DELETED: &str = "AgentDeleted";

/// A CR kind the config controller mirrors into the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MirroredKind {
    /// `Org`: the `orgs` row.
    Org,
    /// `Project`: the `projects` row.
    Project,
    /// `Agent`: the `agents` row and its `agent_endpoints`. Revisions stay
    /// (tasks and history name them) but are retired, so they never resolve
    /// again; a recreated agent numbers its next revision after the newest
    /// kept one and never reuses an id.
    Agent,
    /// `ConfigBundle`: every mirrored version.
    ConfigBundle,
    /// `SandboxClass`: the `sandbox_classes` row.
    SandboxClass,
    /// `Workflow`: the `workflows` row.
    Workflow,
    /// `Policy`: the `policies` row.
    Policy,
}

/// Deletes the rows mirrored from the `kind` object `name` of org `org_id`.
///
/// For [`MirroredKind::Org`], `name` is ignored and the org row is deleted.
/// Deleting rows that do not exist is not an error.
pub async fn delete(
    conn: &mut PgConnection,
    kind: MirroredKind,
    org_id: &str,
    name: &str,
) -> Result<()> {
    match kind {
        MirroredKind::Org => {
            sqlx::query!("DELETE FROM orgs WHERE org_id = $1", org_id)
                .execute(conn)
                .await?;
        }
        MirroredKind::Project => {
            sqlx::query!(
                "DELETE FROM projects WHERE org_id = $1 AND name = $2",
                org_id,
                name
            )
            .execute(conn)
            .await?;
        }
        MirroredKind::Agent => {
            sqlx::query!(
                "DELETE FROM schedules WHERE org_id = $1 AND kind = 'agent' AND owner = $2",
                org_id,
                name
            )
            .execute(&mut *conn)
            .await?;
            sqlx::query!(
                "DELETE FROM agent_endpoints WHERE org_id = $1 AND agent = $2",
                org_id,
                name
            )
            .execute(&mut *conn)
            .await?;
            sqlx::query!(
                "DELETE FROM agents WHERE org_id = $1 AND name = $2",
                org_id,
                name
            )
            .execute(&mut *conn)
            .await?;
            let ready = serde_json::to_value(daimyo_types::crd::Condition::new(
                "Ready",
                "False",
                AGENT_DELETED,
                "the agent was deleted; the revision is kept for history",
            ))
            .expect("a condition is JSON");
            crate::revisions::retire_all(conn, org_id, name, &ready).await?;
        }
        MirroredKind::ConfigBundle => {
            sqlx::query!(
                "DELETE FROM config_bundles WHERE org_id = $1 AND name = $2",
                org_id,
                name
            )
            .execute(conn)
            .await?;
        }
        MirroredKind::SandboxClass => {
            sqlx::query!(
                "DELETE FROM sandbox_classes WHERE org_id = $1 AND name = $2",
                org_id,
                name
            )
            .execute(conn)
            .await?;
        }
        MirroredKind::Workflow => {
            sqlx::query!(
                "DELETE FROM schedules WHERE org_id = $1 AND kind = 'workflow' AND owner = $2",
                org_id,
                name
            )
            .execute(&mut *conn)
            .await?;
            sqlx::query!(
                "DELETE FROM workflows WHERE org_id = $1 AND name = $2",
                org_id,
                name
            )
            .execute(conn)
            .await?;
        }
        MirroredKind::Policy => {
            sqlx::query!(
                "DELETE FROM policies WHERE org_id = $1 AND name = $2",
                org_id,
                name
            )
            .execute(conn)
            .await?;
        }
    }
    Ok(())
}

/// Every `(org_id, name)` the store mirrors for `kind`, across orgs.
///
/// Org rows list as `(org_id, org_id)`. Agents include endpoint rows left
/// without an agent row. Cross-org by nature, so callers pass an
/// engine-pool connection.
pub async fn list_keys(
    conn: &mut PgConnection,
    kind: MirroredKind,
) -> Result<Vec<(String, String)>> {
    let keys = match kind {
        MirroredKind::Org => {
            sqlx::query!(r#"SELECT org_id AS "org_id!", org_id AS "name!" FROM orgs"#)
                .fetch_all(conn)
                .await?
                .into_iter()
                .map(|row| (row.org_id, row.name))
                .collect()
        }
        MirroredKind::Project => sqlx::query!("SELECT org_id, name FROM projects")
            .fetch_all(conn)
            .await?
            .into_iter()
            .map(|row| (row.org_id, row.name))
            .collect(),
        MirroredKind::Agent => sqlx::query!(
            r#"
            SELECT org_id AS "org_id!", name AS "name!" FROM agents
            UNION
            SELECT org_id, agent FROM agent_endpoints
            "#
        )
        .fetch_all(conn)
        .await?
        .into_iter()
        .map(|row| (row.org_id, row.name))
        .collect(),
        MirroredKind::ConfigBundle => {
            sqlx::query!("SELECT DISTINCT org_id, name FROM config_bundles")
                .fetch_all(conn)
                .await?
                .into_iter()
                .map(|row| (row.org_id, row.name))
                .collect()
        }
        MirroredKind::SandboxClass => sqlx::query!("SELECT org_id, name FROM sandbox_classes")
            .fetch_all(conn)
            .await?
            .into_iter()
            .map(|row| (row.org_id, row.name))
            .collect(),
        MirroredKind::Workflow => sqlx::query!("SELECT org_id, name FROM workflows")
            .fetch_all(conn)
            .await?
            .into_iter()
            .map(|row| (row.org_id, row.name))
            .collect(),
        MirroredKind::Policy => sqlx::query!("SELECT org_id, name FROM policies")
            .fetch_all(conn)
            .await?
            .into_iter()
            .map(|row| (row.org_id, row.name))
            .collect(),
    };
    Ok(keys)
}
