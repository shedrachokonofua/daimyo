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

/// Where a row came from. The controller's resync removes a mirrored row only
/// when its CR is gone; rows the API or the server writes are no CR's and
/// must outlive a relist.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    /// A mirrored CR (the `origin` column's `crd`).
    Crd,
    /// A workflow script admission wrote on `:run` or `:save` (`api`).
    Api,
    /// The built-in `workflow-runner` agent (§11.5, `platform`).
    Platform,
}

impl Origin {
    /// The value the `origin` column stores.
    pub fn as_str(self) -> &'static str {
        match self {
            Origin::Crd => "crd",
            Origin::Api => "api",
            Origin::Platform => "platform",
        }
    }
}

/// Whether the agent `name` of `org_id` is the built-in platform agent's row.
async fn is_platform_row(conn: &mut PgConnection, org_id: &str, name: &str) -> Result<bool> {
    let platform = Origin::Platform.as_str();
    let exists = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM agents WHERE org_id = $1 AND name = $2 AND origin = $3) AS "exists!""#,
        org_id,
        name,
        platform
    )
    .fetch_one(conn)
    .await?;
    Ok(exists)
}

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
    /// `Schedule`: a standalone schedule row (`source = resource`), named by
    /// the CR name rather than by `kind = schedule`.
    Schedule,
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
            crate::schedules::lock_config(&mut *conn, org_id).await?;
            if is_platform_row(&mut *conn, org_id, name).await? {
                // The built-in runner is no CR's, so no CR deletion removes it.
                return Ok(());
            }
            // Nested schedules leave with the agent. A standalone schedule
            // that targeted it stays, but cannot fire until the agent returns.
            sqlx::query!(
                "UPDATE schedules SET target_ready = false, updated_at = now() \
                 WHERE org_id = $1 AND kind = 'agent' AND owner = $2 AND source = 'resource'",
                org_id,
                name
            )
            .execute(&mut *conn)
            .await?;
            sqlx::query!(
                "DELETE FROM schedules WHERE org_id = $1 AND kind = 'agent' AND owner = $2 AND source = 'spec'",
                org_id,
                name
            )
            .execute(&mut *conn)
            .await?;
            let _ = crate::event_subscriptions::delete_by_controller_owner(
                &mut *conn,
                org_id,
                &format!("controller:agent:{name}"),
            )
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
                "DELETE FROM schedules WHERE org_id = $1 AND kind = 'workflow' AND owner = $2 AND source = 'spec'",
                org_id,
                name
            )
            .execute(&mut *conn)
            .await?;
            let _ = crate::event_subscriptions::delete_by_controller_owner(
                &mut *conn,
                org_id,
                &format!("controller:workflow:{name}"),
            )
            .await?;
            sqlx::query!(
                "DELETE FROM workflows WHERE org_id = $1 AND name = $2 AND origin = $3",
                org_id,
                name,
                Origin::Crd.as_str()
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
        MirroredKind::Schedule => {
            // Event deletion has no UID here; a completed relist confirms the
            // name is absent. UID-scoped deletion is `schedules::delete_resource`.
            crate::schedules::delete_resource(conn, org_id, name, None).await?;
        }
    }
    Ok(())
}

/// Every `(org_id, name)` the store mirrors for `kind`, across orgs.
///
/// Org rows list as `(org_id, org_id)`. Agents list the CR-mirrored rows and
/// the endpoint rows left without one, but not the built-in runner's: no CR
/// owns those. Workflows list only the CR-mirrored rows, not the ones script
/// admission wrote. Cross-org by nature, so callers pass an engine-pool
/// connection.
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
            SELECT org_id AS "org_id!", name AS "name!" FROM agents WHERE origin = $1
            UNION
            SELECT e.org_id, e.agent FROM agent_endpoints e
            WHERE NOT EXISTS (
                SELECT 1 FROM agents a
                WHERE a.org_id = e.org_id AND a.name = e.agent AND a.origin = $2
            )
            "#,
            Origin::Crd.as_str(),
            Origin::Platform.as_str()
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
        MirroredKind::Workflow => sqlx::query!(
            "SELECT org_id, name FROM workflows WHERE origin = $1",
            Origin::Crd.as_str()
        )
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
        MirroredKind::Schedule => crate::schedules::list_resource_keys(conn).await?,
    };
    Ok(keys)
}
