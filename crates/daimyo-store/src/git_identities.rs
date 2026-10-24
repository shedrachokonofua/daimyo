//! Durable GitLab users and the memberships Daimyo owns, never credentials.
//!
//! Reconcile inside a transaction: acquire [`lock_reconcile`] before looking up
//! the identity, perform the GitLab user/membership calls and store their results,
//! then commit. The lock also protects a first mint with no identity row yet.

use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// The GitLab identity shared by an agent's tasks.
#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct IdentityRow {
    /// Owning organization.
    pub org_id: String,
    /// Agent name within the organization.
    pub agent: String,
    /// GitLab user id, not a credential.
    pub gitlab_user_id: i64,
    /// When the mapping was first recorded.
    pub created_at: DateTime<Utc>,
}

/// A GitLab membership managed by Daimyo, not an inventory of all memberships.
#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct MembershipRow {
    /// Owning organization.
    pub org_id: String,
    /// Agent whose GitLab user holds this membership.
    pub agent: String,
    /// GitLab resource kind: `group` or `project`.
    pub kind: String,
    /// Full namespace or project path.
    pub path: String,
    /// Numeric GitLab group or project id.
    pub gitlab_id: i64,
    /// Reporter (20) or Developer (30).
    pub access_level: i16,
}

/// Serializes identity and membership reconciliation across broker replicas.
///
/// Must be called in an explicit transaction and held through external GitLab
/// calls and store writes. The transaction's commit or rollback releases it.
/// Hash collisions only serialize unrelated identities; tuple encoding avoids
/// ambiguous org/agent boundaries, and the prefix isolates this lock namespace.
pub async fn lock_reconcile(conn: &mut PgConnection, org: &str, agent: &str) -> Result<()> {
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended(\
         json_build_array('git_identity', $1::text, $2::text)::text, 0))",
    )
    .bind(org)
    .bind(agent)
    .execute(conn)
    .await?;
    Ok(())
}

/// Looks up the GitLab identity of one agent in one organization.
pub async fn get(conn: &mut PgConnection, org: &str, agent: &str) -> Result<Option<IdentityRow>> {
    Ok(sqlx::query_as::<_, IdentityRow>(
        "SELECT org_id, agent, gitlab_user_id, created_at FROM git_identities \
         WHERE org_id = $1 AND agent = $2",
    )
    .bind(org)
    .bind(agent)
    .fetch_optional(conn)
    .await?)
}

/// Records an identity, preserving its original creation timestamp on update.
pub async fn upsert(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    gitlab_user_id: i64,
) -> Result<IdentityRow> {
    Ok(sqlx::query_as::<_, IdentityRow>(
        "INSERT INTO git_identities (org_id, agent, gitlab_user_id) VALUES ($1, $2, $3) \
         ON CONFLICT (org_id, agent) DO UPDATE SET gitlab_user_id = EXCLUDED.gitlab_user_id \
         RETURNING org_id, agent, gitlab_user_id, created_at",
    )
    .bind(org)
    .bind(agent)
    .bind(gitlab_user_id)
    .fetch_one(conn)
    .await?)
}

/// Lists all identities in stable order for cross-org PAT cleanup by the broker.
pub async fn list(conn: &mut PgConnection) -> Result<Vec<IdentityRow>> {
    Ok(sqlx::query_as::<_, IdentityRow>(
        "SELECT org_id, agent, gitlab_user_id, created_at FROM git_identities ORDER BY org_id, agent",
    )
    .fetch_all(conn)
    .await?)
}

/// Lists only memberships recorded as Daimyo-managed for this identity.
pub async fn list_memberships(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
) -> Result<Vec<MembershipRow>> {
    Ok(sqlx::query_as::<_, MembershipRow>(
        "SELECT org_id, agent, kind, path, gitlab_id, access_level FROM git_memberships \
         WHERE org_id = $1 AND agent = $2 ORDER BY kind, path",
    )
    .bind(org)
    .bind(agent)
    .fetch_all(conn)
    .await?)
}

/// Records a successfully reconciled Daimyo-managed membership.
pub async fn upsert_membership(conn: &mut PgConnection, row: &MembershipRow) -> Result<()> {
    sqlx::query(
        "INSERT INTO git_memberships (org_id, agent, kind, path, gitlab_id, access_level) \
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (org_id, agent, kind, path) \
         DO UPDATE SET gitlab_id = EXCLUDED.gitlab_id, access_level = EXCLUDED.access_level",
    )
    .bind(&row.org_id)
    .bind(&row.agent)
    .bind(&row.kind)
    .bind(&row.path)
    .bind(row.gitlab_id)
    .bind(row.access_level)
    .execute(conn)
    .await?;
    Ok(())
}

/// Forgets a membership after GitLab removal succeeds; absent rows are a no-op.
pub async fn delete_membership(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    kind: &str,
    path: &str,
) -> Result<()> {
    sqlx::query(
        "DELETE FROM git_memberships WHERE org_id = $1 AND agent = $2 AND kind = $3 AND path = $4",
    )
    .bind(org)
    .bind(agent)
    .bind(kind)
    .bind(path)
    .execute(conn)
    .await?;
    Ok(())
}
