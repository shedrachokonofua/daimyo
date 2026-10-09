//! Queries over the `grants_issued` table (§9.3).

use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;

use daimyo_types::ids::RunId;

use crate::error::Result;

/// A credential minted for a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantRow {
    /// Grant id, unique per issued credential.
    pub id: String,
    /// Run the grant belongs to.
    pub run_id: String,
    /// Grant name from the agent spec.
    pub name: String,
    /// Grant kind, e.g. `model` or `daimyo_api`.
    pub kind: String,
    /// External reference, e.g. the LiteLLM key id.
    pub external_ref: Option<String>,
    /// When the credential stops working.
    pub expires_at: DateTime<Utc>,
    /// When the credential was revoked, if it was.
    pub revoked_at: Option<DateTime<Utc>>,
}

/// Records an issued grant.
pub async fn insert(conn: &mut PgConnection, org_id: &str, grant: &GrantRow) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO grants_issued (id, org_id, run_id, name, kind, external_ref, expires_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (id) DO NOTHING
        "#,
        grant.id,
        org_id,
        grant.run_id,
        grant.name,
        grant.kind,
        grant.external_ref,
        grant.expires_at
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Marks a grant revoked; revoking twice is a no-op.
pub async fn mark_revoked(conn: &mut PgConnection, id: &str) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE grants_issued
        SET revoked_at = now()
        WHERE id = $1 AND revoked_at IS NULL
        "#,
        id
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Lists the grants of a run that have not been revoked yet.
pub async fn list_unrevoked_for_run(conn: &mut PgConnection, run: &RunId) -> Result<Vec<GrantRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, run_id, name, kind, external_ref, expires_at, revoked_at
        FROM grants_issued
        WHERE run_id = $1 AND revoked_at IS NULL
        ORDER BY id
        "#,
        run.as_str()
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| GrantRow {
            id: row.id,
            run_id: row.run_id,
            name: row.name,
            kind: row.kind,
            external_ref: row.external_ref,
            expires_at: row.expires_at,
            revoked_at: row.revoked_at,
        })
        .collect())
}
