//! Queries over the `orgs` table (§6.3).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// A mirrored `Org` row.
#[derive(Clone, Debug, PartialEq)]
pub struct OrgRow {
    /// The org's name.
    pub org_id: String,
    /// The `Org` spec as applied.
    pub spec: Value,
    /// Generation of the spec this row reflects.
    pub generation: i64,
    /// When the row was last written.
    pub updated_at: DateTime<Utc>,
}

/// Inserts or updates the mirrored org row.
pub async fn upsert(
    conn: &mut PgConnection,
    org_id: &str,
    spec: &Value,
    generation: i64,
) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO orgs (org_id, spec, generation, updated_at)
        VALUES ($1, $2, $3, now())
        ON CONFLICT (org_id) DO UPDATE
            SET spec = EXCLUDED.spec,
                generation = EXCLUDED.generation,
                updated_at = now()
        "#,
        org_id,
        spec,
        generation
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one org row.
pub async fn get(conn: &mut PgConnection, org_id: &str) -> Result<Option<OrgRow>> {
    let row = sqlx::query!(
        r#"
        SELECT org_id, spec, generation, updated_at
        FROM orgs
        WHERE org_id = $1
        "#,
        org_id
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| OrgRow {
        org_id: row.org_id,
        spec: row.spec,
        generation: row.generation,
        updated_at: row.updated_at,
    }))
}
