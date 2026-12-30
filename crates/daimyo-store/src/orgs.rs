//! Queries over the `orgs` table (§6.3).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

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
///
/// A stored row with a newer generation is left alone, so a stale writer
/// cannot revert a newer spec. Returns whether the row was written.
pub async fn upsert(
    conn: &mut PgConnection,
    org_id: &str,
    spec: &Value,
    generation: i64,
) -> Result<bool> {
    let spec = jsonb::value(spec)?;
    let done = sqlx::query!(
        r#"
        INSERT INTO orgs (org_id, spec, generation, updated_at)
        VALUES ($1, $2, $3, now())
        ON CONFLICT (org_id) DO UPDATE
            SET spec = EXCLUDED.spec,
                generation = EXCLUDED.generation,
                updated_at = now()
            WHERE orgs.generation <= EXCLUDED.generation
        "#,
        org_id,
        spec.as_ref(),
        generation
    )
    .execute(conn)
    .await?;
    Ok(done.rows_affected() == 1)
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

/// The org's OpenBao KV prefix (§7.5, §9.1): `spec.secrets.openbaoPath` of
/// the mirrored org row, else `orgs/<org>` when the row or field is missing.
///
/// Every grant secret the org's agents read must lie under it.
pub async fn openbao_path(conn: &mut PgConnection, org_id: &str) -> Result<String> {
    let declared = get(conn, org_id).await?.and_then(|row| {
        row.spec
            .get("secrets")?
            .get("openbaoPath")?
            .as_str()
            .filter(|path| !path.trim_matches('/').is_empty())
            .map(str::to_owned)
    });
    Ok(declared.unwrap_or_else(|| format!("orgs/{org_id}")))
}

/// Lists every org, ordered by name.
///
/// Cross-org by nature, so callers pass an engine-pool connection.
pub async fn list(conn: &mut PgConnection) -> Result<Vec<OrgRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT org_id, spec, generation, updated_at
        FROM orgs
        ORDER BY org_id
        "#
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| OrgRow {
            org_id: row.org_id,
            spec: row.spec,
            generation: row.generation,
            updated_at: row.updated_at,
        })
        .collect())
}
