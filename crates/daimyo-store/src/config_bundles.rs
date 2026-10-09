//! Queries over the `config_bundles` table (§6.3, P2).

use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// One immutable version of a config bundle.
#[derive(Clone, Debug, PartialEq)]
pub struct ConfigBundleRow {
    /// Bundle name.
    pub name: String,
    /// Version number.
    pub version: i32,
    /// Bundle contents.
    pub contents: Value,
}

/// Inserts one bundle version; existing versions are left untouched (P2).
pub async fn upsert_version(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
    version: i32,
    contents: &Value,
) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO config_bundles (org_id, name, version, contents)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (org_id, name, version) DO NOTHING
        "#,
        org_id,
        name,
        version,
        contents
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one bundle version.
pub async fn get(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
    version: i32,
) -> Result<Option<ConfigBundleRow>> {
    let row = sqlx::query!(
        r#"
        SELECT name, version, contents
        FROM config_bundles
        WHERE org_id = $1 AND name = $2 AND version = $3
        "#,
        org_id,
        name,
        version
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| ConfigBundleRow {
        name: row.name,
        version: row.version,
        contents: row.contents,
    }))
}
