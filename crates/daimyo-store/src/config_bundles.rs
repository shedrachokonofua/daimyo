//! Queries over the `config_bundles` table (§6.3, P2).

use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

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
    let contents = jsonb::value(contents)?;
    sqlx::query!(
        r#"
        INSERT INTO config_bundles (org_id, name, version, contents)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (org_id, name, version) DO NOTHING
        "#,
        org_id,
        name,
        version,
        contents.as_ref()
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

/// Lists every mirrored version of one config bundle, ascending by version.
pub async fn list_versions(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
) -> Result<Vec<ConfigBundleRow>> {
    let rows = sqlx::query_as::<_, (String, i32, Value)>(
        "SELECT name, version, contents \
         FROM config_bundles \
         WHERE org_id = $1 AND name = $2 \
         ORDER BY version ASC",
    )
    .bind(org_id)
    .bind(name)
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(name, version, contents)| ConfigBundleRow {
            name,
            version,
            contents,
        })
        .collect())
}
