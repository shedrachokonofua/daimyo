//! Queries over the `projects` table (§6.3).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

/// A mirrored `Project` row.
#[derive(Clone, Debug, PartialEq)]
pub struct ProjectRow {
    /// The project's name.
    pub name: String,
    /// The `Project` spec as applied.
    pub spec: Value,
    /// Generation of the spec this row reflects.
    pub generation: i64,
    /// When the row was last written.
    pub updated_at: DateTime<Utc>,
}

/// Inserts or updates the mirrored project row.
///
/// A stored row with a newer generation is left alone, so a stale writer
/// cannot revert a newer spec. Returns whether the row was written.
pub async fn upsert(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
    spec: &Value,
    generation: i64,
) -> Result<bool> {
    let spec = jsonb::value(spec)?;
    let done = sqlx::query!(
        r#"
        INSERT INTO projects (org_id, name, spec, generation, updated_at)
        VALUES ($1, $2, $3, $4, now())
        ON CONFLICT (org_id, name) DO UPDATE
            SET spec = EXCLUDED.spec,
                generation = EXCLUDED.generation,
                updated_at = now()
            WHERE projects.generation <= EXCLUDED.generation
        "#,
        org_id,
        name,
        spec.as_ref(),
        generation
    )
    .execute(conn)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Reads one project row.
pub async fn get(conn: &mut PgConnection, org_id: &str, name: &str) -> Result<Option<ProjectRow>> {
    let row = sqlx::query!(
        r#"
        SELECT name, spec, generation, updated_at
        FROM projects
        WHERE org_id = $1 AND name = $2
        "#,
        org_id,
        name
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| ProjectRow {
        name: row.name,
        spec: row.spec,
        generation: row.generation,
        updated_at: row.updated_at,
    }))
}
