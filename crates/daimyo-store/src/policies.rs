//! Queries over the `policies` table: Cedar text mirrored from `Policy` CRs.
//!
//! The controller mirrors every `Policy` CR's text; the engine's
//! `AuthzSource` loads the org's rows to build its [`Authorizer`]. Rows
//! carry the optional project scope from `Policy.spec.project`.

use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// A mirrored `Policy` row.
#[derive(Clone, Debug, PartialEq)]
pub struct PolicyRow {
    /// Policy name (the CR name), stable across generations.
    pub name: String,
    /// Project the policy applies to; `None` means the whole org.
    pub project: Option<String>,
    /// Cedar policy text.
    pub text: String,
    /// Generation of the spec this row reflects.
    pub generation: i64,
    /// When the row was last written.
    pub updated_at: DateTime<Utc>,
}

/// Inserts or updates the mirrored policy row.
///
/// `created_at` is the CR's creation time, which orders the org's policies
/// (see [`list_by_org`]). A stored row with a newer generation is left alone,
/// so a stale writer cannot revert a newer text. Returns whether the row was
/// written.
pub async fn upsert(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
    project: Option<&str>,
    text: &str,
    created_at: DateTime<Utc>,
    generation: i64,
) -> Result<bool> {
    let text = crate::jsonb::text(text);
    let done = sqlx::query!(
        r#"
        INSERT INTO policies (org_id, name, project, text, created_at, generation, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, now())
        ON CONFLICT (org_id, name) DO UPDATE
            SET project = EXCLUDED.project,
                text = EXCLUDED.text,
                created_at = EXCLUDED.created_at,
                generation = EXCLUDED.generation,
                updated_at = now()
            WHERE policies.generation <= EXCLUDED.generation
        "#,
        org_id,
        name,
        project,
        text.as_ref(),
        created_at,
        generation
    )
    .execute(conn)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Reads one policy row.
pub async fn get(conn: &mut PgConnection, org_id: &str, name: &str) -> Result<Option<PolicyRow>> {
    let row = sqlx::query!(
        r#"
        SELECT name, project, text, generation, updated_at
        FROM policies
        WHERE org_id = $1 AND name = $2
        "#,
        org_id,
        name
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| PolicyRow {
        name: row.name,
        project: row.project,
        text: row.text,
        generation: row.generation,
        updated_at: row.updated_at,
    }))
}

/// Lists every policy of an org in load order: by creation time, then name.
///
/// The engine builds one [`Authorizer`] per org from these rows, in this
/// order, so a later CR loses a colliding policy id to an earlier one.
pub async fn list_by_org(conn: &mut PgConnection, org_id: &str) -> Result<Vec<PolicyRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT name, project, text, generation, updated_at
        FROM policies
        WHERE org_id = $1
        ORDER BY created_at, name
        "#,
        org_id
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| PolicyRow {
            name: row.name,
            project: row.project,
            text: row.text,
            generation: row.generation,
            updated_at: row.updated_at,
        })
        .collect())
}
