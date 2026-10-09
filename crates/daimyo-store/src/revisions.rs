//! Queries over the `revisions` table (§6.2, §6.3).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// An immutable compiled revision.
#[derive(Clone, Debug, PartialEq)]
pub struct RevisionRow {
    /// Revision id, `r-<n>`.
    pub id: String,
    /// Hash of the compiled content (§6.2).
    pub content_hash: String,
    /// The compiled revision.
    pub compiled: Value,
    /// Whether validation passed and tasks may pin this revision.
    pub ready: bool,
    /// Status conditions as a JSON array.
    pub conditions: Value,
    /// When the revision was compiled.
    pub created_at: DateTime<Utc>,
}

/// Inserts a revision row; an existing id is left untouched.
pub async fn insert(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    id: &str,
    content_hash: &str,
    compiled: &Value,
) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO revisions (org_id, agent, id, content_hash, compiled)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (org_id, agent, id) DO NOTHING
        "#,
        org_id,
        agent,
        id,
        content_hash,
        compiled
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one revision.
pub async fn get(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    id: &str,
) -> Result<Option<RevisionRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, content_hash, compiled, ready, conditions, created_at
        FROM revisions
        WHERE org_id = $1 AND agent = $2 AND id = $3
        "#,
        org_id,
        agent,
        id
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| RevisionRow {
        id: row.id,
        content_hash: row.content_hash,
        compiled: row.compiled,
        ready: row.ready,
        conditions: row.conditions,
        created_at: row.created_at,
    }))
}

/// Reads the newest ready revision of an agent.
pub async fn latest_ready(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
) -> Result<Option<RevisionRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, content_hash, compiled, ready, conditions, created_at
        FROM revisions
        WHERE org_id = $1 AND agent = $2 AND ready
        ORDER BY revision_number(id) DESC, id DESC
        LIMIT 1
        "#,
        org_id,
        agent
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| RevisionRow {
        id: row.id,
        content_hash: row.content_hash,
        compiled: row.compiled,
        ready: row.ready,
        conditions: row.conditions,
        created_at: row.created_at,
    }))
}

/// Lists every revision of an agent, newest revision number first.
pub async fn list(conn: &mut PgConnection, org_id: &str, agent: &str) -> Result<Vec<RevisionRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, content_hash, compiled, ready, conditions, created_at
        FROM revisions
        WHERE org_id = $1 AND agent = $2
        ORDER BY revision_number(id) DESC, id DESC
        "#,
        org_id,
        agent
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| RevisionRow {
            id: row.id,
            content_hash: row.content_hash,
            compiled: row.compiled,
            ready: row.ready,
            conditions: row.conditions,
            created_at: row.created_at,
        })
        .collect())
}

/// Marks a revision ready (or not) and records its conditions.
pub async fn set_ready(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    id: &str,
    ready: bool,
    conditions: &Value,
) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE revisions
        SET ready = $4, conditions = $5
        WHERE org_id = $1 AND agent = $2 AND id = $3
        "#,
        org_id,
        agent,
        id,
        ready,
        conditions
    )
    .execute(conn)
    .await?;
    Ok(())
}
