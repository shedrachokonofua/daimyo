//! Queries over the `revisions` table (§6.2, §6.3).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

/// An immutable compiled revision.
#[derive(Clone, Debug, PartialEq)]
pub struct RevisionRow {
    /// Revision id, `r-<n>`.
    pub id: String,
    /// Hash of the compiled content (§6.2).
    pub content_hash: String,
    /// The compiled revision.
    pub compiled: Value,
    /// Whether validation passed and tasks may pin this revision. Always
    /// `false` once the revision is retired.
    pub ready: bool,
    /// Status conditions as a JSON array.
    pub conditions: Value,
    /// When the revision was compiled.
    pub created_at: DateTime<Utc>,
    /// When the revision's agent was deleted (§6.5). A retired revision is
    /// kept for history but never resolves again, pinned or `latest`.
    pub retired_at: Option<DateTime<Utc>>,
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
    let compiled = jsonb::value(compiled)?;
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
        compiled.as_ref()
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
        SELECT id, content_hash, compiled, ready, conditions, created_at, retired_at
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
        retired_at: row.retired_at,
    }))
}

/// Id and gate status of the newest matching revision. Reconciliation also
/// rechecks unready revisions, but never revives a deleted agent's history.
pub async fn status_by_hash(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    hash: &str,
) -> Result<Option<(String, bool, Value)>> {
    Ok(sqlx::query_as(
        "SELECT id, ready, conditions FROM revisions
         WHERE org_id = $1 AND agent = $2 AND content_hash = $3 AND retired_at IS NULL
         ORDER BY revision_number(id) DESC, id DESC LIMIT 1",
    )
    .bind(org_id)
    .bind(agent)
    .bind(hash)
    .fetch_optional(conn)
    .await?)
}

/// Reads the newest ready revision of an agent; retired ones never count.
pub async fn latest_ready(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
) -> Result<Option<RevisionRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, content_hash, compiled, ready, conditions, created_at, retired_at
        FROM revisions
        WHERE org_id = $1 AND agent = $2 AND ready AND retired_at IS NULL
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
        retired_at: row.retired_at,
    }))
}

/// Lists every revision of an agent, retired ones included, newest revision
/// number first.
pub async fn list(conn: &mut PgConnection, org_id: &str, agent: &str) -> Result<Vec<RevisionRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, content_hash, compiled, ready, conditions, created_at, retired_at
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
            retired_at: row.retired_at,
        })
        .collect())
}

/// Marks a revision ready (or not) and records its conditions.
///
/// A retired revision is left alone: it never becomes ready again.
pub async fn set_ready(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    id: &str,
    ready: bool,
    conditions: &Value,
) -> Result<()> {
    let conditions = jsonb::value(conditions)?;
    sqlx::query!(
        r#"
        UPDATE revisions
        SET ready = $4, conditions = $5
        WHERE org_id = $1 AND agent = $2 AND id = $3 AND retired_at IS NULL
        "#,
        org_id,
        agent,
        id,
        ready,
        conditions.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Retires every live revision of `agent` because the agent was deleted
/// (§6.5): the rows stay for history, are no longer ready, and their `Ready`
/// condition is replaced by `ready_condition`. Returns how many were retired.
pub async fn retire_all(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    ready_condition: &Value,
) -> Result<u64> {
    let ready_condition = jsonb::value(ready_condition)?;
    let done = sqlx::query!(
        r#"
        UPDATE revisions
        SET retired_at = now(),
            ready = false,
            conditions = COALESCE(
                (SELECT jsonb_agg(condition)
                 FROM jsonb_array_elements(conditions) AS condition
                 WHERE condition->>'type' <> 'Ready'),
                '[]'::jsonb
            ) || jsonb_build_array($3::jsonb)
        WHERE org_id = $1 AND agent = $2 AND retired_at IS NULL
        "#,
        org_id,
        agent,
        ready_condition.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(done.rows_affected())
}
