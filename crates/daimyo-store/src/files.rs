//! Queries over the `files` table (§11c.2).
//!
//! One row records an object a caller registered through the files API: who
//! owns it, which project it belongs to, and when it expires. The bytes live
//! in the org bucket under `key`.

use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// One registered org file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileRow {
    /// Object key inside the org bucket.
    pub key: String,
    /// The principal `sub` that created the file.
    pub owner: String,
    /// The project the file was filed under, when the caller named one.
    pub project: Option<String>,
    /// The declared content type, when the caller named one.
    pub content_type: Option<String>,
    /// The object size in bytes, once the upload completed.
    pub size_bytes: Option<i64>,
    /// When the sweeper deletes the file, when it expires.
    pub expires_at: Option<DateTime<Utc>>,
    /// When the row was created.
    pub created_at: DateTime<Utc>,
}

/// A file to register before its bytes are uploaded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewFile {
    /// Object key inside the org bucket.
    pub key: String,
    /// The principal `sub` that creates the file.
    pub owner: String,
    /// The project the file is filed under.
    pub project: Option<String>,
    /// The declared content type.
    pub content_type: Option<String>,
    /// When the sweeper deletes the file.
    pub expires_at: Option<DateTime<Utc>>,
}

/// Registers a file, or refreshes a file the same owner re-uploads.
///
/// A key another principal already owns is left untouched and reported as
/// `false`, so the caller can answer `conflict` instead of taking it over.
pub async fn insert(conn: &mut PgConnection, org_id: &str, file: &NewFile) -> Result<bool> {
    let content_type = crate::jsonb::text_opt(file.content_type.as_deref());
    let inserted = sqlx::query_scalar!(
        r#"
        INSERT INTO files (org_id, key, owner, project, content_type, expires_at)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (org_id, key) DO UPDATE
        SET project = EXCLUDED.project,
            content_type = EXCLUDED.content_type,
            expires_at = EXCLUDED.expires_at,
            size_bytes = NULL
        WHERE files.owner = EXCLUDED.owner
        RETURNING key
        "#,
        org_id,
        file.key,
        file.owner,
        file.project,
        content_type.as_deref(),
        file.expires_at,
    )
    .fetch_optional(conn)
    .await?;
    Ok(inserted.is_some())
}

/// Reads one file.
pub async fn get(conn: &mut PgConnection, org_id: &str, key: &str) -> Result<Option<FileRow>> {
    let row = sqlx::query!(
        r#"
        SELECT key, owner, project, content_type, size_bytes, expires_at, created_at
        FROM files
        WHERE org_id = $1 AND key = $2
        "#,
        org_id,
        key,
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| FileRow {
        key: row.key,
        owner: row.owner,
        project: row.project,
        content_type: row.content_type,
        size_bytes: row.size_bytes,
        expires_at: row.expires_at,
        created_at: row.created_at,
    }))
}

/// Lists files whose key starts with `prefix`, after `cursor`, at most `limit`.
pub async fn list_prefix(
    conn: &mut PgConnection,
    org_id: &str,
    prefix: &str,
    cursor: Option<&str>,
    limit: i64,
) -> Result<Vec<FileRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT key, owner, project, content_type, size_bytes, expires_at, created_at
        FROM files
        WHERE org_id = $1
          AND key LIKE $2
          AND ($3::text IS NULL OR key > $3)
        ORDER BY key
        LIMIT $4
        "#,
        org_id,
        format!("{prefix}%"),
        cursor,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| FileRow {
            key: row.key,
            owner: row.owner,
            project: row.project,
            content_type: row.content_type,
            size_bytes: row.size_bytes,
            expires_at: row.expires_at,
            created_at: row.created_at,
        })
        .collect())
}

/// Records the uploaded size. Returns whether a row was updated.
pub async fn set_size(
    conn: &mut PgConnection,
    org_id: &str,
    key: &str,
    size_bytes: i64,
) -> Result<bool> {
    let updated = sqlx::query!(
        r#"
        UPDATE files
        SET size_bytes = $3
        WHERE org_id = $1 AND key = $2
        "#,
        org_id,
        key,
        size_bytes,
    )
    .execute(conn)
    .await?;
    Ok(updated.rows_affected() > 0)
}

/// Deletes one file row. Returns whether a row was removed.
pub async fn delete(conn: &mut PgConnection, org_id: &str, key: &str) -> Result<bool> {
    let removed = sqlx::query!(
        r#"
        DELETE FROM files
        WHERE org_id = $1 AND key = $2
        "#,
        org_id,
        key,
    )
    .execute(conn)
    .await?;
    Ok(removed.rows_affected() > 0)
}

/// The org's stored bytes and file count, for the §17 quotas.
pub async fn usage(conn: &mut PgConnection, org_id: &str) -> Result<(i64, i64)> {
    let row = sqlx::query!(
        r#"
        SELECT COALESCE(SUM(size_bytes), 0)::bigint AS "bytes!", COUNT(*) AS "count!"
        FROM files
        WHERE org_id = $1
        "#,
        org_id,
    )
    .fetch_one(conn)
    .await?;
    Ok((row.bytes, row.count))
}

/// Files whose expiry has passed, oldest first, at most `limit` (§11c.2).
pub async fn list_expired(conn: &mut PgConnection, limit: i64) -> Result<Vec<(String, String)>> {
    let rows = sqlx::query!(
        r#"
        SELECT org_id, key
        FROM files
        WHERE expires_at IS NOT NULL AND expires_at <= now()
        ORDER BY expires_at
        LIMIT $1
        "#,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(|row| (row.org_id, row.key)).collect())
}
