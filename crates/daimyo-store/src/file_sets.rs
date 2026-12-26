//! Persistence for verified upload handles, immutable file sets, consumer pins,
//! and pinned task input selections (§8.6, §13, decision 150).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::Row;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

/// One verified upload handle row (`upload_handles`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadHandleRow {
    /// Unique opaque handle (`fh_<ulid>`).
    pub handle: String,
    /// Owning organization.
    pub org_id: String,
    /// `'task_artifact'` or `'org_file'`.
    pub source_kind: String,
    /// Actual uploader principal `sub`.
    pub producer: String,
    /// Producing task id (for `task_artifact` handles).
    pub task_id: Option<String>,
    /// Dispatch assignment UUID bound to the producing task (when present).
    pub assignment_id: Option<String>,
    /// Logical source object key in the org bucket.
    pub source_key: String,
    /// Artifact name (for `task_artifact` handles).
    pub artifact_name: Option<String>,
    /// Project name (when applicable).
    pub project: Option<String>,
    /// Content type (when declared).
    pub content_type: Option<String>,
    /// Immutable version object key in the org bucket.
    pub version_key: String,
    /// Exact verified stored byte length.
    pub size_bytes: i64,
    /// Verified lowercase hex SHA-256 of the stored bytes.
    pub sha256: String,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
}

/// Parameters to insert a verified upload handle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewUploadHandle<'a> {
    /// Unique opaque handle (`fh_<ulid>`).
    pub handle: &'a str,
    /// Owning organization.
    pub org_id: &'a str,
    /// `'task_artifact'` or `'org_file'`.
    pub source_kind: &'a str,
    /// Actual uploader principal `sub`.
    pub producer: &'a str,
    /// Producing task id (for `task_artifact`).
    pub task_id: Option<&'a str>,
    /// Bound assignment UUID (when present).
    pub assignment_id: Option<&'a str>,
    /// Logical source object key.
    pub source_key: &'a str,
    /// Artifact name (for `task_artifact`).
    pub artifact_name: Option<&'a str>,
    /// Project name (when applicable).
    pub project: Option<&'a str>,
    /// Content type (when declared).
    pub content_type: Option<&'a str>,
    /// Immutable version object key in the org bucket.
    pub version_key: &'a str,
    /// Exact verified stored byte length.
    pub size_bytes: i64,
    /// Verified lowercase hex SHA-256.
    pub sha256: &'a str,
}

/// Inserts a new verified upload handle row.
pub async fn insert_upload_handle(
    conn: &mut PgConnection,
    row: &NewUploadHandle<'_>,
) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO upload_handles (
            handle, org_id, source_kind, producer, task_id, assignment_id,
            source_key, artifact_name, project, content_type, version_key,
            size_bytes, sha256
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
        "#,
    )
    .bind(row.handle)
    .bind(row.org_id)
    .bind(row.source_kind)
    .bind(row.producer)
    .bind(row.task_id)
    .bind(row.assignment_id)
    .bind(jsonb::text(row.source_key).as_ref())
    .bind(jsonb::text_opt(row.artifact_name).as_deref())
    .bind(row.project)
    .bind(jsonb::text_opt(row.content_type).as_deref())
    .bind(row.version_key)
    .bind(row.size_bytes)
    .bind(row.sha256)
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one verified upload handle by id within `org_id`.
pub async fn get_upload_handle(
    conn: &mut PgConnection,
    org_id: &str,
    handle: &str,
) -> Result<Option<UploadHandleRow>> {
    let row = sqlx::query(
        r#"
        SELECT handle, org_id, source_kind, producer, task_id, assignment_id,
               source_key, artifact_name, project, content_type, version_key,
               size_bytes, sha256, created_at
        FROM upload_handles
        WHERE org_id = $1 AND handle = $2
        "#,
    )
    .bind(org_id)
    .bind(handle)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|r| UploadHandleRow {
        handle: r.get("handle"),
        org_id: r.get("org_id"),
        source_kind: r.get("source_kind"),
        producer: r.get("producer"),
        task_id: r.get("task_id"),
        assignment_id: r.get("assignment_id"),
        source_key: r.get("source_key"),
        artifact_name: r.get("artifact_name"),
        project: r.get("project"),
        content_type: r.get("content_type"),
        version_key: r.get("version_key"),
        size_bytes: r.get("size_bytes"),
        sha256: r.get("sha256"),
        created_at: r.get("created_at"),
    }))
}

/// One committed file set row (`file_sets`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileSetRow {
    /// Immutable file set id (`fs_<ulid>`).
    pub id: String,
    /// Owning organization.
    pub org_id: String,
    /// Retention owner principal `sub`.
    pub owner: String,
    /// SHA-256 hex digest of the creation `Idempotency-Key`.
    pub key_digest: String,
    /// Canonical SHA-256 hex digest of the creation request body.
    pub request_hash: String,
    /// Optional dispatch assignment UUID.
    pub assignment_id: Option<String>,
    /// `'task'` or `'import'`.
    pub source_kind: String,
    /// Producing task id (for `'task'` seals).
    pub source_task_id: Option<String>,
    /// Verified producer principal `sub`.
    pub producer: String,
    /// Caller's `sealDigest` (when supplied).
    pub seal_digest: Option<String>,
    /// §4.2 canonical SHA-256 digest of the entire sorted verified index.
    pub index_digest: String,
    /// Number of entries in the set.
    pub file_count: i32,
    /// Sum of verified byte sizes in the set.
    pub total_bytes: i64,
    /// `'active'` or `'released'`.
    pub state: String,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Release timestamp (when `'released'`).
    pub released_at: Option<DateTime<Utc>>,
}

/// Parameters to insert a committed file set row.
#[derive(Clone, Debug)]
pub struct NewFileSet<'a> {
    /// File set id (`fs_<ulid>`).
    pub id: &'a str,
    /// Owning organization.
    pub org_id: &'a str,
    /// Retention owner principal `sub`.
    pub owner: &'a str,
    /// SHA-256 hex digest of `Idempotency-Key`.
    pub key_digest: &'a str,
    /// Canonical SHA-256 hex digest of the complete request body.
    pub request_hash: &'a str,
    /// Optional dispatch assignment UUID.
    pub assignment_id: Option<&'a str>,
    /// `'task'` or `'import'`.
    pub source_kind: &'a str,
    /// Producing task id (when `'task'`).
    pub source_task_id: Option<&'a str>,
    /// Verified producer principal `sub`.
    pub producer: &'a str,
    /// Caller's `sealDigest`.
    pub seal_digest: Option<&'a str>,
    /// §4.2 canonical SHA-256 index digest.
    pub index_digest: &'a str,
    /// Number of entries.
    pub file_count: i32,
    /// Sum of verified bytes.
    pub total_bytes: i64,
}

/// One entry row in `file_set_entries`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileSetEntryRow {
    /// Owning organization.
    pub org_id: String,
    /// Owning file set id.
    pub file_set_id: String,
    /// Normalized relative path inside the set.
    pub path: String,
    /// Media type.
    pub media: String,
    /// Verified byte size.
    pub size_bytes: i64,
    /// Verified lowercase hex SHA-256.
    pub sha256: String,
    /// Source upload handle.
    pub source_handle: String,
    /// Retained owned object key in the org bucket.
    pub storage_key: String,
}

fn map_file_set_row(r: sqlx::postgres::PgRow) -> FileSetRow {
    FileSetRow {
        id: r.get("id"),
        org_id: r.get("org_id"),
        owner: r.get("owner"),
        key_digest: r.get("key_digest"),
        request_hash: r.get("request_hash"),
        assignment_id: r.get("assignment_id"),
        source_kind: r.get("source_kind"),
        source_task_id: r.get("source_task_id"),
        producer: r.get("producer"),
        seal_digest: r.get("seal_digest"),
        index_digest: r.get("index_digest"),
        file_count: r.get("file_count"),
        total_bytes: r.get("total_bytes"),
        state: r.get("state"),
        created_at: r.get("created_at"),
        released_at: r.get("released_at"),
    }
}

fn map_entry_row(r: sqlx::postgres::PgRow) -> FileSetEntryRow {
    FileSetEntryRow {
        org_id: r.get("org_id"),
        file_set_id: r.get("file_set_id"),
        path: r.get("path"),
        media: r.get("media"),
        size_bytes: r.get("size_bytes"),
        sha256: r.get("sha256"),
        source_handle: r.get("source_handle"),
        storage_key: r.get("storage_key"),
    }
}

/// Looks up a file set by `(org_id, owner, key_digest)` for idempotent replay.
pub async fn get_by_key_digest(
    conn: &mut PgConnection,
    org_id: &str,
    owner: &str,
    key_digest: &str,
) -> Result<Option<FileSetRow>> {
    let row = sqlx::query(
        r#"
        SELECT id, org_id, owner, key_digest, request_hash, assignment_id,
               source_kind, source_task_id, producer, seal_digest, index_digest,
               file_count, total_bytes, state, created_at, released_at
        FROM file_sets
        WHERE org_id = $1 AND owner = $2 AND key_digest = $3
        "#,
    )
    .bind(org_id)
    .bind(owner)
    .bind(key_digest)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(map_file_set_row))
}

/// Inserts a new file set row, returning `Ok(true)` if inserted or `Ok(false)`
/// if `(org_id, owner, key_digest)` already exists.
pub async fn insert_file_set(conn: &mut PgConnection, set: &NewFileSet<'_>) -> Result<bool> {
    let inserted: Option<String> = sqlx::query_scalar(
        r#"
        INSERT INTO file_sets (
            id, org_id, owner, key_digest, request_hash, assignment_id,
            source_kind, source_task_id, producer, seal_digest, index_digest,
            file_count, total_bytes, state
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, 'active')
        ON CONFLICT (org_id, owner, key_digest) DO NOTHING
        RETURNING id
        "#,
    )
    .bind(set.id)
    .bind(set.org_id)
    .bind(set.owner)
    .bind(set.key_digest)
    .bind(set.request_hash)
    .bind(set.assignment_id)
    .bind(set.source_kind)
    .bind(set.source_task_id)
    .bind(set.producer)
    .bind(set.seal_digest)
    .bind(set.index_digest)
    .bind(set.file_count)
    .bind(set.total_bytes)
    .fetch_optional(conn)
    .await?;
    Ok(inserted.is_some())
}

/// Inserts all verified entries for a newly created file set.
pub async fn insert_entries(conn: &mut PgConnection, entries: &[FileSetEntryRow]) -> Result<()> {
    for entry in entries {
        sqlx::query(
            r#"
            INSERT INTO file_set_entries (
                org_id, file_set_id, path, media, size_bytes, sha256,
                source_handle, storage_key
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            "#,
        )
        .bind(&entry.org_id)
        .bind(&entry.file_set_id)
        .bind(&entry.path)
        .bind(&entry.media)
        .bind(entry.size_bytes)
        .bind(&entry.sha256)
        .bind(&entry.source_handle)
        .bind(&entry.storage_key)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Reads one file set by `(org_id, id)`.
pub async fn get_file_set(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
) -> Result<Option<FileSetRow>> {
    let row = sqlx::query(
        r#"
        SELECT id, org_id, owner, key_digest, request_hash, assignment_id,
               source_kind, source_task_id, producer, seal_digest, index_digest,
               file_count, total_bytes, state, created_at, released_at
        FROM file_sets
        WHERE org_id = $1 AND id = $2
        "#,
    )
    .bind(org_id)
    .bind(id)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(map_file_set_row))
}

/// Reads one file set with `FOR SHARE` so a concurrent release waits until
/// admission commits its consumer pin.
pub async fn get_file_set_for_share(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
) -> Result<Option<FileSetRow>> {
    let row = sqlx::query(
        r#"
        SELECT id, org_id, owner, key_digest, request_hash, assignment_id,
               source_kind, source_task_id, producer, seal_digest, index_digest,
               file_count, total_bytes, state, created_at, released_at
        FROM file_sets
        WHERE org_id = $1 AND id = $2
        FOR SHARE
        "#,
    )
    .bind(org_id)
    .bind(id)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(map_file_set_row))
}

/// Reads one file set with `FOR UPDATE` for idempotent owner release.
pub async fn get_file_set_for_update(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
) -> Result<Option<FileSetRow>> {
    let row = sqlx::query(
        r#"
        SELECT id, org_id, owner, key_digest, request_hash, assignment_id,
               source_kind, source_task_id, producer, seal_digest, index_digest,
               file_count, total_bytes, state, created_at, released_at
        FROM file_sets
        WHERE org_id = $1 AND id = $2
        FOR UPDATE
        "#,
    )
    .bind(org_id)
    .bind(id)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(map_file_set_row))
}

/// Marks a file set as `released` (preserving the row as tombstone). Returns
/// whether the row transitioned from `active` to `released`.
pub async fn mark_released(conn: &mut PgConnection, org_id: &str, id: &str) -> Result<bool> {
    let res = sqlx::query(
        r#"
        UPDATE file_sets
        SET state = 'released', released_at = now()
        WHERE org_id = $1 AND id = $2 AND state = 'active'
        "#,
    )
    .bind(org_id)
    .bind(id)
    .execute(conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Lists one page of the owner's file sets in `org_id`, optionally filtered by
/// `assignment_id`, ordered by `id ASC`. Fetches `limit + 1` rows so the caller
/// can detect whether another page follows.
pub async fn list_for_owner(
    conn: &mut PgConnection,
    org_id: &str,
    owner: &str,
    assignment_id: Option<&str>,
    after: Option<&str>,
    limit: i64,
) -> Result<Vec<FileSetRow>> {
    let rows = sqlx::query(
        r#"
        SELECT id, org_id, owner, key_digest, request_hash, assignment_id,
               source_kind, source_task_id, producer, seal_digest, index_digest,
               file_count, total_bytes, state, created_at, released_at
        FROM file_sets
        WHERE org_id = $1
          AND owner = $2
          AND ($3::text IS NULL OR assignment_id = $3)
          AND ($4::text IS NULL OR id > $4)
        ORDER BY id ASC
        LIMIT $5
        "#,
    )
    .bind(org_id)
    .bind(owner)
    .bind(assignment_id)
    .bind(after)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(map_file_set_row).collect())
}

/// Pages entries of `file_set_id` ordered by `path ASC` (UTF-8 byte order via `COLLATE "C"`).
pub async fn list_entries_page(
    conn: &mut PgConnection,
    org_id: &str,
    file_set_id: &str,
    after: Option<&str>,
    limit: i64,
) -> Result<Vec<FileSetEntryRow>> {
    let rows = sqlx::query(
        r#"
        SELECT org_id, file_set_id, path, media, size_bytes, sha256,
               source_handle, storage_key
        FROM file_set_entries
        WHERE org_id = $1
          AND file_set_id = $2
          AND ($3::text IS NULL OR path COLLATE "C" > $3 COLLATE "C")
        ORDER BY path COLLATE "C" ASC
        LIMIT $4
        "#,
    )
    .bind(org_id)
    .bind(file_set_id)
    .bind(after)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(map_entry_row).collect())
}

/// Reads all entries of `file_set_id`, ordered by `path COLLATE "C" ASC`.
pub async fn list_all_entries(
    conn: &mut PgConnection,
    org_id: &str,
    file_set_id: &str,
) -> Result<Vec<FileSetEntryRow>> {
    let rows = sqlx::query(
        r#"
        SELECT org_id, file_set_id, path, media, size_bytes, sha256,
               source_handle, storage_key
        FROM file_set_entries
        WHERE org_id = $1 AND file_set_id = $2
        ORDER BY path COLLATE "C" ASC
        "#,
    )
    .bind(org_id)
    .bind(file_set_id)
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(map_entry_row).collect())
}

/// Reads one entry of `file_set_id` by exact `path`.
pub async fn get_entry(
    conn: &mut PgConnection,
    org_id: &str,
    file_set_id: &str,
    path: &str,
) -> Result<Option<FileSetEntryRow>> {
    let row = sqlx::query(
        r#"
        SELECT org_id, file_set_id, path, media, size_bytes, sha256,
               source_handle, storage_key
        FROM file_set_entries
        WHERE org_id = $1 AND file_set_id = $2 AND path = $3
        "#,
    )
    .bind(org_id)
    .bind(file_set_id)
    .bind(path)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(map_entry_row))
}

/// Pins `file_set_id` for an admitted consumer `task_id` so a subsequent owner
/// release keeps the set pinned through the consumer's termination.
pub async fn pin_consumer(
    conn: &mut PgConnection,
    org_id: &str,
    file_set_id: &str,
    task_id: &str,
) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO file_set_pins (org_id, file_set_id, task_id)
        VALUES ($1, $2, $3)
        ON CONFLICT (file_set_id, task_id) DO NOTHING
        "#,
    )
    .bind(org_id)
    .bind(file_set_id)
    .bind(task_id)
    .execute(conn)
    .await?;
    Ok(())
}

/// Returns whether `task_id` holds an admission pin on `file_set_id`.
pub async fn is_pinned_for_task(
    conn: &mut PgConnection,
    org_id: &str,
    file_set_id: &str,
    task_id: &str,
) -> Result<bool> {
    let found: Option<i32> = sqlx::query_scalar(
        r#"
        SELECT 1
        FROM file_set_pins
        WHERE org_id = $1 AND file_set_id = $2 AND task_id = $3
        "#,
    )
    .bind(org_id)
    .bind(file_set_id)
    .bind(task_id)
    .fetch_optional(conn)
    .await?;
    Ok(found.is_some())
}

/// Stored pinned input selection and assignment digest for one admitted task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskPinnedInputsRow {
    /// Admitted task id.
    pub task_id: String,
    /// Owning organization.
    pub org_id: String,
    /// Canonical §4.2 SHA-256 digest covering the assignment and pinned selection.
    pub assignment_digest: String,
    /// Exact resolved pinned selection JSON.
    pub pinned_selection: Value,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
}

/// Records the pinned input selection and assignment digest for an admitted task.
pub async fn upsert_task_pinned_inputs(
    conn: &mut PgConnection,
    task_id: &str,
    org_id: &str,
    assignment_digest: &str,
    pinned_selection: &Value,
) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO task_pinned_inputs (task_id, org_id, assignment_digest, pinned_selection)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (task_id) DO UPDATE
        SET assignment_digest = EXCLUDED.assignment_digest,
            pinned_selection = EXCLUDED.pinned_selection
        "#,
    )
    .bind(task_id)
    .bind(org_id)
    .bind(assignment_digest)
    .bind(jsonb::value(pinned_selection)?.as_ref())
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads the pinned input selection for `task_id`, if any was recorded at admission.
pub async fn get_task_pinned_inputs(
    conn: &mut PgConnection,
    org_id: &str,
    task_id: &str,
) -> Result<Option<TaskPinnedInputsRow>> {
    let row = sqlx::query(
        r#"
        SELECT task_id, org_id, assignment_digest, pinned_selection, created_at
        FROM task_pinned_inputs
        WHERE org_id = $1 AND task_id = $2
        "#,
    )
    .bind(org_id)
    .bind(task_id)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|r| TaskPinnedInputsRow {
        task_id: r.get("task_id"),
        org_id: r.get("org_id"),
        assignment_digest: r.get("assignment_digest"),
        pinned_selection: r.get("pinned_selection"),
        created_at: r.get("created_at"),
    }))
}
