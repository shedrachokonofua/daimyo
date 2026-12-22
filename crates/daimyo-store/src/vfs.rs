//! Session workspace mount tables and their versions (roadmap #42).
//!
//! Every change to one session's table is serialized by a transaction-scoped
//! advisory lock, and decided by `daimyo_kernel::vfs`: admission
//! ([`insert_mount`]), the single live copy ([`claim_live`]) and the fenced
//! publish ([`commit_version`], INV-VFS-3). A live copy's epoch is a fresh
//! value of `lease_fencing_tokens`, so it outranks every earlier claim and
//! every lease token before it (INV-LEASE-5 ordering, INV-REWIND-4).

use chrono::{DateTime, Utc};
use daimyo_kernel::vfs::{self as rules, Access, ClaimRefusal, Live, MountRefusal, WriteRefusal};
use sqlx::Row;
use sqlx::postgres::{PgConnection, PgRow};

use crate::error::{Result, StoreError};

/// One mount of a session's table.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MountRow {
    /// Org.
    pub org_id: String,
    /// The owning session.
    pub session_id: String,
    /// Absolute mount path.
    pub path: String,
    /// Workspace, `repo`, `fileset`, `artifact`, `scratch` or `cache`.
    pub source_kind: String,
    /// The repo, file set, artifact or cache name; `None` for scratch.
    pub source_name: Option<String>,
    /// The current version id.
    pub version: Option<String>,
    /// `ro` or `rw`.
    pub mode: String,
    /// `workspace` or `none`.
    pub exclusions: String,
    /// The live copy's location.
    pub live_at: Option<String>,
    /// The live copy's fencing epoch.
    pub live_epoch: Option<i64>,
}

/// One recorded version.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionRow {
    /// Org.
    pub org_id: String,
    /// The version id (SHA-256 of its record).
    pub id: String,
    /// The version it was snapshotted on.
    pub parent: Option<String>,
    /// The backend holding it (`journal`).
    pub backend: String,
    /// Files in it.
    pub file_count: i64,
    /// Bytes of its files.
    pub total_bytes: i64,
    /// The session that made it.
    pub created_by: String,
    /// When it was recorded.
    pub created_at: DateTime<Utc>,
}

/// The outcome of a decided change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decided<R> {
    /// Applied; the mount as it now is.
    Applied(Box<MountRow>),
    /// Refused by the kernel rule.
    Refused(R),
    /// No mount at that path.
    NoMount,
}

macro_rules! mount_columns {
    () => {
        "org_id, session_id, path, source_kind, source_name, version, mode, exclusions, \
         live_at, live_epoch"
    };
}

fn mount(row: PgRow) -> Result<MountRow> {
    Ok(MountRow {
        org_id: row.try_get("org_id")?,
        session_id: row.try_get("session_id")?,
        path: row.try_get("path")?,
        source_kind: row.try_get("source_kind")?,
        source_name: row.try_get("source_name")?,
        version: row.try_get("version")?,
        mode: row.try_get("mode")?,
        exclusions: row.try_get("exclusions")?,
        live_at: row.try_get("live_at")?,
        live_epoch: row.try_get("live_epoch")?,
    })
}

fn version(row: PgRow) -> Result<VersionRow> {
    Ok(VersionRow {
        org_id: row.try_get("org_id")?,
        id: row.try_get("id")?,
        parent: row.try_get("parent")?,
        backend: row.try_get("backend")?,
        file_count: row.try_get("file_count")?,
        total_bytes: row.try_get("total_bytes")?,
        created_by: row.try_get("created_by")?,
        created_at: row.try_get("created_at")?,
    })
}

fn access(row: &MountRow) -> Result<Access> {
    Access::parse(&row.mode).ok_or_else(|| StoreError::InvalidValue {
        entity: "vfs mount mode",
        value: row.mode.clone(),
    })
}

fn live(row: &MountRow) -> Option<Live<'_>> {
    Some(Live {
        location: row.live_at.as_deref()?,
        epoch: u64::try_from(row.live_epoch?).ok()?,
    })
}

fn local_only(row: &MountRow) -> bool {
    matches!(row.source_kind.as_str(), "scratch" | "cache")
}

/// Serializes changes to one session's table for the rest of the
/// transaction. Re-entrant within it.
pub async fn lock_table(conn: &mut PgConnection, org: &str, session: &str) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 16))")
        .bind(format!("vfs:{org}:{session}"))
        .execute(conn)
        .await?;
    Ok(())
}

/// A version to record.
#[derive(Clone, Copy, Debug)]
pub struct NewVersion<'a> {
    /// Org.
    pub org_id: &'a str,
    /// The version id.
    pub id: &'a str,
    /// The version it was snapshotted on (already recorded).
    pub parent: Option<&'a str>,
    /// The backend holding it.
    pub backend: &'a str,
    /// Files in it.
    pub file_count: i64,
    /// Bytes of its files.
    pub total_bytes: i64,
    /// The session that made it.
    pub created_by: &'a str,
}

/// Records a version (idempotent: a version is its content) and returns
/// the stored row.
pub async fn record_version(conn: &mut PgConnection, new: &NewVersion<'_>) -> Result<VersionRow> {
    sqlx::query(
        "INSERT INTO vfs_versions (org_id, id, parent, backend, file_count, total_bytes, \
         created_by) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (org_id, id) DO NOTHING",
    )
    .bind(new.org_id)
    .bind(new.id)
    .bind(new.parent)
    .bind(new.backend)
    .bind(new.file_count)
    .bind(new.total_bytes)
    .bind(new.created_by)
    .execute(&mut *conn)
    .await?;
    get_version(conn, new.org_id, new.id)
        .await?
        .ok_or_else(|| StoreError::NotFound {
            entity: "vfs version",
            id: new.id.to_owned(),
        })
}

/// One recorded version.
pub async fn get_version(
    conn: &mut PgConnection,
    org: &str,
    id: &str,
) -> Result<Option<VersionRow>> {
    sqlx::query(
        "SELECT org_id, id, parent, backend, file_count, total_bytes, created_by, created_at \
         FROM vfs_versions WHERE org_id = $1 AND id = $2",
    )
    .bind(org)
    .bind(id)
    .fetch_optional(conn)
    .await?
    .map(version)
    .transpose()
}

/// A session's mounts, sorted by path.
pub async fn mounts(conn: &mut PgConnection, org: &str, session: &str) -> Result<Vec<MountRow>> {
    sqlx::query(concat!(
        "SELECT ",
        mount_columns!(),
        " FROM vfs_mounts WHERE org_id = $1 AND session_id = $2 ORDER BY path"
    ))
    .bind(org)
    .bind(session)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(mount)
    .collect()
}

async fn locked_mount(
    conn: &mut PgConnection,
    org: &str,
    session: &str,
    path: &str,
) -> Result<Option<MountRow>> {
    sqlx::query(concat!(
        "SELECT ",
        mount_columns!(),
        " FROM vfs_mounts WHERE org_id = $1 AND session_id = $2 AND path = $3 FOR UPDATE"
    ))
    .bind(org)
    .bind(session)
    .bind(path)
    .fetch_optional(conn)
    .await?
    .map(mount)
    .transpose()
}

/// Adds a mount to its session's table when the table admits it
/// (INV-VFS-5); ceilings (INV-VFS-1) are the caller's to check, against
/// the session's grants. The row's live copy is ignored: a new mount has
/// none.
pub async fn insert_mount(
    conn: &mut PgConnection,
    row: &MountRow,
) -> Result<Result<MountRow, MountRefusal>> {
    lock_table(conn, &row.org_id, &row.session_id).await?;
    let held: Vec<String> =
        sqlx::query_scalar("SELECT path FROM vfs_mounts WHERE org_id = $1 AND session_id = $2")
            .bind(&row.org_id)
            .bind(&row.session_id)
            .fetch_all(&mut *conn)
            .await?;
    let held: Vec<&str> = held.iter().map(String::as_str).collect();
    if let Err(refusal) = rules::mountable(&held, &row.path) {
        return Ok(Err(refusal));
    }
    let inserted = sqlx::query(concat!(
        "INSERT INTO vfs_mounts (org_id, session_id, path, source_kind, source_name, version, \
         mode, exclusions) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING ",
        mount_columns!()
    ))
    .bind(&row.org_id)
    .bind(&row.session_id)
    .bind(&row.path)
    .bind(&row.source_kind)
    .bind(&row.source_name)
    .bind(&row.version)
    .bind(&row.mode)
    .bind(&row.exclusions)
    .fetch_one(conn)
    .await?;
    Ok(Ok(mount(inserted)?))
}

/// Removes a mount; returns it when there was one. Its live copy, if any,
/// is orphaned: nothing it writes can be published.
pub async fn delete_mount(
    conn: &mut PgConnection,
    org: &str,
    session: &str,
    path: &str,
) -> Result<Option<MountRow>> {
    lock_table(conn, org, session).await?;
    sqlx::query(concat!(
        "DELETE FROM vfs_mounts WHERE org_id = $1 AND session_id = $2 AND path = $3 RETURNING ",
        mount_columns!()
    ))
    .bind(org)
    .bind(session)
    .bind(path)
    .fetch_optional(conn)
    .await?
    .map(mount)
    .transpose()
}

/// Makes `location` the live copy of a writable mount under a fresh epoch
/// from `lease_fencing_tokens` (INV-VFS-2): every earlier copy is fenced
/// from the commit of this transaction on.
pub async fn claim_live(
    conn: &mut PgConnection,
    org: &str,
    session: &str,
    path: &str,
    location: &str,
) -> Result<Decided<ClaimRefusal>> {
    lock_table(conn, org, session).await?;
    let Some(row) = locked_mount(conn, org, session, path).await? else {
        return Ok(Decided::NoMount);
    };
    if local_only(&row) {
        return Ok(Decided::Refused(ClaimRefusal::ReadOnly));
    }
    let epoch: i64 = sqlx::query_scalar("SELECT nextval('lease_fencing_tokens')")
        .fetch_one(&mut *conn)
        .await?;
    let claim = Live {
        location,
        epoch: u64::try_from(epoch).unwrap_or(0),
    };
    if let Err(refusal) = rules::claim(access(&row)?, live(&row), claim) {
        return Ok(Decided::Refused(refusal));
    }
    let updated = sqlx::query(concat!(
        "UPDATE vfs_mounts SET live_at = $4, live_epoch = $5, updated_at = now() \
         WHERE org_id = $1 AND session_id = $2 AND path = $3 RETURNING ",
        mount_columns!()
    ))
    .bind(org)
    .bind(session)
    .bind(path)
    .bind(location)
    .bind(epoch)
    .fetch_one(conn)
    .await?;
    Ok(Decided::Applied(Box::new(mount(updated)?)))
}

/// Clears the live copy when (`location`, `epoch`) is it; a superseded
/// copy cannot release its successor.
pub async fn release_live(
    conn: &mut PgConnection,
    org: &str,
    session: &str,
    path: &str,
    location: &str,
    epoch: i64,
) -> Result<bool> {
    lock_table(conn, org, session).await?;
    let Some(row) = locked_mount(conn, org, session, path).await? else {
        return Ok(false);
    };
    let writer = Live {
        location,
        epoch: u64::try_from(epoch).unwrap_or(u64::MAX),
    };
    if !rules::releasable(live(&row), writer) {
        return Ok(false);
    }
    sqlx::query(
        "UPDATE vfs_mounts SET live_at = NULL, live_epoch = NULL, updated_at = now() \
         WHERE org_id = $1 AND session_id = $2 AND path = $3",
    )
    .bind(org)
    .bind(session)
    .bind(path)
    .execute(conn)
    .await?;
    Ok(true)
}

/// Publishes `version` as the mount's current version: the fenced write
/// (INV-VFS-3). Applied only when (`location`, `epoch`) is the mount's
/// live copy and `base` is still its version, decided under the row lock,
/// so a stale copy, a superseded epoch or a racing publish is refused.
/// `version` must already be recorded ([`record_version`]).
#[allow(clippy::too_many_arguments)]
pub async fn commit_version(
    conn: &mut PgConnection,
    org: &str,
    session: &str,
    path: &str,
    location: &str,
    epoch: i64,
    base: Option<&str>,
    version: &str,
) -> Result<Decided<WriteRefusal>> {
    lock_table(conn, org, session).await?;
    let Some(row) = locked_mount(conn, org, session, path).await? else {
        return Ok(Decided::NoMount);
    };
    if local_only(&row) {
        return Ok(Decided::Refused(WriteRefusal::ReadOnly));
    }
    let writer = Live {
        location,
        epoch: u64::try_from(epoch).unwrap_or(u64::MAX),
    };
    if let Err(refusal) = rules::check_write(
        access(&row)?,
        live(&row),
        row.version.as_deref(),
        writer,
        base,
    ) {
        return Ok(Decided::Refused(refusal));
    }
    let updated = sqlx::query(concat!(
        "UPDATE vfs_mounts SET version = $4, updated_at = now() \
         WHERE org_id = $1 AND session_id = $2 AND path = $3 RETURNING ",
        mount_columns!()
    ))
    .bind(org)
    .bind(session)
    .bind(path)
    .bind(version)
    .fetch_one(conn)
    .await?;
    Ok(Decided::Applied(Box::new(mount(updated)?)))
}

/// Replaces a session's whole table with `rows` (a checkpoint restore, or
/// a forked session's inherited table): same mounts and versions, every
/// live copy dropped (INV-VFS-4), so nothing from before the restore can
/// publish into it. On a refusal the table is left half-replaced: the
/// caller rolls the transaction back.
pub async fn replace_table(
    conn: &mut PgConnection,
    org: &str,
    session: &str,
    rows: &[MountRow],
) -> Result<Result<Vec<MountRow>, MountRefusal>> {
    lock_table(conn, org, session).await?;
    sqlx::query("DELETE FROM vfs_mounts WHERE org_id = $1 AND session_id = $2")
        .bind(org)
        .bind(session)
        .execute(&mut *conn)
        .await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let restored = MountRow {
            org_id: org.to_owned(),
            session_id: session.to_owned(),
            live_at: None,
            live_epoch: None,
            ..row.clone()
        };
        debug_assert!(rules::restored(live(row)).is_none());
        match insert_mount(conn, &restored).await? {
            Ok(inserted) => out.push(inserted),
            Err(refusal) => return Ok(Err(refusal)),
        }
    }
    Ok(Ok(out))
}
