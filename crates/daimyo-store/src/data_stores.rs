//! Data stores (roadmap P1b): StateStore records (#22), the shared
//! attachment contract (#24), reactive subscriptions (#25) and the
//! transactional write path machines also use (#26).
//!
//! Every mutation runs in the caller's transaction: lock the store (quota
//! and creation serialize per store), claim the request receipt, check the
//! expected version, then write the record, its immutable version, the
//! quota delta, the receipt, an outbox event (no document body) and the
//! inbox items of subscribed machines together. Nothing here calls out.

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgConnection, Row};

use crate::machines::{self, NewItem};
use crate::{Result, StoreError};

/// Default limits of a store (agent-state contract).
pub const MAX_RECORDS: i64 = 10_000;
/// Live JSON bytes per store.
pub const MAX_LIVE_BYTES: i64 = 64 * 1024 * 1024;
/// Bytes per document, as JSON text.
pub const MAX_DOC_BYTES: usize = 64 * 1024;
/// Nesting depth per document.
pub const MAX_DEPTH: usize = 16;
/// Collections per store.
pub const MAX_COLLECTIONS: i64 = 64;

/// One data store.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StoreRow {
    /// Org.
    pub org_id: String,
    /// Name, unique in the org.
    pub name: String,
    /// `state` or `doc`.
    pub kind: String,
    /// Owning project.
    pub project: String,
    /// `org`, `project`, `swarm` or `session`.
    pub scope_kind: String,
    /// Scope id.
    pub scope_id: String,
    /// Creator.
    pub owner: String,
    /// Limits, projections and disclosure.
    pub spec: Value,
    /// Projection generation.
    pub generation: i64,
    /// Authority epoch, bumped on revocation.
    pub authority_epoch: i64,
    /// Live records.
    pub record_count: i64,
    /// Live JSON bytes.
    pub live_bytes: i64,
    /// `active` or `closed`.
    pub state: String,
    /// Created.
    pub created_at: DateTime<Utc>,
}

macro_rules! store_columns {
    () => {
        "org_id, name, kind, project, scope_kind, scope_id, owner, spec, generation, \
         authority_epoch, record_count, live_bytes, state, created_at"
    };
}

fn store_row(row: sqlx::postgres::PgRow) -> Result<StoreRow> {
    Ok(StoreRow {
        org_id: row.try_get("org_id")?,
        name: row.try_get("name")?,
        kind: row.try_get("kind")?,
        project: row.try_get("project")?,
        scope_kind: row.try_get("scope_kind")?,
        scope_id: row.try_get("scope_id")?,
        owner: row.try_get("owner")?,
        spec: row.try_get("spec")?,
        generation: row.try_get("generation")?,
        authority_epoch: row.try_get("authority_epoch")?,
        record_count: row.try_get("record_count")?,
        live_bytes: row.try_get("live_bytes")?,
        state: row.try_get("state")?,
        created_at: row.try_get("created_at")?,
    })
}

/// A new store.
#[derive(Clone, Debug)]
pub struct NewStore<'a> {
    /// Org.
    pub org_id: &'a str,
    /// Name.
    pub name: &'a str,
    /// `state` or `doc`.
    pub kind: &'a str,
    /// Project.
    pub project: &'a str,
    /// Scope kind.
    pub scope_kind: &'a str,
    /// Scope id.
    pub scope_id: &'a str,
    /// Creator.
    pub owner: &'a str,
    /// Spec.
    pub spec: &'a Value,
}

/// Creates a store; `false` when the name is taken.
pub async fn insert(conn: &mut PgConnection, new: &NewStore<'_>) -> Result<bool> {
    let done = sqlx::query(
        "INSERT INTO data_stores (org_id, name, kind, project, scope_kind, scope_id, owner, spec) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING",
    )
    .bind(new.org_id)
    .bind(new.name)
    .bind(new.kind)
    .bind(new.project)
    .bind(new.scope_kind)
    .bind(new.scope_id)
    .bind(new.owner)
    .bind(crate::jsonb::value(new.spec)?.as_ref())
    .execute(conn)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Reads a store.
pub async fn get(conn: &mut PgConnection, org: &str, name: &str) -> Result<Option<StoreRow>> {
    sqlx::query(concat!(
        "SELECT ",
        store_columns!(),
        " FROM data_stores WHERE org_id = $1 AND name = $2"
    ))
    .bind(org)
    .bind(name)
    .fetch_optional(conn)
    .await?
    .map(store_row)
    .transpose()
}

/// Locks a store for a mutation.
pub async fn lock(conn: &mut PgConnection, org: &str, name: &str) -> Result<Option<StoreRow>> {
    sqlx::query(concat!(
        "SELECT ",
        store_columns!(),
        " FROM data_stores WHERE org_id = $1 AND name = $2 FOR UPDATE"
    ))
    .bind(org)
    .bind(name)
    .fetch_optional(conn)
    .await?
    .map(store_row)
    .transpose()
}

/// A project's stores.
pub async fn list(conn: &mut PgConnection, org: &str, project: &str) -> Result<Vec<StoreRow>> {
    sqlx::query(concat!(
        "SELECT ",
        store_columns!(),
        " FROM data_stores WHERE org_id = $1 AND project = $2 ORDER BY name"
    ))
    .bind(org)
    .bind(project)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(store_row)
    .collect()
}

/// Closes a store and revokes every grant to it (new authority epoch).
pub async fn close(conn: &mut PgConnection, org: &str, name: &str) -> Result<bool> {
    lock_authority(conn, org, name, true).await?;
    let done = sqlx::query(
        "UPDATE data_stores SET state = 'closed', authority_epoch = authority_epoch + 1, \
         updated_at = now() WHERE org_id = $1 AND name = $2 AND state = 'active'",
    )
    .bind(org)
    .bind(name)
    .execute(&mut *conn)
    .await?;
    sqlx::query("DELETE FROM data_attachments WHERE org_id = $1 AND store = $2")
        .bind(org)
        .bind(name)
        .execute(conn)
        .await?;
    Ok(done.rows_affected() == 1)
}

/// Closes the stores scoped to a closing swarm or session: bumps their
/// authority epoch and drops their attachments, under each store's
/// exclusive authority lock. Returns `(org, name)` of each store closed, so
/// the caller revokes their database grants.
pub async fn close_scope(
    conn: &mut PgConnection,
    scope_kind: &str,
    scope_id: &str,
) -> Result<Vec<(String, String)>> {
    let stores: Vec<(String, String)> = sqlx::query_as(
        "SELECT org_id, name FROM data_stores WHERE scope_kind = $1 AND scope_id = $2 \
         AND state = 'active' ORDER BY org_id, name",
    )
    .bind(scope_kind)
    .bind(scope_id)
    .fetch_all(&mut *conn)
    .await?;
    for (org, name) in &stores {
        lock_authority(conn, org, name, true).await?;
    }
    sqlx::query(
        "UPDATE data_stores SET state = 'closed', authority_epoch = authority_epoch + 1, \
         updated_at = now() WHERE scope_kind = $1 AND scope_id = $2 AND state = 'active'",
    )
    .bind(scope_kind)
    .bind(scope_id)
    .execute(&mut *conn)
    .await?;
    for (org, name) in &stores {
        sqlx::query("DELETE FROM data_attachments WHERE org_id = $1 AND store = $2")
            .bind(org)
            .bind(name)
            .execute(&mut *conn)
            .await?;
    }
    Ok(stores)
}

/// Takes a store's authority lock for the rest of the transaction: shared
/// for a call (from before it reads its authority until it commits),
/// exclusive for a revocation (detach, close). A revocation therefore
/// waits for the calls already authorized, and a call after it reads the
/// revoked authority: no write commits after its revocation (INV-AUTH-5;
/// found by the `grants` model).
pub async fn lock_authority(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    exclusive: bool,
) -> Result<()> {
    let sql = if exclusive {
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 24))"
    } else {
        "SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 24))"
    };
    sqlx::query(sql)
        .bind(format!("data-store:{org}/{store}"))
        .execute(conn)
        .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Attachments (#24)
// ---------------------------------------------------------------------------

/// One attachment.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Attachment {
    /// `task` or `session`.
    pub workload_kind: String,
    /// Workload id.
    pub workload_id: String,
    /// Store.
    pub store: String,
    /// `read` or `write`.
    pub access: String,
    /// Disclosed top-level fields; all when absent.
    pub fields: Option<Vec<String>>,
    /// Opted into upkeep.
    pub upkeep: bool,
}

/// Attaches (or re-scopes) a store to a workload.
#[allow(clippy::too_many_arguments)]
pub async fn attach(
    conn: &mut PgConnection,
    org: &str,
    workload_kind: &str,
    workload_id: &str,
    store: &str,
    access: &str,
    fields: Option<&[String]>,
    upkeep: bool,
    by: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO data_attachments (org_id, workload_kind, workload_id, store, access, fields, \
         upkeep, attached_by) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
         ON CONFLICT (org_id, workload_kind, workload_id, store) DO UPDATE SET \
         access = EXCLUDED.access, fields = EXCLUDED.fields, upkeep = EXCLUDED.upkeep, \
         attached_by = EXCLUDED.attached_by, attached_at = now()",
    )
    .bind(org)
    .bind(workload_kind)
    .bind(workload_id)
    .bind(store)
    .bind(access)
    .bind(fields.map(crate::jsonb::texts).as_deref())
    .bind(upkeep)
    .bind(by)
    .execute(conn)
    .await?;
    Ok(())
}

/// Revokes an attachment.
pub async fn detach(
    conn: &mut PgConnection,
    org: &str,
    workload_kind: &str,
    workload_id: &str,
    store: &str,
) -> Result<bool> {
    Ok(sqlx::query(
        "DELETE FROM data_attachments WHERE org_id = $1 AND workload_kind = $2 \
         AND workload_id = $3 AND store = $4",
    )
    .bind(org)
    .bind(workload_kind)
    .bind(workload_id)
    .bind(store)
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// The attachments a task or session holds (closed stores excluded): its
/// own, its swarm's (a member session, or a task of one), and its
/// workflow's (a task a workflow step started). Nothing else is inherited:
/// a child task does not hold its parent's stores.
pub async fn grants(
    conn: &mut PgConnection,
    org: &str,
    workload_kind: &str,
    workload_id: &str,
) -> Result<Vec<Attachment>> {
    let rows = sqlx::query(
        "WITH me AS (SELECT $2::text AS kind, $3::text AS id),          holders AS (            SELECT kind, id FROM me            UNION SELECT 'swarm', s.swarm_id FROM sessions s, me              WHERE me.kind = 'session' AND s.id = me.id AND s.swarm_id IS NOT NULL            UNION SELECT 'swarm', s.swarm_id FROM tasks t JOIN sessions s ON s.id = t.session_id, me              WHERE me.kind = 'task' AND t.id = me.id AND s.swarm_id IS NOT NULL            UNION SELECT 'workflow', r.workflow FROM workflow_steps w              JOIN workflow_runs r ON r.id = w.workflow_run_id, me              WHERE me.kind = 'task' AND w.task_id = me.id AND w.org_id = $1)          SELECT DISTINCT ON (a.store) a.workload_kind, a.workload_id, a.store, a.access, a.fields, a.upkeep          FROM data_attachments a JOIN holders h ON h.kind = a.workload_kind AND h.id = a.workload_id          JOIN data_stores s ON s.org_id = a.org_id AND s.name = a.store          WHERE a.org_id = $1 AND s.state = 'active'          ORDER BY a.store, (a.workload_kind = $2) DESC, (a.access = 'write') DESC",
    )
    .bind(org)
    .bind(workload_kind)
    .bind(workload_id)
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(attachment_row).collect()
}

/// The stores a task or session holds ([`grants`]) as `(name, kind, access)`.
pub async fn granted_stores(
    conn: &mut PgConnection,
    org: &str,
    workload_kind: &str,
    workload_id: &str,
) -> Result<Vec<(String, String, String)>> {
    let mut held = Vec::new();
    for attachment in grants(conn, org, workload_kind, workload_id).await? {
        // A store closed since `grants` read it is no longer held.
        if let Some(row) = get(conn, org, &attachment.store).await?
            && row.state == "active"
        {
            held.push((row.name, row.kind, attachment.access));
        }
    }
    Ok(held)
}

fn attachment_row(row: sqlx::postgres::PgRow) -> Result<Attachment> {
    Ok(Attachment {
        workload_kind: row.try_get("workload_kind")?,
        workload_id: row.try_get("workload_id")?,
        store: row.try_get("store")?,
        access: row.try_get("access")?,
        fields: row.try_get("fields")?,
        upkeep: row.try_get("upkeep")?,
    })
}

/// The live attachments of a workload (closed stores excluded).
pub async fn attachments(
    conn: &mut PgConnection,
    org: &str,
    workload_kind: &str,
    workload_id: &str,
) -> Result<Vec<Attachment>> {
    let rows = sqlx::query(
        "SELECT a.workload_kind, a.workload_id, a.store, a.access, a.fields, a.upkeep \
         FROM data_attachments a JOIN data_stores s ON s.org_id = a.org_id AND s.name = a.store \
         WHERE a.org_id = $1 AND a.workload_kind = $2 AND a.workload_id = $3 AND s.state = 'active' \
         ORDER BY a.store",
    )
    .bind(org)
    .bind(workload_kind)
    .bind(workload_id)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(Attachment {
                workload_kind: row.try_get("workload_kind")?,
                workload_id: row.try_get("workload_id")?,
                store: row.try_get("store")?,
                access: row.try_get("access")?,
                fields: row.try_get("fields")?,
                upkeep: row.try_get("upkeep")?,
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Subscriptions (#25)
// ---------------------------------------------------------------------------

/// Subscribes a machine to a store (`*` or one collection / document).
pub async fn subscribe(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    collection: &str,
    instance: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO store_subscriptions (org_id, store, collection, instance_id) \
         VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
    )
    .bind(org)
    .bind(store)
    .bind(collection)
    .bind(instance)
    .execute(conn)
    .await?;
    Ok(())
}

/// Drops a subscription.
pub async fn unsubscribe(
    conn: &mut PgConnection,
    store: &str,
    collection: &str,
    instance: &str,
) -> Result<bool> {
    Ok(sqlx::query(
        "DELETE FROM store_subscriptions WHERE store = $1 AND collection = $2 AND instance_id = $3",
    )
    .bind(store)
    .bind(collection)
    .bind(instance)
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// What a subscribed machine is woken with: which record changed, never
/// its value (#25). The host reads the record when the machine decides,
/// under the machine's authority and field filter at that moment.
#[derive(Clone, Copy, Debug)]
pub struct Wake<'a> {
    /// Store.
    pub store: &'a str,
    /// Collection (StateStore) or document (DocStore).
    pub collection: &'a str,
    /// Key (`*` for a whole CRDT document).
    pub key: &'a str,
    /// The committed version or document sequence.
    pub version: i64,
    /// Operation.
    pub op: &'a str,
    /// Causal hop.
    pub hop: i32,
}

impl Wake<'_> {
    /// The inbox payload: `{store, collection, key, version, op}`.
    pub fn payload(&self) -> Value {
        json!({"store": self.store, "collection": self.collection, "key": self.key,
               "version": self.version, "op": self.op})
    }
}

/// Wakes every active subscribed machine, in the writing transaction. The
/// machine re-checks authoritative state when it decides; the wake names
/// the committed version and carries no data.
pub async fn notify_subscribers(
    conn: &mut PgConnection,
    org: &str,
    wake: &Wake<'_>,
    event_id: &str,
) -> Result<usize> {
    let instances: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT s.instance_id FROM store_subscriptions s \
         JOIN machine_instances m ON m.id = s.instance_id AND m.status = 'active' \
         WHERE s.org_id = $1 AND s.store = $2 AND s.collection IN ('*', $3)",
    )
    .bind(org)
    .bind(wake.store)
    .bind(wake.collection)
    .fetch_all(&mut *conn)
    .await?;
    for instance in &instances {
        machines::deliver(
            conn,
            instance,
            org,
            &NewItem {
                id: ulid::Ulid::generate().to_string(),
                kind: "store".to_owned(),
                name: Some(wake.store.to_owned()),
                payload: wake.payload(),
                author_kind: "engine".to_owned(),
                trust: "private".to_owned(),
                sender: Some(format!("store:{}", wake.store)),
                hop: wake.hop,
                dedupe_key: Some(format!("store:{event_id}")),
            },
        )
        .await?;
    }
    Ok(instances.len())
}

// ---------------------------------------------------------------------------
// StateStore records (#22)
// ---------------------------------------------------------------------------

/// One record.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Record {
    /// Collection.
    pub collection: String,
    /// Key.
    pub id: String,
    /// Committed version.
    pub version: i64,
    /// The writer that created it.
    pub owner: String,
    /// The document; `None` for a tombstone.
    pub data: Option<Value>,
    /// Last write.
    pub updated_at: DateTime<Utc>,
    /// Expiry.
    pub expires_at: Option<DateTime<Utc>>,
    /// Tombstoned.
    pub deleted_at: Option<DateTime<Utc>>,
}

fn record_row(row: sqlx::postgres::PgRow) -> Result<Record> {
    Ok(Record {
        collection: row.try_get("collection")?,
        id: row.try_get("id")?,
        version: row.try_get("version")?,
        owner: row.try_get("owner")?,
        data: row.try_get("data")?,
        updated_at: row.try_get("updated_at")?,
        expires_at: row.try_get("expires_at")?,
        deleted_at: row.try_get("deleted_at")?,
    })
}

impl Record {
    /// Visible: present, not tombstoned, not expired.
    pub fn is_live(&self, now: DateTime<Utc>) -> bool {
        self.deleted_at.is_none() && self.data.is_some() && self.expires_at.is_none_or(|e| e > now)
    }
}

/// Reads one record (live or not).
pub async fn record(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    collection: &str,
    id: &str,
) -> Result<Option<Record>> {
    sqlx::query(
        "SELECT collection, id, version, owner, data, updated_at, expires_at, deleted_at \
         FROM state_records WHERE org_id = $1 AND store = $2 AND collection = $3 AND id = $4",
    )
    .bind(org)
    .bind(store)
    .bind(collection)
    .bind(id)
    .fetch_optional(conn)
    .await?
    .map(record_row)
    .transpose()
}

/// The write operation.
#[derive(Clone, Debug, PartialEq)]
pub enum Op {
    /// Create (expected 0) or fully replace the exact visible version.
    Put(Value),
    /// RFC 7396 merge patch of an existing version.
    Patch(Value),
    /// Versioned tombstone.
    Delete,
    /// A historical version's document, as a new version.
    Restore(i64),
    /// Atomic bounded add to a numeric field (dotted path; `dec` is a
    /// negative `by`). Runs under the record's row lock, so concurrent
    /// increments never lose an update; a result outside `[min, max]` is
    /// refused, never clamped.
    Inc {
        /// Dotted field path.
        field: String,
        /// Amount; negative to decrement.
        by: i64,
        /// Floor.
        min: Option<i64>,
        /// Ceiling.
        max: Option<i64>,
    },
}

impl Op {
    fn name(&self) -> &'static str {
        match self {
            Op::Put(_) => "put",
            Op::Patch(_) => "patch",
            Op::Delete => "delete",
            Op::Restore(_) => "restore",
            Op::Inc { .. } => "patch",
        }
    }
}

/// One mutation.
#[derive(Clone, Debug)]
pub struct Write<'a> {
    /// Org.
    pub org: &'a str,
    /// Store.
    pub store: &'a str,
    /// Collection.
    pub collection: &'a str,
    /// Key.
    pub id: &'a str,
    /// The operation.
    pub op: Op,
    /// Required version (`0` to create); `None` takes the current one (patch,
    /// delete and restore only).
    pub expected_version: Option<i64>,
    /// Retry identity, scoped to the actor.
    pub request_id: Option<&'a str>,
    /// Canonical operation digest for receipt comparison.
    pub digest: &'a str,
    /// Who writes (principal `sub`).
    pub actor: &'a str,
    /// The task writing, if any.
    pub task: Option<&'a str>,
    /// Why.
    pub reason: Option<&'a str>,
    /// Expiry for a put.
    pub expires_at: Option<DateTime<Utc>>,
    /// Top-level fields the writer may see and change; all when `None`.
    pub fields: Option<&'a [String]>,
    /// The causal hop of the change (machine writes).
    pub hop: i32,
}

/// A committed mutation.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Committed {
    /// Collection.
    pub collection: String,
    /// Key.
    pub id: String,
    /// The new version.
    pub version: i64,
    /// The change event.
    pub event_id: String,
    /// A retry answered from its receipt.
    pub duplicate: bool,
    /// Machines notified.
    pub notified: usize,
}

/// Why a mutation was refused.
#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    /// The store is closed or missing.
    #[error("store unavailable")]
    Unavailable,
    /// The record is missing, tombstoned, expired or invisible.
    #[error("record unavailable")]
    Missing,
    /// The expected version is not the current one.
    #[error("version conflict: current {current:?}")]
    Conflict {
        /// The current version, when visible.
        current: Option<i64>,
    },
    /// The request id was used for a different operation.
    #[error("request id reused for a different operation")]
    RequestReuse,
    /// Over a store limit.
    #[error("{0}")]
    Quota(String),
    /// Malformed document or name.
    #[error("{0}")]
    Invalid(String),
    /// A counter would leave its bounds.
    #[error("counter {field} would be {value}, outside its bounds")]
    Bounds {
        /// Field.
        field: String,
        /// The refused result.
        value: i64,
    },
    /// Storage.
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl From<sqlx::Error> for WriteError {
    fn from(err: sqlx::Error) -> Self {
        Self::Store(err.into())
    }
}

/// Validates a collection or key name: `[A-Za-z0-9_.:-]{1,128}`.
pub fn valid_name(name: &str) -> bool {
    (1..=128).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
}

/// The nesting depth of a JSON value.
pub fn depth(value: &Value) -> usize {
    match value {
        Value::Array(a) => 1 + a.iter().map(depth).max().unwrap_or(0),
        Value::Object(o) => 1 + o.values().map(depth).max().unwrap_or(0),
        _ => 0,
    }
}

/// Applies an RFC 7396 merge patch.
pub fn merge_patch(target: &mut Value, patch: &Value) {
    match patch {
        Value::Object(p) => {
            if !target.is_object() {
                *target = Value::Object(Map::new());
            }
            let t = target.as_object_mut().expect("made an object");
            for (k, v) in p {
                if v.is_null() {
                    t.remove(k);
                } else {
                    merge_patch(t.entry(k.clone()).or_insert(Value::Null), v);
                }
            }
        }
        other => *target = other.clone(),
    }
}

/// The document restricted to `fields` (cell-level disclosure).
pub fn disclose(data: &Value, fields: Option<&[String]>) -> Value {
    match (data, fields) {
        (Value::Object(o), Some(fields)) => Value::Object(
            o.iter()
                .filter(|(k, _)| fields.iter().any(|f| f == *k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ),
        (other, _) => other.clone(),
    }
}

fn check_document(data: &Value) -> std::result::Result<usize, WriteError> {
    if !data.is_object() {
        return Err(WriteError::Invalid("a record is a JSON object".into()));
    }
    if depth(data) > MAX_DEPTH {
        return Err(WriteError::Invalid(format!(
            "a record nests at most {MAX_DEPTH} deep"
        )));
    }
    let bytes = data.to_string().len();
    if bytes > MAX_DOC_BYTES {
        return Err(WriteError::Invalid(format!(
            "a record is at most {MAX_DOC_BYTES} bytes ({bytes})"
        )));
    }
    Ok(bytes)
}

fn check_value(data: &Value) -> std::result::Result<usize, WriteError> {
    if depth(data) > MAX_DEPTH {
        return Err(WriteError::Invalid(format!(
            "a value nests at most {MAX_DEPTH} deep"
        )));
    }
    let bytes = data.to_string().len();
    if bytes > MAX_DOC_BYTES {
        return Err(WriteError::Invalid(format!(
            "a value is at most {MAX_DOC_BYTES} bytes ({bytes})"
        )));
    }
    Ok(bytes)
}

fn limit(spec: &Value, name: &str, default: i64) -> i64 {
    spec.pointer(&format!("/limits/{name}"))
        .and_then(Value::as_i64)
        .filter(|v| *v > 0)
        .map_or(default, |v| v.min(default))
}

/// Applies one mutation in the caller's transaction.
pub async fn write(
    conn: &mut PgConnection,
    w: &Write<'_>,
) -> std::result::Result<Committed, WriteError> {
    if !valid_name(w.collection) || !valid_name(w.id) {
        return Err(WriteError::Invalid(
            "collection and id are [A-Za-z0-9_.:-]{1,128}".into(),
        ));
    }
    let store = lock(conn, w.org, w.store)
        .await?
        .filter(|s| s.state == "active")
        .ok_or(WriteError::Unavailable)?;
    let request_id = crate::jsonb::text_opt(w.request_id);
    if let Some(request) = request_id.as_deref() {
        let receipt = sqlx::query(
            "SELECT digest, collection, id, version, event_id FROM state_receipts \
             WHERE org_id = $1 AND store = $2 AND principal = $3 AND request_id = $4",
        )
        .bind(w.org)
        .bind(w.store)
        .bind(w.actor)
        .bind(request)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(r) = receipt {
            let digest: String = r.try_get("digest")?;
            if digest != w.digest {
                return Err(WriteError::RequestReuse);
            }
            return Ok(Committed {
                collection: r.try_get("collection")?,
                id: r.try_get("id")?,
                version: r.try_get("version")?,
                event_id: r.try_get("event_id")?,
                duplicate: true,
                notified: 0,
            });
        }
    }
    let now = Utc::now();
    let current = sqlx::query(
        "SELECT collection, id, version, owner, data, updated_at, expires_at, deleted_at \
         FROM state_records WHERE org_id = $1 AND store = $2 AND collection = $3 AND id = $4 \
         FOR UPDATE",
    )
    .bind(w.org)
    .bind(w.store)
    .bind(w.collection)
    .bind(w.id)
    .fetch_optional(&mut *conn)
    .await?
    .map(record_row)
    .transpose()?;
    let live = current.as_ref().filter(|r| r.is_live(now));
    // The version check: creation serializes against tombstones too, so an
    // old `expectedVersion: 0` cannot recreate a deleted key.
    match (&w.op, w.expected_version) {
        (Op::Put(_), Some(0)) => {
            if current.is_some() {
                return Err(WriteError::Conflict {
                    current: live.map(|r| r.version),
                });
            }
        }
        (Op::Put(_), None) => {
            return Err(WriteError::Invalid("put needs expectedVersion".into()));
        }
        (_, expected) => {
            let Some(live) = live else {
                return Err(WriteError::Missing);
            };
            if expected.is_some_and(|v| v != live.version) {
                return Err(WriteError::Conflict {
                    current: Some(live.version),
                });
            }
        }
    }
    let hidden = |current: &Value| -> Value {
        // Fields the writer cannot see survive its writes unchanged.
        match (current, w.fields) {
            (Value::Object(o), Some(fields)) => Value::Object(
                o.iter()
                    .filter(|(k, _)| !fields.iter().any(|f| f == *k))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            ),
            _ => json!({}),
        }
    };
    let outside = |value: &Value| -> bool {
        w.fields.is_some_and(|fields| {
            value
                .as_object()
                .is_some_and(|o| o.keys().any(|k| !fields.iter().any(|f| f == k)))
        })
    };
    let prior_bytes = live
        .and_then(|r| r.data.as_ref())
        .map_or(0, |d| d.to_string().len() as i64);
    let (data, op_name): (Option<Value>, &str) = match &w.op {
        Op::Put(value) => {
            if outside(value) {
                return Err(WriteError::Invalid(
                    "the write names fields not disclosed to it".into(),
                ));
            }
            // A DocStore key may hold any JSON value; objects keep the
            // fields the writer cannot see.
            let data = if value.is_object() {
                let mut data = live
                    .and_then(|r| r.data.as_ref())
                    .map(hidden)
                    .unwrap_or_else(|| json!({}));
                merge_into(&mut data, value);
                data
            } else {
                value.clone()
            };
            (Some(data), if live.is_some() { "put" } else { "create" })
        }
        Op::Patch(patch) => {
            if outside(patch) {
                return Err(WriteError::Invalid(
                    "the patch names fields not disclosed to it".into(),
                ));
            }
            let mut data = live
                .and_then(|r| r.data.clone())
                .unwrap_or_else(|| json!({}));
            merge_patch(&mut data, patch);
            (Some(data), "patch")
        }
        Op::Delete => (None, "delete"),
        Op::Inc {
            field,
            by,
            min,
            max,
        } => {
            if w.fields.is_some_and(|fields| {
                !fields
                    .iter()
                    .any(|f| f == field.split('.').next().unwrap_or(field))
            }) {
                return Err(WriteError::Invalid(
                    "the counter is not disclosed to the writer".into(),
                ));
            }
            let mut data = live
                .and_then(|r| r.data.clone())
                .unwrap_or_else(|| json!({}));
            increment(&mut data, field, *by, *min, *max)?;
            (Some(data), "patch")
        }
        Op::Restore(version) => {
            let old: Option<Option<Value>> = sqlx::query_scalar(
                "SELECT data FROM state_versions WHERE org_id = $1 AND store = $2 \
                 AND collection = $3 AND id = $4 AND version = $5",
            )
            .bind(w.org)
            .bind(w.store)
            .bind(w.collection)
            .bind(w.id)
            .bind(version)
            .fetch_optional(&mut *conn)
            .await?;
            match old {
                Some(Some(data)) => (Some(data), "restore"),
                _ => {
                    return Err(WriteError::Invalid(format!(
                        "no document at version {version}"
                    )));
                }
            }
        }
    };
    // Size the form the row stores: the next write's `prior_bytes` reads it back.
    let data = match data {
        Some(data) => {
            let replaced = match crate::jsonb::value(&data)? {
                std::borrow::Cow::Owned(replaced) => Some(replaced),
                std::borrow::Cow::Borrowed(_) => None,
            };
            Some(replaced.unwrap_or(data))
        }
        None => None,
    };
    let bytes = match &data {
        Some(d) if store.kind == "state" => check_document(d)? as i64,
        Some(d) => check_value(d)? as i64,
        None => 0,
    };
    let creating = live.is_none() && data.is_some();
    let record_delta: i64 = match (live.is_some(), data.is_some()) {
        (false, true) => 1,
        (true, false) => -1,
        _ => 0,
    };
    let byte_delta = bytes - prior_bytes;
    if record_delta > 0 && store.record_count + 1 > limit(&store.spec, "records", MAX_RECORDS) {
        return Err(WriteError::Quota("the store is at its record limit".into()));
    }
    if byte_delta > 0 && store.live_bytes + byte_delta > limit(&store.spec, "bytes", MAX_LIVE_BYTES)
    {
        return Err(WriteError::Quota("the store is at its byte limit".into()));
    }
    if creating && current.is_none() {
        let collections: i64 = sqlx::query_scalar(
            "SELECT count(DISTINCT collection) FROM state_records WHERE org_id = $1 AND store = $2 \
             AND collection <> $3",
        )
        .bind(w.org)
        .bind(w.store)
        .bind(w.collection)
        .fetch_one(&mut *conn)
        .await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM state_records WHERE org_id = $1 AND store = $2 AND collection = $3)",
        )
        .bind(w.org)
        .bind(w.store)
        .bind(w.collection)
        .fetch_one(&mut *conn)
        .await?;
        if !exists && collections + 1 > limit(&store.spec, "collections", MAX_COLLECTIONS) {
            return Err(WriteError::Quota(
                "the store is at its collection limit".into(),
            ));
        }
    }
    let version = current.as_ref().map_or(1, |r| r.version + 1);
    let expires_at = match &w.op {
        Op::Put(_) => w.expires_at,
        _ => live.and_then(|r| r.expires_at),
    };
    sqlx::query(
        "INSERT INTO state_records (org_id, store, collection, id, version, owner, data, expires_at, \
         deleted_at) VALUES ($1, $2, $3, $4, $5, $6, COALESCE($7::jsonb, 'null'::jsonb), $8, \
         CASE WHEN $7::jsonb IS NULL THEN now() END) \
         ON CONFLICT (org_id, store, collection, id) DO UPDATE SET version = EXCLUDED.version, \
         data = EXCLUDED.data, expires_at = EXCLUDED.expires_at, deleted_at = EXCLUDED.deleted_at, \
         updated_at = now()",
    )
    .bind(w.org)
    .bind(w.store)
    .bind(w.collection)
    .bind(w.id)
    .bind(version)
    .bind(w.actor)
    .bind(&data)
    .bind(expires_at)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO state_versions (org_id, store, collection, id, version, data, op, actor, task, reason) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
    )
    .bind(w.org)
    .bind(w.store)
    .bind(w.collection)
    .bind(w.id)
    .bind(version)
    .bind(&data)
    .bind(op_name)
    .bind(w.actor)
    .bind(w.task)
    .bind(crate::jsonb::text_opt(w.reason).as_deref())
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE data_stores SET record_count = record_count + $3, live_bytes = live_bytes + $4, \
         updated_at = now() WHERE org_id = $1 AND name = $2",
    )
    .bind(w.org)
    .bind(w.store)
    .bind(record_delta)
    .bind(byte_delta)
    .execute(&mut *conn)
    .await?;
    let event_id = ulid::Ulid::generate().to_string();
    if let Some(request) = request_id.as_deref() {
        sqlx::query(
            "INSERT INTO state_receipts (org_id, store, principal, request_id, digest, collection, id, \
             version, event_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind(w.org)
        .bind(w.store)
        .bind(w.actor)
        .bind(request)
        .bind(w.digest)
        .bind(w.collection)
        .bind(w.id)
        .bind(version)
        .bind(&event_id)
        .execute(&mut *conn)
        .await?;
    }
    let (event_id, notified) = emit_change(
        conn,
        &Change {
            org: w.org,
            project: &store.project,
            generation: store.generation,
            store: w.store,
            collection: w.collection,
            id: w.id,
            version,
            op: w.op.name(),
            actor: w.actor,
            hop: w.hop,
        },
        event_id,
    )
    .await?;
    Ok(Committed {
        collection: w.collection.to_owned(),
        id: w.id.to_owned(),
        version,
        event_id,
        duplicate: false,
        notified,
    })
}

/// Adds `by` to the integer at `field` (absent counts as 0), within bounds.
pub fn increment(
    data: &mut Value,
    field: &str,
    by: i64,
    min: Option<i64>,
    max: Option<i64>,
) -> std::result::Result<i64, WriteError> {
    let segments: Vec<&str> = field.split('.').collect();
    if field.is_empty() || segments.iter().any(|s| s.is_empty()) {
        return Err(WriteError::Invalid(
            "a counter field is a dotted path".into(),
        ));
    }
    let mut cursor = data;
    for seg in &segments[..segments.len() - 1] {
        if !cursor.is_object() {
            return Err(WriteError::Invalid(format!(
                "{field} does not name an object field"
            )));
        }
        cursor = cursor
            .as_object_mut()
            .expect("checked")
            .entry((*seg).to_owned())
            .or_insert_with(|| json!({}));
    }
    let Some(obj) = cursor.as_object_mut() else {
        return Err(WriteError::Invalid(format!(
            "{field} does not name an object field"
        )));
    };
    let last = segments[segments.len() - 1];
    let current = match obj.get(last) {
        None | Some(Value::Null) => 0,
        Some(v) => v
            .as_i64()
            .ok_or_else(|| WriteError::Invalid(format!("{field} is not an integer counter")))?,
    };
    let value = current
        .checked_add(by)
        .ok_or_else(|| WriteError::Invalid(format!("{field} would overflow")))?;
    if min.is_some_and(|m| value < m) || max.is_some_and(|m| value > m) {
        return Err(WriteError::Bounds {
            field: field.to_owned(),
            value,
        });
    }
    obj.insert(last.to_owned(), json!(value));
    Ok(value)
}

/// One committed change, for its event and subscribers.
#[derive(Clone, Debug)]
pub struct Change<'a> {
    /// Org.
    pub org: &'a str,
    /// The store's project.
    pub project: &'a str,
    /// Projection generation.
    pub generation: i64,
    /// Store.
    pub store: &'a str,
    /// Collection (StateStore) or document (DocStore).
    pub collection: &'a str,
    /// Key (`*` for a whole CRDT document).
    pub id: &'a str,
    /// The committed version or document sequence.
    pub version: i64,
    /// Operation.
    pub op: &'a str,
    /// Writer.
    pub actor: &'a str,
    /// Causal hop.
    pub hop: i32,
}

/// Records a committed change in the writing transaction: an outbox event
/// without the document (agent-state contract) and a wake for each
/// subscribed machine (#25), which carries no document either. Returns the
/// event id and machines notified.
pub async fn emit_change(
    conn: &mut PgConnection,
    c: &Change<'_>,
    event_id: String,
) -> std::result::Result<(String, usize), WriteError> {
    let change = json!({
        "eventId": event_id, "store": c.store, "collection": c.collection, "id": c.id,
        "version": c.version, "op": c.op, "actor": c.actor, "generation": c.generation,
        "hop": c.hop,
    });
    let event = daimyo_types::events::CloudEvent::new(
        format!("/orgs/{}/projects/{}", c.org, c.project),
        format!("data-stores/{}/{}/{}", c.store, c.collection, c.id),
        "daimyo.state.v1",
        c.version,
        change.clone(),
    );
    crate::outbox::insert(
        conn,
        c.org,
        &format!(
            "daimyo.{}.stores.{}",
            daimyo_types::events::subject_token(c.org),
            daimyo_types::events::subject_token(c.store)
        ),
        &serde_json::to_value(event).map_err(|e| WriteError::Invalid(e.to_string()))?,
    )
    .await?;
    let wake = Wake {
        store: c.store,
        collection: c.collection,
        key: c.id,
        version: c.version,
        op: c.op,
        hop: c.hop,
    };
    let notified = notify_subscribers(conn, c.org, &wake, &event_id).await?;
    Ok((event_id, notified))
}

fn merge_into(target: &mut Value, value: &Value) {
    if let (Value::Object(t), Value::Object(v)) = (target, value) {
        for (k, val) in v {
            t.insert(k.clone(), val.clone());
        }
    }
}

/// A record's versions, newest first.
pub async fn history(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    collection: &str,
    id: &str,
    limit: i64,
) -> Result<Vec<Value>> {
    let rows = sqlx::query(
        "SELECT version, data, op, actor, task, reason, recorded_at FROM state_versions \
         WHERE org_id = $1 AND store = $2 AND collection = $3 AND id = $4 \
         ORDER BY version DESC LIMIT $5",
    )
    .bind(org)
    .bind(store)
    .bind(collection)
    .bind(id)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(json!({
                "version": row.try_get::<i64, _>("version")?,
                "data": row.try_get::<Option<Value>, _>("data")?,
                "op": row.try_get::<String, _>("op")?,
                "actor": row.try_get::<String, _>("actor")?,
                "task": row.try_get::<Option<String>, _>("task")?,
                "reason": row.try_get::<Option<String>, _>("reason")?,
                "recordedAt": row.try_get::<DateTime<Utc>, _>("recorded_at")?,
            }))
        })
        .collect()
}

/// One projection filter: `path` (dotted), `op` and a JSON value.
#[derive(Clone, Debug, PartialEq)]
pub struct Filter {
    /// Dotted JSON path.
    pub path: String,
    /// `eq`, `ne`, `gt`, `gte`, `lt`, `lte` or `exists`.
    pub op: String,
    /// Comparand.
    pub value: Value,
}

/// Queries live records of a collection with static SQL: filters, a sort
/// path, a keyset cursor `(sortValue, id)` and a limit.
#[allow(clippy::too_many_arguments)]
pub async fn query(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    collection: &str,
    filters: &[Filter],
    sort: Option<&str>,
    descending: bool,
    after: Option<(&Value, &str)>,
    limit: i64,
) -> Result<Vec<Record>> {
    // Compared with stored data, so in its stored form.
    let paths: Vec<String> = filters
        .iter()
        .map(|f| crate::jsonb::text(&f.path).into_owned())
        .collect();
    let ops: Vec<String> = filters.iter().map(|f| f.op.clone()).collect();
    let values = filters
        .iter()
        .map(|f| crate::jsonb::value(&f.value).map(std::borrow::Cow::into_owned))
        .collect::<Result<Vec<Value>>>()?;
    let after_key = crate::jsonb::value_opt(after.map(|(v, _)| v))?;
    macro_rules! base {
        () => {
            "SELECT collection, id, version, owner, data, updated_at, expires_at, deleted_at, \
             CASE WHEN $7::text IS NULL THEN 'null'::jsonb \
                  ELSE COALESCE(data #> string_to_array($7, '.'), 'null'::jsonb) END AS k \
             FROM state_records r WHERE org_id = $1 AND store = $2 AND collection = $3 \
             AND deleted_at IS NULL AND data IS NOT NULL AND (expires_at IS NULL OR expires_at > now()) \
             AND NOT EXISTS (SELECT 1 FROM unnest($4::text[], $5::text[], $6::jsonb[]) AS f(p, o, v) \
               WHERE NOT COALESCE(CASE f.o \
                 WHEN 'eq' THEN r.data #> string_to_array(f.p, '.') = f.v \
                 WHEN 'ne' THEN r.data #> string_to_array(f.p, '.') IS DISTINCT FROM f.v \
                 WHEN 'gt' THEN r.data #> string_to_array(f.p, '.') > f.v \
                 WHEN 'gte' THEN r.data #> string_to_array(f.p, '.') >= f.v \
                 WHEN 'lt' THEN r.data #> string_to_array(f.p, '.') < f.v \
                 WHEN 'lte' THEN r.data #> string_to_array(f.p, '.') <= f.v \
                 WHEN 'exists' THEN (r.data #> string_to_array(f.p, '.')) IS NOT NULL END, false)) "
        };
    }
    let sql = if descending {
        concat!(
            base!(),
            "AND ($8::jsonb IS NULL OR (CASE WHEN $7::text IS NULL THEN 'null'::jsonb \
             ELSE COALESCE(data #> string_to_array($7, '.'), 'null'::jsonb) END, r.id) < ($8, $9)) \
             ORDER BY k DESC, r.id DESC LIMIT $10"
        )
    } else {
        concat!(
            base!(),
            "AND ($8::jsonb IS NULL OR (CASE WHEN $7::text IS NULL THEN 'null'::jsonb \
             ELSE COALESCE(data #> string_to_array($7, '.'), 'null'::jsonb) END, r.id) > ($8, $9)) \
             ORDER BY k ASC, r.id ASC LIMIT $10"
        )
    };
    sqlx::query(sql)
        .bind(org)
        .bind(store)
        .bind(collection)
        .bind(&paths)
        .bind(&ops)
        .bind(&values)
        .bind(crate::jsonb::text_opt(sort).as_deref())
        .bind(after_key.as_deref())
        .bind(after.map(|(_, id)| id.to_owned()))
        .bind(limit)
        .fetch_all(conn)
        .await?
        .into_iter()
        .map(record_row)
        .collect()
}

/// Tombstones expired records under the system identity (sweeper).
pub async fn expire(conn: &mut PgConnection, limit: i64) -> Result<usize> {
    let due: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT org_id, store, collection, id FROM state_records \
         WHERE deleted_at IS NULL AND expires_at <= now() LIMIT $1 FOR UPDATE SKIP LOCKED",
    )
    .bind(limit)
    .fetch_all(&mut *conn)
    .await?;
    for (org, store, collection, id) in &due {
        let bytes: Option<i64> = sqlx::query_scalar(
            "UPDATE state_records SET version = version + 1, deleted_at = now(), \
             updated_at = now() WHERE org_id = $1 AND store = $2 AND collection = $3 AND id = $4 \
             RETURNING length(data::text)::bigint",
        )
        .bind(org)
        .bind(store)
        .bind(collection)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?;
        sqlx::query(
            "INSERT INTO state_versions (org_id, store, collection, id, version, data, op, actor) \
             SELECT org_id, store, collection, id, version, NULL, 'expire', 'system:expiry' \
             FROM state_records WHERE org_id = $1 AND store = $2 AND collection = $3 AND id = $4",
        )
        .bind(org)
        .bind(store)
        .bind(collection)
        .bind(id)
        .execute(&mut *conn)
        .await?;
        let (project, generation, version): (String, i64, i64) = sqlx::query_as(
            "UPDATE data_stores d SET record_count = record_count - 1, \
             live_bytes = GREATEST(0, live_bytes - $5) FROM state_records r \
             WHERE d.org_id = $1 AND d.name = $2 AND r.org_id = $1 AND r.store = $2 \
               AND r.collection = $3 AND r.id = $4 \
             RETURNING d.project, d.generation, r.version",
        )
        .bind(org)
        .bind(store)
        .bind(collection)
        .bind(id)
        .bind(bytes.unwrap_or(0))
        .fetch_one(&mut *conn)
        .await?;
        emit_change(
            conn,
            &Change {
                org,
                project: &project,
                generation,
                store,
                collection,
                id,
                version,
                op: "expire",
                actor: "system:expiry",
                hop: 0,
            },
            ulid::Ulid::generate().to_string(),
        )
        .await
        .map_err(|e| match e {
            WriteError::Store(s) => s,
            other => StoreError::InvalidValue {
                entity: "store change",
                value: other.to_string(),
            },
        })?;
    }
    Ok(due.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_patch_follows_rfc_7396() {
        let mut doc = json!({"a": "b", "c": {"d": "e", "f": "g"}});
        merge_patch(&mut doc, &json!({"a": "z", "c": {"f": null}}));
        assert_eq!(doc, json!({"a": "z", "c": {"d": "e"}}));
        let mut doc = json!({"a": [1, 2]});
        merge_patch(&mut doc, &json!({"a": [3]}));
        assert_eq!(doc, json!({"a": [3]}), "arrays replace as a unit");
    }

    #[test]
    fn disclosure_keeps_only_granted_fields_and_names_are_bounded() {
        let doc = json!({"price": 1, "notes": "private"});
        assert_eq!(
            disclose(&doc, Some(&["price".to_owned()])),
            json!({"price": 1})
        );
        assert_eq!(disclose(&doc, None), doc);
        assert!(valid_name("vendor-17"));
        assert!(!valid_name("a/b"));
        assert!(!valid_name(""));
        assert_eq!(depth(&json!({"a": {"b": [1]}})), 3);
    }

    #[test]
    fn counters_add_within_bounds_and_refuse_outside() {
        let mut doc = json!({"stock": {"left": 2}});
        assert_eq!(
            increment(&mut doc, "stock.left", -1, Some(0), None).unwrap(),
            1
        );
        assert_eq!(
            increment(&mut doc, "stock.left", -1, Some(0), None).unwrap(),
            0
        );
        assert!(matches!(
            increment(&mut doc, "stock.left", -1, Some(0), None),
            Err(WriteError::Bounds { value: -1, .. })
        ));
        assert_eq!(
            doc,
            json!({"stock": {"left": 0}}),
            "a refused step changes nothing"
        );
        assert_eq!(increment(&mut doc, "seen", 5, None, Some(5)).unwrap(), 5);
        assert!(increment(&mut doc, "seen", 1, None, Some(5)).is_err());
        let mut bad = json!({"n": "x"});
        assert!(increment(&mut bad, "n", 1, None, None).is_err());
    }

    #[test]
    fn documents_are_objects_within_limits() {
        assert!(check_document(&json!([1])).is_err());
        let mut deep = json!(1);
        for _ in 0..20 {
            deep = json!({"x": deep});
        }
        assert!(check_document(&deep).is_err());
        assert!(check_document(&json!({"big": "x".repeat(MAX_DOC_BYTES)})).is_err());
        assert!(check_document(&json!({"ok": true})).is_ok());
    }
}

// ---------------------------------------------------------------------------
// DocStore (#23)
// ---------------------------------------------------------------------------

/// Checks a transaction's read set: every `(document, key, version)` it read
/// (version 0 = it read an absent key) must still hold. Returns the stale
/// keys; the caller refuses the commit when any are (40001-style).
pub async fn stale_reads(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    reads: &[(String, String, i64)],
) -> Result<Vec<(String, String, i64, i64)>> {
    let docs: Vec<String> = reads.iter().map(|r| r.0.clone()).collect();
    let keys: Vec<String> = reads.iter().map(|r| r.1.clone()).collect();
    let versions: Vec<i64> = reads.iter().map(|r| r.2).collect();
    let rows: Vec<(String, String, i64, i64)> = sqlx::query_as(
        "SELECT r.d, r.k, r.v, COALESCE(s.version, 0) FROM unnest($3::text[], $4::text[], $5::bigint[]) \
         AS r(d, k, v) LEFT JOIN state_records s ON s.org_id = $1 AND s.store = $2 \
         AND s.collection = r.d AND s.id = r.k AND s.deleted_at IS NULL AND s.data IS NOT NULL \
         AND (s.expires_at IS NULL OR s.expires_at > now()) \
         WHERE COALESCE(s.version, 0) <> r.v FOR UPDATE OF s",
    )
    .bind(org)
    .bind(store)
    .bind(&docs)
    .bind(&keys)
    .bind(&versions)
    .fetch_all(conn)
    .await?;
    Ok(rows)
}

/// Every live key of one document, ordered.
pub async fn document(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    doc: &str,
) -> Result<Vec<Record>> {
    sqlx::query(
        "SELECT collection, id, version, owner, data, updated_at, expires_at, deleted_at \
         FROM state_records WHERE org_id = $1 AND store = $2 AND collection = $3 \
         AND deleted_at IS NULL AND data IS NOT NULL AND (expires_at IS NULL OR expires_at > now()) \
         ORDER BY id LIMIT 10000",
    )
    .bind(org)
    .bind(store)
    .bind(doc)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(record_row)
    .collect()
}

/// Forks `parent` into the new store `child` (already inserted): copies
/// the live keys, remembering each key's parent version as its base.
pub async fn fork_records(
    conn: &mut PgConnection,
    org: &str,
    parent: &str,
    child: &str,
    owner: &str,
) -> Result<u64> {
    let copied = sqlx::query(
        "INSERT INTO state_records (org_id, store, collection, id, version, owner, data, expires_at, \
         base_version) SELECT org_id, $3, collection, id, version, $4, data, expires_at, version \
         FROM state_records WHERE org_id = $1 AND store = $2 AND deleted_at IS NULL \
         AND data IS NOT NULL AND (expires_at IS NULL OR expires_at > now())",
    )
    .bind(org)
    .bind(parent)
    .bind(child)
    .bind(owner)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    sqlx::query(
        "UPDATE data_stores c SET fork_of = $2, record_count = p.record_count, \
         live_bytes = p.live_bytes FROM data_stores p \
         WHERE c.org_id = $1 AND c.name = $3 AND p.org_id = $1 AND p.name = $2",
    )
    .bind(org)
    .bind(parent)
    .bind(child)
    .execute(conn)
    .await?;
    Ok(copied)
}

/// One key a fork changed against its base.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DocChange {
    /// Document.
    pub doc: String,
    /// Key.
    pub key: String,
    /// The parent version the fork started from (`None`: added in the fork).
    pub base_version: Option<i64>,
    /// The fork's value (`None`: deleted in the fork).
    pub value: Option<Value>,
    /// The parent's version now (`None`: absent).
    pub parent_version: Option<i64>,
    /// The parent moved since the fork: merging this key would lose a write.
    pub conflict: bool,
}

/// The fork's changes against `parent`, with conflicts marked.
pub async fn diff(
    conn: &mut PgConnection,
    org: &str,
    fork: &str,
    parent: &str,
) -> Result<Vec<DocChange>> {
    let rows = sqlx::query(
        "SELECT f.collection, f.id, f.base_version, \
                CASE WHEN f.deleted_at IS NULL THEN f.data END AS value, \
                CASE WHEN p.deleted_at IS NULL AND p.data IS NOT NULL THEN p.version END AS parent_version \
         FROM state_records f LEFT JOIN state_records p ON p.org_id = f.org_id AND p.store = $3 \
              AND p.collection = f.collection AND p.id = f.id \
         WHERE f.org_id = $1 AND f.store = $2 \
           AND (f.base_version IS NULL OR f.version <> f.base_version) \
         ORDER BY f.collection, f.id LIMIT 10000",
    )
    .bind(org)
    .bind(fork)
    .bind(parent)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            let base_version: Option<i64> = row.try_get("base_version")?;
            let parent_version: Option<i64> = row.try_get("parent_version")?;
            Ok(DocChange {
                doc: row.try_get("collection")?,
                key: row.try_get("id")?,
                base_version,
                value: row.try_get("value")?,
                parent_version,
                conflict: parent_version != base_version,
            })
        })
        .collect()
}

/// After a merge, the fork's merged keys are based on the new parent
/// versions, so a second merge carries only later changes.
pub async fn rebase(
    conn: &mut PgConnection,
    org: &str,
    fork: &str,
    doc: &str,
    key: &str,
    parent_version: Option<i64>,
) -> Result<()> {
    sqlx::query(
        "UPDATE state_records SET base_version = $5, version = COALESCE($5, version) \
         WHERE org_id = $1 AND store = $2 AND collection = $3 AND id = $4",
    )
    .bind(org)
    .bind(fork)
    .bind(doc)
    .bind(key)
    .bind(parent_version)
    .execute(conn)
    .await?;
    Ok(())
}
