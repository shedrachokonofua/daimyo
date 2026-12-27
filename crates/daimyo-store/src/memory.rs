//! Queries over the memory tables (§11c.3).
//!
//! A store's current content lives in `memory_documents`, one row per
//! document, whose `current_version` allocates the next version number under
//! the row lock: two writers that race on one document get two versions rather
//! than one, which is what makes two mounts of one store safe.
//! `memory_versions` is the immutable history — a deletion records a tombstone
//! version — and the bodies live in the org bucket under
//! `memory/.versions/<store>/<sha256>`.
//!
//! A document's identity includes its namespace: empty for a `shared` mount,
//! `users/<person>` for a `perUser` one, the bare name `users/<person>/` files
//! use (§11c.2), so one store keeps several people's memories apart.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::Row;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

/// Origin value for a user-owned memory document.
pub const ORIGIN_USER: &str = "user";
/// Origin value for a system/agent-derived memory document.
pub const ORIGIN_DERIVED: &str = "derived";
/// Maps the columns every dream query selects into a [`DreamRow`].
///
/// `sqlx::query!` types each row privately, so the four dream queries share
/// this instead of a trait or a hand-written row struct.
macro_rules! dream_row {
    ($row:expr) => {{
        let row = $row;
        DreamRow {
            id: row.id,
            org_id: row.org_id,
            store: row.store,
            project: row.project,
            namespace: row.namespace,
            state: row.state,
            agent: row.agent,
            task_id: row.task_id,
            approval_id: row.approval_id,
            since: row.since,
            instructions: row.instructions,
            auto_apply: row.auto_apply,
            candidate: row.candidate,
            applied: row.applied,
            error: row.error,
            created_by: row.created_by,
            kind: row.kind,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
    }};
}

/// One memory store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreRow {
    /// The store's name, unique inside the org.
    pub name: String,
    /// The project the store belongs to.
    pub project: String,
    /// What the store is for.
    pub description: Option<String>,
    /// Whether changed documents are embedded and made searchable.
    pub search: bool,
    /// The store's own upkeep settings (§11c.3): `{}` takes the server's.
    pub upkeep: Value,
    /// The person the store belongs to, as `users/<person>/` files spell it
    /// (§11c.2); empty when the store is shared.
    pub owner: String,
    /// The principal that created the store.
    pub created_by: String,
    /// When the store was created.
    pub created_at: DateTime<Utc>,
}

/// A store to create.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewStore {
    /// The store's name.
    pub name: String,
    /// The project the store belongs to.
    pub project: String,
    /// What the store is for.
    pub description: Option<String>,
    /// Whether the store is searchable.
    pub search: bool,
    /// The store's own upkeep settings; `{}` takes the server's.
    pub upkeep: Value,
    /// The person the store belongs to; empty for a shared store.
    pub owner: String,
    /// The principal creating the store.
    pub created_by: String,
}

/// Creates a store. Returns whether it was created: a name the org already
/// has is left untouched, so the caller can answer `conflict` instead of
/// taking another project's store over.
pub async fn insert_store(conn: &mut PgConnection, org_id: &str, store: &NewStore) -> Result<bool> {
    let description = jsonb::text_opt(store.description.as_deref());
    let upkeep = jsonb::value(&store.upkeep)?;
    let inserted = sqlx::query_scalar!(
        r#"
        INSERT INTO memory_stores (org_id, name, project, description, search, upkeep, owner, created_by)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (org_id, name) DO NOTHING
        RETURNING name
        "#,
        org_id,
        store.name,
        store.project,
        description.as_deref(),
        store.search,
        upkeep.as_ref(),
        store.owner,
        store.created_by,
    )
    .fetch_optional(conn)
    .await?;
    Ok(inserted.is_some())
}

/// Creates a store on first use, keeping one that already exists (§11c.3).
///
/// A mount names a store and nothing else, so the first task that attaches it
/// decides its project; later agents attach the same store whatever they say
/// about it.
pub async fn ensure_store(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
    project: &str,
    created_by: &str,
) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO memory_stores (org_id, name, project, created_by)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (org_id, name) DO NOTHING
        "#,
        org_id,
        name,
        project,
        created_by,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// One store attached to a task or a session (SPEC-0004, §11c.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttachmentRow {
    /// The attached store's name.
    pub store: String,
    /// `read` or `write`.
    pub access: String,
    /// How the caller said to use the store in this workload.
    pub instructions: Option<String>,
    /// When it was attached.
    pub attached_at: DateTime<Utc>,
}

/// Records that the workload `kind`/`id` (`task` or `session`) holds `store`.
///
/// Attaching a store twice keeps one row with the later access and
/// instructions, so a retried create is the create.
pub async fn attach(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    id: &str,
    store: &str,
    access: &str,
    instructions: Option<&str>,
) -> Result<()> {
    let instructions = jsonb::text_opt(instructions);
    sqlx::query!(
        r#"
        INSERT INTO memory_attachments (org_id, workload_kind, workload_id, store, access, instructions)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (org_id, workload_kind, workload_id, store)
        DO UPDATE SET access = EXCLUDED.access, instructions = EXCLUDED.instructions
        "#,
        org_id,
        kind,
        id,
        store,
        access,
        instructions.as_deref(),
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// The stores the workload `kind`/`id` holds, by store name.
pub async fn attachments(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    id: &str,
) -> Result<Vec<AttachmentRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT store, access, instructions, attached_at
        FROM memory_attachments
        WHERE org_id = $1 AND workload_kind = $2 AND workload_id = $3
        ORDER BY store
        "#,
        org_id,
        kind,
        id,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| AttachmentRow {
            store: row.store,
            access: row.access,
            instructions: row.instructions,
            attached_at: row.attached_at,
        })
        .collect())
}

/// Reads one store.
pub async fn get_store(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
) -> Result<Option<StoreRow>> {
    let row = sqlx::query!(
        r#"
        SELECT name, project, description, search, upkeep, owner, created_by, created_at
        FROM memory_stores
        WHERE org_id = $1 AND name = $2
        "#,
        org_id,
        name,
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| StoreRow {
        name: row.name,
        project: row.project,
        description: row.description,
        search: row.search,
        upkeep: row.upkeep,
        owner: row.owner,
        created_by: row.created_by,
        created_at: row.created_at,
    }))
}

/// Lists stores, optionally of one project, after `cursor`, at most `limit`.
pub async fn list_stores(
    conn: &mut PgConnection,
    org_id: &str,
    project: Option<&str>,
    cursor: Option<&str>,
    limit: i64,
) -> Result<Vec<StoreRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT name, project, description, search, upkeep, owner, created_by, created_at
        FROM memory_stores
        WHERE org_id = $1
          AND ($2::text IS NULL OR project = $2)
          AND ($3::text IS NULL OR name > $3)
        ORDER BY name
        LIMIT $4
        "#,
        org_id,
        project,
        cursor,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| StoreRow {
            name: row.name,
            project: row.project,
            description: row.description,
            search: row.search,
            upkeep: row.upkeep,
            owner: row.owner,
            created_by: row.created_by,
            created_at: row.created_at,
        })
        .collect())
}

/// Sets a store's own upkeep settings. Returns whether the store exists.
pub async fn set_store_upkeep(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
    upkeep: &Value,
) -> Result<bool> {
    let upkeep = jsonb::value(upkeep)?;
    let updated = sqlx::query!(
        "UPDATE memory_stores SET upkeep = $3 WHERE org_id = $1 AND name = $2",
        org_id,
        name,
        upkeep.as_ref(),
    )
    .execute(conn)
    .await?;
    Ok(updated.rows_affected() > 0)
}

/// Every store of every org with its org, for the upkeep loop (§11c.3).
pub async fn list_all_stores(conn: &mut PgConnection) -> Result<Vec<(String, StoreRow)>> {
    let rows = sqlx::query!(
        r#"
        SELECT org_id, name, project, description, search, upkeep, owner, created_by, created_at
        FROM memory_stores
        ORDER BY org_id, name
        "#,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            (
                row.org_id,
                StoreRow {
                    name: row.name,
                    project: row.project,
                    description: row.description,
                    search: row.search,
                    upkeep: row.upkeep,
                    owner: row.owner,
                    created_by: row.created_by,
                    created_at: row.created_at,
                },
            )
        })
        .collect())
}

/// Who talked to `agents` of a project since `since`, and when each one's
/// last turn ended: the owner of a session's turns, or whoever started a task
/// outside a session (§11c.3). A turn that has not ended is not counted.
pub async fn conversation_ends(
    conn: &mut PgConnection,
    org_id: &str,
    project: &str,
    agents: &[String],
    since: DateTime<Utc>,
) -> Result<Vec<(String, DateTime<Utc>)>> {
    let rows = sqlx::query!(
        r#"
        SELECT COALESCE(s.owner, t.trigger->>'by') AS "who!", MAX(t.ended_at) AS "last!"
        FROM tasks t
        LEFT JOIN sessions s ON s.id = t.session_id
        WHERE t.org_id = $1 AND t.project = $2 AND t.agent = ANY($3)
          AND t.ended_at > $4
          AND COALESCE(s.owner, t.trigger->>'by') IS NOT NULL
        GROUP BY 1
        ORDER BY 1
        "#,
        org_id,
        project,
        agents,
        since,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(|row| (row.who, row.last)).collect())
}

/// Which finished turns feed a store's upkeep (`t` is the task; `$3` the
/// store, `$4` the agents whose spec lists it) — the attachment contract
/// (#24):
///
/// * a solo turn whose agent lists the store, or whose task or session holds
///   it through a **write** attachment with upkeep on: read mounts never
///   dream;
/// * a swarm member's turn only when the swarm opted the store into
///   upkeep, and only over accepted outcomes: the turn succeeded and a
///   board item the member did was accepted after the turn began — by the
///   owner, a reviewer member, the swarm's machine or a workflow, never by
///   the member itself (INV-BOARD-9). A member settling its own item
///   `done` is a claim, not a ruling, and feeds nothing.
macro_rules! dream_eligible {
    () => {
        "(( t.swarm_id IS NULL \
            AND (t.session_id IS NULL OR NOT EXISTS ( \
                 SELECT 1 FROM sessions s WHERE s.id = t.session_id AND s.swarm_id IS NOT NULL)) \
            AND (t.agent = ANY($4) OR EXISTS ( \
                 SELECT 1 FROM memory_attachments a \
                 WHERE a.org_id = t.org_id AND a.store = $3 AND a.access = 'write' AND a.upkeep \
                   AND ((a.workload_kind = 'session' AND a.workload_id = t.session_id) \
                     OR (a.workload_kind = 'task' AND a.workload_id = t.id))))) \
          OR ( t.state = 'succeeded' AND EXISTS ( \
                 SELECT 1 FROM sessions s \
                 JOIN swarm_memory_upkeep u ON u.org_id = s.org_id AND u.swarm_id = s.swarm_id \
                   AND u.store = $3 \
                 WHERE s.id = t.session_id AND EXISTS ( \
                   SELECT 1 FROM board_items b WHERE b.swarm_id = s.swarm_id \
                     AND b.assignee = s.swarm_alias AND b.accepted_by IS NOT NULL \
                     AND b.accepted_at >= t.created_at))))"
    };
}

/// Opts a swarm's member turns into a memory store's upkeep (#24).
pub async fn set_swarm_upkeep(
    conn: &mut PgConnection,
    org_id: &str,
    swarm_id: &str,
    store: &str,
    on: bool,
) -> Result<()> {
    if on {
        sqlx::query(
            "INSERT INTO swarm_memory_upkeep (org_id, swarm_id, store) VALUES ($1, $2, $3) \
             ON CONFLICT DO NOTHING",
        )
    } else {
        sqlx::query(
            "DELETE FROM swarm_memory_upkeep WHERE org_id = $1 AND swarm_id = $2 AND store = $3",
        )
    }
    .bind(org_id)
    .bind(swarm_id)
    .bind(store)
    .execute(conn)
    .await?;
    Ok(())
}

/// Turns a memory attachment's upkeep on or off (#24).
pub async fn set_attachment_upkeep(
    conn: &mut PgConnection,
    org_id: &str,
    workload_kind: &str,
    workload_id: &str,
    store: &str,
    upkeep: bool,
) -> Result<bool> {
    Ok(sqlx::query(
        "UPDATE memory_attachments SET upkeep = $5 WHERE org_id = $1 AND workload_kind = $2 \
         AND workload_id = $3 AND store = $4",
    )
    .bind(org_id)
    .bind(workload_kind)
    .bind(workload_id)
    .bind(store)
    .bind(upkeep)
    .execute(conn)
    .await?
    .rows_affected()
        == 1)
}

/// When the last finished turn of a store's conversations ended, since
/// `since` (SPEC-0004). A turn belongs to a store when its task or its
/// session attached the store, or when its agent is one of `agents`, those
/// whose spec lists the store for every workload.
pub async fn store_conversation_end(
    conn: &mut PgConnection,
    org_id: &str,
    project: &str,
    store: &str,
    agents: &[String],
    since: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>> {
    let last: Option<DateTime<Utc>> = sqlx::query_scalar(concat!(
        "SELECT MAX(t.ended_at) FROM tasks t WHERE t.org_id = $1 AND t.project = $2 \
         AND t.ended_at > $5 AND ",
        dream_eligible!()
    ))
    .bind(org_id)
    .bind(project)
    .bind(store)
    .bind(agents)
    .bind(since)
    .fetch_one(conn)
    .await?;
    Ok(last)
}

/// The finished turns of a store's conversations (SPEC-0004), as
/// [`store_conversation_end`] counts them, ended at or after `since`.
pub async fn store_turns(
    conn: &mut PgConnection,
    org_id: &str,
    project: &str,
    store: &str,
    agents: &[String],
    since: Option<DateTime<Utc>>,
) -> Result<Vec<DreamTurn>> {
    let rows = sqlx::query(concat!(
        "SELECT t.id, t.agent, t.session_id, t.input, COALESCE(t.trigger->>'by', '') AS by, \
                t.created_at, t.ended_at \
         FROM tasks t WHERE t.org_id = $1 AND t.project = $2 AND t.ended_at IS NOT NULL \
         AND ($5::timestamptz IS NULL OR t.ended_at >= $5) AND ",
        dream_eligible!()
    ))
    .bind(org_id)
    .bind(project)
    .bind(store)
    .bind(agents)
    .bind(since)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            use sqlx::Row;
            Ok(DreamTurn {
                task_id: row.try_get("id")?,
                agent: row.try_get("agent")?,
                session_id: row.try_get("session_id")?,
                by: row.try_get("by")?,
                input: row.try_get("input")?,
                created_at: row.try_get("created_at")?,
                ended_at: row.try_get("ended_at")?,
            })
        })
        .collect()
}

/// The agents of a project with a task or a session that attached one of
/// `stores` (SPEC-0004).
pub async fn attached_agents(
    conn: &mut PgConnection,
    org_id: &str,
    project: &str,
    stores: &[String],
) -> Result<Vec<String>> {
    let agents = sqlx::query_scalar!(
        r#"
        SELECT s.agent AS "agent!"
        FROM memory_attachments a
        JOIN sessions s ON a.workload_kind = 'session' AND s.id = a.workload_id
        WHERE a.org_id = $1 AND a.store = ANY($3) AND s.org_id = $1 AND s.project = $2
        UNION
        SELECT t.agent AS "agent!"
        FROM memory_attachments a
        JOIN tasks t ON a.workload_kind = 'task' AND t.id = a.workload_id
        WHERE a.org_id = $1 AND a.store = ANY($3) AND t.org_id = $1 AND t.project = $2
        "#,
        org_id,
        project,
        stores,
    )
    .fetch_all(conn)
    .await?;
    Ok(agents)
}

/// One per-user namespace of a store, as the split finds it (SPEC-0004 §4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserNamespace {
    /// The store the namespace is in.
    pub store: String,
    /// The namespace, `users/<person>`.
    pub namespace: String,
    /// How many live documents it holds.
    pub documents: i64,
}

/// The per-user namespaces an org's stores still hold (SPEC-0004 §4), by
/// store and namespace.
pub async fn list_user_namespaces(
    conn: &mut PgConnection,
    org_id: &str,
) -> Result<Vec<UserNamespace>> {
    let rows = sqlx::query!(
        r#"
        SELECT store, namespace, COUNT(*) FILTER (WHERE NOT deleted) AS "documents!"
        FROM memory_documents
        WHERE org_id = $1 AND namespace LIKE 'users/%'
        GROUP BY store, namespace
        ORDER BY store, namespace
        "#,
        org_id,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| UserNamespace {
            store: row.store,
            namespace: row.namespace,
            documents: row.documents,
        })
        .collect())
}

/// The objects a namespace's rows name: each live document's path with the
/// content hash of its current version, and the content hashes of every
/// version body the namespace ever wrote.
pub async fn namespace_objects(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
) -> Result<(Vec<(String, String)>, Vec<String>)> {
    let live = sqlx::query!(
        r#"
        SELECT path, sha256 AS "sha256!" FROM memory_documents
        WHERE org_id = $1 AND store = $2 AND namespace = $3
          AND NOT deleted AND sha256 IS NOT NULL
        ORDER BY path
        "#,
        org_id,
        store,
        namespace,
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|row| (row.path, row.sha256))
    .collect();
    let bodies = sqlx::query_scalar!(
        r#"
        SELECT DISTINCT sha256 AS "sha256!" FROM memory_versions
        WHERE org_id = $1 AND store = $2 AND namespace = $3 AND sha256 IS NOT NULL
        ORDER BY 1
        "#,
        org_id,
        store,
        namespace,
    )
    .fetch_all(conn)
    .await?;
    Ok((live, bodies))
}

/// Moves every row of `namespace` of `store` into the top level of
/// `new_store` (SPEC-0004 §4): documents, versions, search chunks and the
/// record of its dreams. Returns how many documents moved.
pub async fn move_namespace(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    new_store: &str,
) -> Result<u64> {
    let moved = sqlx::query!(
        "UPDATE memory_documents SET store = $4, namespace = '' WHERE org_id = $1 AND store = $2 AND namespace = $3",
        org_id,
        store,
        namespace,
        new_store,
    )
    .execute(&mut *conn)
    .await?
    .rows_affected();
    sqlx::query!(
        "UPDATE memory_versions SET store = $4, namespace = '' WHERE org_id = $1 AND store = $2 AND namespace = $3",
        org_id,
        store,
        namespace,
        new_store,
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "UPDATE memory_chunks SET store = $4, namespace = '' WHERE org_id = $1 AND store = $2 AND namespace = $3",
        org_id,
        store,
        namespace,
        new_store,
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "UPDATE memory_dreams SET store = $4, namespace = '' WHERE org_id = $1 AND store = $2 AND namespace = $3",
        org_id,
        store,
        namespace,
        new_store,
    )
    .execute(conn)
    .await?;
    Ok(moved)
}

/// The agents that ever had a revision mounting `store` per caller, each with
/// whether any such revision could write it (SPEC-0004 §4). The compiled
/// revisions are asked, not the agents' current specs: a spec may already
/// have dropped the mount by the time the split runs.
pub async fn per_user_agents(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
) -> Result<Vec<(String, bool)>> {
    let rows = sqlx::query!(
        r#"
        SELECT r.agent AS "agent!",
               bool_or(COALESCE(m->>'access', 'write') = 'write') AS "write!"
        FROM revisions r
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE WHEN jsonb_typeof(r.compiled->'memory') = 'array'
                 THEN r.compiled->'memory' ELSE '[]'::jsonb END
        ) AS m
        WHERE r.org_id = $1 AND m->>'store' = $2 AND m->>'scope' = 'perUser'
        GROUP BY r.agent
        ORDER BY r.agent
        "#,
        org_id,
        store,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(|row| (row.agent, row.write)).collect())
}

/// Records that the past sessions and tasks of `agent` that `owners` had
/// held `new_store` (SPEC-0004 §4): a session they own, or a task outside a
/// session they started. Without it a split store's dreams and recall would
/// lose every conversation from before the split. Returns how many
/// workloads were recorded.
pub async fn backfill_attachments(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
    owners: &[String],
    new_store: &str,
    access: &str,
) -> Result<u64> {
    let sessions = sqlx::query!(
        r#"
        INSERT INTO memory_attachments (org_id, workload_kind, workload_id, store, access, attached_at)
        SELECT s.org_id, 'session', s.id, $4, $5, s.created_at
        FROM sessions s
        WHERE s.org_id = $1 AND s.agent = $2 AND s.owner = ANY($3)
        ON CONFLICT (org_id, workload_kind, workload_id, store) DO NOTHING
        "#,
        org_id,
        agent,
        owners,
        new_store,
        access,
    )
    .execute(&mut *conn)
    .await?
    .rows_affected();
    let tasks = sqlx::query!(
        r#"
        INSERT INTO memory_attachments (org_id, workload_kind, workload_id, store, access, attached_at)
        SELECT t.org_id, 'task', t.id, $4, $5, t.created_at
        FROM tasks t
        WHERE t.org_id = $1 AND t.agent = $2 AND t.session_id IS NULL
          AND t.trigger->>'by' = ANY($3)
        ON CONFLICT (org_id, workload_kind, workload_id, store) DO NOTHING
        "#,
        org_id,
        agent,
        owners,
        new_store,
        access,
    )
    .execute(conn)
    .await?
    .rows_affected();
    Ok(sessions + tasks)
}

/// One dream of a namespace as the upkeep loop weighs it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DreamSince {
    /// `dream` or `observation`.
    pub kind: String,
    /// Its state.
    pub state: String,
    /// When it was started.
    pub created_at: DateTime<Utc>,
}

/// The dreams and observations of one namespace of a store created at or
/// after `since`, newest first.
pub async fn dreams_since(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    since: DateTime<Utc>,
) -> Result<Vec<DreamSince>> {
    let rows = sqlx::query!(
        r#"
        SELECT kind, state, created_at
        FROM memory_dreams
        WHERE org_id = $1 AND store = $2 AND namespace = $3 AND created_at >= $4
        ORDER BY created_at DESC
        "#,
        org_id,
        store,
        namespace,
        since,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| DreamSince {
            kind: row.kind,
            state: row.state,
            created_at: row.created_at,
        })
        .collect())
}

/// When the newest applied run of one namespace of a store was started:
/// of `kind` when one is named, else of either kind. `None` when none was
/// applied.
pub async fn last_applied_dream(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    kind: Option<&str>,
) -> Result<Option<DateTime<Utc>>> {
    let at = sqlx::query_scalar!(
        r#"
        SELECT MAX(created_at)
        FROM memory_dreams
        WHERE org_id = $1 AND store = $2 AND namespace = $3 AND state = 'applied'
          AND ($4::text IS NULL OR kind = $4)
        "#,
        org_id,
        store,
        namespace,
        kind,
    )
    .fetch_one(conn)
    .await?;
    Ok(at)
}

/// Deletes a store and every row of its documents, versions, chunks and
/// dreams. Returns whether the store existed. The version bodies go with the
/// objects the caller deletes.
pub async fn delete_store(conn: &mut PgConnection, org_id: &str, name: &str) -> Result<bool> {
    sqlx::query!(
        "DELETE FROM memory_chunks WHERE org_id = $1 AND store = $2",
        org_id,
        name,
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM memory_versions WHERE org_id = $1 AND store = $2",
        org_id,
        name,
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM memory_documents WHERE org_id = $1 AND store = $2",
        org_id,
        name,
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM memory_dreams WHERE org_id = $1 AND store = $2",
        org_id,
        name,
    )
    .execute(&mut *conn)
    .await?;
    let removed = sqlx::query_scalar!(
        "DELETE FROM memory_stores WHERE org_id = $1 AND name = $2 RETURNING name",
        org_id,
        name,
    )
    .fetch_optional(&mut *conn)
    .await?;
    Ok(removed.is_some())
}

/// Lists `(namespace, path, current_version)` for all documents in a store
/// that have been indexed (`indexed_version > 0`) or are currently live, so an
/// external search backend can remove them before the store is deleted.
pub async fn list_store_doc_keys(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
) -> Result<Vec<(String, String, i64)>> {
    let rows = sqlx::query(
        r#"
        SELECT namespace, path, current_version
        FROM memory_documents
        WHERE org_id = $1 AND store = $2
          AND (NOT deleted OR indexed_version > 0)
        ORDER BY namespace, path
        "#,
    )
    .bind(org_id)
    .bind(store)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok((
                row.try_get::<String, _>("namespace")?,
                row.try_get::<String, _>("path")?,
                row.try_get::<i64, _>("current_version")?,
            ))
        })
        .collect()
}

/// How many live documents a store holds, across every namespace (§17).
pub async fn count_documents(conn: &mut PgConnection, org_id: &str, store: &str) -> Result<i64> {
    let count = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*)::bigint AS "count!"
        FROM memory_documents
        WHERE org_id = $1 AND store = $2 AND NOT deleted
        "#,
        org_id,
        store,
    )
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// One document's current state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentRow {
    /// The document's path inside the store.
    pub path: String,
    /// The namespace it lives in.
    pub namespace: String,
    /// The newest version's number.
    pub current_version: i64,
    /// The newest version's content hash; `None` on a tombstone.
    pub sha256: Option<String>,
    /// The newest version's size in bytes.
    pub size_bytes: i64,
    /// Whether the document is deleted.
    pub deleted: bool,
    /// Who owns this document's authorship: `"user"` or `"derived"`.
    pub origin: String,
    /// The principal that wrote the newest version.
    pub author: String,
    /// The task that wrote the newest version, when a task did.
    pub task_id: Option<String>,
    /// The session turn that wrote the newest version, when a session did.
    pub session_id: Option<String>,
    /// The version the search index covers.
    pub indexed_version: i64,
    /// When the newest version was written.
    pub updated_at: DateTime<Utc>,
    /// When the document first appeared.
    pub created_at: DateTime<Utc>,
}

/// Reads one document, deleted or not.
pub async fn get_document(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    path: &str,
) -> Result<Option<DocumentRow>> {
    let row = sqlx::query(
        r#"
        SELECT path, namespace, current_version, sha256, size_bytes, deleted,
               origin, indexed_version, updated_at, created_at, author, task_id, session_id
        FROM memory_documents
        WHERE org_id = $1 AND store = $2 AND namespace = $3 AND path = $4
        "#,
    )
    .bind(org_id)
    .bind(store)
    .bind(namespace)
    .bind(path)
    .fetch_optional(conn)
    .await?;
    row.map(|row| {
        Ok(DocumentRow {
            path: row.try_get("path")?,
            namespace: row.try_get("namespace")?,
            current_version: row.try_get("current_version")?,
            sha256: row.try_get("sha256")?,
            size_bytes: row.try_get("size_bytes")?,
            deleted: row.try_get("deleted")?,
            origin: row.try_get("origin")?,
            author: row.try_get("author")?,
            task_id: row.try_get("task_id")?,
            session_id: row.try_get("session_id")?,
            indexed_version: row.try_get("indexed_version")?,
            updated_at: row.try_get("updated_at")?,
            created_at: row.try_get("created_at")?,
        })
    })
    .transpose()
}

/// Lists a namespace's live documents whose path starts with `path_prefix`,
/// after `cursor`, at most `limit`, by path.
///
/// A listing by `depth` folds the deeper paths into their directories, which
/// the engine does over these rows: a store holds at most 10 000 documents
/// (§17), so a namespace's paths are cheap to page through.
pub async fn list_documents(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    path_prefix: &str,
    cursor: Option<&str>,
    limit: i64,
) -> Result<Vec<DocumentRow>> {
    let prefix = format!("{path_prefix}%");
    let rows = sqlx::query(
        r#"
        SELECT path, namespace, current_version, sha256, size_bytes, deleted,
               origin, indexed_version, updated_at, created_at, author, task_id, session_id
        FROM memory_documents
        WHERE org_id = $1 AND store = $2 AND namespace = $3 AND path LIKE $4
          AND NOT deleted
          AND ($5::text IS NULL OR path > $5)
        ORDER BY path
        LIMIT $6
        "#,
    )
    .bind(org_id)
    .bind(store)
    .bind(namespace)
    .bind(prefix)
    .bind(cursor)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(DocumentRow {
                path: row.try_get("path")?,
                namespace: row.try_get("namespace")?,
                current_version: row.try_get("current_version")?,
                sha256: row.try_get("sha256")?,
                size_bytes: row.try_get("size_bytes")?,
                deleted: row.try_get("deleted")?,
                origin: row.try_get("origin")?,
                author: row.try_get("author")?,
                task_id: row.try_get("task_id")?,
                session_id: row.try_get("session_id")?,
                indexed_version: row.try_get("indexed_version")?,
                updated_at: row.try_get("updated_at")?,
                created_at: row.try_get("created_at")?,
            })
        })
        .collect()
}

/// Returns `path -> origin` (`"user"` | `"derived"`) for every live document in
/// one namespace of `store`.
pub async fn list_document_origins(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
) -> Result<HashMap<String, String>> {
    let rows = sqlx::query(
        r#"
        SELECT path, origin
        FROM memory_documents
        WHERE org_id = $1 AND store = $2 AND namespace = $3 AND NOT deleted
        "#,
    )
    .bind(org_id)
    .bind(store)
    .bind(namespace)
    .fetch_all(conn)
    .await?;
    let mut map = HashMap::with_capacity(rows.len());
    for row in rows {
        let path: String = row.try_get("path")?;
        let origin: String = row.try_get("origin")?;
        map.insert(path, origin);
    }
    Ok(map)
}

/// One live document a mount fetches: its path, hash, size and when its
/// current version was written (§11c.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestEntry {
    /// The document's path inside the store.
    pub path: String,
    /// The current version's content hash.
    pub sha256: String,
    /// The current version's size in bytes.
    pub size_bytes: i64,
    /// When the current version was written.
    pub updated_at: DateTime<Utc>,
}

/// A namespace's live documents, by path (§11c.3 mount fetch and baseline).
pub async fn manifest(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
) -> Result<Vec<ManifestEntry>> {
    let rows = sqlx::query!(
        r#"
        SELECT path, sha256, size_bytes, updated_at
        FROM memory_documents
        WHERE org_id = $1 AND store = $2 AND namespace = $3 AND NOT deleted
        ORDER BY path
        "#,
        org_id,
        store,
        namespace,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            Some(ManifestEntry {
                path: row.path,
                sha256: row.sha256?,
                size_bytes: row.size_bytes,
                updated_at: row.updated_at,
            })
        })
        .collect())
}

/// One immutable version of a document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionRow {
    /// The document's path.
    pub path: String,
    /// The namespace it lives in.
    pub namespace: String,
    /// The version number, counting from 1.
    pub version: i64,
    /// The body's hash; `None` on a deletion tombstone.
    pub sha256: Option<String>,
    /// The body's size in bytes.
    pub size_bytes: i64,
    /// Whether this version deletes the document.
    pub deleted: bool,
    /// The task that wrote it, when a task did.
    pub task_id: Option<String>,
    /// The session turn that wrote it, when a session did.
    pub session_id: Option<String>,
    /// The principal that wrote it.
    pub author: String,
    /// When it was written.
    pub created_at: DateTime<Utc>,
}

/// A version to record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewVersion {
    /// The document's path.
    pub path: String,
    /// The namespace it lives in.
    pub namespace: String,
    /// The body's hash; `None` records a deletion.
    pub sha256: Option<String>,
    /// The body's size in bytes.
    pub size_bytes: i64,
    /// Whether this version deletes the document.
    pub deleted: bool,
    /// The task writing it.
    pub task_id: Option<String>,
    /// The session turn writing it.
    pub session_id: Option<String>,
    /// The principal writing it.
    pub author: String,
}

/// Records a new version of a document and makes it the document's current
/// one, in a single statement (§11c.3).
///
/// Uses `"derived"` as the write's origin (preserving sticky `"user"` origin on
/// existing live documents). Call [`put_version_with_origin`] when the caller
/// knows the explicit origin (e.g. a user write or frontmatter `origin: user`).
pub async fn put_version(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    version: &NewVersion,
) -> Result<VersionRow> {
    put_version_with_origin(conn, org_id, store, version, ORIGIN_DERIVED, false).await
}

/// Records a new version of a document with explicit `origin` (`"user"` or
/// `"derived"`).
///
/// A live document with `origin = 'user'` keeps its `'user'` origin across
/// subsequent updates unless explicitly deleted with `reset_origin_on_delete =
/// true` (e.g. a human deleting their own document).
pub async fn put_version_with_origin(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    version: &NewVersion,
    origin: &str,
    reset_origin_on_delete: bool,
) -> Result<VersionRow> {
    let normalized_origin = if origin == ORIGIN_USER {
        ORIGIN_USER
    } else {
        ORIGIN_DERIVED
    };
    let row = sqlx::query(
        r#"
        WITH document AS (
            INSERT INTO memory_documents
                (org_id, store, namespace, path, current_version, sha256, size_bytes, deleted,
                 author, task_id, session_id, origin)
            VALUES ($1, $2, $3, $4, 1, $5, $6, $7, $10, $8, $9, $11)
            ON CONFLICT (org_id, store, namespace, path) DO UPDATE
            SET current_version = memory_documents.current_version + 1,
                sha256 = EXCLUDED.sha256,
                size_bytes = EXCLUDED.size_bytes,
                deleted = EXCLUDED.deleted,
                author = EXCLUDED.author,
                task_id = EXCLUDED.task_id,
                session_id = EXCLUDED.session_id,
                origin = CASE
                    WHEN EXCLUDED.deleted AND $12 THEN 'derived'
                    WHEN memory_documents.origin = 'user' AND NOT memory_documents.deleted THEN 'user'
                    ELSE EXCLUDED.origin
                END,
                updated_at = now()
            RETURNING current_version
        )
        INSERT INTO memory_versions
            (org_id, store, namespace, path, version, sha256, size_bytes, deleted,
             task_id, session_id, author)
        SELECT $1, $2, $3, $4, document.current_version, $5, $6, $7, $8, $9, $10
        FROM document
        RETURNING version, sha256, size_bytes, deleted, task_id, session_id, author, created_at
        "#,
    )
    .bind(org_id)
    .bind(store)
    .bind(&version.namespace)
    .bind(&version.path)
    .bind(&version.sha256)
    .bind(version.size_bytes)
    .bind(version.deleted)
    .bind(&version.task_id)
    .bind(&version.session_id)
    .bind(&version.author)
    .bind(normalized_origin)
    .bind(reset_origin_on_delete)
    .fetch_one(conn)
    .await?;
    Ok(VersionRow {
        path: version.path.clone(),
        namespace: version.namespace.clone(),
        version: row.try_get("version")?,
        sha256: row.try_get("sha256")?,
        size_bytes: row.try_get("size_bytes")?,
        deleted: row.try_get("deleted")?,
        task_id: row.try_get("task_id")?,
        session_id: row.try_get("session_id")?,
        author: row.try_get("author")?,
        created_at: row.try_get("created_at")?,
    })
}

/// Reads one version.
pub async fn get_version(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    path: &str,
    version: i64,
) -> Result<Option<VersionRow>> {
    let row = sqlx::query!(
        r#"
        SELECT version, sha256, size_bytes, deleted, task_id, session_id, author, created_at
        FROM memory_versions
        WHERE org_id = $1 AND store = $2 AND namespace = $3 AND path = $4 AND version = $5
        "#,
        org_id,
        store,
        namespace,
        path,
        version,
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| VersionRow {
        path: path.to_owned(),
        namespace: namespace.to_owned(),
        version: row.version,
        sha256: row.sha256,
        size_bytes: row.size_bytes,
        deleted: row.deleted,
        task_id: row.task_id,
        session_id: row.session_id,
        author: row.author,
        created_at: row.created_at,
    }))
}

/// Where a version listing pages from: the row after the last one returned.
#[derive(Clone, Debug, PartialEq)]
pub struct VersionCursor {
    /// The last row's write time.
    pub created_at: DateTime<Utc>,
    /// The last row's document path.
    pub path: String,
    /// The last row's version number.
    pub version: i64,
    /// The last row's namespace.
    pub namespace: String,
}

/// Lists versions, newest first: one document when `path` is given, otherwise
/// every document under `path_prefix`, at most `limit` after `cursor`.
#[allow(clippy::too_many_arguments)]
pub async fn list_versions(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    path: Option<&str>,
    path_prefix: &str,
    cursor: Option<VersionCursor>,
    limit: i64,
) -> Result<Vec<VersionRow>> {
    let prefix = format!("{path_prefix}%");
    let (cursor_at, cursor_path, cursor_version) = match &cursor {
        Some(cursor) => (
            Some(cursor.created_at),
            Some(cursor.path.as_str()),
            Some(cursor.version),
        ),
        None => (None, None, None),
    };
    let rows = sqlx::query!(
        r#"
        SELECT path, namespace, version, sha256, size_bytes, deleted,
               task_id, session_id, author, created_at
        FROM memory_versions
        WHERE org_id = $1 AND store = $2 AND namespace = $3
          AND ($4::text IS NULL OR path = $4)
          AND path LIKE $5
          AND ($6::timestamptz IS NULL
               OR (created_at, path, version) < ($6, $7::text, $8::bigint))
        ORDER BY created_at DESC, path DESC, version DESC
        LIMIT $9
        "#,
        org_id,
        store,
        namespace,
        path,
        prefix,
        cursor_at,
        cursor_path,
        cursor_version,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| VersionRow {
            path: row.path,
            namespace: row.namespace,
            version: row.version,
            sha256: row.sha256,
            size_bytes: row.size_bytes,
            deleted: row.deleted,
            task_id: row.task_id,
            session_id: row.session_id,
            author: row.author,
            created_at: row.created_at,
        })
        .collect())
}

/// One chunk to index: its text and, when the embedder answered, its vector.
#[derive(Clone, Debug, PartialEq)]
pub struct Chunk {
    /// The chunk's text.
    pub content: String,
    /// The chunk's embedding; empty when the embedder was unavailable, which
    /// leaves the chunk searchable by full text alone.
    pub embedding: Vec<f32>,
}

/// Replaces a document's chunks with the ones given (§11c.3 search).
pub async fn replace_chunks(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    path: &str,
    version: i64,
    chunks: Vec<Chunk>,
) -> Result<()> {
    sqlx::query!(
        "DELETE FROM memory_chunks WHERE org_id = $1 AND store = $2 AND namespace = $3 AND path = $4",
        org_id,
        store,
        namespace,
        path,
    )
    .execute(&mut *conn)
    .await?;
    for (index, chunk) in chunks.into_iter().enumerate() {
        let content = jsonb::text(&chunk.content);
        sqlx::query!(
            r#"
            INSERT INTO memory_chunks
                (org_id, store, namespace, path, chunk, version, content, embedding)
            VALUES ($1, $2, $3, $4, $5, $6, $7, NULLIF($8::real[], '{}'::real[])::vector)
            "#,
            org_id,
            store,
            namespace,
            path,
            index as i32,
            version,
            content.as_ref(),
            &chunk.embedding,
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Removes a document's chunks. Returns how many went.
pub async fn delete_chunks(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    path: &str,
) -> Result<u64> {
    let removed = sqlx::query!(
        "DELETE FROM memory_chunks WHERE org_id = $1 AND store = $2 AND namespace = $3 AND path = $4",
        org_id,
        store,
        namespace,
        path,
    )
    .execute(conn)
    .await?;
    Ok(removed.rows_affected())
}

/// A document whose search index lags its content, in a searchable store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unindexed {
    /// The org the document belongs to.
    pub org_id: String,
    /// Its store.
    pub store: String,
    /// Its namespace.
    pub namespace: String,
    /// Its path.
    pub path: String,
    /// The version the index must catch up to.
    pub current_version: i64,
    /// Whether the document is deleted, so its chunks go.
    pub deleted: bool,
}

/// Documents the indexer owes, across every org, oldest change first.
///
/// A live document is owed while its chunks lag its current version. A
/// deleted one is owed while it still has chunks, which `indexed_version`
/// above zero says: the indexer removes them and sets it to zero, and the
/// tombstone leaves the queue. Until 2026-11-24 a tombstone was owed for
/// good, and once a store had as many as one batch holds, the batch held
/// nothing else and no document of any store was indexed again.
///
/// The engine role bypasses row-level security, so this filters nothing by
/// org: one loop indexes every searchable store (§6.5).
pub async fn list_unindexed(conn: &mut PgConnection, limit: i64) -> Result<Vec<Unindexed>> {
    let rows = sqlx::query!(
        r#"
        SELECT d.org_id AS "org_id!", d.store AS "store!", d.namespace AS "namespace!",
               d.path AS "path!", d.current_version AS "current_version!", d.deleted AS "deleted!"
        FROM memory_documents d
        JOIN memory_stores s ON s.org_id = d.org_id AND s.name = d.store
        WHERE s.search
          AND ((NOT d.deleted AND d.indexed_version < d.current_version)
               OR (d.deleted AND d.indexed_version > 0))
        ORDER BY d.updated_at
        LIMIT $1
        "#,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| Unindexed {
            org_id: row.org_id,
            store: row.store,
            namespace: row.namespace,
            path: row.path,
            current_version: row.current_version,
            deleted: row.deleted,
        })
        .collect())
}

/// Records the version a document's chunks now cover.
pub async fn set_indexed(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    path: &str,
    version: i64,
) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE memory_documents
        SET indexed_version = $5
        WHERE org_id = $1 AND store = $2 AND namespace = $3 AND path = $4
        "#,
        org_id,
        store,
        namespace,
        path,
        version,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// One full-text hit: a chunk ranked by the rarity of the query's words it
/// holds, with a snippet.
#[derive(Clone, Debug, PartialEq)]
pub struct LexicalHit {
    /// The document's path.
    pub path: String,
    /// The chunk's index inside the document.
    pub chunk: i32,
    /// The document version the chunk covers.
    pub version: i64,
    /// The full-text rank.
    pub rank: f64,
    /// The highlighted snippet.
    pub snippet: String,
    /// The chunk's text, for a reranker to read.
    pub content: String,
}

/// The full-text pass of a hybrid search (§11c.3).
///
/// A search is put as a question as often as a list of words, so a chunk
/// matches when it holds any word of the query (stemmed, stop words dropped)
/// and is scored by the sum of the inverse document frequency of the query's
/// words it holds, among the chunks the search may read; a chunk that holds
/// them all still scores highest. Equal scores go to the chunk that holds the
/// words more often and closer together.
///
/// Until 2026-11-24 the query was `websearch_to_tsquery`, which requires
/// every word: of 168 questions about one person's 84 chunks it matched no
/// chunk at all for 150, so the search ran on its vector pass alone.
pub async fn search_lexical(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    path_prefix: &str,
    query: &str,
    limit: i64,
) -> Result<Vec<LexicalHit>> {
    let prefix = format!("{path_prefix}%");
    let rows = sqlx::query!(
        r#"
        WITH terms AS MATERIALIZED (
            SELECT lexeme AS term FROM unnest(to_tsvector('english', $5))
        ),
        scope AS MATERIALIZED (
            SELECT path, chunk, version, tsv, content
            FROM memory_chunks
            WHERE org_id = $1 AND store = $2 AND namespace = $3 AND path LIKE $4
        ),
        total AS MATERIALIZED (SELECT count(*)::float8 AS n FROM scope),
        matched AS MATERIALIZED (
            SELECT s.path, s.chunk, t.term
            FROM terms t
            JOIN scope s ON s.tsv @@ quote_literal(t.term)::tsquery
        ),
        weight AS MATERIALIZED (
            SELECT m.term,
                   ln(1 + (total.n - count(*)::float8 + 0.5) / (count(*)::float8 + 0.5)) AS idf
            FROM matched m, total
            GROUP BY m.term, total.n
        ),
        scored AS MATERIALIZED (
            SELECT m.path, m.chunk, sum(w.idf)::float8 AS score
            FROM matched m
            JOIN weight w USING (term)
            GROUP BY m.path, m.chunk
        ),
        every AS MATERIALIZED (
            SELECT string_agg(quote_literal(term), ' | ')::tsquery AS query FROM terms
        )
        SELECT s.path AS "path!", s.chunk AS "chunk!", s.version AS "version!",
               x.score AS "rank!",
               ts_headline('english', s.content, every.query,
                           'MaxFragments=2,MinWords=8,MaxWords=30') AS "snippet!",
               s.content AS "content!"
        FROM scored x
        JOIN scope s USING (path, chunk)
        CROSS JOIN every
        ORDER BY x.score DESC, ts_rank_cd(s.tsv, every.query) DESC, s.path, s.chunk
        LIMIT $6
        "#,
        org_id,
        store,
        namespace,
        prefix,
        query,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| LexicalHit {
            path: row.path,
            chunk: row.chunk,
            version: row.version,
            rank: row.rank,
            snippet: row.snippet,
            content: row.content,
        })
        .collect())
}

/// One vector hit: a chunk ranked by cosine similarity.
#[derive(Clone, Debug, PartialEq)]
pub struct VectorHit {
    /// The document's path.
    pub path: String,
    /// The chunk's index inside the document.
    pub chunk: i32,
    /// The document version the chunk covers.
    pub version: i64,
    /// The cosine similarity.
    pub score: f64,
    /// The start of the chunk, as a snippet of last resort.
    pub snippet: String,
    /// The chunk's text, for a reranker to read.
    pub content: String,
}

/// The cosine similarity of two vectors from pgvector's cosine distance of
/// them. A vector of zeros has no direction and its distance is no number;
/// it is similar to nothing.
pub(crate) fn similarity(distance: f64) -> f64 {
    if distance.is_nan() {
        0.0
    } else {
        1.0 - distance
    }
}

/// The vector pass of a hybrid search (§11c.3).
///
/// The search is exact: pgvector's cosine distance (migration 0067) is
/// worked out for every chunk of the namespace, with no index standing in
/// for them, and the best `limit` come back. A chunk with no embedding (the
/// embedder was unavailable when it was indexed) or one of another
/// dimension is left out. The query has the shape of
/// [`crate::transcripts::search_vector`], for its reasons.
pub async fn search_vector(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    namespace: &str,
    path_prefix: &str,
    limit: i64,
    embedding: Vec<f32>,
) -> Result<Vec<VectorHit>> {
    // A vector has at least one dimension, so an empty one is no query.
    if embedding.is_empty() {
        return Ok(Vec::new());
    }
    let prefix = format!("{path_prefix}%");
    let rows = sqlx::query!(
        r#"
        WITH asked AS MATERIALIZED (SELECT $6::real[]::vector AS embedding)
        SELECT path, chunk, version,
               embedding <=> (SELECT embedding FROM asked) AS "distance!",
               left(content, 240) AS "snippet!", content
        FROM memory_chunks
        WHERE org_id = $1 AND store = $2 AND namespace = $3 AND path LIKE $4
          AND embedding_dims = cardinality($6::real[])
        ORDER BY 4, path, chunk
        LIMIT $5
        "#,
        org_id,
        store,
        namespace,
        prefix,
        limit,
        &embedding,
    )
    .fetch_all(conn)
    .await?;
    // A chunk with no similarity to the query is no match, so it is dropped
    // here rather than ranked into the results: the SQL orders by distance,
    // so every positive similarity comes before any that is not.
    Ok(rows
        .into_iter()
        .map(|row| (similarity(row.distance), row))
        .filter(|(score, _)| *score > 0.0)
        .map(|(score, row)| VectorHit {
            path: row.path,
            chunk: row.chunk,
            version: row.version,
            score,
            snippet: row.snippet,
            content: row.content,
        })
        .collect())
}

/// One dream: a consolidation run of a store (§11c.3).
#[derive(Clone, Debug, PartialEq)]
pub struct DreamRow {
    /// The dream's id.
    pub id: String,
    /// The org it runs in.
    pub org_id: String,
    /// The store it consolidates.
    pub store: String,
    /// The project the store belongs to.
    pub project: String,
    /// The namespace it consolidates.
    pub namespace: String,
    /// `pending`, `running`, `candidate`, `applying`, `applied`, `denied`,
    /// `failed` or `canceled`.
    pub state: String,
    /// The dreamer agent that ran it.
    pub agent: Option<String>,
    /// The dreamer task, once started.
    pub task_id: Option<String>,
    /// The approval that gates the candidate set.
    pub approval_id: Option<String>,
    /// The start of the transcript window.
    pub since: Option<DateTime<Utc>>,
    /// What the requester asked the dreamer to look for.
    pub instructions: Option<String>,
    /// Whether the candidate set is applied as soon as it is recorded, which
    /// `daimyoctl memory dream --apply` asks for.
    pub auto_apply: bool,
    /// The candidate version set: `[{path, action, sizeBytes?, note?}]`.
    pub candidate: Value,
    /// How many documents applying it wrote.
    pub applied: i64,
    /// Why it failed.
    pub error: Option<String>,
    /// The principal that started it.
    pub created_by: String,
    /// What it does: `dream` rewrites the namespace's documents,
    /// `observation` appends to its journal.
    pub kind: String,
    /// When it was started.
    pub created_at: DateTime<Utc>,
    /// When it last changed.
    pub updated_at: DateTime<Utc>,
}

/// A dream to record.
#[derive(Clone, Debug, PartialEq)]
pub struct NewDream {
    /// The dream's id.
    pub id: String,
    /// The org it runs in.
    pub org_id: String,
    /// The store it consolidates.
    pub store: String,
    /// The project the store belongs to.
    pub project: String,
    /// The namespace it consolidates.
    pub namespace: String,
    /// The start of the transcript window.
    pub since: Option<DateTime<Utc>>,
    /// What the dreamer should look for.
    pub instructions: Option<String>,
    /// Whether its candidate set is applied as soon as it is recorded.
    pub auto_apply: bool,
    /// The principal starting it.
    pub created_by: String,
    /// `dream` or `observation`.
    pub kind: String,
}

/// Records a new dream.
pub async fn insert_dream(conn: &mut PgConnection, dream: &NewDream) -> Result<()> {
    let instructions = jsonb::text_opt(dream.instructions.as_deref());
    sqlx::query!(
        r#"
        INSERT INTO memory_dreams
            (id, org_id, store, project, namespace, since, instructions, auto_apply, created_by, kind)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        "#,
        dream.id,
        dream.org_id,
        dream.store,
        dream.project,
        dream.namespace,
        dream.since,
        instructions.as_deref(),
        dream.auto_apply,
        dream.created_by,
        dream.kind,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one dream of one org.
pub async fn get_dream(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
) -> Result<Option<DreamRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, store, project, namespace, state, agent, task_id, approval_id,
               since, instructions, auto_apply, candidate, applied, error, created_by, kind,
               created_at, updated_at
        FROM memory_dreams
        WHERE org_id = $1 AND id = $2
        "#,
        org_id,
        id,
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| dream_row!(row)))
}

/// Reads one dream in any org, for the loops that settle a dreamer task.
pub async fn get_dream_by_id(conn: &mut PgConnection, id: &str) -> Result<Option<DreamRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, store, project, namespace, state, agent, task_id, approval_id,
               since, instructions, auto_apply, candidate, applied, error, created_by, kind,
               created_at, updated_at
        FROM memory_dreams
        WHERE id = $1
        "#,
        id,
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| dream_row!(row)))
}

/// One finished turn a dream may read (§11c.3).
#[derive(Clone, Debug, PartialEq)]
pub struct DreamTurn {
    /// The turn's task.
    pub task_id: String,
    /// The agent that ran it.
    pub agent: String,
    /// The session it is a turn of; `None` for a task outside a session.
    pub session_id: Option<String>,
    /// The principal that started it; empty when the row names none.
    pub by: String,
    /// What was asked.
    pub input: Value,
    /// When the task was created, which is also its archive's partition.
    pub created_at: DateTime<Utc>,
    /// When it ended.
    pub ended_at: DateTime<Utc>,
}

/// The finished turns of `agents` in one project that a dream of a
/// namespace reads: those that ended at or after `since`, and with `person`
/// only the turns of sessions that person owns and the tasks outside a
/// session that person started.
///
/// A person's turns are found from the person (`sessions_owner_idx`,
/// `tasks_starter_idx`, migration 0066), so the cost follows that person's
/// history and not the agents'. Without a person every turn of the agents is
/// read, as a shared namespace's dream must.
pub async fn dream_turns(
    conn: &mut PgConnection,
    org_id: &str,
    project: &str,
    agents: &[String],
    person: Option<&str>,
    since: Option<DateTime<Utc>>,
) -> Result<Vec<DreamTurn>> {
    let Some(person) = person else {
        let rows = sqlx::query!(
            r#"
            SELECT t.id, t.agent, t.session_id, t.input,
                   COALESCE(t.trigger->>'by', '') AS "by!",
                   t.created_at, t.ended_at AS "ended_at!"
            FROM tasks t
            WHERE t.org_id = $1 AND t.project = $2 AND t.agent = ANY($3)
              AND t.ended_at IS NOT NULL
              AND ($4::timestamptz IS NULL OR t.ended_at >= $4)
            "#,
            org_id,
            project,
            agents,
            since,
        )
        .fetch_all(conn)
        .await?;
        return Ok(rows
            .into_iter()
            .map(|row| DreamTurn {
                task_id: row.id,
                agent: row.agent,
                session_id: row.session_id,
                by: row.by,
                input: row.input,
                created_at: row.created_at,
                ended_at: row.ended_at,
            })
            .collect());
    };
    let rows = sqlx::query!(
        r#"
        SELECT t.id AS "id!", t.agent AS "agent!", t.session_id, t.input AS "input!",
               COALESCE(t.trigger->>'by', '') AS "by!",
               t.created_at AS "created_at!", t.ended_at AS "ended_at!"
        FROM sessions s
        JOIN tasks t ON t.session_id = s.id
        WHERE s.org_id = $1 AND s.owner = $4
          AND t.org_id = $1 AND t.project = $2 AND t.agent = ANY($3)
          AND t.ended_at IS NOT NULL
          AND ($5::timestamptz IS NULL OR t.ended_at >= $5)
        UNION ALL
        SELECT t.id, t.agent, t.session_id, t.input,
               COALESCE(t.trigger->>'by', ''),
               t.created_at, t.ended_at
        FROM tasks t
        WHERE t.org_id = $1 AND t.session_id IS NULL AND t.trigger->>'by' = $4
          AND t.project = $2 AND t.agent = ANY($3)
          AND t.ended_at IS NOT NULL
          AND ($5::timestamptz IS NULL OR t.ended_at >= $5)
        "#,
        org_id,
        project,
        agents,
        person,
        since,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| DreamTurn {
            task_id: row.id,
            agent: row.agent,
            session_id: row.session_id,
            by: row.by,
            input: row.input,
            created_at: row.created_at,
            ended_at: row.ended_at,
        })
        .collect())
}

/// Lists a store's runs of one `kind` (`dream` or `observation`), newest
/// first, after `cursor`.
pub async fn list_dreams(
    conn: &mut PgConnection,
    org_id: &str,
    store: &str,
    kind: &str,
    cursor: Option<&str>,
    limit: i64,
) -> Result<Vec<DreamRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, store, project, namespace, state, agent, task_id, approval_id,
               since, instructions, auto_apply, candidate, applied, error, created_by, kind,
               created_at, updated_at
        FROM memory_dreams
        WHERE org_id = $1 AND store = $2 AND kind = $3 AND ($4::text IS NULL OR id < $4)
        ORDER BY id DESC
        LIMIT $5
        "#,
        org_id,
        store,
        kind,
        cursor,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(|row| dream_row!(row)).collect())
}

/// Moves a dream from `from` to `to`, recording the dreamer agent and task or
/// why it failed.
///
/// The move happens only while the dream is still in `from`, so it is a
/// compare-and-set: `false` means another transition got there first, and the
/// caller must not act on the state it read. Approval moves `candidate` to
/// `applying` through this, so of two approvals of one candidate set only the
/// first applies it.
#[allow(clippy::too_many_arguments)]
pub async fn set_dream_state(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    from: &str,
    to: &str,
    agent: Option<&str>,
    task_id: Option<&str>,
    error: Option<&str>,
) -> Result<bool> {
    let error = jsonb::text_opt(error);
    let updated = sqlx::query_scalar!(
        r#"
        UPDATE memory_dreams
        SET state = $4,
            agent = COALESCE($5, agent),
            task_id = COALESCE($6, task_id),
            error = $7,
            updated_at = now()
        WHERE org_id = $1 AND id = $2 AND state = $3
        RETURNING id
        "#,
        org_id,
        id,
        from,
        to,
        agent,
        task_id,
        error.as_deref(),
    )
    .fetch_optional(conn)
    .await?;
    Ok(updated.is_some())
}

/// Records the candidate set a dreamer returned, and the approval that gates
/// it when one was opened.
pub async fn set_dream_candidate(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    candidate: &Value,
    approval_id: Option<&str>,
    state: &str,
) -> Result<bool> {
    let candidate = jsonb::value(candidate)?;
    let updated = sqlx::query_scalar!(
        r#"
        UPDATE memory_dreams
        SET candidate = $3,
            approval_id = COALESCE($4, approval_id),
            state = $5,
            updated_at = now()
        WHERE org_id = $1 AND id = $2
        RETURNING id
        "#,
        org_id,
        id,
        candidate.as_ref(),
        approval_id,
        state,
    )
    .fetch_optional(conn)
    .await?;
    Ok(updated.is_some())
}

/// Moves a dream from `from` to `to` and records how many documents its apply
/// wrote, and why it stopped when it did not finish. Like [`set_dream_state`]
/// this only moves a dream still in `from`.
pub async fn set_dream_applied(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    from: &str,
    to: &str,
    applied: i64,
    error: Option<&str>,
) -> Result<bool> {
    let error = jsonb::text_opt(error);
    let updated = sqlx::query_scalar!(
        r#"
        UPDATE memory_dreams
        SET state = $4, applied = $5, error = $6, updated_at = now()
        WHERE org_id = $1 AND id = $2 AND state = $3
        RETURNING id
        "#,
        org_id,
        id,
        from,
        to,
        applied,
        error.as_deref(),
    )
    .fetch_optional(conn)
    .await?;
    Ok(updated.is_some())
}

/// Records the versions applying a dream wrote: `[{path, before, after}]`,
/// `before` the version each write replaced (null when the document did not
/// exist) and `after` the version it wrote.
pub async fn set_dream_versions(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    versions: &Value,
) -> Result<()> {
    let versions = jsonb::value(versions)?;
    sqlx::query!(
        "UPDATE memory_dreams SET versions = $3, updated_at = now() WHERE org_id = $1 AND id = $2",
        org_id,
        id,
        versions.as_ref(),
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// The versions applying a dream wrote, as [`set_dream_versions`] recorded
/// them; an empty list for a dream that is gone or wrote nothing.
pub async fn dream_versions(conn: &mut PgConnection, org_id: &str, id: &str) -> Result<Value> {
    let versions = sqlx::query_scalar!(
        "SELECT versions FROM memory_dreams WHERE org_id = $1 AND id = $2",
        org_id,
        id,
    )
    .fetch_optional(conn)
    .await?;
    Ok(versions.unwrap_or_else(|| Value::Array(Vec::new())))
}

/// The dreams a task is the dreamer or the checker for, with what the
/// completion path needs to settle each one.
pub async fn dreams_of_task(conn: &mut PgConnection, task_id: &str) -> Result<Vec<DreamTask>> {
    let rows = sqlx::query!(
        r#"
        SELECT org_id, id, auto_apply, created_by, kind,
               (check_task_id IS NOT DISTINCT FROM $1) AS "check!"
        FROM memory_dreams
        WHERE task_id = $1 OR check_task_id = $1
        "#,
        task_id,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| DreamTask {
            org_id: row.org_id,
            id: row.id,
            auto_apply: row.auto_apply,
            created_by: row.created_by,
            kind: row.kind,
            check: row.check,
        })
        .collect())
}

/// A dream one of whose tasks settles: its org, id, whether it applies its
/// candidate set on its own, who started it, and which task this is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DreamTask {
    /// The org.
    pub org_id: String,
    /// The dream's id.
    pub id: String,
    /// Whether its candidate set is applied as soon as it is recorded.
    pub auto_apply: bool,
    /// The principal that started it.
    pub created_by: String,
    /// `dream` or `observation`.
    pub kind: String,
    /// Whether the task is the dream's checker, not its dreamer.
    pub check: bool,
}

/// Records the task that checks a dream's candidate set. Returns whether
/// the dream exists.
pub async fn set_dream_check_task(
    conn: &mut PgConnection,
    org_id: &str,
    id: &str,
    task_id: &str,
) -> Result<bool> {
    let updated = sqlx::query!(
        "UPDATE memory_dreams SET check_task_id = $3, updated_at = now() WHERE org_id = $1 AND id = $2",
        org_id,
        id,
        task_id,
    )
    .execute(conn)
    .await?;
    Ok(updated.rows_affected() > 0)
}

/// The dreams whose dreamer task has not reported, oldest first.
pub async fn list_running_dreams(conn: &mut PgConnection, limit: i64) -> Result<Vec<DreamRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, store, project, namespace, state, agent, task_id, approval_id,
               since, instructions, auto_apply, candidate, applied, error, created_by, kind,
               created_at, updated_at
        FROM memory_dreams
        WHERE state = 'running'
        ORDER BY created_at
        LIMIT $1
        "#,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(|row| dream_row!(row)).collect())
}

/// The dreams left in `state` since before `before`, oldest first: in
/// `applying` by an apply that crashed, in `pending` by a start that never
/// reached its task. Entering either state stamps `updated_at`, so a live
/// apply or start is not listed until it has run longer than the bound.
pub async fn list_stale(
    conn: &mut PgConnection,
    state: &str,
    before: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<DreamRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, store, project, namespace, state, agent, task_id, approval_id,
               since, instructions, auto_apply, candidate, applied, error, created_by, kind,
               created_at, updated_at
        FROM memory_dreams
        WHERE state = $1 AND updated_at < $2
        ORDER BY updated_at
        LIMIT $3
        "#,
        state,
        before,
        limit,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(|row| dream_row!(row)).collect())
}
