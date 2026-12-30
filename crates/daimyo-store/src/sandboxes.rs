//! Queries over the `sandboxes` table (§10, S2).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use daimyo_types::ids::OrgName;

use crate::error::{Result, StoreError};
use crate::jsonb;
use crate::store::parse_enum;

/// Who owns a sandbox: the task or session that created it, or an external
/// principal (§10).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OwnerKind {
    /// Deleted when the owning task ends; TTL is clamped to the task's deadline.
    Task,
    /// Deleted when the owning session closes; TTL is clamped to the
    /// session's `expires_at`.
    Session,
    /// Its own TTL; survives the owner's restarts and is reattached by id.
    Principal,
}

impl OwnerKind {
    /// The text stored in `sandboxes.owner_kind`.
    pub fn as_str(self) -> &'static str {
        match self {
            OwnerKind::Task => "task",
            OwnerKind::Session => "session",
            OwnerKind::Principal => "principal",
        }
    }
}

impl std::fmt::Display for OwnerKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for OwnerKind {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "task" => Ok(OwnerKind::Task),
            "session" => Ok(OwnerKind::Session),
            "principal" => Ok(OwnerKind::Principal),
            other => Err(format!("unknown owner kind {other:?}")),
        }
    }
}

/// The lifecycle of a sandbox (§10, S2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SandboxState {
    /// The row exists; the pod is being created.
    Creating,
    /// The pod is running and accepts exec and file transfer.
    Ready,
    /// Deletion was requested; the pod is being removed.
    Deleting,
    /// The pod is gone and the row is kept for observation.
    Deleted,
    /// The pod could not be created or never became ready.
    Failed,
}

impl SandboxState {
    /// The text stored in `sandboxes.state`.
    pub fn as_str(self) -> &'static str {
        match self {
            SandboxState::Creating => "creating",
            SandboxState::Ready => "ready",
            SandboxState::Deleting => "deleting",
            SandboxState::Deleted => "deleted",
            SandboxState::Failed => "failed",
        }
    }

    /// Whether the sandbox holds the org's concurrency slot (S6).
    ///
    /// `creating`, `ready` and `deleting` do. `failed` does not: a failed
    /// sandbox has no working pod, and its leftover pod is torn down when it
    /// fails or is deleted (G2-D2). `deleted` does not either.
    pub fn counts_against_quota(self) -> bool {
        matches!(
            self,
            SandboxState::Creating | SandboxState::Ready | SandboxState::Deleting
        )
    }
}

impl std::fmt::Display for SandboxState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for SandboxState {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "creating" => Ok(SandboxState::Creating),
            "ready" => Ok(SandboxState::Ready),
            "deleting" => Ok(SandboxState::Deleting),
            "deleted" => Ok(SandboxState::Deleted),
            "failed" => Ok(SandboxState::Failed),
            other => Err(format!("unknown sandbox state {other:?}")),
        }
    }
}

/// A sandbox row.
#[derive(Clone, Debug, PartialEq)]
pub struct SandboxRow {
    /// Sandbox id, a 26-character ULID.
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// The `SandboxClass` the sandbox was created from.
    pub class: String,
    /// Whether `owner` is a task id or a principal sub.
    pub owner_kind: OwnerKind,
    /// The owning task id, or the owning principal's `sub`.
    pub owner: String,
    /// Current state.
    pub state: SandboxState,
    /// The image the sandbox's pod runs: the class's fixed image, or the
    /// digest a create supplied for a repository class (§10.1). Absent only
    /// on rows written before the image was recorded.
    pub image: Option<String>,
    /// The pod name, recorded with the row before the pod is created; absent
    /// only on rows written before the name was recorded up front.
    pub pod: Option<String>,
    /// Why the sandbox failed after it was created, when a pod was lost (G2-D1).
    pub failure_message: Option<String>,
    /// When the sandbox must be reaped.
    pub expires_at: DateTime<Utc>,
    /// Caller-supplied labels.
    pub labels: Value,
    /// When the row was created.
    pub created_at: DateTime<Utc>,
    /// When the row was last written.
    pub updated_at: DateTime<Utc>,
}

/// Maps a `sandboxes` row returned by any query below into a [`SandboxRow`].
macro_rules! sandbox_row {
    ($row:expr) => {{
        let row = $row;
        Ok::<_, StoreError>(SandboxRow {
            id: row.id,
            org_id: row.org_id,
            class: row.class,
            owner_kind: parse_enum("sandbox owner kind", &row.owner_kind)?,
            owner: row.owner,
            state: parse_enum("sandbox state", &row.state)?,
            image: row.image,
            pod: row.pod,
            failure_message: row.failure_message,
            expires_at: row.expires_at,
            labels: row.labels,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }};
}

/// The values of a sandbox that are written on insert.
#[derive(Clone, Debug, PartialEq)]
pub struct NewSandbox {
    /// Sandbox id.
    pub id: String,
    /// Owning org.
    pub org: OrgName,
    /// The sandbox class.
    pub class: String,
    /// Whether `owner` is a task id or a principal sub.
    pub owner_kind: OwnerKind,
    /// The owning task id, or the owning principal's `sub`.
    pub owner: String,
    /// The image the sandbox's pod runs (§10.1).
    pub image: String,
    /// When the sandbox must be reaped.
    pub expires_at: DateTime<Utc>,
    /// Caller-supplied labels.
    pub labels: Value,
    /// The pod name, recorded before the pod exists so a replica that dies
    /// mid-create leaves a row that still names its pod.
    pub pod: String,
}

/// Inserts a sandbox row in the `creating` state, naming its pod.
pub async fn insert(conn: &mut PgConnection, sandbox: &NewSandbox) -> Result<()> {
    let image = jsonb::text(&sandbox.image);
    let labels = jsonb::value(&sandbox.labels)?;
    sqlx::query!(
        r#"
        INSERT INTO sandboxes (id, org_id, class, owner_kind, owner, state, image, expires_at, labels, pod)
        VALUES ($1, $2, $3, $4, $5, 'creating', $6, $7, $8, $9)
        "#,
        sandbox.id,
        sandbox.org.as_str(),
        sandbox.class,
        sandbox.owner_kind.as_str(),
        sandbox.owner,
        image.as_ref(),
        sandbox.expires_at,
        labels.as_ref(),
        sandbox.pod
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one sandbox row.
pub async fn get(conn: &mut PgConnection, id: &str) -> Result<Option<SandboxRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, class, owner_kind, owner, state, image, pod, failure_message,
               expires_at, labels, created_at, updated_at
        FROM sandboxes
        WHERE id = $1
        "#,
        id
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| sandbox_row!(row)).transpose()
}

/// Moves a sandbox from `from` to `to`, optionally recording its pod name.
///
/// Returns `false` when the sandbox is not in `from`, so a racing replica
/// cannot double-apply a transition.
pub async fn transition(
    conn: &mut PgConnection,
    id: &str,
    from: SandboxState,
    to: SandboxState,
    pod: Option<&str>,
) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE sandboxes
        SET state = $3::text,
            pod = COALESCE($4::text, pod),
            updated_at = now()
        WHERE id = $1 AND state = $2::text
        "#,
        id,
        from.as_str(),
        to.as_str(),
        pod
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Counts an org's sandboxes that hold a concurrency slot (S6; see
/// [`SandboxState::counts_against_quota`]), excluding queued swarm pod starts
/// still waiting on namespace or org quota (no pod has been created yet, so
/// counting them can deadlock older waiters behind younger ones).
pub async fn count_active_by_org(conn: &mut PgConnection, org: &OrgName) -> Result<i64> {
    count_active_by_org_excluding(conn, org, None).await
}

/// Like [`count_active_by_org`], optionally excluding `exclude_sandbox_id`
/// while probing quota for that queued launch.
pub async fn count_active_by_org_excluding(
    conn: &mut PgConnection,
    org: &OrgName,
    exclude_sandbox_id: Option<&str>,
) -> Result<i64> {
    let count: i64 = sqlx::query_scalar(
        r#"
        SELECT count(*)
        FROM sandboxes s
        WHERE s.org_id = $1
          AND s.state IN ('creating', 'ready', 'deleting')
          AND ($2::text IS NULL OR s.id <> $2)
          AND NOT EXISTS (
              SELECT 1 FROM swarm_pod_launches l
              WHERE l.sandbox_id = s.id AND l.waiting_for IN ('quota', 'org')
          )
        "#,
    )
    .bind(org.as_str())
    .bind(exclude_sandbox_id)
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Lists a workload's sandboxes that still have a pod to delete.
pub async fn list_owned_by_workload(
    conn: &mut PgConnection,
    workload: &daimyo_types::workload::Workload,
) -> Result<Vec<SandboxRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, class, owner_kind, owner, state, image, pod, failure_message,
               expires_at, labels, created_at, updated_at
        FROM sandboxes
        WHERE owner_kind = $1 AND owner = $2 AND state <> 'deleted'
        "#,
        workload.kind().as_str(),
        workload.as_str()
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| sandbox_row!(row)).collect()
}

/// Lists sandboxes whose TTL passed before `now`, oldest expiry first.
///
/// A sandbox stuck in `deleting` is listed too: its delete is retried, and
/// [`transition`] makes repeating one a no-op.
pub async fn list_expired(conn: &mut PgConnection, now: DateTime<Utc>) -> Result<Vec<SandboxRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, class, owner_kind, owner, state, image, pod, failure_message,
               expires_at, labels, created_at, updated_at
        FROM sandboxes
        WHERE expires_at <= $1 AND state <> 'deleted'
        ORDER BY expires_at
        "#,
        now
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| sandbox_row!(row)).collect()
}

/// Lists the sandboxes whose pod is checked for loss (G2-D1): every `ready`
/// one, and each `creating` one created at or before `creating_before`, so a
/// launch still in flight is left to finish.
pub async fn list_unreconciled(
    conn: &mut PgConnection,
    creating_before: DateTime<Utc>,
) -> Result<Vec<SandboxRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, class, owner_kind, owner, state, image, pod, failure_message,
               expires_at, labels, created_at, updated_at
        FROM sandboxes
        WHERE state = 'ready' OR (state = 'creating' AND created_at <= $1)
        ORDER BY created_at
        "#,
        creating_before
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| sandbox_row!(row)).collect()
}

/// Lists the sandboxes still `creating` that were created at or before
/// `before`: a create no live launch owns any more, since a launch gives up
/// its own start timeout after it starts (G18).
pub async fn list_creating_before(
    conn: &mut PgConnection,
    before: DateTime<Utc>,
) -> Result<Vec<SandboxRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, class, owner_kind, owner, state, image, pod, failure_message,
               expires_at, labels, created_at, updated_at
        FROM sandboxes
        WHERE state = 'creating' AND created_at <= $1
        ORDER BY created_at
        "#,
        before
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(|row| sandbox_row!(row)).collect()
}

/// Moves a sandbox from `from` to `failed` because its pod was lost, recording
/// `message` as its failure message (G2-D1).
///
/// Returns `false` when the sandbox is no longer in `from`.
pub async fn fail_lost(
    conn: &mut PgConnection,
    id: &str,
    from: SandboxState,
    message: &str,
) -> Result<bool> {
    let message = jsonb::text(message);
    let result = sqlx::query!(
        r#"
        UPDATE sandboxes
        SET state = 'failed',
            failure_message = $3::text,
            updated_at = now()
        WHERE id = $1 AND state = $2::text
        "#,
        id,
        from.as_str(),
        message.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Moves a sandbox from `from` to `deleted`, recording `reason` in
/// `failure_message` (for example, when its org is no longer configured on
/// this server or its tasks namespace no longer exists).
///
/// Returns `false` when the sandbox is no longer in `from`.
pub async fn finish_deleted_with_reason(
    conn: &mut PgConnection,
    id: &str,
    from: SandboxState,
    reason: &str,
) -> Result<bool> {
    let reason = jsonb::text(reason);
    let result = sqlx::query(
        r#"
        UPDATE sandboxes
        SET state = 'deleted',
            failure_message = $3::text,
            updated_at = now()
        WHERE id = $1 AND state = $2::text
        "#,
    )
    .bind(id)
    .bind(from.as_str())
    .bind(reason.as_ref())
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// A mirrored `SandboxClass` row (S1).
#[derive(Clone, Debug, PartialEq)]
pub struct SandboxClassRow {
    /// The class name.
    pub name: String,
    /// The `SandboxClass` spec as applied.
    pub spec: Value,
    /// Generation of the spec this row reflects.
    pub generation: i64,
    /// Whether the class's image is pinned to a digest.
    pub ready: bool,
    /// When the row was last written.
    pub updated_at: DateTime<Utc>,
}

/// Inserts or updates the mirrored sandbox class row.
pub async fn upsert_class(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
    spec: &Value,
    generation: i64,
    ready: bool,
) -> Result<bool> {
    let spec = jsonb::value(spec)?;
    let done = sqlx::query!(
        r#"
        INSERT INTO sandbox_classes (org_id, name, spec, generation, ready, updated_at)
        VALUES ($1, $2, $3, $4, $5, now())
        ON CONFLICT (org_id, name) DO UPDATE
            SET spec = EXCLUDED.spec,
                generation = EXCLUDED.generation,
                ready = EXCLUDED.ready,
                updated_at = now()
            WHERE sandbox_classes.generation <= EXCLUDED.generation
        "#,
        org_id,
        name,
        spec.as_ref(),
        generation,
        ready
    )
    .execute(conn)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Reads one mirrored sandbox class.
pub async fn get_class(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
) -> Result<Option<SandboxClassRow>> {
    let row = sqlx::query!(
        r#"
        SELECT name, spec, generation, ready, updated_at
        FROM sandbox_classes
        WHERE org_id = $1 AND name = $2
        "#,
        org_id,
        name
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| SandboxClassRow {
        name: row.name,
        spec: row.spec,
        generation: row.generation,
        ready: row.ready,
        updated_at: row.updated_at,
    }))
}

/// What a sandbox's next CloudEvent carries from its row (§12.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxEventHead {
    /// The per-sandbox event sequence reserved for the event.
    pub sequence: i64,
    /// The sandbox's class, which every `daimyo.sandbox.v1` event names.
    pub class: String,
}

/// Reserves the sandbox's next event sequence and returns it with the class.
///
/// One UPDATE in the caller's transaction, so concurrent emitters never share
/// a sequence and a rolled-back transition leaves no gap.
pub async fn next_event(conn: &mut PgConnection, id: &str) -> Result<SandboxEventHead> {
    let row = sqlx::query!(
        r#"UPDATE sandboxes SET next_sequence = next_sequence + 1 WHERE id = $1
           RETURNING next_sequence - 1 AS "sequence!", class"#,
        id
    )
    .fetch_optional(conn)
    .await?
    .ok_or_else(|| StoreError::NotFound {
        entity: "sandbox",
        id: id.to_owned(),
    })?;
    Ok(SandboxEventHead {
        sequence: row.sequence,
        class: row.class,
    })
}

/// Records the Kubernetes `metadata.uid` of the sandbox's backing pod.
pub async fn set_pod_uid(conn: &mut PgConnection, id: &str, pod_uid: &str) -> Result<()> {
    sqlx::query("UPDATE sandboxes SET pod_uid = $2, updated_at = now() WHERE id = $1")
        .bind(id)
        .bind(jsonb::text(pod_uid).as_ref())
        .execute(conn)
        .await?;
    Ok(())
}

/// Reads the recorded Kubernetes `metadata.uid` of `id`, if known.
pub async fn pod_uid(conn: &mut PgConnection, id: &str) -> Result<Option<String>> {
    Ok(
        sqlx::query_scalar("SELECT pod_uid FROM sandboxes WHERE id = $1")
            .bind(id)
            .fetch_optional(conn)
            .await?
            .flatten(),
    )
}
