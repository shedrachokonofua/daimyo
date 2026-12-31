//! Queries over the `schedules` table: cron schedules mirrored from CRs (§12.6).
//!
//! The config controller replaces an owner's rows on every apply. The schedule
//! loop claims due rows and records the slot it took before the run starts, so
//! a slot fires at most once across replicas and restarts.
use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;

use crate::error::{Result, StoreError};
use crate::jsonb;

/// Owner kind of a schedule declared on an `Agent`.
pub const KIND_AGENT: &str = "agent";
/// Owner kind of a schedule declared on a `Workflow`.
pub const KIND_WORKFLOW: &str = "workflow";

/// One mirrored schedule (§12.6).
#[derive(Clone, Debug, PartialEq, sqlx::FromRow)]
pub struct ScheduleRow {
    /// Owning org.
    pub org_id: String,
    /// `agent` or `workflow`.
    pub kind: String,
    /// The agent or workflow name.
    pub owner: String,
    /// Project the owner belongs to.
    pub project: String,
    /// Schedule name, unique within its owner.
    pub name: String,
    /// The 5-field cron expression.
    pub cron: String,
    /// IANA timezone the cron is evaluated in.
    pub timezone: String,
    /// CEL over `{scheduledAt}`; `None` means an empty input.
    pub input: Option<String>,
    /// Operation an agent schedule runs; `None` for a workflow schedule.
    pub operation: Option<String>,
    /// Endpoint an agent schedule resolves; `None` means `stable`.
    pub endpoint: Option<String>,
    /// `skip` or `allow`.
    pub overlap: String,
    /// Per-slot delay bound in seconds.
    pub jitter_secs: i32,
    /// Whether firing is suspended.
    pub paused: bool,
    /// When the schedule is next due.
    pub next_fire_at: DateTime<Utc>,
    /// The slot most recently taken, `YYYYMMDDTHHMMSSZ`.
    pub last_slot: Option<String>,
    /// The task or workflow run the last fire started.
    pub last_run_id: Option<String>,
    /// When the row was last written.
    pub updated_at: DateTime<Utc>,
    /// `spec` for a nested schedule, `resource` for a standalone Schedule CR.
    pub source: String,
    /// Static JSON input of a resource schedule; never CEL.
    pub input_json: Option<serde_json::Value>,
    /// UID of the Schedule CR, when `source` is `resource`.
    pub resource_uid: Option<String>,
    /// Whether the target agent operation can currently be fired.
    pub target_ready: bool,
    /// The memory stores its tasks hold (SPEC-0004): a JSON list of
    /// `{store, access, instructions}`.
    pub memory: serde_json::Value,
}

/// Returns `(target_session, target_swarm, policy)` for one schedule row
/// without disturbing cached `.sqlx` queries over `ScheduleRow`.
pub async fn get_extra_targets(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
    name: &str,
) -> Result<(
    Option<serde_json::Value>,
    Option<serde_json::Value>,
    Option<serde_json::Value>,
)> {
    use sqlx::Row;
    let row = sqlx::query(
        "SELECT target_session, target_swarm, policy FROM schedules \
         WHERE org_id = $1 AND kind = $2 AND owner = $3 AND name = $4",
    )
    .bind(org_id)
    .bind(kind)
    .bind(owner)
    .bind(name)
    .fetch_optional(conn)
    .await?;
    Ok(match row {
        Some(r) => (
            r.get("target_session"),
            r.get("target_swarm"),
            r.get("policy"),
        ),
        None => (None, None, None),
    })
}

/// Persists optional keyed session/swarm target and heartbeat policy on a schedule row.
#[allow(clippy::too_many_arguments)]
pub async fn set_extra_targets(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
    name: &str,
    target_session: Option<&serde_json::Value>,
    target_swarm: Option<&serde_json::Value>,
    policy: Option<&serde_json::Value>,
) -> Result<()> {
    sqlx::query(
        "UPDATE schedules \
         SET target_session = $5, target_swarm = $6, policy = $7, updated_at = now() \
         WHERE org_id = $1 AND kind = $2 AND owner = $3 AND name = $4",
    )
    .bind(org_id)
    .bind(kind)
    .bind(owner)
    .bind(name)
    .bind(target_session)
    .bind(target_swarm)
    .bind(policy)
    .execute(conn)
    .await?;
    Ok(())
}

/// A schedule entry the controller mirrors from a CR.
#[derive(Clone, Debug, PartialEq)]
pub struct NewSchedule {
    /// Schedule name.
    pub name: String,
    /// The 5-field cron expression.
    pub cron: String,
    /// IANA timezone.
    pub timezone: String,
    /// CEL input expression.
    pub input: Option<String>,
    /// Operation, for an agent schedule.
    pub operation: Option<String>,
    /// Endpoint, for an agent schedule.
    pub endpoint: Option<String>,
    /// `skip` or `allow`.
    pub overlap: String,
    /// Per-slot delay bound in seconds.
    pub jitter_secs: i32,
    /// When the schedule is first due.
    pub next_fire_at: DateTime<Utc>,
    /// The memory stores its tasks hold (SPEC-0004): a JSON list of
    /// `{store, access, instructions}`.
    pub memory: serde_json::Value,
}

/// Replaces the nested (`source = spec`) schedules of one owner with `entries`.
///
/// An entry whose name already exists keeps its `paused`, `last_slot` and
/// `last_run_id`, and keeps its `next_fire_at` when the cron, timezone and
/// jitter are unchanged (§12.6). Spec entries absent from `entries` are
/// deleted. Resource rows of the same owner are kept. A name that a resource
/// row already uses is [`StoreError::ScheduleConflict`], and no spec row is
/// deleted.
pub async fn replace_owner(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
    project: &str,
    entries: &[NewSchedule],
) -> Result<()> {
    lock_config(conn, org_id).await?;
    let names: Vec<String> = entries.iter().map(|entry| entry.name.clone()).collect();
    let collisions = sqlx::query_scalar!(
        r#"
        SELECT name FROM schedules
        WHERE org_id = $1 AND kind = $2 AND owner = $3 AND source = 'resource'
          AND name = ANY($4)
        "#,
        org_id,
        kind,
        owner,
        &names
    )
    .fetch_all(&mut *conn)
    .await?;
    if let Some(name) = collisions.into_iter().next() {
        return Err(StoreError::ScheduleConflict { name });
    }
    sqlx::query!(
        r#"
        DELETE FROM schedules
        WHERE org_id = $1 AND kind = $2 AND owner = $3 AND source = 'spec'
          AND name <> ALL($4)
        "#,
        org_id,
        kind,
        owner,
        &names
    )
    .execute(&mut *conn)
    .await?;
    for entry in entries {
        let input = jsonb::text_opt(entry.input.as_deref());
        let memory = jsonb::value(&entry.memory)?;
        let result = sqlx::query!(
            r#"
            INSERT INTO schedules (
                org_id, kind, owner, project, name, cron, timezone, input,
                operation, endpoint, overlap, jitter_secs, next_fire_at, source, memory
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, 'spec', $14)
            ON CONFLICT (org_id, kind, owner, name) DO UPDATE
                SET project = EXCLUDED.project,
                    cron = EXCLUDED.cron,
                    timezone = EXCLUDED.timezone,
                    input = EXCLUDED.input,
                    operation = EXCLUDED.operation,
                    endpoint = EXCLUDED.endpoint,
                    overlap = EXCLUDED.overlap,
                    jitter_secs = EXCLUDED.jitter_secs,
                    memory = EXCLUDED.memory,
                    next_fire_at = CASE
                        WHEN schedules.cron = EXCLUDED.cron
                         AND schedules.timezone = EXCLUDED.timezone
                         AND schedules.jitter_secs = EXCLUDED.jitter_secs
                        THEN schedules.next_fire_at
                        ELSE EXCLUDED.next_fire_at
                    END,
                    updated_at = now()
                WHERE schedules.source = 'spec'
            "#,
            org_id,
            kind,
            owner,
            project,
            entry.name,
            entry.cron,
            entry.timezone,
            input.as_deref(),
            entry.operation,
            entry.endpoint,
            entry.overlap,
            entry.jitter_secs,
            entry.next_fire_at,
            memory.as_ref()
        )
        .execute(&mut *conn)
        .await?;
        if result.rows_affected() != 1 {
            return Err(StoreError::ScheduleConflict {
                name: entry.name.clone(),
            });
        }
    }
    Ok(())
}

/// Deletes the nested schedules of one owner. Resource rows stay.
pub async fn delete_owner(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
) -> Result<()> {
    lock_config(conn, org_id).await?;
    sqlx::query!(
        "DELETE FROM schedules WHERE org_id = $1 AND kind = $2 AND owner = $3 AND source = 'spec'",
        org_id,
        kind,
        owner
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// A standalone Schedule CR as one agent-schedule row.
#[derive(Clone, Debug, PartialEq)]
pub struct ResourceSchedule {
    /// UID of the Schedule CR.
    pub uid: String,
    /// Project the target agent belongs to.
    pub project: String,
    /// Target agent; stored as the row's owner.
    pub agent: String,
    /// Cadence and operation, with CEL `input` left empty.
    pub entry: NewSchedule,
    /// Static JSON object fired as the task input.
    pub input: serde_json::Value,
    /// Whether the target operation can currently be fired.
    pub target_ready: bool,
}

/// Serializes definition changes of one org's schedules.
pub async fn lock_config(conn: &mut PgConnection, org_id: &str) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1), hashtext('schedule-config'))")
        .bind(org_id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Inserts or retargets one standalone schedule.
///
/// A different project, a different UID, or a nested spec row at the
/// destination is [`StoreError::ScheduleConflict`]. Pause, history and
/// `next_fire_at` survive an unchanged cadence. A primary-key update moves
/// the row to a new owner without a window that holds both definitions.
/// Recreated resources must use [`upsert_resource_replacing_uid`] after a
/// live CR read establishes that the previous identity is gone.
pub async fn upsert_resource(
    conn: &mut PgConnection,
    org_id: &str,
    resource: &ResourceSchedule,
) -> Result<()> {
    upsert_resource_inner(conn, org_id, resource, false).await
}

/// Like [`upsert_resource`], but replaces a resource row whose UID differs
/// because the caller established that the previous CR is gone.
/// A new UID starts a new runtime identity: project, pause, history and cadence
/// are not inherited from the deleted CR. The same UID retains normal update
/// semantics, including rejecting a project change.
pub async fn upsert_resource_replacing_uid(
    conn: &mut PgConnection,
    org_id: &str,
    resource: &ResourceSchedule,
) -> Result<()> {
    upsert_resource_inner(conn, org_id, resource, true).await
}

async fn upsert_resource_inner(
    conn: &mut PgConnection,
    org_id: &str,
    resource: &ResourceSchedule,
    allow_uid_change: bool,
) -> Result<()> {
    lock_config(conn, org_id).await?;
    let name = &resource.entry.name;
    let existing = sqlx::query!(
        r#"
        SELECT kind, owner, project, resource_uid, cron, timezone, jitter_secs,
               paused, last_slot, last_run_id, next_fire_at, target_ready
        FROM schedules
        WHERE org_id = $1 AND name = $2 AND source = 'resource'
        FOR UPDATE
        "#,
        org_id,
        name
    )
    .fetch_optional(&mut *conn)
    .await?;
    let same_identity = existing
        .as_ref()
        .is_some_and(|row| row.resource_uid.as_deref() == Some(resource.uid.as_str()));
    if let Some(existing) = &existing
        && ((same_identity && existing.project != resource.project)
            || (!same_identity && !allow_uid_change))
    {
        return Err(StoreError::ScheduleConflict { name: name.clone() });
    }
    let destination = sqlx::query_scalar!(
        r#"
        SELECT source FROM schedules
        WHERE org_id = $1 AND kind = 'agent' AND owner = $2 AND name = $3
        "#,
        org_id,
        resource.agent,
        name
    )
    .fetch_optional(&mut *conn)
    .await?;
    if destination.as_deref() == Some("spec") {
        return Err(StoreError::ScheduleConflict { name: name.clone() });
    }
    let previous = existing.as_ref().filter(|_| same_identity);
    let cadence_same = previous.is_some_and(|row| {
        row.cron == resource.entry.cron
            && row.timezone == resource.entry.timezone
            && row.jitter_secs == resource.entry.jitter_secs
    });
    let recovering = previous.is_some_and(|row| !row.target_ready && resource.target_ready);
    let next_fire_at = if cadence_same && !recovering {
        existing
            .as_ref()
            .map(|row| row.next_fire_at)
            .unwrap_or(resource.entry.next_fire_at)
    } else {
        resource.entry.next_fire_at
    };
    let paused = previous.is_some_and(|row| row.paused);
    let last_slot = previous.and_then(|row| row.last_slot.clone());
    let last_run_id = previous.and_then(|row| row.last_run_id.clone());
    if existing.is_some() {
        sqlx::query!(
            "DELETE FROM schedules WHERE org_id = $1 AND name = $2 AND source = 'resource'",
            org_id,
            name
        )
        .execute(&mut *conn)
        .await?;
    }
    let input = jsonb::value(&resource.input)?;
    let memory = jsonb::value(&resource.entry.memory)?;
    sqlx::query!(
        r#"
        INSERT INTO schedules (
            org_id, kind, owner, project, name, cron, timezone, input,
            operation, endpoint, overlap, jitter_secs, paused, next_fire_at,
            last_slot, last_run_id, source, input_json, resource_uid, target_ready, memory
        )
        VALUES (
            $1, 'agent', $2, $3, $4, $5, $6, NULL,
            $7, $8, $9, $10, $11, $12,
            $13, $14, 'resource', $15, $16, $17, $18
        )
        "#,
        org_id,
        resource.agent,
        resource.project,
        name,
        resource.entry.cron,
        resource.entry.timezone,
        resource.entry.operation,
        resource.entry.endpoint,
        resource.entry.overlap,
        resource.entry.jitter_secs,
        paused,
        next_fire_at,
        last_slot,
        last_run_id,
        input.as_ref(),
        resource.uid,
        resource.target_ready,
        memory.as_ref()
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes one standalone schedule.
///
/// `uid` of `None` deletes by name, for a completed relist that confirmed the
/// CR is gone. A UID deletes only the row still carrying that CR, so a stale
/// deletion event cannot remove a recreated resource.
pub async fn delete_resource(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
    uid: Option<&str>,
) -> Result<()> {
    lock_config(conn, org_id).await?;
    sqlx::query!(
        r#"
        DELETE FROM schedules
        WHERE org_id = $1 AND source = 'resource' AND name = $2
          AND ($3::text IS NULL OR resource_uid = $3)
        "#,
        org_id,
        name,
        uid
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Sets whether one resource schedule's target can be fired.
///
/// A UID that no longer matches is left unchanged. Pause is not touched.
pub async fn set_target_ready(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
    uid: &str,
    ready: bool,
) -> Result<()> {
    lock_config(conn, org_id).await?;
    sqlx::query!(
        r#"
        UPDATE schedules
        SET target_ready = $4, updated_at = now()
        WHERE org_id = $1 AND source = 'resource' AND name = $2 AND resource_uid = $3
        "#,
        org_id,
        name,
        uid,
        ready
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Every standalone schedule, as `(org_id, name)`, for a controller relist.
pub async fn list_resource_keys(conn: &mut PgConnection) -> Result<Vec<(String, String)>> {
    let rows = sqlx::query!(
        r#"SELECT org_id AS "org_id!", name AS "name!" FROM schedules WHERE source = 'resource'"#
    )
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(|row| (row.org_id, row.name)).collect())
}
/// Reads one schedule.
pub async fn get(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
    name: &str,
) -> Result<Option<ScheduleRow>> {
    Ok(sqlx::query_as!(
        ScheduleRow,
        r#"
        SELECT org_id, kind, owner, project, name, cron, timezone, input,
               operation, endpoint, overlap, jitter_secs, paused, next_fire_at,
               last_slot, last_run_id, updated_at, source, input_json,
               resource_uid, target_ready, memory
        FROM schedules
        WHERE org_id = $1 AND kind = $2 AND owner = $3 AND name = $4
        "#,
        org_id,
        kind,
        owner,
        name
    )
    .fetch_optional(conn)
    .await?)
}

/// One page of an org's schedules after the keyset position `after`, in key
/// order `(kind, owner, name)` (§12.6).
///
/// Keyset paging, as the other lists page: a schedule created or removed
/// between two pages cannot shift the rows the client has not seen yet.
pub async fn list_page(
    conn: &mut PgConnection,
    org_id: &str,
    after: Option<(&str, &str, &str)>,
    limit: i64,
) -> Result<Vec<ScheduleRow>> {
    let (kind, owner, name) = match after {
        Some((kind, owner, name)) => (Some(kind), Some(owner), Some(name)),
        None => (None, None, None),
    };
    Ok(sqlx::query_as!(
        ScheduleRow,
        r#"
        SELECT org_id, kind, owner, project, name, cron, timezone, input,
               operation, endpoint, overlap, jitter_secs, paused, next_fire_at,
               last_slot, last_run_id, updated_at, source, input_json,
               resource_uid, target_ready, memory
        FROM schedules
        WHERE org_id = $1
          AND ($2::text IS NULL OR (kind, owner, name) > ($2::text, $3::text, $4::text))
        ORDER BY kind, owner, name
        LIMIT $5
        "#,
        org_id,
        kind,
        owner,
        name,
        limit
    )
    .fetch_all(conn)
    .await?)
}

/// Claims up to `limit` schedules due at or before `now`.
///
/// `FOR UPDATE SKIP LOCKED` so two loops never fire one schedule. Paused
/// schedules are claimed too: the loop consumes their due slots as
/// `skipped_paused` (§12.6), so a pause never leaves a slot unaccounted for.
pub async fn claim_due(
    conn: &mut PgConnection,
    now: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<ScheduleRow>> {
    Ok(sqlx::query_as!(
        ScheduleRow,
        r#"
        SELECT org_id, kind, owner, project, name, cron, timezone, input,
               operation, endpoint, overlap, jitter_secs, paused, next_fire_at,
               last_slot, last_run_id, updated_at, source, input_json,
               resource_uid, target_ready, memory
        FROM schedules
        WHERE next_fire_at <= $1 AND target_ready
        ORDER BY next_fire_at
        LIMIT $2
        FOR UPDATE SKIP LOCKED
        "#,
        now,
        limit
    )
    .fetch_all(conn)
    .await?)
}
/// Records a taken slot and moves the schedule to its next fire time.
///
/// Returns false when the slot is not newer than the stored last_slot:
/// the slot was already taken, so the caller must not start another run.
#[allow(clippy::too_many_arguments)]
pub async fn record_fire(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
    name: &str,
    slot: &str,
    run_id: Option<&str>,
    next_fire_at: DateTime<Utc>,
) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE schedules
        SET last_slot = $5,
            last_run_id = COALESCE($6, last_run_id),
            next_fire_at = $7,
            updated_at = now()
        WHERE org_id = $1 AND kind = $2 AND owner = $3 AND name = $4
          AND (last_slot IS NULL OR last_slot < $5)
        "#,
        org_id,
        kind,
        owner,
        name,
        slot,
        run_id,
        next_fire_at
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Records the run a taken slot started.
///
/// A slot that already carries this run id is left alone, so attaching is
/// idempotent across a crash between the start and this write.
pub async fn attach_run(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
    name: &str,
    slot: &str,
    run_id: &str,
) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE schedules
        SET last_run_id = $6, updated_at = now()
        WHERE org_id = $1 AND kind = $2 AND owner = $3 AND name = $4
          AND last_slot = $5 AND (last_run_id IS NULL OR last_run_id <> $6)
        "#,
        org_id,
        kind,
        owner,
        name,
        slot,
        run_id
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Sets whether a schedule fires.
///
/// Returns false when no such schedule exists. Resuming recomputes
/// `next_fire_at` so the slots that pass while paused never fire.
pub async fn set_paused(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
    name: &str,
    paused: bool,
    next_fire_at: DateTime<Utc>,
) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE schedules
        SET paused = $5, next_fire_at = $6, updated_at = now()
        WHERE org_id = $1 AND kind = $2 AND owner = $3 AND name = $4
        "#,
        org_id,
        kind,
        owner,
        name,
        paused,
        next_fire_at
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Whether one schedule is paused right now; `None` when the row is gone.
///
/// The loop re-reads this between the claim and the fire, so a pause that
/// lands while a batch is in flight still stops that batch (§12.6).
pub async fn paused(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
    name: &str,
) -> Result<Option<bool>> {
    let paused = sqlx::query_scalar!(
        r#"
        SELECT paused FROM schedules
        WHERE org_id = $1 AND kind = $2 AND owner = $3 AND name = $4
        "#,
        org_id,
        kind,
        owner,
        name
    )
    .fetch_optional(conn)
    .await?;
    Ok(paused)
}

/// Whether any run of one schedule is still non-terminal (§12.6 overlap).
///
/// Runs carry `trigger.by = schedule:<org>/<kind>/<owner>/<name>`, so the
/// check matches every run the schedule started: a crash between the start
/// and the record, or a manual `:run-now`, cannot hide an active run. An
/// agent schedule looks at `tasks`; a workflow schedule at `workflow_runs`.
pub async fn previous_active(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    schedule_principal: &str,
) -> Result<bool> {
    let active = if kind == KIND_WORKFLOW {
        sqlx::query_scalar!(
            r#"SELECT EXISTS (
                SELECT 1 FROM workflow_runs
                WHERE org_id = $1 AND trigger ->> 'by' = $2
                  AND state IN ('pending', 'running')
            ) AS "active!""#,
            org_id,
            schedule_principal
        )
        .fetch_one(&mut *conn)
        .await?
    } else {
        sqlx::query_scalar!(
            r#"SELECT EXISTS (
                SELECT 1 FROM tasks
                WHERE org_id = $1 AND trigger ->> 'by' = $2
                  AND state IN ('pending', 'admitted', 'starting', 'running', 'canceling')
            ) AS "active!""#,
            org_id,
            schedule_principal
        )
        .fetch_one(&mut *conn)
        .await?
    };
    Ok(active)
}

/// Claims due slots except identities temporarily waiting for jitter or retry.
/// Identities are `org/kind/owner/name`, matching the scheduler's jitter key.
pub async fn claim_due_excluding(
    conn: &mut PgConnection,
    now: DateTime<Utc>,
    limit: i64,
    excluded: &[&str],
) -> Result<Vec<ScheduleRow>> {
    Ok(sqlx::query_as(
        "SELECT org_id, kind, owner, project, name, cron, timezone, input, operation, endpoint, overlap, jitter_secs, paused, next_fire_at, last_slot, last_run_id, updated_at, source, input_json, resource_uid, target_ready, memory FROM schedules WHERE next_fire_at <= $1 AND target_ready AND NOT ((org_id || '/' || kind || '/' || owner || '/' || name) = ANY($3::text[])) ORDER BY next_fire_at LIMIT $2 FOR UPDATE SKIP LOCKED",
    )
    .bind(now)
    .bind(limit)
    .bind(excluded)
    .fetch_all(conn)
    .await?)
}

/// Earliest slot outside the scheduler's temporary jitter/retry exclusions.
///
/// A resource whose target is not ready is not due: selecting it would spin.
pub async fn next_due_excluding(
    conn: &mut PgConnection,
    excluded: &[&str],
) -> Result<Option<DateTime<Utc>>> {
    Ok(sqlx::query_scalar(
        "SELECT min(next_fire_at) FROM schedules WHERE target_ready AND NOT ((org_id || '/' || kind || '/' || owner || '/' || name) = ANY($1::text[]))",
    )
    .bind(excluded)
    .fetch_one(conn)
    .await?)
}
