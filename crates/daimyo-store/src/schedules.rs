//! Queries over the `schedules` table: cron schedules mirrored from CRs (§12.6).
//!
//! The config controller replaces an owner's rows on every apply. The schedule
//! loop claims due rows and records the slot it took before the run starts, so
//! a slot fires at most once across replicas and restarts.
use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;

use crate::error::Result;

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
}

/// Replaces the schedules of one owner with `entries`.
///
/// An entry whose name already exists keeps its `paused`, `last_slot` and
/// `last_run_id`, and keeps its `next_fire_at` when the cron, timezone and
/// jitter are unchanged (§12.6). Entries absent from `entries` are deleted.
/// Deleting every entry removes the owner's schedules.
pub async fn replace_owner(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
    project: &str,
    entries: &[NewSchedule],
) -> Result<()> {
    let names: Vec<String> = entries.iter().map(|entry| entry.name.clone()).collect();
    sqlx::query!(
        r#"
        DELETE FROM schedules
        WHERE org_id = $1 AND kind = $2 AND owner = $3 AND name <> ALL($4)
        "#,
        org_id,
        kind,
        owner,
        &names
    )
    .execute(&mut *conn)
    .await?;
    for entry in entries {
        sqlx::query!(
            r#"
            INSERT INTO schedules (
                org_id, kind, owner, project, name, cron, timezone, input,
                operation, endpoint, overlap, jitter_secs, next_fire_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            ON CONFLICT (org_id, kind, owner, name) DO UPDATE
                SET project = EXCLUDED.project,
                    cron = EXCLUDED.cron,
                    timezone = EXCLUDED.timezone,
                    input = EXCLUDED.input,
                    operation = EXCLUDED.operation,
                    endpoint = EXCLUDED.endpoint,
                    overlap = EXCLUDED.overlap,
                    jitter_secs = EXCLUDED.jitter_secs,
                    next_fire_at = CASE
                        WHEN schedules.cron = EXCLUDED.cron
                         AND schedules.timezone = EXCLUDED.timezone
                         AND schedules.jitter_secs = EXCLUDED.jitter_secs
                        THEN schedules.next_fire_at
                        ELSE EXCLUDED.next_fire_at
                    END,
                    updated_at = now()
            "#,
            org_id,
            kind,
            owner,
            project,
            entry.name,
            entry.cron,
            entry.timezone,
            entry.input,
            entry.operation,
            entry.endpoint,
            entry.overlap,
            entry.jitter_secs,
            entry.next_fire_at
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Deletes every schedule of one owner. Deleting none is not an error.
pub async fn delete_owner(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
) -> Result<()> {
    sqlx::query!(
        "DELETE FROM schedules WHERE org_id = $1 AND kind = $2 AND owner = $3",
        org_id,
        kind,
        owner
    )
    .execute(conn)
    .await?;
    Ok(())
}
/// Reads one schedule.
pub async fn get(
    conn: &mut PgConnection,
    org_id: &str,
    kind: &str,
    owner: &str,
    name: &str,
) -> Result<Option<ScheduleRow>> {
    let row = sqlx::query!(
        r#"
        SELECT org_id, kind, owner, project, name, cron, timezone, input,
               operation, endpoint, overlap, jitter_secs, paused, next_fire_at,
               last_slot, last_run_id, updated_at
        FROM schedules
        WHERE org_id = $1 AND kind = $2 AND owner = $3 AND name = $4
        "#,
        org_id,
        kind,
        owner,
        name
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| ScheduleRow {
        org_id: row.org_id,
        kind: row.kind,
        owner: row.owner,
        project: row.project,
        name: row.name,
        cron: row.cron,
        timezone: row.timezone,
        input: row.input,
        operation: row.operation,
        endpoint: row.endpoint,
        overlap: row.overlap,
        jitter_secs: row.jitter_secs,
        paused: row.paused,
        next_fire_at: row.next_fire_at,
        last_slot: row.last_slot,
        last_run_id: row.last_run_id,
        updated_at: row.updated_at,
    }))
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
    let rows = sqlx::query!(
        r#"
        SELECT org_id, kind, owner, project, name, cron, timezone, input,
               operation, endpoint, overlap, jitter_secs, paused, next_fire_at,
               last_slot, last_run_id, updated_at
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
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| ScheduleRow {
            org_id: row.org_id,
            kind: row.kind,
            owner: row.owner,
            project: row.project,
            name: row.name,
            cron: row.cron,
            timezone: row.timezone,
            input: row.input,
            operation: row.operation,
            endpoint: row.endpoint,
            overlap: row.overlap,
            jitter_secs: row.jitter_secs,
            paused: row.paused,
            next_fire_at: row.next_fire_at,
            last_slot: row.last_slot,
            last_run_id: row.last_run_id,
            updated_at: row.updated_at,
        })
        .collect())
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
    let rows = sqlx::query!(
        r#"
        SELECT org_id, kind, owner, project, name, cron, timezone, input,
               operation, endpoint, overlap, jitter_secs, paused, next_fire_at,
               last_slot, last_run_id, updated_at
        FROM schedules
        WHERE next_fire_at <= $1
        ORDER BY next_fire_at
        LIMIT $2
        FOR UPDATE SKIP LOCKED
        "#,
        now,
        limit
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| ScheduleRow {
            org_id: row.org_id,
            kind: row.kind,
            owner: row.owner,
            project: row.project,
            name: row.name,
            cron: row.cron,
            timezone: row.timezone,
            input: row.input,
            operation: row.operation,
            endpoint: row.endpoint,
            overlap: row.overlap,
            jitter_secs: row.jitter_secs,
            paused: row.paused,
            next_fire_at: row.next_fire_at,
            last_slot: row.last_slot,
            last_run_id: row.last_run_id,
            updated_at: row.updated_at,
        })
        .collect())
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
        "SELECT org_id, kind, owner, project, name, cron, timezone, input, operation, endpoint, overlap, jitter_secs, paused, next_fire_at, last_slot, last_run_id, updated_at FROM schedules WHERE next_fire_at <= $1 AND NOT ((org_id || '/' || kind || '/' || owner || '/' || name) = ANY($3::text[])) ORDER BY next_fire_at LIMIT $2 FOR UPDATE SKIP LOCKED",
    )
    .bind(now)
    .bind(limit)
    .bind(excluded)
    .fetch_all(conn)
    .await?)
}

/// Earliest slot outside the scheduler's temporary jitter/retry exclusions.
pub async fn next_due_excluding(
    conn: &mut PgConnection,
    excluded: &[&str],
) -> Result<Option<DateTime<Utc>>> {
    Ok(sqlx::query_scalar(
        "SELECT min(next_fire_at) FROM schedules WHERE NOT ((org_id || '/' || kind || '/' || owner || '/' || name) = ANY($1::text[]))",
    )
    .bind(excluded)
    .fetch_one(conn)
    .await?)
}
