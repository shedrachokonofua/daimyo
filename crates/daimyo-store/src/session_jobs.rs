//! Queries over session background jobs (§11a.9).
//!
//! A report is idempotent by `(session, generation, event id)` and monotone:
//! a terminal job stays terminal, and a later snapshot of that same terminal
//! state may only enrich output. Completions are separate rows. The caller
//! locks the session row before any method that writes, using
//! [`crate::sessions::lock_state`], so registration cannot race cooling or
//! close.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use daimyo_types::agent_result;
use daimyo_types::events::{CloudEvent, SESSION_JOB_V1, session_resource, session_subject, source};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, SessionId};
use daimyo_types::jobs::{
    BackgroundJob, JOB_OUTPUT_SNAPSHOT_MAX_BYTES, JobDelivery, JobKind, JobMode, JobOutputSnapshot,
    JobReport, JobState, scoped_job_id,
};
use daimyo_types::task::TaskState;

use crate::error::{Result, StoreError};
use crate::jsonb;
use crate::store::parse_id;
use crate::tasks::TaskRow;

/// What [`report`] did with one lifecycle snapshot.
#[derive(Clone, Debug, PartialEq)]
pub enum JobReportOutcome {
    /// The snapshot was stored and the revision advanced.
    Applied(BackgroundJob),
    /// This event id was already stored. The value is that stored snapshot.
    Duplicate(BackgroundJob),
    /// The report's generation is not the session's current generation.
    StaleGeneration,
    /// The job is already terminal in a different state. The value is the
    /// stored snapshot; execution was not reopened.
    Terminal(BackgroundJob),
    /// No session row exists.
    UnknownSession,
    /// `parentJobId` does not name a job of this session and generation.
    UnknownParent,
    /// The session is closed, so a new or live job cannot be registered.
    Closed,
}

/// What [`stop`] recorded.
#[derive(Clone, Debug, PartialEq)]
pub enum StopOutcome {
    /// The job was already terminal. Nothing changed.
    AlreadyTerminal(BackgroundJob),
    /// Stop intent is recorded. Native acknowledgement has not arrived.
    Stopping(BackgroundJob),
}

/// What [`acknowledge`] did with the claimed completions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckOutcome {
    /// Every named delivery is now delivered for this task.
    Delivered,
    /// This task already acknowledged every named delivery.
    Duplicate,
    /// A named delivery is not claimed by this task.
    NotClaimed,
    /// No named delivery exists on this session.
    Unknown,
}

/// One `session_jobs` row as the queries read it.
#[derive(Debug, sqlx::FromRow)]
struct JobSql {
    id: String,
    session_id: String,
    generation: String,
    native_id: String,
    revision: i64,
    kind: String,
    mode: Option<String>,
    origin_task: String,
    origin_turn: i32,
    parent_tool_call_id: String,
    parent_job_id: Option<String>,
    label: String,
    state: String,
    created_at: DateTime<Utc>,
    started_at: Option<DateTime<Utc>>,
    ended_at: Option<DateTime<Utc>>,
    command: Option<String>,
    cwd: Option<String>,
    exit_code: Option<i32>,
    summary: Option<String>,
    result: Option<Value>,
    output_cursor: Option<i64>,
    delivery_error: Option<String>,
    output_base_cursor: Option<i64>,
    output_text: Option<String>,
    output_eof: bool,
    child_task: Option<String>,
}

macro_rules! job_columns {
    () => {
        "id, session_id, generation, native_id, revision, kind, mode, \
         origin_task, origin_turn, parent_tool_call_id, parent_job_id, label, state, \
         created_at, started_at, ended_at, command, cwd, exit_code, summary, result, \
         output_cursor, delivery_error, output_base_cursor, output_text, output_eof, child_task"
    };
}

fn job_from(row: JobSql) -> Result<BackgroundJob> {
    let revision = u64::try_from(row.revision).map_err(|_| StoreError::InvalidValue {
        entity: "session job revision",
        value: row.revision.to_string(),
    })?;
    let origin_turn = u32::try_from(row.origin_turn).map_err(|_| StoreError::InvalidValue {
        entity: "session job origin turn",
        value: row.origin_turn.to_string(),
    })?;
    Ok(BackgroundJob {
        id: row.id,
        session: parse_id("session", row.session_id)?,
        generation: row.generation,
        native_id: row.native_id,
        revision,
        kind: parse_kind(&row.kind)?,
        mode: row.mode.as_deref().map(parse_mode).transpose()?,
        origin_task: row.origin_task,
        origin_turn,
        parent_tool_call_id: row.parent_tool_call_id,
        parent_job_id: row.parent_job_id,
        label: row.label,
        state: parse_state(&row.state)?,
        created_at: row.created_at,
        started_at: row.started_at,
        ended_at: row.ended_at,
        command: row.command,
        cwd: row.cwd,
        exit_code: row.exit_code,
        summary: row.summary,
        result: row.result,
        output_cursor: row
            .output_cursor
            .map(|cursor| u64::try_from(cursor).unwrap_or(0)),
        delivery_error: row.delivery_error,
        output_snapshot: match (row.output_base_cursor, row.output_text) {
            (Some(base), Some(text)) => Some(JobOutputSnapshot {
                base_cursor: u64::try_from(base).map_err(|_| StoreError::InvalidValue {
                    entity: "session job output base cursor",
                    value: base.to_string(),
                })?,
                text,
                eof: row.output_eof,
            }),
            (None, None) => None,
            _ => {
                return Err(StoreError::InvalidValue {
                    entity: "session job output snapshot",
                    value: "partially stored".to_owned(),
                });
            }
        },
        child_task: row.child_task,
    })
}

fn parse_kind(value: &str) -> Result<JobKind> {
    match value {
        "subagent" => Ok(JobKind::Subagent),
        "command" => Ok(JobKind::Command),
        "agent_call" => Ok(JobKind::AgentCall),
        "swarm_message" => Ok(JobKind::SwarmMessage),
        "swarm_item" => Ok(JobKind::SwarmItem),
        "session_alarm" => Ok(JobKind::SessionAlarm),
        other => Err(StoreError::InvalidValue {
            entity: "session job kind",
            value: other.to_owned(),
        }),
    }
}

fn parse_mode(value: &str) -> Result<JobMode> {
    match value {
        "service" => Ok(JobMode::Service),
        other => Err(StoreError::InvalidValue {
            entity: "session job mode",
            value: other.to_owned(),
        }),
    }
}

fn parse_state(value: &str) -> Result<JobState> {
    match value {
        "running" => Ok(JobState::Running),
        "stopping" => Ok(JobState::Stopping),
        "succeeded" => Ok(JobState::Succeeded),
        "failed" => Ok(JobState::Failed),
        "canceled" => Ok(JobState::Canceled),
        "lost" => Ok(JobState::Lost),
        other => Err(StoreError::InvalidValue {
            entity: "session job state",
            value: other.to_owned(),
        }),
    }
}

fn kind_text(kind: JobKind) -> &'static str {
    kind.as_str()
}

fn mode_text(mode: Option<JobMode>) -> Option<&'static str> {
    mode.map(JobMode::as_wire)
}

fn state_text(state: JobState) -> &'static str {
    state.as_str()
}

async fn load_job(
    conn: &mut PgConnection,
    session: &SessionId,
    id: &str,
) -> Result<Option<BackgroundJob>> {
    let row = sqlx::query_as::<_, JobSql>(concat!(
        "SELECT ",
        job_columns!(),
        " FROM session_jobs WHERE session_id = $1 AND id = $2"
    ))
    .bind(session.as_str())
    .bind(id)
    .fetch_optional(conn)
    .await?;
    row.map(job_from).transpose()
}

async fn load_native(
    conn: &mut PgConnection,
    session: &SessionId,
    generation: &str,
    native_id: &str,
) -> Result<Option<BackgroundJob>> {
    let row = sqlx::query_as::<_, JobSql>(concat!(
        "SELECT ",
        job_columns!(),
        " FROM session_jobs ",
        "WHERE session_id = $1 AND generation = $2 AND native_id = $3"
    ))
    .bind(session.as_str())
    .bind(generation)
    .bind(jsonb::text(native_id).as_ref())
    .fetch_optional(conn)
    .await?;
    row.map(job_from).transpose()
}

/// The registered job named by a runtime generation and native child id.
///
/// This is the only origin a background tool call may claim. A missing row,
/// a different generation, or a terminal job is `None`: the caller must not
/// substitute a later running turn.
pub async fn live_native(
    conn: &mut PgConnection,
    session: &SessionId,
    generation: &str,
    native_id: &str,
) -> Result<Option<BackgroundJob>> {
    let Some(job) = load_native(conn, session, generation, native_id).await? else {
        return Ok(None);
    };
    Ok((!job.state.is_terminal()).then_some(job))
}

/// Applies one lifecycle report.
///
/// The caller holds the session row lock. A repeated `event_id` returns the
/// snapshot stored for it. A stale generation is refused. A terminal job
/// accepts another snapshot only when the state is unchanged, and then only
/// to fill output fields.
pub async fn report(
    conn: &mut PgConnection,
    session: &SessionId,
    report: &JobReport,
) -> Result<JobReportOutcome> {
    // The job snapshot is the only output carrier: a report never repeats the
    // retained tail in a parallel field, so there is one window to validate.
    validate_output(&report.job.output_snapshot)?;
    if report.job.session != *session || report.job.generation != report.generation {
        return Ok(JobReportOutcome::StaleGeneration);
    }
    let Some((org, current, closed)) = session_fence(conn, session).await? else {
        return Ok(JobReportOutcome::UnknownSession);
    };
    if current.as_deref() != Some(report.generation.as_str()) {
        return Ok(JobReportOutcome::StaleGeneration);
    }
    if let Some(job) = event_job(conn, session, &report.generation, &report.event_id).await? {
        return Ok(JobReportOutcome::Duplicate(job));
    }
    if let Some(parent) = report.job.parent_job_id.as_deref() {
        let known = parent_exists(conn, session, &report.generation, parent).await?;
        if !known {
            return Ok(JobReportOutcome::UnknownParent);
        }
    }
    let existing = load_native(conn, session, &report.generation, &report.job.native_id).await?;
    let output = report.job.output_snapshot.as_ref();
    let job = match existing {
        Some(existing) if existing.state.is_terminal() && existing.state != report.job.state => {
            record_event(conn, session, &org, report, &existing.id).await?;
            return Ok(JobReportOutcome::Terminal(existing));
        }
        Some(existing) if existing.state.is_terminal() => {
            validate_output_window(existing.output_snapshot.as_ref(), output)?;
            enrich(conn, session, &existing, &report.job).await?
        }
        Some(existing) => {
            validate_output_window(existing.output_snapshot.as_ref(), output)?;
            advance(conn, session, &existing, &report.job).await?
        }
        None if closed => return Ok(JobReportOutcome::Closed),
        None => insert_job(conn, session, &org, &report.job).await?,
    };
    record_event(conn, session, &org, report, &job.id).await?;
    if job.state.is_terminal() {
        ensure_delivery(conn, session, &org, &job).await?;
    }
    Ok(JobReportOutcome::Applied(job))
}

/// Every job of the session, oldest first.
pub async fn list(conn: &mut PgConnection, session: &SessionId) -> Result<Vec<BackgroundJob>> {
    let rows = sqlx::query_as::<_, JobSql>(concat!(
        "SELECT ",
        job_columns!(),
        " FROM session_jobs WHERE session_id = $1 ORDER BY created_at, id"
    ))
    .bind(session.as_str())
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(job_from).collect()
}

/// One job, or `None` when this session has no such id.
pub async fn get(
    conn: &mut PgConnection,
    session: &SessionId,
    job_id: &str,
) -> Result<Option<BackgroundJob>> {
    load_job(conn, session, job_id).await
}

/// Whether cooling and eviction must treat the session as busy (§11a.9).
///
/// True when a native job is `running` or `stopping`, or a completion is
/// `pending` or `claimed`. A live `agent_call` job does not count: its child
/// runs in its own pod, so nothing in this session's pod must stay alive
/// (§11a.9). Delivered, refused, and suppressed completions do not count.
pub async fn busy(conn: &mut PgConnection, session: &SessionId) -> Result<bool> {
    let busy = sqlx::query_scalar!(
        r#"SELECT (
               EXISTS (
                   SELECT 1 FROM session_jobs
                   WHERE session_id = $1 AND state IN ('running', 'stopping')
                     AND kind <> 'agent_call'
               ) OR EXISTS (
                   SELECT 1 FROM session_job_deliveries
                   WHERE session_id = $1 AND state IN ('pending', 'claimed')
               )
           ) AS "busy!""#,
        session.as_str()
    )
    .fetch_one(conn)
    .await?;
    Ok(busy)
}

/// Records stop intent.
///
/// A live job moves to `stopping`. An already terminal job is returned
/// unchanged. `None` means the session has no such job.
pub async fn stop(
    conn: &mut PgConnection,
    session: &SessionId,
    job_id: &str,
) -> Result<Option<StopOutcome>> {
    let Some(job) = load_job(conn, session, job_id).await? else {
        return Ok(None);
    };
    if job.state.is_terminal() {
        return Ok(Some(StopOutcome::AlreadyTerminal(job)));
    }
    if job.state == JobState::Stopping {
        return Ok(Some(StopOutcome::Stopping(job)));
    }
    let row = sqlx::query_as::<_, JobSql>(concat!(
        "UPDATE session_jobs SET state = 'stopping', revision = revision + 1, updated_at = now() ",
        "WHERE session_id = $1 AND id = $2 AND state = 'running' ",
        "RETURNING ",
        job_columns!()
    ))
    .bind(session.as_str())
    .bind(job_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Ok(load_job(conn, session, job_id)
            .await?
            .map(StopOutcome::AlreadyTerminal));
    };
    Ok(Some(StopOutcome::Stopping(job_from(row)?)))
}

/// Claims at most `limit` pending completions for `task`, oldest first.
///
/// Already claimed or delivered rows are not returned. Pass the batch size
/// the turn can carry. A limit below one claims nothing.
pub async fn claim_completions(
    conn: &mut PgConnection,
    session: &SessionId,
    task_id: &str,
    limit: i64,
) -> Result<Vec<JobDelivery>> {
    if limit < 1 {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        "UPDATE session_job_deliveries AS d \
         SET state = 'claimed', claimed_by = $2, claimed_at = now() \
         WHERE d.id IN ( \
             SELECT id FROM session_job_deliveries \
             WHERE session_id = $1 AND state = 'pending' \
             ORDER BY created_at, id \
             LIMIT $3 \
             FOR UPDATE \
         ) \
         RETURNING d.id, d.job_id",
        session.as_str(),
        task_id,
        limit
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut deliveries = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(job) = load_job(conn, session, &row.job_id).await? else {
            continue;
        };
        deliveries.push(JobDelivery { id: row.id, job });
    }
    Ok(deliveries)
}

/// Moves deliveries claimed by `from_task` onto `to_task`.
///
/// Completion admission claims before the turn id exists. The delivery ids
/// stay the same, so acknowledgement matches the task that received them.
pub async fn reassign_claim(
    conn: &mut PgConnection,
    session: &SessionId,
    from_task: &str,
    to_task: &str,
    ids: &[&str],
) -> Result<u64> {
    if ids.is_empty() || from_task == to_task {
        return Ok(0);
    }
    let moved = sqlx::query!(
        "UPDATE session_job_deliveries \
         SET claimed_by = $3 \
         WHERE session_id = $1 AND claimed_by = $2 AND state = 'claimed' \
           AND id = ANY($4::text[])",
        session.as_str(),
        from_task,
        to_task,
        ids as &[&str]
    )
    .execute(&mut *conn)
    .await?;
    Ok(moved.rows_affected())
}
/// Deliveries already claimed by `task`.
///
/// Claims nothing. A retried or job-origin turn uses this to see the batch it
/// already holds. One turn's claims are bounded by the claim that created them.
pub async fn load_claimed(
    conn: &mut PgConnection,
    session: &SessionId,
    task: &str,
) -> Result<Vec<JobDelivery>> {
    let rows = sqlx::query!(
        "SELECT id, job_id FROM session_job_deliveries \
         WHERE session_id = $1 AND state = 'claimed' AND claimed_by = $2 \
         ORDER BY created_at, id",
        session.as_str(),
        task
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut deliveries = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(job) = load_job(conn, session, &row.job_id).await? else {
            continue;
        };
        deliveries.push(JobDelivery { id: row.id, job });
    }
    Ok(deliveries)
}

/// Returns deliveries claimed by `task` to `pending`.
///
/// Used when that turn fails, is canceled, or its placeholder batch rolls
/// back. Delivered rows stay delivered. Returns how many rows changed.
pub async fn release_claims(
    conn: &mut PgConnection,
    session: &SessionId,
    task: &str,
) -> Result<u64> {
    let result = sqlx::query!(
        "UPDATE session_job_deliveries \
         SET state = 'pending', claimed_by = NULL, claimed_at = NULL \
         WHERE session_id = $1 AND state = 'claimed' AND claimed_by = $2",
        session.as_str(),
        task
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected())
}

/// Cold, unexpired sessions that hold a pending completion, oldest session
/// first, at most `limit` (§11a.9).
///
/// A background agent call finishes in its own pod, so its parent may have
/// gone cold. The session supervisor warms each one to deliver the result. A
/// delivery that an admission refused is `refused`, not `pending`, so it does
/// not appear here.
pub async fn cold_with_pending(conn: &mut PgConnection, limit: i64) -> Result<Vec<SessionId>> {
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT s.id FROM sessions s \
         WHERE s.state = 'cold' AND s.expires_at > now() \
           AND EXISTS ( \
               SELECT 1 FROM session_job_deliveries d \
               WHERE d.session_id = s.id AND d.state = 'pending' \
           ) \
         ORDER BY s.id LIMIT $1",
    )
    .bind(limit)
    .fetch_all(conn)
    .await?;
    ids.into_iter().map(|id| parse_id("session", id)).collect()
}

/// Delivery ids awaiting an admitted completion turn, oldest first.
pub async fn pending_delivery_ids(
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<Vec<String>> {
    delivery_ids(conn, session, "pending").await
}

/// Delivery ids held by an admission refusal, oldest first.
pub async fn refused_delivery_ids(
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<Vec<String>> {
    delivery_ids(conn, session, "refused").await
}

async fn delivery_ids(
    conn: &mut PgConnection,
    session: &SessionId,
    state: &str,
) -> Result<Vec<String>> {
    let rows = sqlx::query!(
        "SELECT id FROM session_job_deliveries          WHERE session_id = $1 AND state = $2          ORDER BY created_at, id",
        session.as_str(),
        state
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.into_iter().map(|row| row.id).collect())
}

/// Marks deliveries refused by admission.
///
/// Rows must be `pending` or `claimed`. A claimed row is unclaimed first, so a
/// later acknowledgement by the old task fails as not claimed. Delivered and
/// suppressed rows are left untouched. The reason is durable on each delivery
/// and copied to its job snapshot's `delivery_error`. Lifecycle and output
/// reports never return a refused delivery to `pending`; only
/// [`clear_delivery_refusal`] does. Returns how many rows changed.
pub async fn mark_delivery_refused(
    conn: &mut PgConnection,
    session: &SessionId,
    ids: &[&str],
    reason: &str,
) -> Result<u64> {
    if ids.is_empty() {
        return Ok(0);
    }
    let reason = jsonb::text(reason);
    let refused = sqlx::query!(
        "UPDATE session_job_deliveries          SET state = 'refused', claimed_by = NULL, claimed_at = NULL,              refused_reason = $3, refused_at = now()          WHERE session_id = $1 AND id = ANY($2::text[]) AND state IN ('pending', 'claimed')          RETURNING job_id",
        session.as_str(),
        ids as &[&str],
        reason.as_ref()
    )
    .fetch_all(&mut *conn)
    .await?;
    if refused.is_empty() {
        return Ok(0);
    }
    let job_ids: Vec<&str> = refused.iter().map(|row| row.job_id.as_str()).collect();
    sqlx::query!(
        "UPDATE session_jobs          SET delivery_error = $3, updated_at = now()          WHERE session_id = $1 AND id = ANY($2::text[])",
        session.as_str(),
        &job_ids as &[&str],
        reason.as_ref()
    )
    .execute(&mut *conn)
    .await?;
    Ok(u64::try_from(refused.len()).unwrap_or(u64::MAX))
}

/// Returns refused deliveries to `pending` for an explicit retry.
///
/// The caller invokes this only after a new admitted attempt or a known
/// policy, budget, or configuration change. Lifecycle and output reports do
/// not call it. The refusal reason is cleared from both the delivery and its
/// job snapshot. Returns how many rows changed.
pub async fn clear_delivery_refusal(
    conn: &mut PgConnection,
    session: &SessionId,
    ids: &[&str],
) -> Result<u64> {
    if ids.is_empty() {
        return Ok(0);
    }
    let cleared = sqlx::query!(
        "UPDATE session_job_deliveries          SET state = 'pending', refused_reason = NULL, refused_at = NULL          WHERE session_id = $1 AND id = ANY($2::text[]) AND state = 'refused'          RETURNING job_id",
        session.as_str(),
        ids as &[&str]
    )
    .fetch_all(&mut *conn)
    .await?;
    if cleared.is_empty() {
        return Ok(0);
    }
    let job_ids: Vec<&str> = cleared.iter().map(|row| row.job_id.as_str()).collect();
    sqlx::query!(
        "UPDATE session_jobs          SET delivery_error = NULL, updated_at = now()          WHERE session_id = $1 AND id = ANY($2::text[])",
        session.as_str(),
        &job_ids as &[&str]
    )
    .execute(&mut *conn)
    .await?;
    Ok(u64::try_from(cleared.len()).unwrap_or(u64::MAX))
}

/// Acknowledges the deliveries of `job_ids` when each is claimed by `task`.
///
/// The runtime sends the job id, not the delivery id. An unknown job, a
/// pending delivery, or a delivery claimed by another task fails the whole
/// call and writes nothing.
pub async fn acknowledge_jobs(
    conn: &mut PgConnection,
    session: &SessionId,
    task: &str,
    job_ids: &[&str],
) -> Result<AckOutcome> {
    if job_ids.is_empty() {
        return Ok(AckOutcome::Unknown);
    }
    let rows = sqlx::query!(
        "SELECT id FROM session_job_deliveries \
         WHERE session_id = $1 AND job_id = ANY($2::text[])",
        session.as_str(),
        job_ids as &[&str]
    )
    .fetch_all(&mut *conn)
    .await?;
    if rows.len() != job_ids.len() {
        return Ok(AckOutcome::Unknown);
    }
    let ids: Vec<&str> = rows.iter().map(|row| row.id.as_str()).collect();
    acknowledge(conn, session, task, &ids).await
}

/// Acknowledges claimed completions by their delivery ids.
///
/// Every id must be claimed by, or already delivered by, `task`. Claimed rows
/// settle in one update and delivered rows stay delivered, so a mixed set is a
/// retry rather than a refusal. One id that belongs to another task, or that
/// is still pending or refused, fails the whole call and changes nothing.
pub async fn acknowledge(
    conn: &mut PgConnection,
    session: &SessionId,
    task: &str,
    ids: &[&str],
) -> Result<AckOutcome> {
    if ids.is_empty() {
        return Ok(AckOutcome::Unknown);
    }
    let rows = sqlx::query!(
        "SELECT id, state, claimed_by FROM session_job_deliveries \
         WHERE session_id = $1 AND id = ANY($2::text[])",
        session.as_str(),
        ids as &[&str]
    )
    .fetch_all(&mut *conn)
    .await?;
    if rows.len() != ids.len() {
        return Ok(AckOutcome::Unknown);
    }
    let delivered = rows
        .iter()
        .all(|row| row.state == "delivered" && row.claimed_by.as_deref() == Some(task));
    if delivered {
        return Ok(AckOutcome::Duplicate);
    }
    let settled = rows.iter().all(|row| {
        row.claimed_by.as_deref() == Some(task)
            && (row.state == "claimed" || row.state == "delivered")
    });
    if !settled {
        return Ok(AckOutcome::NotClaimed);
    }
    let updated = sqlx::query!(
        "UPDATE session_job_deliveries \
         SET state = 'delivered', delivered_at = now() \
         WHERE session_id = $1 AND id = ANY($2::text[]) AND state = 'claimed' AND claimed_by = $3",
        session.as_str(),
        ids as &[&str],
        task
    )
    .execute(conn)
    .await?;
    Ok(if updated.rows_affected() == 0 {
        AckOutcome::Duplicate
    } else {
        AckOutcome::Delivered
    })
}

/// Suppresses every pending completion of the session.
///
/// Claimed completions stay claimed: a turn that already holds them must
/// finish or be reconciled by its owner. Returns how many rows changed.
pub async fn suppress(conn: &mut PgConnection, session: &SessionId, reason: &str) -> Result<u64> {
    let reason = jsonb::text(reason);
    let result = sqlx::query!(
        "UPDATE session_job_deliveries \
         SET state = 'suppressed', suppressed_reason = $2 \
         WHERE session_id = $1 AND state = 'pending'",
        session.as_str(),
        reason.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected())
}

/// Suppresses pending and refused completions whose origin turn is in
/// `dropped_turns`.
///
/// The dropped turn numbers are stored. A job from one of those turns that is
/// still running cannot create a new pending delivery when it later finishes.
/// A refused completion is suppressed too, so an explicit refusal clear can
/// never resurrect it into the rewound conversation. Claimed rows stay with
/// the turn that holds them.
pub async fn suppress_origin_turns(
    conn: &mut PgConnection,
    session: &SessionId,
    dropped_turns: &[i32],
) -> Result<u64> {
    if dropped_turns.is_empty() {
        return Ok(0);
    }
    let result = sqlx::query!(
        "UPDATE session_job_deliveries AS d \
         SET state = 'suppressed', suppressed_reason = 'rewind', \
             refused_reason = NULL, refused_at = NULL \
         FROM session_jobs j \
         WHERE d.job_id = j.id AND d.session_id = $1 \
           AND d.state IN ('pending', 'refused') \
           AND j.origin_turn = ANY($2::int[])",
        session.as_str(),
        dropped_turns
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "INSERT INTO session_job_suppressed_turns (session_id, origin_turn) \
         SELECT $1, turn FROM unnest($2::int[]) AS turn \
         ON CONFLICT (session_id, origin_turn) DO NOTHING",
        session.as_str(),
        dropped_turns
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected())
}

/// Marks every live job of `generation` lost and suppresses its pending
/// completions.
///
/// Other generations are untouched. The caller passes the generation that
/// disappeared, not the generation that replaced it.
pub async fn lost_generation(
    conn: &mut PgConnection,
    session: &SessionId,
    generation: &str,
) -> Result<Vec<BackgroundJob>> {
    let rows = sqlx::query_as::<_, JobSql>(concat!(
        "UPDATE session_jobs ",
        "SET state = 'lost', ended_at = COALESCE(ended_at, now()), ",
        "revision = revision + 1, updated_at = now() ",
        "WHERE session_id = $1 AND generation = $2 AND state IN ('running', 'stopping') ",
        "RETURNING ",
        job_columns!()
    ))
    .bind(session.as_str())
    .bind(generation)
    .fetch_all(&mut *conn)
    .await?;
    let jobs: Vec<BackgroundJob> = rows.into_iter().map(job_from).collect::<Result<_>>()?;
    if !jobs.is_empty() {
        let ids: Vec<&str> = jobs.iter().map(|job| job.id.as_str()).collect();
        sqlx::query!(
            "UPDATE session_job_deliveries \
             SET state = 'suppressed', suppressed_reason = 'lost' \
             WHERE session_id = $1 AND state = 'pending' AND job_id = ANY($2::text[])",
            session.as_str(),
            &ids as &[&str]
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(jobs)
}

/// Marks every live native job of the session `canceled` or `lost`.
///
/// Close and expiry call this under the session lock. Other states are left
/// unchanged. `agent_call` jobs are not ended here: they end when their child
/// task does (see [`stop_agent_calls`]). Pending completions of the returned
/// jobs are suppressed. The caller emits one durable event per returned
/// snapshot.
pub async fn end_live(
    conn: &mut PgConnection,
    session: &SessionId,
    state: JobState,
) -> Result<Vec<BackgroundJob>> {
    let terminal = match state {
        JobState::Canceled => "canceled",
        JobState::Lost => "lost",
        _ => {
            return Err(StoreError::InvalidValue {
                entity: "session job end state",
                value: state.as_str().to_owned(),
            });
        }
    };
    let rows = sqlx::query_as::<_, JobSql>(concat!(
        "UPDATE session_jobs ",
        "SET state = $2, ended_at = COALESCE(ended_at, now()), ",
        "revision = revision + 1, updated_at = now() ",
        "WHERE session_id = $1 AND state IN ('running', 'stopping') AND kind <> 'agent_call' ",
        "RETURNING ",
        job_columns!()
    ))
    .bind(session.as_str())
    .bind(terminal)
    .fetch_all(&mut *conn)
    .await?;
    let jobs: Vec<BackgroundJob> = rows.into_iter().map(job_from).collect::<Result<_>>()?;
    if !jobs.is_empty() {
        let ids: Vec<&str> = jobs.iter().map(|job| job.id.as_str()).collect();
        sqlx::query!(
            "UPDATE session_job_deliveries \
             SET state = 'suppressed', suppressed_reason = $3 \
             WHERE session_id = $1 AND state = 'pending' AND job_id = ANY($2::text[])",
            session.as_str(),
            &ids as &[&str],
            terminal
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(jobs)
}

/// Registers the job of a background agent call (§11a.9).
///
/// The caller holds the session row lock. The job id is
/// `scoped_job_id(session, ENGINE_GENERATION, child_task)`, so a replay of the
/// same admission returns the stored row instead of inserting a second one.
/// Fails with [`StoreError::InvalidValue`] for a job that is not an
/// `agent_call` under [`daimyo_types::jobs::ENGINE_GENERATION`].
pub async fn register_agent_call(
    conn: &mut PgConnection,
    session: &SessionId,
    org: &str,
    job: &BackgroundJob,
) -> Result<BackgroundJob> {
    if job.kind != JobKind::AgentCall
        || job.generation != daimyo_types::jobs::ENGINE_GENERATION
        || job.child_task.is_none()
    {
        return Err(StoreError::InvalidValue {
            entity: "agent call job",
            value: job.id.clone(),
        });
    }
    let id = scoped_job_id(session, &job.generation, &jsonb::text(&job.native_id));
    if let Some(existing) = load_job(conn, session, &id).await? {
        return Ok(existing);
    }
    insert_job(conn, session, org, job).await
}

/// Moves every live `agent_call` job of the session to `stopping` and returns
/// them, so close and expiry can cancel each child (§11a.9).
///
/// The caller holds the session row lock. A job already `stopping` is
/// returned unchanged. Each job ends when its child task does
/// ([`settle_agent_call`]).
pub async fn stop_agent_calls(
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<Vec<BackgroundJob>> {
    sqlx::query(
        "UPDATE session_jobs SET state = 'stopping', revision = revision + 1, updated_at = now() \
         WHERE session_id = $1 AND kind = 'agent_call' AND state = 'running'",
    )
    .bind(session.as_str())
    .execute(&mut *conn)
    .await?;
    let rows = sqlx::query_as::<_, JobSql>(concat!(
        "SELECT ",
        job_columns!(),
        " FROM session_jobs WHERE session_id = $1 AND kind = 'agent_call' AND state = 'stopping' ",
        "ORDER BY created_at, id"
    ))
    .bind(session.as_str())
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(job_from).collect()
}

/// Settles the `agent_call` job of a background child that became terminal
/// (§11a.9).
///
/// Takes the session row lock first, so the order is session, then
/// deliveries. The job moves to the state that matches the child
/// (`succeeded`→`succeeded`, `failed`/`timed_out`/`needs_review`→`failed`,
/// `canceled`→`canceled`, `lost`→`lost`), carries the shared
/// [`agent_result::render`] wrapper as its `result`, and gets one `pending`
/// delivery, or a `suppressed` one with reason `closed` when the session is
/// closed. The `daimyo.session.job.v1` event is appended and the session
/// supervisor is woken, so a cold parent is warmed to receive it.
///
/// Returns `None` when `child` has no job or the job is already terminal, so
/// settling twice changes nothing.
pub async fn settle_agent_call(
    conn: &mut PgConnection,
    child: &TaskRow,
) -> Result<Option<(SessionId, BackgroundJob)>> {
    let session: Option<String> = sqlx::query_scalar(
        "SELECT session_id FROM session_jobs WHERE kind = 'agent_call' AND child_task = $1",
    )
    .bind(&child.id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(session) = session else {
        return Ok(None);
    };
    let session: SessionId = parse_id("session", session)?;
    // Lock order: session, then deliveries.
    let Some((session_state, _)) = crate::sessions::lock_state(conn, &session).await? else {
        return Ok(None);
    };
    let Some(row) = crate::sessions::get(conn, &session).await? else {
        return Ok(None);
    };
    let id = scoped_job_id(&session, daimyo_types::jobs::ENGINE_GENERATION, &child.id);
    let Some(job) = load_job(conn, &session, &id).await? else {
        return Ok(None);
    };
    if job.state.is_terminal() {
        return Ok(None);
    }
    let (state, summary, body) = child_outcome(child);
    let result = agent_result::render(&child.agent, &child.id, &child.state.to_string(), &body);
    let updated = sqlx::query_as::<_, JobSql>(concat!(
        "UPDATE session_jobs SET state = $3, revision = revision + 1, ",
        "ended_at = COALESCE(ended_at, now()), summary = COALESCE($4, summary), result = $5, ",
        "updated_at = now() ",
        "WHERE session_id = $1 AND id = $2 AND state IN ('running', 'stopping') ",
        "RETURNING ",
        job_columns!()
    ))
    .bind(session.as_str())
    .bind(&id)
    .bind(state_text(state))
    .bind(jsonb::text_opt(summary.as_deref()).as_deref())
    .bind(jsonb::value(&Value::String(result))?.as_ref())
    .fetch_one(&mut *conn)
    .await?;
    let job = job_from(updated)?;
    if session_state.is_terminal() {
        sqlx::query(
            "INSERT INTO session_job_deliveries (id, org_id, session_id, job_id, state, suppressed_reason) \
             VALUES ($1, $2, $3, $4, 'suppressed', 'closed') ON CONFLICT (job_id) DO NOTHING",
        )
        .bind(format!("del-{}", job.id))
        .bind(&row.org_id)
        .bind(session.as_str())
        .bind(&job.id)
        .execute(&mut *conn)
        .await?;
    } else {
        ensure_delivery(conn, &session, &row.org_id, &job).await?;
    }
    append_job_event(conn, &row, &job).await?;
    crate::log_wake::notify_session(conn, session.as_str()).await?;
    crate::log_wake::notify_work(conn, "sessions").await?;
    Ok(Some((session, job)))
}

/// How a terminal child maps onto its job: the job state, the summary a
/// failure carries, and the body wrapped into the job's `result`.
fn child_outcome(child: &TaskRow) -> (JobState, Option<String>, String) {
    let state = child.state;
    let reason = child
        .failure_message
        .clone()
        .or_else(|| {
            child.blocked.as_ref().and_then(|blocked| {
                blocked["details"]
                    .as_str()
                    .or_else(|| blocked["reason"].as_str())
                    .map(str::to_owned)
            })
        })
        .unwrap_or_default();
    let described = if reason.is_empty() {
        state.to_string()
    } else {
        format!("{state}: {reason}")
    };
    match state {
        TaskState::Succeeded => {
            let body = match child.result.as_ref() {
                Some(result) => result["text"]
                    .as_str()
                    .map_or_else(|| result.to_string(), str::to_owned),
                None => String::new(),
            };
            (JobState::Succeeded, None, body)
        }
        TaskState::Canceled => (JobState::Canceled, None, described),
        TaskState::Lost => (JobState::Lost, None, described),
        _ => (
            JobState::Failed,
            Some(format!("child task {described}")),
            described,
        ),
    }
}

/// Appends the durable `daimyo.session.job.v1` snapshot event for `job` to
/// the session log and the outbox.
///
/// The one builder of that event: the engine and [`settle_agent_call`] both
/// call it, so every snapshot has the same source, subject and subject path.
pub async fn append_job_event(
    conn: &mut PgConnection,
    row: &crate::sessions::SessionRow,
    job: &BackgroundJob,
) -> Result<()> {
    let org: OrgName = row.org()?;
    let project: ProjectName = parse_id("project", row.project.clone())?;
    let agent: AgentName = parse_id("agent", row.agent.clone())?;
    let session = row.session_id()?;
    let event = CloudEvent::new(
        source(&org, &project),
        session_resource(&agent, &session),
        SESSION_JOB_V1,
        0,
        serde_json::to_value(job).unwrap_or(Value::Null),
    );
    crate::sessions::append_event(
        conn,
        &session,
        event,
        Some(&session_subject(&org, &project, &agent, &session)),
    )
    .await?;
    Ok(())
}

async fn session_fence(
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<Option<(String, Option<String>, bool)>> {
    let row = sqlx::query!(
        "SELECT org_id, job_generation, state FROM sessions WHERE id = $1",
        session.as_str()
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| (row.org_id, row.job_generation, row.state == "closed")))
}

async fn event_job(
    conn: &mut PgConnection,
    session: &SessionId,
    generation: &str,
    event_id: &str,
) -> Result<Option<BackgroundJob>> {
    let event_id = jsonb::text(event_id);
    let job_id = sqlx::query_scalar!(
        "SELECT job_id FROM session_job_events \
         WHERE session_id = $1 AND generation = $2 AND event_id = $3",
        session.as_str(),
        generation,
        event_id.as_ref()
    )
    .fetch_optional(&mut *conn)
    .await?;
    match job_id {
        Some(job_id) => load_job(conn, session, &job_id).await,
        None => Ok(None),
    }
}

async fn parent_exists(
    conn: &mut PgConnection,
    session: &SessionId,
    generation: &str,
    parent: &str,
) -> Result<bool> {
    let parent = jsonb::text(parent);
    let exists = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM session_jobs
               WHERE session_id = $1 AND generation = $2 AND id = $3
           ) AS "exists!""#,
        session.as_str(),
        generation,
        parent.as_ref()
    )
    .fetch_one(conn)
    .await?;
    Ok(exists)
}

async fn insert_job(
    conn: &mut PgConnection,
    session: &SessionId,
    org: &str,
    job: &BackgroundJob,
) -> Result<BackgroundJob> {
    let cursor = job
        .output_cursor
        .and_then(|cursor| i64::try_from(cursor).ok());
    let output = job.output_snapshot.as_ref();
    let output_base = output.and_then(|snapshot| i64::try_from(snapshot.base_cursor).ok());
    let output_text = output.map(|snapshot| jsonb::text(&snapshot.text));
    let output_eof = output.is_some_and(|snapshot| snapshot.eof);
    let native_id = jsonb::text(&job.native_id);
    let id = scoped_job_id(session, &job.generation, &native_id);
    let result = jsonb::value_opt(job.result.as_ref())?;
    let row = sqlx::query_as::<_, JobSql>(concat!(
        "INSERT INTO session_jobs ( ",
        "id, org_id, session_id, generation, native_id, revision, kind, mode, ",
        "origin_task, origin_turn, parent_tool_call_id, parent_job_id, label, state, ",
        "created_at, started_at, ended_at, command, cwd, exit_code, summary, result, ",
        "output_cursor, delivery_error, output_base_cursor, output_text, output_eof, child_task) ",
        "VALUES ($1, $2, $3, $4, $5, 1, $6, $7, $8, $9, $10, $11, $12, $13, ",
        "$14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27) ",
        "RETURNING ",
        job_columns!()
    ))
    .bind(&id)
    .bind(org)
    .bind(session.as_str())
    .bind(&job.generation)
    .bind(native_id.as_ref())
    .bind(kind_text(job.kind))
    .bind(mode_text(job.mode))
    .bind(&job.origin_task)
    .bind(i32::try_from(job.origin_turn).unwrap_or(i32::MAX))
    .bind(jsonb::text(&job.parent_tool_call_id).as_ref())
    .bind(jsonb::text_opt(job.parent_job_id.as_deref()).as_deref())
    .bind(jsonb::text(&job.label).as_ref())
    .bind(state_text(job.state))
    .bind(job.created_at)
    .bind(job.started_at)
    .bind(job.ended_at)
    .bind(jsonb::text_opt(job.command.as_deref()).as_deref())
    .bind(jsonb::text_opt(job.cwd.as_deref()).as_deref())
    .bind(job.exit_code)
    .bind(jsonb::text_opt(job.summary.as_deref()).as_deref())
    .bind(result.as_deref())
    .bind(cursor)
    .bind(jsonb::text_opt(job.delivery_error.as_deref()).as_deref())
    .bind(output_base)
    .bind(output_text.as_deref())
    .bind(output_eof)
    .bind(
        job.child_task
            .as_deref()
            .filter(|_| job.kind == JobKind::AgentCall),
    )
    .fetch_one(conn)
    .await?;
    job_from(row)
}

async fn advance(
    conn: &mut PgConnection,
    session: &SessionId,
    existing: &BackgroundJob,
    next: &BackgroundJob,
) -> Result<BackgroundJob> {
    let cursor = next
        .output_cursor
        .and_then(|cursor| i64::try_from(cursor).ok())
        .or(existing
            .output_cursor
            .and_then(|cursor| i64::try_from(cursor).ok()));
    let output = next.output_snapshot.as_ref();
    let output_base = output
        .and_then(|snapshot| i64::try_from(snapshot.base_cursor).ok())
        .or(existing
            .output_snapshot
            .as_ref()
            .and_then(|snapshot| i64::try_from(snapshot.base_cursor).ok()));
    let output_text = output.map(|snapshot| snapshot.text.as_str()).or(existing
        .output_snapshot
        .as_ref()
        .map(|snapshot| snapshot.text.as_str()));
    let output_eof = output.is_some_and(|snapshot| snapshot.eof)
        || existing
            .output_snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.eof);
    let output_text = output_text.map(jsonb::text);
    let result = jsonb::value_opt(next.result.as_ref())?;
    let row = sqlx::query_as::<_, JobSql>(concat!(
        "UPDATE session_jobs SET ",
        "revision = revision + 1, state = CASE WHEN state = 'stopping' AND $3 = 'running' THEN 'stopping' ELSE $3 END, mode = COALESCE($4, mode), ",
        "label = $5, started_at = COALESCE(started_at, $6), ",
        "ended_at = COALESCE($7, ended_at), command = COALESCE($8, command), ",
        "cwd = COALESCE($9, cwd), exit_code = COALESCE($10, exit_code), ",
        "summary = COALESCE($11, summary), result = COALESCE($12, result), ",
        "output_cursor = $13, delivery_error = COALESCE($14, delivery_error), ",
        "output_base_cursor = $15, output_text = $16, output_eof = $17, ",
        "updated_at = now() ",
        "WHERE session_id = $1 AND id = $2 AND state IN ('running', 'stopping') ",
        "RETURNING ", job_columns!()
    ))
    .bind(session.as_str())
    .bind(&existing.id)
    .bind(state_text(next.state))
    .bind(mode_text(next.mode))
    .bind(jsonb::text(&next.label).as_ref())
    .bind(next.started_at)
    .bind(next.ended_at.or(terminal_stamp(next)))
    .bind(jsonb::text_opt(next.command.as_deref()).as_deref())
    .bind(jsonb::text_opt(next.cwd.as_deref()).as_deref())
    .bind(next.exit_code)
    .bind(jsonb::text_opt(next.summary.as_deref()).as_deref())
    .bind(result.as_deref())
    .bind(cursor)
    .bind(jsonb::text_opt(next.delivery_error.as_deref()).as_deref())
    .bind(output_base)
    .bind(output_text.as_deref())
    .bind(output_eof)
    .fetch_one(conn)
    .await?;
    job_from(row)
}

async fn enrich(
    conn: &mut PgConnection,
    session: &SessionId,
    existing: &BackgroundJob,
    next: &BackgroundJob,
) -> Result<BackgroundJob> {
    let cursor = next
        .output_cursor
        .and_then(|cursor| i64::try_from(cursor).ok());
    let output = next.output_snapshot.as_ref();
    let output_base = output
        .and_then(|snapshot| i64::try_from(snapshot.base_cursor).ok())
        .or(existing
            .output_snapshot
            .as_ref()
            .and_then(|snapshot| i64::try_from(snapshot.base_cursor).ok()));
    let output_text = output.map(|snapshot| snapshot.text.as_str()).or(existing
        .output_snapshot
        .as_ref()
        .map(|snapshot| snapshot.text.as_str()));
    let output_eof = output.is_some_and(|snapshot| snapshot.eof)
        || existing
            .output_snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.eof);
    let output_text = output_text.map(jsonb::text);
    let result = jsonb::value_opt(next.result.as_ref())?;
    let row = sqlx::query_as::<_, JobSql>(concat!(
        "UPDATE session_jobs SET ",
        "revision = revision + 1, ",
        "summary = COALESCE($3, summary), result = COALESCE($4, result), ",
        "output_cursor = COALESCE($5, output_cursor), ",
        "exit_code = COALESCE($6, exit_code), ",
        "command = COALESCE($7, command), cwd = COALESCE($8, cwd), ",
        "output_base_cursor = $10, output_text = $11, output_eof = $12, ",
        "updated_at = now() ",
        "WHERE session_id = $1 AND id = $2 AND state = $9 ",
        "RETURNING ",
        job_columns!()
    ))
    .bind(session.as_str())
    .bind(&existing.id)
    .bind(jsonb::text_opt(next.summary.as_deref()).as_deref())
    .bind(result.as_deref())
    .bind(cursor)
    .bind(next.exit_code)
    .bind(jsonb::text_opt(next.command.as_deref()).as_deref())
    .bind(jsonb::text_opt(next.cwd.as_deref()).as_deref())
    .bind(state_text(existing.state))
    .bind(output_base)
    .bind(output_text.as_deref())
    .bind(output_eof)
    .fetch_one(conn)
    .await?;
    job_from(row)
}

fn snapshot_end(snapshot: &JobOutputSnapshot) -> Result<u64> {
    let text_len = u64::try_from(snapshot.text.len()).map_err(|_| StoreError::InvalidValue {
        entity: "session job output snapshot",
        value: "negative length".to_owned(),
    })?;
    snapshot
        .base_cursor
        .checked_add(text_len)
        .ok_or_else(|| StoreError::InvalidValue {
            entity: "session job output snapshot",
            value: "cursor overflow".to_owned(),
        })
}

fn validate_output(snapshot: &Option<JobOutputSnapshot>) -> Result<()> {
    let Some(snapshot) = snapshot else {
        return Ok(());
    };
    if snapshot.text.len() > JOB_OUTPUT_SNAPSHOT_MAX_BYTES {
        return Err(StoreError::InvalidValue {
            entity: "session job output snapshot",
            value: format!("{} bytes", snapshot.text.len()),
        });
    }
    snapshot_end(snapshot)?;
    Ok(())
}

fn validate_output_window(
    existing: Option<&JobOutputSnapshot>,
    next: Option<&JobOutputSnapshot>,
) -> Result<()> {
    validate_output(&next.cloned())?;
    let (Some(existing), Some(next)) = (existing, next) else {
        return Ok(());
    };
    let existing_end = snapshot_end(existing)?;
    let next_end = snapshot_end(next)?;
    // The stored tail holds three-byte U+FFFD where the report held a one-byte
    // NUL, so the reported end can be this far behind the stored one.
    let replaced = existing.text.matches('\u{FFFD}').count() as u64;
    if next.base_cursor < existing.base_cursor
        || next_end < existing_end.saturating_sub(2 * replaced)
    {
        return Err(StoreError::InvalidValue {
            entity: "session job output snapshot",
            value: format!(
                "window {}..{} regresses {}..{}",
                next.base_cursor, next_end, existing.base_cursor, existing_end
            ),
        });
    }
    if existing.eof && !next.eof {
        return Err(StoreError::InvalidValue {
            entity: "session job output snapshot",
            value: "eof regressed".to_owned(),
        });
    }
    Ok(())
}

fn terminal_stamp(job: &BackgroundJob) -> Option<DateTime<Utc>> {
    if job.state.is_terminal() {
        Some(job.ended_at.unwrap_or_else(Utc::now))
    } else {
        None
    }
}

async fn record_event(
    conn: &mut PgConnection,
    session: &SessionId,
    org: &str,
    report: &JobReport,
    job_id: &str,
) -> Result<()> {
    let event_id = jsonb::text(&report.event_id);
    sqlx::query!(
        "INSERT INTO session_job_events (session_id, org_id, generation, event_id, job_id) \
         VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (session_id, generation, event_id) DO NOTHING",
        session.as_str(),
        org,
        report.generation,
        event_id.as_ref(),
        job_id
    )
    .execute(conn)
    .await?;
    Ok(())
}

async fn ensure_delivery(
    conn: &mut PgConnection,
    session: &SessionId,
    org: &str,
    job: &BackgroundJob,
) -> Result<()> {
    let suppressed = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM session_job_suppressed_turns
               WHERE session_id = $1 AND origin_turn = $2
           ) AS "suppressed!""#,
        session.as_str(),
        i32::try_from(job.origin_turn).unwrap_or(i32::MAX)
    )
    .fetch_one(&mut *conn)
    .await?;
    if suppressed {
        return Ok(());
    }
    let id = format!("del-{}", job.id);
    sqlx::query!(
        "INSERT INTO session_job_deliveries (id, org_id, session_id, job_id, state) \
         VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (job_id) DO NOTHING",
        id,
        org,
        session.as_str(),
        job.id,
        "pending"
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Enqueues one engine-owned swarm delivery (`swarm_message` or `swarm_item`)
/// on a member session so `queue_completion_batch` coalesces and wakes it
/// (SPEC-0005 §5.3).
///
/// Inserts a terminal `Succeeded` row in `session_jobs` under
/// [`daimyo_types::jobs::ENGINE_GENERATION`] and a `pending` row in
/// `session_job_deliveries`, returning the delivery id.
#[allow(clippy::too_many_arguments)]
pub async fn enqueue_swarm_delivery(
    conn: &mut PgConnection,
    session: &SessionId,
    org: &str,
    kind: JobKind,
    native_id: &str,
    label: &str,
    summary: &str,
    result_payload: Value,
) -> Result<String> {
    let now = Utc::now();
    let origin_task = if kind == JobKind::SessionAlarm {
        "alarm"
    } else {
        "swarm"
    };
    let job = BackgroundJob {
        id: scoped_job_id(session, daimyo_types::jobs::ENGINE_GENERATION, native_id),
        session: session.clone(),
        generation: daimyo_types::jobs::ENGINE_GENERATION.to_owned(),
        native_id: native_id.to_owned(),
        revision: 1,
        kind,
        mode: None,
        origin_task: origin_task.to_owned(),
        origin_turn: 0,
        parent_tool_call_id: native_id.to_owned(),
        parent_job_id: None,
        label: label.to_owned(),
        state: JobState::Succeeded,
        created_at: now,
        started_at: Some(now),
        ended_at: Some(now),
        command: None,
        cwd: None,
        exit_code: None,
        summary: Some(summary.to_owned()),
        result: Some(result_payload),
        output_cursor: None,
        delivery_error: None,
        output_snapshot: None,
        child_task: None,
    };
    let stored = insert_job(&mut *conn, session, org, &job).await?;
    let delivery_id = format!("del-{}", stored.id);
    sqlx::query!(
        "INSERT INTO session_job_deliveries (id, org_id, session_id, job_id, state) \
         VALUES ($1, $2, $3, $4, 'pending') \
         ON CONFLICT (job_id) DO NOTHING",
        delivery_id,
        org,
        session.as_str(),
        stored.id,
    )
    .execute(&mut *conn)
    .await?;
    Ok(delivery_id)
}

/// Whether `session` holds any `pending` or `claimed` non-native delivery
/// (`agent_call`, `swarm_message`, `swarm_item`, or `session_alarm`).
///
/// Used so cold sessions wake and deliver engine-owned wakes (swarms and alarms)
/// even when the agent does not opt in to native `backgroundJobs` (SPEC-0005).
pub async fn has_non_native_deliveries(
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<bool> {
    let exists = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM session_job_deliveries d
               JOIN session_jobs j ON j.id = d.job_id
               WHERE d.session_id = $1
                 AND d.state IN ('pending', 'claimed')
                 AND j.kind NOT IN ('subagent', 'command')
           ) AS "exists!""#,
        session.as_str()
    )
    .fetch_one(conn)
    .await?;
    Ok(exists)
}

/// Registers a durable remote sandbox command job under [`daimyo_types::jobs::ENGINE_GENERATION`]
/// so it survives runner restarts, prevents slot parking/release while live, and
/// wakes cold sessions on completion. Idempotent by `(session, engine, native_id)`.
#[allow(clippy::too_many_arguments)]
pub async fn register_remote_command(
    conn: &mut PgConnection,
    session: &SessionId,
    org: &str,
    native_id: &str,
    command: &str,
    cwd: &str,
    tool_call_id: &str,
    label: &str,
) -> Result<BackgroundJob> {
    let id = scoped_job_id(session, daimyo_types::jobs::ENGINE_GENERATION, native_id);
    if let Some(existing) = load_job(conn, session, &id).await? {
        return Ok(existing);
    }
    let now = Utc::now();
    let job = BackgroundJob {
        id,
        session: session.clone(),
        generation: daimyo_types::jobs::ENGINE_GENERATION.to_owned(),
        native_id: native_id.to_owned(),
        revision: 1,
        kind: JobKind::Command,
        mode: None,
        origin_task: "remote".to_owned(),
        origin_turn: 0,
        parent_tool_call_id: if tool_call_id.is_empty() {
            native_id.to_owned()
        } else {
            tool_call_id.to_owned()
        },
        parent_job_id: None,
        label: if label.is_empty() {
            command.chars().take(80).collect()
        } else {
            label.to_owned()
        },
        state: JobState::Running,
        created_at: now,
        started_at: Some(now),
        ended_at: None,
        command: Some(command.to_owned()),
        cwd: (!cwd.is_empty()).then(|| cwd.to_owned()),
        exit_code: None,
        summary: None,
        result: None,
        output_cursor: Some(0),
        delivery_error: None,
        output_snapshot: None,
        child_task: None,
    };
    insert_job(conn, session, org, &job).await
}

/// Settles a durable remote sandbox command job (idempotent; terminal rows stay
/// terminal), creates a delivery row (suppressed if session closed), appends
/// `daimyo.session.job.v1`, and wakes cold sessions.
#[allow(clippy::too_many_arguments)]
pub async fn settle_remote_command(
    conn: &mut PgConnection,
    session: &SessionId,
    native_id: &str,
    state: JobState,
    exit_code: Option<i32>,
    summary: &str,
    output_cursor: Option<u64>,
) -> Result<Option<BackgroundJob>> {
    let Some((session_state, _)) = crate::sessions::lock_state(conn, session).await? else {
        return Ok(None);
    };
    let Some(row) = crate::sessions::get(conn, session).await? else {
        return Ok(None);
    };
    let id = scoped_job_id(session, daimyo_types::jobs::ENGINE_GENERATION, native_id);
    let Some(existing) = load_job(conn, session, &id).await? else {
        return Ok(None);
    };
    if existing.state.is_terminal() {
        return Ok(Some(existing));
    }
    let updated = sqlx::query_as::<_, JobSql>(concat!(
        "UPDATE session_jobs SET state = $3, revision = revision + 1, ",
        "ended_at = COALESCE(ended_at, now()), exit_code = $4, summary = $5, ",
        "output_cursor = COALESCE($6, output_cursor), updated_at = now() ",
        "WHERE session_id = $1 AND id = $2 AND state IN ('running', 'stopping') ",
        "RETURNING ",
        job_columns!()
    ))
    .bind(session.as_str())
    .bind(&id)
    .bind(state_text(state))
    .bind(exit_code)
    .bind(summary)
    .bind(output_cursor.and_then(|c| i64::try_from(c).ok()))
    .fetch_optional(&mut *conn)
    .await?;
    let Some(updated) = updated else {
        return Ok(None);
    };
    let job = job_from(updated)?;
    if session_state.is_terminal() {
        sqlx::query(
            "INSERT INTO session_job_deliveries (id, org_id, session_id, job_id, state, suppressed_reason) \
             VALUES ($1, $2, $3, $4, 'suppressed', 'closed') ON CONFLICT (job_id) DO NOTHING",
        )
        .bind(format!("del-{}", job.id))
        .bind(&row.org_id)
        .bind(session.as_str())
        .bind(&job.id)
        .execute(&mut *conn)
        .await?;
    } else {
        ensure_delivery(conn, session, &row.org_id, &job).await?;
    }
    append_job_event(conn, &row, &job).await?;
    crate::log_wake::notify_session(conn, session.as_str()).await?;
    crate::log_wake::notify_work(conn, "sessions").await?;
    Ok(Some(job))
}

/// Whether `session` has any live engine-owned remote command job.
pub async fn has_live_remote_commands(conn: &mut PgConnection, session: &str) -> Result<bool> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
             SELECT 1 FROM session_jobs \
             WHERE session_id = $1 AND generation = 'engine' AND kind = 'command' \
               AND state IN ('running', 'stopping'))",
    )
    .bind(session)
    .fetch_one(conn)
    .await?;
    Ok(exists)
}

/// Live engine-owned remote command jobs across orgs, for the sweeper to poll
/// and settle when cold, when their sandbox pod died, or when their container
/// job directory disappeared. Returns `(org_id, session_id, native_id, created_at)`.
pub async fn live_remote_commands(
    conn: &mut PgConnection,
    limit: i64,
) -> Result<Vec<(String, String, String, DateTime<Utc>)>> {
    Ok(sqlx::query_as(
        "SELECT org_id, session_id, native_id, created_at FROM session_jobs \
         WHERE generation = 'engine' AND kind = 'command' \
           AND state IN ('running', 'stopping') \
         ORDER BY created_at LIMIT $1",
    )
    .bind(limit)
    .fetch_all(conn)
    .await?)
}

/// Finish all supervised commands that lost their volume, including their logs.
pub async fn lose_remote_commands(conn: &mut PgConnection, session: &str) -> Result<()> {
    let ids:Vec<String>=sqlx::query_scalar("SELECT native_id FROM session_jobs WHERE session_id=$1 AND generation='engine' AND kind='command' AND state IN ('running','stopping')")
    .bind(session).fetch_all(&mut *conn).await?;
    if !ids.is_empty() {
        let session = SessionId::new(session)
            .map_err(|e| crate::StoreError::invalid_id("session", session.to_owned(), e))?;
        for id in ids {
            settle_remote_command(
                conn,
                &session,
                &id,
                JobState::Lost,
                None,
                "lost: sandbox restarted",
                None,
            )
            .await?;
        }
    }
    Ok(())
}
