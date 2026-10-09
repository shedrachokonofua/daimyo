//! Queries over the `event_waits` table: steps waiting on events (§11, W2).
//!
//! A `waitEvent` step inserts one open row; the trigger consumer (§12.3)
//! matches inbound events against open rows by subject, evaluates the CEL
//! filter with `event` set, and records the match.

use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// One step waiting on an event.
#[derive(Clone, Debug, PartialEq)]
pub struct EventWaitRow {
    /// Wait id, a 26-character ULID.
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// NATS subject to match.
    pub subject: String,
    /// CEL filter evaluated with `event` set, if any.
    pub filter: Option<String>,
    /// The workflow run waiting on the event.
    pub workflow_run_id: String,
    /// Dotted path of the `waitEvent` step (W2).
    pub step_path: String,
    /// When the wait expires and the step fails.
    pub deadline: Option<DateTime<Utc>>,
    /// When an event matched, if one has.
    pub matched_at: Option<DateTime<Utc>>,
    /// When the row was created.
    pub created_at: DateTime<Utc>,
}

/// Inserts an open event wait.
#[allow(clippy::too_many_arguments)]
pub async fn insert(
    conn: &mut PgConnection,
    id: &str,
    org_id: &str,
    subject: &str,
    filter: Option<&str>,
    workflow_run_id: &str,
    step_path: &str,
    deadline: Option<DateTime<Utc>>,
) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO event_waits (
            id, org_id, subject, filter, workflow_run_id, step_path, deadline
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        "#,
        id,
        org_id,
        subject,
        filter,
        workflow_run_id,
        step_path,
        deadline
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one event wait.
pub async fn get(conn: &mut PgConnection, id: &str) -> Result<Option<EventWaitRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, subject, filter, workflow_run_id, step_path,
               deadline, matched_at, created_at
        FROM event_waits
        WHERE id = $1
        "#,
        id
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| EventWaitRow {
        id: row.id,
        org_id: row.org_id,
        subject: row.subject,
        filter: row.filter,
        workflow_run_id: row.workflow_run_id,
        step_path: row.step_path,
        deadline: row.deadline,
        matched_at: row.matched_at,
        created_at: row.created_at,
    }))
}

/// Lists the open waits on `subject`, oldest first.
///
/// The trigger consumer evaluates each row's filter and matches at most one
/// wait per step; `FOR UPDATE SKIP LOCKED` keeps two consumers from
/// matching the same row.
pub async fn list_open_by_subject(
    conn: &mut PgConnection,
    subject: &str,
) -> Result<Vec<EventWaitRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, org_id, subject, filter, workflow_run_id, step_path,
               deadline, matched_at, created_at
        FROM event_waits
        WHERE subject = $1 AND matched_at IS NULL
        ORDER BY created_at
        FOR UPDATE SKIP LOCKED
        "#,
        subject
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| EventWaitRow {
            id: row.id,
            org_id: row.org_id,
            subject: row.subject,
            filter: row.filter,
            workflow_run_id: row.workflow_run_id,
            step_path: row.step_path,
            deadline: row.deadline,
            matched_at: row.matched_at,
            created_at: row.created_at,
        })
        .collect())
}

/// Records that an event matched the wait; returns `false` when the wait
/// already matched, so a redelivered event cannot complete the step twice.
pub async fn mark_matched(conn: &mut PgConnection, id: &str) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE event_waits
        SET matched_at = now()
        WHERE id = $1 AND matched_at IS NULL
        "#,
        id
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Deletes an open wait, e.g. when its workflow run is cancelled.
pub async fn delete(conn: &mut PgConnection, id: &str) -> Result<()> {
    sqlx::query!("DELETE FROM event_waits WHERE id = $1", id)
        .execute(conn)
        .await?;
    Ok(())
}

/// Reads the open wait of one step, locking the row.
pub async fn get_open_for_step(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
) -> Result<Option<EventWaitRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, subject, filter, workflow_run_id, step_path,
               deadline, matched_at, created_at
        FROM event_waits
        WHERE workflow_run_id = $1 AND step_path = $2 AND matched_at IS NULL
        FOR UPDATE
        "#,
        workflow_run_id,
        step_path
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| EventWaitRow {
        id: row.id,
        org_id: row.org_id,
        subject: row.subject,
        filter: row.filter,
        workflow_run_id: row.workflow_run_id,
        step_path: row.step_path,
        deadline: row.deadline,
        matched_at: row.matched_at,
        created_at: row.created_at,
    }))
}

/// Deletes every still-open wait of a workflow run.
pub async fn delete_open_for_run(conn: &mut PgConnection, workflow_run_id: &str) -> Result<()> {
    sqlx::query!(
        "DELETE FROM event_waits WHERE workflow_run_id = $1 AND matched_at IS NULL",
        workflow_run_id
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads the matched wait of one step, if an event already completed it.
pub async fn latest_matched(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
) -> Result<Option<EventWaitRow>> {
    let row = sqlx::query!(
        r#"
        SELECT id, org_id, subject, filter, workflow_run_id, step_path,
               deadline, matched_at, created_at
        FROM event_waits
        WHERE workflow_run_id = $1 AND step_path = $2 AND matched_at IS NOT NULL
        ORDER BY matched_at DESC
        LIMIT 1
        "#,
        workflow_run_id,
        step_path
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| EventWaitRow {
        id: row.id,
        org_id: row.org_id,
        subject: row.subject,
        filter: row.filter,
        workflow_run_id: row.workflow_run_id,
        step_path: row.step_path,
        deadline: row.deadline,
        matched_at: row.matched_at,
        created_at: row.created_at,
    }))
}
