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
    let filter = crate::jsonb::text_opt(filter);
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
        filter.as_deref(),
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

/// Inserts an open event wait backed by a typed `TriggerSource` and optional
/// runtime `subscription_id` (released when the wait matches, times out, or cancels).
#[allow(clippy::too_many_arguments)]
pub async fn insert_with_source(
    conn: &mut PgConnection,
    id: &str,
    org_id: &str,
    subject: &str,
    source: &serde_json::Value,
    subscription_id: Option<&str>,
    filter: Option<&str>,
    workflow_run_id: &str,
    step_path: &str,
    deadline: Option<DateTime<Utc>>,
) -> Result<()> {
    let filter = crate::jsonb::text_opt(filter);
    sqlx::query(
        "INSERT INTO event_waits ( \
            id, org_id, subject, source, subscription_id, filter, workflow_run_id, step_path, deadline \
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
    )
    .bind(id)
    .bind(org_id)
    .bind(subject)
    .bind(source)
    .bind(subscription_id)
    .bind(filter.as_deref())
    .bind(workflow_run_id)
    .bind(step_path)
    .bind(deadline)
    .execute(conn)
    .await?;
    Ok(())
}

/// Locks and returns one open event wait by ID.
pub async fn get_open_by_id(conn: &mut PgConnection, id: &str) -> Result<Option<EventWaitRow>> {
    use sqlx::Row;
    let row = sqlx::query(
        "SELECT id, org_id, subject, filter, workflow_run_id, step_path, \
                deadline, matched_at, created_at \
         FROM event_waits \
         WHERE id = $1 AND matched_at IS NULL \
         FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| EventWaitRow {
        id: row.get("id"),
        org_id: row.get("org_id"),
        subject: row.get("subject"),
        filter: row.get("filter"),
        workflow_run_id: row.get("workflow_run_id"),
        step_path: row.get("step_path"),
        deadline: row.get("deadline"),
        matched_at: row.get("matched_at"),
        created_at: row.get("created_at"),
    }))
}

/// Lists open event waits whose `subject` contains NATS wildcards (`*` or `>`)
/// in `org_id` so wildcard waits match alongside exact waits.
pub async fn list_open_wildcard_for_org(
    conn: &mut PgConnection,
    org_id: &str,
) -> Result<Vec<EventWaitRow>> {
    use sqlx::Row;
    let rows = sqlx::query(
        "SELECT id, org_id, subject, filter, workflow_run_id, step_path, \
                deadline, matched_at, created_at \
         FROM event_waits \
         WHERE org_id = $1 AND matched_at IS NULL \
           AND (position('*' IN subject) > 0 OR position('>' IN subject) > 0) \
         ORDER BY created_at \
         FOR UPDATE",
    )
    .bind(org_id)
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| EventWaitRow {
            id: row.get("id"),
            org_id: row.get("org_id"),
            subject: row.get("subject"),
            filter: row.get("filter"),
            workflow_run_id: row.get("workflow_run_id"),
            step_path: row.get("step_path"),
            deadline: row.get("deadline"),
            matched_at: row.get("matched_at"),
            created_at: row.get("created_at"),
        })
        .collect())
}

/// Marks a wait matched, records `matched_event_id`, and returns any linked
/// `subscription_id` so the caller can release/delete it cleanly.
pub async fn mark_matched_returning_subscription(
    conn: &mut PgConnection,
    id: &str,
    event_id: &str,
) -> Result<Option<Option<String>>> {
    use sqlx::Row;
    let row = sqlx::query(
        "UPDATE event_waits \
         SET matched_at = now(), matched_event_id = $2 \
         WHERE id = $1 AND matched_at IS NULL \
         RETURNING subscription_id",
    )
    .bind(id)
    .bind(event_id)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|r| r.get("subscription_id")))
}

/// Returns linked `subscription_id`s for all still-open waits of a workflow run.
pub async fn open_subscription_ids_for_run(
    conn: &mut PgConnection,
    workflow_run_id: &str,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT subscription_id FROM event_waits \
         WHERE workflow_run_id = $1 AND matched_at IS NULL AND subscription_id IS NOT NULL",
    )
    .bind(workflow_run_id)
    .fetch_all(conn)
    .await?)
}
