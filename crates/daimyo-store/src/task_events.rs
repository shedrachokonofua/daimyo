//! Queries over the `task_events` table (§8.1, §12.5).

use sqlx::postgres::PgConnection;

use daimyo_types::events::CloudEvent;
use daimyo_types::ids::TaskId;

use crate::error::{Result, StoreError};

/// One appended task event.
#[derive(Clone, Debug, PartialEq)]
pub struct EventRow {
    /// The per-task sequence, also the SSE id (§12.5).
    pub sequence: i64,
    /// The CloudEvent that was appended.
    pub event: CloudEvent,
}

/// Lists a task's events with a sequence greater than `after`, oldest first.
pub async fn list_after(
    conn: &mut PgConnection,
    task: &TaskId,
    after: Option<i64>,
    limit: i64,
) -> Result<Vec<EventRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT sequence, event
        FROM task_events
        WHERE task_id = $1 AND ($2::bigint IS NULL OR sequence > $2)
        ORDER BY sequence ASC
        LIMIT $3
        "#,
        task.as_str(),
        after,
        limit
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            let event: CloudEvent =
                serde_json::from_value(row.event).map_err(|_| StoreError::InvalidValue {
                    entity: "task event",
                    value: "not a CloudEvent".to_owned(),
                })?;
            Ok::<_, StoreError>(EventRow {
                sequence: row.sequence,
                event,
            })
        })
        .collect::<Result<Vec<_>>>()
}

/// Appends a non-transition event, assigning the next per-task sequence and
/// mirroring it into the outbox on `subject`.
///
/// State changes go through [`crate::tasks::transition`]; this is for progress
/// events the engine relays without moving the task (§8.4).
pub async fn append_progress(
    conn: &mut PgConnection,
    task: &TaskId,
    mut event: CloudEvent,
    subject: &str,
) -> Result<i64> {
    let row = sqlx::query!(
        r#"
        UPDATE tasks
        SET next_sequence = next_sequence + 1
        WHERE id = $1
        RETURNING org_id, next_sequence - 1 AS "sequence!"
        "#,
        task.as_str()
    )
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| StoreError::NotFound {
        entity: "task",
        id: task.to_string(),
    })?;

    event.sequence = row.sequence;
    let payload = serde_json::to_value(&event).expect("event is serializable");
    sqlx::query!(
        r#"
        INSERT INTO task_events (task_id, org_id, sequence, event)
        VALUES ($1, $2, $3, $4)
        "#,
        task.as_str(),
        row.org_id,
        row.sequence,
        payload
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        r#"
        INSERT INTO outbox (org_id, subject, event)
        VALUES ($1, $2, $3)
        "#,
        row.org_id,
        subject,
        payload
    )
    .execute(&mut *conn)
    .await?;
    // The same transaction, so a listener sees the event the moment it commits.
    crate::log_wake::notify_task(conn, task.as_str()).await?;
    // Progress of a session's turn belongs in the session stream too; see the
    // same announcement on a task's state transition.
    if let Some(session) = task_session(conn, task).await? {
        crate::log_wake::notify_session(conn, &session).await?;
    }
    Ok(row.sequence)
}

/// The session a task belongs to, if it is one of a session's turns.
///
/// A one-shot task has no session, so the answer is `None`. `session_id` is a
/// nullable column; the cast is what lets that NULL decode as `None` instead of
/// failing the read.
async fn task_session(conn: &mut PgConnection, task: &TaskId) -> Result<Option<String>> {
    let found: Option<Option<String>> =
        sqlx::query_scalar("SELECT session_id::text FROM tasks WHERE id = $1")
            .bind(task.as_str())
            .fetch_optional(&mut *conn)
            .await
            .map_err(Into::<crate::error::StoreError>::into)?;
    Ok(found.flatten())
}

/// Counts a task's stored events of CloudEvent type `event_type`.
///
/// The engine counts the agent events it already relayed, so a resubscribed
/// stream's replay is not appended a second time (§8.5).
pub async fn count_of_type(
    conn: &mut PgConnection,
    task: &TaskId,
    event_type: &str,
) -> Result<i64> {
    let count = sqlx::query_scalar!(
        r#"
        SELECT count(*) AS "count!"
        FROM task_events
        WHERE task_id = $1 AND event->>'type' = $2
        "#,
        task.as_str(),
        event_type
    )
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// The latest `daimyo.task.state.v1` event that moved the task into `state`.
///
/// An adopter reads when the task entered `canceling`, and why, so it
/// continues the cancellation grace instead of restarting or skipping it
/// (§8.5).
pub async fn last_state_event(
    conn: &mut PgConnection,
    task: &TaskId,
    state: &str,
) -> Result<Option<CloudEvent>> {
    let event = sqlx::query_scalar!(
        r#"
        SELECT event
        FROM task_events
        WHERE task_id = $1
          AND event->>'type' = $2
          AND event->'data'->>'state' = $3
        ORDER BY sequence DESC
        LIMIT 1
        "#,
        task.as_str(),
        daimyo_types::events::TASK_STATE_V1,
        state
    )
    .fetch_optional(conn)
    .await?;
    event
        .map(|event| {
            serde_json::from_value(event).map_err(|_| StoreError::InvalidValue {
                entity: "task event",
                value: "not a CloudEvent".to_owned(),
            })
        })
        .transpose()
}

/// Returns the latest event recorded for `task`, if any.
pub async fn latest_for_task(conn: &mut PgConnection, task: &TaskId) -> Result<Option<EventRow>> {
    use sqlx::Row;
    let row = sqlx::query(
        "SELECT sequence, event FROM task_events \
         WHERE task_id = $1 ORDER BY sequence DESC LIMIT 1",
    )
    .bind(task.as_str())
    .fetch_optional(conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let sequence: i64 = row.try_get("sequence")?;
    let raw: serde_json::Value = row.try_get("event")?;
    let event: CloudEvent = serde_json::from_value(raw).map_err(|_| StoreError::InvalidValue {
        entity: "task event",
        value: "not a CloudEvent".to_owned(),
    })?;
    Ok(Some(EventRow { sequence, event }))
}

/// Returns the highest recorded sequence number for `task` (`0` if none).
pub async fn head_sequence(conn: &mut PgConnection, task: &TaskId) -> Result<i64> {
    let seq: i64 =
        sqlx::query_scalar("SELECT COALESCE(MAX(sequence), 0) FROM task_events WHERE task_id = $1")
            .bind(task.as_str())
            .fetch_one(conn)
            .await?;
    Ok(seq)
}

/// Reads recent durable events of `task`, oldest first within the returned
/// window, along with whether more matching events exist beyond `limit`.
///
/// When `after` is `None`, returns the latest `limit` matching events via a
/// reverse scan of the `(task_id, sequence)` primary key (reversed into
/// ascending order before returning). When `after` is `Some(seq)`, returns up
/// to `limit` matching events strictly after `seq` in ascending order. When
/// `kinds` is non-empty, only `daimyo.task.event.v1` events whose `data.type`
/// is in `kinds` are returned.
pub async fn list_recent(
    conn: &mut PgConnection,
    task: &TaskId,
    after: Option<i64>,
    kinds: Option<&[String]>,
    limit: i64,
) -> Result<(Vec<EventRow>, bool)> {
    use sqlx::Row;

    let kinds = kinds.filter(|k| !k.is_empty());
    let fetch_limit = limit.saturating_add(1);
    let mut rows = match after {
        None => {
            sqlx::query(
                "SELECT sequence, event \
                 FROM task_events \
                 WHERE task_id = $1 \
                   AND ($2::text[] IS NULL \
                        OR (event->>'type' = $3 AND event->'data'->>'type' = ANY($2))) \
                 ORDER BY sequence DESC \
                 LIMIT $4",
            )
            .bind(task.as_str())
            .bind(kinds)
            .bind(daimyo_types::events::TASK_EVENT_V1)
            .bind(fetch_limit)
            .fetch_all(conn)
            .await?
        }
        Some(after_seq) => {
            sqlx::query(
                "SELECT sequence, event \
                 FROM task_events \
                 WHERE task_id = $1 \
                   AND sequence > $2 \
                   AND ($3::text[] IS NULL \
                        OR (event->>'type' = $4 AND event->'data'->>'type' = ANY($3))) \
                 ORDER BY sequence ASC \
                 LIMIT $5",
            )
            .bind(task.as_str())
            .bind(after_seq)
            .bind(kinds)
            .bind(daimyo_types::events::TASK_EVENT_V1)
            .bind(fetch_limit)
            .fetch_all(conn)
            .await?
        }
    };

    let cap = usize::try_from(limit.max(0)).unwrap_or(0);
    let has_more = rows.len() > cap;
    rows.truncate(cap);
    if after.is_none() {
        rows.reverse();
    }

    let events = rows
        .into_iter()
        .map(|row| {
            let sequence: i64 = row.try_get("sequence")?;
            let raw: serde_json::Value = row.try_get("event")?;
            let mut event: CloudEvent =
                serde_json::from_value(raw).map_err(|_| StoreError::InvalidValue {
                    entity: "task event",
                    value: "not a CloudEvent".to_owned(),
                })?;
            event.sequence = sequence;
            Ok(EventRow { sequence, event })
        })
        .collect::<Result<Vec<_>>>()?;

    Ok((events, has_more))
}

/// Reads up to `limit` latest matching durable events for each task id in
/// `task_ids` in one indexed `LATERAL` query, returned in ascending sequence
/// order per task.
pub async fn list_recent_many(
    conn: &mut PgConnection,
    task_ids: &[String],
    kinds: Option<&[String]>,
    limit: i64,
) -> Result<std::collections::BTreeMap<String, Vec<EventRow>>> {
    use sqlx::Row;

    let mut out: std::collections::BTreeMap<String, Vec<EventRow>> =
        std::collections::BTreeMap::new();
    if task_ids.is_empty() || limit <= 0 {
        return Ok(out);
    }
    let kinds = kinds.filter(|k| !k.is_empty());
    let rows = sqlx::query(
        "SELECT t.task_id, e.sequence, e.event \
         FROM unnest($1::text[]) AS t(task_id) \
         CROSS JOIN LATERAL ( \
             SELECT sequence, event \
             FROM task_events \
             WHERE task_id = t.task_id \
               AND ($2::text[] IS NULL \
                    OR (event->>'type' = $3 AND event->'data'->>'type' = ANY($2))) \
             ORDER BY sequence DESC \
             LIMIT $4 \
         ) e \
         ORDER BY t.task_id, e.sequence ASC",
    )
    .bind(task_ids)
    .bind(kinds)
    .bind(daimyo_types::events::TASK_EVENT_V1)
    .bind(limit)
    .fetch_all(conn)
    .await?;

    for row in rows {
        let task_id: String = row.try_get("task_id")?;
        let sequence: i64 = row.try_get("sequence")?;
        let raw: serde_json::Value = row.try_get("event")?;
        let mut event: CloudEvent =
            serde_json::from_value(raw).map_err(|_| StoreError::InvalidValue {
                entity: "task event",
                value: "not a CloudEvent".to_owned(),
            })?;
        event.sequence = sequence;
        out.entry(task_id)
            .or_default()
            .push(EventRow { sequence, event });
    }
    Ok(out)
}
