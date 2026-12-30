//! Per-key trigger locks and cooldowns over the `workflow_trigger_keys` table.
//!
//! Keyed workflow triggers acquire `(org, workflow, trigger_key)` in the same
//! transaction that inserts the new `workflow_runs` row, so concurrent triggers
//! serialize cleanly and rolled-back admissions never leak a lock. When the
//! run reaches any terminal state, [`release_trigger_key_for_run`] clears
//! `active_run_id` while preserving `cooldown_until`.

use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// One persisted per-key trigger lock/cooldown row.
#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct WorkflowTriggerKeyRow {
    /// Owning organization.
    pub org: String,
    /// Workflow name.
    pub workflow: String,
    /// Evaluated trigger key.
    pub trigger_key: String,
    /// Currently active workflow run holding this key, if any.
    pub active_run_id: Option<String>,
    /// When the most recent run for this key started.
    pub last_started_at: DateTime<Utc>,
    /// Earliest instant another run for this key may start, if a cooldown was set.
    pub cooldown_until: Option<DateTime<Utc>>,
}

/// Outcome of attempting to acquire a trigger key for a new workflow run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TriggerKeyAcquire {
    /// The key was free and outside cooldown; `active_run_id`, `last_started_at`,
    /// and `cooldown_until` have been recorded for the caller's run.
    Acquired,
    /// Another run for this key started recently and the cooldown window is still active.
    InCooldown {
        /// When the cooldown expires.
        cooldown_until: DateTime<Utc>,
    },
    /// A non-terminal workflow run is still holding this key.
    ActiveOverlap {
        /// The active workflow run id.
        active_run_id: String,
    },
}

#[derive(sqlx::FromRow)]
struct LockState {
    active_run_id: Option<String>,
    cooldown_until: Option<DateTime<Utc>>,
}

/// Atomically checks cooldown and overlap for `(org, workflow, trigger_key)`
/// and acquires the lock for `run_id` if allowed.
///
/// Must be called inside the caller's transaction: on [`TriggerKeyAcquire::Acquired`],
/// the row update commits or rolls back together with the `workflow_runs` insert.
pub async fn acquire_trigger_key(
    conn: &mut PgConnection,
    org: &str,
    workflow: &str,
    trigger_key: &str,
    run_id: &str,
    now: DateTime<Utc>,
    cooldown_until: Option<DateTime<Utc>>,
) -> Result<TriggerKeyAcquire> {
    let trigger_key = crate::jsonb::text(trigger_key);
    let inserted = sqlx::query(
        r#"
        INSERT INTO workflow_trigger_keys (
            org, workflow, trigger_key, active_run_id, last_started_at, cooldown_until
        )
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (org, workflow, trigger_key) DO NOTHING
        "#,
    )
    .bind(org)
    .bind(workflow)
    .bind(trigger_key.as_ref())
    .bind(run_id)
    .bind(now)
    .bind(cooldown_until)
    .execute(&mut *conn)
    .await?;

    if inserted.rows_affected() == 1 {
        return Ok(TriggerKeyAcquire::Acquired);
    }

    let state = sqlx::query_as::<_, LockState>(
        r#"
        SELECT active_run_id, cooldown_until
        FROM workflow_trigger_keys
        WHERE org = $1 AND workflow = $2 AND trigger_key = $3
        FOR UPDATE
        "#,
    )
    .bind(org)
    .bind(workflow)
    .bind(trigger_key.as_ref())
    .fetch_one(&mut *conn)
    .await?;

    if let Some(until) = state.cooldown_until
        && until > now
    {
        return Ok(TriggerKeyAcquire::InCooldown {
            cooldown_until: until,
        });
    }

    if let Some(active_run_id) = state.active_run_id {
        return Ok(TriggerKeyAcquire::ActiveOverlap { active_run_id });
    }

    sqlx::query(
        r#"
        UPDATE workflow_trigger_keys
        SET active_run_id = $4,
            last_started_at = $5,
            cooldown_until = $6
        WHERE org = $1 AND workflow = $2 AND trigger_key = $3
        "#,
    )
    .bind(org)
    .bind(workflow)
    .bind(trigger_key.as_ref())
    .bind(run_id)
    .bind(now)
    .bind(cooldown_until)
    .execute(&mut *conn)
    .await?;

    Ok(TriggerKeyAcquire::Acquired)
}

/// Clears `active_run_id` for any trigger key held by `run_id`, preserving
/// `cooldown_until` and `last_started_at`.
///
/// Called when a workflow run reaches a terminal state. Returns the number of
/// rows released.
pub async fn release_trigger_key_for_run(conn: &mut PgConnection, run_id: &str) -> Result<u64> {
    let result = sqlx::query(
        r#"
        UPDATE workflow_trigger_keys
        SET active_run_id = NULL
        WHERE active_run_id = $1
        "#,
    )
    .bind(run_id)
    .execute(conn)
    .await?;
    Ok(result.rows_affected())
}

/// Reads the lock/cooldown row for `(org, workflow, trigger_key)`, if any.
pub async fn get(
    conn: &mut PgConnection,
    org: &str,
    workflow: &str,
    trigger_key: &str,
) -> Result<Option<WorkflowTriggerKeyRow>> {
    let trigger_key = crate::jsonb::text(trigger_key);
    let row = sqlx::query_as::<_, WorkflowTriggerKeyRow>(
        r#"
        SELECT org, workflow, trigger_key, active_run_id, last_started_at, cooldown_until
        FROM workflow_trigger_keys
        WHERE org = $1 AND workflow = $2 AND trigger_key = $3
        "#,
    )
    .bind(org)
    .bind(workflow)
    .bind(trigger_key.as_ref())
    .fetch_optional(conn)
    .await?;
    Ok(row)
}
