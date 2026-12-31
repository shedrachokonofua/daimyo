//! Queries over the `workflow_steps` table (§11, W2).
//!
//! Steps are keyed by `(workflow_run_id, step_path, attempt)`: the step path
//! (e.g. `triage[3].review`) locates the step in the graph, and the attempt
//! counts retries of that step (W4).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::Row;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;

/// The lifecycle of one step attempt (§11.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WorkflowStepState {
    /// Admitted but not yet started.
    Pending,
    /// Started and awaiting completion.
    Running,
    /// Completed; `output` holds the step's output.
    Succeeded,
    /// Failed; `error` says why.
    Failed,
    /// Skipped by a `condition` branch.
    Skipped,
    /// Stopped because its workflow run ended first (canceled, failed or
    /// timed out); an agent step's task is canceled with it.
    Canceled,
}

impl WorkflowStepState {
    /// The text stored in the `state` column.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
            Self::Canceled => "canceled",
        }
    }

    /// Whether the attempt will never change state again.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Skipped | Self::Canceled
        )
    }
}

impl std::fmt::Display for WorkflowStepState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for WorkflowStepState {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed),
            "skipped" => Ok(Self::Skipped),
            "canceled" => Ok(Self::Canceled),
            other => Err(format!("unknown workflow step state {other:?}")),
        }
    }
}

/// One step attempt row.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowStepRow {
    /// The workflow run this step belongs to.
    pub workflow_run_id: String,
    /// Owning org.
    pub org_id: String,
    /// Dotted path locating the step, e.g. `triage[3].review` (W2).
    pub step_path: String,
    /// The step id within its siblings.
    pub step_id: String,
    /// Step type name (§11.1 table).
    pub step_type: String,
    /// Current state.
    pub state: WorkflowStepState,
    /// Attempt number, starting at 1 (W4).
    pub attempt: i32,
    /// The evaluated step input.
    pub input: Option<Value>,
    /// The step output, once succeeded.
    pub output: Option<Value>,
    /// Why the step failed, when it did.
    pub error: Option<String>,
    /// The agent task created by an `agent` step, if any.
    pub task_id: Option<String>,
    /// The approval created by an `approval` step, if any.
    pub approval_id: Option<String>,
    /// The timer created by a `timer` step, if any.
    pub timer_id: Option<String>,
    /// The runtime swarm created or awaited by a `swarm` step, if any.
    pub swarm_id: Option<String>,
    /// When the attempt started.
    pub started_at: DateTime<Utc>,
    /// When the attempt reached a terminal state.
    pub ended_at: Option<DateTime<Utc>>,
    /// When the row was last written.
    pub updated_at: DateTime<Utc>,
}

/// Maps a `workflow_steps` row returned by any query below.
macro_rules! workflow_step_row {
    ($row:expr) => {{
        let row = $row;
        Ok::<_, crate::error::StoreError>(WorkflowStepRow {
            workflow_run_id: row.workflow_run_id,
            org_id: row.org_id,
            step_path: row.step_path,
            step_id: row.step_id,
            step_type: row.step_type,
            state: crate::store::parse_enum("workflow step state", &row.state)?,
            attempt: row.attempt,
            input: row.input,
            output: row.output,
            error: row.error,
            task_id: row.task_id,
            approval_id: row.approval_id,
            timer_id: row.timer_id,
            swarm_id: row.swarm_id,
            started_at: row.started_at,
            ended_at: row.ended_at,
            updated_at: row.updated_at,
        })
    }};
}

/// The values of a step attempt that are written on insert.
#[derive(Clone, Debug, PartialEq)]
pub struct NewWorkflowStep {
    /// The workflow run this step belongs to.
    pub workflow_run_id: String,
    /// Owning org.
    pub org: String,
    /// Dotted path locating the step (W2).
    pub step_path: String,
    /// The step id within its siblings.
    pub step_id: String,
    /// Step type name (§11.1 table).
    pub step_type: String,
    /// The evaluated step input.
    pub input: Option<Value>,
    /// The agent task created by an `agent` step, if any.
    pub task_id: Option<String>,
    /// The approval created by an `approval` step, if any.
    pub approval_id: Option<String>,
    /// The timer created by a `timer` step, if any.
    pub timer_id: Option<String>,
    /// The runtime swarm created or awaited by a `swarm` step, if any.
    pub swarm_id: Option<String>,
    /// The endpoint an `agent` step's task was admitted on (§15.3).
    pub endpoint: Option<String>,
}

/// Inserts a step attempt in the `running` state.
///
/// Attempt numbers start at 1: pass the next attempt for a retry of the same
/// step path.
pub async fn insert(conn: &mut PgConnection, step: &NewWorkflowStep, attempt: i32) -> Result<()> {
    let input = jsonb::value_opt(step.input.as_ref())?;
    sqlx::query!(
        r#"
        INSERT INTO workflow_steps (
            workflow_run_id, org_id, step_path, step_id, step_type, state,
            attempt, input, task_id, approval_id, timer_id, swarm_id, endpoint
        )
        VALUES ($1, $2, $3, $4, $5, 'running', $6, $7, $8, $9, $10, $11, $12)
        "#,
        step.workflow_run_id,
        step.org,
        step.step_path,
        step.step_id,
        step.step_type,
        attempt,
        input.as_deref(),
        step.task_id,
        step.approval_id,
        step.timer_id,
        step.swarm_id,
        step.endpoint
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Inserts an `agent` step attempt that task admission refused for the org's
/// quota (§8.2): it waits `pending`, with no task, until `timer_id` fires.
pub async fn insert_pending(
    conn: &mut PgConnection,
    step: &NewWorkflowStep,
    attempt: i32,
    error: &str,
) -> Result<()> {
    let input = jsonb::value_opt(step.input.as_ref())?;
    let error = jsonb::text(error);
    sqlx::query!(
        r#"
        INSERT INTO workflow_steps (
            workflow_run_id, org_id, step_path, step_id, step_type, state,
            attempt, input, timer_id, endpoint, error
        )
        VALUES ($1, $2, $3, $4, $5, 'pending', $6, $7, $8, $9, $10::text)
        "#,
        step.workflow_run_id,
        step.org,
        step.step_path,
        step.step_id,
        step.step_type,
        attempt,
        input.as_deref(),
        step.timer_id,
        step.endpoint,
        error.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Records another refusal of a pending attempt: `timer_id` wakes its next
/// admission. Returns `false` when the attempt is no longer `pending`.
pub async fn defer(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
    attempt: i32,
    timer_id: &str,
    error: &str,
) -> Result<bool> {
    let error = jsonb::text(error);
    let result = sqlx::query!(
        r#"
        UPDATE workflow_steps
        SET timer_id = $4::text, error = $5::text, updated_at = now()
        WHERE workflow_run_id = $1 AND step_path = $2 AND attempt = $3
          AND state = 'pending'
        "#,
        workflow_run_id,
        step_path,
        attempt,
        timer_id,
        error.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Admits a pending attempt: from now on it runs `task_id` on `endpoint`.
/// Returns `false` when the attempt is no longer `pending`.
pub async fn admit(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
    attempt: i32,
    task_id: &str,
    endpoint: &str,
) -> Result<bool> {
    let result = sqlx::query!(
        r#"
        UPDATE workflow_steps
        SET state = 'running', task_id = $4::text, endpoint = $5::text,
            timer_id = NULL, error = NULL, updated_at = now()
        WHERE workflow_run_id = $1 AND step_path = $2 AND attempt = $3
          AND state = 'pending'
        "#,
        workflow_run_id,
        step_path,
        attempt,
        task_id,
        endpoint
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Reads one step attempt.
pub async fn get(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
    attempt: i32,
) -> Result<Option<WorkflowStepRow>> {
    let row = sqlx::query!(
        r#"
        SELECT workflow_run_id, org_id, step_path, step_id, step_type, state,
               attempt, input, output, error, task_id, approval_id, timer_id,
               swarm_id, started_at, ended_at, updated_at
        FROM workflow_steps
        WHERE workflow_run_id = $1 AND step_path = $2 AND attempt = $3
        "#,
        workflow_run_id,
        step_path,
        attempt
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| workflow_step_row!(row)).transpose()
}

/// Lists every attempt of a workflow run's steps, ordered by path and attempt.
pub async fn list_by_run(
    conn: &mut PgConnection,
    workflow_run_id: &str,
) -> Result<Vec<WorkflowStepRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT workflow_run_id, org_id, step_path, step_id, step_type, state,
               attempt, input, output, error, task_id, approval_id, timer_id,
               swarm_id, started_at, ended_at, updated_at
        FROM workflow_steps
        WHERE workflow_run_id = $1
        ORDER BY step_path, attempt
        "#,
        workflow_run_id
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| workflow_step_row!(row))
        .collect()
}

/// Completes a running attempt, recording its output.
///
/// Returns `false` when the attempt is not `running`, so a racing
/// completion cannot double-apply.
pub async fn complete(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
    attempt: i32,
    output: &Value,
) -> Result<bool> {
    let output = jsonb::value(output)?;
    let result = sqlx::query!(
        r#"
        UPDATE workflow_steps
        SET state = 'succeeded', output = $4::jsonb, ended_at = now(),
            updated_at = now()
        WHERE workflow_run_id = $1 AND step_path = $2 AND attempt = $3
          AND state IN ('running', 'pending')
        "#,
        workflow_run_id,
        step_path,
        attempt,
        output.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Fails a running attempt, recording why.
///
/// Returns `false` when the attempt is not `running`.
pub async fn fail(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
    attempt: i32,
    error: &str,
) -> Result<bool> {
    let error = jsonb::text(error);
    let result = sqlx::query!(
        r#"
        UPDATE workflow_steps
        SET state = 'failed', error = $4::text, ended_at = now(),
            updated_at = now()
        WHERE workflow_run_id = $1 AND step_path = $2 AND attempt = $3
          AND state IN ('running', 'pending')
        "#,
        workflow_run_id,
        step_path,
        attempt,
        error.as_ref()
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Cancels every running attempt of a workflow run, returning the rows it
/// canceled so the caller can emit their events and cancel their tasks.
pub async fn cancel_running(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    error: &str,
) -> Result<Vec<WorkflowStepRow>> {
    let error = jsonb::text(error);
    let rows = sqlx::query!(
        r#"
        UPDATE workflow_steps
        SET state = 'canceled', error = $2::text, ended_at = now(),
            updated_at = now()
        WHERE workflow_run_id = $1 AND state IN ('running', 'pending')
        RETURNING workflow_run_id, org_id, step_path, step_id, step_type, state,
                  attempt, input, output, error, task_id, approval_id, timer_id,
                  swarm_id, started_at, ended_at, updated_at
        "#,
        workflow_run_id,
        error.as_ref()
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| workflow_step_row!(row))
        .collect()
}

/// Records the agent task an `agent` step attempt created, for crash resume
/// (§11.3): a reconciled step reattaches to this task instead of starting
/// another.
pub async fn set_task(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
    attempt: i32,
    task_id: &str,
) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE workflow_steps
        SET task_id = $4::text, updated_at = now()
        WHERE workflow_run_id = $1 AND step_path = $2 AND attempt = $3
        "#,
        workflow_run_id,
        step_path,
        attempt,
        task_id
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Finds the running step attempt that created agent task `task_id`.
pub async fn find_by_task(
    conn: &mut PgConnection,
    task_id: &str,
) -> Result<Option<WorkflowStepRow>> {
    let row = sqlx::query!(
        r#"
        SELECT workflow_run_id, org_id, step_path, step_id, step_type, state,
               attempt, input, output, error, task_id, approval_id, timer_id,
               swarm_id, started_at, ended_at, updated_at
        FROM workflow_steps
        WHERE task_id = $1 AND state = 'running'
        ORDER BY attempt DESC
        LIMIT 1
        "#,
        task_id
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| workflow_step_row!(row)).transpose()
}

/// Finds the running `workflow` step whose input records child workflow run `child_id`.
pub async fn find_child_workflow(
    conn: &mut PgConnection,
    child_id: &str,
) -> Result<Option<WorkflowStepRow>> {
    let row = sqlx::query!(
        r#"
        SELECT workflow_run_id, org_id, step_path, step_id, step_type, state,
               attempt, input, output, error, task_id, approval_id, timer_id,
               swarm_id, started_at, ended_at, updated_at
        FROM workflow_steps
        WHERE step_type = 'workflow' AND state = 'running'
          AND input->>'child' = $1
        LIMIT 1
        "#,
        child_id
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| workflow_step_row!(row)).transpose()
}

/// Running steps whose task may have finished without its terminal hook (§11.3).
///
/// Skip known active tasks in one read. The launcher still decides terminality
/// and handles task IDs absent from this store.
pub async fn task_reconcile_candidates(conn: &mut PgConnection) -> Result<Vec<(String, String)>> {
    let active = crate::tasks::ACTIVE_STATES.map(|state| state.to_string());
    let rows = sqlx::query!(
        r#"
        SELECT s.workflow_run_id, s.task_id AS "task_id!"
        FROM workflow_steps s
        WHERE s.step_type IN ('agent', 'script') AND s.state = 'running' AND s.task_id IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM tasks t
              WHERE t.id = s.task_id AND t.org_id = s.org_id AND t.state = ANY($1)
          )
        "#,
        &active[..]
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.workflow_run_id, row.task_id))
        .collect())
}

/// Lists running `swarm` step attempts awaiting `swarm_id` (SPEC-0005 Stage 3).
pub async fn find_running_by_swarm(
    conn: &mut PgConnection,
    swarm_id: &str,
) -> Result<Vec<WorkflowStepRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT workflow_run_id, org_id, step_path, step_id, step_type, state,
               attempt, input, output, error, task_id, approval_id, timer_id,
               swarm_id, started_at, ended_at, updated_at
        FROM workflow_steps
        WHERE swarm_id = $1 AND state = 'running'
        "#,
        swarm_id
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| workflow_step_row!(row))
        .collect()
}

/// Inserts a queued `swarm` step attempt waiting `pending` on a busy keyed
/// swarm until `swarm_id` settles or its backstop `timer_id` fires.
pub async fn insert_pending_swarm(
    conn: &mut PgConnection,
    step: &NewWorkflowStep,
    attempt: i32,
    error: &str,
) -> Result<()> {
    let input = jsonb::value_opt(step.input.as_ref())?;
    let error = jsonb::text(error);
    sqlx::query(
        "INSERT INTO workflow_steps ( \
             workflow_run_id, org_id, step_path, step_id, step_type, state, \
             attempt, input, timer_id, swarm_id, error \
         ) \
         VALUES ($1, $2, $3, $4, $5, 'pending', $6, $7, $8, $9, $10)",
    )
    .bind(&step.workflow_run_id)
    .bind(&step.org)
    .bind(&step.step_path)
    .bind(&step.step_id)
    .bind(&step.step_type)
    .bind(attempt)
    .bind(input.as_deref())
    .bind(&step.timer_id)
    .bind(&step.swarm_id)
    .bind(error.as_ref())
    .execute(conn)
    .await?;
    Ok(())
}

/// Admits a queued `pending` `swarm` step attempt once its keyed swarm is free,
/// resetting `started_at = now()` so the step's own timeout clock starts fresh.
pub async fn admit_swarm(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
    attempt: i32,
    swarm_id: &str,
    input: &Value,
) -> Result<bool> {
    let result = sqlx::query(
        "UPDATE workflow_steps \
         SET state = 'running', swarm_id = $4, input = $5, timer_id = NULL, \
             error = NULL, started_at = now(), updated_at = now() \
         WHERE workflow_run_id = $1 AND step_path = $2 AND attempt = $3 \
           AND state = 'pending'",
    )
    .bind(workflow_run_id)
    .bind(step_path)
    .bind(attempt)
    .bind(swarm_id)
    .bind(jsonb::value(input)?.as_ref())
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Returns whether any `running` `swarm` step attempt currently owns `swarm_id`.
pub async fn has_running_for_swarm(conn: &mut PgConnection, swarm_id: &str) -> Result<bool> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
             SELECT 1 FROM workflow_steps \
             WHERE step_type = 'swarm' AND state = 'running' AND swarm_id = $1 \
         )",
    )
    .bind(swarm_id)
    .fetch_one(conn)
    .await?;
    Ok(exists)
}

/// Lists queued `pending` `swarm` step attempts waiting on `swarm_id` in FIFO
/// order (`started_at ASC`).
pub async fn find_pending_by_swarm(
    conn: &mut PgConnection,
    swarm_id: &str,
) -> Result<Vec<WorkflowStepRow>> {
    let rows = sqlx::query(
        "SELECT workflow_run_id, org_id, step_path, step_id, step_type, state, \
                attempt, input, output, error, task_id, approval_id, timer_id, \
                swarm_id, started_at, ended_at, updated_at \
         FROM workflow_steps \
         WHERE step_type = 'swarm' AND state = 'pending' AND swarm_id = $1 \
         ORDER BY started_at ASC",
    )
    .bind(swarm_id)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            let state: String = row.try_get("state")?;
            Ok(WorkflowStepRow {
                workflow_run_id: row.try_get("workflow_run_id")?,
                org_id: row.try_get("org_id")?,
                step_path: row.try_get("step_path")?,
                step_id: row.try_get("step_id")?,
                step_type: row.try_get("step_type")?,
                state: crate::store::parse_enum("workflow step state", &state)?,
                attempt: row.try_get("attempt")?,
                input: row.try_get("input")?,
                output: row.try_get("output")?,
                error: row.try_get("error")?,
                task_id: row.try_get("task_id")?,
                approval_id: row.try_get("approval_id")?,
                timer_id: row.try_get("timer_id")?,
                swarm_id: row.try_get("swarm_id")?,
                started_at: row.try_get("started_at")?,
                ended_at: row.try_get("ended_at")?,
                updated_at: row.try_get("updated_at")?,
            })
        })
        .collect()
}

/// Returns the `outputSchema` attached to the active `running` `swarm` step
/// awaiting `swarm_id`, if any.
pub async fn running_swarm_output_schema(
    conn: &mut PgConnection,
    swarm_id: &str,
) -> Result<Option<Value>> {
    let schema: Option<Value> = sqlx::query_scalar(
        "SELECT input->'outputSchema' \
         FROM workflow_steps \
         WHERE step_type = 'swarm' AND state = 'running' AND swarm_id = $1 \
           AND input ? 'outputSchema' \
         ORDER BY started_at DESC \
         LIMIT 1",
    )
    .bind(swarm_id)
    .fetch_optional(conn)
    .await?
    .flatten();
    Ok(schema)
}

/// Lists all running `swarm` step attempts across orgs for periodic crash-recovery
/// reconciliation (SPEC-0005 Stage 3).
pub async fn list_running_with_swarms(conn: &mut PgConnection) -> Result<Vec<WorkflowStepRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT workflow_run_id, org_id, step_path, step_id, step_type, state,
               attempt, input, output, error, task_id, approval_id, timer_id,
               swarm_id, started_at, ended_at, updated_at
        FROM workflow_steps
        WHERE step_type = 'swarm' AND state = 'running' AND swarm_id IS NOT NULL
        "#
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| workflow_step_row!(row))
        .collect()
}

/// One task a workflow run's `agent` step started, with the revision it ran.
#[derive(Clone, Debug, PartialEq)]
pub struct StepTaskRow {
    /// Dotted path locating the step (W2).
    pub step_path: String,
    /// The step id within its siblings.
    pub step_id: String,
    /// The step attempt that started the task (W4).
    pub attempt: i32,
    /// The task the attempt started.
    pub task_id: String,
    /// The task's agent.
    pub agent: String,
    /// The endpoint the task was admitted on; `None` for steps started
    /// before endpoints were recorded.
    pub endpoint: Option<String>,
    /// The revision the task pinned.
    pub revision: String,
    /// The revision's content hash, the task's fingerprint (§15.1).
    pub content_hash: Option<String>,
}

/// Lists the tasks a workflow run's steps started, each with the revision it
/// pinned at admission (not what its endpoint resolves to now), ordered by
/// path and attempt.
pub async fn list_tasks_by_run(
    conn: &mut PgConnection,
    workflow_run_id: &str,
) -> Result<Vec<StepTaskRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT step.step_path, step.step_id, step.attempt, step.endpoint,
               task.id AS "task_id!", task.agent, task.revision,
               revision.content_hash AS "content_hash?"
        FROM workflow_steps AS step
        JOIN tasks AS task ON task.id = step.task_id
        LEFT JOIN revisions AS revision
            ON revision.org_id = task.org_id
           AND revision.agent = task.agent
           AND revision.id = task.revision
        WHERE step.workflow_run_id = $1
        ORDER BY step.step_path, step.attempt
        "#,
        workflow_run_id
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| StepTaskRow {
            step_path: row.step_path,
            step_id: row.step_id,
            attempt: row.attempt,
            task_id: row.task_id,
            agent: row.agent,
            endpoint: row.endpoint,
            revision: row.revision,
            content_hash: row.content_hash,
        })
        .collect())
}

/// Reads the latest attempt for `(workflow_run_id, step_path)` using the
/// table primary key (`ORDER BY attempt DESC LIMIT 1`).
pub async fn latest(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
) -> Result<Option<WorkflowStepRow>> {
    let row = sqlx::query(
        "SELECT workflow_run_id, org_id, step_path, step_id, step_type, state, \
                attempt, input, output, error, task_id, approval_id, timer_id, \
                swarm_id, started_at, ended_at, updated_at \
         FROM workflow_steps \
         WHERE workflow_run_id = $1 AND step_path = $2 \
         ORDER BY attempt DESC \
         LIMIT 1",
    )
    .bind(workflow_run_id)
    .bind(step_path)
    .fetch_optional(conn)
    .await?;
    row.map(row_from_pg).transpose()
}

/// Counts script call step rows for `workflow_run_id`, excluding the runner
/// step itself, without loading row payloads.
pub async fn count_script_calls(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    excluded_step_path: &str,
) -> Result<i64> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint \
         FROM workflow_steps \
         WHERE workflow_run_id = $1 AND step_path <> $2",
    )
    .bind(workflow_run_id)
    .bind(excluded_step_path)
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Atomically fails a `running` or `pending` attempt while persisting its
/// updated `input` (including resolved failure/retry metadata) and returning
/// the updated row.
pub async fn fail_with_input(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
    attempt: i32,
    error: &str,
    input: &Value,
) -> Result<Option<WorkflowStepRow>> {
    let error = jsonb::text(error);
    let input = jsonb::value(input)?;
    let row = sqlx::query(
        "UPDATE workflow_steps \
         SET state = 'failed', error = $4::text, input = $5::jsonb, \
             ended_at = now(), updated_at = now() \
         WHERE workflow_run_id = $1 AND step_path = $2 AND attempt = $3 \
           AND state IN ('running', 'pending') \
         RETURNING workflow_run_id, org_id, step_path, step_id, step_type, state, \
                   attempt, input, output, error, task_id, approval_id, timer_id, \
                   swarm_id, started_at, ended_at, updated_at",
    )
    .bind(workflow_run_id)
    .bind(step_path)
    .bind(attempt)
    .bind(error.as_ref())
    .bind(input.as_ref())
    .fetch_optional(conn)
    .await?;
    row.map(row_from_pg).transpose()
}

/// Persists updated `input` metadata on an existing step row without changing
/// its state (for example, marking a failed retry ineligible once the call cap
/// is reached).
pub async fn set_input(
    conn: &mut PgConnection,
    workflow_run_id: &str,
    step_path: &str,
    attempt: i32,
    input: &Value,
) -> Result<bool> {
    let input = jsonb::value(input)?;
    let result = sqlx::query(
        "UPDATE workflow_steps \
         SET input = $4::jsonb, updated_at = now() \
         WHERE workflow_run_id = $1 AND step_path = $2 AND attempt = $3",
    )
    .bind(workflow_run_id)
    .bind(step_path)
    .bind(attempt)
    .bind(input.as_ref())
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

fn row_from_pg(row: sqlx::postgres::PgRow) -> Result<WorkflowStepRow> {
    let state: String = row.try_get("state")?;
    Ok(WorkflowStepRow {
        workflow_run_id: row.try_get("workflow_run_id")?,
        org_id: row.try_get("org_id")?,
        step_path: row.try_get("step_path")?,
        step_id: row.try_get("step_id")?,
        step_type: row.try_get("step_type")?,
        state: crate::store::parse_enum("workflow step state", &state)?,
        attempt: row.try_get("attempt")?,
        input: row.try_get("input")?,
        output: row.try_get("output")?,
        error: row.try_get("error")?,
        task_id: row.try_get("task_id")?,
        approval_id: row.try_get("approval_id")?,
        timer_id: row.try_get("timer_id")?,
        swarm_id: row.try_get("swarm_id")?,
        started_at: row.try_get("started_at")?,
        ended_at: row.try_get("ended_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

/// Append one committed transition while the engine owns the run lease.
pub async fn append_visit(
    conn: &mut PgConnection,
    run: &str,
    path: &str,
    attempt: i32,
    visit: &Value,
) -> Result<()> {
    sqlx::query("UPDATE workflow_steps SET input=jsonb_set(input,'{visits}',(input->'visits') || jsonb_build_array($4::jsonb)) WHERE workflow_run_id=$1 AND step_path=$2 AND attempt=$3 AND state='running'")
 .bind(run).bind(path).bind(attempt).bind(jsonb::value(visit)?.as_ref()).execute(conn).await?;
    Ok(())
}
