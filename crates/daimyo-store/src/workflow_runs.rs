//! Queries over the `workflow_runs` table (§11, W2–W3).
//!
//! A workflow run pins the `Workflow` generation it started with. The
//! `needs_advance` flag drives the W3 advance loop: step completions set it
//! and the loop claims flagged runs with `FOR UPDATE SKIP LOCKED`.
//!
//! A claim takes a lease that the advance releases when it commits, so a
//! non-terminal run whose lease is set is being advanced right now or its
//! advance never committed (the replica crashed, or the advance failed);
//! once the lease expires any replica adopts it, flagged or not.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{
    Row,
    postgres::{PgConnection, PgRow},
};

use crate::error::{Result, StoreError};
use crate::jsonb;

/// The lifecycle of a workflow run (§11.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WorkflowRunState {
    /// Admitted but not yet advancing.
    Pending,
    /// Advancing through its steps.
    Running,
    /// All steps completed.
    Succeeded,
    /// A step failed after retries with no `onFailure`.
    Failed,
    /// Cancelled through the API.
    Canceled,
    /// The workflow `timeout` expired.
    TimedOut,
    /// Handed off to a successor.
    Continued,
}

impl WorkflowRunState {
    /// The text stored in the `state` column.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Canceled => "canceled",
            Self::Continued => "continued",
            Self::TimedOut => "timed_out",
        }
    }

    /// Whether the run will never advance again.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Canceled | Self::TimedOut | Self::Continued
        )
    }
}

impl std::fmt::Display for WorkflowRunState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for WorkflowRunState {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed),
            "canceled" => Ok(Self::Canceled),
            "continued" => Ok(Self::Continued),
            "timed_out" => Ok(Self::TimedOut),
            other => Err(format!("unknown workflow run state {other:?}")),
        }
    }
}

/// The non-terminal workflow run states.
pub const ACTIVE_STATES: [WorkflowRunState; 2] =
    [WorkflowRunState::Pending, WorkflowRunState::Running];

/// A workflow run row.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowRunRow {
    /// Atomic continuation link.
    pub successor_run_id: Option<String>,
    /// Number of completed handoffs.
    pub continuation_depth: i32,
    /// Definition selection and handoff metadata.
    pub continuation_history: Option<Value>,
    /// Open chain handles at read time.
    pub open_handles: Value,
    /// Run id, a 26-character ULID.
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// Project the workflow belongs to.
    pub project: String,
    /// Workflow that was started.
    pub workflow: String,
    /// The `Workflow` generation the run pinned at start (§11).
    pub generation: i64,
    /// The validated workflow input.
    pub input: Value,
    /// Current state.
    pub state: WorkflowRunState,
    /// Why the run failed, when it did.
    pub failure: Option<String>,
    /// The workflow output, once succeeded.
    pub output: Option<Value>,
    /// When the run must be finished by.
    pub deadline: Option<DateTime<Utc>>,
    /// How the run was started.
    pub trigger: Value,
    /// `sub` of the principal that started the run.
    pub principal: String,
    /// Delegation chain, when the caller acted for someone else.
    pub act: Option<Value>,
    /// Whether the advance loop must re-evaluate the run (W3).
    pub needs_advance: bool,
    /// Replica currently advancing the run.
    pub lease_owner: Option<String>,
    /// When the current lease expires.
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// When the run was created.
    pub created_at: DateTime<Utc>,
    /// When the run row was last written.
    pub updated_at: DateTime<Utc>,
    /// When the run reached a terminal state.
    pub ended_at: Option<DateTime<Utc>>,
}

/// Maps a `workflow_runs` row returned by any query below.
fn read_run(row: PgRow) -> Result<WorkflowRunRow> {
    Ok(WorkflowRunRow {
        successor_run_id: row.try_get("successor_run_id")?,
        continuation_depth: row.try_get("continuation_depth")?,
        continuation_history: row.try_get("continuation_history")?,
        open_handles: row.try_get("open_handles")?,
        id: row.try_get("id")?,
        org_id: row.try_get("org_id")?,
        project: row.try_get("project")?,
        workflow: row.try_get("workflow")?,
        generation: row.try_get("generation")?,
        input: row.try_get("input")?,
        state: crate::store::parse_enum("workflow run state", row.try_get("state")?)?,
        failure: row.try_get("failure")?,
        output: row.try_get("output")?,
        deadline: row.try_get("deadline")?,
        trigger: row.try_get("trigger")?,
        principal: row.try_get("principal")?,
        act: row.try_get("act")?,
        needs_advance: row.try_get("needs_advance")?,
        lease_owner: row.try_get("lease_owner")?,
        lease_expires_at: row.try_get("lease_expires_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        ended_at: row.try_get("ended_at")?,
    })
}

/// Resolve a chain inside the caller's transaction. A writer locks each link
/// before reading its successor, serializing delivery with handoff.
pub async fn follow(
    conn: &mut PgConnection,
    id: &str,
    lock: bool,
) -> Result<Option<WorkflowRunRow>> {
    let mut current = id.to_owned();
    loop {
        let row = if lock {
            get_for_update(conn, &current).await?
        } else {
            get(conn, &current).await?
        };
        if let Some(next) = row.as_ref().and_then(|r| r.successor_run_id.clone()) {
            current = next;
        } else {
            return Ok(row);
        }
    }
}

/// The values of a workflow run that are written on insert.
#[derive(Clone, Debug, PartialEq)]
pub struct NewWorkflowRun {
    /// Run id.
    pub id: String,
    /// Owning org.
    pub org: String,
    /// Project the workflow belongs to.
    pub project: String,
    /// Workflow that was started.
    pub workflow: String,
    /// The `Workflow` generation the run pins.
    pub generation: i64,
    /// The validated workflow input.
    pub input: Value,
    /// When the run must be finished by, if the workflow sets a timeout.
    pub deadline: Option<DateTime<Utc>>,
    /// How the run was started.
    pub trigger: Value,
    /// `sub` of the principal that started the run.
    pub principal: String,
    /// Delegation chain, when the caller acted for someone else.
    pub act: Option<Value>,
}

/// Inserts a workflow run row in the `pending` state, flagged for advance.
pub async fn insert(conn: &mut PgConnection, run: &NewWorkflowRun) -> Result<()> {
    let input = jsonb::value(&run.input)?;
    let trigger = jsonb::value(&run.trigger)?;
    let act = jsonb::value_opt(run.act.as_ref())?;
    sqlx::query!(
        r#"
        INSERT INTO workflow_runs (
            id, org_id, project, workflow, generation, input, state,
            deadline, trigger, principal, act, needs_advance
        )
        VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7, $8, $9, $10, true)
        "#,
        run.id,
        run.org,
        run.project,
        run.workflow,
        run.generation,
        input.as_ref(),
        run.deadline,
        trigger.as_ref(),
        run.principal,
        act.as_deref()
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads the immutable `spec_hash` pinned on workflow run `id`, if present.
pub async fn spec_hash(conn: &mut PgConnection, id: &str) -> Result<Option<String>> {
    let hash = sqlx::query_scalar::<_, Option<String>>(
        "SELECT spec_hash FROM workflow_runs WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(conn)
    .await?;
    Ok(hash.flatten())
}

/// Pins the immutable `spec_hash` on workflow run `id`.
pub async fn set_spec_hash(conn: &mut PgConnection, id: &str, spec_hash: &str) -> Result<()> {
    sqlx::query("UPDATE workflow_runs SET spec_hash = $2 WHERE id = $1")
        .bind(id)
        .bind(spec_hash)
        .execute(conn)
        .await?;
    Ok(())
}

/// Reads one workflow run row.
pub async fn get(conn: &mut PgConnection, id: &str) -> Result<Option<WorkflowRunRow>> {
    let row = sqlx::query(r#"
        SELECT id, org_id, project, workflow, generation, input, state, failure,
               output, deadline, trigger, principal, act, needs_advance,
               lease_owner, lease_expires_at, created_at, updated_at, ended_at, successor_run_id, continuation_depth, continuation_history, workflow_handles(id) AS open_handles
        FROM workflow_runs
        WHERE id = $1
        "#).bind(id)
    .fetch_optional(conn)
    .await?;
    row.map(read_run).transpose()
}

/// Filter for [`list`].
#[derive(Clone, Debug, Default)]
pub struct WorkflowRunFilter<'a> {
    /// Restrict to runs in this org.
    pub org: Option<&'a str>,
    /// Restrict to runs in this project.
    pub project: Option<&'a str>,
    /// Restrict to runs of this workflow.
    pub workflow: Option<&'a str>,
    /// Restrict to runs in this state.
    pub state: Option<WorkflowRunState>,
    /// Keyset cursor: only runs with `id < cursor` (newest first).
    pub cursor: Option<&'a str>,
    /// Maximum number of rows to return.
    pub limit: i64,
}

/// Lists workflow runs matching `filter`, newest first by ULID id.
pub async fn list(
    conn: &mut PgConnection,
    filter: &WorkflowRunFilter<'_>,
) -> Result<Vec<WorkflowRunRow>> {
    let rows = sqlx::query(
        r#"
        SELECT id, org_id, project, workflow, generation, input, state, failure,
               output, deadline, trigger, principal, act, needs_advance,
               lease_owner, lease_expires_at, created_at, updated_at, ended_at,
               successor_run_id, continuation_depth, continuation_history,
               workflow_handles(id) AS open_handles
        FROM workflow_runs
        WHERE ($1::text IS NULL OR org_id = $1)
          AND ($2::text IS NULL OR project = $2)
          AND ($3::text IS NULL OR workflow = $3)
          AND ($4::text IS NULL OR state = $4)
          AND ($5::text IS NULL OR id < $5)
        ORDER BY id DESC
        LIMIT $6
        "#,
    )
    .bind(filter.org)
    .bind(filter.project)
    .bind(filter.workflow)
    .bind(filter.state.map(WorkflowRunState::as_str))
    .bind(filter.cursor)
    .bind(filter.limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(read_run).collect()
}

/// Marks a run as needing advance (W3).
///
/// Step completion sources — run terminal transitions, approval
/// resolution, timer firing, event-wait matches — set this in the same
/// transaction that records the completion.
pub async fn flag_for_advance(conn: &mut PgConnection, id: &str) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE workflow_runs
        SET needs_advance = true, updated_at = now()
        WHERE id = $1
        "#,
        id
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Claims up to `limit` runs for advance, taking the lease for `owner`
/// until `expires_at` (`FOR UPDATE SKIP LOCKED`, so two replicas never
/// advance the same run).
///
/// A run is claimable when it is flagged and unleased, or when its lease
/// expired: that advance never committed, and the flag was cleared by its
/// claim, so the expired lease is the only trace of the pending work.
/// A live lease is never taken.
pub async fn claim_for_advance(
    conn: &mut PgConnection,
    owner: &str,
    expires_at: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<WorkflowRunRow>> {
    let rows = sqlx::query(r#"
        WITH flagged AS (
            SELECT id
            FROM workflow_runs
            WHERE needs_advance
              AND lease_expires_at IS NULL
              AND state IN ('pending', 'running')
            ORDER BY id
            FOR UPDATE SKIP LOCKED
            LIMIT $3
        ),
        expired AS (
            SELECT id
            FROM workflow_runs
            WHERE lease_expires_at IS NOT NULL
              AND lease_expires_at < now()
              AND state IN ('pending', 'running')
            ORDER BY id
            FOR UPDATE SKIP LOCKED
            LIMIT $3
        )
        UPDATE workflow_runs
        SET lease_owner = $1, lease_expires_at = $2, needs_advance = false,
            updated_at = now()
        WHERE id IN (
            SELECT id FROM (
                SELECT id FROM flagged
                UNION ALL
                SELECT id FROM expired
            ) candidates
            ORDER BY id
            LIMIT $3
        )
        RETURNING id, org_id, project, workflow, generation, input, state, failure,
                  output, deadline, trigger, principal, act, needs_advance,
                  lease_owner, lease_expires_at, created_at, updated_at, ended_at, successor_run_id, continuation_depth, continuation_history, workflow_handles(id) AS open_handles
        "#).bind(owner).bind(expires_at).bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(read_run).collect()
}

/// Moves a workflow run from `from` to `to`, optionally recording its output.
///
/// Returns `false` when the run is not in `from`, so a racing replica cannot
/// double-apply a transition.
#[allow(clippy::too_many_arguments)]
pub async fn transition(
    conn: &mut PgConnection,
    id: &str,
    from: WorkflowRunState,
    to: WorkflowRunState,
    failure: Option<&str>,
    output: Option<&Value>,
    ended: bool,
) -> Result<bool> {
    // The AFTER trigger copies successful output to the board. Settle an
    // incompatible producer as a failed item first, under the same run lock.
    // Only lock the run here. Refusal takes the swarm before the item,
    // matching direct trigger settlement and the swarm host.
    if to == WorkflowRunState::Succeeded {
        let rows:Vec<(String,Value,Option<Value>)>=sqlx::query_as(
        "SELECT b.id,b.result_schema,r.output FROM workflow_runs r JOIN board_items b ON b.member_run_id=r.id
         WHERE r.id=$1 AND r.state=$2 AND b.completion IS NULL AND b.result_schema IS NOT NULL ORDER BY b.swarm_id,b.id FOR UPDATE OF r")
         .bind(id).bind(from.as_str()).fetch_all(&mut *conn).await?;
        for (item, schema, prior) in rows {
            if !jsonschema::validator_for(&schema)
                .is_ok_and(|v| v.is_valid(output.or(prior.as_ref()).unwrap_or(&Value::Null)))
            {
                crate::board_members::refuse(
                    conn,
                    &item,
                    "workflow output violates pinned result schema",
                )
                .await?;
            }
        }
    }
    let failure = jsonb::text_opt(failure);
    let output = jsonb::value_opt(output)?;
    let result = sqlx::query!(
        r#"
        UPDATE workflow_runs
        SET state = $3::text,
            failure = COALESCE($4::text, failure),
            output = COALESCE($5::jsonb, output),
            updated_at = now(),
            ended_at = CASE WHEN $6::boolean THEN now() ELSE ended_at END
        WHERE id = $1 AND state = $2::text
        "#,
        id,
        from.as_str(),
        to.as_str(),
        failure.as_deref(),
        output.as_deref(),
        ended
    )
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Lists a workflow's runs newest first, paginated by keyset on the run id.
pub async fn list_by_workflow(
    conn: &mut PgConnection,
    org_id: &str,
    workflow: &str,
    cursor: Option<&str>,
    limit: i64,
) -> Result<Vec<WorkflowRunRow>> {
    let rows = sqlx::query(r#"
        SELECT id, org_id, project, workflow, generation, input, state, failure,
               output, deadline, trigger, principal, act, needs_advance,
               lease_owner, lease_expires_at, created_at, updated_at, ended_at, successor_run_id, continuation_depth, continuation_history, workflow_handles(id) AS open_handles
        FROM workflow_runs
        WHERE org_id = $1 AND workflow = $2
          AND ($3::text IS NULL OR id < $3::text)
        ORDER BY id DESC
        LIMIT $4
        "#).bind(org_id).bind(workflow).bind(cursor).bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(read_run).collect()
}

/// Ends an advance: releases the lease and, when `again`, flags the run so
/// the next round takes it at once instead of waiting out the lease.
///
/// A flag a completion set while the advance ran is kept.
pub async fn release_lease(conn: &mut PgConnection, id: &str, again: bool) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE workflow_runs
        SET lease_owner = NULL, lease_expires_at = NULL,
            needs_advance = needs_advance OR $2, updated_at = now()
        WHERE id = $1
        "#,
        id,
        again
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads one workflow run and locks its row for the rest of the transaction.
pub async fn get_for_update(conn: &mut PgConnection, id: &str) -> Result<Option<WorkflowRunRow>> {
    let row = sqlx::query(r#"
        SELECT id, org_id, project, workflow, generation, input, state, failure,
               output, deadline, trigger, principal, act, needs_advance,
               lease_owner, lease_expires_at, created_at, updated_at, ended_at, successor_run_id, continuation_depth, continuation_history, workflow_handles(id) AS open_handles
        FROM workflow_runs
        WHERE id = $1
        FOR UPDATE
        "#).bind(id)
    .fetch_optional(conn)
    .await?;
    row.map(read_run).transpose()
}

/// Reserves the run's next CloudEvent sequence (§12.1).
///
/// A run's state events and its steps' events share this one sequence, as a
/// task's state and progress events share the task's. One UPDATE in the
/// caller's transaction, so concurrent emitters never share a number.
pub async fn next_sequence(conn: &mut PgConnection, id: &str) -> Result<i64> {
    sqlx::query_scalar!(
        r#"UPDATE workflow_runs SET next_sequence = next_sequence + 1 WHERE id = $1
           RETURNING next_sequence - 1 AS "sequence!""#,
        id
    )
    .fetch_optional(conn)
    .await?
    .ok_or_else(|| StoreError::NotFound {
        entity: "workflow run",
        id: id.to_owned(),
    })
}

/// Earliest claimable work, including flagged rows temporarily skipped by a lock.
pub async fn next_advance_expiry(conn: &mut PgConnection) -> Result<Option<DateTime<Utc>>> {
    Ok(sqlx::query_scalar(
        "SELECT min(CASE WHEN needs_advance AND lease_expires_at IS NULL THEN now() ELSE lease_expires_at END) FROM workflow_runs WHERE state IN ('pending', 'running')",
    )
    .fetch_one(conn)
    .await?)
}
