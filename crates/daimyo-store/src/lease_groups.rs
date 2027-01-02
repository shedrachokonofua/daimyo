//! Lease groups: places the Org owns (`Org.spec.leaseGroups`), given out by
//! priority, fairness and age (INV-LEASE-8..13).
//!
//! A group is a scope of the `leases` table (`scope_kind = 'group'`). The
//! kernel's [`daimyo_kernel::lease::places`] decides who is next at the moment
//! a place is free, so nothing has to be reordered while work waits.
//!
//! - [`put`], [`rest`] and [`remove`] are what an app does with the place of
//!   its own key, [`stand`] what a turn's supervisor does with the turn's.
//!   They write the row and tell the filler.
//! - [`fill`] alone gives out free places, under the group's lock. The
//!   engine's filler loop calls it on [`WAKE_TOPIC`].
//! - A place ends in the database, by trigger, in the statement that ends the
//!   turn, run or swarm it belongs to (migration 0151).
//!
//! Lock order: [`fill`] waits for the group's lock only (and skips locked
//! place rows). Whoever holds the lock of a task, session, swarm or run never
//! waits for a group's; [`put`] may call [`fill`] after locking the single
//! place it resumes, without waiting on any other row lock.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use daimyo_kernel::lease::{DEFAULT_PRIORITY, Waiter, places};
use daimyo_types::crd::{LeaseGroup, LeaseLifetime};
use daimyo_types::events::{
    CloudEvent, PLACE_V1, TASK_STATE_V1, TaskSubjectKind, source, task_subject,
};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, TaskId};
use daimyo_types::task::{FailureReason, TaskState};
use sqlx::postgres::PgConnection;

use crate::error::{Result, StoreError};
use crate::leases::LeaseRow;
use crate::log_wake::{notify_task, notify_work};
use crate::tasks::{self, TaskPatch};

/// The work topic that tells the filler a place may be free or wanted.
pub const WAKE_TOPIC: &str = "lease-groups";

/// The scope kind of group leases.
pub const SCOPE: &str = "group";

/// The groups of `org` as its spec has them now.
pub async fn of_org(conn: &mut PgConnection, org: &str) -> Result<BTreeMap<String, LeaseGroup>> {
    let spec: Option<Option<serde_json::Value>> =
        sqlx::query_scalar("SELECT spec->'leaseGroups' FROM orgs WHERE org_id = $1")
            .bind(org)
            .fetch_optional(conn)
            .await?;
    // The spec was written from the typed resource; one that does not read
    // limits nothing.
    Ok(spec
        .flatten()
        .and_then(|groups| serde_json::from_value(groups).ok())
        .unwrap_or_default())
}

/// Where a turn stands with its project's group.
#[derive(Clone, Debug, PartialEq)]
pub enum Standing {
    /// It may run: it has a place, or its project's turns need none.
    Go,
    /// It has just got its place, or its project no longer needs one. Its time
    /// limits were moved by what it waited.
    Begun {
        /// The group.
        group: String,
        /// Seconds.
        waited: f64,
    },
    /// It waits; [`fill`] wakes the task's log when it has a place.
    Wait,
}

/// Asks for the place of an agent turn, or tells where it stands.
///
/// The project's group is read each time, so a turn follows a change of the
/// Org's spec. A command task is not an agent turn and never waits.
pub async fn stand(conn: &mut PgConnection, task: &TaskId) -> Result<Standing> {
    type Row = (
        String,
        bool,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<bool>,
        Option<bool>,
    );
    let row: Option<Row> = sqlx::query_as(
        "SELECT t.org_id, t.task_mode = 'command',
                (SELECT g.key FROM orgs o, jsonb_each(o.spec->'leaseGroups') g
                 WHERE o.org_id = t.org_id AND g.value->>'lifetime' = 'turn'
                   AND g.value->'projects' ? t.project
                   AND (coalesce(jsonb_array_length(g.value->'agents'), 0) = 0
                        OR g.value->'agents' ? t.agent)
                   AND (coalesce(jsonb_array_length(g.value->'operations'), 0) = 0
                        OR g.value->'operations' ? t.operation)
                 ORDER BY
                   (coalesce(jsonb_array_length(g.value->'operations'), 0) > 0) DESC,
                   (coalesce(jsonb_array_length(g.value->'agents'), 0) > 0) DESC,
                   g.key
                 LIMIT 1),
                l.scope_id, l.status, l.begun_at IS NOT NULL,
                (l.priority, l.fairness_key, l.order_key) = (
                    coalesce(t.priority, s.priority),
                    coalesce(nullif(t.fairness_key, ''), nullif(s.fairness_key, '')),
                    coalesce(t.order_key, s.order_key))
         FROM tasks t LEFT JOIN leases l ON l.holder_task_id = t.id
         LEFT JOIN swarms s ON s.id = t.swarm_id
         WHERE t.id = $1 AND t.ended_at IS NULL",
    )
    .bind(task.as_str())
    .fetch_optional(&mut *conn)
    .await?;
    let Some((org, command, group, stands_in, status, begun, current)) = row else {
        return Ok(Standing::Go);
    };
    if command || begun == Some(true) {
        return Ok(Standing::Go);
    }
    match (group, stands_in, status.as_deref()) {
        (None, None, _) => Ok(Standing::Go),
        (_, Some(_), Some("held")) | (None, Some(_), _) => begin(conn, task).await,
        (Some(group), None, _) => {
            join(conn, &org, &group, task).await?;
            Ok(Standing::Wait)
        }
        // Only a complete task/swarm rank can compare equal. SQL NULL keeps
        // inherited fields on the locked path, including late workflow links.
        (Some(group), Some(prior), Some("waiting")) if group == prior && current == Some(true) => {
            Ok(Standing::Wait)
        }
        (Some(group), Some(_), _) => {
            // Lock the task row before reading its rank so a concurrent
            // `set_rank(Task)` cannot commit between `ranks()` and the update
            // and be overwritten with a stale priority.
            sqlx::query("SELECT 1 FROM tasks WHERE id = $1 FOR SHARE")
                .bind(task.as_str())
                .fetch_optional(&mut *conn)
                .await?;
            // Its group, and what ranks it, may have changed since it joined:
            // a workflow names the task of a step after it was admitted.
            let rank = ranks(conn, &[task.to_string()])
                .await?
                .remove(task.as_str())
                .unwrap_or_else(|| Rank::unset(task.as_str()));
            let moved = sqlx::query(
                "UPDATE leases SET scope_id = $2, resource = $2, priority = $3, fairness_key = $4, order_key = $5
                 WHERE holder_task_id = $1 AND status = 'waiting'
                   AND (scope_id, priority, fairness_key, order_key) IS DISTINCT FROM ($2, $3, $4, $5)",
            )
            .bind(task.as_str())
            .bind(&group)
            .bind(rank.priority)
            .bind(rank.key)
            .bind(rank.order_key)
            .execute(&mut *conn)
            .await?;
            if moved.rows_affected() > 0 {
                notify_work(conn, WAKE_TOPIC).await?;
            }
            Ok(Standing::Wait)
        }
    }
}

/// Puts a turn in line. The lock on the task makes its end wait or be seen: a
/// place added beside the end would outlive the turn, and nothing removes it.
async fn join(conn: &mut PgConnection, org: &str, group: &str, task: &TaskId) -> Result<()> {
    sqlx::query("SELECT 1 FROM tasks WHERE id = $1 FOR UPDATE")
        .bind(task.as_str())
        .fetch_optional(&mut *conn)
        .await?;
    let rank = ranks(conn, &[task.to_string()])
        .await?
        .remove(task.as_str())
        .unwrap_or_else(|| Rank::unset(task.as_str()));
    sqlx::query(
        "INSERT INTO leases (id, org_id, scope_kind, scope_id, resource, mode, holder_instance,
             holder_task_id, holder_name, release_on, status, priority, fairness_key, since, order_key)
         SELECT 'turn:' || t.id, $2, 'group', $3, $3, 'capacity', 'task:' || t.id, t.id, 'turn',
             'turn', 'waiting', $4, $5, COALESCE($6, now()), $7
         FROM tasks t WHERE t.id = $1 AND t.ended_at IS NULL FOR UPDATE
         ON CONFLICT DO NOTHING",
    )
    .bind(task.as_str())
    .bind(org)
    .bind(group)
    .bind(rank.priority)
    .bind(rank.key)
    .bind(rank.since)
    .bind(rank.order_key)
    .execute(&mut *conn)
    .await?;
    notify_work(conn, WAKE_TOPIC).await
}

/// Upper bound on persisted `tasks.execution_budget_secs` so Postgres interval
/// conversion stays exact and never overflows (100 years).
pub const MAX_EXECUTION_BUDGET_SECS: i64 = 100 * 365 * 86_400;

/// Records a session turn's immutable operation execution budget in seconds,
/// separate from its submission-time `tasks.deadline`.
pub async fn set_task_execution_budget(
    conn: &mut PgConnection,
    task: &TaskId,
    budget_secs: i64,
) -> Result<()> {
    sqlx::query("UPDATE tasks SET execution_budget_secs = $2 WHERE id = $1")
        .bind(task.as_str())
        .bind(budget_secs.clamp(0, MAX_EXECUTION_BUDGET_SECS))
        .execute(conn)
        .await?;
    Ok(())
}

/// Returns `Some(parent_deadline)` when `task` is a non-background child whose
/// caller's deadline has already passed (`parent.deadline <= now()`).
pub async fn parent_deadline_passed(
    conn: &mut PgConnection,
    task: &TaskId,
) -> Result<Option<DateTime<Utc>>> {
    Ok(sqlx::query_scalar(
        "SELECT p.deadline
         FROM tasks t
         JOIN tasks p ON p.id = t.parent_task_id
         WHERE t.id = $1 AND NOT t.background_call AND p.deadline <= now()",
    )
    .bind(task.as_str())
    .fetch_optional(conn)
    .await?)
}

/// Checks whether a pending session turn is already expired by a hard bound
/// (`sessions.expires_at`, bounded `swarms.expires_at`, or non-background
/// `parent.deadline`), by a zero execution budget, or (once its clock has
/// started) by its committed `tasks.deadline`.
///
/// Returns `Some(effective_deadline)` when expired.
pub async fn session_turn_expired_before_start(
    conn: &mut PgConnection,
    task: &TaskId,
) -> Result<Option<DateTime<Utc>>> {
    let row: Option<(Option<DateTime<Utc>>, DateTime<Utc>)> = sqlx::query_as(
        "WITH bounds AS (
             SELECT t.deadline AS current_deadline,
                    t.queue_started,
                    t.execution_budget_secs,
                    now() AS ts,
                    LEAST(
                        s.expires_at,
                        CASE WHEN sw.ttl_s > 0 THEN sw.expires_at END,
                        CASE WHEN NOT t.background_call THEN p.deadline END
                    ) AS hard_bound
             FROM tasks t
             JOIN sessions s ON s.id = t.session_id
             LEFT JOIN swarms sw ON sw.id = t.swarm_id
             LEFT JOIN tasks p ON p.id = t.parent_task_id
             WHERE t.id = $1
         )
         SELECT CASE
                    WHEN queue_started IS NOT NULL
                         AND LEAST(current_deadline, hard_bound) <= ts
                        THEN LEAST(current_deadline, hard_bound)
                    WHEN queue_started IS NULL AND hard_bound <= ts
                        THEN hard_bound
                    WHEN queue_started IS NULL AND execution_budget_secs = 0
                        THEN ts
                END,
                ts
         FROM bounds",
    )
    .bind(task.as_str())
    .fetch_optional(conn)
    .await?;
    Ok(row.and_then(|(expired, _)| expired))
}

/// Starts a session turn's execution budget clock once when it can actually
/// run (or preserves an already-started post-grant deadline while tightening
/// to any earlier hard bound). Never double-credits wait time.
///
/// Returns `(effective_deadline, db_now)` for the task row.
pub async fn start_session_turn_clock(
    conn: &mut PgConnection,
    task: &TaskId,
) -> Result<Option<(DateTime<Utc>, DateTime<Utc>)>> {
    Ok(sqlx::query_as(
        "WITH bounds AS (
             SELECT t.id,
                    t.deadline AS current_deadline,
                    t.queue_started,
                    now() AS ts,
                    CASE
                        WHEN t.execution_budget_secs IS NOT NULL
                            THEN LEAST(GREATEST(t.execution_budget_secs, 0), $2::bigint)::double precision * interval '1 second'
                        ELSE GREATEST(t.deadline - t.created_at, interval '0')
                    END AS budget,
                    GREATEST(
                        0,
                        LEAST(
                            COALESCE(
                                t.execution_budget_secs,
                                GREATEST(0, floor(extract(epoch FROM t.deadline - t.created_at))::bigint)
                            ),
                            $2::bigint
                        )
                    ) AS resolved_budget_secs,
                    LEAST(
                        s.expires_at,
                        CASE WHEN sw.ttl_s > 0 THEN sw.expires_at END,
                        CASE WHEN NOT t.background_call THEN p.deadline END
                    ) AS hard_bound
             FROM tasks t
             JOIN sessions s ON s.id = t.session_id
             LEFT JOIN swarms sw ON sw.id = t.swarm_id
             LEFT JOIN tasks p ON p.id = t.parent_task_id
             WHERE t.id = $1
         ),
         computed AS (
             SELECT id, current_deadline, queue_started, ts, hard_bound, resolved_budget_secs,
                    LEAST(ts + budget, hard_bound) AS fresh_deadline
             FROM bounds
         ),
         updated AS (
             UPDATE tasks t
             SET deadline = CASE
                     WHEN c.queue_started IS NULL THEN c.fresh_deadline
                     ELSE LEAST(c.current_deadline, c.hard_bound)
                 END,
                 execution_budget_secs = COALESCE(t.execution_budget_secs, c.resolved_budget_secs),
                 queue_started = CASE
                     WHEN c.queue_started IS NULL THEN (c.fresh_deadline > c.ts)
                     ELSE t.queue_started
                 END,
                 updated_at = c.ts
             FROM computed c
             WHERE t.id = c.id
               AND (c.queue_started IS NULL OR c.hard_bound < c.current_deadline)
             RETURNING t.deadline
         )
         SELECT COALESCE(u.deadline, LEAST(c.current_deadline, c.hard_bound)), c.ts
         FROM computed c
         LEFT JOIN updated u ON true",
    )
    .bind(task.as_str())
    .bind(MAX_EXECUTION_BUDGET_SECS)
    .fetch_optional(conn)
    .await?)
}

/// Releases held `lifetime: turn` lease-group places belonging to still-`pending`
/// turns of `session` back to `'waiting'` so another runnable session can use
/// them during Molecule capacity backoff.
///
/// Preserves `created_at`, `since`, `priority`, `fairness_key`, and `order_key`
/// so rank and anti-starvation seniority are untouched; clears `granted_at`,
/// `fencing_token`, and `begun_at` so re-granting issues a strictly higher
/// fencing token; and keeps `tasks.queue_credited_at` so [`begin`] credits
/// only the additional wait since the previous grant.
pub async fn release_unusable_turn_places(conn: &mut PgConnection, session: &str) -> Result<u64> {
    let released: Vec<String> = sqlx::query_scalar(
        "WITH target AS (
             SELECT t.id AS task_id, l.id AS lease_id, l.begun_at
             FROM tasks t
             JOIN leases l ON l.holder_task_id = t.id
             WHERE t.session_id = $1 AND t.state = 'pending' AND t.ended_at IS NULL
               AND l.scope_kind = 'group' AND l.status = 'held'
             ORDER BY t.id
             FOR UPDATE OF t, l
         ),
         reset_tasks AS (
             UPDATE tasks t
             SET execution_budget_secs = COALESCE(
                     t.execution_budget_secs,
                     CASE WHEN tg.begun_at IS NOT NULL THEN
                         GREATEST(0, LEAST(floor(extract(epoch FROM t.deadline - tg.begun_at))::bigint, $2::bigint))
                     END
                 ),
                 queue_started = NULL,
                 queue_wait_applied = false
             FROM target tg
             WHERE t.id = tg.task_id AND tg.begun_at IS NOT NULL
         ),
         reset_leases AS (
             UPDATE leases l
             SET status = 'waiting',
                 granted_at = NULL,
                 fencing_token = NULL,
                 begun_at = NULL
             FROM target tg
             WHERE l.id = tg.lease_id
             RETURNING l.id
         )
         SELECT id FROM reset_leases",
    )
    .bind(session)
    .bind(MAX_EXECUTION_BUDGET_SECS)
    .fetch_all(&mut *conn)
    .await?;
    if !released.is_empty() {
        notify_work(conn, WAKE_TOPIC).await?;
    }
    Ok(released.len() as u64)
}

/// Starts the clocks of a turn that has its place: what it waited is added
/// to its own deadline (for session turns, starting its execution budget from
/// `now()`, capped by hard session/swarm/parent bounds so pre-lease session
/// serialization wait is credited once without double-counting), to its
/// session's lifetime, to the timeout of the workflow step it runs for, and to
/// its swarm's lifetime as far as nothing else of the swarm ran meanwhile.
async fn begin(conn: &mut PgConnection, task: &TaskId) -> Result<Standing> {
    let Some((created_at, credit_from, session, swarm, ts)) = sqlx::query_as::<
        _,
        (
            DateTime<Utc>,
            DateTime<Utc>,
            Option<String>,
            Option<String>,
            DateTime<Utc>,
        ),
    >(
        "SELECT l.created_at,
                GREATEST(l.created_at, COALESCE(t.queue_credited_at, l.created_at)),
                t.session_id,
                t.swarm_id,
                now()
         FROM leases l JOIN tasks t ON t.id = l.holder_task_id
         WHERE l.holder_task_id = $1 AND l.begun_at IS NULL",
    )
    .bind(task.as_str())
    .fetch_optional(&mut *conn)
    .await?
    else {
        return Ok(Standing::Go);
    };
    // Runs lock before machine instances, swarms, sessions and tasks.
    let runs: Vec<String> = sqlx::query_scalar(
        "SELECT workflow_run_id FROM workflow_steps WHERE task_id = $1 AND state = 'running'",
    )
    .bind(task.as_str())
    .fetch_all(&mut *conn)
    .await?;
    if !runs.is_empty() {
        sqlx::query(
            "UPDATE workflow_runs SET needs_advance = true, updated_at = $2 WHERE id = ANY($1)",
        )
        .bind(&runs)
        .bind(ts)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "UPDATE workflow_steps SET started_at = started_at + ($3 - $2)
             WHERE task_id = $1 AND state = 'running'",
        )
        .bind(task.as_str())
        .bind(credit_from)
        .bind(ts)
        .execute(&mut *conn)
        .await?;
        notify_work(conn, "workflows").await?;
    }
    // Shift any active/faulted machine state deadline waiting on this task
    // by the portion of its uncredited queue wait that overlaps the current state visit.
    let instances: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM machine_instances
        WHERE turn_task=$1 AND status IN ('active','faulted') ORDER BY id FOR UPDATE",
    )
    .bind(task.as_str())
    .fetch_all(&mut *conn)
    .await?;
    for instance_id in instances {
        let crate::machines::MovedDeadline {
            state,
            waited_secs,
            due_at,
        } = crate::machine_wait::own(conn, &instance_id, credit_from, ts, true).await?;
        if let Some(new_due_at) = due_at
            && waited_secs > 0
        {
            tracing::info!(
                instance = %instance_id,
                state = %state,
                waitedSecs = waited_secs,
                dueAt = %new_due_at,
                "machine state deadline moved"
            );
        }
    }
    if let Some(swarm) = swarm {
        sqlx::query(
            "UPDATE swarms s SET expires_at = s.expires_at + ($4 - GREATEST($2,
                 (SELECT max(o.ended_at) FROM tasks o WHERE o.swarm_id = s.id AND o.id <> $3)))
             WHERE s.id = $1 AND s.ttl_s > 0 AND s.state = 'open'
               AND NOT EXISTS (SELECT FROM tasks o WHERE o.swarm_id = s.id AND o.id <> $3
                   AND o.state IN ('admitted', 'starting', 'running', 'canceling'))",
        )
        .bind(swarm)
        .bind(credit_from)
        .bind(task.as_str())
        .bind(ts)
        .execute(&mut *conn)
        .await?;
    }
    if let Some(session) = &session {
        sqlx::query("UPDATE sessions SET expires_at = expires_at + ($3 - $2) WHERE id = $1")
            .bind(session)
            .bind(credit_from)
            .bind(ts)
            .execute(&mut *conn)
            .await?;
    }
    if session.is_some() {
        sqlx::query(
            "WITH bounds AS (
                 SELECT t.id,
                        CASE
                            WHEN t.execution_budget_secs IS NOT NULL
                                THEN LEAST(GREATEST(t.execution_budget_secs, 0), $4::bigint)::double precision * interval '1 second'
                            ELSE GREATEST(t.deadline - t.created_at, interval '0')
                        END AS budget,
                        GREATEST(
                            0,
                            LEAST(
                                COALESCE(
                                    t.execution_budget_secs,
                                    GREATEST(0, floor(extract(epoch FROM t.deadline - t.created_at))::bigint)
                                ),
                                $4::bigint
                            )
                        ) AS resolved_budget_secs,
                        LEAST(
                            s.expires_at,
                            CASE WHEN sw.ttl_s > 0 THEN sw.expires_at END,
                            CASE WHEN NOT t.background_call THEN p.deadline END
                        ) AS hard_bound
                 FROM tasks t
                 JOIN sessions s ON s.id = t.session_id
                 LEFT JOIN swarms sw ON sw.id = t.swarm_id
                 LEFT JOIN tasks p ON p.id = t.parent_task_id
                 WHERE t.id = $1
             )
             UPDATE tasks t
             SET deadline = LEAST($3 + b.budget, b.hard_bound),
                 execution_budget_secs = COALESCE(t.execution_budget_secs, b.resolved_budget_secs),
                 queue_started = (LEAST($3 + b.budget, b.hard_bound) > $3),
                 queue_waited_secs = GREATEST(0, floor(extract(epoch FROM $3 - $2))::bigint),
                 queue_entered_at = $2,
                 queue_credited_at = $3,
                 queue_left_at = NULL,
                 queue_wait_applied = true,
                 updated_at = $3
             FROM bounds b
             WHERE t.id = b.id",
        )
        .bind(task.as_str())
        .bind(created_at)
        .bind(ts)
        .bind(MAX_EXECUTION_BUDGET_SECS)
        .execute(&mut *conn)
        .await?;
    } else {
        sqlx::query(
            "UPDATE tasks
             SET deadline = LEAST(
                     deadline + ($4 - $3),
                     COALESCE(
                         (SELECT wr.deadline
                          FROM workflow_runs wr
                          WHERE wr.id = tasks.trigger->>'workflow_run_id'),
                         'infinity'::timestamptz
                     )
                 ),
                 queue_started = true,
                 queue_waited_secs = GREATEST(0, floor(extract(epoch FROM $4 - $2))::bigint),
                 queue_entered_at = $2,
                 queue_credited_at = $4,
                 queue_left_at = NULL,
                 queue_wait_applied = true,
                 updated_at = $4
             WHERE id = $1",
        )
        .bind(task.as_str())
        .bind(created_at)
        .bind(credit_from)
        .bind(ts)
        .execute(&mut *conn)
        .await?;
    }
    // A turn whose project left the group goes on without a place.
    let begun: Option<(String, f64)> = sqlx::query_as(
        "WITH gone AS (DELETE FROM leases WHERE holder_task_id = $1 AND status = 'waiting'
                       RETURNING scope_id, created_at),
              held AS (UPDATE leases SET begun_at = $2
                       WHERE holder_task_id = $1 AND status = 'held' AND begun_at IS NULL
                       RETURNING scope_id, created_at)
         SELECT scope_id, GREATEST(0.0, extract(epoch FROM $2 - $3)::float8)
         FROM (SELECT * FROM gone UNION ALL SELECT * FROM held) l",
    )
    .bind(task.as_str())
    .bind(ts)
    .bind(credit_from)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(
        begun.map_or(Standing::Go, |(group, waited)| Standing::Begun {
            group,
            waited,
        }),
    )
}

/// Whether a turn that `task` names has yet to begin: its time limits do not
/// run (INV-LEASE-10).
pub async fn waits(conn: &mut PgConnection, task: &TaskId) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM leases WHERE holder_task_id = $1 AND begun_at IS NULL)",
    )
    .bind(task.as_str())
    .fetch_one(conn)
    .await?)
}

/// Whether a turn of `session` has yet to begin; see [`waits`].
pub async fn session_waits(conn: &mut PgConnection, session: &str) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM tasks t JOIN leases l ON l.holder_task_id = t.id
             WHERE t.session_id = $1 AND t.ended_at IS NULL AND l.begun_at IS NULL)",
    )
    .bind(session)
    .fetch_one(conn)
    .await?)
}

/// The groups with something to do, as `(org, group)`: someone waits, or a
/// place is over.
pub async fn wanted(conn: &mut PgConnection) -> Result<Vec<(String, String)>> {
    Ok(sqlx::query_as(
        "SELECT DISTINCT org_id, scope_id FROM leases
         WHERE scope_kind = 'group'
           AND (status = 'waiting' OR (holder_key IS NOT NULL AND expires_at <= now()))
         ORDER BY 1, 2",
    )
    .fetch_all(conn)
    .await?)
}

/// Why a held place does not count, as SQL over `l`: its agent waits for an
/// agent it called, or for a person's answer. It takes no part until then,
/// and counting it would let callers fill a group and wait forever for the
/// agents they called (INV-LEASE-10).
macro_rules! blocked {
    () => {
        "CASE WHEN l.holder_task_id IS NULL THEN NULL
              WHEN EXISTS (SELECT FROM tasks c WHERE c.parent_task_id = l.holder_task_id
                           AND c.ended_at IS NULL AND c.session_id IS NULL
                           AND NOT c.background_call) THEN 'agent'
              WHEN EXISTS (SELECT FROM approvals a WHERE a.task_id = l.holder_task_id
                           AND a.kind = 'tool' AND a.state = 'open' AND a.job_id IS NULL)
              THEN 'person' END"
    };
}

/// Floor before a queued machine-awaited turn fails with `no_place`, so short
/// fairness-aging `overdueAfter` values (e.g. `30m`) never kill queued work.
pub const MIN_NO_PLACE_SECS: i64 = 2 * 24 * 60 * 60;

/// Ends the places of a group that are over, and gives the free ones to the
/// waiters whose turn it is ([`places`]). Turns are woken; apps have an event
/// and, when they named a run, it is told by the loop over [`untold`].
///
/// The rules are the Org's at this moment. A group the Org no longer has holds
/// nobody back: its waiting turns are woken to go on without a place.
///
/// Returns the seconds that each app waited for the place it got.
pub async fn fill(conn: &mut PgConnection, org: &str, group: &str) -> Result<Vec<f64>> {
    let (waited, _) = fill_reporting(conn, org, group).await?;
    Ok(waited)
}

/// Like [`fill`], and also returns the machine-awaited turns ended with
/// `no_place` so the engine can settle them after commit (ledger, archive,
/// metrics and immediate `turnEnded` delivery).
pub async fn fill_reporting(
    conn: &mut PgConnection,
    org: &str,
    group: &str,
) -> Result<(Vec<f64>, Vec<TaskId>)> {
    crate::leases::lock_scope(conn, org, SCOPE, group).await?;
    end_due(conn, org, group).await?;
    let mut waited = Vec::new();
    let Some(spec) = of_org(conn, org).await?.remove(group) else {
        let turns: Vec<String> = sqlx::query_scalar(
            "SELECT holder_task_id FROM leases WHERE org_id = $1 AND scope_kind = 'group'
             AND scope_id = $2 AND status = 'waiting' AND holder_task_id IS NOT NULL",
        )
        .bind(org)
        .bind(group)
        .fetch_all(&mut *conn)
        .await?;
        for task in turns {
            notify_task(conn, &task).await?;
        }
        return Ok((waited, Vec::new()));
    };
    let rules = spec.rules();
    // Expire machine-awaited turns only after at least 2 days (or twice
    // overdueAfter when longer), even when the group is full or paused (capacity: 0).
    let no_place_after = rules.overdue.saturating_mul(2).max(MIN_NO_PLACE_SECS);
    let expired = expire_no_place(conn, org, group, no_place_after).await?;
    // Only this function grants, under the lock it holds, so the places in
    // use can only become fewer after this read, except when an untracked open
    // swarm registers ([`put`]), which may exceed the rules so it counts.
    let running: Vec<String> = sqlx::query_scalar(concat!(
        "SELECT fairness_key FROM (SELECT l.fairness_key, ",
        blocked!(),
        " AS blocked FROM leases l WHERE l.org_id = $1 AND l.scope_kind = 'group'
          AND l.scope_id = $2 AND l.status = 'held') h WHERE h.blocked IS NULL"
    ))
    .bind(org)
    .bind(group)
    .fetch_all(&mut *conn)
    .await?;
    if running.len() >= rules.capacity {
        return Ok((waited, expired));
    }
    // A row that is being changed is skipped, never waited for: whoever
    // changes it tells the filler. Skip canceled turns so they never steal a slot.
    let waiting: Vec<Candidate> = sqlx::query_as(
        "SELECT l.id, l.priority, l.fairness_key, l.order_key,
                (SELECT operation FROM tasks WHERE id = l.holder_task_id) AS operation,
                extract(epoch FROM now() - l.created_at)::bigint AS waited,
                extract(epoch FROM now() - l.since)::bigint AS age
         FROM leases l
         WHERE l.org_id = $1 AND l.scope_kind = 'group' AND l.scope_id = $2
           AND l.status = 'waiting'
           AND NOT EXISTS (
               SELECT 1 FROM tasks t WHERE t.id = l.holder_task_id AND t.cancel_requested
           )
           AND NOT EXISTS (
               SELECT 1 FROM tasks t JOIN sessions s ON s.id = t.session_id
               WHERE t.id = l.holder_task_id AND s.capacity_wait_until > now()
           )
         ORDER BY l.since, l.created_at, l.id FOR UPDATE OF l SKIP LOCKED",
    )
    .bind(org)
    .bind(group)
    .fetch_all(&mut *conn)
    .await?;
    if waiting.is_empty() {
        return Ok((waited, expired));
    }
    // Keep `SKIP LOCKED` so `fill` never deadlocks with `put`, but do not
    // grant a lower-priority waiter past a locked waiting row; retry instead.
    let locked_ids: Vec<String> = waiting.iter().map(|c| c.id.clone()).collect();
    let skipped: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM leases l
             WHERE l.org_id = $1 AND l.scope_kind = 'group' AND l.scope_id = $2
               AND l.status = 'waiting'
               AND NOT EXISTS (
                   SELECT 1 FROM tasks t WHERE t.id = l.holder_task_id AND t.cancel_requested
               )
               AND NOT EXISTS (
                   SELECT 1 FROM tasks t JOIN sessions s ON s.id = t.session_id
                   WHERE t.id = l.holder_task_id AND s.capacity_wait_until > now()
               )
               AND NOT (l.id = ANY($3))
         )",
    )
    .bind(org)
    .bind(group)
    .bind(&locked_ids)
    .fetch_one(&mut *conn)
    .await?;
    if skipped {
        notify_work(conn, WAKE_TOPIC).await?;
        return Ok((waited, expired));
    }
    let last = last_grants(conn, org, group, Some(rules.overdue)).await?;
    let running: Vec<&str> = running.iter().map(String::as_str).collect();
    let last: BTreeMap<&str, i64> = last.iter().map(|(k, n)| (k.as_str(), *n)).collect();
    let line: Vec<Waiter<'_>> = waiting.iter().map(|c| c.waiter(&spec)).collect();
    for i in places(&rules, &running, &last, &line) {
        let row = crate::leases::grant(conn, &waiting[i].id).await?;
        note_grant(conn, &row, &waiting[i].fairness_key).await?;
        if let Some(task) = row.holder_instance.strip_prefix("task:") {
            notify_task(conn, task).await?;
        } else {
            event(conn, &waiting[i].id, "granted", None).await?;
            notify_work(conn, GRANTS_TOPIC).await?;
            waited.push(
                i32::try_from(waiting[i].waited)
                    .map(f64::from)
                    .unwrap_or(f64::MAX),
            );
        }
    }
    Ok((waited, expired))
}

#[derive(sqlx::FromRow)]
struct ExpiredCandidate {
    id: String,
    org_id: String,
    project: String,
    agent: String,
    state: String,
    is_session: bool,
    waited_secs: i64,
    instance_id: String,
}

/// Ends machine-awaited turns that waited at least `limit_secs` (at least 2
/// days, or twice the group's `overdueAfter` when longer) with failure reason
/// `no_place` through `tasks::transition` so the terminal event commits atomically.
/// Runs under the group lock with `SKIP LOCKED` so it never blocks active rows.
async fn expire_no_place(
    conn: &mut PgConnection,
    org: &str,
    group: &str,
    limit_secs: i64,
) -> Result<Vec<TaskId>> {
    // Guard against absurdly large configured durations overflowing Postgres interval.
    const MAX_LIMIT_SECS: i64 = 1000 * 365 * 86_400;
    if limit_secs > MAX_LIMIT_SECS {
        return Ok(Vec::new());
    }
    let limit_secs = limit_secs.max(0);
    let expired: Vec<ExpiredCandidate> = sqlx::query_as(
        "SELECT t.id, t.org_id, t.project, t.agent, t.state,
                t.session_id IS NOT NULL AS is_session,
                GREATEST(0, floor(extract(epoch FROM now() - l.created_at))::bigint) AS waited_secs,
                mi.id AS instance_id
         FROM leases l
         JOIN tasks t ON t.id = l.holder_task_id
         JOIN machine_instances mi ON mi.turn_task = t.id AND mi.status IN ('active', 'faulted')
         WHERE l.org_id = $1 AND l.scope_kind = 'group' AND l.scope_id = $2
           AND l.status = 'waiting' AND l.begun_at IS NULL
           AND t.ended_at IS NULL AND t.state IN ('pending', 'admitted')
           AND l.created_at <= now() - ($3::bigint * interval '1 second')
         ORDER BY l.created_at, l.id
         FOR UPDATE OF l, t SKIP LOCKED",
    )
    .bind(org)
    .bind(group)
    .bind(limit_secs)
    .fetch_all(&mut *conn)
    .await?;
    let mut ended = Vec::with_capacity(expired.len());
    for row in expired {
        let task = crate::store::parse_id::<TaskId>("task", row.id)?;
        let org_name = crate::store::parse_id::<OrgName>("org", row.org_id)?;
        let project_name = crate::store::parse_id::<ProjectName>("project", row.project)?;
        let agent_name = crate::store::parse_id::<AgentName>("agent", row.agent)?;
        let from = crate::store::parse_enum::<TaskState>("task state", &row.state)?;
        let message = format!(
            "waiting for an agent place: waited {}s in group {group}",
            row.waited_secs
        );
        let subject = task_subject(
            &org_name,
            &project_name,
            &agent_name,
            &task,
            TaskSubjectKind::State,
        );
        let event = CloudEvent::new(
            source(&org_name, &project_name),
            subject.clone(),
            TASK_STATE_V1,
            0,
            serde_json::json!({ "state": "failed", "reason": "no_place" }),
        );
        let patch = TaskPatch {
            ended: true,
            failure_reason: Some(FailureReason::NoPlace),
            failure_message: Some(message),
            ..TaskPatch::default()
        };
        match tasks::transition(
            conn,
            &task,
            from,
            TaskState::Failed,
            Some(FailureReason::NoPlace),
            patch,
            event,
            &subject,
        )
        .await
        {
            Ok(_) => {
                tracing::warn!(
                    instance = %row.instance_id,
                    task = %task,
                    group = %group,
                    waitedSecs = row.waited_secs,
                    "machine turn ended with no_place"
                );
                if row.is_session {
                    notify_work(conn, "sessions").await?;
                }
                ended.push(task);
            }
            Err(StoreError::StaleState) => {}
            Err(err) => return Err(err),
        }
    }
    Ok(ended)
}

#[derive(sqlx::FromRow)]
struct Candidate {
    operation: Option<String>,
    id: String,
    priority: i16,
    fairness_key: String,
    order_key: Option<String>,
    waited: i64,
    age: i64,
}

impl Candidate {
    fn waiter(&self, spec: &LeaseGroup) -> Waiter<'_> {
        Waiter {
            preferred: self
                .operation
                .as_ref()
                .is_some_and(|op| spec.preferred_operations.contains(op)),
            priority: self.priority,
            key: &self.fairness_key,
            order_key: self.order_key.as_deref(),
            waited: self.waited,
            age: self.age,
        }
    }
}

/// When each fairness key last got a place. With `forget`, keys whose last
/// grant is older than this many seconds are removed first: whoever waits
/// that long is overdue, and the keys no longer decide.
async fn last_grants(
    conn: &mut PgConnection,
    org: &str,
    group: &str,
    forget: Option<i64>,
) -> Result<Vec<(String, i64)>> {
    if let Some(secs) = forget {
        sqlx::query(
            "DELETE FROM lease_group_keys WHERE org_id = $1 AND group_name = $2
             AND granted_at < now() - make_interval(secs => $3)",
        )
        .bind(org)
        .bind(group)
        .bind(secs)
        .execute(&mut *conn)
        .await?;
    }
    Ok(sqlx::query_as(
        "SELECT fairness_key, last_token FROM lease_group_keys
         WHERE org_id = $1 AND group_name = $2",
    )
    .bind(org)
    .bind(group)
    .fetch_all(conn)
    .await?)
}

async fn note_grant(conn: &mut PgConnection, row: &LeaseRow, key: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO lease_group_keys (org_id, group_name, fairness_key, last_token)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (org_id, group_name, fairness_key)
         DO UPDATE SET last_token = EXCLUDED.last_token, granted_at = now()",
    )
    .bind(&row.org_id)
    .bind(&row.scope_id)
    .bind(key)
    .bind(row.fencing_token)
    .execute(conn)
    .await?;
    Ok(())
}

/// Ends the places of apps that are over. One that was held rests for a week,
/// in case its work goes on; the others are forgotten.
async fn end_due(conn: &mut PgConnection, org: &str, group: &str) -> Result<()> {
    let due: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT id, status, ends FROM leases WHERE org_id = $1 AND scope_kind = 'group'
         AND scope_id = $2 AND holder_key IS NOT NULL AND expires_at <= now()
         ORDER BY id FOR UPDATE SKIP LOCKED",
    )
    .bind(org)
    .bind(group)
    .fetch_all(&mut *conn)
    .await?;
    for (id, status, why) in due {
        end(conn, &id, &status, why.as_deref()).await?;
    }
    Ok(())
}

async fn end(conn: &mut PgConnection, id: &str, status: &str, why: Option<&str>) -> Result<()> {
    event(conn, id, "ended", Some(why.unwrap_or("expired"))).await?;
    let sql = if status == "held" {
        "UPDATE leases SET status = 'resting', ttl_secs = NULL, ends = 'forgotten',
             expires_at = now() + interval '7 days' WHERE id = $1"
    } else {
        "DELETE FROM leases WHERE id = $1"
    };
    sqlx::query(sql).bind(id).execute(conn).await?;
    Ok(())
}

/// Writes a `daimyo.place.v1` event about the app's place `id`, as it is now.
async fn event(conn: &mut PgConnection, id: &str, what: &str, reason: Option<&str>) -> Result<()> {
    let (org, project, key, group, number, priority): (String, String, String, String, i64, i16) =
        sqlx::query_as(
            "SELECT org_id, project, holder_key, scope_id, number, priority
             FROM leases WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&mut *conn)
        .await?;
    let event = CloudEvent::new(
        format!("/orgs/{org}/projects/{project}"),
        format!("places/{key}"),
        PLACE_V1,
        number,
        serde_json::json!({"kind": what, "key": key, "group": group, "number": number,
            "priority": priority, "reason": reason}),
    );
    let subject = daimyo_types::events::place_subject(&org, &project, &key);
    let event = serde_json::to_value(&event).expect("event is serializable");
    crate::outbox::insert(conn, &org, &subject, &event).await?;
    Ok(())
}

/// What an app's place lives by.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Follows {
    /// It ends with this workflow run, or the last of its continuations.
    Run(String),
    /// It ends when this swarm is closed.
    Swarm(String),
    /// It ends when nobody asks again for this many seconds.
    Asking(i64),
}

/// An app's ask for the place of its key.
#[derive(Clone, Debug)]
pub struct Ask<'a> {
    /// Org.
    pub org: &'a str,
    /// Project.
    pub project: &'a str,
    /// The app's own key, unique in the project.
    pub key: &'a str,
    /// The group it wants a place in.
    pub group: &'a str,
    /// The number the app knows; a handover needs it.
    pub number: Option<i64>,
    /// `None` keeps what it has, or takes the default.
    pub priority: Option<i16>,
    /// `None` keeps what it has.
    pub fairness_key: Option<&'a str>,
    /// When the work began. `None` keeps what it has, or is now.
    pub since: Option<DateTime<Utc>>,
    /// `None` keeps what it has, or is one hour of [`Follows::Asking`].
    pub follows: Option<Follows>,
    /// `{"run", "name"}`: the signal for the run when it is granted.
    pub wake: Option<serde_json::Value>,
    /// The work goes on now: it held a place in this group before, or its
    /// swarm runs already and has none.
    pub continuing: bool,
}

/// Why an app's call was refused. Nothing was changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The Org has no such group for this project, or only turns may use it.
    NoGroup,
    /// The run or swarm to follow does not exist in the project or is over.
    Over,
    /// The call is about an earlier ask; the place has this number now.
    Number(i64),
    /// There is no place for the key.
    NoPlace,
    /// Only a key whose place in this group rests may resume, or a new one
    /// whose swarm runs already.
    NotResting,
    /// Only a held place can rest, or carry a swarm.
    NotHeld,
}

/// How long a place lives without being asked for again, unless given.
pub const DEFAULT_TTL_SECS: i64 = 60 * 60;

fn place_id(org: &str, project: &str, key: &str) -> String {
    format!("place:{org}/{project}/{key}")
}

#[derive(sqlx::FromRow)]
struct Current {
    scope_id: String,
    status: String,
    number: i64,
    over: bool,
    ends: Option<String>,
}

/// Locks an app's place. One that is over ends now, not at the next [`fill`].
async fn lock_place(conn: &mut PgConnection, id: &str) -> Result<Option<Current>> {
    let sql = "SELECT scope_id, status, number, COALESCE(expires_at <= now(), false) AS over, ends
               FROM leases WHERE id = $1 FOR UPDATE";
    let now: Option<Current> = sqlx::query_as(sql)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?;
    let Some(over) = now.as_ref().filter(|now| now.over) else {
        return Ok(now);
    };
    end(conn, id, &over.status, over.ends.as_deref()).await?;
    notify_work(conn, WAKE_TOPIC).await?;
    Ok(sqlx::query_as(sql).bind(id).fetch_optional(conn).await?)
}

/// Asks for a place, changes the ask, hands it over to another group, or goes
/// on with resting work. Asking again for the same changes nothing.
pub async fn put(
    conn: &mut PgConnection,
    ask: &Ask<'_>,
) -> Result<std::result::Result<Place, Refusal>> {
    let usable = of_org(conn, ask.org)
        .await?
        .get(ask.group)
        .is_some_and(|g| {
            g.lifetime == LeaseLifetime::Explicit && g.projects.iter().any(|p| p == ask.project)
        });
    if !usable {
        return Ok(Err(Refusal::NoGroup));
    }
    // Share-locked until this commits, so it cannot end unseen.
    let (run, swarm) = match &ask.follows {
        Some(Follows::Run(id)) => (Some(id.as_str()), None),
        Some(Follows::Swarm(id)) => (None, Some(id.as_str())),
        _ => (None, None),
    };
    let followed = match (run, swarm) {
        (Some(id), _) => Some((
            "SELECT id FROM workflow_runs WHERE id = $1 AND org_id = $2 AND project = $3
             AND state IN ('pending', 'running') FOR SHARE",
            id,
        )),
        (_, Some(id)) => Some((
            "SELECT id FROM swarms WHERE id = $1 AND org_id = $2 AND project = $3
             AND state <> 'closed' FOR SHARE",
            id,
        )),
        _ => None,
    };
    if let Some((sql, id)) = followed {
        let live: Option<String> = sqlx::query_scalar(sql)
            .bind(id)
            .bind(ask.org)
            .bind(ask.project)
            .fetch_optional(&mut *conn)
            .await?;
        if live.is_none() {
            return Ok(Err(Refusal::Over));
        }
    }
    let id = place_id(ask.org, ask.project, ask.key);
    let mut now = lock_place(conn, &id).await?;
    let new = now.is_none();
    // Work from before the group had a limit: its swarm runs already.
    let runs = ask.continuing
        && new
        && swarm.is_some()
        && !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM leases WHERE follows_swarm = $1)",
        )
        .bind(swarm)
        .fetch_one(&mut *conn)
        .await?;
    if new {
        if ask.continuing && !runs {
            return Ok(Err(Refusal::NotResting));
        }
        if ask.number.is_some() {
            return Ok(Err(Refusal::NoPlace));
        }
        sqlx::query(
            "INSERT INTO leases (id, org_id, scope_kind, scope_id, resource, mode,
                 holder_instance, holder_key, project, holder_name, release_on, status, number,
                 ttl_secs, expires_at, ends)
             VALUES ($1, $2, 'group', $3, $3, 'capacity', $1, $4, $5, 'place', 'run', 'waiting',
                 nextval('lease_place_numbers'), $6, now() + make_interval(secs => $6), 'expired')
             ON CONFLICT DO NOTHING",
        )
        .bind(&id)
        .bind(ask.org)
        .bind(ask.group)
        .bind(ask.key)
        .bind(ask.project)
        .bind(DEFAULT_TTL_SECS)
        .execute(&mut *conn)
        .await?;
        now = lock_place(conn, &id).await?;
    }
    let Some(now) = now else {
        return Ok(Err(Refusal::NoPlace));
    };
    if let Some(number) = ask.number
        && number != now.number
    {
        return Ok(Err(Refusal::Number(now.number)));
    }
    let elsewhere = now.scope_id != ask.group;
    let rests = now.status == "resting";
    if ask.continuing && (elsewhere || now.status == "waiting") && !runs {
        return Ok(Err(Refusal::NotResting));
    }
    if elsewhere && ask.number.is_none() {
        return Ok(Err(Refusal::Number(now.number)));
    }
    let resume = rests && ask.continuing;
    if runs {
        sqlx::query(
            "UPDATE leases SET status = 'held', number = nextval('lease_place_numbers'),
                 fencing_token = nextval('lease_fencing_tokens'), granted_at = now(), wake = NULL,
                 expires_at = CASE WHEN follows_run IS NULL AND follows_swarm IS NULL
                     THEN now() + make_interval(secs => $2) END,
                 ttl_secs = CASE WHEN follows_run IS NULL AND follows_swarm IS NULL
                     THEN $2 END,
                 ends = CASE WHEN follows_run IS NULL AND follows_swarm IS NULL
                     THEN 'expired' END
             WHERE id = $1",
        )
        .bind(&id)
        .bind(DEFAULT_TTL_SECS)
        .execute(&mut *conn)
        .await?;
    } else if elsewhere || (rests && (ask.number.is_some() || ask.continuing)) {
        sqlx::query(
            "UPDATE leases SET status = 'waiting', number = nextval('lease_place_numbers'),
                 scope_id = $2, resource = $2, created_at = now(), granted_at = NULL,
                 fencing_token = NULL, wake = NULL,
                 ttl_secs = CASE WHEN follows_run IS NULL AND follows_swarm IS NULL
                     THEN COALESCE(ttl_secs, $3) ELSE ttl_secs END,
                 expires_at = CASE WHEN follows_run IS NULL AND follows_swarm IS NULL
                     THEN now() + make_interval(secs => COALESCE(ttl_secs, $3))
                     ELSE expires_at END,
                 ends = CASE WHEN follows_run IS NULL AND follows_swarm IS NULL
                     THEN 'expired' ELSE ends END
             WHERE id = $1",
        )
        .bind(&id)
        .bind(ask.group)
        .bind(DEFAULT_TTL_SECS)
        .execute(&mut *conn)
        .await?;
    }
    sqlx::query(
        "UPDATE leases SET priority = COALESCE($2, priority),
             fairness_key = COALESCE($3, fairness_key), since = LEAST(COALESCE($4, since), now()),
             wake = CASE WHEN status = 'waiting' THEN COALESCE($5, wake) ELSE wake END,
             expires_at = CASE WHEN status <> 'resting' AND ttl_secs IS NOT NULL
                               THEN now() + make_interval(secs => ttl_secs)
                               ELSE expires_at END
         WHERE id = $1",
    )
    .bind(&id)
    .bind(ask.priority)
    .bind(ask.fairness_key)
    .bind(ask.since)
    .bind(crate::jsonb::value_opt(ask.wake.as_ref())?.as_deref())
    .execute(&mut *conn)
    .await?;
    // Asked again without a number, a place keeps what it follows: the run that
    // first asked must not take it back from the swarm that has it now.
    if let Some(follows) = ask
        .follows
        .as_ref()
        .filter(|_| new || ask.number.is_some() || resume)
    {
        let ttl = match follows {
            Follows::Asking(secs) => Some(*secs),
            _ => None,
        };
        sqlx::query(
            "UPDATE leases SET follows_run = $2, follows_swarm = $3, ttl_secs = $4,
                 ends = CASE WHEN $4 IS NOT NULL THEN 'expired' END,
                 expires_at = now() + make_interval(secs => $4)
             WHERE id = $1",
        )
        .bind(&id)
        .bind(run)
        .bind(swarm)
        .bind(ttl)
        .execute(&mut *conn)
        .await?;
    }
    if runs {
        event(conn, &id, "registered", None).await?;
    }
    if resume {
        // Re-entering ACTIVE goes through the same capacity, overflow,
        // priority, fairness, age and pause rules as any other waiter.
        let _ = fill(conn, ask.org, ask.group).await?;
    }
    if ask.priority.is_some() || ask.fairness_key.is_some() || swarm.is_some() {
        rerank(conn, ask.org).await?;
    }
    notify_work(conn, WAKE_TOPIC).await?;
    Ok(place(conn, ask.org, ask.project, ask.key)
        .await?
        .ok_or(Refusal::NoPlace))
}

/// Gives a held place back for a while; the key may go on later without
/// waiting. `number` must be the place's.
pub async fn rest(
    conn: &mut PgConnection,
    org: &str,
    project: &str,
    key: &str,
    number: i64,
) -> Result<std::result::Result<Place, Refusal>> {
    let id = place_id(org, project, key);
    match lock_place(conn, &id).await? {
        None => return Ok(Err(Refusal::NoPlace)),
        Some(now) if now.number != number => return Ok(Err(Refusal::Number(now.number))),
        Some(now) if now.status == "waiting" => return Ok(Err(Refusal::NotHeld)),
        Some(now) if now.status == "held" => {
            sqlx::query(
                "UPDATE leases SET status = 'resting', ttl_secs = NULL, ends = 'forgotten',
                     expires_at = CASE WHEN follows_run IS NULL AND follows_swarm IS NULL
                         THEN now() + interval '7 days' END
                 WHERE id = $1",
            )
            .bind(&id)
            .execute(&mut *conn)
            .await?;
            notify_work(conn, WAKE_TOPIC).await?;
        }
        Some(_) => {}
    }
    Ok(place(conn, org, project, key)
        .await?
        .ok_or(Refusal::NoPlace))
}

/// Cancels an ask or gives a place back for good. `number` must be the
/// place's; a key without a place is already where the caller wants it.
pub async fn remove(
    conn: &mut PgConnection,
    org: &str,
    project: &str,
    key: &str,
    number: i64,
) -> Result<std::result::Result<(), Refusal>> {
    let id = place_id(org, project, key);
    match lock_place(conn, &id).await? {
        Some(now) if now.number != number => return Ok(Err(Refusal::Number(now.number))),
        None => return Ok(Ok(())),
        Some(_) => {}
    }
    sqlx::query("DELETE FROM leases WHERE id = $1")
        .bind(&id)
        .execute(conn)
        .await?;
    Ok(Ok(()))
}

/// Lets the held place of `key` live as long as the new `swarm`, in the
/// transaction that creates the swarm. Whatever it followed before no longer
/// ends it.
pub async fn carry(
    conn: &mut PgConnection,
    org: &str,
    project: &str,
    key: &str,
    swarm: &str,
) -> Result<std::result::Result<(), Refusal>> {
    let id = place_id(org, project, key);
    match lock_place(conn, &id).await? {
        None => return Ok(Err(Refusal::NoPlace)),
        Some(now) if now.status != "held" => return Ok(Err(Refusal::NotHeld)),
        Some(_) => {}
    }
    sqlx::query(
        "UPDATE leases SET follows_run = NULL, follows_swarm = $2, ttl_secs = NULL,
             expires_at = NULL WHERE id = $1",
    )
    .bind(&id)
    .bind(swarm)
    .execute(&mut *conn)
    .await?;
    rerank(conn, org).await?;
    Ok(Ok(()))
}

/// The work topic that tells the loops over [`untold`] of new grants.
pub const GRANTS_TOPIC: &str = "lease-grants";

/// A grant that a run is to be told of.
#[derive(Clone, Debug, PartialEq, sqlx::FromRow)]
pub struct Untold {
    /// Org.
    pub org_id: String,
    /// The app's key.
    pub key: String,
    /// Group.
    pub group: String,
    /// The place's number: one grant each.
    pub number: i64,
    /// `{"run", "name"}`.
    pub wake: serde_json::Value,
}

/// Takes the next grant to tell a run of. It counts as told when the
/// transaction commits.
pub async fn untold(conn: &mut PgConnection) -> Result<Option<Untold>> {
    // The row is locked while it is read, so two replicas never take one.
    Ok(sqlx::query_as(
        "WITH next AS (
             SELECT id, wake FROM leases WHERE wake IS NOT NULL AND status = 'held'
             ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)
         UPDATE leases l SET wake = NULL FROM next WHERE l.id = next.id
         RETURNING l.org_id, l.holder_key AS key, l.scope_id AS \"group\", l.number, next.wake",
    )
    .fetch_optional(conn)
    .await?)
}

/// The rank of a turn: what it sets itself, else what the nearest of its
/// swarm, workflow run and caller sets. A swarm that sets none has that of the
/// place that ends with it, whose key stands in for a fairness key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rank {
    /// 1 (first) to 5.
    pub priority: i16,
    /// Shares the places of one priority evenly between keys; falls back to
    /// `swarm:<id>`, `run:<id>`, `session:<id>`, or `task:<root>` when nobody
    /// set an explicit key.
    pub key: String,
    /// Stable order within the priority, independent of this turn's age.
    pub order_key: Option<String>,
    /// A called agent's work is as old as its caller's, which waits for it.
    pub since: Option<DateTime<Utc>>,
}

impl Rank {
    fn unset(task: &str) -> Self {
        Self {
            priority: DEFAULT_PRIORITY,
            key: format!("task:{task}"),
            order_key: None,
            since: None,
        }
    }
}

#[derive(sqlx::FromRow)]
struct RankStep {
    root: String,
    n: i32,
    id: String,
    awaited: bool,
    priority: Option<i16>,
    fairness_key: Option<String>,
    order_key: Option<String>,
    swarm_id: Option<String>,
    workflow_run_id: Option<String>,
    session_id: Option<String>,
    since: Option<DateTime<Utc>>,
}

fn non_empty(value: Option<&str>) -> Option<&str> {
    value.filter(|s| !s.is_empty())
}

/// Derives a turn's effective rank from its ancestor chain (ordered by `n` ascending):
/// explicit non-empty key first (nearest ancestor), then nearest `swarm:<id>`,
/// nearest `run:<id>`, outermost `session:<id>`, and finally `task:<root>` so
/// unkeyed turns never collapse into one shared `""` fairness bucket.
fn resolve_rank(chain: &[RankStep]) -> Rank {
    let own = &chain[0];
    let key = chain
        .iter()
        .find_map(|s| non_empty(s.fairness_key.as_deref()))
        .map(str::to_owned)
        .or_else(|| {
            chain
                .iter()
                .find_map(|s| non_empty(s.swarm_id.as_deref()))
                .map(|id| format!("swarm:{id}"))
        })
        .or_else(|| {
            chain
                .iter()
                .find_map(|s| non_empty(s.workflow_run_id.as_deref()))
                .map(|id| format!("run:{id}"))
        })
        .or_else(|| {
            chain
                .iter()
                .rev()
                .find_map(|s| non_empty(s.session_id.as_deref()))
                .map(|id| format!("session:{id}"))
        })
        .unwrap_or_else(|| format!("task:{}", chain.last().map_or(&own.root, |s| &s.id)));
    Rank {
        priority: chain
            .iter()
            .find_map(|s| s.priority)
            .unwrap_or(DEFAULT_PRIORITY),
        key,
        order_key: chain.iter().find_map(|s| s.order_key.clone()),
        since: chain
            .iter()
            .find(|s| s.n == 1 && own.awaited)
            .and_then(|caller| caller.since),
    }
}

/// The ranks of `tasks`, by task id.
pub async fn ranks(conn: &mut PgConnection, tasks: &[String]) -> Result<BTreeMap<String, Rank>> {
    let steps: Vec<RankStep> = sqlx::query_as(
        "WITH RECURSIVE up AS (
             SELECT id AS root, 0 AS n, id, parent_task_id, session_id, swarm_id, priority,
                    fairness_key, order_key, session_id IS NULL AND NOT background_call AS awaited
             FROM tasks WHERE id = ANY($1)
             UNION ALL
             SELECT up.root, up.n + 1, p.id, p.parent_task_id, p.session_id, p.swarm_id,
                    p.priority, p.fairness_key, p.order_key, false
             FROM up JOIN tasks p ON p.id = up.parent_task_id WHERE up.n < 32)
         SELECT up.root, up.n, up.id, up.awaited,
                COALESCE(up.priority, s.priority, p.priority, r.priority) AS priority,
                COALESCE(
                    NULLIF(up.fairness_key, ''),
                    NULLIF(s.fairness_key, ''),
                    NULLIF(p.key, ''),
                    NULLIF(r.fairness_key, '')
                ) AS fairness_key,
                COALESCE(up.order_key, s.order_key, r.order_key) AS order_key,
                NULLIF(up.swarm_id, '') AS swarm_id,
                NULLIF(w.workflow_run_id, '') AS workflow_run_id,
                NULLIF(up.session_id, '') AS session_id,
                l.since
         FROM up
         LEFT JOIN swarms s ON s.id = up.swarm_id
         LEFT JOIN swarm_place_ranks p ON p.swarm_id = up.swarm_id
         LEFT JOIN workflow_steps w ON w.task_id = up.id AND w.state = 'running'
         LEFT JOIN workflow_runs r ON r.id = w.workflow_run_id
         LEFT JOIN leases l ON l.holder_task_id = up.id
         ORDER BY up.root, up.n",
    )
    .bind(tasks)
    .fetch_all(conn)
    .await?;
    let mut ranks = BTreeMap::new();
    for chain in steps.chunk_by(|a, b| a.root == b.root) {
        ranks.insert(chain[0].root.clone(), resolve_rank(chain));
    }
    Ok(ranks)
}

/// What a caller may rank.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ranked<'a> {
    /// A swarm: every turn of its members, now and later.
    Swarm(&'a str),
    /// A task: it and the agents it calls.
    Task(&'a str),
    /// A workflow run: its agent steps.
    Run(&'a str),
}

/// Sets the rank of a swarm, task or run (`None` inherits again), and lets it
/// count at once for whoever holds or waits for a place in `org`.
pub async fn set_rank(
    conn: &mut PgConnection,
    org: &str,
    what: Ranked<'_>,
    priority: Option<i16>,
    key: Option<&str>,
    order_key: Option<&str>,
) -> Result<()> {
    let (sql, id) = match what {
        Ranked::Swarm(id) => (
            "UPDATE swarms SET priority = $2, fairness_key = $3, order_key = $4 WHERE id = $1",
            id,
        ),
        Ranked::Task(id) => (
            "UPDATE tasks SET priority = $2, fairness_key = $3, order_key = $4 WHERE id = $1",
            id,
        ),
        Ranked::Run(id) => (
            "UPDATE workflow_runs SET priority = $2, fairness_key = $3, order_key = $4 WHERE id = $1",
            id,
        ),
    };
    let key = key.filter(|k| !k.is_empty());
    sqlx::query(sql)
        .bind(id)
        .bind(priority)
        .bind(key)
        .bind(order_key)
        .execute(&mut *conn)
        .await?;
    rerank(conn, org).await
}

/// Ranks the turns that hold or wait for a place in `org` anew.
async fn rerank(conn: &mut PgConnection, org: &str) -> Result<()> {
    let turns: Vec<String> = sqlx::query_scalar(
        "SELECT holder_task_id FROM leases
         WHERE org_id = $1 AND scope_kind = 'group' AND holder_task_id IS NOT NULL",
    )
    .bind(org)
    .fetch_all(&mut *conn)
    .await?;
    if turns.is_empty() {
        return Ok(());
    }
    let (mut ids, mut priorities, mut keys) = (Vec::new(), Vec::new(), Vec::new());
    let mut order_keys = Vec::with_capacity(turns.len());
    for (task, rank) in ranks(conn, &turns).await? {
        ids.push(task);
        priorities.push(rank.priority);
        keys.push(rank.key);
        order_keys.push(rank.order_key);
    }
    sqlx::query(
        "UPDATE leases l SET priority = r.priority, fairness_key = r.key, order_key = r.order_key
         FROM unnest($1::text[], $2::smallint[], $3::text[], $4::text[]) AS r(task, priority, key, order_key)
         WHERE l.holder_task_id = r.task
           AND (l.priority, l.fairness_key, l.order_key) IS DISTINCT FROM (r.priority, r.key, r.order_key)",
    )
    .bind(ids)
    .bind(priorities)
    .bind(keys)
    .bind(order_keys)
    .execute(&mut *conn)
    .await?;
    notify_work(conn, WAKE_TOPIC).await
}

/// What `from` sets, for a swarm or run that it starts.
pub async fn rank_set_by(
    conn: &mut PgConnection,
    from: Ranked<'_>,
) -> Result<(Option<i16>, Option<String>, Option<String>)> {
    let (sql, id) = match from {
        Ranked::Swarm(id) => (
            "SELECT COALESCE(s.priority, p.priority),
                    COALESCE(NULLIF(s.fairness_key, ''), NULLIF(p.key, '')), s.order_key
             FROM swarms s LEFT JOIN swarm_place_ranks p ON p.swarm_id = s.id WHERE s.id = $1",
            id,
        ),
        Ranked::Run(id) => (
            "SELECT priority, NULLIF(fairness_key, ''), order_key FROM workflow_runs WHERE id = $1",
            id,
        ),
        Ranked::Task(id) => (
            "WITH RECURSIVE up AS (
                 SELECT id, parent_task_id, swarm_id, priority, fairness_key, order_key, 0 AS n
                 FROM tasks WHERE id = $1
                 UNION ALL
                 SELECT p.id, p.parent_task_id, p.swarm_id, p.priority, p.fairness_key, p.order_key, up.n + 1
                 FROM up JOIN tasks p ON p.id = up.parent_task_id WHERE up.n < 32),
             sets AS (
                 SELECT up.n, COALESCE(up.priority, s.priority, p.priority, r.priority) AS priority,
                        COALESCE(
                            NULLIF(up.fairness_key, ''),
                            NULLIF(s.fairness_key, ''),
                            NULLIF(p.key, ''),
                            NULLIF(r.fairness_key, '')
                        ) AS key, COALESCE(up.order_key, s.order_key, r.order_key) AS order_key
                 FROM up LEFT JOIN swarms s ON s.id = up.swarm_id
                 LEFT JOIN swarm_place_ranks p ON p.swarm_id = up.swarm_id
                 LEFT JOIN workflow_steps w ON w.task_id = up.id AND w.state = 'running'
                 LEFT JOIN workflow_runs r ON r.id = w.workflow_run_id)
             SELECT (SELECT priority FROM sets WHERE priority IS NOT NULL ORDER BY n LIMIT 1),
                    (SELECT key FROM sets WHERE key IS NOT NULL ORDER BY n LIMIT 1),
                    (SELECT order_key FROM sets WHERE order_key IS NOT NULL ORDER BY n LIMIT 1)",
            id,
        ),
    };
    Ok(sqlx::query_as(sql)
        .bind(id)
        .fetch_optional(conn)
        .await?
        .unwrap_or_default())
}

/// Gives a new run the rank of the run or turn that starts it.
pub async fn inherit_run_rank(conn: &mut PgConnection, from: Ranked<'_>, to: &str) -> Result<()> {
    let (priority, key, order_key) = rank_set_by(conn, from).await?;
    if priority.is_some() || key.is_some() || order_key.is_some() {
        sqlx::query("UPDATE workflow_runs SET priority = $2, fairness_key = $3, order_key = $4 WHERE id = $1")
            .bind(to)
            .bind(priority)
            .bind(key)
            .bind(order_key)
            .execute(conn)
            .await?;
    }
    Ok(())
}

/// Whether the turn a workflow step runs has yet to begin, and whether it
/// began after a wait, which moved the step's timeout.
pub async fn step_waits(conn: &mut PgConnection, task: &str) -> Result<(bool, bool)> {
    let begun: Option<bool> =
        sqlx::query_scalar("SELECT begun_at IS NOT NULL FROM leases WHERE holder_task_id = $1")
            .bind(task)
            .fetch_optional(conn)
            .await?;
    Ok((begun == Some(false), begun == Some(true)))
}

/// One holder or waiter of a group, for people and apps.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Place {
    /// Group.
    pub group: String,
    /// `waiting`, `held` or `resting`.
    pub state: String,
    /// The key of an app's place,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// with the number of its last ask,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub number: Option<i64>,
    /// and the run or swarm it follows;
    #[serde(skip_serializing_if = "Option::is_none")]
    pub follows: Option<serde_json::Value>,
    /// or the turn.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    /// Project.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Agent of the turn.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// Swarm of the turn.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub swarm: Option<String>,
    /// Session of the turn.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    /// 1 (first) to 5.
    pub priority: i16,
    /// Fairness key; absent for the shared one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fairness_key: Option<String>,
    /// Explicit ordering within this priority, when supplied.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_key: Option<String>,
    /// When the work began.
    pub since: DateTime<Utc>,
    /// When it asked for a place in this group.
    pub asked_at: DateTime<Utc>,
    /// When it got its place.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub granted_at: Option<DateTime<Utc>>,
    /// When it ends unless its app asks again.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    /// 1 for the next waiter to get a place.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub position: Option<usize>,
    /// Why it waits, or why its place does not count.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A group with everyone in it.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupView {
    /// Name.
    pub name: String,
    /// Whether the Org still has it. If not, it limits nothing.
    pub configured: bool,
    /// The Org's settings: `capacity`, `projects`, `agents`, `operations`, `lifetime`.
    #[serde(flatten)]
    pub spec: LeaseGroup,
    /// Places in use.
    pub in_use: usize,
    /// Everyone: who holds a place, then the line in its order, then the
    /// places that rest.
    pub places: Vec<Place>,
}

impl GroupView {
    /// How many are in `state`.
    pub fn count(&self, state: &str) -> usize {
        self.places.iter().filter(|p| p.state == state).count()
    }
}

#[derive(sqlx::FromRow)]
struct Seen {
    operation: Option<String>,
    scope_id: String,
    status: String,
    holder_task_id: Option<String>,
    holder_key: Option<String>,
    number: Option<i64>,
    follows_run: Option<String>,
    follows_swarm: Option<String>,
    project: Option<String>,
    agent: Option<String>,
    swarm_id: Option<String>,
    session_id: Option<String>,
    priority: i16,
    fairness_key: String,
    order_key: Option<String>,
    waited: i64,
    age: i64,
    since: DateTime<Utc>,
    created_at: DateTime<Utc>,
    granted_at: Option<DateTime<Utc>>,
    expires_at: Option<DateTime<Utc>>,
    blocked: Option<String>,
}

impl Seen {
    fn waiter(&self, spec: &LeaseGroup) -> Waiter<'_> {
        Waiter {
            preferred: self
                .operation
                .as_ref()
                .is_some_and(|op| spec.preferred_operations.contains(op)),
            priority: self.priority,
            key: &self.fairness_key,
            order_key: self.order_key.as_deref(),
            waited: self.waited,
            age: self.age,
        }
    }

    fn place(&self, position: Option<usize>, reason: Option<String>) -> Place {
        let follows = match (&self.follows_run, &self.follows_swarm) {
            (Some(run), _) => Some(serde_json::json!({ "run": run })),
            (_, Some(swarm)) => Some(serde_json::json!({ "swarm": swarm })),
            _ => None,
        };
        Place {
            group: self.scope_id.clone(),
            state: self.status.clone(),
            key: self.holder_key.clone(),
            number: self.number,
            follows,
            task: self.holder_task_id.clone(),
            project: self.project.clone(),
            agent: self.agent.clone(),
            swarm: self.swarm_id.clone(),
            session: self.session_id.clone(),
            priority: self.priority,
            fairness_key: Some(self.fairness_key.clone()).filter(|k| !k.is_empty()),
            order_key: self.order_key.clone(),
            since: self.since,
            asked_at: self.created_at,
            granted_at: self.granted_at,
            expires_at: self.expires_at,
            position,
            reason,
        }
    }
}

/// The groups of `org` (or the one named) with their holders and waiters.
pub async fn view(
    conn: &mut PgConnection,
    org: &str,
    only: Option<&str>,
) -> Result<Vec<GroupView>> {
    let mut specs = of_org(conn, org).await?;
    specs.retain(|name, _| only.is_none_or(|o| o == name));
    let rows: Vec<Seen> = sqlx::query_as(concat!(
        "SELECT l.scope_id, l.status, l.holder_task_id, l.holder_key,
                l.number, l.follows_run, l.follows_swarm,
                COALESCE(l.project, t.project) AS project, t.agent, t.operation, t.swarm_id, t.session_id,
                l.priority, l.fairness_key, l.order_key,
                extract(epoch FROM now() - l.created_at)::bigint AS waited,
                extract(epoch FROM now() - l.since)::bigint AS age,
                l.since, l.created_at, l.granted_at, l.expires_at,
                CASE WHEN l.status = 'held' THEN ",
        blocked!(),
        " END AS blocked
         FROM leases l LEFT JOIN tasks t ON t.id = l.holder_task_id
         WHERE l.org_id = $1 AND l.scope_kind = 'group' AND ($2::text IS NULL OR l.scope_id = $2)
         ORDER BY l.since, l.created_at, l.id"
    ))
    .bind(org)
    .bind(only)
    .fetch_all(&mut *conn)
    .await?;
    let names: BTreeSet<String> = specs
        .keys()
        .cloned()
        .chain(rows.iter().map(|r| r.scope_id.clone()))
        .collect();
    let mut views = Vec::new();
    for name in names {
        let last = last_grants(conn, org, &name, None).await?;
        let last: BTreeMap<&str, i64> = last.iter().map(|(k, n)| (k.as_str(), *n)).collect();
        let spec = specs.remove(&name);
        let configured = spec.is_some();
        let spec = spec.unwrap_or(LeaseGroup {
            capacity: 0,
            projects: Vec::new(),
            agents: Vec::new(),
            operations: Vec::new(),
            preferred_operations: Vec::new(),
            lifetime: LeaseLifetime::Explicit,
            overdue_after: None,
        });
        let of = |status: &'static str| {
            rows.iter()
                .filter(|r| r.scope_id == name && r.status == status)
                .collect::<Vec<&Seen>>()
        };
        let (held, waiting) = (of("held"), of("waiting"));
        let counted: Vec<&str> = held
            .iter()
            .filter(|r| r.blocked.is_none())
            .map(|r| r.fairness_key.as_str())
            .collect();
        // With room for everyone the rules give the whole line in order.
        let everyone = daimyo_kernel::lease::Rules {
            capacity: counted.len() + waiting.len(),
            overdue: spec.rules().overdue,
        };
        let line: Vec<Waiter<'_>> = waiting.iter().map(|r| r.waiter(&spec)).collect();
        let capacity = spec.capacity;
        let in_use = counted.len();
        let line = places(&everyone, &counted, &last, &line);
        let mut all: Vec<Place> = held
            .iter()
            .map(|r| {
                let reason = r.blocked.as_deref().map(|on| match on {
                    "agent" => "does not count: waits for an agent it called".to_owned(),
                    _ => "does not count: waits for a person".to_owned(),
                });
                r.place(None, reason)
            })
            .collect();
        all.extend(line.into_iter().enumerate().map(|(ahead, i)| {
            let reason = format!(
                "{in_use} places are in use, the capacity is {capacity}, and {ahead} go first"
            );
            waiting[i].place(Some(ahead + 1), Some(reason))
        }));
        all.extend(of("resting").iter().map(|r| r.place(None, None)));
        views.push(GroupView {
            name,
            configured,
            spec,
            in_use,
            places: all,
        });
    }
    Ok(views)
}

/// The place of an app's key, with its position when it waits.
pub async fn place(
    conn: &mut PgConnection,
    org: &str,
    project: &str,
    key: &str,
) -> Result<Option<Place>> {
    let group: Option<String> = sqlx::query_scalar("SELECT scope_id FROM leases WHERE id = $1")
        .bind(place_id(org, project, key))
        .fetch_optional(&mut *conn)
        .await?;
    let Some(group) = group else { return Ok(None) };
    let found = view(conn, org, Some(&group))
        .await?
        .into_iter()
        .find_map(|g| {
            g.places
                .into_iter()
                .find(|p| p.key.as_deref() == Some(key) && p.project.as_deref() == Some(project))
        });
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(root: &str, n: i32, id: &str) -> RankStep {
        RankStep {
            root: root.to_owned(),
            n,
            id: id.to_owned(),
            awaited: false,
            priority: None,
            fairness_key: None,
            order_key: None,
            swarm_id: None,
            workflow_run_id: None,
            session_id: None,
            since: None,
        }
    }

    #[test]
    fn explicit_key_wins_and_empty_key_is_skipped() {
        let mut child = step("child", 0, "child");
        child.fairness_key = Some(String::new());
        child.swarm_id = Some("sw-1".to_owned());
        child.priority = Some(2);
        let mut parent = step("child", 1, "parent");
        parent.fairness_key = Some("intent-42".to_owned());
        parent.priority = Some(4);
        let rank = resolve_rank(&[child, parent]);
        assert_eq!((rank.priority, rank.key.as_str()), (2, "intent-42"));
    }

    #[test]
    fn fallback_uses_swarm_then_run_then_outermost_session_then_root_task() {
        // Child session under a swarm inherits `swarm:<id>`, not its own session.
        let mut child = step("c", 0, "c");
        child.session_id = Some("sess-child".to_owned());
        let mut parent = step("c", 1, "p");
        parent.swarm_id = Some("sw-9".to_owned());
        assert_eq!(resolve_rank(&[child, parent]).key, "swarm:sw-9");

        // Child session under a workflow run inherits `run:<id>`.
        let mut child = step("c", 0, "c");
        child.session_id = Some("sess-child".to_owned());
        let mut parent = step("c", 1, "p");
        parent.workflow_run_id = Some("run-7".to_owned());
        assert_eq!(resolve_rank(&[child, parent]).key, "run:run-7");

        // Child session under a standalone session shares the outermost session key.
        let mut child = step("c", 0, "c");
        child.session_id = Some("sess-child".to_owned());
        let mut parent = step("c", 1, "p");
        parent.session_id = Some("sess-root".to_owned());
        assert_eq!(resolve_rank(&[child, parent]).key, "session:sess-root");

        // Standalone tasks share the root ancestor task key.
        let mut child = step("c", 0, "c");
        child.awaited = true;
        let mut parent = step("c", 1, "p");
        let since = Utc::now() - chrono::Duration::minutes(5);
        parent.since = Some(since);
        let rank = resolve_rank(&[child, parent]);
        assert_eq!(rank.priority, DEFAULT_PRIORITY);
        assert_eq!(rank.key, "task:p");
        assert_eq!(rank.since, Some(since));

        assert_eq!(resolve_rank(&[step("solo", 0, "solo")]).key, "task:solo");
    }
}
