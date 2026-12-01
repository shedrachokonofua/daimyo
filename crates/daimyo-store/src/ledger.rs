//! Queries over the `ledger` table (Q3).
//!
//! One row per task records what the task spent. A budget's remainder for a month
//! is its `monthlyUsd` minus [`month_total`] over that scope. A row is final
//! once LiteLLM's figure is in; a provisional row is the sweeper's to settle
//! and is replaced by the final figure, never the other way round. A session
//! turn's row is the exception: the session's readings move it ([`adjust`]).

use chrono::{DateTime, Datelike, NaiveDate, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use sqlx::postgres::PgConnection;

use daimyo_types::ids::{OrgName, ProjectName};

use crate::error::Result;

/// The spend of one task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LedgerRow {
    /// Org the task belongs to.
    pub org: OrgName,
    /// Project the task belongs to.
    pub project: ProjectName,
    /// Agent that executed the task.
    pub agent: String,
    /// The task, unique in the ledger.
    pub task_id: String,
    /// First day of the UTC month the spend counts against.
    pub month: NaiveDate,
    /// What the task spent, in USD.
    pub usd: Decimal,
    /// Whether the amount is still waiting on a final figure from LiteLLM.
    pub provisional: bool,
}

/// Records a task's spend. A row replaces an earlier provisional row for the
/// task; a final row is never changed, so a settle that runs again cannot
/// overwrite the figure the gateway gave.
pub async fn record(conn: &mut PgConnection, row: &LedgerRow) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO ledger (org_id, project, agent, task_id, month, usd, provisional)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (task_id) DO UPDATE
        SET org_id = EXCLUDED.org_id,
            project = EXCLUDED.project,
            agent = EXCLUDED.agent,
            month = EXCLUDED.month,
            usd = EXCLUDED.usd,
            provisional = EXCLUDED.provisional,
            recorded_at = now()
        WHERE ledger.provisional
        "#,
        row.org.as_str(),
        row.project.as_str(),
        row.agent,
        row.task_id,
        row.month,
        row.usd,
        row.provisional
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Sums the spend of one UTC month, optionally within one project.
///
/// `month` is the first day of the month; the whole calendar month is summed.
pub async fn month_total(
    conn: &mut PgConnection,
    org: &OrgName,
    project: Option<&ProjectName>,
    month: NaiveDate,
) -> Result<Decimal> {
    let start = month.with_day0(0).expect("the first of a month exists");
    let end = next_month(start);
    let total = sqlx::query_scalar::<_, Decimal>(
        "SELECT COALESCE(SUM(usd), 0) FROM (\
           SELECT usd FROM ledger \
           WHERE org_id = $1 AND month >= $2 AND month < $3 \
             AND ($4::text IS NULL OR project = $4) \
           UNION ALL \
           SELECT usd FROM session_ledger \
           WHERE org_id = $1 AND month >= $2 AND month < $3 \
             AND ($4::text IS NULL OR project = $4)\
         ) AS spend",
    )
    .bind(org.as_str())
    .bind(start)
    .bind(end)
    .bind(project.map(ProjectName::as_str))
    .fetch_one(conn)
    .await?;
    Ok(total)
}

/// A provisional row and when it was recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProvisionalRow {
    /// The row as recorded.
    pub row: LedgerRow,
    /// When the row was last written; the sweeper waits on it.
    pub recorded_at: DateTime<Utc>,
}

/// Lists provisional rows recorded before `older_than`, oldest first.
pub async fn provisional(
    conn: &mut PgConnection,
    older_than: DateTime<Utc>,
) -> Result<Vec<ProvisionalRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT org_id, project, agent, task_id, month, usd, provisional, recorded_at
        FROM ledger
        WHERE provisional AND recorded_at < $1
        ORDER BY recorded_at
        "#,
        older_than
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(ProvisionalRow {
                row: LedgerRow {
                    org: crate::store::parse_id("org", row.org_id)?,
                    project: crate::store::parse_id("project", row.project)?,
                    agent: row.agent,
                    task_id: row.task_id,
                    month: row.month,
                    usd: row.usd,
                    provisional: row.provisional,
                },
                recorded_at: row.recorded_at,
            })
        })
        .collect()
}

/// Whether the task's row is still provisional. A task with no row is not.
pub async fn is_provisional(conn: &mut PgConnection, task_id: &str) -> Result<bool> {
    let provisional = sqlx::query_scalar!(
        r#"
        SELECT provisional FROM ledger WHERE task_id = $1
        "#,
        task_id
    )
    .fetch_optional(conn)
    .await?;
    Ok(provisional.unwrap_or(false))
}

/// The ledger row of one task, if it has one.
pub async fn entry(conn: &mut PgConnection, task_id: &str) -> Result<Option<LedgerRow>> {
    let row = sqlx::query_as::<_, (String, String, String, NaiveDate, Decimal, bool)>(
        "SELECT org_id, project, agent, month, usd, provisional FROM ledger WHERE task_id = $1",
    )
    .bind(task_id)
    .fetch_optional(conn)
    .await?;
    let Some((org, project, agent, month, usd, provisional)) = row else {
        return Ok(None);
    };
    Ok(Some(LedgerRow {
        org: crate::store::parse_id("org", org)?,
        project: crate::store::parse_id("project", project)?,
        agent,
        task_id: task_id.to_owned(),
        month,
        usd,
        provisional,
    }))
}

/// The recorded spend of one task in USD, if it has a ledger row.
pub async fn cost_usd(conn: &mut PgConnection, task_id: &str) -> Result<Option<f64>> {
    let usd = sqlx::query_scalar::<_, Decimal>("SELECT usd FROM ledger WHERE task_id = $1")
        .bind(task_id)
        .fetch_optional(conn)
        .await?;
    Ok(usd.and_then(|amount| amount.to_f64()))
}

/// Recorded spend in USD for a batch of task ids, keyed by `task_id`.
///
/// Uses a single `ANY($1)` query so list endpoints avoid N+1 lookups. Tasks
/// without a ledger row are omitted from the returned map.
pub async fn costs_usd(
    conn: &mut PgConnection,
    task_ids: &[String],
) -> Result<std::collections::HashMap<String, f64>> {
    if task_ids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let rows = sqlx::query_as::<_, (String, Decimal)>(
        "SELECT task_id, usd FROM ledger WHERE task_id = ANY($1)",
    )
    .bind(task_ids)
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(task_id, usd)| Some((task_id, usd.to_f64()?)))
        .collect())
}

/// Adds `delta` to a task's spend and settles the row when `settle` (§8.4).
///
/// Only a session turn's figure moves this way. Each reading of the session's
/// keys adds the spend since the previous reading, and a turn's late flush can
/// land after its row settled, so unlike [`record`] this does not stop at a
/// final row. The caller moves the session's reading in the same transaction,
/// so the spend is counted once. Returns whether the row exists.
pub async fn adjust(
    conn: &mut PgConnection,
    task_id: &str,
    delta: Decimal,
    settle: bool,
) -> Result<bool> {
    let done = sqlx::query(
        "UPDATE ledger SET usd = usd + $2, provisional = provisional AND NOT $3 WHERE task_id = $1",
    )
    .bind(task_id)
    .bind(delta)
    .bind(settle)
    .execute(conn)
    .await?;
    Ok(done.rows_affected() > 0)
}

/// The first day of the month after `month`.
fn next_month(month: NaiveDate) -> NaiveDate {
    let (year, mon) = match month.month() {
        12 => (month.year() + 1, 1),
        mon => (month.year(), mon + 1),
    };
    NaiveDate::from_ymd_opt(year, mon, 1).expect("the first of a month exists")
}

/// The spend of the tasks `principal` started through calls (§6.4).
///
/// A call records its caller's `task:` sub as `principal`, so the sum
/// covers the grader and every follow-up of one caller's outcome loop.
pub async fn sum_calls(conn: &mut PgConnection, principal: &str) -> Result<f64> {
    let total: Decimal = sqlx::query_scalar!(
        r#"
        SELECT COALESCE(SUM(l.usd), 0)::numeric AS "total!:Decimal"
        FROM ledger l
        JOIN tasks t ON t.id = l.task_id
        WHERE t.principal = $1
          AND t.session_id IS NULL
          AND t.trigger->>'kind' IN ('api', 'a2a', 'mcp')
        "#,
        principal
    )
    .fetch_one(conn)
    .await?;
    Ok(total.to_f64().unwrap_or(0.0))
}

/// Whether a task's spend has been ledgered (§8.4).
///
/// A terminal task's settle writes its row, so this tells a caller waiting on
/// a child whether the child's spend is already countable.
pub async fn recorded(conn: &mut PgConnection, task_id: &str) -> Result<bool> {
    let found = sqlx::query_scalar!(
        r#"
        SELECT task_id FROM ledger WHERE task_id = $1
        "#,
        task_id
    )
    .fetch_optional(conn)
    .await?;
    Ok(found.is_some())
}

/// Records an already-claimed shared-key delta once in the session's UTC month.
pub async fn add_session_spend(
    conn: &mut PgConnection,
    session: &crate::sessions::SessionRow,
    month: NaiveDate,
    delta: Decimal,
    settled: bool,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO session_ledger (org_id, project, agent, session_id, month, usd, provisional) \
         VALUES ($1, $2, $3, $4, $5, $6, NOT $7) \
         ON CONFLICT (session_id, month) DO UPDATE \
         SET usd = session_ledger.usd + EXCLUDED.usd, \
             provisional = EXCLUDED.provisional, recorded_at = now()",
    )
    .bind(&session.org_id)
    .bind(&session.project)
    .bind(&session.agent)
    .bind(&session.id)
    .bind(month)
    .bind(delta.max(Decimal::ZERO))
    .bind(settled)
    .execute(&mut *conn)
    .await?;
    if settled {
        sqlx::query("UPDATE session_ledger SET provisional = false WHERE session_id = $1")
            .bind(&session.id)
            .execute(conn)
            .await?;
    }
    Ok(())
}

/// The session's total across months; no turn estimate is included.
pub async fn session_total(
    conn: &mut PgConnection,
    session: &daimyo_types::ids::SessionId,
) -> Result<Decimal> {
    sqlx::query_scalar::<_, Decimal>(
        "SELECT COALESCE(SUM(usd), 0) FROM session_ledger WHERE session_id = $1",
    )
    .bind(session.as_str())
    .fetch_one(conn)
    .await
    .map_err(Into::into)
}
