//! Queries over the `ledger` table (Q3).
//!
//! One row per task records what the task spent. A budget's remainder for a month
//! is its `monthlyUsd` minus [`month_total`] over that scope.

use chrono::{DateTime, Datelike, NaiveDate, Utc};
use rust_decimal::Decimal;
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

/// Records a task's spend, replacing the row when the task was recorded before.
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
    let total = sqlx::query_scalar!(
        r#"
        SELECT COALESCE(SUM(usd), 0)
        FROM ledger
        WHERE org_id = $1
          AND month >= $2
          AND month < $3
          AND ($4::text IS NULL OR project = $4)
        "#,
        org.as_str(),
        start,
        end,
        project.map(ProjectName::as_str)
    )
    .fetch_one(conn)
    .await?;
    Ok(total.unwrap_or_default())
}

/// Lists provisional rows recorded before `older_than`, oldest first.
pub async fn provisional(
    conn: &mut PgConnection,
    older_than: DateTime<Utc>,
) -> Result<Vec<LedgerRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT org_id, project, agent, task_id, month, usd, provisional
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
            Ok(LedgerRow {
                org: crate::store::parse_id("org", row.org_id)?,
                project: crate::store::parse_id("project", row.project)?,
                agent: row.agent,
                task_id: row.task_id,
                month: row.month,
                usd: row.usd,
                provisional: row.provisional,
            })
        })
        .collect()
}

/// The first day of the month after `month`.
fn next_month(month: NaiveDate) -> NaiveDate {
    let (year, mon) = match month.month() {
        12 => (month.year() + 1, 1),
        mon => (month.year(), mon + 1),
    };
    NaiveDate::from_ymd_opt(year, mon, 1).expect("the first of a month exists")
}
