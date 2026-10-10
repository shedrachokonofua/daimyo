//! Queries over `task_grades` (§6.4).
//!
//! A grade belongs to the caller's task, the one the API returned. The rows of
//! one task are append-only and ordered by iteration.

use chrono::{DateTime, Utc};
use daimyo_types::ids::{OrgName, TaskId};
use daimyo_types::outcome::{Criterion, Grade};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;

/// One stored grade.
#[derive(Clone, Debug, PartialEq)]
pub struct GradeRow {
    /// The attempt it scores, starting at 1.
    pub iteration: i32,
    /// Whether the result met the rubric.
    pub passed: bool,
    /// The per-criterion verdicts.
    pub criteria: Value,
    /// The task the grader ran as.
    pub grader_task: String,
    /// When the grade was recorded.
    pub created_at: DateTime<Utc>,
}

impl GradeRow {
    /// The grade as the API and the archive serve it.
    ///
    /// Criteria that do not parse are dropped rather than failing the read:
    /// a grade row is written by this crate, so a bad one is a bug to see,
    /// not a reason to hide the verdict.
    pub fn grade(&self) -> Grade {
        Grade {
            iteration: u32::try_from(self.iteration).unwrap_or(0),
            passed: self.passed,
            criteria: serde_json::from_value::<Vec<Criterion>>(self.criteria.clone())
                .unwrap_or_default(),
            grader_task: self.grader_task.clone(),
        }
    }
}

/// Records one grade of `task`.
///
/// A repeated iteration is ignored, so a grader verdict delivered twice
/// records one grade.
pub async fn insert(
    conn: &mut PgConnection,
    org: &OrgName,
    task: &TaskId,
    grade: &Grade,
) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO task_grades (org_id, task_id, iteration, passed, criteria, grader_task)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (task_id, iteration) DO NOTHING
        "#,
        org.as_str(),
        task.as_str(),
        i32::try_from(grade.iteration).unwrap_or(i32::MAX),
        grade.passed,
        serde_json::to_value(&grade.criteria).expect("criteria serialize"),
        &grade.grader_task
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Every grade of `task`, oldest attempt first.
pub async fn list(conn: &mut PgConnection, task: &TaskId) -> Result<Vec<GradeRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT iteration, passed, criteria, grader_task, created_at
        FROM task_grades
        WHERE task_id = $1
        ORDER BY iteration
        "#,
        task.as_str()
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| GradeRow {
            iteration: row.iteration,
            passed: row.passed,
            criteria: row.criteria,
            grader_task: row.grader_task,
            created_at: row.created_at,
        })
        .collect())
}
