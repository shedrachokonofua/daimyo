//! Queries over the `workflows` table: the mirrored `Workflow` CRs (§6.1, §11).
//!
//! Like [`crate::agents`], the controller mirrors the CR's spec and
//! generation; the workflow engine reads the pinned generation from the
//! workflow run instead.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;
use crate::mirror::Origin;

/// A mirrored `Workflow` row.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowRow {
    /// The project the workflow belongs to.
    pub project: String,
    /// The workflow's name.
    pub name: String,
    /// The `Workflow` spec as applied.
    pub spec: Value,
    /// Generation of the spec this row reflects.
    pub generation: i64,
    /// Why the current generation cannot start; `None` means ready.
    pub not_ready_reason: Option<String>,
    /// When the row was last written.
    pub updated_at: DateTime<Utc>,
}

/// Inserts or updates the mirrored workflow row.
///
/// A stored row with a newer generation is left alone, so a stale writer
/// cannot revert a newer spec. Returns whether the row was written.
pub async fn upsert(
    conn: &mut PgConnection,
    org_id: &str,
    project: &str,
    name: &str,
    spec: &Value,
    generation: i64,
) -> Result<bool> {
    upsert_with_readiness(conn, org_id, project, name, spec, generation, None).await
}

/// Mirrors a generation and its readiness atomically, ignoring stale writers.
#[allow(clippy::too_many_arguments)]
pub async fn upsert_with_readiness(
    conn: &mut PgConnection,
    org_id: &str,
    project: &str,
    name: &str,
    spec: &Value,
    generation: i64,
    not_ready_reason: Option<&str>,
) -> Result<bool> {
    let spec = jsonb::value(spec)?;
    let not_ready_reason = jsonb::text_opt(not_ready_reason);
    let done = sqlx::query!(
        r#"
        INSERT INTO workflows (org_id, project, name, spec, generation, not_ready_reason, updated_at, origin)
        VALUES ($1, $2, $3, $4, $5, $6, now(), $7)
        ON CONFLICT (org_id, name) DO UPDATE
            SET project = EXCLUDED.project,
                spec = EXCLUDED.spec,
                generation = EXCLUDED.generation,
                not_ready_reason = EXCLUDED.not_ready_reason,
                updated_at = now(),
                origin = EXCLUDED.origin
            WHERE workflows.generation <= EXCLUDED.generation
        "#,
        org_id,
        project,
        name,
        spec.as_ref(),
        generation,
        not_ready_reason.as_deref(),
        Origin::Crd.as_str()
    )
    .execute(conn)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Inserts a workflow row under a name no row has yet (§11.5 `:run`, `:save`).
///
/// Unlike [`upsert`], an existing row is left alone. Returns whether the row was
/// written; `false` means the name is taken.
pub async fn insert_new(
    conn: &mut PgConnection,
    org_id: &str,
    project: &str,
    name: &str,
    spec: &Value,
    generation: i64,
) -> Result<bool> {
    let spec = jsonb::value(spec)?;
    let done = sqlx::query!(
        r#"
        INSERT INTO workflows (org_id, project, name, spec, generation, updated_at, origin)
        VALUES ($1, $2, $3, $4, $5, now(), $6)
        ON CONFLICT (org_id, name) DO NOTHING
        "#,
        org_id,
        project,
        name,
        spec.as_ref(),
        generation,
        Origin::Api.as_str()
    )
    .execute(conn)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Reads one workflow row.
pub async fn get(conn: &mut PgConnection, org_id: &str, name: &str) -> Result<Option<WorkflowRow>> {
    let row = sqlx::query!(
        r#"
        SELECT project, name, spec, generation, not_ready_reason, updated_at
        FROM workflows
        WHERE org_id = $1 AND name = $2
        "#,
        org_id,
        name
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|row| WorkflowRow {
        project: row.project,
        name: row.name,
        spec: row.spec,
        generation: row.generation,
        not_ready_reason: row.not_ready_reason,
        updated_at: row.updated_at,
    }))
}

/// Reads one workflow row together with its content-addressed `spec_hash` in a
/// single query so admission pins the exact spec it validated.
pub async fn get_with_spec_hash(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
) -> Result<Option<(WorkflowRow, Option<String>)>> {
    let row = sqlx::query_as::<
        _,
        (
            String,
            String,
            Value,
            i64,
            Option<String>,
            DateTime<Utc>,
            Option<String>,
        ),
    >(
        "SELECT project, name, spec, generation, not_ready_reason, updated_at, spec_hash \
         FROM workflows \
         WHERE org_id = $1 AND name = $2",
    )
    .bind(org_id)
    .bind(name)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(
        |(project, name, spec, generation, not_ready_reason, updated_at, spec_hash)| {
            (
                WorkflowRow {
                    project,
                    name,
                    spec,
                    generation,
                    not_ready_reason,
                    updated_at,
                },
                spec_hash,
            )
        },
    ))
}

/// Reads an immutable workflow spec snapshot by its content hash.
pub async fn get_snapshot(
    conn: &mut PgConnection,
    org_id: &str,
    spec_hash: &str,
) -> Result<Option<Value>> {
    let spec = sqlx::query_scalar::<_, Value>(
        "SELECT spec FROM workflow_snapshots WHERE org_id = $1 AND spec_hash = $2",
    )
    .bind(org_id)
    .bind(spec_hash)
    .fetch_optional(conn)
    .await?;
    Ok(spec)
}

/// Lists every workflow of an org's project, ordered by name.
pub async fn list_by_project(
    conn: &mut PgConnection,
    org_id: &str,
    project: &str,
) -> Result<Vec<WorkflowRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT project, name, spec, generation, not_ready_reason, updated_at
        FROM workflows
        WHERE org_id = $1 AND project = $2
        ORDER BY name
        "#,
        org_id,
        project
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| WorkflowRow {
            project: row.project,
            name: row.name,
            spec: row.spec,
            generation: row.generation,
            not_ready_reason: row.not_ready_reason,
            updated_at: row.updated_at,
        })
        .collect())
}

/// Lists every workflow of an org, ordered by name.
///
/// The trigger consumer scans these to evaluate workflow triggers.
pub async fn list_by_org(conn: &mut PgConnection, org_id: &str) -> Result<Vec<WorkflowRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT project, name, spec, generation, not_ready_reason, updated_at
        FROM workflows
        WHERE org_id = $1
        ORDER BY name
        "#,
        org_id
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| WorkflowRow {
            project: row.project,
            name: row.name,
            spec: row.spec,
            generation: row.generation,
            not_ready_reason: row.not_ready_reason,
            updated_at: row.updated_at,
        })
        .collect())
}
