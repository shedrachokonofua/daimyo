//! Queries over the `agents` table (§6.3).

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;
use sqlx::postgres::PgConnection;

use crate::error::Result;
use crate::jsonb;
use crate::mirror::Origin;

/// A mirrored `Agent` row.
#[derive(Clone, Debug, PartialEq, sqlx::FromRow)]
pub struct AgentRow {
    /// The project the agent belongs to.
    pub project: String,
    /// The agent's name.
    pub name: String,
    /// The `Agent` spec as applied.
    pub spec: Value,
    /// Kubernetes metadata labels, independent of the revisioned spec.
    #[sqlx(json)]
    pub labels: std::collections::BTreeMap<String, String>,
    /// Generation of the spec this row reflects.
    pub generation: i64,
    /// Next revision number to hand out (already incremented past the last).
    pub next_revision: i32,
    /// The revision compiled from `spec`, the target of `revision: latest`
    /// (§6.2). `None` until the spec's first reconcile.
    pub current_revision: Option<String>,
}

/// Inserts or updates the mirrored agent row.
///
/// A stored row with a newer generation is left alone, so a stale writer (a
/// reconcile that read the spec before a newer one landed) cannot revert it.
/// Returns whether the row was written; `false` means the stored row is newer.
///
/// A new row numbers its revisions after the newest stored one, so an agent
/// deleted and created again (its revisions are kept) never reuses an id.
///
/// `origin` records who owns the row. The controller's resync removes only
/// `Origin::Crd` rows, so the built-in runner's row survives a relist.
pub async fn upsert(
    conn: &mut PgConnection,
    org_id: &str,
    project: &str,
    name: &str,
    spec: &Value,
    generation: i64,
    origin: Origin,
) -> Result<bool> {
    let spec = jsonb::value(spec)?;
    let done = sqlx::query!(
        r#"
        INSERT INTO agents (org_id, project, name, spec, generation, next_revision, origin)
        VALUES (
            $1, $2, $3, $4, $5,
            COALESCE(
                (SELECT max(substring(id FROM 3)::int) FROM revisions
                 WHERE org_id = $1 AND agent = $3),
                0
            ) + 1,
            $6
        )
        ON CONFLICT (org_id, name) DO UPDATE
            SET project = EXCLUDED.project,
                spec = EXCLUDED.spec,
                generation = EXCLUDED.generation,
                origin = EXCLUDED.origin
            WHERE agents.generation <= EXCLUDED.generation
        "#,
        org_id,
        project,
        name,
        spec.as_ref(),
        generation,
        origin.as_str()
    )
    .execute(conn)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Reads one agent row.
pub async fn get(conn: &mut PgConnection, org_id: &str, name: &str) -> Result<Option<AgentRow>> {
    let row = sqlx::query_as::<_, AgentRow>(
        "SELECT project, name, spec, labels, generation, next_revision, current_revision
         FROM agents WHERE org_id = $1 AND name = $2",
    )
    .bind(org_id)
    .bind(name)
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// Revision metadata projected for agent list responses (omits the heavy
/// `compiled` and `conditions` JSONB blobs).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct AgentRevisionSummaryRow {
    /// Revision id, `r-<n>`.
    pub id: String,
    /// SHA-256 of the compiled content.
    pub content_hash: String,
    /// Whether the revision is ready and not retired.
    pub ready: bool,
    /// When the revision was compiled.
    pub created_at: DateTime<Utc>,
    /// When the revision was retired, if ever.
    pub retired_at: Option<DateTime<Utc>>,
}

/// Endpoint metadata projected for agent list responses.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct AgentEndpointSummaryRow {
    /// Endpoint name, e.g. `stable`.
    pub name: String,
    /// Revision routed to by this endpoint.
    pub revision: String,
    /// Optional canary revision.
    pub canary_revision: Option<String>,
    /// Optional canary traffic weight (0-100).
    pub canary_weight: Option<i32>,
}

/// One agent row together with its revisions, endpoints, and stable revision's
/// `operations` JSON array, fetched in a single SQL query.
#[derive(Clone, Debug, PartialEq, sqlx::FromRow)]
pub struct AgentListRow {
    /// The project the agent belongs to.
    pub project: String,
    /// The agent's name.
    pub name: String,
    /// The `Agent` spec as applied.
    pub spec: Value,
    /// Kubernetes metadata labels, independent of the revisioned spec.
    #[sqlx(json)]
    pub labels: std::collections::BTreeMap<String, String>,
    /// Revision summaries ordered newest revision number first.
    #[sqlx(json)]
    pub revisions: Vec<AgentRevisionSummaryRow>,
    /// Endpoints ordered by name.
    #[sqlx(json)]
    pub endpoints: Vec<AgentEndpointSummaryRow>,
    /// `compiled -> 'operations'` of the ready, unretired `stable` revision,
    /// or `None` when no such revision exists.
    pub stable_operations: Option<Value>,
}

/// Lists agents of `org_id` (or a single named agent when `agent` is `Some`)
/// together with revision metadata, endpoints, and `stable` operations in one
/// query, avoiding per-agent N+1 round trips and historical `compiled` blobs.
pub async fn list_with_details(
    conn: &mut PgConnection,
    org_id: &str,
    agent: Option<&str>,
) -> Result<Vec<AgentListRow>> {
    let rows = sqlx::query_as::<_, AgentListRow>(
        r#"
        SELECT
            a.project,
            a.name,
            a.spec,
            a.labels,
            COALESCE(rev.items, '[]'::jsonb) AS revisions,
            COALESCE(ep.items, '[]'::jsonb) AS endpoints,
            stable_op.operations AS stable_operations
        FROM agents a
        LEFT JOIN LATERAL (
            SELECT jsonb_agg(
                jsonb_build_object(
                    'id', r.id,
                    'content_hash', r.content_hash,
                    'ready', (r.ready AND r.retired_at IS NULL),
                    'created_at', r.created_at,
                    'retired_at', r.retired_at
                )
                ORDER BY revision_number(r.id) DESC, r.id DESC
            ) AS items
            FROM revisions r
            WHERE r.org_id = a.org_id AND r.agent = a.name
        ) rev ON true
        LEFT JOIN LATERAL (
            SELECT jsonb_agg(
                jsonb_build_object(
                    'name', e.name,
                    'revision', e.revision,
                    'canary_revision', e.canary_revision,
                    'canary_weight', e.canary_weight
                )
                ORDER BY e.name
            ) AS items
            FROM agent_endpoints e
            WHERE e.org_id = a.org_id AND e.agent = a.name
        ) ep ON true
        LEFT JOIN LATERAL (
            SELECT COALESCE(r.compiled -> 'operations', 'null'::jsonb) AS operations
            FROM agent_endpoints e
            JOIN revisions r
              ON r.org_id = e.org_id
             AND r.agent = e.agent
             AND r.id = e.revision
            WHERE e.org_id = a.org_id
              AND e.agent = a.name
              AND e.name = 'stable'
              AND r.ready
              AND r.retired_at IS NULL
            LIMIT 1
        ) stable_op ON true
        WHERE a.org_id = $1
          AND ($2::text IS NULL OR a.name = $2)
        ORDER BY a.name
        "#,
    )
    .bind(org_id)
    .bind(agent)
    .fetch_all(conn)
    .await?;
    Ok(rows)
}

/// Lists every agent of the org, ordered by name.
pub async fn list(conn: &mut PgConnection, org_id: &str) -> Result<Vec<AgentRow>> {
    let rows = sqlx::query_as::<_, AgentRow>(
        "SELECT project, name, spec, labels, generation, next_revision, current_revision
         FROM agents WHERE org_id = $1 ORDER BY name",
    )
    .bind(org_id)
    .fetch_all(conn)
    .await?;
    Ok(rows)
}

/// Mirrors metadata even when the spec generation has not changed. Kubernetes
/// label-only edits do not increment generation; the controller serializes
/// reconciles for each object. A stale spec reconcile must not change labels.
pub async fn set_labels(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
    labels: &Value,
    generation: i64,
) -> Result<()> {
    sqlx::query(
        "UPDATE agents SET labels = $3 WHERE org_id = $1 AND name = $2 AND generation = $4",
    )
    .bind(org_id)
    .bind(name)
    .bind(jsonb::value(labels)?.as_ref())
    .bind(generation)
    .execute(conn)
    .await?;
    Ok(())
}

/// Records `revision` as the one compiled from the agent's stored spec.
///
/// A spec whose content matches an earlier revision (a revert) points back at
/// that revision, so `revision: latest` follows the spec, not the highest
/// revision number.
pub async fn set_current_revision(
    conn: &mut PgConnection,
    org_id: &str,
    name: &str,
    revision: &str,
) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE agents
        SET current_revision = $3
        WHERE org_id = $1 AND name = $2
        "#,
        org_id,
        name,
        revision
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Allocates the next revision number for an agent, atomically incrementing the
/// counter so two compilers can never share a number.
pub async fn alloc_revision_number(
    conn: &mut PgConnection,
    org_id: &str,
    agent: &str,
) -> Result<i32> {
    let allocated = sqlx::query!(
        r#"
        UPDATE agents
        SET next_revision = next_revision + 1
        WHERE org_id = $1 AND name = $2
        RETURNING next_revision - 1 AS "number!"
        "#,
        org_id,
        agent
    )
    .fetch_optional(conn)
    .await?;
    match allocated {
        Some(row) => Ok(row.number),
        None => Err(crate::error::StoreError::NotFound {
            entity: "agent",
            id: format!("{org_id}/{agent}"),
        }),
    }
}
