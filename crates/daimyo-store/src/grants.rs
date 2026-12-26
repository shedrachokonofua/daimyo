//! Queries over the `grants_issued` table (§9.3).

use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;

use daimyo_types::ids::TaskId;
use daimyo_types::workload::{Workload, WorkloadKind};

use crate::error::{Result, StoreError};
use crate::store::{parse_enum, parse_id};

/// A credential minted for a workload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantRow {
    /// Grant id, unique per issued credential.
    pub id: String,
    /// The task or session the grant belongs to.
    pub workload: Workload,
    /// Grant name from the agent spec.
    pub name: String,
    /// Grant kind, e.g. `model` or `daimyo_api`.
    pub kind: String,
    /// External reference, e.g. the LiteLLM key id.
    pub external_ref: Option<String>,
    /// When the credential stops working.
    pub expires_at: DateTime<Utc>,
    /// When the credential was revoked, if it was.
    pub revoked_at: Option<DateTime<Utc>>,
}

/// One `grants_issued` row as the queries read it.
#[derive(Debug, sqlx::FromRow)]
struct GrantRowSql {
    id: String,
    workload_id: String,
    workload_kind: String,
    name: String,
    kind: String,
    external_ref: Option<String>,
    expires_at: DateTime<Utc>,
    revoked_at: Option<DateTime<Utc>>,
}

impl GrantRowSql {
    fn into_row(self) -> Result<GrantRow> {
        let kind: WorkloadKind = parse_enum("grant workload kind", &self.workload_kind)?;
        let workload = Workload::from_kind(kind, &self.workload_id).map_err(|err| {
            StoreError::invalid_id("grant workload", self.workload_id.clone(), err)
        })?;
        Ok(GrantRow {
            id: self.id,
            workload,
            name: self.name,
            kind: self.kind,
            external_ref: self.external_ref,
            expires_at: self.expires_at,
            revoked_at: self.revoked_at,
        })
    }
}

/// Records an issued grant.
pub async fn insert(conn: &mut PgConnection, org_id: &str, grant: &GrantRow) -> Result<()> {
    let name = crate::jsonb::text(&grant.name);
    let external_ref = crate::jsonb::text_opt(grant.external_ref.as_deref());
    sqlx::query!(
        r#"
        INSERT INTO grants_issued
            (id, org_id, workload_id, workload_kind, name, kind, external_ref, expires_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (id) DO NOTHING
        "#,
        grant.id,
        org_id,
        grant.workload.as_str(),
        grant.workload.kind().as_str(),
        name.as_ref(),
        grant.kind,
        external_ref.as_deref(),
        grant.expires_at
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Marks a grant revoked; revoking twice is a no-op.
pub async fn mark_revoked(conn: &mut PgConnection, id: &str) -> Result<()> {
    sqlx::query!(
        r#"
        UPDATE grants_issued
        SET revoked_at = now()
        WHERE id = $1 AND revoked_at IS NULL
        "#,
        id
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Lists the grants of a workload that have not been revoked yet.
pub async fn list_unrevoked_for(
    conn: &mut PgConnection,
    workload: &Workload,
) -> Result<Vec<GrantRow>> {
    let rows = sqlx::query_as!(
        GrantRowSql,
        r#"
        SELECT id, workload_id, workload_kind, name, kind, external_ref, expires_at, revoked_at
        FROM grants_issued
        WHERE workload_id = $1 AND workload_kind = $2 AND revoked_at IS NULL
        ORDER BY id
        "#,
        workload.as_str(),
        workload.kind().as_str()
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(GrantRowSql::into_row).collect()
}

/// Lists every grant of a workload, revoked or not, oldest first.
///
/// The provisional-ledger reconciliation reads the model key ids from here:
/// by the time it runs the keys are revoked and deleted, but their ids still
/// name the spend the gateway recorded (§8.4).
pub async fn list_for(conn: &mut PgConnection, workload: &Workload) -> Result<Vec<GrantRow>> {
    let rows = sqlx::query_as!(
        GrantRowSql,
        r#"
        SELECT id, workload_id, workload_kind, name, kind, external_ref, expires_at, revoked_at
        FROM grants_issued
        WHERE workload_id = $1 AND workload_kind = $2
        ORDER BY id
        "#,
        workload.as_str(),
        workload.kind().as_str()
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(GrantRowSql::into_row).collect()
}

/// A grant the sweep must still revoke (§9.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SweepCandidate {
    /// The grant row.
    pub grant: GrantRow,
    /// Org the grant belongs to.
    pub org_id: String,
}

/// Lists unrevoked grants the sweep must revoke (§9.3, §11a.2): past their
/// expiry, or owned by a terminal task, a closed session, or an id in
/// neither `tasks` nor `sessions`.
///
/// A grant whose owner row is gone counts as terminal: nothing will finish
/// it. A live session's grants stay until the session closes or they expire.
/// A superseded set is revoked by the session supervisor's handoff, not here.
/// A task whose ledger row is provisional keeps its model keys until the row
/// settles: the sweeper would delete the keys the settle still has to read
/// (§8.4). Only a task's grants have a ledger row.
pub async fn list_sweep_candidates(conn: &mut PgConnection) -> Result<Vec<SweepCandidate>> {
    let rows = sqlx::query!(
        r#"
        SELECT g.id, g.org_id, g.workload_id, g.workload_kind, g.name, g.kind, g.external_ref,
               g.expires_at, g.revoked_at
        FROM grants_issued g
        LEFT JOIN tasks r ON g.workload_kind = 'task' AND r.id = g.workload_id
        LEFT JOIN sessions s ON g.workload_kind = 'session' AND s.id = g.workload_id
        WHERE g.revoked_at IS NULL
          AND (g.expires_at <= now()
               OR (g.workload_kind = 'task' AND r.state = ANY($1::text[]))
               OR (g.workload_kind = 'session' AND s.state = 'closed')
               OR (r.id IS NULL AND s.id IS NULL))
          AND NOT EXISTS (
              SELECT 1 FROM ledger l
              WHERE g.workload_kind = 'task'
                AND l.task_id = g.workload_id AND l.provisional
          )
        ORDER BY g.id
        "#,
        &terminal_states()
    )
    .fetch_all(conn)
    .await?;
    let mut candidates = Vec::with_capacity(rows.len());
    for row in rows {
        let id = row.id;
        let grant = GrantRowSql {
            id,
            workload_id: row.workload_id,
            workload_kind: row.workload_kind,
            name: row.name,
            kind: row.kind,
            external_ref: row.external_ref,
            expires_at: row.expires_at,
            revoked_at: row.revoked_at,
        }
        .into_row();
        match grant {
            Ok(grant) => candidates.push(SweepCandidate {
                org_id: row.org_id,
                grant,
            }),
            Err(err) => {
                tracing::warn!(org_id = %row.org_id, error = %err, "skipping invalid grant sweep row")
            }
        }
    }
    Ok(candidates)
}

/// Lists the distinct tasks whose finish is still owed (§8.4, §9.3).
///
/// A terminal task with a recorded backend handle has not been finished yet;
/// the sweeper finishes it and the engine clears the handle once it has.
pub async fn list_unfinished_terminal_tasks(conn: &mut PgConnection) -> Result<Vec<TaskId>> {
    let rows = sqlx::query!(
        r#"
        SELECT id
        FROM tasks
        WHERE state = ANY($1::text[]) AND backend_handle IS NOT NULL
        ORDER BY id
        "#,
        &terminal_states()
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| parse_id("task", row.id))
        .collect()
}

/// The terminal task states, as the text the `tasks.state` column stores.
fn terminal_states() -> Vec<String> {
    daimyo_types::task::TaskState::ALL
        .iter()
        .filter(|state| state.is_terminal())
        .map(|state| state.to_string())
        .collect()
}
