//! Queries over the `grants_issued` table (§9.3).

use chrono::{DateTime, Utc};
use sqlx::postgres::PgConnection;

use daimyo_types::ids::RunId;

use crate::error::Result;
use crate::store::parse_id;

/// A credential minted for a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantRow {
    /// Grant id, unique per issued credential.
    pub id: String,
    /// Run the grant belongs to.
    pub run_id: String,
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

/// Records an issued grant.
pub async fn insert(conn: &mut PgConnection, org_id: &str, grant: &GrantRow) -> Result<()> {
    sqlx::query!(
        r#"
        INSERT INTO grants_issued (id, org_id, run_id, name, kind, external_ref, expires_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (id) DO NOTHING
        "#,
        grant.id,
        org_id,
        grant.run_id,
        grant.name,
        grant.kind,
        grant.external_ref,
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

/// Lists the grants of a run that have not been revoked yet.
pub async fn list_unrevoked_for_run(conn: &mut PgConnection, run: &RunId) -> Result<Vec<GrantRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, run_id, name, kind, external_ref, expires_at, revoked_at
        FROM grants_issued
        WHERE run_id = $1 AND revoked_at IS NULL
        ORDER BY id
        "#,
        run.as_str()
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| GrantRow {
            id: row.id,
            run_id: row.run_id,
            name: row.name,
            kind: row.kind,
            external_ref: row.external_ref,
            expires_at: row.expires_at,
            revoked_at: row.revoked_at,
        })
        .collect())
}

/// Lists every grant of a run, revoked or not, oldest first.
///
/// The provisional-ledger reconciliation reads the model key ids from here:
/// by the time it runs the keys are revoked and deleted, but their ids still
/// name the spend the gateway recorded (§8.4).
pub async fn list_for_run(conn: &mut PgConnection, run: &RunId) -> Result<Vec<GrantRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT id, run_id, name, kind, external_ref, expires_at, revoked_at
        FROM grants_issued
        WHERE run_id = $1
        ORDER BY id
        "#,
        run.as_str()
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| GrantRow {
            id: row.id,
            run_id: row.run_id,
            name: row.name,
            kind: row.kind,
            external_ref: row.external_ref,
            expires_at: row.expires_at,
            revoked_at: row.revoked_at,
        })
        .collect())
}

/// A grant the sweep must still revoke (§9.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SweepCandidate {
    /// The grant row.
    pub grant: GrantRow,
    /// Org the grant belongs to.
    pub org_id: String,
}

/// Lists unrevoked grants whose run is terminal or whose expiry has passed.
///
/// A grant whose run row is gone counts as terminal: nothing will finish it.
pub async fn list_sweep_candidates(conn: &mut PgConnection) -> Result<Vec<SweepCandidate>> {
    let rows = sqlx::query!(
        r#"
        SELECT g.id, g.org_id, g.run_id, g.name, g.kind, g.external_ref,
               g.expires_at, g.revoked_at
        FROM grants_issued g
        LEFT JOIN runs r ON r.id = g.run_id
        WHERE g.revoked_at IS NULL
          AND (g.expires_at <= now() OR r.id IS NULL OR r.state = ANY($1::text[]))
        ORDER BY g.id
        "#,
        &terminal_states()
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| SweepCandidate {
            org_id: row.org_id,
            grant: GrantRow {
                id: row.id,
                run_id: row.run_id,
                name: row.name,
                kind: row.kind,
                external_ref: row.external_ref,
                expires_at: row.expires_at,
                revoked_at: row.revoked_at,
            },
        })
        .collect())
}

/// Lists the distinct runs whose finish is still owed (§8.4, §9.3).
///
/// A terminal run with a recorded backend handle has not been finished yet;
/// the sweeper finishes it and the engine clears the handle once it has.
pub async fn list_unfinished_terminal_runs(conn: &mut PgConnection) -> Result<Vec<RunId>> {
    let rows = sqlx::query!(
        r#"
        SELECT id
        FROM runs
        WHERE state = ANY($1::text[]) AND backend_handle IS NOT NULL
        ORDER BY id
        "#,
        &terminal_states()
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| parse_id("run", row.id))
        .collect()
}

/// The terminal run states, as the text the `runs.state` column stores.
fn terminal_states() -> Vec<String> {
    daimyo_types::run::RunState::ALL
        .iter()
        .filter(|state| state.is_terminal())
        .map(|state| state.to_string())
        .collect()
}
