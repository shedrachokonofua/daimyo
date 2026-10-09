//! Terminal settlement: spend, ledger, revocation, archive (§8.4).
//!
//! [`settle_terminal`] runs after the terminal transition commits: it reads
//! the final spend for the run's model keys from LiteLLM, records the `ledger`
//! row (provisional when LiteLLM reports no spend yet), revokes the grants,
//! finishes the backend instance, clears `runs.backend_handle`, and writes the
//! [`RunArchive`] record. Every step is idempotent, and the broker sweeper
//! retries whatever did not complete: ledger reconciliation for provisional
//! rows, revocation for unrevoked grants, and finish for terminal runs that
//! still carry a backend handle.

use std::sync::Arc;

use chrono::Utc;
use daimyo_archive::{ArchivedGrant, ArchivedRevision, Cost, RunRecord, Timings};
use daimyo_store::ledger::LedgerRow;
use daimyo_store::runs::{self, RunRow};
use daimyo_types::ids::RunId;
use rust_decimal::Decimal;
use tracing::warn;

use crate::deps::EngineDeps;

/// Settles a terminal run: ledger, revocation, finish, archive (§8.4).
///
/// Failures are logged, never returned: the terminal transition already
/// committed, and the sweeper retries each step independently.
pub async fn settle_terminal(deps: &Arc<EngineDeps>, run: &RunId) {
    let row = match load_row(deps, run).await {
        Some(row) => row,
        None => return,
    };
    if !row.state.is_terminal() {
        return;
    }
    let spend = record_spend(deps, &row).await;
    revoke(deps, run).await;
    finish_backend(deps, &row).await;
    cleanup_run_sandboxes(deps, run).await;
    write_archive(deps, &row, spend).await;
    observe(deps, &row, spend);
}

/// Deletes the run's sandboxes, idempotently (§10).
///
/// Both terminal paths call this: [`settle_terminal`] after the supervisor's
/// terminal transition, and the broker sweeper's finish closure for runs the
/// supervisor never settled. Failures are logged inside the port, never
/// returned: the next sweep retries.
pub async fn cleanup_run_sandboxes(deps: &Arc<EngineDeps>, run: &RunId) {
    let Some(cleaner) = deps.sandbox.clone() else {
        return;
    };
    cleaner.delete_owned_by_run(run).await;
}

/// Records the run's spend in `ledger`, returning the USD figure when known.
///
/// The spend is the sum of `ModelKeys::spend` over the run's unrevoked model
/// grants. When LiteLLM reports no spend yet the row is recorded provisional
/// with `0 USD`; [`reconcile_provisional`] replaces it once the gateway knows.
async fn record_spend(deps: &Arc<EngineDeps>, row: &RunRow) -> Option<f64> {
    let run = match row.run_id() {
        Ok(run) => run,
        Err(err) => {
            warn!(run = %row.id, error = %err, "ledger record skipped: bad run id");
            return None;
        }
    };
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            warn!(%run, error = %err, "ledger record skipped: no transaction");
            return None;
        }
    };
    let grants = match daimyo_store::grants::list_unrevoked_for_run(&mut tx, &run).await {
        Ok(grants) => grants,
        Err(err) => {
            warn!(%run, error = %err, "ledger record skipped: grants unreadable");
            return None;
        }
    };
    let mut total = 0.0;
    let mut known = false;
    for grant in &grants {
        if grant.kind != "model" {
            continue;
        }
        let Some(key_id) = grant.external_ref.as_deref() else {
            continue;
        };
        match deps.broker.models().spend(key_id).await {
            Ok(Some(usd)) => {
                total += usd.max(0.0);
                known = true;
            }
            Ok(None) => {}
            Err(err) => warn!(%run, key = %grant.id, error = %err, "spend read failed"),
        }
    }
    let (usd, provisional) = if known { (total, false) } else { (0.0, true) };
    let ledger_row = match ledger_row(row, usd, provisional) {
        Ok(ledger_row) => ledger_row,
        Err(err) => {
            warn!(%run, error = %err, "ledger record skipped: bad row");
            return None;
        }
    };
    if let Err(err) = daimyo_store::ledger::record(&mut tx, &ledger_row).await {
        warn!(%run, error = %err, "ledger record failed");
        return None;
    }
    if let Err(err) = tx.commit().await {
        warn!(%run, error = %err, "ledger record did not commit");
        return None;
    }
    if known { Some(total) } else { None }
}

/// Reconciles provisional ledger rows older than `older_than_minutes` (§8.4).
///
/// For each provisional row the current spend is read again; a gateway figure
/// replaces the row as final. Rows the gateway still does not know stay
/// provisional for the next sweep.
pub async fn reconcile_provisional(deps: &Arc<EngineDeps>, older_than_minutes: i64) {
    let older_than = Utc::now() - chrono::Duration::minutes(older_than_minutes);
    let mut conn = match deps.store.engine_conn().await {
        Ok(conn) => conn,
        Err(err) => {
            warn!(error = %err, "provisional reconciliation skipped");
            return;
        }
    };
    let rows = match daimyo_store::ledger::provisional(&mut conn, older_than).await {
        Ok(rows) => rows,
        Err(err) => {
            warn!(error = %err, "provisional reconciliation skipped");
            return;
        }
    };
    drop(conn);
    for stale in rows {
        let mut tx = match deps.store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                warn!(error = %err, "provisional reconciliation skipped a row");
                continue;
            }
        };
        let run: RunId = match stale.run_id.parse() {
            Ok(run) => run,
            Err(_) => continue,
        };
        let grants = match daimyo_store::grants::list_unrevoked_for_run(&mut tx, &run).await {
            Ok(grants) => grants,
            Err(_) => continue,
        };
        // Revoked grants deleted their LiteLLM keys: fall back to the run row
        // so a finished run's figure is still found.
        let grants = if grants.is_empty() {
            match daimyo_store::grants::list_for_run(&mut tx, &run).await {
                Ok(grants) => grants,
                Err(_) => continue,
            }
        } else {
            grants
        };
        let mut total = 0.0;
        let mut known = false;
        for grant in &grants {
            if grant.kind != "model" {
                continue;
            }
            let Some(key_id) = grant.external_ref.as_deref() else {
                continue;
            };
            match deps.broker.models().spend(key_id).await {
                Ok(Some(usd)) => {
                    total += usd.max(0.0);
                    known = true;
                }
                Ok(None) => {}
                Err(err) => warn!(run = %stale.run_id, error = %err, "spend re-read failed"),
            }
        }
        if !known {
            continue;
        }
        let updated = LedgerRow {
            usd: usd_decimal(total),
            provisional: false,
            ..stale.clone()
        };
        if let Err(err) = daimyo_store::ledger::record(&mut tx, &updated).await {
            warn!(run = %updated.run_id, error = %err, "provisional reconciliation failed");
            continue;
        }
        if let Err(err) = tx.commit().await {
            warn!(run = %updated.run_id, error = %err, "provisional reconciliation did not commit");
        }
    }
}

/// Revokes the run's grants, idempotently.
async fn revoke(deps: &Arc<EngineDeps>, run: &RunId) {
    let Ok(mut tx) = deps.store.engine_tx().await else {
        warn!(%run, "grant revocation could not start");
        return;
    };
    if let Err(err) = deps.broker.revoke(&mut tx, run).await {
        warn!(%run, error = %err, "grant revocation failed");
        return;
    }
    if let Err(err) = tx.commit().await {
        warn!(%run, error = %err, "grant revocation did not commit");
    }
}

/// Finishes the backend instance and clears `runs.backend_handle`.
///
/// Clearing the handle is what stops the sweeper retrying the finish: a
/// terminal run with no handle is settled, and a finish that failed keeps its
/// handle for the next sweep.
async fn finish_backend(deps: &Arc<EngineDeps>, row: &RunRow) {
    let Some(handle_value) = row.backend_handle.clone() else {
        return;
    };
    let Ok(run) = row.run_id() else { return };
    let handle = daimyo_launcher::Handle(handle_value);
    if let Err(err) = deps.backend.finish(&handle).await {
        warn!(%run, error = %err, "backend finish failed");
        return;
    }
    let Ok(mut tx) = deps.store.engine_tx().await else {
        warn!(%run, "backend handle could not be cleared");
        return;
    };
    if let Err(err) = runs::clear_backend_handle(&mut tx, &run).await {
        warn!(%run, error = %err, "backend handle could not be cleared");
        return;
    }
    if let Err(err) = tx.commit().await {
        warn!(%run, error = %err, "backend handle clear did not commit");
    }
}

/// Writes the run's archive record to the org bucket (§15.1).
async fn write_archive(deps: &Arc<EngineDeps>, row: &RunRow, spend: Option<f64>) {
    let Some(archive) = deps.archive.clone() else {
        return;
    };
    let Ok(run) = row.run_id() else { return };
    let bucket = match org_bucket(deps, row).await {
        Some(bucket) => bucket,
        None => return,
    };
    let record = match run_record(deps, row, spend).await {
        Some(record) => record,
        None => return,
    };
    let events = run_events(deps, &run).await;
    if let Err(err) = archive.write(&bucket, &record, &events).await {
        warn!(%run, error = %err, "archive write failed");
    }
}

/// Records the terminal metrics for the run (§15.4).
fn observe(deps: &Arc<EngineDeps>, row: &RunRow, spend: Option<f64>) {
    let duration = row
        .ended_at
        .unwrap_or_else(Utc::now)
        .signed_duration_since(row.created_at)
        .to_std()
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    let reason = row
        .failure_reason
        .map(|reason| reason.to_string())
        .unwrap_or_else(|| "none".to_owned());
    deps.metrics
        .observe_terminal(crate::metrics::TerminalObservation {
            org: &row.org_id,
            project: &row.project,
            agent: &row.agent,
            state: &row.state.to_string(),
            reason: &reason,
            duration_secs: duration,
            spend_usd: spend,
        });
    // Keep the active-run gauge honest without a separate scan loop: every
    // settlement decrements from a fresh count is expensive, so the gauge is
    // refreshed on read in the metrics handler; here only the counters move.
}

/// Loads one run row.
async fn load_row(deps: &Arc<EngineDeps>, run: &RunId) -> Option<RunRow> {
    let mut tx = deps.store.engine_tx().await.ok()?;
    let row = runs::get(&mut tx, run).await.ok()??;
    let _ = tx.commit().await;
    Some(row)
}

/// The org's archive bucket from its mirrored spec.
async fn org_bucket(deps: &Arc<EngineDeps>, row: &RunRow) -> Option<String> {
    let mut tx = deps.store.engine_tx().await.ok()?;
    let org_row = daimyo_store::orgs::get(&mut tx, &row.org_id).await.ok()??;
    let _ = tx.commit().await;
    org_row
        .spec
        .get("storage")
        .and_then(|storage| storage.get("bucket"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

/// Builds the archive record for the run.
async fn run_record(deps: &Arc<EngineDeps>, row: &RunRow, spend: Option<f64>) -> Option<RunRecord> {
    let mut tx = deps.store.engine_tx().await.ok()?;
    let org: daimyo_types::ids::OrgName = row.org_id.parse().ok()?;
    let project: daimyo_types::ids::ProjectName = row.project.parse().ok()?;
    let agent: daimyo_types::ids::AgentName = row.agent.parse().ok()?;
    let operation: daimyo_types::ids::OperationName = row.operation.parse().ok()?;
    let revision_id: daimyo_types::ids::RevisionId = row.revision.parse().ok()?;
    let revision_row =
        daimyo_store::revisions::get(&mut tx, &row.org_id, &row.agent, &row.revision)
            .await
            .ok()??;
    let compiled: daimyo_config::CompiledRevision =
        serde_json::from_value(revision_row.compiled).ok()?;
    let run: RunId = row.run_id().ok()?;
    let grants = daimyo_store::grants::list_for_run(&mut tx, &run)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|row| ArchivedGrant::from_row(&row))
        .collect();
    let _ = tx.commit().await;
    Some(RunRecord {
        run,
        org,
        project,
        agent,
        operation,
        state: row.state,
        failure_reason: row.failure_reason,
        revision: ArchivedRevision {
            id: revision_id,
            content_hash: compiled.content_hash,
        },
        config: compiled.config_contents,
        input: row.input.clone(),
        result: row.result.clone(),
        blocked: row.blocked.clone(),
        grants,
        cost: Cost { usd: spend },
        timings: Timings {
            created_at: row.created_at,
            ended_at: row.ended_at,
            deadline: row.deadline,
        },
    })
}

/// Every CloudEvent of the run, oldest first.
async fn run_events(deps: &Arc<EngineDeps>, run: &RunId) -> Vec<daimyo_types::events::CloudEvent> {
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(_) => return Vec::new(),
    };
    let rows = daimyo_store::run_events::list_after(&mut tx, run, None, i64::MAX)
        .await
        .unwrap_or_default();
    let _ = tx.commit().await;
    rows.into_iter().map(|row| row.event).collect()
}

/// A `ledger` row for the run, keyed to the current UTC month.
fn ledger_row(row: &RunRow, usd: f64, provisional: bool) -> Result<LedgerRow, String> {
    let today = Utc::now().date_naive();
    let month = chrono::NaiveDate::from_ymd_opt(today.year(), today.month(), 1)
        .ok_or_else(|| "the first of a month exists".to_owned())?;
    Ok(LedgerRow {
        org: row
            .org_id
            .parse()
            .map_err(|err: daimyo_types::ids::IdError| err.to_string())?,
        project: row
            .project
            .parse()
            .map_err(|err: daimyo_types::ids::IdError| err.to_string())?,
        agent: row.agent.clone(),
        run_id: row.id.clone(),
        month,
        usd: usd_decimal(usd),
        provisional,
    })
}

/// A USD figure as `numeric(12,6)`, rounded to the micro-cent.
fn usd_decimal(usd: f64) -> Decimal {
    use std::str::FromStr;
    Decimal::from_str(&format!("{usd:.6}")).unwrap_or(Decimal::ZERO)
}

use chrono::Datelike;
