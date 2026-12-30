//! Shared model keys are metered once per session, including idle job execution.

use chrono::Datelike;
use daimyo_types::ids::SessionId;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use super::{EngineDeps, SpendReading, claim_reading, usd_decimal};

pub(crate) async fn background_session_budget(
    deps: &EngineDeps,
    session: &SessionId,
) -> Result<Option<f64>, String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let row = daimyo_store::sessions::get(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("session {session} not found"))?;
    let revision = daimyo_store::revisions::get(&mut tx, &row.org_id, &row.agent, &row.revision)
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("revision {} not found", row.revision))?;
    // When this session owns a backing `session-bg:<id>` Budget resource (0.2 #9,
    // review 4.1 & 5.2), its live limit and `enabled` flag are the source of truth.
    let bg_budget = if let Ok(Some((_, _, Some(bg_id)))) =
        daimyo_store::budgets::get_session_accounting(&mut tx, session).await
    {
        daimyo_store::budgets::get(&mut tx, &row.org_id, &bg_id)
            .await
            .map_err(|err| err.to_string())?
    } else {
        None
    };
    tx.commit().await.map_err(|err| err.to_string())?;
    let config = revision
        .compiled
        .pointer("/configContents/harness/backgroundJobs");
    if config
        .and_then(|value| value.get("enabled"))
        .and_then(serde_json::Value::as_bool)
        != Some(true)
    {
        return Ok(None);
    }
    if let Some(bg) = bg_budget {
        if !bg.enabled {
            return Ok(Some(0.0));
        }
        return Ok(Some(daimyo_types::budget::microusd_to_usd_f64(
            bg.limit_microusd.max(0),
        )));
    }
    config
        .and_then(|value| value.get("budgetUsd"))
        .and_then(serde_json::Value::as_f64)
        .filter(|budget| budget.is_finite() && *budget > 0.0)
        .map(Some)
        .ok_or_else(|| format!("session {session} has no valid background budget"))
}

pub(crate) async fn refresh_background_session_spend(
    deps: &EngineDeps,
    session: &SessionId,
) -> Result<f64, String> {
    settle_background_session_spend(deps, session, false).await
}

pub(super) async fn settle_background_session_spend(
    deps: &EngineDeps,
    session: &SessionId,
    close: bool,
) -> Result<f64, String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let row = daimyo_store::sessions::get(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("session {session} not found"))?;
    let prior = daimyo_store::sessions::spend_reading(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?;
    let never_minted = if close && prior.usd == Decimal::ZERO && row.state.is_terminal() {
        !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM grants_issued WHERE workload_id = $1 AND workload_kind = 'session' AND kind = 'model' AND external_ref IS NOT NULL)",
        )
        .bind(session.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| err.to_string())?
    } else {
        false
    };
    tx.commit().await.map_err(|err| err.to_string())?;
    // No model credential ever left the broker for an unlaunched session.
    let amount = if never_minted {
        0.0
    } else {
        deps.broker
            .background_session_spend(&row.org().map_err(|err| err.to_string())?, session)
            .await
            .map_err(|err| err.to_string())?
            .filter(|amount| amount.is_finite() && *amount >= 0.0)
            .ok_or_else(|| format!("model spend for session {session} is unavailable"))?
    };
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    // Provider reads run without locks; serialize the resulting delta against
    // the current reading so overlapping settlements never fail admission.
    // Lock any parent swarm before locking `sessions` to preserve the
    // canonical `swarms -> sessions` lock order.
    let locked_swarm = super::lock_swarm_id(&mut tx, row.swarm_id.as_deref()).await?;
    daimyo_store::sessions::lock_state(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("session {session} not found"))?;
    let current = daimyo_store::sessions::spend_reading(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?;
    let reading = usd_decimal(amount).max(current.usd);
    let delta = reading - current.usd;
    claim_reading(
        &mut tx,
        session,
        current.usd,
        &SpendReading {
            usd: reading,
            turn: None,
        },
    )
    .await?;
    let month = chrono::Utc::now()
        .date_naive()
        .with_day(1)
        .expect("month has a first day");
    let settled = close
        && row
            .ended_at
            .is_some_and(|ended| chrono::Utc::now() - ended >= super::PROVISIONAL_HOLD);
    daimyo_store::ledger::add_session_spend(&mut tx, &row, month, delta, settled)
        .await
        .map_err(|err| err.to_string())?;
    super::add_swarm_spend(&mut tx, locked_swarm.as_ref(), session, delta).await?;
    if let Ok(Some((_, _, Some(bg_budget_id)))) =
        daimyo_store::budgets::get_session_accounting(&mut tx, session).await
    {
        let delta_micro = daimyo_types::budget::usd_decimal_to_microusd(delta).unwrap_or(0);
        let reading_micro = daimyo_types::budget::usd_decimal_to_microusd(reading).unwrap_or(0);
        crate::budgets::record_background_spend_in_tx(
            &mut tx,
            &row.org_id,
            &bg_budget_id,
            delta_micro,
            reading_micro,
        )
        .await?;
    }
    let total = daimyo_store::ledger::session_total(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    if delta > Decimal::ZERO {
        deps.metrics.observe_spend(
            &row.org_id,
            &row.project,
            &row.agent,
            delta.to_f64().unwrap_or(0.0),
        );
    }
    Ok(total.to_f64().unwrap_or(f64::MAX))
}

pub(super) async fn reconcile_closed_session_spend(deps: &EngineDeps) -> Result<(), String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let ids = sqlx::query_scalar::<_, String>(
        "SELECT s.id FROM sessions s \
         JOIN revisions r ON r.org_id = s.org_id AND r.agent = s.agent AND r.id = s.revision \
         WHERE s.state = 'closed' \
           AND (NOT EXISTS (SELECT 1 FROM session_ledger l WHERE l.session_id = s.id) \
                OR EXISTS (SELECT 1 FROM session_ledger l WHERE l.session_id = s.id AND l.provisional)) \
           AND r.compiled #>> '{configContents,harness,backgroundJobs,enabled}' = 'true'",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    // Provider user totals outlive deleted keys and include delayed usage flushes.
    for id in ids {
        let session = id.parse::<SessionId>().map_err(|err| err.to_string())?;
        if let Err(err) = settle_background_session_spend(deps, &session, true).await {
            tracing::warn!(%session, error = %err, "closed background session spend read failed");
        }
    }
    Ok(())
}
