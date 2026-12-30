//! When the audit export runs, and which days each run reconciles (§15.2).

use std::future::Future;

use chrono::{DateTime, Days, NaiveDate, TimeDelta, Utc};
use daimyo_store::{Store, orgs};
use daimyo_types::ids::OrgName;
use tokio_util::sync::CancellationToken;

use crate::audit::AuditExporter;
use crate::store::{ObjectStores, StorageConfig};

/// Days before today that every recovery pass reconciles.
const RECENT_DAYS: u64 = 7;

/// How long after midnight UTC the previous day becomes eligible.
const SETTLE: TimeDelta = TimeDelta::minutes(15);

/// The bucket of an org whose spec names none.
const DEFAULT_BUCKET: &str = "daimyo-dev";

/// Runs the audit export until `shutdown`.
///
/// `reconcile_from` is the only switch for recovery. Without it, each run at
/// 00:15 UTC covers the previous day and nothing runs at start. With it, a pass
/// at start and at 00:15 UTC covers every day from the earlier of that date and
/// a week ago. `settle` runs before each pass. `clock` is the wall clock.
pub async fn run_export_schedule<S, F>(
    store: &Store,
    storage: &StorageConfig,
    reconcile_from: Option<NaiveDate>,
    clock: impl Fn() -> DateTime<Utc> + Send,
    settle: S,
    shutdown: &CancellationToken,
) where
    S: Fn() -> F + Send,
    F: Future<Output = ()> + Send,
{
    let mut started = clock();
    match reconcile_from {
        Some(from) => {
            tracing::info!(mode = "on", reconcile_from = %from, "audit export schedule");
            settle().await;
            pass(store, storage, &recovery_days(started, from), shutdown).await;
        }
        None => tracing::info!(mode = "off", "audit export schedule"),
    }
    loop {
        // Counted from the start of the last pass, so a pass that runs across
        // 00:15 does not skip that run.
        let due = next_run(started);
        let wait = (due - clock()).to_std().unwrap_or_default();
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(wait) => {}
        }
        started = clock().max(due);
        let days = match reconcile_from {
            Some(from) => recovery_days(started, from),
            None => vec![last_eligible(started)],
        };
        settle().await;
        pass(store, storage, &days, shutdown).await;
    }
}

/// Reconciles `days` for every known org, stopping between days on shutdown.
async fn pass(
    store: &Store,
    storage: &StorageConfig,
    days: &[NaiveDate],
    shutdown: &CancellationToken,
) {
    let listed = async {
        let mut tx = store.engine_tx().await?;
        let rows = orgs::list(&mut tx).await?;
        tx.commit().await?;
        Ok::<_, daimyo_store::StoreError>(rows)
    };
    let rows = match listed.await {
        Ok(rows) => rows,
        Err(error) => {
            tracing::warn!(%error, "audit export skipped: orgs unreadable");
            return;
        }
    };
    for row in rows {
        let Ok(org) = OrgName::new(row.org_id.clone()) else {
            tracing::warn!(org = %row.org_id, "audit export skipped: invalid org name");
            continue;
        };
        let bucket = row
            .spec
            .get("storage")
            .and_then(|storage| storage.get("bucket"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or(DEFAULT_BUCKET);
        let exporter = AuditExporter::new(ObjectStores::new(storage), bucket);
        for &day in days {
            if shutdown.is_cancelled() {
                return;
            }
            // The exporter logs each day's result, and the next pass retries
            // a failed day.
            let _ = exporter.reconcile_day(store, &org, day).await;
        }
    }
}

/// The newest day a run at `now` may export: yesterday, or the day before
/// until 00:15 UTC.
fn last_eligible(now: DateTime<Utc>) -> NaiveDate {
    (now - SETTLE).date_naive() - Days::new(1)
}

/// The days a recovery pass at `now` covers, oldest first.
fn recovery_days(now: DateTime<Utc>, reconcile_from: NaiveDate) -> Vec<NaiveDate> {
    let week_ago = now.date_naive() - Days::new(RECENT_DAYS);
    let last = last_eligible(now);
    reconcile_from
        .min(week_ago)
        .iter_days()
        .take_while(|&day| day <= last)
        .collect()
}

/// The next 00:15 UTC after `now`.
fn next_run(now: DateTime<Utc>) -> DateTime<Utc> {
    let today = now.date_naive().and_time(Default::default()).and_utc() + SETTLE;
    if today > now {
        today
    } else {
        today + Days::new(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(time: &str) -> DateTime<Utc> {
        time.parse().expect("time")
    }

    fn date(day: &str) -> NaiveDate {
        day.parse().expect("date")
    }

    #[test]
    fn the_window_reaches_back_a_week_or_to_the_configured_day() {
        let window = |now: &str, from: &str| {
            let days = recovery_days(at(now), date(from));
            (days[0], days[days.len() - 1], days.len())
        };
        // A later configured day never narrows the week.
        assert_eq!(
            window("2027-01-10T00:15:00Z", "2027-01-08"),
            (date("2027-01-03"), date("2027-01-09"), 7)
        );
        // Yesterday waits for 00:15.
        assert_eq!(
            window("2027-01-10T00:14:59Z", "2027-01-08"),
            (date("2027-01-03"), date("2027-01-08"), 6)
        );
        assert_eq!(
            window("2027-01-10T12:00:00Z", "2026-12-24"),
            (date("2026-12-24"), date("2027-01-09"), 17)
        );
    }

    #[test]
    fn the_next_run_is_the_next_quarter_past_midnight() {
        assert_eq!(
            next_run(at("2027-01-10T00:14:59Z")),
            at("2027-01-10T00:15:00Z")
        );
        assert_eq!(
            next_run(at("2027-01-10T00:15:00Z")),
            at("2027-01-11T00:15:00Z")
        );
    }
}
