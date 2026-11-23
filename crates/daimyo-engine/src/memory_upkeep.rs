//! Memory upkeep: what the engine does to keep a store with nobody asking
//! (§11c.3).
//!
//! An agent gets upkeep by mounting a store. One loop under
//! [`LockKey::MemoryUpkeep`] looks at every store and starts what is due, so
//! no application has to schedule anything.
//!
//! What is due today is the daily dream: each namespace that has had a
//! conversation since its last applied dream is dreamed once per upkeep day,
//! which starts at the store's `dreamAt` in its `timezone`. A person's
//! namespace is dreamed as that person, the shared one as the service
//! principal [`UPKEEP_SERVICE`], and the candidate set is applied when it is
//! recorded; the dream records the versions it wrote, so it can be reverted.
#![allow(clippy::result_large_err)]

use std::sync::Arc;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration as ChronoDuration, NaiveTime, TimeZone, Utc};
use chrono_tz::Tz;
use daimyo_store::LockKey;
use daimyo_store::memory as rows;
use daimyo_types::ids::OrgName;
use daimyo_types::memory::Upkeep;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::deps::EngineDeps;
use crate::memory_dream::{UPKEEP_SERVICE, mounts_of, start};

/// How long a replica waits when another one holds the lock.
const RETRY: StdDuration = StdDuration::from_secs(5);

/// How far back the loop looks for a namespace's last conversation. A
/// namespace nobody has used for longer has nothing new to dream.
const LOOKBACK_DAYS: i64 = 30;

/// How many dreams of one namespace may fail in one upkeep day before the
/// loop leaves it for the next day.
const MAX_FAILED_PER_DAY: usize = 3;

/// How long the loop waits after a failed dream before it starts another.
const RETRY_FAILED_AFTER_MINUTES: i64 = 30;

/// How many days back a dream that has not finished still holds its
/// namespace.
const OPEN_HOLDS_DAYS: i64 = 2;

/// A store's upkeep settings with every field decided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    /// Whether each namespace is dreamed once a day.
    pub dream: bool,
    /// The time of day the daily dream is due.
    pub dream_at: NaiveTime,
    /// The time zone `dream_at` is read in.
    pub timezone: Tz,
}

/// Decides every field of `upkeep`: what it sets, and the built-in default
/// for the rest (dream on, at 04:00 UTC).
///
/// # Errors
///
/// A `dreamAt` that is not `HH:MM` or a `timezone` that is not an IANA time
/// zone, as a sentence for the caller.
pub fn settings(upkeep: &Upkeep) -> Result<Settings, String> {
    let dream_at = match upkeep.dream_at.as_deref() {
        None => NaiveTime::from_hms_opt(4, 0, 0).expect("04:00 is a time"),
        Some(text) => NaiveTime::parse_from_str(text, "%H:%M")
            .map_err(|_| format!("dreamAt {text:?} is not a time of day as HH:MM"))?,
    };
    let timezone = match upkeep.timezone.as_deref() {
        None => Tz::UTC,
        Some(name) => name
            .parse::<Tz>()
            .map_err(|_| format!("timezone {name:?} is not an IANA time zone"))?,
    };
    Ok(Settings {
        dream: upkeep.dream.unwrap_or(true),
        dream_at,
        timezone,
    })
}

/// When the upkeep day `now` is in started: the latest `dream_at` in the
/// store's time zone that is not after `now`.
///
/// A clock change can skip a local time or have it twice. A time that occurs
/// twice counts at its first occurrence, and a skipped one an hour later.
fn day_start(settings: &Settings, now: DateTime<Utc>) -> DateTime<Utc> {
    let today = now.with_timezone(&settings.timezone).date_naive();
    for date in [Some(today), today.pred_opt()].into_iter().flatten() {
        let local = date.and_time(settings.dream_at);
        let at = settings
            .timezone
            .from_local_datetime(&local)
            .earliest()
            .or_else(|| {
                settings
                    .timezone
                    .from_local_datetime(&(local + ChronoDuration::hours(1)))
                    .earliest()
            });
        if let Some(at) = at
            && at <= now
        {
            return at.with_timezone(&Utc);
        }
    }
    now - ChronoDuration::days(1)
}

/// Runs the upkeep loop until `shutdown`.
///
/// The lock is taken per round and released after it, the way the indexer
/// does: a replica that loses its database session stops within a round and
/// another takes over.
pub async fn run(deps: Arc<EngineDeps>, shutdown: CancellationToken) {
    let interval = deps.cfg.memory_upkeep_interval;
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        let guard = match deps.store.try_advisory_lock(LockKey::MemoryUpkeep).await {
            Ok(Some(guard)) => guard,
            Ok(None) => {
                sleep_or_shutdown(&shutdown, RETRY).await;
                continue;
            }
            Err(err) => {
                warn!(error = %err, "the memory upkeep lock failed");
                sleep_or_shutdown(&shutdown, RETRY).await;
                continue;
            }
        };
        tokio::select! {
            () = guard.lost() => {
                warn!("the memory upkeep lock was lost; abandoning this round");
                continue;
            }
            () = shutdown.cancelled() => {
                let _ = guard.release().await;
                return;
            }
            started = dream_due(&deps, Utc::now()) => {
                if started > 0 {
                    info!(started, "started memory upkeep dreams");
                }
            }
        }
        if guard.release().await.is_err() {
            warn!("releasing the memory upkeep lock failed");
        }
        sleep_or_shutdown(&shutdown, interval).await;
    }
}

/// Starts the daily dream of every namespace that is due at `now`, one
/// round. Returns how many it started.
///
/// With no built-in dreamer configured nothing is due. A store or namespace
/// that fails is logged and left for the next round.
pub async fn dream_due(deps: &EngineDeps, now: DateTime<Utc>) -> u64 {
    if crate::admission::dreamer_config(&deps.cfg).is_err() {
        return 0;
    }
    let stores = {
        let mut tx = match deps.store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                warn!(error = %err, "memory upkeep could not open a transaction");
                return 0;
            }
        };
        match rows::list_all_stores(&mut tx).await {
            Ok(stores) => stores,
            Err(err) => {
                warn!(error = %err, "memory upkeep could not list the stores");
                return 0;
            }
        }
    };
    let mut started = 0;
    for (org, store) in stores {
        match dream_store(deps, &org, &store, now).await {
            Ok(count) => started += count,
            Err(problem) => {
                let error = problem.detail.clone().unwrap_or_default();
                warn!(org, store = %store.name, error, "memory upkeep skipped a store");
            }
        }
    }
    started
}

/// Starts the dreams of one store that are due at `now`.
async fn dream_store(
    deps: &EngineDeps,
    org_id: &str,
    store: &rows::StoreRow,
    now: DateTime<Utc>,
) -> Result<u64, Problem> {
    let org = OrgName::new(org_id).map_err(|err| invalid(err.to_string()))?;
    let own: Upkeep = serde_json::from_value(store.upkeep.clone())
        .map_err(|err| invalid(format!("the store's upkeep settings do not read: {err}")))?;
    let settings = settings(&own.over(&deps.cfg.memory_upkeep)).map_err(invalid)?;
    if !settings.dream {
        return Ok(0);
    }
    let mounted = mounts_of(deps, &org, store).await?;
    if mounted.agents.is_empty() {
        return Ok(0);
    }
    let ends = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        rows::conversation_ends(
            &mut tx,
            org_id,
            &store.project,
            &mounted.agents,
            now - ChronoDuration::days(LOOKBACK_DAYS),
        )
        .await
        .map_err(unavailable)?
    };
    // (namespace, who dreams it, when its last conversation ended).
    let mut namespaces: Vec<(String, Principal, DateTime<Utc>)> = Vec::new();
    if mounted.per_user {
        for (who, last) in &ends {
            // A machine's own namespace is not dreamed yet: only people's.
            if let Some(person) = who.strip_prefix("user:") {
                namespaces.push((
                    format!("users/{person}"),
                    Principal::User {
                        org: org.clone(),
                        id: person.to_owned(),
                        groups: Vec::new(),
                    },
                    *last,
                ));
            }
        }
    }
    if mounted.shared
        && let Some(last) = ends.iter().map(|(_, last)| *last).max()
    {
        namespaces.push((
            String::new(),
            Principal::Service {
                org: org.clone(),
                id: UPKEEP_SERVICE.to_owned(),
            },
            last,
        ));
    }
    let day = day_start(&settings, now);
    let mut started = 0;
    for (namespace, principal, last) in namespaces {
        let since = match due_since(deps, org_id, &store.name, &namespace, day, last, now).await? {
            Due::No => continue,
            Due::Since(since) => since,
        };
        let user = namespace.strip_prefix("users/");
        match start(
            deps,
            &principal,
            &store.name,
            user,
            since,
            None,
            true,
            None,
        )
        .await
        {
            Ok(dream) => {
                info!(org = org_id, store = %store.name, namespace, dream = %dream.id, "memory upkeep started a dream");
                started += 1;
            }
            Err(problem) => {
                let error = problem.detail.clone().unwrap_or_default();
                warn!(org = org_id, store = %store.name, namespace, error, "memory upkeep could not start a dream");
            }
        }
    }
    Ok(started)
}

/// Whether a namespace's daily dream is due.
enum Due {
    /// Not now: it was dreamed this upkeep day, or nothing is new.
    No,
    /// Yes, reading the conversations of this window; `None` reads them all,
    /// for a namespace no dream was applied to yet.
    Since(Option<ChronoDuration>),
}

/// Decides whether the namespace is due at `now`, in the upkeep day that
/// started at `day`, given that its last conversation ended at `last`.
///
/// One dream per day: any dream of the day that did not fail settles it,
/// whoever started it. A failed one is tried again after a wait, a few times.
/// A dream of the days before that is still to finish holds the next one
/// back, so two never rewrite one namespace at once. Nothing is due when no
/// conversation ended after the last applied dream started.
async fn due_since(
    deps: &EngineDeps,
    org: &str,
    store: &str,
    namespace: &str,
    day: DateTime<Utc>,
    last: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<Due, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    // A dream runs for hours at most, so one still open after this long is
    // stuck and no longer holds the namespace.
    let recent = rows::dreams_since(
        &mut tx,
        org,
        store,
        namespace,
        day - ChronoDuration::days(OPEN_HOLDS_DAYS),
    )
    .await
    .map_err(unavailable)?;
    if recent
        .iter()
        .any(|(state, _)| matches!(state.as_str(), "pending" | "running" | "applying"))
    {
        return Ok(Due::No);
    }
    let today: Vec<_> = recent.into_iter().filter(|(_, at)| *at >= day).collect();
    if today.iter().any(|(state, _)| state != "failed") {
        return Ok(Due::No);
    }
    if today.len() >= MAX_FAILED_PER_DAY {
        return Ok(Due::No);
    }
    if let Some((_, failed_at)) = today.first()
        && now - *failed_at < ChronoDuration::minutes(RETRY_FAILED_AFTER_MINUTES)
    {
        return Ok(Due::No);
    }
    let applied = rows::last_applied_dream(&mut tx, org, store, namespace)
        .await
        .map_err(unavailable)?;
    match applied {
        Some(applied) if last <= applied => Ok(Due::No),
        Some(applied) => Ok(Due::Since(Some(now - applied))),
        None => Ok(Due::Since(None)),
    }
}

/// Sleeps `duration`, or returns at once on shutdown.
async fn sleep_or_shutdown(shutdown: &CancellationToken, duration: StdDuration) {
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = tokio::time::sleep(duration) => {}
    }
}

/// The `invalid-input` problem.
fn invalid(detail: String) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

/// The `unavailable` problem of a store that cannot be read.
fn unavailable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text)
            .expect("a time")
            .with_timezone(&Utc)
    }

    #[test]
    fn unset_fields_take_the_defaults_and_bad_ones_are_named() {
        let decided = settings(&Upkeep::default()).expect("the defaults decide");
        assert!(decided.dream);
        assert_eq!(decided.dream_at, NaiveTime::from_hms_opt(4, 0, 0).unwrap());
        assert_eq!(decided.timezone, Tz::UTC);

        let store = Upkeep {
            dream_at: Some("23:30".to_owned()),
            ..Upkeep::default()
        };
        let server = Upkeep {
            dream: Some(false),
            dream_at: Some("02:00".to_owned()),
            timezone: Some("America/Toronto".to_owned()),
        };
        // The store's own field wins; the server's fill the rest.
        let decided = settings(&store.over(&server)).expect("they decide");
        assert!(!decided.dream);
        assert_eq!(decided.dream_at, NaiveTime::from_hms_opt(23, 30, 0).unwrap());
        assert_eq!(decided.timezone, chrono_tz::America::Toronto);

        let bad_time = Upkeep {
            dream_at: Some("4am".to_owned()),
            ..Upkeep::default()
        };
        assert!(settings(&bad_time).unwrap_err().contains("HH:MM"));
        let bad_zone = Upkeep {
            timezone: Some("Toronto".to_owned()),
            ..Upkeep::default()
        };
        assert!(settings(&bad_zone).unwrap_err().contains("IANA"));
    }

    #[test]
    fn the_upkeep_day_starts_at_the_dream_time_in_the_stores_zone() {
        let toronto = settings(&Upkeep {
            timezone: Some("America/Toronto".to_owned()),
            ..Upkeep::default()
        })
        .expect("they decide");
        // 04:00 in Toronto is 09:00 UTC in winter.
        assert_eq!(
            day_start(&toronto, at("2026-11-23T09:00:00Z")),
            at("2026-11-23T09:00:00Z")
        );
        assert_eq!(
            day_start(&toronto, at("2026-11-23T08:59:59Z")),
            at("2026-11-22T09:00:00Z")
        );
        // And 08:00 UTC in summer.
        assert_eq!(
            day_start(&toronto, at("2026-07-01T12:00:00Z")),
            at("2026-07-01T08:00:00Z")
        );
        // 02:30 does not exist on the day the clocks go forward: the day
        // starts an hour later, at 03:30 local.
        let skipped = settings(&Upkeep {
            dream_at: Some("02:30".to_owned()),
            timezone: Some("America/Toronto".to_owned()),
            ..Upkeep::default()
        })
        .expect("they decide");
        assert_eq!(
            day_start(&skipped, at("2026-03-08T12:00:00Z")),
            at("2026-03-08T07:30:00Z")
        );
    }
}
