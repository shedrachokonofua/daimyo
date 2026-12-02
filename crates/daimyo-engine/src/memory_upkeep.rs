//! Memory upkeep: what the engine does to keep a store with nobody asking
//! (§11c.3).
//!
//! An agent gets upkeep by mounting a store. One loop under
//! [`LockKey::MemoryUpkeep`] looks at every store and starts what is due, so
//! no application has to schedule anything.
//!
//! Two things are due. The daily dream: each namespace that has had a
//! conversation since its last applied dream is dreamed once per upkeep day,
//! which starts at the store's `dreamAt` in its `timezone`. And the
//! observation: a namespace whose conversations have been quiet for
//! `observeAfterMinutes` and that has one newer than its last applied run is
//! observed, so what was said reaches its journal the same day. A person's
//! namespace is run as that person, the shared one as the service principal
//! [`UPKEEP_SERVICE`], and the candidate set is applied when it is recorded;
//! the run records the versions it wrote, so it can be reverted.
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
use crate::memory_dream::{UPKEEP_SERVICE, mounts_of, observe, start};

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
    /// Whether quiet conversations are observed.
    pub observe: bool,
    /// How long a namespace's conversations have to be quiet first.
    pub observe_after: ChronoDuration,
}

/// Decides every field of `upkeep`: what it sets, and the built-in default
/// for the rest (dream on, at 04:00 UTC; observe as dream, after 10 quiet
/// minutes).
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
    let dream = upkeep.dream.unwrap_or(true);
    if let Some(instructions) = upkeep.instructions.as_deref()
        && instructions.len() > daimyo_types::memory::MAX_INSTRUCTIONS_BYTES
    {
        return Err(format!(
            "upkeep instructions are at most {} bytes",
            daimyo_types::memory::MAX_INSTRUCTIONS_BYTES
        ));
    }
    Ok(Settings {
        dream,
        dream_at,
        timezone,
        observe: upkeep.observe.unwrap_or(dream),
        observe_after: ChronoDuration::minutes(i64::from(
            upkeep.observe_after_minutes.unwrap_or(10),
        )),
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

/// Starts what is due at `now` for every namespace, one round: its daily
/// dream, or else an observation of its quiet conversations. Returns how
/// many runs it started.
///
/// A dream needs the built-in dreamer configured and an observation the
/// built-in observer; with neither nothing is due. A store or namespace that
/// fails is logged and left for the next round.
pub async fn dream_due(deps: &EngineDeps, now: DateTime<Utc>) -> u64 {
    let dreamer = crate::admission::dreamer_config(&deps.cfg).is_ok();
    let observer = crate::admission::observer_config(&deps.cfg).is_ok();
    if !dreamer && !observer {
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
        match dream_store(deps, &org, &store, now, dreamer, observer).await {
            Ok(count) => started += count,
            Err(problem) => {
                let error = problem.detail.clone().unwrap_or_default();
                warn!(org, store = %store.name, error, "memory upkeep skipped a store");
            }
        }
    }
    started
}

/// Starts the runs of one store that are due at `now`. `dreamer` and
/// `observer` say which built-in agents the server has configured.
async fn dream_store(
    deps: &EngineDeps,
    org_id: &str,
    store: &rows::StoreRow,
    now: DateTime<Utc>,
    dreamer: bool,
    observer: bool,
) -> Result<u64, Problem> {
    let org = OrgName::new(org_id).map_err(|err| invalid(err.to_string()))?;
    let own: Upkeep = serde_json::from_value(store.upkeep.clone())
        .map_err(|err| invalid(format!("the store's upkeep settings do not read: {err}")))?;
    let settings = settings(&own.over(&deps.cfg.memory_upkeep)).map_err(invalid)?;
    let dream = settings.dream && dreamer;
    let observation = settings.observe && observer;
    if !dream && !observation {
        return Ok(0);
    }
    // A store is one memory (SPEC-0004): its conversations are those of the
    // workloads that hold it, and it is dreamed as its owner, or as the
    // upkeep service when it is shared.
    let mounted = mounts_of(deps, &org, store).await?;
    let last = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        rows::store_conversation_end(
            &mut tx,
            org_id,
            &store.project,
            &store.name,
            &mounted.agents,
            now - ChronoDuration::days(LOOKBACK_DAYS),
        )
        .await
        .map_err(unavailable)?
    };
    // (namespace, who dreams it, when its last conversation ended).
    let mut namespaces: Vec<(String, Principal, DateTime<Utc>)> = Vec::new();
    if let Some(last) = last {
        if store.owner.is_empty() {
            namespaces.push((
                String::new(),
                Principal::Service {
                    org: org.clone(),
                    id: UPKEEP_SERVICE.to_owned(),
                },
                last,
            ));
        } else if !store.owner.contains(':') {
            // A machine's own store is not dreamed yet: only people's. A
            // service's person is its id, which carries a `kind:` prefix.
            namespaces.push((
                String::new(),
                Principal::User {
                    org: org.clone(),
                    id: store.owner.clone(),
                    groups: Vec::new(),
                },
                last,
            ));
        }
    }
    let day = day_start(&settings, now);
    let mut started = 0;
    for (namespace, principal, last) in namespaces {
        let user: Option<&str> = None;
        let dream_since = if dream {
            due_since(deps, org_id, &store.name, &namespace, day, last, now).await?
        } else {
            Due::No
        };
        if let Due::Since(since) = dream_since {
            match start(deps, &principal, &store.name, user, since, None, true, None).await {
                Ok(dream) => {
                    info!(org = org_id, store = %store.name, namespace, dream = %dream.id, "memory upkeep started a dream");
                    started += 1;
                }
                Err(problem) => {
                    let error = problem.detail.clone().unwrap_or_default();
                    warn!(org = org_id, store = %store.name, namespace, error, "memory upkeep could not start a dream");
                }
            }
            // The dream reads the same conversations, so nothing is left to
            // observe this round.
            continue;
        }
        if !observation {
            continue;
        }
        let since = match observation_due(
            deps,
            org_id,
            &store.name,
            &namespace,
            &settings,
            day,
            last,
            now,
        )
        .await?
        {
            Due::No => continue,
            Due::Since(since) => since,
        };
        match observe(deps, &principal, &store.name, user, since, true).await {
            Ok(observation) => {
                info!(org = org_id, store = %store.name, namespace, observation = %observation.id, "memory upkeep started an observation");
                started += 1;
            }
            Err(problem) => {
                let error = problem.detail.clone().unwrap_or_default();
                warn!(org = org_id, store = %store.name, namespace, error, "memory upkeep could not start an observation");
            }
        }
    }
    Ok(started)
}

/// Whether a namespace's daily dream, or its observation, is due.
enum Due {
    /// Not now.
    No,
    /// Yes, reading the conversations of this window; `None` reads them all,
    /// for a namespace no dream was applied to yet.
    Since(Option<ChronoDuration>),
}

/// How far back a namespace's first observation reads when no run was ever
/// applied to it: its first dream reads everything, an observation only
/// what is recent.
const FIRST_OBSERVATION_HOURS: i64 = 24;

/// Whether the run still holds its namespace: it has not finished.
fn open(state: &str) -> bool {
    matches!(state, "pending" | "running" | "checking" | "applying")
}

/// Decides whether the namespace is due at `now`, in the upkeep day that
/// started at `day`, given that its last conversation ended at `last`.
///
/// One dream per day: any dream of the day that did not fail settles it,
/// whoever started it. A failed one is tried again after a wait, a few times.
/// A dream or observation that is still to finish holds the next one back,
/// so two never write one namespace at once. Nothing is due when no
/// conversation ended after the last applied dream started. Observations do
/// not settle the day: the dream reads the day's conversations again and
/// files what they noted.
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
    if recent.iter().any(|run| open(&run.state)) {
        return Ok(Due::No);
    }
    let today: Vec<_> = recent
        .into_iter()
        .filter(|run| run.kind == "dream" && run.created_at >= day)
        .collect();
    if today.iter().any(|run| run.state != "failed") {
        return Ok(Due::No);
    }
    if today.len() >= MAX_FAILED_PER_DAY {
        return Ok(Due::No);
    }
    if let Some(failed) = today.first()
        && now - failed.created_at < ChronoDuration::minutes(RETRY_FAILED_AFTER_MINUTES)
    {
        return Ok(Due::No);
    }
    let applied = rows::last_applied_dream(&mut tx, org, store, namespace, Some("dream"))
        .await
        .map_err(unavailable)?;
    match applied {
        Some(applied) if last <= applied => Ok(Due::No),
        Some(applied) => Ok(Due::Since(Some(now - applied))),
        None => Ok(Due::Since(None)),
    }
}

/// Decides whether the namespace is to be observed at `now`, given that its
/// last conversation ended at `last`.
///
/// It is when that conversation has been quiet for the store's
/// `observeAfterMinutes`, ended after the last applied run of either kind
/// started (that run read everything before it), and no run is open. A
/// failed observation is tried again after a wait, a few times in the upkeep
/// day that started at `day`; what it missed the daily dream still reads.
#[allow(clippy::too_many_arguments)]
async fn observation_due(
    deps: &EngineDeps,
    org: &str,
    store: &str,
    namespace: &str,
    settings: &Settings,
    day: DateTime<Utc>,
    last: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<Due, Problem> {
    if now - last < settings.observe_after {
        return Ok(Due::No);
    }
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let recent = rows::dreams_since(
        &mut tx,
        org,
        store,
        namespace,
        day - ChronoDuration::days(OPEN_HOLDS_DAYS),
    )
    .await
    .map_err(unavailable)?;
    if recent.iter().any(|run| open(&run.state)) {
        return Ok(Due::No);
    }
    let failed: Vec<_> = recent
        .iter()
        .filter(|run| run.kind == "observation" && run.state == "failed" && run.created_at >= day)
        .collect();
    if failed.len() >= MAX_FAILED_PER_DAY {
        return Ok(Due::No);
    }
    if let Some(newest) = failed.first()
        && now - newest.created_at < ChronoDuration::minutes(RETRY_FAILED_AFTER_MINUTES)
    {
        return Ok(Due::No);
    }
    let applied = rows::last_applied_dream(&mut tx, org, store, namespace, None)
        .await
        .map_err(unavailable)?;
    match applied {
        Some(applied) if last <= applied => Ok(Due::No),
        Some(applied) => Ok(Due::Since(Some(now - applied))),
        None => Ok(Due::Since(Some(ChronoDuration::hours(
            FIRST_OBSERVATION_HOURS,
        )))),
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
        assert!(decided.observe);
        assert_eq!(decided.observe_after, ChronoDuration::minutes(10));

        let store = Upkeep {
            dream_at: Some("23:30".to_owned()),
            ..Upkeep::default()
        };
        let server = Upkeep {
            dream: Some(false),
            dream_at: Some("02:00".to_owned()),
            timezone: Some("America/Toronto".to_owned()),
            ..Upkeep::default()
        };
        // The store's own field wins; the server's fill the rest.
        let decided = settings(&store.over(&server)).expect("they decide");
        assert!(!decided.dream);
        assert_eq!(
            decided.dream_at,
            NaiveTime::from_hms_opt(23, 30, 0).unwrap()
        );
        assert_eq!(decided.timezone, chrono_tz::America::Toronto);
        // A store that is not dreamed is not observed either, unless it
        // asks to be.
        assert!(!decided.observe);
        let asked = Upkeep {
            observe: Some(true),
            observe_after_minutes: Some(3),
            ..Upkeep::default()
        };
        let decided = settings(&asked.over(&server)).expect("they decide");
        assert!(!decided.dream);
        assert!(decided.observe);
        assert_eq!(decided.observe_after, ChronoDuration::minutes(3));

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
