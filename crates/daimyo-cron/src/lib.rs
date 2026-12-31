//! 5-field cron scheduling in IANA timezones (§12.6).
//!
//! A slot is one minute a cron expression matches. [`Schedule::next_after`]
//! walks the expression in the schedule's timezone, so a DST fall-back fires
//! the repeated hour twice and a spring-forward skips the missing one.
//! [`Schedule::due_slot`] keeps only the most recent slot an outage missed.
#![warn(missing_docs)]

use std::str::FromStr;

use chrono::{DateTime, Duration, Utc};
use chrono_tz::Tz;

/// The longest delay a schedule may add to a slot (§12.6).
pub const MAX_JITTER_SECS: u64 = 3600;

/// Why a schedule declaration cannot be scheduled.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CronError {
    /// The cron expression is not a valid 5-field expression.
    #[error("cron expression {expr:?} is invalid: {detail}")]
    Cron {
        /// The expression.
        expr: String,
        /// The parser's reason.
        detail: String,
    },
    /// The timezone is not an IANA name.
    #[error("timezone {0:?} is not an IANA timezone")]
    Timezone(String),
}

/// A parsed schedule: a 5-field cron expression in one timezone.
#[derive(Clone, Debug)]
pub struct Schedule {
    expr: String,
    cron: cron::Schedule,
    timezone: Tz,
}

impl Schedule {
    /// Parses a 5-field cron expression and an IANA timezone.
    ///
    /// The expression is minute, hour, day of month, month, day of week.
    /// Names (`JAN`, `MON`) are rejected: v1 takes numbers only (§12.6).
    ///
    /// # Errors
    ///
    /// Returns [`CronError`] when the expression or the timezone is invalid.
    pub fn parse(expr: &str, timezone: &str) -> Result<Self, CronError> {
        if expr.split_whitespace().count() != 5 || expr.chars().any(|c| c.is_ascii_alphabetic()) {
            return Err(CronError::Cron {
                expr: expr.to_owned(),
                detail: "expected 5 numeric fields: minute hour day-of-month month day-of-week"
                    .to_owned(),
            });
        }
        // The parser takes a seconds field; a schedule fires at second 0.
        let cron = format!("0 {expr}")
            .parse::<cron::Schedule>()
            .map_err(|err| CronError::Cron {
                expr: expr.to_owned(),
                detail: err.to_string(),
            })?;
        let timezone =
            Tz::from_str(timezone).map_err(|_| CronError::Timezone(timezone.to_owned()))?;
        Ok(Self {
            expr: expr.to_owned(),
            cron,
            timezone,
        })
    }

    /// The cron expression this schedule was parsed from.
    pub fn expr(&self) -> &str {
        &self.expr
    }

    /// The IANA timezone this schedule is evaluated in.
    pub fn timezone(&self) -> Tz {
        self.timezone
    }

    /// The earliest slot strictly after `instant`, as UTC.
    ///
    /// Slots are the minutes the expression matches in the schedule's
    /// timezone. A minute that does not exist (a spring-forward gap) is
    /// skipped. A minute that exists twice (a fall-back) matches once, at
    /// the earlier offset.
    pub fn next_after(&self, instant: DateTime<Utc>) -> DateTime<Utc> {
        let local = instant.with_timezone(&self.timezone);
        self.cron
            .after(&local)
            .next()
            .map(|slot| slot.with_timezone(&Utc))
            .unwrap_or_else(|| instant + Duration::days(366))
    }

    /// The most recent slot at or before `now` that is still due, if one is.
    ///
    /// `last_slot` is the slot most recently taken (`None` before the first
    /// fire). When several slots passed since then, only the newest is
    /// returned and [`Due::skipped`] counts the rest (§12.6). With `None`,
    /// [`Due::skipped`] is 0: the caller counts from the schedule's
    /// `next_fire_at` with [`Schedule::slots_in`].
    pub fn due_slot(&self, now: DateTime<Utc>, last_slot: Option<DateTime<Utc>>) -> Option<Due> {
        let slot = self.latest_at_or_before(now)?;
        if last_slot.is_some_and(|taken| slot <= taken) {
            return None;
        }
        let skipped = match last_slot {
            Some(taken) => self.count_between(taken, slot),
            None => 0,
        };
        Some(Due { slot, skipped })
    }

    /// The newest slot at or before `instant`.
    fn latest_at_or_before(&self, instant: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let local = instant.with_timezone(&self.timezone);
        // `after` is exclusive, so the search starts just before the minute
        // `instant` falls in and keeps the last match that is not past it.
        let origin = local - Duration::days(366);
        let mut latest = None;
        for slot in self.cron.after(&origin) {
            let utc = slot.with_timezone(&Utc);
            if utc > instant {
                break;
            }
            latest = Some(utc);
        }
        latest
    }

    /// How many slots lie strictly between `start` and `end`.
    fn count_between(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> u64 {
        let mut count = 0;
        let mut cursor = start;
        loop {
            let slot = self.next_after(cursor);
            if slot >= end {
                return count;
            }
            count += 1;
            cursor = slot;
        }
    }

    /// How many slots lie in `[start, end)`: `start` itself counts when it is
    /// a slot.
    ///
    /// The loop uses this for a schedule that has never fired, whose first
    /// owed slot is its `next_fire_at` (§12.6).
    pub fn slots_in(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> u64 {
        let mut count = self.count_between(start, end);
        if start < end && self.latest_at_or_before(start) == Some(start) {
            count += 1;
        }
        count
    }
}

/// A slot the loop should fire, and how many older slots it replaces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Due {
    /// The slot to fire.
    pub slot: DateTime<Utc>,
    /// Slots between the last taken one and this one, which never fire.
    pub skipped: u64,
}

/// The slot key: UTC `YYYYMMDDTHHMMSSZ`, which sorts chronologically (§12.6).
pub fn slot_key(slot: DateTime<Utc>) -> String {
    slot.format("%Y%m%dT%H%M%SZ").to_string()
}

/// Parses a [`slot_key`] back into the slot it names.
pub fn parse_slot_key(key: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_str(&format!("{key}+0000"), "%Y%m%dT%H%M%SZ%z")
        .ok()
        .map(|parsed| parsed.with_timezone(&Utc))
}

/// The deterministic delay of one slot, in `[0, jitter)`.
///
/// Derived from the schedule identity and the slot, so every replica computes
/// the same instant (§12.6).
pub fn jitter_delay(identity: &str, slot: DateTime<Utc>, jitter_secs: u64) -> Duration {
    if jitter_secs == 0 {
        return Duration::zero();
    }
    let mixed = fnv(identity.as_bytes()) ^ fnv(slot_key(slot).as_bytes());
    Duration::seconds((mixed % jitter_secs) as i64)
}

/// Evaluates whether `now` falls within an IANA-timezone active window.
///
/// `days` uses ISO weekday numbering (`1` = Monday .. `7` = Sunday); empty
/// matches every day. When `start == end` the whole day is active; when
/// `start > end` the window spans midnight.
pub fn active_hours_contains(
    timezone: &str,
    days: &[u8],
    start_minutes: u32,
    end_minutes: u32,
    now: DateTime<Utc>,
) -> Result<bool, CronError> {
    use chrono::{Datelike, Timelike};
    let tz: Tz = timezone
        .parse()
        .map_err(|_| CronError::Timezone(timezone.to_owned()))?;
    let local = now.with_timezone(&tz);
    if !days.is_empty() {
        let iso_day = local.weekday().number_from_monday() as u8;
        if !days.contains(&iso_day) {
            return Ok(false);
        }
    }
    let current = local.hour() * 60 + local.minute();
    if start_minutes == end_minutes {
        Ok(true)
    } else if start_minutes < end_minutes {
        Ok(current >= start_minutes && current < end_minutes)
    } else {
        Ok(current >= start_minutes || current < end_minutes)
    }
}

/// Validates that `timezone` is a known IANA timezone.
pub fn validate_timezone(timezone: &str) -> Result<(), CronError> {
    timezone
        .parse::<Tz>()
        .map(|_| ())
        .map_err(|_| CronError::Timezone(timezone.to_owned()))
}

/// A small stable hash, so jitter does not depend on a `HashMap` hasher.
fn fnv(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text)
            .unwrap()
            .with_timezone(&Utc)
    }

    #[test]
    fn active_hours_handles_timezones_days_and_overnight_windows() {
        // 2026-07-06 is Monday; 14:00Z is 10:00 EDT in America/New_York.
        let monday_10am_edt = at("2026-07-06T14:00:00Z");
        assert!(
            active_hours_contains(
                "America/New_York",
                &[1, 2, 3, 4, 5],
                9 * 60,
                17 * 60,
                monday_10am_edt
            )
            .unwrap()
        );
        assert!(
            !active_hours_contains(
                "America/New_York",
                &[6, 7],
                9 * 60,
                17 * 60,
                monday_10am_edt
            )
            .unwrap()
        );
        // Overnight window 22:00..06:00 UTC.
        assert!(
            active_hours_contains("UTC", &[], 22 * 60, 6 * 60, at("2026-07-06T23:30:00Z")).unwrap()
        );
        assert!(
            active_hours_contains("UTC", &[], 22 * 60, 6 * 60, at("2026-07-07T02:00:00Z")).unwrap()
        );
        assert!(
            !active_hours_contains("UTC", &[], 22 * 60, 6 * 60, at("2026-07-06T12:00:00Z"))
                .unwrap()
        );
        assert!(validate_timezone("America/New_York").is_ok());
        assert!(validate_timezone("Not/A_Zone").is_err());
    }

    #[test]
    fn every_minute_advances_one_minute() {
        let schedule = Schedule::parse("* * * * *", "UTC").unwrap();
        assert_eq!(
            schedule.next_after(at("2026-01-01T00:00:30Z")),
            at("2026-01-01T00:01:00Z")
        );
        assert_eq!(
            schedule.next_after(at("2026-01-01T00:01:00Z")),
            at("2026-01-01T00:02:00Z"),
            "the current slot is already taken"
        );
    }

    #[test]
    fn an_hourly_schedule_lands_on_the_hour() {
        let schedule = Schedule::parse("0 * * * *", "UTC").unwrap();
        assert_eq!(
            schedule.next_after(at("2026-06-15T10:05:00Z")),
            at("2026-06-15T11:00:00Z")
        );
    }

    #[test]
    fn a_fixed_hour_moves_with_the_timezone() {
        let schedule = Schedule::parse("30 9 * * *", "Europe/Zurich").unwrap();
        // January is UTC+1, so 09:30 local is 08:30 UTC.
        assert_eq!(
            schedule.next_after(at("2026-01-15T00:00:00Z")),
            at("2026-01-15T08:30:00Z")
        );
        // July is UTC+2, so 09:30 local is 07:30 UTC.
        assert_eq!(
            schedule.next_after(at("2026-07-15T00:00:00Z")),
            at("2026-07-15T07:30:00Z")
        );
    }

    #[test]
    fn spring_forward_skips_the_missing_hour() {
        // Europe/Zurich jumps from 02:00 to 03:00 on 2026-03-29.
        let schedule = Schedule::parse("30 2 * * *", "Europe/Zurich").unwrap();
        let next = schedule.next_after(at("2026-03-28T12:00:00Z"));
        assert_ne!(
            next.format("%Y-%m-%d").to_string(),
            "2026-03-29",
            "02:30 does not exist on the transition day"
        );
        assert_eq!(next, at("2026-03-30T00:30:00Z"));
    }

    #[test]
    fn fall_back_fires_the_repeated_hour_once() {
        // Europe/Zurich repeats 02:00-03:00 on 2026-10-25. The cron
        // walker emits one instant for that civil minute (the earlier
        // offset) and the next match is the following day, so the
        // repeated hour never fires twice.
        let schedule = Schedule::parse("30 2 * * *", "Europe/Zurich").unwrap();
        let first = schedule.next_after(at("2026-10-24T12:00:00Z"));
        let second = schedule.next_after(first);
        assert_eq!(first, at("2026-10-25T00:30:00Z"), "02:30 CEST");
        assert_eq!(second, at("2026-10-26T01:30:00Z"), "02:30 CET the next day");
    }

    #[test]
    fn an_outage_keeps_only_the_newest_missed_slot() {
        let schedule = Schedule::parse("0 * * * *", "UTC").unwrap();
        let due = schedule
            .due_slot(at("2026-01-01T05:10:00Z"), Some(at("2026-01-01T01:00:00Z")))
            .unwrap();
        assert_eq!(due.slot, at("2026-01-01T05:00:00Z"));
        assert_eq!(due.skipped, 3, "02:00, 03:00 and 04:00 never fire");
    }

    #[test]
    fn slots_in_counts_the_first_owed_slot() {
        let schedule = Schedule::parse("0 * * * *", "UTC").unwrap();
        // A schedule that never fired owes its slots from `next_fire_at`.
        assert_eq!(
            schedule.slots_in(at("2026-01-01T01:00:00Z"), at("2026-01-01T05:00:00Z")),
            4,
            "01:00 through 04:00 are dropped; 05:00 fires"
        );
        assert_eq!(
            schedule.slots_in(at("2026-01-01T05:00:00Z"), at("2026-01-01T05:00:00Z")),
            0,
            "the slot being fired is not dropped"
        );
        assert_eq!(
            schedule.slots_in(at("2026-01-01T01:00:30Z"), at("2026-01-01T05:00:00Z")),
            3,
            "a start that is not itself a slot does not count"
        );
    }

    #[test]
    fn a_taken_slot_is_not_due_again() {
        let schedule = Schedule::parse("0 * * * *", "UTC").unwrap();
        assert!(
            schedule
                .due_slot(at("2026-01-01T05:10:00Z"), Some(at("2026-01-01T05:00:00Z")))
                .is_none()
        );
    }

    #[test]
    fn slot_keys_round_trip_and_sort() {
        let slot = at("2026-03-29T01:30:00Z");
        assert_eq!(slot_key(slot), "20260329T013000Z");
        assert_eq!(parse_slot_key(&slot_key(slot)), Some(slot));
        assert!(slot_key(slot) < slot_key(slot + Duration::minutes(1)));
    }

    #[test]
    fn jitter_is_stable_and_bounded() {
        let slot = at("2026-01-01T00:00:00Z");
        let once = jitter_delay("seven30/agent/echo/nightly", slot, 300);
        let twice = jitter_delay("seven30/agent/echo/nightly", slot, 300);
        assert_eq!(once, twice);
        assert!(once.num_seconds() >= 0 && once.num_seconds() < 300);
        assert_eq!(
            jitter_delay("seven30/agent/echo/nightly", slot, 0),
            Duration::zero()
        );
    }

    #[test]
    fn bad_input_is_rejected() {
        assert!(matches!(
            Schedule::parse("61 * * * *", "UTC"),
            Err(CronError::Cron { .. })
        ));
        assert!(matches!(
            Schedule::parse("MON * * * *", "UTC"),
            Err(CronError::Cron { .. })
        ));
        assert!(matches!(
            Schedule::parse("* * * *", "UTC"),
            Err(CronError::Cron { .. })
        ));
        assert!(matches!(
            Schedule::parse("* * * * *", "Mars/Olympus"),
            Err(CronError::Timezone(_))
        ));
    }
}
