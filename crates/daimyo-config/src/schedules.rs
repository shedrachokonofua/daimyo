//! Validation and mirroring of `schedules` (§12.6).
//!
//! A schedule that does not parse, names an unknown timezone, or exceeds the
//! jitter bound keeps its owner `Ready=False` with reason `ScheduleInvalid`.
//! The controller mirrors the entries that pass into the `schedules` table.
use chrono::{DateTime, Utc};
use daimyo_cron::{CronError, MAX_JITTER_SECS, Schedule as Cron};
use daimyo_store::schedules::NewSchedule;
use daimyo_types::crd::{Condition, ScheduleOverlap, ScheduleSpec};

/// Reason of the `Ready=False` condition for a malformed schedule (§12.6).
pub const SCHEDULE_INVALID: &str = "ScheduleInvalid";

/// The `Ready=False` conditions for an owner's schedules.
///
/// An agent schedule must name an operation; a workflow schedule must not.
pub fn conditions(specs: &[ScheduleSpec], agent: bool) -> Vec<Condition> {
    problems(specs, agent)
        .into_iter()
        .map(|message| Condition::new("Ready", "False", SCHEDULE_INVALID, message))
        .collect()
}

/// The store entries of the schedules that parse, each due next after `now`.
pub fn entries(specs: &[ScheduleSpec], now: DateTime<Utc>) -> Vec<NewSchedule> {
    specs
        .iter()
        .filter_map(|spec| entry(spec, now).ok())
        .collect()
}

/// One schedule as a store entry.
fn entry(spec: &ScheduleSpec, now: DateTime<Utc>) -> Result<NewSchedule, CronError> {
    let cron = Cron::parse(&spec.cron, spec.timezone())?;
    Ok(NewSchedule {
        name: spec.name.clone(),
        cron: spec.cron.clone(),
        timezone: spec.timezone().to_owned(),
        input: spec.input.clone(),
        operation: spec.operation.as_ref().map(ToString::to_string),
        endpoint: spec.endpoint.clone(),
        overlap: match spec.overlap {
            ScheduleOverlap::Skip => "skip".to_owned(),
            ScheduleOverlap::Allow => "allow".to_owned(),
        },
        jitter_secs: i32::try_from(spec.jitter.map(|jitter| jitter.as_secs()).unwrap_or(0))
            .unwrap_or(i32::MAX),
        next_fire_at: cron.next_after(now),
    })
}

/// One message per problem in `specs`.
fn problems(specs: &[ScheduleSpec], agent: bool) -> Vec<String> {
    let mut problems = Vec::new();
    let mut seen = Vec::new();
    for spec in specs {
        if !valid_name(&spec.name) {
            problems.push(format!("schedule name {:?} is not a DNS label", spec.name));
        } else if seen.contains(&spec.name.as_str()) {
            problems.push(format!("schedule name {:?} is duplicated", spec.name));
        }
        seen.push(spec.name.as_str());
        if let Err(err) = Cron::parse(&spec.cron, spec.timezone()) {
            problems.push(format!("schedule {}: {err}", spec.name));
        }
        if spec
            .jitter
            .is_some_and(|jitter| jitter.as_secs() > MAX_JITTER_SECS)
        {
            problems.push(format!("schedule {} jitter exceeds 1h", spec.name));
        }
        match (agent, spec.operation.is_some()) {
            (true, false) => problems.push(format!("schedule {} names no operation", spec.name)),
            (false, true) => problems.push(format!(
                "schedule {} names an operation but a workflow has none",
                spec.name
            )),
            _ => {}
        }
    }
    problems
}

/// A schedule name: a DNS label of 1 to 63 characters.
fn valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
        && !name.ends_with('-')
}
