//! Validation and mirroring of `schedules` (§12.6).
//!
//! A schedule that does not parse, names an unknown timezone, or exceeds the
//! jitter bound keeps its owner `Ready=False` with reason `ScheduleInvalid`.
//! The controller mirrors the entries that pass into the `schedules` table.
use chrono::{DateTime, Utc};
use daimyo_cron::{CronError, MAX_JITTER_SECS, Schedule as Cron};
use daimyo_store::schedules::NewSchedule;
use daimyo_types::crd::{Condition, ScheduleOverlap, ScheduleResourceSpec, ScheduleSpec};
use daimyo_types::ids::is_dns_label;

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
        memory: serde_json::to_value(&spec.memory).expect("memory mounts serialize"),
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
        if !is_dns_label(&spec.name) {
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

/// The `Ready=False` conditions for one standalone [`Schedule`] resource.
///
/// Static JSON input is data, not CEL, so it is not compiled. Endpoint, when
/// present, must be a DNS label; empty target identifiers are already rejected
/// by [`AgentName`] and [`OperationName`].
pub fn validate_schedule_resource(name: &str, spec: &ScheduleResourceSpec) -> Vec<Condition> {
    let nested = ScheduleSpec {
        memory: Vec::new(),
        name: name.to_owned(),
        cron: spec.cron.clone(),
        timezone: spec.timezone.clone(),
        input: None,
        operation: Some(spec.target.operation.clone()),
        endpoint: spec.target.endpoint.clone(),
        overlap: spec.overlap,
        jitter: spec.jitter,
        session: None,
        swarm: None,
        policy: None,
    };
    let mut result = conditions(&[nested], true);
    if spec
        .target
        .endpoint
        .as_deref()
        .is_some_and(|endpoint| !is_dns_label(endpoint))
    {
        result.push(Condition::new(
            "Ready",
            "False",
            SCHEDULE_INVALID,
            "target.endpoint is not a DNS label",
        ));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::crd::ScheduleTargetSpec;
    use daimyo_types::ids::{AgentName, OperationName, ProjectName};

    fn resource(cron: &str) -> ScheduleResourceSpec {
        ScheduleResourceSpec {
            memory: Vec::new(),
            project: ProjectName::new("personal").unwrap(),
            target: ScheduleTargetSpec {
                agent: AgentName::new("echo").unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
            },
            cron: cron.to_owned(),
            timezone: None,
            input: None,
            overlap: ScheduleOverlap::Skip,
            jitter: None,
        }
    }

    #[test]
    fn resource_accepts_every_minute_toronto_and_one_hour_jitter() {
        assert!(validate_schedule_resource("hourly", &resource("* * * * *")).is_empty());
        let mut toronto = resource("0 * * * *");
        toronto.timezone = Some("America/Toronto".to_owned());
        assert!(validate_schedule_resource("hourly", &toronto).is_empty());
        let mut bounded = resource("0 * * * *");
        bounded.jitter = Some(daimyo_types::crd::Duration::parse("3600s").unwrap());
        assert!(validate_schedule_resource("hourly", &bounded).is_empty());
    }

    #[test]
    fn omitted_timezone_is_utc_and_bad_cron_timezone_or_jitter_fail() {
        let spec = resource("0 * * * *");
        assert_eq!(spec.timezone, None);
        assert!(!validate_schedule_resource("hourly", &resource("not cron")).is_empty());
        let mut zone = resource("0 * * * *");
        zone.timezone = Some("Not/AZone".to_owned());
        assert!(!validate_schedule_resource("hourly", &zone).is_empty());
        let mut jitter = resource("0 * * * *");
        jitter.jitter = Some(daimyo_types::crd::Duration::parse("3601s").unwrap());
        assert!(
            validate_schedule_resource("hourly", &jitter)
                .iter()
                .any(|condition| condition.message.contains("jitter"))
        );
    }

    #[test]
    fn nested_duplicate_names_stay_rejected_and_static_cel_text_is_data() {
        let first = ScheduleSpec {
            memory: Vec::new(),
            name: "hourly".into(),
            cron: "0 * * * *".into(),
            timezone: None,
            input: None,
            operation: Some(OperationName::new("say").unwrap()),
            endpoint: None,
            overlap: ScheduleOverlap::Skip,
            jitter: None,
            session: None,
            swarm: None,
            policy: None,
        };
        let mut second = first.clone();
        assert!(
            conditions(&[first, second.clone()], true)
                .iter()
                .any(|condition| condition.message.contains("duplicated"))
        );
        second.name = "nightly".into();
        second.input = Some("this is not cel !!!".into());
        assert!(conditions(&[second], true).is_empty());
        let mut resource = resource("0 * * * *");
        resource.input = Some(
            serde_json::json!({"message": "this is not cel !!!"})
                .as_object()
                .unwrap()
                .clone(),
        );
        assert!(validate_schedule_resource("hourly", &resource).is_empty());
    }

    #[test]
    fn endpoint_must_be_a_dns_label() {
        let mut spec = resource("0 * * * *");
        spec.target.endpoint = Some("stable".into());
        assert!(validate_schedule_resource("hourly", &spec).is_empty());
        spec.target.endpoint = Some("Not_A_Label".into());
        assert!(
            validate_schedule_resource("hourly", &spec)
                .iter()
                .any(|condition| condition.message.contains("DNS label"))
        );
    }
}
