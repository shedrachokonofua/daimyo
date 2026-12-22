//! TTL clamping (S2): the granted TTL is the smallest bound that applies.

use chrono::{DateTime, TimeDelta, Utc};
use daimyo_types::principal::Principal;

/// Clamps `requested` for a principal creating a sandbox of `class`.
///
/// The class default fills in an absent request; the class maximum and the §17
/// ceiling of 24 h (whatever the class says) cap it. For a workload owner the
/// TTL is capped at the time left until the owner's deadline plus the cancel
/// grace (§8.5): the deadline cancels the task first, and the agent gets the
/// grace to end, so the sandbox must outlive the deadline by exactly that
/// much. A task's deadline is its row's; a session's is the session's
/// `expires_at`. The owner's own deadline must still lie ahead; `None` means
/// it has no time left, so no sandbox can be created for it.
pub fn clamp_ttl(
    requested: Option<chrono::TimeDelta>,
    class: &daimyo_types::crd::SandboxClassSpec,
    principal: &Principal,
    now: DateTime<Utc>,
    owner_deadline: Option<DateTime<Utc>>,
) -> Option<TimeDelta> {
    let wanted = requested.unwrap_or_else(|| class.default_ttl.to_time_delta());
    let ceiling = TimeDelta::seconds(daimyo_types::crd::SANDBOX_TTL_MAX_SECS as i64);
    let mut ttl = wanted.min(class.max_ttl.to_time_delta()).min(ceiling);
    if let Principal::Workload { .. } = principal {
        let deadline = owner_deadline?;
        let remaining = deadline - now;
        if remaining <= TimeDelta::zero() {
            return None;
        }
        let grace = TimeDelta::from_std(daimyo_types::task::CANCEL_GRACE)
            .expect("the cancel grace fits a TimeDelta");
        ttl = ttl.min(remaining + grace);
    }
    Some(ttl)
}

/// Clamps a requested exec timeout: the default when absent, at most the
/// sandbox's remaining TTL (S3: "Default exec timeout 600 s, max = sandbox
/// remaining TTL").
pub fn clamp_exec_timeout(
    requested: Option<std::time::Duration>,
    now: DateTime<Utc>,
    expires_at: DateTime<Utc>,
) -> Option<std::time::Duration> {
    let remaining = expires_at - now;
    if remaining <= TimeDelta::zero() {
        return None;
    }
    let cap = chrono::TimeDelta::from_std(std::time::Duration::from_secs(
        remaining.num_seconds().max(0) as u64,
    ))
    .unwrap_or(TimeDelta::MAX);
    Some(
        requested
            .unwrap_or(crate::DEFAULT_EXEC_TIMEOUT)
            .min(cap.to_std().unwrap_or(crate::DEFAULT_EXEC_TIMEOUT)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::crd::{Duration as CrdDuration, Resources, SandboxClassSpec};
    use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, TaskId};
    use daimyo_types::workload::Workload;

    fn class() -> SandboxClassSpec {
        SandboxClassSpec {
            egress: Vec::new(),
            image: Some("registry.example/shell@sha256:abc".to_owned()),
            image_repository: None,
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "1Gi".to_owned(),
                workspace: "2Gi".to_owned(),
                requests: None,
            },
            default_ttl: CrdDuration::parse("1h").unwrap(),
            max_ttl: CrdDuration::parse("24h").unwrap(),
            env: std::collections::BTreeMap::new(),
            nix: false,
            runtime_class_name: None,
            swarm: None,
        }
    }

    fn task_principal() -> Principal {
        Principal::Workload {
            trust: Default::default(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("siege").unwrap(),
            agent: AgentName::new("siege").unwrap(),
            workload: Workload::Task(TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap()),
            revision: RevisionId::new("r-1").unwrap(),
            act: None,
            swarm: None,
        }
    }

    fn user() -> Principal {
        Principal::User {
            org: OrgName::new("seven30").unwrap(),
            id: "shdrch".to_owned(),
            groups: vec![],
        }
    }

    #[test]
    fn an_absent_request_uses_the_class_default() {
        let ttl = clamp_ttl(None, &class(), &user(), Utc::now(), None).expect("ttl");
        assert_eq!(ttl, TimeDelta::hours(1));
    }

    #[test]
    fn a_long_request_is_capped_by_the_class_maximum() {
        let ttl = clamp_ttl(
            Some(TimeDelta::hours(48)),
            &class(),
            &user(),
            Utc::now(),
            None,
        )
        .expect("ttl");
        assert_eq!(ttl, TimeDelta::hours(24));
    }

    /// A class whose `maxTtl` exceeds §17 (one mirrored before validation, or
    /// a request past it) still yields at most 24 h.
    #[test]
    fn the_ttl_never_exceeds_the_24h_ceiling() {
        let mut lax = class();
        lax.max_ttl = CrdDuration::parse("48h").unwrap();
        lax.default_ttl = CrdDuration::parse("30h").unwrap();
        let ttl =
            clamp_ttl(Some(TimeDelta::hours(30)), &lax, &user(), Utc::now(), None).expect("ttl");
        assert_eq!(ttl, TimeDelta::hours(24));
        let ttl = clamp_ttl(None, &lax, &user(), Utc::now(), None).expect("ttl");
        assert_eq!(ttl, TimeDelta::hours(24));
    }

    #[test]
    fn a_task_owner_is_capped_by_its_deadline_plus_the_cancel_grace() {
        let now = Utc::now();
        let ttl = clamp_ttl(
            Some(TimeDelta::hours(48)),
            &class(),
            &task_principal(),
            now,
            Some(now + TimeDelta::minutes(30)),
        )
        .expect("ttl");
        // The engine's deadline cancels the task first; the agent then has the
        // grace to end, so the sandbox must not expire before that does.
        assert_eq!(
            ttl,
            TimeDelta::minutes(30) + TimeDelta::from_std(daimyo_types::task::CANCEL_GRACE).unwrap()
        );
        assert!(ttl > TimeDelta::minutes(30));
    }

    #[test]
    fn a_task_owner_with_no_time_left_gets_nothing() {
        let now = Utc::now();
        assert!(
            clamp_ttl(
                Some(TimeDelta::hours(1)),
                &class(),
                &task_principal(),
                now,
                Some(now - TimeDelta::seconds(1))
            )
            .is_none()
        );
    }

    #[test]
    fn exec_timeout_is_capped_by_the_remaining_ttl() {
        let now = Utc::now();
        let timeout = clamp_exec_timeout(None, now, now + TimeDelta::seconds(30)).expect("timeout");
        assert_eq!(timeout, std::time::Duration::from_secs(30));

        let timeout = clamp_exec_timeout(
            Some(std::time::Duration::from_secs(5)),
            now,
            now + TimeDelta::seconds(30),
        )
        .expect("timeout");
        assert_eq!(timeout, std::time::Duration::from_secs(5));

        assert!(clamp_exec_timeout(None, now, now - TimeDelta::seconds(1)).is_none());
    }

    /// A caller may ask for longer than the default (a goal acceptance that
    /// builds everything); it was silently cut to 600 s.
    #[test]
    fn a_long_exec_timeout_is_kept_up_to_the_remaining_ttl() {
        let now = Utc::now();
        let timeout = clamp_exec_timeout(
            Some(std::time::Duration::from_secs(3600)),
            now,
            now + TimeDelta::hours(2),
        )
        .expect("timeout");
        assert_eq!(timeout, std::time::Duration::from_secs(3600));
        let timeout = clamp_exec_timeout(None, now, now + TimeDelta::hours(2)).expect("timeout");
        assert_eq!(timeout, crate::DEFAULT_EXEC_TIMEOUT);
    }
}
