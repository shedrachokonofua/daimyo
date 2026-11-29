//! Reconciliation of a standalone `Schedule` resource (§12.6).
//!
//! The CR is the definition. This mirrors it as an agent schedule row
//! (`kind = agent`, `owner = <target agent>`, `source = resource`) and reports
//! whether the resolved operation can fire. A missing or unhealthy target
//! keeps the row and marks it not ready; it is never deleted from here.

use chrono::{DateTime, Utc};
use daimyo_cron::Schedule as Cron;
use daimyo_store::schedules::{NewSchedule, ResourceSchedule};
use daimyo_store::{Store, StoreError};
use daimyo_types::crd::{Condition, Schedule, ScheduleOverlap, ScheduleResourceSpec};
use daimyo_types::ids::OrgName;

use crate::controller::ControllerError;
use crate::resolve::{ResolveError, resolve_endpoint_candidates};
use crate::schedules::{SCHEDULE_INVALID, validate_schedule_resource};

/// A name is already a nested schedule of the target agent.
pub const SCHEDULE_CONFLICT: &str = "ScheduleConflict";
/// The target agent or its operation does not exist.
pub const TARGET_NOT_FOUND: &str = "TargetNotFound";
/// The target revision exists but is not ready to run.
pub const TARGET_NOT_READY: &str = "TargetNotReady";
/// The schedule is mirrored and its target can fire.
pub const SCHEDULE_READY: &str = "ScheduleReady";

/// Validates `schedule`, resolves its target operation, and mirrors the row.
///
/// Conditions are what the caller writes onto the CR. A validation or
/// collision failure disables an already mirrored row so an invalid update
/// cannot keep firing the previous spec. A database failure stays a retryable
/// [`ControllerError`].
pub async fn reconcile_schedule(
    store: &Store,
    org: &OrgName,
    schedule: &Schedule,
    now: DateTime<Utc>,
) -> Result<Vec<Condition>, ControllerError> {
    let mut tx = store.engine_tx().await?;
    daimyo_store::schedules::lock_config(&mut tx, org.as_str()).await?;
    let conditions = reconcile_current_schedule(&mut tx, org, schedule, now, false).await?;
    tx.commit().await.map_err(StoreError::from)?;
    Ok(conditions)
}

/// A live Kubernetes read authorizes replacing a previous CR's UID.
/// For `current_uid`, the caller holds `schedules::lock_config` before reading
/// the live CR and commits only after its UID/resourceVersion status patch.
pub(crate) async fn reconcile_current_schedule(
    tx: &mut sqlx::PgConnection,
    org: &OrgName,
    schedule: &Schedule,
    now: DateTime<Utc>,
    current_uid: bool,
) -> Result<Vec<Condition>, ControllerError> {
    let name = schedule.metadata.name.clone().unwrap_or_default();
    let uid = schedule.metadata.uid.clone().unwrap_or_default();
    if name.is_empty() {
        return Ok(vec![Condition::new(
            "Ready",
            "False",
            SCHEDULE_INVALID,
            "schedule has no name",
        )]);
    }
    if current_uid {
        let previous: Option<String> = sqlx::query_scalar(
            "SELECT resource_uid FROM schedules WHERE org_id = $1 AND name = $2 AND source = 'resource'",
        )
        .bind(org.as_str())
        .bind(&name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(StoreError::from)?;
        if let Some(previous) = previous.filter(|previous| previous != &uid) {
            daimyo_store::schedules::delete_resource(
                &mut *tx,
                org.as_str(),
                &name,
                Some(&previous),
            )
            .await?;
        }
    }
    let problems = validate_schedule_resource(&name, &schedule.spec);
    if !problems.is_empty() {
        disable(&mut *tx, org, &name, &uid).await?;
        return Ok(problems);
    }
    let resolved = resolve_target(&mut *tx, org, &schedule.spec).await?;
    let ready = matches!(resolved, Target::Ready);
    let condition = match &resolved {
        Target::Ready => Condition::new(
            "Ready",
            "True",
            SCHEDULE_READY,
            "the schedule is mirrored and its target can fire",
        ),
        Target::Unavailable { reason, message } => {
            Condition::new("Ready", "False", reason.clone(), message.clone())
        }
    };
    if let Err(error) = mirror(&mut *tx, org, &name, &uid, schedule, now, ready).await {
        if let ControllerError::Store(StoreError::ScheduleConflict { name: collided }) = &error {
            disable(&mut *tx, org, &name, &uid).await?;
            return Ok(vec![Condition::new(
                "Ready",
                "False",
                SCHEDULE_CONFLICT,
                format!("schedule {collided} is already declared on its target"),
            )]);
        }
        return Err(error);
    }
    Ok(vec![condition])
}

/// Why a target cannot fire, or confirmation that it can.
enum Target {
    Ready,
    Unavailable { reason: String, message: String },
}

async fn resolve_target(
    tx: &mut sqlx::PgConnection,
    org: &OrgName,
    spec: &ScheduleResourceSpec,
) -> Result<Target, ControllerError> {
    let agent_name = spec.target.agent.as_str();
    let Some(agent) = daimyo_store::agents::get(&mut *tx, org.as_str(), agent_name).await? else {
        return Ok(Target::Unavailable {
            reason: TARGET_NOT_FOUND.into(),
            message: format!("agent {agent_name} not found"),
        });
    };
    if agent.project != spec.project.as_str() {
        return Ok(Target::Unavailable {
            reason: TARGET_NOT_FOUND.into(),
            message: format!(
                "agent {agent_name} is in project {}, not {}",
                agent.project, spec.project
            ),
        });
    }
    let endpoint = spec.target.endpoint.as_deref().unwrap_or("stable");
    let revisions =
        match resolve_endpoint_candidates(&mut *tx, org.as_str(), agent_name, endpoint).await {
            Ok(revisions) => revisions,
            Err(ResolveError::Store(error)) => return Err(error.into()),
            Err(ResolveError::AgentNotFound { .. } | ResolveError::NotFound { .. }) => {
                return Ok(Target::Unavailable {
                    reason: TARGET_NOT_FOUND.into(),
                    message: format!("endpoint {endpoint} of {agent_name} not found"),
                });
            }
            Err(ResolveError::NotReady { condition, .. }) => {
                let message = condition
                    .map(|reason| reason.message)
                    .unwrap_or_else(|| format!("endpoint {endpoint} of {agent_name} is not ready"));
                return Ok(Target::Unavailable {
                    reason: TARGET_NOT_READY.into(),
                    message,
                });
            }
        };
    for revision in revisions.into_iter().flatten() {
        let Some(row) =
            daimyo_store::revisions::get(&mut *tx, org.as_str(), agent_name, revision.as_str())
                .await?
        else {
            return Ok(Target::Unavailable {
                reason: TARGET_NOT_FOUND.into(),
                message: format!("revision {revision} of {agent_name} not found"),
            });
        };
        if !row.ready || row.retired_at.is_some() {
            return Ok(Target::Unavailable {
                reason: TARGET_NOT_READY.into(),
                message: format!("revision {revision} of {agent_name} is not ready"),
            });
        }
        let operation = spec.target.operation.as_str();
        let served = row
            .compiled
            .get("operations")
            .and_then(|value| value.as_array())
            .is_some_and(|operations| {
                operations.iter().any(|entry| {
                    entry.get("name").and_then(|name| name.as_str()) == Some(operation)
                })
            });
        if !served {
            return Ok(Target::Unavailable {
                reason: TARGET_NOT_FOUND.into(),
                message: format!("operation {operation} is not on revision {revision}"),
            });
        }
    }
    Ok(Target::Ready)
}

async fn mirror(
    tx: &mut sqlx::PgConnection,
    org: &OrgName,
    name: &str,
    uid: &str,
    schedule: &Schedule,
    now: DateTime<Utc>,
    target_ready: bool,
) -> Result<(), ControllerError> {
    let spec = &schedule.spec;
    let timezone = spec.timezone.clone().unwrap_or_else(|| "UTC".into());
    let next = Cron::parse(&spec.cron, &timezone)
        .map_err(|error| ControllerError::PlatformNotReady(error.to_string()))?
        .next_after(now);
    let resource = ResourceSchedule {
        uid: uid.to_owned(),
        project: spec.project.to_string(),
        agent: spec.target.agent.to_string(),
        entry: NewSchedule {
            memory: serde_json::to_value(&spec.memory).expect("memory mounts serialize"),
            name: name.to_owned(),
            cron: spec.cron.clone(),
            timezone,
            input: None,
            operation: Some(spec.target.operation.to_string()),
            endpoint: spec.target.endpoint.clone(),
            overlap: match spec.overlap {
                ScheduleOverlap::Skip => "skip",
                ScheduleOverlap::Allow => "allow",
            }
            .into(),
            jitter_secs: spec.jitter.map_or(0, |value| value.as_secs() as i32),
            next_fire_at: next,
        },
        input: serde_json::Value::Object(spec.input.clone().unwrap_or_default()),
        target_ready,
    };
    daimyo_store::schedules::upsert_resource(tx, org.as_str(), &resource).await?;
    Ok(())
}

/// Stops an already mirrored definition from firing after a bad update.
async fn disable(
    tx: &mut sqlx::PgConnection,
    org: &OrgName,
    name: &str,
    uid: &str,
) -> Result<(), ControllerError> {
    if uid.is_empty() {
        return Ok(());
    }
    daimyo_store::schedules::set_target_ready(tx, org.as_str(), name, uid, false).await?;
    Ok(())
}
