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
use daimyo_types::crd::{
    Condition, Schedule, ScheduleOverlap, ScheduleResourceSpec,
};
use daimyo_types::ids::OrgName;
use rand::rngs::StdRng;
use rand::SeedableRng;

use crate::controller::ControllerError;
use crate::resolve::{ResolveError, resolve_endpoint};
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
    let name = schedule.metadata.name.clone().unwrap_or_default();
    let uid = schedule
        .metadata
        .uid
        .clone()
        .unwrap_or_default();
    if name.is_empty() {
        return Ok(vec![Condition::new(
            "Ready",
            "False",
            SCHEDULE_INVALID,
            "schedule has no name",
        )]);
    }
    let problems = validate_schedule_resource(&name, &schedule.spec);
    if !problems.is_empty() {
        disable(store, org, &name, &uid).await?;
        return Ok(problems);
    }
    let resolved = resolve_target(store, org, &schedule.spec).await?;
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
    if let Err(error) = mirror(store, org, &name, &uid, schedule, now, ready).await {
        if let ControllerError::Store(StoreError::ScheduleConflict { name: collided }) = &error {
            disable(store, org, &name, &uid).await?;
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
    store: &Store,
    org: &OrgName,
    spec: &ScheduleResourceSpec,
) -> Result<Target, ControllerError> {
    let mut tx = store.engine_tx().await?;
    let agent_name = spec.target.agent.as_str();
    let Some(agent) = daimyo_store::agents::get(&mut tx, org.as_str(), agent_name).await? else {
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
    let revision = match resolve_endpoint(
        &mut tx,
        org.as_str(),
        agent_name,
        endpoint,
        &mut StdRng::seed_from_u64(0),
    )
    .await
    {
        Ok(revision) => revision,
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
    let Some(row) =
        daimyo_store::revisions::get(&mut tx, org.as_str(), agent_name, revision.as_str()).await?
    else {
        return Ok(Target::Unavailable {
            reason: TARGET_NOT_FOUND.into(),
            message: format!("revision {} of {agent_name} not found", revision.as_str()),
        });
    };
    if !row.ready || row.retired_at.is_some() {
        return Ok(Target::Unavailable {
            reason: TARGET_NOT_READY.into(),
            message: format!("revision {} of {agent_name} is not ready", revision.as_str()),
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
            message: format!("operation {operation} is not on revision {}", revision.as_str()),
        });
    }
    Ok(Target::Ready)
}

async fn mirror(
    store: &Store,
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
    let mut tx = store.engine_tx().await?;
    daimyo_store::schedules::upsert_resource(&mut tx, org.as_str(), &resource).await?;
    tx.commit()
        .await
        .map_err(daimyo_store::StoreError::from)?;
    Ok(())
}

/// Stops an already mirrored definition from firing after a bad update.
async fn disable(store: &Store, org: &OrgName, name: &str, uid: &str) -> Result<(), ControllerError> {
    if uid.is_empty() {
        return Ok(());
    }
    let mut tx = store.engine_tx().await?;
    daimyo_store::schedules::set_target_ready(&mut tx, org.as_str(), name, uid, false).await?;
    tx.commit()
        .await
        .map_err(daimyo_store::StoreError::from)?;
    Ok(())
}

/// A lifecycle request cannot produce a valid managed CR write.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ScheduleLifecycleError {
    /// The requested definition is invalid.
    #[error("{0}")]
    Invalid(String),
    /// The live object changed or is not owned by this installation.
    #[error("{0}")]
    Conflict(String),
}

/// A requested standalone schedule definition.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateSchedule {
    /// CR name.
    pub name: String,
    /// Target project.
    pub project: String,
    /// Target agent.
    pub agent: String,
    /// Target operation.
    pub operation: String,
    /// Five-field cron.
    pub cron: String,
    /// IANA timezone; UTC when absent.
    pub timezone: Option<String>,
    /// Static JSON input.
    pub input: Option<serde_json::Map<String, serde_json::Value>>,
    /// Overlap behavior.
    pub overlap: ScheduleOverlap,
    /// Maximum fire jitter.
    pub jitter: Option<daimyo_types::crd::Duration>,
}

/// A partial replacement of a managed schedule.
#[derive(Clone, Debug, PartialEq)]
pub struct UpdateSchedule {
    /// Expected live resource version.
    pub resource_version: String,
    /// Fields present in the patch.
    pub change: ScheduleChange,
}

/// Mutable schedule fields.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ScheduleChange {
    /// Replacement cron.
    pub cron: Option<String>,
    /// Replacement timezone.
    pub timezone: Option<String>,
    /// Replacement input; `Some(None)` removes it.
    pub input: Option<Option<serde_json::Map<String, serde_json::Value>>>,
    /// Replacement overlap.
    pub overlap: Option<ScheduleOverlap>,
    /// Replacement jitter.
    pub jitter: Option<Option<daimyo_types::crd::Duration>>,
}

/// Builds and changes standalone schedule CRs. Kubernetes apply remains outside
/// this type so tests can prove the document and concurrency contract directly.
#[derive(Clone, Debug)]
pub struct ScheduleLifecycle {
    instance: String,
}

impl ScheduleLifecycle {
    /// A lifecycle bound to one installation.
    pub fn new(instance: impl Into<String>) -> Self {
        Self { instance: instance.into() }
    }

    /// The create document, rejected before any write when invalid.
    pub fn create(&self, org: &OrgName, request: &CreateSchedule) -> Result<serde_json::Value, ScheduleLifecycleError> {
        let spec = spec_from_create(request)?;
        reject_invalid(&request.name, &spec)?;
        Ok(document(org, &self.instance, &request.name, &spec))
    }

    /// Applies a patch to the live CR. A mismatched version is a conflict and
    /// a GitOps-owned CR cannot be changed.
    pub fn update(
        &self,
        live: &serde_json::Value,
        request: &UpdateSchedule,
    ) -> Result<serde_json::Value, ScheduleLifecycleError> {
        ensure_managed(live, &self.instance)?;
        if live["metadata"]["resourceVersion"].as_str() != Some(request.resource_version.as_str()) {
            return Err(ScheduleLifecycleError::Conflict("resource version changed".into()));
        }
        let mut spec: ScheduleResourceSpec = serde_json::from_value(live["spec"].clone())
            .map_err(|error| ScheduleLifecycleError::Invalid(error.to_string()))?;
        request.change.apply(&mut spec);
        reject_invalid(&live["metadata"]["name"].as_str().unwrap_or_default(), &spec)?;
        let mut document = live.clone();
        document["spec"] = serde_json::to_value(spec).expect("validated spec serializes");
        Ok(document)
    }

    /// Checks that a delete addresses the exact live managed object.
    pub fn delete(
        &self,
        live: &serde_json::Value,
        uid: &str,
        resource_version: &str,
    ) -> Result<(), ScheduleLifecycleError> {
        ensure_managed(live, &self.instance)?;
        if live["metadata"]["uid"].as_str() != Some(uid)
            || live["metadata"]["resourceVersion"].as_str() != Some(resource_version)
        {
            return Err(ScheduleLifecycleError::Conflict("live object changed".into()));
        }
        Ok(())
    }
}

impl ScheduleChange {
    fn apply(&self, spec: &mut ScheduleResourceSpec) {
        if let Some(cron) = &self.cron { spec.cron.clone_from(cron); }
        if let Some(timezone) = &self.timezone { spec.timezone = Some(timezone.clone()); }
        if let Some(input) = &self.input { spec.input.clone_from(input); }
        if let Some(overlap) = self.overlap { spec.overlap = overlap; }
        if let Some(jitter) = &self.jitter { spec.jitter.clone_from(jitter); }
    }
}

fn spec_from_create(request: &CreateSchedule) -> Result<ScheduleResourceSpec, ScheduleLifecycleError> {
    Ok(ScheduleResourceSpec {
        project: request.project.parse().map_err(|error: daimyo_types::ids::IdError| ScheduleLifecycleError::Invalid(error.to_string()))?,
        target: daimyo_types::crd::ScheduleTargetSpec {
            agent: request.agent.parse().map_err(|error: daimyo_types::ids::IdError| ScheduleLifecycleError::Invalid(error.to_string()))?,
            operation: request.operation.parse().map_err(|error: daimyo_types::ids::IdError| ScheduleLifecycleError::Invalid(error.to_string()))?,
            endpoint: None,
        },
        cron: request.cron.clone(),
        timezone: request.timezone.clone(),
        input: request.input.clone(),
        overlap: request.overlap,
        jitter: request.jitter,
    })
}

fn document(org: &OrgName, instance: &str, name: &str, spec: &ScheduleResourceSpec) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "daimyo.shdr.ch/v1alpha1",
        "kind": "Schedule",
        "metadata": {
            "name": name,
            "namespace": daimyo_types::crd::config_namespace(org),
            "labels": {
                "daimyo.shdr.ch/org": org.as_str(),
                "daimyo.shdr.ch/project": spec.project.as_str(),
                "daimyo.shdr.ch/managed-by": "api",
                "daimyo.shdr.ch/instance": instance
            }
        },
        "spec": spec
    })
}

fn ensure_managed(live: &serde_json::Value, instance: &str) -> Result<(), ScheduleLifecycleError> {
    let labels = &live["metadata"]["labels"];
    if labels["daimyo.shdr.ch/managed-by"].as_str() != Some("api")
        || labels["daimyo.shdr.ch/instance"].as_str() != Some(instance)
    {
        return Err(ScheduleLifecycleError::Conflict("schedule is not managed by this installation".into()));
    }
    Ok(())
}

fn reject_invalid(name: &str, spec: &ScheduleResourceSpec) -> Result<(), ScheduleLifecycleError> {
    let conditions = validate_schedule_resource(name, spec);
    if conditions.iter().any(|condition| condition.status == "False") {
        return Err(ScheduleLifecycleError::Invalid(conditions[0].message.clone()));
    }
    Ok(())
}
