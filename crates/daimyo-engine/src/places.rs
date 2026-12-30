//! Places in the Org's lease groups: what an app asks for by its own key, and
//! the loop that gives free places out (INV-LEASE-8..13,
//! docs/specs/2026-12-23-lease-groups-design.md).

#![allow(clippy::result_large_err)]

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_authz::{Action, AuthzRequest, Resource};
use daimyo_store::lease_groups::{self, Ask, DEFAULT_TTL_SECS, Follows, GroupView, Place, Refusal};
use daimyo_store::log_wake::LogWake;
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::PgConnection;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::EngineDeps;
use crate::session::unavailable;

/// Longest `ttl` of a place that follows nothing.
const MAX_TTL_SECS: i64 = 7 * 24 * 60 * 60;
/// Longest key of a place or of fairness.
const MAX_KEY_LEN: usize = 200;

/// The number of the ask a call is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Numbered {
    /// The place's `number`, as the last answer had it.
    pub number: i64,
}

/// The run or swarm a place lives as long as.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum Followed {
    /// A workflow run, with its continuations.
    Run(String),
    /// A swarm.
    Swarm(String),
}

/// The signal a workflow run gets when the place is granted.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Wake {
    /// The run.
    pub run: String,
    /// The signal's name.
    pub name: String,
}

/// Asks for the place of a key, or changes what was asked. What is absent
/// stays as it is.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PutPlace {
    /// The group; naming another one hands the place over.
    pub group: String,
    /// The number of the ask the caller knows. A handover, and asking again
    /// for a place that rests, need it.
    #[serde(default)]
    pub number: Option<i64>,
    /// 1 goes first, 5 last; 3 when never given.
    #[serde(default)]
    pub priority: Option<i16>,
    /// Shares the places of one priority evenly between keys.
    #[serde(default)]
    pub fairness_key: Option<String>,
    /// When the work began: the order within a fairness key. Now when never
    /// given.
    #[serde(default)]
    pub since: Option<DateTime<Utc>>,
    /// The place ends with this run or swarm. A key that has a place already
    /// changes this with its `number` only.
    #[serde(default)]
    pub follows: Option<Followed>,
    /// Or, following nothing, when nobody asks for this long.
    #[serde(default)]
    pub ttl: Option<daimyo_types::crd::Duration>,
    /// Whom to signal when the place is granted.
    #[serde(default)]
    pub wake: Option<Wake>,
    /// Resumes a resting place in this group through the queue (respecting
    /// `capacity + overflow` and priority order), or registers an untracked
    /// open swarm (`registered`).
    #[serde(default)]
    pub continuing: bool,
}

/// The places apps ask for, and the view of every group.
#[derive(Clone)]
pub struct Places {
    deps: Arc<EngineDeps>,
}

impl Places {
    /// The service over `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self { deps }
    }

    /// Asks for the place of `key`, or changes what was asked. Who may start
    /// swarms in the project may ask for its places; an agent may do neither.
    pub async fn put(
        &self,
        principal: &Principal,
        org: &OrgName,
        project: &ProjectName,
        key: &str,
        req: &PutPlace,
    ) -> Result<Place, Problem> {
        self.may(principal, Action::SwarmCreate, org, project)
            .await?;
        check_key("the key", key)?;
        check_rank(req.priority, req.fairness_key.as_deref())?;
        let ttl = req
            .ttl
            .map(|ttl| i64::try_from(ttl.as_secs()).unwrap_or(i64::MAX));
        if ttl.is_some_and(|secs| !(1..=MAX_TTL_SECS).contains(&secs)) {
            return Err(invalid("ttl must be between 1s and 7d"));
        }
        let follows = match (&req.follows, ttl) {
            (Some(_), Some(_)) => {
                return Err(invalid("a place that follows something has no ttl"));
            }
            (Some(Followed::Run(id)), None) => Some(Follows::Run(id.clone())),
            (Some(Followed::Swarm(id)), None) => Some(Follows::Swarm(id.clone())),
            (None, Some(secs)) => Some(Follows::Asking(secs)),
            (None, None) => None,
        };
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        if let Some(wake) = &req.wake {
            self.may_signal(&mut tx, principal, org, project, &wake.run)
                .await?;
        }
        let place = lease_groups::put(
            &mut tx,
            &Ask {
                org: org.as_str(),
                project: project.as_str(),
                key,
                group: &req.group,
                number: req.number,
                priority: req.priority,
                fairness_key: req.fairness_key.as_deref(),
                since: req.since,
                follows,
                wake: req.wake.as_ref().map(|wake| json!(wake)),
                continuing: req.continuing,
            },
        )
        .await
        .map_err(unavailable)?
        .map_err(refused)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(place)
    }

    /// The place of `key`.
    pub async fn get(
        &self,
        principal: &Principal,
        org: &OrgName,
        project: &ProjectName,
        key: &str,
    ) -> Result<Place, Problem> {
        self.may(principal, Action::SwarmCreate, org, project)
            .await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        lease_groups::place(&mut tx, org.as_str(), project.as_str(), key)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| refused(Refusal::NoPlace))
    }

    /// Gives the place of `key` back for a while.
    pub async fn rest(
        &self,
        principal: &Principal,
        org: &OrgName,
        project: &ProjectName,
        key: &str,
        number: i64,
    ) -> Result<Place, Problem> {
        self.may(principal, Action::SwarmCreate, org, project)
            .await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let place = lease_groups::rest(&mut tx, org.as_str(), project.as_str(), key, number)
            .await
            .map_err(unavailable)?
            .map_err(refused)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(place)
    }

    /// Cancels an ask, or gives the place of `key` back for good.
    pub async fn remove(
        &self,
        principal: &Principal,
        org: &OrgName,
        project: &ProjectName,
        key: &str,
        number: i64,
    ) -> Result<(), Problem> {
        self.may(principal, Action::SwarmCreate, org, project)
            .await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        lease_groups::remove(&mut tx, org.as_str(), project.as_str(), key, number)
            .await
            .map_err(unavailable)?
            .map_err(refused)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(())
    }

    /// The org's groups, with the holders and waiters of the projects whose
    /// swarms the caller may start.
    pub async fn groups(
        &self,
        principal: &Principal,
        org: &OrgName,
    ) -> Result<Vec<GroupView>, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let mut groups = lease_groups::view(&mut tx, org.as_str(), None)
            .await
            .map_err(unavailable)?;
        drop(tx);
        let mut may: std::collections::BTreeMap<String, bool> = Default::default();
        for group in &groups {
            let of_places = group.places.iter().filter_map(|p| p.project.as_ref());
            for project in of_places.chain(&group.spec.projects) {
                if !may.contains_key(project)
                    && let Ok(name) = project.parse::<ProjectName>()
                {
                    let allowed = self.may(principal, Action::SwarmCreate, org, &name).await;
                    match allowed {
                        Err(problem) if problem.kind != ProblemKind::PolicyDenied => {
                            return Err(problem);
                        }
                        allowed => may.insert(project.clone(), allowed.is_ok()),
                    };
                }
            }
        }
        let sees = |project: &str| may.get(project).copied().unwrap_or(false);
        for group in &mut groups {
            let places = &mut group.places;
            places.retain(|place| place.project.as_deref().is_some_and(sees));
        }
        groups.retain(|group| {
            !group.places.is_empty() || group.spec.projects.iter().any(|project| sees(project))
        });
        Ok(groups)
    }

    async fn may(
        &self,
        principal: &Principal,
        action: Action,
        org: &OrgName,
        project: &ProjectName,
    ) -> Result<(), Problem> {
        let resource = Resource::Project {
            org: org.clone(),
            project: project.clone(),
        };
        self.authorize(principal, action, resource).await
    }

    /// Whether the caller may signal `run`, which is one of the project's.
    async fn may_signal(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        org: &OrgName,
        project: &ProjectName,
        run: &str,
    ) -> Result<(), Problem> {
        let row = daimyo_store::workflow_runs::get(conn, run)
            .await
            .map_err(unavailable)?
            .filter(|row| row.org_id == org.as_str() && row.project == project.as_str())
            .ok_or_else(|| refused(Refusal::Over))?;
        let resource = Resource::WorkflowRun {
            org: org.clone(),
            project: project.clone(),
            workflow: row.workflow,
            id: run.to_owned(),
            owner: row.principal,
        };
        self.authorize(principal, Action::WorkflowSignal, resource)
            .await
    }

    async fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: Resource,
    ) -> Result<(), Problem> {
        let authorizer = self.deps.authz.authorizer(principal.org()).await?;
        let decision = authorizer
            .authorize(
                &self.deps.store,
                &AuthzRequest {
                    principal: principal.clone(),
                    action,
                    resource,
                    context: Default::default(),
                },
                None,
            )
            .await
            .map_err(unavailable)?;
        if decision.allowed {
            return Ok(());
        }
        Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("the request is not permitted")
            .with_extra("policies", json!(decision.policy_ids)))
    }
}

fn invalid(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

fn check_key(what: &str, key: &str) -> Result<(), Problem> {
    if key.is_empty() || key.len() > MAX_KEY_LEN || key.chars().any(char::is_control) {
        return Err(invalid(format!(
            "{what} must have 1 to {MAX_KEY_LEN} bytes and no control characters"
        )));
    }
    Ok(())
}

/// Checks a priority and a fairness key a caller sets.
pub(crate) fn check_rank(priority: Option<i16>, key: Option<&str>) -> Result<(), Problem> {
    if priority.is_some_and(|p| !(1..=5).contains(&p)) {
        return Err(invalid("priority goes from 1 (first) to 5 (last)"));
    }
    key.map_or(Ok(()), |key| check_key("fairnessKey", key))
}

/// Validate optional explicit order keys with the same bound as fairness keys.
pub(crate) fn check_order_key(key: Option<&str>) -> Result<(), Problem> {
    key.map_or(Ok(()), |key| check_key("orderKey", key))
}

/// Where the turns of a swarm or task stand in their lease group. What is
/// absent is inherited again.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Rank {
    /// 1 goes first, 5 last.
    #[serde(default)]
    pub priority: Option<i16>,
    /// Shares the places of one priority evenly between keys.
    #[serde(default)]
    pub fairness_key: Option<String>,
    /// Ascending byte order within a priority before fairness. Actual wait time still counts toward promotion.
    #[serde(default)]
    pub order_key: Option<String>,
}

impl Rank {
    /// Checks the values, and that no agent ranks its own work.
    pub(crate) fn check(&self, principal: &Principal) -> Result<(), Problem> {
        if matches!(principal, Principal::Workload { .. }) {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("an agent has the priority of whoever started it"));
        }
        check_rank(self.priority, self.fairness_key.as_deref())?;
        check_order_key(self.order_key.as_deref())
    }

    pub(crate) async fn set(
        &self,
        conn: &mut PgConnection,
        org: &str,
        what: lease_groups::Ranked<'_>,
    ) -> Result<(), Problem> {
        lease_groups::set_rank(
            conn,
            org,
            what,
            self.priority,
            self.fairness_key.as_deref(),
            self.order_key.as_deref(),
        )
        .await
        .map_err(unavailable)
    }
}

/// The answer to a refused call. Its `code` tells the reasons apart.
pub(crate) fn refused(refusal: Refusal) -> Problem {
    let (kind, code, detail) = match refusal {
        Refusal::NoGroup => (
            ProblemKind::NotFound,
            "no_lease_group",
            "the org has no such lease group that this project may ask for a place in",
        ),
        Refusal::NoPlace => (
            ProblemKind::NotFound,
            "no_place",
            "this key has no place and waits for none",
        ),
        Refusal::Over => (
            ProblemKind::Conflict,
            "place_owner_ended",
            "the run or swarm is not a live one of this project",
        ),
        Refusal::Number(_) => (
            ProblemKind::Conflict,
            "place_number",
            "the call is about an earlier ask; its number is not the current one",
        ),
        Refusal::NotResting => (
            ProblemKind::Conflict,
            "place_not_resting",
            "only a key resting in this group, or a new one that follows an untracked running swarm, may set continuing",
        ),
        Refusal::NotHeld => (
            ProblemKind::Conflict,
            "place_not_held",
            "the key does not hold its place",
        ),
    };
    let problem = Problem::new(kind)
        .with_detail(detail)
        .with_extra("code", json!(code));
    match refusal {
        Refusal::Number(number) => problem.with_extra("number", json!(number)),
        _ => problem,
    }
}

/// How often groups are filled without a wake: a `ttl` that ran out has none.
const BACKSTOP: Duration = Duration::from_secs(5);

/// Gives out free places until `shutdown`. Every replica runs it; the group's
/// lock lets one fill a group at a time.
pub async fn run(deps: Arc<EngineDeps>, shutdown: CancellationToken) {
    let mut wake = LogWake::work(&deps.store, lease_groups::WAKE_TOPIC);
    loop {
        // Wakes that came in during a round make one more round together.
        wake.drain();
        if let Err(error) = fill_groups(&deps).await {
            warn!(%error, "lease groups were not filled");
        }
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = wake.changed() => {}
            () = tokio::time::sleep(BACKSTOP) => {}
        }
    }
}

/// One round over the groups with something to do, each in its own
/// transaction.
pub async fn fill_groups(deps: &Arc<EngineDeps>) -> daimyo_store::Result<()> {
    let mut tx = deps.store.engine_tx().await?;
    let groups = lease_groups::wanted(&mut tx).await?;
    tx.commit().await?;
    for (org, group) in groups {
        let mut tx = deps.store.engine_tx().await?;
        let (waited, expired) = lease_groups::fill_reporting(&mut tx, &org, &group).await?;
        tx.commit().await?;
        for seconds in waited {
            deps.metrics.observe_lease_wait(&org, &group, seconds);
        }
        for task in expired {
            crate::completion::settle_terminal(deps, &task).await;
        }
    }
    Ok(())
}

// `DEFAULT_TTL_SECS` is what a place gets that names neither.
const _: () = assert!(DEFAULT_TTL_SECS <= MAX_TTL_SECS);
