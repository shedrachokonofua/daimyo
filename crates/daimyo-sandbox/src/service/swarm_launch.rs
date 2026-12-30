//! Starting a swarm's pod, waiting for room instead of failing
//! (docs/specs/2026-12-23-workspace-queue-design.md).
//!
//! A start is its `swarm_pod_launches` row. The replica that runs it marks the
//! row; [`SandboxService::adopt_launches`] continues one whose replica died,
//! with the same sandbox and pod.

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use k8s_openapi::api::core::v1::Pod;
use kube::runtime::wait::await_condition;
use serde::Deserialize;
use serde_json::Value;

use daimyo_store::log_wake::{LogWake, notify_work};
use daimyo_store::sandboxes::{self, SandboxState};
use daimyo_store::workspace_queue::{self as queue, WAKE_TOPIC, WaitFor};
use daimyo_store::{endpoints, grant_state, revisions, swarm_sandbox_slots, swarms};
use daimyo_types::ids::{OrgName, SwarmId};
use daimyo_types::session::SessionState;
use daimyo_types::swarm::SwarmSandboxSpec;

use super::SandboxService;
use crate::backend::SandboxLaunchRequest;
use crate::error::{Result, SandboxError};
use crate::manifest::{self, SwarmPodLayout};
use crate::readiness;

/// How often a running start marks itself.
const BEAT: Duration = Duration::from_secs(20);
/// How long after its last mark a start is taken over.
const ADOPT_AFTER: TimeDelta = TimeDelta::seconds(90);
/// Starts taken over per sweep.
const ADOPT_BATCH: i64 = 32;
/// The backstops of the waits: how long one goes without a look.
const NODE_BACKSTOP: Duration = Duration::from_secs(30);
const QUOTA_BACKSTOP: Duration = Duration::from_secs(10);
const API_PAUSE: Duration = Duration::from_secs(5);

/// What a failed start waits for, or `None` when waiting cannot help.
pub(super) fn waits_for(err: &SandboxError) -> Option<WaitFor> {
    match err {
        SandboxError::Unschedulable { .. } => Some(WaitFor::Node),
        SandboxError::Kube(kube::Error::Api(status))
            if status.code == 403 && status.message.contains("exceeded quota") =>
        {
            Some(WaitFor::Quota)
        }
        SandboxError::Kube(err) if readiness::is_transient(err) => Some(WaitFor::Api),
        _ => None,
    }
}

/// Whether `err` says that the pod of sandbox `id` does not exist. A missing
/// namespace is also a 404, but names the namespace.
fn pod_is_gone(err: &SandboxError, id: &str) -> bool {
    let gone = format!("pods \"{}\" not found", manifest::pod_name(id));
    matches!(
        err,
        SandboxError::Kube(kube::Error::Api(status)) if status.code == 404 && status.message == gone
    )
}

/// Whether the scheduler has moved on from finding no room for the pod.
fn moved(pod: Option<&Pod>) -> bool {
    !matches!(
        pod.map(readiness::classify),
        Some(Err(SandboxError::Unschedulable { .. }))
    )
}

impl SandboxService {
    /// Runs the start of `id` in a task of its own: a caller going away must
    /// not strand it.
    pub(super) fn spawn_launch(&self, org: OrgName, id: String) {
        let service = self.clone();
        tokio::spawn(async move {
            let started = tokio::select! {
                started = service.launch_swarm_pod(&org, &id) => started,
                () = service.beat_launch(&id) => {
                    tracing::info!(%org, sandbox = %id, "a swarm pod's start was given up");
                    Ok(())
                }
            };
            if let Err(err) = started {
                tracing::warn!(%org, sandbox = %id, error = %err, "the swarm pod did not start");
                service.fail(&id, &org).await;
            }
            if let Err(err) = service.end_launch(&id).await {
                tracing::warn!(sandbox = %id, error = %err, "could not close a swarm pod's start");
            }
        });
    }

    /// Continues the starts whose replica is gone.
    pub(super) async fn adopt_launches(&self) -> Result<()> {
        let mut conn = self.store.engine_conn().await?;
        let adopted = queue::adopt(&mut conn, Utc::now() - ADOPT_AFTER, ADOPT_BATCH).await?;
        drop(conn);
        for (org, id) in adopted {
            let Ok(org) = OrgName::new(&org) else {
                continue;
            };
            tracing::info!(%org, sandbox = %id, "continuing the start of a swarm pod");
            self.spawn_launch(org, id);
        }
        Ok(())
    }

    /// Marks the start until its sandbox is no longer `creating`.
    async fn beat_launch(&self, id: &str) {
        loop {
            tokio::time::sleep(BEAT).await;
            let alive = async {
                let mut conn = self.store.engine_conn().await?;
                queue::beat(&mut conn, id).await
            };
            match alive.await {
                Ok(true) => {}
                Ok(false) => return,
                Err(err) => {
                    tracing::warn!(sandbox = %id, error = %err, "could not mark a swarm pod's start");
                }
            }
        }
    }

    async fn end_launch(&self, id: &str) -> Result<()> {
        let mut conn = self.store.engine_conn().await?;
        queue::end_launch(&mut conn, id).await?;
        notify_work(&mut conn, WAKE_TOPIC).await?;
        Ok(())
    }

    async fn launch_swarm_pod(&self, org: &OrgName, id: &str) -> Result<()> {
        let mut conn = self.store.engine_conn().await?;
        let row = sandboxes::get(&mut conn, id)
            .await?
            .filter(|row| row.state == SandboxState::Creating);
        let Some(row) = row else {
            return Ok(());
        };
        let class = self.class_of(&mut conn, org, &row.class).await?;
        let slots = swarm_sandbox_slots::slots(&mut conn, id).await?;
        let (Some(first), Some(image)) = (slots.first(), row.image.as_deref()) else {
            return Err(SandboxError::Exec(format!("sandbox {id} is no swarm pod")));
        };
        let remote_browser = self
            .swarm_has_remote_browser(&mut conn, org, &first.swarm_id)
            .await?;
        drop(conn);
        let shared = class.swarm.clone().unwrap_or_default();
        loop {
            let ttl = row.expires_at + super::UNSAVED_GRACE - Utc::now();
            let req = SandboxLaunchRequest {
                org,
                id,
                class: &row.class,
                image,
                custom_image: false,
                resources: &class.resources,
                ttl_seconds: ttl.num_seconds(),
                expires_at: row.expires_at,
                owner_task: None,
                env: &class.env,
                nix: class.nix,
                runtime_class: class.runtime_class_name.as_deref(),
                remote_browser,
                swarm_pod: Some(SwarmPodLayout {
                    swarm: &first.swarm_id,
                    containers: u32::try_from(slots.len()).unwrap_or(u32::MAX),
                    shared: &shared,
                }),
            };
            self.quota_turn(id).await?;
            // Check org concurrent_sandboxes quota inside the queue loop,
            // excluding `id` itself so waiters never self-count and deadlock.
            let org_full = {
                let mut conn = self.store.org_tx(org).await?;
                let res = self.enforce_quota_excluding(&mut conn, org, Some(id)).await;
                conn.commit()
                    .await
                    .map_err(daimyo_store::StoreError::from)?;
                res
            };
            if let Err(SandboxError::Quota { .. }) = org_full {
                self.set_waiting(
                    id,
                    Some((
                        WaitFor::Org,
                        "the org runs as many sandboxes as its quota allows",
                    )),
                )
                .await?;
                let mut wake = LogWake::work(&self.store, WAKE_TOPIC);
                let _ = tokio::time::timeout(QUOTA_BACKSTOP, wake.changed()).await;
                continue;
            }
            org_full?;
            let err = match self.backend.launch(&req).await {
                Ok(pod) => return self.mark_ready(id, org, &pod).await.map(|_| ()),
                Err(err) => err,
            };
            // The launch reads its pod only after creating it (or finding it
            // there), so a read that no longer finds it means it was lost.
            if pod_is_gone(&err, id) {
                self.mark_lost(&row, org, "pod not found").await?;
                return Ok(());
            }
            let Some(what) = waits_for(&err) else {
                return Err(err);
            };
            self.set_waiting(id, Some((what, &err.to_string()))).await?;
            match what {
                WaitFor::Node => self.room_on_a_node(org, id).await,
                WaitFor::Quota | WaitFor::Org => {
                    let mut wake = LogWake::work(&self.store, WAKE_TOPIC);
                    let _ = tokio::time::timeout(QUOTA_BACKSTOP, wake.changed()).await;
                }
                WaitFor::Api => tokio::time::sleep(API_PAUSE).await,
            }
            if !matches!(what, WaitFor::Quota | WaitFor::Org) {
                self.set_waiting(id, None).await?;
            }
        }
    }

    /// Waits while an older start of the org is refused by namespace or org quota.
    async fn quota_turn(&self, id: &str) -> Result<()> {
        let mut wake = LogWake::work(&self.store, WAKE_TOPIC);
        loop {
            let mut conn = self.store.engine_conn().await?;
            let Some(blocker) = queue::quota_blocker(&mut conn, id).await? else {
                return Ok(());
            };
            let why = match blocker {
                WaitFor::Quota => "an older workspace start waits for the namespace's quota",
                WaitFor::Org => "an older workspace start waits for the org's quota",
                other => {
                    return Err(SandboxError::Exec(format!(
                        "unexpected quota blocker: {other:?}"
                    )));
                }
            };
            queue::set_waiting(&mut conn, id, Some((blocker, why))).await?;
            drop(conn);
            let _ = tokio::time::timeout(QUOTA_BACKSTOP, wake.changed()).await;
        }
    }

    async fn set_waiting(&self, id: &str, waiting: Option<(WaitFor, &str)>) -> Result<()> {
        let mut conn = self.store.engine_conn().await?;
        let news = queue::set_waiting(&mut conn, id, waiting).await?;
        if news && let Some((what, reason)) = waiting {
            tracing::info!(sandbox = %id, ?what, %reason, "a swarm pod waits for room");
            // A parked workspace can go now. Only on news: this start listens
            // to the same topic and must not wake itself for ever.
            notify_work(&mut conn, WAKE_TOPIC).await?;
        }
        Ok(())
    }

    /// Reports whether any sandbox-covered active member session or declared
    /// role pool in `swarm_id` holds a remote browser grant.
    async fn swarm_has_remote_browser(
        &self,
        conn: &mut sqlx::PgConnection,
        org: &OrgName,
        swarm_id: &str,
    ) -> Result<bool> {
        let Some(head) = swarm_sandbox_slots::get(conn, swarm_id).await? else {
            return Ok(false);
        };
        let Some(spec) = head
            .sandbox
            .as_ref()
            .and_then(|value| serde_json::from_value::<SwarmSandboxSpec>(value.clone()).ok())
        else {
            return Ok(false);
        };
        let swarm = SwarmId::new(swarm_id).map_err(|source| {
            daimyo_store::StoreError::invalid_id("swarm", swarm_id.to_owned(), source)
        })?;
        for member in swarms::list_members(conn, &swarm).await? {
            if member.state == SessionState::Closed {
                continue;
            }
            let covered = member
                .swarm_alias
                .as_deref()
                .is_some_and(|alias| spec.covers(alias));
            if !covered {
                continue;
            }
            if let Ok(session_id) = member.session_id()
                && let Some(state) = grant_state::get_session(conn, &session_id).await?
                && let Some(grants) = state.effective_grants
            {
                if manifest::has_remote_browser_grant(&grants) {
                    return Ok(true);
                }
                continue;
            }
            if Self::revision_has_remote_browser(conn, org, &member.agent, &member.revision).await?
            {
                return Ok(true);
            }
        }
        let machine_roles = swarm_sandbox_slots::machine_roles(conn, swarm_id).await?;
        let mut pools = vec![&head.roles];
        pools.extend(machine_roles.iter());
        for (agent, endpoint) in covered_role_agents(&spec, &pools) {
            let endpoint_name = endpoint.as_deref().unwrap_or("stable");
            if let Some(ep) = endpoints::get(conn, org.as_str(), &agent, endpoint_name).await? {
                if Self::revision_has_remote_browser(conn, org, &agent, &ep.revision).await? {
                    return Ok(true);
                }
                if ep.canary_weight.is_some_and(|w| w > 0)
                    && let Some(canary) = ep.canary_revision.as_deref()
                    && Self::revision_has_remote_browser(conn, org, &agent, canary).await?
                {
                    return Ok(true);
                }
                continue;
            }
            if let Some(latest) = revisions::latest_ready(conn, org.as_str(), &agent).await?
                && Self::revision_has_remote_browser(conn, org, &agent, &latest.id).await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Waits until the scheduler has placed the pending pod, or it is gone.
    async fn room_on_a_node(&self, org: &OrgName, id: &str) {
        let pods = self.pods(org);
        let name = manifest::pod_name(id);
        loop {
            let watched =
                tokio::time::timeout(NODE_BACKSTOP, await_condition(pods.clone(), &name, moved));
            match watched.await {
                Ok(Ok(_)) => return,
                Ok(Err(err)) => {
                    tracing::warn!(sandbox = %id, error = %err, "watching a pending pod failed");
                    tokio::time::sleep(API_PAUSE).await;
                }
                Err(_) => {}
            }
            // The backstop: a watch may have missed the change.
            if let Ok(pod) = pods.get_opt(&name).await
                && moved(pod.as_ref())
            {
                return;
            }
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct RolePoolEntry {
    agent: String,
    #[serde(default)]
    endpoint: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct RolePoolAgents {
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default)]
    agents: Vec<RolePoolEntry>,
}

/// Extracts `(agent, endpoint)` pairs for roles covered by `spec` from swarm
/// and machine role-pool JSON maps.
fn covered_role_agents(spec: &SwarmSandboxSpec, pools: &[&Value]) -> Vec<(String, Option<String>)> {
    let mut out = Vec::new();
    for pool in pools {
        let Ok(roles) = serde_json::from_value::<BTreeMap<String, RolePoolAgents>>((*pool).clone())
        else {
            continue;
        };
        for (role, def) in roles {
            if !spec.covers(&role) {
                continue;
            }
            if let Some(agent) = def.agent {
                out.push((agent, def.endpoint));
            }
            for entry in def.agents {
                out.push((entry.agent, entry.endpoint));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn covered_role_agents_filters_to_sandbox_roles_and_reads_both_shapes() {
        let spec = SwarmSandboxSpec {
            class: "swarm-vm".to_owned(),
            roles: vec!["builder".to_owned(), "verifier".to_owned()],
            push_fence: Default::default(),
        };
        let swarm_roles = json!({
            "coordinator": {"agent": "coord", "operation": "run"},
            "builder": {"agent": "dev", "operation": "run", "endpoint": "canary"}
        });
        let machine_roles = json!({
            "verifier": {
                "agents": [
                    {"agent": "verify-primary", "operation": "run"},
                    {"agent": "verify-fallback", "operation": "run", "endpoint": "stable"}
                ]
            },
            "observer": {"agent": "watch", "operation": "run"}
        });
        assert_eq!(
            covered_role_agents(&spec, &[&swarm_roles, &machine_roles]),
            vec![
                ("dev".to_owned(), Some("canary".to_owned())),
                ("verify-primary".to_owned(), None),
                ("verify-fallback".to_owned(), Some("stable".to_owned())),
            ]
        );
    }
}
