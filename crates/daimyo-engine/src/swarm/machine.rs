//! The swarm host of a machine (roadmap #11–#16, #19, #20).
//!
//! A swarm may run one collective machine: a 0-LLM controller that sees
//! `members.<alias>` (each member session's state and, when it runs one, its
//! machine state), the `board`, and its `leases`. Every swarm event — a
//! member added, removed or changing machine state, a board item created or
//! settled, the swarm going idle — reaches its inbox in the event's own
//! transaction, so collective guards (`when`), barriers, quorums and votes
//! are handlers over those projections.
//!
//! Its effects act through the swarm's own admission, as the principal
//! that attached the machine: board requests and settlements, member
//! recruitment and retirement, and messages to members without a machine.
//! Declared role pools are reconciled here: `min` members per role,
//! board-by-role dispatch, `scaleOn: board` growth to `max`, and idle
//! retirement past `min`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use chrono::Utc;
use daimyo_authz::Action;
use daimyo_machine::eval::HostContext;
use daimyo_store::machines::{self, InstanceRow};
use daimyo_store::{swarm_persistence, swarms};
use daimyo_types::ids::{AgentName, OperationName, SwarmId, SwarmItemId};
use daimyo_types::machine::{Capabilities, MachineDef};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::swarm::{SwarmAuthorKind, SwarmEventKind, SwarmItemStatus};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgConnection;
use tracing::warn;

use super::{
    CreateSwarmItem, CreateSwarmMember, PatchSwarmItemReq, PostSwarmMessage, Swarms,
    authorize_swarm, lock_swarm, unavailable,
};
use crate::EngineDeps;
use crate::machine_host::{self, MachineView};
use crate::swarm::{BoardRefusal, refuse_item};

/// `host_kind` of a swarm machine.
pub const HOST: &str = "swarm";

/// Default cooldown after a role agent hits quota exhaustion (`RESOURCE_EXHAUSTED` / `429`).
const DEFAULT_QUOTA_COOLDOWN: Duration = Duration::from_secs(15 * 60);

/// Per-`(swarm, agent)` quota cooldown deadlines. Kept in memory alongside the
/// level-triggered role reconciler; a restart safely re-probes on the next turn.
fn quota_cooldowns() -> &'static Mutex<BTreeMap<(String, String), Instant>> {
    static COOLDOWNS: OnceLock<Mutex<BTreeMap<(String, String), Instant>>> = OnceLock::new();
    COOLDOWNS.get_or_init(|| Mutex::new(BTreeMap::new()))
}

/// Global cluster-wide quota cooldown deadlines per shared subscription harness
/// kind (e.g. `agy`), so a single `429` / `RESOURCE_EXHAUSTED` cools the
/// shared account across all swarms and orgs immediately.
fn harness_quota_cooldowns() -> &'static Mutex<BTreeMap<String, Instant>> {
    static COOLDOWNS: OnceLock<Mutex<BTreeMap<String, Instant>>> = OnceLock::new();
    COOLDOWNS.get_or_init(|| Mutex::new(BTreeMap::new()))
}

/// Whether a turn failure message represents quota or rate-limit exhaustion.
pub fn is_quota_exhausted_error(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("quota_exhausted")
        || lower.contains("resource_exhausted")
        || lower.contains("quota exceeded")
        || lower.contains("usage limit")
        || lower.contains("rate_limit")
        || lower.contains("rate limit")
}

/// Whether `agent` in `swarm` is currently cooling down after quota exhaustion.
pub fn is_agent_in_quota_cooldown(swarm: &str, agent: &str) -> bool {
    let now = Instant::now();
    let mut map = quota_cooldowns().lock().unwrap_or_else(|e| e.into_inner());
    map.retain(|_, until| *until > now);
    map.get(&(swarm.to_owned(), agent.to_owned()))
        .is_some_and(|until| *until > now)
}

/// Whether `harness` (e.g. `"agy"`) is currently in global quota cooldown.
pub fn is_harness_in_quota_cooldown(harness: &str) -> bool {
    let now = Instant::now();
    let mut map = harness_quota_cooldowns()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.retain(|_, until| *until > now);
    map.get(harness).is_some_and(|until| *until > now)
}

/// Marks `agent` in `swarm` as quota-exhausted for `cooldown` (exposed for tests and failover).
pub fn mark_agent_quota_cooldown(swarm: &str, agent: &str, cooldown: Duration) {
    let mut map = quota_cooldowns().lock().unwrap_or_else(|e| e.into_inner());
    map.insert(
        (swarm.to_owned(), agent.to_owned()),
        Instant::now() + cooldown,
    );
}

/// Marks `harness` as globally quota-exhausted for `cooldown`.
pub fn mark_harness_quota_cooldown(harness: &str, cooldown: Duration) {
    let mut map = harness_quota_cooldowns()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.insert(harness.to_owned(), Instant::now() + cooldown);
}

/// Clears a quota cooldown entry (for tests).
#[cfg(test)]
pub fn clear_agent_quota_cooldown(swarm: &str, agent: &str) {
    let mut map = quota_cooldowns().lock().unwrap_or_else(|e| e.into_inner());
    map.remove(&(swarm.to_owned(), agent.to_owned()));
}

/// Clears a global harness quota cooldown entry (for tests).
#[cfg(test)]
pub fn clear_harness_quota_cooldown(harness: &str) {
    let mut map = harness_quota_cooldowns()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.remove(harness);
}

/// Records quota exhaustion for a swarm member's backing agent and releases any
/// active board items assigned to `alias` back to `open` (unassigned) so the
/// role pool reconciler can immediately fail over to the next agent in `RoleSpec.agents`.
pub(crate) async fn record_agent_quota_exhausted(
    deps: &Arc<EngineDeps>,
    swarm: &str,
    agent: &str,
    alias: &str,
) {
    mark_agent_quota_cooldown(swarm, agent, DEFAULT_QUOTA_COOLDOWN);
    let Ok(mut conn) = deps.store.engine_conn().await else {
        return;
    };
    // Shared-subscription harnesses (`agy`) share one upstream account across
    // all swarms and orgs, so cool down the harness globally as well.
    if let Ok(Some(kind)) = sqlx::query_scalar::<_, Option<String>>(
        "SELECT a.spec->'harness'->>'kind' \
         FROM swarms sw \
         JOIN agents a ON a.org_id = sw.org_id AND a.name = $2 \
         WHERE sw.id = $1",
    )
    .bind(swarm)
    .bind(agent)
    .fetch_optional(&mut *conn)
    .await
    .map(|row| row.flatten())
        && kind == "agy"
    {
        mark_harness_quota_cooldown(&kind, DEFAULT_QUOTA_COOLDOWN);
    }
    let released = sqlx::query(
        "UPDATE swarm_items \
         SET status = 'open', assignee = NULL, lease_owner = NULL, lease_expires_at = NULL, \
             version = version + 1, updated_at = NOW() \
         WHERE swarm_id = $1 AND assignee = $2 AND status IN ('open', 'in_progress')",
    )
    .bind(swarm)
    .bind(alias)
    .execute(&mut *conn)
    .await;
    match released {
        Ok(res) if res.rows_affected() > 0 => {
            warn!(
                %swarm,
                %agent,
                %alias,
                released = res.rows_affected(),
                "swarm member hit quota exhaustion; cooled agent and released assigned board items for failover"
            );
        }
        Ok(_) => {
            warn!(
                %swarm,
                %agent,
                %alias,
                "swarm member hit quota exhaustion; cooled agent for role failover"
            );
        }
        Err(err) => {
            warn!(%swarm, %agent, %alias, %err, "failed to release board items on quota exhaustion");
        }
    }
}

/// The `harness.kind` of each of `agents` in `swarm`'s org.
async fn load_agent_harnesses(
    conn: &mut PgConnection,
    swarm: &str,
    agents: &[String],
) -> Result<BTreeMap<String, String>, sqlx::Error> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT a.name, a.spec->'harness'->>'kind' \
         FROM swarms sw \
         JOIN agents a ON a.org_id = sw.org_id \
         WHERE sw.id = $1 \
           AND a.name = ANY($2::text[]) \
           AND a.spec->'harness'->>'kind' IS NOT NULL",
    )
    .bind(swarm)
    .bind(agents)
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().collect())
}

/// Counts active sessions and non-session tasks per `harness.kind`, across
/// every swarm and org because the caps are cluster-wide (needs an
/// RLS-bypassing `engine_conn`).
async fn load_harness_counts(
    conn: &mut PgConnection,
) -> Result<BTreeMap<String, u32>, sqlx::Error> {
    let counts: Vec<(String, i64)> = sqlx::query_as(
        "SELECT harness_kind, SUM(cnt)::bigint AS total FROM ( \
           SELECT a.spec->'harness'->>'kind' AS harness_kind, COUNT(*)::bigint AS cnt \
           FROM sessions s \
           JOIN agents a ON a.org_id = s.org_id AND a.name = s.agent \
           WHERE a.spec->'harness'->>'kind' IS NOT NULL \
             AND ( \
               (s.state = 'hot' AND s.evict_requested_at IS NULL) \
               OR (s.state = 'cold' AND ( \
                 s.created_at > NOW() - INTERVAL '60 seconds' \
                 OR EXISTS ( \
                   SELECT 1 FROM tasks t \
                   WHERE t.session_id = s.id \
                     AND t.state IN ('pending', 'admitted', 'starting', 'running', 'canceling') \
                 ) \
               )) \
             ) \
           GROUP BY 1 \
           UNION ALL \
           SELECT a.spec->'harness'->>'kind' AS harness_kind, COUNT(*)::bigint AS cnt \
           FROM tasks t \
           JOIN agents a ON a.org_id = t.org_id AND a.name = t.agent \
           WHERE t.session_id IS NULL \
             AND t.state IN ('pending', 'admitted', 'starting', 'running', 'canceling') \
             AND a.spec->'harness'->>'kind' IS NOT NULL \
           GROUP BY 1 \
         ) q \
         GROUP BY harness_kind",
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(counts
        .into_iter()
        .map(|(kind, total)| (kind, u32::try_from(total.max(0)).unwrap_or(u32::MAX)))
        .collect())
}

/// What one reconcile pass has seen of the cluster-wide harness load.
///
/// The count is read only for a role that wants a member and may pick an
/// agent whose harness is capped. A pool the caps hold back is refused on
/// what the pass already saw; whatever is about to be recruited is chosen on
/// a count read just before, which includes this pass's earlier recruits and
/// other replicas'. The cap is not locked: two replicas that count at the
/// same moment can each recruit.
#[derive(Default)]
struct HarnessLoad {
    seen: Option<BTreeMap<String, u32>>,
}

impl HarnessLoad {
    async fn count(
        &mut self,
        deps: &EngineDeps,
        conn: &mut PgConnection,
    ) -> Result<&BTreeMap<String, u32>, sqlx::Error> {
        deps.metrics.harness_load_counts_total.inc();
        let counts = load_harness_counts(conn).await?;
        Ok(self.seen.insert(counts))
    }

    /// The entry to recruit for `spec` now, or `None` when every candidate is
    /// capped or cooling down.
    async fn select(
        &mut self,
        deps: &EngineDeps,
        conn: &mut PgConnection,
        swarm: &str,
        spec: &RoleSpec,
        active_by_agent: &BTreeMap<String, u32>,
        agent_harnesses: &BTreeMap<String, String>,
    ) -> Result<Option<RoleAgentSpec>, sqlx::Error> {
        let caps = &deps.cfg.harness_max_concurrent;
        let pick = |counts: &BTreeMap<String, u32>| {
            spec.select_entry_with_limits(swarm, active_by_agent, agent_harnesses, counts, caps)
        };
        let capped = spec.entries().iter().any(|entry| {
            agent_harnesses
                .get(entry.agent.as_str())
                .is_some_and(|harness| caps.contains_key(harness))
        });
        if !capped {
            return Ok(pick(&BTreeMap::new()));
        }
        if let Some(seen) = &self.seen
            && pick(seen).is_none()
        {
            return Ok(None);
        }
        Ok(pick(self.count(deps, conn).await?))
    }
}

/// One candidate agent inside a role pool's ordered priority list.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoleAgentSpec {
    /// The agent to recruit for this priority tier.
    pub agent: AgentName,
    /// Its session operation.
    pub operation: OperationName,
    /// The endpoint (`stable` when absent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Optional cap on concurrent members backed by this agent entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<u32>,
}

/// One declared role pool (#15).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoleSpec {
    /// Single-agent shorthand; omit when `agents` is supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentName>,
    /// Single-agent operation shorthand; omit when `agents` is supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<OperationName>,
    /// The endpoint (`stable` when absent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Ordered priority list of agents for this role (e.g. `[agy-builder, molecule-builder]`).
    /// When present, the reconciler recruits from the highest-priority entry not in quota
    /// cooldown and below its per-entry `max`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<RoleAgentSpec>,
    /// Members kept at all times.
    #[serde(default)]
    pub min: u32,
    /// Members at most (`min` when absent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<u32>,
    /// `board`: grow while items assigned to `role:<name>` outnumber idle members.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scale_on: Option<String>,
    /// Idle time after which a member's session hibernates (goes cold).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_ttl: Option<daimyo_types::crd::Duration>,
    /// Idle time after which a member past `min` is retired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_retire: Option<daimyo_types::crd::Duration>,
}

impl RoleSpec {
    fn max(&self) -> u32 {
        self.max.unwrap_or(self.min).max(self.min)
    }

    /// Priority-ordered candidate agents for this role.
    pub fn entries(&self) -> Vec<RoleAgentSpec> {
        if !self.agents.is_empty() {
            return self.agents.clone();
        }
        match (&self.agent, &self.operation) {
            (Some(agent), Some(operation)) => vec![RoleAgentSpec {
                agent: agent.clone(),
                operation: operation.clone(),
                endpoint: self.endpoint.clone(),
                max: None,
            }],
            _ => Vec::new(),
        }
    }

    /// Selects the highest-priority entry not currently in quota cooldown and
    /// below its per-entry `max` cap.
    pub fn select_entry(
        &self,
        swarm: &str,
        active_by_agent: &BTreeMap<String, u32>,
    ) -> Option<RoleAgentSpec> {
        let empty_str = BTreeMap::new();
        let empty_u32 = BTreeMap::new();
        self.select_entry_with_limits(swarm, active_by_agent, &empty_str, &empty_u32, &empty_u32)
    }

    /// Selects the highest-priority entry not currently in per-swarm or global
    /// harness quota cooldown, below its per-entry `max` cap, and below any
    /// cluster-wide harness concurrency cap (`EngineConfig::harness_max_concurrent`).
    pub fn select_entry_with_limits(
        &self,
        swarm: &str,
        active_by_agent: &BTreeMap<String, u32>,
        agent_harnesses: &BTreeMap<String, String>,
        global_by_harness: &BTreeMap<String, u32>,
        harness_caps: &BTreeMap<String, u32>,
    ) -> Option<RoleAgentSpec> {
        for entry in self.entries() {
            if is_agent_in_quota_cooldown(swarm, entry.agent.as_str()) {
                continue;
            }
            if let Some(harness) = agent_harnesses.get(entry.agent.as_str()) {
                if is_harness_in_quota_cooldown(harness) {
                    continue;
                }
                if let Some(&global_cap) = harness_caps.get(harness) {
                    let global_active = global_by_harness.get(harness).copied().unwrap_or(0);
                    if global_active >= global_cap {
                        continue;
                    }
                }
            }
            if let Some(cap) = entry.max {
                let current = active_by_agent
                    .get(entry.agent.as_str())
                    .copied()
                    .unwrap_or(0);
                if current >= cap {
                    continue;
                }
            }
            return Some(entry);
        }
        None
    }
}

/// `PUT /v1/swarms/{id}/machine`: the machine, its role pools and its input.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmMachineSpec {
    /// The collective machine.
    pub machine: MachineDef,
    /// Role pools by role name.
    #[serde(default)]
    pub roles: BTreeMap<String, RoleSpec>,
    /// The machine's `input`.
    #[serde(default)]
    pub input: Value,
    /// The agent of the swarm's project whose `http` and `mcp` grants the
    /// machine's `call`s use (INV-CALL-1): the attaching principal must be
    /// allowed to invoke it, then and at every call. The machine declares
    /// no credentials of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grants_from: Option<String>,
}

/// What is wrong with a swarm machine's calls and sandbox preparation: a
/// `call` needs `grantsFrom`, and `prepareSandbox` runs only on session machines.
pub fn validate_calls(spec: &SwarmMachineSpec) -> Vec<String> {
    use daimyo_types::machine::Action;
    let mut out = Vec::new();
    for (name, state) in &spec.machine.states {
        let actions: Vec<_> = daimyo_machine::caps::state_actions(&spec.machine, state).collect();
        if spec.grants_from.is_none() && actions.iter().any(|a| matches!(a, Action::Call(_))) {
            out.push(format!(
                "states.{name}: a call needs grantsFrom, the agent whose grants it uses"
            ));
        }
        if actions
            .iter()
            .any(|a| matches!(a, Action::PrepareSandbox(_)))
        {
            out.push(format!(
                "states.{name}: prepareSandbox is supported only on session machines"
            ));
        }
    }
    out
}

/// What is wrong with declared role pools: names must be valid aliases,
/// `max` at least `min`, `scaleOn` only `board`.
pub fn validate_roles(roles: &BTreeMap<String, RoleSpec>) -> Vec<String> {
    let mut out = Vec::new();
    for (name, spec) in roles {
        if let Err(e) = super::validate_swarm_alias(name) {
            out.push(format!("roles.{name}: {e}"));
        }
        if spec.agents.is_empty() && (spec.agent.is_none() || spec.operation.is_none()) {
            out.push(format!(
                "roles.{name}: set either agent+operation or a non-empty agents list"
            ));
        }
        if !spec.agents.is_empty() && (spec.agent.is_some() || spec.operation.is_some()) {
            out.push(format!(
                "roles.{name}: set either agent+operation or agents, not both"
            ));
        }
        if spec.max.is_some_and(|max| max < spec.min) {
            out.push(format!("roles.{name}: max is less than min"));
        }
        if spec.scale_on.as_deref().is_some_and(|s| s != "board") {
            out.push(format!("roles.{name}: scaleOn is board"));
        }
    }
    out
}

/// A swarm's own role pools (declared without a machine).
pub(crate) async fn standalone_roles(
    conn: &mut PgConnection,
    swarm: &str,
) -> Result<BTreeMap<String, RoleSpec>, Problem> {
    let value = daimyo_store::swarm_roles::get(conn, swarm)
        .await
        .map_err(unavailable)?;
    Ok(serde_json::from_value(value).unwrap_or_default())
}

/// Whether a member alias belongs to `role` (`<role>` or `<role>-<n>`).
pub fn alias_in_role(alias: &str, role: &str) -> bool {
    daimyo_types::swarm::alias_in_role(alias, role)
}

/// The next free alias of a role: `<role>-1`, `<role>-2`, ….
pub fn next_alias(role: &str, taken: &BTreeSet<String>) -> String {
    (1..)
        .map(|n| format!("{role}-{n}"))
        .find(|a| !taken.contains(a))
        .expect("an unbounded range has a free alias")
}

/// Bind the producer's top-level output envelopes before hashing the consumer.
pub(crate) async fn pin_workflow_results(
    conn: &mut PgConnection,
    org: &str,
    swarm: &str,
    def: &mut daimyo_types::machine::MachineDef,
) -> Result<(), Problem> {
    use daimyo_types::crd::{FreeformJson, StepKind, WorkflowSpec};
    use daimyo_types::machine::Action;
    if !def.supervised() {
        return Ok(());
    }
    let declared = std::mem::take(&mut def.workflow_member_outputs);
    let mut literal_assignees = BTreeSet::new();
    let mut has_dynamic_request = false;
    for action in daimyo_machine::caps::all_actions(def) {
        match action {
            Action::RequestBoardMany(_) => has_dynamic_request = true,
            Action::RequestBoard(r) => match r.assignee.as_deref() {
                Some(s) if s.starts_with('=') => has_dynamic_request = true,
                Some(s) => {
                    literal_assignees.insert(s.to_owned());
                }
                None => {}
            },
            _ => {}
        }
    }
    for member in daimyo_store::board_members::list(conn, swarm)
        .await
        .map_err(unavailable)?
    {
        let named =
            declared.contains_key(&member.alias) || literal_assignees.contains(&member.alias);
        if !named && !has_dynamic_request {
            continue;
        }
        let Some(row) = daimyo_store::workflows::get(conn, org, &member.workflow)
            .await
            .map_err(unavailable)?
        else {
            if named {
                return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                    "workflow member definition missing: alias {}, workflow {}, organization {org}",
                    member.alias, member.workflow
                )));
            }
            tracing::warn!(
                alias = %member.alias,
                workflow = %member.workflow,
                organization = %org,
                "workflow member definition missing; skipping"
            );
            continue;
        };
        let workflow: WorkflowSpec = serde_json::from_value(row.spec).map_err(unavailable)?;
        let mut outputs = std::collections::BTreeMap::new();
        for step in workflow.steps {
            let schema = match step.kind {
                StepKind::Swarm(s) => s.output_schema,
                _ => None,
            };
            let schema = schema
                .or_else(|| declared.get(&member.alias)?.get(&step.id).cloned())
                .or_else(|| def.workflow_outputs.get(&step.id).cloned())
                .or_else(|| def.allow_untyped.then(|| FreeformJson(json!({}))))
                .ok_or_else(|| {
                    Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                        "declare workflowOutputs.{} or explicitly allowUntyped",
                        step.id
                    ))
                })?;
            outputs.insert(step.id, schema);
        }
        if outputs.is_empty() {
            return Err(
                Problem::new(ProblemKind::InvalidInput).with_detail("workflow member has no steps")
            );
        }
        def.workflow_member_outputs.insert(member.alias, outputs);
    }
    Ok(())
}

/// Adds `members` and `board` to a machine's world (#11, #14).
pub(crate) async fn project(
    conn: &mut PgConnection,
    swarm: &str,
    world: &mut serde_json::Map<String, Value>,
) -> Result<(), Problem> {
    let members = machines::swarm_members(conn, swarm)
        .await
        .map_err(unavailable)?;
    let machines::BoardSnapshot {
        items: board,
        groups,
    } = machines::board_snapshot(conn, swarm, 500)
        .await
        .map_err(unavailable)?;
    let mut by_alias = serde_json::Map::new();
    for m in &members {
        by_alias.insert(
            m.alias.clone(),
            json!({
                "kind": "session",
                "session": m.session_id,
                "sessionState": m.session_state,
                "state": m.machine_state,
                "status": m.machine_status,
                "busy": m.turn_task.is_some(),
            }),
        );
    }
    for m in daimyo_store::board_members::list(conn, swarm)
        .await
        .map_err(unavailable)?
    {
        by_alias.insert(
            m.alias.clone(),
            json!({"kind": "workflow", "workflow": m.workflow, "busy": m.active_runs > 0,
                   "activeRuns": m.active_runs}),
        );
    }
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    for item in &board {
        *counts.entry(item.status.clone()).or_default() += 1;
    }
    // The same members as a list, for quorum, barrier and vote guards:
    // `size(memberList.filter(m, m.state == 'done')) * 2 > size(memberList)`.
    let member_list: Vec<Value> = by_alias
        .iter()
        .map(|(alias, m)| {
            let mut m = m.clone();
            if let Some(o) = m.as_object_mut() {
                o.insert("alias".to_owned(), json!(alias));
            }
            m
        })
        .collect();
    world.insert("memberList".to_owned(), Value::Array(member_list));
    world.insert("members".to_owned(), Value::Object(by_alias));
    let sandboxes: serde_json::Map<String, Value> =
        daimyo_store::swarm_sandboxes::list(conn, swarm)
            .await
            .map_err(unavailable)?
            .into_iter()
            .map(|s| {
                (
                    s.name.clone(),
                    json!({"id": s.sandbox_id, "state": s.state, "members": s.members}),
                )
            })
            .collect();
    world.insert("sandboxes".to_owned(), Value::Object(sandboxes));
    world.insert(
        "board".to_owned(),
        json!({
            "groups": groups,
            "total": board.len(),
            "counts": counts,
            "open": counts.get("open").copied().unwrap_or(0),
            "done": counts.get("done").copied().unwrap_or(0),
            "failed": counts.get("failed").copied().unwrap_or(0),
            "items": board,
        }),
    );
    Ok(())
}

fn swarm_of(host_kind: &str, host_id: &str, session_swarm: Option<String>) -> Option<String> {
    if host_kind == HOST {
        Some(host_id.to_owned())
    } else {
        session_swarm
    }
}

async fn host_swarm(conn: &mut PgConnection, instance: &InstanceRow) -> Result<SwarmId, String> {
    let session_swarm = if instance.host_kind == HOST {
        None
    } else {
        let session: daimyo_types::ids::SessionId =
            instance.host_id.parse().map_err(|e| format!("{e}"))?;
        daimyo_store::sessions::get(conn, &session)
            .await
            .map_err(|e| e.to_string())?
            .and_then(|row| row.swarm_id)
    };
    swarm_of(&instance.host_kind, &instance.host_id, session_swarm)
        .ok_or_else(|| "this host belongs to no swarm".to_owned())?
        .parse()
        .map_err(|e| format!("{e}"))
}

fn text(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned)
}

/// Why an outboxed effect did not apply.
#[derive(Debug)]
pub(crate) enum EffectError {
    /// Retried up to the attempt cap.
    Failed(String),
    /// The request itself is invalid: no retry can apply it.
    Refused(BoardRefusal),
}

impl From<String> for EffectError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl From<&str> for EffectError {
    fn from(error: &str) -> Self {
        Self::Failed(error.to_owned())
    }
}

/// Applies one outboxed swarm effect, as the principal that attached the
/// machine. Idempotent under retry: every effect carries a key derived
/// from its journal position.
pub(crate) async fn apply_effect(
    deps: &Arc<EngineDeps>,
    conn: &mut PgConnection,
    instance: &InstanceRow,
    effect: &machines::EffectRow,
) -> Result<Value, EffectError> {
    let body = &effect.effect;
    let kind = body.get("effect").and_then(Value::as_str).unwrap_or("?");
    let key = effect.effect_key();
    let principal: Principal =
        serde_json::from_value(instance.principal.clone()).map_err(|e| e.to_string())?;
    let swarms_api = Swarms::new(deps.clone());
    let problem = |p: Problem| p.detail.unwrap_or_else(|| format!("{:?}", p.kind));
    match kind {
        "memberState" => {
            let swarm: SwarmId = body["swarm"]
                .as_str()
                .ok_or("memberState without swarm")?
                .parse()
                .map_err(|e| format!("{e}"))?;
            let Some(row) = swarms::get(conn, &swarm).await.map_err(|e| e.to_string())? else {
                return Ok(json!({"skipped": "swarm is gone"}));
            };
            let alias = body["alias"].as_str().unwrap_or("?");
            swarms::append_event(
                conn,
                &swarm,
                &row.org().map_err(|e| e.to_string())?,
                &row.project_name().map_err(|e| e.to_string())?,
                SwarmEventKind::Member,
                alias,
                SwarmAuthorKind::Engine,
                "engine",
                json!({"action": "state", "alias": alias, "sessionId": body["sessionId"],
                       "state": body["to"], "from": body["from"]}),
                true,
            )
            .await
            .map_err(|e| e.to_string())?;
            Ok(json!({"projected": alias}))
        }
        "post" => {
            let swarm = host_swarm(conn, instance).await?;
            let alias = body["to"].as_str().ok_or("post without target")?;
            let result = swarms_api
                .post_message(
                    &principal,
                    &swarm,
                    &PostSwarmMessage {
                        to: vec![alias.to_owned()],
                        body: json!({"signal": body["name"], "input": body["input"]}).to_string(),
                        files: Vec::new(),
                        correlation_id: None,
                        metadata: Some(json!({"signal": body["name"], "hop": body["hop"],
                                              "causalHop": body["hop"].as_u64().unwrap_or(0) + 1})),
                        steer: None,
                        idempotency_key: format!("machine:{key}"),
                    },
                )
                .await
                .map_err(problem)?;
            Ok(json!({"deliveries": result.deliveries.len()}))
        }
        "requestBoard" => {
            let swarm = host_swarm(conn, instance).await?;
            let existing = machines::board_item_by_effect(conn, swarm.as_str(), &key)
                .await
                .map_err(|e| e.to_string())?;
            let id = match existing {
                Some(id) => id,
                None => {
                    // `role:<name>` waits unassigned for the pool to dispatch it.
                    let assignee = body["assignee"].as_str();
                    // Dependencies go through the board's own checks: they
                    // exist in this swarm, stay within the cap and form no
                    // cycle (`create_item`).
                    let blocked_by = body["blockedBy"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|id| {
                            id.as_str()
                                .and_then(|id| id.parse::<SwarmItemId>().ok())
                                .ok_or_else(|| {
                                    EffectError::Refused(BoardRefusal::invalid_item(
                                        body["key"].as_str(),
                                    ))
                                })
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let role = assignee.and_then(|a| a.strip_prefix("role:"));
                    let request = CreateSwarmItem {
                        title: text(&body["title"]),
                        description: text(&body["input"]),
                        assignee: assignee.filter(|_| role.is_none()).map(str::to_owned),
                        blocked_by,
                        wake_on_unblock: None,
                        metadata: Some(json!({"machineEffect": key, "role": role})),
                        input: Some(body["input"].clone()),
                        result_schema: body.get("resultSchema").filter(|s| !s.is_null()).cloned(),
                        ..Default::default()
                    };
                    if let Some(refusal) = refuse_item(&request, body["key"].as_str()) {
                        return Err(EffectError::Refused(refusal));
                    }
                    let item = swarms_api
                        .create_item_in(conn, &principal, &swarm, &request)
                        .await
                        .map_err(problem)?;
                    item.id.to_string()
                }
            };
            if let Some(bind) = body["bind"].as_str() {
                machines::bind_data(conn, &instance.id, bind, &json!(id))
                    .await
                    .map_err(|e| e.to_string())?;
                machines::flag(conn, &instance.id)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            Ok(json!({"item": id}))
        }
        "requestBoardMany" => {
            let swarm = host_swarm(conn, instance).await?;
            let fanout: Vec<daimyo_machine::eval::FanoutItem> =
                serde_json::from_value(body["items"].clone())
                    .map_err(|e| format!("requestBoardMany.items: {e}"))?;
            let result_schema = body.get("resultSchema").filter(|s| !s.is_null()).cloned();
            let items: Vec<(CreateSwarmItem, Vec<String>)> = fanout
                .into_iter()
                .map(|i| {
                    let role = i.assignee.as_deref().and_then(|a| a.strip_prefix("role:"));
                    let item = CreateSwarmItem {
                        title: i.title,
                        description: text(&i.input),
                        assignee: i.assignee.clone().filter(|_| role.is_none()),
                        metadata: Some(json!({"machineEffect": key, "role": role})),
                        input: Some(i.input),
                        result_schema: i.result_schema.or_else(|| result_schema.clone()),
                        key: Some(i.key),
                        group: i.group,
                        ..Default::default()
                    };
                    (item, i.blocked_by)
                })
                .collect();
            if let Some(refusal) = items.iter().find_map(|(item, waits_on)| {
                let key = item.key.as_deref();
                // An unknown key can appear later. Only reject dependencies
                // that cannot name either a key or an item id.
                refuse_item(item, key).or_else(|| {
                    waits_on
                        .iter()
                        .any(|name| {
                            !daimyo_kernel::fanout::valid_key(name)
                                && name.parse::<SwarmItemId>().is_err()
                        })
                        .then(|| BoardRefusal::invalid_item(key))
                })
            }) {
                return Err(EffectError::Refused(refusal));
            }
            // One transaction (a savepoint of the effect's): all or none;
            // keys the swarm already holds are skipped, so a retry or a
            // repeated fan-out creates nothing twice (INV-BOARD-10).
            let ids = swarms_api
                .create_items_in(conn, &principal, &swarm, &items)
                .await
                .map_err(problem)?;
            if let Some(bind) = body["bind"].as_str() {
                machines::bind_data(conn, &instance.id, bind, &json!(ids))
                    .await
                    .map_err(|e| e.to_string())?;
                machines::flag(conn, &instance.id)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            Ok(json!({"items": ids}))
        }
        "cancelBoard" => {
            use daimyo_store::board::{self, CancelMode};
            if instance.host_kind != HOST {
                return Err("only the swarm's machine can cancel board items".into());
            }
            let id = host_swarm(conn, instance).await?;
            let item = body["item"]
                .as_str()
                .ok_or("cancelBoard without item")?
                .parse::<SwarmItemId>()
                .map_err(|e| e.to_string())?;
            let caller = crate::admission::caller_context(conn, &principal).await;
            let swarm = lock_swarm(conn, &id).await.map_err(problem)?;
            authorize_swarm(deps, &principal, Action::SwarmManage, &swarm, &caller)
                .await
                .map_err(problem)?;
            super::ensure_open(&swarm).map_err(problem)?;
            // cancel_with_mode accepts global ids. Establish membership in
            // this swarm before handing it an id from a machine expression.
            let row = swarms::get_item(conn, &id, &item)
                .await
                .map_err(|e| e.to_string())?
                .ok_or("cancelBoard item not found in this swarm")?;
            if row.status.is_terminal()
                || (row.status == SwarmItemStatus::CancelRequested && body["mode"] == "wait")
            {
                return Ok(json!({"item": row.id, "already": row.status}));
            }
            let mode = match body["mode"].as_str() {
                Some("wait") => CancelMode::Wait,
                Some("try") => CancelMode::Try,
                _ => return Err("invalid cancelBoard mode".into()),
            };
            board::cancel_with_mode(
                conn,
                &[row.id],
                body["reason"].as_str().unwrap_or_default(),
                mode,
            )
            .await
            .map_err(|e| e.to_string())?;
            super::board_update(conn, &swarm, item.as_str())
                .await
                .map_err(problem)?;
            Ok(json!({"item": item.as_str(), "mode": body["mode"]}))
        }
        "settleBoard" => {
            let swarm = host_swarm(conn, instance).await?;
            let item: SwarmItemId = body["item"]
                .as_str()
                .ok_or("settleBoard without item")?
                .parse()
                .map_err(|e| format!("{e}"))?;
            if body["outcome"].as_str() == Some("accepted") {
                // Only the swarm's own machine rules on members' work; a
                // member's machine accepting would be self-acceptance.
                if instance.host_kind != HOST {
                    return Err("only the swarm's machine accepts board items".into());
                }
                let acceptor = format!("machine:{}", instance.id);
                let view = swarms_api
                    .accept_as_in(conn, &principal, &swarm, &item, &acceptor)
                    .await
                    .map_err(problem)?;
                return Ok(json!({"item": item.to_string(), "acceptedBy": view.accepted_by}));
            }
            let current = swarms_api
                .get_item_in(conn, &principal, &swarm, &item)
                .await
                .map_err(problem)?;
            if current.status.is_terminal() {
                return Ok(json!({"item": item.to_string(), "already": current.status}));
            }
            let status = match body["outcome"].as_str() {
                Some("failed") => SwarmItemStatus::Failed,
                _ => SwarmItemStatus::Done,
            };
            let settled = swarms_api
                .patch_item_in(
                    conn,
                    &principal,
                    &swarm,
                    &item,
                    &PatchSwarmItemReq {
                        version: current.version,
                        status: Some(status),
                        result: Some(Some(body["result"].clone())),
                        ..Default::default()
                    },
                )
                .await
                .map_err(problem)?;
            Ok(json!({"item": settled.id.to_string(), "status": settled.status}))
        }
        "recruit" => {
            let swarm = host_swarm(conn, instance).await?;
            let role = body["role"].as_str().ok_or("recruit without role")?;
            let roles: BTreeMap<String, RoleSpec> =
                serde_json::from_value(instance.roles.clone()).unwrap_or_default();
            let spec = roles
                .get(role)
                .ok_or_else(|| format!("role `{role}` is not declared"))?;
            let members = machines::swarm_members(conn, swarm.as_str())
                .await
                .map_err(|e| e.to_string())?;
            let mut active_by_agent: BTreeMap<String, u32> = BTreeMap::new();
            for m in members.iter().filter(|m| alias_in_role(&m.alias, role)) {
                *active_by_agent.entry(m.agent.clone()).or_default() += 1;
            }
            let candidate_agents: Vec<String> = spec
                .entries()
                .into_iter()
                .map(|e| e.agent.as_str().to_owned())
                .collect();
            let agent_harnesses = load_agent_harnesses(conn, swarm.as_str(), &candidate_agents)
                .await
                .map_err(|e| e.to_string())?;
            let entry = HarnessLoad::default()
                .select(
                    deps,
                    conn,
                    swarm.as_str(),
                    spec,
                    &active_by_agent,
                    &agent_harnesses,
                )
                .await
                .map_err(|e| e.to_string())?
                .ok_or_else(|| {
                    format!("role `{role}` has no available agent (capped or cooling down)")
                })?;
            let alias = match body["alias"].as_str() {
                Some(alias) => alias.to_owned(),
                None => {
                    let taken: BTreeSet<String> = members.into_iter().map(|m| m.alias).collect();
                    next_alias(role, &taken)
                }
            };
            recruit(
                &swarms_api,
                &principal,
                &swarm,
                spec,
                &entry,
                &alias,
                Some(&key),
            )
            .await
            .map_err(problem)
            .map_err(EffectError::from)
        }
        "retire" => {
            let swarm = host_swarm(conn, instance).await?;
            let alias = body["name"].as_str().ok_or("retire without name")?;
            match swarms_api.remove_member(&principal, &swarm, alias).await {
                Ok(_) => Ok(json!({"retired": alias})),
                Err(p) if p.kind == ProblemKind::NotFound => Ok(json!({"already": alias})),
                Err(p) => Err(problem(p).into()),
            }
        }
        other => Err(format!("{other} is not a swarm effect").into()),
    }
}

async fn recruit(
    swarms_api: &Swarms,
    principal: &Principal,
    swarm: &SwarmId,
    spec: &RoleSpec,
    entry: &RoleAgentSpec,
    alias: &str,
    idempotency_key: Option<&str>,
) -> Result<Value, Problem> {
    let member = swarms_api
        .add_member(
            principal,
            swarm,
            &CreateSwarmMember {
                agent: entry.agent.clone(),
                operation: entry.operation.clone(),
                endpoint: entry.endpoint.clone(),
                alias: Some(alias.to_owned()),
                idle_ttl: spec.idle_ttl.map(|d| Duration::from_secs(d.as_secs())),
                turn_budget_usd: None,
                warm: false,
                reply_to: None,
                memory: Vec::new(),
                declared_memory: Vec::new(),
                idempotency_key: idempotency_key.map(|key| format!("recruit:{key}")),
            },
        )
        .await?;
    Ok(json!({"recruited": member.alias, "agent": entry.agent.as_str()}))
}

/// Per-loop positions. These scans are level-triggered, so a restart
/// can safely begin at the first key. No database lease spans a recruit.
#[derive(Default)]
pub(crate) struct Scan {
    pools: (String, bool),
    renewals: (String, String),
}

impl Scan {
    /// A quiet page does not imply the rest of either scan is idle.
    pub(crate) fn has_more(&self) -> bool {
        !self.pools.0.is_empty() || !self.renewals.0.is_empty()
    }
}

/// Keep a single lookahead row out of the page. Restart from the
/// beginning on the pass after the last page, even if nothing changed.
fn page<T, K: Default>(rows: &mut Vec<T>, limit: usize, key: impl FnOnce(&T) -> K) -> K {
    if rows.len() <= limit {
        return K::default();
    }
    rows.truncate(limit);
    key(&rows[limit - 1])
}

/// Bound each pass without letting healthy or failing pools monopolize it.
pub(crate) async fn reconcile(deps: &Arc<EngineDeps>, scan: &mut Scan) -> Result<bool, Problem> {
    const PAGE: u16 = 64;
    let mut worked = false;
    let mut pools = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        daimyo_store::swarm_roles::active(&mut conn, &scan.pools, i64::from(PAGE) + 1)
            .await
            .map_err(unavailable)?
    };
    scan.pools = page(&mut pools, usize::from(PAGE), |p| {
        (p.swarm.clone(), p.machine)
    });
    let mut load = HarnessLoad::default();
    for row in pools {
        let roles: BTreeMap<String, RoleSpec> =
            serde_json::from_value(row.roles).unwrap_or_default();
        let pool = Pool {
            principal: &row.principal,
            swarm: &row.swarm,
        };
        match reconcile_pools(deps, pool, &roles, &mut load).await {
            Ok(changed) => worked |= changed,
            Err(problem) => warn!(swarm = %row.swarm, ?problem, "swarm role pool reconcile failed"),
        }
    }
    worked |= detect_deadlocks(deps).await?;
    worked |= renew_members(deps, scan).await?;
    Ok(worked)
}

/// Renews members of persistent swarms whose session ended (#19): the
/// alias is re-admitted cold from its recorded spec, as the principal that
/// admitted it, so the team stays addressable indefinitely while asleep.
async fn renew_members(deps: &Arc<EngineDeps>, scan: &mut Scan) -> Result<bool, Problem> {
    const PAGE: u16 = 32;
    let mut gaps = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        daimyo_store::swarm_persistence::gaps(&mut conn, &scan.renewals, i64::from(PAGE) + 1)
            .await
            .map_err(unavailable)?
    };
    let swarms_api = Swarms::new(deps.clone());
    scan.renewals = page(&mut gaps, usize::from(PAGE), |p| (p.0.clone(), p.1.clone()));
    let mut renewed = false;
    for (swarm, alias, spec, principal) in gaps {
        let outcome = async {
            let principal: Principal = serde_json::from_value(principal)
                .map_err(|e| Problem::new(ProblemKind::Internal).with_detail(e.to_string()))?;
            let req = super::member_from_spec(&alias, &spec)
                .map_err(|e| Problem::new(ProblemKind::Internal).with_detail(e))?;
            let id: SwarmId = swarm.parse().map_err(|e: daimyo_types::ids::IdError| {
                Problem::new(ProblemKind::Internal).with_detail(e.to_string())
            })?;
            swarms_api.add_member(&principal, &id, &req).await?;
            let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
            daimyo_store::swarm_persistence::renewed(&mut conn, &swarm, &alias)
                .await
                .map_err(unavailable)
        }
        .await;
        match outcome {
            Ok(()) => renewed = true,
            Err(problem) => {
                warn!(%swarm, %alias, ?problem, "persistent member renewal failed");
                let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
                swarm_persistence::renewal_failed(&mut conn, &swarm, &alias, problem.kind.slug())
                    .await
                    .map_err(unavailable)?;
            }
        }
    }
    Ok(renewed)
}

/// Who reconciles a set of role pools, and on which swarm.
#[derive(Clone, Copy)]
struct Pool<'a> {
    principal: &'a Value,
    swarm: &'a str,
}

/// Keeps each role between `min` and `max`, dispatches `role:<name>` items
/// to idle members, and retires idle members past `min`.
async fn reconcile_pools(
    deps: &Arc<EngineDeps>,
    pool_of: Pool<'_>,
    roles: &BTreeMap<String, RoleSpec>,
    load: &mut HarnessLoad,
) -> Result<bool, Problem> {
    let principal: Principal = serde_json::from_value(pool_of.principal.clone())
        .map_err(|e| Problem::new(ProblemKind::Internal).with_detail(e.to_string()))?;
    let swarm: SwarmId = pool_of
        .swarm
        .parse()
        .map_err(|e: daimyo_types::ids::IdError| {
            Problem::new(ProblemKind::Internal).with_detail(e.to_string())
        })?;
    let (members, board, agent_harnesses) = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        let members = machines::swarm_members(&mut conn, swarm.as_str())
            .await
            .map_err(unavailable)?;
        let board = daimyo_store::swarm_roles::pool_items(&mut conn, swarm.as_str())
            .await
            .map_err(unavailable)?;
        // Harnesses decide who is recruited and who takes queued work. A
        // pool at `min` with nothing queued for it does neither.
        let staffing = roles.iter().any(|(role, spec)| {
            let size = members
                .iter()
                .filter(|m| alias_in_role(&m.alias, role))
                .count();
            size < spec.min as usize || board.iter().any(|item| item.waits_for(role))
        });
        let agent_harnesses = if staffing {
            let agents: BTreeSet<String> = roles
                .values()
                .flat_map(RoleSpec::entries)
                .map(|entry| entry.agent.as_str().to_owned())
                .chain(members.iter().map(|m| m.agent.clone()))
                .collect();
            let agents: Vec<String> = agents.into_iter().collect();
            load_agent_harnesses(&mut conn, swarm.as_str(), &agents)
                .await
                .map_err(unavailable)?
        } else {
            BTreeMap::new()
        };
        (members, board, agent_harnesses)
    };
    let swarms_api = Swarms::new(deps.clone());
    let taken: BTreeSet<String> = members.iter().map(|m| m.alias.clone()).collect();
    let mut taken = taken;
    let busy: BTreeSet<&str> = board
        .iter()
        .filter(|i| matches!(i.status.as_str(), "open" | "in_progress" | "blocked"))
        .filter_map(|i| i.assignee.as_deref())
        .collect();
    let mut changed = false;
    let member_cooled = |agent: &str| {
        is_agent_in_quota_cooldown(swarm.as_str(), agent)
            || agent_harnesses
                .get(agent)
                .is_some_and(|h| is_harness_in_quota_cooldown(h))
    };
    for (role, spec) in roles {
        let pool: Vec<_> = members
            .iter()
            .filter(|m| alias_in_role(&m.alias, role))
            .collect();
        let mut active_by_agent: BTreeMap<String, u32> = BTreeMap::new();
        for m in &pool {
            *active_by_agent.entry(m.agent.clone()).or_default() += 1;
        }
        let mut size = u32::try_from(pool.len()).unwrap_or(u32::MAX);
        // `min`: always this many (selecting highest-priority non-cooled agent).
        while size < spec.min {
            let picked = {
                let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
                load.select(
                    deps,
                    &mut conn,
                    swarm.as_str(),
                    spec,
                    &active_by_agent,
                    &agent_harnesses,
                )
                .await
                .map_err(unavailable)?
            };
            let Some(entry) = picked else {
                break;
            };
            let alias = next_alias(role, &taken);
            match recruit(&swarms_api, &principal, &swarm, spec, &entry, &alias, None).await {
                Ok(_) => {
                    changed = true;
                    *active_by_agent
                        .entry(entry.agent.as_str().to_owned())
                        .or_default() += 1;
                }
                // Another engine replica recruited this alias concurrently.
                Err(p) if p.kind == ProblemKind::Conflict => {}
                Err(p) => return Err(p),
            }
            taken.insert(alias);
            size += 1;
        }
        // Board-by-role dispatch to idle members that are not in quota cooldown.
        let mut idle: Vec<&str> = pool
            .iter()
            .filter(|m| !member_cooled(&m.agent))
            .map(|m| m.alias.as_str())
            .filter(|a| !busy.contains(a))
            .collect();
        let capacity = idle.len();
        let queued: Vec<_> = board.iter().filter(|i| i.waits_for(role)).collect();
        for item in &queued {
            let Some(alias) = idle.pop() else { break };
            let id: SwarmItemId = item.id.parse().map_err(|e: daimyo_types::ids::IdError| {
                Problem::new(ProblemKind::Internal).with_detail(e.to_string())
            })?;
            match swarms_api
                .patch_item(
                    &principal,
                    &swarm,
                    &id,
                    &PatchSwarmItemReq {
                        version: item.version,
                        assignee: Some(Some(alias.to_owned())),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(_) => changed = true,
                // Moved under us: the next pass sees its new version.
                Err(p) if p.kind == ProblemKind::Conflict => {}
                Err(p) => return Err(p),
            }
        }
        // Busy members are not capacity: one builder waiting on CI must not
        // stop a second from being recruited (it did when this subtracted
        // the whole pool). INV-BOARD-6.
        // Cooled members do not count against active capacity either, so
        // queued items can trigger fallback recruitment up to `max`.
        let healthy_size = u32::try_from(pool.iter().filter(|m| !member_cooled(&m.agent)).count())
            .unwrap_or(u32::MAX);
        let grow = if spec.scale_on.as_deref() == Some("board") {
            daimyo_kernel::pool::growth(queued.len(), capacity, healthy_size, spec.max())
        } else {
            0
        };
        // `scaleOn: board`: grow by what waits, up to `max`.
        if grow > 0 {
            for _ in 0..grow {
                let picked = {
                    let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
                    load.select(
                        deps,
                        &mut conn,
                        swarm.as_str(),
                        spec,
                        &active_by_agent,
                        &agent_harnesses,
                    )
                    .await
                    .map_err(unavailable)?
                };
                let Some(entry) = picked else {
                    break;
                };
                let alias = next_alias(role, &taken);
                match recruit(&swarms_api, &principal, &swarm, spec, &entry, &alias, None).await {
                    Ok(_) => {
                        changed = true;
                        *active_by_agent
                            .entry(entry.agent.as_str().to_owned())
                            .or_default() += 1;
                    }
                    Err(p) if p.kind == ProblemKind::Conflict => {}
                    Err(p) => return Err(p),
                }
                taken.insert(alias);
            }
        } else if let Some(after) = spec.idle_retire {
            // Idle retirement past `min`, longest idle first.
            let cutoff = Utc::now() - chrono::TimeDelta::seconds(after.as_secs() as i64);
            let mut retirable: Vec<_> = pool
                .iter()
                .filter(|m| !busy.contains(m.alias.as_str()) && m.turn_task.is_none())
                .filter(|m| m.last_activity_at < cutoff)
                .collect();
            retirable.sort_by_key(|m| m.last_activity_at);
            let surplus = size.saturating_sub(spec.min) as usize;
            for member in retirable.into_iter().take(surplus) {
                match swarms_api
                    .remove_member(&principal, &swarm, &member.alias)
                    .await
                {
                    Ok(_) => changed = true,
                    Err(p) if p.kind == ProblemKind::NotFound => {}
                    Err(p) => return Err(p),
                }
            }
        }
    }
    Ok(changed)
}

/// The cycles of a wait-for graph, each as its sorted member list (the
/// kernel decides, `INV-LEASE-7`).
pub fn cycles(edges: &[(String, String)]) -> Vec<Vec<String>> {
    let refs: Vec<(&str, &str)> = edges
        .iter()
        .map(|(a, b)| (a.as_str(), b.as_str()))
        .collect();
    daimyo_kernel::lease::cycles(&refs)
        .into_iter()
        .map(|c| c.into_iter().map(str::to_owned).collect())
        .collect()
}

/// Finds circular waits among lease holders and tells every machine in a
/// cycle (`lease`/`deadlock`), once per cycle, so a machine can release
/// and back off (#20).
async fn detect_deadlocks(deps: &Arc<EngineDeps>) -> Result<bool, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let edges = daimyo_store::leases::wait_edges(&mut tx, None)
        .await
        .map_err(unavailable)?;
    if edges.is_empty() {
        return Ok(false);
    }
    let pairs: Vec<(String, String)> = edges
        .iter()
        .map(|(w, h, _)| (w.clone(), h.clone()))
        .collect();
    let found = cycles(&pairs);
    for cycle in &found {
        let signature = cycle.join(",");
        for member in cycle {
            let Some(instance) = machines::get(&mut tx, member).await.map_err(unavailable)? else {
                continue;
            };
            let resources: Vec<&str> = edges
                .iter()
                .filter(|(w, _, _)| w == member)
                .map(|(_, _, r)| r.as_str())
                .collect();
            machine_host::deliver(
                &mut tx,
                &instance,
                daimyo_types::machine::EventKind::Lease,
                Some("deadlock".to_owned()),
                json!({"cycle": cycle, "waitingOn": resources}),
                daimyo_types::machine::AuthorKind::Engine,
                daimyo_types::crd::AgentTrust::Private,
                None,
                0,
                Some(format!("deadlock:{signature}")),
            )
            .await?;
        }
    }
    tx.commit().await.map_err(unavailable)?;
    Ok(!found.is_empty())
}

/// Lifecycle signals derived from durable swarm and controller state.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Diagnostics {
    /// Outstanding work and controller activity.
    #[serde(flatten)]
    pub activity: swarm_persistence::Activity,
    /// Spend plus reservations has reached the local ceiling.
    pub budget_exhausted: bool,
    /// Remaining transitions before onLimit or failure, if a machine exists.
    pub transitions_remaining: Option<u64>,
    /// Latest failures for missing persistent members.
    pub failed_renewals: Vec<swarm_persistence::RenewalFailure>,
}

/// The flat single-screen swarm view (#20).
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmFlatView {
    /// Lifecycle and budget diagnostics.
    pub diagnostics: Diagnostics,
    /// The swarm.
    pub swarm: Value,
    /// Its machine, when it runs one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub machine: Option<MachineView>,
    /// Declared role pools.
    pub roles: Value,
    /// Members with their session and machine state.
    pub members: Vec<machines::MemberProjection>,
    /// Workflow members (#12).
    pub workflow_members: Vec<daimyo_store::board_members::WorkflowMember>,
    /// Attached sandboxes (#17).
    pub sandboxes: Vec<daimyo_store::swarm_sandboxes::SwarmSandbox>,
    /// Whether the swarm is persistent (#19).
    pub persistent: bool,
    /// Board items.
    pub board: Vec<machines::BoardBrief>,
    /// Live group barriers and activity from the same board snapshot.
    pub board_groups: BTreeMap<String, machines::BoardGroup>,
    /// Leases held or awaited in the swarm's scope.
    pub leases: Vec<daimyo_store::leases::LeaseRow>,
    /// Circular waits among the swarm's lease holders.
    pub deadlocks: Vec<Vec<String>>,
}

impl Swarms {
    /// `PUT /v1/swarms/{id}/machine`: attaches the collective machine and
    /// its role pools to an open swarm (persistent swarms included, #19).
    pub async fn attach_machine(
        &self,
        principal: &Principal,
        id: &SwarmId,
        spec: &SwarmMachineSpec,
    ) -> Result<MachineView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        let view = self
            .attach_machine_in(&mut tx, principal, &caller, swarm, spec)
            .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    /// [`Swarms::attach_machine`] on a locked swarm inside the caller's
    /// transaction.
    pub(crate) async fn attach_machine_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        caller: &daimyo_authz::AuthzContext,
        swarm: swarms::SwarmRow,
        spec: &SwarmMachineSpec,
    ) -> Result<MachineView, Problem> {
        let mut pinned = spec.clone();
        pin_workflow_results(tx, &swarm.org_id, &swarm.id, &mut pinned.machine).await?;
        let spec = &pinned;
        let issues = daimyo_machine::validate::errors(&daimyo_machine::validate(
            &spec.machine,
            &daimyo_machine::Environment::default(),
        ));
        let turn_actions = swarm_turn_actions(&spec.machine);
        let gaps = daimyo_machine::validate::host_gaps(&spec.machine);
        let roles = validate_roles(&spec.roles);
        let grants = validate_calls(spec);
        if !issues.is_empty()
            || !turn_actions.is_empty()
            || !gaps.is_empty()
            || !roles.is_empty()
            || !grants.is_empty()
        {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("the swarm machine is invalid")
                .with_extra(
                    "issues",
                    json!([issues, turn_actions, gaps, roles, grants].concat()),
                ));
        }
        let id = swarm.swarm_id().map_err(unavailable)?;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, &swarm, caller).await?;
        if swarm.state.is_terminal() {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("swarm {id} is {}", swarm.state)));
        }
        if machine_host::instance_of_host(&mut *tx, HOST, id.as_str())
            .await?
            .is_some()
        {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("swarm {id} already runs a machine")));
        }
        let standalone = standalone_roles(&mut *tx, id.as_str()).await?;
        if let Some(role) = spec.roles.keys().find(|r| standalone.contains_key(*r)) {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("role {role} is already declared on swarm {id}")));
        }
        if let Some(agent) = &spec.grants_from {
            machine_host::calls::authorize_grants_from(
                &self.deps, &mut *tx, principal, &swarm, agent,
            )
            .await?;
        }
        let instance = machine_host::attach_swarm(
            &self.deps,
            &mut *tx,
            principal,
            swarm,
            &spec.machine,
            &serde_json::to_value(&spec.roles).unwrap_or_default(),
            spec.input.clone(),
        )
        .await?;
        if let Some(agent) = &spec.grants_from {
            machines::set_call_grants_from(&mut *tx, &instance.id, agent)
                .await
                .map_err(unavailable)?;
        }
        machine_host::view_of(&mut *tx, &instance).await
    }

    /// `PUT /v1/swarms/{id}/workflow-members/{alias}`: makes a workflow of
    /// the swarm's project a member (#12). Board items assigned to `alias`
    /// start runs of it, as `principal`; each run's end settles its item.
    /// `on_parent_close` says what the swarm closing does to its running
    /// runs (INV-BOARD-8).
    pub async fn add_workflow_member(
        &self,
        principal: &Principal,
        id: &SwarmId,
        alias: &str,
        workflow: &str,
        on_parent_close: daimyo_types::crd::ClosePolicy,
    ) -> Result<daimyo_store::board_members::WorkflowMember, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        let member = self
            .add_workflow_member_in(
                &mut tx,
                principal,
                &caller,
                &swarm,
                alias,
                workflow,
                on_parent_close,
            )
            .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(member)
    }

    /// [`Swarms::add_workflow_member`] on a locked swarm inside the caller's
    /// transaction.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn add_workflow_member_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        caller: &daimyo_authz::AuthzContext,
        swarm: &swarms::SwarmRow,
        alias: &str,
        workflow: &str,
        on_parent_close: daimyo_types::crd::ClosePolicy,
    ) -> Result<daimyo_store::board_members::WorkflowMember, Problem> {
        super::validate_swarm_alias(alias).map_err(super::invalid)?;
        let id = swarm.swarm_id().map_err(unavailable)?;
        let id = &id;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, swarm, caller).await?;
        if swarm.state.is_terminal() {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("swarm {id} is {}", swarm.state)));
        }
        let found = daimyo_store::workflows::get(&mut *tx, &swarm.org_id, workflow)
            .await
            .map_err(unavailable)?
            .filter(|w| w.project == swarm.project);
        if found.is_none() {
            return Err(Problem::new(ProblemKind::NotFound).with_detail(format!(
                "workflow {workflow} not found in project {}",
                swarm.project
            )));
        }
        let added = daimyo_store::board_members::add(
            &mut *tx,
            id.as_str(),
            &swarm.org_id,
            &swarm.project,
            alias,
            workflow,
            &serde_json::to_value(principal).unwrap_or_default(),
            match on_parent_close {
                daimyo_types::crd::ClosePolicy::Abandon => {
                    daimyo_kernel::member::ClosePolicy::Abandon
                }
                daimyo_types::crd::ClosePolicy::Cancel => {
                    daimyo_kernel::member::ClosePolicy::Cancel
                }
            },
        )
        .await
        .map_err(unavailable)?;
        if !added {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("alias {alias} is taken in swarm {id}")));
        }
        daimyo_store::board_members::list(&mut *tx, id.as_str())
            .await
            .map_err(unavailable)?
            .into_iter()
            .find(|m| m.alias == alias)
            .ok_or_else(|| unavailable("workflow member vanished"))
    }

    /// `DELETE /v1/swarms/{id}/workflow-members/{alias}`: its waiting items
    /// fail `member_unavailable`; running ones finish.
    pub async fn remove_workflow_member(
        &self,
        principal: &Principal,
        id: &SwarmId,
        alias: &str,
    ) -> Result<(), Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, &swarm, &caller).await?;
        if !daimyo_store::board_members::remove(&mut tx, id.as_str(), alias)
            .await
            .map_err(unavailable)?
        {
            return Err(Problem::new(ProblemKind::NotFound)
                .with_detail(format!("swarm {id} has no workflow member {alias}")));
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(())
    }

    /// `PUT /v1/swarms/{id}/sandboxes/{name}`: attaches a sandbox the caller
    /// owns to the swarm, usable by `members` (`*` for every member) with
    /// their own task identity (#17): a shared integration environment, or
    /// a per-builder VM attached for one alias. Members may exec, read and
    /// write files; only the owner may delete it.
    pub async fn attach_sandbox(
        &self,
        principal: &Principal,
        id: &SwarmId,
        name: &str,
        sandbox: &str,
        members: &[String],
    ) -> Result<daimyo_store::swarm_sandboxes::SwarmSandbox, Problem> {
        super::validate_swarm_alias(name).map_err(super::invalid)?;
        if members.is_empty() {
            return Err(super::invalid(
                "members must name at least one alias or `*`",
            ));
        }
        for member in members.iter().filter(|m| m.as_str() != "*") {
            super::validate_swarm_alias(member).map_err(super::invalid)?;
        }
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, &swarm, &caller).await?;
        if swarm.state.is_terminal() {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("swarm {id} is {}", swarm.state)));
        }
        let row = daimyo_store::sandboxes::get(&mut tx, sandbox)
            .await
            .map_err(unavailable)?
            .filter(|row| row.org_id == swarm.org_id)
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("sandbox {sandbox} not found"))
            })?;
        // Only what the caller could use itself may be shared.
        if row.owner != principal.sub() {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail(format!("sandbox {sandbox} is not owned by the caller")));
        }
        if !matches!(
            row.state,
            daimyo_store::sandboxes::SandboxState::Creating
                | daimyo_store::sandboxes::SandboxState::Ready
        ) {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("sandbox {sandbox} is {}", row.state)));
        }
        let attached = daimyo_store::swarm_sandboxes::attach(
            &mut tx,
            &swarm.org_id,
            id.as_str(),
            name,
            sandbox,
            members,
            &principal.sub(),
        )
        .await
        .map_err(unavailable)?;
        if !attached {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "{name} or sandbox {sandbox} is already attached elsewhere"
            )));
        }
        let view = daimyo_store::swarm_sandboxes::of_sandbox(&mut tx, sandbox)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| unavailable("attachment vanished"))?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    /// `DELETE /v1/swarms/{id}/sandboxes/{name}`: detaches; the sandbox
    /// itself lives on until its owner deletes it or its TTL passes.
    pub async fn detach_sandbox(
        &self,
        principal: &Principal,
        id: &SwarmId,
        name: &str,
    ) -> Result<(), Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, &swarm, &caller).await?;
        if !daimyo_store::swarm_sandboxes::detach(&mut tx, id.as_str(), name)
            .await
            .map_err(unavailable)?
        {
            return Err(Problem::new(ProblemKind::NotFound)
                .with_detail(format!("swarm {id} has no sandbox {name}")));
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(())
    }

    /// `PUT /v1/swarms/{id}/persistence`: makes a swarm persistent (#19).
    ///
    /// A persistent swarm has no time expiry and renews members whose
    /// session ended under the same alias, cold. It must bound its spend
    /// with a budget (`budgetUsd` or an accounting binding).
    pub async fn set_persistent(
        &self,
        principal: &Principal,
        id: &SwarmId,
        persistent: bool,
    ) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        let out = self
            .set_persistent_in(&mut tx, principal, &caller, &swarm, persistent)
            .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(out)
    }

    /// [`Swarms::set_persistent`] on a locked swarm inside the caller's
    /// transaction.
    pub(crate) async fn set_persistent_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        caller: &daimyo_authz::AuthzContext,
        swarm: &swarms::SwarmRow,
        persistent: bool,
    ) -> Result<Value, Problem> {
        let id = swarm.swarm_id().map_err(unavailable)?;
        let id = &id;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, swarm, caller).await?;
        if swarm.state.is_terminal() {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("swarm {id} is {}", swarm.state)));
        }
        if persistent {
            let budgeted = swarm.budget_usd.is_some()
                || daimyo_store::budgets::get_swarm_accounting(&mut *tx, id)
                    .await
                    .map_err(unavailable)?
                    .is_some_and(|(budget, _)| budget.is_some());
            if !budgeted {
                return Err(Problem::new(ProblemKind::InvalidInput)
                    .with_detail("a persistent swarm needs a budget to bound its spend"));
            }
            sqlx::query(
                "UPDATE swarms SET ttl_s = $2, expires_at = $3, updated_at = now() WHERE id = $1",
            )
            .bind(id.as_str())
            .bind(daimyo_store::swarms::UNBOUNDED_SWARM_TTL_SENTINEL)
            .bind(daimyo_store::swarms::unbounded_swarm_expires_at())
            .execute(&mut *tx)
            .await
            .map_err(unavailable)?;
        }
        daimyo_store::swarm_persistence::set(&mut *tx, id.as_str(), persistent)
            .await
            .map_err(unavailable)?;
        Ok(json!({"swarm": id, "persistent": persistent}))
    }

    /// `PUT /v1/swarms/{id}/roles`: elastic role pools on the swarm itself,
    /// reconciled with or without a machine, as `principal` (an empty map
    /// removes them; members already recruited stay).
    pub async fn put_roles(
        &self,
        principal: &Principal,
        id: &SwarmId,
        roles: &BTreeMap<String, RoleSpec>,
    ) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        let out = self
            .put_roles_in(&mut tx, principal, &caller, &swarm, roles)
            .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(out)
    }

    /// [`Swarms::put_roles`] on a locked swarm inside the caller's
    /// transaction.
    pub(crate) async fn put_roles_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        caller: &daimyo_authz::AuthzContext,
        swarm: &swarms::SwarmRow,
        roles: &BTreeMap<String, RoleSpec>,
    ) -> Result<Value, Problem> {
        authorize_swarm(&self.deps, principal, Action::SwarmManage, swarm, caller).await?;
        if swarm.state.is_terminal() {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("swarm {} is {}", swarm.id, swarm.state)));
        }
        let issues = validate_roles(roles);
        if !issues.is_empty() {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("the roles are invalid")
                .with_extra("issues", json!(issues)));
        }
        if let Some(instance) = machine_host::instance_of_host(&mut *tx, HOST, &swarm.id).await? {
            let machine: BTreeMap<String, RoleSpec> =
                serde_json::from_value(instance.roles.clone()).unwrap_or_default();
            if let Some(role) = roles.keys().find(|r| machine.contains_key(*r)) {
                return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                    "role {role} is already declared by swarm {}'s machine",
                    swarm.id
                )));
            }
        }
        let value = serde_json::to_value(roles).unwrap_or_default();
        daimyo_store::swarm_roles::set(
            &mut *tx,
            &swarm.id,
            &value,
            &serde_json::to_value(principal).unwrap_or_default(),
        )
        .await
        .map_err(unavailable)?;
        Ok(json!({"swarm": swarm.id, "roles": value}))
    }

    /// `PUT /v1/swarms/{id}/triggers/{name}`: the swarm's machine hears
    /// matching external events (INV-TRIG-1).
    pub async fn put_trigger(
        &self,
        principal: &Principal,
        id: &SwarmId,
        name: &str,
        req: &machine_host::triggers::TriggerSubscription,
    ) -> Result<daimyo_store::machine_triggers::Subscription, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        let sub = self
            .put_trigger_in(&mut tx, principal, &caller, &swarm, name, req)
            .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(sub)
    }

    /// [`Swarms::put_trigger`] on a locked swarm inside the caller's
    /// transaction.
    pub(crate) async fn put_trigger_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        caller: &daimyo_authz::AuthzContext,
        swarm: &swarms::SwarmRow,
        name: &str,
        req: &machine_host::triggers::TriggerSubscription,
    ) -> Result<daimyo_store::machine_triggers::Subscription, Problem> {
        authorize_swarm(&self.deps, principal, Action::SwarmManage, swarm, caller).await?;
        let instance = active_machine(&mut *tx, &swarm.id).await?;
        machine_host::triggers::put_trigger_in(&mut *tx, &instance, principal, name, req).await
    }

    /// `DELETE /v1/swarms/{id}/triggers/{name}`.
    pub async fn delete_trigger(
        &self,
        principal: &Principal,
        id: &SwarmId,
        name: &str,
    ) -> Result<(), Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, &swarm, &caller).await?;
        let instance = active_machine(&mut tx, &swarm.id).await?;
        machine_host::triggers::delete_trigger(&mut tx, &instance, name).await?;
        tx.commit().await.map_err(unavailable)
    }

    /// `POST /v1/swarms/{id}/machine/explain`: what the swarm's machine
    /// would do with its pending inbox plus `probe`, written nowhere.
    pub async fn explain_machine(
        &self,
        principal: &Principal,
        id: &SwarmId,
        probe: Option<&machine_host::DeliverItem>,
    ) -> Result<Value, Problem> {
        self.get(principal, id).await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let instance = active_machine(&mut conn, id.as_str()).await?;
        machine_host::triggers::explain_probe(&self.deps, &mut conn, &instance, principal, probe)
            .await
    }

    /// `POST /v1/swarms/{id}/machine/continue`: explicitly transfers ownership
    /// to an authorized successor swarm machine without renewing expired
    /// authority or resetting budgets (P2).
    pub async fn continue_machine(
        &self,
        principal: &Principal,
        id: &SwarmId,
        req: &machine_host::continuation::ContinueMachineRequest,
    ) -> Result<machine_host::continuation::ContinueMachineReport, Problem> {
        let target_id: SwarmId = req.target_host_id.parse().map_err(|_| {
            Problem::new(ProblemKind::InvalidInput)
                .with_detail("targetHostId must be a valid swarm id")
        })?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let pred_swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(
            &self.deps,
            principal,
            Action::SwarmManage,
            &pred_swarm,
            &caller,
        )
        .await?;
        let target_swarm = lock_swarm(&mut tx, &target_id).await?;
        authorize_swarm(
            &self.deps,
            principal,
            Action::SwarmManage,
            &target_swarm,
            &caller,
        )
        .await?;
        let predecessor = machine_host::instance_of_host(&mut tx, HOST, pred_swarm.id.as_str())
            .await?
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("swarm {id} runs no machine"))
            })?;
        if target_swarm.project != predecessor.project {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("successor swarm must belong to the same project"));
        }
        if target_swarm.state.as_str() != "open" {
            return Err(
                Problem::new(ProblemKind::Conflict).with_detail("successor swarm must be open")
            );
        }
        let report = machine_host::continuation::continue_machine(
            &mut tx,
            &predecessor,
            target_id.as_str(),
            principal,
            &predecessor.ceiling,
            req.lifetime_at,
            chrono::Utc::now(),
        )
        .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(report)
    }

    /// `GET /v1/swarms/{id}/machine`.
    pub async fn machine(
        &self,
        principal: &Principal,
        id: &SwarmId,
    ) -> Result<MachineView, Problem> {
        self.get(principal, id).await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let instance = machine_host::instance_of_host(&mut conn, HOST, id.as_str())
            .await?
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("swarm {id} runs no machine"))
            })?;
        machine_host::view_of(&mut conn, &instance).await
    }

    /// `POST /v1/swarms/{id}/inbox`: a message or named signal to the
    /// swarm's machine, with the caller's verified provenance.
    pub async fn deliver(
        &self,
        principal: &Principal,
        id: &SwarmId,
        item: &machine_host::DeliverItem,
    ) -> Result<machine_host::Delivered, Problem> {
        self.deliver_with_policy(principal, id, item, false).await
    }

    /// Strict signals must settle in the delivery transaction.
    pub async fn deliver_with_policy(
        &self,
        principal: &Principal,
        id: &SwarmId,
        item: &machine_host::DeliverItem,
        strict: bool,
    ) -> Result<machine_host::Delivered, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmPost, &swarm, &caller).await?;
        let instance = machine_host::instance_of_host(&mut tx, HOST, id.as_str())
            .await?
            .filter(|i| matches!(i.status.as_str(), "active" | "faulted"))
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("swarm {id} runs no active machine"))
            })?;
        let delivered =
            machine_host::deliver_item(&self.deps, &mut tx, principal, &instance, strict, item)
                .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(delivered)
    }

    /// `GET /v1/swarms/{id}/view`: the swarm, its machine, members, board,
    /// leases and circular waits on one screen (#20).
    pub async fn flat_view(
        &self,
        principal: &Principal,
        id: &SwarmId,
    ) -> Result<SwarmFlatView, Problem> {
        let (swarm_view, mut conn) = self.get_with_conn(principal, id).await?;
        let instance = machine_host::instance_of_host(&mut conn, HOST, id.as_str()).await?;
        let machine = match &instance {
            Some(instance) => Some(machine_host::view_of(&mut conn, instance).await?),
            None => None,
        };
        let members = machines::swarm_members(&mut conn, id.as_str())
            .await
            .map_err(unavailable)?;
        let machines::BoardSnapshot {
            items: board,
            groups,
        } = machines::board_snapshot(&mut conn, id.as_str(), 500)
            .await
            .map_err(unavailable)?;
        let workflow_members = daimyo_store::board_members::list(&mut conn, id.as_str())
            .await
            .map_err(unavailable)?;
        let sandboxes = daimyo_store::swarm_sandboxes::list(&mut conn, id.as_str())
            .await
            .map_err(unavailable)?;
        let persistent = daimyo_store::swarm_persistence::is_persistent(&mut conn, id.as_str())
            .await
            .map_err(unavailable)?;
        let leases = daimyo_store::leases::in_scope(
            &mut conn,
            swarm_view.org.as_str(),
            "swarm",
            id.as_str(),
        )
        .await
        .map_err(unavailable)?;
        let holders: BTreeSet<&str> = leases.iter().map(|l| l.holder_instance.as_str()).collect();
        let edges: Vec<(String, String)> = if holders.is_empty() {
            Vec::new()
        } else {
            daimyo_store::leases::wait_edges(&mut conn, Some(swarm_view.org.as_str()))
                .await
                .map_err(unavailable)?
                .into_iter()
                .filter(|(w, h, _)| holders.contains(w.as_str()) || holders.contains(h.as_str()))
                .map(|(w, h, _)| (w, h))
                .collect()
        };
        let mut roles = serde_json::to_value(standalone_roles(&mut conn, id.as_str()).await?)
            .unwrap_or_default();
        if let (Some(all), Some(Value::Object(machine))) = (
            roles.as_object_mut(),
            instance.as_ref().map(|i| i.roles.clone()),
        ) {
            all.extend(machine);
        }
        let transitions_remaining = instance.as_ref().zip(machine.as_ref()).map(|(row, view)| {
            let limit = row.def["maxTransitions"]
                .as_u64()
                .unwrap_or(u64::from(daimyo_types::machine::DEFAULT_MAX_TRANSITIONS));
            limit.saturating_sub(view.transitions)
        });
        let diagnostics = Diagnostics {
            activity: swarm_persistence::activity(&mut conn, id.as_str())
                .await
                .map_err(unavailable)?,
            budget_exhausted: swarm_view.budget_usd.is_some_and(|cap| {
                swarm_view.settled_spend_usd + swarm_view.reserved_spend_usd >= cap
            }),
            transitions_remaining,
            failed_renewals: swarm_persistence::failures(&mut conn, id.as_str())
                .await
                .map_err(unavailable)?,
        };
        Ok(SwarmFlatView {
            diagnostics,
            swarm: serde_json::to_value(&swarm_view).unwrap_or_default(),
            roles,
            machine,
            members,
            workflow_members,
            sandboxes,
            persistent,
            board,
            board_groups: groups,
            leases,
            deadlocks: cycles(&edges),
        })
    }
}

/// The swarm's active machine.
async fn active_machine(conn: &mut PgConnection, swarm: &str) -> Result<InstanceRow, Problem> {
    machine_host::instance_of_host(conn, HOST, swarm)
        .await?
        .filter(|i| i.status == "active")
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("swarm {swarm} runs no active machine"))
        })
}

/// A swarm has no turns of its own: its states may not run, steer or
/// interrupt one, nor take a turn's operation.
pub fn swarm_turn_actions(def: &MachineDef) -> Vec<String> {
    use daimyo_types::machine::Action;
    let mut out = Vec::new();
    for (name, state) in &def.states {
        if state.operation.is_some() {
            out.push(format!(
                "states.{name}.operation: a swarm machine runs no turns"
            ));
        }
        let actions = daimyo_machine::caps::state_actions(def, state);
        for action in actions {
            if matches!(
                action,
                Action::RunTurn(_) | Action::Steer(_) | Action::Interrupt(_)
            ) {
                out.push(format!(
                    "states.{name}: runTurn, steer and interrupt need a session machine"
                ));
            }
        }
    }
    out.dedup();
    out
}

/// The capability ceiling of a swarm machine: no turns; messages and
/// signals reach its own members.
pub fn swarm_ceiling() -> Capabilities {
    Capabilities {
        operations: Some(Vec::new()),
        ..Default::default()
    }
}

/// The host context a swarm machine starts under.
pub fn host_context() -> HostContext {
    HostContext {
        now: Utc::now(),
        ceiling: swarm_ceiling(),
    }
}

impl Swarms {
    /// Execution history on the existing host, under its management permission.
    pub async fn execution(
        &self,
        principal: &Principal,
        id: &SwarmId,
        request: crate::machine_host::history::Request,
    ) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, &swarm, &caller).await?;
        // Completed machines still have readable history. Mutations check
        // active status under the instance lock in the shared execution path.
        let instance = machine_host::instance_of_host(&mut tx, HOST, &swarm.id)
            .await?
            .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
        let result = crate::machine_host::history::execute(
            &self.deps,
            &mut tx,
            &instance.id,
            principal,
            request,
        )
        .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_stays_active_until_both_cursors_wrap() {
        let mut scan = Scan::default();
        assert!(!scan.has_more());
        let mut pools = vec![("a".to_owned(), false), ("b".to_owned(), true)];
        let mut renewals = vec![
            ("a".to_owned(), "first".to_owned()),
            ("a".to_owned(), "next".to_owned()),
        ];
        scan.pools = page(&mut pools, 1, Clone::clone);
        assert!(scan.has_more());
        scan.renewals = page(&mut renewals, 1, Clone::clone);
        scan.pools = page(&mut pools, 1, Clone::clone);
        assert!(scan.has_more());
        scan.renewals = page(&mut renewals, 1, Clone::clone);
        assert!(!scan.has_more());
    }

    #[test]
    fn role_aliases_are_the_role_or_numbered() {
        assert!(alias_in_role("builder", "builder"));
        assert!(alias_in_role("builder-3", "builder"));
        assert!(!alias_in_role("builder-x", "builder"));
        assert!(!alias_in_role("builders-1", "builder"));
        let taken: BTreeSet<String> = ["builder-1".to_owned(), "builder-3".to_owned()].into();
        assert_eq!(next_alias("builder", &taken), "builder-2");
    }

    #[test]
    fn cycles_are_found_once_and_chains_are_not_cycles() {
        let e = |a: &str, b: &str| (a.to_owned(), b.to_owned());
        assert!(cycles(&[e("a", "b"), e("b", "c")]).is_empty());
        let found = cycles(&[e("a", "b"), e("b", "a"), e("c", "d")]);
        assert_eq!(found, vec![vec!["a".to_owned(), "b".to_owned()]]);
        let three = cycles(&[e("a", "b"), e("b", "c"), e("c", "a")]);
        assert_eq!(
            three,
            vec![vec!["a".to_owned(), "b".to_owned(), "c".to_owned()]]
        );
    }

    #[test]
    fn swarm_machines_may_not_run_turns() {
        let def: MachineDef = serde_json::from_value(json!({
            "initial": "a",
            "states": {"a": {"operation": "x", "on": [{"event": {"kind": "board"},
                "actions": [{"runTurn": {"input": "1"}}]}]}}
        }))
        .unwrap();
        assert_eq!(swarm_turn_actions(&def).len(), 2);
    }

    #[test]
    fn role_agents_priority_cap_and_quota_cooldown_failover() {
        let spec: RoleSpec = serde_json::from_value(json!({
            "agents": [
                { "agent": "agy-builder", "operation": "chat", "max": 2 },
                { "agent": "molecule-builder", "operation": "chat", "max": 4 }
            ],
            "min": 0,
            "max": 4,
            "scaleOn": "board"
        }))
        .unwrap();
        let mut roles = BTreeMap::new();
        roles.insert("builder".to_owned(), spec.clone());
        assert!(validate_roles(&roles).is_empty());

        let swarm = "swm-failover-unit-test";
        clear_agent_quota_cooldown(swarm, "agy-builder");
        clear_agent_quota_cooldown(swarm, "molecule-builder");

        // 1. Primary selected while below its cap and healthy.
        let mut counts = BTreeMap::new();
        assert_eq!(
            spec.select_entry(swarm, &counts).unwrap().agent.as_str(),
            "agy-builder"
        );

        // 2. Primary at its per-entry cap overflows to fallback.
        counts.insert("agy-builder".to_owned(), 2);
        assert_eq!(
            spec.select_entry(swarm, &counts).unwrap().agent.as_str(),
            "molecule-builder"
        );

        // 3. Primary in quota cooldown fails over immediately even at 0 active.
        counts.clear();
        mark_agent_quota_cooldown(swarm, "agy-builder", Duration::from_secs(60));
        assert!(is_agent_in_quota_cooldown(swarm, "agy-builder"));
        assert_eq!(
            spec.select_entry(swarm, &counts).unwrap().agent.as_str(),
            "molecule-builder"
        );

        // 4. Typed quota exhaustion detection.
        assert!(is_quota_exhausted_error(
            "quota_exhausted: agy: RESOURCE_EXHAUSTED"
        ));
        assert!(is_quota_exhausted_error("429 usage limit reached"));
        assert!(!is_quota_exhausted_error(
            "compilation failed with exit code 1"
        ));

        clear_agent_quota_cooldown(swarm, "agy-builder");
    }

    #[test]
    fn role_agents_global_harness_cap_and_cooldown_failover() {
        let spec: RoleSpec = serde_json::from_value(json!({
            "agents": [
                { "agent": "builder-agy", "operation": "study", "max": 2 },
                { "agent": "builder", "operation": "study" }
            ],
            "min": 0,
            "max": 6,
            "scaleOn": "board"
        }))
        .unwrap();

        let swarm_a = "swm-global-cap-test-a";
        let swarm_b = "swm-global-cap-test-b";
        clear_agent_quota_cooldown(swarm_a, "builder-agy");
        clear_agent_quota_cooldown(swarm_b, "builder-agy");
        clear_harness_quota_cooldown("agy");

        let harnesses = BTreeMap::from([
            ("builder-agy".to_owned(), "agy".to_owned()),
            ("builder".to_owned(), "molecule".to_owned()),
        ]);
        let caps = crate::default_harness_max_concurrent();
        assert_eq!(caps.get("agy"), Some(&4));

        let local_empty = BTreeMap::new();

        // 1. Below global cap (3 < 4): primary selected.
        let global_3 = BTreeMap::from([("agy".to_owned(), 3)]);
        assert_eq!(
            spec.select_entry_with_limits(swarm_b, &local_empty, &harnesses, &global_3, &caps)
                .unwrap()
                .agent
                .as_str(),
            "builder-agy"
        );

        // 2. At global cap (4 >= 4): overflows to Molecule builder even with 0 local members.
        let global_4 = BTreeMap::from([("agy".to_owned(), 4)]);
        assert_eq!(
            spec.select_entry_with_limits(swarm_b, &local_empty, &harnesses, &global_4, &caps)
                .unwrap()
                .agent
                .as_str(),
            "builder"
        );

        // 3. Global agy quota cooldown overflows across all swarms immediately.
        mark_harness_quota_cooldown("agy", Duration::from_secs(60));
        assert!(is_harness_in_quota_cooldown("agy"));
        assert_eq!(
            spec.select_entry_with_limits(swarm_b, &local_empty, &harnesses, &local_empty, &caps)
                .unwrap()
                .agent
                .as_str(),
            "builder"
        );

        clear_harness_quota_cooldown("agy");
    }
}
