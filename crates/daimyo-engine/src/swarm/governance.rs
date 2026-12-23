//! Hierarchical and rolling swarm governance (roadmap #18).
//!
//! A swarm's spend already rolls up its accounting `Budget` tree, whose
//! nodes renew per epoch (`utc_week`, `utc_month`). Governance adds, per
//! swarm:
//!
//! - rolling caps: no more than `usd` settled in any trailing `window`;
//! - member allocations nested under the swarm budget, by alias, by role
//!   (`role:<name>`) or for every member (`*`), each with its own total and
//!   rolling caps; explicit alias allocations may not sum past the swarm's
//!   budget;
//! - concurrency across the tree: running member turns and active
//!   workflow-member runs;
//! - which agents may join (`agents`).
//!
//! Every turn reservation of a member checks its swarm's and its own
//! allocation and is clamped to the least headroom; the workflow member
//! dispatcher honours `maxConcurrentRuns`.

use std::collections::BTreeMap;

use chrono::{TimeDelta, Utc};
use daimyo_authz::Action;
use daimyo_store::swarm_governance as store;
use daimyo_types::ids::{AgentName, SwarmId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgConnection;

use super::{Swarms, authorize_swarm, lock_swarm, unavailable};

/// A rolling cap.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RollingCap {
    /// The trailing window (`1h`, `1d`, …; 1 minute to 31 days).
    pub window: daimyo_types::crd::Duration,
    /// USD at most within it.
    pub usd: f64,
}

/// An allocation to members.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Allocation {
    /// Total USD for the matched members together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_usd: Option<f64>,
    /// Rolling caps for the matched members together.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rolling: Vec<RollingCap>,
}

/// `PUT /v1/swarms/{id}/governance`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Governance {
    /// Rolling caps over the whole swarm.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rolling: Vec<RollingCap>,
    /// Allocations keyed by alias, `role:<name>` or `*`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub members: BTreeMap<String, Allocation>,
    /// Member turns running at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_turns: Option<u32>,
    /// Workflow-member runs active at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_runs: Option<u32>,
    /// Agents members may run; any when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agents: Option<Vec<AgentName>>,
}

const MIN_WINDOW_SECS: u64 = 60;
const MAX_WINDOW_SECS: u64 = 31 * 24 * 60 * 60;

impl Governance {
    /// Static checks, including nesting under the swarm's own budget.
    pub fn validate(&self, swarm_budget: Option<f64>) -> Result<(), String> {
        let check_caps = |at: &str, caps: &[RollingCap]| -> Result<(), String> {
            for cap in caps {
                let secs = cap.window.as_secs();
                if !(MIN_WINDOW_SECS..=MAX_WINDOW_SECS).contains(&secs) {
                    return Err(format!("{at}: rolling window must be 1m to 31d"));
                }
                if !cap.usd.is_finite() || cap.usd <= 0.0 {
                    return Err(format!("{at}: rolling usd must be positive"));
                }
            }
            Ok(())
        };
        check_caps("rolling", &self.rolling)?;
        let mut explicit = 0.0;
        for (key, allocation) in &self.members {
            let at = format!("members.{key}");
            if key != "*" {
                let alias = key.strip_prefix("role:").unwrap_or(key);
                super::validate_swarm_alias(alias).map_err(|e| format!("{at}: {e}"))?;
            }
            check_caps(&at, &allocation.rolling)?;
            if let Some(usd) = allocation.budget_usd {
                if !usd.is_finite() || usd <= 0.0 {
                    return Err(format!("{at}.budgetUsd must be positive"));
                }
                if swarm_budget.is_some_and(|total| usd > total) {
                    return Err(format!("{at}.budgetUsd exceeds the swarm budget"));
                }
                if !key.starts_with("role:") && key != "*" {
                    explicit += usd;
                }
            }
        }
        if let Some(total) = swarm_budget
            && explicit > total + 1e-9
        {
            return Err(format!(
                "member allocations sum to {explicit:.4} USD, past the swarm budget {total:.4}"
            ));
        }
        for (name, value) in [
            ("maxConcurrentTurns", self.max_concurrent_turns),
            ("maxConcurrentRuns", self.max_concurrent_runs),
        ] {
            if value == Some(0) {
                return Err(format!("{name} must be at least 1"));
            }
        }
        Ok(())
    }

    /// The allocations that govern `alias`, most specific first, each with
    /// the aliases it pools.
    fn allocations_for<'a>(
        &'a self,
        alias: &'a str,
        all_aliases: &[String],
    ) -> Vec<(&'a str, &'a Allocation, Option<Vec<String>>)> {
        let mut out = Vec::new();
        if let Some(a) = self.members.get(alias) {
            out.push((alias, a, Some(vec![alias.to_owned()])));
        }
        for (key, a) in &self.members {
            if let Some(role) = key.strip_prefix("role:")
                && super::machine::alias_in_role(alias, role)
            {
                let pooled = all_aliases
                    .iter()
                    .filter(|m| super::machine::alias_in_role(m, role))
                    .cloned()
                    .collect();
                out.push((key.as_str(), a, Some(pooled)));
            }
        }
        if let Some(a) = self.members.get("*") {
            out.push(("*", a, None));
        }
        out
    }
}

fn exceeded(detail: String, code: &str, remaining: f64) -> Problem {
    Problem::new(ProblemKind::BudgetExceeded)
        .with_detail(detail)
        .with_extra("code", json!(code))
        .with_extra("remainingUsd", json!(remaining.max(0.0)))
}

/// Loads a swarm's governance.
pub(crate) async fn load(
    conn: &mut PgConnection,
    swarm: &str,
) -> Result<Option<Governance>, Problem> {
    let Some(spec) = store::get(conn, swarm).await.map_err(unavailable)? else {
        return Ok(None);
    };
    serde_json::from_value(spec).map(Some).map_err(|e| {
        Problem::new(ProblemKind::Internal).with_detail(format!("governance unreadable: {e}"))
    })
}

/// Checks a member turn against its swarm's governance; returns the most
/// USD the turn may reserve, if governance bounds it. The swarm row is
/// locked by the caller, so concurrent reservations serialize.
pub(crate) async fn turn_headroom(
    conn: &mut PgConnection,
    swarm: &str,
    alias: Option<&str>,
) -> Result<Option<f64>, Problem> {
    let Some(gov) = load(conn, swarm).await? else {
        return Ok(None);
    };
    if let Some(max) = gov.max_concurrent_turns {
        let running = store::running_turns(conn, swarm)
            .await
            .map_err(unavailable)?;
        if running >= i64::from(max) {
            return Err(Problem::new(ProblemKind::QuotaExceeded)
                .with_detail(format!("swarm {swarm} runs {running} turns (max {max})"))
                .with_extra("code", json!("swarm_concurrency")));
        }
    }
    let now = Utc::now();
    let mut headroom: Option<f64> = None;
    let mut clamp = |left: f64| headroom = Some(headroom.map_or(left, |h: f64| h.min(left)));
    let window_left = |cap: &RollingCap, spent: f64, reserved: f64| cap.usd - spent - reserved;
    let reserved_all = store::reserved(conn, swarm, None)
        .await
        .map_err(unavailable)?;
    for cap in &gov.rolling {
        let since =
            now - TimeDelta::seconds(i64::try_from(cap.window.as_secs()).unwrap_or(i64::MAX));
        let spent = store::spent_since(conn, swarm, None, Some(since))
            .await
            .map_err(unavailable)?;
        let left = window_left(cap, spent, reserved_all);
        if left <= 0.0 {
            return Err(exceeded(
                format!(
                    "swarm {swarm} spent {spent:.4} USD of its rolling {:.4}",
                    cap.usd
                ),
                "swarm_rolling_cap",
                left,
            ));
        }
        clamp(left);
    }
    if let Some(alias) = alias {
        let aliases: Vec<String> = sqlx::query_scalar(
            "SELECT swarm_alias FROM sessions WHERE swarm_id = $1 AND swarm_alias IS NOT NULL \
             AND state <> 'closed'",
        )
        .bind(swarm)
        .fetch_all(&mut *conn)
        .await
        .map_err(unavailable)?;
        for (key, allocation, pooled) in gov.allocations_for(alias, &aliases) {
            // `*` allocates to each member on its own.
            let pooled = pooled.unwrap_or_else(|| vec![alias.to_owned()]);
            let reserved = store::reserved(conn, swarm, Some(&pooled))
                .await
                .map_err(unavailable)?;
            if let Some(total) = allocation.budget_usd {
                let spent = store::spent_since(conn, swarm, Some(&pooled), None)
                    .await
                    .map_err(unavailable)?;
                let left = total - spent - reserved;
                if left <= 0.0 {
                    return Err(exceeded(
                        format!("members.{key} spent {spent:.4} USD of its {total:.4}"),
                        "member_allocation_exhausted",
                        left,
                    ));
                }
                clamp(left);
            }
            for cap in &allocation.rolling {
                let since = now
                    - TimeDelta::seconds(i64::try_from(cap.window.as_secs()).unwrap_or(i64::MAX));
                let spent = store::spent_since(conn, swarm, Some(&pooled), Some(since))
                    .await
                    .map_err(unavailable)?;
                let left = window_left(cap, spent, reserved);
                if left <= 0.0 {
                    return Err(exceeded(
                        format!(
                            "members.{key} spent {spent:.4} USD of its rolling {:.4}",
                            cap.usd
                        ),
                        "member_rolling_cap",
                        left,
                    ));
                }
                clamp(left);
            }
        }
    }
    Ok(headroom)
}

/// Refuses a member whose agent the swarm's governance does not allow.
pub(crate) async fn check_member_agent(
    conn: &mut PgConnection,
    swarm: &str,
    agent: &AgentName,
) -> Result<(), Problem> {
    if let Some(gov) = load(conn, swarm).await?
        && let Some(agents) = &gov.agents
        && !agents.contains(agent)
    {
        return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
            "swarm {swarm} governance does not allow agent {agent}"
        )));
    }
    Ok(())
}

/// Usage against each cap, for reads.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GovernanceView {
    /// The spec.
    pub spec: Governance,
    /// Usage now.
    pub usage: Value,
}

impl Swarms {
    /// Sets the priority and fairness key of the swarm's turns, at once also
    /// for those that wait.
    pub async fn rank(
        &self,
        principal: &Principal,
        id: &SwarmId,
        rank: &crate::places::Rank,
    ) -> Result<(), Problem> {
        rank.check(principal)?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = super::load_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, &swarm, &caller).await?;
        let what = daimyo_store::lease_groups::Ranked::Swarm(id.as_str());
        rank.set(&mut tx, &swarm.org_id, what).await?;
        tx.commit().await.map_err(unavailable)
    }

    /// `PUT /v1/swarms/{id}/governance`.
    pub async fn put_governance(
        &self,
        principal: &Principal,
        id: &SwarmId,
        spec: &Governance,
    ) -> Result<GovernanceView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        let view = self
            .put_governance_in(&mut tx, principal, &caller, &swarm, spec)
            .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    /// [`Swarms::put_governance`] on a locked swarm inside the caller's
    /// transaction.
    pub(crate) async fn put_governance_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        caller: &daimyo_authz::AuthzContext,
        swarm: &daimyo_store::swarms::SwarmRow,
        spec: &Governance,
    ) -> Result<GovernanceView, Problem> {
        authorize_swarm(&self.deps, principal, Action::SwarmManage, swarm, caller).await?;
        spec.validate(swarm.budget_usd)
            .map_err(|e| Problem::new(ProblemKind::InvalidInput).with_detail(e))?;
        store::put(
            &mut *tx,
            &swarm.id,
            &swarm.org_id,
            &serde_json::to_value(spec).unwrap_or_default(),
            &principal.sub(),
        )
        .await
        .map_err(unavailable)?;
        governance_view(&mut *tx, &swarm.id, spec.clone()).await
    }

    /// `GET /v1/swarms/{id}/governance`.
    pub async fn governance(
        &self,
        principal: &Principal,
        id: &SwarmId,
    ) -> Result<GovernanceView, Problem> {
        self.get(principal, id).await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let spec = load(&mut conn, id.as_str()).await?.unwrap_or_default();
        governance_view(&mut conn, id.as_str(), spec).await
    }
}

async fn governance_view(
    conn: &mut PgConnection,
    swarm: &str,
    spec: Governance,
) -> Result<GovernanceView, Problem> {
    let now = Utc::now();
    let mut rolling = Vec::new();
    for cap in &spec.rolling {
        let since =
            now - TimeDelta::seconds(i64::try_from(cap.window.as_secs()).unwrap_or(i64::MAX));
        let spent = store::spent_since(conn, swarm, None, Some(since))
            .await
            .map_err(unavailable)?;
        rolling.push(json!({"window": cap.window, "usd": cap.usd, "spentUsd": spent}));
    }
    let usage = json!({
        "spentUsd": store::spent_since(conn, swarm, None, None).await.map_err(unavailable)?,
        "reservedUsd": store::reserved(conn, swarm, None).await.map_err(unavailable)?,
        "runningTurns": store::running_turns(conn, swarm).await.map_err(unavailable)?,
        "activeRuns": store::active_runs(conn, swarm).await.map_err(unavailable)?,
        "rolling": rolling,
    });
    Ok(GovernanceView { spec, usage })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gov(v: Value) -> Governance {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn allocations_nest_under_the_swarm_budget() {
        let ok = gov(
            json!({"members": {"a": {"budgetUsd": 2.0}, "b": {"budgetUsd": 3.0},
                                         "role:builder": {"budgetUsd": 4.0}}}),
        );
        assert!(ok.validate(Some(5.0)).is_ok());
        let over = gov(json!({"members": {"a": {"budgetUsd": 3.0}, "b": {"budgetUsd": 3.0}}}));
        assert!(over.validate(Some(5.0)).unwrap_err().contains("sum"));
        let big = gov(json!({"members": {"*": {"budgetUsd": 6.0}}}));
        assert!(big.validate(Some(5.0)).is_err());
        assert!(big.validate(None).is_ok());
    }

    #[test]
    fn rolling_windows_and_concurrency_are_bounded() {
        assert!(
            gov(json!({"rolling": [{"window": "30s", "usd": 1.0}]}))
                .validate(None)
                .is_err()
        );
        assert!(
            gov(json!({"rolling": [{"window": "1h", "usd": 0.0}]}))
                .validate(None)
                .is_err()
        );
        assert!(
            gov(json!({"rolling": [{"window": "1h", "usd": 1.0}]}))
                .validate(None)
                .is_ok()
        );
        assert!(
            gov(json!({"maxConcurrentTurns": 0}))
                .validate(None)
                .is_err()
        );
        assert!(serde_json::from_value::<Governance>(json!({"nope": 1})).is_err());
    }

    #[test]
    fn a_member_is_governed_by_its_alias_role_and_star_allocations() {
        let g = gov(json!({"members": {"builder-1": {"budgetUsd": 1.0},
            "role:builder": {"budgetUsd": 2.0}, "*": {"budgetUsd": 0.5}}}));
        let all = vec![
            "builder-1".to_owned(),
            "builder-2".to_owned(),
            "lead".to_owned(),
        ];
        let found = g.allocations_for("builder-1", &all);
        assert_eq!(found.len(), 3);
        assert_eq!(
            found[1].2.as_ref().unwrap().len(),
            2,
            "the role pools its members"
        );
        assert_eq!(g.allocations_for("lead", &all).len(), 1);
    }
}
