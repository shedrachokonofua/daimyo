//! Machine `call` effects, out of band (INV-CALL-1).
//!
//! The kernel decided the whole request (`daimyo_machine::eval`'s
//! `Effect::Call`) and the decision's transaction put it in the effects
//! outbox. A worker claims it for its timeout, commits, re-authorizes the
//! machine's principal against its host with Cedar, narrows the host's
//! grants by the state's capabilities (INV-CAPS-1), and makes the call
//! with no transaction open, through the [`CallExecutor`] (the workflow
//! `call` executor: grant path prefixes and MCP tool policy, the grant's
//! credential, no redirects, bounded body, timeout). Ambiguous mutations wait for reconciliation. Replayable calls retry
//! with bounded backoff; every attempt
//! sends `Idempotency-Key: <instance>:<journal seq>:<ordinal>`. The end
//! reaches the machine once as `callEnded` (dedupe `call:<key>`); an
//! instance that is no longer active discards it.

use std::sync::Arc;
use std::time::Duration;

use CallFailure::{Ambiguous, Refused, Retryable};
use daimyo_store::machines::{self, EffectRow, InstanceRow};
use daimyo_types::crd::{AgentTrust, GrantSpec};
pub use daimyo_types::machine::CallFailure;
use daimyo_types::machine::{AuthorKind, Capabilities, EventKind};
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
use serde_json::{Value, json};
use sqlx::PgConnection;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::EngineDeps;
use crate::session::unavailable;

/// Identity of the machine host initiating a 0-LLM `call` effect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallCaller {
    /// Organization owning the machine host.
    pub org: String,
    /// Project owning the machine host.
    pub project: String,
    /// Subject prefix: `"swarm"` or `"session"`.
    pub kind: &'static str,
    /// Agent name (`grantsFrom` agent for swarms, session agent for sessions).
    pub caller: String,
    /// Bare swarm id or session id.
    pub run: String,
    /// Swarm id when the host is a swarm or a swarm member session.
    pub swarm_id: Option<String>,
}

/// Makes one attempt of a machine's call.
#[async_trait::async_trait]
pub trait CallExecutor: Send + Sync {
    /// Calls `request` (`grant`, `method`, `path`, `headers`, `body`,
    /// `tool`, `arguments`) against its grant among `grants`, within
    /// `timeout`, on behalf of `caller`. Report an ambiguous failure whenever
    /// the target might have applied the request, regardless of retry policy.
    async fn call(
        &self,
        caller: &CallCaller,
        grants: &[GrantSpec],
        request: &Value,
        timeout: Duration,
    ) -> Result<Value, CallFailure>;
}

/// Calls claimed per pass.
const BATCH: i64 = 16;
/// How long a claim holds: the longest timeout plus a margin.
const CLAIM: Duration = Duration::from_secs(daimyo_machine::eval::MAX_CALL_TIMEOUT_SECS + 30);
/// Longest backoff between attempts.
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// One pass: claims due calls and makes them concurrently. Returns whether
/// it did anything.
pub async fn tick(deps: &Arc<EngineDeps>, executor: &dyn CallExecutor) -> Result<bool, Problem> {
    let claimed = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        machines::claim_calls(&mut conn, BATCH, CLAIM)
            .await
            .map_err(unavailable)?
    };
    let worked = !claimed.is_empty();
    let results =
        futures::future::join_all(claimed.iter().map(|e| run_one(deps, executor, e))).await;
    for (effect, result) in claimed.iter().zip(results) {
        if let Err(problem) = result {
            warn!(
                effect = effect.id,
                ?problem,
                "machine call did not finish; its claim lapses"
            );
        }
    }
    Ok(worked)
}

/// The background loop.
pub async fn run(
    deps: Arc<EngineDeps>,
    executor: Arc<dyn CallExecutor>,
    shutdown: CancellationToken,
) {
    let mut idle = Duration::from_millis(250);
    loop {
        let worked = match tick(&deps, executor.as_ref()).await {
            Ok(worked) => worked,
            Err(problem) => {
                warn!(?problem, "machine call tick failed");
                false
            }
        };
        idle = if worked {
            Duration::from_millis(50)
        } else {
            (idle * 2).min(Duration::from_secs(2))
        };
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(idle) => {}
        }
    }
}

/// retry_call parks a reconcile claim as uncertain. Only an ambiguous
/// outcome takes that path, even if the retry budget is exhausted.
fn keep_pending(failure: &CallFailure, reconcile: bool, attempts_left: bool) -> bool {
    match failure {
        Refused(_) => false,
        Retryable(_) => !reconcile && attempts_left,
        Ambiguous(_) => reconcile || attempts_left,
    }
}

async fn run_one(
    deps: &Arc<EngineDeps>,
    executor: &dyn CallExecutor,
    effect: &EffectRow,
) -> Result<(), Problem> {
    let body = &effect.effect;
    let key = effect.effect_key();
    let attempts = i32::try_from(body["attempts"].as_u64().unwrap_or(1)).unwrap_or(1);
    let timeout = Duration::from_secs(
        body["timeoutSecs"]
            .as_u64()
            .unwrap_or(daimyo_machine::eval::CALL_TIMEOUT_SECS),
    );
    let prepared = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        let Some(instance) = machines::get(&mut conn, &effect.instance_id)
            .await
            .map_err(unavailable)?
        else {
            return Ok(());
        };
        if instance.status != "active" {
            // INV-INBOX-3: a stopped machine hears nothing more; the call
            // is not made.
            let discarded = json!({"discarded": instance.status});
            machines::finish_call(&mut conn, effect, &discarded, None)
                .await
                .map_err(unavailable)?;
            return Ok(());
        }
        prepare(deps, &mut conn, &instance, body).await
    };
    let outcome = match prepared {
        Ok((grants, token, call_caller)) => {
            let mut request = body["request"].clone();
            if request["headers"].is_null() {
                request["headers"] = json!({});
            }
            if let Some(headers) = request["headers"].as_object_mut() {
                headers.retain(|name, _| {
                    !name.eq_ignore_ascii_case("idempotency-key")
                        && !name.eq_ignore_ascii_case("x-daimyo-fence-token")
                });
                if let Some(token) = token
                    && grants
                        .iter()
                        .any(|g| g.http.is_some() && body["request"]["grant"] == g.name)
                {
                    headers.insert("X-Daimyo-Fence-Token".into(), json!(token.to_string()));
                }
                headers.insert("Idempotency-Key".into(), json!(key));
            }
            let request_future = executor.call(&call_caller, &grants, &request, timeout);
            tokio::pin!(request_future);
            loop {
                let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
                if !machines::owns_call(&mut conn, effect)
                    .await
                    .map_err(unavailable)?
                {
                    return Ok(());
                }
                drop(conn);
                tokio::select! {
                    result=&mut request_future => break result,
                    ()=tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
        }
        Err(failure) => Err(failure),
    };
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    // Serialize settlement with host shutdown and turn cancellation. If a
    // stop holds the instance, the following UPDATE gets a fresh snapshot
    // after it commits. Never hold this lock across the remote call.
    let Some(instance) = machines::lock(&mut tx, &effect.instance_id)
        .await
        .map_err(unavailable)?
    else {
        return Ok(());
    };
    match outcome {
        Err(failure) if keep_pending(&failure, effect.reconcile, effect.attempts < attempts) => {
            let backoff = Duration::from_secs(1u64 << effect.attempts.clamp(0, 6)).min(MAX_BACKOFF);
            machines::retry_call(&mut tx, effect, &failure.to_string(), backoff)
                .await
                .map_err(unavailable)?;
        }
        outcome => {
            let (ok, result, error) = match outcome {
                Ok(result) => (true, result, None),
                Err(failure) => (false, Value::Null, Some(failure.to_string())),
            };
            let summary = json!({"ok": ok, "attempts": effect.attempts});
            if machines::finish_call(&mut tx, effect, &summary, error.as_deref())
                .await
                .map_err(unavailable)?
            {
                deliver_end(&mut tx, &instance, effect, &key, ok, result, error).await?;
            }
        }
    }
    tx.commit().await.map_err(unavailable)
}

/// Re-authorizes the machine's principal on its host and returns the host's
/// grants narrowed by the state's capabilities alongside the caller identity.
async fn prepare(
    deps: &Arc<EngineDeps>,
    conn: &mut PgConnection,
    instance: &InstanceRow,
    body: &Value,
) -> Result<(Vec<GrantSpec>, Option<i64>, CallCaller), CallFailure> {
    let refused = |e: Problem| Refused(e.detail.unwrap_or_else(|| format!("{:?}", e.kind)));
    let principal: Principal = serde_json::from_value(instance.principal.clone())
        .map_err(|e| Refused(format!("the machine's principal is unreadable: {e}")))?;
    let caller = crate::admission::caller_context(conn, &principal).await;
    let (grants, call_caller): (Vec<GrantSpec>, CallCaller) = match instance.host_kind.as_str() {
        "swarm" => {
            let id: daimyo_types::ids::SwarmId = instance
                .host_id
                .parse()
                .map_err(|e| Refused(format!("{e}")))?;
            let row = daimyo_store::swarms::get(conn, &id)
                .await
                .map_err(|e| Refused(e.to_string()))?
                .ok_or_else(|| Refused(format!("swarm {id} is gone")))?;
            crate::swarm::authorize_swarm_row(
                deps,
                &principal,
                daimyo_authz::Action::SwarmManage,
                &row,
                &caller,
            )
            .await
            .map_err(refused)?;
            let agent = machines::call_grants_from(conn, &instance.id)
                .await
                .map_err(|e| Refused(e.to_string()))?
                .ok_or_else(|| Refused("the swarm machine has no grantsFrom".into()))?;
            let grants = authorize_grants_from(deps, conn, &principal, &row, &agent)
                .await
                .map_err(refused)?;
            let call_caller = CallCaller {
                org: row.org_id.clone(),
                project: row.project.clone(),
                kind: "swarm",
                caller: agent,
                run: row.id.clone(),
                swarm_id: Some(row.id.clone()),
            };
            (grants, call_caller)
        }
        _ => {
            let id: daimyo_types::ids::SessionId = instance
                .host_id
                .parse()
                .map_err(|e| Refused(format!("{e}")))?;
            let row = daimyo_store::sessions::get(conn, &id)
                .await
                .map_err(|e| Refused(e.to_string()))?
                .ok_or_else(|| Refused(format!("session {id} is gone")))?;
            crate::session::authorize_session_row(
                deps,
                &principal,
                daimyo_authz::Action::SessionUse,
                &row,
                &caller,
            )
            .await
            .map_err(refused)?;
            let agent = daimyo_store::agents::get(conn, &row.org_id, &row.agent)
                .await
                .map_err(|e| Refused(e.to_string()))?
                .ok_or_else(|| Refused(format!("agent {} is gone", row.agent)))?;
            let live: Vec<GrantSpec> =
                serde_json::from_value(agent.spec["grants"].clone()).unwrap_or_default();
            let authority = daimyo_store::grant_state::get_session(conn, &id)
                .await
                .map_err(|e| Refused(e.to_string()))?
                .filter(|a| a.drain_state == daimyo_store::grant_state::GrantDrainState::Active)
                .ok_or_else(|| Refused("session grants are revoked or unavailable".into()))?;
            let grants = match authority.effective_grants {
                Some(scope) => {
                    daimyo_types::grant_scope::narrow_grants(&live, &scope).map_err(Refused)?
                }
                None => live,
            };
            let call_caller = CallCaller {
                org: row.org_id.clone(),
                project: row.project.clone(),
                kind: "session",
                caller: row.agent.clone(),
                run: row.id.clone(),
                swarm_id: row.swarm_id.clone(),
            };
            (grants, call_caller)
        }
    };
    let capabilities: Capabilities = serde_json::from_value(body["capabilities"].clone())
        .map_err(|e| Refused(format!("the call's capabilities are unreadable: {e}")))?;
    let usable: Vec<GrantSpec> = grants
        .into_iter()
        .filter(|g| g.http.is_some() != g.mcp.is_some())
        .collect();
    let grants = daimyo_machine::caps::apply_to_grants(&capabilities, &usable).map_err(Refused)?;
    // Never transfer queued work to a newer grant of the same name.
    let token = if let Some(name) = body["fence"].as_str() {
        let held = daimyo_store::leases::active_token(conn, &instance.id, name)
            .await
            .map_err(|_| Refused("cannot verify the call lease".into()))?;
        Some(
            held.filter(|token| Some(*token) == body["fenceToken"].as_i64())
                .ok_or_else(|| {
                    Refused(format!(
                        "lease {name} is no longer held with the original fence"
                    ))
                })?,
        )
    } else {
        None
    };
    Ok((grants, token, call_caller))
}

/// The grants of `agent` in `swarm`'s project. `principal` borrows the
/// agent's credentials, so it must be allowed to invoke every operation of
/// the agent (Cedar `agent::invoke`; an agent declaring none serves `ask`).
pub(crate) async fn authorize_grants_from(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    swarm: &daimyo_store::swarms::SwarmRow,
    agent: &str,
) -> Result<Vec<GrantSpec>, Problem> {
    use daimyo_types::problem::ProblemKind;
    let name: daimyo_types::ids::AgentName = agent.parse().map_err(|e| {
        Problem::new(ProblemKind::InvalidInput).with_detail(format!("grantsFrom: {e}"))
    })?;
    let row = daimyo_store::agents::get(conn, &swarm.org_id, agent)
        .await
        .map_err(unavailable)?
        .filter(|row| row.project == swarm.project)
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!(
                "grantsFrom: no agent {agent} in project {}",
                swarm.project
            ))
        })?;
    let spec: daimyo_types::crd::AgentSpec = serde_json::from_value(row.spec.clone())
        .map_err(|e| unavailable(format!("agent {agent} is unreadable: {e}")))?;
    let mut operations: Vec<String> = spec.operations.iter().map(|o| o.name.to_string()).collect();
    if operations.is_empty() {
        operations.push("ask".to_owned());
    }
    let caller = crate::admission::caller_context(conn, principal).await;
    for operation in operations {
        let decision = crate::admission::authorize_resource(
            deps,
            principal,
            daimyo_authz::Action::AgentInvoke,
            daimyo_authz::Resource::Operation {
                org: swarm.org().map_err(unavailable)?,
                project: swarm.project_name().map_err(unavailable)?,
                agent: name.clone(),
                operation: operation.parse().map_err(unavailable)?,
            },
            &caller,
            None,
        )
        .await?;
        if !decision.allowed {
            return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
                "grantsFrom: the principal may not invoke {agent}/{operation}"
            )));
        }
    }
    Ok(spec.grants)
}

/// Delivers `callEnded` to the machine once, unless it stopped meanwhile.
pub(super) async fn deliver_end(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    effect: &EffectRow,
    key: &str,
    ok: bool,
    result: Value,
    error: Option<String>,
) -> Result<(), Problem> {
    let body = &effect.effect;
    if instance.status != "active" {
        return Ok(());
    }
    super::deliver(
        conn,
        instance,
        EventKind::CallEnded,
        body["name"].as_str().map(str::to_owned),
        json!({"ok": ok, "result": result, "error": error, "attempts": effect.attempts,
               "grant": body["request"]["grant"], "key": key}),
        AuthorKind::Engine,
        // The result is what an outside system said.
        AgentTrust::External,
        Some(format!(
            "call:{}",
            body["request"]["grant"].as_str().unwrap_or("?")
        )),
        0,
        Some(format!("call:{key}")),
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ambiguity_outlives_the_retry_budget_only_for_reconcile_claims() {
        let unknown = Ambiguous("outcome unknown".into());
        let limited = Retryable("rate limited".into());
        let refused = Refused("grant denied".into());
        for attempts_left in [false, true] {
            assert!(keep_pending(&unknown, true, attempts_left));
            assert!(!keep_pending(&limited, true, attempts_left));
            assert!(!keep_pending(&refused, true, attempts_left));

            assert_eq!(keep_pending(&unknown, false, attempts_left), attempts_left);
            assert_eq!(keep_pending(&limited, false, attempts_left), attempts_left);
            assert!(!keep_pending(&refused, false, attempts_left));
        }
    }
}
