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
    /// Check a receipt read against the same transport policy as a dispatch.
    /// Custom transports must explicitly opt in.
    fn authorize_operation(&self, _grant: &GrantSpec, _path: &str) -> Result<(), CallFailure> {
        Err(Refused("transport cannot authorize operation reads".into()))
    }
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
/// Upper bound for a claim. The store uses each safe read's own timeout.
const CLAIM: Duration = Duration::from_secs(
    daimyo_machine::eval::MAX_CALL_TIMEOUT_SECS + machines::CALL_CLAIM_MARGIN.as_secs(),
);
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

// The grant is an authorization path, not part of the logical request.
// Match the HTTP transport's defaults and exclude host-owned headers.
fn request_signature(
    grant: &daimyo_types::crd::HttpGrant,
    request: &Value,
    kind: &Value,
) -> String {
    let mut base = grant.base_url.clone();
    base.set_query(None);
    base.set_fragment(None);
    let method = request["method"]
        .as_str()
        .unwrap_or("GET")
        .trim()
        .to_ascii_uppercase();
    let path = request["path"].as_str().unwrap_or("/");
    let mut headers: Vec<_> = request["headers"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(k, _)| {
            !k.eq_ignore_ascii_case("idempotency-key")
                && !k.eq_ignore_ascii_case("x-daimyo-fence-token")
        })
        .map(|(k, v)| (k.to_ascii_lowercase(), v))
        .collect();
    // Preserve distinct entries even if a caller repeats a header with
    // different casing. A map would silently discard one value.
    headers.sort_by(|a, b| a.0.cmp(&b.0));
    super::def_hash(&json!([
        base.as_str().trim_end_matches('/'),
        method,
        path,
        headers,
        request.get("body").is_some(),
        request["body"],
        kind
    ]))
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
        if instance.status == "faulted"
            && body.get("every").is_none()
            && body.get("probeFor").is_none()
        {
            return Ok(());
        }
        if !matches!(instance.status.as_str(), "active" | "faulted")
            || (body.get("every").is_some() && body["visit"] != instance.snapshot["visit"])
        {
            // INV-INBOX-3: a stopped machine hears nothing more; the call
            // is not made.
            let discarded = json!({"discarded": instance.status});
            machines::finish_call(&mut conn, effect, &discarded, None)
                .await
                .map_err(unavailable)?;
            return Ok(());
        }
        prepare(deps, conn, &instance, body).await
    };
    let mut mismatch = false;
    let outcome = 'dispatch: {
        match prepared {
            Ok((grants, token, call_caller)) => {
                let mut request = body["request"].clone();
                let mut dispatch_key = key.clone();
                if let Some(spec) = body.get("mutation") {
                    let Some(grant) = grants
                        .iter()
                        .find(|g| g.name == request["grant"] && g.http.is_some())
                    else {
                        break 'dispatch Err(Refused("mutation grant unavailable".into()));
                    };
                    if let Err(err) =
                        executor.authorize_operation(grant, request["path"].as_str().unwrap_or("/"))
                    {
                        break 'dispatch Err(err);
                    }
                    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
                    let Some(current) = machines::lock(&mut tx, &effect.instance_id)
                        .await
                        .map_err(unavailable)?
                    else {
                        return Ok(());
                    };
                    if current.status != "active"
                        || !machines::owns_call(&mut tx, effect)
                            .await
                            .map_err(unavailable)?
                    {
                        return Ok(());
                    }
                    let resource = spec["resource"].as_str().unwrap_or_default();
                    dispatch_key = super::def_hash(&json!([
                        current.org_id,
                        resource,
                        spec["operation"],
                        spec["inputs"],
                        spec["generation"]
                    ]));
                    let signature = request_signature(
                        grant.http.as_ref().expect("HTTP grant selected above"),
                        &request,
                        &spec["kind"],
                    );
                    let inserted=sqlx::query("INSERT INTO machine_operations(org_id,operation_key,resource,identity_spec,request_hash,instance_id,effect_id,status)
                    VALUES($1,$2,$3,$4,$5,$6,$7,'pending') ON CONFLICT DO NOTHING")
                    .bind(&current.org_id).bind(&dispatch_key).bind(&*daimyo_store::jsonb::text(resource))
                    .bind(&*daimyo_store::jsonb::value(spec).map_err(unavailable)?).bind(&signature)
                    .bind(&current.id).bind(effect.id).execute(&mut *tx).await.map_err(unavailable)?.rows_affected();
                    if inserted == 0 {
                        let prior:Option<(String,String,Option<Value>,i64)>=sqlx::query_as(
                            "SELECT request_hash,status,result,effect_id FROM machine_operations WHERE org_id=$1 AND operation_key=$2")
                            .bind(&current.org_id).bind(&dispatch_key).fetch_optional(&mut *tx).await.map_err(unavailable)?;
                        match prior {
                            Some((hash, _, _, _)) if hash != signature => {
                                mismatch = true;
                                break 'dispatch Err(Refused(
                                    "operation identity reused with different parameters".into(),
                                ));
                            }
                            Some((_, status, _, owner))
                                if status == "pending" && owner == effect.id => {}
                            Some((_, status, result, _)) if status == "applied" => {
                                break 'dispatch Ok(result.unwrap_or(Value::Null));
                            }
                            Some((_, status, _, _)) if status == "refused" => {
                                break 'dispatch Err(Refused(
                                    "operation previously refused".into(),
                                ));
                            }
                            _ => {
                                machines::defer_call(&mut tx, effect)
                                    .await
                                    .map_err(unavailable)?;
                                return tx.commit().await.map_err(unavailable);
                            }
                        }
                    }
                    tx.commit().await.map_err(unavailable)?;
                }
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
                    headers.insert("Idempotency-Key".into(), json!(dispatch_key));
                }
                // Never issue a conditional mutation without first checking the
                // same precondition via GET. The target must enforce it again
                // on the write, since reality can change between requests.
                if body["mutation"]["kind"] == "ensure" {
                    let Some(tag) = request["headers"]
                        .as_object()
                        .and_then(|h| h.iter().find(|(k, _)| k.eq_ignore_ascii_case("if-match")))
                        .and_then(|(_, v)| v.as_str())
                        .filter(|v| v.starts_with('"') && v.ends_with('"'))
                    else {
                        break 'dispatch Err(Refused("ensure requires a strong entity tag".into()));
                    };
                    let probe = json!({"method":"GET","grant":request["grant"],"path":request["path"],"headers":{"If-Match":tag}});
                    if let Err(error) = executor.call(&call_caller, &grants, &probe, timeout).await
                    {
                        // Failure of the read never proves a previous write failed.
                        break 'dispatch Err(match error {
                            Refused(e) => Refused(e),
                            _ => Retryable("precondition probe unavailable".into()),
                        });
                    }
                }
                // Unattended MCP probes (readOnly v2 calls and `every` probes)
                // must pass explicit grant-level readOnly classification.
                if let Some(tool) = request["tool"].as_str()
                    && (body["readOnly"].as_bool() == Some(true) || body.get("every").is_some())
                {
                    let Some(grant_name) = request["grant"].as_str() else {
                        break 'dispatch Err(Refused(
                            "unattended MCP call missing grant name".into(),
                        ));
                    };
                    let Some(mcp) = grants
                        .iter()
                        .find(|g| g.name == grant_name)
                        .and_then(|g| g.mcp.as_ref())
                    else {
                        break 'dispatch Err(Refused(format!(
                            "mcp grant {grant_name:?} is revoked or unavailable"
                        )));
                    };
                    if let Err(reason) = mcp.is_unattended_read_tool(tool) {
                        break 'dispatch Err(Refused(format!(
                            "mcp tool {grant_name}.{tool} refused for unattended read: {reason}"
                        )));
                    }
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
        }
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
    if body.get("mutation").is_some()
        && let Err(failure) = &outcome
    {
        let ambiguous = matches!(failure, Ambiguous(_));
        let unresolved:Option<bool>=sqlx::query_scalar(
            "UPDATE machine_operations SET ambiguous=ambiguous OR $2 WHERE effect_id=$1 AND status='pending'
             AND EXISTS(SELECT FROM machine_effects WHERE id=$1 AND attempts=$3 AND claimed_until>clock_timestamp()
                 AND status='pending' AND NOT dispatch_canceled FOR UPDATE)
             RETURNING ambiguous").bind(effect.id).bind(ambiguous).bind(effect.attempts)
            .fetch_optional(&mut *tx).await.map_err(unavailable)?;
        // A refusal on a later attempt (e.g. an ensure precondition now
        // fails) cannot prove the first dispatch did not take effect.
        if unresolved == Some(true)
            && (effect.reconcile || effect.attempts >= attempts || matches!(failure, Refused(_)))
        {
            machines::park_call(&mut tx, effect, &failure.to_string())
                .await
                .map_err(unavailable)?;
            if mismatch {
                daimyo_store::supervision::fault(&mut tx, &instance.id, "operationConflict", None)
                    .await
                    .map_err(unavailable)?;
            }
            return tx.commit().await.map_err(unavailable);
        }
    }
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
            let mut summary = json!({"ok": ok, "attempts": effect.attempts});
            if body.get("mutation").is_some() || body.get("probeFor").is_some() {
                summary["receipt"] = result.clone();
            }
            if machines::finish_call(&mut tx, effect, &summary, error.as_deref())
                .await
                .map_err(unavailable)?
            {
                if mismatch {
                    daimyo_store::supervision::fault(
                        &mut tx,
                        &instance.id,
                        "operationConflict",
                        None,
                    )
                    .await
                    .map_err(unavailable)?;
                }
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
    mut conn: sqlx::pool::PoolConnection<sqlx::Postgres>,
    instance: &InstanceRow,
    body: &Value,
) -> Result<(Vec<GrantSpec>, Option<i64>, CallCaller), CallFailure> {
    let refused = |e: Problem| Refused(e.detail.unwrap_or_else(|| format!("{:?}", e.kind)));
    // Authorizations write to a separate pool. Keep engine checkouts local to the reads.
    let read = || async {
        deps.store
            .engine_conn()
            .await
            .map_err(|err| Retryable(err.to_string()))
    };
    let principal: Principal = serde_json::from_value(instance.principal.clone())
        .map_err(|e| Refused(format!("the machine's principal is unreadable: {e}")))?;
    let caller = crate::admission::caller_context(&mut conn, &principal).await;
    let (grants, call_caller): (Vec<GrantSpec>, CallCaller) = match instance.host_kind.as_str() {
        "swarm" => {
            let id: daimyo_types::ids::SwarmId = instance
                .host_id
                .parse()
                .map_err(|e| Refused(format!("{e}")))?;
            let row = daimyo_store::swarms::get(&mut conn, &id)
                .await
                .map_err(|e| Refused(e.to_string()))?
                .ok_or_else(|| Refused(format!("swarm {id} is gone")))?;
            drop(conn);
            crate::swarm::authorize_swarm_row(
                deps,
                &principal,
                daimyo_authz::Action::SwarmManage,
                &row,
                &caller,
            )
            .await
            .map_err(refused)?;
            let mut conn = read().await?;
            let agent = machines::call_grants_from(&mut conn, &instance.id)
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
            let row = daimyo_store::sessions::get(&mut conn, &id)
                .await
                .map_err(|e| Refused(e.to_string()))?
                .ok_or_else(|| Refused(format!("session {id} is gone")))?;
            drop(conn);
            crate::session::authorize_session_row(
                deps,
                &principal,
                daimyo_authz::Action::SessionUse,
                &row,
                &caller,
            )
            .await
            .map_err(refused)?;
            let mut conn = read().await?;
            let agent = daimyo_store::agents::get(&mut conn, &row.org_id, &row.agent)
                .await
                .map_err(|e| Refused(e.to_string()))?
                .ok_or_else(|| Refused(format!("agent {} is gone", row.agent)))?;
            let live: Vec<GrantSpec> =
                serde_json::from_value(agent.spec["grants"].clone()).unwrap_or_default();
            let authority = daimyo_store::grant_state::get_session(&mut conn, &id)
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
        let mut conn = read().await?;
        let held = daimyo_store::leases::active_token(&mut conn, &instance.id, name)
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
    mut conn: impl std::ops::DerefMut<Target = PgConnection>,
    principal: &Principal,
    swarm: &daimyo_store::swarms::SwarmRow,
    agent: &str,
) -> Result<Vec<GrantSpec>, Problem> {
    use daimyo_types::problem::ProblemKind;
    let name: daimyo_types::ids::AgentName = agent.parse().map_err(|e| {
        Problem::new(ProblemKind::InvalidInput).with_detail(format!("grantsFrom: {e}"))
    })?;
    let row = daimyo_store::agents::get(&mut conn, &swarm.org_id, agent)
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
    let caller = crate::admission::caller_context(&mut conn, principal).await;
    // Dispatch gives us a pool connection. Attachment only lends its open transaction.
    drop(conn);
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
    if let Some(op) = body.get("probeFor") {
        daimyo_store::supervision::alert(
            conn,
            &instance.id,
            "operationProbe",
            json!({"effect":op,"ok":ok}),
        )
        .await
        .map_err(unavailable)?;
        // A read is evidence, never the original mutation's completion.
        return Ok(());
    }
    if body.get("every").is_some() && body["visit"] != instance.snapshot["visit"] {
        return Ok(());
    }
    if instance.status == "faulted" {
        daimyo_store::supervision::alert(
            conn,
            &instance.id,
            "callEnded",
            json!({"effect":effect.id,"ok":ok}),
        )
        .await
        .map_err(unavailable)?;
    } else if instance.status != "active" {
        return Ok(());
    }
    let mut payload = json!({"ok": ok, "result": result, "error": error, "attempts": effect.attempts,
               "grant": body["request"]["grant"], "key": key});
    if let Some(visit) = body.get("visit") {
        payload["sourceVisit"] = visit.clone();
    }
    super::deliver(
        conn,
        instance,
        EventKind::CallEnded,
        body["name"].as_str().map(str::to_owned),
        payload,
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
