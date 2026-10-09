//! Run admission (§8.2) and the authorized reads over runs.
//!
//! [`Admission::create_run`] applies the admission steps in the spec's order
//! and is the only way a run row comes into existence. Reads and cancellation
//! authorize against the resource's own org, never against the caller's, so a
//! cross-org request is `policy-denied` rather than an empty answer.

// `Problem` is the shared admission error type; boxing it would churn every
// admission signature for no runtime gain.
#![allow(clippy::result_large_err)]

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Datelike, Utc};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Decision, Resource};
use daimyo_config::{CompiledRevision, ResolveError, resolve_endpoint};
use daimyo_store::runs::{self, NewRun, RunPatch};
use daimyo_store::{agents, idempotency, ledger, orgs, projects, revisions};
use daimyo_types::crd::{OrgSpec, ProjectSpec};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, RunId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::run::{FailureReason, RunState, TriggerKind};
use rand::SeedableRng;
use rand::rngs::StdRng;
use serde_json::{Value, json};
use sqlx::postgres::PgConnection;
use tracing::warn;

use crate::deps::EngineDeps;
use crate::events::RunEvents;
use crate::machine::{RunInput, next_state};
use crate::view::{CreateRun, ListRuns, Page, RunView};

/// Scope of the idempotency keys admission records (§8.2).
const IDEMPOTENCY_SCOPE: &str = "runs";

/// How soon a quota rejection tells the caller to try again (§10.1).
const QUOTA_RETRY_AFTER_SECS: u64 = 30;

/// Creates, reads and cancels runs.
pub struct Admission {
    deps: Arc<EngineDeps>,
}

impl Admission {
    /// Admission over `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self { deps }
    }

    /// Admits one run, in the order §8.2 fixes.
    ///
    /// A repeated `idempotency_key` returns the run the first call created.
    /// Authorization failures create no row; quota failures create a `rejected`
    /// row and return `quota-exceeded`.
    pub async fn create_run(
        &self,
        principal: &Principal,
        req: &CreateRun,
    ) -> Result<RunView, Problem> {
        let endpoint = req.endpoint.as_deref().unwrap_or("stable");

        // 1. Resolve the endpoint to a Ready revision.
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let revision = match resolve_endpoint(
            &mut tx,
            req.org.as_str(),
            req.agent.as_str(),
            endpoint,
            &mut StdRng::try_from_rng(&mut rand::rngs::SysRng).expect("system entropy"),
        )
        .await
        {
            Ok(revision) => revision,
            Err(ResolveError::NotFound { agent, endpoint })
            | Err(ResolveError::NotReady { agent, endpoint }) => {
                return Err(Problem::new(ProblemKind::RevisionNotReady)
                    .with_detail(format!(
                        "endpoint {endpoint} of {agent} has no ready revision"
                    ))
                    .with_extra("agent", json!(agent))
                    .with_extra("endpoint", json!(endpoint)));
            }
            Err(ResolveError::Store(err)) => return Err(unavailable(err)),
        };
        let compiled = load_revision(&mut tx, &req.org, &req.agent, &revision).await?;
        let operation = compiled
            .operations
            .iter()
            .find(|op| op.name == req.operation)
            .cloned()
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound).with_detail(format!(
                    "operation {} is not in revision {revision}",
                    req.operation
                ))
            })?;

        // 2. Cedar: agent::invoke on the operation. Denied requests leave no row.
        // A Run principal carries the calls of the revision it pins (rule 2).
        let caller = caller_context(&mut tx, principal).await;
        let decision = authorize(
            &self.deps,
            principal,
            Action::AgentInvoke,
            Resource::Operation {
                org: req.org.clone(),
                project: req.project.clone(),
                agent: req.agent.clone(),
                operation: req.operation.clone(),
            },
            &caller,
        )
        .await?;
        if !decision.allowed {
            return Err(denied(decision));
        }

        // 3. Validate the input against the operation's input schema.
        let validator = jsonschema::validator_for(&operation.input_schema).map_err(|err| {
            Problem::new(ProblemKind::Unavailable).with_detail(format!(
                "input schema of {} failed to compile: {err}",
                req.operation
            ))
        })?;
        let errors: Vec<Value> = validator
            .iter_errors(&req.input)
            .map(|err| json!({ "path": err.instance_path().to_string(), "message": err.to_string() }))
            .collect();
        if !errors.is_empty() {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail(format!(
                    "input does not match the schema of {}",
                    req.operation
                ))
                .with_extra("errors", Value::Array(errors)));
        }

        // 4. Idempotency: a repeated key returns the run it already created.
        if let Some(existing) = idempotency::get(
            &mut tx,
            req.org.as_str(),
            IDEMPOTENCY_SCOPE,
            &req.idempotency_key,
        )
        .await
        .map_err(unavailable)?
        {
            let run = parse_run_id(&existing)?;
            return load_view(&mut tx, &run).await;
        }

        let operation_deadline = operation.deadline.map(|d| Duration::from_secs(d.as_secs()));
        let deadline = compute_deadline(req.deadline, operation_deadline, &self.deps.cfg);
        let deadline_at =
            Utc::now() + chrono::Duration::from_std(deadline).unwrap_or(chrono::Duration::MAX);

        // 5. Quotas: org, then project, then agent; the first exceeded scope
        // is reported (Q4).
        if let Some((scope, limit, active)) = quota_exceeded(&mut tx, req, &self.deps.cfg).await? {
            // A rejected row is terminal from birth: it is inserted with its
            // failure reason, and the rejection event rides the same transaction.
            let run = insert_run(
                &mut tx,
                req,
                principal,
                &revision,
                RunState::Rejected,
                deadline_at,
            )
            .await?;
            let events = RunEvents::new(&req.org, &req.project, &req.agent, &run);
            record_rejection(&mut tx, &run, &events, FailureReason::Limits).await?;
            audit_admission(
                &mut tx,
                AdmissionAudit {
                    principal,
                    action: "agent::invoke",
                    resource: format!(
                        "agents/{}/{}/operations/{}",
                        req.agent.as_str(),
                        req.project.as_str(),
                        req.operation.as_str()
                    ),
                    decision: crate::audit::Decision::Deny,
                    policy_ids: decision.policy_ids,
                    run: &run,
                    detail: json!({"limit": limit, "scope": scope}),
                    request_id: req.request_id.as_deref(),
                },
            )
            .await?;
            tx.commit().await.map_err(unavailable)?;
            if req.trigger.kind == TriggerKind::Workflow
                && let Some(hook) = &self.deps.workflow
            {
                hook.on_run_terminal(run.as_str()).await;
            }
            return Err(Problem::new(ProblemKind::QuotaExceeded)
                .with_detail(format!(
                    "{active} {scope} runs are active, the limit is {limit}"
                ))
                .with_extra("limit", json!(limit))
                .with_extra("scope", json!(scope))
                .with_extra("retry_after", json!(QUOTA_RETRY_AFTER_SECS)));
        }

        // 6. Budget: the projected spend must fit the project and org monthly
        // remainder (Q3, §8.2 step 6).
        if let Some((scope, remaining_usd)) =
            budget_exceeded(&mut tx, req, &compiled, &req.operation).await?
        {
            let run = insert_run(
                &mut tx,
                req,
                principal,
                &revision,
                RunState::Rejected,
                deadline_at,
            )
            .await?;
            let events = RunEvents::new(&req.org, &req.project, &req.agent, &run);
            record_rejection(&mut tx, &run, &events, FailureReason::Budget).await?;
            audit_admission(
                &mut tx,
                AdmissionAudit {
                    principal,
                    action: "agent::invoke",
                    resource: format!(
                        "agents/{}/{}/operations/{}",
                        req.agent.as_str(),
                        req.project.as_str(),
                        req.operation.as_str()
                    ),
                    decision: crate::audit::Decision::Deny,
                    policy_ids: decision.policy_ids,
                    run: &run,
                    detail: json!({"scope": scope, "remainingUsd": remaining_usd}),
                    request_id: req.request_id.as_deref(),
                },
            )
            .await?;
            tx.commit().await.map_err(unavailable)?;
            if req.trigger.kind == TriggerKind::Workflow
                && let Some(hook) = &self.deps.workflow
            {
                hook.on_run_terminal(run.as_str()).await;
            }
            return Err(Problem::new(ProblemKind::BudgetExceeded)
                .with_detail(format!(
                    "the {scope} budget remainder is {remaining_usd} USD"
                ))
                .with_extra("scope", json!(scope))
                .with_extra("remainingUsd", json!(remaining_usd)));
        }

        // Admitted: the row is inserted `pending` and moved to `admitted` in
        // the same transaction, so the engine only ever observes `admitted`.
        let run = insert_run(
            &mut tx,
            req,
            principal,
            &revision,
            RunState::Pending,
            deadline_at,
        )
        .await?;
        let events = RunEvents::new(&req.org, &req.project, &req.agent, &run);
        let (state, reason) =
            next_state(RunState::Pending, RunInput::Admit).expect("pending admits");
        let transitioned = runs::transition(
            &mut tx,
            &run,
            RunState::Pending,
            state,
            reason,
            RunPatch::default(),
            events.state(state, reason),
            &events.state_subject(),
        )
        .await
        .map_err(unavailable)?;
        debug_assert_eq!(transitioned.run.state, RunState::Admitted);
        audit_admission(
            &mut tx,
            AdmissionAudit {
                principal,
                action: "agent::invoke",
                resource: format!(
                    "agents/{}/{}/operations/{}",
                    req.agent.as_str(),
                    req.project.as_str(),
                    req.operation.as_str()
                ),
                decision: crate::audit::Decision::Allow,
                policy_ids: decision.policy_ids,
                run: &run,
                detail: json!({"revision": revision.to_string()}),
                request_id: req.request_id.as_deref(),
            },
        )
        .await?;
        tx.commit().await.map_err(unavailable)?;
        RunView::from_row(&transitioned.run).map_err(row_unreadable)
    }

    /// Cancels a run (§8.5).
    ///
    /// The cancel is recorded on the row; the engine replica holding the lease
    /// performs the A2A `tasks/cancel` and the `canceling` transition. The
    /// mutation is audited in the same transaction.
    pub async fn cancel(
        &self,
        principal: &Principal,
        run: &RunId,
        request_id: Option<&str>,
    ) -> Result<RunView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, run).await?;
        let caller = caller_context(&mut tx, principal).await;
        let view = authorize_run(&self.deps, principal, Action::RunCancel, &row, &caller).await?;
        if view.state.is_terminal() {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "run {run} is {state}, which is terminal",
                state = view.state
            )));
        }
        runs::request_cancel(&mut tx, run)
            .await
            .map_err(unavailable)?;
        crate::audit::append_in(
            &mut tx,
            &crate::audit::AuditRecord {
                org: view.org.clone(),
                principal: principal.sub(),
                act: principal_act(principal),
                action: "run::cancel".to_owned(),
                resource: format!("agents/{}/runs/{run}", view.agent.as_str()),
                decision: crate::audit::Decision::Allow,
                policy_ids: Vec::new(),
                request_id: request_id.map(str::to_owned),
                detail: json!({"run": run.to_string()}),
            },
        )
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    /// Reads one run, authorized against the run's own org.
    pub async fn get(&self, principal: &Principal, run: &RunId) -> Result<RunView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, run).await?;
        let caller = caller_context(&mut tx, principal).await;
        authorize_run(&self.deps, principal, Action::RunRead, &row, &caller).await
    }

    /// Lists runs, newest first, authorized against the requested scope.
    ///
    /// A request naming an org, project or agent the principal may not read is
    /// `policy-denied`, not an empty page. A listing has no single run, so the
    /// check is `agent::read` on the agent scope it reads from: agents that may
    /// not be read have no runs to list, and the baseline permits cover users
    /// and services inside their own org exactly.
    pub async fn list(
        &self,
        principal: &Principal,
        query: &ListRuns,
    ) -> Result<Page<RunView>, Problem> {
        let org = query.org.clone().unwrap_or_else(|| principal.org().clone());
        let mut ctx_conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let caller = caller_context(&mut ctx_conn, principal).await;
        authorize(
            &self.deps,
            principal,
            Action::AgentRead,
            Resource::Agent {
                org: org.clone(),
                project: scope_project(principal, &query.project),
                agent: scope_agent(&query.agent),
            },
            &caller,
        )
        .await?
        .or_deny()?;

        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let filter = runs::RunFilter {
            org: Some(&org),
            project: query.project.as_ref(),
            agent: query.agent.as_ref(),
            state: query.state,
            cursor: query.cursor.as_deref(),
            limit: i64::from(query.limit.max(1)),
        };
        let rows = runs::list(&mut tx, &filter).await.map_err(unavailable)?;
        let mut items = Vec::with_capacity(rows.len());
        for row in &rows {
            items.push(RunView::from_row(row).map_err(row_unreadable)?);
        }
        let next_cursor = rows.last().map(|row| row.id.clone());
        let next_cursor = if rows.len() == query.limit.max(1) as usize {
            next_cursor
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }
}

/// The project a listing reads: the requested one, the run principal's own,
/// or the agents' scope marker when neither names one.
///
/// No baseline permit reads these attributes for the listing check; only
/// `org` participates in rule 1, so the marker is safe for unscoped callers.
pub(crate) fn scope_project(principal: &Principal, project: &Option<ProjectName>) -> ProjectName {
    match (project, principal) {
        (Some(project), _) => project.clone(),
        (None, Principal::Run { project, .. }) => project.clone(),
        (None, _) => ProjectName::new("agents").expect("project name is valid"),
    }
}

/// The agent a listing reads: the requested one, or the scope marker.
fn scope_agent(agent: &Option<AgentName>) -> AgentName {
    agent
        .clone()
        .unwrap_or_else(|| AgentName::new("agents").expect("agent name is valid"))
}

/// Authorizes `action` on the run the row describes, against the row's org.
async fn authorize_run(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    row: &runs::RunRow,
    caller: &AuthzContext,
) -> Result<RunView, Problem> {
    let view = RunView::from_row(row).map_err(row_unreadable)?;
    let decision = authorize(
        deps,
        principal,
        action,
        Resource::Run {
            org: view.org.clone(),
            project: view.project.clone(),
            agent: view.agent.clone(),
            run: view.id.clone(),
            owner: row.principal.clone(),
        },
        caller,
    )
    .await?;
    decision.or_deny()?;
    Ok(view)
}

/// Evaluates one Cedar request against the org the principal belongs to.
///
/// A `Run` principal is checked with the `calls` and `sandboxes` of the
/// revision it pins (rule 2); users and services carry an empty context.
async fn authorize(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    resource: Resource,
    caller: &AuthzContext,
) -> Result<Decision, Problem> {
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    Ok(authorizer.authorize(&AuthzRequest {
        principal: principal.clone(),
        action,
        resource,
        context: caller.clone(),
    }))
}

/// Loads the `calls` and `sandboxes` of the revision `principal` pins (§7.4 rule 2).
///
/// Non-run principals, and run principals whose revision is gone, authorize
/// with an empty context: the baseline forbids then apply without the grant.
pub(crate) async fn caller_context(conn: &mut PgConnection, principal: &Principal) -> AuthzContext {
    let Principal::Run {
        org,
        agent,
        revision,
        ..
    } = principal
    else {
        return AuthzContext::default();
    };
    let Ok(row) = revisions::get(conn, org.as_str(), agent.as_str(), revision.as_str()).await
    else {
        return AuthzContext::default();
    };
    let Some(row) = row else {
        return AuthzContext::default();
    };
    let Ok(compiled): Result<CompiledRevision, _> = serde_json::from_value(row.compiled) else {
        return AuthzContext::default();
    };
    AuthzContext {
        calls: compiled.calls,
        sandboxes: compiled.sandboxes,
    }
}

trait DecisionExt {
    fn or_deny(self) -> Result<(), Problem>;
}

impl DecisionExt for Decision {
    fn or_deny(self) -> Result<(), Problem> {
        if self.allowed {
            Ok(())
        } else {
            Err(denied(self))
        }
    }
}

/// A `policy-denied` problem naming the policies that refused the request (§16).
fn denied(decision: Decision) -> Problem {
    Problem::new(ProblemKind::PolicyDenied)
        .with_detail("the request is not permitted")
        .with_extra("policies", json!(decision.policy_ids))
}

/// The deadline a run runs under: the shortest of the requested deadline, the
/// operation's deadline and the 8 h maximum, or the 1 h default (§17).
fn compute_deadline(
    requested: Option<Duration>,
    operation: Option<Duration>,
    cfg: &crate::config::EngineConfig,
) -> Duration {
    let mut deadline = requested.or(operation).unwrap_or(cfg.deadline_default);
    if let Some(operation) = operation {
        deadline = deadline.min(operation);
    }
    deadline.min(cfg.deadline_max)
}

/// Inserts the run row and records its idempotency key in the same transaction.
async fn insert_run(
    conn: &mut PgConnection,
    req: &CreateRun,
    principal: &Principal,
    revision: &RevisionId,
    state: RunState,
    deadline: DateTime<Utc>,
) -> Result<RunId, Problem> {
    let id = RunId::generate();
    runs::insert(
        conn,
        &NewRun {
            id: id.clone(),
            org: req.org.clone(),
            project: req.project.clone(),
            agent: req.agent.clone(),
            operation: req.operation.clone(),
            revision: revision.clone(),
            state,
            input: req.input.clone(),
            trigger: serde_json::to_value(&req.trigger).expect("trigger serializes"),
            principal: principal.sub(),
            act: principal_act(principal),
            deadline,
            session_id: None,
        },
    )
    .await
    .map_err(unavailable)?;
    idempotency::insert(
        conn,
        req.org.as_str(),
        IDEMPOTENCY_SCOPE,
        &req.idempotency_key,
        id.as_str(),
    )
    .await
    .map_err(unavailable)?;
    Ok(id)
}

/// The delegation chain a `Run` principal carries into the new run (§7.3, S5).
///
/// The new run's `act` links the caller: `{sub: <caller sub>, act: <caller act>}`.
/// Users and services delegate nothing, so their runs carry no chain.
pub(crate) fn principal_act(principal: &Principal) -> Option<Value> {
    match principal {
        Principal::Run { act, .. } => {
            let actor = daimyo_types::principal::Actor::new(principal.sub(), act.as_ref().cloned());
            Some(serde_json::to_value(&actor).expect("actor serializes"))
        }
        _ => None,
    }
}

/// Writes the `rejected` event and stamps the failure reason onto a run that
/// was inserted already terminal, where `runs::transition` cannot start.
async fn record_rejection(
    conn: &mut PgConnection,
    run: &RunId,
    events: &RunEvents,
    reason: FailureReason,
) -> Result<(), Problem> {
    runs::mark_rejected(conn, run, reason)
        .await
        .map_err(unavailable)?;
    daimyo_store::run_events::append_progress(
        conn,
        run,
        events.state(RunState::Rejected, Some(reason)),
        &events.state_subject(),
    )
    .await
    .map_err(unavailable)?;
    Ok(())
}

/// The first quota scope whose concurrent runs are at their limit, in
/// org → project → agent order: `(scope, limit, active)` (Q4).
async fn quota_exceeded(
    conn: &mut PgConnection,
    req: &CreateRun,
    cfg: &crate::config::EngineConfig,
) -> Result<Option<(String, u32, i64)>, Problem> {
    let org_row = orgs::get(conn, req.org.as_str())
        .await
        .map_err(unavailable)?;
    let org_limit = org_row
        .as_ref()
        .map(|row| quota_of(&row.spec))
        .transpose()?
        .flatten()
        .unwrap_or(cfg.quota_default_concurrent_runs);
    let active = runs::count_active_by_org(conn, &req.org)
        .await
        .map_err(unavailable)?;
    if active >= i64::from(org_limit) {
        return Ok(Some(("org".to_owned(), org_limit, active)));
    }

    if let Some(project_row) = projects::get(conn, req.org.as_str(), req.project.as_str())
        .await
        .map_err(unavailable)?
        && let Some(limit) = project_quota_of(&project_row.spec)?
    {
        let active = runs::count_active_by_project(conn, &req.org, &req.project)
            .await
            .map_err(unavailable)?;
        if active >= i64::from(limit) {
            return Ok(Some(("project".to_owned(), limit, active)));
        }
    }

    if let Some(agent_row) = agents::get(conn, req.org.as_str(), req.agent.as_str())
        .await
        .map_err(unavailable)?
        && let Some(limit) = agent_quota_of(&agent_row.spec)?
    {
        let active = runs::count_active_by_agent(conn, &req.org, &req.agent)
            .await
            .map_err(unavailable)?;
        if active >= i64::from(limit) {
            return Ok(Some(("agent".to_owned(), limit, active)));
        }
    }

    Ok(None)
}

/// The org's concurrent-run quota, or `None` when the spec names none.
fn quota_of(spec: &Value) -> Result<Option<u32>, Problem> {
    let spec: OrgSpec = serde_json::from_value(spec.clone()).map_err(|err| {
        Problem::new(ProblemKind::Unavailable).with_detail(format!("org spec did not parse: {err}"))
    })?;
    Ok(spec.quotas.concurrent_runs)
}

/// The project's concurrent-run quota, or `None` when the spec names none (Q4).
fn project_quota_of(spec: &Value) -> Result<Option<u32>, Problem> {
    let spec: ProjectSpec = serde_json::from_value(spec.clone()).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("project spec did not parse: {err}"))
    })?;
    Ok(spec.quotas.and_then(|quotas| quotas.concurrent_runs))
}

/// The agent's concurrent-run quota, or `None` when the spec names none (Q4).
///
/// `Agent.spec.limits.concurrentRuns` is additive: the mirrored agent row
/// carries the full CRD spec, so an unknown shape is stored-but-unset, never
/// a rejection.
fn agent_quota_of(spec: &Value) -> Result<Option<u32>, Problem> {
    Ok(spec
        .get("limits")
        .and_then(|limits| limits.get("concurrentRuns"))
        .and_then(Value::as_u64)
        .and_then(|limit| u32::try_from(limit).ok()))
}

/// The first budget scope whose remainder cannot cover the projected spend:
/// `(scope, remaining_usd)` (Q3).
///
/// The projection is the sum of the run's model-grant `budgetUsd`; a run with
/// no model budget spends nothing and is always admitted. The project scope
/// is checked before the org scope, so the tighter remainder reports first.
async fn budget_exceeded(
    conn: &mut PgConnection,
    req: &CreateRun,
    revision: &CompiledRevision,
    operation: &OperationName,
) -> Result<Option<(String, f64)>, Problem> {
    let _ = operation;
    let projected = projected_spend(revision);
    if projected <= 0.0 {
        return Ok(None);
    }
    let month = current_month();

    if let Some(project_row) = projects::get(conn, req.org.as_str(), req.project.as_str())
        .await
        .map_err(unavailable)?
        && let Some(monthly) = project_budget_of(&project_row.spec)?
    {
        let spent = ledger::month_total(conn, &req.org, Some(&req.project), month)
            .await
            .map_err(unavailable)?;
        let remaining = monthly - decimal_to_f64(spent);
        if projected > remaining {
            return Ok(Some(("project".to_owned(), remaining.max(0.0))));
        }
    }

    let org_monthly = orgs::get(conn, req.org.as_str())
        .await
        .map_err(unavailable)?
        .map(|row| org_budget_of(&row.spec))
        .transpose()?
        .flatten();
    if let Some(monthly) = org_monthly {
        let spent = ledger::month_total(conn, &req.org, None, month)
            .await
            .map_err(unavailable)?;
        let remaining = monthly - decimal_to_f64(spent);
        if projected > remaining {
            return Ok(Some(("org".to_owned(), remaining.max(0.0))));
        }
    }

    Ok(None)
}

/// The run's projected spend: the sum of its model-grant `budgetUsd` (Q3).
fn projected_spend(revision: &CompiledRevision) -> f64 {
    revision
        .grants
        .iter()
        .filter_map(|grant| grant.model.as_ref())
        .filter_map(|model| model.budget_usd)
        .sum()
}

/// The project's monthly budget in USD, or `None` when it sets none (Q3).
fn project_budget_of(spec: &Value) -> Result<Option<f64>, Problem> {
    let spec: ProjectSpec = serde_json::from_value(spec.clone()).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("project spec did not parse: {err}"))
    })?;
    Ok(spec.budget.and_then(|budget| budget.monthly_usd))
}

/// The org's monthly budget in USD, or `None` when it sets none (Q3).
fn org_budget_of(spec: &Value) -> Result<Option<f64>, Problem> {
    let spec: OrgSpec = serde_json::from_value(spec.clone()).map_err(|err| {
        Problem::new(ProblemKind::Unavailable).with_detail(format!("org spec did not parse: {err}"))
    })?;
    Ok(spec.budget.monthly_usd)
}

/// The first day of the current UTC month, which ledger months are keyed by.
fn current_month() -> chrono::NaiveDate {
    let today = Utc::now().date_naive();
    chrono::NaiveDate::from_ymd_opt(today.year(), today.month(), 1)
        .expect("the first of a month exists")
}

/// A ledger total as `f64`; totals are small and the comparison needs no
/// decimal precision beyond cents.
fn decimal_to_f64(total: rust_decimal::Decimal) -> f64 {
    total.to_string().parse().unwrap_or(0.0)
}

/// Appends one admission audit record inside the caller's transaction.
///
/// The record joins the admission transaction (rather than committing on its
/// own) so a rolled-back admission leaves no audit row behind, and a denied
/// request still records who was refused, for what, and under which policies.
struct AdmissionAudit<'a> {
    principal: &'a Principal,
    action: &'a str,
    resource: String,
    decision: crate::audit::Decision,
    policy_ids: Vec<String>,
    run: &'a RunId,
    detail: Value,
    request_id: Option<&'a str>,
}

async fn audit_admission(
    conn: &mut PgConnection,
    audit: AdmissionAudit<'_>,
) -> Result<(), Problem> {
    let principal = audit.principal;
    let mut detail = audit.detail.clone();
    if let Some(object) = detail.as_object_mut() {
        object.insert("run".to_owned(), json!(audit.run.to_string()));
    }
    crate::audit::append_in(
        conn,
        &crate::audit::AuditRecord {
            org: principal.org().clone(),
            principal: principal.sub(),
            act: principal_act(principal),
            action: audit.action.to_owned(),
            resource: audit.resource,
            decision: audit.decision,
            policy_ids: audit.policy_ids,
            request_id: audit.request_id.map(str::to_owned),
            detail,
        },
    )
    .await
    .map_err(unavailable)?;
    Ok(())
}

async fn load_revision(
    conn: &mut PgConnection,
    org: &OrgName,
    agent: &AgentName,
    revision: &RevisionId,
) -> Result<CompiledRevision, Problem> {
    let row = revisions::get(conn, org.as_str(), agent.as_str(), revision.as_str())
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::RevisionNotReady)
                .with_detail(format!("revision {revision} is gone"))
        })?;
    serde_json::from_value(row.compiled).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("revision {revision} did not parse: {err}"))
    })
}

pub(crate) async fn load_row(
    conn: &mut PgConnection,
    run: &RunId,
) -> Result<runs::RunRow, Problem> {
    runs::get(conn, run)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("run {run} not found"))
        })
}

async fn load_view(conn: &mut PgConnection, run: &RunId) -> Result<RunView, Problem> {
    RunView::from_row(&load_row(conn, run).await?).map_err(row_unreadable)
}

fn parse_run_id(value: &str) -> Result<RunId, Problem> {
    value.parse().map_err(|_| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("stored run id {value:?} is not a run id"))
    })
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    warn!(error = %err, "store error during admission");
    Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed")
}

fn row_unreadable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable)
        .with_detail(format!("stored run could not be read: {err}"))
}
