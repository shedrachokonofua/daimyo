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

use chrono::{DateTime, Utc};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Decision, Resource};
use daimyo_config::{CompiledRevision, ResolveError, resolve_endpoint};
use daimyo_store::runs::{self, NewRun, RunPatch};
use daimyo_store::{idempotency, orgs, revisions};
use daimyo_types::crd::OrgSpec;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, RunId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::run::{FailureReason, RunState};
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

        // 5. Quota: concurrent non-terminal runs against the org's quota.
        let org_row = orgs::get(&mut tx, req.org.as_str())
            .await
            .map_err(unavailable)?;
        let limit = org_row
            .as_ref()
            .map(|row| quota_of(&row.spec))
            .transpose()?
            .flatten()
            .unwrap_or(self.deps.cfg.quota_default_concurrent_runs);
        let active = runs::count_active_by_org(&mut tx, &req.org)
            .await
            .map_err(unavailable)?;
        if active >= i64::from(limit) {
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
            record_rejection(&mut tx, &run, &events).await?;
            tx.commit().await.map_err(unavailable)?;
            return Err(Problem::new(ProblemKind::QuotaExceeded)
                .with_detail(format!("{active} runs are active, the limit is {limit}"))
                .with_extra("limit", json!(limit))
                .with_extra("retry_after", json!(QUOTA_RETRY_AFTER_SECS)));
        }

        // 6. Budget. M2 fills this in; until then nothing is rejected for it.
        match budget_check(&compiled, &req.operation) {
            BudgetCheck::Deferred => {}
            BudgetCheck::Exceeded {
                scope,
                remaining_usd,
            } => {
                return Err(Problem::new(ProblemKind::BudgetExceeded)
                    .with_extra("scope", json!(scope))
                    .with_extra("remainingUsd", json!(remaining_usd)));
            }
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
        tx.commit().await.map_err(unavailable)?;
        RunView::from_row(&transitioned.run).map_err(row_unreadable)
    }

    /// Cancels a run (§8.5).
    ///
    /// The cancel is recorded on the row; the engine replica holding the lease
    /// performs the A2A `tasks/cancel` and the `canceling` transition.
    pub async fn cancel(&self, principal: &Principal, run: &RunId) -> Result<RunView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, run).await?;
        let view = authorize_run(&self.deps, principal, Action::RunCancel, &row).await?;
        if view.state.is_terminal() {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "run {run} is {state}, which is terminal",
                state = view.state
            )));
        }
        runs::request_cancel(&mut tx, run)
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    /// Reads one run, authorized against the run's own org.
    pub async fn get(&self, principal: &Principal, run: &RunId) -> Result<RunView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, run).await?;
        authorize_run(&self.deps, principal, Action::RunRead, &row).await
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
        authorize(
            &self.deps,
            principal,
            Action::AgentRead,
            Resource::Agent {
                org: org.clone(),
                project: scope_project(principal, &query.project),
                agent: scope_agent(&query.agent),
            },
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
fn scope_project(principal: &Principal, project: &Option<ProjectName>) -> ProjectName {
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
    )
    .await?;
    decision.or_deny()?;
    Ok(view)
}

/// Evaluates one Cedar request against the org the principal belongs to.
async fn authorize(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    resource: Resource,
) -> Result<Decision, Problem> {
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    Ok(authorizer.authorize(&AuthzRequest {
        principal: principal.clone(),
        action,
        resource,
        context: AuthzContext::default(),
    }))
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

/// The delegation chain a `Run` principal carries into the new run (§7.3).
fn principal_act(principal: &Principal) -> Option<Value> {
    match principal {
        Principal::Run { act, .. } => act
            .as_ref()
            .map(|actor| serde_json::to_value(actor).expect("actor serializes")),
        _ => None,
    }
}

/// Writes the `rejected` event and stamps the failure reason onto a run that
/// was inserted already terminal, where `runs::transition` cannot start.
async fn record_rejection(
    conn: &mut PgConnection,
    run: &RunId,
    events: &RunEvents,
) -> Result<(), Problem> {
    runs::mark_rejected(conn, run, FailureReason::Limits)
        .await
        .map_err(unavailable)?;
    daimyo_store::run_events::append_progress(
        conn,
        run,
        events.state(RunState::Rejected, Some(FailureReason::Limits)),
        &events.state_subject(),
    )
    .await
    .map_err(unavailable)?;
    Ok(())
}

/// The org's concurrent-run quota, or `None` when the spec names none.
fn quota_of(spec: &Value) -> Result<Option<u32>, Problem> {
    let spec: OrgSpec = serde_json::from_value(spec.clone()).map_err(|err| {
        Problem::new(ProblemKind::Unavailable).with_detail(format!("org spec did not parse: {err}"))
    })?;
    Ok(spec.quotas.concurrent_runs)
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

async fn load_row(conn: &mut PgConnection, run: &RunId) -> Result<runs::RunRow, Problem> {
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

/// The verdict of the budget check (§8.2 step 6).
///
/// M2 implements the ledger comparison. Until then the only constructor is
/// [`BudgetCheck::Deferred`], so nothing is rejected for budget and the call
/// site still names the step.
enum BudgetCheck {
    /// No budget verdict is available yet.
    Deferred,
    /// The projected spend does not fit `scope`'s remainder.
    #[allow(dead_code)]
    Exceeded { scope: String, remaining_usd: f64 },
}

/// Whether `operation`'s projected spend fits the project and org remainder.
///
/// M2 reads `ledger` here. The seam is named so the admission order keeps the
/// step; it deliberately decides nothing.
fn budget_check(_revision: &CompiledRevision, _operation: &OperationName) -> BudgetCheck {
    BudgetCheck::Deferred
}
