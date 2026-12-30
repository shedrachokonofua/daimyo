//! Task admission (§8.2) and the authorized reads over tasks.
//!
//! [`Admission::create_task`] applies the admission steps in the spec's order
//! and is the only way a task row comes into existence. Reads and cancellation
//! authorize against the resource's own org, never against the caller's, so a
//! cross-org request is `policy-denied` rather than an empty answer.

// `Problem` is the shared admission error type; boxing it would churn every
// admission signature for no runtime gain.
#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Datelike, Utc};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Decision, Resource};
use daimyo_config::{CompiledRevision, NotReadyReason, ResolveError, resolve_endpoint};
use daimyo_store::lease_groups::Ranked;
use daimyo_store::tasks::{self, NewTask, TaskPatch};
use daimyo_store::{StoreError, agents, idempotency, ledger, orgs, projects, revisions};
use daimyo_types::crd::{OrgSpec, ProjectSpec};
use daimyo_types::git_route::{RunnerGitSupport, restriction_names};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{FailureReason, TaskState, TriggerKind, human_duration};
use rand::SeedableRng;
use rand::rngs::StdRng;
use serde_json::{Value, json};
use sqlx::postgres::PgConnection;
use tracing::warn;

use crate::deps::EngineDeps;
use crate::events::TaskEvents;
use crate::machine::{TaskInput, next_state};
use crate::view::{AdmissionLookupView, CreateTask, ListTasks, Page, TaskView};

/// Scope of the idempotency keys admission records (§8.2).
pub(crate) const IDEMPOTENCY_SCOPE: &str = "tasks";

/// How soon a quota rejection tells the caller to try again (§10.1).
const QUOTA_RETRY_AFTER_SECS: u64 = 30;

/// Creates, reads and cancels tasks.
pub struct Admission {
    deps: Arc<EngineDeps>,
}

impl Admission {
    /// Admission over `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self { deps }
    }

    /// The caller's active task and persisted call counts, without granting task reads.
    pub async fn active_parent(&self, principal: &Principal) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let task = workload_parent(&mut tx, principal).await?.ok_or_else(|| {
            Problem::new(ProblemKind::PolicyDenied).with_detail("a workload identity is required")
        })?;
        let (total, concurrent) = tasks::call_counts(&mut tx, &task)
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(json!({"task": task, "childCalls": {"total": total, "concurrent": concurrent}}))
    }

    /// Checks invocation permission without admitting a task or claiming any
    /// idempotency, quota or budget state. The decision is audited normally.
    pub async fn authorize_operation(
        &self,
        principal: &Principal,
        org: &OrgName,
        project: &ProjectName,
        agent: &AgentName,
        operation: &OperationName,
    ) -> Result<(), Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = caller_context(&mut tx, principal).await;
        // Authorization/audit uses its own connection; context loading is done.
        drop(tx);
        let decision = authorize(
            &self.deps,
            principal,
            Action::AgentInvoke,
            Resource::Operation {
                org: org.clone(),
                project: project.clone(),
                agent: agent.clone(),
                operation: operation.clone(),
            },
            &caller,
            None,
        )
        .await?;
        if decision.allowed {
            Ok(())
        } else {
            Err(denied_invocation(
                principal, &caller, agent, operation, decision,
            ))
        }
    }

    /// Admits one task, in the order §8.2 fixes.
    ///
    /// A repeated `idempotency_key` from the same principal returns the task
    /// the first call created; the key is claimed before any row is inserted,
    /// so concurrent repeats create one task. The same key with a different
    /// target, body or deadline is `idempotency-key-reused`. Authorization
    /// failures create no row; quota and budget failures create a `rejected`
    /// row, return `quota-exceeded` or `budget-exceeded`, and release the key
    /// so a retry is admitted afresh.
    pub async fn create_task(
        &self,
        principal: &Principal,
        req: &CreateTask,
    ) -> Result<TaskView, Problem> {
        self.create_task_inner(principal, req, true, &[]).await
    }

    /// Creates a task a spec starts (a schedule, a trigger, a workflow's
    /// agent step) holding the stores that spec names for it (SPEC-0004).
    ///
    /// `declared` is taken from the spec, never from a request: the spec is
    /// the grant, so the stores are checked to exist and to belong to the
    /// project and policy is not asked to attach them
    /// ([`crate::memory::resolve_declared`]).
    pub async fn create_task_declared(
        &self,
        principal: &Principal,
        req: &CreateTask,
        declared: &[daimyo_types::memory::MemoryMount],
    ) -> Result<TaskView, Problem> {
        self.create_task_inner(principal, req, true, declared).await
    }

    /// Only the engine's outcome loop can exempt its generated graders/follow-ups.
    /// Authorization still applies; no request field can select this path.
    pub(crate) async fn create_outcome_task(
        &self,
        principal: &Principal,
        req: &CreateTask,
    ) -> Result<TaskView, Problem> {
        self.create_task_inner(principal, req, false, &[]).await
    }

    /// Admits a durable model-free command task (`POST .../command-tasks`, §8.6).
    pub async fn create_command_task(
        &self,
        principal: &Principal,
        req: &crate::command_task::CreateCommandTask,
    ) -> Result<TaskView, Problem> {
        crate::command_task::create_command_task(&self.deps, principal, req).await
    }

    async fn create_task_inner(
        &self,
        principal: &Principal,
        req: &CreateTask,
        agent_call: bool,
        declared: &[daimyo_types::memory::MemoryMount],
    ) -> Result<TaskView, Problem> {
        let endpoint = req.endpoint.as_deref().unwrap_or("stable");

        // 1. Resolve the endpoint to a Ready revision. The agent must belong to
        // the request's project: Cedar evaluates that project, so a caller
        // naming another one would otherwise borrow its policies. The built-in
        // runner belongs to no project: it is mirrored for the caller's own org
        // and resolves from any project (§11.5).
        let platform = daimyo_config::is_platform_agent(req.agent.as_str());
        if platform && principal.org() == &req.org {
            if req.agent.as_str() == daimyo_config::DREAMER_AGENT {
                self.ensure_dreamer(&req.org).await?;
            } else if req.agent.as_str() == daimyo_config::CHECKER_AGENT {
                self.ensure_checker(&req.org).await?;
            } else if req.agent.as_str() == daimyo_config::OBSERVER_AGENT {
                self.ensure_observer(&req.org).await?;
            } else {
                self.ensure_runner(&req.org).await?;
            }
        }
        // Read before the transaction: no database lock is held across it.
        let runner_git_support = self.deps.backend.molecule_git_support().await;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        // Early idempotency replay: check the principal's key before resolving
        // a moving endpoint or checking `expectedRevision`, so a retry of an
        // already-admitted request returns the original task even after the
        // endpoint has moved, and a changed body fails immediately (§8.3).
        let sub = principal.sub();
        let early_key = idempotency::KeyRef {
            org_id: req.org.as_str(),
            scope: IDEMPOTENCY_SCOPE,
            principal: &sub,
            key: &req.idempotency_key,
        };
        let hash = request_hash(req, endpoint);
        let legacy_no_files_hash = (!req.files.is_empty() && req.accounting.is_none())
            .then(|| request_hash_without_files(req, endpoint));
        let legacy_no_deadline_hash = (req.trigger.kind == TriggerKind::Workflow
            && req.deadline.is_some())
        .then(|| request_hash_without_deadline(req, endpoint));
        if let Some((resource_id, held_hash)) = idempotency::held_with_hash(&mut tx, early_key)
            .await
            .map_err(unavailable)?
        {
            let existing = parse_task_id(&resource_id)?;
            let mut hash_mismatch = held_hash.as_deref().is_some_and(|h| h != hash)
                || (held_hash.is_none()
                    && (req.expected_revision.is_some()
                        || req.grant_scope.is_some()
                        || req.accounting.is_some()));
            if hash_mismatch
                && let Some(ref legacy) = legacy_no_files_hash
                && held_hash.as_deref() == Some(legacy.as_str())
                && let Ok(row) = load_row(&mut tx, &existing).await
                && row.files == daimyo_store::jsonb::encode(&req.files).unwrap_or_default()
            {
                hash_mismatch = false;
            }
            if hash_mismatch
                && let Some(ref legacy) = legacy_no_deadline_hash
                && held_hash.as_deref() == Some(legacy.as_str())
                && let Ok(row) = load_row(&mut tx, &existing).await
                && serde_json::from_value::<daimyo_types::task::TriggerInfo>(row.trigger)
                    .is_ok_and(|trigger| trigger.kind == TriggerKind::Workflow)
            {
                hash_mismatch = false;
            }
            if hash_mismatch {
                return Err(idempotency_conflict_problem());
            }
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
                req.request_id.as_deref(),
            )
            .await?;
            if !decision.allowed {
                return Err(denied_invocation(
                    principal,
                    &caller,
                    &req.agent,
                    &req.operation,
                    decision,
                ));
            }
            return load_view(&mut tx, &existing).await;
        }
        // The task's `created_at` is this transaction's start (`now()`), so the
        // deadline counts from here too: a slow admission must not stretch the
        // recorded deadline (its timeout message names `deadline - created_at`).
        let admitted_at = Utc::now();
        let Some(agent_row) = agents::get(&mut tx, req.org.as_str(), req.agent.as_str())
            .await
            .map_err(unavailable)?
            .filter(|row| platform || row.project == req.project.as_str())
        else {
            return Err(Problem::new(ProblemKind::NotFound).with_detail(format!(
                "agent {} not found in project {}",
                req.agent, req.project
            )));
        };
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
            Err(ResolveError::AgentNotFound { agent }) => {
                return Err(Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("agent {agent} not found"))
                    .with_extra("agent", json!(agent)));
            }
            Err(ResolveError::NotFound { agent, endpoint }) => {
                return Err(Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("endpoint {endpoint} of {agent} not found")));
            }
            Err(ResolveError::NotReady {
                agent,
                endpoint,
                condition,
            }) => {
                return Err(not_ready_problem(&agent, &endpoint, condition.as_ref()));
            }
            Err(ResolveError::Store(err)) => return Err(unavailable(err)),
        };
        let compiled = load_revision(&mut tx, &req.org, &req.agent, &revision).await?;
        if let Some(expected) = &req.expected_revision
            && *expected != revision
        {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!(
                    "endpoint {endpoint:?} resolved to revision {revision}, expected {expected}"
                ))
                .with_extra("code", json!("revision_changed"))
                .with_extra("expectedRevision", json!(expected.as_str()))
                .with_extra("actualRevision", json!(revision.as_str())));
        }
        let narrowed_grants = match &req.grant_scope {
            Some(scope) => {
                let narrowed = daimyo_types::grant_scope::narrow_grants(&compiled.grants, scope)
                    .map_err(|detail| {
                        Problem::new(ProblemKind::PolicyDenied)
                            .with_detail(detail)
                            .with_extra("code", json!("grant_scope_denied"))
                    })?;
                Some(narrowed)
            }
            None => None,
        };
        let operation = compiled
            .operations
            .iter()
            .find(|op| op.name == req.operation)
            .cloned()
            .ok_or_else(|| {
                let valid: Vec<&str> = compiled
                    .operations
                    .iter()
                    .map(|op| op.name.as_str())
                    .collect();
                let valid = if valid.is_empty() {
                    "none".to_owned()
                } else {
                    valid.join(", ")
                };
                Problem::new(ProblemKind::NotFound).with_detail(format!(
                    "operation {} is not in revision {revision}; valid operations: {valid}",
                    req.operation
                ))
            })?;

        // 2. Cedar: agent::invoke on the operation. Denied requests leave no
        // task row; the decision itself is audited either way. A Task
        // principal carries the calls of the revision it pins (rule 2).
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
            req.request_id.as_deref(),
        )
        .await?;
        if !decision.allowed {
            return Err(denied_invocation(
                principal,
                &caller,
                &req.agent,
                &req.operation,
                decision,
            ));
        }
        // External agents may never receive memory stores, whether attached by
        // the caller or declared on the trigger/schedule/workflow step
        // (SPEC-0005 Stage 0).
        crate::memory::check_external_memory(
            compiled.trust,
            !req.memory.is_empty() || !declared.is_empty(),
        )?;
        // The stores the caller attaches (SPEC-0004): each must exist, belong
        // to the project, and be the caller's to attach with that access.
        let mut attached = crate::memory::authorize_attachments(
            &self.deps,
            principal,
            &req.org,
            &req.project,
            &req.memory,
            req.request_id.as_deref(),
        )
        .await?;
        // And the stores the spec that starts this task names for it.
        attached.extend(
            crate::memory::resolve_declared(&self.deps, &req.org, &req.project, declared).await?,
        );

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

        // 3b. Bounded per-task harness overrides (`model`, `reasoningEffort`):
        // strictly validated against the pinned revision's harness capabilities
        // and model grants — never silently ignored.
        validate_task_overrides(&compiled, req)?;
        crate::places::check_rank(req.priority, req.fairness_key.as_deref())?;

        // 3b2. Accounting binding validation (§8.3): validate opaque tags and
        // reject cross-org overrides unless matching execution org.
        if let Some(acct) = &req.accounting {
            acct.validate()
                .map_err(|msg| Problem::new(ProblemKind::InvalidInput).with_detail(msg))?;
            if let Some(payer) = &acct.budget_org
                && payer != &req.org
            {
                return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
                    "cross-org budget binding ({payer} != {}) is not configured",
                    req.org
                )));
            }
        }

        // 3c. File inputs (§11c.2, §8.6): at most 32 entries, each naming one
        // readable object, prefix, or retained file set and a path that cannot
        // escape /workspace/inputs, with no overlapping destinations.
        let pinned_inputs = crate::files::check_inputs(
            &mut tx,
            self.deps.as_ref(),
            principal,
            &req.org,
            &req.files,
            req.assignment.as_deref(),
        )
        .await?;

        // The requested deadline is input too: positive and at most the §17
        // maximum. The operation's deadline may still shorten it. An optional
        // absolute `deadline_cap` (for example, the parent workflow deadline)
        // clamps `deadline_at` without disturbing the idempotency hash.
        let operation_deadline = operation.deadline.map(|d| Duration::from_secs(d.as_secs()));
        let deadline = compute_deadline(req.deadline, operation_deadline, &self.deps.cfg)?;
        let deadline_at = clamp_deadline_cap(admitted_at, deadline, req.deadline_cap)?;

        // 3c. A background call (§11a.9) must come from a session whose pinned
        // revision enabled background jobs. The session row is locked first,
        // before the idempotency claim and the parent turn lock, the order
        // close and settlement use.
        let background = if req.background {
            Some(Box::pin(background_session(&mut tx, principal, agent_call)).await?)
        } else {
            None
        };

        // 4. Idempotency: claim the principal's key for the task about to be
        // created, before any row exists. A concurrent repeat waits on the
        // claim and is answered with this task; a key already bound to another
        // request is refused rather than answered with an unrelated task.
        let task = TaskId::generate();
        let key = idempotency::KeyRef {
            org_id: req.org.as_str(),
            scope: IDEMPOTENCY_SCOPE,
            principal: &sub,
            key: &req.idempotency_key,
        };
        match idempotency::claim(&mut tx, key, task.as_str(), &hash)
            .await
            .map_err(unavailable)?
        {
            idempotency::Claim::Owned => {}
            idempotency::Claim::Held {
                resource_id,
                request_hash: held,
            } => {
                let existing = parse_task_id(&resource_id)?;
                let mut hash_mismatch = held.as_deref().is_some_and(|h| h != hash)
                    || (held.is_none()
                        && (req.expected_revision.is_some()
                            || req.grant_scope.is_some()
                            || req.accounting.is_some()));
                if hash_mismatch
                    && let Some(ref legacy) = legacy_no_files_hash
                    && held.as_deref() == Some(legacy.as_str())
                    && let Ok(row) = load_row(&mut tx, &existing).await
                    && row.files == daimyo_store::jsonb::encode(&req.files).unwrap_or_default()
                {
                    hash_mismatch = false;
                }
                if hash_mismatch
                    && let Some(ref legacy) = legacy_no_deadline_hash
                    && held.as_deref() == Some(legacy.as_str())
                    && let Ok(row) = load_row(&mut tx, &existing).await
                    && serde_json::from_value::<daimyo_types::task::TriggerInfo>(row.trigger)
                        .is_ok_and(|trigger| trigger.kind == TriggerKind::Workflow)
                {
                    hash_mismatch = false;
                }
                if hash_mismatch {
                    return Err(idempotency_conflict_problem());
                }
                return load_view(&mut tx, &existing).await;
            }
        }

        let parent = admit_workload_call(&mut tx, principal, &self.deps.cfg, agent_call).await?;

        // 5. Quotas: org, then project, then agent; the first exceeded scope
        // is reported (Q4). Count-and-insert is serialized per org, so
        // concurrent admissions never overrun a limit.
        tasks::lock_admission(&mut tx, &req.org)
            .await
            .map_err(unavailable)?;
        let runtime = crate::session::runtime_class(&compiled);
        if runtime == "molecule" {
            crate::admission::refuse_unsupported_git(
                &runner_git_support,
                narrowed_grants
                    .as_deref()
                    .unwrap_or(compiled.grants.as_slice()),
            )?;
        }
        if runtime == "molecule" && req.files.iter().any(|f| f.file_set.is_some()) {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("fileSet inputs are unsupported on molecule runtime")
                .with_extra("code", json!("file_set_unsupported_runtime")));
        }
        if let Some((scope, limit, active)) =
            quota_exceeded(&mut tx, req, &agent_row, runtime, &self.deps.cfg).await?
        {
            // A rejected row is terminal from birth: it is inserted with its
            // failure reason, and the rejection event rides the same transaction.
            insert_task(
                &mut tx,
                &task,
                req,
                principal,
                &revision,
                endpoint,
                &compiled,
                TaskState::Rejected,
                deadline_at,
                parent.as_ref(),
                agent_call,
                false,
            )
            .await?;
            idempotency::release(&mut tx, key, task.as_str())
                .await
                .map_err(unavailable)?;
            let events = TaskEvents::new(&req.org, &req.project, &req.agent, &task);
            let message = format!("{active} {scope} tasks are active, the limit is {limit}");
            record_rejection(&mut tx, &task, &events, FailureReason::Limits, &message).await?;
            audit_admission(
                &mut tx,
                AdmissionAudit {
                    principal,
                    action: "agent::invoke",
                    resource: operation_resource(req),
                    decision: crate::audit::Decision::Deny,
                    policy_ids: decision.policy_ids,
                    task: &task,
                    detail: json!({"limit": limit, "scope": scope}),
                    request_id: req.request_id.as_deref(),
                },
            )
            .await?;
            tx.commit().await.map_err(unavailable)?;
            self.deps.metrics.observe_rejection(&scope);
            if req.trigger.kind == TriggerKind::Workflow
                && let Some(hook) = &self.deps.workflow
            {
                hook.on_task_terminal(task.as_str()).await;
            }
            return Err(Problem::new(ProblemKind::QuotaExceeded)
                .with_detail(message)
                .with_extra("limit", json!(limit))
                .with_extra("scope", json!(scope))
                .with_extra("retry_after", json!(QUOTA_RETRY_AFTER_SECS)));
        }

        // 6. Budget: the projected spend must fit the project and org monthly
        // remainder (Q3, §8.2 step 6).
        if let Some((scope, remaining_usd)) =
            budget_exceeded(&mut tx, &req.org, &req.project, &compiled).await?
        {
            insert_task(
                &mut tx,
                &task,
                req,
                principal,
                &revision,
                endpoint,
                &compiled,
                TaskState::Rejected,
                deadline_at,
                parent.as_ref(),
                agent_call,
                false,
            )
            .await?;
            idempotency::release(&mut tx, key, task.as_str())
                .await
                .map_err(unavailable)?;
            let events = TaskEvents::new(&req.org, &req.project, &req.agent, &task);
            let message = format!("the {scope} budget remainder is {remaining_usd} USD");
            record_rejection(&mut tx, &task, &events, FailureReason::Budget, &message).await?;
            audit_admission(
                &mut tx,
                AdmissionAudit {
                    principal,
                    action: "agent::invoke",
                    resource: operation_resource(req),
                    decision: crate::audit::Decision::Deny,
                    policy_ids: decision.policy_ids,
                    task: &task,
                    detail: json!({"scope": scope, "remainingUsd": remaining_usd}),
                    request_id: req.request_id.as_deref(),
                },
            )
            .await?;
            tx.commit().await.map_err(unavailable)?;
            self.deps.metrics.observe_rejection("budget");
            if req.trigger.kind == TriggerKind::Workflow
                && let Some(hook) = &self.deps.workflow
            {
                hook.on_task_terminal(task.as_str()).await;
            }
            return Err(budget_problem(&scope, remaining_usd));
        }

        // 6b. Named Budget resource reservation (§8.3–8.4, 00-read-first §0.2 item 9).
        if let Some(acct) = &req.accounting {
            let effective_grants = match &req.grant_scope {
                Some(scope) => daimyo_types::grant_scope::narrow_grants(&compiled.grants, scope)
                    .map_err(|detail| {
                        Problem::new(ProblemKind::PolicyDenied)
                            .with_detail(detail)
                            .with_extra("code", json!("grant_scope_denied"))
                    })?,
                None => compiled.grants.clone(),
            };
            if effective_grants
                .iter()
                .any(|g| g.model.as_ref().is_some_and(|m| m.gateway))
            {
                idempotency::release(&mut tx, key, task.as_str())
                    .await
                    .map_err(unavailable)?;
                tx.commit().await.map_err(unavailable)?;
                self.deps.metrics.observe_rejection("budget");
                return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(
                    "gateway model grants are not supported with shared Daimyo budgets",
                ));
            }
            let model_grant = effective_grants.iter().find_map(|g| g.model.as_ref());
            if let Some(mg) = model_grant {
                let desired_cap = mg
                    .budget_usd
                    .and_then(|u| daimyo_types::budget::usd_f64_to_microusd(u).ok());
                if let Err(problem) = crate::budgets::reserve_for_task(
                    &mut tx,
                    &req.org,
                    &acct.budget_id,
                    &task,
                    desired_cap,
                )
                .await
                {
                    idempotency::release(&mut tx, key, task.as_str())
                        .await
                        .map_err(unavailable)?;
                    tx.commit().await.map_err(unavailable)?;
                    self.deps.metrics.observe_rejection("budget");
                    return Err(problem);
                }
            } else {
                // Model-free task: verify the budget exists for zero-cost attribution.
                if daimyo_store::budgets::get(&mut tx, req.org.as_str(), &acct.budget_id)
                    .await
                    .map_err(unavailable)?
                    .is_none()
                {
                    idempotency::release(&mut tx, key, task.as_str())
                        .await
                        .map_err(unavailable)?;
                    tx.commit().await.map_err(unavailable)?;
                    return Err(Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("budget {} not found", acct.budget_id)));
                }
            }
        }

        // Admitted: the row is inserted `pending` and moved to `admitted` in
        // the same transaction, so the engine only ever observes `admitted`.
        insert_task(
            &mut tx,
            &task,
            req,
            principal,
            &revision,
            endpoint,
            &compiled,
            TaskState::Pending,
            deadline_at,
            parent.as_ref(),
            agent_call,
            background.is_some(),
        )
        .await?;
        if req.accounting.is_some() || req.assignment.is_some() {
            daimyo_store::budgets::set_task_accounting(
                &mut tx,
                &task,
                req.accounting.as_ref().map(|a| a.budget_id.as_str()),
                req.accounting.as_ref().and_then(|a| a.label.as_deref()),
                req.accounting.as_ref().and_then(|a| a.operation.as_deref()),
                req.assignment.as_deref(),
            )
            .await
            .map_err(unavailable)?;
        }
        crate::files::persist_pinned_inputs(&mut tx, &req.org, &task, &pinned_inputs).await?;
        crate::memory::record_attachments(
            &mut tx,
            &req.org,
            &daimyo_types::workload::Workload::Task(task.clone()),
            &attached,
        )
        .await
        .map_err(unavailable)?;
        let events = TaskEvents::new(&req.org, &req.project, &req.agent, &task);
        let (state, reason) =
            next_state(TaskState::Pending, TaskInput::Admit).expect("pending admits");
        let transitioned = tasks::transition(
            &mut tx,
            &task,
            TaskState::Pending,
            state,
            reason,
            TaskPatch::default(),
            events.state(state, reason),
            &events.state_subject(),
        )
        .await
        .map_err(unavailable)?;
        debug_assert_eq!(transitioned.task.state, TaskState::Admitted);
        if let (Some(session), Some(parent)) = (&background, parent.as_ref()) {
            Box::pin(register_background_call(
                &mut tx, session, &task, parent, req,
            ))
            .await?;
        }
        // In line from the first moment: it must not use up the task quota while
        // it waits.
        daimyo_store::lease_groups::stand(&mut tx, &task)
            .await
            .map_err(unavailable)?;
        // The Cedar decision (step 2) already audited this allow on the canonical
        // operation resource; a second `agent::invoke` row would duplicate it (§15.2).
        tx.commit().await.map_err(unavailable)?;
        // The task's root span starts the trace every replica derives (§15.4).
        crate::TraceContext::for_task(&task).record_root(
            &task,
            req.org.as_str(),
            req.project.as_str(),
            req.agent.as_str(),
            req.operation.as_str(),
        );
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let view = load_view(&mut tx, &task).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    /// Mirrors the built-in runner for `org` from the server's configured
    /// image (§11.5). Without one, a script run cannot start: the refusal is a
    /// `revision-not-ready` problem, which the run reports as its failure.
    async fn ensure_runner(&self, org: &OrgName) -> Result<(), Problem> {
        let Some(image) = self.deps.cfg.runner_image.as_deref() else {
            return Err(Problem::new(ProblemKind::RevisionNotReady)
                .with_detail("the workflow-runner image is not configured")
                .with_extra("agent", json!(daimyo_config::RUNNER_AGENT)));
        };
        daimyo_config::ensure_runner(&self.deps.store, org, image, self.deps.cfg.deadline_max)
            .await
            .map_err(|err| platform_problem(err, daimyo_config::RUNNER_AGENT))
    }

    /// Mirrors the built-in dreamer for `org` on the server's claude-code image
    /// and `[memory] dreamerModel` (§11c.3).
    async fn ensure_dreamer(&self, org: &OrgName) -> Result<(), Problem> {
        let (image, model, budget_usd) = dreamer_config(&self.deps.cfg)?;
        daimyo_config::ensure_dreamer(&self.deps.store, org, image, model, budget_usd)
            .await
            .map_err(|err| platform_problem(err, daimyo_config::DREAMER_AGENT))
    }

    /// Mirrors the built-in checker for `org`, on the dreamer's image, model
    /// and budget (§11c.3).
    async fn ensure_checker(&self, org: &OrgName) -> Result<(), Problem> {
        let (image, model, budget_usd) = dreamer_config(&self.deps.cfg)?;
        daimyo_config::ensure_checker(&self.deps.store, org, image, model, budget_usd)
            .await
            .map_err(|err| platform_problem(err, daimyo_config::CHECKER_AGENT))
    }

    /// Mirrors the built-in observer for `org`, on the memory agents' image
    /// and `[memory] observerModel` (§11c.3).
    async fn ensure_observer(&self, org: &OrgName) -> Result<(), Problem> {
        let (image, model, budget_usd) = observer_config(&self.deps.cfg)?;
        daimyo_config::ensure_observer(&self.deps.store, org, image, model, budget_usd)
            .await
            .map_err(|err| platform_problem(err, daimyo_config::OBSERVER_AGENT))
    }

    /// Sets the priority and fairness key of a task's turn and of the agents it
    /// calls, at once also while it waits. Who may cancel the task may do so,
    /// but no agent, not even for itself.
    pub async fn rank(
        &self,
        principal: &Principal,
        task: &TaskId,
        rank: &crate::places::Rank,
    ) -> Result<(), Problem> {
        rank.check(principal)?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, task).await?;
        let caller = caller_context(&mut tx, principal).await;
        let action = Action::TaskCancel;
        authorize_task(&self.deps, &mut tx, principal, action, &row, &caller, None).await?;
        rank.set(&mut tx, &row.org_id, Ranked::Task(task.as_str()))
            .await?;
        tx.commit().await.map_err(unavailable)
    }

    /// Cancels a task (§8.5).
    ///
    /// A task that has not launched (`pending` or `admitted`) ends in
    /// `canceled` right here (§8.1): no agent runs yet, so there is nothing to
    /// stop. Otherwise the cancel is recorded on the row; the engine replica
    /// holding the lease performs the A2A `tasks/cancel` and the `canceling`
    /// transition. A terminal task is a conflict naming its state. The
    /// mutation is audited in the same transaction.
    pub async fn cancel(
        &self,
        principal: &Principal,
        task: &TaskId,
        request_id: Option<&str>,
    ) -> Result<TaskView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, task).await?;
        let caller = caller_context(&mut tx, principal).await;
        let view = authorize_task(
            &self.deps,
            &mut tx,
            principal,
            Action::TaskCancel,
            &row,
            &caller,
            request_id,
        )
        .await?;
        if view.state.is_terminal() {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "task {task} is {state}, which is terminal",
                state = view.state
            )));
        }
        tasks::request_cancel(&mut tx, task)
            .await
            .map_err(unavailable)?;
        // The caller's own cancel is the reason (§8.5); a cascade's message stays.
        tasks::set_cancel_message(&mut tx, task, &format!("canceled by {}", principal.sub()))
            .await
            .map_err(unavailable)?;
        let ended = if matches!(row.state, TaskState::Pending | TaskState::Admitted) {
            cancel_unlaunched(&mut tx, task, &row, &view).await?
        } else {
            None
        };
        daimyo_store::grant_state::mark_task_revoking(&mut tx, task)
            .await
            .map_err(unavailable)?;
        crate::audit::append_in(
            &mut tx,
            &crate::audit::AuditRecord {
                org: view.org.clone(),
                principal: principal.sub(),
                act: daimyo_authz::act_chain(principal),
                action: "task::cancel".to_owned(),
                resource: format!("agents/{}/tasks/{task}", view.agent.as_str()),
                decision: crate::audit::Decision::Allow,
                policy_ids: Vec::new(),
                request_id: request_id.map(str::to_owned),
                detail: json!({"task": task.to_string()}),
            },
        )
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        let _ = fence_task_grants_for(&self.deps, task).await;
        let Some((ended, admitted)) = ended else {
            return Ok(view);
        };
        crate::completion::settle_admitted_calls(&self.deps, &admitted).await;
        crate::completion::finish_task(&self.deps, &ended).await;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let view = load_view(&mut tx, task).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    /// Reads the durable grant revocation and drain state of `task` (§8.6).
    pub async fn grant_state(
        &self,
        principal: &Principal,
        task: &TaskId,
        request_id: Option<&str>,
    ) -> Result<crate::view::GrantStateView, Problem> {
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let row = load_row(&mut conn, task).await?;
        let caller = caller_context(&mut conn, principal).await;
        authorize_task(
            &self.deps,
            &mut conn,
            principal,
            Action::TaskRead,
            &row,
            &caller,
            request_id,
        )
        .await?;
        let mut state = daimyo_store::grant_state::get_task(&mut conn, task)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound).with_detail(format!("task {task} not found"))
            })?;
        if state.effective_grant_digest.is_none() {
            state.effective_grant_digest =
                resolve_task_effective_digest(&mut conn, &row, &state).await?;
        }
        Ok(task_grant_state_view(task, state))
    }

    /// Revokes `task`'s grants durably and fences any running sidecar (§8.6).
    pub async fn revoke_grants(
        &self,
        principal: &Principal,
        task: &TaskId,
        req: &crate::view::RevokeGrants,
        request_id: Option<&str>,
    ) -> Result<crate::view::GrantStateView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, task).await?;
        let caller = caller_context(&mut tx, principal).await;
        let view = authorize_task(
            &self.deps,
            &mut tx,
            principal,
            Action::TaskCancel,
            &row,
            &caller,
            request_id,
        )
        .await?;
        let mut current = daimyo_store::grant_state::get_task(&mut tx, task)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound).with_detail(format!("task {task} not found"))
            })?;
        if current.effective_grant_digest.is_none() {
            current.effective_grant_digest =
                resolve_task_effective_digest(&mut tx, &row, &current).await?;
        }
        let Some(expected_epoch) = req.epoch else {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("epoch is required on revoke-grants"));
        };
        let Some(expected_digest) = req.effective_digest.as_deref().filter(|d| !d.is_empty())
        else {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("effectiveDigest is required on revoke-grants"));
        };
        if expected_epoch != current.grant_epoch {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!(
                    "grant epoch mismatch: expected {expected_epoch}, current {}",
                    current.grant_epoch
                ))
                .with_extra("code", json!("grant_epoch_mismatch")));
        }
        if current.effective_grant_digest.as_deref() != Some(expected_digest) {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail("effective grant digest mismatch")
                .with_extra("code", json!("grant_digest_mismatch")));
        }
        if current.drain_state == daimyo_store::grant_state::GrantDrainState::Drained {
            tx.commit().await.map_err(unavailable)?;
            return Ok(task_grant_state_view(task, current));
        }
        let revoking = daimyo_store::grant_state::mark_task_revoking(&mut tx, task)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound).with_detail(format!("task {task} not found"))
            })?;
        crate::audit::append_in(
            &mut tx,
            &crate::audit::AuditRecord {
                org: view.org.clone(),
                principal: principal.sub(),
                act: daimyo_authz::act_chain(principal),
                action: "task::revoke_grants".to_owned(),
                resource: format!("agents/{}/tasks/{task}", view.agent.as_str()),
                decision: crate::audit::Decision::Allow,
                policy_ids: Vec::new(),
                request_id: request_id.map(str::to_owned),
                detail: json!({
                    "task": task.to_string(),
                    "epoch": revoking.grant_epoch,
                }),
            },
        )
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;

        match fence_task_grants_for(&self.deps, task).await {
            Ok(outcome) => Ok(task_grant_state_view(task, outcome.into_state())),
            Err(_) => Ok(task_grant_state_view(task, revoking)),
        }
    }

    /// Read-only admission lookup by SHA-256 hex digest of an idempotency key (§8.1, §8.3).
    ///
    /// Scoped to the authenticated principal and org. Returns `404 NotFound` on
    /// miss and never creates or mutates any workload.
    pub async fn lookup_admission(
        &self,
        principal: &Principal,
        org: &OrgName,
        scope: &str,
        key_digest: &str,
        request_id: Option<&str>,
    ) -> Result<AdmissionLookupView, Problem> {
        if principal.org() != org {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail(format!("cannot look up admissions in organization {org}")));
        }
        if key_digest.len() != 64
            || !key_digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Problem::new(ProblemKind::InvalidInput).with_detail(
                "key_digest must be a 64-character lowercase hexadecimal SHA-256 digest",
            ));
        }
        if !matches!(scope, "tasks" | "sessions" | "swarms" | "swarm-messages") {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("scope must be one of: tasks, sessions, swarms, swarm-messages"));
        }
        let sub = principal.sub();
        let (entry, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let entry =
                idempotency::lookup_by_digest(&mut conn, org.as_str(), scope, &sub, key_digest)
                    .await
                    .map_err(unavailable)?;
            let caller = caller_context(&mut conn, principal).await;
            (entry, caller)
        };
        let Some(entry) = entry else {
            return Err(Problem::new(ProblemKind::NotFound)
                .with_detail(format!("no admission found for scope {scope:?}")));
        };

        match scope {
            "tasks" => {
                let task_id = parse_task_id(&entry.resource_id)?;
                let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
                let row = load_row(&mut conn, &task_id).await?;
                let gs = daimyo_store::grant_state::get_task(&mut conn, &task_id)
                    .await
                    .map_err(unavailable)?;
                let acct = daimyo_store::budgets::get_task_accounting(&mut conn, &task_id)
                    .await
                    .map_err(unavailable)?
                    .and_then(|a| {
                        a.budget_id.map(|budget_id| {
                            serde_json::to_value(daimyo_types::budget::AccountingBinding {
                                budget_id,
                                budget_org: None,
                                label: a.label,
                                operation: a.operation,
                            })
                            .expect("accounting serializes")
                        })
                    });
                let cmd_meta = daimyo_store::command_tasks::get_command_spec(&mut conn, &task_id)
                    .await
                    .map_err(unavailable)?;
                let (mode, command_class, command_image, effective_deadline) = match cmd_meta {
                    Some((m, Some(spec))) if m == "command" => (
                        Some(m),
                        Some(spec.class),
                        Some(spec.image),
                        Some(row.deadline),
                    ),
                    _ => (None, None, None, None),
                };
                authorize_task(
                    &self.deps,
                    &mut conn,
                    principal,
                    Action::TaskRead,
                    &row,
                    &caller,
                    request_id,
                )
                .await?;
                Ok(AdmissionLookupView {
                    resource_kind: "task".to_owned(),
                    resource_id: row.id,
                    request_digest: entry.request_hash,
                    state: row.state.to_string(),
                    accounting: acct,
                    revision: Some(row.revision),
                    effective_digest: gs.and_then(|g| g.effective_grant_digest),
                    mode,
                    command_class,
                    command_image,
                    effective_deadline,
                })
            }
            "sessions" => {
                let session_id = daimyo_types::ids::SessionId::new(&entry.resource_id)
                    .map_err(|_| unavailable("stored session id is unreadable"))?;
                let (row, grant_state) = {
                    let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
                    let row = daimyo_store::sessions::get(&mut conn, &session_id)
                        .await
                        .map_err(unavailable)?
                        .ok_or_else(|| {
                            Problem::new(ProblemKind::NotFound)
                                .with_detail(format!("session {session_id} not found"))
                        })?;
                    let gs = daimyo_store::grant_state::get_session(&mut conn, &session_id)
                        .await
                        .map_err(unavailable)?;
                    (row, gs)
                };
                crate::session::authorize_session_row(
                    &self.deps,
                    principal,
                    Action::SessionRead,
                    &row,
                    &caller,
                )
                .await?;
                Ok(AdmissionLookupView {
                    resource_kind: "session".to_owned(),
                    resource_id: row.id,
                    request_digest: entry.request_hash,
                    state: row.state.as_str().to_owned(),
                    accounting: None,
                    revision: Some(row.revision),
                    effective_digest: grant_state.and_then(|g| g.effective_grant_digest),
                    mode: None,
                    command_class: None,
                    command_image: None,
                    effective_deadline: None,
                })
            }
            "swarms" => {
                let swarm_id = daimyo_types::ids::SwarmId::new(&entry.resource_id)
                    .map_err(|_| unavailable("stored swarm id is unreadable"))?;
                let row = {
                    let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
                    daimyo_store::swarms::get(&mut conn, &swarm_id)
                        .await
                        .map_err(unavailable)?
                        .ok_or_else(|| {
                            Problem::new(ProblemKind::NotFound)
                                .with_detail(format!("swarm {swarm_id} not found"))
                        })?
                };
                crate::swarm::authorize_swarm_row(
                    &self.deps,
                    principal,
                    Action::SwarmRead,
                    &row,
                    &caller,
                )
                .await?;
                Ok(AdmissionLookupView {
                    resource_kind: "swarm".to_owned(),
                    resource_id: row.id,
                    request_digest: entry.request_hash,
                    state: row.state.as_str().to_owned(),
                    accounting: None,
                    revision: None,
                    effective_digest: None,
                    mode: None,
                    command_class: None,
                    command_image: None,
                    effective_deadline: None,
                })
            }
            "swarm-messages" => {
                let parsed: crate::swarm::SwarmMessageResult =
                    serde_json::from_str(&entry.resource_id)
                        .map_err(|_| unavailable("stored swarm message result is unreadable"))?;
                let row = {
                    let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
                    daimyo_store::swarms::get(&mut conn, &parsed.event.swarm_id)
                        .await
                        .map_err(unavailable)?
                        .ok_or_else(|| {
                            Problem::new(ProblemKind::NotFound)
                                .with_detail(format!("swarm {} not found", parsed.event.swarm_id))
                        })?
                };
                crate::swarm::authorize_swarm_row(
                    &self.deps,
                    principal,
                    Action::SwarmRead,
                    &row,
                    &caller,
                )
                .await?;
                Ok(AdmissionLookupView {
                    resource_kind: "swarm_message".to_owned(),
                    resource_id: format!("{}:{}", parsed.event.swarm_id, parsed.seq),
                    request_digest: entry.request_hash,
                    state: "posted".to_owned(),
                    accounting: None,
                    revision: None,
                    effective_digest: None,
                    mode: None,
                    command_class: None,
                    command_image: None,
                    effective_deadline: None,
                })
            }
            _ => unreachable!(),
        }
    }

    /// Reads one task, authorized against the task's own org.
    ///
    /// A session turn also needs `session::read` on its session (§11a.5).
    pub async fn get(&self, principal: &Principal, task: &TaskId) -> Result<TaskView, Problem> {
        // Release the read connection before `authorize` acquires a second
        // connection to append audit records; holding one connection while
        // waiting for a second deadlocks the pool under concurrent reads.
        let (row, view, session_row, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_row(&mut conn, task).await?;
            let view = view_of(&row, &mut conn).await?;
            let caller = caller_context(&mut conn, principal).await;
            let session_row = if !principal.is_external()
                && let Some(session) = &row.session_id
            {
                let sid: daimyo_types::ids::SessionId = session.parse().map_err(|_| {
                    Problem::new(ProblemKind::Unavailable)
                        .with_detail(format!("stored session {session:?} is not a session id"))
                })?;
                Some(
                    daimyo_store::sessions::get(&mut conn, &sid)
                        .await
                        .map_err(unavailable)?
                        .ok_or_else(|| {
                            Problem::new(ProblemKind::NotFound)
                                .with_detail(format!("session {sid} not found"))
                        })?,
                )
            } else {
                None
            };
            (row, view, session_row, caller)
        };

        let decision = authorize(
            &self.deps,
            principal,
            Action::TaskRead,
            Resource::Task {
                org: view.org.clone(),
                project: view.project.clone(),
                agent: view.agent.clone(),
                task: view.id.clone(),
                owner: row.principal.clone(),
            },
            &caller,
            None,
        )
        .await?;
        decision.or_deny()?;
        if let Some(session_row) = &session_row {
            crate::session::authorize_session_row(
                &self.deps,
                principal,
                Action::SessionRead,
                session_row,
                &caller,
            )
            .await?;
        }
        Ok(view)
    }

    /// Lists tasks, newest first, authorized against the requested scope.
    ///
    /// A request naming an org, project or agent the principal may not read is
    /// `policy-denied`, not an empty page. A listing has no single task, so the
    /// check is `agent::read` on the agent scope it reads from: agents that may
    /// not be read have no tasks to list, and the baseline permits cover users
    /// and services inside their own org exactly. Session turns are then left
    /// out unless the principal may `session::read` their session (§11a.5),
    /// and a memory agent's task unless the principal may `task::read` it,
    /// since its result is a namespace's memory (§11c.3); pages are refilled
    /// past them, so a page is short only at the end.
    pub async fn list(
        &self,
        principal: &Principal,
        query: &ListTasks,
    ) -> Result<Page<TaskView>, Problem> {
        fn stored<T>(what: &str, value: &str) -> Result<T, Problem>
        where
            T: std::str::FromStr,
            T::Err: std::fmt::Display,
        {
            value.parse().map_err(|err| {
                Problem::new(ProblemKind::Unavailable)
                    .with_detail(format!("stored {what} {value:?} is invalid: {err}"))
            })
        }

        let org = query.org.clone().unwrap_or_else(|| principal.org().clone());
        // Released before `engine_tx` below: holding one engine connection
        // while waiting for a second deadlocks the pool once as many lists
        // run concurrently as it has connections (2026-10-31 outage).
        let caller = {
            let mut ctx_conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            caller_context(&mut ctx_conn, principal).await
        };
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
            None,
        )
        .await?
        .or_deny()?;

        let ids_filter: Option<Vec<String>> = query
            .ids
            .as_ref()
            .map(|ids| ids.iter().map(|id| id.as_str().to_owned()).collect());
        let authorizer = self.deps.authz.authorizer(principal.org()).await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let limit = query.limit.max(1) as usize;
        let mut items = Vec::with_capacity(limit);
        let mut readable: HashMap<String, bool> = HashMap::new();
        let mut cursor = query.cursor.clone();
        let mut next_cursor = None;
        'pages: loop {
            let filter = tasks::TaskFilter {
                org: Some(&org),
                project: query.project.as_ref(),
                agent: query.agent.as_ref(),
                state: query.state,
                ids: ids_filter.as_deref(),
                cursor: cursor.as_deref(),
                limit: limit as i64,
            };
            let rows = match &query.parent {
                Some(parent) => tasks::list_children(&mut tx, parent, &filter).await,
                None => tasks::list(&mut tx, &filter).await,
            }
            .map_err(unavailable)?;
            let session_ids: Vec<_> = rows
                .iter()
                .filter_map(|row| row.session_id.as_ref())
                .filter(|id| !readable.contains_key(*id))
                .cloned()
                .collect();
            let sessions = daimyo_store::sessions::list(
                &mut tx,
                &daimyo_store::sessions::SessionFilter {
                    ids: Some(&session_ids),
                    limit: session_ids.len() as i64,
                    ..Default::default()
                },
            )
            .await
            .map_err(unavailable)?;
            for row in sessions {
                let session = crate::session::SessionView::from_row(&row)?;
                let decision = authorizer.evaluate(&AuthzRequest {
                    principal: principal.clone(),
                    action: Action::SessionRead,
                    resource: session.resource(),
                    context: caller.clone(),
                });
                readable.insert(row.id, decision.allowed);
            }

            let more = rows.len() == limit;
            cursor = rows.last().map(|row| row.id.clone());
            for row in rows {
                if let Some(id) = &row.session_id {
                    let allowed = readable.get(id).ok_or_else(|| {
                        Problem::new(ProblemKind::NotFound)
                            .with_detail(format!("session {id} not found"))
                    })?;
                    if !allowed {
                        continue;
                    }
                }
                if daimyo_config::is_memory_agent(&row.agent) {
                    let allowed = authorizer
                        .evaluate(&AuthzRequest {
                            principal: principal.clone(),
                            action: Action::TaskRead,
                            resource: Resource::Task {
                                org: org.clone(),
                                project: stored("project", &row.project)?,
                                agent: stored("agent", &row.agent)?,
                                task: stored("task", &row.id)?,
                                owner: row.principal.clone(),
                            },
                            context: caller.clone(),
                        })
                        .allowed;
                    if !allowed {
                        continue;
                    }
                }
                items.push(row);
                if items.len() == limit {
                    next_cursor = items.last().map(|row| row.id.clone());
                    break 'pages;
                }
            }
            if !more {
                break;
            }
        }
        let items = views_of(&items, &mut tx).await?;
        Ok(Page { items, next_cursor })
    }
}

/// The project a listing reads: the requested one, the task principal's own,
/// or the agents' scope marker when neither names one.
///
/// No baseline permit reads these attributes for the listing check; only
/// `org` participates in rule 1, so the marker is safe for unscoped callers.
pub(crate) fn scope_project(principal: &Principal, project: &Option<ProjectName>) -> ProjectName {
    match (project, principal) {
        (Some(project), _) => project.clone(),
        (None, Principal::Workload { project, .. }) => project.clone(),
        (None, _) => ProjectName::new("agents").expect("project name is valid"),
    }
}

/// The agent a listing reads: the requested one, or the scope marker.
fn scope_agent(agent: &Option<AgentName>) -> AgentName {
    agent
        .clone()
        .unwrap_or_else(|| AgentName::new("agents").expect("agent name is valid"))
}

/// Ends a task that never launched in `canceled` (§8.1) and drops its lease.
///
/// The message is the cancel's own (`canceled by <principal>`, or a cascade's),
/// else the reason's default. `None` when a replica moved the task on
/// concurrently: it is starting now, and its supervisor acts on the recorded
/// cancel request instead. Otherwise returns the task and the calls the cascade
/// flagged while still admitted, for the caller to settle.
async fn cancel_unlaunched(
    conn: &mut PgConnection,
    task: &TaskId,
    row: &tasks::TaskRow,
    view: &TaskView,
) -> Result<Option<(tasks::TaskRow, Vec<TaskId>)>, Problem> {
    let (to, reason) = next_state(row.state, TaskInput::Cancel { deadline: false })
        .expect("a task that never launched cancels");
    let message = tasks::cancel_message(conn, task)
        .await
        .map_err(unavailable)?
        .unwrap_or_else(|| FailureReason::Canceled.default_message().to_owned());
    let events = TaskEvents::new(&view.org, &view.project, &view.agent, task);
    let patch = TaskPatch {
        failure_reason: reason,
        failure_message: Some(message.clone()),
        ended: true,
        ..TaskPatch::default()
    };
    let mut event = events.state(to, reason);
    event.data["message"] = json!(message);
    let subject = events.state_subject();
    let transitioned =
        match tasks::transition(conn, task, row.state, to, reason, patch, event, &subject).await {
            Ok(transitioned) => transitioned,
            Err(StoreError::StaleState) => return Ok(None),
            Err(err) => return Err(unavailable(err)),
        };
    if let Some(owner) = &row.lease_owner {
        tasks::release_lease(conn, task, owner)
            .await
            .map_err(unavailable)?;
    }
    Ok(Some((transitioned.task, transitioned.admitted_calls)))
}

/// Authorizes `action` on the task the row describes, against the row's org.
///
/// A session turn is part of its session's transcript, so the session's own
/// check applies too: `session::read` to read the turn, `session::use` for
/// anything else (§11a.5). Without it every org member could read another
/// principal's conversation through `/v1/tasks/{turn}`.
async fn authorize_task(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    action: Action,
    row: &tasks::TaskRow,
    caller: &AuthzContext,
    request_id: Option<&str>,
) -> Result<TaskView, Problem> {
    let view = view_of(row, conn).await?;
    let decision = authorize(
        deps,
        principal,
        action,
        Resource::Task {
            org: view.org.clone(),
            project: view.project.clone(),
            agent: view.agent.clone(),
            task: view.id.clone(),
            owner: row.principal.clone(),
        },
        caller,
        request_id,
    )
    .await?;
    decision.or_deny()?;
    // The external workload already passed the non-overridable own-task check.
    // Requiring transcript access here would either break its active turn or
    // grant it the whole session's personal history.
    if principal.is_external() {
        return Ok(view);
    }
    if let Some(session) = &row.session_id {
        let session_action = match action {
            Action::TaskRead => Action::SessionRead,
            _ => Action::SessionUse,
        };
        crate::session::authorize_turn(deps, conn, principal, session_action, session, caller)
            .await?;
    }
    Ok(view)
}

/// Evaluates and audits one Cedar request against the org the principal
/// belongs to.
///
/// A `Task` principal is checked with the `calls` and `sandboxes` of the
/// revision it pins (rule 2); users and services carry an empty context.
async fn authorize(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    resource: Resource,
    caller: &AuthzContext,
    request_id: Option<&str>,
) -> Result<Decision, Problem> {
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    authorizer
        .authorize(
            &deps.store,
            &AuthzRequest {
                principal: principal.clone(),
                action,
                resource,
                context: caller.clone(),
            },
            request_id,
        )
        .await
        .map_err(unavailable)
}

/// Loads the `calls` and `sandboxes` of the revision `principal` pins (§7.4 rule 2).
///
/// Non-task principals, and task principals whose revision is gone, authorize
/// with an empty context: the baseline forbids then apply without the grant.
pub(crate) async fn caller_context(conn: &mut PgConnection, principal: &Principal) -> AuthzContext {
    let Principal::Workload {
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
    let mut context = AuthzContext {
        calls: compiled.calls,
        sandboxes: compiled.sandboxes,
        ..AuthzContext::default()
    };
    if principal.is_external() && principal.task_id().is_none() {
        context.external_own_task = workload_parent(conn, principal).await.ok().flatten();
    }
    // The stores the workload holds are its memory grant: it reads every one
    // and writes only those attached `access: write` (§11c.3, SPEC-0004).
    let Principal::Workload { workload, .. } = principal else {
        return context;
    };
    let mounts = crate::memory::workload_mounts(conn, org, &compiled.memory, workload)
        .await
        .unwrap_or_default();
    for mount in mounts {
        if mount.access.is_write() {
            context.memory_write.push(mount.store.clone());
        }
        context.memory.push(mount.store);
    }
    // Data stores attached to this workload (#24): the attachment is the
    // grant; a task inherits nothing from its parent.
    let (kind, id) = crate::memory::workload_key(workload);
    for attachment in daimyo_store::data_stores::grants(conn, org.as_str(), kind, id)
        .await
        .unwrap_or_default()
    {
        if attachment.access == "write" {
            context.stores_write.push(attachment.store.clone());
        }
        context.stores.push(attachment.store);
    }
    context
}

/// Locks the authenticated parent through insertion, serializing limits with
/// other admissions and parent termination. Existing session turns take their
/// target session lock first, matching interrupt/close; take org locks afterward.
pub(crate) async fn admit_workload_call(
    conn: &mut PgConnection,
    principal: &Principal,
    cfg: &crate::EngineConfig,
    agent_call: bool,
) -> Result<Option<TaskId>, Problem> {
    let parent = workload_parent(conn, principal).await?;
    if let Some(parent) = &parent
        && agent_call
    {
        check_parent_chain(conn, parent).await?;
        let (total, concurrent) = tasks::call_counts(conn, parent)
            .await
            .map_err(unavailable)?;
        let limits = cfg.agent_call_limits;
        if total >= i64::from(limits.total) || concurrent >= i64::from(limits.concurrent) {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("Too many agent calls in this turn"));
        }
    }
    Ok(parent)
}

/// The session a background call (§11a.9) belongs to, locked until the
/// transaction ends.
///
/// Refuses with `invalid-input` unless the caller is a session workload, the
/// request is an agent call, and the session's pinned revision enabled
/// background jobs. The session row is locked here, before the parent turn
/// [`admit_workload_call`] locks, the order close, interrupt and settlement use.
async fn background_session(
    conn: &mut PgConnection,
    principal: &Principal,
    agent_call: bool,
) -> Result<daimyo_store::sessions::SessionRow, Problem> {
    let refused = || {
        Problem::new(ProblemKind::InvalidInput)
            .with_detail("background calls need a session with background jobs")
    };
    let Some(daimyo_types::workload::Workload::Session(session)) = principal.workload() else {
        return Err(refused());
    };
    if !agent_call {
        return Err(refused());
    }
    let (state, _) = daimyo_store::sessions::lock_state(conn, session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::PolicyDenied)
                .with_detail("authenticated workload has no active parent task")
        })?;
    if state.is_terminal() {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("authenticated workload has no active parent task"));
    }
    let row = daimyo_store::sessions::get(conn, session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::PolicyDenied)
                .with_detail("authenticated workload has no active parent task")
        })?;
    let org = row.org().map_err(unavailable)?;
    let agent = row.agent.parse::<AgentName>().map_err(unavailable)?;
    let revision = row.revision.parse::<RevisionId>().map_err(unavailable)?;
    let compiled = load_revision(conn, &org, &agent, &revision).await?;
    if !crate::session::jobs::opted_in(&compiled.config_contents) {
        return Err(refused());
    }
    Ok(row)
}

/// Registers the `agent_call` job of the background `child` and emits its
/// snapshot, in the admission transaction (§11a.9).
///
/// The job is attributed to the spawning turn `parent`, keeps the child's id
/// as its native id, and is `running` from admission. Registering the same
/// child again returns the stored job, so a replay never adds a second one.
async fn register_background_call(
    conn: &mut PgConnection,
    session: &daimyo_store::sessions::SessionRow,
    child: &TaskId,
    parent: &TaskId,
    req: &CreateTask,
) -> Result<(), Problem> {
    use daimyo_types::jobs::{BackgroundJob, ENGINE_GENERATION, JobKind, JobState, scoped_job_id};
    let session_id = session.session_id().map_err(unavailable)?;
    let origin = load_row(conn, parent).await?;
    let now = Utc::now();
    let job = BackgroundJob {
        id: scoped_job_id(&session_id, ENGINE_GENERATION, child.as_str()),
        session: session_id.clone(),
        generation: ENGINE_GENERATION.to_owned(),
        native_id: child.to_string(),
        revision: 1,
        kind: JobKind::AgentCall,
        mode: None,
        origin_task: parent.to_string(),
        origin_turn: origin
            .turn
            .and_then(|turn| u32::try_from(turn).ok())
            .unwrap_or(0),
        parent_tool_call_id: req
            .parent_tool_call_id
            .clone()
            .unwrap_or_else(|| "api".to_owned()),
        parent_job_id: None,
        label: format!("{}.{}", req.agent, req.operation),
        state: JobState::Running,
        created_at: now,
        started_at: Some(now),
        ended_at: None,
        command: None,
        cwd: None,
        exit_code: None,
        summary: None,
        result: None,
        output_cursor: None,
        delivery_error: None,
        output_snapshot: None,
        child_task: Some(child.to_string()),
    };
    let stored =
        daimyo_store::session_jobs::register_agent_call(conn, &session_id, &session.org_id, &job)
            .await
            .map_err(unavailable)?;
    daimyo_store::session_jobs::append_job_event(conn, session, &stored)
        .await
        .map_err(unavailable)?;
    Ok(())
}

/// Resolves only authenticated identity, never a task id supplied in input.
pub(crate) async fn workload_parent(
    conn: &mut PgConnection,
    principal: &Principal,
) -> Result<Option<TaskId>, Problem> {
    let row = match principal.workload() {
        None => return Ok(None),
        Some(daimyo_types::workload::Workload::Task(task)) => tasks::get_for_update(conn, task)
            .await
            .map_err(unavailable)?,
        Some(daimyo_types::workload::Workload::Session(session)) => {
            daimyo_store::sessions::running_turn(conn, session)
                .await
                .map_err(unavailable)?
        }
    }
    .ok_or_else(|| {
        Problem::new(ProblemKind::PolicyDenied)
            .with_detail("authenticated workload has no active parent task")
    })?;
    let Principal::Workload {
        org,
        project,
        agent,
        ..
    } = principal
    else {
        unreachable!()
    };
    if row.org_id != org.as_str()
        || row.project != project.as_str()
        || row.agent != agent.as_str()
        || row.state.is_terminal()
    {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("authenticated workload has no active parent task"));
    }
    row.task_id().map(Some).map_err(unavailable)
}

async fn check_parent_chain(conn: &mut PgConnection, parent: &TaskId) -> Result<(), Problem> {
    let mut next = Some(parent.clone());
    let mut seen = std::collections::HashSet::new();
    let mut chain = Vec::new();
    let mut depth = 1;
    while let Some(id) = next {
        let row = load_row(conn, &id).await?;
        chain.push(format!("{} ({})", row.agent, id));
        if !seen.insert(id.clone()) {
            chain.reverse();
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail(format!(
                    "Agent call depth limit (3) reached: {}",
                    chain.join(" -> ")
                ))
                .with_extra("chain", json!(chain)));
        }
        next = match tasks::parent_link(conn, &id).await.map_err(unavailable)? {
            Some((parent, agent_call)) => {
                depth += usize::from(agent_call);
                Some(parent)
            }
            None => None,
        };
    }
    if depth >= 3 {
        chain.reverse();
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail(format!(
                "Agent call depth limit (3) reached: {}",
                chain.join(" -> ")
            ))
            .with_extra("chain", json!(chain)));
    }
    Ok(())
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

/// The refusal of an invocation Cedar denied (§6.4, §7.4).
///
/// A `Task` principal whose revision does not list the callee in `calls` is
/// told which entry is missing: that is the cause an operator can fix by
/// editing the agent, and an outcome's grader or follow-up hits it first.
fn denied_invocation(
    principal: &Principal,
    caller: &AuthzContext,
    agent: &AgentName,
    operation: &OperationName,
    decision: Decision,
) -> Problem {
    let entry = format!("{}.{}", agent.as_str(), operation.as_str());
    if matches!(principal, Principal::Workload { .. }) && !caller.calls.contains(&entry) {
        return Problem::new(ProblemKind::PolicyDenied)
            .with_detail(format!("{entry} is not in this agent's calls"))
            .with_extra("policies", json!(decision.policy_ids));
    }
    denied(decision)
}

/// The deadline a task is subject to: the shorter of the requested deadline
/// and the operation's, or the 1 h default (§17).
///
/// A requested deadline of zero, or over the 8 h maximum, is `invalid-input`
/// rather than silently clamped: the task would otherwise run to a deadline
/// the caller did not ask for.
fn compute_deadline(
    requested: Option<Duration>,
    operation: Option<Duration>,
    cfg: &crate::config::EngineConfig,
) -> Result<Duration, Problem> {
    if let Some(requested) = requested {
        if requested.is_zero() {
            return Err(invalid_deadline(
                "deadline must be greater than 0s".to_owned(),
            ));
        }
        if requested > cfg.deadline_max {
            return Err(invalid_deadline(format!(
                "deadline exceeds the maximum of {}",
                human_duration(cfg.deadline_max)
            )));
        }
    }
    let mut deadline = requested.or(operation).unwrap_or(cfg.deadline_default);
    if let Some(operation) = operation {
        deadline = deadline.min(operation);
    }
    Ok(deadline.min(cfg.deadline_max))
}

/// An `invalid-input` problem about the requested deadline.
fn invalid_deadline(message: String) -> Problem {
    Problem::new(ProblemKind::InvalidInput)
        .with_detail(message.clone())
        .with_extra(
            "errors",
            json!([{ "field": "deadline", "message": message }]),
        )
}

/// Applies an optional absolute upper bound (such as a parent workflow's
/// deadline) to the computed task deadline.
fn clamp_deadline_cap(
    admitted_at: DateTime<Utc>,
    deadline: Duration,
    deadline_cap: Option<DateTime<Utc>>,
) -> Result<DateTime<Utc>, Problem> {
    if let Some(cap) = deadline_cap
        && cap <= admitted_at
    {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail("the workflow run deadline has passed")
            .with_extra("code", json!("run-terminal")));
    }
    let deadline_at =
        admitted_at + chrono::Duration::from_std(deadline).unwrap_or(chrono::Duration::MAX);
    Ok(deadline_cap.map_or(deadline_at, |cap| deadline_at.min(cap)))
}

/// The hash an idempotency key is bound to: everything that selects and shapes
/// the task, so the same key on another target or body is told apart (§8.2).
fn request_hash(req: &CreateTask, endpoint: &str) -> String {
    request_hash_inner(req, endpoint, true, true)
}

/// Pre-deploy hash shape (omitting `files`) used only when comparing an
/// already-held non-accounting key whose stored task row carries the exact same
/// `files` payload, so identical retries across a rolling deploy do not conflict.
fn request_hash_without_files(req: &CreateTask, endpoint: &str) -> String {
    request_hash_inner(req, endpoint, false, true)
}

/// Pre-deploy workflow script hash shape (`deadline: null`) used only when
/// replaying an already-held workflow key admitted before script timeouts were
/// forwarded.
fn request_hash_without_deadline(req: &CreateTask, endpoint: &str) -> String {
    request_hash_inner(req, endpoint, true, false)
}

fn request_hash_inner(
    req: &CreateTask,
    endpoint: &str,
    include_files: bool,
    include_deadline: bool,
) -> String {
    let mut shape = json!({
        "project": req.project.as_str(),
        "agent": req.agent.as_str(),
        "operation": req.operation.as_str(),
        "endpoint": endpoint,
        "deadline": include_deadline.then_some(req.deadline).flatten().map(|d| d.as_secs()),
        "input": &req.input,
        "outcome": &req.outcome,
    });
    // Only a background request carries the field, so a key claimed before
    // background calls existed keeps the hash it was bound to.
    if req.background {
        shape["background"] = json!(true);
    }
    // Likewise the attached stores: a request without any hashes as before.
    if !req.memory.is_empty() {
        shape["memory"] = json!(&req.memory);
    }
    if include_files && !req.files.is_empty() {
        shape["files"] = json!(&req.files);
    }
    if let Some(model) = &req.model {
        shape["model"] = json!(model);
    }
    if let Some(effort) = &req.reasoning_effort {
        shape["reasoningEffort"] = json!(effort);
    }
    if let Some(expected) = &req.expected_revision {
        shape["expectedRevision"] = json!(expected.as_str());
    }
    if let Some(scope) = &req.grant_scope {
        shape["grantScope"] = json!(scope);
    }
    if let Some(acct) = &req.accounting {
        shape["accounting"] = json!(acct);
    }
    if let Some(assignment) = &req.assignment {
        shape["assignment"] = json!(assignment);
    }
    if let Some(priority) = req.priority {
        shape["priority"] = json!(priority);
    }
    if let Some(fairness_key) = &req.fairness_key {
        shape["fairnessKey"] = json!(fairness_key);
    }
    idempotency::request_hash(&shape)
}

/// Shared helper for command-task admission to authorize `Action::TaskRead`.
pub(crate) async fn authorize_task_read(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &tasks::TaskRow,
    caller: &AuthzContext,
    request_id: Option<&str>,
) -> Result<TaskView, Problem> {
    authorize_task(
        deps,
        conn,
        principal,
        Action::TaskRead,
        row,
        caller,
        request_id,
    )
    .await
}

/// Shared helper for command-task admission to authorize an arbitrary Cedar resource.
pub(crate) async fn authorize_resource(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    resource: Resource,
    caller: &AuthzContext,
    request_id: Option<&str>,
) -> Result<Decision, Problem> {
    authorize(deps, principal, action, resource, caller, request_id).await
}

/// Shared helper for command-task admission to load a hydrated [`TaskView`].
pub(crate) async fn load_task_view(
    conn: &mut PgConnection,
    task: &TaskId,
) -> Result<TaskView, Problem> {
    load_view(conn, task).await
}

/// Standard `idempotency-key-reused` problem carrying `code: "idempotency_conflict"` (§8.3).
pub(crate) fn idempotency_conflict_problem() -> Problem {
    Problem::new(ProblemKind::IdempotencyKeyReused)
        .with_detail(
            "this Idempotency-Key was already used for a different request; send a new key",
        )
        .with_extra("code", json!("idempotency_conflict"))
}

/// Validates bounded per-task `model` and `reasoningEffort` overrides against
/// the pinned revision. Fails admission with `invalid-input` on any unsupported
/// or ungranted override (with `code: "unsupported_effort"` when effort is
/// unsupported by the harness or level).
pub(crate) fn validate_harness_overrides(
    compiled: &CompiledRevision,
    model: Option<&str>,
    reasoning_effort: Option<&str>,
) -> Result<(), Problem> {
    if model.is_none() && reasoning_effort.is_none() {
        return Ok(());
    }
    let Some(kind) = compiled.harness else {
        let problem = Problem::new(ProblemKind::InvalidInput).with_detail(
            "task model and reasoningEffort overrides are only supported on harness agents",
        );
        return Err(if reasoning_effort.is_some() {
            problem.with_extra("code", json!("unsupported_effort"))
        } else {
            problem
        });
    };
    if let Some(model) = model
        && (model.trim().is_empty() || !compiled.allows_model(model))
    {
        return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
            "task model {model:?} is not allowed by the pinned revision's model grants"
        )));
    }
    if let Some(effort) = reasoning_effort
        && let Err(detail) = kind.validate_reasoning_effort(effort, "task reasoningEffort")
    {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail(detail)
            .with_extra("code", json!("unsupported_effort")));
    }
    Ok(())
}

fn validate_task_overrides(compiled: &CompiledRevision, req: &CreateTask) -> Result<(), Problem> {
    validate_harness_overrides(
        compiled,
        req.model.as_deref(),
        req.reasoning_effort.as_deref(),
    )
}

/// The audit resource of the request's operation: the canonical
/// `orgs/<org>/projects/<project>/agents/<agent>/operations/<operation>` that
/// every `agent::invoke` row names (§15.2).
fn operation_resource(req: &CreateTask) -> String {
    Resource::Operation {
        org: req.org.clone(),
        project: req.project.clone(),
        agent: req.agent.clone(),
        operation: req.operation.clone(),
    }
    .to_string()
}

/// Inserts the task row `id`, whose idempotency key the caller claimed.
#[allow(clippy::too_many_arguments)]
async fn insert_task(
    conn: &mut PgConnection,
    id: &TaskId,
    req: &CreateTask,
    principal: &Principal,
    revision: &RevisionId,
    endpoint: &str,
    compiled: &CompiledRevision,
    state: TaskState,
    deadline: DateTime<Utc>,
    parent: Option<&TaskId>,
    agent_call: bool,
    background_call: bool,
) -> Result<(), Problem> {
    tasks::insert(
        conn,
        &NewTask {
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
            act: daimyo_authz::act_chain(principal),
            deadline,
            session_id: None,
            files: serde_json::to_value(&req.files).expect("file inputs serialize"),
            outcome: req
                .outcome
                .as_ref()
                .map(|outcome| serde_json::to_value(outcome).expect("outcome serializes")),
            endpoint: Some(endpoint.to_owned()),
            config_version: i64::from(compiled.config_version()),
            fingerprint: Some(compiled.content_hash.clone()),
            turn: None,
            parent_turn: None,
            background_call,
            model: req.model.clone(),
            reasoning_effort: compiled
                .effective_reasoning_effort(&req.operation, req.reasoning_effort.as_deref()),
        },
    )
    .await
    .map_err(unavailable)?;
    tasks::set_runtime(conn, id, crate::session::runtime_class(compiled))
        .await
        .map_err(unavailable)?;
    if req.priority.is_some() || req.fairness_key.is_some() {
        sqlx::query("UPDATE tasks SET priority = $2, fairness_key = $3 WHERE id = $1")
            .bind(id.as_str())
            .bind(req.priority)
            .bind(req.fairness_key.as_deref().filter(|k| !k.is_empty()))
            .execute(&mut *conn)
            .await
            .map_err(unavailable)?;
    }
    let effective_grants = req.grant_scope.as_deref().map(|scope| {
        daimyo_types::grant_scope::narrow_grants(&compiled.grants, scope)
            .expect("grant_scope validated before insert_task")
    });
    let digest = daimyo_types::grant_scope::effective_grant_digest(
        effective_grants
            .as_deref()
            .unwrap_or(compiled.grants.as_slice()),
    );
    daimyo_store::grant_state::set_task_grants(conn, id, effective_grants.as_deref(), &digest)
        .await
        .map_err(unavailable)?;
    if let Some(parent) = parent {
        if agent_call {
            tasks::set_parent(conn, id, parent)
                .await
                .map_err(unavailable)?;
        } else {
            tasks::set_system_parent(conn, id, parent)
                .await
                .map_err(unavailable)?;
        }
    }
    Ok(())
}

/// Writes the `rejected` event and stamps the failure reason and message onto
/// a task that was inserted already terminal, where `tasks::transition` cannot
/// start.
async fn record_rejection(
    conn: &mut PgConnection,
    task: &TaskId,
    events: &TaskEvents,
    reason: FailureReason,
    message: &str,
) -> Result<(), Problem> {
    tasks::mark_rejected(conn, task, reason, message)
        .await
        .map_err(unavailable)?;
    let mut event = events.state(TaskState::Rejected, Some(reason));
    event.data["message"] = json!(message);
    daimyo_store::task_events::append_progress(conn, task, event, &events.state_subject())
        .await
        .map_err(unavailable)?;
    Ok(())
}

/// The first quota scope whose concurrent tasks are at their limit, in
/// org → project → agent order: `(scope, limit, active)` (Q4).
async fn quota_exceeded(
    conn: &mut PgConnection,
    req: &CreateTask,
    agent_row: &agents::AgentRow,
    runtime: &str,
    cfg: &crate::config::EngineConfig,
) -> Result<Option<(String, u32, i64)>, Problem> {
    let (org_limit, active) = if runtime == "molecule" {
        let active = tasks::count_active_by_org_runtime(conn, &req.org, runtime)
            .await
            .map_err(unavailable)?;
        (cfg.quota_default_molecule_tasks, active)
    } else {
        let org_row = orgs::get(conn, req.org.as_str())
            .await
            .map_err(unavailable)?;
        let org_limit = org_row
            .as_ref()
            .map(|row| quota_of(&row.spec))
            .transpose()?
            .flatten()
            .unwrap_or(cfg.quota_default_concurrent_tasks);
        let active = tasks::count_active_by_org_runtime(conn, &req.org, runtime)
            .await
            .map_err(unavailable)?;
        (org_limit, active)
    };
    if active >= i64::from(org_limit) {
        return Ok(Some(("org".to_owned(), org_limit, active)));
    }

    if let Some(project_row) = projects::get(conn, req.org.as_str(), req.project.as_str())
        .await
        .map_err(unavailable)?
        && let Some(limit) = project_quota_of(&project_row.spec)?
    {
        let active = tasks::count_active_by_project(conn, &req.org, &req.project)
            .await
            .map_err(unavailable)?;
        if active >= i64::from(limit) {
            return Ok(Some(("project".to_owned(), limit, active)));
        }
    }

    if let Some(limit) = agent_quota_of(&agent_row.spec)? {
        let active = tasks::count_active_by_agent(conn, &req.org, &req.agent)
            .await
            .map_err(unavailable)?;
        if active >= i64::from(limit) {
            return Ok(Some(("agent".to_owned(), limit, active)));
        }
    }

    Ok(None)
}

/// The org's concurrent-task quota, or `None` when the spec names none.
fn quota_of(spec: &Value) -> Result<Option<u32>, Problem> {
    let spec: OrgSpec = serde_json::from_value(spec.clone()).map_err(|err| {
        Problem::new(ProblemKind::Unavailable).with_detail(format!("org spec did not parse: {err}"))
    })?;
    Ok(spec.quotas.concurrent_tasks)
}

/// The project's concurrent-task quota, or `None` when the spec names none (Q4).
fn project_quota_of(spec: &Value) -> Result<Option<u32>, Problem> {
    let spec: ProjectSpec = serde_json::from_value(spec.clone()).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("project spec did not parse: {err}"))
    })?;
    Ok(spec.quotas.and_then(|quotas| quotas.concurrent_tasks))
}

/// The agent's concurrent-task quota, or `None` when the spec names none (Q4).
///
/// `Agent.spec.limits.concurrentTasks` is additive: the mirrored agent row
/// carries the full CRD spec, so an unknown shape is stored-but-unset, never
/// a rejection.
fn agent_quota_of(spec: &Value) -> Result<Option<u32>, Problem> {
    Ok(spec
        .get("limits")
        .and_then(|limits| limits.get("concurrentTasks"))
        .and_then(Value::as_u64)
        .and_then(|limit| u32::try_from(limit).ok()))
}

/// The first budget scope whose remainder cannot cover the projected spend:
/// `(scope, remaining_usd)` (Q3).
///
/// The projection is the sum of the task's model-grant `budgetUsd`; a task with
/// no model budget spends nothing and is always admitted. The project scope
/// is checked before the org scope, so the tighter remainder reports first.
pub(crate) async fn budget_exceeded(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    revision: &CompiledRevision,
) -> Result<Option<(String, f64)>, Problem> {
    let projected = projected_spend(revision);
    if projected <= 0.0 {
        return Ok(None);
    }
    let month = current_month();

    if let Some(project_row) = projects::get(conn, org.as_str(), project.as_str())
        .await
        .map_err(unavailable)?
        && let Some(monthly) = project_budget_of(&project_row.spec)?
    {
        let spent = ledger::month_total(conn, org, Some(project), month)
            .await
            .map_err(unavailable)?;
        let remaining = monthly - decimal_to_f64(spent);
        if projected > remaining {
            return Ok(Some(("project".to_owned(), remaining.max(0.0))));
        }
    }

    let org_monthly = orgs::get(conn, org.as_str())
        .await
        .map_err(unavailable)?
        .map(|row| org_budget_of(&row.spec))
        .transpose()?
        .flatten();
    if let Some(monthly) = org_monthly {
        let spent = ledger::month_total(conn, org, None, month)
            .await
            .map_err(unavailable)?;
        let remaining = monthly - decimal_to_f64(spent);
        if projected > remaining {
            return Ok(Some(("org".to_owned(), remaining.max(0.0))));
        }
    }

    Ok(None)
}

pub(crate) fn budget_problem(scope: &str, remaining_usd: f64) -> Problem {
    Problem::new(ProblemKind::BudgetExceeded)
        .with_detail(format!(
            "the {scope} budget remainder is {remaining_usd} USD"
        ))
        .with_extra("scope", json!(scope))
        .with_extra("remainingUsd", json!(remaining_usd))
}

/// The task's projected spend: the sum of its model-grant `budgetUsd` (Q3).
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
    task: &'a TaskId,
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
        object.insert("task".to_owned(), json!(audit.task.to_string()));
    }
    crate::audit::append_in(
        conn,
        &crate::audit::AuditRecord {
            org: principal.org().clone(),
            principal: principal.sub(),
            act: daimyo_authz::act_chain(principal),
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
    crate::session::placement_revision(conn, org, agent, revision).await
}

pub(crate) async fn load_row(
    conn: &mut PgConnection,
    task: &TaskId,
) -> Result<tasks::TaskRow, Problem> {
    tasks::get(conn, task)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("task {task} not found"))
        })
}

async fn load_view(conn: &mut PgConnection, task: &TaskId) -> Result<TaskView, Problem> {
    view_of(&load_row(conn, task).await?, conn).await
}

async fn resolve_task_effective_digest(
    conn: &mut PgConnection,
    row: &tasks::TaskRow,
    state: &daimyo_store::grant_state::WorkloadGrantState,
) -> Result<Option<String>, Problem> {
    if let Some(digest) = &state.effective_grant_digest {
        return Ok(Some(digest.clone()));
    }
    if let Some(grants) = &state.effective_grants {
        return Ok(Some(daimyo_types::grant_scope::effective_grant_digest(
            grants,
        )));
    }
    if let Ok(org) = row.org()
        && let Ok(agent) = AgentName::new(&row.agent)
        && let Ok(rev) = RevisionId::new(&row.revision)
        && let Ok(compiled) = load_revision(conn, &org, &agent, &rev).await
    {
        return Ok(Some(daimyo_types::grant_scope::effective_grant_digest(
            &compiled.grants,
        )));
    }
    Ok(Some(daimyo_types::grant_scope::effective_grant_digest(&[])))
}

/// Outcome of one grant-fencing attempt for a revoking workload.
#[derive(Clone, Debug)]
pub(crate) enum FenceOutcome {
    /// Workload is durably `drained`.
    Drained(daimyo_store::grant_state::WorkloadGrantState),
    /// Legacy sidecar accepted the 2-arg revoked grants file; do not re-fence
    /// every tick—wait until pod teardown or the 60s push drain window elapses.
    LegacyInstalled(daimyo_store::grant_state::WorkloadGrantState),
    /// Fence did not confirm drain yet (transient error or in-flight launch).
    Pending(daimyo_store::grant_state::WorkloadGrantState),
}

impl FenceOutcome {
    pub(crate) fn into_state(self) -> daimyo_store::grant_state::WorkloadGrantState {
        match self {
            Self::Drained(s) | Self::LegacyInstalled(s) | Self::Pending(s) => s,
        }
    }
}

/// Executes broker credential revocation and live pod grant fencing for a
/// revoking task without holding any DB connection or advisory lock across
/// backend I/O (R3 G2). Called both inline from `Admission::revoke_grants` and
/// from the dedicated background reconciler for any task still in `revoking`.
pub(crate) async fn fence_task_grants_for(
    deps: &EngineDeps,
    task: &TaskId,
) -> Result<FenceOutcome, ()> {
    let workload = daimyo_types::workload::Workload::Task(task.clone());
    // Short read under transaction-scoped row lock to observe any handle
    // committed concurrently with `mark_task_revoking`.
    let fresh_row = {
        let mut tx = deps.store.engine_tx().await.map_err(|_| ())?;
        let _ = daimyo_store::grant_state::get_task_for_update(&mut tx, task)
            .await
            .map_err(|_| ())?;
        let row = tasks::get(&mut tx, task).await.map_err(|_| ())?.ok_or(())?;
        tx.commit().await.map_err(|_| ())?;
        row
    };
    if let Ok(mut conn) = deps.store.engine_conn().await {
        let _ = deps.broker.revoke_except_models(&mut conn, &workload).await;
    }
    let mut legacy_installed = false;
    let drained = if let Some(raw_handle) = fresh_row.backend_handle.clone() {
        let handle = daimyo_launcher::Handle(raw_handle);
        let empty = daimyo_types::grants::GrantsFile::revoked(workload);
        match deps.backend.replace_grants(&handle, &empty).await {
            Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_)) => true,
            Err(daimyo_launcher::LaunchError::LegacyRevocationNotDrained) => {
                if fresh_row.state.is_terminal()
                    && matches!(
                        deps.backend.finish(&handle).await,
                        Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
                    )
                {
                    true
                } else {
                    let window_elapsed = match deps.store.engine_conn().await {
                        Ok(mut conn) => daimyo_store::grant_state::get_task(&mut conn, task)
                            .await
                            .ok()
                            .flatten()
                            .and_then(|gs| gs.revoked_at)
                            .is_some_and(|at| Utc::now() - at >= chrono::Duration::seconds(60)),
                        Err(_) => false,
                    };
                    if !window_elapsed {
                        legacy_installed = true;
                        tracing::info!(
                            %task,
                            "legacy sidecar revoked without --wait-drain; staying revoking until pod teardown or push drain window"
                        );
                    }
                    window_elapsed
                }
            }
            Err(error) => {
                if fresh_row.state.is_terminal()
                    && matches!(
                        deps.backend.finish(&handle).await,
                        Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
                    )
                {
                    true
                } else {
                    tracing::warn!(%task, %error, "live task grant fence did not confirm drain yet");
                    false
                }
            }
        }
    } else if fresh_row.state.is_terminal() {
        true
    } else {
        // A task in `Starting`, or any non-terminal task with an active
        // supervisor lease (e.g. `Admitted` while `backend.start()` is in
        // flight before `backend_handle` is persisted), MUST stay `Revoking`
        // until the supervisor aborts or fences it (R2 §2.3).
        let has_live_lease = fresh_row.lease_owner.is_some()
            && fresh_row
                .lease_expires_at
                .is_some_and(|exp| exp > Utc::now());
        fresh_row.state == TaskState::Admitted && !has_live_lease
    };
    let mut conn = deps.store.engine_conn().await.map_err(|_| ())?;
    if drained {
        let state = daimyo_store::grant_state::mark_task_drained(&mut conn, task)
            .await
            .map_err(|_| ())?
            .ok_or(())?;
        Ok(FenceOutcome::Drained(state))
    } else {
        let state = daimyo_store::grant_state::get_task(&mut conn, task)
            .await
            .map_err(|_| ())?
            .ok_or(())?;
        if legacy_installed {
            Ok(FenceOutcome::LegacyInstalled(state))
        } else {
            Ok(FenceOutcome::Pending(state))
        }
    }
}

fn task_grant_state_view(
    task: &TaskId,
    state: daimyo_store::grant_state::WorkloadGrantState,
) -> crate::view::GrantStateView {
    crate::view::GrantStateView {
        workload_kind: "task".to_owned(),
        workload_id: task.to_string(),
        epoch: state.grant_epoch,
        revoked_epoch: state.grant_revoked_epoch,
        effective_digest: state.effective_grant_digest,
        state: state.drain_state,
        revoked_at: state.revoked_at,
        drained_at: state.drained_at,
    }
}

/// Both GET and list read the same fields, once per visible page. Only
/// completed tasks with an outcome expose grades (§6.4).
async fn views_of(
    rows: &[tasks::TaskRow],
    conn: &mut PgConnection,
) -> Result<Vec<TaskView>, Problem> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<_> = rows.iter().map(|row| row.id.clone()).collect();
    let graded: Vec<_> = rows
        .iter()
        .filter(|row| row.state.is_terminal() && row.outcome.is_some())
        .map(|row| row.id.clone())
        .collect();
    let mut details = tasks::details(conn, &ids).await.map_err(unavailable)?;
    let costs = daimyo_store::ledger::costs_usd(conn, &ids)
        .await
        .map_err(unavailable)?;
    let grades = daimyo_store::grades::by_task(conn, &graded)
        .await
        .map_err(unavailable)?;

    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let mut view = TaskView::from_row(row).map_err(row_unreadable)?;
        let detail = details.remove(&row.id).ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("task {} not found", row.id))
        })?;
        view.parent_task_id = detail
            .parent_task_id
            .as_deref()
            .map(parse_task_id)
            .transpose()?;
        view.effective_grant_digest = detail.effective_grant_digest;
        view.grant_epoch = Some(detail.grant_epoch);
        view.assignment = detail.assignment_id;
        view.accounting =
            detail
                .budget_id
                .map(|budget_id| daimyo_types::budget::AccountingBinding {
                    budget_id,
                    budget_org: None,
                    label: detail.accounting_label,
                    operation: detail.accounting_operation,
                });
        if detail.task_mode == "command" {
            view.mode = Some(detail.task_mode);
            if let Some(sqlx::types::Json(spec)) = detail.command_spec {
                view.command_class = Some(spec.class);
                view.command_image = Some(spec.image);
            }
        }
        view.assignment_digest = detail.assignment_digest;
        view.cost_usd = costs.get(&row.id).copied();
        if let Some(grades) = grades.get(&row.id) {
            view.grades = grades.iter().map(|grade| grade.grade()).collect();
        }
        items.push(view);
    }
    Ok(items)
}

async fn view_of(row: &tasks::TaskRow, conn: &mut PgConnection) -> Result<TaskView, Problem> {
    views_of(std::slice::from_ref(row), conn)
        .await?
        .pop()
        .ok_or_else(|| Problem::new(ProblemKind::NotFound))
}

fn parse_task_id(value: &str) -> Result<TaskId, Problem> {
    value.parse().map_err(|_| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("stored task id {value:?} is not a task id"))
    })
}

/// The `revision-not-ready` problem for an endpoint with no ready revision,
/// naming the `Ready` condition that says why when the revision has one
/// (campaign 2 I-D4). Shared by task admission and session resolution.
pub(crate) fn not_ready_problem(
    agent: &str,
    endpoint: &str,
    condition: Option<&NotReadyReason>,
) -> Problem {
    let problem = Problem::new(ProblemKind::RevisionNotReady)
        .with_extra("agent", json!(agent))
        .with_extra("endpoint", json!(endpoint));
    match condition {
        Some(condition) => problem
            .with_detail(format!(
                "endpoint {endpoint} of {agent} has no ready revision: Ready=False {}: {}",
                condition.reason, condition.message
            ))
            .with_extra("condition", json!(condition.reason)),
        None => problem.with_detail(format!(
            "endpoint {endpoint} of {agent} has no ready revision"
        )),
    }
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    warn!(error = %err, "store error during admission");
    Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed")
}

/// The built-in dreamer's settings: the server's claude-code image, the
/// `[memory] dreamerModel` and its budget (§11c.3). A dream cannot run without
/// a model or an image, so their absence is `invalid-input` (422).
pub(crate) fn dreamer_config(
    cfg: &crate::config::EngineConfig,
) -> Result<(&str, &str, f64), Problem> {
    let Some(model) = cfg.memory_dreamer_model.as_deref() else {
        return Err(
            Problem::new(ProblemKind::InvalidInput).with_detail("no dreamer model configured")
        );
    };
    let Some(image) = cfg.dreamer_image.as_deref() else {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("no claude-code harness image configured for the dreamer"));
    };
    Ok((image, model, cfg.memory_dreamer_budget_usd))
}

/// The built-in observer's settings: the memory agents' image, the `[memory]
/// observerModel` and its budget (§11c.3). Without a model or an image
/// nothing is observed, and asking for an observation is `invalid-input`.
pub(crate) fn observer_config(
    cfg: &crate::config::EngineConfig,
) -> Result<(&str, &str, f64), Problem> {
    let Some(model) = cfg.memory_observer_model.as_deref() else {
        return Err(
            Problem::new(ProblemKind::InvalidInput).with_detail("no observer model configured")
        );
    };
    let Some(image) = cfg.dreamer_image.as_deref() else {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("no claude-code harness image configured for the observer"));
    };
    Ok((image, model, cfg.memory_observer_budget_usd))
}

/// The refusal of a built-in agent the engine cannot mirror: a revision that
/// is not ready, or a store failure.
fn platform_problem(err: daimyo_config::ControllerError, agent: &str) -> Problem {
    match err {
        daimyo_config::ControllerError::PlatformNotReady(reason) => {
            Problem::new(ProblemKind::RevisionNotReady)
                .with_detail(format!("the built-in {agent} is not usable: {reason}"))
                .with_extra("agent", json!(agent))
        }
        other => unavailable(other),
    }
}

fn row_unreadable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable)
        .with_detail(format!("stored task could not be read: {err}"))
}

/// Refuses a molecule workload whose Git write grants set a restriction no
/// runner reports enforcing.
pub(crate) fn refuse_unsupported_git(
    support: &RunnerGitSupport,
    grants: &[daimyo_types::crd::GrantSpec],
) -> Result<(), Problem> {
    let missing = support.missing(&daimyo_types::grant_scope::git_restrictions_spec(grants));
    if missing.is_empty() {
        return Ok(());
    }
    Err(Problem::new(ProblemKind::PolicyDenied)
        .with_detail(format!(
            "no molecule runner enforces the git write restriction(s): {}",
            restriction_names(&missing)
        ))
        .with_extra("code", json!("scoped_git_unsupported_runtime")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_config::CompiledRevision;
    use daimyo_types::crd::{GrantSpec, HarnessKind, ModelGrant, Resources};
    use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName};
    use daimyo_types::task::{TriggerInfo, TriggerKind};
    use serde_json::json;

    fn sample_req(model: Option<&str>, reasoning_effort: Option<&str>) -> CreateTask {
        CreateTask {
            memory: Vec::new(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("foundry").unwrap(),
            agent: AgentName::new("forecaster").unwrap(),
            operation: OperationName::new("forecast").unwrap(),
            input: json!({"prompt": "hi"}),
            endpoint: None,
            idempotency_key: "k1".to_owned(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:test"),
            deadline: None,
            request_id: None,
            files: Vec::new(),
            outcome: None,
            background: false,
            parent_tool_call_id: None,
            model: model.map(str::to_owned),
            reasoning_effort: reasoning_effort.map(str::to_owned),
            expected_revision: None,
            grant_scope: None,
            ..Default::default()
        }
    }

    fn compiled_revision(harness: Option<HarnessKind>) -> CompiledRevision {
        CompiledRevision {
            requirements: Vec::new(),
            session_machine: None,
            trust: Default::default(),
            image: "img:1".to_owned(),
            harness,
            harness_image_custom: false,
            contract: "v1".to_owned(),
            operations: Vec::new(),
            resources: Resources::default(),
            grants: vec![GrantSpec {
                name: "models".to_owned(),
                model: Some(ModelGrant {
                    models: vec!["moira/frontier".to_owned(), "moira/strong".to_owned()],
                    budget_usd: Some(5.0),
                    gateway: false,
                }),
                git: None,
                http: None,
                mcp: None,
                s3: None,
                tunnel: None,
                kubernetes: None,
            }],
            sandboxes: Vec::new(),
            calls: Vec::new(),
            durability: None,
            config: None,
            config_contents: json!({}),
            tool_policies: None,
            memory: Vec::new(),
            mounts: Vec::new(),
            git_author: None,
            content_hash: "fp".to_owned(),
        }
    }

    #[test]
    fn validate_task_overrides_enforces_all_invariants() {
        let image_rev = compiled_revision(None);
        assert!(validate_task_overrides(&image_rev, &sample_req(None, None)).is_ok());
        let err = validate_task_overrides(&image_rev, &sample_req(Some("moira/strong"), None))
            .unwrap_err();
        assert_eq!(err.kind, ProblemKind::InvalidInput);
        let err = validate_task_overrides(&image_rev, &sample_req(None, Some("high"))).unwrap_err();
        assert_eq!(err.kind, ProblemKind::InvalidInput);

        let claude_rev = compiled_revision(Some(HarnessKind::ClaudeCode));
        assert!(
            validate_task_overrides(&claude_rev, &sample_req(Some("moira/frontier"), None)).is_ok()
        );
        let err = validate_task_overrides(&claude_rev, &sample_req(Some("moira/ungranted"), None))
            .unwrap_err();
        assert_eq!(err.kind, ProblemKind::InvalidInput);
        for level in ["low", "medium", "high"] {
            assert!(
                validate_task_overrides(&claude_rev, &sample_req(None, Some(level))).is_ok(),
                "claude-code should accept {level}"
            );
        }
        let err =
            validate_task_overrides(&claude_rev, &sample_req(None, Some("extreme"))).unwrap_err();
        assert_eq!(err.kind, ProblemKind::InvalidInput);
        assert_eq!(err.extra.get("code"), Some(&json!("unsupported_effort")));

        let omp_rev = compiled_revision(Some(HarnessKind::Omp));
        for level in ["low", "medium", "high"] {
            assert!(
                validate_task_overrides(&omp_rev, &sample_req(None, Some(level))).is_ok(),
                "omp should accept {level}"
            );
        }
        let err = validate_task_overrides(&omp_rev, &sample_req(None, Some("max"))).unwrap_err();
        assert_eq!(err.kind, ProblemKind::InvalidInput);
        assert_eq!(err.extra.get("code"), Some(&json!("unsupported_effort")));

        let strands_rev = compiled_revision(Some(HarnessKind::Strands));
        let err =
            validate_task_overrides(&strands_rev, &sample_req(None, Some("high"))).unwrap_err();
        assert_eq!(err.kind, ProblemKind::InvalidInput);
        assert_eq!(err.extra.get("code"), Some(&json!("unsupported_effort")));

        let mol_rev = compiled_revision(Some(HarnessKind::Molecule));
        assert!(
            validate_task_overrides(&mol_rev, &sample_req(Some("moira/frontier"), Some("high")))
                .is_ok()
        );
        let err = validate_task_overrides(&mol_rev, &sample_req(None, Some("   "))).unwrap_err();
        assert_eq!(err.kind, ProblemKind::InvalidInput);
        assert_eq!(err.extra.get("code"), Some(&json!("unsupported_effort")));
    }

    #[test]
    fn request_hash_changes_with_model_and_reasoning_effort() {
        let base = request_hash(&sample_req(None, None), "stable");
        let with_model = request_hash(&sample_req(Some("moira/frontier"), None), "stable");
        let with_effort = request_hash(&sample_req(Some("moira/frontier"), Some("high")), "stable");
        let diff_effort = request_hash(&sample_req(Some("moira/frontier"), Some("low")), "stable");
        assert_ne!(base, with_model);
        assert_ne!(with_model, with_effort);
        assert_ne!(with_effort, diff_effort);
    }

    #[test]
    fn request_hash_changes_with_priority_and_fairness_key() {
        let base = request_hash(&sample_req(None, None), "stable");
        let mut p1 = sample_req(None, None);
        p1.priority = Some(1);
        let h_p1 = request_hash(&p1, "stable");
        let mut p1_key = p1.clone();
        p1_key.fairness_key = Some("triage-run1".to_owned());
        let h_p1_key = request_hash(&p1_key, "stable");
        let mut p1_other_key = p1;
        p1_other_key.fairness_key = Some("triage-run2".to_owned());
        let h_p1_other_key = request_hash(&p1_other_key, "stable");
        assert_ne!(base, h_p1);
        assert_ne!(h_p1, h_p1_key);
        assert_ne!(h_p1_key, h_p1_other_key);
    }

    #[test]
    fn deadline_cap_clamps_without_perturbing_request_hash_and_matches_legacy_none() {
        let now = Utc::now();
        let mut req = sample_req(None, None);
        let base_hash = request_hash(&req, "stable");

        req.deadline_cap = Some(now + chrono::Duration::seconds(60));
        assert_eq!(
            request_hash(&req, "stable"),
            base_hash,
            "deadline_cap must not disturb the idempotency request hash"
        );

        req.deadline = Some(Duration::from_secs(300));
        assert_ne!(request_hash(&req, "stable"), base_hash);
        assert_eq!(
            request_hash_without_deadline(&req, "stable"),
            base_hash,
            "legacy workflow keys created with deadline: None remain replayable"
        );

        let cap_early = now + chrono::Duration::seconds(60);
        assert_eq!(
            clamp_deadline_cap(now, Duration::from_secs(3600), Some(cap_early)).unwrap(),
            cap_early
        );
        let cap_late = now + chrono::Duration::seconds(7200);
        assert_eq!(
            clamp_deadline_cap(now, Duration::from_secs(3600), Some(cap_late)).unwrap(),
            now + chrono::Duration::seconds(3600)
        );
        let err = clamp_deadline_cap(now, Duration::from_secs(60), Some(now)).unwrap_err();
        assert_eq!(err.kind, ProblemKind::Conflict);
        assert_eq!(err.extra.get("code"), Some(&json!("run-terminal")));
    }
}
