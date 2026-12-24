//! Durable, model-free command task admission and supervision (§8.6).
//!
//! `POST /v1/orgs/{org}/projects/{project}/command-tasks` admits a regular
//! durable task with `task_mode = 'command'`, reserved identity
//! `command-runner/exec` (`r-1`), frozen `SandboxClass` settings, validated
//! model-free grants, zero-cost accounting attribution, and full-body
//! principal-scoped idempotency.

#![allow(clippy::result_large_err)]

use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use daimyo_authz::{Action, Resource};
use daimyo_broker::MintContext;
use daimyo_config::{
    COMMAND_RUNNER_AGENT, COMMAND_RUNNER_OPERATION, COMMAND_RUNNER_REVISION, validate_git_grants,
    validate_grant_names, validate_kubernetes_grants,
};
use daimyo_launcher::{Handle, LaunchSpec, LaunchTarget, Runtime, WorkspaceVolume};
use daimyo_store::{command_tasks as cmd_store, idempotency, orgs, projects, sandboxes, tasks};
use daimyo_types::budget::AccountingBinding;
use daimyo_types::command_task::{CommandTaskSpec, validate_assignment_uuid, validate_result_path};
use daimyo_types::crd::{
    GrantSpec, OrgSpec, ProjectSpec, SANDBOX_TTL_MAX_SECS, SandboxClassSpec, image_repository_of,
    is_strict_digest_image, repository_allows, tasks_namespace,
};
use daimyo_types::files::FileInput;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::admission::{self, IDEMPOTENCY_SCOPE};
use crate::deps::EngineDeps;
use crate::events::TaskEvents;
use crate::machine::{TaskInput, next_state};
use crate::outcome::Heart;
use crate::supervisor::SuperviseOutcome;
use crate::view::TaskView;

/// Poll interval for cancellation while a command task is running.
const CANCEL_POLL: Duration = Duration::from_millis(200);

/// How long a command adopted after its deadline has to hand over a result it
/// already finished, before it is timed out and its pod is deleted.
const ADOPTED_RESULT_GRACE: Duration = Duration::from_secs(20);

/// Request to admit a durable model-free command task (§8.6).
#[derive(Clone, Debug, PartialEq)]
pub struct CreateCommandTask {
    /// Owning organization.
    pub org: OrgName,
    /// Owning project.
    pub project: ProjectName,
    /// Ready `SandboxClass` name.
    pub class: String,
    /// Caller-resolved digest image (`repository@sha256:<64 hex>`).
    pub image: String,
    /// Non-empty argument vector executed once.
    pub command: Vec<String>,
    /// File inputs staged read-only into `/workspace/inputs`.
    pub files: Vec<FileInput>,
    /// Explicit model-free grants validated directly against org policy (`[]` = no grants).
    pub grants: Vec<GrantSpec>,
    /// Positive requested deadline, capped at `SandboxClass.maxTtl` and platform max.
    pub deadline: Duration,
    /// Caller dispatch assignment UUID.
    pub assignment: String,
    /// Accounting binding (zero-cost attribution; budget must exist).
    pub accounting: AccountingBinding,
    /// Structured JSON input object passed to the command.
    pub input: Value,
    /// Relative path under the writable output directory to capture (<= 64 KiB).
    pub result_path: String,
    /// Caller-supplied idempotency key (required).
    pub idempotency_key: String,
    /// Optional request id for audit correlation.
    pub request_id: Option<String>,
}

/// Canonical full-body idempotency hash for command task admission (§8.3, §8.6).
pub(crate) fn command_request_hash(req: &CreateCommandTask) -> String {
    let shape = json!({
        "mode": "command",
        "project": req.project.as_str(),
        "class": &req.class,
        "image": &req.image,
        "command": &req.command,
        "files": &req.files,
        "grants": &req.grants,
        "deadline": req.deadline.as_secs(),
        "assignment": &req.assignment,
        "accounting": &req.accounting,
        "input": &req.input,
        "resultPath": &req.result_path,
    });
    idempotency::request_hash(&shape)
}

/// Admits a durable, model-free command task (§8.6).
pub(crate) async fn create_command_task(
    deps: &Arc<EngineDeps>,
    principal: &Principal,
    req: &CreateCommandTask,
) -> Result<TaskView, Problem> {
    // 1. Structural input validation (before DB/policy work).
    if req.idempotency_key.trim().is_empty() {
        return Err(invalid("Idempotency-Key is required"));
    }
    if req.class.trim().is_empty() {
        return Err(invalid("class must be non-empty"));
    }
    if req.command.is_empty() || req.command[0].is_empty() {
        return Err(invalid("command must be a non-empty argument vector"));
    }
    if req.deadline.is_zero() {
        return Err(invalid("deadline must be greater than zero"));
    }
    if !req.input.is_object() {
        return Err(invalid("input must be a JSON object"));
    }
    validate_result_path(&req.result_path).map_err(invalid)?;
    validate_assignment_uuid(&req.assignment).map_err(invalid)?;
    req.accounting.validate().map_err(invalid)?;
    if let Some(payer) = &req.accounting.budget_org
        && payer != &req.org
    {
        return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
            "cross-org budget binding ({payer} != {}) is not configured",
            req.org
        )));
    }
    if matches!(principal, Principal::Workload { .. }) {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("workloads may not admit command tasks directly"));
    }

    let sub = principal.sub();
    let hash = command_request_hash(req);
    let key = idempotency::KeyRef {
        org_id: req.org.as_str(),
        scope: IDEMPOTENCY_SCOPE,
        principal: &sub,
        key: &req.idempotency_key,
    };

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;

    // 2. Early idempotency replay BEFORE resolving SandboxClass: retries
    //    return the original admitted task even if the class later changed (§8.6).
    if let Some((resource_id, held_hash)) = idempotency::held_with_hash(&mut tx, key)
        .await
        .map_err(unavailable)?
    {
        if held_hash.as_deref() != Some(hash.as_str()) {
            return Err(admission::idempotency_conflict_problem());
        }
        let existing: TaskId = resource_id
            .parse()
            .map_err(|_| unavailable("stored task id is unreadable"))?;
        let caller = admission::caller_context(&mut tx, principal).await;
        let row = admission::load_row(&mut tx, &existing).await?;
        let view = admission::authorize_task_read(
            deps,
            &mut tx,
            principal,
            &row,
            &caller,
            req.request_id.as_deref(),
        )
        .await?;
        return Ok(view);
    }

    // 3. Verify project exists and authorize caller on BOTH SandboxClass AND the
    //    target project (`command-runner/exec` under `Project::<project>`, 1.8).
    if principal.org() != &req.org {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail(format!("cannot admit command tasks in org {}", req.org)));
    }
    let project_row = projects::get(&mut tx, req.org.as_str(), req.project.as_str())
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("project {} not found", req.project))
        })?;
    let caller = admission::caller_context(&mut tx, principal).await;
    let decision = admission::authorize_resource(
        deps,
        principal,
        Action::SandboxCreate,
        Resource::SandboxClass {
            org: req.org.clone(),
            class: req.class.clone(),
        },
        &caller,
        req.request_id.as_deref(),
    )
    .await?;
    if !decision.allowed {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail(format!(
                "principal is not permitted to run command tasks on sandbox class {}",
                req.class
            ))
            .with_extra("policies", json!(decision.policy_ids)));
    }
    let reserved_agent = AgentName::new(COMMAND_RUNNER_AGENT).expect("valid reserved agent");
    let reserved_operation =
        OperationName::new(COMMAND_RUNNER_OPERATION).expect("valid reserved operation");
    let proj_decision = admission::authorize_resource(
        deps,
        principal,
        Action::AgentInvoke,
        Resource::Operation {
            org: req.org.clone(),
            project: req.project.clone(),
            agent: reserved_agent.clone(),
            operation: reserved_operation.clone(),
        },
        &caller,
        req.request_id.as_deref(),
    )
    .await?;
    if !proj_decision.allowed {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail(format!(
                "principal is not permitted to admit command tasks in project {}",
                req.project
            ))
            .with_extra("policies", json!(proj_decision.policy_ids)));
    }

    // 4. Resolve ready SandboxClass and verify pinned image digest (§8.6).
    let class_row = sandboxes::get_class(&mut tx, req.org.as_str(), &req.class)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("sandbox class {} not found", req.class))
        })?;
    if !class_row.ready {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!("sandbox class {} is not ready", req.class)));
    }
    let class_spec: SandboxClassSpec = serde_json::from_value(class_row.spec).map_err(|err| {
        unavailable(format!(
            "sandbox class {} spec unreadable: {err}",
            req.class
        ))
    })?;
    let resolved_image = resolve_command_image(&class_spec, &req.image)?;

    // 5. Cap requested deadline at SandboxClass.maxTtl and platform max (§8.6).
    let requested_delta = TimeDelta::from_std(req.deadline)
        .unwrap_or_else(|_| TimeDelta::seconds(SANDBOX_TTL_MAX_SECS as i64));
    let platform_max = TimeDelta::seconds(SANDBOX_TTL_MAX_SECS as i64);
    let effective_delta = requested_delta
        .min(class_spec.max_ttl.to_time_delta())
        .min(platform_max);
    let effective_secs = u64::try_from(effective_delta.num_seconds().max(1)).unwrap_or(1);
    let admitted_at = Utc::now();
    let deadline_at = admitted_at + TimeDelta::seconds(effective_secs as i64);

    // 6. Validate file inputs against caller read authority.
    let pinned_inputs = crate::files::check_inputs(
        &mut tx,
        deps.as_ref(),
        principal,
        &req.org,
        &req.files,
        Some(req.assignment.as_str()),
    )
    .await?;

    // 7. Validate grants directly against org allowlists and reject any model grant (§8.6).
    let org_row = orgs::get(&mut tx, req.org.as_str())
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("organization {} not found", req.org))
        })?;
    let org_spec: OrgSpec = serde_json::from_value(org_row.spec)
        .map_err(|err| unavailable(format!("org {} spec unreadable: {err}", req.org)))?;
    validate_command_grants(&req.grants, &org_spec)?;

    // 8. Validate accounting budget exists in this org (zero-cost attribution).
    if daimyo_store::budgets::get(&mut tx, req.org.as_str(), &req.accounting.budget_id)
        .await
        .map_err(unavailable)?
        .is_none()
    {
        return Err(Problem::new(ProblemKind::NotFound)
            .with_detail(format!("budget {} not found", req.accounting.budget_id)));
    }

    // 9. Claim principal-scoped idempotency key.
    let task = TaskId::generate();
    match idempotency::claim(&mut tx, key, task.as_str(), &hash)
        .await
        .map_err(unavailable)?
    {
        idempotency::Claim::Owned => {}
        idempotency::Claim::Held {
            resource_id,
            request_hash: held,
        } => {
            if held.as_deref() != Some(hash.as_str()) {
                return Err(admission::idempotency_conflict_problem());
            }
            let existing: TaskId = resource_id
                .parse()
                .map_err(|_| unavailable("stored task id is unreadable"))?;
            return admission::load_task_view(&mut tx, &existing).await;
        }
    }

    // 10. Org & project concurrent task quotas.
    tasks::lock_admission(&mut tx, &req.org)
        .await
        .map_err(unavailable)?;
    if let Some((scope, limit, active)) =
        check_command_quotas(&mut tx, &req.org, &req.project, &org_spec, &project_row).await?
    {
        idempotency::release(&mut tx, key, task.as_str())
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        deps.metrics.observe_rejection(&scope);
        return Err(Problem::new(ProblemKind::QuotaExceeded)
            .with_detail(format!(
                "{active} {scope} tasks are active, the limit is {limit}"
            ))
            .with_extra("limit", json!(limit))
            .with_extra("scope", json!(scope)));
    }

    // 11. Persist task row under reserved `command-runner/exec` (`r-1`) + frozen command spec.
    let agent = AgentName::new(COMMAND_RUNNER_AGENT).expect("valid reserved agent");
    let operation = OperationName::new(COMMAND_RUNNER_OPERATION).expect("valid reserved operation");
    let revision = RevisionId::new(COMMAND_RUNNER_REVISION).expect("valid reserved revision");
    let principal_groups = match principal {
        Principal::User { groups, .. } => groups.clone(),
        _ => Vec::new(),
    };
    let command_spec = CommandTaskSpec {
        class: req.class.clone(),
        image: resolved_image,
        command: req.command.clone(),
        result_path: req.result_path.clone(),
        input: req.input.clone(),
        resources: class_spec.resources,
        env: class_spec.env,
        effective_deadline_secs: effective_secs,
        grants: req.grants.clone(),
        principal_groups,
    };
    let grant_digest = daimyo_types::grant_scope::effective_grant_digest(&req.grants);
    let trigger = TriggerInfo::new(TriggerKind::Api, principal.sub());

    tasks::insert(
        &mut tx,
        &tasks::NewTask {
            id: task.clone(),
            org: req.org.clone(),
            project: req.project.clone(),
            agent: agent.clone(),
            operation: operation.clone(),
            revision: revision.clone(),
            state: TaskState::Pending,
            input: req.input.clone(),
            trigger: serde_json::to_value(&trigger).expect("trigger serializes"),
            principal: principal.sub(),
            act: daimyo_authz::act_chain(principal),
            deadline: deadline_at,
            session_id: None,
            files: serde_json::to_value(&req.files).expect("files serialize"),
            outcome: None,
            endpoint: None,
            config_version: 0,
            fingerprint: Some(grant_digest.clone()),
            turn: None,
            parent_turn: None,
            background_call: false,
            model: None,
            reasoning_effort: None,
        },
    )
    .await
    .map_err(unavailable)?;
    tasks::set_runtime(&mut tx, &task, "pod")
        .await
        .map_err(unavailable)?;
    cmd_store::set_command_spec(&mut tx, &task, &command_spec)
        .await
        .map_err(unavailable)?;
    daimyo_store::grant_state::set_task_grants(&mut tx, &task, Some(&req.grants), &grant_digest)
        .await
        .map_err(unavailable)?;
    daimyo_store::budgets::set_task_accounting(
        &mut tx,
        &task,
        Some(req.accounting.budget_id.as_str()),
        req.accounting.label.as_deref(),
        req.accounting.operation.as_deref(),
        Some(req.assignment.as_str()),
    )
    .await
    .map_err(unavailable)?;
    crate::files::persist_pinned_inputs(&mut tx, &req.org, &task, &pinned_inputs).await?;

    let events = TaskEvents::new(&req.org, &req.project, &agent, &task);
    let (state, reason) = next_state(TaskState::Pending, TaskInput::Admit).expect("pending admits");
    tasks::transition(
        &mut tx,
        &task,
        TaskState::Pending,
        state,
        reason,
        tasks::TaskPatch::default(),
        events.state(state, reason),
        &events.state_subject(),
    )
    .await
    .map_err(unavailable)?;

    crate::audit::append_in(
        &mut tx,
        &crate::audit::AuditRecord {
            org: req.org.clone(),
            principal: principal.sub(),
            act: daimyo_authz::act_chain(principal),
            action: "command_task::create".to_owned(),
            resource: format!(
                "orgs/{}/projects/{}/command-tasks/{task}",
                req.org, req.project
            ),
            decision: crate::audit::Decision::Allow,
            policy_ids: decision.policy_ids,
            request_id: req.request_id.clone(),
            detail: json!({
                "task": task.as_str(),
                "class": &req.class,
                "image": &command_spec.image,
            }),
        },
    )
    .await
    .map_err(unavailable)?;

    let view = admission::load_task_view(&mut tx, &task).await?;
    tx.commit().await.map_err(unavailable)?;
    Ok(view)
}

/// Supervises a durable model-free command task from `Admitted`/`Starting`/`Running`
/// through completion, cancellation, deadline, or graceful shutdown/adoption (§8.6).
///
/// The lease is renewed all along, the launch included: once it lapses, the
/// adoption scan hands the task to another supervisor, which starts the command
/// again. A refused renewal drops the supervision on the spot: the pod and the
/// task are another claim's then. Both futures are polled all the time, so neither holds a database
/// connection while the other waits for one.
pub(crate) async fn supervise_command_task(
    deps: Arc<EngineDeps>,
    task: TaskId,
    owner: String,
    spec: CommandTaskSpec,
    shutdown: CancellationToken,
) -> SuperviseOutcome {
    let heart = Heart::Task {
        task: task.clone(),
        owner,
    };
    let renewing = async {
        let mut tick = tokio::time::interval(deps.cfg.lease_renew);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if !heart.beat(&deps).await {
                // The end of the task drops the lease too; what is left to
                // settle then is still this supervision's.
                let row = crate::completion::load_row(&deps, &task).await;
                if row.is_some_and(|row| row.state.is_terminal()) {
                    std::future::pending::<()>().await;
                }
                return;
            }
        }
    };
    tokio::select! {
        biased;
        () = renewing => {
            warn!(%task, "the lease is another claim's; supervision of the command stops");
            SuperviseOutcome::LostLease
        }
        outcome = supervise_leased(Arc::clone(&deps), task.clone(), &heart, spec, shutdown) => outcome,
    }
}

/// [`supervise_command_task`] under a lease its caller renews.
async fn supervise_leased(
    deps: Arc<EngineDeps>,
    task: TaskId,
    heart: &Heart,
    spec: CommandTaskSpec,
    shutdown: CancellationToken,
) -> SuperviseOutcome {
    let row = {
        let Ok(mut conn) = deps.store.engine_conn().await else {
            return SuperviseOutcome::LostLease;
        };
        match tasks::get(&mut conn, &task).await {
            Ok(Some(row)) => row,
            _ => return SuperviseOutcome::LostLease,
        }
    };
    if row.state.is_terminal() {
        return SuperviseOutcome::Terminal(row.state);
    }
    let Ok(org) = row.org() else {
        return SuperviseOutcome::LostLease;
    };
    let Ok(project) = row.project.parse::<ProjectName>() else {
        return SuperviseOutcome::LostLease;
    };
    let Ok(agent) = row.agent.parse::<AgentName>() else {
        return SuperviseOutcome::LostLease;
    };
    let Ok(operation) = row.operation.parse::<OperationName>() else {
        return SuperviseOutcome::LostLease;
    };
    let Ok(revision) = row.revision.parse::<RevisionId>() else {
        return SuperviseOutcome::LostLease;
    };
    let events = TaskEvents::new(&org, &project, &agent, &task);

    // 1. Ensure the command pod is started (or re-attach to the persisted handle
    //    when adopting a task after a controller restart!).
    let adopted = row.backend_handle.is_some();
    let handle = if let Some(raw_handle) = row.backend_handle.clone() {
        Handle(raw_handle)
    } else {
        // Move Admitted -> Starting.
        if row.state == TaskState::Admitted
            && !transition_task(
                &deps,
                heart,
                TaskState::Admitted,
                TaskInput::Launched,
                tasks::TaskPatch::default(),
                &events,
                None,
            )
            .await
        {
            return SuperviseOutcome::LostLease;
        }
        // Check cancel, grant revocation, project existence, current org grant
        // policy, and Cedar authorization BEFORE minting (1.8, R2 §2.4). Cancel
        // takes priority over revocation so canceling while Starting ends `Canceled`.
        if let Some(outcome) = handle_pre_launch_abort(
            &deps,
            heart,
            &task,
            &org,
            &project,
            &row.principal,
            &spec,
            None,
            &events,
        )
        .await
        {
            return outcome;
        }

        if !heart.confirmed(&deps).await {
            return SuperviseOutcome::LostLease;
        }

        // Mint admitted model-free grants (guaranteed zero model keys) and presign file inputs.
        let trigger: TriggerInfo = serde_json::from_value(row.trigger.clone())
            .unwrap_or_else(|_| TriggerInfo::new(TriggerKind::Api, row.principal.clone()));
        let launch_target = LaunchTarget {
            workload: Workload::Task(task.clone()),
            org: org.clone(),
            project: project.clone(),
            agent: agent.clone(),
        };
        let mint_ctx = MintContext {
            trust: Default::default(),
            workload: Workload::Task(task.clone()),
            org: org.clone(),
            project: project.clone(),
            agent: agent.clone(),
            revision: revision.clone(),
            deadline: row.deadline,
            trigger,
            session: None,
            effective_model: None,
            narrowed_models: None,
            model_fallbacks: Default::default(),
            swarm: None,
            model_budget_cap_usd: None,
            shared_user: None,
        };
        let act = command_row_act(&row);
        let minted = if spec.grants.iter().any(|g| g.kubernetes.is_some()) {
            match deps.backend.prepare_grants(&launch_target).await {
                Ok(binding) => {
                    deps.broker
                        .mint_set_for_secret(
                            &deps.store,
                            &mint_ctx,
                            Some(row.principal.as_str()),
                            &spec.grants,
                            &operation,
                            act,
                            &binding,
                        )
                        .await
                }
                Err(err) => {
                    let saved = finish_terminal(
                        &deps,
                        heart,
                        &task,
                        TaskState::Starting,
                        TaskInput::StartFailed,
                        tasks::TaskPatch {
                            failure_message: Some(format!(
                                "reserving grants Secret for command task failed: {err}"
                            )),
                            ended: true,
                            ..Default::default()
                        },
                        &events,
                    )
                    .await;
                    return ended(saved, TaskState::Failed);
                }
            }
        } else {
            deps.broker
                .mint_set(
                    &deps.store,
                    &mint_ctx,
                    Some(row.principal.as_str()),
                    &spec.grants,
                    &operation,
                    act,
                )
                .await
        };
        let minted = match minted {
            Ok(m) => m,
            Err(err) => {
                let saved = finish_terminal(
                    &deps,
                    heart,
                    &task,
                    TaskState::Starting,
                    TaskInput::StartFailed,
                    tasks::TaskPatch {
                        failure_message: Some(format!("minting command grants failed: {err}")),
                        ended: true,
                        ..Default::default()
                    },
                    &events,
                )
                .await;
                return ended(saved, TaskState::Failed);
            }
        };
        let files =
            match crate::files::presign_inputs_for_task(&deps, &org, Some(&task), &row.files, &[])
                .await
            {
                Ok(files) => files,
                Err(err) => {
                    if let Ok(mut conn) = deps.store.engine_conn().await {
                        let _ = deps
                            .broker
                            .revoke_set(&mut conn, &Workload::Task(task.clone()), &minted.id)
                            .await;
                    }
                    let (failure_reason, failure_message) = match err {
                        crate::files::PresignInputsError::AvailabilityHold(msg) => (
                            Some(daimyo_types::task::FailureReason::AvailabilityHold),
                            format!("availability hold: {msg}"),
                        ),
                        other => (
                            None,
                            format!("presigning command file inputs failed: {other}"),
                        ),
                    };
                    let saved = finish_terminal(
                        &deps,
                        heart,
                        &task,
                        TaskState::Starting,
                        TaskInput::StartFailed,
                        tasks::TaskPatch {
                            failure_reason,
                            failure_message: Some(failure_message),
                            ended: true,
                            ..Default::default()
                        },
                        &events,
                    )
                    .await;
                    return ended(saved, TaskState::Failed);
                }
            };

        // Re-check cancel, revocation, Cedar authorization, and org policy RIGHT
        // BEFORE calling `start_command` (1.8, R2 §2.4) so a cancel, revocation,
        // or policy change arriving during mint/presign never launches a pod.
        if let Some(outcome) = handle_pre_launch_abort(
            &deps,
            heart,
            &task,
            &org,
            &project,
            &row.principal,
            &spec,
            Some(&minted.id),
            &events,
        )
        .await
        {
            return outcome;
        }

        let launch_spec = LaunchSpec {
            runtime: Runtime::Pod,
            target: launch_target,
            image: spec.image.clone(),
            resources: spec.resources.clone(),
            env: spec.env.clone(),
            grants: minted.file,
            config_bundle: json!({}),
            deadline: row.deadline,
            sidecar_image: deps.cfg.sidecar_image.clone(),
            namespace: tasks_namespace(&org),
            restore: None,
            journal_restore: None,
            files,
            memory_fetch: None,
            workspace_readonly_in_sidecar: false,
            readonly_input_slots: crate::files::file_set_slots(&row.files),
            mounts: Vec::new(),
            workspace: WorkspaceVolume::EmptyDir,
            cache_affinity: None,
        };

        let full_grants_if_scoped = launch_spec
            .grants
            .has_scoped_git_write()
            .then(|| launch_spec.grants.clone());
        let mut initial_launch = launch_spec.clone();
        if full_grants_if_scoped.is_some() {
            initial_launch.grants = launch_spec.grants.without_scoped_git_writes();
        }

        if !heart.confirmed(&deps).await {
            if let Ok(mut conn) = deps.store.engine_conn().await {
                let _ = deps
                    .broker
                    .revoke_set(&mut conn, &Workload::Task(task.clone()), &minted.id)
                    .await;
            }
            return SuperviseOutcome::LostLease;
        }
        let started_handle = match deps.backend.start_command(&initial_launch, &spec).await {
            Ok(h) => h,
            Err(err) => {
                if let Ok(mut conn) = deps.store.engine_conn().await {
                    let _ = deps
                        .broker
                        .revoke_set(&mut conn, &Workload::Task(task.clone()), &minted.id)
                        .await;
                }
                let err_str = err.to_string();
                let failure_reason = err_str
                    .contains("availability hold:")
                    .then_some(daimyo_types::task::FailureReason::AvailabilityHold);
                let saved = finish_terminal(
                    &deps,
                    heart,
                    &task,
                    TaskState::Starting,
                    TaskInput::StartFailed,
                    tasks::TaskPatch {
                        failure_reason,
                        failure_message: Some(format!("launching command task failed: {err_str}")),
                        ended: true,
                        ..Default::default()
                    },
                    &events,
                )
                .await;
                return ended(saved, TaskState::Failed);
            }
        };
        // A newer claim's pod has the same name, so without the claim it is
        // neither written to nor removed from here on. A task that ended while
        // its pod was created gets no newer claim: the pod goes at once.
        if !heart.confirmed(&deps).await {
            let row = crate::completion::load_row(&deps, &task).await;
            let Some(ended) = row.filter(|row| row.state.is_terminal()) else {
                return SuperviseOutcome::LostLease;
            };
            if let Err(err) = deps.backend.finish(&started_handle).await {
                warn!(%task, error = %err, "the ended task's pod could not be finished; the sweep reaps it");
            }
            if let Ok(mut conn) = deps.store.engine_conn().await {
                let _ = deps
                    .broker
                    .revoke_set(&mut conn, &Workload::Task(task.clone()), &minted.id)
                    .await;
            }
            return SuperviseOutcome::Terminal(ended.state);
        }
        // Re-check cancel/revocation after `start_command` (fail closed on DB
        // errors) without holding any DB connection or advisory lock across I/O (R3 G2).
        let cmd_workload = Workload::Task(task.clone());
        let (canceled_after_start, revoked_after_start) = match deps.store.engine_conn().await {
            Ok(mut conn) => {
                let c = tasks::cancel_requested(&mut conn, &task)
                    .await
                    .unwrap_or(false);
                let r = match daimyo_store::grant_state::get_task(&mut conn, &task).await {
                    Ok(Some(gs)) => gs.grant_revoked_epoch.is_some(),
                    Ok(None) | Err(_) => true, // Fail closed on DB error.
                };
                (c, r)
            }
            Err(_) => (false, true), // Fail closed on DB error.
        };
        if canceled_after_start || revoked_after_start {
            return abort_started_command(
                &deps,
                heart,
                &started_handle,
                &cmd_workload,
                &minted.id,
                canceled_after_start,
                &events,
            )
            .await;
        }
        if let Some(full_grants) = full_grants_if_scoped {
            let supported = deps
                .backend
                .sidecar_supports_scoped_git(&started_handle)
                .await
                .unwrap_or(false);
            if !supported {
                let _ = deps.backend.finish(&started_handle).await;
                let saved = finish_terminal(
                    &deps,
                    heart,
                    &task,
                    TaskState::Starting,
                    TaskInput::StartFailed,
                    tasks::TaskPatch {
                        failure_message: Some(
                            "sidecar does not advertise scoped-git-writes capability".into(),
                        ),
                        ended: true,
                        ..Default::default()
                    },
                    &events,
                )
                .await;
                return ended(saved, TaskState::Failed);
            }
            if let Err(err) = deps
                .backend
                .replace_grants(&started_handle, &full_grants)
                .await
            {
                let _ = deps.backend.finish(&started_handle).await;
                let saved = finish_terminal(
                    &deps,
                    heart,
                    &task,
                    TaskState::Starting,
                    TaskInput::StartFailed,
                    tasks::TaskPatch {
                        failure_message: Some(format!(
                            "installing scoped git grants on command task failed: {err}"
                        )),
                        ended: true,
                        ..Default::default()
                    },
                    &events,
                )
                .await;
                return ended(saved, TaskState::Failed);
            }
        }

        // Atomically re-check cancel/revocation under a `FOR UPDATE` row lock
        // AND persist `backend_handle` + `Starting -> Running` in ONE transaction (R3 G2).
        enum CommitRunning {
            Committed,
            Canceled,
            Revoked,
            LostLease,
        }
        let committed = {
            match deps.store.engine_tx().await {
                Ok(mut tx) => {
                    let gs = daimyo_store::grant_state::get_task_for_update(&mut tx, &task)
                        .await
                        .ok()
                        .flatten();
                    let canceled_now = tasks::cancel_requested(&mut tx, &task)
                        .await
                        .unwrap_or(false);
                    if canceled_now {
                        CommitRunning::Canceled
                    } else if gs.is_none_or(|s| s.grant_revoked_epoch.is_some()) {
                        CommitRunning::Revoked
                    } else if let Ok((to, reason)) =
                        next_state(TaskState::Starting, TaskInput::Streamed)
                    {
                        let event = events.state(to, reason);
                        let running_patch = tasks::TaskPatch {
                            backend_handle: Some(started_handle.0.clone()),
                            ..Default::default()
                        };
                        match tasks::transition(
                            &mut tx,
                            &task,
                            TaskState::Starting,
                            to,
                            reason,
                            running_patch,
                            event,
                            &events.state_subject(),
                        )
                        .await
                        {
                            Ok(moved)
                                if moved.task.lease_owner.as_deref() == Some(heart.owner())
                                    && tx.commit().await.is_ok() =>
                            {
                                CommitRunning::Committed
                            }
                            _ => CommitRunning::LostLease,
                        }
                    } else {
                        CommitRunning::LostLease
                    }
                }
                Err(_) => CommitRunning::LostLease,
            }
        };
        match committed {
            CommitRunning::Committed => started_handle,
            CommitRunning::Canceled => {
                return abort_started_command(
                    &deps,
                    heart,
                    &started_handle,
                    &cmd_workload,
                    &minted.id,
                    true,
                    &events,
                )
                .await;
            }
            CommitRunning::Revoked => {
                return abort_started_command(
                    &deps,
                    heart,
                    &started_handle,
                    &cmd_workload,
                    &minted.id,
                    false,
                    &events,
                )
                .await;
            }
            CommitRunning::LostLease => {
                if heart.confirmed(&deps).await {
                    let _ = deps.backend.finish(&started_handle).await;
                }
                return SuperviseOutcome::LostLease;
            }
        }
    };

    // 1b. If adopted while already canceled, stop the pod and finish Canceled
    //     immediately instead of waiting on `wait_command`.
    let canceled = match deps.store.engine_conn().await {
        Ok(mut conn) => tasks::cancel_requested(&mut conn, &task)
            .await
            .unwrap_or(false),
        Err(_) => false,
    };
    if canceled {
        if !heart.confirmed(&deps).await {
            return SuperviseOutcome::LostLease;
        }
        let _ = deps.backend.finish(&handle).await;
        record_fence(&deps, heart, &task, None).await;
        let saved = finish_cancel_from(
            &deps,
            heart,
            &task,
            TaskState::Running,
            false,
            "command task canceled",
            &events,
        )
        .await;
        return ended(saved, TaskState::Canceled);
    }

    // 2. Wait for command exit, racing against cancellation, deadline, and graceful shutdown.
    let wait_fut = deps.backend.wait_command(&handle, &spec);
    tokio::pin!(wait_fut);

    // A command may have exited in time while no engine ran. Read its result
    // before the deadline deletes the pod that holds it.
    let overdue = if adopted {
        ADOPTED_RESULT_GRACE
    } else {
        Duration::ZERO
    };
    let remaining = (row.deadline - Utc::now()).to_std().unwrap_or(overdue);
    let deadline_sleep = tokio::time::sleep(remaining);
    tokio::pin!(deadline_sleep);

    let mut cancel_tick = tokio::time::interval(CANCEL_POLL);
    cancel_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                // Graceful shutdown: leave the pod running and release our lease
                // so a restarted controller adopts and finishes the command task!
                if let Ok(mut tx) = deps.store.engine_tx().await {
                    let _ = tasks::release_lease(&mut tx, &task, heart.owner()).await;
                    let _ = tx.commit().await;
                }
                return SuperviseOutcome::Shutdown;
            }
            _ = &mut deadline_sleep => {
                if !heart.confirmed(&deps).await {
                    return SuperviseOutcome::LostLease;
                }
                let _ = deps.backend.finish(&handle).await;
                let saved = finish_cancel_or_timeout(
                    &deps,
                    heart,
                    &task,
                    true,
                    "command task exceeded its deadline",
                    &events,
                )
                .await;
                return ended(saved, TaskState::TimedOut);
            }
            _ = cancel_tick.tick() => {
                let canceled = match deps.store.engine_conn().await {
                    Ok(mut conn) => tasks::cancel_requested(&mut conn, &task).await.unwrap_or(false),
                    Err(_) => false,
                };
                if canceled {
                    if !heart.confirmed(&deps).await {
                        return SuperviseOutcome::LostLease;
                    }
                    let _ = deps.backend.finish(&handle).await;
                    let saved = finish_cancel_or_timeout(
                        &deps,
                        heart,
                        &task,
                        false,
                        "command task canceled",
                        &events,
                    )
                    .await;
                    return ended(saved, TaskState::Canceled);
                }
            }
            result = &mut wait_fut => {
                match result {
                    Ok(outcome) => {
                        // Persist terminal Succeeded + captured result BEFORE
                        // tearing down the pod so a crash between persist and
                        // delete never loses a completed measurement (1.8, R2 §2.4).
                        // If persisting fails, keep the pod alive and return
                        // LostLease so adoption recovers the result!
                        let result_json = serde_json::to_value(&outcome).expect("outcome serializes");
                        let persisted = finish_terminal(
                            &deps,
                            heart,
                            &task,
                            TaskState::Running,
                            TaskInput::Result { valid: true },
                            tasks::TaskPatch {
                                result: Some(result_json),
                                ended: true,
                                ..Default::default()
                            },
                            &events,
                        )
                        .await;
                        if !persisted {
                            return SuperviseOutcome::LostLease;
                        }
                        let _ = deps.backend.finish(&handle).await;
                        return SuperviseOutcome::Terminal(TaskState::Succeeded);
                    }
                    Err(err) => {
                        let persisted = finish_terminal(
                            &deps,
                            heart,
                            &task,
                            TaskState::Running,
                            TaskInput::AgentFailed,
                            tasks::TaskPatch {
                                failure_message: Some(format!("command task failed: {err}")),
                                ended: true,
                                ..Default::default()
                            },
                            &events,
                        )
                        .await;
                        if !persisted {
                            return SuperviseOutcome::LostLease;
                        }
                        let _ = deps.backend.finish(&handle).await;
                        return SuperviseOutcome::Terminal(TaskState::Failed);
                    }
                }
            }
        }
    }
}

fn resolve_command_image(class: &SandboxClassSpec, requested: &str) -> Result<String, Problem> {
    match (&class.image, &class.image_repository) {
        (Some(fixed), None) => {
            if requested != fixed {
                return Err(Problem::new(ProblemKind::ImageNotAllowed).with_detail(format!(
                    "sandbox class has fixed image {fixed:?}; requested {requested:?} does not match"
                )));
            }
            Ok(fixed.clone())
        }
        (None, Some(repository)) => {
            let admitted = is_strict_digest_image(requested)
                && image_repository_of(requested)
                    .is_some_and(|named| repository_allows(repository, named));
            if !admitted {
                return Err(
                    Problem::new(ProblemKind::ImageNotAllowed).with_detail(format!(
                        "image {requested:?} is not a strict digest under repository {repository:?}"
                    )),
                );
            }
            Ok(requested.to_owned())
        }
        _ => Err(Problem::new(ProblemKind::Conflict)
            .with_detail("sandbox class defines neither fixed image nor imageRepository")),
    }
}

fn validate_command_grants(grants: &[GrantSpec], org_spec: &OrgSpec) -> Result<(), Problem> {
    if grants.is_empty() {
        return Ok(());
    }
    for grant in grants {
        if grant.model.is_some() {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail(format!(
                    "command tasks are model-free; model grant {:?} is forbidden",
                    grant.name
                ))
                .with_extra("code", json!("model_grant_forbidden")));
        }
        let kinds = usize::from(grant.git.is_some())
            + usize::from(grant.http.is_some())
            + usize::from(grant.mcp.is_some())
            + usize::from(grant.s3.is_some())
            + usize::from(grant.tunnel.is_some())
            + usize::from(grant.kubernetes.is_some());
        if kinds != 1 {
            return Err(invalid(format!(
                "grant {:?} must declare exactly one grant kind",
                grant.name
            )));
        }
        for secret in grant.secret_refs() {
            if let Err(why) = secret.check_in_org(&org_spec.secrets.openbao_path) {
                return Err(Problem::new(ProblemKind::PolicyDenied)
                    .with_detail(format!("grant {:?}: {why}", grant.name)));
            }
        }
    }
    validate_grant_names(grants).map_err(invalid)?;
    let allowed_repos: Vec<String> = org_spec
        .git
        .as_ref()
        .map(|g| g.allowed_repos.clone())
        .unwrap_or_default();
    validate_git_grants(grants, &allowed_repos).map_err(|msg| {
        Problem::new(ProblemKind::PolicyDenied)
            .with_detail(msg)
            .with_extra("code", json!("grant_policy_denied"))
    })?;
    let allowed_k8s: Vec<String> = org_spec
        .kubernetes
        .as_ref()
        .map(|k| k.service_accounts.clone())
        .unwrap_or_default();
    validate_kubernetes_grants(grants, &allowed_k8s).map_err(|msg| {
        Problem::new(ProblemKind::PolicyDenied)
            .with_detail(msg)
            .with_extra("code", json!("grant_policy_denied"))
    })?;
    Ok(())
}

async fn check_command_quotas(
    conn: &mut sqlx::postgres::PgConnection,
    org: &OrgName,
    project: &ProjectName,
    org_spec: &OrgSpec,
    project_row: &projects::ProjectRow,
) -> Result<Option<(String, u32, i64)>, Problem> {
    if let Some(limit) = org_spec.quotas.concurrent_tasks {
        let active = tasks::count_active_by_org(conn, org)
            .await
            .map_err(unavailable)?;
        if active >= i64::from(limit) {
            return Ok(Some(("org".to_owned(), limit, active)));
        }
    }
    if let Ok(spec) = serde_json::from_value::<ProjectSpec>(project_row.spec.clone())
        && let Some(limit) = spec.quotas.as_ref().and_then(|q| q.concurrent_tasks)
    {
        let active = tasks::count_active_by_project(conn, org, project)
            .await
            .map_err(unavailable)?;
        if active >= i64::from(limit) {
            return Ok(Some(("project".to_owned(), limit, active)));
        }
    }
    Ok(None)
}

fn command_row_act(row: &tasks::TaskRow) -> Option<daimyo_types::principal::Actor> {
    let stored: Option<daimyo_types::principal::Actor> = row
        .act
        .clone()
        .and_then(|act| serde_json::from_value(act).ok());
    Some(match stored {
        Some(actor) if actor.sub == row.principal => actor,
        Some(actor) => daimyo_types::principal::Actor::new(row.principal.clone(), Some(actor)),
        None => daimyo_types::principal::Actor::new(row.principal.clone(), None),
    })
}

enum PreLaunchAbort {
    Canceled,
    Revoked,
    Policy(String),
}

fn reconstruct_command_principal(
    org: &OrgName,
    sub: &str,
    groups: &[String],
) -> Result<Principal, String> {
    let sub = sub.trim();
    if sub.is_empty() {
        return Err("command task principal is empty".to_owned());
    }
    if sub.starts_with("task:") || sub.starts_with("session:") {
        return Err(format!(
            "workload principal {sub:?} may not launch command tasks"
        ));
    }
    if let Some(id) = sub.strip_prefix("user:") {
        if id.is_empty() {
            return Err("user principal has an empty id".to_owned());
        }
        return Ok(Principal::User {
            org: org.clone(),
            id: id.to_owned(),
            groups: groups.to_vec(),
        });
    }
    Ok(Principal::Service {
        org: org.clone(),
        id: sub.to_owned(),
    })
}

async fn pre_launch_abort_check(
    deps: &Arc<EngineDeps>,
    task: &TaskId,
    org: &OrgName,
    project: &ProjectName,
    principal_sub: &str,
    spec: &CommandTaskSpec,
) -> Result<Option<PreLaunchAbort>, ()> {
    let mut conn = deps.store.engine_conn().await.map_err(|_| ())?;
    if tasks::cancel_requested(&mut conn, task)
        .await
        .map_err(|_| ())?
    {
        return Ok(Some(PreLaunchAbort::Canceled));
    }
    let Some(gs) = daimyo_store::grant_state::get_task(&mut conn, task)
        .await
        .map_err(|_| ())?
    else {
        return Err(());
    };
    if gs.grant_revoked_epoch.is_some() {
        return Ok(Some(PreLaunchAbort::Revoked));
    }
    if projects::get(&mut conn, org.as_str(), project.as_str())
        .await
        .map_err(|_| ())?
        .is_none()
    {
        return Ok(Some(PreLaunchAbort::Policy(format!(
            "project {project} no longer exists"
        ))));
    }
    let Some(org_row) = orgs::get(&mut conn, org.as_str()).await.map_err(|_| ())? else {
        return Ok(Some(PreLaunchAbort::Policy(format!(
            "organization {org} no longer exists"
        ))));
    };
    let org_spec: OrgSpec = serde_json::from_value(org_row.spec).map_err(|_| ())?;
    if let Err(prob) = validate_command_grants(&spec.grants, &org_spec) {
        return Ok(Some(PreLaunchAbort::Policy(prob.detail.unwrap_or_else(
            || "command grants denied by current org policy".to_owned(),
        ))));
    }

    // Re-run Cedar authorization (`SandboxCreate` + `AgentInvoke`) at launch
    // time so policy changes between admission and launch block pod start (§8.6, R2 §2.4).
    let caller_principal =
        match reconstruct_command_principal(org, principal_sub, &spec.principal_groups) {
            Ok(p) => p,
            Err(why) => return Ok(Some(PreLaunchAbort::Policy(why))),
        };
    let caller = admission::caller_context(&mut conn, &caller_principal).await;
    let class_decision = admission::authorize_resource(
        deps,
        &caller_principal,
        Action::SandboxCreate,
        Resource::SandboxClass {
            org: org.clone(),
            class: spec.class.clone(),
        },
        &caller,
        None,
    )
    .await
    .map_err(|_| ())?;
    if !class_decision.allowed {
        return Ok(Some(PreLaunchAbort::Policy(format!(
            "principal is no longer permitted to run command tasks on sandbox class {}",
            spec.class
        ))));
    }
    let reserved_agent = AgentName::new(COMMAND_RUNNER_AGENT).expect("valid reserved agent");
    let reserved_operation =
        OperationName::new(COMMAND_RUNNER_OPERATION).expect("valid reserved operation");
    let proj_decision = admission::authorize_resource(
        deps,
        &caller_principal,
        Action::AgentInvoke,
        Resource::Operation {
            org: org.clone(),
            project: project.clone(),
            agent: reserved_agent,
            operation: reserved_operation,
        },
        &caller,
        None,
    )
    .await
    .map_err(|_| ())?;
    if !proj_decision.allowed {
        return Ok(Some(PreLaunchAbort::Policy(format!(
            "principal is no longer permitted to launch command tasks in project {project}"
        ))));
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
async fn handle_pre_launch_abort(
    deps: &Arc<EngineDeps>,
    heart: &Heart,
    task: &TaskId,
    org: &OrgName,
    project: &ProjectName,
    principal_sub: &str,
    spec: &CommandTaskSpec,
    minted_set_id: Option<&str>,
    events: &TaskEvents,
) -> Option<SuperviseOutcome> {
    let abort = match pre_launch_abort_check(deps, task, org, project, principal_sub, spec).await {
        Ok(Some(a)) => a,
        Ok(None) => return None,
        Err(()) => return Some(SuperviseOutcome::LostLease),
    };
    if let Some(set_id) = minted_set_id
        && let Ok(mut conn) = deps.store.engine_conn().await
    {
        let _ = deps
            .broker
            .revoke_set(&mut conn, &Workload::Task(task.clone()), set_id)
            .await;
    }
    if matches!(abort, PreLaunchAbort::Canceled | PreLaunchAbort::Revoked) {
        record_fence(deps, heart, task, None).await;
    }
    match abort {
        PreLaunchAbort::Canceled => {
            let saved = finish_cancel_from(
                deps,
                heart,
                task,
                TaskState::Starting,
                false,
                "command task canceled before launch",
                events,
            )
            .await;
            Some(ended(saved, TaskState::Canceled))
        }
        PreLaunchAbort::Revoked => {
            let saved = finish_terminal(
                deps,
                heart,
                task,
                TaskState::Starting,
                TaskInput::AgentFailed,
                tasks::TaskPatch {
                    failure_message: Some("command task grants were revoked before launch".into()),
                    ended: true,
                    ..Default::default()
                },
                events,
            )
            .await;
            Some(ended(saved, TaskState::Failed))
        }
        PreLaunchAbort::Policy(reason) => {
            let saved = finish_terminal(
                deps,
                heart,
                task,
                TaskState::Starting,
                TaskInput::AgentFailed,
                tasks::TaskPatch {
                    failure_message: Some(format!(
                        "command task launch policy recheck failed: {reason}"
                    )),
                    ended: true,
                    ..Default::default()
                },
                events,
            )
            .await;
            Some(ended(saved, TaskState::Failed))
        }
    }
}

async fn transition_task(
    deps: &Arc<EngineDeps>,
    heart: &Heart,
    from: TaskState,
    input: TaskInput,
    patch: tasks::TaskPatch,
    events: &TaskEvents,
    message: Option<&str>,
) -> bool {
    let task = events.task();
    let Ok((to, mut reason)) = next_state(from, input) else {
        return false;
    };
    if patch.failure_reason == Some(daimyo_types::task::FailureReason::AvailabilityHold) {
        reason = Some(daimyo_types::task::FailureReason::AvailabilityHold);
    }
    let mut event = events.state(to, reason);
    if let Some(msg) = message {
        event.data["message"] = json!(msg);
    }
    let Ok(mut tx) = deps.store.engine_tx().await else {
        return false;
    };
    let res = tasks::transition(
        &mut tx,
        task,
        from,
        to,
        reason,
        patch,
        event,
        &events.state_subject(),
    )
    .await;
    match res {
        // The update locked the row, so this is the claim it was written under.
        Ok(moved) if moved.task.lease_owner.as_deref() != Some(heart.owner()) => {
            warn!(%task, "the lease is another claim's; its command task is left alone");
            tx.rollback().await.ok();
            false
        }
        Ok(_) => {
            if to.is_terminal()
                && let Err(err) = tasks::release_lease(&mut tx, task, heart.owner()).await
            {
                warn!(%task, error = %err, "command task transition failed");
                return false;
            }
            tx.commit().await.is_ok()
        }
        Err(err) => {
            warn!(%task, error = %err, "command task transition failed");
            false
        }
    }
}

async fn finish_cancel_or_timeout(
    deps: &Arc<EngineDeps>,
    heart: &Heart,
    task: &TaskId,
    deadline: bool,
    message: &str,
    events: &TaskEvents,
) -> bool {
    finish_cancel_from(
        deps,
        heart,
        task,
        TaskState::Running,
        deadline,
        message,
        events,
    )
    .await
}

/// Ends the task `canceled` or `timed_out`; `false` when that was not saved.
async fn finish_cancel_from(
    deps: &Arc<EngineDeps>,
    heart: &Heart,
    task: &TaskId,
    from: TaskState,
    deadline: bool,
    message: &str,
    events: &TaskEvents,
) -> bool {
    let _ = transition_task(
        deps,
        heart,
        from,
        TaskInput::Cancel { deadline },
        tasks::TaskPatch::default(),
        events,
        Some(message),
    )
    .await;
    finish_terminal(
        deps,
        heart,
        task,
        TaskState::Canceling,
        TaskInput::CancelDone { deadline },
        tasks::TaskPatch {
            failure_message: Some(message.to_owned()),
            ended: true,
            ..Default::default()
        },
        events,
    )
    .await
}

/// The outcome of a supervision that ended its task in `state`, if that was
/// `saved`. If not, the task is still open and the next claim ends it.
fn ended(saved: bool, state: TaskState) -> SuperviseOutcome {
    if saved {
        SuperviseOutcome::Terminal(state)
    } else {
        SuperviseOutcome::LostLease
    }
}

/// Records what became of the pod of a task whose grants are withdrawn: the
/// grants are drained, or the `unfenced` pod still holds them and its handle
/// lets the background reconciler go on fencing it.
///
/// Only the claim that owned the pod may write either: the reconciler stops at
/// a drained task, and a newer claim's pod may be running. Without the claim,
/// or without an answer from the store, the task keeps what it says.
async fn record_fence(deps: &EngineDeps, heart: &Heart, task: &TaskId, unfenced: Option<&Handle>) {
    let saved = async {
        let mut tx = deps.store.engine_tx().await?;
        if !tasks::hold_claim(&mut tx, task, heart.owner()).await? {
            return Ok(false);
        }
        match unfenced {
            Some(handle) => tasks::set_backend_handle(&mut tx, task, &handle.0).await?,
            None => {
                daimyo_store::grant_state::mark_task_drained(&mut tx, task).await?;
            }
        }
        tx.commit().await?;
        Ok::<_, daimyo_store::StoreError>(true)
    };
    match saved.await {
        Ok(true) => {}
        Ok(false) => {
            warn!(%task, "the lease is another claim's; its grants are left alone");
        }
        Err(err) => warn!(%task, error = %err, "the command pod's fence could not be recorded"),
    }
}

async fn abort_started_command(
    deps: &Arc<EngineDeps>,
    heart: &Heart,
    started_handle: &Handle,
    cmd_workload: &Workload,
    minted_id: &str,
    canceled: bool,
    events: &TaskEvents,
) -> SuperviseOutcome {
    let task = events.task();
    if !heart.confirmed(deps).await {
        return SuperviseOutcome::LostLease;
    }
    let empty = daimyo_types::grants::GrantsFile::revoked(cmd_workload.clone());
    let replace_res = deps.backend.replace_grants(started_handle, &empty).await;
    let finish_res = deps.backend.finish(started_handle).await;
    let fence_confirmed = matches!(
        replace_res,
        Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
    ) || matches!(
        finish_res,
        Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
    );
    if let Ok(mut conn) = deps.store.engine_conn().await {
        let _ = deps
            .broker
            .revoke_set(&mut conn, cmd_workload, minted_id)
            .await;
    }
    let unfenced = (!fence_confirmed).then_some(started_handle);
    record_fence(deps, heart, task, unfenced).await;
    if canceled {
        let saved = finish_cancel_from(
            deps,
            heart,
            task,
            TaskState::Starting,
            false,
            "command task canceled during startup",
            events,
        )
        .await;
        return ended(saved, TaskState::Canceled);
    }
    let saved = finish_terminal(
        deps,
        heart,
        task,
        TaskState::Starting,
        TaskInput::AgentFailed,
        tasks::TaskPatch {
            failure_message: Some("command task grants were revoked during startup".into()),
            ended: true,
            ..Default::default()
        },
        events,
    )
    .await;
    ended(saved, TaskState::Failed)
}

async fn finish_terminal(
    deps: &Arc<EngineDeps>,
    heart: &Heart,
    task: &TaskId,
    from: TaskState,
    input: TaskInput,
    patch: tasks::TaskPatch,
    events: &TaskEvents,
) -> bool {
    let msg = patch.failure_message.clone();
    let persisted = transition_task(deps, heart, from, input, patch, events, msg.as_deref()).await;
    if persisted {
        crate::completion::settle_terminal(deps, task).await;
    }
    persisted
}

fn invalid(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
}
