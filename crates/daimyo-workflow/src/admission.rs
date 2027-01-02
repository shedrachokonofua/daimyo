//! Starting, reading and cancelling workflow runs (§11, §14.1).
//!
//! [`WorkflowAdmission::start`] authorizes `workflow::start`, validates the
//! input against the workflow's schema, pins the mirrored generation and
//! inserts the run flagged for advance. A repeated idempotency key returns
//! the existing run.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use daimyo_authz::{Action, Authorizer, AuthzContext, AuthzRequest, ListDecision, Resource};
use daimyo_store::idempotency;
use daimyo_store::lease_groups::{self, Ranked};
use daimyo_store::sessions;
use daimyo_store::workflow_runs::{self, NewWorkflowRun, WorkflowRunFilter, WorkflowRunRow};
use daimyo_store::workflow_steps;
use daimyo_store::workflow_trigger_keys::{self, TriggerKeyAcquire};
use daimyo_store::workflows;
use daimyo_types::crd::WorkflowSpec;
use daimyo_types::ids::{OrgName, ProjectName, is_dns_label};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::workload::Workload;
use sqlx::PgConnection;

use crate::engine::{self, WorkflowDeps};
use crate::error::{conflict, denied, into_problem, invalid_input, not_found};
use crate::events::emit_run;
use crate::view::{Page, StartWorkflow, StepOutputView, WorkflowRunQuery, WorkflowRunView};

/// Scope of the idempotency keys workflow admission records.
const IDEMPOTENCY_SCOPE: &str = "workflow_runs";

/// Where admission reads an org's Cedar policies from.
#[async_trait]
pub trait AuthzSource: Send + Sync {
    /// The authorizer for `org`, built from its policies plus the baseline.
    async fn authorizer(&self, org: &OrgName) -> Result<Arc<Authorizer>, Problem>;
}

/// Starts, reads and cancels workflow runs.
pub struct WorkflowAdmission {
    deps: Arc<WorkflowDeps>,
    authz: Arc<dyn AuthzSource>,
}

/// A request to run an ad-hoc script (§11.5).
pub struct RunScript {
    /// Organization the script belongs to.
    pub org: daimyo_types::ids::OrgName,
    /// Project the script belongs to.
    pub project: daimyo_types::ids::ProjectName,
    /// Workflow name; generated when absent.
    pub name: Option<String>,
    /// The script source.
    pub source: String,
    /// The language; absent means TypeScript.
    pub language: Option<daimyo_types::crd::ScriptLanguage>,
    /// The workflow input.
    pub input: serde_json::Value,
    /// Caller-supplied key making the start at-most-once.
    pub idempotency_key: Option<String>,
    /// How the run was started.
    pub trigger: daimyo_types::task::TriggerInfo,
}

/// Per-key trigger lock and cooldown settings applied atomically when starting
/// a triggered workflow run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TriggerKeyPolicy {
    /// Signal to append before considering start cooldown.
    pub signal_name: Option<String>,
    /// Evaluated non-empty trigger key.
    pub key: String,
    /// Minimum duration after start before another run for the same key may start.
    pub cooldown: Option<daimyo_types::crd::Duration>,
}

/// Outcome of starting a workflow run under an optional [`TriggerKeyPolicy`].
#[derive(Clone, Debug, PartialEq)]
pub enum StartTriggeredOutcome {
    /// A new run was created (or an existing run matched `idempotency_key`).
    Started(Box<WorkflowRunView>),
    /// The key is currently inside its cooldown window; no run was started.
    InCooldown {
        /// Earliest time another run for this key may start.
        cooldown_until: DateTime<Utc>,
    },
    /// Another non-terminal run holds this key; no run was started.
    ActiveOverlap {
        /// Run id currently holding the key.
        active_run_id: String,
    },
}

/// Outcome of starting a workflow run under an optional [`TriggerKeyPolicy`],
/// carrying commit-scoped admission evidence for internal trigger logging
/// without changing the public [`StartTriggeredOutcome`] contract.
pub(crate) enum StartAdmissionOutcome {
    Started {
        view: Box<WorkflowRunView>,
        admission: Option<AdmissionEvidence>,
    },
    InCooldown {
        cooldown_until: DateTime<Utc>,
    },
    ActiveOverlap {
        active_run_id: String,
    },
}

/// Admission timestamps for a newly inserted workflow run.
///
/// `admitted_at` is the microsecond-truncated clock used to compute `deadline`,
/// and `deadline` is read back from the inserted `workflow_runs` row inside the
/// same transaction. Neither value is derived from the other for telemetry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AdmissionEvidence {
    pub(crate) admitted_at: DateTime<Utc>,
    pub(crate) deadline: Option<DateTime<Utc>>,
}

struct LoadedRun {
    view: WorkflowRunView,
    deadline: Option<DateTime<Utc>>,
}

/// A script stored as a workflow, before it is started.
struct NewScript {
    org: daimyo_types::ids::OrgName,
    project: daimyo_types::ids::ProjectName,
    name: String,
    source: String,
    language: Option<daimyo_types::crd::ScriptLanguage>,
}

impl WorkflowAdmission {
    /// Admission over `deps`, authorizing through `authz`.
    /// The engine dependencies, shared with the script runtime (§11.5).
    pub fn deps(&self) -> &Arc<WorkflowDeps> {
        &self.deps
    }

    /// An admission service over `deps` authorizing through `authz`.
    pub fn new(deps: Arc<WorkflowDeps>, authz: Arc<dyn AuthzSource>) -> Self {
        Self { deps, authz }
    }

    /// Starts a workflow run, or returns the run `idempotency_key` already created.
    pub async fn start(
        &self,
        principal: &Principal,
        req: StartWorkflow,
    ) -> Result<WorkflowRunView, Problem> {
        match self.start_with_trigger_key(principal, req, None).await? {
            StartTriggeredOutcome::Started(view) => Ok(*view),
            StartTriggeredOutcome::InCooldown { .. }
            | StartTriggeredOutcome::ActiveOverlap { .. } => {
                unreachable!("unkeyed start cannot be blocked by a trigger key")
            }
        }
    }

    /// Starts a workflow run while atomically enforcing an optional per-key
    /// trigger lock and cooldown in the same database transaction.
    ///
    /// A repeated `idempotency_key` is resolved before checking the trigger key,
    /// so redelivering an event whose run already started returns that run.
    pub async fn start_with_trigger_key(
        &self,
        principal: &Principal,
        req: StartWorkflow,
        trigger_key: Option<TriggerKeyPolicy>,
    ) -> Result<StartTriggeredOutcome, Problem> {
        match self
            .start_with_trigger_key_detailed(principal, req, trigger_key)
            .await?
        {
            StartAdmissionOutcome::Started { view, .. } => Ok(StartTriggeredOutcome::Started(view)),
            StartAdmissionOutcome::InCooldown { cooldown_until } => {
                Ok(StartTriggeredOutcome::InCooldown { cooldown_until })
            }
            StartAdmissionOutcome::ActiveOverlap { active_run_id } => {
                Ok(StartTriggeredOutcome::ActiveOverlap { active_run_id })
            }
        }
    }

    /// Starts a workflow run under an optional trigger key and commits before
    /// returning internal admission evidence for a newly inserted run.
    pub(crate) async fn start_with_trigger_key_detailed(
        &self,
        principal: &Principal,
        req: StartWorkflow,
        trigger_key: Option<TriggerKeyPolicy>,
    ) -> Result<StartAdmissionOutcome, Problem> {
        self.authorize_start(principal, &req.org, &req.project, &req.workflow)
            .await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let outcome = self.start_in(&mut tx, principal, req, trigger_key).await?;
        if matches!(outcome, StartAdmissionOutcome::Started { .. }) {
            tx.commit().await.map_err(into_problem)?;
        }
        Ok(outcome)
    }

    /// Authorizes `principal` to start `workflow`.
    pub(crate) async fn authorize_start(
        &self,
        principal: &Principal,
        org: &OrgName,
        project: &daimyo_types::ids::ProjectName,
        workflow: &str,
    ) -> Result<(), Problem> {
        self.authorize(
            principal,
            Action::WorkflowStart,
            Resource::Workflow {
                org: org.clone(),
                project: project.clone(),
                workflow: workflow.to_owned(),
            },
        )
        .await
    }

    /// Starts an authorized run in the caller's transaction, which the caller
    /// commits. Only `Started` writes anything.
    pub(crate) async fn start_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        req: StartWorkflow,
        trigger_key: Option<TriggerKeyPolicy>,
    ) -> Result<StartAdmissionOutcome, Problem> {
        if let Some(key) = &req.idempotency_key
            && let Some(existing) = idempotency::get(tx, req.org.as_str(), IDEMPOTENCY_SCOPE, key)
                .await
                .map_err(into_problem)?
        {
            return load_view(tx, &existing)
                .await
                .map(|view| StartAdmissionOutcome::Started {
                    view: Box::new(view),
                    admission: None,
                });
        }
        let (row, spec_hash) = workflows::get_with_spec_hash(tx, req.org.as_str(), &req.workflow)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("workflow", &req.workflow))?;
        if row.project != req.project.as_str() {
            return Err(not_found("workflow", &req.workflow));
        }
        if let Some(reason) = &row.not_ready_reason {
            return Err(conflict(format!(
                "workflow {} is not ready: {reason}",
                req.workflow
            )));
        }
        let spec: WorkflowSpec = serde_json::from_value(row.spec)
            .map_err(|err| conflict(format!("workflow {} is not ready: {err}", req.workflow)))?;
        spec.validate().map_err(|reason| {
            conflict(format!("workflow {} is not ready: {reason}", req.workflow))
        })?;

        let id = ulid::Ulid::generate().to_string();
        let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
            .expect("current time fits in microsecond timestamp");
        if let Some(policy) = trigger_key {
            if let Some(name) = &policy.signal_name {
                sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))")
                    .bind(&*daimyo_store::jsonb::text(&format!(
                        "{}/{}/{}",
                        req.org, req.workflow, policy.key
                    )))
                    .execute(&mut *tx)
                    .await
                    .map_err(into_problem)?;
                if let Some(key) = &req.idempotency_key
                    && let Some(existing) =
                        idempotency::get(tx, req.org.as_str(), IDEMPOTENCY_SCOPE, key)
                            .await
                            .map_err(into_problem)?
                {
                    return Ok(StartAdmissionOutcome::Started {
                        view: Box::new(load_view(tx, &existing).await?),
                        admission: None,
                    });
                }
                if let Some(active)=sqlx::query_scalar::<_,String>("SELECT active_run_id FROM workflow_trigger_keys WHERE org=$1 AND workflow=$2 AND trigger_key=$3 AND active_run_id IS NOT NULL FOR UPDATE").bind(req.org.as_str()).bind(&req.workflow).bind(&*daimyo_store::jsonb::text(&policy.key)).fetch_optional(&mut *tx).await.map_err(into_problem)?{
 crate::signals::deliver(tx,&active,&principal.sub(),req.idempotency_key.as_deref(),name,&req.input,true).await?;
 if let Some(key)=&req.idempotency_key{idempotency::insert(tx,req.org.as_str(),IDEMPOTENCY_SCOPE,key,&active).await.map_err(into_problem)?;}
 let view=load_view(tx,&active).await?;
 return Ok(StartAdmissionOutcome::Started{view:Box::new(view),admission:None});
 }
            }
            let cooldown_until = policy
                .cooldown
                .map(|cooldown| now + cooldown.to_time_delta());
            match workflow_trigger_keys::acquire_trigger_key(
                tx,
                req.org.as_str(),
                &req.workflow,
                &policy.key,
                &id,
                now,
                cooldown_until,
            )
            .await
            .map_err(into_problem)?
            {
                TriggerKeyAcquire::Acquired => {}
                TriggerKeyAcquire::InCooldown { cooldown_until } => {
                    return Ok(StartAdmissionOutcome::InCooldown { cooldown_until });
                }
                TriggerKeyAcquire::ActiveOverlap { active_run_id } => {
                    return Ok(StartAdmissionOutcome::ActiveOverlap { active_run_id });
                }
            }
        }
        validate_input(&spec, &req.input)?;
        let deadline = spec
            .timeout
            .map(|timeout| now + timeout.to_time_delta())
            .or_else(|| Some(now + chrono::Duration::hours(24)));
        let trigger = serde_json::to_value(&req.trigger).map_err(into_problem)?;
        workflow_runs::insert(
            tx,
            &NewWorkflowRun {
                id: id.clone(),
                org: req.org.as_str().to_owned(),
                project: req.project.as_str().to_owned(),
                workflow: req.workflow.clone(),
                generation: row.generation,
                input: req.input,
                deadline,
                trigger,
                principal: principal.sub(),
                act: None,
            },
        )
        .await
        .map_err(into_problem)?;
        // An agent's run has the rank of the turn that starts it.
        let turn = match principal.workload() {
            Some(Workload::Task(task)) => Some(task.to_string()),
            Some(Workload::Session(session)) => sessions::running_turn(tx, session)
                .await
                .map_err(into_problem)?
                .map(|turn| turn.id),
            None => None,
        };
        if let Some(turn) = turn {
            lease_groups::inherit_run_rank(tx, Ranked::Task(&turn), &id)
                .await
                .map_err(into_problem)?;
        }
        if let Some(hash) = spec_hash.as_deref() {
            workflow_runs::set_spec_hash(tx, &id, hash)
                .await
                .map_err(into_problem)?;
        }
        if let Some(key) = &req.idempotency_key {
            idempotency::insert(tx, req.org.as_str(), IDEMPOTENCY_SCOPE, key, &id)
                .await
                .map_err(into_problem)?;
        }
        emit_run(
            tx,
            &req.org,
            &req.project,
            &req.workflow,
            &id,
            "pending",
            None,
        )
        .await?;
        let run = load_run(tx, &id).await?;
        Ok(StartAdmissionOutcome::Started {
            view: Box::new(run.view),
            admission: Some(AdmissionEvidence {
                admitted_at: now,
                deadline: run.deadline,
            }),
        })
    }

    /// Runs an ad-hoc script (§11.5).
    ///
    /// Stores the script as a `Workflow` named `name` (a generated
    /// `script-<ulid>` when absent) and starts it. `name` must be a DNS label
    /// and must not already exist: script admission never replaces a workflow.
    /// Both authorize `workflow::start`.
    pub async fn run_script(
        &self,
        principal: &Principal,
        req: RunScript,
    ) -> Result<WorkflowRunView, Problem> {
        let name = match req.name {
            Some(name) => name,
            None => format!(
                "script-{}",
                ulid::Ulid::generate().to_string().to_ascii_lowercase()
            ),
        };
        check_workflow_name(&name)?;
        self.authorize(
            principal,
            Action::WorkflowStart,
            Resource::Workflow {
                org: req.org.clone(),
                project: req.project.clone(),
                workflow: name.clone(),
            },
        )
        .await?;
        // A retry of a start that already ran returns that run (§11.5). The
        // script is not stored again, so a name the first attempt took is not
        // a conflict on the retry.
        if let Some(key) = &req.idempotency_key {
            let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
            if let Some(existing) =
                idempotency::get(&mut tx, req.org.as_str(), IDEMPOTENCY_SCOPE, key)
                    .await
                    .map_err(into_problem)?
            {
                return load_view(&mut tx, &existing).await;
            }
        }
        self.store_script(&NewScript {
            org: req.org.clone(),
            project: req.project.clone(),
            name: name.clone(),
            source: req.source.clone(),
            language: req.language,
        })
        .await?;
        self.start(
            principal,
            StartWorkflow {
                org: req.org,
                project: req.project,
                workflow: name,
                input: req.input,
                idempotency_key: req.idempotency_key,
                trigger: req.trigger,
            },
        )
        .await
    }

    /// Stores the script of workflow run `run_id` as the named workflow in
    /// `org`/`project` (§11.5).
    ///
    /// `name` must be a DNS label and must not already exist: `:save` never
    /// replaces a workflow, so a name in use is `conflict`. Authorizes
    /// `workflow::start` on the target `org`/`project`, and refuses a run that
    /// belongs to another project as `invalid-input`.
    pub async fn save_script(
        &self,
        principal: &Principal,
        org: &OrgName,
        project: &ProjectName,
        run_id: &str,
        name: &str,
    ) -> Result<WorkflowRunView, Problem> {
        check_workflow_name(name)?;
        self.authorize(
            principal,
            Action::WorkflowStart,
            Resource::Workflow {
                org: org.clone(),
                project: project.clone(),
                workflow: name.to_owned(),
            },
        )
        .await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let view = load_view(&mut tx, run_id).await?;
        if view.org != *org || view.project != *project {
            return Err(invalid_input(
                "the workflow run belongs to another project",
                vec![run_id.to_owned()],
            ));
        }
        let run = workflow_runs::get(&mut tx, run_id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("workflow run", run_id))?;
        let spec = crate::engine::load_spec(&mut tx, &run).await?;
        if spec.script.is_none() {
            return Err(invalid_input(
                "the workflow run is not a script",
                vec![run.workflow.clone()],
            ));
        }
        insert_workflow(&mut tx, org.as_str(), project.as_str(), name, &spec).await?;
        tx.commit().await.map_err(into_problem)?;
        load_saved(&view, name)
    }

    /// Mirrors `script` as a new script workflow named `name` (§11.5).
    async fn store_script(&self, script: &NewScript) -> Result<(), Problem> {
        let org = &script.org;
        let project = &script.project;
        let name = &script.name;
        let spec = WorkflowSpec {
            signals: Default::default(),
            project: project.clone(),
            input: daimyo_types::crd::WorkflowInput {
                schema: serde_json::json!({"type": "object"}).into(),
            },
            triggers: Vec::new(),
            schedules: Vec::new(),
            timeout: None,
            grants: Vec::new(),
            steps: Vec::new(),
            script: Some(daimyo_types::crd::ScriptWorkflow {
                source: daimyo_types::crd::ScriptSource::Code {
                    code: script.source.to_owned(),
                },
                language: script.language,
                phases: None,
                concurrency: None,
            }),
        };
        spec.validate()
            .map_err(|err| invalid_input("the script is not valid", vec![err]))?;
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        insert_workflow(&mut tx, org.as_str(), project.as_str(), name, &spec).await?;
        tx.commit().await.map_err(into_problem)?;
        Ok(())
    }

    /// Lists workflow runs `principal` may read, newest first.
    pub async fn list(
        &self,
        principal: &Principal,
        query: WorkflowRunQuery,
    ) -> Result<Page<WorkflowRunView>, Problem> {
        let org = query.org.unwrap_or_else(|| principal.org().clone());
        let authorizer = self.authz.authorizer(principal.org()).await?;
        daimyo_authz::admit_list(
            &authorizer,
            &self.deps.store,
            principal,
            Action::WorkflowRead,
            &org,
        )
        .await?;
        let limit = query.limit.clamp(1, 200) as usize;
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let mut items = Vec::with_capacity(limit);
        let mut cursor = query.cursor;
        let mut next_cursor = None;
        let mut withheld = 0usize;
        'pages: loop {
            let filter = WorkflowRunFilter {
                org: Some(org.as_str()),
                project: query.project.as_ref().map(ProjectName::as_str),
                workflow: query.workflow.as_deref(),
                state: query.state,
                cursor: cursor.as_deref(),
                limit: (limit + 1) as i64,
            };
            let rows = workflow_runs::list(&mut tx, &filter)
                .await
                .map_err(into_problem)?;
            let has_more = rows.len() > limit;
            let page_rows = if has_more { &rows[..limit] } else { &rows[..] };
            let mut last_seen_id = None;
            for (idx, row) in page_rows.iter().enumerate() {
                last_seen_id = Some(row.id.clone());
                let project: ProjectName = row.project.parse().map_err(into_problem)?;
                let readable = authorizer
                    .evaluate(&AuthzRequest {
                        principal: principal.clone(),
                        action: Action::WorkflowRead,
                        resource: Resource::WorkflowRun {
                            org: org.clone(),
                            project,
                            workflow: row.workflow.clone(),
                            id: row.id.clone(),
                            owner: row.principal.clone(),
                        },
                        context: AuthzContext::default(),
                    })
                    .allowed;
                if !readable {
                    withheld += 1;
                    continue;
                }
                items.push(load_view_from_row(&mut tx, row).await?);
                if items.len() == limit {
                    if has_more || idx + 1 < page_rows.len() {
                        next_cursor = Some(row.id.clone());
                    }
                    break 'pages;
                }
            }
            if !has_more {
                break;
            }
            cursor = last_seen_id;
            if cursor.is_none() {
                break;
            }
        }
        drop(tx);
        let _ = daimyo_authz::audit_list(
            &self.deps.store,
            principal,
            &ListDecision {
                action: Action::WorkflowRead,
                collection: &format!("orgs/{org}/workflow-runs"),
                shown: items.len(),
                withheld,
            },
            None,
        )
        .await;
        Ok(Page { items, next_cursor })
    }

    /// Reads one workflow run, authorizing `workflow::read` on its org.
    pub async fn get(&self, principal: &Principal, id: &str) -> Result<WorkflowRunView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let view = load_view(&mut tx, id).await?;
        let owner = run_owner(&mut tx, id).await?;
        self.authorize(
            principal,
            Action::WorkflowRead,
            Resource::WorkflowRun {
                org: view.org.clone(),
                project: view.project.clone(),
                workflow: view.workflow.clone(),
                id: view.id.clone(),
                owner,
            },
        )
        .await?;
        Ok(view)
    }

    /// Reads the stored output and error of one exact step attempt,
    /// authorizing `workflow::read` on its run before checking step existence.
    pub async fn step_output(
        &self,
        principal: &Principal,
        id: &str,
        step_path: &str,
        attempt: i32,
    ) -> Result<StepOutputView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let row = workflow_runs::get(&mut tx, id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("workflow run", id))?;
        self.authorize(
            principal,
            Action::WorkflowRead,
            Resource::WorkflowRun {
                org: row.org_id.parse().map_err(into_problem)?,
                project: row.project.parse().map_err(into_problem)?,
                workflow: row.workflow,
                id: id.into(),
                owner: row.principal,
            },
        )
        .await?;
        let step = workflow_steps::get(&mut tx, id, step_path, attempt)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("workflow step attempt", format!("{id}#{attempt}")))?;
        Ok(StepOutputView {
            output: step.output,
            error: step.error,
        })
    }

    /// Explains whether `probe` would wake run `id`'s waits, and why not
    /// (roadmap #10a), authorizing `workflow::read`.
    ///
    /// A dry run: the transaction it evaluates in is always rolled back, so a
    /// probe signal is never delivered and no wait is consumed.
    pub async fn explain(
        &self,
        principal: &Principal,
        id: &str,
        probe: crate::explain::ExplainProbe,
    ) -> Result<crate::explain::ExplainReport, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let row = workflow_runs::get(&mut tx, id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("workflow run", id))?;
        self.authorize(
            principal,
            Action::WorkflowRead,
            Resource::WorkflowRun {
                org: row.org_id.parse().map_err(into_problem)?,
                project: row.project.parse().map_err(into_problem)?,
                workflow: row.workflow,
                id: id.into(),
                owner: row.principal,
            },
        )
        .await?;
        let report = crate::explain::explain(&mut tx, id, probe).await;
        tx.rollback().await.map_err(into_problem)?;
        report
    }

    /// Authorize delivery with `workflow::signal` on the addressed run.
    pub async fn signal(
        &self,
        principal: &Principal,
        id: &str,
        name: &str,
        input: &serde_json::Value,
        key: Option<&str>,
    ) -> Result<serde_json::Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let row = workflow_runs::get(&mut tx, id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("workflow run", id))?;
        self.authorize(
            principal,
            Action::WorkflowSignal,
            Resource::WorkflowRun {
                org: row.org_id.parse().map_err(into_problem)?,
                project: row.project.parse().map_err(into_problem)?,
                workflow: row.workflow,
                id: id.into(),
                owner: row.principal,
            },
        )
        .await?;
        let receipt =
            crate::signals::deliver(&mut tx, id, &principal.sub(), key, name, input, false).await?;
        tx.commit().await.map_err(into_problem)?;
        Ok(receipt)
    }

    /// Resolve a keyed signal in the caller's org.
    pub async fn signal_key(
        &self,
        principal: &Principal,
        workflow: &str,
        address: &str,
        name: &str,
        input: &serde_json::Value,
        key: Option<&str>,
    ) -> Result<serde_json::Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let id = workflow_trigger_keys::get(&mut tx, principal.org().as_str(), workflow, address)
            .await
            .map_err(into_problem)?
            .and_then(|r| r.active_run_id)
            .ok_or_else(|| not_found("workflow key", address))?;
        drop(tx);
        self.signal(principal, &id, name, input, key).await
    }

    /// Cancels a workflow run, authorizing `workflow::cancel`.
    pub async fn cancel(
        &self,
        principal: &Principal,
        id: &str,
    ) -> Result<WorkflowRunView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let view = load_view(&mut tx, id).await?;
        let owner = run_owner(&mut tx, id).await?;
        drop(tx);
        self.authorize(
            principal,
            Action::WorkflowCancel,
            Resource::WorkflowRun {
                org: view.org.clone(),
                project: view.project.clone(),
                workflow: view.workflow.clone(),
                id: view.id.clone(),
                owner,
            },
        )
        .await?;
        if matches!(
            view.state.as_str(),
            "succeeded" | "failed" | "canceled" | "timed_out"
        ) {
            return Err(crate::error::conflict(format!(
                "workflow run {id} is {}, which is terminal",
                view.state
            )));
        }
        let row = engine::cancel_run(&self.deps, id).await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        load_view(&mut tx, &row.id).await
    }

    /// Evaluates and audits one Cedar request; a cross-org request is refused
    /// here too, by the baseline org boundary.
    async fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: Resource,
    ) -> Result<(), Problem> {
        let authorizer = self.authz.authorizer(principal.org()).await?;
        let decision = authorizer
            .authorize(
                &self.deps.store,
                &AuthzRequest {
                    principal: principal.clone(),
                    action,
                    resource,
                    context: daimyo_authz::AuthzContext::default(),
                },
                None,
            )
            .await
            .map_err(into_problem)?;
        if decision.allowed {
            Ok(())
        } else {
            Err(denied(&decision.policy_ids))
        }
    }
}

pub(crate) fn validate_input(
    spec: &WorkflowSpec,
    input: &serde_json::Value,
) -> Result<(), Problem> {
    let validator = jsonschema::validator_for(&spec.input.schema.0).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("workflow input schema failed to compile: {err}"))
    })?;
    let errors: Vec<String> = validator
        .iter_errors(input)
        .map(|err| err.to_string())
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(invalid_input(
            "input does not match the workflow schema",
            errors,
        ))
    }
}

/// The `sub` of the principal that started run `id`. A run's Cedar resource
/// carries it as `owner`, so the starter reads and cancels its own run (§7.4).
async fn run_owner(conn: &mut PgConnection, id: &str) -> Result<String, Problem> {
    workflow_runs::get(conn, id)
        .await
        .map_err(into_problem)?
        .map(|row| row.principal)
        .ok_or_else(|| not_found("workflow run", id))
}

async fn load_view_from_row(
    conn: &mut PgConnection,
    row: &WorkflowRunRow,
) -> Result<WorkflowRunView, Problem> {
    let id = row.id.as_str();
    let step_tasks = workflow_steps::list_tasks_by_run(conn, id)
        .await
        .map_err(into_problem)?;
    let mut view = WorkflowRunView::from_row(row, step_tasks)?;
    view.signals=sqlx::query_scalar("SELECT jsonb_build_object('id',id,'name',name,'sequence',seq,'input',input,'status',status,'detail',detail,'sender',sender) FROM workflow_signals WHERE run_id=$1 ORDER BY seq").bind(id).fetch_all(&mut *conn).await.map_err(into_problem)?;
    view.steps=sqlx::query_scalar("SELECT jsonb_build_object('path',step_path,'attempt',attempt,'state',state,'input',input,'output',output,'error',error) FROM workflow_steps WHERE workflow_run_id=$1 AND step_type IN ('machine','board','await') ORDER BY started_at, step_path, attempt").bind(id).fetch_all(&mut *conn).await.map_err(into_problem)?;
    Ok(view)
}

async fn load_run(conn: &mut PgConnection, id: &str) -> Result<LoadedRun, Problem> {
    let row = workflow_runs::get(conn, id)
        .await
        .map_err(into_problem)?
        .ok_or_else(|| not_found("workflow run", id))?;
    let view = load_view_from_row(conn, &row).await?;
    Ok(LoadedRun {
        view,
        deadline: row.deadline,
    })
}

async fn load_view(conn: &mut PgConnection, id: &str) -> Result<WorkflowRunView, Problem> {
    load_run(conn, id).await.map(|run| run.view)
}

/// Refuses a workflow name that is not a DNS label (§11.5), so the workflow can
/// be named as a resource and started with `workflows start`.
fn check_workflow_name(name: &str) -> Result<(), Problem> {
    if is_dns_label(name) {
        Ok(())
    } else {
        Err(invalid_input(
            format!("workflow name {name:?} is not a DNS label"),
            vec![name.to_owned()],
        ))
    }
}

/// Writes `spec` as the new workflow `name` at generation 1. A name in use is a
/// `conflict`: script admission never replaces a workflow (§11.5).
async fn insert_workflow(
    conn: &mut PgConnection,
    org: &str,
    project: &str,
    name: &str,
    spec: &WorkflowSpec,
) -> Result<(), Problem> {
    let value = serde_json::to_value(spec).map_err(into_problem)?;
    if workflows::insert_new(conn, org, project, name, &value, 1)
        .await
        .map_err(into_problem)?
    {
        Ok(())
    } else {
        Err(conflict(format!("workflow {name} already exists")))
    }
}

/// The view `:save` returns: the source run, renamed to the saved workflow.
fn load_saved(view: &WorkflowRunView, name: &str) -> Result<WorkflowRunView, Problem> {
    let mut saved = view.clone();
    saved.workflow = name.to_owned();
    Ok(saved)
}
