//! Listing and resolving approvals (§11.4), and the tool-call approvals a
//! tool permission policy's `ask` decision parks (§9.4).
//!
//! Resolution requires `approval::resolve`, a decision from the approval's
//! allowed list, and form `values` that validate against the approval's JSON
//! Schema. An approval past `expires_at` becomes `expired` and its step fails
//! unless the workflow handles it.
//!
//! A tool approval shares the table, the listing and the resolution path:
//! the sidecar parks one `tools/call` (or harness built-in call) on it
//! through [`Approvals::park_tool_call`], polls it through
//! [`Approvals::tool_approval`], and a person resolves it `allow_once`,
//! `allow_session` or `deny` (with a note the agent sees) through the same
//! [`Approvals::resolve`] the phone's MCP `approval_resolve` calls. Every
//! rule decision the sidecar makes is audited through
//! [`Approvals::report_tool_call`], and [`Approvals::sweep_tool_approvals`]
//! expires unresolved approvals and cancels the ones whose task ended.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_authz::{Action, Authorizer, AuthzRequest, ListDecision, Resource};
use daimyo_store::approvals::{self, ApprovalKind, ApprovalRow, ApprovalState, NewToolApproval};
use daimyo_store::audit::{self, AuditRecord, Decision as AuditDecision};
use daimyo_store::{machine_approvals, session_jobs, sessions, swarms, tasks, workflow_runs};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, SessionId, TaskId};
use daimyo_types::jobs::JobState;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::tool_policy::{
    DEFAULT_APPROVAL_TIMEOUT_SECS, TOOL_APPROVAL_DECISIONS, ToolDecision, redact_arguments,
};
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use sqlx::PgConnection;

use crate::admission::AuthzSource;
use crate::engine::WorkflowDeps;
use crate::error::{conflict, denied, into_problem, invalid_input, not_found};
use crate::events::{emit_approval, emit_tool_approval};
use crate::view::{
    ApprovalQuery, ApprovalView, MachineHostView, Page, Resolution, ToolApprovalView,
};

/// The audit action of one tool-call decision (§9.4, §15.2).
const TOOL_CALL_ACTION: &str = "tool::call";

/// Maximum number of Unicode characters from a resolution note in audit detail.
const RESOLUTION_AUDIT_NOTE_MAX_CHARS: usize = 256;

/// Lists and resolves approvals, and parks tool calls on them (§9.4, §11.4).
pub struct Approvals {
    deps: Arc<WorkflowDeps>,
    authz: Arc<dyn AuthzSource>,
    /// How long a tool approval stays open before it denies itself (§9.4).
    tool_timeout: Duration,
}

/// One tool call the sidecar asks the API about (§9.4).
#[derive(Clone, Debug, PartialEq)]
pub struct ToolCall {
    /// The mcp grant whose server serves the tool; `None` for a harness
    /// built-in.
    pub server: Option<String>,
    /// The tool name.
    pub tool: String,
    /// The call's arguments, as the sidecar saw them.
    pub args: Value,
    /// The policy entry that decided this call, for the audit record: e.g.
    /// `desktop_*=ask`, `org:*delete*=deny`, or `default` when no entry
    /// matched.
    pub policy: String,
    /// Native child id of the background job that made this call.
    /// `None` for a foreground call. Never a caller-chosen origin task.
    pub background_native_id: Option<String>,
    /// Runtime generation of [`Self::background_native_id`].
    pub background_generation: Option<String>,
}

impl ToolCall {
    /// The tool's identity as audit records and titles name it:
    /// `<server>/<tool>` for an MCP call, the group name for a built-in.
    pub fn identity(&self) -> String {
        match &self.server {
            Some(server) => format!("{server}/{}", self.tool),
            None => self.tool.clone(),
        }
    }
}

/// What parking a tool call produced (§9.4).
#[derive(Clone, Debug, PartialEq)]
pub enum ToolCallOutcome {
    /// The call may proceed: a prior `allow_session` resolution of the same
    /// tool covers it. `approval` names that prior approval.
    Allowed {
        /// The prior approval that allows the call, when one did.
        approval: Option<String>,
    },
    /// The call is parked on this approval until it resolves or expires.
    Parked {
        /// The approval the call waits on.
        approval: String,
        /// When the approval denies itself.
        expires_at: DateTime<Utc>,
    },
}

/// One round of the tool-approval sweep (§9.4).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ToolApprovalSweep {
    /// Approvals that passed their timeout unresolved.
    pub expired: usize,
    /// Approvals whose task ended while they were open.
    pub canceled: usize,
}

impl Approvals {
    /// Approvals over `deps`, authorizing through `authz`, with the default
    /// tool-approval timeout (§9.4).
    pub fn new(deps: Arc<WorkflowDeps>, authz: Arc<dyn AuthzSource>) -> Self {
        Self::with_tool_timeout(
            deps,
            authz,
            Duration::from_secs(u64::from(DEFAULT_APPROVAL_TIMEOUT_SECS)),
        )
    }

    /// [`Self::new`] with the server's configured tool-approval timeout:
    /// `[toolPolicies] approvalTimeoutSecs` (§9.4).
    pub fn with_tool_timeout(
        deps: Arc<WorkflowDeps>,
        authz: Arc<dyn AuthzSource>,
        tool_timeout: Duration,
    ) -> Self {
        Self {
            deps,
            authz,
            tool_timeout,
        }
    }

    /// Lists open approvals `principal` may read.
    ///
    /// The default inbox combines user and group assignments with
    /// unassigned requests on readable swarms. Explicit filters, including
    /// `me`, return assignments only. One cursor and audit cover the page.
    pub async fn list(
        &self,
        principal: &Principal,
        query: ApprovalQuery,
    ) -> Result<Page<ApprovalView>, Problem> {
        let org = query.org.unwrap_or_else(|| principal.org().clone());
        let authorizer = self.authz.authorizer(principal.org()).await?;
        // A principal of another org is refused before any row is read (§7.4 rule 1).
        daimyo_authz::admit_list(
            &authorizer,
            &self.deps.store,
            principal,
            Action::ApprovalRead,
            &org,
        )
        .await?;
        let assignees: Vec<String> = match query.assignee.as_deref() {
            None | Some("me") => {
                let mut all = vec![principal.sub()];
                if let Principal::User { groups, .. } = principal {
                    all.extend(groups.iter().cloned());
                }
                all
            }
            Some(other) => vec![other.to_owned()],
        };
        let limit = i64::from(query.limit.clamp(1, 100));
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let rows = approvals::inbox(
            &mut tx,
            org.as_str(),
            &assignees,
            query.assignee.is_none(),
            query.cursor.as_deref(),
            limit + 1,
        )
        .await
        .map_err(into_problem)?;
        let mut items = Vec::new();
        let mut withheld = 0;
        let mut permissions = std::collections::BTreeMap::new();
        for (row, swarm_id) in rows.iter().take(limit as usize) {
            let readable = if row.assignees.is_empty()
                && let Some(id) = swarm_id
            {
                if let Some(allowed) = permissions.get(id) {
                    *allowed
                } else {
                    let swarm =
                        daimyo_types::ids::SwarmId::new(id.clone()).map_err(into_problem)?;
                    let allowed = match daimyo_store::swarms::get(&mut tx, &swarm)
                        .await
                        .map_err(into_problem)?
                    {
                        Some(host) if host.org_id == row.org_id && host.project == row.project => {
                            authorizer
                                .evaluate(&AuthzRequest {
                                    principal: principal.clone(),
                                    action: Action::SwarmRead,
                                    resource: Resource::Swarm {
                                        org: org.clone(),
                                        project: host.project_name().map_err(into_problem)?,
                                        swarm,
                                        owner: host.owner,
                                        state: host.state.as_str().to_owned(),
                                    },
                                    context: Default::default(),
                                })
                                .allowed
                        }
                        _ => false,
                    };
                    permissions.insert(id.clone(), allowed);
                    allowed
                }
            } else {
                authorizer
                    .evaluate(&AuthzRequest {
                        principal: principal.clone(),
                        action: Action::ApprovalRead,
                        resource: Resource::Approval {
                            org: org.clone(),
                            workflow_run: (!row.workflow_run_id.is_empty())
                                .then(|| row.workflow_run_id.clone()),
                            id: row.id.clone(),
                            assignees: row.assignees.clone(),
                        },
                        context: daimyo_authz::AuthzContext::default(),
                    })
                    .allowed
            };
            if readable {
                let mut view = ApprovalView::from_row(row)?;
                if row.assignees.is_empty() {
                    view.swarm = swarm_id.clone();
                }
                items.push(view);
            } else {
                withheld += 1;
            }
        }
        drop(tx);
        daimyo_authz::audit_list(
            &self.deps.store,
            principal,
            &ListDecision {
                action: Action::ApprovalRead,
                collection: &format!("orgs/{org}/approvals"),
                shown: items.len(),
                withheld,
            },
            None,
        )
        .await
        .map_err(into_problem)?;
        // The cursor names the last row examined, shown or withheld, so a page
        // of withheld rows still leads to the next page.
        let next_cursor = (rows.len() as i64 > limit)
            .then(|| rows.get(limit as usize - 1).map(|(row, _)| row.id.clone()))
            .flatten();
        Ok(Page { items, next_cursor })
    }

    /// Lists open approvals belonging to runtime swarm `swarm` (SPEC-0005 §5.2).
    ///
    /// Permits both the swarm owner (via `swarm::read`) and any assigned human
    /// approver (via `approval::read`). A machine approval also names its
    /// `machine_host` when the caller may read both the swarm and that
    /// machine: `swarm::read` for a swarm host, `session::read` for a session
    /// host.
    pub async fn list_for_swarm(
        &self,
        principal: &Principal,
        swarm: &daimyo_types::ids::SwarmId,
    ) -> Result<Page<ApprovalView>, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let Some(swarm_row) = daimyo_store::swarms::get(&mut tx, swarm)
            .await
            .map_err(into_problem)?
        else {
            return Err(not_found("swarm", swarm.as_str()));
        };
        let org = swarm_row.org().map_err(into_problem)?;
        let project = swarm_row.project_name().map_err(into_problem)?;
        let rows = approvals::list_by_swarm(&mut tx, swarm, Some(ApprovalState::Open))
            .await
            .map_err(into_problem)?;
        drop(tx);

        let authorizer = self.authz.authorizer(principal.org()).await?;
        let can_read_swarm = authorizer
            .evaluate(&AuthzRequest {
                principal: principal.clone(),
                action: Action::SwarmRead,
                resource: Resource::Swarm {
                    org: org.clone(),
                    project,
                    swarm: swarm.clone(),
                    owner: swarm_row.owner.clone(),
                    state: swarm_row.state.as_str().to_owned(),
                },
                context: daimyo_authz::AuthzContext::default(),
            })
            .allowed;

        let mut items = Vec::new();
        for row in &rows {
            let readable = can_read_swarm
                || authorizer
                    .evaluate(&AuthzRequest {
                        principal: principal.clone(),
                        action: Action::ApprovalRead,
                        resource: Resource::Approval {
                            org: org.clone(),
                            workflow_run: None,
                            id: row.id.clone(),
                            assignees: row.assignees.clone(),
                        },
                        context: daimyo_authz::AuthzContext::default(),
                    })
                    .allowed;
            if readable {
                let mut view = ApprovalView::from_row(row)?;
                if can_read_swarm {
                    view.swarm = Some(swarm.to_string());
                }
                items.push(view);
            }
        }
        if can_read_swarm {
            self.attach_machine_hosts(principal, &authorizer, &swarm_row, &mut items)
                .await?;
        }
        Ok(Page {
            items,
            next_cursor: None,
        })
    }

    /// Sets `machine_host` on the machine approvals in `items`, for a caller
    /// who already may read the swarm. A link that does not hold stays unset.
    /// One query covers the whole page, and its failure fails the listing.
    async fn attach_machine_hosts(
        &self,
        principal: &Principal,
        authorizer: &Authorizer,
        swarm_row: &swarms::SwarmRow,
        items: &mut [ApprovalView],
    ) -> Result<(), Problem> {
        let ids: Vec<String> = items
            .iter()
            .filter(|view| view.kind == ApprovalKind::Machine.as_str())
            .map(|view| view.id.clone())
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        let org = swarm_row.org().map_err(into_problem)?;
        let project = swarm_row.project_name().map_err(into_problem)?;
        let swarm = swarm_row.swarm_id().map_err(into_problem)?;
        let mut conn = self.deps.store.engine_conn().await.map_err(into_problem)?;
        let links = machine_approvals::host_links(&mut conn, &org, &project, &swarm, &ids)
            .await
            .map_err(into_problem)?;
        drop(conn);

        let mut hosts = HashMap::new();
        for link in links {
            // The query admits a swarm host only for this swarm, which the
            // caller reads. A session host has its own read policy.
            let readable = match (&link.agent, &link.turn_operation, &link.owner) {
                (Some(agent), Some(operation), Some(owner)) => {
                    authorizer
                        .evaluate(&AuthzRequest {
                            principal: principal.clone(),
                            action: Action::SessionRead,
                            resource: Resource::Session {
                                org: org.clone(),
                                project: project.clone(),
                                agent: AgentName::new(agent).map_err(into_problem)?,
                                session: SessionId::new(&link.host_id).map_err(into_problem)?,
                                owner: owner.clone(),
                                call: format!("{agent}.{operation}"),
                            },
                            context: daimyo_authz::AuthzContext::default(),
                        })
                        .allowed
                }
                _ => link.host_kind == "swarm",
            };
            if readable {
                hosts.insert(
                    link.approval_id,
                    MachineHostView {
                        kind: link.host_kind,
                        id: link.host_id,
                        instance_id: link.instance_id,
                        key: link.key,
                    },
                );
            }
        }
        for view in items {
            view.machine_host = hosts.remove(&view.id);
        }
        Ok(())
    }

    /// Resolves an open approval with `resolution`.
    ///
    /// The approval must still be open, the decision must be allowed, `values`
    /// must match the form schema, and Cedar must permit `approval::resolve`
    /// for this principal against the approval's assignees. A workflow
    /// approval flags its run for advance in the same transaction; a tool
    /// approval records its decision (and, for `allow_session`, the scope
    /// later calls of the same tool match) and the parked sidecar's next poll
    /// sees it (§9.4).
    pub async fn resolve(
        &self,
        principal: &Principal,
        id: &str,
        resolution: Resolution,
    ) -> Result<ApprovalView, Problem> {
        self.resolve_with_note(principal, id, resolution, None)
            .await
    }

    /// [`Self::resolve`] with the note a tool approval's `deny` returns to
    /// the agent (§9.4). Workflow approvals ignore it.
    pub async fn resolve_with_note(
        &self,
        principal: &Principal,
        id: &str,
        resolution: Resolution,
        note: Option<String>,
    ) -> Result<ApprovalView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let Some(approval) = approvals::claim_open(&mut tx, id)
            .await
            .map_err(into_problem)?
        else {
            let existing = approvals::get(&mut tx, id)
                .await
                .map_err(into_problem)?
                .ok_or_else(|| not_found("approval", id))?;
            if existing.state != ApprovalState::Open {
                return Err(conflict(format!(
                    "approval {id} is {}, which is terminal",
                    existing.state
                )));
            }
            return Err(conflict(format!("approval {id} is being resolved")));
        };
        let org = approval.org_id.parse().map_err(into_problem)?;
        let project = approval.project.parse().map_err(into_problem)?;
        if let Err(refusal) = self
            .may_resolve(principal, org, &approval, &resolution, note.as_deref())
            .await
        {
            // Before the answer is out: a transaction that is only dropped
            // rolls back later, and whoever corrects the request at once would
            // meet its lock. A failed rollback closes the connection.
            tx.rollback().await.ok();
            return Err(refusal);
        }
        let resolved = match approval.kind {
            ApprovalKind::Tool => {
                self.resolve_tool(&mut tx, &approval, principal, resolution, note.as_deref())
                    .await
            }
            ApprovalKind::Workflow => {
                self.resolve_workflow(&mut tx, &approval, &project, principal, resolution)
                    .await
            }
            ApprovalKind::Machine => {
                self.resolve_machine(&mut tx, &approval, principal, resolution)
                    .await
            }
        };
        // The expiry path writes the row and then reports a conflict; both
        // need the transaction committed, so this caller owns the commit.
        tx.commit().await.map_err(into_problem)?;
        resolved
    }

    /// Whether `principal` may resolve `approval`, and with this decision.
    async fn may_resolve(
        &self,
        principal: &Principal,
        org: OrgName,
        approval: &ApprovalRow,
        resolution: &Resolution,
        note: Option<&str>,
    ) -> Result<(), Problem> {
        self.authorize(
            principal,
            Action::ApprovalResolve,
            Resource::Approval {
                org,
                // A tool approval has no workflow run: its Cedar parent is
                // the org alone.
                workflow_run: (!approval.workflow_run_id.is_empty())
                    .then(|| approval.workflow_run_id.clone()),
                id: approval.id.clone(),
                assignees: approval.assignees.clone(),
            },
            json!({
                "decision": resolution.decision,
                "note": note.map(|note| note.chars().take(RESOLUTION_AUDIT_NOTE_MAX_CHARS).collect::<String>()),
                "resolver": principal.sub(),
            }),
        )
        .await?;
        if !approval
            .decisions
            .iter()
            .any(|allowed| allowed == &resolution.decision)
        {
            return Err(invalid_input(
                format!("decision {:?} is not allowed", resolution.decision),
                vec![format!("allowed: {}", approval.decisions.join(", "))],
            ));
        }
        Ok(())
    }

    /// Resolves a workflow approval: the expiry check, the form validation,
    /// the resolution, its event and the run's advance flag (§11.4).
    async fn resolve_workflow(
        &self,
        tx: &mut PgConnection,
        approval: &ApprovalRow,
        project: &ProjectName,
        principal: &Principal,
        resolution: Resolution,
    ) -> Result<ApprovalView, Problem> {
        let id = &approval.id;
        validate_values(&approval.form, &resolution.values)?;
        let org = approval.org_id.parse().map_err(into_problem)?;
        if approval
            .expires_at
            .is_some_and(|at| chrono::Utc::now() >= at)
        {
            approvals::expire(tx, id).await.map_err(into_problem)?;
            emit_approval(
                tx,
                &org,
                project,
                id,
                &approval.workflow_run_id,
                &approval.step_path,
                "expired",
                None,
            )
            .await?;
            workflow_runs::flag_for_advance(tx, &approval.workflow_run_id)
                .await
                .map_err(into_problem)?;
            return Err(conflict(format!("approval {id} has expired")));
        }
        if !approvals::resolve(
            tx,
            id,
            &resolution.decision,
            &resolution.values,
            &principal.sub(),
        )
        .await
        .map_err(into_problem)?
        {
            return Err(conflict(format!("approval {id} is no longer open")));
        }
        emit_approval(
            tx,
            &org,
            project,
            id,
            &approval.workflow_run_id,
            &approval.step_path,
            "resolved",
            Some(&resolution.decision),
        )
        .await?;
        workflow_runs::flag_for_advance(tx, &approval.workflow_run_id)
            .await
            .map_err(into_problem)?;
        let updated = approvals::get(tx, id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("approval", id))?;
        let view = ApprovalView::from_row(&updated)?;
        Ok(view)
    }

    /// Resolves a machine approval (INV-APPROVAL-1): the form, the
    /// deadline and the machine still running are checked under the
    /// machine's lock (taken after this approval's row, before any write),
    /// then the resolution is written and its end announced and delivered
    /// once to the machine as `approvalResolved`. A deadline that passed
    /// expires it instead, and a machine that stopped cancels it; both are
    /// announced and refused as conflicts, like a workflow approval's.
    async fn resolve_machine(
        &self,
        tx: &mut PgConnection,
        approval: &ApprovalRow,
        principal: &Principal,
        resolution: Resolution,
    ) -> Result<ApprovalView, Problem> {
        use daimyo_kernel::approval::{self as kernel, State};
        use daimyo_store::machine_approvals::{self as machine, Ender};
        let id = &approval.id;
        validate_values(&approval.form, &resolution.values)?;
        let (instance, _) = machine::link(tx, id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("approval", id))?;
        let active = daimyo_store::machines::lock(tx, &instance)
            .await
            .map_err(into_problem)?
            .is_some_and(|row| kernel::keeps_open(&row.status));
        let refused = if !active {
            Some((State::Canceled, "machine_stopped"))
        } else if kernel::overdue(
            approval.expires_at.map(|at| at.timestamp()),
            Utc::now().timestamp(),
        ) {
            Some((State::Expired, "expired"))
        } else {
            None
        };
        if let Some((state, cause)) = refused {
            let moved = match state {
                State::Expired => approvals::expire(tx, id).await,
                _ => approvals::cancel(tx, id).await,
            }
            .map_err(into_problem)?;
            if moved {
                machine::announce(tx, id, state, &Ender::engine(), cause)
                    .await
                    .map_err(into_problem)?;
            }
            return Err(conflict(format!("approval {id} is {}", state.as_str())));
        }
        if !approvals::resolve(
            tx,
            id,
            &resolution.decision,
            &resolution.values,
            &principal.sub(),
        )
        .await
        .map_err(into_problem)?
        {
            return Err(conflict(format!("approval {id} is no longer open")));
        }
        let ender = Ender {
            author_kind: match principal {
                Principal::User { .. } => "user",
                Principal::Service { .. } => "service",
                Principal::Workload { swarm: Some(_), .. } => "member",
                Principal::Workload { .. } => "service",
            }
            .to_owned(),
            sub: Some(principal.sub()),
        };
        machine::announce(tx, id, State::Resolved, &ender, "resolved")
            .await
            .map_err(into_problem)?;
        let updated = approvals::get(tx, id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("approval", id))?;
        ApprovalView::from_row(&updated)
    }

    /// Resolves a tool approval (§9.4): `allow_once`, `allow_session` (which
    /// records the scope later calls of the same tool match) or `deny` with
    /// an optional note the agent sees. The person's decision is the Cedar
    /// `approval::resolve` audit record [`Self::resolve`] already wrote.
    async fn resolve_tool(
        &self,
        tx: &mut PgConnection,
        approval: &ApprovalRow,
        principal: &Principal,
        resolution: Resolution,
        note: Option<&str>,
    ) -> Result<ApprovalView, Problem> {
        let id = &approval.id;
        let org = approval.org_id.parse().map_err(into_problem)?;
        let project = approval.project.parse().map_err(into_problem)?;
        let task = approval.task_id.clone().unwrap_or_default();
        let server = approval.server.clone();
        let tool = approval.tool.clone().unwrap_or_default();
        validate_values(&approval.form, &resolution.values)?;
        if approval
            .expires_at
            .is_some_and(|at| chrono::Utc::now() >= at)
        {
            approvals::expire(tx, id).await.map_err(into_problem)?;
            emit_tool_approval(
                tx,
                &org,
                &project,
                id,
                &task,
                server.as_deref(),
                &tool,
                "expired",
                None,
            )
            .await?;
            return Err(conflict(format!("approval {id} has expired")));
        }
        if !approvals::resolve_tool(tx, id, &resolution.decision, note, &principal.sub())
            .await
            .map_err(into_problem)?
        {
            return Err(conflict(format!("approval {id} is no longer open")));
        }
        emit_tool_approval(
            tx,
            &org,
            &project,
            id,
            &task,
            server.as_deref(),
            &tool,
            "resolved",
            Some(&resolution.decision),
        )
        .await?;
        if let Some(swarm_id_str) = approvals::swarm_id_of(tx, id).await.map_err(into_problem)?
            && let Ok(swarm_id) = daimyo_types::ids::SwarmId::new(swarm_id_str)
            && let Ok(Some(swarm)) = daimyo_store::swarms::get(tx, &swarm_id).await
        {
            let author_kind = match principal {
                Principal::User { .. } => daimyo_types::swarm::SwarmAuthorKind::User,
                Principal::Service { .. } => daimyo_types::swarm::SwarmAuthorKind::Service,
                Principal::Workload { .. } => daimyo_types::swarm::SwarmAuthorKind::Member,
            };
            let author_principal = principal.sub();
            let _ = daimyo_store::swarms::append_event(
                tx,
                &swarm_id,
                &org,
                &project,
                daimyo_types::swarm::SwarmEventKind::Approval,
                &author_principal,
                author_kind,
                &author_principal,
                json!({
                    "approvalId": id,
                    "state": "resolved",
                    "decision": resolution.decision,
                    "resolvedBy": principal.sub(),
                    "sessionId": approval.session_id,
                    "tool": tool,
                }),
                true,
            )
            .await;
            if swarm.state == daimyo_types::swarm::SwarmState::Open
                && daimyo_store::swarms::is_quiescent(tx, &swarm_id)
                    .await
                    .unwrap_or(false)
                && daimyo_store::swarms::last_event_kind(tx, &swarm_id)
                    .await
                    .unwrap_or(None)
                    != Some(daimyo_types::swarm::SwarmEventKind::Idle)
            {
                let _ = daimyo_store::swarms::append_event(
                    tx,
                    &swarm_id,
                    &org,
                    &project,
                    daimyo_types::swarm::SwarmEventKind::Idle,
                    "engine",
                    daimyo_types::swarm::SwarmAuthorKind::Engine,
                    "engine",
                    json!({ "settledSpendUsd": swarm.settled_spend_usd }),
                    true,
                )
                .await;
            }
        }
        let updated = approvals::get(tx, id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("approval", id))?;
        let view = ApprovalView::from_row(&updated)?;
        Ok(view)
    }

    /// Parks one tool call an `ask` decision stopped on an approval (§9.4).
    ///
    /// Only the workload's own token may park its calls. A prior
    /// `allow_session` resolution of the same tool (same session, or same task
    /// for a one-shot task) allows the call without asking again. That allow
    /// writes no audit row here: the sidecar audits it as `session-allow`, so
    /// the call has one row. Otherwise the approval is created open,
    /// `daimyo.approval.v1` announces it, and the `ask` decision is audited
    /// with the policy that made it.
    ///
    /// `timeout` is the seconds the caller waits — the server's
    /// `[toolPolicies] approvalTimeoutSecs`, which the broker wrote into the
    /// workload's grants file and the sidecar echoes back. A foreground call
    /// is clamped to the task deadline; background calls use the session
    /// deadline and remain bound to the launching job after its turn ends.
    pub async fn park_tool_call(
        &self,
        principal: &Principal,
        workload: &Workload,
        call: ToolCall,
        timeout: Option<Duration>,
    ) -> Result<ToolCallOutcome, Problem> {
        self.park_with_origin(principal, workload, call, timeout, None)
            .await
    }

    /// Parks a call, optionally naming the background job that made it.
    ///
    /// `origin` is `(generation, native child id)`. Both must name one
    /// nonterminal `session_jobs` row of this session. The approval is then
    /// bound to that row's origin task and stays open after that turn ends.
    /// A missing or terminal job is refused. A later running turn is never
    /// used instead.
    pub async fn park_tool_call_for_job(
        &self,
        principal: &Principal,
        workload: &Workload,
        call: ToolCall,
        timeout: Option<Duration>,
        generation: &str,
        native_id: &str,
    ) -> Result<ToolCallOutcome, Problem> {
        self.park_with_origin(
            principal,
            workload,
            call,
            timeout,
            Some((generation, native_id)),
        )
        .await
    }

    async fn park_with_origin(
        &self,
        principal: &Principal,
        workload: &Workload,
        call: ToolCall,
        timeout: Option<Duration>,
        origin: Option<(&str, &str)>,
    ) -> Result<ToolCallOutcome, Problem> {
        self.check_workload_principal(principal, workload)?;
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let (row, owner, job) = self
            .tool_call_origin(&mut tx, principal, workload, origin)
            .await?;
        let task_id = row.task_id().map_err(into_problem)?;
        let task = &task_id;
        if row.state.is_terminal() && job.is_none() {
            return Err(conflict(format!("task {task} has ended")));
        }
        if let Some(prior) = approvals::find_session_allow(
            &mut tx,
            task.as_str(),
            row.session_id.as_deref(),
            call.server.as_deref(),
            &call.tool,
        )
        .await
        .map_err(into_problem)?
        {
            tx.commit().await.map_err(into_problem)?;
            return Ok(ToolCallOutcome::Allowed {
                approval: Some(prior.id),
            });
        }
        let id = ulid::Ulid::generate().to_string();
        let expires_at = if job.is_some() {
            let session_id = row
                .session_id
                .as_deref()
                .ok_or_else(|| conflict("a background job approval has no session"))?;
            let session_id = session_id.parse().map_err(into_problem)?;
            let session = sessions::get(&mut tx, &session_id)
                .await
                .map_err(into_problem)?
                .ok_or_else(|| not_found("session", session_id.as_str()))?;
            std::cmp::min(
                Utc::now()
                    + chrono::Duration::from_std(timeout.unwrap_or(self.tool_timeout))
                        .unwrap_or_else(|_| chrono::Duration::minutes(10)),
                session.expires_at,
            )
        } else {
            std::cmp::min(
                Utc::now()
                    + chrono::Duration::from_std(timeout.unwrap_or(self.tool_timeout))
                        .unwrap_or_else(|_| chrono::Duration::minutes(10)),
                row.deadline,
            )
        };
        let arguments = redact_arguments(&call.args);
        let org = row.org_id.parse().map_err(into_problem)?;
        let project = row.project.parse().map_err(into_problem)?;
        // If this session belongs to a runtime swarm with explicit `approvers[]`,
        // assign the approval to those principals so humans resolve directly with
        // real audit attribution (SPEC-0005 D6).
        let mut swarm_context: Option<(daimyo_types::ids::SwarmId, Option<String>, Vec<String>)> =
            None;
        if let Some(sid_str) = row.session_id.as_deref()
            && let Ok(sid) = sid_str.parse::<daimyo_types::ids::SessionId>()
            && let Ok(Some(srow)) = sessions::get(&mut tx, &sid).await
            && let Some(swarm_id_str) = srow.swarm_id.as_deref()
            && let Ok(swarm_id) = daimyo_types::ids::SwarmId::new(swarm_id_str)
            && let Ok(Some(swarm)) = daimyo_store::swarms::get(&mut tx, &swarm_id).await
        {
            swarm_context = Some((swarm_id, srow.swarm_alias, swarm.approvers));
        }
        let assignees = match &swarm_context {
            Some((_, _, approvers)) if !approvers.is_empty() => approvers.clone(),
            _ => user_assignees(&owner),
        };
        approvals::insert_tool(
            &mut tx,
            &NewToolApproval {
                id: id.clone(),
                org: row.org_id.clone(),
                project: row.project.clone(),
                task_id: task.to_string(),
                session_id: row.session_id.clone(),
                server: call.server.clone(),
                tool: call.tool.clone(),
                arguments: arguments.clone(),
                title: format!("Tool approval: {}", call.identity()),
                assignees,
                decisions: TOOL_APPROVAL_DECISIONS
                    .iter()
                    .map(|decision| (*decision).to_owned())
                    .collect(),
                expires_at,
                job_id: job.as_ref().map(|(id, _)| id.clone()),
                job_generation: job.as_ref().map(|(_, generation)| generation.clone()),
            },
        )
        .await
        .map_err(into_problem)?;
        if let Some((swarm_id, alias, _)) = &swarm_context {
            approvals::set_swarm_id(&mut tx, &id, swarm_id)
                .await
                .map_err(into_problem)?;
            let author_principal = principal.sub();
            let _ = daimyo_store::swarms::append_event(
                &mut tx,
                swarm_id,
                &org,
                &project,
                daimyo_types::swarm::SwarmEventKind::Approval,
                alias.as_deref().unwrap_or("engine"),
                daimyo_types::swarm::SwarmAuthorKind::Member,
                &author_principal,
                json!({
                    "approvalId": id,
                    "state": "open",
                    "sessionId": row.session_id,
                    "alias": alias,
                    "server": call.server,
                    "tool": call.tool,
                }),
                true,
            )
            .await;
        }
        emit_tool_approval(
            &mut tx,
            &org,
            &project,
            &id,
            task.as_str(),
            call.server.as_deref(),
            &call.tool,
            "open",
            None,
        )
        .await?;
        self.audit_tool_call(
            &mut tx,
            principal,
            task,
            &call,
            ToolDecision::Ask,
            Some(&id),
            Some(&arguments),
        )
        .await?;
        tx.commit().await.map_err(into_problem)?;
        Ok(ToolCallOutcome::Parked {
            approval: id,
            expires_at,
        })
    }

    /// Reads one of the workload's own parked approvals: the sidecar's poll
    /// while a call waits (§9.4). A poll past the approval's timeout expires
    /// it on the spot, so the sidecar never reads back an `open` approval
    /// that already denied itself.
    ///
    /// A task poll is bound to the task's own row. A foreground session poll
    /// requires its original running turn. A background poll requires its
    /// original job to remain running, independently of later session turns.
    pub async fn tool_approval(
        &self,
        principal: &Principal,
        workload: &Workload,
        id: &str,
    ) -> Result<ToolApprovalView, Problem> {
        self.check_workload_principal(principal, workload)?;
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let row = approvals::get(&mut tx, id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("approval", id))?;
        if row.kind != ApprovalKind::Tool {
            return Err(not_found("approval", id));
        }
        match workload {
            Workload::Task(task) => {
                if row.task_id.as_deref() != Some(task.as_str()) {
                    return Err(not_found("approval", id));
                }
            }
            Workload::Session(session) => {
                if row.session_id.as_deref() != Some(session.as_str()) {
                    return Err(not_found("approval", id));
                }
                // A background job's approval outlives its origin turn, but
                // not the job. A finished job's call is no longer waiting.
                if let Some(job_id) = row.job_id.as_deref() {
                    let live = session_jobs::get(&mut tx, session, job_id)
                        .await
                        .map_err(into_problem)?
                        .is_some_and(|job| job.state == JobState::Running);
                    if !live {
                        return Err(conflict(format!(
                            "session {session} no longer has the approval's live job"
                        )));
                    }
                } else {
                    let parked_task = row
                        .task_id
                        .as_deref()
                        .ok_or_else(|| not_found("approval", id))?
                        .parse()
                        .map_err(into_problem)?;
                    let running = tasks::get(&mut tx, &parked_task)
                        .await
                        .map_err(into_problem)?
                        .is_some_and(|task| {
                            matches!(
                                task.state,
                                daimyo_types::task::TaskState::Starting
                                    | daimyo_types::task::TaskState::Running
                            )
                        });
                    if !running {
                        return Err(conflict(format!(
                            "session {session} no longer has the approval's running turn"
                        )));
                    }
                }
            }
        }
        if row.state == ApprovalState::Open && row.expires_at.is_some_and(|at| Utc::now() >= at) {
            let org = row.org_id.parse().map_err(into_problem)?;
            let project = row.project.parse().map_err(into_problem)?;
            approvals::expire(&mut tx, id).await.map_err(into_problem)?;
            emit_tool_approval(
                &mut tx,
                &org,
                &project,
                id,
                row.task_id.as_deref().unwrap_or_default(),
                row.server.as_deref(),
                row.tool.as_deref().unwrap_or_default(),
                "expired",
                None,
            )
            .await?;
            tx.commit().await.map_err(into_problem)?;
            return Ok(ToolApprovalView {
                id: id.to_owned(),
                state: "expired".to_owned(),
                decision: None,
                note: None,
                expires_at: row.expires_at,
            });
        }
        Ok(ToolApprovalView::from_row(&row))
    }

    /// Audits one rule decision the sidecar made (§9.4): every `allow` and
    /// `deny` a policy produced is an audit record naming the policy.
    pub async fn report_tool_call(
        &self,
        principal: &Principal,
        workload: &Workload,
        call: ToolCall,
        decision: ToolDecision,
    ) -> Result<(), Problem> {
        self.check_workload_principal(principal, workload)?;
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let origin = match (
            call.background_generation.as_deref(),
            call.background_native_id.as_deref(),
        ) {
            (Some(generation), Some(native_id)) => Some((generation, native_id)),
            (None, None) => None,
            _ => {
                return Err(conflict(
                    "a background call requires both generation and native id",
                ));
            }
        };
        let (row, _, _) = self
            .tool_call_origin(&mut tx, principal, workload, origin)
            .await?;
        let task = row.task_id().map_err(into_problem)?;
        let record = tool_audit_record(principal, &task, &call, decision, None, None)?;
        audit::append_in(&mut tx, &record)
            .await
            .map_err(into_problem)?;
        tx.commit().await.map_err(into_problem)?;
        Ok(())
    }

    /// Expires the tool approvals past their timeout and cancels the ones
    /// whose task ended (§9.4). One round of the sweep loop; idempotent.
    pub async fn sweep_tool_approvals(&self) -> Result<ToolApprovalSweep, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let expired = approvals::expire_open_tool(&mut tx, Utc::now())
            .await
            .map_err(into_problem)?;
        for row in &expired {
            audit_terminal_approval(&mut tx, row, "expired").await?;
            emit_tool_approval(
                &mut tx,
                &row.org_id.parse().map_err(into_problem)?,
                &row.project.parse().map_err(into_problem)?,
                &row.id,
                row.task_id.as_deref().unwrap_or_default(),
                row.server.as_deref(),
                row.tool.as_deref().unwrap_or_default(),
                "expired",
                None,
            )
            .await?;
        }
        let mut canceled = approvals::cancel_for_ended_tasks(&mut tx)
            .await
            .map_err(into_problem)?;
        canceled.extend(
            approvals::cancel_for_ended_jobs(&mut tx)
                .await
                .map_err(into_problem)?,
        );
        for row in &canceled {
            audit_terminal_approval(&mut tx, row, "canceled").await?;
            emit_tool_approval(
                &mut tx,
                &row.org_id.parse().map_err(into_problem)?,
                &row.project.parse().map_err(into_problem)?,
                &row.id,
                row.task_id.as_deref().unwrap_or_default(),
                row.server.as_deref(),
                row.tool.as_deref().unwrap_or_default(),
                "canceled",
                None,
            )
            .await?;
        }
        tx.commit().await.map_err(into_problem)?;
        Ok(ToolApprovalSweep {
            expired: expired.len(),
            canceled: canceled.len(),
        })
    }

    /// Runs [`Self::sweep_tool_approvals`] forever under
    /// `LockKey::ToolApprovals` (§9.4, D17).
    ///
    /// One replica holds the lock and sweeps every [`SWEEP_INTERVAL`]; a
    /// replica that cannot take it waits and retries, and a holder whose
    /// lock is lost stops and goes back to retrying. Expiry is re-checked on
    /// every pass, so an approval denies itself at most one interval late —
    /// the parked sidecar's own deadline is the tighter bound.
    pub async fn run_tool_sweep(self: Arc<Self>, shutdown: tokio_util::sync::CancellationToken) {
        loop {
            if shutdown.is_cancelled() {
                return;
            }
            match self
                .deps
                .store
                .try_advisory_lock(daimyo_store::LockKey::ToolApprovals)
                .await
            {
                Ok(Some(guard)) => {
                    tracing::info!("the tool approval sweep holds its lock");
                    let lost = tokio::select! {
                        () = guard.lost() => true,
                        () = sweep_rounds(&self, &shutdown) => false,
                    };
                    if !lost {
                        if let Err(err) = guard.release().await {
                            tracing::warn!(error = %err, "releasing the tool approval sweep lock failed");
                        }
                        return;
                    }
                    tracing::warn!(
                        "the tool approval sweep lost its lock; retrying until it takes it again"
                    );
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(error = %err, "the tool approval sweep could not take its lock");
                }
            }
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(SWEEP_INTERVAL) => {}
            }
        }
    }

    /// Writes one tool-call audit record inside the caller's transaction.
    #[allow(clippy::too_many_arguments)]
    async fn audit_tool_call(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        task: &TaskId,
        call: &ToolCall,
        decision: ToolDecision,
        approval: Option<&str>,
        arguments: Option<&Value>,
    ) -> Result<(), Problem> {
        let record = tool_audit_record(principal, task, call, decision, approval, arguments)?;
        audit::append_in(tx, &record).await.map_err(into_problem)?;
        Ok(())
    }

    /// Resolves the task a call belongs to.
    ///
    /// A one-shot task is itself. A foreground session call is the running
    /// turn. A background call is the origin task stored on the one
    /// nonterminal job named by `(generation, native id)`. A missing or
    /// terminal job is refused. A later running turn is never substituted,
    /// and the caller cannot name the origin task.
    async fn tool_call_origin(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        workload: &Workload,
        origin: Option<(&str, &str)>,
    ) -> Result<(tasks::TaskRow, String, Option<(String, String)>), Problem> {
        match (workload, origin) {
            (Workload::Task(task), None) => {
                let row = tasks::get_for_update(tx, task)
                    .await
                    .map_err(into_problem)?
                    .ok_or_else(|| not_found("task", task))?;
                let owner = row.principal.clone();
                Ok((row, owner, None))
            }
            (Workload::Task(_), Some(_)) => Err(conflict(
                "a one-shot task cannot park a background job approval",
            )),
            (Workload::Session(session), None) => {
                let session_row = self.session_workload(tx, principal, session).await?;
                let turn = sessions::running_turn(tx, session)
                    .await
                    .map_err(into_problem)?
                    .ok_or_else(|| conflict(format!("session {session} has no running turn")))?;
                Ok((turn, session_row.owner, None))
            }
            (Workload::Session(session), Some((generation, native_id))) => {
                let session_row = self.session_workload(tx, principal, session).await?;
                let origin_task = approvals::live_job_origin(
                    tx,
                    session.as_str(),
                    generation,
                    native_id,
                )
                .await
                .map_err(into_problem)?
                .ok_or_else(|| {
                    conflict(format!(
                        "session {session} has no live job {native_id} in generation {generation}"
                    ))
                })?;
                let task_id = origin_task.parse().map_err(into_problem)?;
                let row = tasks::get(tx, &task_id)
                    .await
                    .map_err(into_problem)?
                    .ok_or_else(|| not_found("task", &origin_task))?;
                if row.session_id.as_deref() != Some(session.as_str()) {
                    return Err(not_found("task", &origin_task));
                }
                let job = session_jobs::live_native(tx, session, generation, native_id)
                    .await
                    .map_err(into_problem)?
                    .ok_or_else(|| {
                        conflict(format!(
                            "session {session} has no live job {native_id} in generation {generation}"
                        ))
                    })?;
                Ok((row, session_row.owner, Some((job.id, job.generation))))
            }
        }
    }

    async fn session_workload(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        session: &SessionId,
    ) -> Result<sessions::SessionRow, Problem> {
        // Serialize origin resolution and approval insertion with session close.
        let (state, _) = sessions::lock_state(tx, session)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("session", session))?;
        if state.is_terminal() {
            return Err(conflict(format!("session {session} has closed")));
        }
        let row = sessions::get(tx, session)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("session", session))?;
        match principal {
            Principal::Workload {
                org,
                project,
                agent,
                ..
            } if org.as_str() == row.org_id
                && project.as_str() == row.project
                && agent.as_str() == row.agent =>
            {
                Ok(row)
            }
            _ => Err(denied(&[
                "the token does not identify this session's workload".to_owned(),
            ])),
        }
    }

    /// Refuses a caller that is not the workload's own token: only a workload
    /// parks, polls and reports its own tool calls (§9.4).
    fn check_workload_principal(
        &self,
        principal: &Principal,
        workload: &Workload,
    ) -> Result<(), Problem> {
        match principal.workload() {
            Some(token) if token == workload => Ok(()),
            Some(_) => Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("a workload may only report its own tool calls")),
            None => Err(denied(&[
                "only the workload's own token reports tool calls".to_owned(),
            ])),
        }
    }

    /// Evaluates and audits one Cedar request against the principal's org.
    async fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: Resource,
        detail: Value,
    ) -> Result<(), Problem> {
        let authorizer = self.authz.authorizer(principal.org()).await?;
        let decision = authorizer
            .authorize_with_detail(
                &self.deps.store,
                &AuthzRequest {
                    principal: principal.clone(),
                    action,
                    resource,
                    context: daimyo_authz::AuthzContext::default(),
                },
                None,
                detail,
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

/// Records a sweeper's terminal approval transition in the same transaction.
pub(crate) async fn audit_terminal_approval(
    conn: &mut PgConnection,
    approval: &ApprovalRow,
    cause: &str,
) -> Result<(), Problem> {
    let action = match cause {
        "expired" => "approval::expire",
        "canceled" => "approval::cancel",
        _ => unreachable!("only expiry and cancellation are terminal sweep transitions"),
    };
    let record = AuditRecord {
        org: approval.org_id.parse().map_err(into_problem)?,
        principal: "daimyo:sweeper".to_owned(),
        act: None,
        action: action.to_owned(),
        resource: format!(
            "orgs/{}/projects/{}/approvals/{}",
            approval.org_id, approval.project, approval.id
        ),
        decision: AuditDecision::NotApplicable,
        policy_ids: Vec::new(),
        request_id: None,
        detail: json!({
            "approvalId": approval.id,
            "cause": cause,
            "workflowRunId": approval.workflow_run_id,
            "taskId": approval.task_id,
            "expiresAt": approval.expires_at,
        }),
    };
    audit::append_in(conn, &record)
        .await
        .map_err(into_problem)?;
    Ok(())
}

/// The audit record of one tool-call decision (§9.4, §15.2): the policy that
/// decided it, the call, and the approval an `ask` parked on.
fn tool_audit_record(
    principal: &Principal,
    task: &TaskId,
    call: &ToolCall,
    decision: ToolDecision,
    approval: Option<&str>,
    arguments: Option<&Value>,
) -> Result<AuditRecord, Problem> {
    let Principal::Workload {
        org,
        project,
        agent,
        ..
    } = principal
    else {
        return Err(denied(&[
            "only the task's own token reports tool calls".to_owned()
        ]));
    };
    let resource = match &call.server {
        Some(server) => format!(
            "orgs/{org}/projects/{project}/agents/{agent}/tasks/{task}/tools/{server}/{}",
            call.tool
        ),
        None => format!(
            "orgs/{org}/projects/{project}/agents/{agent}/tasks/{task}/tools/{}",
            call.tool
        ),
    };
    let mut detail = json!({
        "decision": decision.as_str(),
        "policy": call.policy,
        "server": call.server,
        "tool": call.tool,
    });
    if let Some(approval) = approval {
        detail["approvalId"] = json!(approval);
    }
    if let Some(arguments) = arguments {
        detail["args"] = arguments.clone();
    }
    if let (Some(native_id), Some(generation)) =
        (&call.background_native_id, &call.background_generation)
    {
        detail["backgroundJob"] = json!({ "id": native_id, "generation": generation });
    }
    Ok(AuditRecord {
        org: org.clone(),
        principal: principal.sub(),
        act: daimyo_authz::act_chain(principal),
        action: TOOL_CALL_ACTION.to_owned(),
        resource,
        decision: match decision {
            ToolDecision::Allow => AuditDecision::Allow,
            ToolDecision::Deny => AuditDecision::Deny,
            // An `ask` is not a final decision: the person's resolution is
            // audited as the `approval::resolve` it goes through.
            ToolDecision::Ask => AuditDecision::NotApplicable,
        },
        policy_ids: vec![call.policy.clone()],
        request_id: None,
        detail,
    })
}

/// The assignees of a tool approval: the user that started the task, when a
/// user did (§9.4). A task a service, trigger or another task started has no
/// assignee; an org `Policy` permitting `approval::resolve` is how its tool
/// approvals get resolved.
fn user_assignees(principal_sub: &str) -> Vec<String> {
    principal_sub
        .starts_with("user:")
        .then(|| principal_sub.to_owned())
        .into_iter()
        .collect()
}

fn validate_values(schema: &Value, values: &Value) -> Result<(), Problem> {
    let validator = jsonschema::validator_for(schema).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("approval form schema failed to compile: {err}"))
    })?;
    let errors: Vec<String> = validator
        .iter_errors(values)
        .map(|err| err.to_string())
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(invalid_input(
            "values do not match the approval form",
            errors,
        ))
    }
}

/// How often the tool-approval sweep runs while its lock is held (§9.4).
const SWEEP_INTERVAL: Duration = Duration::from_secs(30);

/// One sweep round every [`SWEEP_INTERVAL`] until `shutdown`, returning only
/// when the shutdown asks or the caller's select drops it.
async fn sweep_rounds(approvals: &Approvals, shutdown: &tokio_util::sync::CancellationToken) {
    loop {
        match approvals.sweep_tool_approvals().await {
            Ok(report) if report.expired + report.canceled > 0 => {
                tracing::info!(
                    expired = report.expired,
                    canceled = report.canceled,
                    "swept tool approvals"
                );
            }
            Ok(_) => {}
            Err(err) => {
                tracing::warn!(error = ?err, "the tool approval sweep failed");
            }
        }
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(SWEEP_INTERVAL) => {}
        }
    }
}
