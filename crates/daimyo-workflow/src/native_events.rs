//! In-process authorized reader for native Daimyo lifecycle events (`task.events`,
//! `session.events`, `workflow.events`, `approval.events`, and `machine.events`).
//!
//! Reuses the same catalog names, opaque cursor format, and Cedar row-level
//! checks as `io.modelcontextprotocol/events` without taking a network hop
//! through Meridian. Also provides [`reconcile_approvals`] for complete
//! authorized startup/heartbeat reconciliation with explicit degraded reporting.

use std::collections::HashMap;
use std::time::Duration;

use base64::Engine;
use chrono::{DateTime, Utc};
use daimyo_authz::{Action, Authorizer, AuthzContext, AuthzRequest, Resource};
use daimyo_events::NatsRouter;
use daimyo_store::Store;
use daimyo_store::approvals::ApprovalRow;
use daimyo_types::events::{CloudEvent, subject_token};
use daimyo_types::ids::{OrgName, SessionId, SwarmId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::trigger_source::{NativeEventKind, NativeEventSource};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Default page size for internal native reads.
pub const DEFAULT_PAGE_LIMIT: usize = 100;
/// Hard ceiling on events per page.
pub const MAX_PAGE_LIMIT: usize = 500;
/// Default ceiling for open-approval reconciliation snapshots.
pub const DEFAULT_RECONCILE_LIMIT: usize = 1_000;

/// Errors returned by the native event reader.
#[derive(Debug, thiserror::Error)]
pub enum NativeEventError {
    /// Source arguments were missing or invalid.
    #[error("invalid native event source: {0}")]
    Invalid(String),
    /// Caller lacks permission to read the source (or grant/role was revoked).
    #[error("forbidden: {0}")]
    Forbidden(String),
    /// Target task, session, workflow run, or swarm does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// Cursor failed decoding or mismatched `(kind, target)`.
    #[error("invalid cursor: {0}")]
    InvalidCursor(String),
    /// Backing store or stream failure.
    #[error("unavailable: {0}")]
    Unavailable(String),
}

/// Wire payload stored inside opaque base64url native cursors.
#[derive(Serialize, Deserialize)]
struct CursorPayload {
    v: u8,
    k: String,
    t: String,
    s: i64,
}

/// Encodes a portable opaque cursor compatible with `mcp/events.rs` and MR !149.
pub fn encode_cursor(kind: &str, target: &str, seq: i64) -> String {
    let payload = CursorPayload {
        v: 1,
        k: kind.to_owned(),
        t: target.to_owned(),
        s: seq,
    };
    let bytes = serde_json::to_vec(&payload).expect("cursor JSON serializes");
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// Decodes and validates an opaque cursor against `(expected_kind, expected_target)`.
pub fn decode_cursor(
    raw: &str,
    expected_kind: &str,
    expected_target: &str,
) -> Result<i64, NativeEventError> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(raw.trim())
        .map_err(|_| NativeEventError::InvalidCursor("cursor is not valid base64url".into()))?;
    let payload: CursorPayload = serde_json::from_slice(&bytes)
        .map_err(|_| NativeEventError::InvalidCursor("cursor payload is unreadable".into()))?;
    if payload.v != 1 || payload.k != expected_kind || payload.t != expected_target || payload.s < 0
    {
        return Err(NativeEventError::InvalidCursor(
            "cursor does not match requested event source".into(),
        ));
    }
    Ok(payload.s)
}

/// Authorized, resolved native event target metadata.
#[derive(Clone, Debug)]
pub enum ResolvedNativeSource {
    /// `task.events`.
    Task {
        /// Owning org.
        org: OrgName,
        /// Target task ID.
        task_id: TaskId,
        /// Transport subject prefix.
        subject: String,
    },
    /// `session.events`.
    Session {
        /// Owning org.
        org: OrgName,
        /// Target session ID.
        session_id: SessionId,
        /// Transport subject prefix.
        subject: String,
    },
    /// `workflow.events`.
    Workflow {
        /// Owning org.
        org: OrgName,
        /// Target workflow run ID.
        run_id: String,
        /// Transport subject prefix.
        subject_prefix: String,
    },
    /// `approval.events`.
    Approval {
        /// Owning org.
        org: OrgName,
        /// Transport subject prefix.
        subject_prefix: String,
        /// Resolved assignee filter (`me` expanded strictly from `Principal::User`).
        assignees: Option<Vec<String>>,
    },
    /// `machine.events`.
    Machine {
        /// Owning org.
        org: OrgName,
        /// Host session or swarm ID.
        host_id: String,
        /// Optional emitted event name filter.
        name: Option<String>,
        /// Optional finding key filter.
        finding_key: Option<String>,
        /// Transport subject.
        subject: String,
    },
}

impl ResolvedNativeSource {
    /// Cursor kind tag.
    pub fn cursor_kind(&self) -> &'static str {
        match self {
            Self::Task { .. } => NativeEventKind::TaskEvents.cursor_kind(),
            Self::Session { .. } => NativeEventKind::SessionEvents.cursor_kind(),
            Self::Workflow { .. } => NativeEventKind::WorkflowEvents.cursor_kind(),
            Self::Approval { .. } => NativeEventKind::ApprovalEvents.cursor_kind(),
            Self::Machine { .. } => NativeEventKind::MachineEvents.cursor_kind(),
        }
    }

    /// Cursor target identifier.
    pub fn cursor_target(&self) -> String {
        match self {
            Self::Task { task_id, .. } => task_id.to_string(),
            Self::Session { session_id, .. } => session_id.to_string(),
            Self::Workflow { run_id, .. } => run_id.clone(),
            Self::Approval { org, .. } => org.to_string(),
            Self::Machine { host_id, .. } => host_id.clone(),
        }
    }

    /// Canonical synthetic subject for routing normalized occurrences.
    pub fn route_subject(&self) -> &str {
        match self {
            Self::Task { subject, .. }
            | Self::Session { subject, .. }
            | Self::Machine { subject, .. } => subject.as_str(),
            Self::Workflow { subject_prefix, .. } | Self::Approval { subject_prefix, .. } => {
                subject_prefix.as_str()
            }
        }
    }
}

/// One normalized native event occurrence.
#[derive(Clone, Debug)]
pub struct NativeEventOccurrence {
    /// Monotonic backing sequence used in the opaque cursor.
    pub sequence: i64,
    /// Authenticated transport/origin subject.
    pub subject: String,
    /// Underlying CloudEvent preserving ID, source, type, time, provenance, and payload.
    pub event: CloudEvent,
}

/// One bounded page read from a native source.
#[derive(Clone, Debug)]
pub struct NativeReadPage {
    /// Matching authorized events strictly after the input cursor.
    pub events: Vec<NativeEventOccurrence>,
    /// Next opaque cursor.
    pub cursor: String,
    /// Underlying numeric sequence represented by `cursor`.
    pub cursor_seq: i64,
    /// `true` when the backing retention window moved past the requested cursor.
    pub cursor_expired: bool,
    /// `true` when the page hit limits before reaching the end.
    pub truncated: bool,
    /// `true` when more events remain immediately readable.
    pub has_more: bool,
    /// Explicit degraded reason if replay was partial or gap-affected.
    pub degraded_reason: Option<String>,
}

/// Result of a complete authorized open-approval reconciliation snapshot.
#[derive(Clone, Debug)]
pub struct ApprovalSnapshot {
    /// Open approvals readable by `principal` matching the assignee filter.
    pub items: Vec<ApprovalRow>,
    /// `true` ONLY when every open row was checked without truncation, timeout, or error.
    pub complete: bool,
    /// `true` when capped before reading the whole open set.
    pub truncated: bool,
    /// Explicit reason when `complete == false`.
    pub degraded_reason: Option<String>,
}

/// Authorizes `principal` to read `source` and resolves backing metadata.
///
/// Enforces that `assignee = "me"` resolves ONLY from a `Principal::User`
/// (including authorized group membership) — a shared service identity can
/// never silently substitute for a user.
pub async fn authorize_native_source(
    store: &Store,
    authorizer: &Authorizer,
    principal: &Principal,
    source: &NativeEventSource,
) -> Result<ResolvedNativeSource, NativeEventError> {
    match source.event {
        NativeEventKind::TaskEvents => {
            let raw = source
                .task_id
                .as_deref()
                .ok_or_else(|| NativeEventError::Invalid("task.events requires taskId".into()))?;
            let task_id: TaskId = raw
                .parse()
                .map_err(|_| NativeEventError::Invalid(format!("invalid taskId {raw:?}")))?;
            let mut conn = store
                .engine_conn()
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let row = daimyo_store::tasks::get(&mut conn, &task_id)
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?
                .ok_or_else(|| NativeEventError::NotFound(format!("task {task_id} not found")))?;
            let org: OrgName = row
                .org_id
                .parse()
                .map_err(|_| NativeEventError::Unavailable("invalid task org".into()))?;
            let project = row
                .project
                .parse()
                .map_err(|_| NativeEventError::Unavailable("invalid task project".into()))?;
            let agent = row
                .agent
                .parse()
                .map_err(|_| NativeEventError::Unavailable("invalid task agent".into()))?;
            let decision = authorizer.evaluate(&AuthzRequest {
                principal: principal.clone(),
                action: Action::TaskRead,
                resource: Resource::Task {
                    org: org.clone(),
                    project,
                    agent,
                    task: task_id.clone(),
                    owner: row.principal,
                },
                context: AuthzContext::default(),
            });
            if !decision.allowed {
                return Err(NativeEventError::Forbidden(format!(
                    "principal cannot read task {task_id}"
                )));
            }
            let subject = format!(
                "daimyo.{}.tasks.{}.{}.{}.event",
                subject_token(&row.org_id),
                subject_token(&row.project),
                subject_token(&row.agent),
                subject_token(task_id.as_str())
            );
            Ok(ResolvedNativeSource::Task {
                org,
                task_id,
                subject,
            })
        }
        NativeEventKind::SessionEvents => {
            let raw = source.session_id.as_deref().ok_or_else(|| {
                NativeEventError::Invalid("session.events requires sessionId".into())
            })?;
            let session_id: SessionId = raw
                .parse()
                .map_err(|_| NativeEventError::Invalid(format!("invalid sessionId {raw:?}")))?;
            let mut conn = store
                .engine_conn()
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let row = daimyo_store::sessions::get(&mut conn, &session_id)
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?
                .ok_or_else(|| {
                    NativeEventError::NotFound(format!("session {session_id} not found"))
                })?;
            let org: OrgName = row
                .org_id
                .parse()
                .map_err(|_| NativeEventError::Unavailable("invalid session org".into()))?;
            let project = row
                .project
                .parse()
                .map_err(|_| NativeEventError::Unavailable("invalid session project".into()))?;
            let agent = row
                .agent
                .parse()
                .map_err(|_| NativeEventError::Unavailable("invalid session agent".into()))?;
            let decision = authorizer.evaluate(&AuthzRequest {
                principal: principal.clone(),
                action: Action::SessionRead,
                resource: Resource::Session {
                    org: org.clone(),
                    project,
                    agent,
                    session: session_id.clone(),
                    owner: row.owner,
                    call: String::new(),
                },
                context: AuthzContext::default(),
            });
            if !decision.allowed {
                return Err(NativeEventError::Forbidden(format!(
                    "principal cannot read session {session_id}"
                )));
            }
            let subject = format!(
                "daimyo.{}.sessions.{}.{}.{}",
                subject_token(&row.org_id),
                subject_token(&row.project),
                subject_token(&row.agent),
                subject_token(session_id.as_str())
            );
            Ok(ResolvedNativeSource::Session {
                org,
                session_id,
                subject,
            })
        }
        NativeEventKind::WorkflowEvents => {
            let run_id = source.workflow_run_id.as_deref().ok_or_else(|| {
                NativeEventError::Invalid("workflow.events requires workflowRunId".into())
            })?;
            let mut conn = store
                .engine_conn()
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let row = daimyo_store::workflow_runs::get(&mut conn, run_id)
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?
                .ok_or_else(|| {
                    NativeEventError::NotFound(format!("workflow run {run_id} not found"))
                })?;
            let org: OrgName = row
                .org_id
                .parse()
                .map_err(|_| NativeEventError::Unavailable("invalid workflow org".into()))?;
            let project = row
                .project
                .parse()
                .map_err(|_| NativeEventError::Unavailable("invalid workflow project".into()))?;
            let decision = authorizer.evaluate(&AuthzRequest {
                principal: principal.clone(),
                action: Action::WorkflowRead,
                resource: Resource::WorkflowRun {
                    org: org.clone(),
                    project,
                    workflow: row.workflow.clone(),
                    id: row.id.clone(),
                    owner: row.principal,
                },
                context: AuthzContext::default(),
            });
            if !decision.allowed {
                return Err(NativeEventError::Forbidden(format!(
                    "principal cannot read workflow run {run_id}"
                )));
            }
            let subject_prefix = format!(
                "daimyo.{}.workflows.{}.{}.{}.",
                subject_token(&row.org_id),
                subject_token(&row.project),
                subject_token(&row.workflow),
                subject_token(&row.id)
            );
            Ok(ResolvedNativeSource::Workflow {
                org,
                run_id: row.id,
                subject_prefix,
            })
        }
        NativeEventKind::ApprovalEvents => {
            let raw_org = source
                .org
                .as_deref()
                .ok_or_else(|| NativeEventError::Invalid("approval.events requires org".into()))?;
            let org: OrgName = raw_org
                .parse()
                .map_err(|_| NativeEventError::Invalid(format!("invalid org {raw_org:?}")))?;
            if principal.org() != &org || principal.is_external() {
                return Err(NativeEventError::Forbidden(format!(
                    "principal cannot list approvals in org {org}"
                )));
            }
            let assignees = match source.assignee.as_deref() {
                None => None,
                Some("me") => {
                    let Principal::User { groups, .. } = principal else {
                        return Err(NativeEventError::Forbidden(
                            "assignee='me' requires a user principal; a service identity cannot substitute".into(),
                        ));
                    };
                    let mut list = vec![principal.sub()];
                    list.extend(groups.iter().cloned());
                    Some(list)
                }
                Some(specific) => Some(vec![specific.to_owned()]),
            };
            let subject_prefix = format!("daimyo.{}.approvals.", subject_token(org.as_str()));
            Ok(ResolvedNativeSource::Approval {
                org,
                subject_prefix,
                assignees,
            })
        }
        NativeEventKind::MachineEvents => {
            let mut conn = store
                .engine_conn()
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            match (source.session_id.as_deref(), source.swarm_id.as_deref()) {
                (Some(raw), None) => {
                    let session_id: SessionId = raw.parse().map_err(|_| {
                        NativeEventError::Invalid(format!("invalid sessionId {raw:?}"))
                    })?;
                    let row = daimyo_store::sessions::get(&mut conn, &session_id)
                        .await
                        .map_err(|e| NativeEventError::Unavailable(e.to_string()))?
                        .ok_or_else(|| {
                            NativeEventError::NotFound(format!("session {session_id} not found"))
                        })?;
                    let org: OrgName = row
                        .org_id
                        .parse()
                        .map_err(|_| NativeEventError::Unavailable("invalid session org".into()))?;
                    let project = row.project.parse().map_err(|_| {
                        NativeEventError::Unavailable("invalid session project".into())
                    })?;
                    let agent = row.agent.parse().map_err(|_| {
                        NativeEventError::Unavailable("invalid session agent".into())
                    })?;
                    let decision = authorizer.evaluate(&AuthzRequest {
                        principal: principal.clone(),
                        action: Action::SessionRead,
                        resource: Resource::Session {
                            org: org.clone(),
                            project,
                            agent,
                            session: session_id.clone(),
                            owner: row.owner,
                            call: String::new(),
                        },
                        context: AuthzContext::default(),
                    });
                    if !decision.allowed {
                        return Err(NativeEventError::Forbidden(format!(
                            "principal cannot read machine events for session {session_id}"
                        )));
                    }
                    let subject = format!(
                        "daimyo.{}.machines.{}",
                        subject_token(org.as_str()),
                        subject_token(session_id.as_str())
                    );
                    Ok(ResolvedNativeSource::Machine {
                        org,
                        host_id: session_id.to_string(),
                        name: source.name.clone(),
                        finding_key: source.finding_key.clone(),
                        subject,
                    })
                }
                (None, Some(raw)) => {
                    let swarm_id: SwarmId = raw.parse().map_err(|_| {
                        NativeEventError::Invalid(format!("invalid swarmId {raw:?}"))
                    })?;
                    let row = daimyo_store::swarms::get(&mut conn, &swarm_id)
                        .await
                        .map_err(|e| NativeEventError::Unavailable(e.to_string()))?
                        .ok_or_else(|| {
                            NativeEventError::NotFound(format!("swarm {swarm_id} not found"))
                        })?;
                    let org: OrgName = row
                        .org_id
                        .parse()
                        .map_err(|_| NativeEventError::Unavailable("invalid swarm org".into()))?;
                    let project = row.project.parse().map_err(|_| {
                        NativeEventError::Unavailable("invalid swarm project".into())
                    })?;
                    let decision = authorizer.evaluate(&AuthzRequest {
                        principal: principal.clone(),
                        action: Action::SwarmRead,
                        resource: Resource::Swarm {
                            org: org.clone(),
                            project,
                            swarm: swarm_id.clone(),
                            owner: row.owner,
                            state: row.state.as_str().to_owned(),
                        },
                        context: AuthzContext::default(),
                    });
                    if !decision.allowed {
                        return Err(NativeEventError::Forbidden(format!(
                            "principal cannot read machine events for swarm {swarm_id}"
                        )));
                    }
                    let subject = format!(
                        "daimyo.{}.machines.{}",
                        subject_token(org.as_str()),
                        subject_token(swarm_id.as_str())
                    );
                    Ok(ResolvedNativeSource::Machine {
                        org,
                        host_id: swarm_id.to_string(),
                        name: source.name.clone(),
                        finding_key: source.finding_key.clone(),
                        subject,
                    })
                }
                _ => Err(NativeEventError::Invalid(
                    "machine.events requires exactly one of sessionId or swarmId".into(),
                )),
            }
        }
    }
}

/// Returns the current head cursor for `source` so callers can establish their
/// checkpoint *before* running a startup reconciliation snapshot (zero startup gap!).
pub async fn head_native_cursor(
    store: &Store,
    nats: Option<&NatsRouter>,
    source: &ResolvedNativeSource,
) -> Result<(String, i64), NativeEventError> {
    let seq = match source {
        ResolvedNativeSource::Task { task_id, .. } => {
            let mut tx = store
                .engine_tx()
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            daimyo_store::task_events::head_sequence(&mut tx, task_id)
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?
        }
        ResolvedNativeSource::Session { session_id, .. } => {
            let mut tx = store
                .engine_tx()
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            daimyo_store::sessions::sync_log(&mut tx, session_id)
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let head = daimyo_store::sessions::head_log_sequence(&mut tx, session_id)
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            tx.commit()
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            head
        }
        ResolvedNativeSource::Workflow {
            org,
            subject_prefix,
            ..
        } => {
            let Some(nats) = nats else {
                return Err(NativeEventError::Unavailable(
                    "JetStream is unavailable for workflow.events".into(),
                ));
            };
            let _ = subject_prefix;
            let (_, last) = daimyo_events::stream_bounds(nats, org, "WORKFLOWS")
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            i64::try_from(last).unwrap_or(i64::MAX)
        }
        ResolvedNativeSource::Approval {
            org,
            subject_prefix,
            ..
        } => {
            let Some(nats) = nats else {
                return Err(NativeEventError::Unavailable(
                    "JetStream is unavailable for approval.events".into(),
                ));
            };
            let _ = subject_prefix;
            let (_, last) = daimyo_events::stream_bounds(nats, org, "WORKFLOWS")
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            i64::try_from(last).unwrap_or(i64::MAX)
        }
        ResolvedNativeSource::Machine { org, .. } => {
            let Some(nats) = nats else {
                return Err(NativeEventError::Unavailable(
                    "JetStream is unavailable for machine.events".into(),
                ));
            };
            let (_, last) = daimyo_events::tasks_stream_bounds(nats, org)
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            i64::try_from(last).unwrap_or(i64::MAX)
        }
    };
    Ok((
        encode_cursor(source.cursor_kind(), &source.cursor_target(), seq),
        seq,
    ))
}

/// Reads one bounded authorized page strictly after `cursor` (or establishes the
/// head cursor with zero events when `cursor` is `None`).
pub async fn read_native_page(
    store: &Store,
    nats: Option<&NatsRouter>,
    authorizer: &Authorizer,
    principal: &Principal,
    source: &ResolvedNativeSource,
    cursor: Option<&str>,
    max_events: usize,
) -> Result<NativeReadPage, NativeEventError> {
    let Some(raw_cursor) = cursor else {
        let (head_cursor, seq) = head_native_cursor(store, nats, source).await?;
        return Ok(NativeReadPage {
            events: Vec::new(),
            cursor: head_cursor,
            cursor_seq: seq,
            cursor_expired: false,
            truncated: false,
            has_more: false,
            degraded_reason: None,
        });
    };
    let after_seq = decode_cursor(raw_cursor, source.cursor_kind(), &source.cursor_target())?;
    let limit = max_events.clamp(1, MAX_PAGE_LIMIT);

    match source {
        ResolvedNativeSource::Task {
            task_id, subject, ..
        } => {
            let mut tx = store
                .engine_tx()
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let rows = daimyo_store::task_events::list_after(
                &mut tx,
                task_id,
                Some(after_seq),
                (limit + 1) as i64,
            )
            .await
            .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let has_more = rows.len() > limit;
            let mut next_seq = after_seq;
            let events: Vec<NativeEventOccurrence> = rows
                .into_iter()
                .take(limit)
                .map(|r| {
                    next_seq = r.sequence;
                    NativeEventOccurrence {
                        sequence: r.sequence,
                        subject: subject.clone(),
                        event: r.event,
                    }
                })
                .collect();
            Ok(NativeReadPage {
                cursor: encode_cursor(source.cursor_kind(), &source.cursor_target(), next_seq),
                cursor_seq: next_seq,
                events,
                cursor_expired: false,
                truncated: false,
                has_more,
                degraded_reason: None,
            })
        }
        ResolvedNativeSource::Session {
            session_id,
            subject,
            ..
        } => {
            let mut tx = store
                .engine_tx()
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            daimyo_store::sessions::sync_log(&mut tx, session_id)
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let rows = daimyo_store::sessions::log_after(
                &mut tx,
                session_id,
                after_seq,
                (limit + 1) as i64,
            )
            .await
            .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            tx.commit()
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let has_more = rows.len() > limit;
            let mut next_seq = after_seq;
            let events: Vec<NativeEventOccurrence> = rows
                .into_iter()
                .take(limit)
                .map(|ce| {
                    next_seq = ce.sequence;
                    NativeEventOccurrence {
                        sequence: ce.sequence,
                        subject: subject.clone(),
                        event: ce,
                    }
                })
                .collect();
            Ok(NativeReadPage {
                cursor: encode_cursor(source.cursor_kind(), &source.cursor_target(), next_seq),
                cursor_seq: next_seq,
                events,
                cursor_expired: false,
                truncated: false,
                has_more,
                degraded_reason: None,
            })
        }
        ResolvedNativeSource::Workflow {
            org,
            subject_prefix,
            ..
        } => {
            let Some(nats) = nats else {
                return Ok(NativeReadPage {
                    events: Vec::new(),
                    cursor: encode_cursor(source.cursor_kind(), &source.cursor_target(), after_seq),
                    cursor_seq: after_seq,
                    cursor_expired: false,
                    truncated: false,
                    has_more: false,
                    degraded_reason: Some("jetstream_unavailable".into()),
                });
            };
            let filter = format!("{subject_prefix}>");
            let page = daimyo_events::read_stream_after(
                nats,
                org,
                "WORKFLOWS",
                &filter,
                u64::try_from(after_seq).unwrap_or(0),
                limit,
            )
            .await
            .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let events = page
                .events
                .into_iter()
                .map(|item| NativeEventOccurrence {
                    sequence: i64::try_from(item.sequence).unwrap_or(i64::MAX),
                    subject: item.subject,
                    event: item.event,
                })
                .collect();
            let next_seq = i64::try_from(page.last_sequence).unwrap_or(after_seq);
            let degraded_reason = page.cursor_expired.then(|| "cursor_expired".to_owned());
            Ok(NativeReadPage {
                cursor: encode_cursor(source.cursor_kind(), &source.cursor_target(), next_seq),
                cursor_seq: next_seq,
                events,
                cursor_expired: page.cursor_expired,
                truncated: page.cursor_expired,
                has_more: page.has_more,
                degraded_reason,
            })
        }
        ResolvedNativeSource::Approval {
            org,
            subject_prefix,
            assignees,
        } => {
            let Some(nats) = nats else {
                return Ok(NativeReadPage {
                    events: Vec::new(),
                    cursor: encode_cursor(source.cursor_kind(), &source.cursor_target(), after_seq),
                    cursor_seq: after_seq,
                    cursor_expired: false,
                    truncated: false,
                    has_more: false,
                    degraded_reason: Some("jetstream_unavailable".into()),
                });
            };
            let filter = format!("{subject_prefix}>");
            let page = daimyo_events::read_stream_after(
                nats,
                org,
                "WORKFLOWS",
                &filter,
                u64::try_from(after_seq).unwrap_or(0),
                limit,
            )
            .await
            .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let mut approval_ids = Vec::new();
            let mut parsed = Vec::with_capacity(page.events.len());
            for item in page.events {
                let aid = item
                    .event
                    .data
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                if let Some(ref id) = aid {
                    approval_ids.push(id.clone());
                }
                parsed.push((item.sequence, item.subject, item.event, aid));
            }
            let mut tx = store
                .engine_tx()
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let approval_rows = daimyo_store::approvals::get_many(&mut tx, &approval_ids)
                .await
                .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            drop(tx);
            let by_id: HashMap<String, ApprovalRow> = approval_rows
                .into_iter()
                .map(|r| (r.id.clone(), r))
                .collect();
            let mut events = Vec::new();
            for (seq, subj, ce, aid) in parsed {
                let Some(aid) = aid else { continue };
                let Some(row) = by_id.get(&aid) else { continue };
                if let Some(filter) = assignees
                    && !row.assignees.iter().any(|a| filter.contains(a))
                {
                    continue;
                }
                let readable = authorizer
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
                        context: AuthzContext::default(),
                    })
                    .allowed;
                if readable {
                    events.push(NativeEventOccurrence {
                        sequence: i64::try_from(seq).unwrap_or(i64::MAX),
                        subject: subj,
                        event: ce,
                    });
                }
            }
            let next_seq = i64::try_from(page.last_sequence).unwrap_or(after_seq);
            let degraded_reason = page.cursor_expired.then(|| "cursor_expired".to_owned());
            Ok(NativeReadPage {
                cursor: encode_cursor(source.cursor_kind(), &source.cursor_target(), next_seq),
                cursor_seq: next_seq,
                events,
                cursor_expired: page.cursor_expired,
                truncated: page.cursor_expired,
                has_more: page.has_more,
                degraded_reason,
            })
        }
        ResolvedNativeSource::Machine {
            org,
            host_id,
            name,
            finding_key,
            ..
        } => {
            let Some(nats) = nats else {
                return Ok(NativeReadPage {
                    events: Vec::new(),
                    cursor: encode_cursor(source.cursor_kind(), &source.cursor_target(), after_seq),
                    cursor_seq: after_seq,
                    cursor_expired: false,
                    truncated: false,
                    has_more: false,
                    degraded_reason: Some("jetstream_unavailable".into()),
                });
            };
            let page = daimyo_events::read_machines_after(
                nats,
                org,
                host_id,
                u64::try_from(after_seq).unwrap_or(0),
                limit,
            )
            .await
            .map_err(|e| NativeEventError::Unavailable(e.to_string()))?;
            let mut events = Vec::new();
            for item in page.events {
                if let Some(want_name) = name
                    && item.event.data.get("name").and_then(Value::as_str)
                        != Some(want_name.as_str())
                {
                    continue;
                }
                if let Some(want_key) = finding_key
                    && item
                        .event
                        .data
                        .pointer("/input/finding/key")
                        .and_then(Value::as_str)
                        != Some(want_key.as_str())
                    && item
                        .event
                        .data
                        .pointer("/input/key")
                        .and_then(Value::as_str)
                        != Some(want_key.as_str())
                {
                    continue;
                }
                events.push(NativeEventOccurrence {
                    sequence: i64::try_from(item.sequence).unwrap_or(i64::MAX),
                    subject: item.subject,
                    event: item.event,
                });
            }
            let next_seq = i64::try_from(page.last_sequence).unwrap_or(after_seq);
            let degraded_reason = page.cursor_expired.then(|| "cursor_expired".to_owned());
            Ok(NativeReadPage {
                cursor: encode_cursor(source.cursor_kind(), &source.cursor_target(), next_seq),
                cursor_seq: next_seq,
                events,
                cursor_expired: page.cursor_expired,
                truncated: page.cursor_expired,
                has_more: page.has_more,
                degraded_reason,
            })
        }
    }
}

/// Performs a complete, authorized reconciliation snapshot of open approvals.
///
/// Guarantees:
/// - Never treats a paginated partial result, timeout, or revoked grant as complete.
/// - Applies row-level `Action::ApprovalRead` checks BEFORE returning any row.
/// - Returns `complete = true` only when the entire open set was exhausted cleanly.
pub async fn reconcile_approvals(
    store: &Store,
    authorizer: &Authorizer,
    principal: &Principal,
    org: &OrgName,
    assignee: Option<&str>,
    max_items: usize,
    timeout: Duration,
) -> ApprovalSnapshot {
    let source = NativeEventSource {
        event: NativeEventKind::ApprovalEvents,
        task_id: None,
        session_id: None,
        workflow_run_id: None,
        swarm_id: None,
        org: Some(org.to_string()),
        assignee: assignee.map(str::to_owned),
        name: None,
        finding_key: None,
    };
    let resolved = match authorize_native_source(store, authorizer, principal, &source).await {
        Ok(r) => r,
        Err(err) => {
            return ApprovalSnapshot {
                items: Vec::new(),
                complete: false,
                truncated: false,
                degraded_reason: Some(format!("authz_failed: {err}")),
            };
        }
    };
    let ResolvedNativeSource::Approval { assignees, .. } = resolved else {
        return ApprovalSnapshot {
            items: Vec::new(),
            complete: false,
            truncated: false,
            degraded_reason: Some("unexpected_source".into()),
        };
    };

    if let Err(err) =
        daimyo_authz::admit_list(authorizer, store, principal, Action::ApprovalRead, org).await
    {
        return ApprovalSnapshot {
            items: Vec::new(),
            complete: false,
            truncated: false,
            degraded_reason: Some(format!("authz_failed: {err:?}")),
        };
    }

    let work = async {
        let mut collected = Vec::new();
        let mut cursor: Option<String> = None;
        let mut has_denied_rows = false;
        let limit = max_items.clamp(1, 5_000);
        let page_size = 200i64;
        loop {
            let mut conn = match store.engine_conn().await {
                Ok(c) => c,
                Err(e) => {
                    return ApprovalSnapshot {
                        items: collected,
                        complete: false,
                        truncated: false,
                        degraded_reason: Some(format!("store_unavailable: {e}")),
                    };
                }
            };
            let batch = match &assignees {
                Some(list) => daimyo_store::approvals::inbox(
                    &mut conn,
                    org.as_str(),
                    list,
                    false,
                    cursor.as_deref(),
                    page_size,
                )
                .await
                .map(|rows| rows.into_iter().map(|(r, _)| r).collect::<Vec<_>>()),
                None => {
                    daimyo_store::approvals::list_open(
                        &mut conn,
                        org.as_str(),
                        None,
                        cursor.as_deref(),
                        page_size,
                    )
                    .await
                }
            };
            let rows = match batch {
                Ok(r) => r,
                Err(e) => {
                    return ApprovalSnapshot {
                        items: collected,
                        complete: false,
                        truncated: false,
                        degraded_reason: Some(format!("store_read_failed: {e}")),
                    };
                }
            };
            let reached_end = (rows.len() as i64) < page_size;
            for row in rows {
                cursor = Some(row.id.clone());
                let readable = authorizer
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
                        context: AuthzContext::default(),
                    })
                    .allowed;
                if readable {
                    if collected.len() >= limit {
                        return ApprovalSnapshot {
                            items: collected,
                            complete: false,
                            truncated: true,
                            degraded_reason: Some("pagination_truncated".into()),
                        };
                    }
                    collected.push(row);
                } else {
                    // Collect all readable rows so monitors still start, while
                    // marking the snapshot incomplete so absence never resolves!
                    has_denied_rows = true;
                }
            }
            if reached_end {
                return ApprovalSnapshot {
                    items: collected,
                    complete: !has_denied_rows,
                    truncated: false,
                    degraded_reason: has_denied_rows.then(|| "approval_access_denied".into()),
                };
            }
        }
    };

    match tokio::time::timeout(timeout, work).await {
        Ok(snapshot) => snapshot,
        Err(_) => ApprovalSnapshot {
            items: Vec::new(),
            complete: false,
            truncated: false,
            degraded_reason: Some("reconcile_timeout".into()),
        },
    }
}

/// Converts a normalized `CloudEvent` (or `ApprovalRow`) into a bounded finding
/// payload suitable for `observation_findings`.
pub fn approval_finding_value(
    row: &ApprovalRow,
    _now: DateTime<Utc>,
) -> (String, Value, DateTime<Utc>) {
    let finding_key = format!("approval:{}", row.id);
    let payload = json!({
        "id": row.id,
        "kind": row.kind.as_str(),
        "state": row.state.as_str(),
        "title": row.title,
        "project": row.project,
        "stepPath": (!row.step_path.is_empty()).then_some(&row.step_path),
        "workflowRunId": (!row.workflow_run_id.is_empty()).then_some(&row.workflow_run_id),
        "taskId": row.task_id,
        "sessionId": row.session_id,
        "assignees": row.assignees,
        "decisions": row.decisions,
        "decision": row.decision,
        "expiresAt": row.expires_at,
    });
    let observed_at = row.resolved_at.unwrap_or(row.updated_at);
    (finding_key, payload, observed_at)
}

/// Builds the single canonical `daimyo.approval.v1` CloudEvent used by both
/// snapshot reconciliation and the retained JetStream stream branch so filters
/// evaluate identical payloads regardless of arrival path (R4-2).
pub fn canonical_approval_event(
    org_id: &str,
    row: &ApprovalRow,
    state_override: Option<&str>,
    stream_data: Option<&Value>,
    revision: i64,
    time: DateTime<Utc>,
) -> CloudEvent {
    let (_, mut payload, _) = approval_finding_value(row, time);
    if let Some(obj) = payload.as_object_mut() {
        if let Some(st) = state_override {
            obj.insert("state".into(), Value::String(st.to_owned()));
        }
        // Preserve stream-only tool/server/decision metadata when absent on the row.
        if let Some(extra) = stream_data.and_then(Value::as_object) {
            for k in ["tool", "server", "stepPath", "decision"] {
                if (!obj.contains_key(k) || obj.get(k).is_some_and(Value::is_null))
                    && let Some(v) = extra.get(k)
                    && !v.is_null()
                {
                    obj.insert(k.to_owned(), v.clone());
                }
            }
        }
    }
    let state_str = payload["state"].as_str().unwrap_or("open").to_owned();
    let mut ev = CloudEvent::new(
        format!("/orgs/{org_id}/approvals/{}", row.id),
        format!("approvals/{}", row.id),
        daimyo_types::events::APPROVAL_V1,
        revision,
        payload,
    );
    ev.id = format!("approval:{}:{state_str}", row.id);
    ev.time = time;
    ev
}
