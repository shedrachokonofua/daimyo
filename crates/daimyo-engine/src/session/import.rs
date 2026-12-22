//! Filing conversations that happened elsewhere as closed sessions (§11a.2).
//!
//! An import gives a person's past conversations to everything that reads
//! sessions afterwards: the dreamer, and whatever else builds memory from
//! what was said. Each entry becomes a closed session of the agent, owned by
//! the caller, with one succeeded task per turn, all archived where a lived
//! session's are. Nothing runs: no pod, no model call, no grant.

use chrono::{DateTime, Utc};
use daimyo_authz::{Action, Resource};
use daimyo_store::sessions::{ImportedTurn, NewSession};
use daimyo_store::tasks::NewTask;
use daimyo_types::events::{CloudEvent, TASK_EVENT_V1, source};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SessionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::SessionState;
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use serde_json::json;

use super::{CreateSession, Sessions};
use crate::admission;

/// Most sessions one import carries.
pub const MAX_IMPORT_SESSIONS: usize = 200;
/// Most turns one imported session carries.
pub const MAX_IMPORT_TURNS: usize = 500;
/// Most bytes of one turn's prompt or reply.
pub const MAX_IMPORT_TEXT_BYTES: usize = 256 * 1024;

/// A request to file past conversations as sessions of one agent.
#[derive(Clone, Debug)]
pub struct ImportSessions {
    /// Organization the sessions belong to.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent the conversations were with.
    pub agent: AgentName,
    /// The operation each turn is recorded under.
    pub operation: OperationName,
    /// The conversations.
    pub sessions: Vec<ImportSession>,
    /// The memory stores every imported session is recorded as having held
    /// (SPEC-0004), so a store's dreams and recall read the history too.
    pub memory: Vec<daimyo_types::memory::MemoryAttachment>,
}

/// One past conversation.
#[derive(Clone, Debug)]
pub struct ImportSession {
    /// When it started.
    pub created_at: DateTime<Utc>,
    /// When it ended; the last turn's time when absent.
    pub ended_at: Option<DateTime<Utc>>,
    /// Its turns, oldest first.
    pub turns: Vec<ImportTurn>,
}

/// One exchange of a past conversation.
#[derive(Clone, Debug)]
pub struct ImportTurn {
    /// When it was said.
    pub at: DateTime<Utc>,
    /// What the person said; empty when the turn opens with the agent.
    pub prompt: String,
    /// What the agent answered; empty when it did not.
    pub reply: String,
}

/// A session an import created.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportedSession {
    /// The new session's id.
    pub id: SessionId,
    /// When the conversation started.
    pub created_at: DateTime<Utc>,
    /// How many turns it holds.
    pub turns: usize,
}

impl Sessions {
    /// Files `req.sessions` as closed sessions owned by `principal`.
    ///
    /// Authorized as creating a session on the agent's operation is, and the
    /// owner is always the caller. The sessions and their turns are written in
    /// one transaction; their archives are written after it commits, and an
    /// archive that fails is logged, as for a lived session.
    ///
    /// # Errors
    ///
    /// `invalid-input` for a request over the bounds, a turn outside its
    /// session's times or out of order, a turn with neither prompt nor reply,
    /// or an agent that does not serve sessions; `not-found` for an unknown
    /// agent or operation; `policy-denied` when the caller may not create a
    /// session on the agent.
    pub async fn import(
        &self,
        principal: &Principal,
        req: &ImportSessions,
    ) -> Result<Vec<ImportedSession>, Problem> {
        let ended = validate(req)?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = admission::caller_context(&mut tx, principal).await;
        let create = CreateSession {
            memory: Vec::new(),
            org: req.org.clone(),
            project: req.project.clone(),
            agent: req.agent.clone(),
            operation: req.operation.clone(),
            endpoint: None,
            idle_ttl: None,
            max_lifetime: None,
            message: None,
            outcome: None,
            idempotency_key: String::new(),
            trigger: TriggerKind::Api,
            key: None,
            on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
            ..Default::default()
        };
        let revision = super::resolve(&mut tx, &create, "stable").await?;
        let compiled = super::placement_revision(&mut tx, &req.org, &req.agent, &revision).await?;
        super::require_operation(&compiled, &req.operation, &revision)?;
        let spec = super::agent_spec(&mut tx, &create).await?;
        if !spec
            .sessions
            .as_ref()
            .is_some_and(|sessions| sessions.enabled)
        {
            return Err(invalid(format!(
                "agent {} does not serve sessions",
                req.agent
            )));
        }
        let decision = super::authorize(
            &self.deps,
            principal,
            Action::SessionCreate,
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
            return Err(super::denied(decision));
        }
        crate::memory::check_external_memory(compiled.trust, !req.memory.is_empty())?;
        let attached = crate::memory::authorize_attachments(
            &self.deps,
            principal,
            &req.org,
            &req.project,
            &req.memory,
            None,
        )
        .await?;

        let (owner, _parent_session) = super::resolve_session_owner(&mut tx, principal).await?;
        let trigger = serde_json::to_value(TriggerInfo::new(TriggerKind::Api, owner.clone()))
            .map_err(unavailable)?;
        let mut imported = Vec::with_capacity(req.sessions.len());
        let mut tasks: Vec<TaskId> = Vec::new();
        for (session, ended_at) in req.sessions.iter().zip(ended) {
            let id = SessionId::generate();
            let mut turns = Vec::with_capacity(session.turns.len());
            for (index, turn) in session.turns.iter().enumerate() {
                let task = TaskId::generate();
                let answered = session
                    .turns
                    .get(index + 1)
                    .map_or(ended_at, |next| next.at);
                let mut event = CloudEvent::new(
                    source(&req.org, &req.project),
                    format!("agents/{}/tasks/{task}", req.agent),
                    TASK_EVENT_V1,
                    1,
                    json!({ "type": "text", "text": turn.reply, "turn": 1, "block": 0 }),
                );
                event.time = answered;
                turns.push(ImportedTurn {
                    task: NewTask {
                        id: task.clone(),
                        org: req.org.clone(),
                        project: req.project.clone(),
                        agent: req.agent.clone(),
                        operation: req.operation.clone(),
                        revision: revision.clone(),
                        state: TaskState::Pending,
                        input: json!({ "prompt": turn.prompt }),
                        trigger: trigger.clone(),
                        principal: owner.clone(),
                        act: None,
                        deadline: answered,
                        session_id: Some(id.to_string()),
                        files: json!([]),
                        outcome: None,
                        endpoint: None,
                        config_version: 0,
                        fingerprint: None,
                        turn: i32::try_from(index + 1).ok(),
                        parent_turn: None,
                        background_call: false,
                        model: None,
                        reasoning_effort: None,
                    },
                    at: turn.at,
                    ended_at: answered,
                    result: json!({ "text": turn.reply }),
                    event,
                });
                tasks.push(task);
            }
            daimyo_store::sessions::insert_imported(
                &mut tx,
                &NewSession {
                    id: id.clone(),
                    org: req.org.clone(),
                    project: req.project.clone(),
                    agent: req.agent.clone(),
                    revision: revision.clone(),
                    turn_operation: req.operation.clone(),
                    owner: owner.clone(),
                    state: SessionState::Closed,
                    idle_ttl_s: 0,
                    max_lifetime_s: 0,
                    expires_at: ended_at,
                },
                session.created_at,
                ended_at,
                &turns,
            )
            .await
            .map_err(unavailable)?;
            daimyo_store::sessions::set_runtime(&mut tx, &id, super::runtime_class(&compiled))
                .await
                .map_err(unavailable)?;
            crate::memory::record_attachments(
                &mut tx,
                &req.org,
                &daimyo_types::workload::Workload::Session(id.clone()),
                &attached,
            )
            .await
            .map_err(unavailable)?;
            imported.push(ImportedSession {
                id,
                created_at: session.created_at,
                turns: session.turns.len(),
            });
        }
        tx.commit().await.map_err(unavailable)?;

        for task in &tasks {
            crate::completion::archive_task(&self.deps, task).await;
        }
        for session in &imported {
            super::transcript::archive(&self.deps, &session.id).await;
        }
        Ok(imported)
    }
}

/// Checks the request's bounds and times; returns each session's end time.
fn validate(req: &ImportSessions) -> Result<Vec<DateTime<Utc>>, Problem> {
    if req.sessions.is_empty() {
        return Err(invalid("sessions is empty".to_owned()));
    }
    if req.sessions.len() > MAX_IMPORT_SESSIONS {
        return Err(invalid(format!(
            "sessions holds {} entries; an import carries at most {MAX_IMPORT_SESSIONS}",
            req.sessions.len()
        )));
    }
    let mut ended = Vec::with_capacity(req.sessions.len());
    for (number, session) in req.sessions.iter().enumerate() {
        let name = format!("sessions[{number}]");
        if session.turns.is_empty() {
            return Err(invalid(format!("{name}.turns is empty")));
        }
        if session.turns.len() > MAX_IMPORT_TURNS {
            return Err(invalid(format!(
                "{name}.turns holds {} entries; a session carries at most {MAX_IMPORT_TURNS}",
                session.turns.len()
            )));
        }
        let mut previous = session.created_at;
        for (index, turn) in session.turns.iter().enumerate() {
            let turn_name = format!("{name}.turns[{index}]");
            if turn.prompt.is_empty() && turn.reply.is_empty() {
                return Err(invalid(format!("{turn_name} has neither prompt nor reply")));
            }
            if turn.prompt.len() > MAX_IMPORT_TEXT_BYTES || turn.reply.len() > MAX_IMPORT_TEXT_BYTES
            {
                return Err(invalid(format!(
                    "{turn_name} is over {MAX_IMPORT_TEXT_BYTES} bytes of prompt or reply"
                )));
            }
            if turn.at < previous {
                return Err(invalid(format!(
                    "{turn_name}.at is before the turn or the session start that precedes it"
                )));
            }
            if session.ended_at.is_some_and(|ended_at| turn.at > ended_at) {
                return Err(invalid(format!("{turn_name}.at is after {name}.endedAt")));
            }
            previous = turn.at;
        }
        // With no end given, the session ended at its last turn.
        ended.push(session.ended_at.unwrap_or(previous));
    }
    Ok(ended)
}

fn invalid(detail: String) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn at(minute: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2023, 5, 20, 10, minute, 0).unwrap()
    }

    fn request(turns: Vec<ImportTurn>, ended_at: Option<DateTime<Utc>>) -> ImportSessions {
        ImportSessions {
            memory: Vec::new(),
            org: OrgName::new("qa").unwrap(),
            project: ProjectName::new("eval").unwrap(),
            agent: AgentName::new("keeper").unwrap(),
            operation: OperationName::new("chat").unwrap(),
            sessions: vec![ImportSession {
                created_at: at(0),
                ended_at,
                turns,
            }],
        }
    }

    fn turn(minute: u32, prompt: &str, reply: &str) -> ImportTurn {
        ImportTurn {
            at: at(minute),
            prompt: prompt.to_owned(),
            reply: reply.to_owned(),
        }
    }

    #[test]
    fn a_session_without_an_end_ends_at_its_last_turn() {
        let ended = validate(&request(
            vec![turn(1, "hi", "hello"), turn(4, "bye", "")],
            None,
        ));
        assert_eq!(ended.unwrap(), vec![at(4)]);
    }

    #[test]
    fn turns_out_of_order_or_outside_the_session_are_refused_by_name() {
        let detail = |req: ImportSessions| validate(&req).unwrap_err().detail.unwrap_or_default();
        let backwards = detail(request(vec![turn(5, "a", "b"), turn(2, "c", "d")], None));
        assert!(backwards.contains("sessions[0].turns[1].at"), "{backwards}");
        let late = detail(request(vec![turn(9, "a", "b")], Some(at(5))));
        assert!(late.contains("after sessions[0].endedAt"), "{late}");
        let empty = detail(request(vec![turn(1, "", "")], None));
        assert!(empty.contains("neither prompt nor reply"), "{empty}");
        let none = detail(request(Vec::new(), None));
        assert!(none.contains("sessions[0].turns is empty"), "{none}");
    }
}
