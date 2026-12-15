//! Dreams: the built-in dreamer's consolidation of a memory store (§11c.3).
//!
//! A dream is started against one store ([`start`]): it records a
//! `memory_dreams` row, writes the dream's input as files — the store's
//! documents plus the archived conversations of the tasks and sessions of the
//! agents that mount it — and starts one task of the built-in `dreamer` agent
//! (§11c.3), or of the agent a request names (`agent`,
//! `<project>/<agent>.<operation>`), with those files as its file input.
//!
//! When that task reaches a terminal state, the engine's completion path calls
//! [`on_terminal`], which records the dreamer's candidate version set with
//! state `candidate`. The candidate set is only a proposal: nothing touches
//! the store until [`approve`] writes the entries as new memory versions
//! (state `applied`), or [`deny`] refuses them (state `denied`).
//!
//! A dream consolidates one namespace of the store: the shared one (`""`) by
//! default, or one person's `users/<person>` when the request names a `user`
//! (§11c.3). The dream row and its candidate set record that namespace, so
//! [`approve`] writes the new versions into it and nowhere else.
#![allow(clippy::result_large_err)]

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};
use daimyo_store::agents as agent_rows;
use daimyo_store::memory as rows;
use daimyo_store::tasks;
use daimyo_types::contract::TaskContext;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, TaskId};
use daimyo_types::memory::{DreamKind, JOURNAL_DIR};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use futures::StreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tracing::warn;

use crate::admission::Admission;
use crate::deps::EngineDeps;
use crate::memory::{
    delete_in_namespace, requested_namespace, restore_in_namespace, task_context, task_mount,
    write_in_namespace_for_dream,
};
use crate::memory_index::{org_objects, read_jsonl_in, read_object_in, version_body};
use crate::memory_transcript::{asked, turn_text, without_shared_opening};
use crate::view::CreateTask;

/// Where the dream's files land under `/workspace/inputs` in the dreamer's
/// pod (§11c.2).
const INPUT_DIR: &str = "dream";

/// One dream as the API shows it (§11c.3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DreamView {
    /// The dream's id.
    pub id: String,
    /// The store it consolidates.
    pub store: String,
    /// The namespace it consolidates: empty for the store's shared namespace,
    /// `users/<person>` for one person's.
    pub namespace: String,
    /// What it does: a `dream` rewrites the namespace's documents, an
    /// `observation` appends to its journal.
    pub kind: DreamKind,
    /// `pending`, `running`, `candidate`, `applying`, `applied`, `denied`,
    /// `failed` or `canceled`.
    pub state: String,
    /// When it was started.
    pub created_at: DateTime<Utc>,
    /// The dreamer task, once started.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskId>,
    /// Whether the candidate set is applied as soon as it is recorded.
    pub auto_apply: bool,
    /// The candidate version set, once the dreamer has recorded one.
    pub candidate: Value,
    /// How many documents applying the candidate set wrote.
    pub applied: i64,
    /// Why the dream failed, when it did.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Starts a dream of `store`: the dreamer task whose candidate set is applied
/// only through [`approve`], or as soon as it is recorded when `auto_apply` is
/// set (§11c.3).
///
/// `user` names a per-user namespace the way the other memory requests do: the
/// caller's `sub`, or that person's bare name, both addressing
/// `users/<person>`. The dream then reads that namespace's documents, and only
/// the transcripts of tasks that person started and sessions that person owns.
/// Absent, the dream consolidates the shared namespace.
///
/// `since` opens the transcript window that far back; `instructions` is what
/// the requester asks the dreamer to look for. `agent` names the dreamer as
/// `<project>/<agent>.<operation>`; without it the built-in `dreamer` runs on
/// the server's `[memory] dreamerModel` (§11c.3). The caller must be permitted
/// `memory::dream` on the namespace, which this audits like every other memory
/// decision; the baseline policy keeps a per-user namespace to its person. A
/// task or session may review dreams but not start one. The dreamer task runs
/// as the caller, so admission authorizes and accounts it like any other task.
///
/// # Errors
///
/// Returns `not-found` for an unknown store, `policy-denied` when the caller
/// may not dream over the namespace, `invalid-input` for a malformed `agent`
/// or `user`, a store name that is no store name, or the built-in dreamer when
/// the server names no `[memory] dreamerModel` (`no dreamer model
/// configured`), and `unavailable` when the bucket or database cannot be read.
/// A dream whose input could not be built or whose task could not be started
/// is recorded `failed`, and the cause is returned.
#[allow(clippy::too_many_arguments)]
pub async fn start(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    user: Option<&str>,
    since: Option<ChronoDuration>,
    instructions: Option<&str>,
    auto_apply: bool,
    agent: Option<&str>,
) -> Result<DreamView, Problem> {
    start_kind(
        deps,
        principal,
        store,
        user,
        since,
        instructions,
        auto_apply,
        agent,
        DreamKind::Dream,
    )
    .await
}

/// Starts an observation of `store` (§11c.3): the built-in observer reads
/// the conversations of the namespace since `since` and answers with what
/// they add, which is appended to the namespace's journal, today's
/// `journal/<yyyy-mm-dd>.md`. It is recorded, applied and reverted as a
/// dream is ([`start`]), and is never checked for lost facts, since it
/// removes nothing.
///
/// # Errors
///
/// As [`start`]; `invalid-input` (`no observer model configured`) when the
/// server names no `[memory] observerModel`.
pub async fn observe(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    user: Option<&str>,
    since: Option<ChronoDuration>,
    auto_apply: bool,
) -> Result<DreamView, Problem> {
    start_kind(
        deps,
        principal,
        store,
        user,
        since,
        None,
        auto_apply,
        None,
        DreamKind::Observation,
    )
    .await
}

/// Starts a run of one kind: [`start`] and [`observe`].
#[allow(clippy::too_many_arguments)]
async fn start_kind(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    user: Option<&str>,
    since: Option<ChronoDuration>,
    instructions: Option<&str>,
    auto_apply: bool,
    agent: Option<&str>,
    kind: DreamKind,
) -> Result<DreamView, Problem> {
    if matches!(principal, Principal::Workload { .. }) {
        return Err(denied(
            "a task or session reviews dreams but cannot start one".to_owned(),
        ));
    }
    let org = principal.org().clone();
    let name =
        daimyo_types::memory::validate_store(store).map_err(|err| invalid(err.to_string()))?;
    let namespace = requested_namespace(user)?;
    let row = load_store(deps, &org, &name).await?;
    authorize_dream(deps, principal, &org, &row, &namespace).await?;
    let (project, agent, operation) = match (kind, agent) {
        (DreamKind::Dream, Some(spec)) => parse_dreamer(spec)?,
        (DreamKind::Dream, None) => builtin_dreamer(deps, &row)?,
        (DreamKind::Observation, _) => builtin_observer(deps, &row)?,
    };
    let agent_name = agent.as_str().to_owned();
    let store_upkeep: daimyo_types::memory::Upkeep =
        serde_json::from_value(row.upkeep.clone()).unwrap_or_default();
    let store_instructions = store_upkeep
        .instructions
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let call_instructions = instructions.map(str::trim).filter(|s| !s.is_empty());
    let effective_instructions = match (store_instructions, call_instructions) {
        (Some(store_inst), Some(call_inst)) => Some(format!("{store_inst}\n\n{call_inst}")),
        (Some(store_inst), None) => Some(store_inst.to_owned()),
        (None, Some(call_inst)) => Some(call_inst.to_owned()),
        (None, None) => None,
    };
    let id = ulid::Ulid::generate().to_string();
    let created_at = Utc::now();
    let since_at = since.map(|window| created_at - window);
    {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        rows::insert_dream(
            &mut tx,
            &rows::NewDream {
                id: id.clone(),
                org_id: org.as_str().to_owned(),
                store: name.clone(),
                project: row.project.clone(),
                namespace: namespace.clone(),
                since: since_at,
                instructions: effective_instructions.clone(),
                auto_apply,
                created_by: principal.sub(),
                kind: kind.as_str().to_owned(),
            },
        )
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
    }
    let built = dream_input(
        deps,
        &org,
        principal,
        &id,
        &row,
        &namespace,
        since_at,
        effective_instructions.as_deref(),
    )
    .await;
    let (input, files) = match built {
        Ok(built) => built,
        Err(problem) => return Err(fail(deps, &org, &id, problem).await),
    };
    let task = Admission::new(engine_arc(deps))
        .create_task(
            principal,
            &CreateTask {
                memory: Vec::new(),
                org: org.clone(),
                project,
                agent,
                operation,
                input,
                endpoint: None,
                idempotency_key: format!("dream/{id}"),
                trigger: TriggerInfo::new(TriggerKind::Api, principal.sub()),
                deadline: None,
                request_id: None,
                files,
                outcome: None,
                background: false,
                parent_tool_call_id: None,
                model: None,
                reasoning_effort: None,
                ..Default::default()
            },
        )
        .await;
    let task = match task {
        Ok(task) => task,
        Err(problem) => return Err(fail(deps, &org, &id, problem).await),
    };
    set_state(
        deps,
        &org,
        &id,
        "pending",
        "running",
        Some(&agent_name),
        Some(task.id.as_str()),
        None,
    )
    .await?;
    deps.metrics.observe_memory_dream(org.as_str(), "running");
    Ok(DreamView {
        id,
        store: name,
        namespace,
        kind,
        state: "running".to_owned(),
        created_at,
        task: Some(task.id),
        auto_apply,
        candidate: json!([]),
        applied: 0,
        error: None,
    })
}

/// Records the result of a dream's dreamer or checker task when the task
/// reaches a terminal state.
///
/// The engine's completion path calls this for every terminal task (§11.3).
/// A task no dream started returns immediately, and a repeated call does
/// nothing: only a dream still in `running` (its dreamer) or `checking` (its
/// checker) is recorded. Failures are logged, never returned: the terminal
/// transition already committed.
pub(crate) async fn on_terminal(deps: &EngineDeps, context: &TaskContext, state: TaskState) {
    if !state.is_terminal() {
        return;
    }
    let dreams = {
        let mut tx = match deps.store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                warn!(error = %err, "the memory dreams of a task could not be read");
                return;
            }
        };
        match rows::dreams_of_task(&mut tx, context.id.as_str()).await {
            Ok(dreams) => dreams,
            Err(err) => {
                warn!(
                    error = %err,
                    task = %context.id,
                    "the memory dreams of a task could not be read"
                );
                return;
            }
        }
    };
    for dream in dreams {
        let recorded = if dream.check {
            record_check(deps, &dream.org_id, &dream.id, context, state).await
        } else {
            record_result(deps, &dream.org_id, &dream.id, context, state).await
        };
        match recorded {
            Err(err) => {
                let error = problem_text(&err);
                warn!(dream = %dream.id, error, "a dream's result was not recorded");
                continue;
            }
            // A set that is still being checked is not a candidate yet, so
            // the apply is refused as a conflict and waits for the check.
            Ok(()) if dream.auto_apply && matches!(state, TaskState::Succeeded) => {
                apply_on_record(deps, &dream).await;
            }
            Ok(()) => {}
        }
        forget_input(deps, &dream, context).await;
    }
}

/// Applies a dream's candidate set as new memory versions — the approval path
/// (§11c.3). Nothing but this call turns a candidate into versions.
///
/// The candidate set is claimed first: a compare-and-set from `candidate` to
/// `applying`. Of any number of approvals of one set, only the one that makes
/// the claim applies it. Each entry then becomes one ordinary write or delete
/// under the approver's principal, so it is authorized and audited like any
/// memory change. The first entry that fails stops the apply: the dream is
/// recorded `failed` with the count of versions that landed, and the failure
/// is returned. A crash after the claim leaves the dream `applying`.
///
/// # Errors
///
/// `not-found` for an unknown dream, `conflict` when it is not in `candidate`
/// or another approval claimed it first, `policy-denied` when the caller may
/// not dream, and whatever the writes return.
pub async fn approve(
    deps: &EngineDeps,
    principal: &Principal,
    id: &str,
) -> Result<DreamView, Problem> {
    approve_inner(deps, principal, id, is_automated_upkeep(principal)).await
}

/// Whether `principal` is the engine's automated upkeep service.
pub(crate) fn is_automated_upkeep(principal: &Principal) -> bool {
    matches!(principal, Principal::Service { id, .. } if id == UPKEEP_SERVICE)
}

/// Evaluates whether an automated upkeep apply must refuse `entries` because
/// one or more entries would modify or delete a live `origin = 'user'` document.
fn check_protected_user_entries(
    entries: &[Value],
    existing: &std::collections::HashMap<String, (bool, String, Option<String>)>,
) -> Vec<String> {
    use sha2::{Digest, Sha256};

    let mut blocked = Vec::new();
    for entry in entries {
        let path = entry
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let Some((deleted, origin, current_sha)) = existing.get(path) else {
            continue;
        };
        if *deleted || origin != rows::ORIGIN_USER {
            continue;
        }
        let is_delete = entry.get("action").and_then(Value::as_str) != Some("write");
        if is_delete {
            blocked.push(path.to_owned());
            continue;
        }
        let content = entry
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let new_sha = hex::encode(Sha256::digest(content.as_bytes()));
        if current_sha.as_deref() != Some(new_sha.as_str()) {
            blocked.push(path.to_owned());
        }
    }
    blocked
}

async fn approve_inner(
    deps: &EngineDeps,
    principal: &Principal,
    id: &str,
    automated: bool,
) -> Result<DreamView, Problem> {
    let org = principal.org().clone();
    let mut dream = load_dream(deps, &org, id).await?;
    if dream.state != "candidate" {
        return Err(conflict(id, &dream.state));
    }
    let store = load_store(deps, &org, &dream.store).await?;
    authorize_dream(deps, principal, &org, &store, &dream.namespace).await?;
    let entries = candidate_entries(&dream.candidate).map_err(invalid)?;
    if automated {
        let mut existing = std::collections::HashMap::new();
        {
            let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
            for entry in &entries {
                if let Some(path) = entry.get("path").and_then(Value::as_str)
                    && let Some(doc) = rows::get_document(
                        &mut tx,
                        org.as_str(),
                        &dream.store,
                        &dream.namespace,
                        path,
                    )
                    .await
                    .map_err(unavailable)?
                {
                    existing.insert(path.to_owned(), (doc.deleted, doc.origin, doc.sha256));
                }
            }
        }
        let blocked = check_protected_user_entries(&entries, &existing);
        if !blocked.is_empty() {
            return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
                "automated upkeep cannot overwrite or delete user-owned memory documents ({}); \
                 the dream remains in candidate state awaiting human approval",
                blocked.join(", ")
            )));
        }
    }
    let claimed = move_state(deps, &org, id, "candidate", "applying", None, None, None).await?;
    if !claimed {
        return Err(conflict(id, "already claimed by another approval"));
    }
    // What this apply writes, after what an interrupted one already wrote.
    let mut written = recorded_versions(deps, &org, id).await?;
    let mut applied = 0i64;
    for entry in &entries {
        let path = entry
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let before = live_version(deps, &org, &dream.store, &dream.namespace, path).await?;
        let done = match entry.get("action").and_then(Value::as_str) {
            Some("write") => {
                let content = entry
                    .get("content")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                write_in_namespace_for_dream(
                    deps,
                    principal,
                    &dream.store,
                    path,
                    content.as_bytes(),
                    &dream.namespace,
                    None,
                )
                .await
                .map(|_| ())
            }
            _ => delete_entry(deps, principal, &dream.store, &dream.namespace, path).await,
        };
        match done {
            Ok(()) => {
                applied += 1;
                let after = live_version(deps, &org, &dream.store, &dream.namespace, path).await?;
                // An entry that changed nothing wrote no version: nothing to undo.
                if let Some(after) = after.filter(|after| Some(*after) != before) {
                    written.push(json!({ "path": path, "before": before, "after": after }));
                    record_versions(deps, &org, id, &written).await?;
                }
            }
            Err(problem) => {
                let error = format!(
                    "applying candidate {path} failed: {}",
                    problem_text(&problem)
                );
                if let Err(err) =
                    set_applied(deps, &org, id, "applying", "failed", applied, Some(&error)).await
                {
                    let error = problem_text(&err);
                    warn!(
                        dream = id,
                        error, "a dream's apply failure was not recorded"
                    );
                }
                deps.metrics.observe_memory_dream(org.as_str(), "failed");
                return Err(problem);
            }
        }
    }
    set_applied(deps, &org, id, "applying", "applied", applied, None).await?;
    deps.metrics.observe_memory_dream(org.as_str(), "applied");
    dream.state = "applied".to_owned();
    dream.applied = applied;
    Ok(view_of(&dream))
}

/// Undoes what applying a dream wrote, as one (§11c.3).
///
/// Each document the apply wrote goes back to the version it had before: the
/// version is restored as a new one, and a document the dream created is
/// deleted. A document that changed again after the apply is left as it is,
/// because someone or something wrote it since, and the dream's `error` names
/// it. Every step is an ordinary restore or delete under the caller's
/// principal. The dream ends `reverted`; a dream that stopped half applied
/// (`failed`) is undone the same way.
///
/// # Errors
///
/// `not-found` for an unknown dream, `conflict` when it is not `applied` or
/// `failed` or another revert claimed it, `policy-denied` when the caller may
/// not dream, and whatever a restore or delete returns (the dream is then
/// `failed`).
pub async fn revert(
    deps: &EngineDeps,
    principal: &Principal,
    id: &str,
) -> Result<DreamView, Problem> {
    let org = principal.org().clone();
    let mut dream = load_dream(deps, &org, id).await?;
    if dream.state != "applied" && dream.state != "failed" {
        return Err(conflict(id, &dream.state));
    }
    let store = load_store(deps, &org, &dream.store).await?;
    authorize_dream(deps, principal, &org, &store, &dream.namespace).await?;
    let written = recorded_versions(deps, &org, id).await?;
    // A dream that failed before it wrote anything has nothing to undo.
    if dream.state == "failed" && written.is_empty() {
        return Err(conflict(id, &dream.state));
    }
    let claimed = move_state(deps, &org, id, &dream.state, "reverting", None, None, None).await?;
    if !claimed {
        return Err(conflict(id, "already claimed by another revert"));
    }
    let mut kept: Vec<&str> = Vec::new();
    for entry in written.iter().rev() {
        let path = entry
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let after = entry.get("after").and_then(Value::as_i64);
        if live_version(deps, &org, &dream.store, &dream.namespace, path).await? != after {
            kept.push(path);
            continue;
        }
        let undone = match entry.get("before").and_then(Value::as_i64) {
            Some(before) => restore_in_namespace(
                deps,
                principal,
                &dream.store,
                path,
                before,
                &dream.namespace,
                None,
            )
            .await
            .map(|_| ()),
            None => delete_entry(deps, principal, &dream.store, &dream.namespace, path).await,
        };
        if let Err(problem) = undone {
            let error = format!("reverting {path} failed: {}", problem_text(&problem));
            if let Err(err) = set_state(
                deps,
                &org,
                id,
                "reverting",
                "failed",
                None,
                None,
                Some(&error),
            )
            .await
            {
                let error = problem_text(&err);
                warn!(
                    dream = id,
                    error, "a dream's revert failure was not recorded"
                );
            }
            return Err(problem);
        }
    }
    let note = (!kept.is_empty()).then(|| {
        format!(
            "left as they are, changed since the dream was applied: {}",
            kept.join(", ")
        )
    });
    set_state(
        deps,
        &org,
        id,
        "reverting",
        "reverted",
        None,
        None,
        note.as_deref(),
    )
    .await?;
    deps.metrics.observe_memory_dream(org.as_str(), "reverted");
    dream.state = "reverted".to_owned();
    dream.error = note;
    Ok(view_of(&dream))
}

/// The current version number of a document, live or deleted; `None` when the
/// namespace never held it.
async fn live_version(
    deps: &EngineDeps,
    org: &OrgName,
    store: &str,
    namespace: &str,
    path: &str,
) -> Result<Option<i64>, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let document = rows::get_document(&mut tx, org.as_str(), store, namespace, path)
        .await
        .map_err(unavailable)?;
    Ok(document.map(|document| document.current_version))
}

/// What applying the dream wrote so far: `[{path, before, after}]`.
async fn recorded_versions(
    deps: &EngineDeps,
    org: &OrgName,
    id: &str,
) -> Result<Vec<Value>, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let versions = rows::dream_versions(&mut tx, org.as_str(), id)
        .await
        .map_err(unavailable)?;
    Ok(versions.as_array().cloned().unwrap_or_default())
}

/// Records what applying the dream wrote so far.
async fn record_versions(
    deps: &EngineDeps,
    org: &OrgName,
    id: &str,
    written: &[Value],
) -> Result<(), Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    rows::set_dream_versions(&mut tx, org.as_str(), id, &Value::Array(written.to_vec()))
        .await
        .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)
}

/// Denies a dream's candidate set: it is never applied (§11c.3).
///
/// # Errors
///
/// `not-found` for an unknown dream, `conflict` when it is not in
/// `candidate`, `policy-denied` when the caller may not dream.
pub async fn deny(
    deps: &EngineDeps,
    principal: &Principal,
    id: &str,
) -> Result<DreamView, Problem> {
    let org = principal.org().clone();
    let mut dream = load_dream(deps, &org, id).await?;
    if dream.state != "candidate" {
        return Err(conflict(id, &dream.state));
    }
    let store = load_store(deps, &org, &dream.store).await?;
    authorize_dream(deps, principal, &org, &store, &dream.namespace).await?;
    set_state(deps, &org, id, "candidate", "denied", None, None, None).await?;
    deps.metrics.observe_memory_dream(org.as_str(), "denied");
    dream.state = "denied".to_owned();
    Ok(view_of(&dream))
}

/// Reads one dream, its candidate set included, so a reviewer can see what an
/// approval would write. The candidate set is the store's content, so reading
/// it needs the `memory::dream` permission that approving it does.
///
/// # Errors
///
/// `not-found` for an unknown dream or store, `policy-denied` when the caller
/// may not dream.
pub async fn read(
    deps: &EngineDeps,
    principal: &Principal,
    id: &str,
) -> Result<DreamView, Problem> {
    let org = principal.org().clone();
    let dream = load_dream(deps, &org, id).await?;
    let store = load_store(deps, &org, &dream.store).await?;
    authorize_dream(deps, principal, &org, &store, &dream.namespace).await?;
    Ok(view_of(&dream))
}

/// Most dreams [`list`] answers.
pub const MAX_LISTED_DREAMS: usize = 50;

/// Lists the newest runs of one `kind` over one namespace of `store`, newest
/// first: the shared namespace, or one person's when `user` is given as
/// [`start`] takes it. At most `limit` (capped at [`MAX_LISTED_DREAMS`]) are
/// answered, each without its candidate set; [`read`] gives that. A scheduler
/// uses it to see whether a namespace was already dreamed and which dream
/// awaits review.
///
/// # Errors
///
/// `not-found` for an unknown store, `policy-denied` when the caller may not
/// dream over the namespace, `invalid-input` for a malformed store or `user`.
pub async fn list(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    user: Option<&str>,
    kind: DreamKind,
    limit: usize,
) -> Result<Vec<DreamView>, Problem> {
    let org = principal.org().clone();
    let name =
        daimyo_types::memory::validate_store(store).map_err(|err| invalid(err.to_string()))?;
    let namespace = requested_namespace(user)?;
    let row = load_store(deps, &org, &name).await?;
    authorize_dream(deps, principal, &org, &row, &namespace).await?;
    let limit = limit.clamp(1, MAX_LISTED_DREAMS);
    let mut found = Vec::new();
    let mut cursor: Option<String> = None;
    // The store's dreams of every namespace share one list: page through it
    // until this namespace has `limit` or the list ends, a bounded number of
    // pages so a store with many namespaces cannot hold the request.
    for _ in 0..10 {
        let page = {
            let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
            rows::list_dreams(
                &mut tx,
                org.as_str(),
                &name,
                kind.as_str(),
                cursor.as_deref(),
                200,
            )
            .await
            .map_err(unavailable)?
        };
        let last = page.last().map(|dream| dream.id.clone());
        let full = page.len() == 200;
        for dream in page {
            if dream.namespace == namespace && found.len() < limit {
                let mut view = view_of(&dream);
                view.candidate = Value::Null;
                found.push(view);
            }
        }
        if found.len() >= limit || !full {
            break;
        }
        cursor = last;
    }
    Ok(found)
}

/// How long a dream may stay in `applying` or in `pending` before the sweep
/// treats its apply or its start as dead. An apply writes a handful of
/// entries and a start a person's conversations, so a live one finishes far
/// sooner.
fn stale_after() -> ChronoDuration {
    ChronoDuration::minutes(15)
}

/// Deletes one candidate path as an ordinary delete under the approver, unless
/// the document is already absent or deleted. A re-run of an interrupted apply
/// must not record a second tombstone (§11c.3).
async fn delete_entry(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    namespace: &str,
    path: &str,
) -> Result<(), Problem> {
    let org = principal.org().clone();
    let live = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        rows::get_document(&mut tx, org.as_str(), store, namespace, path)
            .await
            .map_err(unavailable)?
    };
    match live {
        Some(doc) if !doc.deleted => {
            delete_in_namespace(deps, principal, store, path, namespace, None)
                .await
                .map(|_| ())
        }
        _ => Ok(()),
    }
}

/// Settles the dreams a crashed apply left in `applying` (§11c.3).
///
/// Each one that is still stale is moved back to `candidate` by compare-and-set,
/// so an apply that finished meanwhile is not touched. A dream started with
/// `auto_apply` is then applied again as its requester. The apply is safe to
/// repeat: an unchanged write records nothing and an absent delete is skipped,
/// so a re-run finishes only what was missing. Returns how many it moved.
pub(crate) async fn reconcile_applying(deps: &EngineDeps) -> u64 {
    let before = Utc::now() - stale_after();
    let stale = {
        let mut tx = match deps.store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                warn!(error = %err, "the stale memory applies could not be read");
                return 0;
            }
        };
        match rows::list_stale(&mut tx, "applying", before, 20).await {
            Ok(stale) => stale,
            Err(err) => {
                warn!(error = %err, "the stale memory applies could not be listed");
                return 0;
            }
        }
    };
    let mut moved = 0;
    for dream in stale {
        let Ok(org) = OrgName::new(dream.org_id.as_str()) else {
            continue;
        };
        let message = "the apply was interrupted; the candidate set awaits approval";
        match move_state(
            deps,
            &org,
            &dream.id,
            "applying",
            "candidate",
            None,
            None,
            Some(message),
        )
        .await
        {
            Ok(true) => {
                moved += 1;
                if dream.auto_apply {
                    let task = rows::DreamTask {
                        org_id: dream.org_id.clone(),
                        id: dream.id.clone(),
                        auto_apply: true,
                        created_by: dream.created_by.clone(),
                        kind: dream.kind.clone(),
                        check: false,
                    };
                    apply_on_record(deps, &task).await;
                }
            }
            Ok(false) => {}
            Err(err) => {
                let error = problem_text(&err);
                warn!(dream = %dream.id, error, "a stale memory apply was not settled");
            }
        }
    }
    moved
}

/// Fails the dreams and observations a start left in `pending` (§11c.3).
///
/// A start writes the row, gathers the files and admits the task. When the
/// request that asked for it is dropped in between (its caller gave up
/// waiting, or the server was stopped) nothing moves the row on, and a
/// namespace with an open run is neither dreamed nor observed for two days.
/// Such a row is recorded `failed` by compare-and-set, so a start that got
/// there meanwhile is not touched, and upkeep tries the namespace again as
/// after any failure. Returns how many it failed.
///
/// Seen 2026-11-24: two starts of an eval run outlasted the harness's 120
/// seconds and their rows were still `pending` four hours later.
pub(crate) async fn reconcile_pending(deps: &EngineDeps) -> u64 {
    let before = Utc::now() - stale_after();
    let stale = {
        let mut tx = match deps.store.engine_tx().await {
            Ok(tx) => tx,
            Err(err) => {
                warn!(error = %err, "the stale memory starts could not be read");
                return 0;
            }
        };
        match rows::list_stale(&mut tx, "pending", before, 20).await {
            Ok(stale) => stale,
            Err(err) => {
                warn!(error = %err, "the stale memory starts could not be listed");
                return 0;
            }
        }
    };
    let mut failed = 0;
    for dream in stale {
        let Ok(org) = OrgName::new(dream.org_id.as_str()) else {
            continue;
        };
        let message = "the start was interrupted before its task was admitted";
        match move_state(
            deps,
            &org,
            &dream.id,
            "pending",
            "failed",
            None,
            None,
            Some(message),
        )
        .await
        {
            Ok(true) => {
                failed += 1;
                deps.metrics.observe_memory_dream(org.as_str(), "failed");
            }
            Ok(false) => {}
            Err(err) => {
                let error = problem_text(&err);
                warn!(dream = %dream.id, error, "a stale memory start was not failed");
            }
        }
    }
    failed
}

/// The principal the upkeep loop dreams a store's shared namespace as
/// (§11c.3). The baseline lets a service dream and write the shared
/// namespace and no person's.
pub(crate) const UPKEEP_SERVICE: &str = "service:memory-upkeep";

/// Applies a candidate set of a dream started with `auto_apply`, as the
/// requester who started it (§11c.3).
///
/// A `user:` requester is re-authorized as a user principal with no group
/// claims, because the engine does not keep the requester's groups. A grant
/// that comes from a group therefore refuses, and the candidate set stays
/// recorded for an approval. The upkeep loop's own dream of a shared
/// namespace is applied as [`UPKEEP_SERVICE`]. Any other requester's waits
/// for an approval. Refusals are logged and never change how the dreamer
/// task ended.
async fn apply_on_record(deps: &EngineDeps, dream: &rows::DreamTask) {
    let Ok(org) = OrgName::new(dream.org_id.as_str()) else {
        return;
    };
    let principal = match dream.created_by.strip_prefix("user:") {
        Some(user) => Principal::User {
            org,
            id: user.to_owned(),
            groups: Vec::new(),
        },
        None if dream.created_by == UPKEEP_SERVICE => Principal::Service {
            org,
            id: UPKEEP_SERVICE.to_owned(),
        },
        None => {
            warn!(
                dream = %dream.id,
                requester = %dream.created_by,
                "an auto-applied dream waits for an approval: its requester is not a user"
            );
            return;
        }
    };
    match approve_inner(deps, &principal, &dream.id, true).await {
        Err(problem) if !matches!(problem.kind, ProblemKind::Conflict) => {
            let error = problem_text(&problem);
            warn!(dream = %dream.id, error, "an auto-applied dream was not applied; it waits for an approval");
        }
        _ => {}
    }
}

/// The document the lines a check found lost are kept in (§11c.3).
const KEPT_PATH: &str = "kept.md";

/// The head of [`KEPT_PATH`] when a dream creates it.
const KEPT_HEAD: &str = "# Kept\n\nLines a consolidation of this memory left out, kept here as they were. File each where it belongs and remove it from here.\n";

/// Starts the check of a dream's candidate set (§11c.3): one task of the
/// built-in checker, given the documents and conversations the dreamer read
/// and the proposed set as files.
///
/// The proposed bodies are written beside the dream's input, under
/// `proposed/`, and the index as `check.json`. The task runs as whoever
/// started the dream, with no group claims, as an auto-applied set is
/// applied.
async fn start_check(
    deps: &EngineDeps,
    dream: &rows::DreamRow,
    context: &TaskContext,
    candidates: &[Value],
) -> Result<(), Problem> {
    let org = OrgName::new(&dream.org_id).map_err(|err| invalid(err.to_string()))?;
    let prefix = input_prefix_of(deps, context)
        .await?
        .ok_or_else(|| invalid("the dreamer task has no file input to check against".to_owned()))?;
    let index = read_object_in(deps, &org, &format!("{prefix}index.json"))
        .await?
        .and_then(|body| serde_json::from_slice::<Value>(&body).ok())
        .ok_or_else(|| invalid("the dream's input index is gone".to_owned()))?;
    let (_, objects) = org_objects(deps, &org).await?;
    let mut proposed = Vec::with_capacity(candidates.len());
    for entry in candidates {
        let path = entry
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let mut item = Map::new();
        item.insert("path".to_owned(), json!(path));
        item.insert("action".to_owned(), entry["action"].clone());
        if let Some(content) = entry.get("content").and_then(Value::as_str) {
            let file = format!("proposed/{path}");
            put_input(
                &objects,
                format!("{prefix}{file}"),
                content.to_owned().into(),
            )
            .await?;
            item.insert("file".to_owned(), json!(file));
        }
        proposed.push(Value::Object(item));
    }
    let documents: Vec<Value> = index["documents"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|document| {
            json!({
                "path": document["path"],
                "file": document["file"],
                "origin": document.get("origin").and_then(Value::as_str).unwrap_or(rows::ORIGIN_DERIVED),
            })
        })
        .collect();
    let mut input_map = Map::new();
    input_map.insert("store".to_owned(), json!(dream.store));
    input_map.insert("project".to_owned(), json!(dream.project));
    input_map.insert(
        "dir".to_owned(),
        json!(format!("/workspace/inputs/{INPUT_DIR}")),
    );
    input_map.insert("documents".to_owned(), json!(documents));
    input_map.insert("proposed".to_owned(), json!(proposed));
    input_map.insert("conversations".to_owned(), index["conversations"].clone());
    if let Some(instructions) = dream.instructions.as_deref().filter(|s| !s.is_empty()) {
        input_map.insert("instructions".to_owned(), json!(instructions));
    }
    let input = Value::Object(input_map);
    put_input(
        &objects,
        format!("{prefix}check.json"),
        serde_json::to_vec_pretty(&input)
            .expect("a JSON value serializes")
            .into(),
    )
    .await?;
    let principal = match dream.created_by.strip_prefix("user:") {
        Some(user) => Principal::User {
            org: org.clone(),
            id: user.to_owned(),
            groups: Vec::new(),
        },
        None => Principal::Service {
            org: org.clone(),
            id: dream.created_by.clone(),
        },
    };
    let task = Admission::new(engine_arc(deps))
        .create_task(
            &principal,
            &CreateTask {
                memory: Vec::new(),
                org: org.clone(),
                project: ProjectName::new(&dream.project)
                    .map_err(|err| invalid(err.to_string()))?,
                agent: AgentName::new(daimyo_config::CHECKER_AGENT)
                    .expect("the checker name is a valid agent name"),
                operation: OperationName::new(daimyo_config::CHECKER_OPERATION)
                    .expect("check is a valid operation name"),
                input,
                endpoint: None,
                idempotency_key: format!("dream-check/{}", dream.id),
                trigger: TriggerInfo::new(TriggerKind::Api, principal.sub()),
                deadline: None,
                request_id: None,
                files: vec![daimyo_types::files::FileInput {
                    prefix: Some(prefix),
                    path: INPUT_DIR.to_owned(),
                    ..Default::default()
                }],
                outcome: None,
                background: false,
                parent_tool_call_id: None,
                model: None,
                reasoning_effort: None,
                ..Default::default()
            },
        )
        .await?;
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    rows::set_dream_check_task(&mut tx, &dream.org_id, &dream.id, task.id.as_str())
        .await
        .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;
    Ok(())
}

/// The prefix of the dream input a task was given as its file input, when it
/// has one.
async fn input_prefix_of(
    deps: &EngineDeps,
    context: &TaskContext,
) -> Result<Option<String>, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let task = tasks::get(&mut tx, &context.id)
        .await
        .map_err(unavailable)?;
    Ok(task.and_then(|task| {
        task.files
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|file| file.get("prefix").and_then(Value::as_str))
            .find(|prefix| prefix.contains("/dreams/"))
            .map(str::to_owned)
    }))
}

/// Records one dream's check from its checker task's terminal state
/// (§11c.3).
///
/// A check that finds nothing lost makes the candidate set a `candidate`. One
/// that finds lost facts adds the lines they are on to the candidate set, in
/// [`KEPT_PATH`], and then does the same: a consolidation is never applied
/// with a fact the check saw missing, and never held back by one. A check
/// that did not finish, or says it could not check, fails the dream, so no
/// set is applied unchecked.
async fn record_check(
    deps: &EngineDeps,
    org: &str,
    id: &str,
    context: &TaskContext,
    state: TaskState,
) -> Result<(), Problem> {
    let (dream, result, reason) = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let dream = rows::get_dream(&mut tx, org, id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("memory dream {id} not found"))
            })?;
        let task = tasks::get(&mut tx, &context.id)
            .await
            .map_err(unavailable)?;
        let reason = task.as_ref().and_then(|task| task.failure_reason);
        (dream, task.and_then(|task| task.result), reason)
    };
    if dream.state != "checking" {
        // Already recorded: the hook is safe to call repeatedly.
        return Ok(());
    }
    let checked = match state {
        TaskState::Succeeded => result
            .as_ref()
            .map(|result| Ok((lost_of(result)?, ledger_of(result)?)))
            .unwrap_or_else(|| Err("the check returned no result".to_owned())),
        TaskState::Canceled => {
            let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
            rows::set_dream_state(&mut tx, org, id, "checking", "canceled", None, None, None)
                .await
                .map_err(unavailable)?;
            tx.commit().await.map_err(unavailable)?;
            deps.metrics.observe_memory_dream(org, "canceled");
            return Ok(());
        }
        _ => Err(format!(
            "the check ended {state:?}{}",
            reason
                .map(|reason| format!(": {reason}"))
                .unwrap_or_default()
        )),
    };
    let (mut lost, ledger) = match checked {
        Ok(checked) => checked,
        Err(error) => {
            let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
            rows::set_dream_state(
                &mut tx,
                org,
                id,
                "checking",
                "failed",
                None,
                None,
                Some(&error),
            )
            .await
            .map_err(unavailable)?;
            tx.commit().await.map_err(unavailable)?;
            deps.metrics.observe_memory_dream(org, "failed");
            return Ok(());
        }
    };
    let mut candidates = candidate_entries(&dream.candidate).map_err(invalid)?;
    let org_name = OrgName::new(org).map_err(|err| invalid(err.to_string()))?;
    let prefix = input_prefix_of(deps, context).await?.unwrap_or_default();
    // The documents as they were when the dreamer read them, by path.
    let mut bodies: std::collections::BTreeMap<String, Option<String>> =
        std::collections::BTreeMap::new();
    // Every line of a document the set rewrites or deletes that neither the
    // ledger nor the set itself vouches for is kept like one the check
    // named: a line the checker skipped is never lost by being skipped.
    let written: std::collections::BTreeSet<&str> = candidates
        .iter()
        .filter_map(|entry| entry.get("content").and_then(Value::as_str))
        .flat_map(str::lines)
        .map(str::trim)
        .collect();
    for entry in &candidates {
        let Some(path) = entry.get("path").and_then(Value::as_str) else {
            continue;
        };
        let body = old_body(deps, &org_name, &prefix, path, &mut bodies).await?;
        let Some(body) = body else {
            continue;
        };
        for line in unvouched(&ledger, &written, path, &body) {
            if !lost
                .iter()
                .any(|named| named.path == path && named.line == Some(line))
            {
                lost.push(Lost {
                    path: path.to_owned(),
                    line: Some(line),
                    fact: String::new(),
                });
            }
        }
    }
    if !lost.is_empty() {
        let mut kept: Vec<(String, String)> = Vec::new();
        for entry in &lost {
            let body = old_body(deps, &org_name, &prefix, &entry.path, &mut bodies).await?;
            kept.push((entry.path.clone(), kept_line(body.as_deref(), entry)));
        }
        let current = old_body(deps, &org_name, &prefix, KEPT_PATH, &mut bodies).await?;
        keep_lines(&mut candidates, current.as_deref(), &kept, Utc::now());
    }
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let moved = rows::set_dream_state(&mut tx, org, id, "checking", "candidate", None, None, None)
        .await
        .map_err(unavailable)?;
    if moved && !lost.is_empty() {
        rows::set_dream_candidate(
            &mut tx,
            org,
            id,
            &Value::Array(candidates),
            None,
            "candidate",
        )
        .await
        .map_err(unavailable)?;
    }
    tx.commit().await.map_err(unavailable)?;
    deps.metrics.observe_memory_dream(org, "candidate");
    Ok(())
}

/// The body of the document at `path` as the dream's input holds it, read
/// once into `bodies`; `None` when the store had no such document.
async fn old_body(
    deps: &EngineDeps,
    org: &OrgName,
    prefix: &str,
    path: &str,
    bodies: &mut std::collections::BTreeMap<String, Option<String>>,
) -> Result<Option<String>, Problem> {
    if let Some(body) = bodies.get(path) {
        return Ok(body.clone());
    }
    let key = format!("{prefix}documents/{path}");
    let body = read_object_in(deps, org, &key)
        .await?
        .map(|body| String::from_utf8_lossy(&body).into_owned());
    bodies.insert(path.to_owned(), body.clone());
    Ok(body)
}

/// What a check's ledger says of one line of a document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// Everything the line says stands in the set after the change.
    Held,
    /// Something it says is nowhere in that set.
    Lost,
    /// It says nothing that is a fact.
    Nothing,
}

/// A checker's ledger: its verdict on each line it read, by the document's
/// path and the line's number from 1.
type Ledger = std::collections::BTreeMap<(String, usize), Verdict>;

/// The ledger of a checker result (§11c.3): one row a line,
/// `<path>:<line>: held|lost|none …`. A row that does not read is skipped,
/// and so is a line with no row: both are kept, which is the safe reading. A
/// result with no ledger at all is an error: the check did not go line by
/// line, so nothing vouches for its answer.
fn ledger_of(result: &Value) -> Result<Ledger, String> {
    let text = result
        .get("ledger")
        .and_then(Value::as_str)
        .ok_or_else(|| "the check result has no ledger".to_owned())?;
    let mut ledger = Ledger::new();
    for row in text.lines() {
        let Some((head, verdict)) = row.trim().split_once(": ") else {
            continue;
        };
        let Some((path, line)) = head.rsplit_once(':') else {
            continue;
        };
        let Ok(line) = line.trim().parse::<usize>() else {
            continue;
        };
        let verdict = match verdict.split_whitespace().next() {
            Some("held") => Verdict::Held,
            Some("lost") => Verdict::Lost,
            Some("none") => Verdict::Nothing,
            _ => continue,
        };
        // Two rows for one line: the one that keeps it wins.
        let row = ledger
            .entry((path.trim().to_owned(), line))
            .or_insert(verdict);
        if verdict == Verdict::Lost {
            *row = Verdict::Lost;
        }
    }
    Ok(ledger)
}

/// The numbers of the lines of one rewritten or deleted document, as it was,
/// that nothing vouches for: those the ledger calls lost and those it has no
/// row for. A line that stands word for word in `written`, the lines of the
/// bodies the set writes, is held whatever the ledger says. A blank line, a
/// heading and a line with no letter or digit state no fact and need no
/// row; nor do the lines every `kept.md` and every journal starts with.
fn unvouched(
    ledger: &Ledger,
    written: &std::collections::BTreeSet<&str>,
    path: &str,
    body: &str,
) -> Vec<usize> {
    let mut lines = Vec::new();
    for (index, text) in body.lines().enumerate() {
        let line = index + 1;
        let text = text.trim();
        if text.starts_with('#') || !text.chars().any(char::is_alphanumeric) {
            continue;
        }
        if path == KEPT_PATH && KEPT_HEAD.lines().any(|head| head.trim() == text) {
            continue;
        }
        if path.starts_with(JOURNAL_DIR) && text.starts_with(JOURNAL_NOTE) {
            continue;
        }
        if written.contains(text) {
            continue;
        }
        match ledger.get(&(path.to_owned(), line)) {
            Some(Verdict::Held | Verdict::Nothing) => {}
            Some(Verdict::Lost) | None => lines.push(line),
        }
    }
    lines
}

/// One fact a check found lost: the current document it is in, the line it
/// is on when the check named one, and the fact as the check worded it.
#[derive(Debug, PartialEq, Eq)]
struct Lost {
    path: String,
    line: Option<usize>,
    fact: String,
}

/// The lost facts of a checker result (§11c.3). A checker that could not do
/// the work says so in `error`, which is an error here too: an empty list
/// means it looked and found nothing lost.
fn lost_of(result: &Value) -> Result<Vec<Lost>, String> {
    if let Some(error) = result.get("error").and_then(Value::as_str)
        && !error.trim().is_empty()
    {
        return Err(format!("the check could not be done: {error}"));
    }
    let entries = result
        .get("lost")
        .and_then(Value::as_array)
        .ok_or_else(|| "the check result has no list of lost facts".to_owned())?;
    Ok(entries
        .iter()
        .filter_map(|entry| {
            let path = entry.get("path").and_then(Value::as_str)?;
            let fact = entry
                .get("fact")
                .and_then(Value::as_str)
                .unwrap_or_default();
            Some(Lost {
                path: path.to_owned(),
                line: entry
                    .get("line")
                    .and_then(Value::as_u64)
                    .map(|line| line as usize),
                fact: fact.trim().to_owned(),
            })
        })
        .collect())
}

/// What is kept for one lost fact: the line of the old document it is on, as
/// it stands there, or the fact as the check worded it when the check named
/// no line that the document has.
fn kept_line(body: Option<&str>, lost: &Lost) -> String {
    let line = lost
        .line
        .and_then(|number| number.checked_sub(1))
        .and_then(|index| body?.lines().nth(index))
        .map(str::trim)
        .filter(|line| !line.is_empty());
    match line {
        Some(line) => line.trim_start_matches(['-', '*']).trim_start().to_owned(),
        None => format!("{} (as the check worded it)", lost.fact),
    }
}

/// Adds the kept lines to a candidate set as its write of [`KEPT_PATH`]:
/// appended to the body the set already proposes for it, else to `current`,
/// the document as it is, else to a new document. A set that deletes the
/// document has filed what was in it, so the lines start a new one. Lines are
/// grouped by the document they came from under a dated heading, each line
/// once.
fn keep_lines(
    candidates: &mut Vec<Value>,
    current: Option<&str>,
    kept: &[(String, String)],
    now: DateTime<Utc>,
) {
    let position = candidates
        .iter()
        .position(|entry| entry.get("path").and_then(Value::as_str) == Some(KEPT_PATH));
    let base = match position.map(|position| &candidates[position]) {
        Some(entry) => entry.get("content").and_then(Value::as_str),
        None => current,
    };
    let mut body = base.unwrap_or(KEPT_HEAD).trim_end().to_owned();
    let day = now.format("%Y-%m-%d");
    let mut sources: Vec<&str> = Vec::new();
    for (path, _) in kept {
        if !sources.contains(&path.as_str()) {
            sources.push(path);
        }
    }
    let mut added = 0usize;
    for source in sources {
        let mut lines: Vec<&str> = Vec::new();
        for (path, line) in kept {
            if path == source && !lines.contains(&line.as_str()) && !body.contains(line.as_str()) {
                lines.push(line);
            }
        }
        if lines.is_empty() {
            continue;
        }
        body.push_str(&format!("\n\n## From {source}, kept {day}"));
        for line in lines {
            body.push_str(&format!("\n- {line}"));
            added += 1;
        }
    }
    if added == 0 {
        return;
    }
    let body = format!("{}\n", body.trim_end());
    let entry = json!({
        "path": KEPT_PATH,
        "action": "write",
        "sizeBytes": body.len(),
        "content": body,
        "note": format!(
            "{added} {} the consolidation left out, kept as they were.",
            if added == 1 { "line" } else { "lines" }
        ),
    });
    match position {
        Some(position) => candidates[position] = entry,
        None => candidates.push(entry),
    }
}

/// The kinds an observer's entry may name; anything else is a `fact`.
const ENTRY_KINDS: [&str; 7] = [
    "fact",
    "preference",
    "plan",
    "event",
    "decision",
    "correction",
    "result",
];

/// How the note under a journal's heading begins.
const JOURNAL_NOTE: &str = "What conversations added on this day";

/// The head of a day's journal when an observation creates it.
fn journal_head(day: &str) -> String {
    format!(
        "# Journal, {day}\n\n{JOURNAL_NOTE}, noted when each went quiet. \
         A consolidation files these lines in the documents they belong in.\n"
    )
}

/// The journal line of one observer entry (§11c.3): the day it happened, its
/// kind, the text on one line, and in brackets what it is about, the
/// conversation it comes from and whether it rests on a tool's word alone.
/// `None` for an entry with no text. `day` stands in for a date that is not
/// a calendar date.
fn journal_line(entry: &Value, day: &str) -> Option<String> {
    let text = entry
        .get("text")
        .and_then(Value::as_str)?
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if text.is_empty() {
        return None;
    }
    let date = entry
        .get("date")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|date| chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok())
        .unwrap_or(day);
    let kind = entry
        .get("kind")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|kind| ENTRY_KINDS.contains(kind))
        .unwrap_or("fact");
    let mut notes: Vec<String> = Vec::new();
    let about: Vec<&str> = entry
        .get("about")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .collect();
    if !about.is_empty() {
        notes.push(format!("about {}", about.join(", ")));
    }
    let modality = entry
        .get("modality")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|m| {
            matches!(
                *m,
                "stated" | "considering" | "owns" | "prefers" | "retracted"
            )
        });
    if let Some(modality) = modality {
        notes.push(format!("modality={modality}"));
    }
    let scope = entry
        .get("scope")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| matches!(*s, "one-off" | "standing"));
    if let Some(scope) = scope {
        notes.push(format!("scope={scope}"));
    }
    let provenance_ref = entry
        .get("ref")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|r| !r.is_empty());
    if let Some(provenance_ref) = provenance_ref {
        notes.push(provenance_ref.to_owned());
    } else {
        // `003-session-01M8….md` names the conversation as `session 01M8…`.
        let source = entry
            .get("conversation")
            .and_then(Value::as_str)
            .map(|file| file.trim().trim_end_matches(".md"))
            .and_then(|file| file.split_once('-'))
            .and_then(|(_, rest)| rest.split_once('-'))
            .filter(|(kind, id)| !kind.is_empty() && !id.is_empty());
        if let Some((kind, id)) = source {
            notes.push(format!("from {kind} {id}"));
        }
    }
    if let Some(quote) = entry.get("quote").and_then(Value::as_str) {
        let compact: String = quote.split_whitespace().collect::<Vec<_>>().join(" ");
        if !compact.is_empty() {
            let capped: String = compact.chars().take(160).collect();
            notes.push(format!("quote: \"{capped}\""));
        }
    }
    if entry.get("unverified").and_then(Value::as_bool) == Some(true) {
        notes.push("unverified".to_owned());
    }
    let notes = if notes.is_empty() {
        String::new()
    } else {
        format!(" ({})", notes.join("; "))
    };
    Some(format!("- {date} [{kind}] {text}{notes}"))
}

/// A day's journal with `lines` appended: to `current`, the journal as it
/// is, or to a new one. A line the journal already has is not added again.
/// `None` when nothing was added.
fn journal_with(current: Option<&str>, lines: &[String], day: &str) -> Option<String> {
    let mut body = current
        .map(|body| body.trim_end().to_owned())
        .filter(|body| !body.is_empty())
        .unwrap_or_else(|| journal_head(day).trim_end().to_owned());
    let mut added = false;
    for line in lines {
        if body.lines().any(|existing| existing == line) {
            continue;
        }
        // The first line of a run stands apart from the head or from the
        // lines of the run before it.
        body.push_str(if added { "\n" } else { "\n\n" });
        body.push_str(line);
        added = true;
    }
    added.then(|| format!("{body}\n"))
}

/// The body of the live document at `path` of one namespace of a store, or
/// `None` when there is none.
async fn live_body(
    deps: &EngineDeps,
    org: &OrgName,
    store: &str,
    namespace: &str,
    path: &str,
) -> Result<Option<String>, Problem> {
    let entry = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        rows::manifest(&mut tx, org.as_str(), store, namespace)
            .await
            .map_err(unavailable)?
            .into_iter()
            .find(|entry| entry.path == path)
    };
    let Some(entry) = entry else {
        return Ok(None);
    };
    let body = version_body(deps, org, store, &entry.sha256).await?;
    Ok(Some(String::from_utf8_lossy(&body).into_owned()))
}

/// The observer's entries (§11c.3): the list its answer carries, or the
/// text of the file it kept them in, which is a JSON array or one JSON
/// object a line. A line that is not an object fails the observation, which
/// is retried: an entry dropped here would be a fact nobody noted.
fn entries_of(result: &Value) -> Result<std::borrow::Cow<'_, [Value]>, String> {
    match result.get("entries") {
        Some(Value::Array(entries)) => Ok(std::borrow::Cow::Borrowed(entries)),
        Some(Value::String(text)) => {
            if let Ok(Value::Array(entries)) = serde_json::from_str::<Value>(text) {
                return Ok(std::borrow::Cow::Owned(entries));
            }
            let mut entries = Vec::new();
            for (number, line) in text.lines().enumerate() {
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<Value>(line) {
                    Ok(entry @ Value::Object(_)) => entries.push(entry),
                    _ => {
                        return Err(format!(
                            "line {} of the observer's entries is not a JSON object",
                            number + 1
                        ));
                    }
                }
            }
            Ok(std::borrow::Cow::Owned(entries))
        }
        _ => Err("the observer result has no entries".to_owned()),
    }
}

/// The candidate set of an observation (§11c.3): one write of today's
/// journal, `journal/<yyyy-mm-dd>.md` by the store's upkeep time zone, with
/// the observer's entries appended as lines. Empty when the observer noted
/// nothing the journal does not already have.
async fn observed_candidates(
    deps: &EngineDeps,
    dream: &rows::DreamRow,
    result: &Value,
) -> Result<Vec<Value>, String> {
    if let Some(error) = result.get("error").and_then(Value::as_str)
        && !error.trim().is_empty()
    {
        return Err(format!(
            "the observer could not note the conversations: {error}"
        ));
    }
    let entries = entries_of(result)?;
    let org = OrgName::new(dream.org_id.as_str()).map_err(|err| err.to_string())?;
    let store = load_store(deps, &org, &dream.store)
        .await
        .map_err(|problem| problem_text(&problem))?;
    let own: daimyo_types::memory::Upkeep =
        serde_json::from_value(store.upkeep.clone()).unwrap_or_default();
    let timezone = crate::memory_upkeep::settings(&own.over(&deps.cfg.memory_upkeep))
        .map(|settings| settings.timezone)
        .unwrap_or(chrono_tz::Tz::UTC);
    let day = Utc::now()
        .with_timezone(&timezone)
        .format("%Y-%m-%d")
        .to_string();
    let mut lines: Vec<String> = Vec::new();
    for entry in entries.iter() {
        if let Some(line) = journal_line(entry, &day)
            && !lines.contains(&line)
        {
            lines.push(line);
        }
    }
    if lines.is_empty() {
        return Ok(Vec::new());
    }
    let path = format!("{JOURNAL_DIR}/{day}.md");
    let current = live_body(deps, &org, &dream.store, &dream.namespace, &path)
        .await
        .map_err(|problem| problem_text(&problem))?;
    let Some(body) = journal_with(current.as_deref(), &lines, &day) else {
        return Ok(Vec::new());
    };
    if body.len() > daimyo_types::memory::MAX_DOC_BYTES {
        return Err(format!(
            "the journal {path} would be {} bytes, over the limit of {}",
            body.len(),
            daimyo_types::memory::MAX_DOC_BYTES
        ));
    }
    Ok(vec![json!({
        "path": path,
        "action": "write",
        "sizeBytes": body.len(),
        "content": body,
        "note": format!(
            "{} {} noted from the conversations.",
            lines.len(),
            if lines.len() == 1 { "line" } else { "lines" }
        ),
    })])
}

/// Records one dream's outcome from its dreamer task's terminal state.
async fn record_result(
    deps: &EngineDeps,
    org: &str,
    id: &str,
    context: &TaskContext,
    state: TaskState,
) -> Result<(), Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let dream = rows::get_dream(&mut tx, org, id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("memory dream {id} not found"))
        })?;
    if dream.state != "running" {
        // Already recorded: the hook is safe to call repeatedly.
        return Ok(());
    }
    match state {
        TaskState::Succeeded => {
            let task = tasks::get(&mut tx, &context.id)
                .await
                .map_err(unavailable)?;
            let result = task.and_then(|task| task.result);
            let kind = DreamKind::of(&dream.kind);
            let candidates = match (kind, result.as_ref()) {
                (DreamKind::Dream, Some(result)) => candidates_of(result),
                (DreamKind::Dream, None) => Err("the dreamer returned no result".to_owned()),
                (DreamKind::Observation, Some(result)) => {
                    observed_candidates(deps, &dream, result).await
                }
                (DreamKind::Observation, None) => Err("the observer returned no result".to_owned()),
            };
            match candidates {
                Ok(candidates) => {
                    // A dream's set that changes something is checked for
                    // lost facts before it can be applied; the check needs
                    // the built-in memory agents, which a dream by another
                    // agent may run without. An observation only appends,
                    // so it has nothing to lose.
                    let check = kind == DreamKind::Dream
                        && !candidates.is_empty()
                        && crate::admission::dreamer_config(&deps.cfg).is_ok();
                    let to = if check { "checking" } else { "candidate" };
                    rows::set_dream_candidate(
                        &mut tx,
                        org,
                        id,
                        &Value::Array(candidates.clone()),
                        None,
                        to,
                    )
                    .await
                    .map_err(unavailable)?;
                    tx.commit().await.map_err(unavailable)?;
                    deps.metrics.observe_memory_dream(org, to);
                    if check
                        && let Err(problem) = start_check(deps, &dream, context, &candidates).await
                    {
                        let error =
                            format!("the check could not start: {}", problem_text(&problem));
                        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
                        rows::set_dream_state(
                            &mut tx,
                            org,
                            id,
                            "checking",
                            "failed",
                            None,
                            None,
                            Some(&error),
                        )
                        .await
                        .map_err(unavailable)?;
                        tx.commit().await.map_err(unavailable)?;
                        deps.metrics.observe_memory_dream(org, "failed");
                    }
                    Ok(())
                }
                Err(error) => {
                    rows::set_dream_state(
                        &mut tx,
                        org,
                        id,
                        "running",
                        "failed",
                        None,
                        None,
                        Some(&error),
                    )
                    .await
                    .map_err(unavailable)?;
                    tx.commit().await.map_err(unavailable)?;
                    deps.metrics.observe_memory_dream(org, "failed");
                    Ok(())
                }
            }
        }
        TaskState::Canceled => {
            rows::set_dream_state(&mut tx, org, id, "running", "canceled", None, None, None)
                .await
                .map_err(unavailable)?;
            tx.commit().await.map_err(unavailable)?;
            deps.metrics.observe_memory_dream(org, "canceled");
            Ok(())
        }
        TaskState::NeedsReview => {
            let task = tasks::get(&mut tx, &context.id)
                .await
                .map_err(unavailable)?;
            let blocked = task.and_then(|task| task.blocked);
            let error = match blocked {
                Some(payload) => format!("the dreamer reported itself blocked: {payload}"),
                None => "the dreamer reported itself blocked".to_owned(),
            };
            rows::set_dream_state(
                &mut tx,
                org,
                id,
                "running",
                "failed",
                None,
                None,
                Some(&error),
            )
            .await
            .map_err(unavailable)?;
            tx.commit().await.map_err(unavailable)?;
            deps.metrics.observe_memory_dream(org, "failed");
            Ok(())
        }
        _ => {
            let task = tasks::get(&mut tx, &context.id)
                .await
                .map_err(unavailable)?;
            let reason = task
                .and_then(|task| task.failure_reason)
                .map(|reason| format!(": {reason}"))
                .unwrap_or_default();
            let error = format!("the dreamer task ended {state:?}{reason}");
            rows::set_dream_state(
                &mut tx,
                org,
                id,
                "running",
                "failed",
                None,
                None,
                Some(&error),
            )
            .await
            .map_err(unavailable)?;
            tx.commit().await.map_err(unavailable)?;
            deps.metrics.observe_memory_dream(org, "failed");
            Ok(())
        }
    }
}

/// Moves a dream from `from` to `to`, naming its dreamer task or why it
/// failed. A dream no longer in `from` is a `conflict`.
#[allow(clippy::too_many_arguments)]
async fn set_state(
    deps: &EngineDeps,
    org: &OrgName,
    id: &str,
    from: &str,
    to: &str,
    agent: Option<&str>,
    task: Option<&str>,
    error: Option<&str>,
) -> Result<(), Problem> {
    if move_state(deps, org, id, from, to, agent, task, error).await? {
        Ok(())
    } else {
        Err(moved_on(id, from))
    }
}

/// Compare-and-set of a dream's state; `false` when it is no longer in `from`.
#[allow(clippy::too_many_arguments)]
async fn move_state(
    deps: &EngineDeps,
    org: &OrgName,
    id: &str,
    from: &str,
    to: &str,
    agent: Option<&str>,
    task: Option<&str>,
    error: Option<&str>,
) -> Result<bool, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let moved = rows::set_dream_state(&mut tx, org.as_str(), id, from, to, agent, task, error)
        .await
        .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;
    Ok(moved)
}

/// Records how many documents an apply wrote and the state it landed in,
/// moving the dream from `from`.
async fn set_applied(
    deps: &EngineDeps,
    org: &OrgName,
    id: &str,
    from: &str,
    to: &str,
    applied: i64,
    error: Option<&str>,
) -> Result<(), Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let moved = rows::set_dream_applied(&mut tx, org.as_str(), id, from, to, applied, error)
        .await
        .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;
    if moved {
        Ok(())
    } else {
        Err(moved_on(id, from))
    }
}

/// Records a dream as `failed` and returns the cause to the caller.
async fn fail(deps: &EngineDeps, org: &OrgName, id: &str, cause: Problem) -> Problem {
    let error = problem_text(&cause);
    match set_state(deps, org, id, "pending", "failed", None, None, Some(&error)).await {
        Ok(()) => deps.metrics.observe_memory_dream(org.as_str(), "failed"),
        Err(err) => {
            let error = problem_text(&err);
            warn!(dream = id, error, "a dream's failure was not recorded");
        }
    }
    cause
}

/// The dreamer a request names, `<project>/<agent>.<operation>`.
fn parse_dreamer(spec: &str) -> Result<(ProjectName, AgentName, OperationName), Problem> {
    let (project, rest) = spec
        .split_once('/')
        .ok_or_else(|| invalid(format!("{spec:?} is not <project>/<agent>.<operation>")))?;
    let (agent, operation) = rest
        .split_once('.')
        .ok_or_else(|| invalid(format!("{spec:?} is not <project>/<agent>.<operation>")))?;
    Ok((
        ProjectName::new(project).map_err(|err| invalid(err.to_string()))?,
        AgentName::new(agent).map_err(|err| invalid(err.to_string()))?,
        OperationName::new(operation).map_err(|err| invalid(err.to_string()))?,
    ))
}

/// The built-in dreamer a dream of `store` runs (§11c.3): the platform agent,
/// whose task is filed under the store's project. Refused when the server
/// names no dreamer model or image, so a dream never starts with no dreamer.
fn builtin_dreamer(
    deps: &EngineDeps,
    store: &rows::StoreRow,
) -> Result<(ProjectName, AgentName, OperationName), Problem> {
    crate::admission::dreamer_config(&deps.cfg)?;
    Ok((
        ProjectName::new(&store.project).map_err(|err| invalid(err.to_string()))?,
        AgentName::new(daimyo_config::DREAMER_AGENT)
            .expect("the dreamer name is a valid agent name"),
        OperationName::new(daimyo_config::DREAMER_OPERATION)
            .expect("dream is a valid operation name"),
    ))
}

/// The built-in observer an observation of `store` runs (§11c.3), filed
/// under the store's project as the dreamer's task is. Refused when the
/// server names no observer model or image.
fn builtin_observer(
    deps: &EngineDeps,
    store: &rows::StoreRow,
) -> Result<(ProjectName, AgentName, OperationName), Problem> {
    crate::admission::observer_config(&deps.cfg)?;
    Ok((
        ProjectName::new(&store.project).map_err(|err| invalid(err.to_string()))?,
        AgentName::new(daimyo_config::OBSERVER_AGENT)
            .expect("the observer name is a valid agent name"),
        OperationName::new(daimyo_config::OBSERVER_OPERATION)
            .expect("observe is a valid operation name"),
    ))
}

/// Where a dream's input files live in the org bucket: under the files of
/// the person who started it, whom the dreamer's task runs as, so the task's
/// file input is one that person may read (§11c.2).
fn input_prefix(principal: &Principal, id: &str) -> Result<String, Problem> {
    let person = principal.person().ok_or_else(|| {
        denied("a task or session reviews dreams but cannot start one".to_owned())
    })?;
    Ok(format!("users/{person}/dreams/{id}/"))
}

/// Writes one file of a dream's input.
async fn put_input(
    objects: &object_store::aws::AmazonS3,
    key: String,
    body: bytes::Bytes,
) -> Result<(), Problem> {
    objects
        .put(&ObjectPath::from(key), body.into())
        .await
        .map(|_| ())
        .map_err(unavailable)
}

/// Removes the input files of a dream that left a candidate set, once its
/// result is recorded. A dream that failed keeps them, so what the dreamer
/// was given can be read afterwards. Failures are logged: the files are the
/// person's own and a later dream does not read them.
async fn forget_input(deps: &EngineDeps, dream: &rows::DreamTask, context: &TaskContext) {
    let Ok(org) = OrgName::new(&dream.org_id) else {
        return;
    };
    let (state, files) = {
        let Ok(mut tx) = deps.store.engine_tx().await else {
            return;
        };
        let state = rows::get_dream(&mut tx, &dream.org_id, &dream.id)
            .await
            .ok()
            .flatten()
            .map(|dream| dream.state);
        let files = tasks::get(&mut tx, &context.id)
            .await
            .ok()
            .flatten()
            .map(|task| task.files);
        (state, files)
    };
    // A failed dream keeps its input to be read; one that is being checked
    // still needs it.
    if matches!(state.as_deref(), Some("failed" | "checking")) {
        return;
    }
    let marker = format!("/dreams/{}/", dream.id);
    let prefixes: Vec<String> = files
        .as_ref()
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|file| file.get("prefix").and_then(Value::as_str))
        .filter(|prefix| prefix.ends_with(&marker))
        .map(str::to_owned)
        .collect();
    if prefixes.is_empty() {
        return;
    }
    let Ok((_, objects)) = org_objects(deps, &org).await else {
        return;
    };
    for prefix in prefixes {
        let mut listed = objects.list(Some(&ObjectPath::from(prefix.as_str())));
        while let Some(item) = listed.next().await {
            let Ok(meta) = item else { continue };
            if let Err(err) = objects.delete(&meta.location).await {
                warn!(dream = %dream.id, error = %err, "a dream's input file was not removed");
            }
        }
    }
}

/// The dreamer's input (§11c.3): the store's documents and the archived
/// conversations of the tasks and sessions of the agents that mount it,
/// written as files, and the index that says where each is.
///
/// The files go under [`input_prefix`] and reach the dreamer's pod as one
/// file input at `/workspace/inputs/dream`. The returned value is the task's
/// input: where the files are, each document's path and `updatedAt`, each
/// conversation's `at`. It is also written beside the files as `index.json`.
/// Nothing is cut to fit a reader: a document and what was said in a
/// conversation are whole, and every tool call's arguments and result are in
/// a file beside the conversation. `truncated` is set only when there are
/// more conversations than `memory_dream_transcripts`.
#[allow(clippy::too_many_arguments)]
async fn dream_input(
    deps: &EngineDeps,
    org: &OrgName,
    principal: &Principal,
    id: &str,
    store: &rows::StoreRow,
    namespace: &str,
    since: Option<DateTime<Utc>>,
    instructions: Option<&str>,
) -> Result<(Value, Vec<daimyo_types::files::FileInput>), Problem> {
    let prefix = input_prefix(principal, id)?;
    let (_, objects) = org_objects(deps, org).await?;
    let documents = write_documents(deps, org, &objects, &prefix, store, namespace).await?;
    let (conversations, cut) =
        write_conversations(deps, org, &objects, &prefix, store, namespace, since).await?;
    let mut input = Map::new();
    input.insert("store".to_owned(), json!(store.name));
    input.insert("project".to_owned(), json!(store.project));
    // What is past and what is still ahead is judged against this.
    input.insert("now".to_owned(), json!(Utc::now().to_rfc3339()));
    if let Some(since) = since {
        input.insert("since".to_owned(), json!(since.to_rfc3339()));
    }
    if let Some(instructions) = instructions {
        input.insert("instructions".to_owned(), json!(instructions));
    }
    if cut {
        input.insert("truncated".to_owned(), json!(true));
    }
    input.insert(
        "dir".to_owned(),
        json!(format!("/workspace/inputs/{INPUT_DIR}")),
    );
    input.insert("documents".to_owned(), Value::Array(documents));
    input.insert("conversations".to_owned(), Value::Array(conversations));
    let input = Value::Object(input);
    // The dreamer reads this again when its context was summarized, and the
    // prefix is never empty, so the file input always names something.
    put_input(
        &objects,
        format!("{prefix}index.json"),
        serde_json::to_vec_pretty(&input)
            .expect("a JSON value serializes")
            .into(),
    )
    .await?;
    let files = vec![daimyo_types::files::FileInput {
        prefix: Some(prefix),
        path: INPUT_DIR.to_owned(),
        ..Default::default()
    }];
    Ok((input, files))
}

/// Writes the live documents of one namespace of the store under
/// `documents/<path>` and returns the index entry of each: its path in the
/// store, its file, when its current version was written and its size.
async fn write_documents(
    deps: &EngineDeps,
    org: &OrgName,
    objects: &object_store::aws::AmazonS3,
    prefix: &str,
    store: &rows::StoreRow,
    namespace: &str,
) -> Result<Vec<Value>, Problem> {
    let (manifest, origins) = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let manifest = rows::manifest(&mut tx, org.as_str(), &store.name, namespace)
            .await
            .map_err(unavailable)?;
        let origins = rows::list_document_origins(&mut tx, org.as_str(), &store.name, namespace)
            .await
            .map_err(unavailable)?;
        (manifest, origins)
    };
    let mut entries = Vec::with_capacity(manifest.len());
    for entry in manifest {
        let body = version_body(deps, org, &store.name, &entry.sha256).await?;
        let file = format!("documents/{}", entry.path);
        put_input(objects, format!("{prefix}{file}"), body).await?;
        let origin = origins
            .get(&entry.path)
            .map(String::as_str)
            .unwrap_or(rows::ORIGIN_DERIVED);
        entries.push(json!({
            "path": entry.path,
            "file": file,
            "origin": origin,
            "updatedAt": entry.updated_at.to_rfc3339(),
            "bytes": entry.size_bytes,
        }));
    }
    Ok(entries)
}

/// One archived turn the dream may read.
struct ArchivedTurn {
    /// Key of the turn's `events.jsonl` in the org bucket.
    key: String,
    /// The principal that started the turn.
    by: String,
    /// The turn's input: what was asked.
    input: Value,
    /// When the turn was queued; orders the turns of one session.
    started: DateTime<Utc>,
    /// When the turn ended.
    ended: DateTime<Utc>,
}

/// Writes the conversations the dream reads and returns the index entry of
/// each, and whether there were more than `memory_dream_transcripts`: the
/// archived tasks of the agents that mount the store, the turns of one
/// session together as one conversation, newest first (§11c.3).
///
/// A conversation is one file, `conversations/<n>-<kind>-<id>.md`: per turn a
/// `## turn` heading with the time the turn ended and the lines
/// [`turn_text`] renders. A conversation that called tools has one file
/// beside it, `<n>-<kind>-<id>.tools.jsonl`, with every call of every turn in
/// full. The entry carries `at`, when the conversation's last turn ended. A
/// turn's archive is written when the turn ends, so a session that is still
/// open is read up to its last finished turn. `since` keeps the turns that
/// ended after it.
///
/// A dream over one person's namespace reads only the sessions that person
/// owns and the tasks that person started, so nobody else's conversation
/// reaches their memory.
///
/// The turns are found in the task rows and each one's archive is read by
/// its key. Until 2026-11-24 they were found by listing the bucket under
/// every mounting agent's prefix and reading the row of each object: every
/// start of a dream or an observation cost the agent's whole history, 40
/// seconds for an agent with 25,000 tasks whoever's few turns were wanted.
async fn write_conversations(
    deps: &EngineDeps,
    org: &OrgName,
    objects: &object_store::aws::AmazonS3,
    prefix: &str,
    store: &rows::StoreRow,
    namespace: &str,
    since: Option<DateTime<Utc>>,
) -> Result<(Vec<Value>, bool), Problem> {
    // A store's conversations are those of the workloads that hold it
    // (SPEC-0004): the ones that attached it, and every workload of an agent
    // whose spec lists it.
    let _ = namespace;
    let agents = mounting_agents(deps, org, store).await?;
    let turns = {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        rows::store_turns(
            &mut tx,
            org.as_str(),
            &store.project,
            &store.name,
            &agents,
            since,
        )
        .await
        .map_err(unavailable)?
    };
    // (kind, the session or task id) -> its turns.
    let mut found: std::collections::BTreeMap<(&'static str, String), Vec<ArchivedTurn>> =
        std::collections::BTreeMap::new();
    for turn in turns {
        let key =
            daimyo_archive::events_key(&store.project, &turn.agent, &turn.task_id, turn.created_at);
        let conversation = match turn.session_id {
            Some(session) => ("session", session),
            None => ("task", turn.task_id),
        };
        found.entry(conversation).or_default().push(ArchivedTurn {
            key,
            by: turn.by,
            input: turn.input,
            started: turn.created_at,
            ended: turn.ended_at,
        });
    }
    let mut conversations: Vec<_> = found
        .into_iter()
        .map(|((kind, id), mut turns)| {
            turns.sort_by_key(|turn| turn.started);
            let at = turns.iter().map(|turn| turn.ended).max();
            (at, kind, id, turns)
        })
        .collect();
    conversations.sort_by_key(|conversation| std::cmp::Reverse(conversation.0));
    let limit = deps.cfg.memory_dream_transcripts.max(0) as usize;
    let truncated = conversations.len() > limit;
    conversations.truncate(limit);
    let mut entries = Vec::with_capacity(conversations.len());
    for (index, (at, kind, id, turns)) in conversations.into_iter().enumerate() {
        let base = format!("conversations/{:03}-{kind}-{id}", index + 1);
        let tools_file = format!("{base}.tools.jsonl");
        let mut text = String::new();
        let mut tools = String::new();
        let mut previous: Option<String> = None;
        let mut shown = 0usize;
        for turn in &turns {
            let Some(body) = read_jsonl_in(deps, org, &turn.key).await? else {
                warn!(key = %turn.key, "a finished turn has no archived transcript; the dream reads on without it");
                continue;
            };
            shown += 1;
            let asked = asked(&turn.input);
            let said = match &previous {
                Some(previous) => without_shared_opening(previous, &asked),
                None => asked.clone(),
            };
            let rendered = turn_text(
                &turn.by,
                &said,
                &String::from_utf8_lossy(&body),
                shown,
                &tools_file,
            );
            text.push_str(&format!(
                "## turn {shown}, ended {}\n",
                turn.ended.to_rfc3339()
            ));
            text.push_str(&rendered.text);
            text.push('\n');
            tools.push_str(&rendered.tools);
            previous = Some(asked);
        }
        if shown == 0 {
            continue;
        }
        if !tools.is_empty() {
            put_input(objects, format!("{prefix}{tools_file}"), tools.into()).await?;
        }
        let file = format!("{base}.md");
        let bytes = text.len();
        put_input(objects, format!("{prefix}{file}"), text.into()).await?;
        entries.push(json!({
            "file": file,
            "kind": kind,
            "id": id,
            "at": at.map(|at| at.to_rfc3339()),
            "turns": shown,
            "bytes": bytes,
        }));
    }
    Ok((entries, truncated))
}

/// The agents of the store's project whose spec mounts the store (§11c.3).
async fn mounting_agents(
    deps: &EngineDeps,
    org: &OrgName,
    store: &rows::StoreRow,
) -> Result<Vec<String>, Problem> {
    Ok(mounts_of(deps, org, store).await?.agents)
}

/// How the agents of a store's project mount it.
pub(crate) struct Mounted {
    /// The agents whose spec lists the store, so every workload of theirs
    /// holds it.
    pub agents: Vec<String>,
}

/// The agents of the store's project whose spec lists the store (§11c.3).
/// A workload may also hold a store its caller attached (SPEC-0004); those
/// are found through `memory_attachments`, not here.
pub(crate) async fn mounts_of(
    deps: &EngineDeps,
    org: &OrgName,
    store: &rows::StoreRow,
) -> Result<Mounted, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let agents = agent_rows::list(&mut tx, org.as_str())
        .await
        .map_err(unavailable)?;
    let mut mounted = Mounted { agents: Vec::new() };
    for agent in agents {
        if agent.project == store.project && lists_store(&agent.spec, &store.name) {
            mounted.agents.push(agent.name);
        }
    }
    Ok(mounted)
}

/// Whether a mirrored `Agent` spec lists `store` for every workload. A mount
/// that still says `perUser` named a directory per caller and lists nothing.
fn lists_store(spec: &Value, store: &str) -> bool {
    spec.get("memory")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .any(|mount| {
            mount.get("store").and_then(Value::as_str) == Some(store)
                && mount.get("scope").and_then(Value::as_str)
                    != Some(daimyo_types::memory::LEGACY_PER_USER_SCOPE)
        })
}

/// The candidate version set of a dreamer result, normalized (§11c.3).
///
/// The dreamer answers `{candidates: [{path, action, content?, note?}]}`.
/// Every entry is checked here — the path, the action, and a write's body —
/// so a recorded candidate is complete and [`approve`] only writes it out. A
/// dreamer that could not do the work says so in `error`, and that fails the
/// dream: an empty candidate set means it looked and found nothing to change.
fn candidates_of(result: &Value) -> Result<Vec<Value>, String> {
    if let Some(error) = result.get("error").and_then(Value::as_str)
        && !error.trim().is_empty()
    {
        return Err(format!("the dreamer could not consolidate: {error}"));
    }
    let entries = result
        .get("candidates")
        .and_then(Value::as_array)
        .ok_or_else(|| "the dreamer result has no candidates".to_owned())?;
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        let path = entry
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| "a candidate has no path".to_owned())?;
        let path = daimyo_types::memory::validate_path(path).map_err(|err| err.to_string())?;
        let action = entry
            .get("action")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("candidate {path} has no action"))?;
        let mut normalized = Map::new();
        normalized.insert("path".to_owned(), json!(path));
        match action {
            "write" => {
                let content = entry
                    .get("content")
                    .and_then(Value::as_str)
                    .ok_or_else(|| format!("candidate {path} has no content"))?;
                if content.len() > daimyo_types::memory::MAX_DOC_BYTES {
                    return Err(format!(
                        "candidate {path} is {} bytes, over the limit of {}",
                        content.len(),
                        daimyo_types::memory::MAX_DOC_BYTES
                    ));
                }
                normalized.insert("action".to_owned(), json!("write"));
                normalized.insert("sizeBytes".to_owned(), json!(content.len()));
                normalized.insert("content".to_owned(), json!(content));
            }
            "delete" => {
                normalized.insert("action".to_owned(), json!("delete"));
            }
            other => return Err(format!("candidate {path} has unknown action {other:?}")),
        }
        if let Some(note) = entry.get("note").and_then(Value::as_str) {
            normalized.insert("note".to_owned(), json!(note));
        }
        out.push(Value::Object(normalized));
    }
    Ok(out)
}

/// An `Arc` of `deps` for the admission port, which tasks are created
/// through. Every service the deps hold is shared handles, so this shares
/// them rather than building new ones.
fn engine_arc(deps: &EngineDeps) -> std::sync::Arc<EngineDeps> {
    std::sync::Arc::new(EngineDeps {
        store: deps.store.clone(),
        live: deps.live.clone(),
        backend: deps.backend.clone(),
        broker: deps.broker.clone(),
        archive: deps.archive.clone(),
        metrics: deps.metrics.clone(),
        a2a_http: deps.a2a_http.clone(),
        authz: deps.authz.clone(),
        cfg: deps.cfg.clone(),
        sandbox: deps.sandbox.clone(),
        workflow: deps.workflow.clone(),
        search: deps.search.clone(),
    })
}

/// Reads one dream of the caller's org or answers `not-found`.
async fn load_dream(deps: &EngineDeps, org: &OrgName, id: &str) -> Result<rows::DreamRow, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    rows::get_dream(&mut tx, org.as_str(), id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("memory dream {id} not found"))
        })
}

/// Reads one store row or answers `not-found`.
async fn load_store(
    deps: &EngineDeps,
    org: &OrgName,
    name: &str,
) -> Result<rows::StoreRow, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    rows::get_store(&mut tx, org.as_str(), name)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("memory store {name} not found"))
        })
}

/// Authorizes `memory::dream` on one namespace of the store, evaluating and
/// auditing the decision the way every memory request is (§7.4, §15.2).
///
/// A task or session reviews only the dreams of a store of its own project
/// that its revision mounts `access: write`, and only in the namespace that
/// mount resolves for the caller it acts for: the namespace its sync writes.
async fn authorize_dream(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    store: &rows::StoreRow,
    namespace: &str,
) -> Result<(), Problem> {
    let refused = || {
        denied(format!(
            "memory::dream on memory store {} is not permitted",
            store.name
        ))
    };
    let context = match principal {
        Principal::Workload { project, .. } => {
            if project.as_str() != store.project {
                return Err(refused());
            }
            task_mount(deps, principal, &store.name)
                .await?
                .filter(|mount| mount.access.is_write())
                .ok_or_else(refused)?;
            let _ = namespace;
            task_context(deps, principal).await
        }
        _ => AuthzContext::default(),
    };
    let authorizer = deps.authz.authorizer(org).await?;
    let decision = authorizer
        .authorize(
            &deps.store,
            &AuthzRequest {
                principal: principal.clone(),
                action: Action::MemoryDream,
                resource: Resource::MemoryStore {
                    org: org.clone(),
                    project: ProjectName::new(store.project.clone())
                        .map_err(|err| invalid(err.to_string()))?,
                    name: store.name.clone(),
                    owner: store.owner.clone(),
                },
                context,
            },
            None,
        )
        .await
        .map_err(unavailable)?;
    if decision.allowed {
        Ok(())
    } else {
        Err(refused())
    }
}

/// The API view of one dream row.
fn view_of(dream: &rows::DreamRow) -> DreamView {
    DreamView {
        id: dream.id.clone(),
        store: dream.store.clone(),
        namespace: dream.namespace.clone(),
        kind: DreamKind::of(&dream.kind),
        state: dream.state.clone(),
        created_at: dream.created_at,
        task: dream
            .task_id
            .as_deref()
            .and_then(|task| TaskId::new(task).ok()),
        auto_apply: dream.auto_apply,
        candidate: dream.candidate.clone(),
        applied: dream.applied,
        error: dream.error.clone(),
    }
}

/// The candidate set as `record_result` stored it: the normalized entries.
fn candidate_entries(candidate: &Value) -> Result<Vec<Value>, String> {
    candidate
        .as_array()
        .cloned()
        .ok_or_else(|| "the recorded candidate set is not a list".to_owned())
}

/// The `invalid-input` problem.
fn invalid(detail: String) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

/// The `policy-denied` problem.
fn denied(detail: String) -> Problem {
    Problem::new(ProblemKind::PolicyDenied).with_detail(detail)
}

/// The `conflict` problem: a dream that is not in the state an act needs.
fn conflict(id: &str, state: &str) -> Problem {
    Problem::new(ProblemKind::Conflict).with_detail(format!(
        "memory dream {id} is {state}, which does not allow this"
    ))
}

/// The `conflict` problem for a transition another request made first.
fn moved_on(id: &str, from: &str) -> Problem {
    Problem::new(ProblemKind::Conflict)
        .with_detail(format!("memory dream {id} left {from} before this change"))
}

/// The `unavailable` problem for a storage or database error.
fn unavailable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
}

/// The message of a problem: its detail, or its title when it carries none.
fn problem_text(problem: &Problem) -> String {
    problem
        .detail
        .clone()
        .unwrap_or_else(|| problem.title.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_candidate_set_is_normalized() {
        let result = json!({"candidates": [
            {"path": "notes/today.md", "action": "write", "content": "kept", "note": "merged"},
            {"path": "notes/stale.md", "action": "delete"},
        ]});
        let candidates = candidates_of(&result).expect("valid candidates");
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0]["action"], json!("write"));
        assert_eq!(candidates[0]["sizeBytes"], json!(4));
        assert_eq!(candidates[0]["content"], json!("kept"));
        assert_eq!(candidates[0]["note"], json!("merged"));
        assert_eq!(candidates[1]["action"], json!("delete"));
        assert!(candidates[1].get("content").is_none());
    }

    #[test]
    fn a_candidate_without_a_body_is_refused() {
        let result = json!({"candidates": [{"path": "a.md", "action": "write"}]});
        let error = candidates_of(&result).expect_err("no content");
        assert!(error.contains("no content"), "{error}");
    }

    #[test]
    fn a_candidate_with_an_unknown_action_is_refused() {
        let result = json!({"candidates": [{"path": "a.md", "action": "merge"}]});
        let error = candidates_of(&result).expect_err("unknown action");
        assert!(error.contains("unknown action"), "{error}");
    }

    #[test]
    fn a_result_without_candidates_is_refused() {
        let error = candidates_of(&json!({"text": "all done"})).expect_err("no candidates");
        assert!(error.contains("no candidates"), "{error}");
    }

    #[test]
    fn a_dreamer_that_could_not_do_the_work_fails_the_dream() {
        let result = json!({"candidates": [], "error": "the documents were summarized away"});
        let error = candidates_of(&result).expect_err("an error is not an empty set");
        assert!(error.contains("summarized away"), "{error}");
        assert_eq!(
            candidates_of(&json!({"candidates": [], "error": " "})),
            Ok(Vec::new())
        );
    }

    #[test]
    fn a_check_names_lost_facts_and_one_that_could_not_be_done_is_an_error() {
        let lost = lost_of(&json!({"lost": [
            {"path": "health.md", "line": 3, "fact": "He owns an Oura ring."},
            {"path": "trip.md", "fact": " The sumo visit is on Jan 12. "},
            {"fact": "no path, so it cannot be kept"},
        ]}))
        .expect("a list of lost facts");
        assert_eq!(
            lost,
            vec![
                Lost {
                    path: "health.md".to_owned(),
                    line: Some(3),
                    fact: "He owns an Oura ring.".to_owned(),
                },
                Lost {
                    path: "trip.md".to_owned(),
                    line: None,
                    fact: "The sumo visit is on Jan 12.".to_owned(),
                },
            ]
        );
        assert_eq!(lost_of(&json!({"lost": []})), Ok(Vec::new()));
        let error = lost_of(&json!({"lost": [], "error": "a file could not be read"}))
            .expect_err("an error is not a clean check");
        assert!(error.contains("could not be read"), "{error}");
        assert!(lost_of(&json!({"text": "all good"})).is_err());
    }

    fn lost(path: &str, line: Option<usize>, fact: &str) -> Lost {
        Lost {
            path: path.to_owned(),
            line,
            fact: fact.to_owned(),
        }
    }

    #[test]
    fn a_lost_fact_is_kept_as_the_line_it_was_on() {
        let body = "# Health\n\n- Owns an Oura ring; wears it at night.\n* Height 5'11\".\n";
        assert_eq!(
            kept_line(
                Some(body),
                &lost("health.md", Some(3), "He owns an Oura ring.")
            ),
            "Owns an Oura ring; wears it at night."
        );
        assert_eq!(
            kept_line(Some(body), &lost("health.md", Some(4), "height")),
            "Height 5'11\"."
        );
        // No line, a line the document does not have, an empty line, or no
        // document: the fact as the check worded it.
        for (body, line) in [
            (Some(body), None),
            (Some(body), Some(40)),
            (Some(body), Some(2)),
            (Some(body), Some(0)),
            (None, Some(3)),
        ] {
            assert_eq!(
                kept_line(body, &lost("health.md", line, "He owns an Oura ring.")),
                "He owns an Oura ring. (as the check worded it)"
            );
        }
    }

    #[test]
    fn kept_lines_join_the_candidate_set_once_each_by_where_they_came_from() {
        let now = DateTime::parse_from_rfc3339("2026-11-23T15:00:00Z")
            .expect("a time")
            .with_timezone(&Utc);
        let kept = vec![
            ("health.md".to_owned(), "Owns an Oura ring.".to_owned()),
            ("trip.md".to_owned(), "Sumo visit on Jan 12.".to_owned()),
            ("health.md".to_owned(), "Owns an Oura ring.".to_owned()),
        ];

        // No kept document yet: the set gains one.
        let mut candidates = vec![json!({"path": "health.md", "action": "write", "content": "x"})];
        keep_lines(&mut candidates, None, &kept, now);
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[1]["path"], json!("kept.md"));
        assert_eq!(candidates[1]["action"], json!("write"));
        let body = candidates[1]["content"].as_str().expect("a body");
        assert!(body.starts_with("# Kept\n"), "{body}");
        assert!(
            body.ends_with(
                "## From health.md, kept 2026-11-23\n- Owns an Oura ring.\n\n\
                 ## From trip.md, kept 2026-11-23\n- Sumo visit on Jan 12.\n"
            ),
            "{body}"
        );
        assert_eq!(candidates[1]["sizeBytes"], json!(body.len()));
        assert!(
            candidates[1]["note"]
                .as_str()
                .is_some_and(|note| note.starts_with("2 lines")),
            "{}",
            candidates[1]
        );

        // The document as it is holds one of the lines already: only the
        // other is added, after what is there.
        let current = "# Kept\n\n## From health.md, kept 2026-11-20\n- Owns an Oura ring.\n";
        let mut candidates = Vec::new();
        keep_lines(&mut candidates, Some(current), &kept, now);
        let body = candidates[0]["content"].as_str().expect("a body");
        assert_eq!(
            body,
            format!("{current}\n## From trip.md, kept 2026-11-23\n- Sumo visit on Jan 12.\n")
        );

        // The set rewrites the kept document: its body is the base. A set
        // that deletes it filed what was there, so a new one starts.
        let mut rewritten =
            vec![json!({"path": "kept.md", "action": "write", "content": "# Kept\n\n- old\n"})];
        keep_lines(&mut rewritten, Some(current), &kept, now);
        let body = rewritten[0]["content"].as_str().expect("a body");
        assert!(
            body.starts_with("# Kept\n\n- old\n\n## From health.md"),
            "{body}"
        );
        let mut deleted = vec![json!({"path": "kept.md", "action": "delete"})];
        keep_lines(&mut deleted, Some(current), &kept, now);
        assert_eq!(deleted.len(), 1);
        assert_eq!(deleted[0]["action"], json!("write"));
        let body = deleted[0]["content"].as_str().expect("a body");
        assert!(!body.contains("2026-11-20"), "{body}");

        // Nothing new to keep: the set is left as it is.
        let mut unchanged = Vec::new();
        keep_lines(
            &mut unchanged,
            Some("# Kept\n- Owns an Oura ring.\n- Sumo visit on Jan 12.\n"),
            &kept,
            now,
        );
        assert!(unchanged.is_empty());
    }

    #[test]
    fn an_observers_entry_becomes_one_dated_journal_line() {
        let day = "2026-11-23";
        let entry = json!({
            "text": "Ada started Mounjaro 2.5 mg\n  on Friday.",
            "date": "2026-11-20",
            "kind": "event",
            "about": ["Mounjaro", " Ada "],
            "conversation": "003-session-01M84EXAMPLE.md",
            "unverified": true,
        });
        assert_eq!(
            journal_line(&entry, day).as_deref(),
            Some(
                "- 2026-11-20 [event] Ada started Mounjaro 2.5 mg on Friday. \
                 (about Mounjaro, Ada; from session 01M84EXAMPLE; unverified)"
            )
        );
        // What the observer left out or got wrong takes the plain form: the
        // day of the observation, a fact, no brackets.
        let bare = json!({"text": "Prefers aisle seats.", "date": "last Friday", "kind": "seat"});
        assert_eq!(
            journal_line(&bare, day).as_deref(),
            Some("- 2026-11-23 [fact] Prefers aisle seats.")
        );
        assert_eq!(journal_line(&json!({"text": "  "}), day), None);
        assert_eq!(journal_line(&json!({"date": day}), day), None);
    }

    /// The observer's entries come as the list, as the text of a file with
    /// one object a line, or as the text of a JSON array; a line that is no
    /// object is an error, not a skipped fact.
    #[test]
    fn an_observers_entries_are_read_from_a_list_or_from_a_files_text() {
        let listed = json!({"entries": [{"text": "One."}]});
        assert_eq!(entries_of(&listed).unwrap().len(), 1);
        let lines =
            json!({"entries": "{\"text\": \"One.\"}\n\n{\"text\": \"Two, with a\\nbreak.\"}\n"});
        let read = entries_of(&lines).unwrap();
        assert_eq!(read.len(), 2);
        assert_eq!(read[1]["text"], json!("Two, with a\nbreak."));
        let array = json!({"entries": "[{\"text\": \"One.\"}, {\"text\": \"Two.\"}]"});
        assert_eq!(entries_of(&array).unwrap().len(), 2);
        assert_eq!(entries_of(&json!({"entries": ""})).unwrap().len(), 0);
        let cut = json!({"entries": "{\"text\": \"One.\"}\n{\"text\": \"Tw"});
        assert_eq!(
            entries_of(&cut).unwrap_err(),
            "line 2 of the observer's entries is not a JSON object"
        );
        assert!(entries_of(&json!({})).is_err());
    }

    #[test]
    fn journal_lines_are_appended_once_and_a_new_day_gets_a_head() {
        let day = "2026-11-23";
        let lines = vec![
            "- 2026-11-23 [fact] One.".to_owned(),
            "- 2026-11-23 [plan] Two.".to_owned(),
        ];
        let fresh = journal_with(None, &lines, day).expect("a new journal");
        assert!(fresh.starts_with("# Journal, 2026-11-23\n\n"), "{fresh}");
        assert!(
            fresh.ends_with("\n\n- 2026-11-23 [fact] One.\n- 2026-11-23 [plan] Two.\n"),
            "{fresh}"
        );
        // A later observation adds only what the journal lacks, after what
        // is there; what another session wrote meanwhile stays.
        let later = vec![
            "- 2026-11-23 [plan] Two.".to_owned(),
            "- 2026-11-23 [decision] Three.".to_owned(),
        ];
        let grown = journal_with(Some(&fresh), &later, day).expect("a longer journal");
        assert_eq!(
            grown,
            format!("{}\n\n- 2026-11-23 [decision] Three.\n", fresh.trim_end())
        );
        assert_eq!(journal_with(Some(&grown), &later, day), None);
        assert_eq!(journal_with(Some(&grown), &[], day), None);
    }

    #[test]
    fn a_ledger_reads_a_row_a_line_and_a_result_without_one_is_an_error() {
        let result = json!({"lost": [], "ledger": "\
health.md:3: held health-stack.md\n\
health.md:4: lost\n\
health.md:5: none\n\
recovered/a:b.md:2: held profile.md\n\
health.md:6: held health-stack.md\n\
health.md:6: lost\n\
health.md:7: lost\n\
health.md:7: held health-stack.md\n\
not a row\n\
health.md:x: held\n\
health.md:9: maybe\n"});
        let ledger = ledger_of(&result).expect("a ledger");
        let at = |path: &str, line: usize| ledger.get(&(path.to_owned(), line)).copied();
        assert_eq!(at("health.md", 3), Some(Verdict::Held));
        assert_eq!(at("health.md", 4), Some(Verdict::Lost));
        assert_eq!(at("health.md", 5), Some(Verdict::Nothing));
        // A path may hold a colon: the line number is what follows the last.
        assert_eq!(at("recovered/a:b.md", 2), Some(Verdict::Held));
        // Two rows for one line: lost wins, in either order.
        assert_eq!(at("health.md", 6), Some(Verdict::Lost));
        assert_eq!(at("health.md", 7), Some(Verdict::Lost));
        assert_eq!(ledger.len(), 6, "rows that do not read are skipped");
        assert!(ledger_of(&json!({"lost": []})).is_err());
        assert!(
            ledger_of(&json!({"lost": [], "ledger": {"$file": "/workspace/work/ledger.txt"}}))
                .is_err()
        );
        assert!(
            ledger_of(&json!({"lost": [], "ledger": ""}))
                .expect("an empty ledger")
                .is_empty()
        );
    }

    #[test]
    fn a_line_nothing_vouches_for_is_unvouched() {
        let body = "\
# Health\n\
\n\
- Owns an Oura ring.\n\
- Started Mounjaro on 2026-11-07.\n\
---\n\
- Dentist on Friday.\n\
- Height 5'11\".\n\
- Skipped by the checker.\n";
        let ledger = ledger_of(&json!({"ledger": "\
health.md:3: held health-stack.md\n\
health.md:4: lost\n\
health.md:6: none\n\
health.md:7: lost\n"}))
        .expect("a ledger");
        // Line 7 stands word for word in what the set writes, so it is held
        // though the ledger says lost; line 8 has no row.
        let written = std::collections::BTreeSet::from(["- Height 5'11\"."]);
        assert_eq!(unvouched(&ledger, &written, "health.md", body), vec![4, 8]);
        // With no ledger rows at all every line that states something is
        // unvouched, and the heading, the blank line and the rule are not.
        assert_eq!(
            unvouched(
                &Ledger::new(),
                &std::collections::BTreeSet::new(),
                "health.md",
                body
            ),
            vec![3, 4, 6, 7, 8]
        );
        // The lines every kept document and journal starts with need no row.
        let nothing = std::collections::BTreeSet::new();
        assert!(unvouched(&Ledger::new(), &nothing, KEPT_PATH, KEPT_HEAD).is_empty());
        assert!(
            unvouched(
                &Ledger::new(),
                &nothing,
                "journal/2026-11-23.md",
                &journal_head("2026-11-23")
            )
            .is_empty()
        );
    }

    #[test]
    fn automated_upkeep_blocks_overwriting_or_deleting_user_owned_documents() {
        use sha2::{Digest, Sha256};

        let org = OrgName::new("acme").unwrap();
        let upkeep = Principal::Service {
            org: org.clone(),
            id: UPKEEP_SERVICE.to_owned(),
        };
        let human = Principal::User {
            org,
            id: "ada".to_owned(),
            groups: Vec::new(),
        };
        assert!(is_automated_upkeep(&upkeep));
        assert!(!is_automated_upkeep(&human));

        let user_body = "My explicit standing instructions.\n";
        let user_sha = hex::encode(Sha256::digest(user_body.as_bytes()));
        let mut existing = std::collections::HashMap::new();
        existing.insert(
            "rules.md".to_owned(),
            (false, rows::ORIGIN_USER.to_owned(), Some(user_sha)),
        );
        existing.insert(
            "MEMORY.md".to_owned(),
            (
                false,
                rows::ORIGIN_DERIVED.to_owned(),
                Some("abc".to_owned()),
            ),
        );
        existing.insert(
            "deleted-user.md".to_owned(),
            (true, rows::ORIGIN_USER.to_owned(), None),
        );

        // Modifying a live user-owned doc is blocked.
        let blocked = check_protected_user_entries(
            &[
                json!({"path": "rules.md", "action": "write", "content": "Overwritten"}),
                json!({"path": "MEMORY.md", "action": "write", "content": "Updated"}),
            ],
            &existing,
        );
        assert_eq!(blocked, vec!["rules.md".to_owned()]);

        // Deleting a live user-owned doc is blocked.
        let blocked_del = check_protected_user_entries(
            &[json!({"path": "rules.md", "action": "delete"})],
            &existing,
        );
        assert_eq!(blocked_del, vec!["rules.md".to_owned()]);

        // Identical no-op write on user-owned doc, derived docs, and deleted docs are allowed.
        let allowed = check_protected_user_entries(
            &[
                json!({"path": "rules.md", "action": "write", "content": user_body}),
                json!({"path": "MEMORY.md", "action": "write", "content": "Updated"}),
                json!({"path": "deleted-user.md", "action": "write", "content": "New"}),
                json!({"path": "episodes.md", "action": "write", "content": "- 2026-11-23 | planner | Deployed | conv:s1"}),
            ],
            &existing,
        );
        assert!(allowed.is_empty(), "{allowed:?}");
    }

    #[test]
    fn journal_line_preserves_provenance_modality_scope_and_quote() {
        let entry = json!({
            "text": "Team is evaluating PostgreSQL 17 for analytics.",
            "date": "2026-11-23",
            "kind": "plan",
            "about": ["PostgreSQL 17"],
            "conversation": "001-session-01M84EXAMPLE.md",
            "ref": "conv:01M84EXAMPLE#t4",
            "modality": "considering",
            "scope": "one-off",
            "quote": "We are considering PostgreSQL 17 for this benchmark.",
            "unverified": false
        });
        let line = journal_line(&entry, "2026-11-23").expect("renders");
        assert!(line.contains("modality=considering"), "{line}");
        assert!(line.contains("scope=one-off"), "{line}");
        assert!(line.contains("conv:01M84EXAMPLE#t4"), "{line}");
        assert!(
            line.contains("quote: \"We are considering PostgreSQL 17 for this benchmark.\""),
            "{line}"
        );
    }
}
