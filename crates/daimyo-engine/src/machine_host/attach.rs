//! Attaching a machine instance to its host (a session or a swarm) and
//! closing it with the host.

use chrono::Utc;
use daimyo_machine::eval::{HostContext, InboxItem, Snapshot};
use daimyo_store::machines::{self, InstanceRow, Receipt};
use daimyo_store::sessions;
use daimyo_types::crd::AgentTrust;
use daimyo_types::ids::SessionId;
use daimyo_types::machine::{AuthorKind, Capabilities, EventKind, MachineDef};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::{Value, json};
use sqlx::PgConnection;

use crate::EngineDeps;
use crate::session::{TurnView, unavailable};

use super::*;

/// Attaches a machine to a session being created, in its transaction, and
/// delivers `first` (the creation message, if any) as its first item. The
/// machine's `input` is that message.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn attach(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
    def: &MachineDef,
    ceiling: Capabilities,
    first: Option<&Value>,
    key: &str,
) -> Result<Option<TurnView>, Problem> {
    let input = first.cloned().unwrap_or_else(|| json!({}));
    let host = HostContext {
        now: Utc::now(),
        ceiling: ceiling.clone(),
    };
    let start = daimyo_machine::start(def, input, &host).map_err(|err| {
        Problem::new(ProblemKind::InvalidInput).with_detail(format!("session machine: {err}"))
    })?;
    let def_value = serde_json::to_value(def).map_err(internal)?;
    let instance = InstanceRow {
        id: ulid::Ulid::generate().to_string(),
        org_id: row.org_id.clone(),
        project: row.project.clone(),
        host_kind: HOST.to_owned(),
        host_id: row.id.clone(),
        def_hash: def_hash(&def_value),
        def: def_value,
        revision: Some(row.revision.clone()),
        // The pre-start snapshot: `commit` below moves it to the start.
        snapshot: Value::Null,
        state: String::new(),
        status: "active".to_owned(),
        ceiling: serde_json::to_value(&ceiling).map_err(internal)?,
        principal: serde_json::to_value(principal).map_err(internal)?,
        turn_task: None,
        roles: json!({}),
        version: 0,
        journal_seq: 0,
        needs_pump: true,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    machines::insert(
        conn,
        &machines::NewInstance {
            id: instance.id.clone(),
            org_id: instance.org_id.clone(),
            project: instance.project.clone(),
            host_kind: HOST.to_owned(),
            host_id: instance.host_id.clone(),
            def: instance.def.clone(),
            def_hash: instance.def_hash.clone(),
            revision: instance.revision.clone(),
            snapshot: serde_json::to_value(&start.snapshot).map_err(internal)?,
            state: start.snapshot.state.clone(),
            ceiling: instance.ceiling.clone(),
            principal: instance.principal.clone(),
        },
    )
    .await
    .map_err(unavailable)?;
    let mut instance = machines::lock(conn, &instance.id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| internal("machine instance vanished"))?;
    let mut out = Pumped::default();
    let mut host = Host::Session(row.clone());
    apply_decision(
        Some(deps),
        conn,
        &mut instance,
        &mut host,
        principal,
        &start,
        &mut out,
    )
    .await?;
    if let Some(first) = first {
        deliver_message(conn, &instance, principal, first, Some(key)).await?;
    }
    let more = pump_locked(deps, conn, instance, &mut host).await?;
    out.turns.extend(more.turns);
    Ok(out.turns.into_iter().next())
}

/// The answer to a message the machine accepted without starting a turn:
/// a `conflict` naming the inbox item, so a caller can follow it at
/// `GET /v1/sessions/{id}/machine`.
pub(crate) fn held(session: &SessionId, receipt: &Receipt) -> Problem {
    Problem::new(ProblemKind::Conflict)
        .with_detail(format!(
            "session {session} runs a machine that holds this message in its inbox"
        ))
        .with_extra("code", json!("machine_held"))
        .with_extra("inboxItem", json!(receipt.id))
        .with_extra("inboxSeq", json!(receipt.seq))
        .with_extra("duplicate", json!(receipt.duplicate))
}

/// The machine a host runs, if any.
pub(crate) async fn instance_of_host(
    conn: &mut PgConnection,
    host_kind: &str,
    host_id: &str,
) -> Result<Option<InstanceRow>, Problem> {
    machines::get_by_host(conn, host_kind, host_id)
        .await
        .map_err(unavailable)
}

/// Attaches a collective machine to a swarm, in the caller's transaction,
/// and settles its start (#11).
pub(crate) async fn attach_swarm(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    swarm: daimyo_store::swarms::SwarmRow,
    def: &MachineDef,
    roles: &Value,
    input: Value,
) -> Result<InstanceRow, Problem> {
    let ceiling = crate::swarm::machine::swarm_ceiling();
    let def_value = serde_json::to_value(def).map_err(internal)?;
    let id = ulid::Ulid::generate().to_string();
    let host = Host::Swarm(swarm.clone());
    // The start sees the swarm as it is: members and board in scope.
    let probe = InstanceRow {
        id: id.clone(),
        org_id: swarm.org_id.clone(),
        project: swarm.project.clone(),
        host_kind: "swarm".to_owned(),
        host_id: swarm.id.clone(),
        def: def_value.clone(),
        def_hash: def_hash(&def_value),
        revision: None,
        snapshot: Value::Null,
        state: String::new(),
        status: "active".to_owned(),
        ceiling: serde_json::to_value(&ceiling).map_err(internal)?,
        principal: serde_json::to_value(principal).map_err(internal)?,
        turn_task: None,
        roles: roles.clone(),
        version: 0,
        journal_seq: 0,
        needs_pump: true,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let world = world(conn, &probe, &host).await?;
    let start = daimyo_machine::eval::start_in(
        def,
        input,
        &HostContext {
            now: Utc::now(),
            ceiling: ceiling.clone(),
        },
        world,
    )
    .map_err(|err| {
        Problem::new(ProblemKind::InvalidInput).with_detail(format!("swarm machine: {err}"))
    })?;
    machines::insert(
        conn,
        &machines::NewInstance {
            id: id.clone(),
            org_id: probe.org_id.clone(),
            project: probe.project.clone(),
            host_kind: "swarm".to_owned(),
            host_id: probe.host_id.clone(),
            def: def_value,
            def_hash: probe.def_hash.clone(),
            revision: None,
            snapshot: serde_json::to_value(&start.snapshot).map_err(internal)?,
            state: start.snapshot.state.clone(),
            ceiling: probe.ceiling.clone(),
            principal: probe.principal.clone(),
        },
    )
    .await
    .map_err(unavailable)?;
    machines::set_roles(conn, &id, roles)
        .await
        .map_err(unavailable)?;
    let mut instance = machines::lock(conn, &id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| internal("machine instance vanished"))?;
    let mut host = host;
    let mut out = Pumped::default();
    apply_decision(
        Some(deps),
        conn,
        &mut instance,
        &mut host,
        principal,
        &start,
        &mut out,
    )
    .await?;
    pump_locked(deps, conn, instance, &mut host).await?;
    machines::get(conn, &id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| internal("machine instance vanished"))
}

/// Closes the machine of a closing host, in the host's close transaction
/// (#20): the machine hears `external`/`closing` and takes one bounded
/// settle — its compensating board settlements, signals and lease
/// releases are journaled and applied — then it is closed and every lease
/// it holds or awaits is released to the next waiter. No turn starts.
pub(crate) async fn close_host(
    conn: &mut PgConnection,
    host_kind: &str,
    host_id: &str,
) -> Result<(), Problem> {
    close_host_store(conn, host_kind, host_id)
        .await
        .map_err(|err| match err {
            CloseError::Store(e) => unavailable(e),
            CloseError::Host(p) => *p,
        })
}

pub(crate) enum CloseError {
    Store(daimyo_store::StoreError),
    Host(Box<Problem>),
}
impl From<Problem> for CloseError {
    fn from(p: Problem) -> Self {
        Self::Host(Box::new(p))
    }
}
impl From<daimyo_store::StoreError> for CloseError {
    fn from(e: daimyo_store::StoreError) -> Self {
        Self::Store(e)
    }
}

pub(crate) async fn close_host_store(
    conn: &mut PgConnection,
    host_kind: &str,
    host_id: &str,
) -> Result<(), CloseError> {
    // Stores scoped to the host close with it and lose every grant (#22):
    // the epoch bump retires the engine's, and the database's are revoked
    // here (they outlived the store before; found by the `grants` model).
    let closed = daimyo_store::data_stores::close_scope(conn, host_kind, host_id).await?;
    if !closed.is_empty() && crate::stores::cedar::detect(conn).await.cedar {
        for (org, store) in &closed {
            crate::stores::cedar::revoke_store_checked(conn, org, store, None)
                .await
                .map_err(daimyo_store::StoreError::from)?;
        }
    }
    let Some(instance) = machines::get_by_host(conn, host_kind, host_id).await? else {
        return Ok(());
    };
    let Some(mut instance) = machines::lock(conn, &instance.id).await? else {
        return Ok(());
    };
    // A full inbox of parked events must not hide the closing signal.
    machines::reject_pending(conn, &instance.id, "host closing").await?;
    machines::cancel_dispatch(conn, &instance.id, None).await?;
    // A supervised child may capture results during shutdown, but must
    // never start another entry action from the closing notification.
    if instance.status == "active" && instance.def["version"] != 2 {
        deliver(
            conn,
            &instance,
            EventKind::External,
            Some("closing".to_owned()),
            json!({"host": format!("{host_kind}:{host_id}")}),
            AuthorKind::Engine,
            AgentTrust::Private,
            None,
            0,
            Some(format!("closing:{}", instance.id)),
        )
        .await?;
        instance.version = machines::get(conn, &instance.id)
            .await?
            .map_or(instance.version, |i| i.version);
        let mut host = load_host(conn, &instance).await?;
        let def: MachineDef = serde_json::from_value(instance.def.clone()).map_err(internal)?;
        let mut snap: Snapshot =
            serde_json::from_value(instance.snapshot.clone()).map_err(internal)?;
        snap.world = world(conn, &instance, &host).await?;
        let principal: Principal =
            serde_json::from_value(instance.principal.clone()).map_err(internal)?;
        let items: Vec<InboxItem> = machines::pending(conn, &instance.id, PENDING_LIMIT)
            .await?
            .iter()
            .filter_map(to_item)
            .collect();
        let host_ctx = HostContext {
            now: Utc::now(),
            ceiling: serde_json::from_value(instance.ceiling.clone()).map_err(internal)?,
        };
        if let Ok(decisions) = daimyo_machine::settle(&def, &snap, &items, &host_ctx, MAX_STEPS) {
            let mut out = Pumped::default();
            for decision in &decisions {
                apply_decision(
                    None,
                    conn,
                    &mut instance,
                    &mut host,
                    &principal,
                    decision,
                    &mut out,
                )
                .await?;
            }
        }
    }
    // Any item still pending (for example an unhandled external/closing) will
    // never be evaluated once the host closes.
    machines::reject_pending(conn, &instance.id, "host closing").await?;
    let mut extra = Outbox {
        seq: instance.journal_seq,
    };
    release_leases(conn, &instance, &mut extra, None, None).await?;
    machines::close(conn, host_kind, host_id).await?;
    // Closed first, so the machine hears none of its cancellations.
    cancel_for(conn, &instance.id, "machine_closed").await?;
    Ok(())
}

/// The active machine of a session, if it runs one.
pub(crate) async fn instance_of(
    conn: &mut PgConnection,
    session: &str,
) -> Result<Option<InstanceRow>, Problem> {
    machines::get_by_host(conn, HOST, session)
        .await
        .map_err(unavailable)
}
