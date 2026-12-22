//! Effects only a swarm host carries out: store writes, leases, board
//! items, recruiting, and signals routed between members (#10b–#14, #26).

use daimyo_store::machines::{self, InstanceRow};
use daimyo_types::crd::AgentTrust;
use daimyo_types::machine::{AuthorKind, EventKind};
use daimyo_types::problem::Problem;
use serde_json::{Value, json};
use sqlx::{Acquire, PgConnection};
use tracing::warn;

use crate::EngineDeps;
use crate::session::unavailable;

use super::*;

/// Applies a `storeWrite` in the commit transaction (#26), in a savepoint:
/// the record, its version, receipt, outbox event and subscriber inbox items
/// commit with the transition, or the write rolls back alone and the
/// machine hears `store/refused`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn store_write(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    instance: &InstanceRow,
    store: &str,
    collection: &str,
    record: &str,
    value: &Value,
    op: &str,
    fence: Option<&str>,
    key: &str,
) -> Result<bool, Problem> {
    let mut sp = conn.begin().await.map_err(unavailable)?;
    let result = crate::stores::machine_write(
        deps, &mut sp, instance, store, collection, record, value, op, fence, key,
    )
    .await;
    let (name, payload) = match result {
        Ok(committed) => {
            sp.commit().await.map_err(unavailable)?;
            (
                "written",
                json!({"store": store, "collection": collection, "id": record,
                               "version": committed.version}),
            )
        }
        Err(problem) => {
            sp.rollback().await.map_err(unavailable)?;
            warn!(instance = %instance.id, store, detail = ?problem.detail, "machine store write refused");
            (
                "refused",
                json!({"store": store, "collection": collection, "id": record,
                               "error": problem.detail.clone().unwrap_or_default()}),
            )
        }
    };
    deliver(
        conn,
        instance,
        EventKind::Store,
        Some(name.to_owned()),
        payload,
        AuthorKind::Engine,
        AgentTrust::Private,
        None,
        0,
        Some(format!("store-{name}:{key}")),
    )
    .await?;
    Ok(name == "written")
}

/// Effects a decision adds after its commit: deliveries to other
/// instances (applied from the outbox, so two pumps never wait on each
/// other's row locks) and swarm work.
pub(super) struct Outbox {
    pub(super) seq: i64,
}

impl Outbox {
    pub(super) async fn push(
        &mut self,
        conn: &mut PgConnection,
        instance: &InstanceRow,
        effect: Value,
    ) -> Result<(), Problem> {
        machines::push_effect(conn, &instance.id, &instance.org_id, self.seq, &effect)
            .await
            .map_err(unavailable)?;
        Ok(())
    }
}

/// One `acquireLease`, borrowed from its effect.
pub(super) struct LeaseAsk<'a> {
    pub(super) name: &'a str,
    pub(super) resource: &'a str,
    pub(super) mode: &'a str,
    pub(super) capacity: Option<u32>,
    pub(super) scope: &'a str,
    pub(super) release_on: &'a str,
    pub(super) ttl_secs: Option<u64>,
}

pub(super) fn lease_item(lease: &daimyo_store::leases::LeaseRow, name: &str) -> Value {
    json!({"name": lease.holder_name, "resource": lease.resource, "mode": lease.mode,
           "token": lease.fencing_token, "status": name})
}

/// Tells each new holder of `grants` that it holds its lease: in this
/// transaction for `instance` itself, through the outbox for the others.
pub(super) async fn notify_grants(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    extra: &mut Outbox,
    grants: &[daimyo_store::leases::LeaseRow],
) -> Result<(), Problem> {
    for lease in grants {
        let dedupe = format!("lease:{}:{}", lease.id, lease.fencing_token.unwrap_or(0));
        if lease.holder_instance == instance.id {
            deliver(
                conn,
                instance,
                EventKind::Lease,
                Some("granted".to_owned()),
                lease_item(lease, "granted"),
                AuthorKind::Engine,
                AgentTrust::Private,
                None,
                0,
                Some(dedupe),
            )
            .await?;
        } else {
            let effect = json!({"effect": "deliver", "instance": lease.holder_instance,
                                "kind": "lease", "name": "granted",
                                "payload": lease_item(lease, "granted"), "dedupe": dedupe});
            extra.push(conn, instance, effect).await?;
        }
    }
    Ok(())
}

pub(super) async fn acquire_lease(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    host: &Host,
    extra: &mut Outbox,
    ask: LeaseAsk<'_>,
) -> Result<(), Problem> {
    let scope_id = match ask.scope {
        "org" => Some(instance.org_id.clone()),
        "project" => Some(instance.project.clone()),
        "swarm" => host.swarm_id().map(str::to_owned),
        _ => None,
    };
    let Some(scope_id) = scope_id else {
        // A swarm-scoped lease outside a swarm: refused, and the machine hears it.
        deliver(
            conn,
            instance,
            EventKind::Lease,
            Some("refused".to_owned()),
            json!({"name": ask.name, "resource": ask.resource,
                   "error": format!("no {} scope for this host", ask.scope)}),
            AuthorKind::Engine,
            AgentTrust::Private,
            None,
            0,
            Some(format!("lease-refused:{}:{}", instance.id, ask.name)),
        )
        .await?;
        return Ok(());
    };
    let lease = daimyo_store::leases::acquire(
        conn,
        &daimyo_store::leases::Request {
            id: ulid::Ulid::generate().to_string(),
            org_id: instance.org_id.clone(),
            scope_kind: ask.scope.to_owned(),
            scope_id,
            resource: ask.resource.to_owned(),
            mode: ask.mode.to_owned(),
            capacity: ask.capacity.map(|c| i32::try_from(c).unwrap_or(i32::MAX)),
            holder_instance: instance.id.clone(),
            holder_name: ask.name.to_owned(),
            release_on: ask.release_on.to_owned(),
            ttl_secs: ask.ttl_secs.map(|t| i64::try_from(t).unwrap_or(i64::MAX)),
        },
    )
    .await
    .map_err(unavailable)?;
    if lease.status == "held" {
        notify_grants(conn, instance, extra, std::slice::from_ref(&lease)).await?;
    }
    Ok(())
}

/// Releases an instance's leases (named, by trigger, or all) and grants
/// the waiters they freed.
pub(super) async fn release_leases(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    extra: &mut Outbox,
    name: Option<&str>,
    release_on: Option<&str>,
) -> Result<(), Problem> {
    let released = daimyo_store::leases::release(conn, &instance.id, name, release_on)
        .await
        .map_err(unavailable)?;
    let mut scopes: Vec<(String, String, String)> = released
        .iter()
        .map(|l| (l.org_id.clone(), l.scope_kind.clone(), l.scope_id.clone()))
        .collect();
    scopes.sort();
    scopes.dedup();
    for (org, kind, id) in scopes {
        let grants = daimyo_store::leases::promote(conn, &org, &kind, &id)
            .await
            .map_err(unavailable)?;
        notify_grants(conn, instance, extra, &grants).await?;
    }
    Ok(())
}

/// The machine instance a signal target names, from `instance`'s host:
/// `self`, `swarm` (the host's swarm machine), `session:<id>`, or a member
/// alias of the host's swarm.
/// A member's machine, or the member itself when it runs none.
pub(super) async fn member_target(
    conn: &mut PgConnection,
    session: &str,
    alias: &str,
) -> Result<Target, Problem> {
    Ok(
        match machines::get_by_host(conn, HOST, session)
            .await
            .map_err(unavailable)?
            .filter(|t| matches!(t.status.as_str(), "active" | "faulted"))
        {
            Some(machine) => Target::Machine(machine.id),
            None => Target::Member(alias.to_owned()),
        },
    )
}

pub(super) async fn resolve_target(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    host: &Host,
    to: &str,
) -> Result<Target, Problem> {
    if to == "self" || to == instance.host_id || to == format!("session:{}", instance.host_id) {
        return Ok(Target::Machine(instance.id.clone()));
    }
    if to == "swarm" {
        let Some(swarm) = host.swarm_id() else {
            return Ok(Target::None);
        };
        return Ok(machines::get_by_host(conn, "swarm", swarm)
            .await
            .map_err(unavailable)?
            .filter(|t| matches!(t.status.as_str(), "active" | "faulted"))
            .map_or(Target::None, |t| Target::Machine(t.id)));
    }
    if let Some(session) = to.strip_prefix("session:") {
        return Ok(machines::get_by_host(conn, HOST, session)
            .await
            .map_err(unavailable)?
            .filter(|t| t.org_id == instance.org_id)
            .map_or(Target::None, |t| Target::Machine(t.id)));
    }
    let Some(swarm) = host.swarm_id() else {
        return Ok(Target::None);
    };
    // `role:<name>` reaches every member of a role; `topic:<name>` every
    // machine in the swarm (members and the swarm's own), which ignore it
    // unless they handle the signal (#13).
    if let Some(role) = to.strip_prefix("role:") {
        let mut targets = Vec::new();
        for member in machines::swarm_members(conn, swarm)
            .await
            .map_err(unavailable)?
            .into_iter()
            .filter(|m| crate::swarm::machine::alias_in_role(&m.alias, role))
        {
            targets.push(member_target(conn, &member.session_id, &member.alias).await?);
        }
        return Ok(Target::Many(targets));
    }
    if to.strip_prefix("topic:").is_some() {
        let mut targets = Vec::new();
        for member in machines::swarm_members(conn, swarm)
            .await
            .map_err(unavailable)?
        {
            if let Target::Machine(id) =
                member_target(conn, &member.session_id, &member.alias).await?
                && id != instance.id
            {
                targets.push(Target::Machine(id));
            }
        }
        if let Some(own) = machines::get_by_host(conn, "swarm", swarm)
            .await
            .map_err(unavailable)?
            .filter(|t| matches!(t.status.as_str(), "active" | "faulted") && t.id != instance.id)
        {
            targets.push(Target::Machine(own.id));
        }
        return Ok(Target::Many(targets));
    }
    let swarm_id: daimyo_types::ids::SwarmId = swarm
        .parse()
        .map_err(|err: daimyo_types::ids::IdError| internal(err))?;
    let Some(member) = daimyo_store::swarms::find_member_by_alias(conn, &swarm_id, to)
        .await
        .map_err(unavailable)?
    else {
        return Ok(Target::None);
    };
    Ok(
        match machines::get_by_host(conn, HOST, &member.id)
            .await
            .map_err(unavailable)?
            .filter(|t| matches!(t.status.as_str(), "active" | "faulted"))
        {
            Some(machine) => Target::Machine(machine.id),
            // A member without a machine hears the signal as a swarm message.
            None => Target::Member(to.to_owned()),
        },
    )
}

pub(super) enum Target {
    Machine(String),
    Member(String),
    Many(Vec<Target>),
    None,
}

/// Routes a machine's signal (#13): into another machine's inbox with
/// machine provenance and the causal hop, or to a plain member as a
/// swarm message.
#[allow(clippy::too_many_arguments)]
pub(super) async fn signal(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    host: &Host,
    extra: &mut Outbox,
    to: &str,
    name: &str,
    input: &Value,
    hop: u32,
    key: &str,
) -> Result<(), Problem> {
    let sender = format!("{}:{}", instance.host_kind, instance.host_id);
    // One causal hop cap across vectors (#13): machine signals, swarm
    // messages and board wakes share the swarm's `maxHops`.
    if let Some(swarm) = host.swarm_id() {
        let cap: Option<i32> = sqlx::query_scalar("SELECT max_hops FROM swarms WHERE id = $1")
            .bind(swarm)
            .fetch_optional(&mut *conn)
            .await
            .map_err(unavailable)?;
        if let Some(cap) = cap
            && i64::from(hop) > i64::from(cap)
        {
            warn!(instance = %instance.id, to, hop, cap, "signal dropped past the swarm hop cap");
            return Ok(());
        }
    }
    let target = resolve_target(conn, instance, host, to).await?;
    let targets = match target {
        Target::Many(all) => all,
        one => vec![one],
    };
    for (n, target) in targets.into_iter().enumerate() {
        let key = if n == 0 {
            key.to_owned()
        } else {
            format!("{key}:{n}")
        };
        route_signal(
            conn, instance, extra, target, to, name, input, hop, &key, &sender,
        )
        .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn route_signal(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    extra: &mut Outbox,
    target: Target,
    to: &str,
    name: &str,
    input: &Value,
    hop: u32,
    key: &str,
    sender: &str,
) -> Result<(), Problem> {
    let sender = sender.to_owned();
    match target {
        Target::Machine(target) if target == instance.id => {
            deliver(
                conn,
                instance,
                EventKind::Signal,
                Some(name.to_owned()),
                input.clone(),
                AuthorKind::Machine,
                AgentTrust::Private,
                Some(sender),
                hop,
                Some(format!("signal:{key}")),
            )
            .await?;
        }
        Target::Machine(target) => {
            let effect = json!({"effect": "deliver", "instance": target, "kind": "signal",
                                "name": name, "payload": input, "sender": sender, "hop": hop,
                                "author": "machine", "dedupe": format!("signal:{key}")});
            extra.push(conn, instance, effect).await?;
        }
        Target::Member(alias) => {
            let effect = json!({"effect": "post", "to": alias, "name": name, "input": input,
                                "hop": hop, "key": key});
            extra.push(conn, instance, effect).await?;
        }
        Target::Many(_) => warn!(instance = %instance.id, to, "nested signal fan-out"),
        Target::None => warn!(instance = %instance.id, to, "signal target runs no machine"),
    }
    Ok(())
}

/// Publishes an observer event on the org's machine subject.
pub(super) async fn emit(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    name: &str,
    input: &Value,
) -> Result<(), Problem> {
    let event = daimyo_types::events::CloudEvent::new(
        format!("/orgs/{}/projects/{}", instance.org_id, instance.project),
        format!("sessions/{}/machine", instance.host_id),
        "daimyo.machine.v1",
        instance.journal_seq,
        json!({"session": instance.host_id, "state": instance.state, "name": name, "input": input}),
    );
    let subject = format!(
        "daimyo.{}.machines.{}",
        daimyo_types::events::subject_token(&instance.org_id),
        daimyo_types::events::subject_token(&instance.host_id)
    );
    daimyo_store::outbox::insert(
        conn,
        &instance.org_id,
        &subject,
        &serde_json::to_value(event).map_err(internal)?,
    )
    .await
    .map_err(unavailable)?;
    Ok(())
}
