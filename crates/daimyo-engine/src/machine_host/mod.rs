//! The hosts of a machine instance: a session (roadmap #2–#9) or a swarm
//! (#10b–#20). [`Host`] names which; everything else is shared.
//!
//! A session whose agent declares `sessions.machine` runs one machine
//! instance. Every wake vector — a message, a signal from another machine, an
//! alarm, a state timeout, the end of a turn — is delivered into the
//! instance's durable inbox with provenance the host authenticated (#5).
//! [`pump`] then settles the pure kernel against the pending inbox under the
//! instance's row lock and writes, in one transaction (#6): the snapshot
//! (compare-and-swap), the inbox settlements, a journal row per decision, the
//! timers, and the session effects themselves — the turns, steers and
//! interrupts the decision ordered, queued through the same admission as any
//! turn, with the state's operation, model and narrowed grants (#3, #7). A
//! decision that queues no turn spends no model tokens (#8).
//!
//! Leases, fenced store writes and signals apply in the same transaction on
//! either host; a swarm-scoped lease outside a swarm is refused and the
//! machine hears `lease/refused`. Turns, steers and interrupts are session
//! effects. Context policies reshape the turn's conversation (D9).
//!
//! Layout: [`attach`](self) (attach, close), `delivery` (inbox writes),
//! `pump` (the one-TX settle and apply), `turns` (session effects and the
//! turn-end hook), `swarm` (leases, store writes, signals, emits),
//! `reconcile` (timers, stranded inboxes, outboxed effects), `views`.

#![allow(clippy::result_large_err)]

mod approvals;
mod attach;
pub mod calls;
pub mod continuation;
mod delivery;
pub mod history;
pub mod prepare;
pub(crate) mod pump;
mod reconcile;
mod swarm;
pub mod triggers;
mod turns;
pub(crate) mod views;

use daimyo_store::machines::InstanceRow;
use daimyo_store::sessions;
use daimyo_types::crd::AgentTrust;
use daimyo_types::ids::SessionId;
use daimyo_types::machine::{AuthorKind, Capabilities};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::{Value, json};
use sqlx::PgConnection;

use crate::session::{TurnView, load_row, unavailable};

pub(crate) use attach::{
    CloseError, attach, attach_swarm, close_host, close_host_store, held, instance_of,
    instance_of_host,
};
pub(crate) use delivery::{deliver, deliver_message};
pub(crate) use pump::pump;
pub use reconcile::{run, tick};
pub(crate) use turns::on_turn_settled;
pub(crate) use views::deliver_item;
pub(crate) use views::view_of;
pub use views::{AcceptView, DeliverItem, Delivered, InboxView, MachineView, explain};

// The submodules share one namespace: each reads the others through
// `use super::*`.
#[allow(unused_imports)]
use {approvals::*, attach::*, delivery::*, pump::*, reconcile::*, swarm::*, turns::*, views::*};

/// `host_kind` of a session machine.
pub const HOST: &str = "session";
/// Pending items one pump considers.
pub(super) const PENDING_LIMIT: i64 = 256;
/// Decisions one pump commits before yielding.
pub(super) const MAX_STEPS: usize = 32;
/// Attempts for an outboxed effect before it fails.
pub(super) const EFFECT_ATTEMPTS: i32 = 5;

/// What a pump did.
#[derive(Debug, Default)]
pub struct Pumped {
    /// Turns the decisions queued (or steered), in order.
    pub turns: Vec<TurnView>,
    /// Decisions committed.
    pub decisions: usize,
}

/// What runs a machine: a session or a swarm.
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum Host {
    /// A session machine.
    Session(sessions::SessionRow),
    /// A swarm's collective machine.
    Swarm(daimyo_store::swarms::SwarmRow),
}

impl Host {
    /// The swarm the host belongs to (a member session's, or the swarm itself).
    pub(crate) fn swarm_id(&self) -> Option<&str> {
        match self {
            Host::Session(row) => row.swarm_id.as_deref(),
            Host::Swarm(swarm) => Some(swarm.id.as_str()),
        }
    }
}

pub(super) async fn load_host(
    conn: &mut PgConnection,
    instance: &InstanceRow,
) -> Result<Host, Problem> {
    if instance.host_kind == HOST {
        let session: SessionId = instance
            .host_id
            .parse()
            .map_err(|err: daimyo_types::ids::IdError| internal(err))?;
        return Ok(Host::Session(load_row(conn, &session).await?));
    }
    let swarm: daimyo_types::ids::SwarmId = instance
        .host_id
        .parse()
        .map_err(|err: daimyo_types::ids::IdError| internal(err))?;
    daimyo_store::swarms::get(conn, &swarm)
        .await
        .map_err(unavailable)?
        .map(Host::Swarm)
        .ok_or_else(|| internal(format!("swarm {swarm} is gone")))
}

/// The read-only projections a machine sees beside `data`: its `leases`,
/// and for a swarm (or a member of one) the swarm's `members` and `board`.
pub(super) async fn world(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    host: &Host,
) -> Result<serde_json::Map<String, Value>, Problem> {
    let mut world = serde_json::Map::new();
    let mut leases = serde_json::Map::new();
    for lease in daimyo_store::leases::of_instance(conn, &instance.id)
        .await
        .map_err(unavailable)?
    {
        leases.insert(
            lease.holder_name.clone(),
            json!({"resource": lease.resource, "status": lease.status, "mode": lease.mode,
                   "token": lease.fencing_token}),
        );
    }
    world.insert("leases".to_owned(), Value::Object(leases));
    if let Some(swarm) = host.swarm_id() {
        crate::swarm::machine::project(conn, swarm, &mut world).await?;
    }
    Ok(world)
}

/// The provenance a principal's delivery carries, authenticated by the host:
/// `(author kind, trust, sender)`.
pub fn provenance(principal: &Principal) -> (AuthorKind, AgentTrust, String) {
    match principal {
        Principal::User { .. } => (AuthorKind::User, AgentTrust::Private, principal.sub()),
        Principal::Service { .. } => (AuthorKind::Service, AgentTrust::Private, principal.sub()),
        Principal::Workload { trust, swarm, .. } => (
            if swarm.is_some() {
                AuthorKind::Member
            } else {
                AuthorKind::Service
            },
            *trust,
            principal.sub(),
        ),
    }
}

pub(super) fn trust_str(trust: AgentTrust) -> &'static str {
    match trust {
        AgentTrust::Private => "private",
        AgentTrust::External => "external",
    }
}

pub(super) fn internal(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Internal).with_detail(err.to_string())
}

/// The session's capability ceiling: its own operations and effective grants.
pub fn ceiling(
    operations: impl IntoIterator<Item = String>,
    grants: impl IntoIterator<Item = String>,
) -> Capabilities {
    Capabilities {
        operations: Some(operations.into_iter().collect()),
        grants: Some(grants.into_iter().collect()),
        ..Default::default()
    }
}

/// A stable digest of the pinned definition (revision pinning, #10).
pub fn def_hash(def: &Value) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(def.to_string().as_bytes());
    digest.iter().take(16).map(|b| format!("{b:02x}")).collect()
}
