//! Delivering wake vectors into an instance's durable inbox with the
//! provenance the host authenticated (#5).

use daimyo_store::machines::{self, InstanceRow, NewItem, Receipt};
use daimyo_types::crd::AgentTrust;
use daimyo_types::machine::{AuthorKind, EventKind};
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
use serde_json::Value;
use sqlx::PgConnection;

use crate::session::unavailable;

use super::*;

/// Delivers a message from `principal` into a machine's inbox.
pub(crate) async fn deliver_message(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    principal: &Principal,
    input: &Value,
    key: Option<&str>,
) -> Result<Receipt, Problem> {
    let (author, trust, sender) = provenance(principal);
    deliver(
        conn,
        instance,
        EventKind::Message,
        None,
        input.clone(),
        author,
        trust,
        Some(sender),
        0,
        key.map(|k| format!("message:{k}")),
    )
    .await
}

/// Delivers one item into a machine's inbox (at most once per `dedupe`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn deliver(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    kind: EventKind,
    name: Option<String>,
    payload: Value,
    author: AuthorKind,
    trust: AgentTrust,
    sender: Option<String>,
    hop: u32,
    dedupe: Option<String>,
) -> Result<Receipt, Problem> {
    machines::deliver(
        conn,
        &instance.id,
        &instance.org_id,
        &NewItem {
            id: ulid::Ulid::generate().to_string(),
            kind: kind.as_str().to_owned(),
            name,
            payload,
            author_kind: author.as_str().to_owned(),
            trust: trust_str(trust).to_owned(),
            sender,
            hop: i32::try_from(hop).unwrap_or(i32::MAX),
            dedupe_key: dedupe,
        },
    )
    .await
    .map_err(unavailable)
}
