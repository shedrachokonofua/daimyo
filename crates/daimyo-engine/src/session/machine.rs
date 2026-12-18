//! The `Sessions` API over a session's machine: view, inbox delivery,
//! explain (the host itself is [`crate::machine_host`]).

use chrono::Utc;
use daimyo_machine::eval::InboxItem;
use daimyo_store::machines::{self, InstanceRow};
use daimyo_store::sessions;
use daimyo_types::ids::SessionId;
use daimyo_types::machine::EventKind;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::Value;

use crate::session::{load_row, unavailable};

use crate::machine_host::pump::to_item;
use crate::machine_host::views::*;
use crate::machine_host::*;

impl super::Sessions {
    async fn machine_row(
        &self,
        principal: &Principal,
        id: &SessionId,
        action: daimyo_authz::Action,
    ) -> Result<(sessions::SessionRow, InstanceRow), Problem> {
        let (row, caller, instance) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_row(&mut conn, id).await?;
            let caller = crate::admission::caller_context(&mut conn, principal).await;
            let instance = instance_of(&mut conn, &row.id).await?;
            (row, caller, instance)
        };
        crate::session::authorize_session(&self.deps, principal, action, &row, &caller).await?;
        let instance = instance.ok_or_else(|| no_machine(id))?;
        Ok((row, instance))
    }

    /// `GET /v1/sessions/{id}/machine`: the flat read model (#10).
    pub async fn machine(
        &self,
        principal: &Principal,
        id: &SessionId,
    ) -> Result<MachineView, Problem> {
        let (_, instance) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionRead)
            .await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        view_of(&mut conn, &instance).await
    }

    /// `POST /v1/sessions/{id}/inbox`: delivers a message or signal with the
    /// caller's verified provenance, then settles the machine (#5).
    pub async fn deliver(
        &self,
        principal: &Principal,
        id: &SessionId,
        item: &DeliverItem,
    ) -> Result<Delivered, Problem> {
        let kind = deliverable(&item.kind)?;
        if kind == EventKind::Signal && item.name.as_deref().is_none_or(str::is_empty) {
            return Err(
                Problem::new(ProblemKind::InvalidInput).with_detail("a signal needs a name")
            );
        }
        let (row, instance) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionUse)
            .await?;
        if row.state.is_terminal() {
            return Err(crate::session::closed(id));
        }
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let delivered = deliver_item(&self.deps, &mut tx, principal, &instance, kind, item).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(delivered)
    }

    /// `POST /v1/sessions/{id}/machine/explain`: what the machine would do
    /// with its pending inbox plus `probe`, decided by the same kernel and
    /// written nowhere (#10).
    pub async fn explain_machine(
        &self,
        principal: &Principal,
        id: &SessionId,
        probe: Option<&DeliverItem>,
    ) -> Result<Value, Problem> {
        let (_, instance) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionRead)
            .await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let rows = machines::pending(&mut conn, &instance.id, PENDING_LIMIT)
            .await
            .map_err(unavailable)?;
        let mut items: Vec<InboxItem> = rows.iter().filter_map(to_item).collect();
        crate::machine_host::pump::resolve_wakes(&self.deps, &mut conn, &instance, &mut items)
            .await?;
        let probe_id = "probe".to_owned();
        if let Some(probe) = probe {
            let (author_kind, trust, sender) = provenance(principal);
            items.push(InboxItem {
                id: probe_id.clone(),
                seq: items.last().map_or(0, |i| i.seq) + 1,
                kind: deliverable(&probe.kind)?,
                name: probe.name.clone(),
                payload: probe.input.clone(),
                author_kind,
                trust,
                sender: Some(sender),
                hop: 0,
                at: Utc::now(),
            });
        }
        explain(&instance, &items, probe.map(|_| probe_id.as_str()))
    }
}
