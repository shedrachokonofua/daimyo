//! Machine approvals on the host side (INV-APPROVAL-1).
//!
//! `requestApproval` is decided whole by the kernel and outboxed in the
//! decision's transaction; [`apply_request`] opens the approval in the
//! shared `approvals` table under the instance's lock, idempotent per
//! effect (`<instance>:<journal seq>:<ordinal>`), in the machine's own org
//! and project, assigned to the action's literal assignees or else the
//! swarm's `approvers` or else the machine's owner when that is a user.
//! People resolve it through the ordinary approval API and MCP tool
//! (`daimyo-workflow` `Approvals::resolve`), which delivers its end.
//! [`apply_withdrawal`] retracts a single open request without deciding it.
//! [`cancel_for`] cancels a stopping machine's open approvals, and
//! [`sweep`] expires overdue ones and cancels any a stopped machine left.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use daimyo_kernel::approval::{self, State};
use daimyo_store::machine_approvals::{self as store, Ender, NewMachineApproval};
use daimyo_store::machines::{self, EffectRow, InstanceRow};
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
use serde_json::{Value, json};
use sqlx::PgConnection;

use crate::EngineDeps;
use crate::session::unavailable;

/// Candidates one sweep considers.
const SWEEP_BATCH: i64 = 32;

/// Opens the approval an outboxed `requestApproval` effect asks for.
pub(super) async fn apply_request(
    conn: &mut PgConnection,
    effect: &EffectRow,
) -> Result<Value, String> {
    let body = &effect.effect;
    // Instance first, then approval rows (the module's lock order).
    let Some(instance) = machines::lock(conn, &effect.instance_id)
        .await
        .map_err(|e| e.to_string())?
    else {
        return Ok(json!({"skipped": "machine instance is gone"}));
    };
    if !approval::keeps_open(&instance.status) {
        // A stopped machine opens nothing it could never hear about.
        return Ok(json!({"skipped": instance.status}));
    }
    let strings = |field: &str| -> Vec<String> {
        body[field]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    };
    let key = body["key"].as_str().ok_or("requestApproval without key")?;
    let swarm = host_swarm(conn, &instance).await?;
    let mut assignees = strings("assignees");
    if assignees.is_empty() {
        assignees = default_assignees(conn, &instance, swarm.as_deref()).await?;
    }
    let expires_at = body
        .get("expiresAt")
        .and_then(Value::as_str)
        .map(|at| at.parse::<DateTime<Utc>>().map_err(|e| e.to_string()))
        .transpose()?;
    let opened = store::open(
        conn,
        &NewMachineApproval {
            id: ulid::Ulid::generate().to_string(),
            org: instance.org_id.clone(),
            project: instance.project.clone(),
            instance_id: instance.id.clone(),
            key: key.to_owned(),
            effect: effect.effect_key(),
            title: body["title"].as_str().unwrap_or(key).to_owned(),
            description: body["message"].as_str().map(str::to_owned),
            assignees,
            form: match &body["form"] {
                Value::Null => json!({"type": "object"}),
                form => form.clone(),
            },
            decisions: strings("decisions"),
            expires_at,
            swarm_id: swarm,
        },
    )
    .await
    .map_err(|e| e.to_string())?;
    if opened.created {
        let row = daimyo_store::approvals::get(conn, &opened.id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("the opened approval vanished")?;
        store::emit(conn, &row, &instance.id, key, State::Open)
            .await
            .map_err(|e| e.to_string())?;
    }
    if let Some(bind) = body["bind"].as_str() {
        machines::bind_data(conn, &instance.id, bind, &json!(opened.id))
            .await
            .map_err(|e| e.to_string())?;
        machines::flag(conn, &instance.id)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(json!({"approval": opened.id, "created": opened.created}))
}

/// A withdrawal is an engine cancellation. It confers no authority. Take
/// the same locks as expiry, and deliver the single winning terminal event.
/// Replaying this effect must never touch a later reuse of the same key.
pub(super) async fn apply_withdrawal(
    conn: &mut PgConnection,
    effect: &EffectRow,
) -> Result<Value, String> {
    let key = effect.effect["key"]
        .as_str()
        .ok_or("withdrawApproval without key")?;
    let instance = machines::lock(conn, &effect.instance_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("machine instance is gone")?;
    if !approval::keeps_open(&instance.status) {
        return Ok(json!({"withdrawn": false, "reason": "stopped"}));
    }
    // Different workers can claim the two effects out of order. Never
    // report a completed withdrawal while its request can still open.
    if store::request_pending(conn, effect, key)
        .await
        .map_err(|e| e.to_string())?
    {
        return Err("earlier approval request is still pending".into());
    }
    let Some((id, opened)) = store::open_request(conn, &instance.id, key)
        .await
        .map_err(|e| e.to_string())?
    else {
        return Ok(json!({"withdrawn": false, "reason": "not_open"}));
    };
    if !effect
        .follows(&opened)
        .ok_or("unrecognized approval effect identity")?
    {
        return Ok(json!({"withdrawn": false, "reason": "newer_request"}));
    }
    let Some(row) = store::claim(conn, &id).await.map_err(|e| e.to_string())? else {
        // A resolver already holds the approval lock. Do not invert the
        // lock order or claim its outcome before the transaction commits.
        return Err("approval is being resolved".into());
    };
    let expired = approval::overdue(
        row.expires_at.map(|t| t.timestamp()),
        Utc::now().timestamp(),
    );
    let (event, cause) = if expired {
        (approval::Event::Expire, "expired")
    } else {
        (approval::Event::Cancel, "withdrawn")
    };
    if !end_unanswered(conn, &id, event, cause)
        .await
        .map_err(|e| e.to_string())?
    {
        return Err("claimed approval did not transition".into());
    }
    Ok(json!({"approval": id, "withdrawn": !expired, "reason": cause}))
}

/// Finish a claimed approval and record its sole terminal event in this transaction.
async fn end_unanswered(
    conn: &mut PgConnection,
    id: &str,
    event: approval::Event,
    cause: &str,
) -> daimyo_store::Result<bool> {
    let Some(to) = approval::step(State::Open, event) else {
        return Ok(false);
    };
    let moved = match to {
        State::Expired => daimyo_store::approvals::expire(conn, id).await?,
        State::Canceled => daimyo_store::approvals::cancel(conn, id).await?,
        _ => return Ok(false),
    };
    if moved {
        store::announce(conn, id, to, &Ender::engine(), cause).await?;
    }
    Ok(moved)
}

/// The swarm a machine's approvals belong to: the swarm itself, or a
/// member session's swarm.
async fn host_swarm(
    conn: &mut PgConnection,
    instance: &InstanceRow,
) -> Result<Option<String>, String> {
    if instance.host_kind != super::HOST {
        return Ok(Some(instance.host_id.clone()));
    }
    let session: daimyo_types::ids::SessionId =
        instance.host_id.parse().map_err(|e| format!("{e}"))?;
    Ok(daimyo_store::sessions::get(conn, &session)
        .await
        .map_err(|e| e.to_string())?
        .and_then(|row| row.swarm_id))
}

/// Who resolves an approval whose action names nobody: the swarm's
/// `approvers`, else the machine's owner when that is a user. An approval
/// with no assignee is decided by org policy (Cedar).
async fn default_assignees(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    swarm: Option<&str>,
) -> Result<Vec<String>, String> {
    if let Some(swarm) = swarm {
        let id: daimyo_types::ids::SwarmId = swarm.parse().map_err(|e| format!("{e}"))?;
        if let Some(row) = daimyo_store::swarms::get(conn, &id)
            .await
            .map_err(|e| e.to_string())?
            && !row.approvers.is_empty()
        {
            return Ok(row.approvers);
        }
    }
    let principal: Principal =
        serde_json::from_value(instance.principal.clone()).map_err(|e| e.to_string())?;
    let sub = principal.sub();
    Ok(sub
        .starts_with("user:")
        .then_some(sub)
        .into_iter()
        .collect())
}

/// Cancels the open approvals of a machine that is stopping (closed,
/// completed or failed), in its transaction, under its lock. The machine
/// hears nothing more (INV-INBOX-3); each is announced and audited.
pub(super) async fn cancel_for(
    conn: &mut PgConnection,
    instance_id: &str,
    cause: &str,
) -> Result<(), Problem> {
    let canceled = store::cancel_open(conn, instance_id)
        .await
        .map_err(unavailable)?;
    for row in canceled {
        store::announce(conn, &row.id, State::Canceled, &Ender::engine(), cause)
            .await
            .map_err(unavailable)?;
    }
    Ok(())
}

/// Ends overdue machine approvals (`expired`, delivered to an active
/// machine) and cancels any whose machine stopped. Each in its own
/// transaction, instance first: a busy instance is skipped this round.
/// Returns whether it ended any.
pub(super) async fn sweep(deps: &Arc<EngineDeps>) -> Result<bool, Problem> {
    let candidates = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        store::sweep_candidates(&mut conn, Utc::now(), SWEEP_BATCH)
            .await
            .map_err(unavailable)?
    };
    let mut worked = false;
    for (id, instance_id) in candidates {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let active = match machines::try_lock(&mut tx, &instance_id)
            .await
            .map_err(unavailable)?
        {
            machines::TryLock::Locked(instance) => approval::keeps_open(&instance.status),
            machines::TryLock::Busy => continue,
            machines::TryLock::Missing => false,
        };
        let Some(row) = store::claim(&mut tx, &id).await.map_err(unavailable)? else {
            continue;
        };
        let (event, cause) = if !active {
            (approval::Event::Cancel, "machine_stopped")
        } else if approval::overdue(
            row.expires_at.map(|t| t.timestamp()),
            Utc::now().timestamp(),
        ) {
            (approval::Event::Expire, "expired")
        } else {
            continue;
        };
        let moved = end_unanswered(&mut tx, &id, event, cause)
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        worked |= moved;
    }
    Ok(worked)
}
