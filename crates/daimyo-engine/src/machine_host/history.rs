//! Restoring a controller is a decision, never a replay of entry actions.
//! The host supplies authorization and its lock. The machine lock serializes
//! the cut with inbox delivery, timer delivery and the normal pump.
use super::{def_hash, internal};
use crate::session::unavailable;
use daimyo_machine::eval::Snapshot;
use daimyo_store::{
    execution,
    machines::{self, InstanceRow},
};
use daimyo_types::{
    machine::MachineDef,
    principal::Principal,
    problem::{Problem, ProblemKind},
};
use serde_json::{Value, json};
use sqlx::PgConnection;

/// Host-scoped execution commands. A missing preflight token means dry run.
#[derive(serde::Deserialize)]
#[serde(tag = "action", rename_all = "camelCase", deny_unknown_fields)]
#[allow(missing_docs)]
pub enum Request {
    History {
        #[serde(default)]
        after: i64,
    },
    Checkpoint,
    Simulate {
        checkpoint: i64,
        kind: String,
        name: Option<String>,
        input: Value,
    },
    Replay {
        checkpoint: i64,
        after: Option<i64>,
    },
    Restore {
        checkpoint: i64,
        token: Option<String>,
    },
    Upgrade {
        machine: Box<MachineDef>,
        token: Option<String>,
    },
    Reconcile {
        effect: i64,
        ok: bool,
        result: Value,
        evidence: String,
    },
}

fn conflict(s: &str) -> Problem {
    Problem::new(ProblemKind::Conflict).with_detail(s.to_owned())
}

async fn quiet(conn: &mut PgConnection, id: &str) -> Result<Value, Problem> {
    execution::boundary(conn,id).await.map_err(unavailable)?.ok_or_else(|| conflict(
        "execution must be idle with no pending inbox, effects, approvals, timers, leases, live mounts or turns; check history for uncertain calls"))
}

pub(crate) async fn execute(
    deps: &std::sync::Arc<crate::EngineDeps>,
    conn: &mut PgConnection,
    id: &str,
    principal: &Principal,
    request: Request,
) -> Result<Value, Problem> {
    let current = machines::lock(conn, id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
    let actor = principal.sub();
    match request {
        Request::History { after } => execution::history(conn, id, after)
            .await
            .map_err(unavailable),
        Request::Simulate {
            checkpoint,
            kind,
            name,
            input,
        } => {
            let prior = execution::recorded(conn, id, checkpoint)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
            let mut instance = current;
            instance.snapshot = prior["snapshot"].clone();
            instance.def = prior["definition"].clone();
            let (author_kind, trust, sender) = super::provenance(principal);
            let item = daimyo_machine::eval::InboxItem {
                id: "probe".into(),
                seq: prior["inbox_watermark"].as_i64().unwrap_or_default() + 1,
                kind: super::views::deliverable(&kind)?,
                name,
                payload: input,
                author_kind,
                trust,
                sender: Some(sender),
                hop: 0,
                at: chrono::Utc::now(),
            };
            super::views::explain(&instance, &[item], Some("probe"))
        }
        Request::Replay { checkpoint, after } => {
            let prior = execution::recorded(conn, id, checkpoint)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
            let start = prior["journal_seq"]
                .as_i64()
                .ok_or_else(|| internal("checkpoint missing journal sequence"))?;
            let decisions = execution::replay(conn, id, start.max(after.unwrap_or_default()))
                .await
                .map_err(unavailable)?;
            Ok(
                json!({"checkpoint":checkpoint,"state":prior["snapshot"]["state"],"journal":start,"decisions":decisions}),
            )
        }
        Request::Reconcile {
            effect,
            ok,
            result,
            evidence,
        } => {
            if evidence.trim().is_empty() || evidence.len() > 2048 {
                return Err(conflict("reconciliation requires evidence of the outcome"));
            }
            let (claim, canceled) = execution::reconcile(conn, id, effect, ok, &actor, &evidence)
                .await
                .map_err(|e| match e {
                    daimyo_store::StoreError::StaleState => {
                        conflict("no matching uncertain operation")
                    }
                    e => unavailable(e),
                })?;
            let key = format!("{}:{}:{}", id, claim.journal_seq, claim.ordinal);
            // An operator can verify a remote outcome after shutdown, but
            // it must never advance a replacement turn.
            if !canceled {
                super::calls::deliver_end(
                    conn,
                    &claim,
                    &claim.effect,
                    &key,
                    ok,
                    result,
                    (!ok).then(|| "reconciled failure".into()),
                )
                .await?;
            }
            Ok(json!({"key":key,"ok":ok}))
        }
        Request::Checkpoint => {
            let cut = quiet(conn, id).await?;
            let checkpoint = execution::checkpoint(conn, id, &cut)
                .await
                .map_err(unavailable)?;
            Ok(json!({"checkpoint":checkpoint,"epoch":cut["epoch"],"journal":cut["journal"]}))
        }
        Request::Restore { checkpoint, token } => {
            restore(
                deps,
                conn,
                principal,
                &current,
                checkpoint,
                token.as_deref(),
                None,
            )
            .await
        }
        Request::Upgrade { machine, token } => {
            if current.host_kind != "swarm"
                || current.principal != serde_json::to_value(principal).map_err(internal)?
            {
                return Err(Problem::new(ProblemKind::PolicyDenied)
                    .with_detail("only the attaching swarm principal may replace its graph"));
            }
            let spec = crate::swarm::machine::SwarmMachineSpec {
                machine: (*machine).clone(),
                roles: Default::default(),
                input: Value::Null,
                grants_from: machines::call_grants_from(conn, id)
                    .await
                    .map_err(unavailable)?,
            };
            let mut issues = daimyo_machine::validate::errors(&daimyo_machine::validate(
                &machine,
                &Default::default(),
            ));
            issues.extend(daimyo_machine::validate::host_gaps(&machine));
            issues.extend(crate::swarm::machine::swarm_turn_actions(&machine));
            issues.extend(crate::swarm::machine::validate_calls(&spec));
            if !issues.is_empty() {
                return Err(
                    Problem::new(ProblemKind::InvalidInput).with_extra("issues", json!(issues))
                );
            }
            let mut cut = execution::upgrade_boundary(conn, id)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| conflict("swarm must finish processing new events, effects, timers and leases before upgrade"))?;
            let previous: MachineDef =
                serde_json::from_value(current.def.clone()).map_err(internal)?;
            let old = previous
                .states
                .get(&current.state)
                .ok_or_else(|| conflict("missing current state"))?;
            let new = machine
                .states
                .get(&current.state)
                .ok_or_else(|| conflict("missing target state"))?;
            // Decisions and form values do not exist yet. Preserve each
            // matcher and guard, including ordered fallback handlers.
            for approval in cut["approvals"]
                .as_array()
                .ok_or_else(|| conflict("invalid approval cut"))?
            {
                let key = approval[1]
                    .as_str()
                    .ok_or_else(|| conflict("approval lacks a key"))?;
                let matchers = |state: &daimyo_types::machine::StateDef| {
                    state
                        .on
                        .iter()
                        .filter(|h| {
                            h.event.kind == daimyo_types::machine::EventKind::ApprovalResolved
                                && h.event.name.as_deref().is_none_or(|pattern| {
                                    daimyo_machine::caps::covers(pattern, key)
                                })
                        })
                        .map(|h| {
                            (
                                h.event.clone(),
                                h.when.clone(),
                                h.consume,
                                h.order_by.clone(),
                                h.supersede_through.clone(),
                            )
                        })
                        .collect::<Vec<_>>()
                };
                let prior = matchers(old);
                if prior.is_empty() || prior != matchers(new) {
                    return Err(conflict(
                        "upgrade must preserve pending approval matchers and guards",
                    ));
                }
            }
            // Retain the graph for inspection and replay. A later restore
            // cannot reproduce live approval identities or parked receipts.
            if cut["approvals"] != json!([]) || cut["parkedExternal"] != 0 {
                cut["resources"]["previewOnly"] = json!(true);
            }
            let plan = json!({"upgrade":current.def_hash, "preserveApprovals":cut["approvals"], "parkedExternal":cut["parkedExternal"]});
            let snapshot = serde_json::from_value(current.snapshot.clone()).map_err(internal)?;
            transition(
                conn,
                &current,
                &machine,
                snapshot,
                None,
                &actor,
                cut,
                plan,
                token.as_deref(),
                false,
            )
            .await
        }
    }
}

/// Called inside the existing authorized session revision transaction.
pub(crate) async fn upgrade_session(
    conn: &mut PgConnection,
    id: &str,
    principal: &Principal,
    def: &MachineDef,
    revision: &str,
) -> Result<(), Problem> {
    let current = machines::lock(conn, id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
    let cut = quiet(conn, id).await?;
    let snapshot = serde_json::from_value(current.snapshot.clone()).map_err(internal)?;
    transition(
        conn,
        &current,
        def,
        snapshot,
        Some(revision),
        &principal.sub(),
        cut,
        json!({"upgrade":current.def_hash}),
        None,
        true,
    )
    .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn transition(
    conn: &mut PgConnection,
    current: &InstanceRow,
    def: &MachineDef,
    mut snapshot: Snapshot,
    revision: Option<&str>,
    actor: &str,
    cut: Value,
    plan: Value,
    token: Option<&str>,
    session_upgrade: bool,
) -> Result<Value, Problem> {
    let before: Snapshot = serde_json::from_value(current.snapshot.clone()).map_err(internal)?;
    if snapshot.completed
        || snapshot.turn_in_flight
        || before.turn_in_flight
        || def
            .states
            .get(&snapshot.state)
            .is_none_or(|s| s.terminal || s.timeout.is_some())
    {
        return Err(conflict(
            "target must retain a waiting state without an entry timeout",
        ));
    }
    daimyo_machine::eval::check_data(def, &snapshot.data).map_err(|s| conflict(&s))?;
    snapshot.visit = before
        .visit
        .checked_add(1)
        .ok_or_else(|| conflict("visit overflow"))?;
    snapshot.transitions = before.transitions;
    let graph = serde_json::to_value(def).map_err(internal)?;
    let hash = def_hash(&graph);
    let expected = def_hash(&json!([actor, current.id, cut, plan, hash, revision]));
    if !session_upgrade {
        let Some(token) = token else {
            return Ok(
                json!({"dryRun":true,"plan":plan,"token":expected,"state":snapshot.state,"definition":hash}),
            );
        };
        if token != expected {
            return Err(conflict("execution changed; repeat preflight"));
        }
    }
    let backup = execution::checkpoint(conn, &current.id, &cut)
        .await
        .map_err(unavailable)?;
    let commit = machines::Commit {
        expected_version: current.version,
        snapshot: serde_json::to_value(&snapshot).map_err(internal)?,
        state: snapshot.state,
        status: "active".into(),
        from_state: current.state.clone(),
        handler: None,
        settled: vec![],
        effects: json!([]),
        outbox: vec![],
        timers: vec![],
        data: snapshot.data,
        trace: json!([{"plan":plan,"actor":actor,"before":backup,"definition":hash,"revision":revision}]),
        trace_dropped: 0,
        needs_pump: true,
    };
    let seq = machines::commit(conn, current, &commit)
        .await
        .map_err(unavailable)?;
    machines::repin(
        conn,
        &current.id,
        &graph,
        &hash,
        revision,
        &commit.snapshot,
        &commit.state,
    )
    .await
    .map_err(unavailable)?;
    Ok(
        json!({"journal":seq,"before":backup,"state":commit.state,"epoch":cut["epoch"].as_i64().unwrap_or_default()+1}),
    )
}

/// A version can move back only on a still-authorized writable mount.
/// Never re-add a removed mount or broaden its mode from old metadata.
async fn mount_plan(
    conn: &mut PgConnection,
    current: &InstanceRow,
    target: &Value,
    now: &Value,
) -> Result<Option<Vec<daimyo_store::vfs::MountRow>>, Problem> {
    if target == now {
        return Ok(None);
    }
    let mut rows = daimyo_store::vfs::mounts(conn, &current.org_id, &current.host_id)
        .await
        .map_err(unavailable)?;
    let prior = target
        .as_array()
        .ok_or_else(|| conflict("mount set changed"))?;
    if rows.len() != prior.len() {
        return Err(conflict("mount set changed"));
    }
    for (row, old) in rows.iter_mut().zip(prior) {
        let version = serde_json::from_value(old[3].clone()).map_err(internal)?;
        if row.live_epoch.is_some()
            || old[0] != row.path
            || old[1] != row.source_kind
            || old[2] != json!(row.source_name)
            || old[4] != row.mode
            || old[5] != row.exclusions
            || (version != row.version && row.mode != "rw")
        {
            return Err(conflict("mount authority or writer changed"));
        }
        row.version = version;
    }
    Ok(Some(rows))
}

/// A cross-turn commit is available only inside the host rewind transaction.
/// The preview and commit fingerprint the same target and active branch.
pub(crate) async fn restore(
    deps: &std::sync::Arc<crate::EngineDeps>,
    conn: &mut PgConnection,
    principal: &Principal,
    current: &InstanceRow,
    checkpoint: i64,
    token: Option<&str>,
    rewind_turn: Option<u32>,
) -> Result<Value, Problem> {
    let id = &current.id;
    let actor = principal.sub();
    let cut = quiet(conn, id).await?;
    let prior = execution::recorded(conn, id, checkpoint)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
    let target = &prior["resources"];
    if target["previewOnly"] == true {
        return Err(conflict(
            "upgrade history includes live approvals or deliveries and cannot be restored",
        ));
    }
    let now = &cut["resources"];
    let cross_turn = target["turn"] != now["turn"];
    if target["docs"] != now["docs"] || (!cross_turn && target["workspace"] != now["workspace"]) {
        return Err(conflict(
            "workspace or DocStore changed outside a restorable turn",
        ));
    }
    if cross_turn
        && (target["turn"].as_u64() >= now["turn"].as_u64() || current.host_kind != "session")
    {
        return Err(conflict("checkpoint is outside the active transcript"));
    }
    if (cross_turn && token.is_some() && rewind_turn.is_none())
        || rewind_turn.is_some_and(|turn| target["turn"] != turn || !cross_turn)
    {
        return Err(conflict(
            "use :rewind at the checkpoint turn with the preview token",
        ));
    }
    let stores = crate::stores::DataStores::new(deps.clone());
    let changes = stores
        .plan_restoration(
            conn,
            principal,
            &current.host_id,
            &target["records"],
            &now["records"],
        )
        .await?;
    let mounts = mount_plan(conn, current, &target["mounts"], &now["mounts"]).await?;
    let def = serde_json::from_value(current.def.clone()).map_err(internal)?;
    let snapshot = serde_json::from_value(prior["snapshot"].clone()).map_err(internal)?;
    let plan = json!({"restore":checkpoint,"rewindToTurn":cross_turn.then_some(&target["turn"]),"records":changes.len(),"mounts":mounts.is_some(),"acknowledgeAfter":prior["effect_watermark"],"through":cut["effects"],"sharedState":"preserved"});
    let revision = current.revision.clone();
    let report = transition(
        conn,
        current,
        &def,
        snapshot,
        revision.as_deref(),
        &actor,
        cut,
        plan,
        token,
        false,
    )
    .await?;
    if token.is_some() {
        if let Some(rows) = mounts {
            daimyo_store::vfs::replace_table(conn, &current.org_id, &current.host_id, &rows)
                .await
                .map_err(unavailable)?
                .map_err(|_| conflict("mount table no longer compatible"))?;
        }
        for change in changes {
            change.apply(conn, principal).await?;
        }
    }
    Ok(report)
}
