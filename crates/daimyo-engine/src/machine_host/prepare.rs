//! Out-of-band `prepareSandbox` effects (contract `sandbox-prepare-v1`).
//!
//! Mirrors [`super::calls`]: the kernel enqueues `Effect::PrepareSandbox` in
//! `machine_effects`, a worker claims it with a lease covering its timeout plus
//! margin, constructs the member session's own `Principal::Workload` (never
//! `machine_instances.principal`), runs [`SandboxService::swarm_sandbox_prepare`]
//! outside any DB transaction, scrubs and bounds output tails, then atomically
//! settles the effect and delivers exactly one `sandboxPrepared` event.

use std::sync::Arc;
use std::time::Duration;

use daimyo_sandbox::{
    PREPARE_OUTPUT_TAIL_BYTES, PrepareFailure, PrepareFailureKind, PrepareRequest, PrepareResult,
    SandboxService, trim_tail_utf8,
};
use daimyo_store::machines::{self, EffectRow, InstanceRow};
use daimyo_store::sessions;
use daimyo_types::crd::AgentTrust;
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, SessionId, SwarmId};
use daimyo_types::machine::{AuthorKind, EventKind};
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
use daimyo_types::swarm::SwarmIdentity;
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::EngineDeps;
use crate::session::unavailable;

/// `prepareSandbox` effects claimed per pass.
const BATCH: i64 = 16;
/// Upper bound for a claim lease.
const MAX_LEASE: Duration = Duration::from_secs(
    daimyo_machine::eval::MAX_PREPARE_TIMEOUT_SECS + machines::CALL_CLAIM_MARGIN.as_secs(),
);

/// Scrubs secrets and enforces the output tail byte bound on `result`.
pub fn redact_result(result: &mut PrepareResult) {
    if let Some(failure) = result.failure.as_mut() {
        let scrubbed_msg =
            crate::recall_scrub::scrub_secrets(&crate::redact::failure_message(&failure.message));
        failure.message = trim_tail_utf8(&scrubbed_msg, PREPARE_OUTPUT_TAIL_BYTES);
        let scrubbed_tail = crate::recall_scrub::scrub_secrets(&crate::redact::failure_message(
            &failure.output_tail,
        ));
        failure.output_tail = trim_tail_utf8(&scrubbed_tail, PREPARE_OUTPUT_TAIL_BYTES);
    }
}

/// One pass: claims pending `prepareSandbox` effects and runs them concurrently.
pub async fn tick(deps: &Arc<EngineDeps>, sandbox: &SandboxService) -> Result<bool, Problem> {
    let claimed = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        machines::claim_prepares(&mut conn, BATCH, MAX_LEASE)
            .await
            .map_err(unavailable)?
    };
    let worked = !claimed.is_empty();
    let results =
        futures::future::join_all(claimed.iter().map(|e| run_one(deps, sandbox, e))).await;
    for (effect, result) in claimed.iter().zip(results) {
        if let Err(problem) = result {
            warn!(
                effect = effect.id,
                ?problem,
                "machine prepareSandbox did not finish; its claim lapses"
            );
        }
    }
    Ok(worked)
}

/// Background worker loop for `prepareSandbox` effects.
pub async fn run(deps: Arc<EngineDeps>, sandbox: Arc<SandboxService>, shutdown: CancellationToken) {
    let mut idle = Duration::from_millis(250);
    loop {
        let worked = match tick(&deps, sandbox.as_ref()).await {
            Ok(worked) => worked,
            Err(problem) => {
                warn!(?problem, "machine prepareSandbox tick failed");
                false
            }
        };
        idle = if worked {
            Duration::from_millis(50)
        } else {
            (idle * 2).min(Duration::from_secs(2))
        };
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(idle) => {}
        }
    }
}

fn unsupported(commit: &str, message: impl Into<String>) -> PrepareResult {
    PrepareResult {
        ok: false,
        head: None,
        commit: commit.to_owned(),
        failure: Some(PrepareFailure {
            kind: PrepareFailureKind::Unsupported,
            message: message.into(),
            output_tail: String::new(),
        }),
        sandbox: None,
        commands: Vec::new(),
        elapsed_ms: 0,
        checkout_path: None,
        working_directory: None,
    }
}

/// Builds the member session's workload principal from the authoritative
/// `sessions` row so preparation runs with the member's own class, git grants
/// and lease push fences rather than `machine_instances.principal`.
async fn member_principal(
    conn: &mut sqlx::PgConnection,
    instance: &InstanceRow,
) -> Result<Result<Principal, String>, Problem> {
    if instance.host_kind != super::HOST {
        return Ok(Err(
            "prepareSandbox is supported only on session machines".to_owned()
        ));
    }
    let session_id: SessionId = instance.host_id.parse().map_err(super::internal)?;
    let Some(row) = sessions::get(conn, &session_id)
        .await
        .map_err(unavailable)?
    else {
        return Ok(Err(format!("session {session_id} no longer exists")));
    };
    let (Some(swarm_id), Some(alias)) = (&row.swarm_id, &row.swarm_alias) else {
        return Ok(Err("session is not a swarm member".to_owned()));
    };
    let swarm_id = match SwarmId::new(swarm_id) {
        Ok(id) => id,
        Err(err) => return Ok(Err(format!("invalid swarm id: {err}"))),
    };
    let org: OrgName = row.org().map_err(super::internal)?;
    let project: ProjectName = row.project.parse().map_err(super::internal)?;
    let agent: AgentName = row.agent.parse().map_err(super::internal)?;
    let revision: RevisionId = row.revision.parse().map_err(super::internal)?;
    let trust = crate::session::placement_revision(conn, &org, &agent, &revision)
        .await
        .map(|compiled| compiled.trust)
        .unwrap_or(AgentTrust::Private);
    Ok(Ok(Principal::Workload {
        trust,
        org,
        project,
        agent,
        workload: Workload::Session(session_id),
        revision,
        act: None,
        swarm: Some(SwarmIdentity {
            id: swarm_id,
            alias: alias.clone(),
        }),
    }))
}

async fn run_one(
    deps: &Arc<EngineDeps>,
    sandbox: &SandboxService,
    effect: &EffectRow,
) -> Result<(), Problem> {
    let body = &effect.effect;
    let key = effect.effect_key();
    let name = body["name"].as_str().unwrap_or("prepare").to_owned();
    let commit = body["commit"].as_str().unwrap_or("").to_owned();
    let path = body["path"].as_str().unwrap_or("").to_owned();
    let repo = body["repo"].as_str().unwrap_or("").to_owned();
    let timeout = Duration::from_secs(body["timeoutSecs"].as_u64().unwrap_or(300).max(1));
    let commands: Vec<String> = body["commands"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();

    let principal_res = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        let Some(instance) = machines::get(&mut conn, &effect.instance_id)
            .await
            .map_err(unavailable)?
        else {
            return Ok(());
        };
        if instance.status != "active" {
            let discarded = json!({"discarded": instance.status});
            machines::finish_call(&mut conn, effect, &discarded, None)
                .await
                .map_err(unavailable)?;
            return Ok(());
        }
        member_principal(&mut conn, &instance).await?
    };

    let mut result = match principal_res {
        Ok(principal) => {
            sandbox
                .swarm_sandbox_prepare(
                    &principal,
                    PrepareRequest {
                        timeout,
                        path,
                        repo,
                        commit,
                        commands,
                    },
                )
                .await
        }
        Err(msg) => unsupported(&commit, msg),
    };
    redact_result(&mut result);

    let mut payload = serde_json::to_value(&result).map_err(super::internal)?;
    if let Some(visit) = body.get("visit") {
        payload["sourceVisit"] = visit.clone();
    }

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let Some(instance) = machines::lock(&mut tx, &effect.instance_id)
        .await
        .map_err(unavailable)?
    else {
        return Ok(());
    };
    if instance.status != "active" {
        let discarded = json!({"discarded": instance.status});
        machines::finish_call(&mut tx, effect, &discarded, None)
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        return Ok(());
    }
    if !machines::finish_call(&mut tx, effect, &payload, None)
        .await
        .map_err(unavailable)?
    {
        return Ok(());
    }
    super::deliver(
        &mut tx,
        &instance,
        EventKind::SandboxPrepared,
        Some(name),
        payload,
        AuthorKind::Engine,
        AgentTrust::Private,
        None,
        0,
        Some(format!("prepare:{key}")),
    )
    .await?;
    super::pump(deps, &mut tx, &effect.instance_id).await?;
    tx.commit().await.map_err(unavailable)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_result_scrubs_secrets_and_bounds_tail() {
        let mut big = "x".repeat(PREPARE_OUTPUT_TAIL_BYTES + 2048);
        big.push_str(
            " sk-live0123456789abcdef Authorization: Bearer abcdef0123456789abcdef password=hunter2hunter2",
        );
        let mut result = PrepareResult {
            ok: false,
            head: None,
            commit: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            failure: Some(PrepareFailure {
                kind: PrepareFailureKind::Command,
                message: "failed with sk-test9876543210".to_owned(),
                output_tail: big,
            }),
            sandbox: None,
            commands: Vec::new(),
            elapsed_ms: 12,
            checkout_path: None,
            working_directory: None,
        };
        redact_result(&mut result);
        let failure = result.failure.unwrap();
        assert!(failure.output_tail.len() <= PREPARE_OUTPUT_TAIL_BYTES);
        for secret in [
            "live0123456789abcdef",
            "abcdef0123456789abcdef",
            "hunter2hunter2",
            "test9876543210",
        ] {
            assert!(
                !failure.output_tail.contains(secret),
                "tail leaked {secret}"
            );
            assert!(!failure.message.contains(secret), "msg leaked {secret}");
        }
    }
}
