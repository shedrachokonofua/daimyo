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
use serde_json::json;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::EngineDeps;
use crate::session::unavailable;

/// Maximum concurrent `prepareSandbox` effects running on one server replica.
const CONCURRENCY: usize = 16;
/// Short claim lease renewed while a preparation runs, so a crashed server
/// releases its effect claim quickly instead of stalling for hours.
const CLAIM_LEASE: Duration = Duration::from_secs(120);
/// Interval between claim lease renewals while a preparation runs.
const CLAIM_RENEW: Duration = Duration::from_secs(30);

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
        machines::claim_prepares(&mut conn, CONCURRENCY as i64, CLAIM_LEASE)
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

async fn run_claimed(
    deps: Arc<EngineDeps>,
    sandbox: Arc<SandboxService>,
    effect: EffectRow,
) -> (i64, Result<(), Problem>) {
    let stop = CancellationToken::new();
    let renew_stop = stop.clone();
    let renew_deps = deps.clone();
    let renew_effect = effect.clone();
    let renew = tokio::spawn(async move {
        let mut interval = tokio::time::interval(CLAIM_RENEW);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        loop {
            tokio::select! {
                () = renew_stop.cancelled() => return,
                _ = interval.tick() => {
                    let Ok(mut conn) = renew_deps.store.engine_conn().await else {
                        continue;
                    };
                    match machines::renew_prepare(&mut conn, &renew_effect, CLAIM_LEASE).await {
                        Ok(true) | Err(_) => {}
                        Ok(false) => return,
                    }
                }
            }
        }
    });
    let res = run_one(&deps, sandbox.as_ref(), &effect).await;
    stop.cancel();
    let _ = renew.await;
    (effect.id, res)
}

async fn run_loop<T, C, CFut, E, EFut>(
    concurrency: usize,
    shutdown: CancellationToken,
    mut claim: C,
    mut exec: E,
) where
    T: Send + 'static,
    C: FnMut(usize) -> CFut,
    CFut: std::future::Future<Output = Result<Vec<T>, Problem>>,
    E: FnMut(T) -> EFut,
    EFut: std::future::Future<Output = (i64, Result<(), Problem>)> + Send + 'static,
{
    let mut in_flight: tokio::task::JoinSet<(i64, Result<(), Problem>)> =
        tokio::task::JoinSet::new();
    let mut idle = Duration::from_millis(250);
    loop {
        while let Some(joined) = in_flight.try_join_next() {
            log_joined(joined);
        }
        if shutdown.is_cancelled() {
            return;
        }
        let room = concurrency.saturating_sub(in_flight.len());
        let worked = if room > 0 {
            match claim(room).await {
                Ok(claimed) => {
                    let any = !claimed.is_empty();
                    for item in claimed {
                        in_flight.spawn(exec(item));
                    }
                    any
                }
                Err(problem) => {
                    warn!(?problem, "machine prepareSandbox claim failed");
                    false
                }
            }
        } else {
            false
        };
        if in_flight.len() >= concurrency {
            tokio::select! {
                () = shutdown.cancelled() => return,
                Some(joined) = in_flight.join_next() => log_joined(joined),
            }
            idle = Duration::from_millis(50);
            continue;
        }
        idle = if worked {
            Duration::from_millis(50)
        } else {
            (idle * 2).min(Duration::from_secs(2))
        };
        tokio::select! {
            () = shutdown.cancelled() => return,
            Some(joined) = in_flight.join_next(), if !in_flight.is_empty() => {
                log_joined(joined);
            }
            () = tokio::time::sleep(idle) => {}
        }
    }
}

fn log_joined(joined: Result<(i64, Result<(), Problem>), tokio::task::JoinError>) {
    match joined {
        Ok((_, Ok(()))) => {}
        Ok((effect_id, Err(problem))) => {
            warn!(
                effect = effect_id,
                ?problem,
                "machine prepareSandbox did not finish; its claim lapses"
            );
        }
        Err(err) => warn!(error = %err, "machine prepareSandbox task panicked"),
    }
}

/// Background worker loop for `prepareSandbox` effects.
///
/// Claims up to available concurrency slots and spawns each preparation on its
/// own task so a slow preparation never blocks later preparations on the same
/// server replica.
pub async fn run(deps: Arc<EngineDeps>, sandbox: Arc<SandboxService>, shutdown: CancellationToken) {
    let claim_deps = deps.clone();
    run_loop(
        CONCURRENCY,
        shutdown,
        move |room| {
            let claim_deps = claim_deps.clone();
            async move {
                let mut conn = claim_deps.store.engine_conn().await.map_err(unavailable)?;
                machines::claim_prepares(&mut conn, room as i64, CLAIM_LEASE)
                    .await
                    .map_err(unavailable)
            }
        },
        move |effect| run_claimed(deps.clone(), sandbox.clone(), effect),
    )
    .await;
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

    #[tokio::test]
    async fn slow_preparation_does_not_block_later_claim() {
        use std::collections::VecDeque;
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Notify;

        let queue = Arc::new(Mutex::new(VecDeque::from([1i64])));
        let claims = Arc::new(AtomicUsize::new(0));
        let first_started = Arc::new(Notify::new());
        let first_release = Arc::new(Notify::new());
        let second_done = Arc::new(Notify::new());
        let shutdown = CancellationToken::new();

        let loop_task = tokio::spawn({
            let queue = queue.clone();
            let claims = claims.clone();
            let first_started = first_started.clone();
            let first_release = first_release.clone();
            let second_done = second_done.clone();
            let shutdown = shutdown.clone();
            async move {
                run_loop(
                    4,
                    shutdown,
                    move |room| {
                        let queue = queue.clone();
                        let claims = claims.clone();
                        async move {
                            claims.fetch_add(1, Ordering::SeqCst);
                            let mut q = queue.lock().unwrap();
                            let mut out = Vec::new();
                            while out.len() < room
                                && let Some(id) = q.pop_front()
                            {
                                out.push(id);
                            }
                            Ok(out)
                        }
                    },
                    move |id| {
                        let first_started = first_started.clone();
                        let first_release = first_release.clone();
                        let second_done = second_done.clone();
                        async move {
                            if id == 1 {
                                first_started.notify_one();
                                first_release.notified().await;
                            } else {
                                second_done.notify_one();
                            }
                            (id, Ok(()))
                        }
                    },
                )
                .await;
            }
        });

        tokio::time::timeout(Duration::from_secs(5), first_started.notified())
            .await
            .expect("first preparation started");
        // Enqueue a second preparation while the first is still blocked.
        queue.lock().unwrap().push_back(2);
        tokio::time::timeout(Duration::from_secs(5), second_done.notified())
            .await
            .expect("second preparation finished while first was still running");
        first_release.notify_one();
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), loop_task)
            .await
            .expect("loop exits cleanly")
            .expect("loop did not panic");
        assert!(claims.load(Ordering::SeqCst) >= 2);
    }
}
