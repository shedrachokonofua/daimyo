//! Builds the services the roles need and runs them until shutdown.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use daimyo_api::drain::{Drain, REQUEST_DRAIN};
use daimyo_api::{ApiState, StorePolicies};
use daimyo_broker::{
    Broker, BrokerConfig, LiteLlm, OpenBaoKv, S3Upstream, SecretStore, StaticSecrets,
};
use daimyo_config::Controller;
use daimyo_engine::{Engine, EngineConfig, EngineDeps};
use daimyo_events::{NatsConfig, NatsConn, NatsRouter, OutboxPublisher, SessionLogPump};
use daimyo_identity::{
    LocalSigner, OpenBao, OpenBaoAuthMethod, Signer, TaskTokenIssuer, TransitSigner,
};
use daimyo_launcher::{
    Backend, FakeBackend, KataConfig, KataPodBackend, MoleculeBackend, MoleculeRunners,
    RoutedBackend,
};
use daimyo_store::{Store, orgs};
use daimyo_types::crd::HarnessKind;
use daimyo_types::ids::OrgName;

use tokio_util::sync::CancellationToken;
use url::Url;

use crate::Error;
use crate::config::{Config, LauncherKind, MoleculeSection, Roles, SecretsKind, SignerKind};

/// The broker's configuration (§9.1). Model, git and API grants point at the
/// configured upstreams; the `s3` grant and the journal sink re-sign with the
/// `[storage]` credential the archive and presigned URLs already use.
fn broker_config(config: &Config) -> Result<BrokerConfig, Error> {
    let storage = &config.storage;
    let endpoint = Url::parse(&storage.endpoint)
        .map_err(|err| Error::Usage(format!("storage.endpoint is not a URL: {err}")))?;
    let mut broker = BrokerConfig::new(
        config.litellm.upstream.clone(),
        config.api_upstream.clone(),
        config.git.default_base_url.clone(),
    )
    // Written into every grants file that carries a policy block, so the
    // sidecar and the API agree on when an `ask` approval denies (§9.4).
    .with_tool_approval_timeout(config.tool_policies.approval_timeout_secs);
    let (deadline_default, _) = config.deadlines.resolve().map_err(Error::Usage)?;
    broker.call_deadline_default = deadline_default;
    broker.model_gateway = config
        .model_gateway
        .as_ref()
        .map(|section| section.to_broker_config())
        .transpose()
        .map_err(Error::Usage)?;
    broker.agent_call_limits = config.agent_calls;
    broker.deskplane_release_url = config.deskplane_release_url.clone();
    broker.git_admin_token_secret = config.git.admin_token_secret.clone();
    broker.git_identity_email_domain = config.git.identity_email_domain.clone();
    Ok(broker.with_storage(S3Upstream {
        endpoint,
        access_key_id: storage.access_key_id.clone(),
        secret_access_key: storage.secret_access_key.clone(),
        region: storage.region.clone(),
    }))
}

/// How long the roles get to stop: a little past the requests' own deadline,
/// so a listener whose requests were cut can still close.
const ROLE_DRAIN: Duration = REQUEST_DRAIN.saturating_add(Duration::from_millis(500));
/// How long the database pools get to close.
const POOL_CLOSE: Duration = Duration::from_millis(1500);

/// Starts every selected role, and returns once `shutdown` or a failed role
/// has stopped them and the database pools are closed.
///
/// From the cancellation this takes at most [`ROLE_DRAIN`] plus [`POOL_CLOSE`].
pub async fn serve(config: Config, roles: Roles, shutdown: CancellationToken) -> Result<(), Error> {
    let connect = Store::connect_with(
        &config.database.api_url,
        &config.database.engine_url,
        config.nats.streams.copies,
    );
    let store = tokio::select! {
        store = connect => store?,
        () = shutdown.cancelled() => return Ok(()),
    };
    let mut tasks = tokio::task::JoinSet::new();
    // A signal stops a start that hangs, on NATS for example.
    let started = tokio::select! {
        biased;
        started = start(config, roles, &store, &shutdown, &mut tasks) => started,
        () = shutdown.cancelled() => Ok(()),
    };
    if started.is_err() {
        shutdown.cancel();
    }
    let ran = run_roles(tasks, &shutdown, ROLE_DRAIN).await;
    if tokio::time::timeout(POOL_CLOSE, store.close())
        .await
        .is_err()
    {
        tracing::warn!(
            "shutdown deadline passed; cut the database connections that are still in use"
        );
    }
    started.and(ran)
}

/// Waits for the roles. The first one that fails cancels `shutdown`, and its
/// error is returned. Roles still running `drain` after the cancellation are
/// aborted.
async fn run_roles(
    mut tasks: tokio::task::JoinSet<Result<(), Error>>,
    shutdown: &CancellationToken,
    drain: Duration,
) -> Result<(), Error> {
    let deadline = async {
        shutdown.cancelled().await;
        tokio::time::sleep(drain).await;
    };
    tokio::pin!(deadline);
    let mut first_error = None;
    loop {
        let joined = tokio::select! {
            joined = tasks.join_next() => joined,
            () = &mut deadline => {
                tracing::warn!(
                    running = tasks.len(),
                    "shutdown deadline passed; cut the roles still running"
                );
                tasks.abort_all();
                break;
            }
        };
        let err = match joined {
            None => break,
            Some(Ok(Ok(()))) => continue,
            Some(Ok(Err(err))) => err,
            Some(Err(err)) => Error::Panicked(err.to_string()),
        };
        tracing::error!(error = %err, "role failed; shutting down");
        shutdown.cancel();
        first_error.get_or_insert(err);
    }
    first_error.map_or(Ok(()), Err)
}

/// Builds the services and spawns every selected role into `tasks`.
async fn start(
    config: Config,
    roles: Roles,
    store: &Store,
    shutdown: &CancellationToken,
    tasks: &mut tokio::task::JoinSet<Result<(), Error>>,
) -> Result<(), Error> {
    let search_cfg = config.search.resolve_with_env().map_err(Error::Usage)?;
    let molecule = molecule_runners(&config)?;
    let work_backstop = config.polling.backstop();
    let nats = NatsRouter::connect(&nats_config(&config))
        .await
        .map_err(|err| Error::Messaging(err.to_string()))?;
    // Wake hints cross replicas over NATS (see daimyo_store::log_wake);
    // attached before any loop or stream subscribes.
    store.wake_over_nats(nats.default_client().clone());
    ensure_streams_for_known_orgs(store, &nats).await;

    // One OpenBao login per address and auth method, shared by the Transit
    // signer and the KV secret store (§18.3).
    let mut openbao = OpenBaoClients::default();
    let signer = signer(&config, store, &mut openbao).await?;
    let secrets = secrets(&config, &mut openbao)?;
    openbao.spawn_maintenance();
    let issuer = Arc::new(TaskTokenIssuer::new(
        config.public_base_url.clone(),
        signer.clone(),
    ));
    let kubernetes_client =
        match config.launcher.kind {
            LauncherKind::Kata => Some(kube::Client::try_default().await.map_err(|err| {
                Error::Usage(format!("launcher.kind = kata needs a cluster: {err}"))
            })?),
            LauncherKind::Fake => None,
        };
    // Made before the backend, which reports its launch stages to it (§15.4).
    let metrics = daimyo_engine::Metrics::new();
    let backend = backend(
        &config,
        kubernetes_client.clone(),
        molecule.clone(),
        metrics.clone(),
    )
    .await?;
    let llm = Arc::new(LiteLlm::new(
        config.litellm.upstream.clone(),
        daimyo_types::grants::SecretString::new(read_secret(&config.litellm.admin_key_file)?),
    ));
    // The same gateway embeds memory documents (§11c.3): `LiteLlm` is the
    // broker's `Embedder`, so the indexer never sees a key.
    let mut broker = Broker::new(
        llm.clone(),
        issuer.clone(),
        broker_config(&config)?,
        secrets.clone(),
    )
    .with_embedder(llm);
    if let Some(client) = kubernetes_client {
        match std::fs::read_to_string(&config.kubernetes.ca_file) {
            Ok(ca_pem) => {
                broker = broker.with_kubernetes(daimyo_broker::KubernetesTokens::new(
                    client,
                    config.kubernetes.api_server.clone(),
                    ca_pem,
                ));
            }
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
                tracing::warn!(path = %config.kubernetes.ca_file.display(), "Kubernetes CA file absent; Kubernetes grants are unavailable");
            }
            Err(source) => {
                return Err(Error::Listen {
                    addr: config.kubernetes.ca_file.display().to_string(),
                    source,
                });
            }
        }
    }
    let broker = Arc::new(broker);

    let storage = daimyo_archive::StorageConfig {
        endpoint: config.storage.endpoint.clone(),
        access_key_id: config.storage.access_key_id.clone(),
        secret_access_key: config.storage.secret_access_key.clone(),
        region: config.storage.region.clone(),
    };
    let archive = Arc::new(daimyo_archive::TaskArchive::new(
        daimyo_archive::ObjectStores::new(&storage),
    ));

    let (deadline_default, deadline_max) = config.deadlines.resolve().map_err(Error::Usage)?;
    let engine_cfg = EngineConfig {
        deadline_default,
        deadline_max,
        poll_interval: work_backstop,
        agent_call_limits: config.agent_calls,
        sidecar_image: config.launcher.sidecar_image.clone(),
        runner_image: config.harness.runner_image(),
        harness_max_concurrent: config.harness.max_concurrent.clone(),
        git_identity_email_domain: config.git.identity_email_domain.clone(),
        snapshot_timeout: std::time::Duration::from_secs(
            config.launcher.snapshot_timeout_secs.max(1),
        ),
        memory_embedding_model: config.memory.embedding_model.clone(),
        memory_embedding_query_prefix: Some(config.memory.embedding_query_prefix.clone())
            .filter(|prefix| !prefix.is_empty()),
        memory_rerank_model: Some(config.memory.rerank_model.clone())
            .filter(|model| !model.is_empty()),
        memory_index_interval: std::time::Duration::from_secs(
            config.memory.index_interval_secs.max(1),
        ),
        memory_dreamer_model: Some(config.memory.dreamer_model.clone())
            .filter(|model| !model.is_empty()),
        memory_dreamer_budget_usd: config.memory.dreamer_budget_usd,
        memory_observer_model: Some(config.memory.observer_model.clone())
            .filter(|model| !model.is_empty()),
        memory_observer_budget_usd: config.memory.observer_budget_usd,
        dreamer_image: Some(config.memory.dreamer_image.clone())
            .filter(|image| !image.is_empty())
            .or_else(|| {
                config
                    .harness
                    .harness_images()
                    .get(&HarnessKind::ClaudeCode)
                    .cloned()
            }),
        molecule_agent_component: config
            .harness
            .harness_images()
            .get(&HarnessKind::Molecule)
            .cloned(),
        memory_max_mount_bytes: config.memory.max_mount_bytes,
        memory_upkeep: config.memory.upkeep.clone(),
        memory_upkeep_interval: std::time::Duration::from_secs(
            config.memory.upkeep_interval_secs.max(1),
        ),
        workspace_pvc: config.launcher.workspace.to_engine_config(),
        search: search_cfg.clone(),
        ..EngineConfig::default()
    };
    let search_backend: Arc<dyn daimyo_engine::SearchBackend> = match search_cfg.backend {
        daimyo_engine::SearchBackendKind::Postgres => {
            daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &engine_cfg)
        }
        daimyo_engine::SearchBackendKind::Delphi => Arc::new(
            daimyo_engine::DelphiSearchBackend::new(search_cfg.delphi.clone())
                .map_err(Error::Usage)?,
        ),
    };
    tracing::info!(
        backend = search_backend.backend_name(),
        "configured search backend"
    );
    // The sandbox service the API routes call (§10): placement from
    // `[sandbox]`, falling back to the launcher's values field by field.
    // Without a cluster the loopback client fails every pod call as 503
    // `unavailable` through the service's Problems, so the API still serves.
    let git_proxy_base = git_proxy_base(&config)?;
    let git_grants = git_proxy_base.as_ref().map(|_| {
        Arc::new(daimyo_api::git_proxy::WorkloadGitGrants::from_parts(
            store.share(),
            backend.clone(),
        ))
    });
    let sandbox = sandbox_service(
        &config,
        store,
        &issuer,
        git_proxy_base.as_ref(),
        git_grants.clone(),
    )
    .await;
    let deps = Arc::new(EngineDeps {
        store: store.share(),
        live: Some(nats.clone()),
        backend,
        broker,
        archive: Some(archive),
        metrics,
        // No total timeout: event streams last as long as the task.
        a2a_http: daimyo_a2a::agent_http_client().map_err(|err| {
            Error::Messaging(format!("the http client could not be built: {err}"))
        })?,
        authz: authz_source(store.share()),
        cfg: engine_cfg.clone(),
        sandbox: Some(sandbox.clone() as Arc<dyn daimyo_engine::SandboxCleaner>),
        // The workflow hook is wired below, once the workflow services exist.
        workflow: None,
        search: search_backend.clone(),
    });
    // Workflow services (§11): agent steps start tasks through the task engine's
    // admission (the `TaskLauncher` port), and every terminal task transition of
    // a workflow step's task flags its workflow for advance (M4 Task C).
    let launcher = Arc::new(AdmissionLauncher::new(deps.clone()));
    let workflow_deps = Arc::new(daimyo_workflow::WorkflowDeps {
        store: store.share(),
        tasks: launcher,
        replica_id: engine_cfg.replica_id.clone(),
        secrets: secrets.clone(),
        http: daimyo_workflow::default_call_http_client(),
        task_issuer: Some(issuer.clone()),
    });
    let workflow_hook = Arc::new(WorkflowAdvanceHook::new(workflow_deps.clone()));
    let deps = Arc::new(EngineDeps {
        store: deps.store.share(),
        live: deps.live.clone(),
        backend: deps.backend.clone(),
        broker: deps.broker.clone(),
        archive: deps.archive.clone(),
        metrics: deps.metrics.clone(),
        a2a_http: deps.a2a_http.clone(),
        authz: deps.authz.clone(),
        cfg: engine_cfg,
        sandbox: deps.sandbox.clone(),
        workflow: Some(workflow_hook as Arc<dyn daimyo_engine::TaskTerminal>),
        search: search_backend,
    });

    let mcp_webhooks = config.mcp_webhooks.to_api_config().map_err(Error::Usage)?;
    // One deadline covers the requests of every listener.
    let drain = Drain::new(shutdown.clone());

    if roles.api {
        // `/readyz` reports the NATS status this checker keeps and never
        // waits on NATS itself (§18): a NATS outage must not make pods NotReady.
        let nats_health = Arc::new(daimyo_api::NatsHealth::new());
        let (checker_health, checker_nats, checker_metrics) =
            (nats_health.clone(), nats.clone(), deps.metrics.clone());
        spawn_supervised(tasks, "nats health", shutdown, move |shutdown| {
            let (health, nats, metrics) = (
                checker_health.clone(),
                checker_nats.clone(),
                checker_metrics.clone(),
            );
            async move {
                health.run(nats, metrics, shutdown).await;
                Ok(())
            }
        });
        let managed_client = kube::Client::try_default().await.unwrap_or_else(|err| {
            tracing::warn!(error = %err, "no Kubernetes cluster configured; managed CR writes are unavailable");
            kube::Client::try_from(kube::Config::new("http://127.0.0.1:1".parse().expect("loopback url parses"))).expect("loopback kube client builds")
        });
        let api_state = ApiState::new(
            deps.clone(),
            signer.clone(),
            nats.clone(),
            config.public_base_url.clone(),
            sandbox.clone(),
            daimyo_api::WorkflowSetup {
                deps: workflow_deps.clone(),
                authz: authz_source(store.share()),
                secrets: secrets.clone(),
            },
            molecule.clone(),
        )
        .await
        .map_err(|err| Error::Messaging(format!("the api state could not be built: {err:?}")))?
        .with_attestation_gating(config.require_attestations)
        .with_managed_store(
            Arc::new(daimyo_api::routes::managed::KubeManagedCrStore::new(
                managed_client,
                config.controller.instance.clone(),
            )),
            config.harness.harness_images(),
        )
        .with_mcp_allowed_hosts(config.mcp_hosts())
        .with_mcp_webhooks(mcp_webhooks.clone())
        .with_nats_health(nats_health);
        // The git proxy has a listener of its own, serving `/v1/git/` and
        // nothing else: sandboxes may reach it while the API stays closed
        // to them (§10.3).
        if let Some(proxy) = git_proxy(&config, git_grants.clone(), store, &signer)? {
            let addr = config
                .sandbox
                .git_proxy
                .as_ref()
                .map(|section| section.listen().to_owned())
                .unwrap_or_default();
            let git_listener = tokio::net::TcpListener::bind(&addr)
                .await
                .map_err(|source| Error::Listen {
                    addr: addr.clone(),
                    source,
                })?;
            tracing::info!(%addr, "git proxy listening on /v1/git/");
            let git_shutdown = shutdown.clone();
            let router = drain.bound(daimyo_api::git_proxy::listener_router(proxy));
            tasks.spawn(async move {
                axum::serve(git_listener, router)
                    .with_graceful_shutdown(async move { git_shutdown.cancelled().await })
                    .await
                    .map_err(|err| Error::Listen {
                        addr: String::new(),
                        source: std::io::Error::other(err),
                    })
            });
        }
        let router = drain.bound(daimyo_api::router_with_logging(api_state));
        let listener = tokio::net::TcpListener::bind(&config.listen)
            .await
            .map_err(|source| Error::Listen {
                addr: config.listen.clone(),
                source,
            })?;
        tracing::info!(addr = %config.listen, "api listening");
        let api_shutdown = shutdown.clone();
        tasks.spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move { api_shutdown.cancelled().await })
                .await
                .map_err(|err| Error::Listen {
                    addr: String::new(),
                    source: std::io::Error::other(err),
                })
        });

        // `GET /metrics` on the separate cluster-internal port (Q7).
        let metrics_state = ApiState::new(
            deps.clone(),
            signer.clone(),
            nats.clone(),
            config.public_base_url.clone(),
            sandbox.clone(),
            daimyo_api::WorkflowSetup {
                deps: workflow_deps.clone(),
                authz: authz_source(store.share()),
                secrets: secrets.clone(),
            },
            molecule.clone(),
        )
        .await
        .map_err(|err| {
            Error::Messaging(format!("the metrics state could not be built: {err:?}"))
        })?;
        let metrics_listener = tokio::net::TcpListener::bind(&config.metrics_listen)
            .await
            .map_err(|source| Error::Listen {
                addr: config.metrics_listen.clone(),
                source,
            })?;
        tracing::info!(addr = %config.metrics_listen, "metrics listening");
        let metrics_router =
            drain.bound(daimyo_api::routes::metrics::metrics_router(metrics_state));
        let metrics_shutdown = shutdown.clone();
        tasks.spawn(async move {
            axum::serve(metrics_listener, metrics_router)
                .with_graceful_shutdown(async move { metrics_shutdown.cancelled().await })
                .await
                .map_err(|err| Error::Listen {
                    addr: String::new(),
                    source: std::io::Error::other(err),
                })
        });
    }

    // Background roles run supervised: a panic or an error (a transient
    // database, NATS or Kubernetes failure) restarts that loop after a
    // backoff instead of stopping the server.
    if roles.engine {
        // The sandbox reaper deletes TTL-expired sandboxes under the sweeps
        // lock (S2); a replica without the lock waits and retries.
        let reaper = sandbox.clone();
        spawn_supervised(tasks, "sandbox reaper", shutdown, move |shutdown| {
            let reaper = reaper.clone();
            async move {
                reaper.task_reaper(shutdown).await;
                Ok(())
            }
        });
        let engine_deps = deps.clone();
        spawn_supervised(tasks, "task engine", shutdown, move |shutdown| {
            let engine = Engine::new(engine_deps.clone());
            async move {
                engine.run(shutdown).await;
                Ok(())
            }
        });
        // The session supervisor (§11a): one lease per hot session.
        let session_deps = deps.clone();
        spawn_supervised(tasks, "session engine", shutdown, move |shutdown| {
            let sessions = daimyo_engine::session::SessionEngine::new(session_deps.clone());
            async move {
                sessions.run(shutdown).await;
                Ok(())
            }
        });
        // Session machines (roadmap #2–#8): missed turn ends, alarms and
        // state timeouts, flagged instances and outboxed effects.
        let machine_deps = deps.clone();
        spawn_supervised(tasks, "machine host", shutdown, move |shutdown| {
            let deps = machine_deps.clone();
            async move {
                daimyo_engine::machine_host::run(deps, shutdown).await;
                Ok(())
            }
        });
        // Lease groups: whoever is next gets the free places, and the runs
        // that asked for one are told.
        let place_deps = deps.clone();
        spawn_supervised(tasks, "lease groups", shutdown, move |shutdown| {
            let deps = place_deps.clone();
            async move {
                daimyo_engine::places::run(deps, shutdown).await;
                Ok(())
            }
        });
        let grant_deps = workflow_deps.clone();
        spawn_supervised(tasks, "lease grants", shutdown, move |shutdown| {
            let deps = grant_deps.clone();
            async move {
                daimyo_workflow::tell_grants(deps, shutdown).await;
                Ok(())
            }
        });
        // Machine `call` effects (INV-CALL-1), out of band through the
        // workflow `call` executor.
        let call_deps = deps.clone();
        let call_executor: Arc<dyn daimyo_engine::machine_host::calls::CallExecutor> =
            Arc::new(MachineCalls {
                workflow: workflow_deps.clone(),
            });
        spawn_supervised(tasks, "machine calls", shutdown, move |shutdown| {
            let deps = call_deps.clone();
            let executor = call_executor.clone();
            async move {
                daimyo_engine::machine_host::calls::run(deps, executor, shutdown).await;
                Ok(())
            }
        });
        // The workflow engine (§11.3): advance, timer and reconciliation loops.
        let engine_workflow_deps = workflow_deps.clone();
        spawn_supervised(tasks, "workflow engine", shutdown, move |shutdown| {
            let workflow_engine =
                daimyo_workflow::WorkflowEngine::new(engine_workflow_deps.clone())
                    .with_backstop(work_backstop);
            async move {
                workflow_engine.run(shutdown).await;
                Ok(())
            }
        });
        // Workflow swarm members (#12): board items assigned to a workflow
        // member start runs; canceled items cancel them.
        let member_deps = workflow_deps.clone();
        let member_authz = authz_source(store.share());
        spawn_supervised(tasks, "workflow members", shutdown, move |shutdown| {
            let member_deps = member_deps.clone();
            let member_authz = member_authz.clone();
            async move {
                daimyo_workflow::board_members::run(member_deps, member_authz, shutdown).await;
                Ok(())
            }
        });
        // The schedule loop (§12.6) under `LockKey::Schedules`: one replica
        // fires each slot, and a lost lock stops the round.
        let schedule_metrics = deps.metrics.clone();
        let schedule_deps = workflow_deps.clone();
        let schedule_authz = authz_source(store.share());
        spawn_supervised(tasks, "schedule loop", shutdown, move |shutdown| {
            let schedules = std::sync::Arc::new(daimyo_workflow::ScheduleDeps {
                store: schedule_deps.store.clone(),
                tasks: schedule_deps.tasks.clone(),
                workflows: daimyo_workflow::WorkflowAdmission::new(
                    schedule_deps.clone(),
                    schedule_authz.clone(),
                ),
                metrics: Some(std::sync::Arc::new(ScheduleMetrics(
                    schedule_metrics.clone(),
                ))),
            });
            async move {
                daimyo_workflow::run_schedules_with_backstop(schedules, shutdown, work_backstop)
                    .await;
                Ok(())
            }
        });
        // The memory search indexer (§11c.3) under `LockKey::Memory`: one
        // replica embeds the documents whose index lags their version.
        let index_deps = deps.clone();
        spawn_supervised(tasks, "memory indexer", shutdown, move |shutdown| {
            let index_deps = index_deps.clone();
            async move {
                daimyo_engine::memory_index::run(index_deps, shutdown).await;
                Ok(())
            }
        });
        // Memory upkeep (§11c.3) under `LockKey::MemoryUpkeep`: one replica
        // starts what is due for each store, such as the daily dream.
        let upkeep_deps = deps.clone();
        spawn_supervised(tasks, "memory upkeep", shutdown, move |shutdown| {
            let upkeep_deps = upkeep_deps.clone();
            async move {
                daimyo_engine::memory_upkeep::run(upkeep_deps, shutdown).await;
                Ok(())
            }
        });
        // Data store upkeep (#22): expired records become tombstones.
        let stores_deps = deps.clone();
        spawn_supervised(tasks, "data store upkeep", shutdown, move |shutdown| {
            let stores_deps = stores_deps.clone();
            async move {
                daimyo_engine::stores::run(stores_deps, shutdown).await;
                Ok(())
            }
        });
        // The trigger consumer (§12.3, W6): durable per-org consumers over the
        // trigger and state streams, starting tasks idempotently.
        let trigger_deps = workflow_deps.clone();
        let trigger_authz = authz_source(store.share());
        let trigger_nats = nats.clone();
        spawn_supervised(tasks, "trigger consumer", shutdown, move |shutdown| {
            let triggers = daimyo_workflow::TriggerConsumer::new(
                trigger_deps.clone(),
                trigger_authz.clone(),
                trigger_nats.clone(),
            )
            .with_backstop(work_backstop);
            async move {
                triggers.run(shutdown).await;
                Ok(())
            }
        });

        // The broker sweeper (§9.3) under `LockKey::Sweeps`: revokes
        // expired/terminal grants, finishes backend resources of terminal tasks
        // whose finish did not complete, and reconciles provisional ledger
        // rows older than 5 minutes — all idempotent and retried every sweep.
        let sweeper_deps = deps.clone();
        let sweeper_store = store.share();
        spawn_supervised(tasks, "broker sweeper", shutdown, move |shutdown| {
            sweep_loop(
                sweeper_deps.clone(),
                sweeper_deps.broker.clone(),
                sweeper_store.share(),
                shutdown,
            )
        });

        let cleanup_broker = deps.broker.clone();
        let cleanup_store = store.share();
        spawn_supervised(tasks, "Deskplane cleanup", shutdown, move |shutdown| {
            let broker = cleanup_broker.clone();
            let store = cleanup_store.share();
            async move {
                broker
                    .cleanup_sweeper(store, shutdown)
                    .await
                    .map_err(Error::Broker)
            }
        });

        // The tool-approval sweep (§9.4) under `LockKey::ToolApprovals`:
        // expires approvals nobody resolved past their timeout and cancels
        // the ones whose task ended, so a parked call's row never outlives
        // the call.
        let tool_approvals = Arc::new(daimyo_workflow::Approvals::new(
            workflow_deps.clone(),
            authz_source(store.share()),
        ));
        spawn_supervised(tasks, "tool approval sweep", shutdown, move |shutdown| {
            let sweep = Arc::clone(&tool_approvals);
            async move {
                sweep.run_tool_sweep(shutdown).await;
                Ok(())
            }
        });

        // Asynchronous audit-chain linker (§15.2, Q6) under `LockKey::AuditLinker`:
        // links committed unlinked rows per org off the request path, woken on
        // commit via `w:audit` with a <= 1 s backstop sweep.
        let linker_store = store.share();
        let linker_backstop = work_backstop.min(std::time::Duration::from_secs(1));
        spawn_supervised(tasks, "audit linker", shutdown, move |shutdown| {
            let linker = daimyo_store::audit::AuditLinker::new(linker_store.share())
                .with_backstop(linker_backstop);
            async move {
                linker.run(shutdown).await;
                Ok(())
            }
        });

        // Audit reconciliation at start and at 00:15 UTC each day (§15.2).
        let export_deps = deps.clone();
        let export_store = store.share();
        let export_storage = storage.clone();
        let export_reconcile_from = config.audit_export.reconcile_from;
        spawn_supervised(tasks, "audit export", shutdown, move |shutdown| {
            let run = audit_export_loop(
                export_deps.clone(),
                export_store.share(),
                export_storage.clone(),
                export_reconcile_from,
                shutdown,
            );
            async move {
                run.await;
                Ok(())
            }
        });

        // MCP SEP-3415 webhook event delivery worker under `LockKey::McpWebhooks`.
        let webhook_state = Arc::new(
            ApiState::new(
                deps.clone(),
                signer.clone(),
                nats.clone(),
                config.public_base_url.clone(),
                sandbox.clone(),
                daimyo_api::WorkflowSetup {
                    deps: workflow_deps.clone(),
                    authz: authz_source(store.share()),
                    secrets: secrets.clone(),
                },
                molecule.clone(),
            )
            .await
            .map_err(|err| {
                Error::Messaging(format!("the mcp webhook state could not be built: {err:?}"))
            })?
            .with_mcp_webhooks(mcp_webhooks),
        );
        spawn_supervised(tasks, "mcp webhook worker", shutdown, move |shutdown| {
            let worker = daimyo_api::routes::mcp::McpWebhookWorker::new(webhook_state.clone());
            async move {
                worker.run(shutdown).await;
                Ok(())
            }
        });
    }

    if roles.controller {
        // A bad instance name is a configuration error, not a transient one:
        // fail startup instead of retrying it forever.
        daimyo_config::watcher_config(&config.controller.instance)?;
        match kube::Client::try_default().await {
            Ok(client) => {
                let controller_store = store.share();
                let controller_config = daimyo_config::ControllerConfig {
                    egress: Some(daimyo_config::egress::Config {
                        enabled: config.controller.grant_egress,
                        enforcement_confirmed: config.controller.egress_enforcement_confirmed,
                        api: config.api_upstream.clone(),
                        git: config.git.default_base_url.clone(),
                        git_proxy: git_proxy_base.clone(),
                        storage: Url::parse(&storage.endpoint)
                            .map_err(|e| Error::Usage(e.to_string()))?,
                        model: config.litellm.upstream.clone(),
                        model_gateway: config.model_gateway.as_ref().map(|gw| gw.upstream.clone()),
                        kubernetes: config.kubernetes.api_server.clone(),
                    }),
                    require_attestations: config.require_attestations,
                    harness_images: config.harness.harness_images(),
                    instance: config.controller.instance.clone(),
                    object_stores: Some(Arc::new(daimyo_archive::ObjectStores::new(&storage))),
                    org_cleanup: Some(Arc::new(SearchOrgCleanup(deps.search.clone()))),
                    molecule_git: match &molecule {
                        Some(runners) => Arc::new(MoleculePoolSupport(runners.clone())),
                        None => Arc::new(daimyo_config::NoMoleculeRunners),
                    },
                    ..daimyo_config::ControllerConfig::default()
                };
                spawn_supervised(tasks, "config controller", shutdown, move |shutdown| {
                    let controller = Controller::new(
                        client.clone(),
                        controller_store.share(),
                        controller_config.clone(),
                    );
                    async move { controller.run(shutdown).await.map_err(Error::from) }
                });
            }
            Err(err) => {
                tracing::warn!(error = %err, "no kubernetes cluster reachable; the controller role is idle");
            }
        }
    }

    if roles.outbox {
        let outbox_store = store.share();
        let outbox_nats = nats.clone();
        let outbox_metrics = deps.metrics.clone();
        spawn_supervised(tasks, "outbox publisher", shutdown, move |shutdown| {
            // Every acknowledged row moves outbox lag and the workflow-step counter (§15.4).
            let publisher = OutboxPublisher::new(outbox_store.share(), outbox_nats.clone())
                .with_backstop(work_backstop)
                .with_observer(Arc::new(outbox_metrics.clone()));
            async move {
                publisher.run(shutdown).await;
                Ok(())
            }
        });
    }

    if roles.outbox {
        // Feeds the outbox: copies turn events into session logs as they
        // commit, queuing each on its session log subject (§12.2).
        let pump_store = store.share();
        spawn_supervised(tasks, "session log pump", shutdown, move |shutdown| {
            let pump = SessionLogPump::new(pump_store.share());
            async move {
                pump.run(shutdown).await;
                Ok(())
            }
        });
    }

    Ok(())
}

/// Spawns a background role whose loop `start` builds, restarting it after a
/// panic or an error (logged with `name`) until `shutdown`.
fn spawn_supervised<F, Fut>(
    tasks: &mut tokio::task::JoinSet<Result<(), Error>>,
    name: &'static str,
    shutdown: &CancellationToken,
    mut start: F,
) where
    F: FnMut(CancellationToken) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Error>> + Send + 'static,
{
    let shutdown = shutdown.clone();
    tasks.spawn(async move {
        daimyo_supervise::supervise_fallible(name, &shutdown, || start(shutdown.clone())).await;
        Ok(())
    });
}

/// Bridges `Org` CR deletion in the config controller to best-effort external
/// search collection cleanup (e.g. `DELETE /v1/collections/daimyo.<org>.*`).
struct SearchOrgCleanup(Arc<dyn daimyo_engine::SearchBackend>);

impl std::fmt::Debug for SearchOrgCleanup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SearchOrgCleanup")
            .field(&self.0.backend_name())
            .finish()
    }
}

#[async_trait]
impl daimyo_config::OrgCleanupHook for SearchOrgCleanup {
    async fn on_org_deleted(&self, org: &str) {
        self.0.delete_org_collections(org).await;
    }
}

/// Every CRD as one YAML document, for `daimyo-server crds`.
pub fn crds_yaml() -> Result<String, Error> {
    let mut out = String::new();
    for crd in daimyo_types::crd_yaml::all() {
        out.push_str(&daimyo_types::crd_yaml::quote_yaml11_keys(
            &serde_yaml::to_string(&crd).map_err(Error::Yaml)?,
        ));
        out.push_str("---\n");
    }
    Ok(out)
}

/// The per-org NATS map of the config (P7).
fn nats_config(config: &Config) -> NatsConfig {
    NatsConfig {
        default: NatsConn {
            url: config.nats.default.url.clone(),
            auth: config.nats.default.auth.clone(),
            tls: config.nats.default.tls.clone(),
        },
        orgs: config
            .nats
            .orgs
            .iter()
            .map(|(org, conn)| {
                (
                    OrgName::new(org.clone()).expect("config org names are validated"),
                    NatsConn {
                        url: conn.url.clone(),
                        auth: conn.auth.clone(),
                        tls: conn.tls.clone(),
                    },
                )
            })
            .collect(),
        streams: config.nats.streams.policy.clone(),
    }
}

/// The signer the config selects (P4).
///
/// A `local` signer either loads `<org>.pem` files from `pem_dir` or generates
/// one in-memory key per org; the latter is what the dev config uses, and the
/// orgs come from the store when the config names none.
async fn signer(
    config: &Config,
    store: &Store,
    bao: &mut OpenBaoClients,
) -> Result<Arc<dyn Signer>, Error> {
    match config.signer.kind {
        SignerKind::Local => match &config.signer.pem_dir {
            Some(dir) => Ok(Arc::new(LocalSigner::from_pem_dir(dir)?)),
            None => {
                let orgs = if config.signer.orgs.is_empty() {
                    let mut tx = store
                        .engine_tx()
                        .await
                        .map_err(|err| Error::Messaging(err.to_string()))?;
                    orgs::list(&mut tx)
                        .await
                        .map_err(|err| Error::Messaging(err.to_string()))?
                        .into_iter()
                        .filter_map(|row| OrgName::new(row.org_id).ok())
                        .collect::<Vec<_>>()
                } else {
                    config
                        .signer
                        .orgs
                        .iter()
                        .map(|org| OrgName::new(org.clone()))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|err| Error::Usage(err.to_string()))?
                };
                Ok(Arc::new(LocalSigner::generate(orgs)))
            }
        },
        SignerKind::Transit => {
            let address = config.signer.address.clone().ok_or_else(|| {
                Error::Usage("signer.kind = transit requires signer.address".to_owned())
            })?;
            let auth = config.signer.openbao_auth().map_err(Error::Usage)?;
            Ok(Arc::new(TransitSigner::new(bao.client(address, auth))))
        }
    }
}

/// The molecule runner-pool client the config's `[molecule]` section
/// describes; `None` when the section is absent (SPEC-0003 §13). The token
/// file is read here, at startup, so a missing or empty one fails the boot
/// with a usage error.
/// The controller's view of the molecule pool's support report.
#[derive(Debug)]
struct MoleculePoolSupport(MoleculeRunners);

#[async_trait::async_trait]
impl daimyo_config::MoleculeGitSupport for MoleculePoolSupport {
    async fn git_support(&self) -> daimyo_types::git_route::RunnerGitSupport {
        self.0.git_support().await
    }
}

fn molecule_runners(config: &Config) -> Result<Option<MoleculeRunners>, Error> {
    config
        .molecule
        .as_ref()
        .map(MoleculeSection::client)
        .transpose()
        .map_err(Error::Usage)
}

/// The launch backend the config selects.
///
/// The pod backend is always wrapped in a [`RoutedBackend`] (SPEC-0003 §4.1):
/// molecule-runtime launches route to the runner pool when `[molecule]`
/// names one, and are refused with a clear error otherwise.
async fn backend(
    config: &Config,
    client: Option<kube::Client>,
    molecule: Option<MoleculeRunners>,
    metrics: daimyo_engine::Metrics,
) -> Result<Arc<dyn Backend>, Error> {
    let pod: Arc<dyn Backend> = match config.launcher.kind {
        LauncherKind::Fake => Arc::new(FakeBackend::new()),
        LauncherKind::Kata => {
            let mut cfg = KataConfig {
                runtime_class: config.launcher.runtime_class.clone(),
                priority_class: config.launcher.priority_class.clone(),
                sidecar_image: config.launcher.sidecar_image.clone(),
                ..KataConfig::default()
            };
            cfg.image_pull_secrets = config.launcher.image_pull_secrets.clone();
            // The sidecar exports its proxy spans where the server does (§15.4).
            cfg.otlp_traces_endpoint = config.otel.endpoint.clone();
            cfg.nix = config.nix.to_launcher_config();
            Arc::new(
                KataPodBackend::new(
                    client.ok_or_else(|| {
                        Error::Usage("launcher.kind = kata needs a cluster".to_owned())
                    })?,
                    cfg,
                )
                .with_observer(Arc::new(metrics)),
            )
        }
    };
    Ok(Arc::new(RoutedBackend::new(
        pod,
        molecule.map(MoleculeBackend::new),
    )))
}

/// The sandbox service the API routes call (§10).
///
/// Placement comes from `[sandbox]`, falling back to the launcher's values
/// field by field so existing configs keep working. Without a cluster the
/// loopback client fails every pod call as 503 `unavailable` through the
/// service's Problems, so the API still serves.
/// The `/v1/git/` URL sandboxes reach, when `[sandbox.gitProxy]` enables
/// the proxy (§10.3).
fn git_proxy_base(config: &Config) -> Result<Option<Url>, Error> {
    let Some(section) = config.sandbox.git_proxy.as_ref().filter(|s| s.enabled) else {
        return Ok(None);
    };
    let base = match &section.base_url {
        Some(url) => url.clone(),
        None => default_git_proxy_base(&config.public_base_url, section.listen())?,
    };
    if !base.path().ends_with(daimyo_api::git_proxy::GIT_PROXY_PATH) {
        return Err(Error::Usage(format!(
            "sandbox.gitProxy.baseUrl must end in {}",
            daimyo_api::git_proxy::GIT_PROXY_PATH
        )));
    }
    Ok(Some(base))
}

/// `http://<publicBaseUrl host>:<git listener port>/v1/git/`: the git
/// listener on the server's own host, for configs that name no `baseUrl`.
fn default_git_proxy_base(public: &Url, listen: &str) -> Result<Url, Error> {
    let port = listen
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse::<u16>().ok())
        .ok_or_else(|| Error::Usage(format!("sandbox.gitProxy.listen {listen:?} names no port")))?;
    let host = public.host_str().unwrap_or("127.0.0.1");
    Url::parse(&format!(
        "http://{host}:{port}{}",
        daimyo_api::git_proxy::GIT_PROXY_PATH
    ))
    .map_err(|err| Error::Usage(format!("the git proxy base URL: {err}")))
}

/// The `/v1/git/` proxy the git listener serves, when enabled (§10.3).
fn git_proxy(
    config: &Config,
    git_grants: Option<Arc<daimyo_api::git_proxy::WorkloadGitGrants>>,
    store: &Store,
    signer: &Arc<dyn Signer>,
) -> Result<Option<Arc<daimyo_api::git_proxy::GitProxy>>, Error> {
    let Some(section) = config.sandbox.git_proxy.as_ref().filter(|s| s.enabled) else {
        return Ok(None);
    };
    let ca = section
        .ca_file
        .as_ref()
        .map(|path| {
            std::fs::read(path).map_err(|err| {
                Error::Usage(format!(
                    "sandbox.gitProxy.caFile {} is unreadable: {err}",
                    path.display()
                ))
            })
        })
        .transpose()?;
    let authenticator = Arc::new(daimyo_identity::Authenticator::new(
        reqwest::Client::new(),
        daimyo_identity::TaskTokenVerifier::new(config.public_base_url.clone(), signer.clone()),
    ));
    let grants = git_grants.ok_or_else(|| {
        Error::Usage("sandbox.gitProxy is enabled without a git proxy base URL".to_string())
    })?;
    let proxy = daimyo_api::git_proxy::GitProxy::new(
        authenticator,
        grants,
        Arc::new(daimyo_api::git_proxy::StoreLeaseFence::new(store.share())),
        ca.as_deref(),
    )
    .map_err(Error::Usage)?;
    Ok(Some(Arc::new(proxy)))
}

async fn sandbox_service(
    config: &Config,
    store: &Store,
    issuer: &Arc<TaskTokenIssuer>,
    git_proxy_base: Option<&Url>,
    git_grants: Option<Arc<daimyo_api::git_proxy::WorkloadGitGrants>>,
) -> Arc<daimyo_sandbox::SandboxService> {
    let kube = kube::Client::try_default().await.unwrap_or_else(|err| {
        tracing::warn!(error = %err, "no kubernetes cluster reachable; sandbox pods are unavailable");
        kube::Client::try_from(kube::Config::new(
            "http://127.0.0.1:1".parse().expect("loopback url parses"),
        ))
        .expect("a loopback kube client builds")
    });
    let cfg = daimyo_sandbox::SandboxConfig {
        runtime_class: config
            .sandbox
            .runtime_class
            .clone()
            .unwrap_or_else(|| config.launcher.runtime_class.clone()),
        priority_class: config
            .sandbox
            .priority_class
            .clone()
            .unwrap_or_else(|| config.launcher.priority_class.clone()),
        image_pull_policy: config
            .sandbox
            .image_pull_policy
            .clone()
            .unwrap_or_else(|| "IfNotPresent".to_owned()),
        image_pull_secrets: config
            .sandbox
            .image_pull_secrets
            .clone()
            .unwrap_or_else(|| config.launcher.image_pull_secrets.clone()),
        warm_pools: config
            .sandbox
            .warm_pools
            .iter()
            .map(|(key, entry)| {
                (
                    key.clone(),
                    daimyo_sandbox::WarmPoolSpec {
                        template: entry.template.clone(),
                        warmpool: entry.warmpool.clone(),
                    },
                )
            })
            .collect(),
        // Only classes with `nix: true` use it.
        nix: config.nix.to_launcher_config(),
        exec_image: config
            .sandbox
            .exec_image
            .clone()
            .unwrap_or_else(|| config.launcher.sidecar_image.clone()),
        ready_timeout: config
            .sandbox
            .ready_timeout_secs
            .map(|secs| std::time::Duration::from_secs(secs.max(1)))
            .unwrap_or(daimyo_sandbox::DEFAULT_READY_TIMEOUT),
        image_pull_timeout: config
            .sandbox
            .image_pull_timeout_secs
            .map(std::time::Duration::from_secs)
            .unwrap_or(daimyo_sandbox::DEFAULT_IMAGE_PULL_TIMEOUT),
    };
    let service = daimyo_sandbox::SandboxService::with_policies(
        kube,
        store.share(),
        cfg,
        Arc::new(StorePolicies::new(store.share())),
    )
    // A swarm sandbox member's session mounts (roadmap #42) are materialized
    // in its container from the org's bucket.
    .with_workspace_stores(Arc::new(daimyo_archive::ObjectStores::new(
        &daimyo_archive::StorageConfig {
            endpoint: config.storage.endpoint.clone(),
            access_key_id: config.storage.access_key_id.clone(),
            secret_access_key: config.storage.secret_access_key.clone(),
            region: config.storage.region.clone(),
        },
    )));
    let Some(base) = git_proxy_base else {
        return Arc::new(service);
    };
    let mut exec_env = daimyo_api::git_proxy::GitExecEnv::new(
        issuer.clone(),
        base.clone(),
        Arc::new(daimyo_api::git_proxy::StoreLeaseFence::new(store.share())),
    );
    if let Some(grants) = git_grants {
        exec_env = exec_env.with_grants(grants);
    }
    let hook: Arc<dyn daimyo_sandbox::ExecEnv> = Arc::new(exec_env);
    let scope = config
        .sandbox
        .git_proxy
        .as_ref()
        .map(|section| section.scope)
        .unwrap_or_default();
    Arc::new(match scope {
        crate::config::GitProxyScope::All => service.with_exec_env(hook),
        crate::config::GitProxyScope::SwarmSandbox => service.with_member_exec_env(hook),
    })
}

/// The authorizer built from each org's mirrored `Policy` rows plus the baseline.
///
/// The same source serves the task engine and the workflow services (§7.4),
/// so workflow admission, approvals and the trigger consumer authorize
/// against the same policies the API uses (M4 Task C).
fn authz_source(store: Store) -> Arc<daimyo_api::StoreAuthz> {
    Arc::new(daimyo_api::StoreAuthz::new(store))
}

/// The secret store the broker mints git and http grants from (§9.1).
fn secrets(config: &Config, bao: &mut OpenBaoClients) -> Result<Arc<dyn SecretStore>, Error> {
    match config.secrets.kind {
        SecretsKind::Openbao => {
            let address = config.secrets.address.clone().ok_or_else(|| {
                Error::Usage("secrets.kind = openbao needs secrets.address".to_owned())
            })?;
            let auth = config.secrets.openbao_auth().map_err(Error::Usage)?;
            Ok(Arc::new(OpenBaoKv::new(
                bao.client(address, auth),
                config.secrets.mount.clone(),
            )))
        }
        SecretsKind::Static => {
            let mut store = StaticSecrets::new();
            for (path, keys) in &config.secrets.values {
                for (key, value) in keys {
                    store = store.insert(path.clone(), key.clone(), value.clone());
                }
            }
            Ok(Arc::new(store))
        }
    }
}

/// The OpenBao clients the signer and the secret store authenticate with
/// (§18.3): one per distinct address and auth method, so a signer and a
/// store pointed at the same OpenBao share one login and one renewal loop.
#[derive(Default)]
struct OpenBaoClients {
    clients: Vec<OpenBao>,
}

impl OpenBaoClients {
    /// The client for `address` and `auth`, created on first use.
    fn client(&mut self, address: Url, auth: OpenBaoAuthMethod) -> OpenBao {
        if let Some(client) = self
            .clients
            .iter()
            .find(|client| *client.address() == address && *client.method() == auth)
        {
            return client.clone();
        }
        let client = OpenBao::new(reqwest::Client::new(), address, auth);
        self.clients.push(client.clone());
        client
    }

    /// Starts each client's login and renewal loop; a loop ends once its
    /// client is dropped.
    fn spawn_maintenance(self) {
        for client in self.clients {
            client.spawn_maintenance();
        }
    }
}

/// Creates the JetStream streams of every org the store knows (§12.2).
async fn ensure_streams_for_known_orgs(store: &Store, nats: &NatsRouter) {
    let mut tx = match store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            tracing::warn!(error = %err, "could not list orgs to ensure streams");
            return;
        }
    };
    match orgs::list(&mut tx).await {
        Ok(rows) => {
            for row in rows {
                if let Ok(org) = OrgName::new(row.org_id)
                    && let Err(err) = nats.ensure_streams(&org).await
                {
                    tracing::warn!(%org, error = %err, "could not ensure streams");
                }
            }
        }
        Err(err) => tracing::warn!(error = %err, "could not list orgs to ensure streams"),
    }
}

/// Reads a secret file, trimming the trailing newline.
/// Starts agent tasks for workflow `agent` steps through task admission (§8.2, W4).
///
/// The `TaskLauncher` port lets workflow steps create tasks without the
/// workflow crate depending on the task engine: every step attempt starts (or
/// reattaches to, by idempotency key) exactly one task (D14).
struct AdmissionLauncher {
    admission: daimyo_engine::Admission,
    deps: Arc<EngineDeps>,
}

impl AdmissionLauncher {
    /// A launcher over the task engine's admission service.
    fn new(deps: Arc<EngineDeps>) -> Self {
        Self {
            admission: daimyo_engine::Admission::new(deps.clone()),
            deps,
        }
    }
}

#[async_trait]
impl daimyo_workflow::TaskLauncher for AdmissionLauncher {
    async fn authorize_workflow_lease(
        &self,
        principal: &daimyo_types::principal::Principal,
        project: &daimyo_types::ids::ProjectName,
        workflow: &str,
    ) -> Result<(), daimyo_types::problem::Problem> {
        use daimyo_authz::{Action, AuthzRequest, Resource};
        use daimyo_types::problem::{Problem, ProblemKind};
        let request = AuthzRequest {
            principal: principal.clone(),
            action: Action::WorkflowStart,
            resource: Resource::Workflow {
                org: principal.org().clone(),
                project: project.clone(),
                workflow: workflow.into(),
            },
            context: Default::default(),
        };
        let decision = self
            .deps
            .authz
            .authorizer(principal.org())
            .await?
            .authorize(&self.deps.store, &request, None)
            .await
            .map_err(|_| Problem::new(ProblemKind::Unavailable))?;
        if !decision.allowed {
            return Err(
                Problem::new(ProblemKind::PolicyDenied).with_detail("workflow lease denied")
            );
        }
        Ok(())
    }

    async fn authorize_workflow_signal(
        &self,
        principal: &daimyo_types::principal::Principal,
        org: &OrgName,
        project: &daimyo_types::ids::ProjectName,
        workflow: &str,
        run_id: &str,
        owner: &str,
    ) -> Result<(), daimyo_types::problem::Problem> {
        use daimyo_authz::{Action, AuthzRequest, Resource};
        use daimyo_types::problem::{Problem, ProblemKind};

        let authorizer = self.deps.authz.authorizer(principal.org()).await?;
        let request = AuthzRequest {
            principal: principal.clone(),
            action: Action::WorkflowSignal,
            resource: Resource::WorkflowRun {
                org: org.clone(),
                project: project.clone(),
                workflow: workflow.to_owned(),
                id: run_id.to_owned(),
                owner: owner.to_owned(),
            },
            context: Default::default(),
        };
        let decision = authorizer
            .authorize(&self.deps.store, &request, None)
            .await
            .map_err(|err| {
                tracing::warn!(error = %err, "workflow signal authorization failed");
                Problem::new(ProblemKind::Unavailable)
            })?;
        if !decision.allowed {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("workflow signal denied")
                .with_extra("policies", serde_json::json!(decision.policy_ids)));
        }
        Ok(())
    }

    async fn authorize_board(
        &self,
        principal: &daimyo_types::principal::Principal,
        id: &daimyo_types::ids::SwarmId,
        write: bool,
    ) -> Result<(), daimyo_types::problem::Problem> {
        daimyo_engine::Swarms::new(self.deps.clone())
            .authorize_board(principal, id, write)
            .await
    }

    async fn start_task(
        &self,
        principal: &daimyo_types::principal::Principal,
        req: daimyo_workflow::CreateTaskRequest,
    ) -> Result<daimyo_workflow::TaskRef, daimyo_types::problem::Problem> {
        let declared = req.memory;
        let view = self
            .admission
            .create_task_declared(
                principal,
                &daimyo_engine::CreateTask {
                    memory: Vec::new(),
                    org: req.org,
                    project: req.project,
                    agent: req.agent,
                    operation: req.operation,
                    input: req.input,
                    endpoint: req.endpoint,
                    idempotency_key: req.idempotency_key,
                    trigger: req.trigger,
                    deadline: req
                        .deadline
                        .filter(|d| !d.is_zero())
                        .map(|d| d.min(self.deps.cfg.deadline_max)),
                    request_id: None,
                    files: Vec::new(),
                    outcome: None,
                    background: false,
                    parent_tool_call_id: None,
                    model: req.model,
                    reasoning_effort: req.reasoning_effort,
                    priority: req.priority,
                    fairness_key: req.fairness_key,
                    ..Default::default()
                },
                &declared,
            )
            .await?;
        Ok(daimyo_workflow::TaskRef { id: view.id })
    }

    async fn start_session_turn(
        &self,
        principal: &daimyo_types::principal::Principal,
        req: daimyo_workflow::SessionTurnRequest,
    ) -> Result<daimyo_workflow::SessionTurnOutcome, daimyo_types::problem::Problem> {
        let sessions = daimyo_engine::session::Sessions::new(self.deps.clone());
        match sessions
            .send_to_keyed(
                principal,
                &daimyo_engine::session::SendKeyedSession {
                    org: req.org,
                    project: req.project,
                    agent: req.agent,
                    operation: req.operation,
                    endpoint: req.endpoint,
                    key: req.key,
                    on_missing: req.on_missing,
                    on_closed: req.on_closed,
                    idle_ttl: req.idle_ttl,
                    max_lifetime: req.max_lifetime,
                    input: req.input,
                    outcome: None,
                    idempotency_key: req.idempotency_key,
                    trigger: req.trigger.kind,
                    files: Vec::new(),
                    memory: Vec::new(),
                    declared_memory: req.memory,
                },
            )
            .await?
        {
            daimyo_engine::session::KeyedSessionOutcome::Started(turn) => {
                Ok(daimyo_workflow::SessionTurnOutcome::Started(
                    daimyo_workflow::TaskRef { id: turn.task.id },
                ))
            }
            daimyo_engine::session::KeyedSessionOutcome::Dropped { reason } => {
                Ok(daimyo_workflow::SessionTurnOutcome::Dropped { reason })
            }
        }
    }

    async fn post_swarm_trigger(
        &self,
        principal: &daimyo_types::principal::Principal,
        req: daimyo_workflow::SwarmTriggerRequest,
    ) -> Result<bool, daimyo_types::problem::Problem> {
        let swarms = daimyo_engine::Swarms::new(self.deps.clone());
        let posted = swarms
            .post_to_target(
                principal,
                &req.org,
                &req.project,
                req.swarm_id.as_ref(),
                req.swarm_key.as_deref(),
                &daimyo_engine::swarm::PostSwarmMessage {
                    to: req.to,
                    body: req.body,
                    files: Vec::new(),
                    correlation_id: None,
                    metadata: req.metadata,
                    steer: None,
                    idempotency_key: req.idempotency_key,
                },
            )
            .await?;
        Ok(posted.is_some())
    }

    async fn task_state(
        &self,
        task: &daimyo_types::ids::TaskId,
    ) -> Result<daimyo_workflow::TaskSnapshot, daimyo_types::problem::Problem> {
        use daimyo_types::problem::{Problem, ProblemKind};
        let mut tx = self.deps.store.engine_tx().await.map_err(|err| {
            Problem::new(ProblemKind::Unavailable)
                .with_detail(format!("the task could not be read: {err}"))
        })?;
        let row = daimyo_store::tasks::get(&mut tx, task)
            .await
            .map_err(|err| {
                Problem::new(ProblemKind::Unavailable)
                    .with_detail(format!("the task could not be read: {err}"))
            })?
            .ok_or_else(|| {
                Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("task {task} does not exist"))
            })?;
        // `Succeeded` carries the result, `NeedsReview` the blocked payload;
        // failure states carry no value (§11.1). A failed task's message is
        // the reason its workflow step or script run fails with.
        let value = match row.state {
            daimyo_types::task::TaskState::Succeeded => row.result.clone(),
            daimyo_types::task::TaskState::NeedsReview => row.blocked.clone(),
            _ => None,
        };
        Ok(daimyo_workflow::TaskSnapshot {
            state: row.state,
            value,
            failure_message: row.failure_message.clone(),
        })
    }

    async fn cancel_task(
        &self,
        principal: &daimyo_types::principal::Principal,
        task: &daimyo_types::ids::TaskId,
    ) -> Result<(), daimyo_types::problem::Problem> {
        match self.admission.cancel(principal, task, None).await {
            // `cancel` refuses a terminal task with a conflict; it is stopped.
            Err(problem) if problem.kind == daimyo_types::problem::ProblemKind::Conflict => Ok(()),
            Err(problem) => Err(problem),
            Ok(_) => Ok(()),
        }
    }

    async fn create_owned_swarm(
        &self,
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        principal: &daimyo_types::principal::Principal,
        owner: &str,
        policy: daimyo_types::crd::ClosePolicy,
        req: daimyo_workflow::StartSwarmStepRequest,
        bootstrap: serde_json::Value,
    ) -> Result<daimyo_types::ids::SwarmId, daimyo_types::problem::Problem> {
        daimyo_engine::Swarms::new(self.deps.clone())
            .create_owned_in(conn, principal, owner, policy, req, bootstrap)
            .await
    }

    async fn start_swarm_step(
        &self,
        principal: &daimyo_types::principal::Principal,
        req: daimyo_workflow::StartSwarmStepRequest,
    ) -> Result<daimyo_workflow::SwarmStepStartOutcome, daimyo_types::problem::Problem> {
        let swarms = daimyo_engine::Swarms::new(self.deps.clone());
        let is_ephemeral = req.key.is_none();
        let create_req = daimyo_engine::swarm::CreateSwarm::from(&req);
        let swarm = match swarms
            .create_with_missing_policy(principal, &create_req, req.on_missing)
            .await
        {
            Ok(view) => view,
            Err(problem)
                if problem.kind == daimyo_types::problem::ProblemKind::NotFound
                    && req.on_missing == daimyo_types::session::SessionMissingPolicy::Drop
                    && problem.extra.get("code")
                        == Some(&serde_json::json!("swarm_key_missing")) =>
            {
                return Ok(daimyo_workflow::SwarmStepStartOutcome::Dropped {
                    reason: "missing".to_owned(),
                });
            }
            Err(problem)
                if problem.kind == daimyo_types::problem::ProblemKind::Conflict
                    && req.on_closed == daimyo_types::session::SessionClosedPolicy::Drop
                    && problem.extra.get("code")
                        == Some(&serde_json::json!("swarm_key_closed")) =>
            {
                return Ok(daimyo_workflow::SwarmStepStartOutcome::Dropped {
                    reason: "closed".to_owned(),
                });
            }
            Err(problem) => return Err(problem),
        };
        let posted = match swarms
            .post_workflow_kickoff(
                principal,
                &swarm.id,
                &daimyo_engine::swarm::PostSwarmMessage {
                    to: req.to,
                    body: req.prompt,
                    files: Vec::new(),
                    correlation_id: None,
                    metadata: None,
                    steer: None,
                    idempotency_key: format!("{}/kickoff", req.idempotency_key),
                },
                req.on_busy,
            )
            .await
        {
            Ok(daimyo_engine::swarm::WorkflowKickoffOutcome::Posted(posted)) => posted,
            Ok(daimyo_engine::swarm::WorkflowKickoffOutcome::Busy) => {
                return Ok(daimyo_workflow::SwarmStepStartOutcome::Busy { swarm_id: swarm.id });
            }
            Ok(daimyo_engine::swarm::WorkflowKickoffOutcome::DroppedBusy) => {
                return Ok(daimyo_workflow::SwarmStepStartOutcome::Dropped {
                    reason: "busy".to_owned(),
                });
            }
            Err(err) => {
                if is_ephemeral {
                    let _ = swarms.close(principal, &swarm.id).await;
                }
                return Err(err);
            }
        };
        Ok(daimyo_workflow::SwarmStepStartOutcome::Started(
            daimyo_workflow::SwarmStepRef {
                swarm_id: swarm.id,
                kickoff_seq: posted.seq,
            },
        ))
    }

    async fn swarm_step_state(
        &self,
        swarm: &daimyo_types::ids::SwarmId,
        kickoff_seq: i64,
    ) -> Result<daimyo_workflow::SwarmStepSnapshot, daimyo_types::problem::Problem> {
        let swarms = daimyo_engine::Swarms::new(self.deps.clone());
        let info = swarms.step_snapshot(swarm, kickoff_seq).await?;
        let items = info
            .items
            .into_iter()
            .map(|item| serde_json::to_value(item).unwrap_or(serde_json::Value::Null))
            .collect();
        Ok(daimyo_workflow::SwarmStepSnapshot {
            state: info.state,
            quiescent: info.quiescent,
            owner_messages: info.owner_messages,
            items,
            settled_spend_usd: info.settled_spend_usd,
        })
    }

    async fn close_owned_swarms(&self, run: &str) -> Result<(), daimyo_types::problem::Problem> {
        daimyo_engine::swarm::close_owned(&self.deps, Some(run))
            .await
            .map(drop)
    }

    async fn close_swarm_step(
        &self,
        principal: &daimyo_types::principal::Principal,
        swarm: &daimyo_types::ids::SwarmId,
    ) -> Result<(), daimyo_types::problem::Problem> {
        let swarms = daimyo_engine::Swarms::new(self.deps.clone());
        match swarms.close(principal, swarm).await {
            Ok(_) => Ok(()),
            Err(problem)
                if problem.kind == daimyo_types::problem::ProblemKind::Conflict
                    || problem.kind == daimyo_types::problem::ProblemKind::NotFound =>
            {
                Ok(())
            }
            Err(problem) => Err(problem),
        }
    }
}

/// Flags the workflow that owns a finished task (the engine's `TaskTerminal` port).
///
/// The single shared [`daimyo_workflow::WorkflowEngine`] call is the in-process
/// half of the wake-up; the workflow engine's periodic reconciliation covers
/// a crash between the task's terminal commit and this hook (§11.3).
struct WorkflowAdvanceHook {
    engine: daimyo_workflow::WorkflowEngine,
}

impl WorkflowAdvanceHook {
    /// A hook flagging through `deps`.
    fn new(deps: Arc<daimyo_workflow::WorkflowDeps>) -> Self {
        Self {
            engine: daimyo_workflow::WorkflowEngine::new(deps),
        }
    }
}

/// Makes machine `call`s (INV-CALL-1) with the workflow `call` executor:
/// the same grant checks, credentials, redirect-free client and bounds.
struct MachineCalls {
    workflow: Arc<daimyo_workflow::WorkflowDeps>,
}

#[async_trait]
impl daimyo_engine::machine_host::calls::CallExecutor for MachineCalls {
    fn authorize_operation(
        &self,
        grant: &daimyo_types::crd::GrantSpec,
        path: &str,
    ) -> Result<(), daimyo_types::machine::CallFailure> {
        use daimyo_types::machine::CallFailure::Refused;
        let http = grant
            .http
            .as_ref()
            .filter(|h| !h.internal)
            .ok_or_else(|| Refused("no public HTTP grant".into()))?;
        daimyo_workflow::call::check_http_path(path, &http.path_prefixes)
            .map(|_| ())
            .map_err(Refused)
    }
    async fn call(
        &self,
        caller: &daimyo_engine::machine_host::calls::CallCaller,
        grants: &[daimyo_types::crd::GrantSpec],
        request: &serde_json::Value,
        timeout: std::time::Duration,
    ) -> Result<serde_json::Value, daimyo_types::machine::CallFailure> {
        use daimyo_types::machine::CallFailure::{Refused, Retryable};
        let resolved: daimyo_workflow::call::ResolvedCall = serde_json::from_value(request.clone())
            .map_err(|e| Refused(format!("call request: {e}")))?;
        let openbao_path = {
            let mut conn = self
                .workflow
                .store
                .engine_conn()
                .await
                .map_err(|e| Retryable(e.to_string()))?;
            orgs::get(&mut conn, &caller.org)
                .await
                .map_err(|e| Retryable(e.to_string()))?
                .and_then(|row| serde_json::from_value::<daimyo_types::crd::OrgSpec>(row.spec).ok())
                .map(|spec| spec.secrets.openbao_path)
        };
        let identity = daimyo_workflow::call::CallIdentity {
            org: caller.org.clone(),
            project: caller.project.clone(),
            kind: caller.kind,
            caller: caller.caller.clone(),
            run: caller.run.clone(),
            swarm_id: caller.swarm_id.clone(),
        };
        daimyo_workflow::call::execute_resolved(
            &self.workflow.http,
            &*self.workflow.secrets,
            openbao_path.as_deref(),
            self.workflow.task_issuer.as_deref(),
            Some(&identity),
            grants,
            &resolved,
            timeout,
            "machine",
        )
        .await
        .map(|execution| execution.output)
    }
}

#[async_trait]
impl daimyo_engine::TaskTerminal for WorkflowAdvanceHook {
    async fn on_task_terminal(&self, task_id: &str) {
        if let Err(err) = self.engine.on_task_terminal(task_id).await {
            tracing::warn!(task = %task_id, title = %err.title, "workflow advance flag failed");
        }
    }
}
fn read_secret(path: &std::path::Path) -> Result<String, Error> {
    let text = std::fs::read_to_string(path).map_err(|source| Error::Listen {
        addr: path.display().to_string(),
        source,
    })?;
    Ok(text.trim().to_owned())
}

/// The `FinishTasks` callback the sweeper finishes terminal tasks with (§9.3).
///
/// Finishing deletes the pod, the grants Secret and the config ConfigMap
/// through the backend, then clears `tasks.backend_handle` so the sweep
/// finishes each task exactly once. Failures are logged for the next sweep.
fn finish_tasks(deps: Arc<EngineDeps>) -> daimyo_broker::FinishTasks {
    Arc::new(move |task: &daimyo_types::ids::TaskId| {
        let deps = deps.clone();
        let task = task.clone();
        Box::pin(async move {
            let mut tx = match deps.store.engine_tx().await {
                Ok(tx) => tx,
                Err(err) => {
                    tracing::warn!(%task, error = %err, "sweep finish skipped: no transaction");
                    return;
                }
            };
            let Some(row) = daimyo_store::tasks::get(&mut tx, &task)
                .await
                .unwrap_or(None)
            else {
                return;
            };
            let _ = tx.commit().await;
            // Session turn handles are delivery context, not backend pods.
            if row.session_id.is_none()
                && let Some(handle) = row.backend_handle.clone()
            {
                let handle = daimyo_launcher::Handle(handle);
                if let Err(err) = deps.backend.finish(&handle).await {
                    tracing::warn!(%task, error = %err, "sweep finish failed");
                    return;
                }
            }
            let Ok(mut tx) = deps.store.engine_tx().await else {
                return;
            };
            if let Err(err) = daimyo_store::tasks::clear_backend_handle(&mut tx, &task).await {
                tracing::warn!(%task, error = %err, "sweep handle clear failed");
                return;
            }
            if let Err(err) = tx.commit().await {
                tracing::warn!(%task, error = %err, "sweep handle clear did not commit");
            }
            // The sweep is the crash path: a terminal task the supervisor never
            // settled still loses its sandboxes here (§10). Idempotent, like settle.
            daimyo_engine::cleanup_workload_sandboxes(
                &deps,
                &daimyo_types::workload::Workload::Task(task.clone()),
            )
            .await;
        })
    })
}

/// Runs the broker sweep plus provisional-ledger reconciliation and the
/// orphan task-object reap until shutdown.
///
/// The sweep itself holds `LockKey::Sweeps`, so only one replica sweeps;
/// reconciliation and the reap run on every replica but are idempotent.
async fn sweep_loop(
    deps: Arc<EngineDeps>,
    broker: Arc<Broker>,
    store: Store,
    shutdown: CancellationToken,
) -> Result<(), Error> {
    let finish = finish_tasks(deps.clone());
    // Expired files are deleted on the same tick, under the same lock
    // (§11c.2): at most one replica sweeps either.
    let sweep_deps = deps.clone();
    let compactor =
        Arc::new(daimyo_engine::session::workspace_compaction::WorkspaceCompactor::new());
    let on_sweep: daimyo_broker::SweepTick = Arc::new(move || {
        let deps = sweep_deps.clone();
        let compactor = compactor.clone();
        Box::pin(async move {
            match daimyo_engine::files::sweep_expired(&deps, 500).await {
                Ok(0) => {}
                Ok(removed) => tracing::info!(removed, "sweep deleted expired files"),
                Err(error) => tracing::warn!(error = ?error, "files sweep failed"),
            }
            compactor.tick(&deps).await;
        })
    });
    // The sweep future owns the lock discipline; reconciliation rides along
    // on the same interval without holding any lock.
    let reconcile_deps = deps;
    let reconcile_shutdown = shutdown.clone();
    let mut reconcile = tokio::task::JoinSet::new();
    reconcile.spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = reconcile_shutdown.cancelled() => break,
                _ = tokio::time::sleep(daimyo_broker::DEFAULT_SWEEP_INTERVAL) => {}
            }
            if reconcile_shutdown.is_cancelled() {
                break;
            }
            daimyo_engine::reconcile_provisional(&reconcile_deps, 5).await;
            // Task objects no handle-driven finish reaches: failed starts,
            // crashes mid-start, closed sessions.
            let reaped = daimyo_engine::reap_orphan_task_objects(&reconcile_deps).await;
            if reaped > 0 {
                tracing::info!(reaped, "sweep reaped orphan task objects");
            }
        }
    });
    broker
        .task_sweeper(
            store,
            daimyo_broker::DEFAULT_SWEEP_INTERVAL,
            finish,
            on_sweep,
            shutdown,
        )
        .await
        .map_err(Error::Broker)?;
    reconcile.abort_all();
    Ok(())
}

/// Reconciles each eligible audit day at start and at 00:15 UTC each day.
///
/// This is a supervised background task, so it cannot delay readiness. A
/// shutdown ends it at the next org or day boundary.
async fn audit_export_loop(
    deps: Arc<EngineDeps>,
    store: Store,
    storage: daimyo_archive::StorageConfig,
    reconcile_from: Option<chrono::NaiveDate>,
    shutdown: CancellationToken,
) {
    loop {
        export_window(&deps, &store, &storage, reconcile_from, &shutdown).await;
        if shutdown.is_cancelled() {
            break;
        }
        let now = chrono::Utc::now();
        let next = next_0015_utc(now);
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep((next - now).to_std().unwrap_or(std::time::Duration::ZERO)) => {}
        }
    }
}

/// Reconciles every day in the eligible window for every known org.
async fn export_window(
    deps: &Arc<EngineDeps>,
    store: &Store,
    storage: &daimyo_archive::StorageConfig,
    reconcile_from: Option<chrono::NaiveDate>,
    shutdown: &CancellationToken,
) {
    let mut tx = match store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            tracing::warn!(error = %err, "audit reconciliation skipped: orgs unreadable");
            return;
        }
    };
    let orgs = match orgs::list(&mut tx).await {
        Ok(orgs) => orgs,
        Err(err) => {
            tracing::warn!(error = %err, "audit reconciliation skipped: orgs unreadable");
            return;
        }
    };
    let _ = tx.commit().await;
    // Settle first so the reports cover spend recorded just before midnight.
    daimyo_engine::reconcile_provisional(deps, 5).await;
    let days: Vec<_> = daimyo_archive::reconcile_days(chrono::Utc::now(), reconcile_from).collect();
    for row in orgs {
        let Ok(org) = OrgName::new(row.org_id.clone()) else {
            continue;
        };
        let bucket = row
            .spec
            .get("storage")
            .and_then(|storage| storage.get("bucket"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("daimyo-dev")
            .to_owned();
        let exporter =
            daimyo_archive::AuditExporter::new(daimyo_archive::ObjectStores::new(storage), bucket);
        for day in &days {
            if shutdown.is_cancelled() {
                return;
            }
            let _ = exporter.reconcile_day(store, &org, *day).await;
        }
    }
}

/// Next 00:15 UTC after `now`.
fn next_0015_utc(now: chrono::DateTime<chrono::Utc>) -> chrono::DateTime<chrono::Utc> {
    let midnight = now
        .date_naive()
        .and_hms_opt(0, 15, 0)
        .expect("00:15 exists")
        .and_utc();
    if midnight > now {
        midnight
    } else {
        midnight + chrono::Duration::days(1)
    }
}

/// Records schedule fires on the engine's Prometheus registry (§12.6).
struct ScheduleMetrics(daimyo_engine::Metrics);

impl daimyo_workflow::ScheduleMetrics for ScheduleMetrics {
    fn observe(&self, org: &str, kind: &str, result: &str) {
        self.0.observe_schedule_fire(org, kind, result);
    }

    fn observe_missed(&self, org: &str, kind: &str, count: u64) {
        self.0
            .observe_schedule_fires(org, kind, "skipped_missed", count);
        self.0.observe_schedule_slots_skipped(org, count);
    }

    fn observe_paused(&self, org: &str, kind: &str, count: u64) {
        self.0
            .observe_schedule_fires(org, kind, "skipped_paused", count);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A failed role is reported even when another never stops.
    #[tokio::test(start_paused = true)]
    async fn a_failed_role_is_returned_past_a_role_that_never_stops() {
        let shutdown = CancellationToken::new();
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(std::future::pending::<Result<(), Error>>());
        tasks.spawn(async { Err(Error::Messaging("the role broke".to_owned())) });
        let ran = tokio::time::timeout(
            ROLE_DRAIN + Duration::from_secs(1),
            run_roles(tasks, &shutdown, ROLE_DRAIN),
        )
        .await
        .expect("the roles are cut at the deadline");
        assert!(matches!(ran, Err(Error::Messaging(_))), "{ran:?}");
        assert!(shutdown.is_cancelled());
    }

    /// The dev config `scripts/dev-native.sh` runs with, plus the launcher
    /// section it supplies.
    fn dev() -> Config {
        let dev = include_str!("../../../deploy/dev/daimyo.toml");
        toml::from_str(&format!(
            "{dev}\n[launcher]\nkind = \"fake\"\nsidecarImage = \"sidecar\"\n"
        ))
        .expect("the dev config parses")
    }

    /// Without a `baseUrl`, sandboxes are told the git listener on the
    /// server's own host, never the API's `/v1/git/` (which it no longer
    /// serves); a `baseUrl` wins, and one not ending in `/v1/git/` is refused.
    #[test]
    fn the_git_proxy_base_defaults_to_the_git_listener() {
        let mut config = dev();
        config.public_base_url = Url::parse("https://daimyo.example/").unwrap();
        assert_eq!(git_proxy_base(&config).unwrap(), None, "off by default");
        config.sandbox.git_proxy =
            Some(toml::from_str("enabled = true").expect("a git proxy section"));
        assert_eq!(
            git_proxy_base(&config).unwrap().unwrap().as_str(),
            "http://daimyo.example:8082/v1/git/"
        );
        config.sandbox.git_proxy =
            Some(toml::from_str("enabled = true\nlisten = '127.0.0.1:9000'").unwrap());
        assert_eq!(
            git_proxy_base(&config).unwrap().unwrap().as_str(),
            "http://daimyo.example:9000/v1/git/"
        );
        config.sandbox.git_proxy = Some(
            toml::from_str(
                "enabled = true\nbaseUrl = 'http://daimyo-api.daimyo-system.svc.cluster.local:8082/v1/git/'",
            )
            .unwrap(),
        );
        assert_eq!(
            git_proxy_base(&config).unwrap().unwrap().as_str(),
            "http://daimyo-api.daimyo-system.svc.cluster.local:8082/v1/git/"
        );
        config.sandbox.git_proxy =
            Some(toml::from_str("enabled = true\nbaseUrl = 'http://h:8082/'").unwrap());
        assert!(git_proxy_base(&config).is_err());
    }

    #[test]
    fn broker_receives_server_agent_call_limits() {
        let mut config = dev();
        config.agent_calls = daimyo_types::grants::AgentCallLimits {
            concurrent: 2,
            total: 7,
        };
        assert_eq!(
            broker_config(&config).unwrap().agent_call_limits,
            config.agent_calls
        );
    }

    /// Regression: the server built its broker without the storage credential,
    /// so every `s3` grant and journal sink refused to mint ("the server has no
    /// S3 credential"). The broker must carry the same `[storage]` credential
    /// the archive and the presigned URLs use.
    #[test]
    fn the_broker_carries_the_storage_credential() {
        let config = dev();
        let broker = broker_config(&config).expect("the dev config builds a broker config");
        let storage = broker
            .storage
            .expect("s3 grants and journal sinks need the storage credential");
        let endpoint = Url::parse(&config.storage.endpoint).expect("the endpoint is a URL");
        assert_eq!(storage.endpoint.as_str(), endpoint.as_str());
        assert_eq!(storage.access_key_id, config.storage.access_key_id);
        assert_eq!(storage.secret_access_key, config.storage.secret_access_key);
        assert_eq!(storage.region, config.storage.region);
    }
}
