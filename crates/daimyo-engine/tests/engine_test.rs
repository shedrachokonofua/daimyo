//! Integration tests for the task engine (§8.2–8.5).
//!
//! These need the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-engine`.
//! Each test migrates its own database, so they run in parallel.

mod agent;
mod outages;
mod outcomes;
mod support;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use daimyo_authz::Authorizer;
use daimyo_broker::{Broker, BrokerConfig, ModelKeyRequest, ModelKeys, StaticSecrets};
use daimyo_config::CompiledOperation;
use daimyo_engine::{Admission, AuthzSource, CreateTask, Engine, EngineConfig, ListTasks};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::{Backend, Handle, LaunchError, LaunchSpec};
use daimyo_store::tasks::{self, TaskRow};
use daimyo_store::{Store, task_events};
use daimyo_types::contract::Blocked;
use daimyo_types::crd::{
    ConfigRef, GrantAuth, GrantSpec, HeaderRef, HttpGrant, McpGrant, ModelGrant, OrgSpec, Quotas,
    Resources, SecretRef,
};
use daimyo_types::git_route::{GitRestriction, RunnerGitSupport};
use daimyo_types::grants::{IssuedGrant, SecretString};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::principal::{Actor, Principal};
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{FailureReason, TaskState, TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use object_store::ObjectStoreExt;
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use tokio_util::sync::CancellationToken;
use url::Url;

use agent::{Mode, ScriptedAgent};

/// The org every test runs in.
const ORG: &str = "seven30";
/// The project the test agents belong to.
const PROJECT: &str = "marrow";
/// The agent whose output schema accepts the echo result.
const AGENT: &str = "marrow";
/// The agent whose output schema rejects the echo result.
const STRICT_AGENT: &str = "marrow-strict";
/// An agent whose second grant reads a secret that does not exist.
const MINT_FAILS_AGENT: &str = "marrow-mint-fails";

/// The agent used by the always-enabled Deskplane adoption regression.
const DESKPLANE_AGENT: &str = "marrow-deskplane";

/// The lease TTL the timing-sensitive tests (adoption, deadline-expiry) task
/// with. One named constant keeps the waits derived below honest: every wait
/// that must outlast the lease reads this instead of guessing.
const LEASE_TTL: Duration = Duration::from_millis(600);

/// The maintenance database URL; tests create their own database inside it.
fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
             `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

/// Rewrites a `postgres://user:pass@host:port/db` URL for another role and database.
fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

/// The database name at the end of a URL.
fn db_name(url: &str) -> String {
    url.rsplit('/').next().unwrap_or("daimyo").to_owned()
}

/// A model gateway that records what the broker asked of it.
struct RecordingKeys {
    created: Mutex<Vec<String>>,
    deleted: Mutex<Vec<String>>,
    next: AtomicU64,
    /// What the gateway reports as every key's spend, or `None` for no
    /// figure at all. A test changes it to model LiteLLM's flush lag.
    spend: Mutex<Option<f64>>,
}

impl RecordingKeys {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            created: Mutex::new(Vec::new()),
            deleted: Mutex::new(Vec::new()),
            next: AtomicU64::new(1),
            spend: Mutex::new(Some(0.01)),
        })
    }

    fn created(&self) -> Vec<String> {
        self.created.lock().expect("lock").clone()
    }

    fn deleted(&self) -> Vec<String> {
        self.deleted.lock().expect("lock").clone()
    }

    fn set_spend(&self, usd: Option<f64>) {
        *self.spend.lock().expect("lock") = usd;
    }
}

#[async_trait]
impl ModelKeys for RecordingKeys {
    async fn create(&self, _req: ModelKeyRequest) -> daimyo_broker::Result<(String, SecretString)> {
        let id = format!("key-{}", self.next.fetch_add(1, Ordering::SeqCst));
        self.created.lock().expect("lock").push(id.clone());
        Ok((id, SecretString::new("sk-test")))
    }

    async fn delete(&self, key_id: &str) -> daimyo_broker::Result<()> {
        self.deleted.lock().expect("lock").push(key_id.to_owned());
        Ok(())
    }

    async fn spend(&self, _key_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(*self.spend.lock().expect("lock"))
    }
    async fn user_spend(&self, _user_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(None)
    }
}

/// A backend that records its calls and can make its instances vanish.
struct RecordingBackend {
    inner: daimyo_launcher::FakeBackend,
    calls: Mutex<Vec<String>>,
    replacements: parking_lot::Mutex<Vec<daimyo_types::grants::GrantsFile>>,
    gone: std::sync::atomic::AtomicBool,
    /// Set once `finish` succeeds, so cleanup fixtures can prove the release
    /// worker ran only after backend teardown.
    finished: Arc<AtomicBool>,
}

impl RecordingBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: daimyo_launcher::FakeBackend::new(),
            calls: Mutex::new(Vec::new()),
            replacements: parking_lot::Mutex::new(Vec::new()),
            gone: std::sync::atomic::AtomicBool::new(false),
            finished: Arc::new(AtomicBool::new(false)),
        })
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().expect("lock").clone()
    }

    fn count(&self, call: &str) -> usize {
        self.calls()
            .into_iter()
            .filter(|entry| entry == call)
            .count()
    }

    /// Makes every instance look gone, as if the pod had been deleted.
    fn vanish(&self) {
        self.gone.store(true, Ordering::SeqCst);
    }

    /// A flag set after `finish` succeeds; the fake release endpoint shares it
    /// to reject a release that arrives before the backend is gone.
    fn finished_flag(&self) -> Arc<AtomicBool> {
        self.finished.clone()
    }
}

#[async_trait]
impl Backend for RecordingBackend {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.calls.lock().expect("lock").push("start".to_owned());
        self.inner.start(spec).await
    }

    async fn read_grants(
        &self,
        handle: &Handle,
    ) -> Result<daimyo_types::grants::GrantsFile, LaunchError> {
        self.inner.read_grants(handle).await
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        if self.gone.load(Ordering::SeqCst) {
            return Ok(None);
        }
        self.calls.lock().expect("lock").push("locate".to_owned());
        self.inner.locate(handle).await
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.calls.lock().expect("lock").push("finish".to_owned());
        self.inner.finish(handle).await?;
        self.finished.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
        timeout: std::time::Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.calls.lock().expect("lock").push("exec".to_owned());
        self.inner.exec_in_sidecar(handle, argv, timeout).await
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await?;
        self.replacements.lock().push(grants.clone());
        Ok(())
    }
}

/// A [`daimyo_engine::SandboxCleaner`] that records the tasks it cleaned.
struct RecordingCleaner {
    cleaned: Mutex<Vec<TaskId>>,
}

impl RecordingCleaner {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            cleaned: Mutex::new(Vec::new()),
        })
    }

    fn cleaned(&self) -> Vec<TaskId> {
        self.cleaned.lock().expect("lock").clone()
    }
}

#[async_trait]
impl daimyo_engine::SandboxCleaner for RecordingCleaner {
    async fn delete_owned_by(&self, workload: &Workload) {
        let Some(task) = workload.task() else {
            panic!("these tests only clean task sandboxes, got {workload}");
        };
        self.cleaned.lock().expect("lock").push(task.clone());
    }
}

/// A [`Backend`] that runs the echo agent and captures the launch spec's
/// grants, so tests can read the minted task token.
struct GrantsCaptor {
    inner: daimyo_launcher::FakeBackend,
    grants: Mutex<std::collections::BTreeMap<String, Vec<IssuedGrant>>>,
    env: Mutex<std::collections::BTreeMap<String, String>>,
    files: Mutex<Option<String>>,
}

impl GrantsCaptor {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: daimyo_launcher::FakeBackend::new(),
            grants: Mutex::new(std::collections::BTreeMap::new()),
            env: Mutex::new(std::collections::BTreeMap::new()),
            files: Mutex::new(None),
        })
    }

    /// The presigned file inputs from the captured launch spec (§11c.2).
    fn files(&self) -> Option<String> {
        self.files.lock().expect("lock").clone()
    }

    /// Select by task: the engine may launch both the parent and the child.
    fn daimyo_api_token(&self, task: &TaskId) -> Option<String> {
        self.grants
            .lock()
            .expect("lock")
            .get(task.as_str())?
            .iter()
            .find_map(|grant| match grant {
                IssuedGrant::DaimyoApi { token, .. } => Some(token.expose().to_owned()),
                _ => None,
            })
    }
}

#[async_trait]
impl Backend for GrantsCaptor {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.grants
            .lock()
            .expect("lock")
            .insert(spec.target.workload.to_string(), spec.grants.grants.clone());
        *self.env.lock().expect("lock") = spec.env.clone();
        *self.files.lock().expect("lock") = spec.files.clone();
        self.inner.start(spec).await
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.inner.locate(handle).await
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.inner.finish(handle).await
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
        timeout: std::time::Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, argv, timeout).await
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await
    }
}

/// The `act` claim of a task token, decoded without verification: the test
/// holds no verifier for the harness issuer, and only reads the claim back.
fn token_act(token: &str) -> Value {
    use base64::Engine;
    let payload = token.split('.').nth(1).expect("a compact JWT");
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .expect("payload decodes");
    let claims: Value = serde_json::from_slice(&bytes).expect("claims parse");
    claims.get("act").cloned().unwrap_or(Value::Null)
}

/// An [`AuthzSource`] that permits `agent::invoke` for tasks, so the baseline
/// `baseline-task-calls` forbid is the only thing that can deny a task's call.
struct PermittingTaskInvoke(Arc<Authorizer>);

#[async_trait]
impl AuthzSource for PermittingTaskInvoke {
    async fn authorizer(&self, _org: &OrgName) -> Result<Arc<Authorizer>, Problem> {
        Ok(self.0.clone())
    }
}

/// The org's baseline authorizer; M1 loads no `Policy` resources.
struct BaselineAuthz(Arc<Authorizer>);

#[async_trait]
impl AuthzSource for BaselineAuthz {
    async fn authorizer(&self, _org: &OrgName) -> Result<Arc<Authorizer>, Problem> {
        Ok(self.0.clone())
    }
}

/// One test's database, engine wiring and seed data.
struct Harness {
    cleanup: support::CleanupFixture,
    // Owns the test database: dropped (and the database with it) when the
    // test ends, so acceptance loops never leak hundreds of databases.
    _db: daimyo_store::TestDatabase,
    store: Store,
    backend: Arc<RecordingBackend>,
    keys: Arc<RecordingKeys>,
    org: OrgName,
    project: ProjectName,
}

impl Harness {
    /// Copies a migrated database and seeds the org, its agents and their endpoints.
    async fn new(concurrent_tasks: Option<u32>) -> Self {
        Self::with_cleanup(concurrent_tasks, support::cleanup_enabled()).await
    }

    async fn with_cleanup(concurrent_tasks: Option<u32>, enabled: bool) -> Self {
        // The engine logs why a supervision step failed; without a subscriber
        // those warnings vanish and a timeout is the only symptom.
        // Avoid capturing every SQL statement in the polling loops. Use
        // RUST_LOG=debug to include queries when investigating a failure.
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("debug,sqlx=warn")),
            )
            .with_test_writer()
            .try_init();
        // `TestDatabase` is already migrated (copied from the template); only
        // connect and seed. The guard drops the database when the test ends.
        let db = daimyo_store::TestDatabase::create(&base_url())
            .await
            .expect("create test database");
        let owner_url = db.url.clone();
        let store = Store::connect(
            &url_for(&owner_url, "daimyo_api", &db_name(&owner_url)),
            &owner_url,
        )
        .await
        .expect("connect");
        let db = db.with_pools(&store);
        let org = OrgName::new(ORG).unwrap();
        let project = ProjectName::new(PROJECT).unwrap();

        let mut spec = serde_json::to_value(OrgSpec {
            external_agents: Default::default(),
            token_exchange: Vec::new(),
            litellm: None,
            lease_groups: Default::default(),
            issuers: Vec::new(),
            namespaces: daimyo_types::crd::Namespaces {
                config: "org-seven30".to_owned(),
                tasks: "seven30-tasks".to_owned(),
            },
            quotas: Quotas {
                concurrent_tasks,
                concurrent_sandboxes: None,
                concurrent_sessions: None,
            },
            budget: Default::default(),
            storage: daimyo_types::crd::Storage {
                bucket: "daimyo-seven30".to_owned(),
            },
            secrets: daimyo_types::crd::Secrets {
                openbao_path: "orgs/seven30".to_owned(),
            },
            webhooks: Vec::new(),
            git: None,
            tool_policies: Vec::new(),
            kubernetes: None,
        })
        .unwrap();
        // The spec is stored as the CR's `spec` object, which is what the API reads.
        if let Some(object) = spec.as_object_mut() {
            object.remove("git");
        }
        let mut tx = store.engine_tx().await.expect("tx");
        daimyo_store::orgs::upsert(&mut tx, ORG, &spec, 1)
            .await
            .expect("org");
        for (agent, output_schema) in [
            (AGENT, json!({"type": "object", "required": ["echo"]})),
            (
                STRICT_AGENT,
                json!({"type": "object", "required": ["result"]}),
            ),
        ] {
            seed_agent(&mut tx, &org, &project, agent, output_schema, Vec::new()).await;
        }
        tx.commit().await.expect("seed");

        let backend = RecordingBackend::new();
        let cleanup = support::CleanupFixture::new(enabled, backend.finished_flag()).await;
        Self {
            cleanup,
            _db: db,
            store,
            backend,
            keys: RecordingKeys::new(),
            org,
            project,
        }
    }

    /// Engine dependencies with a fast lease so adoption is quick to test.
    fn deps(&self, lease_ttl: Duration) -> Arc<daimyo_engine::EngineDeps> {
        self.deps_with_options(lease_ttl, self.backend.clone(), None)
    }

    /// Admission over the harness's engine dependencies.
    fn admission(&self, lease_ttl: Duration) -> Admission {
        Admission::new(self.deps(lease_ttl))
    }

    /// Engine dependencies with every option the tests vary.
    fn deps_with_options(
        &self,
        lease_ttl: Duration,
        backend: Arc<dyn Backend>,
        archive: Option<Arc<daimyo_archive::TaskArchive>>,
    ) -> Arc<daimyo_engine::EngineDeps> {
        self.deps_with_release_url(lease_ttl, backend, archive, self.cleanup.release_url())
    }

    /// [`Harness::deps_with_options`] with an optional release endpoint.
    ///
    /// `None` keeps the disabled suite's semantics: the broker builds no
    /// release client, never touches `deskplane_cleanup`, and the independent
    /// sweeper exits without taking its lock.
    fn deps_with_release_url(
        &self,
        lease_ttl: Duration,
        backend: Arc<dyn Backend>,
        archive: Option<Arc<daimyo_archive::TaskArchive>>,
        release_url: Option<Url>,
    ) -> Arc<daimyo_engine::EngineDeps> {
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([
            self.org.clone(),
            OrgName::new("beta").unwrap(),
        ]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.test").expect("url"),
            signer,
        ));
        let mut config = BrokerConfig::new(
            Url::parse("http://litellm.test").expect("url"),
            Url::parse("http://daimyo.test").expect("url"),
            Url::parse("http://git.test").expect("url"),
        );
        config.deskplane_release_url = release_url;
        let broker = Arc::new(Broker::new(
            self.keys.clone(),
            issuer,
            config,
            Arc::new(StaticSecrets::new()),
        ));
        let authorizer = Arc::new(Authorizer::new(&[]).expect("baseline policies load"));
        self.cleanup
            .start_worker(broker.clone(), self.store.share());
        let cfg = EngineConfig {
            replica_id: format!("test-{}", ulid::Ulid::generate()),
            lease_ttl,
            lease_renew: lease_ttl / 4,
            cancel_grace: Duration::from_millis(500),
            poll_interval: Duration::from_millis(20),
            adoption_interval: Duration::from_millis(20),
            ..EngineConfig::default()
        };
        let search =
            daimyo_engine::postgres_search_backend(self.store.share(), broker.clone(), &cfg);
        Arc::new(daimyo_engine::EngineDeps {
            store: self.store.share(),
            live: None,
            backend,
            broker,
            archive,
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(BaselineAuthz(authorizer)),
            cfg,
            sandbox: None,
            workflow: None,
            search,
        })
    }

    /// Engine dependencies with a [`daimyo_engine::SandboxCleaner`] attached.
    fn deps_with_sandbox(
        &self,
        lease_ttl: Duration,
        sandbox: Arc<dyn daimyo_engine::SandboxCleaner>,
    ) -> Arc<daimyo_engine::EngineDeps> {
        let plain = self.deps_with_options(lease_ttl, self.backend.clone(), None);
        let authorizer = Arc::new(Authorizer::new(&[]).expect("baseline policies load"));
        Arc::new(daimyo_engine::EngineDeps {
            store: plain.store.share(),
            live: plain.live.clone(),
            backend: plain.backend.clone(),
            broker: plain.broker.clone(),
            archive: None,
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(BaselineAuthz(authorizer)),
            cfg: plain.cfg.clone(),
            sandbox: Some(sandbox),
            workflow: None,
            search: plain.search.clone(),
        })
    }

    /// Engine dependencies with a caller-supplied backend.
    fn deps_with_backend(
        &self,
        lease_ttl: Duration,
        backend: Arc<dyn Backend>,
    ) -> Arc<daimyo_engine::EngineDeps> {
        self.deps_with_options(lease_ttl, backend, None)
    }

    /// An [`AuthzSource`] that permits `agent::invoke` for tasks on top of the
    /// baseline, so only `baseline-task-calls` can deny a task's call.
    fn permitting_task_invoke(&self) -> Arc<dyn AuthzSource> {
        let permitting = Arc::new(
            Authorizer::new(&[(
                "org-task-invoke".to_owned(),
                r#"permit(principal is Task, action == Action::"agent::invoke", resource is Operation);"#.to_owned(),
            )])
            .expect("permitting policy loads"),
        );
        Arc::new(PermittingTaskInvoke(permitting))
    }

    /// Engine dependencies with a caller-supplied backend and authorizer.
    fn deps_with_backend_and_authz(
        &self,
        lease_ttl: Duration,
        backend: Arc<dyn Backend>,
        authz: Arc<dyn AuthzSource>,
    ) -> Arc<daimyo_engine::EngineDeps> {
        self.deps_with_backend_authz_archive(lease_ttl, backend, authz, None)
    }
    /// (deps_with_backend_and_authz) over a chosen archive.
    fn deps_with_backend_authz_archive(
        &self,
        lease_ttl: Duration,
        backend: Arc<dyn Backend>,
        authz: Arc<dyn AuthzSource>,
        archive: Option<Arc<daimyo_archive::TaskArchive>>,
    ) -> Arc<daimyo_engine::EngineDeps> {
        let plain = self.deps_with_options(lease_ttl, backend, None);
        Arc::new(daimyo_engine::EngineDeps {
            store: plain.store.share(),
            live: plain.live.clone(),
            backend: plain.backend.clone(),
            broker: plain.broker.clone(),
            archive,
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz,
            cfg: plain.cfg.clone(),
            sandbox: None,
            workflow: None,
            search: plain.search.clone(),
        })
    }
    /// The dev stack's archive, for tests that read a record back.
    fn dev_archive() -> Arc<daimyo_archive::TaskArchive> {
        Arc::new(daimyo_archive::TaskArchive::new(
            daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env()),
        ))
    }
    /// Points the org's storage bucket at the dev stack's "daimyo-dev".
    async fn use_dev_bucket(&self) {
        let mut tx = self.store.engine_tx().await.expect("tx");
        let row = daimyo_store::orgs::get(&mut tx, ORG)
            .await
            .expect("org row")
            .expect("org seeded");
        let mut spec = row.spec.clone();
        spec["storage"] = json!({"bucket": "daimyo-dev"});
        daimyo_store::orgs::upsert(&mut tx, ORG, &spec, 2)
            .await
            .expect("bucket set");
        tx.commit().await.expect("bucket set");
    }

    /// Engine dependencies with the archive pointed at the dev stack (Q5).
    ///
    /// The org bucket is `daimyo-seven30`; the test ensures it exists first
    /// (the dev stack only creates `daimyo-dev`).
    fn deps_with_archive(&self, lease_ttl: Duration) -> Arc<daimyo_engine::EngineDeps> {
        self.deps_with_options(
            lease_ttl,
            self.backend.clone(),
            Some(Arc::new(daimyo_archive::TaskArchive::new(
                daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env()),
            ))),
        )
    }

    /// The principal every test acts as.
    fn principal(&self) -> Principal {
        Principal::User {
            org: self.org.clone(),
            id: "shdrch".to_owned(),
            groups: Vec::new(),
        }
    }

    /// A create request for `agent` and `input`.
    fn request(&self, agent: &str, input: Value) -> CreateTask {
        CreateTask {
            memory: Vec::new(),
            org: self.org.clone(),
            project: self.project.clone(),
            agent: AgentName::new(agent).unwrap(),
            operation: OperationName::new("say").unwrap(),
            input,
            endpoint: None,
            idempotency_key: ulid::Ulid::generate().to_string(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            deadline: None,
            request_id: None,
            files: Vec::new(),
            outcome: None,
            background: false,
            parent_tool_call_id: None,
            model: None,
            reasoning_effort: None,
            ..Default::default()
        }
    }

    /// Reads a task row through the engine pool.
    ///
    /// Through the pool, not a fresh connection per call: `terminal` polls
    /// this every 50 ms, and a fresh TCP+auth handshake per poll chokes the
    /// server when 27 tests poll at once.
    async fn row(&self, task: &TaskId) -> TaskRow {
        let mut tx = self.store.engine_tx().await.expect("tx");
        let row = tasks::get(&mut tx, task).await.expect("get").expect("row");
        let _ = tx.commit().await;
        row
    }

    /// The events of a task, oldest first.
    /// The grades recorded for a task, oldest attempt first (§6.4).
    async fn grades(&self, task: &str) -> Vec<daimyo_types::outcome::Grade> {
        let mut tx = self.store.engine_tx().await.expect("tx");
        let task: TaskId = task.parse().expect("task id");
        let rows = daimyo_store::grades::list(&mut tx, &task)
            .await
            .expect("grades");
        tx.commit().await.expect("commit");
        rows.into_iter().map(|row| row.grade()).collect()
    }

    async fn events(&self, task: &TaskId) -> Vec<daimyo_store::task_events::EventRow> {
        let mut tx = self.store.engine_tx().await.expect("tx");
        let rows = task_events::list_after(&mut tx, task, None, 100)
            .await
            .expect("events");
        let _ = tx.commit().await;
        rows
    }

    /// Waits for a task to reach a terminal state and be cleaned up.
    ///
    /// The engine commits the terminal transition, then revokes the grants,
    /// then finishes the backend instance. This returns when the state is
    /// terminal and the revocation has landed. It does not wait for `finish`:
    /// a test that asserts on that call must wait for it before it stops the
    /// engine, which can otherwise abort the settle in between. The row's
    /// lease columns are printed on failure: they say which replica held the
    /// task and whether adoption could see it.
    async fn terminal(&self, task: &TaskId) -> TaskRow {
        // 30 s: on a loaded host the settle steps (ledger, revocation, each
        // taking its own pool connection) take seconds, not milliseconds.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let row = self.row(task).await;
            if row.state.is_terminal() && self.cleaned_up(task).await {
                return row;
            }
            if tokio::time::Instant::now() >= deadline {
                let row = self.row(task).await;
                panic!(
                    "task {task} never reached a terminal state: state={:?} lease_owner={:?} lease_expires_at={:?} deadline={:?} handle={} task={:?}",
                    row.state,
                    row.lease_owner,
                    row.lease_expires_at,
                    row.deadline,
                    row.backend_handle.is_some(),
                    row.a2a_task_id
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Like [`Harness::terminal`], but waits for the task's ledger row rather
    /// than its grants: a provisional row holds its model keys until the sweep
    /// settles it (§8.4).
    async fn terminal_recorded(&self, task: &TaskId) -> TaskRow {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let row = self.row(task).await;
            if row.state.is_terminal() && self.ledgered(task).await {
                return row;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("task {task} never settled: state={:?}", row.state);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Whether the task's spend has been ledgered.
    async fn ledgered(&self, task: &TaskId) -> bool {
        let mut tx = self.store.engine_tx().await.expect("tx");
        let found = daimyo_store::ledger::recorded(&mut tx, task.as_str())
            .await
            .expect("ledger");
        let _ = tx.commit().await;
        found
    }

    /// Whether every grant the task was issued has been revoked.
    async fn cleaned_up(&self, task: &TaskId) -> bool {
        let mut tx = match self.store.engine_tx().await {
            Ok(tx) => tx,
            Err(_) => return false,
        };
        let unrevoked: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM grants_issued WHERE workload_id = $1 AND workload_kind = 'task' AND revoked_at IS NULL",
        )
        .bind(task.as_str())
        .fetch_one(&mut *tx)
        .await
        .unwrap_or(1);
        let _ = tx.commit().await;
        unrevoked == 0
    }

    /// Waits until the task is in `state`, polling the row with a 30 s deadline.
    ///
    /// Fixed wall-clock budgets assume an unloaded host; on a loaded one the
    /// claim loop, the launch and the stream handshake take seconds. Polling
    /// the observable row state instead makes the wait load-independent.
    async fn wait_for_state(&self, task: &TaskId, state: TaskState) -> TaskRow {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let row = self.row(task).await;
            if row.state == state {
                return row;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "task {task} never reached {state:?}: stuck in {:?}",
                row.state
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// The agent events the task stored as progress events, oldest first.
    async fn progress(&self, task: &TaskId) -> Vec<Value> {
        self.events(task)
            .await
            .into_iter()
            .filter(|event| event.event.r#type == daimyo_types::events::TASK_EVENT_V1)
            .map(|event| event.event.data)
            .collect()
    }

    /// Waits until the task stored at least `count` progress events.
    async fn wait_for_progress(&self, task: &TaskId, count: usize) -> Vec<Value> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let progress = self.progress(task).await;
            if progress.len() >= count {
                return progress;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "task {task} never stored {count} progress events"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

/// The model grant every seeded agent holds.
fn model_grant() -> GrantSpec {
    GrantSpec {
        name: "models".to_owned(),
        model: Some(ModelGrant {
            models: vec!["marrow-author".to_owned()],
            budget_usd: Some(5.0),
            gateway: false,
        }),
        git: None,
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

/// An HTTP grant whose upstream trusts a Deskplane task token. Minting it
/// records the owner identity that the sweeper later releases; the upstream
/// base URL is never contacted by the fake backend.
fn deskplane_grant() -> GrantSpec {
    GrantSpec {
        name: "deskplane".to_owned(),
        model: None,
        git: None,
        http: Some(HttpGrant {
            base_url: Url::parse("https://deskplane.home.shdr.ch").expect("url"),
            path_prefixes: vec!["/api/sessions".to_owned()],
            auth: Some(GrantAuth::TaskToken {
                audience: "deskplane".to_owned(),
            }),
            internal: false,
        }),
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

/// Seeds one agent, its revision and its `stable` endpoint.
///
/// `calls` seeds the compiled revision's delegation allow-list (§7.4 rule 2).
async fn seed_agent(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    agent: &str,
    output_schema: Value,
    calls: Vec<String>,
) {
    seed_agent_with_grants(
        conn,
        org,
        project,
        agent,
        output_schema,
        calls,
        vec![model_grant()],
    )
    .await;
}

/// [`seed_agent`] with the revision's grants given.
async fn seed_agent_with_grants(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    agent: &str,
    output_schema: Value,
    calls: Vec<String>,
    grants: Vec<GrantSpec>,
) {
    seed_operation(
        conn,
        org,
        project,
        agent,
        "say",
        output_schema,
        calls,
        grants,
    )
    .await;
}

/// [`seed_agent_with_grants`] serving `operation` instead of `say`.
#[allow(clippy::too_many_arguments)]
async fn seed_operation(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    agent: &str,
    operation: &str,
    output_schema: Value,
    calls: Vec<String>,
    grants: Vec<GrantSpec>,
) {
    let compiled = daimyo_config::CompiledRevision {
        requirements: Vec::new(),
        session_machine: None,
        trust: Default::default(),
        image: "registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f".to_owned(),
        harness: None,
        harness_image_custom: false,
        tool_policies: None,
        contract: "v1".to_owned(),
        operations: vec![CompiledOperation {
            name: OperationName::new(operation).unwrap(),
            input_schema: json!({"type": "object"}),
            output_schema,
            deadline: None,
        }],
        resources: Resources {
            cpu: "1".to_owned(),
            memory: "2Gi".to_owned(),
            workspace: "4Gi".to_owned(),
            requests: None,
        },
        grants,
        sandboxes: Vec::new(),
        calls,
        durability: None,
        config: Some(ConfigRef {
            bundle: "marrow".to_owned(),
            version: 7,
        }),
        config_contents: json!({"prompt": "be useful"}),
        content_hash: format!("hash-{agent}"),
        memory: Vec::new(),
        mounts: Vec::new(),
        git_author: None,
    };
    let compiled = serde_json::to_value(&compiled).expect("compiled revision serializes");
    daimyo_store::agents::upsert(
        conn,
        org.as_str(),
        project.as_str(),
        agent,
        &json!({}),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("agent");
    daimyo_store::revisions::insert(
        conn,
        org.as_str(),
        agent,
        "r-1",
        &format!("hash-{agent}"),
        &compiled,
    )
    .await
    .expect("revision");
    daimyo_store::revisions::set_ready(conn, org.as_str(), agent, "r-1", true, &json!([]))
        .await
        .expect("ready");
    daimyo_store::endpoints::upsert(conn, org.as_str(), agent, "stable", "r-1", None, None)
        .await
        .expect("endpoint");
}

/// Starts an engine and returns the handle plus its shutdown token.
fn start_engine(
    deps: Arc<daimyo_engine::EngineDeps>,
) -> (tokio::task::JoinHandle<()>, CancellationToken) {
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { Engine::new(deps).run(token).await });
    (handle, shutdown)
}

/// The lease of the tests that hold rows across a heartbeat.
const HELD_ROW_TTL: Duration = Duration::from_secs(3);

/// Makes every write a task's supervisor makes hold the task's row for longer
/// than a heartbeat of [`HELD_ROW_TTL`] and shorter than the lease: its own
/// updates, each credential minted for it and each child admitted for it.
async fn hold_rows_across_heartbeats(url: &str) {
    let mut owner = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(
        "CREATE FUNCTION hold_row() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$ \
         BEGIN \
           IF TG_TABLE_NAME = 'grants_issued' THEN \
             PERFORM 1 FROM tasks WHERE id = to_jsonb(NEW)->>'workload_id' FOR UPDATE; \
           ELSIF TG_OP = 'INSERT' THEN \
             PERFORM 1 FROM tasks WHERE id = to_jsonb(NEW)->>'parent_task_id' FOR UPDATE; \
           END IF; \
           PERFORM pg_sleep(1); RETURN NULL; \
         END $$; \
         CREATE TRIGGER hold_minting AFTER INSERT ON grants_issued \
           FOR EACH ROW EXECUTE FUNCTION hold_row(); \
         CREATE TRIGGER hold_child AFTER INSERT ON tasks \
           FOR EACH ROW WHEN (NEW.parent_task_id IS NOT NULL) EXECUTE FUNCTION hold_row(); \
         CREATE TRIGGER hold_update AFTER UPDATE OF next_sequence, state, backend_handle ON tasks \
           FOR EACH ROW EXECUTE FUNCTION hold_row();",
    )
    .execute(&mut owner)
    .await
    .expect("slow writes");
}

/// Launch preparation, the launch and the stream write to the task whose lease
/// they renew: each may hold the row across a heartbeat and must still finish.
#[tokio::test]
async fn a_task_whose_writes_outlast_a_heartbeat_runs_once() {
    let harness = Harness::new(None).await;
    hold_rows_across_heartbeats(&harness._db.url).await;
    let backend = RecordingBackend::new();
    let deps = harness.deps_with_backend(HELD_ROW_TTL, backend.clone());
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal_recorded(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Succeeded, "{:?}", row.failure_message);
    assert_eq!(backend.count("start"), 1, "launched once");
}

type ReattachWaits =
    tokio::sync::mpsc::UnboundedReceiver<(Duration, tokio::sync::oneshot::Sender<()>)>;

/// Controls only the supervisor's severed-stream backoff, not runtime time.
fn start_engine_with_controlled_reattach(
    deps: Arc<daimyo_engine::EngineDeps>,
) -> (
    tokio::task::JoinHandle<()>,
    CancellationToken,
    ReattachWaits,
) {
    let (waits, next_wait) = tokio::sync::mpsc::unbounded_channel();
    let timer = move |duration| {
        let waits = waits.clone();
        async move {
            let (release, wake) = tokio::sync::oneshot::channel();
            waits
                .send((duration, release))
                .expect("test observes each reattach wait");
            wake.await.expect("test releases each reattach wait");
        }
    };
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let engine = tokio::spawn(async move {
        Engine::new(deps)
            .with_reattach_timer_for_test(timer)
            .run(token)
            .await
    });
    (engine, shutdown, next_wait)
}

#[tokio::test]
async fn task_claim_wakes_with_a_sixty_second_backstop() {
    task_claim_after_idle(false).await;
}

#[tokio::test]
async fn task_claim_backstop_recovers_a_missing_notification() {
    task_claim_after_idle(true).await;
}

async fn task_claim_after_idle(miss_notification: bool) {
    let harness = Harness::new(None).await;
    let mut deps = harness.deps(Duration::from_secs(120));
    let cfg = &mut Arc::get_mut(&mut deps).expect("unique deps").cfg;
    cfg.poll_interval = if miss_notification {
        Duration::from_millis(500)
    } else {
        Duration::from_secs(60)
    };
    cfg.adoption_interval = Duration::from_secs(60);
    let admission = Admission::new(deps.clone());
    let _listener = daimyo_store::log_wake::LogWake::work(&deps.store, "tasks");
    daimyo_store::log_wake::listener_attached_for(&deps.store).await;
    let (engine, shutdown) = start_engine(deps);
    // Let the subscribed engine finish its empty initial scan.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut owner = PgConnection::connect(&harness._db.url)
        .await
        .expect("owner");
    if miss_notification {
        sqlx::query("ALTER TABLE tasks DISABLE TRIGGER tasks_work_insert")
            .execute(&mut owner)
            .await
            .expect("disable work notify");
    }
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"sleepMs": 5_000})),
        )
        .await
        .expect("admitted");
    if miss_notification {
        sqlx::query("ALTER TABLE tasks ENABLE TRIGGER tasks_work_insert")
            .execute(&mut owner)
            .await
            .expect("enable work notify");
    }
    tokio::time::timeout(
        Duration::from_secs(2),
        harness.wait_for_state(&created.id, TaskState::Running),
    )
    .await
    .expect("idle task engine claims promptly");
    shutdown.cancel();
    engine.await.expect("stops");
}

#[tokio::test]
async fn task_adoption_bounds_expiry_with_a_sixty_second_backstop() {
    let harness = Harness::new(None).await;
    let mut deps = harness.deps(LEASE_TTL);
    let cfg = &mut Arc::get_mut(&mut deps).expect("unique deps").cfg;
    cfg.poll_interval = Duration::from_secs(60);
    cfg.adoption_interval = Duration::from_secs(60);
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"sleepMs": 5_000})),
        )
        .await
        .expect("admitted");
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let rows = tasks::claim_admitted(
        &mut tx,
        "dead-replica",
        chrono::Utc::now() + chrono::Duration::from_std(LEASE_TTL).unwrap(),
        1,
        &[],
    )
    .await
    .expect("dead replica claims");
    assert_eq!(rows.len(), 1);
    tx.commit().await.expect("commit claim");
    let (engine, shutdown) = start_engine(deps);
    tokio::time::timeout(
        LEASE_TTL + Duration::from_secs(2),
        harness.wait_for_state(&created.id, TaskState::Running),
    )
    .await
    .expect("expiry adoption does not wait sixty seconds");
    assert_ne!(
        harness.row(&created.id).await.lease_owner.as_deref(),
        Some("dead-replica")
    );
    shutdown.cancel();
    engine.await.expect("stops");
}

/// A problem's status and extra member.
fn extra(problem: &Problem, key: &str) -> Value {
    problem.extra.get(key).cloned().unwrap_or(Value::Null)
}

#[tokio::test]
async fn happy_path_succeeds_with_relayed_events_and_cleanup() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let principal = harness.principal();
    let request = harness.request(AGENT, json!({"opportunity": "0550"}));
    let created = admission
        .create_task(&principal, &request)
        .await
        .expect("admitted");
    assert_eq!(created.state, TaskState::Admitted);
    assert_eq!(created.revision.to_string(), "r-1");

    let (engine, shutdown) = start_engine(harness.deps(Duration::from_secs(30)));
    let row = harness.terminal(&created.id).await;
    poll_backend(&harness.backend, "finish", 1).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(row.failure_reason, None);
    assert_eq!(row.result, Some(json!({"echo": {"opportunity": "0550"}})));
    assert_eq!(harness.backend.count("start"), 1);
    assert_eq!(harness.backend.count("finish"), 1);
    assert_eq!(harness.keys.created(), vec!["key-1".to_owned()]);
    assert_eq!(
        harness.keys.deleted(),
        vec!["key-1".to_owned()],
        "grants are revoked"
    );

    let states: Vec<String> = harness
        .events(&created.id)
        .await
        .into_iter()
        .filter(|event| event.event.r#type == daimyo_types::events::TASK_STATE_V1)
        .map(|event| {
            event.event.data["state"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    assert_eq!(states, vec!["admitted", "starting", "running", "succeeded"]);
    let relayed = harness
        .events(&created.id)
        .await
        .into_iter()
        .filter(|event| event.event.r#type == daimyo_types::events::TASK_EVENT_V1)
        .count();
    assert!(relayed >= 1, "the agent's text event is relayed");
}

#[tokio::test]
async fn one_shot_tasks_drop_deltas_without_consuming_event_caps() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Echo).await);
    let base = harness.deps_with_backend(Duration::from_secs(30), backend);
    let mut cfg = base.cfg.clone();
    cfg.caps.max_events = 1;
    cfg.caps.max_event_bytes = 128;
    let deps = replica_of(&base, &base.metrics, cfg);
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"liveDeltas": true})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Succeeded, "{row:?}");
    let progress = harness.progress(&created.id).await;
    assert_eq!(progress.len(), 1, "only the final text is durable");
    assert_eq!(progress[0]["type"], "text");
    assert_eq!(progress[0]["msg"], "live-msg");
    assert!(progress.iter().all(|event| event["type"] != "text_delta"));
}

#[tokio::test]
async fn cancellation_drains_final_events_past_live_deltas() {
    let harness = Harness::new(None).await;
    let (agent, release) = ScriptedAgent::spawn_gated().await;
    let backend = Arc::new(ScriptedBackend {
        agent,
        calls: Mutex::new(Vec::new()),
        located: Mutex::new(Vec::new()),
        gone: std::sync::atomic::AtomicBool::new(false),
        discard_takes: Duration::ZERO,
    });
    let base = harness.deps_with_backend(Duration::from_secs(30), backend);
    let mut cfg = base.cfg.clone();
    cfg.cancel_grace = Duration::from_secs(30);
    let deps = replica_of(&base, &base.metrics, cfg);
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"liveDeltas": true})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    harness
        .wait_for_state(&created.id, TaskState::Running)
        .await;
    admission
        .cancel(&harness.principal(), &created.id, None)
        .await
        .expect("cancel");
    harness
        .wait_for_state(&created.id, TaskState::Canceling)
        .await;
    // The gate puts every delta and the final text inside cancellation drain,
    // without racing a timer against the supervisor on a loaded test host.
    release.notify_one();
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Canceled);
    let progress = harness.progress(&created.id).await;
    assert_eq!(
        progress.len(),
        1,
        "the final text after deltas must be drained"
    );
    assert_eq!(progress[0]["type"], "text");
    assert_eq!(progress[0]["msg"], "live-msg");
}

#[tokio::test]
async fn completed_task_records_a_ledger_row() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");

    let (engine, shutdown) = start_engine(harness.deps(Duration::from_secs(30)));
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Succeeded);

    // The fake gateway reports $0.01 of spend for the task's model key.
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let (usd, provisional): (rust_decimal::Decimal, bool) =
        sqlx::query_as("SELECT usd, provisional FROM ledger WHERE task_id = $1")
            .bind(created.id.as_str())
            .fetch_one(&mut *tx)
            .await
            .expect("ledger row");
    let _ = tx.commit().await;
    assert!(!provisional, "spend was known, so the row is final");
    assert_eq!(usd.to_string(), "0.010000");
}

/// The `(usd, provisional)` of a task's ledger row.
async fn ledger_row(harness: &Harness, task: &str) -> (String, bool) {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let (usd, provisional): (rust_decimal::Decimal, bool) =
        sqlx::query_as("SELECT usd, provisional FROM ledger WHERE task_id = $1")
            .bind(task)
            .fetch_one(&mut *tx)
            .await
            .expect("ledger row");
    let _ = tx.commit().await;
    (format!("{usd:.6}"), provisional)
}

/// Runs one task of `agent` to its terminal state and returns the row. The
/// engine is stopped before this returns, so the task's settle has landed.
async fn run_to_terminal(
    harness: &Harness,
    deps: Arc<daimyo_engine::EngineDeps>,
    agent: &str,
) -> TaskRow {
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(agent, json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal_recorded(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    row
}

/// A model key the gateway has not flushed reads as zero spend. The task's row
/// is then provisional and its key stays live, so the sweep can read it. The
/// sweep settles the row and only then releases the key (§8.4).
#[tokio::test]
async fn a_zero_reading_stays_provisional_until_the_sweep_settles_it() {
    let harness = Harness::new(None).await;
    harness.keys.set_spend(Some(0.0));
    let deps = harness.deps(Duration::from_secs(30));
    let row = run_to_terminal(&harness, deps.clone(), AGENT).await;
    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(
        ledger_row(&harness, &row.id).await,
        ("0.000000".to_owned(), true)
    );
    assert!(harness.keys.deleted().is_empty(), "the key is held");
    assert!(
        !deps.metrics.render().contains("daimyo_spend_usd_total{"),
        "a provisional row is not metered"
    );

    harness.keys.set_spend(Some(0.004));
    daimyo_engine::reconcile_provisional(&deps, 0).await;
    assert_eq!(
        ledger_row(&harness, &row.id).await,
        ("0.004000".to_owned(), false)
    );
    assert_eq!(harness.keys.deleted(), vec!["key-1".to_owned()]);
    assert!(
        deps.metrics.render().contains(
            "daimyo_spend_usd_total{agent=\"marrow\",org=\"seven30\",project=\"marrow\"} 0.004"
        ),
        "the settled spend is metered once"
    );
}

/// A task that never held a model key spent nothing, so its row is final at
/// zero rather than waiting on a sweep that could never read a figure (§8.4).
#[tokio::test]
async fn a_task_without_a_model_key_settles_final_at_zero() {
    let harness = Harness::new(None).await;
    seed_keyless_agent(&harness).await;
    let deps = harness.deps(Duration::from_secs(30));
    let row = run_to_terminal(&harness, deps, KEYLESS_AGENT).await;
    assert_eq!(row.state, TaskState::Succeeded);
    assert!(harness.keys.created().is_empty(), "no key was minted");
    assert_eq!(
        ledger_row(&harness, &row.id).await,
        ("0.000000".to_owned(), false)
    );
}

/// A zero row that an earlier build left provisional, with no key to read, is
/// settled by the sweep at its recorded zero (§8.4).
#[tokio::test]
async fn the_sweep_settles_a_legacy_zero_row_of_a_keyless_task() {
    let harness = Harness::new(None).await;
    seed_keyless_agent(&harness).await;
    let deps = harness.deps(Duration::from_secs(30));
    let row = run_to_terminal(&harness, deps.clone(), KEYLESS_AGENT).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    sqlx::query(
        "UPDATE ledger SET provisional = true, recorded_at = now() - interval '10 minutes' \
         WHERE task_id = $1",
    )
    .bind(row.id.as_str())
    .execute(&mut *tx)
    .await
    .expect("age the row");
    tx.commit().await.expect("commit");
    assert_eq!(
        ledger_row(&harness, &row.id).await,
        ("0.000000".to_owned(), true)
    );

    daimyo_engine::reconcile_provisional(&deps, 5).await;
    assert_eq!(
        ledger_row(&harness, &row.id).await,
        ("0.000000".to_owned(), false)
    );
}

/// The agent of a task that holds no model grant.
const KEYLESS_AGENT: &str = "marrow-keyless";

/// Seeds [`KEYLESS_AGENT`], an agent whose only revision grants nothing.
async fn seed_keyless_agent(harness: &Harness) {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    seed_agent_with_grants(
        &mut tx,
        &harness.org,
        &harness.project,
        KEYLESS_AGENT,
        json!({"type": "object", "required": ["echo"]}),
        Vec::new(),
        Vec::new(),
    )
    .await;
    tx.commit().await.expect("seed");
}

#[tokio::test]
async fn admission_decisions_are_audited() {
    let harness = Harness::new(Some(1)).await;
    let admission = harness.admission(Duration::from_secs(30));
    let principal = harness.principal();

    admission
        .create_task(&principal, &harness.request(AGENT, json!({"n": 1})))
        .await
        .expect("first admitted");
    admission
        .create_task(&principal, &harness.request(AGENT, json!({"n": 2})))
        .await
        .expect_err("quota exceeded");

    let mut tx = harness.store.engine_tx().await.expect("tx");
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT action, decision FROM audit ORDER BY id")
            .fetch_all(&mut *tx)
            .await
            .expect("audit rows");
    let _ = tx.commit().await;
    // An admitted call records one row: its Cedar decision. A call refused by
    // the quota after Cedar allowed it adds the refusal. Every row names the
    // canonical operation resource (§15.2).
    assert_eq!(
        rows,
        vec![
            ("agent::invoke".to_owned(), "allow".to_owned()),
            ("agent::invoke".to_owned(), "allow".to_owned()),
            ("agent::invoke".to_owned(), "deny".to_owned()),
        ],
        "create and deny both append audit rows"
    );
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let resources: Vec<String> =
        sqlx::query_scalar("SELECT resource FROM audit WHERE action = 'agent::invoke' ORDER BY id")
            .fetch_all(&mut *tx)
            .await
            .expect("audit resources");
    let _ = tx.commit().await;
    let operation = harness.request(AGENT, json!({})).operation;
    let canonical = format!(
        "orgs/{}/projects/{}/agents/{AGENT}/operations/{operation}",
        harness.org, harness.project
    );
    assert_eq!(
        resources,
        vec![canonical; 3],
        "one canonical resource per row"
    );
}

#[tokio::test]
async fn completed_task_writes_archive_objects_to_the_org_bucket() {
    let harness = Harness::new(None).await;
    // The dev stack creates the `daimyo-dev` bucket; point the org at it.
    // Archive prefixes are per-task, so parallel tests never collide.
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let row = daimyo_store::orgs::get(&mut tx, ORG)
        .await
        .expect("org row")
        .expect("org seeded");
    let mut spec = row.spec.clone();
    spec["storage"] = json!({"bucket": "daimyo-dev"});
    daimyo_store::orgs::upsert(&mut tx, ORG, &spec, 2)
        .await
        .expect("bucket set");
    tx.commit().await.expect("bucket set");

    let admission = Admission::new(harness.deps_with_archive(Duration::from_secs(30)));
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");

    let (engine, shutdown) = start_engine(harness.deps_with_archive(Duration::from_secs(30)));
    let row = harness.terminal(&created.id).await;
    assert_eq!(row.state, TaskState::Succeeded);

    // `tasks/<project>/<agent>/<yyyy>/<mm>/<task_id>/task.json` exists and
    // carries no grant token.
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    let store: Arc<dyn object_store::ObjectStore> =
        stores.for_bucket("daimyo-dev").expect("bucket");
    let prefix = format!(
        "tasks/{PROJECT}/{AGENT}/{}/{}/{}",
        row.created_at.format("%Y"),
        row.created_at.format("%m"),
        created.id
    );
    // The archive is the last settle step, written after the revocation
    // `terminal` waits on: keep the engine alive while polling, or a shutdown
    // abort kills the settle before the PUT lands.
    let task_json = poll_object(&store, &format!("{prefix}/task.json")).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    let task_json: Value = serde_json::from_slice(&task_json).expect("task.json is JSON");
    assert_eq!(
        task_json.get("task").and_then(Value::as_str),
        Some(created.id.as_str())
    );
    assert!(
        !serde_json::to_vec(&task_json)
            .map(|bytes| String::from_utf8_lossy(&bytes).contains("sk-test"))
            .unwrap_or(true),
        "task.json contains no grant token"
    );
}

/// Polls S3 for `key` until it appears: settlement writes the archive after
/// the terminal transition (and the grant revocation the `terminal` helper
/// waits on) commits.
async fn poll_object(store: &Arc<dyn object_store::ObjectStore>, key: &str) -> bytes::Bytes {
    let path = object_store::path::Path::from(key);
    // Settlement writes the archive after the terminal transition commits;
    // under parallel CI load S3 can take a while, so poll for 60 s.
    for _ in 0..600 {
        match store.get(&path).await {
            Ok(object) => return object.bytes().await.expect("bytes"),
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    panic!("object {key} never appeared");
}

#[tokio::test]
async fn schema_invalid_result_fails_with_reason_schema() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(STRICT_AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");

    let (engine, shutdown) = start_engine(harness.deps(Duration::from_secs(30)));
    let row = harness.terminal(&created.id).await;
    poll_backend(&harness.backend, "finish", 1).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Schema));
    assert_eq!(
        row.failure_message.as_deref(),
        Some("the result does not match the output schema: \"result\" is a required property")
    );
    assert_eq!(harness.backend.count("finish"), 1);
    assert_eq!(harness.keys.deleted(), vec!["key-1".to_owned()]);
}

#[tokio::test]
async fn blocked_result_becomes_needs_review() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Blocked).await);
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "blocked"})),
        )
        .await
        .expect("admitted");

    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    poll_count(|| backend.count("finish"), 1).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::NeedsReview);
    assert_eq!(row.failure_reason, None);
    let blocked: Blocked =
        serde_json::from_value(row.blocked.expect("blocked payload")).expect("blocked");
    assert_eq!(blocked.reason, "needs-input");
    assert_eq!(backend.count("finish"), 1);
    assert_eq!(harness.keys.deleted(), vec!["key-1".to_owned()]);
    let events = harness.events(&created.id).await;
    let state = events
        .iter()
        .map(|row| &row.event)
        .find(|event| event.data["state"] == "needs_review")
        .expect("a needs_review state event");
    assert_eq!(state.data["blocked"]["reason"], "needs-input");
    assert_eq!(
        state.data["blocked"],
        serde_json::to_value(&blocked).expect("blocked serializes"),
        "the event carries the stored blocked report"
    );
}

#[tokio::test]
async fn agent_failure_becomes_failed_with_reason_agent_error() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Failed).await);
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "failed"})),
        )
        .await
        .expect("admitted");

    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    poll_count(|| backend.count("finish"), 1).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::AgentError));
    assert_eq!(backend.count("finish"), 1);
    // The agent's own message reaches the task view and the terminal state
    // event, not only the server log.
    let view = admission
        .get(&harness.principal(), &created.id)
        .await
        .expect("view");
    assert_eq!(
        view.failure_message.as_deref(),
        Some("the agent could not continue")
    );
    let last = state_events(&harness, &created.id)
        .await
        .pop()
        .expect("state events");
    assert_eq!(last["message"], "the agent could not continue");
}

/// The deadline moves only once the agent works and the instance is recorded,
/// so however long the launch takes, it cannot pass before them.
#[tokio::test]
async fn deadline_ends_the_task_in_timed_out() {
    let harness = Harness::new(None).await;
    let deps = harness.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let request = harness.request(AGENT, json!({"sleepMs": 60_000}));
    let created = admission
        .create_task(&harness.principal(), &request)
        .await
        .expect("admitted");
    let (first, first_shutdown) = start_engine(deps);
    let progress = harness.wait_for_progress(&created.id, 1).await;
    assert_eq!(progress[0], json!({"type": "text", "text": "echo"}));
    assert!(harness.row(&created.id).await.backend_handle.is_some());
    // A supervisor holds the deadline it claimed the row with: the next one
    // reads the deadline set here.
    first_shutdown.cancel();
    first.await.expect("engine stops");
    set_deadline(&harness, &created.id, Duration::from_secs(1)).await;
    expire_lease(&harness, &created.id).await;

    let (engine, shutdown) = start_engine(harness.deps(Duration::from_secs(30)));
    let row = harness.terminal(&created.id).await;
    assert_eq!(row.state, TaskState::TimedOut);
    assert_eq!(row.failure_reason, Some(FailureReason::Timeout));
    assert_eq!(
        row.failure_message.as_deref(),
        Some("the deadline of 1s passed")
    );
    // `finish` is the settle step after the revocation `terminal` waits on:
    // poll it while the engine is still running, or the shutdown abort lands
    // between revocation and finish.
    poll_backend(&harness.backend, "finish", 1).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(harness.backend.count("finish"), 1);
    assert_eq!(harness.keys.deleted(), vec!["key-1".to_owned()]);
}

/// Gives the task a deadline of one second that ends `left` from now. A
/// supervisor that already holds the row keeps the old one until it reads the
/// row again.
async fn set_deadline(harness: &Harness, task: &TaskId, left: Duration) {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    sqlx::query(
        "UPDATE tasks SET deadline = now() + make_interval(secs => $2), \
         created_at = now() + make_interval(secs => $2 - 1) WHERE id = $1",
    )
    .bind(task.as_str())
    .bind(left.as_secs_f64())
    .execute(&mut *tx)
    .await
    .expect("deadline set");
    tx.commit().await.expect("commit");
}

/// Ends the lease a stopped engine left on the row, so the next one adopts at
/// once.
async fn expire_lease(harness: &Harness, task: &TaskId) {
    let mut conn = harness.store.engine_conn().await.expect("conn");
    sqlx::query("UPDATE tasks SET lease_expires_at = now() WHERE id = $1")
        .bind(task.as_str())
        .execute(&mut *conn)
        .await
        .expect("lease expired");
}

/// Polls until the backend recorded `want` `call`s, with a 30 s deadline.
async fn poll_backend(backend: &Arc<RecordingBackend>, call: &str, want: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if backend.count(call) == want {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "backend {call} never reached {want}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn the_same_idempotency_key_returns_the_same_task() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let principal = harness.principal();
    let request = harness.request(AGENT, json!({"opportunity": "0550"}));
    let first = admission
        .create_task(&principal, &request)
        .await
        .expect("first");
    let second = admission
        .create_task(&principal, &request)
        .await
        .expect("second");
    assert_eq!(first.id, second.id);

    let mut tx = harness.store.engine_tx().await.expect("tx");
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks")
        .fetch_one(&mut *tx)
        .await
        .expect("count");
    let _ = tx.commit().await;
    assert_eq!(count, 1, "a repeated key creates no second row");
}

#[tokio::test]
async fn quota_rejection_records_a_rejected_task() {
    let harness = Harness::new(Some(1)).await;
    let deps = harness.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let principal = harness.principal();

    let first = admission
        .create_task(&principal, &harness.request(AGENT, json!({"n": 1})))
        .await
        .expect("first admitted");
    assert_eq!(first.state, TaskState::Admitted);

    let problem = admission
        .create_task(&principal, &harness.request(AGENT, json!({"n": 2})))
        .await
        .expect_err("quota exceeded");
    assert_eq!(problem.kind, ProblemKind::QuotaExceeded);
    assert_eq!(problem.status(), 429);
    assert_eq!(extra(&problem, "limit"), json!(1));
    assert!(extra(&problem, "retry_after").is_number());

    let row = harness.row(&first.id).await;
    assert_eq!(row.state, TaskState::Admitted);
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let rejected: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks WHERE state = 'rejected'")
        .fetch_one(&mut *tx)
        .await
        .expect("count");
    let reason: String =
        sqlx::query_scalar("SELECT failure_reason FROM tasks WHERE state = 'rejected'")
            .fetch_one(&mut *tx)
            .await
            .expect("reason");
    let message: Option<String> =
        sqlx::query_scalar("SELECT failure_message FROM tasks WHERE state = 'rejected'")
            .fetch_one(&mut *tx)
            .await
            .expect("message");
    let _ = tx.commit().await;
    assert_eq!(rejected, 1);
    assert_eq!(reason, "limits");
    assert_eq!(
        message.as_deref(),
        problem.detail.as_deref(),
        "the rejected task carries the quota message"
    );
    assert!(
        deps.metrics
            .render()
            .contains(r#"daimyo_admission_rejections_total{limit="org"} 1"#),
        "the rejection is counted under its quota scope"
    );
}

#[tokio::test]
async fn project_quota_rejection_names_the_project_scope() {
    let harness = Harness::new(Some(10)).await;
    // The org allows 10, but the project allows only 1.
    let mut tx = harness.store.engine_tx().await.expect("tx");
    daimyo_store::projects::upsert(
        &mut tx,
        ORG,
        PROJECT,
        &json!({"quotas": {"concurrentTasks": 1}}),
        1,
    )
    .await
    .expect("project quota");
    tx.commit().await.expect("project quota");

    let admission = harness.admission(Duration::from_secs(30));
    let principal = harness.principal();
    admission
        .create_task(&principal, &harness.request(AGENT, json!({"n": 1})))
        .await
        .expect("first admitted");
    let problem = admission
        .create_task(&principal, &harness.request(AGENT, json!({"n": 2})))
        .await
        .expect_err("project quota exceeded");
    assert_eq!(problem.kind, ProblemKind::QuotaExceeded);
    assert_eq!(problem.status(), 429);
    assert_eq!(extra(&problem, "scope"), json!("project"));
    assert_eq!(extra(&problem, "limit"), json!(1));
}

#[tokio::test]
async fn budget_overrun_is_rejected_with_402_and_a_rejected_row() {
    let harness = Harness::new(Some(10)).await;
    // The seeded revision projects $5 of model spend; the org budget is $4.
    // Rewrite the org spec with a $4 monthly budget.
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let row = daimyo_store::orgs::get(&mut tx, ORG)
        .await
        .expect("org row")
        .expect("org seeded");
    let mut spec = row.spec.clone();
    spec["budget"] = json!({"monthlyUsd": 4.0});
    daimyo_store::orgs::upsert(&mut tx, ORG, &spec, 2)
        .await
        .expect("budget set");
    tx.commit().await.expect("budget set");

    let deps = harness.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let problem = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"n": 1})),
        )
        .await
        .expect_err("budget exceeded");
    assert_eq!(problem.kind, ProblemKind::BudgetExceeded);
    assert_eq!(problem.status(), 402);
    assert_eq!(extra(&problem, "scope"), json!("org"));
    assert!(extra(&problem, "remainingUsd").is_number());

    let mut tx = harness.store.engine_tx().await.expect("tx");
    let rejected: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks WHERE state = 'rejected'")
        .fetch_one(&mut *tx)
        .await
        .expect("count");
    let reason: String =
        sqlx::query_scalar("SELECT failure_reason FROM tasks WHERE state = 'rejected'")
            .fetch_one(&mut *tx)
            .await
            .expect("reason");
    let _ = tx.commit().await;
    assert_eq!(rejected, 1);
    assert_eq!(reason, "budget");
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let message: Option<String> =
        sqlx::query_scalar("SELECT failure_message FROM tasks WHERE state = 'rejected'")
            .fetch_one(&mut *tx)
            .await
            .expect("message");
    let _ = tx.commit().await;
    assert_eq!(message, problem.detail, "the rejection names its budget");
    assert!(
        deps.metrics
            .render()
            .contains(r#"daimyo_admission_rejections_total{limit="budget"} 1"#),
        "the rejection is counted under the budget limit"
    );
}

#[tokio::test]
async fn policy_denial_creates_no_row() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let outsider = Principal::User {
        org: OrgName::new("beta").unwrap(),
        id: "mallory".to_owned(),
        groups: Vec::new(),
    };
    let problem = admission
        .create_task(&outsider, &harness.request(AGENT, json!({"x": 1})))
        .await
        .expect_err("policy denied");
    assert_eq!(problem.kind, ProblemKind::PolicyDenied);
    assert_eq!(problem.status(), 403);
    assert!(
        extra(&problem, "policies")
            .as_array()
            .is_some_and(|ids| !ids.is_empty())
    );

    let mut tx = harness.store.engine_tx().await.expect("tx");
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks")
        .fetch_one(&mut *tx)
        .await
        .expect("count");
    let _ = tx.commit().await;
    assert_eq!(count, 0, "a denied request creates no task row");
}

#[tokio::test]
async fn authorize_operation_loads_caller_context_without_admission_side_effects() {
    let harness = Harness::new(None).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        "caller",
        json!({"type": "object"}),
        vec![format!("{AGENT}.say")],
    )
    .await;
    tx.commit().await.expect("seed caller");
    let admission = Admission::new(harness.deps_with_backend_and_authz(
        Duration::from_secs(30),
        harness.backend.clone() as Arc<dyn Backend>,
        harness.permitting_task_invoke(),
    ));
    let target = AgentName::new(AGENT).unwrap();
    let operation = OperationName::new("say").unwrap();
    let mut caller = Principal::Workload {
        trust: Default::default(),
        org: harness.org.clone(),
        project: harness.project.clone(),
        agent: AgentName::new("caller").unwrap(),
        workload: Workload::Task(TaskId::generate()),
        revision: RevisionId::from_number(1).unwrap(),
        act: None,
        swarm: None,
    };
    admission
        .authorize_operation(&caller, &harness.org, &harness.project, &target, &operation)
        .await
        .expect("pinned calls grant loaded");
    if let Principal::Workload { agent, .. } = &mut caller {
        *agent = target.clone();
    }
    let missing_call = admission
        .authorize_operation(&caller, &harness.org, &harness.project, &target, &operation)
        .await
        .expect_err("existing revision without calls denied");
    assert_eq!(missing_call.kind, ProblemKind::PolicyDenied);
    assert!(
        missing_call
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("not in this agent's calls")
    );
    if let Principal::Workload { revision, .. } = &mut caller {
        *revision = RevisionId::from_number(999).unwrap();
    }
    let missing_revision = admission
        .authorize_operation(&caller, &harness.org, &harness.project, &target, &operation)
        .await
        .expect_err("missing revision fails closed");
    assert_eq!(missing_revision.kind, ProblemKind::PolicyDenied);
    let mut tx = harness.store.engine_tx().await.expect("tx");
    for (table, query) in [
        ("tasks", "SELECT count(*) FROM tasks"),
        ("idempotency_keys", "SELECT count(*) FROM idempotency_keys"),
        ("ledger", "SELECT count(*) FROM ledger"),
        ("grants_issued", "SELECT count(*) FROM grants_issued"),
    ] {
        let count: i64 = sqlx::query_scalar(query)
            .fetch_one(&mut *tx)
            .await
            .expect("count state rows");
        assert_eq!(count, 0, "authorization-only must not write {table}");
    }
    let decisions: Vec<String> =
        sqlx::query_scalar("SELECT decision FROM audit WHERE action = 'agent::invoke' ORDER BY id")
            .fetch_all(&mut *tx)
            .await
            .expect("audit decisions");
    assert_eq!(decisions, vec!["allow", "deny", "deny"]);
}

#[tokio::test]
async fn direct_workload_admission_serializes_concurrent_and_total_call_limits() {
    let harness = Harness::new(None).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        "caller",
        json!({"type":"object"}),
        vec!["marrow.say".into()],
    )
    .await;
    tx.commit().await.expect("seed");
    let mut deps = harness.deps_with_backend_and_authz(
        Duration::from_secs(30),
        harness.backend.clone() as Arc<dyn Backend>,
        harness.permitting_task_invoke(),
    );
    Arc::get_mut(&mut deps).unwrap().cfg.agent_call_limits =
        daimyo_types::grants::AgentCallLimits {
            concurrent: 1,
            total: 2,
        };
    let admission = Admission::new(deps);
    let parent = admission
        .create_task(&harness.principal(), &harness.request("caller", json!({})))
        .await
        .expect("parent");
    let caller = Principal::Workload {
        trust: Default::default(),
        org: harness.org.clone(),
        project: harness.project.clone(),
        agent: AgentName::new("caller").unwrap(),
        workload: Workload::Task(parent.id.clone()),
        revision: RevisionId::from_number(1).unwrap(),
        act: None,
        swarm: None,
    };
    let first_request = harness.request(AGENT, json!({}));
    let second_request = harness.request(AGENT, json!({}));
    let (first, second) = tokio::join!(
        admission.create_task(&caller, &first_request),
        admission.create_task(&caller, &second_request)
    );
    let (child, error) = match (first, second) {
        (Ok(child), Err(error)) | (Err(error), Ok(child)) => (child, error),
        other => panic!("expected one admitted call: {other:?}"),
    };
    assert_eq!(
        error.detail.as_deref(),
        Some("Too many agent calls in this turn")
    );
    let mut tx = harness.store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE tasks SET state = 'succeeded', ended_at = now() WHERE id = $1")
        .bind(child.id.as_str())
        .execute(&mut *tx)
        .await
        .expect("finish child");
    tx.commit().await.expect("commit");
    let second = admission
        .create_task(&caller, &harness.request(AGENT, json!({})))
        .await
        .expect("second total call");
    let mut tx = harness.store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE tasks SET state = 'succeeded', ended_at = now() WHERE id = $1")
        .bind(second.id.as_str())
        .execute(&mut *tx)
        .await
        .expect("finish child");
    tx.commit().await.expect("commit");
    assert_eq!(
        admission
            .create_task(&caller, &harness.request(AGENT, json!({})))
            .await
            .expect_err("total exhausted")
            .detail
            .as_deref(),
        Some("Too many agent calls in this turn")
    );
}

#[tokio::test]
async fn session_children_follow_the_running_turn_not_queued_or_previous_turns() {
    let harness = Harness::new(None).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        "caller",
        json!({"type":"object"}),
        vec!["marrow.say".into()],
    )
    .await;
    let session = daimyo_types::ids::SessionId::generate();
    daimyo_store::sessions::insert(
        &mut tx,
        &daimyo_store::sessions::NewSession {
            id: session.clone(),
            org: harness.org.clone(),
            project: harness.project.clone(),
            agent: AgentName::new("caller").unwrap(),
            revision: RevisionId::from_number(1).unwrap(),
            turn_operation: OperationName::new("say").unwrap(),
            owner: harness.principal().sub(),
            state: daimyo_types::session::SessionState::Hot,
            idle_ttl_s: 3600,
            max_lifetime_s: 86400,
            expires_at: chrono::Utc::now() + chrono::Duration::days(1),
        },
    )
    .await
    .expect("session");
    tx.commit().await.expect("seed");
    let admission = Admission::new(harness.deps_with_backend_and_authz(
        Duration::from_secs(30),
        harness.backend.clone() as Arc<dyn Backend>,
        harness.permitting_task_invoke(),
    ));
    let running = admission
        .create_task(&harness.principal(), &harness.request("caller", json!({})))
        .await
        .expect("running turn");
    let queued = admission
        .create_task(&harness.principal(), &harness.request("caller", json!({})))
        .await
        .expect("queued turn");
    let mut tx = harness.store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE tasks SET session_id = $1, state = CASE WHEN id = $2 THEN 'running' ELSE 'pending' END WHERE id = $2 OR id = $3")
        .bind(session.as_str()).bind(running.id.as_str()).bind(queued.id.as_str()).execute(&mut *tx).await.expect("turns");
    tx.commit().await.expect("turns commit");
    let caller = Principal::Workload {
        trust: Default::default(),
        org: harness.org.clone(),
        project: harness.project.clone(),
        agent: AgentName::new("caller").unwrap(),
        workload: Workload::Session(session),
        revision: RevisionId::from_number(1).unwrap(),
        act: None,
        swarm: None,
    };
    let child = admission
        .create_task(&caller, &harness.request(AGENT, json!({})))
        .await
        .expect("child");
    assert_eq!(child.parent_task_id, Some(running.id.clone()));
    assert_eq!(
        admission.active_parent(&caller).await.expect("parent"),
        json!({"task":running.id,"childCalls":{"total":1,"concurrent":1}})
    );
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let parent_row = tasks::get(&mut tx, &running.id)
        .await
        .expect("parent read")
        .expect("parent");
    tasks::cancel_calls(&mut tx, &parent_row, TaskState::Canceled)
        .await
        .expect("cascade");
    let canceled: bool = sqlx::query_scalar("SELECT cancel_requested FROM tasks WHERE id = $1")
        .bind(child.id.as_str())
        .fetch_one(&mut *tx)
        .await
        .expect("cancel flag");
    assert!(
        canceled,
        "canceling a turn cascades to its session-token children"
    );
    sqlx::query("UPDATE tasks SET state = 'succeeded' WHERE id = $1")
        .bind(running.id.as_str())
        .execute(&mut *tx)
        .await
        .expect("end turn");
    tx.commit().await.expect("end commit");
    assert!(
        admission.active_parent(&caller).await.is_err(),
        "queued turns are not active parents"
    );
    assert!(
        admission
            .create_task(&caller, &harness.request(AGENT, json!({})))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn delegation_depth_and_cycles_are_refused_with_the_recorded_chain() {
    let harness = Harness::new(None).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        "caller",
        json!({"type":"object"}),
        vec!["caller.say".into()],
    )
    .await;
    tx.commit().await.expect("seed");
    let admission = Admission::new(harness.deps_with_backend_and_authz(
        Duration::from_secs(30),
        harness.backend.clone() as Arc<dyn Backend>,
        harness.permitting_task_invoke(),
    ));
    let root = admission
        .create_task(&harness.principal(), &harness.request("caller", json!({})))
        .await
        .expect("root");
    let workload = |id: TaskId| Principal::Workload {
        trust: Default::default(),
        org: harness.org.clone(),
        project: harness.project.clone(),
        agent: AgentName::new("caller").unwrap(),
        workload: Workload::Task(id),
        revision: RevisionId::from_number(1).unwrap(),
        act: None,
        swarm: None,
    };
    let child = admission
        .create_task(
            &workload(root.id.clone()),
            &harness.request("caller", json!({})),
        )
        .await
        .expect("child");
    let grandchild = admission
        .create_task(
            &workload(child.id.clone()),
            &harness.request("caller", json!({})),
        )
        .await
        .expect("third level");
    let error = admission
        .create_task(
            &workload(grandchild.id.clone()),
            &harness.request("caller", json!({})),
        )
        .await
        .expect_err("fourth level refused");
    let detail = error.detail.expect("chain detail");
    for id in [&root.id, &child.id, &grandchild.id] {
        assert!(detail.contains(id.as_str()), "{detail}");
    }
    assert!(detail.contains("caller"));
    let mut tx = harness.store.engine_tx().await.expect("tx");
    daimyo_store::tasks::set_parent(&mut tx, &root.id, &child.id)
        .await
        .expect("legacy cycle");
    tx.commit().await.expect("cycle");
    assert!(
        admission
            .create_task(&workload(root.id), &harness.request("caller", json!({})))
            .await
            .is_err()
    );
    let foreign = Principal::User {
        org: OrgName::new("elsewhere").unwrap(),
        id: "outsider".into(),
        groups: vec![],
    };
    assert!(
        admission
            .list(
                &foreign,
                &daimyo_engine::ListTasks {
                    org: Some(harness.org.clone()),
                    parent: Some(child.id),
                    limit: 50,
                    ..Default::default()
                }
            )
            .await
            .is_err()
    );
}

/// A task principal whose revision allows `agent.operation` creates a child task
/// whose `act` chain links the caller (§7.3, S5).
#[tokio::test]
async fn task_principal_with_allowed_call_creates_child_with_act_chain() {
    let harness = Harness::new(None).await;
    // The caller's revision allows calling `marrow.say`.
    let mut tx = harness.store.engine_tx().await.expect("tx");
    seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        "caller",
        json!({"type": "object"}),
        vec!["marrow.say".to_owned()],
    )
    .await;
    tx.commit().await.expect("seed caller");

    // An org permit for the invoke: the baseline forbids only calls outside
    // the revision's `calls`, so the allowed call is admitted.
    let admission = Admission::new(harness.deps_with_backend_and_authz(
        Duration::from_secs(30),
        harness.backend.clone() as Arc<dyn Backend>,
        harness.permitting_task_invoke(),
    ));
    let caller_task = admission
        .create_task(&harness.principal(), &harness.request("caller", json!({})))
        .await
        .expect("parent task")
        .id;
    let caller = Principal::Workload {
        trust: Default::default(),
        org: harness.org.clone(),
        project: harness.project.clone(),
        agent: AgentName::new("caller").unwrap(),
        workload: Workload::Task(caller_task),
        revision: RevisionId::from_number(1).unwrap(),
        act: Some(Actor::new("user:shdrch", None)),
        swarm: None,
    };
    let child = admission
        .create_task(&caller, &harness.request(AGENT, json!({"x": 1})))
        .await
        .expect("allowed call admitted");
    assert_eq!(child.parent_task_id, caller.task_id().cloned());
    let children = admission
        .list(
            &harness.principal(),
            &daimyo_engine::ListTasks {
                parent: caller.task_id().cloned(),
                limit: 50,
                ..Default::default()
            },
        )
        .await
        .expect("list children");
    assert_eq!(
        children
            .items
            .iter()
            .map(|task| &task.id)
            .collect::<Vec<_>>(),
        vec![&child.id]
    );

    let row = harness.row(&child.id).await;
    let act: Value = row.act.clone().expect("child task stores its act chain");
    assert_eq!(
        act,
        json!({"sub": caller.sub(), "act": {"sub": "user:shdrch", "act": null}}),
        "the child act links the caller, innermost first"
    );
    assert_eq!(row.trigger, json!({"kind": "api", "by": "user:shdrch"}));

    // The child's token carries the chain: supervise it on a backend that
    // captures the launch spec, then read the `act` claim of the minted
    // Daimyo API grant's task token.
    let captor = GrantsCaptor::new();
    let supervising = harness.deps_with_backend_and_authz(
        Duration::from_secs(30),
        captor.clone() as Arc<dyn Backend>,
        harness.permitting_task_invoke(),
    );
    let (engine, shutdown) = start_engine(supervising);
    let row = harness.terminal(&child.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Succeeded);
    let token = captor
        .daimyo_api_token(&child.id)
        .expect("the launch spec carries a Daimyo API grant");
    assert_eq!(
        token_act(&token),
        json!({"sub": caller.sub(), "act": {"sub": "user:shdrch", "act": null}}),
        "the child task token carries the act chain"
    );
}

/// A task principal calling an operation outside its revision's `calls` is
/// denied by `baseline-task-calls` (§7.4 rule 2).
#[tokio::test]
async fn task_principal_calling_outside_its_calls_is_denied() {
    let harness = Harness::new(None).await;
    // An org permit for the invoke, so the baseline `baseline-task-calls`
    // forbid is the only thing that can deny the call.
    let admission = Admission::new(harness.deps_with_backend_and_authz(
        Duration::from_secs(30),
        harness.backend.clone() as Arc<dyn Backend>,
        harness.permitting_task_invoke(),
    ));
    // The seeded revisions allow no calls at all.
    let caller = Principal::Workload {
        trust: Default::default(),
        org: harness.org.clone(),
        project: harness.project.clone(),
        agent: AgentName::new(AGENT).unwrap(),
        workload: Workload::Task(TaskId::generate()),
        revision: RevisionId::from_number(1).unwrap(),
        act: Some(Actor::new("user:shdrch", None)),
        swarm: None,
    };
    let problem = admission
        .create_task(&caller, &harness.request(AGENT, json!({"x": 1})))
        .await
        .expect_err("call outside calls denied");
    assert_eq!(problem.kind, ProblemKind::PolicyDenied);
    assert_eq!(problem.status(), 403);
    let policies = extra(&problem, "policies");
    assert!(
        policies
            .as_array()
            .is_some_and(|ids| ids.iter().any(|id| id == "baseline-task-calls")),
        "the denial names baseline-task-calls, got {policies}"
    );

    // The denial is audited although no task row exists, and the chain holds.
    daimyo_store::audit::link_pending(&harness.store)
        .await
        .expect("link audit rows");
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let rows =
        daimyo_store::audit::list_day(&mut tx, &harness.org, chrono::Utc::now().date_naive())
            .await
            .expect("audit rows");
    let _ = tx.commit().await;
    let deny = rows
        .iter()
        .find(|row| row.decision == "deny")
        .expect("the denial is audited");
    assert_eq!(deny.principal, caller.sub());
    assert_eq!(deny.action, "agent::invoke");
    assert_eq!(
        deny.resource,
        format!(
            "orgs/{}/projects/{}/agents/{AGENT}/operations/{}",
            harness.org,
            harness.project,
            harness.request(AGENT, json!({})).operation
        )
    );
    assert!(
        deny.policy_ids.iter().any(|id| id == "baseline-task-calls"),
        "the row names the forbid, got {:?}",
        deny.policy_ids
    );
    daimyo_store::audit::verify(&rows).expect("the chain verifies");
}

/// The engine deletes a task's sandboxes on every terminal transition (§10).
#[tokio::test]
async fn terminal_task_deletes_its_sandboxes() {
    let harness = Harness::new(None).await;
    let cleaner = RecordingCleaner::new();
    let deps = harness.deps_with_sandbox(
        Duration::from_secs(30),
        cleaner.clone() as Arc<dyn daimyo_engine::SandboxCleaner>,
    );
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");

    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    assert_eq!(row.state, TaskState::Succeeded);
    // Settlement runs after the terminal transition (and after the
    // revocation `terminal` waits on): poll the effect while the engine is
    // still running. Shutting down first aborts the supervisor mid-settle and
    // the cleanup never happens — that is the flake this waits out.
    poll_cleaned(&cleaner, &created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(
        cleaner.cleaned(),
        vec![created.id.clone()],
        "settle_terminal cleaned the task's sandboxes"
    );

    // The sweeper path cleans too: the broker sweep's finish closure calls the
    // same helper for a terminal task the supervisor never settled.
    let second = RecordingCleaner::new();
    let finish_deps = harness.deps_with_sandbox(
        Duration::from_secs(30),
        second.clone() as Arc<dyn daimyo_engine::SandboxCleaner>,
    );
    daimyo_engine::cleanup_workload_sandboxes(&finish_deps, &Workload::Task(created.id.clone()))
        .await;
    assert_eq!(
        second.cleaned(),
        vec![created.id.clone()],
        "the sweeper finish path cleaned the task's sandboxes"
    );
}

#[tokio::test]
async fn cross_org_reads_are_policy_denied() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");
    let outsider = Principal::User {
        org: OrgName::new("beta").unwrap(),
        id: "mallory".to_owned(),
        groups: Vec::new(),
    };
    assert_eq!(
        admission
            .get(&outsider, &created.id)
            .await
            .expect_err("denied")
            .kind,
        ProblemKind::PolicyDenied
    );
    assert_eq!(
        admission
            .cancel(&outsider, &created.id, None)
            .await
            .expect_err("denied")
            .kind,
        ProblemKind::PolicyDenied
    );
    assert_eq!(
        admission
            .list(
                &outsider,
                &ListTasks {
                    org: Some(harness.org.clone()),
                    limit: 10,
                    ..ListTasks::default()
                },
            )
            .await
            .expect_err("denied")
            .kind,
        ProblemKind::PolicyDenied
    );
    // The owner reads it back.
    assert_eq!(
        admission
            .get(&harness.principal(), &created.id)
            .await
            .expect("read")
            .id,
        created.id
    );
}

#[tokio::test]
async fn invalid_input_is_rejected_with_schema_errors() {
    let harness = Harness::new(None).await;
    let mut request = harness.request(AGENT, json!({"x": 1}));
    // The operation's input schema is `{"type": "object"}`; a string is not.
    request.input = json!("not an object");
    let problem = harness
        .admission(Duration::from_secs(30))
        .create_task(&harness.principal(), &request)
        .await
        .expect_err("invalid input");
    assert_eq!(problem.kind, ProblemKind::InvalidInput);
    assert_eq!(problem.status(), 422);
    assert!(
        extra(&problem, "errors")
            .as_array()
            .is_some_and(|errors| !errors.is_empty())
    );
}

#[tokio::test]
async fn mediated_egress_is_required_at_admission_and_rechecked_before_launch() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let principal = harness.principal();
    let request = harness.request(AGENT, json!({"opportunity": "0550"}));
    let mut db = harness.store.engine_conn().await.unwrap();
    sqlx::query("UPDATE revisions SET compiled=jsonb_set(compiled,'{requirements}', '[\"mediated_egress\"]') WHERE org_id=$1 AND agent=$2 AND id='r-1'")
        .bind(ORG).bind(AGENT).execute(&mut *db).await.unwrap();
    assert_eq!(
        admission
            .create_task(&principal, &request)
            .await
            .expect_err("unverified")
            .kind,
        ProblemKind::RevisionNotReady
    );
    sqlx::query("INSERT INTO agent_egress SELECT org_id,name,generation,ARRAY['r-1'],now()+interval '1 minute' FROM agents WHERE org_id=$1 AND name=$2")
        .bind(ORG).bind(AGENT).execute(&mut *db).await.unwrap();
    let created = admission.create_task(&principal, &request).await.unwrap();
    let tag: String = sqlx::query_scalar("SELECT egress FROM tasks WHERE id=$1")
        .bind(created.id.as_str())
        .fetch_one(&mut *db)
        .await
        .unwrap();
    assert_eq!(tag, "mediated_egress");
    sqlx::query("DELETE FROM agent_egress")
        .execute(&mut *db)
        .await
        .unwrap();
    drop(db);
    let (engine, shutdown) = start_engine(harness.deps(Duration::from_secs(30)));
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.unwrap();
    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(harness.backend.count("start"), 0);
}

#[tokio::test]
async fn an_unready_revision_is_a_revision_not_ready_problem() {
    let harness = Harness::new(None).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-1", false, &json!([]))
        .await
        .expect("unready");
    tx.commit().await.expect("unready");
    let problem = harness
        .admission(Duration::from_secs(30))
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect_err("not ready");
    assert_eq!(problem.kind, ProblemKind::RevisionNotReady);
    assert_eq!(problem.status(), 409);
}

#[tokio::test]
async fn a_deleted_agent_refuses_new_tasks_as_not_found() {
    let harness = Harness::new(None).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    daimyo_store::mirror::delete(
        &mut tx,
        daimyo_store::mirror::MirroredKind::Agent,
        ORG,
        AGENT,
    )
    .await
    .expect("agent rows removed");
    tx.commit().await.expect("agent rows removed");
    let problem = harness
        .admission(Duration::from_secs(30))
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect_err("deleted agent");
    assert_eq!(problem.kind, ProblemKind::NotFound);
    assert_eq!(problem.status(), 404);
}

/// The aether regression: a deleted agent's revisions are retired, so an
/// agent created again under the same name whose endpoint pins `r-1` runs
/// nothing the deleted agent compiled.
#[tokio::test]
async fn a_recreated_agent_pinning_a_retired_revision_refuses_new_tasks() {
    let harness = Harness::new(None).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    daimyo_store::mirror::delete(
        &mut tx,
        daimyo_store::mirror::MirroredKind::Agent,
        ORG,
        AGENT,
    )
    .await
    .expect("agent rows removed");
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        PROJECT,
        AGENT,
        &json!({}),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("agent created again");
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "stable", "r-1", None, None)
        .await
        .expect("endpoint pins r-1");
    tx.commit().await.expect("commit");
    let problem = harness
        .admission(Duration::from_secs(30))
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect_err("r-1 is retired");
    assert_eq!(problem.kind, ProblemKind::RevisionNotReady);
    assert_eq!(problem.status(), 409);
}

#[tokio::test]
async fn killing_the_engine_mid_task_lets_another_replica_finish_it() {
    let harness = Harness::new(None).await;
    let deps = harness.deps(LEASE_TTL);
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"sleepMs": 4_000})),
        )
        .await
        .expect("admitted");

    let (first, first_shutdown) = start_engine(deps.clone());
    // Wait until the task is streaming, then kill the replica without a shutdown.
    // Polls the observable row state (30 s): a fixed 200×25 ms budget assumes
    // an unloaded host and exhausts under load before `running` lands.
    harness
        .wait_for_state(&created.id, TaskState::Running)
        .await;
    first.abort();
    let _ = first_shutdown;

    // The lease expires; a second replica adopts the task and finishes it. It
    // has its own replica id: a crashed replica's lease and lock belong to a
    // different owner than the adopter's.
    let (second, second_shutdown) = start_engine(harness.deps(LEASE_TTL));
    let row = harness.terminal(&created.id).await;
    poll_backend(&harness.backend, "finish", 1).await;
    second_shutdown.cancel();
    second.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(row.result, Some(json!({"echo": {"sleepMs": 4_000}})));
    assert_eq!(
        harness.row(&created.id).await.a2a_task_id.as_deref(),
        Some("task-1"),
        "the adopted task resubscribed to the task the first replica recorded"
    );
    assert_eq!(
        harness.backend.count("start"),
        1,
        "adoption does not start a second instance"
    );
    assert_eq!(harness.backend.count("finish"), 1);
    assert_eq!(harness.keys.deleted(), vec!["key-1".to_owned()]);
}

/// Regression (J-D10, J-D4): a task has one traceparent. The pod's
/// `TRACEPARENT` and every A2A request, the launch and the adopter's
/// resubscribe on another replica alike, name the root span derived from the
/// task id; the adopter counts the adoption.
#[tokio::test]
async fn a_task_keeps_one_traceparent_across_replicas_and_counts_its_adoption() {
    let harness = Harness::new(None).await;
    let recorder = TraceparentRecorder::new();
    let deps = harness.deps_with_backend(LEASE_TTL, recorder.clone());
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"sleepMs": 4_000})),
        )
        .await
        .expect("admitted");

    let (first, _first_shutdown) = start_engine(deps);
    harness
        .wait_for_state(&created.id, TaskState::Running)
        .await;
    first.abort();
    let adopter = harness.deps_with_backend(LEASE_TTL, recorder.clone());
    let (second, second_shutdown) = start_engine(adopter.clone());
    let row = harness.terminal(&created.id).await;
    second_shutdown.cancel();
    second.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Succeeded);

    let expected = daimyo_engine::TraceContext::for_task(&created.id).traceparent();
    assert_eq!(recorder.env.lock().clone(), Some(expected.clone()));
    let seen = recorder.seen.lock().clone();
    assert!(seen.len() >= 2, "the launch and the resubscribe: {seen:?}");
    assert!(
        seen.iter()
            .all(|value| value.as_deref() == Some(expected.as_str())),
        "every A2A request carries the task's traceparent {expected}: {seen:?}"
    );
    assert!(
        adopter
            .metrics
            .render()
            .contains(r#"daimyo_lease_adoptions_total{result="adopted"} 1"#),
        "the adopter counts the adoption"
    );
}

/// A backend whose echo agents sit behind a recording proxy: it keeps the
/// launch spec's `TRACEPARENT` and the `traceparent` header of every A2A
/// request the engine sends.
struct TraceparentRecorder {
    inner: daimyo_launcher::FakeBackend,
    /// Proxy URL per agent URL.
    proxies: parking_lot::Mutex<std::collections::HashMap<Url, Url>>,
    /// Each A2A request's `traceparent` header, in arrival order.
    seen: Seen,
    /// The launch env's `TRACEPARENT`.
    env: parking_lot::Mutex<Option<String>>,
}

impl TraceparentRecorder {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: daimyo_launcher::FakeBackend::new(),
            proxies: parking_lot::Mutex::new(std::collections::HashMap::new()),
            seen: Arc::new(parking_lot::Mutex::new(Vec::new())),
            env: parking_lot::Mutex::new(None),
        })
    }

    /// The recording proxy in front of `agent`, started on first use.
    async fn proxy(&self, agent: Url) -> Url {
        if let Some(proxy) = self.proxies.lock().get(&agent) {
            return proxy.clone();
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the proxy binds");
        let proxy = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let state = Arc::new(ProxyState {
            agent: agent.clone(),
            seen: self.seen.clone(),
            client: reqwest::Client::new(),
        });
        let app = axum::Router::new()
            .fallback(record_and_forward)
            .with_state(state);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        self.proxies.lock().insert(agent, proxy.clone());
        proxy
    }
}

/// The `traceparent` headers a [`TraceparentRecorder`] proxy saw.
type Seen = Arc<parking_lot::Mutex<Vec<Option<String>>>>;

/// One recording proxy: the agent it fronts and where it records.
struct ProxyState {
    agent: Url,
    seen: Seen,
    client: reqwest::Client,
}

/// Records the request's `traceparent` and streams it to the agent.
async fn record_and_forward(
    axum::extract::State(state): axum::extract::State<Arc<ProxyState>>,
    request: axum::extract::Request,
) -> axum::response::Response {
    let ProxyState {
        agent,
        seen,
        client,
    } = &*state;
    seen.lock().push(
        request
            .headers()
            .get("traceparent")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    );
    let (parts, body) = request.into_parts();
    let body = axum::body::to_bytes(body, usize::MAX)
        .await
        .expect("the request body reads");
    let target = agent
        .join(parts.uri.path_and_query().map_or("/", |pq| pq.as_str()))
        .expect("the target joins");
    let mut upstream = client.request(parts.method, target).body(body);
    for (name, value) in &parts.headers {
        if name != axum::http::header::HOST {
            upstream = upstream.header(name, value);
        }
    }
    let response = upstream.send().await.expect("the agent answers");
    let status = response.status();
    let mut headers = response.headers().clone();
    headers.remove(axum::http::header::CONTENT_LENGTH);
    headers.remove(axum::http::header::TRANSFER_ENCODING);
    let mut forwarded =
        axum::response::Response::new(axum::body::Body::from_stream(response.bytes_stream()));
    *forwarded.status_mut() = status;
    *forwarded.headers_mut() = headers;
    forwarded
}

#[async_trait]
impl Backend for TraceparentRecorder {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        *self.env.lock() = spec
            .env
            .get(daimyo_types::contract::env::TRACEPARENT)
            .cloned();
        let (handle, agent) = self.inner.start(spec).await?;
        Ok((handle, self.proxy(agent).await))
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        match self.inner.locate(handle).await? {
            Some(agent) => Ok(Some(self.proxy(agent).await)),
            None => Ok(None),
        }
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.inner.finish(handle).await
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
        timeout: std::time::Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, argv, timeout).await
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await
    }
}

/// Regression: the adopter resubscribes and the agent replays its event
/// history; the events the first replica already stored must not be stored
/// again (§8.5).
#[tokio::test]
async fn an_adopted_task_stores_each_agent_event_once() {
    let harness = Harness::new(None).await;
    let deps = harness.deps(LEASE_TTL);
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"sleepMs": 4_000})),
        )
        .await
        .expect("admitted");
    let (first, _first_shutdown) = start_engine(deps.clone());
    // The echo agent emits one text event and then sleeps: the replica dies
    // only once that event is stored, so the adopter's replay repeats it.
    let emitted = harness.wait_for_progress(&created.id, 1).await;
    first.abort();

    let (second, second_shutdown) = start_engine(harness.deps(LEASE_TTL));
    let row = harness.terminal(&created.id).await;
    poll_backend(&harness.backend, "finish", 1).await;
    second_shutdown.cancel();
    second.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(
        harness.backend.count("start"),
        1,
        "the task was adopted, not launched again"
    );
    assert_eq!(
        harness.progress(&created.id).await,
        emitted,
        "every agent event is stored exactly once"
    );
    assert_eq!(harness.backend.count("finish"), 1);
    // Exercise the disabled fast path even when the rest of the suite opts in.
    harness.cleanup.stop().await;
    let disabled = harness.deps_with_release_url(LEASE_TTL, harness.backend.clone(), None, None);
    harness.store.close().await;
    disabled
        .broker
        .cleanup_workload(&harness.store, &Workload::Task(created.id.clone()))
        .await
        .expect("unconfigured cleanup needs no task store after adopted backend teardown");
}

/// Adopting a task preserves its Deskplane owner release. This regression
/// always enables cleanup; the environment flag enables all other fixtures.
#[tokio::test]
async fn an_adopted_task_releases_its_deskplane_owner_after_backend_teardown() {
    let harness = Harness::with_cleanup(None, true).await;
    let fake = harness.cleanup.fake();
    fake.fail_next(1);
    let deps = harness.deps(LEASE_TTL);
    {
        let mut tx = harness.store.engine_tx().await.expect("tx");
        seed_agent_with_grants(
            &mut tx,
            &harness.org,
            &harness.project,
            DESKPLANE_AGENT,
            json!({"type": "object", "required": ["echo"]}),
            Vec::new(),
            vec![model_grant(), deskplane_grant()],
        )
        .await;
        tx.commit().await.expect("seed");
    }
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(DESKPLANE_AGENT, json!({"sleepMs": 4_000})),
        )
        .await
        .expect("admitted");

    let (first, _first_shutdown) = start_engine(deps.clone());
    harness
        .wait_for_state(&created.id, TaskState::Running)
        .await;
    let emitted = harness.wait_for_progress(&created.id, 1).await;
    // The sweeper's initial pass can predate the grant. Exercise a pass
    // while the owner is live, then hand off the worker during adoption.
    let successor = harness.deps(LEASE_TTL);
    harness.cleanup.stop().await;
    deps.broker
        .cleanup_once(&harness.store)
        .await
        .expect("sweep with a running task");
    assert_eq!(
        fake.release_count(),
        0,
        "the cleanup worker released a running task"
    );

    // Minting the Deskplane grant recorded the durable owner identity before
    // the backend started; the release later uses this row, never the
    // revoked grant.
    let recorded: Option<Value> = {
        let mut conn = harness
            .store
            .engine_conn()
            .await
            .expect("engine connection");
        sqlx::query_scalar(
            "SELECT claims FROM deskplane_cleanup WHERE workload_id = $1 AND workload_kind = 'task'",
        )
            .bind(created.id.as_str())
            .fetch_optional(&mut *conn)
            .await
            .expect("cleanup identity query")
    };
    let recorded = recorded.expect("minting a Deskplane grant records a cleanup identity");
    assert_eq!(recorded["aud"], "deskplane");
    assert_eq!(
        recorded["workload"],
        json!({"kind": "task", "id": created.id.as_str()})
    );
    assert_eq!(recorded["agent"], DESKPLANE_AGENT);

    first.abort();
    let (second, second_shutdown) = start_engine(successor.clone());
    let row = harness.terminal(&created.id).await;
    assert_eq!(row.state, TaskState::Succeeded);

    // Revocation can precede the commit clearing the backend handle. Start
    // the worker at eligibility so its immediate pass hits the injected 503.
    // The durable retry and the worker's next 30 s tick use real time.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while harness.row(&created.id).await.backend_handle.is_some() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "adopted backend handle never cleared"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    harness
        .cleanup
        .start_worker(successor.broker.clone(), harness.store.share());
    let release = fake
        .wait_for_release(deadline.saturating_duration_since(tokio::time::Instant::now()))
        .await;
    let settled = harness.row(&created.id).await;
    assert_eq!(settled.state, TaskState::Succeeded);
    assert!(
        settled.backend_handle.is_none(),
        "the release raced the adopted backend teardown"
    );
    assert!(
        release.backend_finished,
        "the cleanup worker released before the adopted backend finished"
    );
    assert!(release.body_empty, "the release carried a request body");
    assert_eq!(
        release.subject,
        format!("task:{ORG}/{PROJECT}/{DESKPLANE_AGENT}/{}", created.id),
        "the authenticated owner subject identifies the adopted task"
    );
    assert_eq!(release.claims["aud"], "deskplane");
    assert_eq!(release.claims["purpose"], "deskplane-release");
    assert!(
        release.claims["exp"]
            .as_i64()
            .is_some_and(|exp| exp <= chrono::Utc::now().timestamp() + 120),
        "the release token lives at most two minutes: {}",
        release.claims["exp"]
    );
    assert!(
        fake.rejections().is_empty(),
        "the fake rejected a release request"
    );
    assert_eq!(fake.failed_attempts(), 1, "one injected 503 was retried");
    assert_eq!(fake.release_count(), 1, "the release is not repeated");
    assert_eq!(harness.backend.count("start"), 1);
    assert_eq!(harness.backend.count("finish"), 1);
    assert_eq!(
        harness.progress(&created.id).await,
        emitted,
        "every agent event is stored exactly once"
    );

    // The fake records the release before the broker deletes the durable
    // identity. Wait for the deletion before stopping the sweeper: cancelling
    // it mid-cleanup would drop the in-flight completion and leave the row.
    let cleanup_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let pending: i64 = {
            let mut conn = harness
                .store
                .engine_conn()
                .await
                .expect("engine connection");
            sqlx::query_scalar(
                "SELECT count(*) FROM deskplane_cleanup WHERE workload_id = $1 AND workload_kind = 'task'",
            )
                .bind(created.id.as_str())
                .fetch_one(&mut *conn)
                .await
                .expect("cleanup identity count")
        };
        if pending == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < cleanup_deadline,
            "release accepted but the durable cleanup identity remains"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    second_shutdown.cancel();
    second.await.expect("engine stops");
    harness.cleanup.stop().await;
}

#[tokio::test]
async fn a_vanished_backend_instance_ends_the_task_in_lost() {
    let harness = Harness::new(None).await;
    let deps = harness.deps(LEASE_TTL);
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"sleepMs": 4_000})),
        )
        .await
        .expect("admitted");

    let (first, first_shutdown) = start_engine(deps.clone());
    harness
        .wait_for_state(&created.id, TaskState::Running)
        .await;
    first.abort();
    let _ = first_shutdown;
    harness.backend.vanish();

    let (second, second_shutdown) = start_engine(harness.deps(LEASE_TTL));
    let row = harness.terminal(&created.id).await;
    poll_backend(&harness.backend, "finish", 1).await;
    second_shutdown.cancel();
    second.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.failure_reason, Some(FailureReason::Lost));
    assert_eq!(
        row.failure_message.as_deref(),
        Some("the task's pod disappeared")
    );
    assert_eq!(harness.backend.count("finish"), 1);
    assert_eq!(harness.keys.deleted(), vec!["key-1".to_owned()]);
}

#[tokio::test]
async fn an_admitted_task_past_its_deadline_is_not_stranded() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(LEASE_TTL);
    let mut request = harness.request(AGENT, json!({"sleepMs": 5_000}));
    request.deadline = Some(Duration::from_millis(300));
    let created = admission
        .create_task(&harness.principal(), &request)
        .await
        .expect("admitted");
    // No engine runs, so nobody claims it and its deadline passes. The wait
    // is derived from the task's own deadline plus the lease: the adoption arm
    // that ends it only sees the task once the deadline has passed, and the
    // claim arm must have had a chance to see it first.
    let wait = Duration::from_millis(300) + LEASE_TTL + Duration::from_secs(1);
    tokio::time::sleep(wait).await;

    let (engine, shutdown) = start_engine(harness.deps(LEASE_TTL));
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    // A task whose deadline passed before it ran times out at once (§8.5):
    // no grants, no instance, no cancel grace.
    assert_eq!(row.state, TaskState::TimedOut);
    assert_eq!(row.failure_reason, Some(FailureReason::Timeout));
    assert_eq!(
        harness.keys.created().len(),
        0,
        "no grants are minted for a task that never launches"
    );
    assert_eq!(harness.backend.count("start"), 0, "no instance is started");
    assert_eq!(harness.backend.count("finish"), 0);
    let states: Vec<Value> = state_events(&harness, &created.id)
        .await
        .into_iter()
        .map(|data| data["state"].clone())
        .collect();
    assert_eq!(states, vec![json!("admitted"), json!("timed_out")]);
}

#[tokio::test]
async fn cancelling_a_running_task_ends_in_canceled() {
    let harness = Harness::new(None).await;
    let deps = harness.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"sleepMs": 60_000})),
        )
        .await
        .expect("admitted");

    let (engine, shutdown) = start_engine(deps.clone());
    harness
        .wait_for_state(&created.id, TaskState::Running)
        .await;
    let canceled = admission
        .cancel(&harness.principal(), &created.id, None)
        .await
        .expect("cancel");
    assert_eq!(canceled.state, TaskState::Running);

    let row = harness.terminal(&created.id).await;
    assert_eq!(row.state, TaskState::Canceled);
    assert_eq!(row.failure_reason, Some(FailureReason::Canceled));
    assert_eq!(
        row.failure_message,
        Some(format!("canceled by {}", harness.principal().sub()))
    );
    // Same settle race as the deadline test: `finish` lands after the
    // revocation `terminal` waits on, so poll it before shutting down.
    poll_backend(&harness.backend, "finish", 1).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(harness.backend.count("finish"), 1);
    assert_eq!(harness.keys.deleted(), vec!["key-1".to_owned()]);
}

/// Regression (campaign 2 D-F1, D-R3): a cancel reaches the agent at once.
///
/// The agent is given a cancel grace it could never wait out, so the task can
/// only end `canceled` in seconds if the engine sent `tasks/cancel` and the
/// agent answered it with its canceled terminal.
#[tokio::test]
async fn a_cancel_of_a_running_task_reaches_the_agent_within_seconds() {
    let harness = Harness::new(None).await;
    let mut deps = harness.deps(Duration::from_secs(30));
    Arc::get_mut(&mut deps)
        .expect("the dependencies are not shared yet")
        .cfg
        .cancel_grace = Duration::from_secs(30);
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"sleepMs": 60_000})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps.clone());
    harness
        .wait_for_state(&created.id, TaskState::Running)
        .await;
    admission
        .cancel(&harness.principal(), &created.id, None)
        .await
        .expect("cancel");
    let requested = tokio::time::Instant::now();
    let row = loop {
        let row = harness.row(&created.id).await;
        if row.state.is_terminal() {
            break row;
        }
        assert!(
            requested.elapsed() < Duration::from_secs(10),
            "the cancel was not answered within 10s: state={:?}",
            row.state
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(row.state, TaskState::Canceled);
    assert_eq!(row.failure_reason, Some(FailureReason::Canceled));
    poll_backend(&harness.backend, "finish", 1).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
}

/// Regression: a task that never launched cancels straight to `canceled`.
///
/// Before, the cancel was only flagged on the row, and no supervisor reads
/// the flag before launch, so the task launched anyway or sat in `admitted`.
#[tokio::test]
async fn cancelling_an_admitted_task_ends_it_in_canceled_without_launching() {
    let harness = Harness::new(None).await;
    let deps = harness.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(&harness.principal(), &harness.request(AGENT, json!({})))
        .await
        .expect("admitted");
    assert_eq!(created.state, TaskState::Admitted);

    let canceled = admission
        .cancel(&harness.principal(), &created.id, None)
        .await
        .expect("an admitted task cancels");
    assert_eq!(canceled.state, TaskState::Canceled);
    let row = harness.row(&created.id).await;
    assert_eq!(row.state, TaskState::Canceled);
    assert_eq!(row.failure_reason, Some(FailureReason::Canceled));
    assert_eq!(
        row.failure_message,
        Some(format!("canceled by {}", harness.principal().sub()))
    );
    assert_eq!(row.lease_owner, None);

    // No replica picks the task back up.
    let (engine, shutdown) = start_engine(deps.clone());
    tokio::time::sleep(Duration::from_millis(300)).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(harness.row(&created.id).await.state, TaskState::Canceled);
    assert_eq!(harness.backend.count("start"), 0, "the task never launched");

    // Cancelling a terminal task stays a conflict that names the state.
    let problem = admission
        .cancel(&harness.principal(), &created.id, None)
        .await
        .expect_err("a canceled task cannot be cancelled again");
    assert_eq!(problem.kind, ProblemKind::Conflict);
    assert!(
        problem
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("canceled"),
        "the conflict names the state: {:?}",
        problem.detail
    );
}

/// A cancel already flagged on an admitted task (as one recorded before the
/// direct cancel existed) ends it in `canceled` when a replica claims it,
/// instead of launching it.
#[tokio::test]
async fn a_claimed_task_with_a_pending_cancel_is_canceled_not_launched() {
    let harness = Harness::new(None).await;
    let deps = harness.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(&harness.principal(), &harness.request(AGENT, json!({})))
        .await
        .expect("admitted");
    let mut tx = harness.store.engine_tx().await.expect("tx");
    tasks::request_cancel(&mut tx, &created.id)
        .await
        .expect("flag the cancel");
    tx.commit().await.expect("commit");

    let (engine, shutdown) = start_engine(deps.clone());
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Canceled);
    assert_eq!(row.failure_reason, Some(FailureReason::Canceled));
    assert_eq!(harness.backend.count("start"), 0, "the task never launched");
}

#[tokio::test]
async fn a_start_failure_ends_the_task_in_failed_start() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(FailingBackend::new());
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");

    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Start));
    assert_eq!(
        backend.count("finish"),
        0,
        "a task that never started has nothing to finish"
    );
    assert_eq!(
        harness.keys.deleted(),
        vec!["key-1".to_owned()],
        "minted grants are still revoked"
    );
}

/// A backend whose start creates the labelled pod, grants Secret and config
/// ConfigMap and then fails, as a pod that never became ready does (or a
/// server crashing mid-start), so no handle is ever recorded.
struct OrphaningBackend {
    objects: Mutex<Vec<(String, daimyo_launcher::TaskObject)>>,
    deleted: Mutex<Vec<(String, daimyo_launcher::TaskObject)>>,
}

#[async_trait]
impl Backend for OrphaningBackend {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        let id = spec.target.workload.to_string();
        let name = format!("task-{}", id.to_lowercase());
        let mut objects = self.objects.lock().expect("lock");
        for (kind, suffix) in [
            (daimyo_launcher::TaskObjectKind::Secret, "-grants"),
            (daimyo_launcher::TaskObjectKind::ConfigMap, "-config"),
            (daimyo_launcher::TaskObjectKind::Pod, ""),
        ] {
            objects.push((
                spec.namespace.clone(),
                daimyo_launcher::TaskObject {
                    kind,
                    name: format!("{name}{suffix}"),
                    task: id.clone(),
                },
            ));
        }
        Err(LaunchError::Handle(
            "the pod failed before it was ready".to_owned(),
        ))
    }
    async fn locate(&self, _handle: &Handle) -> Result<Option<Url>, LaunchError> {
        Ok(None)
    }
    async fn finish(&self, _handle: &Handle) -> Result<(), LaunchError> {
        Ok(())
    }
    async fn exec_in_sidecar(
        &self,
        _handle: &Handle,
        _argv: &[String],
        _timeout: std::time::Duration,
    ) -> Result<std::process::Output, LaunchError> {
        Err(LaunchError::Handle("no exec".to_owned()))
    }
    async fn replace_grants(
        &self,
        _handle: &Handle,
        _grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        Ok(())
    }
    async fn task_objects(
        &self,
        namespace: &str,
    ) -> Result<Vec<daimyo_launcher::TaskObject>, LaunchError> {
        Ok(self
            .objects
            .lock()
            .expect("lock")
            .iter()
            .filter(|(ns, _)| ns == namespace)
            .map(|(_, object)| object.clone())
            .collect())
    }
    async fn delete_task_object(
        &self,
        namespace: &str,
        object: &daimyo_launcher::TaskObject,
    ) -> Result<(), LaunchError> {
        self.objects
            .lock()
            .expect("lock")
            .retain(|(ns, kept)| !(ns == namespace && kept == object));
        self.deleted
            .lock()
            .expect("lock")
            .push((namespace.to_owned(), object.clone()));
        Ok(())
    }
}

/// The E2E I and K-D13 regression: a `failed/start` task records no backend
/// handle, so the handle-driven finish never deleted its `Failed` pod, grants
/// Secret or config ConfigMap. The sweep's reap deletes all three by label,
/// and leaves objects of ids it does not know alone.
#[tokio::test]
async fn the_sweep_reaps_the_labelled_objects_of_a_terminal_task_without_a_handle() {
    let harness = Harness::new(None).await;
    let foreign = daimyo_launcher::TaskObject {
        kind: daimyo_launcher::TaskObjectKind::Secret,
        name: "foreign".to_owned(),
        task: "not-a-daimyo-id".to_owned(),
    };
    let backend = Arc::new(OrphaningBackend {
        objects: Mutex::new(vec![(format!("{ORG}-tasks"), foreign.clone())]),
        deleted: Mutex::new(Vec::new()),
    });
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps.clone());
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.failure_reason, Some(FailureReason::Start));
    assert_eq!(row.backend_handle, None, "a failed start records no handle");

    assert_eq!(daimyo_engine::reap_orphan_task_objects(&deps).await, 3);
    let mut deleted: Vec<(daimyo_launcher::TaskObjectKind, String)> = backend
        .deleted
        .lock()
        .expect("lock")
        .iter()
        .map(|(ns, object)| {
            assert_eq!(ns, &format!("{ORG}-tasks"));
            assert_eq!(object.task, created.id.to_string());
            (object.kind, object.name.clone())
        })
        .collect();
    deleted.sort();
    let name = format!("task-{}", created.id.to_string().to_lowercase());
    assert_eq!(
        deleted,
        vec![
            (daimyo_launcher::TaskObjectKind::Pod, name.clone()),
            (
                daimyo_launcher::TaskObjectKind::Secret,
                format!("{name}-grants")
            ),
            (
                daimyo_launcher::TaskObjectKind::ConfigMap,
                format!("{name}-config")
            ),
        ]
    );
    assert_eq!(
        daimyo_engine::reap_orphan_task_objects(&deps).await,
        0,
        "the foreign Secret is not a terminal task's"
    );
    assert_eq!(
        *backend.objects.lock().expect("lock"),
        vec![(format!("{ORG}-tasks"), foreign)]
    );
}

/// The E2E D9 regression: a grant that fails after the model key was minted
/// ends the task `failed/start` with that key deleted, instead of leaving
/// the task `admitted` and leaking one key per supervision retry.
#[tokio::test]
async fn a_grant_mint_failure_ends_the_task_in_failed_start_without_an_orphan_key() {
    let harness = Harness::new(None).await;
    let missing_secret = GrantSpec {
        name: "gl".to_owned(),
        model: None,
        git: None,
        http: Some(HttpGrant {
            base_url: Url::parse("https://gitlab.example/api/v4").expect("url"),
            path_prefixes: vec!["/projects".to_owned()],
            auth: Some(GrantAuth::Secret {
                secret: SecretRef {
                    path: "orgs/seven30/gitlab".to_owned(),
                    key: "token".to_owned(),
                },
                header: HeaderRef {
                    name: "PRIVATE-TOKEN".to_owned(),
                },
                prefix: None,
            }),
            internal: false,
        }),
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    };
    let mut tx = harness.store.engine_tx().await.expect("tx");
    seed_agent_with_grants(
        &mut tx,
        &harness.org,
        &harness.project,
        MINT_FAILS_AGENT,
        json!({"type": "object"}),
        Vec::new(),
        vec![model_grant(), missing_secret],
    )
    .await;
    tx.commit().await.expect("seed");

    let deps = harness.deps(Duration::from_secs(30));
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(MINT_FAILS_AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Start));
    assert_eq!(
        harness.keys.created(),
        vec!["key-1".to_owned()],
        "one mint, not one per retry"
    );
    assert_eq!(
        harness.keys.deleted(),
        vec!["key-1".to_owned()],
        "the minted key is deleted"
    );
    let mut conn = harness.store.engine_conn().await.expect("conn");
    let open: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM grants_issued WHERE workload_id = $1 AND workload_kind = 'task' AND revoked_at IS NULL",
    )
    .bind(created.id.as_str())
    .fetch_one(&mut *conn)
    .await
    .expect("count");
    assert_eq!(open, 0, "no grant of the failed mint stays open");
}

#[tokio::test]
async fn listing_tasks_pages_newest_first() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let principal = harness.principal();
    let mut ids = Vec::new();
    for n in 0..3 {
        let created = admission
            .create_task(&principal, &harness.request(AGENT, json!({"n": n})))
            .await
            .expect("admitted");
        ids.push(created.id);
    }
    let page = admission
        .list(
            &principal,
            &ListTasks {
                limit: 2,
                ..ListTasks::default()
            },
        )
        .await
        .expect("page");
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.items[0].id, ids[2]);
    assert!(page.next_cursor.is_some());

    let next = admission
        .list(
            &principal,
            &ListTasks {
                limit: 2,
                cursor: page.next_cursor,
                ..ListTasks::default()
            },
        )
        .await
        .expect("page");
    assert_eq!(next.items.len(), 1);
    assert_eq!(next.items[0].id, ids[0]);
    assert!(next.next_cursor.is_none());
}

/// A backend that serves the scripted agent, so tests can drive blocked and failed.
struct ScriptedBackend {
    agent: ScriptedAgent,
    calls: Mutex<Vec<String>>,
    /// When each `locate` ran, on the tokio clock.
    located: Mutex<Vec<tokio::time::Instant>>,
    gone: std::sync::atomic::AtomicBool,
    /// How long clearing an unrecorded launch takes.
    discard_takes: Duration,
}

impl ScriptedBackend {
    /// Starts the scripted agent this backend serves.
    ///
    /// The mode is read from the task input, so one agent serves every mode;
    /// `mode` only documents what the caller built this backend for.
    async fn new(mode: Mode) -> Self {
        let _ = mode;
        Self {
            agent: ScriptedAgent::spawn().await,
            calls: Mutex::new(Vec::new()),
            located: Mutex::new(Vec::new()),
            gone: std::sync::atomic::AtomicBool::new(false),
            discard_takes: Duration::ZERO,
        }
    }

    /// Makes every instance look gone, as if the pod had been deleted.
    fn vanish(&self) {
        self.gone.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn count(&self, call: &str) -> usize {
        self.calls
            .lock()
            .expect("lock")
            .iter()
            .filter(|entry| *entry == call)
            .count()
    }
}

#[async_trait]
impl Backend for ScriptedBackend {
    async fn discard_unrecorded(
        &self,
        _namespace: &str,
        _workload: &daimyo_types::workload::Workload,
    ) -> Result<(), LaunchError> {
        tokio::time::sleep(self.discard_takes).await;
        Ok(())
    }

    async fn start(&self, _spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.calls.lock().expect("lock").push("start".to_owned());
        Ok((
            Handle(json!({"task": "scripted"})),
            self.agent.url().clone(),
        ))
    }

    async fn locate(&self, _handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.calls.lock().expect("lock").push("locate".to_owned());
        self.located
            .lock()
            .expect("lock")
            .push(tokio::time::Instant::now());
        if self.gone.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(None);
        }
        Ok(Some(self.agent.url().clone()))
    }

    async fn finish(&self, _handle: &Handle) -> Result<(), LaunchError> {
        self.calls.lock().expect("lock").push("finish".to_owned());
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        _handle: &Handle,
        _argv: &[String],
        _timeout: std::time::Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.calls.lock().expect("lock").push("exec".to_owned());
        Ok(std::process::Output {
            status: std::process::ExitStatus::default(),
            stdout: Vec::new(),
            stderr: Vec::new(),
        })
    }

    async fn replace_grants(
        &self,
        _handle: &Handle,
        _grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        Ok(())
    }
}

/// A backend whose start always fails.
struct FailingBackend {
    calls: Mutex<Vec<String>>,
}

impl FailingBackend {
    fn new() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
        }
    }

    fn count(&self, call: &str) -> usize {
        self.calls
            .lock()
            .expect("lock")
            .iter()
            .filter(|entry| *entry == call)
            .count()
    }
}

#[async_trait]
impl Backend for FailingBackend {
    async fn start(&self, _spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.calls.lock().expect("lock").push("start".to_owned());
        Err(LaunchError::Handle(
            "the test backend refuses to start".to_owned(),
        ))
    }

    async fn locate(&self, _handle: &Handle) -> Result<Option<Url>, LaunchError> {
        Ok(None)
    }

    async fn finish(&self, _handle: &Handle) -> Result<(), LaunchError> {
        self.calls.lock().expect("lock").push("finish".to_owned());
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        _handle: &Handle,
        _argv: &[String],
        _timeout: std::time::Duration,
    ) -> Result<std::process::Output, LaunchError> {
        Ok(std::process::Output {
            status: std::process::ExitStatus::default(),
            stdout: Vec::new(),
            stderr: Vec::new(),
        })
    }

    async fn replace_grants(
        &self,
        _handle: &Handle,
        _grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        Ok(())
    }
}

/// Records the task ids the engine reports as terminal.
struct RecordingHook {
    calls: Mutex<Vec<String>>,
}

impl RecordingHook {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().expect("lock").clone()
    }
}

#[async_trait]
impl daimyo_engine::TaskTerminal for RecordingHook {
    async fn on_task_terminal(&self, task_id: &str) {
        self.calls.lock().expect("lock").push(task_id.to_owned());
    }
}

/// Engine dependencies with the recording workflow hook attached.
fn deps_with_hook(harness: &Harness, hook: Arc<RecordingHook>) -> Arc<daimyo_engine::EngineDeps> {
    let plain = harness.deps(Duration::from_secs(30));
    Arc::new(daimyo_engine::EngineDeps {
        store: plain.store.share(),
        live: plain.live.clone(),
        backend: plain.backend.clone(),
        broker: plain.broker.clone(),
        archive: plain.archive.clone(),
        metrics: daimyo_engine::Metrics::new(),
        a2a_http: reqwest::Client::new(),
        authz: plain.authz.clone(),
        cfg: plain.cfg.clone(),
        sandbox: None,
        workflow: Some(hook),
        search: plain.search.clone(),
    })
}

#[tokio::test]
async fn terminal_tasks_of_workflow_steps_call_the_workflow_hook() {
    let harness = Harness::new(None).await;
    let hook = RecordingHook::new();
    let deps = deps_with_hook(&harness, hook.clone());
    let admission = Admission::new(deps.clone());
    let mut request = harness.request(AGENT, json!({"opportunity": "0550"}));
    request.trigger = TriggerInfo::new(TriggerKind::Workflow, "user:shdrch");
    let created = admission
        .create_task(&harness.principal(), &request)
        .await
        .expect("admitted");

    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    assert_eq!(row.state, TaskState::Succeeded);
    // The hook fires after `finish_terminal` returns, i.e. after everything
    // `terminal` waits on: poll it while the engine is still running, or a
    // shutdown abort lands between the state commit and the hook call.
    poll_hook(&hook, &created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(
        hook.calls(),
        vec![created.id.to_string()],
        "the workflow step's task wakes its workflow once"
    );
}
/// Polls until `cleaner` recorded `task`, with a 30 s deadline.
async fn poll_cleaned(cleaner: &Arc<RecordingCleaner>, task: &TaskId) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if cleaner.cleaned() == vec![task.clone()] {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "sandbox cleanup for task {task} never landed"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Polls until `hook` recorded `task`, with a 30 s deadline.
async fn poll_hook(hook: &Arc<RecordingHook>, task: &TaskId) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if hook.calls() == vec![task.to_string()] {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "workflow hook for task {task} never fired"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn terminal_tasks_of_api_calls_do_not_call_the_workflow_hook() {
    let harness = Harness::new(None).await;
    let hook = RecordingHook::new();
    let deps = deps_with_hook(&harness, hook.clone());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");

    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Succeeded);
    assert!(hook.calls().is_empty(), "api tasks never wake a workflow");
}

/// A task whose revision grants an mcp server gets `DAIMYO_MCP_SERVERS` in
/// its launch env (§9.1, §13.3): one entry per mcp grant, in spec order.
/// Every task also gets the built-in daimyo server (ask_user, memory_search).
#[tokio::test]
async fn launched_tasks_carry_mcp_servers_in_their_env() {
    let harness = Harness::new(None).await;
    let mut tx = harness.store.engine_tx().await.expect("engine transaction");
    let compiled = daimyo_config::CompiledRevision {
        requirements: Vec::new(),
        session_machine: None,
        trust: Default::default(),
        image: "registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f".to_owned(),
        harness: None,
        harness_image_custom: false,
        tool_policies: None,
        contract: "v1".to_owned(),
        operations: vec![daimyo_config::CompiledOperation {
            name: OperationName::new("say").unwrap(),
            input_schema: json!({"type": "object"}),
            output_schema: json!({"type": "object", "required": ["echo"]}),
            deadline: None,
        }],
        resources: Resources {
            cpu: "1".to_owned(),
            memory: "2Gi".to_owned(),
            workspace: "4Gi".to_owned(),
            requests: None,
        },
        grants: vec![
            GrantSpec {
                name: "models".to_owned(),
                model: Some(ModelGrant {
                    models: vec!["marrow-author".to_owned()],
                    budget_usd: Some(5.0),
                    gateway: false,
                }),
                git: None,
                http: None,
                mcp: None,
                s3: None,
                tunnel: None,
                kubernetes: None,
            },
            GrantSpec {
                name: "web".to_owned(),
                model: None,
                git: None,
                http: None,
                mcp: Some(McpGrant {
                    optional: false,
                    on_demand: false,
                    url: "http://web-mcp.example.svc:8000/mcp".parse().unwrap(),
                    auth: Some(GrantAuth::TaskToken {
                        audience: "web".to_owned(),
                    }),
                    tools: Some(vec![daimyo_types::tool_policy::McpTool::Plain(
                        "browser_open".to_owned(),
                    )]),
                    files: None,
                    events: None,
                }),
                s3: None,
                tunnel: None,
                kubernetes: None,
            },
        ],
        sandboxes: Vec::new(),
        calls: Vec::new(),
        durability: None,
        config: Some(ConfigRef {
            bundle: "marrow".to_owned(),
            version: 7,
        }),
        config_contents: json!({"prompt": "be useful"}),
        content_hash: "hash-mcp-2".to_owned(),
        memory: Vec::new(),
        mounts: Vec::new(),
        git_author: None,
    };
    let compiled = serde_json::to_value(&compiled).expect("compiled revision serializes");
    daimyo_store::revisions::insert(&mut tx, ORG, AGENT, "r-2", "hash-mcp-2", &compiled)
        .await
        .expect("revision");
    daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-2", true, &json!([]))
        .await
        .expect("ready");
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "stable", "r-2", None, None)
        .await
        .expect("endpoint");
    tx.commit().await.expect("commit");

    let admission = harness.admission(Duration::from_secs(30));
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let captor = GrantsCaptor::new();
    let supervising =
        harness.deps_with_backend(Duration::from_secs(30), captor.clone() as Arc<dyn Backend>);
    let (engine, shutdown) = start_engine(supervising);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Succeeded);

    let env = captor.env.lock().expect("lock").clone();
    assert_eq!(
        env.get("DAIMYO_MCP_SERVERS").map(String::as_str),
        Some(
            r#"[{"name":"web","url":"http://127.0.0.1:15006/web/mcp"},{"name":"daimyo","url":"http://127.0.0.1:15006/daimyo/mcp"}]"#
        ),
        "the launch env names the granted and built-in MCP servers"
    );
    assert!(
        captor
            .grants
            .lock()
            .expect("lock")
            .get(created.id.as_str())
            .expect("launched workload grants")
            .iter()
            .any(|grant| matches!(grant, IssuedGrant::Mcp { name, .. } if name == "web")),
        "the mcp grant was minted"
    );
}

/// Engine dependencies like `base`, with their own config and a metrics
/// registry the caller may share between replicas.
fn replica_of(
    base: &Arc<daimyo_engine::EngineDeps>,
    metrics: &daimyo_engine::Metrics,
    cfg: EngineConfig,
) -> Arc<daimyo_engine::EngineDeps> {
    Arc::new(daimyo_engine::EngineDeps {
        store: base.store.share(),
        live: base.live.clone(),
        backend: base.backend.clone(),
        broker: base.broker.clone(),
        archive: base.archive.clone(),
        metrics: metrics.clone(),
        a2a_http: base.a2a_http.clone(),
        authz: base.authz.clone(),
        cfg,
        sandbox: base.sandbox.clone(),
        workflow: base.workflow.clone(),
        search: base.search.clone(),
    })
}

/// How many terminal tasks `metrics` counted in `daimyo_tasks_total`.
fn tasks_total(metrics: &daimyo_engine::Metrics) -> f64 {
    // Seed with positive zero: on this toolchain the `Sum` impl for `f64`
    // returns negative zero for an empty iterator, and `assert_eq!` prints
    // that as `-0.0`, hiding a count that simply has not been recorded yet.
    metrics
        .render()
        .lines()
        .filter(|line| line.starts_with("daimyo_tasks_total{"))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
        .fold(0.0_f64, |total, sample| total + sample)
}

/// The data of every `daimyo.task.state.v1` event of a task, oldest first.
async fn state_events(harness: &Harness, task: &TaskId) -> Vec<Value> {
    harness
        .events(task)
        .await
        .into_iter()
        .filter(|event| event.event.r#type == daimyo_types::events::TASK_STATE_V1)
        .map(|event| event.event.data)
        .collect()
}

/// Polls until `count` reports at least `want`, with a 30 s deadline.
async fn poll_count(count: impl Fn() -> usize, want: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while count() < want {
        assert!(
            tokio::time::Instant::now() < deadline,
            "never reached {want}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Regression (D4): the canceling replica renews the lease while the agent
/// has its grace, so no other replica adopts the task early, and the task is
/// finished — settled, archived, counted — exactly once.
#[tokio::test]
async fn a_canceling_task_keeps_its_lease_until_the_agent_stops() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Stubborn).await);
    let base = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let grace = Duration::from_secs(3);
    let metrics = daimyo_engine::Metrics::new();
    let first = replica_of(
        &base,
        &metrics,
        EngineConfig {
            cancel_grace: grace,
            ..base.cfg.clone()
        },
    );
    let admission = Admission::new(first.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "stubborn"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(first.clone());
    harness
        .wait_for_state(&created.id, TaskState::Running)
        .await;
    // A second replica scans for adoptable tasks for the whole grace.
    let (other, other_shutdown) = start_engine(replica_of(
        &base,
        &metrics,
        EngineConfig {
            replica_id: format!("test-{}", ulid::Ulid::generate()),
            cancel_grace: grace,
            ..base.cfg.clone()
        },
    ));

    admission
        .cancel(&harness.principal(), &created.id, None)
        .await
        .expect("cancel");
    harness
        .wait_for_state(&created.id, TaskState::Canceling)
        .await;
    let canceling_at = tokio::time::Instant::now();
    let first_expiry = harness
        .row(&created.id)
        .await
        .lease_expires_at
        .expect("leased");
    let mut last_expiry = first_expiry;
    let mut claim = None;
    // Several lease TTLs pass inside the grace: the task stays canceling
    // under the first replica's lease, which never runs out. A starved CI
    // runner may renew a moment late, so renewal is checked as an advancing
    // expiry, and losing the lease shows as another owner.
    while canceling_at.elapsed() < grace - Duration::from_millis(800) {
        let row = harness.row(&created.id).await;
        assert_eq!(
            row.state,
            TaskState::Canceling,
            "the task ended {:?} into a {grace:?} grace",
            canceling_at.elapsed()
        );
        let owner = row.lease_owner.clone().expect("leased");
        assert_eq!(
            owner.split('#').next(),
            Some(first.cfg.replica_id.as_str()),
            "no replica adopted the canceling task"
        );
        assert_eq!(
            owner,
            *claim.get_or_insert_with(|| owner.clone()),
            "one claim holds it throughout"
        );
        last_expiry = last_expiry.max(row.lease_expires_at.expect("leased"));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        last_expiry - first_expiry >= chrono::Duration::from_std(LEASE_TTL).expect("ttl"),
        "the lease is renewed during the grace: {first_expiry} → {last_expiry}"
    );
    let row = harness.terminal(&created.id).await;
    let elapsed = canceling_at.elapsed();
    poll_count(|| backend.count("finish"), 1).await;
    // `finish` is counted inside `finish_backend`, but the terminal metric is
    // recorded only after that clears the backend handle and writes the
    // archive. Shutting down at the finish count aborts the supervisor in
    // those awaits, so the observation is lost and the counter stays empty.
    // Wait for the observation itself, which is what proves the task was
    // counted exactly once.
    let counted = tokio::time::Instant::now() + Duration::from_secs(30);
    while tasks_total(&metrics) < 1.0 {
        assert!(
            tokio::time::Instant::now() < counted,
            "the terminal metric was never recorded"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    shutdown.cancel();
    other_shutdown.cancel();
    engine.await.expect("engine stops");
    other.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Canceled);
    assert_eq!(row.failure_reason, Some(FailureReason::Canceled));
    assert!(
        elapsed >= grace - Duration::from_millis(500),
        "the agent got its whole grace, not {elapsed:?}"
    );
    assert_eq!(tasks_total(&metrics), 1.0, "the task is counted once");
    assert_eq!(backend.count("finish"), 1, "the task is finished once");
    let canceled = state_events(&harness, &created.id)
        .await
        .into_iter()
        .filter(|data| data["state"] == "canceled")
        .count();
    assert_eq!(canceled, 1);
}

/// Regression (D4): a replica that adopts a `canceling` task gives the agent
/// what is left of its grace: it neither ends the task at once nor starts
/// the grace over.
#[tokio::test]
async fn an_adopted_canceling_task_waits_out_the_rest_of_its_grace() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Stubborn).await);
    let base = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let grace = Duration::from_secs(3);
    let first = replica_of(
        &base,
        &base.metrics,
        EngineConfig {
            cancel_grace: grace,
            ..base.cfg.clone()
        },
    );
    let admission = Admission::new(first.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "stubborn"})),
        )
        .await
        .expect("admitted");
    let (engine, _first_shutdown) = start_engine(first.clone());
    harness
        .wait_for_state(&created.id, TaskState::Running)
        .await;
    admission
        .cancel(&harness.principal(), &created.id, None)
        .await
        .expect("cancel");
    harness
        .wait_for_state(&created.id, TaskState::Canceling)
        .await;
    let canceling_at = tokio::time::Instant::now();
    // The canceling replica dies; its lease runs out and another adopts.
    engine.abort();
    let metrics = daimyo_engine::Metrics::new();
    let (second, second_shutdown) = start_engine(replica_of(
        &base,
        &metrics,
        EngineConfig {
            replica_id: format!("test-{}", ulid::Ulid::generate()),
            cancel_grace: grace,
            ..base.cfg.clone()
        },
    ));
    let row = harness.terminal(&created.id).await;
    let elapsed = canceling_at.elapsed();
    // As in the lease test: `terminal` returns when the grants are revoked,
    // which is before the adopter records the terminal metric. Shutting down
    // here aborts it first, so wait for the observation.
    let counted = tokio::time::Instant::now() + Duration::from_secs(30);
    while tasks_total(&metrics) < 1.0 {
        assert!(
            tokio::time::Instant::now() < counted,
            "the terminal metric was never recorded"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    second_shutdown.cancel();
    second.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Canceled);
    assert_eq!(row.failure_reason, Some(FailureReason::Canceled));
    assert!(
        elapsed >= grace - Duration::from_millis(500),
        "the adopter ended the task {elapsed:?} into a {grace:?} grace"
    );
    // Adoption waits for the lease to expire before the adopter even starts,
    // so a grace it restarted ends at least a lease TTL later than one it
    // continued. The quarter second covers the scheduling between the
    // terminal transition and this read; a restarted grace still ends about
    // 350 ms past the bound.
    assert!(
        elapsed < grace + LEASE_TTL + Duration::from_millis(250),
        "the adopter restarted the grace: {elapsed:?}"
    );
    assert_eq!(tasks_total(&metrics), 1.0);
}

/// Regression (D10): a result over the cap fails the task with `limits` and
/// is never stored or served.
#[tokio::test]
async fn an_oversized_result_fails_limits_and_is_not_stored() {
    let harness = Harness::new(None).await;
    let base = harness.deps(Duration::from_secs(30));
    let mut cfg = base.cfg.clone();
    cfg.caps.max_result_bytes = 1024;
    let deps = replica_of(&base, &base.metrics, cfg);
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"blob": "x".repeat(2048)})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Limits));
    assert_eq!(row.result, None, "the oversized result is not stored");
    let view = admission
        .get(&harness.principal(), &created.id)
        .await
        .expect("view");
    assert_eq!(view.result, None, "the oversized result is not served");
    assert!(
        view.failure_message
            .as_deref()
            .is_some_and(|message| message.contains("over the 1024 byte limit")),
        "{:?}",
        view.failure_message
    );
}

/// Regression (E2E A): an agent event over the cap fails the task `limits`
/// with a failure message naming the cap, not only a server log line.
#[tokio::test]
async fn an_oversized_event_fails_limits_with_a_message() {
    let harness = Harness::new(None).await;
    let base = harness.deps(Duration::from_secs(30));
    let mut cfg = base.cfg.clone();
    cfg.caps.max_event_bytes = 16;
    let deps = replica_of(&base, &base.metrics, cfg);
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Limits));
    assert!(
        row.failure_message
            .as_deref()
            .is_some_and(|message| message.contains("over the 16 byte limit")),
        "{:?}",
        row.failure_message
    );
}

/// Regression (D6): an agent that answers `message/stream` with a JSON-RPC
/// error reported a failure itself: `agent_error` with its message, not
/// `start`.
#[tokio::test]
async fn a_json_rpc_error_answer_to_the_stream_is_an_agent_error() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Refuse).await);
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "refuse"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    poll_count(|| backend.count("finish"), 1).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::AgentError));
    assert_eq!(
        row.failure_message.as_deref(),
        Some("unknown operation explode")
    );
    let last = state_events(&harness, &created.id)
        .await
        .pop()
        .expect("state events");
    assert_eq!(last["state"], "failed");
    assert_eq!(last["reason"], "agent_error");
    assert_eq!(last["message"], "unknown operation explode");
}

/// An agent stopped by its model budget reports reason `budget` on its
/// failed terminal: the task fails `budget` (§8.6), not `agent_error`, with
/// the agent's message.
#[tokio::test]
async fn an_agent_reported_budget_failure_fails_budget() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Budget).await);
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "budget"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Budget));
    assert_eq!(
        row.failure_message.as_deref(),
        Some("Budget has been exceeded")
    );
}

/// A gateway's refusal names the virtual key it belongs to, and an agent
/// passes that message through as its failure. The stored failure keeps the
/// budget reason and the words, never the key (§9.1).
#[tokio::test]
async fn a_gateway_key_in_an_agent_failure_is_not_stored() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::BudgetKey).await);
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "budget-key"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Budget));
    let message = row.failure_message.expect("a failure message");
    assert_eq!(
        message,
        "claude-code: model budget exceeded: Budget has been exceeded! Key=key ([redacted key])"
    );
    assert!(!message.contains("sk-"), "{message}");
}

/// A backend whose first `rejections` starts are refused: for lack of
/// cluster capacity, as a namespace `ResourceQuota` rejects a task pod, or
/// because the connection to the API server failed under the call.
struct QuotaBackend {
    inner: Arc<RecordingBackend>,
    rejections: AtomicU64,
    attempts: AtomicU64,
    delay: Duration,
    cleanups: AtomicU64,
    /// Whether a refusal is a dropped connection and not a quota rejection.
    dropped: bool,
}

/// The message a ResourceQuota rejection of a task pod carries.
const QUOTA_MESSAGE: &str = "pods \"task-x\" is forbidden: exceeded quota: namespace-quota, \
                             requested: requests.cpu=500m, used: requests.cpu=7650m, \
                             limited: requests.cpu=8";

/// What the API client says when the server's connection ends mid-answer.
const DROPPED_MESSAGE: &str = "error reading a body from connection";

impl QuotaBackend {
    fn new(rejections: u64) -> Arc<Self> {
        Self::slow(rejections, Duration::ZERO)
    }

    fn slow(rejections: u64, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner: RecordingBackend::new(),
            rejections: AtomicU64::new(rejections),
            attempts: AtomicU64::new(0),
            delay,
            cleanups: AtomicU64::new(0),
            dropped: false,
        })
    }

    /// A backend whose first `rejections` starts lose the API server.
    fn dropping(rejections: u64) -> Arc<Self> {
        Arc::new(Self {
            inner: RecordingBackend::new(),
            rejections: AtomicU64::new(rejections),
            attempts: AtomicU64::new(0),
            delay: Duration::ZERO,
            cleanups: AtomicU64::new(0),
            dropped: true,
        })
    }
}

#[async_trait]
impl Backend for QuotaBackend {
    async fn discard_unrecorded(
        &self,
        namespace: &str,
        workload: &Workload,
    ) -> Result<(), LaunchError> {
        self.inner.discard_unrecorded(namespace, workload).await?;
        self.cleanups.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        let rejected = self
            .rejections
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if rejected && self.dropped {
            return Err(LaunchError::Kubernetes(kube::Error::Service(
                DROPPED_MESSAGE.into(),
            )));
        }
        if rejected {
            return Err(LaunchError::Capacity(QUOTA_MESSAGE.to_owned()));
        }
        self.inner.start(spec).await
    }
    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.inner.locate(handle).await
    }
    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.inner.finish(handle).await
    }
    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
        timeout: std::time::Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, argv, timeout).await
    }
    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await
    }
}

/// Regression (D8): a launch the cluster has no capacity for is retried with
/// backoff, with one `starting` event naming why, and the task runs once
/// capacity frees up.
#[tokio::test]
async fn a_quota_rejected_launch_is_retried_until_capacity_frees() {
    let harness = Harness::new(None).await;
    let backend = QuotaBackend::new(2);
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(row.failure_message, None);
    assert_eq!(backend.attempts.load(Ordering::SeqCst), 3);
    let states = state_events(&harness, &created.id).await;
    let names: Vec<&str> = states
        .iter()
        .map(|data| data["state"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(names, vec!["admitted", "starting", "running", "succeeded"]);
    assert!(
        states[1]["message"]
            .as_str()
            .is_some_and(|message| message.contains("exceeded quota")),
        "the starting event says why the task waits: {}",
        states[1]
    );
}

/// A launch the API server's connection failed under is tried again: the
/// failure says nothing about the task. Seen live as about one start in a
/// hundred failing for good with `kubernetes api: ServiceError: error
/// reading a body from connection`.
#[tokio::test]
async fn a_launch_the_api_server_dropped_is_retried() {
    let harness = Harness::new(None).await;
    let backend = QuotaBackend::dropping(2);
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(row.failure_message, None);
    assert_eq!(backend.attempts.load(Ordering::SeqCst), 3);
    let states = state_events(&harness, &created.id).await;
    let names: Vec<&str> = states
        .iter()
        .map(|data| data["state"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(names, vec!["admitted", "starting", "running", "succeeded"]);
    assert!(
        states[1]["message"]
            .as_str()
            .is_some_and(|message| message.contains(DROPPED_MESSAGE)),
        "the starting event says why the task waits: {}",
        states[1]
    );
}

/// A connection that keeps failing is an outage and not a blip: after three
/// more tries the task fails `start` and says what happened.
#[tokio::test]
async fn a_launch_the_api_server_keeps_dropping_fails_after_three_retries() {
    let harness = Harness::new(None).await;
    let backend = QuotaBackend::dropping(10);
    let deps = harness.deps_with_backend(Duration::from_secs(60), backend.clone());
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Start));
    assert!(
        row.failure_message
            .as_deref()
            .is_some_and(|message| message.contains(DROPPED_MESSAGE)),
        "{:?}",
        row.failure_message
    );
    assert_eq!(backend.attempts.load(Ordering::SeqCst), 4);
}

/// Each start outlasts the lease, with a second replica scanning for adoption.
/// Capacity retries must keep the claim and reuse exactly one minted grant set.
#[tokio::test]
async fn a_launch_retried_through_capacity_refusals_mints_one_grant_set() {
    let harness = Harness::new(None).await;
    let backend = QuotaBackend::slow(2, Duration::from_millis(1500));
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let (other, other_shutdown) =
        start_engine(harness.deps_with_backend(LEASE_TTL, backend.clone()));
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    other_shutdown.cancel();
    engine.await.expect("engine stops");
    other.await.expect("other engine stops");
    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(backend.attempts.load(Ordering::SeqCst), 3);
    assert_eq!(
        backend.cleanups.load(Ordering::SeqCst),
        1,
        "capacity retries reuse one launch"
    );

    let mut tx = harness.store.engine_tx().await.expect("tx");
    let minted: Vec<(String, i64)> =
        sqlx::query_as(
            "SELECT name, count(*) FROM grants_issued WHERE workload_id = $1 AND workload_kind = 'task' GROUP BY name",
        )
            .bind(created.id.as_str())
            .fetch_all(&mut *tx)
            .await
            .expect("grant rows");
    tx.commit().await.expect("commit");
    assert!(!minted.is_empty(), "the task was granted nothing");
    for (name, count) in minted {
        assert_eq!(count, 1, "grant {name} was minted {count} times");
    }
}

#[tokio::test]
async fn adopting_an_unlaunched_task_revokes_the_unreachable_grant_set() {
    let harness = Harness::new(None).await;
    let backend = QuotaBackend::slow(2, Duration::from_millis(1500));
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");
    let (first, first_shutdown) = start_engine(deps);
    harness
        .wait_for_state(&created.id, TaskState::Starting)
        .await;
    first_shutdown.cancel();
    first
        .await
        .expect("first engine stops during capacity backoff");
    let (second, second_shutdown) =
        start_engine(harness.deps_with_backend(LEASE_TTL, backend.clone()));
    tokio::time::timeout(Duration::from_secs(30), async {
        while backend.attempts.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("adopter starts the replacement launch");
    // The replacement backend is still starting, not terminal cleanup: the
    // old set must already be revoked and the new one must remain live.
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let sets: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT name, count(*) FILTER (WHERE revoked_at IS NULL), \
         count(*) FILTER (WHERE revoked_at IS NOT NULL) \
         FROM grants_issued WHERE workload_id = $1 AND workload_kind = 'task' GROUP BY name",
    )
    .bind(created.id.as_str())
    .fetch_all(&mut *tx)
    .await
    .expect("grant rows");
    tx.commit().await.expect("commit");
    assert!(!sets.is_empty());
    for (name, live, revoked) in sets {
        assert_eq!((live, revoked), (1, 1), "grant {name}");
    }
    assert_eq!(
        backend.cleanups.load(Ordering::SeqCst),
        2,
        "the adopter cleans before replacing grants"
    );
    assert_eq!(
        harness.terminal(&created.id).await.state,
        TaskState::Succeeded
    );
    second_shutdown.cancel();
    second.await.expect("second engine stops");
}

/// Regression (D8): a task the cluster never has room for fails `start` at
/// its deadline, with the quota rejection as its message.
#[tokio::test]
async fn a_launch_that_never_fits_fails_start_at_the_deadline() {
    let harness = Harness::new(None).await;
    let backend = QuotaBackend::new(u64::MAX);
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"x": 1})),
        )
        .await
        .expect("admitted");
    // The deadline moves only after a retry, so the launch cannot miss it.
    let (first, first_shutdown) = start_engine(deps.clone());
    let retried_by = tokio::time::Instant::now() + Duration::from_secs(30);
    while backend.attempts.load(Ordering::SeqCst) < 2 {
        assert!(
            tokio::time::Instant::now() < retried_by,
            "the launch was never retried"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    first_shutdown.cancel();
    first.await.expect("engine stops");
    set_deadline(&harness, &created.id, Duration::from_secs(10)).await;
    expire_lease(&harness, &created.id).await;
    let attempts = backend.attempts.load(Ordering::SeqCst);

    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Start));
    assert!(
        backend.attempts.load(Ordering::SeqCst) > attempts,
        "the adopted launch was tried until the deadline"
    );
    assert!(
        row.failure_message
            .as_deref()
            .is_some_and(|message| message.contains("exceeded quota")),
        "{:?}",
        row.failure_message
    );
    // Each engine minted one set for its retries, and both are revoked.
    assert_eq!(
        harness.keys.deleted(),
        vec!["key-1".to_owned(), "key-2".to_owned()]
    );
}

/// A backend whose starts wait for the test to release them.
struct HeldBackend {
    inner: Arc<RecordingBackend>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait]
impl Backend for HeldBackend {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.entered.notify_one();
        self.release.notified().await;
        self.inner.start(spec).await
    }
    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.inner.locate(handle).await
    }
    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.inner.finish(handle).await
    }
    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
        timeout: std::time::Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, argv, timeout).await
    }
    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await
    }
}

/// A deadline that passes while the task is still starting times it out as
/// soon as the instance is up, without running the agent and without a
/// cancel grace (§8.5); the instance is finished.
#[tokio::test]
async fn a_deadline_passing_while_starting_times_out_without_a_grace() {
    let harness = Harness::new(None).await;
    let inner = RecordingBackend::new();
    let held = Arc::new(HeldBackend {
        inner: inner.clone(),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let base = harness.deps_with_backend(Duration::from_secs(30), held.clone());
    let deps = replica_of(
        &base,
        &base.metrics,
        EngineConfig {
            cancel_grace: Duration::from_secs(20),
            ..base.cfg.clone()
        },
    );
    let admission = Admission::new(deps.clone());
    let request = harness.request(AGENT, json!({"sleepMs": 60_000}));
    let created = admission
        .create_task(&harness.principal(), &request)
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    tokio::time::timeout(Duration::from_secs(30), held.entered.notified())
        .await
        .expect("the backend is starting the instance");
    set_deadline(&harness, &created.id, Duration::ZERO).await;
    let began = tokio::time::Instant::now();
    held.release.notify_one();
    let row = harness.terminal(&created.id).await;
    let elapsed = began.elapsed();
    poll_count(|| inner.count("finish"), 1).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::TimedOut);
    assert_eq!(row.failure_reason, Some(FailureReason::Timeout));
    assert!(
        elapsed < Duration::from_secs(10),
        "no cancel grace before the agent ran: {elapsed:?}"
    );
    let states: Vec<Value> = state_events(&harness, &created.id)
        .await
        .into_iter()
        .map(|data| data["state"].clone())
        .collect();
    assert_eq!(
        states,
        vec![json!("admitted"), json!("starting"), json!("timed_out")]
    );
    assert_eq!(harness.keys.deleted(), vec!["key-1".to_owned()]);
}

/// Counts the task rows, or only those in `state`.
async fn count_tasks(harness: &Harness, state: Option<&str>) -> i64 {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM tasks WHERE $1::text IS NULL OR state = $1")
            .bind(state)
            .fetch_one(&mut *tx)
            .await
            .expect("count");
    let _ = tx.commit().await;
    count
}

/// Runs `requests` through one admission at once, released together by a barrier.
async fn admit_concurrently(
    harness: &Harness,
    requests: Vec<CreateTask>,
) -> Vec<Result<daimyo_engine::TaskView, Problem>> {
    let admission = Arc::new(harness.admission(Duration::from_secs(30)));
    let barrier = Arc::new(tokio::sync::Barrier::new(requests.len()));
    let handles: Vec<_> = requests
        .into_iter()
        .map(|request| {
            let admission = admission.clone();
            let barrier = barrier.clone();
            let principal = harness.principal();
            tokio::spawn(async move {
                barrier.wait().await;
                admission.create_task(&principal, &request).await
            })
        })
        .collect();
    let mut results = Vec::with_capacity(handles.len());
    for handle in handles {
        results.push(handle.await.expect("admission task"));
    }
    results
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_creates_with_one_key_make_exactly_one_task() {
    let harness = Harness::new(None).await;
    // Several rounds, each with a fresh key: one round can serialize by luck.
    for round in 1..=4 {
        let request = harness.request(AGENT, json!({"race": round}));
        let results = admit_concurrently(&harness, vec![request; 8]).await;
        let ids: std::collections::BTreeSet<TaskId> = results
            .into_iter()
            .map(|result| result.expect("every racer gets the task").id)
            .collect();
        assert_eq!(
            ids.len(),
            1,
            "round {round}: every racer returns one task: {ids:?}"
        );
        assert_eq!(count_tasks(&harness, None).await, round, "one key, one row");
    }
}

#[tokio::test]
async fn a_key_reused_for_another_target_or_body_is_idempotency_key_reused() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let principal = harness.principal();
    let request = harness.request(AGENT, json!({"n": 1}));
    let first = admission
        .create_task(&principal, &request)
        .await
        .expect("first");

    let mut other_agent = harness.request(STRICT_AGENT, json!({"n": 1}));
    other_agent.idempotency_key = request.idempotency_key.clone();
    let mut other_body = harness.request(AGENT, json!({"n": 2}));
    other_body.idempotency_key = request.idempotency_key.clone();
    let mut other_deadline = request.clone();
    other_deadline.deadline = Some(Duration::from_secs(60));
    for reused in [other_agent, other_body, other_deadline] {
        let problem = admission
            .create_task(&principal, &reused)
            .await
            .expect_err("a reused key on another request is refused");
        assert_eq!(problem.status(), 422);
        assert_eq!(
            problem.type_uri(),
            "https://daimyo.home.shdr.ch/errors/idempotency-key-reused"
        );
    }

    // The same request still replays the task it created.
    let replay = admission
        .create_task(&principal, &request)
        .await
        .expect("replay");
    assert_eq!(replay.id, first.id);

    // Another principal's key is its own: it never sees the first task.
    let stranger = Principal::User {
        org: harness.org.clone(),
        id: "stranger".to_owned(),
        groups: Vec::new(),
    };
    let theirs = admission
        .create_task(&stranger, &request)
        .await
        .expect("another principal's request");
    assert_ne!(theirs.id, first.id);
    assert_eq!(count_tasks(&harness, None).await, 2);
}

#[tokio::test]
async fn a_retry_after_a_quota_rejection_is_admitted_once_capacity_frees() {
    let harness = Harness::new(Some(1)).await;
    let admission = harness.admission(Duration::from_secs(30));
    let principal = harness.principal();
    let first = admission
        .create_task(&principal, &harness.request(AGENT, json!({"n": 1})))
        .await
        .expect("first admitted");

    let retried = harness.request(AGENT, json!({"n": 2}));
    let problem = admission
        .create_task(&principal, &retried)
        .await
        .expect_err("quota exceeded");
    assert_eq!(problem.kind, ProblemKind::QuotaExceeded);
    // Still full: the retry is rejected again, not answered with the old row.
    let problem = admission
        .create_task(&principal, &retried)
        .await
        .expect_err("still over quota");
    assert_eq!(problem.kind, ProblemKind::QuotaExceeded);

    admission
        .cancel(&principal, &first.id, None)
        .await
        .expect("cancel frees the slot");
    let admitted = admission
        .create_task(&principal, &retried)
        .await
        .expect("the retry is admitted once capacity frees");
    assert_eq!(admitted.state, TaskState::Admitted);
    let replay = admission
        .create_task(&principal, &retried)
        .await
        .expect("replay");
    assert_eq!(
        replay.id, admitted.id,
        "the admitted retry now owns the key"
    );
    assert_eq!(count_tasks(&harness, Some("rejected")).await, 2);
    assert_eq!(count_tasks(&harness, Some("admitted")).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn parallel_creates_never_exceed_the_org_quota() {
    let harness = Harness::new(Some(2)).await;
    let requests = (0..6)
        .map(|n| harness.request(AGENT, json!({"n": n})))
        .collect();
    let results = admit_concurrently(&harness, requests).await;

    let admitted = results.iter().filter(|result| result.is_ok()).count();
    for problem in results.iter().filter_map(|result| result.as_ref().err()) {
        assert_eq!(problem.kind, ProblemKind::QuotaExceeded, "{problem:?}");
    }
    assert_eq!(admitted, 2, "exactly the quota is admitted");
    assert_eq!(count_tasks(&harness, Some("admitted")).await, 2);
    assert_eq!(count_tasks(&harness, Some("rejected")).await, 4);
}

#[tokio::test]
async fn a_zero_deadline_is_invalid_input() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let mut request = harness.request(AGENT, json!({}));
    request.deadline = Some(Duration::ZERO);
    let problem = admission
        .create_task(&harness.principal(), &request)
        .await
        .expect_err("a zero deadline is refused");
    assert_eq!(problem.kind, ProblemKind::InvalidInput);
    assert_eq!(problem.status(), 422);
    assert_eq!(count_tasks(&harness, None).await, 0, "no row is created");
}

#[tokio::test]
async fn a_deadline_over_the_maximum_is_invalid_input() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let mut request = harness.request(AGENT, json!({}));
    request.deadline = Some(Duration::from_secs(9 * 3600));
    let problem = admission
        .create_task(&harness.principal(), &request)
        .await
        .expect_err("9h is over the 8h maximum");
    assert_eq!(problem.kind, ProblemKind::InvalidInput);
    assert!(
        problem.detail.as_deref().unwrap_or_default().contains("8h"),
        "{problem:?}"
    );
    assert_eq!(count_tasks(&harness, None).await, 0, "no row is created");

    // The maximum itself is admitted.
    let mut request = harness.request(AGENT, json!({}));
    request.deadline = Some(Duration::from_secs(8 * 3600));
    let task = admission
        .create_task(&harness.principal(), &request)
        .await
        .expect("8h is the maximum");
    // `created_at` is the database's transaction start, the deadline the
    // engine's clock a moment later: equal to 8h up to that gap.
    let gap = (task.deadline - task.created_at - chrono::Duration::hours(8)).abs();
    assert!(
        gap < chrono::Duration::minutes(1),
        "8h deadline, off by {gap}"
    );
}

#[tokio::test]
async fn a_task_for_an_agent_outside_the_path_project_is_not_found() {
    let harness = Harness::new(None).await;
    let mut request = harness.request(AGENT, json!({}));
    request.project = ProjectName::new("elsewhere").unwrap();
    let problem = harness
        .admission(Duration::from_secs(30))
        .create_task(&harness.principal(), &request)
        .await
        .expect_err("the agent is not in that project");
    assert_eq!(problem.kind, ProblemKind::NotFound, "{problem:?}");
    assert_eq!(problem.status(), 404);
    assert_eq!(count_tasks(&harness, None).await, 0, "no row is created");
}

#[tokio::test]
async fn an_unknown_agent_or_endpoint_is_not_found() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let unknown_agent = harness.request("ghost", json!({}));
    let mut unknown_endpoint = harness.request(AGENT, json!({}));
    unknown_endpoint.endpoint = Some("nowhere".to_owned());
    for request in [unknown_agent, unknown_endpoint] {
        let problem = admission
            .create_task(&harness.principal(), &request)
            .await
            .expect_err("nothing to resolve");
        assert_eq!(problem.kind, ProblemKind::NotFound, "{problem:?}");
        assert_eq!(problem.status(), 404);
    }
    assert_eq!(count_tasks(&harness, None).await, 0, "no row is created");
}

/// The agent whose tasks call: `caller.say` (itself) and `marrow.say`.
const CALLER: &str = "caller";

/// Seeds [`CALLER`] and returns engine dependencies whose authorizer admits
/// its calls (§7.4 rule 2).
async fn seed_caller(harness: &Harness) -> Arc<daimyo_engine::EngineDeps> {
    seed_caller_on(harness, harness.backend.clone() as Arc<dyn Backend>).await
}

/// Seeds the caller agent; the engine deps launch on `backend`.
async fn seed_caller_on(
    harness: &Harness,
    backend: Arc<dyn Backend>,
) -> Arc<daimyo_engine::EngineDeps> {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        CALLER,
        json!({"type": "object"}),
        vec![format!("{CALLER}.say"), format!("{AGENT}.say")],
    )
    .await;
    tx.commit().await.expect("seed caller");
    harness.deps_with_backend_and_authz(
        Duration::from_secs(30),
        backend,
        harness.permitting_task_invoke(),
    )
}

/// The workload principal of `task`, a [`CALLER`] task, as its calls present
/// it (§7.3).
fn caller_principal(harness: &Harness, task: &TaskId) -> Principal {
    Principal::Workload {
        trust: Default::default(),
        org: harness.org.clone(),
        project: harness.project.clone(),
        agent: AgentName::new(CALLER).unwrap(),
        workload: Workload::Task(task.clone()),
        revision: RevisionId::from_number(1).unwrap(),
        act: Some(Actor::new("user:shdrch", None)),
        swarm: None,
    }
}

/// Whether a cancel was requested on the task.
async fn cancel_flagged(harness: &Harness, task: &TaskId) -> bool {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let requested = tasks::cancel_requested(&mut tx, task)
        .await
        .expect("cancel_requested");
    let _ = tx.commit().await;
    requested
}

/// Asserts the task ended `canceled` because `parent` ended `state` (§7.3).
fn assert_canceled_by_parent(row: &TaskRow, parent: &TaskId, state: &str) {
    assert_eq!(row.state, TaskState::Canceled, "task {}", row.id);
    assert_eq!(row.failure_reason, Some(FailureReason::Canceled));
    assert_eq!(
        row.failure_message.as_deref(),
        Some(format!("parent task {parent} ended {state}").as_str()),
        "task {}",
        row.id
    );
}

/// Cancelling a task cancels the task it called and, through it, the
/// task that one called (§7.3, §8.5).
#[tokio::test]
async fn cancelling_a_task_cancels_its_calls_down_the_tree() {
    let harness = Harness::new(None).await;
    let deps = seed_caller(&harness).await;
    let admission = Admission::new(deps.clone());
    let sleep = json!({"sleepMs": 60_000});
    let parent = admission
        .create_task(
            &harness.principal(),
            &harness.request(CALLER, sleep.clone()),
        )
        .await
        .expect("parent admitted");
    let child = admission
        .create_task(
            &caller_principal(&harness, &parent.id),
            &harness.request(CALLER, sleep.clone()),
        )
        .await
        .expect("child admitted");
    let grandchild = admission
        .create_task(
            &caller_principal(&harness, &child.id),
            &harness.request(AGENT, sleep),
        )
        .await
        .expect("grandchild admitted");

    let (engine, shutdown) = start_engine(deps.clone());
    for task in [&parent.id, &child.id, &grandchild.id] {
        harness.wait_for_state(task, TaskState::Running).await;
    }
    admission
        .cancel(&harness.principal(), &parent.id, None)
        .await
        .expect("cancel");

    let parent_row = harness.terminal(&parent.id).await;
    let child_row = harness.terminal(&child.id).await;
    let grandchild_row = harness.terminal(&grandchild.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(parent_row.state, TaskState::Canceled);
    assert_eq!(
        parent_row.failure_message,
        Some(format!("canceled by {}", harness.principal().sub())),
        "a caller's own cancel names its principal"
    );
    assert_canceled_by_parent(&child_row, &parent.id, "canceled");
    assert_canceled_by_parent(&grandchild_row, &child.id, "canceled");
}

/// A task that runs past its deadline cancels its calls on the way to
/// `timed_out` (§7.3, §8.5).
#[tokio::test]
async fn a_task_timing_out_cancels_its_calls() {
    let harness = Harness::new(None).await;
    let deps = seed_caller(&harness).await;
    let admission = Admission::new(deps.clone());
    let mut request = harness.request(CALLER, json!({"sleepMs": 60_000}));
    request.deadline = Some(Duration::from_secs(3));
    let parent = admission
        .create_task(&harness.principal(), &request)
        .await
        .expect("parent admitted");
    let child = admission
        .create_task(
            &caller_principal(&harness, &parent.id),
            &harness.request(AGENT, json!({"sleepMs": 60_000})),
        )
        .await
        .expect("child admitted");

    let (engine, shutdown) = start_engine(deps.clone());
    let parent_row = harness.terminal(&parent.id).await;
    let child_row = harness.terminal(&child.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(parent_row.state, TaskState::TimedOut);
    assert_canceled_by_parent(&child_row, &parent.id, "timed_out");
}

/// A call that already finished keeps its outcome when its caller is
/// cancelled (§7.3).
#[tokio::test]
async fn cancelling_a_task_leaves_its_finished_calls_alone() {
    let harness = Harness::new(None).await;
    let deps = seed_caller(&harness).await;
    let admission = Admission::new(deps.clone());
    let parent = admission
        .create_task(
            &harness.principal(),
            &harness.request(CALLER, json!({"sleepMs": 60_000})),
        )
        .await
        .expect("parent admitted");
    let done = admission
        .create_task(
            &caller_principal(&harness, &parent.id),
            &harness.request(AGENT, json!({})),
        )
        .await
        .expect("call admitted");

    let (engine, shutdown) = start_engine(deps.clone());
    let done_row = harness.terminal(&done.id).await;
    assert_eq!(done_row.state, TaskState::Succeeded);
    harness.wait_for_state(&parent.id, TaskState::Running).await;
    admission
        .cancel(&harness.principal(), &parent.id, None)
        .await
        .expect("cancel");
    assert_eq!(
        harness.terminal(&parent.id).await.state,
        TaskState::Canceled
    );
    shutdown.cancel();
    engine.await.expect("engine stops");

    let row = harness.row(&done.id).await;
    assert_eq!(
        row.state,
        TaskState::Succeeded,
        "the finished call is untouched"
    );
    assert_eq!(row.failure_reason, None);
    assert_eq!(row.failure_message, None);
    assert_eq!(row.ended_at, done_row.ended_at);
    assert!(!cancel_flagged(&harness, &done.id).await);
}

/// A task the caller's event triggered is not a call: cancelling the caller
/// leaves it running (§7.3).
#[tokio::test]
async fn cancelling_a_task_leaves_tasks_its_events_triggered_alone() {
    let harness = Harness::new(None).await;
    let deps = seed_caller(&harness).await;
    let admission = Admission::new(deps.clone());
    let sleep = json!({"sleepMs": 60_000});
    let parent = admission
        .create_task(
            &harness.principal(),
            &harness.request(CALLER, sleep.clone()),
        )
        .await
        .expect("parent admitted");
    // A trigger on the parent's state event starts the task as the
    // trigger's service principal (§12.3).
    let trigger = Principal::Service {
        org: harness.org.clone(),
        id: format!("trigger:daimyo.{ORG}.tasks.{}.state", parent.id),
    };
    let mut request = harness.request(AGENT, sleep);
    request.trigger = TriggerInfo::new(TriggerKind::Trigger, trigger.sub());
    let triggered = admission
        .create_task(&trigger, &request)
        .await
        .expect("triggered task admitted");

    let (engine, shutdown) = start_engine(deps.clone());
    for task in [&parent.id, &triggered.id] {
        harness.wait_for_state(task, TaskState::Running).await;
    }
    admission
        .cancel(&harness.principal(), &parent.id, None)
        .await
        .expect("cancel");
    assert_eq!(
        harness.terminal(&parent.id).await.state,
        TaskState::Canceled
    );
    // The cascade commits with the parent's transitions, so the flag is
    // final by now; a few cancel polls later the task still runs.
    assert!(!cancel_flagged(&harness, &triggered.id).await);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(harness.row(&triggered.id).await.state, TaskState::Running);
    shutdown.cancel();
    engine.await.expect("engine stops");
}

/// Points the harness org's bucket at the `daimyo-dev` bucket the dev stack
/// creates, so a test can put and presign real objects (§11c.2).
async fn point_org_at_dev_bucket(harness: &Harness) {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let row = daimyo_store::orgs::get(&mut tx, ORG)
        .await
        .expect("org row")
        .expect("org seeded");
    let mut spec = row.spec.clone();
    spec["storage"] = json!({"bucket": "daimyo-dev"});
    daimyo_store::orgs::upsert(&mut tx, ORG, &spec, 2)
        .await
        .expect("bucket set");
    tx.commit().await.expect("bucket set");
}

/// The dev S3 client for the `daimyo-dev` bucket.
fn dev_store() -> Arc<dyn object_store::ObjectStore> {
    daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env())
        .for_bucket("daimyo-dev")
        .expect("bucket")
}

fn dev_archive() -> Arc<daimyo_archive::TaskArchive> {
    Arc::new(daimyo_archive::TaskArchive::new(
        daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env()),
    ))
}

/// Uploads `bytes` to `key` and registers a row owned by `owner`.
async fn upload_as(harness: &Harness, key: &str, owner: &str, bytes: &'static [u8]) {
    dev_store()
        .put(
            &object_store::path::Path::from(key),
            bytes::Bytes::from_static(bytes).into(),
        )
        .await
        .expect("object written");
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let inserted = daimyo_store::files::insert(
        &mut tx,
        ORG,
        &daimyo_store::files::NewFile {
            key: key.to_owned(),
            owner: owner.to_owned(),
            project: None,
            content_type: Some("text/plain".to_owned()),
            expires_at: None,
        },
    )
    .await
    .expect("row inserted");
    assert!(inserted, "the key is new");
    tx.commit().await.expect("committed");
}

/// Uploads `bytes` to `key` and registers the row the caller owns, so the
/// Cedar owner rule lets them read it (§11c.2).
async fn upload_owned(harness: &Harness, key: &str, bytes: &'static [u8]) {
    upload_as(harness, key, "shdrch", bytes).await;
}

/// A task started with file inputs carries them, presigned, into its launch
/// spec, so the pod's `fetch-inputs` init container copies them into
/// `/workspace/inputs` before the agent starts (§11c.2).
#[tokio::test]
async fn a_task_file_inputs_reach_the_launch_spec() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;

    let key = format!("users/shdrch/{}", ulid::Ulid::generate());
    upload_owned(&harness, &key, b"hello inputs").await;

    let backend = GrantsCaptor::new();
    let deps = harness.deps_with_options(
        Duration::from_secs(30),
        backend.clone(),
        Some(dev_archive()),
    );
    let admission = Admission::new(deps.clone());
    let mut request = harness.request(AGENT, json!({"opportunity": "0550"}));
    request.files = vec![daimyo_types::files::FileInput {
        key: Some(key.clone()),
        prefix: None,
        path: "notes/n.txt".to_owned(),
        ..Default::default()
    }];
    let created = admission
        .create_task(&harness.principal(), &request)
        .await
        .expect("admitted");

    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    assert_eq!(row.state, TaskState::Succeeded);

    // The archive names the task's inputs (§15.1). Polled before the shutdown:
    // the archive is a settle step written after the terminal transition.
    let prefix = format!(
        "tasks/{PROJECT}/{AGENT}/{}/{}/{}",
        row.created_at.format("%Y"),
        row.created_at.format("%m"),
        created.id
    );
    let archived = poll_object(&dev_store(), &format!("{prefix}/task.json")).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    let archived: Value = serde_json::from_slice(&archived).expect("task.json is JSON");
    assert_eq!(
        archived["files"],
        json!([{ "key": key, "path": "notes/n.txt" }]),
        "task.json names the inputs"
    );

    // The launch spec carried one presigned GET landing at the asked path.
    let files = backend
        .files()
        .expect("the launch spec carried the file inputs");
    let parsed: Value = serde_json::from_str(&files).expect("a JSON list");
    let entry = &parsed[0];
    assert_eq!(entry["path"], json!("notes/n.txt"));
    let url = entry["url"].as_str().expect("a presigned url");
    assert!(url.contains(&key), "the url names the object: {url}");
    assert!(
        url.contains("X-Amz-Signature") || url.contains("Signature"),
        "the url is presigned: {url}"
    );

    // The row names the inputs, so an adopting replica presigns the same
    // objects and task.json can name them (§15.1).
    assert_eq!(
        row.files,
        json!([{ "key": key, "path": "notes/n.txt" }]),
        "the task row records its inputs"
    );
}

/// A file input the caller may not read, or that does not exist, fails
/// admission and starts no pod (§11c.2).
#[tokio::test]
async fn unreadable_and_missing_file_inputs_fail_admission() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;
    let admission = Admission::new(harness.deps_with_archive(Duration::from_secs(30)));
    let principal = harness.principal();
    let input = || daimyo_types::files::FileInput {
        key: Some("users/shdrch/n.txt".to_owned()),
        prefix: None,
        path: "n.txt".to_owned(),
        ..Default::default()
    };

    // Past the §17 entry cap.
    let mut request = harness.request(AGENT, json!({"opportunity": "0550"}));
    request.files = vec![input(); daimyo_types::files::MAX_FILE_INPUTS + 1];
    let problem = admission
        .create_task(&principal, &request)
        .await
        .expect_err("refused");
    assert_eq!(problem.kind, ProblemKind::InvalidInput);

    // A path that escapes /workspace/inputs.
    let mut request = harness.request(AGENT, json!({"opportunity": "0550"}));
    request.files = vec![daimyo_types::files::FileInput {
        path: "../escape.txt".to_owned(),
        ..input()
    }];
    let problem = admission
        .create_task(&principal, &request)
        .await
        .expect_err("refused");
    assert_eq!(problem.kind, ProblemKind::InvalidInput);

    // Somebody else's key: no row the caller owns, so Cedar denies the read.
    let mut request = harness.request(AGENT, json!({"opportunity": "0550"}));
    request.files = vec![daimyo_types::files::FileInput {
        key: Some(format!("users/someone-else/{}", ulid::Ulid::generate())),
        ..input()
    }];
    let problem = admission
        .create_task(&principal, &request)
        .await
        .expect_err("refused");
    assert_eq!(problem.kind, ProblemKind::PolicyDenied);

    // A registered row whose object was never uploaded: not-found.
    let missing = format!("users/shdrch/{}", ulid::Ulid::generate());
    let mut tx = harness.store.engine_tx().await.expect("tx");
    daimyo_store::files::insert(
        &mut tx,
        ORG,
        &daimyo_store::files::NewFile {
            key: missing.clone(),
            owner: "user:shdrch".to_owned(),
            project: None,
            content_type: None,
            expires_at: None,
        },
    )
    .await
    .expect("row inserted");
    tx.commit().await.expect("committed");
    let mut request = harness.request(AGENT, json!({"opportunity": "0550"}));
    request.files = vec![daimyo_types::files::FileInput {
        key: Some(missing),
        ..input()
    }];
    let problem = admission
        .create_task(&principal, &request)
        .await
        .expect_err("refused");
    assert_eq!(problem.kind, ProblemKind::NotFound);

    // None of them created a task or started a pod.
    assert_eq!(count_tasks(&harness, None).await, 0);
    assert_eq!(harness.backend.count("start"), 0);
}

/// A readable object the caller owns is admitted, and an empty input list
/// presigns nothing (§11c.2).
#[tokio::test]
async fn presign_inputs_signs_owned_keys_and_skips_an_empty_list() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;
    let key = format!("users/shdrch/{}", ulid::Ulid::generate());
    upload_owned(&harness, &key, b"presign me").await;
    let deps = harness.deps_with_archive(Duration::from_secs(30));

    let none = daimyo_engine::files::presign_inputs(&deps, &harness.org, &json!([]))
        .await
        .expect("an empty list presigns nothing");
    assert_eq!(none, None);

    let some = daimyo_engine::files::presign_inputs(
        &deps,
        &harness.org,
        &json!([{ "key": key, "path": "n.txt" }]),
    )
    .await
    .expect("presigned")
    .expect("one entry");
    let parsed: Value = serde_json::from_str(&some).expect("a JSON list");
    assert_eq!(parsed[0]["path"], json!("n.txt"));
    assert!(
        parsed[0]["url"].as_str().expect("a url").contains(&key),
        "{parsed}"
    );

    // Admission accepts it too, and records it on the row.
    let admission = Admission::new(deps.clone());
    let mut request = harness.request(AGENT, json!({"opportunity": "0550"}));
    request.files = vec![daimyo_types::files::FileInput {
        key: Some(key.clone()),
        prefix: None,
        path: "n.txt".to_owned(),
        ..Default::default()
    }];
    let created = admission
        .create_task(&harness.principal(), &request)
        .await
        .expect("admitted");
    let row = harness.row(&created.id).await;
    assert_eq!(row.files, json!([{ "key": key, "path": "n.txt" }]));
}

/// Regression: a presigned download reported `expiresAt` as the response time,
/// so a client saw the URL as expired the moment it was issued. The reported
/// expiry must be the URL's own ten-minute lifetime.
#[tokio::test]
async fn a_presigned_download_reports_when_its_url_stops_working() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;
    let key = format!("users/shdrch/{}", ulid::Ulid::generate());
    upload_owned(&harness, &key, b"expires").await;
    let deps = harness.deps_with_archive(Duration::from_secs(30));

    let before = chrono::Utc::now();
    let download =
        daimyo_engine::files::presign_download(&deps, &harness.principal(), &harness.org, &key)
            .await
            .expect("presigned");
    let after = chrono::Utc::now();

    assert!(
        download.url.as_str().contains("X-Amz-Expires=600"),
        "{}",
        download.url
    );
    let ttl = chrono::Duration::minutes(10);
    assert!(
        download.expires_at >= before + ttl && download.expires_at <= after + ttl,
        "expires_at {} is not ten minutes after signing",
        download.expires_at
    );
}

/// A `job` request as the workflow engine sends it for a script run (§11.5).
fn runner_request(harness: &Harness, project: &str) -> CreateTask {
    let mut req = harness.request(
        "workflow-runner",
        json!({
            "workflowRunId": "01JRUN",
            "language": "typescript",
            "source": "await agent('siege/echo', {})",
            "phases": null,
            "concurrency": 16,
            "input": {},
            "seed": "01JRUN",
            "startedAt": "2026-10-10T00:00:00Z"
        }),
    );
    req.operation = OperationName::new("job").unwrap();
    req.project = ProjectName::new(project).unwrap();
    req
}

/// Engine dependencies whose server configures `runner_image` (§11.5).
fn deps_with_runner_image(
    harness: &Harness,
    runner_image: Option<String>,
) -> Arc<daimyo_engine::EngineDeps> {
    let plain = harness.deps(Duration::from_secs(30));
    Arc::new(daimyo_engine::EngineDeps {
        store: plain.store.share(),
        live: plain.live.clone(),
        backend: plain.backend.clone(),
        broker: plain.broker.clone(),
        archive: None,
        metrics: daimyo_engine::Metrics::new(),
        a2a_http: reqwest::Client::new(),
        authz: plain.authz.clone(),
        cfg: EngineConfig {
            runner_image,
            ..plain.cfg.clone()
        },
        sandbox: None,
        workflow: None,
        search: plain.search.clone(),
    })
}

#[tokio::test]
async fn a_script_runner_resolves_in_any_project_without_an_agent_object() {
    let harness = Harness::new(None).await;
    let image = format!(
        "registry.example/daimyo-harness-workflow-runner@sha256:{}",
        "c".repeat(64)
    );
    let admission = Admission::new(deps_with_runner_image(&harness, Some(image)));
    for project in [PROJECT, "other"] {
        let view = admission
            .create_task(&harness.principal(), &runner_request(&harness, project))
            .await
            .expect("the runner is admitted");
        assert_eq!(view.agent.as_str(), "workflow-runner");
        assert_eq!(view.revision.as_str(), "r-1");
    }
}

#[tokio::test]
async fn a_script_runner_without_a_configured_image_is_refused() {
    let harness = Harness::new(None).await;
    let admission = Admission::new(deps_with_runner_image(&harness, None));
    let problem = admission
        .create_task(&harness.principal(), &runner_request(&harness, PROJECT))
        .await
        .expect_err("no image, no runner");
    assert_eq!(problem.kind, ProblemKind::RevisionNotReady);
    assert_eq!(
        problem.detail.as_deref(),
        Some("the workflow-runner image is not configured")
    );
}

#[tokio::test]
async fn org_tool_policy_changes_rewrite_only_its_running_tasks() {
    let harness = Harness::new(None).await;
    let beta = OrgName::new("beta").unwrap();
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let mut spec = daimyo_store::orgs::get(&mut tx, ORG)
        .await
        .unwrap()
        .unwrap()
        .spec;
    daimyo_store::orgs::upsert(&mut tx, beta.as_str(), &spec, 1)
        .await
        .unwrap();
    seed_agent(
        &mut tx,
        &beta,
        &harness.project,
        AGENT,
        json!({"type": "object", "required": ["echo"]}),
        Vec::new(),
    )
    .await;
    tx.commit().await.unwrap();
    let deps = harness.deps(LEASE_TTL);
    let admission = Admission::new(deps.clone());
    let task = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"sleepMs": 60000})),
        )
        .await
        .unwrap();
    let mut other_request = harness.request(AGENT, json!({"sleepMs": 60000}));
    other_request.org = beta.clone();
    let other = admission
        .create_task(
            &Principal::User {
                org: beta,
                id: "shdrch".to_owned(),
                groups: Vec::new(),
            },
            &other_request,
        )
        .await
        .unwrap();
    let (engine, shutdown) = start_engine(deps);
    harness.wait_for_state(&task.id, TaskState::Running).await;
    harness.wait_for_state(&other.id, TaskState::Running).await;
    let before = harness.backend.inner.grants(task.id.as_str()).unwrap();
    assert!(before.tool_policies.is_none());
    let other_before =
        serde_json::to_value(harness.backend.inner.grants(other.id.as_str()).unwrap()).unwrap();

    for (index, entries) in [
        json!([{"name": "*", "policy": "deny"}]),
        json!([{"name": "*", "policy": "allow"}]),
        json!([]),
    ]
    .into_iter()
    .enumerate()
    {
        spec["toolPolicies"] = entries.clone();
        let mut tx = harness.store.engine_tx().await.unwrap();
        daimyo_store::orgs::upsert(&mut tx, ORG, &spec, index as i64 + 2)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let rewritten = harness.backend.replacements.lock().last().cloned();
                if let Some(file) = rewritten {
                    let actual = file
                        .tool_policies
                        .as_ref()
                        .map(|policies| serde_json::to_value(&policies.org).unwrap())
                        .unwrap_or_else(|| json!([]));
                    if actual == entries && harness.backend.replacements.lock().len() > index {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("org policy reached the running task");
        assert_eq!(
            serde_json::to_value(harness.backend.inner.grants(other.id.as_str()).unwrap()).unwrap(),
            other_before
        );
    }
    let replacements = harness.backend.replacements.lock().clone();
    assert_eq!(
        replacements.len(),
        3,
        "unchanged policies do not rewrite grants"
    );
    for mut file in replacements {
        assert_eq!(file.workload, Workload::Task(task.id.clone()));
        file.tool_policies = before.tool_policies.clone();
        assert_eq!(
            serde_json::to_value(file).unwrap(),
            serde_json::to_value(&before).unwrap(),
            "credentials and sinks are preserved"
        );
    }
    shutdown.cancel();
    engine.await.expect("engine stops");
}

#[tokio::test]
async fn one_malformed_agent_event_does_not_lose_the_task() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Malformed).await);
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "malformed"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(row.result, Some(json!({"echo": {"mode": "malformed"}})));
    assert_eq!(
        backend.count("locate"),
        0,
        "a malformed event does not reattach"
    );
    assert!(
        !harness.progress(&created.id).await.is_empty(),
        "valid events after the malformed event are relayed"
    );
}

/// A stream that ends inside an event is a transport failure (§8.5): with
/// the pod gone, the supervisor treats it as severed, finds the instance
/// missing, and the task ends `lost` instead of hanging or spinning on
/// skipped malformed events.
#[tokio::test]
async fn a_stream_ending_inside_an_event_with_the_pod_gone_ends_lost() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Truncated).await);
    backend.vanish();
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "truncated"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.failure_reason, Some(FailureReason::Lost));
    assert!(
        backend.count("locate") >= 1,
        "a transport failure checks whether the instance is still there"
    );
}

/// The same transport failure with the instance still alive reopens the
/// recorded task instead of ending it (§8.5). This agent truncates every
/// stream and stores no progress, so the task ends when its deadline passes
/// during the sever backoff, not on the second severing. The deadline moves
/// only once a supervisor waits out a severing of the recorded instance.
#[tokio::test]
async fn a_live_stream_that_keeps_breaking_waits_out_its_deadline() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Truncated).await);
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let request = harness.request(AGENT, json!({"mode": "truncated"}));
    let created = Admission::new(deps.clone())
        .create_task(&harness.principal(), &request)
        .await
        .expect("admitted");
    // The first supervisor never leaves its first backoff.
    let severed = Arc::new(tokio::sync::Notify::new());
    let entered = severed.clone();
    let first_shutdown = CancellationToken::new();
    let first = tokio::spawn(
        Engine::new(deps.clone())
            .with_reattach_timer_for_test(move |_| {
                entered.notify_one();
                std::future::pending()
            })
            .run(first_shutdown.clone()),
    );
    tokio::time::timeout(Duration::from_secs(30), severed.notified())
        .await
        .expect("a severed stream waits out a backoff");
    assert!(harness.row(&created.id).await.backend_handle.is_some());
    assert!(
        backend.count("locate") >= 1,
        "a live instance is checked before the stream is reopened"
    );
    first_shutdown.cancel();
    first.await.expect("engine stops");
    set_deadline(&harness, &created.id, Duration::from_secs(3)).await;

    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::TimedOut);
    assert_eq!(row.failure_reason, Some(FailureReason::Timeout));
}

/// Preparing a launch for longer than the lease keeps the claim, so no second
/// supervisor launches the task too (§8.5).
#[tokio::test]
async fn a_launch_prepared_for_longer_than_the_lease_starts_once() {
    let harness = Harness::new(None).await;
    let mut backend = ScriptedBackend::new(Mode::Echo).await;
    backend.discard_takes = LEASE_TTL * 3;
    let backend = Arc::new(backend);
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            // The severings keep the first launch busy past a second one.
            &harness.request(
                AGENT,
                json!({
                    "mode": "flap",
                    "sever": 3,
                    "nonce": ulid::Ulid::generate().to_string(),
                }),
            ),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(backend.count("start"), 1, "the task was launched once");
}

/// Three transport failures with the instance alive reopen the recorded task
/// and the task finishes (§8.5). Each agent event is stored once: the replay
/// on every resubscribe is skipped. A fresh `message/stream` would re-arm the
/// sever count and never reach the verdict, so finishing is the reopen.
#[tokio::test]
async fn a_live_stream_severed_three_times_finishes_with_each_event_once() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Echo).await);
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let nonce = ulid::Ulid::generate().to_string();
    let input = json!({"mode": "flap", "sever": 3, "nonce": nonce});
    let created = Admission::new(deps.clone())
        .create_task(&harness.principal(), &harness.request(AGENT, input.clone()))
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(row.result, Some(json!({"echo": input})));
    let progress = harness.progress(&created.id).await;
    assert_eq!(
        progress.len(),
        1,
        "the replay of each reopen is stored once"
    );
    assert_eq!(progress[0]["text"], json!("working"));
    assert_eq!(
        backend.count("start"),
        1,
        "the agent was not launched again"
    );
    assert!(
        backend.count("locate") >= 3,
        "each severing located the live instance, got {}",
        backend.count("locate")
    );
}

/// A severing whose instance is gone ends the task `lost` (§8.5).
#[tokio::test]
async fn a_severed_stream_with_the_instance_gone_ends_lost() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Echo).await);
    backend.vanish();
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let nonce = ulid::Ulid::generate().to_string();
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "flap", "sever": 3, "nonce": nonce})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.failure_reason, Some(FailureReason::Lost));
    assert!(backend.count("locate") >= 1, "the loss checks the instance");
    assert_eq!(
        backend.count("start"),
        1,
        "a gone instance is not relaunched"
    );
}

/// Severing with no progress while the instance stays alive ends the task once
/// the unresponsive bound is reached (§8.5), and not on the second break.
#[tokio::test]
async fn a_live_stream_that_never_makes_progress_ends_after_the_bound() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Echo).await);
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let nonce = ulid::Ulid::generate().to_string();
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(
                AGENT,
                json!({"mode": "flap", "sever": u32::MAX, "nonce": nonce}),
            ),
        )
        .await
        .expect("admitted");
    let (engine, shutdown, mut next_wait) = start_engine_with_controlled_reattach(deps);

    for attempt in 1..=25_u32 {
        let (wait, release) = tokio::time::timeout(Duration::from_secs(30), next_wait.recv())
            .await
            .expect("reattach wait starts")
            .expect("reattach timer remains open");
        let expected = Duration::from_millis(500)
            .saturating_mul(1_u32 << (attempt - 1).min(16))
            .min(Duration::from_secs(30));
        assert_eq!(wait, expected, "backoff before reattach {attempt}");
        release.send(()).expect("supervisor is waiting");
    }
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.failure_reason, Some(FailureReason::Lost));
    assert!(
        harness.progress(&created.id).await.is_empty(),
        "no progress arrived between the severings"
    );
    assert_eq!(backend.count("start"), 1, "the agent is not relaunched");
    assert!(
        backend.count("locate") >= 26,
        "every severing located the live instance, got {}",
        backend.count("locate")
    );
}

/// Admits a task whose agent severs every stream.
async fn admit_severing_task(harness: &Harness, admission: &Admission) -> TaskId {
    let request = harness.request(
        AGENT,
        json!({
            "mode": "flap",
            "sever": u32::MAX,
            "nonce": ulid::Ulid::generate().to_string(),
        }),
    );
    admission
        .create_task(&harness.principal(), &request)
        .await
        .expect("admitted")
        .id
}

/// Waits for the supervisor's first backoff and returns what releases it.
async fn first_reattach_wait(waits: &mut ReattachWaits) -> tokio::sync::oneshot::Sender<()> {
    let (wait, release) = tokio::time::timeout(Duration::from_secs(30), waits.recv())
        .await
        .expect("reattach wait starts")
        .expect("reattach timer remains open");
    assert_eq!(wait, Duration::from_millis(500));
    release
}

#[tokio::test]
async fn cancel_interrupts_a_severed_stream_backoff() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Echo).await);
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let admission = Admission::new(deps.clone());
    let task = admit_severing_task(&harness, &admission).await;
    let (engine, shutdown, mut waits) = start_engine_with_controlled_reattach(deps);
    let release = first_reattach_wait(&mut waits).await;
    admission
        .cancel(&harness.principal(), &task, None)
        .await
        .expect("cancel");
    let row = harness.terminal(&task).await;
    assert_eq!(row.state, TaskState::Canceled);
    assert_eq!(row.failure_reason, Some(FailureReason::Canceled));
    assert_eq!(backend.count("start"), 1);
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert!(
        release.send(()).is_err(),
        "the wait was interrupted without release"
    );
}

/// The deadline moves only once a supervisor waits out a severing of the
/// recorded instance, so however long the launch takes, it cannot pass before.
#[tokio::test]
async fn deadline_interrupts_a_severed_stream_backoff() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Echo).await);
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let task = admit_severing_task(&harness, &Admission::new(deps.clone())).await;
    let (first, first_shutdown, mut first_waits) =
        start_engine_with_controlled_reattach(deps.clone());
    let _held = first_reattach_wait(&mut first_waits).await;
    assert!(harness.row(&task).await.backend_handle.is_some());
    first_shutdown.cancel();
    first.await.expect("engine stops");
    set_deadline(&harness, &task, Duration::from_secs(10)).await;

    let (engine, shutdown, mut waits) = start_engine_with_controlled_reattach(deps);
    let release = first_reattach_wait(&mut waits).await;
    let row = harness.terminal(&task).await;
    assert_eq!(row.state, TaskState::TimedOut);
    assert_eq!(row.failure_reason, Some(FailureReason::Timeout));
    assert_eq!(backend.count("start"), 1);
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert!(
        release.send(()).is_err(),
        "the wait was interrupted without release"
    );
}

/// A stream that yields only malformed events is treated as severed after
/// the consecutive bound (§8.5), not skipped forever. This agent never
/// acknowledged the task, so the loss is a start failure: the task ends
/// instead of spinning on garbage.
#[tokio::test]
async fn a_stream_of_only_malformed_events_is_treated_as_severed() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ScriptedBackend::new(Mode::Garbage).await);
    backend.vanish();
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "garbage"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Start));
    // No A2A task id was ever recorded, so there is nothing to reattach:
    // the severed path ends the task without consulting `locate`.
    assert_eq!(backend.count("locate"), 0);
}

/// A mount of `store` in the harness's project, as the revision compiles it (§11c.3).
fn memory_mount(store: &str) -> daimyo_types::memory::MemoryMount {
    daimyo_types::memory::MemoryMount {
        store: store.to_owned(),
        access: daimyo_types::memory::MemoryAccess::Write,
        instructions: None,
        description: None,
        scope: None,
    }
}

/// Stores are created explicitly (SPEC-0004): mounting one that does not
/// exist fails the launch and creates nothing.
#[tokio::test]
async fn a_mount_of_a_store_nobody_created_fails_the_launch() {
    let harness = Harness::new(None).await;
    let deps = harness.deps_with_archive(Duration::from_secs(30));
    let error = daimyo_engine::memory::resolve_mounts(
        &deps,
        &harness.org,
        &harness.project,
        &[memory_mount("nobody-made-this")],
    )
    .await
    .expect_err("a store that does not exist is not mounted");
    assert!(error.contains("does not exist"), "{error}");
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let row = daimyo_store::memory::get_store(&mut tx, harness.org.as_str(), "nobody-made-this")
        .await
        .expect("read");
    assert!(row.is_none(), "mounting created the store");
}

#[tokio::test]
async fn a_mount_of_another_projects_store_fails_the_launch() {
    let harness = Harness::new(None).await;
    let deps = harness.deps_with_archive(Duration::from_secs(30));
    let mut tx = harness.store.engine_tx().await.expect("tx");
    daimyo_store::memory::insert_store(
        &mut tx,
        harness.org.as_str(),
        &daimyo_store::memory::NewStore {
            owner: String::new(),
            name: "board".to_owned(),
            project: "harbor".to_owned(),
            description: None,
            search: false,
            upkeep: serde_json::json!({}),
            created_by: "user:ada".to_owned(),
        },
    )
    .await
    .expect("the store row is written");
    tx.commit().await.expect("commit");
    let error = daimyo_engine::memory::resolve_mounts(
        &deps,
        &harness.org,
        &harness.project,
        &[memory_mount("board")],
    )
    .await
    .expect_err("a store of another project is not mounted");
    assert!(error.contains("harbor"), "{error}");
}

/// Regression (J-D7): a file the sweeper deletes audits its §15.2 resource and
/// the operation that deleted it.
#[tokio::test]
async fn a_swept_file_audits_its_resource_and_operation() {
    let harness = Harness::new(Some(10)).await;
    let deps = harness.deps(Duration::from_secs(30));
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let inserted = daimyo_store::files::insert(
        &mut tx,
        ORG,
        &daimyo_store::files::NewFile {
            key: "uploads/notes.txt".to_owned(),
            owner: "user:alice".to_owned(),
            project: None,
            content_type: None,
            expires_at: Some(chrono::Utc::now() - chrono::Duration::hours(1)),
        },
    )
    .await
    .expect("insert");
    assert!(inserted);
    tx.commit().await.expect("commit");
    let removed = daimyo_engine::files::sweep_expired(&deps, 10)
        .await
        .expect("sweep");
    assert_eq!(removed, 1);
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let rows: Vec<(String, serde_json::Value)> =
        sqlx::query_as("SELECT resource, detail FROM audit WHERE action = 'file::delete'")
            .fetch_all(&mut *tx)
            .await
            .expect("audit rows");
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].0, "orgs/seven30/files/uploads/notes.txt");
    assert_eq!(rows[0].1, json!({"op": "expiry"}));
}

/// Regression (D-A3): cancelling a parent settles the calls it left admitted at
/// once. No call launches, and none is granted a credential (§8.5).
#[tokio::test]
async fn cancelling_a_parent_settles_its_admitted_calls_without_launching() {
    let harness = Harness::new(None).await;
    let deps = seed_caller(&harness).await;
    let admission = Admission::new(deps.clone());
    let parent = admission
        .create_task(
            &harness.principal(),
            &harness.request(CALLER, json!({"sleepMs": 60_000})),
        )
        .await
        .expect("parent admitted");
    let child = admission
        .create_task(
            &caller_principal(&harness, &parent.id),
            &harness.request(AGENT, json!({})),
        )
        .await
        .expect("child admitted");
    assert_eq!(child.state, TaskState::Admitted);

    // No engine runs: the call has no supervisor to launch it.
    admission
        .cancel(&harness.principal(), &parent.id, None)
        .await
        .expect("cancel");

    let row = harness.row(&child.id).await;
    assert_canceled_by_parent(&row, &parent.id, "canceled");
    assert_eq!(row.lease_owner, None);
    assert_eq!(harness.backend.count("start"), 0, "the call never launched");
    assert!(
        harness.keys.created().is_empty(),
        "no grants were minted for the call"
    );
    let states: Vec<Value> = state_events(&harness, &child.id)
        .await
        .into_iter()
        .map(|data| data["state"].clone())
        .collect();
    assert_eq!(states, vec![json!("admitted"), json!("canceled")]);
}

/// A backend whose launch of the `slow` agent's instance returns `delay` late,
/// as a pod does while it waits for readiness (§8.3). Everything else is the
/// recording backend.
struct SlowLaunch {
    inner: Arc<RecordingBackend>,
    slow: &'static str,
    delay: Duration,
}

#[async_trait]
impl Backend for SlowLaunch {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        let started = self.inner.start(spec).await;
        if spec.target.agent.as_str() == self.slow {
            tokio::time::sleep(self.delay).await;
        }
        started
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.inner.locate(handle).await
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.inner.finish(handle).await
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
        timeout: std::time::Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, argv, timeout).await
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await
    }
}

/// A backend whose task ends right after its instance came up: the renewal that
/// confirms the claim after the start succeeds, and the task is over by the
/// next one.
struct EndsOnceUp {
    inner: Arc<RecordingBackend>,
    db: String,
}

#[async_trait]
impl Backend for EndsOnceUp {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        let started = self.inner.start(spec).await;
        let mut owner = PgConnection::connect(&self.db).await.expect("connect");
        sqlx::raw_sql(
            "CREATE FUNCTION end_task() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
               UPDATE tasks SET state = 'canceled', failure_reason = 'canceled', \
                 ended_at = now(), lease_owner = NULL, lease_expires_at = NULL \
               WHERE id = NEW.id; \
               RETURN NULL; \
             END $$; \
             CREATE TRIGGER end_task AFTER UPDATE OF lease_expires_at ON tasks FOR EACH ROW \
               WHEN (NEW.lease_owner IS NOT NULL) EXECUTE FUNCTION end_task();",
        )
        .execute(&mut owner)
        .await
        .expect("end the task at its next renewal");
        started
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.inner.locate(handle).await
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.inner.finish(handle).await
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
        timeout: std::time::Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, argv, timeout).await
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await
    }
}

/// A task that ends between its start and the recording of its instance gets
/// no newer claim, so the supervisor that started the instance removes it.
#[tokio::test]
async fn a_task_that_ends_right_after_its_launch_leaves_no_instance() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(EndsOnceUp {
        inner: harness.backend.clone(),
        db: harness._db.url.clone(),
    });
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend);
    let created = Admission::new(deps.clone())
        .create_task(&harness.principal(), &harness.request(AGENT, json!({})))
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    harness
        .wait_for_state(&created.id, TaskState::Canceled)
        .await;
    poll_count(|| harness.backend.count("finish"), 1).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    let row = harness.row(&created.id).await;
    assert_eq!(row.backend_handle, None, "the instance was never recorded");
    assert_eq!(harness.backend.count("start"), 1);
}

/// A backend whose task has its grants withdrawn once its instance started, and
/// is claimed by another replica while that instance is removed.
struct ClaimedWhileFenced {
    inner: Arc<RecordingBackend>,
    db: String,
}

impl ClaimedWhileFenced {
    async fn sql(&self, statement: &'static str) {
        let mut owner = PgConnection::connect(&self.db).await.expect("connect");
        sqlx::raw_sql(statement)
            .execute(&mut owner)
            .await
            .expect("take over");
    }
}

#[async_trait]
impl Backend for ClaimedWhileFenced {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        let started = self.inner.start(spec).await;
        self.sql(
            "UPDATE tasks SET grant_revoked_epoch = grant_epoch, \
             grant_drain_state = 'revoking', grant_revoked_at = now()",
        )
        .await;
        started
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.inner.locate(handle).await
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.sql(
            "UPDATE tasks SET lease_owner = 'replica-b#newer', \
             lease_expires_at = now() + interval '1 hour'",
        )
        .await;
        self.inner.finish(handle).await
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
        timeout: std::time::Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, argv, timeout).await
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await
    }
}

/// A supervisor that removed its own instance does not call the grants drained
/// once the task is another claim's, whose instance may still hold them: the
/// reconciler goes on fencing only while the task says `revoking`.
#[tokio::test]
async fn a_task_claimed_again_while_fenced_stays_revoking() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(ClaimedWhileFenced {
        inner: harness.backend.clone(),
        db: harness._db.url.clone(),
    });
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend);
    let created = Admission::new(deps.clone())
        .create_task(&harness.principal(), &harness.request(AGENT, json!({})))
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    poll_count(|| harness.backend.count("finish"), 1).await;
    // The old supervisor writes, or does not, before its engine stops.
    tokio::time::sleep(Duration::from_secs(1)).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    let mut conn = harness.store.engine_conn().await.expect("conn");
    let grants = daimyo_store::grant_state::get_task(&mut conn, &created.id)
        .await
        .expect("grant state")
        .expect("task exists");
    assert_eq!(
        grants.drain_state,
        daimyo_store::grant_state::GrantDrainState::Revoking
    );
    let row = harness.row(&created.id).await;
    assert_eq!(row.lease_owner.as_deref(), Some("replica-b#newer"));
    assert_eq!(row.state, TaskState::Admitted, "it is not ended either");
}

/// Regression (D-A3): a call whose instance is still starting when its parent
/// ends is canceled at once, not after the start returns. Its instance is
/// finished once the launch returns, and the call never runs (§8.5).
#[tokio::test]
async fn a_call_still_starting_when_its_parent_ends_is_canceled_at_once() {
    let harness = Harness::new(None).await;
    let backend = Arc::new(SlowLaunch {
        inner: harness.backend.clone(),
        slow: AGENT,
        delay: Duration::from_secs(3),
    });
    let deps = seed_caller_on(&harness, backend as Arc<dyn Backend>).await;
    let admission = Admission::new(deps.clone());
    let parent = admission
        .create_task(
            &harness.principal(),
            &harness.request(CALLER, json!({"sleepMs": 60_000})),
        )
        .await
        .expect("parent admitted");
    let child = admission
        .create_task(
            &caller_principal(&harness, &parent.id),
            &harness.request(AGENT, json!({})),
        )
        .await
        .expect("child admitted");

    let (engine, shutdown) = start_engine(deps.clone());
    harness.wait_for_state(&parent.id, TaskState::Running).await;
    // The call's launch has begun and is waiting for its instance.
    poll_count(|| harness.backend.count("start"), 2).await;

    let ending = tokio::time::Instant::now();
    admission
        .cancel(&harness.principal(), &parent.id, None)
        .await
        .expect("cancel");
    harness.wait_for_state(&child.id, TaskState::Canceled).await;
    let settled = ending.elapsed();
    assert!(
        settled < Duration::from_secs(2),
        "the call settled after {settled:?}, behind its launch"
    );
    let row = harness.row(&child.id).await;
    assert_canceled_by_parent(&row, &parent.id, "canceled");

    // The launch returns and its instance is finished; nothing else runs.
    poll_count(|| harness.backend.count("finish"), 2).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    let states: Vec<Value> = state_events(&harness, &child.id)
        .await
        .into_iter()
        .map(|data| data["state"].clone())
        .collect();
    assert_eq!(states, vec![json!("admitted"), json!("canceled")]);
}

/// A registration names a key the caller may write (§11c.2): its own
/// `users/<person>/`, and the default key lives there too. Another person's
/// prefix is refused by Cedar, and an engine-owned prefix is refused before
/// any decision (H2-02, H2-03, N-D1).
#[tokio::test]
async fn a_user_registers_only_under_its_own_person_prefix() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;
    let deps = harness.deps_with_archive(Duration::from_secs(30));
    let principal = harness.principal();
    let upload = |key: Option<String>| daimyo_engine::files::UploadRequest {
        key,
        project: None,
        content_type: None,
        expires_at: None,
        size_bytes: Some(4),
    };
    let u = ulid::Ulid::generate();
    let own = format!("users/shdrch/{u}-own.txt");
    let registered = daimyo_engine::files::presign_upload(
        &deps,
        &principal,
        &harness.org,
        upload(Some(own.clone())),
        None,
    )
    .await
    .expect("the caller's own prefix is granted");
    assert_eq!(registered.key, own);
    let default =
        daimyo_engine::files::presign_upload(&deps, &principal, &harness.org, upload(None), None)
            .await
            .expect("the default key is granted");
    assert!(
        default.key.starts_with("users/shdrch/") && default.key.len() > "users/shdrch/".len(),
        "the default key is under the caller's person prefix: {}",
        default.key
    );
    for key in [
        format!("users/someone-else/{u}.txt"),
        format!("users/shdrch2/{u}.txt"),
    ] {
        let problem = daimyo_engine::files::presign_upload(
            &deps,
            &principal,
            &harness.org,
            upload(Some(key.clone())),
            None,
        )
        .await
        .expect_err("another person's prefix is refused");
        assert_eq!(problem.kind, ProblemKind::PolicyDenied, "{key}");
    }
    for key in [
        format!("agents/marrow/home/{u}.txt"),
        format!("tasks/t-{u}/x.txt"),
        format!("sessions/s-{u}/x.txt"),
        format!("memory/n-{u}/x.md"),
        format!("datasets/d-{u}.jsonl"),
        "users/shdrch".to_owned(),
        "projects/".to_owned(),
    ] {
        let problem = daimyo_engine::files::presign_upload(
            &deps,
            &principal,
            &harness.org,
            upload(Some(key.clone())),
            None,
        )
        .await
        .expect_err("not a key the files API writes");
        assert_eq!(problem.kind, ProblemKind::InvalidInput, "{key}");
    }
}

/// A project key is writable only in a project that exists, and a declared
/// project must match the one the key names (§11c.2).
#[tokio::test]
async fn project_keys_need_an_existing_project_and_the_same_name() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    daimyo_store::projects::upsert(&mut tx, ORG, PROJECT, &json!({}), 1)
        .await
        .expect("the project exists");
    tx.commit().await.expect("committed");
    let deps = harness.deps_with_archive(Duration::from_secs(30));
    let principal = harness.principal();
    let upload = |key: String, project: Option<&str>| daimyo_engine::files::UploadRequest {
        key: Some(key),
        project: project.map(str::to_owned),
        content_type: None,
        expires_at: None,
        size_bytes: Some(4),
    };
    let u = ulid::Ulid::generate();
    let key = format!("projects/{PROJECT}/{u}/a.txt");
    daimyo_engine::files::presign_upload(
        &deps,
        &principal,
        &harness.org,
        upload(key.clone(), None),
        None,
    )
    .await
    .expect("a member writes its project");
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let row = daimyo_store::files::get(&mut tx, ORG, &key)
        .await
        .expect("query")
        .expect("row");
    assert_eq!(row.project.as_deref(), Some(PROJECT));
    drop(tx);
    let problem = daimyo_engine::files::presign_upload(
        &deps,
        &principal,
        &harness.org,
        upload(format!("projects/{PROJECT}/{u}/b.txt"), Some("elsewhere")),
        None,
    )
    .await
    .expect_err("the declared project must match the key");
    assert_eq!(problem.kind, ProblemKind::InvalidInput);
    let problem = daimyo_engine::files::presign_upload(
        &deps,
        &principal,
        &harness.org,
        upload(format!("projects/no-such-project-{u}/c.txt"), None),
        None,
    )
    .await
    .expect_err("a project must exist");
    assert_eq!(problem.kind, ProblemKind::InvalidInput);
}

/// Completion records the size the bucket holds, not the size the caller
/// claims, and refuses an upload that never arrived (§11c.2, N-D2).
#[tokio::test]
async fn completion_records_the_stored_size_and_refuses_what_never_arrived() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;
    let deps = harness.deps_with_archive(Duration::from_secs(30));
    let principal = harness.principal();
    let key = format!("users/shdrch/{}.txt", ulid::Ulid::generate());
    daimyo_engine::files::presign_upload(
        &deps,
        &principal,
        &harness.org,
        daimyo_engine::files::UploadRequest {
            key: Some(key.clone()),
            project: None,
            content_type: None,
            expires_at: None,
            size_bytes: Some(5),
        },
        None,
    )
    .await
    .expect("registered");
    let problem =
        daimyo_engine::files::complete_upload(&deps, &principal, &harness.org, &key, 5, None)
            .await
            .expect_err("nothing reached the bucket");
    assert_eq!(problem.kind, ProblemKind::Conflict);
    dev_store()
        .put(
            &object_store::path::Path::from(key.as_str()),
            bytes::Bytes::from_static(b"hello").into(),
        )
        .await
        .expect("object written");
    let problem =
        daimyo_engine::files::complete_upload(&deps, &principal, &harness.org, &key, 999, None)
            .await
            .expect_err("a claim that differs from the object is refused");
    assert_eq!(problem.kind, ProblemKind::InvalidInput);
    daimyo_engine::files::complete_upload(&deps, &principal, &harness.org, &key, 5, None)
        .await
        .expect("completed");
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let row = daimyo_store::files::get(&mut tx, ORG, &key)
        .await
        .expect("query")
        .expect("row");
    assert_eq!(row.size_bytes, Some(5));
}

/// The presigned PUT carries the declared length in its signature, so the
/// bucket refuses any other length (§11c.2, N-D15).
#[tokio::test]
async fn a_presigned_put_accepts_exactly_the_declared_length() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;
    let deps = harness.deps_with_archive(Duration::from_secs(30));
    let key = format!("users/shdrch/{}.bin", ulid::Ulid::generate());
    let upload = daimyo_engine::files::presign_upload(
        &deps,
        &harness.principal(),
        &harness.org,
        daimyo_engine::files::UploadRequest {
            key: Some(key.clone()),
            project: None,
            content_type: None,
            expires_at: None,
            size_bytes: Some(5),
        },
        None,
    )
    .await
    .expect("registered");
    assert!(
        upload
            .url
            .query()
            .is_some_and(|query| query.contains("X-Amz-SignedHeaders=content-length%3Bhost")),
        "{}",
        upload.url
    );
    let http = reqwest::Client::new();
    let longer = http
        .put(upload.url.clone())
        .body(b"123456".to_vec())
        .send()
        .await
        .expect("sent");
    assert!(
        !longer.status().is_success(),
        "a longer body is refused: {}",
        longer.status()
    );
    let exact = http
        .put(upload.url)
        .body(b"12345".to_vec())
        .send()
        .await
        .expect("sent");
    assert!(exact.status().is_success(), "{}", exact.status());
}

/// A file input names a directory the caller may read (§11c.2, N-D3): the
/// caller's own person prefix and a project it belongs to are admitted, and
/// another person's directory or an engine-owned one is refused.
#[tokio::test]
async fn prefix_inputs_are_authorized_by_the_directory_they_name() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    daimyo_store::projects::upsert(&mut tx, ORG, PROJECT, &json!({}), 1)
        .await
        .expect("the project exists");
    tx.commit().await.expect("committed");
    let admission = Admission::new(harness.deps_with_archive(Duration::from_secs(30)));
    let principal = harness.principal();
    let input = |prefix: String| daimyo_types::files::FileInput {
        key: None,
        prefix: Some(prefix),
        path: "in".to_owned(),
        ..Default::default()
    };
    for prefix in ["users/shdrch/".to_owned(), format!("projects/{PROJECT}/")] {
        let mut request = harness.request(AGENT, json!({"opportunity": "0550"}));
        request.files = vec![input(prefix.clone())];
        admission
            .create_task(&principal, &request)
            .await
            .unwrap_or_else(|problem| panic!("{prefix} is admitted: {problem:?}"));
    }
    for prefix in [
        "users/someone-else/",
        "users/shdrch2/",
        "agents/marrow/home/",
    ] {
        let mut request = harness.request(AGENT, json!({"opportunity": "0550"}));
        request.files = vec![input(prefix.to_owned())];
        let problem = admission
            .create_task(&principal, &request)
            .await
            .expect_err("refused");
        assert_eq!(problem.kind, ProblemKind::PolicyDenied, "{prefix}");
    }
}

/// N3-02, N3-03: a prefix input under a project the org does not have is
/// `invalid`, as an upload under it is. An engine-owned directory (`datasets/`,
/// `agents/`, …) is `policy-denied` for a person, as its key is, and never
/// `invalid`. A directory outside the §11c.1 prefixes is `invalid`.
#[tokio::test]
async fn prefix_inputs_refuse_unknown_projects_and_deny_engine_directories() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;
    let admission = Admission::new(harness.deps_with_archive(Duration::from_secs(30)));
    let principal = harness.principal();
    let input = |prefix: &str| daimyo_types::files::FileInput {
        key: None,
        prefix: Some(prefix.to_owned()),
        path: "in".to_owned(),
        ..Default::default()
    };
    let admit = |prefix: &str| {
        let mut request = harness.request(AGENT, json!({"opportunity": "0550"}));
        request.files = vec![input(prefix)];
        let admission = &admission;
        let principal = &principal;
        async move { admission.create_task(principal, &request).await }
    };

    let problem = admit("projects/nosuchproject/")
        .await
        .expect_err("a project the org does not have is refused");
    assert_eq!(problem.kind, ProblemKind::InvalidInput, "{problem:?}");
    assert!(
        problem
            .detail
            .as_deref()
            .is_some_and(|detail| detail.contains("does not exist")),
        "{problem:?}"
    );

    for prefix in ["datasets/", "agents/", "tasks/", "sessions/", "memory/"] {
        let problem = admit(prefix)
            .await
            .expect_err("an engine-owned directory is refused");
        assert_eq!(problem.kind, ProblemKind::PolicyDenied, "{prefix}");
    }

    let problem = admit("secret/")
        .await
        .expect_err("a directory outside the storage prefixes is refused");
    assert_eq!(problem.kind, ProblemKind::InvalidInput, "secret/");
}

/// An empty prefix lists the files the caller may read, across pages, and
/// skips the rest (§11c.2, N-D12).
#[tokio::test]
async fn an_empty_prefix_lists_the_files_the_caller_may_read() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;
    let deps = harness.deps_with_archive(Duration::from_secs(30));
    let principal = harness.principal();
    let u = ulid::Ulid::generate();
    let own = format!("users/shdrch/{u}/own.txt");
    let foreign = format!("users/someone-else/{u}/foreign.txt");
    upload_owned(&harness, &own, b"own").await;
    upload_owned(&harness, &foreign, b"foreign").await;
    let mut seen = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let (page, next) = daimyo_engine::files::list_files(
            &deps,
            &principal,
            &harness.org,
            "",
            cursor.as_deref(),
            1,
        )
        .await
        .expect("an empty prefix lists");
        seen.extend(page.into_iter().map(|entry| entry.key));
        match next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    assert!(seen.contains(&own), "the caller's own file is listed");
    assert!(!seen.contains(&foreign), "another person's file is not");
}

/// A download is authorized by the key it names, as an upload is (N-D1). The
/// caller reads its own `users/<person>/` object. Another person's object, and
/// an engine-owned key the caller owns a row for, are policy denials: the row's
/// owner does not decide.
#[tokio::test]
async fn a_presigned_download_is_authorized_by_the_key_it_names() {
    let harness = Harness::new(None).await;
    point_org_at_dev_bucket(&harness).await;
    let deps = harness.deps_with_archive(Duration::from_secs(30));
    let principal = harness.principal();
    let u = ulid::Ulid::generate();
    let own = format!("users/shdrch/{u}-own.txt");
    let foreign = format!("users/someone-else/{u}.txt");
    let agent_home = format!("agents/marrow/home/{u}.txt");
    upload_as(&harness, &own, "shdrch", b"own").await;
    upload_as(&harness, &foreign, "someone-else", b"foreign").await;
    upload_as(&harness, &agent_home, "shdrch", b"home").await;
    daimyo_engine::files::presign_download(&deps, &principal, &harness.org, &own)
        .await
        .expect("the caller reads its own prefix");
    for key in [&foreign, &agent_home] {
        let problem = daimyo_engine::files::presign_download(&deps, &principal, &harness.org, key)
            .await
            .expect_err("the caller may not read this key");
        assert_eq!(problem.kind, ProblemKind::PolicyDenied, "{key}");
    }
}

/// §8.6 acceptance: `expectedRevision` rejects drift (409), `grantScope` rejects
/// widening (403), narrows cleanly, and `revoke_grants` persists durable drain state.
#[tokio::test]
async fn task_expected_revision_grant_scope_and_revoke_grants() {
    let harness = Harness::new(None).await;
    let admission = harness.admission(Duration::from_secs(30));
    let principal = harness.principal();

    // 1. Stale expectedRevision is refused with 409 revision_changed.
    let mut stale = harness.request(AGENT, json!({"opportunity": "0550"}));
    stale.idempotency_key = "rev-drift".to_owned();
    stale.expected_revision = Some(RevisionId::new("r-999").unwrap());
    let err = admission
        .create_task(&principal, &stale)
        .await
        .expect_err("stale expectedRevision refused");
    assert_eq!(err.kind, ProblemKind::Conflict);
    assert_eq!(err.extra.get("code"), Some(&json!("revision_changed")));

    // 2. Widening grantScope (unknown grant) is refused with 403 grant_scope_denied.
    let mut wide = harness.request(AGENT, json!({"opportunity": "0550"}));
    wide.idempotency_key = "wide-scope".to_owned();
    wide.grant_scope = Some(vec![GrantSpec {
        name: "nonexistent".to_owned(),
        model: None,
        git: None,
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    }]);
    let err = admission
        .create_task(&principal, &wide)
        .await
        .expect_err("widening grantScope refused");
    assert_eq!(err.kind, ProblemKind::PolicyDenied);
    assert_eq!(err.extra.get("code"), Some(&json!("grant_scope_denied")));

    // 3. Narrowing grantScope to empty succeeds, records effective_grant_digest and epoch 1.
    let mut narrowed = harness.request(AGENT, json!({"opportunity": "0550"}));
    narrowed.idempotency_key = "narrow-scope".to_owned();
    narrowed.expected_revision = Some(RevisionId::new("r-1").unwrap());
    narrowed.grant_scope = Some(Vec::new());
    let task = admission
        .create_task(&principal, &narrowed)
        .await
        .expect("narrowed task admitted");
    let expected_digest = daimyo_types::grant_scope::effective_grant_digest(&[]);
    assert_eq!(
        task.effective_grant_digest.as_deref(),
        Some(expected_digest.as_str())
    );
    assert_eq!(task.grant_epoch, Some(1));

    // 4. Grant state starts active.
    let gs = admission
        .grant_state(&principal, &task.id, None)
        .await
        .expect("grant state");
    assert_eq!(gs.state, daimyo_store::grant_state::GrantDrainState::Active);
    assert_eq!(gs.epoch, 1);

    // 4b. Empty/missing epoch or effectiveDigest MUST be rejected with InvalidInput (§8.6, 4.3).
    let missing_fields = admission
        .revoke_grants(
            &principal,
            &task.id,
            &daimyo_engine::RevokeGrants::default(),
            None,
        )
        .await
        .expect_err("missing epoch/effectiveDigest must be rejected");
    assert_eq!(missing_fields.kind, ProblemKind::InvalidInput);

    // 5. Revoke with wrong epoch or wrong digest fails with 409.
    let wrong_epoch = admission
        .revoke_grants(
            &principal,
            &task.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(99),
                effective_digest: Some(expected_digest.clone()),
            },
            None,
        )
        .await
        .expect_err("wrong epoch refused");
    assert_eq!(wrong_epoch.kind, ProblemKind::Conflict);

    let wrong_digest = admission
        .revoke_grants(
            &principal,
            &task.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: Some("deadbeef".to_owned()),
            },
            None,
        )
        .await
        .expect_err("wrong digest refused");
    assert_eq!(wrong_digest.kind, ProblemKind::Conflict);

    // 6. Valid revoke transitions to drained and is idempotent.
    let revoked = admission
        .revoke_grants(
            &principal,
            &task.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: Some(expected_digest.clone()),
            },
            None,
        )
        .await
        .expect("revoke succeeds");
    assert_eq!(
        revoked.state,
        daimyo_store::grant_state::GrantDrainState::Drained
    );
    assert_eq!(revoked.revoked_epoch, Some(1));
    assert!(revoked.drained_at.is_some());

    let again = admission
        .revoke_grants(
            &principal,
            &task.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: Some(expected_digest),
            },
            None,
        )
        .await
        .expect("repeat revoke is idempotent");
    assert_eq!(
        again.state,
        daimyo_store::grant_state::GrantDrainState::Drained
    );
}

#[tokio::test]
async fn idempotency_hardening_and_admission_lookup() {
    let harness = Harness::new(None).await;
    let deps = harness.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let swarms = daimyo_engine::Swarms::new(deps.clone());
    let principal = harness.principal();

    // 1. Admit a task pinning expectedRevision = r-1.
    let mut req = harness.request(AGENT, json!({"n": 1}));
    req.idempotency_key = "idem-task-1".to_owned();
    req.expected_revision = Some(RevisionId::new("r-1").unwrap());
    let first = admission
        .create_task(&principal, &req)
        .await
        .expect("first task admitted");

    // 2. Move the endpoint to r-2 so a fresh request pinning r-1 would 409.
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        let mut compiled = serde_json::from_value::<daimyo_config::CompiledRevision>(
            sqlx::query_scalar::<_, serde_json::Value>(
                "SELECT compiled FROM revisions WHERE org_id = $1 AND agent = $2 AND id = 'r-1'",
            )
            .bind(harness.org.as_str())
            .bind(AGENT)
            .fetch_one(&mut *conn)
            .await
            .unwrap(),
        )
        .unwrap();
        compiled.content_hash = "hash-r2".to_owned();
        daimyo_store::revisions::insert(
            &mut conn,
            harness.org.as_str(),
            AGENT,
            "r-2",
            "hash-r2",
            &serde_json::to_value(&compiled).unwrap(),
        )
        .await
        .unwrap();
        daimyo_store::revisions::set_ready(
            &mut conn,
            harness.org.as_str(),
            AGENT,
            "r-2",
            true,
            &json!([]),
        )
        .await
        .unwrap();
        daimyo_store::endpoints::upsert(
            &mut conn,
            harness.org.as_str(),
            AGENT,
            "stable",
            "r-2",
            None,
            None,
        )
        .await
        .unwrap();
    }

    // Replaying the original request with expectedRevision=r-1 still returns the first task.
    let replayed = admission
        .create_task(&principal, &req)
        .await
        .expect("replay succeeds even after endpoint moved");
    assert_eq!(replayed.id, first.id);
    assert_eq!(replayed.revision.as_str(), "r-1");

    // 3. Changing `files` on the same key is rejected as idempotency_conflict.
    let mut changed_files = req.clone();
    changed_files.files = vec![daimyo_types::files::FileInput {
        key: Some("obj-1".to_owned()),
        prefix: None,
        path: "input.txt".to_owned(),
        ..Default::default()
    }];
    let conflict = admission
        .create_task(&principal, &changed_files)
        .await
        .expect_err("changed files must conflict");
    assert_eq!(conflict.kind, ProblemKind::IdempotencyKeyReused);
    assert_eq!(
        conflict.extra.get("code").and_then(Value::as_str),
        Some("idempotency_conflict")
    );

    // 4. Read-only admission lookup finds the task by SHA-256 digest of the key.
    let digest = daimyo_store::idempotency::key_digest("idem-task-1");
    let looked_up = admission
        .lookup_admission(&principal, &harness.org, "tasks", &digest, None)
        .await
        .expect("admission lookup finds task");
    assert_eq!(looked_up.resource_kind, "task");
    assert_eq!(looked_up.resource_id, first.id.as_str());
    assert_eq!(looked_up.revision.as_deref(), Some("r-1"));
    assert!(looked_up.request_digest.is_some());
    assert!(looked_up.effective_digest.is_some());

    // Another principal cannot see this principal's admission key.
    let stranger = Principal::User {
        org: harness.org.clone(),
        id: "other-user".to_owned(),
        groups: Vec::new(),
    };
    let miss = admission
        .lookup_admission(&stranger, &harness.org, "tasks", &digest, None)
        .await
        .expect_err("stranger gets 404");
    assert_eq!(miss.kind, ProblemKind::NotFound);

    // 5. Swarm create + swarm message idempotency hardening + admission lookup.
    let swarm_req = daimyo_engine::swarm::CreateSwarm {
        org: harness.org.clone(),
        project: harness.project.clone(),
        ttl: Some(Duration::from_secs(3600)),
        budget_usd: Some(5.0),
        member_turn_budget_usd: None,
        max_hops: None,
        max_members: None,
        max_concurrent_sessions: None,
        approvers: Vec::new(),
        metadata: None,
        members: Vec::new(),
        idempotency_key: "idem-swarm-1".to_owned(),
        key: None,
        on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
        accounting: None,
        ..Default::default()
    };
    let swarm_first = swarms
        .create(&principal, &swarm_req)
        .await
        .expect("swarm created");
    let swarm_replay = swarms
        .create(&principal, &swarm_req)
        .await
        .expect("swarm replayed");
    assert_eq!(swarm_replay.id, swarm_first.id);

    let mut swarm_changed = swarm_req.clone();
    swarm_changed.budget_usd = Some(10.0);
    let swarm_conflict = swarms
        .create(&principal, &swarm_changed)
        .await
        .expect_err("changed swarm body conflicts");
    assert_eq!(swarm_conflict.kind, ProblemKind::IdempotencyKeyReused);
    assert_eq!(
        swarm_conflict.extra.get("code").and_then(Value::as_str),
        Some("idempotency_conflict")
    );

    let swarm_digest = daimyo_store::idempotency::key_digest("idem-swarm-1");
    let swarm_lookup = admission
        .lookup_admission(&principal, &harness.org, "swarms", &swarm_digest, None)
        .await
        .expect("swarm lookup");
    assert_eq!(swarm_lookup.resource_kind, "swarm");
    assert_eq!(swarm_lookup.resource_id, swarm_first.id.as_str());

    let msg_req = daimyo_engine::swarm::PostSwarmMessage {
        to: Vec::new(),
        body: "hello swarm".to_owned(),
        files: Vec::new(),
        correlation_id: None,
        metadata: None,
        steer: None,
        idempotency_key: "idem-swarm-msg-1".to_owned(),
    };
    let msg_first = swarms
        .post_message(&principal, &swarm_first.id, &msg_req)
        .await
        .expect("message posted");
    let msg_replay = swarms
        .post_message(&principal, &swarm_first.id, &msg_req)
        .await
        .expect("message replayed");
    assert_eq!(msg_replay.seq, msg_first.seq);

    let mut msg_changed = msg_req.clone();
    msg_changed.body = "different body".to_owned();
    let msg_conflict = swarms
        .post_message(&principal, &swarm_first.id, &msg_changed)
        .await
        .expect_err("changed swarm message conflicts");
    assert_eq!(msg_conflict.kind, ProblemKind::IdempotencyKeyReused);
    assert_eq!(
        msg_conflict.extra.get("code").and_then(Value::as_str),
        Some("idempotency_conflict")
    );

    let msg_digest = daimyo_store::idempotency::key_digest("idem-swarm-msg-1");
    let msg_lookup = admission
        .lookup_admission(
            &principal,
            &harness.org,
            "swarm-messages",
            &msg_digest,
            None,
        )
        .await
        .expect("swarm message lookup");
    assert_eq!(msg_lookup.resource_kind, "swarm_message");
    assert_eq!(
        msg_lookup.resource_id,
        format!("{}:{}", swarm_first.id, msg_first.seq)
    );
}

#[tokio::test]
async fn pre_deploy_task_replay_with_files_matches_legacy_hash_without_files() {
    let harness = Harness::new(None).await;
    let deps = harness.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let principal = harness.principal();

    // Seed a task with files, then overwrite its idempotency_keys.request_hash
    // with the pre-deploy hash (which omitted `files`) and key_digest = NULL.
    let mut req = harness.request(AGENT, json!({"n": 7}));
    req.idempotency_key = "legacy-files-task".to_owned();
    let first = admission
        .create_task(&principal, &req)
        .await
        .expect("first task admitted");

    let legacy_files = vec![daimyo_types::files::FileInput {
        key: Some("users/alice/doc.txt".to_owned()),
        prefix: None,
        path: "doc.txt".to_owned(),
        ..Default::default()
    }];
    let legacy_hash = daimyo_store::idempotency::request_hash(&json!({
        "project": req.project.as_str(),
        "agent": req.agent.as_str(),
        "operation": req.operation.as_str(),
        "endpoint": "stable",
        "deadline": req.deadline.map(|d| d.as_secs()),
        "input": &req.input,
        "outcome": &req.outcome,
    }));
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query("UPDATE tasks SET files = $1 WHERE id = $2")
            .bind(serde_json::to_value(&legacy_files).unwrap())
            .bind(first.id.as_str())
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE idempotency_keys SET request_hash = $1, key_digest = NULL \
             WHERE org_id = $2 AND scope = 'tasks' AND key = 'legacy-files-task'",
        )
        .bind(&legacy_hash)
        .bind(harness.org.as_str())
        .execute(&mut *conn)
        .await
        .unwrap();
    }

    // Identical retry with the same `files` must replay the existing task, NOT conflict!
    let mut retry_same = req.clone();
    retry_same.files = legacy_files;
    let replayed = admission
        .create_task(&principal, &retry_same)
        .await
        .expect("identical retry of pre-deploy task with files must replay");
    assert_eq!(replayed.id, first.id);

    // Admission lookup must also find the pre-deploy row with NULL key_digest.
    let digest = daimyo_store::idempotency::key_digest("legacy-files-task");
    let looked_up = admission
        .lookup_admission(&principal, &harness.org, "tasks", &digest, None)
        .await
        .expect("lookup finds pre-deploy task with NULL key_digest");
    assert_eq!(looked_up.resource_id, first.id.as_str());

    // Changing `files` on the same legacy key MUST still conflict.
    let mut retry_changed = req.clone();
    retry_changed.files = vec![daimyo_types::files::FileInput {
        key: Some("users/alice/other.txt".to_owned()),
        prefix: None,
        path: "other.txt".to_owned(),
        ..Default::default()
    }];
    let conflict = admission
        .create_task(&principal, &retry_changed)
        .await
        .expect_err("changed files on legacy key must still conflict");
    assert_eq!(conflict.kind, ProblemKind::IdempotencyKeyReused);
}

/// 1.4 + M2: revoking a launched running task or hot session MUST fence the
/// live pod's grants file (`revoked == true`, empty grants), and revoking a
/// task in `Starting` with no backend_handle yet MUST NOT report `drained`
/// prematurely.
#[tokio::test]
async fn revoking_running_task_and_hot_session_fences_live_pod_and_prevents_starting_race() {
    let harness = Harness::new(None).await;
    let deps = harness.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let sessions = daimyo_engine::session::Sessions::new(deps.clone());
    let principal = harness.principal();

    // 1. Seed a live Running task directly on the FakeBackend with a Git grant.
    let mut req = harness.request(AGENT, json!({"n": 42}));
    req.idempotency_key = "revoke-live-task".to_owned();
    let task = admission
        .create_task(&principal, &req)
        .await
        .expect("task admitted");

    let workload = daimyo_types::workload::Workload::Task(task.id.clone());
    let live_grants = daimyo_types::grants::GrantsFile::new(
        workload.clone(),
        vec![daimyo_types::grants::IssuedGrant::Git {
            name: "repo".to_owned(),
            upstream: Url::parse("https://git.local").unwrap(),
            repo: "seven30/routefit".to_owned(),
            access: daimyo_types::crd::GitAccess::Write,
            token: daimyo_types::grants::SecretString::new("tok-live".to_owned()),
            refs: Some(vec!["refs/heads/cicada/a".to_owned()]),
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: None,
        }],
    );
    let launch_spec = daimyo_launcher::LaunchSpec {
        runtime: daimyo_launcher::Runtime::Pod,
        target: daimyo_launcher::LaunchTarget {
            workload: workload.clone(),
            org: harness.org.clone(),
            project: harness.project.clone(),
            agent: AgentName::new(AGENT).unwrap(),
        },
        image: "registry.example/a@sha256:1111111111111111111111111111111111111111111111111111111111111111".to_owned(),
        resources: daimyo_types::crd::Resources {
            cpu: "500m".to_owned(),
            memory: "512Mi".to_owned(),
            workspace: "1Gi".to_owned(),
            requests: None,
        },
        env: Default::default(),
        grants: live_grants,
        config_bundle: json!({}),
        deadline: chrono::Utc::now() + chrono::Duration::minutes(10),
        sidecar_image: "sidecar:test".to_owned(),
        namespace: "seven30-tasks".to_owned(),
        restore: None,
        journal_restore: None,
        files: None,
        memory_fetch: None,
        workspace_readonly_in_sidecar: false,
        readonly_input_slots: Vec::new(),
        mounts: Vec::new(),
        workspace: daimyo_launcher::WorkspaceVolume::EmptyDir,
        cache_affinity: None,
    };
    let (handle, _url) = harness
        .backend
        .start(&launch_spec)
        .await
        .expect("pod started");
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query("UPDATE tasks SET state = 'running', backend_handle = $1 WHERE id = $2")
            .bind(&handle.0)
            .bind(task.id.as_str())
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    assert_eq!(
        harness
            .backend
            .read_grants(&handle)
            .await
            .expect("live grants installed")
            .grants
            .len(),
        1
    );

    // Revoking the live running task MUST replace its live pod grants with a revoked empty file!
    let gs = admission
        .revoke_grants(
            &principal,
            &task.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: task.effective_grant_digest.clone(),
            },
            None,
        )
        .await
        .expect("revoke live task succeeds");
    assert_eq!(
        gs.state,
        daimyo_store::grant_state::GrantDrainState::Drained
    );
    let fenced = harness
        .backend
        .read_grants(&handle)
        .await
        .expect("pod still tracked");
    assert!(
        fenced.revoked && fenced.grants.is_empty(),
        "live task fence must install revoked empty grants on the pod (catches M2), got {:?}",
        fenced
    );

    // 2. A task in `Starting` with `backend_handle = None` (launch in-flight) MUST NOT
    //    return `Drained` before the supervisor aborts or installs a handle (1.4).
    let mut req_starting = harness.request(AGENT, json!({"n": 43}));
    req_starting.idempotency_key = "revoke-starting-task".to_owned();
    let starting_task = admission
        .create_task(&principal, &req_starting)
        .await
        .expect("starting task admitted");
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query("UPDATE tasks SET state = 'starting', backend_handle = NULL WHERE id = $1")
            .bind(starting_task.id.as_str())
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    let starting_gs = admission
        .revoke_grants(
            &principal,
            &starting_task.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: starting_task.effective_grant_digest.clone(),
            },
            None,
        )
        .await
        .expect("revoke starting task returns revoking");
    assert_eq!(
        starting_gs.state,
        daimyo_store::grant_state::GrantDrainState::Revoking,
        "Starting task with no backend_handle yet must stay Revoking, not falsely claim Drained"
    );

    // 3. Live Hot session revocation MUST fence the live session pod's grants file (1.4 + M2).
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        let agent_spec = serde_json::to_value(daimyo_types::crd::AgentSpec {
            requirements: Vec::new(),
            trust: Default::default(),
            project: harness.project.clone(),
            description: None,
            contract: "v1".into(),
            image: Some(launch_spec.image.clone()),
            harness: None,
            resources: launch_spec.resources.clone(),
            operations: Vec::new(),
            config: None,
            grants: Vec::new(),
            calls: Vec::new(),
            sandboxes: Vec::new(),
            triggers: Vec::new(),
            sessions: Some(daimyo_types::crd::SessionsSpec {
                enabled: true,
                idle_ttl: None,
                max_lifetime: None,
                background_jobs: false,
                budget_usd: None,
                machine: None,
            }),
            memory: Vec::new(),
            mounts: Vec::new(),
            durability: None,
            endpoints: Default::default(),
            schedules: Vec::new(),
            git: None,
        })
        .unwrap();
        sqlx::query("UPDATE agents SET spec = $1 WHERE org_id = $2 AND name = $3")
            .bind(&agent_spec)
            .bind(harness.org.as_str())
            .bind(AGENT)
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    let sess = sessions
        .create(
            &principal,
            &daimyo_engine::session::CreateSession {
                org: harness.org.clone(),
                project: harness.project.clone(),
                agent: AgentName::new(AGENT).unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                idle_ttl: None,
                max_lifetime: None,
                message: None,
                files: Vec::new(),
                outcome: None,
                idempotency_key: "revoke-live-session".to_owned(),
                trigger: TriggerKind::Api,
                memory: Vec::new(),
                key: None,
                on_closed: Default::default(),
                expected_revision: None,
                grant_scope: None,
                accounting: None,
            },
        )
        .await
        .expect("session created");
    let sess_workload = daimyo_types::workload::Workload::Session(sess.id.clone());
    let mut sess_spec = launch_spec.clone();
    sess_spec.target.workload = sess_workload.clone();
    sess_spec.grants.workload = sess_workload.clone();
    let (sess_handle, _) = harness
        .backend
        .start(&sess_spec)
        .await
        .expect("session pod started");
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query("UPDATE sessions SET state = 'hot', pod_handle = $1 WHERE id = $2")
            .bind(&sess_handle.0)
            .bind(sess.id.as_str())
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    // Bumping session grant_epoch (e.g. after grant rotation/renewal) advances
    // epoch from 1 -> 2 and makes stale epoch=1 revoke return 409 Conflict (§8.6, 4.3).
    let bumped_epoch = {
        let mut conn = harness.store.engine_conn().await.unwrap();
        daimyo_store::grant_state::bump_session_grant_epoch(&mut conn, &sess.id)
            .await
            .unwrap()
            .expect("epoch bumped")
    };
    assert_eq!(bumped_epoch, 2);
    let stale_err = sessions
        .revoke_grants(
            &principal,
            &sess.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: sess.effective_grant_digest.clone(),
            },
        )
        .await
        .expect_err("stale epoch 1 must conflict after rotation to epoch 2");
    assert_eq!(stale_err.kind, ProblemKind::Conflict);

    let sess_gs = sessions
        .revoke_grants(
            &principal,
            &sess.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(2),
                effective_digest: sess.effective_grant_digest.clone(),
            },
        )
        .await
        .expect("revoke live session succeeds");
    assert_eq!(
        sess_gs.state,
        daimyo_store::grant_state::GrantDrainState::Drained
    );
    let sess_fenced = harness
        .backend
        .read_grants(&sess_handle)
        .await
        .expect("session pod still tracked");
    assert!(
        sess_fenced.revoked && sess_fenced.grants.is_empty(),
        "live session fence must install revoked empty grants on the pod"
    );
}

/// 1.5: scoped Git write grants are admitted on Molecule and Pod runtimes,
/// and refused before credential installation on any legacy runner or sidecar
/// that does not advertise `scoped-git-writes`.
#[tokio::test]
async fn scoped_git_grant_refused_on_molecule_and_legacy_sidecar() {
    let harness = Harness::new(None).await;
    let principal = harness.principal();

    // 1. Seed a Molecule agent with a scoped Git write grant (including
    //    `allowPushOptions: false`). Admission succeeds; launch against a
    //    legacy backend that does not advertise `scoped-git-writes` MUST fail
    //    start without installing the scoped Git grant.
    let mol_agent = "mol-scoped";
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        let mut compiled: daimyo_config::CompiledRevision = serde_json::from_value(
            sqlx::query_scalar::<_, serde_json::Value>(
                "SELECT compiled FROM revisions WHERE org_id = $1 AND agent = $2 AND id = 'r-1'",
            )
            .bind(harness.org.as_str())
            .bind(AGENT)
            .fetch_one(&mut *conn)
            .await
            .unwrap(),
        )
        .unwrap();
        compiled.harness = Some(daimyo_types::crd::HarnessKind::Molecule);
        compiled.grants = vec![daimyo_types::crd::GrantSpec {
            name: "repo".to_owned(),
            model: None,
            git: Some(daimyo_types::crd::GitGrant {
                repo: "seven30/routefit".to_owned(),
                access: daimyo_types::crd::GitAccess::Write,
                refs: Some(vec!["refs/heads/cicada/*".to_owned()]),
                expected_old_sha: None,
                fast_forward_only: false,
                allow_push_options: Some(false),
            }),
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }];
        let agent_spec = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT spec FROM agents WHERE org_id = $1 AND name = $2",
        )
        .bind(harness.org.as_str())
        .bind(AGENT)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        daimyo_store::agents::upsert(
            &mut conn,
            harness.org.as_str(),
            harness.project.as_str(),
            mol_agent,
            &agent_spec,
            1,
            daimyo_store::mirror::Origin::Crd,
        )
        .await
        .unwrap();
        daimyo_store::revisions::insert(
            &mut conn,
            harness.org.as_str(),
            mol_agent,
            "r-1",
            "hash-mol-1",
            &serde_json::to_value(&compiled).unwrap(),
        )
        .await
        .unwrap();
        daimyo_store::revisions::set_ready(
            &mut conn,
            harness.org.as_str(),
            mol_agent,
            "r-1",
            true,
            &json!([]),
        )
        .await
        .unwrap();
        daimyo_store::endpoints::upsert(
            &mut conn,
            harness.org.as_str(),
            mol_agent,
            "stable",
            "r-1",
            None,
            None,
        )
        .await
        .unwrap();
    }

    let admission = Admission::new(harness.deps(Duration::from_secs(30)));
    let mut mol_req = harness.request(mol_agent, json!({"n": 1}));
    mol_req.idempotency_key = "mol-scoped-1".to_owned();
    let mol_err = admission
        .create_task(&principal, &mol_req)
        .await
        .expect_err("no molecule runner reports either restriction of the grant");
    assert_eq!(mol_err.kind, ProblemKind::PolicyDenied);
    assert!(
        mol_err
            .detail
            .as_deref()
            .is_some_and(|detail| detail.ends_with(": refs, allowPushOptions")),
        "{mol_err:?}"
    );
    assert_eq!(
        mol_err.extra.get("code").and_then(Value::as_str),
        Some("scoped_git_unsupported_runtime")
    );

    // 2. Seed a Pod agent with a scoped Git write grant and run it against a
    //    FakeBackend simulating a legacy sidecar (`with_legacy_sidecar`).
    //    Launch MUST fail start without installing the scoped Git grant!
    let pod_agent = "pod-scoped";
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        let mut compiled: daimyo_config::CompiledRevision = serde_json::from_value(
            sqlx::query_scalar::<_, serde_json::Value>(
                "SELECT compiled FROM revisions WHERE org_id = $1 AND agent = $2 AND id = 'r-1'",
            )
            .bind(harness.org.as_str())
            .bind(AGENT)
            .fetch_one(&mut *conn)
            .await
            .unwrap(),
        )
        .unwrap();
        compiled.harness = None;
        compiled.grants = vec![daimyo_types::crd::GrantSpec {
            name: "repo".to_owned(),
            model: None,
            git: Some(daimyo_types::crd::GitGrant {
                repo: "seven30/routefit".to_owned(),
                access: daimyo_types::crd::GitAccess::Write,
                refs: Some(vec!["refs/heads/cicada/*".to_owned()]),
                expected_old_sha: None,
                fast_forward_only: false,
                allow_push_options: None,
            }),
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }];
        let agent_spec = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT spec FROM agents WHERE org_id = $1 AND name = $2",
        )
        .bind(harness.org.as_str())
        .bind(AGENT)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        daimyo_store::agents::upsert(
            &mut conn,
            harness.org.as_str(),
            harness.project.as_str(),
            pod_agent,
            &agent_spec,
            1,
            daimyo_store::mirror::Origin::Crd,
        )
        .await
        .unwrap();
        daimyo_store::revisions::insert(
            &mut conn,
            harness.org.as_str(),
            pod_agent,
            "r-1",
            "hash-pod-1",
            &serde_json::to_value(&compiled).unwrap(),
        )
        .await
        .unwrap();
        daimyo_store::revisions::set_ready(
            &mut conn,
            harness.org.as_str(),
            pod_agent,
            "r-1",
            true,
            &json!([]),
        )
        .await
        .unwrap();
        daimyo_store::endpoints::upsert(
            &mut conn,
            harness.org.as_str(),
            pod_agent,
            "stable",
            "r-1",
            None,
            None,
        )
        .await
        .unwrap();
    }

    let legacy_backend = Arc::new(daimyo_launcher::FakeBackend::new().with_legacy_sidecar());
    let base_deps = harness.deps(Duration::from_secs(30));
    let secrets = StaticSecrets::new().insert("orgs/seven30/gitlab", "token", "glpat-test");
    let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([harness.org.clone()]));
    let issuer = Arc::new(TaskTokenIssuer::new(
        Url::parse("https://daimyo.test").expect("url"),
        signer,
    ));
    let legacy_broker = Arc::new(Broker::new(
        harness.keys.clone(),
        issuer,
        BrokerConfig::new(
            Url::parse("http://litellm.test").expect("url"),
            Url::parse("http://daimyo.test").expect("url"),
            Url::parse("http://git.test").expect("url"),
        ),
        Arc::new(secrets),
    ));
    let legacy_deps = Arc::new(daimyo_engine::EngineDeps {
        store: base_deps.store.clone(),
        live: None,
        backend: legacy_backend.clone(),
        broker: legacy_broker,
        archive: None,
        metrics: base_deps.metrics.clone(),
        a2a_http: base_deps.a2a_http.clone(),
        authz: base_deps.authz.clone(),
        cfg: base_deps.cfg.clone(),
        sandbox: None,
        workflow: None,
        search: base_deps.search.clone(),
    });
    let legacy_admission = Admission::new(legacy_deps.clone());
    let mut pod_req = harness.request(pod_agent, json!({"n": 2}));
    pod_req.idempotency_key = "pod-legacy-sidecar-1".to_owned();
    let created = legacy_admission
        .create_task(&principal, &pod_req)
        .await
        .expect("pod task admitted");

    let shutdown = CancellationToken::new();
    let handle = tokio::spawn(Engine::new(legacy_deps.clone()).run(shutdown.clone()));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let ended = loop {
        let view = legacy_admission.get(&principal, &created.id).await.unwrap();
        if view.state.is_terminal() {
            break view;
        }
        assert!(tokio::time::Instant::now() < deadline, "task did not fail");
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    shutdown.cancel();
    let _ = handle.await;

    assert_eq!(ended.state, TaskState::Failed);
    assert!(
        ended
            .failure_message
            .as_deref()
            .is_some_and(|m| m.contains("scoped-git-writes")),
        "expected legacy sidecar refusal message, got {:?}",
        ended.failure_message
    );

    // 3. The same molecule agent launches once a runner reports every
    //    restriction its grant sets.
    let reporting = Arc::new(
        daimyo_launcher::FakeBackend::new().with_molecule_git_support(RunnerGitSupport(vec![
            [GitRestriction::Refs, GitRestriction::PushOptions].into(),
        ])),
    );
    let deps = Arc::new(daimyo_engine::EngineDeps {
        store: base_deps.store.clone(),
        live: None,
        backend: reporting,
        broker: legacy_deps.broker.clone(),
        archive: None,
        metrics: base_deps.metrics.clone(),
        a2a_http: base_deps.a2a_http.clone(),
        authz: base_deps.authz.clone(),
        cfg: base_deps.cfg.clone(),
        sandbox: None,
        workflow: None,
        search: base_deps.search.clone(),
    });
    let row = run_to_terminal(&harness, deps, mol_agent).await;
    assert_eq!(row.state, TaskState::Succeeded);
}

/// R2 §2.3 + M2 waking branch:
/// 1) A Cold session with an ACTIVE (future) lease stays `Revoking` (never claims `Drained`),
///    while a Cold session with an EXPIRED stale lease (crashed replica) drains cleanly.
/// 2) A session whose `effective_grant_digest` column is NULL (e.g. fork/import/swarm/pre-deploy)
///    resolves its digest from the pinned revision so `revoke_grants` succeeds instead of 409.
#[tokio::test]
async fn revocation_handles_stale_cold_lease_waking_lease_and_missing_session_digest() {
    let harness = Harness::new(None).await;
    let deps = harness.deps(Duration::from_secs(30));
    let sessions = daimyo_engine::session::Sessions::new(deps.clone());
    let principal = harness.principal();

    // Enable sessions on AGENT.
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        let agent_spec = serde_json::to_value(daimyo_types::crd::AgentSpec {
            requirements: Vec::new(),
            trust: Default::default(),
            project: harness.project.clone(),
            description: None,
            contract: "v1".into(),
            image: Some("registry.example/a@sha256:1111111111111111111111111111111111111111111111111111111111111111".to_owned()),
            harness: None,
            resources: daimyo_types::crd::Resources {
                cpu: "500m".to_owned(),
                memory: "512Mi".to_owned(),
                workspace: "1Gi".to_owned(),
                requests: None,
            },
            operations: Vec::new(),
            config: None,
            grants: Vec::new(),
            calls: Vec::new(),
            sandboxes: Vec::new(),
            triggers: Vec::new(),
            sessions: Some(daimyo_types::crd::SessionsSpec {
                enabled: true,
                idle_ttl: None,
                max_lifetime: None,
                background_jobs: false,
                budget_usd: None,
                machine: None,
            }),
            memory: Vec::new(),
            mounts: Vec::new(),
            durability: None,
            endpoints: Default::default(),
            schedules: Vec::new(),
            git: None,
        })
        .unwrap();
        sqlx::query("UPDATE agents SET spec = $1 WHERE org_id = $2 AND name = $3")
            .bind(&agent_spec)
            .bind(harness.org.as_str())
            .bind(AGENT)
            .execute(&mut *conn)
            .await
            .unwrap();
    }

    let make_sess = |key: &str| daimyo_engine::session::CreateSession {
        org: harness.org.clone(),
        project: harness.project.clone(),
        agent: AgentName::new(AGENT).unwrap(),
        operation: OperationName::new("say").unwrap(),
        endpoint: None,
        idle_ttl: None,
        max_lifetime: None,
        message: None,
        files: Vec::new(),
        outcome: None,
        idempotency_key: key.to_owned(),
        trigger: TriggerKind::Api,
        memory: Vec::new(),
        key: None,
        on_closed: Default::default(),
        expected_revision: None,
        grant_scope: None,
        accounting: None,
    };

    // 1. Cold session with ACTIVE lease (waking!) MUST stay Revoking (catches M2 on waking branch).
    let waking = sessions
        .create(&principal, &make_sess("r2-waking"))
        .await
        .unwrap();
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query(
            "UPDATE sessions SET state = 'cold', pod_handle = NULL, lease_owner = 'live-replica', lease_expires_at = now() + interval '5 minutes' WHERE id = $1",
        )
        .bind(waking.id.as_str())
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    let waking_gs = sessions
        .revoke_grants(
            &principal,
            &waking.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: waking.effective_grant_digest.clone(),
            },
        )
        .await
        .expect("revoke waking session");
    assert_eq!(
        waking_gs.state,
        daimyo_store::grant_state::GrantDrainState::Revoking,
        "Cold session with active future lease must stay Revoking (M2 waking branch)"
    );

    // 2. Cold session with STALE expired lease (crashed replica) AND NULL digest
    //    (e.g. fork/import/swarm) MUST resolve digest from revision and drain cleanly!
    let stale = sessions
        .create(&principal, &make_sess("r2-stale-null-digest"))
        .await
        .unwrap();
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query(
            "UPDATE sessions SET state = 'cold', pod_handle = NULL, lease_owner = 'crashed-replica', lease_expires_at = now() - interval '5 minutes', effective_grant_digest = NULL WHERE id = $1",
        )
        .bind(stale.id.as_str())
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    let stale_state = sessions
        .grant_state(&principal, &stale.id)
        .await
        .expect("get grant state with null stored digest");
    let resolved_digest = stale_state
        .effective_digest
        .expect("missing stored digest must fall back to pinned revision digest");
    let stale_revoked = sessions
        .revoke_grants(
            &principal,
            &stale.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: Some(resolved_digest),
            },
        )
        .await
        .expect("revoke stale cold session with null stored digest must succeed, not 409");
    assert_eq!(
        stale_revoked.state,
        daimyo_store::grant_state::GrantDrainState::Drained,
        "Cold session with expired stale lease must drain cleanly"
    );
}

/// R2 §2.3 + §3:
/// 1) Interleaving race: when `:revoke-grants` fires RIGHT BETWEEN post-start
///    recheck and `replace_grants(full_grants)` (before `backend_handle` is
///    persisted), the per-workload grant lock serializes them so the pod NEVER
///    retains `full_grants` and finishes `Drained` with `revoked == true`.
/// 2) Teardown error: when revocation lands during `start` and BOTH
///    `replace_grants` and `finish` fail transiently, the task MUST remain
///    `Revoking` (never falsely marked `Drained`).
#[tokio::test]
async fn revocation_install_race_interleaving_and_teardown_error_stay_fenced() {
    struct InterleavingBackend {
        inner: Arc<daimyo_launcher::FakeBackend>,
        entered_capability_check: Arc<tokio::sync::Notify>,
        release_capability_check: Arc<tokio::sync::Notify>,
        entered_start: Arc<tokio::sync::Notify>,
        release_start: Arc<tokio::sync::Notify>,
        pause_on_start: bool,
        fail_teardown: bool,
        last_handle: Arc<std::sync::Mutex<Option<daimyo_launcher::Handle>>>,
        last_installed_grants: Arc<std::sync::Mutex<Option<daimyo_types::grants::GrantsFile>>>,
    }

    #[async_trait::async_trait]
    impl daimyo_launcher::Backend for InterleavingBackend {
        async fn start(
            &self,
            spec: &daimyo_launcher::LaunchSpec,
        ) -> Result<(daimyo_launcher::Handle, Url), daimyo_launcher::LaunchError> {
            let started = self.inner.start(spec).await?;
            *self.last_handle.lock().unwrap() = Some(started.0.clone());
            if self.pause_on_start {
                self.entered_start.notify_one();
                self.release_start.notified().await;
            }
            Ok(started)
        }
        async fn locate(
            &self,
            handle: &daimyo_launcher::Handle,
        ) -> Result<Option<Url>, daimyo_launcher::LaunchError> {
            self.inner.locate(handle).await
        }
        async fn exec_in_sidecar(
            &self,
            handle: &daimyo_launcher::Handle,
            args: &[String],
            timeout: Duration,
        ) -> Result<std::process::Output, daimyo_launcher::LaunchError> {
            self.inner.exec_in_sidecar(handle, args, timeout).await
        }
        async fn finish(
            &self,
            handle: &daimyo_launcher::Handle,
        ) -> Result<(), daimyo_launcher::LaunchError> {
            if self.fail_teardown {
                return Err(daimyo_launcher::LaunchError::Handle(
                    "injected finish failure".into(),
                ));
            }
            self.inner.finish(handle).await
        }
        async fn discard_unrecorded(
            &self,
            namespace: &str,
            workload: &daimyo_types::workload::Workload,
        ) -> Result<(), daimyo_launcher::LaunchError> {
            self.inner.discard_unrecorded(namespace, workload).await
        }
        async fn read_grants(
            &self,
            handle: &daimyo_launcher::Handle,
        ) -> Result<daimyo_types::grants::GrantsFile, daimyo_launcher::LaunchError> {
            self.inner.read_grants(handle).await
        }
        async fn replace_grants(
            &self,
            handle: &daimyo_launcher::Handle,
            grants: &daimyo_types::grants::GrantsFile,
        ) -> Result<(), daimyo_launcher::LaunchError> {
            if self.fail_teardown {
                return Err(daimyo_launcher::LaunchError::Handle(
                    "injected replace_grants failure".into(),
                ));
            }
            *self.last_installed_grants.lock().unwrap() = Some(grants.clone());
            self.inner.replace_grants(handle, grants).await
        }
        async fn sidecar_supports_scoped_git(
            &self,
            handle: &daimyo_launcher::Handle,
        ) -> Result<bool, daimyo_launcher::LaunchError> {
            if !self.pause_on_start {
                self.entered_capability_check.notify_one();
                self.release_capability_check.notified().await;
            }
            self.inner.sidecar_supports_scoped_git(handle).await
        }
    }

    let harness = Harness::new(None).await;
    let principal = harness.principal();

    // Seed a pod agent with a scoped Git write grant so supervisor enters the
    // `sidecar_supports_scoped_git` -> `replace_grants(full_grants)` window.
    let scoped_agent = "pod-race-scoped";
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        let mut compiled: daimyo_config::CompiledRevision = serde_json::from_value(
            sqlx::query_scalar::<_, serde_json::Value>(
                "SELECT compiled FROM revisions WHERE org_id = $1 AND agent = $2 AND id = 'r-1'",
            )
            .bind(harness.org.as_str())
            .bind(AGENT)
            .fetch_one(&mut *conn)
            .await
            .unwrap(),
        )
        .unwrap();
        compiled.harness = None;
        compiled.grants = vec![daimyo_types::crd::GrantSpec {
            name: "repo".to_owned(),
            model: None,
            git: Some(daimyo_types::crd::GitGrant {
                repo: "seven30/routefit".to_owned(),
                access: daimyo_types::crd::GitAccess::Write,
                refs: Some(vec!["refs/heads/cicada/*".to_owned()]),
                expected_old_sha: None,
                fast_forward_only: false,
                allow_push_options: None,
            }),
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }];
        let agent_spec = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT spec FROM agents WHERE org_id = $1 AND name = $2",
        )
        .bind(harness.org.as_str())
        .bind(AGENT)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        daimyo_store::agents::upsert(
            &mut conn,
            harness.org.as_str(),
            harness.project.as_str(),
            scoped_agent,
            &agent_spec,
            1,
            daimyo_store::mirror::Origin::Crd,
        )
        .await
        .unwrap();
        daimyo_store::revisions::insert(
            &mut conn,
            harness.org.as_str(),
            scoped_agent,
            "r-1",
            "hash-race-1",
            &serde_json::to_value(&compiled).unwrap(),
        )
        .await
        .unwrap();
        daimyo_store::revisions::set_ready(
            &mut conn,
            harness.org.as_str(),
            scoped_agent,
            "r-1",
            true,
            &json!([]),
        )
        .await
        .unwrap();
        daimyo_store::endpoints::upsert(
            &mut conn,
            harness.org.as_str(),
            scoped_agent,
            "stable",
            "r-1",
            None,
            None,
        )
        .await
        .unwrap();
    }

    let make_deps = |backend: Arc<dyn daimyo_launcher::Backend>| {
        let base_deps = harness.deps(Duration::from_secs(30));
        let secrets = StaticSecrets::new().insert("orgs/seven30/gitlab", "token", "glpat-race");
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([harness.org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.test").expect("url"),
            signer,
        ));
        let broker = Arc::new(Broker::new(
            harness.keys.clone(),
            issuer,
            BrokerConfig::new(
                Url::parse("http://litellm.test").expect("url"),
                Url::parse("http://daimyo.test").expect("url"),
                Url::parse("http://git.test").expect("url"),
            ),
            Arc::new(secrets),
        ));
        Arc::new(daimyo_engine::EngineDeps {
            store: base_deps.store.clone(),
            live: None,
            backend,
            broker,
            archive: None,
            metrics: base_deps.metrics.clone(),
            a2a_http: base_deps.a2a_http.clone(),
            authz: base_deps.authz.clone(),
            cfg: base_deps.cfg.clone(),
            sandbox: None,
            workflow: None,
            search: base_deps.search.clone(),
        })
    };

    // --- Part 1: Install race interleaving ---
    let inner1 = Arc::new(daimyo_launcher::FakeBackend::new());
    let entered_cap = Arc::new(tokio::sync::Notify::new());
    let release_cap = Arc::new(tokio::sync::Notify::new());
    let last_handle1 = Arc::new(std::sync::Mutex::new(None));
    let last_grants1 = Arc::new(std::sync::Mutex::new(None));
    let backend1 = Arc::new(InterleavingBackend {
        inner: inner1.clone(),
        entered_capability_check: entered_cap.clone(),
        release_capability_check: release_cap.clone(),
        entered_start: Arc::new(tokio::sync::Notify::new()),
        release_start: Arc::new(tokio::sync::Notify::new()),
        pause_on_start: false,
        fail_teardown: false,
        last_handle: last_handle1.clone(),
        last_installed_grants: last_grants1.clone(),
    });
    let deps1 = make_deps(backend1);
    let adm1 = Admission::new(deps1.clone());
    let mut req1 = harness.request(scoped_agent, json!({"n": 1}));
    req1.idempotency_key = "race-interleave-1".into();
    let created1 = adm1.create_task(&principal, &req1).await.unwrap();

    let shutdown1 = CancellationToken::new();
    let engine1 = tokio::spawn(Engine::new(deps1.clone()).run(shutdown1.clone()));

    // Wait until supervisor is past post-start recheck and paused inside
    // `sidecar_supports_scoped_git` (right before `replace_grants(full_grants)`).
    tokio::time::timeout(Duration::from_secs(10), entered_cap.notified())
        .await
        .expect("supervisor reached scoped-git capability check");

    // Fire `:revoke-grants` concurrently while supervisor is between post-start
    // check and `replace_grants(full_grants)`! With transaction-scoped row locks,
    // `:revoke-grants` commits `revoking` immediately (never blocking on slow I/O).
    let adm1_rev = Admission::new(deps1.clone());
    let p_rev = principal.clone();
    let tid1 = created1.id.clone();
    let digest1 = created1.effective_grant_digest.clone();
    let revoke_fut = tokio::spawn(async move {
        adm1_rev
            .revoke_grants(
                &p_rev,
                &tid1,
                &daimyo_engine::RevokeGrants {
                    epoch: Some(1),
                    effective_digest: digest1,
                },
                None,
            )
            .await
    });

    let _revoked1 = tokio::time::timeout(Duration::from_secs(10), revoke_fut)
        .await
        .expect("revoke_grants completed without blocking on I/O")
        .unwrap()
        .expect("revoke_grants succeeded");

    // Release supervisor -> installs `full_grants`, hits `persist_handle_if_not_revoked`
    // (`FOR UPDATE`), sees `grant_revoked_epoch IS NOT NULL`, and IMMEDIATELY
    // re-fences to `revoked`, tears down the pod, and marks `Drained`!
    release_cap.notify_one();

    let deadline1 = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let gs = adm1
            .grant_state(&principal, &created1.id, None)
            .await
            .unwrap();
        let view = adm1.get(&principal, &created1.id).await.unwrap();
        if gs.state == daimyo_store::grant_state::GrantDrainState::Drained
            && view.state.is_terminal()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline1,
            "interleaving race did not converge to Drained + terminal: gs={gs:?} state={:?}",
            view.state
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let final_grants = last_grants1
        .lock()
        .unwrap()
        .clone()
        .expect("replace_grants observed");
    assert!(
        final_grants.revoked && final_grants.grants.is_empty(),
        "pod must NEVER retain full_grants after concurrent revocation: {final_grants:?}"
    );
    shutdown1.cancel();
    let _ = engine1.await;

    // --- Part 2: Teardown errors on post-start revocation must NOT mark Drained ---
    let inner2 = Arc::new(daimyo_launcher::FakeBackend::new());
    let entered_start = Arc::new(tokio::sync::Notify::new());
    let release_start = Arc::new(tokio::sync::Notify::new());
    let last_handle2 = Arc::new(std::sync::Mutex::new(None));
    let backend2 = Arc::new(InterleavingBackend {
        inner: inner2.clone(),
        entered_capability_check: Arc::new(tokio::sync::Notify::new()),
        release_capability_check: Arc::new(tokio::sync::Notify::new()),
        entered_start: entered_start.clone(),
        release_start: release_start.clone(),
        pause_on_start: true,
        fail_teardown: true,
        last_handle: last_handle2.clone(),
        last_installed_grants: Arc::new(std::sync::Mutex::new(None)),
    });
    let deps2 = make_deps(backend2);
    let adm2 = Admission::new(deps2.clone());
    let mut req2 = harness.request(scoped_agent, json!({"n": 2}));
    req2.idempotency_key = "race-teardown-fail-1".into();
    let created2 = adm2.create_task(&principal, &req2).await.unwrap();

    let shutdown2 = CancellationToken::new();
    let engine2 = tokio::spawn(Engine::new(deps2.clone()).run(shutdown2.clone()));

    tokio::time::timeout(Duration::from_secs(10), entered_start.notified())
        .await
        .expect("supervisor reached start");

    // Revoke while `start` is still in flight (no persisted handle yet).
    let rev2 = adm2
        .revoke_grants(
            &principal,
            &created2.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: created2.effective_grant_digest.clone(),
            },
            None,
        )
        .await
        .expect("revoke during start");
    assert_eq!(
        rev2.state,
        daimyo_store::grant_state::GrantDrainState::Revoking
    );

    // Let `start` return. Supervisor checks `revoked_during_start`, tries
    // `replace_grants` and `finish` (both fail!), and must NOT mark `Drained`.
    release_start.notify_one();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let view = adm2.get(&principal, &created2.id).await.unwrap();
        if view.state.is_terminal() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "task did not finish"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let gs2 = adm2
        .grant_state(&principal, &created2.id, None)
        .await
        .unwrap();
    assert_eq!(
        gs2.state,
        daimyo_store::grant_state::GrantDrainState::Revoking,
        "failed replace_grants + finish after post-start revocation must stay Revoking, not Drained"
    );
    shutdown2.cancel();
    let _ = engine2.await;
}

/// R3 New 1: revoking a running pod with a pre-deploy (legacy) sidecar installs
/// the revoked grants file via the 2-arg fallback (blocking new requests) but
/// MUST NOT report `Drained` immediately — it stays `Revoking` until pod
/// teardown (`PodVanished`) or until the bounded push drain window elapses.
#[tokio::test]
async fn revocation_on_legacy_sidecar_stays_revoking_until_push_window_or_teardown() {
    let harness = Harness::new(None).await;
    let principal = harness.principal();
    let legacy_backend = Arc::new(daimyo_launcher::FakeBackend::new().with_legacy_sidecar());
    let base_deps = harness.deps(Duration::from_secs(30));
    let legacy_deps = Arc::new(daimyo_engine::EngineDeps {
        store: base_deps.store.clone(),
        live: None,
        backend: legacy_backend.clone(),
        broker: base_deps.broker.clone(),
        archive: None,
        metrics: base_deps.metrics.clone(),
        a2a_http: base_deps.a2a_http.clone(),
        authz: base_deps.authz.clone(),
        cfg: base_deps.cfg.clone(),
        sandbox: None,
        workflow: None,
        search: base_deps.search.clone(),
    });
    let adm = Admission::new(legacy_deps.clone());
    let mut req = harness.request(AGENT, json!({"n": 1}));
    req.idempotency_key = "r3-legacy-revoke-1".into();
    let created = adm.create_task(&principal, &req).await.unwrap();

    // Register a live running handle directly on the legacy FakeBackend.
    let workload = daimyo_types::workload::Workload::Task(created.id.clone());
    let spec = daimyo_launcher::LaunchSpec {
        runtime: daimyo_launcher::Runtime::Pod,
        target: daimyo_launcher::LaunchTarget {
            workload: workload.clone(),
            org: harness.org.clone(),
            project: harness.project.clone(),
            agent: AgentName::new(AGENT).unwrap(),
        },
        image: "registry.example/a@sha256:1111111111111111111111111111111111111111111111111111111111111111".into(),
        resources: daimyo_types::crd::Resources {
            cpu: "500m".into(),
            memory: "512Mi".into(),
            workspace: "1Gi".into(),
            requests: None,
        },
        env: Default::default(),
        grants: daimyo_types::grants::GrantsFile::new(workload, Vec::new()),
        config_bundle: json!({}),
        deadline: chrono::Utc::now() + chrono::Duration::minutes(5),
        sidecar_image: "daimyo-sidecar:legacy".into(),
        namespace: "daimyo-tasks-seven30".into(),
        restore: None,
        journal_restore: None,
        files: None,
        memory_fetch: None,
        workspace_readonly_in_sidecar: false,
        readonly_input_slots: Vec::new(),
        mounts: Vec::new(),
        workspace: daimyo_launcher::WorkspaceVolume::EmptyDir,
        cache_affinity: None,
    };
    let (handle, _) = legacy_backend.start(&spec).await.unwrap();
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query("UPDATE tasks SET state = 'running', backend_handle = $2 WHERE id = $1")
            .bind(created.id.as_str())
            .bind(&handle.0)
            .execute(&mut *conn)
            .await
            .unwrap();
    }

    // First revoke installs revoked grants on legacy sidecar, but MUST stay `Revoking`.
    let rev = adm
        .revoke_grants(
            &principal,
            &created.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: created.effective_grant_digest.clone(),
            },
            None,
        )
        .await
        .expect("revoke on legacy sidecar");
    assert_eq!(
        rev.state,
        daimyo_store::grant_state::GrantDrainState::Revoking,
        "legacy 2-arg fallback must NOT report Drained before push window or teardown"
    );
    let installed = legacy_backend.read_grants(&handle).await.unwrap();
    assert!(
        installed.revoked && installed.grants.is_empty(),
        "revoked grants file must still be installed on legacy sidecar"
    );

    // Once the bounded push drain window (60s) has elapsed since `revoked_at`,
    // re-fencing confirms drained cleanly.
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query(
            "UPDATE tasks SET grant_revoked_at = now() - interval '90 seconds' WHERE id = $1",
        )
        .bind(created.id.as_str())
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    let after_window = adm
        .revoke_grants(
            &principal,
            &created.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: created.effective_grant_digest.clone(),
            },
            None,
        )
        .await
        .expect("revoke after bounded push window");
    assert_eq!(
        after_window.state,
        daimyo_store::grant_state::GrantDrainState::Drained,
        "legacy sidecar must report Drained once the bounded push window elapses"
    );
}

/// R3 G2 (New 1, New 2, per-turn/refresh vs revocation, real fork/import/swarm sessions):
/// 1) 12 concurrent slow `replace_grants` / revocation fence checks on the
///    10-connection engine pool NEVER deadlock.
/// 2) One-way revocation latch prevents any per-turn install or policy refresh
///    from overwriting a revoked pod's grants file.
/// 3) When initial `revoke_grants` hits a transient `replace_grants` error,
///    the background reconciler (`reconcile_revoking_workloads`) automatically
///    retries and converges the workload to `Drained`.
/// 4) Real forked, imported, and swarm member sessions (without manually nulling
///    SQL) resolve their effective digest and revoke cleanly instead of 409!
#[tokio::test]
async fn revocation_reconciler_one_way_latch_no_pool_deadlock_and_real_fork_import_swarm() {
    use std::sync::atomic::{AtomicBool, Ordering};

    struct FlakySlowBackend {
        inner: Arc<daimyo_launcher::FakeBackend>,
        fail_replace: Arc<AtomicBool>,
        delay_ms: u64,
    }

    #[async_trait::async_trait]
    impl daimyo_launcher::Backend for FlakySlowBackend {
        async fn start(
            &self,
            spec: &daimyo_launcher::LaunchSpec,
        ) -> Result<(daimyo_launcher::Handle, Url), daimyo_launcher::LaunchError> {
            self.inner.start(spec).await
        }
        async fn locate(
            &self,
            handle: &daimyo_launcher::Handle,
        ) -> Result<Option<Url>, daimyo_launcher::LaunchError> {
            self.inner.locate(handle).await
        }
        async fn exec_in_sidecar(
            &self,
            handle: &daimyo_launcher::Handle,
            args: &[String],
            timeout: Duration,
        ) -> Result<std::process::Output, daimyo_launcher::LaunchError> {
            self.inner.exec_in_sidecar(handle, args, timeout).await
        }
        async fn finish(
            &self,
            handle: &daimyo_launcher::Handle,
        ) -> Result<(), daimyo_launcher::LaunchError> {
            self.inner.finish(handle).await
        }
        async fn read_grants(
            &self,
            handle: &daimyo_launcher::Handle,
        ) -> Result<daimyo_types::grants::GrantsFile, daimyo_launcher::LaunchError> {
            if self.delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(self.delay_ms)).await;
            }
            self.inner.read_grants(handle).await
        }
        async fn replace_grants(
            &self,
            handle: &daimyo_launcher::Handle,
            grants: &daimyo_types::grants::GrantsFile,
        ) -> Result<(), daimyo_launcher::LaunchError> {
            if self.delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(self.delay_ms)).await;
            }
            if self.fail_replace.load(Ordering::SeqCst) {
                return Err(daimyo_launcher::LaunchError::Handle(
                    "transient replace_grants failure".into(),
                ));
            }
            self.inner.replace_grants(handle, grants).await
        }
    }

    let harness = Harness::new(Some(32)).await;
    let principal = harness.principal();

    // Enable sessions on AGENT so we can fork, import, and create swarm members.
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        let agent_spec = serde_json::to_value(daimyo_types::crd::AgentSpec {
            requirements: Vec::new(),
            trust: Default::default(),
            project: harness.project.clone(),
            description: None,
            contract: "v1".into(),
            image: Some("registry.example/a@sha256:1111111111111111111111111111111111111111111111111111111111111111".to_owned()),
            harness: None,
            resources: daimyo_types::crd::Resources {
                cpu: "500m".to_owned(),
                memory: "512Mi".to_owned(),
                workspace: "1Gi".to_owned(),
                requests: None,
            },
            operations: Vec::new(),
            config: None,
            grants: Vec::new(),
            calls: Vec::new(),
            sandboxes: Vec::new(),
            triggers: Vec::new(),
            sessions: Some(daimyo_types::crd::SessionsSpec {
                enabled: true,
                idle_ttl: None,
                max_lifetime: None,
                background_jobs: false,
                budget_usd: None,
                machine: None,
            }),
            memory: Vec::new(),
            mounts: Vec::new(),
            durability: None,
            endpoints: Default::default(),
            schedules: Vec::new(),
            git: None,
        })
        .unwrap();
        sqlx::query("UPDATE agents SET spec = $1 WHERE org_id = $2 AND name = $3")
            .bind(&agent_spec)
            .bind(harness.org.as_str())
            .bind(AGENT)
            .execute(&mut *conn)
            .await
            .unwrap();
    }

    let inner = Arc::new(daimyo_launcher::FakeBackend::new());
    let fail_replace = Arc::new(AtomicBool::new(true));
    let flaky = Arc::new(FlakySlowBackend {
        inner: inner.clone(),
        fail_replace: fail_replace.clone(),
        delay_ms: 40,
    });
    let base_deps = harness.deps(Duration::from_secs(30));
    let deps = Arc::new(daimyo_engine::EngineDeps {
        store: base_deps.store.clone(),
        live: None,
        backend: flaky.clone(),
        broker: base_deps.broker.clone(),
        archive: None,
        metrics: base_deps.metrics.clone(),
        a2a_http: base_deps.a2a_http.clone(),
        authz: base_deps.authz.clone(),
        cfg: base_deps.cfg.clone(),
        sandbox: None,
        workflow: None,
        search: base_deps.search.clone(),
    });
    let adm = Admission::new(deps.clone());

    // 1. Test transient fence failure + background reconciler recovery (New 2)
    //    AND 12 concurrent fence calls on the 10-connection pool (New 1)!
    let mut created_ids = Vec::new();
    let mut handles = Vec::new();
    for i in 0..12 {
        let mut req = harness.request(AGENT, json!({"n": i}));
        req.idempotency_key = format!("r3-pool-noconflict-{i}");
        let t = adm.create_task(&principal, &req).await.unwrap();
        let wl = daimyo_types::workload::Workload::Task(t.id.clone());
        let spec = daimyo_launcher::LaunchSpec {
            runtime: daimyo_launcher::Runtime::Pod,
            target: daimyo_launcher::LaunchTarget {
                workload: wl.clone(),
                org: harness.org.clone(),
                project: harness.project.clone(),
                agent: AgentName::new(AGENT).unwrap(),
            },
            image: "registry.example/a@sha256:1111111111111111111111111111111111111111111111111111111111111111".into(),
            resources: daimyo_types::crd::Resources {
                cpu: "500m".into(),
                memory: "512Mi".into(),
                workspace: "1Gi".into(),
                requests: None,
            },
            env: Default::default(),
            grants: daimyo_types::grants::GrantsFile::new(wl, Vec::new()),
            config_bundle: json!({}),
            deadline: chrono::Utc::now() + chrono::Duration::minutes(5),
            sidecar_image: "daimyo-sidecar:test".into(),
            namespace: "daimyo-tasks-seven30".into(),
            restore: None,
            journal_restore: None,
            files: None,
            memory_fetch: None,
            workspace_readonly_in_sidecar: false,
        readonly_input_slots: Vec::new(),
            mounts: Vec::new(),
            workspace: daimyo_launcher::WorkspaceVolume::EmptyDir,
            cache_affinity: None,
        };
        let (handle, _) = inner.start(&spec).await.unwrap();
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query("UPDATE tasks SET state = 'running', backend_handle = $2 WHERE id = $1")
            .bind(t.id.as_str())
            .bind(&handle.0)
            .execute(&mut *conn)
            .await
            .unwrap();
        created_ids.push((t.id, t.effective_grant_digest));
        handles.push(handle);
    }

    // Fire 12 concurrent `revoke_grants` while `fail_replace = true` and `delay_ms = 40`:
    // ALL 12 must complete cleanly with zero 10-connection pool deadlock, returning `Revoking`.
    let mut set = tokio::task::JoinSet::new();
    for (tid, digest) in &created_ids {
        let adm = Admission::new(deps.clone());
        let p = principal.clone();
        let tid = tid.clone();
        let digest = digest.clone();
        set.spawn(async move {
            adm.revoke_grants(
                &p,
                &tid,
                &daimyo_engine::RevokeGrants {
                    epoch: Some(1),
                    effective_digest: digest,
                },
                None,
            )
            .await
        });
    }
    while let Some(res) = set.join_next().await {
        let gs = res
            .unwrap()
            .expect("concurrent revoke must not deadlock pool");
        assert_eq!(
            gs.state,
            daimyo_store::grant_state::GrantDrainState::Revoking
        );
    }

    // Clear transient failure and start Engine -> background reconciler MUST
    // retry and converge all 12 `revoking` tasks to `Drained`!
    fail_replace.store(false, Ordering::SeqCst);
    let shutdown = CancellationToken::new();
    let engine = tokio::spawn(Engine::new(deps.clone()).run(shutdown.clone()));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let mut all_drained = true;
        for (tid, _) in &created_ids {
            let gs = adm.grant_state(&principal, tid, None).await.unwrap();
            if gs.state != daimyo_store::grant_state::GrantDrainState::Drained {
                all_drained = false;
                break;
            }
        }
        if all_drained {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "background reconciler did not drain pending revoking tasks"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    shutdown.cancel();
    let _ = engine.await;

    // 2. One-way latch: a stale non-revoked per-turn/policy `replace_grants`
    //    cannot overwrite a revoked pod's grants file!
    let stale_non_revoked = daimyo_types::grants::GrantsFile::new(
        daimyo_types::workload::Workload::Task(created_ids[0].0.clone()),
        Vec::new(),
    );
    assert!(
        inner
            .replace_grants(&handles[0], &stale_non_revoked)
            .await
            .is_err(),
        "one-way revocation latch must refuse overwriting revoked grants"
    );
    let pod0_grants = inner.read_grants(&handles[0]).await.unwrap();
    assert!(pod0_grants.revoked);

    // 3. Real fork, real import, and real swarm member sessions revoke cleanly
    //    without 409 (and without manually nulling digest in SQL)!
    let sessions = daimyo_engine::session::Sessions::new(deps.clone());

    // 3a. Real imported session (`Sessions::import`, open `cold` with 1 turn so it can be forked)
    let now = chrono::Utc::now();
    let imported = sessions
        .import(
            &principal,
            &daimyo_engine::session::ImportSessions {
                org: harness.org.clone(),
                project: harness.project.clone(),
                agent: AgentName::new(AGENT).unwrap(),
                operation: OperationName::new("say").unwrap(),
                sessions: vec![daimyo_engine::session::ImportSession {
                    created_at: now - chrono::Duration::minutes(5),
                    ended_at: None,
                    turns: vec![daimyo_engine::session::ImportTurn {
                        at: now - chrono::Duration::minutes(3),
                        prompt: "hi".into(),
                        reply: "hello".into(),
                    }],
                }],
                memory: Vec::new(),
            },
        )
        .await
        .expect("import session");
    let imported_id = &imported[0].id;

    // 3b. Real forked session (`Sessions::fork`) from a real parent session with 1 turn
    let parent = sessions
        .create(
            &principal,
            &daimyo_engine::session::CreateSession {
                org: harness.org.clone(),
                project: harness.project.clone(),
                agent: AgentName::new(AGENT).unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                idle_ttl: None,
                max_lifetime: None,
                message: Some(json!({"msg": "turn 1"})),
                files: Vec::new(),
                outcome: None,
                idempotency_key: "r3-real-parent".into(),
                trigger: TriggerKind::Api,
                memory: Vec::new(),
                key: None,
                on_closed: Default::default(),
                expected_revision: None,
                grant_scope: None,
                accounting: None,
            },
        )
        .await
        .expect("create parent session with turn 1");
    let forked = sessions
        .fork(
            &principal,
            &parent.id,
            &daimyo_engine::session::ForkSession {
                at_turn: Some(1),
                message: None,
                idempotency_key: "r3-real-fork".into(),
            },
        )
        .await
        .expect("fork session");
    let fork_gs = sessions
        .grant_state(&principal, &forked.id)
        .await
        .expect("fork grant_state");
    let fork_revoked = sessions
        .revoke_grants(
            &principal,
            &forked.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(fork_gs.epoch),
                effective_digest: fork_gs.effective_digest.clone(),
            },
        )
        .await
        .expect("real forked session must revoke cleanly, not 409");
    assert_eq!(
        fork_revoked.state,
        daimyo_store::grant_state::GrantDrainState::Drained
    );

    let imp_gs = sessions
        .grant_state(&principal, imported_id)
        .await
        .expect("import grant_state");
    let imp_revoked = sessions
        .revoke_grants(
            &principal,
            imported_id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(imp_gs.epoch),
                effective_digest: imp_gs.effective_digest.clone(),
            },
        )
        .await
        .expect("real imported session must revoke cleanly, not 409");
    assert_eq!(
        imp_revoked.state,
        daimyo_store::grant_state::GrantDrainState::Drained
    );

    // 3c. Real swarm member session (`Swarms::create`)
    let swarms = daimyo_engine::swarm::Swarms::new(deps.clone());
    let created_swarm = swarms
        .create(
            &principal,
            &daimyo_engine::swarm::CreateSwarm {
                org: harness.org.clone(),
                project: harness.project.clone(),
                ttl: Some(Duration::from_secs(3600)),
                budget_usd: None,
                accounting: None,
                member_turn_budget_usd: None,
                max_hops: None,
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![daimyo_engine::swarm::CreateSwarmMember {
                    alias: Some("worker".into()),
                    agent: AgentName::new(AGENT).unwrap(),
                    operation: OperationName::new("say").unwrap(),
                    endpoint: None,
                    idle_ttl: None,
                    memory: Vec::new(),
                    declared_memory: Vec::new(),
                    warm: false,
                    reply_to: None,
                    turn_budget_usd: None,
                    idempotency_key: None,
                }],
                idempotency_key: "r3-real-swarm".into(),
                key: None,
                on_closed: Default::default(),
                ..Default::default()
            },
        )
        .await
        .expect("create swarm with member");
    let member_sid = &created_swarm.members[0].session_id;
    let sw_gs = sessions
        .grant_state(&principal, member_sid)
        .await
        .expect("swarm member grant_state");
    let sw_revoked = sessions
        .revoke_grants(
            &principal,
            member_sid,
            &daimyo_engine::RevokeGrants {
                epoch: Some(sw_gs.epoch),
                effective_digest: sw_gs.effective_digest.clone(),
            },
        )
        .await
        .expect("real swarm member session must revoke cleanly, not 409");
    assert_eq!(
        sw_revoked.state,
        daimyo_store::grant_state::GrantDrainState::Drained
    );
}

/// R3 Final Blocker 1: a burst of slow-fencing revoking workloads (60 tasks with
/// 400 ms failing fences) MUST NOT delay adoption of an orphaned task, and a
/// legacy-sidecar revoking workload MUST NOT be re-fenced every tick during its
/// 60 s push drain window.
#[tokio::test]
async fn many_slow_revoking_workloads_do_not_delay_orphaned_task_adoption() {
    use daimyo_launcher::{Backend, Handle, LaunchError, LaunchSpec};
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct SlowReconcileBackend {
        inner: Arc<daimyo_launcher::FakeBackend>,
        slow_ids: Arc<HashSet<String>>,
        legacy_id: String,
        legacy_replace_calls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Backend for SlowReconcileBackend {
        async fn prepare_grants(
            &self,
            target: &daimyo_launcher::LaunchTarget,
        ) -> Result<daimyo_types::grants::SecretBinding, LaunchError> {
            self.inner.prepare_grants(target).await
        }
        async fn grant_binding(
            &self,
            handle: &Handle,
        ) -> Result<daimyo_types::grants::SecretBinding, LaunchError> {
            self.inner.grant_binding(handle).await
        }
        async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
            self.inner.start(spec).await
        }
        async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
            self.inner.locate(handle).await
        }
        async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
            self.inner.finish(handle).await
        }
        async fn exec_in_sidecar(
            &self,
            handle: &Handle,
            args: &[String],
            timeout: Duration,
        ) -> Result<std::process::Output, LaunchError> {
            self.inner.exec_in_sidecar(handle, args, timeout).await
        }
        async fn read_grants(
            &self,
            handle: &Handle,
        ) -> Result<daimyo_types::grants::GrantsFile, LaunchError> {
            self.inner.read_grants(handle).await
        }
        async fn replace_grants(
            &self,
            handle: &Handle,
            grants: &daimyo_types::grants::GrantsFile,
        ) -> Result<(), LaunchError> {
            let task_id = handle
                .0
                .get("task")
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            if task_id == self.legacy_id {
                self.legacy_replace_calls.fetch_add(1, Ordering::SeqCst);
                return Err(LaunchError::LegacyRevocationNotDrained);
            }
            if self.slow_ids.contains(task_id) {
                tokio::time::sleep(Duration::from_millis(400)).await;
                return Err(LaunchError::Handle("injected slow apiserver fence".into()));
            }
            self.inner.replace_grants(handle, grants).await
        }
    }

    let harness = Harness::new(Some(100)).await;
    let principal = harness.principal();
    let base_deps = harness.deps(Duration::from_secs(30));
    let adm_seed = Admission::new(base_deps.clone());

    let mut slow_ids = HashSet::new();
    for i in 0..60 {
        let mut req = harness.request(AGENT, json!({"n": i}));
        req.idempotency_key = format!("r3-slow-revoking-{i}");
        let created = adm_seed.create_task(&principal, &req).await.unwrap();
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query(
            "UPDATE tasks \
             SET state = 'running', \
                 backend_handle = $2, \
                 lease_owner = 'other-live-replica', \
                 lease_expires_at = now() + interval '5 minutes', \
                 grant_revoked_epoch = 1, \
                 grant_drain_state = 'revoking', \
                 grant_revoked_at = now() \
             WHERE id = $1",
        )
        .bind(created.id.as_str())
        .bind(json!({"task": created.id.as_str()}))
        .execute(&mut *conn)
        .await
        .unwrap();
        slow_ids.insert(created.id.to_string());
    }

    // Seed 1 legacy-sidecar revoking task.
    let mut legacy_req = harness.request(AGENT, json!({"legacy": true}));
    legacy_req.idempotency_key = "r3-legacy-revoking-cooldown".into();
    let legacy_task = adm_seed.create_task(&principal, &legacy_req).await.unwrap();
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query(
            "UPDATE tasks \
             SET state = 'running', \
                 backend_handle = $2, \
                 lease_owner = 'other-live-replica', \
                 lease_expires_at = now() + interval '5 minutes', \
                 grant_revoked_epoch = 1, \
                 grant_drain_state = 'revoking', \
                 grant_revoked_at = now() \
             WHERE id = $1",
        )
        .bind(legacy_task.id.as_str())
        .bind(json!({"task": legacy_task.id.as_str()}))
        .execute(&mut *conn)
        .await
        .unwrap();
    }

    // Seed 1 orphaned task with an expired lease waiting for adoption.
    let mut orphan_req = harness.request(AGENT, json!({"orphan": true}));
    orphan_req.idempotency_key = "r3-orphaned-task".into();
    let orphan_task = adm_seed.create_task(&principal, &orphan_req).await.unwrap();
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query(
            "UPDATE tasks \
             SET state = 'running', \
                 backend_handle = $2, \
                 lease_owner = 'dead-replica', \
                 lease_expires_at = now() - interval '10 seconds' \
             WHERE id = $1",
        )
        .bind(orphan_task.id.as_str())
        .bind(json!({"task": orphan_task.id.as_str()}))
        .execute(&mut *conn)
        .await
        .unwrap();
    }

    let legacy_replace_calls = Arc::new(AtomicUsize::new(0));
    let backend = Arc::new(SlowReconcileBackend {
        inner: Arc::new(daimyo_launcher::FakeBackend::new()),
        slow_ids: Arc::new(slow_ids),
        legacy_id: legacy_task.id.to_string(),
        legacy_replace_calls: Arc::clone(&legacy_replace_calls),
    });
    let deps = Arc::new(daimyo_engine::EngineDeps {
        store: base_deps.store.clone(),
        live: None,
        backend,
        broker: base_deps.broker.clone(),
        archive: None,
        metrics: base_deps.metrics.clone(),
        a2a_http: base_deps.a2a_http.clone(),
        authz: base_deps.authz.clone(),
        cfg: base_deps.cfg.clone(),
        sandbox: None,
        workflow: None,
        search: base_deps.search.clone(),
    });

    let started = tokio::time::Instant::now();
    let shutdown = CancellationToken::new();
    let engine = tokio::spawn(Engine::new(deps.clone()).run(shutdown.clone()));

    let adopt_deadline = started + Duration::from_secs(3);
    loop {
        let mut conn = harness.store.engine_conn().await.unwrap();
        let (owner, state): (Option<String>, String) =
            sqlx::query_as("SELECT lease_owner, state FROM tasks WHERE id = $1")
                .bind(orphan_task.id.as_str())
                .fetch_one(&mut *conn)
                .await
                .unwrap();
        if owner.as_deref() == Some(deps.cfg.replica_id.as_str()) || state != "running" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < adopt_deadline,
            "orphaned task adoption was delayed >3s by slow revoking workloads (owner={owner:?}, state={state})"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let adopted_in = started.elapsed();
    assert!(
        adopted_in < Duration::from_secs(3),
        "orphaned task took too long to adopt: {adopted_in:?}"
    );

    // Let the reconciler tick multiple times over ~1s and verify the legacy
    // workload is NOT re-fenced on every tick during its 60s drain window.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let legacy_calls = legacy_replace_calls.load(Ordering::SeqCst);
    assert!(
        legacy_calls <= 2,
        "legacy revoking workload must not be re-fenced every tick; got {legacy_calls} calls in 1s"
    );

    shutdown.cancel();
    let _ = engine.await;
}

/// R3 Follow-up 1: verifies `Supervisor::persist_handle_if_not_revoked` catches a
/// concurrent `:revoke-grants` landing during the post-start scoped `replace_grants`
/// install (after `revoked_during_start`, before handle persistence) and immediately
/// aborts the launch without persisting `backend_handle` or entering `Running`.
#[tokio::test]
async fn persist_handle_if_not_revoked_aborts_when_revoked_during_scoped_install() {
    use daimyo_launcher::{Backend, Handle, LaunchError, LaunchSpec};
    use std::sync::atomic::{AtomicBool, Ordering};

    struct PersistCheckRaceBackend {
        inner: Arc<daimyo_launcher::FakeBackend>,
        entered_scoped_replace: Arc<tokio::sync::Notify>,
        release_scoped_replace: Arc<tokio::sync::Notify>,
        paused_once: AtomicBool,
        last_installed_grants: Arc<std::sync::Mutex<Option<daimyo_types::grants::GrantsFile>>>,
    }

    #[async_trait::async_trait]
    impl Backend for PersistCheckRaceBackend {
        async fn prepare_grants(
            &self,
            target: &daimyo_launcher::LaunchTarget,
        ) -> Result<daimyo_types::grants::SecretBinding, LaunchError> {
            self.inner.prepare_grants(target).await
        }
        async fn grant_binding(
            &self,
            handle: &Handle,
        ) -> Result<daimyo_types::grants::SecretBinding, LaunchError> {
            self.inner.grant_binding(handle).await
        }
        async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
            self.inner.start(spec).await
        }
        async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
            self.inner.locate(handle).await
        }
        async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
            self.inner.finish(handle).await
        }
        async fn exec_in_sidecar(
            &self,
            handle: &Handle,
            args: &[String],
            timeout: Duration,
        ) -> Result<std::process::Output, LaunchError> {
            self.inner.exec_in_sidecar(handle, args, timeout).await
        }
        async fn read_grants(
            &self,
            handle: &Handle,
        ) -> Result<daimyo_types::grants::GrantsFile, LaunchError> {
            self.inner.read_grants(handle).await
        }
        async fn replace_grants(
            &self,
            handle: &Handle,
            grants: &daimyo_types::grants::GrantsFile,
        ) -> Result<(), LaunchError> {
            if !grants.revoked
                && grants.has_scoped_git_write()
                && !self.paused_once.swap(true, Ordering::SeqCst)
            {
                self.entered_scoped_replace.notify_one();
                self.release_scoped_replace.notified().await;
            }
            let res = self.inner.replace_grants(handle, grants).await;
            if res.is_ok() {
                *self.last_installed_grants.lock().unwrap() = Some(grants.clone());
            }
            res
        }
        async fn sidecar_supports_scoped_git(&self, handle: &Handle) -> Result<bool, LaunchError> {
            self.inner.sidecar_supports_scoped_git(handle).await
        }
    }

    let harness = Harness::new(None).await;
    let principal = harness.principal();

    // Seed a scoped-git agent so `supervisor.rs` runs post-start `replace_grants`
    // right before `persist_handle_if_not_revoked`.
    let scoped_agent = "persist-check-scoped";
    {
        let mut conn = harness.store.engine_conn().await.unwrap();
        let compiled_val = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT compiled FROM revisions WHERE org_id = $1 AND agent = $2 AND id = 'r-1'",
        )
        .bind(harness.org.as_str())
        .bind(AGENT)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        let mut compiled: daimyo_config::CompiledRevision =
            serde_json::from_value(compiled_val).unwrap();
        compiled.grants = vec![daimyo_types::crd::GrantSpec {
            name: "repo".into(),
            model: None,
            git: Some(daimyo_types::crd::GitGrant {
                repo: "seven30/routefit".into(),
                access: daimyo_types::crd::GitAccess::Write,
                refs: Some(vec!["refs/heads/cicada/*".into()]),
                expected_old_sha: None,
                fast_forward_only: false,
                allow_push_options: None,
            }),
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }];
        let agent_spec = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT spec FROM agents WHERE org_id = $1 AND name = $2",
        )
        .bind(harness.org.as_str())
        .bind(AGENT)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        daimyo_store::agents::upsert(
            &mut conn,
            harness.org.as_str(),
            harness.project.as_str(),
            scoped_agent,
            &agent_spec,
            1,
            daimyo_store::mirror::Origin::Crd,
        )
        .await
        .unwrap();
        daimyo_store::revisions::insert(
            &mut conn,
            harness.org.as_str(),
            scoped_agent,
            "r-1",
            "hash-persist-check-1",
            &serde_json::to_value(&compiled).unwrap(),
        )
        .await
        .unwrap();
        daimyo_store::revisions::set_ready(
            &mut conn,
            harness.org.as_str(),
            scoped_agent,
            "r-1",
            true,
            &json!([]),
        )
        .await
        .unwrap();
        daimyo_store::endpoints::upsert(
            &mut conn,
            harness.org.as_str(),
            scoped_agent,
            "stable",
            "r-1",
            None,
            None,
        )
        .await
        .unwrap();
    }

    let entered_scoped_replace = Arc::new(tokio::sync::Notify::new());
    let release_scoped_replace = Arc::new(tokio::sync::Notify::new());
    let last_grants = Arc::new(std::sync::Mutex::new(None));
    let backend = Arc::new(PersistCheckRaceBackend {
        inner: Arc::new(daimyo_launcher::FakeBackend::new()),
        entered_scoped_replace: Arc::clone(&entered_scoped_replace),
        release_scoped_replace: Arc::clone(&release_scoped_replace),
        paused_once: AtomicBool::new(false),
        last_installed_grants: Arc::clone(&last_grants),
    });

    let base_deps = harness.deps(Duration::from_secs(30));
    let secrets = StaticSecrets::new().insert("orgs/seven30/gitlab", "token", "glpat-persist");
    let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([harness.org.clone()]));
    let issuer = Arc::new(TaskTokenIssuer::new(
        Url::parse("https://daimyo.test").expect("url"),
        signer,
    ));
    let broker = Arc::new(Broker::new(
        harness.keys.clone(),
        issuer,
        BrokerConfig::new(
            Url::parse("http://litellm.test").expect("url"),
            Url::parse("http://daimyo.test").expect("url"),
            Url::parse("https://git.test").expect("url"),
        ),
        Arc::new(secrets),
    ));
    let deps = Arc::new(daimyo_engine::EngineDeps {
        store: base_deps.store.clone(),
        live: None,
        backend,
        broker,
        archive: None,
        metrics: base_deps.metrics.clone(),
        a2a_http: base_deps.a2a_http.clone(),
        authz: base_deps.authz.clone(),
        cfg: base_deps.cfg.clone(),
        sandbox: None,
        workflow: None,
        search: base_deps.search.clone(),
    });
    let adm = Admission::new(deps.clone());

    let mut req = harness.request(scoped_agent, json!({"n": 1}));
    req.idempotency_key = "r3-persist-handle-check-1".into();
    let created = adm.create_task(&principal, &req).await.unwrap();

    let shutdown = CancellationToken::new();
    let engine = tokio::spawn(Engine::new(deps.clone()).run(shutdown.clone()));

    // Wait until the supervisor is past `revoked_during_start` and paused
    // right inside post-start `replace_grants(&handle, &full_grants)`.
    tokio::time::timeout(Duration::from_secs(10), entered_scoped_replace.notified())
        .await
        .expect("supervisor reached scoped replace_grants");

    // Revoke grants while `backend_handle` is still NULL and the supervisor
    // holds its lease, so `revoke_grants` marks `revoking` without fencing yet.
    let rev = adm
        .revoke_grants(
            &principal,
            &created.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(1),
                effective_digest: created.effective_grant_digest.clone(),
            },
            None,
        )
        .await
        .expect("revoke during scoped replace_grants");
    assert_eq!(
        rev.state,
        daimyo_store::grant_state::GrantDrainState::Revoking
    );

    // Resume `replace_grants`: `persist_handle_if_not_revoked` MUST detect the
    // revocation under `FOR UPDATE`, refuse to persist `backend_handle`, fence
    // the pod back to `revoked: true`, and end the task `Failed` (never Running).
    release_scoped_replace.notify_one();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let final_view = loop {
        let view = adm.get(&principal, &created.id).await.unwrap();
        if view.state.is_terminal() {
            break view;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "task did not terminate after persist_handle_if_not_revoked abort"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(
        final_view.state,
        TaskState::Failed,
        "task revoked before handle persistence must fail start, not succeed: {final_view:?}"
    );
    assert!(
        final_view
            .failure_message
            .as_deref()
            .unwrap_or_default()
            .contains("revoked during launch"),
        "expected revoked-during-launch failure message, got {:?}",
        final_view.failure_message
    );
    let persisted_handle: Option<serde_json::Value> = {
        let mut conn = harness.store.engine_conn().await.unwrap();
        sqlx::query_scalar("SELECT backend_handle FROM tasks WHERE id = $1")
            .bind(created.id.as_str())
            .fetch_one(&mut *conn)
            .await
            .unwrap()
    };
    assert!(
        persisted_handle.is_none(),
        "persist_handle_if_not_revoked must NOT persist backend_handle after concurrent revocation: {persisted_handle:?}"
    );
    let final_grants = last_grants
        .lock()
        .unwrap()
        .clone()
        .expect("replace_grants observed");
    assert!(
        final_grants.revoked && final_grants.grants.is_empty(),
        "pod must be re-fenced to revoked after persist_handle_if_not_revoked rejects: {final_grants:?}"
    );

    shutdown.cancel();
    let _ = engine.await;
}

/// Many launches prepared at once share few database connections. None may sit
/// on one while its lease renewal waits for another.
#[tokio::test]
async fn many_launches_at_once_leave_each_other_connections() {
    let harness = Harness::new(Some(40)).await;
    let admission = harness.admission(LEASE_TTL);
    let mut tasks = Vec::new();
    for _ in 0..40 {
        let request = harness.request(AGENT, json!({}));
        let created = admission.create_task(&harness.principal(), &request).await;
        tasks.push(created.expect("admitted").id);
    }
    let (engine, shutdown) = start_engine(harness.deps(Duration::from_secs(30)));
    let started = std::time::Instant::now();
    for task in &tasks {
        assert_eq!(harness.terminal(task).await.state, TaskState::Succeeded);
    }
    let took = started.elapsed();
    shutdown.cancel();
    engine.await.expect("stops");
    println!("40 launches in {took:?}");
}

/// One place for all turns. A caller that waits for the agent it called leaves
/// it the place, so the two cannot block each other; a third waits until both
/// are done, past its own deadline, and goes in the order of its priority.
#[tokio::test]
async fn a_caller_leaves_its_place_to_the_agent_it_waits_for() {
    let harness = Harness::new(None).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let object = json!({"type":"object"});
    seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        "caller",
        object,
        vec!["marrow.say".into()],
    )
    .await;
    sqlx::query("UPDATE orgs SET spec = spec || $1")
        .bind(json!({"leaseGroups": {"agents": {
            "capacity": 1, "projects": [harness.project.as_str()], "lifetime": "turn"}}}))
        .execute(&mut *tx)
        .await
        .expect("group");
    tx.commit().await.expect("seed");
    let deps = harness.deps_with_backend_and_authz(
        LEASE_TTL,
        harness.backend.clone() as Arc<dyn Backend>,
        harness.permitting_task_invoke(),
    );
    let admission = Admission::new(deps.clone());
    let stop_filler = CancellationToken::new();
    tokio::spawn(daimyo_engine::places::run(
        deps.clone(),
        stop_filler.clone(),
    ));
    let (engine, shutdown) = start_engine(deps);
    let user = harness.principal();
    let parent = admission
        .create_task(&user, &harness.request("caller", json!({"sleepMs": 4_000})))
        .await
        .expect("parent");
    until_state(&harness, &parent.id, TaskState::Running).await;
    let mut late = harness.request(AGENT, json!({}));
    // Far longer than a launch takes: what is left after the grant is this.
    late.deadline = Some(Duration::from_secs(300));
    let late = admission.create_task(&user, &late).await.expect("late");
    let urgent = admission
        .create_task(&user, &harness.request(AGENT, json!({})))
        .await
        .expect("urgent");
    let mut in_line = 0;
    for _ in 0..200 {
        let mut tx = harness.store.engine_tx().await.expect("tx");
        in_line = sqlx::query_scalar("SELECT count(*) FROM leases WHERE status = 'waiting'")
            .fetch_one(&mut *tx)
            .await
            .expect("count");
        if in_line == 2 {
            break;
        }
        drop(tx);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(in_line, 2i64);
    age_wait(&harness, &late.id, Duration::from_secs(600)).await;
    assert!(
        harness.row(&late.id).await.deadline < pg_now(&harness).await,
        "the wait outlasted the run budget"
    );
    let rank = serde_json::from_value(json!({"priority": 1})).unwrap();
    admission
        .rank(&user, &urgent.id, &rank)
        .await
        .expect("ranked");
    let caller = Principal::Workload {
        trust: Default::default(),
        org: harness.org.clone(),
        project: harness.project.clone(),
        agent: AgentName::new("caller").unwrap(),
        workload: Workload::Task(parent.id.clone()),
        revision: RevisionId::from_number(1).unwrap(),
        act: None,
        swarm: None,
    };
    let denied = admission.rank(&caller, &parent.id, &rank).await;
    assert_eq!(denied.unwrap_err().kind, ProblemKind::PolicyDenied);
    let child = admission
        .create_task(&caller, &harness.request(AGENT, json!({})))
        .await
        .expect("child");
    let child = harness.terminal(&child.id).await;
    let (urgent, late) = (
        harness.terminal(&urgent.id).await,
        harness.terminal(&late.id).await,
    );
    let parent = harness.terminal(&parent.id).await;
    shutdown.cancel();
    stop_filler.cancel();
    engine.await.expect("stops");
    for task in [&parent, &child, &urgent, &late] {
        assert_eq!(task.state, TaskState::Succeeded, "{task:?}");
    }
    assert!(child.ended_at < parent.ended_at);
    if urgent.ended_at >= late.ended_at {
        async fn task_detail(tx: &mut PgConnection, id: &str) -> String {
            #[derive(sqlx::FromRow)]
            struct TaskDetailRow {
                id: String,
                state: String,
                priority: Option<i16>,
                created_at: chrono::DateTime<chrono::Utc>,
                ended_at: Option<chrono::DateTime<chrono::Utc>>,
                queue_started: Option<bool>,
                queue_waited_secs: Option<i64>,
            }
            let row: TaskDetailRow = sqlx::query_as(
                "SELECT id, state, priority, created_at, ended_at, queue_started, queue_waited_secs
                 FROM tasks WHERE id = $1",
            )
            .bind(id)
            .fetch_one(&mut *tx)
            .await
            .expect("task row");
            let running_at: Option<String> = sqlx::query_scalar(
                "SELECT event->>'time' FROM outbox
                 WHERE event->>'type' = 'daimyo.task.state.v1'
                   AND event->>'subject' LIKE '%' || $1
                   AND event->'data'->>'state' = 'running'
                 ORDER BY id LIMIT 1",
            )
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .expect("running event");
            format!(
                "id={} state={} priority={:?} created_at={} running_at={:?} ended_at={:?} queue_started={:?} queue_waited_secs={:?}",
                row.id,
                row.state,
                row.priority,
                row.created_at,
                running_at,
                row.ended_at,
                row.queue_started,
                row.queue_waited_secs
            )
        }
        let mut tx = harness.store.engine_tx().await.expect("tx");
        let urgent_detail = task_detail(&mut tx, &urgent.id).await;
        let late_detail = task_detail(&mut tx, &late.id).await;
        let parent_detail = task_detail(&mut tx, &parent.id).await;
        let child_detail = task_detail(&mut tx, &child.id).await;
        panic!(
            "priority goes first:\n  urgent: {urgent_detail}\n  late:   {late_detail}\n  parent: {parent_detail}\n  child:  {child_detail}"
        );
    }
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM leases")
        .fetch_one(&mut *tx)
        .await
        .expect("count");
    assert_eq!(left, 0);
}

async fn until_state(harness: &Harness, task: &TaskId, state: TaskState) {
    for _ in 0..200 {
        if harness.row(task).await.state == state {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{task} never reached {state:?}");
}

/// Puts the project's turns into a group and starts the loop that gives its
/// places out.
async fn limit_turns(
    harness: &Harness,
    projects: Value,
    capacity: u32,
) -> tokio_util::sync::DropGuard {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE orgs SET spec = spec || $1")
        .bind(json!({"leaseGroups": {"agents": {
            "capacity": capacity, "projects": projects, "lifetime": "turn"}}}))
        .execute(&mut *tx)
        .await
        .expect("group");
    tx.commit().await.expect("group");
    let stop = CancellationToken::new();
    let filler = daimyo_engine::places::run(harness.deps(LEASE_TTL), stop.clone());
    tokio::spawn(filler);
    stop.drop_guard()
}

async fn places_in(harness: &Harness, status: &str) -> i64 {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    sqlx::query_scalar("SELECT count(*) FROM leases WHERE status = $1")
        .bind(status)
        .fetch_one(&mut *tx)
        .await
        .expect("count")
}

async fn until_places(harness: &Harness, status: &str, n: i64) {
    for _ in 0..200 {
        if places_in(harness, status).await == n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "{} places are {status}, not {n}",
        places_in(harness, status).await
    );
}

/// The server stops with a turn in line, with a place it has not used yet, and
/// at work. Whatever comes next, a restart, a cancel or a lost runner, the turn
/// ends as it would without a group, and its place is free for the next.
#[tokio::test]
async fn a_place_survives_a_restart_and_ends_with_its_turn() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum At {
        InLine,
        Granted,
        Running,
    }
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Then {
        GoesOn,
        Canceled,
        RunnerLost,
    }
    use At::*;
    use Then::*;
    for (at, then, ends) in [
        (InLine, GoesOn, TaskState::Succeeded),
        (InLine, Canceled, TaskState::Canceled),
        (Granted, GoesOn, TaskState::Succeeded),
        (Granted, Canceled, TaskState::Canceled),
        (Running, GoesOn, TaskState::Succeeded),
        (Running, Canceled, TaskState::Canceled),
        (Running, RunnerLost, TaskState::Lost),
    ] {
        let harness = Harness::new(None).await;
        let projects = json!([harness.project.as_str()]);
        let filler = limit_turns(&harness, projects, 1).await;
        let admission = harness.admission(LEASE_TTL);
        let user = harness.principal();
        let mut filler = Some(filler);
        if at == InLine {
            // Nobody gives places out until the server is back.
            filler = None;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let task = admission
            .create_task(&user, &harness.request(AGENT, json!({"sleepMs": 1_500})))
            .await
            .expect("admitted")
            .id;
        match at {
            InLine => assert_eq!(places_in(&harness, "waiting").await, 1),
            Granted => until_places(&harness, "held", 1).await,
            Running => {
                let (engine, _shutdown) = start_engine(harness.deps(LEASE_TTL));
                harness.wait_for_state(&task, TaskState::Running).await;
                engine.abort();
                let _ = engine.await;
            }
        }
        match then {
            GoesOn => {}
            Canceled => {
                admission.cancel(&user, &task, None).await.expect("cancel");
            }
            RunnerLost => harness.backend.vanish(),
        }
        if filler.is_none() {
            let projects = json!([harness.project.as_str()]);
            filler = Some(limit_turns(&harness, projects, 1).await);
        }
        let (engine, shutdown) = start_engine(harness.deps(LEASE_TTL));
        let row = harness.terminal(&task).await;
        assert_eq!(row.state, ends, "{at:?} {then:?}: {row:?}");
        assert_eq!(places_in(&harness, "waiting").await, 0, "{at:?} {then:?}");
        assert_eq!(places_in(&harness, "held").await, 0, "{at:?} {then:?}");
        shutdown.cancel();
        engine.await.expect("stops");
        drop(filler);
    }
}

/// A supervisor whose claim was taken over while it waited in line does not
/// begin the turn, whose deadline the newer claim's supervisor has read.
#[tokio::test]
async fn a_lost_claim_does_not_begin_the_turn() {
    let harness = Harness::new(None).await;
    let _filler = limit_turns(&harness, json!([harness.project.as_str()]), 0).await;
    let admission = harness.admission(LEASE_TTL);
    let request = harness.request(AGENT, json!({}));
    let task = admission
        .create_task(&harness.principal(), &request)
        .await
        .expect("admitted")
        .id;
    let (engine, shutdown) = start_engine(harness.deps(Duration::from_secs(30)));
    let mut claimed = false;
    for _ in 0..100 {
        claimed = harness.row(&task).await.lease_owner.is_some();
        if claimed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(claimed);
    tokio::time::sleep(Duration::from_millis(200)).await;
    // The claim and the grant change in one step, so the old one sees both.
    let mut tx = harness.store.engine_tx().await.expect("tx");
    for sql in [
        "UPDATE tasks SET lease_owner = 'other#1', lease_expires_at = now() + interval '1 hour'
         WHERE id = $1",
        "UPDATE leases SET status = 'held' WHERE holder_task_id = $1",
    ] {
        sqlx::query(sql)
            .bind(task.as_str())
            .execute(&mut *tx)
            .await
            .expect("takeover");
    }
    daimyo_store::log_wake::notify_task(&mut tx, task.as_str())
        .await
        .expect("wake");
    tx.commit().await.expect("takeover");
    let deadline = harness.row(&task).await.deadline;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(harness.row(&task).await.deadline, deadline);
    let mut tx = harness.store.engine_tx().await.expect("tx");
    assert!(
        daimyo_store::lease_groups::waits(&mut tx, &task)
            .await
            .expect("place")
    );
    drop(tx);
    shutdown.cancel();
    engine.await.expect("stops");
}

/// 200 requests at once, for an org that may run ten tasks: none is refused
/// for waiting, no more than ten run, and all of them do.
#[tokio::test]
async fn two_hundred_requests_wait_in_line() {
    let harness = Harness::new(Some(10)).await;
    let _filler = limit_turns(&harness, json!([harness.project.as_str()]), 10).await;
    let admission = harness.admission(LEASE_TTL);
    let user = harness.principal();
    for n in 0..200 {
        let request = harness.request(AGENT, json!({}));
        let created = admission.create_task(&user, &request).await;
        created.unwrap_or_else(|problem| panic!("request {n}: {problem:?}"));
    }
    let (engine, shutdown) = start_engine(harness.deps(Duration::from_secs(30)));
    let mut most = 0;
    let started = std::time::Instant::now();
    loop {
        let held = places_in(&harness, "held").await;
        most = most.max(held);
        if held == 0 && places_in(&harness, "waiting").await == 0 {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(120), "{held} held");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    println!("200 turns through 10 places in {:?}", started.elapsed());
    shutdown.cancel();
    engine.await.expect("stops");
    assert_eq!(most, 10);
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let done: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks WHERE state = 'succeeded'")
        .fetch_one(&mut *tx)
        .await
        .expect("count");
    assert_eq!(done, 200);
}

/// A project outside the group: no place, no wait, and the task quota refuses
/// as before.
#[tokio::test]
async fn a_project_without_a_group_is_as_before() {
    let harness = Harness::new(Some(1)).await;
    let _filler = limit_turns(&harness, json!(["another"]), 1).await;
    let admission = harness.admission(LEASE_TTL);
    let user = harness.principal();
    let request = harness.request(AGENT, json!({"sleepMs": 500}));
    let task = admission.create_task(&user, &request).await.expect("first");
    let refused = admission
        .create_task(&user, &harness.request(AGENT, json!({})))
        .await
        .expect_err("over the quota");
    assert_eq!(refused.kind, ProblemKind::QuotaExceeded);
    let deadline = harness.row(&task.id).await.deadline;
    let (engine, shutdown) = start_engine(harness.deps(LEASE_TTL));
    harness.wait_for_state(&task.id, TaskState::Running).await;
    assert_eq!(places_in(&harness, "held").await, 0);
    let row = harness.terminal(&task.id).await;
    shutdown.cancel();
    engine.await.expect("stops");
    assert_eq!((row.state, row.deadline), (TaskState::Succeeded, deadline));
}

/// A launch that is prepared for longer than the lease keeps both its lease and
/// its place: each task starts once, and never two at a time.
#[tokio::test]
async fn a_slow_launch_keeps_its_place() {
    let harness = Harness::new(None).await;
    let _filler = limit_turns(&harness, json!([harness.project.as_str()]), 1).await;
    let mut backend = ScriptedBackend::new(Mode::Echo).await;
    backend.discard_takes = LEASE_TTL * 3;
    let backend = Arc::new(backend);
    let deps = harness.deps_with_backend(LEASE_TTL, backend.clone());
    let admission = Admission::new(deps.clone());
    let mut tasks = Vec::new();
    for _ in 0..2 {
        let input = json!({"mode": "echo", "nonce": ulid::Ulid::generate().to_string()});
        let created = admission
            .create_task(&harness.principal(), &harness.request(AGENT, input))
            .await
            .expect("admitted");
        tasks.push(created.id);
    }
    let (engine, shutdown) = start_engine(deps);
    until_places(&harness, "held", 1).await;
    while places_in(&harness, "held").await + places_in(&harness, "waiting").await > 0 {
        assert!(places_in(&harness, "held").await <= 1);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for task in &tasks {
        assert_eq!(harness.terminal(task).await.state, TaskState::Succeeded);
    }
    shutdown.cancel();
    engine.await.expect("stops");
    assert_eq!(backend.count("start"), 2, "each was launched once");
}

/// A backend serving a recording [`ScriptedAgent`] that captures every
/// `LaunchSpec.deadline` and `TaskMessage.task.deadline`.
struct DeadlineCaptureBackend {
    agent: ScriptedAgent,
    messages: Arc<Mutex<Vec<daimyo_types::contract::TaskMessage>>>,
    launch_deadlines: Mutex<std::collections::BTreeMap<String, Vec<chrono::DateTime<chrono::Utc>>>>,
    /// When armed, the first `start` call cancels this token and returns a
    /// capacity error so the supervisor releases its lease before recording a
    /// backend handle (exercising adoption/re-claim after `Standing::Begun`).
    interrupt_first_start: Mutex<Option<CancellationToken>>,
}

impl DeadlineCaptureBackend {
    async fn new(
        interrupt_first_start: Option<CancellationToken>,
    ) -> (
        Arc<Self>,
        Arc<Mutex<Vec<daimyo_types::contract::TaskMessage>>>,
    ) {
        let messages = Arc::new(Mutex::new(Vec::new()));
        let (agent, seen) = ScriptedAgent::spawn_recording(messages.clone()).await;
        (
            Arc::new(Self {
                agent,
                messages,
                launch_deadlines: Mutex::new(std::collections::BTreeMap::new()),
                interrupt_first_start: Mutex::new(interrupt_first_start),
            }),
            seen,
        )
    }

    fn launch_deadlines(&self, task: &TaskId) -> Vec<chrono::DateTime<chrono::Utc>> {
        self.launch_deadlines
            .lock()
            .expect("lock")
            .get(task.as_str())
            .cloned()
            .unwrap_or_default()
    }

    fn message_deadlines(&self, task: &TaskId) -> Vec<chrono::DateTime<chrono::Utc>> {
        self.messages
            .lock()
            .expect("lock")
            .iter()
            .filter(|msg| &msg.task.id == task)
            .map(|msg| msg.task.deadline)
            .collect()
    }
}

#[async_trait]
impl Backend for DeadlineCaptureBackend {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.launch_deadlines
            .lock()
            .expect("lock")
            .entry(spec.target.workload.to_string())
            .or_default()
            .push(spec.deadline);
        if let Some(shutdown) = self.interrupt_first_start.lock().expect("lock").take() {
            shutdown.cancel();
            return Err(LaunchError::Capacity("simulated re-claim".to_owned()));
        }
        Ok((
            Handle(json!({"task": "deadline-capture"})),
            self.agent.url().clone(),
        ))
    }

    async fn locate(&self, _handle: &Handle) -> Result<Option<Url>, LaunchError> {
        Ok(Some(self.agent.url().clone()))
    }

    async fn finish(&self, _handle: &Handle) -> Result<(), LaunchError> {
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        _handle: &Handle,
        _argv: &[String],
        _timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        Ok(std::process::Output {
            status: std::process::ExitStatus::default(),
            stdout: Vec::new(),
            stderr: Vec::new(),
        })
    }

    async fn replace_grants(
        &self,
        _handle: &Handle,
        _grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        Ok(())
    }
}

async fn pg_now(harness: &Harness) -> chrono::DateTime<chrono::Utc> {
    let mut conn = harness.store.engine_conn().await.expect("conn");
    sqlx::query_scalar("SELECT now()")
        .fetch_one(&mut *conn)
        .await
        .expect("now")
}

async fn set_turn_group_capacity(harness: &Harness, projects: Value, capacity: u32) {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE orgs SET spec = spec || $1")
        .bind(json!({"leaseGroups": {"agents": {
            "capacity": capacity, "projects": projects, "lifetime": "turn"}}}))
        .execute(&mut *tx)
        .await
        .expect("update capacity");
    daimyo_store::log_wake::notify_work(&mut tx, daimyo_store::lease_groups::WAKE_TOPIC)
        .await
        .expect("wake");
    tx.commit().await.expect("commit");
}

async fn grant_expiries(harness: &Harness, task: &TaskId) -> Vec<chrono::DateTime<chrono::Utc>> {
    let mut conn = harness.store.engine_conn().await.expect("conn");
    sqlx::query_scalar("SELECT expires_at FROM grants_issued WHERE workload_id = $1 ORDER BY id")
        .bind(task.as_str())
        .fetch_all(&mut *conn)
        .await
        .expect("grants")
}

/// Waits until a supervisor holds the task and its place waits, then makes that
/// wait `by` longer than it was. The task's creation, its deadline and the
/// place's creation move back together, so the run budget does not change.
async fn age_wait(harness: &Harness, task: &TaskId, by: Duration) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let mut tx = harness.store.engine_tx().await.expect("tx");
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM leases WHERE holder_task_id = $1 AND status = 'waiting'",
        )
        .bind(task.as_str())
        .fetch_one(&mut *tx)
        .await
        .expect("places");
        drop(tx);
        if waiting == 1 && harness.row(task).await.lease_owner.is_some() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "task {task} never waited for its place"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let mut tx = harness.store.engine_tx().await.expect("tx");
    sqlx::query(
        "UPDATE tasks SET created_at = created_at - make_interval(secs => $2), \
         deadline = deadline - make_interval(secs => $2) WHERE id = $1",
    )
    .bind(task.as_str())
    .bind(by.as_secs_f64())
    .execute(&mut *tx)
    .await
    .expect("task aged");
    sqlx::query(
        "UPDATE leases SET created_at = created_at - make_interval(secs => $2) \
         WHERE holder_task_id = $1",
    )
    .bind(task.as_str())
    .bind(by.as_secs_f64())
    .execute(&mut *tx)
    .await
    .expect("place aged");
    tx.commit().await.expect("commit");
}

/// Wait > run budget before `Standing::Begun`: the committed post-grant row
/// deadline is the single source of truth for minted grants, `LaunchSpec`,
/// `TaskMessage`, and the running task, and is extended exactly once.
#[tokio::test]
async fn a_waiting_one_shot_uses_the_post_grant_deadline_everywhere() {
    let harness = Harness::new(None).await;
    let projects = json!([harness.project.as_str()]);
    let _filler = limit_turns(&harness, projects.clone(), 0).await;
    let (backend, _seen) = DeadlineCaptureBackend::new(None).await;
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());

    let mut req = harness.request(AGENT, json!({"mode": "echo"}));
    // Far longer than a launch takes: what is left after the grant is this.
    req.deadline = Some(Duration::from_secs(300));
    let task = admission
        .create_task(&harness.principal(), &req)
        .await
        .expect("admitted")
        .id;

    let (engine, shutdown) = start_engine(deps);
    // Ensure the supervisor has loaded `pre_grant_deadline` and parked in `take_place`.
    age_wait(&harness, &task, Duration::from_secs(600)).await;
    let pre_grant_deadline = harness.row(&task).await.deadline;
    assert!(
        pre_grant_deadline < pg_now(&harness).await,
        "the wait outlasted the run budget"
    );
    let mut conn = harness.store.engine_conn().await.expect("conn");
    let lease_created_at: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT created_at FROM leases WHERE holder_task_id = $1")
            .bind(task.as_str())
            .fetch_one(&mut *conn)
            .await
            .expect("lease created_at");
    assert!(
        daimyo_store::lease_groups::waits(&mut conn, &task)
            .await
            .expect("waits")
    );
    drop(conn);

    let before_promote = pg_now(&harness).await;
    set_turn_group_capacity(&harness, projects, 1).await;
    let row = harness.terminal(&task).await;
    let after_promote = pg_now(&harness).await;
    shutdown.cancel();
    engine.await.expect("stops");

    assert_eq!(row.state, TaskState::Succeeded, "{row:?}");
    let extended = row.deadline - pre_grant_deadline;
    assert!(
        extended >= before_promote - lease_created_at
            && extended <= after_promote - lease_created_at,
        "expected exactly one wait extension (extended={extended:?}, min={:?}, max={:?})",
        before_promote - lease_created_at,
        after_promote - lease_created_at,
    );
    assert!(
        row.deadline > before_promote + chrono::Duration::seconds(1),
        "post-grant deadline should restore the run budget"
    );
    assert_eq!(backend.launch_deadlines(&task), vec![row.deadline]);
    assert_eq!(backend.message_deadlines(&task), vec![row.deadline]);
    let expiries = grant_expiries(&harness, &task).await;
    assert!(!expiries.is_empty(), "expected minted grant row");
    assert!(
        expiries
            .iter()
            .all(|exp| *exp == row.deadline + chrono::Duration::minutes(5)),
        "expected all grant expiries to match post-grant deadline + 5m: {expiries:?} vs {}",
        row.deadline
    );
}

/// Adopting / re-claiming a one-shot after `Standing::Begun` (before a backend
/// handle is recorded) preserves the single post-grant deadline extension
/// across `mint_context`, `LaunchSpec`, and `TaskMessage`.
#[tokio::test]
async fn a_reclaimed_one_shot_after_begun_keeps_one_deadline_extension() {
    let harness = Harness::new(None).await;
    let projects = json!([harness.project.as_str()]);
    let _filler = limit_turns(&harness, projects.clone(), 0).await;
    let first_shutdown = CancellationToken::new();
    let (backend, _seen) = DeadlineCaptureBackend::new(Some(first_shutdown.clone())).await;
    let first_deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(first_deps.clone());

    let mut req = harness.request(AGENT, json!({"mode": "echo"}));
    // Far longer than a launch takes: what is left after the grant is this.
    req.deadline = Some(Duration::from_secs(300));
    let task = admission
        .create_task(&harness.principal(), &req)
        .await
        .expect("admitted")
        .id;

    let first_token = first_shutdown.clone();
    let first_engine = tokio::spawn(async move { Engine::new(first_deps).run(first_token).await });
    age_wait(&harness, &task, Duration::from_secs(600)).await;
    let pre_grant_deadline = harness.row(&task).await.deadline;
    assert!(
        pre_grant_deadline < pg_now(&harness).await,
        "the wait outlasted the run budget"
    );
    let mut conn = harness.store.engine_conn().await.expect("conn");
    let lease_created_at: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT created_at FROM leases WHERE holder_task_id = $1")
            .bind(task.as_str())
            .fetch_one(&mut *conn)
            .await
            .expect("lease created_at");
    drop(conn);

    let before_promote = pg_now(&harness).await;
    set_turn_group_capacity(&harness, projects, 1).await;
    first_engine.await.expect("first engine stops");
    let after_first = pg_now(&harness).await;

    let post_grant_row = harness.row(&task).await;
    assert!(
        matches!(
            post_grant_row.state,
            TaskState::Admitted | TaskState::Starting
        ),
        "unexpected state before re-claim: {:?}",
        post_grant_row.state
    );
    assert!(post_grant_row.backend_handle.is_none());
    let mut conn = harness.store.engine_conn().await.expect("conn");
    let begun_at: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT begun_at FROM leases WHERE holder_task_id = $1")
            .bind(task.as_str())
            .fetch_one(&mut *conn)
            .await
            .expect("lease begun_at");
    // Simulate the crashed first replica's lease expiring so adoption re-claims immediately.
    sqlx::query("UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(task.as_str())
        .execute(&mut *conn)
        .await
        .expect("expire lease");
    drop(conn);
    assert!(begun_at.is_some(), "place should already be begun");
    let extended = post_grant_row.deadline - pre_grant_deadline;
    assert!(
        extended >= before_promote - lease_created_at && extended <= after_first - lease_created_at,
        "expected exactly one wait extension (extended={extended:?}, min={:?}, max={:?})",
        before_promote - lease_created_at,
        after_first - lease_created_at,
    );

    let (second_engine, second_shutdown) =
        start_engine(harness.deps_with_backend(Duration::from_secs(30), backend.clone()));
    let final_row = harness.terminal(&task).await;
    second_shutdown.cancel();
    second_engine.await.expect("second engine stops");

    assert_eq!(final_row.state, TaskState::Succeeded, "{final_row:?}");
    assert_eq!(
        final_row.deadline, post_grant_row.deadline,
        "re-claim/adoption must not extend the deadline a second time"
    );
    assert_eq!(
        backend.launch_deadlines(&task),
        vec![post_grant_row.deadline, post_grant_row.deadline]
    );
    assert_eq!(
        backend.message_deadlines(&task),
        vec![post_grant_row.deadline]
    );
    let expiries = grant_expiries(&harness, &task).await;
    assert!(
        expiries.len() >= 2,
        "expected minted grant rows from both attempts, got {}",
        expiries.len()
    );
    assert!(
        expiries
            .iter()
            .all(|exp| *exp == post_grant_row.deadline + chrono::Duration::minutes(5)),
        "expected all grant expiries to match post-grant deadline + 5m: {expiries:?} vs {}",
        post_grant_row.deadline
    );
}

/// External hard stops (shortened `tasks.deadline` on unqueued or waiting
/// tasks) and cancellation during a queue wait remain enforced.
#[tokio::test]
async fn external_hard_stop_and_wait_cancellation_are_preserved() {
    // (a) Unqueued task whose deadline is externally shortened past now times out unstarted.
    let harness = Harness::new(None).await;
    let (backend, _seen) = DeadlineCaptureBackend::new(None).await;
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());
    let mut req = harness.request(AGENT, json!({"mode": "echo"}));
    req.deadline = Some(Duration::from_secs(60));
    let unqueued = admission
        .create_task(&harness.principal(), &req)
        .await
        .expect("admitted")
        .id;
    let mut conn = harness.store.engine_conn().await.expect("conn");
    sqlx::query("UPDATE tasks SET deadline = now() - interval '1 second' WHERE id = $1")
        .bind(unqueued.as_str())
        .execute(&mut *conn)
        .await
        .expect("shorten deadline");
    drop(conn);
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&unqueued).await;
    shutdown.cancel();
    engine.await.expect("stops");
    assert_eq!(row.state, TaskState::TimedOut);
    assert!(backend.launch_deadlines(&unqueued).is_empty());
    assert!(backend.message_deadlines(&unqueued).is_empty());

    // (b) Waiting task canceled after pre-grant deadline ends canceled without extending deadline.
    // (c) Waiting task whose deadline is externally shortened before promotion times out on launch
    //     without sending a message.
    let harness = Harness::new(None).await;
    let projects = json!([harness.project.as_str()]);
    let _filler = limit_turns(&harness, projects.clone(), 0).await;
    let (backend, _seen) = DeadlineCaptureBackend::new(None).await;
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());
    let user = harness.principal();

    let mut cancel_req = harness.request(AGENT, json!({"mode": "echo"}));
    cancel_req.deadline = Some(Duration::from_secs(2));
    let to_cancel = admission
        .create_task(&user, &cancel_req)
        .await
        .expect("admitted")
        .id;
    let pre_cancel_deadline = harness.row(&to_cancel).await.deadline;

    let mut shorten_req = harness.request(AGENT, json!({"mode": "echo"}));
    shorten_req.deadline = Some(Duration::from_secs(60));
    let to_shorten = admission
        .create_task(&user, &shorten_req)
        .await
        .expect("admitted")
        .id;

    let (engine, shutdown) = start_engine(deps);
    for _ in 0..100 {
        if harness.row(&to_cancel).await.lease_owner.is_some()
            && harness.row(&to_shorten).await.lease_owner.is_some()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    while pg_now(&harness).await <= pre_cancel_deadline + chrono::Duration::milliseconds(300) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    admission
        .cancel(&user, &to_cancel, None)
        .await
        .expect("cancel");
    let canceled = harness.terminal(&to_cancel).await;
    assert_eq!(canceled.state, TaskState::Canceled);
    assert_eq!(canceled.deadline, pre_cancel_deadline);
    assert!(backend.launch_deadlines(&to_cancel).is_empty());
    assert!(backend.message_deadlines(&to_cancel).is_empty());

    let mut conn = harness.store.engine_conn().await.expect("conn");
    sqlx::query("UPDATE tasks SET deadline = now() - interval '2 minutes' WHERE id = $1")
        .bind(to_shorten.as_str())
        .execute(&mut *conn)
        .await
        .expect("shorten waiting deadline");
    drop(conn);
    set_turn_group_capacity(&harness, projects, 1).await;
    let timed_out = harness.terminal(&to_shorten).await;
    shutdown.cancel();
    engine.await.expect("stops");
    assert_eq!(timed_out.state, TaskState::TimedOut);
    assert!(backend.message_deadlines(&to_shorten).is_empty());
}

struct DrainingOnceBackend {
    draining_url: Url,
    healthy_agent: ScriptedAgent,
    starts: std::sync::atomic::AtomicUsize,
    finished: Mutex<Vec<Value>>,
}

#[async_trait]
impl Backend for DrainingOnceBackend {
    async fn start(&self, _spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        let n = self
            .starts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        if n == 1 {
            Ok((
                Handle(json!({"task": "draining-1", "runner": "drain"})),
                self.draining_url.clone(),
            ))
        } else {
            Ok((
                Handle(json!({"task": format!("healthy-{n}"), "runner": "healthy"})),
                self.healthy_agent.url().clone(),
            ))
        }
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        if handle.0.get("runner").and_then(Value::as_str) == Some("drain") {
            Ok(Some(self.draining_url.clone()))
        } else {
            Ok(Some(self.healthy_agent.url().clone()))
        }
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.finished.lock().expect("lock").push(handle.0.clone());
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        _handle: &Handle,
        _argv: &[String],
        _timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        Ok(std::process::Output {
            status: std::process::ExitStatus::default(),
            stdout: Vec::new(),
            stderr: Vec::new(),
        })
    }

    async fn replace_grants(
        &self,
        _handle: &Handle,
        _grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        Ok(())
    }
}

/// A draining runner answering HTTP 503 with JSON-RPC `CODE_RUNNER_DRAINING`
/// (-32004) hands the unstarted one-shot task off to a non-draining runner
/// instead of failing it.
#[tokio::test]
async fn draining_runner_hands_off_unstarted_one_shot_task_to_non_draining_runner() {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::{get, post};

    let drain_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits = drain_hits.clone();
    let app = axum::Router::new()
        .route("/readyz", get(|| async { StatusCode::OK }))
        .route(
            "/",
            post(move |axum::Json(req): axum::Json<Value>| {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let id = req.get("id").cloned().unwrap_or(Value::Null);
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": daimyo_a2a::CODE_RUNNER_DRAINING,
                                "message": "the runner is draining and not accepting new turns",
                                "data": { "reason": "draining" }
                            }
                        })),
                    )
                        .into_response()
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let draining_url: Url = format!("http://127.0.0.1:{port}").parse().expect("url");
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });

    let harness = Harness::new(None).await;
    let backend = Arc::new(DrainingOnceBackend {
        draining_url,
        healthy_agent: ScriptedAgent::spawn().await,
        starts: std::sync::atomic::AtomicUsize::new(0),
        finished: Mutex::new(Vec::new()),
    });
    let deps = harness.deps_with_backend(Duration::from_secs(30), backend.clone());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &harness.principal(),
            &harness.request(AGENT, json!({"mode": "echo"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = start_engine(deps);
    let row = harness.terminal(&created.id).await;
    poll_count(
        || {
            backend
                .finished
                .lock()
                .expect("lock")
                .iter()
                .filter(|h| h.get("runner").and_then(Value::as_str) == Some("drain"))
                .count()
        },
        1,
    )
    .await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Succeeded, "{row:?}");
    assert_eq!(row.resumes_used, 0);
    assert_eq!(backend.starts.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(drain_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(
        backend
            .finished
            .lock()
            .expect("lock")
            .iter()
            .any(|h| h.get("runner").and_then(Value::as_str) == Some("drain"))
    );
}
