//! End-to-end integration tests for Daimyo file sets (§8.6, §18.4):
//!
//! 1. Full §18.4 acceptance trace: upload verified artifacts, seal file set,
//!    admit standalone task + session creation `files` + command task, mutate
//!    and delete source objects AND release the file set, verify already-admitted
//!    consumers still stage the exact original verified bytes while new
//!    admissions are rejected with `410 Gone`.
//! 2. Session turn assignment changes prune stale slots (`pruneStale: true`)
//!    both when switching to a new assignment slot and when switching to empty
//!    `files: []`.
//! 3. Corrupt (flipped byte, same length) or missing retained S3 blobs refuse
//!    launch / turn delivery with `FailureReason::AvailabilityHold` across
//!    standalone tasks, command tasks, cold sessions, and live session turns.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use daimyo_archive::{ObjectStores, StorageConfig, TaskArchive};
use daimyo_authz::Authorizer;
use daimyo_broker::{
    Broker, BrokerConfig, ModelKeyRequest, ModelKeys, SharedUserInfo, StaticSecrets,
};
use daimyo_engine::budgets::{Budgets, CreateBudget};
use daimyo_engine::command_task::CreateCommandTask;
use daimyo_engine::file_sets::{CreateFileSetRequest, create_file_set, release_file_set};
use daimyo_engine::session::{CreateSession, SendMessage, SessionEngine, Sessions};
use daimyo_engine::{
    Admission, AuthzSource, CreateTask, Engine, EngineConfig, EngineDeps, Metrics,
};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::{Backend, FakeBackend, Handle, LaunchError, LaunchSpec, LaunchTarget};
use daimyo_store::Store;
use daimyo_types::budget::{AccountingBinding, BudgetPeriod};
use daimyo_types::command_task::{CommandTaskOutcome, CommandTaskSpec};
use daimyo_types::crd::{
    AgentSpec, Duration as CrdDuration, OrgSpec, Quotas, Resources, SandboxClassSpec,
};
use daimyo_types::file_sets::{
    FileSetEntryInput, FileSetSource, VerifiedFileSetEntry, file_set_index_digest,
};
use daimyo_types::files::FileInput;
use daimyo_types::grants::{GrantsFile, SecretBinding};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::ProblemKind;
use daimyo_types::task::{FailureReason, TaskState, TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use object_store::ObjectStoreExt as _;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use url::Url;

const ORG: &str = "seven30";
const PROJECT: &str = "cicada";
const AGENT: &str = "worker";
const OPERATION: &str = "say";
const BUCKET: &str = "daimyo-dev";
const FIXED_IMAGE: &str = "registry.example/runner@sha256:1111111111111111111111111111111111111111111111111111111111111111";

const ASGN_1: &str = "11111111-2222-4333-8444-555555555551";
const ASGN_2: &str = "11111111-2222-4333-8444-555555555552";
const ASGN_CORRUPT: &str = "11111111-2222-4333-8444-555555555553";
const ASGN_MISSING: &str = "11111111-2222-4333-8444-555555555554";

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!("DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with `task dev:up`")
    })
}

fn s3_url() -> Option<String> {
    std::env::var("DAIMYO_TEST_S3_URL")
        .ok()
        .filter(|s| !s.is_empty())
}

fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("scheme");
    let (creds, tail) = rest.split_once('@').expect("credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

struct StubModelKeys;

#[async_trait]
impl ModelKeys for StubModelKeys {
    async fn create(
        &self,
        _req: ModelKeyRequest,
    ) -> Result<(String, daimyo_types::grants::SecretString), daimyo_broker::BrokerError> {
        Ok((
            "mk-1".to_owned(),
            daimyo_types::grants::SecretString::new("secret-key"),
        ))
    }

    async fn delete(&self, _key_id: &str) -> Result<(), daimyo_broker::BrokerError> {
        Ok(())
    }

    async fn spend(&self, _key_id: &str) -> Result<Option<f64>, daimyo_broker::BrokerError> {
        Ok(Some(0.0))
    }

    async fn user_spend(&self, _user_id: &str) -> Result<Option<f64>, daimyo_broker::BrokerError> {
        Ok(Some(0.0))
    }

    async fn shared_user_info(
        &self,
        user_id: &str,
    ) -> Result<Option<SharedUserInfo>, daimyo_broker::BrokerError> {
        Ok(Some(SharedUserInfo {
            user_id: user_id.to_owned(),
            max_budget_microusd: Some(25_000_000),
            spend_microusd: 0,
        }))
    }

    async fn upsert_shared_user(
        &self,
        user_id: &str,
        max_budget_microusd: i64,
    ) -> Result<SharedUserInfo, daimyo_broker::BrokerError> {
        Ok(SharedUserInfo {
            user_id: user_id.to_owned(),
            max_budget_microusd: Some(max_budget_microusd),
            spend_microusd: 0,
        })
    }
}

struct PermitAllAuthz;

#[async_trait]
impl AuthzSource for PermitAllAuthz {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
        let policy = (
            "allow-all-file-sets-test".to_owned(),
            "permit(principal, action, resource);".to_owned(),
        );
        Ok(Arc::new(
            Authorizer::for_org(&[policy]).expect("authorizer"),
        ))
    }
}

type RecordedStart = (String, Option<String>, Vec<String>);

/// Wraps `FakeBackend` and records every `LaunchSpec.files`,
/// `readonly_input_slots`, and live `fetch_inputs` payload delivered to workloads.
struct RecordingBackend {
    inner: FakeBackend,
    starts: Mutex<Vec<RecordedStart>>,
    command_starts: Mutex<Vec<RecordedStart>>,
    live_inputs: Mutex<Vec<(String, Value)>>,
    fail_live_inputs: AtomicBool,
}

impl RecordingBackend {
    fn new() -> Self {
        Self {
            inner: FakeBackend::new(),
            starts: Mutex::new(Vec::new()),
            command_starts: Mutex::new(Vec::new()),
            live_inputs: Mutex::new(Vec::new()),
            fail_live_inputs: AtomicBool::new(false),
        }
    }

    fn starts(&self) -> Vec<RecordedStart> {
        self.starts.lock().unwrap().clone()
    }

    fn command_starts(&self) -> Vec<RecordedStart> {
        self.command_starts.lock().unwrap().clone()
    }

    fn live_inputs(&self) -> Vec<(String, Value)> {
        self.live_inputs.lock().unwrap().clone()
    }

    fn clear_live_inputs(&self) {
        self.live_inputs.lock().unwrap().clear();
    }

    fn set_fail_live_inputs(&self, fail: bool) {
        self.fail_live_inputs.store(fail, Ordering::SeqCst);
    }
}

#[async_trait]
impl Backend for RecordingBackend {
    async fn prepare_grants(&self, target: &LaunchTarget) -> Result<SecretBinding, LaunchError> {
        self.inner.prepare_grants(target).await
    }

    async fn grant_binding(&self, handle: &Handle) -> Result<SecretBinding, LaunchError> {
        self.inner.grant_binding(handle).await
    }

    async fn discard_unrecorded(
        &self,
        namespace: &str,
        workload: &Workload,
    ) -> Result<(), LaunchError> {
        self.inner.discard_unrecorded(namespace, workload).await
    }

    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.starts.lock().unwrap().push((
            spec.target.workload.to_string(),
            spec.files.clone(),
            spec.readonly_input_slots.clone(),
        ));
        self.inner.start(spec).await
    }

    async fn start_command(
        &self,
        spec: &LaunchSpec,
        cmd: &CommandTaskSpec,
    ) -> Result<Handle, LaunchError> {
        self.command_starts.lock().unwrap().push((
            spec.target.workload.to_string(),
            spec.files.clone(),
            spec.readonly_input_slots.clone(),
        ));
        self.inner.start_command(spec, cmd).await
    }

    async fn wait_command(
        &self,
        handle: &Handle,
        cmd: &CommandTaskSpec,
    ) -> Result<CommandTaskOutcome, LaunchError> {
        self.inner.wait_command(handle, cmd).await
    }

    async fn read_grants(&self, handle: &Handle) -> Result<GrantsFile, LaunchError> {
        self.inner.read_grants(handle).await
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.inner.locate(handle).await
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.inner.finish(handle).await
    }

    async fn fetch_inputs(&self, handle: &Handle, files: &Value) -> Result<(), LaunchError> {
        let task = handle.0["task"].as_str().unwrap_or_default().to_owned();
        self.live_inputs.lock().unwrap().push((task, files.clone()));
        if self.fail_live_inputs.load(Ordering::SeqCst) {
            return Err(LaunchError::Inputs(
                "injected live input delivery failure".to_owned(),
            ));
        }
        // Simulate a live modern sidecar accepting `/inputs` when the pod exists.
        if self.inner.locate(handle).await?.is_some() {
            Ok(())
        } else {
            Err(LaunchError::Handle("pod is gone".to_owned()))
        }
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        args: &[String],
        timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, args, timeout).await
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await
    }
}

struct Harness {
    _db: daimyo_store::TestDatabase,
    store: Store,
    deps: Arc<EngineDeps>,
    backend: Arc<RecordingBackend>,
    archive: Arc<TaskArchive>,
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
    operation: OperationName,
}

impl Harness {
    async fn new() -> Option<Self> {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();
        let Some(_endpoint) = s3_url() else {
            eprintln!("skipping file_sets engine integration test: DAIMYO_TEST_S3_URL not set");
            return None;
        };
        let db = daimyo_store::TestDatabase::create(&base_url())
            .await
            .expect("db");
        let owner_url = db.url.clone();
        let store = Store::connect(
            &url_for(
                &owner_url,
                "daimyo_api",
                owner_url.rsplit('/').next().unwrap(),
            ),
            &owner_url,
        )
        .await
        .expect("connect");
        let db = db.with_pools(&store);

        let org = OrgName::new(ORG).unwrap();
        let project = ProjectName::new(PROJECT).unwrap();
        let agent = AgentName::new(AGENT).unwrap();
        let operation = OperationName::new(OPERATION).unwrap();

        let archive = Arc::new(TaskArchive::new(ObjectStores::new(
            &StorageConfig::from_env(),
        )));

        let org_spec = serde_json::to_value(OrgSpec {
            external_agents: Default::default(),
            token_exchange: Vec::new(),
            litellm: None,
            lease_groups: Default::default(),
            issuers: Vec::new(),
            namespaces: daimyo_types::crd::Namespaces {
                config: "org-seven30".to_owned(),
                tasks: "seven30-tasks".to_owned(),
            },
            storage: daimyo_types::crd::Storage {
                bucket: BUCKET.to_owned(),
            },
            secrets: daimyo_types::crd::Secrets {
                openbao_path: "orgs/seven30".to_owned(),
            },
            git: None,
            quotas: Quotas {
                concurrent_tasks: Some(20),
                concurrent_sessions: Some(10),
                concurrent_sandboxes: Some(5),
            },
            budget: Default::default(),
            webhooks: Vec::new(),
            tool_policies: Vec::new(),
            kubernetes: None,
        })
        .unwrap();

        let agent_spec: AgentSpec = serde_json::from_value(json!({
            "project": PROJECT,
            "image": FIXED_IMAGE,
            "resources": { "cpu": "500m", "memory": "512Mi", "workspace": "1Gi" },
            "operations": [{
                "name": OPERATION,
                "deadline": "1h",
                "inputSchema": { "type": "object" },
                "outputSchema": { "type": "object" },
            }],
            "sessions": { "enabled": true },
        }))
        .unwrap();

        let compiled = json!({
            "image": FIXED_IMAGE,
            "contract": "v1",
            "resources": { "cpu": "500m", "memory": "512Mi", "workspace": "1Gi" },
            "operations": [{
                "name": OPERATION,
                "deadline": "1h",
                "inputSchema": { "type": "object" },
                "outputSchema": { "type": "object" },
            }],
            "grants": [],
            "sandboxes": [],
            "calls": [],
            "config": { "bundle": AGENT, "version": 1 },
            "configContents": {},
            "sessions": { "enabled": true },
            "contentHash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        });

        let fixed_class = serde_json::to_value(SandboxClassSpec {
            egress: Vec::new(),
            image: Some(FIXED_IMAGE.to_owned()),
            image_repository: None,
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "512Mi".to_owned(),
                workspace: "1Gi".to_owned(),
                requests: None,
            },
            default_ttl: CrdDuration::parse("5m").unwrap(),
            max_ttl: CrdDuration::parse("10m").unwrap(),
            env: Default::default(),
            nix: false,
            runtime_class_name: None,
            swarm: None,
        })
        .unwrap();

        {
            let mut tx = store.engine_tx().await.unwrap();
            daimyo_store::orgs::upsert(&mut tx, ORG, &org_spec, 1)
                .await
                .unwrap();
            daimyo_store::projects::upsert(&mut tx, ORG, PROJECT, &json!({}), 1)
                .await
                .unwrap();
            daimyo_store::agents::upsert(
                &mut tx,
                ORG,
                PROJECT,
                AGENT,
                &serde_json::to_value(&agent_spec).unwrap(),
                1,
                daimyo_store::mirror::Origin::Crd,
            )
            .await
            .unwrap();
            daimyo_store::revisions::insert(
                &mut tx,
                ORG,
                AGENT,
                "r-1",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                &compiled,
            )
            .await
            .unwrap();
            daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-1", true, &json!([]))
                .await
                .unwrap();
            daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "stable", "r-1", None, None)
                .await
                .unwrap();
            daimyo_store::sandboxes::upsert_class(
                &mut tx,
                ORG,
                "fixed-runner",
                &fixed_class,
                1,
                true,
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
        }

        let backend = Arc::new(RecordingBackend::new());
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.example").unwrap(),
            signer,
        ));
        let broker = Arc::new(Broker::new(
            Arc::new(StubModelKeys),
            issuer,
            BrokerConfig::new(
                Url::parse("http://litellm.local").unwrap(),
                Url::parse("http://api.local").unwrap(),
                Url::parse("https://git.local").unwrap(),
            ),
            Arc::new(StaticSecrets::new()),
        ));
        let cfg = EngineConfig {
            replica_id: "replica-fs-1".to_owned(),
            poll_interval: Duration::from_millis(25),
            adoption_interval: Duration::from_millis(50),
            lease_ttl: Duration::from_secs(5),
            lease_renew: Duration::from_secs(2),
            ..EngineConfig::default()
        };
        let deps = Arc::new(EngineDeps {
            store: store.clone(),
            live: None,
            backend: Arc::clone(&backend) as Arc<dyn Backend>,
            broker: broker.clone(),
            archive: Some(Arc::clone(&archive)),
            metrics: Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(PermitAllAuthz),
            search: daimyo_engine::postgres_search_backend(store.clone(), broker, &cfg),
            cfg,
            sandbox: None,
            workflow: None,
        });

        Some(Self {
            _db: db,
            store,
            deps,
            backend,
            archive,
            org,
            project,
            agent,
            operation,
        })
    }

    fn controller(&self) -> Principal {
        Principal::Service {
            id: "cicada".to_owned(),
            org: self.org.clone(),
        }
    }

    async fn create_budget(&self, id: &str) {
        let budgets = Budgets::new(Arc::clone(&self.deps));
        budgets
            .create(
                &self.controller(),
                &CreateBudget {
                    org: self.org.clone(),
                    id: Some(id.to_owned()),
                    parent_id: None,
                    period: BudgetPeriod::Lifetime,
                    limit_microusd: 25_000_000,
                    enabled: true,
                    idempotency_key: Some(format!("budget-{id}")),
                },
            )
            .await
            .expect("budget");
    }

    /// Inserts a running producer task bound to `assignment` and uploads
    /// verified artifacts, returning `(producer_task_id, Vec<(path, media, handle, storage_key)>)`.
    async fn produce_artifacts(
        &self,
        assignment: &str,
        items: &[(&str, &str, &[u8])],
    ) -> (TaskId, Vec<(String, String, String, String)>) {
        let task_id = TaskId::generate();
        let mut tx = self.store.engine_tx().await.unwrap();
        daimyo_store::tasks::insert(
            &mut tx,
            &daimyo_store::tasks::NewTask {
                id: task_id.clone(),
                org: self.org.clone(),
                project: self.project.clone(),
                agent: self.agent.clone(),
                operation: self.operation.clone(),
                revision: RevisionId::new("r-1").unwrap(),
                state: TaskState::Running,
                input: json!({}),
                trigger: serde_json::to_value(TriggerInfo::new(TriggerKind::Api, "service:cicada"))
                    .unwrap(),
                principal: "service:cicada".to_owned(),
                act: None,
                deadline: chrono::Utc::now() + chrono::Duration::hours(1),
                session_id: None,
                files: json!([]),
                outcome: None,
                endpoint: Some("stable".to_owned()),
                config_version: 0,
                fingerprint: None,
                turn: None,
                parent_turn: None,
                background_call: false,
                model: None,
                reasoning_effort: None,
            },
        )
        .await
        .unwrap();
        daimyo_store::budgets::set_task_accounting(
            &mut tx,
            &task_id,
            None,
            None,
            None,
            Some(assignment),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();

        let producer = Principal::Workload {
            org: self.org.clone(),
            project: self.project.clone(),
            agent: self.agent.clone(),
            workload: Workload::Task(task_id.clone()),
            revision: RevisionId::new("r-1").unwrap(),
            trust: Default::default(),
            act: None,
            swarm: None,
        };

        let mut uploaded = Vec::new();
        for (name, media, bytes) in items {
            let body = futures::stream::once(futures::future::ok::<_, std::io::Error>(
                bytes::Bytes::copy_from_slice(bytes),
            ));
            let res =
                daimyo_engine::write_artifact(&self.deps, &producer, &task_id, name, body, None)
                    .await
                    .expect("write artifact");
            uploaded.push(((*name).to_owned(), (*media).to_owned(), res.handle, res.key));
        }
        (task_id, uploaded)
    }

    async fn first_turn_id(&self, session: &daimyo_types::ids::SessionId) -> TaskId {
        let mut conn = self.store.engine_conn().await.unwrap();
        let turns = daimyo_store::sessions::turns(&mut conn, session)
            .await
            .unwrap();
        turns[0].task_id().unwrap()
    }

    async fn wait_for_terminal(&self, id: &TaskId) -> daimyo_store::tasks::TaskRow {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let mut conn = self.store.engine_conn().await.unwrap();
            let row = daimyo_store::tasks::get(&mut conn, id)
                .await
                .unwrap()
                .expect("task row");
            if row.state.is_terminal() {
                return row;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for task {id} (state={:?})",
                row.state
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }

    fn spawn_engines(&self, shutdown: &CancellationToken) -> Vec<tokio::task::JoinHandle<()>> {
        let t1 = shutdown.clone();
        let d1 = Arc::clone(&self.deps);
        let h1 = tokio::spawn(async move {
            let _ = Engine::new(d1).run(t1).await;
        });
        let t2 = shutdown.clone();
        let d2 = Arc::clone(&self.deps);
        let h2 = tokio::spawn(async move {
            let _ = SessionEngine::new(d2).run(t2).await;
        });
        vec![h1, h2]
    }
}

/// Downloads every entry in a verified inputs envelope from real SeaweedFS S3,
/// checks SHA-256 + size + §4.2 index digest, and returns `(pruneSlots, path -> bytes)`.
async fn fetch_and_verify_envelope(
    envelope_json: &str,
) -> (Vec<String>, BTreeMap<String, Vec<u8>>) {
    let env: Value = serde_json::from_str(envelope_json).expect("valid envelope JSON");
    let prune_slots: Vec<String> = env["pruneSlots"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect();
    let client = reqwest::Client::new();
    let mut bytes_by_path = BTreeMap::new();
    let mut by_slot: BTreeMap<String, Vec<VerifiedFileSetEntry>> = BTreeMap::new();

    for item in env["files"].as_array().expect("files array") {
        let url = item["url"].as_str().expect("url");
        let path = item["path"].as_str().expect("path").to_owned();
        let expected_sha = item["sha256"].as_str().expect("sha256");
        let expected_size = item["size"].as_u64().expect("size");
        let slot = item["slot"].as_str().expect("slot").to_owned();
        let entry_path = item["entryPath"].as_str().expect("entryPath").to_owned();
        let media = item["media"].as_str().expect("media").to_owned();

        let resp = client.get(url).send().await.expect("GET presigned url");
        assert!(resp.status().is_success(), "GET failed: {}", resp.status());
        let body = resp.bytes().await.expect("body").to_vec();
        assert_eq!(body.len() as u64, expected_size, "size mismatch for {path}");
        let actual_sha = hex::encode(Sha256::digest(&body));
        assert_eq!(actual_sha, expected_sha, "sha256 mismatch for {path}");
        by_slot.entry(slot).or_default().push(VerifiedFileSetEntry {
            path: entry_path,
            media,
            size: expected_size,
            sha256: actual_sha,
        });
        bytes_by_path.insert(path, body);
    }

    for slot_spec in env["verifiedSlots"].as_array().expect("verifiedSlots") {
        let slot = slot_spec["slot"].as_str().expect("slot");
        let expected_digest = slot_spec["indexDigest"].as_str().expect("indexDigest");
        let expected_count = slot_spec["expectedCount"].as_u64().expect("expectedCount") as usize;
        let entries = by_slot.remove(slot).unwrap_or_default();
        assert_eq!(entries.len(), expected_count, "slot count mismatch");
        assert_eq!(
            file_set_index_digest(&entries),
            expected_digest,
            "slot §4.2 index digest mismatch"
        );
    }

    (prune_slots, bytes_by_path)
}

#[tokio::test]
async fn full_section_18_4_acceptance_trace_across_task_session_and_command_task() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.create_budget("b-accept").await;

    let orig_spec = b"# Architecture Spec v1\noriginal immutable bytes\n";
    let orig_schema = br#"{"type":"object","required":["ok"]}"#;
    let (producer_task, uploaded) = h
        .produce_artifacts(
            ASGN_1,
            &[
                ("spec.md", "text/markdown", orig_spec),
                ("schema.json", "application/json", orig_schema),
            ],
        )
        .await;

    // 1. Seal the file set as controller service principal.
    let sealed = create_file_set(
        &h.deps,
        &h.controller(),
        &h.org,
        &CreateFileSetRequest {
            idempotency_key: "seal-accept-1".to_owned(),
            assignment: Some(ASGN_1.to_owned()),
            source_task: Some(producer_task.clone()),
            source_scope: None,
            source: FileSetSource::Files {
                files: uploaded
                    .iter()
                    .map(|(path, media, handle, _)| FileSetEntryInput {
                        path: path.clone(),
                        media: media.clone(),
                        handle: handle.clone(),
                    })
                    .collect(),
            },
            seal_digest: Some(format!("sha256:{}", "a".repeat(64))),
            expected_producer: None,
        },
        None,
    )
    .await
    .expect("seal file set");
    assert!(!sealed.replayed);
    let set_id = sealed.id.clone();

    let file_input = FileInput {
        file_set: Some(set_id.clone()),
        path: format!("{ASGN_1}/design"),
        ..Default::default()
    };

    // 2. Admit all three consumer kinds BEFORE source mutation/deletion & release:
    //    (a) standalone task
    let admission = Admission::new(Arc::clone(&h.deps));
    let standalone = admission
        .create_task(
            &h.controller(),
            &CreateTask {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: h.agent.clone(),
                operation: h.operation.clone(),
                input: json!({"prompt": "read spec"}),
                deadline: Some(Duration::from_secs(120)),
                idempotency_key: "task-accept-1".to_owned(),
                files: vec![file_input.clone()],
                assignment: Some(ASGN_1.to_owned()),
                ..Default::default()
            },
        )
        .await
        .expect("standalone task admitted");
    assert!(
        standalone.assignment_digest.is_some(),
        "standalone task view must carry assignmentDigest"
    );

    //    (b) session created with initial `message` + `files`
    let sessions = Sessions::new(Arc::clone(&h.deps));
    let session_view = sessions
        .create(
            &h.controller(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: h.agent.clone(),
                operation: h.operation.clone(),
                idempotency_key: "sess-accept-1".to_owned(),
                message: Some(json!({"prompt": "first turn with file set"})),
                files: vec![file_input.clone()],
                ..Default::default()
            },
        )
        .await
        .expect("session created with files");
    let session_turn_id = h.first_turn_id(&session_view.id).await;

    //    (c) command task
    let cmd_view = admission
        .create_command_task(
            &h.controller(),
            &CreateCommandTask {
                org: h.org.clone(),
                project: h.project.clone(),
                class: "fixed-runner".to_owned(),
                image: FIXED_IMAGE.to_owned(),
                command: vec![
                    "/bin/sh".to_owned(),
                    "-c".to_owned(),
                    format!("cat /workspace/inputs/{ASGN_1}/design/spec.md"),
                ],
                files: vec![file_input.clone()],
                grants: Vec::new(),
                deadline: Duration::from_secs(120),
                assignment: ASGN_1.to_owned(),
                accounting: AccountingBinding {
                    budget_id: "b-accept".to_owned(),
                    budget_org: None,
                    label: Some("verify".to_owned()),
                    operation: Some("lint".to_owned()),
                },
                input: json!({"step": "verify"}),
                result_path: "report.json".to_owned(),
                idempotency_key: "cmd-accept-1".to_owned(),
                request_id: None,
            },
        )
        .await
        .expect("command task admitted");
    assert!(cmd_view.assignment_digest.is_some());

    // 3. Mutate the producer's artifact AND delete the original source objects from S3.
    let producer = Principal::Workload {
        org: h.org.clone(),
        project: h.project.clone(),
        agent: h.agent.clone(),
        workload: Workload::Task(producer_task.clone()),
        revision: RevisionId::new("r-1").unwrap(),
        trust: Default::default(),
        act: None,
        swarm: None,
    };
    let mutated_stream = futures::stream::once(futures::future::ok::<_, std::io::Error>(
        bytes::Bytes::from_static(b"MUTATED SOURCE BYTES AFTER SEAL"),
    ));
    daimyo_engine::write_artifact(
        &h.deps,
        &producer,
        &producer_task,
        "spec.md",
        mutated_stream,
        None,
    )
    .await
    .expect("overwrite artifact");
    for (_, _, _, src_key) in &uploaded {
        h.archive
            .delete_key(BUCKET, src_key)
            .await
            .expect("delete source blob");
    }

    // 4. Owner releases the file set BEFORE consumers launch.
    release_file_set(&h.deps, &h.controller(), &h.org, &set_id, None)
        .await
        .expect("release file set");

    // A new admission after release MUST fail with 410 Gone.
    let late_err = admission
        .create_task(
            &h.controller(),
            &CreateTask {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: h.agent.clone(),
                operation: h.operation.clone(),
                input: json!({"prompt": "too late"}),
                deadline: Some(Duration::from_secs(120)),
                idempotency_key: "task-after-release".to_owned(),
                files: vec![file_input.clone()],
                assignment: Some(ASGN_1.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(late_err.kind, ProblemKind::Gone);

    // 5. Run the engines so all 3 already-admitted consumers launch and complete.
    let shutdown = CancellationToken::new();
    let handles = h.spawn_engines(&shutdown);

    let t_row = h.wait_for_terminal(&standalone.id).await;
    let s_row = h.wait_for_terminal(&session_turn_id).await;
    let c_row = h.wait_for_terminal(&cmd_view.id).await;

    shutdown.cancel();
    for handle in handles {
        let _ = handle.await;
    }

    assert_eq!(t_row.state, TaskState::Succeeded, "standalone: {t_row:?}");
    assert_eq!(s_row.state, TaskState::Succeeded, "session turn: {s_row:?}");
    assert_eq!(c_row.state, TaskState::Succeeded, "command task: {c_row:?}");

    // 6. Verify every consumer's staged envelope fetches the exact original bytes
    //    and matches SHA-256 + §4.2 index digest despite source deletion & release!
    let starts = h.backend.starts();
    let cmd_starts = h.backend.command_starts();

    let spec_key = format!("{ASGN_1}/design/spec.md");
    let schema_key = format!("{ASGN_1}/design/schema.json");

    let expected_slots = vec![format!("{ASGN_1}/design")];

    let (task_files, task_ro) = starts
        .iter()
        .find(|(wl, _, _)| wl == &Workload::Task(standalone.id.clone()).to_string())
        .map(|(_, f, ro)| (f.as_deref().expect("standalone task files"), ro.clone()))
        .expect("standalone task launch spec files");
    assert_eq!(
        task_ro, expected_slots,
        "standalone task with fileSet must mount exact readonly_input_slots"
    );
    let (_, task_bytes) = fetch_and_verify_envelope(task_files).await;
    assert_eq!(task_bytes[&spec_key], orig_spec);
    assert_eq!(task_bytes[&schema_key], orig_schema);

    let (sess_files, sess_ro) = starts
        .iter()
        .find(|(wl, _, _)| wl == &Workload::Session(session_view.id.clone()).to_string())
        .map(|(_, f, ro)| (f.as_deref().expect("session files"), ro.clone()))
        .expect("session launch spec files");
    assert_eq!(
        sess_ro, expected_slots,
        "session with fileSet must mount exact readonly_input_slots"
    );
    let (_, sess_bytes) = fetch_and_verify_envelope(sess_files).await;
    assert_eq!(sess_bytes[&spec_key], orig_spec);
    assert_eq!(sess_bytes[&schema_key], orig_schema);

    let (cmd_files, cmd_ro) = cmd_starts
        .iter()
        .find(|(wl, _, _)| wl == &Workload::Task(cmd_view.id.clone()).to_string())
        .map(|(_, f, ro)| (f.as_deref().expect("command task files"), ro.clone()))
        .expect("command task launch spec files");
    assert_eq!(
        cmd_ro, expected_slots,
        "command task with fileSet must mount exact readonly_input_slots"
    );
    let (_, cmd_bytes) = fetch_and_verify_envelope(cmd_files).await;
    assert_eq!(cmd_bytes[&spec_key], orig_spec);
    assert_eq!(cmd_bytes[&schema_key], orig_schema);
}

#[tokio::test]
async fn session_turn_assignment_change_prunes_stale_slots_and_stages_new_verified_slot() {
    let Some(h) = Harness::new().await else {
        return;
    };

    let bytes_a = b"assignment 1 design doc";
    let bytes_b = b"assignment 2 review doc";
    let (prod_a, up_a) = h
        .produce_artifacts(ASGN_1, &[("doc.md", "text/markdown", bytes_a)])
        .await;
    let (prod_b, up_b) = h
        .produce_artifacts(ASGN_2, &[("review.md", "text/markdown", bytes_b)])
        .await;

    let set_a = create_file_set(
        &h.deps,
        &h.controller(),
        &h.org,
        &CreateFileSetRequest {
            idempotency_key: "seal-turn-a".to_owned(),
            assignment: Some(ASGN_1.to_owned()),
            source_task: Some(prod_a),
            source_scope: None,
            source: FileSetSource::Files {
                files: vec![FileSetEntryInput {
                    path: up_a[0].0.clone(),
                    media: up_a[0].1.clone(),
                    handle: up_a[0].2.clone(),
                }],
            },
            seal_digest: Some(format!("sha256:{}", "b".repeat(64))),
            expected_producer: None,
        },
        None,
    )
    .await
    .unwrap()
    .id;

    let set_b = create_file_set(
        &h.deps,
        &h.controller(),
        &h.org,
        &CreateFileSetRequest {
            idempotency_key: "seal-turn-b".to_owned(),
            assignment: Some(ASGN_2.to_owned()),
            source_task: Some(prod_b),
            source_scope: None,
            source: FileSetSource::Files {
                files: vec![FileSetEntryInput {
                    path: up_b[0].0.clone(),
                    media: up_b[0].1.clone(),
                    handle: up_b[0].2.clone(),
                }],
            },
            seal_digest: Some(format!("sha256:{}", "c".repeat(64))),
            expected_producer: None,
        },
        None,
    )
    .await
    .unwrap()
    .id;

    let shutdown = CancellationToken::new();
    let handles = h.spawn_engines(&shutdown);

    // Turn 1: create session with initial `files` at `<ASGN_1>/design`.
    let sessions = Sessions::new(Arc::clone(&h.deps));
    let created = sessions
        .create(
            &h.controller(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: h.agent.clone(),
                operation: h.operation.clone(),
                idempotency_key: "sess-prune-1".to_owned(),
                message: Some(json!({"prompt": "turn 1"})),
                files: vec![FileInput {
                    file_set: Some(set_a),
                    path: format!("{ASGN_1}/design"),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let t1_id = h.first_turn_id(&created.id).await;
    let t1 = h.wait_for_terminal(&t1_id).await;
    assert_eq!(t1.state, TaskState::Succeeded);

    // Turn 1b: follow-up turn in the SAME assignment (`ASGN_1`) with empty files
    // MUST keep `<ASGN_1>/design` staged without triggering a prune delivery!
    let turn1b = sessions
        .send(
            &h.controller(),
            &created.id,
            &SendMessage {
                input: json!({"prompt": "turn 1b same assignment"}),
                files: Vec::new(),
                idempotency_key: "turn-1b".to_owned(),
                assignment: Some(ASGN_1.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let t1b = h.wait_for_terminal(&turn1b.task.id).await;
    assert_eq!(t1b.state, TaskState::Succeeded);

    // Turn 2: switch to new assignment `<ASGN_2>/review` on the same live pod.
    let turn2 = sessions
        .send(
            &h.controller(),
            &created.id,
            &SendMessage {
                input: json!({"prompt": "turn 2"}),
                files: vec![FileInput {
                    file_set: Some(set_b),
                    path: format!("{ASGN_2}/review"),
                    ..Default::default()
                }],
                idempotency_key: "turn-2".to_owned(),
                assignment: Some(ASGN_2.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let t2 = h.wait_for_terminal(&turn2.task.id).await;
    assert_eq!(t2.state, TaskState::Succeeded);

    // Turn 2b: follow-up turn in the SAME assignment (`ASGN_2`) with empty files
    // MUST keep `<ASGN_2>/review` staged without pruning!
    let turn2b = sessions
        .send(
            &h.controller(),
            &created.id,
            &SendMessage {
                input: json!({"prompt": "turn 2b same assignment"}),
                files: Vec::new(),
                idempotency_key: "turn-2b".to_owned(),
                assignment: Some(ASGN_2.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let t2b = h.wait_for_terminal(&turn2b.task.id).await;
    assert_eq!(t2b.state, TaskState::Succeeded);

    // Turn 3: assignment changes (leaving ASGN_2 with empty `files: []`) —
    // ONLY `<ASGN_2>/review` is pruned via targeted `pruneSlots`!
    let turn3 = sessions
        .send(
            &h.controller(),
            &created.id,
            &SendMessage {
                input: json!({"prompt": "turn 3 assignment changed"}),
                files: Vec::new(),
                idempotency_key: "turn-3".to_owned(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let t3 = h.wait_for_terminal(&turn3.task.id).await;
    assert_eq!(t3.state, TaskState::Succeeded);

    shutdown.cancel();
    for handle in handles {
        let _ = handle.await;
    }

    // Per-slot read-only mounts recreate the pod ONLY when mounted fileSet slots
    // change (turns 1b and 2b kept their active slots with zero restarts and zero
    // live fetch_inputs calls):
    //  [0] Turn 1: readonly_input_slots = [<ASGN_1>/design], bytes_a
    //  [1] Turn 2: readonly_input_slots = [<ASGN_2>/review], pruneSlots = [<ASGN_1>/design], bytes_b
    //  [2] Turn 3: readonly_input_slots = [], pruneSlots includes <ASGN_2>/review, files = []
    assert!(
        h.backend.live_inputs().is_empty(),
        "per-slot RO transitions restart cleanly without live /inputs calls"
    );
    let sess_wl = Workload::Session(created.id.clone()).to_string();
    let sess_starts: Vec<_> = h
        .backend
        .starts()
        .into_iter()
        .filter(|(wl, _, _)| wl == &sess_wl)
        .collect();
    assert_eq!(
        sess_starts.len(),
        3,
        "expected 3 pod starts (T1, T2 slot swap, T3 assignment clear): {sess_starts:?}"
    );
    assert_eq!(sess_starts[0].2, vec![format!("{ASGN_1}/design")]);
    assert_eq!(sess_starts[1].2, vec![format!("{ASGN_2}/review")]);
    assert!(sess_starts[2].2.is_empty());

    let env2_str = sess_starts[1].1.as_deref().expect("turn 2 envelope");
    let env2_json: Value = serde_json::from_str(env2_str).unwrap();
    let (prune2, bytes2) = fetch_and_verify_envelope(env2_str).await;
    assert_eq!(prune2, vec![format!("{ASGN_1}/design")]);
    assert!(
        env2_json.get("pruneStale").is_none(),
        "targeted pruneSlots must replace blind pruneStale"
    );
    assert_eq!(bytes2[&format!("{ASGN_2}/review/review.md")], bytes_b);
    assert!(!bytes2.contains_key(&format!("{ASGN_1}/design/doc.md")));

    let env3_json: Value =
        serde_json::from_str(sess_starts[2].1.as_deref().expect("turn 3 envelope")).unwrap();
    let prune3: Vec<String> = serde_json::from_value(env3_json["pruneSlots"].clone()).unwrap();
    assert!(
        prune3.contains(&format!("{ASGN_2}/review")),
        "leaving ASGN_2 must prune <ASGN_2>/review: {prune3:?}"
    );
    assert_eq!(env3_json["files"], json!([]));
    assert_eq!(env3_json["verifiedSlots"], json!([]));
}

#[tokio::test]
async fn missing_or_corrupt_retained_blob_refuses_launch_with_availability_hold() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.create_budget("b-hold").await;

    let original_bytes = b"verified payload bytes 12345";
    let corrupt_bytes = b"verified payload bytes 12346"; // exact same length, 1 byte flipped
    assert_eq!(original_bytes.len(), corrupt_bytes.len());

    let (prod1, up1) = h
        .produce_artifacts(ASGN_CORRUPT, &[("a.txt", "text/plain", original_bytes)])
        .await;
    let (prod2, up2) = h
        .produce_artifacts(ASGN_MISSING, &[("b.txt", "text/plain", original_bytes)])
        .await;

    let fs_corrupt = create_file_set(
        &h.deps,
        &h.controller(),
        &h.org,
        &CreateFileSetRequest {
            idempotency_key: "seal-corrupt".to_owned(),
            assignment: Some(ASGN_CORRUPT.to_owned()),
            source_task: Some(prod1),
            source_scope: None,
            source: FileSetSource::Files {
                files: vec![FileSetEntryInput {
                    path: up1[0].0.clone(),
                    media: up1[0].1.clone(),
                    handle: up1[0].2.clone(),
                }],
            },
            seal_digest: Some(format!("sha256:{}", "d".repeat(64))),
            expected_producer: None,
        },
        None,
    )
    .await
    .unwrap()
    .id;

    let fs_missing = create_file_set(
        &h.deps,
        &h.controller(),
        &h.org,
        &CreateFileSetRequest {
            idempotency_key: "seal-missing".to_owned(),
            assignment: Some(ASGN_MISSING.to_owned()),
            source_task: Some(prod2),
            source_scope: None,
            source: FileSetSource::Files {
                files: vec![FileSetEntryInput {
                    path: up2[0].0.clone(),
                    media: up2[0].1.clone(),
                    handle: up2[0].2.clone(),
                }],
            },
            seal_digest: Some(format!("sha256:{}", "e".repeat(64))),
            expected_producer: None,
        },
        None,
    )
    .await
    .unwrap()
    .id;

    // Admit standalone task, command task, and cold session BEFORE tampering.
    let admission = Admission::new(Arc::clone(&h.deps));
    let standalone = admission
        .create_task(
            &h.controller(),
            &CreateTask {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: h.agent.clone(),
                operation: h.operation.clone(),
                input: json!({"prompt": "corrupt test"}),
                deadline: Some(Duration::from_secs(120)),
                idempotency_key: "task-corrupt".to_owned(),
                files: vec![FileInput {
                    file_set: Some(fs_corrupt.clone()),
                    path: format!("{ASGN_CORRUPT}/slot"),
                    ..Default::default()
                }],
                assignment: Some(ASGN_CORRUPT.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let cmd = admission
        .create_command_task(
            &h.controller(),
            &CreateCommandTask {
                org: h.org.clone(),
                project: h.project.clone(),
                class: "fixed-runner".to_owned(),
                image: FIXED_IMAGE.to_owned(),
                command: vec!["/bin/true".to_owned()],
                files: vec![FileInput {
                    file_set: Some(fs_missing.clone()),
                    path: format!("{ASGN_MISSING}/slot"),
                    ..Default::default()
                }],
                grants: Vec::new(),
                deadline: Duration::from_secs(120),
                assignment: ASGN_MISSING.to_owned(),
                accounting: AccountingBinding {
                    budget_id: "b-hold".to_owned(),
                    budget_org: None,
                    label: None,
                    operation: None,
                },
                input: json!({}),
                result_path: "result.json".to_owned(),
                idempotency_key: "cmd-missing".to_owned(),
                request_id: None,
            },
        )
        .await
        .unwrap();

    let sessions = Sessions::new(Arc::clone(&h.deps));
    let cold_session = sessions
        .create(
            &h.controller(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: h.agent.clone(),
                operation: h.operation.clone(),
                idempotency_key: "cold-sess-corrupt".to_owned(),
                message: Some(json!({"prompt": "cold corrupt"})),
                files: vec![FileInput {
                    file_set: Some(fs_corrupt.clone()),
                    path: format!("{ASGN_CORRUPT}/slot"),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let cold_turn_id = h.first_turn_id(&cold_session.id).await;

    // Also start a warm session with empty files so we can test live turn delivery refusal.
    let live_session = sessions
        .create(
            &h.controller(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: h.agent.clone(),
                operation: h.operation.clone(),
                idempotency_key: "live-sess-hold".to_owned(),
                message: Some(json!({"prompt": "warmup turn"})),
                files: Vec::new(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let warmup_turn_id = h.first_turn_id(&live_session.id).await;

    // Tamper directly with retained S3 objects:
    //  - corrupt fs_corrupt's blob in-place (same size, 1 byte flipped)
    //  - delete fs_missing's blob
    {
        let mut conn = h.store.engine_conn().await.unwrap();
        let corrupt_entries =
            daimyo_store::file_sets::list_all_entries(&mut conn, ORG, &fs_corrupt)
                .await
                .unwrap();
        let missing_entries =
            daimyo_store::file_sets::list_all_entries(&mut conn, ORG, &fs_missing)
                .await
                .unwrap();
        let s3 = h.archive.stores().for_bucket(BUCKET).unwrap();
        s3.put(
            &object_store::path::Path::from(corrupt_entries[0].storage_key.as_str()),
            bytes::Bytes::from_static(corrupt_bytes).into(),
        )
        .await
        .unwrap();
        h.archive
            .delete_key(BUCKET, &missing_entries[0].storage_key)
            .await
            .unwrap();
    }

    let shutdown = CancellationToken::new();
    let handles = h.spawn_engines(&shutdown);

    // Standalone task, command task, and cold session turn must all fail with AvailabilityHold.
    let t_row = h.wait_for_terminal(&standalone.id).await;
    let c_row = h.wait_for_terminal(&cmd.id).await;
    let cold_row = h.wait_for_terminal(&cold_turn_id).await;
    let warm_row = h.wait_for_terminal(&warmup_turn_id).await;

    assert_eq!(t_row.state, TaskState::Failed);
    assert_eq!(t_row.failure_reason, Some(FailureReason::AvailabilityHold));
    assert_eq!(c_row.state, TaskState::Failed);
    assert_eq!(c_row.failure_reason, Some(FailureReason::AvailabilityHold));
    assert_eq!(cold_row.state, TaskState::Failed);
    assert_eq!(
        cold_row.failure_reason,
        Some(FailureReason::AvailabilityHold)
    );
    assert_eq!(warm_row.state, TaskState::Succeeded);

    // Now send Turn 2 referencing `fs_missing` on the ALREADY-LIVE session pod.
    let live_turn = sessions
        .send(
            &h.controller(),
            &live_session.id,
            &SendMessage {
                input: json!({"prompt": "live missing blob"}),
                files: vec![FileInput {
                    file_set: Some(fs_missing.clone()),
                    path: format!("{ASGN_MISSING}/slot"),
                    ..Default::default()
                }],
                idempotency_key: "live-turn-missing".to_owned(),
                assignment: Some(ASGN_MISSING.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let live_row = h.wait_for_terminal(&live_turn.task.id).await;
    assert_eq!(live_row.state, TaskState::Failed);
    assert_eq!(
        live_row.failure_reason,
        Some(FailureReason::AvailabilityHold)
    );

    shutdown.cancel();
    for handle in handles {
        let _ = handle.await;
    }

    // Confirm none of the refused launches ever started a pod!
    let starts = h.backend.starts();
    let cmd_starts = h.backend.command_starts();
    assert!(
        !starts
            .iter()
            .any(|(wl, _, _)| wl == &Workload::Task(standalone.id.clone()).to_string()),
        "corrupt standalone task must never start a pod"
    );
    assert!(
        !starts
            .iter()
            .any(|(wl, _, _)| wl == &Workload::Session(cold_session.id.clone()).to_string()),
        "corrupt cold session must never start a pod"
    );
    assert!(
        cmd_starts.is_empty(),
        "missing command task must never start a pod"
    );
}

#[tokio::test]
async fn legacy_session_file_inputs_survive_empty_and_additive_turns_and_send_legacy_array() {
    let Some(h) = Harness::new().await else {
        return;
    };

    // Put two ordinary legacy org files in S3.
    let s3 = h.archive.stores().for_bucket(BUCKET).unwrap();
    let brief_key = format!("projects/{PROJECT}/brief.txt");
    let notes_key = format!("projects/{PROJECT}/notes.txt");
    s3.put(
        &object_store::path::Path::from(brief_key.as_str()),
        bytes::Bytes::from_static(b"legacy brief v1").into(),
    )
    .await
    .unwrap();
    s3.put(
        &object_store::path::Path::from(notes_key.as_str()),
        bytes::Bytes::from_static(b"legacy notes v1").into(),
    )
    .await
    .unwrap();

    // Also seal a fileSet so we can verify upgrading a legacy session pod when
    // a later turn introduces a fileSet.
    let (prod_a, up_a) = h
        .produce_artifacts(ASGN_1, &[("doc.md", "text/markdown", b"sealed doc")])
        .await;
    let set_a = create_file_set(
        &h.deps,
        &h.controller(),
        &h.org,
        &CreateFileSetRequest {
            idempotency_key: "seal-legacy-upgrade".to_owned(),
            assignment: Some(ASGN_1.to_owned()),
            source_task: Some(prod_a),
            source_scope: None,
            source: FileSetSource::Files {
                files: vec![FileSetEntryInput {
                    path: up_a[0].0.clone(),
                    media: up_a[0].1.clone(),
                    handle: up_a[0].2.clone(),
                }],
            },
            seal_digest: Some(format!("sha256:{}", "f".repeat(64))),
            expected_producer: None,
        },
        None,
    )
    .await
    .unwrap()
    .id;

    let shutdown = CancellationToken::new();
    let handles = h.spawn_engines(&shutdown);
    let sessions = Sessions::new(Arc::clone(&h.deps));

    // Turn 1: legacy `key` input at session creation.
    let created = sessions
        .create(
            &h.controller(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: h.agent.clone(),
                operation: h.operation.clone(),
                idempotency_key: "legacy-sess-1".to_owned(),
                message: Some(json!({"prompt": "read brief.txt"})),
                files: vec![FileInput {
                    key: Some(brief_key.clone()),
                    path: "brief.txt".to_owned(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let t1_id = h.first_turn_id(&created.id).await;
    assert_eq!(
        h.wait_for_terminal(&t1_id).await.state,
        TaskState::Succeeded
    );

    // Turn 2: follow-up turn with empty `files: []` — MUST NOT prune brief.txt!
    let turn2 = sessions
        .send(
            &h.controller(),
            &created.id,
            &SendMessage {
                input: json!({"prompt": "summarize section 2"}),
                files: Vec::new(),
                idempotency_key: "legacy-turn-2".to_owned(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        h.wait_for_terminal(&turn2.task.id).await.state,
        TaskState::Succeeded
    );
    assert!(
        h.backend.live_inputs().is_empty(),
        "empty legacy follow-up turn must never send a prune request"
    );

    // Turn 3: another legacy `key` input — MUST send legacy JSON array (B2)
    // and remain additive (no pruneStale / pruneSlots)!
    let turn3 = sessions
        .send(
            &h.controller(),
            &created.id,
            &SendMessage {
                input: json!({"prompt": "also read notes.txt"}),
                files: vec![FileInput {
                    key: Some(notes_key.clone()),
                    path: "notes.txt".to_owned(),
                    ..Default::default()
                }],
                idempotency_key: "legacy-turn-3".to_owned(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        h.wait_for_terminal(&turn3.task.id).await.state,
        TaskState::Succeeded
    );

    let live_after_t3 = h.backend.live_inputs();
    assert_eq!(live_after_t3.len(), 1);
    assert!(
        live_after_t3[0].1.is_array(),
        "legacy live input delivery MUST be a plain JSON array for pre-deploy sidecar compatibility: {:?}",
        live_after_t3[0].1
    );
    assert_eq!(live_after_t3[0].1[0]["path"], json!("notes.txt"));

    // Initial session pod started with readonly_input_slots == [] and legacy array `files`.
    let sess_wl = Workload::Session(created.id.clone()).to_string();
    let starts_before_t4: Vec<_> = h
        .backend
        .starts()
        .into_iter()
        .filter(|(wl, _, _)| wl == &sess_wl)
        .collect();
    assert_eq!(starts_before_t4.len(), 1);
    assert!(
        starts_before_t4[0].2.is_empty(),
        "legacy session pod must NOT mount any readonly file-set slots"
    );
    let init_files: Value =
        serde_json::from_str(starts_before_t4[0].1.as_deref().unwrap()).unwrap();
    assert!(init_files.is_array(), "legacy initial files must be array");

    // Turn 4: introducing a `fileSet` on a legacy pod cleanly restarts the pod
    // onto per-slot `readonly_input_slots = [<ASGN_1>/design]`!
    let turn4 = sessions
        .send(
            &h.controller(),
            &created.id,
            &SendMessage {
                input: json!({"prompt": "now stage verified fileSet"}),
                files: vec![FileInput {
                    file_set: Some(set_a),
                    path: format!("{ASGN_1}/design"),
                    ..Default::default()
                }],
                idempotency_key: "legacy-turn-4-fs".to_owned(),
                assignment: Some(ASGN_1.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        h.wait_for_terminal(&turn4.task.id).await.state,
        TaskState::Succeeded
    );

    shutdown.cancel();
    for handle in handles {
        let _ = handle.await;
    }

    let starts_after_t4: Vec<_> = h
        .backend
        .starts()
        .into_iter()
        .filter(|(wl, _, _)| wl == &sess_wl)
        .collect();
    assert_eq!(
        starts_after_t4.len(),
        2,
        "introducing a fileSet on a legacy pod must restart onto per-slot readonly_input_slots"
    );
    assert_eq!(
        starts_after_t4[1].2,
        vec![format!("{ASGN_1}/design")],
        "restarted pod must mount only the file-set slot read-only without masking /workspace/inputs"
    );
}

#[tokio::test]
async fn molecule_runtime_refuses_file_set_inputs_on_tasks_sessions_and_turns() {
    let Some(h) = Harness::new().await else {
        return;
    };

    // Seed a Molecule agent in the same org/project.
    const MOL_AGENT: &str = "mol-worker";
    let mol_agent = AgentName::new(MOL_AGENT).unwrap();
    let mol_spec: AgentSpec = serde_json::from_value(json!({
        "project": PROJECT,
        "harness": { "kind": "molecule", "model": "test-model" },
        "resources": { "cpu": "500m", "memory": "512Mi", "workspace": "1Gi" },
        "operations": [{
            "name": OPERATION,
            "deadline": "1h",
            "inputSchema": { "type": "object" },
            "outputSchema": { "type": "object" },
        }],
        "sessions": { "enabled": true },
    }))
    .unwrap();
    let mol_compiled = json!({
        "image": FIXED_IMAGE,
        "harness": "molecule",
        "contract": "v1",
        "resources": { "cpu": "500m", "memory": "512Mi", "workspace": "1Gi" },
        "operations": [{
            "name": OPERATION,
            "deadline": "1h",
            "inputSchema": { "type": "object" },
            "outputSchema": { "type": "object" },
        }],
        "grants": [],
        "sandboxes": [],
        "calls": [],
        "config": { "bundle": MOL_AGENT, "version": 1 },
        "configContents": {},
        "sessions": { "enabled": true },
        "contentHash": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    });
    {
        let mut tx = h.store.engine_tx().await.unwrap();
        daimyo_store::agents::upsert(
            &mut tx,
            ORG,
            PROJECT,
            MOL_AGENT,
            &serde_json::to_value(&mol_spec).unwrap(),
            1,
            daimyo_store::mirror::Origin::Crd,
        )
        .await
        .unwrap();
        daimyo_store::revisions::insert(
            &mut tx,
            ORG,
            MOL_AGENT,
            "r-1",
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            &mol_compiled,
        )
        .await
        .unwrap();
        daimyo_store::revisions::set_ready(&mut tx, ORG, MOL_AGENT, "r-1", true, &json!([]))
            .await
            .unwrap();
        daimyo_store::endpoints::upsert(&mut tx, ORG, MOL_AGENT, "stable", "r-1", None, None)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    let (prod, uploaded) = h
        .produce_artifacts(ASGN_1, &[("spec.md", "text/markdown", b"hello")])
        .await;
    let set_id = create_file_set(
        &h.deps,
        &h.controller(),
        &h.org,
        &CreateFileSetRequest {
            idempotency_key: "seal-mol-reject".to_owned(),
            assignment: Some(ASGN_1.to_owned()),
            source_task: Some(prod),
            source_scope: None,
            source: FileSetSource::Files {
                files: vec![FileSetEntryInput {
                    path: uploaded[0].0.clone(),
                    media: uploaded[0].1.clone(),
                    handle: uploaded[0].2.clone(),
                }],
            },
            seal_digest: Some(format!("sha256:{}", "e".repeat(64))),
            expected_producer: None,
        },
        None,
    )
    .await
    .unwrap()
    .id;

    let fs_input = FileInput {
        file_set: Some(set_id),
        path: format!("{ASGN_1}/design"),
        ..Default::default()
    };

    // 1. Standalone task on Molecule refuses fileSet at admission.
    let admission = Admission::new(Arc::clone(&h.deps));
    let task_err = admission
        .create_task(
            &h.controller(),
            &CreateTask {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: mol_agent.clone(),
                operation: h.operation.clone(),
                input: json!({"prompt": "mol task"}),
                idempotency_key: "mol-task-fs".to_owned(),
                files: vec![fs_input.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(task_err.kind, ProblemKind::PolicyDenied);
    assert_eq!(
        task_err.extra.get("code"),
        Some(&json!("file_set_unsupported_runtime"))
    );

    // 2. Session creation with fileSet on Molecule is refused at admission.
    let sessions = Sessions::new(Arc::clone(&h.deps));
    let sess_err = sessions
        .create(
            &h.controller(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: mol_agent.clone(),
                operation: h.operation.clone(),
                idempotency_key: "mol-sess-fs".to_owned(),
                message: Some(json!({"prompt": "mol session"})),
                files: vec![fs_input.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(sess_err.kind, ProblemKind::PolicyDenied);
    assert_eq!(
        sess_err.extra.get("code"),
        Some(&json!("file_set_unsupported_runtime"))
    );

    // 3. Session creation without fileSet succeeds on Molecule, then a turn
    //    referencing fileSet is refused at admission.
    let mol_sess = sessions
        .create(
            &h.controller(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: mol_agent.clone(),
                operation: h.operation.clone(),
                idempotency_key: "mol-sess-ok".to_owned(),
                message: Some(json!({"prompt": "plain turn"})),
                files: Vec::new(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let turn_err = sessions
        .send(
            &h.controller(),
            &mol_sess.id,
            &SendMessage {
                input: json!({"prompt": "turn with fileSet"}),
                files: vec![fs_input],
                idempotency_key: "mol-turn-fs".to_owned(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(turn_err.kind, ProblemKind::PolicyDenied);
    assert_eq!(
        turn_err.extra.get("code"),
        Some(&json!("file_set_unsupported_runtime"))
    );
}

#[tokio::test]
async fn session_persistence_mixed_keyed_and_file_set_across_hibernation_same_assignment() {
    let Some(h) = Harness::new().await else {
        return;
    };

    // Put three ordinary legacy org files in S3.
    let s3 = h.archive.stores().for_bucket(BUCKET).unwrap();
    let brief_key = format!("projects/{PROJECT}/persist-brief.txt");
    let notes_key = format!("projects/{PROJECT}/persist-notes.txt");
    let extra_key = format!("projects/{PROJECT}/persist-extra.txt");
    for (k, body) in [
        (&brief_key, &b"brief on workspace"[..]),
        (&notes_key, &b"notes alongside fileSet"[..]),
        (&extra_key, &b"extra live follow-up"[..]),
    ] {
        s3.put(
            &object_store::path::Path::from(k.as_str()),
            bytes::Bytes::copy_from_slice(body).into(),
        )
        .await
        .unwrap();
    }

    let doc_bytes = b"verified assignment 1 spec";
    let (prod_a, up_a) = h
        .produce_artifacts(ASGN_1, &[("spec.md", "text/markdown", doc_bytes)])
        .await;
    let set_a = create_file_set(
        &h.deps,
        &h.controller(),
        &h.org,
        &CreateFileSetRequest {
            idempotency_key: "seal-persist-a".to_owned(),
            assignment: Some(ASGN_1.to_owned()),
            source_task: Some(prod_a),
            source_scope: None,
            source: FileSetSource::Files {
                files: vec![FileSetEntryInput {
                    path: up_a[0].0.clone(),
                    media: up_a[0].1.clone(),
                    handle: up_a[0].2.clone(),
                }],
            },
            seal_digest: Some(format!("sha256:{}", "d".repeat(64))),
            expected_producer: None,
        },
        None,
    )
    .await
    .unwrap()
    .id;

    let shutdown = CancellationToken::new();
    let handles = h.spawn_engines(&shutdown);
    let sessions = Sessions::new(Arc::clone(&h.deps));

    // Turn 1: stage `brief.txt` by key on the persistent workspace.
    let created = sessions
        .create(
            &h.controller(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: h.agent.clone(),
                operation: h.operation.clone(),
                idempotency_key: "persist-mixed-1".to_owned(),
                message: Some(json!({"prompt": "turn 1 brief"})),
                files: vec![FileInput {
                    key: Some(brief_key.clone()),
                    path: "brief.txt".to_owned(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let t1_id = h.first_turn_id(&created.id).await;
    assert_eq!(
        h.wait_for_terminal(&t1_id).await.state,
        TaskState::Succeeded
    );

    // Turn 2 (ASGN_1): add a verified `fileSet` ALONGSIDE a keyed `notes.txt`.
    // Must mount ONLY `/workspace/inputs/<ASGN_1>/design` read-only (never
    // masking `/workspace/inputs/brief.txt`) and stage `notes.txt` onto the
    // persistent `workspace` volume alongside the verified slot!
    let turn2 = sessions
        .send(
            &h.controller(),
            &created.id,
            &SendMessage {
                input: json!({"prompt": "turn 2 mixed fileSet + key"}),
                files: vec![
                    FileInput {
                        file_set: Some(set_a),
                        path: format!("{ASGN_1}/design"),
                        ..Default::default()
                    },
                    FileInput {
                        key: Some(notes_key.clone()),
                        path: "notes.txt".to_owned(),
                        ..Default::default()
                    },
                ],
                idempotency_key: "persist-mixed-2".to_owned(),
                assignment: Some(ASGN_1.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        h.wait_for_terminal(&turn2.task.id).await.state,
        TaskState::Succeeded
    );

    // Turn 2b (ASGN_1): send another keyed file `extra.txt` while the fileSet
    // stays mounted. Must deliver live as a legacy JSON array into persistent
    // `/live-workspace/inputs` WITHOUT restarting the pod!
    let turn2b = sessions
        .send(
            &h.controller(),
            &created.id,
            &SendMessage {
                input: json!({"prompt": "turn 2b live key while fileSet mounted"}),
                files: vec![FileInput {
                    key: Some(extra_key.clone()),
                    path: "extra.txt".to_owned(),
                    ..Default::default()
                }],
                idempotency_key: "persist-mixed-2b".to_owned(),
                assignment: Some(ASGN_1.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        h.wait_for_terminal(&turn2b.task.id).await.state,
        TaskState::Succeeded
    );

    let sess_wl = Workload::Session(created.id.clone()).to_string();
    let starts_before_hibernate: Vec<_> = h
        .backend
        .starts()
        .into_iter()
        .filter(|(wl, _, _)| wl == &sess_wl)
        .collect();
    assert_eq!(
        starts_before_hibernate.len(),
        2,
        "Turn 2 restarts onto per-slot RO mount; Turn 2b delivers extra.txt live without restart"
    );
    assert!(starts_before_hibernate[0].2.is_empty());
    assert_eq!(
        starts_before_hibernate[1].2,
        vec![format!("{ASGN_1}/design")]
    );
    let env2_str = starts_before_hibernate[1]
        .1
        .as_deref()
        .expect("turn 2 envelope");
    let env2_val: Value = serde_json::from_str(env2_str).unwrap();
    let env2_paths: Vec<&str> = env2_val["files"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["path"].as_str())
        .collect();
    assert!(
        env2_paths.contains(&"notes.txt"),
        "alongside keyed notes.txt must be staged on workspace: {env2_paths:?}"
    );
    assert!(
        env2_paths.contains(&format!("{ASGN_1}/design/spec.md").as_str()),
        "verified fileSet entry must be staged in RO slot: {env2_paths:?}"
    );

    let live_after_2b = h.backend.live_inputs();
    assert_eq!(live_after_2b.len(), 1);
    assert!(
        live_after_2b[0].1.is_array(),
        "live keyed delivery while fileSet is mounted must remain a legacy JSON array"
    );
    assert_eq!(live_after_2b[0].1[0]["path"], json!("extra.txt"));

    // Stop the engine and hibernate the session (`Hot` -> `Cold`, pod gone).
    shutdown.cancel();
    for handle in handles {
        let _ = handle.await;
    }
    {
        let mut conn = h.store.engine_conn().await.unwrap();
        let pod_handle: Option<Value> =
            sqlx::query_scalar("SELECT pod_handle FROM sessions WHERE id = $1")
                .bind(created.id.as_str())
                .fetch_one(&mut *conn)
                .await
                .unwrap();
        if let Some(raw) = pod_handle {
            let _ = h.backend.finish(&Handle(raw)).await;
        }
        sqlx::query(
            "UPDATE sessions \
             SET state = 'cold', pod_handle = NULL, lease_owner = NULL, lease_expires_at = NULL \
             WHERE id = $1",
        )
        .bind(created.id.as_str())
        .execute(&mut *conn)
        .await
        .unwrap();
    }

    // Turn 3 (ASGN_1, EMPTY `files: []`): wake the hibernated session in the
    // SAME assignment. The resumed pod MUST re-mount `<ASGN_1>/design` read-only
    // and re-verify/re-stage `spec.md` (while the restored workspace keeps
    // `brief.txt`, `notes.txt`, and `extra.txt` unmasked at `/workspace/inputs/`).
    let turn3 = sessions
        .send(
            &h.controller(),
            &created.id,
            &SendMessage {
                input: json!({"prompt": "turn 3 after hibernation, same assignment"}),
                files: Vec::new(),
                idempotency_key: "persist-mixed-3-wake".to_owned(),
                assignment: Some(ASGN_1.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let shutdown2 = CancellationToken::new();
    let handles2 = h.spawn_engines(&shutdown2);
    assert_eq!(
        h.wait_for_terminal(&turn3.task.id).await.state,
        TaskState::Succeeded
    );
    shutdown2.cancel();
    for handle in handles2 {
        let _ = handle.await;
    }

    let starts_after_wake: Vec<_> = h
        .backend
        .starts()
        .into_iter()
        .filter(|(wl, _, _)| wl == &sess_wl)
        .collect();
    assert_eq!(
        starts_after_wake.len(),
        3,
        "hibernated session must cold-resume a new pod for Turn 3"
    );
    assert_eq!(
        starts_after_wake[2].2,
        vec![format!("{ASGN_1}/design")],
        "empty follow-up after hibernation in the same assignment MUST restore the active fileSet RO slot"
    );
    let wake_env_str = starts_after_wake[2]
        .1
        .as_deref()
        .expect("cold-resumed pod must re-stage inherited verified fileSet");
    let (_, wake_bytes) = fetch_and_verify_envelope(wake_env_str).await;
    assert_eq!(
        wake_bytes[&format!("{ASGN_1}/design/spec.md")],
        doc_bytes,
        "cold-resumed pod must stage exact verified bytes of the inherited fileSet"
    );
}

#[tokio::test]
async fn adoption_does_not_skip_failed_delivery_retry_or_forget_mounted_set_after_empty_followup() {
    let Some(h) = Harness::new().await else {
        return;
    };

    let s3 = h.archive.stores().for_bucket(BUCKET).unwrap();
    let retry_key = format!("projects/{PROJECT}/retry-input.txt");
    s3.put(
        &object_store::path::Path::from(retry_key.as_str()),
        bytes::Bytes::from_static(b"must be delivered on retry").into(),
    )
    .await
    .unwrap();

    let doc_bytes = b"mounted before empty follow-up";
    let (prod_a, up_a) = h
        .produce_artifacts(ASGN_1, &[("design.md", "text/markdown", doc_bytes)])
        .await;
    let set_a = create_file_set(
        &h.deps,
        &h.controller(),
        &h.org,
        &CreateFileSetRequest {
            idempotency_key: "seal-adopt-a".to_owned(),
            assignment: Some(ASGN_1.to_owned()),
            source_task: Some(prod_a),
            source_scope: None,
            source: FileSetSource::Files {
                files: vec![FileSetEntryInput {
                    path: up_a[0].0.clone(),
                    media: up_a[0].1.clone(),
                    handle: up_a[0].2.clone(),
                }],
            },
            seal_digest: Some(format!("sha256:{}", "e".repeat(64))),
            expected_producer: None,
        },
        None,
    )
    .await
    .unwrap()
    .id;

    let sessions = Sessions::new(Arc::clone(&h.deps));

    // --- Part A: Pre-deploy failed live delivery retry after supervisor adoption ---
    let shutdown1 = CancellationToken::new();
    let handles1 = h.spawn_engines(&shutdown1);

    let sess_a = sessions
        .create(
            &h.controller(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: h.agent.clone(),
                operation: h.operation.clone(),
                idempotency_key: "adopt-retry-sess".to_owned(),
                message: Some(json!({"prompt": "turn 1 warmup"})),
                files: Vec::new(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let a_t1 = h.first_turn_id(&sess_a.id).await;
    assert_eq!(h.wait_for_terminal(&a_t1).await.state, TaskState::Succeeded);

    // Inject live delivery failure for Turn 2 (`key: retry.txt`).
    h.backend.set_fail_live_inputs(true);
    let a_t2 = sessions
        .send(
            &h.controller(),
            &sess_a.id,
            &SendMessage {
                input: json!({"prompt": "turn 2 fails live delivery"}),
                files: vec![FileInput {
                    key: Some(retry_key.clone()),
                    path: "retry.txt".to_owned(),
                    ..Default::default()
                }],
                idempotency_key: "adopt-retry-t2".to_owned(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let a_t2_row = h.wait_for_terminal(&a_t2.task.id).await;
    assert_eq!(a_t2_row.state, TaskState::Failed);
    assert!(
        a_t2_row.a2a_task_id.is_none(),
        "failed live delivery turn must not record an a2a_task_id"
    );

    // --- Part B setup: session with mounted fileSet followed by empty follow-up ---
    let sess_b = sessions
        .create(
            &h.controller(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: h.agent.clone(),
                operation: h.operation.clone(),
                idempotency_key: "adopt-empty-sess".to_owned(),
                message: Some(json!({"prompt": "turn 1 mount fileSet"})),
                files: vec![FileInput {
                    file_set: Some(set_a),
                    path: format!("{ASGN_1}/design"),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let b_t1 = h.first_turn_id(&sess_b.id).await;
    assert_eq!(h.wait_for_terminal(&b_t1).await.state, TaskState::Succeeded);

    let b_t2 = sessions
        .send(
            &h.controller(),
            &sess_b.id,
            &SendMessage {
                input: json!({"prompt": "turn 2 empty same-assignment follow-up"}),
                files: Vec::new(),
                idempotency_key: "adopt-empty-t2".to_owned(),
                assignment: Some(ASGN_1.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        h.wait_for_terminal(&b_t2.task.id).await.state,
        TaskState::Succeeded
    );

    // Simulate engine deploy/restart: stop supervisors while leaving BOTH live
    // pods intact in FakeBackend and `pod_handle` intact in Postgres, then clear
    // leases so the new replica adopts both running pods.
    shutdown1.cancel();
    for handle in handles1 {
        let _ = handle.await;
    }
    {
        let mut conn = h.store.engine_conn().await.unwrap();
        sqlx::query(
            "UPDATE sessions SET lease_owner = NULL, lease_expires_at = NULL \
             WHERE id = ANY($1)",
        )
        .bind(vec![sess_a.id.as_str(), sess_b.id.as_str()])
        .execute(&mut *conn)
        .await
        .unwrap();
    }

    h.backend.set_fail_live_inputs(false);
    h.backend.clear_live_inputs();

    let shutdown2 = CancellationToken::new();
    let handles2 = h.spawn_engines(&shutdown2);

    // Part A check: retry Turn 3 with IDENTICAL `key: retry.txt` on the adopted
    // pod. The adopted supervisor MUST NOT treat failed Turn 2 as loaded — it
    // MUST deliver `retry.txt` via `fetch_inputs`!
    let a_t3 = sessions
        .send(
            &h.controller(),
            &sess_a.id,
            &SendMessage {
                input: json!({"prompt": "turn 3 identical retry after adoption"}),
                files: vec![FileInput {
                    key: Some(retry_key.clone()),
                    path: "retry.txt".to_owned(),
                    ..Default::default()
                }],
                idempotency_key: "adopt-retry-t3".to_owned(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        h.wait_for_terminal(&a_t3.task.id).await.state,
        TaskState::Succeeded
    );

    let live_after_adopt = h.backend.live_inputs();
    assert_eq!(
        live_after_adopt.len(),
        1,
        "adopted supervisor MUST deliver identical retry after pre-deploy failure: {live_after_adopt:?}"
    );
    assert_eq!(live_after_adopt[0].1[0]["path"], json!("retry.txt"));

    // Part B check: send Turn 3 on session B with a NEW assignment (`ASGN_2`,
    // empty `files: []`). Because the adopted supervisor remembered the still-
    // mounted `<ASGN_1>/design` slot across empty Turn 2, it MUST restart the
    // pod without `<ASGN_1>/design` and pass `pruneSlots: [<ASGN_1>/design]`!
    let b_t3 = sessions
        .send(
            &h.controller(),
            &sess_b.id,
            &SendMessage {
                input: json!({"prompt": "turn 3 assignment changed after adoption"}),
                files: Vec::new(),
                idempotency_key: "adopt-empty-t3-asgn2".to_owned(),
                assignment: Some(ASGN_2.to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        h.wait_for_terminal(&b_t3.task.id).await.state,
        TaskState::Succeeded
    );

    shutdown2.cancel();
    for handle in handles2 {
        let _ = handle.await;
    }

    let sess_b_wl = Workload::Session(sess_b.id.clone()).to_string();
    let sess_b_starts: Vec<_> = h
        .backend
        .starts()
        .into_iter()
        .filter(|(wl, _, _)| wl == &sess_b_wl)
        .collect();
    assert_eq!(
        sess_b_starts.len(),
        2,
        "adopted supervisor must restart pod when assignment changes after an empty follow-up: {sess_b_starts:?}"
    );
    assert_eq!(sess_b_starts[0].2, vec![format!("{ASGN_1}/design")]);
    assert!(
        sess_b_starts[1].2.is_empty(),
        "restarted pod after assignment change must unmount old fileSet slots"
    );
    let b_t3_env: Value = serde_json::from_str(
        sess_b_starts[1]
            .1
            .as_deref()
            .expect("restarted pod must carry pruneSlots envelope"),
    )
    .unwrap();
    assert_eq!(
        b_t3_env["pruneSlots"],
        json!([format!("{ASGN_1}/design")]),
        "adopted supervisor must prune <ASGN_1>/design on assignment change"
    );
}
