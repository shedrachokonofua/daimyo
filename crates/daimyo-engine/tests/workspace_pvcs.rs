//! Integration tests for Phase 1A: persistent block workspace PVCs,
//! grace-period cold retention, hybrid PVC→VolumeSnapshot compaction,
//! post-compaction thin-clone resume, fork snapshot protection, rewind, and
//! close cleanup.
mod support;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use daimyo_authz::Authorizer;
use daimyo_broker::{Broker, BrokerConfig, ModelKeyRequest, ModelKeys, StaticSecrets};
use daimyo_config::CompiledOperation;
use daimyo_engine::session::workspace_compaction::sweep_compactable_pvcs;
use daimyo_engine::session::{
    CreateSession, ForkSession, Restore, RewindSession, SendMessage, SessionEngine, Sessions,
};
use daimyo_engine::{
    AuthzSource, EngineConfig, EngineDeps, Metrics, WorkspacePvcConfig, reap_orphan_task_objects,
};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::{FakeBackend, workspace_pvc_name, workspace_snapshot_name};
use daimyo_store::Store;
use daimyo_types::crd::{
    ConfigRef, GrantSpec, ModelGrant, OrgSpec, Quotas, Resources, SessionsSpec,
};
use daimyo_types::grants::SecretString;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SessionId};
use daimyo_types::principal::Principal;
use daimyo_types::session::SessionState;
use daimyo_types::task::TaskState;
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use tokio_util::sync::CancellationToken;
use url::Url;

const ORG: &str = "seven30";
const PROJECT: &str = "marrow";
const AGENT: &str = "marrow";
const NAMESPACE: &str = "seven30-tasks";

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!("DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with `task dev:up`")
    })
}

fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("scheme");
    let (creds, tail) = rest.split_once('@').expect("credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

#[derive(Default)]
struct Keys;

#[async_trait]
impl ModelKeys for Keys {
    async fn create(&self, _req: ModelKeyRequest) -> daimyo_broker::Result<(String, SecretString)> {
        Ok((
            format!("key-{}", ulid::Ulid::generate()),
            SecretString::new("sk-test"),
        ))
    }
    async fn delete(&self, _key_id: &str) -> daimyo_broker::Result<()> {
        Ok(())
    }
    async fn spend(&self, _key_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(Some(0.0))
    }
    async fn user_spend(&self, _user_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(None)
    }
}

struct Baseline(Arc<Authorizer>);

#[async_trait]
impl AuthzSource for Baseline {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
        Ok(self.0.clone())
    }
}

struct PvcHarness {
    _cleanup: support::CleanupFixture,
    _db: daimyo_store::TestDatabase,
    owner_url: String,
    backend: Arc<FakeBackend>,
    deps: Arc<EngineDeps>,
    org: OrgName,
}

impl PvcHarness {
    async fn new(idle: Duration, pvc_grace: Duration) -> Self {
        let db = daimyo_store::TestDatabase::create(&base_url())
            .await
            .expect("create test database");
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

        let mut org_spec = serde_json::to_value(OrgSpec {
            external_agents: Default::default(),
            token_exchange: Vec::new(),
            litellm: None,
            lease_groups: Default::default(),
            issuers: Vec::new(),
            namespaces: daimyo_types::crd::Namespaces {
                config: "org-seven30".to_owned(),
                tasks: NAMESPACE.to_owned(),
            },
            quotas: Quotas {
                concurrent_tasks: Some(10),
                concurrent_sandboxes: None,
                concurrent_sessions: Some(10),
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
        if let Some(obj) = org_spec.as_object_mut() {
            obj.remove("git");
        }

        let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
        daimyo_store::orgs::upsert(&mut conn, ORG, &org_spec, 1)
            .await
            .expect("org");
        seed_agent(&mut conn, &org, &project, idle).await;
        conn.close().await.expect("close");

        let cleanup = support::CleanupFixture::new(
            false,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await;
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.test").unwrap(),
            signer,
        ));
        let broker = Arc::new(Broker::new(
            Arc::new(Keys),
            issuer,
            cleanup.configure(BrokerConfig::new(
                Url::parse("http://litellm.test").unwrap(),
                Url::parse("http://daimyo.test").unwrap(),
                Url::parse("http://git.test").unwrap(),
            )),
            Arc::new(StaticSecrets::new()),
        ));
        let backend = Arc::new(FakeBackend::new().with_workspace_pvcs());
        let cfg = EngineConfig {
            replica_id: format!("test-{}", ulid::Ulid::generate()),
            lease_ttl: Duration::from_secs(30),
            lease_renew: Duration::from_secs(5),
            poll_interval: Duration::from_millis(20),
            snapshot_timeout: Duration::from_secs(1),
            workspace_pvc: Some(WorkspacePvcConfig {
                storage_class: "ceph-rbd".to_owned(),
                snapshot_class: "ceph-rbd-snapshot".to_owned(),
                default_size: "20Gi".to_owned(),
                pvc_grace,
                compaction_interval: Duration::from_secs(1),
            }),
            ..EngineConfig::default()
        };
        let search = daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &cfg);
        let deps = Arc::new(EngineDeps {
            store: store.share(),
            live: None,
            backend: backend.clone(),
            broker,
            archive: None,
            metrics: Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(Baseline(Arc::new(Authorizer::new(&[]).expect("baseline")))),
            cfg,
            sandbox: None,
            workflow: None,
            search,
        });
        Self {
            _cleanup: cleanup,
            _db: db,
            owner_url,
            backend,
            deps,
            org,
        }
    }

    fn sessions(&self) -> Sessions {
        Sessions::new(self.deps.clone())
    }

    fn principal(&self) -> Principal {
        Principal::User {
            org: self.org.clone(),
            id: "shdrch".to_owned(),
            groups: Vec::new(),
        }
    }

    fn create(&self, message: Option<Value>) -> CreateSession {
        CreateSession {
            memory: Vec::new(),
            org: self.org.clone(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(AGENT).unwrap(),
            operation: OperationName::new("say").unwrap(),
            endpoint: None,
            idle_ttl: None,
            max_lifetime: None,
            message,
            idempotency_key: ulid::Ulid::generate().to_string(),
            trigger: daimyo_types::task::TriggerKind::Api,
            outcome: None,
            key: None,
            on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
            ..Default::default()
        }
    }

    async fn row(&self, id: &SessionId) -> daimyo_store::sessions::SessionRow {
        let mut conn = PgConnection::connect(&self.owner_url)
            .await
            .expect("connect");
        let row = daimyo_store::sessions::get(&mut conn, id)
            .await
            .expect("get")
            .expect("row");
        conn.close().await.expect("close");
        row
    }

    async fn until_state(
        &self,
        id: &SessionId,
        state: SessionState,
    ) -> daimyo_store::sessions::SessionRow {
        for _ in 0..200 {
            let row = self.row(id).await;
            if row.state == state {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "session {id} never reached {state:?}: {:?}",
            self.row(id).await.state
        );
    }

    async fn wait_turn_succeeded(&self, id: &SessionId, turn_number: i32) {
        for _ in 0..200 {
            let mut conn = PgConnection::connect(&self.owner_url)
                .await
                .expect("connect");
            let turns = daimyo_store::sessions::turns(&mut conn, id)
                .await
                .expect("turns");
            conn.close().await.expect("close");
            if turns
                .iter()
                .any(|t| t.turn == Some(turn_number) && t.state == TaskState::Succeeded)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("turn {turn_number} of session {id} did not succeed in time");
    }
}

async fn seed_agent(conn: &mut PgConnection, org: &OrgName, project: &ProjectName, idle: Duration) {
    let compiled = daimyo_config::CompiledRevision {
        requirements: Vec::new(),
        session_machine: None,
        trust: Default::default(),
        image: "registry.example/marrow@sha256:4f".to_owned(),
        harness: Some(daimyo_types::crd::HarnessKind::Omp),
        harness_image_custom: false,
        tool_policies: None,
        contract: "v1".to_owned(),
        operations: vec![CompiledOperation {
            name: OperationName::new("say").unwrap(),
            input_schema: json!({"type": "object"}),
            output_schema: json!({"type": "object"}),
            deadline: None,
        }],
        resources: Resources {
            cpu: "1".into(),
            memory: "2Gi".into(),
            workspace: "4Gi".into(),
            requests: None,
        },
        grants: vec![GrantSpec {
            name: "models".into(),
            model: Some(ModelGrant {
                models: vec!["marrow-author".into()],
                budget_usd: Some(5.0),
                gateway: false,
            }),
            git: None,
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }],
        sandboxes: Vec::new(),
        calls: Vec::new(),
        durability: None,
        config: Some(ConfigRef {
            bundle: "marrow".into(),
            version: 7,
        }),
        config_contents: json!({}),
        content_hash: "hash".into(),
        memory: Vec::new(),
        mounts: Vec::new(),
        git_author: None,
    };
    daimyo_store::agents::upsert(
        conn,
        org.as_str(),
        project.as_str(),
        AGENT,
        &serde_json::to_value(daimyo_types::crd::AgentSpec {
            requirements: Vec::new(),
            trust: Default::default(),
            project: project.clone(),
            description: None,
            contract: "v1".into(),
            image: Some(compiled.image.clone()),
            harness: None,
            resources: compiled.resources.clone(),
            operations: Vec::new(),
            config: compiled.config.clone(),
            grants: Vec::new(),
            sandboxes: Vec::new(),
            calls: Vec::new(),
            durability: None,
            triggers: Vec::new(),
            schedules: Vec::new(),
            endpoints: Default::default(),
            sessions: Some(SessionsSpec {
                enabled: true,
                idle_ttl: Some(
                    daimyo_types::crd::Duration::parse(&format!("{}s", idle.as_secs().max(1)))
                        .unwrap(),
                ),
                max_lifetime: Some(daimyo_types::crd::Duration::parse("3600s").unwrap()),
                background_jobs: false,
                budget_usd: None,
                machine: None,
            }),
            memory: Vec::new(),
            mounts: Vec::new(),
            git: None,
        })
        .unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("agent");
    daimyo_store::revisions::insert(
        conn,
        org.as_str(),
        AGENT,
        "r-1",
        "hash",
        &serde_json::to_value(&compiled).unwrap(),
    )
    .await
    .expect("revision");
    daimyo_store::revisions::set_ready(conn, org.as_str(), AGENT, "r-1", true, &json!([]))
        .await
        .expect("ready");
    daimyo_store::endpoints::upsert(conn, org.as_str(), AGENT, "stable", "r-1", None, None)
        .await
        .expect("endpoint");
}

#[tokio::test]
async fn pvc_session_attach_cold_grace_resume_compaction_thin_clone_and_close() {
    let harness = PvcHarness::new(Duration::from_secs(1), Duration::from_secs(86_400)).await;
    let shutdown = CancellationToken::new();
    let engine = tokio::spawn(SessionEngine::new(harness.deps.clone()).run(shutdown.clone()));

    let principal = harness.principal();
    let sessions = harness.sessions();
    let view = sessions
        .create(&principal, &harness.create(Some(json!({"text": "turn 1"}))))
        .await
        .expect("create");
    let id = view.id.clone();
    let pvc_name = workspace_pvc_name(&Workload::Session(id.clone()));

    // Turn 1 runs on a persistent PVC with no source snapshot.
    harness.wait_turn_succeeded(&id, 1).await;
    let hot_row = harness.row(&id).await;
    assert_eq!(hot_row.workspace_pvc.as_deref(), Some(pvc_name.as_str()));
    assert_eq!(hot_row.workspace_snapshot, None);
    assert_eq!(hot_row.workspace_pvc_detached_at, None);
    assert_eq!(
        harness
            .backend
            .workspace_pvcs()
            .get(&(NAMESPACE.to_owned(), pvc_name.clone())),
        Some(&None)
    );

    // Async turn-boundary snapshot `ws-<session>-t1` lands shortly after turn 1.
    let turn1_snap = workspace_snapshot_name(&Workload::Session(id.clone()), "t1");
    for _ in 0..50 {
        if harness
            .backend
            .workspace_snapshots()
            .contains_key(&(NAMESPACE.to_owned(), turn1_snap.clone()))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        harness
            .backend
            .workspace_snapshots()
            .contains_key(&(NAMESPACE.to_owned(), turn1_snap)),
        "turn 1 VolumeSnapshot should be created asynchronously"
    );

    // Session idles out to cold: sidecar tar.zst snapshot is skipped, PVC stays
    // intact during the 24h grace window, and detached_at is stamped.
    let cold_row = harness.until_state(&id, SessionState::Cold).await;
    assert_eq!(cold_row.workspace_pvc.as_deref(), Some(pvc_name.as_str()));
    assert!(cold_row.workspace_pvc_detached_at.is_some());
    assert!(
        harness
            .backend
            .execs()
            .iter()
            .all(|(_, argv)| !argv.iter().any(|arg| arg == "snapshot")),
        "PVC cold transition must skip S3 tar.zst snapshot exec"
    );
    assert!(
        harness
            .backend
            .workspace_pvcs()
            .contains_key(&(NAMESPACE.to_owned(), pvc_name.clone()))
    );

    // Compaction within the 24h grace window leaves the PVC untouched.
    assert_eq!(sweep_compactable_pvcs(&harness.deps, 16).await.unwrap(), 0);
    assert!(
        harness
            .backend
            .workspace_pvcs()
            .contains_key(&(NAMESPACE.to_owned(), pvc_name.clone()))
    );

    // Resuming within grace reuses the existing PVC in place (no snapshot clone).
    sessions
        .send(
            &principal,
            &id,
            &SendMessage {
                input: json!({"text": "turn 2"}),
                interrupt: false,
                steer: None,
                idempotency_key: ulid::Ulid::generate().to_string(),
                trigger: daimyo_types::task::TriggerKind::Api,
                files: Vec::new(),
                outcome: None,
                ..Default::default()
            },
        )
        .await
        .expect("turn 2");
    harness.wait_turn_succeeded(&id, 2).await;
    let resumed_row = harness.row(&id).await;
    assert_eq!(
        resumed_row.workspace_pvc.as_deref(),
        Some(pvc_name.as_str())
    );
    assert_eq!(resumed_row.workspace_pvc_detached_at, None);
    assert_eq!(
        harness
            .backend
            .workspace_pvcs()
            .get(&(NAMESPACE.to_owned(), pvc_name.clone())),
        Some(&None),
        "in-grace resume reuses existing PVC without cloning from snapshot"
    );

    // Let session go cold again, then backdate detached_at past 24h grace.
    harness.until_state(&id, SessionState::Cold).await;
    // Wait briefly until retiring_pod_handle clears after teardown.
    for _ in 0..50 {
        let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
        let retiring: Option<Value> =
            sqlx::query_scalar("SELECT retiring_pod_handle FROM sessions WHERE id = $1")
                .bind(id.as_str())
                .fetch_one(&mut conn)
                .await
                .unwrap();
        conn.close().await.unwrap();
        if retiring.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    let old_detached = Utc::now() - chrono::Duration::hours(25);
    daimyo_store::sessions::mark_workspace_pvc_detached(&mut conn, &id, old_detached)
        .await
        .unwrap();
    conn.close().await.unwrap();

    // Compaction creates a cold VolumeSnapshot, updates Postgres, and deletes the PVC.
    assert_eq!(sweep_compactable_pvcs(&harness.deps, 16).await.unwrap(), 1);
    let compacted_row = harness.row(&id).await;
    assert_eq!(compacted_row.workspace_pvc, None);
    assert_eq!(compacted_row.workspace_pvc_detached_at, None);
    let cold_snap = compacted_row
        .workspace_snapshot
        .clone()
        .expect("compacted VolumeSnapshot recorded");
    assert!(cold_snap.contains("-cold-"), "{cold_snap}");
    assert!(
        !harness
            .backend
            .workspace_pvcs()
            .contains_key(&(NAMESPACE.to_owned(), pvc_name.clone())),
        "compaction deletes the PVC"
    );
    assert_eq!(
        harness
            .backend
            .workspace_snapshots()
            .get(&(NAMESPACE.to_owned(), cold_snap.clone())),
        Some(&pvc_name)
    );

    // Resuming after compaction thin-clones a new PVC from the cold VolumeSnapshot.
    sessions
        .send(
            &principal,
            &id,
            &SendMessage {
                input: json!({"text": "turn 3"}),
                interrupt: false,
                steer: None,
                idempotency_key: ulid::Ulid::generate().to_string(),
                trigger: daimyo_types::task::TriggerKind::Api,
                files: Vec::new(),
                outcome: None,
                ..Default::default()
            },
        )
        .await
        .expect("turn 3");
    harness.wait_turn_succeeded(&id, 3).await;
    let cloned_row = harness.row(&id).await;
    assert_eq!(cloned_row.workspace_pvc.as_deref(), Some(pvc_name.as_str()));
    assert_eq!(cloned_row.workspace_snapshot, None);
    assert_eq!(
        harness
            .backend
            .workspace_pvcs()
            .get(&(NAMESPACE.to_owned(), pvc_name.clone())),
        Some(&Some(cold_snap)),
        "post-compaction resume thin-clones from the compacted VolumeSnapshot"
    );

    // Closing the session deletes its PVC cleanly.
    sessions.close(&principal, &id).await.expect("close");
    for _ in 0..100 {
        if !harness
            .backend
            .workspace_pvcs()
            .contains_key(&(NAMESPACE.to_owned(), pvc_name.clone()))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !harness
            .backend
            .workspace_pvcs()
            .contains_key(&(NAMESPACE.to_owned(), pvc_name)),
        "close cleanup deletes the workspace PVC"
    );

    shutdown.cancel();
    let _ = engine.await;
}

#[tokio::test]
async fn pvc_session_fork_protects_shared_snapshot_and_rewind_handles_both_modes() {
    let harness = PvcHarness::new(Duration::from_secs(60), Duration::from_secs(86_400)).await;
    let shutdown = CancellationToken::new();
    let engine = tokio::spawn(SessionEngine::new(harness.deps.clone()).run(shutdown.clone()));

    let principal = harness.principal();
    let sessions = harness.sessions();
    let parent_view = sessions
        .create(&principal, &harness.create(Some(json!({"text": "p1"}))))
        .await
        .expect("create parent");
    let parent_id = parent_view.id.clone();
    harness.wait_turn_succeeded(&parent_id, 1).await;
    sessions
        .send(
            &principal,
            &parent_id,
            &SendMessage {
                input: json!({"text": "p2"}),
                interrupt: false,
                steer: None,
                idempotency_key: ulid::Ulid::generate().to_string(),
                trigger: daimyo_types::task::TriggerKind::Api,
                files: Vec::new(),
                outcome: None,
                ..Default::default()
            },
        )
        .await
        .expect("p2");
    harness.wait_turn_succeeded(&parent_id, 2).await;

    // Fork parent at latest turn: creates a fork VolumeSnapshot of parent's PVC.
    let child_view = sessions
        .fork(
            &principal,
            &parent_id,
            &ForkSession {
                at_turn: None,
                message: None,
                idempotency_key: ulid::Ulid::generate().to_string(),
            },
        )
        .await
        .expect("fork parent");
    let child_id = child_view.id.clone();
    let fork_snap = workspace_snapshot_name(
        &Workload::Session(parent_id.clone()),
        &format!("fork-{child_id}"),
    );
    let child_row = harness.row(&child_id).await;
    assert_eq!(
        child_row.workspace_snapshot.as_deref(),
        Some(fork_snap.as_str())
    );
    assert!(
        harness
            .backend
            .workspace_snapshots()
            .contains_key(&(NAMESPACE.to_owned(), fork_snap.clone()))
    );

    // Rewind parent with Restore::Conversation leaves its PVC untouched.
    let parent_pvc = workspace_pvc_name(&Workload::Session(parent_id.clone()));
    sessions
        .rewind(
            &principal,
            &parent_id,
            &RewindSession {
                to_turn: 2,
                restore: Restore::Conversation,
                message: None,
                idempotency_key: ulid::Ulid::generate().to_string(),
            },
        )
        .await
        .expect("conversation rewind");
    assert_eq!(
        harness.row(&parent_id).await.workspace_pvc.as_deref(),
        Some(parent_pvc.as_str())
    );
    assert!(
        harness
            .backend
            .workspace_pvcs()
            .contains_key(&(NAMESPACE.to_owned(), parent_pvc.clone()))
    );

    // Rewind parent with Restore::Both to turn 1 deletes current PVC and points
    // workspace_snapshot at `ws-<parent>-t1`.
    let turn1_snap = workspace_snapshot_name(&Workload::Session(parent_id.clone()), "t1");
    sessions
        .rewind(
            &principal,
            &parent_id,
            &RewindSession {
                to_turn: 1,
                restore: Restore::Both,
                message: None,
                idempotency_key: ulid::Ulid::generate().to_string(),
            },
        )
        .await
        .expect("both rewind");
    let rewound_row = harness.row(&parent_id).await;
    assert_eq!(rewound_row.workspace_pvc, None);
    assert_eq!(
        rewound_row.workspace_snapshot.as_deref(),
        Some(turn1_snap.as_str())
    );
    assert!(
        !harness
            .backend
            .workspace_pvcs()
            .contains_key(&(NAMESPACE.to_owned(), parent_pvc))
    );

    // Close parent and backdate ended_at past the reap margin: `reap_orphan_task_objects`
    // must NOT delete `fork_snap` while `child` still references it.
    sessions
        .close(&principal, &parent_id)
        .await
        .expect("close parent");
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    sqlx::query("UPDATE sessions SET ended_at = $2 WHERE id = $1")
        .bind(parent_id.as_str())
        .bind(Utc::now() - chrono::Duration::hours(2))
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();

    reap_orphan_task_objects(&harness.deps).await;
    assert!(
        harness
            .backend
            .workspace_snapshots()
            .contains_key(&(NAMESPACE.to_owned(), fork_snap.clone())),
        "orphan reaper must preserve VolumeSnapshot still referenced by a live fork"
    );

    // Once the child closes, its reference is gone and the orphan reaper can delete `fork_snap`.
    sessions
        .close(&principal, &child_id)
        .await
        .expect("close child");
    reap_orphan_task_objects(&harness.deps).await;
    assert!(
        !harness
            .backend
            .workspace_snapshots()
            .contains_key(&(NAMESPACE.to_owned(), fork_snap)),
        "once no live session references the VolumeSnapshot, orphan reaper deletes it"
    );

    shutdown.cancel();
    let _ = engine.await;
}
