//! Runtime Swarm engine integration tests (SPEC-0005 Stage 1B).

mod support;

use std::sync::Arc;
use std::time::Duration;

use daimyo_authz::Authorizer;
use daimyo_broker::{Broker, BrokerConfig, ModelKeyRequest, ModelKeys, StaticSecrets};
use daimyo_config::CompiledOperation;
use daimyo_engine::session::{ForkSession, Restore, RewindSession, SendMessage, Sessions};
use daimyo_engine::swarm::{
    CreateSwarm, CreateSwarmItem, CreateSwarmMember, PatchSwarmItemReq, PostSwarmMessage, Swarms,
    WorkflowKickoffOutcome,
};
use daimyo_engine::{AuthzSource, EngineConfig, EngineDeps, Metrics};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::FakeBackend;
use daimyo_store::Store;
use daimyo_types::crd::{
    ConfigRef, GrantSpec, ModelGrant, OrgSpec, Quotas, Resources, SessionsSpec,
};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, SwarmId,
};
use daimyo_types::principal::Principal;
use daimyo_types::problem::ProblemKind;
use daimyo_types::session::{SessionState, SwarmBusyPolicy};
use daimyo_types::swarm::{SwarmEventKind, SwarmIdentity, SwarmItemStatus, SwarmState};
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use url::Url;

const ORG: &str = "seven30";
const PROJECT: &str = "metatron";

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

struct FakeModelKeys {
    spend: Arc<std::sync::Mutex<f64>>,
}

#[async_trait::async_trait]
impl ModelKeys for FakeModelKeys {
    async fn create(
        &self,
        _request: ModelKeyRequest,
    ) -> Result<(String, daimyo_types::grants::SecretString), daimyo_broker::BrokerError> {
        Ok((
            "key-1".into(),
            daimyo_types::grants::SecretString::new("sk-test"),
        ))
    }

    async fn spend(&self, _key_id: &str) -> Result<Option<f64>, daimyo_broker::BrokerError> {
        Ok(Some(*self.spend.lock().expect("spend lock")))
    }

    async fn user_spend(&self, _user_id: &str) -> Result<Option<f64>, daimyo_broker::BrokerError> {
        Ok(Some(*self.spend.lock().expect("spend lock")))
    }

    async fn delete(&self, _key_id: &str) -> Result<(), daimyo_broker::BrokerError> {
        Ok(())
    }
}

struct BaselineAuthz;

#[async_trait::async_trait]
impl AuthzSource for BaselineAuthz {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
        Ok(Arc::new(Authorizer::for_org(&[]).expect("baseline")))
    }
}

struct SwarmHarness {
    _db: daimyo_store::TestDatabase,
    owner_url: String,
    deps: Arc<EngineDeps>,
    org: OrgName,
    project: ProjectName,
    spend: Arc<std::sync::Mutex<f64>>,
}

impl SwarmHarness {
    fn engine(store: Store, broker: Arc<Broker>) -> Arc<EngineDeps> {
        let cfg = EngineConfig::default();
        let search = daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &cfg);
        Arc::new(EngineDeps {
            store,
            live: None,
            backend: Arc::new(FakeBackend::new()),
            broker,
            authz: Arc::new(BaselineAuthz),
            archive: None,
            sandbox: None,
            workflow: None,
            a2a_http: reqwest::Client::new(),
            metrics: Metrics::new(),
            cfg,
            search,
        })
    }

    async fn new() -> Self {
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
                concurrent_tasks: Some(10),
                concurrent_sandboxes: None,
                concurrent_sessions: Some(5),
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
        if let Some(obj) = spec.as_object_mut() {
            obj.remove("git");
        }
        let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
        daimyo_store::orgs::upsert(&mut conn, ORG, &spec, 1)
            .await
            .expect("org");
        seed_agent(
            &mut conn,
            &org,
            &project,
            "recon",
            daimyo_types::crd::HarnessKind::Molecule,
            Default::default(),
        )
        .await;
        seed_agent(
            &mut conn,
            &org,
            &project,
            "auth",
            daimyo_types::crd::HarnessKind::Omp,
            Default::default(),
        )
        .await;
        seed_agent(
            &mut conn,
            &org,
            &project,
            "verifier",
            daimyo_types::crd::HarnessKind::Molecule,
            Default::default(),
        )
        .await;
        seed_agent(
            &mut conn,
            &org,
            &project,
            "external-bot",
            daimyo_types::crd::HarnessKind::Molecule,
            daimyo_types::crd::AgentTrust::External,
        )
        .await;
        seed_agent(
            &mut conn,
            &org,
            &ProjectName::new("otherproj").unwrap(),
            "foreign-agent",
            daimyo_types::crd::HarnessKind::Molecule,
            Default::default(),
        )
        .await;
        conn.close().await.expect("close");

        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.example").unwrap(),
            signer,
        ));
        let spend = Arc::new(std::sync::Mutex::new(0.0));
        let broker = Arc::new(Broker::new(
            Arc::new(FakeModelKeys {
                spend: spend.clone(),
            }),
            issuer,
            BrokerConfig::new(
                Url::parse("https://litellm.example").unwrap(),
                Url::parse("https://daimyo.example").unwrap(),
                Url::parse("https://git.example").unwrap(),
            ),
            Arc::new(StaticSecrets::new()),
        ));
        let deps = Self::engine(store, broker);
        Self {
            _db: db,
            owner_url,
            deps,
            org,
            project,
            spend,
        }
    }

    fn set_spend(&self, usd: f64) {
        *self.spend.lock().expect("spend lock") = usd;
    }

    fn owner(&self) -> Principal {
        Principal::Service {
            org: self.org.clone(),
            id: "service:metatron".into(),
        }
    }

    fn member_principal(
        &self,
        swarm: &SwarmId,
        alias: &str,
        session: &SessionId,
        agent: &str,
    ) -> Principal {
        Principal::Workload {
            trust: Default::default(),
            org: self.org.clone(),
            project: self.project.clone(),
            agent: AgentName::new(agent).unwrap(),
            workload: Workload::Session(session.clone()),
            revision: RevisionId::new("r-1").unwrap(),
            act: Some(daimyo_types::principal::Actor::new(
                "service:metatron",
                None,
            )),
            swarm: Some(SwarmIdentity {
                id: swarm.clone(),
                alias: alias.to_owned(),
            }),
        }
    }

    fn swarms(&self) -> Swarms {
        Swarms::new(self.deps.clone())
    }

    fn sessions(&self) -> Sessions {
        Sessions::new(self.deps.clone())
    }

    fn member(&self, agent: &str, alias: Option<&str>, warm: bool) -> CreateSwarmMember {
        CreateSwarmMember {
            agent: AgentName::new(agent).unwrap(),
            operation: OperationName::new("say").unwrap(),
            endpoint: None,
            alias: alias.map(str::to_owned),
            idle_ttl: None,
            turn_budget_usd: None,
            warm,
            reply_to: None,
            memory: Vec::new(),
            declared_memory: Vec::new(),
            idempotency_key: None,
        }
    }
}

async fn seed_agent(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    name: &str,
    harness: daimyo_types::crd::HarnessKind,
    trust: daimyo_types::crd::AgentTrust,
) {
    let compiled = daimyo_config::CompiledRevision {
        requirements: Vec::new(),
        session_machine: None,
        trust,
        image: "registry.example/agent@sha256:4f".to_owned(),
        harness: Some(harness),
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
                models: vec!["claude-sonnet".into()],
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
            bundle: name.into(),
            version: 1,
        }),
        config_contents: json!({}),
        content_hash: format!("hash-{name}"),
        memory: Vec::new(),
        mounts: Vec::new(),
        git_author: None,
    };
    daimyo_store::agents::upsert(
        conn,
        org.as_str(),
        project.as_str(),
        name,
        &serde_json::to_value(daimyo_types::crd::AgentSpec {
            requirements: Vec::new(),
            trust,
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
                idle_ttl: Some(daimyo_types::crd::Duration::parse("600s").unwrap()),
                max_lifetime: Some(daimyo_types::crd::Duration::parse("86400s").unwrap()),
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
    .unwrap();
    daimyo_store::revisions::insert(
        conn,
        org.as_str(),
        name,
        "r-1",
        &compiled.content_hash,
        &serde_json::to_value(&compiled).unwrap(),
    )
    .await
    .unwrap();
    daimyo_store::revisions::set_ready(conn, org.as_str(), name, "r-1", true, &json!([]))
        .await
        .unwrap();
    daimyo_store::endpoints::upsert(conn, org.as_str(), name, "stable", "r-1", None, None)
        .await
        .unwrap();
}

#[tokio::test]
async fn swarm_create_cold_born_and_eager_validation() {
    let h = SwarmHarness::new().await;
    let swarms = h.swarms();

    // Cross-project agent fails eagerly in TX.
    let err = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(3.0),
                member_turn_budget_usd: Some(1.0),
                max_hops: None,
                max_members: None,
                max_concurrent_sessions: None,
                approvers: vec!["user:shdrch".into()],
                metadata: Some(json!({"campaign": "pentest-1"})),
                members: vec![h.member("foreign-agent", None, false)],
                idempotency_key: "k-foreign".into(),
                key: None,
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::InvalidInput);

    // Reserved alias "owner" fails eagerly.
    let err = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: None,
                member_turn_budget_usd: None,
                max_hops: None,
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![h.member("recon", Some("owner"), false)],
                idempotency_key: "k-owner-alias".into(),
                key: None,
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::InvalidInput);

    // External member with memory attachment fails eagerly.
    let mut ext_with_mem = h.member("external-bot", None, false);
    ext_with_mem.memory = vec![daimyo_types::memory::MemoryAttachment::Name("notes".into())];
    let err = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: None,
                member_turn_budget_usd: None,
                max_hops: None,
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![ext_with_mem],
                idempotency_key: "k-ext-mem".into(),
                key: None,
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::InvalidInput);

    // Valid create: 2 cold members + 1 warm member.
    let created = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: Some(Duration::from_secs(3600)),
                budget_usd: Some(5.0),
                member_turn_budget_usd: Some(1.0),
                max_hops: Some(4),
                max_members: Some(8),
                max_concurrent_sessions: Some(2),
                approvers: vec!["user:shdrch".into()],
                metadata: Some(json!({"engagement": "eng-42"})),
                members: vec![
                    h.member("recon", None, false),
                    h.member("auth", None, true),
                    h.member("verifier", None, false),
                ],
                idempotency_key: "k-valid".into(),
                key: None,
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(created.state, SwarmState::Open);
    assert_eq!(created.members.len(), 3);
    assert_eq!(created.members[0].state, SessionState::Cold);
    assert_eq!(created.members[1].state, SessionState::Hot);
    assert_eq!(created.members[2].state, SessionState::Cold);

    // Swarm member sessions cannot be rewound or forked (409).
    let auth_sid = &created.members[1].session_id;
    let rewind_err = h
        .sessions()
        .rewind(
            &h.owner(),
            auth_sid,
            &RewindSession {
                to_turn: 0,
                restore: Restore::Both,
                message: None,
                idempotency_key: "rw-1".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(rewind_err.kind, ProblemKind::Conflict);
    let fork_err = h
        .sessions()
        .fork(
            &h.owner(),
            auth_sid,
            &ForkSession {
                at_turn: None,
                message: None,
                idempotency_key: "fk-1".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(fork_err.kind, ProblemKind::Conflict);
}

#[tokio::test]
async fn swarm_messaging_hop_cap_and_owner_reset() {
    let h = SwarmHarness::new().await;
    let swarms = h.swarms();
    let created = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(5.0),
                member_turn_budget_usd: Some(1.0),
                max_hops: Some(1),
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![h.member("recon", None, true), h.member("auth", None, false)],
                idempotency_key: "k-hops".into(),
                key: None,
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let recon_sid = &created.members[0].session_id;
    let auth_sid = &created.members[1].session_id;

    // 1. to: [] logs without waking anyone.
    let log_only = swarms
        .post_message(
            &h.owner(),
            &created.id,
            &PostSwarmMessage {
                to: vec![],
                body: "scope notes".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "m-log".into(),
            },
        )
        .await
        .unwrap();
    assert!(log_only.deliveries.is_empty());

    // 2. Owner sends to recon (hop = 0).
    let owner_msg = swarms
        .post_message(
            &h.owner(),
            &created.id,
            &PostSwarmMessage {
                to: vec!["recon".into()],
                body: "enumerate /api".into(),
                files: Vec::new(),
                correlation_id: Some("c-1".into()),
                metadata: None,
                steer: None,
                idempotency_key: "m-owner".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(owner_msg.deliveries.len(), 1);
    assert_eq!(owner_msg.deliveries[0].status, "queued");
    assert_eq!(owner_msg.deliveries[0].hop, 0);

    // 3. recon posts to auth (hop = 1, allowed because max_hops = 1) and also reports to owner.
    let recon_p = h.member_principal(&created.id, "recon", recon_sid, "recon");
    // Member may not set steer: true.
    let steer_err = swarms
        .post_message(
            &recon_p,
            &created.id,
            &PostSwarmMessage {
                to: vec!["auth".into()],
                body: "try steer".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: Some(true),
                idempotency_key: "m-bad-steer".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(steer_err.kind, ProblemKind::PolicyDenied);

    let handoff = swarms
        .post_message(
            &recon_p,
            &created.id,
            &PostSwarmMessage {
                to: vec!["auth".into(), "owner".into()],
                body: "found /api/admin".into(),
                files: Vec::new(),
                correlation_id: Some("c-2".into()),
                metadata: None,
                steer: None,
                idempotency_key: "m-handoff".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(handoff.deliveries[0].status, "queued");
    assert_eq!(handoff.deliveries[0].hop, 1);
    assert_eq!(handoff.deliveries[1].alias, "owner");
    assert_eq!(handoff.deliveries[1].status, "owner_stream");

    // 4. Coalesce auth's pending delivery into a turn -> stamps tasks.swarm_hop = 1.
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    let auth_turn =
        daimyo_engine::session::jobs::queue_completion_batch(&h.deps, &mut tx, auth_sid)
            .await
            .unwrap()
            .expect("auth turn queued");
    // Mark it running so active_session_swarm_hop reads hop = 1.
    sqlx::query("UPDATE tasks SET state = 'running' WHERE id = $1")
        .bind(&auth_turn.id)
        .execute(&mut *tx)
        .await
        .unwrap();
    let (_, _, recorded_hop) =
        daimyo_store::tasks::swarm_turn_info(&mut tx, &auth_turn.task_id().unwrap())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(recorded_hop, 1);
    tx.commit().await.unwrap();

    // 5. auth posts back to recon -> next_hop = 2 > max_hops (1) -> dropped!
    let auth_p = h.member_principal(&created.id, "auth", auth_sid, "auth");
    let dropped = swarms
        .post_message(
            &auth_p,
            &created.id,
            &PostSwarmMessage {
                to: vec!["recon".into()],
                body: "looping back".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "m-drop".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(dropped.deliveries[0].status, "dropped_max_hops");
    assert_eq!(dropped.deliveries[0].hop, 2);

    // 6. Owner resets hop = 0 and can still wake recon.
    let reset = swarms
        .post_message(
            &h.owner(),
            &created.id,
            &PostSwarmMessage {
                to: vec!["recon".into()],
                body: "phase 2".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "m-reset".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(reset.deliveries[0].status, "queued");
    assert_eq!(reset.deliveries[0].hop, 0);
}

#[tokio::test]
async fn swarm_items_cas_cycles_unblock_and_spend_tail_safety() {
    let h = SwarmHarness::new().await;
    let swarms = h.swarms();
    let created = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(1.50),
                member_turn_budget_usd: Some(1.00),
                max_hops: Some(6),
                max_members: None,
                max_concurrent_sessions: None,
                approvers: vec!["user:shdrch".into()],
                metadata: None,
                members: vec![
                    h.member("recon", None, true),
                    h.member("verifier", None, true),
                ],
                idempotency_key: "k-items".into(),
                key: None,
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let recon_sid = &created.members[0].session_id;
    let verifier_sid = &created.members[1].session_id;

    // Create item A (open) and item B blocked by A, assigned to verifier.
    let item_a = swarms
        .create_item(
            &h.owner(),
            &created.id,
            &CreateSwarmItem {
                title: "Recon target".into(),
                description: "Enumerate endpoints".into(),
                assignee: Some("recon".into()),
                blocked_by: Vec::new(),
                wake_on_unblock: Some(true),
                metadata: None,
                input: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(item_a.status, SwarmItemStatus::Open);

    let item_b = swarms
        .create_item(
            &h.owner(),
            &created.id,
            &CreateSwarmItem {
                title: "Verify exploit".into(),
                description: "Confirm PoC".into(),
                assignee: Some("verifier".into()),
                blocked_by: vec![item_a.id.clone()],
                wake_on_unblock: Some(true),
                metadata: None,
                input: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(item_b.status, SwarmItemStatus::Blocked);

    // Cycle check: A blockedBy B must fail with 422.
    let cycle_err = swarms
        .patch_item(
            &h.owner(),
            &created.id,
            &item_a.id,
            &PatchSwarmItemReq {
                version: item_a.version,
                title: None,
                description: None,
                status: None,
                assignee: None,
                lease_ttl: None,
                blocked_by: Some(vec![item_b.id.clone()]),
                wake_on_unblock: None,
                result: None,
                metadata: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(cycle_err.kind, ProblemKind::InvalidInput);

    // Stale CAS version must fail with 409.
    let stale_err = swarms
        .patch_item(
            &h.owner(),
            &created.id,
            &item_a.id,
            &PatchSwarmItemReq {
                version: 99,
                title: None,
                description: None,
                status: Some(SwarmItemStatus::Done),
                assignee: None,
                lease_ttl: None,
                blocked_by: None,
                wake_on_unblock: None,
                result: None,
                metadata: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(stale_err.kind, ProblemKind::Conflict);

    // Invalid completion must leave the CAS version available for correction.
    let mut c = h.deps.store.engine_conn().await.unwrap();
    sqlx::query("UPDATE board_items SET result_schema=$2 WHERE id=$1")
        .bind(item_a.id.as_str())
        .bind(json!({"type":"object","required":["endpoints"]}))
        .execute(&mut *c)
        .await
        .unwrap();
    drop(c);
    let invalid_verdict = swarms
        .patch_item(
            &h.owner(),
            &created.id,
            &item_a.id,
            &PatchSwarmItemReq {
                version: item_a.version,
                title: None,
                description: None,
                status: Some(SwarmItemStatus::Done),
                assignee: None,
                lease_ttl: None,
                blocked_by: None,
                wake_on_unblock: None,
                result: Some(Some(json!({}))),
                metadata: None,
            },
        )
        .await
        .unwrap_err();
    assert!(invalid_verdict.detail.unwrap().contains("resultSchema"));
    // Completing item A unblocks item B and wakes verifier!
    let done_a = swarms
        .patch_item(
            &h.owner(),
            &created.id,
            &item_a.id,
            &PatchSwarmItemReq {
                version: item_a.version,
                title: None,
                description: None,
                status: Some(SwarmItemStatus::Done),
                assignee: None,
                lease_ttl: None,
                blocked_by: None,
                wake_on_unblock: None,
                result: Some(Some(json!({"endpoints": 3}))),
                metadata: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(done_a.version, 2);
    let refreshed_b = swarms
        .get_item(&h.owner(), &created.id, &item_b.id)
        .await
        .unwrap();
    assert_eq!(refreshed_b.status, SwarmItemStatus::Open);

    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let pending_verifier: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM session_job_deliveries WHERE session_id = $1 AND state = 'pending'",
    )
    .bind(verifier_sid.as_str())
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(pending_verifier, 1, "unblocking B must wake verifier");
    conn.close().await.unwrap();

    // Tail-safe spend ceiling: budget = $1.50, turn cap = $1.00.
    // Turn 1 reserves $1.00; Turn 2 reserves min($1.00, $0.50) = $0.50; Turn 3 fails with BudgetExceeded.
    let t1 = h
        .sessions()
        .send(
            &h.owner(),
            recon_sid,
            &SendMessage {
                input: json!({"prompt": "turn 1"}),
                interrupt: false,
                steer: Some(false),
                idempotency_key: "t1".into(),
                trigger: daimyo_types::task::TriggerKind::Api,
                files: Vec::new(),
                outcome: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let t2 = h
        .sessions()
        .send(
            &h.owner(),
            verifier_sid,
            &SendMessage {
                input: json!({"prompt": "turn 2"}),
                interrupt: false,
                steer: Some(false),
                idempotency_key: "t2".into(),
                trigger: daimyo_types::task::TriggerKind::Api,
                files: Vec::new(),
                outcome: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let (_, r1, _) = daimyo_store::tasks::swarm_turn_info(&mut conn, &t1.task.id)
        .await
        .unwrap()
        .unwrap();
    let (_, r2, _) = daimyo_store::tasks::swarm_turn_info(&mut conn, &t2.task.id)
        .await
        .unwrap()
        .unwrap();
    conn.close().await.unwrap();
    assert!((r1.unwrap() - 1.0).abs() < 1e-6);
    assert!((r2.unwrap() - 0.5).abs() < 1e-6);

    let exhausted = h
        .sessions()
        .send(
            &h.owner(),
            recon_sid,
            &SendMessage {
                input: json!({"prompt": "turn 3"}),
                interrupt: false,
                steer: Some(false),
                idempotency_key: "t3".into(),
                trigger: daimyo_types::task::TriggerKind::Api,
                files: Vec::new(),
                outcome: None,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(exhausted.kind, ProblemKind::BudgetExceeded);

    // Atomic close barrier cancels remaining turns and closes all members.
    let closed = swarms.close(&h.owner(), &created.id).await.unwrap();
    assert_eq!(closed.state, SwarmState::Closed);
    assert!(
        closed
            .members
            .iter()
            .all(|m| m.state == SessionState::Closed)
    );

    // Closed swarm refuses new messages with 409 Conflict.
    let post_closed = swarms
        .post_message(
            &h.owner(),
            &created.id,
            &PostSwarmMessage {
                to: vec![],
                body: "after close".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "m-after-close".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(post_closed.kind, ProblemKind::Conflict);

    // Events include state, member, item, and closed.
    let events = swarms
        .recent_events(&h.owner(), &created.id, 100)
        .await
        .unwrap();
    assert!(events.iter().any(|e| e.kind == SwarmEventKind::Item));
    assert_eq!(events.last().unwrap().kind, SwarmEventKind::State);
}

#[tokio::test]
async fn swarm_max_concurrent_sessions_and_quiescence_idle() {
    let h = SwarmHarness::new().await;
    let swarms = h.swarms();
    let created = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(5.0),
                member_turn_budget_usd: Some(1.0),
                max_hops: Some(6),
                max_members: None,
                max_concurrent_sessions: Some(1),
                approvers: Vec::new(),
                metadata: None,
                members: vec![
                    h.member("recon", None, true),
                    h.member("verifier", None, false),
                ],
                idempotency_key: "k-conc".into(),
                key: None,
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let verifier_sid = &created.members[1].session_id;

    // Waking a 2nd cold Molecule member is refused by swarm.maxConcurrentSessions = 1.
    let warm_err = h
        .sessions()
        .warm_session(&h.owner(), verifier_sid)
        .await
        .unwrap_err();
    assert_eq!(warm_err.kind, ProblemKind::QuotaExceeded);

    // Removing the hot member brings active turns/items/deliveries/approvals to 0 -> emits swarm.idle!
    swarms
        .remove_member(&h.owner(), &created.id, "recon")
        .await
        .unwrap();
    let events = swarms
        .recent_events(&h.owner(), &created.id, 100)
        .await
        .unwrap();
    assert!(
        events.iter().any(|e| e.kind == SwarmEventKind::Idle),
        "quiescent swarm should emit swarm.idle, got: {events:?}"
    );
}

#[tokio::test]
async fn swarm_item_leases_expiry_release_and_verified_authors() {
    use daimyo_types::swarm::SwarmAuthorKind;

    let h = SwarmHarness::new().await;
    let swarms = h.swarms();

    let created = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(5.0),
                member_turn_budget_usd: Some(1.0),
                max_hops: Some(6),
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![
                    h.member("recon", None, false),
                    h.member("auth", None, false),
                ],
                idempotency_key: "k-leases".into(),
                key: None,
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let recon_p = h.member_principal(
        &created.id,
        "recon",
        &created.members[0].session_id,
        "recon",
    );
    let auth_p = h.member_principal(&created.id, "auth", &created.members[1].session_id, "auth");

    // 1. Owner creates an unassigned item; recon claims it -> in_progress + lease_expires_at set.
    let item = swarms
        .create_item(
            &h.owner(),
            &created.id,
            &CreateSwarmItem {
                title: "Scan /auth".into(),
                description: "Probe OAuth callbacks".into(),
                assignee: None,
                blocked_by: Vec::new(),
                wake_on_unblock: Some(true),
                metadata: None,
                input: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(item.lease_expires_at.is_none());

    let claimed = swarms
        .patch_item(
            &recon_p,
            &created.id,
            &item.id,
            &PatchSwarmItemReq {
                version: item.version,
                title: None,
                description: None,
                status: Some(SwarmItemStatus::InProgress),
                assignee: None,
                lease_ttl: Some(Duration::from_secs(600)),
                blocked_by: None,
                wake_on_unblock: None,
                result: None,
                metadata: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(claimed.status, SwarmItemStatus::InProgress);
    assert_eq!(claimed.assignee.as_deref(), Some("recon"));
    assert!(claimed.lease_expires_at.is_some());

    // 2. While lease is active, another peer (`auth`) cannot hijack it (409 Conflict).
    let hijack_err = swarms
        .patch_item(
            &auth_p,
            &created.id,
            &item.id,
            &PatchSwarmItemReq {
                version: claimed.version,
                title: None,
                description: None,
                status: Some(SwarmItemStatus::InProgress),
                assignee: Some(Some("auth".into())),
                lease_ttl: None,
                blocked_by: None,
                wake_on_unblock: None,
                result: None,
                metadata: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(hijack_err.kind, ProblemKind::Conflict);

    // 3. Expire recon's lease in DB -> auth can now take over (and auto-assigns to auth).
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query(
        "UPDATE swarm_items SET lease_expires_at = now() - interval '1 minute' WHERE id = $1",
    )
    .bind(item.id.as_str())
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();

    let reclaimed = swarms
        .patch_item(
            &auth_p,
            &created.id,
            &item.id,
            &PatchSwarmItemReq {
                version: claimed.version,
                title: None,
                description: None,
                status: Some(SwarmItemStatus::InProgress),
                assignee: None,
                lease_ttl: Some(Duration::from_secs(300)),
                blocked_by: None,
                wake_on_unblock: None,
                result: None,
                metadata: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(reclaimed.assignee.as_deref(), Some("auth"));
    assert!(reclaimed.lease_expires_at.unwrap() > chrono::Utc::now());

    // 4. Removing `auth` releases its leased item back to `open` with assignee & lease cleared.
    swarms
        .remove_member(&h.owner(), &created.id, "auth")
        .await
        .unwrap();
    let released = swarms
        .get_item(&h.owner(), &created.id, &item.id)
        .await
        .unwrap();
    assert_eq!(released.status, SwarmItemStatus::Open);
    assert_eq!(released.assignee, None);
    assert_eq!(released.lease_expires_at, None);
    assert_eq!(released.version, reclaimed.version + 1);

    // 5. Verified author_kind & author_principal stamped on swarm_events AND NATS outbox.
    let events = swarms
        .recent_events(&h.owner(), &created.id, 100)
        .await
        .unwrap();
    // Owner is a Service principal (`service:metatron` in SwarmHarness::owner()).
    assert_eq!(events[0].author_kind, SwarmAuthorKind::Service);
    assert_eq!(events[0].author_principal, h.owner().sub());
    assert!(events.iter().any(|e| {
        e.kind == SwarmEventKind::Item
            && e.actor == "recon"
            && e.author_kind == SwarmAuthorKind::Member
            && e.author_principal == recon_p.sub()
    }));
    assert!(events.iter().any(|e| {
        e.kind == SwarmEventKind::Item
            && e.actor == "engine"
            && e.author_kind == SwarmAuthorKind::Engine
            && e.author_principal == "engine"
            && e.payload["action"] == "lease_released"
    }));
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let outbox_data: serde_json::Value = sqlx::query_scalar(
        "SELECT event->'data' FROM outbox WHERE org_id = $1 AND subject LIKE '%swarms%' ORDER BY id ASC LIMIT 1",
    )
    .bind(h.org.as_str())
    .fetch_one(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    assert_eq!(outbox_data["authorKind"], "service");
    assert_eq!(outbox_data["authorPrincipal"], h.owner().sub());
}

#[tokio::test]
async fn stage2_keyed_sessions_and_swarms_lifecycle() {
    use daimyo_engine::session::{
        CreateSession, KeyedSessionOutcome, ListSessions, SendKeyedSession,
    };
    use daimyo_engine::swarm::ListSwarms;
    use daimyo_types::session::{SessionClosedPolicy, SessionMissingPolicy};
    use daimyo_types::task::TriggerKind;

    let h = SwarmHarness::new().await;
    let sessions = h.sessions();
    let swarms = h.swarms();

    // 1. Keyed Sessions::create reuses active session and queues subsequent messages.
    let s1 = sessions
        .create(
            &h.owner(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: AgentName::new("recon").unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                idle_ttl: None,
                max_lifetime: None,
                message: Some(json!({"prompt": "alert fired 1"})),
                outcome: None,
                idempotency_key: "keyed-s-1".into(),
                trigger: TriggerKind::Api,
                memory: Vec::new(),
                key: Some("incident:talos-oom".into()),
                on_closed: SessionClosedPolicy::Recreate,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(s1.key.as_deref(), Some("incident:talos-oom"));

    let s1_reused = sessions
        .create(
            &h.owner(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: AgentName::new("recon").unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                idle_ttl: None,
                max_lifetime: None,
                message: Some(json!({"prompt": "alert fired 2"})),
                outcome: None,
                idempotency_key: "keyed-s-2".into(),
                trigger: TriggerKind::Api,
                memory: Vec::new(),
                key: Some("incident:talos-oom".into()),
                on_closed: SessionClosedPolicy::Recreate,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(s1_reused.id, s1.id, "same active key must reuse session");

    // 2. ListSessions ?key= & ?state=open filters.
    let open_page = sessions
        .list(
            &h.owner(),
            &ListSessions {
                org: Some(h.org.clone()),
                key: Some("incident:talos-oom".into()),
                open_only: true,
                limit: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(open_page.items.len(), 1);
    assert_eq!(open_page.items[0].id, s1.id);

    // 3. Close session -> open_only returns 0, onClosed: reject fails 409, onClosed: drop drops!
    sessions.close(&h.owner(), &s1.id).await.unwrap();
    let open_after_close = sessions
        .list(
            &h.owner(),
            &ListSessions {
                org: Some(h.org.clone()),
                key: Some("incident:talos-oom".into()),
                open_only: true,
                limit: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(open_after_close.items.is_empty());

    let reject_err = sessions
        .create(
            &h.owner(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: AgentName::new("recon").unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                idle_ttl: None,
                max_lifetime: None,
                message: None,
                outcome: None,
                idempotency_key: "keyed-s-3".into(),
                trigger: TriggerKind::Api,
                memory: Vec::new(),
                key: Some("incident:talos-oom".into()),
                on_closed: SessionClosedPolicy::Reject,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(reject_err.kind, ProblemKind::Conflict);

    // 4. send_to_keyed: onMissing: drop on unknown key drops cleanly; onClosed: drop drops cleanly; onClosed: recreate creates a new session.
    let dropped_missing = sessions
        .send_to_keyed(
            &h.owner(),
            &SendKeyedSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: AgentName::new("recon").unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                key: "incident:never-existed".into(),
                on_missing: SessionMissingPolicy::Drop,
                on_closed: SessionClosedPolicy::Drop,
                idle_ttl: None,
                max_lifetime: None,
                input: json!({"status": "resolved"}),
                outcome: None,
                idempotency_key: "k-drop-missing".into(),
                trigger: TriggerKind::Trigger,
                files: Vec::new(),
                memory: Vec::new(),
                declared_memory: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        dropped_missing,
        KeyedSessionOutcome::Dropped {
            reason: "missing".into()
        }
    );

    let dropped_closed = sessions
        .send_to_keyed(
            &h.owner(),
            &SendKeyedSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: AgentName::new("recon").unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                key: "incident:talos-oom".into(),
                on_missing: SessionMissingPolicy::Drop,
                on_closed: SessionClosedPolicy::Drop,
                idle_ttl: None,
                max_lifetime: None,
                input: json!({"status": "resolved"}),
                outcome: None,
                idempotency_key: "k-drop-closed".into(),
                trigger: TriggerKind::Trigger,
                files: Vec::new(),
                memory: Vec::new(),
                declared_memory: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        dropped_closed,
        KeyedSessionOutcome::Dropped {
            reason: "closed".into()
        }
    );

    let recreated = sessions
        .send_to_keyed(
            &h.owner(),
            &SendKeyedSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: AgentName::new("recon").unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                key: "incident:talos-oom".into(),
                on_missing: SessionMissingPolicy::Create,
                on_closed: SessionClosedPolicy::Recreate,
                idle_ttl: None,
                max_lifetime: None,
                input: json!({"status": "firing-again"}),
                outcome: None,
                idempotency_key: "k-recreate".into(),
                trigger: TriggerKind::Trigger,
                files: Vec::new(),
                memory: Vec::new(),
                declared_memory: Vec::new(),
            },
        )
        .await
        .unwrap();
    let KeyedSessionOutcome::Started(recreated_turn) = recreated else {
        panic!("expected recreated turn");
    };
    assert_ne!(
        recreated_turn.session.id, s1.id,
        "recreate must allocate a fresh session after close"
    );
    assert_eq!(
        recreated_turn.session.key.as_deref(),
        Some("incident:talos-oom")
    );

    // 5. Keyed Swarms: create, reuse, list ?key=, post_to_target, onClosed: reject vs recreate.
    let w1 = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(3.0),
                member_turn_budget_usd: Some(1.0),
                max_hops: None,
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![h.member("recon", None, false)],
                idempotency_key: "kw-1".into(),
                key: Some("swarm:inc-99".into()),
                on_closed: SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(w1.key.as_deref(), Some("swarm:inc-99"));

    let w1_reused = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(3.0),
                member_turn_budget_usd: Some(1.0),
                max_hops: None,
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![h.member("recon", None, false)],
                idempotency_key: "kw-2".into(),
                key: Some("swarm:inc-99".into()),
                on_closed: SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(w1_reused.id, w1.id);

    let listed = swarms
        .list(
            &h.owner(),
            &ListSwarms {
                org: h.org.clone(),
                project: h.project.clone(),
                state: None,
                key: Some("swarm:inc-99".into()),
                limit: 10,
                cursor: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(listed.items.len(), 1);
    assert_eq!(listed.items[0].id, w1.id);

    let posted = swarms
        .post_to_target(
            &h.owner(),
            &h.org,
            &h.project,
            None,
            Some("swarm:inc-99"),
            &PostSwarmMessage {
                to: vec!["recon".into()],
                body: "follow-up alert".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "kw-post-1".into(),
            },
        )
        .await
        .unwrap();
    assert!(posted.is_some());

    swarms.close(&h.owner(), &w1.id).await.unwrap();
    let reject_swarm = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: None,
                member_turn_budget_usd: None,
                max_hops: None,
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: Vec::new(),
                idempotency_key: "kw-3".into(),
                key: Some("swarm:inc-99".into()),
                on_closed: SessionClosedPolicy::Reject,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(reject_swarm.kind, ProblemKind::Conflict);
}

#[tokio::test]
async fn stage2_session_alarms_cold_wake_and_close_cancel() {
    use daimyo_engine::session::{CreateSession, CreateSessionAlarm};
    use daimyo_types::jobs::JobKind;
    use daimyo_types::session::{SessionClosedPolicy, format_session_alarm};
    use daimyo_types::task::TriggerKind;

    let h = SwarmHarness::new().await;
    let sessions = h.sessions();

    // Create an ordinary session WITHOUT backgroundJobs opted in!
    let s = sessions
        .create(
            &h.owner(),
            &CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: AgentName::new("recon").unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                idle_ttl: None,
                max_lifetime: None,
                message: None,
                outcome: None,
                idempotency_key: "alarm-s-1".into(),
                trigger: TriggerKind::Api,
                memory: Vec::new(),
                key: None,
                on_closed: SessionClosedPolicy::Recreate,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Delay below minimum (5s) is rejected.
    let too_short = sessions
        .create_alarm(
            &h.owner(),
            &s.id,
            &CreateSessionAlarm {
                name: None,
                delay_seconds: Some(2),
                fire_at: None,
                message: "too soon".into(),
                payload: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(too_short.kind, ProblemKind::InvalidInput);

    // Session's own non-external workload token can schedule & list alarms.
    let self_workload = Principal::Workload {
        trust: daimyo_types::crd::AgentTrust::default(),
        org: h.org.clone(),
        project: h.project.clone(),
        agent: AgentName::new("recon").unwrap(),
        workload: Workload::Session(s.id.clone()),
        revision: RevisionId::new("r-1").unwrap(),
        act: None,
        swarm: None,
    };
    let a1 = sessions
        .create_alarm(
            &self_workload,
            &s.id,
            &CreateSessionAlarm {
                name: None,
                delay_seconds: Some(60),
                fire_at: None,
                message: "check post-merge health".into(),
                payload: Some(json!({"issueIid": 42})),
            },
        )
        .await
        .unwrap();
    let a2 = sessions
        .create_alarm(
            &h.owner(),
            &s.id,
            &CreateSessionAlarm {
                name: None,
                delay_seconds: Some(120),
                fire_at: None,
                message: "second alarm".into(),
                payload: None,
            },
        )
        .await
        .unwrap();

    // External session workload is denied (403).
    let ext_workload = Principal::Workload {
        trust: daimyo_types::crd::AgentTrust::External,
        org: h.org.clone(),
        project: h.project.clone(),
        agent: AgentName::new("recon").unwrap(),
        workload: Workload::Session(s.id.clone()),
        revision: RevisionId::new("r-1").unwrap(),
        act: None,
        swarm: None,
    };
    let ext_err = sessions
        .create_alarm(
            &ext_workload,
            &s.id,
            &CreateSessionAlarm {
                name: None,
                delay_seconds: Some(60),
                fire_at: None,
                message: "blocked".into(),
                payload: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(ext_err.kind, ProblemKind::PolicyDenied);

    let listed = sessions.list_alarms(&self_workload, &s.id).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].id, a1.id);

    // Cancel a2.
    sessions
        .cancel_alarm(&self_workload, &s.id, &a2.id)
        .await
        .unwrap();
    let listed = sessions.list_alarms(&h.owner(), &s.id).await.unwrap();
    assert_eq!(listed.len(), 1);

    // Move the non-opted-in session cold and enqueue a SessionAlarm delivery (as fire_due_timers does),
    // then verify wake_cold wakes it from cold -> hot and queues a job-origin turn!
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query("UPDATE sessions SET state = 'cold' WHERE id = $1")
        .bind(s.id.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    let xml = format_session_alarm(
        &a1.id,
        &a1.due_at.to_rfc3339(),
        &a1.message,
        a1.payload.as_ref(),
    );
    daimyo_store::session_jobs::enqueue_swarm_delivery(
        &mut conn,
        &s.id,
        h.org.as_str(),
        JobKind::SessionAlarm,
        &format!("alarm-{}", a1.id),
        "session alarm",
        &xml,
        json!({"alarmId": a1.id, "xml": xml}),
    )
    .await
    .unwrap();
    conn.close().await.unwrap();

    let woke = daimyo_engine::session::jobs::wake_cold(&h.deps, &s.id)
        .await
        .expect("wake_cold succeeds for non-opted-in session with SessionAlarm");
    assert!(woke, "cold non-opted-in session must wake on SessionAlarm");

    let refreshed = sessions.get(&h.owner(), &s.id).await.unwrap();
    assert_eq!(refreshed.state, SessionState::Hot);

    // Closing the session cancels any remaining open alarms.
    sessions.close(&h.owner(), &s.id).await.unwrap();
    let remaining = sessions.list_alarms(&h.owner(), &s.id).await.unwrap();
    assert!(remaining.is_empty(), "close must cancel open alarms");
}

#[tokio::test]
async fn swarm_workflow_kickoff_on_busy_and_live_output_schema_validation() {
    let h = SwarmHarness::new().await;
    let swarms = h.swarms();
    let created = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(5.0),
                member_turn_budget_usd: Some(1.0),
                max_hops: Some(4),
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![CreateSwarmMember {
                    agent: "recon".parse().unwrap(),
                    operation: "say".parse().unwrap(),
                    endpoint: None,
                    alias: Some("lead".into()),
                    idle_ttl: None,
                    turn_budget_usd: None,
                    warm: true,
                    reply_to: None,
                    memory: Vec::new(),
                    declared_memory: Vec::new(),
                    idempotency_key: None,
                }],
                idempotency_key: "wf-kickoff-busy".into(),
                key: Some("inc-busy-schema".into()),
                on_closed: Default::default(),
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let lead_sid = &created.members[0].session_id;

    // 1. First workflow kickoff posts cleanly on an idle swarm.
    let first = swarms
        .post_workflow_kickoff(
            &h.owner(),
            &created.id,
            &PostSwarmMessage {
                to: vec!["lead".into()],
                body: "firing kickoff".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "wf-k1".into(),
            },
            SwarmBusyPolicy::Queue,
        )
        .await
        .unwrap();
    assert!(matches!(first, WorkflowKickoffOutcome::Posted(_)));

    // 2. While the queued delivery makes the swarm non-quiescent:
    //    `Queue` defers as Busy, `Drop` drops as DroppedBusy, and `Inject` posts anyway.
    let queued = swarms
        .post_workflow_kickoff(
            &h.owner(),
            &created.id,
            &PostSwarmMessage {
                to: vec!["lead".into()],
                body: "resolved queued".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "wf-k2-queue".into(),
            },
            SwarmBusyPolicy::Queue,
        )
        .await
        .unwrap();
    assert_eq!(queued, WorkflowKickoffOutcome::Busy);

    let dropped = swarms
        .post_workflow_kickoff(
            &h.owner(),
            &created.id,
            &PostSwarmMessage {
                to: vec!["lead".into()],
                body: "resolved dropped".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "wf-k2-drop".into(),
            },
            SwarmBusyPolicy::Drop,
        )
        .await
        .unwrap();
    assert_eq!(dropped, WorkflowKickoffOutcome::DroppedBusy);

    let injected = swarms
        .post_workflow_kickoff(
            &h.owner(),
            &created.id,
            &PostSwarmMessage {
                to: vec!["lead".into()],
                body: "explicit steer".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "wf-k2-inject".into(),
            },
            SwarmBusyPolicy::Inject,
        )
        .await
        .unwrap();
    assert!(matches!(injected, WorkflowKickoffOutcome::Posted(_)));

    // 3. Attach a running workflow_steps row with `outputSchema`: member posts to
    //    `"owner"` must conform to the JSON Schema in-turn.
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let run_id = ulid::Ulid::generate().to_string();
    daimyo_store::workflows::upsert(
        &mut conn,
        h.org.as_str(),
        "triage",
        h.project.as_str(),
        &json!({"project": h.project.as_str(), "input": {"schema": {"type": "object"}}, "steps": []}),
        1,
    )
    .await
    .unwrap();
    daimyo_store::workflow_runs::insert(
        &mut conn,
        &daimyo_store::workflow_runs::NewWorkflowRun {
            id: run_id.clone(),
            org: h.org.as_str().to_owned(),
            project: h.project.as_str().to_owned(),
            workflow: "triage".to_owned(),
            generation: 1,
            input: json!({}),
            deadline: None,
            trigger: json!({"kind": "api"}),
            principal: h.owner().sub(),
            act: None,
        },
    )
    .await
    .unwrap();
    daimyo_store::workflow_steps::insert(
        &mut conn,
        &daimyo_store::workflow_steps::NewWorkflowStep {
            workflow_run_id: run_id.clone(),
            org: h.org.as_str().to_owned(),
            step_path: "steps.investigate".to_owned(),
            step_id: "investigate".to_owned(),
            step_type: "swarm".to_owned(),
            input: Some(json!({
                "swarmId": created.id.as_str(),
                "kickoffSeq": 2,
                "outputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["risk", "actionable"],
                    "properties": {
                        "risk": {"type": "string", "enum": ["low", "medium", "high"]},
                        "actionable": {"type": "boolean"}
                    }
                }
            })),
            task_id: None,
            approval_id: None,
            timer_id: None,
            swarm_id: Some(created.id.to_string()),
            endpoint: None,
        },
        1,
    )
    .await
    .unwrap();
    conn.close().await.unwrap();

    let lead_p = h.member_principal(&created.id, "lead", lead_sid, "recon");

    // Non-JSON prose to "owner" is rejected immediately with actionable error.
    let prose_err = swarms
        .post_message(
            &lead_p,
            &created.id,
            &PostSwarmMessage {
                to: vec!["owner".into()],
                body: "RISK: low, looks fine".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "m-prose".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(prose_err.kind, ProblemKind::InvalidInput);

    // Schema-violating JSON to "owner" is also rejected in-turn.
    let schema_err = swarms
        .post_message(
            &lead_p,
            &created.id,
            &PostSwarmMessage {
                to: vec!["owner".into()],
                body: r#"{"risk":"invalid","actionable":false}"#.into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "m-bad-schema".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(schema_err.kind, ProblemKind::InvalidInput);

    // Conforming JSON to "owner" succeeds cleanly.
    let valid_ok = swarms
        .post_message(
            &lead_p,
            &created.id,
            &PostSwarmMessage {
                to: vec!["owner".into()],
                body: r#"{"risk":"low","actionable":false}"#.into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "m-valid".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(valid_ok.deliveries[0].status, "owner_stream");
}

#[tokio::test]
async fn provisional_session_spend_reconciliation_rolls_into_swarm_settled_spend() {
    let h = SwarmHarness::new().await;
    let swarms = h.swarms();

    let created = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(10.0),
                member_turn_budget_usd: Some(2.0),
                max_hops: Some(4),
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![CreateSwarmMember {
                    agent: AgentName::new("recon").unwrap(),
                    operation: OperationName::new("say").unwrap(),
                    endpoint: None,
                    alias: Some("lead".into()),
                    idle_ttl: None,
                    turn_budget_usd: None,
                    warm: true,
                    reply_to: None,
                    memory: Vec::new(),
                    declared_memory: Vec::new(),
                    idempotency_key: None,
                }],
                idempotency_key: "spend-rollup-swarm".into(),
                key: None,
                on_closed: Default::default(),
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let lead_sid = &created.members[0].session_id;

    // Post a kickoff and coalesce the pending delivery into a real swarm turn task.
    let posted = swarms
        .post_message(
            &h.owner(),
            &created.id,
            &PostSwarmMessage {
                to: vec!["lead".into()],
                body: "check spend".into(),
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: "spend-k1".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(posted.deliveries[0].status, "queued");

    let mut tx = h.deps.store.engine_tx().await.unwrap();
    let lead_turn =
        daimyo_engine::session::jobs::queue_completion_batch(&h.deps, &mut tx, lead_sid)
            .await
            .unwrap()
            .expect("lead turn queued");
    tx.commit().await.unwrap();
    let task_id = lead_turn.id.clone();

    // Seed an active model key grant on the member session, mark the turn
    // succeeded with a provisional $0.00 ledger row, and point the session's
    // spend reading at that turn (simulating LiteLLM not having flushed yet).
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    daimyo_store::grants::insert(
        &mut conn,
        h.org.as_str(),
        &daimyo_store::grants::GrantRow {
            id: ulid::Ulid::generate().to_string(),
            workload: Workload::Session(lead_sid.clone()),
            name: "llm".into(),
            kind: "model".into(),
            external_ref: Some("key-1".into()),
            expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
            revoked_at: None,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE tasks SET state = 'succeeded', ended_at = now() WHERE id = $1")
        .bind(task_id.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    let month = chrono::Datelike::with_day(&chrono::Utc::now().date_naive(), 1).unwrap();
    daimyo_store::ledger::record(
        &mut conn,
        &daimyo_store::ledger::LedgerRow {
            org: h.org.clone(),
            project: h.project.clone(),
            agent: "recon".into(),
            task_id: task_id.clone(),
            month,
            usd: rust_decimal::Decimal::ZERO,
            provisional: true,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE ledger SET recorded_at = now() - interval '2 minutes' WHERE task_id = $1")
        .bind(task_id.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    daimyo_store::sessions::set_spend_reading(
        &mut conn,
        lead_sid,
        rust_decimal::Decimal::ZERO,
        &daimyo_store::sessions::SpendReading {
            usd: rust_decimal::Decimal::ZERO,
            turn: Some(task_id),
        },
    )
    .await
    .unwrap();
    conn.close().await.unwrap();

    let before = swarms.get(&h.owner(), &created.id).await.unwrap();
    assert!((before.settled_spend_usd - 0.0).abs() < 1e-6);

    // LiteLLM flushes late spend ($1.75) after turn completion.
    h.set_spend(1.75);
    daimyo_engine::reconcile_provisional(&h.deps, 0).await;

    let after = swarms.get(&h.owner(), &created.id).await.unwrap();
    assert!(
        (after.settled_spend_usd - 1.75).abs() < 1e-6,
        "late provisional spend must roll into swarms.settled_spend_usd, got {}",
        after.settled_spend_usd
    );

    // Re-running reconciliation is idempotent (no double counting).
    daimyo_engine::reconcile_provisional(&h.deps, 0).await;
    let after_repeat = swarms.get(&h.owner(), &created.id).await.unwrap();
    assert!(
        (after_repeat.settled_spend_usd - 1.75).abs() < 1e-6,
        "repeat reconcile must not double-count, got {}",
        after_repeat.settled_spend_usd
    );
}

#[tokio::test]
async fn swarm_optional_expiry_and_out_of_range_ttl_clamped() {
    let h = SwarmHarness::new().await;
    let swarms = Swarms::new(h.deps.clone());

    // 1. Existing callers passing neither ttl nor budget keep working with the
    //    default 4h lifetime (backwards compatibility across REST/MCP/workflows).
    let default_ttl = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: None,
                idempotency_key: "opt-neither".into(),
                ..Default::default()
            },
        )
        .await
        .expect("existing caller with neither ttl nor budget must keep working");
    assert_eq!(default_ttl.ttl, Some(4 * 60 * 60));
    assert!(default_ttl.expires_at.is_some());

    // 2. Out-of-range ttl (< 60s or > 30d) is clamped to 60s..=30d, preserving
    //    origin/main behavior for REST/MCP/workflow callers (round 2 §1.3).
    let clamped_short = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: Some(Duration::from_secs(30)),
                budget_usd: Some(2.0),
                idempotency_key: "opt-short".into(),
                ..Default::default()
            },
        )
        .await
        .expect("ttl below 60s must be clamped to 60s");
    assert_eq!(clamped_short.ttl, Some(60));

    let clamped_long = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: Some(Duration::from_secs(31 * 24 * 60 * 60)),
                budget_usd: Some(2.0),
                idempotency_key: "opt-long".into(),
                ..Default::default()
            },
        )
        .await
        .expect("ttl above 30d must be clamped to 30d");
    assert_eq!(clamped_long.ttl, Some(30 * 24 * 60 * 60));

    // 3. Budget without ttl succeeds with no logical expiry (ttl=None,
    //    expires_at=None in API view), while storing non-null sentinel values
    //    in Postgres so pre-deploy readers never crash (round 2 §1.5).
    let budget_only = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(3.0),
                members: vec![h.member("recon", Some("worker"), false)],
                idempotency_key: "opt-budget-only".into(),
                ..Default::default()
            },
        )
        .await
        .expect("budget-only swarm without ttl succeeds");
    assert_eq!(budget_only.ttl, None);
    assert_eq!(budget_only.expires_at, None);
    assert_eq!(budget_only.members.len(), 1);

    let mut conn = h.deps.store.engine_conn().await.unwrap();
    let (raw_ttl_non_null, raw_expires_non_null): (bool, bool) = sqlx::query_as(
        "SELECT ttl_s IS NOT NULL, expires_at IS NOT NULL FROM swarms WHERE id = $1",
    )
    .bind(budget_only.id.as_str())
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert!(
        raw_ttl_non_null && raw_expires_non_null,
        "budget-only swarm must store non-null ttl_s and expires_at sentinels for old readers"
    );
}

#[tokio::test]
async fn legacy_org_scoped_swarm_and_message_idempotency_and_null_digest_lookup() {
    let h = SwarmHarness::new().await;
    let swarms = Swarms::new(h.deps.clone());
    let admission = daimyo_engine::Admission::new(h.deps.clone());
    let owner = h.owner();

    // Create a swarm normally, then simulate a pre-deploy idempotency_keys row:
    // principal = '', request_hash = NULL, key_digest = NULL.
    let created = swarms
        .create(
            &owner,
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: Some(Duration::from_secs(3600)),
                idempotency_key: "seed-legacy-swarm".into(),
                ..Default::default()
            },
        )
        .await
        .expect("seed swarm");
    {
        let mut conn = h.deps.store.engine_conn().await.unwrap();
        sqlx::query(
            "INSERT INTO idempotency_keys (org_id, scope, principal, key, resource_id, request_hash, key_digest) \
             VALUES ($1, 'swarms', '', 'pre-deploy-sw-key', $2, NULL, NULL)",
        )
        .bind(h.org.as_str())
        .bind(created.id.as_str())
        .execute(&mut *conn)
        .await
        .unwrap();
    }

    // Retrying with the pre-deploy key returns the existing swarm instead of creating a duplicate.
    let replayed = swarms
        .create(
            &owner,
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: Some(Duration::from_secs(3600)),
                idempotency_key: "pre-deploy-sw-key".into(),
                ..Default::default()
            },
        )
        .await
        .expect("legacy swarm key replay succeeds");
    assert_eq!(replayed.id, created.id);

    // Admission lookup finds the pre-deploy row even when key_digest IS NULL.
    let digest = daimyo_store::idempotency::key_digest("pre-deploy-sw-key");
    let found = admission
        .lookup_admission(&owner, &h.org, "swarms", &digest, None)
        .await
        .expect("admission lookup finds legacy null-digest row");
    assert_eq!(found.resource_id, created.id.as_str());

    // Simulate a pre-deploy swarm-messages idempotency row with principal='' and key_digest=NULL.
    let posted = swarms
        .post_message(
            &owner,
            &created.id,
            &daimyo_engine::swarm::PostSwarmMessage {
                to: Vec::new(),
                body: "hello legacy".into(),
                files: Vec::new(),
                correlation_id: None,
                steer: None,
                metadata: None,
                idempotency_key: "seed-legacy-msg".into(),
            },
        )
        .await
        .expect("seed msg");
    let encoded_result = serde_json::to_string(&posted).unwrap();
    {
        let mut conn = h.deps.store.engine_conn().await.unwrap();
        sqlx::query(
            "INSERT INTO idempotency_keys (org_id, scope, principal, key, resource_id, request_hash, key_digest) \
             VALUES ($1, 'swarm-messages', '', 'pre-deploy-msg-key', $2, NULL, NULL)",
        )
        .bind(h.org.as_str())
        .bind(&encoded_result)
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    let replayed_msg = swarms
        .post_message(
            &owner,
            &created.id,
            &daimyo_engine::swarm::PostSwarmMessage {
                to: Vec::new(),
                body: "hello legacy".into(),
                files: Vec::new(),
                correlation_id: None,
                steer: None,
                metadata: None,
                idempotency_key: "pre-deploy-msg-key".into(),
            },
        )
        .await
        .expect("legacy swarm-message replay succeeds");
    assert_eq!(replayed_msg.seq, posted.seq);
}

async fn board_swarm(h: &SwarmHarness, warm: bool) -> daimyo_engine::swarm::SwarmView {
    let swarms = h.swarms();

    swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(5.0),
                member_turn_budget_usd: Some(1.0),
                max_hops: Some(6),
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![h.member("recon", None, warm), h.member("auth", None, false)],
                idempotency_key: "k-leases".into(),
                key: None,
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn the_view_reports_the_current_rank_and_sandbox_without_the_declarer() {
    let h = SwarmHarness::new().await;
    let id = board_swarm(&h, false).await.id;
    let service = h.swarms();
    let before = service.flat_view(&h.owner(), &id).await.unwrap();
    assert_eq!(before.swarm.get("sandbox"), Some(&json!(null)));
    let rank = daimyo_engine::places::Rank {
        priority: Some(1),
        fairness_key: Some("one".into()),
        order_key: Some("before".into()),
    };
    service.rank(&h.owner(), &id, &rank).await.unwrap();
    let sandbox = json!({"class":"work","roles":["recon"]});
    let mut conn = h.deps.store.engine_conn().await.unwrap();
    daimyo_store::swarm_sandbox_slots::declare(
        &mut conn,
        id.as_str(),
        Some(&sandbox),
        Some(&json!({"for_test":"private"})),
    )
    .await
    .unwrap();
    drop(conn);
    let view = service.flat_view(&h.owner(), &id).await.unwrap();
    assert_eq!(
        view.swarm["rank"],
        json!({"priority":1,"fairnessKey":"one","orderKey":"before"})
    );
    assert_eq!(view.swarm["sandbox"], sandbox);
    assert!(!view.swarm.to_string().contains("for_test"));
}

#[tokio::test]
async fn board_lease_retry_wakes_a_cold_member_and_exhaustion_is_terminal() {
    let h = SwarmHarness::new().await;
    let created = board_swarm(&h, false).await;
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    let id = daimyo_types::ids::SwarmItemId::generate();
    sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,assignee,created_by,max_attempts,lease_expires_at) VALUES($1,$2,$3,'Review','in_progress','recon','owner',2,now())")
 .bind(id.as_str()).bind(created.id.as_str()).bind(h.org.as_str()).execute(&mut *tx).await.unwrap();
    assert_eq!(
        daimyo_store::board::sweep(&mut tx).await.unwrap(),
        [(created.id.to_string(), id.to_string())]
    );
    let row = daimyo_store::swarms::get_item(&mut tx, &created.id, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, SwarmItemStatus::Open);
    assert!(row.lease_expires_at.is_none());
    let wakes:i64=sqlx::query_scalar("SELECT count(*) FROM session_job_deliveries d JOIN session_jobs j ON j.id=d.job_id WHERE j.result->>'itemId'=$1 AND d.state='pending'").bind(id.as_str()).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(wakes, 1);
    sqlx::query("UPDATE board_items SET status='in_progress',lease_expires_at=now() WHERE id=$1")
        .bind(id.as_str())
        .execute(&mut *tx)
        .await
        .unwrap();
    daimyo_store::board::sweep(&mut tx).await.unwrap();
    daimyo_store::board::cancel(&mut tx, &[id.to_string()], "late")
        .await
        .unwrap();
    let row = daimyo_store::swarms::get_item(&mut tx, &created.id, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, SwarmItemStatus::Failed);
    assert_eq!(
        row.completion.unwrap()["failure"]["reason"],
        "lease_expired"
    );
}

#[tokio::test]
async fn cooperative_cancellation_accepts_ack_or_done_and_settles_on_own_turn_end() {
    use daimyo_store::board::{self, CancelMode};
    let h = SwarmHarness::new().await;
    let swarms = h.swarms();

    let created = board_swarm(&h, true).await;
    let sid = &created.members[0].session_id;
    let member = h.member_principal(&created.id, "recon", sid, "recon");
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    let items: Vec<_> = (0..4)
        .map(|_| daimyo_types::ids::SwarmItemId::generate())
        .collect();
    let ids: Vec<_> = items.iter().map(ToString::to_string).collect();
    for id in &ids {
        sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,assignee,created_by) VALUES($1,$2,$3,'Review','open','recon','owner')")
            .bind(id).bind(created.id.as_str()).bind(h.org.as_str()).execute(&mut *tx).await.unwrap();
    }
    board::wake(&mut tx, &ids[0]).await.unwrap();
    let turn = daimyo_engine::session::jobs::queue_completion_batch(&h.deps, &mut tx, sid)
        .await
        .unwrap()
        .unwrap();
    sqlx::query("UPDATE tasks SET state='running' WHERE id=$1")
        .bind(turn.id.as_str())
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE board_items SET status='in_progress',lease_expires_at=now() WHERE id=ANY($1)",
    )
    .bind(&ids)
    .execute(&mut *tx)
    .await
    .unwrap();
    board::cancel_with_mode(&mut tx, &ids[..3], "stop", CancelMode::Wait)
        .await
        .unwrap();
    board::cancel_with_mode(&mut tx, &ids[..3], "repeat", CancelMode::Wait)
        .await
        .unwrap();
    board::cancel_with_mode(&mut tx, &ids[3..], "stop", CancelMode::Try)
        .await
        .unwrap();
    board::end_turn(&mut tx, "unrelated", "abandoned")
        .await
        .unwrap();
    board::sweep(&mut tx).await.unwrap();
    let versions: Vec<i64> = sqlx::query_scalar(
        "SELECT version FROM board_items WHERE id=ANY($1)
         AND status='cancel_requested' AND cancel_reason='stop' AND cancel_task_id=$2
         AND completion IS NULL AND steer_pending AND lease_expires_at IS NULL",
    )
    .bind(&ids)
    .bind(turn.id.as_str())
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    assert_eq!(versions.len(), 3);
    assert_eq!(
        daimyo_store::swarms::get_item(&mut tx, &created.id, &items[3])
            .await
            .unwrap()
            .unwrap()
            .status,
        SwarmItemStatus::Canceled
    );
    tx.commit().await.unwrap();
    for (item, status) in items
        .iter()
        .zip([SwarmItemStatus::Canceled, SwarmItemStatus::Done])
    {
        let settled = swarms
            .patch_item(
                &member,
                &created.id,
                item,
                &PatchSwarmItemReq {
                    version: versions[0],
                    title: None,
                    description: None,
                    status: Some(status),
                    assignee: None,
                    lease_ttl: None,
                    blocked_by: None,
                    wake_on_unblock: None,
                    result: None,
                    metadata: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(settled.status, status);
    }
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    // The same turn can acknowledge a cancellation, exhaust one item and
    // requeue another. Only these three changes need publication.
    let exhausted = daimyo_types::ids::SwarmItemId::generate().to_string();
    let retry = daimyo_types::ids::SwarmItemId::generate().to_string();
    for (id, attempts) in [(&exhausted, 1), (&retry, 2)] {
        sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,assignee,created_by,max_attempts)
                     VALUES($1,$2,$3,'Review','in_progress','recon','owner',$4)")
            .bind(id).bind(created.id.as_str()).bind(h.org.as_str()).bind(attempts).execute(&mut *tx).await.unwrap();
    }
    let mut changed = board::end_turn(&mut tx, turn.id.as_str(), "abandoned")
        .await
        .unwrap();
    changed.sort();
    let mut expected = [ids[2].clone(), exhausted.clone(), retry.clone()];
    expected.sort();
    assert_eq!(changed, expected);
    for (id, status) in [(exhausted, "failed"), (retry, "open")] {
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT status FROM board_items WHERE id=$1")
                .bind(id)
                .fetch_one(&mut *tx)
                .await
                .unwrap(),
            status
        );
    }
    for (id, outcome) in ids.iter().zip(["canceled", "done", "canceled", "canceled"]) {
        let observed: String =
            sqlx::query_scalar("SELECT completion->>'outcome' FROM board_items WHERE id=$1")
                .bind(id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(observed, outcome);
    }
}

// ---------------------------------------------------------------------------
// Swarm machines (roadmap #11–#16, #20)
// ---------------------------------------------------------------------------

/// Runs the machine host loop body until `pred` holds on the swarm view.
async fn until_swarm(
    h: &SwarmHarness,
    id: &daimyo_types::ids::SwarmId,
    what: &str,
    pred: impl Fn(&daimyo_engine::swarm::machine::SwarmFlatView) -> bool,
) -> daimyo_engine::swarm::machine::SwarmFlatView {
    let mut last = None;
    for _ in 0..80 {
        daimyo_engine::machine_host::tick(&h.deps)
            .await
            .expect("tick");
        let view = h.swarms().flat_view(&h.owner(), id).await.expect("view");
        if pred(&view) {
            return view;
        }
        last = Some(view);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("swarm never reached {what}: {last:#?}");
}

#[tokio::test]
async fn a_swarm_machine_staffs_its_pool_dispatches_by_role_and_completes_on_the_board() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "roles": {"builder": {"agent": "recon", "operation": "say", "min": 1}},
        "input": {"goal": "ship"},
        "machine": {
            "initial": "planning",
            "data": {"initial": {"goal": "input.goal"}},
            "states": {
                "planning": {
                    "enter": [
                        {"requestBoard": {"title": "build", "assignee": "role:builder",
                                          "input": "{'goal': data.goal}", "bind": "task"}},
                        {"acquireLease": {"name": "deploy", "resource": "env/staging", "scope": "swarm"}}
                    ],
                    "on": [
                        {"event": {"kind": "lease", "name": "granted"},
                         "assign": {"token": "event.payload.token"}},
                        {"event": {"kind": "board", "name": "done"}, "when": "board.done >= 1",
                         "to": "shipped"}
                    ]
                },
                "shipped": {"terminal": true}
            }
        }
    }))
    .unwrap();
    // A swarm machine may not run turns.
    let mut bad = spec.clone();
    bad.machine.states.get_mut("planning").unwrap().operation = Some("say".into());
    let refused = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &bad)
        .await
        .expect_err("a swarm runs no turns");
    assert_eq!(refused.kind, ProblemKind::InvalidInput);

    let attached = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .expect("attached");
    assert_eq!(attached.state, "planning");
    // The lease was free: granted in the attach transaction, token recorded.
    assert!(
        attached.data["token"].as_i64().is_some(),
        "{:?}",
        attached.data
    );
    let again = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await;
    assert_eq!(again.unwrap_err().kind, ProblemKind::Conflict);

    // The pool recruits `builder-1` and the role item is dispatched to it.
    let staffed = until_swarm(&h, &swarm.id, "a dispatched build item", |v| {
        v.board
            .iter()
            .any(|i| i.title == "build" && i.assignee.as_deref() == Some("builder-1"))
            && v.machine
                .as_ref()
                .is_some_and(|m| m.data.get("task").is_some())
    })
    .await;
    assert!(staffed.members.iter().any(|m| m.alias == "builder-1"));
    assert_eq!(staffed.leases.len(), 1);
    assert_eq!(staffed.leases[0].status, "held");
    let machine = staffed.machine.clone().unwrap();
    let item = staffed
        .board
        .iter()
        .find(|i| i.title == "build")
        .unwrap()
        .clone();
    assert_eq!(machine.data["task"], json!(item.id));
    // The member sees itself in the machine's projection.
    let view = h.swarms().machine(&h.owner(), &swarm.id).await.unwrap();
    assert_eq!(view.state, "planning");

    // The board settles; the machine hears it and completes, releasing its lease.
    let item_id: daimyo_types::ids::SwarmItemId = item.id.parse().unwrap();
    h.swarms()
        .patch_item(
            &h.owner(),
            &swarm.id,
            &item_id,
            &daimyo_engine::swarm::PatchSwarmItemReq {
                version: item.version,
                status: Some(daimyo_types::swarm::SwarmItemStatus::Done),
                result: Some(Some(json!({"ok": true}))),
                ..Default::default()
            },
        )
        .await
        .expect("settled");
    let done = until_swarm(&h, &swarm.id, "shipped", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "shipped")
    })
    .await;
    assert_eq!(done.machine.unwrap().status, "completed");
    assert!(done.leases.is_empty(), "the run-bound lease was released");
}

/// Adds workflow member `alias` (running `workflow`) to `swarm`.
async fn add_workflow_member(h: &SwarmHarness, swarm: &str, alias: &str, workflow: &str) {
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    let principal = serde_json::to_value(h.owner()).unwrap();
    assert!(
        daimyo_store::board_members::add(
            &mut tx,
            swarm,
            h.org.as_str(),
            h.project.as_str(),
            alias,
            workflow,
            &principal,
            daimyo_kernel::member::ClosePolicy::Abandon,
        )
        .await
        .unwrap()
    );
    tx.commit().await.unwrap();
}

/// The input a workflow member's dispatch would start its run with.
async fn dispatched_input(h: &SwarmHarness, item: &str) -> Option<serde_json::Value> {
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    let rows = daimyo_store::board_members::dispatchable(&mut tx, 100)
        .await
        .unwrap();
    rows.into_iter()
        .find(|d| d.item_id == item)
        .unwrap_or_else(|| panic!("item {item} is not dispatchable"))
        .input
}

// Regression: `requestBoard` wrote its input into `metadata.input` and the
// item insert never wrote the `input` column, so a workflow member's run
// started with `input: null`. Items created through the API lost it too.
#[tokio::test]
async fn board_input_reaches_a_workflow_member_from_a_machine_and_the_api() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    add_workflow_member(&h, swarm.id.as_str(), "ci", "ci-flow").await;

    let direct = h
        .swarms()
        .create_item(
            &h.owner(),
            &swarm.id,
            &daimyo_engine::swarm::CreateSwarmItem {
                title: "lint".into(),
                description: String::new(),
                assignee: Some("ci".into()),
                blocked_by: Vec::new(),
                wake_on_unblock: None,
                metadata: None,
                input: Some(json!({"sha": "abc", "checks": ["fmt"]})),
                ..Default::default()
            },
        )
        .await
        .expect("created");
    assert_eq!(direct.input, Some(json!({"sha": "abc", "checks": ["fmt"]})));
    assert_eq!(
        dispatched_input(&h, direct.id.as_str()).await,
        Some(json!({"sha": "abc", "checks": ["fmt"]}))
    );

    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "input": {"sha": "def"},
        "machine": {
            "initial": "building",
            "data": {"initial": {"sha": "input.sha"}},
            "states": {
                "building": {
                    "enter": [{"requestBoard": {"title": "build", "assignee": "ci",
                                                "input": "{'sha': data.sha}", "bind": "task"}}],
                    "on": []
                }
            }
        }
    }))
    .unwrap();
    h.swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .expect("attached");
    let view = until_swarm(&h, &swarm.id, "a requested build item", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data.get("task").is_some())
    })
    .await;
    let task = view.machine.unwrap().data["task"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        dispatched_input(&h, &task).await,
        Some(json!({"sha": "def"}))
    );
}

/// Posts an unassigned `role:<role>` item through the API.
async fn post_role_item(
    h: &SwarmHarness,
    swarm: &daimyo_types::ids::SwarmId,
    title: &str,
    role: &str,
) -> String {
    h.swarms()
        .create_item(
            &h.owner(),
            swarm,
            &daimyo_engine::swarm::CreateSwarmItem {
                title: title.into(),
                description: String::new(),
                assignee: None,
                blocked_by: Vec::new(),
                wake_on_unblock: None,
                metadata: Some(json!({"role": role})),
                input: None,
                ..Default::default()
            },
        )
        .await
        .expect("item")
        .id
        .to_string()
}

fn builders(v: &daimyo_engine::swarm::machine::SwarmFlatView) -> usize {
    v.members
        .iter()
        .filter(|m| m.alias.starts_with("builder-"))
        .count()
}

fn assignee_of(v: &daimyo_engine::swarm::machine::SwarmFlatView, item: &str) -> Option<String> {
    v.board
        .iter()
        .find(|i| i.id == item)
        .and_then(|i| i.assignee.clone())
}

// Regression: the pool subtracted every member, busy ones included, from
// the queue, so one builder busy on a long item kept a second build waiting
// forever. It now subtracts only free (idle or booting) members, recruits
// all that wait up to `max`, and later passes recruit nothing more.
#[tokio::test]
async fn scale_on_board_recruits_past_a_busy_member_without_double_recruiting() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "roles": {"builder": {"agent": "recon", "operation": "say",
                              "min": 1, "max": 4, "scaleOn": "board"}},
        "machine": {"initial": "running", "states": {"running": {"on": []}}}
    }))
    .unwrap();
    h.swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .expect("attached");
    until_swarm(&h, &swarm.id, "the minimum pool", |v| builders(v) == 1).await;

    // builder-1 takes the first build and stays busy with it.
    let first = post_role_item(&h, &swarm.id, "build a", "builder").await;
    until_swarm(&h, &swarm.id, "the first build assigned", |v| {
        assignee_of(v, &first).as_deref() == Some("builder-1")
    })
    .await;

    // A second build: builder-1 is busy, so a second builder is recruited.
    let second = post_role_item(&h, &swarm.id, "build b", "builder").await;
    let v = until_swarm(
        &h,
        &swarm.id,
        "a second builder for the second build",
        |v| assignee_of(v, &second).is_some(),
    )
    .await;
    assert_eq!(builders(&v), 2, "{:?}", v.members);
    assert_ne!(assignee_of(&v, &second).as_deref(), Some("builder-1"));

    // Two more at once: both wait, room is 2, both are recruited in one pass.
    let third = post_role_item(&h, &swarm.id, "build c", "builder").await;
    let fourth = post_role_item(&h, &swarm.id, "build d", "builder").await;
    let v = until_swarm(&h, &swarm.id, "the last two builds assigned", |v| {
        assignee_of(v, &third).is_some() && assignee_of(v, &fourth).is_some()
    })
    .await;
    assert_eq!(builders(&v), 4);

    // Further passes, with every builder busy and nothing queued, recruit
    // nothing, and a fifth item waits at `max`.
    let fifth = post_role_item(&h, &swarm.id, "build e", "builder").await;
    for _ in 0..5 {
        daimyo_engine::machine_host::tick(&h.deps)
            .await
            .expect("tick");
    }
    let v = h.swarms().flat_view(&h.owner(), &swarm.id).await.unwrap();
    assert_eq!(builders(&v), 4, "capped at max");
    assert_eq!(assignee_of(&v, &fifth), None);
}

async fn signal_swarm(h: &SwarmHarness, swarm: &daimyo_types::ids::SwarmId, name: &str) {
    h.swarms()
        .deliver(
            &h.owner(),
            swarm,
            &daimyo_engine::machine_host::DeliverItem {
                kind: "signal".into(),
                name: Some(name.into()),
                input: json!({}),
                idempotency_key: format!("signal-{name}"),
            },
        )
        .await
        .expect("signal");
}

// `requestBoard` could not say what an item waits on (blockedBy was
// hard-coded empty), so a machine could not lay out a DAG. It now takes a
// CEL list of item ids, checked by the board like any other create.
#[tokio::test]
async fn request_board_lays_out_a_dag_through_the_board_checks() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {
            "initial": "planning",
            "states": {
                "planning": {
                    "enter": [{"requestBoard": {"title": "lint", "bind": "lint"}}],
                    "on": [
                        {"event": {"kind": "signal", "name": "deploy"}, "actions": [
                            {"requestBoard": {"title": "deploy", "blockedBy": "[data.lint]",
                                              "bind": "deploy"}}]},
                        {"event": {"kind": "signal", "name": "dangling"}, "actions": [
                            {"requestBoard": {"title": "dangling",
                                              "blockedBy": "['01JBADBADBADBADBADBADBADBA']",
                                              "bind": "dangling"}}]}
                    ]
                }
            }
        }
    }))
    .unwrap();
    h.swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .expect("attached");
    let v = until_swarm(&h, &swarm.id, "lint requested", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data.get("lint").is_some())
    })
    .await;
    let lint = v.machine.unwrap().data["lint"].as_str().unwrap().to_owned();

    signal_swarm(&h, &swarm.id, "deploy").await;
    let v = until_swarm(&h, &swarm.id, "deploy requested", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data.get("deploy").is_some())
    })
    .await;
    let deploy_id: daimyo_types::ids::SwarmItemId = v.machine.unwrap().data["deploy"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let deploy = h
        .swarms()
        .get_item(&h.owner(), &swarm.id, &deploy_id)
        .await
        .unwrap();
    assert_eq!(deploy.status, daimyo_types::swarm::SwarmItemStatus::Blocked);
    assert_eq!(
        deploy
            .blocked_by
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        vec![lint.clone()]
    );

    // Lint done: deploy opens.
    let lint_id: daimyo_types::ids::SwarmItemId = lint.parse().unwrap();
    let item = h
        .swarms()
        .get_item(&h.owner(), &swarm.id, &lint_id)
        .await
        .unwrap();
    h.swarms()
        .patch_item(
            &h.owner(),
            &swarm.id,
            &lint_id,
            &daimyo_engine::swarm::PatchSwarmItemReq {
                version: item.version,
                status: Some(daimyo_types::swarm::SwarmItemStatus::Done),
                result: Some(Some(json!({"ok": true}))),
                ..Default::default()
            },
        )
        .await
        .expect("lint done");
    let deploy = h
        .swarms()
        .get_item(&h.owner(), &swarm.id, &deploy_id)
        .await
        .unwrap();
    assert_eq!(deploy.status, daimyo_types::swarm::SwarmItemStatus::Open);

    // A blocker outside the swarm is refused by the board: nothing created.
    signal_swarm(&h, &swarm.id, "dangling").await;
    for _ in 0..10 {
        daimyo_engine::machine_host::tick(&h.deps)
            .await
            .expect("tick");
    }
    let v = h.swarms().flat_view(&h.owner(), &swarm.id).await.unwrap();
    assert!(v.board.iter().all(|i| i.title != "dangling"));
    assert!(v.machine.unwrap().data.get("dangling").is_none());
}

#[tokio::test]
async fn leases_queue_fifo_fence_monotonically_and_deadlocks_are_reported() {
    let h = SwarmHarness::new().await;
    let a = board_swarm(&h, false).await;
    // Two swarm machines take two project-scoped resources in opposite orders.
    let holder = |first: &str, second: &str| {
        json!({
            "machine": {
                "initial": "taking",
                "states": {
                    "taking": {
                        "enter": [{"acquireLease": {"name": "one", "resource": first, "scope": "project"}}],
                        "on": [
                            {"event": {"kind": "signal", "name": "go"},
                             "actions": [{"acquireLease": {"name": "two", "resource": second, "scope": "project"}}]},
                            {"event": {"kind": "lease", "name": "deadlock"}, "to": "backed_off",
                             "assign": {"cycle": "event.payload.cycle"}}
                        ]
                    },
                    "backed_off": {"terminal": true}
                }
            }
        })
    };
    let first: daimyo_engine::swarm::machine::SwarmMachineSpec =
        serde_json::from_value(holder("res/a", "res/b")).unwrap();
    let swarms = h.swarms();
    let one = swarms
        .attach_machine(&h.owner(), &a.id, &first)
        .await
        .unwrap();
    // A second swarm takes the resources in the opposite order.
    let b = h
        .swarms()
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: None,
                budget_usd: Some(5.0),
                member_turn_budget_usd: Some(1.0),
                max_hops: Some(6),
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![h.member("recon", None, false)],
                idempotency_key: "k-second".into(),
                key: None,
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let second: daimyo_engine::swarm::machine::SwarmMachineSpec =
        serde_json::from_value(holder("res/b", "res/a")).unwrap();
    let two = swarms
        .attach_machine(&h.owner(), &b.id, &second)
        .await
        .unwrap();
    // Each holds its first resource; told to go, each waits for the other's.
    for (n, swarm) in [&a.id, &b.id].into_iter().enumerate() {
        swarms
            .deliver(
                &h.owner(),
                swarm,
                &daimyo_engine::machine_host::DeliverItem {
                    kind: "signal".into(),
                    name: Some("go".into()),
                    input: json!({}),
                    idempotency_key: format!("go-{n}"),
                },
            )
            .await
            .expect("go");
    }
    let backed = until_swarm(&h, &a.id, "the deadlock reported", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "backed_off")
    })
    .await;
    let cycle = backed.machine.unwrap().data["cycle"].clone();
    assert_eq!(cycle.as_array().map(Vec::len), Some(2), "{cycle}");
    assert!(cycle.to_string().contains(&one.instance_id));
    assert!(cycle.to_string().contains(&two.instance_id));
    // Both machines in the cycle hear it and back off; leaving their state
    // released every lease they held or awaited.
    until_swarm(&h, &b.id, "the other backed off", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "backed_off")
    })
    .await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let left = daimyo_store::leases::in_scope(&mut conn, ORG, "project", PROJECT)
        .await
        .unwrap();
    assert!(left.is_empty(), "{left:#?}");
}

#[tokio::test]
async fn a_member_machine_state_reaches_the_swarm_machine_as_a_projection() {
    let h = SwarmHarness::new().await;
    // `auth` members run a session machine compiled into revision r-1.
    give_auth_a_machine(
        &h,
        json!({
            "initial": "idle",
            "states": {
                "idle": {"messages": "defer",
                         "on": [{"event": {"kind": "signal", "name": "work"}, "to": "working"}]},
                "working": {"messages": "defer"}
            }
        }),
    )
    .await;
    let swarm = board_swarm(&h, false).await;
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {
            "initial": "watching",
            "states": {
                "watching": {
                    "on": [{"event": {"kind": "member", "name": "state"},
                            "when": "members.auth.state == 'working' && size(memberList.filter(m, m.state == 'working')) * 2 >= size(memberList) - 1 && !memberList.all(m, m.busy)", "to": "seen",
                            "assign": {"who": "event.payload.alias"}}]
                },
                "seen": {"terminal": true}
            }
        }
    }))
    .unwrap();
    let attached = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    assert_eq!(attached.state, "watching");
    let auth = swarm
        .members
        .iter()
        .find(|m| m.alias == "auth")
        .expect("auth member");
    h.sessions()
        .deliver(
            &h.owner(),
            &auth.session_id,
            &daimyo_engine::machine_host::DeliverItem {
                kind: "signal".into(),
                name: Some("work".into()),
                input: json!({}),
                idempotency_key: "work".into(),
            },
        )
        .await
        .expect("delivered");
    let seen = until_swarm(&h, &swarm.id, "seen", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "seen")
    })
    .await;
    assert_eq!(seen.machine.unwrap().data["who"], json!("auth"));
    assert_eq!(
        seen.members
            .iter()
            .find(|m| m.alias == "auth")
            .and_then(|m| m.machine_state.clone())
            .as_deref(),
        Some("working")
    );
}

#[tokio::test]
async fn closing_a_swarm_lets_its_machine_wind_down_and_releases_its_leases() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {
            "initial": "holding",
            "states": {
                "holding": {
                    "enter": [{"acquireLease": {"name": "db", "resource": "db/main",
                                                "scope": "project", "releaseOn": "run"}}],
                    "on": [{"event": {"kind": "external", "name": "closing"},
                            "to": "wound_down", "assign": {"why": "event.payload.host"}}]
                },
                "wound_down": {"terminal": true}
            }
        }
    }))
    .unwrap();
    h.swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let held = daimyo_store::leases::in_scope(&mut conn, ORG, "project", PROJECT)
        .await
        .unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].status, "held");

    let holder = &held[0].holder_instance;
    for _ in 0..2 {
        daimyo_store::machines::push_effect(
            &mut conn,
            holder,
            ORG,
            1,
            &json!({"effect":"call","request":{"method":"POST"}}),
        )
        .await
        .unwrap();
    }
    let claimed = daimyo_store::machines::claim_calls(&mut conn, 1, Duration::from_secs(30))
        .await
        .unwrap()
        .remove(0);
    let mut busy = h.deps.store.engine_tx().await.unwrap();
    sqlx::query("SELECT id FROM machine_effects WHERE instance_id=$1 AND id<>$2 FOR UPDATE")
        .bind(holder)
        .bind(claimed.id)
        .fetch_all(&mut *busy)
        .await
        .unwrap();
    h.swarms()
        .close(&h.owner(), &swarm.id)
        .await
        .expect("closed");
    busy.rollback().await.unwrap();
    let instance = daimyo_store::machines::get_by_host(&mut conn, "swarm", swarm.id.as_str())
        .await
        .unwrap()
        .unwrap();
    assert!(
        !daimyo_store::machines::owns_call(&mut conn, &claimed)
            .await
            .unwrap()
    );
    assert!(
        daimyo_store::machines::claim_calls(&mut conn, 5, Duration::from_secs(30))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        daimyo_store::machines::settle_stops(&mut conn, None)
            .await
            .unwrap()
    );
    let history = daimyo_store::execution::history(&mut conn, holder, 0)
        .await
        .unwrap();
    assert_eq!(history["uncertain"], json!([claimed.id]));
    h.swarms()
        .execution(
            &h.owner(),
            &swarm.id,
            daimyo_engine::machine_host::history::Request::Reconcile {
                effect: claimed.id,
                ok: true,
                result: json!({}),
                evidence: "confirmed by receiver".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        daimyo_store::machines::pending_count(&mut conn, holder)
            .await
            .unwrap(),
        0
    );
    assert_eq!(instance.state, "wound_down", "the machine heard `closing`");
    assert_ne!(instance.status, "active");
    let left = daimyo_store::leases::in_scope(&mut conn, ORG, "project", PROJECT)
        .await
        .unwrap();
    assert!(left.is_empty(), "{left:#?}");
}

#[tokio::test]
async fn a_sandbox_the_owner_attaches_is_listed_scoped_and_detached_on_close() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let sandbox = |owner: String| daimyo_store::sandboxes::NewSandbox {
        id: ulid::Ulid::generate().to_string(),
        org: h.org.clone(),
        class: "build".to_owned(),
        owner_kind: daimyo_store::sandboxes::OwnerKind::Principal,
        owner,
        image: "registry.example/build@sha256:1".to_owned(),
        expires_at: chrono::Utc::now() + chrono::TimeDelta::hours(1),
        labels: json!({}),
        pod: "sb-pod".to_owned(),
    };
    let mine = sandbox(h.owner().sub());
    let theirs = sandbox("user:someone-else".to_owned());
    for s in [&mine, &theirs] {
        let mut s = s.clone();
        s.pod = format!("pod-{}", s.id.to_lowercase());
        daimyo_store::sandboxes::insert(&mut conn, &s)
            .await
            .unwrap();
    }
    let swarms = h.swarms();
    let refused = swarms
        .attach_sandbox(&h.owner(), &swarm.id, "env", &theirs.id, &["*".to_owned()])
        .await
        .expect_err("only the owner's own sandbox may be shared");
    assert_eq!(refused.kind, ProblemKind::PolicyDenied);
    let attached = swarms
        .attach_sandbox(
            &h.owner(),
            &swarm.id,
            "env",
            &mine.id,
            &["recon".to_owned()],
        )
        .await
        .expect("attached");
    assert_eq!(attached.members, vec!["recon".to_owned()]);
    // Re-scoping keeps the attachment; a second name for it is refused.
    swarms
        .attach_sandbox(&h.owner(), &swarm.id, "env", &mine.id, &["*".to_owned()])
        .await
        .expect("re-scoped");
    let twice = swarms
        .attach_sandbox(&h.owner(), &swarm.id, "other", &mine.id, &["*".to_owned()])
        .await
        .expect_err("one attachment per sandbox");
    assert_eq!(twice.kind, ProblemKind::Conflict);
    let view = swarms.flat_view(&h.owner(), &swarm.id).await.unwrap();
    assert_eq!(view.sandboxes.len(), 1);
    assert_eq!(view.sandboxes[0].members, vec!["*".to_owned()]);
    // Authorization sees the attachment.
    let found = daimyo_store::swarm_sandboxes::of_sandbox(&mut conn, &mine.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.swarm_id, swarm.id.as_str());

    swarms.close(&h.owner(), &swarm.id).await.expect("closed");
    assert!(
        daimyo_store::swarm_sandboxes::of_sandbox(&mut conn, &mine.id)
            .await
            .unwrap()
            .is_none(),
        "closing the swarm detaches its sandboxes"
    );
}

#[tokio::test]
async fn governance_nests_member_allocations_caps_rolling_spend_and_limits_agents() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let swarms = h.swarms();
    let gov = |v: serde_json::Value| -> daimyo_engine::swarm::governance::Governance {
        serde_json::from_value(v).unwrap()
    };
    let invalid = swarms
        .put_governance(
            &h.owner(),
            &swarm.id,
            &gov(json!({"members": {"recon": {"budgetUsd": 3.0}, "auth": {"budgetUsd": 3.0}}})),
        )
        .await
        .expect_err("allocations past the swarm budget");
    assert_eq!(invalid.kind, ProblemKind::InvalidInput);
    swarms
        .put_governance(
            &h.owner(),
            &swarm.id,
            &gov(json!({
                "members": {"recon": {"budgetUsd": 1.5}},
                "rolling": [{"window": "1h", "usd": 3.0}],
                "agents": ["recon", "auth"]
            })),
        )
        .await
        .expect("governed");
    let sid = |alias: &str| {
        swarm
            .members
            .iter()
            .find(|m| m.alias == alias)
            .unwrap()
            .session_id
            .clone()
    };
    let send = |sid: daimyo_types::ids::SessionId, key: &'static str| {
        let sessions = h.sessions();
        let owner = h.owner();
        async move {
            sessions
                .send(
                    &owner,
                    &sid,
                    &SendMessage {
                        input: json!({"prompt": key}),
                        interrupt: false,
                        steer: Some(false),
                        idempotency_key: key.into(),
                        trigger: daimyo_types::task::TriggerKind::Api,
                        files: Vec::new(),
                        outcome: None,
                        ..Default::default()
                    },
                )
                .await
        }
    };
    // recon's allocation (1.5) clamps its second turn to what is left.
    let t1 = send(sid("recon"), "g1").await.expect("first turn");
    let t2 = send(sid("recon"), "g2").await.expect("second turn");
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let reserved = |task: daimyo_types::ids::TaskId| {
        let url = h.owner_url.clone();
        async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            daimyo_store::tasks::swarm_turn_info(&mut conn, &task)
                .await
                .unwrap()
                .unwrap()
                .1
                .unwrap()
        }
    };
    assert!((reserved(t1.task.id.clone()).await - 1.0).abs() < 1e-6);
    assert!((reserved(t2.task.id.clone()).await - 0.5).abs() < 1e-6);
    let exhausted = send(sid("recon"), "g3").await.unwrap_err();
    assert_eq!(exhausted.kind, ProblemKind::BudgetExceeded);
    assert_eq!(
        exhausted.extra["code"],
        json!("member_allocation_exhausted")
    );

    // Settled spend in the trailing hour counts against the rolling cap.
    daimyo_store::swarm_governance::record_spend(
        &mut conn,
        swarm.id.as_str(),
        sid("auth").as_str(),
        1.6,
    )
    .await
    .unwrap();
    let capped = send(sid("auth"), "g4").await.unwrap_err();
    assert_eq!(capped.kind, ProblemKind::BudgetExceeded);
    assert_eq!(capped.extra["code"], json!("swarm_rolling_cap"));
    let view = swarms.governance(&h.owner(), &swarm.id).await.unwrap();
    assert!((view.usage["spentUsd"].as_f64().unwrap() - 1.6).abs() < 1e-6);
    assert!((view.usage["reservedUsd"].as_f64().unwrap() - 1.5).abs() < 1e-6);

    // Only allowed agents may join.
    let refused = swarms
        .add_member(&h.owner(), &swarm.id, &h.member("verifier", None, false))
        .await
        .unwrap_err();
    assert_eq!(refused.kind, ProblemKind::PolicyDenied);
}

#[tokio::test]
async fn a_persistent_swarm_never_expires_and_renews_a_member_whose_session_ended() {
    let h = SwarmHarness::new().await;
    let swarms = h.swarms();
    // An unbudgeted swarm may not be persistent.
    let unbudgeted = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: Some(Duration::from_secs(3600)),
                budget_usd: None,
                member_turn_budget_usd: None,
                max_hops: Some(6),
                max_members: None,
                max_concurrent_sessions: None,
                approvers: Vec::new(),
                metadata: None,
                members: vec![h.member("recon", None, false)],
                idempotency_key: "k-unbudgeted".into(),
                key: None,
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                accounting: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let refused = swarms
        .set_persistent(&h.owner(), &unbudgeted.id, true)
        .await
        .unwrap_err();
    assert_eq!(refused.kind, ProblemKind::InvalidInput);

    let swarm = board_swarm(&h, false).await;
    swarms
        .set_persistent(&h.owner(), &swarm.id, true)
        .await
        .expect("persistent");
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let row = daimyo_store::swarms::get(&mut conn, &swarm.id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        row.is_unbounded_expiry(),
        "a persistent swarm has no time expiry"
    );

    // recon's session ends (its lifetime, or a direct close): the alias is
    // renewed, cold, from its recorded spec.
    let recon = swarm
        .members
        .iter()
        .find(|m| m.alias == "recon")
        .unwrap()
        .session_id
        .clone();
    h.sessions()
        .close(&h.owner(), &recon)
        .await
        .expect("closed");
    let renewed = until_swarm(&h, &swarm.id, "recon renewed", |v| {
        v.members
            .iter()
            .any(|m| m.alias == "recon" && m.session_id != recon.as_str())
    })
    .await;
    assert!(renewed.persistent);
    let fresh = renewed.members.iter().find(|m| m.alias == "recon").unwrap();
    assert_eq!(fresh.session_state, "cold");

    // A removed member is gone for good.
    swarms
        .remove_member(&h.owner(), &swarm.id, "auth")
        .await
        .unwrap();
    for _ in 0..3 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    }
    let view = swarms.flat_view(&h.owner(), &swarm.id).await.unwrap();
    assert!(!view.members.iter().any(|m| m.alias == "auth"));
}

async fn give_auth_a_machine(h: &SwarmHarness, def: serde_json::Value) {
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let row = daimyo_store::agents::get(&mut conn, ORG, "auth")
        .await
        .unwrap()
        .unwrap();
    let mut spec = row.spec;
    spec["sessions"]["machine"] = def.clone();
    daimyo_store::agents::upsert(
        &mut conn,
        ORG,
        PROJECT,
        "auth",
        &spec,
        row.generation + 1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .unwrap();
    let rev = daimyo_store::revisions::get(&mut conn, ORG, "auth", "r-1")
        .await
        .unwrap()
        .expect("auth revision r-1");
    let mut compiled: daimyo_config::CompiledRevision =
        serde_json::from_value(rev.compiled).expect("compiled revision");
    compiled.session_machine = Some(serde_json::from_value(def).expect("machine def"));
    let compiled_json = serde_json::to_value(&compiled).expect("compiled json");
    sqlx::query(
        "UPDATE revisions SET compiled = $1 WHERE org_id = $2 AND agent = $3 AND id = 'r-1'",
    )
    .bind(compiled_json)
    .bind(ORG)
    .bind("auth")
    .execute(&mut conn)
    .await
    .unwrap();
}

#[tokio::test]
async fn member_machines_hear_their_board_items_and_role_and_topic_signals() {
    let h = SwarmHarness::new().await;
    give_auth_a_machine(
        &h,
        json!({
            "initial": "idle",
            "data": {"initial": {"heard": "[]"}},
            "states": {
                "idle": {"messages": "defer", "on": [
                    {"event": {"kind": "board", "name": "created"},
                     "assign": {"heard": "data.heard + ['board:' + event.payload.item.title]"}},
                    {"event": {"kind": "signal", "name": "ping"},
                     "assign": {"heard": "data.heard + ['ping:' + event.sender]"}},
                    {"event": {"kind": "signal", "name": "news"},
                     "assign": {"heard": "data.heard + ['news']"}}
                ]}
            }
        }),
    )
    .await;
    let swarm = board_swarm(&h, false).await;
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {
            "initial": "a",
            "states": {"a": {"on": [
                {"event": {"kind": "signal", "name": "go"}, "actions": [
                    {"signal": {"to": "role:auth", "name": "ping"}},
                    {"signal": {"to": "topic:updates", "name": "news"}}
                ]}
            ]}}
        }
    }))
    .unwrap();
    h.swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    h.swarms()
        .create_item(
            &h.owner(),
            &swarm.id,
            &daimyo_engine::swarm::CreateSwarmItem {
                title: "audit".into(),
                description: String::new(),
                assignee: Some("auth".into()),
                blocked_by: Vec::new(),
                wake_on_unblock: None,
                metadata: None,
                input: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    h.swarms()
        .deliver(
            &h.owner(),
            &swarm.id,
            &daimyo_engine::machine_host::DeliverItem {
                kind: "signal".into(),
                name: Some("go".into()),
                input: json!({}),
                idempotency_key: "go".into(),
            },
        )
        .await
        .unwrap();
    let auth = swarm
        .members
        .iter()
        .find(|m| m.alias == "auth")
        .unwrap()
        .session_id
        .clone();
    let mut heard = json!(null);
    for _ in 0..60 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
        heard = h.sessions().machine(&h.owner(), &auth).await.unwrap().data["heard"].clone();
        if heard.as_array().is_some_and(|a| a.len() == 3) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let heard: Vec<String> = serde_json::from_value(heard).unwrap();
    assert!(heard.contains(&"board:audit".to_owned()), "{heard:?}");
    assert!(
        heard.iter().any(|h| h.starts_with("ping:swarm:")),
        "{heard:?}"
    );
    assert!(heard.contains(&"news".to_owned()), "{heard:?}");
}

// ---------------------------------------------------------------------------
// Data stores (P1b #22-#26)
// ---------------------------------------------------------------------------

fn data_stores(h: &SwarmHarness) -> daimyo_engine::stores::DataStores {
    daimyo_engine::stores::DataStores::new(h.deps.clone())
}

fn new_store(
    h: &SwarmHarness,
    name: &str,
    kind: &str,
    extra: serde_json::Value,
) -> daimyo_engine::stores::CreateDataStore {
    let mut body =
        json!({"org": h.org.as_str(), "project": h.project.as_str(), "name": name, "kind": kind});
    if let (Some(b), Some(e)) = (body.as_object_mut(), extra.as_object()) {
        b.extend(e.clone());
    }
    serde_json::from_value(body).expect("create body")
}

fn state_write(body: serde_json::Value) -> daimyo_engine::stores::StateWrite {
    serde_json::from_value(body).expect("write body")
}

#[tokio::test]
async fn a_state_store_is_versioned_idempotent_bounded_and_queried_through_projections() {
    let h = SwarmHarness::new().await;
    let ds = data_stores(&h);
    let owner = h.owner();
    let spec = json!({"spec": {"projections": {"quotes": {
        "collection": "quotes",
        "fields": {"price": "terms.price", "vendor": "vendor"},
        "filter": ["price"], "sort": ["price"]
    }}}});
    ds.create(&owner, &new_store(&h, "sourcing", "state", spec.clone()))
        .await
        .expect("created");
    let dup = ds
        .create(&owner, &new_store(&h, "sourcing", "state", json!({})))
        .await
        .expect_err("a name is unique in the org");
    assert_eq!(dup.kind, ProblemKind::Conflict);

    // expectedVersion 0 creates; a second create conflicts.
    for (i, price) in [(1, 129), (2, 115), (3, 99), (4, 140)] {
        let c = ds
            .write(
                &owner,
                "sourcing",
                "quotes",
                &format!("v{i}"),
                &state_write(
                    json!({"data": {"vendor": format!("v{i}"), "terms": {"price": price}},
                                    "expectedVersion": 0}),
                ),
            )
            .await
            .expect("create");
        assert_eq!(c.version, 1);
    }
    let again = ds
        .write(
            &owner,
            "sourcing",
            "quotes",
            "v1",
            &state_write(json!({"data": {"vendor": "x"}, "expectedVersion": 0})),
        )
        .await
        .expect_err("exists");
    assert_eq!(again.kind, ProblemKind::Conflict);

    // A stale CAS loses; a current one wins.
    let ok = ds
        .write(
            &owner,
            "sourcing",
            "quotes",
            "v1",
            &state_write(json!({"op": "patch", "data": {"terms": {"price": 120}},
                                   "expectedVersion": 1, "requestId": "r-1"})),
        )
        .await
        .expect("patch");
    assert_eq!(ok.version, 2);
    let stale = ds
        .write(
            &owner,
            "sourcing",
            "quotes",
            "v1",
            &state_write(
                json!({"op": "patch", "data": {"terms": {"price": 1}}, "expectedVersion": 1}),
            ),
        )
        .await
        .expect_err("stale");
    assert_eq!(stale.kind, ProblemKind::Conflict);

    // A retry with the same requestId returns the receipt; a different
    // operation under it is refused.
    let retry = ds
        .write(
            &owner,
            "sourcing",
            "quotes",
            "v1",
            &state_write(json!({"op": "patch", "data": {"terms": {"price": 120}},
                                   "expectedVersion": 1, "requestId": "r-1"})),
        )
        .await
        .expect("retry");
    assert!(retry.duplicate);
    assert_eq!(retry.version, 2);
    let reuse = ds
        .write(
            &owner,
            "sourcing",
            "quotes",
            "v1",
            &state_write(json!({"op": "patch", "data": {"terms": {"price": 5}},
                                   "expectedVersion": 2, "requestId": "r-1"})),
        )
        .await
        .expect_err("reuse");
    assert_eq!(reuse.kind, ProblemKind::IdempotencyKeyReused);

    // Bounded counters: concurrent decrements never go below the floor.
    ds.write(
        &owner,
        "sourcing",
        "stock",
        "widgets",
        &state_write(json!({"data": {"left": 5}, "expectedVersion": 0})),
    )
    .await
    .expect("stock");
    let mut handles = Vec::new();
    for _ in 0..8 {
        let ds = ds.clone();
        let owner = owner.clone();
        handles.push(tokio::spawn(async move {
            ds.write(
                &owner,
                "sourcing",
                "stock",
                "widgets",
                &state_write(json!({"op": "dec", "field": "left", "min": 0})),
            )
            .await
        }));
    }
    let mut won = 0;
    for handle in handles {
        match handle.await.expect("join") {
            Ok(_) => won += 1,
            Err(p) => assert_eq!(p.kind, ProblemKind::Conflict, "{p:?}"),
        }
    }
    assert_eq!(won, 5, "exactly the stock on hand was taken");
    let widgets = ds
        .read(&owner, "sourcing", "stock", "widgets")
        .await
        .expect("read");
    assert_eq!(widgets["data"]["left"], json!(0));

    // Projection queries: declared aliases only, filtered, sorted, paged.
    let page = ds
        .query(
            &owner,
            "sourcing",
            "quotes",
            &serde_json::from_value(
                json!({"filter": [{"field": "price", "op": "lt", "value": 130}],
                                              "sort": "price", "limit": 2}),
            )
            .unwrap(),
        )
        .await
        .expect("query");
    let prices: Vec<_> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["fields"]["price"].clone())
        .collect();
    assert_eq!(prices, vec![json!(99), json!(115)]);
    let next = page["nextCursor"].as_str().expect("more").to_owned();
    let page2 = ds
        .query(
            &owner,
            "sourcing",
            "quotes",
            &serde_json::from_value(
                json!({"filter": [{"field": "price", "op": "lt", "value": 130}],
                                              "sort": "price", "limit": 2, "cursor": next}),
            )
            .unwrap(),
        )
        .await
        .expect("page 2");
    let prices: Vec<_> = page2["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["fields"]["price"].clone())
        .collect();
    assert_eq!(prices, vec![json!(120)]);
    assert!(page2["nextCursor"].is_null());
    let raw = ds
        .query(
            &owner,
            "sourcing",
            "quotes",
            &serde_json::from_value(json!({"filter": [{"field": "vendor", "value": "v1"}]}))
                .unwrap(),
        )
        .await
        .expect_err("vendor is not a filter alias");
    assert_eq!(raw.kind, ProblemKind::InvalidInput);

    // Delete is a versioned tombstone: invisible, and old creates cannot revive it.
    ds.write(
        &owner,
        "sourcing",
        "quotes",
        "v4",
        &state_write(json!({"op": "delete", "expectedVersion": 1})),
    )
    .await
    .expect("delete");
    let gone = ds
        .read(&owner, "sourcing", "quotes", "v4")
        .await
        .expect_err("gone");
    assert_eq!(gone.kind, ProblemKind::NotFound);
    let revive = ds
        .write(
            &owner,
            "sourcing",
            "quotes",
            "v4",
            &state_write(json!({"data": {"vendor": "v4"}, "expectedVersion": 0})),
        )
        .await
        .expect_err("no resurrection");
    assert_eq!(revive.kind, ProblemKind::Conflict);
    let history = ds
        .history(&owner, "sourcing", "quotes", "v1")
        .await
        .expect("history");
    assert_eq!(history.len(), 2);
    assert_eq!(history[0]["op"], "patch");
    let restored = ds
        .write(
            &owner,
            "sourcing",
            "quotes",
            "v1",
            &state_write(json!({"op": "restore", "restoreVersion": 1})),
        )
        .await
        .expect("restore");
    assert_eq!(restored.version, 3);
    let v1 = ds
        .read(&owner, "sourcing", "quotes", "v1")
        .await
        .expect("read");
    assert_eq!(v1["data"]["terms"]["price"], json!(129));

    // Every committed change left an outbox event without the document.
    let mut conn = PgConnection::connect(&h.owner_url).await.expect("connect");
    let events: Vec<serde_json::Value> =
        sqlx::query_scalar("SELECT event FROM outbox WHERE subject LIKE '%.stores.%' ORDER BY id")
            .fetch_all(&mut conn)
            .await
            .expect("outbox");
    assert!(events.len() >= 10, "{}", events.len());
    assert!(
        events.iter().all(|e| e["data"].get("data").is_none()),
        "no document in the event"
    );
}

#[tokio::test]
async fn data_store_attachments_are_the_only_grant_and_disclose_only_named_fields() {
    let h = SwarmHarness::new().await;
    let ds = data_stores(&h);
    let owner = h.owner();
    let swarm = board_swarm(&h, false).await;
    let view = h.swarms().flat_view(&owner, &swarm.id).await.expect("view");
    let recon = view
        .members
        .iter()
        .find(|m| m.alias == "recon")
        .expect("recon");
    let session: SessionId = recon.session_id.parse().unwrap();
    let member = h.member_principal(&swarm.id, "recon", &session, "recon");

    ds.create(&owner, &new_store(&h, "deals", "state", json!({})))
        .await
        .expect("store");
    ds.write(
        &owner,
        "deals",
        "d",
        "1",
        &state_write(json!({"data": {"price": 10, "notes": "secret"}, "expectedVersion": 0})),
    )
    .await
    .expect("seed");

    // Unattached: invisible.
    let hidden = ds
        .read(&member, "deals", "d", "1")
        .await
        .expect_err("not attached");
    assert_eq!(hidden.kind, ProblemKind::NotFound);

    // A read attachment of one field: that field only, no writes.
    ds.attach(
        &owner,
        "deals",
        &serde_json::from_value(json!({
            "workloadKind": "session", "workloadId": session.to_string(), "fields": ["price"]
        }))
        .unwrap(),
    )
    .await
    .expect("attach");
    let seen = ds.read(&member, "deals", "d", "1").await.expect("read");
    assert_eq!(seen["data"], json!({"price": 10}));
    let denied = ds
        .write(
            &member,
            "deals",
            "d",
            "1",
            &state_write(json!({"op": "patch", "data": {"price": 1}})),
        )
        .await
        .expect_err("read only");
    assert_eq!(denied.kind, ProblemKind::PolicyDenied);

    // A swarm attachment reaches member sessions; hidden fields survive writes.
    ds.detach(&owner, "deals", "session", session.as_ref())
        .await
        .expect("detach");
    ds.attach(
        &owner,
        "deals",
        &serde_json::from_value(json!({
            "workloadKind": "swarm", "workloadId": swarm.id.to_string(), "access": "write",
            "fields": ["price"]
        }))
        .unwrap(),
    )
    .await
    .expect("swarm attach");
    ds.write(
        &member,
        "deals",
        "d",
        "1",
        &state_write(json!({"op": "patch", "data": {"price": 12}})),
    )
    .await
    .expect("member writes");
    let leak = ds
        .write(
            &member,
            "deals",
            "d",
            "1",
            &state_write(json!({"op": "patch", "data": {"notes": "x"}})),
        )
        .await
        .expect_err("notes is not disclosed");
    assert_eq!(leak.kind, ProblemKind::InvalidInput);
    let full = ds
        .read(&owner, "deals", "d", "1")
        .await
        .expect("owner reads");
    assert_eq!(full["data"], json!({"price": 12, "notes": "secret"}));

    // Closing the store revokes everything.
    ds.close(&owner, "deals").await.expect("close");
    let after = ds
        .read(&member, "deals", "d", "1")
        .await
        .expect_err("closed");
    assert_eq!(after.kind, ProblemKind::NotFound);
}

#[tokio::test]
async fn a_doc_store_refuses_stale_reads_counts_and_forks_diffs_and_merges() {
    let h = SwarmHarness::new().await;
    let ds = data_stores(&h);
    let owner = h.owner();
    let store = ds
        .create(&owner, &new_store(&h, "plan", "doc", json!({})))
        .await
        .expect("doc store");
    // pg_loro (the PG-19 aether image) backs the document with a CRDT;
    // plain PostgreSQL keeps per-key versions. The contract below is the
    // same on both.
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let loro = daimyo_engine::stores::cedar::detect(&mut conn).await.loro;
    assert_eq!(store.spec["backend"], if loro { "loro" } else { "keys" });
    let patch =
        |ops: serde_json::Value, read: Option<&str>| -> daimyo_engine::stores::doc::DocPatch {
            serde_json::from_value(json!({"ops": ops, "readVersion": read})).unwrap()
        };
    ds.doc_patch(
        &owner,
        "plan",
        "release",
        &patch(
            json!([{"op": "set", "path": "decision", "value": "Ship Monday"},
                               {"op": "set", "path": "owners/release", "value": "ada"},
                               {"op": "inc", "path": "votes/yes"}]),
            None,
        ),
    )
    .await
    .expect("seed");
    let read = ds.doc_get(&owner, "plan", "release").await.expect("get");
    let version = read["version"].as_str().unwrap().to_owned();
    assert_eq!(read["value"]["votes"]["yes"], json!(1));

    // Agent 1 edits the decision from the read version.
    // Two agents, each its own writer: pg_loro never counts a writer's own
    // changes as stale. (pg_loro 2dc8513 also misses a conflicting write by
    // a peer already in the reader's version, e.g. the seeding writer: see
    // the report on that repository.)
    let agent = |id: &str| Principal::Service {
        org: h.org.clone(),
        id: id.into(),
    };
    let (first, second) = (agent("service:planner"), agent("service:reviewer"));
    ds.doc_patch(
        &first,
        "plan",
        "release",
        &patch(
            json!([{"op": "set", "path": "decision", "value": "Ship Tuesday"}]),
            Some(&version),
        ),
    )
    .await
    .expect("first writer");
    // Agent 2 edits the same key from the same, now stale, read: refused.
    let stale = ds
        .doc_patch(
            &second,
            "plan",
            "release",
            &patch(
                json!([{"op": "set", "path": "decision", "value": "Ship Friday"}]),
                Some(&version),
            ),
        )
        .await
        .expect_err("stale read");
    assert_eq!(stale.kind, ProblemKind::Conflict);
    assert_eq!(stale.extra.get("code"), Some(&json!("stale_read")));
    // An independent key from the same read is fine.
    ds.doc_patch(
        &owner,
        "plan",
        "release",
        &patch(
            json!([{"op": "set", "path": "owners/qa", "value": "bob"}]),
            Some(&version),
        ),
    )
    .await
    .expect("independent key");

    // Bounded counter.
    let capped = ds
        .doc_patch(
            &owner,
            "plan",
            "release",
            &patch(json!([{"op": "inc", "path": "votes/yes", "max": 1}]), None),
        )
        .await
        .expect_err("over the cap");
    assert_eq!(capped.kind, ProblemKind::Conflict);

    // Fork, edit both sides, diff, and merge.
    let fork = ds
        .doc_fork(
            &owner,
            "plan",
            &serde_json::from_value(json!({"name": "plan-b"})).unwrap(),
        )
        .await
        .expect("fork");
    assert_eq!(fork.kind, "doc");
    ds.doc_patch(
        &owner,
        "plan-b",
        "release",
        &patch(
            json!([{"op": "set", "path": "notes", "value": "from the fork"},
                               {"op": "set", "path": "decision", "value": "Ship Thursday"}]),
            None,
        ),
    )
    .await
    .expect("fork edit");
    ds.doc_patch(
        &owner,
        "plan",
        "release",
        &patch(
            json!([{"op": "set", "path": "decision", "value": "Ship Wednesday"}]),
            None,
        ),
    )
    .await
    .expect("parent edit");
    let diff = ds.doc_diff(&owner, "plan-b").await.expect("diff");
    let changes = diff["changes"].as_array().unwrap();
    if loro {
        // pg_loro diffs per document, conflicts per path.
        assert_eq!(changes.len(), 1, "{diff:#}");
        assert_eq!(changes[0]["doc"], "release");
        assert_eq!(changes[0]["conflict"], true);
        assert_eq!(changes[0]["conflictPaths"], json!(["decision"]));
    } else {
        assert_eq!(changes.len(), 2, "{diff:#}");
        assert!(
            changes
                .iter()
                .any(|c| c["key"] == "decision" && c["conflict"] == true)
        );
        assert!(
            changes
                .iter()
                .any(|c| c["key"] == "notes" && c["conflict"] == false)
        );
    }
    let refused = ds
        .doc_merge(&owner, "plan-b", &Default::default())
        .await
        .expect_err("conflicting merge");
    assert_eq!(refused.extra.get("code"), Some(&json!("stale_read")));
    let proposal = ds
        .doc_merge(
            &owner,
            "plan-b",
            &serde_json::from_value(json!({"dryRun": true})).unwrap(),
        )
        .await
        .expect("dry run");
    assert_eq!(proposal["conflicts"], json!(["release/decision"]));

    // Resolve on the fork by taking the parent's decision, then merge.
    ds.doc_patch(
        &owner,
        "plan-b",
        "release",
        &patch(json!([{"op": "delete", "path": "decision"}]), None),
    )
    .await
    .expect("drop fork decision");
    let still = ds.doc_merge(&owner, "plan-b", &Default::default()).await;
    assert!(
        still.is_err(),
        "a fork delete of a moved key still conflicts"
    );
    // A fork with only new keys merges cleanly.
    let fork2 = ds
        .doc_fork(
            &owner,
            "plan",
            &serde_json::from_value(json!({"name": "plan-c"})).unwrap(),
        )
        .await
        .expect("fork 2");
    assert_eq!(fork2.name, "plan-c");
    ds.doc_patch(
        &owner,
        "plan-c",
        "release",
        &patch(
            json!([{"op": "set", "path": "risks", "value": ["db"]}]),
            None,
        ),
    )
    .await
    .expect("fork 2 edit");
    let merged = ds
        .doc_merge(&owner, "plan-c", &Default::default())
        .await
        .expect("merge");
    assert_eq!(merged["merged"], json!(1));
    let parent = ds.doc_get(&owner, "plan", "release").await.expect("parent");
    assert_eq!(parent["value"]["risks"], json!(["db"]));
    assert_eq!(parent["value"]["decision"], json!("Ship Wednesday"));

    let changes = ds
        .doc_observe(&owner, "plan", "release", None)
        .await
        .expect("observe");
    assert!(changes["changes"].as_array().unwrap().len() >= 5);
    let next = changes["next"].as_str().unwrap().to_owned();
    let none = ds
        .doc_observe(&owner, "plan", "release", Some(&next))
        .await
        .expect("observe");
    assert!(none["changes"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn a_machine_writes_its_store_in_its_transition_and_subscribers_hear_it() {
    let h = SwarmHarness::new().await;
    let ds = data_stores(&h);
    let owner = h.owner();
    let swarm = board_swarm(&h, false).await;
    ds.create(
        &owner,
        &new_store(
            &h,
            "tally",
            "state",
            json!({"scope": "swarm", "scopeId": swarm.id.to_string()}),
        ),
    )
    .await
    .expect("swarm store");
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {
            "initial": "counting",
            "states": {
                "counting": {
                    "enter": [{"storeWrite": {"store": "tally", "collection": "runs", "key": "'r1'",
                                              "value": "{'n': 1}"}}],
                    "on": [
                        {"event": {"kind": "store", "name": "written"}, "to": "listening"},
                        {"event": {"kind": "store", "name": "refused"}, "to": "failed"}
                    ]
                },
                "listening": {
                    "on": [{"event": {"kind": "store", "name": "tally"}, "when": "event.payload.key == 'r2'",
                            "to": "heard"}]
                },
                "heard": {"terminal": true},
                "failed": {"terminal": true}
            }
        }
    }))
    .unwrap();
    h.swarms()
        .attach_machine(&owner, &swarm.id, &spec)
        .await
        .expect("attach");
    // The write committed with the transition that made it.
    let r1 = ds
        .read(&owner, "tally", "runs", "r1")
        .await
        .expect("machine wrote");
    assert_eq!(r1["data"], json!({"n": 1}));
    assert!(r1["version"].as_i64() == Some(1));
    until_swarm(&h, &swarm.id, "listening", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "listening")
    })
    .await;

    // Subscribed, it hears a change another writer commits.
    ds.subscribe(
        &owner,
        "tally",
        &serde_json::from_value(json!({"swarm": swarm.id.to_string()})).unwrap(),
    )
    .await
    .expect("subscribe");
    let committed = ds
        .write(
            &owner,
            "tally",
            "runs",
            "r2",
            &state_write(json!({"data": {"n": 2}, "expectedVersion": 0})),
        )
        .await
        .expect("write");
    assert_eq!(
        committed.notified, 1,
        "delivered in the writing transaction"
    );
    until_swarm(&h, &swarm.id, "heard", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "heard")
    })
    .await;

    // Closing the swarm closes its scoped store.
    h.swarms().close(&owner, &swarm.id).await.expect("close");
    let closed = ds
        .get(&owner, "tally")
        .await
        .expect_err("closed with its swarm");
    assert_eq!(closed.kind, ProblemKind::NotFound);
}

// Regression: a store wake copied the whole record into the subscriber's
// inbox, past the field filter of the machine's attachment, and kept it
// there even after the attachment narrowed. A wake now names the record
// only; the host reads it when the machine decides, with the machine's
// authority and field filter at that moment (#25).
#[tokio::test]
async fn store_wakes_carry_no_data_and_guards_read_only_disclosed_fields() {
    let h = SwarmHarness::new().await;
    let ds = data_stores(&h);
    let owner = h.owner();
    let swarm = board_swarm(&h, false).await;
    ds.create(&owner, &new_store(&h, "deals", "state", json!({})))
        .await
        .expect("store");
    let attach = |fields: serde_json::Value| {
        serde_json::from_value::<daimyo_engine::stores::AttachDataStore>(json!({
            "workloadKind": "swarm", "workloadId": swarm.id.to_string(), "fields": fields
        }))
        .unwrap()
    };
    ds.attach(&owner, "deals", &attach(json!(["price"])))
        .await
        .expect("attach price only");
    // A 0-LLM guard branches on a disclosed field through
    // `event.payload.record`, the record as the machine may read it now.
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {
            "initial": "watching",
            "states": {
                "watching": {"on": [
                    {"event": {"kind": "store", "name": "deals"},
                     "when": "event.payload.record != null && event.payload.record.data.price > 100",
                     "assign": {"last": "event.payload.record"}, "to": "expensive"},
                    {"event": {"kind": "store", "name": "deals"},
                     "assign": {"last": "event.payload.record"}}
                ]},
                "expensive": {"on": [
                    {"event": {"kind": "store", "name": "deals"},
                     "assign": {"last": "event.payload.record"}}
                ]}
            }
        }
    }))
    .unwrap();
    h.swarms()
        .attach_machine(&owner, &swarm.id, &spec)
        .await
        .expect("attach machine");
    ds.subscribe(
        &owner,
        "deals",
        &serde_json::from_value(json!({"swarm": swarm.id.to_string()})).unwrap(),
    )
    .await
    .expect("subscribe");

    let write = |data: serde_json::Value, expected: i64| {
        let ds = &ds;
        let owner = &owner;
        async move {
            let body = json!({"data": data, "expectedVersion": expected});
            ds.write(owner, "deals", "d", "1", &state_write(body))
                .await
                .expect("write")
        }
    };
    assert_eq!(
        write(json!({"price": 10, "notes": "secret"}), 0)
            .await
            .notified,
        1
    );
    let v = until_swarm(&h, &swarm.id, "the first wake decided", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data.get("last").is_some())
    })
    .await;
    let machine = v.machine.unwrap();
    assert_eq!(machine.state, "watching");
    assert_eq!(
        machine.data["last"],
        json!({"version": 1, "data": {"price": 10}}),
        "the guard saw the disclosed field only"
    );

    // The inbox row names the record and carries no value.
    let mut conn = PgConnection::connect(&h.owner_url).await.expect("connect");
    let wakes: Vec<serde_json::Value> =
        sqlx::query_scalar("SELECT payload FROM machine_inbox WHERE kind = 'store' ORDER BY seq")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        wakes,
        vec![json!({"store": "deals", "collection": "d", "key": "1", "version": 1, "op": "put"})]
    );

    // The guard branches on the value.
    write(json!({"price": 150, "notes": "secret"}), 1).await;
    until_swarm(&h, &swarm.id, "expensive", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "expensive")
    })
    .await;

    // Narrowed after the wake was queued: the decision reads under the new
    // filter, so the price the wake would have carried is not disclosed.
    write(json!({"price": 200, "notes": "secret"}), 2).await;
    ds.attach(&owner, "deals", &attach(json!(["sku"])))
        .await
        .expect("narrow");
    let v = until_swarm(&h, &swarm.id, "the narrowed wake decided", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data["last"]["version"] == json!(3))
    })
    .await;
    assert_eq!(
        v.machine.unwrap().data["last"],
        json!({"version": 3, "data": {}})
    );
}

// Acceptance is a ruling on finished work by someone other than the worker
// (INV-BOARD-9), and it must be reachable without a human: a reviewer
// member accepts through the board API, and the swarm's machine accepts
// with `settleBoard` outcome `accepted`. The worker can never accept its
// own item.
#[tokio::test]
async fn reviewers_and_the_swarm_machine_accept_work_the_worker_cannot() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let view = h.swarms().flat_view(&h.owner(), &swarm.id).await.unwrap();
    let session_of = |alias: &str| -> SessionId {
        view.members
            .iter()
            .find(|m| m.alias == alias)
            .unwrap()
            .session_id
            .parse()
            .unwrap()
    };
    let recon = h.member_principal(&swarm.id, "recon", &session_of("recon"), "recon");
    let auth = h.member_principal(&swarm.id, "auth", &session_of("auth"), "auth");
    let done_by_recon = |title: &'static str| {
        let h = &h;
        let swarm = &swarm;
        let recon = &recon;
        async move {
            let item = h
                .swarms()
                .create_item(
                    &h.owner(),
                    &swarm.id,
                    &daimyo_engine::swarm::CreateSwarmItem {
                        title: title.into(),
                        description: String::new(),
                        assignee: Some("recon".into()),
                        blocked_by: Vec::new(),
                        wake_on_unblock: Some(false),
                        metadata: None,
                        input: None,
                        ..Default::default()
                    },
                )
                .await
                .expect("item");
            h.swarms()
                .patch_item(
                    recon,
                    &swarm.id,
                    &item.id,
                    &daimyo_engine::swarm::PatchSwarmItemReq {
                        version: item.version,
                        status: Some(daimyo_types::swarm::SwarmItemStatus::Done),
                        result: Some(Some(json!({"draft": title}))),
                        ..Default::default()
                    },
                )
                .await
                .expect("recon settles its own item")
                .id
        }
    };

    // Not done yet: nobody accepts.
    let open = h
        .swarms()
        .create_item(
            &h.owner(),
            &swarm.id,
            &daimyo_engine::swarm::CreateSwarmItem {
                title: "pending".into(),
                description: String::new(),
                assignee: None,
                blocked_by: Vec::new(),
                wake_on_unblock: None,
                metadata: None,
                input: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let early = h
        .swarms()
        .accept_item(&h.owner(), &swarm.id, &open.id)
        .await
        .expect_err("not done");
    assert_eq!(early.extra["code"], json!("not_acceptable"));

    // The worker cannot accept its own draft; a reviewer member can.
    let draft = done_by_recon("draft").await;
    let own = h
        .swarms()
        .accept_item(&recon, &swarm.id, &draft)
        .await
        .expect_err("self-acceptance");
    assert_eq!(own.kind, ProblemKind::Conflict);
    assert_eq!(own.extra["code"], json!("not_acceptable"));
    let reviewed = h
        .swarms()
        .accept_item(&auth, &swarm.id, &draft)
        .await
        .expect("a reviewer accepts");
    assert_eq!(reviewed.accepted_by.as_deref(), Some("auth"));
    assert!(reviewed.accepted_at.is_some());
    // Idempotent for the same acceptor, refused for another.
    h.swarms()
        .accept_item(&auth, &swarm.id, &draft)
        .await
        .expect("again");
    let other = h
        .swarms()
        .accept_item(&h.owner(), &swarm.id, &draft)
        .await
        .expect_err("written once");
    assert_eq!(other.extra["code"], json!("already_accepted"));

    // The database refuses self-acceptance even past the engine.
    let mut conn = PgConnection::connect(&h.owner_url).await.expect("connect");
    let bypass = sqlx::query("UPDATE board_items SET accepted_by = 'recon' WHERE id = $1")
        .bind(open.id.as_str())
        .execute(&mut conn)
        .await;
    assert!(bypass.is_err(), "not done: the check constraint refuses");

    // The swarm's machine verifies and accepts each item a member finishes.
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {
            "initial": "reviewing",
            "states": {"reviewing": {"on": [
                {"event": {"kind": "board", "name": "done"},
                 "when": "event.payload.item.assignee != null",
                 "actions": [{"settleBoard": {"item": "event.payload.item.id",
                                              "outcome": "accepted"}}]}
            ]}}
        }
    }))
    .unwrap();
    let machine = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .expect("machine");
    let shipped = done_by_recon("ship").await;
    let acceptor = format!("machine:{}", machine.instance_id);
    let mut accepted = None;
    for _ in 0..80 {
        daimyo_engine::machine_host::tick(&h.deps)
            .await
            .expect("tick");
        let item = h
            .swarms()
            .get_item(&h.owner(), &swarm.id, &shipped)
            .await
            .unwrap();
        if item.accepted_by.is_some() {
            accepted = item.accepted_by;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(accepted.as_deref(), Some(acceptor.as_str()));
}

#[tokio::test]
async fn only_write_mounts_with_upkeep_and_opted_in_verified_swarm_turns_feed_dreams() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let view = h
        .swarms()
        .flat_view(&h.owner(), &swarm.id)
        .await
        .expect("view");
    let recon = view
        .members
        .iter()
        .find(|m| m.alias == "recon")
        .expect("recon")
        .session_id
        .clone();
    let mut conn = PgConnection::connect(&h.owner_url).await.expect("connect");
    sqlx::query("INSERT INTO memory_stores (org_id, name, project, created_by) VALUES ($1, 'notes', $2, 'test')")
        .bind(h.org.as_str())
        .bind(h.project.as_str())
        .execute(&mut conn)
        .await
        .expect("store");
    insert_task(&h, "t-write", None).await;
    insert_task(&h, "t-read", None).await;
    insert_task(&h, "t-off", None).await;
    insert_task(&h, "t-member", Some(recon.clone())).await;
    for (id, access, upkeep) in [
        ("t-write", "write", true),
        ("t-read", "read", true),
        ("t-off", "write", false),
    ] {
        sqlx::query(
            "INSERT INTO memory_attachments (org_id, workload_kind, workload_id, store, access, upkeep) \
             VALUES ($1, 'task', $2, 'notes', $3, $4)",
        )
        .bind(h.org.as_str())
        .bind(id)
        .bind(access)
        .bind(upkeep)
        .execute(&mut conn)
        .await
        .expect("attach");
    }
    assert_eq!(
        dream_turns(&h, &mut conn).await,
        vec!["t-write".to_owned()],
        "read mounts and upkeep-off never dream"
    );
    // Opted in, a member turn still needs a verified outcome.
    daimyo_store::memory::set_swarm_upkeep(
        &mut conn,
        h.org.as_str(),
        swarm.id.as_ref(),
        "notes",
        true,
    )
    .await
    .expect("opt in");
    assert_eq!(dream_turns(&h, &mut conn).await, vec!["t-write".to_owned()]);
    // The member settling its own item `done` is a claim, not a ruling: it
    // feeds nothing (a Designer's draft the owner later rejects).
    let item = daimyo_types::ids::SwarmItemId::generate();
    sqlx::query(
        "INSERT INTO board_items (id, swarm_id, org_id, title, status, assignee, created_by, completion) \
         VALUES ($3, $1, $2, 'ship', 'done', 'recon', 'service:test', \
                 '{\"outcome\": \"done\", \"author\": \"recon\"}')",
    )
    .bind(swarm.id.to_string())
    .bind(h.org.as_str())
    .bind(item.as_str())
    .execute(&mut conn)
    .await
    .expect("done item");
    assert_eq!(dream_turns(&h, &mut conn).await, vec!["t-write".to_owned()]);
    // The owner's acceptance is the ruling upkeep learns from.
    let accepted = h
        .swarms()
        .accept_item(&h.owner(), &swarm.id, &item)
        .await
        .expect("owner accepts");
    assert_eq!(accepted.accepted_by.as_deref(), Some("owner"));
    assert_eq!(
        dream_turns(&h, &mut conn).await,
        vec!["t-member".to_owned(), "t-write".to_owned()]
    );
    daimyo_store::memory::set_swarm_upkeep(
        &mut conn,
        h.org.as_str(),
        swarm.id.as_ref(),
        "notes",
        false,
    )
    .await
    .expect("opt out");
    assert_eq!(dream_turns(&h, &mut conn).await, vec!["t-write".to_owned()]);
}

async fn insert_task(h: &SwarmHarness, id: &str, session: Option<String>) {
    let mut conn = PgConnection::connect(&h.owner_url).await.expect("connect");
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, trigger, \
         principal, deadline, session_id, created_at, ended_at) VALUES ($1, $2, $3, 'recon', 'say', 'r-1', \
         'succeeded', '{}', '{}', 'service:test', now() + interval '1 hour', $4, \
         now() - interval '1 minute', now())",
    )
    .bind(id)
    .bind(h.org.as_str())
    .bind(h.project.as_str())
    .bind(session)
    .execute(&mut conn)
    .await
    .expect("task");
}

async fn dream_turns(h: &SwarmHarness, conn: &mut PgConnection) -> Vec<String> {
    let mut ids: Vec<String> = daimyo_store::memory::store_turns(
        conn,
        h.org.as_str(),
        h.project.as_str(),
        "notes",
        &[],
        None,
    )
    .await
    .expect("turns")
    .into_iter()
    .map(|t| t.task_id)
    .collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn concurrent_lease_release_and_acquire_never_strand_a_waiter() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {"initial": "idle", "states": {"idle": {}}}
    }))
    .unwrap();
    let machine = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .expect("attach");
    let instance = machine.instance_id.clone();
    let mut tasks = Vec::new();
    for i in 0..24 {
        let deps = h.deps.clone();
        let instance = instance.clone();
        let org = h.org.to_string();
        tasks.push(tokio::spawn(async move {
            let name = format!("n{i}");
            let mut tx = deps.store.engine_tx().await.expect("tx");
            let row = daimyo_store::leases::acquire(
                &mut tx,
                &daimyo_store::leases::Request {
                    id: format!("lease-{i}"),
                    org_id: org.clone(),
                    scope_kind: "org".into(),
                    scope_id: org.clone(),
                    resource: "env/staging".into(),
                    mode: "exclusive".into(),
                    capacity: None,
                    holder_instance: instance.clone(),
                    holder_name: name.clone(),
                    release_on: "run".into(),
                    ttl_secs: None,
                },
            )
            .await
            .expect("acquire");
            tx.commit().await.expect("commit");
            let mut status = row.status;
            // A waiter is promoted by whoever releases before it.
            for _ in 0..400 {
                if status == "held" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
                let mut conn = deps.store.engine_conn().await.expect("conn");
                status = sqlx::query_scalar::<_, String>("SELECT status FROM leases WHERE id = $1")
                    .bind(format!("lease-{i}"))
                    .fetch_one(&mut *conn)
                    .await
                    .expect("status");
            }
            assert_eq!(
                status, "held",
                "lease-{i} was stranded behind an empty scope"
            );
            let mut tx = deps.store.engine_tx().await.expect("tx");
            daimyo_store::leases::release(&mut tx, &instance, Some(&name), None)
                .await
                .expect("release");
            daimyo_store::leases::promote(&mut tx, &org, "org", &org)
                .await
                .expect("promote");
            tx.commit().await.expect("commit");
        }));
    }
    for task in tasks {
        task.await.expect("no stranded waiter");
    }
    let mut conn = PgConnection::connect(&h.owner_url).await.expect("connect");
    let left: i64 =
        sqlx::query_scalar("SELECT count(*) FROM leases WHERE resource = 'env/staging'")
            .fetch_one(&mut conn)
            .await
            .expect("count");
    assert_eq!(left, 0);
}

/// Model counterexample (`daimyo-models` `leases`, "no lock cycle"): the
/// expiry sweep held the scope while it waited to deliver `granted` to an
/// instance whose pump held the instance and waited for the scope. The
/// sweep now gives up while a holder is busy and retries.
#[tokio::test]
async fn the_lease_sweep_never_waits_on_a_busy_instance() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {"initial": "idle", "states": {"idle": {}}}
    }))
    .unwrap();
    let waiter = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .expect("attach")
        .instance_id;
    let org = h.org.to_string();
    let mut owner = PgConnection::connect(&h.owner_url).await.expect("connect");
    // A closed holder whose lease has lapsed (closed holders are not renewed).
    sqlx::query(
        "INSERT INTO machine_instances (id, org_id, project, host_kind, host_id, def, def_hash, \
         snapshot, state, status, principal) SELECT 'zombie', org_id, project, 'session', 'gone', \
         def, def_hash, snapshot, state, 'closed', principal FROM machine_instances WHERE id = $1",
    )
    .bind(&waiter)
    .execute(&mut owner)
    .await
    .expect("holder");
    let request = |id: &str, holder: &str| daimyo_store::leases::Request {
        id: id.into(),
        org_id: org.clone(),
        scope_kind: "org".into(),
        scope_id: org.clone(),
        resource: "env/prod".into(),
        mode: "exclusive".into(),
        capacity: None,
        holder_instance: holder.into(),
        holder_name: "deploy".into(),
        release_on: "run".into(),
        ttl_secs: Some(1),
    };
    let mut tx = h.deps.store.engine_tx().await.expect("tx");
    let held = daimyo_store::leases::acquire(&mut tx, &request("held", "zombie"))
        .await
        .expect("acquire");
    assert_eq!(held.status, "held");
    let waiting = daimyo_store::leases::acquire(&mut tx, &request("waiting", &waiter))
        .await
        .expect("acquire");
    assert_eq!(waiting.status, "waiting");
    tx.commit().await.expect("commit");
    sqlx::query("UPDATE leases SET expires_at = now() - interval '1 minute' WHERE id = 'held'")
        .execute(&mut owner)
        .await
        .expect("lapse");

    // The waiter's pump holds its instance.
    let mut pump = h.deps.store.engine_tx().await.expect("tx");
    daimyo_store::machines::lock(&mut pump, &waiter)
        .await
        .expect("lock")
        .expect("instance");
    tokio::time::timeout(
        Duration::from_secs(10),
        daimyo_engine::machine_host::tick(&h.deps),
    )
    .await
    .expect("the sweep does not wait on the busy instance")
    .expect("tick");
    let status: Vec<(String, String)> =
        sqlx::query_as("SELECT id, status FROM leases WHERE resource = 'env/prod' ORDER BY id")
            .fetch_all(&mut owner)
            .await
            .expect("leases");
    assert_eq!(
        status,
        [
            ("held".into(), "held".into()),
            ("waiting".into(), "waiting".into())
        ],
        "the sweep gave up whole"
    );
    pump.rollback().await.expect("rollback");

    // Once the instance is free, the next sweep expires, grants and tells.
    daimyo_engine::machine_host::tick(&h.deps)
        .await
        .expect("tick");
    let status: Vec<(String, String)> =
        sqlx::query_as("SELECT id, status FROM leases WHERE resource = 'env/prod' ORDER BY id")
            .fetch_all(&mut owner)
            .await
            .expect("leases");
    assert_eq!(status, [("waiting".into(), "held".into())]);
    let told: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM machine_inbox WHERE instance_id = $1 AND kind = 'lease' AND name = 'granted'",
    )
    .bind(&waiter)
    .fetch_one(&mut owner)
    .await
    .expect("inbox");
    assert_eq!(told, 1);
}

/// Model counterexample (`daimyo-models` `grants`, "no write outlives its
/// revocation"): a call read its authority unlocked, so a detach or close
/// could commit between its check and its write, and the call then issued
/// a fresh database grant under the revoked authority. A revocation now
/// waits for the calls holding the store's authority.
#[tokio::test]
async fn a_revocation_waits_for_the_calls_holding_the_store() {
    let h = SwarmHarness::new().await;
    let ds = data_stores(&h);
    ds.create(&h.owner(), &new_store(&h, "ledger", "state", json!({})))
        .await
        .expect("store");
    // A call in flight holds the store's authority.
    let mut call = h.deps.store.engine_tx().await.expect("tx");
    daimyo_store::data_stores::lock_authority(&mut call, h.org.as_str(), "ledger", false)
        .await
        .expect("shared");
    let closing = {
        let ds = data_stores(&h);
        let owner = h.owner();
        tokio::spawn(async move { ds.close(&owner, "ledger").await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!closing.is_finished(), "the close waits for the call");
    call.commit().await.expect("commit");
    tokio::time::timeout(Duration::from_secs(5), closing)
        .await
        .expect("then closes")
        .expect("join")
        .expect("close");
    // A call after it reads the revoked authority.
    let refused = ds
        .get(&h.owner(), "ledger")
        .await
        .expect_err("a closed store answers as missing");
    assert_eq!(refused.kind, ProblemKind::NotFound);
}

/// INV-AUTH-1 on the live PG-19 setup: the database refuses a call it
/// cannot decide — no policy bundle synced for the org, or a grant
/// pg_cedar never issued — rather than letting it through.
#[tokio::test]
async fn the_database_refuses_without_a_bundle_or_a_live_grant() {
    use daimyo_engine::stores::cedar;
    let h = SwarmHarness::new().await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let Some(issuer) = cedar::Issuer::from_env() else {
        return;
    };
    if !cedar::detect(&mut conn).await.cedar {
        return;
    }
    let org = h.org.as_str();
    data_stores(&h)
        .create(&h.owner(), &new_store(&h, "ledger", "state", json!({})))
        .await
        .expect("store");
    let reader = Principal::Service {
        org: h.org.clone(),
        id: "service:auditor".into(),
    };
    let recipient = format!("{org}:{}", reader.sub());

    // No bundle synced yet (a fresh database): a grant and an assertion,
    // but no policy to permit.
    let mut tx = sqlx::Connection::begin(&mut conn).await.unwrap();
    let no_bundle = match cedar::ensure_grant(
        &mut tx, issuer, org, "ledger", &recipient, "service", "read", 1,
    )
    .await
    {
        Ok(grant) => cedar::bind_and_require(
            &mut tx,
            issuer,
            &reader,
            &grant,
            "state::read",
            org,
            "ledger",
        )
        .await
        .err(),
        Err(refused) => Some(refused),
    };
    drop(tx);
    let no_bundle = no_bundle.expect("refused without a bundle");
    assert_eq!(no_bundle.kind, ProblemKind::NotFound, "{no_bundle:?}");

    // A grant pg_cedar never issued.
    let mut tx = sqlx::Connection::begin(&mut conn).await.unwrap();
    cedar::sync_policies(&mut tx, issuer, org)
        .await
        .expect("bundle");
    let real = cedar::ensure_grant(
        &mut tx, issuer, org, "ledger", &recipient, "service", "read", 1,
    )
    .await
    .expect("grant");
    let forged = cedar::Grant {
        id: "00000000-0000-4000-8000-000000000000".into(),
        ..real
    };
    let refused = cedar::bind_and_require(
        &mut tx,
        issuer,
        &reader,
        &forged,
        "state::read",
        org,
        "ledger",
    )
    .await
    .expect_err("an unknown grant is refused");
    assert_eq!(refused.kind, ProblemKind::NotFound, "{refused:?}");
}

/// Model counterexample (`daimyo-models` `grants`, "no live grant without
/// authority"): closing a swarm or session bumped its stores' epoch but
/// revoked none of their database grants, which stayed live in pg_cedar.
/// Needs the live PG-19 setup (`deploy/dev/pg19-live.sh`).
#[tokio::test]
async fn closing_a_host_revokes_its_stores_database_grants() {
    use daimyo_engine::stores::cedar;
    let h = SwarmHarness::new().await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let Some(issuer) = cedar::Issuer::from_env() else {
        return;
    };
    if !cedar::detect(&mut conn).await.cedar {
        return;
    }
    let org = h.org.as_str();
    let swarm = board_swarm(&h, false).await;
    data_stores(&h)
        .create(
            &h.owner(),
            &new_store(
                &h,
                "scratch",
                "state",
                json!({"scope": "swarm", "scopeId": swarm.id.to_string()}),
            ),
        )
        .await
        .expect("store");
    let reader = Principal::Service {
        org: h.org.clone(),
        id: "service:auditor".into(),
    };
    let recipient = format!("{org}:{}", reader.sub());
    let mut tx = sqlx::Connection::begin(&mut conn).await.unwrap();
    cedar::sync_policies(&mut tx, issuer, org)
        .await
        .expect("bundle");
    let grant = cedar::ensure_grant(
        &mut tx, issuer, org, "scratch", &recipient, "service", "read", 1,
    )
    .await
    .expect("grant");
    tx.commit().await.unwrap();

    h.swarms()
        .close(&h.owner(), &swarm.id)
        .await
        .expect("close");

    let recorded: i64 =
        sqlx::query_scalar("SELECT count(*) FROM cedar_grants WHERE store = 'scratch'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(recorded, 0, "the engine forgot the grant");
    let mut tx = sqlx::Connection::begin(&mut conn).await.unwrap();
    let refused = cedar::bind_and_require(
        &mut tx,
        issuer,
        &reader,
        &grant,
        "state::read",
        org,
        "scratch",
    )
    .await
    .expect_err("the database no longer honours it");
    assert!(
        matches!(
            refused.kind,
            ProblemKind::PolicyDenied | ProblemKind::NotFound
        ),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_machine_counts_with_bounded_inc_and_dec_and_hears_the_floor() {
    let h = SwarmHarness::new().await;
    let ds = data_stores(&h);
    let owner = h.owner();
    let swarm = board_swarm(&h, false).await;
    ds.create(
        &owner,
        &new_store(
            &h,
            "quota",
            "state",
            json!({"scope": "swarm", "scopeId": swarm.id.to_string()}),
        ),
    )
    .await
    .expect("swarm store");
    let write = |op: &str, extra: serde_json::Value| {
        let mut w = json!({"store": "quota", "collection": "slots", "key": "'q'", "op": op});
        w.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        json!([{"storeWrite": w}])
    };
    let step = |enter: serde_json::Value, written: &str, refused: &str| {
        json!({"enter": enter, "on": [
            {"event": {"kind": "store", "name": "written"}, "to": written},
            {"event": {"kind": "store", "name": "refused"}, "to": refused}
        ]})
    };
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {
            "initial": "seed",
            "states": {
                "seed": step(write("put", json!({"value": "{'left': 1}"})), "bump", "failed"),
                "bump": step(write("inc", json!({"field": "left", "by": "1 + 1", "max": 3})), "take", "failed"),
                "take": step(write("dec", json!({"field": "left", "by": "3", "min": 0})), "over", "failed"),
                "over": step(write("dec", json!({"field": "left", "min": 0})), "failed", "exhausted"),
                "exhausted": {"terminal": true},
                "failed": {"terminal": true}
            }
        }
    }))
    .unwrap();
    h.swarms()
        .attach_machine(&owner, &swarm.id, &spec)
        .await
        .expect("attach");
    until_swarm(&h, &swarm.id, "exhausted", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.state == "exhausted" || m.state == "failed")
    })
    .await;
    let view = h.swarms().flat_view(&owner, &swarm.id).await.expect("view");
    assert_eq!(
        view.machine.unwrap().state,
        "exhausted",
        "the floor refused the last dec"
    );
    let history = h
        .swarms()
        .execution(
            &owner,
            &swarm.id,
            daimyo_engine::machine_host::history::Request::History { after: 0 },
        )
        .await
        .unwrap();
    let writes: Vec<_> = history["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["operation"] == "storeWrite")
        .map(|e| {
            assert_eq!(e["scope"], "shared");
            assert_eq!(e["reversal"], "none");
            e["phase"].as_str().unwrap()
        })
        .collect();
    assert_eq!(writes, ["completed", "completed", "completed", "failed"]);
    let q = ds
        .read(&owner, "quota", "slots", "q")
        .await
        .expect("record");
    assert_eq!(q["data"], json!({"left": 0}), "1 + 2 - 3, and no lower");
    assert_eq!(q["version"], json!(3), "the refused dec wrote nothing");

    // A counter op without its field is refused before the machine runs.
    let bad: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {"initial": "a", "states": {"a": {"enter": [{"storeWrite": {
            "store": "quota", "collection": "c", "key": "'k'", "op": "inc"}}], "terminal": true}}}
    }))
    .unwrap();
    let refused = h
        .swarms()
        .attach_machine(&owner, &board_swarm(&h, false).await.id, &bad)
        .await
        .expect_err("inc without field is invalid");
    assert_eq!(refused.kind, ProblemKind::InvalidInput);
}

#[tokio::test]
async fn a_fenced_write_commits_only_while_its_lease_is_held() {
    let h = SwarmHarness::new().await;
    let ds = data_stores(&h);
    let owner = h.owner();
    let swarm = board_swarm(&h, false).await;
    ds.create(
        &owner,
        &new_store(
            &h,
            "ledger",
            "state",
            json!({"scope": "swarm", "scopeId": swarm.id.to_string()}),
        ),
    )
    .await
    .expect("swarm store");
    let write = |n: i64| {
        json!({"storeWrite": {"store": "ledger", "collection": "c", "key": "'k'",
                              "value": format!("{{'n': {n}}}"), "fence": "w"}})
    };
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {
            "initial": "hold",
            "states": {
                "hold": {
                    "enter": [{"acquireLease": {"name": "w", "resource": "ledger/k", "scope": "swarm",
                                                "releaseOn": "run"}}, write(1)],
                    "on": [{"event": {"kind": "store", "name": "written"}, "to": "dropped"},
                           {"event": {"kind": "store", "name": "refused"}, "to": "failed"}]
                },
                "dropped": {
                    "enter": [{"releaseLease": {"name": "w"}}, write(2)],
                    "on": [{"event": {"kind": "store", "name": "written"}, "to": "failed"},
                           {"event": {"kind": "store", "name": "refused"}, "to": "fenced"}]
                },
                "fenced": {"terminal": true},
                "failed": {"terminal": true}
            }
        }
    }))
    .unwrap();
    h.swarms()
        .attach_machine(&owner, &swarm.id, &spec)
        .await
        .expect("attach");
    until_swarm(&h, &swarm.id, "settled", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.state == "fenced" || m.state == "failed")
    })
    .await;
    let view = h.swarms().flat_view(&owner, &swarm.id).await.expect("view");
    assert_eq!(view.machine.unwrap().state, "fenced");
    let k = ds.read(&owner, "ledger", "c", "k").await.expect("record");
    assert_eq!(
        k["data"],
        json!({"n": 1}),
        "only the write under the held lease"
    );

    // A caller presenting a token no held lease carries is refused.
    let stale = ds
        .write(
            &owner,
            "ledger",
            "c",
            "k",
            &state_write(json!({"data": {"n": 3},
                                "fence": {"resource": "ledger/k", "fencingToken": 1}})),
        )
        .await
        .expect_err("fenced");
    assert_eq!(stale.kind, ProblemKind::Conflict);
    assert_eq!(stale.extra.get("code"), Some(&json!("fenced")));

    // A machine fencing with a lease it never acquires is invalid.
    let bad: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {"initial": "a", "states": {"a": {"enter": [write(1)], "terminal": true}}}
    }))
    .unwrap();
    let refused = h
        .swarms()
        .attach_machine(&owner, &board_swarm(&h, false).await.id, &bad)
        .await
        .expect_err("no such lease");
    assert_eq!(refused.kind, ProblemKind::InvalidInput);
}

/// Live only on the PG-19 aether image with an issuer configured
/// (`DAIMYO_PG_CEDAR_KEY_FILE`, see deploy/dev/pg19-live.sh): the database
/// decides again under the grant it holds, so an action the grant does not
/// carry is refused there even if the engine were to allow it.
#[tokio::test]
async fn the_database_refuses_an_action_the_grant_does_not_carry() {
    use daimyo_engine::stores::cedar;
    let h = SwarmHarness::new().await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let Some(issuer) = cedar::Issuer::from_env() else {
        return;
    };
    if !cedar::detect(&mut conn).await.cedar {
        return;
    }
    let org = h.org.as_str();
    let ds = data_stores(&h);
    ds.create(&h.owner(), &new_store(&h, "ledger", "state", json!({})))
        .await
        .expect("store");
    let reader = Principal::Service {
        org: h.org.clone(),
        id: "service:auditor".into(),
    };
    let recipient = format!("{org}:{}", reader.sub());
    let decide = |action: &'static str| {
        let (url, recipient, reader) = (h.owner_url.clone(), recipient.clone(), reader.clone());
        async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            let mut tx = sqlx::Connection::begin(&mut conn).await.unwrap();
            cedar::sync_policies(&mut tx, issuer, org)
                .await
                .expect("bundle");
            let grant = cedar::ensure_grant(
                &mut tx, issuer, org, "ledger", &recipient, "service", "read", 1,
            )
            .await
            .expect("grant");
            cedar::bind_and_require(&mut tx, issuer, &reader, &grant, action, org, "ledger").await
        }
    };
    decide("state::read").await.expect("a read grant reads");
    let refused = decide("state::update").await.expect_err("but never writes");
    assert_eq!(refused.kind, ProblemKind::PolicyDenied);
}

/// A workflow run in this harness's project, as the owner started it.
async fn workflow_run(h: &SwarmHarness, state: &str) -> String {
    let id = ulid::Ulid::generate().to_string();
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    daimyo_store::workflow_runs::insert(
        &mut tx,
        &daimyo_store::workflow_runs::NewWorkflowRun {
            id: id.clone(),
            org: h.org.to_string(),
            project: h.project.to_string(),
            workflow: "deploy".into(),
            generation: 1,
            input: json!({}),
            deadline: None,
            trigger: json!({"kind": "api"}),
            principal: h.owner().sub(),
            act: None,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE workflow_runs SET state = $2 WHERE id = $1")
        .bind(&id)
        .bind(state)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    id
}

async fn set_run_state(h: &SwarmHarness, run: &str, state: &str) {
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    sqlx::query("UPDATE workflow_runs SET state = $2 WHERE id = $1")
        .bind(run)
        .bind(state)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn swarm_ownership_events_preserve_origin_and_do_not_restart_idle() {
    use daimyo_engine::swarm::maybe_emit_idle_by_id;
    use daimyo_store::swarm_ownership::transfer;

    let h = SwarmHarness::new().await;
    let swarms = h.swarms();
    let first = workflow_run(&h, "running").await;
    let second = workflow_run(&h, "running").await;
    let third = workflow_run(&h, "running").await;
    let create = |key: &str, owner| CreateSwarm {
        org: h.org.clone(),
        project: h.project.clone(),
        members: vec![h.member("recon", None, false)],
        idempotency_key: key.into(),
        owner_run_id: owner,
        ..Default::default()
    };
    let plain = swarms
        .create(&h.owner(), &create("plain", None))
        .await
        .unwrap();
    let plain_events = swarms
        .recent_events(&h.owner(), &plain.id, 20)
        .await
        .unwrap();
    assert_eq!(plain_events[0].payload, json!({"state":"open"}));
    let doc = serde_json::to_value(&plain).unwrap();
    for key in ["originWorkflowRunId", "ownerRunId", "onParentClose"] {
        assert!(doc.get(key).is_none());
    }

    let owned = swarms
        .create(&h.owner(), &create("owned", Some(first.clone())))
        .await
        .unwrap();
    let id = &owned.id;
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    maybe_emit_idle_by_id(&mut tx, id).await;
    tx.commit().await.unwrap();
    let before = swarms.recent_events(&h.owner(), id, 20).await.unwrap();
    assert_eq!(before[0].kind, SwarmEventKind::State);
    assert_eq!(
        before[0].payload,
        json!({"state":"open","originWorkflowRunId":first,
        "ownerRunId":first,"onParentClose":"cancel"})
    );
    assert_eq!(before.last().unwrap().kind, SwarmEventKind::Idle);

    // Lost handoff rolls back the row, sequence and durable receipt together.
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    assert_eq!(transfer(&mut tx, &first, &second).await.unwrap(), 1);
    tx.rollback().await.unwrap();
    assert_eq!(
        swarms.recent_events(&h.owner(), id, 20).await.unwrap(),
        before
    );

    for (from, to) in [(&first, &second), (&second, &third)] {
        let mut tx = h.deps.store.engine_tx().await.unwrap();
        assert_eq!(transfer(&mut tx, from, to).await.unwrap(), 1);
        assert_eq!(transfer(&mut tx, from, to).await.unwrap(), 0);
        maybe_emit_idle_by_id(&mut tx, id).await;
        tx.commit().await.unwrap();
        let flat = swarms.flat_view(&h.owner(), id).await.unwrap();
        assert_eq!(flat.swarm["originWorkflowRunId"], first);
        assert_eq!(flat.swarm["ownerRunId"], *to);
        let events = swarms.recent_events(&h.owner(), id, 20).await.unwrap();
        let event = events.last().unwrap();
        assert_eq!(event.kind, SwarmEventKind::State);
        assert_eq!(
            event.payload,
            json!({"action":"ownershipTransferred","swarmId":id,
            "originWorkflowRunId":first,"fromOwnerRunId":from,"ownerRunId":to})
        );
        assert!(daimyo_store::machines::swarm_event_item("swarm.state", &event.payload).is_none());
        assert_eq!(
            events
                .iter()
                .filter(|e| e.kind == SwarmEventKind::Idle)
                .count(),
            1
        );
    }
    for replacement in [None, Some(&third)] {
        let mut db = h.deps.store.engine_conn().await.unwrap();
        let err = sqlx::query("UPDATE swarms SET origin_workflow_run_id=$2 WHERE id=$1")
            .bind(id.as_str())
            .bind(replacement)
            .execute(&mut *db)
            .await
            .unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().code().as_deref(),
            Some("23514")
        );
    }
}

// INV-SWARM-OWN-1: a swarm owned by a workflow run closes when the run
// ends (`cancel`, the default with an owner), cascading like an owner
// close; `abandon` outlives it; a continuation hands it on; a crash between
// the run's end and the close is caught up by the sweep.
#[tokio::test]
async fn a_workflow_owned_swarm_closes_with_its_run_and_not_with_its_continuation() {
    let h = SwarmHarness::new().await;
    let swarms = h.swarms();
    let run = workflow_run(&h, "running").await;
    let create = |key: &str, owner: Option<&str>, policy| CreateSwarm {
        org: h.org.clone(),
        project: h.project.clone(),
        members: vec![h.member("recon", None, false)],
        idempotency_key: key.into(),
        owner_run_id: owner.map(str::to_owned),
        on_parent_close: policy,
        ..Default::default()
    };
    use daimyo_types::crd::ClosePolicy;
    // Admission.
    let err = swarms
        .create(&h.owner(), &create("k0", None, Some(ClosePolicy::Cancel)))
        .await
        .unwrap_err();
    assert_eq!(
        err.kind,
        ProblemKind::InvalidInput,
        "onParentClose needs an owner"
    );
    let err = swarms
        .create(
            &h.owner(),
            &create("k1", Some("01NOSUCHRUN0000000000000000"), None),
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::NotFound);
    let ended = workflow_run(&h, "succeeded").await;
    let err = swarms
        .create(&h.owner(), &create("k2", Some(&ended), None))
        .await
        .unwrap_err();
    assert_eq!(
        err.kind,
        ProblemKind::Conflict,
        "an ended run owns nothing new"
    );

    let owned = swarms
        .create(&h.owner(), &create("k3", Some(&run), None))
        .await
        .unwrap();
    assert_eq!(owned.owner_run_id.as_deref(), Some(run.as_str()));
    assert_eq!(
        owned.on_parent_close,
        Some(ClosePolicy::Cancel),
        "cancel by default"
    );
    let kept = swarms
        .create(
            &h.owner(),
            &create("k4", Some(&run), Some(ClosePolicy::Abandon)),
        )
        .await
        .unwrap();

    // The run continues: its successor owns both swarms, and nothing closes.
    let next = workflow_run(&h, "running").await;
    {
        let mut tx = h.deps.store.engine_tx().await.unwrap();
        daimyo_store::swarm_ownership::transfer(&mut tx, &run, &next)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    set_run_state(&h, &run, "continued").await;
    assert_eq!(
        daimyo_engine::swarm::close_owned(&h.deps, Some(&run))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        daimyo_engine::swarm::close_owned(&h.deps, None)
            .await
            .unwrap(),
        0
    );
    let view = swarms.get(&h.owner(), &owned.id).await.unwrap();
    assert_eq!(view.state, SwarmState::Open);
    assert_eq!(view.owner_run_id.as_deref(), Some(next.as_str()));

    // The successor fails and the engine crashes before the immediate
    // close: the sweep closes the `cancel` swarm, with its members.
    set_run_state(&h, &next, "failed").await;
    assert_eq!(
        daimyo_engine::swarm::close_owned(&h.deps, None)
            .await
            .unwrap(),
        1
    );
    let view = swarms.get(&h.owner(), &owned.id).await.unwrap();
    assert_eq!(view.state, SwarmState::Closed);
    assert!(
        view.members.iter().all(|m| m.state.is_terminal()),
        "{:?}",
        view.members
    );
    let events = swarms
        .recent_events(&h.owner(), &owned.id, 50)
        .await
        .unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.payload["state"] == "closed" && e.payload["reason"] == "owner_ended"),
        "{events:?}"
    );
    // `abandon` outlives its owner; a repeat pass closes nothing.
    assert_eq!(
        swarms.get(&h.owner(), &kept.id).await.unwrap().state,
        SwarmState::Open
    );
    assert_eq!(
        daimyo_engine::swarm::close_owned(&h.deps, Some(&next))
            .await
            .unwrap(),
        0
    );
}

async fn count(h: &SwarmHarness, sql: &'static str) -> i64 {
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    sqlx::query_scalar(sql).fetch_one(&mut *tx).await.unwrap()
}

fn bootstrapped(h: &SwarmHarness, workflow: &str) -> CreateSwarm {
    CreateSwarm {
        org: h.org.clone(),
        project: h.project.clone(),
        budget_usd: Some(5.0),
        members: vec![h.member("auth", None, false)],
        idempotency_key: "k-boot".into(),
        bootstrap: serde_json::from_value(json!({
            "persistent": true,
            "governance": {"maxConcurrentTurns": 2},
            "roles": {"builder": {"agent": "recon", "operation": "say", "min": 1, "max": 2,
                                  "scaleOn": "board"}},
            "workflowMembers": {"ci": {"workflow": workflow, "onParentClose": "cancel"}},
            "machine": {"machine": {"initial": "running", "states": {"running": {"on": []}}}},
            "attachments": [{"store": "notes", "access": "write"}],
            "subscriptions": [{"store": "notes", "collection": "drafts"}]
        }))
        .unwrap(),
        ..Default::default()
    }
}

// POST /v1/swarms sets up everything the swarm starts with in its create
// transaction: a refusal anywhere creates nothing (no half-configured
// swarm), and the same idempotency key then succeeds once fixed.
#[tokio::test]
async fn a_swarm_bootstraps_atomically_or_not_at_all() {
    let h = SwarmHarness::new().await;
    data_stores(&h)
        .create(&h.owner(), &new_store(&h, "notes", "state", json!({})))
        .await
        .expect("store");
    let before = count(&h, "SELECT count(*) FROM swarms").await;
    // The workflow member names a workflow that does not exist: the last
    // check but two refuses, and nothing before it survives.
    let err = h
        .swarms()
        .create(&h.owner(), &bootstrapped(&h, "ci"))
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::NotFound, "{err:?}");
    assert_eq!(count(&h, "SELECT count(*) FROM swarms").await, before);
    assert_eq!(
        count(
            &h,
            "SELECT count(*) FROM sessions WHERE swarm_id IS NOT NULL"
        )
        .await,
        0
    );
    assert_eq!(count(&h, "SELECT count(*) FROM machine_instances").await, 0);
    assert_eq!(
        count(
            &h,
            "SELECT count(*) FROM data_attachments WHERE workload_kind = 'swarm'"
        )
        .await,
        0
    );

    // A subscription without a machine is refused up front.
    let mut no_machine = bootstrapped(&h, "ci");
    no_machine.bootstrap.machine = None;
    assert_eq!(
        h.swarms()
            .create(&h.owner(), &no_machine)
            .await
            .unwrap_err()
            .kind,
        ProblemKind::InvalidInput
    );

    {
        let mut tx = h.deps.store.engine_tx().await.unwrap();
        daimyo_store::workflows::upsert(&mut tx, ORG, PROJECT, "ci", &json!({"steps": []}), 1)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let swarm = h
        .swarms()
        .create(&h.owner(), &bootstrapped(&h, "ci"))
        .await
        .expect("bootstrapped");
    let replay = h
        .swarms()
        .create(&h.owner(), &bootstrapped(&h, "ci"))
        .await
        .expect("replayed");
    assert_eq!(replay.id, swarm.id, "the idempotency key replays the swarm");

    let v = h.swarms().flat_view(&h.owner(), &swarm.id).await.unwrap();
    assert!(v.persistent);
    assert!(v.machine.is_some());
    assert_eq!(v.workflow_members.len(), 1);
    assert_eq!(v.roles["builder"]["max"], 2);
    let gov = h.swarms().governance(&h.owner(), &swarm.id).await.unwrap();
    assert_eq!(gov.spec.max_concurrent_turns, Some(2));
    assert_eq!(
        count(&h, "SELECT count(*) FROM data_attachments WHERE workload_kind = 'swarm' AND access = 'write'").await,
        1
    );
    assert_eq!(
        count(
            &h,
            "SELECT count(*) FROM store_subscriptions WHERE collection = 'drafts'"
        )
        .await,
        1
    );
    // Standalone roles are reconciled with the machine's (none here).
    until_swarm(&h, &swarm.id, "the builder pool's minimum", |v| {
        builders(v) == 1
    })
    .await;
}

// Role pools on the swarm itself, no machine at all: `min` is kept and
// `scaleOn: board` grows to `max` for role items.
#[tokio::test]
async fn standalone_roles_scale_a_swarm_without_a_machine() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let roles = serde_json::from_value(json!({
        "builder": {"agent": "recon", "operation": "say", "min": 1, "max": 2, "scaleOn": "board"}
    }))
    .unwrap();
    let bad = serde_json::from_value(json!({
        "builder": {"agent": "recon", "operation": "say", "min": 3, "max": 1}
    }))
    .unwrap();
    assert_eq!(
        h.swarms()
            .put_roles(&h.owner(), &swarm.id, &bad)
            .await
            .unwrap_err()
            .kind,
        ProblemKind::InvalidInput
    );
    h.swarms()
        .put_roles(&h.owner(), &swarm.id, &roles)
        .await
        .expect("roles");
    let v = until_swarm(&h, &swarm.id, "the minimum pool", |v| builders(v) == 1).await;
    assert!(v.machine.is_none(), "no machine is needed");
    let first = post_role_item(&h, &swarm.id, "build a", "builder").await;
    until_swarm(&h, &swarm.id, "the first build assigned", |v| {
        assignee_of(v, &first).as_deref() == Some("builder-1")
    })
    .await;
    let second = post_role_item(&h, &swarm.id, "build b", "builder").await;
    let v = until_swarm(&h, &swarm.id, "a second builder", |v| {
        assignee_of(v, &second).is_some()
    })
    .await;
    assert_eq!(builders(&v), 2);
    // A machine may not redeclare the swarm's role.
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "roles": {"builder": {"agent": "recon", "operation": "say", "min": 1}},
        "machine": {"initial": "running", "states": {"running": {"on": []}}}
    }))
    .unwrap();
    assert_eq!(
        h.swarms()
            .attach_machine(&h.owner(), &swarm.id, &spec)
            .await
            .unwrap_err()
            .kind,
        ProblemKind::Conflict
    );
}

/// `n` swarms whose only role keeps one `recon` member, with `recon` on a
/// harness that `cap` members may use cluster-wide.
async fn capped_pools(cap: u32, n: usize, min: u32) -> (SwarmHarness, Vec<SwarmId>) {
    let mut h = SwarmHarness::new().await;
    Arc::get_mut(&mut h.deps)
        .expect("deps are not shared yet")
        .cfg
        .harness_max_concurrent = [("strands".to_owned(), cap)].into();
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query(
        "UPDATE agents SET spec = jsonb_set(spec, '{harness}', '{\"kind\":\"strands\",\"model\":\"m\"}') \
         WHERE name = 'recon'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let mut swarms = Vec::new();
    for i in 0..n {
        let swarm = h
            .swarms()
            .create(
                &h.owner(),
                &CreateSwarm {
                    org: h.org.clone(),
                    project: h.project.clone(),
                    budget_usd: Some(5.0),
                    member_turn_budget_usd: Some(1.0),
                    members: vec![h.member("auth", None, false)],
                    idempotency_key: format!("k-capped-{i}"),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let roles = serde_json::from_value(json!({
            "builder": {"agent": "recon", "operation": "say", "min": min}
        }))
        .unwrap();
        h.swarms()
            .put_roles(&h.owner(), &swarm.id, &roles)
            .await
            .expect("roles");
        swarms.push(swarm.id);
    }
    (h, swarms)
}

async fn all_builders(h: &SwarmHarness, swarms: &[SwarmId]) -> usize {
    let mut total = 0;
    for id in swarms {
        total += builders(&h.swarms().flat_view(&h.owner(), id).await.unwrap());
    }
    total
}

/// Ticks once and returns how many harness counts it read.
async fn counts_in_a_tick(h: &SwarmHarness) -> u64 {
    let before = h.deps.metrics.harness_load_counts_total.get();
    daimyo_engine::machine_host::tick(&h.deps)
        .await
        .expect("tick");
    h.deps.metrics.harness_load_counts_total.get() - before
}

// Regression: every pool of every pass counted the whole cluster's sessions,
// staffed pools included, which was three quarters of the database's work.
#[tokio::test]
async fn harness_counts_follow_recruiting_not_the_number_of_pools() {
    let (h, swarms) = capped_pools(2, 6, 1).await;
    // Six pools want a member in one pass and the cap admits two.
    let counts = counts_in_a_tick(&h).await;
    assert_eq!(
        all_builders(&h, &swarms).await,
        2,
        "the cap holds in a pass"
    );
    assert_eq!(counts, 3, "one per recruit, one that found the cap reached");
    // Four pools stay held back: they share what the pass saw.
    for _ in 0..3 {
        assert_eq!(counts_in_a_tick(&h).await, 1);
    }
    assert_eq!(all_builders(&h, &swarms).await, 2);

    // A member that leaves frees its slot for exactly one pool.
    let staffed = {
        let mut staffed = None;
        for id in &swarms {
            let v = h.swarms().flat_view(&h.owner(), id).await.unwrap();
            if builders(&v) == 1 {
                staffed = Some(id.clone());
                break;
            }
        }
        staffed.expect("a staffed swarm")
    };
    h.swarms()
        .remove_member(&h.owner(), &staffed, "builder-1")
        .await
        .expect("removed");
    assert_eq!(all_builders(&h, &swarms).await, 1);
    counts_in_a_tick(&h).await;
    assert_eq!(all_builders(&h, &swarms).await, 2);
}

#[tokio::test]
async fn a_pool_that_needs_no_member_reads_no_harness_count() {
    let (h, swarms) = capped_pools(4, 2, 1).await;
    counts_in_a_tick(&h).await;
    assert_eq!(all_builders(&h, &swarms).await, 2);
    for _ in 0..3 {
        assert_eq!(counts_in_a_tick(&h).await, 0);
    }
}

#[tokio::test]
async fn two_replicas_staff_one_pool_within_the_harness_cap() {
    let (h, swarms) = capped_pools(2, 1, 4).await;
    let (a, b) = tokio::join!(
        daimyo_engine::machine_host::tick(&h.deps),
        daimyo_engine::machine_host::tick(&h.deps)
    );
    a.expect("tick");
    b.expect("tick");
    for _ in 0..3 {
        counts_in_a_tick(&h).await;
    }
    assert_eq!(all_builders(&h, &swarms).await, 2);
}

#[tokio::test]
async fn an_unreadable_harness_count_recruits_nobody_until_it_reads() {
    let (h, swarms) = capped_pools(2, 1, 1).await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query("ALTER TABLE sessions RENAME COLUMN evict_requested_at TO evict_requested_at_gone")
        .execute(&mut conn)
        .await
        .unwrap();
    let before = h.deps.metrics.harness_load_counts_total.get();
    let _ = daimyo_engine::machine_host::tick(&h.deps).await;
    assert!(
        h.deps.metrics.harness_load_counts_total.get() > before,
        "the pass tried to count"
    );
    sqlx::query("ALTER TABLE sessions RENAME COLUMN evict_requested_at_gone TO evict_requested_at")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(all_builders(&h, &swarms).await, 0);
    counts_in_a_tick(&h).await;
    assert_eq!(all_builders(&h, &swarms).await, 1);
}

// `requestBoard.resultSchema` reaches the item like a workflow board
// request's: a `done` result must satisfy it; a schema that does not
// compile is refused when the machine is attached.
#[tokio::test]
async fn request_board_result_schema_gates_the_items_done_result() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let machine = |schema: serde_json::Value| -> daimyo_engine::swarm::machine::SwarmMachineSpec {
        serde_json::from_value(
            json!({"machine": {"initial": "planning", "states": {"planning": {
            "enter": [{"requestBoard": {"title": "report", "assignee": "recon",
                                        "resultSchema": schema, "bind": "report"}}],
            "on": []}}}}),
        )
        .unwrap()
    };
    let bad = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &machine(json!({"type": 7})))
        .await
        .unwrap_err();
    assert_eq!(bad.kind, ProblemKind::InvalidInput, "{bad:?}");
    let schema = json!({"type": "object", "required": ["url"]});
    h.swarms()
        .attach_machine(&h.owner(), &swarm.id, &machine(schema.clone()))
        .await
        .expect("attached");
    let v = until_swarm(&h, &swarm.id, "report requested", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data.get("report").is_some())
    })
    .await;
    let id: daimyo_types::ids::SwarmItemId = v.machine.unwrap().data["report"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let item = h
        .swarms()
        .get_item(&h.owner(), &swarm.id, &id)
        .await
        .unwrap();
    assert_eq!(item.result_schema, Some(schema));
    let done = |version, result| PatchSwarmItemReq {
        version,
        status: Some(SwarmItemStatus::Done),
        result: Some(Some(result)),
        ..Default::default()
    };
    let err = h
        .swarms()
        .patch_item(&h.owner(), &swarm.id, &id, &done(item.version, json!({})))
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::InvalidInput, "{err:?}");
    let settled = h
        .swarms()
        .patch_item(
            &h.owner(),
            &swarm.id,
            &id,
            &done(item.version, json!({"url": "https://x"})),
        )
        .await
        .expect("a conforming result settles");
    assert_eq!(settled.status, SwarmItemStatus::Done);
}

// INV-TRIG-1 on the host side: a swarm's machine subscribes to external
// triggers (endpoint or bootstrap), subscriptions are validated, explain
// reports whether a subscription takes an event, and an `external` item
// the trigger consumer delivered drives the machine.
#[tokio::test]
async fn swarm_machines_subscribe_to_external_triggers_and_explain_them() {
    let h = SwarmHarness::new().await;
    let swarm = h
        .swarms()
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                idempotency_key: "k-trig".into(),
                bootstrap: serde_json::from_value(json!({
                    "machine": {
                        "machine": {"initial": "idle", "data": {"initial": {"repos": "['daimyo']"}},
                            "states": {
                            "idle": {"on": [{"event": {"kind": "external", "name": "pushes"},
                                             "to": "heard",
                                             "assign": {"repo": "event.payload.event.data.repo"}}]},
                            "heard": {"on": []}}}
                    },
                    "triggers": {"pushes": {
                        "subject": format!("daimyo.{}.ext.github.>", h.org),
                        "filter": "event.data.repo in data.repos"}}
                }))
                .unwrap(),
                ..Default::default()
            },
        )
        .await
        .expect("bootstrapped with a trigger");
    let trigger = |subject: String, filter: Option<&str>| {
        daimyo_engine::machine_host::triggers::TriggerSubscription {
            subject: Some(subject),
            source: None,
            filter: filter.map(str::to_owned),
            policy: None,
            expires_at: None,
        }
    };
    // Validation: another org's subjects, bad CEL.
    for bad in [
        trigger("daimyo.other.ext.github.>".into(), None),
        trigger(format!("daimyo.{}.ext.x", h.org), Some("event.(")),
    ] {
        let err = h
            .swarms()
            .put_trigger(&h.owner(), &swarm.id, "bad", &bad)
            .await
            .unwrap_err();
        assert_eq!(err.kind, ProblemKind::InvalidInput, "{err:?}");
    }
    h.swarms()
        .put_trigger(
            &h.owner(),
            &swarm.id,
            "deploys",
            &trigger(format!("daimyo.{}.ext.cd", h.org), None),
        )
        .await
        .expect("a second subscription");
    h.swarms()
        .delete_trigger(&h.owner(), &swarm.id, "deploys")
        .await
        .expect("deleted");
    assert_eq!(
        h.swarms()
            .delete_trigger(&h.owner(), &swarm.id, "deploys")
            .await
            .unwrap_err()
            .kind,
        ProblemKind::NotFound
    );

    // Explain: a filtered-out event never reaches the inbox; a match wakes.
    let probe = |repo: &str| daimyo_engine::machine_host::DeliverItem {
        kind: "external".into(),
        name: Some("pushes".into()),
        input: json!({"subject": format!("daimyo.{}.ext.github.push", h.org),
                      "event": {"id": "e1", "data": {"repo": repo}}}),
        idempotency_key: String::new(),
    };
    let report = h
        .swarms()
        .explain_machine(&h.owner(), &swarm.id, Some(&probe("elsewhere")))
        .await
        .unwrap();
    assert_eq!(report["subscription"]["matches"], false, "{report}");
    assert_eq!(report["probe"]["status"], "not_delivered", "{report}");
    let report = h
        .swarms()
        .explain_machine(&h.owner(), &swarm.id, Some(&probe("daimyo")))
        .await
        .unwrap();
    assert_eq!(report["subscription"]["matches"], true, "{report}");
    assert_eq!(report["wakes"], true, "{report}");
    assert_eq!(report["finalState"], "heard", "{report}");

    // What the consumer delivers drives the machine.
    let instance = h
        .swarms()
        .machine(&h.owner(), &swarm.id)
        .await
        .unwrap()
        .instance_id;
    {
        let mut tx = h.deps.store.engine_tx().await.unwrap();
        daimyo_store::machines::deliver(
            &mut tx,
            &instance,
            h.org.as_str(),
            &daimyo_store::machines::NewItem {
                id: ulid::Ulid::generate().to_string(),
                kind: "external".into(),
                name: Some("pushes".into()),
                payload: daimyo_machine::triggers::payload(
                    "pushes",
                    "daimyo.x.ext.github.push",
                    &json!({"id": "e1", "data": {"repo": "daimyo"}}),
                ),
                author_kind: "service".into(),
                trust: "external".into(),
                sender: Some("trigger:x".into()),
                hop: 0,
                dedupe_key: Some(daimyo_machine::triggers::dedupe_key("pushes", "e1")),
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    let v = until_swarm(&h, &swarm.id, "the machine hears the push", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "heard")
    })
    .await;
    assert_eq!(v.machine.unwrap().data["repo"], "daimyo");
}

/// The machine's inbox items of one kind/name, by dedupe key.
async fn inbox_items(
    h: &SwarmHarness,
    instance: &str,
    name: &str,
) -> Vec<(Option<String>, serde_json::Value)> {
    let mut conn = h.deps.store.engine_conn().await.unwrap();
    sqlx::query_as(
        "SELECT dedupe_key, payload FROM machine_inbox WHERE instance_id = $1 AND name = $2 ORDER BY seq",
    )
    .bind(instance)
    .bind(name)
    .fetch_all(&mut *conn)
    .await
    .unwrap()
}

// INV-BOARD-10/11: `requestBoardMany` creates a keyed DAG in one go and a
// repeat creates nothing twice; a group's barrier is announced once, as
// `board/group_settled`, when every item is done (or at its first failure),
// and `board.groups` shows the same in scope.
#[tokio::test]
async fn request_board_many_fans_out_a_dag_and_announces_each_group_once() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let fanout = "data.repos.map(r, {'key': 'scan:' + r, 'title': 'scan ' + r, 'assignee': 'recon'}) \
                  + [{'key': 'report', 'title': 'report', 'assignee': 'recon', 'group': 'report', \
                      'blockedBy': data.repos.map(r, 'scan:' + r)}]";
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {"initial": "planning", "data": {"initial": {"repos": "['a', 'b', 'c']"}},
        "states": {
            "planning": {
                "enter": [{"requestBoardMany": {"items": fanout, "group": "scans", "bind": "ids"}}],
                "on": [{"event": {"kind": "board", "name": "group_settled"},
                        "when": "event.payload.group == 'scans'",
                        "to": "scanned",
                        "assign": {"outcome": "event.payload.outcome", "doneCount": "event.payload.done",
                                   "inScope": "board.groups.scans.settled"}}]},
            "scanned": {
                // The same fan-out again: every key exists, nothing is created.
                "enter": [{"requestBoardMany": {"items": fanout, "group": "scans", "bind": "again"}}],
                "on": []}}}
    }))
    .unwrap();
    h.swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .expect("attached");
    let v = until_swarm(&h, &swarm.id, "fanned out", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data.get("ids").is_some())
    })
    .await;
    let ids = v.machine.unwrap().data["ids"].clone();
    assert_eq!(ids.as_object().unwrap().len(), 4, "{ids}");
    let items = h
        .swarms()
        .list_items(&h.owner(), &swarm.id, None, None)
        .await
        .unwrap();
    assert_eq!(items.len(), 4);
    let by_key = |k: &str| {
        items
            .iter()
            .find(|i| i.key.as_deref() == Some(k))
            .unwrap()
            .clone()
    };
    let report = by_key("report");
    assert_eq!(report.status, SwarmItemStatus::Blocked);
    assert_eq!(report.group.as_deref(), Some("report"));
    let mut waits: Vec<String> = report.blocked_by.iter().map(ToString::to_string).collect();
    waits.sort();
    let mut scans: Vec<String> = ["scan:a", "scan:b", "scan:c"]
        .iter()
        .map(|k| ids[*k].as_str().unwrap().to_owned())
        .collect();
    scans.sort();
    assert_eq!(waits, scans, "report waits on the scans by key");
    assert_eq!(by_key("scan:a").group.as_deref(), Some("scans"));

    // A second item under a taken key is refused.
    let dup = h
        .swarms()
        .create_item(
            &h.owner(),
            &swarm.id,
            &CreateSwarmItem {
                title: "again".into(),
                key: Some("scan:a".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(dup.kind, ProblemKind::Conflict, "{dup:?}");

    let settle = |key: &'static str, status: SwarmItemStatus| {
        let h = &h;
        let swarm = &swarm;
        let by_key = &by_key;
        async move {
            let id = by_key(key).id;
            let current = h
                .swarms()
                .get_item(&h.owner(), &swarm.id, &id)
                .await
                .unwrap();
            h.swarms()
                .patch_item(
                    &h.owner(),
                    &swarm.id,
                    &id,
                    &PatchSwarmItemReq {
                        version: current.version,
                        status: Some(status),
                        result: Some(Some(json!({"ok": key}))),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
    };
    let instance = h
        .swarms()
        .machine(&h.owner(), &swarm.id)
        .await
        .unwrap()
        .instance_id;
    settle("scan:a", SwarmItemStatus::Done).await;
    settle("scan:b", SwarmItemStatus::Done).await;
    assert!(
        inbox_items(&h, &instance, "group_settled").await.is_empty(),
        "two of three"
    );
    settle("scan:c", SwarmItemStatus::Done).await;
    let v = until_swarm(&h, &swarm.id, "the scans settle", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data.get("again").is_some())
    })
    .await;
    let m = v.machine.unwrap();
    assert_eq!(m.state, "scanned");
    assert_eq!(m.data["outcome"], "done");
    assert_eq!(m.data["doneCount"], 3);
    assert_eq!(
        m.data["inScope"], true,
        "board.groups agrees with the barrier"
    );
    assert_eq!(
        m.data["again"], ids,
        "a repeated fan-out returns the same items"
    );
    assert_eq!(
        h.swarms()
            .list_items(&h.owner(), &swarm.id, None, None)
            .await
            .unwrap()
            .len(),
        4,
        "and creates none"
    );
    assert_eq!(
        h.swarms()
            .get_item(&h.owner(), &swarm.id, &report.id)
            .await
            .unwrap()
            .status,
        SwarmItemStatus::Open,
        "the scans unblock the report"
    );

    // A failure settles its group at once; each group is announced once.
    settle("report", SwarmItemStatus::Failed).await;
    let announced = inbox_items(&h, &instance, "group_settled").await;
    assert_eq!(announced.len(), 2, "{announced:?}");
    assert_eq!(announced[0].0.as_deref(), Some("board-group:scans"));
    assert_eq!(announced[0].1["total"], 3);
    assert_eq!(announced[1].0.as_deref(), Some("board-group:report"));
    assert_eq!(announced[1].1["outcome"], "failed");
}

/// Records machine calls; fails the first `fail` of them.
struct FakeCalls {
    fail: std::sync::atomic::AtomicUsize,
    seen: std::sync::Mutex<Vec<(Vec<String>, serde_json::Value)>>,
}

#[async_trait::async_trait]
impl daimyo_engine::machine_host::calls::CallExecutor for FakeCalls {
    fn authorize_operation(
        &self,
        _: &GrantSpec,
        _: &str,
    ) -> Result<(), daimyo_types::machine::CallFailure> {
        Ok(())
    }
    async fn call(
        &self,
        _caller: &daimyo_engine::machine_host::calls::CallCaller,
        grants: &[GrantSpec],
        request: &serde_json::Value,
        _timeout: Duration,
    ) -> Result<serde_json::Value, daimyo_types::machine::CallFailure> {
        self.seen.lock().unwrap().push((
            grants.iter().map(|g| g.name.clone()).collect(),
            request.clone(),
        ));
        let left = self.fail.load(std::sync::atomic::Ordering::SeqCst);
        if left > 0 {
            self.fail
                .store(left - 1, std::sync::atomic::Ordering::SeqCst);
            return Err(daimyo_types::machine::CallFailure::Ambiguous(
                "upstream returned status 503".into(),
            ));
        }
        Ok(json!({"answer": 42, "path": request["path"]}))
    }
}

/// Gives `agent` an http grant `api` and an mcp grant `tools`.
async fn give_call_grants(h: &SwarmHarness, agent: &str) {
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query(
        "UPDATE agents SET spec = jsonb_set(spec, '{grants}', $3) WHERE org_id = $1 AND name = $2",
    )
    .bind(h.org.as_str())
    .bind(agent)
    .bind(json!([
        {"name": "api", "http": {"baseUrl": "https://api.example", "pathPrefixes": ["/v1"]}},
        {"name": "tools", "mcp": {"url": "https://mcp.example/mcp"}},
        {"name": "models", "model": {"models": ["claude-sonnet"]}}
    ]))
    .execute(&mut conn)
    .await
    .unwrap();
}

/// Makes the next attempt of every pending call due now.
async fn calls_due_now(h: &SwarmHarness) {
    let mut conn = h.deps.store.engine_conn().await.unwrap();
    sqlx::query("UPDATE machine_effects SET not_before = NULL WHERE effect->>'effect' = 'call'")
        .execute(&mut *conn)
        .await
        .unwrap();
}

// INV-CALL-1: a swarm machine's `call` is decided purely, made out of band
// with the grants of its `grantsFrom` agent narrowed to the state's
// capabilities, retried with one idempotency key, and ends as one
// `callEnded`; a machine that stopped meanwhile discards it unmade.
#[tokio::test]
async fn a_machine_call_runs_out_of_band_retries_and_ends_once() {
    let mut h = SwarmHarness::new().await;
    give_call_grants(&h, "recon").await;
    let machine = |grants_from: Option<&str>| -> daimyo_engine::swarm::machine::SwarmMachineSpec {
        let mut spec = json!({"machine": {"initial": "calling",
            "data": {"initial": {"repo": "'daimyo'"}},
            "states": {
            "calling": {
                "capabilities": {"grants": ["api"]},
                "enter": [{"call": {"name": "lookup", "grant": "api", "method": "POST", "idempotent": true,
                                    "path": "'/v1/repos/' + data.repo", "body": "{'q': data.repo}",
                                    "retries": 1}}],
                "on": [{"event": {"kind": "callEnded", "name": "lookup"}, "to": "called",
                        "assign": {"ok": "event.payload.ok", "answer": "event.payload.result.answer"}}]},
            "called": {"on": []}}}});
        if let Some(agent) = grants_from {
            spec["grantsFrom"] = json!(agent);
        }
        serde_json::from_value(spec).unwrap()
    };
    let swarm = board_swarm(&h, false).await;
    let err = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &machine(None))
        .await
        .unwrap_err();
    assert_eq!(
        err.kind,
        ProblemKind::InvalidInput,
        "a call needs grantsFrom: {err:?}"
    );
    let err = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &machine(Some("nobody")))
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::NotFound, "{err:?}");
    let mut outside = machine(Some("recon"));
    outside
        .machine
        .states
        .get_mut("calling")
        .unwrap()
        .capabilities = Some(serde_json::from_value(json!({"grants": ["tools"]})).unwrap());
    let err = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &outside)
        .await
        .unwrap_err();
    assert_eq!(
        err.kind,
        ProblemKind::InvalidInput,
        "outside the state's grants: {err:?}"
    );
    h.swarms()
        .attach_machine(&h.owner(), &swarm.id, &machine(Some("recon")))
        .await
        .expect("attached");
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();

    // Leave one of the ten engine connections free. Dispatch must return it
    // before both the host check and the per-operation grant checks.
    struct CheckPool(Store);
    #[async_trait::async_trait]
    impl AuthzSource for CheckPool {
        async fn authorizer(
            &self,
            org: &OrgName,
        ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
            let _other =
                tokio::time::timeout(std::time::Duration::from_secs(2), self.0.engine_conn())
                    .await
                    .expect("an unrelated turn can still use the engine pool during authorization")
                    .unwrap();
            BaselineAuthz.authorizer(org).await
        }
    }
    let mut busy = Vec::new();
    for _ in 0..9 {
        busy.push(h.deps.store.engine_conn().await.unwrap());
    }
    let probe = Arc::new(CheckPool(h.deps.store.share()));
    Arc::get_mut(&mut h.deps).unwrap().authz = probe;
    let fake = FakeCalls {
        fail: 1.into(),
        seen: Default::default(),
    };
    assert!(
        daimyo_engine::machine_host::calls::tick(&h.deps, &fake)
            .await
            .unwrap()
    );
    Arc::get_mut(&mut h.deps).unwrap().authz = Arc::new(BaselineAuthz);
    drop(busy);
    // The failed attempt backs off: nothing is due yet.
    assert!(
        !daimyo_engine::machine_host::calls::tick(&h.deps, &fake)
            .await
            .unwrap()
    );
    calls_due_now(&h).await;
    assert!(
        daimyo_engine::machine_host::calls::tick(&h.deps, &fake)
            .await
            .unwrap()
    );
    calls_due_now(&h).await;
    assert!(
        !daimyo_engine::machine_host::calls::tick(&h.deps, &fake)
            .await
            .unwrap(),
        "settled once"
    );
    let v = until_swarm(&h, &swarm.id, "the call ends", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "called")
    })
    .await;
    let m = v.machine.unwrap();
    assert_eq!(m.data["ok"], true);
    assert_eq!(m.data["answer"], 42);
    let seen = fake.seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 2, "one failure, one retry");
    assert_eq!(
        seen[0].0,
        ["api"],
        "the state's capabilities narrow the agent's grants"
    );
    assert_eq!(seen[0].1["path"], "/v1/repos/daimyo");
    assert_eq!(seen[0].1["body"], json!({"q": "daimyo"}));
    let key = seen[0].1["headers"]["Idempotency-Key"].clone();
    assert!(
        key.as_str().is_some_and(|k| k.starts_with(&m.instance_id)),
        "{key}"
    );
    assert_eq!(
        seen[1].1["headers"]["Idempotency-Key"], key,
        "one key for every attempt"
    );
    let ended = inbox_items(&h, &m.instance_id, "lookup").await;
    assert_eq!(ended.len(), 1);
    assert_eq!(ended[0].1["attempts"], 2);

    // A machine that stops with a call outstanding never makes it.
    let other = h
        .swarms()
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                idempotency_key: "k-late-call".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    h.swarms()
        .attach_machine(&h.owner(), &other.id, &machine(Some("recon")))
        .await
        .unwrap();
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let instance = h
        .swarms()
        .machine(&h.owner(), &other.id)
        .await
        .unwrap()
        .instance_id;
    h.swarms().close(&h.owner(), &other.id).await.unwrap();
    let late = FakeCalls {
        fail: 0.into(),
        seen: Default::default(),
    };
    daimyo_engine::machine_host::calls::tick(&h.deps, &late)
        .await
        .unwrap();
    assert!(late.seen.lock().unwrap().is_empty(), "the call is not made");
    assert!(
        inbox_items(&h, &instance, "lookup").await.is_empty(),
        "nothing is delivered"
    );
}

#[tokio::test]
async fn role_assignee_via_api_delivers_input_and_re_recruits_after_retire() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let roles = serde_json::from_value(json!({
        "builder": {"agent": "recon", "operation": "say", "min": 0, "max": 2, "scaleOn": "board"}
    }))
    .unwrap();
    h.swarms()
        .put_roles(&h.owner(), &swarm.id, &roles)
        .await
        .expect("roles");

    let first = h
        .swarms()
        .create_item(
            &h.owner(),
            &swarm.id,
            &daimyo_engine::swarm::CreateSwarmItem {
                title: "shard A".into(),
                description: String::new(),
                assignee: Some("role:builder".into()),
                input: Some(json!({"shard": "A", "targets": ["https://a.example"]})),
                ..Default::default()
            },
        )
        .await
        .expect("created role item");
    assert_eq!(first.assignee, None);
    assert_eq!(first.metadata["role"], json!("builder"));

    let v = until_swarm(&h, &swarm.id, "first shard dispatched to builder-1", |v| {
        assignee_of(v, first.id.as_str()).as_deref() == Some("builder-1")
    })
    .await;
    let sid = v
        .members
        .iter()
        .find(|m| m.alias == "builder-1")
        .unwrap()
        .session_id
        .clone();

    // The wake delivery includes structured `input` even when `description` was empty.
    let mut conn = h.deps.store.engine_conn().await.unwrap();
    let (summary, payload): (String, serde_json::Value) = sqlx::query_as(
        "SELECT summary, result FROM session_jobs WHERE session_id = $1 ORDER BY created_at DESC LIMIT 1",
    )
    .bind(&sid)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    drop(conn);
    assert!(summary.contains("\"shard\":\"A\""), "summary: {summary}");
    assert_eq!(
        payload["input"],
        json!({"shard": "A", "targets": ["https://a.example"]})
    );

    // Finish item 1 and retire builder-1 (simulating idleRetire).
    let item1 = h
        .swarms()
        .get_item(&h.owner(), &swarm.id, &first.id)
        .await
        .unwrap();
    h.swarms()
        .patch_item(
            &h.owner(),
            &swarm.id,
            &first.id,
            &daimyo_engine::swarm::PatchSwarmItemReq {
                version: item1.version,
                status: Some(daimyo_types::swarm::SwarmItemStatus::Done),
                result: Some(Some(json!({"ok": true}))),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    h.swarms()
        .remove_member(&h.owner(), &swarm.id, "builder-1")
        .await
        .unwrap();

    // A second role item must cleanly re-recruit `builder-1` (not replay the closed session).
    let second = h
        .swarms()
        .create_item(
            &h.owner(),
            &swarm.id,
            &daimyo_engine::swarm::CreateSwarmItem {
                title: "shard B".into(),
                description: String::new(),
                assignee: Some("role:builder".into()),
                input: Some(json!({"shard": "B"})),
                ..Default::default()
            },
        )
        .await
        .expect("created second role item");
    let v2 = until_swarm(
        &h,
        &swarm.id,
        "second shard dispatched to re-recruited builder-1",
        |v| assignee_of(v, second.id.as_str()).as_deref() == Some("builder-1"),
    )
    .await;
    let sid2 = v2
        .members
        .iter()
        .find(|m| m.alias == "builder-1")
        .unwrap()
        .session_id
        .clone();
    assert_ne!(sid2, sid, "retired pool alias must get a fresh session");
}

/// Starts no task: the approval service never starts one.
struct NoTasks(Arc<EngineDeps>);

#[async_trait::async_trait]
impl daimyo_workflow::TaskLauncher for NoTasks {
    async fn authorize_workflow_lease(
        &self,
        principal: &Principal,
        project: &ProjectName,
        workflow: &str,
    ) -> Result<(), daimyo_types::problem::Problem> {
        assert_eq!(principal.sub(), "service:metatron");
        assert_eq!(project.as_str(), PROJECT);
        assert_eq!(workflow, "deploy");
        Ok(())
    }
    async fn authorize_board(
        &self,
        principal: &Principal,
        id: &SwarmId,
        write: bool,
    ) -> Result<(), daimyo_types::problem::Problem> {
        Swarms::new(self.0.clone())
            .authorize_board(principal, id, write)
            .await
    }

    async fn create_owned_swarm(
        &self,
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        principal: &Principal,
        owner: &str,
        policy: daimyo_types::crd::ClosePolicy,
        req: daimyo_workflow::StartSwarmStepRequest,
        bootstrap: Value,
    ) -> Result<SwarmId, daimyo_types::problem::Problem> {
        Swarms::new(self.0.clone())
            .create_owned_in(conn, principal, owner, policy, req, bootstrap)
            .await
    }
    async fn close_owned_swarms(&self, run: &str) -> Result<(), daimyo_types::problem::Problem> {
        daimyo_engine::swarm::close_owned(&self.0, Some(run))
            .await
            .map(drop)
    }

    async fn start_task(
        &self,
        _principal: &Principal,
        _req: daimyo_workflow::CreateTaskRequest,
    ) -> Result<daimyo_workflow::TaskRef, daimyo_types::problem::Problem> {
        Err(daimyo_types::problem::Problem::new(
            ProblemKind::Unavailable,
        ))
    }

    async fn task_state(
        &self,
        _task: &daimyo_types::ids::TaskId,
    ) -> Result<daimyo_workflow::TaskSnapshot, daimyo_types::problem::Problem> {
        Err(daimyo_types::problem::Problem::new(
            ProblemKind::Unavailable,
        ))
    }

    async fn cancel_task(
        &self,
        _principal: &Principal,
        _task: &daimyo_types::ids::TaskId,
    ) -> Result<(), daimyo_types::problem::Problem> {
        Err(daimyo_types::problem::Problem::new(
            ProblemKind::Unavailable,
        ))
    }
}

/// The baseline plus an org permit to resolve approvals: Cedar's
/// `baseline-approval-assignee` still confines an assigned one to its
/// assignees.
struct ResolvingAuthz;

#[async_trait::async_trait]
impl daimyo_workflow::AuthzSource for ResolvingAuthz {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
        Ok(Arc::new(
            Authorizer::new(&[(
                "org-approval-resolve".to_owned(),
                r#"permit(principal, action == Action::"approval::resolve", resource is Approval);"#
                    .to_owned(),
            )])
            .expect("policies validate"),
        ))
    }
}

/// The approval service the API and the MCP `approval_resolve` tool call.
fn approvals_service(h: &SwarmHarness) -> daimyo_workflow::Approvals {
    daimyo_workflow::Approvals::new(
        Arc::new(daimyo_workflow::WorkflowDeps {
            store: h.deps.store.share(),
            tasks: Arc::new(NoTasks(h.deps.clone())),
            replica_id: "test".to_owned(),
            secrets: Arc::new(StaticSecrets::new()),
            http: daimyo_workflow::default_call_http_client(),
            task_issuer: None,
        }),
        Arc::new(ResolvingAuthz),
    )
}

fn person(id: &str) -> Principal {
    Principal::User {
        org: OrgName::new(ORG).unwrap(),
        id: id.to_owned(),
        groups: Vec::new(),
    }
}

/// A swarm whose machine asks `request` on entry and moves on its end.
async fn approval_swarm(
    h: &SwarmHarness,
    key: &str,
    approvers: Vec<String>,
    request: serde_json::Value,
) -> (SwarmId, String) {
    let swarm = h
        .swarms()
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                approvers,
                idempotency_key: format!("k-approval-{key}"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {"initial": "asking", "states": {
            "asking": {
                "enter": [{"requestApproval": request}],
                "on": [
                    {"event": {"kind": "signal", "name": "withdraw"},
                     "actions": [{"withdrawApproval":{"key":"='de' + 'ploy'"}}]},
                    {"event": {"kind": "approvalResolved", "name": "deploy",
                               "filter": "event.payload.state == 'resolved'"},
                     "assign": {"decision": "event.payload.decision",
                                "reason": "event.payload.values.reason",
                                "by": "event.payload.resolvedBy",
                                "author": "event.authorKind"},
                     "to": "decided"},
                    {"event": {"kind": "approvalResolved", "name": "deploy"},
                     "assign": {"ended": "event.payload.state"}, "to": "lapsed"}
                ]},
            "decided": {"on": []},
            "lapsed": {"on": [
                {"event": {"kind": "signal", "name": "askAgain"}, "to": "asking"}]}}}}))
    .unwrap();
    h.swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .expect("attached");
    let instance = h
        .swarms()
        .machine(&h.owner(), &swarm.id)
        .await
        .unwrap()
        .instance_id;
    (swarm.id, instance)
}

/// The machine approvals an instance opened: `(id, state, assignees, swarm)`.
async fn machine_approvals(
    h: &SwarmHarness,
    instance: &str,
) -> Vec<(String, String, Vec<String>, Option<String>)> {
    let mut conn = h.deps.store.engine_conn().await.unwrap();
    sqlx::query_as(
        "SELECT id, state, assignees, swarm_id FROM approvals \
         WHERE kind = 'machine' AND machine_instance_id = $1 ORDER BY id",
    )
    .bind(instance)
    .fetch_all(&mut *conn)
    .await
    .unwrap()
}

async fn until_opened(h: &SwarmHarness, instance: &str) -> String {
    for _ in 0..80 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
        if let Some((id, ..)) = machine_approvals(h, instance).await.into_iter().next() {
            return id;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the machine never opened its approval");
}

async fn audit_actions(h: &SwarmHarness, approval: &str) -> Vec<String> {
    let mut conn = h.deps.store.engine_conn().await.unwrap();
    sqlx::query_scalar(
        "SELECT action || ':' || decision FROM audit WHERE detail->>'approvalId' = $1 \
         OR resource LIKE '%/approvals/' || $1 ORDER BY id",
    )
    .bind(approval)
    .fetch_all(&mut *conn)
    .await
    .unwrap()
}

// A refused resolution leaves the approval as it was, for whoever corrects it
// right away too: its lock is gone before its answer is out.
#[tokio::test]
async fn a_refused_resolution_can_be_corrected_at_once() {
    let h = SwarmHarness::new().await;
    let (_, instance) = approval_swarm(
        &h,
        "deploy",
        Vec::new(),
        json!({"key": "deploy", "title": "Deploy?", "assignees": ["user:alice"]}),
    )
    .await;
    let id = until_opened(&h, &instance).await;
    let service = approvals_service(&h);
    let resolution = |decision: &str| daimyo_workflow::Resolution {
        decision: decision.into(),
        values: json!({}),
    };
    for n in 0..100 {
        for (who, decision, refusal) in [
            ("mallory", "approve", ProblemKind::PolicyDenied),
            ("alice", "ship", ProblemKind::InvalidInput),
        ] {
            let err = service
                .resolve(&person(who), &id, resolution(decision))
                .await
                .unwrap_err();
            assert_eq!(err.kind, refusal, "attempt {n} of {who}: {err:?}");
        }
    }
    let view = service
        .resolve(&person("alice"), &id, resolution("approve"))
        .await
        .expect("resolved");
    assert_eq!(view.state, "resolved");
}

// INV-APPROVAL-1: a machine's `requestApproval` opens one row in the shared
// approvals table (its org, project and swarm; replaying the effect opens
// nothing twice); the ordinary resolve path decides it under Cedar, its
// decisions and its form; and its end reaches the machine exactly once as
// `approvalResolved`, with the resolver's verified provenance.
#[tokio::test]
async fn a_machine_approval_is_opened_once_resolved_by_its_assignee_and_heard_once() {
    let h = SwarmHarness::new().await;
    let (swarm, instance) = approval_swarm(
        &h,
        "deploy",
        Vec::new(),
        json!({"key": "deploy", "title": "Deploy?", "message": "'ship ' + 'it'",
               "assignees": ["user:alice"], "bind": "approval",
               "form": {"type": "object", "required": ["reason"],
                        "properties": {"reason": {"type": "string"}}}}),
    )
    .await;
    let id = until_opened(&h, &instance).await;
    let rows = machine_approvals(&h, &instance).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, "open");
    assert_eq!(rows[0].2, ["user:alice"]);
    assert_eq!(
        rows[0].3.as_deref(),
        Some(swarm.as_str()),
        "listed with its swarm"
    );
    let mut conn = h.deps.store.engine_conn().await.unwrap();
    let row = daimyo_store::approvals::get(&mut conn, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.kind, daimyo_store::approvals::ApprovalKind::Machine);
    assert_eq!((row.org_id.as_str(), row.project.as_str()), (ORG, PROJECT));
    assert_eq!(row.title, "Deploy?");
    assert_eq!(row.description.as_deref(), Some("ship it"));
    assert_eq!(row.decisions, ["approve", "deny"]);
    // The effect applies again (a replay after a crash): nothing new opens.
    sqlx::query(
        "UPDATE machine_effects SET status = 'pending' \
         WHERE instance_id = $1 AND effect->>'effect' = 'requestApproval'",
    )
    .bind(&instance)
    .execute(&mut *conn)
    .await
    .unwrap();
    drop(conn);
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    assert_eq!(
        machine_approvals(&h, &instance).await.len(),
        1,
        "opened once"
    );
    let v = until_swarm(&h, &swarm, "the id is bound", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data["approval"] == json!(id))
    })
    .await;
    assert_eq!(v.machine.unwrap().state, "asking");

    let service = approvals_service(&h);
    let resolution = |values: serde_json::Value| daimyo_workflow::Resolution {
        decision: "approve".into(),
        values,
    };
    let err = service
        .resolve(
            &person("mallory"),
            &id,
            resolution(json!({"reason": "mine"})),
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.kind,
        ProblemKind::PolicyDenied,
        "not an assignee: {err:?}"
    );
    let err = service
        .resolve(&person("alice"), &id, resolution(json!({})))
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::InvalidInput, "the form: {err:?}");
    let err = service
        .resolve(
            &person("alice"),
            &id,
            daimyo_workflow::Resolution {
                decision: "ship".into(),
                values: json!({"reason": "x"}),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.kind,
        ProblemKind::InvalidInput,
        "the decisions: {err:?}"
    );
    let view = service
        .resolve(
            &person("alice"),
            &id,
            resolution(json!({"reason": "green"})),
        )
        .await
        .expect("resolved");
    assert_eq!(view.kind, "machine");
    assert_eq!(view.state, "resolved");
    let err = service
        .resolve(
            &person("alice"),
            &id,
            resolution(json!({"reason": "again"})),
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::Conflict, "resolved once: {err:?}");

    let v = until_swarm(&h, &swarm, "the machine hears the decision", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "decided")
    })
    .await;
    let m = v.machine.unwrap();
    assert_eq!(m.data["decision"], "approve");
    assert_eq!(m.data["reason"], "green");
    assert_eq!(m.data["by"], "user:alice");
    assert_eq!(
        m.data["author"], "user",
        "the resolver's verified provenance"
    );
    for _ in 0..3 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    }
    let heard = inbox_items(&h, &instance, "deploy").await;
    assert_eq!(heard.len(), 1, "heard exactly once: {heard:?}");
    assert_eq!(
        heard[0].0.as_deref(),
        Some(format!("approval:{id}").as_str())
    );
    assert_eq!(heard[0].1["approvalId"], json!(id));
    assert_eq!(heard[0].1["key"], "deploy");
    assert_eq!(heard[0].1["state"], "resolved");
    assert!(
        audit_actions(&h, &id)
            .await
            .iter()
            .any(|a| a == "approval::resolve:allow"),
        "one audit trail"
    );
}

async fn withdrawal_result(h: &SwarmHarness, instance: &str) -> serde_json::Value {
    let mut conn = h.deps.store.engine_conn().await.unwrap();
    sqlx::query_scalar(
        "SELECT result FROM machine_effects WHERE instance_id=$1
        AND effect->>'effect'='withdrawApproval' AND status='applied'",
    )
    .bind(instance)
    .fetch_one(&mut *conn)
    .await
    .unwrap()
}

// A withdrawal ends a single open question. A late click cannot grant
// authority and a replay cannot end a later reuse of the same key.
#[tokio::test]
async fn machine_approval_withdrawal_is_scoped_and_replay_safe() {
    let h = SwarmHarness::new().await;
    let ask = json!({"key":"deploy","title":"Deploy?","assignees":["user:alice"]});
    let (swarm, instance) = approval_swarm(&h, "withdraw", vec![], ask.clone()).await;
    let id = until_opened(&h, &instance).await;
    let (_, other) = approval_swarm(&h, "other", vec![], ask).await;
    until_opened(&h, &other).await;
    signal_swarm(&h, &swarm, "withdraw").await;
    let v = until_swarm(&h, &swarm, "the withdrawal is heard", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "lapsed")
    })
    .await;
    assert_eq!(v.machine.unwrap().data["ended"], "canceled");
    assert_eq!(machine_approvals(&h, &instance).await[0].1, "canceled");
    assert_eq!(machine_approvals(&h, &other).await[0].1, "open");
    let err = approvals_service(&h)
        .resolve(
            &person("alice"),
            &id,
            daimyo_workflow::Resolution {
                decision: "approve".into(),
                values: json!({}),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::Conflict);

    signal_swarm(&h, &swarm, "askAgain").await;
    for _ in 0..20 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
        if machine_approvals(&h, &instance).await.len() == 2 {
            break;
        }
    }
    assert_eq!(machine_approvals(&h, &instance).await.len(), 2);
    let mut conn = h.deps.store.engine_conn().await.unwrap();
    let replay = sqlx::query("UPDATE machine_effects SET status='pending' WHERE instance_id=$1 AND effect->>'effect'='withdrawApproval'")
        .bind(&instance).execute(&mut *conn).await.unwrap();
    assert_eq!(replay.rows_affected(), 1);
    drop(conn);
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let rows = machine_approvals(&h, &instance).await;
    assert!(rows.iter().any(|r| r.0 != id && r.1 == "open"));
    assert_eq!(
        withdrawal_result(&h, &instance).await["reason"],
        "newer_request"
    );
    let heard = inbox_items(&h, &instance, "deploy").await;
    assert_eq!(heard.len(), 1);
    assert_eq!(heard[0].1["approvalId"], json!(id));
    assert_eq!(heard[0].1["state"], "canceled");
    assert!(heard[0].1["decision"].is_null());
    assert_eq!(
        audit_actions(&h, &id)
            .await
            .iter()
            .filter(|a| a.starts_with("approval::cancel:"))
            .count(),
        1
    );
}

// Another worker picked up the request first but has not opened it yet.
// The withdrawal must survive this ordering instead of reporting success.
#[tokio::test]
async fn machine_approval_withdrawal_waits_for_the_request_to_open() {
    let h = SwarmHarness::new().await;
    let (swarm, instance) = approval_swarm(
        &h,
        "ordering",
        vec![],
        json!({
            "key":"deploy","title":"Deploy?","assignees":["user:alice"]
        }),
    )
    .await;
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    let _: i64 = sqlx::query_scalar(
        "SELECT id FROM machine_effects WHERE instance_id=$1
        AND effect->>'effect'='requestApproval' AND status='pending' FOR UPDATE",
    )
    .bind(&instance)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    signal_swarm(&h, &swarm, "withdraw").await;
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let attempt: i32 = sqlx::query_scalar(
        "SELECT attempts FROM machine_effects WHERE instance_id=$1
        AND effect->>'effect'='withdrawApproval' AND status='pending'",
    )
    .bind(&instance)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(attempt, 1);
    assert!(machine_approvals(&h, &instance).await.is_empty());
    tx.rollback().await.unwrap();
    until_swarm(&h, &swarm, "the request opens and is withdrawn", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "lapsed")
    })
    .await;
    assert_eq!(withdrawal_result(&h, &instance).await["withdrawn"], true);
    assert_eq!(machine_approvals(&h, &instance).await[0].1, "canceled");
    assert_eq!(inbox_items(&h, &instance, "deploy").await.len(), 1);
}

#[tokio::test]
async fn machine_approval_withdrawal_does_not_override_an_owner() {
    let h = SwarmHarness::new().await;
    let (swarm, instance) = approval_swarm(
        &h,
        "contended",
        vec![],
        json!({
            "key":"deploy","title":"Deploy?","assignees":["user:alice"]
        }),
    )
    .await;
    let id = until_opened(&h, &instance).await;
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    assert!(
        daimyo_store::machine_approvals::claim(&mut tx, &id)
            .await
            .unwrap()
            .is_some()
    );
    signal_swarm(&h, &swarm, "withdraw").await;
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let attempts: Option<i32> = sqlx::query_scalar(
        "SELECT attempts FROM machine_effects WHERE instance_id=$1 AND effect->>'effect'='withdrawApproval' AND status='pending'"
    ).bind(&instance).fetch_optional(&mut *tx).await.unwrap();
    assert!(
        attempts.is_some_and(|n| n > 0),
        "a locked request must retry: {attempts:?}"
    );
    tx.rollback().await.unwrap();
    approvals_service(&h)
        .resolve(
            &person("alice"),
            &id,
            daimyo_workflow::Resolution {
                decision: "deny".into(),
                values: json!({"reason":"hold"}),
            },
        )
        .await
        .unwrap();
    let v = until_swarm(&h, &swarm, "the owner wins", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "decided")
    })
    .await;
    assert_eq!(v.machine.unwrap().data["decision"], "deny");
    assert_eq!(withdrawal_result(&h, &instance).await["reason"], "not_open");
    assert_eq!(machine_approvals(&h, &instance).await[0].1, "resolved");
    let heard = inbox_items(&h, &instance, "deploy").await;
    assert_eq!(heard.len(), 1);
    assert_eq!(heard[0].1["state"], "resolved");
    assert!(
        !audit_actions(&h, &id)
            .await
            .iter()
            .any(|a| a.starts_with("approval::cancel:"))
    );
}

// INV-APPROVAL-1: an approval past its deadline expires (the sweep, or a
// resolution that comes too late) and the machine hears `expired` once; a
// machine that closes cancels its open approvals, hears nothing, and they
// can no longer be resolved. Absent assignees default to the swarm's
// approvers.
#[tokio::test]
async fn machine_approvals_expire_into_the_machine_and_close_with_it() {
    let h = SwarmHarness::new().await;
    let (swarm, instance) = approval_swarm(
        &h,
        "expiry",
        vec!["group:release".to_owned()],
        json!({"key": "deploy", "title": "Deploy?", "timeout": "1h"}),
    )
    .await;
    let id = until_opened(&h, &instance).await;
    assert_eq!(
        machine_approvals(&h, &instance).await[0].2,
        ["group:release"]
    );
    {
        let mut conn = h.deps.store.engine_conn().await.unwrap();
        sqlx::query("UPDATE approvals SET expires_at = now() - interval '1 second' WHERE id = $1")
            .bind(&id)
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    let v = until_swarm(&h, &swarm, "the machine hears the expiry", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "lapsed")
    })
    .await;
    assert_eq!(v.machine.unwrap().data["ended"], "expired");
    assert_eq!(machine_approvals(&h, &instance).await[0].1, "expired");
    let heard = inbox_items(&h, &instance, "deploy").await;
    assert_eq!(heard.len(), 1, "{heard:?}");
    assert_eq!(heard[0].1["state"], "expired");
    assert!(
        audit_actions(&h, &id)
            .await
            .iter()
            .any(|a| a.starts_with("approval::expire:"))
    );
    let err = approvals_service(&h)
        .resolve(
            &Principal::User {
                org: OrgName::new(ORG).unwrap(),
                id: "carol".into(),
                groups: vec!["group:release".into()],
            },
            &id,
            daimyo_workflow::Resolution {
                decision: "approve".into(),
                values: json!({}),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::Conflict, "{err:?}");

    // Closing the swarm closes its machine, which cancels what it asked.
    let (closing, instance) = approval_swarm(
        &h,
        "close",
        Vec::new(),
        json!({"key": "deploy", "title": "Deploy?", "assignees": ["user:alice"]}),
    )
    .await;
    let id = until_opened(&h, &instance).await;
    h.swarms().close(&h.owner(), &closing).await.unwrap();
    assert_eq!(machine_approvals(&h, &instance).await[0].1, "canceled");
    assert!(
        audit_actions(&h, &id)
            .await
            .iter()
            .any(|a| a.starts_with("approval::cancel:"))
    );
    for _ in 0..3 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    }
    assert!(
        inbox_items(&h, &instance, "deploy").await.is_empty(),
        "a closed machine hears nothing"
    );
    let err = approvals_service(&h)
        .resolve(
            &person("alice"),
            &id,
            daimyo_workflow::Resolution {
                decision: "approve".into(),
                values: json!({}),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, ProblemKind::Conflict, "{err:?}");
}

#[tokio::test]
async fn execution_restore_fences_old_plans_and_preserves_the_journal() {
    use daimyo_engine::machine_host::history::Request;
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let api = h.swarms();
    let owner = h.owner();
    let graph = json!({"initial":"idle","states":{"idle":{"on":[{"event":{"kind":"signal","name":"go"},"to":"working"}]},"working":{"on":[]}}});
    let spec = serde_json::from_value(json!({"machine":graph})).unwrap();
    api.attach_machine(&owner, &swarm.id, &spec).await.unwrap();
    let saved = api
        .execution(&owner, &swarm.id, Request::Checkpoint)
        .await
        .unwrap();
    let checkpoint = saved["checkpoint"].as_i64().unwrap();
    let simulate = api
        .execution(
            &owner,
            &swarm.id,
            Request::Simulate {
                checkpoint,
                kind: "signal".into(),
                name: Some("go".into()),
                input: json!({}),
            },
        )
        .await
        .unwrap();
    assert_eq!(simulate["finalState"], "working");
    assert_eq!(api.machine(&owner, &swarm.id).await.unwrap().state, "idle");
    let restore = |token: Option<String>| Request::Restore { checkpoint, token };
    let preview = api
        .execution(&owner, &swarm.id, restore(None))
        .await
        .unwrap();
    let token = |v: &serde_json::Value| Some(v["token"].as_str().unwrap().to_owned());
    api.deliver(
        &owner,
        &swarm.id,
        &daimyo_engine::machine_host::DeliverItem {
            kind: "signal".into(),
            name: Some("go".into()),
            input: json!({}),
            idempotency_key: "move".into(),
        },
    )
    .await
    .unwrap();
    let stale = api
        .execution(&owner, &swarm.id, restore(token(&preview)))
        .await
        .unwrap_err();
    assert_eq!(stale.kind, ProblemKind::Conflict);
    let preview = api
        .execution(&owner, &swarm.id, restore(None))
        .await
        .unwrap();
    assert_eq!(
        api.machine(&owner, &swarm.id).await.unwrap().state,
        "working"
    );
    let restored = api
        .execution(&owner, &swarm.id, restore(token(&preview)))
        .await
        .unwrap();
    let replay = api
        .execution(
            &owner,
            &swarm.id,
            Request::Replay {
                checkpoint,
                after: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(replay["decisions"][0]["to"], "working");
    assert_eq!(restored["epoch"], 2);
    assert_eq!(restored["state"], "idle");
    assert!(restored["journal"].as_i64().unwrap() > saved["journal"].as_i64().unwrap());
    assert!(
        api.execution(&owner, &swarm.id, restore(token(&preview)))
            .await
            .is_err()
    );
    let mut next = graph;
    next["states"]["new"] = json!({"on":[]});
    next["states"]["working"]["on"] =
        json!([{"event":{"kind":"signal","name":"finish"},"to":"new"}]);
    let upgrade = |token| Request::Upgrade {
        machine: serde_json::from_value(next.clone()).unwrap(),
        token,
    };
    let preview = api
        .execution(&owner, &swarm.id, upgrade(None))
        .await
        .unwrap();
    let upgraded = api
        .execution(&owner, &swarm.id, upgrade(token(&preview)))
        .await
        .unwrap();
    assert_eq!(upgraded["epoch"], 3);
}

/// Run the production grant executor against a loopback HTTP server. These
/// grants need no secret or task token.
struct HttpCalls(reqwest::Client);

#[async_trait::async_trait]
impl daimyo_engine::machine_host::calls::CallExecutor for HttpCalls {
    async fn call(
        &self,
        _: &daimyo_engine::machine_host::calls::CallCaller,
        grants: &[GrantSpec],
        request: &Value,
        timeout: Duration,
    ) -> Result<Value, daimyo_types::machine::CallFailure> {
        daimyo_workflow::call::execute_resolved(
            &self.0,
            &daimyo_broker::StaticSecrets::new(),
            None,
            None,
            None,
            grants,
            &serde_json::from_value(request.clone()).unwrap(),
            timeout,
            "machine",
        )
        .await
        .map(|execution| execution.output)
    }
}

#[tokio::test]
async fn machine_http_refusals_end_once_and_only_ambiguous_writes_need_reconciliation() {
    use daimyo_engine::machine_host::calls;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let h = SwarmHarness::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        // Hold timeout sockets open until the client abandons the attempt.
        let mut stalled = Vec::new();
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut socket).lines();
            let line = lines.next_line().await.unwrap().unwrap();
            let path = line
                .strip_prefix("POST /v1/")
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap();
            while !lines.next_line().await.unwrap().unwrap().is_empty() {}
            match path {
                "reset" => socket.set_zero_linger().unwrap(),
                "timeout" => stalled.push(socket),
                // The status reached the worker, but the declared body was cut short.
                "409" | "429" => socket.write_all(format!("HTTP/1.1 {path} Error\r\nContent-Length: 10\r\n\r\nx").as_bytes()).await.unwrap(),
                "short" => socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nx").await.unwrap(),
                code => socket.write_all(format!("HTTP/1.1 {code} Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap(),
            }
        }
    });
    give_call_grants(&h, "recon").await;
    let mut db = h.deps.store.engine_conn().await.unwrap();
    sqlx::query("UPDATE agents SET spec=jsonb_set(spec,'{grants,0,http,baseUrl}',to_jsonb($1::text)) WHERE name='recon'")
        .bind(base).execute(&mut *db).await.unwrap();
    drop(db);

    let refused = ["400", "409", "422", "429", "denied"];
    let ambiguous = ["500", "502", "503", "408", "reset", "timeout", "short"];
    let retry = ["503", "429", "timeout"];
    let mut enter = Vec::new();
    let mut add = |name: String, case: &str, idempotent: bool| {
        let path = if case == "denied" {
            "'/outside'".into()
        } else {
            format!("'/v1/{case}'")
        };
        let timeout = if case == "timeout" { "1s" } else { "10s" };
        enter.push(json!({"call":{
            "name":name, "grant":"api", "method":"POST", "path":path,
            "timeout":timeout, "idempotent":idempotent, "retries":1
        }}));
    };
    for case in refused.iter().chain(&ambiguous) {
        add(format!("write{case}"), case, false);
    }
    for case in retry.iter().chain(["409"].iter()) {
        add(format!("safe{case}"), case, true);
    }
    let spec = serde_json::from_value(json!({"grantsFrom":"recon","machine":{
        "initial":"write","states":{"write":{"enter":enter,"on":[]}}
    }}))
    .unwrap();
    let id = board_swarm(&h, false).await.id;
    let instance = h
        .swarms()
        .attach_machine(&h.owner(), &id, &spec)
        .await
        .unwrap()
        .instance_id;
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let executor = HttpCalls(daimyo_workflow::default_call_http_client());
    assert!(calls::tick(&h.deps, &executor).await.unwrap());

    let state = async |name: &str| {
        let mut conn = h.deps.store.engine_conn().await.unwrap();
        sqlx::query_as::<_, (String, bool, i32)>(
            "SELECT status,uncertain,attempts FROM machine_effects
             WHERE instance_id=$1 AND effect->>'effect'='call' AND effect->>'name'=$2",
        )
        .bind(&instance)
        .bind(name)
        .fetch_one(&mut *conn)
        .await
        .unwrap()
    };
    let check_end = async |name: &str, attempts: i32, detail: &str| {
        assert_eq!(
            state(name).await,
            ("failed".into(), false, attempts),
            "{name}"
        );
        let ended = inbox_items(&h, &instance, name).await;
        assert_eq!(ended.len(), 1, "{name}");
        let payload = &ended[0].1;
        assert_eq!(payload["ok"], false);
        assert_eq!(payload["attempts"], attempts);
        let error = payload["error"].as_str().unwrap();
        assert!(error.contains(detail), "{name}: {error}");
    };
    for case in refused {
        check_end(
            &format!("write{case}"),
            1,
            if case == "denied" {
                "pathPrefixes"
            } else {
                case
            },
        )
        .await;
    }
    check_end("safe409", 1, "409").await;
    for case in retry {
        let name = format!("safe{case}");
        assert_eq!(state(&name).await, ("pending".into(), false, 1), "{name}");
        assert!(inbox_items(&h, &instance, &name).await.is_empty());
    }
    for case in ambiguous {
        let name = format!("write{case}");
        assert_eq!(state(&name).await, ("pending".into(), true, 1), "{name}");
        assert!(inbox_items(&h, &instance, &name).await.is_empty());
    }
    calls_due_now(&h).await;
    assert!(calls::tick(&h.deps, &executor).await.unwrap());
    calls_due_now(&h).await;
    assert!(!calls::tick(&h.deps, &executor).await.unwrap());
    server.abort();
    for case in retry {
        check_end(
            &format!("safe{case}"),
            2,
            if case == "timeout" { "failed" } else { case },
        )
        .await;
    }
    for case in ambiguous {
        let name = format!("write{case}");
        assert_eq!(state(&name).await, ("pending".into(), true, 1), "{name}");
        assert!(inbox_items(&h, &instance, &name).await.is_empty());
    }
}

#[tokio::test]
async fn ambiguous_mutation_waits_for_reconciliation_and_delivers_once() {
    use daimyo_engine::machine_host::{calls, history::Request};
    let h = SwarmHarness::new().await;
    give_call_grants(&h, "recon").await;
    let api = h.swarms();
    let owner = h.owner();
    let id = board_swarm(&h, false).await.id;
    let spec=serde_json::from_value(json!({"grantsFrom":"recon","machine":{
        "initial":"write","states":{
            "write":{"enter":[{"call":{"name":"publish","grant":"api","method":"POST","path":"'/v1/items'","retries":2}}],
                "on":[{"event":{"kind":"callEnded","name":"publish"},"to":"settled","assign":{"receipt":"event.payload.result.receipt"}}]},
            "settled":{"on":[]}
        }
    }})).unwrap();
    let machine = api.attach_machine(&owner, &id, &spec).await.unwrap();
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let fake = FakeCalls {
        fail: 1.into(),
        seen: Default::default(),
    };
    assert!(calls::tick(&h.deps, &fake).await.unwrap());
    calls_due_now(&h).await;
    assert!(!calls::tick(&h.deps, &fake).await.unwrap());
    assert_eq!(fake.seen.lock().unwrap().len(), 1);
    let history = api
        .execution(&owner, &id, Request::History { after: 0 })
        .await
        .unwrap();
    let effect = history["uncertain"][0].as_i64().unwrap();
    assert_eq!(
        api.execution(&owner, &id, Request::Checkpoint)
            .await
            .unwrap_err()
            .kind,
        ProblemKind::Conflict
    );
    let reconcile = || Request::Reconcile {
        effect,
        ok: true,
        result: json!({"receipt":"verified"}),
        evidence: "checked operation id at destination".into(),
    };
    api.execution(&owner, &id, reconcile()).await.unwrap();
    assert_eq!(
        api.execution(&owner, &id, reconcile())
            .await
            .unwrap_err()
            .kind,
        ProblemKind::Conflict
    );
    let v = until_swarm(&h, &id, "verified result", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "settled")
    })
    .await;
    assert_eq!(v.machine.unwrap().data["receipt"], "verified");
    assert_eq!(
        inbox_items(&h, &machine.instance_id, "publish").await.len(),
        1
    );
}

#[tokio::test]
async fn outbox_commits_member_projection_before_board_settlement_and_delivery() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let api = h.swarms();
    let owner = h.owner();
    let item = api
        .create_item(
            &owner,
            &swarm.id,
            &daimyo_engine::swarm::CreateSwarmItem {
                title: "review".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let spec = serde_json::from_value(json!({
        "machine":{"initial":"waiting","states":{"waiting":{"on":[]}}}
    }))
    .unwrap();
    let machine = api.attach_machine(&owner, &swarm.id, &spec).await.unwrap();
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    // Fault after deliver increments next_seq, inside the test database.
    sqlx::query("ALTER TABLE machine_inbox ADD CONSTRAINT inject_failure CHECK (name <> 'fault')")
        .execute(&mut conn)
        .await
        .unwrap();
    // A member event updates swarms.seq. The next board operation locks that
    // same swarm, and a later delivery must survive even a refused effect.
    for body in [
        json!({"effect":"memberState","swarm":swarm.id,"alias":"recon","from":"busy","to":"idle"}),
        json!({"effect":"settleBoard","item":item.id,"outcome":"done","result":{"ok":true}}),
        json!({"effect":"settleBoard","item":item.id,"outcome":"accepted"}),
        json!({"effect":"deliver","instance":machine.instance_id,"kind":"signal","name":"fault","dedupe":"fault"}),
        json!({"effect":"deliver","instance":machine.instance_id,"kind":"signal","name":"ready","dedupe":"review-ready"}),
    ] {
        daimyo_store::machines::push_effect(
            &mut conn,
            &machine.instance_id,
            h.org.as_str(),
            machine.journal_seq,
            &body,
        )
        .await
        .unwrap();
    }
    tokio::time::timeout(
        Duration::from_secs(5),
        daimyo_engine::machine_host::tick(&h.deps),
    )
    .await
    .expect("the reconciler waited on its own swarm lock")
    .unwrap();
    let rows: Vec<(String, i32)> = sqlx::query_as(
        "SELECT status,attempts FROM machine_effects WHERE instance_id=$1 ORDER BY id",
    )
    .bind(&machine.instance_id)
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        rows,
        ["applied", "applied", "applied", "pending", "applied"].map(|s| (s.to_owned(), 1))
    );
    assert_eq!(
        api.get_item(&owner, &swarm.id, &item.id)
            .await
            .unwrap()
            .accepted_by,
        Some(format!("machine:{}", machine.instance_id))
    );
    sqlx::query("ALTER TABLE machine_inbox DROP CONSTRAINT inject_failure")
        .execute(&mut conn)
        .await
        .unwrap();
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let retried: (String,i32) = sqlx::query_as(
        "SELECT status,attempts FROM machine_effects WHERE instance_id=$1 AND effect->>'name'='fault'",
    ).bind(&machine.instance_id).fetch_one(&mut conn).await.unwrap();
    assert_eq!(retried, ("applied".to_owned(), 2));
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM machine_inbox WHERE instance_id=$1 AND name='ready'",
    )
    .bind(&machine.instance_id)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn upgrade_preserves_parked_deliveries_and_unassigned_approval() {
    use daimyo_engine::machine_host::history::Request;
    use daimyo_store::machines;
    let h = SwarmHarness::new().await;
    let (id, instance) = approval_swarm(
        &h,
        "paused",
        vec![],
        json!({"key":"deploy","title":"Deploy?"}),
    )
    .await;
    let approval = until_opened(&h, &instance).await;
    let api = h.swarms();
    let owner = h.owner();
    let service = approvals_service(&h);
    let query = |assignee| daimyo_workflow::ApprovalQuery {
        org: None,
        assignee,
        limit: 10,
        cursor: None,
    };
    let listed = service.list(&owner, query(None)).await.unwrap();
    assert!(
        listed
            .items
            .iter()
            .any(|a| a.id == approval && a.swarm.as_deref() == Some(id.as_str()))
    );
    assert!(
        service
            .list(&owner, query(Some("me".into())))
            .await
            .unwrap()
            .items
            .is_empty()
    );
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    let mut next = machines::get(&mut tx, &instance)
        .await
        .unwrap()
        .unwrap()
        .def;
    machines::deliver(
        &mut tx,
        &instance,
        ORG,
        &machines::NewItem {
            id: ulid::Ulid::generate().to_string(),
            kind: "external".into(),
            name: Some("notification".into()),
            payload: json!({}),
            author_kind: "service".into(),
            trust: "external".into(),
            sender: None,
            hop: 0,
            dedupe_key: None,
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    assert!(
        api.execution(&owner, &id, Request::Checkpoint)
            .await
            .is_err()
    );
    let upgrade = |machine, token| Request::Upgrade {
        machine: serde_json::from_value(machine).unwrap(),
        token,
    };
    let mut broken = next.clone();
    broken["states"]["asking"]["on"] = json!([]);
    assert!(
        api.execution(&owner, &id, upgrade(broken, None))
            .await
            .is_err()
    );
    next["states"]["asking"]["on"]
        .as_array_mut()
        .unwrap()
        .push(json!({"event":{"kind":"external","name":"notification"},"assign":{"seen":"true"}}));
    let preview = api
        .execution(&owner, &id, upgrade(next.clone(), None))
        .await
        .unwrap();
    assert_eq!(preview["plan"]["parkedExternal"], 1);
    assert_eq!(preview["plan"]["preserveApprovals"][0][0], approval);
    let applied = api
        .execution(
            &owner,
            &id,
            upgrade(next, Some(preview["token"].as_str().unwrap().into())),
        )
        .await
        .unwrap();
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    assert_eq!(api.machine(&owner, &id).await.unwrap().data["seen"], true);
    assert_eq!(machine_approvals(&h, &instance).await[0].0, approval);
    service
        .resolve(
            &owner,
            &approval,
            daimyo_workflow::Resolution {
                decision: "approve".into(),
                values: json!({"reason":"ok"}),
            },
        )
        .await
        .unwrap();
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    assert_eq!(api.machine(&owner, &id).await.unwrap().state, "decided");
    assert_eq!(machine_approvals(&h, &instance).await.len(), 1);
    let error = api
        .execution(
            &owner,
            &id,
            Request::Restore {
                checkpoint: applied["before"].as_i64().unwrap(),
                token: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind, ProblemKind::Conflict);
}

#[tokio::test]
async fn machine_board_cancellation_is_scoped_and_reports_exhausted_effects_once() {
    let h = SwarmHarness::new().await;
    let api = h.swarms();
    let swarm = board_swarm(&h, false).await;
    let other = api
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                idempotency_key: "other".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let foreign = api
        .create_item(
            &h.owner(),
            &other.id,
            &CreateSwarmItem {
                title: "foreign".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let spec = serde_json::from_value(json!({"machine":{"initial":"watch","states":{"watch":{
        "enter":[{"requestBoard":{"title":"check","bind":"work"}}],
        "on":[{"event":{"kind":"signal","name":"stop"},"actions":[
            {"cancelBoard":{"item":"data.work","reason":"timeout","mode":"wait"}},
            {"cancelBoard":{"item":format!("'{}'",foreign.id)}},
            {"settleBoard":{"item":format!("'{}'",foreign.id),"outcome":"done"}}
        ]},{"event":{"kind":"board","name":"effectFailed"},"assign":{"last":"event.payload.effect"}}]
    }}}})).unwrap();
    let machine = api
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    until_swarm(&h, &swarm.id, "request", |v| !v.board.is_empty()).await;
    signal_swarm(&h, &swarm.id, "stop").await;
    let mut db = PgConnection::connect(&h.owner_url).await.unwrap();
    for _ in 0..4 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    }
    let receipts = "SELECT count(*) FROM machine_inbox WHERE instance_id=$1 AND kind='board' AND name='effectFailed'";
    assert_eq!(
        sqlx::query_scalar::<_, i64>(receipts)
            .bind(&machine.instance_id)
            .fetch_one(&mut db)
            .await
            .unwrap(),
        0
    );
    for _ in 0..4 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>(receipts)
            .bind(&machine.instance_id)
            .fetch_one(&mut db)
            .await
            .unwrap(),
        2
    );
    let view = api.flat_view(&h.owner(), &swarm.id).await.unwrap();
    assert_eq!(view.board[0].status, "canceled");
    let machine = view.machine.unwrap();
    assert!(
        machine
            .recent
            .iter()
            .any(|event| event.kind == "board" && event.name.as_deref() == Some("canceled"))
    );
    assert_eq!(machine.data["last"], "settleBoard");
    assert_eq!(
        api.flat_view(&h.owner(), &other.id).await.unwrap().board[0].status,
        "open"
    );
}

#[tokio::test]
async fn machine_board_sweep_requeues_roles_and_fails_only_owned_direct_items() {
    let h = SwarmHarness::new().await;
    let api = h.swarms();
    let swarm = board_swarm(&h, false).await;
    let spec = serde_json::from_value(json!({"machine":{"initial":"watch","states":{"watch":{
        "enter":[{"requestBoard":{"title":"direct","assignee":"recon"}},
                 {"requestBoardMany":{"items":"[{'key':'pool','title':'pool','assignee':'role:builder'}]"}}],
        "on":[]
    }}}})).unwrap();
    api.attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    until_swarm(&h, &swarm.id, "requests", |v| v.board.len() == 2).await;
    api.create_item(
        &h.owner(),
        &swarm.id,
        &CreateSwarmItem {
            title: "manual".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut db = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query("UPDATE board_items SET assignee='departed' WHERE swarm_id=$1")
        .bind(swarm.id.as_str())
        .execute(&mut db)
        .await
        .unwrap();
    let mut busy = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query("BEGIN").execute(&mut busy).await.unwrap();
    sqlx::query("SELECT id FROM swarms WHERE id=$1 FOR UPDATE")
        .bind(swarm.id.as_str())
        .execute(&mut busy)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), daimyo_store::board::sweep(&mut db))
            .await
            .unwrap()
            .unwrap()
            .is_empty()
    );
    sqlx::query("ROLLBACK").execute(&mut busy).await.unwrap();
    assert_eq!(daimyo_store::board::sweep(&mut db).await.unwrap().len(), 2);
    let view = api.flat_view(&h.owner(), &swarm.id).await.unwrap();
    let item = |name: &str| view.board.iter().find(|i| i.title == name).unwrap();
    assert_eq!(item("direct").status, "failed");
    assert_eq!(item("pool").status, "open");
    assert_eq!(item("pool").assignee, None);
    assert_eq!(item("manual").status, "open");
}

#[tokio::test]
async fn machine_completion_drains_then_frees_the_key() {
    let h = SwarmHarness::new().await;
    let api = h.swarms();
    let mut req = CreateSwarm {
        org: h.org.clone(),
        project: h.project.clone(),
        idempotency_key: "wave1".into(),
        key: Some("case-1".into()),
        on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
        ..Default::default()
    };
    req.bootstrap.close_on_machine_complete = true;
    req.bootstrap.machine = Some(
        serde_json::from_value(json!({"machine":{"initial":"live","states":{
        "live":{"on":[{"event":{"kind":"signal","name":"done"},"to":"done",
            "actions":[{"requestBoard":{"title":"last"}}]}]},"done":{"terminal":true}}}}))
        .unwrap(),
    );
    let s = api.create(&h.owner(), &req).await.unwrap();
    req.idempotency_key = "reuse".into();
    assert_eq!(api.create(&h.owner(), &req).await.unwrap().id, s.id);
    signal_swarm(&h, &s.id, "done").await;
    req.idempotency_key = "wave2".into();
    assert_eq!(
        api.create(&h.owner(), &req).await.unwrap_err().kind,
        ProblemKind::Conflict
    );
    for _ in 0..3 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    }
    let view = api.flat_view(&h.owner(), &s.id).await.unwrap();
    assert_eq!(view.board.len(), 1);
    assert_eq!(
        api.get(&h.owner(), &s.id).await.unwrap().state,
        SwarmState::Closed
    );
    assert_ne!(api.create(&h.owner(), &req).await.unwrap().id, s.id);
}

/// A machine may put its last work on the board and complete at once. The
/// swarm stays open until that work has its run, if the run is to outlive the
/// swarm, and no longer when no run can come of it.
#[tokio::test]
async fn completion_waits_until_work_that_outlives_the_swarm_has_its_run() {
    use daimyo_kernel::member::ClosePolicy;
    use daimyo_store::board_members;
    for case in ["started", "removed", "refused", "canceled", "cancel policy"] {
        let h = SwarmHarness::new().await;
        let api = h.swarms();
        let mut req = CreateSwarm {
            org: h.org.clone(),
            project: h.project.clone(),
            idempotency_key: "wave".into(),
            ..Default::default()
        };
        req.bootstrap.close_on_machine_complete = true;
        req.bootstrap.machine = Some(
            serde_json::from_value(json!({"machine":{"initial":"live","states":{
            "live":{"on":[{"event":{"kind":"signal","name":"done"},"to":"done",
                "actions":[{"requestBoard":{"title":"measure","assignee":"measure"}}]}]},
            "done":{"terminal":true}}}}))
            .unwrap(),
        );
        let s = api.create(&h.owner(), &req).await.unwrap();
        let mut db = h.deps.store.engine_conn().await.unwrap();
        let policy = if case == "cancel policy" {
            ClosePolicy::Cancel
        } else {
            ClosePolicy::Abandon
        };
        let principal = serde_json::to_value(h.owner()).unwrap();
        let (org, project) = (h.org.as_str(), h.project.as_str());
        assert!(
            board_members::add(
                &mut db,
                s.id.as_str(),
                org,
                project,
                "measure",
                "measure",
                &principal,
                policy
            )
            .await
            .unwrap()
        );
        signal_swarm(&h, &s.id, "done").await;
        for _ in 0..3 {
            daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
        }
        let state = async || api.get(&h.owner(), &s.id).await.unwrap().state;
        let board = api.flat_view(&h.owner(), &s.id).await.unwrap().board;
        assert_eq!(board.len(), 1, "{case}");
        let item = board[0].id.to_string();
        if case == "cancel policy" {
            assert_eq!(state().await, SwarmState::Closed, "its run would end too");
            continue;
        }
        assert_eq!(state().await, SwarmState::Open, "{case}: no run yet");

        match case {
            "started" => {
                let waiting = board_members::dispatchable(&mut db, 100).await.unwrap();
                assert!(waiting.iter().any(|d| d.item_id == item));
                let run = workflow_run(&h, "running").await;
                board_members::bind_run(&mut db, &item, &run).await.unwrap();
            }
            "removed" => {
                let removed = board_members::remove(&mut db, s.id.as_str(), "measure").await;
                assert!(removed.unwrap());
            }
            "refused" => board_members::refuse(&mut db, &item, "denied")
                .await
                .unwrap(),
            _ => daimyo_store::board::cancel(&mut db, std::slice::from_ref(&item), "no need")
                .await
                .unwrap(),
        }
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
        assert_eq!(state().await, SwarmState::Closed, "{case}");
    }
}

/// What a close leaves without a run says so, also when it was blocked and so
/// did not delay the close.
#[tokio::test]
async fn work_that_never_got_a_run_says_that_its_swarm_closed() {
    for by_owner in [false, true] {
        let h = SwarmHarness::new().await;
        let api = h.swarms();
        let mut req = CreateSwarm {
            org: h.org.clone(),
            project: h.project.clone(),
            idempotency_key: "wave".into(),
            ..Default::default()
        };
        req.bootstrap.close_on_machine_complete = true;
        req.bootstrap.machine = Some(
            serde_json::from_value(json!({"machine":{"initial":"live","states":{
            "live":{"on":[{"event":{"kind":"signal","name":"done"},"to":"done"}]},
            "done":{"terminal":true}}}}))
            .unwrap(),
        );
        let s = api.create(&h.owner(), &req).await.unwrap();
        add_workflow_member(&h, s.id.as_str(), "measure", "measure").await;
        let first = api
            .create_item(
                &h.owner(),
                &s.id,
                &CreateSwarmItem {
                    title: "review".into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let blocked = CreateSwarmItem {
            title: "measure".into(),
            assignee: Some("measure".into()),
            blocked_by: vec![first.id.clone()],
            ..Default::default()
        };
        let blocked = api.create_item(&h.owner(), &s.id, &blocked).await.unwrap();
        assert_eq!(blocked.status, SwarmItemStatus::Blocked);
        let how = if by_owner {
            api.close(&h.owner(), &s.id).await.unwrap();
            "owner"
        } else {
            signal_swarm(&h, &s.id, "done").await;
            for _ in 0..3 {
                daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
            }
            "machine_completed"
        };
        assert_eq!(
            api.get(&h.owner(), &s.id).await.unwrap().state,
            SwarmState::Closed
        );
        let item = api.get_item(&h.owner(), &s.id, &blocked.id).await.unwrap();
        assert_eq!(item.status, SwarmItemStatus::Failed);
        assert_eq!(
            item.failure,
            Some(json!({"reason":"swarm_closed","detail":how}))
        );
        let mut db = h.deps.store.engine_conn().await.unwrap();
        let told: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM swarm_events WHERE swarm_id=$1 AND kind='swarm.item'
             AND payload->'item'->>'id'=$2 AND payload->'item'->'failure'->>'reason'='swarm_closed'",
        )
        .bind(s.id.as_str())
        .bind(blocked.id.as_str())
        .fetch_one(&mut *db)
        .await
        .unwrap();
        assert_eq!(told, 1);
    }
}

#[tokio::test]
async fn lifecycle_diagnostics_distinguish_waiting_from_overdue_work() {
    use daimyo_store::swarm_persistence;
    let h = SwarmHarness::new().await;
    let api = h.swarms();
    let s = board_swarm(&h, false).await;
    let spec = serde_json::from_value(
        json!({"machine":{"initial":"idle","maxTransitions":10,"states":{"idle":{"on":[]}}}}),
    )
    .unwrap();
    let m = api.attach_machine(&h.owner(), &s.id, &spec).await.unwrap();
    signal_swarm(&h, &s.id, "future").await;
    let mut db = PgConnection::connect(&h.owner_url).await.unwrap();
    swarm_persistence::set(&mut db, s.id.as_str(), true)
        .await
        .unwrap();
    swarm_persistence::record_member(
        &mut db,
        s.id.as_str(),
        h.org.as_str(),
        "missing",
        &json!({}),
        &json!({}),
    )
    .await
    .unwrap();
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let d = api.flat_view(&h.owner(), &s.id).await.unwrap().diagnostics;
    assert_eq!(d.failed_renewals[0].alias, "missing");
    assert_eq!(d.activity.pending_signals, 1);
    assert!(d.activity.oldest_signal_at.is_some());
    assert!(!d.activity.stalled);
    assert!(!d.budget_exhausted);
    assert_eq!(d.transitions_remaining, Some(10 - m.transitions));
    swarm_persistence::renewed(&mut db, s.id.as_str(), "missing")
        .await
        .unwrap();
    sqlx::query("UPDATE machine_instances SET needs_pump=true,updated_at=now()-interval '6 minutes' WHERE id=$1").bind(m.instance_id).execute(&mut db).await.unwrap();
    let budget = daimyo_store::budgets::get_swarm_accounting(&mut db, &s.id)
        .await
        .unwrap()
        .unwrap()
        .0
        .unwrap();
    daimyo_store::budgets::add_settled(&mut db, h.org.as_str(), &budget, 5_000_000)
        .await
        .unwrap();
    let d = api.flat_view(&h.owner(), &s.id).await.unwrap().diagnostics;
    assert!(d.activity.stalled);
    assert!(d.budget_exhausted);
    assert!(d.failed_renewals.is_empty());
}

#[tokio::test]
async fn strict_signal_requires_settlement_and_preserves_original_receipts() {
    let h = SwarmHarness::new().await;
    let api = h.swarms();
    let s = board_swarm(&h, false).await;
    let spec = serde_json::from_value(json!({"machine":{"initial":"idle","states":{
        "idle":{"on":[{"event":{"kind":"signal","name":"go"},"to":"working"}]},
        "working":{"on":[{"event":{"kind":"signal","name":"finish"},"to":"idle"}]}
    }}}))
    .unwrap();
    api.attach_machine(&h.owner(), &s.id, &spec).await.unwrap();
    let signal = |name: &str| daimyo_engine::machine_host::DeliverItem {
        kind: "signal".into(),
        name: Some(name.into()),
        input: json!({}),
        idempotency_key: name.into(),
    };
    for name in ["typo", "finish"] {
        let err = api
            .deliver_with_policy(&h.owner(), &s.id, &signal(name), true)
            .await
            .unwrap_err();
        assert_eq!(err.kind, ProblemKind::Conflict);
    }
    assert_eq!(
        api.flat_view(&h.owner(), &s.id)
            .await
            .unwrap()
            .diagnostics
            .activity
            .pending_signals,
        0
    );
    let pending = api
        .deliver(&h.owner(), &s.id, &signal("typo"))
        .await
        .unwrap();
    assert_eq!(pending.item.status, "pending");
    let original = api
        .deliver_with_policy(&h.owner(), &s.id, &signal("typo"), true)
        .await
        .unwrap();
    assert!(original.duplicate);
    assert_eq!(original.item.id, pending.item.id);
    for name in ["go", "finish"] {
        let result = api
            .deliver_with_policy(&h.owner(), &s.id, &signal(name), true)
            .await
            .unwrap();
        assert!(!result.duplicate);
        assert_eq!(result.item.status, "consumed");
    }
}

#[tokio::test]
async fn sweep_board_wakes_the_machine_on_lease_exhaustion() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let api = h.swarms();
    let spec = serde_json::from_value(json!({"machine":{"initial":"working","states":{
        "working":{"on":[{"event":{"kind":"board","name":"failed"},"to":"recover"}]},
        "recover":{"on":[]}
    }}}))
    .unwrap();
    let machine = api
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    let id = daimyo_types::ids::SwarmItemId::generate();
    let mut db = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,assignee,created_by,lease_expires_at)
                 VALUES($1,$2,$3,'Review','in_progress','recon','owner',now())")
        .bind(id.as_str()).bind(swarm.id.as_str()).bind(h.org.as_str()).execute(&mut db).await.unwrap();

    let mut busy = h.deps.store.engine_tx().await.unwrap();
    daimyo_store::swarms::lock(&mut busy, &swarm.id)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        daimyo_engine::swarm::sweep_board(&h.deps),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        daimyo_store::swarms::get_item(&mut busy, &swarm.id, &id)
            .await
            .unwrap()
            .unwrap()
            .status,
        SwarmItemStatus::InProgress
    );
    busy.rollback().await.unwrap();

    for _ in 0..2 {
        daimyo_engine::swarm::sweep_board(&h.deps).await.unwrap();
    }
    let events: Vec<serde_json::Value> = sqlx::query_scalar(
        "SELECT payload FROM machine_inbox WHERE instance_id=$1 AND kind='board' AND name='failed'",
    )
    .bind(machine.instance_id)
    .fetch_all(&mut db)
    .await
    .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["item"]["id"], id.as_str());
    assert_eq!(events[0]["item"]["failure"]["reason"], "lease_expired");
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    assert_eq!(
        api.flat_view(&h.owner(), &swarm.id)
            .await
            .unwrap()
            .machine
            .unwrap()
            .state,
        "recover"
    );
}

#[tokio::test]
async fn exhausted_worker_settlement_wakes_the_parent_once_without_result_data() {
    let h = SwarmHarness::new().await;
    give_auth_a_machine(&h, json!({"initial":"idle","states":{"idle":{"on":[]}}})).await;
    let swarm = board_swarm(&h, false).await;
    let api = h.swarms();
    let spec = serde_json::from_value(json!({"machine":{"initial":"working","states":{
        "working":{"on":[{"event":{"kind":"board","name":"effectFailed"},"to":"recover"}]},
        "recover":{"on":[]}
    }}}))
    .unwrap();
    let parent = api
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    let member = swarm.members.iter().find(|m| m.alias == "auth").unwrap();
    let worker = h
        .sessions()
        .machine(&h.owner(), &member.session_id)
        .await
        .unwrap();
    let item = daimyo_types::ids::SwarmItemId::generate();
    let mut db = PgConnection::connect(&h.owner_url).await.unwrap();
    daimyo_store::machines::push_effect(&mut db,&worker.instance_id,h.org.as_str(),worker.journal_seq,
        &json!({"effect":"settleBoard","item":item,"outcome":"done","result":{"secret":"do-not-forward"}})).await.unwrap();
    for _ in 0..7 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    }
    for target in [&parent.instance_id, &worker.instance_id] {
        let rows:Vec<serde_json::Value>=sqlx::query_scalar("SELECT payload FROM machine_inbox WHERE instance_id=$1 AND kind='board' AND name='effectFailed'")
            .bind(target).fetch_all(&mut db).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["itemId"], item.as_str());
        assert_eq!(rows[0]["reason"], "retries_exhausted");
        assert!(
            rows[0]["effectKey"]
                .as_str()
                .unwrap()
                .starts_with(&format!("{}:", worker.instance_id))
        );
        assert!(!rows[0].to_string().contains("do-not-forward"));
    }
    assert_eq!(
        api.flat_view(&h.owner(), &swarm.id)
            .await
            .unwrap()
            .machine
            .unwrap()
            .state,
        "recover"
    );
}

#[tokio::test]
async fn workflow_lease_close_promotes_a_waiting_machine_with_a_new_fence() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO workflow_runs(id,org_id,project,workflow,generation,input,state,trigger,principal)
      VALUES('holder',$1,$2,'example',1,'{}','running','{}','owner')")
        .bind(ORG).bind(PROJECT).execute(&mut *tx).await.unwrap();
    let old = daimyo_store::leases::acquire_for_run(&mut tx, "holder", "take", "repo")
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    let spec=serde_json::from_value(json!({"machine":{"initial":"wait","states":{
        "wait":{"enter":[{"acquireLease":{"name":"lock","scope":"project","resource":"repo/main","releaseOn":"run"}}],
            "on":[{"event":{"kind":"lease","name":"granted"},"to":"ready","assign":{"token":"event.payload.token"}}]},
        "ready":{"on":[]}
    }}})).unwrap();
    let api = h.swarms();
    let machine = api
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    assert_eq!(machine.state, "wait");
    let mut db = h.deps.store.engine_conn().await.unwrap();
    sqlx::query("UPDATE workflow_runs SET state='timed_out' WHERE id='holder'")
        .execute(&mut *db)
        .await
        .unwrap();
    let v = until_swarm(&h, &swarm.id, "lease promoted", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "ready")
    })
    .await;
    assert!(v.machine.unwrap().data["token"].as_i64().unwrap() > old.fencing_token.unwrap());
}

#[tokio::test]
async fn machine_call_rechecks_the_original_lease_and_owns_the_fence_header() {
    use daimyo_engine::machine_host::calls;
    let h = SwarmHarness::new().await;
    give_call_grants(&h, "recon").await;
    let swarm = board_swarm(&h, false).await;
    let acquire = json!({"acquireLease":{"name":"writer","resource":"repo/main","scope":"project","releaseOn":"run"}});
    let headers = json!({"x-DAImyo-Fence-token":"'spoof'","X-Daimyo-Fence-Token":"'fake'"});
    let spec=serde_json::from_value(json!({"grantsFrom":"recon","machine":{"initial":"live","states":{"live":{
        "enter":[acquire,{"call":{"name":"write","grant":"api","path":"'/v1/write'","headers":headers,"fence":"writer"}}],
        "on":[
            {"event":{"kind":"signal","name":"rotate"},"actions":[{"releaseLease":{"name":"writer"}},acquire]},
            {"event":{"kind":"signal","name":"lost"},"actions":[
                {"call":{"name":"lost","grant":"api","path":"'/v1/lost'","fence":"writer"}},
                {"releaseLease":{"name":"writer"}},
                {"call":{"name":"read","grant":"api","path":"'/v1/read'","headers":headers}}]},
            {"event":{"kind":"callEnded"},"assign":{"last":"event.payload.ok"}}
        ]
    }}}})).unwrap();
    let machine = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    let mut db = PgConnection::connect(&h.owner_url).await.unwrap();
    let token = daimyo_store::leases::active_token(&mut db, &machine.instance_id, "writer")
        .await
        .unwrap()
        .unwrap();
    let fake = FakeCalls {
        fail: 1.into(),
        seen: Default::default(),
    };
    calls::tick(&h.deps, &fake).await.unwrap();
    {
        let seen = fake.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        let headers = seen[0].1["headers"].as_object().unwrap();
        assert_eq!(headers["X-Daimyo-Fence-Token"], token.to_string());
        assert_eq!(
            headers
                .keys()
                .filter(|k| k.eq_ignore_ascii_case("X-Daimyo-Fence-Token"))
                .count(),
            1
        );
    }
    signal_swarm(&h, &swarm.id, "rotate").await;
    assert!(
        daimyo_store::leases::active_token(&mut db, &machine.instance_id, "writer")
            .await
            .unwrap()
            .unwrap()
            > token
    );
    calls_due_now(&h).await;
    calls::tick(&h.deps, &fake).await.unwrap();
    assert_eq!(
        fake.seen.lock().unwrap().len(),
        1,
        "a retry must not borrow a new grant"
    );
    signal_swarm(&h, &swarm.id, "lost").await;
    calls::tick(&h.deps, &fake).await.unwrap();
    calls_due_now(&h).await;
    assert!(!calls::tick(&h.deps, &fake).await.unwrap());
    let failures: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM machine_inbox WHERE instance_id=$1 AND kind='callEnded'
        AND payload->>'ok'='false' AND payload->>'error' LIKE '%original fence%' ORDER BY name",
    )
    .bind(machine.instance_id)
    .fetch_all(&mut db)
    .await
    .unwrap();
    assert_eq!(failures, ["lost", "write"]);
    let seen = fake.seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[1].1["path"], "/v1/read");
    assert!(
        seen[1].1["headers"]
            .as_object()
            .unwrap()
            .keys()
            .all(|k| !k.eq_ignore_ascii_case("X-Daimyo-Fence-Token"))
    );
}

#[tokio::test]
async fn dependency_causes_survive_filters_and_history_windows_without_mutating_descendants() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let api = h.swarms();
    let make = async |title: &str, blocked_by| {
        api.create_item(
            &h.owner(),
            &swarm.id,
            &CreateSwarmItem {
                title: title.into(),
                blocked_by,
                ..Default::default()
            },
        )
        .await
        .unwrap()
    };
    let a = make("a", vec![]).await;
    let b = make("b", vec![]).await;
    let middle = make("middle", vec![a.id.clone(), b.id.clone()]).await;
    let leaf = make("leaf", vec![middle.id.clone()]).await;
    assert_eq!(a.dependency_state, "ready");
    assert_eq!(leaf.dependency_state, "waiting");
    assert!(leaf.unsatisfied_by.is_empty());
    for (item, status) in [
        (&a, SwarmItemStatus::Failed),
        (&b, SwarmItemStatus::Canceled),
    ] {
        api.patch_item(
            &h.owner(),
            &swarm.id,
            &item.id,
            &PatchSwarmItemReq {
                version: item.version,
                status: Some(status),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    let mut causes = vec![a.id.to_string(), b.id.to_string()];
    causes.sort();
    let filtered = api
        .list_items(&h.owner(), &swarm.id, Some(SwarmItemStatus::Blocked), None)
        .await
        .unwrap();
    assert_eq!(filtered.len(), 2);
    for item in filtered {
        assert_eq!(item.dependency_state, "impossible");
        assert_eq!(item.unsatisfied_by, causes);
        assert!(item.failure.is_none() && item.completion.is_none());
    }
    let live = api.get_item(&h.owner(), &swarm.id, &leaf.id).await.unwrap();
    assert_eq!(live.version, leaf.version);
    assert_eq!(live.unsatisfied_by, causes);
    let flat = api.flat_view(&h.owner(), &swarm.id).await.unwrap();
    let brief = flat
        .board
        .iter()
        .find(|i| i.id == leaf.id.as_str())
        .unwrap();
    assert_eq!(brief.dependency_state, "impossible");
    assert_eq!(brief.unsatisfied_by, causes);
    let mut db = PgConnection::connect(&h.owner_url).await.unwrap();
    let window = daimyo_store::machines::board_brief(&mut db, swarm.id.as_str(), 0)
        .await
        .unwrap();
    assert_eq!(window.len(), 2);
    assert!(window.iter().all(|i| i.unsatisfied_by == causes));
}

#[tokio::test]
async fn group_activity_is_live_across_groups_and_independent_of_settlement() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let api = h.swarms();
    let make = async |title: &str, group: &str, blocked_by| {
        api.create_item(
            &h.owner(),
            &swarm.id,
            &CreateSwarmItem {
                title: title.into(),
                group: Some(group.into()),
                blocked_by,
                ..Default::default()
            },
        )
        .await
        .unwrap()
    };
    let root = make("source", "a", vec![]).await;
    make("independent", "a", vec![]).await;
    let middle = make("middle", "b", vec![root.id.clone()]).await;
    make("leaf", "c", vec![middle.id]).await;
    let before = api.flat_view(&h.owner(), &swarm.id).await.unwrap();
    assert_eq!(before.board_groups["a"].runnable, 2);
    assert_eq!(before.board_groups["c"].waiting, 1);
    assert!(!before.board_groups["c"].quiescent);
    api.patch_item(
        &h.owner(),
        &swarm.id,
        &root.id,
        &PatchSwarmItemReq {
            version: root.version,
            status: Some(SwarmItemStatus::Failed),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut db = PgConnection::connect(&h.owner_url).await.unwrap();
    let snap = daimyo_store::machines::board_snapshot(&mut db, swarm.id.as_str(), 0)
        .await
        .unwrap();
    assert_eq!(snap.items.len(), 3);
    let a = &snap.groups["a"];
    assert!(a.settled && !a.quiescent);
    assert_eq!(a.outcome, Some("failed"));
    for g in ["b", "c"] {
        let group = &snap.groups[g];
        assert!(!group.settled && group.quiescent);
        assert_eq!((group.pending, group.impossible, group.waiting), (1, 1, 0));
    }
    let spec=serde_json::from_value(json!({"machine":{"initial":"watch","states":{"watch":{
        "on":[{"event":{"kind":"signal","name":"probe"},"assign":{
            "probe":"board.groups.c.quiescent && board.groups.c.impossible == 1 && !board.groups.c.settled && board.items.exists(i, i.title == 'leaf' && i.dependencyState == 'impossible' && size(i.unsatisfiedBy) == 1)"
        }}]
    }}}})).unwrap();
    api.attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    signal_swarm(&h, &swarm.id, "probe").await;
    until_swarm(&h, &swarm.id, "live projection", |v| {
        v.machine.as_ref().is_some_and(|m| m.data["probe"] == true)
    })
    .await;
    make("later", "c", vec![]).await;
    let after = api.flat_view(&h.owner(), &swarm.id).await.unwrap();
    assert!(!after.board_groups["c"].quiescent);
    assert_eq!(after.board_groups["c"].runnable, 1);
}

#[tokio::test]
async fn named_outbox_receipts_commit_with_work_and_survive_replay() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let api = h.swarms();
    let spec=serde_json::from_value(json!({"machine":{"initial":"watch","states":{"watch":{
        "enter":[
            {"requestBoard":{"title":"one","name":"issued","bind":"one","correlation":"{'id': 42}","input":"{'password':'hidden'}"}},
            {"requestBoardMany":{"items":"[{'key':'b','title':'batch'}]","name":"batch"}},
            {"requestBoard":{"title":"silent"}}
        ],
        "on":[
            {"event":{"kind":"effectEnded","name":"issued"},"when":"event.payload.ok && data.one == event.payload.result.item",
             "actions":[{"settleBoard":{"item":"event.payload.result.item","outcome":"done","result":"{'private':'hidden'}",
                         "name":"finished","correlation":"event.payload.correlation"}}]},
            {"event":{"kind":"effectEnded","name":"batch"},
             "actions":[{"cancelBoard":{"item":"event.payload.result.items.b","name":"finished","reason":"hidden","correlation":"'batch'"}}]},
            {"event":{"kind":"effectEnded","name":"finished"},"assign":{"latest":"event.payload.result.item"}}
        ]
    }}}})).unwrap();
    let machine = api
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    let id = &machine.instance_id;
    let mut db = PgConnection::connect(&h.owner_url).await.unwrap();
    // Refuse the receipt after the item and binding have been written.
    // Nothing from the failed transaction may be visible to a retry.
    sqlx::query(
        "ALTER TABLE machine_inbox ADD CONSTRAINT refuse_end CHECK (kind <> 'effectEnded')",
    )
    .execute(&mut db)
    .await
    .unwrap();
    assert!(daimyo_engine::machine_host::tick(&h.deps).await.is_err());
    assert!(
        api.list_items(&h.owner(), &swarm.id, None, None)
            .await
            .unwrap()
            .is_empty()
    );
    sqlx::query("ALTER TABLE machine_inbox DROP CONSTRAINT refuse_end")
        .execute(&mut db)
        .await
        .unwrap();
    let view = until_swarm(&h, &swarm.id, "both actions complete", |v| {
        v.board.iter().any(|i| i.status == "done") && v.board.iter().any(|i| i.status == "canceled")
    })
    .await;
    assert_eq!(view.board.len(), 3);
    let one = view.machine.unwrap().data["one"].clone();
    let issued = inbox_items(&h, id, "issued").await;
    assert_eq!(issued.len(), 1);
    assert_eq!(
        issued[0].1,
        json!({"correlation":{"id":42},"ok":true,"result":{"item":one},"error":null})
    );
    let batch = inbox_items(&h, id, "batch").await;
    assert_eq!(batch.len(), 1);
    assert!(batch[0].1["correlation"].is_null());
    let finished = inbox_items(&h, id, "finished").await;
    assert_eq!(finished.len(), 2);
    assert_ne!(finished[0].0, finished[1].0);
    assert!(
        finished
            .iter()
            .any(|(_, p)| p["correlation"] == json!({"id":42}) && p["result"]["status"] == "done")
    );
    assert!(finished.iter().any(|(_, p)| p["correlation"] == "batch"
        && p["result"]["item"] == batch[0].1["result"]["items"]["b"]));
    assert!(!format!("{finished:?}").contains("hidden"));
    // Replay the original outbox row with the same journal identity.
    sqlx::query("UPDATE machine_effects SET status='pending' WHERE instance_id=$1 AND effect->'completion'->>'name'='issued'")
        .bind(id).execute(&mut db).await.unwrap();
    for _ in 0..3 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    }
    assert_eq!(inbox_items(&h, id, "issued").await, issued);
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM machine_inbox WHERE instance_id=$1 AND kind='effectEnded'",
    )
    .bind(id)
    .fetch_one(&mut db)
    .await
    .unwrap();
    assert_eq!(count, 4, "no receipt for the unnamed action or the replay");
    assert_eq!(
        api.list_items(&h.owner(), &swarm.id, None, None)
            .await
            .unwrap()
            .len(),
        3
    );
}

#[tokio::test]
async fn only_terminal_outbox_failure_reports_the_pinned_correlation_without_error_text() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let spec=serde_json::from_value(json!({"machine":{"initial":"watch","data":{"initial":{"key":"'first'"}},"states":{"watch":{
        "enter":[{"settleBoard":{"item":"'hidden-error-text'","outcome":"failed","name":"write","correlation":"data.key"}}],
        "on":[{"event":{"kind":"signal","name":"advance"},"assign":{"key":"'later'"}},
              {"event":{"kind":"effectEnded","name":"write"},"assign":{"receipt":"event.payload"}}]
    }}}})).unwrap();
    let machine = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    let id = &machine.instance_id;
    signal_swarm(&h, &swarm.id, "advance").await;
    for _ in 0..4 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
        assert!(inbox_items(&h, id, "write").await.is_empty());
    }
    let v = until_swarm(&h, &swarm.id, "failure receipt", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data.get("receipt").is_some())
    })
    .await;
    let data = v.machine.unwrap().data;
    assert_eq!(data["key"], "later");
    assert_eq!(
        data["receipt"],
        json!({"ok":false,"result":null,"error":{"code":"retries_exhausted","attempts":5},"correlation":"first"})
    );
    assert_eq!(inbox_items(&h, id, "write").await.len(), 1);
    assert_eq!(inbox_items(&h, id, "effectFailed").await.len(), 1);
}

#[tokio::test]
async fn repeated_cancel_reports_already_and_terminal_actions_do_not_wake_the_machine() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let api = h.swarms();
    let item = api
        .create_item(
            &h.owner(),
            &swarm.id,
            &CreateSwarmItem {
                title: "before".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let cancel =
        json!({"cancelBoard":{"item":format!("'{}'",item.id),"name":"canceledItem","mode":"wait"}});
    let spec = serde_json::from_value(json!({"machine":{"initial":"watch","states":{
        "watch":{"enter":[cancel,cancel],"on":[
            {"event":{"kind":"effectEnded","name":"canceledItem",
                      "filter":"has(event.payload.result.already)"},"to":"done",
             "actions":[{"requestBoard":{"title":"after","name":"late"}}]}
        ]},
        "done":{"terminal":true}
    }}}))
    .unwrap();
    let machine = api
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    until_swarm(&h, &swarm.id, "terminal action applied", |v| {
        v.board.iter().any(|i| i.title == "after")
    })
    .await;
    let receipts = inbox_items(&h, &machine.instance_id, "canceledItem").await;
    assert_eq!(receipts.len(), 2);
    assert_eq!(
        receipts[0].1["result"],
        json!({"item":item.id,"mode":"wait"})
    );
    assert_eq!(
        receipts[1].1["result"],
        json!({"item":item.id,"already":"canceled"})
    );
    assert!(
        inbox_items(&h, &machine.instance_id, "late")
            .await
            .is_empty()
    );
}

fn owned_deps(h: &SwarmHarness) -> daimyo_workflow::WorkflowDeps {
    daimyo_workflow::WorkflowDeps {
        store: h.deps.store.share(),
        tasks: Arc::new(NoTasks(h.deps.clone())),
        replica_id: "owned".into(),
        secrets: Arc::new(StaticSecrets::new()),
        http: daimyo_workflow::default_call_http_client(),
        task_issuer: None,
    }
}

async fn start_owned_graph(h: &SwarmHarness, steps: Value, input: Value) -> String {
    use daimyo_store::{workflow_runs, workflows};
    let id = workflow_run(h, "running").await;
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    let spec = json!({"project":h.project,"input":{"schema":{"type":"object"}},"steps":steps});
    serde_json::from_value::<daimyo_types::crd::WorkflowSpec>(spec.clone())
        .unwrap()
        .validate()
        .unwrap();
    workflows::upsert(
        &mut tx,
        h.org.as_str(),
        h.project.as_str(),
        "deploy",
        &spec,
        1,
    )
    .await
    .unwrap();
    let (_, hash) = workflows::get_with_spec_hash(&mut tx, h.org.as_str(), "deploy")
        .await
        .unwrap()
        .unwrap();
    workflow_runs::set_spec_hash(&mut tx, &id, &hash.unwrap())
        .await
        .unwrap();
    sqlx::query("UPDATE workflow_runs SET input=$2 WHERE id=$1")
        .bind(&id)
        .bind(input)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    id
}

#[tokio::test]
async fn owned_step_recovery_and_key_collision_are_atomic() {
    let h = SwarmHarness::new().await;
    let deps = owned_deps(&h);
    let steps = json!([{"id":"pool","swarm":{"wait":false,"key":"'pool'","bootstrap":"input.config","onParentClose":"abandon"}},
        {"id":"pause","timer":{"duration":"1h"}}]);
    let input = json!({"config":{"metadata":{"label":"blue","workflowRunId":"spoof"},"members":[{"agent":"recon","operation":"say"}]}});
    let run = start_owned_graph(&h, steps.clone(), input.clone()).await;
    let mut db = h.deps.store.engine_conn().await.unwrap();
    // Simulate worker loss after create, before recording the first receipt.
    sqlx::raw_sql("CREATE SEQUENCE receipt_probe;
        CREATE FUNCTION crash_step() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF EXISTS (SELECT FROM swarms WHERE id=NEW.swarm_id) THEN PERFORM nextval('receipt_probe'); END IF;
        RAISE EXCEPTION 'lost advance'; END $$;
        CREATE TRIGGER crash_step BEFORE INSERT ON workflow_steps FOR EACH ROW EXECUTE FUNCTION crash_step()").execute(&mut *db).await.unwrap();
    let failure = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        daimyo_workflow::advance_one(&deps, &run),
    )
    .await
    .expect("owner admission must not block")
    .unwrap_err();
    assert_eq!(failure.kind, ProblemKind::Unavailable);
    // Sequence changes survive transaction rollback.
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT is_called FROM receipt_probe")
            .fetch_one(&mut *db)
            .await
            .unwrap()
    );
    assert_eq!(count(&h, "SELECT count(*) FROM swarms").await, 0);
    sqlx::query("DROP TRIGGER crash_step ON workflow_steps")
        .execute(&mut *db)
        .await
        .unwrap();
    let (a, b) = tokio::join!(
        daimyo_workflow::advance_one(&deps, &run),
        daimyo_workflow::advance_one(&deps, &run)
    );
    a.unwrap();
    b.unwrap();
    let row = daimyo_store::workflow_steps::get(&mut db, &run, "steps.pool", 1)
        .await
        .unwrap()
        .unwrap();
    let id = row.swarm_id.as_deref().expect("swarm");
    assert_eq!(row.output, Some(json!({"swarmId":id})));
    let other = start_owned_graph(&h, steps, input).await;
    daimyo_workflow::advance_until_idle(&deps, &other)
        .await
        .unwrap();
    let rejected = daimyo_store::workflow_steps::get(&mut db, &other, "steps.pool", 1)
        .await
        .unwrap()
        .unwrap();
    assert!(rejected.error.unwrap().contains("unused active key"));
    assert_eq!(count(&h, "SELECT count(*) FROM swarms").await, 1);
    let view = h
        .swarms()
        .get(&h.owner(), &id.parse().unwrap())
        .await
        .unwrap();
    assert_eq!(view.owner_run_id.as_deref(), Some(run.as_str()));
    let events = h
        .swarms()
        .recent_events(&h.owner(), &view.id, 20)
        .await
        .unwrap();
    assert_eq!(events[0].payload["onParentClose"], "abandon");
    assert_eq!(events[0].payload["originWorkflowRunId"], run);
    assert_eq!(view.metadata["label"], "blue");
    assert_eq!(view.metadata["workflowRunId"], run);
    assert_eq!(view.members.len(), 1);
    set_run_state(&h, &run, "canceled").await;
    daimyo_engine::swarm::close_owned(&h.deps, Some(&run))
        .await
        .unwrap();
    assert_eq!(
        count(&h, "SELECT count(*) FROM swarms WHERE state='open'").await,
        1
    );
}

#[tokio::test]
async fn owned_step_failed_kickoff_rolls_back_the_entire_bootstrap() {
    let h = SwarmHarness::new().await;
    let deps = owned_deps(&h);
    let run = start_owned_graph(
        &h,
        json!([{"id":"start","swarm":{"wait":false,"members":[{"agent":"recon","operation":"say"}],
        "bootstrap":"input.config","to":["absent"],"prompt":"'begin'"}}]),
        json!({"config":{}}),
    )
    .await;
    daimyo_workflow::advance_until_idle(&deps, &run)
        .await
        .unwrap();
    let mut db = h.deps.store.engine_conn().await.unwrap();
    let row = daimyo_store::workflow_steps::get(&mut db, &run, "steps.start", 1)
        .await
        .unwrap()
        .unwrap();
    assert!(row.error.as_deref().unwrap().contains("absent"), "{row:?}");
    assert_eq!(count(&h, "SELECT count(*) FROM swarms").await, 0);
    assert_eq!(count(&h, "SELECT count(*) FROM sessions").await, 0);
}

#[tokio::test]
async fn owned_step_chain_transfers_swarm_board_and_fence_until_real_end() {
    use daimyo_store::workflow_runs::WorkflowRunState;
    use daimyo_store::{leases, workflow_runs};
    let h = SwarmHarness::new().await;
    let deps = owned_deps(&h);
    let steps = json!([{"id":"flow","machine":{"initial":"input.start","maxTransitions":4,"states":{
        "open":{"enter":[
            {"id":"protect","acquireLease":{"resource":"='intent/' + string(input.intentId)","releaseOn":"chain"}},
            {"id":"local","acquireLease":{"resource":"scratch"}},
            {"id":"pool","swarm":{"wait":false,"members":[{"agent":"recon","operation":"say"}],"to":["recon"],"prompt":"'inspect'"}},
            {"id":"job","board":{"swarm":"steps.pool.output.swarmId","request":{"title":"Inspect","onRunClose":"cancel"}}}
        ],"transitions":[{"to":"transfer","with":"steps.pool.output.swarmId"}]},
        "transfer":{"continue":{"input":"{'start':'finish','pool':state.input}"}},
        "finish":{"return":"input.pool"}
    }}}]);
    let run = start_owned_graph(&h, steps, json!({"start":"open","intentId":42})).await;
    let mut db = h.deps.store.engine_conn().await.unwrap();
    for _ in 0..3 {
        daimyo_workflow::advance_one(&deps, &run).await.unwrap();
    }
    let lease = "SELECT id, fencing_token, holder_instance FROM leases WHERE holder_run_id=$1 AND status='held' AND resource='intent/42'";
    let (grant, token, _) = sqlx::query_as::<_, (String, i64, String)>(lease)
        .bind(&run)
        .fetch_one(&mut *db)
        .await
        .unwrap();
    let recorded: Value = sqlx::query_scalar("SELECT input FROM workflow_steps WHERE workflow_run_id=$1 AND step_type='acquireLease' AND input->>'releaseOn'='chain'")
        .bind(&run).fetch_one(&mut *db).await.unwrap();
    assert_eq!(
        recorded,
        json!({"resource":"intent/42","releaseOn":"chain"})
    );
    let waiter = board_swarm(&h, false).await;
    let spec=serde_json::from_value(json!({"machine":{"initial":"wait","states":{
        "wait":{"enter":[{"acquireLease":{"name":"lock","scope":"project","resource":"intent/42/main","releaseOn":"run"}}],
            "on":[{"event":{"kind":"lease","name":"granted"},"to":"ready","assign":{"token":"event.payload.token"}}]},
        "ready":{"on":[]}
    }}})).unwrap();
    assert_eq!(
        h.swarms()
            .attach_machine(&h.owner(), &waiter.id, &spec)
            .await
            .unwrap()
            .state,
        "wait"
    );
    daimyo_workflow::advance_until_idle(&deps, &run)
        .await
        .unwrap();
    let old = workflow_runs::get(&mut db, &run).await.unwrap().unwrap();
    assert_eq!(old.state, WorkflowRunState::Continued, "{old:?}");
    let next = old.successor_run_id.unwrap();
    let successor = workflow_runs::get(&mut db, &next).await.unwrap().unwrap();
    let pool = successor.input["pool"].as_str().unwrap();
    assert_eq!(
        count(&h, "SELECT count(*) FROM leases WHERE resource='scratch'").await,
        0
    );
    assert_eq!(
        sqlx::query_as::<_, (String, i64, String)>(lease)
            .bind(&next)
            .fetch_one(&mut *db)
            .await
            .unwrap(),
        (grant.clone(), token, format!("workflow:{next}"))
    );
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM workflow_lease_releases WHERE lease_id=$1)"
        )
        .bind(&grant)
        .fetch_one(&mut *db)
        .await
        .unwrap()
    );
    assert!(sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM swarms s JOIN board_items b ON s.id=b.swarm_id WHERE s.id=$1 AND s.owner_run_id=$2 AND b.owner_run_id=$2 AND s.state='open')").bind(pool).bind(&next).fetch_one(&mut *db).await.unwrap());
    let rival = workflow_run(&h, "running").await;
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    assert!(
        leases::acquire_for_run(&mut tx, &rival, "other", "intent/42/main")
            .await
            .unwrap()
            .is_none()
    );
    tx.rollback().await.unwrap();
    // A restarted worker sees the committed transfer. Replaying the old run
    // cannot promote a waiter or close the owned swarm.
    let restarted = owned_deps(&h);
    daimyo_workflow::advance_one(&restarted, &run)
        .await
        .unwrap();
    assert_eq!(
        count(
            &h,
            "SELECT count(*) FROM leases WHERE status='waiting' AND resource='intent/42/main'"
        )
        .await,
        1
    );
    daimyo_workflow::advance_until_idle(&restarted, &next)
        .await
        .unwrap();
    assert_eq!(
        workflow_runs::get(&mut db, &next)
            .await
            .unwrap()
            .unwrap()
            .state,
        WorkflowRunState::Succeeded
    );
    assert_eq!(
        count(
            &h,
            "SELECT count(*) FROM leases WHERE holder_run_id IS NOT NULL"
        )
        .await,
        0
    );
    assert_eq!(
        h.swarms()
            .get(&h.owner(), &pool.parse().unwrap())
            .await
            .unwrap()
            .state,
        daimyo_types::swarm::SwarmState::Closed
    );
    let ready = until_swarm(&h, &waiter.id, "chain lease promoted", |v| {
        v.machine.as_ref().is_some_and(|m| m.state == "ready")
    })
    .await;
    assert!(ready.machine.unwrap().data["token"].as_i64().unwrap() > token);
}

#[tokio::test]
async fn supervision_fault_recover_and_redeliver() {
    use daimyo_engine::machine_host::{DeliverItem, history::Request, tick};
    for version in [1, 2] {
        let h = SwarmHarness::new().await;
        let swarm = board_swarm(&h, false).await;
        let api = h.swarms();
        let owner = h.owner();
        let mut graph = json!({"initial":"waiting","states":{"waiting":{
            "timeout":{"after":"1h","to":"done"},
            "on":[{"event":{"kind":"signal","name":"result","filter":"event.payload.result.outcome == 'ok'"},"to":"done"}]},
            "done":{"terminal":true}}});
        if version == 2 {
            graph["version"] = json!(2);
            graph["allowUntyped"] = json!(true);
            graph["maxLifetime"] = json!("2h");
            // Bypass the static result contract and make the fallback itself
            // incapable of running. Host fault handling must need neither.
            graph["onError"] = json!("broken");
            graph["states"]["broken"] = json!({"terminal":true,"enter":[{"emit":{"name":"broken","input":"data.missing.value"}}]});
        }
        let spec = serde_json::from_value(json!({"machine":graph})).unwrap();
        let view = api.attach_machine(&owner, &swarm.id, &spec).await.unwrap();
        let signal = DeliverItem {
            kind: "signal".into(),
            name: Some("result".into()),
            input: json!({"result":{"work":{"output":{"outcome":"ok"}}}}),
            idempotency_key: "receipt".into(),
        };
        let first = api.deliver(&owner, &swarm.id, &signal).await.unwrap();
        assert_eq!(first.item.status, "dead_letter");
        assert!(
            api.deliver(&owner, &swarm.id, &signal)
                .await
                .unwrap()
                .duplicate
        );
        tick(&h.deps).await.unwrap();
        let stuck = api.machine(&owner, &swarm.id).await.unwrap();
        assert_eq!(
            stuck.status,
            if version == 2 { "faulted" } else { "active" }
        );
        assert!(!stuck.supervision["alerts"].as_array().unwrap().is_empty());
        let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT FROM machine_alerts WHERE instance_id=$1 AND published)"
            )
            .bind(&view.instance_id)
            .fetch_one(&mut conn)
            .await
            .unwrap()
        );
        graph["version"] = json!(2);
        graph["maxLifetime"] = json!("3h");
        graph["allowUntyped"] = json!(true);
        graph["states"]["waiting"]["on"][0]["event"]["filter"] =
            json!("event.payload.result.work.output.outcome == 'ok'");
        let recover = |token| Request::Recover {
            machine: serde_json::from_value(graph.clone()).unwrap(),
            state: "waiting".into(),
            data: json!({}),
            evidence: "verified producer receipt".into(),
            redeliver: vec![first.item.id.clone()],
            token,
        };
        let plan = api
            .execution(&owner, &swarm.id, recover(None))
            .await
            .unwrap();
        api.execution(
            &owner,
            &swarm.id,
            recover(Some(plan["token"].as_str().unwrap().to_owned())),
        )
        .await
        .unwrap();
        let fixed = api.machine(&owner, &swarm.id).await.unwrap();
        assert_eq!(
            fixed.supervision["stateDeadline"],
            view.supervision["stateDeadline"]
        );
        if version == 2 {
            assert_eq!(fixed.supervision["deadline"], view.supervision["deadline"]);
        }
        tick(&h.deps).await.unwrap();
        assert_eq!(
            api.machine(&owner, &swarm.id).await.unwrap().status,
            "completed"
        );
    }
}

#[tokio::test]
async fn supervision_serializes_and_joins_writes_after_ambiguous_dispatch() {
    use daimyo_engine::machine_host::{calls, history::Request};
    let h = SwarmHarness::new().await;
    give_call_grants(&h, "recon").await;
    let api = h.swarms();
    let owner = h.owner();
    let spec=serde_json::from_value(json!({"grantsFrom":"recon","machine":{"version":2,"maxLifetime":"1h","initial":"writing","onError":"done","states":{
        "writing":{"enter":[{"call":{"grant":"api","method":"POST","path":"'/v1/write'","mutation":{"kind":"once","resource":"'scope/document'","operation":"update","inputs":"{'revision': 1}"}}}],
        "timeout":{"after":"30m","to":"done"},"on":[{"event":{"kind":"callEnded"},"to":"done"}]},
        "done":{"terminal":true}}}})).unwrap();
    let a = board_swarm(&h, false).await;
    let b = api
        .create(
            &owner,
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                members: vec![h.member("recon", None, false)],
                idempotency_key: "other".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let first = api.attach_machine(&owner, &a.id, &spec).await.unwrap();
    api.attach_machine(&owner, &b.id, &spec).await.unwrap();
    let fake = FakeCalls {
        fail: 1.into(),
        seen: Default::default(),
    };
    assert!(calls::tick(&h.deps, &fake).await.unwrap());
    assert!(!calls::tick(&h.deps, &fake).await.unwrap());
    let view = api.machine(&owner, &a.id).await.unwrap();
    let op = &view.supervision["operations"][0];
    assert_eq!(
        op["status"], "unknown",
        "{:?} {:?}",
        first.instance_id, view.supervision
    );
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    assert!(calls::tick(&h.deps, &fake).await.unwrap());
    assert_eq!(fake.seen.lock().unwrap()[1].1["method"], "GET");
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    assert_eq!(api.machine(&owner, &a.id).await.unwrap().state, "writing");
    api.close(&owner, &a.id).await.unwrap();
    assert_eq!(api.machine(&owner, &a.id).await.unwrap().status, "draining");
    api.execution(
        &owner,
        &a.id,
        Request::Reconcile {
            effect: op["effect"].as_i64().unwrap(),
            ok: true,
            result: json!({"answer":42}),
            evidence: "observed revision".into(),
        },
    )
    .await
    .unwrap();
    assert!(calls::tick(&h.deps, &fake).await.unwrap());
    assert_eq!(fake.seen.lock().unwrap().len(), 2);
    let joined = api.machine(&owner, &b.id).await.unwrap();
    assert!(
        joined
            .pending
            .iter()
            .any(|i| i.kind == "callEnded" && i.payload["result"]["answer"] == 42)
    );
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    assert_eq!(api.machine(&owner, &a.id).await.unwrap().status, "closed");
}

#[tokio::test]
async fn supervision_probes_never_overlap_and_deadlines_fire_while_faulted() {
    use daimyo_engine::machine_host::{calls, tick};
    let h = SwarmHarness::new().await;
    give_call_grants(&h, "recon").await;
    let api = h.swarms();
    let owner = h.owner();
    let swarm = board_swarm(&h, false).await;
    let spec=serde_json::from_value(json!({"grantsFrom":"recon","machine":{
        "version":2,"maxLifetime":"1h","initial":"watch","onError":"done",
        "states":{"watch":{"enter":[{"call":{"grant":"api","path":"'/v1/status'","every":{"after":"30s","cap":"1m"}}}],
        "timeout":{"after":"20m","to":"done"}},"done":{"terminal":true}}}})).unwrap();
    let view = api.attach_machine(&owner, &swarm.id, &spec).await.unwrap();
    let fake = FakeCalls {
        fail: 0.into(),
        seen: Default::default(),
    };
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let (one, two) = tokio::join!(calls::tick(&h.deps, &fake), calls::tick(&h.deps, &fake));
    assert_ne!(one.unwrap(), two.unwrap());
    assert_eq!(
        sqlx::query("UPDATE machine_effects SET probe_at=now() WHERE probe_at IS NOT NULL")
            .execute(&mut conn)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    sqlx::query("UPDATE machine_instances SET lifetime_at=now() WHERE id=$1")
        .bind(&view.instance_id)
        .execute(&mut conn)
        .await
        .unwrap();
    tick(&h.deps).await.unwrap();
    assert!(calls::tick(&h.deps, &fake).await.unwrap());
    assert!(!calls::tick(&h.deps, &fake).await.unwrap());
    sqlx::query("UPDATE machine_timers SET due_at=now() WHERE instance_id=$1")
        .bind(&view.instance_id)
        .execute(&mut conn)
        .await
        .unwrap();
    tick(&h.deps).await.unwrap();
    let held = api.machine(&owner, &swarm.id).await.unwrap();
    assert_eq!(held.status, "faulted");
    assert_eq!(held.state, "watch");
    assert_eq!(held.supervision["fault"]["code"], "lifetime");
    assert!(held.pending.iter().any(|i| i.kind == "timeout"));
    assert!(held.pending.iter().any(|i| i.kind == "callEnded"));
    assert_eq!(fake.seen.lock().unwrap().len(), 2);
}

/// Deliberately never return the acknowledgement. Dropping the worker's future
/// after this point simulates process loss after the target committed.
struct LostAcknowledgement(tokio::sync::Notify);

#[async_trait::async_trait]
impl daimyo_engine::machine_host::calls::CallExecutor for LostAcknowledgement {
    fn authorize_operation(
        &self,
        _: &GrantSpec,
        _: &str,
    ) -> Result<(), daimyo_types::machine::CallFailure> {
        Ok(())
    }
    async fn call(
        &self,
        _: &daimyo_engine::machine_host::calls::CallCaller,
        _: &[GrantSpec],
        request: &serde_json::Value,
        _: Duration,
    ) -> Result<serde_json::Value, daimyo_types::machine::CallFailure> {
        assert_eq!(request["method"], "POST");
        self.0.notify_one();
        std::future::pending().await
    }
}

#[tokio::test]
async fn supervision_chaos_worker_crash_after_apply_only_probes_and_escalates() {
    use daimyo_engine::machine_host::{calls, tick};
    let h = SwarmHarness::new().await;
    give_call_grants(&h, "recon").await;
    let api = h.swarms();
    let owner = h.owner();
    let swarm = board_swarm(&h, false).await;
    let spec=serde_json::from_value(json!({"grantsFrom":"recon","machine":{"version":2,"maxLifetime":"1h","initial":"writing","onError":"done","states":{
        "writing":{"enter":[{"call":{"grant":"api","method":"POST","path":"'/v1/write'","mutation":{"kind":"once","resource":"'scope/document'","operation":"replace","inputs":"{'revision': 2}"}}}],
        "timeout":{"after":"30m","to":"done"}},"done":{"terminal":true}}}})).unwrap();
    let machine = api.attach_machine(&owner, &swarm.id, &spec).await.unwrap();
    let lost = LostAcknowledgement(tokio::sync::Notify::new());
    tokio::select! {
        result=calls::tick(&h.deps,&lost)=>panic!("early completion {result:?}"),
        ()=lost.0.notified()=>{},
        ()=tokio::time::sleep(Duration::from_secs(5))=>panic!("no dispatch")
    }
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query("UPDATE machine_effects SET claimed_until=now()-interval '1 second' WHERE instance_id=$1 AND status='pending'").bind(&machine.instance_id).execute(&mut conn).await.unwrap();
    let replacement = FakeCalls {
        fail: 0.into(),
        seen: Default::default(),
    };
    assert!(!calls::tick(&h.deps, &replacement).await.unwrap());
    sqlx::query("UPDATE machine_operations SET deadline=now() WHERE instance_id=$1")
        .bind(&machine.instance_id)
        .execute(&mut conn)
        .await
        .unwrap();
    for _ in 0..3 {
        tick(&h.deps).await.unwrap();
        calls::tick(&h.deps, &replacement).await.unwrap();
    }
    let view = api.machine(&owner, &swarm.id).await.unwrap();
    assert_eq!(view.status, "faulted");
    assert_eq!(view.supervision["operations"][0]["status"], "unknown");
    let requests = replacement.seen.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].1["method"], "GET");
}

#[tokio::test]
async fn supervision_retries_serialize_and_join_across_authorized_grants() {
    use daimyo_engine::machine_host::calls;
    struct Target(FakeCalls);
    #[async_trait::async_trait]
    impl calls::CallExecutor for Target {
        fn authorize_operation(
            &self,
            _: &GrantSpec,
            _: &str,
        ) -> Result<(), daimyo_types::machine::CallFailure> {
            Ok(())
        }
        async fn call(
            &self,
            caller: &calls::CallCaller,
            grants: &[GrantSpec],
            request: &serde_json::Value,
            timeout: Duration,
        ) -> Result<serde_json::Value, daimyo_types::machine::CallFailure> {
            if request["method"] == "GET" {
                self.0.seen.lock().unwrap().push((vec![], request.clone()));
                return Ok(json!({}));
            }
            self.0.call(caller, grants, request, timeout).await
        }
    }
    for kind in ["ensure", "deduplicated"] {
        let h = SwarmHarness::new().await;
        give_call_grants(&h, "recon").await;
        let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
        sqlx::query("UPDATE agents SET spec=jsonb_set(spec,'{grants}',(spec->'grants') || jsonb_build_array(jsonb_set(spec#>'{grants,0}','{name}',to_jsonb('other'::text)))) WHERE org_id=$1 AND name='recon'").bind(h.org.as_str()).execute(&mut conn).await.unwrap();
        let api = h.swarms();
        let owner = h.owner();
        let mut instances = vec![];
        for (key, grant, revision) in [
            ("first", "api", 1),
            ("join", "other", 1),
            ("next", "api", 2),
        ] {
            let swarm = api
                .create(
                    &owner,
                    &CreateSwarm {
                        org: h.org.clone(),
                        project: h.project.clone(),
                        members: vec![h.member("recon", None, false)],
                        idempotency_key: key.into(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let spec=serde_json::from_value(json!({"grantsFrom":"recon","machine":{"version":2,"maxLifetime":"1h","initial":"writing","onError":"done",
 "data":{"schema":{"type":"object","properties":{"generation":{"type":"integer"}}},"initial":{"generation":revision.to_string()}},
 "states":{"writing":{"enter":[{"call":{"grant":grant,"method":"POST","path":"'/v1/write'","headers":{"If-Match":"'\"v1\"'"},"retries":1,
 "mutation":{"kind":kind,"resource":"'doc'","operation":"save","inputs":"{'version':1}","generation":"data.generation"}}}],
 "timeout":{"after":"5m","to":"done"},"on":[{"event":{"kind":"callEnded"},"to":"done"}]},"done":{"terminal":true}}}})).unwrap();
            let view = api.attach_machine(&owner, &swarm.id, &spec).await.unwrap();
            assert_eq!(
                view.supervision["waitingFor"]["eventKinds"],
                json!(["callEnded"])
            );
            assert_eq!(
                view.supervision["waitingFor"]["calls"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
            instances.push(view.instance_id);
        }
        let fake = Target(FakeCalls {
            fail: 1.into(),
            seen: Default::default(),
        });
        assert!(calls::tick(&h.deps, &fake).await.unwrap());
        assert!(!calls::tick(&h.deps, &fake).await.unwrap());
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT status FROM machine_operations")
                .fetch_one(&mut conn)
                .await
                .unwrap(),
            "pending"
        );
        calls_due_now(&h).await;
        for _ in 0..3 {
            assert!(calls::tick(&h.deps, &fake).await.unwrap());
        }
        for instance in instances {
            assert!(sqlx::query_scalar::<_,bool>("SELECT (payload->>'ok')::bool FROM machine_inbox WHERE instance_id=$1 AND kind='callEnded'").bind(instance).fetch_one(&mut conn).await.unwrap());
        }
        let seen = fake.0.seen.lock().unwrap();
        let mut keys = vec![];
        for (_, request) in seen.iter() {
            if request["method"] == "POST" {
                keys.push(&request["headers"]["Idempotency-Key"]);
            } else {
                assert_eq!(request["headers"]["If-Match"], "\"v1\"");
            }
        }
        assert_eq!(seen.len(), if kind == "ensure" { 6 } else { 3 });
        assert_eq!(keys.len(), 3);
        assert_eq!(keys[0], keys[1]);
        assert_ne!(keys[1], keys[2]);
    }
}

#[tokio::test]
async fn supervision_broken_fallback_dead_letters_and_recovers_the_engine_receipt() {
    use daimyo_engine::machine_host::{history::Request, tick};
    use daimyo_store::machines;
    for kind in ["board", "callEnded"] {
        let h = SwarmHarness::new().await;
        let api = h.swarms();
        let owner = h.owner();
        let swarm = board_swarm(&h, false).await;
        let mut graph = json!({"version":2,"maxLifetime":"2h","initial":"wait","onError":"broken","allowUntyped":true,"states":{
 "wait":{"timeout":{"after":"1h","to":"done"}},
 "broken":{"terminal":true,"enter":[{"emit":{"name":"bad","input":"data.missing.value"}}]},"done":{"terminal":true}}});
        if kind == "board" {
            // Untyped admission simulates a producer contract bypass.
            graph["states"]["wait"]["on"] = json!([{"event":{"kind":"board","filter":"event.payload.item.result.outcome == 'ok'"},"to":"done"}]);
        }
        let spec = serde_json::from_value(json!({"machine":graph})).unwrap();
        let view = api.attach_machine(&owner, &swarm.id, &spec).await.unwrap();
        let mut tx = h.deps.store.engine_tx().await.unwrap();
        let id = ulid::Ulid::generate().to_string();
        machines::deliver(
            &mut tx,
            &view.instance_id,
            h.org.as_str(),
            &machines::NewItem {
                id: id.clone(),
                kind: kind.into(),
                name: Some("write".into()),
                payload: if kind == "board" {
                    json!({"item":{"result":{"work":{"output":{"outcome":"ok"}}}}})
                } else {
                    json!({"ok":false})
                },
                author_kind: "engine".into(),
                trust: "private".into(),
                sender: None,
                hop: 0,
                dedupe_key: None,
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        tick(&h.deps).await.unwrap();
        let stuck = api.machine(&owner, &swarm.id).await.unwrap();
        assert_eq!(stuck.status, "faulted");
        assert_eq!(stuck.supervision["fault"]["eventId"], id);
        assert!(stuck.supervision["alerts"].as_array().unwrap().len() >= 2);
        let mut conn = h.deps.store.engine_conn().await.unwrap();
        assert_eq!(
            machines::item(&mut conn, &view.instance_id, &id)
                .await
                .unwrap()
                .unwrap()
                .status,
            "dead_letter"
        );
        graph["states"]["wait"]["on"] = if kind == "board" {
            json!([{"event":{"kind":"board","filter":"event.payload.item.result.work.output.outcome == 'ok'"},"to":"done"}])
        } else {
            json!([{"event":{"kind":"callEnded"},"to":"done"}])
        };
        let recover = |token| Request::Recover {
            machine: serde_json::from_value(graph.clone()).unwrap(),
            state: "wait".into(),
            data: json!({}),
            evidence: "checked receipt".into(),
            redeliver: vec![id.clone()],
            token,
        };
        let plan = api
            .execution(&owner, &swarm.id, recover(None))
            .await
            .unwrap();
        api.execution(
            &owner,
            &swarm.id,
            recover(Some(plan["token"].as_str().unwrap().into())),
        )
        .await
        .unwrap();
        tick(&h.deps).await.unwrap();
        assert_eq!(
            api.machine(&owner, &swarm.id).await.unwrap().status,
            "completed"
        );
    }
}

#[tokio::test]
async fn supervision_workflow_members_pin_and_enforce_distinct_results() {
    use daimyo_store::{
        board_members,
        workflow_runs::{self, WorkflowRunState},
    };
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let mut conn = h.deps.store.engine_conn().await.unwrap();
    for alias in ["alpha", "beta"] {
        daimyo_store::workflows::upsert(&mut conn,h.org.as_str(),h.project.as_str(),alias,&json!({"project":h.project.as_str(),"input":{"schema":{"type":"object"}},"steps":[{"id":alias,"timer":{"until":"'2999-01-01T00:00:00Z'"}}]}),1).await.unwrap();
        add_workflow_member(&h, swarm.id.as_str(), alias, alias).await;
    }
    let spec=serde_json::from_value(json!({"machine":{"version":2,"maxLifetime":"1h","initial":"wait","onError":"done",
 "workflowOutputs":{"alpha":{"type":"boolean"},"beta":{"type":"string"}},
 "actionGroups":{"batch":{"actions":[{"requestBoardMany":{"items":"[{'title':'A','key':'a','assignee':'alpha'},{'title':'B','key':'b','assignee':'beta'}]","bind":"items"}}]}},
 "states":{"wait":{"timeout":{"after":"30m","to":"done"},"enter":[{"use":{"group":"batch"}}]},"done":{"terminal":true}}}})).unwrap();
    h.swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    let view = until_swarm(&h, &swarm.id, "workflow fanout", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data.get("items").is_some())
    })
    .await;
    assert_eq!(
        view.machine.unwrap().supervision["waitingFor"]["boardItems"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    for (alias, expected) in [("alpha", "done"), ("beta", "failed")] {
        let (id, schema): (String, serde_json::Value) = sqlx::query_as(
            "SELECT id,result_schema FROM board_items WHERE swarm_id=$1 AND assignee=$2",
        )
        .bind(swarm.id.as_str())
        .bind(alias)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(schema["required"], json!([alias]));
        let run = workflow_run(&h, "running").await;
        let mut tx = h.deps.store.engine_tx().await.unwrap();
        board_members::bind_run(&mut tx, &id, &run).await.unwrap();
        let output = json!({(alias):{"output":true}});
        assert!(
            workflow_runs::transition(
                &mut tx,
                &run,
                WorkflowRunState::Running,
                WorkflowRunState::Succeeded,
                None,
                Some(&output),
                true
            )
            .await
            .unwrap()
        );
        let (status, result): (String, Option<serde_json::Value>) =
            sqlx::query_as("SELECT status,result FROM board_items WHERE id=$1")
                .bind(id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(status, expected);
        assert_eq!(result.is_some(), expected == "done");
        tx.commit().await.unwrap();
    }
}

#[tokio::test]
async fn supervision_drain_fences_lost_dispatch_and_preserves_the_resource() {
    use daimyo_engine::machine_host::{calls, history::Request};
    let h = SwarmHarness::new().await;
    give_call_grants(&h, "recon").await;
    let api = h.swarms();
    let owner = h.owner();
    let swarm = board_swarm(&h, false).await;
    let graph = json!({"version":2,"maxLifetime":"1h","initial":"writing","onError":"done","states":{
 "writing":{"enter":[{"call":{"grant":"api","method":"POST","path":"'/v1/write'","mutation":{"kind":"deduplicated","resource":"'doc'","operation":"save","inputs":"1"}}}],
 "timeout":{"after":"30m","to":"done"}},"done":{"terminal":true}}});
    let spec = serde_json::from_value(json!({"machine":graph,"grantsFrom":"recon"})).unwrap();
    api.attach_machine(&owner, &swarm.id, &spec).await.unwrap();
    let lost = LostAcknowledgement(tokio::sync::Notify::new());
    tokio::select! {
    result=calls::tick(&h.deps,&lost)=>panic!("early completion {result:?}"),
    ()=lost.0.notified()=>{},
    ()=tokio::time::sleep(Duration::from_secs(5))=>panic!("no dispatch")
    }
    let recover = |token| Request::Recover {
        machine: serde_json::from_value(graph.clone()).unwrap(),
        state: "writing".into(),
        data: json!({}),
        redeliver: vec![],
        evidence: "awaiting remote proof".into(),
        token,
    };
    assert!(
        api.execution(&owner, &swarm.id, recover(None))
            .await
            .is_err()
    );
    let held = api
        .execution(&owner, &swarm.id, Request::Drain)
        .await
        .unwrap();
    assert_eq!(held["operations"][0]["status"], "unknown");
    let plan = api
        .execution(&owner, &swarm.id, recover(None))
        .await
        .unwrap();
    api.execution(
        &owner,
        &swarm.id,
        recover(Some(plan["token"].as_str().unwrap().into())),
    )
    .await
    .unwrap();
    let live = api.machine(&owner, &swarm.id).await.unwrap();
    assert_eq!(live.supervision["operations"], held["operations"]);
    assert!(!calls::tick(&h.deps, &lost).await.unwrap());
}

#[tokio::test]
async fn supervision_board_failure_needs_only_one_handler_even_with_a_named_receipt() {
    for (kind, name) in [("effectEnded", "write"), ("board", "effectFailed")] {
        let h = SwarmHarness::new().await;
        let swarm = board_swarm(&h, false).await;
        let spec=serde_json::from_value(json!({"machine":{"version":2,"maxLifetime":"1h","initial":"watch","states":{
            "watch":{"timeout":{"after":"20m","to":"done"},
            "enter":[{"settleBoard":{"item":"'missing'","outcome":"failed","name":"write"}}],
            "on":[{"event":{"kind":kind,"name":name},"assign":{"seen":"true"}}]},"done":{"terminal":true}
        }}})).unwrap();
        let view = h
            .swarms()
            .attach_machine(&h.owner(), &swarm.id, &spec)
            .await
            .unwrap();
        let result = until_swarm(&h, &swarm.id, "failure handler", |v| {
            v.machine.as_ref().is_some_and(|m| m.data["seen"] == true)
        })
        .await;
        assert_eq!(result.machine.unwrap().status, "active");
        assert_eq!(inbox_items(&h, &view.instance_id, "write").await.len(), 1);
    }
}

#[tokio::test]
async fn supervision_exhausted_ambiguity_keeps_reservation_until_evidence() {
    use daimyo_engine::machine_host::{calls, history::Request};
    let h = SwarmHarness::new().await;
    give_call_grants(&h, "recon").await;
    let api = h.swarms();
    let owner = h.owner();
    let mut ids = vec![];
    for key in ["one", "two"] {
        let swarm = api
            .create(
                &owner,
                &CreateSwarm {
                    org: h.org.clone(),
                    project: h.project.clone(),
                    members: vec![h.member("recon", None, false)],
                    idempotency_key: key.into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let spec=serde_json::from_value(json!({"grantsFrom":"recon","machine":{
            "version":2,"maxLifetime":"1h","initial":"writing","onError":"done","states":{
                "writing":{"enter":[{"call":{"grant":"api","method":"POST","path":"'/v1/write'","body":format!("'{key}'"),"retries":1,
                    "mutation":{"kind":"deduplicated","resource":"'doc'","operation":"save","inputs":"1"}}}],
                    "timeout":{"after":"5m","to":"done"}},"done":{"terminal":true}}}})).unwrap();
        api.attach_machine(&owner, &swarm.id, &spec).await.unwrap();
        ids.push(swarm.id);
    }
    let fake = FakeCalls {
        fail: 2.into(),
        seen: Default::default(),
    };
    for _ in 0..2 {
        calls_due_now(&h).await;
        assert!(calls::tick(&h.deps, &fake).await.unwrap());
    }
    assert!(!calls::tick(&h.deps, &fake).await.unwrap());
    let view = api.machine(&owner, &ids[0]).await.unwrap();
    assert!(!view.pending.iter().any(|i| i.kind == "callEnded"));
    let op = &view.supervision["operations"][0];
    assert_eq!(op["status"], "unknown");
    api.execution(
        &owner,
        &ids[0],
        Request::Reconcile {
            effect: op["effect"].as_i64().unwrap(),
            ok: true,
            result: json!({}),
            evidence: "verified".into(),
        },
    )
    .await
    .unwrap();
    assert!(calls::tick(&h.deps, &fake).await.unwrap());
    let other = api.machine(&owner, &ids[1]).await.unwrap();
    assert_eq!(other.supervision["fault"]["code"], "operationConflict");
    assert_eq!(fake.seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn workflow_member_settlement_publishes_the_item_and_wakes_the_controller_once() {
    use daimyo_store::{
        board_members,
        log_wake::LogWake,
        workflow_runs::{self, WorkflowRunState},
    };
    use daimyo_types::{
        events::{CloudEvent, swarm_subject},
        ids::SwarmItemId,
    };
    for (case, expected) in [
        ("succeeded", "done"),
        ("failed", "failed"),
        ("timed_out", "failed"),
        ("canceled", "canceled"),
        ("schema", "failed"),
        ("admission", "failed"),
        ("removed", "failed"),
        ("faulted", "done"),
    ] {
        let h = SwarmHarness::new().await;
        let api = h.swarms();
        let mut db = h.deps.store.engine_conn().await.unwrap();
        let swarm = board_swarm(&h, false).await;
        let sid = swarm.id.as_str();
        add_workflow_member(&h, sid, "worker", "deploy").await;
        let spec = serde_json::from_value(json!({"machine":{"initial":"waiting","states":{
            "waiting":{"on":[
                {"event":{"kind":"board","name":"done"},"assign":{"observed":"event.payload.item.result.build.output"},"to":"received"},
                {"event":{"kind":"board","name":"failed"},"assign":{"observed":"event.payload.item.failure.reason"},"to":"received"},
                {"event":{"kind":"board","name":"canceled"},"assign":{"observed":"event.payload.item.cancelReason"},"to":"received"}
            ]},"received":{"on":[]}
        }}})).unwrap();
        let machine = api
            .attach_machine(&h.owner(), &swarm.id, &spec)
            .await
            .unwrap();
        let id = SwarmItemId::generate();
        let schema = (case == "schema").then(|| json!({"type":"string"}));
        sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,assignee,created_by,
            item_key,item_group,input,metadata,result_schema) VALUES($1,$2,$3,'Build','open','worker',
            'owner','key','batch','{\"x\":null}','{\"tag\":null}',$4)")
            .bind(id.as_str()).bind(sid).bind(h.org.as_str()).bind(schema).execute(&mut *db).await.unwrap();
        let run = workflow_run(&h, "running").await;
        if !matches!(case, "removed" | "admission") {
            board_members::bind_run(&mut db, id.as_str(), &run)
                .await
                .unwrap();
        }
        let mut wake = LogWake::work(&h.deps.store, &format!("swarm:{sid}"));
        let mut tx = h.deps.store.engine_tx().await.unwrap();
        if case == "faulted" {
            sqlx::query("UPDATE machine_instances SET status='faulted',fault='{}' WHERE id=$1")
                .bind(&machine.instance_id)
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        sqlx::query("UPDATE machine_instances SET needs_pump=false WHERE id=$1")
            .bind(&machine.instance_id)
            .execute(&mut *tx)
            .await
            .unwrap();
        let output = json!({"build":{"output":{"ok":true,"note":null}}});
        match case {
            "removed" => assert!(board_members::remove(&mut tx, sid, "worker").await.unwrap()),
            "admission" => board_members::refuse(&mut tx, id.as_str(), "denied")
                .await
                .unwrap(),
            "schema" => assert!(
                workflow_runs::transition(
                    &mut tx,
                    &run,
                    WorkflowRunState::Running,
                    WorkflowRunState::Succeeded,
                    None,
                    Some(&output),
                    true
                )
                .await
                .unwrap()
            ),
            _ => {
                sqlx::query(
                    "UPDATE workflow_runs SET state=$2,output=$3,ended_at=now() WHERE id=$1",
                )
                .bind(&run)
                .bind(if case == "faulted" { "succeeded" } else { case })
                .bind(&output)
                .execute(&mut *tx)
                .await
                .unwrap();
            }
        }
        // Replay and a late refusal must both lose to the first completion.
        sqlx::query("UPDATE workflow_runs SET state=state WHERE id=$1")
            .bind(&run)
            .execute(&mut *tx)
            .await
            .unwrap();
        board_members::refuse(&mut tx, id.as_str(), "late")
            .await
            .unwrap();
        let rows: Vec<(i64, serde_json::Value, String, String, bool)> = sqlx::query_as(
            "SELECT e.seq,e.payload,i.name,i.dedupe_key,m.needs_pump FROM swarm_events e
             JOIN machine_instances m ON m.id=$2 JOIN machine_inbox i ON i.instance_id=m.id
               AND i.payload=e.payload AND i.kind='board'
             WHERE e.swarm_id=$1 AND e.kind='swarm.item' AND e.payload->'item'->>'id'=$3",
        )
        .bind(sid)
        .bind(&machine.instance_id)
        .bind(id.as_str())
        .fetch_all(&mut *tx)
        .await
        .unwrap();
        assert_eq!(rows.len(), 1, "{case}");
        let (seq, payload, name, key, pump) = &rows[0];
        assert_eq!(name, expected);
        assert_eq!(key, &format!("swarm-event:{seq}"));
        assert!(*pump);
        tx.commit().await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), wake.changed())
            .await
            .unwrap();
        let item = api.get_item(&h.owner(), &swarm.id, &id).await.unwrap();
        assert_eq!(*payload, json!({"action":"updated","item":item}), "{case}");
        let envelopes:Vec<serde_json::Value>=sqlx::query_scalar(
            "SELECT event FROM outbox WHERE subject=$1 AND event->'data'->'payload'->'item'->>'id'=$2")
            .bind(swarm_subject(&h.org,&h.project,&swarm.id)).bind(id.as_str()).fetch_all(&mut *db).await.unwrap();
        assert_eq!(envelopes.len(), 1);
        let ce: CloudEvent = serde_json::from_value(envelopes[0].clone()).unwrap();
        assert_eq!(ce.sequence, *seq);
        assert_eq!(ce.r#type, "daimyo.swarm.v1");
        assert_eq!(ce.data["payload"], *payload);
        if case == "faulted" {
            continue;
        }
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
        let current = api
            .flat_view(&h.owner(), &swarm.id)
            .await
            .unwrap()
            .machine
            .unwrap();
        assert_eq!(current.state, "received", "{case}");
        assert_eq!(
            current.data["observed"],
            match case {
                "succeeded" => output["build"]["output"].clone(),
                "canceled" => json!("run canceled"),
                "schema" | "admission" => json!("member_refused"),
                "removed" => json!("member_unavailable"),
                _ => json!(format!("run_{case}")),
            }
        );
    }
}

#[tokio::test]
async fn workflow_member_item_view_preserves_fields_without_optional_json() {
    let h = SwarmHarness::new().await;
    let mut db = h.deps.store.engine_conn().await.unwrap();
    let view: serde_json::Value = sqlx::query_scalar(
        "SELECT board_member_item_view(jsonb_populate_record(NULL::board_items, $1))",
    )
    .bind(json!({"id":"example","status":"done","blocked_by":[]}))
    .fetch_one(&mut *db)
    .await
    .unwrap();
    assert_eq!(view["id"], "example");
    assert_eq!(view["status"], "done");
    assert!(view.get("result").is_none());
}

#[tokio::test]
async fn workflow_member_completion_waits_for_the_swarm_before_locking_the_item() {
    use daimyo_store::{board_members, swarms};
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let run = workflow_run(&h, "running").await;
    let id = daimyo_types::ids::SwarmItemId::generate();
    let mut db = h.deps.store.engine_conn().await.unwrap();
    sqlx::query(
        "INSERT INTO board_items(id,swarm_id,org_id,title,status,assignee,created_by,result_schema)
        VALUES($1,$2,$3,'Build','open','worker','owner','{\"type\":\"string\"}')",
    )
    .bind(id.as_str())
    .bind(swarm.id.as_str())
    .bind(h.org.as_str())
    .execute(&mut *db)
    .await
    .unwrap();
    board_members::bind_run(&mut db, id.as_str(), &run)
        .await
        .unwrap();

    for schema_check in [false, true] {
        let mut host = h.deps.store.engine_tx().await.unwrap();
        swarms::lock(&mut host, &swarm.id).await.unwrap().unwrap();
        let mut worker = h.deps.store.engine_tx().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *worker)
            .await
            .unwrap();
        let finish = async {
            use daimyo_store::workflow_runs::{WorkflowRunState, transition};
            if schema_check {
                transition(
                    &mut worker,
                    &run,
                    WorkflowRunState::Running,
                    WorkflowRunState::Succeeded,
                    None,
                    Some(&json!(42)),
                    true,
                )
                .await
                .unwrap();
            } else {
                sqlx::query("UPDATE workflow_runs SET state='failed',ended_at=now() WHERE id=$1")
                    .bind(&run)
                    .execute(&mut *worker)
                    .await
                    .unwrap();
            }
            worker.rollback().await.unwrap();
        };
        let inspect = async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT pg_backend_pid()=ANY(pg_blocking_pids($1))",
            )
            .bind(pid)
            .fetch_one(&mut *host)
            .await
            .unwrap()
            {
                tokio::task::yield_now().await;
            }
            sqlx::query("SELECT FROM board_items WHERE id=$1 FOR UPDATE NOWAIT")
                .bind(id.as_str())
                .fetch_one(&mut *host)
                .await
                .unwrap();
            host.commit().await.unwrap();
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(finish, inspect)
        })
        .await
        .unwrap();
    }
    let events: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM swarm_events WHERE swarm_id=$1 AND kind='swarm.item'",
    )
    .bind(swarm.id.as_str())
    .fetch_one(&mut *db)
    .await
    .unwrap();
    assert_eq!(events, 0, "rolled back settlements must not publish");
}

#[tokio::test]
async fn removed_workflow_member_is_skipped_unless_named_on_upgrade() {
    use daimyo_engine::machine_host::history::Request;

    struct WorkflowStartAuthz;

    #[async_trait::async_trait]
    impl daimyo_workflow::AuthzSource for WorkflowStartAuthz {
        async fn authorizer(
            &self,
            _org: &OrgName,
        ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
            Ok(Arc::new(
                Authorizer::new(&[(
                    "org-workflow-start".to_owned(),
                    r#"permit(principal, action == Action::"workflow::start", resource is Workflow);"#
                        .to_owned(),
                )])
                .expect("policies validate"),
            ))
        }
    }

    let h = SwarmHarness::new().await;
    let api = h.swarms();
    let owner = h.owner();
    let swarm = board_swarm(&h, false).await;
    let mut conn = h.deps.store.engine_conn().await.unwrap();
    for (alias, workflow) in [("measure", "cicada-measure"), ("rollout", "cicada-rollout")] {
        daimyo_store::workflows::upsert(
            &mut conn,
            h.org.as_str(),
            h.project.as_str(),
            workflow,
            &json!({
                "project": h.project.as_str(),
                "input": {"schema": {"type": "object"}},
                "steps": [{"id": alias, "timer": {"until": "'2999-01-01T00:00:00Z'"}}]
            }),
            1,
        )
        .await
        .unwrap();
        add_workflow_member(&h, swarm.id.as_str(), alias, workflow).await;
    }

    let fanout = json!({
        "version": 2,
        "maxLifetime": "1h",
        "initial": "wait",
        "onError": "done",
        "workflowOutputs": {
            "measure": {"type": "boolean"},
            "rollout": {"type": "string"}
        },
        "states": {
            "wait": {
                "timeout": {"after": "30m", "to": "done"},
                "enter": [{
                    "requestBoardMany": {
                        "items": "[{'title':'Measure','key':'m','assignee':'measure'}]",
                        "bind": "items"
                    }
                }]
            },
            "done": {"terminal": true}
        }
    });
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec =
        serde_json::from_value(json!({"machine": fanout})).unwrap();
    api.attach_machine(&owner, &swarm.id, &spec).await.unwrap();
    until_swarm(&h, &swarm.id, "workflow fanout", |v| {
        v.machine
            .as_ref()
            .is_some_and(|m| m.data.get("items").is_some())
    })
    .await;
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();

    sqlx::query("DELETE FROM workflows WHERE org_id = $1 AND name = $2")
        .bind(h.org.as_str())
        .bind("cicada-rollout")
        .execute(&mut *conn)
        .await
        .unwrap();

    let upgrade = |machine, token| Request::Upgrade {
        machine: serde_json::from_value(machine).unwrap(),
        token,
    };

    // Unaddressed missing workflow member: preview and commit both succeed.
    let mut next = fanout.clone();
    next["maxLifetime"] = json!("2h");
    let preview = api
        .execution(&owner, &swarm.id, upgrade(next.clone(), None))
        .await
        .expect("preview skips removed workflow member");
    let token = preview["token"].as_str().unwrap().to_owned();
    api.execution(&owner, &swarm.id, upgrade(next, Some(token)))
        .await
        .expect("commit skips removed workflow member");

    // A dynamic `=` assignee does not name the removed member either.
    let dynamic_assignee = json!({
        "version": 2,
        "maxLifetime": "2h",
        "initial": "wait",
        "onError": "done",
        "workflowOutputs": {
            "measure": {"type": "boolean"},
            "rollout": {"type": "string"}
        },
        "states": {
            "wait": {
                "timeout": {"after": "30m", "to": "done"},
                "enter": [{
                    "requestBoard": {
                        "title": "Dynamic",
                        "assignee": "='measure'"
                    }
                }]
            },
            "done": {"terminal": true}
        }
    });
    api.execution(&owner, &swarm.id, upgrade(dynamic_assignee, None))
        .await
        .expect("dynamic assignee skips removed workflow member");

    let assert_named_refusal = |err: daimyo_types::problem::Problem| {
        assert_eq!(err.kind, ProblemKind::InvalidInput);
        let detail = err.detail.expect("refusal detail");
        assert!(
            detail.contains("workflow member definition missing"),
            "unexpected detail: {detail}"
        );
        assert!(detail.contains("rollout"), "missing alias: {detail}");
        assert!(
            detail.contains("cicada-rollout"),
            "missing workflow: {detail}"
        );
        assert!(
            detail.contains(h.org.as_str()),
            "missing organization: {detail}"
        );
    };

    // Literal `assignee: rollout` refuses and names alias, workflow and org.
    let literal = json!({
        "version": 2,
        "maxLifetime": "2h",
        "initial": "wait",
        "onError": "done",
        "workflowOutputs": {
            "measure": {"type": "boolean"},
            "rollout": {"type": "string"}
        },
        "states": {
            "wait": {
                "timeout": {"after": "30m", "to": "done"},
                "enter": [{
                    "requestBoard": {
                        "title": "Rollout",
                        "assignee": "rollout"
                    }
                }]
            },
            "done": {"terminal": true}
        }
    });
    let err = api
        .execution(&owner, &swarm.id, upgrade(literal, None))
        .await
        .expect_err("literal assignee must refuse missing workflow member");
    assert_named_refusal(err);

    // Declared `workflowMemberOutputs.rollout` refuses even with no
    // requestBoardMany, no `=` assignee, and no literal `rollout` assignee.
    let declared_only = json!({
        "version": 2,
        "maxLifetime": "2h",
        "initial": "wait",
        "onError": "done",
        "workflowMemberOutputs": {
            "rollout": {"rollout": {"type": "string"}}
        },
        "states": {
            "wait": {
                "timeout": {"after": "30m", "to": "done"}
            },
            "done": {"terminal": true}
        }
    });
    let err = api
        .execution(&owner, &swarm.id, upgrade(declared_only, None))
        .await
        .expect_err("declared workflowMemberOutputs must refuse missing workflow member");
    assert_named_refusal(err);

    // Dispatching an item assigned to the skipped member fails as member_refused.
    let item = api
        .create_item(
            &owner,
            &swarm.id,
            &CreateSwarmItem {
                title: "deploy".into(),
                description: String::new(),
                assignee: Some("rollout".into()),
                blocked_by: Vec::new(),
                wake_on_unblock: None,
                metadata: None,
                input: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let admission = daimyo_workflow::WorkflowAdmission::new(
        Arc::new(daimyo_workflow::WorkflowDeps {
            store: h.deps.store.share(),
            tasks: Arc::new(NoTasks(h.deps.clone())),
            replica_id: "test".to_owned(),
            secrets: Arc::new(StaticSecrets::new()),
            http: daimyo_workflow::default_call_http_client(),
            task_issuer: None,
        }),
        Arc::new(WorkflowStartAuthz),
    );
    let moved = daimyo_workflow::board_members::dispatch_once(&admission)
        .await
        .unwrap();
    assert!(moved >= 1);
    let (status, failure): (String, Option<Value>) =
        sqlx::query_as("SELECT status, failure FROM board_items WHERE id = $1")
            .bind(item.id.as_str())
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(status, "failed");
    let failure = failure.expect("failure payload");
    assert_eq!(failure["reason"], "member_refused");
    assert_eq!(failure["detail"], "workflow cicada-rollout does not exist");
}

#[tokio::test]
async fn one_pump_consumes_its_wake_but_keeps_a_delivery_from_an_earlier_decision() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let spec = serde_json::from_value(json!({"machine":{"initial":"ready","states":{
        "ready":{"on":[{"event":{"kind":"signal","name":"go"},"to":"next",
            "actions":[{"acquireLease":{"name":"deploy","resource":"env/staging","scope":"swarm","releaseOn":"run"}}]}]},
        "next":{"on":[{"event":{"kind":"signal","name":"again"},"to":"waiting"}]},
        "waiting":{"on":[{"event":{"kind":"lease","name":"granted"},"to":"ready"}]}
    }}})).unwrap();
    let id = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap()
        .instance_id;
    // Settle both signals in one pump. The grant is delivered by applying
    // the first decision, after the pump has read its inbox.
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    for name in ["go", "again"] {
        daimyo_store::machines::deliver(
            &mut tx,
            &id,
            ORG,
            &daimyo_store::machines::NewItem {
                id: ulid::Ulid::generate().to_string(),
                kind: "signal".into(),
                name: Some(name.into()),
                payload: json!({}),
                author_kind: "engine".into(),
                trust: "private".into(),
                sender: None,
                hop: 0,
                dedupe_key: None,
            },
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    for (state, awake) in [("waiting", true), ("ready", false)] {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
        let machine = daimyo_store::machines::get(&mut conn, &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(machine.state, state);
        assert_eq!(machine.needs_pump, awake, "{state}");
    }
}

#[tokio::test]
async fn parked_events_past_pending_limit_never_starve_or_livelock() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {
            "initial": "waiting",
            "states": {
                "waiting": {
                    "messages": "defer",
                    "on": [
                        {"event": {"kind": "board", "name": "done"}, "to": "done"},
                        {"event": {"kind": "signal", "name": "listen"}, "to": "listening"}
                    ]
                },
                "listening": {
                    "on": [
                        {"event": {"kind": "external", "name": "pushes"}, "to": "heard"}
                    ]
                },
                "heard": {"terminal": true},
                "done": {"terminal": true}
            }
        }
    }))
    .unwrap();
    let attached = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    let instance_id = attached.instance_id;

    // Seed more than PENDING_LIMIT (256) parked external items ahead of any
    // runnable event.
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    for i in 0..270 {
        daimyo_store::machines::deliver(
            &mut tx,
            &instance_id,
            ORG,
            &daimyo_store::machines::NewItem {
                id: ulid::Ulid::generate().to_string(),
                kind: "external".into(),
                name: Some("gitlab".into()),
                payload: json!({"i": i}),
                author_kind: "service".into(),
                trust: "external".into(),
                sender: Some("trigger:gitlab".into()),
                hop: 0,
                dedupe_key: Some(format!("gitlab:{i}")),
            },
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();

    // When nothing runnable follows the parked prefix, pump clears needs_pump
    // instead of spinning forever.
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let inst = daimyo_store::machines::get(&mut conn, &instance_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !inst.needs_pump,
        "parked prefix must not livelock needs_pump"
    );

    // A runnable board/done arriving behind all 270 parked rows is still seen
    // and processed immediately.
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    daimyo_store::machines::deliver(
        &mut tx,
        &instance_id,
        ORG,
        &daimyo_store::machines::NewItem {
            id: ulid::Ulid::generate().to_string(),
            kind: "board".into(),
            name: Some("done".into()),
            payload: json!({"item": {"status": "done"}}),
            author_kind: "engine".into(),
            trust: "private".into(),
            sender: None,
            hop: 0,
            dedupe_key: Some("board-done:after-270".into()),
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let inst = daimyo_store::machines::get(&mut conn, &instance_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inst.state, "done");

    // An external event handled in a later state stays deferred while in
    // `waiting`, then is consumed once the machine transitions to `listening`.
    let swarm2 = h
        .swarms()
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                idempotency_key: "k-deferred-ext".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let attached2 = h
        .swarms()
        .attach_machine(&h.owner(), &swarm2.id, &spec)
        .await
        .unwrap();
    let inst2 = attached2.instance_id;
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    daimyo_store::machines::deliver(
        &mut tx,
        &inst2,
        ORG,
        &daimyo_store::machines::NewItem {
            id: ulid::Ulid::generate().to_string(),
            kind: "external".into(),
            name: Some("pushes".into()),
            payload: json!({"ok": true}),
            author_kind: "service".into(),
            trust: "external".into(),
            sender: None,
            hop: 0,
            dedupe_key: Some("push:1".into()),
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    assert_eq!(
        daimyo_store::machines::pending_count(&mut conn, &inst2)
            .await
            .unwrap(),
        1,
        "external event handled in another state stays pending"
    );
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    daimyo_store::machines::deliver(
        &mut tx,
        &inst2,
        ORG,
        &daimyo_store::machines::NewItem {
            id: ulid::Ulid::generate().to_string(),
            kind: "signal".into(),
            name: Some("listen".into()),
            payload: json!({}),
            author_kind: "user".into(),
            trust: "private".into(),
            sender: None,
            hop: 0,
            dedupe_key: Some("sig:listen".into()),
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let inst2_row = daimyo_store::machines::get(&mut conn, &inst2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inst2_row.state, "heard");
}

#[tokio::test]
async fn closing_a_swarm_without_closing_handler_leaves_no_pending_inbox() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let spec: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {
            "initial": "waiting",
            "states": {"waiting": {"on": []}}
        }
    }))
    .unwrap();
    let attached = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    h.swarms().close(&h.owner(), &swarm.id).await.unwrap();
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    assert_eq!(
        daimyo_store::machines::pending_count(&mut conn, &attached.instance_id)
            .await
            .unwrap(),
        0
    );
    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT status, reason FROM machine_inbox WHERE instance_id = $1 AND kind = 'external' AND name = 'closing'",
    )
    .bind(&attached.instance_id)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        row,
        ("rejected".to_owned(), Some("host closing".to_owned()))
    );
}

#[derive(Clone, Copy, PartialEq)]
enum Service {
    Linked,
    Unclaimed,
    NoLink,
    OtherItem,
    Reassigned,
    Late,
    Legacy,
}

async fn delegated_wait(hours: i64, service: Service, cancel: bool) {
    use daimyo_store::lease_groups::{self, Standing};
    use daimyo_types::ids::TaskId;
    use tracing_subscriber::prelude::*;
    let capture = support::log::LogCapture::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let mut h = SwarmHarness::new().await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query("UPDATE orgs SET spec=spec || $1")
        .bind(
            json!({"leaseGroups":{"agents":{"capacity":1,"projects":[PROJECT],"lifetime":"turn"}}}),
        )
        .execute(&mut conn)
        .await
        .unwrap();
    let linked = !matches!(service, Service::Legacy | Service::NoLink);
    let mut turn = json!({"input":"{'work':true}"});
    if linked {
        turn["item"] = json!("event.payload.item.id");
    }
    give_auth_a_machine(
        &h,
        json!({"initial":"idle","states":{"idle":{"messages":"defer","on":[
            {"event":{"kind":"board","name":"created"},"actions":[{"runTurn":turn}]}
        ]}}}),
    )
    .await;
    let swarm = board_swarm(&h, false).await;
    let mut request = json!({"title":"review","bind":"request"});
    if service != Service::Unclaimed {
        request["assignee"] = json!("auth");
    }
    let mut timeout = json!({"after":format!("{hours}h"),"to":"expired"});
    if service != Service::Legacy {
        timeout["awaitsItem"] = json!(if service == Service::OtherItem {
            "'other'"
        } else {
            "has(data.request) ? data.request : ''"
        });
    }
    let spec = serde_json::from_value(json!({"machine":{"initial":"waiting","states":{
        "waiting":{"enter":[{"requestBoard":request}],"timeout":timeout},"expired":{}
    }}}))
    .unwrap();
    h.swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    let auth = &swarm
        .members
        .iter()
        .find(|m| m.alias == "auth")
        .unwrap()
        .session_id;
    for _ in 0..10 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    }
    let parent = h.swarms().machine(&h.owner(), &swarm.id).await.unwrap();
    let item = parent.data["request"].as_str().unwrap();
    let id = &parent.instance_id;
    let mut task = None;
    if service != Service::Unclaimed {
        let worker = h.sessions().machine(&h.owner(), auth).await.unwrap();
        assert_eq!(worker.served_item_id.as_deref(), linked.then_some(item));
        let t: TaskId = worker.turn_task.unwrap().parse().unwrap();
        assert_eq!(
            lease_groups::stand(&mut conn, &t).await.unwrap(),
            Standing::Wait
        );
        if service == Service::Reassigned {
            sqlx::query("UPDATE board_items SET assignee='recon' WHERE id=$1")
                .bind(item)
                .execute(&mut conn)
                .await
                .unwrap();
        }
        task = Some(t);
    }
    let mut tx = conn.begin().await.unwrap();
    sqlx::query("UPDATE machine_instances SET waiting_since=now()-interval '9 hours 30 minutes' WHERE id=$1").bind(id).execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE machine_timers SET due_at=due_at-interval '9 hours 30 minutes' WHERE instance_id=$1").bind(id).execute(&mut *tx).await.unwrap();
    if let Some(t) = &task {
        sqlx::query("UPDATE leases SET created_at=now()-interval '9 hours 30 minutes' WHERE holder_task_id=$1").bind(t.as_str()).execute(&mut *tx).await.unwrap();
        if service == Service::Late {
            sqlx::query(
                "UPDATE leases SET created_at=now()-interval '10 minutes' WHERE holder_task_id=$1",
            )
            .bind(t.as_str())
            .execute(&mut *tx)
            .await
            .unwrap();
        }
        if cancel {
            sqlx::query("UPDATE tasks SET state='canceled',ended_at=now() WHERE id=$1")
                .bind(t.as_str())
                .execute(&mut *tx)
                .await
                .unwrap();
        }
    }
    tx.commit().await.unwrap();
    // A new engine and new pools recover only the durable machine and lease facts.
    let store = Store::connect(
        &url_for(
            &h.owner_url,
            "daimyo_api",
            h.owner_url.rsplit('/').next().unwrap(),
        ),
        &h.owner_url,
    )
    .await
    .unwrap();
    h.deps = SwarmHarness::engine(store, h.deps.broker.clone());
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    let view = h.swarms().machine(&h.owner(), &swarm.id).await.unwrap();
    if service != Service::Linked {
        assert_eq!(view.state, "expired");
        return;
    }
    assert_eq!(view.state, "waiting");
    let t = task.unwrap();
    if !cancel {
        let mut tx = conn.begin().await.unwrap();
        lease_groups::fill(&mut tx, ORG, "agents").await.unwrap();
        assert!(matches!(
            lease_groups::stand(&mut tx, &t).await.unwrap(),
            Standing::Begun { .. }
        ));
        tx.commit().await.unwrap();
    }
    let remaining:f64=sqlx::query_scalar("SELECT extract(epoch FROM due_at-now())::float8 FROM machine_timers WHERE instance_id=$1 AND kind='timeout'").bind(id).fetch_one(&mut conn).await.unwrap();
    assert!(
        (remaining - (hours * 3600) as f64).abs() < 10.0,
        "remaining: {remaining}"
    );
    sqlx::query("UPDATE machine_timers SET due_at=now()-interval '1 minute' WHERE instance_id=$1")
        .bind(id)
        .execute(&mut conn)
        .await
        .unwrap();
    daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    assert_eq!(
        h.swarms()
            .machine(&h.owner(), &swarm.id)
            .await
            .unwrap()
            .state,
        "expired"
    );
    let snapshot = daimyo_store::machines::get(&mut conn, id)
        .await
        .unwrap()
        .unwrap()
        .snapshot;
    assert!((34200..34210).contains(&snapshot["timedOut"]["queueWaitSecs"].as_i64().unwrap()));
    let events = capture.events("machine state deadline held for awaited item");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["task"], t.as_str());
    assert_eq!(events[0]["instance"], *id);
    assert_eq!(events[0]["state"], "waiting");
    assert_eq!(events[0]["item"], item);
}

#[tokio::test]
async fn delegated_wait_restart_preserves_eight_hours() {
    delegated_wait(8, Service::Linked, false).await;
}
#[tokio::test]
async fn delegated_wait_preserves_six_hours() {
    delegated_wait(6, Service::Linked, false).await;
}
#[tokio::test]
async fn delegated_wait_unstarted_exit_precedes_timeout() {
    delegated_wait(8, Service::Linked, true).await;
}
#[tokio::test]
async fn delegated_wait_requires_both_links_and_ownership() {
    for service in [
        Service::Unclaimed,
        Service::NoLink,
        Service::OtherItem,
        Service::Reassigned,
        Service::Late,
        Service::Legacy,
    ] {
        delegated_wait(8, service, false).await;
    }
}
#[tokio::test]
async fn swarm_members_keep_compiled_machine_and_ceiling_when_newer_settings_are_rejected() {
    let h = SwarmHarness::new().await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let row = daimyo_store::agents::get(&mut conn, ORG, "auth")
        .await
        .unwrap()
        .expect("auth agent");
    let mut spec_a: daimyo_types::crd::AgentSpec = serde_json::from_value(row.spec).unwrap();
    spec_a.image = Some(format!("registry.example/agent@sha256:{}", "4".repeat(64)));
    spec_a.operations = vec![
        serde_json::from_value(json!({
            "name": "say",
            "inputSchema": {"type": "object"},
            "outputSchema": {"type": "object"}
        }))
        .unwrap(),
    ];
    spec_a.grants = vec![
        serde_json::from_value(json!({
            "name": "read",
            "mcp": {"url": "https://read.example/mcp"}
        }))
        .unwrap(),
    ];
    spec_a.sessions.as_mut().unwrap().machine = Some(
        serde_json::from_value(json!({
            "initial": "idle",
            "data": {"initial": {"ran": "'none'"}},
            "states": {
                "idle": {
                    "messages": "defer",
                    "capabilities": {"grants": ["read"]},
                    "on": [{"event": {"kind": "signal", "name": "check"}, "to": "work_a", "assign": {"ran": "'a'"}}]
                },
                "work_a": {
                    "messages": "defer",
                    "capabilities": {"grants": ["read"]}
                }
            }
        }))
        .unwrap(),
    );
    let compiled_a = daimyo_config::compile_revision(
        &spec_a,
        Some(&json!({})),
        &daimyo_config::InMemorySchemas::new(),
        &Default::default(),
        &[],
    )
    .await
    .expect("revision A compiles");
    let compiled_a_json = serde_json::to_value(&compiled_a).unwrap();
    assert_eq!(compiled_a_json["sessionMachine"]["initial"], json!("idle"));
    daimyo_store::agents::upsert(
        &mut conn,
        ORG,
        PROJECT,
        "auth",
        &serde_json::to_value(&spec_a).unwrap(),
        row.generation + 1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .unwrap();
    sqlx::query(
        "UPDATE revisions SET content_hash = $1, compiled = $2, ready = true WHERE org_id = $3 AND agent = $4 AND id = 'r-1'",
    )
    .bind(&compiled_a.content_hash)
    .bind(&compiled_a_json)
    .bind(ORG)
    .bind("auth")
    .execute(&mut conn)
    .await
    .unwrap();

    // Newer settings B add an extra grant and a machine referencing it, plus an
    // invalid target so compilation is rejected.
    let mut spec_b = spec_a.clone();
    spec_b.grants.push(
        serde_json::from_value(json!({
            "name": "write",
            "mcp": {"url": "https://write.example/mcp"}
        }))
        .unwrap(),
    );
    spec_b.sessions.as_mut().unwrap().machine = Some(
        serde_json::from_value(json!({
            "initial": "idle",
            "states": {
                "idle": {
                    "messages": "defer",
                    "on": [
                        {"event": {"kind": "signal", "name": "check"}, "to": "work_b"},
                        {"event": {"kind": "signal", "name": "bad"}, "to": "ghost"}
                    ]
                },
                "work_b": {
                    "messages": "defer",
                    "capabilities": {"grants": ["read", "write"]}
                }
            }
        }))
        .unwrap(),
    );
    let err = daimyo_config::compile_revision(
        &spec_b,
        Some(&json!({})),
        &daimyo_config::InMemorySchemas::new(),
        &Default::default(),
        &[],
    )
    .await
    .expect_err("settings B must fail compilation");
    assert!(
        err.iter().any(|c| c.message.contains("ghost")),
        "expected invalid target condition: {err:?}"
    );
    daimyo_store::agents::upsert(
        &mut conn,
        ORG,
        PROJECT,
        "auth",
        &serde_json::to_value(&spec_b).unwrap(),
        row.generation + 2,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .unwrap();
    daimyo_store::revisions::insert(
        &mut conn,
        ORG,
        "auth",
        "r-2",
        "rejected-b",
        &json!({"reasons": ["InvalidSpec"]}),
    )
    .await
    .unwrap();
    daimyo_store::revisions::set_ready(&mut conn, ORG, "auth", "r-2", false, &json!([]))
        .await
        .unwrap();

    let swarms = h.swarms();
    let created = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                members: vec![h.member("auth", Some("initial-auth"), false)],
                idempotency_key: "k-compiled-a".into(),
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                ..Default::default()
            },
        )
        .await
        .expect("swarm creation uses compiled revision A");
    let later = swarms
        .add_member(
            &h.owner(),
            &created.id,
            &h.member("auth", Some("later-auth"), false),
        )
        .await
        .expect("later member uses compiled revision A");

    let initial = created
        .members
        .iter()
        .find(|m| m.alias == "initial-auth")
        .expect("initial member");
    for member in [initial, &later] {
        assert_eq!(member.revision.as_str(), "r-1");
        let (instance_id, status, def, ceiling): (String, String, serde_json::Value, serde_json::Value) = sqlx::query_as(
            "SELECT id, status, def, ceiling FROM machine_instances WHERE host_kind = 'session' AND host_id = $1",
        )
        .bind(member.session_id.as_str())
        .fetch_one(&mut conn)
        .await
        .expect("machine instance attached");
        assert_eq!(status, "active");
        assert!(def["states"].get("work_a").is_some(), "def={def}");
        assert!(def["states"].get("work_b").is_none(), "def={def}");
        assert_eq!(ceiling["grants"], json!(["read"]));

        h.sessions()
            .deliver(
                &h.owner(),
                &member.session_id,
                &daimyo_engine::machine_host::DeliverItem {
                    kind: "signal".into(),
                    name: Some("check".into()),
                    input: json!({}),
                    idempotency_key: format!("check-{}", member.alias),
                },
            )
            .await
            .expect("first valid decision succeeds");
        let view = h
            .sessions()
            .machine(&h.owner(), &member.session_id)
            .await
            .unwrap();
        assert_eq!(view.state, "work_a");
        assert_eq!(view.status, "active");
        assert_eq!(view.data["ran"], json!("a"));
        let transitions: Vec<(String, String)> = sqlx::query_as(
            "SELECT from_state, to_state FROM machine_journal WHERE instance_id = $1 ORDER BY seq",
        )
        .bind(&instance_id)
        .fetch_all(&mut conn)
        .await
        .unwrap();
        assert!(
            transitions.contains(&("idle".to_owned(), "work_a".to_owned())),
            "transitions={transitions:?}"
        );
    }
}

#[tokio::test]
async fn swarm_members_do_not_attach_uncompiled_machine_from_mutable_settings() {
    let h = SwarmHarness::new().await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let row = daimyo_store::agents::get(&mut conn, ORG, "auth")
        .await
        .unwrap()
        .expect("auth agent");
    let mut spec_a: daimyo_types::crd::AgentSpec = serde_json::from_value(row.spec).unwrap();
    spec_a.image = Some(format!("registry.example/agent@sha256:{}", "4".repeat(64)));
    spec_a.operations = vec![
        serde_json::from_value(json!({
            "name": "say",
            "inputSchema": {"type": "object"},
            "outputSchema": {"type": "object"}
        }))
        .unwrap(),
    ];
    spec_a.sessions.as_mut().unwrap().machine = None;
    let compiled_a = daimyo_config::compile_revision(
        &spec_a,
        Some(&json!({})),
        &daimyo_config::InMemorySchemas::new(),
        &Default::default(),
        &[],
    )
    .await
    .expect("revision A compiles without a machine");
    let compiled_a_json = serde_json::to_value(&compiled_a).unwrap();
    assert!(
        compiled_a_json.get("sessionMachine").is_none(),
        "compiler omits sessionMachine when absent: {compiled_a_json}"
    );
    sqlx::query(
        "UPDATE revisions SET content_hash = $1, compiled = $2, ready = true WHERE org_id = $3 AND agent = $4 AND id = 'r-1'",
    )
    .bind(&compiled_a.content_hash)
    .bind(&compiled_a_json)
    .bind(ORG)
    .bind("auth")
    .execute(&mut conn)
    .await
    .unwrap();

    // Newer settings B declare a machine, but fail compilation.
    let mut spec_b = spec_a.clone();
    spec_b.sessions.as_mut().unwrap().machine = Some(
        serde_json::from_value(json!({
            "initial": "from_b",
            "states": {
                "from_b": {
                    "messages": "defer",
                    "on": [{"event": {"kind": "signal", "name": "bad"}, "to": "ghost"}]
                }
            }
        }))
        .unwrap(),
    );
    assert!(
        daimyo_config::compile_revision(
            &spec_b,
            Some(&json!({})),
            &daimyo_config::InMemorySchemas::new(),
            &Default::default(),
            &[],
        )
        .await
        .is_err()
    );
    daimyo_store::agents::upsert(
        &mut conn,
        ORG,
        PROJECT,
        "auth",
        &serde_json::to_value(&spec_b).unwrap(),
        row.generation + 1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .unwrap();
    daimyo_store::revisions::insert(
        &mut conn,
        ORG,
        "auth",
        "r-2",
        "rejected-b",
        &json!({"reasons": ["InvalidSpec"]}),
    )
    .await
    .unwrap();
    daimyo_store::revisions::set_ready(&mut conn, ORG, "auth", "r-2", false, &json!([]))
        .await
        .unwrap();

    let swarms = h.swarms();
    let created = swarms
        .create(
            &h.owner(),
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                members: vec![h.member("auth", Some("initial-auth"), false)],
                idempotency_key: "k-absent-a".into(),
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                ..Default::default()
            },
        )
        .await
        .expect("swarm creation succeeds without a machine");
    let later = swarms
        .add_member(
            &h.owner(),
            &created.id,
            &h.member("auth", Some("later-auth"), false),
        )
        .await
        .expect("later member succeeds without a machine");

    let initial = created
        .members
        .iter()
        .find(|m| m.alias == "initial-auth")
        .expect("initial member");
    for member in [initial, &later] {
        assert_eq!(member.revision.as_str(), "r-1");
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM machine_instances WHERE host_kind = 'session' AND host_id = $1",
        )
        .bind(member.session_id.as_str())
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert_eq!(count, 0, "must not attach uncompiled machine B");
        assert!(
            h.sessions()
                .machine(&h.owner(), &member.session_id)
                .await
                .is_err(),
            "member without a compiled machine has no machine view"
        );
    }
}

// A request the board refuses whatever its state fails on the first attempt
// and names the item and its size, never its content.
#[tokio::test]
async fn a_refused_board_item_fails_once_and_names_the_item_and_its_size() {
    let h = SwarmHarness::new().await;
    let swarm = board_swarm(&h, false).await;
    let big = format!("'{}'", "secret".repeat(11_000));
    let long = format!("'{}'", "t".repeat(257));
    let spec = serde_json::from_value(json!({"machine":{"initial":"watch",
        "data":{"initial":{"big":big}},
        "states":{"watch":{
        "enter":[
            {"requestBoard":{"title":"one","input":"data.big","name":"single","correlation":"'s'"}},
            {"requestBoardMany":{"name":"batch","items":"[{'key':'ok','title':'fine'},{'key':'first','title':'a','input':data.big},{'key':'second','title':'b','input':data.big}]"}},
            {"requestBoard":{"title":format!("={long}"),"name":"titled"}},
            {"requestBoard":{"title":"two","name":"blocked","blockedBy":"['not an id']"}},
            {"requestBoardMany":{"name":"waiting","items":"[{'key':'third','title':'c','blockedBy':['not an id']}]"}}
        ],
        "on":[]
    }}}}))
    .unwrap();
    let machine = h
        .swarms()
        .attach_machine(&h.owner(), &swarm.id, &spec)
        .await
        .unwrap();
    let id = &machine.instance_id;
    for _ in 0..11 {
        daimyo_engine::machine_host::tick(&h.deps).await.unwrap();
    }
    let too_large = |key: serde_json::Value| json!({"category":"item_too_large","itemKey":key,"actualBytes":66_000,"limitBytes":65_536});
    let invalid =
        json!({"category":"invalid_item","itemKey":null,"actualBytes":null,"limitBytes":null});
    let expected = [
        ("single", too_large(serde_json::Value::Null)),
        ("batch", too_large(json!("first"))),
        ("titled", invalid.clone()),
        ("blocked", invalid),
        (
            "waiting",
            json!({"category":"invalid_item","itemKey":"third","actualBytes":null,"limitBytes":null}),
        ),
    ];
    for (name, refusal) in &expected {
        let ended = inbox_items(&h, id, name).await;
        assert_eq!(ended.len(), 1, "{name}");
        assert_eq!(ended[0].1["ok"], false);
        assert_eq!(
            ended[0].1["error"],
            json!({"code":"refused","attempts":1,"refusal":refusal}),
            "{name}"
        );
    }
    let failed = inbox_items(&h, id, "effectFailed").await;
    assert_eq!(failed.len(), expected.len());
    for (_, payload) in &failed {
        assert_eq!(payload["reason"], "refused");
        assert_eq!(payload["attempts"], 1);
        assert!(
            expected.iter().any(|(_, r)| *r == payload["refusal"]),
            "{payload}"
        );
        assert!(payload["effectKey"].is_string());
    }
    assert!(!format!("{failed:?}").contains("secretsecret"));
    let mut db = PgConnection::connect(&h.owner_url).await.unwrap();
    let effects: Vec<(String, i32)> =
        sqlx::query_as("SELECT status, attempts FROM machine_effects WHERE instance_id=$1")
            .bind(id)
            .fetch_all(&mut db)
            .await
            .unwrap();
    assert_eq!(effects, vec![("failed".to_owned(), 1); 5]);
    assert!(
        h.swarms()
            .list_items(&h.owner(), &swarm.id, None, None)
            .await
            .unwrap()
            .is_empty()
    );
}
