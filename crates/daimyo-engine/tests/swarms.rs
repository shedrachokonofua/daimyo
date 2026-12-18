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
use serde_json::json;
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
        let cfg = EngineConfig::default();
        let search = daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &cfg);
        let deps = Arc::new(EngineDeps {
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
        });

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
            },
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn board_lease_retry_wakes_a_cold_member_and_exhaustion_is_terminal() {
    let h = SwarmHarness::new().await;
    let created = board_swarm(&h, false).await;
    let mut tx = h.deps.store.engine_tx().await.unwrap();
    let id = daimyo_types::ids::SwarmItemId::generate();
    sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,assignee,created_by,max_attempts,lease_expires_at) VALUES($1,$2,$3,'Review','in_progress','recon','owner',2,now())")
 .bind(id.as_str()).bind(created.id.as_str()).bind(h.org.as_str()).execute(&mut *tx).await.unwrap();
    daimyo_store::board::sweep(&mut tx).await.unwrap();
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
    board::end_turn(&mut tx, turn.id.as_str(), "abandoned")
        .await
        .unwrap();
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
        daimyo_engine::session::machine_host::tick(&h.deps)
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
                &daimyo_engine::session::machine_host::DeliverItem {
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
    // `auth` members run a session machine.
    {
        let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
        let row = daimyo_store::agents::get(&mut conn, ORG, "auth")
            .await
            .unwrap()
            .unwrap();
        let mut spec = row.spec;
        spec["sessions"]["machine"] = json!({
            "initial": "idle",
            "states": {
                "idle": {"messages": "defer",
                         "on": [{"event": {"kind": "signal", "name": "work"}, "to": "working"}]},
                "working": {"messages": "defer"}
            }
        });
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
    }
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
            &daimyo_engine::session::machine_host::DeliverItem {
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

    h.swarms()
        .close(&h.owner(), &swarm.id)
        .await
        .expect("closed");
    let instance = daimyo_store::machines::get_by_host(&mut conn, "swarm", swarm.id.as_str())
        .await
        .unwrap()
        .unwrap();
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
        daimyo_engine::session::machine_host::tick(&h.deps)
            .await
            .unwrap();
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
    spec["sessions"]["machine"] = def;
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
            },
        )
        .await
        .unwrap();
    h.swarms()
        .deliver(
            &h.owner(),
            &swarm.id,
            &daimyo_engine::session::machine_host::DeliverItem {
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
        daimyo_engine::session::machine_host::tick(&h.deps)
            .await
            .unwrap();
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
