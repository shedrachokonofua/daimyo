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
use daimyo_types::session::SessionState;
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

struct FakeModelKeys;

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
        Ok(Some(0.0))
    }

    async fn user_spend(&self, _user_id: &str) -> Result<Option<f64>, daimyo_broker::BrokerError> {
        Ok(Some(0.0))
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
        let broker = Arc::new(Broker::new(
            Arc::new(FakeModelKeys),
            issuer,
            BrokerConfig::new(
                Url::parse("https://litellm.example").unwrap(),
                Url::parse("https://daimyo.example").unwrap(),
                Url::parse("https://git.example").unwrap(),
            ),
            Arc::new(StaticSecrets::new()),
        ));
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
            cfg: EngineConfig::default(),
        });

        Self {
            _db: db,
            owner_url,
            deps,
            org,
            project,
        }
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
