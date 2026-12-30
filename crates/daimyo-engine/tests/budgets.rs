//! Integration tests for organization-owned `Budget` resources, parent/child
//! hierarchy, LiteLLM shared-user sync, competing keys, and the cost feed (§8.3–8.5).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use daimyo_authz::Authorizer;
use daimyo_broker::{
    Broker, BrokerConfig, ModelKeyRequest, ModelKeys, SharedUserInfo, StaticSecrets,
};
use daimyo_config::CompiledOperation;
use daimyo_engine::budgets::{
    Budgets, COST_EVENT_TYPE, CostFeedQuery, CreateBudget, FundBudget, PutBudget,
};
use daimyo_engine::{
    Admission, AuthzSource, CreateTask, Engine, EngineConfig, EngineDeps, Metrics,
};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::FakeBackend;
use daimyo_store::Store;
use daimyo_types::budget::{AccountingBinding, BudgetPeriod};
use daimyo_types::crd::{ConfigRef, GrantSpec, ModelGrant, OrgSpec, Quotas, Resources};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::ProblemKind;
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use serde_json::json;
use tokio_util::sync::CancellationToken;
use url::Url;

const ORG: &str = "seven30";
const PROJECT: &str = "cicada";
const AGENT: &str = "worker";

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
struct GatewayState {
    next_key: u64,
    users: HashMap<String, SharedUserInfo>,
    key_to_user: HashMap<String, String>,
    key_spend_microusd: HashMap<String, i64>,
    default_key_spend_microusd: i64,
    minted_requests: Vec<ModelKeyRequest>,
    fail_spend_reads: bool,
    upsert_delay_ms: u64,
    fail_upserts: usize,
}

struct MockLiteLlm {
    state: Arc<Mutex<GatewayState>>,
}

impl MockLiteLlm {
    fn new(default_key_spend_microusd: i64) -> Self {
        Self {
            state: Arc::new(Mutex::new(GatewayState {
                default_key_spend_microusd,
                ..Default::default()
            })),
        }
    }

    fn record_key_spend(&self, key_id: &str, microusd: i64) {
        let mut s = self.state.lock().unwrap();
        let prev = s
            .key_spend_microusd
            .insert(key_id.to_owned(), microusd)
            .unwrap_or(0);
        let delta = microusd - prev;
        if let Some(uid) = s.key_to_user.get(key_id).cloned()
            && let Some(user) = s.users.get_mut(&uid)
        {
            user.spend_microusd = (user.spend_microusd + delta).max(0);
        }
    }
}

#[async_trait::async_trait]
impl ModelKeys for MockLiteLlm {
    async fn create(
        &self,
        req: ModelKeyRequest,
    ) -> Result<(String, daimyo_types::grants::SecretString), daimyo_broker::BrokerError> {
        let mut s = self.state.lock().unwrap();
        s.next_key += 1;
        let key_id = format!("key-{}", s.next_key);
        let initial_spend = s.default_key_spend_microusd;
        if let Some(shared) = &req.shared_user {
            s.key_to_user.insert(key_id.clone(), shared.id.clone());
            if let Some(user) = s.users.get_mut(&shared.id) {
                user.spend_microusd += initial_spend;
            }
        }
        s.key_spend_microusd.insert(key_id.clone(), initial_spend);
        s.minted_requests.push(req);
        Ok((
            key_id.clone(),
            daimyo_types::grants::SecretString::new(format!("sk-{key_id}")),
        ))
    }

    async fn delete(&self, _key_id: &str) -> Result<(), daimyo_broker::BrokerError> {
        Ok(())
    }

    async fn spend(&self, key_id: &str) -> Result<Option<f64>, daimyo_broker::BrokerError> {
        let s = self.state.lock().unwrap();
        Ok(s.key_spend_microusd
            .get(key_id)
            .map(|&m| daimyo_types::budget::microusd_to_usd_f64(m)))
    }

    async fn user_spend(&self, user_id: &str) -> Result<Option<f64>, daimyo_broker::BrokerError> {
        let s = self.state.lock().unwrap();
        Ok(s.users
            .get(user_id)
            .map(|u| daimyo_types::budget::microusd_to_usd_f64(u.spend_microusd)))
    }

    async fn spend_microusd(
        &self,
        key_id: &str,
    ) -> Result<Option<i64>, daimyo_broker::BrokerError> {
        let s = self.state.lock().unwrap();
        if s.fail_spend_reads {
            return Ok(None);
        }
        Ok(s.key_spend_microusd.get(key_id).copied())
    }

    async fn shared_user_info(
        &self,
        user_id: &str,
    ) -> Result<Option<SharedUserInfo>, daimyo_broker::BrokerError> {
        let s = self.state.lock().unwrap();
        if s.fail_spend_reads {
            return Ok(None);
        }
        Ok(s.users.get(user_id).cloned())
    }

    async fn upsert_shared_user(
        &self,
        user_id: &str,
        max_budget_microusd: i64,
    ) -> Result<SharedUserInfo, daimyo_broker::BrokerError> {
        let (delay, should_fail) = {
            let mut s = self.state.lock().unwrap();
            let fail = if s.fail_upserts > 0 {
                s.fail_upserts -= 1;
                true
            } else {
                false
            };
            (s.upsert_delay_ms, fail)
        };
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        if should_fail {
            return Err(daimyo_broker::BrokerError::Model(
                "injected upsert failure".to_owned(),
            ));
        }
        let mut s = self.state.lock().unwrap();
        let entry = s
            .users
            .entry(user_id.to_owned())
            .or_insert_with(|| SharedUserInfo {
                user_id: user_id.to_owned(),
                max_budget_microusd: Some(max_budget_microusd),
                spend_microusd: 0,
            });
        entry.max_budget_microusd = Some(max_budget_microusd);
        Ok(entry.clone())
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

struct BudgetHarness {
    _db: daimyo_store::TestDatabase,
    deps: Arc<EngineDeps>,
    gateway: Arc<MockLiteLlm>,
    org: OrgName,
    project: ProjectName,
}

impl BudgetHarness {
    async fn new(default_key_spend_microusd: i64) -> Self {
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
                bucket: "seven30".to_owned(),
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

        let compiled = daimyo_config::CompiledRevision {
            requirements: Vec::new(),
            session_machine: None,
            trust: Default::default(),
            image: "registry.example/worker@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
            harness: None,
            harness_image_custom: false,
            tool_policies: None,
            contract: "v1".to_owned(),
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "512Mi".to_owned(),
                workspace: "1Gi".to_owned(),
                requests: None,
            },
            config: Some(ConfigRef {
                bundle: AGENT.to_owned(),
                version: 1,
            }),
            config_contents: json!({}),
            operations: vec![CompiledOperation {
                name: OperationName::new("say").unwrap(),
                input_schema: json!({"type": "object"}),
                output_schema: json!({"type": "object"}),
                deadline: None,
            }],
            grants: vec![GrantSpec {
                name: "llm".to_owned(),
                model: Some(ModelGrant {
                    models: vec!["claude-sonnet".to_owned()],
                    budget_usd: Some(1.0),
                    gateway: false,
                }),
                git: None,
                http: None,
                mcp: None,
                s3: None,
                tunnel: None,
                kubernetes: None,
            }],
            calls: Vec::new(),
            sandboxes: Vec::new(),
            memory: Vec::new(),
            mounts: Vec::new(),
            durability: None,
            git_author: None,
            content_hash: "hash-worker-1".to_owned(),
        };

        {
            let mut conn = store.engine_conn().await.unwrap();
            daimyo_store::orgs::upsert(&mut conn, ORG, &org_spec, 1)
                .await
                .unwrap();
            daimyo_store::projects::upsert(&mut conn, ORG, PROJECT, &json!({}), 1)
                .await
                .unwrap();
            let agent_spec = serde_json::to_value(daimyo_types::crd::AgentSpec {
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
            daimyo_store::agents::upsert(
                &mut conn,
                ORG,
                PROJECT,
                AGENT,
                &agent_spec,
                1,
                daimyo_store::mirror::Origin::Crd,
            )
            .await
            .unwrap();
            daimyo_store::revisions::insert(
                &mut conn,
                ORG,
                AGENT,
                "r-1",
                "hash-worker-1",
                &serde_json::to_value(&compiled).unwrap(),
            )
            .await
            .unwrap();
            daimyo_store::revisions::set_ready(&mut conn, ORG, AGENT, "r-1", true, &json!([]))
                .await
                .unwrap();
            daimyo_store::endpoints::upsert(&mut conn, ORG, AGENT, "stable", "r-1", None, None)
                .await
                .unwrap();
        }

        let gateway = Arc::new(MockLiteLlm::new(default_key_spend_microusd));
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.example").unwrap(),
            signer,
        ));
        let broker = Arc::new(Broker::new(
            gateway.clone(),
            issuer,
            BrokerConfig::new(
                Url::parse("http://litellm.local").unwrap(),
                Url::parse("http://api.local").unwrap(),
                Url::parse("https://git.local").unwrap(),
            ),
            Arc::new(StaticSecrets::new()),
        ));
        let backend = Arc::new(FakeBackend::new());
        let cfg = EngineConfig {
            replica_id: "budget-test-replica".to_owned(),
            lease_ttl: Duration::from_secs(30),
            poll_interval: Duration::from_millis(50),
            ..EngineConfig::default()
        };
        let deps = Arc::new(EngineDeps {
            search: daimyo_engine::postgres_search_backend(store.clone(), broker.clone(), &cfg),
            store,
            live: None,
            authz: Arc::new(BaselineAuthz),
            broker,
            backend,
            cfg,
            metrics: Metrics::new(),
            archive: None,
            workflow: None,
            sandbox: None,
            a2a_http: reqwest::Client::new(),
        });

        Self {
            _db: db,
            deps,
            gateway,
            org,
            project,
        }
    }

    fn principal(&self) -> Principal {
        Principal::User {
            org: self.org.clone(),
            id: "shdrch".to_owned(),
            groups: Vec::new(),
        }
    }

    fn task_req(&self, key: &str, budget_id: &str, op: &str) -> CreateTask {
        CreateTask {
            org: self.org.clone(),
            project: self.project.clone(),
            agent: AgentName::new(AGENT).unwrap(),
            operation: OperationName::new("say").unwrap(),
            input: json!({}),
            idempotency_key: key.to_owned(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            accounting: Some(AccountingBinding {
                budget_id: budget_id.to_owned(),
                budget_org: None,
                label: Some("c2/inst/intent/42".to_owned()),
                operation: Some(op.to_owned()),
            }),
            assignment: Some("11111111-1111-4111-8111-111111111111".to_owned()),
            ..Default::default()
        }
    }
}

/// Acceptance check #3: competing virtual keys draw on one budget, exhaust it
/// under row-locked reservation, settle into the cost feed + NATS outbox, and
/// release remaining capacity for subsequent work.
#[tokio::test]
async fn competing_keys_draw_on_one_budget_and_settle_cost_feed() {
    let harness = BudgetHarness::new(600_000).await; // $0.60 per key
    let budgets = Budgets::new(harness.deps.clone());
    let admission = Admission::new(harness.deps.clone());
    let principal = harness.principal();

    // 1. Create a $2.00 budget resource.
    let created = budgets
        .create(
            &principal,
            &CreateBudget {
                org: harness.org.clone(),
                id: Some("b-shared-pool".to_owned()),
                parent_id: None,
                period: BudgetPeriod::Lifetime,
                limit_microusd: 2_000_000,
                enabled: true,
                idempotency_key: Some("create-pool".to_owned()),
            },
        )
        .await
        .expect("budget created");
    assert_eq!(created.limit_microusd, "2000000");
    assert_eq!(created.available_microusd, "2000000");
    assert_eq!(
        created.litellm_user_id,
        "daimyo-budget:seven30:b-shared-pool:lifetime"
    );

    // 2. Admit two competing tasks; each reserves $1.00 (the model grant cap).
    let t1 = admission
        .create_task(
            &principal,
            &harness.task_req("k-1", "b-shared-pool", "op-1"),
        )
        .await
        .expect("task 1 admitted");
    let t2 = admission
        .create_task(
            &principal,
            &harness.task_req("k-2", "b-shared-pool", "op-2"),
        )
        .await
        .expect("task 2 admitted");

    // Budget now shows $2.00 reserved across 2 unsettled tasks.
    let mid = budgets
        .get(&principal, &harness.org, "b-shared-pool")
        .await
        .expect("budget read");
    assert_eq!(mid.reserved_microusd, "2000000");
    assert_eq!(mid.unsettled_task_count, 2);

    // 3. A third competing task is rejected at admission because reserved == limit.
    let err = admission
        .create_task(
            &principal,
            &harness.task_req("k-3", "b-shared-pool", "op-3"),
        )
        .await
        .expect_err("third competing task refused when budget fully reserved");
    assert_eq!(err.kind, ProblemKind::BudgetExceeded);
    assert_eq!(
        err.extra.get("code").and_then(serde_json::Value::as_str),
        Some("budget_exhausted")
    );

    // 4. Run the engine so both competing tasks mint distinct virtual keys under
    //    the shared LiteLLM user and settle upon completion.
    let shutdown = CancellationToken::new();
    let engine = Engine::new(harness.deps.clone());
    let handle = tokio::spawn(engine.run(shutdown.clone()));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let v1 = admission.get(&principal, &t1.id).await.unwrap();
        let v2 = admission.get(&principal, &t2.id).await.unwrap();
        if v1.state.is_terminal() && v2.state.is_terminal() {
            assert_eq!(
                v1.state,
                TaskState::Succeeded,
                "v1 failed: {:?}",
                v1.failure_message
            );
            assert_eq!(
                v2.state,
                TaskState::Succeeded,
                "v2 failed: {:?}",
                v2.failure_message
            );
            let cur = budgets
                .get(&principal, &harness.org, "b-shared-pool")
                .await
                .unwrap();
            if cur.unsettled_task_count == 0 {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for tasks to finish"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    shutdown.cancel();
    let _ = handle.await;

    // Verify two distinct virtual keys were minted against the single shared LiteLLM user.
    {
        let gw = harness.gateway.state.lock().unwrap();
        assert_eq!(gw.minted_requests.len(), 2);
        for req in &gw.minted_requests {
            assert_eq!(
                req.shared_user.as_ref().map(|u| u.id.as_str()),
                Some("daimyo-budget:seven30:b-shared-pool:lifetime")
            );
        }
    }

    // 5. After settlement ($0.60 + $0.60 = $1.20), reserved returns to 0 and
    //    $0.80 remains available.
    let after = budgets
        .get(&principal, &harness.org, "b-shared-pool")
        .await
        .expect("budget after settlement");
    assert_eq!(after.settled_microusd, "1200000");
    assert_eq!(after.reserved_microusd, "0");
    assert_eq!(after.available_microusd, "800000");
    assert_eq!(after.unsettled_task_count, 0);

    // 6. Cost feed returns both final task entries with cursor & snapshot pagination.
    let page1 = budgets
        .list_costs(
            &principal,
            &harness.org,
            "b-shared-pool",
            &CostFeedQuery {
                after: None,
                limit: Some(1),
                snapshot: true,
            },
        )
        .await
        .expect("cost page 1");
    assert_eq!(page1.items.len(), 1);
    assert!(page1.items[0].is_final);
    assert_eq!(page1.items[0].amount_microusd, "600000");
    let next = page1.next.expect("second page cursor");

    let page2 = budgets
        .list_costs(
            &principal,
            &harness.org,
            "b-shared-pool",
            &CostFeedQuery {
                after: Some(next),
                limit: Some(10),
                snapshot: false,
            },
        )
        .await
        .expect("cost page 2");
    assert_eq!(page2.items.len(), 1);
    assert!(page2.next.is_none());
    assert_eq!(page2.items[0].amount_microusd, "600000");

    // Verify NATS outbox received `daimyo.task.cost.v1` wakes on `daimyo.seven30.costs.tasks.<id>`.
    {
        let mut conn = harness.deps.store.engine_conn().await.unwrap();
        let subjects: Vec<String> = sqlx::query_scalar(
            "SELECT subject FROM outbox WHERE org_id = $1 AND subject LIKE 'daimyo.seven30.costs.tasks.%'",
        )
        .bind(ORG)
        .fetch_all(&mut *conn)
        .await
        .unwrap();
        assert_eq!(subjects.len(), 2);
        let types: Vec<String> = sqlx::query_scalar(
            "SELECT event->>'type' FROM outbox WHERE org_id = $1 AND subject LIKE 'daimyo.seven30.costs.tasks.%'",
        )
        .bind(ORG)
        .fetch_all(&mut *conn)
        .await
        .unwrap();
        assert!(types.iter().all(|t| t == COST_EVENT_TYPE));
    }

    // 7. A third task now succeeds because $0.80 remains (and its reservation is capped to $0.80).
    let t3 = admission
        .create_task(
            &principal,
            &harness.task_req("k-3", "b-shared-pool", "op-3"),
        )
        .await
        .expect("third task admitted once capacity freed");
    assert_eq!(t3.state, TaskState::Admitted);
    let b3 = budgets
        .get(&principal, &harness.org, "b-shared-pool")
        .await
        .unwrap();
    assert_eq!(b3.reserved_microusd, "800000");
    // Suppress unused helper warning by exercising record_key_spend directly.
    harness.gateway.record_key_spend("key-1", 600_000);
}

#[tokio::test]
async fn parent_and_child_budgets_enforce_hierarchy_disable_and_fund() {
    let harness = BudgetHarness::new(0).await;
    let budgets = Budgets::new(harness.deps.clone());
    let admission = Admission::new(harness.deps.clone());
    let principal = harness.principal();

    // Parent pool: $2.00; two child intent budgets: $1.50 each.
    budgets
        .create(
            &principal,
            &CreateBudget {
                org: harness.org.clone(),
                id: Some("b-parent".to_owned()),
                parent_id: None,
                period: BudgetPeriod::Lifetime,
                limit_microusd: 2_000_000,
                enabled: true,
                idempotency_key: Some("c-parent".to_owned()),
            },
        )
        .await
        .expect("parent created");
    budgets
        .create(
            &principal,
            &CreateBudget {
                org: harness.org.clone(),
                id: Some("b-child-a".to_owned()),
                parent_id: Some("b-parent".to_owned()),
                period: BudgetPeriod::Lifetime,
                limit_microusd: 1_500_000,
                enabled: true,
                idempotency_key: Some("c-child-a".to_owned()),
            },
        )
        .await
        .expect("child a created");
    budgets
        .create(
            &principal,
            &CreateBudget {
                org: harness.org.clone(),
                id: Some("b-child-b".to_owned()),
                parent_id: Some("b-parent".to_owned()),
                period: BudgetPeriod::Lifetime,
                limit_microusd: 1_500_000,
                enabled: true,
                idempotency_key: Some("c-child-b".to_owned()),
            },
        )
        .await
        .expect("child b created");

    // Task on child A reserves $1.00 on both child A and parent.
    admission
        .create_task(&principal, &harness.task_req("ha-1", "b-child-a", "op-a1"))
        .await
        .expect("child A task 1 admitted");
    let parent_v = budgets
        .get(&principal, &harness.org, "b-parent")
        .await
        .unwrap();
    let child_a_v = budgets
        .get(&principal, &harness.org, "b-child-a")
        .await
        .unwrap();
    assert_eq!(parent_v.reserved_microusd, "1000000");
    assert_eq!(child_a_v.reserved_microusd, "1000000");

    // Task on child B reserves another $1.00 on child B and parent (parent now at $2.00).
    admission
        .create_task(&principal, &harness.task_req("hb-1", "b-child-b", "op-b1"))
        .await
        .expect("child B task 1 admitted");

    // Another task on child A fails because parent pool is fully reserved even
    // though child A still has $0.50 of its own limit left.
    let exhausted = admission
        .create_task(&principal, &harness.task_req("ha-2", "b-child-a", "op-a2"))
        .await
        .expect_err("parent exhaustion blocks child");
    assert_eq!(exhausted.kind, ProblemKind::BudgetExceeded);
    assert_eq!(
        exhausted
            .extra
            .get("budgetId")
            .and_then(serde_json::Value::as_str),
        Some("b-parent")
    );

    // Fund parent by +$2.00 ($4.00 total) -> child A can now admit again!
    let funded = budgets
        .fund(
            &principal,
            &harness.org,
            "b-parent",
            &FundBudget {
                limit_microusd: None,
                add_microusd: Some(2_000_000),
                if_match: Some(1),
                idempotency_key: Some("fund-parent-1".to_owned()),
                enabled: None,
            },
        )
        .await
        .expect("parent funded");
    assert_eq!(funded.limit_microusd, "4000000");
    assert_eq!(funded.version, 2);

    // Disable parent in one call -> paid work on child A is immediately stopped!
    let disabled = budgets
        .disable(&principal, &harness.org, "b-parent")
        .await
        .expect("parent disabled");
    assert!(!disabled.enabled);

    let blocked = admission
        .create_task(&principal, &harness.task_req("ha-3", "b-child-a", "op-a3"))
        .await
        .expect_err("disabled parent blocks child");
    assert_eq!(blocked.kind, ProblemKind::BudgetExceeded);
    assert_eq!(
        blocked
            .extra
            .get("code")
            .and_then(serde_json::Value::as_str),
        Some("budget_disabled")
    );
}

#[tokio::test]
async fn guarded_budget_put_preconditions_idempotency_and_mutation_lookup() {
    let harness = BudgetHarness::new(0).await;
    let budgets = Budgets::new(harness.deps.clone());
    let principal = harness.principal();

    let v1 = budgets
        .put(
            &principal,
            &PutBudget {
                org: harness.org.clone(),
                id: "b-monthly".to_owned(),
                parent_id: None,
                period: BudgetPeriod::UtcMonth,
                limit_microusd: 3_000_000,
                enabled: true,
                idempotency_key: "mut-1".to_owned(),
                if_none_match: true,
                if_match: None,
                if_period_start: None,
            },
        )
        .await
        .expect("v1 created");
    assert_eq!(v1.version, 1);
    assert!(v1.period_start.is_some());
    assert!(v1.period_end.is_some());

    // Identical replay returns v1 without advancing version.
    let replay = budgets
        .put(
            &principal,
            &PutBudget {
                org: harness.org.clone(),
                id: "b-monthly".to_owned(),
                parent_id: None,
                period: BudgetPeriod::UtcMonth,
                limit_microusd: 3_000_000,
                enabled: true,
                idempotency_key: "mut-1".to_owned(),
                if_none_match: true,
                if_match: None,
                if_period_start: None,
            },
        )
        .await
        .expect("replay succeeds");
    assert_eq!(replay.version, 1);

    // Same key with changed body yields 409 idempotency_conflict.
    let conflict = budgets
        .put(
            &principal,
            &PutBudget {
                org: harness.org.clone(),
                id: "b-monthly".to_owned(),
                parent_id: None,
                period: BudgetPeriod::UtcMonth,
                limit_microusd: 5_000_000,
                enabled: true,
                idempotency_key: "mut-1".to_owned(),
                if_none_match: false,
                if_match: Some(1),
                if_period_start: v1.period_start,
            },
        )
        .await
        .expect_err("changed body conflicts");
    assert_eq!(conflict.kind, ProblemKind::Conflict);
    assert_eq!(
        conflict
            .extra
            .get("code")
            .and_then(serde_json::Value::as_str),
        Some("idempotency_conflict")
    );

    // Mutation lookup confirms `mut-1` is `applied`.
    let digest = daimyo_store::idempotency::key_digest("mut-1");
    let mut_view = budgets
        .get_mutation(&principal, &harness.org, "b-monthly", &digest)
        .await
        .expect("mutation lookup");
    assert_eq!(mut_view.state, "applied");
    assert_eq!(mut_view.version, 1);
    assert_eq!(mut_view.limit_microusd, "3000000");

    // Lowering the limit in place succeeds with matching If-Match and If-Period-Start.
    let v2 = budgets
        .put(
            &principal,
            &PutBudget {
                org: harness.org.clone(),
                id: "b-monthly".to_owned(),
                parent_id: None,
                period: BudgetPeriod::UtcMonth,
                limit_microusd: 1_500_000,
                enabled: true,
                idempotency_key: "mut-2".to_owned(),
                if_none_match: false,
                if_match: Some(1),
                if_period_start: v1.period_start,
            },
        )
        .await
        .expect("lower limit succeeds");
    assert_eq!(v2.version, 2);
    assert_eq!(v2.limit_microusd, "1500000");

    // Stale If-Match: 1 returns 412 PreconditionFailed.
    let stale_ver = budgets
        .put(
            &principal,
            &PutBudget {
                org: harness.org.clone(),
                id: "b-monthly".to_owned(),
                parent_id: None,
                period: BudgetPeriod::UtcMonth,
                limit_microusd: 2_000_000,
                enabled: true,
                idempotency_key: "mut-3".to_owned(),
                if_none_match: false,
                if_match: Some(1),
                if_period_start: v1.period_start,
            },
        )
        .await
        .expect_err("stale version refused");
    assert_eq!(stale_ver.kind, ProblemKind::PreconditionFailed);

    // Stale If-Period-Start returns 412 PreconditionFailed.
    let stale_period = budgets
        .put(
            &principal,
            &PutBudget {
                org: harness.org.clone(),
                id: "b-monthly".to_owned(),
                parent_id: None,
                period: BudgetPeriod::UtcMonth,
                limit_microusd: 2_000_000,
                enabled: true,
                idempotency_key: "mut-4".to_owned(),
                if_none_match: false,
                if_match: Some(2),
                if_period_start: Some(v1.period_start.unwrap() - chrono::Duration::days(31)),
            },
        )
        .await
        .expect_err("stale period refused");
    assert_eq!(stale_period.kind, ProblemKind::PreconditionFailed);
}

/// Role swarm ceiling backed by a child `Budget` under an intent's parent `Budget`:
/// swarm turns draw on both, and disabling the intent budget stops swarm turns in one call.
#[tokio::test]
async fn swarm_ceiling_draws_on_budget_and_parent_intent_budget() {
    let harness = BudgetHarness::new(0).await;
    let budgets = Budgets::new(harness.deps.clone());
    let swarms = daimyo_engine::Swarms::new(harness.deps.clone());
    let sessions = daimyo_engine::session::Sessions::new(harness.deps.clone());
    let principal = harness.principal();

    // Create parent intent budget ($2.00).
    budgets
        .create(
            &principal,
            &CreateBudget {
                org: harness.org.clone(),
                id: Some("b-intent-7".to_owned()),
                parent_id: None,
                period: BudgetPeriod::Lifetime,
                limit_microusd: 2_000_000,
                enabled: true,
                idempotency_key: Some("c-intent-7".to_owned()),
            },
        )
        .await
        .expect("intent budget");

    // Create a role swarm with its own $1.50 ceiling as a child of b-intent-7.
    let swarm = swarms
        .create(
            &principal,
            &daimyo_engine::swarm::CreateSwarm {
                org: harness.org.clone(),
                project: harness.project.clone(),
                ttl: Some(Duration::from_secs(3600)),
                budget_usd: Some(1.5),
                member_turn_budget_usd: Some(1.0),
                idempotency_key: "sw-budget-1".to_owned(),
                members: vec![daimyo_engine::swarm::CreateSwarmMember {
                    agent: AgentName::new(AGENT).unwrap(),
                    operation: OperationName::new("say").unwrap(),
                    endpoint: None,
                    alias: Some("helper".to_owned()),
                    idle_ttl: None,
                    turn_budget_usd: None,
                    warm: false,
                    reply_to: None,
                    memory: Vec::new(),
                    declared_memory: Vec::new(),
                    idempotency_key: None,
                }],
                accounting: Some(AccountingBinding {
                    budget_id: "b-intent-7".to_owned(),
                    budget_org: None,
                    label: Some("c2/inst/intent/7".to_owned()),
                    operation: None,
                }),
                ..Default::default()
            },
        )
        .await
        .expect("swarm created");

    let swarm_budget_id = format!("swarm:{}", swarm.id);
    let sb = budgets
        .get(&principal, &harness.org, &swarm_budget_id)
        .await
        .expect("swarm backing budget exists");
    assert_eq!(sb.parent_id.as_deref(), Some("b-intent-7"));
    assert_eq!(sb.limit_microusd, "1500000");

    // Queue a turn on the member session: reserves $1.00 on BOTH swarm:<id> and b-intent-7.
    let member_sid = swarm.members[0].session_id.clone();
    sessions
        .send(
            &principal,
            &member_sid,
            &daimyo_engine::session::SendMessage {
                input: json!({}),
                idempotency_key: "sw-turn-1".to_owned(),
                trigger: TriggerKind::Api,
                ..Default::default()
            },
        )
        .await
        .expect("turn 1 queued");

    let parent_after = budgets
        .get(&principal, &harness.org, "b-intent-7")
        .await
        .unwrap();
    let swarm_b_after = budgets
        .get(&principal, &harness.org, &swarm_budget_id)
        .await
        .unwrap();
    assert_eq!(parent_after.reserved_microusd, "1000000");
    assert_eq!(swarm_b_after.reserved_microusd, "1000000");

    // Disabling the intent's parent budget immediately stops new swarm turns!
    budgets
        .disable(&principal, &harness.org, "b-intent-7")
        .await
        .expect("intent budget disabled");
    let refused = sessions
        .send(
            &principal,
            &member_sid,
            &daimyo_engine::session::SendMessage {
                input: json!({}),
                idempotency_key: "sw-turn-2".to_owned(),
                trigger: TriggerKind::Api,
                ..Default::default()
            },
        )
        .await
        .expect_err("disabled parent budget blocks swarm turn");
    assert_eq!(refused.kind, ProblemKind::BudgetExceeded);
    assert_eq!(
        refused
            .extra
            .get("code")
            .and_then(serde_json::Value::as_str),
        Some("budget_disabled")
    );
}

/// 1.3 (provisional sweeper + no double-counting): a task whose gateway spend
/// reading fails at completion keeps its reservation until the gateway answers
/// again, then the engine/sweeper reconciles it to `final: true` and releases
/// the reservation leg.
#[tokio::test]
async fn provisional_cost_reconciles_releases_reservation_and_avoids_double_counting() {
    let h = BudgetHarness::new(300_000).await;
    let b = Budgets::new(h.deps.clone());
    let p = h.principal();
    b.create(
        &p,
        &CreateBudget {
            org: h.org.clone(),
            id: Some("b-prov".to_owned()),
            parent_id: None,
            period: BudgetPeriod::Lifetime,
            limit_microusd: 1_500_000,
            enabled: true,
            idempotency_key: Some("c-prov".to_owned()),
        },
    )
    .await
    .unwrap();

    // First spend read at completion fails -> cost stays provisional and reservation stays held.
    h.gateway.state.lock().unwrap().fail_spend_reads = true;
    let adm = Admission::new(h.deps.clone());
    let t = adm
        .create_task(&p, &h.task_req("k-prov-1", "b-prov", "op-prov"))
        .await
        .unwrap();

    let shutdown = CancellationToken::new();
    let handle = tokio::spawn(Engine::new(h.deps.clone()).run(shutdown.clone()));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !adm.get(&p, &t.id).await.unwrap().state.is_terminal() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "task did not finish"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Wait briefly for inline settlement to record the provisional row.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mid = b.get(&p, &h.org, "b-prov").await.unwrap();
    assert_eq!(mid.unsettled_task_count, 1);

    // Now the gateway answers again -> engine sweeps and finalizes the task,
    // releasing the reservation leg and recording the final $0.30 cost entry.
    h.gateway.state.lock().unwrap().fail_spend_reads = false;
    let reconcile_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let cur = b.get(&p, &h.org, "b-prov").await.unwrap();
        if cur.unsettled_task_count == 0 && cur.reserved_microusd == "0" {
            assert_eq!(cur.settled_microusd, "300000");
            break;
        }
        assert!(
            tokio::time::Instant::now() < reconcile_deadline,
            "provisional budget task never reconciled: reserved={} unsettled={} settled={}",
            cur.reserved_microusd,
            cur.unsettled_task_count,
            cur.settled_microusd
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let feed = b
        .list_costs(
            &p,
            &h.org,
            "b-prov",
            &CostFeedQuery {
                after: None,
                limit: Some(20),
                snapshot: false,
            },
        )
        .await
        .unwrap();
    assert!(
        feed.items
            .iter()
            .any(|i| i.task_id == t.id.as_str() && i.is_final && i.amount_microusd == "300000"),
        "expected final 300000 entry in cost feed, got {:?}",
        feed.items
    );

    shutdown.cancel();
    let _ = handle.await;
}

/// 1.3 (concurrent identical turn sends): racing identical `Sessions::send`
/// calls with the same idempotency key must admit one turn and hold ONE
/// reservation leg, never leaking orphaned legs from losing racers.
#[tokio::test]
async fn concurrent_identical_turn_sends_do_not_leak_reservation_legs() {
    let h = BudgetHarness::new(0).await;
    let b = Budgets::new(h.deps.clone());
    let sessions = Arc::new(daimyo_engine::session::Sessions::new(h.deps.clone()));
    let p = h.principal();

    b.create(
        &p,
        &CreateBudget {
            org: h.org.clone(),
            id: Some("b-turn-race".to_owned()),
            parent_id: None,
            period: BudgetPeriod::Lifetime,
            limit_microusd: 50_000_000,
            enabled: true,
            idempotency_key: Some("c-turn-race".to_owned()),
        },
    )
    .await
    .unwrap();

    let sess = sessions
        .create(
            &p,
            &daimyo_engine::session::CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: AgentName::new(AGENT).unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                idle_ttl: None,
                max_lifetime: None,
                message: None,
                files: Vec::new(),
                outcome: None,
                idempotency_key: "sess-race-1".to_owned(),
                trigger: TriggerKind::Api,
                memory: Vec::new(),
                key: None,
                on_closed: Default::default(),
                expected_revision: None,
                grant_scope: None,
                accounting: Some(AccountingBinding {
                    budget_id: "b-turn-race".to_owned(),
                    budget_org: None,
                    label: Some("race".to_owned()),
                    operation: None,
                }),
            },
        )
        .await
        .expect("session created");

    // Hold a FOR UPDATE lock on the session row briefly so both concurrent
    // identical sends deterministically pass the early non-locking lookup and
    // serialize on `sessions::lock_state`.
    let mut hold_tx = h.deps.store.engine_tx().await.unwrap();
    sqlx::query("SELECT id FROM sessions WHERE id = $1 FOR UPDATE")
        .bind(sess.id.as_str())
        .fetch_one(&mut *hold_tx)
        .await
        .unwrap();

    let send_a = tokio::spawn({
        let sessions = Arc::clone(&sessions);
        let p = p.clone();
        let sid = sess.id.clone();
        async move {
            sessions
                .send(
                    &p,
                    &sid,
                    &daimyo_engine::session::SendMessage {
                        input: json!({"msg": "same"}),
                        idempotency_key: "same-turn-key".to_owned(),
                        trigger: TriggerKind::Api,
                        ..Default::default()
                    },
                )
                .await
        }
    });
    let send_b = tokio::spawn({
        let sessions = Arc::clone(&sessions);
        let p = p.clone();
        let sid = sess.id.clone();
        async move {
            sessions
                .send(
                    &p,
                    &sid,
                    &daimyo_engine::session::SendMessage {
                        input: json!({"msg": "same"}),
                        idempotency_key: "same-turn-key".to_owned(),
                        trigger: TriggerKind::Api,
                        ..Default::default()
                    },
                )
                .await
        }
    });
    // Wait until both tasks have passed early lookup and are blocked on the session lock.
    tokio::time::sleep(Duration::from_millis(150)).await;
    hold_tx.commit().await.unwrap();

    let turn_a = send_a.await.unwrap().expect("send A succeeds");
    let turn_b = send_b.await.unwrap().expect("send B succeeds");
    assert_eq!(
        turn_a.task.id, turn_b.task.id,
        "concurrent retries return the same turn"
    );

    // Only ONE $1.00 reservation leg should exist, never 2!
    let after = b.get(&p, &h.org, "b-turn-race").await.unwrap();
    assert_eq!(
        after.reserved_microusd, "1000000",
        "concurrent identical turn sends leaked reservation legs: got {}",
        after.reserved_microusd
    );
}

/// Section 2.2: member background-job spend must still count against a
/// budget-backed swarm's `swarm:<id>` ceiling.
#[tokio::test]
async fn swarm_member_background_job_spend_counts_against_swarm_budget() {
    let h = BudgetHarness::new(0).await;
    let b = Budgets::new(h.deps.clone());
    let swarms = daimyo_engine::Swarms::new(h.deps.clone());
    let sessions = daimyo_engine::session::Sessions::new(h.deps.clone());
    let p = h.principal();

    // Create a swarm with $1.00 budget (creates `swarm:<id>`).
    let swarm = swarms
        .create(
            &p,
            &daimyo_engine::swarm::CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                ttl: Some(Duration::from_secs(3600)),
                budget_usd: Some(1.0),
                member_turn_budget_usd: Some(1.0),
                idempotency_key: "sw-bg-spend".to_owned(),
                members: vec![daimyo_engine::swarm::CreateSwarmMember {
                    agent: AgentName::new(AGENT).unwrap(),
                    operation: OperationName::new("say").unwrap(),
                    endpoint: None,
                    alias: Some("bg".to_owned()),
                    idle_ttl: None,
                    turn_budget_usd: None,
                    warm: false,
                    reply_to: None,
                    memory: Vec::new(),
                    declared_memory: Vec::new(),
                    idempotency_key: None,
                }],
                ..Default::default()
            },
        )
        .await
        .expect("swarm created");

    let member_sid = swarm.members[0].session_id.clone();
    let swarm_budget_id = format!("swarm:{}", swarm.id);

    // Simulate a background-session user spend reading of $1.00 for the member
    // session and run the background spend rollup path.
    let user_id = daimyo_broker::session_user_id(&h.org, &member_sid);
    h.gateway.state.lock().unwrap().users.insert(
        user_id.clone(),
        SharedUserInfo {
            user_id,
            max_budget_microusd: Some(5_000_000),
            spend_microusd: 1_000_000,
        },
    );
    // Mark session's compiled revision as background-jobs-capable so
    // `refresh_background_session_spend` rolls the spend into the parent swarm.
    {
        let mut conn = h.deps.store.engine_conn().await.unwrap();
        let mut compiled: daimyo_config::CompiledRevision = serde_json::from_value(
            sqlx::query_scalar::<_, serde_json::Value>(
                "SELECT compiled FROM revisions WHERE org_id = $1 AND agent = $2 AND id = 'r-1'",
            )
            .bind(h.org.as_str())
            .bind(AGENT)
            .fetch_one(&mut *conn)
            .await
            .unwrap(),
        )
        .unwrap();
        compiled.config_contents = json!({
            "harness": {
                "backgroundJobs": {
                    "enabled": true,
                    "budgetUsd": 5.0
                }
            }
        });
        sqlx::query(
            "UPDATE revisions SET compiled = $1 WHERE org_id = $2 AND agent = $3 AND id = 'r-1'",
        )
        .bind(serde_json::to_value(&compiled).unwrap())
        .bind(h.org.as_str())
        .bind(AGENT)
        .execute(&mut *conn)
        .await
        .unwrap();
    }

    daimyo_engine::refresh_background_session_spend_for_test(&h.deps, &member_sid)
        .await
        .expect("background spend refreshed");

    let sb = b.get(&p, &h.org, &swarm_budget_id).await.unwrap();
    assert_eq!(
        sb.settled_microusd, "1000000",
        "member background spend must roll into swarm:<id> budget"
    );

    // Next turn on the swarm must now be refused because the $1.00 swarm budget is exhausted.
    let err = sessions
        .send(
            &p,
            &member_sid,
            &daimyo_engine::session::SendMessage {
                input: json!({}),
                idempotency_key: "sw-bg-turn-after".to_owned(),
                trigger: TriggerKind::Api,
                ..Default::default()
            },
        )
        .await
        .expect_err("exhausted swarm budget must refuse turn");
    assert_eq!(err.kind, ProblemKind::BudgetExceeded);
}

fn put_lifetime(
    org: &OrgName,
    id: &str,
    limit: i64,
    key: &str,
    if_none_match: bool,
    if_match: Option<i64>,
    parent: Option<&str>,
) -> PutBudget {
    PutBudget {
        org: org.clone(),
        id: id.into(),
        parent_id: parent.map(Into::into),
        period: BudgetPeriod::Lifetime,
        limit_microusd: limit,
        enabled: true,
        idempotency_key: key.into(),
        if_none_match,
        if_match,
        if_period_start: None,
    }
}

/// 1.1 (`RVD1`): concurrent guarded PUTs with the same `If-Match` must behave
/// as a true compare-and-set: exactly one succeeds (version 2), the loser gets
/// 412 PreconditionFailed, and LiteLLM holds the winner's limit.
#[tokio::test]
async fn put_if_match_is_compare_and_set_under_concurrent_slow_gateway() {
    let h = BudgetHarness::new(0).await;
    let b = Budgets::new(h.deps.clone());
    let p = h.principal();
    b.put(
        &p,
        &put_lifetime(&h.org, "b-cas", 1_000_000, "c", true, None, None),
    )
    .await
    .unwrap();

    h.gateway.state.lock().unwrap().upsert_delay_ms = 350;
    let pa = put_lifetime(&h.org, "b-cas", 5_000_000, "k-a", false, Some(1), None);
    let pb = put_lifetime(&h.org, "b-cas", 7_000_000, "k-b", false, Some(1), None);
    let (r1, r2) = tokio::join!(b.put(&p, &pa), b.put(&p, &pb));

    let (winner, loser) = match (r1, r2) {
        (Ok(w), Err(l)) => (w, l),
        (Err(l), Ok(w)) => (w, l),
        (Ok(a), Ok(b)) => panic!(
            "both guarded If-Match=1 PUTs succeeded: a.v={} b.v={}",
            a.version, b.version
        ),
        (Err(a), Err(b)) => panic!("both guarded PUTs failed: a={a:?} b={b:?}"),
    };
    assert_eq!(winner.version, 2);
    assert_eq!(loser.kind, ProblemKind::PreconditionFailed);

    let v = b.get(&p, &h.org, "b-cas").await.unwrap();
    assert_eq!(v.version, 2);
    assert_eq!(v.limit_microusd, winner.limit_microusd);
    let gw = h
        .gateway
        .state
        .lock()
        .unwrap()
        .users
        .get(&v.litellm_user_id)
        .cloned()
        .unwrap();
    assert_eq!(
        gw.max_budget_microusd,
        Some(winner.limit_microusd.parse::<i64>().unwrap())
    );
}

/// 1.2 (`RVD2`): if a create PUT fails during the gateway call, an identical
/// retry with the same `Idempotency-Key` and `If-None-Match: *` recovers the
/// budget to `synced` and allows subsequent task admissions.
#[tokio::test]
async fn create_retry_after_provider_failure_recovers_budget_and_allows_admission() {
    let h = BudgetHarness::new(0).await;
    let b = Budgets::new(h.deps.clone());
    let p = h.principal();

    h.gateway.state.lock().unwrap().fail_upserts = 1;
    let req = put_lifetime(
        &h.org,
        "b-recover",
        2_000_000,
        "create-rec",
        true,
        None,
        None,
    );

    let first = b
        .put(&p, &req)
        .await
        .expect_err("first create fails at gateway");
    assert_eq!(first.kind, ProblemKind::Unavailable);

    // Identical retry recovers via provider upsert and returns the created budget.
    let retry = b
        .put(&p, &req)
        .await
        .expect("identical retry must recover budget");
    assert_eq!(retry.version, 1);
    assert_eq!(retry.provider_state, "synced");
    assert_eq!(retry.limit_microusd, "2000000");

    // Third identical retry replays cleanly.
    let third = b
        .put(&p, &req)
        .await
        .expect("third identical retry replays");
    assert_eq!(third.version, 1);

    // A different key with If-None-Match: * is properly refused with 412.
    let dup = b
        .put(
            &p,
            &put_lifetime(
                &h.org,
                "b-recover",
                2_000_000,
                "create-other",
                true,
                None,
                None,
            ),
        )
        .await
        .expect_err("different key with If-None-Match must be refused");
    assert_eq!(dup.kind, ProblemKind::PreconditionFailed);

    // Task admission on the recovered budget succeeds.
    Admission::new(h.deps.clone())
        .create_task(&p, &h.task_req("t-rec", "b-recover", "op"))
        .await
        .expect("admission succeeds on recovered budget");
}

/// 1.1 (`RVD3`): concurrent `fund` `+1.00` top-ups serialize without losing an
/// increment, keyed retries are idempotent, and unkeyed `fund` is rejected.
#[tokio::test]
async fn fund_add_is_atomic_under_concurrency_and_requires_idempotency_key() {
    let h = BudgetHarness::new(0).await;
    let b = Budgets::new(h.deps.clone());
    let p = h.principal();

    b.put(
        &p,
        &put_lifetime(&h.org, "b-fund", 1_000_000, "c", true, None, None),
    )
    .await
    .unwrap();
    h.gateway.state.lock().unwrap().upsert_delay_ms = 250;

    let fa = FundBudget {
        limit_microusd: None,
        add_microusd: Some(1_000_000),
        if_match: None,
        idempotency_key: Some("f-1".into()),
        enabled: None,
    };
    let fb = FundBudget {
        limit_microusd: None,
        add_microusd: Some(1_000_000),
        if_match: None,
        idempotency_key: Some("f-2".into()),
        enabled: None,
    };
    let (ra, rb) = tokio::join!(
        b.fund(&p, &h.org, "b-fund", &fa),
        b.fund(&p, &h.org, "b-fund", &fb)
    );
    let r1 = ra.expect("fund 1 succeeds");
    let _r2 = rb.expect("fund 2 succeeds");

    let v = b.get(&p, &h.org, "b-fund").await.unwrap();
    assert_eq!(v.limit_microusd, "3000000", "both +1.00 top-ups must apply");
    let gw = h
        .gateway
        .state
        .lock()
        .unwrap()
        .users
        .get(&v.litellm_user_id)
        .cloned()
        .unwrap();
    assert_eq!(gw.max_budget_microusd, Some(3_000_000));

    // Retrying f-1 is idempotent: it returns the original result of f-1 (§8.4, R2 §2.1)
    // and must not add another $1.00 to the current budget.
    h.gateway.state.lock().unwrap().upsert_delay_ms = 0;
    let replay = b
        .fund(&p, &h.org, "b-fund", &fa)
        .await
        .expect("fund replay");
    assert_eq!(replay.limit_microusd, r1.limit_microusd);
    assert_eq!(replay.version, r1.version);
    let after = b.get(&p, &h.org, "b-fund").await.unwrap();
    assert_eq!(after.limit_microusd, "3000000");

    // Unkeyed fund is refused rather than generating a random key that doubles on retry.
    let unkeyed = FundBudget {
        limit_microusd: None,
        add_microusd: Some(1_000_000),
        if_match: None,
        idempotency_key: None,
        enabled: None,
    };
    let err = b
        .fund(&p, &h.org, "b-fund", &unkeyed)
        .await
        .expect_err("unkeyed fund must be refused");
    assert_eq!(err.kind, ProblemKind::InvalidInput);
}

/// 1.9: disabling a budget immediately fences its LiteLLM shared user AND its
/// descendants' shared users (setting `max_budget = 0`) so live keys stop paid
/// work in one call.
#[tokio::test]
async fn disable_budget_fences_live_shared_users_on_self_and_descendants() {
    let h = BudgetHarness::new(0).await;
    let b = Budgets::new(h.deps.clone());
    let p = h.principal();

    let parent = b
        .put(
            &p,
            &put_lifetime(&h.org, "b-dis-p", 5_000_000, "cp", true, None, None),
        )
        .await
        .unwrap();
    let child = b
        .put(
            &p,
            &put_lifetime(
                &h.org,
                "b-dis-c",
                3_000_000,
                "cc",
                true,
                None,
                Some("b-dis-p"),
            ),
        )
        .await
        .unwrap();

    // Before disable, both shared users have positive limits in LiteLLM.
    {
        let gw = h.gateway.state.lock().unwrap();
        assert_eq!(
            gw.users[&parent.litellm_user_id].max_budget_microusd,
            Some(5_000_000)
        );
        assert_eq!(
            gw.users[&child.litellm_user_id].max_budget_microusd,
            Some(3_000_000)
        );
    }

    let disabled = b
        .disable(&p, &h.org, "b-dis-p")
        .await
        .expect("disable parent");
    assert!(!disabled.enabled);

    // After disable, BOTH parent and descendant shared users are fenced to 0 in LiteLLM.
    {
        let gw = h.gateway.state.lock().unwrap();
        assert_eq!(
            gw.users[&parent.litellm_user_id].max_budget_microusd,
            Some(0),
            "disabling parent budget must fence its LiteLLM shared user"
        );
        assert_eq!(
            gw.users[&child.litellm_user_id].max_budget_microusd,
            Some(0),
            "disabling parent budget must fence descendant LiteLLM shared users"
        );
    }

    // Re-enabling parent via fund restores limits on parent and active children.
    let reenabled = b
        .fund(
            &p,
            &h.org,
            "b-dis-p",
            &FundBudget {
                limit_microusd: Some(5_000_000),
                add_microusd: None,
                if_match: None,
                idempotency_key: Some("reenable-p".into()),
                enabled: Some(true),
            },
        )
        .await
        .expect("re-enable parent");
    assert!(reenabled.enabled);
    {
        let gw = h.gateway.state.lock().unwrap();
        assert_eq!(
            gw.users[&parent.litellm_user_id].max_budget_microusd,
            Some(5_000_000)
        );
        assert_eq!(
            gw.users[&child.litellm_user_id].max_budget_microusd,
            Some(3_000_000)
        );
    }
}

/// M1 concurrency test (Review §3): 12 concurrent `Sessions::send` turns across
/// 12 distinct sessions sharing ONE parent budget (limit = $2.00, each turn
/// reserves $1.00). `Sessions::send` does NOT hold `tasks::lock_admission`, so
/// ONLY `daimyo-store/src/budgets.rs::lock_sorted` (`SELECT ... FOR UPDATE`)
/// prevents over-admission! Removing `FOR UPDATE` MUST fail this test.
#[tokio::test]
async fn concurrent_session_turns_across_sessions_enforce_shared_budget_limit() {
    let h = BudgetHarness::new(0).await;
    let b = Budgets::new(h.deps.clone());
    let sessions = Arc::new(daimyo_engine::session::Sessions::new(h.deps.clone()));
    let p = h.principal();

    b.create(
        &p,
        &CreateBudget {
            org: h.org.clone(),
            id: Some("b-m1-shared".to_owned()),
            parent_id: None,
            period: BudgetPeriod::Lifetime,
            limit_microusd: 2_000_000, // Exactly 2 turns at $1.00 each
            enabled: true,
            idempotency_key: Some("c-m1-shared".to_owned()),
        },
    )
    .await
    .unwrap();

    // Create 12 distinct sessions bound to `b-m1-shared`.
    let mut sess_ids = Vec::new();
    for i in 0..12 {
        let s = sessions
            .create(
                &p,
                &daimyo_engine::session::CreateSession {
                    org: h.org.clone(),
                    project: h.project.clone(),
                    agent: AgentName::new(AGENT).unwrap(),
                    operation: OperationName::new("say").unwrap(),
                    endpoint: None,
                    idle_ttl: None,
                    max_lifetime: None,
                    message: None,
                    files: Vec::new(),
                    outcome: None,
                    idempotency_key: format!("m1-sess-{i}"),
                    trigger: TriggerKind::Api,
                    memory: Vec::new(),
                    key: None,
                    on_closed: Default::default(),
                    expected_revision: None,
                    grant_scope: None,
                    accounting: Some(AccountingBinding {
                        budget_id: "b-m1-shared".to_owned(),
                        budget_org: None,
                        label: Some(format!("s-{i}")),
                        operation: None,
                    }),
                },
            )
            .await
            .expect("session created");
        sess_ids.push(s.id);
    }
    // Put all 12 sessions into `hot` state so `Sessions::send` skips the
    // cold-session `warm()` per-org lock — ONLY `budgets::lock_sorted`'s
    // `SELECT ... FOR UPDATE` serializes the concurrent reservations!
    {
        let mut conn = h.deps.store.engine_conn().await.unwrap();
        sqlx::query("UPDATE sessions SET state = 'hot' WHERE org_id = $1")
            .bind(ORG)
            .execute(&mut *conn)
            .await
            .unwrap();
    }

    // Fire 12 concurrent turns behind a barrier so they hit `reserve_for_task` together.
    let barrier = Arc::new(tokio::sync::Barrier::new(12));
    let mut handles = Vec::new();
    for (i, sid) in sess_ids.into_iter().enumerate() {
        let sessions = Arc::clone(&sessions);
        let barrier = Arc::clone(&barrier);
        let p = p.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            sessions
                .send(
                    &p,
                    &sid,
                    &daimyo_engine::session::SendMessage {
                        input: json!({"n": i}),
                        idempotency_key: format!("m1-turn-{i}"),
                        ..Default::default()
                    },
                )
                .await
        }));
    }

    let mut admitted = 0usize;
    let mut budget_exceeded = 0usize;
    for h in handles {
        match h.await.unwrap() {
            Ok(_) => admitted += 1,
            Err(err) if err.kind == ProblemKind::BudgetExceeded => budget_exceeded += 1,
            Err(other) => panic!("unexpected error on concurrent turn send: {other:?}"),
        }
    }

    assert_eq!(
        admitted, 2,
        "shared $2.00 budget with $1.00/turn cap must admit exactly 2 of 12 concurrent session turns (admitted={admitted}, exceeded={budget_exceeded})"
    );
    assert_eq!(budget_exceeded, 10);

    // Part 2 (deterministic M1 lock check): open 8 concurrent Postgres
    // transactions simultaneously behind a barrier (no audit/org lock in front)
    // and race `budgets::reserve_for_task` on one fresh $2.00 budget ($1.00/task).
    // Without `SELECT ... FOR UPDATE` in `lock_sorted`, all 8 transactions read
    // reserved=0 and over-admit > 2 tasks!
    b.create(
        &p,
        &CreateBudget {
            org: h.org.clone(),
            id: Some("b-m1-tx-race".to_owned()),
            parent_id: None,
            period: BudgetPeriod::Lifetime,
            limit_microusd: 2_000_000,
            enabled: true,
            idempotency_key: Some("c-m1-tx-race".to_owned()),
        },
    )
    .await
    .unwrap();

    // Pre-insert 8 task rows so FK constraints on `budget_reservation_legs` hold.
    let mut task_ids = Vec::new();
    for _ in 0..8 {
        let tid = daimyo_types::ids::TaskId::generate();
        let mut conn = h.deps.store.engine_conn().await.unwrap();
        daimyo_store::tasks::insert(
            &mut conn,
            &daimyo_store::tasks::NewTask {
                id: tid.clone(),
                org: h.org.clone(),
                project: h.project.clone(),
                agent: AgentName::new(AGENT).unwrap(),
                operation: OperationName::new("say").unwrap(),
                revision: daimyo_types::ids::RevisionId::new("r-1").unwrap(),
                state: TaskState::Pending,
                input: json!({}),
                trigger: json!({"kind": "api", "by": "user:m1"}),
                principal: p.sub(),
                act: None,
                deadline: chrono::Utc::now() + chrono::Duration::minutes(10),
                session_id: None,
                files: json!([]),
                outcome: None,
                endpoint: None,
                config_version: 1,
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
        task_ids.push(tid);
    }

    let tx_barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut tx_handles = Vec::new();
    for tid in task_ids {
        let store = h.deps.store.clone();
        let org = h.org.clone();
        let barrier = Arc::clone(&tx_barrier);
        tx_handles.push(tokio::spawn(async move {
            let mut tx = store.engine_tx().await.unwrap();
            barrier.wait().await;
            let res = daimyo_engine::budgets::reserve_for_task(
                &mut tx,
                &org,
                "b-m1-tx-race",
                &tid,
                Some(1_000_000),
            )
            .await;
            if res.is_ok() {
                tx.commit().await.unwrap();
            }
            res
        }));
    }

    let mut tx_admitted = 0usize;
    let mut tx_exceeded = 0usize;
    for handle in tx_handles {
        match handle.await.unwrap() {
            Ok(_) => tx_admitted += 1,
            Err(err) if err.kind == ProblemKind::BudgetExceeded => tx_exceeded += 1,
            Err(other) => panic!("unexpected reserve error: {other:?}"),
        }
    }
    assert_eq!(
        tx_admitted, 2,
        "M1: lock_sorted FOR UPDATE must serialize concurrent reservations so at most 2 of 8 succeed (admitted={tx_admitted}, exceeded={tx_exceeded})"
    );
    assert_eq!(tx_exceeded, 6);
}

/// 4.1 + 5.2: background-session ceiling MUST actually be gated by the
/// `session-bg:<id>` Budget resource (disabling blocks it, funding raises it),
/// not just a write-only mirror of the static revision JSON.
#[tokio::test]
async fn background_session_ceiling_is_enforced_by_session_bg_budget() {
    let h = BudgetHarness::new(0).await;
    let b = Budgets::new(h.deps.clone());
    let sessions = daimyo_engine::session::Sessions::new(h.deps.clone());
    let p = h.principal();

    // Enable backgroundJobs with budgetUsd = 5.0 on the agent's compiled revision.
    {
        let mut conn = h.deps.store.engine_conn().await.unwrap();
        sqlx::query(
            "UPDATE revisions \
             SET compiled = jsonb_set(compiled, '{configContents}', '{\"harness\":{\"backgroundJobs\":{\"enabled\":true,\"budgetUsd\":5.0}}}'::jsonb) \
             WHERE org_id = $1 AND agent = $2 AND id = 'r-1'",
        )
        .bind(ORG)
        .bind(AGENT)
        .execute(&mut *conn)
        .await
        .unwrap();
    }

    let sess = sessions
        .create(
            &p,
            &daimyo_engine::session::CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: AgentName::new(AGENT).unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                idle_ttl: None,
                max_lifetime: None,
                message: None,
                files: Vec::new(),
                outcome: None,
                idempotency_key: "bg-budget-sess-1".to_owned(),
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
        .expect("bg session created");

    let bg_budget_id = format!("session-bg:{}", sess.id);
    let bg_view = b
        .get(&p, &h.org, &bg_budget_id)
        .await
        .expect("session-bg budget created");
    assert_eq!(bg_view.limit_microusd, "5000000");

    // 1. Disabling `session-bg:<id>` MUST reduce effective background budget to 0.0.
    b.disable(&p, &h.org, &bg_budget_id)
        .await
        .expect("disable session-bg");
    let disabled_cap = daimyo_engine::budgets::background_session_budget(&h.deps, &sess.id)
        .await
        .expect("read bg cap");
    assert_eq!(
        disabled_cap,
        Some(0.0),
        "disabling session-bg:<id> must zero the enforced background ceiling"
    );

    // 2. Re-enabling and funding `session-bg:<id>` to $8.00 MUST dynamically raise the live ceiling!
    b.fund(
        &p,
        &h.org,
        &bg_budget_id,
        &FundBudget {
            limit_microusd: Some(8_000_000),
            add_microusd: None,
            if_match: None,
            idempotency_key: Some("fund-bg-8".into()),
            enabled: Some(true),
        },
    )
    .await
    .expect("fund session-bg");
    let raised_cap = daimyo_engine::budgets::background_session_budget(&h.deps, &sess.id)
        .await
        .expect("read raised bg cap");
    assert_eq!(
        raised_cap,
        Some(8.0),
        "funding session-bg:<id> must dynamically raise the enforced background ceiling"
    );
}

/// R2 §2.1:
/// 1) A retried pending PUT MUST still compare against the If-Match it carried:
///    PUT A (If-Match: 1) fails -> PUT B (If-Match: 1) succeeds (v2) -> PUT A retry MUST get 412!
/// 2) Fund A (+1.00) fails -> Fund B (+1.00) succeeds (2.00) -> Fund A retry MUST reach 3.00!
/// 3) Replaying applied Fund B after Fund A MUST return Fund B's original result (2.00), not 3.00!
#[tokio::test]
async fn retried_pending_put_honors_if_match_and_applied_fund_returns_original_result() {
    let h = BudgetHarness::new(0).await;
    let b = Budgets::new(h.deps.clone());
    let p = h.principal();

    // Part 1: PUT A (If-Match: 1) fails at gateway -> PUT B (If-Match: 1) wins v2 -> PUT A retry MUST fail with 412.
    b.create(
        &p,
        &CreateBudget {
            org: h.org.clone(),
            id: Some("b-r2-put".to_owned()),
            parent_id: None,
            period: BudgetPeriod::Lifetime,
            limit_microusd: 5_000_000,
            enabled: true,
            idempotency_key: Some("create-r2-put".to_owned()),
        },
    )
    .await
    .unwrap();

    h.gateway.state.lock().unwrap().fail_upserts = 1;
    let put_a = PutBudget {
        org: h.org.clone(),
        id: "b-r2-put".to_owned(),
        parent_id: None,
        period: BudgetPeriod::Lifetime,
        limit_microusd: 10_000_000,
        enabled: true,
        idempotency_key: "put-a-key".to_owned(),
        if_none_match: false,
        if_match: Some(1),
        if_period_start: None,
    };
    let err_a = b.put(&p, &put_a).await.expect_err("PUT A fails at gateway");
    assert_eq!(err_a.kind, ProblemKind::Unavailable);

    // Gateway recovers; PUT B (If-Match: 1) wins version 2 with limit = 20_000_000.
    h.gateway.state.lock().unwrap().fail_upserts = 0;
    let put_b = PutBudget {
        org: h.org.clone(),
        id: "b-r2-put".to_owned(),
        parent_id: None,
        period: BudgetPeriod::Lifetime,
        limit_microusd: 20_000_000,
        enabled: true,
        idempotency_key: "put-b-key".to_owned(),
        if_none_match: false,
        if_match: Some(1),
        if_period_start: None,
    };
    let b_res = b.put(&p, &put_b).await.expect("PUT B wins v2");
    assert_eq!(b_res.version, 2);
    assert_eq!(b_res.limit_microusd, "20000000");

    // Retrying PUT A (If-Match: 1) MUST be refused with 412 PreconditionFailed — NEVER overwrite B!
    let retry_a = b
        .put(&p, &put_a)
        .await
        .expect_err("retried PUT A with stale If-Match: 1 must fail with 412");
    assert_eq!(retry_a.kind, ProblemKind::PreconditionFailed);
    let current = b.get(&p, &h.org, "b-r2-put").await.unwrap();
    assert_eq!(current.version, 2);
    assert_eq!(current.limit_microusd, "20000000");

    // Part 2: Fund A (+1.00) fails -> Fund B (+1.00) succeeds (2.00) -> Fund A retry reaches 3.00,
    //         and replaying applied Fund B returns Fund B's original result (2.00)!
    b.create(
        &p,
        &CreateBudget {
            org: h.org.clone(),
            id: Some("b-r2-fund".to_owned()),
            parent_id: None,
            period: BudgetPeriod::Lifetime,
            limit_microusd: 1_000_000,
            enabled: true,
            idempotency_key: Some("create-r2-fund".to_owned()),
        },
    )
    .await
    .unwrap();

    h.gateway.state.lock().unwrap().fail_upserts = 1;
    let fund_a = FundBudget {
        limit_microusd: None,
        add_microusd: Some(1_000_000),
        if_match: None,
        idempotency_key: Some("fund-a-key".to_owned()),
        enabled: None,
    };
    assert_eq!(
        b.fund(&p, &h.org, "b-r2-fund", &fund_a)
            .await
            .unwrap_err()
            .kind,
        ProblemKind::Unavailable
    );

    h.gateway.state.lock().unwrap().fail_upserts = 0;
    let fund_b = FundBudget {
        limit_microusd: None,
        add_microusd: Some(1_000_000),
        if_match: None,
        idempotency_key: Some("fund-b-key".to_owned()),
        enabled: None,
    };
    let fb_res = b
        .fund(&p, &h.org, "b-r2-fund", &fund_b)
        .await
        .expect("Fund B succeeds");
    assert_eq!(fb_res.limit_microusd, "2000000");
    assert_eq!(fb_res.version, 2);

    // Retrying Fund A (+1.00) must now apply on top of 2.00 -> 3.00!
    let fa_res = b
        .fund(&p, &h.org, "b-r2-fund", &fund_a)
        .await
        .expect("Fund A retry applies +1.00 on top of Fund B");
    assert_eq!(
        fa_res.limit_microusd, "3000000",
        "retried pending +1.00 fund after intervening +1.00 must reach 3.00, not overwrite with 2.00"
    );

    // Replaying applied Fund B MUST return Fund B's original result (2.00, v2), NOT current (3.00, v3)!
    let fb_replay = b
        .fund(&p, &h.org, "b-r2-fund", &fund_b)
        .await
        .expect("Fund B replay succeeds");
    assert_eq!(
        fb_replay.limit_microusd, "2000000",
        "applied fund replay must return the original mutation result (§8.4, R2 §2.1)"
    );
    assert_eq!(fb_replay.version, 2);
}

/// R2 §2.2:
/// 1) PUT or fund on a child of a disabled ancestor MUST NOT push the child's
///    own limit to LiteLLM (child's gateway user stays fenced at 0).
/// 2) When gateway fencing fails during `disable`, `disable` MUST return an
///    error (`Unavailable`) and leave `provider_state != "synced"`.
#[tokio::test]
async fn disabled_ancestor_blocks_child_gateway_push_and_disable_fails_when_fencing_fails() {
    let h = BudgetHarness::new(0).await;
    let b = Budgets::new(h.deps.clone());
    let p = h.principal();

    let parent = b
        .create(
            &p,
            &CreateBudget {
                org: h.org.clone(),
                id: Some("b-r2-anc-p".to_owned()),
                parent_id: None,
                period: BudgetPeriod::Lifetime,
                limit_microusd: 10_000_000,
                enabled: true,
                idempotency_key: Some("c-r2-anc-p".to_owned()),
            },
        )
        .await
        .unwrap();
    let child = b
        .create(
            &p,
            &CreateBudget {
                org: h.org.clone(),
                id: Some("b-r2-anc-c".to_owned()),
                parent_id: Some("b-r2-anc-p".to_owned()),
                period: BudgetPeriod::Lifetime,
                limit_microusd: 4_000_000,
                enabled: true,
                idempotency_key: Some("c-r2-anc-c".to_owned()),
            },
        )
        .await
        .unwrap();

    // Disable parent -> both parent and child fenced at 0.
    b.disable(&p, &h.org, "b-r2-anc-p").await.unwrap();
    assert_eq!(
        h.gateway.state.lock().unwrap().users[&child.litellm_user_id].max_budget_microusd,
        Some(0)
    );

    // Fund child while parent is disabled -> DB limit updates to 6_000_000,
    // but LiteLLM shared user MUST stay fenced at 0!
    let funded_child = b
        .fund(
            &p,
            &h.org,
            "b-r2-anc-c",
            &FundBudget {
                limit_microusd: Some(6_000_000),
                add_microusd: None,
                if_match: None,
                idempotency_key: Some("fund-child-under-disabled-parent".to_owned()),
                enabled: None,
            },
        )
        .await
        .expect("child fund succeeds in DB");
    assert_eq!(funded_child.limit_microusd, "6000000");
    assert_eq!(
        h.gateway.state.lock().unwrap().users[&child.litellm_user_id].max_budget_microusd,
        Some(0),
        "funding a child under a disabled ancestor must NOT push its own limit to LiteLLM"
    );

    // Re-enable parent -> child's new 6_000_000 limit is restored!
    b.fund(
        &p,
        &h.org,
        "b-r2-anc-p",
        &FundBudget {
            limit_microusd: Some(10_000_000),
            add_microusd: None,
            if_match: None,
            idempotency_key: Some("reenable-r2-anc-p".to_owned()),
            enabled: Some(true),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        h.gateway.state.lock().unwrap().users[&child.litellm_user_id].max_budget_microusd,
        Some(6_000_000)
    );

    // Now fail gateway upsert during `disable`: MUST return Unavailable and leave
    // `provider_state != "synced"`.
    h.gateway.state.lock().unwrap().fail_upserts = 1;
    let dis_err = b
        .disable(&p, &h.org, &parent.id)
        .await
        .expect_err("disable must return error when gateway fencing fails");
    assert_eq!(dis_err.kind, ProblemKind::Unavailable);
    h.gateway.state.lock().unwrap().fail_upserts = 0;

    let after_failed_disable = b.get(&p, &h.org, &parent.id).await.unwrap();
    assert!(!after_failed_disable.enabled);
    assert_ne!(
        after_failed_disable.provider_state, "synced",
        "failed disable fencing must NOT leave provider_state=synced"
    );
}

/// R2 §2.5 + R3 G2 New 1 & New 5: 40 concurrent `fund` calls on the same budget
/// against a slow gateway (`upsert_delay_ms = 25`) use short transaction-scoped
/// locks with optimistic CAS retry (never holding DB connections across gateway
/// I/O), so ALL 40 succeed with zero pool deadlocks and zero 503s!
#[tokio::test]
async fn forty_way_concurrent_fund_uses_pooled_locks_without_pool_exhaustion() {
    let h = BudgetHarness::new(0).await;
    let b = Arc::new(Budgets::new(Arc::clone(&h.deps)));
    let p = h.principal();

    b.create(
        &p,
        &CreateBudget {
            org: h.org.clone(),
            id: Some("b-40way".to_owned()),
            parent_id: None,
            period: BudgetPeriod::Lifetime,
            limit_microusd: 1_000_000,
            enabled: true,
            idempotency_key: Some("create-40way".to_owned()),
        },
    )
    .await
    .unwrap();

    h.gateway.state.lock().unwrap().upsert_delay_ms = 20;

    let mut set = tokio::task::JoinSet::new();
    for i in 0..40 {
        let b = Arc::clone(&b);
        let p = p.clone();
        let org = h.org.clone();
        set.spawn(async move {
            b.fund(
                &p,
                &org,
                "b-40way",
                &FundBudget {
                    limit_microusd: None,
                    add_microusd: Some(100_000),
                    if_match: None,
                    idempotency_key: Some(format!("fund-40way-{i}")),
                    enabled: None,
                },
            )
            .await
        });
    }
    let mut succeeded = 0usize;
    while let Some(res) = set.join_next().await {
        res.expect("task did not panic")
            .expect("concurrent fund must succeed without deadlock or 503");
        succeeded += 1;
    }
    assert_eq!(succeeded, 40);

    let final_view = b.get(&p, &h.org, "b-40way").await.unwrap();
    assert_eq!(final_view.limit_microusd, "5000000");
    assert_eq!(final_view.version, 41);
    assert_eq!(
        h.gateway.state.lock().unwrap().users[&final_view.litellm_user_id].max_budget_microusd,
        Some(5_000_000)
    );
}

/// R3 G2 New 4: a parent `disable` racing an in-flight child `PUT` (slow
/// gateway) MUST ALWAYS end with the child's LiteLLM shared user fenced at `0`!
#[tokio::test]
async fn parent_disable_racing_inflight_child_put_leaves_child_fenced_at_zero() {
    let h = BudgetHarness::new(0).await;
    let b = Arc::new(Budgets::new(Arc::clone(&h.deps)));
    let p = h.principal();

    let parent = b
        .create(
            &p,
            &CreateBudget {
                org: h.org.clone(),
                id: Some("b-r3-race-p".to_owned()),
                parent_id: None,
                period: BudgetPeriod::Lifetime,
                limit_microusd: 10_000_000,
                enabled: true,
                idempotency_key: Some("c-r3-race-p".to_owned()),
            },
        )
        .await
        .unwrap();
    let child = b
        .create(
            &p,
            &CreateBudget {
                org: h.org.clone(),
                id: Some("b-r3-race-c".to_owned()),
                parent_id: Some(parent.id.clone()),
                period: BudgetPeriod::Lifetime,
                limit_microusd: 1_000_000,
                enabled: true,
                idempotency_key: Some("c-r3-race-c".to_owned()),
            },
        )
        .await
        .unwrap();

    // Slow down gateway so child's Phase 2 (`3.50`) is in flight when parent `disable` runs.
    h.gateway.state.lock().unwrap().upsert_delay_ms = 120;

    let b_child = Arc::clone(&b);
    let p_child = p.clone();
    let org_child = h.org.clone();
    let child_id = child.id.clone();
    let child_fut = tokio::spawn(async move {
        b_child
            .put(
                &p_child,
                &PutBudget {
                    org: org_child,
                    id: child_id,
                    parent_id: Some("b-r3-race-p".to_owned()),
                    period: BudgetPeriod::Lifetime,
                    limit_microusd: 3_500_000,
                    enabled: true,
                    idempotency_key: "put-child-race".to_owned(),
                    if_none_match: false,
                    if_match: Some(1),
                    if_period_start: None,
                },
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    b.disable(&p, &h.org, &parent.id)
        .await
        .expect("parent disable succeeds");
    child_fut
        .await
        .expect("child task did not panic")
        .expect("child put completes");

    let parent_after = b.get(&p, &h.org, &parent.id).await.unwrap();
    assert!(!parent_after.enabled);
    assert_eq!(
        h.gateway.state.lock().unwrap().users[&child.litellm_user_id].max_budget_microusd,
        Some(0),
        "child shared user MUST end fenced at 0 after concurrent parent disable, never 3.50"
    );
}

/// R3 G2: a concurrent `:revoke-grants` racing inside `install_turn_model_key`'s
/// `replace_grants` on a live budget-bound session must NEVER leave the pod with
/// a freshly installed non-revoked per-turn key.
#[tokio::test]
async fn per_turn_install_race_with_revocation_stays_fenced() {
    use daimyo_launcher::{Backend, Handle, LaunchError, LaunchSpec};

    struct PerTurnRaceBackend {
        inner: Arc<FakeBackend>,
        entered_install: Arc<tokio::sync::Notify>,
        release_install: Arc<tokio::sync::Notify>,
        paused_once: std::sync::atomic::AtomicBool,
        handle: Arc<Mutex<Option<Handle>>>,
    }

    #[async_trait::async_trait]
    impl Backend for PerTurnRaceBackend {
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
            let (h, u) = self.inner.start(spec).await?;
            *self.handle.lock().unwrap() = Some(h.clone());
            Ok((h, u))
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
        async fn replace_grants(
            &self,
            handle: &Handle,
            grants: &daimyo_types::grants::GrantsFile,
        ) -> Result<(), LaunchError> {
            if !grants.revoked
                && !self
                    .paused_once
                    .swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                self.entered_install.notify_one();
                self.release_install.notified().await;
            }
            self.inner.replace_grants(handle, grants).await
        }
        async fn read_grants(
            &self,
            handle: &Handle,
        ) -> Result<daimyo_types::grants::GrantsFile, LaunchError> {
            self.inner.read_grants(handle).await
        }
        fn supports_workspace_pvc(&self) -> bool {
            self.inner.supports_workspace_pvc()
        }
        async fn ensure_workspace_pvc(
            &self,
            namespace: &str,
            target: &daimyo_launcher::LaunchTarget,
            pvc: &str,
            storage_class: &str,
            size: &str,
            from_snapshot: Option<&str>,
        ) -> Result<(), LaunchError> {
            self.inner
                .ensure_workspace_pvc(namespace, target, pvc, storage_class, size, from_snapshot)
                .await
        }
        async fn delete_workspace_pvc(
            &self,
            namespace: &str,
            pvc: &str,
        ) -> Result<(), LaunchError> {
            self.inner.delete_workspace_pvc(namespace, pvc).await
        }
    }

    let h = BudgetHarness::new(0).await;
    let inner = Arc::new(FakeBackend::new());
    let entered_install = Arc::new(tokio::sync::Notify::new());
    let release_install = Arc::new(tokio::sync::Notify::new());
    let handle_slot = Arc::new(Mutex::new(None));
    let race_backend = Arc::new(PerTurnRaceBackend {
        inner: inner.clone(),
        entered_install: entered_install.clone(),
        release_install: release_install.clone(),
        paused_once: std::sync::atomic::AtomicBool::new(false),
        handle: handle_slot.clone(),
    });
    let mut cfg = h.deps.cfg.clone();
    cfg.workspace_pvc = Some(daimyo_engine::WorkspacePvcConfig {
        storage_class: "test".into(),
        snapshot_class: String::new(),
        default_size: "1Gi".into(),
        pvc_grace: Duration::from_secs(60),
        compaction_interval: Duration::from_secs(60),
    });
    let deps = Arc::new(EngineDeps {
        store: h.deps.store.clone(),
        live: None,
        authz: h.deps.authz.clone(),
        broker: h.deps.broker.clone(),
        backend: race_backend,
        cfg,
        metrics: h.deps.metrics.clone(),
        archive: None,
        workflow: None,
        sandbox: None,
        a2a_http: h.deps.a2a_http.clone(),
        search: h.deps.search.clone(),
    });
    let budgets = Budgets::new(deps.clone());
    let sessions = daimyo_engine::session::Sessions::new(deps.clone());
    let p = h.principal();

    budgets
        .create(
            &p,
            &CreateBudget {
                org: h.org.clone(),
                id: Some("b-r3-per-turn".to_owned()),
                parent_id: None,
                period: BudgetPeriod::Lifetime,
                limit_microusd: 5_000_000,
                enabled: true,
                idempotency_key: Some("c-r3-per-turn".to_owned()),
            },
        )
        .await
        .unwrap();

    let created = sessions
        .create(
            &p,
            &daimyo_engine::session::CreateSession {
                org: h.org.clone(),
                project: h.project.clone(),
                agent: AgentName::new(AGENT).unwrap(),
                operation: OperationName::new("say").unwrap(),
                endpoint: None,
                idle_ttl: None,
                max_lifetime: None,
                message: Some(json!({"prompt": "turn 1"})),
                files: Vec::new(),
                outcome: None,
                idempotency_key: "r3-per-turn-sess".into(),
                trigger: TriggerKind::Api,
                memory: Vec::new(),
                key: None,
                on_closed: Default::default(),
                expected_revision: None,
                grant_scope: None,
                accounting: Some(daimyo_types::budget::AccountingBinding {
                    budget_id: "b-r3-per-turn".to_owned(),
                    budget_org: None,
                    label: None,
                    operation: None,
                }),
            },
        )
        .await
        .expect("create budget-bound session");

    let shutdown = CancellationToken::new();
    let engine_task = tokio::spawn(daimyo_engine::session::run(deps.clone(), shutdown.clone()));

    // Wait until `install_turn_model_key` is paused inside `replace_grants`.
    tokio::time::timeout(Duration::from_secs(10), entered_install.notified())
        .await
        .expect("supervisor reached per-turn replace_grants");

    let gs_before = sessions.grant_state(&p, &created.id).await.unwrap();
    let rev = sessions
        .revoke_grants(
            &p,
            &created.id,
            &daimyo_engine::RevokeGrants {
                epoch: Some(gs_before.epoch),
                effective_digest: gs_before.effective_digest.clone(),
            },
        )
        .await
        .expect("revoke during per-turn install");
    assert_eq!(
        rev.state,
        daimyo_store::grant_state::GrantDrainState::Drained
    );

    // Resume the racing `install_turn_model_key` call; the one-way latch + post-check
    // must keep the pod fenced with `revoked: true` and fail the turn!
    release_install.notify_one();
    tokio::time::sleep(Duration::from_millis(250)).await;

    let pod_handle = handle_slot.lock().unwrap().clone().expect("pod started");
    if let Ok(live_grants) = inner.read_grants(&pod_handle).await {
        assert!(
            live_grants.revoked && live_grants.grants.is_empty(),
            "pod must NEVER retain per-turn key after concurrent revocation: {live_grants:?}"
        );
    }
    let gs_after = sessions.grant_state(&p, &created.id).await.unwrap();
    assert_eq!(
        gs_after.state,
        daimyo_store::grant_state::GrantDrainState::Drained
    );

    shutdown.cancel();
    let _ = engine_task.await;
}
