//! Integration tests for durable model-free command tasks (§8.6), including
//! SandboxClass validation, grant allowlists, idempotency, zero-cost accounting,
//! cancellation, and recovery by ID after an engine restart.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use daimyo_authz::Authorizer;
use daimyo_broker::{
    Broker, BrokerConfig, ModelKeyRequest, ModelKeys, SharedUserInfo, StaticSecrets,
};
use daimyo_engine::budgets::{Budgets, COST_EVENT_TYPE, CostFeedPage, CostFeedQuery, CreateBudget};
use daimyo_engine::command_task::CreateCommandTask;
use daimyo_engine::{Admission, AuthzSource, Engine, EngineConfig, EngineDeps, Metrics};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::FakeBackend;
use daimyo_store::Store;
use daimyo_types::budget::{AccountingBinding, BudgetPeriod};
use daimyo_types::command_task::CommandTaskOutcome;
use daimyo_types::crd::{
    Duration as CrdDuration, GitConfig, GitGrant, GrantSpec, ModelGrant, OrgSpec, Quotas,
    Resources, SandboxClassSpec,
};
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::ProblemKind;
use daimyo_types::task::TaskState;
use serde_json::json;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use url::Url;

const ORG: &str = "seven30";
const PROJECT: &str = "cicada";
const FIXED_IMAGE: &str = "registry.example/runner@sha256:1111111111111111111111111111111111111111111111111111111111111111";
const REPO_IMAGE_OK: &str = "registry.example/tools/cli@sha256:2222222222222222222222222222222222222222222222222222222222222222";
const OTHER_IMAGE: &str = "registry.example/runner@sha256:3333333333333333333333333333333333333333333333333333333333333333";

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

struct StubModelKeys;

#[async_trait::async_trait]
impl ModelKeys for StubModelKeys {
    async fn create(
        &self,
        _req: ModelKeyRequest,
    ) -> Result<(String, daimyo_types::grants::SecretString), daimyo_broker::BrokerError> {
        panic!("command tasks must never mint model keys")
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

struct BaselineAuthz;

#[async_trait::async_trait]
impl AuthzSource for BaselineAuthz {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
        let policy = (
            "org-command-tasks".to_owned(),
            r#"permit(principal is User, action == Action::"sandbox::create", resource is SandboxClass);"#.to_owned(),
        );
        Ok(Arc::new(
            Authorizer::for_org(&[policy]).expect("baseline + sandbox create"),
        ))
    }
}

struct CommandHarness {
    _db: daimyo_store::TestDatabase,
    store: Store,
    deps: Arc<EngineDeps>,
    org: OrgName,
    project: ProjectName,
}

impl CommandHarness {
    async fn new(backend: Arc<FakeBackend>) -> Self {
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
            git: Some(GitConfig {
                base_url: None,
                identity: Default::default(),
                allowed_repos: vec!["github.com/seven30/*".to_owned()],
                author: None,
            }),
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

        let repo_class = serde_json::to_value(SandboxClassSpec {
            egress: Vec::new(),
            image: None,
            image_repository: Some("registry.example/tools/".to_owned()),
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "512Mi".to_owned(),
                workspace: "1Gi".to_owned(),
                requests: None,
            },
            default_ttl: CrdDuration::parse("5m").unwrap(),
            max_ttl: CrdDuration::parse("15m").unwrap(),
            env: Default::default(),
            nix: false,
            runtime_class_name: None,
            swarm: None,
        })
        .unwrap();

        {
            let mut conn = store.engine_conn().await.unwrap();
            daimyo_store::orgs::upsert(&mut conn, ORG, &org_spec, 1)
                .await
                .unwrap();
            daimyo_store::projects::upsert(&mut conn, ORG, PROJECT, &json!({}), 1)
                .await
                .unwrap();
            daimyo_store::sandboxes::upsert_class(
                &mut conn,
                ORG,
                "fixed-runner",
                &fixed_class,
                1,
                true,
            )
            .await
            .unwrap();
            daimyo_store::sandboxes::upsert_class(
                &mut conn,
                ORG,
                "repo-runner",
                &repo_class,
                1,
                true,
            )
            .await
            .unwrap();
        }

        let deps = Self::build_deps(&store, Arc::clone(&backend), &org, "replica-1");
        Self {
            _db: db,
            store,
            deps,
            org,
            project,
        }
    }

    fn build_deps(
        store: &Store,
        backend: Arc<FakeBackend>,
        org: &OrgName,
        replica_id: &str,
    ) -> Arc<EngineDeps> {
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
            replica_id: replica_id.to_owned(),
            poll_interval: Duration::from_millis(25),
            adoption_interval: Duration::from_millis(50),
            lease_ttl: Duration::from_secs(5),
            lease_renew: Duration::from_secs(2),
            ..EngineConfig::default()
        };

        Arc::new(EngineDeps {
            store: store.clone(),
            live: None,
            backend,
            broker: broker.clone(),
            archive: None,
            metrics: Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(BaselineAuthz),
            search: daimyo_engine::postgres_search_backend(store.clone(), broker, &cfg),
            cfg,
            sandbox: None,
            workflow: None,
        })
    }

    fn principal(&self) -> Principal {
        Principal::User {
            id: "cicada@seven30.dev".to_owned(),
            org: self.org.clone(),
            groups: vec!["admin".to_owned()],
        }
    }

    async fn create_budget(&self, id: &str) {
        let budgets = Budgets::new(Arc::clone(&self.deps));
        budgets
            .create(
                &self.principal(),
                &CreateBudget {
                    org: self.org.clone(),
                    id: Some(id.to_owned()),
                    parent_id: None,
                    period: BudgetPeriod::Lifetime,
                    limit_microusd: 25_000_000,
                    enabled: true,
                    idempotency_key: Some(format!("create-budget-{id}")),
                },
            )
            .await
            .expect("budget created");
    }

    fn sample_request(&self, budget_id: &str, key: &str) -> CreateCommandTask {
        CreateCommandTask {
            org: self.org.clone(),
            project: self.project.clone(),
            class: "fixed-runner".to_owned(),
            image: FIXED_IMAGE.to_owned(),
            command: vec!["/usr/local/bin/check".to_owned(), "--json".to_owned()],
            files: Vec::new(),
            grants: Vec::new(),
            deadline: Duration::from_secs(120),
            assignment: "11111111-2222-4333-8444-555555555555".to_owned(),
            accounting: AccountingBinding {
                budget_id: budget_id.to_owned(),
                budget_org: None,
                label: Some("verify".to_owned()),
                operation: Some("lint".to_owned()),
            },
            input: json!({ "rev": "abc123" }),
            result_path: "report.json".to_owned(),
            idempotency_key: key.to_owned(),
            request_id: None,
        }
    }
}

async fn wait_for_state(
    admission: &Admission,
    principal: &Principal,
    id: &daimyo_types::ids::TaskId,
    target: TaskState,
) -> daimyo_engine::TaskView {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let view = admission.get(principal, id).await.expect("get task");
        if view.state == target {
            return view;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for task {id} to reach {target:?}, stuck in {:?}",
            view.state
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

// Task success commits before settlement. Keep the engine running until the
// charge is visible, or shutdown can interrupt settlement between commits.
async fn wait_for_cost_feed(
    deps: &Arc<EngineDeps>,
    principal: &Principal,
    org: &OrgName,
    budget_id: &str,
) -> CostFeedPage {
    let budgets = Budgets::new(Arc::clone(deps));
    let query = CostFeedQuery {
        after: None,
        limit: Some(20),
        snapshot: false,
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let feed = budgets
            .list_costs(principal, org, budget_id, &query)
            .await
            .expect("cost feed");
        if !feed.items.is_empty() {
            return feed;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for zero-cost feed entry for {budget_id}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn command_task_validation_image_deadline_grants_and_idempotency() {
    let backend = Arc::new(FakeBackend::new());
    let h = CommandHarness::new(backend).await;
    h.create_budget("b-cmd").await;
    let admission = Admission::new(Arc::clone(&h.deps));
    let principal = h.principal();

    // 1. Fixed image class rejects mismatched digest.
    let mut bad_img = h.sample_request("b-cmd", "k-bad-img");
    bad_img.image = OTHER_IMAGE.to_owned();
    let err = admission
        .create_command_task(&principal, &bad_img)
        .await
        .expect_err("wrong fixed image must fail");
    assert_eq!(err.kind, ProblemKind::ImageNotAllowed);

    // 2. Repository class rejects tags and foreign repos, accepts strict digest.
    let mut bad_tag = h.sample_request("b-cmd", "k-bad-tag");
    bad_tag.class = "repo-runner".to_owned();
    bad_tag.image = "registry.example/tools/cli:latest".to_owned();
    assert_eq!(
        admission
            .create_command_task(&principal, &bad_tag)
            .await
            .unwrap_err()
            .kind,
        ProblemKind::ImageNotAllowed
    );

    let mut good_repo = h.sample_request("b-cmd", "k-good-repo");
    good_repo.class = "repo-runner".to_owned();
    good_repo.image = REPO_IMAGE_OK.to_owned();
    let repo_view = admission
        .create_command_task(&principal, &good_repo)
        .await
        .expect("strict digest under allowed repo succeeds");
    assert_eq!(repo_view.mode.as_deref(), Some("command"));
    assert_eq!(repo_view.agent.as_str(), "daimyo-internal-command-runner");
    assert_eq!(repo_view.operation.as_str(), "exec");
    assert_eq!(repo_view.revision.as_str(), "r-1");
    assert_eq!(repo_view.command_class.as_deref(), Some("repo-runner"));
    assert_eq!(repo_view.command_image.as_deref(), Some(REPO_IMAGE_OK));

    // 3. Model grant is forbidden; disallowed git repo is denied.
    let mut with_model = h.sample_request("b-cmd", "k-model");
    with_model.grants = vec![GrantSpec {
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
    }];
    let err = admission
        .create_command_task(&principal, &with_model)
        .await
        .expect_err("model grant must be forbidden");
    assert_eq!(err.kind, ProblemKind::PolicyDenied);
    assert_eq!(
        err.extra.get("code").and_then(|v| v.as_str()),
        Some("model_grant_forbidden")
    );

    let mut bad_git = h.sample_request("b-cmd", "k-bad-git");
    bad_git.grants = vec![GrantSpec {
        name: "repo".to_owned(),
        model: None,
        git: Some(GitGrant {
            repo: "github.com/evil/repo".to_owned(),
            access: daimyo_types::crd::GitAccess::Read,
            refs: None,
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
    assert_eq!(
        admission
            .create_command_task(&principal, &bad_git)
            .await
            .unwrap_err()
            .kind,
        ProblemKind::PolicyDenied
    );

    // 4. Overlong deadline is capped to SandboxClass.maxTtl (10m = 600s).
    let mut capped_req = h.sample_request("b-cmd", "k-capped");
    capped_req.deadline = Duration::from_secs(7200);
    let first = admission
        .create_command_task(&principal, &capped_req)
        .await
        .expect("admitted with capped deadline");
    let delta_secs = (first.deadline - first.created_at).num_seconds();
    assert!(
        (595..=605).contains(&delta_secs),
        "expected deadline capped near 600s, got {delta_secs}s"
    );

    // 5. Mutate SandboxClass to a different fixed image; idempotency replay STILL returns `first`!
    let updated_class = serde_json::to_value(SandboxClassSpec {
        egress: Vec::new(),
        image: Some(OTHER_IMAGE.to_owned()),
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
        let mut conn = h.store.engine_conn().await.unwrap();
        daimyo_store::sandboxes::upsert_class(
            &mut conn,
            ORG,
            "fixed-runner",
            &updated_class,
            2,
            true,
        )
        .await
        .unwrap();
    }

    let replayed = admission
        .create_command_task(&principal, &capped_req)
        .await
        .expect("idempotent replay must succeed even after SandboxClass changes");
    assert_eq!(replayed.id, first.id);

    // Changed body with same key conflicts.
    let mut mutated = capped_req.clone();
    mutated.command.push("--extra".to_owned());
    let conflict = admission
        .create_command_task(&principal, &mutated)
        .await
        .expect_err("changed body must conflict");
    assert_eq!(conflict.kind, ProblemKind::IdempotencyKeyReused);
    assert_eq!(
        conflict.extra.get("code").and_then(|v| v.as_str()),
        Some("idempotency_conflict")
    );

    // Admission lookup recovers the command task by key digest.
    let digest = daimyo_store::idempotency::key_digest("k-capped");
    let lookup = admission
        .lookup_admission(&principal, &h.org, "tasks", &digest, None)
        .await
        .expect("lookup succeeds");
    assert_eq!(lookup.resource_id, first.id.as_str());
    assert_eq!(lookup.mode.as_deref(), Some("command"));
    assert_eq!(lookup.command_class.as_deref(), Some("fixed-runner"));
    assert_eq!(lookup.command_image.as_deref(), Some(FIXED_IMAGE));
}

#[tokio::test]
async fn command_task_executes_captures_result_and_emits_zero_cost_feed() {
    let backend = Arc::new(FakeBackend::new());
    let h = CommandHarness::new(Arc::clone(&backend)).await;
    h.create_budget("b-exec").await;
    let admission = Admission::new(Arc::clone(&h.deps));
    let principal = h.principal();

    let created = admission
        .create_command_task(&principal, &h.sample_request("b-exec", "k-exec"))
        .await
        .expect("admitted");

    let shutdown = CancellationToken::new();
    let engine = Engine::new(Arc::clone(&h.deps));
    let handle = tokio::spawn({
        let s = shutdown.clone();
        async move { engine.run(s).await }
    });

    let done = wait_for_state(&admission, &principal, &created.id, TaskState::Succeeded).await;
    let feed = wait_for_cost_feed(&h.deps, &principal, &h.org, "b-exec").await;
    shutdown.cancel();
    let _ = handle.await;

    assert_eq!(backend.command_start_count(), 1);

    // Captured result payload & sha256 digest persisted on task.
    let result = done.result.expect("result captured");
    assert_eq!(result["exitCode"], json!(0));
    assert_eq!(result["class"], json!("fixed-runner"));
    assert_eq!(result["image"], json!(FIXED_IMAGE));
    assert_eq!(result["resultPath"], json!("report.json"));
    assert_eq!(result["resultDigest"].as_str().unwrap().len(), 64);
    assert!(result["resultBytes"].as_u64().unwrap() > 0);

    // Bound budget has a final zero-cost entry and outbox emitted daimyo.task.cost.v1.
    assert_eq!(feed.items.len(), 1);
    assert_eq!(feed.items[0].task_id, created.id.as_str());
    assert_eq!(feed.items[0].amount_microusd, "0");
    assert!(feed.items[0].is_final);
    assert_eq!(feed.items[0].operation.as_deref(), Some("lint"));
    assert_eq!(feed.items[0].label.as_deref(), Some("verify"));

    let mut conn = h.store.engine_conn().await.unwrap();
    let outbox = daimyo_store::outbox::fetch_unpublished(&mut conn, 100)
        .await
        .unwrap();
    assert!(
        outbox
            .iter()
            .any(|row| row.event.get("type").and_then(|v| v.as_str()) == Some(COST_EVENT_TYPE)),
        "expected {COST_EVENT_TYPE} event in outbox"
    );
}

/// NUL in captured output is replaced in what is stored, while the digest and
/// byte count stay those of the original seven bytes `made\0up`.
#[tokio::test]
async fn command_task_output_with_nul_keeps_its_original_digest_and_byte_count() {
    // `printf 'made\0up' | sha256sum`
    const DIGEST: &str = "7048c32bacc05e247e1fc8f7147bd5d57b4d7426d7a8266b02096be6037aa0e4";
    let backend = Arc::new(FakeBackend::new().with_command_runner(Arc::new(|_, cmd| {
        if cmd.input["fail"] == json!(true) {
            return Err(daimyo_launcher::LaunchError::Handle("made\0up".to_owned()));
        }
        Ok(daimyo_types::command_task::CommandTaskOutcome {
            exit_code: 0,
            class: cmd.class.clone(),
            image: cmd.image.clone(),
            result_path: cmd.result_path.clone(),
            result_digest: Some(DIGEST.to_owned()),
            result_bytes: Some(7),
            result: Some(json!("made\0up")),
            stderr: Some("made\0up".to_owned()),
        })
    })));
    let h = CommandHarness::new(Arc::clone(&backend)).await;
    h.create_budget("b-nul").await;
    let admission = Admission::new(Arc::clone(&h.deps));
    let principal = h.principal();
    let ok = admission
        .create_command_task(&principal, &h.sample_request("b-nul", "k-nul"))
        .await
        .expect("admitted");
    let mut request = h.sample_request("b-nul", "k-nul-fail");
    request.input = json!({"fail": true});
    let failing = admission
        .create_command_task(&principal, &request)
        .await
        .expect("admitted");

    let shutdown = CancellationToken::new();
    let engine = Engine::new(Arc::clone(&h.deps));
    let handle = tokio::spawn({
        let s = shutdown.clone();
        async move { engine.run(s).await }
    });
    let done = wait_for_state(&admission, &principal, &ok.id, TaskState::Succeeded).await;
    let failed = wait_for_state(&admission, &principal, &failing.id, TaskState::Failed).await;
    shutdown.cancel();
    let _ = handle.await;

    let result = done.result.expect("result captured");
    assert_eq!(result["result"], json!("made\u{FFFD}up"));
    assert_eq!(result["stderr"], json!("made\u{FFFD}up"));
    assert_eq!(result["resultDigest"], json!(DIGEST));
    assert_eq!(result["resultBytes"], json!(7));
    let message =
        sqlx::query_scalar::<_, String>("SELECT failure_message FROM tasks WHERE id = $1")
            .bind(failed.id.as_str())
            .fetch_one(&mut *h.store.engine_conn().await.unwrap())
            .await
            .unwrap();
    assert!(message.contains("made\u{FFFD}up"), "{message}");
}

#[tokio::test]
async fn command_task_cancel_stops_running_command() {
    let (_gate_tx, gate_rx) = watch::channel(false);
    let backend = Arc::new(FakeBackend::new().with_command_gate(gate_rx));

    let h = CommandHarness::new(backend).await;
    h.create_budget("b-cancel").await;
    let admission = Admission::new(Arc::clone(&h.deps));
    let principal = h.principal();

    let created = admission
        .create_command_task(&principal, &h.sample_request("b-cancel", "k-cancel"))
        .await
        .expect("admitted");

    let shutdown = CancellationToken::new();
    let engine = Engine::new(Arc::clone(&h.deps));
    let handle = tokio::spawn({
        let s = shutdown.clone();
        async move { engine.run(s).await }
    });

    wait_for_state(&admission, &principal, &created.id, TaskState::Running).await;

    admission
        .cancel(&principal, &created.id, None)
        .await
        .expect("cancel requested");

    let canceled = wait_for_state(&admission, &principal, &created.id, TaskState::Canceled).await;
    shutdown.cancel();
    let _ = handle.await;

    assert_eq!(canceled.state, TaskState::Canceled);
}

/// Acceptance Check #4: a durable command task launched before a controller
/// restart is adopted and recovered by ID after the restart without re-launching.
#[tokio::test]
async fn command_task_recovered_by_id_after_restart() {
    let (gate_tx, gate_rx) = watch::channel(false);
    let backend = Arc::new(
        FakeBackend::new()
            .with_command_gate(gate_rx)
            .with_command_runner(Arc::new(|_task, spec| {
                let result = json!({"recovered": true, "checks": "pass"});
                let bytes = serde_json::to_vec(&result).unwrap();
                Ok(CommandTaskOutcome {
                    exit_code: 0,
                    class: spec.class.clone(),
                    image: spec.image.clone(),
                    result_path: spec.result_path.clone(),
                    result_digest: Some(
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                            .to_owned(),
                    ),
                    result_bytes: Some(bytes.len() as u64),
                    result: Some(result),
                    stderr: None,
                })
            })),
    );

    let h = CommandHarness::new(Arc::clone(&backend)).await;
    h.create_budget("b-restart").await;
    let admission_before = Admission::new(Arc::clone(&h.deps));
    let principal = h.principal();

    let created = admission_before
        .create_command_task(&principal, &h.sample_request("b-restart", "k-restart"))
        .await
        .expect("command task admitted");

    // Engine #1 starts the command pod and persists backend_handle.
    let shutdown_1 = CancellationToken::new();
    let engine_1 = Engine::new(Arc::clone(&h.deps));
    let handle_1 = tokio::spawn({
        let s = shutdown_1.clone();
        async move { engine_1.run(s).await }
    });

    let running = wait_for_state(
        &admission_before,
        &principal,
        &created.id,
        TaskState::Running,
    )
    .await;
    assert_eq!(running.mode.as_deref(), Some("command"));
    assert_eq!(backend.command_start_count(), 1);

    // Simulate controller restart: shut down Engine #1 cleanly (releases lease,
    // keeps the command pod & backend_handle alive).
    shutdown_1.cancel();
    let _ = handle_1.await;

    // Spin up a brand-new Engine #2 + Admission against the same Postgres & backend.
    let deps_2 = CommandHarness::build_deps(&h.store, Arc::clone(&backend), &h.org, "replica-2");
    let admission_after = Admission::new(Arc::clone(&deps_2));
    let shutdown_2 = CancellationToken::new();
    let engine_2 = Engine::new(Arc::clone(&deps_2));
    let handle_2 = tokio::spawn({
        let s = shutdown_2.clone();
        async move { engine_2.run(s).await }
    });

    // Give Engine #2 a moment to adopt the task, then open the gate so the command exits.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let _ = gate_tx.send(true);

    let recovered = wait_for_state(
        &admission_after,
        &principal,
        &created.id,
        TaskState::Succeeded,
    )
    .await;
    shutdown_2.cancel();
    let _ = handle_2.await;

    // Must NOT have re-launched the command container.
    assert_eq!(
        backend.command_start_count(),
        1,
        "restarted engine must adopt existing command handle rather than re-launching"
    );

    // Task is recoverable by ID AND by idempotency digest after restart with full result.
    assert_eq!(recovered.id, created.id);
    assert_eq!(recovered.mode.as_deref(), Some("command"));
    let result = recovered.result.expect("result recovered after restart");
    assert_eq!(result["exitCode"], json!(0));
    assert_eq!(
        result["result"],
        json!({"recovered": true, "checks": "pass"})
    );
    assert_eq!(
        result["resultDigest"],
        json!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    );

    let digest = daimyo_store::idempotency::key_digest("k-restart");
    let lookup = admission_after
        .lookup_admission(&principal, &h.org, "tasks", &digest, None)
        .await
        .expect("lookup after restart");
    assert_eq!(lookup.resource_id, created.id.as_str());
    assert_eq!(lookup.state, "succeeded");
    assert_eq!(lookup.mode.as_deref(), Some("command"));
}

struct FinishObservingBackend {
    inner: Arc<FakeBackend>,
    store: Store,
    observed_states_at_finish: std::sync::Mutex<Vec<(TaskState, bool)>>,
}

#[async_trait::async_trait]
impl daimyo_launcher::Backend for FinishObservingBackend {
    async fn prepare_grants(
        &self,
        target: &daimyo_launcher::LaunchTarget,
    ) -> Result<daimyo_types::grants::SecretBinding, daimyo_launcher::LaunchError> {
        self.inner.prepare_grants(target).await
    }

    async fn start(
        &self,
        spec: &daimyo_launcher::LaunchSpec,
    ) -> Result<(daimyo_launcher::Handle, Url), daimyo_launcher::LaunchError> {
        self.inner.start(spec).await
    }

    async fn start_command(
        &self,
        spec: &daimyo_launcher::LaunchSpec,
        cmd: &daimyo_types::command_task::CommandTaskSpec,
    ) -> Result<daimyo_launcher::Handle, daimyo_launcher::LaunchError> {
        self.inner.start_command(spec, cmd).await
    }

    async fn wait_command(
        &self,
        handle: &daimyo_launcher::Handle,
        cmd: &daimyo_types::command_task::CommandTaskSpec,
    ) -> Result<CommandTaskOutcome, daimyo_launcher::LaunchError> {
        self.inner.wait_command(handle, cmd).await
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

    async fn replace_grants(
        &self,
        handle: &daimyo_launcher::Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), daimyo_launcher::LaunchError> {
        self.inner.replace_grants(handle, grants).await
    }

    async fn finish(
        &self,
        handle: &daimyo_launcher::Handle,
    ) -> Result<(), daimyo_launcher::LaunchError> {
        let task_raw = handle
            .0
            .get("task")
            .and_then(|v| v.as_str())
            .expect("task handle");
        let task_str = task_raw.strip_prefix("task:").unwrap_or(task_raw);
        let task_id: daimyo_types::ids::TaskId = task_str.parse().expect("task id");
        let mut conn = self.store.engine_conn().await.expect("conn");
        let row = daimyo_store::tasks::get(&mut conn, &task_id)
            .await
            .expect("get task")
            .expect("task exists");
        self.observed_states_at_finish
            .lock()
            .unwrap()
            .push((row.state, row.result.is_some()));
        self.inner.finish(handle).await
    }
}

/// 1.8: terminal state and captured result MUST be persisted in Postgres BEFORE
/// `backend.finish` tears down the command pod so a crash cannot lose the result.
#[tokio::test]
async fn command_task_persists_result_before_pod_teardown() {
    let fake = Arc::new(FakeBackend::new());
    let h = CommandHarness::new(Arc::clone(&fake)).await;
    h.create_budget("b-persist-first").await;

    let observer = Arc::new(FinishObservingBackend {
        inner: Arc::clone(&fake),
        store: h.store.clone(),
        observed_states_at_finish: std::sync::Mutex::new(Vec::new()),
    });
    let deps = Arc::new(EngineDeps {
        store: h.deps.store.clone(),
        live: None,
        backend: observer.clone(),
        broker: h.deps.broker.clone(),
        archive: None,
        metrics: h.deps.metrics.clone(),
        a2a_http: h.deps.a2a_http.clone(),
        authz: h.deps.authz.clone(),
        cfg: h.deps.cfg.clone(),
        sandbox: None,
        workflow: None,
        search: h.deps.search.clone(),
    });
    let admission = Admission::new(Arc::clone(&deps));
    let principal = h.principal();

    let created = admission
        .create_command_task(
            &principal,
            &h.sample_request("b-persist-first", "k-persist"),
        )
        .await
        .expect("admitted");

    let shutdown = CancellationToken::new();
    let engine = Engine::new(Arc::clone(&deps));
    let handle = tokio::spawn({
        let s = shutdown.clone();
        async move { engine.run(s).await }
    });

    let done = wait_for_state(&admission, &principal, &created.id, TaskState::Succeeded).await;
    // Teardown follows the persisted result, so wait for it rather than for a fixed time.
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while observer
            .observed_states_at_finish
            .lock()
            .unwrap()
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    shutdown.cancel();
    let _ = handle.await;

    assert_eq!(done.state, TaskState::Succeeded);
    let observed = observer.observed_states_at_finish.lock().unwrap().clone();
    assert!(!observed.is_empty(), "backend.finish must be called");
    assert!(
        observed.iter().all(|s| *s == (TaskState::Succeeded, true)),
        "EVERY backend.finish call (including the first) must observe tasks.state=succeeded and result persisted, got {observed:?}"
    );
}

/// R2 §2.4: if persisting the terminal state fails after `wait_command` returns,
/// `backend.finish` MUST NOT delete the command pod so adoption can recover it!
#[tokio::test]
async fn command_task_keeps_pod_alive_when_terminal_persist_fails() {
    let (gate_tx, gate_rx) = watch::channel(false);
    let fake = Arc::new(FakeBackend::new().with_command_gate(gate_rx));
    let h = CommandHarness::new(Arc::clone(&fake)).await;
    h.create_budget("b-persist-fail").await;

    let observer = Arc::new(FinishObservingBackend {
        inner: Arc::clone(&fake),
        store: h.store.clone(),
        observed_states_at_finish: std::sync::Mutex::new(Vec::new()),
    });
    let deps = Arc::new(EngineDeps {
        store: h.deps.store.clone(),
        live: None,
        backend: observer.clone(),
        broker: h.deps.broker.clone(),
        archive: None,
        metrics: h.deps.metrics.clone(),
        a2a_http: h.deps.a2a_http.clone(),
        authz: h.deps.authz.clone(),
        cfg: h.deps.cfg.clone(),
        sandbox: None,
        workflow: None,
        search: h.deps.search.clone(),
    });
    let admission = Admission::new(Arc::clone(&deps));
    let principal = h.principal();

    let created = admission
        .create_command_task(
            &principal,
            &h.sample_request("b-persist-fail", "k-persist-fail"),
        )
        .await
        .expect("admitted");

    let shutdown = CancellationToken::new();
    let engine = Engine::new(Arc::clone(&deps));
    let handle = tokio::spawn({
        let s = shutdown.clone();
        async move { engine.run(s).await }
    });

    wait_for_state(&admission, &principal, &created.id, TaskState::Running).await;

    // Move DB state out of `running` so `finish_terminal` fails to persist
    // (`transition(Running -> Succeeded)` returns InvalidTransition/false).
    {
        let mut conn = h.store.engine_conn().await.unwrap();
        sqlx::query("UPDATE tasks SET state = 'starting' WHERE id = $1")
            .bind(created.id.as_str())
            .execute(&mut *conn)
            .await
            .unwrap();
    }

    // Release wait_command so supervisor attempts to persist Succeeded and fails.
    let _ = gate_tx.send(true);
    tokio::time::sleep(Duration::from_millis(200)).await;
    shutdown.cancel();
    let _ = handle.await;

    let observed = observer.observed_states_at_finish.lock().unwrap().clone();
    assert!(
        observed.is_empty(),
        "backend.finish MUST NOT be called when persisting terminal state failed; observed: {observed:?}"
    );
}

/// 1.8: canceling a command task while Admitted or Starting MUST end `Canceled`
/// (not `Failed` with "grants were revoked before launch") and MUST NOT launch
/// `start_command`.
#[tokio::test]
async fn command_task_cancel_while_starting_ends_canceled_and_does_not_launch() {
    let fake = Arc::new(FakeBackend::new());
    let h = CommandHarness::new(Arc::clone(&fake)).await;
    h.create_budget("b-cancel-starting").await;
    let admission = Admission::new(Arc::clone(&h.deps));
    let principal = h.principal();

    // Case A: task is already in Starting (no handle yet), then canceled before launch completes.
    let created = admission
        .create_command_task(
            &principal,
            &h.sample_request("b-cancel-starting", "k-cancel-starting"),
        )
        .await
        .expect("admitted");
    {
        let mut conn = h.store.engine_conn().await.unwrap();
        sqlx::query(
            "UPDATE tasks SET state = 'starting', lease_owner = 'dead-replica', lease_expires_at = now() - interval '1 minute' WHERE id = $1",
        )
        .bind(created.id.as_str())
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    admission
        .cancel(&principal, &created.id, None)
        .await
        .expect("cancel requested");

    let shutdown = CancellationToken::new();
    let engine = Engine::new(Arc::clone(&h.deps));
    let handle = tokio::spawn({
        let s = shutdown.clone();
        async move { engine.run(s).await }
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let ended = loop {
        let view = admission.get(&principal, &created.id).await.unwrap();
        if view.state.is_terminal() {
            break view;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "task did not finish"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    shutdown.cancel();
    let _ = handle.await;

    assert_eq!(
        ended.state,
        TaskState::Canceled,
        "cancel while Starting must end Canceled, not {:?}",
        ended.state
    );
    assert_eq!(
        fake.command_start_count(),
        0,
        "canceled command task must never call start_command"
    );
}

struct ProjectForbidAuthz;

#[async_trait::async_trait]
impl AuthzSource for ProjectForbidAuthz {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
        let policies = [
            (
                "org-command-tasks".to_owned(),
                r#"permit(principal is User, action == Action::"sandbox::create", resource is SandboxClass);"#.to_owned(),
            ),
            (
                "forbid-project".to_owned(),
                r#"forbid(principal is User, action == Action::"agent::invoke", resource is Operation) when { resource in Project::"cicada" };"#.to_owned(),
            ),
        ];
        Ok(Arc::new(
            Authorizer::for_org(&policies).expect("policies compile"),
        ))
    }
}

/// 1.8: missing project MUST be rejected (not silently skip quotas), and
/// project-scoped Cedar forbid policies MUST deny command task admission.
#[tokio::test]
async fn command_task_missing_project_and_project_authz_denied() {
    let fake = Arc::new(FakeBackend::new());
    let h = CommandHarness::new(Arc::clone(&fake)).await;
    h.create_budget("b-proj").await;
    let admission = Admission::new(Arc::clone(&h.deps));
    let principal = h.principal();

    // Missing project must return NotFound.
    let mut missing_proj = h.sample_request("b-proj", "k-missing-proj");
    missing_proj.project = ProjectName::new("does-not-exist").unwrap();
    let err = admission
        .create_command_task(&principal, &missing_proj)
        .await
        .expect_err("missing project must be rejected");
    assert_eq!(err.kind, ProblemKind::NotFound);

    // Project forbid policy must return PolicyDenied even when SandboxCreate is allowed.
    let forbid_deps = Arc::new(EngineDeps {
        store: h.deps.store.clone(),
        live: None,
        backend: h.deps.backend.clone(),
        broker: h.deps.broker.clone(),
        archive: None,
        metrics: h.deps.metrics.clone(),
        a2a_http: h.deps.a2a_http.clone(),
        authz: Arc::new(ProjectForbidAuthz),
        cfg: h.deps.cfg.clone(),
        sandbox: None,
        workflow: None,
        search: h.deps.search.clone(),
    });
    let forbid_admission = Admission::new(forbid_deps);
    let err = forbid_admission
        .create_command_task(&principal, &h.sample_request("b-proj", "k-forbid-proj"))
        .await
        .expect_err("project forbid policy must deny command task");
    assert_eq!(err.kind, ProblemKind::PolicyDenied);
}

/// 1.8: Kubernetes grants on command tasks MUST reserve the grants Secret
/// binding before minting instead of failing with missing Secret binding, and
/// launch-time recheck MUST re-validate org grant policy before launch.
#[tokio::test]
async fn command_task_k8s_grant_binding_and_launch_policy_recheck() {
    let fake = Arc::new(FakeBackend::new());
    let h = CommandHarness::new(Arc::clone(&fake)).await;
    h.create_budget("b-recheck").await;
    let admission = Admission::new(Arc::clone(&h.deps));
    let principal = h.principal();

    // 1. Admit a command task with an allowed git grant, then tighten org policy
    //    to remove the repo before engine launches it -> launch recheck MUST block start!
    let mut git_req = h.sample_request("b-recheck", "k-recheck-git");
    git_req.grants = vec![GrantSpec {
        name: "repo".to_owned(),
        model: None,
        git: Some(GitGrant {
            repo: "github.com/seven30/app".to_owned(),
            access: daimyo_types::crd::GitAccess::Read,
            refs: None,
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
    let admitted = admission
        .create_command_task(&principal, &git_req)
        .await
        .expect("admitted while repo allowed");

    // Tighten org policy so `github.com/seven30/*` is no longer allowed.
    {
        let mut conn = h.store.engine_conn().await.unwrap();
        let org_row = daimyo_store::orgs::get(&mut conn, ORG)
            .await
            .unwrap()
            .unwrap();
        let mut spec: OrgSpec = serde_json::from_value(org_row.spec).unwrap();
        spec.git.as_mut().unwrap().allowed_repos = vec!["github.com/seven30/other".to_owned()];
        daimyo_store::orgs::upsert(
            &mut conn,
            ORG,
            &serde_json::to_value(&spec).unwrap(),
            org_row.generation + 1,
        )
        .await
        .unwrap();
    }

    let shutdown = CancellationToken::new();
    let engine = Engine::new(Arc::clone(&h.deps));
    let handle = tokio::spawn({
        let s = shutdown.clone();
        async move { engine.run(s).await }
    });

    let failed = wait_for_state(&admission, &principal, &admitted.id, TaskState::Failed).await;
    shutdown.cancel();
    let _ = handle.await;

    assert_eq!(
        fake.command_start_count(),
        0,
        "launch-time recheck must block pod start after org policy revokes repo"
    );
    assert!(
        failed
            .failure_message
            .as_deref()
            .unwrap_or("")
            .contains("policy"),
        "expected policy failure message, got {:?}",
        failed.failure_message
    );

    // 2. Enable org kubernetes service account and verify command task calls
    //    `prepare_grants` (so it does NOT fail with "requires the task grants Secret binding").
    {
        let mut conn = h.store.engine_conn().await.unwrap();
        let org_row = daimyo_store::orgs::get(&mut conn, ORG)
            .await
            .unwrap()
            .unwrap();
        let mut spec: OrgSpec = serde_json::from_value(org_row.spec).unwrap();
        spec.kubernetes = Some(daimyo_types::crd::KubernetesConfig {
            service_accounts: vec!["runner".to_owned()],
        });
        daimyo_store::orgs::upsert(
            &mut conn,
            ORG,
            &serde_json::to_value(&spec).unwrap(),
            org_row.generation + 1,
        )
        .await
        .unwrap();
    }
    let mut k8s_req = h.sample_request("b-recheck", "k-k8s-grant");
    k8s_req.grants = vec![GrantSpec {
        name: "cluster".to_owned(),
        model: None,
        git: None,
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: Some(daimyo_types::crd::KubernetesGrant {
            service_account: "runner".to_owned(),
        }),
    }];
    let k8s_task = admission
        .create_command_task(&principal, &k8s_req)
        .await
        .expect("k8s grant admitted");

    let shutdown2 = CancellationToken::new();
    let engine2 = Engine::new(Arc::clone(&h.deps));
    let handle2 = tokio::spawn({
        let s = shutdown2.clone();
        async move { engine2.run(s).await }
    });
    let ended = wait_for_state(&admission, &principal, &k8s_task.id, TaskState::Failed).await;
    shutdown2.cancel();
    let _ = handle2.await;

    // Because FakeBroker has no K8s token issuer configured, it should reach the
    // token issuer check ("not configured"), NOT fail early with "requires the task grants Secret binding"!
    let msg = ended.failure_message.as_deref().unwrap_or("");
    assert!(
        !msg.contains("Secret binding"),
        "command task must reserve grants Secret binding for k8s grants, got: {msg}"
    );
}

/// §8.7 + Review §3 conformance case: lose the command admission response,
/// mutate the SandboxClass, restart the engine before collection, replay the
/// admission request by idempotency key, and verify one task, one execution,
/// one measurement, and one final zero-cost charge.
#[tokio::test]
async fn command_task_conformance_lost_admit_class_change_restart_replay_one_zero_charge() {
    let (gate_tx, gate_rx) = watch::channel(false);
    let fake = Arc::new(FakeBackend::new().with_command_gate(gate_rx));
    let h = CommandHarness::new(Arc::clone(&fake)).await;
    h.create_budget("b-conf").await;
    let admission_1 = Admission::new(Arc::clone(&h.deps));
    let principal = h.principal();

    // 1. Admit command task; caller "loses" the response.
    let req = h.sample_request("b-conf", "k-conf-lost");
    let original = admission_1
        .create_command_task(&principal, &req)
        .await
        .expect("initial admission succeeds");

    // 2. Engine #1 launches the command pod (with frozen FIXED_IMAGE) and persists handle.
    let shutdown_1 = CancellationToken::new();
    let handle_1 = tokio::spawn({
        let engine = Engine::new(Arc::clone(&h.deps));
        let s = shutdown_1.clone();
        async move { engine.run(s).await }
    });
    wait_for_state(&admission_1, &principal, &original.id, TaskState::Running).await;
    assert_eq!(fake.command_start_count(), 1);

    // 3. Mutate the SandboxClass to OTHER_IMAGE while the task is in flight.
    let mutated_class = serde_json::to_value(SandboxClassSpec {
        egress: Vec::new(),
        image: Some(OTHER_IMAGE.to_owned()),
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
        let mut conn = h.store.engine_conn().await.unwrap();
        daimyo_store::sandboxes::upsert_class(
            &mut conn,
            ORG,
            "fixed-runner",
            &mutated_class,
            2,
            true,
        )
        .await
        .unwrap();
    }

    // 4. Restart the controller before result collection.
    shutdown_1.cancel();
    let _ = handle_1.await;

    let deps_2 = CommandHarness::build_deps(&h.store, Arc::clone(&fake), &h.org, "replica-conf-2");
    let admission_2 = Admission::new(Arc::clone(&deps_2));

    // 5. Caller replays the exact admission request by idempotency key after
    //    both the class mutation and the restart -> recovers the same task!
    let replayed = admission_2
        .create_command_task(&principal, &req)
        .await
        .expect("idempotent replay must recover original task across class change + restart");
    assert_eq!(replayed.id, original.id);
    assert_eq!(replayed.command_image.as_deref(), Some(FIXED_IMAGE));

    // 6. Start Engine #2 to adopt and finish collecting the measurement.
    let shutdown_2 = CancellationToken::new();
    let handle_2 = tokio::spawn({
        let engine = Engine::new(Arc::clone(&deps_2));
        let s = shutdown_2.clone();
        async move { engine.run(s).await }
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    let _ = gate_tx.send(true);

    let done = wait_for_state(&admission_2, &principal, &original.id, TaskState::Succeeded).await;

    // 7. Wait for settlement to record the final zero-cost charge before
    //    shutting down Engine #2.
    let feed = wait_for_cost_feed(&deps_2, &principal, &h.org, "b-conf").await;
    shutdown_2.cancel();
    let _ = handle_2.await;

    assert_eq!(fake.command_start_count(), 1, "must execute exactly once");
    let result = done.result.expect("measurement captured");
    assert_eq!(result["image"], json!(FIXED_IMAGE));
    assert_eq!(result["exitCode"], json!(0));
    assert_eq!(result["resultDigest"].as_str().unwrap().len(), 64);

    assert_eq!(feed.items.len(), 1);
    assert_eq!(feed.items[0].task_id, original.id.as_str());
    assert_eq!(feed.items[0].amount_microusd, "0");
    assert!(feed.items[0].is_final);
}

/// R2 §2.4 + §3:
/// 1) Launch-time recheck MUST re-run Cedar authorization (`SandboxCreate` +
///    `AgentInvoke`) so a policy change between admission and launch blocks
///    `start_command`.
/// 2) Canceling a command task AFTER the first pre-launch check (during grant
///    minting) MUST be caught by the second pre-launch check RIGHT BEFORE
///    `start_command`, ending `Canceled` with 0 `start_command` calls!
#[tokio::test]
async fn command_task_launch_recheck_enforces_cedar_and_pre_start_cancel() {
    struct ToggleAuthz {
        forbid_project: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl AuthzSource for ToggleAuthz {
        async fn authorizer(
            &self,
            _org: &OrgName,
        ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
            let mut policies = vec![(
                "allow-all".to_owned(),
                "permit(principal, action, resource);".to_owned(),
            )];
            if self.forbid_project.load(Ordering::SeqCst) {
                policies.push((
                    "forbid-project".to_owned(),
                    r#"forbid(principal is User, action == Action::"agent::invoke", resource is Operation) when { resource in Project::"cicada" };"#.to_owned(),
                ));
            }
            Ok(Arc::new(
                Authorizer::for_org(&policies).expect("policies compile"),
            ))
        }
    }

    // --- Part 1: Cedar policy flips to forbid AFTER admission, BEFORE launch ---
    let fake1 = Arc::new(FakeBackend::new());
    let h1 = CommandHarness::new(Arc::clone(&fake1)).await;
    h1.create_budget("b-cedar-recheck").await;
    let forbid_flag = Arc::new(AtomicBool::new(false));
    let deps1 = Arc::new(EngineDeps {
        store: h1.deps.store.clone(),
        live: None,
        backend: fake1.clone(),
        broker: h1.deps.broker.clone(),
        archive: None,
        metrics: h1.deps.metrics.clone(),
        a2a_http: h1.deps.a2a_http.clone(),
        authz: Arc::new(ToggleAuthz {
            forbid_project: Arc::clone(&forbid_flag),
        }),
        cfg: h1.deps.cfg.clone(),
        sandbox: None,
        workflow: None,
        search: h1.deps.search.clone(),
    });
    let admission1 = Admission::new(Arc::clone(&deps1));
    let principal = h1.principal();

    let admitted = admission1
        .create_command_task(
            &principal,
            &h1.sample_request("b-cedar-recheck", "k-cedar-recheck"),
        )
        .await
        .expect("admitted while allowed");

    // Flip Cedar policy to forbid AFTER admission and BEFORE engine launches.
    forbid_flag.store(true, Ordering::SeqCst);

    let shutdown1 = CancellationToken::new();
    let engine1 = tokio::spawn(Engine::new(Arc::clone(&deps1)).run(shutdown1.clone()));
    let failed = wait_for_state(&admission1, &principal, &admitted.id, TaskState::Failed).await;
    shutdown1.cancel();
    let _ = engine1.await;

    assert_eq!(
        fake1.command_start_count(),
        0,
        "launch-time Cedar recheck must prevent start_command when policy flips to forbid"
    );
    assert!(
        failed
            .failure_message
            .as_deref()
            .unwrap_or("")
            .contains("policy"),
        "expected policy failure message, got {:?}",
        failed.failure_message
    );

    // --- Part 2: Cancel arrives DURING minting (right before `start_command`) ---
    struct CancelingSecrets {
        entered_mint: Arc<tokio::sync::Notify>,
        release_mint: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl daimyo_broker::SecretStore for CancelingSecrets {
        async fn read(
            &self,
            _path: &str,
            _key: &str,
        ) -> Result<daimyo_types::grants::SecretString, daimyo_broker::BrokerError> {
            self.entered_mint.notify_one();
            self.release_mint.notified().await;
            Ok(daimyo_types::grants::SecretString::new("glpat-cmd-test"))
        }
    }

    let fake2 = Arc::new(FakeBackend::new());
    let h2 = CommandHarness::new(Arc::clone(&fake2)).await;
    h2.create_budget("b-prestart-cancel").await;
    let entered_mint = Arc::new(tokio::sync::Notify::new());
    let release_mint = Arc::new(tokio::sync::Notify::new());
    let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([h2.org.clone()]));
    let issuer = Arc::new(TaskTokenIssuer::new(
        Url::parse("https://daimyo.test").expect("url"),
        signer,
    ));
    let broker2 = Arc::new(Broker::new(
        Arc::new(StubModelKeys),
        issuer,
        BrokerConfig::new(
            Url::parse("http://litellm.test").expect("url"),
            Url::parse("http://daimyo.test").expect("url"),
            Url::parse("http://git.test").expect("url"),
        ),
        Arc::new(CancelingSecrets {
            entered_mint: Arc::clone(&entered_mint),
            release_mint: Arc::clone(&release_mint),
        }),
    ));
    let deps2 = Arc::new(EngineDeps {
        store: h2.deps.store.clone(),
        live: None,
        backend: fake2.clone(),
        broker: broker2,
        archive: None,
        metrics: h2.deps.metrics.clone(),
        a2a_http: h2.deps.a2a_http.clone(),
        authz: h2.deps.authz.clone(),
        cfg: h2.deps.cfg.clone(),
        sandbox: None,
        workflow: None,
        search: h2.deps.search.clone(),
    });
    let admission2 = Admission::new(Arc::clone(&deps2));

    let mut req2 = h2.sample_request("b-prestart-cancel", "k-prestart-cancel");
    req2.grants = vec![GrantSpec {
        name: "repo".to_owned(),
        model: None,
        git: Some(GitGrant {
            repo: "github.com/seven30/app".to_owned(),
            access: daimyo_types::crd::GitAccess::Read,
            refs: None,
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
    let created2 = admission2
        .create_command_task(&principal, &req2)
        .await
        .expect("admitted");

    let shutdown2 = CancellationToken::new();
    let engine2 = tokio::spawn(Engine::new(Arc::clone(&deps2)).run(shutdown2.clone()));

    // Wait until supervisor passed the FIRST pre-launch check and is inside `mint_set`.
    tokio::time::timeout(Duration::from_secs(10), entered_mint.notified())
        .await
        .expect("supervisor reached grant minting");

    // Cancel NOW — right between the first pre-launch check and the second
    // pre-launch check right before `start_command`!
    admission2
        .cancel(&principal, &created2.id, None)
        .await
        .expect("cancel requested");
    release_mint.notify_one();

    let canceled = wait_for_state(&admission2, &principal, &created2.id, TaskState::Canceled).await;
    shutdown2.cancel();
    let _ = engine2.await;

    assert_eq!(canceled.state, TaskState::Canceled);
    assert_eq!(
        fake2.command_start_count(),
        0,
        "second pre-launch cancel check right before start_command must block pod launch"
    );
}

/// A backend whose waits cost a round trip, as reading a real pod's state does,
/// and whose starts take as long as given.
struct RoundTripBackend {
    inner: Arc<FakeBackend>,
    start_takes: Duration,
    starts: AtomicUsize,
    waiting: tokio::sync::Notify,
    takeover: Option<Takeover>,
}

/// The owner [`Takeover`] claims the task for.
const TAKER: &str = "replica-b#newer";

/// Withdraws the task's grants once its pod started, and claims the task for
/// [`TAKER`] while that pod is removed: the supervisor has confirmed its claim
/// by then and has yet to record what became of the pod.
struct Takeover {
    /// The owner's connection to the test's database, which holds one task.
    db: String,
    /// Whether the pod can neither lose its grants nor be removed.
    pod_stays: bool,
}

impl Takeover {
    async fn sql(&self, statement: &'static str) {
        let mut owner = <sqlx::PgConnection as sqlx::Connection>::connect(&self.db)
            .await
            .expect("connect");
        sqlx::raw_sql(statement)
            .execute(&mut owner)
            .await
            .expect("take over");
    }
}

impl RoundTripBackend {
    /// `Err` while the pod of a [`Takeover`] stays.
    fn pod_goes(&self) -> Result<(), daimyo_launcher::LaunchError> {
        match &self.takeover {
            Some(Takeover {
                pod_stays: true, ..
            }) => Err(daimyo_launcher::LaunchError::Handle("unreachable".into())),
            _ => Ok(()),
        }
    }

    fn new(inner: Arc<FakeBackend>, start_takes: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner,
            start_takes,
            starts: AtomicUsize::new(0),
            waiting: tokio::sync::Notify::new(),
            takeover: None,
        })
    }
}

/// The harness's dependencies with another backend and engine config.
fn deps_with(
    h: &CommandHarness,
    backend: Arc<RoundTripBackend>,
    cfg: EngineConfig,
) -> Arc<EngineDeps> {
    Arc::new(EngineDeps {
        store: h.deps.store.clone(),
        live: None,
        backend,
        broker: h.deps.broker.clone(),
        archive: None,
        metrics: h.deps.metrics.clone(),
        a2a_http: h.deps.a2a_http.clone(),
        authz: h.deps.authz.clone(),
        cfg,
        sandbox: None,
        workflow: None,
        search: h.deps.search.clone(),
    })
}

#[async_trait::async_trait]
impl daimyo_launcher::Backend for RoundTripBackend {
    async fn prepare_grants(
        &self,
        target: &daimyo_launcher::LaunchTarget,
    ) -> Result<daimyo_types::grants::SecretBinding, daimyo_launcher::LaunchError> {
        self.inner.prepare_grants(target).await
    }

    async fn start(
        &self,
        spec: &daimyo_launcher::LaunchSpec,
    ) -> Result<(daimyo_launcher::Handle, Url), daimyo_launcher::LaunchError> {
        self.inner.start(spec).await
    }

    async fn start_command(
        &self,
        spec: &daimyo_launcher::LaunchSpec,
        cmd: &daimyo_types::command_task::CommandTaskSpec,
    ) -> Result<daimyo_launcher::Handle, daimyo_launcher::LaunchError> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.start_takes).await;
        let started = self.inner.start_command(spec, cmd).await;
        if let Some(takeover) = &self.takeover {
            takeover
                .sql(
                    "UPDATE tasks SET grant_revoked_epoch = grant_epoch, \
                     grant_drain_state = 'revoking', grant_revoked_at = now()",
                )
                .await;
        }
        started
    }

    async fn wait_command(
        &self,
        handle: &daimyo_launcher::Handle,
        cmd: &daimyo_types::command_task::CommandTaskSpec,
    ) -> Result<CommandTaskOutcome, daimyo_launcher::LaunchError> {
        tokio::time::sleep(Duration::from_millis(50)).await;
        self.waiting.notify_waiters();
        self.inner.wait_command(handle, cmd).await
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

    async fn replace_grants(
        &self,
        handle: &daimyo_launcher::Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), daimyo_launcher::LaunchError> {
        self.pod_goes()?;
        self.inner.replace_grants(handle, grants).await
    }

    async fn finish(
        &self,
        handle: &daimyo_launcher::Handle,
    ) -> Result<(), daimyo_launcher::LaunchError> {
        if let Some(takeover) = &self.takeover {
            takeover
                .sql(
                    "UPDATE tasks SET lease_owner = 'replica-b#newer', \
                     lease_expires_at = now() + interval '1 hour' WHERE lease_owner IS NOT NULL",
                )
                .await;
        }
        self.pod_goes()?;
        self.inner.finish(handle).await
    }
}

/// Runs a command task whose engine stops while the command runs and comes back
/// after the deadline. Returns the state it ends in and whether it has a result.
async fn adopt_past_deadline(command_exits: bool) -> (TaskState, bool) {
    let (gate_tx, gate_rx) = watch::channel(false);
    let fake = Arc::new(FakeBackend::new().with_command_gate(gate_rx));
    let h = CommandHarness::new(Arc::clone(&fake)).await;
    h.create_budget("b-outage").await;
    let backend = RoundTripBackend::new(fake, Duration::ZERO);
    let deps = deps_with(&h, backend.clone(), h.deps.cfg.clone());
    let admission = Admission::new(Arc::clone(&deps));
    let principal = h.principal();
    let request = h.sample_request("b-outage", "k-outage");
    let created = admission
        .create_command_task(&principal, &request)
        .await
        .expect("admitted");
    let start = || {
        let shutdown = CancellationToken::new();
        let engine = Engine::new(Arc::clone(&deps));
        let stop = shutdown.clone();
        (
            shutdown,
            tokio::spawn(async move { engine.run(stop).await }),
        )
    };

    let (shutdown, engine) = start();
    wait_for_state(&admission, &principal, &created.id, TaskState::Running).await;
    shutdown.cancel();
    engine.await.expect("first engine stopped");
    if command_exits {
        assert!(chrono::Utc::now() < created.deadline, "exits in time");
        gate_tx.send(true).expect("command exits during outage");
    }
    // An outage lasts beyond both the task deadline and the old replica's
    // lease. Simulate the elapsed wall time in the rows the new engine reads.
    // Shutdown may abort the supervisor before it releases its lease.
    let expired = sqlx::query(
        "UPDATE tasks SET deadline = now() - interval '1 minute', lease_expires_at = now() \
         WHERE id = $1 AND state = 'running' AND backend_handle IS NOT NULL",
    )
    .bind(created.id.as_str())
    .execute(&mut *h.store.engine_conn().await.expect("conn"))
    .await
    .expect("expire the task and old lease");
    assert_eq!(expired.rows_affected(), 1);

    // Listen only for a new wait after shutdown. A result that is already
    // available must still survive the backend's real round trip.
    let waiting = backend.waiting.notified();
    let (shutdown, engine) = start();
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("restarted engine polls the command before timing it out");
    if !command_exits {
        // The supervisor has armed its 20s grace timer and the fake is
        // blocked on the closed gate. Keep time real for database I/O.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(20)).await;
        tokio::time::resume();
    }
    let row = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let mut conn = h.store.engine_conn().await.expect("conn");
            let row = daimyo_store::tasks::get(&mut conn, &created.id)
                .await
                .expect("get task")
                .expect("task exists");
            drop(conn);
            if row.state.is_terminal() {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the adopted task ends");
    shutdown.cancel();
    engine.await.expect("restarted engine stopped");
    (row.state, row.result.is_some())
}

/// A command that exited while no engine ran keeps its result, even when the
/// engine returns after the deadline.
#[tokio::test]
async fn command_task_result_survives_an_outage_past_its_deadline() {
    assert_eq!(
        adopt_past_deadline(true).await,
        (TaskState::Succeeded, true)
    );
}

/// A command still running when it is adopted after its deadline times out.
#[tokio::test]
async fn command_task_still_running_when_adopted_past_its_deadline_times_out() {
    assert_eq!(
        adopt_past_deadline(false).await,
        (TaskState::TimedOut, false)
    );
}

/// A command whose start outlasts the lease stays with the replica that starts
/// it: a second replica looking for lost tasks does not start it again.
#[tokio::test]
async fn a_command_start_that_outlasts_the_lease_happens_once() {
    let h = CommandHarness::new(Arc::new(FakeBackend::new())).await;
    h.create_budget("b-slow").await;
    let backend = RoundTripBackend::new(Arc::new(FakeBackend::new()), Duration::from_secs(4));
    let principal = h.principal();
    let engines: Vec<_> = ["replica-a", "replica-b"]
        .into_iter()
        .map(|replica| {
            let cfg = EngineConfig {
                replica_id: replica.to_owned(),
                lease_ttl: Duration::from_secs(1),
                lease_renew: Duration::from_millis(250),
                ..h.deps.cfg.clone()
            };
            let deps = deps_with(&h, Arc::clone(&backend), cfg);
            let shutdown = CancellationToken::new();
            let (engine, stop) = (Engine::new(deps), shutdown.clone());
            (
                shutdown,
                tokio::spawn(async move { engine.run(stop).await }),
            )
        })
        .collect();
    let admission = Admission::new(h.deps.clone());
    let created = admission
        .create_command_task(&principal, &h.sample_request("b-slow", "k-slow"))
        .await
        .expect("admitted");
    wait_for_state(&admission, &principal, &created.id, TaskState::Succeeded).await;
    for (shutdown, engine) in engines {
        shutdown.cancel();
        let _ = engine.await;
    }
    assert_eq!(backend.starts.load(Ordering::SeqCst), 1);
}

/// A command task claimed again under its supervisor, by any owner, is the new
/// claim's: the old supervisor stops and leaves the lease, the state and the
/// pod alone, whether the pod is starting or the command already runs.
#[tokio::test]
async fn a_command_task_claimed_again_is_left_alone() {
    for running in [false, true] {
        for newer in ["replica-a#newer", "daimyo-server-old-1"] {
            command_claimed_away(running, newer).await;
        }
    }
}

async fn command_claimed_away(running: bool, newer: &str) {
    let (gate_tx, gate_rx) = watch::channel(false);
    let h = CommandHarness::new(Arc::new(FakeBackend::new())).await;
    h.create_budget("b-claimed").await;
    let start_takes = Duration::from_secs(if running { 0 } else { 2 });
    let fake = Arc::new(FakeBackend::new().with_command_gate(gate_rx));
    let backend = RoundTripBackend::new(fake.clone(), start_takes);
    let cfg = EngineConfig {
        replica_id: "replica-a".to_owned(),
        lease_ttl: Duration::from_secs(1),
        lease_renew: Duration::from_millis(250),
        ..h.deps.cfg.clone()
    };
    let deps = deps_with(&h, Arc::clone(&backend), cfg);
    let shutdown = CancellationToken::new();
    let (engine, stop) = (Engine::new(deps), shutdown.clone());
    let engine = tokio::spawn(async move { engine.run(stop).await });
    let admission = Admission::new(h.deps.clone());
    let principal = h.principal();
    let created = admission
        .create_command_task(&principal, &h.sample_request("b-claimed", "k-claimed"))
        .await
        .expect("admitted");
    if running {
        wait_for_state(&admission, &principal, &created.id, TaskState::Running).await;
    } else {
        while backend.starts.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    let mut conn = h.store.engine_conn().await.expect("conn");
    let expires = chrono::Utc::now() + chrono::Duration::hours(1);
    daimyo_store::tasks::set_lease(&mut conn, &created.id, newer, expires)
        .await
        .expect("claimed again");
    let taken = daimyo_store::tasks::get(&mut conn, &created.id)
        .await
        .expect("get task")
        .expect("task exists");
    // The next renewal is refused before the command may exit.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let _ = gate_tx.send(true);
    tokio::time::sleep(Duration::from_secs(3)).await;
    shutdown.cancel();
    let _ = engine.await;

    let left = daimyo_store::tasks::get(&mut conn, &created.id)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(left.lease_owner.as_deref(), Some(newer));
    assert!(left.lease_expires_at > Some(expires - chrono::Duration::minutes(1)));
    assert_eq!(left.state, taken.state);
    assert_eq!(left.backend_handle, taken.backend_handle);
    assert_eq!(backend.starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        fake.grants(&daimyo_types::workload::Workload::Task(created.id.clone()).to_string())
            .is_some(),
        running,
        "its pod is left alone"
    );
}

/// A command task that ends while its pod is created gets no newer claim, so
/// the supervisor that created the pod removes it and revokes its credentials.
#[tokio::test]
async fn a_command_task_that_ends_while_it_starts_leaves_nothing() {
    let h = CommandHarness::new(Arc::new(FakeBackend::new())).await;
    h.create_budget("b-ended").await;
    let fake = Arc::new(FakeBackend::new());
    let backend = RoundTripBackend::new(fake.clone(), Duration::from_secs(1));
    let deps = deps_with(&h, Arc::clone(&backend), h.deps.cfg.clone());
    let shutdown = CancellationToken::new();
    let (engine, stop) = (Engine::new(deps), shutdown.clone());
    let engine = tokio::spawn(async move { engine.run(stop).await });
    let created = Admission::new(h.deps.clone())
        .create_command_task(&h.principal(), &h.sample_request("b-ended", "k-ended"))
        .await
        .expect("admitted");
    while backend.starts.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut conn = h.store.engine_conn().await.expect("conn");
    assert!(
        valid_grants(&mut conn, &created.id).await > 0,
        "credentials were minted for the pod"
    );
    sqlx::query(
        "UPDATE tasks SET state = 'canceled', failure_reason = 'canceled', ended_at = now(), \
         lease_owner = NULL, lease_expires_at = NULL WHERE id = $1",
    )
    .bind(created.id.as_str())
    .execute(&mut *conn)
    .await
    .expect("ended");
    let workload = daimyo_types::workload::Workload::Task(created.id.clone()).to_string();
    // The start runs to its end before anything is cleaned up.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let started = fake.command_start_count();
        let pod = fake.grants(&workload).is_some();
        let valid = valid_grants(&mut conn, &created.id).await;
        if started == 1 && !pod && valid == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "left behind: started {started}, pod {pod}, valid credentials {valid}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    shutdown.cancel();
    let _ = engine.await;
    let row = daimyo_store::tasks::get(&mut conn, &created.id)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(row.state, TaskState::Canceled);
}

/// What a supervisor learned about its pod is not written to a task that was
/// claimed again meanwhile: the new claim's pod may hold the grants, so they
/// are not drained, and the old pod's handle is not that pod's.
#[tokio::test]
async fn a_command_task_claimed_again_keeps_its_grant_state_and_handle() {
    for pod_stays in [false, true] {
        let row = taken_over_while_fenced(pod_stays, false).await;
        assert_eq!(row.drain, "revoking", "pod stays: {pod_stays}");
        assert_eq!(row.handle, None, "pod stays: {pod_stays}");
        assert_eq!(row.state, "starting");
    }
    let row = taken_over_while_fenced(false, true).await;
    assert_eq!(row.drain, "active", "nobody withdrew the grants");
    assert!(row.handle.is_some());
    assert_eq!(row.state, "running");
}

/// What [`taken_over_while_fenced`] leaves on the task.
#[derive(sqlx::FromRow)]
struct TakenOver {
    lease_owner: Option<String>,
    drain: String,
    handle: Option<serde_json::Value>,
    state: String,
}

/// Claims a command task away while its supervisor removes the pod: because
/// the grants were withdrawn during the start, or, for an `adopted` one,
/// because the task was canceled while no engine ran.
async fn taken_over_while_fenced(pod_stays: bool, adopted: bool) -> TakenOver {
    let (_gate, gate_rx) = watch::channel(false);
    let h = CommandHarness::new(Arc::new(FakeBackend::new())).await;
    h.create_budget("b-fenced").await;
    let fake = Arc::new(FakeBackend::new().with_command_gate(gate_rx));
    let start = |backend: Arc<RoundTripBackend>| {
        let shutdown = CancellationToken::new();
        let engine = Engine::new(deps_with(&h, backend, h.deps.cfg.clone()));
        let stop = shutdown.clone();
        (
            shutdown,
            tokio::spawn(async move { engine.run(stop).await }),
        )
    };
    let (admission, principal) = (Admission::new(h.deps.clone()), h.principal());
    let created = admission
        .create_command_task(&principal, &h.sample_request("b-fenced", "k-fenced"))
        .await
        .expect("admitted");
    let mut conn = h.store.engine_conn().await.expect("conn");
    if adopted {
        let (shutdown, engine) = start(RoundTripBackend::new(fake.clone(), Duration::ZERO));
        wait_for_state(&admission, &principal, &created.id, TaskState::Running).await;
        shutdown.cancel();
        let _ = engine.await;
        sqlx::query("UPDATE tasks SET cancel_requested = true WHERE id = $1")
            .bind(created.id.as_str())
            .execute(&mut *conn)
            .await
            .expect("cancel requested");
    }

    let (shutdown, engine) = start(Arc::new(RoundTripBackend {
        inner: fake,
        start_takes: Duration::ZERO,
        starts: AtomicUsize::new(0),
        waiting: tokio::sync::Notify::new(),
        takeover: Some(Takeover {
            db: h._db.url.clone(),
            pod_stays,
        }),
    }));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut stopping = Some(engine);
    loop {
        let row: TakenOver = sqlx::query_as(
            "SELECT lease_owner, grant_drain_state AS drain, backend_handle AS handle, state \
             FROM tasks WHERE id = $1",
        )
        .bind(created.id.as_str())
        .fetch_one(&mut *conn)
        .await
        .expect("task");
        let taken = row.lease_owner.as_deref() == Some(TAKER);
        if taken && let Some(engine) = stopping.take() {
            // The old supervisor writes, or does not, before its engine stops.
            tokio::time::sleep(Duration::from_secs(1)).await;
            shutdown.cancel();
            let _ = engine.await;
        } else if stopping.is_none() {
            assert!(taken, "the newer claim lost its lease");
            return row;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the pod was never removed"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// How many of the task's credentials are not revoked.
async fn valid_grants(conn: &mut sqlx::PgConnection, task: &daimyo_types::ids::TaskId) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM grants_issued \
         WHERE workload_id = $1 AND workload_kind = 'task' AND revoked_at IS NULL",
    )
    .bind(task.as_str())
    .fetch_one(conn)
    .await
    .expect("grants")
}

/// A command task's launch and end write to the task whose lease is renewed
/// beside them: each may hold the row across a heartbeat and must still finish.
#[tokio::test]
async fn a_command_task_whose_writes_outlast_a_heartbeat_runs_once() {
    let h = CommandHarness::new(Arc::new(FakeBackend::new())).await;
    h.create_budget("b-held").await;
    let mut owner = <sqlx::PgConnection as sqlx::Connection>::connect(&h._db.url)
        .await
        .expect("connect");
    sqlx::raw_sql(
        "CREATE FUNCTION hold_row() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN PERFORM pg_sleep(1); RETURN NULL; END $$; \
         CREATE TRIGGER hold_update AFTER UPDATE OF state, backend_handle ON tasks \
           FOR EACH ROW EXECUTE FUNCTION hold_row();",
    )
    .execute(&mut owner)
    .await
    .expect("slow writes");
    let backend = RoundTripBackend::new(Arc::new(FakeBackend::new()), Duration::ZERO);
    let cfg = EngineConfig {
        lease_ttl: Duration::from_secs(3),
        lease_renew: Duration::from_millis(750),
        ..h.deps.cfg.clone()
    };
    let shutdown = CancellationToken::new();
    let engine = Engine::new(deps_with(&h, Arc::clone(&backend), cfg));
    let stop = shutdown.clone();
    let engine = tokio::spawn(async move { engine.run(stop).await });
    let (admission, principal) = (Admission::new(h.deps.clone()), h.principal());
    let created = admission
        .create_command_task(&principal, &h.sample_request("b-held", "k-held"))
        .await
        .expect("admitted");
    wait_for_state(&admission, &principal, &created.id, TaskState::Succeeded).await;
    shutdown.cancel();
    let _ = engine.await;
    assert_eq!(backend.starts.load(Ordering::SeqCst), 1);
}
