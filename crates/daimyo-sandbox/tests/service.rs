//! Service tests that need PostgreSQL but no cluster: idempotency, the quota,
//! Cedar denial, task-owned deletion, the outbox events and the orphan pod
//! sweep (the last two against a mock Kubernetes API).
//!
//! These need the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo
//!  cargo test -p daimyo-sandbox --test service`.

use std::sync::Arc;

use chrono::{TimeDelta, Utc};
use serde_json::{Value, json};

use daimyo_sandbox::{
    CreateSandbox, ExecRequest, PolicySource, SandboxConfig, SandboxError, SandboxService,
    StaticPolicies,
};
use daimyo_store::Store;
use daimyo_store::sandboxes::{self, SandboxState};
use daimyo_types::crd::{Duration as CrdDuration, Resources, SandboxClassSpec};
use daimyo_types::events::SANDBOX_V1;
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, SessionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::ProblemKind;
use daimyo_types::workload::Workload;

/// The org the tests run in.
const ORG: &str = "seven30";
/// A task the task-principal tests own.
const TASK: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";
/// A task the task-principal tests do not own.
const OTHER_TASK: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9V1";
/// The class every test creates from.
const CLASS: &str = "shell";

/// Permits every sandbox action for the org's principals, standing in for the
/// org `Policy` resources the baseline denies sandboxes without (§7.4).
///
/// One Cedar statement per policy, which is what a [`daimyo_sandbox::PolicySource`]
/// hands the authorizer: each pair is parsed as a single policy.
const SANDBOX_POLICIES: [(&str, &str); 2] = [
    (
        "test-sandbox-create",
        r#"permit (principal, action == Action::"sandbox::create", resource is SandboxClass);"#,
    ),
    (
        "test-sandbox-use",
        r#"permit (principal, action in [Action::"sandbox::use", Action::"sandbox::delete"], resource is Sandbox);"#,
    ),
];

/// A policy source that permits every sandbox action in the org.
fn permitting() -> StaticPolicies {
    SANDBOX_POLICIES
        .iter()
        .fold(StaticPolicies::empty(), |policies, (id, text)| {
            policies.with(ORG, *id, *text)
        })
}

fn user() -> Principal {
    Principal::User {
        org: OrgName::new(ORG).unwrap(),
        id: "shdrch".to_owned(),
        groups: vec![],
    }
}

fn task_principal(task: &str) -> Principal {
    Principal::Workload {
        trust: Default::default(),
        org: OrgName::new(ORG).unwrap(),
        project: ProjectName::new("siege").unwrap(),
        agent: AgentName::new("siege").unwrap(),
        workload: Workload::Task(TaskId::new(task).unwrap()),
        revision: RevisionId::new("r-1").unwrap(),
        act: None,
        swarm: None,
    }
}

/// A store on a fresh database with the migrations applied.
async fn store() -> Store {
    let base = std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!("DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with `task dev:up`")
    });
    let owner = daimyo_store::create_test_database(&base)
        .await
        .expect("a test database");
    Store::migrate(&owner).await.expect("migrate");
    let database = owner
        .rsplit('/')
        .next()
        .expect("a database name")
        .to_owned();
    let (scheme, rest) = base.split_once("://").expect("a url with scheme");
    let (creds, tail) = rest.split_once('@').expect("a url with credentials");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    Store::connect(
        &format!("{scheme}://daimyo_api:{password}@{hostport}/{database}"),
        &owner,
    )
    .await
    .expect("connect")
}

/// A class the service can create from; `ready` is flipped by the tests that
/// need an unusable one.
async fn seed(store: &Store, ready: bool) {
    let mut tx = store.engine_tx().await.expect("tx");
    daimyo_store::orgs::upsert(&mut tx, ORG, &json!({ "quotas": {} }), 1)
        .await
        .expect("org");
    sandboxes::upsert_class(
        &mut tx,
        ORG,
        CLASS,
        &serde_json::to_value(&SandboxClassSpec {
            egress: Vec::new(),
            image: Some("registry.example/daimyo/shell@sha256:abc".to_owned()),
            image_repository: None,
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "512Mi".to_owned(),
                workspace: "1Gi".to_owned(),
                requests: None,
            },
            default_ttl: CrdDuration::parse("1h").unwrap(),
            max_ttl: CrdDuration::parse("24h").unwrap(),
            env: std::collections::BTreeMap::new(),
            nix: false,
            runtime_class_name: None,
            swarm: None,
        })
        .unwrap(),
        1,
        ready,
    )
    .await
    .expect("class");
    tx.commit().await.expect("commit");
}

/// The repository a repository class allows, and a 64-hex digest in it.
const REPOSITORY: &str = "registry.example/so/turmeric/ci";
/// A digest image in `REPOSITORY`.
fn repo_image(digest_char: char) -> String {
    format!("{REPOSITORY}@sha256:{}", digest_char.to_string().repeat(64))
}

/// Seeds a second class `ci` whose image each create supplies from
/// `REPOSITORY`, ready.
async fn seed_repository_class(store: &Store) {
    seed_image_repository_class(store, "ci", REPOSITORY).await;
}

/// Seeds a ready class `name` whose `imageRepository` is `repository`.
async fn seed_image_repository_class(store: &Store, name: &str, repository: &str) {
    let mut tx = store.engine_tx().await.expect("tx");
    sandboxes::upsert_class(
        &mut tx,
        ORG,
        name,
        &serde_json::to_value(&SandboxClassSpec {
            egress: Vec::new(),
            image: None,
            image_repository: Some(repository.to_owned()),
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "512Mi".to_owned(),
                workspace: "1Gi".to_owned(),
                requests: None,
            },
            default_ttl: CrdDuration::parse("1h").unwrap(),
            max_ttl: CrdDuration::parse("24h").unwrap(),
            env: std::collections::BTreeMap::new(),
            nix: false,
            runtime_class_name: None,
            swarm: None,
        })
        .unwrap(),
        1,
        true,
    )
    .await
    .expect("repository class");
    tx.commit().await.expect("commit");
}

/// A mock Kubernetes API that accepts a pod create and then reports the pod
/// `Running`, so a create runs to `ready`; returns the server and a client.
async fn running_cluster() -> (wiremock::MockServer, kube::Client) {
    let (server, client) = mock_cluster().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path(PODS))
        .respond_with(wiremock::ResponseTemplate::new(201).set_body_json(json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "sandbox-x", "namespace": "seven30-tasks"},
        })))
        .mount(&server)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "sandbox-x", "namespace": "seven30-tasks"},
            "status": {"phase": "Running"},
        })))
        .mount(&server)
        .await;
    (server, client)
}

/// The images of the pods the mock API was asked to create, in request order.
async fn created_pod_images(server: &wiremock::MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .expect("requests")
        .iter()
        .filter(|request| request.method.as_str() == "POST")
        .filter_map(|request| {
            let body: Value = serde_json::from_slice(&request.body).ok()?;
            body["spec"]["containers"][0]["image"]
                .as_str()
                .map(str::to_owned)
        })
        .collect()
}

/// The task a task principal owns, with a deadline one hour out.
async fn seed_task(store: &Store, task: &str) {
    let mut tx = store.engine_tx().await.expect("tx");
    daimyo_store::revisions::insert(
        &mut tx,
        ORG,
        "siege",
        "r-1",
        "hash",
        &json!({
            "sandboxes": [CLASS],
            "calls": [],
        }),
    )
    .await
    .expect("revision");
    daimyo_store::tasks::insert(
        &mut tx,
        &daimyo_store::tasks::NewTask {
            id: TaskId::new(task).unwrap(),
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new("siege").unwrap(),
            agent: AgentName::new("siege").unwrap(),
            operation: daimyo_types::ids::OperationName::new("attack").unwrap(),
            revision: RevisionId::new("r-1").unwrap(),
            state: daimyo_types::task::TaskState::Running,
            input: json!({}),
            trigger: json!({"kind": "api", "by": "user:shdrch"}),
            principal: "user:shdrch".to_owned(),
            act: None,
            deadline: Utc::now() + TimeDelta::hours(1),
            session_id: None,
            files: serde_json::json!([]),
            outcome: None,
            endpoint: None,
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
    .expect("task");
    tx.commit().await.expect("commit");
}

/// A service whose org permits every sandbox action.
fn permitting_service(store: Store) -> SandboxService {
    SandboxService::with_policies(
        fake_client(),
        store,
        SandboxConfig::default(),
        Arc::new(permitting()),
    )
}

/// A client that never reaches a cluster: these tests stop before any pod work.
fn fake_client() -> kube::Client {
    kube::Client::try_from(kube::Config::new("http://127.0.0.1:1".parse().unwrap()))
        .expect("a client that is never used")
}

/// The org's tasks namespace pod collection on the mock API server.
const PODS: &str = "/api/v1/namespaces/seven30-tasks/pods";

/// A mock Kubernetes API whose pod deletes answer 404, and a client on it.
async fn mock_cluster() -> (wiremock::MockServer, kube::Client) {
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("DELETE"))
        .respond_with(wiremock::ResponseTemplate::new(404).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "Status",
            "status": "Failure",
            "message": "pods not found",
            "reason": "NotFound",
            "code": 404
        })))
        .mount(&server)
        .await;
    let client = kube::Client::try_from(kube::Config::new(server.uri().parse().unwrap()))
        .expect("a client on the mock API");
    (server, client)
}

/// The pod names the mock API was asked to delete, sorted.
async fn deleted_pods(server: &wiremock::MockServer) -> Vec<String> {
    let mut deleted: Vec<String> = server
        .received_requests()
        .await
        .expect("requests")
        .iter()
        .filter(|request| request.method.as_str() == "DELETE")
        .filter_map(|request| {
            request
                .url
                .path()
                .strip_prefix(&format!("{PODS}/"))
                .map(str::to_owned)
        })
        .collect();
    deleted.sort();
    deleted
}

fn request(key: Option<&str>) -> CreateSandbox {
    CreateSandbox {
        class: CLASS.to_owned(),
        image: None,
        ttl: Some(TimeDelta::minutes(30)),
        labels: json!({}),
        idempotency_key: key.map(str::to_owned),
    }
}

/// Counts the outbox events a sandbox has emitted.
async fn events(store: &Store, sandbox: &str) -> Vec<Value> {
    let mut tx = store.engine_tx().await.expect("tx");
    let rows: Vec<(Value,)> =
        sqlx::query_as("SELECT event FROM outbox WHERE org_id = $1 ORDER BY id")
            .bind(ORG)
            .fetch_all(&mut *tx)
            .await
            .expect("outbox");
    drop(tx);
    rows.into_iter()
        .map(|(event,)| event)
        .filter(|event| event["subject"] == format!("sandboxes/{sandbox}"))
        .collect()
}

#[tokio::test]
async fn a_repeated_idempotency_key_returns_the_same_sandbox() {
    let store = store().await;
    seed(&store, true).await;
    let service = permitting_service(store.share());

    let first = service
        .create(&user(), request(Some("key-1")))
        .await
        .expect_err("no cluster: the pod never starts");
    assert_eq!(
        first.kind,
        ProblemKind::Unavailable,
        "without a cluster the launch fails, but the row exists: {first:?}"
    );

    // The failed create is still recorded, so the key resolves to it.
    let again = service
        .create(&user(), request(Some("key-1")))
        .await
        .expect("the same key must resolve to the same sandbox");
    assert_eq!(again.state, "failed", "the recorded state is returned");
    let mut tx = store.engine_tx().await.expect("tx");
    let rows = sandboxes::list_expired(&mut tx, Utc::now() + TimeDelta::days(1))
        .await
        .expect("list");
    drop(tx);
    assert_eq!(rows.len(), 1, "one sandbox row for one idempotency key");
    assert_eq!(rows[0].id, again.id);
    assert_eq!(rows[0].state, SandboxState::Failed);
    assert_eq!(rows[0].labels, json!({}));
}

/// §8.2: a key repeated with a different body is refused, not answered with
/// the sandbox the first body created.
#[tokio::test]
async fn a_reused_idempotency_key_with_another_body_is_refused() {
    let store = store().await;
    seed(&store, true).await;
    let service = permitting_service(store.share());

    let _ = service
        .create(&user(), request(Some("key-reuse")))
        .await
        .expect_err("no cluster: the pod never starts");
    let problem = service
        .create(
            &user(),
            CreateSandbox {
                labels: json!({"other": "body"}),
                ..request(Some("key-reuse"))
            },
        )
        .await
        .expect_err("the same key with another body must be refused");
    assert_eq!(problem.kind, ProblemKind::IdempotencyKeyReused);
    assert_eq!(problem.status(), 422);

    let mut tx = store.engine_tx().await.expect("tx");
    let rows = sandboxes::list_expired(&mut tx, Utc::now() + TimeDelta::days(1))
        .await
        .expect("list");
    drop(tx);
    assert_eq!(rows.len(), 1, "the refused repeat created no sandbox");
}

#[tokio::test]
async fn the_quota_refuses_the_eleventh_sandbox() {
    let store = store().await;
    seed(&store, true).await;
    let service = permitting_service(store.share());

    let mut tx = store.engine_tx().await.expect("tx");
    for index in 0..10 {
        sandboxes::insert(
            &mut tx,
            &sandboxes::NewSandbox {
                id: format!("01J9Z8GYB2M3N4P5Q6R7S8T{index:02X}"),
                org: OrgName::new(ORG).unwrap(),
                class: CLASS.to_owned(),
                owner_kind: sandboxes::OwnerKind::Principal,
                owner: "user:shdrch".to_owned(),
                image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
                expires_at: Utc::now() + TimeDelta::hours(1),
                labels: json!({}),
                pod: daimyo_sandbox::pod_name(&format!("01J9Z8GYB2M3N4P5Q6R7S8T{index:02X}")),
            },
        )
        .await
        .expect("insert");
    }
    tx.commit().await.expect("commit");

    let problem = service
        .create(&user(), request(None))
        .await
        .expect_err("the org is at its quota");
    assert_eq!(problem.kind, ProblemKind::QuotaExceeded);
    assert_eq!(problem.extra["limit"], "sandboxes");
    assert!(problem.extra["retry_after"].is_number());
    assert_eq!(problem.status(), 429);
}

#[tokio::test]
async fn a_deleted_sandbox_stops_counting_against_the_quota() {
    let store = store().await;
    seed(&store, true).await;
    let service = permitting_service(store.share());

    let mut tx = store.engine_tx().await.expect("tx");
    for index in 0..10 {
        sandboxes::insert(
            &mut tx,
            &sandboxes::NewSandbox {
                id: format!("01J9Z8GYB2M3N4P5Q6R7S8T{index:02X}"),
                org: OrgName::new(ORG).unwrap(),
                class: CLASS.to_owned(),
                owner_kind: sandboxes::OwnerKind::Principal,
                owner: "user:shdrch".to_owned(),
                image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
                expires_at: Utc::now() + TimeDelta::hours(1),
                labels: json!({}),
                pod: daimyo_sandbox::pod_name(&format!("01J9Z8GYB2M3N4P5Q6R7S8T{index:02X}")),
            },
        )
        .await
        .expect("insert");
        sandboxes::transition(
            &mut tx,
            &format!("01J9Z8GYB2M3N4P5Q6R7S8T{index:02X}"),
            SandboxState::Creating,
            SandboxState::Deleted,
            None,
        )
        .await
        .expect("transition");
    }
    tx.commit().await.expect("commit");

    let problem = service
        .create(&user(), request(None))
        .await
        .expect_err("still no cluster to launch in");
    assert_eq!(
        problem.kind,
        ProblemKind::Unavailable,
        "deleted sandboxes free the quota, so admission passes"
    );
}

#[tokio::test]
async fn a_task_principal_may_not_use_another_tasks_sandbox() {
    let store = store().await;
    seed(&store, true).await;
    seed_task(&store, TASK).await;
    let service = permitting_service(store.share());

    // The sandbox exists and belongs to another task.
    let mut tx = store.engine_tx().await.expect("tx");
    sandboxes::insert(
        &mut tx,
        &sandboxes::NewSandbox {
            id: TASK.to_owned(),
            org: OrgName::new(ORG).unwrap(),
            class: CLASS.to_owned(),
            owner_kind: sandboxes::OwnerKind::Task,
            owner: OTHER_TASK.to_owned(),
            image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
            expires_at: Utc::now() + TimeDelta::hours(1),
            labels: json!({}),
            pod: daimyo_sandbox::pod_name(TASK),
        },
    )
    .await
    .expect("insert");
    sandboxes::transition(
        &mut tx,
        TASK,
        SandboxState::Creating,
        SandboxState::Ready,
        None,
    )
    .await
    .expect("transition");
    tx.commit().await.expect("commit");

    let problem = service
        .get(&task_principal(TASK), TASK)
        .await
        .expect_err("another task's sandbox must be refused");
    assert_eq!(problem.kind, ProblemKind::PolicyDenied);
    assert!(
        problem.extra["policies"]
            .as_array()
            .is_some_and(|policies| policies
                .iter()
                .any(|policy| policy == "baseline-task-sandbox-owner")),
        "the determining policy must be named: {:?}",
        problem.extra
    );
}

#[tokio::test]
async fn a_task_principal_may_use_its_own_sandbox() {
    let store = store().await;
    seed(&store, true).await;
    seed_task(&store, TASK).await;
    let service = permitting_service(store.share());
    // Exactly what `create` records for a task owner: the bare task id.
    let mut tx = store.engine_tx().await.expect("tx");
    sandboxes::insert(
        &mut tx,
        &sandboxes::NewSandbox {
            id: OTHER_TASK.to_owned(),
            org: OrgName::new(ORG).unwrap(),
            class: CLASS.to_owned(),
            owner_kind: sandboxes::OwnerKind::Task,
            owner: TASK.to_owned(),
            image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
            expires_at: Utc::now() + TimeDelta::hours(1),
            labels: json!({}),
            pod: daimyo_sandbox::pod_name(OTHER_TASK),
        },
    )
    .await
    .expect("insert");
    sandboxes::transition(
        &mut tx,
        OTHER_TASK,
        SandboxState::Creating,
        SandboxState::Ready,
        None,
    )
    .await
    .expect("transition");
    tx.commit().await.expect("commit");

    let view = service
        .get(&task_principal(TASK), OTHER_TASK)
        .await
        .expect("a task may use the sandbox it owns");
    assert_eq!(view.owner, TASK);
}

/// §10.1: reading a deleted sandbox returns its document with state
/// `deleted`, while operations that need the pod still refuse with 409.
#[tokio::test]
async fn a_deleted_sandbox_reads_back_as_deleted() {
    let store = store().await;
    seed(&store, true).await;
    let service = permitting_service(store.share());
    let id = "01J9Z8GYB2M3N4P5Q6R7S8TDEL";
    let mut tx = store.engine_tx().await.expect("tx");
    sandboxes::insert(
        &mut tx,
        &sandboxes::NewSandbox {
            id: id.to_owned(),
            org: OrgName::new(ORG).unwrap(),
            class: CLASS.to_owned(),
            owner_kind: sandboxes::OwnerKind::Principal,
            owner: "user:shdrch".to_owned(),
            image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
            expires_at: Utc::now() + TimeDelta::hours(1),
            labels: json!({"purpose": "e2e"}),
            pod: daimyo_sandbox::pod_name(id),
        },
    )
    .await
    .expect("insert");
    sandboxes::transition(
        &mut tx,
        id,
        SandboxState::Creating,
        SandboxState::Deleted,
        None,
    )
    .await
    .expect("transition");
    tx.commit().await.expect("commit");

    let view = service
        .get(&user(), id)
        .await
        .expect("a deleted sandbox still reads");
    assert_eq!(view.state, "deleted");
    assert_eq!(view.labels, json!({"purpose": "e2e"}));

    let problem = service
        .delete(&user(), id)
        .await
        .expect_err("a deleted sandbox cannot be deleted again");
    assert_eq!(problem.kind, ProblemKind::Conflict);
}

#[tokio::test]
async fn a_task_principal_may_only_create_classes_its_revision_lists() {
    let store = store().await;
    seed(&store, true).await;
    seed_task(&store, TASK).await;
    let service = permitting_service(store.share());

    // The revision lists `shell`, so `browser` is refused before anything else.
    let problem = service
        .create(
            &task_principal(TASK),
            CreateSandbox {
                class: "browser".to_owned(),
                image: None,
                ttl: Some(TimeDelta::minutes(30)),
                labels: json!({}),
                idempotency_key: None,
            },
        )
        .await
        .expect_err("an unlisted class must be refused");
    assert_eq!(problem.kind, ProblemKind::PolicyDenied);
    assert!(
        problem.extra["policies"]
            .as_array()
            .is_some_and(|policies| policies
                .iter()
                .any(|policy| policy == "baseline-task-sandboxes")),
        "the determining policy must be named: {:?}",
        problem.extra
    );
}

/// The NotFound regression: a session pod's sandbox used to look its deadline
/// up in `tasks` and find nothing. The session's own `expires_at` clamps it.
#[tokio::test]
async fn a_session_principal_creates_a_sandbox_clamped_to_the_session_expiry() {
    let store = store().await;
    seed(&store, true).await;
    seed_task(&store, TASK).await;
    let session = SessionId::generate();
    let expires_at = Utc::now() + TimeDelta::minutes(10);
    {
        let mut tx = store.engine_tx().await.expect("tx");
        daimyo_store::sessions::insert(
            &mut tx,
            &daimyo_store::sessions::NewSession {
                id: session.clone(),
                org: OrgName::new(ORG).unwrap(),
                project: ProjectName::new("siege").unwrap(),
                agent: AgentName::new("siege").unwrap(),
                revision: RevisionId::new("r-1").unwrap(),
                turn_operation: daimyo_types::ids::OperationName::new("chat").unwrap(),
                owner: "user:shdrch".to_owned(),
                state: daimyo_types::session::SessionState::Hot,
                idle_ttl_s: 600,
                max_lifetime_s: 3600,
                expires_at,
            },
        )
        .await
        .expect("session");
        tx.commit().await.expect("commit");
    }
    let service = permitting_service(store.share());
    let principal = Principal::Workload {
        trust: Default::default(),
        org: OrgName::new(ORG).unwrap(),
        project: ProjectName::new("siege").unwrap(),
        agent: AgentName::new("siege").unwrap(),
        workload: Workload::Session(session.clone()),
        revision: RevisionId::new("r-1").unwrap(),
        act: None,
        swarm: None,
    };

    // No cluster, so the pod is never created; the row is committed first.
    let _ = service
        .create(&principal, request(None))
        .await
        .expect_err("no cluster: the pod is never created");

    let mut tx = store.engine_tx().await.expect("tx");
    let rows = sandboxes::list_owned_by_workload(&mut tx, &Workload::Session(session))
        .await
        .expect("list");
    drop(tx);
    assert_eq!(rows.len(), 1, "the session owns a sandbox");
    assert_eq!(rows[0].owner_kind, sandboxes::OwnerKind::Session);
    let granted = rows[0].expires_at - Utc::now();
    let grace = TimeDelta::from_std(daimyo_types::task::CANCEL_GRACE).unwrap();
    let cap = (expires_at - Utc::now()) + grace;
    assert!(
        granted <= cap + TimeDelta::seconds(5),
        "the ttl is clamped to the session expiry plus grace, granted {granted:?} over {cap:?}"
    );
    assert!(
        granted > TimeDelta::minutes(9),
        "the clamp uses the session's expiry, not a refusal, granted {granted:?}"
    );
}

#[tokio::test]
async fn a_class_that_is_not_ready_is_refused() {
    let store = store().await;
    seed(&store, false).await;
    let service = permitting_service(store.share());

    let problem = service
        .create(&user(), request(None))
        .await
        .expect_err("a class with no digest image is not usable");
    assert_eq!(problem.kind, ProblemKind::NotFound);
    assert_eq!(
        problem.detail.as_deref(),
        Some("sandbox class shell is not ready"),
        "a class that exists but is not ready says so"
    );
}

#[tokio::test]
async fn an_unknown_class_is_reported_as_missing() {
    let store = store().await;
    seed(&store, true).await;
    let service = permitting_service(store.share());

    let problem = service
        .create(
            &user(),
            CreateSandbox {
                class: "g2-nope".to_owned(),
                ..request(None)
            },
        )
        .await
        .expect_err("a class that does not exist cannot be created from");
    assert_eq!(problem.kind, ProblemKind::NotFound);
    assert_eq!(
        problem.detail.as_deref(),
        Some("sandbox class g2-nope does not exist"),
        "an unknown class is not the same as a not-ready one"
    );
}

/// §10.1: a repository class runs the digest the create names, and the view
/// (both the create's answer and a later read) reports that image.
#[tokio::test]
async fn a_repository_class_runs_the_named_digest() {
    let store = store().await;
    seed(&store, true).await;
    seed_repository_class(&store).await;
    let (cluster, client) = running_cluster().await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );
    let image = repo_image('a');
    let view = service
        .create(
            &user(),
            CreateSandbox {
                class: "ci".to_owned(),
                image: Some(image.clone()),
                ..request(None)
            },
        )
        .await
        .expect("a matching digest creates");
    assert_eq!(view.image, image);
    assert_eq!(view.state, "ready");
    assert_eq!(created_pod_images(&cluster).await, vec![image.clone()]);
    let read = service.get(&user(), &view.id).await.expect("read back");
    assert_eq!(read.image, image);
}

/// §10.1: a class whose `imageRepository` ends in `/` runs a digest from any
/// repository under that path, and refuses one beside it or the prefix itself.
#[tokio::test]
async fn a_prefix_class_runs_any_repository_under_it() {
    let store = store().await;
    seed(&store, true).await;
    seed_image_repository_class(&store, "team", "registry.example/team/").await;
    let (cluster, client) = running_cluster().await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );
    let digest = "d".repeat(64);
    for refused in [
        format!("registry.example/team-x/app/ci@sha256:{digest}"),
        format!("registry.example/team@sha256:{digest}"),
        format!("registry.example/other/team/ci@sha256:{digest}"),
        "registry.example/team/app/ci:latest".to_owned(),
    ] {
        let problem = service
            .create(
                &user(),
                CreateSandbox {
                    class: "team".to_owned(),
                    image: Some(refused.clone()),
                    ..request(None)
                },
            )
            .await
            .expect_err(&refused);
        assert_eq!(problem.kind, ProblemKind::ImageNotAllowed, "{refused}");
    }
    let mut created = Vec::new();
    for repository in ["registry.example/team/app/ci", "registry.example/team/web"] {
        let image = format!("{repository}@sha256:{digest}");
        let view = service
            .create(
                &user(),
                CreateSandbox {
                    class: "team".to_owned(),
                    image: Some(image.clone()),
                    ..request(None)
                },
            )
            .await
            .expect("an image under the prefix creates");
        assert_eq!(view.image, image);
        created.push(image);
    }
    assert_eq!(created_pod_images(&cluster).await, created);
}

/// §10.1: a fixed-image class without an image runs its class image,
/// unchanged from before repository classes existed.
#[tokio::test]
async fn a_fixed_class_without_an_image_runs_its_class_image() {
    let store = store().await;
    seed(&store, true).await;
    let (cluster, client) = running_cluster().await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );
    let view = service
        .create(&user(), request(None))
        .await
        .expect("a fixed class creates without an image");
    assert_eq!(view.image, "registry.example/daimyo/shell@sha256:abc");
    assert_eq!(
        created_pod_images(&cluster).await,
        vec!["registry.example/daimyo/shell@sha256:abc".to_owned()]
    );
}

/// §10.1: every disallowed image combination is 400 `image-not-allowed`.
#[tokio::test]
async fn disallowed_images_are_image_not_allowed() {
    let store = store().await;
    seed(&store, true).await;
    seed_repository_class(&store).await;
    let service = permitting_service(store.share());
    let cases: Vec<(&str, CreateSandbox)> = vec![
        (
            "repository class without an image",
            CreateSandbox {
                class: "ci".to_owned(),
                ..request(None)
            },
        ),
        (
            "image from another repository",
            CreateSandbox {
                class: "ci".to_owned(),
                image: Some(format!(
                    "registry.example/other/ci@sha256:{}",
                    "b".repeat(64)
                )),
                ..request(None)
            },
        ),
        (
            "image that is a tag, not a digest",
            CreateSandbox {
                class: "ci".to_owned(),
                image: Some(format!("{REPOSITORY}:latest")),
                ..request(None)
            },
        ),
        (
            "digest that is not 64 hex",
            CreateSandbox {
                class: "ci".to_owned(),
                image: Some(format!("{REPOSITORY}@sha256:abc")),
                ..request(None)
            },
        ),
        (
            "any image for a fixed-image class",
            CreateSandbox {
                image: Some(repo_image('c')),
                ..request(None)
            },
        ),
    ];
    for (name, req) in cases {
        let problem = service.create(&user(), req).await.expect_err(name);
        assert_eq!(problem.kind, ProblemKind::ImageNotAllowed, "{name}");
        assert_eq!(problem.status(), 400, "{name}");
        assert_eq!(
            problem.type_uri(),
            "https://daimyo.home.shdr.ch/errors/image-not-allowed",
            "{name}"
        );
    }
}

/// §8.2/§10.1: the idempotency fingerprint includes the image, so a key
/// repeated with a different image is refused, and with the same image
/// returns the same sandbox.
#[tokio::test]
async fn the_idempotency_fingerprint_includes_the_image() {
    let store = store().await;
    seed(&store, true).await;
    seed_repository_class(&store).await;
    let (_cluster, client) = running_cluster().await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );
    let first = service
        .create(
            &user(),
            CreateSandbox {
                class: "ci".to_owned(),
                image: Some(repo_image('a')),
                ..request(Some("key-image"))
            },
        )
        .await
        .expect("first create");
    let repeat = service
        .create(
            &user(),
            CreateSandbox {
                class: "ci".to_owned(),
                image: Some(repo_image('a')),
                ..request(Some("key-image"))
            },
        )
        .await
        .expect("same body repeats");
    assert_eq!(repeat.id, first.id);
    assert_eq!(repeat.image, repo_image('a'));
    let problem = service
        .create(
            &user(),
            CreateSandbox {
                class: "ci".to_owned(),
                image: Some(repo_image('d')),
                ..request(Some("key-image"))
            },
        )
        .await
        .expect_err("a different image with the same key is refused");
    assert_eq!(problem.kind, ProblemKind::IdempotencyKeyReused);
}

#[tokio::test]
async fn state_changes_are_emitted_to_the_outbox() {
    let store = store().await;
    seed(&store, true).await;
    let service = permitting_service(store.share());

    let _ = service.create(&user(), request(None)).await;
    let mut tx = store.engine_tx().await.expect("tx");
    let rows = sandboxes::list_expired(&mut tx, Utc::now() + TimeDelta::days(1))
        .await
        .expect("list");
    drop(tx);
    let row = rows.first().expect("the sandbox row");

    let events = events(&store, &row.id).await;
    assert!(
        events
            .iter()
            .any(|event| event["type"] == SANDBOX_V1 && event["data"]["state"] == "creating"),
        "creating must be published: {events:?}"
    );
    assert!(
        events
            .iter()
            .any(|event| event["type"] == SANDBOX_V1 && event["data"]["state"] == "failed"),
        "the failed launch must be published: {events:?}"
    );
    assert!(
        events
            .iter()
            .all(|event| event["subject"] == format!("sandboxes/{}", row.id)),
        "every event names its sandbox"
    );
    // §12.1: `sequence` is the per-sandbox event sequence, and every event
    // names the sandbox's class.
    let sequences: Vec<i64> = events
        .iter()
        .map(|event| event["sequence"].as_i64().expect("sequence"))
        .collect();
    assert_eq!(sequences, vec![1, 2], "{events:?}");
    assert!(
        events
            .iter()
            .all(|event| event["data"]["class"] == row.class.as_str()),
        "every event names the class: {events:?}"
    );
}

#[tokio::test]
async fn a_task_ending_deletes_its_sandboxes() {
    let store = store().await;
    seed(&store, true).await;
    seed_task(&store, TASK).await;

    let mut tx = store.engine_tx().await.expect("tx");
    for (index, owner) in [TASK, OTHER_TASK].iter().enumerate() {
        sandboxes::insert(
            &mut tx,
            &sandboxes::NewSandbox {
                id: format!("01J9Z8GYB2M3N4P5Q6R7S8T9V{index}"),
                org: OrgName::new(ORG).unwrap(),
                class: CLASS.to_owned(),
                owner_kind: sandboxes::OwnerKind::Task,
                owner: (*owner).to_owned(),
                image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
                expires_at: Utc::now() + TimeDelta::hours(1),
                labels: json!({}),
                pod: daimyo_sandbox::pod_name(&format!("01J9Z8GYB2M3N4P5Q6R7S8T9V{index}")),
            },
        )
        .await
        .expect("insert");
        sandboxes::transition(
            &mut tx,
            &format!("01J9Z8GYB2M3N4P5Q6R7S8T9V{index}"),
            SandboxState::Creating,
            SandboxState::Ready,
            None,
        )
        .await
        .expect("transition");
    }
    tx.commit().await.expect("commit");

    // The pod does not exist, so deleting it is a no-op the reaper tolerates.
    let (cluster, client) = mock_cluster().await;
    SandboxService::new(client, store.share(), SandboxConfig::default())
        .delete_owned_by(&Workload::Task(TaskId::new(TASK).unwrap()))
        .await
        .expect("the task's sandboxes are gone");
    assert_eq!(
        deleted_pods(&cluster).await,
        vec![daimyo_sandbox::pod_name("01J9Z8GYB2M3N4P5Q6R7S8T9V0")],
        "the recorded pod is deleted"
    );

    let mut tx = store.engine_tx().await.expect("tx");
    let mine =
        sandboxes::list_owned_by_workload(&mut tx, &Workload::Task(TaskId::new(TASK).unwrap()))
            .await
            .expect("list");
    let theirs = sandboxes::list_owned_by_workload(
        &mut tx,
        &Workload::Task(TaskId::new(OTHER_TASK).unwrap()),
    )
    .await
    .expect("list");
    drop(tx);
    assert!(mine.is_empty(), "the task's own sandboxes are deleted");
    assert_eq!(theirs.len(), 1, "another task's sandbox is untouched");
}

/// The CampaignK regression, first half: the row names its pod before the pod
/// is created, so a replica that dies mid-create leaves a row whose delete
/// still reaches the pod.
#[tokio::test]
async fn creation_records_the_pod_name_before_the_pod_exists() {
    let store = store().await;
    seed(&store, true).await;
    let service = permitting_service(store.share());

    let _ = service
        .create(&user(), request(None))
        .await
        .expect_err("no cluster: the pod is never created");
    let mut tx = store.engine_tx().await.expect("tx");
    let rows = sandboxes::list_expired(&mut tx, Utc::now() + TimeDelta::days(1))
        .await
        .expect("list");
    drop(tx);
    let row = rows.first().expect("the sandbox row");
    assert_eq!(row.pod, Some(daimyo_sandbox::pod_name(&row.id)));
}

/// The CampaignK regression, second half: the reaper deletes sandbox pods
/// whose row is gone or `deleted`, and leaves pods of live rows alone.
#[tokio::test]
async fn the_reaper_deletes_orphan_sandbox_pods_by_label() {
    const LIVE: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9W0";
    const GONE: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9W1";
    const STRAY: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9W2";
    let store = store().await;
    seed(&store, true).await;
    let mut tx = store.engine_tx().await.expect("tx");
    for (id, state) in [(LIVE, SandboxState::Ready), (GONE, SandboxState::Deleted)] {
        sandboxes::insert(
            &mut tx,
            &sandboxes::NewSandbox {
                id: id.to_owned(),
                org: OrgName::new(ORG).unwrap(),
                class: CLASS.to_owned(),
                owner_kind: sandboxes::OwnerKind::Task,
                owner: TASK.to_owned(),
                image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
                expires_at: Utc::now() + TimeDelta::hours(1),
                labels: json!({}),
                pod: daimyo_sandbox::pod_name(id),
            },
        )
        .await
        .expect("insert");
        sandboxes::transition(&mut tx, id, SandboxState::Creating, state, None)
            .await
            .expect("transition");
    }
    tx.commit().await.expect("commit");

    let (cluster, client) = mock_cluster().await;
    let pod = |id: &str| {
        json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": daimyo_sandbox::pod_name(id),
                "namespace": "seven30-tasks",
                "labels": {"daimyo.shdr.ch/sandbox": id}
            }
        })
    };
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(PODS))
        .and(wiremock::matchers::query_param(
            "labelSelector",
            "daimyo.shdr.ch/sandbox",
        ))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "PodList",
            "metadata": {"resourceVersion": "1"},
            "items": [pod(LIVE), pod(GONE), pod(STRAY)]
        })))
        .mount(&cluster)
        .await;
    // Unlike the 404 default, these deletes find their pods.
    wiremock::Mock::given(wiremock::matchers::method("DELETE"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(pod(STRAY)))
        .with_priority(1)
        .mount(&cluster)
        .await;

    let reaped = SandboxService::new(client, store.share(), SandboxConfig::default())
        .reap_orphans()
        .await
        .expect("orphan pass");
    assert_eq!(
        deleted_pods(&cluster).await,
        vec![
            daimyo_sandbox::pod_name(GONE),
            daimyo_sandbox::pod_name(STRAY)
        ],
        "only pods without a live row are deleted"
    );
    assert_eq!(reaped, 2);
}

#[tokio::test]
async fn a_policy_source_failure_surfaces_as_a_problem() {
    /// A source that always fails.
    struct Broken;

    #[async_trait::async_trait]
    impl PolicySource for Broken {
        async fn policies(&self, _org: &OrgName) -> daimyo_sandbox::Result<Vec<(String, String)>> {
            Err(SandboxError::Invalid {
                detail: "policy store is down".to_owned(),
            })
        }
    }

    let store = store().await;
    seed(&store, true).await;
    let service = SandboxService::with_policies(
        fake_client(),
        store,
        SandboxConfig::default(),
        Arc::new(Broken),
    );

    let problem = service
        .create(&user(), request(None))
        .await
        .expect_err("a broken policy source fails the request");
    assert_eq!(problem.kind, ProblemKind::InvalidInput);
}

/// Inserts a sandbox row owned by the test user and walks it from `creating`
/// to `state`, recording its pod name as the service does.
async fn insert_sandbox(store: &Store, id: &str, state: SandboxState) {
    let mut tx = store.engine_tx().await.expect("tx");
    sandboxes::insert(
        &mut tx,
        &sandboxes::NewSandbox {
            id: id.to_owned(),
            org: OrgName::new(ORG).unwrap(),
            class: CLASS.to_owned(),
            owner_kind: sandboxes::OwnerKind::Principal,
            owner: "user:shdrch".to_owned(),
            image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
            expires_at: Utc::now() + TimeDelta::hours(1),
            labels: json!({}),
            pod: daimyo_sandbox::pod_name(id),
        },
    )
    .await
    .expect("insert");
    if state != SandboxState::Creating {
        sandboxes::transition(&mut tx, id, SandboxState::Creating, state, None)
            .await
            .expect("transition");
    }
    tx.commit().await.expect("commit");
}

/// The ids of `count` sandboxes, which fill a quota of ten when there are ten.
fn sandbox_ids(count: u8) -> Vec<String> {
    (0..count)
        .map(|index| format!("01J9Z8GYB2M3N4P5Q6R7S8T{index:02X}"))
        .collect()
}

/// A pod as the mock API lists it: its name, its sandbox label and, when given, its status.
fn pod_json(id: &str, status: Option<Value>) -> Value {
    let mut pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": daimyo_sandbox::pod_name(id),
            "namespace": "seven30-tasks",
            "labels": {"daimyo.shdr.ch/sandbox": id}
        }
    });
    if let Some(status) = status {
        pod["status"] = status;
    }
    pod
}

/// Answers the org's labelled pod listing with `pods`.
async fn list_pods(cluster: &wiremock::MockServer, pods: Vec<Value>) {
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(PODS))
        .and(wiremock::matchers::query_param(
            "labelSelector",
            "daimyo.shdr.ch/sandbox",
        ))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "PodList",
            "metadata": {"resourceVersion": "1"},
            "items": pods
        })))
        .mount(cluster)
        .await;
}

/// The sandbox's `failed` event, whose data must carry the failure message.
async fn failed_event(store: &Store, id: &str) -> Value {
    events(store, id)
        .await
        .into_iter()
        .find(|event| event["data"]["state"] == "failed")
        .expect("the failure is published")
}

/// G2-D1: a `ready` sandbox whose pod is gone (preempted) fails with the lost
/// pod message, its quota slot frees, and its event says why.
#[tokio::test]
async fn a_sandbox_whose_pod_vanished_fails_and_frees_its_quota_slot() {
    let store = store().await;
    seed(&store, true).await;
    let ids = sandbox_ids(10);
    for id in &ids {
        insert_sandbox(&store, id, SandboxState::Ready).await;
    }
    let (cluster, client) = mock_cluster().await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );
    // The last sandbox's pod is gone; the other nine are listed.
    let lost = &ids[9];
    list_pods(
        &cluster,
        ids[..9].iter().map(|id| pod_json(id, None)).collect(),
    )
    .await;

    let problem = service
        .create(&user(), request(None))
        .await
        .expect_err("ten ready sandboxes fill the quota");
    assert_eq!(problem.kind, ProblemKind::QuotaExceeded);

    assert_eq!(service.reconcile_lost().await.expect("reconcile"), 1);
    let view = service.get(&user(), lost).await.expect("reads");
    assert_eq!(view.state, "failed");
    assert_eq!(
        view.message.as_deref(),
        Some("the sandbox pod was lost (pod not found)")
    );
    assert_eq!(
        failed_event(&store, lost).await["data"]["message"],
        "the sandbox pod was lost (pod not found)"
    );
    assert_eq!(
        service.get(&user(), &ids[0]).await.expect("reads").state,
        "ready",
        "a sandbox whose pod is listed is left alone"
    );

    let problem = service
        .create(&user(), request(None))
        .await
        .expect_err("no cluster answers the launch");
    assert_eq!(
        problem.kind,
        ProblemKind::Unavailable,
        "the freed slot admits the create, which then fails to launch"
    );
}

/// G3-01: a sandbox whose TTL runs out ends with its pod `DeadlineExceeded`,
/// since the pod's `activeDeadlineSeconds` is the TTL. That is an expiry, not a
/// loss: reconciliation leaves it to the reaper, which deletes it and publishes
/// no `failed` event. A pod ended the same way while its TTL has not run out
/// is still lost.
#[tokio::test]
async fn a_sandbox_whose_ttl_ran_out_is_deleted_not_failed() {
    let store = store().await;
    seed(&store, true).await;
    let ids = sandbox_ids(2);
    insert_sandbox(&store, &ids[0], SandboxState::Ready).await;
    insert_sandbox(&store, &ids[1], SandboxState::Ready).await;
    let mut tx = store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE sandboxes SET expires_at = now() - interval '1 minute' WHERE id = $1")
        .bind(&ids[0])
        .execute(&mut *tx)
        .await
        .expect("expire the first sandbox");
    tx.commit().await.expect("commit");
    let deadline = json!({"phase": "Failed", "reason": "DeadlineExceeded"});
    let (cluster, client) = mock_cluster().await;
    list_pods(
        &cluster,
        vec![
            pod_json(&ids[0], Some(deadline.clone())),
            pod_json(&ids[1], Some(deadline)),
        ],
    )
    .await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );

    assert_eq!(
        service.reconcile_lost().await.expect("reconcile"),
        1,
        "only the sandbox whose TTL has not run out is lost"
    );
    assert_eq!(
        service.get(&user(), &ids[0]).await.expect("reads").state,
        "ready",
        "reconciliation leaves an expired sandbox to the reaper"
    );
    let lost = service.get(&user(), &ids[1]).await.expect("reads");
    assert_eq!(lost.state, "failed");
    assert_eq!(
        lost.message.as_deref(),
        Some("the sandbox pod was lost (DeadlineExceeded)")
    );

    assert_eq!(service.reap_expired().await.expect("reap"), 1);
    let expired = service.get(&user(), &ids[0]).await.expect("reads");
    assert_eq!(expired.state, "deleted");
    assert_eq!(expired.message, None, "an expiry records no failure");
    assert_eq!(
        deleted_pods(&cluster).await,
        vec![
            daimyo_sandbox::pod_name(&ids[0]),
            daimyo_sandbox::pod_name(&ids[1]),
        ],
        "the expired pod is reaped and the lost one is removed"
    );
    let states: Vec<String> = events(&store, &ids[0])
        .await
        .iter()
        .map(|event| {
            event["data"]["state"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    assert_eq!(
        states,
        ["deleting", "deleted"],
        "an expiry publishes no failure"
    );
}

/// G2-D1: a pod that finished (evicted) names its reason; a running one does not.
#[tokio::test]
async fn a_finished_pod_fails_its_sandbox_with_the_pods_reason() {
    let store = store().await;
    seed(&store, true).await;
    let ids = sandbox_ids(2);
    insert_sandbox(&store, &ids[0], SandboxState::Ready).await;
    insert_sandbox(&store, &ids[1], SandboxState::Ready).await;
    let (cluster, client) = mock_cluster().await;
    list_pods(
        &cluster,
        vec![
            pod_json(&ids[0], Some(json!({"phase": "Running"}))),
            pod_json(
                &ids[1],
                Some(json!({"phase": "Failed", "reason": "Evicted"})),
            ),
        ],
    )
    .await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );

    assert_eq!(service.reconcile_lost().await.expect("reconcile"), 1);
    let evicted = service.get(&user(), &ids[1]).await.expect("reads");
    assert_eq!(evicted.state, "failed");
    assert_eq!(
        evicted.message.as_deref(),
        Some("the sandbox pod was lost (Evicted)")
    );
    assert_eq!(
        service.get(&user(), &ids[0]).await.expect("reads").state,
        "ready"
    );
}

/// G2-D1: a launch left `creating` with no pod, past any launch's start
/// timeout, fails; a fresh one is left to its launch.
#[tokio::test]
async fn a_stale_launch_with_no_pod_fails_and_a_fresh_one_is_left_alone() {
    let store = store().await;
    seed(&store, true).await;
    let ids = sandbox_ids(2);
    insert_sandbox(&store, &ids[0], SandboxState::Creating).await;
    insert_sandbox(&store, &ids[1], SandboxState::Creating).await;
    let mut tx = store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE sandboxes SET created_at = now() - interval '1 hour' WHERE id = $1")
        .bind(&ids[0])
        .execute(&mut *tx)
        .await
        .expect("age the row");
    tx.commit().await.expect("commit");
    let (cluster, client) = mock_cluster().await;
    list_pods(&cluster, vec![]).await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );

    assert_eq!(service.reconcile_lost().await.expect("reconcile"), 1);
    assert_eq!(
        service.get(&user(), &ids[0]).await.expect("reads").state,
        "failed"
    );
    assert_eq!(
        service.get(&user(), &ids[1]).await.expect("reads").state,
        "creating"
    );
}

/// G18: a `creating` row whose replica died mid-create is resolved by the
/// reaper's sweep. A pod that is running makes the sandbox `ready`; a row whose
/// pod never arrived fails and has its pod removed. A fresh create is left to
/// its launch, and a resolved row is not resolved again.
#[tokio::test]
async fn a_stale_create_is_resolved_by_the_reaper() {
    let store = store().await;
    seed(&store, true).await;
    let ids = sandbox_ids(3);
    let (running, gone, fresh) = (&ids[0], &ids[1], &ids[2]);
    for id in [running, gone, fresh] {
        insert_sandbox(&store, id, SandboxState::Creating).await;
    }
    let mut tx = store.engine_tx().await.expect("tx");
    for id in [running, gone] {
        sqlx::query("UPDATE sandboxes SET created_at = now() - interval '1 hour' WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .expect("age the row");
    }
    tx.commit().await.expect("commit");
    let (cluster, client) = mock_cluster().await;
    list_pods(
        &cluster,
        vec![pod_json(running, Some(json!({"phase": "Running"})))],
    )
    .await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );

    assert_eq!(
        service.resolve_stale_creating().await.expect("sweep"),
        2,
        "both stale creates are resolved"
    );
    assert_eq!(
        service.get(&user(), running).await.expect("reads").state,
        "ready",
        "a pod that is running makes its sandbox usable"
    );
    assert_eq!(
        service.get(&user(), gone).await.expect("reads").state,
        "failed",
        "a row whose pod never arrived fails"
    );
    assert_eq!(
        service.get(&user(), fresh).await.expect("reads").state,
        "creating",
        "a fresh create is left to its launch"
    );
    assert_eq!(
        deleted_pods(&cluster).await,
        vec![daimyo_sandbox::pod_name(gone)],
        "the failed sandbox's pod is removed and the ready one is kept"
    );
    let states: Vec<String> = events(&store, running)
        .await
        .iter()
        .map(|event| {
            event["data"]["state"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    assert_eq!(states, ["ready"], "the catch-up is published");
    assert_eq!(
        failed_event(&store, gone).await["data"]["state"],
        "failed",
        "the failure is published"
    );
    assert_eq!(
        service.resolve_stale_creating().await.expect("sweep again"),
        0,
        "a resolved create is not resolved again"
    );
    assert_eq!(
        events(&store, running).await.len(),
        1,
        "a second pass publishes nothing"
    );
}

/// G2-D1: an exec whose pod is gone fails the sandbox and answers with the
/// lost message; so does every later call, from the row.
#[tokio::test]
async fn an_exec_into_a_vanished_pod_fails_the_sandbox() {
    let store = store().await;
    seed(&store, true).await;
    insert_sandbox(&store, TASK, SandboxState::Ready).await;
    let (cluster, client) = mock_cluster().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(format!(
            "{PODS}/{}",
            daimyo_sandbox::pod_name(TASK)
        )))
        .respond_with(wiremock::ResponseTemplate::new(404).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "Status",
            "status": "Failure",
            "reason": "NotFound",
            "code": 404
        })))
        .mount(&cluster)
        .await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );
    let exec = || ExecRequest {
        command: vec!["true".to_owned()],
        cwd: None,
        env: vec![],
        timeout_seconds: None,
        git_fence: None,
    };

    let Err(problem) = service.exec(&user(), TASK, exec(), None).await else {
        panic!("an exec into a vanished pod must fail");
    };
    assert_eq!(problem.kind, ProblemKind::Conflict);
    let lost =
        "sandbox 01J9Z8GYB2M3N4P5Q6R7S8T9V0 is failed: the sandbox pod was lost (pod not found)";
    assert_eq!(problem.detail.as_deref(), Some(lost));

    let Err(again) = service.exec(&user(), TASK, exec(), None).await else {
        panic!("the failed sandbox refuses exec");
    };
    assert_eq!(again.detail.as_deref(), Some(lost));
    assert_eq!(
        service
            .get(&user(), TASK)
            .await
            .expect("reads")
            .message
            .as_deref(),
        Some("the sandbox pod was lost (pod not found)")
    );
}

/// G2-D2: a failed sandbox is deleted: its leftover pod is removed and the row
/// ends `deleted`.
#[tokio::test]
async fn a_failed_sandbox_can_be_deleted() {
    let store = store().await;
    seed(&store, true).await;
    insert_sandbox(&store, TASK, SandboxState::Failed).await;
    let (cluster, client) = mock_cluster().await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );

    service
        .delete(&user(), TASK)
        .await
        .expect("a failed sandbox can be deleted");
    assert_eq!(
        deleted_pods(&cluster).await,
        vec![daimyo_sandbox::pod_name(TASK)],
        "the failed sandbox's leftover pod is removed"
    );
    assert_eq!(
        service.get(&user(), TASK).await.expect("reads").state,
        "deleted"
    );
}

/// G2-D2: a failed sandbox holds no concurrency slot.
#[tokio::test]
async fn a_failed_sandbox_stops_counting_against_the_quota() {
    let store = store().await;
    seed(&store, true).await;
    for id in sandbox_ids(10) {
        insert_sandbox(&store, &id, SandboxState::Failed).await;
    }
    let service = permitting_service(store.share());

    let problem = service
        .create(&user(), request(None))
        .await
        .expect_err("still no cluster to launch in");
    assert_eq!(
        problem.kind,
        ProblemKind::Unavailable,
        "failed sandboxes free the quota, so admission passes"
    );
}

#[tokio::test]
async fn class_env_is_forwarded_to_created_sandbox_pod() {
    let store = store().await;
    seed(&store, true).await;
    let mut env = std::collections::BTreeMap::new();
    env.insert(
        "HTTP_PROXY".to_owned(),
        "http://egress.internal:3128".to_owned(),
    );
    env.insert(
        "HTTPS_PROXY".to_owned(),
        "http://egress.internal:3128".to_owned(),
    );
    env.insert("NO_PROXY".to_owned(), "localhost,127.0.0.1".to_owned());
    let mut tx = store.engine_tx().await.expect("tx");
    sandboxes::upsert_class(
        &mut tx,
        ORG,
        "proxied",
        &serde_json::to_value(&SandboxClassSpec {
            egress: Vec::new(),
            image: Some("registry.example/daimyo/shell@sha256:abc".to_owned()),
            image_repository: None,
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "512Mi".to_owned(),
                workspace: "1Gi".to_owned(),
                requests: None,
            },
            default_ttl: CrdDuration::parse("1h").unwrap(),
            max_ttl: CrdDuration::parse("24h").unwrap(),
            env,
            nix: false,
            runtime_class_name: None,
            swarm: None,
        })
        .unwrap(),
        1,
        true,
    )
    .await
    .expect("proxied class");
    tx.commit().await.expect("commit");

    let (cluster, client) = running_cluster().await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );
    service
        .create(
            &user(),
            CreateSandbox {
                class: "proxied".to_owned(),
                ttl: None,
                image: None,
                labels: json!({}),
                idempotency_key: None,
            },
        )
        .await
        .expect("creates proxied sandbox");

    let requests = cluster.received_requests().await.expect("recorded");
    let pod: Value = requests
        .iter()
        .find(|req| req.method == "POST" && req.url.path() == PODS)
        .expect("POST pod request")
        .body_json()
        .expect("pod json");
    assert_eq!(
        pod["spec"]["containers"][0]["env"],
        json!([
            {"name": "HTTPS_PROXY", "value": "http://egress.internal:3128"},
            {"name": "HTTP_PROXY", "value": "http://egress.internal:3128"},
            {"name": "NO_PROXY", "value": "localhost,127.0.0.1"},
        ])
    );
}

fn k8s_status(code: u16, reason: &str, message: &str) -> wiremock::ResponseTemplate {
    wiremock::ResponseTemplate::new(code).set_body_json(json!({
        "kind": "Status",
        "apiVersion": "v1",
        "metadata": {},
        "status": "Failure",
        "message": message,
        "reason": reason,
        "code": code,
    }))
}

async fn seed_deleting_sandbox(store: &Store, org: &str, id: &str) {
    let mut tx = store.engine_tx().await.expect("tx");
    sandboxes::insert(
        &mut tx,
        &sandboxes::NewSandbox {
            id: id.to_owned(),
            org: OrgName::new(org).unwrap(),
            class: "seven30".to_owned(),
            owner_kind: sandboxes::OwnerKind::Principal,
            owner: format!("svc:{org}"),
            image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
            expires_at: Utc::now() - TimeDelta::days(14),
            labels: json!({}),
            pod: daimyo_sandbox::pod_name(id),
        },
    )
    .await
    .expect("insert");
    sandboxes::fail_lost(
        &mut tx,
        id,
        SandboxState::Creating,
        "the sandbox pod was lost (pod not found)",
    )
    .await
    .expect("fail_lost");
    sandboxes::transition(
        &mut tx,
        id,
        SandboxState::Failed,
        SandboxState::Deleting,
        None,
    )
    .await
    .expect("to deleting");
    tx.commit().await.expect("commit");
}

#[tokio::test]
async fn reaper_finishes_five_cicada_sandboxes_when_org_retired_and_namespace_absent() {
    let store = store().await;
    // Exact production scenario: `cicada` is no longer in `orgs`, its tasks
    // namespace `cicada-tasks` no longer exists (404), and pod deletes get 403.
    let ids = [
        "01J9Z8GYB2M3N4P5Q6R7S8TC01",
        "01J9Z8GYB2M3N4P5Q6R7S8TC02",
        "01J9Z8GYB2M3N4P5Q6R7S8TC03",
        "01J9Z8GYB2M3N4P5Q6R7S8TC04",
        "01J9Z8GYB2M3N4P5Q6R7S8TC05",
    ];
    for id in ids {
        seed_deleting_sandbox(&store, "cicada", id).await;
    }

    let cluster = wiremock::MockServer::start().await;
    for id in ids {
        wiremock::Mock::given(wiremock::matchers::method("DELETE"))
            .and(wiremock::matchers::path(format!(
                "/api/v1/namespaces/cicada-tasks/pods/{}",
                daimyo_sandbox::pod_name(id)
            )))
            .respond_with(k8s_status(
                403,
                "Forbidden",
                "pods is forbidden in namespace cicada-tasks",
            ))
            .mount(&cluster)
            .await;
    }
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/api/v1/namespaces/cicada-tasks"))
        .respond_with(k8s_status(
            404,
            "NotFound",
            "namespaces \"cicada-tasks\" not found",
        ))
        .mount(&cluster)
        .await;

    let client = kube::Client::try_from(kube::Config::new(cluster.uri().parse().unwrap())).unwrap();
    let service = SandboxService::new(client, store.share(), SandboxConfig::default());

    let first_pass = service.reap_expired().await.expect("first reap");
    assert_eq!(first_pass, 5, "all five retired-org sandboxes finish");

    let mut conn = store.engine_conn().await.expect("conn");
    for id in ids {
        let row = sandboxes::get(&mut conn, id)
            .await
            .expect("get")
            .expect("row");
        assert_eq!(row.state, SandboxState::Deleted);
        assert_eq!(
            row.failure_message.as_deref(),
            Some("org cicada is not configured and tasks namespace cicada-tasks does not exist")
        );
    }
    let outbox_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM outbox WHERE org_id = 'cicada'")
            .fetch_one(&mut *conn)
            .await
            .expect("outbox count");
    assert_eq!(outbox_count, 5, "one deleted event per sandbox");
    drop(conn);

    // Second pass is a no-op: rows are already `deleted` and never retried.
    let requests_before = cluster.received_requests().await.expect("requests").len();
    let second_pass = service.reap_expired().await.expect("second reap");
    assert_eq!(second_pass, 0);
    assert_eq!(
        cluster.received_requests().await.expect("requests").len(),
        requests_before,
        "second pass makes zero Kubernetes requests"
    );
    let mut conn = store.engine_conn().await.expect("conn");
    let outbox_after: i64 =
        sqlx::query_scalar("SELECT count(*) FROM outbox WHERE org_id = 'cicada'")
            .fetch_one(&mut *conn)
            .await
            .expect("outbox count after");
    assert_eq!(outbox_after, 5, "no duplicate events on subsequent passes");
}

/// Regression for B3: if the mirrored `orgs` row disappears briefly (e.g.
/// `kubectl replace --force` or a GitOps prune/recreate), live `ready` and
/// `creating` sandboxes whose pods are still running in `<org>-tasks` must NOT
/// be marked `deleted`, and when the `orgs` row returns `reap_orphans` must
/// not kill their running pods.
#[tokio::test]
async fn transient_org_row_absence_preserves_ready_sandboxes_and_pods() {
    let store = store().await;
    seed(&store, true).await;

    const READY_ID: &str = "01J9Z8GYB2M3N4P5Q6R7S8TR01";
    const CREATING_ID: &str = "01J9Z8GYB2M3N4P5Q6R7S8TR02";
    let mut tx = store.engine_tx().await.expect("tx");
    for id in [READY_ID, CREATING_ID] {
        sandboxes::insert(
            &mut tx,
            &sandboxes::NewSandbox {
                id: id.to_owned(),
                org: OrgName::new(ORG).unwrap(),
                class: CLASS.to_owned(),
                owner_kind: sandboxes::OwnerKind::Principal,
                owner: "user:alice".to_owned(),
                image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
                expires_at: Utc::now() + TimeDelta::hours(1),
                labels: json!({}),
                pod: daimyo_sandbox::pod_name(id),
            },
        )
        .await
        .expect("insert");
    }
    sandboxes::transition(
        &mut tx,
        READY_ID,
        SandboxState::Creating,
        SandboxState::Ready,
        None,
    )
    .await
    .expect("ready");
    // Make CREATING_ID old enough that `resolve_stale_creating` inspects it.
    sqlx::query("UPDATE sandboxes SET created_at = now() - interval '1 hour' WHERE id = $1")
        .bind(CREATING_ID)
        .execute(&mut *tx)
        .await
        .expect("age creating row");
    // Transiently remove the mirrored `orgs` row.
    sqlx::query("DELETE FROM orgs WHERE org_id = $1")
        .bind(ORG)
        .execute(&mut *tx)
        .await
        .expect("remove org row");
    tx.commit().await.expect("commit");

    let (cluster, client) = mock_cluster().await;
    let running_pod = |id: &str| {
        json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": daimyo_sandbox::pod_name(id),
                "namespace": "seven30-tasks",
                "labels": {"daimyo.shdr.ch/sandbox": id}
            },
            "status": {"phase": "Running"}
        })
    };
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(PODS))
        .and(wiremock::matchers::query_param(
            "labelSelector",
            "daimyo.shdr.ch/sandbox",
        ))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "PodList",
            "metadata": {"resourceVersion": "1"},
            "items": [running_pod(READY_ID), running_pod(CREATING_ID)]
        })))
        .mount(&cluster)
        .await;

    let service = SandboxService::new(client, store.share(), SandboxConfig::default());

    // Reaper reconcile passes run while the `orgs` row is transiently absent.
    assert_eq!(service.reconcile_lost().await.expect("reconcile_lost"), 0);
    assert_eq!(
        service
            .resolve_stale_creating()
            .await
            .expect("resolve_stale_creating"),
        1,
        "stale creating with a running pod resolves to ready, not deleted"
    );

    let mut conn = store.engine_conn().await.expect("conn");
    assert_eq!(
        sandboxes::get(&mut conn, READY_ID)
            .await
            .expect("get ready")
            .unwrap()
            .state,
        SandboxState::Ready,
        "live ready sandbox must not be marked deleted on an org row blip"
    );
    assert_eq!(
        sandboxes::get(&mut conn, CREATING_ID)
            .await
            .expect("get creating")
            .unwrap()
            .state,
        SandboxState::Ready,
        "running pod resolves creating sandbox to ready"
    );
    drop(conn);

    // The Org CR returns and `reap_orphans` runs: neither running pod is touched.
    let mut tx = store.engine_tx().await.expect("tx");
    daimyo_store::orgs::upsert(&mut tx, ORG, &json!({ "quotas": {} }), 2)
        .await
        .expect("restore org row");
    tx.commit().await.expect("commit");

    assert_eq!(service.reap_orphans().await.expect("reap_orphans"), 0);
    assert!(
        deleted_pods(&cluster).await.is_empty(),
        "no running pod may be deleted during or after an org row blip"
    );
}

/// Related B3 leak check: if an org row is gone while `<org>-tasks` still
/// exists and accepts pod deletes, `destroy` deletes the pod in Kubernetes
/// instead of skipping Kubernetes and leaking the pod.
#[tokio::test]
async fn destroy_deletes_pod_in_existing_namespace_even_when_org_row_absent() {
    let store = store().await;
    const ID: &str = "01J9Z8GYB2M3N4P5Q6R7S8TL01";
    // Do NOT insert `seven30` into `orgs`, simulating an org removed before
    // its tasks namespace was torn down.
    seed_deleting_sandbox(&store, ORG, ID).await;

    let (cluster, client) = mock_cluster().await;
    wiremock::Mock::given(wiremock::matchers::method("DELETE"))
        .and(wiremock::matchers::path(format!(
            "{PODS}/{}",
            daimyo_sandbox::pod_name(ID)
        )))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": daimyo_sandbox::pod_name(ID), "namespace": "seven30-tasks"}
        })))
        .with_priority(1)
        .mount(&cluster)
        .await;

    let service = SandboxService::new(client, store.share(), SandboxConfig::default());
    assert_eq!(service.reap_expired().await.expect("reap"), 1);
    assert_eq!(
        deleted_pods(&cluster).await,
        vec![daimyo_sandbox::pod_name(ID)],
        "pod must still be deleted when the tasks namespace still exists"
    );
    let mut conn = store.engine_conn().await.expect("conn");
    assert_eq!(
        sandboxes::get(&mut conn, ID)
            .await
            .expect("get")
            .unwrap()
            .state,
        SandboxState::Deleted
    );
}

#[tokio::test]
async fn reaper_finishes_sandbox_when_tasks_namespace_does_not_exist() {
    let store = store().await;
    let mut tx = store.engine_tx().await.expect("tx");
    daimyo_store::orgs::upsert(&mut tx, "cicada", &json!({ "quotas": {} }), 1)
        .await
        .expect("upsert org");
    tx.commit().await.expect("commit");
    let id = "01J9Z8GYB2M3N4P5Q6R7S8TN01";
    seed_deleting_sandbox(&store, "cicada", id).await;

    let cluster = wiremock::MockServer::start().await;
    // Kubernetes checks RBAC before namespace existence -> 403 on pod delete.
    wiremock::Mock::given(wiremock::matchers::method("DELETE"))
        .and(wiremock::matchers::path(format!(
            "/api/v1/namespaces/cicada-tasks/pods/{}",
            daimyo_sandbox::pod_name(id)
        )))
        .respond_with(k8s_status(
            403,
            "Forbidden",
            "pods is forbidden in namespace cicada-tasks",
        ))
        .mount(&cluster)
        .await;
    // Namespace lookup confirms `cicada-tasks` does not exist (404).
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/api/v1/namespaces/cicada-tasks"))
        .respond_with(k8s_status(
            404,
            "NotFound",
            "namespaces \"cicada-tasks\" not found",
        ))
        .mount(&cluster)
        .await;

    let client = kube::Client::try_from(kube::Config::new(cluster.uri().parse().unwrap())).unwrap();
    let service = SandboxService::new(client, store.share(), SandboxConfig::default());

    assert_eq!(service.reap_expired().await.expect("reap"), 1);

    let mut conn = store.engine_conn().await.expect("conn");
    let row = sandboxes::get(&mut conn, id)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.state, SandboxState::Deleted);
    assert_eq!(
        row.failure_message.as_deref(),
        Some("tasks namespace cicada-tasks does not exist")
    );
    drop(conn);

    // Second pass does nothing.
    assert_eq!(service.reap_expired().await.expect("reap again"), 0);
}

#[tokio::test]
async fn reaper_keeps_403_as_an_error_when_tasks_namespace_exists() {
    let store = store().await;
    seed(&store, true).await;
    let id = "01J9Z8GYB2M3N4P5Q6R7S8TE01";
    seed_deleting_sandbox(&store, ORG, id).await;

    let cluster = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("DELETE"))
        .and(wiremock::matchers::path(format!(
            "/api/v1/namespaces/seven30-tasks/pods/{}",
            daimyo_sandbox::pod_name(id)
        )))
        .respond_with(k8s_status(
            403,
            "Forbidden",
            "pods is forbidden in namespace seven30-tasks",
        ))
        .mount(&cluster)
        .await;
    // Namespace DOES exist -> 403 on pod delete must stay an error.
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/api/v1/namespaces/seven30-tasks"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {"name": "seven30-tasks"},
            "status": {"phase": "Active"}
        })))
        .mount(&cluster)
        .await;

    let client = kube::Client::try_from(kube::Config::new(cluster.uri().parse().unwrap())).unwrap();
    let service = SandboxService::new(client, store.share(), SandboxConfig::default());

    assert_eq!(
        service.reap_expired().await.expect("reap pass"),
        0,
        "403 in an existing namespace must stay an error and not delete the row"
    );

    let mut conn = store.engine_conn().await.expect("conn");
    let row = sandboxes::get(&mut conn, id)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.state, SandboxState::Deleting);
    assert_eq!(
        row.failure_message.as_deref(),
        Some("the sandbox pod was lost (pod not found)")
    );
    let requests = cluster.received_requests().await.expect("requests");
    assert!(
        requests
            .iter()
            .any(|req| req.method == "GET" && req.url.path() == "/api/v1/namespaces/seven30-tasks"),
        "reaper must verify namespace existence rather than assuming from 403"
    );
}

#[tokio::test]
async fn reaper_keeps_403_as_an_error_when_namespace_check_is_forbidden() {
    let store = store().await;
    seed(&store, true).await;
    let id = "01J9Z8GYB2M3N4P5Q6R7S8TF01";
    seed_deleting_sandbox(&store, ORG, id).await;

    let cluster = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("DELETE"))
        .and(wiremock::matchers::path(format!(
            "/api/v1/namespaces/seven30-tasks/pods/{}",
            daimyo_sandbox::pod_name(id)
        )))
        .respond_with(k8s_status(403, "Forbidden", "pods is forbidden"))
        .mount(&cluster)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/api/v1/namespaces/seven30-tasks"))
        .respond_with(k8s_status(403, "Forbidden", "namespaces is forbidden"))
        .mount(&cluster)
        .await;

    let client = kube::Client::try_from(kube::Config::new(cluster.uri().parse().unwrap())).unwrap();
    let service = SandboxService::new(client, store.share(), SandboxConfig::default());

    assert_eq!(
        service.reap_expired().await.expect("reap pass"),
        0,
        "unconfirmed namespace absence must stay an error"
    );
    let mut conn = store.engine_conn().await.expect("conn");
    let row = sandboxes::get(&mut conn, id)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.state, SandboxState::Deleting);
}

#[tokio::test]
async fn swarm_reaper_preserves_live_mounts_then_recycles_after_repeated_exec_failures() {
    use daimyo_store::swarm_sandbox_slots as slots;

    let store = store().await;
    seed(&store, true).await;
    insert_sandbox(&store, TASK, SandboxState::Ready).await;
    let (cluster, client) = mock_cluster().await;
    let service = SandboxService::with_policies(
        client,
        store.share(),
        SandboxConfig::default(),
        Arc::new(permitting()),
    );
    let mut conn = store.engine_conn().await.unwrap();
    sqlx::query(
        "INSERT INTO swarms (id, org_id, project, owner, state, ttl_s, expires_at, sandbox)
         VALUES ('sw', $1, 'p', 'user:test', 'open', 3600, now() + interval '1 hour', $2)",
    )
    .bind(ORG)
    .bind(json!({"class": CLASS,"roles":["builder"]}))
    .execute(&mut *conn)
    .await
    .unwrap();
    slots::set_pod(&mut conn, "sw", ORG, TASK, 1, 900)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner,
         state, idle_ttl_s, max_lifetime_s, expires_at) VALUES ('s1', $1, 'p', 'a',
         'r1', 'turn', 'user:test', 'closed', 60, 600, now() + interval '1 hour')",
    )
    .bind(ORG)
    .execute(&mut *conn)
    .await
    .unwrap();
    let slots::Bind::Bound(bound) = slots::bind(&mut conn, "sw", TASK, "s1", "builder")
        .await
        .unwrap()
    else {
        panic!("member slot")
    };
    slots::mark_prepared(&mut conn, TASK, bound.slot, bound.generation)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO vfs_mounts (org_id, session_id, path, source_kind, source_name, mode, live_at, live_epoch)
         VALUES ($1, 's1', '/work/app', 'repo', 'app', 'rw', $2, 1)"
    ).bind(ORG).bind(format!("swarm-sandbox:{TASK}/0/s1:/work/app")).execute(&mut *conn).await.unwrap();
    drop(conn);

    // No workspace backend. Even repeated failed snapshots must never
    // trigger an exec or a delete.
    for _ in 0..=slots::RESET_FAILURE_LIMIT {
        service.sweep_swarm_pods().await.unwrap();
        age_slot(&store).await;
    }
    assert!(cluster.received_requests().await.unwrap().is_empty());

    // Simulate a completed final sync. The mock rejects every exec.
    sqlx::query("UPDATE vfs_mounts SET live_at = NULL, live_epoch = NULL WHERE session_id = 's1'")
        .execute(&mut *store.engine_conn().await.unwrap())
        .await
        .unwrap();
    for _ in 1..slots::RESET_FAILURE_LIMIT {
        service.sweep_swarm_pods().await.unwrap();
        assert!(deleted_pods(&cluster).await.is_empty());
        age_slot(&store).await;
    }
    service.sweep_swarm_pods().await.unwrap();
    service.sweep_swarm_pods().await.unwrap();
    assert_eq!(
        deleted_pods(&cluster).await,
        [daimyo_sandbox::pod_name(TASK)]
    );
    let mut conn = store.engine_conn().await.unwrap();
    assert!(slots::slots(&mut conn, TASK).await.unwrap().is_empty());
    let head = slots::get(&mut conn, "sw").await.unwrap().unwrap();
    assert_eq!(head.swarm_state, "open");
    assert!(head.sandbox_id.is_none());
    assert!(head.sandbox.is_some());
}

async fn age_slot(store: &Store) {
    sqlx::query("UPDATE swarm_sandbox_slots SET updated_at = now() - interval '3 minutes' WHERE sandbox_id = $1")
        .bind(TASK)
        .execute(&mut *store.engine_conn().await.unwrap()).await.unwrap();
}
