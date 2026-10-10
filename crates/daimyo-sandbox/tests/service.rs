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
    CreateSandbox, PolicySource, SandboxConfig, SandboxError, SandboxService, StaticPolicies,
};
use daimyo_store::Store;
use daimyo_store::sandboxes::{self, SandboxState};
use daimyo_types::crd::{Duration as CrdDuration, Resources, SandboxClassSpec};
use daimyo_types::events::SANDBOX_V1;
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::ProblemKind;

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
    Principal::Task {
        org: OrgName::new(ORG).unwrap(),
        project: ProjectName::new("siege").unwrap(),
        agent: AgentName::new("siege").unwrap(),
        task: TaskId::new(task).unwrap(),
        revision: RevisionId::new("r-1").unwrap(),
        act: None,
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
            image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
            resources: Resources {
                cpu: "500m".to_owned(),
                memory: "512Mi".to_owned(),
                workspace: "1Gi".to_owned(),
            },
            default_ttl: CrdDuration::parse("1h").unwrap(),
            max_ttl: CrdDuration::parse("24h").unwrap(),
        })
        .unwrap(),
        1,
        ready,
    )
    .await
    .expect("class");
    tx.commit().await.expect("commit");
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
        .delete_owned_by_task(&TaskId::new(TASK).unwrap())
        .await
        .expect("the task's sandboxes are gone");
    assert_eq!(
        deleted_pods(&cluster).await,
        vec![daimyo_sandbox::pod_name("01J9Z8GYB2M3N4P5Q6R7S8T9V0")],
        "the recorded pod is deleted"
    );

    let mut tx = store.engine_tx().await.expect("tx");
    let mine = sandboxes::list_owned_by_task(&mut tx, TASK)
        .await
        .expect("list");
    let theirs = sandboxes::list_owned_by_task(&mut tx, OTHER_TASK)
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
