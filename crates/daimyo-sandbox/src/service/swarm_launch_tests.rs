//! When a swarm pod's start counts as lost, against a fake Kubernetes API and
//! a real PostgreSQL.
//!
//! Needs `DAIMYO_TEST_DATABASE_URL`.

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use daimyo_store::Store;
use daimyo_store::sandboxes::{self, OwnerKind, SandboxRow, SandboxState};
use daimyo_store::swarm_sandbox_slots as slots;
use daimyo_store::workspace_queue::{self as queue, WaitFor};
use daimyo_types::ids::OrgName;
use serde_json::json;
use wiremock::matchers::{any, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::swarm_sandbox_vfs::tests::member_store;
use super::{SandboxConfig, SandboxService, lost_message};
use crate::manifest;

const PODS: &str = "/api/v1/namespaces/acme-tasks/pods";

fn service(server: &MockServer, store: &Store) -> SandboxService {
    let kube = kube::Client::try_from(kube::Config::new(server.uri().parse().unwrap())).unwrap();
    SandboxService::new(kube, store.share(), SandboxConfig::default())
}

/// A Kubernetes error response.
fn refusal(code: u16, message: String) -> ResponseTemplate {
    ResponseTemplate::new(code).set_body_json(json!({
        "apiVersion": "v1", "kind": "Status", "status": "Failure",
        "reason": "NotFound", "code": code, "message": message,
    }))
}

/// A `creating` sandbox of swarm `sw`, as a start leaves it: the planned pod
/// name is stored before any pod exists.
async fn creating(store: &Store, org: &OrgName, id: &str) {
    let mut tx = store.engine_tx().await.unwrap();
    let row = sandboxes::NewSandbox {
        id: id.to_owned(),
        org: org.clone(),
        class: "vm".to_owned(),
        owner_kind: OwnerKind::Principal,
        owner: "user:test".to_owned(),
        image: "image".to_owned(),
        expires_at: Utc::now() + TimeDelta::hours(2),
        labels: json!({"swarm": "sw", "swarmSandbox": true}),
        pod: manifest::pod_name(id),
    };
    sandboxes::insert(&mut tx, &row).await.unwrap();
    tx.commit().await.unwrap();
}

/// Runs the start of one swarm pod until it leaves `creating`, which must take
/// less than a minute, and until its record is closed.
async fn start(server: &MockServer, store: &Store, org: &OrgName, id: &str) -> SandboxRow {
    let class = json!({
        "image": "image",
        "resources": {"cpu": "4", "memory": "8Gi", "workspace": "20Gi"},
        "defaultTtl": "1h", "maxTtl": "24h", "swarm": {}
    });
    creating(store, org, id).await;
    let mut tx = store.engine_tx().await.unwrap();
    sandboxes::upsert_class(&mut tx, org.as_str(), "vm", &class, 1, true)
        .await
        .unwrap();
    slots::set_pod(&mut tx, "sw", org.as_str(), id, 1, 900)
        .await
        .unwrap();
    queue::begin_launch(&mut tx, org.as_str(), "sw", id)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    service(server, store).spawn_launch(org.clone(), id.to_owned());
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let mut conn = store.engine_conn().await.unwrap();
            let row = sandboxes::get(&mut conn, id).await.unwrap().unwrap();
            let open = queue::launching(&mut conn).await.unwrap().contains(id);
            if row.state != SandboxState::Creating && !open {
                return row;
            }
            drop(conn);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the start ends within a minute")
}

#[tokio::test]
async fn a_pod_that_disappears_during_its_start_is_recorded_lost() {
    let server = MockServer::start().await;
    let (store, org) = member_store().await;
    let pod = manifest::pod_name("gone");
    let pod_path = format!("{PODS}/{pod}");
    Mock::given(method("POST"))
        .and(path(PODS))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "apiVersion": "v1", "kind": "Pod", "metadata": {"name": pod},
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(&pod_path))
        .respond_with(refusal(404, format!("pods \"{pod}\" not found")))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path(&pod_path))
        .respond_with(refusal(404, format!("pods \"{pod}\" not found")))
        .expect(1)
        .mount(&server)
        .await;

    let row = start(&server, &store, &org, "gone").await;

    assert_eq!(row.state, SandboxState::Failed);
    assert_eq!(row.failure_message, Some(lost_message("pod not found")));
}

#[tokio::test]
async fn a_missing_namespace_is_not_a_lost_pod() {
    let server = MockServer::start().await;
    let (store, org) = member_store().await;
    Mock::given(any())
        .respond_with(refusal(
            404,
            "namespaces \"acme-tasks\" not found".to_owned(),
        ))
        .mount(&server)
        .await;

    let row = start(&server, &store, &org, "no-namespace").await;

    assert_eq!(row.state, SandboxState::Failed);
    assert_eq!(row.failure_message, None);
}

#[tokio::test]
async fn only_an_old_create_without_a_recorded_start_is_lost_for_having_no_pod() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "v1", "kind": "PodList", "metadata": {}, "items": []
        })))
        .mount(&server)
        .await;
    let (store, org) = member_store().await;
    let starts = [
        ("on-quota", Some(WaitFor::Quota)),
        ("on-org", Some(WaitFor::Org)),
        ("on-api", Some(WaitFor::Api)),
        ("on-node", Some(WaitFor::Node)),
        ("on-nothing", None),
    ];
    for (id, what) in starts {
        creating(&store, &org, id).await;
        let mut tx = store.engine_tx().await.unwrap();
        queue::begin_launch(&mut tx, org.as_str(), "sw", id)
            .await
            .unwrap();
        queue::set_waiting(&mut tx, id, what.map(|what| (what, "no room")))
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    creating(&store, &org, "unrecorded").await;
    let mut conn = store.engine_conn().await.unwrap();
    // Older than any live launch.
    sqlx::query("UPDATE sandboxes SET created_at = now() - interval '1 hour'")
        .execute(&mut *conn)
        .await
        .unwrap();

    assert_eq!(service(&server, &store).reconcile_lost().await.unwrap(), 1);

    for (id, _) in starts {
        let row = sandboxes::get(&mut conn, id).await.unwrap().unwrap();
        assert_eq!(row.state, SandboxState::Creating, "{id}");
    }
    let row = sandboxes::get(&mut conn, "unrecorded")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, SandboxState::Failed);
    assert_eq!(row.failure_message, Some(lost_message("pod not found")));
}
