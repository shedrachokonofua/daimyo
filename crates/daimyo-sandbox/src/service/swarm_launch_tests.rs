//! The loss check against starts that are still in line, with a fake
//! Kubernetes API that has no pods and a real PostgreSQL.
//!
//! Needs `DAIMYO_TEST_DATABASE_URL`.

use chrono::{TimeDelta, Utc};
use daimyo_store::sandboxes::{self, OwnerKind, SandboxState};
use daimyo_store::workspace_queue::{self as queue, WaitFor};
use serde_json::json;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::any};

use super::swarm_sandbox_vfs::tests::member_store;
use super::{SandboxConfig, SandboxService};
use crate::manifest;

#[tokio::test]
async fn a_start_that_waits_for_quota_is_not_lost() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "apiVersion": "v1", "kind": "PodList", "metadata": {}, "items": []
        })))
        .mount(&server)
        .await;
    let (store, org) = member_store().await;
    let kube = kube::Client::try_from(kube::Config::new(server.uri().parse().unwrap())).unwrap();
    let service = SandboxService::new(kube, store.clone(), SandboxConfig::default());

    let waits = [("ns-quota", WaitFor::Quota), ("org-quota", WaitFor::Org)];
    let mut tx = store.engine_tx().await.unwrap();
    for (id, what) in waits {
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
        queue::begin_launch(&mut tx, org.as_str(), "sw", id)
            .await
            .unwrap();
        queue::set_waiting(&mut tx, id, Some((what, "quota is full")))
            .await
            .unwrap();
    }
    // Older than any live launch, so the loss check looks at both.
    sqlx::query("UPDATE sandboxes SET created_at = now() - interval '1 hour'")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    assert_eq!(service.reconcile_lost().await.unwrap(), 0);

    let mut conn = store.engine_conn().await.unwrap();
    for (id, _) in waits {
        let row = sandboxes::get(&mut conn, id).await.unwrap().unwrap();
        assert_eq!(row.state, SandboxState::Creating, "{id}");
        assert!(queue::waiting(&mut conn, id).await.unwrap().is_some());
    }
}
