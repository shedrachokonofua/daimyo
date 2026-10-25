//! Integration tests for the controller's mirrored-spec upserts (§6.1): a
//! stale writer never reverts a row to an older generation.
//!
//! These need the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-store`.

use serde_json::json;
use sqlx::Connection;
use sqlx::postgres::PgConnection;

use daimyo_store::{
    Store, agents, create_test_database, orgs, policies, projects, sandboxes, workflows,
};

/// The maintenance database URL; tests create their own database inside it.
fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
             `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

/// Creates a migrated database and returns an owner connection to it.
async fn fresh_conn() -> PgConnection {
    let owner_url = create_test_database(&base_url())
        .await
        .expect("create test database");
    Store::migrate(&owner_url).await.expect("migrate");
    PgConnection::connect(&owner_url).await.expect("connect")
}

#[tokio::test]
async fn agent_labels_default_empty_and_follow_metadata_without_a_new_generation() {
    let mut conn = fresh_conn().await;
    let spec = json!({"project": "marrow"});
    agents::upsert(
        &mut conn,
        "seven30",
        "marrow",
        "echo",
        &spec,
        3,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("agent");
    let row = agents::get(&mut conn, "seven30", "echo")
        .await
        .unwrap()
        .unwrap();
    assert!(
        row.labels.is_empty(),
        "existing and unlabeled agents default empty"
    );
    let labels = json!({"orion.shdr.ch/thread": "chat"});
    agents::set_labels(&mut conn, "seven30", "echo", &labels, 3)
        .await
        .unwrap();
    let listed = agents::list(&mut conn, "seven30").await.unwrap();
    assert_eq!(listed[0].labels["orion.shdr.ch/thread"], "chat");
    assert_eq!(
        listed[0].spec, spec,
        "metadata stays out of the revisioned spec"
    );
    agents::set_labels(&mut conn, "seven30", "echo", &json!({}), 2)
        .await
        .unwrap();
    let row = agents::get(&mut conn, "seven30", "echo")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.labels["orion.shdr.ch/thread"], "chat",
        "stale generation is ignored"
    );
    agents::set_labels(&mut conn, "seven30", "echo", &json!({}), 3)
        .await
        .unwrap();
    let row = agents::get(&mut conn, "seven30", "echo")
        .await
        .unwrap()
        .unwrap();
    assert!(
        row.labels.is_empty(),
        "metadata-only label removal persists"
    );
    assert_eq!(row.generation, 3);
}

#[tokio::test]
async fn older_generation_agent_upsert_does_not_overwrite_newer_row() {
    let mut conn = fresh_conn().await;
    let newer = json!({"image": "new"});
    let older = json!({"image": "old"});

    assert!(
        agents::upsert(
            &mut conn,
            "seven30",
            "marrow",
            "echo",
            &newer,
            3,
            daimyo_store::mirror::Origin::Crd
        )
        .await
        .expect("insert")
    );
    let written = agents::upsert(
        &mut conn,
        "seven30",
        "marrow",
        "echo",
        &older,
        2,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("stale upsert");
    assert!(!written, "an older generation must not be written");
    let row = agents::get(&mut conn, "seven30", "echo")
        .await
        .expect("get")
        .expect("row");
    assert_eq!((row.generation, row.spec), (3, newer.clone()));

    // The same generation rewrites (a reconcile of the stored spec), and a
    // newer one replaces it.
    assert!(
        agents::upsert(
            &mut conn,
            "seven30",
            "marrow",
            "echo",
            &newer,
            3,
            daimyo_store::mirror::Origin::Crd
        )
        .await
        .expect("same generation")
    );
    let newest = json!({"image": "newest"});
    assert!(
        agents::upsert(
            &mut conn,
            "seven30",
            "marrow",
            "echo",
            &newest,
            4,
            daimyo_store::mirror::Origin::Crd
        )
        .await
        .expect("newer generation")
    );
    let row = agents::get(&mut conn, "seven30", "echo")
        .await
        .expect("get")
        .expect("row");
    assert_eq!((row.generation, row.spec), (4, newest));
}

#[tokio::test]
async fn older_generation_mirror_upserts_do_not_overwrite_newer_rows() {
    let mut conn = fresh_conn().await;
    let newer = json!({"v": "new"});
    let older = json!({"v": "old"});

    orgs::upsert(&mut conn, "seven30", &newer, 5)
        .await
        .expect("org");
    assert!(
        !orgs::upsert(&mut conn, "seven30", &older, 4)
            .await
            .expect("stale org")
    );
    let org = orgs::get(&mut conn, "seven30")
        .await
        .expect("get")
        .expect("row");
    assert_eq!((org.generation, org.spec), (5, newer.clone()));

    projects::upsert(&mut conn, "seven30", "marrow", &newer, 5)
        .await
        .expect("project");
    assert!(
        !projects::upsert(&mut conn, "seven30", "marrow", &older, 4)
            .await
            .expect("stale project")
    );
    let project = projects::get(&mut conn, "seven30", "marrow")
        .await
        .expect("get")
        .expect("row");
    assert_eq!((project.generation, project.spec), (5, newer.clone()));

    workflows::upsert(&mut conn, "seven30", "marrow", "deploy", &newer, 5)
        .await
        .expect("workflow");
    assert!(
        !workflows::upsert(&mut conn, "seven30", "marrow", "deploy", &older, 4)
            .await
            .expect("stale workflow")
    );
    let workflow = workflows::get(&mut conn, "seven30", "deploy")
        .await
        .expect("get")
        .expect("row");
    assert_eq!((workflow.generation, workflow.spec), (5, newer.clone()));

    policies::upsert(
        &mut conn,
        "seven30",
        "base",
        None,
        "new",
        chrono::Utc::now(),
        5,
    )
    .await
    .expect("policy");
    assert!(
        !policies::upsert(
            &mut conn,
            "seven30",
            "base",
            None,
            "old",
            chrono::Utc::now(),
            4
        )
        .await
        .expect("stale policy")
    );
    let policy = policies::get(&mut conn, "seven30", "base")
        .await
        .expect("get")
        .expect("row");
    assert_eq!((policy.generation, policy.text.as_str()), (5, "new"));

    sandboxes::upsert_class(&mut conn, "seven30", "shell", &newer, 5, true)
        .await
        .expect("class");
    assert!(
        !sandboxes::upsert_class(&mut conn, "seven30", "shell", &older, 4, false)
            .await
            .expect("stale class")
    );
    let class = sandboxes::get_class(&mut conn, "seven30", "shell")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(
        (class.generation, class.spec, class.ready),
        (5, newer, true)
    );
}
