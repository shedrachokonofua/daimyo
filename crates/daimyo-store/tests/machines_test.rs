//! Machine inbox and timer concurrency on a real Postgres: the regression
//! tests for the counterexamples the `daimyo-models` `inbox` model found.
//!
//! Needs `DAIMYO_TEST_DATABASE_URL` (see `audit_ledger.rs`).

use std::time::Duration;

use chrono::Utc;
use serde_json::json;
use sqlx::Connection;
use sqlx::postgres::PgConnection;

use daimyo_store::machines::{self, NewInstance, NewItem};

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL is not set")
}

async fn fresh() -> (daimyo_store::TestDatabase, String) {
    let db = daimyo_store::TestDatabase::create(&base_url())
        .await
        .expect("create test database");
    let url = db.url.clone();
    (db, url)
}

async fn instance(conn: &mut PgConnection, id: &str) {
    assert!(
        machines::insert(
            conn,
            &NewInstance {
                id: id.to_owned(),
                org_id: "acme".into(),
                project: "default".into(),
                host_kind: "session".into(),
                host_id: format!("s-{id}"),
                def: json!({}),
                def_hash: "h".into(),
                revision: None,
                snapshot: json!({"state": "a"}),
                state: "a".into(),
                ceiling: json!({}),
                principal: json!({}),
            },
        )
        .await
        .unwrap()
    );
}

fn message(key: &str) -> NewItem {
    NewItem {
        id: ulid::Ulid::generate().to_string(),
        kind: "message".into(),
        name: None,
        payload: json!({"text": "hi"}),
        author_kind: "user".into(),
        trust: "private".into(),
        sender: None,
        hop: 0,
        dedupe_key: Some(key.to_owned()),
    }
}

/// Model counterexample ("a duplicate delivery gets a receipt"): the dedupe
/// probe ran before the instance lock, so a second delivery of one key
/// waiting behind the first missed it and failed on the unique constraint.
#[tokio::test]
async fn a_concurrent_duplicate_delivery_returns_the_first_receipt() {
    let (_db, url) = fresh().await;
    let mut setup = PgConnection::connect(&url).await.unwrap();
    instance(&mut setup, "m1").await;

    let mut first = PgConnection::connect(&url).await.unwrap();
    let mut tx = first.begin().await.unwrap();
    let receipt = machines::deliver(&mut tx, "m1", "acme", &message("k"))
        .await
        .unwrap();

    // The second delivery starts while the first holds the instance.
    let second_url = url.clone();
    let second = tokio::spawn(async move {
        let mut conn = PgConnection::connect(&second_url).await.unwrap();
        let mut tx = conn.begin().await.unwrap();
        let r = machines::deliver(&mut tx, "m1", "acme", &message("k")).await;
        tx.commit().await.unwrap();
        r
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !second.is_finished(),
        "the second delivery waits for the instance"
    );
    tx.commit().await.unwrap();

    let again = second
        .await
        .unwrap()
        .expect("a receipt, not a unique violation");
    assert!(again.duplicate);
    assert_eq!(again.id, receipt.id);
    let rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM machine_inbox WHERE instance_id = 'm1'")
            .fetch_one(&mut setup)
            .await
            .unwrap();
    assert_eq!(rows, 1);
}

/// Model counterexample ("no lock cycle"): the timer sweep took a due timer
/// while a pump held its instance, then waited for the instance while the
/// pump waited to rewrite the timer. The sweep now skips such a timer.
#[tokio::test]
async fn the_timer_sweep_skips_a_timer_whose_instance_a_pump_holds() {
    let (_db, url) = fresh().await;
    let mut setup = PgConnection::connect(&url).await.unwrap();
    instance(&mut setup, "m1").await;
    sqlx::query(
        "INSERT INTO machine_timers (instance_id, name, org_id, kind, due_at, payload) \
         VALUES ('m1', 'timeout', 'acme', 'timeout', now() - interval '1 minute', '{}')",
    )
    .execute(&mut setup)
    .await
    .unwrap();

    // A pump holds the instance row.
    let mut pump = PgConnection::connect(&url).await.unwrap();
    let mut pump_tx = pump.begin().await.unwrap();
    machines::lock(&mut pump_tx, "m1")
        .await
        .unwrap()
        .expect("instance");

    let mut sweep = PgConnection::connect(&url).await.unwrap();
    let mut sweep_tx = sweep.begin().await.unwrap();
    let due = tokio::time::timeout(
        Duration::from_secs(5),
        machines::take_due_timers(&mut sweep_tx, Utc::now(), 64),
    )
    .await
    .expect("the sweep never waits")
    .unwrap();
    assert!(
        due.is_empty(),
        "a timer whose instance is locked is skipped"
    );

    // The sweep waits on nothing, so it ends; then the pump rewrites its
    // timer. (A skipped row's timer lock lasts until the sweep commits: a
    // wait on a transaction that is not waiting, never a cycle.)
    sweep_tx.commit().await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        sqlx::query("DELETE FROM machine_timers WHERE instance_id = 'm1' AND name = 'timeout'")
            .execute(&mut *pump_tx),
    )
    .await
    .expect("the pump never waits on the sweep once it ends")
    .unwrap();
    pump_tx.rollback().await.unwrap();

    // Once the instance is free, the sweep takes the timer.
    let mut tx = sweep.begin().await.unwrap();
    let due = machines::take_due_timers(&mut tx, Utc::now(), 64)
        .await
        .unwrap();
    assert_eq!(due.len(), 1);
    tx.commit().await.unwrap();
}

/// `reject_pending` settles only what is pending, once.
#[tokio::test]
async fn pending_items_of_a_stopped_instance_are_rejected_once() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    instance(&mut conn, "m1").await;
    machines::deliver(&mut conn, "m1", "acme", &message("a"))
        .await
        .unwrap();
    machines::deliver(&mut conn, "m1", "acme", &message("b"))
        .await
        .unwrap();
    assert_eq!(
        machines::reject_pending(&mut conn, "m1", "machine completed")
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        machines::reject_pending(&mut conn, "m1", "machine completed")
            .await
            .unwrap(),
        0
    );
}

/// The wait-for graph used SQL `LIKE` for "is a `/`-prefix of", so `_` in a
/// resource matched any character: a waiter on `svc_a` was reported behind
/// a holder of `svcXa/1`, a phantom edge and a false deadlock report. The
/// edges now use the kernel's `conflicts` (INV-LEASE-3, 7).
#[tokio::test]
async fn wait_edges_follow_the_kernel_not_like_patterns() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    for m in ["m1", "m2", "m3"] {
        instance(&mut conn, m).await;
    }
    let ask = |id: &str, holder: &str, resource: &str| daimyo_store::leases::Request {
        id: id.into(),
        org_id: "acme".into(),
        scope_kind: "org".into(),
        scope_id: "acme".into(),
        resource: resource.into(),
        mode: "exclusive".into(),
        capacity: None,
        holder_instance: holder.into(),
        holder_name: id.into(),
        release_on: "run".into(),
        ttl_secs: None,
    };
    let held = |r: daimyo_store::leases::LeaseRow| r.status;
    assert_eq!(
        held(
            daimyo_store::leases::acquire(&mut conn, &ask("l1", "m1", "svcXa/1"))
                .await
                .unwrap()
        ),
        "held"
    );
    assert_eq!(
        held(
            daimyo_store::leases::acquire(&mut conn, &ask("l3", "m3", "svc_a"))
                .await
                .unwrap()
        ),
        "held"
    );
    assert_eq!(
        held(
            daimyo_store::leases::acquire(&mut conn, &ask("l2", "m2", "svc_a"))
                .await
                .unwrap()
        ),
        "waiting"
    );
    let edges = daimyo_store::leases::wait_edges(&mut conn, Some("acme"))
        .await
        .unwrap();
    assert_eq!(edges, [("m2".into(), "m3".into(), "svc_a".into())]);
}
