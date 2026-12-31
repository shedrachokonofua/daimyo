//! Audit chain and ledger tests (M2 Task C + async audit-chain linking).
//!
//! Needs the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-store`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{NaiveDate, SubsecRound, TimeZone, Utc};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use tokio_util::sync::CancellationToken;

use daimyo_types::events::AUDIT_V1;
use daimyo_types::ids::{OrgName, ProjectName};

use daimyo_store::audit::{self, AuditLinker, AuditRecord, Decision, ExportClaim};
use daimyo_store::ledger::{self, LedgerRow};
use daimyo_store::{Store, StreamCopies};

/// The maintenance database URL; tests create their own database inside it.
fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
             `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

/// Rewrites a `postgres://user:pass@host:port/db` URL for another role and database.
fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

/// Copies a migrated database and returns the guard plus its owner URL.
async fn fresh_database() -> (daimyo_store::TestDatabase, String) {
    let db = daimyo_store::TestDatabase::create(&base_url())
        .await
        .expect("create test database");
    let owner_url = db.url.clone();
    (db, owner_url)
}

/// Connects a `Store` backed by `owner_url` using `daimyo_api` and `daimyo_engine`.
async fn connect_store(owner_url: &str) -> Store {
    let database = owner_url.rsplit('/').next().unwrap();
    let api_url = url_for(&base_url(), "daimyo_api", database);
    let engine_url = url_for(&base_url(), "daimyo_engine", database);
    Store::connect(&api_url, &engine_url)
        .await
        .expect("connect store")
}

/// Turns the NATS copy of the chain on for a connection outside a [`Store`].
async fn publish_audit(conn: &mut PgConnection) {
    sqlx::query("SELECT set_config('daimyo.publish_audit', 'on', false)")
        .execute(conn)
        .await
        .expect("publish audit");
}

/// An admission decision to record.
fn record(org: &str, action: &str) -> AuditRecord {
    AuditRecord {
        org: OrgName::new(org).unwrap(),
        principal: "user:shdrch".to_owned(),
        act: None,
        action: action.to_owned(),
        resource: "agents/marrow/operations/shape".to_owned(),
        decision: Decision::Allow,
        policy_ids: vec!["baseline".to_owned()],
        request_id: Some("req-1".to_owned()),
        detail: serde_json::json!({"note": "ok"}),
    }
}

/// Every page of `org`'s linked records on `day`.
async fn linked_day(
    conn: &mut PgConnection,
    org: &OrgName,
    day: chrono::NaiveDate,
) -> Vec<audit::AuditRow> {
    let mut cursor = audit::LinkedDay::open(conn, org, day)
        .await
        .expect("open day");
    let mut rows = Vec::new();
    loop {
        let page = cursor.next_page(conn).await.expect("page");
        if page.is_empty() {
            return rows;
        }
        rows.extend(page);
    }
}

#[tokio::test]
async fn chain_links_across_appends() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    publish_audit(&mut conn).await;
    let org = OrgName::new("seven30").unwrap();

    let first_inserted = audit::append(&mut conn, &record("seven30", "agent::invoke"))
        .await
        .expect("first append");
    let second_inserted = audit::append(&mut conn, &record("seven30", "task::cancel"))
        .await
        .expect("second append");

    // Request-path appends return unlinked rows and write no outbox rows yet.
    assert!(!first_inserted.is_linked());
    assert!(!second_inserted.is_linked());
    let outbox_before: i64 = sqlx::query_scalar("SELECT count(*) FROM outbox")
        .fetch_one(&mut conn)
        .await
        .expect("outbox count before");
    assert_eq!(outbox_before, 0, "outbox rows are emitted when linked");

    // Linking assigns contiguous seq, prev_hash, hash and emits AUDIT_V1 outbox rows.
    let linked = audit::link_org_on(&mut conn, &org).await.expect("link");
    assert_eq!(linked, 2);

    let day = Utc::now().date_naive();
    let rows = audit::list_day(&mut conn, &org, day)
        .await
        .expect("list day");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].seq, Some(1));
    assert_eq!(rows[1].seq, Some(2));
    assert_eq!(rows[0].prev_hash.as_deref(), Some(audit::GENESIS_PREV_HASH));
    assert_eq!(rows[1].prev_hash, rows[0].hash);
    assert_ne!(rows[0].hash, rows[1].hash);
    audit::verify(&rows).expect("the chain verifies");

    // The linker committed one outbox row per linked audit record with hashes populated.
    let outbox: Vec<(String, serde_json::Value)> =
        sqlx::query_as("SELECT subject, event FROM outbox ORDER BY id")
            .fetch_all(&mut conn)
            .await
            .expect("outbox");
    assert_eq!(outbox.len(), 2);
    assert_eq!(outbox[0].0, "daimyo.seven30.audit");
    assert_eq!(outbox[0].1["type"], AUDIT_V1);
    assert_eq!(outbox[0].1["sequence"], 1);
    assert_eq!(outbox[1].1["sequence"], 2);
    assert_eq!(
        outbox[1].1["data"]["hash"],
        serde_json::json!(rows[1].hash.as_deref().unwrap())
    );
}

#[tokio::test]
async fn the_nats_copy_of_the_chain_is_off_unless_asked_for() {
    let (_db, owner_url) = fresh_database().await;
    let org = OrgName::new("seven30").unwrap();
    for (audit_copy, queued) in [(false, 0_i64), (true, 1)] {
        let store = Store::connect_with(
            &owner_url,
            &owner_url,
            StreamCopies {
                audit: audit_copy,
                ..StreamCopies::default()
            },
        )
        .await
        .expect("connect");
        store
            .append_audit(&record("seven30", "agent::invoke"))
            .await
            .expect("append");
        assert_eq!(audit::link_pending(&store).await.expect("link"), 1);
        let mut conn = store.engine_conn().await.expect("conn");
        let outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM outbox")
            .fetch_one(&mut *conn)
            .await
            .expect("outbox");
        assert_eq!(outbox, queued, "audit copy {audit_copy}");
    }
    assert!(!StreamCopies::default().audit);

    // The chain is whole whichever way each row was linked.
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let report = audit::verify_org(&mut conn, &org).await.expect("verify");
    assert_eq!((report.records, report.broken), (2, None));
}

#[tokio::test]
async fn an_orgs_chain_and_anchor_ignore_the_other_orgs_records() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");

    // Orgs that sort before and after the one under test already have records.
    for other in ["alpha", "omega"] {
        audit::append(&mut conn, &record(other, "agent::invoke"))
            .await
            .expect("append");
    }
    audit::append(&mut conn, &record("middle", "agent::invoke"))
        .await
        .expect("first append");
    audit::link_all_on(&mut conn).await.expect("link first");

    for other in ["alpha", "omega"] {
        audit::append(&mut conn, &record(other, "task::cancel"))
            .await
            .expect("append");
    }
    audit::append(&mut conn, &record("middle", "task::cancel"))
        .await
        .expect("second append");
    audit::link_all_on(&mut conn).await.expect("link second");

    let org = OrgName::new("middle").unwrap();
    let rows = linked_day(&mut conn, &org, Utc::now().date_naive()).await;
    assert_eq!(rows.len(), 2);
    let first = &rows[0];
    let second = &rows[1];
    assert_eq!(
        first.prev_hash.as_deref(),
        Some(audit::GENESIS_PREV_HASH),
        "an org's first record starts its own chain"
    );
    let mut tampered = second.clone();
    tampered.action = "task::forged".to_owned();
    let mut chain = audit::ChainVerifier::new(audit::GENESIS_PREV_HASH);
    chain
        .verify(std::slice::from_ref(first))
        .expect("first page");
    let audit::ChainBreak::Broken { index, .. } = chain
        .verify(std::slice::from_ref(&tampered))
        .expect_err("second page breaks");
    assert_eq!(index, 1);
    assert_eq!(
        second.prev_hash, first.hash,
        "the next record follows the org's own newest one"
    );

    let anchor = audit::last_hash_before(&mut conn, &org, second.ts)
        .await
        .expect("anchor");
    assert_eq!(anchor, first.hash);
    let before_any = audit::last_hash_before(&mut conn, &org, first.ts)
        .await
        .expect("anchor");
    assert_eq!(before_any, None, "no other org's record anchors this org");
}

#[tokio::test]
async fn concurrent_appends_produce_one_linear_chain() {
    let (_db, owner_url) = fresh_database().await;
    let url = Arc::new(owner_url);

    let mut handles = Vec::new();
    for index in 0..8 {
        let url = Arc::clone(&url);
        handles.push(tokio::spawn(async move {
            let mut conn = PgConnection::connect(url.as_str()).await.expect("connect");
            audit::append(&mut conn, &record("seven30", &format!("act-{index}")))
                .await
                .expect("append")
        }));
    }
    for handle in handles {
        handle.await.expect("task");
    }

    let mut conn = PgConnection::connect(url.as_str()).await.expect("connect");
    audit::link_all_on(&mut conn).await.expect("link");

    let rows = audit::list_day(
        &mut conn,
        &OrgName::new("seven30").unwrap(),
        Utc::now().date_naive(),
    )
    .await
    .expect("list day");
    assert_eq!(rows.len(), 8, "every append landed");
    let seqs: Vec<i64> = rows.iter().map(|r| r.seq.expect("linked")).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5, 6, 7, 8]);
    audit::verify(&rows).expect("concurrent appends still form one chain");

    // A second org's chain starts at the genesis hash on its own.
    audit::append(&mut conn, &record("attaining", "agent::invoke"))
        .await
        .expect("other org");
    audit::link_all_on(&mut conn).await.expect("link other org");
    let other = audit::list_day(
        &mut conn,
        &OrgName::new("attaining").unwrap(),
        Utc::now().date_naive(),
    )
    .await
    .expect("list other org");
    assert_eq!(other[0].seq, Some(1));
    assert_eq!(
        other[0].prev_hash.as_deref(),
        Some(audit::GENESIS_PREV_HASH)
    );
}

/// Concurrent appends from many connections in one org must NEVER block each
/// other even when COMMIT does not return. A deferred constraint trigger holds
/// every commit at a gate that opens only once all of them are inside it, which
/// they never are if a per-org lock is held on the request path.
#[tokio::test]
async fn concurrent_appends_never_block_on_slow_commit() {
    let (_db, owner_url) = fresh_database().await;
    let mut admin = PgConnection::connect(&owner_url).await.expect("connect");

    sqlx::query(
        r#"
        CREATE FUNCTION test_commit_gate() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock_shared(7, 7);
            RETURN NULL;
        END;
        $$;
        "#,
    )
    .execute(&mut admin)
    .await
    .expect("create trigger fn");
    sqlx::query(
        r#"
        CREATE CONSTRAINT TRIGGER audit_test_commit_gate
            AFTER INSERT ON audit
            DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW
            EXECUTE FUNCTION test_commit_gate();
        "#,
    )
    .execute(&mut admin)
    .await
    .expect("create deferred trigger");

    sqlx::query("SELECT pg_advisory_lock(7, 7)")
        .execute(&mut admin)
        .await
        .expect("close the gate");

    let n = 16_usize;
    let mut handles = Vec::with_capacity(n);
    for i in 0..n {
        let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
        handles.push(tokio::spawn(async move {
            let mut tx = conn.begin().await.expect("begin");
            audit::append_in(&mut tx, &record("seven30", &format!("concurrent-{i}")))
                .await
                .expect("append_in");
            tx.commit().await.expect("commit");
        }));
    }

    let all_committing = async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted \
                 AND classid = 7 AND objid = 7 AND database = \
                 (SELECT oid FROM pg_database WHERE datname = current_database())",
            )
            .fetch_one(&mut admin)
            .await
            .expect("count waiting commits");
            if waiting == n as i64 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), all_committing)
        .await
        .expect("all 16 commits are in flight together; appends are serialized");
    sqlx::query("SELECT pg_advisory_unlock(7, 7)")
        .execute(&mut admin)
        .await
        .expect("open the gate");

    for handle in handles {
        handle.await.expect("join");
    }

    let org = OrgName::new("seven30").unwrap();
    let linked = audit::link_org_on(&mut admin, &org).await.expect("link");
    assert_eq!(linked, n);
    let report = audit::verify_org(&mut admin, &org).await.expect("verify");
    assert_eq!(
        report,
        audit::ChainReport {
            records: n as u64,
            unlinked: 0,
            broken: None,
        }
    );
}

#[tokio::test]
async fn rollback_leaves_no_row_and_no_seq_gap() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();

    let first = audit::append(&mut conn, &record("seven30", "first"))
        .await
        .expect("first");

    let mut tx = conn.begin().await.expect("begin");
    audit::append_in(&mut tx, &record("seven30", "rolled-back-1"))
        .await
        .expect("append in rolled-back tx");
    audit::append_in(&mut tx, &record("seven30", "rolled-back-2"))
        .await
        .expect("append in rolled-back tx");
    tx.rollback().await.expect("rollback");

    let third = audit::append(&mut conn, &record("seven30", "third"))
        .await
        .expect("third");
    assert!(
        third.id > first.id + 1,
        "rolled-back inserts consumed bigserial ids"
    );

    audit::link_org_on(&mut conn, &org).await.expect("link");

    let rows = linked_day(&mut conn, &org, Utc::now().date_naive()).await;
    assert_eq!(rows.len(), 2, "rolled-back rows left nothing behind");
    assert_eq!(rows[0].id, first.id);
    assert_eq!(rows[0].seq, Some(1));
    assert_eq!(rows[1].id, third.id);
    assert_eq!(rows[1].seq, Some(2), "no gap in seq despite gap in id");

    let report = audit::verify_org(&mut conn, &org).await.expect("verify");
    assert_eq!(
        report,
        audit::ChainReport {
            records: 2,
            unlinked: 0,
            broken: None,
        }
    );
}

/// Row A acquires a smaller `id` inside an open transaction, row B commits
/// first and gets linked (`seq = 1`), then row A commits late and gets linked
/// in a later batch (`seq = 2`). Chain order is `seq`, not `id`, and verifies.
#[tokio::test]
async fn late_commit_smaller_id_links_with_higher_seq() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn_a = PgConnection::connect(&owner_url).await.expect("connect a");
    let mut conn_b = PgConnection::connect(&owner_url).await.expect("connect b");
    let mut linker = PgConnection::connect(&owner_url)
        .await
        .expect("connect linker");
    let org = OrgName::new("seven30").unwrap();

    // Transaction A inserts row A (smaller id) and stays open.
    let mut tx_a = conn_a.begin().await.expect("begin a");
    let row_a = audit::append_in(&mut tx_a, &record("seven30", "late-a"))
        .await
        .expect("insert a");

    // Transaction B inserts row B (larger id) and commits immediately.
    let mut tx_b = conn_b.begin().await.expect("begin b");
    let row_b = audit::append_in(&mut tx_b, &record("seven30", "early-b"))
        .await
        .expect("insert b");
    tx_b.commit().await.expect("commit b");
    assert!(row_a.id < row_b.id, "row A must have smaller id than row B");

    // Linker runs while tx A is still uncommitted: links row B as seq 1.
    let linked_1 = audit::link_org_on(&mut linker, &org)
        .await
        .expect("link batch 1");
    assert_eq!(linked_1, 1);

    // Now tx A commits late.
    tx_a.commit().await.expect("commit a");

    // Before the second link pass, verify_org reports 1 linked + 1 unlinked, ok!
    let mid = audit::verify_org(&mut linker, &org)
        .await
        .expect("verify mid");
    assert_eq!(
        mid,
        audit::ChainReport {
            records: 1,
            unlinked: 1,
            broken: None,
        }
    );

    // Linker runs again and links row A as seq 2.
    let linked_2 = audit::link_org_on(&mut linker, &org)
        .await
        .expect("link batch 2");
    assert_eq!(linked_2, 1);

    let rows = linked_day(&mut linker, &org, Utc::now().date_naive()).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].id, row_b.id);
    assert_eq!(rows[0].seq, Some(1));
    assert_eq!(rows[1].id, row_a.id);
    assert_eq!(rows[1].seq, Some(2));
    assert_eq!(rows[1].prev_hash, rows[0].hash);

    let report = audit::verify_org(&mut linker, &org)
        .await
        .expect("verify final");
    assert_eq!(
        report,
        audit::ChainReport {
            records: 2,
            unlinked: 0,
            broken: None,
        }
    );
}

/// Two racing linkers (both leader-elected `AuditLinker` replicas and direct
/// concurrent `link_org_batch` callers simulating a lock-handoff window)
/// cannot fork the chain.
#[tokio::test]
async fn racing_linkers_across_replicas_cannot_fork_chain() {
    let (_db, owner_url) = fresh_database().await;
    let org = OrgName::new("seven30").unwrap();

    // Part A: direct concurrent `link_org_batch` calls across 8 connections
    // racing while 40 rows are inserted concurrently (no leader lock gating).
    let url = Arc::new(owner_url.clone());
    let mut writers = Vec::new();
    for i in 0..40 {
        let url = Arc::clone(&url);
        writers.push(tokio::spawn(async move {
            let mut conn = PgConnection::connect(url.as_str()).await.expect("connect");
            audit::append(&mut conn, &record("seven30", &format!("race-direct-{i}")))
                .await
                .expect("append");
        }));
    }
    let mut linkers = Vec::new();
    for _ in 0..8 {
        let url = Arc::clone(&url);
        let org = org.clone();
        linkers.push(tokio::spawn(async move {
            let mut conn = PgConnection::connect(url.as_str()).await.expect("connect");
            for _ in 0..6 {
                let mut tx = conn.begin().await.expect("begin");
                audit::link_org_batch(&mut tx, &org, 5)
                    .await
                    .expect("link_org_batch must serialize, never error or fork");
                tx.commit().await.expect("commit");
            }
        }));
    }
    for h in writers {
        h.await.expect("writer");
    }
    for h in linkers {
        h.await.expect("linker");
    }

    // Part B: two full leader-elected `AuditLinker` replicas running side by side.
    let store_a = connect_store(&owner_url).await;
    let store_b = connect_store(&owner_url).await;
    let shutdown = CancellationToken::new();
    let replica_a = tokio::spawn(
        AuditLinker::new(store_a.share())
            .with_backstop(Duration::from_millis(50))
            .run(shutdown.clone()),
    );
    let replica_b = tokio::spawn(
        AuditLinker::new(store_b.share())
            .with_backstop(Duration::from_millis(50))
            .run(shutdown.clone()),
    );

    for i in 0..20 {
        store_a
            .append_audit(&record("seven30", &format!("race-replica-{i}")))
            .await
            .expect("append via store_a");
    }

    // Wait for all 60 rows (40 + 20) to be linked.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut conn = store_a.engine_conn().await.expect("conn");
        let report = audit::verify_org(&mut conn, &org).await.expect("verify");
        assert_eq!(report.broken, None, "chain must never break");
        if report.records == 60 && report.unlinked == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for replicas to link all 60 rows: {report:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    shutdown.cancel();
    replica_a.await.expect("replica a");
    replica_b.await.expect("replica b");
    store_a.close().await;
    store_b.close().await;
}

/// With a 60 s backstop, `AuditLinker` still links newly committed rows in
/// well under a second via the transactional `w:audit` wake trigger.
#[tokio::test]
async fn linker_wakes_promptly_on_insert_without_waiting_for_backstop() {
    let (_db, owner_url) = fresh_database().await;
    let store = connect_store(&owner_url).await;
    let org = OrgName::new("seven30").unwrap();

    let shutdown = CancellationToken::new();
    let linker = tokio::spawn(
        AuditLinker::new(store.share())
            .with_backstop(Duration::from_secs(60))
            .run(shutdown.clone()),
    );

    // Wait until the wake listener is attached and the linker holds its lock.
    daimyo_store::log_wake::listener_attached_for(&store).await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let started = Instant::now();
    store
        .append_audit(&record("seven30", "wake-prompt"))
        .await
        .expect("append");

    let deadline = started + Duration::from_secs(1);
    loop {
        let mut conn = store.engine_conn().await.expect("conn");
        let report = audit::verify_org(&mut conn, &org).await.expect("verify");
        if report.records == 1 && report.unlinked == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "row was not linked within 1s via wake: {report:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    shutdown.cancel();
    linker.await.expect("linker");
    store.close().await;
}

#[tokio::test]
async fn verify_org_reports_unlinked_tail_without_failing() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();

    for i in 0..2 {
        audit::append(&mut conn, &record("seven30", &format!("linked-{i}")))
            .await
            .expect("append");
    }
    audit::link_org_on(&mut conn, &org).await.expect("link");

    for i in 0..3 {
        audit::append(&mut conn, &record("seven30", &format!("tail-{i}")))
            .await
            .expect("append tail");
    }

    let report = audit::verify_org(&mut conn, &org).await.expect("verify");
    assert_eq!(
        report,
        audit::ChainReport {
            records: 2,
            unlinked: 3,
            broken: None,
        }
    );

    // `list_day` returns linked rows in seq order followed by unlinked tail,
    // and `verify` tolerates the trailing unlinked tail.
    let rows = audit::list_day(&mut conn, &org, Utc::now().date_naive())
        .await
        .expect("list_day");
    assert_eq!(rows.len(), 5);
    assert!(rows[..2].iter().all(audit::AuditRow::is_linked));
    assert!(rows[2..].iter().all(|r| !r.is_linked()));
    audit::verify(&rows).expect("verify tolerates trailing unlinked tail");
}

#[tokio::test]
async fn claim_export_blocks_on_unlinked_row_but_ignores_next_day_unlinked() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();
    let day = NaiveDate::from_ymd_opt(2026, 12, 10).unwrap();
    let next_day = NaiveDate::from_ymd_opt(2026, 12, 11).unwrap();

    // Insert an unlinked row on `day`.
    sqlx::query(
        "INSERT INTO audit (org_id, ts, principal, action, resource, decision, prev_hash, hash, chain_version) \
         VALUES ($1, $2, 'user:a', 'task::read', 'tasks/1', 'allow', '', '', 2)",
    )
    .bind(org.as_str())
    .bind(day.and_hms_opt(12, 0, 0).unwrap().and_utc())
    .execute(&mut conn)
    .await
    .expect("insert day row");

    let mut tx = conn.begin().await.expect("begin");
    let claim = audit::claim_export(&mut tx, &org, day)
        .await
        .expect("claim");
    assert_eq!(claim, ExportClaim::UnlinkedPending(1));
    tx.rollback().await.expect("rollback");

    // Link `day`'s row, then insert an unlinked row on `next_day`.
    audit::link_org_on(&mut conn, &org).await.expect("link");
    sqlx::query(
        "INSERT INTO audit (org_id, ts, principal, action, resource, decision, prev_hash, hash, chain_version) \
         VALUES ($1, $2, 'user:a', 'task::read', 'tasks/2', 'allow', '', '', 2)",
    )
    .bind(org.as_str())
    .bind(next_day.and_hms_opt(0, 1, 0).unwrap().and_utc())
    .execute(&mut conn)
    .await
    .expect("insert next_day row");

    // `day` can now be claimed even though `next_day` has an unlinked row.
    let mut tx = conn.begin().await.expect("begin");
    let claim = audit::claim_export(&mut tx, &org, day)
        .await
        .expect("claim day");
    assert_eq!(claim, ExportClaim::Claimed { recorded: None });
    audit::record_export(&mut tx, &org, day, 1)
        .await
        .expect("record export");
    tx.commit().await.expect("commit");

    // `next_day` is still blocked by its unlinked row.
    let mut tx = conn.begin().await.expect("begin");
    let claim = audit::claim_export(&mut tx, &org, next_day)
        .await
        .expect("claim next_day");
    assert_eq!(claim, ExportClaim::UnlinkedPending(1));
    tx.rollback().await.expect("rollback");
}

/// Regression for B1 (rolling deploy and Helm rollback):
/// - New replicas write `seq IS NULL` with `prev_hash = ''` and `hash = ''`
///   (`NOT NULL`), so old replicas running `origin/main`'s non-null `hash!`
///   head query never fail with `UnexpectedNullError` during a rolling deploy
///   or after rolling back to an old release without a linker.
/// - When the linker runs (during rolling deploy or after re-deploying), both
///   new-replica unlinked rows and old-replica `seq IS NULL` rows are linked
///   into one unbroken chain without duplicating outbox events for old rows.
#[tokio::test]
async fn old_replica_append_and_rollback_succeed_alongside_unlinked_rows() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    publish_audit(&mut conn).await;
    let org = OrgName::new("seven30").unwrap();

    // 1. Seed one linked row so the org has a real chain head.
    audit::append(&mut conn, &record("seven30", "pre-rollout"))
        .await
        .expect("append pre-rollout");
    audit::link_org_on(&mut conn, &org).await.expect("link 1");

    // 2. New replica appends an unlinked row (`seq IS NULL`, `hash = ''`).
    audit::append(&mut conn, &record("seven30", "new-replica-unlinked"))
        .await
        .expect("append unlinked");

    // 3. Old replica (`origin/main` `append_locked`) runs its exact non-null
    //    head query while the newest row by `id` is still unlinked, then
    //    inserts an old-style row (simulating rolling deploy or Helm rollback).
    for idx in 0..2 {
        let old_head: Option<String> = sqlx::query_scalar(
            r#"
            SELECT hash FROM (
                SELECT org_id, hash FROM audit
                WHERE (org_id, id) <= ($1, 9223372036854775807)
                ORDER BY org_id DESC, id DESC
                LIMIT 1
            ) AS newest
            WHERE org_id = $1
            "#,
        )
        .bind(org.as_str())
        .fetch_optional(&mut conn)
        .await
        .expect("old replica non-null head read must not fail with UnexpectedNullError");

        let prev = old_head.unwrap_or_else(|| audit::GENESIS_PREV_HASH.to_owned());
        if idx == 0 {
            assert_eq!(
                prev, "",
                "unlinked newest row returns empty string, not NULL"
            );
        } else {
            assert_ne!(
                prev, "",
                "second old-replica append reads the first old-replica hash"
            );
        }

        let old_hash = format!("{:064x}", idx + 1);
        sqlx::query(
            "INSERT INTO audit (org_id, ts, principal, action, resource, decision, \
                                policy_ids, detail, prev_hash, hash, chain_version) \
             VALUES ($1, now(), 'user:old', $2, 'tasks/old', 'allow', ARRAY['baseline'], \
                     '{}'::jsonb, $3, $4, 2)",
        )
        .bind(org.as_str())
        .bind(format!("old-replica-{idx}"))
        .bind(&prev)
        .bind(&old_hash)
        .execute(&mut conn)
        .await
        .expect("old replica insert succeeds");
    }

    // Old-style non-null read of prev_hash/hash also never encounters NULL.
    let non_null_rows: Vec<(String, String)> =
        sqlx::query_as("SELECT prev_hash, hash FROM audit WHERE org_id = $1 ORDER BY id")
            .bind(org.as_str())
            .fetch_all(&mut conn)
            .await
            .expect("all prev_hash/hash values remain NOT NULL");
    assert_eq!(non_null_rows.len(), 4);

    let outbox_before: i64 = sqlx::query_scalar("SELECT count(*) FROM outbox")
        .fetch_one(&mut conn)
        .await
        .expect("outbox before");
    assert_eq!(outbox_before, 1, "only pre-rollout row was linked so far");

    // 4. Linker catches up: links the new-replica row AND both old-replica rows
    //    onto the true chain head, emitting outbox only for the new-replica row.
    let linked = audit::link_org_on(&mut conn, &org)
        .await
        .expect("link mixed rows");
    assert_eq!(linked, 3);

    let report = audit::verify_org(&mut conn, &org).await.expect("verify");
    assert_eq!(
        report,
        audit::ChainReport {
            records: 4,
            unlinked: 0,
            broken: None,
        }
    );

    let outbox_after: i64 = sqlx::query_scalar("SELECT count(*) FROM outbox")
        .fetch_one(&mut conn)
        .await
        .expect("outbox after");
    assert_eq!(
        outbox_after, 2,
        "linker emits outbox for new-replica row without duplicating old-replica outbox rows"
    );
}

/// Regression for B2: migration `0098_audit_backfill_seq.sql` backfills in
/// committed 10,000-row batches (`-- no-transaction`), resumes cleanly if
/// interrupted mid-org, and `0101` validates `audit_linked_hashes_chk`.
#[tokio::test]
async fn migration_0098_backfill_is_batched_and_resumable() {
    let admin_url = base_url();
    let db_name = format!(
        "daimyo_test_b2_{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    );
    let mut admin = PgConnection::connect(&admin_url).await.expect("admin");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {db_name}")))
        .execute(&mut admin)
        .await
        .expect("create empty db");
    let db_url = url_for(&admin_url, "daimyo", &db_name);

    let test_result = async {
        // Apply migrations 0001..=0097 (schema added, backfill not yet run).
        let mut pre_migrator = sqlx::migrate::Migrator::new(std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/migrations"
        )))
        .await
        .expect("load migrations");
        pre_migrator.migrations = pre_migrator
            .migrations
            .iter()
            .filter(|m| m.version <= 97)
            .cloned()
            .collect::<Vec<_>>()
            .into();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&db_url)
            .await
            .expect("connect pool");
        pre_migrator.run(&pool).await.expect("run 0001..=0097");
        pool.close().await;

        let mut conn = PgConnection::connect(&db_url).await.expect("connect db");
        // Seed 23,000 rows across 2 orgs (> 2 batches of 10,000 for alpha).
        sqlx::query(
            r#"
            INSERT INTO audit (org_id, ts, principal, action, resource, decision,
                               detail, prev_hash, hash, chain_version)
            SELECT
                CASE WHEN g <= 21000 THEN 'alpha' ELSE 'beta' END,
                now() - ((23000 - g) * interval '1 second'),
                'user:seed',
                'task::read',
                'tasks/' || g,
                'allow',
                '{}'::jsonb,
                repeat('0', 64),
                lpad(to_hex(g), 64, '0'),
                2
            FROM generate_series(1, 23000) AS g
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("seed 23000 rows");

        // Simulate an interrupted first attempt of 0098: first 10,000 rows of
        // `alpha` were committed before interruption.
        sqlx::query(
            r#"
            WITH first_batch AS (
                SELECT id, row_number() OVER (ORDER BY id) AS new_seq
                FROM audit
                WHERE org_id = 'alpha'
                ORDER BY id
                LIMIT 10000
            )
            UPDATE audit a
            SET seq = b.new_seq
            FROM first_batch b
            WHERE a.id = b.id
            "#,
        )
        .execute(&mut conn)
        .await
        .expect("simulate partial batch");
        conn.close().await.expect("close before migrate");

        // Run remaining migrations (0098 batched backfill, 0099-0100 indexes, 0101 validate).
        Store::migrate(&db_url).await.expect("Store::migrate");

        let mut conn = PgConnection::connect(&db_url).await.expect("reconnect");
        for (org, expected) in [("alpha", 21000_i64), ("beta", 2000_i64)] {
            let (count, min_seq, max_seq, distinct_seq, out_of_order): (
                i64,
                Option<i64>,
                Option<i64>,
                i64,
                i64,
            ) = sqlx::query_as(
                r#"
                WITH ordered AS (
                    SELECT id, seq, lag(id) OVER (ORDER BY seq) AS prev_id
                    FROM audit
                    WHERE org_id = $1
                )
                SELECT count(*), min(seq), max(seq), count(DISTINCT seq),
                       count(*) FILTER (WHERE prev_id IS NOT NULL AND id <= prev_id)
                FROM ordered
                "#,
            )
            .bind(org)
            .fetch_one(&mut conn)
            .await
            .expect("check org");
            assert_eq!(count, expected, "{org} row count");
            assert_eq!(min_seq, Some(1), "{org} min seq");
            assert_eq!(max_seq, Some(expected), "{org} max seq");
            assert_eq!(distinct_seq, expected, "{org} contiguous distinct seq");
            assert_eq!(out_of_order, 0, "{org} seq matches id order");
        }

        let validated: bool = sqlx::query_scalar(
            "SELECT convalidated FROM pg_constraint WHERE conname = 'audit_linked_hashes_chk'",
        )
        .fetch_one(&mut conn)
        .await
        .expect("check constraint");
        assert!(validated, "0101 must validate audit_linked_hashes_chk");
        conn.close().await.expect("close");
    }
    .await;

    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {db_name} WITH (FORCE)"
    )))
    .execute(&mut admin)
    .await;
    test_result
}

/// Pre-0097 migration test: runs only migrations 0001..=0096 on a fresh
/// database, populates both a v1-legacy org and a v2 org, captures the exact
/// pre-migration JSONL export bytes for the v2 org, then runs `Store::migrate`
/// (applying 0097..=0100 + `rehash_legacy`) and asserts:
/// - Both v1-rehashed and v2 chains verify with `broken: None, unlinked: 0`.
/// - Pre-existing v2 hashes are unchanged and get contiguous `seq`.
/// - Re-exporting the already-exported day is byte-identical.
#[tokio::test]
async fn migration_preserves_v1_rehashed_and_v2_chains_and_byte_identical_export() {
    let admin_url = base_url();
    let db_name = format!(
        "daimyo_test_mig_{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    );
    let mut admin = PgConnection::connect(&admin_url).await.expect("admin");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {db_name}")))
        .execute(&mut admin)
        .await
        .expect("create empty db");
    let db_url = url_for(&admin_url, "daimyo", &db_name);

    let test_result = async {
        // Apply ONLY migrations <= 0096 using sqlx's Migrator.
        let mut pre_migrator = sqlx::migrate::Migrator::new(std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/migrations"
        )))
        .await
        .expect("load migrations");
        pre_migrator.migrations = pre_migrator
            .migrations
            .iter()
            .filter(|m| m.version <= 96)
            .cloned()
            .collect::<Vec<_>>()
            .into();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&db_url)
            .await
            .expect("connect pool");
        pre_migrator.run(&pool).await.expect("run 0001..=0096");
        pool.close().await;

        let mut conn = PgConnection::connect(&db_url).await.expect("connect db");
        let day = NaiveDate::from_ymd_opt(2026, 12, 11).unwrap();

        // Populate `v2org` with 3 canonical v2 rows in the pre-0097 schema (no `seq` column).
        #[derive(serde::Serialize)]
        struct PreMigrationAuditRow {
            id: i64,
            org: String,
            ts: chrono::DateTime<Utc>,
            principal: String,
            act: Option<serde_json::Value>,
            action: String,
            resource: String,
            decision: String,
            policy_ids: Vec<String>,
            request_id: Option<String>,
            detail: serde_json::Value,
            prev_hash: String,
            hash: String,
        }

        let mut prev_hash = audit::GENESIS_PREV_HASH.to_owned();
        let mut expected_jsonl = String::new();
        let mut expected_hashes = Vec::new();
        for idx in 0..3_i64 {
            let ts = day
                .and_hms_opt(10, idx as u32, 0)
                .unwrap()
                .and_utc()
                .round_subsecs(6);
            let detail = serde_json::json!({"n": idx, "revision": "r-1"});
            let action = format!("agent::invoke{idx}");
            let resource = format!("agents/marrow/tasks/{idx}");
            let canonical = serde_json::to_string(&serde_json::json!({
                "act": serde_json::Value::Null,
                "action": action,
                "decision": "allow",
                "detail": {"n": idx, "revision": "r-1"},
                "org": "v2org",
                "policy_ids": ["baseline"],
                "principal": "user:shdrch",
                "request_id": format!("req-{idx}"),
                "resource": resource,
                "ts": ts,
            }))
            .unwrap();
            let mut hasher = Sha256::new();
            hasher.update(prev_hash.as_bytes());
            hasher.update(canonical.as_bytes());
            let hash = hex::encode(hasher.finalize());

            let id: i64 = sqlx::query_scalar(
                "INSERT INTO audit (org_id, ts, principal, act, action, resource, decision, \
                                    policy_ids, request_id, detail, prev_hash, hash, chain_version) \
                 VALUES ('v2org', $1, 'user:shdrch', NULL, $2, $3, 'allow', ARRAY['baseline'], \
                         $4, $5, $6, $7, 2) \
                 RETURNING id",
            )
            .bind(ts)
            .bind(&action)
            .bind(&resource)
            .bind(format!("req-{idx}"))
            .bind(&detail)
            .bind(&prev_hash)
            .bind(&hash)
            .fetch_one(&mut conn)
            .await
            .expect("insert v2 row");

            let pre_row = PreMigrationAuditRow {
                id,
                org: "v2org".to_owned(),
                ts,
                principal: "user:shdrch".to_owned(),
                act: None,
                action,
                resource,
                decision: "allow".to_owned(),
                policy_ids: vec!["baseline".to_owned()],
                request_id: Some(format!("req-{idx}")),
                detail: sqlx::query_scalar("SELECT detail FROM audit WHERE id = $1")
                    .bind(id)
                    .fetch_one(&mut conn)
                    .await
                    .expect("read back jsonb"),
                prev_hash: prev_hash.clone(),
                hash: hash.clone(),
            };
            expected_jsonl.push_str(&serde_json::to_string(&pre_row).unwrap());
            expected_jsonl.push('\n');
            expected_hashes.push((id, prev_hash.clone(), hash.clone()));
            prev_hash = hash;
        }

        // Populate `v1org` with legacy chain_version = 1 rows (to be rehashed by `Store::migrate`).
        for idx in 0..3_i64 {
            let ts = day
                .and_hms_opt(11, idx as u32, 0)
                .unwrap()
                .and_utc()
                .round_subsecs(6);
            sqlx::query(
                "INSERT INTO audit (org_id, ts, principal, action, resource, decision, detail, \
                                    prev_hash, hash, chain_version) \
                 VALUES ('v1org', $1, 'user:shdrch', 'agent::invoke', 'agents/marrow', 'allow', \
                         jsonb_build_object('revision', 'r-1', 'run', $2::text), 'legacy', 'legacy', 1)",
            )
            .bind(ts)
            .bind(format!("run-{idx}"))
            .execute(&mut conn)
            .await
            .expect("insert v1 row");
        }
        conn.close().await.expect("close before migrate");

        // Run full `Store::migrate` (applies 0097..=0100 + `rehash_legacy`).
        Store::migrate(&db_url).await.expect("Store::migrate");

        let mut conn = PgConnection::connect(&db_url).await.expect("reconnect");
        let v2org = OrgName::new("v2org").unwrap();
        let v1org = OrgName::new("v1org").unwrap();

        let v2_report = audit::verify_org(&mut conn, &v2org)
            .await
            .expect("verify v2org");
        assert_eq!(
            v2_report,
            audit::ChainReport {
                records: 3,
                unlinked: 0,
                broken: None,
            }
        );

        let v1_report = audit::verify_org(&mut conn, &v1org)
            .await
            .expect("verify v1org");
        assert_eq!(
            v1_report,
            audit::ChainReport {
                records: 3,
                unlinked: 0,
                broken: None,
            }
        );

        // Verify v2 hashes are completely unchanged and export JSONL is byte-identical.
        let rows = linked_day(&mut conn, &v2org, day).await;
        assert_eq!(rows.len(), 3);
        let mut actual_jsonl = String::new();
        for (idx, (row, (exp_id, exp_prev, exp_hash))) in
            rows.iter().zip(expected_hashes.iter()).enumerate()
        {
            assert_eq!(row.id, *exp_id);
            assert_eq!(row.seq, Some((idx + 1) as i64));
            assert_eq!(row.prev_hash.as_deref(), Some(exp_prev.as_str()));
            assert_eq!(row.hash.as_deref(), Some(exp_hash.as_str()));
            actual_jsonl.push_str(&serde_json::to_string(row).unwrap());
            actual_jsonl.push('\n');
        }
        assert_eq!(
            actual_jsonl.as_bytes(),
            expected_jsonl.as_bytes(),
            "export output for already-exported days must be byte-identical"
        );

        // Appending a new row after migration extends the existing chain cleanly.
        audit::append(&mut conn, &record("v2org", "post-migration"))
            .await
            .expect("append post-migration");
        let linked = audit::link_org_on(&mut conn, &v2org).await.expect("link");
        assert_eq!(linked, 1);
        let after = audit::verify_org(&mut conn, &v2org)
            .await
            .expect("verify after");
        assert_eq!(
            after,
            audit::ChainReport {
                records: 4,
                unlinked: 0,
                broken: None,
            }
        );
        conn.close().await.expect("close");
    }
    .await;

    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {db_name} WITH (FORCE)"
    )))
    .execute(&mut admin)
    .await;
    test_result
}

#[tokio::test]
async fn verify_detects_a_modified_row() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();

    audit::append(&mut conn, &record("seven30", "agent::invoke"))
        .await
        .expect("append");
    let second = audit::append(&mut conn, &record("seven30", "task::cancel"))
        .await
        .expect("append");
    audit::append(&mut conn, &record("seven30", "artifact::write"))
        .await
        .expect("append");
    audit::link_org_on(&mut conn, &org).await.expect("link");

    tamper(
        &mut conn,
        "UPDATE audit SET detail = '{\"note\": \"tampered\"}'::jsonb WHERE id = $1",
        second.id,
    )
    .await;

    let rows = audit::list_day(&mut conn, &org, Utc::now().date_naive())
        .await
        .expect("list day");
    let broken = audit::verify(&rows).expect_err("tampering must break the chain");
    match broken {
        audit::ChainBreak::Broken { index, id, reason } => {
            assert_eq!(index, 1, "the second record is the first that breaks");
            assert_eq!(id, second.id);
            assert_eq!(reason, "hash does not match the record");
        }
    }
}

#[tokio::test]
async fn append_joins_the_callers_transaction() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");

    let mut tx = conn.begin().await.expect("begin");
    audit::append(&mut tx, &record("seven30", "agent::invoke"))
        .await
        .expect("append");
    audit::append(&mut tx, &record("seven30", "task::cancel"))
        .await
        .expect("append");
    // Rolled back with the caller's transaction: nothing survives.
    tx.rollback().await.expect("rollback");

    let rows = audit::list_day(
        &mut conn,
        &OrgName::new("seven30").unwrap(),
        Utc::now().date_naive(),
    )
    .await
    .expect("list day");
    assert!(rows.is_empty(), "a rolled-back append leaves no row");
}

#[tokio::test]
async fn month_total_sums_by_scope() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();
    let marrow = ProjectName::new("marrow").unwrap();
    let siege = ProjectName::new("siege").unwrap();
    let month = NaiveDate::from_ymd_opt(2026, 10, 1).unwrap();

    for (project, agent, task, usd) in [
        (&marrow, "marrow", "task-1", "1.500000"),
        (&marrow, "marrow", "task-2", "2.250000"),
        (&siege, "siege", "task-3", "4.000000"),
    ] {
        ledger::record(
            &mut conn,
            &LedgerRow {
                org: org.clone(),
                project: project.clone(),
                agent: agent.to_owned(),
                task_id: task.to_owned(),
                month,
                usd: Decimal::from_str_exact(usd).unwrap(),
                provisional: task == "task-1",
            },
        )
        .await
        .expect("record");
    }
    ledger::record(
        &mut conn,
        &LedgerRow {
            org: org.clone(),
            project: marrow.clone(),
            agent: "marrow".to_owned(),
            task_id: "task-1".to_owned(),
            month,
            usd: Decimal::from_str_exact("1.750000").unwrap(),
            provisional: true,
        },
    )
    .await
    .expect("upsert");
    ledger::record(
        &mut conn,
        &LedgerRow {
            org: org.clone(),
            project: siege.clone(),
            agent: "siege".to_owned(),
            task_id: "task-3".to_owned(),
            month,
            usd: Decimal::from_str_exact("9.000000").unwrap(),
            provisional: true,
        },
    )
    .await
    .expect("upsert");

    let org_total = ledger::month_total(&mut conn, &org, None, month)
        .await
        .expect("org total");
    assert_eq!(org_total, Decimal::from_str_exact("8.000000").unwrap());

    let project_total = ledger::month_total(&mut conn, &org, Some(&marrow), month)
        .await
        .expect("project total");
    assert_eq!(project_total, Decimal::from_str_exact("4.000000").unwrap());

    let other = NaiveDate::from_ymd_opt(2026, 9, 1).unwrap();
    assert_eq!(
        ledger::month_total(&mut conn, &org, None, other)
            .await
            .expect("other month"),
        Decimal::ZERO
    );

    let pending = ledger::provisional(&mut conn, Utc::now() + chrono::Duration::seconds(5))
        .await
        .expect("provisional");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].row.task_id, "task-1");
    assert!(pending[0].row.provisional);
    let database_now: chrono::DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut conn)
        .await
        .expect("database time");
    assert!(pending[0].recorded_at <= database_now);

    let none = ledger::provisional(
        &mut conn,
        Utc.with_ymd_and_hms(2020, 1, 1, 0, 0, 0).unwrap(),
    )
    .await
    .expect("provisional");
    assert!(none.is_empty(), "nothing was recorded before 2020");
}

#[tokio::test]
async fn verify_from_anchors_a_segment_on_the_previous_record() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();
    let day = Utc::now().date_naive();

    audit::append(&mut conn, &record("seven30", "agent::invoke"))
        .await
        .expect("append");
    audit::append(&mut conn, &record("seven30", "task::cancel"))
        .await
        .expect("append");
    audit::append(&mut conn, &record("seven30", "artifact::write"))
        .await
        .expect("append");
    audit::link_org_on(&mut conn, &org).await.expect("link");

    let rows = audit::list_day(&mut conn, &org, day)
        .await
        .expect("list day");
    assert_eq!(rows.len(), 3);
    audit::verify(&rows).expect("the day verifies from genesis");
    audit::verify_from(&rows[1..], rows[0].hash.as_deref().unwrap()).expect("the tail verifies");
    audit::verify_from(&rows[2..], rows[1].hash.as_deref().unwrap())
        .expect("the last record verifies");

    let anchor = audit::last_hash_before(
        &mut conn,
        &org,
        day.and_hms_opt(0, 0, 0).expect("midnight").and_utc(),
    )
    .await
    .expect("anchor");
    assert_eq!(anchor, None, "no record precedes the first of the day");
    audit::verify_from(&rows, audit::GENESIS_PREV_HASH).expect("the day verifies on genesis");

    let broken = audit::verify_from(&rows[1..], rows[2].hash.as_deref().unwrap())
        .expect_err("the tail does not follow the last record");
    assert!(matches!(broken, audit::ChainBreak::Broken { index: 0, .. }));
}

#[tokio::test]
async fn rls_confines_audit_and_ledger_to_the_org() {
    let (_db, owner_url) = fresh_database().await;
    let mut owner = PgConnection::connect(&owner_url).await.expect("connect");
    audit::append(&mut owner, &record("seven30", "agent::invoke"))
        .await
        .expect("append");
    ledger::record(
        &mut owner,
        &LedgerRow {
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: "marrow".to_owned(),
            task_id: "task-1".to_owned(),
            month: NaiveDate::from_ymd_opt(2026, 10, 1).unwrap(),
            usd: Decimal::ONE,
            provisional: false,
        },
    )
    .await
    .expect("record");

    let database = owner_url.rsplit('/').next().unwrap();
    let mut api = PgConnection::connect(&url_for(&base_url(), "daimyo_api", database))
        .await
        .expect("connect as api");
    let mut tx = api.begin().await.expect("begin");
    sqlx::query("SET LOCAL app.org_id = 'attaining'")
        .execute(&mut *tx)
        .await
        .expect("set org");
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM audit")
        .fetch_one(&mut *tx)
        .await
        .expect("count audit");
    let ledger: i64 = sqlx::query_scalar("SELECT count(*) FROM ledger")
        .fetch_one(&mut *tx)
        .await
        .expect("count ledger");
    assert_eq!((audits, ledger), (0, 0), "another org sees nothing");
}

/// Runs `statement` (binding `id`) as the owner with the append-only trigger
/// disabled for its transaction: the only way to rewrite an audit row.
async fn tamper(conn: &mut PgConnection, statement: &'static str, id: i64) {
    let mut tx = conn.begin().await.expect("begin");
    sqlx::query("ALTER TABLE audit DISABLE TRIGGER audit_append_only")
        .execute(&mut *tx)
        .await
        .expect("disable trigger");
    sqlx::query(statement)
        .bind(id)
        .execute(&mut *tx)
        .await
        .expect("tamper");
    sqlx::query("ALTER TABLE audit ENABLE TRIGGER audit_append_only")
        .execute(&mut *tx)
        .await
        .expect("enable trigger");
    tx.commit().await.expect("commit");
}

/// A record whose `detail` keys are inserted in an order jsonb does not keep
/// (jsonb orders keys by length, then bytes), nested objects included.
fn record_with_detail(org: &str, index: usize) -> AuditRecord {
    let mut nested = serde_json::Map::new();
    nested.insert("zeta".to_owned(), serde_json::json!(index));
    nested.insert("alpha".to_owned(), serde_json::json!([{"y": 1, "x": 2}]));
    let mut detail = serde_json::Map::new();
    detail.insert("revision".to_owned(), serde_json::json!("r-1"));
    detail.insert(
        "run".to_owned(),
        serde_json::json!("01M4H2NGHPFQ9NEEDFEG8HJFX1"),
    );
    detail.insert("context".to_owned(), serde_json::Value::Object(nested));
    let mut act = serde_json::Map::new();
    act.insert("sub".to_owned(), serde_json::json!("user:alice"));
    act.insert("act".to_owned(), serde_json::json!({"sub": "ci:deploy"}));
    AuditRecord {
        act: Some(serde_json::Value::Object(act)),
        detail: serde_json::Value::Object(detail),
        ..record(org, "agent::invoke")
    }
}

#[tokio::test]
async fn a_chain_read_back_verifies_whatever_the_detail_key_order() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();
    for index in 0..3 {
        audit::append(&mut conn, &record_with_detail("seven30", index))
            .await
            .expect("append");
    }
    audit::link_org_on(&mut conn, &org).await.expect("link");

    let rows = audit::list_day(&mut conn, &org, Utc::now().date_naive())
        .await
        .expect("list day");
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[0]
            .detail
            .as_object()
            .unwrap()
            .keys()
            .next()
            .map(String::as_str),
        Some("run"),
        "jsonb returns detail keys in its own order"
    );
    audit::verify(&rows).expect("the stored chain verifies");
    let report = audit::verify_org(&mut conn, &org)
        .await
        .expect("verify org");
    assert_eq!(
        report,
        audit::ChainReport {
            records: 3,
            unlinked: 0,
            broken: None,
        }
    );
}

#[tokio::test]
async fn verify_org_reports_the_first_tampered_record() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();
    audit::append(&mut conn, &record_with_detail("attaining", 0))
        .await
        .expect("append other org");
    let mut ids = Vec::new();
    for index in 0..4 {
        let row = audit::append(&mut conn, &record_with_detail("seven30", index))
            .await
            .expect("append");
        ids.push(row.id);
    }
    audit::link_all_on(&mut conn).await.expect("link");
    tamper(
        &mut conn,
        "UPDATE audit SET resource = 'agents/echo/TAMPERED' WHERE id = $1",
        ids[2],
    )
    .await;

    let report = audit::verify_org(&mut conn, &org)
        .await
        .expect("verify org");
    assert_eq!(
        report,
        audit::ChainReport {
            records: 3,
            unlinked: 0,
            broken: Some(audit::ChainBreak::Broken {
                index: 2,
                id: ids[2],
                reason: "hash does not match the record",
            }),
        }
    );
    let other = audit::verify_org(&mut conn, &OrgName::new("attaining").unwrap())
        .await
        .expect("verify other org");
    assert_eq!(other.broken, None, "the other org's chain is untouched");
}

#[tokio::test]
async fn the_app_roles_cannot_update_or_delete_audit_rows() {
    let (_db, owner_url) = fresh_database().await;
    let mut owner = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();
    let row = audit::append(&mut owner, &record("seven30", "agent::invoke"))
        .await
        .expect("append");
    audit::link_org_on(&mut owner, &org).await.expect("link");
    let unlinked = audit::append(&mut owner, &record("seven30", "agent::unlinked"))
        .await
        .expect("append unlinked");
    let database = owner_url.rsplit('/').next().unwrap();

    for role in ["daimyo_api", "daimyo_engine"] {
        let mut conn = PgConnection::connect(&url_for(&base_url(), role, database))
            .await
            .expect("connect as app role");
        for statement in [
            "UPDATE audit SET resource = 'x' WHERE id = $1",
            "DELETE FROM audit WHERE id = $1",
            // Already-linked rows cannot have their hash/seq rewritten even by daimyo_engine.
            "UPDATE audit SET hash = 'forged' WHERE id = $1",
        ] {
            let mut tx = conn.begin().await.expect("begin");
            sqlx::query("SELECT set_config('app.org_id', 'seven30', true)")
                .execute(&mut *tx)
                .await
                .expect("set org");
            let error = sqlx::query(statement)
                .bind(row.id)
                .execute(&mut *tx)
                .await
                .expect_err("an app role must not rewrite the audit log");
            let code = error
                .as_database_error()
                .and_then(|db| db.code())
                .map(|code| code.into_owned());
            assert_eq!(
                code.as_deref(),
                Some("42501"),
                "{role}: {statement}: {error}"
            );
        }
        // Appends still work: the role may read and insert.
        let mut tx = conn.begin().await.expect("begin");
        sqlx::query("SELECT set_config('app.org_id', 'seven30', true)")
            .execute(&mut *tx)
            .await
            .expect("set org");
        audit::append_in(&mut tx, &record("seven30", "task::cancel"))
            .await
            .expect("the app role still appends");
        tx.commit().await.expect("commit");
    }

    // `daimyo_api` cannot link even an unlinked row.
    let mut api = PgConnection::connect(&url_for(&base_url(), "daimyo_api", database))
        .await
        .expect("connect as api");
    let mut tx = api.begin().await.expect("begin");
    sqlx::query("SELECT set_config('app.org_id', 'seven30', true)")
        .execute(&mut *tx)
        .await
        .expect("set org");
    let err = sqlx::query("UPDATE audit SET seq = 99, prev_hash = 'a', hash = 'b' WHERE id = $1")
        .bind(unlinked.id)
        .execute(&mut *tx)
        .await
        .expect_err("daimyo_api must not update linking columns");
    assert_eq!(
        err.as_database_error().and_then(|db| db.code()).as_deref(),
        Some("42501")
    );
    tx.rollback().await.expect("rollback");

    // The trigger refuses even the owner on linked rows and deletes.
    for statement in [
        "UPDATE audit SET resource = 'x' WHERE id = $1",
        "UPDATE audit SET hash = 'forged' WHERE id = $1",
        "DELETE FROM audit WHERE id = $1",
    ] {
        let error = sqlx::query(statement)
            .bind(row.id)
            .execute(&mut owner)
            .await
            .expect_err("the trigger refuses rewrites");
        assert!(error.to_string().contains("append-only"), "{error}");
    }

    audit::link_org_on(&mut owner, &org)
        .await
        .expect("link remaining");
    let report = audit::verify_org(&mut owner, &org).await.expect("verify");
    assert_eq!(
        report.broken, None,
        "refused rewrites leave the chain intact"
    );
    assert_eq!(report.unlinked, 0);
}

#[tokio::test]
async fn migrate_rehashes_rows_from_the_legacy_chain_version() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();
    let first_inserted = audit::append(&mut conn, &record_with_detail("seven30", 0))
        .await
        .expect("append");
    audit::link_org_on(&mut conn, &org)
        .await
        .expect("link first");
    let first_hash: String = sqlx::query_scalar("SELECT hash FROM audit WHERE id = $1")
        .bind(first_inserted.id)
        .fetch_one(&mut conn)
        .await
        .expect("first hash");

    // Rows as the pre-canonical code wrote them: version 1, hashed over
    // insertion-ordered JSON that no longer matches what jsonb returns.
    for index in 0..2_i64 {
        sqlx::query(
            r#"
            INSERT INTO audit (org_id, seq, principal, action, resource, decision, detail,
                               prev_hash, hash, chain_version)
            VALUES ('seven30', $1, 'user:shdrch', 'agent::invoke', 'agents/marrow', 'allow',
                    jsonb_build_object('revision', 'r-1', 'run', $2::text), 'legacy', 'legacy', 1)
            "#,
        )
        .bind(index + 2)
        .bind(format!("run-{index}"))
        .execute(&mut conn)
        .await
        .expect("legacy row");
    }
    audit::append(&mut conn, &record_with_detail("seven30", 3))
        .await
        .expect("append after legacy rows");
    audit::link_org_on(&mut conn, &org)
        .await
        .expect("link tail");

    let before = audit::verify_org(&mut conn, &org).await.expect("verify");
    assert!(before.broken.is_some(), "legacy rows do not verify");

    Store::migrate(&owner_url).await.expect("migrate again");

    let after = audit::verify_org(&mut conn, &org).await.expect("verify");
    assert_eq!(
        after,
        audit::ChainReport {
            records: 4,
            unlinked: 0,
            broken: None,
        }
    );
    let (hash, legacy): (String, i64) = sqlx::query_as(
        "SELECT (SELECT hash FROM audit WHERE id = $1), \
                (SELECT count(*) FROM audit WHERE chain_version < 2)",
    )
    .bind(first_inserted.id)
    .fetch_one(&mut conn)
    .await
    .expect("read back");
    assert_eq!(
        hash, first_hash,
        "rows before the first legacy row keep their hash"
    );
    assert_eq!(legacy, 0, "every row is on the canonical chain version");
    // The trigger is back on after the rehash.
    sqlx::query("DELETE FROM audit")
        .execute(&mut conn)
        .await
        .expect_err("the trigger is re-enabled");
}

#[tokio::test]
async fn ledger_cost_usd_and_batched_costs_usd_return_recorded_spend() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let month = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();

    assert!(ledger::costs_usd(&mut conn, &[]).await.unwrap().is_empty());
    assert_eq!(
        ledger::cost_usd(&mut conn, "task-missing").await.unwrap(),
        None
    );

    let row_a = LedgerRow {
        org: OrgName::new("seven30").unwrap(),
        project: ProjectName::new("marrow").unwrap(),
        agent: "marrow".to_owned(),
        task_id: "01J0000000000000000000000A".to_owned(),
        month,
        usd: Decimal::new(123456, 6),
        provisional: false,
    };
    let row_b = LedgerRow {
        task_id: "01J0000000000000000000000B".to_owned(),
        usd: Decimal::new(5000, 6),
        provisional: true,
        ..row_a.clone()
    };
    ledger::record(&mut conn, &row_a).await.unwrap();
    ledger::record(&mut conn, &row_b).await.unwrap();

    assert_eq!(
        ledger::cost_usd(&mut conn, &row_a.task_id).await.unwrap(),
        Some(0.123456)
    );
    assert_eq!(
        ledger::cost_usd(&mut conn, &row_b.task_id).await.unwrap(),
        Some(0.005)
    );

    let batch = ledger::costs_usd(
        &mut conn,
        &[
            row_a.task_id.clone(),
            "01J0000000000000000000000C".to_owned(),
            row_b.task_id.clone(),
        ],
    )
    .await
    .unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch.get(&row_a.task_id).copied(), Some(0.123456));
    assert_eq!(batch.get(&row_b.task_id).copied(), Some(0.005));
    assert!(!batch.contains_key("01J0000000000000000000000C"));
}
