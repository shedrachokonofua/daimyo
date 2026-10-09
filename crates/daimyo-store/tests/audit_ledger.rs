//! Audit chain and ledger tests (M2 Task C).
//!
//! Needs the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-store`.

use std::sync::Arc;

use chrono::{NaiveDate, TimeZone, Utc};
use rust_decimal::Decimal;
use sqlx::Connection;
use sqlx::postgres::PgConnection;

use daimyo_types::events::AUDIT_V1;
use daimyo_types::ids::{OrgName, ProjectName};

use daimyo_store::Store;
use daimyo_store::audit::{self, AuditRecord, Decision};
use daimyo_store::ledger::{self, LedgerRow};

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

/// Creates an empty, migrated database and returns its owner URL.
async fn fresh_database() -> String {
    let base = base_url();
    let name = format!(
        "daimyo_test_{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    );
    let mut conn = PgConnection::connect(&base).await.expect("connect");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&mut conn)
        .await
        .expect("create database");
    conn.close().await.expect("close");
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let tail = rest.split_once('@').expect("url with credentials").1;
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    let owner_url = format!("{scheme}://daimyo:daimyo@{hostport}/{name}");
    Store::migrate(&owner_url).await.expect("migrate");
    owner_url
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

#[tokio::test]
async fn chain_links_across_appends() {
    let owner_url = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();

    let first = audit::append(&mut conn, &record("seven30", "agent::invoke"))
        .await
        .expect("first append");
    let second = audit::append(&mut conn, &record("seven30", "task::cancel"))
        .await
        .expect("second append");

    assert_eq!(first.prev_hash, audit::GENESIS_PREV_HASH);
    assert_eq!(second.prev_hash, first.hash);
    assert_ne!(first.hash, second.hash);

    let day = Utc::now().date_naive();
    let rows = audit::list_day(&mut conn, &org, day)
        .await
        .expect("list day");
    assert_eq!(rows.len(), 2);
    audit::verify(&rows).expect("the chain verifies");

    // The append also committed an outbox row of the audit event.
    let outbox: Vec<(String, serde_json::Value)> =
        sqlx::query_as("SELECT subject, event FROM outbox ORDER BY id")
            .fetch_all(&mut conn)
            .await
            .expect("outbox");
    assert_eq!(outbox.len(), 2);
    assert_eq!(outbox[0].0, "daimyo.seven30.audit");
    assert_eq!(outbox[0].1["type"], AUDIT_V1);
    assert_eq!(outbox[1].1["sequence"], second.id);
}

#[tokio::test]
async fn concurrent_appends_produce_one_linear_chain() {
    let owner_url = fresh_database().await;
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
    let rows = audit::list_day(
        &mut conn,
        &OrgName::new("seven30").unwrap(),
        Utc::now().date_naive(),
    )
    .await
    .expect("list day");
    assert_eq!(rows.len(), 8, "every append landed");
    audit::verify(&rows).expect("concurrent appends still form one chain");

    // A second org's chain starts at the genesis hash on its own.
    audit::append(&mut conn, &record("attaining", "agent::invoke"))
        .await
        .expect("other org");
    let other = audit::list_day(
        &mut conn,
        &OrgName::new("attaining").unwrap(),
        Utc::now().date_naive(),
    )
    .await
    .expect("list other org");
    assert_eq!(other[0].prev_hash, audit::GENESIS_PREV_HASH);
}

#[tokio::test]
async fn verify_detects_a_modified_row() {
    let owner_url = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");

    audit::append(&mut conn, &record("seven30", "agent::invoke"))
        .await
        .expect("append");
    let second = audit::append(&mut conn, &record("seven30", "task::cancel"))
        .await
        .expect("append");
    audit::append(&mut conn, &record("seven30", "artifact::write"))
        .await
        .expect("append");

    sqlx::query("UPDATE audit SET detail = '{\"note\": \"tampered\"}'::jsonb WHERE id = $1")
        .bind(second.id)
        .execute(&mut conn)
        .await
        .expect("tamper");

    let rows = audit::list_day(
        &mut conn,
        &OrgName::new("seven30").unwrap(),
        Utc::now().date_naive(),
    )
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
    let owner_url = fresh_database().await;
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
    let owner_url = fresh_database().await;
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
                provisional: false,
            },
        )
        .await
        .expect("record");
    }
    // A rerun replaces the row instead of adding to it.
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

    let org_total = ledger::month_total(&mut conn, &org, None, month)
        .await
        .expect("org total");
    assert_eq!(org_total, Decimal::from_str_exact("8.000000").unwrap());

    let project_total = ledger::month_total(&mut conn, &org, Some(&marrow), month)
        .await
        .expect("project total");
    assert_eq!(project_total, Decimal::from_str_exact("4.000000").unwrap());

    // Another month does not count.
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
    assert_eq!(pending[0].task_id, "task-1");
    assert!(pending[0].provisional);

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
    let owner_url = fresh_database().await;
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

    // The whole day verifies anchored on genesis, and each suffix verifies on
    // the hash of the record just before it.
    let rows = audit::list_day(&mut conn, &org, day)
        .await
        .expect("list day");
    assert_eq!(rows.len(), 3);
    audit::verify(&rows).expect("the day verifies from genesis");
    audit::verify_from(&rows[1..], &rows[0].hash).expect("the tail verifies");
    audit::verify_from(&rows[2..], &rows[1].hash).expect("the last record verifies");

    // Nothing was written before the day started, so its anchor is genesis.
    let anchor = audit::last_hash_before(
        &mut conn,
        &org,
        day.and_hms_opt(0, 0, 0).expect("midnight").and_utc(),
    )
    .await
    .expect("anchor");
    assert_eq!(anchor, None, "no record precedes the first of the day");
    audit::verify_from(&rows, audit::GENESIS_PREV_HASH).expect("the day verifies on genesis");

    // A later anchor rejects the records that precede it.
    let broken = audit::verify_from(&rows[1..], &rows[2].hash)
        .expect_err("the tail does not follow the last record");
    assert!(matches!(broken, audit::ChainBreak::Broken { index: 0, .. }));
}

#[tokio::test]
async fn rls_confines_audit_and_ledger_to_the_org() {
    let owner_url = fresh_database().await;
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
