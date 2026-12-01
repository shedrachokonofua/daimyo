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
/// Copies a migrated database and returns the guard plus its owner URL.
///
/// The guard drops the database when the test ends. The copy is already
/// migrated; tests that call `Store::migrate` again are exercising a second
/// pass, not the initial schema.
async fn fresh_database() -> (daimyo_store::TestDatabase, String) {
    let db = daimyo_store::TestDatabase::create(&base_url())
        .await
        .expect("create test database");
    let owner_url = db.url.clone();
    (db, owner_url)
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
    let (_db, owner_url) = fresh_database().await;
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
async fn an_orgs_chain_and_anchor_ignore_the_other_orgs_records() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");

    // Orgs that sort before and after the one under test already have records.
    for other in ["alpha", "omega"] {
        audit::append(&mut conn, &record(other, "agent::invoke"))
            .await
            .expect("append");
    }
    let first = audit::append(&mut conn, &record("middle", "agent::invoke"))
        .await
        .expect("first append");
    assert_eq!(
        first.prev_hash,
        audit::GENESIS_PREV_HASH,
        "an org's first record starts its own chain"
    );

    for other in ["alpha", "omega"] {
        audit::append(&mut conn, &record(other, "task::cancel"))
            .await
            .expect("append");
    }
    let second = audit::append(&mut conn, &record("middle", "task::cancel"))
        .await
        .expect("second append");
    assert_eq!(
        second.prev_hash, first.hash,
        "the next record follows the org's own newest one"
    );

    let org = OrgName::new("middle").unwrap();
    let anchor = audit::last_hash_before(&mut conn, &org, second.ts)
        .await
        .expect("anchor");
    assert_eq!(anchor.as_deref(), Some(first.hash.as_str()));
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
    let (_db, owner_url) = fresh_database().await;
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

    tamper(
        &mut conn,
        "UPDATE audit SET detail = '{\"note\": \"tampered\"}'::jsonb WHERE id = $1",
        second.id,
    )
    .await;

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
    // A rerun replaces a provisional row instead of adding to it.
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
    // A final row is never replaced: a write for it is ignored.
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
            broken: None
        }
    );
}

#[tokio::test]
async fn verify_org_reports_the_first_tampered_record() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();
    // Another org's records interleave; the index counts only seven30's.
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
    let row = audit::append(&mut owner, &record("seven30", "agent::invoke"))
        .await
        .expect("append");
    let database = owner_url.rsplit('/').next().unwrap();

    for role in ["daimyo_api", "daimyo_engine"] {
        let mut conn = PgConnection::connect(&url_for(&base_url(), role, database))
            .await
            .expect("connect as app role");
        for statement in [
            "UPDATE audit SET resource = 'x' WHERE id = $1",
            "DELETE FROM audit WHERE id = $1",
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

    // The trigger refuses even the owner, who holds every privilege.
    for statement in [
        "UPDATE audit SET resource = 'x' WHERE id = $1",
        "DELETE FROM audit WHERE id = $1",
    ] {
        let error = sqlx::query(statement)
            .bind(row.id)
            .execute(&mut owner)
            .await
            .expect_err("the trigger refuses rewrites");
        assert!(error.to_string().contains("append-only"), "{error}");
    }
    let report = audit::verify_org(&mut owner, &OrgName::new("seven30").unwrap())
        .await
        .expect("verify");
    assert_eq!(
        report.broken, None,
        "refused rewrites leave the chain intact"
    );
}

#[tokio::test]
async fn migrate_rehashes_rows_from_the_legacy_chain_version() {
    let (_db, owner_url) = fresh_database().await;
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let org = OrgName::new("seven30").unwrap();
    let first = audit::append(&mut conn, &record_with_detail("seven30", 0))
        .await
        .expect("append");
    // Rows as the pre-canonical code wrote them: version 1, hashed over
    // insertion-ordered JSON that no longer matches what jsonb returns.
    for index in 0..2 {
        sqlx::query(
            r#"
            INSERT INTO audit (org_id, principal, action, resource, decision, detail,
                               prev_hash, hash, chain_version)
            VALUES ('seven30', 'user:shdrch', 'agent::invoke', 'agents/marrow', 'allow',
                    jsonb_build_object('revision', 'r-1', 'run', $1::text), 'legacy', 'legacy', 1)
            "#,
        )
        .bind(format!("run-{index}"))
        .execute(&mut conn)
        .await
        .expect("legacy row");
    }
    audit::append(&mut conn, &record_with_detail("seven30", 3))
        .await
        .expect("append after legacy rows");
    let before = audit::verify_org(&mut conn, &org).await.expect("verify");
    assert!(before.broken.is_some(), "legacy rows do not verify");

    Store::migrate(&owner_url).await.expect("migrate again");

    let after = audit::verify_org(&mut conn, &org).await.expect("verify");
    assert_eq!(
        after,
        audit::ChainReport {
            records: 4,
            broken: None
        }
    );
    let (hash, legacy): (String, i64) = sqlx::query_as(
        "SELECT (SELECT hash FROM audit WHERE id = $1), \
                (SELECT count(*) FROM audit WHERE chain_version < 2)",
    )
    .bind(first.id)
    .fetch_one(&mut conn)
    .await
    .expect("read back");
    assert_eq!(
        hash, first.hash,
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

    // Empty batch returns an empty map without error.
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
