//! Integration tests for the `supervision::sweep`, `board::sweep`, and
//! `workflow_runs::claim_for_advance` query rewrites and their indexes.
//!
//! Needs `DAIMYO_TEST_DATABASE_URL` (run in CI Postgres).

use chrono::{Duration, Utc};
use serde_json::json;
use sqlx::Connection;
use sqlx::postgres::PgConnection;

use daimyo_store::machines::{self, NewInstance};
use daimyo_store::workflow_runs::{self, NewWorkflowRun};
use daimyo_store::{board, create_test_database, supervision};

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL is not set")
}

async fn fresh() -> (daimyo_store::TestDatabase, PgConnection) {
    let db = daimyo_store::TestDatabase::create(&base_url())
        .await
        .expect("create test database");
    let conn = PgConnection::connect(&db.url).await.expect("connect");
    (db, conn)
}

async fn insert_swarm(conn: &mut PgConnection, id: &str) {
    sqlx::query(
        "INSERT INTO swarms (id, org_id, project, owner, state, ttl_s, expires_at) \
         VALUES ($1, 'acme', 'default', 'user:test', 'open', 3600, now() + interval '1 hour')",
    )
    .bind(id)
    .execute(conn)
    .await
    .expect("swarm");
}

async fn insert_session(conn: &mut PgConnection, id: &str, swarm_id: &str) {
    sqlx::query(
        "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, \
         state, idle_ttl_s, max_lifetime_s, expires_at, swarm_id, swarm_alias) \
         VALUES ($1, 'acme', 'default', 'agent', 'r1', 'turn', 'user:test', \
         'hot', 3600, 7200, now() + interval '1 hour', $2, 'worker')",
    )
    .bind(id)
    .bind(swarm_id)
    .execute(conn)
    .await
    .expect("session");
}

#[tokio::test]
async fn supervision_sweep_keeps_active_v2_instance_with_open_machine_approval() {
    let (_db, mut conn) = fresh().await;
    machines::insert(
        &mut conn,
        &NewInstance {
            id: "m-open-approval".into(),
            org_id: "acme".into(),
            project: "default".into(),
            host_kind: "session".into(),
            host_id: "s-open-approval".into(),
            def: json!({"version": "2", "states": {"waiting": {}}}),
            def_hash: "h".into(),
            revision: None,
            snapshot: json!({"state": "waiting"}),
            state: "waiting".into(),
            ceiling: json!({}),
            principal: json!({}),
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE machine_instances SET needs_pump = false WHERE id = 'm-open-approval'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO approvals (id, org_id, project, kind, title, description, assignees, \
         form, decisions, state, expires_at, machine_instance_id, machine_key, machine_effect) \
         VALUES ('ap-1', 'acme', 'default', 'machine', 'Check', '', '{}', '{}', '{}', 'open', \
         now() + interval '1 hour', 'm-open-approval', 'k1', 'm-open-approval:1:0')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    assert!(!supervision::sweep(&mut conn).await.unwrap());
    let status: String = sqlx::query_scalar("SELECT status FROM machine_instances WHERE id = $1")
        .bind("m-open-approval")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(status, "active");

    sqlx::query("UPDATE approvals SET state = 'resolved' WHERE id = 'ap-1'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(supervision::sweep(&mut conn).await.unwrap());
    let (status, code): (String, Option<String>) =
        sqlx::query_as("SELECT status, fault->>'code' FROM machine_instances WHERE id = $1")
            .bind("m-open-approval")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(status, "faulted");
    assert_eq!(code.as_deref(), Some("missingQuestion"));
}

#[tokio::test]
async fn board_sweep_delivery_failed_handles_multiple_refusals_and_updated_at() {
    let (_db, mut conn) = fresh().await;
    insert_swarm(&mut conn, "sw-deliv").await;
    insert_session(&mut conn, "sess-deliv", "sw-deliv").await;

    for (item_id, updated_offset) in [("item-fail", "-10 seconds"), ("item-fresh", "+10 seconds")] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO board_items (id, swarm_id, org_id, title, status, assignee, created_by, updated_at) \
             VALUES ('{item_id}', 'sw-deliv', 'acme', 'work', 'open', 'worker', 'user:test', now() + interval '{updated_offset}')"
        )))
        .execute(&mut conn)
        .await
        .unwrap();
    }
    use daimyo_types::jobs::JobKind::{SwarmItem, SwarmMessage};
    for (job_id, item_id, deliv_id, offset, kind) in [
        ("job-1", "item-fail", "deliv-1", "-5 seconds", SwarmItem),
        ("job-2", "item-fail", "deliv-2", "-1 second", SwarmItem),
        ("job-3", "item-fresh", "deliv-3", "-5 seconds", SwarmItem),
        // A refusal for a different job must not fail even a matching itemId.
        (
            "job-4",
            "item-fresh",
            "deliv-4",
            "+15 seconds",
            SwarmMessage,
        ),
    ] {
        sqlx::query(
            "INSERT INTO session_jobs (id, org_id, session_id, generation, native_id, revision, \
             kind, origin_task, origin_turn, parent_tool_call_id, label, state, created_at, result) \
             VALUES ($1, 'acme', 'sess-deliv', 'g1', $1, 1, $3, 't1', 1, 'c1', 'l', \
             'succeeded', now(), jsonb_build_object('itemId', $2::text))",
        )
        .bind(job_id)
        .bind(item_id)
        .bind(kind.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO session_job_deliveries (id, org_id, session_id, job_id, state, created_at) \
             VALUES ('{deliv_id}', 'acme', 'sess-deliv', '{job_id}', 'refused', now() + interval '{offset}')"
        )))
        .execute(&mut conn)
        .await
        .unwrap();
    }

    let changed = board::sweep(&mut conn).await.unwrap();
    assert_eq!(
        changed,
        vec![("sw-deliv".to_owned(), "item-fail".to_owned())]
    );

    let (fail_status, fail_reason): (String, Option<String>) =
        sqlx::query_as("SELECT status, failure->>'reason' FROM board_items WHERE id = 'item-fail'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(fail_status, "failed");
    assert_eq!(fail_reason.as_deref(), Some("delivery_failed"));

    let fresh_status: String =
        sqlx::query_scalar("SELECT status FROM board_items WHERE id = 'item-fresh'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(fresh_status, "open");
}

#[tokio::test]
async fn board_sweep_member_unavailable_binds_full_key_and_tolerates_malformed_tag() {
    let (_db, mut conn) = fresh().await;
    insert_swarm(&mut conn, "sw-mem").await;
    machines::insert(
        &mut conn,
        &NewInstance {
            id: "mi-1".into(),
            org_id: "acme".into(),
            project: "default".into(),
            host_kind: "swarm".into(),
            host_id: "sw-mem".into(),
            def: json!({}),
            def_hash: "h".into(),
            revision: None,
            snapshot: json!({}),
            state: "a".into(),
            ceiling: json!({}),
            principal: json!({}),
        },
    )
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO machine_effects (instance_id, org_id, journal_seq, ordinal, effect, status, result) \
         VALUES ('mi-1', 'acme', 7, 2, '{\"effect\":\"requestBoard\"}', 'applied', '{\"item\":\"item-valid\"}'), \
                ('mi-1', 'acme', 7, 3, '{\"effect\":\"requestBoard\"}', 'applied', '{\"item\":\"item-other\"}')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    for (id, tag) in [
        ("item-valid", "mi-1:7:2"),
        ("item-wrong-ordinal", "mi-1:7:3"),
        ("item-bad-int", "mi-1:notanumber:2"),
        ("item-overflow", "mi-1:999999999999999999999999999:2"),
    ] {
        sqlx::query(
            "INSERT INTO board_items (id, swarm_id, org_id, title, status, assignee, created_by, metadata) \
             VALUES ($1, 'sw-mem', 'acme', 'work', 'open', 'gone', 'user:test', jsonb_build_object('machineEffect', $2::text))",
        )
        .bind(id)
        .bind(tag)
        .execute(&mut conn)
        .await
        .unwrap();
    }

    let changed = board::sweep(&mut conn).await.unwrap();
    assert_eq!(
        changed,
        vec![("sw-mem".to_owned(), "item-valid".to_owned())]
    );

    let statuses: Vec<(String, String)> =
        sqlx::query_as("SELECT id, status FROM board_items WHERE swarm_id = 'sw-mem' ORDER BY id")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        statuses,
        vec![
            ("item-bad-int".to_owned(), "open".to_owned()),
            ("item-overflow".to_owned(), "open".to_owned()),
            ("item-valid".to_owned(), "failed".to_owned()),
            ("item-wrong-ordinal".to_owned(), "open".to_owned()),
        ]
    );
}

#[tokio::test]
async fn workflow_claim_for_advance_claims_flagged_and_expired_runs_disjointly() {
    let (db, mut conn) = fresh().await;
    for id in ["run-1", "run-2", "run-3"] {
        workflow_runs::insert(
            &mut conn,
            &NewWorkflowRun {
                id: id.to_owned(),
                org: "acme".to_owned(),
                project: "default".to_owned(),
                workflow: "wf".to_owned(),
                generation: 1,
                input: json!({}),
                deadline: None,
                trigger: json!({"kind": "api", "by": "user:test"}),
                principal: "user:test".to_owned(),
                act: None,
            },
        )
        .await
        .unwrap();
    }
    sqlx::query("UPDATE workflow_runs SET needs_advance = true WHERE id = 'run-1'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE workflow_runs SET needs_advance = false, lease_owner = 'dead', \
         lease_expires_at = now() - interval '1 minute' WHERE id = 'run-2'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE workflow_runs SET needs_advance = true, lease_owner = 'live', \
         lease_expires_at = now() + interval '5 minutes' WHERE id = 'run-3'",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    let mut second = PgConnection::connect(&db.url).await.unwrap();
    let mut first = conn.begin().await.unwrap();
    let until = Utc::now() + Duration::minutes(1);
    // A limit of one must lock one row, even when both kinds are ready.
    let a = workflow_runs::claim_for_advance(&mut first, "a", until, 1)
        .await
        .unwrap();
    let b = workflow_runs::claim_for_advance(&mut second, "b", until, 1)
        .await
        .unwrap();
    assert_eq!((a.len(), b.len()), (1, 1));
    assert_eq!(a[0].id, "run-1");
    assert_eq!(b[0].id, "run-2");
    first.commit().await.unwrap();
    assert!(
        workflow_runs::claim_for_advance(&mut conn, "a", until, 10)
            .await
            .unwrap()
            .is_empty()
    );
    // The flag on the still-leased third run cannot wake the loop early.
    assert_eq!(
        workflow_runs::next_advance_expiry(&mut conn)
            .await
            .unwrap()
            .unwrap()
            .timestamp_micros(),
        until.timestamp_micros()
    );
}

#[tokio::test]
async fn new_hotspot_indexes_exist() {
    let url = create_test_database(&base_url()).await.unwrap();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT indexname FROM pg_indexes \
         WHERE schemaname = 'public' AND indexname = ANY($1) ORDER BY indexname",
    )
    .bind(vec![
        "board_items_sweep_assigned",
        "machine_instances_active_v2_no_timeout",
        "session_job_deliveries_refused",
        "tasks_swarm_ended_at",
        "workflow_runs_advance_candidates",
    ])
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        names,
        vec![
            "board_items_sweep_assigned",
            "machine_instances_active_v2_no_timeout",
            "session_job_deliveries_refused",
            "tasks_swarm_ended_at",
            "workflow_runs_advance_candidates",
        ]
    );
}
