//! The two pieces of evidence a recovery consumer reads: why a supervised
//! machine dead-lettered, and when a member last finished a turn well.
//!
//! Needs `DAIMYO_TEST_DATABASE_URL`.

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;

use daimyo_store::machines::{self, NewInstance};
use daimyo_store::supervision;

async fn fresh() -> (daimyo_store::TestDatabase, PgConnection) {
    let url =
        std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL is not set");
    let db = daimyo_store::TestDatabase::create(&url)
        .await
        .expect("create test database");
    let conn = PgConnection::connect(&db.url).await.expect("connect");
    (db, conn)
}

async fn run(conn: &mut PgConnection, sql: String) {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(conn)
        .await
        .expect("fixture");
}

async fn member(conn: &mut PgConnection, id: &str, alias: &str) {
    run(
        conn,
        format!(
            "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, \
             state, idle_ttl_s, max_lifetime_s, expires_at, swarm_id, swarm_alias) \
             VALUES ('{id}', 'acme', 'default', 'agent', 'r1', 'turn', 'user:test', 'hot', \
             3600, 7200, now() + interval '1 hour', 'sw', '{alias}')"
        ),
    )
    .await;
}

async fn turn(conn: &mut PgConnection, session: &str, turn: i32, state: &str, ended: Option<&str>) {
    let ended = ended.map_or("NULL".to_owned(), |at| format!("'{at}'"));
    run(
        conn,
        format!(
            "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, \
             trigger, principal, deadline, session_id, turn, ended_at) \
             VALUES ('{session}-{turn}', 'acme', 'default', 'agent', 'turn', 'r1', '{state}', \
             '{{}}', '{{}}', 'user:test', now() + interval '1 hour', '{session}', {turn}, {ended})"
        ),
    )
    .await;
}

#[tokio::test]
async fn only_a_members_own_finished_successes_are_recovery_evidence() {
    let (_db, mut conn) = fresh().await;
    run(
        &mut conn,
        "INSERT INTO swarms (id, org_id, project, owner, state, ttl_s, expires_at) \
         VALUES ('sw', 'acme', 'default', 'user:test', 'open', 3600, now() + interval '1 hour')"
            .into(),
    )
    .await;
    for (id, alias) in [
        ("s-done", "a-done"),
        ("s-fresh", "b-fresh"),
        ("s-bad", "c-bad"),
    ] {
        member(&mut conn, id, alias).await;
    }
    turn(
        &mut conn,
        "s-done",
        1,
        "succeeded",
        Some("2026-01-01T10:00:00Z"),
    )
    .await;
    turn(
        &mut conn,
        "s-done",
        2,
        "succeeded",
        Some("2026-01-02T10:00:00Z"),
    )
    .await;
    turn(
        &mut conn,
        "s-done",
        3,
        "failed",
        Some("2026-01-03T10:00:00Z"),
    )
    .await;
    turn(&mut conn, "s-done", 4, "running", None).await;
    // Ends later than anything of `s-done`, and is another member's.
    for (n, state) in [
        "failed",
        "canceled",
        "timed_out",
        "lost",
        "rejected",
        "needs_review",
    ]
    .into_iter()
    .enumerate()
    {
        turn(
            &mut conn,
            "s-bad",
            n as i32 + 1,
            state,
            Some("2026-02-01T10:00:00Z"),
        )
        .await;
    }
    turn(&mut conn, "s-bad", 7, "succeeded", None).await;

    let seen: Vec<(String, Option<DateTime<Utc>>)> = machines::swarm_members(&mut conn, "sw")
        .await
        .unwrap()
        .into_iter()
        .map(|m| (m.alias, m.last_successful_turn_at))
        .collect();
    let latest = "2026-01-02T10:00:00Z".parse().unwrap();
    assert_eq!(
        seen,
        [
            ("a-done".to_owned(), Some(latest)),
            ("b-fresh".to_owned(), None),
            ("c-bad".to_owned(), None),
        ]
    );
    let wire =
        serde_json::to_value(machines::swarm_members(&mut conn, "sw").await.unwrap()).unwrap();
    assert_eq!(wire[0]["lastSuccessfulTurnAt"], "2026-01-02T10:00:00Z");
    assert_eq!(wire[1]["lastSuccessfulTurnAt"], Value::Null);
}

async fn instance(conn: &mut PgConnection, id: &str) {
    machines::insert(
        conn,
        &NewInstance {
            id: id.into(),
            org_id: "acme".into(),
            project: "default".into(),
            host_kind: "session".into(),
            host_id: format!("host-{id}"),
            def: json!({"version": 2, "states": {"waiting": {}}}),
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
}

async fn fault(conn: &mut PgConnection, id: &str) -> Value {
    let mut fault = supervision::health(conn, id).await.unwrap()["fault"].take();
    let object = fault.as_object_mut().expect("a fault");
    assert!(object.remove("at").is_some());
    assert!(object.remove("journal").is_some());
    fault
}

#[tokio::test]
async fn a_dead_letter_fault_carries_its_cause_once_and_only_when_known() {
    let (_db, mut conn) = fresh().await;
    for id in ["known", "unknown"] {
        instance(&mut conn, id).await;
    }
    let cause = json!({"reasonCode": "grantRefused", "grant": "browser-tunnel"});
    supervision::dead_letter(&mut conn, "known", "ev-1", Some(&cause))
        .await
        .unwrap();
    // The latch is one way: a later fault changes nothing.
    supervision::fault(&mut conn, "known", "lifetime", None)
        .await
        .unwrap();
    supervision::dead_letter(&mut conn, "unknown", "ev-2", None)
        .await
        .unwrap();

    assert_eq!(
        fault(&mut conn, "known").await,
        json!({"code": "deadLetter", "eventId": "ev-1", "state": "waiting",
               "reasonCode": "grantRefused", "grant": "browser-tunnel"})
    );
    assert_eq!(
        fault(&mut conn, "unknown").await,
        json!({"code": "deadLetter", "eventId": "ev-2", "state": "waiting"})
    );
}
