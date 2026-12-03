//! Durable steer outbox integration tests against the dev PostgreSQL server.

use chrono::{Duration, Utc};
use daimyo_store::TestDatabase;
use daimyo_store::session_steers::{self, NewSteer};
use daimyo_store::sessions::{self, NewSession};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId};
use daimyo_types::session::SessionState;
use serde_json::json;
use sqlx::{Connection, PgConnection};

const SESSION: &str = "01JA0EXK2CHVARG90P8QW3S7D5";

async fn setup() -> (TestDatabase, PgConnection, SessionId) {
    let base = std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL");
    let db = TestDatabase::create(&base).await.unwrap();
    let mut conn = PgConnection::connect(&db.url).await.unwrap();
    let id: SessionId = SESSION.parse().unwrap();
    sessions::insert(
        &mut conn,
        &NewSession {
            id: id.clone(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("notes").unwrap(),
            revision: RevisionId::new("r-3").unwrap(),
            turn_operation: OperationName::new("chat").unwrap(),
            owner: "user:shdrch".into(),
            state: SessionState::Hot,
            idle_ttl_s: 600,
            max_lifetime_s: 604800,
            expires_at: Utc::now() + Duration::days(7),
        },
    )
    .await
    .unwrap();
    (db, conn, id)
}

fn steer(id: &SessionId, key: &str, message: &str) -> NewSteer {
    NewSteer {
        org_id: "seven30".into(),
        session_id: id.clone(),
        task_id: "turn-1".into(),
        runner_task_id: "runner-1".into(),
        idempotency_key: key.into(),
        message_id: message.into(),
        input: json!({"text": "hello"}),
        principal: json!({"sub": "user:one"}),
        trigger: json!("manual"),
    }
}

#[tokio::test]
async fn admission_retry_and_delivery_are_monotone() {
    let (_db, mut conn, id) = setup().await;
    let original = session_steers::admit(&mut conn, &steer(&id, "key", "message"))
        .await
        .unwrap();
    let mut retry = steer(&id, "key", "other-message");
    retry.input = json!({"text": "changed"});
    assert_eq!(
        session_steers::admit(&mut conn, &retry).await.unwrap(),
        original
    );
    assert!(
        session_steers::mark_queued(&mut conn, &id, "message")
            .await
            .unwrap()
    );
    assert!(
        !session_steers::mark_queued(&mut conn, &id, "message")
            .await
            .unwrap()
    );
    assert_eq!(
        session_steers::for_session(&mut conn, &id)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        session_steers::mark_delivered(&mut conn, &id, "message")
            .await
            .unwrap()
    );
    assert!(
        !session_steers::claim_fallback(&mut conn, &id, "message", "fallback")
            .await
            .unwrap()
    );
    assert!(
        session_steers::for_turn(&mut conn, &id, "turn-1")
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        session_steers::get(&mut conn, &id, "key")
            .await
            .unwrap()
            .unwrap()
            .state,
        "delivered"
    );
}

#[tokio::test]
async fn fallback_is_once_and_transactional() {
    let (_db, mut conn, id) = setup().await;
    session_steers::admit(&mut conn, &steer(&id, "key", "message"))
        .await
        .unwrap();
    session_steers::mark_queued(&mut conn, &id, "message")
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    assert_eq!(
        session_steers::lock_for_turn(&mut tx, &id, "turn-1")
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        session_steers::claim_fallback(&mut tx, &id, "message", "fallback-1")
            .await
            .unwrap()
    );
    tx.rollback().await.unwrap();
    assert_eq!(
        session_steers::for_session(&mut conn, &id)
            .await
            .unwrap()
            .len(),
        1
    );
    let mut tx = conn.begin().await.unwrap();
    session_steers::lock_for_turn(&mut tx, &id, "turn-1")
        .await
        .unwrap();
    assert!(
        session_steers::claim_fallback(&mut tx, &id, "message", "fallback-1")
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();
    assert!(
        !session_steers::claim_fallback(&mut conn, &id, "message", "fallback-2")
            .await
            .unwrap()
    );
    assert!(
        !session_steers::mark_delivered(&mut conn, &id, "message")
            .await
            .unwrap()
    );
    let row = session_steers::get(&mut conn, &id, "key")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.fallback_task_id.as_deref(), Some("fallback-1"));
    assert!(
        session_steers::for_session(&mut conn, &id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn rls_blocks_other_org_reads_and_writes() {
    let (db, mut conn, id) = setup().await;
    session_steers::admit(&mut conn, &steer(&id, "key", "message"))
        .await
        .unwrap();
    let api_url = db.url.replacen("daimyo:", "daimyo_api:", 1);
    let mut api = PgConnection::connect(&api_url).await.unwrap();
    let mut tx = api.begin().await.unwrap();
    sqlx::query("SELECT set_config('app.org_id', 'other', true)")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(
        session_steers::get(&mut tx, &id, "key")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !session_steers::mark_delivered(&mut tx, &id, "message")
            .await
            .unwrap()
    );
    let mut foreign = steer(&id, "other-key", "other-message");
    foreign.org_id = "other".into();
    assert!(session_steers::admit(&mut tx, &foreign).await.is_err());
    tx.rollback().await.unwrap();
    assert_eq!(
        session_steers::get(&mut conn, &id, "key")
            .await
            .unwrap()
            .unwrap()
            .state,
        "pending"
    );
}
