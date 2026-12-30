//! Integration tests for the `sessions` table (§11a, X1–X3).
//!
//! These need the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-store`.
//!
//! Each test migrates its own database through
//! [`daimyo_store::create_test_database`] so tests run in parallel.

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::json;
use sqlx::Connection;
use sqlx::postgres::PgConnection;

use daimyo_store::sessions::{
    self, NewSession, SessionFilter, count_hot_by_org, expired_idle, next_pending_turn,
};
use daimyo_store::tasks::{self, NewTask};
use daimyo_store::{Store, create_test_database};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::session::SessionState;
use daimyo_types::task::TaskState;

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

/// Creates a migrated database and returns an owner connection to it.
async fn fresh_conn() -> (String, PgConnection) {
    let owner_url = create_test_database(&base_url())
        .await
        .expect("create test database");
    Store::migrate(&owner_url).await.expect("migrate");
    let conn = PgConnection::connect(&owner_url).await.expect("connect");
    (owner_url, conn)
}

/// The database name at the end of a URL.
fn db_name(url: &str) -> String {
    url.rsplit('/').next().unwrap_or("daimyo").to_owned()
}

fn new_session(id: &str, org: &str) -> NewSession {
    NewSession {
        id: id.parse().unwrap(),
        org: OrgName::new(org).unwrap(),
        project: ProjectName::new("marrow").unwrap(),
        agent: AgentName::new("notes").unwrap(),
        revision: RevisionId::new("r-3").unwrap(),
        turn_operation: OperationName::new("chat").unwrap(),
        owner: "user:shdrch".to_owned(),
        state: SessionState::Hot,
        idle_ttl_s: 600,
        max_lifetime_s: 7 * 86_400,
        expires_at: Utc::now() + ChronoDuration::days(7),
    }
}

fn new_turn(id: &str, session: &str, state: TaskState) -> NewTask {
    NewTask {
        id: TaskId::new(id).unwrap(),
        org: OrgName::new("seven30").unwrap(),
        project: ProjectName::new("marrow").unwrap(),
        agent: AgentName::new("notes").unwrap(),
        operation: OperationName::new("chat").unwrap(),
        revision: RevisionId::new("r-3").unwrap(),
        state,
        input: json!({"text": "hi"}),
        trigger: json!({"kind": "api", "by": "user:shdrch"}),
        principal: "user:shdrch".to_owned(),
        act: None,
        deadline: Utc::now() + ChronoDuration::hours(1),
        session_id: Some(session.to_owned()),
        files: serde_json::json!([]),
        outcome: None,
        endpoint: None,
        config_version: 0,
        fingerprint: None,
        turn: None,
        parent_turn: None,
        background_call: false,
        model: None,
        reasoning_effort: None,
    }
}

#[tokio::test]
async fn session_crud_round_trips() {
    let (_url, mut conn) = fresh_conn().await;
    let session = "01JA0EXK2CHVARG90P8QW3S7D5";
    sessions::insert(&mut conn, &new_session(session, "seven30"))
        .await
        .expect("insert");

    let row = sessions::get(&mut conn, &session.parse().unwrap())
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.org_id, "seven30");
    assert_eq!(row.project, "marrow");
    assert_eq!(row.agent, "notes");
    assert_eq!(row.revision, "r-3");
    assert_eq!(row.turn_operation, "chat");
    assert_eq!(row.owner, "user:shdrch");
    assert_eq!(row.state, SessionState::Hot);
    assert_eq!(row.idle_ttl_s, 600);
    assert_eq!(row.max_lifetime_s, 7 * 86_400);
    assert_eq!(row.snapshot_seq, 0);
    assert_eq!(row.next_turn, 1);
    assert!(row.pod_handle.is_none());
    assert!(row.workspace_ref.is_none());
    assert!(row.checkpoint.is_none());
    assert!(row.ended_at.is_none());

    let org = OrgName::new("seven30").unwrap();
    let listed = sessions::list(
        &mut conn,
        &SessionFilter {
            org: Some(&org),
            agent: None,
            state: None,
            forked_from: None,
            swarm: None,
            key: None,
            open_only: false,
            ids: None,
            cursor: None,
            limit: 10,
        },
    )
    .await
    .expect("list");
    assert_eq!(listed.len(), 1);

    // The turn counter reserves numbers atomically.
    let first = sessions::bump_next_turn(&mut conn, &session.parse().unwrap())
        .await
        .expect("bump")
        .expect("row exists");
    let second = sessions::bump_next_turn(&mut conn, &session.parse().unwrap())
        .await
        .expect("bump")
        .expect("row exists");
    assert_eq!((first, second), (1, 2));

    // The pod handle of the hot pod, then cleared when the pod is finished.
    sessions::set_pod_handle(
        &mut conn,
        &session.parse().unwrap(),
        Some(&json!({"pod": "seven30-tasks/session-01j"})),
    )
    .await
    .expect("set handle");
    let row = sessions::get(&mut conn, &session.parse().unwrap())
        .await
        .expect("get")
        .expect("row");
    assert_eq!(
        row.pod_handle,
        Some(json!({"pod": "seven30-tasks/session-01j"}))
    );
    // Exactly one taker gets the live handle, retained durably for retiring cleanup.
    let taken = sessions::take_pod_handle(&mut conn, &session.parse().unwrap())
        .await
        .expect("take");
    assert_eq!(taken, Some(json!({"pod": "seven30-tasks/session-01j"})));
    let again = sessions::take_pod_handle(&mut conn, &session.parse().unwrap())
        .await
        .expect("take again");
    assert_eq!(again, None, "a second taker finds nothing");
    let row = sessions::get(&mut conn, &session.parse().unwrap())
        .await
        .expect("get")
        .expect("row");
    assert!(row.pod_handle.is_none());
    assert_eq!(
        sessions::retiring_pod(&mut conn, &session.parse().unwrap())
            .await
            .unwrap(),
        taken
    );

    // Checkpoint events and saved workspaces.
    sessions::set_checkpoint(
        &mut conn,
        &session.parse().unwrap(),
        &json!({"label": "plan-drafted", "state": {}}),
    )
    .await
    .expect("checkpoint");
    sessions::set_workspace(
        &mut conn,
        &session.parse().unwrap(),
        "sessions/marrow/notes/01JA0EXK2CHVARG90P8QW3S7D5/workspace-1.tar.zst",
        1,
        Some(447),
    )
    .await
    .expect("workspace");
    sessions::set_grants_expires_at(
        &mut conn,
        &session.parse().unwrap(),
        Some(Utc::now() + ChronoDuration::hours(8)),
    )
    .await
    .expect("grants expiry");
    sessions::set_revision(
        &mut conn,
        &session.parse().unwrap(),
        &RevisionId::new("r-4").unwrap(),
    )
    .await
    .expect("upgrade");
    sessions::touch(&mut conn, &session.parse().unwrap())
        .await
        .expect("touch");
    let row = sessions::get(&mut conn, &session.parse().unwrap())
        .await
        .expect("get")
        .expect("row");
    assert_eq!(
        row.checkpoint,
        Some(json!({"label": "plan-drafted", "state": {}}))
    );
    assert_eq!(
        row.workspace_ref.as_deref(),
        Some("sessions/marrow/notes/01JA0EXK2CHVARG90P8QW3S7D5/workspace-1.tar.zst")
    );
    assert_eq!(row.snapshot_seq, 1);
    assert_eq!(row.workspace_bytes, Some(447));
    assert!(row.warmed_at.is_none());
    assert_eq!(row.warm_trigger, None);
    assert!(row.grants_expires_at.is_some());
    assert_eq!(row.revision, "r-4");
    assert_eq!(row.next_turn, 3);

    // Hot to cold to closed; stale transitions are refused.
    assert!(
        sessions::transition(
            &mut conn,
            &session.parse().unwrap(),
            SessionState::Hot,
            SessionState::Cold
        )
        .await
        .expect("transition cold")
    );
    // The cold-resume stamp (§15.4): written with the cold→hot transition,
    // cleared when the resumed pod is up.
    sessions::mark_warm(&mut conn, &session.parse().unwrap(), "message")
        .await
        .expect("mark warm");
    let row = sessions::get(&mut conn, &session.parse().unwrap())
        .await
        .expect("get")
        .expect("row");
    assert!(row.warmed_at.is_some());
    assert_eq!(row.warm_trigger.as_deref(), Some("message"));
    sessions::clear_warm(&mut conn, &session.parse().unwrap())
        .await
        .expect("clear warm");
    let row = sessions::get(&mut conn, &session.parse().unwrap())
        .await
        .expect("get")
        .expect("row");
    assert!(row.warmed_at.is_none());
    assert_eq!(row.warm_trigger, None);
    assert!(
        !sessions::transition(
            &mut conn,
            &session.parse().unwrap(),
            SessionState::Hot,
            SessionState::Closed
        )
        .await
        .expect("stale transition")
    );
    assert!(
        sessions::transition(
            &mut conn,
            &session.parse().unwrap(),
            SessionState::Cold,
            SessionState::Closed
        )
        .await
        .expect("transition closed")
    );
    let row = sessions::get(&mut conn, &session.parse().unwrap())
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.state, SessionState::Closed);
    assert!(row.ended_at.is_some());
    assert_eq!(count_hot_by_org(&mut conn, &org).await.expect("count"), 0);
}

#[tokio::test]
async fn hot_claim_takes_the_oldest_eligible_session_without_waiting() {
    let (url, mut conn) = fresh_conn().await;
    // IDs need not follow creation order. Hold the oldest row on another connection.
    let locked = "01JA0EXK2CHVARG90P8QW3S7D1";
    let excluded = "01JA0EXK2CHVARG90P8QW3S7D2";
    let next = "01JA0EXK2CHVARG90P8QW3S7D4";
    let last = "01JA0EXK2CHVARG90P8QW3S7D3";
    for id in [locked, excluded, next, last] {
        sessions::insert(&mut conn, &new_session(id, "seven30"))
            .await
            .unwrap();
    }
    let mut peer = PgConnection::connect(&url).await.unwrap();
    let mut hold = peer.begin().await.unwrap();
    sqlx::query("SELECT id FROM sessions WHERE id = $1 FOR UPDATE")
        .bind(locked)
        .execute(&mut *hold)
        .await
        .unwrap();
    let until = Utc::now() + ChronoDuration::minutes(2);
    let claimed = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        sessions::claim_hot(&mut conn, "engine", until, 1, &[excluded]),
    )
    .await
    .expect("skip the locked row")
    .unwrap();
    assert_eq!(claimed[0], next);
    hold.rollback().await.unwrap();
    let reclaimed = sessions::claim_hot(&mut conn, "peer", until, 1, &[])
        .await
        .unwrap();
    assert_eq!(reclaimed[0], locked);
}

#[tokio::test]
async fn hot_lease_claim_renew_release_and_idle() {
    let (_url, mut conn) = fresh_conn().await;
    let first = "01JA0EXK2CHVARG90P8QW3S7D5";
    let second = "01JA0EXK2CHVARG90P8QW3S7D6";
    sessions::insert(&mut conn, &new_session(first, "seven30"))
        .await
        .expect("insert first");
    sessions::insert(
        &mut conn,
        &NewSession {
            state: SessionState::Cold,
            ..new_session(second, "seven30")
        },
    )
    .await
    .expect("insert second");

    // Only hot rows are claimable.
    let claimed = sessions::claim_hot(
        &mut conn,
        "engine-1",
        Utc::now() + ChronoDuration::minutes(2),
        10,
        &[],
    )
    .await
    .expect("claim");
    assert_eq!(claimed, [first]);
    let row = sessions::get(&mut conn, &first.parse().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.lease_owner.as_deref(), Some("engine-1"));

    // A live lease blocks a second claim.
    let again = sessions::claim_hot(
        &mut conn,
        "engine-2",
        Utc::now() + ChronoDuration::minutes(2),
        10,
        &[],
    )
    .await
    .expect("reclaim");
    assert!(again.is_empty());

    // An expired lease is adoptable; a live one is only renewable by its owner.
    assert!(
        !sessions::renew_lease(
            &mut conn,
            &first.parse().unwrap(),
            "engine-2",
            Utc::now() + ChronoDuration::minutes(2)
        )
        .await
        .expect("wrong-owner renew")
    );
    sessions::set_lease(
        &mut conn,
        &first.parse().unwrap(),
        "engine-1",
        Utc::now() - ChronoDuration::minutes(1),
    )
    .await
    .expect("expire the lease");
    assert!(
        sessions::renew_lease(
            &mut conn,
            &first.parse().unwrap(),
            "engine-1",
            Utc::now() + ChronoDuration::minutes(2)
        )
        .await
        .expect("renew")
    );
    sessions::release_lease(&mut conn, &first.parse().unwrap(), "engine-1")
        .await
        .expect("release");
    let claimed = sessions::claim_hot(
        &mut conn,
        "engine-2",
        Utc::now() + ChronoDuration::minutes(2),
        10,
        &[],
    )
    .await
    .expect("claim after release");
    assert_eq!(claimed.len(), 1);

    // An old idle session is listed; a just-touched one is not.
    assert!(
        expired_idle(&mut conn, Utc::now() - ChronoDuration::hours(1))
            .await
            .expect("past idle empty")
            .is_empty()
    );
    sqlx::query("UPDATE sessions SET last_activity_at = now() - interval '1 hour' WHERE id = $1")
        .bind(first)
        .execute(&mut conn)
        .await
        .expect("backdate activity");
    let idle = expired_idle(&mut conn, Utc::now())
        .await
        .expect("idle scan");
    assert_eq!(idle.len(), 1);
    assert_eq!(idle[0].id, first);

    // Two hot sessions in the org; the closed one of the next test comes later.
    let org = OrgName::new("seven30").unwrap();
    assert_eq!(count_hot_by_org(&mut conn, &org).await.expect("count"), 1);
}

#[tokio::test]
async fn next_pending_turn_drains_in_created_at_order() {
    let (_url, mut conn) = fresh_conn().await;
    let session = "01JA0EXK2CHVARG90P8QW3S7D5";
    sessions::insert(&mut conn, &new_session(session, "seven30"))
        .await
        .expect("insert session");

    let older = "01JA0EXK2CHVARG90P8QW3S7D0";
    let newer = "01JA0EXK2CHVARG90P8QW3S7D1";
    tasks::insert(&mut conn, &new_turn(older, session, TaskState::Pending))
        .await
        .expect("insert older turn");
    tasks::insert(&mut conn, &new_turn(newer, session, TaskState::Pending))
        .await
        .expect("insert newer turn");
    // An admitted turn is already being driven; other sessions' turns are out of scope.
    let driven = new_turn("01JA0EXK2CHVARG90P8QW3S7D2", session, TaskState::Admitted);
    tasks::insert(&mut conn, &driven)
        .await
        .expect("insert driven");
    let mut foreign = new_turn("01JA0EXK2CHVARG90P8QW3S7D3", "other", TaskState::Pending);
    foreign.session_id = Some("01JA0EXK2CHVARG90P8QW3S7D9".to_owned());
    tasks::insert(&mut conn, &foreign)
        .await
        .expect("insert foreign");

    let next = next_pending_turn(&mut conn, &session.parse().unwrap())
        .await
        .expect("next turn")
        .expect("a pending turn");
    assert_eq!(next.id, older);

    // Once the oldest turn leaves `pending`, the next one surfaces.
    tasks::transition(
        &mut conn,
        &older.parse().unwrap(),
        TaskState::Pending,
        TaskState::Admitted,
        None,
        Default::default(),
        task_state_event(&older.parse().unwrap(), 1),
        &format!("daimyo.seven30.tasks.marrow.notes.{older}.state"),
    )
    .await
    .expect("admit oldest");
    let next = next_pending_turn(&mut conn, &session.parse().unwrap())
        .await
        .expect("next turn")
        .expect("a pending turn");
    assert_eq!(next.id, newer);
    assert_eq!(next.session_id.as_deref(), Some(session));
}

/// The task engine's claims skip session turns (§11a). A session turn passes
/// through `admitted` and runs with no task lease; a claim the task supervisor
/// then refuses released it with an expired lease, and the adoption scan took
/// it back at once, for as long as the turn ran.
#[tokio::test]
async fn task_claims_and_adoption_skip_session_turns() {
    let (_url, mut conn) = fresh_conn().await;
    let session = "01JA0EXK2CHVARG90P8QW3S7D5";
    sessions::insert(&mut conn, &new_session(session, "seven30"))
        .await
        .expect("insert session");
    let admitted_turn = "01JA0EXK2CHVARG90P8QW3S7D0";
    let running_turn = "01JA0EXK2CHVARG90P8QW3S7D1";
    let admitted_task = "01JA0EXK2CHVARG90P8QW3S7D2";
    let running_task = "01JA0EXK2CHVARG90P8QW3S7D3";
    for (id, session_id, state) in [
        (admitted_turn, Some(session), TaskState::Admitted),
        (running_turn, Some(session), TaskState::Running),
        (admitted_task, None, TaskState::Admitted),
        (running_task, None, TaskState::Running),
    ] {
        let mut task = new_turn(id, session, state);
        task.session_id = session_id.map(str::to_owned);
        tasks::insert(&mut conn, &task).await.expect("insert task");
    }
    // Both running rows look abandoned: a lease that already expired.
    sqlx::query(
        "UPDATE tasks SET lease_owner = NULL, lease_expires_at = now() - interval '1 second' \
         WHERE id = ANY($1)",
    )
    .bind(vec![running_turn, running_task])
    .execute(&mut conn)
    .await
    .expect("expire leases");

    let expires = Utc::now() + ChronoDuration::minutes(2);
    let claimed = tasks::claim_admitted(&mut conn, "engine-1", expires, 10, &[])
        .await
        .expect("claim admitted");
    let claimed: Vec<&str> = claimed.iter().map(|claim| claim.task.as_str()).collect();
    assert_eq!(claimed, [admitted_task]);

    let candidates = tasks::expired_unleased(&mut conn)
        .await
        .expect("adoption scan");
    let candidates: Vec<&str> = candidates.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(candidates, [running_task]);

    for (id, adoptable) in [(running_turn, false), (running_task, true)] {
        let adopted = tasks::claim_expired(&mut conn, &id.parse().unwrap(), "engine-1", expires)
            .await
            .expect("claim expired");
        assert_eq!(adopted, adoptable, "{id}");
    }
}

/// A minimal task state event for turn transitions in the queue test.
fn task_state_event(task: &TaskId, sequence: i64) -> daimyo_types::events::CloudEvent {
    daimyo_types::events::CloudEvent::new(
        daimyo_types::events::source(
            &OrgName::new("seven30").unwrap(),
            &ProjectName::new("marrow").unwrap(),
        ),
        format!("agents/notes/tasks/{task}"),
        daimyo_types::events::TASK_STATE_V1,
        sequence,
        json!({"state": "admitted"}),
    )
}

#[tokio::test]
async fn rls_denies_cross_org_access_to_session_tables() {
    let (owner_url, mut owner) = fresh_conn().await;
    let db = db_name(&owner_url);
    let session = "01JA0EXK2CHVARG90P8QW3S7D5";

    sessions::insert(&mut owner, &new_session(session, "orga"))
        .await
        .expect("seed session");
    tasks::insert(&mut owner, &new_turn(session, session, TaskState::Pending))
        .await
        .expect("seed turn");

    // As the API role in another org, the session and its turns are invisible.
    let api_url = url_for(&owner_url, "daimyo_api", &db);
    let store = Store::connect(&api_url, &owner_url).await.expect("connect");
    let org = daimyo_types::ids::OrgName::new("orgb").unwrap();
    let mut tx = store.org_tx(&org).await.expect("tx");

    assert!(
        sessions::get(&mut tx, &session.parse().unwrap())
            .await
            .expect("get")
            .is_none()
    );
    assert!(
        sessions::list(
            &mut tx,
            &SessionFilter {
                org: None,
                agent: None,
                state: None,
                forked_from: None,
                swarm: None,
                key: None,
                open_only: false,
                ids: None,
                cursor: None,
                limit: 10,
            }
        )
        .await
        .expect("list")
        .is_empty()
    );
    assert!(
        next_pending_turn(&mut tx, &session.parse().unwrap())
            .await
            .expect("turns")
            .is_none()
    );
    assert_eq!(count_hot_by_org(&mut tx, &org).await.expect("count"), 0);

    let denied = sessions::insert(&mut tx, &new_session(session, "orga")).await;
    assert!(denied.is_err(), "cross-org insert must be denied by RLS");
    tx.rollback().await.expect("rollback");
}

#[tokio::test]
async fn eviction_picks_the_lru_idle_hot_session_and_unmarks_it_from_the_count() {
    let (_url, mut conn) = fresh_conn().await;
    let org = OrgName::new("seven30").unwrap();
    // Three hot sessions: `oldest` idle and LRU, `busy` with a running
    // turn, `queued` with a pending turn, `recent` idle but newer.
    let oldest = "01JA0EXK2CHVARG90P8QW3S7D5";
    let busy = "01JA0EXK2CHVARG90P8QW3S7D6";
    let queued = "01JA0EXK2CHVARG90P8QW3S7D7";
    let recent = "01JA0EXK2CHVARG90P8QW3S7D8";
    for id in [oldest, busy, queued, recent] {
        sessions::insert(&mut conn, &new_session(id, "seven30"))
            .await
            .expect("insert");
    }
    sqlx::query("UPDATE sessions SET last_activity_at = now() - interval '3 hours' WHERE id = $1")
        .bind(oldest)
        .execute(&mut conn)
        .await
        .expect("backdate oldest");
    sqlx::query("UPDATE sessions SET last_activity_at = now() - interval '2 hours' WHERE id = $1")
        .bind(busy)
        .execute(&mut conn)
        .await
        .expect("backdate busy");
    sqlx::query("UPDATE sessions SET last_activity_at = now() - interval '1 hour' WHERE id = $1")
        .bind(queued)
        .execute(&mut conn)
        .await
        .expect("backdate queued");
    tasks::insert(
        &mut conn,
        &new_turn("01JA0EXK2CHVARG90P8QW3S7E0", busy, TaskState::Running),
    )
    .await
    .expect("busy turn");
    tasks::insert(
        &mut conn,
        &new_turn("01JA0EXK2CHVARG90P8QW3S7E1", queued, TaskState::Pending),
    )
    .await
    .expect("queued turn");

    assert_eq!(count_hot_by_org(&mut conn, &org).await.expect("count"), 4);
    let victim = sessions::pick_eviction_victim(&mut conn, &org, None)
        .await
        .expect("pick")
        .expect("a victim");
    assert_eq!(victim.id, oldest, "the LRU idle session is the victim");

    // Stamping stops the victim counting and excludes it from the next pick.
    let mut tx = conn.begin().await.expect("tx");
    assert!(
        sessions::mark_eviction(&mut tx, &oldest.parse().unwrap(), Utc::now())
            .await
            .expect("mark")
    );
    assert_eq!(count_hot_by_org(&mut tx, &org).await.expect("count"), 3);
    let next = sessions::pick_eviction_victim(&mut tx, &org, None)
        .await
        .expect("pick next")
        .expect("another victim");
    assert_eq!(
        next.id, recent,
        "busy and queued sessions are never victims"
    );
    // A second stamp of the same victim is refused.
    assert!(
        !sessions::mark_eviction(&mut tx, &oldest.parse().unwrap(), Utc::now())
            .await
            .expect("remark")
    );
    tx.commit().await.expect("commit");

    // The session being warmed is never its own victim.
    let spared = sessions::pick_eviction_victim(&mut conn, &org, Some(&recent.parse().unwrap()))
        .await
        .expect("pick spared");
    assert!(
        spared.is_none(),
        "only busy, queued and stamped sessions remain"
    );

    // Clearing the stamp makes the session count and be pickable again.
    sessions::clear_eviction(&mut conn, &oldest.parse().unwrap())
        .await
        .expect("clear");
    assert_eq!(count_hot_by_org(&mut conn, &org).await.expect("count"), 4);
    let again = sessions::pick_eviction_victim(&mut conn, &org, None)
        .await
        .expect("pick again")
        .expect("victim again");
    assert_eq!(again.id, oldest);
}

#[tokio::test]
async fn eviction_pick_skips_a_row_locked_by_a_racing_turn() {
    let (owner_url, mut conn) = fresh_conn().await;
    let org = OrgName::new("seven30").unwrap();
    let locked = "01JA0EXK2CHVARG90P8QW3S7D5";
    let free = "01JA0EXK2CHVARG90P8QW3S7D6";
    sessions::insert(&mut conn, &new_session(locked, "seven30"))
        .await
        .expect("insert locked");
    sessions::insert(&mut conn, &new_session(free, "seven30"))
        .await
        .expect("insert free");
    sqlx::query("UPDATE sessions SET last_activity_at = now() - interval '2 hours' WHERE id = $1")
        .bind(locked)
        .execute(&mut conn)
        .await
        .expect("backdate locked");

    // Another transaction holds the LRU row's lock, as `queue_turn` does
    // while queueing a turn on it: the pick must skip it, not wait.
    let mut holder = PgConnection::connect(&owner_url).await.expect("holder");
    let mut held_tx = holder.begin().await.expect("held tx");
    sessions::lock_state(&mut held_tx, &locked.parse().unwrap())
        .await
        .expect("lock the LRU row");
    let victim = sessions::pick_eviction_victim(&mut conn, &org, None)
        .await
        .expect("pick")
        .expect("the unlocked idle session");
    assert_eq!(victim.id, free);
    held_tx.rollback().await.expect("release");
    holder.close().await.expect("close holder");
}

#[tokio::test]
async fn the_turn_backfill_numbers_existing_rows_in_queue_order() {
    let (_url, mut conn) = fresh_conn().await;
    let session = "01JA0EXK2CHVARG90P8QW3S7D6";
    sessions::insert(&mut conn, &new_session(session, "seven30"))
        .await
        .expect("session");
    // Inserted newest first, so created_at order differs from insertion
    // order only by the clock; the ids are chosen so the tie-break is the
    // queue order the migration documents.
    for (id, _n) in [
        ("01JA0EXK2CHVARG90P8QW3S7D1", 1),
        ("01JA0EXK2CHVARG90P8QW3S7D2", 2),
        ("01JA0EXK2CHVARG90P8QW3S7D3", 3),
    ] {
        tasks::insert(&mut conn, &new_turn(id, session, TaskState::Succeeded))
            .await
            .expect("turn");
    }
    // The migration already ran, so the columns exist but these rows were
    // inserted without numbers. Re-running the backfill is what a database
    // upgraded from 0040 does.
    sqlx::query(
        "UPDATE tasks AS t \
         SET turn = numbered.turn, \
             parent_turn = CASE WHEN numbered.turn = 1 THEN NULL ELSE numbered.turn - 1 END \
         FROM ( \
             SELECT id, row_number() OVER (PARTITION BY session_id ORDER BY created_at, id)::int AS turn \
             FROM tasks WHERE session_id IS NOT NULL AND turn IS NULL \
         ) AS numbered \
         WHERE t.id = numbered.id",
    )
    .execute(&mut conn)
    .await
    .expect("backfill");
    let turns = sessions::turns(&mut conn, &session.parse().unwrap())
        .await
        .expect("turns");
    let numbers: Vec<(i32, Option<i32>)> = turns
        .iter()
        .map(|turn| (turn.turn.unwrap(), turn.parent_turn))
        .collect();
    assert_eq!(numbers, vec![(1, None), (2, Some(1)), (3, Some(2))]);
    // The unique index refuses a second task with the same stored number.
    let duplicate =
        sqlx::query("UPDATE tasks SET turn = 1 WHERE id = '01JA0EXK2CHVARG90P8QW3S7D2'")
            .execute(&mut conn)
            .await;
    assert!(duplicate.is_err(), "one number per session");
}

#[tokio::test]
async fn closed_retiring_pod_claim_waits_for_snapshot_protection() {
    let (_url, mut conn) = fresh_conn().await;
    let id = "01JA0EXK2CHVARG90P8QW3S7D5";
    let session = id.parse().unwrap();
    let mut row = new_session(id, "seven30");
    row.state = SessionState::Closed;
    sessions::insert(&mut conn, &row).await.unwrap();
    let handle = json!({"pod": "slow-close"});
    sessions::set_pod_handle(&mut conn, &session, Some(&handle))
        .await
        .unwrap();
    sessions::take_pod_handle(&mut conn, &session)
        .await
        .unwrap();
    let cutoff = Utc::now() - ChronoDuration::seconds(180);
    let claimed = sessions::claim_retiring(
        &mut conn,
        "recovery",
        Utc::now() + ChronoDuration::seconds(30),
        10,
        &[],
        cutoff,
    )
    .await
    .unwrap();
    assert!(
        claimed.is_empty(),
        "API close's snapshot is protected even without a lease"
    );
    sqlx::query("UPDATE sessions SET updated_at = $2 WHERE id = $1")
        .bind(id)
        .bind(cutoff - ChronoDuration::seconds(1))
        .execute(&mut conn)
        .await
        .unwrap();
    let claimed = sessions::claim_retiring(
        &mut conn,
        "recovery",
        Utc::now() + ChronoDuration::seconds(30),
        10,
        &[],
        cutoff,
    )
    .await
    .unwrap();
    assert_eq!(
        claimed,
        vec![id.to_owned()],
        "a crashed close becomes recoverable after its grace"
    );
    assert_eq!(
        sessions::retiring_pod(&mut conn, &session).await.unwrap(),
        Some(handle)
    );
}

#[tokio::test]
async fn session_spend_counts_once_with_task_spend_and_stays_org_scoped() {
    use chrono::NaiveDate;
    use daimyo_store::ledger::{self, LedgerRow};
    use rust_decimal::Decimal;

    let (_url, mut conn) = fresh_conn().await;
    let id: daimyo_types::ids::SessionId = "01JA0EXK2CHVARG90P8QW3S7D5".parse().unwrap();
    sessions::insert(&mut conn, &new_session(id.as_str(), "seven30"))
        .await
        .expect("insert session");
    let row = sessions::get(&mut conn, &id).await.unwrap().unwrap();
    let october = NaiveDate::from_ymd_opt(2026, 10, 1).unwrap();
    let november = NaiveDate::from_ymd_opt(2026, 11, 1).unwrap();
    ledger::add_session_spend(&mut conn, &row, october, Decimal::new(125, 2), false)
        .await
        .unwrap();
    ledger::add_session_spend(&mut conn, &row, october, Decimal::new(75, 2), false)
        .await
        .unwrap();
    ledger::add_session_spend(&mut conn, &row, november, Decimal::new(50, 2), true)
        .await
        .unwrap();
    ledger::record(
        &mut conn,
        &LedgerRow {
            org: row.org().unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: row.agent.clone(),
            task_id: "standalone-task".into(),
            month: october,
            usd: Decimal::new(3, 0),
            provisional: false,
        },
    )
    .await
    .unwrap();

    assert_eq!(
        ledger::session_total(&mut conn, &id).await.unwrap(),
        Decimal::new(250, 2)
    );
    assert_eq!(
        ledger::month_total(&mut conn, &row.org().unwrap(), None, october)
            .await
            .unwrap(),
        Decimal::new(5, 0)
    );
    assert_eq!(
        ledger::month_total(
            &mut conn,
            &row.org().unwrap(),
            Some(&ProjectName::new("other").unwrap()),
            october
        )
        .await
        .unwrap(),
        Decimal::ZERO
    );
    assert_eq!(
        ledger::month_total(&mut conn, &OrgName::new("other").unwrap(), None, october)
            .await
            .unwrap(),
        Decimal::ZERO
    );
    let provisional: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM session_ledger WHERE session_id = $1 AND provisional",
    )
    .bind(id.as_str())
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(provisional, 0, "finalizing November also finalizes October");
}

#[tokio::test]
async fn running_turn_accepts_starting_and_running_turns_for_early_tool_calls() {
    let (_url, mut conn) = fresh_conn().await;
    let session_str = "01JA0EXK2CHVARG90P8QW3S7E0";
    let session = daimyo_types::ids::SessionId::new(session_str).unwrap();
    sessions::insert(&mut conn, &new_session(session_str, "seven30"))
        .await
        .expect("insert session");

    let starting_id = "01JA0EXK2CHVARG90P8QW3S7E1";
    tasks::insert(
        &mut conn,
        &new_turn(starting_id, session_str, TaskState::Starting),
    )
    .await
    .expect("insert starting turn");

    // An early MCP audit/approval call arriving before Starting -> Running commits
    // must match the active Starting turn instead of failing closed with 409.
    let found = sessions::running_turn(&mut conn, &session)
        .await
        .expect("running_turn query")
        .expect("Starting turn is matched");
    assert_eq!(found.id, starting_id);
    assert_eq!(found.state, TaskState::Starting);
}

/// During an update, and after a rollback, engines that lease under their
/// replica's name run beside engines whose claims each have a name of their
/// own. Neither takes a live lease of the other, and once a lease has run out
/// and is taken, the one that held it can neither renew nor release it.
#[tokio::test]
async fn leases_hold_between_engines_with_and_without_claim_names() {
    let (_url, mut conn) = fresh_conn().await;
    let (old, new) = (
        "daimyo-server-0",
        "daimyo-server-0#01JA0EXK2CHVARG90P8QW3S7E0",
    );
    let expires = Utc::now() + ChronoDuration::minutes(2);
    for (id, holder, taker) in [
        ("01JA0EXK2CHVARG90P8QW3S7E1", old, new),
        ("01JA0EXK2CHVARG90P8QW3S7E2", new, old),
    ] {
        let mut row = new_turn(id, "01JA0EXK2CHVARG90P8QW3S7E3", TaskState::Admitted);
        row.session_id = None;
        tasks::insert(&mut conn, &row).await.expect("insert task");
        let task: TaskId = id.parse().unwrap();

        let claimed = tasks::claim_admitted(&mut conn, holder, expires, 10, &[])
            .await
            .expect("claim");
        assert_eq!(claimed.len(), 1);
        assert_eq!((&claimed[0].task, &claimed[0].previous), (&task, &None));
        let live = tasks::claim_admitted(&mut conn, taker, expires, 10, &[])
            .await
            .expect("claim");
        assert_eq!(live, [], "a live lease is left alone");
        assert!(
            !tasks::claim_expired(&mut conn, &task, taker, expires)
                .await
                .expect("adopt")
        );

        tasks::set_lease(
            &mut conn,
            &task,
            holder,
            Utc::now() - ChronoDuration::seconds(1),
        )
        .await
        .expect("the lease runs out");
        let supervised = [id.to_owned()];
        let own = tasks::claim_admitted(&mut conn, taker, expires, 10, &supervised)
            .await
            .expect("claim");
        assert_eq!(own, [], "an engine leaves what it still supervises");
        let taken = tasks::claim_admitted(&mut conn, taker, expires, 10, &[])
            .await
            .expect("claim");
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].previous.as_deref(), Some(holder));

        assert!(
            !tasks::renew_lease(&mut conn, &task, holder, expires)
                .await
                .expect("renew")
        );
        assert!(
            !tasks::hold_claim(&mut conn, &task, holder)
                .await
                .expect("hold")
        );
        tasks::release_lease(&mut conn, &task, holder)
            .await
            .expect("release");
        assert!(
            tasks::hold_claim(&mut conn, &task, taker)
                .await
                .expect("hold"),
            "the loser does not free the winner's lease"
        );
    }
}
