//! The queues for a workspace on a real Postgres: who gets a free container,
//! who may ask the quota, who continues a start, and which parked containers
//! are given up (docs/specs/2026-12-23-workspace-queue-design.md).
//!
//! Needs `DAIMYO_TEST_DATABASE_URL` (see `audit_ledger.rs`).

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::json;
use sqlx::Connection;
use sqlx::postgres::PgConnection;

use daimyo_store::sandboxes::{self, NewSandbox, OwnerKind};
use daimyo_store::sessions::{self, NewSession};
use daimyo_store::swarm_sandbox_slots::{self as slots, Bind, Slot, SlotState};
use daimyo_store::swarms::{self, NewSwarm};
use daimyo_store::workspace_queue::{self as queue, WaitFor};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, SwarmId};
use daimyo_types::session::SessionState;

const ORG: &str = "seven30";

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

fn ulid() -> String {
    ulid::Ulid::generate().to_string()
}

async fn swarm(conn: &mut PgConnection) -> String {
    let id: SwarmId = ulid().parse().unwrap();
    swarms::insert(
        conn,
        &NewSwarm {
            id: id.clone(),
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new("cicada").unwrap(),
            owner: "user:shdrch".to_owned(),
            ttl_s: None,
            expires_at: None,
            budget_usd: None,
            member_turn_budget_usd: None,
            max_hops: 6,
            max_members: 32,
            max_concurrent_sessions: None,
            approvers: Vec::new(),
            metadata: json!({}),
            swarm_key: None,
        },
    )
    .await
    .unwrap();
    let sandbox = json!({"class": "swarm-vm", "roles": ["builder"]});
    slots::declare(conn, id.as_str(), Some(&sandbox), None)
        .await
        .unwrap();
    id.to_string()
}

async fn pod(conn: &mut PgConnection, swarm: &str, containers: i32) -> String {
    let id = ulid();
    sandboxes::insert(
        conn,
        &NewSandbox {
            id: id.clone(),
            org: OrgName::new(ORG).unwrap(),
            class: "swarm-vm".to_owned(),
            owner_kind: OwnerKind::Principal,
            owner: "user:shdrch".to_owned(),
            image: "registry.example/vm@sha256:abc".to_owned(),
            expires_at: Utc::now() + ChronoDuration::hours(4),
            labels: json!({"swarmSandbox": true}),
            pod: format!("sandbox-{}", id.to_lowercase()),
        },
    )
    .await
    .unwrap();
    slots::set_pod(conn, swarm, ORG, &id, containers, 900)
        .await
        .unwrap();
    id
}

async fn member(conn: &mut PgConnection, swarm: &str, alias: &str) -> String {
    let id = ulid();
    sessions::insert(
        conn,
        &NewSession {
            id: id.parse().unwrap(),
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new("cicada").unwrap(),
            agent: AgentName::new("builder").unwrap(),
            revision: RevisionId::new("r-1").unwrap(),
            turn_operation: OperationName::new("chat").unwrap(),
            owner: "user:shdrch".to_owned(),
            state: SessionState::Hot,
            idle_ttl_s: 600,
            max_lifetime_s: 86_400,
            expires_at: Utc::now() + ChronoDuration::days(1),
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE sessions SET swarm_id = $2, swarm_alias = $3 WHERE id = $1")
        .bind(&id)
        .bind(swarm)
        .bind(alias)
        .execute(conn)
        .await
        .unwrap();
    id
}

fn bound(bind: Bind) -> Slot {
    match bind {
        Bind::Bound(slot) => slot,
        other => panic!("not bound: {other:?}"),
    }
}

async fn state(conn: &mut PgConnection, sandbox: &str, state: &str) {
    sqlx::query("UPDATE sandboxes SET state = $2, updated_at = now() WHERE id = $1")
        .bind(sandbox)
        .bind(state)
        .execute(conn)
        .await
        .unwrap();
}

async fn sql(conn: &mut PgConnection, text: &'static str, id: &str) {
    sqlx::query(text).bind(id).execute(conn).await.unwrap();
}

/// Frees a held slot the way a finished release does.
async fn free(conn: &mut PgConnection, held: &Slot) {
    let fenced = slots::begin_release(conn, held).await.unwrap().unwrap();
    assert!(
        slots::finish_release(conn, &fenced.sandbox_id, fenced.slot, fenced.generation)
            .await
            .unwrap()
    );
}

async fn releasable(conn: &mut PgConnection) -> Vec<String> {
    let stuck = Utc::now() - ChronoDuration::minutes(2);
    slots::to_release(conn, stuck, 10)
        .await
        .unwrap()
        .into_iter()
        .map(|slot| slot.session_id.unwrap())
        .collect()
}

async fn retirable(conn: &mut PgConnection) -> Vec<String> {
    slots::to_retire(conn, Utc::now(), 10)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, _, sandbox)| sandbox)
        .collect()
}

#[tokio::test]
async fn a_freed_container_goes_to_the_member_who_waited_longest() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut conn).await;
    let sandbox = pod(&mut conn, &swarm, 1).await;
    state(&mut conn, &sandbox, "ready").await;
    let [a, b, c] = [
        member(&mut conn, &swarm, "builder-1").await,
        member(&mut conn, &swarm, "builder-2").await,
        member(&mut conn, &swarm, "builder-3").await,
    ];
    let held = bound(
        slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
            .await
            .unwrap(),
    );
    for waiter in [&b, &c] {
        let bind = slots::bind(&mut conn, &swarm, &sandbox, waiter, "x")
            .await
            .unwrap();
        assert_eq!(bind, Bind::Full { slots: 1 });
    }
    free(&mut conn, &held).await;

    // C asks first, from another connection, at the same time as B: B was here
    // before.
    let ask = |session: String| {
        let (url, swarm, sandbox) = (url.clone(), swarm.clone(), sandbox.clone());
        async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            slots::bind(&mut conn, &swarm, &sandbox, &session, "x")
                .await
                .unwrap()
        }
    };
    let (late, first) = tokio::join!(ask(c.clone()), ask(b.clone()));
    assert_eq!(late, Bind::Full { slots: 1 });
    let held = bound(first);
    assert_eq!(held.session_id.as_deref(), Some(b.as_str()));

    // B is done, A waits behind C, and C stops asking: nobody waits for the dead.
    let bind = slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
        .await
        .unwrap();
    assert_eq!(bind, Bind::Full { slots: 1 });
    free(&mut conn, &held).await;
    let bind = slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
        .await
        .unwrap();
    assert_eq!(bind, Bind::Full { slots: 1 });
    sql(&mut conn, "UPDATE swarm_sandbox_waits SET seen_at = now() - interval '1 minute' WHERE session_id = $1", &c).await;
    bound(
        slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
            .await
            .unwrap(),
    );
}

#[tokio::test]
async fn a_call_and_a_release_never_both_get_a_parked_container() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut conn).await;
    let sandbox = pod(&mut conn, &swarm, 2).await;
    state(&mut conn, &sandbox, "ready").await;
    let a = member(&mut conn, &swarm, "builder-1").await;
    let at_save = bound(
        slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
            .await
            .unwrap(),
    );

    // A call that came while the turn's save ran keeps the container.
    let held = bound(
        slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
            .await
            .unwrap(),
    );
    assert!(!slots::park(&mut conn, &at_save).await.unwrap());
    assert!(slots::park(&mut conn, &held).await.unwrap());

    // The sweeper chose the parked slot; the member came back first.
    let chosen = slots::held_by(&mut conn, &swarm, &a)
        .await
        .unwrap()
        .unwrap();
    assert!(chosen.parked_at.is_some());
    let back = bound(
        slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
            .await
            .unwrap(),
    );
    assert!(back.parked_at.is_none());
    assert!(
        slots::begin_release(&mut conn, &chosen)
            .await
            .unwrap()
            .is_none()
    );

    // The other way round, the member waits for the reset.
    assert!(slots::park(&mut conn, &back).await.unwrap());
    let chosen = slots::held_by(&mut conn, &swarm, &a)
        .await
        .unwrap()
        .unwrap();
    slots::begin_release(&mut conn, &chosen)
        .await
        .unwrap()
        .unwrap();
    let bind = slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
        .await
        .unwrap();
    assert!(matches!(bind, Bind::Releasing(slot) if slot.state == SlotState::Releasing));
}

#[tokio::test]
async fn parked_containers_yield_only_to_somebody_who_waits() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    // Three swarms with a running pod: one parked long ago, one parked lately,
    // one parked with a second member at work.
    let mut parked = Vec::new();
    for (n, ago) in [(0, "5 minutes"), (1, "1 minute"), (2, "10 minutes")] {
        let swarm = swarm(&mut conn).await;
        let sandbox = pod(&mut conn, &swarm, 2).await;
        state(&mut conn, &sandbox, "ready").await;
        let session = member(&mut conn, &swarm, "builder-1").await;
        let held = bound(
            slots::bind(&mut conn, &swarm, &sandbox, &session, "builder-1")
                .await
                .unwrap(),
        );
        assert!(slots::park(&mut conn, &held).await.unwrap());
        sqlx::query(
            "UPDATE swarm_sandbox_slots SET parked_at = now() - $2::interval WHERE session_id = $1",
        )
        .bind(&session)
        .bind(ago)
        .execute(&mut conn)
        .await
        .unwrap();
        if n == 2 {
            let busy = member(&mut conn, &swarm, "builder-2").await;
            bound(
                slots::bind(&mut conn, &swarm, &sandbox, &busy, "builder-2")
                    .await
                    .unwrap(),
            );
        }
        parked.push((swarm, sandbox, session));
    }
    assert!(releasable(&mut conn).await.is_empty(), "nobody waits");
    assert!(retirable(&mut conn).await.is_empty());

    // One start finds no node: the longest parked pod with nobody at work goes.
    let waiting = swarm(&mut conn).await;
    let start = pod(&mut conn, &waiting, 1).await;
    let asker = member(&mut conn, &waiting, "builder-1").await;
    queue::begin_launch(&mut conn, ORG, &waiting, &start)
        .await
        .unwrap();
    queue::want(&mut conn, &waiting, &asker).await.unwrap();
    assert!(
        releasable(&mut conn).await.is_empty(),
        "it may still come up"
    );
    let node = Some((WaitFor::Node, "0/9 nodes are available"));
    assert!(queue::set_waiting(&mut conn, &start, node).await.unwrap());
    assert!(
        !queue::set_waiting(&mut conn, &start, node).await.unwrap(),
        "no news"
    );
    assert_eq!(releasable(&mut conn).await, [parked[0].2.clone()]);

    // Its work saved, its pod goes at once and the next one stays.
    let held = slots::held_by(&mut conn, &parked[0].0, &parked[0].2)
        .await
        .unwrap()
        .unwrap();
    free(&mut conn, &held).await;
    assert_eq!(retirable(&mut conn).await, [parked[0].1.clone()]);
    assert!(releasable(&mut conn).await.is_empty(), "one start, one pod");

    // It takes a while to leave its node: no second pod goes meanwhile.
    state(&mut conn, &parked[0].1, "deleted").await;
    slots::clear_pod(&mut conn, &parked[0].0, &parked[0].1)
        .await
        .unwrap();
    assert!(releasable(&mut conn).await.is_empty());
    sql(
        &mut conn,
        "UPDATE sandboxes SET updated_at = now() - interval '2 minutes' WHERE id = $1",
        &parked[0].1,
    )
    .await;
    assert_eq!(releasable(&mut conn).await, [parked[1].2.clone()]);

    // Nobody asks for the start any more: nothing yields to it, and it is
    // given up.
    sql(&mut conn, "UPDATE swarm_sandbox_waits SET seen_at = now() - interval '11 minutes' WHERE session_id = $1", &asker).await;
    assert!(retirable(&mut conn).await.is_empty());
    sql(
        &mut conn,
        "UPDATE sandboxes SET created_at = now() - interval '11 minutes' WHERE id = $1",
        &start,
    )
    .await;
    assert_eq!(retirable(&mut conn).await, [start]);

    // A second member of the swarm waits for a container of its own pod.
    let (swarm, sandbox, _) = &parked[1];
    for alias in ["builder-2", "builder-3"] {
        let other = member(&mut conn, swarm, alias).await;
        slots::bind(&mut conn, swarm, sandbox, &other, alias)
            .await
            .unwrap();
    }
    assert_eq!(releasable(&mut conn).await, [parked[1].2.clone()]);

    // Idle time ends every parking, wait or no wait.
    sql(&mut conn, "UPDATE swarm_sandbox_slots SET parked_at = now() - interval '16 minutes' WHERE session_id = $1", &parked[2].2).await;
    assert!(releasable(&mut conn).await.contains(&parked[2].2));
}

#[tokio::test]
async fn a_cold_member_is_parked_and_a_warming_one_is_not() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut conn).await;
    let sandbox = pod(&mut conn, &swarm, 3).await;
    state(&mut conn, &sandbox, "ready").await;
    let mut sessions = Vec::new();
    for alias in ["builder-1", "builder-2", "builder-3"] {
        let session = member(&mut conn, &swarm, alias).await;
        bound(
            slots::bind(&mut conn, &swarm, &sandbox, &session, alias)
                .await
                .unwrap(),
        );
        sessions.push(session);
    }
    sql(
        &mut conn,
        "UPDATE sessions SET state = 'cold' WHERE id = $1",
        &sessions[0],
    )
    .await;
    sql(
        &mut conn,
        "UPDATE sessions SET state = 'cold', pod_handle = '{}' WHERE id = $1",
        &sessions[1],
    )
    .await;
    assert_eq!(slots::park_cold(&mut conn).await.unwrap(), 1);
    let held = slots::held_by(&mut conn, &swarm, &sessions[0])
        .await
        .unwrap()
        .unwrap();
    assert!(held.parked_at.is_some());
}

#[tokio::test]
async fn starts_ask_the_quota_in_order_and_an_abandoned_one_is_continued_once() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let mut starts = Vec::new();
    for _ in 0..3 {
        let swarm = swarm(&mut conn).await;
        let sandbox = pod(&mut conn, &swarm, 1).await;
        queue::begin_launch(&mut conn, ORG, &swarm, &sandbox)
            .await
            .unwrap();
        starts.push(sandbox);
    }
    for start in &starts {
        assert!(queue::quota_turn(&mut conn, start).await.unwrap());
    }
    queue::set_waiting(
        &mut conn,
        &starts[0],
        Some((WaitFor::Quota, "exceeded quota")),
    )
    .await
    .unwrap();
    assert!(queue::quota_turn(&mut conn, &starts[0]).await.unwrap());
    assert!(!queue::quota_turn(&mut conn, &starts[1]).await.unwrap());
    assert!(!queue::quota_turn(&mut conn, &starts[2]).await.unwrap());
    queue::end_launch(&mut conn, &starts[0]).await.unwrap();
    assert!(queue::quota_turn(&mut conn, &starts[1]).await.unwrap());

    // Two replicas sweep after a third died.
    let before = Utc::now() - ChronoDuration::seconds(90);
    assert!(
        queue::adopt(&mut conn, before, 10)
            .await
            .unwrap()
            .is_empty()
    );
    sql(
        &mut conn,
        "UPDATE swarm_pod_launches SET seen_at = now() - interval '2 minutes' WHERE org_id = $1",
        ORG,
    )
    .await;
    let sweep = |url: String| async move {
        let mut conn = PgConnection::connect(&url).await.unwrap();
        queue::adopt(&mut conn, before, 10).await.unwrap()
    };
    let (one, two) = tokio::join!(sweep(url.clone()), sweep(url.clone()));
    let mut adopted: Vec<_> = one.into_iter().chain(two).map(|(_, id)| id).collect();
    adopted.sort();
    let mut rest = starts[1..].to_vec();
    rest.sort();
    assert_eq!(adopted, rest);

    // A start whose sandbox was given up is not marked as alive.
    assert!(queue::beat(&mut conn, &starts[1]).await.unwrap());
    state(&mut conn, &starts[1], "deleting").await;
    assert!(!queue::beat(&mut conn, &starts[1]).await.unwrap());
}

#[tokio::test]
async fn live_remote_job_blocks_only_its_own_session_slot_not_other_sessions() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut conn).await;
    let sandbox = pod(&mut conn, &swarm, 3).await;
    state(&mut conn, &sandbox, "ready").await;

    let busy = member(&mut conn, &swarm, "builder-1").await;
    let idle = member(&mut conn, &swarm, "builder-2").await;
    let closed = member(&mut conn, &swarm, "builder-3").await;
    let busy_slot = bound(
        slots::bind(&mut conn, &swarm, &sandbox, &busy, "builder-1")
            .await
            .unwrap(),
    );
    let idle_slot = bound(
        slots::bind(&mut conn, &swarm, &sandbox, &idle, "builder-2")
            .await
            .unwrap(),
    );
    let closed_slot = bound(
        slots::bind(&mut conn, &swarm, &sandbox, &closed, "builder-3")
            .await
            .unwrap(),
    );

    let busy_id: daimyo_types::ids::SessionId = busy.parse().unwrap();
    daimyo_store::session_jobs::register_remote_command(
        &mut conn,
        &busy_id,
        ORG,
        "bg-busy-1",
        "sleep 60",
        "",
        "tc-1",
        "sleeper",
    )
    .await
    .unwrap();

    // `busy` is protected from both park and release.
    assert!(!slots::park(&mut conn, &busy_slot).await.unwrap());
    assert!(
        slots::begin_release(&mut conn, &busy_slot)
            .await
            .unwrap()
            .is_none()
    );

    // An unrelated session in the same org/swarm can still park while `busy` runs.
    assert!(slots::park(&mut conn, &idle_slot).await.unwrap());
    let parked_idle = slots::held_by(&mut conn, &swarm, &idle)
        .await
        .unwrap()
        .unwrap();
    assert!(parked_idle.parked_at.is_some());
    assert!(
        slots::begin_release(&mut conn, &parked_idle)
            .await
            .unwrap()
            .is_some()
    );

    // A closed session with a parked slot (like #280) is both listed by
    // `to_release` and transitioned to `releasing` by `begin_release` even
    // while another session holds a live remote command job.
    sql(
        &mut conn,
        "UPDATE sessions SET state = 'cold' WHERE id = $1",
        &closed,
    )
    .await;
    assert_eq!(slots::park_cold(&mut conn).await.unwrap(), 1);
    sql(
        &mut conn,
        "UPDATE sessions SET state = 'closed' WHERE id = $1",
        &closed,
    )
    .await;
    let closed_parked = slots::held_by(&mut conn, &swarm, &closed)
        .await
        .unwrap()
        .unwrap();
    assert!(closed_parked.parked_at.is_some());
    assert_eq!(closed_parked.generation, closed_slot.generation);
    let due = releasable(&mut conn).await;
    assert!(due.contains(&closed), "due={due:?}");
    assert!(!due.contains(&busy), "due={due:?}");
    let releasing = slots::begin_release(&mut conn, &closed_parked)
        .await
        .unwrap()
        .expect("closed session slot must release while another session has a live remote job");
    assert_eq!(releasing.state, SlotState::Releasing);
}
