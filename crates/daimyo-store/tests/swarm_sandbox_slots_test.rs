//! Swarm sandbox bindings on a real Postgres: two member sessions never share
//! a slot, a bind is idempotent, a release is fenced by generation, and
//! the sweeper finds slots whose holder is gone and pods to retire.
//!
//! Needs `DAIMYO_TEST_DATABASE_URL` (see `audit_ledger.rs`).

use std::collections::BTreeSet;

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::json;
use sqlx::Connection;
use sqlx::postgres::PgConnection;

use daimyo_store::sandboxes::{self, NewSandbox, OwnerKind};
use daimyo_store::sessions::{self, NewSession};
use daimyo_store::swarm_sandbox_slots::{self, Bind, SlotState};
use daimyo_store::swarms::{self, NewSwarm};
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
            labels: json!({}),
            pod: format!("sandbox-{}", id.to_lowercase()),
        },
    )
    .await
    .unwrap();
    swarm_sandbox_slots::set_pod(conn, swarm, ORG, &id, containers, 900)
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

fn bound(bind: Bind) -> swarm_sandbox_slots::Slot {
    match bind {
        Bind::Bound(slot) => slot,
        other => panic!("not bound: {other:?}"),
    }
}

#[tokio::test]
async fn concurrent_members_never_share_a_slot_and_a_retry_keeps_it() {
    let (_db, url) = fresh().await;
    let mut setup = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut setup).await;
    let sandbox = pod(&mut setup, &swarm, 4).await;
    let mut members = Vec::new();
    for n in 1..=6 {
        members.push(member(&mut setup, &swarm, &format!("builder-{n}")).await);
    }

    // Six members race for four slots, each from its own connection and
    // transaction.
    let mut tasks = Vec::new();
    for (n, session) in members.iter().enumerate() {
        let (url, swarm, sandbox, session) =
            (url.clone(), swarm.clone(), sandbox.clone(), session.clone());
        tasks.push(tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            let mut tx = conn.begin().await.unwrap();
            let bind = swarm_sandbox_slots::bind(
                &mut tx,
                &swarm,
                &sandbox,
                &session,
                &format!("builder-{}", n + 1),
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
            (session, bind)
        }));
    }
    let mut slots = BTreeSet::new();
    let mut full = 0;
    for task in tasks {
        let (session, bind) = task.await.unwrap();
        match bind {
            Bind::Bound(slot) => {
                assert_eq!(slot.session_id.as_deref(), Some(session.as_str()));
                assert_eq!(slot.state, SlotState::Bound);
                assert!(slots.insert(slot.slot), "slot {} bound twice", slot.slot);
            }
            Bind::Full { slots } => {
                assert_eq!(slots, 4);
                full += 1;
            }
            Bind::Draining => panic!("healthy pod is draining"),
            Bind::Releasing(slot) => panic!("unexpected releasing {slot:?}"),
            Bind::Quarantined(slot) => panic!("unexpected quarantined {slot:?}"),
        }
    }
    assert_eq!(slots, BTreeSet::from([0, 1, 2, 3]));
    assert_eq!(full, 2);

    // A bound member binding again (a retried request) gets its own slot back.
    let rows = swarm_sandbox_slots::slots(&mut setup, &sandbox)
        .await
        .unwrap();
    let first = rows.iter().find(|s| s.slot == 0).unwrap().clone();
    let holder = first.session_id.clone().unwrap();
    let again = bound(
        swarm_sandbox_slots::bind(&mut setup, &swarm, &sandbox, &holder, "x")
            .await
            .unwrap(),
    );
    assert_eq!(
        (again.slot, again.generation),
        (first.slot, first.generation)
    );
}

#[tokio::test]
async fn the_same_session_binding_twice_at_once_gets_one_slot() {
    let (_db, url) = fresh().await;
    let mut setup = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut setup).await;
    let sandbox = pod(&mut setup, &swarm, 3).await;
    let session = member(&mut setup, &swarm, "builder-1").await;
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let (url, swarm, sandbox, session) =
            (url.clone(), swarm.clone(), sandbox.clone(), session.clone());
        tasks.push(tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            let mut tx = conn.begin().await.unwrap();
            let bind = swarm_sandbox_slots::bind(&mut tx, &swarm, &sandbox, &session, "builder-1")
                .await
                .unwrap();
            tx.commit().await.unwrap();
            bound(bind).slot
        }));
    }
    let mut seen = BTreeSet::new();
    for task in tasks {
        seen.insert(task.await.unwrap());
    }
    assert_eq!(seen.len(), 1, "one session, one slot: {seen:?}");
    let held: Vec<_> = swarm_sandbox_slots::slots(&mut setup, &sandbox)
        .await
        .unwrap()
        .into_iter()
        .filter(|s| s.state != SlotState::Free)
        .collect();
    assert_eq!(held.len(), 1);
}

#[tokio::test]
async fn release_is_fenced_by_generation_and_frees_the_slot_for_the_next_member() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut conn).await;
    let sandbox = pod(&mut conn, &swarm, 1).await;
    let a = member(&mut conn, &swarm, "builder-1").await;
    let b = member(&mut conn, &swarm, "builder-2").await;
    let slot = bound(
        swarm_sandbox_slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
            .await
            .unwrap(),
    );
    assert_eq!(
        swarm_sandbox_slots::bind(&mut conn, &swarm, &sandbox, &b, "builder-2")
            .await
            .unwrap(),
        Bind::Full { slots: 1 }
    );

    // A stale generation cannot start a release.
    assert!(
        swarm_sandbox_slots::begin_release(
            &mut conn,
            &swarm_sandbox_slots::Slot {
                generation: slot.generation - 1,
                ..slot.clone()
            },
        )
        .await
        .unwrap()
        .is_none()
    );
    let releasing = swarm_sandbox_slots::begin_release(&mut conn, &slot)
        .await
        .unwrap()
        .expect("release starts");
    assert_eq!(releasing.state, SlotState::Releasing);
    assert!(releasing.generation > slot.generation);
    // While it resets, its holder cannot rebind and nobody else gets it.
    assert!(matches!(
        swarm_sandbox_slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
            .await
            .unwrap(),
        Bind::Releasing(_)
    ));
    assert_eq!(
        swarm_sandbox_slots::bind(&mut conn, &swarm, &sandbox, &b, "builder-2")
            .await
            .unwrap(),
        Bind::Full { slots: 1 }
    );
    // The earlier generation cannot finish it, the release's own can.
    assert!(
        !swarm_sandbox_slots::finish_release(&mut conn, &sandbox, slot.slot, slot.generation)
            .await
            .unwrap()
    );
    assert!(
        swarm_sandbox_slots::finish_release(&mut conn, &sandbox, slot.slot, releasing.generation)
            .await
            .unwrap()
    );
    let next = bound(
        swarm_sandbox_slots::bind(&mut conn, &swarm, &sandbox, &b, "builder-2")
            .await
            .unwrap(),
    );
    // Every bind starts unprepared; only the binding's own generation
    // marks it prepared.
    assert!(!next.prepared);
    assert!(
        !swarm_sandbox_slots::mark_prepared(&mut conn, &sandbox, next.slot, next.generation - 1)
            .await
            .unwrap()
    );
    assert!(
        swarm_sandbox_slots::mark_prepared(&mut conn, &sandbox, next.slot, next.generation)
            .await
            .unwrap()
    );
    assert!(
        swarm_sandbox_slots::held_by(&mut conn, &swarm, &b)
            .await
            .unwrap()
            .unwrap()
            .prepared
    );
    assert_eq!(next.slot, slot.slot);
    assert!(next.generation > releasing.generation);
    assert_eq!(next.alias.as_deref(), Some("builder-2"));
}

#[tokio::test]
async fn the_sweeper_finds_gone_holders_stuck_resets_and_idle_pods() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut conn).await;
    swarm_sandbox_slots::declare(
        &mut conn,
        &swarm,
        Some(&json!({"class": "swarm-vm", "roles": ["builder"]})),
        Some(&json!({})),
    )
    .await
    .unwrap();
    let sandbox = pod(&mut conn, &swarm, 3).await;
    let alive = member(&mut conn, &swarm, "builder-1").await;
    let closed = member(&mut conn, &swarm, "builder-2").await;
    let stuck = member(&mut conn, &swarm, "builder-3").await;
    for (session, alias) in [
        (&alive, "builder-1"),
        (&closed, "builder-2"),
        (&stuck, "builder-3"),
    ] {
        bound(
            swarm_sandbox_slots::bind(&mut conn, &swarm, &sandbox, session, alias)
                .await
                .unwrap(),
        );
    }
    sqlx::query("UPDATE sessions SET state = 'closed' WHERE id = $1")
        .bind(&closed)
        .execute(&mut conn)
        .await
        .unwrap();
    let stuck_slot = swarm_sandbox_slots::held_by(&mut conn, &swarm, &stuck)
        .await
        .unwrap()
        .unwrap();
    swarm_sandbox_slots::begin_release(&mut conn, &stuck_slot)
        .await
        .unwrap()
        .unwrap();

    let now = Utc::now();
    let found = swarm_sandbox_slots::to_release(&mut conn, now - ChronoDuration::minutes(5), 10)
        .await
        .unwrap();
    let holders: Vec<_> = found.iter().filter_map(|s| s.session_id.clone()).collect();
    assert_eq!(holders, vec![closed.clone()], "a fresh reset is not stuck");
    let found = swarm_sandbox_slots::to_release(&mut conn, now + ChronoDuration::minutes(1), 10)
        .await
        .unwrap();
    let holders: BTreeSet<_> = found.iter().filter_map(|s| s.session_id.clone()).collect();
    assert_eq!(holders, BTreeSet::from([closed.clone(), stuck.clone()]));

    // A failed pod goes, but not at once: a call meanwhile is refused
    // rather than starting another pod.
    let set_state = |state: &'static str| {
        sqlx::query("UPDATE sandboxes SET state = $2, updated_at = now() WHERE id = $1")
            .bind(sandbox.clone())
            .bind(state)
    };
    set_state("failed").execute(&mut conn).await.unwrap();
    assert!(
        swarm_sandbox_slots::to_retire(&mut conn, Utc::now(), 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        swarm_sandbox_slots::to_retire(&mut conn, Utc::now() + ChronoDuration::minutes(1), 10)
            .await
            .unwrap()
            .len(),
        1
    );
    set_state("ready").execute(&mut conn).await.unwrap();

    // Held slots keep the pod; past its idle time with every slot free it goes.
    assert!(
        swarm_sandbox_slots::to_retire(&mut conn, now + ChronoDuration::hours(1), 10)
            .await
            .unwrap()
            .is_empty()
    );
    sqlx::query("UPDATE swarm_sandbox_slots SET state = 'free', session_id = NULL, alias = NULL")
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(
        swarm_sandbox_slots::to_retire(&mut conn, Utc::now(), 10)
            .await
            .unwrap()
            .is_empty(),
        "just freed: not idle yet"
    );
    let retire =
        swarm_sandbox_slots::to_retire(&mut conn, Utc::now() + ChronoDuration::minutes(16), 10)
            .await
            .unwrap();
    assert_eq!(
        retire,
        vec![(swarm.clone(), ORG.to_owned(), sandbox.clone())]
    );
    // A closed swarm's pod goes once its members' work is out of it.
    let last = bound(
        swarm_sandbox_slots::bind(&mut conn, &swarm, &sandbox, &alive, "builder-1")
            .await
            .unwrap(),
    );
    sqlx::query("UPDATE swarms SET state = 'closed' WHERE id = $1")
        .bind(&swarm)
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(
        swarm_sandbox_slots::to_retire(&mut conn, Utc::now(), 10)
            .await
            .unwrap()
            .is_empty()
    );
    let found = swarm_sandbox_slots::to_release(&mut conn, now, 10)
        .await
        .unwrap();
    assert_eq!(found, vec![last.clone()], "its open member is saved first");
    let releasing = swarm_sandbox_slots::begin_release(&mut conn, &last)
        .await
        .unwrap()
        .unwrap();
    let failed = swarm_sandbox_slots::fail_save(&mut conn, &releasing, "no room")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (failed.save_failures, failed.save_error.as_deref()),
        (1, Some("no room"))
    );
    assert!(
        swarm_sandbox_slots::fail_save(&mut conn, &releasing, "again")
            .await
            .unwrap()
            .is_none(),
        "a late failure of an earlier attempt counts nothing"
    );
    assert!(
        swarm_sandbox_slots::to_retire(&mut conn, Utc::now(), 10)
            .await
            .unwrap()
            .is_empty(),
        "a failed save keeps the pod"
    );
    assert!(
        swarm_sandbox_slots::finish_release(&mut conn, &sandbox, last.slot, failed.generation)
            .await
            .unwrap()
    );
    assert_eq!(
        swarm_sandbox_slots::to_retire(&mut conn, Utc::now(), 10)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        swarm_sandbox_slots::clear_pod(&mut conn, &swarm, &sandbox)
            .await
            .unwrap()
    );
    assert!(
        swarm_sandbox_slots::slots(&mut conn, &sandbox)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        swarm_sandbox_slots::to_retire(&mut conn, Utc::now(), 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_pod_near_its_end_takes_no_new_member_and_gives_its_slots_back() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut conn).await;
    swarm_sandbox_slots::declare(
        &mut conn,
        &swarm,
        Some(&json!({"class": "swarm-vm", "roles": ["builder"]})),
        Some(&json!({})),
    )
    .await
    .unwrap();
    let sandbox = pod(&mut conn, &swarm, 2).await;
    let a = member(&mut conn, &swarm, "builder-1").await;
    let b = member(&mut conn, &swarm, "builder-2").await;
    let held = bound(
        swarm_sandbox_slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
            .await
            .unwrap(),
    );
    let now = Utc::now();
    assert!(
        swarm_sandbox_slots::to_release(&mut conn, now, 10)
            .await
            .unwrap()
            .is_empty()
    );
    sqlx::query(
        "UPDATE sandboxes SET created_at = now() - interval '4 hours', \
         expires_at = now() + interval '10 minutes', state = 'ready'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        swarm_sandbox_slots::bind(&mut conn, &swarm, &sandbox, &b, "builder-2")
            .await
            .unwrap(),
        Bind::Draining
    );
    assert_eq!(
        swarm_sandbox_slots::to_release(&mut conn, now, 10)
            .await
            .unwrap(),
        vec![held.clone()]
    );
    let releasing = swarm_sandbox_slots::begin_release(&mut conn, &held)
        .await
        .unwrap()
        .unwrap();
    assert!(
        swarm_sandbox_slots::to_retire(&mut conn, now, 10)
            .await
            .unwrap()
            .is_empty()
    );
    swarm_sandbox_slots::finish_release(&mut conn, &sandbox, held.slot, releasing.generation)
        .await
        .unwrap();
    assert_eq!(
        swarm_sandbox_slots::to_retire(&mut conn, now, 10)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn failed_resets_drain_admissions_then_retire_only_after_other_holders_sync() {
    use swarm_sandbox_slots as slots;
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut conn).await;
    slots::declare(
        &mut conn,
        &swarm,
        Some(&json!({"class":"swarm-vm","roles":["builder"]})),
        Some(&json!({})),
    )
    .await
    .unwrap();
    let sandbox = pod(&mut conn, &swarm, 3).await;
    let a = member(&mut conn, &swarm, "builder-1").await;
    let b = member(&mut conn, &swarm, "builder-2").await;
    let c = member(&mut conn, &swarm, "builder-3").await;
    let first = bound(
        slots::bind(&mut conn, &swarm, &sandbox, &a, "builder-1")
            .await
            .unwrap(),
    );
    let active = bound(
        slots::bind(&mut conn, &swarm, &sandbox, &b, "builder-2")
            .await
            .unwrap(),
    );
    let mut attempt = slots::begin_release(&mut conn, &first)
        .await
        .unwrap()
        .unwrap();
    for n in 1..slots::RESET_FAILURE_LIMIT {
        assert_eq!(
            slots::fail_reset(&mut conn, &attempt).await.unwrap(),
            Some(n)
        );
        assert_eq!(slots::fail_reset(&mut conn, &attempt).await.unwrap(), None);
        assert!(
            !slots::finish_release(&mut conn, &sandbox, first.slot, attempt.generation)
                .await
                .unwrap()
        );
        let held = slots::held_by(&mut conn, &swarm, &a)
            .await
            .unwrap()
            .unwrap();
        attempt = slots::retry_release(&mut conn, &sandbox, first.slot, held.generation)
            .await
            .unwrap()
            .unwrap();
    }

    // Race the last failure against admission to a genuinely free slot.
    let mut other = PgConnection::connect(&url).await.unwrap();
    let mut tx = conn.begin().await.unwrap();
    assert_eq!(
        slots::fail_reset(&mut tx, &attempt).await.unwrap(),
        Some(slots::RESET_FAILURE_LIMIT)
    );
    let admission = slots::bind(&mut other, &swarm, &sandbox, &c, "builder-3");
    tokio::pin!(admission);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut admission)
            .await
            .is_err()
    );
    tx.commit().await.unwrap();
    assert_eq!(admission.await.unwrap(), Bind::Draining);
    let again = bound(
        slots::bind(&mut conn, &swarm, &sandbox, &b, "builder-2")
            .await
            .unwrap(),
    );
    assert_eq!(
        (again.slot, again.generation),
        (active.slot, active.generation)
    );
    let future = Utc::now() + ChronoDuration::hours(1);
    assert!(
        slots::to_release(&mut conn, future, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        slots::to_retire(&mut conn, future, 10)
            .await
            .unwrap()
            .is_empty()
    );
    let stuck = slots::held_by(&mut conn, &swarm, &a)
        .await
        .unwrap()
        .unwrap();
    assert!(
        slots::retry_release(&mut conn, &sandbox, stuck.slot, stuck.generation)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !slots::finish_release(&mut conn, &sandbox, stuck.slot, stuck.generation)
            .await
            .unwrap()
    );

    // A different holder is still syncing. Reclaiming a crashed sync many
    // times must never consume the reset budget or permit pod deletion.
    let mut syncing = slots::begin_release(&mut conn, &active)
        .await
        .unwrap()
        .unwrap();
    for _ in 0..=slots::RESET_FAILURE_LIMIT {
        let stale = syncing;
        syncing = slots::retry_release(&mut conn, &sandbox, stale.slot, stale.generation)
            .await
            .unwrap()
            .unwrap();
        assert!(
            slots::retry_release(&mut conn, &sandbox, stale.slot, stale.generation)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert!(
        slots::to_retire(&mut conn, future, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        slots::finish_release(&mut conn, &sandbox, syncing.slot, syncing.generation)
            .await
            .unwrap()
    );
    assert_eq!(
        slots::to_retire(&mut conn, Utc::now(), 10).await.unwrap(),
        vec![(swarm.clone(), ORG.to_owned(), sandbox.clone())]
    );
    assert!(slots::clear_pod(&mut conn, &swarm, &sandbox).await.unwrap());
    let next = pod(&mut conn, &swarm, 3).await;
    let fresh = bound(
        slots::bind(&mut conn, &swarm, &next, &c, "builder-3")
            .await
            .unwrap(),
    );
    assert_eq!(fresh.sandbox_id, next);
}

#[tokio::test]
async fn a_successful_reset_clears_failures_across_tenants() {
    use swarm_sandbox_slots as slots;
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut conn).await;
    let sandbox = pod(&mut conn, &swarm, 1).await;
    for i in 0..=slots::RESET_FAILURE_LIMIT {
        let alias = format!("builder-{i}");
        let id = member(&mut conn, &swarm, &alias).await;
        let held = bound(
            slots::bind(&mut conn, &swarm, &sandbox, &id, &alias)
                .await
                .unwrap(),
        );
        let release = slots::begin_release(&mut conn, &held)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            slots::fail_reset(&mut conn, &release).await.unwrap(),
            Some(1)
        );
        let failed = slots::held_by(&mut conn, &swarm, &id)
            .await
            .unwrap()
            .unwrap();
        let retry = slots::retry_release(&mut conn, &sandbox, failed.slot, failed.generation)
            .await
            .unwrap()
            .unwrap();
        assert!(
            slots::finish_release(&mut conn, &sandbox, retry.slot, retry.generation)
                .await
                .unwrap()
        );
    }
}

#[tokio::test]
async fn legacy_releases_clear_partial_failures_but_cannot_touch_exhausted_slots() {
    use swarm_sandbox_slots as slots;
    // Keep the pre-0137 statements here. The current helpers already
    // enforce the budget and would mask a missing database fence.
    const RETRY: &str =
        "UPDATE swarm_sandbox_slots SET generation = generation + 1, updated_at = now()
        WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'releasing'
        RETURNING generation";
    const FINISH: &str = "UPDATE swarm_sandbox_slots SET state = 'free', session_id = NULL,
        alias = NULL, updated_at = now()
        WHERE sandbox_id = $1 AND slot = $2 AND generation = $3 AND state = 'releasing'";

    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let swarm = swarm(&mut conn).await;
    let sandbox = pod(&mut conn, &swarm, slots::RESET_FAILURE_LIMIT).await;
    for failures in 1..=slots::RESET_FAILURE_LIMIT {
        let slot = failures - 1;
        sqlx::query(
            "UPDATE swarm_sandbox_slots SET state = 'releasing', session_id = $3,
            reset_failures = $4 WHERE sandbox_id = $1 AND slot = $2",
        )
        .bind(&sandbox)
        .bind(slot)
        .bind(ulid())
        .bind(failures)
        .execute(&mut conn)
        .await
        .unwrap();
        let exhausted = failures == slots::RESET_FAILURE_LIMIT;
        let retry = sqlx::query_scalar::<_, i64>(RETRY)
            .bind(&sandbox)
            .bind(slot)
            .bind(0_i64)
            .fetch_optional(&mut conn)
            .await
            .unwrap();
        assert_eq!(retry, (!exhausted).then_some(1));
        let generation = retry.unwrap_or(0);
        let finish = sqlx::query(FINISH)
            .bind(&sandbox)
            .bind(slot)
            .bind(generation)
            .execute(&mut conn)
            .await
            .unwrap();
        assert_eq!(finish.rows_affected(), u64::from(!exhausted));
        let row: (String, i64, i32) = sqlx::query_as(
            "SELECT state, generation, reset_failures FROM swarm_sandbox_slots
             WHERE sandbox_id = $1 AND slot = $2",
        )
        .bind(&sandbox)
        .bind(slot)
        .fetch_one(&mut conn)
        .await
        .unwrap();
        if exhausted {
            assert_eq!(row, ("releasing".into(), 0, failures));
        } else {
            assert_eq!(row, ("free".into(), 1, 0));
        }
    }
    assert!(slots::clear_pod(&mut conn, &swarm, &sandbox).await.unwrap());
}

#[tokio::test]
async fn old_binding_writes_and_stale_acknowledgements_cannot_erase_a_loss() {
    use swarm_sandbox_slots as slots;
    let (_db, url) = fresh().await;
    let mut c = PgConnection::connect(&url).await.unwrap();
    let sw = swarm(&mut c).await;
    let sandbox = pod(&mut c, &sw, 1).await;
    let a = member(&mut c, &sw, "a").await;
    let b = member(&mut c, &sw, "b").await;
    let mut slot = bound(slots::bind(&mut c, &sw, &sandbox, &a, "a").await.unwrap());
    let mut versions = Vec::new();
    for _ in 0..2 {
        slot.marker_binding = Some(slot.generation);
        assert!(
            slots::prepared_workspace(&mut c, &slot, true)
                .await
                .unwrap()
        );
        slot = slots::lose_workspace(&mut c, &slot).await.unwrap().unwrap();
        assert!(!slot.prepared && slot.marker_binding.is_none());
        versions.push(
            slots::workspace_loss(&mut c, &sw, &a)
                .await
                .unwrap()
                .unwrap()
                .0,
        );
    }
    slot.marker_binding = Some(slot.generation);
    assert!(
        slots::prepared_workspace(&mut c, &slot, false)
            .await
            .unwrap()
    );
    assert_ne!(versions[0], versions[1]);
    assert!(
        !slots::deliver_loss(&mut c, &slot, &versions[0])
            .await
            .unwrap()
    );
    sqlx::query(
        "UPDATE swarm_sandbox_slots SET prepared=false,generation=generation+1 WHERE sandbox_id=$1",
    )
    .bind(&sandbox)
    .execute(&mut c)
    .await
    .unwrap();
    let mut held = slots::held_by(&mut c, &sw, &a).await.unwrap().unwrap();
    assert!(held.marker_binding.is_none());
    held.marker_binding = Some(held.generation);
    assert!(
        slots::prepared_workspace(&mut c, &held, true)
            .await
            .unwrap()
    );
    let release = slots::begin_release(&mut c, &held).await.unwrap().unwrap();
    assert_eq!(release.marker_binding, held.marker_binding);
    assert_ne!(release.generation, held.generation);
    sqlx::query("UPDATE swarm_sandbox_slots SET state='free',session_id=NULL,alias=NULL WHERE sandbox_id=$1").bind(&sandbox).execute(&mut c).await.unwrap();
    assert!(
        slots::slots(&mut c, &sandbox).await.unwrap()[0]
            .marker_binding
            .is_none()
    );
    bound(slots::bind(&mut c, &sw, &sandbox, &b, "b").await.unwrap());
    assert!(
        slots::workspace_loss(&mut c, &sw, &b)
            .await
            .unwrap()
            .is_none()
    );
    assert!(slots::clear_pod(&mut c, &sw, &sandbox).await.unwrap());
    assert_eq!(
        slots::workspace_loss(&mut c, &sw, &a)
            .await
            .unwrap()
            .unwrap()
            .0,
        versions[1]
    );
}
