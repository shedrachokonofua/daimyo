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

/// Lease-group capacity waiters (`scope_kind = 'group'`) belong to turns or
/// app places, never machine instances, and hold at most one slot per turn or
/// key. They are excluded from the wait-for graph so `detect_deadlocks` neither
/// scans `waiting * held` capacity pairs nor emits phantom edges.
#[tokio::test]
async fn wait_edges_excludes_group_capacity_waiters() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    for m in ["m1", "m2"] {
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
    assert_eq!(
        daimyo_store::leases::acquire(&mut conn, &ask("o1", "m1", "repo/main"))
            .await
            .unwrap()
            .status,
        "held"
    );
    assert_eq!(
        daimyo_store::leases::acquire(&mut conn, &ask("o2", "m2", "repo/main"))
            .await
            .unwrap()
            .status,
        "waiting"
    );
    for (id, key, number, status) in [
        ("place:acme/cicada/a", "a", 1_i64, "held"),
        ("place:acme/cicada/b", "b", 2_i64, "waiting"),
    ] {
        sqlx::query(
            "INSERT INTO leases (id, org_id, scope_kind, scope_id, resource, mode,
                 holder_instance, holder_key, project, holder_name, release_on, status, number)
             VALUES ($1, 'acme', 'group', 'cicada-agents', 'cicada-agents', 'capacity',
                 $1, $2, 'cicada', 'place', 'run', $3, $4)",
        )
        .bind(id)
        .bind(key)
        .bind(status)
        .bind(number)
        .execute(&mut conn)
        .await
        .unwrap();
    }
    let edges = daimyo_store::leases::wait_edges(&mut conn, Some("acme"))
        .await
        .unwrap();
    assert_eq!(edges, [("m2".into(), "m1".into(), "repo/main".into())]);
    let all = daimyo_store::leases::wait_edges(&mut conn, None)
        .await
        .unwrap();
    assert_eq!(all, [("m2".into(), "m1".into(), "repo/main".into())]);
}

fn settle_commit(
    version: i64,
    item: &str,
    outbox: Vec<(i32, serde_json::Value)>,
) -> machines::Commit {
    machines::Commit {
        expected_version: version,
        snapshot: json!({"state": "b"}),
        state: "b".into(),
        status: "active".into(),
        from_state: "a".into(),
        handler: Some(0),
        settled: vec![machines::Settle {
            id: item.to_owned(),
            status: "consumed".into(),
            reason: None,
        }],
        effects: json!([]),
        outbox,
        timers: vec![],
        data: json!({}),
        trace: json!([]),
        trace_dropped: 0,
        needs_pump: false,
    }
}

/// Applies an outboxed `deliver` as the engine does: its dedupe key keeps
/// a repeat from delivering twice.
async fn apply(
    conn: &mut PgConnection,
    e: &machines::EffectRow,
) -> daimyo_store::Result<machines::Receipt> {
    let mut item = message(e.effect["dedupe"].as_str().unwrap());
    item.kind = "signal".into();
    let target = e.effect["instance"].as_str().unwrap();
    Ok(machines::deliver(conn, target, "acme", &item)
        .await
        .unwrap())
}

async fn count(conn: &mut PgConnection, sql: &'static str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(conn).await.unwrap()
}

/// INV-INBOX-1 under real concurrency: two pumps decide on the same read of
/// an instance; exactly one commit wins the version compare-and-swap, so
/// the item is settled, journaled and its effects outboxed once.
#[tokio::test]
async fn two_pumps_deciding_on_one_version_commit_once() {
    let (_db, url) = fresh().await;
    let mut setup = PgConnection::connect(&url).await.unwrap();
    instance(&mut setup, "m1").await;
    let item = machines::deliver(&mut setup, "m1", "acme", &message("k"))
        .await
        .unwrap()
        .id;
    let read = machines::get(&mut setup, "m1").await.unwrap().unwrap();

    let effect = json!({"effect": "emit", "name": "once"});
    let mut tasks = Vec::new();
    for _ in 0..2 {
        let (url, read, item, effect) = (url.clone(), read.clone(), item.clone(), effect.clone());
        tasks.push(tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            let mut tx = conn.begin().await.unwrap();
            let c = settle_commit(read.version, &item, vec![(0, effect)]);
            let won = machines::commit(&mut tx, &read, &c).await;
            tx.commit().await.unwrap();
            won.is_ok()
        }));
    }
    let mut wins = 0;
    for t in tasks {
        wins += usize::from(t.await.unwrap());
    }
    assert_eq!(wins, 1, "one commit wins the compare-and-swap");
    assert_eq!(
        count(
            &mut setup,
            "SELECT count(*) FROM machine_journal WHERE instance_id = 'm1'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &mut setup,
            "SELECT count(*) FROM machine_effects WHERE instance_id = 'm1'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &mut setup,
            "SELECT count(*) FROM machine_inbox WHERE instance_id = 'm1' AND status = 'consumed'"
        )
        .await,
        1
    );
}

/// INV-INBOX-6, fault injected: the engine dies after a decision commits
/// and again in the middle of dispatching its effect. The effect is still
/// pending, the next dispatch applies it, and applying it once more (an
/// at-least-once retry) delivers nothing new.
#[tokio::test]
async fn an_outboxed_delivery_survives_crashes_and_applies_once() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    instance(&mut conn, "m1").await;
    instance(&mut conn, "m2").await;
    let item = machines::deliver(&mut conn, "m1", "acme", &message("k"))
        .await
        .unwrap()
        .id;
    let read = machines::get(&mut conn, "m1").await.unwrap().unwrap();
    let effect = json!({"effect": "deliver", "instance": "m2", "dedupe": "machine:m1:1:0"});
    machines::commit(
        &mut conn,
        &read,
        &settle_commit(read.version, &item, vec![(0, effect)]),
    )
    .await
    .unwrap();
    // Crash 1: nothing dispatched after the commit.

    // Crash 2: claimed and applied, then the transaction dies.
    {
        let mut tx = conn.begin().await.unwrap();
        let effects = machines::claim_effects(&mut tx, None, 64).await.unwrap();
        assert_eq!(effects.len(), 1);
        apply(&mut tx, &effects[0]).await.unwrap();
        drop(tx);
    }
    assert_eq!(
        count(
            &mut conn,
            "SELECT count(*) FROM machine_inbox WHERE instance_id = 'm2'"
        )
        .await,
        0,
        "the crashed dispatch left nothing behind"
    );

    // The next dispatch replays it.
    let mut tx = conn.begin().await.unwrap();
    let effects = machines::claim_effects(&mut tx, None, 64).await.unwrap();
    assert_eq!(effects.len(), 1, "the effect is still pending");
    let receipt = apply(&mut tx, &effects[0]).await.unwrap();
    assert!(!receipt.duplicate);
    machines::finish_effect(&mut tx, effects[0].id, Ok(json!({"item": receipt.id})), 3)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    // A retry of an effect already applied is idempotent.
    let again = apply(&mut conn, &effects[0]).await.unwrap();
    assert!(again.duplicate);
    assert_eq!(again.id, receipt.id);
    assert_eq!(
        count(
            &mut conn,
            "SELECT count(*) FROM machine_inbox WHERE instance_id = 'm2'"
        )
        .await,
        1
    );
    let mut tx = conn.begin().await.unwrap();
    assert!(
        machines::claim_effects(&mut tx, None, 64)
            .await
            .unwrap()
            .is_empty()
    );
}

/// INV-INBOX-6: an effect failing at every attempt is settled `failed` at
/// the cap, never retried forever.
#[tokio::test]
async fn a_failing_effect_is_settled_failed_at_the_attempt_cap() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    instance(&mut conn, "m1").await;
    let item = machines::deliver(&mut conn, "m1", "acme", &message("k"))
        .await
        .unwrap()
        .id;
    let read = machines::get(&mut conn, "m1").await.unwrap().unwrap();
    machines::commit(
        &mut conn,
        &read,
        &settle_commit(read.version, &item, vec![(0, json!({"effect": "emit"}))]),
    )
    .await
    .unwrap();
    for attempt in 1..=3 {
        let mut tx = conn.begin().await.unwrap();
        let effects = machines::claim_effects(&mut tx, None, 64).await.unwrap();
        assert_eq!(effects.len(), 1, "attempt {attempt} still finds it");
        machines::finish_effect(&mut tx, effects[0].id, Err("down".into()), 3)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let mut tx = conn.begin().await.unwrap();
    assert!(
        machines::claim_effects(&mut tx, None, 64)
            .await
            .unwrap()
            .is_empty()
    );
    drop(tx);
    let left = machines::unapplied_effects(&mut conn, "m1").await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].2, "failed");
    assert_eq!(left[0].3.as_deref(), Some("down"));
}

/// INV-LEASE-5 under real concurrency: a fenced write and a release race
/// on one lease. Write first: the release waits for the write to commit.
/// Release first: the write waits, re-reads the row and is refused.
#[tokio::test]
async fn a_fenced_write_and_a_release_race_without_a_zombie_write() {
    use daimyo_store::leases;
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    instance(&mut conn, "m1").await;
    let ask = |id: &str| leases::Request {
        id: id.into(),
        org_id: "acme".into(),
        scope_kind: "org".into(),
        scope_id: "acme".into(),
        resource: "repo/main".into(),
        mode: "exclusive".into(),
        capacity: None,
        holder_instance: "m1".into(),
        holder_name: id.into(),
        release_on: "run".into(),
        ttl_secs: None,
    };

    // The write holds the fence: the release waits for it.
    let token = leases::acquire(&mut conn, &ask("l1"))
        .await
        .unwrap()
        .fencing_token
        .unwrap();
    let mut writer = PgConnection::connect(&url).await.unwrap();
    let mut write = writer.begin().await.unwrap();
    assert!(
        leases::lock_fence(&mut write, "acme", "repo/main", token)
            .await
            .unwrap()
    );
    let releasing = {
        let url = url.clone();
        tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            leases::release(&mut conn, "m1", Some("l1"), None)
                .await
                .unwrap()
                .len()
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!releasing.is_finished(), "the release waits for the write");
    write.commit().await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), releasing)
            .await
            .expect("then releases")
            .unwrap(),
        1
    );

    // The release goes first: the write behind it is refused.
    let token = leases::acquire(&mut conn, &ask("l2"))
        .await
        .unwrap()
        .fencing_token
        .unwrap();
    let mut releaser = PgConnection::connect(&url).await.unwrap();
    let mut release = releaser.begin().await.unwrap();
    leases::release(&mut release, "m1", Some("l2"), None)
        .await
        .unwrap();
    let writing = {
        let url = url.clone();
        tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            let mut tx = conn.begin().await.unwrap();
            leases::lock_fence(&mut tx, "acme", "repo/main", token)
                .await
                .unwrap()
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!writing.is_finished(), "the write waits for the release");
    release.commit().await.unwrap();
    assert!(
        !tokio::time::timeout(Duration::from_secs(5), writing)
            .await
            .expect("then decides")
            .unwrap(),
        "a write behind a release is refused"
    );
}

/// The git proxy's lease fence (§10.3): a held lease names its holder's
/// host; a stale token, a released lease or another resource names none.
#[tokio::test]
async fn a_fence_names_the_host_of_the_instance_holding_it() {
    use daimyo_store::leases;
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    instance(&mut conn, "m1").await;
    let ask = |id: &str| leases::Request {
        id: id.into(),
        org_id: "acme".into(),
        scope_kind: "org".into(),
        scope_id: "acme".into(),
        resource: "git/so/app/cicada/a-1".into(),
        mode: "exclusive".into(),
        capacity: None,
        holder_instance: "m1".into(),
        holder_name: id.into(),
        release_on: "run".into(),
        ttl_secs: None,
    };
    let token = leases::acquire(&mut conn, &ask("l1"))
        .await
        .unwrap()
        .fencing_token
        .unwrap();
    assert_eq!(
        leases::fence_holder(&mut conn, "acme", "git/so/app/cicada/a-1", token)
            .await
            .unwrap(),
        Some(("session".to_owned(), "s-m1".to_owned()))
    );
    for (org, resource, fence) in [
        ("acme", "git/so/app/cicada/a-1", token + 1),
        ("acme", "git/so/app/cicada/a-2", token),
        ("other", "git/so/app/cicada/a-1", token),
    ] {
        assert_eq!(
            leases::fence_holder(&mut conn, org, resource, fence)
                .await
                .unwrap(),
            None,
            "{org} {resource} {fence}"
        );
    }
    // A swarm sandbox exec of the hosting session is fenced by exactly the
    // exclusive leases its instances hold.
    assert_eq!(
        leases::held_by_session(&mut conn, "acme", "s-m1")
            .await
            .unwrap(),
        [("git/so/app/cicada/a-1".to_owned(), token)]
    );
    let shared = leases::acquire(
        &mut conn,
        &leases::Request {
            resource: "cache/cargo".into(),
            mode: "shared".into(),
            ..ask("l2")
        },
    )
    .await
    .unwrap();
    assert_eq!(shared.status, "held");
    assert_eq!(
        leases::held_by_session(&mut conn, "acme", "s-m1")
            .await
            .unwrap()
            .len(),
        1,
        "a shared lease fences nothing"
    );
    for (org, session) in [("acme", "s-other"), ("other", "s-m1")] {
        assert!(
            leases::held_by_session(&mut conn, org, session)
                .await
                .unwrap()
                .is_empty(),
            "{org} {session}"
        );
    }
    leases::release(&mut conn, "m1", Some("l1"), None)
        .await
        .unwrap();
    assert_eq!(
        leases::fence_holder(&mut conn, "acme", "git/so/app/cicada/a-1", token)
            .await
            .unwrap(),
        None
    );
    assert!(
        leases::held_by_session(&mut conn, "acme", "s-m1")
            .await
            .unwrap()
            .is_empty(),
        "a released lease fences nothing"
    );
}

/// The board window a machine and the pool scaler read keeps every unsettled
/// item however long the board's settled history grows; only history is
/// bounded, newest kept.
#[tokio::test]
async fn the_board_window_keeps_every_unsettled_item() {
    use daimyo_store::swarms::{self, NewSwarm, NewSwarmItem};
    use daimyo_types::ids::{OrgName, ProjectName, SwarmId, SwarmItemId};
    use daimyo_types::swarm::SwarmItemStatus;

    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let swarm: SwarmId = ulid::Ulid::generate().to_string().parse().unwrap();
    swarms::insert(
        &mut conn,
        &NewSwarm {
            id: swarm.clone(),
            org: OrgName::new("acme").unwrap(),
            project: ProjectName::new("default").unwrap(),
            owner: "user:u".to_owned(),
            ttl_s: None,
            expires_at: None,
            budget_usd: None,
            member_turn_budget_usd: None,
            max_hops: 6,
            max_members: 8,
            max_concurrent_sessions: None,
            approvers: Vec::new(),
            metadata: json!({}),
            swarm_key: None,
        },
    )
    .await
    .unwrap();
    let mut add = async |title: &str, status: SwarmItemStatus| {
        let id: SwarmItemId = ulid::Ulid::generate().to_string().parse().unwrap();
        swarms::insert_item(
            &mut conn,
            &NewSwarmItem {
                id: id.clone(),
                swarm_id: swarm.clone(),
                org: OrgName::new("acme").unwrap(),
                title: title.to_owned(),
                description: String::new(),
                status,
                assignee: None,
                created_by: "owner".to_owned(),
                blocked_by: vec![],
                wake_on_unblock: true,
                metadata: json!({}),
                input: None,
                result_schema: None,
                item_key: None,
                item_group: Some("g".to_owned()),
            },
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
        id.to_string()
    };
    // The oldest item is still being worked on; history piles up after it.
    let oldest_open = add("oldest open", SwarmItemStatus::InProgress).await;
    for n in 0..5 {
        add(&format!("done {n}"), SwarmItemStatus::Done).await;
    }
    let newest_open = add("newest open", SwarmItemStatus::Open).await;

    let window = machines::board_brief(&mut conn, swarm.as_str(), 2)
        .await
        .unwrap();
    let titles: Vec<&str> = window.iter().map(|i| i.title.as_str()).collect();
    assert_eq!(titles, ["oldest open", "done 3", "done 4", "newest open"]);
    assert_eq!(window.first().unwrap().id, oldest_open);
    assert_eq!(window.last().unwrap().id, newest_open);
}

#[tokio::test]
async fn read_claims_follow_their_timeout_and_writes_keep_the_full_lease() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    instance(&mut conn, "m").await;
    let mut tx = conn.begin().await.unwrap();
    for call in [
        json!({"effect":"call","request":{"method":"GET"},"timeoutSecs":30}),
        json!({"effect":"call","request":{"method":"GET"},"timeoutSecs":300}),
        json!({"effect":"call","request":{"method":"POST"},"timeoutSecs":30,"idempotent":true}),
        json!({"effect":"call","request":{"tool":"write"},"timeoutSecs":30}),
        json!({"effect":"call","request":{"method":"GET"}}),
    ] {
        machines::push_effect(&mut tx, "m", "acme", 1, &call)
            .await
            .unwrap();
    }
    let claimed = machines::claim_calls(&mut tx, 5, Duration::from_secs(330))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 5);
    let leases: Vec<i32> = sqlx::query_scalar(
        "SELECT extract(epoch FROM claimed_until - now())::int FROM machine_effects ORDER BY id",
    )
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    assert_eq!(leases, [60, 330, 330, 330, 330]);
}

#[tokio::test]
async fn lost_claims_fence_late_results_and_pause_unverified_mutations() {
    use daimyo_store::execution;
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    instance(&mut conn, "m").await;
    let cut = execution::boundary(&mut conn, "m").await.unwrap().unwrap();
    let checkpoint = execution::checkpoint(&mut conn, "m", &cut).await.unwrap();
    assert_eq!(
        execution::recorded(&mut conn, "m", checkpoint)
            .await
            .unwrap()
            .unwrap()["snapshot"]["state"],
        "a"
    );
    for method in ["GET", "POST"] {
        machines::push_effect(
            &mut conn,
            "m",
            "acme",
            1,
            &json!({"effect":"call","request":{"method":method,"body":"private payload"}}),
        )
        .await
        .unwrap();
    }
    let claims = machines::claim_calls(&mut conn, 2, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(claims.len(), 2);
    let mut replay = machines::claim_calls(&mut conn, 2, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(replay.len(), 1);
    let safe = replay.pop().unwrap();
    assert_eq!(safe.effect["request"]["method"], "GET");
    for old in &claims {
        assert!(
            !machines::finish_call(&mut conn, old, &json!({}), None)
                .await
                .unwrap()
        );
        machines::retry_call(&mut conn, old, "late", Duration::ZERO)
            .await
            .unwrap();
    }
    assert!(
        machines::finish_call(&mut conn, &safe, &json!({}), None)
            .await
            .unwrap()
    );
    assert!(execution::boundary(&mut conn, "m").await.unwrap().is_none());
    let history = execution::history(&mut conn, "m", 0).await.unwrap();
    assert!(!history.to_string().contains("private payload"));
    let paused = claims.iter().find(|c| c.reconcile).unwrap();
    // A pre-migration worker knows only the deadline and backoff.
    let legacy = sqlx::query(
        "UPDATE machine_effects SET claimed_until=now()+interval '1 minute', attempts=attempts+1
         WHERE id=$1 AND status='pending' AND (claimed_until IS NULL OR claimed_until<now())
         AND (not_before IS NULL OR not_before<=now())",
    )
    .bind(paused.id)
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(legacy.rows_affected(), 0);
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT not_before IS NULL OR not_before <= now() FROM machine_effects WHERE id=$1",
        )
        .bind(paused.id)
        .fetch_one(&mut conn)
        .await
        .unwrap()
    );
    assert_eq!(history["uncertain"], json!([paused.id]));
    assert!(
        machines::claim_calls(&mut conn, 2, Duration::ZERO)
            .await
            .unwrap()
            .is_empty()
    );
    let mut tx = conn.begin().await.unwrap();
    execution::reconcile(&mut tx, "m", paused.id, true, "operator", "verified")
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(
        execution::history(&mut conn, "m", 0).await.unwrap(),
        history
    );
    execution::reconcile(&mut conn, "m", paused.id, true, "operator", "verified")
        .await
        .unwrap();
    assert!(
        execution::reconcile(&mut conn, "m", paused.id, true, "operator", "duplicate")
            .await
            .is_err()
    );
    assert!(execution::boundary(&mut conn, "m").await.unwrap().is_some());
}

#[tokio::test]
async fn a_stop_registered_while_a_call_is_locked_fences_completion_and_retry() {
    let (_db, url) = fresh().await;
    let mut worker = PgConnection::connect(&url).await.unwrap();
    let mut closer = PgConnection::connect(&url).await.unwrap();
    instance(&mut worker, "m").await;
    machines::push_effect(
        &mut worker,
        "m",
        "acme",
        1,
        &json!({"effect":"call","request":{"method":"POST"}}),
    )
    .await
    .unwrap();
    let claim = machines::claim_calls(&mut worker, 1, Duration::from_secs(60))
        .await
        .unwrap()
        .remove(0);

    // Hold the row so the closer commits a stop but must defer settlement.
    let mut tx = worker.begin().await.unwrap();
    sqlx::query("SELECT id FROM machine_effects WHERE id=$1 FOR UPDATE")
        .bind(claim.id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    machines::cancel_dispatch(&mut closer, "m", None)
        .await
        .unwrap();
    for error in [None, Some("refused")] {
        assert!(
            !machines::finish_call(&mut tx, &claim, &json!({}), error)
                .await
                .unwrap()
        );
    }
    machines::retry_call(&mut tx, &claim, "late", Duration::ZERO)
        .await
        .unwrap();
    let untouched: bool = sqlx::query_scalar(
        "SELECT status='pending' AND claimed_until IS NOT NULL AND error IS NULL
         AND NOT uncertain AND NOT dispatch_canceled FROM machine_effects WHERE id=$1",
    )
    .bind(claim.id)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert!(untouched);
    tx.commit().await.unwrap();
    assert!(machines::settle_stops(&mut closer, None).await.unwrap());
    let history = daimyo_store::execution::history(&mut closer, "m", 0)
        .await
        .unwrap();
    assert_eq!(history["uncertain"], json!([claim.id]));
}

#[tokio::test]
async fn role_pool_and_renewal_pages_advance_without_any_member_changing() {
    use daimyo_store::{swarm_persistence, swarm_roles};
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    sqlx::query(
        "INSERT INTO swarms (id, org_id, project, owner, state, persistent, roles, roles_principal)
        SELECT 's' || lpad(i::text,3,'0'), 'acme','p','user:test','open',true,
        '{\"pool\":{}}', '{}' FROM generate_series(1,70) i",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query("INSERT INTO machine_instances (id,org_id,project,host_kind,host_id,def,def_hash,snapshot,state,principal,roles)
        SELECT 'm'||id,org_id,project,'swarm',id,'{}','h','{}','a','{}','{\"team\":{}}' FROM swarms
        WHERE id <> 's001'")
        .execute(&mut conn).await.unwrap();
    let mut after = Default::default();
    let mut seen = std::collections::BTreeSet::new();
    loop {
        let rows = swarm_roles::active(&mut conn, &after, 64).await.unwrap();
        if rows.is_empty() {
            break;
        }
        for row in rows {
            after = (row.swarm, row.machine);
            assert!(seen.insert(after.clone()));
        }
    }
    assert_eq!(seen.len(), 139);
    assert!(seen.contains(&("s070".into(), true)));
    for i in 0..33 {
        swarm_persistence::record_member(
            &mut conn,
            "s070",
            "acme",
            &format!("m{i:02}"),
            &json!({}),
            &json!({}),
        )
        .await
        .unwrap();
    }
    let first = swarm_persistence::gaps(&mut conn, &Default::default(), 32)
        .await
        .unwrap();
    let last = first.last().unwrap();
    let rest = swarm_persistence::gaps(&mut conn, &(last.0.clone(), last.1.clone()), 32)
        .await
        .unwrap();
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].1, "m32");
}

#[tokio::test]
async fn workflow_chain_leases_survive_handoff_rollback_and_release_once_at_each_real_end() {
    use daimyo_store::leases::{acquire_for_run, acquire_for_workflow};
    use daimyo_types::crd::WorkflowLeaseRelease::Chain;
    let (_db, url) = fresh().await;
    let mut c = PgConnection::connect(&url).await.unwrap();
    for end in ["succeeded", "failed", "timed_out", "canceled"] {
        let old = format!("old-{end}");
        let next = format!("new-{end}");
        sqlx::query("INSERT INTO workflow_runs(id,org_id,project,workflow,generation,input,state,trigger,principal)
           VALUES($1,'acme','default','deploy',1,'{}','running','{}','owner'),
                 ($2,'acme','default','deploy',1,'{}','pending','{}','owner')")
           .bind(&old).bind(&next).execute(&mut c).await.unwrap();
        let mut tx = c.begin().await.unwrap();
        let held = acquire_for_workflow(&mut tx, &old, "protect", "repo", Chain)
            .await
            .unwrap()
            .unwrap();
        let local = acquire_for_run(&mut tx, &old, "local", "scratch")
            .await
            .unwrap()
            .unwrap();
        tx.commit().await.unwrap();
        // The exact state change made by a pre-0142 writer is sufficient.
        let handoff = "UPDATE workflow_runs SET state='continued',successor_run_id=$2 WHERE id=$1";
        let mut tx = c.begin().await.unwrap();
        sqlx::query(handoff)
            .bind(&old)
            .bind(&next)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.rollback().await.unwrap();
        let owner: String = sqlx::query_scalar("SELECT holder_run_id FROM leases WHERE id=$1")
            .bind(&held.id)
            .fetch_one(&mut c)
            .await
            .unwrap();
        assert_eq!(owner, old);
        sqlx::query(handoff)
            .bind(&old)
            .bind(&next)
            .execute(&mut c)
            .await
            .unwrap();
        let notice = "SELECT count(*) FROM workflow_lease_releases WHERE lease_id=$1";
        assert_eq!(
            sqlx::query_scalar::<_, i64>(notice)
                .bind(&local.id)
                .fetch_one(&mut c)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(notice)
                .bind(&held.id)
                .fetch_one(&mut c)
                .await
                .unwrap(),
            0
        );
        let mut tx = c.begin().await.unwrap();
        sqlx::query("UPDATE workflow_runs SET state='running' WHERE id=$1")
            .bind(&next)
            .execute(&mut *tx)
            .await
            .unwrap();
        let resumed = acquire_for_workflow(&mut tx, &next, "protect", "repo", Chain)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.id, held.id);
        assert_eq!(resumed.fencing_token, held.fencing_token);
        assert!(
            acquire_for_run(&mut tx, &next, "protect", "repo")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            acquire_for_workflow(&mut tx, &next, "protect", "other", Chain)
                .await
                .unwrap()
                .is_none()
        );
        sqlx::query("UPDATE workflow_runs SET state=$2 WHERE id=$1")
            .bind(&next)
            .bind(end)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>(notice)
                .bind(&held.id)
                .fetch_one(&mut c)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM leases WHERE holder_run_id IS NOT NULL"
            )
            .fetch_one(&mut c)
            .await
            .unwrap(),
            0
        );
    }
}

async fn swarm_instance(conn: &mut PgConnection, id: &str, host_id: &str, def: serde_json::Value) {
    assert!(
        machines::insert(
            conn,
            &NewInstance {
                id: id.to_owned(),
                org_id: "acme".into(),
                project: "default".into(),
                host_kind: "swarm".into(),
                host_id: host_id.to_owned(),
                def,
                def_hash: "h".into(),
                revision: None,
                snapshot: json!({"state": "waiting"}),
                state: "waiting".into(),
                ceiling: json!({}),
                principal: json!({}),
            },
        )
        .await
        .unwrap()
    );
}

#[tokio::test]
async fn deliver_swarm_event_gates_unhandled_external_lifecycle_events() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();

    // No external handlers at all: swarm.idle and swarm.state are dropped,
    // while board events still land.
    let no_ext = json!({
        "initial": "waiting",
        "states": {
            "waiting": {"on": [{"event": {"kind": "board", "name": "done"}}]}
        }
    });
    swarm_instance(&mut conn, "m-no-ext", "sw-no-ext", no_ext).await;
    machines::deliver_swarm_event(
        &mut conn,
        "sw-no-ext",
        "acme",
        "swarm.idle",
        "engine",
        "engine",
        &json!({"settledSpendUsd": 0.1}),
        1,
    )
    .await
    .unwrap();
    machines::deliver_swarm_event(
        &mut conn,
        "sw-no-ext",
        "acme",
        "swarm.state",
        "owner",
        "user",
        &json!({"state": "closing"}),
        2,
    )
    .await
    .unwrap();
    machines::deliver_swarm_event(
        &mut conn,
        "sw-no-ext",
        "acme",
        "swarm.item",
        "worker",
        "member",
        &json!({"action": "updated", "item": {"status": "done"}}),
        3,
    )
    .await
    .unwrap();
    let got: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT kind, name FROM machine_inbox WHERE instance_id = 'm-no-ext' ORDER BY seq",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(got, vec![("board".to_owned(), Some("done".to_owned()))]);

    // External handlers in a non-initial state still receive matching events,
    // including glob patterns like `swarm.*`, and skip unmatched ones.
    let deferred_ext = json!({
        "initial": "waiting",
        "states": {
            "waiting": {"messages": "defer", "on": [{"event": {"kind": "signal", "name": "go"}, "to": "listening"}]},
            "listening": {"on": [
                {"event": {"kind": "external", "name": "idle"}},
                {"event": {"kind": "external", "name": "swarm.*"}}
            ]}
        }
    });
    swarm_instance(&mut conn, "m-ext", "sw-ext", deferred_ext).await;
    machines::deliver_swarm_event(
        &mut conn,
        "sw-ext",
        "acme",
        "swarm.idle",
        "engine",
        "engine",
        &json!({"settledSpendUsd": 0.2}),
        1,
    )
    .await
    .unwrap();
    machines::deliver_swarm_event(
        &mut conn,
        "sw-ext",
        "acme",
        "swarm.state",
        "owner",
        "user",
        &json!({"state": "closed"}),
        2,
    )
    .await
    .unwrap();
    let got: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT kind, name FROM machine_inbox WHERE instance_id = 'm-ext' ORDER BY seq",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        got,
        vec![
            ("external".to_owned(), Some("idle".to_owned())),
            ("external".to_owned(), Some("swarm.closed".to_owned())),
        ]
    );
}

#[tokio::test]
async fn migration_0165_settles_only_stranded_unhandled_external_rows() {
    let (_db, url) = fresh().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();

    let deliver_ext = async |conn: &mut PgConnection, id: &str, inst: &str, name: &str| {
        machines::deliver(
            conn,
            inst,
            "acme",
            &NewItem {
                id: id.to_owned(),
                kind: "external".into(),
                name: Some(name.to_owned()),
                payload: json!({}),
                author_kind: "engine".into(),
                trust: "private".into(),
                sender: None,
                hop: 0,
                dedupe_key: None,
            },
        )
        .await
        .unwrap();
    };

    swarm_instance(
        &mut conn,
        "m-unhandled",
        "sw-1",
        json!({"initial": "w", "states": {"w": {"on": []}}}),
    )
    .await;
    deliver_ext(&mut conn, "u-idle", "m-unhandled", "idle").await;
    deliver_ext(&mut conn, "u-swarm", "m-unhandled", "swarm.closing").await;
    deliver_ext(&mut conn, "u-gitlab", "m-unhandled", "gitlab").await;
    deliver_ext(&mut conn, "u-close-active", "m-unhandled", "closing").await;

    swarm_instance(
        &mut conn,
        "m-closed",
        "sw-2",
        json!({"initial": "w", "states": {"w": {"on": []}}}),
    )
    .await;
    deliver_ext(&mut conn, "c-closing", "m-closed", "closing").await;
    sqlx::query("UPDATE machine_instances SET status = 'closed' WHERE id = 'm-closed'")
        .execute(&mut conn)
        .await
        .unwrap();

    swarm_instance(
        &mut conn,
        "m-exact",
        "sw-3",
        json!({"initial": "w", "states": {"w": {"on": [{"event": {"kind": "external", "name": "idle"}}]}}}),
    )
    .await;
    deliver_ext(&mut conn, "h-exact", "m-exact", "idle").await;

    swarm_instance(
        &mut conn,
        "m-glob",
        "sw-4",
        json!({"initial": "w", "states": {"w": {"on": [{"event": {"kind": "external", "name": "swarm.*"}}]}}}),
    )
    .await;
    deliver_ext(&mut conn, "h-glob", "m-glob", "swarm.closed").await;

    swarm_instance(
        &mut conn,
        "m-any",
        "sw-5",
        json!({"initial": "w", "states": {"w": {"on": [{"event": {"kind": "external"}}]}}}),
    )
    .await;
    deliver_ext(&mut conn, "h-any", "m-any", "idle").await;

    sqlx::raw_sql(include_str!(
        "../migrations/0165_settle_unhandled_external_inbox.sql"
    ))
    .execute(&mut conn)
    .await
    .unwrap();

    let status_of = async |conn: &mut PgConnection, id: &str| -> (String, Option<String>) {
        sqlx::query_as("SELECT status, reason FROM machine_inbox WHERE id = $1")
            .bind(id)
            .fetch_one(&mut *conn)
            .await
            .unwrap()
    };
    assert_eq!(
        status_of(&mut conn, "u-idle").await,
        (
            "ignored".to_owned(),
            Some("no external handler in machine definition".to_owned())
        )
    );
    assert_eq!(
        status_of(&mut conn, "u-swarm").await,
        (
            "ignored".to_owned(),
            Some("no external handler in machine definition".to_owned())
        )
    );
    assert_eq!(status_of(&mut conn, "u-gitlab").await.0, "pending");
    assert_eq!(status_of(&mut conn, "u-close-active").await.0, "pending");
    assert_eq!(
        status_of(&mut conn, "c-closing").await,
        ("rejected".to_owned(), Some("host closing".to_owned()))
    );
    assert_eq!(status_of(&mut conn, "h-exact").await.0, "pending");
    assert_eq!(status_of(&mut conn, "h-glob").await.0, "pending");
    assert_eq!(status_of(&mut conn, "h-any").await.0, "pending");
}
