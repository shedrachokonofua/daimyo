//! Lease groups on a real Postgres: the places apps hold by their own key, the
//! turns of agents, and what ends them
//! (docs/specs/2026-12-23-lease-groups-design.md).
//!
//! Needs `DAIMYO_TEST_DATABASE_URL` (see `audit_ledger.rs`).

use chrono::{DateTime, Duration, Utc};
use daimyo_store::lease_groups::{self as groups, Ask, Follows, Place, Refusal};
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;

const ORG: &str = "personal";
const PROJECT: &str = "cicada";
const INTENTS: &str = "intents";
const INVESTIGATIONS: &str = "investigations";
const AGENTS: &str = "agents";

struct Db {
    _db: daimyo_store::TestDatabase,
    url: String,
    conn: PgConnection,
}

/// An org with one intent place, one investigation place and one agent place.
async fn fresh() -> Db {
    let base = std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL");
    let db = daimyo_store::TestDatabase::create(&base).await.unwrap();
    let url = db.url.clone();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let spec = json!({"leaseGroups": {
        INTENTS: {"capacity": 1, "projects": [PROJECT]},
        INVESTIGATIONS: {"capacity": 1, "projects": [PROJECT]},
        AGENTS: {"capacity": 1, "projects": [PROJECT], "lifetime": "turn"},
    }});
    sqlx::query("INSERT INTO orgs (org_id, spec) VALUES ($1, $2)")
        .bind(ORG)
        .bind(spec)
        .execute(&mut conn)
        .await
        .unwrap();
    Db { _db: db, url, conn }
}

fn ask<'a>(key: &'a str, group: &'a str) -> Ask<'a> {
    Ask {
        org: ORG,
        project: PROJECT,
        key,
        group,
        number: None,
        priority: None,
        fairness_key: None,
        since: None,
        follows: None,
        wake: None,
        continuing: false,
    }
}

impl Db {
    async fn put(&mut self, ask: Ask<'_>) -> Result<Place, Refusal> {
        groups::put(&mut self.conn, &ask).await.unwrap()
    }

    async fn ask(&mut self, key: &str, group: &str) -> Place {
        self.put(ask(key, group)).await.unwrap()
    }

    /// What the engine's loop does on a wake.
    async fn fill(&mut self) {
        let mut tx = self.conn.begin().await.unwrap();
        for (org, group) in groups::wanted(&mut tx).await.unwrap() {
            groups::fill(&mut tx, &org, &group).await.unwrap();
        }
        tx.commit().await.unwrap();
    }

    async fn state(&mut self, key: &str) -> String {
        groups::place(&mut self.conn, ORG, PROJECT, key)
            .await
            .unwrap()
            .map_or("none".to_owned(), |place| place.state)
    }

    async fn number(&mut self, key: &str) -> i64 {
        let place = groups::place(&mut self.conn, ORG, PROJECT, key).await;
        place.unwrap().unwrap().number.unwrap()
    }

    async fn sql(&mut self, text: &'static str, id: &str) {
        sqlx::query(text)
            .bind(id)
            .execute(&mut self.conn)
            .await
            .unwrap();
    }

    /// `kind key reason` of each place event so far.
    async fn events(&mut self) -> Vec<String> {
        let events: Vec<Value> = sqlx::query_scalar(
            "SELECT event->'data' FROM outbox WHERE event->>'type' = 'daimyo.place.v1' ORDER BY id",
        )
        .fetch_all(&mut self.conn)
        .await
        .unwrap();
        let text = |event: &Value, field: &str| event[field].as_str().unwrap_or("-").to_owned();
        events
            .iter()
            .map(|e| [text(e, "kind"), text(e, "key"), text(e, "reason")].join(" "))
            .collect()
    }

    async fn run(&mut self, id: &str) {
        self.sql(
            "INSERT INTO workflow_runs(id, org_id, project, workflow, generation, input, state,
                 trigger, principal)
             VALUES ($1, 'personal', 'cicada', 'intent', 1, '{}', 'running', '{}', 'owner')",
            id,
        )
        .await;
    }

    async fn swarm(&mut self, id: &str) {
        self.sql(
            "INSERT INTO swarms (id, org_id, project, owner, state, ttl_s, expires_at, max_hops,
                 max_members, approvers, metadata)
             VALUES ($1, 'personal', 'cicada', 'owner', 'open', 3600, now() + interval '1 hour',
                 6, 32, '{}', '{}')",
            id,
        )
        .await;
    }
}

/// Granted exactly once, a place follows its work from an investigation to an
/// intent, from a run to a swarm, through a rest and back, and ends for good.
#[tokio::test]
async fn a_place_goes_with_its_work() {
    let mut db = fresh().await;
    db.run("run").await;
    let asked = ask("a", INVESTIGATIONS);
    let first = db
        .put(Ask {
            follows: Some(Follows::Run("run".to_owned())),
            wake: Some(json!({"run": "run", "name": "wake"})),
            ..asked.clone()
        })
        .await
        .unwrap();
    assert_eq!((first.state.as_str(), first.position), ("waiting", Some(1)));
    db.fill().await;
    db.fill().await;
    assert_eq!(db.put(asked).await.unwrap().state, "held");
    assert_eq!(db.events().await, ["granted a -"]);
    let told = groups::untold(&mut db.conn).await.unwrap().unwrap();
    assert_eq!(Some(told.number), first.number);
    assert_eq!(groups::untold(&mut db.conn).await.unwrap(), None);

    // Handed over, it waits in the other group and holds nothing meanwhile.
    db.ask("other", INTENTS).await;
    db.fill().await;
    let to = Ask {
        number: first.number,
        ..ask("a", INTENTS)
    };
    let second = db.put(to.clone()).await.unwrap();
    assert_eq!(second.state, "waiting");
    assert_eq!(second.since, first.since);
    assert_ne!(second.number, first.number);
    assert_eq!(
        db.put(to).await,
        Err(Refusal::Number(second.number.unwrap()))
    );
    db.ask("b", INVESTIGATIONS).await;
    db.fill().await;
    assert_eq!(db.state("b").await, "held");
    assert_eq!(db.state("a").await, "waiting");

    // No swarm without a held place; with one, the place outlives the run.
    let mut tx = db.conn.begin().await.unwrap();
    let carried = groups::carry(&mut tx, ORG, PROJECT, "a", "swarm").await;
    assert_eq!(carried.unwrap(), Err(Refusal::NotHeld));
    tx.rollback().await.unwrap();
    let other = db.number("other").await;
    let removed = groups::remove(&mut db.conn, ORG, PROJECT, "other", other).await;
    assert_eq!(removed.unwrap(), Ok(()));
    db.fill().await;
    db.swarm("swarm").await;
    let carried = groups::carry(&mut db.conn, ORG, PROJECT, "a", "swarm").await;
    assert_eq!(carried.unwrap(), Ok(()));
    db.sql(
        "UPDATE workflow_runs SET state = 'succeeded' WHERE id = $1",
        "run",
    )
    .await;
    db.fill().await;
    assert_eq!(db.state("a").await, "held");

    // At rest it lets another in; resuming respects capacity and waits in
    // line while the group is full, keeping its original `since`.
    let number = db.number("a").await;
    let stale = groups::rest(&mut db.conn, ORG, PROJECT, "a", number - 1).await;
    assert_eq!(stale.unwrap(), Err(Refusal::Number(number)));
    let rested = groups::rest(&mut db.conn, ORG, PROJECT, "a", number).await;
    assert_eq!(rested.unwrap().unwrap().state, "resting");
    db.ask("c", INTENTS).await;
    db.fill().await;
    assert_eq!(db.state("c").await, "held");
    let go_on = Ask {
        continuing: true,
        ..ask("a", INTENTS)
    };
    let resumed = db.put(go_on).await.unwrap();
    assert_eq!(resumed.state, "waiting");
    assert_eq!(resumed.since, first.since);
    let late = groups::remove(&mut db.conn, ORG, PROJECT, "a", number).await;
    assert_eq!(late.unwrap(), Err(Refusal::Number(resumed.number.unwrap())));

    // Once `c` leaves, `a` (older `since`) gets the place ahead of `d`.
    db.ask("d", INTENTS).await;
    let number = db.number("c").await;
    let removed = groups::remove(&mut db.conn, ORG, PROJECT, "c", number).await;
    assert_eq!(removed.unwrap(), Ok(()));
    db.fill().await;
    assert_eq!(db.state("a").await, "held");
    assert_eq!(db.state("d").await, "waiting");
    let removed = groups::remove(&mut db.conn, ORG, PROJECT, "a", resumed.number.unwrap()).await;
    assert_eq!(removed.unwrap(), Ok(()));
    db.fill().await;
    assert_eq!(db.state("d").await, "held");
    let events = db.events().await;
    assert_eq!(events.iter().filter(|e| *e == "granted a -").count(), 3);
    assert!(
        !events.iter().any(|e| e.starts_with("continued")),
        "{events:?}"
    );
    assert!(!events.iter().any(|e| e.starts_with("ended")), "{events:?}");
}

/// Resting resumes obey capacity and priority order instead of
/// cutting ahead of waiting higher-priority work.
#[tokio::test]
async fn resting_resume_respects_capacity_and_priority() {
    let mut db = fresh().await;
    // (a) Under capacity, `rests && continuing` upgrades to `held` immediately
    //     in the same transaction and is idempotent when retried while held.
    let a = db.ask("a", INTENTS).await;
    db.fill().await;
    let number = db.number("a").await;
    let rested = groups::rest(&mut db.conn, ORG, PROJECT, "a", number)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rested.state, "resting");
    let go_on = Ask {
        continuing: true,
        ..ask("a", INTENTS)
    };
    let resumed = db.put(go_on.clone()).await.unwrap();
    assert_eq!(resumed.state, "held");
    assert_eq!(resumed.since, a.since);
    let again = db.put(go_on.clone()).await.unwrap();
    assert_eq!(
        (again.state.as_str(), again.number),
        ("held", resumed.number)
    );

    // (b) When full (holder `b` holds the slot, `p2` waits), a resting `p3`
    //     intent stays `waiting`, resets its TTL from 7d/'forgotten', keeps
    //     `since`, and does NOT cut ahead of `p2` when `b` leaves.
    let number = db.number("a").await;
    groups::rest(&mut db.conn, ORG, PROJECT, "a", number)
        .await
        .unwrap()
        .unwrap();
    db.ask("b", INTENTS).await;
    db.fill().await;
    assert_eq!(db.state("b").await, "held");
    db.put(Ask {
        priority: Some(2),
        ..ask("p2", INTENTS)
    })
    .await
    .unwrap();
    let waiting_a = db.put(go_on.clone()).await.unwrap();
    assert_eq!(waiting_a.state, "waiting");
    assert_eq!(waiting_a.since, a.since);
    let (ttl, ends): (Option<i64>, Option<String>) =
        sqlx::query_as("SELECT ttl_secs, ends FROM leases WHERE holder_key = 'a'")
            .fetch_one(&mut db.conn)
            .await
            .unwrap();
    assert_eq!(
        (ttl, ends.as_deref()),
        (Some(groups::DEFAULT_TTL_SECS), Some("expired"))
    );
    // Retrying `continuing: true` while already `waiting` is still refused.
    assert_eq!(db.put(go_on).await, Err(Refusal::NotResting));

    // Freeing `b` promotes waiting `p2`, not `p3` (`a`).
    let number = db.number("b").await;
    groups::remove(&mut db.conn, ORG, PROJECT, "b", number)
        .await
        .unwrap()
        .unwrap();
    db.fill().await;
    assert_eq!(db.state("p2").await, "held");
    assert_eq!(db.state("a").await, "waiting");
    let view = groups::view(&mut db.conn, ORG, Some(INTENTS))
        .await
        .unwrap();
    assert_eq!(view[0].in_use, 1);

    // (c) At full capacity (`capacity = 1`), even a priority-1 request waits
    //     behind the active holder until a slot opens (no overflow bypass).
    db.put(Ask {
        priority: Some(1),
        ..ask("p1", INTENTS)
    })
    .await
    .unwrap();
    db.fill().await;
    assert_eq!(db.state("p1").await, "waiting");
    let view = groups::view(&mut db.conn, ORG, Some(INTENTS))
        .await
        .unwrap();
    assert_eq!(view[0].in_use, 1);

    // (d) When `follows` is a swarm, `ends` stays NULL instead of `'expired'`.
    db.swarm("s1").await;
    let reg = db
        .put(Ask {
            follows: Some(Follows::Swarm("s1".to_owned())),
            continuing: true,
            ..ask("s1", INTENTS)
        })
        .await
        .unwrap();
    assert_eq!(reg.state, "held");
    let ends: Option<String> =
        sqlx::query_scalar("SELECT ends FROM leases WHERE holder_key = 's1'")
            .fetch_one(&mut db.conn)
            .await
            .unwrap();
    assert_eq!(ends, None);
    let view = groups::view(&mut db.conn, ORG, Some(INTENTS))
        .await
        .unwrap();
    assert_eq!(view[0].in_use, 2);
}

/// Only work that held a place in the group may resume; untracked open swarms
/// still register directly as held so existing work counts.
#[tokio::test]
async fn new_work_cannot_call_itself_continuing() {
    let mut db = fresh().await;
    let continuing = |key, group| Ask {
        continuing: true,
        ..ask(key, group)
    };
    let refused = db.put(continuing("new", INTENTS)).await;
    assert_eq!(refused, Err(Refusal::NotResting));
    db.ask("a", INVESTIGATIONS).await;
    db.ask("b", INVESTIGATIONS).await;
    db.fill().await;
    let refused = db.put(continuing("b", INVESTIGATIONS)).await;
    assert_eq!(refused, Err(Refusal::NotResting), "it still waits");
    let number = db.number("a").await;
    groups::rest(&mut db.conn, ORG, PROJECT, "a", number)
        .await
        .unwrap()
        .unwrap();
    let refused = db.put(continuing("a", INTENTS)).await;
    assert_eq!(refused, Err(Refusal::NotResting), "it held one elsewhere");

    // Work from before the limit is counted at once, by its running swarm.
    db.ask("c", INTENTS).await;
    db.fill().await;
    db.swarm("old").await;
    let old = Ask {
        follows: Some(Follows::Swarm("old".to_owned())),
        ..continuing("old", INTENTS)
    };
    assert_eq!(db.put(old).await.unwrap().state, "held");
    let twice = Ask {
        follows: Some(Follows::Swarm("old".to_owned())),
        ..continuing("twice", INTENTS)
    };
    let refused = db.put(twice).await;
    assert_eq!(refused, Err(Refusal::NotResting), "one place a swarm");
    let view = groups::view(&mut db.conn, ORG, Some(INTENTS)).await;
    assert_eq!(view.unwrap()[0].in_use, 2);
    assert!(db.events().await.contains(&"registered old -".to_owned()));
}

/// The groups may exist before the app that asks for places. What it started
/// without one is not held up, counts as soon as it is registered, also above
/// the capacity, and keeps new work waiting until it is back under it.
#[tokio::test]
async fn groups_may_come_before_the_app_that_uses_them() {
    let mut db = fresh().await;
    let running = ["one", "two", "three"];
    for swarm in running {
        db.swarm(swarm).await;
    }
    db.fill().await;
    let view = groups::view(&mut db.conn, ORG, Some(INTENTS)).await;
    assert_eq!(view.unwrap()[0].in_use, 0, "nobody asked yet");

    for swarm in running {
        let registered = db
            .put(Ask {
                follows: Some(Follows::Swarm(swarm.to_owned())),
                continuing: true,
                ..ask(swarm, INTENTS)
            })
            .await;
        assert_eq!(registered.unwrap().state, "held");
    }
    db.put(Ask {
        priority: Some(1),
        ..ask("new", INTENTS)
    })
    .await
    .unwrap();
    // Capacity 1: all three existing swarms must finish before `new` starts.
    for (swarm, then) in [("one", "waiting"), ("two", "waiting"), ("three", "held")] {
        db.fill().await;
        assert_eq!(db.state("new").await, "waiting");
        let number = db.number(swarm).await;
        let ended = groups::remove(&mut db.conn, ORG, PROJECT, swarm, number).await;
        assert_eq!(ended.unwrap(), Ok(()));
        db.fill().await;
        assert_eq!(db.state("new").await, then);
    }
}

/// A place whose app forgets it ends with what it follows, or when nobody
/// asks, and says why. A continued run takes it along.
#[tokio::test]
async fn a_forgotten_place_ends_and_says_why() {
    let mut db = fresh().await;
    db.run("first").await;
    db.run("next").await;
    let of_run = |key, run: &str| Ask {
        follows: Some(Follows::Run(run.to_owned())),
        ..ask(key, INTENTS)
    };
    db.put(of_run("held", "first")).await.unwrap();
    db.fill().await;
    db.sql(
        "UPDATE workflow_runs SET state = 'continued', successor_run_id = 'next' WHERE id = $1",
        "first",
    )
    .await;
    db.put(of_run("waits", "next")).await.unwrap();
    db.fill().await;
    assert_eq!(db.state("held").await, "held");
    db.sql(
        "UPDATE workflow_runs SET state = 'failed' WHERE id = $1",
        "next",
    )
    .await;
    let gone = db.put(of_run("late", "next")).await;
    assert_eq!(gone, Err(Refusal::Over));
    db.ask("asks", INTENTS).await;
    db.fill().await;
    assert_eq!(db.state("held").await, "resting");
    assert_eq!(db.state("waits").await, "none");
    assert_eq!(db.state("asks").await, "held");
    db.sql(
        "UPDATE leases SET expires_at = now() WHERE holder_key = $1",
        "asks",
    )
    .await;
    db.fill().await;
    let mut events = db.events().await;
    events.retain(|e| e.starts_with("ended"));
    events.sort();
    assert_eq!(
        events,
        [
            "ended asks expired",
            "ended held run_ended",
            "ended waits run_ended"
        ]
    );
}

/// Many ask, go and are cancelled at once from several connections, and the
/// group is never over its capacity, nor is a free place left while one waits.
#[tokio::test(flavor = "multi_thread")]
async fn places_are_never_lost_or_given_twice() {
    let mut db = fresh().await;
    sqlx::query("UPDATE orgs SET spec = jsonb_set(spec, '{leaseGroups,intents,capacity}', '4')")
        .execute(&mut db.conn)
        .await
        .unwrap();
    let mut workers = Vec::new();
    for worker in 0..8 {
        let url = db.url.clone();
        workers.push(tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            for turn in 0..15 {
                let key = format!("{worker}-{turn}");
                let mut number = groups::put(&mut conn, &ask(&key, INTENTS))
                    .await
                    .unwrap()
                    .unwrap()
                    .number
                    .unwrap();
                for round in 0..200 {
                    let mut tx = conn.begin().await.unwrap();
                    groups::fill(&mut tx, ORG, INTENTS).await.unwrap();
                    tx.commit().await.unwrap();
                    let place = groups::place(&mut conn, ORG, PROJECT, &key).await;
                    let place = place.unwrap().unwrap();
                    number = place.number.unwrap();
                    // Every third gives up while it waits.
                    if place.state == "held" || (turn % 3 == 0 && round > 1) {
                        break;
                    }
                }
                let used = groups::view(&mut conn, ORG, Some(INTENTS)).await.unwrap()[0].in_use;
                assert!(used <= 4, "{used} places in use");
                let removed = groups::remove(&mut conn, ORG, PROJECT, &key, number).await;
                removed.unwrap().unwrap();
            }
        }));
    }
    for worker in workers {
        worker.await.unwrap();
    }
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM leases")
        .fetch_one(&mut db.conn)
        .await
        .unwrap();
    assert_eq!(left, 0);
    for key in ["a", "b", "c", "d", "e"] {
        db.ask(key, INTENTS).await;
    }
    db.fill().await;
    let view = groups::view(&mut db.conn, ORG, Some(INTENTS))
        .await
        .unwrap();
    assert_eq!((view[0].in_use, view[0].count("waiting")), (4, 1));
}

/// 200 wait: one round that gives out a place stays cheap.
#[tokio::test]
async fn a_round_with_200_waiting_is_cheap() {
    let mut db = fresh().await;
    let since: DateTime<Utc> = Utc::now() - Duration::hours(1);
    for n in 0..200 {
        let (key, fair) = (format!("k{n}"), format!("f{}", n % 40));
        db.put(Ask {
            priority: Some(n % 5 + 1),
            fairness_key: Some(&fair),
            since: Some(since),
            ..ask(&key, INTENTS)
        })
        .await
        .unwrap();
    }
    let mut spent = Vec::new();
    for _ in 0..100 {
        let start = std::time::Instant::now();
        db.fill().await;
        spent.push(start.elapsed());
        db.sql(
            "DELETE FROM leases WHERE scope_id = $1 AND status = 'held'",
            INTENTS,
        )
        .await;
    }
    spent.sort();
    println!("a round: median {:?}, slowest {:?}", spent[50], spent[99]);
    assert!(spent[50] < std::time::Duration::from_millis(250));
}

/// A group of size 0 is paused: what runs goes on and ends, no one starts,
/// urgent or overdue, resting resumes wait too, and the line stands as it was
/// once the size is back. Untracked open swarms still register as held so
/// existing work counts.
#[tokio::test]
async fn a_group_of_size_zero_is_paused() {
    let mut db = fresh().await;
    let size = "UPDATE orgs SET spec = jsonb_set(spec, '{leaseGroups,intents,capacity}', $1::jsonb)
                WHERE org_id = 'personal'";
    db.ask("runs", INTENTS).await;
    db.fill().await;
    db.sql(size, "0").await;
    db.ask("waits", INTENTS).await;
    let urgent = Ask {
        priority: Some(1),
        ..ask("urgent", INTENTS)
    };
    db.put(urgent).await.unwrap();
    db.ask("overdue", INTENTS).await;
    db.sql(
        "UPDATE leases SET created_at = now() - interval '2 days' WHERE holder_key = $1",
        "overdue",
    )
    .await;
    db.fill().await;
    assert_eq!(db.state("runs").await, "held");
    let number = db.number("runs").await;
    let rested = groups::rest(&mut db.conn, ORG, PROJECT, "runs", number).await;
    rested.unwrap().unwrap();
    db.fill().await;

    let view = groups::view(&mut db.conn, ORG, Some(INTENTS))
        .await
        .unwrap();
    assert!(view[0].configured, "paused is not missing");
    assert_eq!((view[0].spec.capacity, view[0].in_use), (0, 0));
    let line: Vec<_> = view[0].places.iter().map(|p| p.key.as_deref()).collect();
    let order = ["overdue", "urgent", "waits", "runs"].map(Some);
    assert_eq!(line, order, "{:?}", view[0]);

    // While paused, resting resumes wait instead of jumping to held.
    let goes_on = Ask {
        continuing: true,
        ..ask("runs", INTENTS)
    };
    db.put(goes_on).await.unwrap();
    assert_eq!(
        db.state("runs").await,
        "waiting",
        "paused holds resumes too"
    );
    // Untracked open swarms still register so existing work counts while paused.
    db.swarm("legacy").await;
    let registered = db
        .put(Ask {
            follows: Some(Follows::Swarm("legacy".to_owned())),
            continuing: true,
            ..ask("legacy", INTENTS)
        })
        .await
        .unwrap();
    assert_eq!(registered.state, "held", "existing swarm is counted");
    let number = db.number("legacy").await;
    groups::remove(&mut db.conn, ORG, PROJECT, "legacy", number)
        .await
        .unwrap()
        .unwrap();
    let number = db.number("runs").await;
    let ended = groups::remove(&mut db.conn, ORG, PROJECT, "runs", number).await;
    ended.unwrap().unwrap();
    db.sql(size, "2").await;
    db.fill().await;
    assert_eq!(db.state("overdue").await, "held");
    assert_eq!(db.state("urgent").await, "held");
    assert_eq!(db.state("waits").await, "waiting");
}

/// A turn that ends while it asks for its place leaves none behind, whichever
/// of the two comes first.
#[tokio::test]
async fn a_turn_that_ends_while_it_asks_leaves_no_place() {
    const END: &str = "UPDATE tasks SET state = 'canceled', ended_at = now() WHERE id = $1";
    let mut db = fresh().await;
    for ends_first in [true, false] {
        let task = daimyo_types::ids::TaskId::generate();
        db.sql(
            "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input,
                 trigger, principal, deadline)
             VALUES ($1, 'personal', 'cicada', 'builder', 'turn', 'r1', 'admitted', '{}', '{}',
                 'owner', now() + interval '1 hour')",
            task.as_str(),
        )
        .await;
        let mut other = PgConnection::connect(&db.url).await.unwrap();
        let mut first = db.conn.begin().await.unwrap();
        let second = if ends_first {
            sqlx::query(END)
                .bind(task.as_str())
                .execute(&mut *first)
                .await
                .unwrap();
            let task = task.clone();
            tokio::spawn(async move {
                groups::stand(&mut other, &task).await.unwrap();
            })
        } else {
            groups::stand(&mut first, &task).await.unwrap();
            let task = task.clone();
            tokio::spawn(async move {
                sqlx::query(END)
                    .bind(task.as_str())
                    .execute(&mut other)
                    .await
                    .unwrap();
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(!second.is_finished(), "one waits for the other");
        first.commit().await.unwrap();
        second.await.unwrap();
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM leases")
            .fetch_one(&mut db.conn)
            .await
            .unwrap();
        assert_eq!(left, 0, "ends first: {ends_first}");
    }
}

/// Unkeyed turns get deterministic non-empty fairness keys (`swarm:<id>`,
/// `run:<id>`, `task:<id>`), empty strings stored on tasks/swarms never shadow
/// inherited keys, and `stand()` heals existing waiting rows with `''`.
#[tokio::test]
async fn unkeyed_turns_get_fallback_keys_and_skip_empty_strings() {
    let mut db = fresh().await;
    db.swarm("sw-placed").await;
    db.put(Ask {
        follows: Some(Follows::Swarm("sw-placed".to_owned())),
        continuing: true,
        ..ask("intent-7", INTENTS)
    })
    .await
    .unwrap();
    db.swarm("sw-plain").await;
    db.run("run-plain").await;

    let t_placed = daimyo_types::ids::TaskId::generate();
    let t_plain_swarm = daimyo_types::ids::TaskId::generate();
    let t_plain_run = daimyo_types::ids::TaskId::generate();
    let t_solo = daimyo_types::ids::TaskId::generate();
    for (task, swarm, fairness_key) in [
        (&t_placed, Some("sw-placed"), Some("")),
        (&t_plain_swarm, Some("sw-plain"), None),
        (&t_plain_run, None, None),
        (&t_solo, None, None),
    ] {
        sqlx::query(
            "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input,
                 trigger, principal, deadline, swarm_id, fairness_key)
             VALUES ($1, 'personal', 'cicada', 'builder', 'turn', 'r1', 'admitted', '{}', '{}',
                 'owner', now() + interval '1 hour', $2, $3)",
        )
        .bind(task.as_str())
        .bind(swarm)
        .bind(fairness_key)
        .execute(&mut db.conn)
        .await
        .unwrap();
    }
    sqlx::query("UPDATE swarms SET fairness_key = '' WHERE id = 'sw-placed'")
        .execute(&mut db.conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO workflow_steps (workflow_run_id, org_id, step_path, step_id, step_type,
             state, attempt, task_id)
         VALUES ('run-plain', 'personal', 'steps.step-1', 'step-1', 'agent', 'running', 1, $1)",
    )
    .bind(t_plain_run.as_str())
    .execute(&mut db.conn)
    .await
    .unwrap();

    let ids: Vec<String> = [&t_placed, &t_plain_swarm, &t_plain_run, &t_solo]
        .into_iter()
        .map(ToString::to_string)
        .collect();
    let ranks = groups::ranks(&mut db.conn, &ids).await.unwrap();
    assert_eq!(ranks[t_placed.as_str()].key, "intent-7");
    assert_eq!(ranks[t_plain_swarm.as_str()].key, "swarm:sw-plain");
    assert_eq!(ranks[t_plain_run.as_str()].key, "run:run-plain");
    assert_eq!(ranks[t_solo.as_str()].key, format!("task:{t_solo}"));

    // `rank_set_by` skips empty strings and does not materialize fallback keys.
    assert_eq!(
        groups::rank_set_by(&mut db.conn, groups::Ranked::Task(t_placed.as_str()))
            .await
            .unwrap()
            .1
            .as_deref(),
        Some("intent-7")
    );
    assert_eq!(
        groups::rank_set_by(&mut db.conn, groups::Ranked::Swarm("sw-plain"))
            .await
            .unwrap()
            .1,
        None
    );

    // `stand()` heals pre-existing waiting rows that stored `fairness_key = ''`.
    groups::stand(&mut db.conn, &t_plain_swarm).await.unwrap();
    sqlx::query("UPDATE leases SET fairness_key = '' WHERE holder_task_id = $1")
        .bind(t_plain_swarm.as_str())
        .execute(&mut db.conn)
        .await
        .unwrap();
    groups::stand(&mut db.conn, &t_plain_swarm).await.unwrap();
    let healed: String =
        sqlx::query_scalar("SELECT fairness_key FROM leases WHERE holder_task_id = $1")
            .bind(t_plain_swarm.as_str())
            .fetch_one(&mut db.conn)
            .await
            .unwrap();
    assert_eq!(healed, "swarm:sw-plain");
}

/// Grant and display must agree after a live rank change, even if the oldest
/// business item joined last and has already been served most recently.
#[tokio::test]
async fn order_key_follows_the_swarm_through_wait_rerank_and_grant() {
    use daimyo_types::ids::TaskId;
    use groups::{Ranked, set_rank};

    let mut db = fresh().await;
    let newer = TaskId::generate();
    let older = TaskId::generate();
    for (task, swarm, order) in [
        (&newer, "second", "2026-12-22"),
        (&older, "first", "2026-12-21"),
    ] {
        db.swarm(swarm).await;
        set_rank(
            &mut db.conn,
            ORG,
            Ranked::Swarm(swarm),
            Some(3),
            Some(swarm),
            Some(order),
        )
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input,
                 trigger, principal, deadline, swarm_id)
             VALUES ($1, 'personal', 'cicada', 'builder', 'turn', 'r1', 'admitted', '{}', '{}',
                 'owner', now() + interval '1 hour', $2)",
        )
        .bind(task.as_str())
        .bind(swarm)
        .execute(&mut db.conn)
        .await
        .unwrap();
        groups::stand(&mut db.conn, task).await.unwrap();
    }
    sqlx::query(
        "INSERT INTO lease_group_keys(org_id, group_name, fairness_key, last_token)
                 VALUES ('personal', 'agents', 'first', 17)",
    )
    .execute(&mut db.conn)
    .await
    .unwrap();
    let line = async |db: &mut Db| {
        groups::view(&mut db.conn, ORG, Some(AGENTS))
            .await
            .unwrap()
            .remove(0)
            .places
    };
    // Asking where an already-ranked waiter stands is a read. It takes no
    // task lock, leaving a concurrent promotion free to commit.
    let mut check = db.conn.begin().await.unwrap();
    sqlx::query("SET TRANSACTION READ ONLY")
        .execute(&mut *check)
        .await
        .unwrap();
    assert_eq!(
        groups::stand(&mut check, &older).await.unwrap(),
        groups::Standing::Wait
    );
    check.commit().await.unwrap();
    let initial = line(&mut db).await;
    assert_eq!(initial[0].task.as_deref(), Some(older.as_str()));
    assert_eq!(initial[0].order_key.as_deref(), Some("2026-12-21"));
    assert_eq!(initial[0].position, Some(1));
    // Raising the newer intent overrides age. A further rank change keeps
    // wait clocks intact, including when only its order key changes.
    let change = async |db: &mut Db, priority, order: &str| {
        set_rank(
            &mut db.conn,
            ORG,
            Ranked::Swarm("second"),
            Some(priority),
            Some("second"),
            Some(order),
        )
        .await
        .unwrap();
    };
    change(&mut db, 2, "2026-12-22").await;
    assert_eq!(line(&mut db).await[0].task.as_deref(), Some(newer.as_str()));
    change(&mut db, 3, "2026-12-20").await;
    assert_eq!(line(&mut db).await[0].task.as_deref(), Some(newer.as_str()));
    change(&mut db, 3, "2026-12-22").await;
    let updated = line(&mut db).await;
    assert_eq!(updated[1].task.as_deref(), Some(newer.as_str()));
    assert_eq!(updated[1].asked_at, initial[1].asked_at);
    db.fill().await;
    let granted = line(&mut db).await;
    assert_eq!(granted[0].task.as_deref(), Some(older.as_str()));
    assert_eq!(granted[0].state, "held");
    assert_eq!(granted[1].state, "waiting");
    change(&mut db, 1, "2026-12-22").await;
    db.fill().await;
    assert_eq!(line(&mut db).await[0].task.as_deref(), Some(older.as_str()));

    db.run("child").await;
    groups::inherit_run_rank(&mut db.conn, Ranked::Task(older.as_str()), "child")
        .await
        .unwrap();
    let inherited = groups::rank_set_by(&mut db.conn, Ranked::Run("child"))
        .await
        .unwrap();
    assert_eq!(inherited.2.as_deref(), Some("2026-12-21"));
}

#[tokio::test]
async fn preferred_turns_use_the_same_capacity_and_order_in_view_and_fill() {
    let mut db = fresh().await;
    let mut tasks = Vec::new();
    for (op, priority, order) in [
        ("study", 1_i16, "a"),
        ("rebase", 4, "b"),
        ("verify-integration", 4, "a"),
        ("rebase", 2, "z"),
    ] {
        let task = daimyo_types::ids::TaskId::generate();
        sqlx::query(
            "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input,
                 trigger, principal, deadline,priority,order_key)
             VALUES ($1, 'personal', 'cicada', 'builder', $2, 'r1', 'admitted', '{}', '{}',
                 'owner', now() + interval '1 hour',$3,$4)",
        )
        .bind(task.as_str())
        .bind(op)
        .bind(priority)
        .bind(order)
        .execute(&mut db.conn)
        .await
        .unwrap();
        groups::stand(&mut db.conn, &task).await.unwrap();
        tasks.push(task);
    }
    // Change the preference with a full waiting line. No rejoin or age reset.
    sqlx::query(
        "UPDATE orgs SET spec=jsonb_set(spec,'{leaseGroups,agents,preferredOperations}',$1)",
    )
    .bind(json!(["verify-integration", "rebase"]))
    .execute(&mut db.conn)
    .await
    .unwrap();
    let line = groups::view(&mut db.conn, ORG, Some(AGENTS))
        .await
        .unwrap()
        .remove(0)
        .places;
    assert_eq!(line.len(), 4);
    for (place, i) in line.iter().zip([3, 2, 1, 0]) {
        assert_eq!(place.task.as_deref(), Some(tasks[i].as_str()));
    }
    db.fill().await;
    let held: Vec<String> = sqlx::query_scalar(
        "SELECT holder_task_id FROM leases WHERE scope_id='agents' AND status='held'",
    )
    .fetch_all(&mut db.conn)
    .await
    .unwrap();
    assert_eq!(held, [tasks[3].as_str()]);
}

async fn insert_machine_instance(
    conn: &mut PgConnection,
    id: &str,
    state: &str,
    turn_task: Option<&str>,
    waiting_since_secs_ago: i64,
    timeout_due_secs_from_now: i64,
) {
    sqlx::query(
        "INSERT INTO machine_instances (id, org_id, project, host_kind, host_id, def, def_hash,
             snapshot, state, ceiling, principal, turn_task, waiting_since)
         VALUES ($1, $2, $3, 'session', $4, '{}', 'h1',
             jsonb_build_object('state', $5, 'data', '{}'::jsonb, 'input', null,
                 'visit', 1, 'transitions', 0, 'turnInFlight', true, 'completed', false),
             $5, '{}', '{}', $6, now() - ($7::bigint * interval '1 second'))",
    )
    .bind(id)
    .bind(ORG)
    .bind(PROJECT)
    .bind(format!("sess-{id}"))
    .bind(state)
    .bind(turn_task)
    .bind(waiting_since_secs_ago)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO machine_timers (instance_id, name, org_id, kind, due_at, payload)
         VALUES ($1, '@timeout', $2, 'timeout', now() + ($3::bigint * interval '1 second'),
             jsonb_build_object('state', $4, 'visit', 1))",
    )
    .bind(id)
    .bind(ORG)
    .bind(timeout_due_secs_from_now)
    .bind(state)
    .execute(&mut *conn)
    .await
    .unwrap();
}

async fn insert_turn(conn: &mut PgConnection, id: &str, state: &str) {
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input,
             trigger, principal, deadline)
         VALUES ($1, $2, $3, 'builder', 'study', 'r1', $4, '{}', '{}', 'owner',
             now() + interval '1 hour')",
    )
    .bind(id)
    .bind(ORG)
    .bind(PROJECT)
    .bind(state)
    .execute(&mut *conn)
    .await
    .unwrap();
}

/// Cases (a), (b), and (f): a due @timeout timer stays untouched while a turn
/// waits in line, shifts by the full wait when the turn begins, accumulates
/// waits across two queued turns in the same visit, and fires once the turn
/// runs past the moved due time.
#[tokio::test]
async fn machine_state_deadline_excludes_queue_wait_and_accumulates_two_turns() {
    use daimyo_store::machines;
    use daimyo_types::ids::TaskId;

    let mut db = fresh().await;
    let blocker = TaskId::generate();
    let t1 = TaskId::generate();
    let t2 = TaskId::generate();
    insert_turn(&mut db.conn, blocker.as_str(), "admitted").await;
    insert_turn(&mut db.conn, t1.as_str(), "pending").await;
    insert_turn(&mut db.conn, t2.as_str(), "pending").await;
    groups::stand(&mut db.conn, &blocker).await.unwrap();
    db.fill().await;
    groups::stand(&mut db.conn, &blocker).await.unwrap();

    // Turn 1 waits 120s in a full group for a state with a 60s timeout.
    assert_eq!(
        groups::stand(&mut db.conn, &t1).await.unwrap(),
        groups::Standing::Wait
    );
    sqlx::query(
        "UPDATE leases SET created_at = now() - interval '120 seconds' WHERE holder_task_id = $1",
    )
    .bind(t1.as_str())
    .execute(&mut db.conn)
    .await
    .unwrap();
    insert_machine_instance(
        &mut db.conn,
        "m-acc",
        "studying",
        Some(t1.as_str()),
        120,
        -60,
    )
    .await;

    // (a) While t1 waits, take_due_timers must not return or delete @timeout.
    assert!(
        machines::take_due_timers(&mut db.conn, Utc::now(), 64)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        machines::timers(&mut db.conn, "m-acc").await.unwrap().len(),
        1
    );

    // Free blocker so t1 starts.
    sqlx::query("UPDATE tasks SET state = 'succeeded', ended_at = now() WHERE id = $1")
        .bind(blocker.as_str())
        .execute(&mut db.conn)
        .await
        .unwrap();
    db.fill().await;
    assert!(matches!(
        groups::stand(&mut db.conn, &t1).await.unwrap(),
        groups::Standing::Begun { .. }
    ));

    let timers = machines::timers(&mut db.conn, "m-acc").await.unwrap();
    let remaining = (timers[0].2 - Utc::now()).num_seconds();
    assert!(
        (55..=65).contains(&remaining),
        "expected ~60s left, got {remaining}s"
    );
    let q1 = machines::task_queue_info(&mut db.conn, t1.as_str())
        .await
        .unwrap()
        .unwrap();
    assert!(q1.started);
    assert!((119..=125).contains(&q1.waited_secs));

    // (f) t1 fails after starting; blocker holds the group again while t2 waits 90s.
    sqlx::query("UPDATE tasks SET state = 'failed', ended_at = now() WHERE id = $1")
        .bind(t1.as_str())
        .execute(&mut db.conn)
        .await
        .unwrap();
    let blocker2 = TaskId::generate();
    insert_turn(&mut db.conn, blocker2.as_str(), "admitted").await;
    groups::stand(&mut db.conn, &blocker2).await.unwrap();
    db.fill().await;
    groups::stand(&mut db.conn, &blocker2).await.unwrap();

    machines::set_turn_task(&mut db.conn, "m-acc", Some(t2.as_str()))
        .await
        .unwrap();
    assert_eq!(
        groups::stand(&mut db.conn, &t2).await.unwrap(),
        groups::Standing::Wait
    );
    sqlx::query(
        "UPDATE leases SET created_at = now() - interval '90 seconds' WHERE holder_task_id = $1",
    )
    .bind(t2.as_str())
    .execute(&mut db.conn)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE machine_instances SET waiting_since = now() - interval '210 seconds' WHERE id = 'm-acc'",
    )
    .execute(&mut db.conn)
    .await
    .unwrap();
    sqlx::query("UPDATE machine_timers SET due_at = now() - interval '30 seconds' WHERE instance_id = 'm-acc'")
        .execute(&mut db.conn)
        .await
        .unwrap();

    assert!(
        machines::take_due_timers(&mut db.conn, Utc::now(), 64)
            .await
            .unwrap()
            .is_empty()
    );
    sqlx::query("UPDATE tasks SET state = 'succeeded', ended_at = now() WHERE id = $1")
        .bind(blocker2.as_str())
        .execute(&mut db.conn)
        .await
        .unwrap();
    db.fill().await;
    assert!(matches!(
        groups::stand(&mut db.conn, &t2).await.unwrap(),
        groups::Standing::Begun { .. }
    ));

    let timers = machines::timers(&mut db.conn, "m-acc").await.unwrap();
    let remaining = (timers[0].2 - Utc::now()).num_seconds();
    assert!(
        (55..=65).contains(&remaining),
        "expected ~60s left after retry, got {remaining}s"
    );
    let q2 = machines::task_queue_info(&mut db.conn, t2.as_str())
        .await
        .unwrap()
        .unwrap();
    assert!(q2.started);
    let total_wait = q1.waited_secs + q2.waited_secs;
    let recorded: i64 = sqlx::query_scalar(
        "SELECT visit_queue_wait_secs FROM machine_instances WHERE id = 'm-acc'",
    )
    .fetch_one(&mut db.conn)
    .await
    .unwrap();
    assert_eq!(
        recorded, total_wait,
        "must sum both waits, not keep only last"
    );

    // (b) Running past the moved due time fires the timeout with accumulated wait.
    sqlx::query("UPDATE machine_timers SET due_at = now() - interval '1 second' WHERE instance_id = 'm-acc'")
        .execute(&mut db.conn)
        .await
        .unwrap();
    let due = machines::take_due_timers(&mut db.conn, Utc::now(), 64)
        .await
        .unwrap();
    assert_eq!(due.len(), 1);
    let inst = machines::get(&mut db.conn, "m-acc").await.unwrap().unwrap();
    let meta = machines::timeout_meta(&mut db.conn, &inst).await.unwrap();
    assert_eq!(meta.queue_wait_secs, u64::try_from(total_wait).unwrap());
    assert_eq!(meta.turn_started, Some(true));
    assert!(!meta.queued);
}

#[tokio::test]
async fn machine_state_deadline_only_excludes_overlap_with_current_visit() {
    use daimyo_store::machines;
    use daimyo_types::ids::TaskId;

    let mut db = fresh().await;
    let t = TaskId::generate();
    insert_turn(&mut db.conn, t.as_str(), "pending").await;
    assert!(matches!(
        groups::stand(&mut db.conn, &t).await.unwrap(),
        groups::Standing::Wait
    ));
    db.fill().await;
    // Joined queue 180s ago, but entered the current visit only 60s ago.
    sqlx::query(
        "UPDATE leases SET created_at = now() - interval '180 seconds' WHERE holder_task_id = $1",
    )
    .bind(t.as_str())
    .execute(&mut db.conn)
    .await
    .unwrap();
    insert_machine_instance(&mut db.conn, "m-ovl", "dest", Some(t.as_str()), 60, -10).await;

    assert!(matches!(
        groups::stand(&mut db.conn, &t).await.unwrap(),
        groups::Standing::Begun { .. }
    ));
    let recorded: i64 = sqlx::query_scalar(
        "SELECT visit_queue_wait_secs FROM machine_instances WHERE id = 'm-ovl'",
    )
    .fetch_one(&mut db.conn)
    .await
    .unwrap();
    assert!(
        (58..=65).contains(&recorded),
        "expected ~60s overlap, got {recorded}s"
    );
    let q = machines::task_queue_info(&mut db.conn, t.as_str())
        .await
        .unwrap()
        .unwrap();
    assert!(
        (178..=185).contains(&q.waited_secs),
        "task records full queue wait"
    );
}

#[tokio::test]
async fn unstarted_queue_exit_holds_timeout_until_wait_is_applied() {
    use daimyo_store::machines;
    use daimyo_types::ids::TaskId;

    let mut db = fresh().await;
    let blocker = TaskId::generate();
    let t = TaskId::generate();
    insert_turn(&mut db.conn, blocker.as_str(), "admitted").await;
    insert_turn(&mut db.conn, t.as_str(), "pending").await;
    groups::stand(&mut db.conn, &blocker).await.unwrap();
    db.fill().await;
    groups::stand(&mut db.conn, &blocker).await.unwrap();
    assert_eq!(
        groups::stand(&mut db.conn, &t).await.unwrap(),
        groups::Standing::Wait
    );
    sqlx::query(
        "UPDATE leases SET created_at = now() - interval '120 seconds' WHERE holder_task_id = $1",
    )
    .bind(t.as_str())
    .execute(&mut db.conn)
    .await
    .unwrap();
    insert_machine_instance(
        &mut db.conn,
        "m-exit",
        "studying",
        Some(t.as_str()),
        120,
        -60,
    )
    .await;

    // Cancel without starting: trigger captures unstarted wait and deletes lease.
    sqlx::query("UPDATE tasks SET state = 'canceled', ended_at = now() WHERE id = $1")
        .bind(t.as_str())
        .execute(&mut db.conn)
        .await
        .unwrap();
    let q = machines::task_queue_info(&mut db.conn, t.as_str())
        .await
        .unwrap()
        .unwrap();
    assert!(!q.started);
    assert!((119..=125).contains(&q.waited_secs));

    // Before turn_ended applies the wait, take_due_timers must still hold back @timeout.
    assert!(
        machines::take_due_timers(&mut db.conn, Utc::now(), 64)
            .await
            .unwrap()
            .is_empty()
    );

    let moved = machines::apply_unstarted_queue_wait(&mut db.conn, "m-exit", t.as_str())
        .await
        .unwrap()
        .expect("wait applied");
    assert!((119..=125).contains(&moved.waited_secs));
    let due_at = moved.due_at.expect("timeout shifted");
    let remaining = (due_at - Utc::now()).num_seconds();
    assert!(
        (55..=65).contains(&remaining),
        "expected ~60s left, got {remaining}s"
    );

    // Idempotent second call does not double-count.
    assert!(
        machines::apply_unstarted_queue_wait(&mut db.conn, "m-exit", t.as_str())
            .await
            .unwrap()
            .is_none()
    );
}

/// Case (c): a short `overdueAfter` (30s) must not expire queued turns at 61s;
/// a machine-awaited turn waiting past the 2-day floor fails with
/// failureReason no_place, even when the group is full or paused (capacity: 0).
#[tokio::test]
async fn machine_awaited_turn_past_no_place_floor_ends_no_place() {
    use daimyo_store::machines;
    use daimyo_types::ids::TaskId;

    let mut db = fresh().await;
    sqlx::query(
        "UPDATE orgs SET spec = jsonb_set(spec, '{leaseGroups,agents}',
             '{\"capacity\": 0, \"projects\": [\"cicada\"], \"lifetime\": \"turn\", \"overdueAfter\": \"30s\"}'::jsonb)
         WHERE org_id = $1",
    )
    .bind(ORG)
    .execute(&mut db.conn)
    .await
    .unwrap();
    let machine_turn = TaskId::generate();
    let plain_turn = TaskId::generate();
    insert_turn(&mut db.conn, machine_turn.as_str(), "pending").await;
    insert_turn(&mut db.conn, plain_turn.as_str(), "pending").await;
    groups::stand(&mut db.conn, &machine_turn).await.unwrap();
    groups::stand(&mut db.conn, &plain_turn).await.unwrap();
    sqlx::query(
        "UPDATE leases SET created_at = now() - interval '61 seconds' WHERE holder_task_id = ANY($1)",
    )
    .bind([machine_turn.as_str(), plain_turn.as_str()])
    .execute(&mut db.conn)
    .await
    .unwrap();
    insert_machine_instance(
        &mut db.conn,
        "m-np",
        "studying",
        Some(machine_turn.as_str()),
        61,
        -30,
    )
    .await;

    // Short fairness-aging overdueAfter (30s) must NOT fail turns at 61s.
    db.fill().await;
    let still_pending: String = sqlx::query_scalar("SELECT state FROM tasks WHERE id = $1")
        .bind(machine_turn.as_str())
        .fetch_one(&mut db.conn)
        .await
        .unwrap();
    assert_eq!(still_pending, "pending");

    sqlx::query(
        "UPDATE leases SET created_at = now() - interval '49 hours' WHERE holder_task_id = ANY($1)",
    )
    .bind([machine_turn.as_str(), plain_turn.as_str()])
    .execute(&mut db.conn)
    .await
    .unwrap();

    db.fill().await;

    let (state, reason, message, started, waited): (
        String,
        Option<String>,
        Option<String>,
        Option<bool>,
        Option<i64>,
    ) = sqlx::query_as(
        "SELECT state, failure_reason, failure_message, queue_started, queue_waited_secs
         FROM tasks WHERE id = $1",
    )
    .bind(machine_turn.as_str())
    .fetch_one(&mut db.conn)
    .await
    .unwrap();
    assert_eq!(state, "failed");
    assert_eq!(reason.as_deref(), Some("no_place"));
    let msg = message.expect("failure message");
    assert!(msg.contains("waiting for an agent place"), "{msg}");
    assert!(msg.contains("agents"), "{msg}");
    assert_eq!(started, Some(false));
    assert!(waited.unwrap() >= groups::MIN_NO_PLACE_SECS);

    // @timeout stays held back so turnEnded cannot race a stale timeout.
    assert!(
        machines::take_due_timers(&mut db.conn, Utc::now(), 64)
            .await
            .unwrap()
            .is_empty()
    );

    // A non-machine-awaited turn is untouched by no_place expiry.
    let plain_state: String = sqlx::query_scalar("SELECT state FROM tasks WHERE id = $1")
        .bind(plain_turn.as_str())
        .fetch_one(&mut db.conn)
        .await
        .unwrap();
    assert_eq!(plain_state, "pending");
}

/// Regression test for priority inversion under `SKIP LOCKED`: when a higher-
/// priority waiter's lease row is locked during `fill()`, `fill()` must not
/// skip it and grant a lower-priority waiter.
#[tokio::test]
async fn fill_does_not_skip_locked_urgent_waiter_for_lower_priority() {
    use daimyo_types::ids::TaskId;

    let mut db = fresh().await;
    let late = TaskId::generate();
    let urgent = TaskId::generate();
    insert_turn(&mut db.conn, late.as_str(), "pending").await;
    insert_turn(&mut db.conn, urgent.as_str(), "pending").await;
    groups::stand(&mut db.conn, &late).await.unwrap();
    groups::stand(&mut db.conn, &urgent).await.unwrap();
    groups::set_rank(
        &mut db.conn,
        ORG,
        groups::Ranked::Task(urgent.as_str()),
        Some(1),
        None,
        None,
    )
    .await
    .unwrap();

    // Hold a row lock on the urgent waiter's lease on a second connection.
    let mut lock_conn = PgConnection::connect(&db.url).await.unwrap();
    let mut lock_tx = lock_conn.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM leases WHERE holder_task_id = $1 FOR UPDATE")
        .bind(urgent.as_str())
        .fetch_one(&mut *lock_tx)
        .await
        .unwrap();

    db.fill().await;

    let statuses: Vec<(String, String)> = sqlx::query_as(
        "SELECT holder_task_id, status FROM leases WHERE scope_id = $1 ORDER BY priority, holder_task_id",
    )
    .bind(AGENTS)
    .fetch_all(&mut db.conn)
    .await
    .unwrap();
    assert_eq!(
        statuses,
        vec![
            (urgent.as_str().to_owned(), "waiting".to_owned()),
            (late.as_str().to_owned(), "waiting".to_owned()),
        ],
        "fill must not grant late while urgent is locked"
    );

    lock_tx.commit().await.unwrap();
    db.fill().await;

    let statuses: Vec<(String, String)> = sqlx::query_as(
        "SELECT holder_task_id, status FROM leases WHERE scope_id = $1 ORDER BY priority, holder_task_id",
    )
    .bind(AGENTS)
    .fetch_all(&mut db.conn)
    .await
    .unwrap();
    assert_eq!(
        statuses,
        vec![
            (urgent.as_str().to_owned(), "held".to_owned()),
            (late.as_str().to_owned(), "waiting".to_owned()),
        ],
        "once unlocked, urgent must get the place first"
    );
}

/// Regression test for stale rank overwrite in `stand()`: a concurrent
/// `set_rank(Task)` must not be overwritten back to the old priority.
#[tokio::test]
async fn stand_refresh_does_not_overwrite_concurrent_rank_change() {
    use daimyo_types::ids::TaskId;

    let mut db = fresh().await;
    let urgent = TaskId::generate();
    insert_turn(&mut db.conn, urgent.as_str(), "pending").await;
    groups::stand(&mut db.conn, &urgent).await.unwrap();

    let url_rank = db.url.clone();
    let url_stand = db.url.clone();
    let url_obs = db.url.clone();
    let task_id = urgent.clone();

    let mut rank_conn = PgConnection::connect(&url_rank).await.unwrap();
    let mut rank_tx = rank_conn.begin().await.unwrap();
    groups::set_rank(
        &mut rank_tx,
        ORG,
        groups::Ranked::Task(urgent.as_str()),
        Some(1),
        None,
        None,
    )
    .await
    .unwrap();

    let mut stand_conn = PgConnection::connect(&url_stand).await.unwrap();
    let stand_handle =
        tokio::spawn(async move { groups::stand(&mut stand_conn, &task_id).await.unwrap() });

    // Wait until `stand()` blocks on the task row lock held by `rank_tx`.
    let mut obs_conn = PgConnection::connect(&url_obs).await.unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut blocked = false;
    while tokio::time::Instant::now() < deadline {
        blocked = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND wait_event_type = 'Lock'
                   AND query LIKE '%FOR SHARE%'
             )",
        )
        .fetch_one(&mut obs_conn)
        .await
        .unwrap();
        if blocked {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(blocked, "stand() must wait for task lock held by set_rank");

    rank_tx.commit().await.unwrap();
    stand_handle.await.unwrap();

    let priority: i16 = sqlx::query_scalar("SELECT priority FROM leases WHERE holder_task_id = $1")
        .bind(urgent.as_str())
        .fetch_one(&mut db.conn)
        .await
        .unwrap();
    assert_eq!(priority, 1, "stand() must preserve newly committed rank");
}

async fn insert_session_row(conn: &mut PgConnection, id: &str, expires_in_secs: i64) {
    sqlx::query(
        "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner,
             state, idle_ttl_s, max_lifetime_s, expires_at)
         VALUES ($1, $2, $3, 'builder', 'r1', 'study', 'owner',
             'hot', 600, 86400, now() + ($4::bigint * interval '1 second'))",
    )
    .bind(id)
    .bind(ORG)
    .bind(PROJECT)
    .bind(expires_in_secs)
    .execute(&mut *conn)
    .await
    .unwrap();
}

async fn insert_session_turn(
    conn: &mut PgConnection,
    task: &str,
    session: &str,
    created_secs_ago: i64,
    budget_secs: i64,
    parent: Option<&str>,
    background_call: bool,
) {
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input,
             trigger, principal, created_at, deadline, session_id, execution_budget_secs,
             parent_task_id, background_call)
         VALUES ($1, $2, $3, 'builder', 'study', 'r1', 'pending', '{}', '{}', 'owner',
             now() - ($4::bigint * interval '1 second'),
             now() - ($4::bigint * interval '1 second') + ($5::bigint * interval '1 second'),
             $6, $5, $7, $8)",
    )
    .bind(task)
    .bind(ORG)
    .bind(PROJECT)
    .bind(created_secs_ago)
    .bind(budget_secs)
    .bind(session)
    .bind(parent)
    .bind(background_call)
    .execute(&mut *conn)
    .await
    .unwrap();
}

/// A session turn that waited 2h behind an earlier turn in the same session
/// and then 1h in the lease queue starts with its full 2h execution budget
/// once granted, while `sessions.expires_at` and `queue_waited_secs` only
/// reflect the 1h lease wait (never double-counting active session time).
#[tokio::test]
async fn session_turn_execution_budget_credits_pre_lease_and_lease_wait_once() {
    use daimyo_types::ids::TaskId;

    let mut db = fresh().await;
    let session = "sess-budget";
    insert_session_row(&mut db.conn, session, 7 * 86_400).await;
    let session_before: DateTime<Utc> =
        sqlx::query_scalar("SELECT expires_at FROM sessions WHERE id = $1")
            .bind(session)
            .fetch_one(&mut db.conn)
            .await
            .unwrap();

    let t = TaskId::generate();
    // Submitted 3h ago with a 2h budget (submission deadline already 1h past).
    insert_session_turn(
        &mut db.conn,
        t.as_str(),
        session,
        3 * 3600,
        2 * 3600,
        None,
        false,
    )
    .await;
    assert_eq!(
        groups::stand(&mut db.conn, &t).await.unwrap(),
        groups::Standing::Wait
    );
    // Entered the lease queue 1h ago (2h pre-lease session wait + 1h lease wait).
    sqlx::query(
        "UPDATE leases SET created_at = now() - interval '1 hour' WHERE holder_task_id = $1",
    )
    .bind(t.as_str())
    .execute(&mut db.conn)
    .await
    .unwrap();

    db.fill().await;
    assert!(matches!(
        groups::stand(&mut db.conn, &t).await.unwrap(),
        groups::Standing::Begun { .. }
    ));

    let (deadline, started, waited_secs, credited_at): (
        DateTime<Utc>,
        Option<bool>,
        Option<i64>,
        Option<DateTime<Utc>>,
    ) = sqlx::query_as(
        "SELECT deadline, queue_started, queue_waited_secs, queue_credited_at
         FROM tasks WHERE id = $1",
    )
    .bind(t.as_str())
    .fetch_one(&mut db.conn)
    .await
    .unwrap();
    let left = (deadline - Utc::now()).num_seconds();
    assert!(
        (7190..=7210).contains(&left),
        "expected full 2h execution budget on grant, got {left}s"
    );
    assert_eq!(started, Some(true));
    assert!(
        waited_secs.is_some_and(|w| (3590..=3610).contains(&w)),
        "expected ~3600s lease wait recorded, got {waited_secs:?}"
    );
    assert!(credited_at.is_some());

    let session_after: DateTime<Utc> =
        sqlx::query_scalar("SELECT expires_at FROM sessions WHERE id = $1")
            .bind(session)
            .fetch_one(&mut db.conn)
            .await
            .unwrap();
    let session_ext = (session_after - session_before).num_seconds();
    assert!(
        (3590..=3610).contains(&session_ext),
        "session expiry should extend by ~1h lease wait only, got {session_ext}s"
    );

    // A legacy pre-0164 session turn with NULL execution_budget_secs derives
    // its budget from (deadline - created_at) instead of collapsing to zero.
    let legacy = TaskId::generate();
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input,
             trigger, principal, created_at, deadline, session_id)
         VALUES ($1, $2, $3, 'builder', 'study', 'r1', 'pending', '{}', '{}', 'owner',
             now() - interval '3 hours', now() - interval '1 hour', $4)",
    )
    .bind(legacy.as_str())
    .bind(ORG)
    .bind(PROJECT)
    .bind(session)
    .execute(&mut db.conn)
    .await
    .unwrap();
    let (legacy_eff, legacy_now) = groups::start_session_turn_clock(&mut db.conn, &legacy)
        .await
        .unwrap()
        .unwrap();
    let legacy_left = (legacy_eff - legacy_now).num_seconds();
    assert!(
        (7190..=7210).contains(&legacy_left),
        "legacy NULL budget must recover 2h from deadline - created_at, got {legacy_left}s"
    );
}

/// Releasing an unusable held turn place during Molecule capacity backoff
/// frees the slot for a runnable peer, skips the paused session during `fill`,
/// preserves rank/seniority, issues a higher fencing token on re-grant, and
/// never double-counts machine wait credit or task execution budget.
#[tokio::test]
async fn release_unusable_turn_places_preserves_rank_and_prevents_double_credit() {
    use daimyo_types::ids::TaskId;

    let mut db = fresh().await;
    let session = "sess-cap";
    insert_session_row(&mut db.conn, session, 7 * 86_400).await;
    let t = TaskId::generate();
    insert_session_turn(&mut db.conn, t.as_str(), session, 1200, 3600, None, false).await;
    groups::set_rank(
        &mut db.conn,
        ORG,
        groups::Ranked::Task(t.as_str()),
        Some(2),
        Some("key-a"),
        Some("0001"),
    )
    .await
    .unwrap();
    assert_eq!(
        groups::stand(&mut db.conn, &t).await.unwrap(),
        groups::Standing::Wait
    );
    sqlx::query(
        "UPDATE leases SET created_at = now() - interval '20 minutes' WHERE holder_task_id = $1",
    )
    .bind(t.as_str())
    .execute(&mut db.conn)
    .await
    .unwrap();
    insert_machine_instance(
        &mut db.conn,
        "m-cap",
        "studying",
        Some(t.as_str()),
        1200,
        -60,
    )
    .await;

    db.fill().await;
    let (tok1, created1, since1): (i64, DateTime<Utc>, DateTime<Utc>) = sqlx::query_as(
        "SELECT fencing_token, created_at, since FROM leases WHERE holder_task_id = $1",
    )
    .bind(t.as_str())
    .fetch_one(&mut db.conn)
    .await
    .unwrap();
    assert!(matches!(
        groups::stand(&mut db.conn, &t).await.unwrap(),
        groups::Standing::Begun { .. }
    ));

    // Pause session for Molecule capacity and release its held turn place.
    sqlx::query(
        "UPDATE sessions SET capacity_wait_until = now() + interval '30 seconds' WHERE id = $1",
    )
    .bind(session)
    .execute(&mut db.conn)
    .await
    .unwrap();
    assert_eq!(
        groups::release_unusable_turn_places(&mut db.conn, session)
            .await
            .unwrap(),
        1
    );

    #[derive(sqlx::FromRow)]
    struct ReleasedLease {
        status: String,
        priority: i16,
        order_key: Option<String>,
        fencing_token: Option<i64>,
        begun_at: Option<DateTime<Utc>>,
        created_at: DateTime<Utc>,
        since: DateTime<Utc>,
    }

    let released: ReleasedLease = sqlx::query_as(
        "SELECT status, priority, order_key, fencing_token, begun_at, created_at, since
         FROM leases WHERE holder_task_id = $1",
    )
    .bind(t.as_str())
    .fetch_one(&mut db.conn)
    .await
    .unwrap();
    assert_eq!(released.status, "waiting");
    assert_eq!(released.priority, 2);
    assert_eq!(released.order_key.as_deref(), Some("0001"));
    assert!(released.fencing_token.is_none());
    assert!(released.begun_at.is_none());
    assert_eq!(released.created_at, created1);
    assert_eq!(released.since, since1);

    // While paused, a lower-priority runnable peer gets the freed place.
    let other = TaskId::generate();
    insert_turn(&mut db.conn, other.as_str(), "pending").await;
    groups::stand(&mut db.conn, &other).await.unwrap();
    db.fill().await;
    let other_status: String =
        sqlx::query_scalar("SELECT status FROM leases WHERE holder_task_id = $1")
            .bind(other.as_str())
            .fetch_one(&mut db.conn)
            .await
            .unwrap();
    assert_eq!(other_status, "held");

    // Finish peer, clear capacity pause, simulate 10m additional wait since
    // the previous credit, then re-grant and verify zero double-counting.
    sqlx::query("UPDATE tasks SET state = 'succeeded', ended_at = now() WHERE id = $1")
        .bind(other.as_str())
        .execute(&mut db.conn)
        .await
        .unwrap();
    sqlx::query("UPDATE sessions SET capacity_wait_until = NULL WHERE id = $1")
        .bind(session)
        .execute(&mut db.conn)
        .await
        .unwrap();
    sqlx::query("UPDATE tasks SET queue_credited_at = now() - interval '10 minutes' WHERE id = $1")
        .bind(t.as_str())
        .execute(&mut db.conn)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE leases SET created_at = now() - interval '30 minutes' WHERE holder_task_id = $1",
    )
    .bind(t.as_str())
    .execute(&mut db.conn)
    .await
    .unwrap();
    db.fill().await;
    let tok2: i64 =
        sqlx::query_scalar("SELECT fencing_token FROM leases WHERE holder_task_id = $1")
            .bind(t.as_str())
            .fetch_one(&mut db.conn)
            .await
            .unwrap();
    assert!(tok2 > tok1, "re-grant must issue a higher fencing token");
    assert!(matches!(
        groups::stand(&mut db.conn, &t).await.unwrap(),
        groups::Standing::Begun { .. }
    ));

    let visit_wait: i64 = sqlx::query_scalar(
        "SELECT visit_queue_wait_secs FROM machine_instances WHERE id = 'm-cap'",
    )
    .fetch_one(&mut db.conn)
    .await
    .unwrap();
    assert!(
        (1790..=1810).contains(&visit_wait),
        "expected ~1800s total machine wait (20m + 10m, no double-count), got {visit_wait}s"
    );
    let deadline: DateTime<Utc> = sqlx::query_scalar("SELECT deadline FROM tasks WHERE id = $1")
        .bind(t.as_str())
        .fetch_one(&mut db.conn)
        .await
        .unwrap();
    let left = (deadline - Utc::now()).num_seconds();
    assert!(
        (3590..=3610).contains(&left),
        "expected exact 1h budget after re-grant, got {left}s"
    );
}

/// Hard bounds (expired parent for non-background calls, short session expiry)
/// cap the session turn clock, and starting the clock twice after a crash
/// between grant and delivery never resets or extends the deadline.
#[tokio::test]
async fn session_turn_clock_caps_at_hard_parent_and_session_bounds() {
    use daimyo_types::ids::TaskId;

    let mut db = fresh().await;
    let session = "sess-hard";
    insert_session_row(&mut db.conn, session, 7 * 86_400).await;

    let expired_parent = TaskId::generate();
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input,
             trigger, principal, deadline)
         VALUES ($1, $2, $3, 'builder', 'study', 'r1', 'running', '{}', '{}', 'owner',
             now() - interval '10 seconds')",
    )
    .bind(expired_parent.as_str())
    .bind(ORG)
    .bind(PROJECT)
    .execute(&mut db.conn)
    .await
    .unwrap();

    // Non-background child of expired parent settles before launch.
    let child = TaskId::generate();
    insert_session_turn(
        &mut db.conn,
        child.as_str(),
        session,
        300,
        3600,
        Some(expired_parent.as_str()),
        false,
    )
    .await;
    assert!(
        groups::parent_deadline_passed(&mut db.conn, &child)
            .await
            .unwrap()
            .is_some()
    );
    let (eff, db_now) = groups::start_session_turn_clock(&mut db.conn, &child)
        .await
        .unwrap()
        .unwrap();
    assert!(eff <= db_now, "expired parent must cap child deadline");
    let started: Option<bool> = sqlx::query_scalar("SELECT queue_started FROM tasks WHERE id = $1")
        .bind(child.as_str())
        .fetch_one(&mut db.conn)
        .await
        .unwrap();
    assert_eq!(started, Some(false));

    // Background child of expired parent is not capped by the parent.
    let bg = TaskId::generate();
    insert_session_turn(
        &mut db.conn,
        bg.as_str(),
        session,
        300,
        3600,
        Some(expired_parent.as_str()),
        true,
    )
    .await;
    assert!(
        groups::parent_deadline_passed(&mut db.conn, &bg)
            .await
            .unwrap()
            .is_none()
    );
    let (bg_eff, bg_now) = groups::start_session_turn_clock(&mut db.conn, &bg)
        .await
        .unwrap()
        .unwrap();
    assert!((bg_eff - bg_now).num_seconds() >= 3590);

    // Calling start_session_turn_clock again after a crash between grant and
    // delivery never extends a deadline that already started ticking.
    sqlx::query("UPDATE tasks SET deadline = now() + interval '1800 seconds' WHERE id = $1")
        .bind(bg.as_str())
        .execute(&mut db.conn)
        .await
        .unwrap();
    let (after_crash, crash_now) = groups::start_session_turn_clock(&mut db.conn, &bg)
        .await
        .unwrap()
        .unwrap();
    let remaining = (after_crash - crash_now).num_seconds();
    assert!(
        (1790..=1810).contains(&remaining),
        "already-started turn must not reset its clock, got {remaining}s"
    );

    // Short session expiry caps a larger operation budget.
    let short_session = "sess-short";
    insert_session_row(&mut db.conn, short_session, 30).await;
    let short_turn = TaskId::generate();
    insert_session_turn(
        &mut db.conn,
        short_turn.as_str(),
        short_session,
        5,
        3600,
        None,
        false,
    )
    .await;
    let (short_eff, short_now) = groups::start_session_turn_clock(&mut db.conn, &short_turn)
        .await
        .unwrap()
        .unwrap();
    let short_left = (short_eff - short_now).num_seconds();
    assert!(
        (25..=32).contains(&short_left),
        "session expiry must cap execution budget, got {short_left}s"
    );
}

#[tokio::test]
async fn workflow_child_deadline_is_capped_at_workflow_run_deadline_after_queue_wait() {
    use daimyo_types::ids::TaskId;

    let mut db = fresh().await;
    let run_id = "01JWFCAPLONGWAIT0000000000";
    sqlx::query(
        "INSERT INTO workflows (org_id, project, name, generation, spec) \
         VALUES ($1, $2, 'wf-cap', 1, '{}')",
    )
    .bind(ORG)
    .bind(PROJECT)
    .execute(&mut db.conn)
    .await
    .unwrap();
    let run_deadline = Utc::now() + Duration::minutes(10);
    sqlx::query(
        "INSERT INTO workflow_runs (id, org_id, project, workflow, generation, input, state, \
             deadline, trigger, principal) \
         VALUES ($1, $2, $3, 'wf-cap', 1, '{}', 'running', $4, '{}', 'owner')",
    )
    .bind(run_id)
    .bind(ORG)
    .bind(PROJECT)
    .bind(run_deadline)
    .execute(&mut db.conn)
    .await
    .unwrap();

    let blocker = TaskId::generate();
    let child = TaskId::generate();
    insert_turn(&mut db.conn, blocker.as_str(), "admitted").await;
    groups::stand(&mut db.conn, &blocker).await.unwrap();
    db.fill().await;
    groups::stand(&mut db.conn, &blocker).await.unwrap();

    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, \
             trigger, principal, created_at, deadline) \
         VALUES ($1, $2, $3, 'builder', 'study', 'r1', 'pending', '{}', $4, 'owner', \
             now() - interval '2 hours', now() + interval '5 minutes')",
    )
    .bind(child.as_str())
    .bind(ORG)
    .bind(PROJECT)
    .bind(json!({"kind": "workflow", "by": "owner", "workflow_run_id": run_id}))
    .execute(&mut db.conn)
    .await
    .unwrap();
    assert_eq!(
        groups::stand(&mut db.conn, &child).await.unwrap(),
        groups::Standing::Wait
    );
    sqlx::query(
        "UPDATE leases SET created_at = now() - interval '2 hours' WHERE holder_task_id = $1",
    )
    .bind(child.as_str())
    .execute(&mut db.conn)
    .await
    .unwrap();

    // Free blocker so child is granted its place and its deadline credit runs.
    sqlx::query("UPDATE tasks SET state = 'succeeded', ended_at = now() WHERE id = $1")
        .bind(blocker.as_str())
        .execute(&mut db.conn)
        .await
        .unwrap();
    db.fill().await;
    match groups::stand(&mut db.conn, &child).await.unwrap() {
        groups::Standing::Begun { group, waited } => {
            assert_eq!(group, "agents");
            assert!(waited >= 7190.0, "expected ~2h wait credit, got {waited}s");
        }
        other => panic!("expected Standing::Begun, got {other:?}"),
    }

    let capped: DateTime<Utc> = sqlx::query_scalar("SELECT deadline FROM tasks WHERE id = $1")
        .bind(child.as_str())
        .fetch_one(&mut db.conn)
        .await
        .unwrap();
    assert!(
        capped >= run_deadline - Duration::seconds(5)
            && capped <= run_deadline + Duration::seconds(1),
        "queue wait credit must cap workflow child at run.deadline (capped={capped}, run_deadline={run_deadline})"
    );
}

/// Agent- and operation-scoped turn groups isolate lightweight workloads from
/// heavy catch-all pools without any overflow bypass.
#[tokio::test]
async fn turn_groups_route_by_agent_and_operation_independently() {
    let mut db = fresh().await;
    sqlx::query("UPDATE orgs SET spec = $1 WHERE org_id = $2")
        .bind(json!({"leaseGroups": {
            "stateless": {
                "capacity": 1,
                "projects": [PROJECT],
                "agents": ["reviewer"],
                "lifetime": "turn"
            },
            "agents": {
                "capacity": 1,
                "projects": [PROJECT],
                "lifetime": "turn"
            }
        }}))
        .bind(ORG)
        .execute(&mut db.conn)
        .await
        .unwrap();

    let builder_t = daimyo_types::ids::TaskId::generate();
    let reviewer_t = daimyo_types::ids::TaskId::generate();
    for (id, agent, op) in [
        (&builder_t, "builder", "implement"),
        (&reviewer_t, "reviewer", "audit-release"),
    ] {
        sqlx::query(
            "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input,
                 trigger, principal, deadline)
             VALUES ($1, $2, $3, $4, $5, 'r1', 'admitted', '{}', '{}', 'owner', now() + interval '1 hour')",
        )
        .bind(id.as_str())
        .bind(ORG)
        .bind(PROJECT)
        .bind(agent)
        .bind(op)
        .execute(&mut db.conn)
        .await
        .unwrap();
    }

    assert_eq!(
        groups::stand(&mut db.conn, &builder_t).await.unwrap(),
        groups::Standing::Wait
    );
    assert_eq!(
        groups::stand(&mut db.conn, &reviewer_t).await.unwrap(),
        groups::Standing::Wait
    );
    db.fill().await;

    // Both start simultaneously in separate pools even though each pool has capacity 1.
    match groups::stand(&mut db.conn, &builder_t).await.unwrap() {
        groups::Standing::Begun { group, .. } => assert_eq!(group, "agents"),
        other => panic!("builder expected agents pool, got {other:?}"),
    }
    match groups::stand(&mut db.conn, &reviewer_t).await.unwrap() {
        groups::Standing::Begun { group, .. } => assert_eq!(group, "stateless"),
        other => panic!("reviewer expected stateless pool, got {other:?}"),
    }
}
