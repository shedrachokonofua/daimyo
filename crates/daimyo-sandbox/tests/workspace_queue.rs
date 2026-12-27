//! Starting a swarm's pod when there is no room, against a small fake
//! Kubernetes API and a real PostgreSQL: the start waits and keeps its pod,
//! starts ask the quota in order, and a restart continues a start
//! (docs/specs/2026-12-23-workspace-queue-design.md).
//!
//! Needs `DAIMYO_TEST_DATABASE_URL`, like `service.rs`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, Request, ResponseTemplate, matchers::any};

use daimyo_sandbox::{SandboxConfig, SandboxService, StaticPolicies};
use daimyo_store::Store;
use daimyo_store::sandboxes::{self, OwnerKind, SandboxState};
use daimyo_store::{swarm_sandbox_slots as slots, workspace_queue as queue};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, SessionId};
use daimyo_types::principal::Principal;
use daimyo_types::swarm::SwarmIdentity;
use daimyo_types::workload::Workload;

const ORG: &str = "seven30";
const PODS: &str = "/api/v1/namespaces/seven30-tasks/pods";

/// The cluster: which pods exist and what it says about new ones.
#[derive(Default)]
struct Cluster {
    /// Pods in order of creation.
    pods: Vec<String>,
    /// Names of refused creates, in order.
    refused: Vec<String>,
    deleted: Vec<String>,
    room: bool,
    quota_full: bool,
    broken_image: bool,
    /// If set, reject watch requests and signal that the fallback is needed.
    reject_watches: Option<Arc<tokio::sync::Notify>>,
}

impl Cluster {
    fn pod(&self, name: &str) -> Value {
        let status = if self.broken_image {
            json!({"phase": "Failed"})
        } else if self.room {
            json!({"phase": "Running"})
        } else {
            json!({"phase": "Pending", "conditions": [{
                "type": "PodScheduled", "status": "False", "reason": "Unschedulable",
                "message": "0/9 nodes are available: 9 Insufficient memory."
            }]})
        };
        json!({
            "apiVersion": "v1", "kind": "Pod", "status": status,
            "metadata": {"name": name, "namespace": "seven30-tasks", "resourceVersion": "1", "uid": name},
        })
    }

    fn answer(&mut self, request: &Request) -> ResponseTemplate {
        let path = request.url.path();
        let query = request.url.query().unwrap_or("").to_owned();
        let name = path.strip_prefix(&format!("{PODS}/")).map(str::to_owned);
        match (request.method.as_str(), name) {
            ("POST", None) if path == PODS => {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                let name = body["metadata"]["name"].as_str().unwrap().to_owned();
                if self.quota_full {
                    self.refused.push(name.clone());
                    return status(
                        403,
                        &format!("pods \"{name}\" is forbidden: exceeded quota: tasks"),
                    );
                }
                if self.pods.contains(&name) {
                    return status(409, "already exists");
                }
                self.pods.push(name.clone());
                ResponseTemplate::new(201).set_body_json(self.pod(&name))
            }
            ("DELETE", Some(name)) => {
                self.pods.retain(|pod| *pod != name);
                self.deleted.push(name.clone());
                ResponseTemplate::new(200).set_body_json(self.pod(&name))
            }
            ("GET", Some(name)) if self.pods.contains(&name) => {
                ResponseTemplate::new(200).set_body_json(self.pod(&name))
            }
            ("GET", None) if path == PODS => {
                let listed: Vec<Value> = self
                    .pods
                    .iter()
                    .filter(|pod| query.contains(pod.as_str()))
                    .map(|pod| self.pod(pod))
                    .collect();
                if !query.contains("watch=") {
                    return ResponseTemplate::new(200).set_body_json(json!({
                        "apiVersion": "v1", "kind": "PodList",
                        "metadata": {"resourceVersion": "1"}, "items": listed,
                    }));
                }
                if let Some(failed) = &self.reject_watches {
                    failed.notify_one();
                    return status(500, "no watches today");
                }
                let events: String = listed
                    .iter()
                    .map(|pod| format!("{}\n", json!({"type": "MODIFIED", "object": pod})))
                    .collect();
                ResponseTemplate::new(200)
                    .set_body_string(events)
                    .set_delay(Duration::from_millis(100))
            }
            _ => status(404, "not found"),
        }
    }
}

fn status(code: u16, message: &str) -> ResponseTemplate {
    ResponseTemplate::new(code).set_body_json(json!({
        "apiVersion": "v1", "kind": "Status", "status": "Failure", "message": message,
        "reason": "", "code": code,
    }))
}

struct World {
    store: Store,
    cluster: Arc<Mutex<Cluster>>,
    server: MockServer,
}

impl World {
    async fn new(cluster: Cluster) -> Self {
        let base = std::env::var("DAIMYO_TEST_DATABASE_URL")
            .expect("DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with `task dev:up`");
        let owner = daimyo_store::create_test_database(&base).await.unwrap();
        Store::migrate(&owner).await.unwrap();
        let mut api = url::Url::parse(&owner).unwrap();
        api.set_username("daimyo_api").unwrap();
        let store = Store::connect(api.as_str(), &owner).await.unwrap();
        let mut tx = store.engine_tx().await.unwrap();
        daimyo_store::orgs::upsert(&mut tx, ORG, &json!({"quotas": {}}), 1)
            .await
            .unwrap();
        let class = json!({
            "image": "registry.example/vm@sha256:0000000000000000000000000000000000000000000000000000000000000000",
            "resources": {"cpu": "4", "memory": "8Gi", "workspace": "20Gi"},
            "defaultTtl": "1h", "maxTtl": "24h", "swarm": {}
        });
        sandboxes::upsert_class(&mut tx, ORG, "vm", &class, 1, true)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let cluster = Arc::new(Mutex::new(cluster));
        let server = MockServer::start().await;
        let answering = cluster.clone();
        Mock::given(any())
            .respond_with(move |request: &Request| answering.lock().unwrap().answer(request))
            .mount(&server)
            .await;
        Self {
            store,
            cluster,
            server,
        }
    }

    /// One server replica.
    fn replica(&self) -> SandboxService {
        let policies = StaticPolicies::empty().with(
            ORG,
            "create",
            r#"permit (principal, action == Action::"sandbox::create", resource is SandboxClass);"#,
        );
        SandboxService::with_policies(
            kube::Client::try_from(kube::Config::new(self.server.uri().parse().unwrap())).unwrap(),
            self.store.share(),
            SandboxConfig::default(),
            Arc::new(policies),
        )
    }

    /// An open swarm with one member at work.
    async fn member(&self) -> Principal {
        let (swarm, session) = (ulid(), ulid());
        let owner = Principal::User {
            org: OrgName::new(ORG).unwrap(),
            id: "shdrch".to_owned(),
            groups: vec![],
        };
        let mut conn = self.store.engine_conn().await.unwrap();
        sqlx::query(
            "INSERT INTO swarms (id, org_id, project, owner, state, ttl_s, expires_at, sandbox, sandbox_principal)
             VALUES ($1, $2, 'cicada', 'user:shdrch', 'open', 3600, now() + interval '2 hours', $3, $4)",
        )
        .bind(&swarm)
        .bind(ORG)
        .bind(json!({"class": "vm", "roles": ["builder"]}))
        .bind(serde_json::to_value(&owner).unwrap())
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, state,
             idle_ttl_s, max_lifetime_s, expires_at, swarm_id, swarm_alias)
             VALUES ($1, $2, 'cicada', 'builder', 'r-1', 'turn', 'user:shdrch', 'hot', 60, 600,
                     now() + interval '1 hour', $3, 'builder')",
        )
        .bind(&session)
        .bind(ORG)
        .bind(&swarm)
        .execute(&mut *conn)
        .await
        .unwrap();
        Principal::Workload {
            trust: Default::default(),
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new("cicada").unwrap(),
            agent: AgentName::new("builder").unwrap(),
            workload: Workload::Session(SessionId::new(&session).unwrap()),
            revision: RevisionId::new("r-1").unwrap(),
            act: None,
            swarm: Some(SwarmIdentity {
                id: swarm.parse().unwrap(),
                alias: "builder".to_owned(),
            }),
        }
    }

    /// `(id, state)` of every sandbox, oldest first.
    async fn sandboxes(&self) -> Vec<(String, String)> {
        sqlx::query_as("SELECT id, state FROM sandboxes ORDER BY created_at, id")
            .fetch_all(&mut *self.store.engine_conn().await.unwrap())
            .await
            .unwrap()
    }

    /// What the starts wait for, oldest first.
    async fn waits(&self) -> Vec<Option<String>> {
        sqlx::query_scalar(
            "SELECT waiting_for FROM swarm_pod_launches ORDER BY created_at, sandbox_id",
        )
        .fetch_all(&mut *self.store.engine_conn().await.unwrap())
        .await
        .unwrap()
    }

    async fn until(&self, what: &str, states: &[&str], waits: &[Option<&str>]) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
        loop {
            let (now, queue) = (self.sandboxes().await, self.waits().await);
            if now.iter().map(|(_, state)| state).eq(states)
                && queue.iter().map(Option::as_deref).eq(waits.iter().copied())
            {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{what}: {now:?} waiting for {queue:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

fn ulid() -> String {
    ulid::Ulid::generate().to_string()
}

fn call() -> daimyo_exec::proto::Request {
    serde_json::from_value(json!({"op": "glob", "pattern": "**"})).unwrap()
}

/// Starts a call in the background, as a runner's request to `replica`.
fn ask(replica: &SandboxService, member: &Principal) -> tokio::task::JoinHandle<Option<Value>> {
    let (replica, member) = (replica.clone(), member.clone());
    tokio::spawn(async move {
        let answer = replica.swarm_sandbox_call(&member, call()).await;
        answer.err().and_then(|p| p.extra.get("queued").cloned())
    })
}

// Move only the current test's timer wheel, once the real database (or
// fake kube API) confirms the waiter got there. Resume before doing I/O:
// a paused, idle runtime also advances connection and request timeouts.
async fn elapse(duration: Duration) {
    tokio::time::pause();
    tokio::time::advance(duration).await;
    tokio::time::resume();
}

#[tokio::test]
async fn a_start_without_a_node_keeps_its_pod_until_there_is_room() {
    let world = World::new(Cluster::default()).await;
    let member = world.member().await;
    // Two replicas get a call of the same swarm at once.
    let calls = [world.replica(), world.replica()].map(|replica| ask(&replica, &member));
    world.until("no room", &["creating"], &[Some("node")]).await;
    assert!(calls.iter().all(|call| !call.is_finished()));
    elapse(Duration::from_secs(20)).await; // request hold
    for call in calls {
        assert_eq!(
            call.await.unwrap(),
            Some(json!(true)),
            "told to keep asking"
        );
    }
    let id = world.sandboxes().await[0].0.clone();
    world.cluster.lock().unwrap().room = true;
    world.until("room", &["ready"], &[]).await;
    assert_eq!(world.sandboxes().await[0].0, id);
    let cluster = world.cluster.lock().unwrap();
    assert_eq!(cluster.pods, [daimyo_sandbox::pod_name(&id)]);
    assert!(cluster.deleted.is_empty());
}

#[tokio::test]
async fn a_start_sees_room_without_the_watch() {
    let failed_watch = Arc::new(tokio::sync::Notify::new());
    let world = World::new(Cluster {
        reject_watches: Some(failed_watch.clone()),
        ..Cluster::default()
    })
    .await;
    let member = world.member().await;
    let _call = ask(&world.replica(), &member);
    world.until("no room", &["creating"], &[Some("node")]).await;
    tokio::time::timeout(Duration::from_secs(10), failed_watch.notified())
        .await
        .expect("the watch must actually fail before room appears");
    world.cluster.lock().unwrap().room = true;
    elapse(Duration::from_secs(5)).await; // API retry
    world.until("room", &["ready"], &[]).await;
}

#[tokio::test]
async fn starts_the_quota_refuses_go_in_order_without_a_wake() {
    let world = World::new(Cluster {
        quota_full: true,
        room: true,
        ..Cluster::default()
    })
    .await;
    let (one, two) = (world.member().await, world.member().await);
    let _first = ask(&world.replica(), &one);
    world.until("full", &["creating"], &[Some("quota")]).await;
    let _second = ask(&world.replica(), &two);
    world
        .until("both", &["creating"; 2], &[Some("quota"); 2])
        .await;
    // Nothing in Daimyo tells of the quota change: only the backstop does.
    world.cluster.lock().unwrap().quota_full = false;
    elapse(Duration::from_secs(10)).await; // quota backstop
    world.until("room", &["ready"; 2], &[]).await;
    let names: Vec<String> = world
        .sandboxes()
        .await
        .iter()
        .map(|(id, _)| daimyo_sandbox::pod_name(id))
        .collect();
    let cluster = world.cluster.lock().unwrap();
    assert!(cluster.refused.iter().all(|name| *name == names[0]));
    assert_eq!(cluster.pods, names, "in the order they asked");
    assert!(cluster.deleted.is_empty());
}

#[tokio::test]
async fn a_restarted_server_continues_a_start_with_the_same_pod() {
    let world = World::new(Cluster::default()).await;
    let member = world.member().await;
    let swarm = member.swarm().unwrap().id.to_string();
    // What a killed replica leaves: the row, its start and a pending pod.
    let id = ulid();
    let pod = daimyo_sandbox::pod_name(&id);
    let mut conn = world.store.engine_conn().await.unwrap();
    sandboxes::insert(
        &mut conn,
        &sandboxes::NewSandbox {
            id: id.clone(),
            org: OrgName::new(ORG).unwrap(),
            class: "vm".to_owned(),
            owner_kind: OwnerKind::Principal,
            owner: "user:shdrch".to_owned(),
            image: "registry.example/vm@sha256:abc".to_owned(),
            expires_at: Utc::now() + TimeDelta::hours(1),
            labels: json!({"swarmSandbox": true}),
            pod: pod.clone(),
        },
    )
    .await
    .unwrap();
    slots::set_pod(&mut conn, &swarm, ORG, &id, 1, 900)
        .await
        .unwrap();
    queue::begin_launch(&mut conn, ORG, &swarm, &id)
        .await
        .unwrap();
    sqlx::query("UPDATE swarm_pod_launches SET seen_at = now() - interval '5 minutes'")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("UPDATE sandboxes SET created_at = now() - interval '1 hour', updated_at = now() - interval '1 hour'")
        .execute(&mut *conn)
        .await
        .unwrap();
    // The member still waits for it.
    let Workload::Session(session) = (match &member {
        Principal::Workload { workload, .. } => workload,
        _ => unreachable!(),
    }) else {
        unreachable!()
    };
    queue::want(&mut conn, &swarm, session.as_ref())
        .await
        .unwrap();
    drop(conn);
    world.cluster.lock().unwrap().pods.push(pod.clone());

    let (one, two) = (world.replica(), world.replica());
    // The reaper must not take a waiting start for a dead one.
    one.reap_expired().await.unwrap();
    let (a, b) = tokio::join!(one.sweep_swarm_pods(), two.sweep_swarm_pods());
    a.unwrap();
    b.unwrap();
    world
        .until("continued", &["creating"], &[Some("node")])
        .await;
    world.cluster.lock().unwrap().room = true;
    world.until("room", &["ready"], &[]).await;
    let cluster = world.cluster.lock().unwrap();
    assert_eq!(cluster.pods, [pod]);
    assert!(cluster.deleted.is_empty());
}

#[tokio::test]
async fn a_start_that_waiting_cannot_help_fails() {
    let world = World::new(Cluster {
        broken_image: true,
        ..Cluster::default()
    })
    .await;
    let member = world.member().await;
    let replica = world.replica();
    let call = ask(&replica, &member);
    world
        .until("failed", &[SandboxState::Failed.as_str()], &[])
        .await;
    assert_eq!(call.await.unwrap(), None, "asking again is not enough");
    assert_eq!(world.cluster.lock().unwrap().deleted.len(), 1);
}

#[tokio::test]
async fn org_quota_waits_in_queue_without_self_counting_and_reclaims_same_org_only() {
    let world = World::new(Cluster {
        room: true,
        ..Cluster::default()
    })
    .await;
    // Cap ORG to 1 concurrent sandbox.
    let mut tx = world.store.engine_tx().await.unwrap();
    daimyo_store::orgs::upsert(
        &mut tx,
        ORG,
        &json!({"quotas": {"concurrentSandboxes": 1}}),
        2,
    )
    .await
    .unwrap();
    // Create a second org with a parked pod that must NOT be evicted by ORG's quota waiter.
    let other_org = "other-org";
    daimyo_store::orgs::upsert(
        &mut tx,
        other_org,
        &json!({"quotas": {"concurrentSandboxes": 2}}),
        1,
    )
    .await
    .unwrap();
    let other_swarm = ulid();
    let other_sandbox = ulid();
    let other_session = ulid();
    sqlx::query(
        "INSERT INTO swarms (id, org_id, project, owner, state, ttl_s, expires_at, sandbox, sandbox_pod)
         VALUES ($1, $2, 'p', 'user:u', 'open', 3600, now() + interval '2 hours', $3, $4)",
    )
    .bind(&other_swarm)
    .bind(other_org)
    .bind(json!({"class": "vm", "roles": ["builder"]}))
    .bind(&other_sandbox)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO sandboxes (id, org_id, class, owner_kind, owner, state, image, expires_at, labels, pod)
         VALUES ($1, $2, 'vm', 'principal', 'user:u', 'ready', 'img', now() + interval '1 hour', $3, $4)",
    )
    .bind(&other_sandbox)
    .bind(other_org)
    .bind(json!({"swarm": other_swarm, "swarmSandbox": true}))
    .bind(format!("sbx-{other_sandbox}"))
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, state,
         idle_ttl_s, max_lifetime_s, expires_at, swarm_id, swarm_alias)
         VALUES ($1, $2, 'p', 'builder', 'r-1', 'turn', 'user:u', 'hot', 60, 600,
                 now() + interval '1 hour', $3, 'builder')",
    )
    .bind(&other_session)
    .bind(other_org)
    .bind(&other_swarm)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO swarm_sandbox_slots (sandbox_id, slot, swarm_id, org_id, state, session_id, parked_at)
         VALUES ($1, 0, $2, $3, 'bound', $4, now() - interval '10 minutes')",
    )
    .bind(&other_sandbox)
    .bind(&other_swarm)
    .bind(other_org)
    .bind(&other_session)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // First member in ORG gets the 1 allowed pod. The fake cluster does not
    // implement Kubernetes /exec upgrades, so swarm_sandbox_call fails with
    // "exec upgrade failed" after place() creates the ready pod and binds slot 0.
    let m1 = world.member().await;
    let replica = world.replica();
    let m1_err = replica
        .swarm_sandbox_call(&m1, call())
        .await
        .expect_err("fake cluster does not implement /exec upgrade");
    assert_eq!(m1_err.kind, daimyo_types::problem::ProblemKind::Unavailable);
    assert!(
        m1_err
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("exec upgrade failed")),
        "expected exec upgrade failure after placement, got {m1_err:?}"
    );
    let m1_sandbox = world
        .sandboxes()
        .await
        .into_iter()
        .find(|(id, st)| id != &other_sandbox && st == "ready")
        .expect("m1 pod ready")
        .0;

    // Second member in ORG hits org quota and queues with waiting_for = 'org'
    // instead of failing out of place().
    let m2 = world.member().await;
    let m2_call = ask(&replica, &m2);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let waits = world.waits().await;
        if waits.iter().any(|w| w.as_deref() == Some("org")) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "waits={waits:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!m2_call.is_finished());
    elapse(Duration::from_secs(20)).await; // request hold
    assert_eq!(m2_call.await.unwrap(), Some(json!(true)));

    // Verify count_active_by_org excludes the waiting 'org' row (no self-counting deadlock).
    let mut conn = world.store.engine_conn().await.unwrap();
    let active = sandboxes::count_active_by_org(&mut conn, &OrgName::new(ORG).unwrap())
        .await
        .unwrap();
    assert_eq!(active, 1);

    // Park m1's slot; sweep must reclaim m1's parked pod (same org) and NOT other_org's pod!
    let m1_slot = slots::held_by(
        &mut conn,
        &match &m1 {
            Principal::Workload { swarm: Some(s), .. } => s.id.to_string(),
            _ => unreachable!(),
        },
        &match &m1 {
            Principal::Workload {
                workload: Workload::Session(id),
                ..
            } => id.to_string(),
            _ => unreachable!(),
        },
    )
    .await
    .unwrap()
    .unwrap();
    let mut to_release = slots::to_release(&mut conn, Utc::now() - TimeDelta::minutes(2), 64)
        .await
        .unwrap();
    assert!(
        to_release.iter().all(|s| s.sandbox_id != other_sandbox),
        "org waiter must never evict another org's parked pod: {to_release:?}"
    );
    // Register a live remote command on m1: park & to_release MUST refuse it!
    let m1_session = match &m1 {
        Principal::Workload {
            workload: Workload::Session(id),
            ..
        } => id.clone(),
        _ => unreachable!(),
    };
    daimyo_store::session_jobs::register_remote_command(
        &mut conn,
        &m1_session,
        ORG,
        "bg-job-1",
        "sleep 60",
        "",
        "tc-1",
        "sleeper",
    )
    .await
    .unwrap();
    assert!(!slots::park(&mut conn, &m1_slot).await.unwrap());
    assert!(
        slots::begin_release(&mut conn, &m1_slot)
            .await
            .unwrap()
            .is_none()
    );

    // Settle the remote job -> now parking & reclaim succeed for m1_sandbox!
    daimyo_store::session_jobs::settle_remote_command(
        &mut conn,
        &m1_session,
        "bg-job-1",
        daimyo_types::jobs::JobState::Succeeded,
        Some(0),
        "exit 0",
        Some(0),
    )
    .await
    .unwrap();
    assert!(slots::park(&mut conn, &m1_slot).await.unwrap());
    to_release = slots::to_release(&mut conn, Utc::now() - TimeDelta::minutes(2), 64)
        .await
        .unwrap();
    assert!(to_release.iter().any(|s| s.sandbox_id == m1_sandbox));
    assert!(to_release.iter().all(|s| s.sandbox_id != other_sandbox));
}
