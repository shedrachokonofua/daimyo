//! Integration tests for the trigger consumer (§12.3, W6).
//!
//! These need the dev stack: `DAIMYO_TEST_DATABASE_URL` and
//! `DAIMYO_TEST_NATS_URL` (see `scripts/dev-native.sh`). Each test migrates its
//! own database and consumes from its own org, so tests run in parallel.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use daimyo_authz::Authorizer;
use daimyo_events::{NatsConfig, NatsConn, NatsRouter, ensure_streams};
use daimyo_store::{Store, agents, workflow_runs, workflows};
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{OrgName, RunId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::run::{RunState, TriggerInfo, TriggerKind};
use daimyo_workflow::{
    CreateRunRequest, RunLauncher, RunRef, StartWorkflow, TriggerConsumer, WorkflowAdmission,
    WorkflowDeps,
};
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use tokio::time::timeout;

/// The admin URL of the dev PostgreSQL.
fn database_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack and export \
             DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

/// The NATS URL of the dev stack.
fn nats_url() -> String {
    std::env::var("DAIMYO_TEST_NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_owned())
}

/// Rewrites a `postgres://user:pass@host:port/db` URL for another role and database.
fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

/// Migrates a fresh database and returns a store over it.
async fn fresh_store() -> Store {
    let base = database_url();
    let name = format!(
        "daimyo_test_{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    );
    let mut conn = PgConnection::connect(&base).await.expect("connect");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&mut conn)
        .await
        .expect("create database");
    conn.close().await.expect("close");
    let owner = url_for(&base, "daimyo", &name);
    Store::migrate(&owner).await.expect("migrate");
    Store::connect(&url_for(&base, "daimyo_api", &name), &owner)
        .await
        .expect("connect pools")
}

/// An org name unique to this test, so its streams never collide.
fn unique_org() -> OrgName {
    let suffix = ulid::Ulid::generate()
        .to_string()
        .to_lowercase()
        .chars()
        .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        .take(20)
        .collect::<String>();
    OrgName::new(format!("t{suffix}")).expect("org parses")
}

/// A NATS router over the dev stack.
async fn router() -> NatsRouter {
    NatsRouter::connect(&NatsConfig {
        default: NatsConn {
            url: nats_url(),
            creds_file: None,
        },
        orgs: Default::default(),
    })
    .await
    .expect("nats connects")
}

/// An in-memory launcher. `start_run` is idempotent on the key and completes
/// the run with the scripted output immediately.
struct FakeLauncher {
    inner: Mutex<FakeInner>,
}

struct FakeInner {
    outputs: HashMap<String, Value>,
    runs: HashMap<String, (RunState, Value)>,
    by_key: HashMap<String, String>,
    starts: usize,
    /// Operations whose runs stay `Running` until [`FakeLauncher::complete_all`].
    held: HashMap<String, bool>,
}

impl FakeLauncher {
    fn new(outputs: &[(&str, Value)]) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(FakeInner {
                outputs: outputs
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), value.clone()))
                    .collect(),
                runs: HashMap::new(),
                by_key: HashMap::new(),
                starts: 0,
                held: HashMap::new(),
            }),
        })
    }

    fn starts(self: &Arc<Self>) -> usize {
        Arc::clone(self).inner.lock().expect("lock").starts
    }

    /// Holds `agent/operation` runs in `Running` until [`FakeLauncher::complete_all`].
    fn hold(&self, key: &str) {
        self.inner
            .lock()
            .expect("lock")
            .held
            .insert(key.to_owned(), true);
    }

    /// Completes every held run with its scripted output, as the run engine
    /// would — without calling the workflow hook.
    fn complete_all(&self) {
        let mut inner = self.inner.lock().expect("lock");
        for (state, _) in inner.runs.values_mut() {
            *state = RunState::Succeeded;
        }
    }
}

#[async_trait]
impl RunLauncher for FakeLauncher {
    async fn start_run(
        &self,
        _principal: &Principal,
        req: CreateRunRequest,
    ) -> Result<RunRef, Problem> {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.by_key.get(&req.idempotency_key) {
            return Ok(RunRef {
                id: existing.parse().expect("run id"),
            });
        }
        let id = RunId::generate();
        let key = format!("{}/{}", req.agent, req.operation);
        let output = inner.outputs.get(&key).cloned().unwrap_or(Value::Null);
        inner.starts += 1;
        let held = inner.held.get(&key).copied().unwrap_or(false);
        inner.runs.insert(
            id.to_string(),
            (
                if held {
                    RunState::Running
                } else {
                    RunState::Succeeded
                },
                output,
            ),
        );
        inner
            .by_key
            .insert(req.idempotency_key.clone(), id.to_string());
        Ok(RunRef { id })
    }

    async fn run_state(&self, run: &RunId) -> Result<(RunState, Option<Value>), Problem> {
        let inner = self.inner.lock().expect("lock");
        let existing = inner
            .runs
            .get(run.as_str())
            .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
        Ok((existing.0, Some(existing.1.clone())))
    }
}

/// Permits every workflow and human-task action for the fixture org.
struct BaselineAuthz;

#[async_trait]
impl daimyo_workflow::AuthzSource for BaselineAuthz {
    async fn authorizer(&self, _org: &OrgName) -> Result<Arc<Authorizer>, Problem> {
        let permits = [
            (
                "org-workflow-start",
                r#"permit(principal, action == Action::"workflow::start", resource is Workflow);"#,
            ),
            (
                "org-workflow-read",
                r#"permit(principal, action == Action::"workflow::read", resource is WorkflowRun);"#,
            ),
            (
                "org-workflow-cancel",
                r#"permit(principal, action == Action::"workflow::cancel", resource is WorkflowRun);"#,
            ),
            (
                "org-task-read",
                r#"permit(principal, action == Action::"humantask::read", resource is HumanTask);"#,
            ),
            (
                "org-task-resolve",
                r#"permit(principal, action == Action::"humantask::resolve", resource is HumanTask);"#,
            ),
            (
                "org-invoke",
                r#"permit(principal, action == Action::"agent::invoke", resource is Operation);"#,
            ),
        ];
        let owned: Vec<(String, String)> = permits
            .into_iter()
            .map(|(id, text)| (id.to_owned(), text.to_owned()))
            .collect();
        Ok(Arc::new(
            Authorizer::new(&owned).expect("policies validate"),
        ))
    }
}

/// A trigger world: a store, a launcher, an authz source, a NATS router and org.
struct World {
    store: Store,
    launcher: Arc<FakeLauncher>,
    deps: Arc<WorkflowDeps>,
    nats: NatsRouter,
    org: OrgName,
    /// Messages fetched so far, across `drain` calls.
    fetched: std::cell::Cell<usize>,
}

impl World {
    async fn new(scripts: &[(&str, Value)]) -> Self {
        let store = fresh_store().await;
        let nats = router().await;
        let org = unique_org();
        let launcher = FakeLauncher::new(scripts);
        let deps = Arc::new(WorkflowDeps {
            store: store.share(),
            runs: launcher.clone(),
            replica_id: "test".to_owned(),
        });
        let js = nats.for_org(&org);
        ensure_streams(js, &org).await.expect("streams");
        Self {
            store,
            launcher,
            deps,
            nats,
            org,
            fetched: std::cell::Cell::new(0),
        }
    }

    fn consumer(&self) -> TriggerConsumer {
        TriggerConsumer::new(
            self.deps.clone(),
            Arc::new(BaselineAuthz),
            self.nats.clone(),
        )
    }

    /// Mirrors an agent row carrying `triggers`.
    async fn mirror_agent(&self, agent: &str, project: &str, triggers: Value) {
        let mut tx = self.store.engine_tx().await.expect("tx");
        agents::upsert(
            &mut tx,
            self.org.as_str(),
            project,
            agent,
            &json!({
                "project": project,
                "contract": "v1",
                "image": "example@sha256:abc",
                 "resources": {"cpu": "1", "memory": "2Gi", "workspace": "4Gi"},
                "operations": [],
                "config": {"bundle": "b", "version": 1},
                "triggers": triggers,
            }),
            1,
        )
        .await
        .expect("upsert");
        tx.commit().await.expect("commit");
    }

    /// Mirrors a workflow row carrying `spec`.
    async fn mirror_workflow(&self, name: &str, spec: Value) {
        let mut tx = self.store.engine_tx().await.expect("tx");
        workflows::upsert(&mut tx, self.org.as_str(), "siege", name, &spec, 1)
            .await
            .expect("upsert");
        tx.commit().await.expect("commit");
    }

    /// Publishes `event` to the TRIGGERS stream without a message id, so
    /// JetStream never dedupes the delivery.
    async fn publish(&self, event: &CloudEvent, subject: &str) {
        let js = self.nats.for_org(&self.org);
        let payload: Vec<u8> = serde_json::to_vec(event).expect("event serializes");
        js.send_publish(
            subject.to_owned(),
            async_nats::jetstream::message::PublishMessage::build().payload(payload.into()),
        )
        .await
        .expect("publish sends")
        .await
        .expect("publish acks");
    }

    /// Polls until `want` messages are fetched in total across all `drain`
    /// calls, or times out.
    async fn drain(&self, consumer: &TriggerConsumer, want: usize) {
        timeout(Duration::from_secs(60), async {
            let mut rounds = 0;
            while self.fetched.get() < want {
                let fetched = consumer.poll_org(&self.org).await.expect("poll");
                self.fetched.set(self.fetched.get() + fetched);
                rounds += 1;
                assert!(rounds < 40, "the messages arrive within 40 poll rounds");
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("messages arrive");
    }

    /// Advances the workflow run until it is terminal.
    async fn settle(&self, id: &str) {
        for _ in 0..16 {
            daimyo_workflow::advance_until_idle(&self.deps, id)
                .await
                .expect("advance");
            let mut tx = self.store.engine_tx().await.expect("tx");
            let row = workflow_runs::get(&mut tx, id)
                .await
                .expect("get")
                .expect("row");
            if row.state.is_terminal() {
                return;
            }
        }
        panic!("workflow run {id} did not settle");
    }
}

/// The principal the trigger consumer starts runs as (mirrors the consumer).
fn trigger_principal(org: &OrgName, subject: &str) -> Principal {
    Principal::Service {
        org: org.clone(),
        id: format!("trigger:{subject}"),
    }
}

#[tokio::test]
async fn agent_trigger_with_a_cel_filter_starts_a_run() {
    let world = World::new(&[("siege/revise", json!({"ok": true}))]).await;
    let subject = format!("daimyo.{}.ext.gitlab", world.org);
    world
        .mirror_agent(
            "siege",
            "siege",
            json!([{
                "subject": subject.clone(),
                "filter": "event.data.object_kind == \"push\"",
                "operation": "revise",
                "input": "{\"commit\": event.data.after}"
            }]),
        )
        .await;
    let consumer = world.consumer();
    let event = CloudEvent::new(
        format!("/orgs/{}/webhooks/gitlab", world.org),
        subject.clone(),
        "daimyo.ext.v1",
        1,
        json!({"object_kind": "push", "after": "abc"}),
    );
    world.publish(&event, &subject).await;
    world.drain(&consumer, 1).await;
    assert_eq!(
        world.launcher.starts(),
        1,
        "the matching event starts a run"
    );

    // A non-matching payload on the same subject starts nothing.
    let other = CloudEvent::new(
        format!("/orgs/{}/webhooks/gitlab", world.org),
        subject.clone(),
        "daimyo.ext.v1",
        1,
        json!({"object_kind": "tag", "after": "def"}),
    );
    world.publish(&other, &subject).await;
    world.drain(&consumer, 2).await;
    assert_eq!(
        world.launcher.starts(),
        1,
        "a filtered-out event starts no run"
    );
}

#[tokio::test]
async fn duplicate_trigger_delivery_creates_one_run() {
    let world = World::new(&[("siege/revise", json!({"ok": true}))]).await;
    let subject = format!("daimyo.{}.ext.gitlab", world.org);
    world
        .mirror_agent(
            "siege",
            "siege",
            json!([{
                "subject": subject.clone(),
                "operation": "revise",
            }]),
        )
        .await;
    let consumer = world.consumer();
    // The same CloudEvent id is published twice (raw, so JetStream keeps both
    // messages): the redelivery must not start a second run (§20 recovery).
    let mut event = CloudEvent::new(
        format!("/orgs/{}/webhooks/gitlab", world.org),
        subject.clone(),
        "daimyo.ext.v1",
        1,
        json!({"after": "abc"}),
    );
    event.id = "01JDUPLICATEDELIVERY000001".to_owned();
    world.publish(&event, &subject).await;
    world.publish(&event, &subject).await;
    world.drain(&consumer, 2).await;
    assert_eq!(
        world.launcher.starts(),
        1,
        "the same event delivered twice starts one run"
    );
}

#[tokio::test]
async fn workflow_trigger_starts_a_workflow_run() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.ci", world.org);
    world
        .mirror_workflow(
            "staging-attack",
            json!({
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "triggers": [{
                    "subject": subject.clone(),
                    "filter": "event.data.status == \"smoke_passed\"",
                    "input": "{\"sha\": event.data.sha}"
                }],
                "steps": [{"id": "wait", "timer": {"duration": "1s"}}],
            }),
        )
        .await;
    let consumer = world.consumer();
    let event = CloudEvent::new(
        format!("/orgs/{}/webhooks/ci", world.org),
        subject.clone(),
        "daimyo.ext.v1",
        1,
        json!({"status": "smoke_passed", "sha": "abc"}),
    );
    world.publish(&event, &subject).await;
    world.drain(&consumer, 1).await;
    let mut tx = world.store.engine_tx().await.expect("tx");
    let rows =
        workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "staging-attack", None, 10)
            .await
            .expect("list");
    assert_eq!(rows.len(), 1, "the trigger starts one workflow run");
    assert_eq!(
        rows[0].input,
        json!({"sha": "abc"}),
        "the input is evaluated"
    );

    // Redelivery starts no second run.
    world.publish(&event, &subject).await;
    world.drain(&consumer, 2).await;
    let rows =
        workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "staging-attack", None, 10)
            .await
            .expect("list");
    assert_eq!(
        rows.len(),
        1,
        "the same event delivered twice starts one workflow run"
    );
}

#[tokio::test]
async fn event_wait_completes_on_a_matching_event() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.ci", world.org);
    world
        .mirror_workflow(
            "waiting",
            json!({
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "steps": [{
                    "id": "deployed",
                    "waitEvent": {"subject": subject.clone(), "filter": "event.data.status == \"ok\""}
                }],
            }),
        )
        .await;
    let admission = WorkflowAdmission::new(world.deps.clone(), Arc::new(BaselineAuthz));
    let view = admission
        .start(
            &trigger_principal(&world.org, "test"),
            StartWorkflow {
                org: world.org.clone(),
                project: "siege".parse().unwrap(),
                workflow: "waiting".to_owned(),
                input: json!({}),
                idempotency_key: Some(ulid::Ulid::generate().to_string()),
                trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            },
        )
        .await
        .expect("start");
    daimyo_workflow::advance_until_idle(&world.deps, &view.id)
        .await
        .expect("waiting");
    let consumer = world.consumer();
    let event = CloudEvent::new(
        format!("/orgs/{}/webhooks/ci", world.org),
        subject.clone(),
        "daimyo.ext.v1",
        1,
        json!({"status": "ok"}),
    );
    world.publish(&event, &subject).await;
    world.drain(&consumer, 1).await;
    world.settle(&view.id).await;
    let mut tx = world.store.engine_tx().await.expect("tx");
    let row = workflow_runs::get(&mut tx, &view.id)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(
        row.state,
        daimyo_store::workflow_runs::WorkflowRunState::Succeeded
    );
}

#[tokio::test]
async fn crashed_hook_still_advances_through_reconciliation() {
    let world = World::new(&[("siege/attack", json!({"ok": true}))]).await;
    world
        .mirror_workflow(
            "attacking",
            json!({
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "steps": [{
                    "id": "attack",
                    "agent": {"agent": "siege", "operation": "attack", "input": "{}"}
                }],
            }),
        )
        .await;
    let admission = WorkflowAdmission::new(world.deps.clone(), Arc::new(BaselineAuthz));
    let view = admission
        .start(
            &trigger_principal(&world.org, "test"),
            StartWorkflow {
                org: world.org.clone(),
                project: "siege".parse().unwrap(),
                workflow: "attacking".to_owned(),
                input: json!({}),
                idempotency_key: Some(ulid::Ulid::generate().to_string()),
                trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            },
        )
        .await
        .expect("start");
    // The step starts its run and the run stays `Running` (the hook never
    // fires because the engine is down); the run then finishes while the
    // hook is still lost. Reconciliation flags the workflow run instead.
    world.launcher.hold("siege/attack");
    daimyo_workflow::advance_until_idle(&world.deps, &view.id)
        .await
        .expect("step starts");
    world.launcher.complete_all();
    let flagged = daimyo_workflow::reconcile_terminal_runs(&world.deps)
        .await
        .expect("reconcile");
    assert_eq!(flagged, 1, "the finished step's run is flagged");
    world.settle(&view.id).await;
    let mut tx = world.store.engine_tx().await.expect("tx");
    let row = workflow_runs::get(&mut tx, &view.id)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(
        row.state,
        daimyo_store::workflow_runs::WorkflowRunState::Succeeded
    );
}
