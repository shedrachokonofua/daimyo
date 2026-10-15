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
use daimyo_types::events::{CloudEvent, TASK_STATE_V1, TaskSubjectKind, source, task_subject};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use daimyo_workflow::{
    CreateTaskRequest, StartWorkflow, TaskLauncher, TaskRef, TriggerConsumer, WorkflowAdmission,
    WorkflowDeps,
};
use serde_json::{Value, json};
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
            auth: daimyo_events::NatsAuth::None,
        },
        orgs: Default::default(),
    })
    .await
    .expect("nats connects")
}

/// An in-memory launcher. `start_task` is idempotent on the key and completes
/// the task with the scripted output immediately.
struct FakeLauncher {
    inner: Mutex<FakeInner>,
}

struct FakeInner {
    outputs: HashMap<String, Value>,
    tasks: HashMap<String, (TaskState, Value)>,
    by_key: HashMap<String, String>,
    starts: usize,
    /// Operations whose tasks stay `Running` until [`FakeLauncher::complete_all`].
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
                tasks: HashMap::new(),
                by_key: HashMap::new(),
                starts: 0,
                held: HashMap::new(),
            }),
        })
    }

    fn starts(self: &Arc<Self>) -> usize {
        Arc::clone(self).inner.lock().expect("lock").starts
    }

    /// Holds `agent/operation` tasks in `Running` until [`FakeLauncher::complete_all`].
    fn hold(&self, key: &str) {
        self.inner
            .lock()
            .expect("lock")
            .held
            .insert(key.to_owned(), true);
    }

    /// Completes every held task with its scripted output, as the task engine
    /// would — without calling the workflow hook.
    fn complete_all(&self) {
        let mut inner = self.inner.lock().expect("lock");
        for (state, _) in inner.tasks.values_mut() {
            *state = TaskState::Succeeded;
        }
    }
}

#[async_trait]
impl TaskLauncher for FakeLauncher {
    async fn start_task(
        &self,
        _principal: &Principal,
        req: CreateTaskRequest,
    ) -> Result<TaskRef, Problem> {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.by_key.get(&req.idempotency_key) {
            return Ok(TaskRef {
                id: existing.parse().expect("task id"),
            });
        }
        let id = TaskId::generate();
        let key = format!("{}/{}", req.agent, req.operation);
        let output = inner.outputs.get(&key).cloned().unwrap_or(Value::Null);
        inner.starts += 1;
        let held = inner.held.get(&key).copied().unwrap_or(false);
        inner.tasks.insert(
            id.to_string(),
            (
                if held {
                    TaskState::Running
                } else {
                    TaskState::Succeeded
                },
                output,
            ),
        );
        inner
            .by_key
            .insert(req.idempotency_key.clone(), id.to_string());
        Ok(TaskRef { id })
    }

    async fn task_state(&self, task: &TaskId) -> Result<daimyo_workflow::TaskSnapshot, Problem> {
        let inner = self.inner.lock().expect("lock");
        let existing = inner
            .tasks
            .get(task.as_str())
            .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
        Ok(daimyo_workflow::TaskSnapshot {
            state: existing.0,
            value: Some(existing.1.clone()),
            failure_message: None,
        })
    }

    async fn cancel_task(&self, _principal: &Principal, task: &TaskId) -> Result<(), Problem> {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.tasks.get_mut(task.as_str())
            && !existing.0.is_terminal()
        {
            existing.0 = TaskState::Canceled;
        }
        Ok(())
    }
}

/// Permits every workflow and approval action for the fixture org.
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
                "org-approval-read",
                r#"permit(principal, action == Action::"approval::read", resource is Approval);"#,
            ),
            (
                "org-approval-resolve",
                r#"permit(principal, action == Action::"approval::resolve", resource is Approval);"#,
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
    _db: daimyo_store::TestDatabase,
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
        let db = daimyo_store::TestDatabase::create(&database_url())
            .await
            .expect("create test database");
        let name = db.url.rsplit('/').next().unwrap_or("daimyo").to_owned();
        let store = Store::connect(&url_for(&database_url(), "daimyo_api", &name), &db.url)
            .await
            .expect("connect pools");
        let db = db.with_pools(&store);
        let nats = router().await;
        let org = unique_org();
        let launcher = FakeLauncher::new(scripts);
        let deps = Arc::new(WorkflowDeps {
            store: store.share(),
            tasks: launcher.clone(),
            replica_id: "test".to_owned(),
        });
        let js = nats.for_org(&org);
        ensure_streams(js, &org).await.expect("streams");
        Self {
            _db: db,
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
            daimyo_store::mirror::Origin::Crd,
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

/// The principal the trigger consumer starts tasks and workflow runs as (mirrors the consumer).
fn trigger_principal(org: &OrgName, subject: &str) -> Principal {
    Principal::Service {
        org: org.clone(),
        id: format!("trigger:{subject}"),
    }
}

#[tokio::test]
async fn agent_trigger_with_a_cel_filter_starts_a_task() {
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
        "the matching event starts a task"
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
        "a filtered-out event starts no task"
    );
}

#[tokio::test]
async fn duplicate_trigger_delivery_creates_one_task() {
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
    // messages): the redelivery must not start a second task (§20 recovery).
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
        "the same event delivered twice starts one task"
    );
}

#[tokio::test]
async fn triggers_match_the_nats_subject_not_the_cloudevent_subject() {
    let world = World::new(&[("siege/revise", json!({"ok": true}))]).await;
    let subject = format!("daimyo.{}.ext.ci", world.org);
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
    // A publisher on another ext subject names the trigger's subject in the
    // CloudEvent attribute: it must not fire the trigger.
    let spoofed = CloudEvent::new(
        format!("/orgs/{}/webhooks/other", world.org),
        subject.clone(),
        "daimyo.ext.v1",
        1,
        json!({}),
    );
    world
        .publish(&spoofed, &format!("daimyo.{}.ext.other", world.org))
        .await;
    world.drain(&consumer, 1).await;
    assert_eq!(
        world.launcher.starts(),
        0,
        "the CloudEvent subject attribute does not fire a trigger"
    );

    // An event on the trigger's NATS subject fires it whatever its attribute says.
    let event = CloudEvent::new(
        format!("/orgs/{}/webhooks/ci", world.org),
        "agents/whatever",
        "daimyo.ext.v1",
        1,
        json!({}),
    );
    world.publish(&event, &subject).await;
    world.drain(&consumer, 2).await;
    assert_eq!(
        world.launcher.starts(),
        1,
        "the NATS subject fires the trigger"
    );
}

#[tokio::test]
async fn task_state_trigger_fires_for_a_finished_task() {
    let world = World::new(&[("notifier/notify", json!({"ok": true}))]).await;
    world
        .mirror_agent(
            "notifier",
            "siege",
            json!([{
                "subject": format!("daimyo.{}.tasks.siege.echo.>", world.org),
                "filter": "event.data.state == \"succeeded\"",
                "operation": "notify",
            }]),
        )
        .await;
    let consumer = world.consumer();
    // The state consumers deliver only new messages: create them first.
    consumer.poll_org(&world.org).await.expect("poll");
    let org = world.org.clone();
    let project: ProjectName = "siege".parse().unwrap();
    let agent: AgentName = "echo".parse().unwrap();
    let task = TaskId::generate();
    // The task engine's state events (§12.1, §12.2): the CloudEvent subject is
    // the resource path, the NATS subject the task's state subject.
    let state_event = |state: &str| {
        CloudEvent::new(
            source(&org, &project),
            format!("agents/{agent}/tasks/{task}"),
            TASK_STATE_V1,
            0,
            json!({"state": state, "reason": null}),
        )
    };
    let state_subject = task_subject(&org, &project, &agent, &task, TaskSubjectKind::State);
    world.publish(&state_event("running"), &state_subject).await;
    world
        .publish(&state_event("succeeded"), &state_subject)
        .await;
    world.drain(&consumer, 2).await;
    assert_eq!(
        world.launcher.starts(),
        1,
        "the finished task's state event fires the trigger once"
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
    // An event on another subject naming the wait's subject in its CloudEvent
    // attribute does not complete the wait.
    let spoofed = CloudEvent::new(
        format!("/orgs/{}/webhooks/other", world.org),
        subject.clone(),
        "daimyo.ext.v1",
        1,
        json!({"status": "ok"}),
    );
    world
        .publish(&spoofed, &format!("daimyo.{}.ext.other", world.org))
        .await;
    world.drain(&consumer, 1).await;
    daimyo_workflow::advance_until_idle(&world.deps, &view.id)
        .await
        .expect("still waiting");
    let mut tx = world.store.engine_tx().await.expect("tx");
    let row = workflow_runs::get(&mut tx, &view.id)
        .await
        .expect("get")
        .expect("row");
    drop(tx);
    assert!(
        !row.state.is_terminal(),
        "the CloudEvent subject attribute does not complete a wait"
    );
    // The wait matches the NATS subject whatever the attribute says.
    let event = CloudEvent::new(
        format!("/orgs/{}/webhooks/ci", world.org),
        "agents/ci",
        "daimyo.ext.v1",
        1,
        json!({"status": "ok"}),
    );
    world.publish(&event, &subject).await;
    world.drain(&consumer, 2).await;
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
    // The step starts its task and the task stays `Running` (the hook never
    // fires because the engine is down); the task then finishes while the
    // hook is still lost. Reconciliation flags the workflow run instead.
    world.launcher.hold("siege/attack");
    daimyo_workflow::advance_until_idle(&world.deps, &view.id)
        .await
        .expect("step starts");
    world.launcher.complete_all();
    let flagged = daimyo_workflow::reconcile_terminal_tasks(&world.deps)
        .await
        .expect("reconcile");
    assert_eq!(flagged, 1, "the finished step's task is flagged");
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

async fn trigger_inventory_wake_case(missing_wake: bool) {
    let world = World::new(&[("siege/revise", json!({"ok": true}))]).await;
    let subject = format!("daimyo.{}.ext.inventory", world.org);
    world
        .mirror_agent(
            "siege",
            "siege",
            json!([{
                "subject": subject,
                "operation": "revise",
            }]),
        )
        .await;
    let shutdown = tokio_util::sync::CancellationToken::new();
    let _cancel_on_drop = shutdown.clone().drop_guard();
    let _probe = daimyo_store::log_wake::LogWake::work(&world.store, "triggers");
    let backstop = if missing_wake {
        Duration::from_millis(500)
    } else {
        Duration::from_secs(60)
    };
    let handle = tokio::spawn(
        world
            .consumer()
            .with_backstop(backstop)
            .run(shutdown.clone()),
    );
    daimyo_store::log_wake::listener_attached_for(&world.store).await;
    // The first inventory scan happens after the unchanged 500ms broker cadence.
    // No org exists yet, so the next discovery needs a work hint or backstop.
    tokio::time::sleep(Duration::from_millis(700)).await;
    let event = CloudEvent::new(
        format!("/orgs/{}/webhooks/inventory", world.org),
        subject.clone(),
        "daimyo.ext.v1",
        1,
        json!({"new_org": true}),
    );
    world.publish(&event, &subject).await;
    assert_eq!(
        world.launcher.starts(),
        0,
        "an undiscovered org has no pull consumer"
    );
    let mut tx = world.store.engine_tx().await.unwrap();
    if missing_wake {
        sqlx::query("ALTER TABLE orgs DISABLE TRIGGER USER")
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    daimyo_store::orgs::upsert(&mut tx, world.org.as_str(), &json!({}), 1)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    timeout(Duration::from_secs(2), async {
        while world.launcher.starts() < 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the running consumer must discover the org and consume its queued external event");
    if !missing_wake {
        // External NATS writes emit no PostgreSQL notification. An already
        // discovered org must still be consumed without waiting the 60s backstop.
        // Let the first one-second pull expire so this needs a later round.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let next = CloudEvent::new(
            format!("/orgs/{}/webhooks/inventory", world.org),
            subject.clone(),
            "daimyo.ext.v1",
            2,
            json!({"existing_org": true}),
        );
        world.publish(&next, &subject).await;
        timeout(Duration::from_secs(5), async {
            while world.launcher.starts() < 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("cached org broker pulls must retain their existing cadence");
    }
    shutdown.cancel();
    handle.await.unwrap();
}

#[tokio::test]
async fn trigger_inventory_wakes_with_sixty_second_backstop() {
    trigger_inventory_wake_case(false).await;
}

#[tokio::test]
async fn trigger_inventory_backstop_covers_missing_notification() {
    trigger_inventory_wake_case(true).await;
}
