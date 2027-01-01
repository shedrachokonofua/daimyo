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
            tls: daimyo_events::NatsTls::from_test_env(),
        },
        orgs: Default::default(),
        streams: Default::default(),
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
    /// Recorded keyed session turns: `(principal_sub, key, on_missing, on_closed, input)`.
    session_turns: Vec<(
        String,
        String,
        daimyo_types::session::SessionMissingPolicy,
        daimyo_types::session::SessionClosedPolicy,
        Value,
    )>,
    /// Recorded swarm trigger posts: `(principal_sub, swarm_key, to, body)`.
    swarm_posts: Vec<(String, Option<String>, Vec<String>, String)>,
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
                session_turns: Vec::new(),
                swarm_posts: Vec::new(),
            }),
        })
    }

    fn starts(self: &Arc<Self>) -> usize {
        Arc::clone(self).inner.lock().expect("lock").starts
    }

    fn session_turns(
        &self,
    ) -> Vec<(
        String,
        String,
        daimyo_types::session::SessionMissingPolicy,
        daimyo_types::session::SessionClosedPolicy,
        Value,
    )> {
        self.inner.lock().expect("lock").session_turns.clone()
    }

    fn swarm_posts(&self) -> Vec<(String, Option<String>, Vec<String>, String)> {
        self.inner.lock().expect("lock").swarm_posts.clone()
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

    async fn start_session_turn(
        &self,
        principal: &Principal,
        req: daimyo_workflow::SessionTurnRequest,
    ) -> Result<daimyo_workflow::SessionTurnOutcome, Problem> {
        let mut inner = self.inner.lock().expect("lock");
        inner.session_turns.push((
            principal.sub(),
            req.key.clone(),
            req.on_missing,
            req.on_closed,
            req.input.clone(),
        ));
        let id = TaskId::generate();
        Ok(daimyo_workflow::SessionTurnOutcome::Started(TaskRef { id }))
    }

    async fn post_swarm_trigger(
        &self,
        principal: &Principal,
        req: daimyo_workflow::SwarmTriggerRequest,
    ) -> Result<bool, Problem> {
        let mut inner = self.inner.lock().expect("lock");
        inner
            .swarm_posts
            .push((principal.sub(), req.swarm_key, req.to, req.body));
        Ok(true)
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
            failure_reason: None,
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
            secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
            http: daimyo_workflow::default_call_http_client(),
            task_issuer: None,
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
        // Each poll visits four subscriptions. Keep real JetStream delivery
        // and redelivery, without waiting a second on each empty pull.
        .with_fetch_wait(Duration::from_millis(50))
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

#[tokio::test]
async fn keyed_trigger_skips_active_overlap_and_releases_on_terminal() {
    let world = World::new(&[("siege/investigate", json!({"ok": true}))]).await;
    world.launcher.hold("siege/investigate");
    let subject = format!("daimyo.{}.ext.grafana", world.org);
    world
        .mirror_workflow(
            "triage",
            json!({
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "triggers": [{
                    "subject": subject.clone(),
                    "key": "event.data.alert",
                    "onOverlap": "skip",
                    "input": "{\"alert\": event.data.alert, \"seq\": event.data.seq}"
                }],
                "steps": [{
                    "id": "investigate",
                    "agent": {"agent": "siege", "operation": "investigate", "input": "input"}
                }],
            }),
        )
        .await;
    let consumer = world.consumer();

    let mk_event = |alert: &str, seq: i64| {
        CloudEvent::new(
            format!("/orgs/{}/webhooks/grafana", world.org),
            subject.clone(),
            "daimyo.ext.v1",
            1,
            json!({"alert": alert, "seq": seq}),
        )
    };

    // First event starts run 1 for key "HighCPU".
    world.publish(&mk_event("HighCPU", 1), &subject).await;
    world.drain(&consumer, 1).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let runs = workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "triage", None, 10)
        .await
        .expect("list");
    assert_eq!(runs.len(), 1);
    let run1_id = runs[0].id.clone();
    drop(tx);

    // Advance run 1 so its agent task is created and held running.
    daimyo_workflow::advance_until_idle(&world.deps, &run1_id)
        .await
        .expect("advance run 1");

    // Duplicate key while run 1 is active is skipped and acked cleanly.
    world.publish(&mk_event("HighCPU", 2), &subject).await;
    world.drain(&consumer, 2).await;

    // Distinct key starts immediately even while "HighCPU" is active.
    world.publish(&mk_event("DiskFull", 3), &subject).await;
    world.drain(&consumer, 3).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let runs = workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "triage", None, 10)
        .await
        .expect("list");
    assert_eq!(
        runs.len(),
        2,
        "overlap on HighCPU skipped; distinct key DiskFull started"
    );
    drop(tx);

    // Complete run 1 so its terminal transition clears active_run_id.
    world.launcher.complete_all();
    world.settle(&run1_id).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let key_row =
        daimyo_store::workflow_trigger_keys::get(&mut tx, world.org.as_str(), "triage", "HighCPU")
            .await
            .expect("get key")
            .expect("key row");
    assert_eq!(
        key_row.active_run_id, None,
        "terminal run must clear active_run_id"
    );
    drop(tx);

    // A new event for "HighCPU" now starts a fresh run.
    world.publish(&mk_event("HighCPU", 4), &subject).await;
    world.drain(&consumer, 4).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let runs = workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "triage", None, 10)
        .await
        .expect("list");
    assert_eq!(runs.len(), 3, "key released after terminal state");
}

#[tokio::test]
async fn keyed_trigger_respects_cooldown_after_run_finishes() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.grafana", world.org);
    world
        .mirror_workflow(
            "cooled",
            json!({
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "triggers": [{
                    "subject": subject.clone(),
                    "key": "event.data.alert",
                    "cooldown": "10m",
                    "input": "{\"alert\": event.data.alert}"
                }],
                "steps": [{"id": "done", "timer": {"duration": "0s"}}],
            }),
        )
        .await;
    let consumer = world.consumer();

    let mk_event = |alert: &str| {
        CloudEvent::new(
            format!("/orgs/{}/webhooks/grafana", world.org),
            subject.clone(),
            "daimyo.ext.v1",
            1,
            json!({"alert": alert}),
        )
    };

    world.publish(&mk_event("OOMKill"), &subject).await;
    world.drain(&consumer, 1).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let runs = workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "cooled", None, 10)
        .await
        .expect("list");
    assert_eq!(runs.len(), 1);
    let run1_id = runs[0].id.clone();
    drop(tx);

    // Finish run 1: active_run_id clears, but cooldown_until remains active.
    world.settle(&run1_id).await;
    let mut tx = world.store.engine_tx().await.expect("tx");
    let key_row =
        daimyo_store::workflow_trigger_keys::get(&mut tx, world.org.as_str(), "cooled", "OOMKill")
            .await
            .expect("get key")
            .expect("key row");
    assert_eq!(key_row.active_run_id, None);
    assert!(key_row.cooldown_until.is_some());
    drop(tx);

    // Second event with the same key inside cooldown is skipped and acked.
    world.publish(&mk_event("OOMKill"), &subject).await;
    world.drain(&consumer, 2).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let runs = workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "cooled", None, 10)
        .await
        .expect("list");
    assert_eq!(runs.len(), 1, "event within cooldown window is skipped");
}

#[tokio::test]
async fn keyed_trigger_queue_overlap_retries_after_active_run_completes() {
    let world = World::new(&[("siege/investigate", json!({"ok": true}))]).await;
    world.launcher.hold("siege/investigate");
    let subject = format!("daimyo.{}.ext.grafana", world.org);
    world
        .mirror_workflow(
            "queued",
            json!({
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "triggers": [{
                    "subject": subject.clone(),
                    "key": "event.data.alert",
                    "onOverlap": "queue",
                    "input": "{\"seq\": event.data.seq}"
                }],
                "steps": [{
                    "id": "investigate",
                    "agent": {"agent": "siege", "operation": "investigate", "input": "input"}
                }],
            }),
        )
        .await;
    let consumer = world.consumer().with_ack_wait(Duration::from_millis(500));

    let mk_event = |seq: i64| {
        CloudEvent::new(
            format!("/orgs/{}/webhooks/grafana", world.org),
            subject.clone(),
            "daimyo.ext.v1",
            1,
            json!({"alert": "API5xx", "seq": seq}),
        )
    };

    // Event 1 starts run 1 (held running).
    world.publish(&mk_event(1), &subject).await;
    world.drain(&consumer, 1).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let runs = workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "queued", None, 10)
        .await
        .expect("list");
    assert_eq!(runs.len(), 1);
    let run1_id = runs[0].id.clone();
    drop(tx);

    daimyo_workflow::advance_until_idle(&world.deps, &run1_id)
        .await
        .expect("advance run 1");

    // Event 2 arrives while run 1 is active: left unacked (no second run yet).
    world.publish(&mk_event(2), &subject).await;
    world.drain(&consumer, 2).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let runs = workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "queued", None, 10)
        .await
        .expect("list");
    assert_eq!(runs.len(), 1, "event 2 waits unacked while run 1 is active");
    drop(tx);

    // Finish run 1 so the trigger key is released.
    world.launcher.complete_all();
    world.settle(&run1_id).await;

    // Wait for ack_wait redelivery and poll again: event 2 now starts run 2.
    tokio::time::sleep(Duration::from_millis(650)).await;
    world.drain(&consumer, 3).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let runs = workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "queued", None, 10)
        .await
        .expect("list");
    assert_eq!(
        runs.len(),
        2,
        "redelivered event 2 starts run 2 once run 1 completes"
    );
}

#[tokio::test]
async fn batched_trigger_coalesces_same_key_and_separates_different_keys() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.grafana", world.org);
    world
        .mirror_workflow(
            "batched",
            json!({
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "triggers": [{
                    "subject": subject.clone(),
                    "key": "event.data.alert",
                    "batchWindow": "30s",
                    "input": "{\"alert\": event.data.alert, \"count\": size(events), \"latest\": event.data.seq}"
                }],
                "steps": [{"id": "done", "timer": {"duration": "0s"}}],
            }),
        )
        .await;
    let consumer = world.consumer();

    for (alert, seq) in [
        ("cpu", 1),
        ("disk", 10),
        ("cpu", 2),
        ("disk", 20),
        ("cpu", 3),
    ] {
        let ev = CloudEvent::new(
            format!("/orgs/{}/webhooks/grafana", world.org),
            subject.clone(),
            "daimyo.ext.v1",
            1,
            json!({"alert": alert, "seq": seq}),
        );
        world.publish(&ev, &subject).await;
    }

    // All 5 NATS messages are persisted into Postgres batches and acked immediately.
    world.drain(&consumer, 5).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let runs_before =
        workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "batched", None, 10)
            .await
            .expect("list");
    assert_eq!(
        runs_before.len(),
        0,
        "no workflow runs start before batchWindow elapses"
    );
    // Advance flush_at into the past to test window expiry deterministically without wall-clock sleep.
    sqlx::query(
        "UPDATE workflow_trigger_batches SET flush_at = now() - interval '1 second' WHERE org = $1",
    )
    .bind(world.org.as_str())
    .execute(&mut *tx)
    .await
    .expect("advance flush_at");
    tx.commit().await.expect("commit");

    let flushed = consumer
        .flush_due_batches(&world.org)
        .await
        .expect("flush due batches");
    assert_eq!(flushed, 2, "two distinct keys produce two runs");

    let mut tx = world.store.engine_tx().await.expect("tx");
    let runs = workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "batched", None, 10)
        .await
        .expect("list");
    assert_eq!(runs.len(), 2);
    let by_alert: HashMap<String, Value> = runs
        .into_iter()
        .map(|run| {
            let alert = run.input["alert"].as_str().unwrap().to_owned();
            (alert, run.input)
        })
        .collect();
    assert_eq!(
        by_alert["cpu"],
        json!({"alert": "cpu", "count": 3, "latest": 3})
    );
    assert_eq!(
        by_alert["disk"],
        json!({"alert": "disk", "count": 2, "latest": 20})
    );
}

#[tokio::test]
async fn batched_trigger_flushes_early_when_batch_max_events_is_reached() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.grafana", world.org);
    world
        .mirror_workflow(
            "early-flush",
            json!({
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "triggers": [{
                    "subject": subject.clone(),
                    "key": "event.data.alert",
                    "batchWindow": "5m",
                    "batchMaxEvents": 3
                }],
                "steps": [{"id": "done", "timer": {"duration": "0s"}}],
            }),
        )
        .await;
    let consumer = world.consumer();

    for seq in 1..=3 {
        let ev = CloudEvent::new(
            format!("/orgs/{}/webhooks/grafana", world.org),
            subject.clone(),
            "daimyo.ext.v1",
            1,
            json!({"alert": "oom", "seq": seq}),
        );
        world.publish(&ev, &subject).await;
    }

    // Reaching 3 events must flush immediately despite the 5m batchWindow.
    world.drain(&consumer, 3).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let runs =
        workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), "early-flush", None, 10)
            .await
            .expect("list");
    assert_eq!(runs.len(), 1, "3rd event triggered immediate early flush");
    assert_eq!(runs[0].input["key"], "oom");
    assert_eq!(runs[0].input["count"], 3);
    assert_eq!(runs[0].input["events"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn agent_trigger_keyed_session_converges_and_swarm_trigger_filters_author_kind() {
    let world = World::new(&[]).await;
    let firing_subj = format!("daimyo.{}.ext.grafana.firing", world.org);
    let resolved_subj = format!("daimyo.{}.ext.grafana.resolved", world.org);
    let swarm_subj = format!(
        "daimyo.{}.swarms.inquest.01J9Z8GYB2M3N4P5Q6R7S8T9V0",
        world.org
    );
    let swarm_pattern = format!("daimyo.{}.swarms.>", world.org);

    world
        .mirror_agent(
            "inquest-planner",
            "inquest",
            json!([
                {
                    "subject": firing_subj.clone(),
                    "operation": "triage",
                    "input": "{\"phase\": \"firing\", \"key\": event.data.groupKey}",
                    "session": {
                        "key": "'incident:' + event.data.groupKey",
                        "onMissing": "create",
                        "onClosed": "recreate"
                    }
                },
                {
                    "subject": resolved_subj.clone(),
                    "operation": "triage",
                    "input": "{\"phase\": \"resolved\", \"key\": event.data.groupKey}",
                    "session": {
                        "key": "'incident:' + event.data.groupKey",
                        "onMissing": "drop",
                        "onClosed": "drop"
                    }
                },
                {
                    "subject": swarm_pattern,
                    "filter": "event.data.authorKind == 'user'",
                    "operation": "triage",
                    "input": "event.data.payload.body",
                    "swarm": {
                        "key": "'standing-board'",
                        "to": ["coordinator"]
                    }
                }
            ]),
        )
        .await;

    let consumer = world.consumer();

    // 1. Two different external subjects converge onto the exact same (owner, key).
    world
        .publish(
            &CloudEvent::new(
                format!("/orgs/{}/webhooks/grafana", world.org),
                firing_subj.clone(),
                "daimyo.ext.v1",
                1,
                json!({"groupKey": "talos-psi"}),
            ),
            &firing_subj,
        )
        .await;
    world
        .publish(
            &CloudEvent::new(
                format!("/orgs/{}/webhooks/grafana", world.org),
                resolved_subj.clone(),
                "daimyo.ext.v1",
                1,
                json!({"groupKey": "talos-psi"}),
            ),
            &resolved_subj,
        )
        .await;
    world.drain(&consumer, 2).await;

    let turns = world.launcher.session_turns();
    assert_eq!(
        turns.len(),
        2,
        "both firing and resolved reached start_session_turn"
    );
    assert_eq!(turns[0].0, "trigger:inquest/inquest-planner");
    assert_eq!(turns[1].0, "trigger:inquest/inquest-planner");
    assert_eq!(turns[0].1, "incident:talos-psi");
    assert_eq!(turns[1].1, "incident:talos-psi");
    assert_eq!(
        turns[0].2,
        daimyo_types::session::SessionMissingPolicy::Create
    );
    assert_eq!(
        turns[1].2,
        daimyo_types::session::SessionMissingPolicy::Drop
    );

    // 2. Swarm events stream (`daimyo.<org>.swarms.>`) filters on verified `authorKind == 'user'`.
    // The earlier drain already created the `swarm-triggers-{org}` consumer (`DeliverPolicy::New`).
    world
        .publish(
            &CloudEvent::new(
                format!("/orgs/{}/projects/inquest", world.org),
                "swarms/01J9Z8GYB2M3N4P5Q6R7S8T9V0",
                "daimyo.swarm.v1",
                1,
                json!({
                    "swarm": "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
                    "kind": "swarm.message",
                    "authorKind": "member",
                    "authorPrincipal": "session:org/inquest/recon/01J9Z8GYB2M3N4P5Q6R7S8T9V0",
                    "payload": {"body": "untrusted agent post"}
                }),
            ),
            &swarm_subj,
        )
        .await;
    world
        .publish(
            &CloudEvent::new(
                format!("/orgs/{}/projects/inquest", world.org),
                "swarms/01J9Z8GYB2M3N4P5Q6R7S8T9V0",
                "daimyo.swarm.v1",
                2,
                json!({
                    "swarm": "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
                    "kind": "swarm.message",
                    "authorKind": "user",
                    "authorPrincipal": "user:shdrch",
                    "payload": {"body": "human approved ship"}
                }),
            ),
            &swarm_subj,
        )
        .await;
    world.drain(&consumer, 4).await;

    let posts = world.launcher.swarm_posts();
    assert_eq!(
        posts.len(),
        1,
        "only authorKind == 'user' event fires swarm trigger"
    );
    assert_eq!(posts[0].0, "trigger:inquest/inquest-planner");
    assert_eq!(posts[0].1.as_deref(), Some("standing-board"));
    assert_eq!(posts[0].2, vec!["coordinator".to_owned()]);
    assert_eq!(posts[0].3, "human approved ship");
}

#[tokio::test]
async fn swarm_idle_and_closed_events_wake_waiting_workflow_swarm_step() {
    let world = World::new(&[]).await;
    let consumer = world.consumer();
    // Bootstrap the org's `swarm-triggers-{org}` consumer (`DeliverPolicy::New`).
    let _ = consumer.poll_org(&world.org).await.expect("bootstrap");

    let swarm_id = daimyo_types::ids::SwarmId::generate();
    let run_id = ulid::Ulid::generate().to_string();
    let mut tx = world.store.engine_tx().await.expect("tx");
    workflow_runs::insert(
        &mut tx,
        &daimyo_store::workflow_runs::NewWorkflowRun {
            id: run_id.clone(),
            org: world.org.to_string(),
            project: "siege".to_owned(),
            workflow: "fanout".to_owned(),
            generation: 1,
            input: json!({}),
            deadline: None,
            trigger: json!({"kind": "api", "by": "user:alice"}),
            principal: "user:alice".to_owned(),
            act: None,
        },
    )
    .await
    .expect("insert run");
    // Claim & release lease so `needs_advance` starts cleanly at `false`.
    let claimed = workflow_runs::claim_for_advance(
        &mut tx,
        "test",
        chrono::Utc::now() + chrono::Duration::seconds(30),
        10,
    )
    .await
    .expect("claim");
    assert!(claimed.iter().any(|r| r.id == run_id));
    workflow_runs::release_lease(&mut tx, &run_id, false)
        .await
        .expect("clear needs_advance");
    daimyo_store::workflow_steps::insert(
        &mut tx,
        &daimyo_store::workflow_steps::NewWorkflowStep {
            workflow_run_id: run_id.clone(),
            org: world.org.to_string(),
            step_path: "steps.investigate".to_owned(),
            step_id: "investigate".to_owned(),
            step_type: "swarm".to_owned(),
            input: Some(json!({"swarmId": swarm_id.as_str(), "kickoffSeq": 2})),
            task_id: None,
            approval_id: None,
            timer_id: None,
            swarm_id: Some(swarm_id.to_string()),
            endpoint: None,
        },
        1,
    )
    .await
    .expect("insert swarm step");
    tx.commit().await.expect("commit");

    let swarm_subj = format!("daimyo.{}.swarms.siege.{swarm_id}", world.org);

    // 1. Ordinary `swarm.message` does NOT wake the workflow run.
    world
        .publish(
            &CloudEvent::new(
                format!("/orgs/{}/projects/siege", world.org),
                format!("swarms/{swarm_id}"),
                "daimyo.swarm.v1",
                3,
                json!({
                    "swarm": swarm_id.as_str(),
                    "kind": "swarm.message",
                    "authorKind": "member",
                    "authorPrincipal": "session:org/siege/analyst/01S",
                    "payload": {"to": ["verifier"], "body": "still working"}
                }),
            ),
            &swarm_subj,
        )
        .await;
    world.drain(&consumer, 1).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let run = workflow_runs::get(&mut tx, &run_id).await.unwrap().unwrap();
    assert!(!run.needs_advance, "non-idle swarm event must not flag run");
    drop(tx);

    // 2. `swarm.idle` wakes the workflow run immediately!
    world
        .publish(
            &CloudEvent::new(
                format!("/orgs/{}/projects/siege", world.org),
                format!("swarms/{swarm_id}"),
                "daimyo.swarm.v1",
                4,
                json!({
                    "swarm": swarm_id.as_str(),
                    "kind": "swarm.idle",
                    "authorKind": "engine",
                    "authorPrincipal": "engine",
                    "payload": {"settledSpendUsd": 0.25}
                }),
            ),
            &swarm_subj,
        )
        .await;
    world.drain(&consumer, 2).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let run = workflow_runs::get(&mut tx, &run_id).await.unwrap().unwrap();
    assert!(
        run.needs_advance,
        "swarm.idle must flag waiting workflow run"
    );

    // 3. Reset flag and verify `swarm.state` (`closed`) ALSO wakes the workflow run.
    let _ = workflow_runs::claim_for_advance(
        &mut tx,
        "test",
        chrono::Utc::now() + chrono::Duration::seconds(30),
        10,
    )
    .await
    .expect("reclaim");
    workflow_runs::release_lease(&mut tx, &run_id, false)
        .await
        .expect("reset flag");
    tx.commit().await.expect("commit");

    world
        .publish(
            &CloudEvent::new(
                format!("/orgs/{}/projects/siege", world.org),
                format!("swarms/{swarm_id}"),
                "daimyo.swarm.v1",
                5,
                json!({
                    "swarm": swarm_id.as_str(),
                    "kind": "swarm.state",
                    "authorKind": "user",
                    "authorPrincipal": "user:alice",
                    "payload": {"state": "closed", "reason": "owner"}
                }),
            ),
            &swarm_subj,
        )
        .await;
    world.drain(&consumer, 3).await;

    let mut tx = world.store.engine_tx().await.expect("tx");
    let run = workflow_runs::get(&mut tx, &run_id).await.unwrap().unwrap();
    assert!(
        run.needs_advance,
        "swarm.state closed must flag waiting workflow run"
    );
}

// INV-TRIG-1: a machine's external trigger subscription receives each
// matching TRIGGERS-<org> event once, as an `external` inbox item with
// `trust: external`, filtered by CEL over the event and the machine's data.
#[tokio::test]
async fn machine_trigger_subscriptions_deliver_matching_events_once() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.github.push", world.org);
    let instance = ulid::Ulid::generate().to_string();
    let mut tx = world.store.engine_tx().await.expect("tx");
    sqlx::query(
        "INSERT INTO machine_instances (id, org_id, project, host_kind, host_id, def, def_hash, \
         snapshot, state, principal) VALUES ($1, $2, 'siege', 'swarm', $1, '{}', 'h', $3, 'idle', '{}')",
    )
    .bind(&instance)
    .bind(world.org.as_str())
    .bind(json!({"state": "idle", "data": {"repos": ["daimyo"]}, "input": null}))
    .execute(&mut *tx)
    .await
    .expect("instance");
    daimyo_store::machine_triggers::put(
        &mut tx,
        world.org.as_str(),
        &daimyo_store::machine_triggers::Subscription {
            instance_id: instance.clone(),
            name: "pushes".into(),
            subject: format!("daimyo.{}.ext.github.>", world.org),
            filter: Some("event.data.repo in data.repos".into()),
        },
        "owner",
        32,
    )
    .await
    .expect("subscription");
    tx.commit().await.expect("commit");
    let consumer = world.consumer();
    let event = |repo: &str| {
        CloudEvent::new(
            format!("/orgs/{}/webhooks/github", world.org),
            subject.clone(),
            "daimyo.ext.v1",
            1,
            json!({"repo": repo}),
        )
    };
    let wanted = event("daimyo");
    world.publish(&wanted, &subject).await;
    world.publish(&event("elsewhere"), &subject).await;
    world.publish(&wanted, &subject).await; // redelivered
    world.drain(&consumer, 3).await;
    let mut tx = world.store.engine_tx().await.expect("tx");
    type Row = (String, Option<String>, String, Value, Option<String>);
    let items: Vec<Row> = sqlx::query_as(
        "SELECT kind, name, trust, payload, dedupe_key FROM machine_inbox WHERE instance_id = $1",
    )
    .bind(&instance)
    .fetch_all(&mut *tx)
    .await
    .expect("inbox");
    assert_eq!(items.len(), 1, "{items:?}");
    let (kind, name, trust, payload, dedupe) = &items[0];
    assert_eq!(kind, "external");
    assert_eq!(name.as_deref(), Some("pushes"));
    assert_eq!(trust, "external");
    assert_eq!(payload["subject"], json!(subject));
    assert_eq!(payload["event"]["data"]["repo"], "daimyo");
    assert_eq!(
        dedupe.as_deref(),
        Some(format!("trigger:pushes:{}", wanted.id).as_str())
    );
}

/// Runs `during` while the org's triggers cannot be read, although every other
/// query works.
async fn with_unreadable_triggers<T>(world: &World, during: impl Future<Output = T>) -> T {
    let rename = async |sql: &'static str| {
        let mut tx = world.store.engine_tx().await.expect("tx");
        sqlx::query(sql).execute(&mut *tx).await.expect("rename");
        tx.commit().await.expect("commit");
    };
    rename("ALTER TABLE agents RENAME TO agents_away").await;
    let out = during.await;
    rename("ALTER TABLE agents_away RENAME TO agents").await;
    out
}

async fn runs_of(world: &World, workflow: &str) -> usize {
    let mut tx = world.store.engine_tx().await.expect("tx");
    workflow_runs::list_by_workflow(&mut tx, world.org.as_str(), workflow, None, 10)
        .await
        .expect("list")
        .len()
}

fn ext_event(world: &World, subject: &str) -> CloudEvent {
    CloudEvent::new(
        format!("/orgs/{}/webhooks/ci", world.org),
        subject.to_owned(),
        "daimyo.ext.v1",
        1,
        json!({"alert": "cpu"}),
    )
}

/// An event that arrives while the triggers cannot be read stays in the queue
/// and starts its run afterwards.
#[tokio::test]
async fn an_event_waits_while_the_triggers_cannot_be_read() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.ci", world.org);
    world
        .mirror_workflow(
            "started",
            json!({
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "triggers": [{"subject": subject.clone()}],
                "steps": [{"id": "wait", "timer": {"duration": "1h"}}],
            }),
        )
        .await;
    let consumer = world.consumer();
    world.publish(&ext_event(&world, &subject), &subject).await;
    let taken = with_unreadable_triggers(&world, async {
        let mut taken = 0;
        for _ in 0..3 {
            taken += consumer.poll_org(&world.org).await.expect("poll");
        }
        taken
    })
    .await;
    assert_eq!(
        taken, 0,
        "no delivery is spent on an event nobody can match"
    );
    world.drain(&consumer, 1).await;
    assert_eq!(runs_of(&world, "started").await, 1);
}

/// Stores a batch of one event for the workflow `batched`, already due.
async fn store_due_batch(world: &World, subject: &str) {
    let mut tx = world.store.engine_tx().await.expect("tx");
    let event = serde_json::to_value(ext_event(world, subject)).expect("event");
    let past = chrono::Utc::now() - chrono::Duration::seconds(1);
    daimyo_store::workflow_trigger_batches::enqueue_trigger_batch(
        &mut tx,
        &daimyo_store::workflow_trigger_batches::EnqueueTriggerBatch {
            id: &ulid::Ulid::generate().to_string(),
            org: world.org.as_str(),
            workflow: "batched",
            project: "siege",
            trigger_index: 0,
            trigger_key: "default",
            event: &event,
            now: past,
            flush_at: past,
            max_events: 20,
        },
    )
    .await
    .expect("enqueue");
    tx.commit().await.expect("commit");
}

/// Runs `sql` as the database owner.
async fn owner_sql(world: &World, sql: &'static str) {
    let mut tx = world.store.engine_tx().await.expect("tx");
    sqlx::raw_sql(sql).execute(&mut *tx).await.expect(sql);
    tx.commit().await.expect("commit");
}

/// A stored batch survives a flush during which the triggers cannot be read.
#[tokio::test]
async fn a_batch_waits_while_the_triggers_cannot_be_read() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.ci", world.org);
    world
        .mirror_workflow(
            "batched",
            json!({
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "triggers": [{"subject": subject.clone(), "batchWindow": "1s"}],
                "steps": [{"id": "wait", "timer": {"duration": "1h"}}],
            }),
        )
        .await;
    let consumer = world.consumer();
    store_due_batch(&world, &subject).await;
    let flushed = with_unreadable_triggers(&world, consumer.flush_due_batches(&world.org)).await;
    assert!(flushed.is_err(), "the failure is reported: {flushed:?}");
    assert_eq!(
        consumer.flush_due_batches(&world.org).await.expect("flush"),
        1
    );
    assert_eq!(runs_of(&world, "batched").await, 1);
}

/// An event delivered again after its batch started a run does not open
/// another batch.
#[tokio::test]
async fn a_redelivered_event_starts_no_second_batch() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.ci", world.org);
    world
        .mirror_workflow(
            "batched",
            json!({
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "triggers": [{
                    "subject": subject.clone(), "batchWindow": "5m", "batchMaxEvents": 1
                }],
                "steps": [{"id": "wait", "timer": {"duration": "1h"}}],
            }),
        )
        .await;
    let consumer = world.consumer();
    let event = ext_event(&world, &subject);
    for delivery in 1..=2 {
        world.publish(&event, &subject).await;
        world.drain(&consumer, delivery).await;
        assert_eq!(runs_of(&world, "batched").await, 1, "delivery {delivery}");
    }
}

fn started_workflow(subject: &str) -> Value {
    json!({
        "project": "siege",
        "input": {"schema": {"type": "object"}},
        "triggers": [{"subject": subject}],
        "steps": [{"id": "wait", "timer": {"duration": "1h"}}],
    })
}

/// An event that fails more often than JetStream's old limit of ten deliveries
/// is recorded with its reason, still delivered, and forgotten once it works.
#[tokio::test]
async fn an_event_that_keeps_failing_is_recorded_and_not_given_up() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.ci", world.org);
    world
        .mirror_workflow("started", started_workflow(&subject))
        .await;
    let consumer = world.consumer().with_ack_wait(Duration::from_millis(50));
    let failures = async || {
        let mut tx = world.store.engine_tx().await.expect("tx");
        daimyo_store::trigger_failures::count_by_org(&mut tx)
            .await
            .expect("count")
    };
    owner_sql(
        &world,
        "ALTER TABLE idempotency_keys RENAME TO idempotency_keys_away",
    )
    .await;
    world.publish(&ext_event(&world, &subject), &subject).await;
    world.drain(&consumer, 9).await;
    assert_eq!(failures().await, [], "nine failures are not yet reported");
    world.drain(&consumer, 12).await;
    assert_eq!(failures().await, [(world.org.to_string(), 1)]);
    let mut tx = world.store.engine_tx().await.expect("tx");
    let (reason, deliveries, event): (String, i64, Value) =
        sqlx::query_as("SELECT reason, deliveries, event FROM trigger_failures")
            .fetch_one(&mut *tx)
            .await
            .expect("row");
    drop(tx);
    assert!(reason.starts_with("workflow started: "), "{reason}");
    assert!(deliveries >= 12, "{deliveries}");
    assert_eq!(event["data"], json!({"alert": "cpu"}));

    owner_sql(
        &world,
        "ALTER TABLE idempotency_keys_away RENAME TO idempotency_keys",
    )
    .await;
    world.drain(&consumer, 13).await;
    assert_eq!(runs_of(&world, "started").await, 1);
    assert_eq!(failures().await, []);
}

/// A consumer an older release created gives up after ten deliveries, until
/// this release first polls it.
#[tokio::test]
async fn an_existing_consumer_loses_its_delivery_limit() {
    let world = World::new(&[]).await;
    let stream = world
        .nats
        .for_org(&world.org)
        .get_stream(format!("TRIGGERS-{}", world.org))
        .await
        .expect("stream");
    let durable = format!("triggers-{}", world.org);
    stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some(durable.clone()),
            filter_subject: format!("daimyo.{}.ext.>", world.org),
            ack_wait: Duration::from_secs(30),
            max_deliver: 10,
            ..Default::default()
        })
        .await
        .expect("old consumer");
    world.consumer().poll_org(&world.org).await.expect("poll");
    let info = stream.consumer_info(&durable).await.expect("info");
    assert_eq!(info.config.max_deliver, -1);
}

/// The run and the end of its batch are one transaction: when the batch cannot
/// be deleted there is no run either, and two flushes at once start one.
#[tokio::test]
async fn a_batch_ends_with_the_transaction_that_stores_its_run() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.ci", world.org);
    let mut spec = started_workflow(&subject);
    spec["triggers"][0]["batchWindow"] = json!("1s");
    world.mirror_workflow("batched", spec).await;
    store_due_batch(&world, &subject).await;
    let consumer = world.consumer();
    owner_sql(
        &world,
        "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql
             AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
         CREATE TRIGGER refuse BEFORE DELETE ON workflow_trigger_batches
             FOR EACH ROW EXECUTE FUNCTION refuse();",
    )
    .await;
    let flush = async || consumer.flush_due_batches(&world.org).await.expect("flush");
    assert_eq!(flush().await, 0);
    assert_eq!(runs_of(&world, "batched").await, 0);
    owner_sql(
        &world,
        "DROP TRIGGER refuse ON workflow_trigger_batches; DROP FUNCTION refuse();",
    )
    .await;
    let (first, second) = tokio::join!(flush(), flush());
    assert_eq!(first + second, 1);
    assert_eq!(runs_of(&world, "batched").await, 1);
}

const TRIGGER_STARTED_MESSAGE: &str = "workflow trigger started a workflow run";

/// Captures structured tracing events across `.await` points with `WithSubscriber`
/// without adding a dev-dependency on `tracing-subscriber`.
#[derive(Clone, Default)]
struct AdmissionLogCapture(Arc<Mutex<Vec<serde_json::Map<String, Value>>>>);

impl AdmissionLogCapture {
    fn events(&self, message: &str) -> Vec<serde_json::Map<String, Value>> {
        self.0
            .lock()
            .expect("lock")
            .iter()
            .filter(|m| m.get("message").and_then(Value::as_str) == Some(message))
            .cloned()
            .collect()
    }
}

struct JsonMapVisitor<'a>(&'a mut serde_json::Map<String, Value>);

impl tracing::field::Visit for JsonMapVisitor<'_> {
    fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
        self.0.insert(field.name().to_owned(), json!(value));
    }

    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.0.insert(field.name().to_owned(), json!(value));
    }

    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().to_owned(), json!(value));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), json!(value));
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_owned(), json!(format!("{value:?}")));
    }
}

impl tracing::Subscriber for AdmissionLogCapture {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::INFO
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut map = serde_json::Map::new();
        event.record(&mut JsonMapVisitor(&mut map));
        self.0.lock().expect("lock").push(map);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

async fn drain_capturing(
    world: &World,
    consumer: &TriggerConsumer,
    want: usize,
    capture: &AdmissionLogCapture,
) {
    use tracing::instrument::WithSubscriber;

    world
        .drain(consumer, want)
        .with_subscriber(tracing::Dispatch::new(capture.clone()))
        .await;
}

fn parse_rfc3339_utc_micros(value: &Value, field: &str) -> chrono::DateTime<chrono::Utc> {
    let raw = value
        .as_str()
        .unwrap_or_else(|| panic!("{field} must be a string, got {value:?}"));
    assert!(raw.ends_with('Z'), "{field} must be UTC RFC 3339: {raw}");
    let frac = raw
        .split_once('.')
        .map(|(_, tail)| tail.trim_end_matches('Z'))
        .unwrap_or_else(|| panic!("{field} must include microsecond precision: {raw}"));
    assert_eq!(
        frac.len(),
        6,
        "{field} must have exactly 6 fractional digits: {raw}"
    );
    assert!(
        frac.bytes().all(|b| b.is_ascii_digit()),
        "{field} fractional part must be digits: {raw}"
    );
    let parsed = chrono::DateTime::parse_from_rfc3339(raw)
        .unwrap_or_else(|err| panic!("{field} must parse as RFC 3339 ({raw}): {err}"))
        .with_timezone(&chrono::Utc);
    assert_eq!(
        parsed.to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
        raw,
        "{field} must use canonical microsecond RFC 3339 formatting"
    );
    parsed
}

fn assert_no_forbidden_admission_fields(event: &serde_json::Map<String, Value>) {
    for key in [
        "input",
        "output",
        "principal",
        "event",
        "idempotency_key",
        "idempotencyKey",
        "token",
        "secret",
        "authorization",
    ] {
        assert!(
            !event.contains_key(key),
            "admission event must not include {key}: {event:?}"
        );
    }
}

async fn assert_new_admission_matches_db(
    world: &World,
    event: &serde_json::Map<String, Value>,
    workflow: &str,
    expected_seconds: i64,
) -> String {
    assert_no_forbidden_admission_fields(event);
    assert_eq!(
        event.get("org").and_then(Value::as_str),
        Some(world.org.as_str())
    );
    assert_eq!(event.get("project").and_then(Value::as_str), Some("siege"));
    assert_eq!(
        event.get("workflow").and_then(Value::as_str),
        Some(workflow)
    );
    assert_eq!(event.get("generation").and_then(Value::as_i64), Some(1));
    assert_eq!(
        event.get("new_admission").and_then(Value::as_bool),
        Some(true)
    );

    let run_id = event
        .get("run")
        .and_then(Value::as_str)
        .expect("run field")
        .to_owned();
    let admitted_at = parse_rfc3339_utc_micros(
        event.get("admitted_at").expect("admitted_at field"),
        "admitted_at",
    );
    let logged_deadline =
        parse_rfc3339_utc_micros(event.get("deadline").expect("deadline field"), "deadline");

    let mut tx = world.store.engine_tx().await.expect("tx");
    let row = workflow_runs::get(&mut tx, &run_id)
        .await
        .expect("get run")
        .expect("run row exists");
    drop(tx);
    let db_deadline = row.deadline.expect("stored deadline");
    assert_eq!(row.id, run_id);
    assert_eq!(row.generation, 1);
    assert_eq!(
        logged_deadline.timestamp_micros(),
        db_deadline.timestamp_micros(),
        "logged deadline must match the stored database deadline"
    );
    assert_eq!(
        event.get("deadline").and_then(Value::as_str),
        Some(
            db_deadline
                .to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
                .as_str()
        ),
        "logged deadline must preserve exact microsecond RFC 3339 UTC format"
    );
    assert_eq!(
        (logged_deadline - admitted_at).num_microseconds(),
        Some(expected_seconds * 1_000_000),
        "deadline - admitted_at must equal {expected_seconds}s"
    );
    run_id
}

#[tokio::test]
async fn trigger_logs_committed_admission_deadlines_for_three_day_and_default_timeouts() {
    let world = World::new(&[]).await;
    let three_day_subject = format!("daimyo.{}.ext.review-three-day", world.org);
    let default_subject = format!("daimyo.{}.ext.review-default", world.org);

    let mut three_day = started_workflow(&three_day_subject);
    three_day["timeout"] = json!("3d");
    world.mirror_workflow("review-three-day", three_day).await;
    world
        .mirror_workflow("review-default", started_workflow(&default_subject))
        .await;

    let consumer = world.consumer();
    let capture = AdmissionLogCapture::default();

    world
        .publish(&ext_event(&world, &three_day_subject), &three_day_subject)
        .await;
    drain_capturing(&world, &consumer, 1, &capture).await;

    let events = capture.events(TRIGGER_STARTED_MESSAGE);
    assert_eq!(events.len(), 1, "expected one admission event: {events:?}");
    assert_new_admission_matches_db(&world, &events[0], "review-three-day", 259_200).await;

    world
        .publish(&ext_event(&world, &default_subject), &default_subject)
        .await;
    drain_capturing(&world, &consumer, 2, &capture).await;

    let events = capture.events(TRIGGER_STARTED_MESSAGE);
    assert_eq!(events.len(), 2, "expected two admission events: {events:?}");
    assert_new_admission_matches_db(&world, &events[1], "review-default", 86_400).await;
}

#[tokio::test]
async fn redelivered_and_signal_trigger_events_record_existing_run_without_timestamps() {
    let world = World::new(&[]).await;
    let subject = format!("daimyo.{}.ext.review-signal", world.org);
    world
        .mirror_workflow(
            "review-signal",
            json!({
                "project": "siege",
                "timeout": "3d",
                "input": {"schema": {"type": "object"}},
                "signals": {"edit": {"type": "object"}},
                "triggers": [{
                    "subject": subject.clone(),
                    "key": "event.data.key",
                    "onOverlap": "signal",
                    "signalName": "edit",
                    "input": "{\"key\": event.data.key}"
                }],
                "steps": [{"id": "wait", "timer": {"duration": "1h"}}],
            }),
        )
        .await;

    let consumer = world.consumer();
    let capture = AdmissionLogCapture::default();
    let first = CloudEvent::new(
        format!("/orgs/{}/webhooks/ci", world.org),
        subject.clone(),
        "daimyo.ext.v1",
        1,
        json!({"key": "mr-42"}),
    );

    world.publish(&first, &subject).await;
    drain_capturing(&world, &consumer, 1, &capture).await;

    let events = capture.events(TRIGGER_STARTED_MESSAGE);
    assert_eq!(events.len(), 1, "{events:?}");
    let run_id =
        assert_new_admission_matches_db(&world, &events[0], "review-signal", 259_200).await;

    // Redeliver the exact same CloudEvent id (idempotency-key path).
    world.publish(&first, &subject).await;
    drain_capturing(&world, &consumer, 2, &capture).await;

    // Deliver a distinct event for the same active key (signal-overlap path).
    let second = CloudEvent::new(
        format!("/orgs/{}/webhooks/ci", world.org),
        subject.clone(),
        "daimyo.ext.v1",
        1,
        json!({"key": "mr-42"}),
    );
    world.publish(&second, &subject).await;
    drain_capturing(&world, &consumer, 3, &capture).await;

    assert_eq!(
        runs_of(&world, "review-signal").await,
        1,
        "redelivery and overlap signal must not start a second run"
    );
    let events = capture.events(TRIGGER_STARTED_MESSAGE);
    assert_eq!(events.len(), 3, "{events:?}");
    for existing in &events[1..] {
        assert_no_forbidden_admission_fields(existing);
        assert_eq!(
            existing.get("org").and_then(Value::as_str),
            Some(world.org.as_str())
        );
        assert_eq!(
            existing.get("project").and_then(Value::as_str),
            Some("siege")
        );
        assert_eq!(
            existing.get("workflow").and_then(Value::as_str),
            Some("review-signal")
        );
        assert_eq!(existing.get("generation").and_then(Value::as_i64), Some(1));
        assert_eq!(
            existing.get("run").and_then(Value::as_str),
            Some(run_id.as_str())
        );
        assert_eq!(
            existing.get("new_admission").and_then(Value::as_bool),
            Some(false)
        );
        assert!(
            !existing.contains_key("admitted_at"),
            "existing run must omit admitted_at: {existing:?}"
        );
        assert!(
            !existing.contains_key("deadline"),
            "existing run must omit deadline: {existing:?}"
        );
    }
}

#[tokio::test]
async fn rejected_and_uncommitted_trigger_starts_emit_no_admission_evidence() {
    let world = World::new(&[]).await;
    let rejected_subject = format!("daimyo.{}.ext.rejected", world.org);
    let overlap_subject = format!("daimyo.{}.ext.overlap", world.org);

    world
        .mirror_workflow(
            "rejected",
            json!({
                "project": "siege",
                "input": {
                    "schema": {
                        "type": "object",
                        "required": ["requiredField"]
                    }
                },
                "triggers": [{"subject": rejected_subject.clone()}],
                "steps": [{"id": "wait", "timer": {"duration": "1h"}}],
            }),
        )
        .await;
    world
        .mirror_workflow(
            "overlap",
            json!({
                "project": "siege",
                "timeout": "3d",
                "input": {"schema": {"type": "object"}},
                "triggers": [{
                    "subject": overlap_subject.clone(),
                    "key": "event.data.key",
                    "onOverlap": "skip"
                }],
                "steps": [{"id": "wait", "timer": {"duration": "1h"}}],
            }),
        )
        .await;

    let consumer = world.consumer();
    let capture = AdmissionLogCapture::default();

    // Schema validation rejects the start permanently.
    world
        .publish(&ext_event(&world, &rejected_subject), &rejected_subject)
        .await;
    drain_capturing(&world, &consumer, 1, &capture).await;
    assert_eq!(runs_of(&world, "rejected").await, 0);
    assert!(capture.events(TRIGGER_STARTED_MESSAGE).is_empty());

    // Active overlap skips the second event without emitting admission evidence.
    let mk_overlap = || {
        CloudEvent::new(
            format!("/orgs/{}/webhooks/ci", world.org),
            overlap_subject.clone(),
            "daimyo.ext.v1",
            1,
            json!({"key": "mr-99"}),
        )
    };
    world.publish(&mk_overlap(), &overlap_subject).await;
    drain_capturing(&world, &consumer, 2, &capture).await;
    world.publish(&mk_overlap(), &overlap_subject).await;
    drain_capturing(&world, &consumer, 3, &capture).await;

    assert_eq!(runs_of(&world, "overlap").await, 1);
    let events = capture.events(TRIGGER_STARTED_MESSAGE);
    assert_eq!(
        events.len(),
        1,
        "only the admitted run emits admission evidence: {events:?}"
    );
    assert_new_admission_matches_db(&world, &events[0], "overlap", 259_200).await;

    // A database failure before commit leaves no run and emits no success event.
    // Run last so the unacked message cannot redeliver into earlier assertions.
    let uncommitted_subject = format!("daimyo.{}.ext.uncommitted", world.org);
    world
        .mirror_workflow("uncommitted", started_workflow(&uncommitted_subject))
        .await;
    owner_sql(
        &world,
        "CREATE FUNCTION refuse_run() RETURNS trigger LANGUAGE plpgsql
             AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
         CREATE TRIGGER refuse_run BEFORE INSERT ON workflow_runs
             FOR EACH ROW EXECUTE FUNCTION refuse_run();",
    )
    .await;
    world
        .publish(
            &ext_event(&world, &uncommitted_subject),
            &uncommitted_subject,
        )
        .await;
    drain_capturing(&world, &consumer, 4, &capture).await;
    assert_eq!(runs_of(&world, "uncommitted").await, 0);
    assert_eq!(
        capture.events(TRIGGER_STARTED_MESSAGE).len(),
        1,
        "failed uncommitted start must emit no admission event"
    );
}
