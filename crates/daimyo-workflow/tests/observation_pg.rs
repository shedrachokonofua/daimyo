//! Real PostgreSQL end-to-end acceptance tests for `ObservationRunner`,
//! `native_events::reconcile_approvals`, `assignee=me` authority checks,
//! dropped-event reconciliation vs partial/truncated degraded state, and
//! inactivity stall escalation.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use daimyo_authz::Authorizer;
use daimyo_broker::StaticSecrets;
use daimyo_store::{create_test_database, event_subscriptions};
use daimyo_types::ids::{OrgName, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::trigger_source::{
    HeartbeatPolicy, InactivityPolicy, NativeEventKind, NativeEventSource, ProgressMatcher,
    TriggerSource,
};
use daimyo_workflow::call::default_http_client;
use daimyo_workflow::native_events::reconcile_approvals;
use daimyo_workflow::{
    AuthzSource, CreateTaskRequest, ObservationDeps, ObservationMetrics, ObservationRunner,
    SessionTurnOutcome, SessionTurnRequest, SwarmTriggerRequest, TaskLauncher, TaskRef,
    TaskSnapshot, WorkflowDeps,
};
use serde_json::json;

struct StaticAuthz(Arc<Authorizer>);
#[async_trait]
impl AuthzSource for StaticAuthz {
    async fn authorizer(&self, _org: &OrgName) -> Result<Arc<Authorizer>, Problem> {
        Ok(self.0.clone())
    }
}

struct NoopLauncher;
#[async_trait]
impl TaskLauncher for NoopLauncher {
    async fn start_task(&self, _: &Principal, _: CreateTaskRequest) -> Result<TaskRef, Problem> {
        Err(Problem::new(ProblemKind::Unavailable).with_detail("unexpected task admission"))
    }
    async fn task_state(&self, _: &TaskId) -> Result<TaskSnapshot, Problem> {
        Err(Problem::new(ProblemKind::NotFound))
    }
    async fn cancel_task(&self, _: &Principal, _: &TaskId) -> Result<(), Problem> {
        Ok(())
    }
    async fn start_session_turn(
        &self,
        _: &Principal,
        _: SessionTurnRequest,
    ) -> Result<SessionTurnOutcome, Problem> {
        Err(Problem::new(ProblemKind::Unavailable).with_detail("unexpected turn"))
    }
    async fn post_swarm_trigger(
        &self,
        _: &Principal,
        _: SwarmTriggerRequest,
    ) -> Result<bool, Problem> {
        Ok(true)
    }
}

async fn seed_approval(
    conn: &mut sqlx::PgConnection,
    id: &str,
    org: &str,
    project: &str,
    run_id: &str,
    assignee: &str,
) {
    sqlx::query("INSERT INTO orgs (org_id, spec) VALUES ($1, '{}'::jsonb) ON CONFLICT DO NOTHING")
        .bind(org)
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO projects (org_id, name, spec) VALUES ($1, $2, '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .bind(org)
    .bind(project)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO workflows (org_id, project, name, spec) \
         VALUES ($1, $2, 'wf', '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .bind(org)
    .bind(project)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO workflow_runs (id, org_id, project, workflow, generation, input, state, trigger, principal) \
         VALUES ($1, $2, $3, 'wf', 1, '{}'::jsonb, 'running', '{}'::jsonb, 'user:alice') ON CONFLICT DO NOTHING",
    )
    .bind(run_id)
    .bind(org)
    .bind(project)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO approvals (id, org_id, project, kind, workflow_run_id, step_path, title, assignees, form, decisions, state) \
         VALUES ($1, $2, $3, 'workflow', $4, 's1', 'Approve deploy', ARRAY[$5], '{}'::jsonb, ARRAY['approve','deny'], 'open')",
    )
    .bind(id)
    .bind(org)
    .bind(project)
    .bind(run_id)
    .bind(assignee)
    .execute(&mut *conn)
    .await
    .unwrap();
}

fn role_url(db_url: &str, role: &str) -> String {
    let (scheme, rest) = db_url.split_once("://").expect("scheme");
    let (creds, tail) = rest.split_once('@').expect("creds");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    format!("{scheme}://{role}:{password}@{tail}")
}

async fn setup_store() -> daimyo_store::Store {
    let url = std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL");
    let db_url = create_test_database(&url).await.expect("test db");
    daimyo_store::Store::connect(
        &role_url(&db_url, "daimyo_api"),
        &role_url(&db_url, "daimyo_engine"),
    )
    .await
    .expect("connect store")
}

#[tokio::test]
async fn approval_monitor_reconciles_startup_gaps_truncation_and_authz_without_turns() {
    let store = setup_store().await;
    let mut conn = store.engine_conn().await.unwrap();

    seed_approval(&mut conn, "ap1", "acme", "core", "run1", "user:alice").await;
    seed_approval(&mut conn, "ap2", "acme", "core", "run1", "user:alice").await;
    seed_approval(&mut conn, "ap3", "acme", "core", "run1", "user:bob").await;

    let authorizer = Arc::new(Authorizer::new(&[]).unwrap());
    let org: OrgName = "acme".parse().unwrap();
    let alice = Principal::User {
        org: org.clone(),
        id: "alice".into(),
        groups: vec![],
    };
    let bob = Principal::User {
        org: org.clone(),
        id: "bob".into(),
        groups: vec![],
    };
    let svc = Principal::Service {
        org: org.clone(),
        id: "trigger:shared".into(),
    };

    // 1. Service principal cannot substitute for `assignee = "me"`.
    let svc_snap = reconcile_approvals(
        &store,
        &authorizer,
        &svc,
        &org,
        Some("me"),
        100,
        Duration::from_secs(5),
    )
    .await;
    assert!(!svc_snap.complete);
    assert!(svc_snap.items.is_empty());

    // 2. Alice sees only ap1, ap2 (never Bob's ap3).
    let alice_snap = reconcile_approvals(
        &store,
        &authorizer,
        &alice,
        &org,
        Some("me"),
        100,
        Duration::from_secs(5),
    )
    .await;
    assert!(alice_snap.complete);
    let mut ids: Vec<_> = alice_snap.items.iter().map(|r| r.id.as_str()).collect();
    ids.sort();
    assert_eq!(ids, vec!["ap1", "ap2"]);

    // 3. Truncated snapshot reports incomplete (never safe to resolve absences).
    let trunc_snap = reconcile_approvals(
        &store,
        &authorizer,
        &alice,
        &org,
        Some("me"),
        1,
        Duration::from_secs(5),
    )
    .await;
    assert!(!trunc_snap.complete);
    assert!(trunc_snap.truncated);
    assert_eq!(
        trunc_snap.degraded_reason.as_deref(),
        Some("pagination_truncated")
    );

    // 4. Bob sees only ap3.
    let bob_snap = reconcile_approvals(
        &store,
        &authorizer,
        &bob,
        &org,
        Some("me"),
        100,
        Duration::from_secs(5),
    )
    .await;
    assert!(bob_snap.complete);
    assert_eq!(bob_snap.items.len(), 1);
    assert_eq!(bob_snap.items[0].id, "ap3");

    // 5. Run ObservationRunner: startup establishes checkpoint + opens findings for ap1 & ap2.
    let workflow = Arc::new(WorkflowDeps {
        store: store.share(),
        tasks: Arc::new(NoopLauncher),
        replica_id: "test-1".into(),
        secrets: Arc::new(StaticSecrets::default()),
        http: default_http_client(),
        task_issuer: None,
    });
    let runner = ObservationRunner::new(ObservationDeps {
        workflow,
        authz: Arc::new(StaticAuthz(authorizer)),
        nats: None,
        http: default_http_client(),
        secrets: Arc::new(StaticSecrets::default()),
        task_issuer: None,
        metrics: ObservationMetrics::register(None),
        backstop: Duration::from_secs(1),
    });

    let src = TriggerSource::Native(NativeEventSource {
        event: NativeEventKind::ApprovalEvents,
        task_id: None,
        session_id: None,
        workflow_run_id: None,
        swarm_id: None,
        org: Some("acme".into()),
        assignee: Some("me".into()),
        name: None,
        finding_key: None,
    });
    let src_json = serde_json::to_value(&src).unwrap();
    let owner_json = serde_json::to_value(&alice).unwrap();
    let reader_key = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &src_json,
        "finding_only",
        "incremental",
    );
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "obs-ap",
            org_id: "acme",
            project: "core",
            name: "my-approvals",
            owner_sub: "user:alice",
            owner_principal: &owner_json,
            created_by: "user:alice",
            target_kind: "finding_only",
            target_ref: &json!({}),
            target_ref_key: "finding-only",
            source: &src_json,
            reader_key: &reader_key,
            filter: None,
            input_expr: None,
            policy: Some(&json!({"reconcileEvery": "5s"})),
            expires_at: None,
            next_check_at: Some(Utc::now() - ChronoDuration::seconds(1)),
            expected_revision: None,
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 10,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();

    let t0 = Utc::now();
    assert_eq!(runner.tick(t0).await.unwrap(), 1);
    let sub_after = event_subscriptions::get(&mut conn, "obs-ap")
        .await
        .unwrap()
        .unwrap();
    assert!(sub_after.checkpoint_established);
    assert_eq!(sub_after.status, "active");
    assert_eq!(sub_after.turns_admitted, 0);

    let open = event_subscriptions::list_open_findings(&mut conn, "obs-ap")
        .await
        .unwrap();
    assert_eq!(open.len(), 2);

    // 6. Resolve ap1 elsewhere (simulating dropped event!), reconcile at t0 + 10s.
    sqlx::query("UPDATE approvals SET state = 'resolved', resolved_at = now() WHERE id = 'ap1'")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("UPDATE event_subscriptions SET next_check_at = $1 WHERE id = 'obs-ap'")
        .bind(t0 + ChronoDuration::seconds(10))
        .execute(&mut *conn)
        .await
        .unwrap();
    assert_eq!(
        runner.tick(t0 + ChronoDuration::seconds(10)).await.unwrap(),
        1
    );

    let open_after = event_subscriptions::list_open_findings(&mut conn, "obs-ap")
        .await
        .unwrap();
    assert_eq!(open_after.len(), 1);
    assert_eq!(open_after[0].finding_key, "approval:ap2");

    let all_after = event_subscriptions::list_findings_after(&mut conn, "obs-ap", 0, 10)
        .await
        .unwrap();
    let ap1 = all_after
        .iter()
        .find(|f| f.finding_key == "approval:ap1")
        .unwrap();
    assert_eq!(ap1.state, "resolved");
}

#[tokio::test]
async fn inactivity_stall_escalates_once_per_incident() {
    let store = setup_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    sqlx::query(
        "INSERT INTO orgs (org_id, spec) VALUES ('acme', '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO projects (org_id, name, spec) VALUES ('acme', 'core', '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .execute(&mut *conn)
    .await
    .unwrap();

    let authorizer = Arc::new(Authorizer::new(&[]).unwrap());
    let workflow = Arc::new(WorkflowDeps {
        store: store.share(),
        tasks: Arc::new(NoopLauncher),
        replica_id: "test-1".into(),
        secrets: Arc::new(StaticSecrets::default()),
        http: default_http_client(),
        task_issuer: None,
    });
    let runner = ObservationRunner::new(ObservationDeps {
        workflow,
        authz: Arc::new(StaticAuthz(authorizer)),
        nats: None,
        http: default_http_client(),
        secrets: Arc::new(StaticSecrets::default()),
        task_issuer: None,
        metrics: ObservationMetrics::register(None),
        backstop: Duration::from_secs(1),
    });

    let src = TriggerSource::Nats {
        subject: "daimyo.acme.ext.work".into(),
    };
    let policy = HeartbeatPolicy {
        inactivity: Some(InactivityPolicy {
            threshold: daimyo_types::crd::Duration::from_secs(900),
            progress: ProgressMatcher::default(),
            recheck: None,
            escalation_key: Some("stall-check".into()),
        }),
        ..HeartbeatPolicy::default()
    };
    let owner = Principal::User {
        org: "acme".parse().unwrap(),
        id: "alice".into(),
        groups: vec![],
    };
    let src_json = serde_json::to_value(&src).unwrap();
    let pol_json = serde_json::to_value(&policy).unwrap();
    let owner_json = serde_json::to_value(&owner).unwrap();
    let key = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &src_json,
        "finding_only",
        "incremental",
    );
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "stall-sub",
            org_id: "acme",
            project: "core",
            name: "stall-watch",
            owner_sub: "user:alice",
            owner_principal: &owner_json,
            created_by: "user:alice",
            target_kind: "finding_only",
            target_ref: &json!({}),
            target_ref_key: "finding-only",
            source: &src_json,
            reader_key: &key,
            filter: None,
            input_expr: None,
            policy: Some(&pol_json),
            expires_at: None,
            next_check_at: Some(Utc::now() - ChronoDuration::seconds(1)),
            expected_revision: None,
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 10,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();

    // Tick 1 arms the initial inactivity deadline at t0 + 900s (0 escalations).
    let t0 = Utc::now();
    runner.tick(t0).await.unwrap();
    let s1 = event_subscriptions::get(&mut conn, "stall-sub")
        .await
        .unwrap()
        .unwrap();
    assert!(s1.inactivity_deadline_at.is_some());
    assert_eq!(s1.escalations_count, 0);

    // Tick 2 after deadline fires exactly one escalation.
    let t_stall = t0 + ChronoDuration::seconds(905);
    sqlx::query("UPDATE event_subscriptions SET next_check_at = $1 WHERE id = 'stall-sub'")
        .bind(t_stall)
        .execute(&mut *conn)
        .await
        .unwrap();
    runner.tick(t_stall).await.unwrap();
    let s2 = event_subscriptions::get(&mut conn, "stall-sub")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s2.escalations_count, 1);

    // Tick 3 again past the same deadline does NOT escalate a second time!
    let t_again = t0 + ChronoDuration::seconds(920);
    sqlx::query("UPDATE event_subscriptions SET next_check_at = $1 WHERE id = 'stall-sub'")
        .bind(t_again)
        .execute(&mut *conn)
        .await
        .unwrap();
    runner.tick(t_again).await.unwrap();
    let s3 = event_subscriptions::get(&mut conn, "stall-sub")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s3.escalations_count, 1);
    // H10: past deadline cleared once escalated so it stops spinning every 2s.
    assert_eq!(s3.inactivity_state, "escalated");
    assert!(s3.inactivity_deadline_at.is_none());
}

/// Launcher that fails the first `start_task` call with 503 and succeeds afterwards,
/// proving C2 commit-before-advance pending dispatch never loses an event.
struct FlakyLauncher {
    attempts: Arc<std::sync::atomic::AtomicUsize>,
    delivered_keys: Arc<tokio::sync::Mutex<Vec<String>>>,
}

#[async_trait]
impl TaskLauncher for FlakyLauncher {
    async fn start_task(&self, _: &Principal, req: CreateTaskRequest) -> Result<TaskRef, Problem> {
        let n = self
            .attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if n == 0 {
            return Err(Problem::new(ProblemKind::Unavailable).with_detail("simulated 503"));
        }
        self.delivered_keys.lock().await.push(req.idempotency_key);
        Ok(TaskRef {
            id: TaskId::generate(),
        })
    }
    async fn task_state(&self, _: &TaskId) -> Result<TaskSnapshot, Problem> {
        Err(Problem::new(ProblemKind::NotFound))
    }
    async fn cancel_task(&self, _: &Principal, _: &TaskId) -> Result<(), Problem> {
        Ok(())
    }
}

#[tokio::test]
async fn pending_dispatch_failure_retries_and_delivers_once_without_cursor_loss() {
    let store = setup_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    sqlx::query(
        "INSERT INTO orgs (org_id, spec) VALUES ('acme', '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query("INSERT INTO projects (org_id, name, spec) VALUES ('acme', 'core', '{}'::jsonb) ON CONFLICT DO NOTHING")
        .execute(&mut *conn)
        .await
        .unwrap();
    let tid = TaskId::generate();
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, trigger, principal, deadline) \
         VALUES ($1, 'acme', 'core', 'ops', 'run', 'r1', 'running', '{}'::jsonb, '{}'::jsonb, 'user:alice', now() + interval '1 hour')",
    )
    .bind(tid.as_str())
    .execute(&mut *conn)
    .await
    .unwrap();
    let ev = daimyo_types::events::CloudEvent::new(
        format!("/orgs/acme/projects/core/tasks/{tid}"),
        format!("tasks/{tid}"),
        "daimyo.task.state.v1",
        1,
        json!({"state": "failed", "reason": "boom"}),
    );
    daimyo_store::task_events::append_progress(
        &mut conn,
        &tid,
        ev,
        &format!("daimyo.acme.tasks.core.ops.{tid}.state"),
    )
    .await
    .unwrap();

    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let delivered_keys = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let authorizer = Arc::new(Authorizer::new(&[]).unwrap());
    let workflow = Arc::new(WorkflowDeps {
        store: store.share(),
        tasks: Arc::new(FlakyLauncher {
            attempts: attempts.clone(),
            delivered_keys: delivered_keys.clone(),
        }),
        replica_id: "test-1".into(),
        secrets: Arc::new(StaticSecrets::default()),
        http: default_http_client(),
        task_issuer: None,
    });
    let runner = ObservationRunner::new(ObservationDeps {
        workflow,
        authz: Arc::new(StaticAuthz(authorizer)),
        nats: None,
        http: default_http_client(),
        secrets: Arc::new(StaticSecrets::default()),
        task_issuer: None,
        metrics: ObservationMetrics::register(None),
        backstop: Duration::from_secs(1),
    });

    let alice = Principal::User {
        org: "acme".parse().unwrap(),
        id: "alice".into(),
        groups: vec![],
    };
    let src = TriggerSource::Native(NativeEventSource {
        event: NativeEventKind::TaskEvents,
        task_id: Some(tid.to_string()),
        session_id: None,
        workflow_run_id: None,
        swarm_id: None,
        org: None,
        assignee: None,
        name: None,
        finding_key: None,
    });
    let src_json = serde_json::to_value(&src).unwrap();
    let owner_json = serde_json::to_value(&alice).unwrap();
    let cursor0 = daimyo_workflow::native_events::encode_cursor("task", tid.as_str(), 0);
    let key = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &src_json,
        "agent_operation",
        "incremental",
    );
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "c2-sub",
            org_id: "acme",
            project: "core",
            name: "on-fail",
            owner_sub: "user:alice",
            owner_principal: &owner_json,
            created_by: "user:alice",
            target_kind: "agent_operation",
            target_ref: &json!({"agent": "ops", "operation": "triage"}),
            target_ref_key: "ops-triage",
            source: &src_json,
            reader_key: &key,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now() - ChronoDuration::seconds(1)),
            expected_revision: None,
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 10,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE event_subscriptions SET cursor = $1 WHERE id = 'c2-sub'")
        .bind(&cursor0)
        .execute(&mut *conn)
        .await
        .unwrap();

    // Tick 1 fails dispatch with 503 -> cursor stays at seq 0 and pending row remains!
    let t0 = Utc::now();
    runner.tick(t0).await.unwrap();
    let s1 = event_subscriptions::get(&mut conn, "c2-sub")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s1.cursor.as_deref(), Some(cursor0.as_str()));
    assert_eq!(s1.status, "degraded");
    let pending =
        event_subscriptions::list_pending_deliveries(&mut conn, "c2-sub", s1.generation, 10)
            .await
            .unwrap();
    assert_eq!(pending.len(), 1);
    assert!(delivered_keys.lock().await.is_empty());

    // Tick 2 drains the pending row, succeeds exactly once, and leaves 0 pending rows!
    let t1 = t0 + ChronoDuration::seconds(35);
    sqlx::query("UPDATE event_subscriptions SET next_check_at = $1 WHERE id = 'c2-sub'")
        .bind(t1)
        .execute(&mut *conn)
        .await
        .unwrap();
    runner.tick(t1).await.unwrap();
    let pending_after =
        event_subscriptions::list_pending_deliveries(&mut conn, "c2-sub", s1.generation, 10)
            .await
            .unwrap();
    assert!(pending_after.is_empty());
    assert_eq!(delivered_keys.lock().await.len(), 1);
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[tokio::test]
async fn revoked_approval_access_keeps_open_findings_unresolved_and_degraded() {
    let store = setup_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    seed_approval(
        &mut conn,
        "ap-rev1",
        "acme",
        "core",
        "run-rev",
        "user:alice",
    )
    .await;
    seed_approval(&mut conn, "ap-rev2", "acme", "core", "run-rev", "user:bob").await;

    // Org policy grants alice ApprovalRead only on ap-rev1 (denying ap-rev2),
    // simulating partial row-level access revocation during an org-wide reconcile.
    let policy_cedar = r#"
permit(principal == User::"user:alice", action == Action::"approval::read", resource is Approval)
when { resource == Approval::"ap-rev1" };
forbid(principal == User::"user:alice", action == Action::"approval::read", resource is Approval)
when { resource == Approval::"ap-rev2" };
"#;
    let authorizer = Arc::new(Authorizer::new(&[("org-rev".into(), policy_cedar.into())]).unwrap());
    let org: OrgName = "acme".parse().unwrap();
    let alice = Principal::User {
        org: org.clone(),
        id: "alice".into(),
        groups: vec![],
    };
    let snap = reconcile_approvals(
        &store,
        &authorizer,
        &alice,
        &org,
        None,
        100,
        Duration::from_secs(5),
    )
    .await;
    assert!(!snap.complete, "denied row must mark snapshot incomplete");
    assert_eq!(
        snap.degraded_reason.as_deref(),
        Some("approval_access_denied")
    );
    // H-8: readable rows are still returned so ordinary users' monitors start cleanly.
    assert_eq!(snap.items.len(), 1);
    assert_eq!(snap.items[0].id, "ap-rev1");
}

#[tokio::test]
async fn typed_wait_event_completes_once_and_releases_subscription() {
    let store = setup_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    seed_approval(&mut conn, "ap-w", "acme", "core", "run-w", "user:alice").await;
    let tid = TaskId::generate();
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, trigger, principal, deadline) \
         VALUES ($1, 'acme', 'core', 'ops', 'run', 'r1', 'running', '{}'::jsonb, '{}'::jsonb, 'user:alice', now() + interval '1 hour')",
    )
    .bind(tid.as_str())
    .execute(&mut *conn)
    .await
    .unwrap();
    let ev = daimyo_types::events::CloudEvent::new(
        format!("/orgs/acme/projects/core/tasks/{tid}"),
        format!("tasks/{tid}"),
        "daimyo.task.state.v1",
        1,
        json!({"state": "succeeded"}),
    );
    daimyo_store::task_events::append_progress(
        &mut conn,
        &tid,
        ev,
        &format!("daimyo.acme.tasks.core.ops.{tid}.state"),
    )
    .await
    .unwrap();

    // Seed waitEvent + linked typed subscription + workflow_step row.
    sqlx::query(
        "INSERT INTO workflow_steps (workflow_run_id, org_id, step_path, step_id, step_type, state, attempt) \
         VALUES ('run-w', 'acme', 'wait1', 'wait1', 'waitEvent', 'running', 1)",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let src = TriggerSource::Native(NativeEventSource {
        event: NativeEventKind::TaskEvents,
        task_id: Some(tid.to_string()),
        session_id: None,
        workflow_run_id: None,
        swarm_id: None,
        org: None,
        assignee: None,
        name: None,
        finding_key: None,
    });
    let src_json = serde_json::to_value(&src).unwrap();
    let alice = Principal::User {
        org: "acme".parse().unwrap(),
        id: "alice".into(),
        groups: vec![],
    };
    let owner_json = serde_json::to_value(&alice).unwrap();
    let key = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &src_json,
        "wait_event",
        "incremental",
    );
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "wsub-1",
            org_id: "acme",
            project: "core",
            name: "wait-w1",
            owner_sub: "user:alice",
            owner_principal: &owner_json,
            created_by: "user:alice",
            target_kind: "wait_event",
            target_ref: &json!({"workflowRunId": "run-w", "stepPath": "wait1", "waitId": "w1"}),
            target_ref_key: "w1",
            source: &src_json,
            reader_key: &key,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now() - ChronoDuration::seconds(1)),
            expected_revision: None,
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 100,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    let cursor0 = daimyo_workflow::native_events::encode_cursor("task", tid.as_str(), 0);
    sqlx::query("UPDATE event_subscriptions SET cursor = $1 WHERE id = 'wsub-1'")
        .bind(&cursor0)
        .execute(&mut *conn)
        .await
        .unwrap();
    daimyo_store::event_waits::insert_with_source(
        &mut conn,
        "w1",
        "acme",
        "daimyo.acme.obs.wait.w1",
        &src_json,
        Some("wsub-1"),
        None,
        "run-w",
        "wait1",
        None,
    )
    .await
    .unwrap();

    let authorizer = Arc::new(Authorizer::new(&[]).unwrap());
    let workflow = Arc::new(WorkflowDeps {
        store: store.share(),
        tasks: Arc::new(NoopLauncher),
        replica_id: "test-1".into(),
        secrets: Arc::new(StaticSecrets::default()),
        http: default_http_client(),
        task_issuer: None,
    });
    let runner = ObservationRunner::new(ObservationDeps {
        workflow,
        authz: Arc::new(StaticAuthz(authorizer)),
        nats: None,
        http: default_http_client(),
        secrets: Arc::new(StaticSecrets::default()),
        task_issuer: None,
        metrics: ObservationMetrics::register(None),
        backstop: Duration::from_secs(1),
    });

    runner.tick(Utc::now()).await.unwrap();
    let matched: Option<chrono::DateTime<Utc>> =
        sqlx::query_scalar("SELECT matched_at FROM event_waits WHERE id = 'w1'")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert!(matched.is_some(), "typed waitEvent must match via waitId");
    let sub_after = event_subscriptions::get(&mut conn, "wsub-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        sub_after.status, "deleted",
        "linked subscription must be released"
    );
}

#[tokio::test]
async fn jetstream_workflow_and_approval_events_survive_outbox_deletion() {
    let nats_url = std::env::var("DAIMYO_TEST_NATS_URL")
        .unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned());
    let nats = daimyo_events::NatsRouter::connect(&daimyo_events::NatsConfig {
        default: daimyo_events::NatsConn {
            url: nats_url,
            auth: daimyo_events::NatsAuth::None,
            tls: daimyo_events::NatsTls::from_test_env(),
        },
        orgs: std::collections::HashMap::new(),
        streams: Default::default(),
    })
    .await
    .expect("connect to local JetStream NATS");

    let store = setup_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    let suffix = TaskId::generate().to_string().to_lowercase();
    let org_str = format!("o{}", &suffix[10..18]);
    let org: OrgName = org_str.parse().unwrap();
    nats.ensure_streams(&org).await.expect("ensure streams");

    seed_approval(
        &mut conn,
        "ap-js1",
        &org_str,
        "core",
        "run-js1",
        "user:alice",
    )
    .await;
    let wf_subj = format!("daimyo.{org_str}.workflows.core.wf.run-js1.run");
    let ap_subj = format!("daimyo.{org_str}.approvals.ap-js1");
    let wf_ev = daimyo_types::events::CloudEvent::new(
        format!("/orgs/{org_str}/projects/core/workflows/wf/runs/run-js1"),
        "workflows/wf/runs/run-js1".to_string(),
        "daimyo.workflow.run.v1",
        1,
        json!({"state": "running"}),
    );
    let ap_ev = daimyo_types::events::CloudEvent::new(
        format!("/orgs/{org_str}/approvals/ap-js1"),
        "approvals/ap-js1",
        "daimyo.approval.v1",
        1,
        json!({"id": "ap-js1", "state": "open"}),
    );
    let _ = daimyo_store::outbox::insert(
        &mut conn,
        &org_str,
        &wf_subj,
        &serde_json::to_value(&wf_ev).unwrap(),
    )
    .await
    .unwrap();
    let _ = daimyo_store::outbox::insert(
        &mut conn,
        &org_str,
        &ap_subj,
        &serde_json::to_value(&ap_ev).unwrap(),
    )
    .await
    .unwrap();

    // Publish through the REAL outbox publisher — which DELETES both rows from `outbox`!
    let published = daimyo_events::publish_batch(&store, &nats, None)
        .await
        .expect("publish_batch");
    assert_eq!(published, 2);
    let remaining_outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM outbox WHERE org_id = $1")
        .bind(&org_str)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(remaining_outbox, 0, "outbox must be emptied by publisher");

    // Verify native_events still reads BOTH workflow & approval events from retained WORKFLOWS-<org>!
    let authorizer = Arc::new(Authorizer::new(&[]).unwrap());
    let alice = Principal::User {
        org: org.clone(),
        id: "alice".into(),
        groups: vec![],
    };
    let wf_src = daimyo_workflow::native_events::authorize_native_source(
        &store,
        &authorizer,
        &alice,
        &NativeEventSource {
            event: NativeEventKind::WorkflowEvents,
            task_id: None,
            session_id: None,
            workflow_run_id: Some("run-js1".into()),
            swarm_id: None,
            org: None,
            assignee: None,
            name: None,
            finding_key: None,
        },
    )
    .await
    .unwrap();
    let wf_cursor0 = daimyo_workflow::native_events::encode_cursor(
        wf_src.cursor_kind(),
        &wf_src.cursor_target(),
        0,
    );
    let wf_page = daimyo_workflow::native_events::read_native_page(
        &store,
        Some(&nats),
        &authorizer,
        &alice,
        &wf_src,
        Some(&wf_cursor0),
        10,
    )
    .await
    .unwrap();
    assert_eq!(wf_page.events.len(), 1);
    assert_eq!(wf_page.events[0].event.id, wf_ev.id);

    let ap_src = daimyo_workflow::native_events::authorize_native_source(
        &store,
        &authorizer,
        &alice,
        &NativeEventSource {
            event: NativeEventKind::ApprovalEvents,
            task_id: None,
            session_id: None,
            workflow_run_id: None,
            swarm_id: None,
            org: Some(org_str.clone()),
            assignee: Some("me".into()),
            name: None,
            finding_key: None,
        },
    )
    .await
    .unwrap();
    let ap_cursor0 = daimyo_workflow::native_events::encode_cursor(
        ap_src.cursor_kind(),
        &ap_src.cursor_target(),
        0,
    );
    let ap_page = daimyo_workflow::native_events::read_native_page(
        &store,
        Some(&nats),
        &authorizer,
        &alice,
        &ap_src,
        Some(&ap_cursor0),
        10,
    )
    .await
    .unwrap();
    assert_eq!(ap_page.events.len(), 1);
    assert_eq!(ap_page.events[0].event.id, ap_ev.id);

    // Clean up temporary JetStream streams created for this test org.
    let js = nats.for_org(&org);
    for kind in ["TASKS", "SESSIONLOG", "WORKFLOWS", "TRIGGERS", "AUDIT"] {
        let _ = js.delete_stream(format!("{kind}-{org_str}")).await;
    }
}

#[tokio::test]
async fn approval_and_nats_to_session_machine_deliver_atomically_and_honor_filter() {
    let store = setup_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    let sess_id = daimyo_types::ids::SessionId::generate();
    let sess_str = sess_id.to_string();
    seed_approval(&mut conn, "ap-m1", "acme", "core", "run-m1", "user:alice").await;
    sqlx::query(
        "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, state, idle_ttl_s, max_lifetime_s, expires_at) \
         VALUES ($1, 'acme', 'core', 'watcher', 'r1', 'turn', 'user:alice', 'hot', 3600, 7200, now() + interval '1 hour')",
    )
    .bind(&sess_str)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO machine_instances ( \
            id, org_id, project, host_kind, host_id, def, def_hash, snapshot, state, status, \
            ceiling, principal, roles, next_seq, journal_seq, needs_pump \
         ) VALUES ('inst-m1','acme','core','session',$1,'{\"version\":2}'::jsonb,'h', \
                   '{\"state\":\"watch\",\"visit\":1,\"transitions\":0,\"data\":{\"env\":\"prod\"},\"input\":null}'::jsonb, \
                   'watch','active','{}'::jsonb,'{}'::jsonb,'{}'::jsonb,1,1,false)",
    )
    .bind(&sess_str)
    .execute(&mut *conn)
    .await
    .unwrap();

    // Permit alice SessionUse on her own session (needed for deliver_machine_in_tx reauth).
    let policy_cedar = r#"
permit(principal == User::"alice", action == Action::"session::use", resource)
when { resource is Session };
"#;
    let authorizer = Arc::new(Authorizer::new(&[("acme".into(), policy_cedar.into())]).unwrap());
    let org: OrgName = "acme".parse().unwrap();
    let alice = Principal::User {
        org: org.clone(),
        id: "alice".into(),
        groups: vec![],
    };
    let owner_json = serde_json::to_value(&alice).unwrap();

    // 1. Approval-to-session-machine subscription (N-1).
    let ap_src =
        json!({"kind": "native", "event": "approval.events", "org": "acme", "assignee": "me"});
    let ap_rk = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &ap_src,
        "session_machine",
        "incremental",
    );
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "sub-ap-mach",
            org_id: "acme",
            project: "core",
            name: "ap-watch",
            owner_sub: "user:alice",
            owner_principal: &owner_json,
            created_by: "user:alice",
            target_kind: "session_machine",
            target_ref: &json!({"instanceId": "inst-m1", "sessionId": sess_str}),
            target_ref_key: "inst-m1",
            source: &ap_src,
            reader_key: &ap_rk,
            filter: Some("data.env == 'prod'"),
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now() - ChronoDuration::seconds(5)),
            expected_revision: None,
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 100,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();

    // 2. NATS-to-session-machine subscription with a pre-queued pending row (N-1).
    let nats_src = json!({"kind": "nats", "subject": "daimyo.acme.ext.deploy.>"});
    let nats_rk = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &nats_src,
        "session_machine",
        "incremental",
    );
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "sub-nats-mach",
            org_id: "acme",
            project: "core",
            name: "nats-watch",
            owner_sub: "user:alice",
            owner_principal: &owner_json,
            created_by: "user:alice",
            target_kind: "session_machine",
            target_ref: &json!({"instanceId": "inst-m1", "sessionId": sess_str}),
            target_ref_key: "inst-m1",
            source: &nats_src,
            reader_key: &nats_rk,
            filter: Some("data.env == 'prod'"),
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now() - ChronoDuration::seconds(5)),
            expected_revision: None,
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 100,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    let nats_ev = daimyo_types::events::CloudEvent::new(
        "/orgs/acme/ext",
        "deploys/1",
        "ext.deploy.v1",
        1,
        json!({"env": "prod"}),
    );
    let _ = event_subscriptions::record_pending_delivery(
        &mut conn,
        "acme",
        "sub-nats-mach",
        1,
        "nats:daimyo.acme.ext.deploy.>",
        "evt-nats-1",
        Utc::now(),
        "delivered",
        &json!({
            "subject": "daimyo.acme.ext.deploy.1",
            "event": serde_json::to_value(&nats_ev).unwrap(),
            "input": serde_json::to_value(&nats_ev).unwrap(),
        }),
    )
    .await
    .unwrap();

    // 3. Queued pending row outside activeHours must be suppressed (N-3).
    let quiet_src = json!({"kind": "nats", "subject": "daimyo.acme.ext.quiet.>"});
    let quiet_rk = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &quiet_src,
        "session_machine",
        "incremental",
    );
    let now = Utc::now();
    // Pick a 1-minute window 12 hours away from `now` in UTC so we're guaranteed outside activeHours.
    let distant = now + ChronoDuration::hours(12);
    let hh = distant.format("%H").to_string();
    let quiet_pol = json!({
        "activeHours": {
            "timezone": "UTC",
            "days": [1, 2, 3, 4, 5, 6, 7],
            "start": format!("{hh}:00"),
            "end": format!("{hh}:01"),
        }
    });
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "sub-quiet",
            org_id: "acme",
            project: "core",
            name: "quiet-watch",
            owner_sub: "user:alice",
            owner_principal: &owner_json,
            created_by: "user:alice",
            target_kind: "session_machine",
            target_ref: &json!({"instanceId": "inst-m1", "sessionId": sess_str}),
            target_ref_key: "inst-m1",
            source: &quiet_src,
            reader_key: &quiet_rk,
            filter: None,
            input_expr: None,
            policy: Some(&quiet_pol),
            expires_at: None,
            next_check_at: Some(now - ChronoDuration::seconds(5)),
            expected_revision: None,
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 100,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    let _ = event_subscriptions::record_pending_delivery(
        &mut conn,
        "acme",
        "sub-quiet",
        1,
        "nats:daimyo.acme.ext.quiet.>",
        "evt-quiet-1",
        now,
        "delivered",
        &json!({
            "subject": "daimyo.acme.ext.quiet.1",
            "event": serde_json::to_value(&nats_ev).unwrap(),
            "input": serde_json::to_value(&nats_ev).unwrap(),
        }),
    )
    .await
    .unwrap();

    let workflow = Arc::new(WorkflowDeps {
        store: store.share(),
        tasks: Arc::new(NoopLauncher),
        replica_id: "test-1".into(),
        secrets: Arc::new(StaticSecrets::default()),
        http: default_http_client(),
        task_issuer: None,
    });
    let runner = ObservationRunner::new(ObservationDeps {
        workflow,
        authz: Arc::new(StaticAuthz(authorizer)),
        nats: None,
        http: default_http_client(),
        secrets: Arc::new(StaticSecrets::default()),
        task_issuer: None,
        metrics: ObservationMetrics::register(None),
        backstop: Duration::from_secs(1),
    });

    runner.tick(now).await.unwrap();

    // Both approval-to-machine and NATS-to-machine delivered into machine_inbox!
    let subs_diag: Vec<(String, String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT id, status, degraded_reason, last_error FROM event_subscriptions \
         WHERE id IN ('sub-ap-mach','sub-nats-mach','sub-quiet') ORDER BY id",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let inbox_names: Vec<Option<String>> = sqlx::query_scalar(
        "SELECT name FROM machine_inbox WHERE instance_id = 'inst-m1' ORDER BY name",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        inbox_names,
        vec![Some("ap-watch".to_owned()), Some("nats-watch".to_owned())],
        "both approval and NATS machine targets must deliver into machine_inbox without wedging; subs={subs_diag:?}"
    );

    let pending_left: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM event_subscription_deliveries \
         WHERE subscription_id IN ('sub-ap-mach','sub-nats-mach') AND state = 'pending'",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        pending_left, 0,
        "no pending rows left after successful machine drain"
    );

    // Quiet-hours pending row was settled as `suppressed_active_hours`, never delivered!
    let (q_state, q_disp): (String, String) = sqlx::query_as(
        "SELECT state, disposition FROM event_subscription_deliveries \
         WHERE subscription_id = 'sub-quiet' AND upstream_event_id = 'evt-quiet-1'",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(q_state, "suppressed");
    assert_eq!(q_disp, "suppressed_active_hours");
}

#[tokio::test]
async fn schema_mismatch_event_is_quarantined_without_blocking_next_event() {
    struct SelectiveLauncher {
        delivered: std::sync::Mutex<Vec<String>>,
    }
    #[async_trait]
    impl TaskLauncher for SelectiveLauncher {
        async fn start_task(
            &self,
            _: &Principal,
            req: CreateTaskRequest,
        ) -> Result<TaskRef, Problem> {
            if req.input.pointer("/data/bad").and_then(|v| v.as_bool()) == Some(true) {
                return Err(Problem::new(ProblemKind::InvalidInput)
                    .with_detail("input does not match the schema of op"));
            }
            self.delivered
                .lock()
                .unwrap()
                .push(req.idempotency_key.clone());
            Ok(TaskRef {
                id: TaskId::generate(),
            })
        }
        async fn task_state(&self, _: &TaskId) -> Result<TaskSnapshot, Problem> {
            Err(Problem::new(ProblemKind::NotFound))
        }
        async fn cancel_task(&self, _: &Principal, _: &TaskId) -> Result<(), Problem> {
            Ok(())
        }
        async fn start_session_turn(
            &self,
            _: &Principal,
            _: SessionTurnRequest,
        ) -> Result<SessionTurnOutcome, Problem> {
            Err(Problem::new(ProblemKind::Unavailable))
        }
        async fn post_swarm_trigger(
            &self,
            _: &Principal,
            _: SwarmTriggerRequest,
        ) -> Result<bool, Problem> {
            Ok(true)
        }
    }

    let store = setup_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    sqlx::query(
        "INSERT INTO orgs (org_id, spec) VALUES ('acme', '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO projects (org_id, name, spec) VALUES ('acme', 'core', '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .execute(&mut *conn)
    .await
    .unwrap();

    let org: OrgName = "acme".parse().unwrap();
    let alice = Principal::User {
        org: org.clone(),
        id: "alice".into(),
        groups: vec![],
    };
    let owner_json = serde_json::to_value(&alice).unwrap();
    let src = json!({"kind": "nats", "subject": "daimyo.acme.ext.items.>"});
    let rk = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &src,
        "agent_operation",
        "incremental",
    );
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "sub-quarantine",
            org_id: "acme",
            project: "core",
            name: "q-watch",
            owner_sub: "user:alice",
            owner_principal: &owner_json,
            created_by: "user:alice",
            target_kind: "agent_operation",
            target_ref: &json!({"agent": "worker", "operation": "handle"}),
            target_ref_key: "worker:handle",
            source: &src,
            reader_key: &rk,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now() - ChronoDuration::seconds(5)),
            expected_revision: None,
            bound_agent: Some("worker"),
            bound_task_id: None,
            max_per_owner: 100,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();

    // Queue bad schema-mismatch event BEFORE good event.
    let mut bad_ev = daimyo_types::events::CloudEvent::new(
        "/orgs/acme/ext",
        "items/1",
        "ext.item.v1",
        1,
        json!({"bad": true}),
    );
    bad_ev.id = "ev-bad".into();
    let mut good_ev = daimyo_types::events::CloudEvent::new(
        "/orgs/acme/ext",
        "items/2",
        "ext.item.v1",
        2,
        json!({"bad": false}),
    );
    good_ev.id = "ev-good".into();
    for (id, ev) in [("ev-bad", &bad_ev), ("ev-good", &good_ev)] {
        let ev_j = serde_json::to_value(ev).unwrap();
        let _ = event_subscriptions::record_pending_delivery(
            &mut conn,
            "acme",
            "sub-quarantine",
            1,
            "nats:daimyo.acme.ext.items.>",
            id,
            Utc::now(),
            "delivered",
            &json!({"subject": "daimyo.acme.ext.items.1", "event": ev_j, "input": ev_j}),
        )
        .await
        .unwrap();
    }

    let launcher = Arc::new(SelectiveLauncher {
        delivered: std::sync::Mutex::new(Vec::new()),
    });
    let authorizer = Arc::new(Authorizer::new(&[]).unwrap());
    let workflow = Arc::new(WorkflowDeps {
        store: store.share(),
        tasks: launcher.clone(),
        replica_id: "test-1".into(),
        secrets: Arc::new(StaticSecrets::default()),
        http: default_http_client(),
        task_issuer: None,
    });
    let runner = ObservationRunner::new(ObservationDeps {
        workflow,
        authz: Arc::new(StaticAuthz(authorizer)),
        nats: None,
        http: default_http_client(),
        secrets: Arc::new(StaticSecrets::default()),
        task_issuer: None,
        metrics: ObservationMetrics::register(None),
        backstop: Duration::from_secs(1),
    });

    runner.tick(Utc::now()).await.unwrap();

    let states: Vec<(String, String)> = sqlx::query_as(
        "SELECT upstream_event_id, state FROM event_subscription_deliveries \
         WHERE subscription_id = 'sub-quarantine' ORDER BY upstream_event_id",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        states,
        vec![
            ("ev-bad".to_owned(), "failed".to_owned()),
            ("ev-good".to_owned(), "delivered".to_owned()),
        ],
        "InvalidInput schema mismatch must be quarantined without blocking healthy events"
    );
    assert_eq!(
        launcher.delivered.lock().unwrap().as_slice(),
        ["sub:sub-quarantine:ev-good"]
    );
}

#[tokio::test]
async fn controller_owned_agent_mcp_trigger_uses_own_grants_under_baseline_policy() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/events"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "events": [],
                "cursor": "c1",
                "pollIntervalMs": 10000
            }
        })))
        .mount(&server)
        .await;

    let store = setup_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    sqlx::query(
        "INSERT INTO orgs (org_id, spec) VALUES ('acme', '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO projects (org_id, name, spec) VALUES ('acme', 'core', '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let agent_spec = json!({
        "grants": [{
            "name": "tracker",
            "mcp": {
                "url": format!("{}/events", server.uri()),
                "events": [{"name": "issue.updated"}]
            }
        }]
    });
    sqlx::query(
        "INSERT INTO agents (org_id, project, name, spec, generation, next_revision, origin) \
         VALUES ('acme', 'core', 'watcher', $1, 1, 1, 'crd')",
    )
    .bind(&agent_spec)
    .execute(&mut *conn)
    .await
    .unwrap();

    let org: OrgName = "acme".parse().unwrap();
    let owner_sub = "trigger:core/watcher";
    let owner = Principal::Service {
        org,
        id: owner_sub.to_owned(),
    };
    let owner_json = serde_json::to_value(&owner).unwrap();
    let src = json!({
        "kind": "mcpEvent",
        "grant": "tracker",
        "event": "issue.updated"
    });
    let rk = event_subscriptions::compute_reader_key(
        "acme",
        owner_sub,
        &src,
        "agent_operation",
        "incremental",
    );
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "sub-crd-mcp",
            org_id: "acme",
            project: "core",
            name: "spec-0-handle",
            owner_sub,
            owner_principal: &owner_json,
            created_by: "controller:agent:watcher",
            target_kind: "agent_operation",
            target_ref: &json!({"agent": "watcher", "operation": "handle", "grantsFrom": "watcher"}),
            target_ref_key: "watcher:handle",
            source: &src,
            reader_key: &rk,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now() - ChronoDuration::seconds(5)),
            expected_revision: None,
            bound_agent: Some("watcher"),
            bound_task_id: None,
            max_per_owner: 100,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();

    // ZERO Cedar policies granting agent::use_grants — controller-owned agent triggers
    // must still read their own agent's grants without `grant_unavailable` (N-2).
    let authorizer = Arc::new(Authorizer::new(&[]).unwrap());
    let workflow = Arc::new(WorkflowDeps {
        store: store.share(),
        tasks: Arc::new(NoopLauncher),
        replica_id: "test-1".into(),
        secrets: Arc::new(StaticSecrets::default()),
        http: default_http_client(),
        task_issuer: None,
    });
    let runner = ObservationRunner::new(ObservationDeps {
        workflow,
        authz: Arc::new(StaticAuthz(authorizer)),
        nats: None,
        http: default_http_client(),
        secrets: Arc::new(StaticSecrets::default()),
        task_issuer: None,
        metrics: ObservationMetrics::register(None),
        backstop: Duration::from_secs(1),
    });

    runner.tick(Utc::now()).await.unwrap();
    let sub_after = event_subscriptions::get(&mut conn, "sub-crd-mcp")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        sub_after.status, "active",
        "controller-owned agent MCP trigger must stay active under baseline policy, got degraded_reason={:?} err={:?}",
        sub_after.degraded_reason, sub_after.last_error
    );
    assert_eq!(sub_after.cursor.as_deref(), Some("c1"));
}

#[tokio::test]
async fn cooldown_stops_burst_conflict_caps_retries_drops_are_suppressed_and_approval_event_is_canonical()
 {
    struct Round4Launcher {
        mode: &'static str,
        calls: std::sync::Mutex<Vec<String>>,
    }
    #[async_trait]
    impl TaskLauncher for Round4Launcher {
        async fn start_task(
            &self,
            _: &Principal,
            req: CreateTaskRequest,
        ) -> Result<TaskRef, Problem> {
            self.calls.lock().unwrap().push(req.idempotency_key.clone());
            if self.mode == "conflict_on_first" && req.idempotency_key.ends_with("ev-c1") {
                return Err(Problem::new(ProblemKind::Conflict).with_detail("session is closed"));
            }
            Ok(TaskRef {
                id: TaskId::generate(),
            })
        }
        async fn task_state(&self, _: &TaskId) -> Result<TaskSnapshot, Problem> {
            Err(Problem::new(ProblemKind::NotFound))
        }
        async fn cancel_task(&self, _: &Principal, _: &TaskId) -> Result<(), Problem> {
            Ok(())
        }
        async fn start_session_turn(
            &self,
            _: &Principal,
            _: SessionTurnRequest,
        ) -> Result<SessionTurnOutcome, Problem> {
            Ok(SessionTurnOutcome::Dropped {
                reason: "closed".into(),
            })
        }
        async fn post_swarm_trigger(
            &self,
            _: &Principal,
            _: SwarmTriggerRequest,
        ) -> Result<bool, Problem> {
            Ok(false)
        }
    }

    let store = setup_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    sqlx::query(
        "INSERT INTO orgs (org_id, spec) VALUES ('acme', '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO projects (org_id, name, spec) VALUES ('acme', 'core', '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    seed_approval(
        &mut conn,
        "ap-canon",
        "acme",
        "core",
        "run-c1",
        "user:alice",
    )
    .await;
    let ap_row = daimyo_store::approvals::get(&mut conn, "ap-canon")
        .await
        .unwrap()
        .unwrap();
    let ev_canon = daimyo_workflow::native_events::canonical_approval_event(
        "acme",
        &ap_row,
        Some("open"),
        Some(&json!({"tool": "bash", "server": "sh"})),
        1,
        Utc::now(),
    );
    assert_eq!(ev_canon.id, "approval:ap-canon:open");
    assert_eq!(ev_canon.data["title"], "Approve deploy");
    assert_eq!(ev_canon.data["assignees"], json!(["user:alice"]));
    assert_eq!(ev_canon.data["stepPath"], "s1");
    assert_eq!(ev_canon.data["tool"], "bash");
    assert_eq!(ev_canon.data["server"], "sh");

    let org: OrgName = "acme".parse().unwrap();
    let alice = Principal::User {
        org,
        id: "alice".into(),
        groups: vec![],
    };
    let owner_json = serde_json::to_value(&alice).unwrap();
    let src = json!({"kind": "nats", "subject": "daimyo.acme.ext.burst.>"});
    let rk = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &src,
        "agent_operation",
        "incremental",
    );
    let now = Utc::now();

    // 1. Cooldown burst (R4-3): 3 queued rows with 10m cooldown -> 1 delivered, 2 suppressed.
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "sub-cool",
            org_id: "acme",
            project: "core",
            name: "cool",
            owner_sub: "user:alice",
            owner_principal: &owner_json,
            created_by: "user:alice",
            target_kind: "agent_operation",
            target_ref: &json!({"agent": "worker", "operation": "op"}),
            target_ref_key: "worker:op",
            source: &src,
            reader_key: &rk,
            filter: None,
            input_expr: None,
            policy: Some(&json!({"cooldown": "10m"})),
            expires_at: None,
            next_check_at: Some(now - ChronoDuration::seconds(5)),
            expected_revision: None,
            bound_agent: Some("worker"),
            bound_task_id: None,
            max_per_owner: 100,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    for id in ["ev-b1", "ev-b2", "ev-b3"] {
        let mut ev = daimyo_types::events::CloudEvent::new(
            "/orgs/acme/ext",
            "burst/1",
            "ext.burst.v1",
            1,
            json!({}),
        );
        ev.id = id.into();
        let ev_j = serde_json::to_value(&ev).unwrap();
        let _ = event_subscriptions::record_pending_delivery(
            &mut conn,
            "acme",
            "sub-cool",
            1,
            "nats:daimyo.acme.ext.burst.>",
            id,
            now,
            "delivered",
            &json!({"subject": "daimyo.acme.ext.burst.1", "event": ev_j, "input": ev_j}),
        )
        .await
        .unwrap();
    }

    // 2. Dropped session turn (M-3): recorded as suppressed_policy, zero deliveries/turns.
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "sub-drop-sess",
            org_id: "acme",
            project: "core",
            name: "drop-sess",
            owner_sub: "user:alice",
            owner_principal: &owner_json,
            created_by: "user:alice",
            target_kind: "session",
            target_ref: &json!({"agent": "worker", "operation": "op", "session": {"key": "'k1'", "onClosed": "drop"}}),
            target_ref_key: "sess-drop",
            source: &src,
            reader_key: &rk,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(now - ChronoDuration::seconds(5)),
            expected_revision: None,
            bound_agent: Some("worker"),
            bound_task_id: None,
            max_per_owner: 100,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    let mut ev_drop = daimyo_types::events::CloudEvent::new(
        "/orgs/acme/ext",
        "burst/d",
        "ext.burst.v1",
        1,
        json!({}),
    );
    ev_drop.id = "ev-drop".into();
    let ev_dj = serde_json::to_value(&ev_drop).unwrap();
    let _ = event_subscriptions::record_pending_delivery(
        &mut conn,
        "acme",
        "sub-drop-sess",
        1,
        "nats:daimyo.acme.ext.burst.>",
        "ev-drop",
        now,
        "delivered",
        &json!({"subject": "daimyo.acme.ext.burst.d", "event": ev_dj, "input": ev_dj}),
    )
    .await
    .unwrap();

    // 3. Conflict retry cap (R4-1): at attempts=7, one more Conflict quarantines `ev-c1` and delivers `ev-c2`.
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "sub-cap",
            org_id: "acme",
            project: "core",
            name: "cap",
            owner_sub: "user:alice",
            owner_principal: &owner_json,
            created_by: "user:alice",
            target_kind: "agent_operation",
            target_ref: &json!({"agent": "worker", "operation": "op"}),
            target_ref_key: "worker:cap",
            source: &src,
            reader_key: &rk,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(now - ChronoDuration::seconds(5)),
            expected_revision: None,
            bound_agent: Some("worker"),
            bound_task_id: None,
            max_per_owner: 100,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    for id in ["ev-c1", "ev-c2"] {
        let mut ev = daimyo_types::events::CloudEvent::new(
            "/orgs/acme/ext",
            "burst/c",
            "ext.burst.v1",
            1,
            json!({}),
        );
        ev.id = id.into();
        let ev_j = serde_json::to_value(&ev).unwrap();
        let _ = event_subscriptions::record_pending_delivery(
            &mut conn,
            "acme",
            "sub-cap",
            1,
            "nats:daimyo.acme.ext.burst.>",
            id,
            now,
            "delivered",
            &json!({"subject": "daimyo.acme.ext.burst.c", "event": ev_j, "input": ev_j}),
        )
        .await
        .unwrap();
    }
    sqlx::query(
        "UPDATE event_subscription_deliveries SET attempts = 7 \
         WHERE subscription_id = 'sub-cap' AND upstream_event_id = 'ev-c1'",
    )
    .execute(&mut *conn)
    .await
    .unwrap();

    let launcher = Arc::new(Round4Launcher {
        mode: "conflict_on_first",
        calls: std::sync::Mutex::new(Vec::new()),
    });
    let authorizer = Arc::new(Authorizer::new(&[]).unwrap());
    let workflow = Arc::new(WorkflowDeps {
        store: store.share(),
        tasks: launcher.clone(),
        replica_id: "test-1".into(),
        secrets: Arc::new(StaticSecrets::default()),
        http: default_http_client(),
        task_issuer: None,
    });
    let runner = ObservationRunner::new(ObservationDeps {
        workflow,
        authz: Arc::new(StaticAuthz(authorizer)),
        nats: None,
        http: default_http_client(),
        secrets: Arc::new(StaticSecrets::default()),
        task_issuer: None,
        metrics: ObservationMetrics::register(None),
        backstop: Duration::from_secs(1),
    });

    runner.tick(now).await.unwrap();

    let cool_states: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT upstream_event_id, state, disposition FROM event_subscription_deliveries \
         WHERE subscription_id = 'sub-cool' ORDER BY upstream_event_id",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        cool_states,
        vec![
            ("ev-b1".into(), "delivered".into(), "delivered".into()),
            (
                "ev-b2".into(),
                "suppressed".into(),
                "suppressed_cooldown".into()
            ),
            (
                "ev-b3".into(),
                "suppressed".into(),
                "suppressed_cooldown".into()
            ),
        ]
    );

    let (ds_state, ds_disp): (String, String) = sqlx::query_as(
        "SELECT state, disposition FROM event_subscription_deliveries \
         WHERE subscription_id = 'sub-drop-sess' AND upstream_event_id = 'ev-drop'",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(ds_state, "suppressed");
    assert_eq!(ds_disp, "suppressed_policy");
    let ds_sub = event_subscriptions::get(&mut conn, "sub-drop-sess")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ds_sub.deliveries_count, 0);
    assert_eq!(ds_sub.turns_admitted, 0);

    let cap_states: Vec<(String, String)> = sqlx::query_as(
        "SELECT upstream_event_id, state FROM event_subscription_deliveries \
         WHERE subscription_id = 'sub-cap' ORDER BY upstream_event_id",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        cap_states,
        vec![
            ("ev-c1".into(), "failed".into()),
            ("ev-c2".into(), "delivered".into()),
        ]
    );
}
