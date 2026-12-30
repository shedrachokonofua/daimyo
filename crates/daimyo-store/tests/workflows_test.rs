//! Integration tests for the workflow tables (§11, W2).
//!
//! These need the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-store`.
//!
//! Each test migrates its own database through
//! [`daimyo_store::create_test_database`] so tests run in parallel.

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;

use daimyo_store::approvals::NewApproval;
use daimyo_store::create_test_database;
use daimyo_store::workflow_runs::{NewWorkflowRun, WorkflowRunState};
use daimyo_store::workflow_steps::{NewWorkflowStep, WorkflowStepState};
use daimyo_store::{
    Store, approvals, event_waits, policies, timers, workflow_runs, workflow_steps, workflows,
};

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

fn new_run(id: &str) -> NewWorkflowRun {
    NewWorkflowRun {
        id: id.to_owned(),
        org: "seven30".to_owned(),
        project: "siege".to_owned(),
        workflow: "staging-attack".to_owned(),
        generation: 3,
        input: json!({"product": "brink"}),
        deadline: Some(Utc::now() + ChronoDuration::hours(6)),
        trigger: json!({"kind": "api", "by": "user:shdrch"}),
        principal: "user:shdrch".to_owned(),
        act: None,
    }
}

#[tokio::test]
async fn workflow_crud_round_trips() {
    let (_url, mut conn) = fresh_conn().await;
    let spec = json!({"project": "siege", "steps": []});
    workflows::upsert(&mut conn, "seven30", "siege", "staging-attack", &spec, 3)
        .await
        .expect("upsert");
    let row = workflows::get(&mut conn, "seven30", "staging-attack")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.generation, 3);
    assert_eq!(row.spec, spec);
    let listed = workflows::list_by_project(&mut conn, "seven30", "siege")
        .await
        .expect("list");
    assert_eq!(listed.len(), 1);

    policies::upsert(
        &mut conn,
        "seven30",
        "siege-budget",
        Some("siege"),
        "permit(principal, action, resource);",
        chrono::Utc::now(),
        1,
    )
    .await
    .expect("upsert policy");
    let policy = policies::get(&mut conn, "seven30", "siege-budget")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(policy.project.as_deref(), Some("siege"));
    let org_policies = policies::list_by_org(&mut conn, "seven30")
        .await
        .expect("list");
    assert_eq!(org_policies.len(), 1);
}

#[tokio::test]
async fn workflow_run_lifecycle_with_steps_tasks_timers_and_waits() {
    let (_url, mut conn) = fresh_conn().await;

    workflow_runs::insert(&mut conn, &new_run("01J9Z8GYB2M3N4P5Q6R7S8T9V0"))
        .await
        .expect("insert workflow run");
    let wfrun = workflow_runs::get(&mut conn, "01J9Z8GYB2M3N4P5Q6R7S8T9V0")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(wfrun.state, WorkflowRunState::Pending);
    assert!(wfrun.needs_advance);
    assert_eq!(wfrun.generation, 3);

    // Claim the workflow run for advance: the flag clears and the lease is taken.
    let claimed = workflow_runs::claim_for_advance(
        &mut conn,
        "engine-a",
        Utc::now() + ChronoDuration::seconds(30),
        10,
    )
    .await
    .expect("claim");
    assert_eq!(claimed.len(), 1);
    assert!(!claimed[0].needs_advance);
    assert_eq!(claimed[0].lease_owner.as_deref(), Some("engine-a"));

    // A second claim finds nothing: the flag is clear.
    let again = workflow_runs::claim_for_advance(
        &mut conn,
        "engine-b",
        Utc::now() + ChronoDuration::seconds(30),
        10,
    )
    .await
    .expect("claim");
    assert!(again.is_empty());

    // A step completion re-flags the workflow run; the transition is conditional.
    workflow_runs::flag_for_advance(&mut conn, "01J9Z8GYB2M3N4P5Q6R7S8T9V0")
        .await
        .expect("flag");
    assert!(
        workflow_runs::transition(
            &mut conn,
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            WorkflowRunState::Pending,
            WorkflowRunState::Running,
            None,
            None,
            false,
        )
        .await
        .expect("transition")
    );
    assert!(
        !workflow_runs::transition(
            &mut conn,
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            WorkflowRunState::Pending,
            WorkflowRunState::Running,
            None,
            None,
            false,
        )
        .await
        .expect("stale transition")
    );

    // Steps: insert, complete, fail, and record the agent task for resume.
    let step = NewWorkflowStep {
        workflow_run_id: "01J9Z8GYB2M3N4P5Q6R7S8T9V0".to_owned(),
        org: "seven30".to_owned(),
        step_path: "attack".to_owned(),
        step_id: "attack".to_owned(),
        step_type: "agent".to_owned(),
        input: Some(json!({"sha": "abc"})),
        task_id: None,
        approval_id: None,
        timer_id: None,
        swarm_id: None,
        endpoint: Some("stable".to_owned()),
    };
    workflow_steps::insert(&mut conn, &step, 1)
        .await
        .expect("insert step");
    workflow_steps::set_task(
        &mut conn,
        "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
        "attack",
        1,
        "01J9Z8GYB2M3N4P5Q6R7S8T9W1",
    )
    .await
    .expect("set task");
    assert!(
        workflow_steps::complete(
            &mut conn,
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "attack",
            1,
            &json!({"findings": []}),
        )
        .await
        .expect("complete")
    );
    let completed = workflow_steps::get(&mut conn, "01J9Z8GYB2M3N4P5Q6R7S8T9V0", "attack", 1)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(completed.state, WorkflowStepState::Succeeded);
    assert_eq!(
        completed.task_id.as_deref(),
        Some("01J9Z8GYB2M3N4P5Q6R7S8T9W1")
    );

    // A retry is a second attempt row under the same path.
    workflow_steps::insert(&mut conn, &step, 2)
        .await
        .expect("insert retry");
    assert!(
        workflow_steps::fail(
            &mut conn,
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "attack",
            2,
            "agent failed",
        )
        .await
        .expect("fail")
    );
    let attempts = workflow_steps::list_by_run(&mut conn, "01J9Z8GYB2M3N4P5Q6R7S8T9V0")
        .await
        .expect("list");
    assert_eq!(attempts.len(), 2);

    // Approvals: insert, list by assignee, claim, resolve.
    approvals::insert(
        &mut conn,
        &NewApproval {
            id: "01J9Z8GYB2M3N4P5Q6R7S8T9V1".to_owned(),
            org: "seven30".to_owned(),
            project: "siege".to_owned(),
            workflow_run_id: "01J9Z8GYB2M3N4P5Q6R7S8T9V0".to_owned(),
            step_path: "triage[0].review".to_owned(),
            title: "Siege finding: xss".to_owned(),
            description: None,
            assignees: vec!["group:seven30-developer".to_owned()],
            form: json!({"type": "object"}),
            decisions: vec!["accept".to_owned(), "reject".to_owned()],
            expires_at: Some(Utc::now() + ChronoDuration::hours(72)),
        },
    )
    .await
    .expect("insert approval");
    let open = approvals::list_open_by_assignee(&mut conn, "group:seven30-developer")
        .await
        .expect("list");
    assert_eq!(open.len(), 1);
    let claimed_approval = approvals::claim_open(&mut conn, "01J9Z8GYB2M3N4P5Q6R7S8T9V1")
        .await
        .expect("claim")
        .expect("row");
    assert_eq!(claimed_approval.title, "Siege finding: xss");
    assert!(
        approvals::resolve(
            &mut conn,
            "01J9Z8GYB2M3N4P5Q6R7S8T9V1",
            "accept",
            &json!({"notes": "ship it"}),
            "user:shdrch",
        )
        .await
        .expect("resolve")
    );
    // A second resolution is refused.
    assert!(
        !approvals::resolve(
            &mut conn,
            "01J9Z8GYB2M3N4P5Q6R7S8T9V1",
            "reject",
            &json!({}),
            "user:shdrch",
        )
        .await
        .expect("double resolve")
    );

    // Timers: insert, list due, claim, fire.
    timers::insert(
        &mut conn,
        "01J9Z8GYB2M3N4P5Q6R7S8T9V2",
        "seven30",
        Utc::now() - ChronoDuration::seconds(1),
        timers::KIND_WORKFLOW_STEP,
        "01J9Z8GYB2M3N4P5Q6R7S8T9V0/wait",
    )
    .await
    .expect("insert timer");
    let due = timers::list_due(&mut conn, Utc::now())
        .await
        .expect("list due");
    assert_eq!(due.len(), 1);
    let claimed_timers = timers::claim_due(&mut conn, Utc::now(), 10)
        .await
        .expect("claim due");
    assert_eq!(claimed_timers.len(), 1);
    assert!(
        timers::fire(&mut conn, "01J9Z8GYB2M3N4P5Q6R7S8T9V2")
            .await
            .expect("fire")
    );
    assert!(
        !timers::fire(&mut conn, "01J9Z8GYB2M3N4P5Q6R7S8T9V2")
            .await
            .expect("refire")
    );

    // Event waits: insert, list open by subject, match.
    event_waits::insert(
        &mut conn,
        "01J9Z8GYB2M3N4P5Q6R7S8T9V3",
        "seven30",
        "daimyo.seven30.ext.ci",
        Some("event.data.status == \"smoke_passed\""),
        "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
        "wait",
        None,
    )
    .await
    .expect("insert wait");
    let open_waits = event_waits::list_open_by_subject(&mut conn, "daimyo.seven30.ext.ci")
        .await
        .expect("list open");
    assert_eq!(open_waits.len(), 1);
    assert!(
        event_waits::mark_matched(&mut conn, "01J9Z8GYB2M3N4P5Q6R7S8T9V3")
            .await
            .expect("match")
    );
    assert!(
        !event_waits::mark_matched(&mut conn, "01J9Z8GYB2M3N4P5Q6R7S8T9V3")
            .await
            .expect("rematch")
    );
    let after = event_waits::list_open_by_subject(&mut conn, "daimyo.seven30.ext.ci")
        .await
        .expect("list after match");
    assert!(after.is_empty());

    // Terminal transition with output.
    assert!(
        workflow_runs::transition(
            &mut conn,
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            WorkflowRunState::Running,
            WorkflowRunState::Succeeded,
            None,
            Some(&json!({"issues": 1})),
            true,
        )
        .await
        .expect("finish")
    );
    let finished = workflow_runs::get(&mut conn, "01J9Z8GYB2M3N4P5Q6R7S8T9V0")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(finished.state, WorkflowRunState::Succeeded);
    assert_eq!(finished.output, Some(json!({"issues": 1})));
    assert!(finished.ended_at.is_some());
}

#[tokio::test]
async fn rls_denies_cross_org_access_to_workflow_tables() {
    let (owner_url, mut owner) = fresh_conn().await;
    let db = db_name(&owner_url);

    // Seed one org's rows as the owner, which bypasses row-level security.
    workflows::upsert(
        &mut owner,
        "orga",
        "siege",
        "staging-attack",
        &json!({"project": "siege"}),
        1,
    )
    .await
    .expect("seed workflow");
    workflow_runs::insert(
        &mut owner,
        &NewWorkflowRun {
            id: "01J9Z8GYB2M3N4P5Q6R7S8T9V0".to_owned(),
            org: "orga".to_owned(),
            project: "siege".to_owned(),
            workflow: "staging-attack".to_owned(),
            generation: 1,
            input: Value::Null,
            deadline: None,
            trigger: json!({"kind": "api", "by": "user:a"}),
            principal: "user:a".to_owned(),
            act: None,
        },
    )
    .await
    .expect("seed workflow run");
    approvals::insert(
        &mut owner,
        &NewApproval {
            id: "01J9Z8GYB2M3N4P5Q6R7S8T9V1".to_owned(),
            org: "orga".to_owned(),
            project: "siege".to_owned(),
            workflow_run_id: "01J9Z8GYB2M3N4P5Q6R7S8T9V0".to_owned(),
            step_path: "review".to_owned(),
            title: "review".to_owned(),
            description: None,
            assignees: vec!["user:a".to_owned()],
            form: json!({}),
            decisions: vec!["accept".to_owned()],
            expires_at: None,
        },
    )
    .await
    .expect("seed approval");

    // As the API role in another org, none of those rows are visible, and
    // inserts into another org are refused.
    let api_url = url_for(&owner_url, "daimyo_api", &db);
    let store = Store::connect(&api_url, &owner_url).await.expect("connect");
    let org = daimyo_types::ids::OrgName::new("orgb").unwrap();
    let mut tx = store.org_tx(&org).await.expect("tx");

    assert!(
        workflows::get(&mut tx, "orga", "staging-attack")
            .await
            .expect("get")
            .is_none()
    );
    assert!(
        workflow_runs::get(&mut tx, "01J9Z8GYB2M3N4P5Q6R7S8T9V0")
            .await
            .expect("get")
            .is_none()
    );
    assert!(
        approvals::get(&mut tx, "01J9Z8GYB2M3N4P5Q6R7S8T9V1")
            .await
            .expect("get")
            .is_none()
    );
    assert!(
        timers::list_due(&mut tx, Utc::now() + ChronoDuration::hours(1))
            .await
            .expect("timers")
            .is_empty()
    );

    let denied = workflows::upsert(&mut tx, "orga", "siege", "staging-attack", &json!({}), 1).await;
    assert!(denied.is_err(), "cross-org insert must be denied by RLS");
    tx.rollback().await.expect("rollback");
}

/// A run's step tasks name the revision each task pinned and its content
/// hash, whatever the endpoint resolves to later (§15.3): `eval compare`
/// reads fingerprints from here.
#[tokio::test]
async fn step_tasks_report_the_revision_each_task_pinned() {
    use daimyo_store::{revisions, tasks};
    use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
    use daimyo_types::task::TaskState;

    let (_url, mut conn) = fresh_conn().await;
    let run = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";
    for (id, hash) in [("r-1", "hash-stable"), ("r-2", "hash-canary")] {
        revisions::insert(&mut conn, "seven30", "marrow", id, hash, &json!({}))
            .await
            .expect("revision");
    }
    let mut started = Vec::new();
    for (path, endpoint, revision) in [
        ("evaluate.map[0].taskA", "stable", 1),
        ("evaluate.map[0].taskB", "canary", 2),
    ] {
        let task = TaskId::generate();
        tasks::insert(
            &mut conn,
            &tasks::NewTask {
                id: task.clone(),
                org: OrgName::new("seven30").unwrap(),
                project: ProjectName::new("siege").unwrap(),
                agent: AgentName::new("marrow").unwrap(),
                operation: OperationName::new("shape").unwrap(),
                revision: RevisionId::from_number(revision).unwrap(),
                state: TaskState::Succeeded,
                input: json!({}),
                trigger: json!({"kind": "workflow", "by": "user:alice"}),
                principal: "user:alice".to_owned(),
                act: None,
                deadline: Utc::now() + ChronoDuration::hours(1),
                session_id: None,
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
            },
        )
        .await
        .expect("task");
        workflow_steps::insert(
            &mut conn,
            &NewWorkflowStep {
                workflow_run_id: run.to_owned(),
                org: "seven30".to_owned(),
                step_path: path.to_owned(),
                step_id: path.rsplit('.').next().unwrap().to_owned(),
                step_type: "agent".to_owned(),
                input: None,
                task_id: Some(task.to_string()),
                approval_id: None,
                timer_id: None,
                swarm_id: None,
                endpoint: Some(endpoint.to_owned()),
            },
            1,
        )
        .await
        .expect("step");
        started.push(task.to_string());
    }
    // A step without a task is not listed.
    workflow_steps::insert(
        &mut conn,
        &NewWorkflowStep {
            workflow_run_id: run.to_owned(),
            org: "seven30".to_owned(),
            step_path: "evaluate".to_owned(),
            step_id: "evaluate".to_owned(),
            step_type: "map".to_owned(),
            input: None,
            task_id: None,
            approval_id: None,
            timer_id: None,
            swarm_id: None,
            endpoint: None,
        },
        1,
    )
    .await
    .expect("map step");

    let listed = workflow_steps::list_tasks_by_run(&mut conn, run)
        .await
        .expect("list");
    let seen: Vec<_> = listed
        .iter()
        .map(|task| {
            (
                task.step_path.as_str(),
                task.task_id.as_str(),
                task.endpoint.as_deref(),
                task.revision.as_str(),
                task.content_hash.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        vec![
            (
                "evaluate.map[0].taskA",
                started[0].as_str(),
                Some("stable"),
                "r-1",
                Some("hash-stable"),
            ),
            (
                "evaluate.map[0].taskB",
                started[1].as_str(),
                Some("canary"),
                "r-2",
                Some("hash-canary"),
            ),
        ]
    );
}

#[tokio::test]
async fn recovery_skips_only_known_active_tasks() {
    use daimyo_types::{ids::TaskId, task::TaskState};

    let (_url, mut conn) = fresh_conn().await;
    let id = TaskId::generate();
    sqlx::query(
        "INSERT INTO workflow_steps (workflow_run_id, org_id, step_path, step_id, step_type, state, task_id)
         VALUES ('run','org','build','build','agent','running',$1),
                ('run','org','check','check','script','running',$1),
                ('run','org','done','done','agent','succeeded',$1)",
    )
    .bind(id.as_str()).execute(&mut conn).await.unwrap();
    let candidates = workflow_steps::task_reconcile_candidates;
    assert_eq!(
        candidates(&mut conn).await.unwrap().len(),
        2,
        "missing task must reach the launcher"
    );
    for state in TaskState::ALL {
        sqlx::query(
            "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, trigger, principal, deadline)
             VALUES ($1,'org','project','agent','turn','r1',$2,'{}','{}','user:test',now())
             ON CONFLICT (id) DO UPDATE SET state=excluded.state",
        )
        .bind(id.as_str()).bind(state.to_string()).execute(&mut conn).await.unwrap();
        let count = candidates(&mut conn).await.unwrap().len();
        assert_eq!(count, if state.is_terminal() { 2 } else { 0 }, "{state}");
    }
}
