//! Deleted CRs leave the store (§6.1): their rows go when the delete is
//! watched, and on resync when it was missed.
//!
//! These need the dev stack:
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-config`.
use std::collections::HashSet;

use chrono::{DateTime, TimeZone, Utc};
use rand::SeedableRng;
use rand::rngs::StdRng;
use serde_json::json;

use daimyo_authz::{Action, Authorizer, AuthzContext, AuthzRequest, Resource};
use daimyo_config::{ObjectKey, ResolveError, remove_deleted, resolve_endpoint, resync_deleted};
use daimyo_store::Store;
use daimyo_types::crd::{Agent, Org, Policy, Workflow};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::principal::Principal;

const ORG: &str = "seven30";
const NAMESPACE: &str = "org-seven30";
/// The built-in runner's name (§11.5): no `Agent` CR can use it.
const RUNNER: &str = "workflow-runner";

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
             `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

async fn fresh_store() -> Store {
    let owner = daimyo_store::create_test_database(&base_url())
        .await
        .expect("create test database");
    Store::migrate(&owner).await.expect("migrate");
    Store::connect(&owner, &owner).await.expect("connect")
}

fn key(namespace: Option<&str>, name: &str) -> ObjectKey {
    (namespace.map(str::to_owned), name.to_owned())
}

/// Mirrors policy `name`, created at `created`, with Cedar `text`.
async fn put_policy_created(store: &Store, name: &str, created: DateTime<Utc>, text: &str) {
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::policies::upsert(&mut tx, ORG, name, None, text, created, 1)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

async fn put_policy(store: &Store, name: &str, text: &str) {
    put_policy_created(store, name, Utc::now(), text).await;
}

async fn policy_names(store: &Store) -> Vec<String> {
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::policies::list_by_org(&mut tx, ORG)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.name)
        .collect()
}

/// Mirrors agent `name` with ready revision `r-<revision>` behind `stable`.
async fn put_agent(store: &Store, name: &str, revision: u32) {
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        "marrow",
        name,
        &json!({"project": "marrow"}),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .unwrap();
    let id = format!("r-{revision}");
    daimyo_store::revisions::insert(
        &mut tx,
        ORG,
        name,
        &id,
        &format!("hash-{revision}"),
        &json!({}),
    )
    .await
    .unwrap();
    daimyo_store::revisions::set_ready(&mut tx, ORG, name, &id, true, &json!([]))
        .await
        .unwrap();
    daimyo_store::endpoints::upsert(&mut tx, ORG, name, "stable", &id, None, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

async fn resolve(store: &Store, agent: &str) -> Result<RevisionId, ResolveError> {
    let mut tx = store.engine_tx().await.unwrap();
    resolve_endpoint(&mut tx, ORG, agent, "stable", &mut StdRng::seed_from_u64(7)).await
}

/// Whether the org's mirrored policies let a task invoke `marrow.say`.
async fn task_may_invoke(store: &Store) -> bool {
    let mut tx = store.engine_tx().await.unwrap();
    let policies: Vec<(String, String)> = daimyo_store::policies::list_by_org(&mut tx, ORG)
        .await
        .unwrap()
        .into_iter()
        .map(|row| (row.name, row.text))
        .collect();
    let authorizer = Authorizer::for_org(&policies).expect("the org's policies load");
    let org = OrgName::new(ORG).unwrap();
    let mut request = AuthzRequest {
        principal: Principal::Workload {
            trust: Default::default(),
            org: org.clone(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            workload: daimyo_types::workload::Workload::Task(
                TaskId::new("01J00000000000000000000000").unwrap(),
            ),
            revision: RevisionId::new("r-1").unwrap(),
            act: None,
            swarm: None,
        },
        action: Action::AgentInvoke,
        resource: Resource::Operation {
            org,
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            operation: OperationName::new("say").unwrap(),
        },
        context: AuthzContext::default(),
    };
    request.context.calls = vec!["marrow.say".to_owned()];
    authorizer
        .authorize(store, &request, None)
        .await
        .expect("the decision is audited")
        .allowed
}

#[tokio::test]
async fn a_deleted_policy_no_longer_permits() {
    let store = fresh_store().await;
    put_policy(
        &store,
        "task-invoke",
        r#"permit(principal is Task, action == Action::"agent::invoke", resource is Operation);"#,
    )
    .await;
    assert!(
        task_may_invoke(&store).await,
        "the permit applies while the Policy exists"
    );

    remove_deleted::<Policy>(&store, &key(Some(NAMESPACE), "task-invoke"))
        .await
        .expect("rows removed");
    assert!(policy_names(&store).await.is_empty());
    assert!(
        !task_may_invoke(&store).await,
        "the deleted permit no longer applies"
    );
}

/// Two CRs claiming one `@id` (campaign 2, N-B1): the later CR is left out and
/// the org keeps loading with the rest of its policies.
#[tokio::test]
async fn a_later_policy_with_a_taken_id_is_left_out_and_the_org_still_loads() {
    let store = fresh_store().await;
    put_policy(
        &store,
        "a-first",
        r#"@id("shared") permit(principal is Task, action == Action::"agent::invoke", resource is Operation);"#,
    )
    .await;
    put_policy(
        &store,
        "b-second",
        r#"@id("shared") permit(principal is User, action == Action::"agent::read", resource);"#,
    )
    .await;
    assert!(
        task_may_invoke(&store).await,
        "the earlier CR's permit still applies and the org loads"
    );
}

/// Creation time orders a colliding id before name does: the CR created first
/// keeps the id even though its name sorts after the other CR's.
#[tokio::test]
async fn creation_order_decides_a_taken_id_before_name_does() {
    let store = fresh_store().await;
    let early = Utc.with_ymd_and_hms(2026, 10, 1, 0, 0, 0).unwrap();
    let late = Utc.with_ymd_and_hms(2026, 10, 2, 0, 0, 0).unwrap();
    put_policy_created(
        &store,
        "z-first",
        early,
        r#"@id("shared") permit(principal is Task, action == Action::"agent::invoke", resource is Operation);"#,
    )
    .await;
    put_policy_created(
        &store,
        "a-second",
        late,
        r#"@id("shared") permit(principal is User, action == Action::"agent::read", resource);"#,
    )
    .await;
    assert!(
        task_may_invoke(&store).await,
        "the CR created first keeps the id"
    );
}

#[tokio::test]
async fn a_deleted_agent_is_not_found_and_a_recreated_one_numbers_on() {
    let store = fresh_store().await;
    put_agent(&store, "echo", 1).await;
    assert_eq!(resolve(&store, "echo").await.unwrap().as_str(), "r-1");

    remove_deleted::<Agent>(&store, &key(Some(NAMESPACE), "echo"))
        .await
        .expect("rows removed");
    assert!(
        matches!(resolve(&store, "echo").await, Err(ResolveError::AgentNotFound { agent }) if agent == "echo"),
        "new tasks for a deleted agent are refused as not found"
    );
    let mut tx = store.engine_tx().await.unwrap();
    assert!(
        daimyo_store::agents::get(&mut tx, ORG, "echo")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        daimyo_store::endpoints::list(&mut tx, ORG, "echo")
            .await
            .unwrap()
            .is_empty()
    );
    let kept = daimyo_store::revisions::list(&mut tx, ORG, "echo")
        .await
        .unwrap();
    assert_eq!(kept.len(), 1, "revisions stay for history");
    assert!(
        !kept[0].ready && kept[0].retired_at.is_some(),
        "but retired: {kept:?}"
    );
    assert!(
        kept[0]
            .conditions
            .as_array()
            .unwrap()
            .iter()
            .any(|condition| {
                condition["type"] == "Ready"
                    && condition["status"] == "False"
                    && condition["reason"] == daimyo_store::mirror::AGENT_DELETED
            }),
        "{kept:?}"
    );

    // Created again, the agent's next revision is not a reused id.
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        "marrow",
        "echo",
        &json!({"project": "marrow"}),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .unwrap();
    assert_eq!(
        daimyo_store::agents::alloc_revision_number(&mut tx, ORG, "echo")
            .await
            .unwrap(),
        2
    );
    // The recreated agent's endpoint pinning the old r-1 resolves nothing.
    daimyo_store::endpoints::upsert(&mut tx, ORG, "echo", "stable", "r-1", None, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(
        matches!(
            resolve(&store, "echo").await,
            Err(ResolveError::NotReady { .. })
        ),
        "a retired revision never resolves"
    );
}

#[tokio::test]
async fn resync_removes_objects_deleted_while_unwatched() {
    let store = fresh_store().await;
    put_policy(&store, "kept", "permit(principal, action, resource);").await;
    put_policy(&store, "missed", "permit(principal, action, resource);").await;
    put_agent(&store, "kept", 1).await;
    put_agent(&store, "missed", 1).await;
    let mut tx = store.engine_tx().await.unwrap();
    for org in [ORG, "gone"] {
        daimyo_store::orgs::upsert(&mut tx, org, &json!({}), 1)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();

    // The relist holds `kept` (and an object outside org namespaces, which
    // the store never mirrors).
    let live: HashSet<ObjectKey> = [key(Some(NAMESPACE), "kept"), key(Some("default"), "x")].into();
    let removed = resync_deleted::<Policy>(&store, &live).await.unwrap();
    assert_eq!(removed, [(ORG.to_owned(), "missed".to_owned())]);
    assert_eq!(policy_names(&store).await, ["kept"]);

    let removed = resync_deleted::<Agent>(&store, &live).await.unwrap();
    assert_eq!(removed, [(ORG.to_owned(), "missed".to_owned())]);
    assert!(resolve(&store, "kept").await.is_ok());
    assert!(matches!(
        resolve(&store, "missed").await,
        Err(ResolveError::AgentNotFound { .. })
    ));

    let orgs: HashSet<ObjectKey> = [key(None, ORG)].into();
    let removed = resync_deleted::<Org>(&store, &orgs).await.unwrap();
    assert_eq!(removed, [("gone".to_owned(), "gone".to_owned())]);
    let mut tx = store.engine_tx().await.unwrap();
    let left: Vec<String> = daimyo_store::orgs::list(&mut tx)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.org_id)
        .collect();
    assert_eq!(left, [ORG]);

    // A second resync over the same list removes nothing.
    assert!(
        resync_deleted::<Policy>(&store, &live)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn resync_keeps_the_rows_no_cr_owns() {
    let store = fresh_store().await;
    let mut tx = store.engine_tx().await.unwrap();
    // Mirrored Workflow CRs: one still declared, one deleted while unwatched.
    daimyo_store::workflows::upsert(&mut tx, ORG, "marrow", "kept", &json!({}), 1)
        .await
        .unwrap();
    daimyo_store::workflows::upsert(&mut tx, ORG, "marrow", "missed", &json!({}), 1)
        .await
        .unwrap();
    // A script run's ad-hoc workflow: no CR names it (§11.5).
    daimyo_store::workflows::insert_new(&mut tx, ORG, "marrow", "adhoc", &json!({}), 1)
        .await
        .unwrap();
    // The built-in runner: no Agent CR names it (§11.5).
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        "platform",
        RUNNER,
        &json!({"project": "platform"}),
        1,
        daimyo_store::mirror::Origin::Platform,
    )
    .await
    .unwrap();
    // A mirrored Agent whose CR is gone.
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        "marrow",
        "missed-agent",
        &json!({"project": "marrow"}),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let live: HashSet<ObjectKey> = [key(Some(NAMESPACE), "kept")].into();
    let removed = resync_deleted::<Workflow>(&store, &live).await.unwrap();
    assert_eq!(removed, [(ORG.to_owned(), "missed".to_owned())]);
    // A deleted CR's event names the ad-hoc row's name too: it removes nothing
    // the API wrote.
    remove_deleted::<Workflow>(&store, &key(Some(NAMESPACE), "adhoc"))
        .await
        .unwrap();
    let mut tx = store.engine_tx().await.unwrap();
    let left: Vec<String> = daimyo_store::workflows::list_by_org(&mut tx, ORG)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.name)
        .collect();
    assert_eq!(left, ["adhoc", "kept"]);
    tx.commit().await.unwrap();

    let removed = resync_deleted::<Agent>(&store, &HashSet::new())
        .await
        .unwrap();
    assert_eq!(removed, [(ORG.to_owned(), "missed-agent".to_owned())]);
    remove_deleted::<Agent>(&store, &key(Some(NAMESPACE), RUNNER))
        .await
        .unwrap();
    let mut tx = store.engine_tx().await.unwrap();
    assert!(
        daimyo_store::agents::get(&mut tx, ORG, RUNNER)
            .await
            .unwrap()
            .is_some(),
        "the built-in runner's row survives a relist and a CR delete"
    );
    tx.commit().await.unwrap();
}

fn schedule(name: &str, uid: &str, operation: &str) -> daimyo_types::crd::Schedule {
    let spec: daimyo_types::crd::ScheduleResourceSpec = serde_json::from_value(json!({
        "project": "marrow",
        "target": {"agent": "echo", "operation": operation},
        "cron": "0 * * * *",
        "input": {"topic": "notes"}
    }))
    .unwrap();
    let mut schedule = daimyo_types::crd::Schedule::new(name, spec);
    schedule.metadata.namespace = Some(NAMESPACE.into());
    schedule.metadata.uid = Some(uid.into());
    schedule
}

async fn seed_operation(store: &Store, agent: &str, operations: serde_json::Value) {
    put_agent(store, agent, 1).await;
    let mut tx = store.engine_tx().await.unwrap();
    sqlx::query(
        "UPDATE revisions SET compiled = $1 WHERE org_id = $2 AND agent = $3 AND id = 'r-1'",
    )
    .bind(json!({"operations": operations}))
    .bind(ORG)
    .bind(agent)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn schedule_resource_mirrors_the_resolved_operation() {
    let store = fresh_store().await;
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    let conditions = daimyo_config::reconcile_schedule(
        &store,
        &OrgName::new(ORG).unwrap(),
        &schedule("hourly", "uid-1", "ask"),
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(conditions[0].status, "True", "{conditions:?}");
    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::schedules::get(
        &mut tx,
        ORG,
        daimyo_store::schedules::KIND_AGENT,
        "echo",
        "hourly",
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(row.source, "resource");
    assert_eq!(row.operation.as_deref(), Some("ask"));
    assert_eq!(row.input_json.unwrap()["topic"], "notes");
    assert!(row.target_ready);
}

#[tokio::test]
async fn schedule_resource_keeps_a_missing_target_unready() {
    let store = fresh_store().await;
    let conditions = daimyo_config::reconcile_schedule(
        &store,
        &OrgName::new(ORG).unwrap(),
        &schedule("hourly", "uid-1", "ask"),
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(conditions[0].reason, daimyo_config::TARGET_NOT_FOUND);
    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::schedules::get(
        &mut tx,
        ORG,
        daimyo_store::schedules::KIND_AGENT,
        "echo",
        "hourly",
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!row.target_ready);
}

#[tokio::test]
async fn schedule_resource_disables_an_invalid_update() {
    let store = fresh_store().await;
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    let org = OrgName::new(ORG).unwrap();
    daimyo_config::reconcile_schedule(
        &store,
        &org,
        &schedule("hourly", "uid-1", "ask"),
        Utc::now(),
    )
    .await
    .unwrap();
    let mut invalid = schedule("hourly", "uid-1", "ask");
    invalid.spec.cron = "not a cron".into();
    let conditions = daimyo_config::reconcile_schedule(&store, &org, &invalid, Utc::now())
        .await
        .unwrap();
    assert_eq!(conditions[0].reason, daimyo_config::SCHEDULE_INVALID);
    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::schedules::get(
        &mut tx,
        ORG,
        daimyo_store::schedules::KIND_AGENT,
        "echo",
        "hourly",
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        !row.target_ready,
        "an invalid update stops the previous fire"
    );
    tx.commit().await.unwrap();
    assert_no_schedule_fire(&store).await;
}

#[tokio::test]
async fn schedule_resource_refuses_a_nested_name_collision() {
    let store = fresh_store().await;
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::schedules::replace_owner(
        &mut tx,
        ORG,
        daimyo_store::schedules::KIND_AGENT,
        "echo",
        "marrow",
        &[daimyo_store::schedules::NewSchedule {
            memory: serde_json::json!([]),
            name: "hourly".into(),
            cron: "0 * * * *".into(),
            timezone: "UTC".into(),
            input: None,
            operation: Some("ask".into()),
            endpoint: None,
            overlap: "skip".into(),
            jitter_secs: 0,
            next_fire_at: Utc::now(),
        }],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let conditions = daimyo_config::reconcile_schedule(
        &store,
        &OrgName::new(ORG).unwrap(),
        &schedule("hourly", "uid-1", "ask"),
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(conditions[0].reason, daimyo_config::SCHEDULE_CONFLICT);
    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::schedules::get(
        &mut tx,
        ORG,
        daimyo_store::schedules::KIND_AGENT,
        "echo",
        "hourly",
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(row.source, "spec", "the nested definition is left in place");
}

#[tokio::test]
async fn schedule_resource_marks_a_removed_operation_not_ready() {
    let store = fresh_store().await;
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    let org = OrgName::new(ORG).unwrap();
    daimyo_config::reconcile_schedule(
        &store,
        &org,
        &schedule("hourly", "uid-1", "ask"),
        Utc::now(),
    )
    .await
    .unwrap();
    seed_operation(&store, "echo", json!([{"name": "other"}])).await;
    let conditions = daimyo_config::reconcile_schedule(
        &store,
        &org,
        &schedule("hourly", "uid-1", "ask"),
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(conditions[0].reason, daimyo_config::TARGET_NOT_FOUND);
    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::schedules::get(
        &mut tx,
        ORG,
        daimyo_store::schedules::KIND_AGENT,
        "echo",
        "hourly",
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!row.target_ready);
    tx.commit().await.unwrap();
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    let recovered = daimyo_config::reconcile_schedule(
        &store,
        &org,
        &schedule("hourly", "uid-1", "ask"),
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(recovered[0].status, "True", "{recovered:?}");
    assert!(schedule_row(&store, "echo", "hourly").await.target_ready);
}

#[tokio::test]
async fn schedule_resource_rejects_a_target_in_another_project() {
    let store = fresh_store().await;
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    let mut other = schedule("hourly", "uid-1", "ask");
    other.spec.project = daimyo_types::ids::ProjectName::new("other").unwrap();
    let conditions =
        daimyo_config::reconcile_schedule(&store, &OrgName::new(ORG).unwrap(), &other, Utc::now())
            .await
            .unwrap();
    assert_eq!(conditions[0].reason, daimyo_config::TARGET_NOT_FOUND);
}

async fn schedule_row(
    store: &Store,
    owner: &str,
    name: &str,
) -> daimyo_store::schedules::ScheduleRow {
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::schedules::get(&mut tx, ORG, "agent", owner, name)
        .await
        .unwrap()
        .unwrap()
}

async fn assert_no_schedule_fire(store: &Store) {
    let mut tx = store.engine_tx().await.unwrap();
    let due =
        daimyo_store::schedules::claim_due(&mut tx, Utc::now() + chrono::Duration::days(1), 100)
            .await
            .unwrap();
    assert!(
        due.is_empty(),
        "unavailable definitions must not be claimed: {due:?}"
    );
}

#[tokio::test]
async fn schedule_resource_recovers_after_target_delete_and_recreate() {
    let store = fresh_store().await;
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    let org = OrgName::new(ORG).unwrap();
    let resource = schedule("hourly", "uid-1", "ask");
    let now = Utc::now();
    daimyo_config::reconcile_schedule(&store, &org, &resource, now)
        .await
        .unwrap();
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::schedules::set_paused(&mut tx, ORG, "agent", "echo", "hourly", true, now)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    remove_deleted::<Agent>(&store, &key(Some(NAMESPACE), "echo"))
        .await
        .unwrap();
    let missing = daimyo_config::reconcile_schedule(&store, &org, &resource, now)
        .await
        .unwrap();
    assert_eq!(missing[0].r#type, "Ready");
    assert_eq!(missing[0].status, "False");
    assert_eq!(missing[0].reason, daimyo_config::TARGET_NOT_FOUND);
    let retained = schedule_row(&store, "echo", "hourly").await;
    assert_eq!(retained.source, "resource");
    assert!(!retained.target_ready);
    assert!(retained.paused);
    assert_no_schedule_fire(&store).await;

    put_agent(&store, "echo", 2).await;
    let mut tx = store.engine_tx().await.unwrap();
    sqlx::query(
        "UPDATE revisions SET compiled = $1 WHERE org_id = $2 AND agent = 'echo' AND id = 'r-2'",
    )
    .bind(json!({"operations": [{"name": "ask"}]}))
    .bind(ORG)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let later = now + chrono::Duration::hours(2);
    let recovered = daimyo_config::reconcile_schedule(&store, &org, &resource, later)
        .await
        .unwrap();
    assert_eq!(recovered[0].status, "True", "{recovered:?}");
    let restored = schedule_row(&store, "echo", "hourly").await;
    assert!(restored.target_ready);
    assert!(
        restored.paused,
        "target recovery must not resume an operator pause"
    );
    assert!(
        restored.next_fire_at > later,
        "recovery must not replay overdue slots"
    );
}

#[tokio::test]
async fn schedule_resource_checks_the_endpoint_revision_and_its_health() {
    let store = fresh_store().await;
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    let org = OrgName::new(ORG).unwrap();
    let resource = schedule("hourly", "uid-1", "ask");
    daimyo_config::reconcile_schedule(&store, &org, &resource, Utc::now())
        .await
        .unwrap();
    put_agent(&store, "echo", 2).await;
    // The newest agent/revision still has ask, but stable now points to r-1 without it.
    let mut tx = store.engine_tx().await.unwrap();
    sqlx::query(
        "UPDATE revisions SET compiled = $1 WHERE org_id = $2 AND agent = 'echo' AND id = 'r-2'",
    )
    .bind(json!({"operations": [{"name": "ask"}]}))
    .bind(ORG)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE revisions SET compiled = $1 WHERE org_id = $2 AND agent = 'echo' AND id = 'r-1'",
    )
    .bind(json!({"operations": [{"name": "other"}]}))
    .bind(ORG)
    .execute(&mut *tx)
    .await
    .unwrap();
    daimyo_store::endpoints::upsert(&mut tx, ORG, "echo", "stable", "r-1", None, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let missing = daimyo_config::reconcile_schedule(&store, &org, &resource, Utc::now())
        .await
        .unwrap();
    assert_eq!(missing[0].reason, daimyo_config::TARGET_NOT_FOUND);
    assert!(!schedule_row(&store, "echo", "hourly").await.target_ready);
    assert_no_schedule_fire(&store).await;

    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::endpoints::upsert(&mut tx, ORG, "echo", "stable", "r-2", None, None)
        .await
        .unwrap();
    daimyo_store::revisions::set_ready(&mut tx, ORG, "echo", "r-2", false, &json!([]))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let unhealthy = daimyo_config::reconcile_schedule(&store, &org, &resource, Utc::now())
        .await
        .unwrap();
    assert_eq!(unhealthy[0].reason, daimyo_config::TARGET_NOT_READY);
    assert!(!schedule_row(&store, "echo", "hourly").await.target_ready);
    assert_no_schedule_fire(&store).await;
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::revisions::set_ready(&mut tx, ORG, "echo", "r-2", true, &json!([]))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let recovered = daimyo_config::reconcile_schedule(&store, &org, &resource, Utc::now())
        .await
        .unwrap();
    assert_eq!(recovered[0].status, "True", "{recovered:?}");
}

#[tokio::test]
async fn schedule_resource_stale_delete_and_completed_relist_are_source_safe() {
    use daimyo_types::crd::Schedule;
    let store = fresh_store().await;
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    let org = OrgName::new(ORG).unwrap();
    let current = schedule("hourly", "uid-new", "ask");
    daimyo_config::reconcile_schedule(&store, &org, &current, Utc::now())
        .await
        .unwrap();
    daimyo_config::remove_deleted_with_uid::<Schedule>(
        &store,
        &key(Some(NAMESPACE), "hourly"),
        Some("uid-old"),
    )
    .await
    .unwrap();
    assert_eq!(
        schedule_row(&store, "echo", "hourly")
            .await
            .resource_uid
            .as_deref(),
        Some("uid-new")
    );
    let live = [key(Some(NAMESPACE), "hourly")].into();
    assert!(
        resync_deleted::<Schedule>(&store, &live)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        resync_deleted::<Schedule>(&store, &HashSet::new())
            .await
            .unwrap(),
        [(ORG.to_owned(), "hourly".to_owned())]
    );
    let mut tx = store.engine_tx().await.unwrap();
    assert!(
        daimyo_store::schedules::get(&mut tx, ORG, "agent", "echo", "hourly")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        daimyo_store::agents::get(&mut tx, ORG, "echo")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn schedule_resource_colliding_retarget_disables_only_its_previous_definition() {
    let store = fresh_store().await;
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    seed_operation(&store, "other", json!([{"name": "ask"}])).await;
    let org = OrgName::new(ORG).unwrap();
    let mut resource = schedule("hourly", "uid-1", "ask");
    daimyo_config::reconcile_schedule(&store, &org, &resource, Utc::now())
        .await
        .unwrap();
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::schedules::replace_owner(
        &mut tx,
        ORG,
        "agent",
        "other",
        "marrow",
        &[daimyo_store::schedules::NewSchedule {
            memory: serde_json::json!([]),
            name: "hourly".into(),
            cron: "0 * * * *".into(),
            timezone: "UTC".into(),
            input: None,
            operation: Some("ask".into()),
            endpoint: None,
            overlap: "skip".into(),
            jitter_secs: 0,
            next_fire_at: Utc::now(),
        }],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    resource.spec.target.agent = AgentName::new("other").unwrap();
    let collision = daimyo_config::reconcile_schedule(&store, &org, &resource, Utc::now())
        .await
        .unwrap();
    assert_eq!(collision[0].reason, daimyo_config::SCHEDULE_CONFLICT);
    assert!(!schedule_row(&store, "echo", "hourly").await.target_ready);
    let nested = schedule_row(&store, "other", "hourly").await;
    assert_eq!(nested.source, "spec");
    assert!(nested.target_ready);
    let mut tx = store.engine_tx().await.unwrap();
    let due =
        daimyo_store::schedules::claim_due(&mut tx, Utc::now() + chrono::Duration::days(1), 10)
            .await
            .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].owner, "other");
    assert_eq!(
        due[0].source, "spec",
        "the colliding nested definition remains independently runnable"
    );
}

#[tokio::test]
async fn schedule_resource_resolves_target_only_after_the_definition_lock() {
    let store = fresh_store().await;
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    let mut deleting = store.engine_tx().await.unwrap();
    daimyo_store::schedules::lock_config(&mut deleting, ORG)
        .await
        .unwrap();
    let reconciling_store = store.share();
    let mut reconciliation = tokio::spawn(async move {
        daimyo_config::reconcile_schedule(
            &reconciling_store,
            &OrgName::new(ORG).unwrap(),
            &schedule("hourly", "uid-1", "ask"),
            Utc::now(),
        )
        .await
        .unwrap()
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut reconciliation)
            .await
            .is_err(),
        "reconciliation waits for the in-flight definition transaction"
    );
    daimyo_store::mirror::delete(
        &mut deleting,
        daimyo_store::mirror::MirroredKind::Agent,
        ORG,
        "echo",
    )
    .await
    .unwrap();
    deleting.commit().await.unwrap();
    let conditions = reconciliation.await.unwrap();
    assert_eq!(conditions[0].reason, daimyo_config::TARGET_NOT_FOUND);
    assert!(!schedule_row(&store, "echo", "hourly").await.target_ready);
    assert_no_schedule_fire(&store).await;
}

#[tokio::test]
async fn schedule_resource_checks_all_and_only_selectable_endpoint_revisions() {
    let store = fresh_store().await;
    seed_operation(&store, "echo", json!([{"name": "ask"}])).await;
    put_agent(&store, "echo", 2).await;
    let org = OrgName::new(ORG).unwrap();
    let resource = schedule("hourly", "uid-1", "ask");
    // weight, stable serves ask, stable ready, canary serves ask, canary ready, reason
    for (weight, stable_op, stable_ready, canary_op, canary_ready, expected) in [
        (50, true, true, false, true, daimyo_config::TARGET_NOT_FOUND),
        (50, false, true, true, true, daimyo_config::TARGET_NOT_FOUND),
        (0, true, true, false, true, daimyo_config::SCHEDULE_READY),
        (
            100,
            true,
            true,
            false,
            true,
            daimyo_config::TARGET_NOT_FOUND,
        ),
        (50, true, true, false, false, daimyo_config::SCHEDULE_READY),
        (100, false, false, true, true, daimyo_config::SCHEDULE_READY),
        (50, true, false, true, true, daimyo_config::TARGET_NOT_READY),
        (100, false, true, true, true, daimyo_config::SCHEDULE_READY),
    ] {
        let mut tx = store.engine_tx().await.unwrap();
        for (revision, serves, ready) in [
            ("r-1", stable_op, stable_ready),
            ("r-2", canary_op, canary_ready),
        ] {
            sqlx::query("UPDATE revisions SET compiled = $1 WHERE org_id = $2 AND agent = 'echo' AND id = $3")
                .bind(json!({"operations": [{"name": if serves {"ask"} else {"other"}}]}))
                .bind(ORG).bind(revision).execute(&mut *tx).await.unwrap();
            daimyo_store::revisions::set_ready(&mut tx, ORG, "echo", revision, ready, &json!([]))
                .await
                .unwrap();
        }
        daimyo_store::endpoints::upsert(
            &mut tx,
            ORG,
            "echo",
            "stable",
            "r-1",
            Some("r-2"),
            Some(weight),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let conditions = daimyo_config::reconcile_schedule(&store, &org, &resource, Utc::now())
            .await
            .unwrap();
        assert_eq!(
            conditions[0].reason, expected,
            "weight={weight} stable=({stable_op},{stable_ready}) canary=({canary_op},{canary_ready}): {conditions:?}"
        );
        assert_eq!(
            schedule_row(&store, "echo", "hourly").await.target_ready,
            expected == daimyo_config::SCHEDULE_READY
        );
        if expected != daimyo_config::SCHEDULE_READY {
            assert_no_schedule_fire(&store).await;
        }
    }
}
