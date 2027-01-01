//! Real PostgreSQL integration tests for migration 0175, `event_subscriptions`,
//! `observation_findings`, named `session_alarm` timers, and P2 `machine_continuation`.

use chrono::{Duration as ChronoDuration, Utc};
use daimyo_store::{
    create_test_database, event_subscriptions, machine_continuation, machine_triggers, machines,
    timers,
};
use serde_json::json;

struct TestCtx {
    store: daimyo_store::Store,
}

fn role_url(db_url: &str, role: &str) -> String {
    let (scheme, rest) = db_url.split_once("://").expect("scheme");
    let (creds, tail) = rest.split_once('@').expect("creds");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    format!("{scheme}://{role}:{password}@{tail}")
}

async fn setup_db() -> TestCtx {
    let url = std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL");
    let db_url = create_test_database(&url).await.expect("test db");
    let store = daimyo_store::Store::connect(
        &role_url(&db_url, "daimyo_api"),
        &role_url(&db_url, "daimyo_engine"),
    )
    .await
    .expect("connect store");
    TestCtx { store }
}

async fn seed_org_and_project(conn: &mut sqlx::PgConnection, org: &str, project: &str) {
    sqlx::query("INSERT INTO orgs (org_id, spec) VALUES ($1, '{}'::jsonb) ON CONFLICT DO NOTHING")
        .bind(org)
        .execute(&mut *conn)
        .await
        .expect("insert org");
    sqlx::query(
        "INSERT INTO projects (org_id, name, spec) VALUES ($1, $2, '{}'::jsonb) ON CONFLICT DO NOTHING",
    )
    .bind(org)
    .bind(project)
    .execute(&mut *conn)
    .await
    .expect("insert project");
}

async fn seed_machine_instance(
    conn: &mut sqlx::PgConnection,
    id: &str,
    org: &str,
    project: &str,
    host_kind: &str,
    host_id: &str,
    transitions: i64,
) {
    sqlx::query(
        "INSERT INTO machine_instances ( \
            id, org_id, project, host_kind, host_id, def, def_hash, snapshot, state, status, \
            ceiling, principal, roles, next_seq, journal_seq, needs_pump \
         ) VALUES ($1,$2,$3,$4,$5,$6,'hash',$7,'watch','active','{}'::jsonb,'{}'::jsonb,'{}'::jsonb,1,1,false)",
    )
    .bind(id)
    .bind(org)
    .bind(project)
    .bind(host_kind)
    .bind(host_id)
    .bind(json!({"version": 2, "maxTransitions": 100}))
    .bind(json!({"state": "watch", "visit": 1, "transitions": transitions, "data": {}, "input": null}))
    .execute(&mut *conn)
    .await
    .expect("insert machine");
}

#[tokio::test]
async fn migration_0175_retry_policy_and_fixed_probe_schedule() {
    let db = setup_db().await;
    let mut conn = db.store.engine_conn().await.unwrap();
    seed_org_and_project(&mut conn, "acme", "core").await;
    seed_machine_instance(&mut conn, "inst1", "acme", "core", "session", "sess1", 0).await;

    // 1. readOnly MCP call classified as 'safe'.
    let safe_policy: String = sqlx::query_scalar(
        "INSERT INTO machine_effects (instance_id, org_id, journal_seq, ordinal, effect, status) \
         VALUES ('inst1','acme',1,1,$1,'pending') RETURNING retry_policy",
    )
    .bind(json!({
        "effect": "call",
        "readOnly": true,
        "every": {"after": 30, "cap": 300, "fixed": true},
        "request": {"grant": "status", "tool": "get_state"}
    }))
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(safe_policy, "safe");

    // 2. Unclassified MCP call remains 'reconcile'.
    let unsafe_policy: String = sqlx::query_scalar(
        "INSERT INTO machine_effects (instance_id, org_id, journal_seq, ordinal, effect, status) \
         VALUES ('inst1','acme',1,2,$1,'pending') RETURNING retry_policy",
    )
    .bind(json!({
        "effect": "call",
        "request": {"grant": "status", "tool": "mutate_state"}
    }))
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(unsafe_policy, "reconcile");

    // 3. Fixed-cadence `every` trigger schedules exactly `after` seconds (no jitter/backoff).
    let delta_secs: f64 = sqlx::query_scalar(
        "UPDATE machine_effects \
         SET status = 'applied', \
             effect = jsonb_set(effect, '{every,round}', '5'::jsonb) \
         WHERE instance_id = 'inst1' AND journal_seq = 1 AND ordinal = 1 \
         RETURNING EXTRACT(EPOCH FROM (probe_at - now()))::float8",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert!(
        (29.0..=31.0).contains(&delta_secs),
        "expected fixed ~30s probe delay even at round=5, got {delta_secs}"
    );
}

#[tokio::test]
async fn event_subscriptions_fencing_dedup_and_monotonic_findings() {
    let db = setup_db().await;
    let mut conn = db.store.engine_conn().await.unwrap();
    seed_org_and_project(&mut conn, "acme", "core").await;

    let owner = json!({"kind": "user", "org": "acme", "id": "alice", "groups": []});
    let src1 =
        json!({"kind": "native", "event": "approval.events", "org": "acme", "assignee": "me"});
    let target = json!({"agent": "ops"});
    let key = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &src1,
        "finding_only",
        "incremental",
    );

    let created = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "sub1",
            org_id: "acme",
            project: "core",
            name: "approvals",
            owner_sub: "user:alice",
            owner_principal: &owner,
            created_by: "user:alice",
            target_kind: "finding_only",
            target_ref: &target,
            target_ref_key: "ops",
            source: &src1,
            reader_key: &key,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now()),
            expected_revision: None,
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 10,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    let _row = match created {
        event_subscriptions::UpsertResult::Saved { row, created } => {
            assert!(created);
            assert_eq!(row.generation, 1);
            assert_eq!(row.revision, 1);
            row
        }
        other => panic!("expected saved, got {other:?}"),
    };

    // Stale expected_revision fails with RevisionConflict.
    let conflict = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "sub2",
            org_id: "acme",
            project: "core",
            name: "approvals",
            owner_sub: "user:alice",
            owner_principal: &owner,
            created_by: "user:alice",
            target_kind: "finding_only",
            target_ref: &target,
            target_ref_key: "ops",
            source: &src1,
            reader_key: &key,
            filter: Some("true"),
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now()),
            expected_revision: Some(99),
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 10,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        conflict,
        event_subscriptions::UpsertResult::RevisionConflict { actual: 1 }
    ));

    // Replacing source bumps generation and fences old generation.
    let src2 = json!({"kind": "native", "event": "approval.events", "org": "acme"});
    let key2 = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &src2,
        "finding_only",
        "incremental",
    );
    let replaced = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "sub3",
            org_id: "acme",
            project: "core",
            name: "approvals",
            owner_sub: "user:alice",
            owner_principal: &owner,
            created_by: "user:alice",
            target_kind: "finding_only",
            target_ref: &target,
            target_ref_key: "ops",
            source: &src2,
            reader_key: &key2,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now()),
            expected_revision: Some(1),
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 10,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    let row2 = match replaced {
        event_subscriptions::UpsertResult::Saved { row, created } => {
            assert!(!created);
            assert_eq!(row.generation, 2);
            assert_eq!(row.revision, 2);
            row
        }
        other => panic!("expected saved, got {other:?}"),
    };
    assert!(
        !event_subscriptions::is_fenced_live(&mut conn, &row2.id, 1)
            .await
            .unwrap()
    );
    assert!(
        event_subscriptions::is_fenced_live(&mut conn, &row2.id, 2)
            .await
            .unwrap()
    );

    // Delivery dedup within same generation.
    let t0 = Utc::now();
    assert!(
        event_subscriptions::record_delivery_once(
            &mut conn,
            "acme",
            &row2.id,
            2,
            "src",
            "ev-1",
            t0,
            "delivered",
            None,
            None
        )
        .await
        .unwrap()
    );
    assert!(
        !event_subscriptions::record_delivery_once(
            &mut conn,
            "acme",
            &row2.id,
            2,
            "src",
            "ev-1",
            t0,
            "delivered",
            None,
            None
        )
        .await
        .unwrap()
    );

    // Keyed findings: open -> same payload keeps rev 1 -> resolved rev 2 -> older open ignored!
    let refs = json!([]);
    let p_open = json!({"state": "open"});
    let p_res = json!({"state": "resolved"});
    let out1 = event_subscriptions::upsert_finding(
        &mut conn,
        "acme",
        "core",
        "user:alice",
        &row2.id,
        "approval:a1",
        "approvals/a1",
        "open",
        "d1",
        &p_open,
        &refs,
        t0,
    )
    .await
    .unwrap();
    assert!(
        matches!(out1, event_subscriptions::FindingUpsertOutcome::Changed(r) if r.revision == 1)
    );

    let out_dup = event_subscriptions::upsert_finding(
        &mut conn,
        "acme",
        "core",
        "user:alice",
        &row2.id,
        "approval:a1",
        "approvals/a1",
        "open",
        "d1",
        &p_open,
        &refs,
        t0 + ChronoDuration::seconds(5),
    )
    .await
    .unwrap();
    assert!(
        matches!(out_dup, event_subscriptions::FindingUpsertOutcome::Unchanged(r) if r.revision == 1)
    );

    let out_res = event_subscriptions::upsert_finding(
        &mut conn,
        "acme",
        "core",
        "user:alice",
        &row2.id,
        "approval:a1",
        "approvals/a1",
        "resolved",
        "d2",
        &p_res,
        &refs,
        t0 + ChronoDuration::seconds(10),
    )
    .await
    .unwrap();
    assert!(
        matches!(out_res, event_subscriptions::FindingUpsertOutcome::Changed(r) if r.revision == 2 && r.state == "resolved")
    );

    // Out-of-order replay with older timestamp MUST NOT reopen resolved finding.
    let out_stale = event_subscriptions::upsert_finding(
        &mut conn,
        "acme",
        "core",
        "user:alice",
        &row2.id,
        "approval:a1",
        "approvals/a1",
        "open",
        "d1",
        &p_open,
        &refs,
        t0 + ChronoDuration::seconds(2),
    )
    .await
    .unwrap();
    assert!(
        matches!(out_stale, event_subscriptions::FindingUpsertOutcome::Unchanged(r) if r.state == "resolved" && r.revision == 2)
    );

    // Delete fences generation.
    assert!(
        event_subscriptions::delete(&mut conn, &row2.id)
            .await
            .unwrap()
    );
    assert!(
        !event_subscriptions::is_fenced_live(&mut conn, &row2.id, 2)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn named_session_alarms_replace_and_cancel() {
    let db = setup_db().await;
    let mut conn = db.store.engine_conn().await.unwrap();
    seed_org_and_project(&mut conn, "acme", "core").await;

    let due1 = Utc::now() + ChronoDuration::minutes(10);
    let due2 = Utc::now() + ChronoDuration::hours(6);
    let (_, replaced1) = timers::upsert_named_session_alarm(
        &mut conn,
        "01A",
        "acme",
        due1,
        "sess1",
        "followup",
        &json!({"message": "first"}),
    )
    .await
    .unwrap();
    assert!(!replaced1);

    let (row2, replaced2) = timers::upsert_named_session_alarm(
        &mut conn,
        "01B",
        "acme",
        due2,
        "sess1",
        "followup",
        &json!({"message": "second"}),
    )
    .await
    .unwrap();
    assert!(replaced2);
    assert_eq!(row2.id, "01B");
    assert_eq!(
        timers::count_open_session_alarms(&mut conn, "sess1")
            .await
            .unwrap(),
        1
    );
    assert!(
        timers::cancel_session_alarm_by_name(&mut conn, "sess1", "followup")
            .await
            .unwrap()
    );
    assert_eq!(
        timers::count_open_session_alarms(&mut conn, "sess1")
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn machine_continuation_transfers_state_fences_predecessor_and_keeps_budgets() {
    let db = setup_db().await;
    let mut conn = db.store.engine_conn().await.unwrap();
    seed_org_and_project(&mut conn, "acme", "core").await;
    seed_machine_instance(&mut conn, "pred", "acme", "core", "session", "s-pred", 42).await;

    // Seed pending inbox item, alarm, machine trigger, and linked event_subscription.
    machines::deliver(
        &mut conn,
        "pred",
        "acme",
        &machines::NewItem {
            id: "inb1".into(),
            kind: "external".into(),
            name: Some("watch".into()),
            payload: json!({"ok": true}),
            author_kind: "service".into(),
            trust: "external".into(),
            sender: Some("obs".into()),
            hop: 0,
            dedupe_key: Some("k1".into()),
        },
    )
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO machine_timers (instance_id, name, org_id, kind, due_at, payload) \
         VALUES ('pred','recheck','acme','alarm',now() + interval '1 hour','{}'::jsonb)",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let src = json!({"kind": "native", "event": "approval.events", "org": "acme"});
    let owner = json!({"kind": "user", "org": "acme", "id": "alice", "groups": []});
    machine_triggers::put_extended(
        &mut conn,
        "acme",
        "pred",
        "watch",
        "",
        Some(&src),
        None,
        None,
        None,
        Some(&owner),
        "user:alice",
        32,
    )
    .await
    .unwrap();
    let key = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &src,
        "session_machine",
        "incremental",
    );
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "esub1",
            org_id: "acme",
            project: "core",
            name: "watch",
            owner_sub: "user:alice",
            owner_principal: &owner,
            created_by: "user:alice",
            target_kind: "session_machine",
            target_ref: &json!({"instanceId": "pred", "sessionId": "s-pred"}),
            target_ref_key: "pred",
            source: &src,
            reader_key: &key,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now()),
            expected_revision: None,
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 100,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();

    // Exhausted budget rejected.
    let exhausted = machine_continuation::continue_atomic(
        &mut conn,
        &machine_continuation::ContinueMachineParams {
            predecessor_id: "pred",
            successor_id: "succ-bad",
            host_kind: "session",
            host_id: "s-bad",
            def: &json!({"version": 2, "maxTransitions": 10}),
            def_hash: "hash",
            revision: None,
            ceiling: &json!({}),
            principal: &owner,
            lifetime_at: None,
            successor_max_transitions: 10,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        exhausted,
        machine_continuation::ContinueOutcome::BudgetExhausted {
            spent: 42,
            limit: 10
        }
    );

    // Valid continuation transfers everything and fences predecessor.
    let ok = machine_continuation::continue_atomic(
        &mut conn,
        &machine_continuation::ContinueMachineParams {
            predecessor_id: "pred",
            successor_id: "succ",
            host_kind: "session",
            host_id: "s-succ",
            def: &json!({"version": 2, "maxTransitions": 100}),
            def_hash: "hash",
            revision: None,
            ceiling: &json!({}),
            principal: &owner,
            lifetime_at: None,
            successor_max_transitions: 100,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        ok,
        machine_continuation::ContinueOutcome::Continued {
            successor_id: "succ".into(),
            transferred_inbox: 1,
            transferred_alarms: 1,
            transferred_subscriptions: 1,
            carried_transitions: 42,
            carried_reads: 0,
            carried_escalations: 0,
        }
    );

    // Second continuation refused (single active owner!).
    let dup = machine_continuation::continue_atomic(
        &mut conn,
        &machine_continuation::ContinueMachineParams {
            predecessor_id: "pred",
            successor_id: "succ2",
            host_kind: "session",
            host_id: "s-succ2",
            def: &json!({"version": 2, "maxTransitions": 100}),
            def_hash: "hash",
            revision: None,
            ceiling: &json!({}),
            principal: &owner,
            lifetime_at: None,
            successor_max_transitions: 100,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        dup,
        machine_continuation::ContinueOutcome::AlreadyContinued("succ".into())
    );

    // Linked event_subscriptions row moved to `succ` with bumped generation and
    // host-matched `target_ref_key` (preventing duplicate rows on re-put).
    let moved = event_subscriptions::get(&mut conn, "esub1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(moved.target_ref["instanceId"], "succ");
    assert_eq!(moved.target_ref["sessionId"], "s-succ");
    assert_eq!(moved.target_ref_key, "succ");
    assert_eq!(moved.generation, 2);

    // Predecessor fenced.
    let pred_meta = machine_continuation::meta(&mut conn, "pred")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pred_meta.continued_by.as_deref(), Some("succ"));
    assert_eq!(pred_meta.stopped_reason.as_deref(), Some("continued"));

    // Continuation refused while a turn or pending effect is still in flight (N-8).
    seed_machine_instance(&mut conn, "busy", "acme", "core", "session", "s-busy", 1).await;
    sqlx::query(
        "UPDATE machine_instances SET snapshot = jsonb_set(snapshot, '{turnInFlight}', 'true'::jsonb) \
         WHERE id = 'busy'",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let busy_res = machine_continuation::continue_atomic(
        &mut conn,
        &machine_continuation::ContinueMachineParams {
            predecessor_id: "busy",
            successor_id: "busy-succ",
            host_kind: "session",
            host_id: "s-busy-succ",
            def: &json!({"version": 2, "maxTransitions": 100}),
            def_hash: "hash",
            revision: None,
            ceiling: &json!({}),
            principal: &owner,
            lifetime_at: None,
            successor_max_transitions: 100,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        busy_res,
        machine_continuation::ContinueOutcome::WorkInFlight {
            pending_effects: 0,
            turn_in_flight: true,
        }
    );

    // R4-6: faulted machine with stale `snapshot.turnInFlight = true` and `turn_task = NULL` CAN continue!
    seed_machine_instance(&mut conn, "flt-ok", "acme", "core", "swarm", "sw1", 2).await;
    sqlx::query(
        "UPDATE machine_instances \
         SET status = 'faulted', fault = '{\"reason\":\"lifetime\"}'::jsonb, turn_task = NULL, call_grants_from = 'lead', \
             snapshot = jsonb_set(snapshot, '{turnInFlight}', 'true'::jsonb) \
         WHERE id = 'flt-ok'",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    // Seed swarms and an open machine approval pointing at `flt-ok` (R4-5).
    for sid in ["sw1", "sw2"] {
        sqlx::query(
            "INSERT INTO swarms (id, org_id, project, owner, state, ttl_s, expires_at) \
             VALUES ($1, 'acme', 'core', 'user:alice', 'open', 3600, now() + interval '1 hour')",
        )
        .bind(sid)
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO approvals (id, org_id, project, kind, workflow_run_id, step_path, title, assignees, form, decisions, state, machine_instance_id, machine_key, machine_effect, swarm_id) \
         VALUES ('ap-cont', 'acme', 'core', 'machine', '', '', 'Continue?', ARRAY['user:alice'], '{}'::jsonb, ARRAY['approve'], 'open', 'flt-ok', 'k-cont', 'eff-1', 'sw1')",
    )
    .execute(&mut *conn)
    .await
    .unwrap();

    let flt_res = machine_continuation::continue_atomic(
        &mut conn,
        &machine_continuation::ContinueMachineParams {
            predecessor_id: "flt-ok",
            successor_id: "flt-succ",
            host_kind: "swarm",
            host_id: "sw2",
            def: &json!({"version": 2, "maxTransitions": 100}),
            def_hash: "hash",
            revision: None,
            ceiling: &json!({}),
            principal: &owner,
            lifetime_at: None,
            successor_max_transitions: 100,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        flt_res,
        machine_continuation::ContinueOutcome::Continued { .. }
    ));
    let (succ_grants_from, succ_tif): (Option<String>, bool) = sqlx::query_as(
        "SELECT call_grants_from, COALESCE((snapshot->>'turnInFlight')::boolean, false) \
         FROM machine_instances WHERE id = 'flt-succ'",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(succ_grants_from.as_deref(), Some("lead"));
    assert!(!succ_tif);
    let (ap_inst, ap_swarm): (Option<String>, Option<String>) =
        sqlx::query_as("SELECT machine_instance_id, swarm_id FROM approvals WHERE id = 'ap-cont'")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(ap_inst.as_deref(), Some("flt-succ"));
    assert_eq!(ap_swarm.as_deref(), Some("sw2"));

    // R4-6: faulted machine WITH `turn_task IS NOT NULL` is still refused.
    seed_machine_instance(&mut conn, "flt-busy", "acme", "core", "session", "s-fb", 2).await;
    sqlx::query("UPDATE machine_instances SET status = 'faulted', fault = '{\"reason\":\"lifetime\"}'::jsonb, turn_task = 't-live' WHERE id = 'flt-busy'")
        .execute(&mut *conn)
        .await
        .unwrap();
    let flt_busy = machine_continuation::continue_atomic(
        &mut conn,
        &machine_continuation::ContinueMachineParams {
            predecessor_id: "flt-busy",
            successor_id: "flt-busy-succ",
            host_kind: "session",
            host_id: "s-fb2",
            def: &json!({"version": 2, "maxTransitions": 100}),
            def_hash: "hash",
            revision: None,
            ceiling: &json!({}),
            principal: &owner,
            lifetime_at: None,
            successor_max_transitions: 100,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        flt_busy,
        machine_continuation::ContinueOutcome::WorkInFlight {
            pending_effects: 0,
            turn_in_flight: true,
        }
    );

    // M-1: replacing a machine trigger as a different authorized owner retires the old row.
    let bob = json!({"kind": "user", "org": "acme", "id": "bob", "groups": []});
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "esub-bob",
            org_id: "acme",
            project: "core",
            name: "watch",
            owner_sub: "user:bob",
            owner_principal: &bob,
            created_by: "user:bob",
            target_kind: "session_machine",
            target_ref: &json!({"instanceId": "succ", "sessionId": "s-succ"}),
            target_ref_key: "succ",
            source: &src,
            reader_key: &key,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now()),
            expected_revision: None,
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 100,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    let old_alice = event_subscriptions::get(&mut conn, "esub1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old_alice.status, "deleted");
}

#[tokio::test]
async fn rls_isolates_observation_tables_per_org() {
    let db = setup_db().await;
    let mut eng = db.store.engine_conn().await.unwrap();
    seed_org_and_project(&mut eng, "acme", "core").await;
    seed_org_and_project(&mut eng, "other", "core").await;

    let owner = json!({"kind": "user", "org": "acme", "id": "alice", "groups": []});
    let src = json!({"kind": "native", "event": "approval.events", "org": "acme"});
    let target = json!({"agent": "ops"});
    let key = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &src,
        "finding_only",
        "incremental",
    );
    event_subscriptions::upsert(
        &mut eng,
        &event_subscriptions::UpsertEventSubscription {
            id: "rls-sub",
            org_id: "acme",
            project: "core",
            name: "rls-watch",
            owner_sub: "user:alice",
            owner_principal: &owner,
            created_by: "user:alice",
            target_kind: "finding_only",
            target_ref: &target,
            target_ref_key: "ops",
            source: &src,
            reader_key: &key,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now()),
            expected_revision: None,
            bound_agent: None,
            bound_task_id: None,
            max_per_owner: 10,
            max_per_agent: None,
        },
    )
    .await
    .unwrap();
    event_subscriptions::upsert_finding(
        &mut eng,
        "acme",
        "core",
        "user:alice",
        "rls-sub",
        "approval:a1",
        "approvals/a1",
        "open",
        "d1",
        &json!({"state": "open"}),
        &json!([]),
        Utc::now(),
    )
    .await
    .unwrap();
    event_subscriptions::record_delivery_once(
        &mut eng,
        "acme",
        "rls-sub",
        1,
        "src",
        "ev-1",
        Utc::now(),
        "delivered",
        None,
        None,
    )
    .await
    .unwrap();
    event_subscriptions::upsert_reader_state(
        &mut eng, &key, "acme", &src, None, false, None, None, None, None, None, None,
    )
    .await
    .unwrap();

    // `daimyo_api` scoped to `other` cannot see `acme` rows across any of the 4 new tables.
    let other_org: daimyo_types::ids::OrgName = "other".parse().unwrap();
    let mut tx = db.store.org_tx(&other_org).await.unwrap();
    assert!(
        event_subscriptions::get(&mut tx, "rls-sub")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        event_subscriptions::list_open_findings(&mut tx, "rls-sub")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        event_subscriptions::list_recent_deliveries(&mut tx, "rls-sub", 10)
            .await
            .unwrap()
            .is_empty()
    );
    let reader_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM event_reader_states")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(reader_rows, 0);
}

#[tokio::test]
async fn change_seq_lease_token_pause_generation_and_budget_carryover() {
    let db = setup_db().await;
    let mut conn = db.store.engine_conn().await.unwrap();
    seed_org_and_project(&mut conn, "acme", "core").await;

    let owner = json!({"kind": "user", "org": "acme", "id": "alice", "groups": []});
    let src = json!({"kind": "native", "event": "approval.events", "org": "acme"});
    let target = json!({"agent": "ops"});
    let key = event_subscriptions::compute_reader_key(
        "acme",
        "user:alice",
        &src,
        "finding_only",
        "incremental",
    );
    let saved = match event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "h1-sub",
            org_id: "acme",
            project: "core",
            name: "h1-watch",
            owner_sub: "user:alice",
            owner_principal: &owner,
            created_by: "user:alice",
            target_kind: "finding_only",
            target_ref: &target,
            target_ref_key: "ops",
            source: &src,
            reader_key: &key,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now() - ChronoDuration::seconds(5)),
            expected_revision: None,
            bound_agent: Some("ops"),
            bound_task_id: None,
            max_per_owner: 10,
            max_per_agent: Some(10),
        },
    )
    .await
    .unwrap()
    {
        event_subscriptions::UpsertResult::Saved { row, .. } => row,
        other => panic!("unexpected upsert: {other:?}"),
    };

    // H1: `change_seq` increases on every update/resolution so replay sees resolutions.
    let t0 = Utc::now();
    let f1 = match event_subscriptions::upsert_finding(
        &mut conn,
        "acme",
        "core",
        "user:alice",
        &saved.id,
        "approval:a1",
        "approvals/a1",
        "open",
        "d1",
        &json!({"state": "open"}),
        &json!([]),
        t0,
    )
    .await
    .unwrap()
    {
        event_subscriptions::FindingUpsertOutcome::Changed(r) => r,
        other => panic!("expected open: {other:?}"),
    };
    let f2 = match event_subscriptions::upsert_finding(
        &mut conn,
        "acme",
        "core",
        "user:alice",
        &saved.id,
        "approval:a1",
        "approvals/a1",
        "resolved",
        "d2",
        &json!({"state": "resolved"}),
        &json!([]),
        t0 + ChronoDuration::seconds(5),
    )
    .await
    .unwrap()
    {
        event_subscriptions::FindingUpsertOutcome::Changed(r) => r,
        other => panic!("expected resolved: {other:?}"),
    };
    assert!(f2.change_seq > f1.change_seq);
    let replayed =
        event_subscriptions::list_findings_after(&mut conn, &saved.id, f1.change_seq, 10)
            .await
            .unwrap();
    assert_eq!(replayed.len(), 1);
    assert_eq!(replayed[0].state, "resolved");
    assert_eq!(replayed[0].revision, 2);

    // H2: stale `lease_token` cannot commit a checkpoint; pause & resume bump generation.
    let now = Utc::now();
    let c1 = event_subscriptions::claim_due(&mut conn, now, now + ChronoDuration::seconds(60), 10)
        .await
        .unwrap();
    assert_eq!(c1.len(), 1);
    let tok1 = c1[0].lease_token;
    assert!(
        !event_subscriptions::commit_checkpoint(
            &mut conn,
            &saved.id,
            c1[0].generation,
            tok1 - 1,
            &event_subscriptions::CheckpointUpdate {
                reads_delta: 3,
                ..Default::default()
            },
        )
        .await
        .unwrap()
    );
    assert!(
        event_subscriptions::commit_checkpoint(
            &mut conn,
            &saved.id,
            c1[0].generation,
            tok1,
            &event_subscriptions::CheckpointUpdate {
                reads_delta: 3,
                ..Default::default()
            },
        )
        .await
        .unwrap()
    );

    // H2: pending delivery survives generation bump (pause/resume) and dedupes across generations!
    let pend_id = event_subscriptions::record_pending_delivery(
        &mut conn,
        "acme",
        &saved.id,
        saved.generation,
        "src",
        "ev-h2",
        t0,
        "delivered",
        &json!({"subject": "s", "event": {}, "input": {}}),
    )
    .await
    .unwrap();
    assert!(pend_id.is_some());
    let paused = event_subscriptions::pause(&mut conn, &saved.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(paused.generation, saved.generation + 1);
    let resumed = event_subscriptions::resume(&mut conn, &saved.id, Utc::now())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resumed.generation, paused.generation + 1);
    // Still pending under the new generation, and duplicate insert under new gen returns None!
    let still_pending =
        event_subscriptions::list_pending_deliveries(&mut conn, &saved.id, resumed.generation, 10)
            .await
            .unwrap();
    assert_eq!(still_pending.len(), 1);
    assert!(
        event_subscriptions::record_pending_delivery(
            &mut conn,
            "acme",
            &saved.id,
            resumed.generation,
            "src",
            "ev-h2",
            t0,
            "delivered",
            &json!({"subject": "s", "event": {}, "input": {}}),
        )
        .await
        .unwrap()
        .is_none(),
        "dedupe must span generation bumps (H-2)"
    );

    // Delete + recreate carries forward `reads_count` (budgets never reset!).
    assert!(
        event_subscriptions::delete(&mut conn, &saved.id)
            .await
            .unwrap()
    );
    let recreated = match event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "h1-sub-2",
            org_id: "acme",
            project: "core",
            name: "h1-watch",
            owner_sub: "user:alice",
            owner_principal: &owner,
            created_by: "user:alice",
            target_kind: "finding_only",
            target_ref: &target,
            target_ref_key: "ops",
            source: &src,
            reader_key: &key,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now()),
            expected_revision: None,
            bound_agent: Some("ops"),
            bound_task_id: None,
            max_per_owner: 10,
            max_per_agent: Some(10),
        },
    )
    .await
    .unwrap()
    {
        event_subscriptions::UpsertResult::Saved { row, .. } => row,
        other => panic!("unexpected recreate: {other:?}"),
    };
    assert_eq!(recreated.reads_count, 3);

    // H16: workload subscription expires automatically when its bound task becomes terminal.
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, trigger, principal, deadline) \
         VALUES ('task-end', 'acme', 'core', 'ops', 'run', 'r1', 'succeeded', '{}'::jsonb, '{}'::jsonb, 'user:alice', now() + interval '1 hour')",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let _ = event_subscriptions::upsert(
        &mut conn,
        &event_subscriptions::UpsertEventSubscription {
            id: "wl-sub",
            org_id: "acme",
            project: "core",
            name: "wl-watch",
            owner_sub: "task:acme/core/ops/task-end",
            owner_principal: &owner,
            created_by: "task:acme/core/ops/task-end",
            target_kind: "finding_only",
            target_ref: &target,
            target_ref_key: "ops",
            source: &src,
            reader_key: &key,
            filter: None,
            input_expr: None,
            policy: None,
            expires_at: None,
            next_check_at: Some(Utc::now()),
            expected_revision: None,
            bound_agent: Some("ops"),
            bound_task_id: Some("task-end"),
            max_per_owner: 10,
            max_per_agent: Some(10),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        event_subscriptions::expire_bound_tasks(&mut conn)
            .await
            .unwrap(),
        1
    );
    let wl = event_subscriptions::get(&mut conn, "wl-sub")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(wl.status, "expired");
}
