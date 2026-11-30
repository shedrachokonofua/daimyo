//! Regression tests for session background jobs (§11a.9).
//!
//! These need the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-store`.

use chrono::{Duration as ChronoDuration, Utc};
use sqlx::Connection;
use sqlx::postgres::PgConnection;

use daimyo_store::StoreError;
use daimyo_store::session_jobs::{self, AckOutcome, JobReportOutcome, StopOutcome};
use daimyo_store::sessions::{self, NewSession};
use daimyo_store::tasks::{self, NewTask, TaskPatch};
use daimyo_store::{Store, create_test_database};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId,
};
use daimyo_types::jobs::{
    BackgroundJob, ENGINE_GENERATION, JobKind, JobOutputSnapshot, JobReport, JobState,
    scoped_job_id,
};
use daimyo_types::session::SessionState;
use daimyo_types::task::{FailureReason, TaskState};

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
             `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

fn db_name(url: &str) -> String {
    url.rsplit('/').next().unwrap_or("daimyo").to_owned()
}

async fn fresh_conn() -> (String, PgConnection) {
    let owner_url = create_test_database(&base_url())
        .await
        .expect("create test database");
    Store::migrate(&owner_url).await.expect("migrate");
    let conn = PgConnection::connect(&owner_url).await.expect("connect");
    (owner_url, conn)
}

fn session(id: &str, org: &str) -> NewSession {
    NewSession {
        id: id.parse().unwrap(),
        org: OrgName::new(org).unwrap(),
        project: ProjectName::new("marrow").unwrap(),
        agent: AgentName::new("notes").unwrap(),
        revision: RevisionId::new("r-3").unwrap(),
        turn_operation: OperationName::new("chat").unwrap(),
        owner: "user:shdrch".to_owned(),
        state: SessionState::Hot,
        idle_ttl_s: 600,
        max_lifetime_s: 7 * 86_400,
        expires_at: Utc::now() + ChronoDuration::days(7),
    }
}

fn job(session: &str, generation: &str, native: &str, state: JobState) -> BackgroundJob {
    BackgroundJob {
        id: format!("job-{native}"),
        session: SessionId::new(session).unwrap(),
        generation: generation.to_owned(),
        native_id: native.to_owned(),
        revision: 9,
        kind: JobKind::Command,
        mode: None,
        origin_task: "01JA0EXK2CHVARG90P8QW3S7D6".into(),
        origin_turn: 2,
        parent_tool_call_id: "call-1".into(),
        parent_job_id: None,
        label: native.to_owned(),
        state,
        created_at: Utc::now(),
        started_at: Some(Utc::now()),
        ended_at: None,
        command: Some("echo hi".into()),
        cwd: Some("/workspace".into()),
        exit_code: None,
        summary: None,
        result: None,
        output_cursor: Some(4),
        delivery_error: None,
        output_snapshot: None,
        child_task: None,
    }
}

fn report(job: BackgroundJob, event: &str) -> JobReport {
    JobReport {
        generation: job.generation.clone(),
        event_id: event.to_owned(),
        job,
        consumed_by: None,
    }
}

fn report_with_output(mut job: BackgroundJob, event: &str, output: JobOutputSnapshot) -> JobReport {
    job.output_snapshot = Some(output);
    report(job, event)
}

const SESSION: &str = "01JA0EXK2CHVARG90P8QW3S7D5";

async fn ready(conn: &mut PgConnection) -> SessionId {
    let id: SessionId = SESSION.parse().unwrap();
    sessions::insert(conn, &session(SESSION, "seven30"))
        .await
        .expect("insert session");
    assert!(
        sessions::assign_job_generation(conn, &id, "gen-1")
            .await
            .expect("assign")
    );
    assert!(
        !sessions::assign_job_generation(conn, &id, "gen-2")
            .await
            .expect("second assign")
    );
    assert_eq!(
        sessions::job_generation(conn, &id).await.expect("read"),
        Some("gen-1".into())
    );
    id
}

#[tokio::test]
async fn a_duplicate_report_returns_the_stored_snapshot() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    let first = session_jobs::report(
        &mut conn,
        &id,
        &report(
            job(SESSION, "gen-1", "native-1", JobState::Running),
            "evt-1",
        ),
    )
    .await
    .expect("report");
    let JobReportOutcome::Applied(stored) = first else {
        panic!("expected applied, got {first:?}");
    };
    assert_eq!(stored.revision, 1);

    let again = session_jobs::report(
        &mut conn,
        &id,
        &report(job(SESSION, "gen-1", "native-1", JobState::Failed), "evt-1"),
    )
    .await
    .expect("duplicate");
    let JobReportOutcome::Duplicate(snapshot) = again else {
        panic!("expected duplicate, got {again:?}");
    };
    assert_eq!(snapshot, stored);
    assert_eq!(snapshot.state, JobState::Running);
}

#[tokio::test]
async fn a_stale_generation_is_refused() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    let outcome = session_jobs::report(
        &mut conn,
        &id,
        &report(
            job(SESSION, "gen-old", "native-1", JobState::Running),
            "evt-1",
        ),
    )
    .await
    .expect("report");
    assert_eq!(outcome, JobReportOutcome::StaleGeneration);
    assert!(
        session_jobs::list(&mut conn, &id)
            .await
            .expect("list")
            .is_empty()
    );
}

#[tokio::test]
async fn a_terminal_job_cannot_restart_but_can_enrich_output() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    session_jobs::report(
        &mut conn,
        &id,
        &report(
            job(SESSION, "gen-1", "native-1", JobState::Running),
            "evt-1",
        ),
    )
    .await
    .expect("start");
    let mut done = job(SESSION, "gen-1", "native-1", JobState::Succeeded);
    done.exit_code = Some(0);
    done.summary = Some("ok".into());
    let applied = session_jobs::report(&mut conn, &id, &report(done, "evt-2"))
        .await
        .expect("finish");
    let JobReportOutcome::Applied(stored) = applied else {
        panic!("expected applied, got {applied:?}");
    };
    assert_eq!(stored.state, JobState::Succeeded);
    assert_eq!(stored.revision, 2);

    let reversed = session_jobs::report(
        &mut conn,
        &id,
        &report(
            job(SESSION, "gen-1", "native-1", JobState::Running),
            "evt-3",
        ),
    )
    .await
    .expect("reverse");
    let JobReportOutcome::Terminal(kept) = reversed else {
        panic!("expected terminal, got {reversed:?}");
    };
    assert_eq!(kept.state, JobState::Succeeded);

    let mut richer = job(SESSION, "gen-1", "native-1", JobState::Succeeded);
    richer.summary = Some("full".into());
    richer.output_cursor = Some(20);
    let enriched = session_jobs::report(&mut conn, &id, &report(richer, "evt-4"))
        .await
        .expect("enrich");
    let JobReportOutcome::Applied(stored) = enriched else {
        panic!("expected enrich, got {enriched:?}");
    };
    assert_eq!(stored.state, JobState::Succeeded);
    assert_eq!(stored.summary.as_deref(), Some("full"));
    assert_eq!(stored.output_cursor, Some(20));
    assert_eq!(stored.revision, 3);
}

#[tokio::test]
async fn stop_and_completion_race_keeps_the_observed_terminal_state() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    let JobReportOutcome::Applied(started) = session_jobs::report(
        &mut conn,
        &id,
        &report(
            job(SESSION, "gen-1", "native-1", JobState::Running),
            "evt-1",
        ),
    )
    .await
    .expect("start") else {
        panic!("start");
    };
    let StopOutcome::Stopping(stopping) = session_jobs::stop(&mut conn, &id, &started.id)
        .await
        .expect("stop")
        .expect("job")
    else {
        panic!("expected stopping");
    };
    assert_eq!(stopping.state, JobState::Stopping);

    let mut done = job(SESSION, "gen-1", "native-1", JobState::Succeeded);
    done.exit_code = Some(0);
    let JobReportOutcome::Applied(finished) =
        session_jobs::report(&mut conn, &id, &report(done, "evt-2"))
            .await
            .expect("finish")
    else {
        panic!("finish");
    };
    assert_eq!(finished.state, JobState::Succeeded);
    let again = session_jobs::stop(&mut conn, &id, &started.id)
        .await
        .expect("stop again")
        .expect("job");
    assert!(matches!(again, StopOutcome::AlreadyTerminal(_)));
}

#[tokio::test]
async fn claim_redelivers_only_until_the_same_task_acknowledges() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    let mut done = job(SESSION, "gen-1", "native-1", JobState::Succeeded);
    done.exit_code = Some(0);
    session_jobs::report(&mut conn, &id, &report(done, "evt-1"))
        .await
        .expect("finish");
    assert!(session_jobs::busy(&mut conn, &id).await.expect("busy"));

    let claimed = session_jobs::claim_completions(&mut conn, &id, "task-1", 32)
        .await
        .expect("claim");
    assert_eq!(claimed.len(), 1);
    let second = session_jobs::claim_completions(&mut conn, &id, "task-2", 32)
        .await
        .expect("second claim");
    assert!(second.is_empty());

    let delivery = claimed[0].id.as_str();
    assert_eq!(
        session_jobs::acknowledge(&mut conn, &id, "task-2", &[delivery])
            .await
            .expect("wrong task"),
        AckOutcome::NotClaimed
    );
    assert_eq!(
        session_jobs::acknowledge(&mut conn, &id, "task-1", &[delivery])
            .await
            .expect("ack"),
        AckOutcome::Delivered
    );
    assert_eq!(
        session_jobs::acknowledge(&mut conn, &id, "task-1", &[delivery])
            .await
            .expect("again"),
        AckOutcome::Duplicate
    );
    assert!(!session_jobs::busy(&mut conn, &id).await.expect("settled"));
}

#[tokio::test]
async fn replacing_a_generation_loses_only_that_generation() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    session_jobs::report(
        &mut conn,
        &id,
        &report(
            job(SESSION, "gen-1", "native-1", JobState::Running),
            "evt-1",
        ),
    )
    .await
    .expect("start");
    let previous = sessions::replace_job_generation(&mut conn, &id, "gen-2")
        .await
        .expect("replace")
        .expect("previous");
    assert_eq!(previous, "gen-1");
    let lost = session_jobs::lost_generation(&mut conn, &id, &previous)
        .await
        .expect("lost");
    assert_eq!(lost.len(), 1);
    assert_eq!(lost[0].state, JobState::Lost);
    assert!(!session_jobs::busy(&mut conn, &id).await.expect("not busy"));

    let untouched = session_jobs::lost_generation(&mut conn, &id, "gen-2")
        .await
        .expect("other");
    assert!(untouched.is_empty());
}

#[tokio::test]
async fn rewind_suppresses_only_dropped_origin_turns() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    let mut early = job(SESSION, "gen-1", "early", JobState::Succeeded);
    early.origin_turn = 1;
    early.exit_code = Some(0);
    let mut later = job(SESSION, "gen-1", "later", JobState::Succeeded);
    later.origin_turn = 4;
    later.exit_code = Some(0);
    session_jobs::report(&mut conn, &id, &report(early, "evt-early"))
        .await
        .expect("early");
    session_jobs::report(&mut conn, &id, &report(later, "evt-later"))
        .await
        .expect("later");
    let dropped = session_jobs::suppress_origin_turns(&mut conn, &id, &[1])
        .await
        .expect("suppress");
    assert_eq!(dropped, 1);
    let claimed = session_jobs::claim_completions(&mut conn, &id, "task-1", 32)
        .await
        .expect("claim");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.origin_turn, 4);
}

#[tokio::test]
async fn the_api_role_cannot_read_another_orgs_jobs() {
    let (owner_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    session_jobs::report(
        &mut conn,
        &id,
        &report(
            job(SESSION, "gen-1", "native-1", JobState::Running),
            "evt-1",
        ),
    )
    .await
    .expect("report");
    drop(conn);

    let api_url = url_for(&owner_url, "daimyo_api", &db_name(&owner_url));
    let mut api = PgConnection::connect(&api_url).await.expect("api");
    let mut tx = api.begin().await.expect("begin");
    sqlx::query("SELECT set_config('app.org_id', 'other', true)")
        .execute(&mut *tx)
        .await
        .expect("set org");
    let visible = session_jobs::list(&mut tx, &id).await.expect("list");
    assert!(visible.is_empty(), "another org sees no jobs");
    tx.commit().await.expect("commit");
}

#[tokio::test]
async fn a_live_job_is_not_an_eviction_victim_or_idle() {
    let (_url, mut conn) = fresh_conn().await;
    let org = OrgName::new("seven30").unwrap();
    let id = ready(&mut conn).await;
    sqlx::query("UPDATE sessions SET last_activity_at = now() - interval '2 hours' WHERE id = $1")
        .bind(SESSION)
        .execute(&mut conn)
        .await
        .expect("backdate");
    session_jobs::report(
        &mut conn,
        &id,
        &report(
            job(SESSION, "gen-1", "native-1", JobState::Running),
            "evt-1",
        ),
    )
    .await
    .expect("start");
    assert!(session_jobs::busy(&mut conn, &id).await.expect("busy"));
    let victim = sessions::pick_eviction_victim(&mut conn, &org, None)
        .await
        .expect("pick");
    assert!(victim.is_none());
    let idle = sessions::expired_idle(&mut conn, Utc::now())
        .await
        .expect("idle");
    assert!(idle.is_empty());
}
#[tokio::test]
async fn the_same_native_id_does_not_collide_across_sessions_or_generations() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    let other_id = SessionId::new("01JA0EXK2CHVARG90P8QW3S7D4").unwrap();
    sessions::insert(&mut conn, &session(other_id.as_str(), "seven30"))
        .await
        .expect("other session");
    sessions::assign_job_generation(&mut conn, &other_id, "gen-1")
        .await
        .expect("other generation");
    let first = session_jobs::report(
        &mut conn,
        &id,
        &report(job(SESSION, "gen-1", "child", JobState::Running), "evt-1"),
    )
    .await
    .expect("first");
    let JobReportOutcome::Applied(first) = first else {
        panic!("first");
    };
    let second = session_jobs::report(
        &mut conn,
        &other_id,
        &report(
            job(other_id.as_str(), "gen-1", "child", JobState::Running),
            "evt-1",
        ),
    )
    .await
    .expect("second");
    let JobReportOutcome::Applied(second) = second else {
        panic!("second");
    };
    assert_ne!(first.id, second.id);
    assert_ne!(first.id, "job-child");
    sessions::replace_job_generation(&mut conn, &id, "gen-2")
        .await
        .expect("replace");
    let restarted = session_jobs::report(
        &mut conn,
        &id,
        &report(job(SESSION, "gen-2", "child", JobState::Running), "evt-2"),
    )
    .await
    .expect("restart");
    let JobReportOutcome::Applied(restarted) = restarted else {
        panic!("restart");
    };
    assert_ne!(restarted.id, first.id);
}

#[tokio::test]
async fn a_running_report_cannot_reverse_a_stop() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    let JobReportOutcome::Applied(started) = session_jobs::report(
        &mut conn,
        &id,
        &report(
            job(SESSION, "gen-1", "native-1", JobState::Running),
            "evt-1",
        ),
    )
    .await
    .expect("start") else {
        panic!("start");
    };
    session_jobs::stop(&mut conn, &id, &started.id)
        .await
        .expect("stop");
    let mut progress = job(SESSION, "gen-1", "native-1", JobState::Running);
    progress.output_cursor = Some(9);
    let JobReportOutcome::Applied(still) =
        session_jobs::report(&mut conn, &id, &report(progress, "evt-2"))
            .await
            .expect("progress")
    else {
        panic!("progress");
    };
    assert_eq!(still.state, JobState::Stopping);
    assert_eq!(still.output_cursor, Some(9));
}

#[tokio::test]
async fn a_failed_turn_releases_its_claim_and_a_batch_stops_at_thirty_two() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    for index in 0..33 {
        let mut done = job(
            SESSION,
            "gen-1",
            &format!("native-{index}"),
            JobState::Succeeded,
        );
        done.exit_code = Some(0);
        session_jobs::report(&mut conn, &id, &report(done, &format!("evt-{index}")))
            .await
            .expect("finish");
    }
    let claimed = session_jobs::claim_completions(&mut conn, &id, "task-1", 32)
        .await
        .expect("claim");
    assert_eq!(claimed.len(), 32);
    let held = session_jobs::load_claimed(&mut conn, &id, "task-1")
        .await
        .expect("held");
    assert_eq!(held.len(), 32);
    assert_eq!(
        session_jobs::release_claims(&mut conn, &id, "task-1")
            .await
            .expect("release"),
        32
    );
    let retried = session_jobs::claim_completions(&mut conn, &id, "task-2", 32)
        .await
        .expect("retry");
    assert_eq!(retried.len(), 32);
    let remainder = session_jobs::claim_completions(&mut conn, &id, "task-3", 32)
        .await
        .expect("remainder");
    assert_eq!(remainder.len(), 1);
    let job_id = retried[0].job.id.as_str();
    assert_eq!(
        session_jobs::acknowledge_jobs(&mut conn, &id, "task-2", &[job_id])
            .await
            .expect("ack"),
        AckOutcome::Delivered
    );
}

#[tokio::test]
async fn a_dropped_origin_cannot_recreate_its_delivery_when_the_job_finishes() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    let mut live = job(SESSION, "gen-1", "native-1", JobState::Running);
    live.origin_turn = 2;
    session_jobs::report(&mut conn, &id, &report(live, "evt-1"))
        .await
        .expect("start");
    session_jobs::suppress_origin_turns(&mut conn, &id, &[2])
        .await
        .expect("rewind");
    let mut done = job(SESSION, "gen-1", "native-1", JobState::Succeeded);
    done.origin_turn = 2;
    done.exit_code = Some(0);
    session_jobs::report(&mut conn, &id, &report(done, "evt-2"))
        .await
        .expect("finish");
    let claimed = session_jobs::claim_completions(&mut conn, &id, "task-1", 32)
        .await
        .expect("claim");
    assert!(claimed.is_empty());
}

#[tokio::test]
async fn refused_deliveries_are_not_busy_or_claimable_until_explicitly_cleared() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    let mut done = job(SESSION, "gen-1", "native-1", JobState::Succeeded);
    done.exit_code = Some(0);
    session_jobs::report(&mut conn, &id, &report(done, "evt-1"))
        .await
        .expect("finish");
    let pending = session_jobs::pending_delivery_ids(&mut conn, &id)
        .await
        .expect("pending");
    assert_eq!(pending.len(), 1);
    assert!(
        session_jobs::busy(&mut conn, &id)
            .await
            .expect("busy before refusal")
    );

    assert_eq!(
        session_jobs::mark_delivery_refused(
            &mut conn,
            &id,
            &[pending[0].as_str()],
            "session budget exhausted",
        )
        .await
        .expect("refuse"),
        1
    );
    assert!(
        session_jobs::pending_delivery_ids(&mut conn, &id)
            .await
            .expect("pending after")
            .is_empty()
    );
    assert_eq!(
        session_jobs::refused_delivery_ids(&mut conn, &id)
            .await
            .expect("refused"),
        pending
    );
    assert!(
        !session_jobs::busy(&mut conn, &id)
            .await
            .expect("busy after refusal")
    );
    assert!(
        session_jobs::claim_completions(&mut conn, &id, "task-1", 32)
            .await
            .expect("claim refused")
            .is_empty()
    );
    let jobs = session_jobs::list(&mut conn, &id).await.expect("jobs");
    assert_eq!(
        jobs[0].delivery_error.as_deref(),
        Some("session budget exhausted")
    );

    // A new applied output/lifecycle report must not revive the refusal.
    let mut richer = job(SESSION, "gen-1", "native-1", JobState::Succeeded);
    richer.exit_code = Some(0);
    richer.summary = Some("more detail".into());
    session_jobs::report(&mut conn, &id, &report(richer, "evt-2"))
        .await
        .expect("enrich while refused");
    assert_eq!(
        session_jobs::refused_delivery_ids(&mut conn, &id)
            .await
            .expect("still refused"),
        pending
    );
    assert!(
        session_jobs::claim_completions(&mut conn, &id, "task-1", 32)
            .await
            .expect("claim still refused")
            .is_empty()
    );

    assert_eq!(
        session_jobs::clear_delivery_refusal(&mut conn, &id, &[pending[0].as_str()])
            .await
            .expect("clear"),
        1
    );
    assert_eq!(
        session_jobs::pending_delivery_ids(&mut conn, &id)
            .await
            .expect("pending cleared"),
        pending
    );
    assert!(
        session_jobs::busy(&mut conn, &id)
            .await
            .expect("busy after clear")
    );
    let jobs = session_jobs::list(&mut conn, &id)
        .await
        .expect("jobs after clear");
    assert_eq!(jobs[0].delivery_error, None);
    let claimed = session_jobs::claim_completions(&mut conn, &id, "task-1", 32)
        .await
        .expect("claim after clear");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, pending[0]);
}

#[tokio::test]
async fn refusing_a_claimed_delivery_unclaims_it() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    let mut done = job(SESSION, "gen-1", "native-1", JobState::Succeeded);
    done.exit_code = Some(0);
    session_jobs::report(&mut conn, &id, &report(done, "evt-1"))
        .await
        .expect("finish");
    let claimed = session_jobs::claim_completions(&mut conn, &id, "task-1", 32)
        .await
        .expect("claim");
    assert_eq!(claimed.len(), 1);
    assert_eq!(
        session_jobs::mark_delivery_refused(
            &mut conn,
            &id,
            &[claimed[0].id.as_str()],
            "owner permission changed",
        )
        .await
        .expect("refuse claimed"),
        1
    );
    assert!(
        session_jobs::load_claimed(&mut conn, &id, "task-1")
            .await
            .expect("claimed after refusal")
            .is_empty()
    );
    assert_eq!(
        session_jobs::acknowledge(&mut conn, &id, "task-1", &[claimed[0].id.as_str()])
            .await
            .expect("ack refused"),
        AckOutcome::NotClaimed
    );
    // Delivered/suppressed rows are untouched: clearing a refused id does not
    // resurrect it after a later suppress/close transition.
    assert_eq!(
        session_jobs::clear_delivery_refusal(&mut conn, &id, &[claimed[0].id.as_str()])
            .await
            .expect("clear refused"),
        1
    );
    let reclaimed = session_jobs::claim_completions(&mut conn, &id, "task-2", 32)
        .await
        .expect("reclaim");
    assert_eq!(reclaimed.len(), 1);
}

#[tokio::test]
async fn output_snapshots_are_bounded_monotone_and_preserved_when_omitted() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    let live = job(SESSION, "gen-1", "native-1", JobState::Running);
    let first = JobOutputSnapshot {
        base_cursor: 4,
        text: "tail".into(),
        eof: false,
    };
    let JobReportOutcome::Applied(started) = session_jobs::report(
        &mut conn,
        &id,
        &report_with_output(live, "evt-1", first.clone()),
    )
    .await
    .expect("start with output") else {
        panic!("start with output");
    };
    assert_eq!(started.output_snapshot, Some(first));

    let mut progressed = job(SESSION, "gen-1", "native-1", JobState::Running);
    progressed.output_cursor = Some(12);
    let second = JobOutputSnapshot {
        base_cursor: 8,
        text: "more".into(),
        eof: false,
    };
    let JobReportOutcome::Applied(updated) = session_jobs::report(
        &mut conn,
        &id,
        &report_with_output(progressed, "evt-2", second.clone()),
    )
    .await
    .expect("progress output") else {
        panic!("progress output");
    };
    assert_eq!(updated.output_snapshot, Some(second.clone()));

    // Omission preserves the durable window.
    let mut omitted = job(SESSION, "gen-1", "native-1", JobState::Running);
    omitted.summary = Some("still running".into());
    let JobReportOutcome::Applied(kept) =
        session_jobs::report(&mut conn, &id, &report(omitted, "evt-3"))
            .await
            .expect("omitted output")
    else {
        panic!("omitted output");
    };
    assert_eq!(kept.output_snapshot, Some(second));

    // End regression and EOF regression reject the whole report.
    let backward = JobOutputSnapshot {
        base_cursor: 8,
        text: "x".into(),
        eof: false,
    };
    let err = session_jobs::report(
        &mut conn,
        &id,
        &report_with_output(
            job(SESSION, "gen-1", "native-1", JobState::Running),
            "evt-4",
            backward,
        ),
    )
    .await
    .expect_err("backward output");
    assert!(matches!(err, StoreError::InvalidValue { .. }), "{err:?}");

    let done_output = JobOutputSnapshot {
        base_cursor: 12,
        text: String::new(),
        eof: true,
    };
    let mut done = job(SESSION, "gen-1", "native-1", JobState::Succeeded);
    done.exit_code = Some(0);
    let JobReportOutcome::Applied(finished) = session_jobs::report(
        &mut conn,
        &id,
        &report_with_output(done, "evt-5", done_output.clone()),
    )
    .await
    .expect("finish output") else {
        panic!("finish output");
    };
    assert_eq!(finished.output_snapshot, Some(done_output));
    let reopen_eof = JobOutputSnapshot {
        base_cursor: 12,
        text: String::new(),
        eof: false,
    };
    let mut same_terminal = job(SESSION, "gen-1", "native-1", JobState::Succeeded);
    same_terminal.exit_code = Some(0);
    let err = session_jobs::report(
        &mut conn,
        &id,
        &report_with_output(same_terminal, "evt-6", reopen_eof),
    )
    .await
    .expect_err("eof regression");
    assert!(matches!(err, StoreError::InvalidValue { .. }), "{err:?}");

    // Over 64 KiB is rejected before insertion.
    let huge = JobOutputSnapshot {
        base_cursor: 0,
        text: "x".repeat(65_537),
        eof: false,
    };
    let err = session_jobs::report(
        &mut conn,
        &id,
        &report_with_output(
            job(SESSION, "gen-1", "native-2", JobState::Running),
            "evt-7",
            huge,
        ),
    )
    .await
    .expect_err("huge output");
    assert!(matches!(err, StoreError::InvalidValue { .. }), "{err:?}");
    assert_eq!(
        session_jobs::list(&mut conn, &id)
            .await
            .expect("list")
            .len(),
        1
    );
}

const CHILD: &str = "01JA0EXK2CHVARG90P8QW3S7D9";

/// The child task a background agent call runs as: no session of its own.
fn child_task() -> NewTask {
    NewTask {
        id: TaskId::new(CHILD).unwrap(),
        org: OrgName::new("seven30").unwrap(),
        project: ProjectName::new("marrow").unwrap(),
        agent: AgentName::new("notes").unwrap(),
        operation: OperationName::new("chat").unwrap(),
        revision: RevisionId::new("r-3").unwrap(),
        state: TaskState::Running,
        input: serde_json::json!({"prompt": "hi"}),
        trigger: serde_json::json!({"kind": "api", "by": format!("session:{SESSION}")}),
        principal: format!("session:{SESSION}"),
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
        background_call: true,
        model: None,
        reasoning_effort: None,
    }
}

fn agent_call(session: &SessionId) -> BackgroundJob {
    BackgroundJob {
        id: scoped_job_id(session, ENGINE_GENERATION, CHILD),
        session: session.clone(),
        generation: ENGINE_GENERATION.to_owned(),
        native_id: CHILD.to_owned(),
        revision: 1,
        kind: JobKind::AgentCall,
        mode: None,
        origin_task: "01JA0EXK2CHVARG90P8QW3S7D6".into(),
        origin_turn: 1,
        parent_tool_call_id: "mcp:s:1".into(),
        parent_job_id: None,
        label: "notes.chat".into(),
        state: JobState::Running,
        created_at: Utc::now(),
        started_at: Some(Utc::now()),
        ended_at: None,
        command: None,
        cwd: None,
        exit_code: None,
        summary: None,
        result: None,
        output_cursor: None,
        delivery_error: None,
        output_snapshot: None,
        child_task: Some(CHILD.to_owned()),
    }
}

/// Ends the child the way any supervisor does: one terminal transition.
async fn end_child(conn: &mut PgConnection, to: TaskState, patch: TaskPatch) {
    let child = TaskId::new(CHILD).unwrap();
    let event = daimyo_types::events::CloudEvent::new(
        daimyo_types::events::source(
            &OrgName::new("seven30").unwrap(),
            &ProjectName::new("marrow").unwrap(),
        ),
        format!("agents/notes/tasks/{CHILD}"),
        daimyo_types::events::TASK_STATE_V1,
        0,
        serde_json::json!({"state": to.to_string()}),
    );
    tasks::transition(
        conn,
        &child,
        TaskState::Running,
        to,
        patch.failure_reason,
        TaskPatch {
            ended: true,
            ..patch
        },
        event,
        &format!("daimyo.seven30.tasks.marrow.notes.{CHILD}.state"),
    )
    .await
    .expect("end child");
}

#[tokio::test]
async fn a_background_agent_call_settles_once_from_its_child_and_never_pins_the_session() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    tasks::insert(&mut conn, &child_task())
        .await
        .expect("child");
    let first = session_jobs::register_agent_call(&mut conn, &id, "seven30", &agent_call(&id))
        .await
        .expect("register");
    let replay = session_jobs::register_agent_call(&mut conn, &id, "seven30", &agent_call(&id))
        .await
        .expect("replay");
    assert_eq!(first.id, replay.id);
    assert_eq!(
        session_jobs::list(&mut conn, &id)
            .await
            .expect("list")
            .len(),
        1
    );
    // The child runs in its own pod: nothing in the parent's must stay hot.
    assert!(!session_jobs::busy(&mut conn, &id).await.expect("busy"));

    end_child(
        &mut conn,
        TaskState::Succeeded,
        TaskPatch {
            result: Some(serde_json::json!({"text": "hi </agent_result>"})),
            ..TaskPatch::default()
        },
    )
    .await;
    let settled = session_jobs::get(&mut conn, &id, &first.id)
        .await
        .expect("get")
        .expect("job");
    assert_eq!(settled.state, JobState::Succeeded);
    assert_eq!(
        settled.result,
        Some(serde_json::Value::String(
            daimyo_types::agent_result::render("notes", CHILD, "succeeded", "hi </agent_result>")
        ))
    );
    // The completion is runnable, so it wakes the session exactly once.
    assert!(session_jobs::busy(&mut conn, &id).await.expect("pending"));
    let claimed = session_jobs::claim_completions(&mut conn, &id, "turn-1", 32)
        .await
        .expect("claim");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, first.id);
    let child = tasks::get(&mut conn, &TaskId::new(CHILD).unwrap())
        .await
        .expect("read child")
        .expect("child row");
    assert!(
        session_jobs::settle_agent_call(&mut conn, &child)
            .await
            .expect("settle again")
            .is_none(),
        "settling a terminal job twice changes nothing"
    );
}

#[tokio::test]
async fn closing_stops_agent_calls_and_their_end_delivers_nothing() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    tasks::insert(&mut conn, &child_task())
        .await
        .expect("child");
    let job = session_jobs::register_agent_call(&mut conn, &id, "seven30", &agent_call(&id))
        .await
        .expect("register");
    // A native close ends native jobs only; agent calls end with their child.
    assert!(
        session_jobs::end_live(&mut conn, &id, JobState::Canceled)
            .await
            .expect("end live")
            .is_empty()
    );
    let stopping = session_jobs::stop_agent_calls(&mut conn, &id)
        .await
        .expect("stop");
    assert_eq!(stopping.len(), 1);
    assert_eq!(stopping[0].state, JobState::Stopping);
    assert!(
        sessions::transition(&mut conn, &id, SessionState::Hot, SessionState::Closed)
            .await
            .expect("close")
    );

    end_child(
        &mut conn,
        TaskState::Canceled,
        TaskPatch {
            failure_reason: Some(FailureReason::Canceled),
            failure_message: Some(format!("session {id} closed")),
            ..TaskPatch::default()
        },
    )
    .await;
    let ended = session_jobs::get(&mut conn, &id, &job.id)
        .await
        .expect("get")
        .expect("job");
    assert_eq!(ended.state, JobState::Canceled);
    assert!(!session_jobs::busy(&mut conn, &id).await.expect("busy"));
    assert!(
        session_jobs::claim_completions(&mut conn, &id, "turn-1", 32)
            .await
            .expect("claim")
            .is_empty()
    );
}

#[tokio::test]
async fn a_failed_child_fails_its_agent_call_with_the_reason() {
    let (_url, mut conn) = fresh_conn().await;
    let id = ready(&mut conn).await;
    tasks::insert(&mut conn, &child_task())
        .await
        .expect("child");
    let job = session_jobs::register_agent_call(&mut conn, &id, "seven30", &agent_call(&id))
        .await
        .expect("register");
    end_child(
        &mut conn,
        TaskState::TimedOut,
        TaskPatch {
            failure_reason: Some(FailureReason::Timeout),
            failure_message: Some("deadline passed".into()),
            ..TaskPatch::default()
        },
    )
    .await;
    let ended = session_jobs::get(&mut conn, &id, &job.id)
        .await
        .expect("get")
        .expect("job");
    assert_eq!(ended.state, JobState::Failed);
    assert_eq!(
        ended.summary.as_deref(),
        Some("child task timed_out: deadline passed")
    );
    assert_eq!(
        session_jobs::claim_completions(&mut conn, &id, "turn-1", 32)
            .await
            .expect("claim")
            .len(),
        1
    );
}
