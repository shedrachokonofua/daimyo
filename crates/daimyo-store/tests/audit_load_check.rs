//! Reproducible load check for concurrent audited transactions in one org with
//! an artificial 25 ms commit delay (modelling slow Ceph RBD `fdatasync`).
//!
//! Run explicitly with:
//! `cargo test -p daimyo-store --test audit_load_check -- --ignored --nocapture`

use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::Connection;
use sqlx::postgres::{PgConnection, PgPoolOptions};
use tokio::sync::Barrier;

use daimyo_store::audit::{self, AuditRecord, Decision};
use daimyo_types::ids::OrgName;

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL must be set")
}

fn record(org: &str, idx: usize) -> AuditRecord {
    AuditRecord {
        org: OrgName::new(org).unwrap(),
        principal: "user:loadtest".to_owned(),
        act: None,
        action: "task::list".to_owned(),
        resource: format!("orgs/{org}/tasks/{idx}"),
        decision: Decision::Allow,
        policy_ids: vec!["baseline".to_owned()],
        request_id: Some(format!("req-{idx}")),
        detail: serde_json::json!({"index": idx}),
    }
}

fn percentile(sorted: &[Duration], pct: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((pct / 100.0) * (sorted.len() as f64)).ceil() as usize;
    sorted[idx.saturating_sub(1).min(sorted.len() - 1)]
}

#[tokio::test]
#[ignore = "load check; run with --ignored --nocapture"]
async fn load_check_concurrent_audited_requests_25ms_commit_delay() {
    let db = daimyo_store::TestDatabase::create(&base_url())
        .await
        .expect("create test database");
    let mut admin = PgConnection::connect(&db.url).await.expect("connect admin");

    // Simulate a 25 ms WAL/fdatasync delay at COMMIT time via a deferred
    // constraint trigger on audit INSERTs.
    sqlx::query(
        r#"
        CREATE FUNCTION test_audit_commit_delay() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_sleep(0.025);
            RETURN NULL;
        END;
        $$;
        "#,
    )
    .execute(&mut admin)
    .await
    .expect("create delay function");
    sqlx::query(
        r#"
        CREATE CONSTRAINT TRIGGER audit_test_commit_delay
            AFTER INSERT ON audit
            DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW
            EXECUTE FUNCTION test_audit_commit_delay();
        "#,
    )
    .execute(&mut admin)
    .await
    .expect("create deferred trigger");
    admin.close().await.expect("close admin");

    let pool = PgPoolOptions::new()
        .max_connections(48)
        .connect(&db.url)
        .await
        .expect("connect pool");

    // Warm up pool connections so connect latency does not skew measurements.
    let mut warm = Vec::with_capacity(40);
    for _ in 0..40 {
        warm.push(pool.acquire().await.expect("warm acquire"));
    }
    drop(warm);

    // Scenario 1: N = 40 simultaneous concurrent audited requests in one org.
    let burst_n = 40_usize;
    let barrier = Arc::new(Barrier::new(burst_n));
    let burst_start = Instant::now();
    let mut handles = Vec::with_capacity(burst_n);
    for i in 0..burst_n {
        let pool = pool.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            let req_start = Instant::now();
            let mut tx = pool.begin().await.expect("begin");
            audit::append_in(&mut tx, &record("seven30", i))
                .await
                .expect("append_in");
            tx.commit().await.expect("commit");
            req_start.elapsed()
        }));
    }
    let mut burst_latencies = Vec::with_capacity(burst_n);
    for h in handles {
        burst_latencies.push(h.await.expect("join"));
    }
    let burst_wall = burst_start.elapsed();
    burst_latencies.sort();
    let burst_rps = burst_n as f64 / burst_wall.as_secs_f64();
    println!(
        "BURST (N={burst_n}, 25ms commit delay): wall={:.1}ms throughput={:.1} req/s p50={:.1}ms p95={:.1}ms p99={:.1}ms max={:.1}ms",
        burst_wall.as_secs_f64() * 1000.0,
        burst_rps,
        percentile(&burst_latencies, 50.0).as_secs_f64() * 1000.0,
        percentile(&burst_latencies, 95.0).as_secs_f64() * 1000.0,
        percentile(&burst_latencies, 99.0).as_secs_f64() * 1000.0,
        burst_latencies.last().unwrap().as_secs_f64() * 1000.0,
    );

    // Scenario 2: 16 concurrent workers x 10 requests = 160 audited requests in one org.
    let workers = 16_usize;
    let per_worker = 10_usize;
    let total = workers * per_worker;
    let barrier = Arc::new(Barrier::new(workers));
    let sustained_start = Instant::now();
    let mut handles = Vec::with_capacity(workers);
    for w in 0..workers {
        let pool = pool.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            let mut lats = Vec::with_capacity(per_worker);
            for j in 0..per_worker {
                let req_start = Instant::now();
                let mut tx = pool.begin().await.expect("begin");
                audit::append_in(&mut tx, &record("seven30", 1000 + w * per_worker + j))
                    .await
                    .expect("append_in");
                tx.commit().await.expect("commit");
                lats.push(req_start.elapsed());
            }
            lats
        }));
    }
    let mut sustained_latencies = Vec::with_capacity(total);
    for h in handles {
        sustained_latencies.extend(h.await.expect("join"));
    }
    let sustained_wall = sustained_start.elapsed();
    sustained_latencies.sort();
    let sustained_rps = total as f64 / sustained_wall.as_secs_f64();
    println!(
        "SUSTAINED (C={workers} x {per_worker} = {total}, 25ms commit delay): wall={:.1}ms throughput={:.1} req/s p50={:.1}ms p95={:.1}ms p99={:.1}ms max={:.1}ms",
        sustained_wall.as_secs_f64() * 1000.0,
        sustained_rps,
        percentile(&sustained_latencies, 50.0).as_secs_f64() * 1000.0,
        percentile(&sustained_latencies, 95.0).as_secs_f64() * 1000.0,
        percentile(&sustained_latencies, 99.0).as_secs_f64() * 1000.0,
        sustained_latencies.last().unwrap().as_secs_f64() * 1000.0,
    );

    // Link all 200 rows off the request path and verify the full chain.
    let mut conn = pool.acquire().await.expect("acquire for link");
    let link_start = Instant::now();
    let linked = audit::link_org_on(&mut conn, &OrgName::new("seven30").unwrap())
        .await
        .expect("link");
    let link_elapsed = link_start.elapsed();
    let report = audit::verify_org(&mut conn, &OrgName::new("seven30").unwrap())
        .await
        .expect("verify");
    assert_eq!(linked, burst_n + total);
    assert_eq!(report.records, (burst_n + total) as u64);
    assert_eq!(report.unlinked, 0);
    assert_eq!(report.broken, None);
    println!(
        "LINK+VERIFY ({linked} rows): link={:.1}ms",
        link_elapsed.as_secs_f64() * 1000.0
    );
    drop(conn);

    pool.close().await;
}
