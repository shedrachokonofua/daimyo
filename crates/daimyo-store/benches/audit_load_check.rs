//! Reproducible load check for concurrent audited transactions in one org with
//! an artificial 25 ms commit delay (modelling slow Ceph RBD `fdatasync`), plus
//! a 3M-row migration benchmark for 0097–0101.
//!
//! Run explicitly with:
//! `cargo test -p daimyo-store --bench audit_load_check -- --ignored --nocapture`

use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::Connection;
use sqlx::postgres::{PgConnection, PgPoolOptions};
use tokio::sync::Barrier;
use tokio_util::sync::CancellationToken;

use daimyo_store::Store;
use daimyo_store::audit::{self, AuditLinker, AuditRecord, Decision};
use daimyo_types::ids::OrgName;

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL must be set")
}

fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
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
    // constraint trigger on audit INSERTs (and a statement-level commit delay
    // on linker UPDATEs via a second trigger in Scenario 3).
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

    // Link scenarios 1+2 and verify before starting the concurrent-linker run.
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

    // Scenario 3: 16 concurrent workers x 10 requests with a live `AuditLinker`
    // running concurrently (woken via `w:audit`, with a 25 ms commit delay on
    // linker batch UPDATEs as well as request INSERTs).
    let mut admin = PgConnection::connect(&db.url).await.expect("connect admin");
    sqlx::query(
        r#"
        CREATE TRIGGER audit_test_linker_commit_delay
            AFTER UPDATE ON audit
            FOR EACH STATEMENT
            EXECUTE FUNCTION test_audit_commit_delay();
        "#,
    )
    .execute(&mut admin)
    .await
    .expect("create linker delay trigger");
    admin.close().await.expect("close admin");

    let database = db.url.rsplit('/').next().unwrap();
    let store = Store::connect(
        &url_for(&base_url(), "daimyo_api", database),
        &url_for(&base_url(), "daimyo_engine", database),
    )
    .await
    .expect("connect store");
    let shutdown = CancellationToken::new();
    let linker_task = tokio::spawn(AuditLinker::new(store.share()).run(shutdown.clone()));
    daimyo_store::log_wake::listener_attached_for(&store).await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let live_org = OrgName::new("concurrent").unwrap();
    let barrier = Arc::new(Barrier::new(workers));
    let live_start = Instant::now();
    let mut handles = Vec::with_capacity(workers);
    for w in 0..workers {
        let store = store.share();
        let pool = pool.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            let mut lats = Vec::with_capacity(per_worker);
            for j in 0..per_worker {
                let req_start = Instant::now();
                let mut tx = pool.begin().await.expect("begin");
                audit::append_in(&mut tx, &record("concurrent", 2000 + w * per_worker + j))
                    .await
                    .expect("append_in");
                tx.commit().await.expect("commit");
                // Publish committed wake marks just like Store's pooled connections do.
                let mut wake_conn = pool.acquire().await.expect("acquire");
                let _ = store.publish_wakes(&mut wake_conn).await;
                lats.push(req_start.elapsed());
            }
            lats
        }));
    }
    let mut live_latencies = Vec::with_capacity(total);
    for h in handles {
        live_latencies.extend(h.await.expect("join"));
    }
    let live_wall = live_start.elapsed();
    let catchup_start = Instant::now();
    let deadline = catchup_start + Duration::from_secs(2);
    loop {
        let mut conn = store.engine_conn().await.expect("conn");
        let report = audit::verify_org(&mut conn, &live_org)
            .await
            .expect("verify");
        assert_eq!(report.broken, None);
        if report.records == total as u64 && report.unlinked == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "live AuditLinker did not catch up within 2s: {report:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let catchup_elapsed = catchup_start.elapsed();
    live_latencies.sort();
    let live_rps = total as f64 / live_wall.as_secs_f64();
    println!(
        "SUSTAINED+LIVE_LINKER (C={workers} x {per_worker} = {total}, 25ms insert+linker commit delay): wall={:.1}ms throughput={:.1} req/s p50={:.1}ms p95={:.1}ms p99={:.1}ms catchup={:.1}ms",
        live_wall.as_secs_f64() * 1000.0,
        live_rps,
        percentile(&live_latencies, 50.0).as_secs_f64() * 1000.0,
        percentile(&live_latencies, 95.0).as_secs_f64() * 1000.0,
        percentile(&live_latencies, 99.0).as_secs_f64() * 1000.0,
        catchup_elapsed.as_secs_f64() * 1000.0,
    );
    assert!(
        catchup_elapsed < Duration::from_secs(1),
        "tail linking after load burst took {catchup_elapsed:?}, expected < 1s"
    );

    shutdown.cancel();
    linker_task.await.expect("linker task");
    store.close().await;
    pool.close().await;
}

/// Benchmarks migrations 0097–0101 on 3,000,000 pre-existing `audit` rows
/// across 20 orgs, measuring per-migration wall time and table size before/after.
#[tokio::test]
#[ignore = "3M-row migration benchmark; run with --ignored --nocapture"]
async fn benchmark_migration_0097_to_0101_on_3m_rows() {
    let admin_url = base_url();
    let db_name = format!(
        "daimyo_test_mig3m_{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    );
    let mut admin = PgConnection::connect(&admin_url).await.expect("admin");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {db_name}")))
        .execute(&mut admin)
        .await
        .expect("create db");
    let db_url = url_for(&admin_url, "daimyo", &db_name);

    let run = async {
        let migrator_dir = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/migrations"));
        let all = sqlx::migrate::Migrator::new(migrator_dir)
            .await
            .expect("load migrations");
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&db_url)
            .await
            .expect("connect pool");

        // Apply 0001..=0096.
        let mut pre = sqlx::migrate::Migrator::new(migrator_dir)
            .await
            .expect("load");
        pre.migrations = all
            .migrations
            .iter()
            .filter(|m| m.version <= 96)
            .cloned()
            .collect::<Vec<_>>()
            .into();
        pre.run(&pool).await.expect("run 0001..=0096");

        // Seed 3,000,000 rows across 20 orgs.
        let seed_start = Instant::now();
        sqlx::query(
            r#"
            INSERT INTO audit (org_id, ts, principal, action, resource, decision,
                               policy_ids, request_id, detail, prev_hash, hash, chain_version)
            SELECT
                'org-' || ((g % 20) + 1),
                now() - ((3000000 - g) * interval '1 millisecond'),
                'user:bench',
                'task::read',
                'orgs/org-' || ((g % 20) + 1) || '/tasks/' || g,
                'allow',
                ARRAY['baseline'],
                'req-' || g,
                jsonb_build_object('n', g, 'note', 'benchmark'),
                repeat('0', 64),
                lpad(to_hex(g), 64, '0'),
                2
            FROM generate_series(1, 3000000) AS g
            "#,
        )
        .execute(&pool)
        .await
        .expect("seed 3M rows");
        let before_mb: i64 =
            sqlx::query_scalar("SELECT pg_total_relation_size('audit') / (1024 * 1024)")
                .fetch_one(&pool)
                .await
                .expect("size before");
        println!(
            "seeded 3,000,000 rows in {:.1}s (audit total size before: {} MB)",
            seed_start.elapsed().as_secs_f64(),
            before_mb
        );

        // Apply 0097, 0098, 0099, 0100, 0101 one by one and time each.
        for ver in 97..=101 {
            let mut step = sqlx::migrate::Migrator::new(migrator_dir)
                .await
                .expect("load");
            step.migrations = all
                .migrations
                .iter()
                .filter(|m| m.version <= ver)
                .cloned()
                .collect::<Vec<_>>()
                .into();
            let t0 = Instant::now();
            step.run(&pool)
                .await
                .unwrap_or_else(|e| panic!("migration {ver}: {e}"));
            println!("migration {:04}: {:.2}s", ver, t0.elapsed().as_secs_f64());
        }

        let after_mb: i64 =
            sqlx::query_scalar("SELECT pg_total_relation_size('audit') / (1024 * 1024)")
                .fetch_one(&pool)
                .await
                .expect("size after");
        let unlinked: i64 = sqlx::query_scalar("SELECT count(*) FROM audit WHERE seq IS NULL")
            .fetch_one(&pool)
            .await
            .expect("unlinked count");
        assert_eq!(unlinked, 0);
        println!(
            "audit total size after: {} MB (unlinked={})",
            after_mb, unlinked
        );
        pool.close().await;
    }
    .await;

    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {db_name} WITH (FORCE)"
    )))
    .execute(&mut admin)
    .await;
    run
}
