//! The audit export of a day far larger than memory should hold, against the
//! real PostgreSQL and object store of the dev stack.
//!
//! One test only: peak resident memory is a property of the whole process, so
//! nothing else may run in it.

use std::io::{self, Write as _};

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use futures::TryStreamExt as _;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};
use sha2::{Digest as _, Sha256};
use sqlx::{Connection as _, PgConnection};

use daimyo_archive::{AuditExporter, ExportReport, ObjectStores, StorageConfig};
use daimyo_store::Store;
use daimyo_store::audit::{self, AuditRow};
use daimyo_types::ids::OrgName;

const BUCKET: &str = "daimyo-dev";
const RECORDS: i64 = 1_200_000;
const SEED_BATCH: i64 = 10_000;
const MAX_PEAK_BYTES: u64 = 1024 * 1024 * 1024;
/// This test's name, which the control process runs.
const TEST_NAME: &str = "a_large_day_exports_once_within_the_memory_bound";
/// Set for the control process: the database that holds the seeded day.
const CONTROL_DATABASE: &str = "DAIMYO_AUDIT_CONTROL_DATABASE";
/// Printed by the control process before its peak resident memory.
const CONTROL_PEAK: &str = "whole-day control peak resident memory bytes: ";

/// What the archive must decompress to.
#[derive(Debug, PartialEq)]
struct Contents {
    records: i64,
    bytes: u64,
    digest: String,
}

/// Counts and digests JSON Lines as they pass, holding none of them.
#[derive(Default)]
struct Measure {
    records: i64,
    bytes: u64,
    digest: Sha256,
}

impl io::Write for Measure {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.records += buf.iter().filter(|&&byte| byte == b'\n').count() as i64;
        self.bytes += buf.len() as u64;
        self.digest.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Measure {
    fn finish(self) -> Contents {
        Contents {
            records: self.records,
            bytes: self.bytes,
            digest: hex::encode(self.digest.finalize()),
        }
    }
}

/// Rewrites a `postgres://user:pass@host:port/db` URL for another role.
fn url_for_role(url: &str, role: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    format!("{scheme}://{role}:{password}@{tail}")
}

/// The most resident memory this process has held.
fn peak_resident_bytes() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("process status");
    let kib: u64 = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|value| value.split_whitespace().next())
        .and_then(|value| value.parse().ok())
        .expect("VmHWM");
    kib * 1024
}

async fn analyze(owner: &mut PgConnection) {
    sqlx::query("ANALYZE audit")
        .execute(owner)
        .await
        .expect("analyze");
}

/// Seeds the day, links it with the real linker, and returns what its archive
/// must hold.
async fn seed(owner: &mut PgConnection, org: &OrgName, start: DateTime<Utc>) -> Contents {
    // Autovacuum would compete with one bulk load; the explicit ANALYZE calls
    // below give the planner its statistics.
    sqlx::raw_sql("ALTER TABLE audit SET (autovacuum_enabled = false)")
        .execute(&mut *owner)
        .await
        .expect("autovacuum off");
    // Each batch is linked as it lands, as production links a small backlog.
    // Linking one 1.2 million row backlog afterwards slowed to many seconds a
    // batch and did not fit the run.
    // A non-empty `hash` on an unlinked row says its event is already in the
    // outbox, so the linker does not build 1.2 million of them.
    for first in (0..RECORDS).step_by(SEED_BATCH as usize) {
        let end = (first + SEED_BATCH).min(RECORDS);
        sqlx::query(
            "INSERT INTO audit (org_id, ts, principal, action, resource, decision, \
             policy_ids, request_id, detail, prev_hash, hash, chain_version) \
             SELECT $1, $2 + n * interval '1 microsecond', 'user:shdrch', 'tool::invoke', \
             'agents/marrow/tasks/' || n, 'allow', ARRAY['policy-allow-tools'], md5(n::text), \
             jsonb_build_object('call', md5('call' || n), 'note', repeat('audit detail ', 20)), \
             '', 'seeded', 2 \
             FROM generate_series($3::bigint, $4::bigint) AS n",
        )
        .bind(org.as_str())
        .bind(start)
        .bind(first)
        .bind(end - 1)
        .execute(&mut *owner)
        .await
        .expect("seed");
        let mut tx = owner.begin().await.expect("begin");
        let linked = audit::link_org_batch(&mut tx, org, SEED_BATCH)
            .await
            .expect("link");
        tx.commit().await.expect("commit");
        assert_eq!(linked as i64, end - first);
        // The first batch is analyzed once it is linked, the whole day below.
        if first == 0 {
            analyze(owner).await;
        }
    }
    analyze(owner).await;

    let mut measure = Measure::default();
    let mut after = 0_i64;
    loop {
        let rows = select_day("AND seq > $4 ORDER BY seq LIMIT 10000")
            .bind(org.as_str())
            .bind(start)
            .bind(start + TimeDelta::days(1))
            .bind(after)
            .fetch_all(&mut *owner)
            .await
            .expect("read back");
        let Some(last) = rows.last() else {
            return measure.finish();
        };
        after = last.seq.expect("linked");
        for row in &rows {
            serde_json::to_writer(&mut measure, row).expect("row");
            measure.write_all(b"\n").expect("line");
        }
    }
}

type RowQuery =
    sqlx::query::QueryAs<'static, sqlx::Postgres, AuditRow, sqlx::postgres::PgArguments>;

/// A query over the day's linked rows, `$1` to `$3` being org, start and end.
fn select_day(tail: &'static str) -> RowQuery {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT id, seq, org_id, ts, principal, act, action, resource, decision, policy_ids, \
         request_id, detail, prev_hash, hash FROM audit \
         WHERE org_id = $1 AND seq IS NOT NULL AND ts >= $2 AND ts < $3 {tail}"
    )))
}

/// The load the export used before it was paged: every row, then one JSON Lines
/// text, then one compressed copy, all held at once.
async fn load_whole_day(database: &str, org: &OrgName, start: DateTime<Utc>) {
    let mut conn = PgConnection::connect(database).await.expect("control");
    let rows: Vec<AuditRow> = select_day("ORDER BY seq ASC")
        .bind(org.as_str())
        .bind(start)
        .bind(start + TimeDelta::days(1))
        .fetch_all(&mut conn)
        .await
        .expect("whole day");
    assert_eq!(rows.len() as i64, RECORDS);
    let mut text = Vec::new();
    for row in &rows {
        serde_json::to_writer(&mut text, row).expect("row");
        text.push(b'\n');
    }
    let compressed = zstd::bulk::compress(&text, 9).expect("compress");
    assert!(!compressed.is_empty() && !rows.is_empty() && !text.is_empty());
}

/// Runs [`load_whole_day`] in its own process and returns that process's peak
/// resident memory, so it cannot raise this one's.
fn whole_day_control_peak(database: &str) -> u64 {
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([TEST_NAME, "--exact", "--nocapture"])
        .env(CONTROL_DATABASE, database)
        .output()
        .expect("control process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "control process {}: {stdout}{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    stdout
        .split_once(CONTROL_PEAK)
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .and_then(|peak| peak.parse().ok())
        .expect("control peak")
}

/// Decompresses the object as it downloads and measures it.
async fn archived(client: &dyn ObjectStore, key: &Path) -> (Contents, u64) {
    let mut decoder = zstd::stream::write::Decoder::new(Measure::default()).expect("decoder");
    let mut body = client.get(key).await.expect("get").into_stream();
    let mut compressed = 0_u64;
    while let Some(chunk) = body.try_next().await.expect("download") {
        compressed += chunk.len() as u64;
        decoder.write_all(&chunk).expect("decompress");
    }
    decoder.flush().expect("flush");
    (decoder.into_inner().finish(), compressed)
}

/// The record count of every completion row.
async fn completions(owner: &mut PgConnection) -> Vec<i64> {
    sqlx::query_scalar("SELECT records FROM audit_exports")
        .fetch_all(owner)
        .await
        .expect("completions")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_day_exports_once_within_the_memory_bound() {
    let org = OrgName::new("seven30").unwrap();
    // A day no other test writes: the object key names only the day.
    let day = NaiveDate::from_ymd_opt(2001, 2, 3).unwrap();
    let start = day.and_hms_opt(0, 0, 0).unwrap().and_utc();
    if let Ok(database) = std::env::var(CONTROL_DATABASE) {
        load_whole_day(&database, &org, start).await;
        println!("{CONTROL_PEAK}{}", peak_resident_bytes());
        return;
    }

    let base = std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL");
    let owner_url = daimyo_store::create_test_database(&base)
        .await
        .expect("test database");
    Store::migrate(&owner_url).await.expect("migrate");
    let engine_url = url_for_role(&owner_url, "daimyo_engine");
    let first = Store::connect(&owner_url, &engine_url)
        .await
        .expect("connect");
    let second = Store::connect(&owner_url, &engine_url)
        .await
        .expect("connect");
    let mut owner = PgConnection::connect(&owner_url).await.expect("owner");

    let stores = ObjectStores::new(&StorageConfig::from_env());
    let client = stores.for_bucket(BUCKET).expect("bucket");
    let exporter = AuditExporter::new(stores, BUCKET);
    let key = Path::from("audit/2001/02/03.jsonl.zst");
    // An object left by an earlier run must not pass for this run's archive.
    match client.delete(&key).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
        Err(error) => panic!("delete: {error}"),
    }

    let expected = seed(&mut owner, &org, start).await;
    assert_eq!(expected.records, RECORDS);
    assert!(expected.bytes >= 500 * RECORDS as u64, "{expected:?}");

    // Interrupt after the upload and before the commit: the completion row's
    // insert ends the exporter's own database connection.
    sqlx::raw_sql(
        "CREATE FUNCTION interrupt_export() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$; \
         CREATE TRIGGER interrupt_export BEFORE INSERT ON audit_exports \
         FOR EACH ROW EXECUTE FUNCTION interrupt_export()",
    )
    .execute(&mut owner)
    .await
    .expect("create trigger");
    let interrupted = exporter.export_day(&first, &org, day).await;
    assert!(interrupted.is_err(), "{interrupted:?}");
    client.head(&key).await.expect("interrupted after upload");
    assert_eq!(completions(&mut owner).await, Vec::<i64>::new());
    sqlx::raw_sql("DROP TRIGGER interrupt_export ON audit_exports")
        .execute(&mut owner)
        .await
        .expect("drop trigger");
    // What the interrupted run left stays in the way, cut short, so only a
    // rerun that replaces it can pass.
    client
        .put(&key, "cut short".into())
        .await
        .expect("damage the leftover");

    let (one, two) = tokio::join!(
        exporter.export_day(&first, &org, day),
        exporter.export_day(&second, &org, day)
    );
    let mut reports = [one.expect("export"), two.expect("export")];
    reports.sort_by_key(Option::is_some);
    let [skipped, exported] = reports;
    assert_eq!(skipped, None);
    let report: ExportReport = exported.expect("one exporter exports the day");
    assert_eq!(report.records as i64, RECORDS);
    assert_eq!(report.broken, None);

    let keys: Vec<Path> = client
        .list(Some(&Path::from("audit/2001/02")))
        .map_ok(|object| object.location)
        .try_collect()
        .await
        .expect("list");
    assert_eq!(keys, vec![key.clone()]);
    let (contents, compressed) = archived(client.as_ref(), &key).await;
    assert_eq!(contents, expected);
    assert_eq!(completions(&mut owner).await, vec![RECORDS]);

    // Read last, so it covers the interrupted export, both replicas and the
    // archive check.
    let peak = peak_resident_bytes();
    let control = whole_day_control_peak(&owner_url);
    // Written past the test harness's capture, so a passing CI log shows it.
    writeln!(
        io::stdout(),
        "audit export of {RECORDS} records, {} JSON bytes, {compressed} compressed: \
         peak resident memory {peak} bytes (limit {MAX_PEAK_BYTES}), \
         whole-day control {control} bytes",
        expected.bytes
    )
    .expect("stdout");
    assert!(peak <= MAX_PEAK_BYTES, "peak resident memory {peak} bytes");
    assert!(
        control > MAX_PEAK_BYTES,
        "the whole-day control stayed at {control} bytes, so this day proves nothing"
    );
}
