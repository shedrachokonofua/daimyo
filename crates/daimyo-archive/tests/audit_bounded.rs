//! The audit export of a day far larger than memory should hold, against the
//! real PostgreSQL and object store of the dev stack.
//!
//! One test only: peak resident memory is a property of the whole process, so
//! nothing else may run in it.

use std::io::{self, Write as _};

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use futures::TryStreamExt as _;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode};
use sha2::{Digest as _, Sha256};
use sqlx::{Connection as _, PgConnection};

use daimyo_archive::{ArchiveResult, AuditExporter, CompletionResult, ObjectStores, StorageConfig};
use daimyo_store::Store;
use daimyo_store::audit::{self, AuditRow};
use daimyo_types::ids::OrgName;

const BUCKET: &str = "daimyo-dev";
const RECORDS: i64 = 1_200_000;
const SEED_BATCH: i64 = 10_000;
const MAX_PEAK_BYTES: u64 = 1024 * 1024 * 1024;
/// The most the comparison may add to the memory its process started with. The
/// decompressed archive is about 600 MB, so holding it would exceed this.
const MAX_COMPARISON_GROWTH_BYTES: u64 = 256 * 1024 * 1024;
/// Set for the comparison process: the database whose day has an archive and no
/// completion row.
const COMPARISON_DATABASE: &str = "DAIMYO_AUDIT_COMPARISON_DATABASE";
/// Printed by the comparison process before its two memory figures.
const COMPARISON_MEMORY: &str = "comparison start and peak resident memory bytes: ";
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

/// A memory figure of this process from `/proc/self/status`, in bytes.
fn resident_bytes(field: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("process status");
    let kib: u64 = status
        .lines()
        .find_map(|line| line.strip_prefix(field))
        .and_then(|value| value.split_whitespace().next())
        .and_then(|value| value.parse().ok())
        .expect("memory field");
    kib * 1024
}

/// The most resident memory this process has held.
fn peak_resident_bytes() -> u64 {
    resident_bytes("VmHWM:")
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

/// Runs this test again in its own process, so that the phase `variable` selects
/// is measured alone, and returns the figures it printed after `marker`.
fn child(variable: &str, database: &str, marker: &str) -> Vec<u64> {
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([TEST_NAME, "--exact", "--nocapture"])
        .env(variable, database)
        .output()
        .expect("child process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "child process {}: {stdout}{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    stdout
        .split_once(marker)
        .and_then(|(_, rest)| rest.lines().next())
        .expect("figures")
        .split_whitespace()
        .map(|figure| figure.parse().expect("figure"))
        .collect()
}

/// Two exporters with their own pools reconcile the day that has an archive and
/// no completion row. One compares every record, the other finds it verified.
async fn compare_on_two_replicas(owner_url: &str, org: &OrgName, day: NaiveDate) {
    let engine_url = url_for_role(owner_url, "daimyo_engine");
    let first = Store::connect(&engine_url, &engine_url)
        .await
        .expect("connect");
    let second = Store::connect(&engine_url, &engine_url)
        .await
        .expect("connect");
    let exporter = AuditExporter::new(ObjectStores::new(&StorageConfig::from_env()), BUCKET);
    let start = resident_bytes("VmRSS:");

    let (one, two) = tokio::join!(
        exporter.reconcile_day(&first, org, day),
        exporter.reconcile_day(&second, org, day)
    );
    let peak = peak_resident_bytes();
    let mut reports = [one, two];
    reports.sort_by_key(|report| report.archive.as_str());
    for report in &reports {
        assert_eq!(report.source_count, Some(RECORDS as u64), "{report:?}");
        assert_eq!(report.broken, None, "{report:?}");
    }
    assert_eq!(
        reports.map(|report| (report.archive, report.completion)),
        [
            (ArchiveResult::Matched, CompletionResult::Recorded),
            (
                ArchiveResult::VerifiedEarlier,
                CompletionResult::AlreadyRecorded
            ),
        ]
    );
    println!("{COMPARISON_MEMORY}{start} {peak}");
}

/// Decompresses the object as it downloads and measures it.
async fn archived(client: &dyn ObjectStore, key: &Path) -> (Contents, u64, String) {
    let mut decoder = zstd::stream::write::Decoder::new(Measure::default()).expect("decoder");
    let mut body = client.get(key).await.expect("get").into_stream();
    let mut compressed = 0_u64;
    let mut digest = Sha256::new();
    while let Some(chunk) = body.try_next().await.expect("download") {
        compressed += chunk.len() as u64;
        digest.update(&chunk);
        decoder.write_all(&chunk).expect("decompress");
    }
    decoder.flush().expect("flush");
    (
        decoder.into_inner().finish(),
        compressed,
        hex::encode(digest.finalize()),
    )
}

/// The record count of every completion row, and whether it is verified.
async fn completions(owner: &mut PgConnection) -> Vec<(i64, bool)> {
    sqlx::query_as("SELECT records, verified_at IS NOT NULL FROM audit_exports")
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
    if let Ok(database) = std::env::var(COMPARISON_DATABASE) {
        compare_on_two_replicas(&database, &org, day).await;
        return;
    }

    let base = std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL");
    let owner_url = daimyo_store::create_test_database(&base)
        .await
        .expect("test database");
    Store::migrate(&owner_url).await.expect("migrate");
    let engine_url = url_for_role(&owner_url, "daimyo_engine");
    let store = Store::connect(&engine_url, &engine_url)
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
    let interrupted = exporter.reconcile_day(&store, &org, day).await;
    assert_eq!(
        (interrupted.archive, interrupted.completion),
        (ArchiveResult::Failed, CompletionResult::NotRecorded),
        "{interrupted:?}"
    );
    let uploaded = client.head(&key).await.expect("interrupted after upload");
    assert_eq!(completions(&mut owner).await, vec![]);
    sqlx::raw_sql("DROP TRIGGER interrupt_export ON audit_exports")
        .execute(&mut owner)
        .await
        .expect("drop trigger");

    let second_create = client
        .put_opts(&key, "a second write".into(), PutMode::Create.into())
        .await;
    assert!(
        matches!(
            second_create,
            Err(object_store::Error::AlreadyExists { .. })
        ),
        "{second_create:?}"
    );
    let (contents, compressed, digest) = archived(client.as_ref(), &key).await;
    assert_eq!(contents, expected);
    let upload_peak = peak_resident_bytes();

    let [start_resident, comparison_peak] =
        child(COMPARISON_DATABASE, &owner_url, COMPARISON_MEMORY)[..]
    else {
        panic!("the comparison prints two figures");
    };
    let control = child(CONTROL_DATABASE, &owner_url, CONTROL_PEAK)[0];
    // Written past the test harness's capture, so a passing CI log shows it.
    writeln!(
        io::stdout(),
        "audit export of {RECORDS} records, {} JSON bytes, {compressed} compressed\n\
         upload phase: peak resident memory {upload_peak} bytes (limit {MAX_PEAK_BYTES}), \
         second create refused\n\
         comparison phase: start resident memory {start_resident} bytes, \
         peak {comparison_peak} bytes (limit {MAX_PEAK_BYTES} and start + \
         {MAX_COMPARISON_GROWTH_BYTES})\n\
         whole-day control: {control} bytes",
        expected.bytes
    )
    .expect("stdout");

    let keys: Vec<Path> = client
        .list(Some(&Path::from("audit/2001/02")))
        .map_ok(|object| object.location)
        .try_collect()
        .await
        .expect("list");
    assert_eq!(keys, vec![key.clone()]);
    let after = client.head(&key).await.expect("head");
    assert_eq!(
        (after.e_tag, after.last_modified),
        (uploaded.e_tag, uploaded.last_modified)
    );
    assert_eq!(
        archived(client.as_ref(), &key).await,
        (expected, compressed, digest)
    );
    assert_eq!(completions(&mut owner).await, vec![(RECORDS, true)]);
    assert!(upload_peak <= MAX_PEAK_BYTES, "upload peak {upload_peak}");
    assert!(
        comparison_peak <= MAX_PEAK_BYTES
            && comparison_peak - start_resident <= MAX_COMPARISON_GROWTH_BYTES,
        "comparison went from {start_resident} to {comparison_peak} bytes"
    );
    assert!(
        control > MAX_PEAK_BYTES,
        "the whole-day control stayed at {control} bytes, so this day proves nothing"
    );
}
