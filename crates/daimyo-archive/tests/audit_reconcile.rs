//! Reconciliation of a day's audit archive with the database, against the real
//! PostgreSQL and object store of the dev stack. The exporter connects as
//! `daimyo_engine`, so a missing grant fails here.
//!
//! An object key names only the day, so every test reconciles days of its own.

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};
use sqlx::{Connection as _, PgConnection};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

use daimyo_archive::{
    ArchiveResult, AuditExporter, CompletionResult, DayReport, ObjectStores, StorageConfig,
    run_export_schedule,
};
use daimyo_store::audit::{self, ChainBreak};
use daimyo_store::{Store, orgs};
use daimyo_types::ids::OrgName;

const BUCKET: &str = "daimyo-dev";

/// A migrated database, the exporter and the bucket it writes into.
struct Stack {
    store: Store,
    owner: PgConnection,
    engine_url: String,
    exporter: AuditExporter,
    client: Arc<dyn ObjectStore>,
    org: OrgName,
}

async fn stack() -> Stack {
    Logs::global();
    let base = std::env::var("DAIMYO_TEST_DATABASE_URL").expect("DAIMYO_TEST_DATABASE_URL");
    let owner_url = daimyo_store::create_test_database(&base)
        .await
        .expect("test database");
    Store::migrate(&owner_url).await.expect("migrate");
    let engine_url = url_for_role(&owner_url, "daimyo_engine");
    let stores = ObjectStores::new(&StorageConfig::from_env());
    Stack {
        store: Store::connect(&engine_url, &engine_url)
            .await
            .expect("connect"),
        owner: PgConnection::connect(&owner_url).await.expect("owner"),
        engine_url,
        client: stores.for_bucket(BUCKET).expect("bucket"),
        exporter: AuditExporter::new(stores, BUCKET),
        org: OrgName::new("seven30").unwrap(),
    }
}

/// Rewrites a `postgres://user:pass@host:port/db` URL for another role.
fn url_for_role(url: &str, role: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    format!("{scheme}://{role}:{password}@{tail}")
}

fn date(day: &str) -> NaiveDate {
    day.parse().expect("date")
}

fn key(day: NaiveDate) -> Path {
    Path::from(format!("audit/{}.jsonl.zst", day.format("%Y/%m/%d")))
}

impl Stack {
    /// `day`, with whatever an earlier run left under its key removed.
    async fn day(&self, day: &str) -> NaiveDate {
        let day = date(day);
        match self.client.delete(&key(day)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => panic!("delete: {error}"),
        }
        day
    }

    /// Appends `count` records on `day`, unlinked.
    async fn append(&mut self, day: NaiveDate, count: i64) {
        sqlx::query(
            "INSERT INTO audit (org_id, ts, principal, action, resource, decision, detail, \
             prev_hash, hash, chain_version) \
             SELECT $1, $2 + n * interval '1 second', 'user:shdrch', 'agent::invoke', \
             'tasks/' || n, 'allow', jsonb_build_object('n', n), '', '', 2 \
             FROM generate_series(1, $3::bigint) AS n",
        )
        .bind(self.org.as_str())
        .bind(noon(day))
        .bind(count)
        .execute(&mut self.owner)
        .await
        .expect("append");
    }

    /// Appends `count` records on `day` and links them.
    async fn chain(&mut self, day: NaiveDate, count: i64) {
        self.append(day, count).await;
        audit::link_pending(&self.store).await.expect("link");
    }

    async fn run(&self, day: NaiveDate) -> DayReport {
        self.exporter
            .reconcile_day(&self.store, &self.org, day)
            .await
    }

    /// The completion row of `day`: its count and whether it is verified.
    async fn completion(&mut self, day: NaiveDate) -> Option<(i64, bool)> {
        sqlx::query_as("SELECT records, verified_at IS NOT NULL FROM audit_exports WHERE day = $1")
            .bind(day)
            .fetch_optional(&mut self.owner)
            .await
            .expect("completion")
    }

    /// Leaves a completion row as a release without `verified_at` wrote it.
    async fn old_completion(&mut self, day: NaiveDate, records: i64) {
        sqlx::query(
            "INSERT INTO audit_exports (org_id, day, records) VALUES ($1, $2, $3) \
             ON CONFLICT (org_id, day) DO UPDATE SET records = $3, verified_at = NULL",
        )
        .bind(self.org.as_str())
        .bind(day)
        .bind(records)
        .execute(&mut self.owner)
        .await
        .expect("old completion");
    }

    async fn forget(&mut self, day: NaiveDate) {
        sqlx::query("DELETE FROM audit_exports WHERE day = $1")
            .bind(day)
            .execute(&mut self.owner)
            .await
            .expect("delete completion");
    }

    async fn object(&self, day: NaiveDate) -> Option<Vec<u8>> {
        match self.client.get(&key(day)).await {
            Ok(object) => Some(object.bytes().await.expect("body").to_vec()),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(error) => panic!("get: {error}"),
        }
    }

    /// The archive's JSON Lines.
    async fn lines(&self, day: NaiveDate) -> Vec<String> {
        let object = self.object(day).await.expect("archive");
        let text = zstd::decode_all(object.as_slice()).expect("zstd");
        String::from_utf8(text)
            .expect("utf8")
            .lines()
            .map(str::to_owned)
            .collect()
    }

    /// Replaces the archive, as only something outside the application can.
    async fn put(&self, day: NaiveDate, object: Vec<u8>) {
        self.client
            .put(&key(day), object.into())
            .await
            .expect("put");
    }
}

fn noon(day: NaiveDate) -> DateTime<Utc> {
    day.and_hms_opt(12, 0, 0).expect("noon").and_utc()
}

fn compressed(lines: &[String]) -> Vec<u8> {
    let text: String = lines.iter().map(|line| format!("{line}\n")).collect();
    zstd::encode_all(text.as_bytes(), 1).expect("zstd")
}

#[track_caller]
fn assert_outcome(
    report: &DayReport,
    source_count: u64,
    archive: ArchiveResult,
    completion: CompletionResult,
) {
    assert_eq!(
        (report.source_count, report.archive, report.completion),
        (Some(source_count), archive, completion),
        "{report:?}"
    );
}

use ArchiveResult::{Created, Failed, Matched, Mismatch, Unrecoverable, VerifiedEarlier};
use CompletionResult::{AlreadyRecorded, NotRecorded, Recorded};

#[tokio::test]
async fn a_day_with_neither_is_exported_once_and_then_left_alone() {
    let mut stack = stack().await;
    let day = stack.day("2002-01-01").await;
    stack.chain(day, 3).await;

    let report = stack.run(day).await;
    assert_outcome(&report, 3, Created, Recorded);
    assert_eq!(report.broken, None);
    assert_eq!(stack.lines(day).await.len(), 3);
    assert_eq!(stack.completion(day).await, Some((3, true)));

    // A verified day is answered from its row: no rows or archive are read.
    stack.client.delete(&key(day)).await.expect("delete");
    let again = stack.run(day).await;
    assert_outcome(&again, 3, VerifiedEarlier, AlreadyRecorded);
    assert_eq!(stack.object(day).await, None);
}

#[tokio::test]
async fn an_empty_day_and_a_missing_day_get_archives() {
    let mut stack = stack().await;
    let empty = stack.day("2002-02-01").await;
    let missing = stack.day("2002-02-02").await;
    let after = stack.day("2002-02-03").await;
    stack.chain(missing, 2).await;
    stack.chain(after, 1).await;
    assert_outcome(&stack.run(after).await, 1, Created, Recorded);

    assert_outcome(&stack.run(empty).await, 0, Created, Recorded);
    assert_outcome(&stack.run(missing).await, 2, Created, Recorded);
    assert_eq!(stack.lines(empty).await, Vec::<String>::new());
    assert_eq!(stack.completion(empty).await, Some((0, true)));
    assert_eq!(stack.completion(missing).await, Some((2, true)));
}

/// An archive with no row, and one whose row predates `verified_at`: both are
/// compared, recorded as verified and left byte for byte.
#[tokio::test]
async fn an_existing_archive_that_matches_is_recorded_as_verified() {
    let mut stack = stack().await;
    let day = stack.day("2002-03-01").await;
    stack.chain(day, 3).await;
    assert_outcome(&stack.run(day).await, 3, Created, Recorded);
    // The same JSON values, written differently: key order and compression.
    let reordered: Vec<String> = stack
        .lines(day)
        .await
        .iter()
        .map(|line| {
            let value: serde_json::Value = serde_json::from_str(line).expect("json");
            serde_json::to_string(&value).expect("json")
        })
        .collect();
    let object = compressed(&reordered);
    stack.put(day, object.clone()).await;

    stack.forget(day).await;
    assert_outcome(&stack.run(day).await, 3, Matched, Recorded);
    assert_eq!(stack.completion(day).await, Some((3, true)));

    stack.old_completion(day, 3).await;
    assert_outcome(&stack.run(day).await, 3, Matched, Recorded);
    assert_eq!(stack.completion(day).await, Some((3, true)));
    assert_eq!(stack.object(day).await, Some(object));
}

#[tokio::test]
async fn a_row_without_an_archive_is_recreated_only_when_the_counts_agree() {
    let mut stack = stack().await;
    let day = stack.day("2002-04-01").await;
    stack.chain(day, 2).await;

    stack.old_completion(day, 5).await;
    let report = stack.run(day).await;
    assert_outcome(&report, 2, Unrecoverable, NotRecorded);
    assert_eq!(stack.object(day).await, None);
    assert_eq!(stack.completion(day).await, Some((5, false)));

    stack.old_completion(day, 2).await;
    assert_outcome(&stack.run(day).await, 2, Created, Recorded);
    assert_eq!(stack.lines(day).await.len(), 2);
    assert_eq!(stack.completion(day).await, Some((2, true)));
}

#[tokio::test]
async fn a_mismatched_archive_is_reported_and_never_changed() {
    let mut stack = stack().await;
    let day = stack.day("2002-05-01").await;
    stack.chain(day, 3).await;
    assert_outcome(&stack.run(day).await, 3, Created, Recorded);
    let lines = stack.lines(day).await;
    stack.forget(day).await;

    let mut edited = lines.clone();
    edited[1] = edited[1].replace("\"n\":2", "\"n\":9");
    assert_ne!(edited, lines);
    let mut extra = lines.clone();
    extra.push(lines[2].clone());
    let whole = compressed(&lines);
    let objects = [
        ("short", compressed(&lines[..2])),
        ("long", compressed(&extra)),
        ("edited", compressed(&edited)),
        // The same records and count, with two of them swapped.
        (
            "reordered",
            compressed(&[lines[1].clone(), lines[0].clone(), lines[2].clone()]),
        ),
        ("cut", whole[..whole.len() - 4].to_vec()),
        ("not zstd", b"cut short".to_vec()),
    ];
    for (what, object) in objects {
        stack.put(day, object.clone()).await;
        for row in [false, true] {
            if row {
                stack.old_completion(day, 3).await;
            } else {
                stack.forget(day).await;
            }
            let report = stack.run(day).await;
            assert_outcome(&report, 3, Mismatch, NotRecorded);
            assert_eq!(
                stack.object(day).await.as_deref(),
                Some(&object[..]),
                "{what}"
            );
            assert_eq!(
                stack.completion(day).await,
                row.then_some((3, false)),
                "{what}"
            );
        }
    }

    // A count the database disagrees with is not overridden by a good archive.
    stack.put(day, whole.clone()).await;
    stack.old_completion(day, 2).await;
    assert_outcome(&stack.run(day).await, 3, Mismatch, NotRecorded);
    assert_eq!(stack.object(day).await, Some(whole));
}

#[tokio::test]
async fn a_break_in_both_copies_is_reported_and_does_not_hide_the_archive() {
    let mut stack = stack().await;
    let day = stack.day("2002-06-01").await;
    stack.chain(day, 4).await;
    // Only the owner can, and only with the append-only trigger disabled.
    for statement in [
        "ALTER TABLE audit DISABLE TRIGGER audit_append_only",
        "UPDATE audit SET detail = '{\"n\": 99}'::jsonb WHERE id = 3",
        "ALTER TABLE audit ENABLE TRIGGER audit_append_only",
    ] {
        sqlx::query(statement)
            .execute(&mut stack.owner)
            .await
            .expect("tamper");
    }

    for archive in [Created, Matched] {
        stack.forget(day).await;
        let report = stack.run(day).await;
        assert_outcome(&report, 4, archive, Recorded);
        match report.broken.expect("the chain must not verify") {
            ChainBreak::Broken { index, id, reason } => {
                assert_eq!((index, id), (2, 3));
                assert!(reason.contains("hash"), "reason: {reason}");
            }
        }
    }
}

#[tokio::test]
async fn a_day_never_advances_past_an_unlinked_row() {
    let mut stack = stack().await;
    let day = stack.day("2002-07-01").await;
    stack.chain(day, 2).await;
    stack.append(day, 1).await;

    let report = stack.run(day).await;
    assert_eq!(
        (report.source_count, report.archive, report.completion),
        (None, Failed, NotRecorded),
        "{report:?}"
    );
    assert_eq!(stack.object(day).await, None);
    assert_eq!(stack.completion(day).await, None);

    // The next pass retries it.
    audit::link_pending(&stack.store).await.expect("link");
    assert_outcome(&stack.run(day).await, 3, Created, Recorded);
}

#[tokio::test]
async fn two_replicas_export_a_day_once() {
    let mut stack = stack().await;
    let day = stack.day("2002-08-01").await;
    stack.chain(day, 2).await;
    let replica = Store::connect(&stack.engine_url, &stack.engine_url)
        .await
        .expect("replica");

    let (first, second) = tokio::join!(
        stack.run(day),
        stack.exporter.reconcile_day(&replica, &stack.org, day),
    );
    let mut outcomes = [first, second].map(|report| (report.archive, report.completion));
    outcomes.sort_by_key(|(archive, _)| archive.as_str());
    assert_eq!(
        outcomes,
        [(Created, Recorded), (VerifiedEarlier, AlreadyRecorded)]
    );
}

#[tokio::test]
async fn an_export_interrupted_after_upload_is_verified_by_the_next_pass() {
    let mut stack = stack().await;
    let day = stack.day("2002-09-01").await;
    stack.chain(day, 3).await;
    // The completion row's insert ends the exporter's own connection.
    sqlx::raw_sql(
        "CREATE FUNCTION interrupt_export() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$; \
         CREATE TRIGGER interrupt_export BEFORE INSERT ON audit_exports \
         FOR EACH ROW EXECUTE FUNCTION interrupt_export()",
    )
    .execute(&mut stack.owner)
    .await
    .expect("create trigger");
    assert_outcome(&stack.run(day).await, 3, Failed, NotRecorded);
    let uploaded = stack.object(day).await.expect("interrupted after upload");
    assert_eq!(stack.completion(day).await, None);
    sqlx::raw_sql("DROP TRIGGER interrupt_export ON audit_exports")
        .execute(&mut stack.owner)
        .await
        .expect("drop trigger");

    assert_outcome(&stack.run(day).await, 3, Matched, Recorded);
    assert_eq!(stack.object(day).await, Some(uploaded));
    assert_eq!(stack.completion(day).await, Some((3, true)));
}

#[tokio::test]
async fn the_engine_role_may_change_only_verified_at() {
    let mut stack = stack().await;
    let day = date("2002-10-01");
    stack.old_completion(day, 1).await;
    let mut engine = PgConnection::connect(&stack.engine_url)
        .await
        .expect("engine");
    for statement in [
        "UPDATE audit_exports SET records = 2",
        "UPDATE audit_exports SET day = day + 1",
        "UPDATE audit_exports SET org_id = 'other'",
        "UPDATE audit_exports SET exported_at = now()",
        "DELETE FROM audit_exports",
    ] {
        let error = sqlx::query(statement)
            .execute(&mut engine)
            .await
            .expect_err(statement);
        assert!(
            error.to_string().contains("permission denied"),
            "{statement}: {error}"
        );
    }
}

/// The log lines of every test in this binary. One process-wide subscriber,
/// so no test's thread can cache a log line as disabled.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    fn global() -> &'static Logs {
        static LOGS: OnceLock<Logs> = OnceLock::new();
        LOGS.get_or_init(|| {
            let logs = Logs::default();
            let sink = logs.clone();
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || sink.clone())
                .init();
            logs
        })
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().expect("logs").clone()).expect("utf8")
    }
}

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("logs").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// How long before 00:15 the schedule's test clock starts.
const LEAD: TimeDelta = TimeDelta::seconds(20);

impl Stack {
    /// Runs the export schedule on a clock that starts [`LEAD`] before
    /// 00:15 on `today`, until the day before has its completion row. Returns
    /// the days that had one a second after the start, and at the end.
    async fn schedule(
        &mut self,
        today: NaiveDate,
        reconcile_from: Option<NaiveDate>,
    ) -> (Vec<NaiveDate>, Vec<NaiveDate>) {
        let start = today.and_hms_opt(0, 15, 0).expect("00:15").and_utc() - LEAD;
        let began = Instant::now();
        let clock = move || start + began.elapsed();
        let shutdown = CancellationToken::new();
        let store = self.store.share();
        let storage = StorageConfig::from_env();
        let stop = shutdown.clone();
        let run = tokio::spawn(async move {
            run_export_schedule(&store, &storage, reconcile_from, clock, || async {}, &stop).await;
        });
        // A pass at start has until the 00:15 run. Without one there is
        // nothing to wait for.
        let expected = if reconcile_from.is_some() { 8 } else { 0 };
        tokio::time::sleep(Duration::from_secs(1)).await;
        let mut at_start = self.recorded().await;
        while at_start.len() < expected {
            assert!(
                began.elapsed() < Duration::from_secs(15),
                "no pass at start"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
            at_start = self.recorded().await;
        }
        let yesterday = today.pred_opt().expect("yesterday");
        let deadline = Instant::now() + Duration::from_secs(60);
        while !self.recorded().await.contains(&yesterday) {
            assert!(Instant::now() < deadline, "the 00:15 run never recorded");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        shutdown.cancel();
        run.await.expect("schedule");
        (at_start, self.recorded().await)
    }

    async fn recorded(&mut self) -> Vec<NaiveDate> {
        sqlx::query_scalar("SELECT day FROM audit_exports ORDER BY day")
            .fetch_all(&mut self.owner)
            .await
            .expect("completion days")
    }
}

#[tokio::test]
async fn recovery_stays_off_until_a_first_day_is_configured() {
    let logs = Logs::global();
    let mut stack = stack().await;
    let mut tx = stack.store.engine_tx().await.expect("tx");
    orgs::upsert(&mut tx, stack.org.as_str(), &serde_json::json!({}), 1)
        .await
        .expect("org");
    tx.commit().await.expect("commit");
    let mut week = Vec::new();
    for day in 1..=9 {
        week.push(stack.day(&format!("2003-03-{day:02}")).await);
    }
    let today = date("2003-03-10");

    // As a release with the old values: nothing at start, and at 00:15 only
    // the previous day.
    let (at_start, at_end) = stack.schedule(today, None).await;
    assert_eq!(at_start, []);
    assert_eq!(at_end, [week[8]]);
    for &day in &week[..8] {
        assert!(stack.object(day).await.is_none(), "{day} was written");
    }
    assert!(logs.text().contains("mode=\"off\""), "{}", logs.text());

    // The control: the same data with the date set recovers the older days.
    stack.forget(week[8]).await;
    let (at_start, at_end) = stack.schedule(today, Some(week[0])).await;
    assert_eq!(at_start, week[..8]);
    assert_eq!(at_end, week);
    let text = logs.text();
    assert!(text.contains("mode=\"on\""), "{text}");
    assert!(
        text.lines().any(|line| {
            line.contains("day=2003-03-09 source_count=0")
                && line.contains("completion_result=\"recorded\"")
        }),
        "{text}"
    );
}
