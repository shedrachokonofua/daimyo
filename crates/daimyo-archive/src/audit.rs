//! Reconciliation of each UTC day of an org's audit chain with its archive in
//! the org's bucket (§15.2). An existing archive is never replaced.

use std::io::{self, Write as _};

use bytes::Bytes;
use chrono::{DateTime, Days, NaiveDate, TimeDelta, Utc};
use daimyo_store::audit::{self, AuditRow, ChainBreak, ChainVerifier, ExportClaim, LinkedDay};
use daimyo_store::{Store, StoreError};
use daimyo_types::ids::OrgName;
use object_store::path::Path;
use object_store::{ObjectStoreExt as _, PutPayload};
use sqlx::PgConnection;

use crate::compare::{ArchiveLines, Unread, same_record};
use crate::error::{ArchiveError, Result};
use crate::record::{JSONL_ZSTD_LEVEL, audit_key};
use crate::store::{ObjectStores, create_only};

/// The largest compressed archive of one day, far above a real day's size: 1.2
/// million records compress to well under a quarter of it. The compressed
/// bytes are the only part of an export that grows with the day.
const MAX_ARCHIVE_BYTES: usize = 512 * 1024 * 1024;

/// The size of each buffer the compressed archive is held and uploaded in.
const CHUNK_BYTES: usize = 8 * 1024 * 1024;

/// Days before today that every pass reconciles, whatever the configuration.
const RECENT_DAYS: u64 = 7;

/// How long after midnight UTC the previous day becomes eligible.
const SETTLE: TimeDelta = TimeDelta::minutes(15);

/// The days a pass at `now` reconciles, oldest first: from the earlier of
/// `reconcile_from` and a week ago, through yesterday, or through the day
/// before until 00:15 UTC.
pub fn reconcile_days(
    now: DateTime<Utc>,
    reconcile_from: Option<NaiveDate>,
) -> impl Iterator<Item = NaiveDate> {
    let week_ago = now.date_naive() - Days::new(RECENT_DAYS);
    let first = reconcile_from.map_or(week_ago, |from| from.min(week_ago));
    let last = (now - SETTLE).date_naive() - Days::new(1);
    first.iter_days().take_while(move |&day| day <= last)
}

/// What a pass found or did about a day's archive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArchiveResult {
    /// The archive was written from the database.
    Created,
    /// The stored archive holds exactly the database's records.
    Matched,
    /// An earlier pass created or matched it; nothing was read again.
    VerifiedEarlier,
    /// The stored archive or completion row disagrees with the database. An
    /// owner has to review it.
    Mismatch,
    /// The completion row counts records the database no longer holds, and
    /// there is no archive.
    Unrecoverable,
    /// The day could not be read or written; the next pass retries it.
    Failed,
}

impl ArchiveResult {
    /// The value logged.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Matched => "matched",
            Self::VerifiedEarlier => "verified_earlier",
            Self::Mismatch => "mismatch",
            Self::Unrecoverable => "unrecoverable",
            Self::Failed => "failed",
        }
    }
}

/// What happened to a day's completion row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompletionResult {
    /// This pass wrote the row, or marked it verified.
    Recorded,
    /// It was verified before this pass.
    AlreadyRecorded,
    /// Nothing was written.
    NotRecorded,
}

impl CompletionResult {
    /// The value logged.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Recorded => "recorded",
            Self::AlreadyRecorded => "already_recorded",
            Self::NotRecorded => "not_recorded",
        }
    }
}

/// The outcome of reconciling one day of one org.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DayReport {
    /// Records the database holds for the day, or the completion row's count
    /// for a day verified earlier; `None` when the day could not be counted.
    pub source_count: Option<u64>,
    /// What became of the archive.
    pub archive: ArchiveResult,
    /// What became of the completion row.
    pub completion: CompletionResult,
    /// The first record read that breaks the chain. It does not stop the
    /// export: the archive holds what the database holds.
    pub broken: Option<ChainBreak>,
    /// Why the day is a mismatch, unrecoverable or failed.
    pub reason: Option<String>,
}

impl DayReport {
    /// The one line each pass logs for each org and day.
    fn log(&self, org: &OrgName, day: NaiveDate) {
        let needs_review =
            self.completion == CompletionResult::NotRecorded || self.broken.is_some();
        macro_rules! line {
            ($level:ident) => {
                tracing::$level!(
                    %org,
                    %day,
                    source_count = self.source_count,
                    archive_result = self.archive.as_str(),
                    completion_result = self.completion.as_str(),
                    broken = self.broken.as_ref().map(tracing::field::display),
                    reason = self.reason.as_deref(),
                    "audit day reconciled"
                )
            };
        }
        if needs_review {
            line!(warn);
        } else {
            line!(info);
        }
    }
}

/// Why a day ended without a completion.
struct Refusal {
    archive: ArchiveResult,
    reason: String,
}

impl Refusal {
    fn mismatch(reason: impl Into<String>) -> Self {
        Self {
            archive: ArchiveResult::Mismatch,
            reason: reason.into(),
        }
    }
}

impl<E: Into<ArchiveError>> From<E> for Refusal {
    fn from(error: E) -> Self {
        Self {
            archive: ArchiveResult::Failed,
            reason: error.into().to_string(),
        }
    }
}

/// What has been learned about a day, kept whether or not it completes.
#[derive(Default)]
struct Evidence {
    source_count: Option<u64>,
    broken: Option<ChainBreak>,
}

/// A day's linked records in chain order, verified page by page.
struct DayRows<'a> {
    org: &'a OrgName,
    pages: LinkedDay,
    chain: Option<ChainVerifier>,
}

impl<'a> DayRows<'a> {
    async fn open(conn: &mut PgConnection, org: &'a OrgName, day: NaiveDate) -> Result<Self> {
        Ok(Self {
            org,
            pages: LinkedDay::open(conn, org, day).await?,
            chain: None,
        })
    }

    /// The next page, its first chain break recorded in `evidence`.
    async fn next_page(
        &mut self,
        conn: &mut PgConnection,
        evidence: &mut Evidence,
    ) -> Result<Vec<AuditRow>> {
        let rows = self.pages.next_page(conn).await?;
        let Some(first) = rows.first() else {
            return Ok(rows);
        };
        // A day is a segment of the org's chain, so it only verifies when its
        // first record links to the record immediately preceding it in `seq`
        // order — the genesis hash when the org's chain starts on this day.
        // Without the anchor every day but the org's first would report a
        // break at index 0, hiding the records that really broke.
        if self.chain.is_none() {
            let anchor = match first.seq {
                Some(seq) if seq > 1 => audit::hash_at_seq(conn, self.org, seq - 1).await?,
                _ => None,
            };
            let anchor = anchor.as_deref().unwrap_or(audit::GENESIS_PREV_HASH);
            self.chain = Some(ChainVerifier::new(anchor));
        }
        if evidence.broken.is_none()
            && let Some(chain) = self.chain.as_mut()
        {
            evidence.broken = chain.verify(&rows).err();
        }
        Ok(rows)
    }
}

/// Keeps one bucket's daily audit archives complete.
pub struct AuditExporter {
    stores: ObjectStores,
    /// Bucket the org's audit log is exported to.
    bucket: String,
}

impl AuditExporter {
    /// Builds an exporter writing into `bucket`.
    pub fn new(stores: ObjectStores, bucket: impl Into<String>) -> Self {
        Self {
            stores,
            bucket: bucket.into(),
        }
    }

    /// Brings `org`'s `day` to a verified archive and completion row, or says
    /// why it cannot, and logs one line about it.
    ///
    /// One engine transaction holds [`audit::claim_export`]'s advisory lock on
    /// (org, day) until it commits, so a second replica waits and then finds
    /// the day verified. A day without an archive is written to
    /// `audit/<yyyy>/<mm>/<dd>.jsonl.zst` with a create-only upload. A day
    /// with one is compared record by record. The completion row is written
    /// only when the archive was created or matches.
    ///
    /// The day's linked records are read in chain (`seq`) order a page at a
    /// time, so memory does not grow with the day beyond the compressed
    /// archive being uploaded, which is limited to 512 MiB. A day at or after
    /// an unlinked row fails, so export never advances past one.
    pub async fn reconcile_day(&self, store: &Store, org: &OrgName, day: NaiveDate) -> DayReport {
        let mut evidence = Evidence::default();
        let outcome = self.reconcile(store, org, day, &mut evidence).await;
        let (archive, completion, reason) = match outcome {
            Ok(ArchiveResult::VerifiedEarlier) => (
                ArchiveResult::VerifiedEarlier,
                CompletionResult::AlreadyRecorded,
                None,
            ),
            Ok(archive) => (archive, CompletionResult::Recorded, None),
            Err(refusal) => (
                refusal.archive,
                CompletionResult::NotRecorded,
                Some(refusal.reason),
            ),
        };
        let report = DayReport {
            source_count: evidence.source_count,
            archive,
            completion,
            broken: evidence.broken,
            reason,
        };
        report.log(org, day);
        report
    }

    async fn reconcile(
        &self,
        store: &Store,
        org: &OrgName,
        day: NaiveDate,
        evidence: &mut Evidence,
    ) -> std::result::Result<ArchiveResult, Refusal> {
        let mut conn = store.engine_tx().await?;
        let recorded = match audit::claim_export(&mut conn, org, day).await? {
            ExportClaim::Verified { records } => {
                evidence.source_count = Some(records.max(0).unsigned_abs());
                return Ok(ArchiveResult::VerifiedEarlier);
            }
            ExportClaim::UnlinkedPending(unlinked) => {
                return Err(ArchiveError::AuditUnlinked {
                    org: org.to_string(),
                    day,
                    unlinked,
                }
                .into());
            }
            ExportClaim::Claimed { recorded } => recorded,
        };
        let rows = DayRows::open(&mut conn, org, day).await?;
        let count = rows.pages.records();
        evidence.source_count = Some(count);

        let client = self.stores.for_bucket(&self.bucket)?;
        let key = Path::from(audit_key(day));
        let stored = match client.head(&key).await {
            Ok(meta) => Some(meta),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(error) => return Err(error.into()),
        };
        if let Some(recorded) = recorded
            && u64::try_from(recorded) != Ok(count)
        {
            return Err(Refusal {
                archive: if stored.is_some() {
                    ArchiveResult::Mismatch
                } else {
                    ArchiveResult::Unrecoverable
                },
                reason: format!(
                    "the completion row counts {recorded} records, the database holds {count}"
                ),
            });
        }
        let archive = match stored {
            Some(meta) => {
                let lines = ArchiveLines::new(client.as_ref(), &key, meta)?;
                compare(&mut conn, rows, lines, evidence).await?;
                ArchiveResult::Matched
            }
            None => {
                let payload = self.build(&mut conn, rows, day, evidence).await?;
                match create_only(client.as_ref(), &key, payload).await {
                    Ok(_) => ArchiveResult::Created,
                    // Another writer, or a retried request whose first answer
                    // was lost: what is there has to prove itself.
                    Err(object_store::Error::AlreadyExists { .. }) => {
                        let meta = client.head(&key).await?;
                        let lines = ArchiveLines::new(client.as_ref(), &key, meta)?;
                        let rows = DayRows::open(&mut conn, org, day).await?;
                        compare(&mut conn, rows, lines, evidence).await?;
                        ArchiveResult::Matched
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        };
        match recorded {
            Some(_) => audit::mark_export_verified(&mut conn, org, day).await?,
            None => audit::record_export(&mut conn, org, day, count).await?,
        }
        conn.commit().await.map_err(StoreError::from)?;
        Ok(archive)
    }

    /// The day's compressed JSON Lines.
    async fn build(
        &self,
        conn: &mut PgConnection,
        mut rows: DayRows<'_>,
        day: NaiveDate,
        evidence: &mut Evidence,
    ) -> Result<PutPayload> {
        let org = rows.org;
        let too_large = |error: io::Error| match error.kind() {
            io::ErrorKind::FileTooLarge => ArchiveError::AuditTooLarge {
                org: org.to_string(),
                day,
                limit: MAX_ARCHIVE_BYTES,
            },
            _ => ArchiveError::Body(error),
        };
        let mut archive = DayArchive::new(MAX_ARCHIVE_BYTES)?;
        loop {
            let page = rows.next_page(conn, evidence).await?;
            if page.is_empty() {
                return archive.finish().map_err(too_large);
            }
            archive.push(&page).map_err(too_large)?;
        }
    }
}

/// Succeeds only when `lines` hold exactly the day's records, in chain order.
async fn compare(
    conn: &mut PgConnection,
    mut rows: DayRows<'_>,
    mut lines: ArchiveLines<'_>,
    evidence: &mut Evidence,
) -> std::result::Result<(), Refusal> {
    let unread = |error| match error {
        Unread::Corrupt(reason) => Refusal::mismatch(format!("unreadable archive: {reason}")),
        Unread::Failed(error) => error.into(),
    };
    let mut expected = Vec::new();
    let mut compared = 0_u64;
    loop {
        let page = rows.next_page(conn, evidence).await?;
        if page.is_empty() {
            break;
        }
        for row in &page {
            let Some(line) = lines.next().await.map_err(unread)? else {
                return Err(Refusal::mismatch(format!(
                    "the archive ends after {compared} records"
                )));
            };
            if !same_record(line, row, &mut expected).map_err(io::Error::from)? {
                return Err(Refusal::mismatch(format!(
                    "archive record {compared} differs from audit row {}",
                    row.id
                )));
            }
            compared += 1;
        }
    }
    if lines.next().await.map_err(unread)?.is_some() {
        return Err(Refusal::mismatch(format!(
            "the archive holds more than the day's {compared} records"
        )));
    }
    Ok(())
}

/// A day's JSON Lines, one record per line, compressed as records arrive.
struct DayArchive {
    encoder: zstd::stream::write::Encoder<'static, Chunks>,
    /// The line being encoded, reused between records.
    line: Vec<u8>,
}

impl DayArchive {
    /// An empty archive that may grow to `limit` compressed bytes.
    fn new(limit: usize) -> io::Result<Self> {
        let chunks = Chunks {
            full: Vec::new(),
            tail: Vec::new(),
            len: 0,
            limit,
        };
        Ok(Self {
            encoder: zstd::stream::write::Encoder::new(chunks, JSONL_ZSTD_LEVEL)?,
            line: Vec::new(),
        })
    }

    /// Appends `rows`.
    fn push(&mut self, rows: &[AuditRow]) -> io::Result<()> {
        for row in rows {
            self.line.clear();
            serde_json::to_writer(&mut self.line, row)?;
            self.line.push(b'\n');
            self.encoder.write_all(&self.line)?;
        }
        Ok(())
    }

    /// Ends the zstd stream and hands over its buffers, uncopied. An archive
    /// with no records is a valid, empty stream.
    fn finish(self) -> io::Result<PutPayload> {
        let mut chunks = self.encoder.finish()?;
        chunks.full.push(chunks.tail.into());
        Ok(chunks.full.into_iter().collect())
    }
}

/// Compressed output held in fixed-size buffers, so growth never copies what
/// is already written. Writing past `limit` fails with
/// [`io::ErrorKind::FileTooLarge`].
struct Chunks {
    full: Vec<Bytes>,
    tail: Vec<u8>,
    len: usize,
    limit: usize,
}

impl io::Write for Chunks {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.limit - self.len {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let taken = buf.len().min(CHUNK_BYTES - self.tail.len());
        self.tail.extend_from_slice(&buf[..taken]);
        self.len += taken;
        if self.tail.len() == CHUNK_BYTES {
            self.full.push(std::mem::take(&mut self.tail).into());
        }
        Ok(taken)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_window_reaches_back_a_week_or_to_the_configured_day() {
        let at = |time: &str| time.parse::<DateTime<Utc>>().expect("time");
        let date = |day: &str| day.parse::<NaiveDate>().expect("date");
        let window = |now: &str, from: Option<&str>| {
            let days: Vec<NaiveDate> = reconcile_days(at(now), from.map(date)).collect();
            (days[0], days[days.len() - 1], days.len())
        };
        assert_eq!(
            window("2027-01-10T00:15:00Z", None),
            (date("2027-01-03"), date("2027-01-09"), 7)
        );
        // Yesterday waits for 00:15.
        assert_eq!(
            window("2027-01-10T00:14:59Z", None),
            (date("2027-01-03"), date("2027-01-08"), 6)
        );
        assert_eq!(
            window("2027-01-10T12:00:00Z", Some("2026-12-24")),
            (date("2026-12-24"), date("2027-01-09"), 17)
        );
        // A later configured day never narrows the week.
        assert_eq!(
            window("2027-01-10T12:00:00Z", Some("2027-01-08")),
            (date("2027-01-03"), date("2027-01-09"), 7)
        );
    }

    #[test]
    fn an_empty_day_is_a_valid_empty_archive() {
        let payload = DayArchive::new(MAX_ARCHIVE_BYTES)
            .expect("encoder")
            .finish()
            .expect("finish");
        let compressed: Vec<u8> = payload.iter().flatten().copied().collect();
        assert!(!compressed.is_empty());
        let text = zstd::decode_all(compressed.as_slice()).expect("zstd stream");
        assert!(text.is_empty(), "{text:?}");
    }

    #[test]
    fn an_archive_past_its_limit_fails() {
        let mut archive = DayArchive::new(4).expect("encoder");
        let row = AuditRow {
            id: 1,
            seq: Some(1),
            org: "seven30".to_owned(),
            ts: chrono::Utc::now(),
            principal: "user:shdrch".to_owned(),
            act: None,
            action: "task::cancel".to_owned(),
            resource: "agents/marrow".to_owned(),
            decision: "allow".to_owned(),
            policy_ids: Vec::new(),
            request_id: None,
            detail: serde_json::json!({}),
            prev_hash: None,
            hash: None,
        };
        let error = archive
            .push(std::slice::from_ref(&row))
            .and_then(|()| archive.finish().map(drop))
            .expect_err("over the limit");
        assert_eq!(error.kind(), io::ErrorKind::FileTooLarge);
    }
}
