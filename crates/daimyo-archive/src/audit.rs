//! Daily export of an org's audit chain to its bucket (§15.2).

use std::io::{self, Write as _};

use bytes::Bytes;
use chrono::NaiveDate;
use daimyo_store::audit::{self, AuditRow, ChainBreak, ChainVerifier, ExportClaim, LinkedDay};
use daimyo_store::{Store, StoreError};
use daimyo_types::ids::OrgName;
use object_store::path::Path;
use object_store::{ObjectStoreExt as _, PutPayload};

use crate::error::{ArchiveError, Result};
use crate::record::{JSONL_ZSTD_LEVEL, audit_key};
use crate::store::ObjectStores;

/// The largest compressed archive of one day, far above a real day's size: 1.2
/// million records compress to well under a quarter of it. The compressed
/// bytes are the only part of an export that grows with the day.
const MAX_ARCHIVE_BYTES: usize = 512 * 1024 * 1024;

/// The size of each buffer the compressed archive is held and uploaded in.
const CHUNK_BYTES: usize = 8 * 1024 * 1024;

/// What one day's export wrote and whether its chain verified.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportReport {
    /// The object key the day was written to.
    pub key: String,
    /// Records exported.
    pub records: usize,
    /// The first record that breaks the chain, when the day does not verify.
    pub broken: Option<ChainBreak>,
}

/// Exports one UTC day of an org's audit log to its bucket.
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

    /// Exports `day` for `org` and reports whether the day's chain verifies;
    /// `None` when another replica already exported the day.
    ///
    /// Every replica runs the daily export, so the export runs in one engine
    /// transaction that holds [`audit::claim_export`]'s advisory lock on
    /// (org, day) until it commits the [`audit::record_export`] row: a second
    /// replica waits for the first, then finds the row and skips. A failed
    /// export rolls back and leaves the day for the next attempt.
    ///
    /// The day's linked records are read in chain (`seq`) order a page at a
    /// time with [`LinkedDay`], verified and compressed page by page, and written to `audit/<yyyy>/<mm>/<dd>.jsonl.zst`
    /// whether or not the chain holds: a broken chain is reported in
    /// [`ExportReport::broken`], not hidden. If any unlinked rows exist on or
    /// before `day`, export returns [`ArchiveError::AuditUnlinked`] without
    /// recording `audit_exports`, so a day never advances past an unlinked row.
    /// A day whose compressed archive passes 512 MiB fails with
    /// [`ArchiveError::AuditTooLarge`] before anything is uploaded.
    pub async fn export_day(
        &self,
        store: &Store,
        org: &OrgName,
        day: NaiveDate,
    ) -> Result<Option<ExportReport>> {
        let mut conn = store.engine_tx().await?;
        match audit::claim_export(&mut conn, org, day).await? {
            ExportClaim::AlreadyExported => return Ok(None),
            ExportClaim::UnlinkedPending(unlinked) => {
                return Err(ArchiveError::AuditUnlinked {
                    org: org.to_string(),
                    day,
                    unlinked,
                });
            }
            ExportClaim::Claimed => {}
        }
        let mut day_rows = LinkedDay::open(&mut conn, org, day).await?;
        let mut archive = DayArchive::new(MAX_ARCHIVE_BYTES)?;
        let too_large = |error: io::Error| match error.kind() {
            io::ErrorKind::FileTooLarge => ArchiveError::AuditTooLarge {
                org: org.to_string(),
                day,
                limit: MAX_ARCHIVE_BYTES,
            },
            _ => ArchiveError::Body(error),
        };
        let mut chain = None;
        let mut broken = None;
        let mut records = 0;
        loop {
            let rows = day_rows.next_page(&mut conn).await?;
            let Some(first) = rows.first() else {
                break;
            };
            // A day is a segment of the org's chain, so it only verifies when
            // its first record links to the record immediately preceding it in
            // `seq` order — the genesis hash when the org's chain starts on
            // this day. Without the anchor every day but the org's first would
            // report a break at index 0, hiding the records that really broke.
            if chain.is_none() {
                let anchor = match first.seq {
                    Some(seq) if seq > 1 => audit::hash_at_seq(&mut conn, org, seq - 1).await?,
                    _ => None,
                };
                let anchor = anchor.as_deref().unwrap_or(audit::GENESIS_PREV_HASH);
                chain = Some(ChainVerifier::new(anchor));
            }
            if broken.is_none()
                && let Some(chain) = chain.as_mut()
            {
                broken = chain.verify(&rows).err();
            }
            records += rows.len();
            archive.push(&rows).map_err(too_large)?;
        }
        let payload = archive.finish().map_err(too_large)?;

        let key = audit_key(day);
        let client = self.stores.for_bucket(&self.bucket)?;
        client.put(&Path::from(key.as_str()), payload).await?;

        audit::record_export(&mut conn, org, day, records).await?;
        conn.commit().await.map_err(StoreError::from)?;

        Ok(Some(ExportReport {
            key,
            records,
            broken,
        }))
    }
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
