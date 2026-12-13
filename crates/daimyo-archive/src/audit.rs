//! Daily export of an org's audit chain to its bucket (§15.2).

use chrono::NaiveDate;
use daimyo_store::audit::{self, AuditRow, ChainBreak, ExportClaim};
use daimyo_store::{Store, StoreError};
use daimyo_types::ids::OrgName;
use object_store::ObjectStoreExt as _;
use object_store::path::Path;

use crate::error::{ArchiveError, Result};
use crate::record::{audit_key, compress_jsonl};
use crate::store::ObjectStores;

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
    /// The day's linked records are read in chain (`seq`) order with
    /// [`audit::list_linked_day`] and written to `audit/<yyyy>/<mm>/<dd>.jsonl.zst`
    /// whether or not the chain holds: a broken chain is reported in
    /// [`ExportReport::broken`], not hidden. If any unlinked rows exist on or
    /// before `day`, export returns [`ArchiveError::AuditUnlinked`] without
    /// recording `audit_exports`, so a day never advances past an unlinked row.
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
        let rows = audit::list_linked_day(&mut conn, org, day).await?;

        // A day is a segment of the org's chain, so it only verifies when its
        // first record links to the record immediately preceding it in `seq`
        // order — the genesis hash when the org's chain starts on this day.
        // Without the anchor every day but the org's first would report a
        // break at index 0, hiding the records that really broke.
        let broken = match rows.first() {
            None => None,
            Some(first) => {
                let anchor = match first.seq {
                    Some(seq) if seq > 1 => audit::hash_at_seq(&mut conn, org, seq - 1)
                        .await?
                        .unwrap_or_else(|| audit::GENESIS_PREV_HASH.to_owned()),
                    _ => audit::GENESIS_PREV_HASH.to_owned(),
                };
                audit::verify_from(&rows, &anchor).err()
            }
        };

        let key = audit_key(day);
        let client = self.stores.for_bucket(&self.bucket)?;
        client
            .put(
                &Path::from(key.as_str()),
                compress_jsonl(&rows_jsonl(&rows)?)?.into(),
            )
            .await?;

        audit::record_export(&mut conn, org, day, rows.len()).await?;
        conn.commit().await.map_err(StoreError::from)?;

        Ok(Some(ExportReport {
            key,
            records: rows.len(),
            broken,
        }))
    }
}

/// Serializes the day's records as JSON Lines, one record per line.
fn rows_jsonl(rows: &[AuditRow]) -> Result<String> {
    let mut out = String::new();
    for row in rows {
        serde_json::to_writer(unsafe { out.as_mut_vec() }, row)?;
        out.push('\n');
    }
    Ok(out)
}
