//! Queries over the append-only, hash-chained `audit` table (§15.2, Q6).
//!
//! Each org has its own hash chain. Request paths ([`append`], [`append_in`])
//! insert unlinked rows atomically with the caller's transaction, taking no
//! org-wide lock and never reading the chain head. A leader-elected background
//! loop ([`AuditLinker`], holding [`LockKey::AuditLinker`]) wakes on commit
//! through the transactional wake bus (`w:audit`) and links committed unlinked
//! rows per org in the order it observes them committed, assigning a contiguous
//! per-org `seq` (`1, 2, ...`), `prev_hash` and `hash`, and enqueueing the
//! linked `daimyo.audit.v1` CloudEvent into `outbox`.
//!
//! Chain order is `seq`, not `id`: a row whose transaction commits late with a
//! smaller `id` is linked in a later batch with a higher `seq`.
//!
//! A record hashes as canonical JSON (RFC 8785 style: no whitespace, object
//! keys sorted recursively by UTF-16 code unit), so the hash does not depend
//! on map insertion order or on jsonb's key order when the row is read back.
//! Rows written before canonicalization (`chain_version` 1) are rehashed once
//! by [`rehash_legacy`] when the schema owner migrates.

use std::time::Duration;

use chrono::{DateTime, NaiveDate, SubsecRound, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::postgres::PgConnection;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use daimyo_types::events::{AUDIT_V1, CloudEvent, audit_subject};
use daimyo_types::ids::OrgName;

use crate::error::{Result, StoreError};
use crate::jsonb;
use crate::lock::LockKey;
use crate::log_wake::LogWake;
use crate::store::Store;

/// The `prev_hash` of the first record of an org's chain (Q6).
pub const GENESIS_PREV_HASH: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// The `chain_version` of rows hashed over canonical JSON. Version 1 rows
/// hashed JSON in map insertion order and are rehashed by [`rehash_legacy`].
pub const CHAIN_VERSION: i16 = 2;

/// Rows read per query when verifying a whole org chain.
const VERIFY_PAGE: i64 = 1000;

/// Maximum unlinked rows linked per org in one linker transaction.
pub const LINK_BATCH: i64 = 500;

/// Default periodic sweep interval for [`AuditLinker`] when wakes are lost.
const DEFAULT_LINKER_BACKSTOP: Duration = Duration::from_secs(1);

/// First retry backoff after a transient store or lock error in [`AuditLinker`].
const LINKER_INITIAL_BACKOFF: Duration = Duration::from_millis(200);

/// Maximum backoff after repeated store or lock errors in [`AuditLinker`].
const LINKER_MAX_BACKOFF: Duration = Duration::from_secs(5);

/// A decision recorded in the audit log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    /// The action was permitted.
    Allow,
    /// The action was refused.
    Deny,
    /// The record is not an admission decision.
    NotApplicable,
}

impl Decision {
    /// The text stored in the `decision` column.
    pub fn as_str(self) -> &'static str {
        match self {
            Decision::Allow => "allow",
            Decision::Deny => "deny",
            Decision::NotApplicable => "n/a",
        }
    }
}

/// What an audit record says happened, before the chain links it.
#[derive(Clone, Debug, PartialEq)]
pub struct AuditRecord {
    /// Org the action happened in.
    pub org: OrgName,
    /// `sub` of the principal that acted.
    pub principal: String,
    /// Delegation chain (RFC 8693), when the caller acted for someone else.
    pub act: Option<Value>,
    /// What was done, e.g. `agent::invoke`.
    pub action: String,
    /// The resource the action targeted.
    pub resource: String,
    /// Whether the action was allowed, denied, or not an admission decision.
    pub decision: Decision,
    /// Cedar policy ids that determined an admission decision.
    pub policy_ids: Vec<String>,
    /// Request id, when the action came from a request.
    pub request_id: Option<String>,
    /// Extra context; anything the chain should cover.
    pub detail: Value,
}

/// One row of the audit table (either awaiting linking or linked into its
/// org's hash chain).
#[derive(Clone, Debug, PartialEq, serde::Serialize, sqlx::FromRow)]
pub struct AuditRow {
    /// Row id (primary key at insert time; chain order is [`Self::seq`]).
    pub id: i64,
    /// Per-org chain sequence (`1, 2, ...`) assigned by the audit linker;
    /// `None` while the row is still in the unlinked tail.
    ///
    /// Skipped during serialization so daily archive JSONL output stays
    /// byte-identical for already-exported days and matches the v2 hash shape.
    #[serde(skip_serializing)]
    pub seq: Option<i64>,
    /// Org the record belongs to.
    #[sqlx(rename = "org_id")]
    pub org: String,
    /// When the record was written.
    pub ts: DateTime<Utc>,
    /// `sub` of the principal that acted.
    pub principal: String,
    /// Delegation chain, when present.
    pub act: Option<Value>,
    /// What was done.
    pub action: String,
    /// The resource the action targeted.
    pub resource: String,
    /// `allow`, `deny`, or `n/a`.
    pub decision: String,
    /// Cedar policy ids that determined an admission decision.
    pub policy_ids: Vec<String>,
    /// Request id, when the action came from a request.
    pub request_id: Option<String>,
    /// Extra context.
    pub detail: Value,
    /// Hash of the previous record of this org, or [`GENESIS_PREV_HASH`];
    /// `None` until the audit linker links this row.
    pub prev_hash: Option<String>,
    /// Hash of this record (Q6); `None` until the audit linker links this row.
    pub hash: Option<String>,
}

impl AuditRow {
    /// Whether the audit linker has linked this row into its org's hash chain.
    pub fn is_linked(&self) -> bool {
        self.seq.is_some() && self.prev_hash.is_some() && self.hash.is_some()
    }
}

/// Where an org's audit chain stops verifying.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ChainBreak {
    /// `rows[index]` does not link to the record before it.
    #[error("audit chain breaks at record {id} (index {index}): {reason}")]
    Broken {
        /// Position in the slice that was verified.
        index: usize,
        /// Id of the record that failed.
        id: i64,
        /// Why it failed.
        reason: &'static str,
    },
}

/// The outcome of verifying an org's whole chain with [`verify_org`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainReport {
    /// Linked records checked, up to and including the first broken one.
    pub records: u64,
    /// Unlinked records currently awaiting the audit linker (not a failure).
    pub unlinked: u64,
    /// The first linked record that does not link, with its index in the org's
    /// chain (0 is the org's first record); `None` when the chain verifies.
    pub broken: Option<ChainBreak>,
}

/// What the export of an org's UTC day finds once it holds the day's lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExportClaim {
    /// The completion row says an archive of `records` records was created or
    /// matched. Nothing about the day needs to be read again.
    Verified {
        /// Records the completion row counts.
        records: i64,
    },
    /// Unlinked rows still exist on or before `day`; do not advance the export
    /// past them.
    UnlinkedPending(u64),
    /// This replica may reconcile the day.
    Claimed {
        /// Records counted by a completion row that no archive has been
        /// compared with; `None` when the day has no completion row.
        recorded: Option<i64>,
    },
}

/// Appends an unlinked audit record in a transaction of its own.
///
/// Takes no org-wide lock and does not read the chain head; the background
/// [`AuditLinker`] wakes on commit (`w:audit`) and links the row into the org's
/// hash chain and outbox.
pub async fn append(conn: &mut PgConnection, rec: &AuditRecord) -> Result<AuditRow> {
    let mut tx = sqlx::Connection::begin(&mut *conn).await?;
    let row = insert_unlinked(&mut tx, rec).await?;
    tx.commit().await?;
    Ok(row)
}

/// Appends an unlinked audit record inside the caller's transaction, joining it.
///
/// A rolled-back caller leaves no row behind and creates no gap in `seq`. No
/// org-wide advisory lock is taken, so concurrent callers in the same org never
/// block each other.
pub async fn append_in(conn: &mut PgConnection, rec: &AuditRecord) -> Result<AuditRow> {
    insert_unlinked(conn, rec).await
}

/// Inserts an unlinked row into `audit` inside an open transaction.
///
/// The `audit_work_insert` trigger marks `w:audit` on the connection when
/// `NEW.seq IS NULL`; the wake bus publishes it once the transaction commits.
async fn insert_unlinked(conn: &mut PgConnection, rec: &AuditRecord) -> Result<AuditRow> {
    // PostgreSQL `timestamptz` stores microseconds, while the system clock can
    // report nanoseconds (Linux). Truncate to microseconds before inserting so
    // the value stored matches what the linker hashes and verifiers read back.
    let ts = Utc::now().round_subsecs(6);
    let decision = rec.decision.as_str();
    let detail = if rec.detail.is_null() {
        json!({})
    } else {
        jsonb::value(&rec.detail)?.into_owned()
    };
    let principal = jsonb::text(&rec.principal);
    let act = jsonb::value_opt(rec.act.as_ref())?;
    let action = jsonb::text(&rec.action);
    let resource = jsonb::text(&rec.resource);
    let policy_ids = jsonb::texts(&rec.policy_ids);
    let request_id = jsonb::text_opt(rec.request_id.as_deref());

    let id: i64 = sqlx::query_scalar(
        r#"
        INSERT INTO audit (
            org_id, ts, principal, act, action, resource, decision, policy_ids,
            request_id, detail, prev_hash, hash, chain_version
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, '', '', $11)
        RETURNING id
        "#,
    )
    .bind(rec.org.as_str())
    .bind(ts)
    .bind(principal.as_ref())
    .bind(act.as_deref())
    .bind(action.as_ref())
    .bind(resource.as_ref())
    .bind(decision)
    .bind(policy_ids.as_ref())
    .bind(request_id.as_deref())
    .bind(&detail)
    .bind(CHAIN_VERSION)
    .fetch_one(&mut *conn)
    .await?;

    Ok(AuditRow {
        id,
        seq: None,
        org: rec.org.to_string(),
        ts,
        principal: principal.into_owned(),
        act: act.map(|act| act.into_owned()),
        action: action.into_owned(),
        resource: resource.into_owned(),
        decision: decision.to_owned(),
        policy_ids: policy_ids.into_owned(),
        request_id: request_id.map(|id| id.into_owned()),
        detail,
        prev_hash: None,
        hash: None,
    })
}

/// Links up to `batch_size` committed unlinked rows for `org` inside an open
/// transaction, returning how many rows were linked.
///
/// Takes a per-org linker-only transaction advisory lock (`audit-link:<org>`)
/// so even two racing linkers (e.g. during a leader-lock handoff window)
/// serialize per org and can never fork the chain. Request paths never take
/// this lock.
///
/// With [`crate::StreamCopies::audit`] on, also inserts, for each row whose
/// `prev_hash` was `NULL`, the linked
/// `daimyo.audit.v1` CloudEvent into `outbox` in the same transaction so
/// downstream NATS consumers receive complete, hash-chained records in `seq`
/// order.
pub async fn link_org_batch(
    conn: &mut PgConnection,
    org: &OrgName,
    batch_size: i64,
) -> Result<usize> {
    if batch_size <= 0 {
        return Ok(0);
    }

    // Serialize linkers for this org only; request-path appends take no lock.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(format!("audit-link:{org}"))
        .execute(&mut *conn)
        .await?;

    // Current chain head by one descent of `audit_org_seq_idx` (org_id, seq)
    // WHERE seq IS NOT NULL: the tuple comparison and two-column ordering
    // force a single index lookup and never scan `audit_pkey` backwards.
    let head: Option<(i64, String)> = sqlx::query_as(
        r#"
        SELECT seq, hash FROM (
            SELECT org_id, seq, hash FROM audit
            WHERE seq IS NOT NULL AND (org_id, seq) <= ($1, 9223372036854775807)
            ORDER BY org_id DESC, seq DESC
            LIMIT 1
        ) AS newest
        WHERE org_id = $1
        "#,
    )
    .bind(org.as_str())
    .fetch_optional(&mut *conn)
    .await?;

    let (mut next_seq, mut prev_hash) = match head {
        Some((seq, hash)) => (seq + 1, hash),
        None => (1_i64, GENESIS_PREV_HASH.to_owned()),
    };

    // Fetch committed unlinked rows visible to this snapshot via
    // `audit_unlinked_idx` (org_id, id) WHERE seq IS NULL. Rows still open in
    // concurrent transactions are invisible now and will be linked in a later
    // batch with a higher `seq`. New replicas store `hash = ''`; old replicas
    // during a rolling deploy or after rollback store a non-empty hash (and
    // already emitted an outbox event).
    #[derive(sqlx::FromRow)]
    struct UnlinkedRow {
        #[sqlx(flatten)]
        row: AuditRow,
        needs_outbox: bool,
    }

    let unlinked: Vec<UnlinkedRow> = sqlx::query_as(
        r#"
        SELECT id, seq, org_id, ts, principal, act, action, resource, decision,
               policy_ids, request_id, detail,
               NULL::text AS prev_hash,
               NULL::text AS hash,
               (hash = '') AS needs_outbox
        FROM audit
        WHERE org_id = $1 AND seq IS NULL
        ORDER BY id
        LIMIT $2
        FOR UPDATE
        "#,
    )
    .bind(org.as_str())
    .bind(batch_size)
    .fetch_all(&mut *conn)
    .await?;

    if unlinked.is_empty() {
        return Ok(0);
    }

    let count = unlinked.len();
    let mut ids = Vec::with_capacity(count);
    let mut seqs = Vec::with_capacity(count);
    let mut prev_hashes = Vec::with_capacity(count);
    let mut hashes = Vec::with_capacity(count);
    let mut outbox_events = Vec::with_capacity(count);

    for UnlinkedRow {
        mut row,
        needs_outbox,
    } in unlinked
    {
        let seq = next_seq;
        next_seq += 1;
        let hash = chain_hash(&prev_hash, &canonical_record(&row_shape_of(&row)));
        ids.push(row.id);
        seqs.push(seq);
        prev_hashes.push(prev_hash.clone());
        hashes.push(hash.clone());
        row.seq = Some(seq);
        row.prev_hash = Some(prev_hash);
        row.hash = Some(hash.clone());
        if needs_outbox {
            let event = CloudEvent::new(
                format!("/orgs/{org}"),
                format!("audit/{}", row.id),
                AUDIT_V1,
                seq,
                serde_json::to_value(&row).expect("audit row is serializable"),
            );
            outbox_events.push(serde_json::to_value(&event).expect("event is serializable"));
        }
        prev_hash = hash;
    }

    let updated = sqlx::query(
        r#"
        UPDATE audit AS a
        SET seq = u.seq,
            prev_hash = u.prev_hash,
            hash = u.hash
        FROM unnest($1::bigint[], $2::bigint[], $3::text[], $4::text[])
            AS u(id, seq, prev_hash, hash)
        WHERE a.id = u.id AND a.seq IS NULL
        "#,
    )
    .bind(&ids)
    .bind(&seqs)
    .bind(&prev_hashes)
    .bind(&hashes)
    .execute(&mut *conn)
    .await?;

    if updated.rows_affected() != count as u64 {
        return Err(StoreError::InvalidValue {
            entity: "audit linker",
            value: format!(
                "expected to link {count} rows for {org}, updated {}",
                updated.rows_affected()
            ),
        });
    }

    if !outbox_events.is_empty() {
        sqlx::query(
            r#"
            INSERT INTO outbox (org_id, subject, event)
            SELECT $1, $2, e
            FROM unnest($3::jsonb[]) AS e
            WHERE current_setting('daimyo.publish_audit', true) = 'on'
            "#,
        )
        .bind(org.as_str())
        .bind(audit_subject(org))
        .bind(&outbox_events)
        .execute(&mut *conn)
        .await?;
    }

    Ok(count)
}

/// Lists every org that currently has at least one unlinked audit row.
///
/// Uses the small partial index `audit_unlinked_idx`.
pub async fn list_unlinked_orgs(conn: &mut PgConnection) -> Result<Vec<OrgName>> {
    let raw: Vec<String> =
        sqlx::query_scalar("SELECT DISTINCT org_id FROM audit WHERE seq IS NULL ORDER BY org_id")
            .fetch_all(&mut *conn)
            .await?;
    let mut orgs = Vec::with_capacity(raw.len());
    for org_id in raw {
        match OrgName::new(org_id) {
            Ok(org) => orgs.push(org),
            Err(err) => {
                warn!(error = %err, "skipping unlinked audit rows with invalid org_id");
            }
        }
    }
    Ok(orgs)
}

/// Runs one round-robin linking pass across all orgs with unlinked audit rows,
/// linking up to [`LINK_BATCH`] rows per org. Returns `(linked, has_more)`.
pub async fn link_pending_pass(store: &Store) -> Result<(usize, bool)> {
    let orgs = {
        let mut conn = store.engine_conn().await?;
        list_unlinked_orgs(&mut conn).await?
    };
    let mut total = 0_usize;
    let mut has_more = false;
    for org in orgs {
        let mut tx = store.engine_tx().await?;
        let linked = link_org_batch(&mut tx, &org, LINK_BATCH).await?;
        tx.commit().await?;
        total += linked;
        if linked >= LINK_BATCH as usize {
            has_more = true;
        }
    }
    Ok((total, has_more))
}

/// Drains every currently committed unlinked audit row across all orgs,
/// returning how many rows were linked.
pub async fn link_pending(store: &Store) -> Result<usize> {
    let mut total = 0_usize;
    loop {
        let (linked, has_more) = link_pending_pass(store).await?;
        total += linked;
        if linked == 0 || !has_more {
            // Check once more if a batch ran and another org appeared? When
            // `!has_more`, every org discovered had `< LINK_BATCH` rows so all
            // committed rows visible when we queried are now linked.
            return Ok(total);
        }
    }
}

/// Drains every currently committed unlinked audit row for one org using `conn`
/// (opening its own short transaction per batch), returning how many rows were
/// linked.
pub async fn link_org_on(conn: &mut PgConnection, org: &OrgName) -> Result<usize> {
    let mut total = 0_usize;
    loop {
        let mut tx = sqlx::Connection::begin(&mut *conn).await?;
        let linked = link_org_batch(&mut tx, org, LINK_BATCH).await?;
        tx.commit().await?;
        total += linked;
        if linked < LINK_BATCH as usize {
            return Ok(total);
        }
    }
}

/// Drains every currently committed unlinked audit row across all orgs using
/// `conn`, returning how many rows were linked.
pub async fn link_all_on(conn: &mut PgConnection) -> Result<usize> {
    let mut total = 0_usize;
    loop {
        let orgs = list_unlinked_orgs(conn).await?;
        if orgs.is_empty() {
            return Ok(total);
        }
        let mut pass = 0_usize;
        for org in orgs {
            pass += link_org_on(conn, &org).await?;
        }
        total += pass;
        if pass == 0 {
            return Ok(total);
        }
    }
}

/// Leader-elected background loop that links committed audit rows off the
/// request path ([`LockKey::AuditLinker`]).
///
/// Wakes promptly on insert via `LogWake::work(&store, "audit")` (backed by
/// transactional `daimyo_mark_wake('w:audit')` over NATS or in-process) and
/// runs a periodic backstop sweep (default 1 s) so even lost wakes are linked
/// promptly.
pub struct AuditLinker {
    store: Store,
    backstop: Duration,
}

impl AuditLinker {
    /// Builds an audit linker over `store` with the default 1 s backstop sweep.
    pub fn new(store: Store) -> Self {
        Self {
            store,
            backstop: DEFAULT_LINKER_BACKSTOP,
        }
    }

    /// Overrides the idle backstop sweep interval.
    pub fn with_backstop(mut self, backstop: Duration) -> Self {
        self.backstop = backstop;
        self
    }

    /// Holds [`LockKey::AuditLinker`] and links unlinked audit rows until
    /// `shutdown` is cancelled.
    ///
    /// A replica that does not hold the lock waits and retries so it takes over
    /// when the leader stops. A holder whose lock is lost (its session died)
    /// stops linking and goes back to acquiring.
    pub async fn run(self, shutdown: CancellationToken) {
        let mut backoff = LINKER_INITIAL_BACKOFF;
        let mut wake = LogWake::work(&self.store, "audit");
        loop {
            if shutdown.is_cancelled() {
                return;
            }
            let guard = match self.store.try_advisory_lock(LockKey::AuditLinker).await {
                Ok(Some(guard)) => guard,
                Ok(None) => {
                    debug!("audit linker lock held elsewhere; waiting");
                    sleep_or_shutdown(&shutdown, self.backstop).await;
                    continue;
                }
                Err(err) => {
                    warn!(error = %err, "audit linker lock failed");
                    sleep_or_shutdown(&shutdown, backoff).await;
                    backoff = (backoff * 2).min(LINKER_MAX_BACKOFF);
                    continue;
                }
            };
            info!("audit linker holds the lock");
            backoff = LINKER_INITIAL_BACKOFF;
            let lost = tokio::select! {
                () = guard.lost() => true,
                () = self.link_until(&shutdown, &mut wake) => false,
            };
            if lost {
                warn!("audit linker lost its lock; stopping and re-acquiring");
                continue;
            }
            if let Err(err) = guard.release().await {
                warn!(error = %err, "releasing the audit linker lock failed");
            }
            return;
        }
    }

    async fn link_until(&self, shutdown: &CancellationToken, wake: &mut LogWake) {
        let mut backoff = LINKER_INITIAL_BACKOFF;
        while !shutdown.is_cancelled() {
            wake.drain();
            match link_pending_pass(&self.store).await {
                Ok((_linked, true)) => {
                    backoff = LINKER_INITIAL_BACKOFF;
                }
                Ok((_linked, false)) => {
                    backoff = LINKER_INITIAL_BACKOFF;
                    tokio::select! {
                        () = shutdown.cancelled() => {}
                        () = wake.changed() => {}
                        () = sleep(self.backstop) => {}
                    }
                }
                Err(err) => {
                    warn!(error = %err, "audit linker pass failed; backing off");
                    sleep_or_shutdown(shutdown, backoff).await;
                    backoff = (backoff * 2).min(LINKER_MAX_BACKOFF);
                }
            }
        }
    }
}

async fn sleep_or_shutdown(shutdown: &CancellationToken, duration: Duration) {
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = sleep(duration) => {}
    }
}

/// Lists one UTC day's records for an org: linked rows first in chain (`seq`)
/// order, followed by any unlinked tail rows in `id` order.
pub async fn list_day(
    conn: &mut PgConnection,
    org: &OrgName,
    day: NaiveDate,
) -> Result<Vec<AuditRow>> {
    let (start, end) = day_bounds(day);
    let rows: Vec<AuditRow> = sqlx::query_as(
        r#"
        SELECT id, seq, org_id, ts, principal, act, action, resource, decision,
               policy_ids, request_id, detail,
               CASE WHEN seq IS NOT NULL THEN prev_hash END AS prev_hash,
               CASE WHEN seq IS NOT NULL THEN hash END AS hash
        FROM audit
        WHERE org_id = $1 AND ts >= $2 AND ts < $3
        ORDER BY seq ASC NULLS LAST, id ASC
        "#,
    )
    .bind(org.as_str())
    .bind(start)
    .bind(end)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows)
}

/// One UTC day's **linked** records of an org, read in chain (`seq`) order a
/// [`VERIFY_PAGE`] at a time, so a reader holds one page whatever the day's
/// size.
///
/// [`Self::open`] fixes the day's `seq` range. Linked rows never change, and a
/// later link takes a higher `seq`, so the pages are one consistent set.
pub struct LinkedDay {
    org: OrgName,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    /// `seq` of the last row already returned.
    after: i64,
    /// The day's highest `seq`.
    last: i64,
    /// Linked records in the day when it was opened.
    records: u64,
}

impl LinkedDay {
    /// Opens `org`'s `day`. Export uses this after [`claim_export`] has
    /// confirmed no unlinked rows exist on or before `day`.
    pub async fn open(conn: &mut PgConnection, org: &OrgName, day: NaiveDate) -> Result<Self> {
        let (start, end) = day_bounds(day);
        // `seq + 0` keeps the planner on the (org_id, ts) index, which reads
        // only this day. Plain min(seq) walks the org's whole history in seq
        // order until it reaches the day.
        let (first, last, records): (Option<i64>, Option<i64>, i64) = sqlx::query_as(
            r#"
            SELECT min(seq + 0), max(seq + 0), count(*) FROM audit
            WHERE org_id = $1 AND seq IS NOT NULL AND ts >= $2 AND ts < $3
            "#,
        )
        .bind(org.as_str())
        .bind(start)
        .bind(end)
        .fetch_one(&mut *conn)
        .await?;
        Ok(Self {
            org: org.clone(),
            start,
            end,
            after: first.map_or(0, |seq| seq - 1),
            last: last.unwrap_or(0),
            records: records.max(0).unsigned_abs(),
        })
    }

    /// How many records the day's pages hold together.
    pub fn records(&self) -> u64 {
        self.records
    }

    /// The next records of the day, or an empty page after the last one.
    pub async fn next_page(&mut self, conn: &mut PgConnection) -> Result<Vec<AuditRow>> {
        // A page seeks `audit_org_seq_idx` to where the previous one ended.
        // The `ts` filter drops the rows of a neighbouring day that were
        // linked inside this day's `seq` range.
        let rows: Vec<AuditRow> = sqlx::query_as(
            r#"
            SELECT id, seq, org_id, ts, principal, act, action, resource, decision,
                   policy_ids, request_id, detail, prev_hash, hash
            FROM audit
            WHERE org_id = $1 AND seq IS NOT NULL AND seq > $2 AND seq <= $3
              AND ts >= $4 AND ts < $5
            ORDER BY seq ASC
            LIMIT $6
            "#,
        )
        .bind(self.org.as_str())
        .bind(self.after)
        .bind(self.last)
        .bind(self.start)
        .bind(self.end)
        .bind(VERIFY_PAGE)
        .fetch_all(&mut *conn)
        .await?;
        if let Some(seq) = rows.last().and_then(|row| row.seq) {
            self.after = seq;
        }
        Ok(rows)
    }
}

/// Counts unlinked audit rows (`seq IS NULL`) for `org`.
pub async fn count_unlinked(conn: &mut PgConnection, org: &OrgName) -> Result<u64> {
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM audit WHERE org_id = $1 AND seq IS NULL")
            .bind(org.as_str())
            .fetch_one(&mut *conn)
            .await?;
    Ok(count.max(0) as u64)
}

/// Counts unlinked audit rows (`seq IS NULL`) for `org` written strictly before
/// `before`.
pub async fn count_unlinked_before(
    conn: &mut PgConnection,
    org: &OrgName,
    before: DateTime<Utc>,
) -> Result<u64> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit WHERE org_id = $1 AND seq IS NULL AND ts < $2",
    )
    .bind(org.as_str())
    .bind(before)
    .fetch_one(&mut *conn)
    .await?;
    Ok(count.max(0) as u64)
}

/// Checks that `rows` are one unbroken chain starting at the org's first
/// record, reporting the first record that does not link to the one before it.
///
/// Trailing unlinked rows (`seq`, `prev_hash` and `hash` all `None`) are
/// allowed as an unlinked tail and are not treated as a break; a linked row
/// after an unlinked row, or a partially linked row, is reported as broken.
pub fn verify(rows: &[AuditRow]) -> std::result::Result<(), ChainBreak> {
    verify_from(rows, GENESIS_PREV_HASH)
}

/// Checks a chain segment anchored on `prev_hash` — the `hash` of the record
/// just before the segment, or [`GENESIS_PREV_HASH`] when the segment starts
/// at the org's first record. Reports the first record that does not link, as
/// its index in `rows` and its `audit.id`.
pub fn verify_from(rows: &[AuditRow], prev_hash: &str) -> std::result::Result<(), ChainBreak> {
    ChainVerifier::new(prev_hash).verify(rows)
}

/// Verifies a chain segment handed over in consecutive pages, so the whole
/// segment never has to be in memory.
pub struct ChainVerifier {
    /// The `hash` the next linked record must name.
    prev_hash: String,
    /// The `seq` the next linked record must hold, once known.
    next_seq: Option<i64>,
    seen_unlinked: bool,
    /// Rows of the pages already verified.
    seen: usize,
}

impl ChainVerifier {
    /// A verifier for a segment anchored on `prev_hash`, as [`verify_from`].
    pub fn new(prev_hash: &str) -> Self {
        Self {
            prev_hash: prev_hash.to_owned(),
            next_seq: None,
            seen_unlinked: false,
            seen: 0,
        }
    }

    /// Checks the next page. A break's index counts from the segment's first
    /// row, whichever page it falls in. Stop at the first break.
    pub fn verify(&mut self, rows: &[AuditRow]) -> std::result::Result<(), ChainBreak> {
        for (index, row) in rows.iter().enumerate() {
            let broken = |reason| ChainBreak::Broken {
                index: self.seen + index,
                id: row.id,
                reason,
            };
            match (row.seq, row.prev_hash.as_deref(), row.hash.as_deref()) {
                (None, None, None) => self.seen_unlinked = true,
                (Some(seq), Some(row_prev), Some(row_hash)) => {
                    if self.seen_unlinked {
                        return Err(broken("linked record appears after an unlinked record"));
                    }
                    if self.next_seq.is_some_and(|expected| seq != expected) {
                        return Err(broken("seq is not contiguous"));
                    }
                    self.next_seq = Some(seq + 1);
                    if row_prev != self.prev_hash {
                        return Err(broken("prev_hash does not match the previous record"));
                    }
                    let expected = chain_hash(row_prev, &canonical_record(&row_shape_of(row)));
                    if row_hash != expected {
                        return Err(broken("hash does not match the record"));
                    }
                    row_hash.clone_into(&mut self.prev_hash);
                }
                _ => return Err(broken("record has incomplete chain link metadata")),
            }
        }
        self.seen += rows.len();
        Ok(())
    }
}

/// The `hash` of the org's linked record at exact chain sequence `seq`.
pub async fn hash_at_seq(
    conn: &mut PgConnection,
    org: &OrgName,
    seq: i64,
) -> Result<Option<String>> {
    if seq < 1 {
        return Ok(None);
    }
    let hash = sqlx::query_scalar(
        "SELECT hash FROM audit WHERE org_id = $1 AND seq = $2 AND seq IS NOT NULL",
    )
    .bind(org.as_str())
    .bind(seq)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(hash)
}

/// The `hash` of the org's last linked record written strictly before `before`,
/// ordered by chain `seq`.
pub async fn last_hash_before(
    conn: &mut PgConnection,
    org: &OrgName,
    before: DateTime<Utc>,
) -> Result<Option<String>> {
    // Single descent of `audit_org_seq_idx` (org_id, seq) WHERE seq IS NOT NULL,
    // skipping the org's rows at or after `before`.
    let hash = sqlx::query_scalar(
        r#"
        SELECT hash FROM (
            SELECT org_id, hash FROM audit
            WHERE seq IS NOT NULL AND (org_id, seq) <= ($1, 9223372036854775807) AND ts < $2
            ORDER BY org_id DESC, seq DESC
            LIMIT 1
        ) AS newest
        WHERE org_id = $1
        "#,
    )
    .bind(org.as_str())
    .bind(before)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(hash)
}

/// Verifies `org`'s whole linked chain from `seq = 1`, reading it in pages so
/// memory stays bounded however long the chain is, and reports the count of
/// unlinked rows separately (never as a break).
///
/// The report's break index counts from the org's first linked record, so it
/// names the same position whichever page the break falls in.
pub async fn verify_org(conn: &mut PgConnection, org: &OrgName) -> Result<ChainReport> {
    let unlinked = count_unlinked(conn, org).await?;
    // The org's chain starts at `seq = 1`, so a missing first record breaks it.
    let mut chain = ChainVerifier {
        next_seq: Some(1),
        ..ChainVerifier::new(GENESIS_PREV_HASH)
    };
    let mut after_seq = 0_i64;
    loop {
        let rows: Vec<AuditRow> = sqlx::query_as(
            r#"
            SELECT id, seq, org_id, ts, principal, act, action, resource, decision,
                   policy_ids, request_id, detail, prev_hash, hash
            FROM audit
            WHERE org_id = $1 AND seq IS NOT NULL AND seq > $2
            ORDER BY seq ASC
            LIMIT $3
            "#,
        )
        .bind(org.as_str())
        .bind(after_seq)
        .bind(VERIFY_PAGE)
        .fetch_all(&mut *conn)
        .await?;
        let Some(last) = rows.last() else {
            return Ok(ChainReport {
                records: chain.seen as u64,
                unlinked,
                broken: None,
            });
        };
        if let Err(broken) = chain.verify(&rows) {
            let ChainBreak::Broken { index, .. } = &broken;
            return Ok(ChainReport {
                records: *index as u64 + 1,
                unlinked,
                broken: Some(broken),
            });
        }
        after_seq = last.seq.expect("query filters seq IS NOT NULL");
    }
}

/// Rehashes every org's chain from its first `chain_version` 1 record, the
/// rows hashed before canonical JSON (§15.2), and returns how many rows it
/// rewrote.
///
/// Runs as the table owner from [`crate::Store::migrate`]: it disables the
/// append-only trigger inside its own transaction, which also takes the
/// table's `ACCESS EXCLUSIVE` lock so no append interleaves. Rows before an
/// org's first version 1 record are left untouched, and chain order follows
/// `seq` (with any unsequenced legacy rows ordered after linked rows by `id`).
/// Once every row is version 2 this is a single cheap query.
pub async fn rehash_legacy(conn: &mut PgConnection) -> Result<u64> {
    let pending: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM audit WHERE chain_version < $1)")
            .bind(CHAIN_VERSION)
            .fetch_one(&mut *conn)
            .await?;
    if !pending {
        return Ok(0);
    }
    let mut tx = sqlx::Connection::begin(&mut *conn).await?;
    sqlx::query("ALTER TABLE audit DISABLE TRIGGER audit_append_only")
        .execute(&mut *tx)
        .await?;
    // Re-read under the table lock: an append may have landed since the check.
    let orgs: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT org_id FROM audit WHERE chain_version < $1 ORDER BY org_id",
    )
    .bind(CHAIN_VERSION)
    .fetch_all(&mut *tx)
    .await?;
    let mut rewritten = 0_u64;
    for org in orgs {
        // Earliest linked seq of a legacy row for this org, if any.
        let first_seq: Option<i64> = sqlx::query_scalar(
            "SELECT min(seq) FROM audit WHERE org_id = $1 AND chain_version < $2 AND seq IS NOT NULL",
        )
        .bind(&org)
        .bind(CHAIN_VERSION)
        .fetch_one(&mut *tx)
        .await?;

        let (start_seq, anchor): (i64, Option<String>) = match first_seq {
            Some(first) => {
                let anchor: Option<String> = if first > 1 {
                    sqlx::query_scalar(
                        r#"
                        SELECT hash FROM (
                            SELECT org_id, hash FROM audit
                            WHERE seq IS NOT NULL AND (org_id, seq) < ($1, $2)
                            ORDER BY org_id DESC, seq DESC
                            LIMIT 1
                        ) AS newest
                        WHERE org_id = $1
                        "#,
                    )
                    .bind(&org)
                    .bind(first)
                    .fetch_optional(&mut *tx)
                    .await?
                } else {
                    None
                };
                (first, anchor)
            }
            None => {
                // Only unlinked legacy rows exist; anchor on the current linked head.
                let head: Option<(i64, String)> = sqlx::query_as(
                    r#"
                    SELECT seq, hash FROM (
                        SELECT org_id, seq, hash FROM audit
                        WHERE seq IS NOT NULL AND (org_id, seq) <= ($1, 9223372036854775807)
                        ORDER BY org_id DESC, seq DESC
                        LIMIT 1
                    ) AS newest
                    WHERE org_id = $1
                    "#,
                )
                .bind(&org)
                .fetch_optional(&mut *tx)
                .await?;
                match head {
                    Some((seq, hash)) => (seq + 1, Some(hash)),
                    None => (1, None),
                }
            }
        };

        let mut prev_hash = anchor.unwrap_or_else(|| GENESIS_PREV_HASH.to_owned());
        let mut next_seq = start_seq;
        let rows: Vec<AuditRow> = sqlx::query_as(
            r#"
            SELECT id, seq, org_id, ts, principal, act, action, resource, decision,
                   policy_ids, request_id, detail,
                   CASE WHEN seq IS NOT NULL THEN prev_hash END AS prev_hash,
                   CASE WHEN seq IS NOT NULL THEN hash END AS hash
            FROM audit
            WHERE org_id = $1
              AND ((seq IS NOT NULL AND seq >= $2) OR (seq IS NULL AND chain_version < $3))
            ORDER BY seq ASC NULLS LAST, id ASC
            "#,
        )
        .bind(&org)
        .bind(start_seq)
        .bind(CHAIN_VERSION)
        .fetch_all(&mut *tx)
        .await?;
        for row in rows {
            let seq = row.seq.unwrap_or(next_seq);
            next_seq = seq + 1;
            let hash = chain_hash(&prev_hash, &canonical_record(&row_shape_of(&row)));
            sqlx::query(
                "UPDATE audit SET seq = $1, prev_hash = $2, hash = $3, chain_version = $4 WHERE id = $5",
            )
            .bind(seq)
            .bind(&prev_hash)
            .bind(&hash)
            .bind(CHAIN_VERSION)
            .bind(row.id)
            .execute(&mut *tx)
            .await?;
            prev_hash = hash;
            rewritten += 1;
        }
    }
    sqlx::query("ALTER TABLE audit ENABLE TRIGGER audit_append_only")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(rewritten)
}

/// Claims the export of `org`'s `day` for this replica.
///
/// Takes a transaction-scoped advisory lock on `(org, day)`, held until the
/// caller's transaction ends. A verified day is answered from its completion
/// row alone. Any other day is blocked while `org` has an unlinked audit row
/// on or before it: export must never advance past an unlinked row.
pub async fn claim_export(
    conn: &mut PgConnection,
    org: &OrgName,
    day: NaiveDate,
) -> Result<ExportClaim> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(format!("audit-export:{org}:{day}"))
        .execute(&mut *conn)
        .await?;
    let row: Option<(i64, bool)> = sqlx::query_as(
        "SELECT records, verified_at IS NOT NULL FROM audit_exports \
         WHERE org_id = $1 AND day = $2",
    )
    .bind(org.as_str())
    .bind(day)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some((records, true)) = row {
        return Ok(ExportClaim::Verified { records });
    }
    let (_, day_end) = day_bounds(day);
    let unlinked = count_unlinked_before(conn, org, day_end).await?;
    if unlinked > 0 {
        return Ok(ExportClaim::UnlinkedPending(unlinked));
    }
    Ok(ExportClaim::Claimed {
        recorded: row.map(|(records, _)| records),
    })
}

/// Records that `org`'s `day` has a verified archive of `records` records,
/// inside the transaction that holds the [`claim_export`] lock.
pub async fn record_export(
    conn: &mut PgConnection,
    org: &OrgName,
    day: NaiveDate,
    records: u64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO audit_exports (org_id, day, records, verified_at) \
         VALUES ($1, $2, $3, now())",
    )
    .bind(org.as_str())
    .bind(day)
    .bind(i64::try_from(records).unwrap_or(i64::MAX))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Marks an existing completion row of `org`'s `day` as verified, inside the
/// transaction that holds the [`claim_export`] lock.
pub async fn mark_export_verified(
    conn: &mut PgConnection,
    org: &OrgName,
    day: NaiveDate,
) -> Result<()> {
    sqlx::query("UPDATE audit_exports SET verified_at = now() WHERE org_id = $1 AND day = $2")
        .bind(org.as_str())
        .bind(day)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// UTC half-open `[start, end)` bounds for `day`.
fn day_bounds(day: NaiveDate) -> (DateTime<Utc>, DateTime<Utc>) {
    let start = day
        .and_hms_opt(0, 0, 0)
        .expect("midnight is a valid time")
        .and_utc();
    let end = (day + chrono::Duration::days(1))
        .and_hms_opt(0, 0, 0)
        .expect("midnight is a valid time")
        .and_utc();
    (start, end)
}

/// The hashable view of a stored row (Q6).
fn row_shape_of(row: &AuditRow) -> Value {
    json!({
        "org": row.org,
        "ts": row.ts,
        "principal": row.principal,
        "act": row.act,
        "action": row.action,
        "resource": row.resource,
        "decision": row.decision,
        "policy_ids": row.policy_ids,
        "request_id": row.request_id,
        "detail": row.detail,
    })
}

/// `sha256(prev_hash_hex || canonical_json)` rendered as lowercase hex (Q6).
fn chain_hash(prev_hash: &str, canonical: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(prev_hash.as_bytes());
    hasher.update(canonical.as_bytes());
    hex::encode(hasher.finalize())
}

/// Renders a record as canonical JSON (RFC 8785 style): no whitespace and
/// object keys sorted recursively by UTF-16 code unit, so the same record
/// hashes to the same value whatever order its maps were built or stored in.
/// jsonb reorders object keys, and `serde_json`'s `preserve_order` (enabled
/// through cedar-policy-core) keeps whichever order a map arrived in.
fn canonical_record(record: &Value) -> String {
    let mut out = Vec::with_capacity(512);
    write_canonical(record, &mut out);
    String::from_utf8(out).expect("serde_json writes UTF-8")
}

/// Appends the canonical form of `value` to `out`.
fn write_canonical(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_unstable_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            out.push(b'{');
            for (position, (key, item)) in entries.into_iter().enumerate() {
                if position > 0 {
                    out.push(b',');
                }
                write_json(key, out);
                out.push(b':');
                write_canonical(item, out);
            }
            out.push(b'}');
        }
        Value::Array(items) => {
            out.push(b'[');
            for (position, item) in items.iter().enumerate() {
                if position > 0 {
                    out.push(b',');
                }
                write_canonical(item, out);
            }
            out.push(b']');
        }
        scalar => write_json(scalar, out),
    }
}

/// Appends `value` as compact JSON; strings and numbers use `serde_json`'s
/// escaping and number formatting.
fn write_json<T: serde::Serialize + ?Sized>(value: &T, out: &mut Vec<u8>) {
    serde_json::to_writer(out, value).expect("a JSON scalar always serializes into memory");
}

impl From<ChainBreak> for StoreError {
    fn from(error: ChainBreak) -> Self {
        StoreError::InvalidValue {
            entity: "audit chain",
            value: error.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Builds an object with keys in exactly the given order. Under
    /// `preserve_order` (the dev-dependency enables it, as the server build
    /// does) the map keeps that order; without it the order is sorted anyway.
    fn object(entries: &[(&str, Value)]) -> Value {
        let mut map = serde_json::Map::new();
        for (key, value) in entries {
            map.insert((*key).to_owned(), value.clone());
        }
        Value::Object(map)
    }

    #[test]
    fn canonical_json_sorts_keys_recursively() {
        let inner = object(&[("z", json!(1)), ("y", json!("é"))]);
        let value = object(&[
            ("b", json!([inner])),
            ("a", object(&[("d", Value::Null), ("c", json!(1.5))])),
        ]);
        assert_eq!(
            canonical_record(&value),
            r#"{"a":{"c":1.5,"d":null},"b":[{"y":"é","z":1}]}"#
        );
    }

    #[test]
    fn canonical_json_ignores_insertion_order() {
        let one = object(&[("revision", json!("r-1")), ("run", json!("01M4"))]);
        let other = object(&[("run", json!("01M4")), ("revision", json!("r-1"))]);
        assert_eq!(canonical_record(&one), canonical_record(&other));
    }

    #[test]
    fn canonical_json_orders_keys_by_utf16_code_unit() {
        // U+1F600 encodes as the surrogate pair 0xD83D 0xDE00, below U+FF61,
        // so UTF-16 order puts it first where code point order would not.
        let value = object(&[("\u{FF61}", json!(2)), ("\u{1F600}", json!(1))]);
        assert_eq!(canonical_record(&value), "{\"\u{1F600}\":1,\"\u{FF61}\":2}");
    }
}
