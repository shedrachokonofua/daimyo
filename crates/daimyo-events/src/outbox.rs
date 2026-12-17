//! The outbox publisher: one replica moves committed events to JetStream (D17).

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::context::PublishErrorKind;
use daimyo_store::log_wake::LogWake;
use daimyo_store::outbox::{self, OutboxRow};
use daimyo_store::{LockKey, Store};
use daimyo_types::events::{CloudEvent, is_session_log_subject, is_valid_subject};
use daimyo_types::ids::OrgName;
use serde::Deserialize;
use tokio::time::sleep;
use tokio_util::bytes::Bytes;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::error::{Error, Result};
use crate::nats::NatsRouter;

/// Rows published in one pass.
const BATCH: i64 = 100;
/// Default safety scan when the outbox is empty or another replica holds the lock.
const BACKSTOP: Duration = Duration::from_secs(5);
/// First retry after a transient store or lock error.
const INITIAL_BACKOFF: Duration = Duration::from_millis(200);
/// Upper bound on the backoff after a store failure.
const MAX_BACKOFF: Duration = Duration::from_secs(5);
/// Delay before a row's first retry; it doubles with every failed attempt.
const RETRY_BASE: Duration = Duration::from_secs(1);
/// Upper bound on a failing row's retry delay.
const RETRY_CAP: Duration = Duration::from_secs(5 * 60);

/// Told about every outbox row JetStream acknowledged (§15.4 metrics), and
/// every row dead-lettered because no retry can publish it (§12.2).
///
/// The publisher is the one place every committed event passes exactly once
/// (bar a crash between the ack and the mark), so outbox lag and the
/// per-event counters are observed here.
pub trait PublishObserver: Send + Sync {
    /// The row of `org` carrying `event` was acknowledged `lag` after it
    /// was committed.
    fn published(&self, org: &str, lag: Duration, event: &CloudEvent);

    /// A row of `org` was dead-lettered: its failure cannot be fixed by a
    /// retry, so the row is never published.
    fn dead_lettered(&self, org: &str);
}

/// Moves committed `outbox` rows to JetStream, one replica at a time (D17).
pub struct OutboxPublisher {
    store: Store,
    nats: NatsRouter,
    observer: Option<Arc<dyn PublishObserver>>,
    backstop: Duration,
}

impl OutboxPublisher {
    /// Builds a publisher over `store` and the per-org NATS connections.
    pub fn new(store: Store, nats: NatsRouter) -> Self {
        Self {
            store,
            nats,
            observer: None,
            backstop: BACKSTOP,
        }
    }

    /// Reports every published and dead-lettered row to `observer`.
    pub fn with_observer(mut self, observer: Arc<dyn PublishObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Sets the global idle safety scan interval.
    pub fn with_backstop(mut self, backstop: Duration) -> Self {
        self.backstop = backstop;
        self
    }

    /// Holds [`LockKey::Outbox`] and publishes until `shutdown` is cancelled.
    ///
    /// A replica that does not win the lock waits and retries, so it takes
    /// over when the holder stops. A holder whose lock is lost (its session
    /// died, D17) stops publishing and goes back to acquiring, so two
    /// replicas never publish side by side. Each pass publishes up to 100 due rows with
    /// `Nats-Msg-Id` set to the CloudEvent id and marks them published only
    /// after JetStream acks; a crash in between is deduplicated by the stream
    /// window (§12.2). A row that fails to publish is retried with backoff,
    /// or dead-lettered when no retry can fix it, and never holds up the
    /// others (see [`publish_batch`]).
    pub async fn run(self, shutdown: CancellationToken) {
        let mut backoff = INITIAL_BACKOFF;
        let mut wake = LogWake::work(&self.store, "outbox");
        loop {
            if shutdown.is_cancelled() {
                return;
            }
            let guard = match self.store.try_advisory_lock(LockKey::Outbox).await {
                Ok(Some(guard)) => guard,
                Ok(None) => {
                    debug!("outbox lock held elsewhere; waiting");
                    sleep_or_shutdown(&shutdown, self.backstop).await;
                    continue;
                }
                Err(err) => {
                    warn!(error = %err, "outbox lock failed");
                    sleep_or_shutdown(&shutdown, backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                    continue;
                }
            };
            info!("outbox publisher holds the lock");
            backoff = INITIAL_BACKOFF;
            let lost = tokio::select! {
                () = guard.lost() => true,
                () = self.publish_until(&shutdown, &mut wake) => false,
            };
            if lost {
                warn!("outbox publisher lost its lock; stopping and re-acquiring");
                continue;
            }
            if let Err(err) = guard.release().await {
                warn!(error = %err, "releasing the outbox lock failed");
            }
            return;
        }
    }

    /// Publishes batches until `shutdown` is cancelled; the caller holds the lock.
    async fn publish_until(&self, shutdown: &CancellationToken, wake: &mut LogWake) {
        let mut backoff = INITIAL_BACKOFF;
        while !shutdown.is_cancelled() {
            wake.drain();
            match publish_batch(&self.store, &self.nats, self.observer.as_deref()).await {
                Ok(count) => {
                    backoff = INITIAL_BACKOFF;
                    if count >= BATCH as usize {
                        continue;
                    }
                    let wait = match self.store.engine_tx().await {
                        Ok(mut tx) => outbox::next_due(&mut tx).await.ok().flatten().map_or(
                            self.backstop,
                            |due| {
                                (due - chrono::Utc::now())
                                    .to_std()
                                    .unwrap_or_default()
                                    .min(self.backstop)
                            },
                        ),
                        Err(_) => self.backstop,
                    };
                    wait_for_work(shutdown, wake, wait).await;
                }
                Err(err) => {
                    warn!(error = %err, "outbox batch failed; backing off");
                    sleep_or_shutdown(shutdown, backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }
}

/// Publishes one batch of due rows and returns how many were marked published.
///
/// Streams are ensured once per org per batch. A row fails permanently when no
/// retry can fix it: an invalid subject or org, a payload that is not a
/// CloudEvent, or a message over the server's size limit. Such a row is marked
/// dead on this first attempt, with its error, and is never retried (§12.2).
/// A transient failure (no stream for its subject, a NATS error) records the
/// attempt and its error, and the row becomes due again after an exponential
/// backoff of 1s doubling to at most 5 minutes; transient rows are never
/// dropped. Either way the remaining rows still publish, and only a store
/// failure aborts the batch.
///
/// Once the marks commit, `observer` hears about every published row and every
/// dead-lettered row.
///
/// Tests call this directly to simulate a crash after the ack and before the
/// mark commits.
pub async fn publish_batch(
    store: &Store,
    nats: &NatsRouter,
    observer: Option<&dyn PublishObserver>,
) -> Result<usize> {
    let mut tx = store.engine_tx().await?;
    let rows = outbox::fetch_unpublished(&mut tx, BATCH).await?;
    if rows.is_empty() {
        return Ok(0);
    }

    // Each org's `ensure_streams` outcome for this batch, `Some(error)` on failure.
    let mut ensured: HashMap<String, Option<String>> = HashMap::new();
    let pending = outbox::pending_on_subjects(&mut tx, &OrderedSubjects::in_batch(&rows)).await?;
    let mut ordered = OrderedSubjects::new(pending);
    let mut published = Vec::with_capacity(rows.len());
    let mut acknowledged = Vec::with_capacity(rows.len());
    let mut dead = Vec::new();
    for row in &rows {
        if let Some(head) = ordered.waiting_on(row) {
            // An older row on this session log subject has not reached
            // JetStream yet; publishing this one now would reorder the log.
            outbox::defer_behind(&mut tx, row.id, head).await?;
            continue;
        }
        match publish_row(nats, row, &mut ensured).await {
            Ok(event) => {
                ordered.sent(row);
                published.push(row.id);
                let lag = (chrono::Utc::now() - row.created_at)
                    .to_std()
                    .unwrap_or_default();
                acknowledged.push((row, lag, event));
            }
            Err(failure) if failure.permanent => {
                warn!(
                    outbox_id = row.id,
                    org = %row.org_id,
                    subject = %row.subject,
                    error = %failure.error,
                    "outbox row can never publish; dead-lettering"
                );
                outbox::mark_dead(&mut tx, row.id, &failure.error).await?;
                // A dead row never publishes: the rows behind it go ahead and
                // the log subject has a gap readers fill from the session log.
                ordered.sent(row);
                dead.push(row.org_id.clone());
            }
            Err(failure) => {
                let attempts = row.attempts.saturating_add(1);
                let retry_after = retry_delay(attempts);
                warn!(
                    outbox_id = row.id,
                    org = %row.org_id,
                    subject = %row.subject,
                    attempts,
                    retry_in_secs = retry_after.as_secs(),
                    error = %failure.error,
                    "outbox row failed to publish; retrying later"
                );
                outbox::record_failure(&mut tx, row.id, &failure.error, retry_after).await?;
            }
        }
    }
    outbox::delete_published(&mut tx, &published).await?;
    tx.commit()
        .await
        .map_err(|err| Error::Store(daimyo_store::StoreError::Sql(err)))?;
    if let Some(observer) = observer {
        for (row, lag, event) in &acknowledged {
            observer.published(&row.org_id, *lag, event);
        }
        for org in &dead {
            observer.dead_lettered(org);
        }
    }
    Ok(published.len())
}

/// The session log subjects in a batch, which must reach JetStream in outbox
/// order (§12.2).
///
/// A session's log rows are queued under its row lock, so their outbox ids
/// rise with the log sequence. Rows otherwise publish independently: a row
/// that fails is retried later while the rows behind it go ahead. On a log
/// subject that would reorder the log in the stream, so a row there waits
/// until every older live row on its subject has been acknowledged: when an
/// older one is backing off, missing from the batch, or failed just now, the
/// row is deferred to that row's next attempt (see
/// [`outbox::defer_behind`]) instead of published. A dead-lettered row does not
/// hold its subject; it leaves a gap.
struct OrderedSubjects {
    /// Per log subject in the batch: its live unpublished row ids, oldest
    /// first, as of the start of the batch, minus those settled since.
    pending: HashMap<String, VecDeque<i64>>,
}

impl OrderedSubjects {
    /// The session log subjects among `rows`, each once.
    fn in_batch(rows: &[OutboxRow]) -> Vec<String> {
        let mut subjects: Vec<String> = rows
            .iter()
            .filter(|row| is_session_log_subject(&row.subject))
            .map(|row| row.subject.clone())
            .collect();
        subjects.sort_unstable();
        subjects.dedup();
        subjects
    }

    /// From [`outbox::pending_on_subjects`] for [`Self::in_batch`].
    fn new(rows: Vec<(String, i64)>) -> Self {
        let mut pending: HashMap<String, VecDeque<i64>> = HashMap::new();
        for (subject, id) in rows {
            pending.entry(subject).or_default().push_back(id);
        }
        Self { pending }
    }

    /// The older row `row` must wait for, or `None` when it may publish.
    fn waiting_on(&self, row: &OutboxRow) -> Option<i64> {
        let head = *self.pending.get(&row.subject)?.front()?;
        (head < row.id).then_some(head)
    }

    /// `row` was acknowledged or dead-lettered: the next row may go.
    fn sent(&mut self, row: &OutboxRow) {
        if let Some(queue) = self.pending.get_mut(&row.subject)
            && queue.front() == Some(&row.id)
        {
            queue.pop_front();
        }
    }
}

/// Why a row failed to publish: a permanent failure dead-letters the row, a
/// transient one leaves it to retry (§12.2).
struct Failure {
    /// The row's `last_error`.
    error: String,
    /// Whether no retry can fix the failure.
    permanent: bool,
}

impl Failure {
    fn transient(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            permanent: false,
        }
    }

    fn permanent(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            permanent: true,
        }
    }
}

/// Publishes one row and waits for its ack, returning the published event;
/// the error says why the row failed and whether a retry could help.
async fn publish_row(
    nats: &NatsRouter,
    row: &OutboxRow,
    ensured: &mut HashMap<String, Option<String>>,
) -> std::result::Result<CloudEvent, Failure> {
    let org = OrgName::new(row.org_id.clone())
        .map_err(|err| Failure::permanent(format!("invalid org {:?}: {err}", row.org_id)))?;
    if !is_valid_subject(&row.subject) {
        return Err(Failure::permanent(format!(
            "invalid subject format: {:?}",
            row.subject
        )));
    }
    let js = nats.for_org(&org);
    let streams_error = match ensured.get(&row.org_id) {
        Some(outcome) => outcome.clone(),
        None => {
            let outcome = nats
                .ensure_streams(&org)
                .await
                .err()
                .map(|err| format!("ensuring streams: {err}"));
            ensured.insert(row.org_id.clone(), outcome.clone());
            outcome
        }
    };
    if let Some(error) = streams_error {
        return Err(Failure::transient(error));
    }
    let event = CloudEvent::deserialize(&row.event)
        .map_err(|err| Failure::permanent(Error::Event(err).to_string()))?;
    let payload = Bytes::from(
        serde_json::to_vec(&event)
            .map_err(|err| Failure::permanent(Error::Event(err).to_string()))?,
    );
    let ack = js
        .send_publish(
            row.subject.clone(),
            async_nats::jetstream::message::PublishMessage::build()
                .payload(payload)
                .message_id(&event.id),
        )
        .await
        .map_err(publish_failure)?;
    // Ack before the row is marked, so a crash here republishes and
    // JetStream drops the duplicate (§12.2).
    ack.await.map_err(publish_failure)?;
    Ok(event)
}

/// Classifies a JetStream publish error: a message over the server's size
/// limit can never publish, while the other errors may clear on a retry.
fn publish_failure(err: async_nats::jetstream::context::PublishError) -> Failure {
    let permanent = matches!(err.kind(), PublishErrorKind::MaxPayloadExceeded);
    let error = Error::Publish(err).to_string();
    if permanent {
        Failure::permanent(error)
    } else {
        Failure::transient(error)
    }
}

/// The delay before retrying a row that has failed `attempts` times: 1s,
/// doubling per attempt, capped at [`RETRY_CAP`].
fn retry_delay(attempts: i32) -> Duration {
    let doublings = attempts.saturating_sub(1).clamp(0, 16) as u32;
    RETRY_BASE.saturating_mul(1 << doublings).min(RETRY_CAP)
}

async fn sleep_or_shutdown(shutdown: &CancellationToken, duration: Duration) {
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = sleep(duration) => {}
    }
}

async fn wait_for_work(shutdown: &CancellationToken, wake: &mut LogWake, duration: Duration) {
    tokio::select! {
        () = shutdown.cancelled() => {}
        _ = wake.changed() => {}
        () = sleep(duration) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: i64, subject: &str) -> OutboxRow {
        OutboxRow {
            id,
            org_id: "alpha".to_owned(),
            subject: subject.to_owned(),
            event: serde_json::Value::Null,
            created_at: chrono::Utc::now(),
            attempts: 0,
            last_error: None,
            next_attempt_at: None,
            dead_at: None,
        }
    }

    #[test]
    fn a_session_log_row_waits_for_every_older_row_on_its_subject() {
        let log = "daimyo.alpha.sessionlog.s1";
        let other = "daimyo.alpha.sessionlog.s2";
        let task = "daimyo.alpha.tasks.p.a.t.event";
        let batch = [row(3, log), row(4, task), row(5, log), row(6, other)];
        assert_eq!(OrderedSubjects::in_batch(&batch), [log, other]);
        // Row 1 on `log` is backing off, so it is not in the batch.
        let mut ordered = OrderedSubjects::new(vec![
            (log.to_owned(), 1),
            (log.to_owned(), 3),
            (log.to_owned(), 5),
            (other.to_owned(), 6),
        ]);
        assert_eq!(ordered.waiting_on(&batch[0]), Some(1));
        assert_eq!(
            ordered.waiting_on(&batch[1]),
            None,
            "task subjects never wait"
        );
        assert_eq!(ordered.waiting_on(&batch[3]), None);
        // Once row 1 settles, rows 3 and then 5 go in order.
        ordered.sent(&row(1, log));
        assert_eq!(ordered.waiting_on(&batch[0]), None);
        assert_eq!(ordered.waiting_on(&batch[2]), Some(3));
        ordered.sent(&batch[0]);
        assert_eq!(ordered.waiting_on(&batch[2]), None);
    }

    #[test]
    fn retry_delay_doubles_up_to_five_minutes() {
        assert_eq!(retry_delay(1), Duration::from_secs(1));
        assert_eq!(retry_delay(2), Duration::from_secs(2));
        assert_eq!(retry_delay(5), Duration::from_secs(16));
        assert_eq!(retry_delay(9), Duration::from_secs(256));
        assert_eq!(retry_delay(10), RETRY_CAP);
        assert_eq!(retry_delay(i32::MAX), RETRY_CAP);
    }

    #[test]
    fn transient_store_backoff_is_independent_of_idle_backstop() {
        assert_eq!(INITIAL_BACKOFF, Duration::from_millis(200));
        assert_eq!(
            (INITIAL_BACKOFF * 2).min(MAX_BACKOFF),
            Duration::from_millis(400)
        );
        assert_eq!(
            (INITIAL_BACKOFF * 32).min(MAX_BACKOFF),
            Duration::from_secs(5)
        );
        assert_eq!(BACKSTOP, Duration::from_secs(5));
    }
}
