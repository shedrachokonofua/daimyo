//! The outbox publisher: one replica moves committed events to JetStream (D17).

use std::time::Duration;

use daimyo_store::outbox;
use daimyo_store::{LockKey, Store};
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::OrgName;
use tokio::time::sleep;
use tokio_util::bytes::Bytes;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::error::{Error, Result};
use crate::nats::{NatsRouter, ensure_streams};

/// Rows published in one pass.
const BATCH: i64 = 100;
/// How long to wait when the outbox is empty or the lock is held elsewhere.
const IDLE: Duration = Duration::from_millis(200);
/// Upper bound on the backoff after a publish or store failure.
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Moves committed `outbox` rows to JetStream, one replica at a time (D17).
pub struct OutboxPublisher {
    store: Store,
    nats: NatsRouter,
}

impl OutboxPublisher {
    /// Builds a publisher over `store` and the per-org NATS connections.
    pub fn new(store: Store, nats: NatsRouter) -> Self {
        Self { store, nats }
    }

    /// Holds [`LockKey::Outbox`] and publishes until `shutdown` is cancelled.
    ///
    /// A replica that does not win the lock waits and retries, so it takes
    /// over when the holder stops. Each pass publishes up to 100 rows with
    /// `Nats-Msg-Id` set to the CloudEvent id and marks them published only
    /// after JetStream acks; a crash in between is deduplicated by the stream
    /// window (§12.2).
    pub async fn run(self, shutdown: CancellationToken) {
        let mut backoff = IDLE;
        loop {
            if shutdown.is_cancelled() {
                return;
            }
            let guard = match self.store.try_advisory_lock(LockKey::Outbox).await {
                Ok(Some(guard)) => guard,
                Ok(None) => {
                    info!("outbox lock held elsewhere; waiting");
                    sleep_or_shutdown(&shutdown, IDLE).await;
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
            backoff = IDLE;
            while !shutdown.is_cancelled() {
                match publish_batch(&self.store, &self.nats).await {
                    Ok(0) => sleep_or_shutdown(&shutdown, IDLE).await,
                    Ok(_) => backoff = IDLE,
                    Err(err) => {
                        warn!(error = %err, "outbox publish failed; backing off");
                        sleep_or_shutdown(&shutdown, backoff).await;
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                    }
                }
            }
            if let Err(err) = guard.release().await {
                warn!(error = %err, "releasing the outbox lock failed");
            }
            return;
        }
    }
}

/// Publishes one batch and returns how many rows were marked published.
///
/// Tests call this directly to simulate a crash after the ack and before the
/// mark commits.
pub async fn publish_batch(store: &Store, nats: &NatsRouter) -> Result<usize> {
    let mut tx = store.engine_tx().await?;
    let rows = outbox::fetch_unpublished(&mut tx, BATCH).await?;
    if rows.is_empty() {
        return Ok(0);
    }

    let mut published = Vec::with_capacity(rows.len());
    for row in rows {
        let org = OrgName::new(row.org_id.clone()).map_err(|err| {
            Error::Store(daimyo_store::StoreError::invalid_id(
                "org",
                row.org_id.clone(),
                err,
            ))
        })?;
        let js = nats.for_org(&org);
        ensure_streams(js, &org).await?;
        let event: CloudEvent = serde_json::from_value(row.event)?;
        let payload = Bytes::from(serde_json::to_vec(&event)?);
        let ack = js
            .send_publish(
                row.subject,
                async_nats::jetstream::message::PublishMessage::build()
                    .payload(payload)
                    .message_id(&event.id),
            )
            .await?;
        // Ack before the row is marked, so a crash here republishes and
        // JetStream drops the duplicate (§12.2).
        ack.await?;
        published.push(row.id);
    }
    outbox::mark_published(&mut tx, &published).await?;
    tx.commit()
        .await
        .map_err(|err| Error::Store(daimyo_store::StoreError::Sql(err)))?;
    Ok(published.len())
}

async fn sleep_or_shutdown(shutdown: &CancellationToken, duration: Duration) {
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = sleep(duration) => {}
    }
}
