//! `run_event_stream`: replay a run's events, then tail JetStream (P8, §12.5).

use std::collections::HashSet;
use std::time::Duration;

use async_nats::jetstream::consumer::pull::Config as PullConfig;
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy};
use daimyo_store::Store;
use daimyo_store::run_events;
use daimyo_store::runs;
use daimyo_types::events::{CloudEvent, RUN_STATE_V1};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RunId};
use daimyo_types::run::RunState;
use futures::StreamExt;
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;

use crate::error::{Error, Result};
use crate::nats::{NatsRouter, ensure_streams, stream_name};

/// Replay page size.
const PAGE: i64 = 100;
/// How long a tail waits for the next live event before rechecking the run.
const TAIL_WAIT: Duration = Duration::from_secs(2);

/// Replays `run`'s events after `after`, then tails its JetStream subjects (P8).
///
/// Events already in `run_events` come first, oldest first, starting at the
/// sequence after `after` (`None` replays from the beginning). The stream then
/// tails `daimyo.<org>.runs.<project>.<agent>.<run>.>` and drops any sequence
/// already yielded, so the hand-off neither gaps nor duplicates. It ends after
/// yielding the run's terminal state event (`daimyo.run.state.v1` whose
/// `data.state` is terminal).
pub fn run_event_stream(
    store: Store,
    nats: NatsRouter,
    org: OrgName,
    run: RunId,
    after: Option<i64>,
) -> impl futures::Stream<Item = Result<CloudEvent>> {
    let (tx, rx) = tokio::sync::mpsc::channel(32);
    let store = store.share();
    tokio::spawn(async move {
        if let Err(err) = drive(store, nats, org, run, after, tx.clone()).await {
            let _ = tx.send(Err(err)).await;
        }
    });
    ReceiverStream::new(rx)
}

async fn drive(
    store: Store,
    nats: NatsRouter,
    org: OrgName,
    run: RunId,
    after: Option<i64>,
    tx: tokio::sync::mpsc::Sender<Result<CloudEvent>>,
) -> Result<()> {
    let mut seen = HashSet::new();
    let mut cursor = after;
    loop {
        let mut tx_db = store.engine_tx().await?;
        let rows = run_events::list_after(&mut tx_db, &run, cursor, PAGE).await?;
        drop(tx_db);
        if rows.is_empty() {
            break;
        }
        for row in rows {
            cursor = Some(row.event.sequence);
            if !seen.insert(row.event.sequence) {
                continue;
            }
            let terminal = is_terminal_state(&row.event);
            if tx.send(Ok(row.event)).await.is_err() {
                return Ok(());
            }
            if terminal {
                return Ok(());
            }
        }
    }

    let mut messages = open_tail(&store, &nats, &org, &run).await?;
    loop {
        let next = timeout(TAIL_WAIT, messages.next()).await;
        match next {
            Ok(Some(Ok(message))) => {
                let event: CloudEvent = serde_json::from_slice(&message.payload)?;
                // A message published while the replay was reading can still
                // arrive on the tail. Anything at or below the replay cursor
                // was already yielded from PostgreSQL.
                if cursor.is_some_and(|seen_up_to| event.sequence <= seen_up_to)
                    || !seen.insert(event.sequence)
                {
                    continue;
                }
                cursor = Some(event.sequence);
                let terminal = is_terminal_state(&event);
                if tx.send(Ok(event)).await.is_err() {
                    return Ok(());
                }
                if terminal {
                    return Ok(());
                }
            }
            Ok(Some(Err(err))) => return Err(Error::Nats(Box::new(err))),
            Ok(None) => return Ok(()),
            Err(_) => {
                // Nothing live arrived. A terminal event committed before the
                // consumer attached is still only in PostgreSQL.
                if replay_new(&store, &run, &mut cursor, &mut seen, &tx).await? {
                    return Ok(());
                }
            }
        }
    }
}

/// Yields events committed past `cursor`. Returns whether a terminal event ended the run.
async fn replay_new(
    store: &Store,
    run: &RunId,
    cursor: &mut Option<i64>,
    seen: &mut HashSet<i64>,
    tx: &tokio::sync::mpsc::Sender<Result<CloudEvent>>,
) -> Result<bool> {
    loop {
        let mut db = store.engine_tx().await?;
        let rows = run_events::list_after(&mut db, run, *cursor, PAGE).await?;
        drop(db);
        if rows.is_empty() {
            return Ok(false);
        }
        for row in rows {
            *cursor = Some(row.event.sequence);
            if !seen.insert(row.event.sequence) {
                continue;
            }
            let terminal = is_terminal_state(&row.event);
            if tx.send(Ok(row.event)).await.is_err() {
                return Ok(true);
            }
            if terminal {
                return Ok(true);
            }
        }
    }
}

async fn open_tail(
    store: &Store,
    nats: &NatsRouter,
    org: &OrgName,
    run: &RunId,
) -> Result<async_nats::jetstream::consumer::pull::Stream> {
    let mut db = store.engine_tx().await?;
    let row = runs::get(&mut db, run)
        .await?
        .ok_or_else(|| Error::RunNotFound(run.to_string()))?;
    drop(db);
    let project = ProjectName::new(row.project.clone()).map_err(|err| {
        Error::Store(daimyo_store::StoreError::invalid_id(
            "project",
            row.project,
            err,
        ))
    })?;
    let agent = AgentName::new(row.agent.clone()).map_err(|err| {
        Error::Store(daimyo_store::StoreError::invalid_id(
            "agent", row.agent, err,
        ))
    })?;
    let filter = format!("daimyo.{org}.runs.{project}.{agent}.{run}.>");
    let js = nats.for_org(org);
    ensure_streams(js, org).await?;
    let stream = js
        .get_stream(stream_name(org, "RUNS"))
        .await
        .map_err(|err| Error::Nats(Box::new(err)))?;
    let consumer = stream
        .create_consumer(PullConfig {
            name: Some(format!("sse-{run}")),
            durable_name: None,
            filter_subject: filter,
            deliver_policy: DeliverPolicy::New,
            ack_policy: AckPolicy::None,
            inactive_threshold: Duration::from_secs(60),
            ..Default::default()
        })
        .await?;
    Ok(consumer.messages().await?)
}

fn is_terminal_state(event: &CloudEvent) -> bool {
    if event.r#type != RUN_STATE_V1 {
        return false;
    }
    let Some(state) = event.data.get("state").and_then(|value| value.as_str()) else {
        return false;
    };
    state.parse::<RunState>().is_ok_and(RunState::is_terminal)
}
