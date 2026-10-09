//! `task_event_stream`: replay a task's events, then tail JetStream (P8, §12.5).

use std::collections::HashSet;
use std::time::Duration;

use async_nats::jetstream::consumer::pull::Config as PullConfig;
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy};
use daimyo_store::Store;
use daimyo_store::task_events;
use daimyo_store::tasks;
use daimyo_types::events::{CloudEvent, TASK_STATE_V1};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, TaskId};
use daimyo_types::task::TaskState;
use futures::StreamExt;
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;

use crate::error::{Error, Result};
use crate::nats::{NatsRouter, ensure_streams, stream_name};

/// Replay page size.
const PAGE: i64 = 100;
/// How long a tail waits for the next live event before rechecking the task.
const TAIL_WAIT: Duration = Duration::from_secs(2);

/// Replays `task`'s events after `after`, then tails its JetStream subjects (P8).
///
/// Events already in `task_events` come first, oldest first, starting at the
/// sequence after `after` (`None` replays from the beginning). The stream then
/// tails `daimyo.<org>.tasks.<project>.<agent>.<task>.>` and drops any sequence
/// already yielded, so the hand-off neither gaps nor duplicates. It ends after
/// yielding the task's terminal state event (`daimyo.task.state.v1` whose
/// `data.state` is terminal).
pub fn task_event_stream(
    store: Store,
    nats: NatsRouter,
    org: OrgName,
    task: TaskId,
    after: Option<i64>,
) -> impl futures::Stream<Item = Result<CloudEvent>> {
    let (tx, rx) = tokio::sync::mpsc::channel(32);
    let store = store.share();
    tokio::spawn(async move {
        if let Err(err) = drive(store, nats, org, task, after, tx.clone()).await {
            let _ = tx.send(Err(err)).await;
        }
    });
    ReceiverStream::new(rx)
}

async fn drive(
    store: Store,
    nats: NatsRouter,
    org: OrgName,
    task: TaskId,
    after: Option<i64>,
    tx: tokio::sync::mpsc::Sender<Result<CloudEvent>>,
) -> Result<()> {
    let mut seen = HashSet::new();
    let mut cursor = after;
    loop {
        let mut tx_db = store.engine_tx().await?;
        let rows = task_events::list_after(&mut tx_db, &task, cursor, PAGE).await?;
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

    let mut messages = open_tail(&store, &nats, &org, &task).await?;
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
                if replay_new(&store, &task, &mut cursor, &mut seen, &tx).await? {
                    return Ok(());
                }
            }
        }
    }
}

/// Yields events committed past `cursor`. Returns whether a terminal event ended the task.
async fn replay_new(
    store: &Store,
    task: &TaskId,
    cursor: &mut Option<i64>,
    seen: &mut HashSet<i64>,
    tx: &tokio::sync::mpsc::Sender<Result<CloudEvent>>,
) -> Result<bool> {
    loop {
        let mut db = store.engine_tx().await?;
        let rows = task_events::list_after(&mut db, task, *cursor, PAGE).await?;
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
    task: &TaskId,
) -> Result<async_nats::jetstream::consumer::pull::Stream> {
    let mut db = store.engine_tx().await?;
    let row = tasks::get(&mut db, task)
        .await?
        .ok_or_else(|| Error::TaskNotFound(task.to_string()))?;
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
    let filter = format!("daimyo.{org}.tasks.{project}.{agent}.{task}.>");
    let js = nats.for_org(org);
    ensure_streams(js, org).await?;
    let stream = js
        .get_stream(stream_name(org, "TASKS"))
        .await
        .map_err(|err| Error::Nats(Box::new(err)))?;
    let consumer = stream
        .create_consumer(PullConfig {
            name: Some(format!("sse-{task}")),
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
    if event.r#type != TASK_STATE_V1 {
        return false;
    }
    let Some(state) = event.data.get("state").and_then(|value| value.as_str()) else {
        return false;
    };
    state.parse::<TaskState>().is_ok_and(TaskState::is_terminal)
}

/// The `WORKFLOW_RUN_V1` terminal states.
const WORKFLOW_TERMINAL: [&str; 4] = ["succeeded", "failed", "canceled", "timed_out"];

/// Tails a workflow run's events from JetStream (§12.5, M4 Task C).
///
/// Workflow events live only on the `WORKFLOWS-<org>` stream (30 days), not
/// in a per-task table, so this replays the subject range
/// `daimyo.<org>.workflows.<project>.<workflow>.<task>.>` from `after` (the
/// JetStream stream sequence, i.e. the previous SSE id) and then tails live
/// events. Items carry the stream sequence first, because workflow
/// CloudEvents carry no per-task sequence. The stream ends after yielding the
/// terminal `daimyo.workflow.run.v1` state event.
pub fn workflow_event_stream(
    nats: NatsRouter,
    org: OrgName,
    project: ProjectName,
    workflow: String,
    task: String,
    after: Option<u64>,
) -> impl futures::Stream<Item = Result<(u64, CloudEvent)>> {
    let (tx, rx) = tokio::sync::mpsc::channel(32);
    tokio::spawn(async move {
        if let Err(err) =
            drive_workflow(nats, org, project, workflow, task, after, tx.clone()).await
        {
            let _ = tx.send(Err(err)).await;
        }
    });
    ReceiverStream::new(rx)
}

async fn drive_workflow(
    nats: NatsRouter,
    org: OrgName,
    project: ProjectName,
    workflow: String,
    task: String,
    after: Option<u64>,
    tx: tokio::sync::mpsc::Sender<Result<(u64, CloudEvent)>>,
) -> Result<()> {
    let js = nats.for_org(&org);
    ensure_streams(js, &org).await?;
    let stream = js
        .get_stream(stream_name(&org, "WORKFLOWS"))
        .await
        .map_err(|err| Error::Nats(Box::new(err)))?;
    let deliver = match after {
        Some(sequence) => DeliverPolicy::ByStartSequence {
            start_sequence: sequence.saturating_add(1),
        },
        None => DeliverPolicy::All,
    };
    let consumer = stream
        .create_consumer(PullConfig {
            name: Some(format!("sse-wf-{task}")),
            durable_name: None,
            filter_subject: format!("daimyo.{org}.workflows.{project}.{workflow}.{task}.>"),
            deliver_policy: deliver,
            ack_policy: AckPolicy::None,
            inactive_threshold: Duration::from_secs(60),
            ..Default::default()
        })
        .await?;
    let mut messages = consumer.messages().await?;
    loop {
        let next = timeout(TAIL_WAIT, messages.next()).await;
        match next {
            Ok(Some(Ok(message))) => {
                let sequence = message.info().map(|info| info.stream_sequence).unwrap_or(0);
                let event: CloudEvent = serde_json::from_slice(&message.payload)?;
                let terminal = is_terminal_workflow_event(&event);
                if tx.send(Ok((sequence, event))).await.is_err() {
                    return Ok(());
                }
                if terminal {
                    return Ok(());
                }
            }
            Ok(Some(Err(err))) => return Err(Error::Nats(Box::new(err))),
            Ok(None) => return Ok(()),
            Err(_) => {
                // No live event yet; the task may still be advancing.
            }
        }
    }
}

fn is_terminal_workflow_event(event: &CloudEvent) -> bool {
    if event.r#type != daimyo_types::events::WORKFLOW_RUN_V1 {
        return false;
    }
    event
        .data
        .get("state")
        .and_then(|value| value.as_str())
        .is_some_and(|state| WORKFLOW_TERMINAL.contains(&state))
}
