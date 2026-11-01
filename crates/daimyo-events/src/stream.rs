//! `task_event_stream`: replay a task's events, then tail JetStream (P8, §12.5).

use std::collections::HashSet;
use std::time::Duration;

use async_nats::jetstream::consumer::pull::{Config as PullConfig, Stream as PullStream};
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy};
use async_nats::jetstream::stream::Stream as JsStream;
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
/// How many quiet tail waits pass before the log is re-read anyway.
///
/// `TAIL_WAIT` times this is the backstop for a missed wake (§12.5): the
/// wake re-reads at once, so an idle stream no longer re-reads every 2 seconds.
const BACKSTOP_EVERY: u32 = 15;
/// How long the server keeps a tail's consumer after its reader stops pulling.
/// A closed tail deletes its consumer at once; this only reaps consumers whose
/// delete never ran (the process died mid-stream).
const TAIL_INACTIVE: Duration = Duration::from_secs(60);

/// One reader's JetStream tail: an unnamed ephemeral consumer of its own.
///
/// Every SSE request opens its own consumer, so concurrent readers of one task
/// or workflow run each receive every event and each can start at its own
/// position (`after` / `Last-Event-ID`). A shared, fixed-name consumer split
/// the messages between readers and refused a second deliver policy. Dropping
/// the tail deletes the consumer.
struct Tail {
    stream: JsStream,
    consumer: String,
    /// Messages matching the filter that the consumer had yet to deliver when
    /// it was created.
    pending: u64,
    messages: PullStream,
}

impl Tail {
    async fn open(
        stream: JsStream,
        filter_subject: String,
        deliver: DeliverPolicy,
    ) -> Result<Self> {
        let consumer = stream
            .create_consumer(PullConfig {
                // No name and no durable name: the server creates an ephemeral
                // consumer under a name of its own choosing.
                name: None,
                durable_name: None,
                filter_subject,
                deliver_policy: deliver,
                ack_policy: AckPolicy::None,
                inactive_threshold: TAIL_INACTIVE,
                memory_storage: true,
                ..Default::default()
            })
            .await?;
        let name = consumer.cached_info().name.clone();
        let pending = consumer.cached_info().num_pending;
        let messages = consumer.messages().await?;
        Ok(Self {
            stream,
            consumer: name,
            pending,
            messages,
        })
    }

    /// The next message, or `None` when nothing arrived within [`TAIL_WAIT`].
    async fn next(
        &mut self,
    ) -> Option<Option<std::result::Result<async_nats::jetstream::Message, Error>>> {
        timeout(TAIL_WAIT, self.messages.next())
            .await
            .ok()
            .map(|next| next.map(|item| item.map_err(|err| Error::Nats(Box::new(err)))))
    }
}

impl Drop for Tail {
    fn drop(&mut self) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let stream = self.stream.clone();
        let consumer = std::mem::take(&mut self.consumer);
        runtime.spawn(async move {
            if let Err(err) = stream.delete_consumer(&consumer).await {
                tracing::debug!(error = %err, consumer, "deleting an SSE tail consumer failed");
            }
        });
    }
}

/// Replays `task`'s events after `after`, then tails its JetStream subjects (P8).
///
/// Events already in `task_events` come first, oldest first, starting at the
/// sequence after `after` (`None` replays from the beginning). The stream then
/// tails `daimyo.<org>.tasks.<project>.<agent>.<task>.>` and drops any sequence
/// already yielded, so the hand-off neither gaps nor duplicates. It ends after
/// yielding the task's terminal state event (`daimyo.task.state.v1` whose
/// `data.state` is terminal), or once the reader goes away.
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
    // Before the replay, so a commit that lands while the replay reads is
    // still delivered: the replay reads first, and the wake only prompts the
    // re-reads after it.
    let mut wake = daimyo_store::log_wake::LogWake::task(&store, task.as_str());
    let mut seen = HashSet::new();
    let mut cursor = after;
    // Read before the replay: the terminal state event commits in the same
    // transaction as the terminal state (§8.1), so when the task had already
    // ended, the replay below sees every event it will ever have.
    let row = task_row(&store, &task).await?;
    let ended = row.state.is_terminal();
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

    // A resume at or past the terminal event of an ended task has nothing
    // left to yield; tailing would hold the connection open forever.
    if ended {
        return Ok(());
    }
    let mut tail = open_tail(&nats, &org, &task, &row).await?;
    // How many backstop intervals have passed since the log was last re-read.
    // The wake is the prompt path; the backstop only covers a wake missed
    // while this replica's NATS subscription was reconnecting (§12.5).
    let mut quiet = 0u32;
    loop {
        tokio::select! {
            biased;
            () = wake.changed() => {}
            message = tail.next() => {
                match message {
                    Some(Some(Ok(message))) => {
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
                        continue;
                    }
                    Some(Some(Err(err))) => return Err(err),
                    Some(None) => return Ok(()),
                    None => {
                        quiet += 1;
                        if quiet < BACKSTOP_EVERY {
                            continue;
                        }
                        quiet = 0;
                    }
                }
            }
        }
        if tx.is_closed() {
            return Ok(());
        }
        // A wake, or the backstop: the log is the source of truth either way.
        // A terminal event committed before the consumer attached is still
        // only in PostgreSQL. The state is read before that replay, so an
        // ended task is fully replayed.
        let ended = task_row(&store, &task).await?.state.is_terminal();
        if replay_new(&store, &task, &mut cursor, &mut seen, &tx).await? || ended {
            return Ok(());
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

/// The task's row, or [`Error::TaskNotFound`].
async fn task_row(store: &Store, task: &TaskId) -> Result<tasks::TaskRow> {
    let mut db = store.engine_tx().await?;
    let row = tasks::get(&mut db, task)
        .await?
        .ok_or_else(|| Error::TaskNotFound(task.to_string()))?;
    drop(db);
    Ok(row)
}

async fn open_tail(
    nats: &NatsRouter,
    org: &OrgName,
    task: &TaskId,
    row: &tasks::TaskRow,
) -> Result<Tail> {
    let project = ProjectName::new(row.project.clone()).map_err(|err| {
        Error::Store(daimyo_store::StoreError::invalid_id(
            "project",
            row.project.clone(),
            err,
        ))
    })?;
    let agent = AgentName::new(row.agent.clone()).map_err(|err| {
        Error::Store(daimyo_store::StoreError::invalid_id(
            "agent",
            row.agent.clone(),
            err,
        ))
    })?;
    let filter = format!("daimyo.{org}.tasks.{project}.{agent}.{task}.>");
    let js = nats.for_org(org);
    ensure_streams(js, org).await?;
    let stream = js
        .get_stream(stream_name(org, "TASKS"))
        .await
        .map_err(|err| Error::Nats(Box::new(err)))?;
    Tail::open(stream, filter, DeliverPolicy::New).await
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
/// in a per-run table, so this replays the subject range
/// `daimyo.<org>.workflows.<project>.<workflow>.<run>.>` from `after` (the
/// JetStream stream sequence, i.e. the previous SSE id) and then tails live
/// events. Items carry the stream sequence first, because workflow
/// CloudEvents carry no per-run sequence. The stream ends after yielding the
/// terminal `daimyo.workflow.run.v1` state event, or once the reader goes away.
/// `ended` says the run was already terminal when the caller read it: the
/// stream then also ends once nothing is left after `after`, instead of
/// tailing a subject that will never publish again.
pub fn workflow_event_stream(
    nats: NatsRouter,
    org: OrgName,
    project: ProjectName,
    workflow: String,
    run: String,
    after: Option<u64>,
    ended: bool,
) -> impl futures::Stream<Item = Result<(u64, CloudEvent)>> {
    let (tx, rx) = tokio::sync::mpsc::channel(32);
    tokio::spawn(async move {
        if let Err(err) =
            drive_workflow(nats, org, project, workflow, run, after, ended, tx.clone()).await
        {
            let _ = tx.send(Err(err)).await;
        }
    });
    ReceiverStream::new(rx)
}

// Each argument is one part of the subject or the resume point.
#[allow(clippy::too_many_arguments)]
async fn drive_workflow(
    nats: NatsRouter,
    org: OrgName,
    project: ProjectName,
    workflow: String,
    run: String,
    after: Option<u64>,
    ended: bool,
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
    let mut tail = Tail::open(
        stream,
        format!("daimyo.{org}.workflows.{project}.{workflow}.{run}.>"),
        deliver,
    )
    .await?;
    // An ended run with nothing pending after `after` (a resume at or past its
    // terminal event) has nothing left to yield.
    if ended && tail.pending == 0 {
        return Ok(());
    }
    loop {
        match tail.next().await {
            Some(Some(Ok(message))) => {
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
            Some(Some(Err(err))) => return Err(err),
            Some(None) => return Ok(()),
            None => {
                // No live event yet: a running run may still be advancing,
                // but an ended one has delivered everything it published.
                if ended || tx.is_closed() {
                    return Ok(());
                }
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
        .is_some_and(workflow_state_is_terminal)
}

/// Whether a workflow run in `state` has ended.
pub fn workflow_state_is_terminal(state: &str) -> bool {
    WORKFLOW_TERMINAL.contains(&state)
}
