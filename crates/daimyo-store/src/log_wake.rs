//! One `LISTEN` per process, fanned out to every open event stream (§11a.6, §14.1).
//!
//! Stored events (a session's log, a task's events) commit in PostgreSQL and
//! become visible to other replicas only then. Each append `NOTIFY`s on the
//! shared [`LOG_CHANNEL`] in that same transaction, so a listener sees the row
//! the moment it commits — no outbox hop, no per-stream database connection.
//!
//! The payload is `<kind>:<id>` (`s:` a session, `t:` a task). `NOTIFY` carries
//! at most 8000 bytes and a session or task id is far smaller, so one channel
//! names every resource. A replica opens one listener and hands each
//! notification to the streams waiting on that id; a notification that names
//! nobody waiting is dropped. Notifications sent while the listener is
//! reconnecting are lost, so every stream also keeps a slow backstop poll.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use tokio::sync::broadcast;

use crate::store::Store;

/// The `NOTIFY` channel every stored-event append announces on.
///
/// One channel for the whole database: the payload says which resource
/// changed, and each API replica listens once.
pub const LOG_CHANNEL: &str = "daimyo_log";

/// A payload naming a session whose log grew.
pub fn session_payload(session: &str) -> String {
    format!("s:{session}")
}

/// A payload naming a task whose event log grew.
pub fn task_payload(task: &str) -> String {
    format!("t:{task}")
}

/// Announces that `session`'s log grew, delivered when `conn`'s transaction
/// commits. A caller already outside a transaction delivers it at once.
pub async fn notify_session(
    conn: &mut sqlx::PgConnection,
    session: &str,
) -> crate::error::Result<()> {
    notify(conn, &session_payload(session)).await
}

/// Announces that `task`'s event log grew; see [`notify_session`].
pub async fn notify_task(conn: &mut sqlx::PgConnection, task: &str) -> crate::error::Result<()> {
    notify(conn, &task_payload(task)).await
}

async fn notify(conn: &mut sqlx::PgConnection, payload: &str) -> crate::error::Result<()> {
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(LOG_CHANNEL)
        .bind(payload)
        .execute(conn)
        .await?;
    Ok(())
}

/// How many notifications one subscriber may have queued unread.
///
/// A burst larger than this drops the oldest for that subscriber only. The
/// drop is harmless: the notification is a hint, and the stream re-reads the
/// log, which is the source of truth.
const FANOUT_CAPACITY: usize = 64;

/// The process-wide fan-out: one PostgreSQL `LISTEN` connection, shared by
/// every stream on this replica.
struct Hub {
    sessions: HashMap<String, broadcast::Sender<String>>,
    tasks: HashMap<String, broadcast::Sender<String>>,
    /// `LISTEN` connections this process currently holds. One while any
    /// stream is open; a listener that lost its connection is replaced by
    /// the next subscriber, never stacked on top of a live one.
    listeners: usize,
    /// The live listener task. The last subscriber aborts it, because a
    /// `LISTEN` socket with nothing to read does not wake on its own and the
    /// task would otherwise keep the count at 1 forever.
    listener: Option<tokio::task::JoinHandle<()>>,
    /// Bumped each time a listener finishes `LISTEN` and back to the value it
    /// had before when that listener stops, so a subscriber can tell a
    /// notification it sends now will be received by a listener that is up.
    attached: tokio::sync::watch::Sender<u64>,
    /// How many notifications the listener has handed to the fan-out.
    dispatched: tokio::sync::watch::Sender<u64>,
}

impl Hub {
    fn new() -> Self {
        Self {
            sessions: HashMap::new(),
            tasks: HashMap::new(),
            listeners: 0,
            listener: None,
            attached: tokio::sync::watch::channel(0).0,
            dispatched: tokio::sync::watch::channel(0).0,
        }
    }

    fn subscribed(&self) -> bool {
        !self.sessions.is_empty() || !self.tasks.is_empty()
    }
}

fn hub() -> &'static Mutex<Hub> {
    static HUB: OnceLock<Mutex<Hub>> = OnceLock::new();
    HUB.get_or_init(|| Mutex::new(Hub::new()))
}

/// How many `LISTEN` connections this process currently holds for [`LOG_CHANNEL`].
///
/// Every open stream on one replica shares the one listener, so this is 1
/// however many streams subscribe, and 0 when none do.
pub fn listener_count() -> usize {
    hub().lock().expect("log-wake hub").listeners
}

/// How many streams are subscribed to `id`'s notifications right now.
///
/// A replica's streams of one resource share one entry, so two open streams
/// of one session count as two here and still as one in [`listener_count`].
pub fn subscribers(id: &str) -> usize {
    let hub = hub().lock().expect("log-wake hub");
    hub.sessions
        .get(id)
        .or_else(|| hub.tasks.get(id))
        .map(|tx| tx.receiver_count())
        .unwrap_or(0)
}

/// Resolves once a listener is attached that was not attached at the call.
///
/// A notification sent after this returns is delivered to every subscriber
/// that was already subscribed when the listener attached. Tests use it to
/// append only once the wake path can see the commit.
pub async fn listener_attached() {
    let attached = hub().lock().expect("log-wake hub").attached.clone();
    let mut rx = attached.subscribe();
    // The counter moves only when a listener finishes connecting, so a
    // listener already up resolves at once and one still connecting is waited
    // out. Returning on the spawn instead would let a commit land before the
    // connection was listening, and that notification is lost. A listener
    // that has since stopped moved the counter back, so a caller that arrives
    // in between waits for the next one.
    let now = *rx.borrow();
    if now > 0 && !now.is_multiple_of(2) {
        return;
    }
    while *rx.borrow() == now || (*rx.borrow()).is_multiple_of(2) {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

/// How many notifications the listener has handed to the fan-out.
///
/// A test appends, waits for this to move, and only then checks that a stream
/// of a different resource did not wake.
pub fn dispatched() -> u64 {
    *hub().lock().expect("log-wake hub").dispatched.borrow()
}

/// Resolves once [`dispatched`] has moved past `seen`.
pub async fn dispatched_past(seen: u64) {
    let dispatched = hub().lock().expect("log-wake hub").dispatched.clone();
    let mut rx = dispatched.subscribe();
    while *rx.borrow() <= seen {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

/// A subscription to one resource's stored-event notifications.
///
/// The subscription is what keeps the shared listener up: the first one opens
/// it, and the last one to drop closes it, so a replica with no open stream
/// holds no `LISTEN` connection. Dropping it also removes the resource from
/// the fan-out once no stream still waits on it.
pub struct LogWake {
    id: String,
    kind: Kind,
    rx: broadcast::Receiver<String>,
}

enum Kind {
    Session,
    Task,
}

impl LogWake {
    /// Subscribes to `session`'s log notifications and starts the shared
    /// listener if this is the first subscriber on the process.
    pub fn session(store: &Store, session: &str) -> Self {
        Self::open(store, Kind::Session, session)
    }

    /// Subscribes to `task`'s event-log notifications; see [`Self::session`].
    pub fn task(store: &Store, task: &str) -> Self {
        Self::open(store, Kind::Task, task)
    }

    fn open(store: &Store, kind: Kind, id: &str) -> Self {
        let mut start = false;
        let rx = {
            let mut hub = hub().lock().expect("log-wake hub");
            let map = match kind {
                Kind::Session => &mut hub.sessions,
                Kind::Task => &mut hub.tasks,
            };
            let tx = map.entry(id.to_owned()).or_insert_with(|| {
                let (tx, _) = broadcast::channel(FANOUT_CAPACITY);
                tx
            });
            let rx = tx.subscribe();
            // The listener starts while the subscription already exists, so a
            // notification that arrives as the first stream opens is not lost
            // to a hub that nobody has subscribed to yet.
            if hub.listeners == 0 {
                hub.listeners = 1;
                start = true;
            }
            rx
        };
        if start {
            let store = store.share();
            let task = tokio::spawn(run(store));
            hub().lock().expect("log-wake hub").listener = Some(task);
        }
        Self {
            id: id.to_owned(),
            kind,
            rx,
        }
    }

    /// Resolves when this resource's log has grown.
    ///
    /// A notification that arrived before the call is consumed too, so a
    /// commit that races the stream's first read is not missed. A lagged
    /// subscriber (its queue overflowed) resolves as well: the log, not the
    /// notification, decides what is new.
    pub async fn changed(&mut self) {
        loop {
            match self.rx.recv().await {
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => return,
                Err(broadcast::error::RecvError::Closed) => {
                    std::future::pending::<()>().await;
                }
            }
        }
    }

    /// Drops notifications already queued.
    ///
    /// A stream calls this after a re-read that found nothing new. The
    /// notification is a hint that the log grew, and once the log has been
    /// read the hint is spent; leaving it queued would make [`changed`] ready
    /// at once and starve whatever else the stream waits on.
    pub fn drain(&mut self) {
        while self.rx.try_recv().is_ok() {}
    }
}

impl Drop for LogWake {
    fn drop(&mut self) {
        let mut hub = hub().lock().expect("log-wake hub");
        let map = match self.kind {
            Kind::Session => &mut hub.sessions,
            Kind::Task => &mut hub.tasks,
        };
        // `receiver_count` includes `self.rx` until this drop finishes, so 1
        // means no other stream is waiting on this id.
        if map.get(&self.id).is_some_and(|tx| tx.receiver_count() <= 1) {
            map.remove(&self.id);
        }
        // The listener task blocks on a socket that only wakes for a
        // notification or a broken connection, so it cannot notice it has
        // nobody left. The last subscriber stops it here. The count drops
        // and the attach counter moves back to even, so the next subscriber
        // waits for its own listener. The task is aborted and never reaches
        // its own accounting.
        if !hub.subscribed() && hub.listeners > 0 {
            hub.listeners = 0;
            hub.attached.send_modify(|n| *n += 1);
            if let Some(task) = hub.listener.take() {
                task.abort();
            }
        }
    }
}

/// Listens on [`LOG_CHANNEL`] and fans notifications out until the connection
/// dies or the last subscriber aborts it.
async fn run(store: Store) {
    if let Err(err) = drive(&store).await {
        tracing::warn!(
            error = %err,
            "session/task log listener stopped; the next stream opens another"
        );
    }
    // A stream that subscribed while this listener was shutting down found
    // the count still at 1 and did not start its own. Start one for it now,
    // decided before the spawn so no mutex guard crosses an await. An abort
    // skips this: the last subscriber already did the accounting.
    if took_over() {
        // Spawned from a function that does not await, so `run`'s future is
        // not asked to be Send from inside itself.
        replace(store);
    }
}

fn replace(store: Store) {
    let task = tokio::spawn(run(store));
    hub().lock().expect("log-wake hub").listener = Some(task);
}

/// Counts this listener as gone and, when streams are still subscribed,
/// counts the replacement. Returns whether a replacement should start.
///
/// An aborted listener never gets here. The last subscriber has already set
/// the count to 0, and a subscriber that arrived since started its own
/// listener, so a late call would double-count. The count being 0 means
/// someone else owns the accounting now.
fn took_over() -> bool {
    let mut hub = hub().lock().expect("log-wake hub");
    if hub.listeners == 0 {
        return false;
    }
    hub.listeners = hub.listeners.saturating_sub(1);
    // This listener is the one the hub points at. A replacement spawned below
    // overwrites it; leaving the finished handle would let a later drop abort
    // a task that already ended and then miss the live one.
    hub.listener = None;
    // The counter goes back by one, so an odd value means a listener is up
    // and an even value means the last one stopped. A caller waiting for a
    // listener sees the stop and keeps waiting for the next one.
    hub.attached.send_modify(|n| *n += 1);
    let restart = hub.subscribed();
    if restart {
        hub.listeners += 1;
    }
    restart
}

async fn drive(store: &Store) -> crate::error::Result<()> {
    let mut listener = store.listen(LOG_CHANNEL).await?;
    hub()
        .lock()
        .expect("log-wake hub")
        .attached
        .send_modify(|n| *n += 1);
    // `recv` hides a dropped connection: it reconnects and waits forever, so a
    // listener whose database went away would keep the count at 1 and no stream
    // could ever start another. `try_recv` reports the loss instead, and a few
    // losses in a row means the connection is gone.
    let mut lost = 0_u32;
    loop {
        let notification = tokio::time::timeout(LISTENER_LINGER, listener.try_recv()).await;
        match notification {
            Ok(Ok(Some(notification))) => {
                lost = 0;
                dispatch(notification.payload());
            }
            Ok(Ok(None)) => {
                lost += 1;
                if lost >= LISTENER_LOST_LIMIT {
                    return Err(sqlx::Error::Io(std::io::Error::new(
                        std::io::ErrorKind::ConnectionAborted,
                        "the log listener lost its connection",
                    ))
                    .into());
                }
            }
            Ok(Err(err)) => return Err(err.into()),
            Err(_) => {}
        }
        if idle() {
            return Ok(());
        }
    }
}

/// How long the listener waits for a notification before checking it still
/// has a subscriber. The last subscriber aborts the task itself; this only
/// catches a listener whose subscribers were leaked.
const LISTENER_LINGER: std::time::Duration = std::time::Duration::from_secs(2);

/// Dropped connections in a row before the listener gives up and lets the next
/// subscriber open a fresh one. One is a blip; several mean the database is gone.
const LISTENER_LOST_LIMIT: u32 = 3;

/// Whether no stream is subscribed.
fn idle() -> bool {
    let hub = hub().lock().expect("log-wake hub");
    hub.sessions.is_empty() && hub.tasks.is_empty()
}

/// Hands `payload` to the streams waiting on the resource it names.
fn dispatch(payload: &str) {
    hub()
        .lock()
        .expect("log-wake hub")
        .dispatched
        .send_modify(|n| *n += 1);
    let Some((prefix, id)) = payload.split_once(':') else {
        return;
    };
    let hub = hub().lock().expect("log-wake hub");
    let map = match prefix {
        "s" => &hub.sessions,
        "t" => &hub.tasks,
        _ => return,
    };
    if let Some(tx) = map.get(id) {
        // `send` fails only when nobody is waiting, which is the same as the
        // id not being in the map: a stream that ended between the lookup and
        // the send. Nothing is owed to it.
        let _ = tx.send(payload.to_owned());
    }
}
