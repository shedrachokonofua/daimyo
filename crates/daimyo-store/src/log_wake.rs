//! One wake subscription per logical database per process, shared by streams
//! and work loops.
//!
//! Stored events (a session's log, a task's events) and new work commit in
//! PostgreSQL and become visible to other replicas only then. A write marks
//! its wake on its connection in that same transaction (`daimyo_mark_wake`,
//! migration 0058): a rollback drops the mark with the work, a commit keeps
//! it. When the connection returns to its pool, the store takes the committed
//! marks and hands them to its [`WakeBus`]: over NATS to every replica, or
//! straight into this process's fan-out when the store has no NATS client
//! (tests and single-process tools).
//!
//! Wakes do not use `NOTIFY`. A transaction that queued one takes a
//! database-wide lock at commit and holds it through its WAL flush, so every
//! notifying commit waited for the previous one to reach disk.
//!
//! The payload is `<kind>:<id>` (`s:` a session, `t:` a task, `w:` a work
//! topic, `g:` an attestation gate `<org>/<agent>`). A replica holds one
//! subscription and hands each payload to the streams waiting on that id; a
//! payload that names nobody waiting is dropped. Wakes published while the
//! subscription reconnects, or marked on a connection that closes instead of
//! returning to its pool, are lost, so every stream also keeps a slow
//! backstop poll.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};

use futures::StreamExt;
use sha2::{Digest, Sha256};
use sqlx::Connection;
use tokio::sync::broadcast;

use crate::store::Store;

/// A payload naming a session whose log grew.
pub fn session_payload(session: &str) -> String {
    format!("s:{session}")
}

/// A payload naming a task whose event log grew.
pub fn task_payload(task: &str) -> String {
    format!("t:{task}")
}

/// Announces that `session`'s log grew, delivered once `conn`'s transaction
/// has committed and the connection is back in its pool. A caller outside a
/// transaction announces it when it releases the connection.
pub async fn notify_session(
    conn: &mut sqlx::PgConnection,
    session: &str,
) -> crate::error::Result<()> {
    mark(conn, &session_payload(session)).await
}

/// Announces that `task`'s event log grew; see [`notify_session`].
pub async fn notify_task(conn: &mut sqlx::PgConnection, task: &str) -> crate::error::Result<()> {
    mark(conn, &task_payload(task)).await
}

/// Announces new work on `topic` (a `w:` payload); see [`notify_session`]
/// and [`LogWake::work`].
pub async fn notify_work(conn: &mut sqlx::PgConnection, topic: &str) -> crate::error::Result<()> {
    mark(conn, &format!("w:{topic}")).await
}

/// The kind of a mark that is a log line, not a wake: a task event that the
/// NUL rule changed. A rolled-back event drops it, like any mark.
const REPLACED_EVENT: &str = "n:";

/// Marks that the stored event `sequence` of `task` had U+0000 replaced, to be
/// logged once its transaction has committed. The line holds no content.
pub(crate) async fn mark_replaced_event(
    conn: &mut sqlx::PgConnection,
    task: &str,
    sequence: i64,
    event_type: &str,
) -> crate::error::Result<()> {
    // Marks are a space-separated list, and only a type's name belongs in a log.
    let named = event_type
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
    let event_type = if named { event_type } else { "other" };
    mark(
        conn,
        &format!("{REPLACED_EVENT}{task}:{sequence}:{event_type}"),
    )
    .await
}

/// Logs the replaced-event marks among `marks` and returns the wakes.
fn log_replaced_events(marks: &str) -> String {
    let (events, wakes): (Vec<&str>, Vec<&str>) = marks
        .split(' ')
        .partition(|mark| mark.starts_with(REPLACED_EVENT));
    for event in events {
        let mut parts = event[REPLACED_EVENT.len()..].splitn(3, ':');
        if let (Some(task_id), Some(sequence), Some(event_type)) =
            (parts.next(), parts.next(), parts.next())
        {
            tracing::info!(
                task_id,
                event_type,
                sequence,
                "replaced NUL characters in a stored task event"
            );
        }
    }
    wakes.join(" ")
}

/// Marks `payload` on `conn`; the store publishes it after commit.
pub(crate) async fn mark(conn: &mut sqlx::PgConnection, payload: &str) -> crate::error::Result<()> {
    sqlx::query("SELECT daimyo_mark_wake($1)")
        .bind(payload)
        .execute(conn)
        .await?;
    Ok(())
}

/// Where a store's committed wake marks go when a connection returns to its
/// pool: NATS once [`Store::wake_over_nats`] attached a client, else this
/// process's fan-out.
pub(crate) struct WakeBus {
    /// The logical database the marks were made in; keys the fan-out.
    database: String,
    /// The core NATS subject for this database's wakes.
    subject: String,
    nats: OnceLock<async_nats::Client>,
}

impl WakeBus {
    pub(crate) fn new(database: String) -> Self {
        // Every replica of one install derives the same subject; databases on
        // one NATS server (test fixtures) stay apart.
        let digest = hex::encode(Sha256::digest(database.as_bytes()));
        Self {
            subject: format!("daimyo.wake.{}", &digest[..16]),
            database,
            nats: OnceLock::new(),
        }
    }

    pub(crate) fn database(&self) -> &str {
        &self.database
    }

    fn subject(&self) -> &str {
        &self.subject
    }

    fn nats(&self) -> Option<&async_nats::Client> {
        self.nats.get()
    }

    /// Publishes over `client` from now on; `false` when a client was
    /// already attached.
    pub(crate) fn attach_nats(&self, client: async_nats::Client) -> bool {
        self.nats.set(client).is_ok()
    }

    /// The pool's `after_release` hook: takes the marks `conn` committed and
    /// publishes them. Returns whether the connection may be pooled again.
    ///
    /// A connection still inside a transaction (sqlx's own, or one that has
    /// written since a raw `BEGIN`) is closed instead: its marks are not
    /// committed, and it must not be handed to the next caller. A failed take
    /// keeps the connection; sqlx's release ping decides whether it is still
    /// usable, and the lost wake falls to the backstop.
    pub(crate) async fn release(&self, conn: &mut sqlx::PgConnection) -> sqlx::Result<bool> {
        if conn.is_in_transaction() {
            return Ok(false);
        }
        let pending: Option<String> = match sqlx::query_scalar("SELECT daimyo_take_wakes()")
            .fetch_one(&mut *conn)
            .await
        {
            Ok(pending) => pending,
            Err(err) => {
                tracing::warn!(error = %err, "taking committed wake marks failed");
                return Ok(true);
            }
        };
        let Some(pending) = pending else {
            return Ok(false);
        };
        let wakes = log_replaced_events(&pending);
        if !wakes.is_empty() {
            self.publish(wakes).await;
        }
        Ok(true)
    }

    async fn publish(&self, pending: String) {
        match self.nats.get() {
            Some(client) => {
                if let Err(err) = client.publish(self.subject.clone(), pending.into()).await {
                    tracing::warn!(error = %err, "publishing wakes failed; the backstop polls cover them");
                }
            }
            None => {
                let hub = hubs()
                    .lock()
                    .expect("log-wake hubs")
                    .get(&self.database)
                    .cloned();
                if let Some(hub) = hub {
                    dispatch_all(&hub, &pending);
                }
            }
        }
    }
}

/// How many wakes one subscriber may have queued unread.
///
/// A burst larger than this drops the oldest for that subscriber only. The
/// drop is harmless: the wake is a hint, and the stream re-reads the log,
/// which is the source of truth.
const FANOUT_CAPACITY: usize = 64;

/// The one key in [`Hub::gates`]: gate wakes go to every gate subscriber.
const GATE_KEY: &str = "*";

/// The database-wide fan-out: one wake subscription, shared by every stream
/// and worker using that database on this replica.
struct Hub {
    sessions: HashMap<String, broadcast::Sender<String>>,
    tasks: HashMap<String, broadcast::Sender<String>>,
    work: HashMap<String, broadcast::Sender<String>>,
    gates: HashMap<String, broadcast::Sender<String>>,
    /// Subscribers to every session's wakes, under [`GATE_KEY`].
    all_sessions: HashMap<String, broadcast::Sender<String>>,
    /// Wake subscriptions this process currently holds. One while any
    /// stream is open; a listener whose subscription ended is replaced by
    /// the next subscriber, never stacked on top of a live one.
    listeners: usize,
    /// The live listener task. The last subscriber aborts it, because a
    /// subscription with nothing to read does not wake on its own and the
    /// task would otherwise keep the count at 1 forever.
    listener: Option<tokio::task::JoinHandle<()>>,
    /// Bumped each time a listener has subscribed and back to the value it
    /// had before when that listener stops, so a subscriber can tell a wake
    /// published now will be received by a listener that is up.
    attached: tokio::sync::watch::Sender<u64>,
    is_attached: bool,
    dispatched: tokio::sync::watch::Sender<u64>,
}

impl Hub {
    fn new() -> Self {
        Self {
            sessions: HashMap::new(),
            tasks: HashMap::new(),
            work: HashMap::new(),
            gates: HashMap::new(),
            all_sessions: HashMap::new(),
            listeners: 0,
            listener: None,
            attached: tokio::sync::watch::channel(0).0,
            is_attached: false,
            dispatched: tokio::sync::watch::channel(0).0,
        }
    }

    fn subscribed(&self) -> bool {
        !self.sessions.is_empty()
            || !self.tasks.is_empty()
            || !self.work.is_empty()
            || !self.gates.is_empty()
            || !self.all_sessions.is_empty()
    }

    fn map(&mut self, kind: &Kind) -> &mut HashMap<String, broadcast::Sender<String>> {
        match kind {
            Kind::Session => &mut self.sessions,
            Kind::Task => &mut self.tasks,
            Kind::Work => &mut self.work,
            Kind::Gate => &mut self.gates,
            Kind::AllSessions => &mut self.all_sessions,
        }
    }

    fn detach(&mut self) {
        if self.is_attached {
            self.is_attached = false;
            self.attached.send_modify(|n| *n += 1);
        }
    }
}

type SharedHub = Arc<Mutex<Hub>>;

fn hubs() -> &'static Mutex<HashMap<String, SharedHub>> {
    static HUBS: LazyLock<Mutex<HashMap<String, SharedHub>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    &HUBS
}

fn hub_for(store: &Store) -> Option<SharedHub> {
    hubs()
        .lock()
        .expect("log-wake hubs")
        .get(&store.wake_database_key())
        .cloned()
}

/// How many wake subscriptions this process currently holds.
///
/// Each logical database has one shared listener; a normal replica uses one
/// database. Counts aggregate across databases used by integration fixtures.
pub fn listener_count() -> usize {
    hubs()
        .lock()
        .expect("log-wake hubs")
        .values()
        .map(|hub| hub.lock().expect("log-wake hub").listeners)
        .sum()
}

/// How many listeners are held for this store's logical database.
pub fn listener_count_for(store: &Store) -> usize {
    hub_for(store)
        .map(|hub| hub.lock().expect("log-wake hub").listeners)
        .unwrap_or(0)
}

/// How many event streams subscribe to `id` in this store's database.
pub fn subscribers_for(store: &Store, id: &str) -> usize {
    hub_for(store)
        .map(|hub| {
            let hub = hub.lock().expect("log-wake hub");
            hub.sessions
                .get(id)
                .or_else(|| hub.tasks.get(id))
                .map(|tx| tx.receiver_count())
                .unwrap_or(0)
        })
        .unwrap_or(0)
}

/// Waits until this store's shared database listener is attached.
/// Subscribe before calling; unrelated databases do not affect readiness.
pub async fn listener_attached_for(store: &Store) {
    let attached = hubs()
        .lock()
        .expect("log-wake hubs")
        .get(&store.wake_database_key())
        .map(|hub| hub.lock().expect("log-wake hub").attached.subscribe());
    if let Some(mut rx) = attached {
        while (*rx.borrow()).is_multiple_of(2) {
            if rx.changed().await.is_err() {
                break;
            }
        }
    }
}

/// How many notifications this store's listener has handed to its fan-out.
pub fn dispatched_for(store: &Store) -> u64 {
    hub_for(store)
        .map(|hub| *hub.lock().expect("log-wake hub").dispatched.borrow())
        .unwrap_or(0)
}

/// Resolves once this store's dispatch count has moved past `seen`.
/// Keep a subscription alive across taking the count and waiting on it.
pub async fn dispatched_past_for(store: &Store, seen: u64) {
    let Some(hub) = hub_for(store) else {
        return;
    };
    let mut rx = hub.lock().expect("log-wake hub").dispatched.subscribe();
    while *rx.borrow() <= seen {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

/// A subscription to one resource's wakes.
///
/// The subscription is what keeps the shared listener up: the first one opens
/// it, and the last one to drop closes it, so a replica with no open stream
/// holds no wake subscription. Dropping it also removes the resource from
/// the fan-out once no stream still waits on it.
pub struct LogWake {
    id: String,
    kind: Kind,
    rx: Option<broadcast::Receiver<String>>,
    hub: SharedHub,
    database: String,
}

enum Kind {
    Session,
    Task,
    Work,
    Gate,
    AllSessions,
}

impl LogWake {
    /// Subscribes to `session`'s log wakes and starts the shared listener if
    /// this is the first subscriber on the process.
    pub fn session(store: &Store, session: &str) -> Self {
        Self::open(store, Kind::Session, session)
    }

    /// Subscribes to `task`'s event-log wakes; see [`Self::session`].
    pub fn task(store: &Store, task: &str) -> Self {
        Self::open(store, Kind::Task, task)
    }

    /// Subscribes to transactional work hints on `topic` using the same
    /// process-wide listener as event streams. Subscribe before the initial
    /// work query, then use [`Self::changed`] and a slow recovery poll.
    pub fn work(store: &Store, topic: &str) -> Self {
        Self::open(store, Kind::Work, topic)
    }

    /// Subscribes to every attestation gate flip
    /// ([`crate::attestations::notify_gate_changed`]); read them with
    /// [`Self::next_gate`].
    pub fn gate(store: &Store) -> Self {
        Self::open(store, Kind::Gate, GATE_KEY)
    }

    /// Subscribes to every session's log wakes; read them with
    /// [`Self::next_session`]. For a loop that acts on whichever session's
    /// log grew, such as the session log publisher.
    pub fn all_sessions(store: &Store) -> Self {
        Self::open(store, Kind::AllSessions, GATE_KEY)
    }

    fn open(store: &Store, kind: Kind, id: &str) -> Self {
        let database = store.wake_database_key();
        let mut registry = hubs().lock().expect("log-wake hubs");
        let shared = registry
            .entry(database.clone())
            .or_insert_with(|| Arc::new(Mutex::new(Hub::new())))
            .clone();
        let rx = {
            let mut hub = shared.lock().expect("log-wake hub");
            let map = hub.map(&kind);
            let tx = map.entry(id.to_owned()).or_insert_with(|| {
                let (tx, _) = broadcast::channel(FANOUT_CAPACITY);
                tx
            });
            let rx = tx.subscribe();
            // The listener starts while the subscription already exists, so a
            // wake that arrives as the first stream opens is not lost to a
            // hub that nobody has subscribed to yet.
            if hub.listeners == 0 {
                hub.listeners = 1;
                let task = tokio::spawn(run(store.share(), shared.clone()));
                hub.listener = Some(task);
            }
            rx
        };
        drop(registry);
        Self {
            id: id.to_owned(),
            kind,
            rx: Some(rx),
            hub: shared,
            database,
        }
    }

    /// Resolves when this resource's log has grown.
    ///
    /// A wake that arrived before the call is consumed too, so a commit that
    /// races the stream's first read is not missed. A lagged subscriber (its
    /// queue overflowed) resolves as well: the log, not the wake, decides
    /// what is new.
    pub async fn changed(&mut self) {
        loop {
            match self
                .rx
                .as_mut()
                .expect("live log-wake receiver")
                .recv()
                .await
            {
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => return,
                Err(broadcast::error::RecvError::Closed) => {
                    std::future::pending::<()>().await;
                }
            }
        }
    }

    /// Resolves with the `<org>/<agent>` of the next gate flip, or `None`
    /// when this subscriber fell behind and lost some: the caller then
    /// rechecks every gate.
    pub async fn next_gate(&mut self) -> Option<String> {
        loop {
            match self
                .rx
                .as_mut()
                .expect("live log-wake receiver")
                .recv()
                .await
            {
                Ok(payload) => {
                    return Some(
                        payload
                            .split_once(':')
                            .map_or(payload.as_str(), |(_, gate)| gate)
                            .to_owned(),
                    );
                }
                Err(broadcast::error::RecvError::Lagged(_)) => return None,
                Err(broadcast::error::RecvError::Closed) => {
                    std::future::pending::<()>().await;
                }
            }
        }
    }

    /// Resolves with the id of the next session whose log grew, or `None`
    /// when this subscriber fell behind and lost some: the caller then
    /// rechecks every session it cares about. For [`Self::all_sessions`].
    pub async fn next_session(&mut self) -> Option<String> {
        // Same payload shape as a gate wake: `<kind>:<id>`.
        self.next_gate().await
    }

    /// Drops queued wakes, returning whether any hint was consumed.
    ///
    /// A stream calls this after a re-read that found nothing new. The wake
    /// is a hint that the log grew, and once the log has been read the hint
    /// is spent; leaving it queued would make [`changed`] ready at once and
    /// starve whatever else the stream waits on.
    pub fn drain(&mut self) -> bool {
        let mut drained = false;
        let rx = self.rx.as_mut().expect("live log-wake receiver");
        loop {
            match rx.try_recv() {
                Ok(_) | Err(broadcast::error::TryRecvError::Lagged(_)) => drained = true,
                Err(
                    broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed,
                ) => {
                    return drained;
                }
            }
        }
    }
}

impl Drop for LogWake {
    fn drop(&mut self) {
        let mut registry = hubs().lock().expect("log-wake hubs");
        let mut hub = self.hub.lock().expect("log-wake hub");
        drop(self.rx.take());
        let map = hub.map(&self.kind);
        // Remove our receiver while serialized with every other drop, so the
        // final concurrent drop sees zero receivers rather than stale counts.
        if map.get(&self.id).is_some_and(|tx| tx.receiver_count() == 0) {
            map.remove(&self.id);
        }
        // The listener task waits on a subscription that only wakes for a
        // message or a lost connection, so it cannot notice it has nobody
        // left. The last subscriber stops it here. The count drops and the
        // attach counter moves back to even, so the next subscriber waits for
        // its own listener. The task is aborted and never reaches its own
        // accounting.
        if !hub.subscribed() && hub.listeners > 0 {
            hub.listeners = 0;
            hub.detach();
            if let Some(task) = hub.listener.take() {
                task.abort();
            }
            registry.remove(&self.database);
        }
    }
}

/// Receives this database's wakes and fans them out until the subscription
/// ends or the last subscriber aborts it.
async fn run(store: Store, hub: SharedHub) {
    if let Err(err) = drive(&store, &hub).await {
        tracing::warn!(
            error = %err,
            "wake listener stopped; a replacement subscribes shortly"
        );
        // A transport that fails at once would otherwise respin the
        // replacement in a tight loop.
        tokio::time::sleep(LISTENER_RETRY).await;
    }
    // A stream that subscribed while this listener was shutting down found
    // the count still at 1 and did not start its own. Start one for it now,
    // decided before the spawn so no mutex guard crosses an await. An abort
    // skips this: the last subscriber already did the accounting.
    if took_over(&hub) {
        // Spawned from a function that does not await, so `run`'s future is
        // not asked to be Send from inside itself.
        replace(store, hub);
    }
}

fn replace(store: Store, hub: SharedHub) {
    let mut state = hub.lock().expect("log-wake hub");
    if state.listeners == 0 || !state.subscribed() {
        return;
    }
    let task = tokio::spawn(run(store, hub.clone()));
    state.listener = Some(task);
}

/// Counts this listener as gone and, when streams are still subscribed,
/// counts the replacement. Returns whether a replacement should start.
///
/// An aborted listener never gets here. The last subscriber has already set
/// the count to 0, and a subscriber that arrived since started its own
/// listener, so a late call would double-count. The count being 0 means
/// someone else owns the accounting now.
fn took_over(hub: &SharedHub) -> bool {
    let mut hub = hub.lock().expect("log-wake hub");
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
    hub.detach();
    let restart = hub.subscribed();
    if restart {
        hub.listeners += 1;
    }
    restart
}

async fn drive(store: &Store, hub: &SharedHub) -> Result<(), String> {
    match store.wake_bus().nats() {
        Some(client) => drive_nats(client, store.wake_bus().subject(), hub).await,
        None => drive_local(hub).await,
    }
}

/// One core NATS subscription on the database's wake subject. The client
/// reconnects and resubscribes on its own; wakes published meanwhile are
/// lost to the backstops.
async fn drive_nats(
    client: &async_nats::Client,
    subject: &str,
    hub: &SharedHub,
) -> Result<(), String> {
    let mut subscription = client
        .subscribe(subject.to_owned())
        .await
        .map_err(|err| format!("subscribing to {subject}: {err}"))?;
    attach(hub);
    loop {
        match tokio::time::timeout(LISTENER_LINGER, subscription.next()).await {
            Ok(Some(message)) => match std::str::from_utf8(&message.payload) {
                Ok(pending) => dispatch_all(hub, pending),
                Err(_) => tracing::warn!(%subject, "dropping a wake that is not UTF-8"),
            },
            Ok(None) => return Err(format!("the {subject} subscription ended")),
            Err(_) => {}
        }
        if idle(hub) {
            return Ok(());
        }
    }
}

/// Without NATS the releasing connection dispatches straight into the hub
/// ([`WakeBus::release`]); the listener only holds the attachment.
async fn drive_local(hub: &SharedHub) -> Result<(), String> {
    attach(hub);
    loop {
        tokio::time::sleep(LISTENER_LINGER).await;
        if idle(hub) {
            return Ok(());
        }
    }
}

fn attach(hub: &SharedHub) {
    let mut hub = hub.lock().expect("log-wake hub");
    hub.is_attached = true;
    hub.attached.send_modify(|n| *n += 1);
}

/// How long the listener waits for a wake before checking it still has a
/// subscriber. The last subscriber aborts the task itself; this only catches
/// a listener whose subscribers were leaked.
const LISTENER_LINGER: std::time::Duration = std::time::Duration::from_secs(2);

/// How long a failed listener waits before its replacement subscribes.
const LISTENER_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// Whether no stream is subscribed.
fn idle(hub: &SharedHub) -> bool {
    let hub = hub.lock().expect("log-wake hub");
    !hub.subscribed()
}

/// Hands every payload in `pending` (space-separated) to the streams waiting
/// on the resource it names.
fn dispatch_all(hub: &SharedHub, pending: &str) {
    for payload in pending.split(' ').filter(|payload| !payload.is_empty()) {
        dispatch(hub, payload);
    }
}

/// Hands `payload` to the streams waiting on the resource it names.
fn dispatch(hub: &SharedHub, payload: &str) {
    let Some((prefix, id)) = payload.split_once(':') else {
        return;
    };
    let hub = hub.lock().expect("log-wake hub");
    hub.dispatched.send_modify(|n| *n += 1);
    let (map, id) = match prefix {
        "s" => (&hub.sessions, id),
        "t" => (&hub.tasks, id),
        "w" => (&hub.work, id),
        "g" => (&hub.gates, GATE_KEY),
        _ => return,
    };
    if let Some(tx) = map.get(id) {
        // `send` fails only when nobody is waiting, which is the same as the
        // id not being in the map: a stream that ended between the lookup and
        // the send. Nothing is owed to it.
        let _ = tx.send(payload.to_owned());
    }
    if prefix == "s"
        && let Some(tx) = hub.all_sessions.get(GATE_KEY)
    {
        let _ = tx.send(payload.to_owned());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_initial_attach_does_not_signal_readiness() {
        let shared = Arc::new(Mutex::new(Hub::new()));
        {
            let mut hub = shared.lock().unwrap();
            hub.listeners = 1;
            hub.work
                .insert("tasks".to_owned(), broadcast::channel(FANOUT_CAPACITY).0);
        }
        assert!(took_over(&shared));
        assert_eq!(*shared.lock().unwrap().attached.borrow(), 0);
        {
            let mut hub = shared.lock().unwrap();
            hub.is_attached = true;
            hub.attached.send_modify(|n| *n += 1);
        }
        assert!(took_over(&shared));
        assert_eq!(*shared.lock().unwrap().attached.borrow(), 2);
        assert!(!shared.lock().unwrap().is_attached);
    }

    #[test]
    fn concurrent_final_receivers_remove_the_hub() {
        let database = "concurrent-drop-regression".to_owned();
        let shared = Arc::new(Mutex::new(Hub::new()));
        let (tx, rx) = broadcast::channel(FANOUT_CAPACITY);
        let second_rx = tx.subscribe();
        {
            let mut hub = shared.lock().unwrap();
            hub.listeners = 1;
            hub.work.insert("tasks".to_owned(), tx);
        }
        hubs()
            .lock()
            .unwrap()
            .insert(database.clone(), shared.clone());
        let start = Arc::new(std::sync::Barrier::new(3));
        let threads: Vec<_> = [rx, second_rx]
            .into_iter()
            .map(|rx| {
                let wake = LogWake {
                    id: "tasks".to_owned(),
                    kind: Kind::Work,
                    rx: Some(rx),
                    hub: shared.clone(),
                    database: database.clone(),
                };
                let start = start.clone();
                std::thread::spawn(move || {
                    start.wait();
                    drop(wake);
                })
            })
            .collect();
        start.wait();
        for thread in threads {
            thread.join().unwrap();
        }
        assert!(!hubs().lock().unwrap().contains_key(&database));
        let hub = shared.lock().unwrap();
        assert!(!hub.subscribed());
        assert_eq!(hub.listeners, 0);
    }
}
