//! A supervisor held up for longer than its lease (§8.5).
//!
//! The database goes silent, the database restarts, or the engine itself
//! stands still; the task is being launched or already runs; and either the
//! same replica is the only one, or another one takes over meanwhile. Whatever
//! the combination, the task is launched once, its events are stored once and
//! its pod and credentials go once, at the end.

use std::sync::atomic::AtomicUsize;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::*;

const LEASE: Duration = Duration::from_secs(1);
const OUTAGE: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    /// Connections stay open and nothing comes back until it is over.
    SilentDatabase,
    /// Connections break, and new ones are refused until it is over.
    DatabaseRestart,
    /// The engine's whole process stands still.
    EnginePause,
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Launching,
    Running,
}

const UP: usize = 0;
const SILENT: usize = 1;
const DOWN: usize = 2;

/// A way to the test database that can be cut off.
struct Line {
    url: String,
    mode: Arc<AtomicUsize>,
}

impl Line {
    async fn to(url: &str) -> Self {
        let hostport = url.split_once('@').expect("credentials").1;
        let hostport = hostport.split_once('/').expect("path").0.to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        let mode = Arc::new(AtomicUsize::new(UP));
        let url = url.replace(&hostport, &format!("127.0.0.1:{port}"));
        let line = mode.clone();
        tokio::spawn(async move {
            loop {
                let (client, _) = listener.accept().await.expect("accept");
                let (mode, hostport) = (line.clone(), hostport.clone());
                tokio::spawn(async move {
                    if mode.load(Ordering::SeqCst) == DOWN {
                        return;
                    }
                    let server = TcpStream::connect(&hostport).await.expect("database");
                    let (from_client, to_client) = client.into_split();
                    let (from_server, to_server) = server.into_split();
                    tokio::select! {
                        () = carry(from_client, to_server, &mode) => {}
                        () = carry(from_server, to_client, &mode) => {}
                        () = down(&mode) => {}
                    }
                });
            }
        });
        Self { url, mode }
    }
}

async fn down(mode: &AtomicUsize) {
    while mode.load(Ordering::SeqCst) != DOWN {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn carry(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mode: &AtomicUsize,
) {
    let mut buffer = [0_u8; 16_384];
    while let Ok(read) = from.read(&mut buffer).await {
        if read == 0 {
            return;
        }
        while mode.load(Ordering::SeqCst) == SILENT {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if to.write_all(&buffer[..read]).await.is_err() {
            return;
        }
    }
}

/// An engine in a runtime of its own, like a process, that can stand still.
struct Process {
    pause: tokio::sync::mpsc::UnboundedSender<Duration>,
    shutdown: CancellationToken,
    thread: std::thread::JoinHandle<()>,
}

impl Process {
    /// Runs `deps` over the store at `url`.
    fn start(mut deps: Arc<daimyo_engine::EngineDeps>, url: String) -> Self {
        let (pause, mut pauses) = tokio::sync::mpsc::unbounded_channel::<Duration>();
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let thread = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async move {
                    let api = url_for(&url, "daimyo_api", &db_name(&url));
                    let store = Store::connect(&api, &url).await.expect("connect");
                    Arc::get_mut(&mut deps).expect("unique deps").store = store;
                    tokio::spawn(async move {
                        while let Some(pause) = pauses.recv().await {
                            std::thread::sleep(pause);
                        }
                    });
                    Engine::new(deps.clone()).run(token).await;
                    deps.store.close().await;
                });
        });
        Self {
            pause,
            shutdown,
            thread,
        }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        tokio::task::spawn_blocking(move || self.thread.join())
            .await
            .expect("joins")
            .expect("engine stops");
    }
}

async fn admitted(harness: &Harness, deps: &Arc<daimyo_engine::EngineDeps>) -> TaskId {
    // Four severings keep the task running past the outage.
    let input = json!({"mode": "flap", "sever": 4, "nonce": ulid::Ulid::generate().to_string()});
    Admission::new(deps.clone())
        .create_task(&harness.principal(), &harness.request(AGENT, input))
        .await
        .expect("admitted")
        .id
}

async fn reached(harness: &Harness, task: &TaskId, phase: Phase) {
    match phase {
        Phase::Launching => {
            while harness.row(task).await.lease_owner.is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        Phase::Running => {
            while harness.row(task).await.a2a_task_id.is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

/// A backend slow to prepare a launch, and the messages its agent got.
async fn slow_backend() -> (Arc<ScriptedBackend>, Arc<Mutex<Vec<(String, String)>>>) {
    let mut backend = ScriptedBackend::new(Mode::Echo).await;
    let messages: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
    let (agent, _) = ScriptedAgent::spawn_recording_ids(Arc::default(), messages.clone()).await;
    backend.agent = agent;
    backend.discard_takes = Duration::from_secs(1);
    (Arc::new(backend), messages)
}

async fn held_up(fault: Fault, phase: Phase, another_replica: bool) {
    let harness = Harness::new(None).await;
    let (backend, messages) = slow_backend().await;
    let line = Line::to(&harness._db.url).await;
    let task = admitted(&harness, &harness.deps(LEASE)).await;
    let first = Process::start(
        harness.deps_with_backend(LEASE, backend.clone()),
        line.url.clone(),
    );
    reached(&harness, &task, phase).await;

    match fault {
        Fault::SilentDatabase => line.mode.store(SILENT, Ordering::SeqCst),
        Fault::DatabaseRestart => line.mode.store(DOWN, Ordering::SeqCst),
        Fault::EnginePause => first.pause.send(OUTAGE).expect("engine runs"),
    }
    let second =
        another_replica.then(|| start_engine(harness.deps_with_backend(LEASE, backend.clone())));
    tokio::time::sleep(OUTAGE).await;
    line.mode.store(UP, Ordering::SeqCst);

    let row = harness.terminal(&task).await;
    poll_count(|| backend.count("finish"), 1).await;
    // Whoever still believes in the task would act in this time.
    tokio::time::sleep(LEASE * 2).await;
    first.stop().await;
    if let Some((engine, shutdown)) = second {
        shutdown.cancel();
        engine.await.expect("engine stops");
    }
    assert_eq!(row.state, TaskState::Succeeded, "{:?}", row.failure_message);
    assert_eq!(backend.count("start"), 1, "launched once");
    assert_eq!(messages.lock().expect("lock").len(), 1, "told once");
    assert_eq!(harness.keys.created(), ["key-1"], "one set of credentials");
    assert_eq!(harness.progress(&task).await.len(), 1, "each event once");
    assert_eq!(backend.count("finish"), 1, "its pod went once, at the end");
}

macro_rules! held_up {
    ($($name:ident: $fault:ident, $phase:ident, $another:literal;)*) => {$(
        #[tokio::test]
        async fn $name() {
            held_up(Fault::$fault, Phase::$phase, $another).await;
        }
    )*};
}

held_up! {
    silent_database_while_launching: SilentDatabase, Launching, false;
    silent_database_while_running: SilentDatabase, Running, false;
    silent_database_while_launching_with_another_replica: SilentDatabase, Launching, true;
    silent_database_while_running_with_another_replica: SilentDatabase, Running, true;
    database_restart_while_launching: DatabaseRestart, Launching, false;
    database_restart_while_running: DatabaseRestart, Running, false;
    database_restart_while_launching_with_another_replica: DatabaseRestart, Launching, true;
    database_restart_while_running_with_another_replica: DatabaseRestart, Running, true;
    engine_pause_while_launching: EnginePause, Launching, false;
    engine_pause_while_running: EnginePause, Running, false;
    engine_pause_while_launching_with_another_replica: EnginePause, Launching, true;
    engine_pause_while_running_with_another_replica: EnginePause, Running, true;
}

/// A supervisor whose task was claimed again stops, and leaves the new
/// claim's lease, pod and credentials alone. `newer` builds the new owner from
/// the replica's name.
async fn claimed_away(phase: Phase, newer: impl Fn(&str) -> String) {
    let harness = Harness::new(None).await;
    let (backend, _) = slow_backend().await;
    let deps = harness.deps_with_backend(LEASE, backend.clone());
    let newer = newer(&deps.cfg.replica_id);
    let task = admitted(&harness, &deps).await;
    let (engine, shutdown) = start_engine(deps);
    reached(&harness, &task, phase).await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let expires = chrono::Utc::now() + chrono::Duration::hours(1);
    tasks::set_lease(&mut tx, &task, &newer, expires)
        .await
        .expect("claimed again");
    tx.commit().await.expect("commit");
    let taken = harness.row(&task).await;
    let (starts, events) = (backend.count("start"), harness.progress(&task).await.len());
    // Longer than the rest of the launch and all severings together.
    tokio::time::sleep(Duration::from_secs(6)).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    let row = harness.row(&task).await;
    assert_eq!(
        row.lease_owner,
        Some(newer),
        "the lease stays the new claim's"
    );
    assert!(row.lease_expires_at > Some(expires - chrono::Duration::minutes(1)));
    assert_eq!(row.state, taken.state, "the task is not moved");
    assert_eq!(backend.count("start"), starts, "nothing more is launched");
    assert_eq!(backend.count("finish"), 0, "the pod is left alone");
    assert_eq!(harness.progress(&task).await.len(), events);
    let live = match phase {
        // What it minted itself, if anything, it takes back.
        Phase::Launching => 0,
        Phase::Running => 1,
    };
    assert_eq!(
        harness.keys.created().len() - harness.keys.deleted().len(),
        live
    );
}

#[tokio::test]
async fn a_launch_claimed_again_by_its_own_replica_stops() {
    claimed_away(Phase::Launching, |replica| format!("{replica}#newer")).await;
}

#[tokio::test]
async fn a_running_task_claimed_again_by_its_own_replica_is_left_alone() {
    claimed_away(Phase::Running, |replica| format!("{replica}#newer")).await;
}

/// During an update or after a rollback, an engine from before claims had
/// names of their own takes the lease under its replica's name.
#[tokio::test]
async fn a_task_claimed_by_an_engine_from_before_is_left_alone() {
    claimed_away(Phase::Launching, |_| "daimyo-server-old-1".to_owned()).await;
    claimed_away(Phase::Running, |_| "daimyo-server-old-1".to_owned()).await;
}
