//! The CPU sampler beside the real service: it starts only there, never
//! disturbs readiness, and stops with it.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use daimyo_sidecar::config::SidecarConfig;
use daimyo_sidecar::{install_crypto_provider, measurements, server};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::fmt::format::JsonFields;

/// Both tests use the sidecar's fixed loopback ports.
static PORTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn grants() -> Value {
    json!({
        "workload": {"kind": "task", "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV"},
        "audit": {"url": "http://127.0.0.1:9/audit", "token": "test"},
        "grants": [],
    })
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("dmy-sampling-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn samples(text: &str) -> Vec<Value> {
    text.lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|line| line["event"] == "sidecar_cpu_stat")
        .collect()
}

impl Log {
    fn samples(&self) -> Vec<Value> {
        samples(&String::from_utf8(self.0.lock().unwrap().clone()).unwrap())
    }

    /// Waits, in real time, until there are `count` samples.
    async fn wait_for(&self, count: usize) -> Vec<Value> {
        for _ in 0..10_000 {
            let samples = self.samples();
            if samples.len() >= count {
                return samples;
            }
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(1));
        }
        panic!("no sample {count}: {:?}", self.samples());
    }

    /// Lets whatever is due run, then counts.
    async fn settled(&self) -> usize {
        for _ in 0..50 {
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(1));
        }
        self.samples().len()
    }
}

async fn ready() -> bool {
    let Ok(mut stream) = tokio::net::TcpStream::connect("127.0.0.1:15000").await else {
        return false;
    };
    stream
        .write_all(b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    answer.starts_with("HTTP/1.1 200")
}

/// A sidecar cgroup that cannot be read beside a readable parent.
fn hierarchy(root: &Path) -> PathBuf {
    let proc_self = root.join("proc");
    std::fs::create_dir_all(&proc_self).unwrap();
    std::fs::create_dir_all(root.join("cg/pod")).unwrap();
    std::fs::write(root.join("cg/pod/cpu.stat"), "nr_periods 999\n").unwrap();
    std::fs::write(proc_self.join("cgroup"), "0::/pod/sidecar\n").unwrap();
    std::fs::write(
        proc_self.join("mountinfo"),
        format!(
            "30 23 0:26 / {} rw - cgroup2 cgroup2 rw\n",
            root.join("cg").display()
        ),
    )
    .unwrap();
    proc_self
}

#[tokio::test(start_paused = true)]
async fn an_unreadable_cgroup_leaves_readiness_alone_until_it_recovers() {
    let _ports = PORTS.lock().await;
    // A paused Tokio clock jumps to the next timer when the runtime is idle,
    // as it is while a network reply is in flight. That adds a sample. It does
    // not jump while a blocking task runs, so hold one until the test ends:
    // the task returns when `_hold_clock` drops, also if an assertion fails.
    let (_hold_clock, released) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || released.recv());
    install_crypto_provider();
    let log = Log::default();
    let writer = log.clone();
    let _log = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .fmt_fields(JsonFields::new())
            .event_format(daimyo_telemetry::FlatJson)
            .with_writer(move || writer.clone())
            .finish(),
    );
    let root = TempDir::new();
    let proc_self = hierarchy(&root.0);
    let config = SidecarConfig::from_grants(serde_json::from_value(grants()).unwrap()).unwrap();
    let shutdown = CancellationToken::new();
    let service = measurements::while_sampling(
        &proc_self,
        &shutdown,
        server::serve(config, shutdown.clone()),
    );

    let drive = async {
        while !ready().await {
            tokio::task::yield_now().await;
        }
        for count in 1..=3 {
            let samples = log.wait_for(count).await;
            assert_eq!(log.settled().await, count);
            let sample = &samples[count - 1];
            assert_eq!(sample["availability"], "unavailable", "{sample}");
            assert_eq!(
                sample["unavailable_fields"],
                r#"["nr_periods","nr_throttled","throttled_usec"]"#
            );
            assert!(sample.get("nr_periods").is_none(), "{sample}");
            assert!(sample["timestamp"].is_string());
            assert!(ready().await);
            tokio::time::advance(Duration::from_secs(5)).await;
        }

        std::fs::create_dir_all(root.0.join("cg/pod/sidecar")).unwrap();
        std::fs::write(
            root.0.join("cg/pod/sidecar/cpu.stat"),
            "nr_periods 7\nnr_throttled 0\n",
        )
        .unwrap();
        // The sample already due may have been read before the file existed.
        let before = log.wait_for(4).await.len();
        // A long stall is followed by one sample, not one per missed interval.
        tokio::time::advance(Duration::from_secs(60)).await;
        let samples = log.wait_for(before + 1).await;
        assert_eq!(log.settled().await, before + 1);
        let sample = &samples[before];
        assert_eq!(sample["availability"], "partial", "{sample}");
        assert_eq!(sample["nr_periods"], 7);
        assert_eq!(sample["nr_throttled"], 0);
        assert_eq!(sample["unavailable_fields"], r#"["throttled_usec"]"#);
        assert!(ready().await);
        shutdown.cancel();
    };
    let (served, ()) = tokio::join!(service, drive);
    served.unwrap();

    let stopped = log.samples().len();
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(log.settled().await, stopped);
}

#[tokio::test]
async fn only_the_serving_command_samples() {
    let _ports = PORTS.lock().await;
    let binary = env!("CARGO_BIN_EXE_daimyo-sidecar");
    let run = |command: &str| {
        let output = Command::new(binary).arg(command).output().unwrap();
        String::from_utf8(output.stderr).unwrap()
    };
    assert_eq!(samples(&run("probe")), Vec::<Value>::new());
    assert_eq!(samples(&run("capabilities")), Vec::<Value>::new());

    let root = TempDir::new();
    let path = root.0.join("grants.json");
    std::fs::write(&path, grants().to_string()).unwrap();
    let mut child = Command::new(binary)
        .arg("--grants")
        .arg(&path)
        .env_remove("RUST_LOG")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    for _ in 0..1_000 {
        if ready().await {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(ready().await);
    assert!(
        Command::new("kill")
            .arg(child.id().to_string())
            .status()
            .unwrap()
            .success()
    );
    let status = child.wait().unwrap();
    let mut log = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut log).unwrap();
    assert!(status.success(), "{log}");
    // The first sample is immediate, from the real `/proc/self`.
    let first = samples(&log);
    assert_eq!(first.len(), 1, "{log}");
    println!("live sample: {}", first[0]);
}
