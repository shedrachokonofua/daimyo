//! Workspace saves over a fake `pods/exec` that breaks the way Kata
//! Containers does: once the client closes an exec's stdin, the command never
//! sees that end and at most 32 KiB more of its stdout arrive.
//!
//! The commands themselves run for real, with a Python stand-in for the
//! Linux-only `daimyo-exec target`.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;

use daimyo_exec::proto::{TargetReply, TargetRequest};
use daimyo_store::Store;
use daimyo_store::sandboxes::{OwnerKind, SandboxRow, SandboxState};
use daimyo_store::swarm_sandbox_slots as slots;
use daimyo_types::ids::OrgName;
use daimyo_vfs::backends::journal::{ARCHIVE_BYTES, JournalBackend};
use daimyo_vfs::{Exclusions, Filter, WorkspaceBackend};
use futures::{SinkExt, StreamExt};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

use super::swarm_sandbox_vfs::tests::member_store;
use super::swarm_sandbox_vfs::{ExecRunner, MemberTarget, TargetRunner};
use super::{SandboxConfig, SandboxService};
use crate::manifest::EXEC_BIN;

const HELPER: &str = r#"
import base64, hashlib, json, os, shutil, signal, sys, time
work = os.environ["FAKE_WORK"]
if sys.argv[1] == "reset":
    shutil.rmtree(work, ignore_errors=True); os.mkdir(work)
    marker = os.path.join(os.path.dirname(work), ".daimyo-slot")
    if os.path.exists(marker): os.remove(marker)
    if os.path.exists(work + ".reset-stall"): time.sleep(600)
    if os.path.exists(work + ".reset-fail"): sys.exit("an entry could not be deleted")
    sys.exit(0)
if sys.argv[1] == "read-job":
    sys.stdout.write('{"result":"notFound"}\n'); sys.exit(0)
if os.path.exists(work + ".stall"): time.sleep(600)
if os.path.exists(work + ".emfile"):
    sys.stderr.write("sh: error while loading shared libraries: libc.so.6: cannot close file descriptor: Error 24\n")
    sys.exit(127)
if os.path.exists(work + ".broken"): sys.exit("the helper is broken")
req = json.loads(sys.stdin.buffer.read())
if os.path.exists(work + ".die"): os.remove(work + ".die"); os.kill(os.getpid(), signal.SIGKILL)
root = os.path.join(work, req["root"])
b64 = lambda b: base64.b64encode(b).decode()
read = lambda p: open(os.path.join(root, p), "rb").read()
if req["op"] == "scan":
    out = {"result": "tree", "entries": []}
    for d, _, files in os.walk(root):
        for f in files:
            p = os.path.relpath(os.path.join(d, f), root); body = read(p)
            out["entries"].append({"path": p, "size": len(body), "sha256": hashlib.sha256(body).hexdigest()})
    out["entries"].sort(key=lambda e: e["path"])
elif req["op"] == "pull":
    out = {"result": "entries", "entries": [{"path": p, "content": b64(read(p))} for p in req["paths"]]}
elif req["op"] == "put":
    for e in req["entries"]:
        p = os.path.join(root, e["path"]); os.makedirs(os.path.dirname(p), exist_ok=True)
        open(p, "wb").write(base64.b64decode(e["content"]))
    out = {"result": "done"}
elif req["op"] == "remove":
    for p in req["paths"]: os.remove(os.path.join(root, p))
    out = {"result": "done"}
sys.stdout.write(json.dumps(out) + "\n")
"#;

/// Kata's cap on what still arrives once an exec's stdin was closed.
const AFTER_CLOSE: usize = 32 * 1024;

struct Kata {
    dir: tempfile::TempDir,
    execs: AtomicUsize,
    /// Execs that attached a stdin.
    with_stdin: AtomicUsize,
    /// Execs whose stdin the client closed before the output had ended.
    closed_early: AtomicUsize,
}

impl Kata {
    async fn start() -> (Arc<Self>, SandboxService) {
        // An exec touches no table, so the shared database will do.
        let database = std::env::var("DAIMYO_TEST_DATABASE_URL")
            .expect("DAIMYO_TEST_DATABASE_URL must point to the dev Postgres");
        Self::start_on(Store::connect(&database, &database).await.unwrap()).await
    }

    async fn start_on(store: Store) -> (Arc<Self>, SandboxService) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("volume/work")).unwrap();
        std::fs::write(dir.path().join("helper.py"), HELPER).unwrap();
        let tar_emfile = dir.path().join("tar-emfile.sh");
        std::fs::write(
            &tar_emfile,
            "#!/bin/sh\necho 'tar: error while loading shared libraries: libacl.so.1: cannot close file descriptor: Error 24' >&2\nexit 127\n",
        )
        .unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&tar_emfile).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&tar_emfile, perms).unwrap();
        }
        let kata = Arc::new(Self {
            dir,
            execs: AtomicUsize::new(0),
            with_stdin: AtomicUsize::new(0),
            closed_early: AtomicUsize::new(0),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let served = kata.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(served.clone().serve(stream));
            }
        });
        let kube = kube::Client::try_from(kube::Config::new(url.parse().unwrap())).unwrap();
        (
            kata,
            SandboxService::new(kube, store, SandboxConfig::default()),
        )
    }

    fn work(&self) -> PathBuf {
        self.dir.path().join("volume/work")
    }

    fn empty(&self) {
        let root = self.dir.path().join("volume");
        std::fs::remove_dir_all(&root).unwrap();
        std::fs::create_dir(&root).unwrap();
    }

    /// Turns a fault of the helper on or off.
    fn fault(&self, name: &str, on: bool) {
        let flag = self.work().with_file_name(format!("work.{name}"));
        if on {
            std::fs::write(flag, "").unwrap();
        } else {
            std::fs::remove_file(flag).unwrap();
        }
    }

    #[allow(clippy::result_large_err)]
    async fn serve(self: Arc<Self>, stream: TcpStream) {
        let mut asked = String::new();
        let socket =
            tokio_tungstenite::accept_hdr_async(stream, |req: &Request, mut res: Response| {
                asked = format!("http://pod{}", req.uri());
                res.headers_mut().insert(
                    "Sec-WebSocket-Protocol",
                    "v5.channel.k8s.io".parse().unwrap(),
                );
                Ok(res)
            })
            .await
            .unwrap();
        let work = self.work();
        let helper = format!("python3' '{}", self.dir.path().join("helper.py").display());
        let mut argv = Vec::new();
        let mut stdin = false;
        for (name, value) in url::Url::parse(&asked).unwrap().query_pairs() {
            match &*name {
                "command" => {
                    // Use the production helper for checked operations. Never
                    // run its PID-namespace reset against the test host.
                    let root = self.dir.path().join("volume");
                    let bin = std::env::current_exe()
                        .unwrap()
                        .parent()
                        .unwrap()
                        .parent()
                        .unwrap()
                        .join("daimyo-exec");
                    let real = bin.to_str().unwrap();
                    let mut mapped = value.replace("/workspace/", &format!("{}/", root.display()));
                    // One-shot: the VM restarts just before the next checked
                    // file operation, which during preparation is a restore.
                    let lose = self.dir.path().join("lose-restore");
                    if mapped.contains("'check-slot'")
                        && mapped.contains("'target'")
                        && std::fs::remove_file(&lose).is_ok()
                    {
                        self.empty();
                    }
                    let reset = mapped.contains("'reset'");
                    let target = mapped.contains("'target'");
                    let checked = mapped.contains("'check-slot'");
                    if reset {
                        // Reset uses kill(-1). Never run it outside a private PID namespace.
                        mapped = mapped.replace(EXEC_BIN, &helper);
                    } else if target
                        && (!checked
                            || ["broken", "emfile", "stall"]
                                .iter()
                                .any(|f| work.with_file_name(format!("work.{f}")).exists()))
                    {
                        mapped = mapped.replace(EXEC_BIN, &helper);
                    } else if mapped.contains("'archive'")
                        && work.with_file_name("work.tar-emfile").exists()
                    {
                        mapped = mapped.replace(
                            EXEC_BIN,
                            self.dir.path().join("tar-emfile.sh").to_str().unwrap(),
                        );
                    } else {
                        mapped = mapped.replace(EXEC_BIN, real);
                    }
                    if self.dir.path().join("old-binary").exists()
                        && (mapped.contains("'mark-slot'") || mapped.contains("'check-slot'"))
                    {
                        mapped =
                            "echo 'daimyo-exec: usage: an earlier release' >&2; exit 199".into();
                    }
                    argv.push(mapped);
                }
                "stdin" => stdin = value == "true",
                _ => {}
            }
        }
        // One-shot: the connection breaks before `read-job` replies.
        if argv.iter().any(|arg| arg.contains("'read-job'"))
            && std::fs::remove_file(self.dir.path().join("cut-read")).is_ok()
        {
            return;
        }
        self.execs.fetch_add(1, Ordering::SeqCst);
        self.with_stdin
            .fetch_add(usize::from(stdin), Ordering::SeqCst);
        let mut child = tokio::process::Command::new(&argv[0])
            .args(&argv[1..])
            .env("FAKE_WORK", &work)
            .stdin(if stdin { Stdio::piped() } else { Stdio::null() })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();

        let (mut to_client, mut from_client) = socket.split();
        for channel in 0..4u8 {
            let _ = to_client.send(Message::binary(vec![channel])).await;
        }
        let mut child_in = child.stdin.take();
        let closed = Arc::new(AtomicBool::new(false));
        let sees_close = closed.clone();
        let input = tokio::spawn(async move {
            while let Some(Ok(message)) = from_client.next().await {
                match message.into_data().as_ref() {
                    // The end of stdin is lost: the child's stays open.
                    [255, 0] => sees_close.store(true, Ordering::SeqCst),
                    [0, data @ ..] => {
                        if let Some(child_in) = &mut child_in {
                            let _ = child_in.write_all(data).await;
                        }
                    }
                    _ => {}
                }
            }
        });
        let mut stdout = child.stdout.take().unwrap();
        let mut stderr = child.stderr.take().unwrap();
        let mut late = 0;
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            let n = stdout.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            if closed.load(Ordering::SeqCst) {
                late += n;
                if late > AFTER_CLOSE {
                    // Nothing more arrives, and the command blocks on its pipe.
                    std::future::pending::<()>().await;
                }
            }
            let mut frame = vec![1];
            frame.extend_from_slice(&buf[..n]);
            if to_client.send(Message::binary(frame)).await.is_err() {
                return;
            }
        }
        self.closed_early
            .fetch_add(usize::from(closed.load(Ordering::SeqCst)), Ordering::SeqCst);
        let mut frame = vec![2];
        stderr.read_to_end(&mut frame).await.unwrap();
        let _ = to_client.send(Message::binary(frame)).await;
        let code = child.wait().await.unwrap().code().unwrap_or(-1);
        let mut frame = vec![3];
        frame.extend(
            serde_json::to_vec(&if code == 0 {
                json!({"status": "Success"})
            } else {
                json!({"status": "Failure", "reason": "NonZeroExitCode", "details": {
                    "causes": [{"reason": "ExitCode", "message": code.to_string()}]}})
            })
            .unwrap(),
        );
        let _ = to_client.send(Message::binary(frame)).await;
        let _ = to_client.close().await;
        input.abort();
    }
}

fn runner(service: &SandboxService) -> Arc<ExecRunner> {
    Arc::new(ExecRunner {
        service: service.clone(),
        pod: SandboxRow {
            id: "x".into(),
            org_id: "acme".into(),
            class: "vm".into(),
            owner_kind: OwnerKind::Principal,
            owner: "user:test".into(),
            state: SandboxState::Ready,
            image: Some("image".into()),
            expires_at: Utc::now(),
            labels: json!({}),
            pod: Some("sandbox-x".into()),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            failure_message: None,
        },
        slot: 0,
        expected: None,
    })
}

fn target(service: &SandboxService) -> MemberTarget {
    MemberTarget::new(runner(service), String::new(), "swarm-sandbox:x".into())
}

fn backend() -> JournalBackend {
    JournalBackend::new(Arc::new(InMemory::new()), "ws/")
}

async fn within<T>(work: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(60), work)
        .await
        .expect("a save hung")
}

/// The save that hung: more changed paths than fit argv.
#[tokio::test]
async fn a_save_of_two_thousand_new_files_completes_without_an_exec_stdin() {
    let (kata, service) = Kata::start().await;
    let filter = Filter::new(Exclusions::Workspace);
    let deep = kata.work().join("packages/a-long-directory-name/src");
    std::fs::create_dir_all(&deep).unwrap();
    for n in 0..2000 {
        std::fs::write(
            deep.join(format!("file-{n:04}.rs")),
            format!("// {n}\n").repeat(9),
        )
        .unwrap();
    }
    std::fs::write(
        kata.work().join("big.bin"),
        vec![7u8; 3 * ARCHIVE_BYTES as usize / 2],
    )
    .unwrap();
    let backend = backend();
    let saved = within(backend.snapshot(None, &target(&service), &filter))
        .await
        .unwrap();
    assert_eq!(saved.diff.added.len(), 2001);
    assert_eq!(kata.with_stdin.load(Ordering::SeqCst), 0);
    assert!(kata.execs.load(Ordering::SeqCst) > 4, "one unbounded pull");

    // Restoring it elsewhere needs large requests, whose stdin must work too.
    let (other, elsewhere) = Kata::start().await;
    within(backend.sync(&target(&elsewhere), Some(&saved.version), &filter))
        .await
        .unwrap();
    assert!(other.with_stdin.load(Ordering::SeqCst) > 0);
    assert_eq!(other.closed_early.load(Ordering::SeqCst), 0);
    for file in ["big.bin", "packages/a-long-directory-name/src/file-1999.rs"] {
        assert_eq!(
            std::fs::read(other.work().join(file)).unwrap(),
            std::fs::read(kata.work().join(file)).unwrap()
        );
    }
}

/// Request and reply both past Kata's limit, in one exec.
#[tokio::test]
async fn a_large_request_gets_its_whole_reply() {
    let (kata, service) = Kata::start().await;
    let paths: Vec<String> = (0..3000).map(|n| format!("some-file-{n:05}")).collect();
    for path in &paths {
        std::fs::write(kata.work().join(path), path).unwrap();
    }
    let reply = within(runner(&service).run(TargetRequest::Pull {
        root: String::new(),
        paths: paths.clone(),
    }))
    .await
    .unwrap();
    let TargetReply::Entries { entries } = reply else {
        panic!("{reply:?}")
    };
    assert_eq!(entries.len(), paths.len());
    assert_eq!(kata.with_stdin.load(Ordering::SeqCst), 1);
    assert_eq!(kata.closed_early.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_killed_helper_fails_the_save_and_the_next_one_succeeds() {
    let (kata, service) = Kata::start().await;
    let filter = Filter::new(Exclusions::Workspace);
    std::fs::write(kata.work().join("a"), "a").unwrap();
    kata.fault("die", true);
    let backend = backend();
    let failed = within(backend.snapshot(None, &target(&service), &filter))
        .await
        .unwrap_err();
    assert!(failed.to_string().contains("exited"), "{failed}");
    let saved = within(backend.snapshot(None, &target(&service), &filter))
        .await
        .unwrap();
    assert_eq!(saved.diff.added, ["a"]);
}

/// The guest ends a helper nobody waits for.
#[test]
fn a_bounded_command_is_killed_in_the_container() {
    let argv = crate::exec::bounded_argv(
        ["sleep", "60"].map(str::to_owned).to_vec(),
        Duration::from_secs(1),
    );
    let started = std::time::Instant::now();
    let status = std::process::Command::new(&argv[0])
        .args(&argv[1..])
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(124));
    assert!(started.elapsed() < Duration::from_secs(20));
}

/// A member `s1` with a prepared container in a running pod, its workspace
/// bucket, and one saved and one unsaved file.
async fn member() -> (Arc<Kata>, SandboxService, Arc<InMemory>, Store) {
    let (store, org) = member_store().await;
    let (kata, service) = Kata::start_on(store.share()).await;
    let bucket = Arc::new(InMemory::new());
    let service = service.with_workspace_bucket(bucket.clone());
    let slot = super::swarm_sandbox_vfs::tests::bind(&store, "x").await;
    sqlx::query("UPDATE swarms SET sandbox = $1")
        .bind(json!({"class": "vm", "roles": ["builder"]}))
        .execute(&mut *store.engine_conn().await.unwrap())
        .await
        .unwrap();
    let pod = pod(&store).await;
    service
        .prepare_mounts(&org, "s1", &pod, &slot, true)
        .await
        .unwrap();
    let slot = held(&store).await;
    std::fs::write(kata.work().join("saved"), "saved").unwrap();
    service
        .sync_mounts(&org, "s1", &pod, &slot, false)
        .await
        .unwrap();
    std::fs::create_dir(kata.work().join("target")).unwrap();
    std::fs::write(kata.work().join("target/built"), "built").unwrap();
    std::fs::write(kata.work().join("unsaved"), "unsaved").unwrap();
    (kata, service, bucket, store)
}

async fn pod(store: &Store) -> SandboxRow {
    let mut conn = store.engine_conn().await.unwrap();
    daimyo_store::sandboxes::get(&mut conn, "x")
        .await
        .unwrap()
        .unwrap()
}

async fn held(store: &Store) -> slots::Slot {
    let mut conn = store.engine_conn().await.unwrap();
    slots::slots(&mut conn, "x").await.unwrap().remove(0)
}

async fn sql(store: &Store, statement: &'static str) {
    sqlx::query(statement)
        .execute(&mut *store.engine_conn().await.unwrap())
        .await
        .unwrap();
}

const AGE: &str = "UPDATE swarm_sandbox_slots SET updated_at = now() - interval '3 minutes'";

/// What a restore of the member's committed workspace holds.
async fn restored(store: &Store, bucket: Arc<InMemory>) -> Vec<String> {
    let mut tx = store.org_tx(&OrgName::new("acme").unwrap()).await.unwrap();
    let rows = daimyo_store::vfs::mounts(&mut tx, "acme", "s1")
        .await
        .unwrap();
    assert!(rows[0].live_at.is_none(), "{rows:?}");
    let version = daimyo_vfs::VersionId::parse(rows[0].version.as_deref().unwrap()).unwrap();
    let (kata, service) = Kata::start().await;
    JournalBackend::new(bucket, daimyo_vfs::backends::journal::DEFAULT_PREFIX)
        .sync(
            &target(&service),
            Some(&version),
            &Filter::new(Exclusions::Workspace),
        )
        .await
        .unwrap();
    let mut files: Vec<String> = std::fs::read_dir(kata.work())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    files
}

#[tokio::test]
async fn a_workspace_that_cannot_be_saved_is_archived_and_its_container_freed() {
    let (kata, service, bucket, store) = member().await;
    kata.fault("broken", true);
    sql(&store, "UPDATE sessions SET state = 'closed'").await;
    for failures in 1..slots::SAVE_FAILURE_LIMIT {
        within(service.sweep_swarm_pods()).await.unwrap();
        let slot = held(&store).await;
        assert_eq!(slot.state, slots::SlotState::Releasing);
        assert_eq!(slot.save_failures, failures);
        assert!(slot.save_error.unwrap().contains("the helper is broken"));
        assert!(kata.work().join("unsaved").exists(), "nothing is reset");
        sql(&store, AGE).await;
    }
    within(service.sweep_swarm_pods()).await.unwrap();
    assert_eq!(held(&store).await.state, slots::SlotState::Free);
    assert_eq!(std::fs::read_dir(kata.work()).unwrap().count(), 0);

    let mut conn = store.engine_conn().await.unwrap();
    let rescue = slots::rescues(&mut conn, "acme", "sw")
        .await
        .unwrap()
        .remove(0);
    assert_eq!(rescue.session_id, "s1");
    assert!(rescue.reason.contains("the helper is broken"));
    let archive = kata.dir.path().join("rescue.tar.gz");
    let body = bucket
        .get(&rescue.object_key.as_str().into())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.len() as i64, rescue.bytes);
    std::fs::write(&archive, body).unwrap();
    let listed = std::process::Command::new("tar")
        .args(["-tzf", archive.to_str().unwrap()])
        .output()
        .unwrap();
    let listed = String::from_utf8(listed.stdout).unwrap();
    assert!(listed.contains("./unsaved") && listed.contains("./saved"));
    assert!(!listed.contains("built"), "{listed}");
    // The last good save stands.
    assert_eq!(restored(&store, bucket).await, ["saved"]);
}

/// With nowhere to keep it, the work stays where it is.
#[tokio::test]
async fn a_container_is_not_reset_while_its_archive_fails_too() {
    let (kata, service, _, store) = member().await;
    kata.fault("broken", true);
    // `tar` fails: there is no such directory any more.
    let away = kata.dir.path().join("away");
    std::fs::rename(kata.work(), &away).unwrap();
    sql(&store, "UPDATE sessions SET state = 'closed'").await;
    for _ in 0..=slots::SAVE_FAILURE_LIMIT {
        within(service.sweep_swarm_pods()).await.unwrap();
        sql(&store, AGE).await;
    }
    assert_eq!(held(&store).await.state, slots::SlotState::Releasing);
    assert!(
        slots::rescues(&mut store.engine_conn().await.unwrap(), "acme", "sw")
            .await
            .unwrap()
            .is_empty()
    );
    // Once the fault clears, the ordinary save goes through.
    std::fs::rename(&away, kata.work()).unwrap();
    kata.fault("broken", false);
    within(service.sweep_swarm_pods()).await.unwrap();
    assert_eq!(held(&store).await.state, slots::SlotState::Free);
}

/// A closed swarm used to lose its pod whether or not the save had worked.
#[tokio::test]
async fn closing_a_swarm_and_expiry_wait_for_unsaved_work() {
    let (kata, service, bucket, store) = member().await;
    kata.fault("broken", true);
    sql(&store, "UPDATE swarms SET state = 'closed'").await;
    within(service.sweep_swarm_pods()).await.unwrap();
    assert_eq!(pod(&store).await.state, SandboxState::Ready);
    sql(
        &store,
        "UPDATE sandboxes SET expires_at = now() - interval '5 minutes'",
    )
    .await;
    assert_eq!(service.reap_expired().await.unwrap(), 0);
    assert_eq!(pod(&store).await.state, SandboxState::Ready);

    kata.fault("broken", false);
    sql(&store, AGE).await;
    within(service.sweep_swarm_pods()).await.unwrap();
    assert_eq!(restored(&store, bucket).await, ["saved", "unsaved"]);
    // Now the sweep deletes it (the fake cluster refuses the delete itself).
    assert_eq!(pod(&store).await.state, SandboxState::Deleting);
}

/// The server dies while it saves; another replica finishes the release.
#[tokio::test]
async fn a_save_cut_off_by_a_restart_is_finished_by_the_next_sweep() {
    let (kata, service, bucket, store) = member().await;
    kata.fault("stall", true);
    sql(&store, "UPDATE sessions SET state = 'closed'").await;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), service.sweep_swarm_pods())
            .await
            .is_err()
    );
    assert_eq!(held(&store).await.state, slots::SlotState::Releasing);
    assert!(kata.work().join("unsaved").exists());
    kata.fault("stall", false);
    sql(&store, AGE).await;
    within(service.sweep_swarm_pods()).await.unwrap();
    assert_eq!(held(&store).await.state, slots::SlotState::Free);
    assert_eq!(restored(&store, bucket).await, ["saved", "unsaved"]);
}

/// Failed `tar` rescue under FD exhaustion (`Error 24` / `EMFILE`) quarantines
/// the slot instead of retrying forever, drains the pod cleanly for new binds,
/// and retires it once no healthy slot holds unsaved work.
#[tokio::test]
async fn emfile_save_and_tar_rescue_failure_quarantines_slot_and_stops_retry_loop() {
    let (kata, service, _, store) = member().await;
    kata.fault("emfile", true);
    kata.fault("tar-emfile", true);
    sql(&store, "UPDATE sessions SET state = 'closed'").await;

    for failures in 1..slots::SAVE_FAILURE_LIMIT {
        within(service.sweep_swarm_pods()).await.unwrap();
        let slot = held(&store).await;
        assert_eq!(slot.state, slots::SlotState::Releasing);
        assert_eq!(slot.save_failures, failures);
        assert!(!slot.is_quarantined());
        assert!(
            slot.save_error
                .as_deref()
                .is_some_and(|e| e.starts_with("emfile: ")),
            "{:?}",
            slot.save_error
        );
        sql(&store, AGE).await;
    }

    // Threshold sweep runs `tar` rescue, which also fails with Error 24, and
    // quarantines the slot so it stops looping and can retire once idle.
    within(service.sweep_swarm_pods()).await.unwrap();
    let slot = held(&store).await;
    assert_eq!(slot.state, slots::SlotState::Releasing);
    assert_eq!(slot.save_failures, slots::SAVE_FAILURE_LIMIT);
    assert_eq!(slot.reset_failures, slots::RESET_FAILURE_LIMIT);
    assert!(slot.is_quarantined());
    let save_error = slot.save_error.as_deref().unwrap();
    assert!(save_error.starts_with("emfile: "), "{save_error}");
    assert!(save_error.contains("rescue failed: "), "{save_error}");
    assert!(save_error.contains("Error 24"), "{save_error}");

    sql(&store, AGE).await;
    let mut conn = store.engine_conn().await.unwrap();
    assert!(
        slots::to_release(&mut conn, Utc::now(), 16)
            .await
            .unwrap()
            .is_empty(),
        "quarantined slot must never be selected for release again"
    );
    assert!(matches!(
        slots::bind(&mut conn, "sw", "x", "s1", "builder")
            .await
            .unwrap(),
        slots::Bind::Quarantined(_)
    ));
    assert_eq!(
        slots::bind(&mut conn, "sw", "x", "s2", "builder")
            .await
            .unwrap(),
        slots::Bind::Draining
    );
    assert_eq!(
        slots::to_retire(&mut conn, Utc::now(), 16).await.unwrap(),
        vec![("sw".to_owned(), "acme".to_owned(), "x".to_owned())]
    );

    // While a second healthy slot is still bound, the pod is NOT retired.
    sql(&store, "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, state, idle_ttl_s, max_lifetime_s, expires_at) VALUES ('s2', 'acme', 'p', 'a', 'r1', 'turn', 'user:test', 'hot', 60, 600, now() + interval '1 hour')").await;
    sql(&store, "INSERT INTO swarm_sandbox_slots (sandbox_id, slot, swarm_id, org_id, state, session_id, alias) VALUES ('x', 1, 'sw', 'acme', 'bound', 's2', 'builder')").await;
    assert!(
        slots::to_retire(&mut conn, Utc::now(), 16)
            .await
            .unwrap()
            .is_empty(),
        "healthy bound slot must block pod retirement"
    );
}

#[tokio::test]
async fn poll_live_remote_jobs_settles_missing_job_as_lost_after_grace() {
    let (_kata, service, _, store) = member().await;
    let sid_str = ulid::Ulid::generate().to_string();
    let sid = daimyo_types::ids::SessionId::new(&sid_str).unwrap();
    let mut conn = store.engine_conn().await.unwrap();
    sqlx::query(
        "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, swarm_id, swarm_alias, state, idle_ttl_s, max_lifetime_s, expires_at) \
         VALUES ($1, 'acme', 'proj', 'builder', 'r-1', 'turn', 'user:test', 'sw', 'builder-2', 'hot', 60, 600, now() + interval '1 hour')",
    )
    .bind(&sid_str)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO swarm_sandbox_slots (sandbox_id, slot, swarm_id, org_id, state, session_id, alias) \
         VALUES ('x', 1, 'sw', 'acme', 'bound', $1, 'builder-2')",
    )
    .bind(&sid_str)
    .execute(&mut *conn)
    .await
    .unwrap();
    let registered = daimyo_store::session_jobs::register_remote_command(
        &mut conn,
        &sid,
        "acme",
        "missing-job-1",
        "sleep 60",
        "",
        "tc-missing",
        "missing",
    )
    .await
    .unwrap();

    // Fresh registration must not race an in-flight start-job.
    within(service.sweep_swarm_pods()).await.unwrap();
    let still_running = daimyo_store::session_jobs::get(&mut conn, &sid, &registered.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still_running.state, daimyo_types::jobs::JobState::Running);

    // Once past OP_TIMEOUT grace, Reply::NotFound settles the row as lost so
    // the slot stops being pinned forever.
    sqlx::query("UPDATE session_jobs SET created_at = now() - interval '3 minutes' WHERE id = $1")
        .bind(&registered.id)
        .execute(&mut *conn)
        .await
        .unwrap();
    within(service.sweep_swarm_pods()).await.unwrap();
    let settled = daimyo_store::session_jobs::get(&mut conn, &sid, &registered.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(settled.state, daimyo_types::jobs::JobState::Lost);
    assert_eq!(
        settled.summary.as_deref(),
        Some("lost: remote job not found in container")
    );
}

#[tokio::test]
async fn emptied_volume_cannot_replace_saved_version_at_release() {
    let (kata, service, bucket, store) = member().await;
    kata.empty();
    sql(&store, "UPDATE sessions SET state = 'closed'").await;
    service.sweep_swarm_pods().await.unwrap();
    assert_eq!(held(&store).await.state, slots::SlotState::Free);
    assert_eq!(restored(&store, bucket).await, ["saved"]);
}

use daimyo_exec::proto::{Reply, Request as Call};
use daimyo_types::{
    ids::{AgentName, ProjectName, RevisionId},
    principal::Principal,
    swarm::SwarmIdentity,
    workload::Workload,
};

struct Workspace {
    bucket: Arc<InMemory>,
    kata: Arc<Kata>,
    service: SandboxService,
    principal: Principal,
    store: Store,
    session: String,
    swarm: String,
}

impl Workspace {
    async fn new() -> Self {
        let (store, org) = member_store().await;
        let (kata, service) = Kata::start_on(store.share()).await;
        let bucket = Arc::new(InMemory::new());
        let service = service.with_workspace_bucket(bucket.clone());
        let session = daimyo_types::ids::SessionId::generate();
        let swarm = daimyo_types::ids::SwarmId::generate();
        let mut tx = store.engine_tx().await.unwrap();
        let class = json!({"image":"registry.example/vm@sha256:0000000000000000000000000000000000000000000000000000000000000000","resources":{"cpu":"4","memory":"8Gi","workspace":"20Gi"},"defaultTtl":"1h","maxTtl":"24h","swarm":{}});
        daimyo_store::sandboxes::upsert_class(&mut tx, "acme", "vm", &class, 1, true)
            .await
            .unwrap();
        sqlx::query("UPDATE swarms SET id=$1,sandbox=$2")
            .bind(swarm.as_str())
            .bind(json!({"class":"vm","roles":["builder"]}))
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("UPDATE sessions SET id=$1,swarm_id=$2,swarm_alias='builder',project='proj',agent='builder',revision='r-1'")
            .bind(session.as_str())
            .bind(swarm.as_str())
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO sandboxes(id,org_id,class,owner_kind,owner,state,image,expires_at,labels,pod) VALUES('x','acme','vm','principal','user:test','ready','image',now()+interval '1 hour','{}','x')").execute(&mut *tx).await.unwrap();
        slots::set_pod(&mut tx, swarm.as_str(), "acme", "x", 1, 900)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let principal = Principal::Workload {
            org,
            workload: Workload::Session(session.clone()),
            trust: Default::default(),
            project: ProjectName::new("proj").unwrap(),
            agent: AgentName::new("builder").unwrap(),
            revision: RevisionId::new("r-1").unwrap(),
            act: None,
            swarm: Some(SwarmIdentity {
                id: swarm.clone(),
                alias: "builder".into(),
            }),
        };
        Self {
            bucket,
            kata,
            service,
            principal,
            store,
            session: session.to_string(),
            swarm: swarm.to_string(),
        }
    }
    async fn call(&self, req: Call) -> Reply {
        self.service
            .swarm_sandbox_call(&self.principal, req)
            .await
            .unwrap()
    }
    async fn read(&self, path: &str) -> Reply {
        self.call(Call::Read {
            path: path.into(),
            max_bytes: 65536,
        })
        .await
    }
    async fn report(&self) -> Option<(String, Option<bool>)> {
        slots::workspace_loss(
            &mut self.store.engine_conn().await.unwrap(),
            &self.swarm,
            &self.session,
        )
        .await
        .unwrap()
    }
    async fn save(&self) {
        self.service
            .swarm_sandbox_sync(&self.principal, false)
            .await
            .unwrap();
    }
    async fn seed(&self, agents: bool) {
        assert_eq!(self.read("pkg/a.txt").await, Reply::NotFound);
        let pkg = self.kata.work().join("pkg");
        std::fs::create_dir_all(&pkg).unwrap();
        std::fs::write(pkg.join("a.txt"), "saved").unwrap();
        if agents {
            std::fs::write(pkg.join("AGENTS.md"), "saved").unwrap();
        }
        self.save().await;
        std::fs::write(pkg.join("b.txt"), "not saved").unwrap();
        assert_eq!(self.read("pkg/a.txt").await, saved());
    }
    async fn delivered(&self, path: &str) {
        let reply = self.read(path).await;
        assert!(
            matches!(&reply,Reply::Failed{message} if message.contains("restored the last saved files")),
            "{reply:?}"
        );
        assert_eq!(self.report().await, None);
        assert_eq!(self.read("pkg/a.txt").await, saved());
        assert_eq!(self.read("pkg/b.txt").await, Reply::NotFound);
    }
}
fn saved() -> Reply {
    Reply::Content {
        content: b"saved".to_vec(),
    }
}

#[tokio::test]
async fn instruction_reads_restore_but_never_consume_a_loss() {
    for agents in [false, true] {
        let w = Workspace::new().await;
        w.seed(agents).await;
        w.kata.empty();
        for _ in 0..2 {
            assert_eq!(
                w.read("pkg/AGENTS.md").await,
                if agents { saved() } else { Reply::NotFound }
            );
            assert!(w.report().await.is_some());
        }
        w.delivered("pkg/AGENTS.md.bak").await;
        w.save().await;
        w.kata.empty();
        w.delivered("pkg/a.txt").await;
    }
}

impl Workspace {
    async fn failed(&self, req: Call, part: &str) {
        let reply = self.call(req).await;
        assert!(
            matches!(&reply, Reply::Failed { message } if message.contains(part)),
            "{reply:?}"
        );
    }
    async fn slot(&self) -> slots::Slot {
        let mut conn = self.store.engine_conn().await.unwrap();
        slots::held_by(&mut conn, &self.swarm, &self.session)
            .await
            .unwrap()
            .unwrap()
    }
    async fn committed(&self) -> Option<String> {
        sqlx::query_scalar("SELECT version FROM vfs_mounts WHERE session_id=$1 AND path='/work'")
            .bind(&self.session)
            .fetch_one(&mut *self.store.engine_conn().await.unwrap())
            .await
            .unwrap()
    }
    async fn exec(&self, sql: &str) {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(&self.session)
            .execute(&mut *self.store.engine_conn().await.unwrap())
            .await
            .unwrap();
    }
}
fn read_request(path: &str) -> Call {
    Call::Read {
        path: path.into(),
        max_bytes: 65536,
    }
}

#[tokio::test]
async fn hidden_calls_and_syncs_leave_the_report_open() {
    let w = Workspace::new().await;
    w.seed(false).await;
    let hidden = [
        Some(Call::ReadJob {
            id: "j1".into(),
            cursor: 0,
            wait_ms: 0,
            max_bytes: 1024,
        }),
        Some(Call::StopJob { id: "j1".into() }),
        None,
    ];
    for call in hidden {
        w.kata.empty();
        match call {
            Some(call) => drop(w.call(call).await),
            None => w.save().await,
        }
        assert!(w.report().await.is_some());
        w.delivered("pkg/a.txt").await;
    }
}

#[tokio::test]
async fn a_loss_without_a_saved_version_says_so() {
    let w = Workspace::new().await;
    assert_eq!(w.read("a").await, Reply::NotFound);
    std::fs::write(w.kata.work().join("a"), "never saved").unwrap();
    w.kata.empty();
    w.failed(read_request("a"), "No saved version exists.")
        .await;
    assert_eq!(w.read("a").await, Reply::NotFound);
    assert_eq!(w.report().await, None);
}

#[tokio::test]
async fn a_failed_or_interrupted_restore_keeps_the_report_and_the_saved_version() {
    use futures::TryStreamExt;
    use object_store::{ObjectStore, ObjectStoreExt};
    let w = Workspace::new().await;
    w.seed(false).await;
    let version = w.committed().await;
    let mut objects = Vec::new();
    for meta in w.bucket.list(None).try_collect::<Vec<_>>().await.unwrap() {
        let body = w.bucket.get(&meta.location).await.unwrap();
        objects.push((meta.location.clone(), body.bytes().await.unwrap()));
        w.bucket.delete(&meta.location).await.unwrap();
    }
    w.kata.empty();
    for _ in 0..2 {
        w.failed(read_request("pkg/a.txt"), "The restore failed: ")
            .await;
        assert!(w.report().await.is_some());
        assert!(
            w.service
                .swarm_sandbox_sync(&w.principal, false)
                .await
                .is_err()
        );
        assert_eq!(w.committed().await, version);
    }
    for (path, bytes) in objects {
        w.bucket.put(&path, bytes.into()).await.unwrap();
    }
    std::fs::write(w.kata.dir.path().join("lose-restore"), "").unwrap();
    w.failed(read_request("pkg/a.txt"), "The restore failed: ")
        .await;
    assert_eq!(w.committed().await, version);
    w.delivered("pkg/a.txt").await;
}

#[tokio::test]
async fn a_save_that_predates_a_loss_cannot_commit() {
    let w = Workspace::new().await;
    w.seed(false).await;
    let version = w.committed().await;
    let before = w.slot().await;
    let mut conn = w.store.engine_conn().await.unwrap();
    let pod = daimyo_store::sandboxes::get(&mut conn, "x")
        .await
        .unwrap()
        .unwrap();
    drop(conn);
    w.kata.empty();
    w.delivered("pkg/a.txt").await;
    std::fs::write(w.kata.work().join("pkg/a.txt"), "stale").unwrap();
    let org = OrgName::new("acme").unwrap();
    let stale = w
        .service
        .sync_mounts(&org, &w.session, &pod, &before, false)
        .await;
    assert!(stale.is_err(), "{stale:?}");
    assert_eq!(w.committed().await, version);
}

#[tokio::test]
async fn a_loss_found_at_release_reaches_the_member_and_nobody_else() {
    for clear in [false, true] {
        let w = Workspace::new().await;
        w.seed(false).await;
        let version = w.committed().await;
        w.kata.empty();
        w.exec("UPDATE sessions SET state='closed' WHERE id=$1")
            .await;
        w.service.sweep_swarm_pods().await.unwrap();
        let mut conn = w.store.engine_conn().await.unwrap();
        let slot = &slots::slots(&mut conn, "x").await.unwrap()[0];
        assert_eq!(slot.state, slots::SlotState::Free);
        assert_eq!(slot.save_failures, 0);
        assert_eq!(w.committed().await, version);
        assert!(w.report().await.is_some());
        // Another member takes the old slot and hears nothing.
        let other = daimyo_types::ids::SessionId::generate();
        sqlx::query("INSERT INTO sessions SELECT (jsonb_populate_record(s, jsonb_build_object('id',$1::text,'swarm_alias','builder-2','state','hot'))).* FROM sessions s WHERE id=$2")
            .bind(other.as_str())
            .bind(&w.session)
            .execute(&mut *conn)
            .await
            .unwrap();
        drop(conn);
        let mut principal = w.principal.clone();
        if let Principal::Workload {
            workload, swarm, ..
        } = &mut principal
        {
            *workload = Workload::Session(other.clone());
            swarm.as_mut().unwrap().alias = "builder-2".into();
        }
        let reply = w
            .service
            .swarm_sandbox_call(&principal, read_request("pkg/a.txt"))
            .await
            .unwrap();
        assert_eq!(reply, Reply::NotFound);
        let mut conn = w.store.engine_conn().await.unwrap();
        sqlx::query("UPDATE sessions SET state='closed' WHERE id=$1")
            .bind(other.as_str())
            .execute(&mut *conn)
            .await
            .unwrap();
        drop(conn);
        w.service.sweep_swarm_pods().await.unwrap();
        if clear {
            let mut conn = w.store.engine_conn().await.unwrap();
            assert!(slots::clear_pod(&mut conn, &w.swarm, "x").await.unwrap());
            slots::set_pod(&mut conn, &w.swarm, "acme", "x", 1, 900)
                .await
                .unwrap();
        }
        w.exec("UPDATE sessions SET state='hot' WHERE id=$1").await;
        w.delivered("pkg/a.txt").await;
    }
}

#[tokio::test]
async fn unmarked_slots_and_old_binaries_report_nothing_and_save() {
    let w = Workspace::new().await;
    std::fs::write(w.kata.dir.path().join("old-binary"), "").unwrap();
    w.seed(false).await;
    assert_eq!(w.slot().await.marker_binding, None);
    assert!(w.committed().await.is_some());
    w.kata.empty();
    assert_eq!(w.read("pkg/a.txt").await, Reply::NotFound);
    assert_eq!(w.report().await, None);
}

impl Workspace {
    /// Releases the closed member's slot, then lets the member come back.
    async fn release_and_return(&self) {
        self.exec("UPDATE sessions SET state='closed' WHERE id=$1")
            .await;
        self.service.sweep_swarm_pods().await.unwrap();
        let slot = held(&self.store).await;
        assert_eq!(slot.state, slots::SlotState::Free);
        assert_eq!(slot.save_failures, 0);
        self.exec("UPDATE sessions SET state='hot' WHERE id=$1")
            .await;
    }
}

/// The control for `emptied_volume_cannot_replace_saved_version_at_release` and
/// `a_loss_found_at_release_reaches_the_member_and_nobody_else`: the same steps
/// on a slot without a marker. Nothing checks that slot, so the save of the
/// emptied volume replaces the version and the saved file is gone.
#[tokio::test]
async fn control_without_a_marker_a_save_after_emptying_loses_the_saved_file() {
    for release in [false, true] {
        let w = Workspace::new().await;
        std::fs::write(w.kata.dir.path().join("old-binary"), "").unwrap();
        w.seed(false).await;
        assert_eq!(w.slot().await.marker_binding, None);
        let before = w.committed().await;
        assert!(before.is_some());
        w.kata.empty();
        if release {
            w.release_and_return().await;
        } else {
            w.save().await;
        }
        let after = w.committed().await;
        assert!(after.is_some());
        assert_ne!(after, before, "release: {release}");
        assert_eq!(w.report().await, None, "release: {release}");
        if !release {
            w.release_and_return().await;
            assert_eq!(w.committed().await, after);
        }
        // The new binding restores the committed version into a reset folder.
        assert_eq!(w.read("pkg/a.txt").await, Reply::NotFound);
        assert_eq!(w.read("pkg/b.txt").await, Reply::NotFound);
        assert_eq!(w.report().await, None, "release: {release}");
        // That restore does bring back what a version holds.
        let pkg = w.kata.work().join("pkg");
        std::fs::create_dir_all(&pkg).unwrap();
        std::fs::write(pkg.join("a.txt"), "saved").unwrap();
        w.release_and_return().await;
        w.kata.empty();
        assert_eq!(w.read("pkg/a.txt").await, saved());
    }
}

#[tokio::test]
async fn a_job_poll_finds_the_loss_and_settles_the_job_as_lost() {
    let w = Workspace::new().await;
    w.seed(false).await;
    let session = daimyo_types::ids::SessionId::new(&w.session).unwrap();
    let mut conn = w.store.engine_conn().await.unwrap();
    daimyo_store::session_jobs::register_remote_command(
        &mut conn, &session, "acme", "j9", "sleep 60", ".", "call-1", "sleep",
    )
    .await
    .unwrap();
    drop(conn);
    // A container restart keeps the volume, marker included.
    assert_eq!(w.read("pkg/a.txt").await, saved());
    assert_eq!(w.report().await, None);

    w.kata.empty();
    w.service.sweep_swarm_pods().await.unwrap();
    let mut conn = w.store.engine_conn().await.unwrap();
    assert!(
        !daimyo_store::session_jobs::has_live_remote_commands(&mut conn, &w.session)
            .await
            .unwrap()
    );
    let state: String =
        sqlx::query_scalar("SELECT state FROM session_jobs WHERE session_id=$1 AND native_id='j9'")
            .bind(&w.session)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(state, "lost");
    drop(conn);
    assert!(w.report().await.is_some());
    w.delivered("pkg/a.txt").await;
}

#[tokio::test]
async fn a_read_whose_stream_breaks_can_be_repeated_from_the_same_cursor() {
    let w = Workspace::new().await;
    w.seed(false).await;
    let job = w.kata.dir.path().join("volume/jobs/j1");
    std::fs::create_dir_all(&job).unwrap();
    std::fs::write(job.join("output.log"), "one two").unwrap();
    std::fs::write(
        job.join("status.json"),
        json!({"id": "j1", "state": "running", "startedAtMs": 1, "execMs": 0}).to_string(),
    )
    .unwrap();
    let read = Call::ReadJob {
        id: "j1".into(),
        cursor: 4,
        wait_ms: 0,
        max_bytes: 1024,
    };
    std::fs::write(w.kata.dir.path().join("cut-read"), "").unwrap();
    let problem = within(w.service.swarm_sandbox_call(&w.principal, read.clone()))
        .await
        .unwrap_err();
    assert_eq!(problem.status(), 503, "{problem:?}");
    assert!(problem.extra.contains_key("retry_after"), "{problem:?}");
    let reply = within(w.call(read)).await;
    assert!(
        matches!(&reply, Reply::JobChunk { bytes, next_cursor: 7, .. } if bytes == b"two"),
        "{reply:?}"
    );
}

/// The reset deletes the marker itself. After a completed save, that is not a
/// loss, however the reset ends.
#[tokio::test]
async fn an_interrupted_reset_after_the_save_reports_no_loss() {
    for fault in ["reset-fail", "reset-stall"] {
        let w = Workspace::new().await;
        w.seed(false).await;
        let before = w.committed().await;
        w.exec("UPDATE sessions SET state='closed' WHERE id=$1")
            .await;
        w.kata.fault(fault, true);
        // The stall stands for a server that stops in the middle of the reset.
        let sweep =
            tokio::time::timeout(Duration::from_secs(5), w.service.sweep_swarm_pods()).await;
        assert_eq!(sweep.is_err(), fault == "reset-stall", "{fault}");
        assert!(!w.kata.dir.path().join("volume/.daimyo-slot").exists());
        assert_eq!(w.report().await, None, "{fault}");
        // The release saved the file that `seed` left unsaved.
        let version = w.committed().await;
        assert_ne!(version, before, "{fault}");
        w.kata.fault(fault, false);
        sql(&w.store, AGE).await;
        within(w.service.sweep_swarm_pods()).await.unwrap();
        assert_eq!(
            held(&w.store).await.state,
            slots::SlotState::Free,
            "{fault}"
        );
        assert_eq!(w.committed().await, version, "{fault}");
        assert_eq!(w.report().await, None, "{fault}");
        w.exec("UPDATE sessions SET state='hot' WHERE id=$1").await;
        let unsaved = Reply::Content {
            content: b"not saved".to_vec(),
        };
        assert_eq!(w.read("pkg/b.txt").await, unsaved, "{fault}");
    }
}

/// Most commands change nothing. Their save takes one round trip to the pod
/// and commits nothing; a change right after it is still saved.
#[tokio::test]
async fn a_save_after_no_change_is_one_exec_and_the_next_change_is_saved() {
    let w = Workspace::new().await;
    w.seed(false).await;
    w.save().await;
    let version = w.committed().await;
    let execs = w.kata.execs.load(Ordering::SeqCst);
    w.save().await;
    assert_eq!(w.kata.execs.load(Ordering::SeqCst) - execs, 1);
    assert_eq!(w.committed().await, version);

    // The next command's file is on disk, and the pod is lost after its save.
    std::fs::write(w.kata.work().join("pkg/a.txt"), "after").unwrap();
    w.save().await;
    assert_ne!(w.committed().await, version);
    w.kata.empty();
    w.failed(read_request("pkg/a.txt"), "restored the last saved files")
        .await;
    assert_eq!(
        w.read("pkg/a.txt").await,
        Reply::Content {
            content: b"after".to_vec()
        }
    );
}
