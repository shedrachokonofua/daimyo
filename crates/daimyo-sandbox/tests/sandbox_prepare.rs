//! Real-Postgres integration tests for `sandbox-prepare-v1` against a single
//! fake Kubernetes API + `pods/exec` WebSocket server running real `git` and
//! `bash` in per-slot temporary directories.
//!
//! Needs `DAIMYO_TEST_DATABASE_URL`, like `workspace_queue.rs`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{TimeDelta, Utc};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{
    Request as WsRequest, Response as WsResponse,
};

use daimyo_exec::WORK_DIR;
use daimyo_sandbox::{
    ExecEnv, ExecEnvContext, PREPARE_OUTPUT_TAIL_BYTES, PrepareFailureKind, PrepareRequest,
    SandboxConfig, SandboxService, StaticPolicies, SwarmSandboxRequest,
};
use daimyo_store::Store;
use daimyo_store::sandboxes::{self, OwnerKind, SandboxState};
use daimyo_store::swarm_sandbox_slots as slots;
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, SessionId, SwarmId};
use daimyo_types::principal::Principal;
use daimyo_types::swarm::SwarmIdentity;
use daimyo_types::workload::Workload;

const ORG: &str = "seven30";
const PODS: &str = "/api/v1/namespaces/seven30-tasks/pods";
const CLASS_IMAGE: &str =
    "registry.example/vm@sha256:0000000000000000000000000000000000000000000000000000000000000000";
const EXEC_BIN: &str = "/opt/daimyo/bin/daimyo-exec";

/// Stand-in for `daimyo-exec` implementing `start-job`, `read-job`, and `reset`
/// over real `bash -c` inside per-slot temp directories.
const FAKE_EXEC_PY: &str = r#"
import base64, json, os, shutil, signal, subprocess, sys

slot_work = os.environ["FAKE_SLOT_WORK"]
os.makedirs(slot_work, exist_ok=True)
jobs_dir = slot_work + ".jobs"
os.makedirs(jobs_dir, exist_ok=True)

def find_arg(flag, default=None):
    for i, a in enumerate(sys.argv):
        if a == flag and i + 1 < len(sys.argv):
            return sys.argv[i + 1]
    return default

marker_path = slot_work + ".slot-marker"
args = sys.argv[1:]
sub = args[0] if args else ""
if sub == "mark-slot":
    with open(marker_path, "w") as f:
        f.write(args[2])
    sys.exit(0)
if sub == "check-slot":
    expected = args[2]
    try:
        with open(marker_path, "r") as f:
            actual = f.read()
    except FileNotFoundError:
        sys.exit(196)
    if actual != expected:
        sys.exit(196)
    args = args[3:]
    if not args:
        sys.stdout.write("present\n")
        sys.exit(0)
    sub = args[0]

if sub == "reset":
    if os.path.isdir(slot_work):
        shutil.rmtree(slot_work)
    os.makedirs(slot_work, exist_ok=True)
    if os.path.exists(marker_path):
        os.remove(marker_path)
    sys.exit(0)

if sub == "start-job":
    raw = sys.stdin.buffer.read().decode("utf-8")
    req = json.loads(raw)
    jid = req["id"]
    cwd = (req.get("cwd") or slot_work).replace(os.environ["ORIG_WORK_DIR"], slot_work)
    os.makedirs(cwd, exist_ok=True)
    env = os.environ.copy()
    orig = env.pop("ORIG_WORK_DIR", "")
    env.pop("FAKE_SLOT_WORK", None)
    if "FAKE_GIT_URL" in env:
        env["DAIMYO_GIT_URL"] = env.pop("FAKE_GIT_URL")
    for k, v in req.get("env", []):
        env[k] = v
    cmd = req["command"].replace(orig, slot_work)
    timeout_s = max(0.1, float(req.get("timeoutMs", 30000)) / 1000.0)
    out_path = os.path.join(jobs_dir, jid + ".out")
    meta_path = os.path.join(jobs_dir, jid + ".meta")
    with open(out_path, "wb") as f:
        try:
            proc = subprocess.Popen(
                ["bash", "-c", cmd],
                cwd=cwd,
                env=env,
                stdout=f,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            rc = proc.wait(timeout=timeout_s)
            meta = {"outcome": {"kind": "exited", "value": rc}}
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
            meta = {"outcome": {"kind": "timedOut"}}
    with open(meta_path, "w") as f:
        json.dump(meta, f)
    sys.stdout.write(json.dumps({"result": "jobStarted", "id": jid, "state": "finished"}) + "\n")
    sys.exit(0)

if sub == "read-job":
    jid = find_arg("--id")
    cursor = int(find_arg("--cursor", "0"))
    max_bytes = int(find_arg("--max-bytes", "1048576"))
    out_path = os.path.join(jobs_dir, jid + ".out")
    meta_path = os.path.join(jobs_dir, jid + ".meta")
    if not os.path.exists(meta_path):
        sys.stdout.write(json.dumps({"result": "notFound"}) + "\n")
        sys.exit(0)
    data = open(out_path, "rb").read()
    orig = os.environ["ORIG_WORK_DIR"].encode("utf-8")
    data = data.replace(slot_work.encode("utf-8"), orig)
    chunk = data[cursor:cursor + max_bytes]
    next_cursor = cursor + len(chunk)
    meta = json.load(open(meta_path))
    state = "finished" if next_cursor >= len(data) else "running"
    reply = {
        "result": "jobChunk",
        "id": jid,
        "bytes": base64.b64encode(chunk).decode("ascii"),
        "nextCursor": next_cursor,
        "state": state,
        "outcome": meta["outcome"] if state == "finished" else None,
        "execMs": 1,
        "droppedBytes": 0,
    }
    sys.stdout.write(json.dumps(reply) + "\n")
    sys.exit(0)

sys.stdout.write(json.dumps({"result": "failed", "message": "unsupported subcommand " + sub}) + "\n")
"#;

struct StaticGitEnv {
    git_url: String,
}

#[async_trait]
impl ExecEnv for StaticGitEnv {
    async fn env(&self, _ctx: ExecEnvContext<'_>) -> daimyo_sandbox::Result<Vec<(String, String)>> {
        Ok(vec![("DAIMYO_GIT_URL".to_owned(), self.git_url.clone())])
    }
}

struct FakeCluster {
    dir: tempfile::TempDir,
    room: bool,
    pods: Vec<String>,
    pod_uids: BTreeMap<String, String>,
    create_count: usize,
}

impl FakeCluster {
    fn new(room: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("fake_exec.py"), FAKE_EXEC_PY).unwrap();
        Self {
            dir,
            room,
            pods: Vec::new(),
            pod_uids: BTreeMap::new(),
            create_count: 0,
        }
    }

    fn slot_work(&self, slot: &str) -> PathBuf {
        self.dir.path().join(format!("slot-{slot}"))
    }

    fn pod_json(&self, name: &str) -> Value {
        let uid = self
            .pod_uids
            .get(name)
            .cloned()
            .unwrap_or_else(|| format!("uid-{name}"));
        let status = if self.room {
            json!({"phase": "Running"})
        } else {
            json!({
                "phase": "Pending",
                "conditions": [{
                    "type": "PodScheduled",
                    "status": "False",
                    "reason": "Unschedulable",
                    "message": "0/3 nodes available"
                }]
            })
        };
        json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "status": status,
            "metadata": {
                "name": name,
                "namespace": "seven30-tasks",
                "resourceVersion": "1",
                "uid": uid,
            }
        })
    }

    fn handle_http(&mut self, method: &str, target: &str, body: &[u8]) -> (u16, String) {
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let name = path.strip_prefix(&format!("{PODS}/")).map(str::to_owned);
        match (method, name) {
            ("POST", None) if path == PODS => {
                let parsed: Value = serde_json::from_slice(body).unwrap();
                let name = parsed["metadata"]["name"].as_str().unwrap().to_owned();
                if self.pods.contains(&name) {
                    return status_body(409, "already exists");
                }
                self.create_count += 1;
                self.pods.push(name.clone());
                self.pod_uids
                    .entry(name.clone())
                    .or_insert_with(|| format!("uid-{name}"));
                (201, self.pod_json(&name).to_string())
            }
            ("DELETE", Some(name)) => {
                self.pods.retain(|p| p != &name);
                (200, self.pod_json(&name).to_string())
            }
            ("GET", Some(name)) if self.pods.contains(&name) => {
                (200, self.pod_json(&name).to_string())
            }
            ("GET", None) if path == PODS => {
                let items: Vec<Value> = self
                    .pods
                    .iter()
                    .filter(|p| query.contains(p.as_str()))
                    .map(|p| self.pod_json(p))
                    .collect();
                if !query.contains("watch=") {
                    return (
                        200,
                        json!({
                            "apiVersion": "v1",
                            "kind": "PodList",
                            "metadata": {"resourceVersion": "1"},
                            "items": items
                        })
                        .to_string(),
                    );
                }
                let events: String = items
                    .iter()
                    .map(|p| format!("{}\n", json!({"type": "MODIFIED", "object": p})))
                    .collect();
                (200, events)
            }
            _ => status_body(404, "not found"),
        }
    }
}

fn status_body(code: u16, message: &str) -> (u16, String) {
    (
        code,
        json!({
            "apiVersion": "v1",
            "kind": "Status",
            "status": "Failure",
            "message": message,
            "reason": "",
            "code": code,
        })
        .to_string(),
    )
}

async fn start_kube_server(cluster: Arc<Mutex<FakeCluster>>, git_url: String) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let cluster = cluster.clone();
            let git_url = git_url.clone();
            tokio::spawn(async move {
                serve_conn(stream, cluster, git_url).await;
            });
        }
    });
    format!("http://{addr}")
}

async fn serve_conn(stream: TcpStream, cluster: Arc<Mutex<FakeCluster>>, git_url: String) {
    // Checkout scripts ride in the exec query string, so HTTP headers can start past 4 KiB.
    const MAX_HEADER_PEEK: usize = 256 * 1024;
    let mut peek_buf = vec![0u8; MAX_HEADER_PEEK];
    let mut peeked = 0usize;
    let mut idle = 0u8;
    let header_end = loop {
        let Ok(n) = stream.peek(&mut peek_buf).await else {
            return;
        };
        if n == 0 {
            return;
        }
        if let Some(pos) = peek_buf[..n].windows(4).position(|w| w == b"\r\n\r\n") {
            break Some(pos);
        }
        if n >= MAX_HEADER_PEEK {
            break None;
        }
        if n == peeked {
            idle += 1;
            if idle > 40 {
                break None;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        } else {
            peeked = n;
            idle = 0;
        }
    };
    let is_ws = header_end.is_some_and(|end| {
        let headers = String::from_utf8_lossy(&peek_buf[..end]);
        headers.split("\r\n").skip(1).any(|line| {
            line.split_once(':').is_some_and(|(name, value)| {
                name.trim().eq_ignore_ascii_case("upgrade")
                    && value.trim().eq_ignore_ascii_case("websocket")
            })
        })
    });
    if is_ws {
        serve_ws_exec(stream, cluster, git_url).await;
        return;
    }
    let mut reader = BufReader::new(stream);
    let mut req_line = String::new();
    if reader.read_line(&mut req_line).await.unwrap_or(0) == 0 {
        return;
    }
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_owned();
    let target = parts.next().unwrap_or("/").to_owned();
    let mut content_length = 0usize;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
            return;
        }
        if line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-length")
        {
            content_length = v.trim().parse().unwrap_or(0);
        }
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 && reader.read_exact(&mut body).await.is_err() {
        return;
    }
    let (code, resp_body) = cluster.lock().unwrap().handle_http(&method, &target, &body);
    let reason = match code {
        200 => "OK",
        201 => "Created",
        409 => "Conflict",
        _ => "Not Found",
    };
    let mut stream = reader.into_inner();
    let response = format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        resp_body.len(),
        resp_body
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.flush().await;
}

#[allow(clippy::result_large_err)]
async fn serve_ws_exec(stream: TcpStream, cluster: Arc<Mutex<FakeCluster>>, git_url: String) {
    let mut uri = String::new();
    let Ok(socket) =
        tokio_tungstenite::accept_hdr_async(stream, |req: &WsRequest, mut res: WsResponse| {
            uri = format!("http://pod{}", req.uri());
            res.headers_mut().insert(
                "Sec-WebSocket-Protocol",
                "v5.channel.k8s.io".parse().unwrap(),
            );
            Ok(res)
        })
        .await
    else {
        return;
    };
    let parsed = url::Url::parse(&uri).unwrap();
    let mut slot = "0".to_owned();
    let mut argv = Vec::new();
    let mut has_stdin = false;
    let script = cluster
        .lock()
        .unwrap()
        .dir
        .path()
        .join("fake_exec.py")
        .display()
        .to_string();
    let helper = format!("python3' '{script}");
    for (k, v) in parsed.query_pairs() {
        match &*k {
            "container" => {
                if let Some(n) = v.strip_prefix("slot-") {
                    slot = n.to_owned();
                }
            }
            "command" => argv.push(v.into_owned()),
            "stdin" => has_stdin = v == "true",
            _ => {}
        }
    }
    let slot_work = cluster.lock().unwrap().slot_work(&slot);
    let mapped: Vec<String> = if argv.first().map(String::as_str) == Some(EXEC_BIN) {
        std::iter::once("python3".to_owned())
            .chain(std::iter::once(script))
            .chain(
                argv.into_iter()
                    .skip(1)
                    .map(|value| value.replace(WORK_DIR, &slot_work.display().to_string())),
            )
            .collect()
    } else {
        argv.into_iter()
            .map(|value| {
                value
                    .replace(EXEC_BIN, &helper)
                    .replace(WORK_DIR, &slot_work.display().to_string())
            })
            .collect()
    };
    let mut child = tokio::process::Command::new(&mapped[0])
        .args(&mapped[1..])
        .env("FAKE_SLOT_WORK", &slot_work)
        .env("ORIG_WORK_DIR", WORK_DIR)
        .env("FAKE_GIT_URL", &git_url)
        .stdin(if has_stdin {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let (mut to_client, mut from_client) = socket.split();
    for ch in 0..4u8 {
        let _ = to_client.send(Message::binary(vec![ch])).await;
    }
    let mut child_in = child.stdin.take();
    let input_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = from_client.next().await {
            match msg.into_data().as_ref() {
                [0, data @ ..] => {
                    if let Some(stdin) = &mut child_in {
                        let _ = stdin.write_all(data).await;
                    }
                }
                [255, 0] => {
                    drop(child_in.take());
                }
                _ => {}
            }
        }
    });
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let mut buf = vec![0u8; 8192];
    loop {
        let n = stdout.read(&mut buf).await.unwrap();
        if n == 0 {
            break;
        }
        let mut frame = vec![1];
        frame.extend_from_slice(&buf[..n]);
        if to_client.send(Message::binary(frame)).await.is_err() {
            break;
        }
    }
    let mut err_buf = vec![2];
    let _ = stderr.read_to_end(&mut err_buf).await;
    if err_buf.len() > 1 {
        let _ = to_client.send(Message::binary(err_buf)).await;
    }
    let code = child.wait().await.unwrap().code().unwrap_or(1);
    let reply = if code == 0 {
        json!({"status": "Success"})
    } else {
        json!({
            "status": "Failure",
            "reason": "NonZeroExitCode",
            "details": {"causes": [{"reason": "ExitCode", "message": code.to_string()}]}
        })
    };
    let mut frame = vec![3];
    frame.extend_from_slice(reply.to_string().as_bytes());
    let _ = to_client.send(Message::binary(frame)).await;
    let _ = to_client.close().await;
    input_task.abort();
}

/// Starts a bare git repository at `<dir>/org/app.git` and returns `(git_url, commit_a, commit_b)`.
fn init_bare_repo(root: &Path) -> (String, String, String) {
    let bare = root.join("org").join("app.git");
    std::fs::create_dir_all(&bare).unwrap();
    let run = |cwd: &Path, args: &[&str]| -> String {
        let out = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };
    run(&bare, &["init", "--bare"]);
    let seed = root.join("seed");
    std::fs::create_dir_all(&seed).unwrap();
    run(&seed, &["init"]);
    std::fs::write(seed.join("README.md"), "v1\n").unwrap();
    run(&seed, &["add", "."]);
    run(&seed, &["commit", "-m", "v1"]);
    let commit_a = run(&seed, &["rev-parse", "HEAD"]);
    std::fs::write(seed.join("README.md"), "v2\n").unwrap();
    run(&seed, &["add", "."]);
    run(&seed, &["commit", "-m", "v2"]);
    let commit_b = run(&seed, &["rev-parse", "HEAD"]);
    run(
        &seed,
        &["remote", "add", "origin", &bare.display().to_string()],
    );
    run(&seed, &["push", "origin", "HEAD:refs/heads/main"]);
    (format!("file://{}", root.display()), commit_a, commit_b)
}

fn session_id_of(principal: &Principal) -> String {
    match principal.workload() {
        Some(Workload::Session(id)) => id.as_str().to_owned(),
        other => panic!("expected session workload, got {other:?}"),
    }
}

struct TestEnv {
    store: Store,
    cluster: Arc<Mutex<FakeCluster>>,
    service: SandboxService,
    _git_dir: tempfile::TempDir,
    commit_a: String,
    commit_b: String,
    swarm_id: String,
}

impl TestEnv {
    async fn new(room: bool, idle_ttl: &str) -> Self {
        let base = std::env::var("DAIMYO_TEST_DATABASE_URL")
            .expect("DAIMYO_TEST_DATABASE_URL must point to Postgres");
        let owner = daimyo_store::create_test_database(&base).await.unwrap();
        Store::migrate(&owner).await.unwrap();
        let mut api = url::Url::parse(&owner).unwrap();
        api.set_username("daimyo_api").unwrap();
        let store = Store::connect(api.as_str(), &owner).await.unwrap();

        let git_dir = tempfile::tempdir().unwrap();
        let (git_url, commit_a, commit_b) = init_bare_repo(git_dir.path());
        let cluster = Arc::new(Mutex::new(FakeCluster::new(room)));
        let kube_url = start_kube_server(cluster.clone(), git_url.clone()).await;

        let mut tx = store.engine_tx().await.unwrap();
        daimyo_store::orgs::upsert(&mut tx, ORG, &json!({"quotas": {}}), 1)
            .await
            .unwrap();
        let class = json!({
            "image": CLASS_IMAGE,
            "resources": {"cpu": "4", "memory": "8Gi", "workspace": "20Gi"},
            "defaultTtl": "1h", "maxTtl": "24h",
            "swarm": {"idleTtl": idle_ttl}
        });
        sandboxes::upsert_class(&mut tx, ORG, "vm", &class, 1, true)
            .await
            .unwrap();
        let swarm_id = SwarmId::generate().to_string();
        sqlx::query(
            "INSERT INTO swarms (id, org_id, project, state, owner, ttl_s, expires_at, roles, sandbox, sandbox_principal) \
             VALUES ($1, $2, 'app', 'open', 'user:alice', 3600, now() + interval '1 hour', \
                     '{\"builder\":{\"max\":2}}'::jsonb, \
                     '{\"class\":\"vm\",\"roles\":[\"builder\"]}'::jsonb, \
                     $3::jsonb)",
        )
        .bind(&swarm_id)
        .bind(ORG)
        .bind(json!({"User": {"org": ORG, "id": "alice", "groups": []}}))
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();

        let policies = StaticPolicies::empty().with(
            ORG,
            "create",
            r#"permit (principal, action == Action::"sandbox::create", resource is SandboxClass);"#,
        );
        let kube = kube::Client::try_from(kube::Config::new(kube_url.parse().unwrap())).unwrap();
        let service = SandboxService::with_policies(
            kube,
            store.share(),
            SandboxConfig::default(),
            Arc::new(policies),
        )
        .with_member_exec_env(Arc::new(StaticGitEnv { git_url }));

        Self {
            store,
            cluster,
            service,
            _git_dir: git_dir,
            commit_a,
            commit_b,
            swarm_id,
        }
    }

    async fn add_member(&self, alias: &str) -> Principal {
        let session_id = SessionId::generate();
        let mut tx = self.store.engine_tx().await.unwrap();
        sqlx::query(
            "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, state, owner, idle_ttl_s, max_lifetime_s, expires_at, swarm_id, swarm_alias) \
             VALUES ($1, $2, 'app', 'dev', 'r-1', 'chat', 'hot', 'user:alice', 60, 3600, now() + interval '1 hour', $3, $4)",
        )
        .bind(session_id.as_str())
        .bind(ORG)
        .bind(&self.swarm_id)
        .bind(alias)
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        Principal::Workload {
            trust: daimyo_types::crd::AgentTrust::Private,
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new("app").unwrap(),
            agent: AgentName::new("dev").unwrap(),
            workload: Workload::Session(session_id),
            revision: RevisionId::new("r-1").unwrap(),
            act: None,
            swarm: Some(SwarmIdentity {
                id: SwarmId::new(&self.swarm_id).unwrap(),
                alias: alias.to_owned(),
            }),
        }
    }
}

#[tokio::test]
async fn ready_result_records_pod_uid_head_and_commands() {
    let env = TestEnv::new(true, "15m").await;
    let member = env.add_member("builder-1").await;
    let res = env
        .service
        .swarm_sandbox_prepare(
            &member,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "app".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_a.clone(),
                commands: vec!["test -f README.md".to_owned()],
            },
        )
        .await;
    assert!(res.ok, "{res:?}");
    assert!(res.failure.is_none());
    assert_eq!(res.head.as_deref(), Some(env.commit_a.as_str()));
    assert_eq!(res.working_directory.as_deref(), Some(WORK_DIR));
    assert_eq!(res.checkout_path.as_deref(), Some("/workspace/work/app"));
    let sbx = res.sandbox.unwrap();
    assert_eq!(sbx.image, CLASS_IMAGE);
    assert!(!sbx.pod_uid.is_empty());
    assert_eq!(res.commands.len(), 1);
    assert_eq!(res.commands[0].head, env.commit_a);
    assert_eq!(res.commands[0].pod_uid, sbx.pod_uid);
    assert_eq!(res.commands[0].exit_code, Some(0));
}

#[tokio::test]
async fn command_exit_1_is_false_success_control() {
    let env = TestEnv::new(true, "15m").await;
    let member = env.add_member("builder-1").await;
    let big = format!(
        "python3 -c \"print('a' * {})\" && exit 1",
        PREPARE_OUTPUT_TAIL_BYTES + 2048
    );
    let res = env
        .service
        .swarm_sandbox_prepare(
            &member,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "app".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_a.clone(),
                commands: vec![big],
            },
        )
        .await;
    assert!(!res.ok);
    let failure = res.failure.unwrap();
    assert_eq!(failure.kind, PrepareFailureKind::Command);
    assert_eq!(failure.message, "command 1 exited 1");
    assert!(failure.output_tail.len() <= PREPARE_OUTPUT_TAIL_BYTES);
    assert_eq!(res.commands.len(), 1);
    assert_eq!(res.commands[0].exit_code, Some(1));
}

#[tokio::test]
async fn unknown_commit_fails_checkout() {
    let env = TestEnv::new(true, "15m").await;
    let member = env.add_member("builder-1").await;
    let res = env
        .service
        .swarm_sandbox_prepare(
            &member,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "app".to_owned(),
                repo: "org/app".to_owned(),
                commit: "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef".to_owned(),
                commands: vec![],
            },
        )
        .await;
    assert!(!res.ok);
    assert_eq!(res.failure.unwrap().kind, PrepareFailureKind::Checkout);
    assert!(res.head.is_none());
    assert!(res.sandbox.is_some());
}

#[tokio::test]
async fn no_shared_sandbox_across_members() {
    let env = TestEnv::new(true, "15m").await;
    let m1 = env.add_member("builder-1").await;
    let m2 = env.add_member("builder-2").await;
    let r1 = env
        .service
        .swarm_sandbox_prepare(
            &m1,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "app".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_a.clone(),
                commands: vec![],
            },
        )
        .await;
    let r2 = env
        .service
        .swarm_sandbox_prepare(
            &m2,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "app".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_b.clone(),
                commands: vec![],
            },
        )
        .await;
    assert!(r1.ok && r2.ok, "{r1:?} {r2:?}");
    assert_ne!(r1.sandbox.unwrap().slot, r2.sandbox.unwrap().slot);
}

#[tokio::test]
async fn timeout_during_allocation_reports_allocation_without_sandbox_fields() {
    let env = TestEnv::new(false, "15m").await;
    let member = env.add_member("builder-1").await;
    let res = env
        .service
        .swarm_sandbox_prepare(
            &member,
            PrepareRequest {
                timeout: Duration::from_millis(500),
                path: "app".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_a.clone(),
                commands: vec!["true".to_owned()],
            },
        )
        .await;
    assert!(!res.ok);
    assert_eq!(res.failure.unwrap().kind, PrepareFailureKind::Allocation);
    assert!(res.sandbox.is_none());
    assert!(res.working_directory.is_none());
    assert!(res.checkout_path.is_none());
    assert!(res.head.is_none());
}

#[tokio::test]
async fn timeout_during_command_reports_timeout_with_sandbox_fields() {
    let env = TestEnv::new(true, "15m").await;
    let member = env.add_member("builder-1").await;
    let res = env
        .service
        .swarm_sandbox_prepare(
            &member,
            PrepareRequest {
                timeout: Duration::from_secs(2),
                path: "app".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_a.clone(),
                commands: vec!["sleep 10".to_owned()],
            },
        )
        .await;
    assert!(!res.ok);
    assert_eq!(res.failure.unwrap().kind, PrepareFailureKind::Timeout);
    assert!(res.sandbox.is_some());
    assert_eq!(res.working_directory.as_deref(), Some(WORK_DIR));
    assert!(res.checkout_path.is_some());
    assert_eq!(res.commands.len(), 1);
    assert_eq!(res.commands[0].exit_code, None);
}

#[tokio::test]
async fn two_preparations_different_paths_reuse_slot_and_preserve_first() {
    let env = TestEnv::new(true, "15m").await;
    let member = env.add_member("builder-1").await;
    let r1 = env
        .service
        .swarm_sandbox_prepare(
            &member,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "first".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_a.clone(),
                commands: vec!["echo keep > sentinel.txt".to_owned()],
            },
        )
        .await;
    assert!(r1.ok, "{r1:?}");
    let r2 = env
        .service
        .swarm_sandbox_prepare(
            &member,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "second".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_b.clone(),
                commands: vec!["test \"$(cat ../first/sentinel.txt)\" = keep".to_owned()],
            },
        )
        .await;
    assert!(r2.ok, "{r2:?}");
    assert_eq!(r1.sandbox.unwrap().slot, r2.sandbox.unwrap().slot);
}

#[tokio::test]
async fn dirty_checkout_uses_separate_worktree_and_preserves_uncommitted_file() {
    let env = TestEnv::new(true, "15m").await;
    let member = env.add_member("builder-1").await;
    let r1 = env
        .service
        .swarm_sandbox_prepare(
            &member,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "app".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_a.clone(),
                commands: vec!["echo uncommitted > dirty.txt".to_owned()],
            },
        )
        .await;
    assert!(r1.ok, "{r1:?}");
    let r2 = env
        .service
        .swarm_sandbox_prepare(
            &member,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "app".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_b.clone(),
                commands: vec!["test \"$(cat ../app/dirty.txt)\" = uncommitted".to_owned()],
            },
        )
        .await;
    assert!(r2.ok, "{r2:?}");
    assert_eq!(r2.head.as_deref(), Some(env.commit_b.as_str()));
    assert_ne!(
        r2.checkout_path.as_deref(),
        r1.checkout_path.as_deref(),
        "dirty checkout must use a separate worktree path"
    );
}

#[tokio::test]
async fn unpushed_commit_uses_separate_worktree_and_preserves_commit() {
    let env = TestEnv::new(true, "15m").await;
    let member = env.add_member("builder-1").await;
    let r1 = env
        .service
        .swarm_sandbox_prepare(
            &member,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "app".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_a.clone(),
                commands: vec![
                    "GIT_AUTHOR_NAME=T GIT_AUTHOR_EMAIL=t@e GIT_COMMITTER_NAME=T GIT_COMMITTER_EMAIL=t@e git commit --allow-empty -m local-only && git rev-parse HEAD > /tmp/local_head".to_owned(),
                ],
            },
        )
        .await;
    assert!(r1.ok, "{r1:?}");
    let r2 = env
        .service
        .swarm_sandbox_prepare(
            &member,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "app".to_owned(),
                repo: "org/app".to_owned(),
                commit: env.commit_b.clone(),
                commands: vec![
                    "test \"$(git -C ../app rev-parse HEAD)\" = \"$(cat /tmp/local_head)\""
                        .to_owned(),
                ],
            },
        )
        .await;
    assert!(r2.ok, "{r2:?}");
    assert_eq!(r2.head.as_deref(), Some(env.commit_b.as_str()));
    assert_ne!(r2.checkout_path.as_deref(), r1.checkout_path.as_deref());
}

#[tokio::test]
async fn restart_and_replay_deliver_exactly_one_sandbox_prepared_event() {
    use daimyo_store::machines;
    let env = TestEnv::new(true, "15m").await;
    let member = env.add_member("builder-1").await;
    let session = session_id_of(&member);
    let mut tx = env.store.engine_tx().await.unwrap();
    let instance_id = ulid::Ulid::generate().to_string();
    machines::insert(
        &mut tx,
        &machines::NewInstance {
            id: instance_id.clone(),
            org_id: ORG.to_owned(),
            project: "app".to_owned(),
            host_kind: "session".to_owned(),
            host_id: session.clone(),
            def: json!({"version": 2, "initial": "p", "states": {"p": {}}}),
            def_hash: "h".to_owned(),
            revision: Some("r-1".to_owned()),
            snapshot: json!({"state": "p", "visit": 1, "data": {}}),
            state: "p".to_owned(),
            ceiling: json!({}),
            principal: json!({"User": {"org": ORG, "id": "alice", "groups": []}}),
        },
    )
    .await
    .unwrap();
    let effect_json = json!({
        "effect": "prepareSandbox",
        "name": "prep",
        "timeoutSecs": 30,
        "path": "app",
        "repo": "org/app",
        "commit": env.commit_a,
        "commands": []
    });
    sqlx::query(
        "INSERT INTO machine_effects (instance_id, org_id, journal_seq, ordinal, effect) \
         VALUES ($1, $2, 1, 0, $3)",
    )
    .bind(&instance_id)
    .bind(ORG)
    .bind(&effect_json)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // First worker claims, crashes before settling, lease expires.
    let mut conn = env.store.engine_conn().await.unwrap();
    let first = machines::claim_prepares(&mut conn, 4, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    sqlx::query(
        "UPDATE machine_effects SET claimed_until = now() - interval '1 second' WHERE id = $1",
    )
    .bind(first[0].id)
    .execute(&mut *conn)
    .await
    .unwrap();

    // Second worker after restart reclaims the effect and completes it once.
    let second = machines::claim_prepares(&mut conn, 4, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].id, first[0].id);

    let key = second[0].effect_key();
    let mut tx = env.store.engine_tx().await.unwrap();
    assert!(
        !machines::finish_call(&mut tx, &first[0], &json!({"ok": false}), None)
            .await
            .unwrap()
    );
    assert!(
        machines::finish_call(&mut tx, &second[0], &json!({"ok": true}), None)
            .await
            .unwrap()
    );
    let instance = machines::lock(&mut tx, &instance_id)
        .await
        .unwrap()
        .unwrap();
    let dedupe = format!("prepare:{key}");
    for _ in 0..2 {
        machines::deliver(
            &mut tx,
            &instance.id,
            &instance.org_id,
            &machines::NewItem {
                id: ulid::Ulid::generate().to_string(),
                kind: "sandboxPrepared".to_owned(),
                name: Some("prep".to_owned()),
                payload: json!({"ok": true}),
                author_kind: "engine".to_owned(),
                trust: "private".to_owned(),
                sender: None,
                hop: 0,
                dedupe_key: Some(dedupe.clone()),
            },
        )
        .await
        .unwrap();
    }
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM machine_inbox WHERE instance_id = $1 AND kind = 'sandboxPrepared'",
    )
    .bind(&instance_id)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(count, 1);
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn queued_turn_with_require_sandbox_holds_slot_past_idle_ttl() {
    let env = TestEnv::new(true, "1s").await;
    let member = env.add_member("builder-1").await;
    let session = session_id_of(&member);
    let sandbox_id = ulid::Ulid::generate().to_string();
    let pod_name = daimyo_sandbox::pod_name(&sandbox_id);
    let pod_uid = "pod-uid-hold-1";

    let mut tx = env.store.engine_tx().await.unwrap();
    sandboxes::insert(
        &mut tx,
        &sandboxes::NewSandbox {
            id: sandbox_id.clone(),
            org: OrgName::new(ORG).unwrap(),
            class: "vm".to_owned(),
            owner_kind: OwnerKind::Principal,
            owner: "user:alice".to_owned(),
            image: CLASS_IMAGE.to_owned(),
            expires_at: Utc::now() + TimeDelta::hours(1),
            labels: json!({"swarm": env.swarm_id, "swarmSandbox": true}),
            pod: pod_name.clone(),
        },
    )
    .await
    .unwrap();
    sandboxes::transition(
        &mut tx,
        &sandbox_id,
        SandboxState::Creating,
        SandboxState::Ready,
        Some(&pod_name),
    )
    .await
    .unwrap();
    sandboxes::set_pod_uid(&mut tx, &sandbox_id, pod_uid)
        .await
        .unwrap();
    slots::set_pod(&mut tx, &env.swarm_id, ORG, &sandbox_id, 2, 1)
        .await
        .unwrap();
    let slots::Bind::Bound(slot) =
        slots::bind(&mut tx, &env.swarm_id, &sandbox_id, &session, "builder-1")
            .await
            .unwrap()
    else {
        panic!("expected bound slot");
    };
    sqlx::query(
        "UPDATE swarm_sandbox_slots SET parked_at = now() - interval '10 seconds' \
         WHERE sandbox_id = $1 AND slot = $2",
    )
    .bind(&sandbox_id)
    .bind(slot.slot)
    .execute(&mut *tx)
    .await
    .unwrap();

    let task_id = daimyo_types::ids::TaskId::generate();
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, trigger, principal, deadline, session_id, required_sandbox_pod_uid) \
         VALUES ($1, $2, 'app', 'dev', 'chat', 'r-1', 'pending', '{}'::jsonb, '{}'::jsonb, 'user:alice', now() + interval '1 hour', $3, $4)",
    )
    .bind(task_id.as_str())
    .bind(ORG)
    .bind(&session)
    .bind(pod_uid)
    .execute(&mut *tx)
    .await
    .unwrap();

    let held = slots::to_release(&mut tx, Utc::now() - TimeDelta::minutes(2), 16)
        .await
        .unwrap();
    assert!(
        held.is_empty(),
        "queued required turn must hold slot past idle TTL: {held:?}"
    );

    sqlx::query("UPDATE tasks SET cancel_requested = true WHERE id = $1")
        .bind(task_id.as_str())
        .execute(&mut *tx)
        .await
        .unwrap();
    let releasable = slots::to_release(&mut tx, Utc::now() - TimeDelta::minutes(2), 16)
        .await
        .unwrap();
    assert_eq!(releasable.len(), 1);
    assert_eq!(releasable[0].slot, slot.slot);
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn pod_replacement_during_turn_refuses_call_without_reallocation() {
    let env = TestEnv::new(true, "15m").await;
    let member = env.add_member("builder-1").await;
    let session = session_id_of(&member);
    let sandbox_id = ulid::Ulid::generate().to_string();
    let pod_name = daimyo_sandbox::pod_name(&sandbox_id);

    {
        let mut c = env.cluster.lock().unwrap();
        c.pods.push(pod_name.clone());
        c.pod_uids
            .insert(pod_name.clone(), "pod-uid-new".to_owned());
    }
    let mut tx = env.store.engine_tx().await.unwrap();
    sandboxes::insert(
        &mut tx,
        &sandboxes::NewSandbox {
            id: sandbox_id.clone(),
            org: OrgName::new(ORG).unwrap(),
            class: "vm".to_owned(),
            owner_kind: OwnerKind::Principal,
            owner: "user:alice".to_owned(),
            image: CLASS_IMAGE.to_owned(),
            expires_at: Utc::now() + TimeDelta::hours(1),
            labels: json!({"swarm": env.swarm_id, "swarmSandbox": true}),
            pod: pod_name.clone(),
        },
    )
    .await
    .unwrap();
    sandboxes::transition(
        &mut tx,
        &sandbox_id,
        SandboxState::Creating,
        SandboxState::Ready,
        Some(&pod_name),
    )
    .await
    .unwrap();
    sandboxes::set_pod_uid(&mut tx, &sandbox_id, "pod-uid-old")
        .await
        .unwrap();
    slots::set_pod(&mut tx, &env.swarm_id, ORG, &sandbox_id, 2, 900)
        .await
        .unwrap();
    slots::bind(&mut tx, &env.swarm_id, &sandbox_id, &session, "builder-1")
        .await
        .unwrap();
    let task_id = daimyo_types::ids::TaskId::generate();
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, trigger, principal, deadline, session_id, required_sandbox_pod_uid) \
         VALUES ($1, $2, 'app', 'dev', 'chat', 'r-1', 'running', '{}'::jsonb, '{}'::jsonb, 'user:alice', now() + interval '1 hour', $3, 'pod-uid-old')",
    )
    .bind(task_id.as_str())
    .bind(ORG)
    .bind(&session)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let before_creates = env.cluster.lock().unwrap().create_count;
    let err = env
        .service
        .swarm_sandbox_call(
            &member,
            SwarmSandboxRequest::Exec {
                command: "echo should-not-run".to_owned(),
                cwd: WORK_DIR.to_owned(),
                env: Vec::new(),
                stdin: Vec::new(),
                timeout_ms: 5000,
                max_output_bytes: 4096,
                read_only: true,
            },
        )
        .await
        .unwrap_err();
    assert!(
        err.detail
            .as_deref()
            .unwrap_or("")
            .starts_with("sandbox_replaced:"),
        "unexpected error: {err:?}"
    );
    assert_eq!(env.cluster.lock().unwrap().create_count, before_creates);
}

#[tokio::test]
async fn cold_session_preparation_holds_slot_against_sweep_and_expires_after_crash() {
    let env = TestEnv::new(true, "1s").await;
    let member = env.add_member("builder-1").await;
    let waiter = env.add_member("builder-2").await;
    let session = session_id_of(&member);
    let waiter_session = session_id_of(&waiter);

    let mut tx = env.store.engine_tx().await.unwrap();
    sqlx::query("UPDATE sessions SET state = 'cold', pod_handle = NULL WHERE id = $1")
        .bind(&session)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO swarm_sandbox_waits (swarm_id, session_id, org_id, seen_at) \
         VALUES ($1, $2, $3, now())",
    )
    .bind(&env.swarm_id)
    .bind(&waiter_session)
    .bind(ORG)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let signal_dir = tempfile::tempdir().unwrap();
    let started_flag = signal_dir.path().join("started");
    let release_flag = signal_dir.path().join("release");
    let cmd = format!(
        "echo started > '{}' && while [ ! -f '{}' ]; do sleep 0.05; done",
        started_flag.display(),
        release_flag.display()
    );
    let service = env.service.clone();
    let commit = env.commit_a.clone();
    let member_clone = member.clone();
    let prep_task = tokio::spawn(async move {
        service
            .swarm_sandbox_prepare(
                &member_clone,
                PrepareRequest {
                    timeout: Duration::from_secs(30),
                    path: "app".to_owned(),
                    repo: "org/app".to_owned(),
                    commit,
                    commands: vec![cmd],
                },
            )
            .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !started_flag.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "preparation command never started"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // While the cold session's preparation command runs, park_cold, to_release,
    // and begin_release must all leave the slot bound.
    let mut tx = env.store.engine_tx().await.unwrap();
    let held = slots::held_by(&mut tx, &env.swarm_id, &session)
        .await
        .unwrap()
        .expect("slot bound during preparation");
    assert_eq!(slots::park_cold(&mut tx).await.unwrap(), 0);
    let releasable = slots::to_release(&mut tx, Utc::now() - TimeDelta::minutes(2), 16)
        .await
        .unwrap();
    assert!(
        releasable.iter().all(|s| s.session_id != held.session_id),
        "slot must not be releasable mid-preparation: {releasable:?}"
    );
    assert!(
        slots::begin_release(&mut tx, &held)
            .await
            .unwrap()
            .is_none()
    );
    tx.commit().await.unwrap();

    // Let the command complete cleanly.
    std::fs::write(&release_flag, "go").unwrap();
    let res = prep_task.await.unwrap();
    assert!(res.ok, "{res:?}");

    // Simulate a server crash whose preparing_until lease lapsed without cleanup:
    // the sweeper must now be able to park and select the slot for release.
    let mut tx = env.store.engine_tx().await.unwrap();
    sqlx::query(
        "UPDATE swarm_sandbox_slots \
         SET parked_at = NULL, preparing_until = now() - interval '1 second' \
         WHERE sandbox_id = $1 AND slot = $2",
    )
    .bind(&held.sandbox_id)
    .bind(held.slot)
    .execute(&mut *tx)
    .await
    .unwrap();
    assert_eq!(slots::park_cold(&mut tx).await.unwrap(), 1);
    sqlx::query(
        "UPDATE swarm_sandbox_slots \
         SET parked_at = now() - interval '10 seconds' \
         WHERE sandbox_id = $1 AND slot = $2",
    )
    .bind(&held.sandbox_id)
    .bind(held.slot)
    .execute(&mut *tx)
    .await
    .unwrap();
    let after_crash = slots::to_release(&mut tx, Utc::now() - TimeDelta::minutes(2), 16)
        .await
        .unwrap();
    assert!(
        after_crash.iter().any(|s| s.sandbox_id == held.sandbox_id),
        "expired preparing_until must release slot after crash: {after_crash:?}"
    );
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn overlapping_preparations_for_same_member_serialize_and_stay_held() {
    let env = TestEnv::new(true, "1s").await;
    let member = env.add_member("builder-1").await;
    let waiter = env.add_member("builder-2").await;
    let session = session_id_of(&member);
    let waiter_session = session_id_of(&waiter);

    let mut tx = env.store.engine_tx().await.unwrap();
    sqlx::query("UPDATE sessions SET state = 'cold', pod_handle = NULL WHERE id = $1")
        .bind(&session)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO swarm_sandbox_waits (swarm_id, session_id, org_id, seen_at) \
         VALUES ($1, $2, $3, now())",
    )
    .bind(&env.swarm_id)
    .bind(&waiter_session)
    .bind(ORG)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let signal_dir = tempfile::tempdir().unwrap();
    let p1_started = signal_dir.path().join("p1_started");
    let p1_release = signal_dir.path().join("p1_release");
    let p2_started = signal_dir.path().join("p2_started");
    let p2_release = signal_dir.path().join("p2_release");
    let cmd1 = format!(
        "echo p1 > '{}' && while [ ! -f '{}' ]; do sleep 0.05; done",
        p1_started.display(),
        p1_release.display()
    );
    let cmd2 = format!(
        "echo p2 > '{}' && while [ ! -f '{}' ]; do sleep 0.05; done",
        p2_started.display(),
        p2_release.display()
    );

    let svc1 = env.service.clone();
    let m1 = member.clone();
    let commit_a = env.commit_a.clone();
    let task1 = tokio::spawn(async move {
        svc1.swarm_sandbox_prepare(
            &m1,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "first".to_owned(),
                repo: "org/app".to_owned(),
                commit: commit_a,
                commands: vec![cmd1],
            },
        )
        .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !p1_started.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "first preparation command never started"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Start a second preparation for the same member while the first holds the slot.
    let svc2 = env.service.clone();
    let m2 = member.clone();
    let commit_b = env.commit_b.clone();
    let task2 = tokio::spawn(async move {
        svc2.swarm_sandbox_prepare(
            &m2,
            PrepareRequest {
                timeout: Duration::from_secs(30),
                path: "second".to_owned(),
                repo: "org/app".to_owned(),
                commit: commit_b,
                commands: vec![cmd2],
            },
        )
        .await
    });

    // The second preparation must wait until the first finishes.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !p2_started.exists(),
        "second preparation must not overlap the first on the same member slot"
    );

    // Another token must not overwrite, renew, or clear the active hold.
    let mut tx = env.store.engine_tx().await.unwrap();
    let held = slots::held_by(&mut tx, &env.swarm_id, &session)
        .await
        .unwrap()
        .expect("slot bound during first preparation");
    assert!(
        !slots::hold_preparing(&mut tx, &held, "wrong-token", Duration::from_secs(120))
            .await
            .unwrap()
    );
    assert!(
        !slots::renew_preparing(&mut tx, &held, "wrong-token", Duration::from_secs(120))
            .await
            .unwrap()
    );
    assert!(
        !slots::clear_preparing(&mut tx, &held, "wrong-token")
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();

    // Release preparation 1 and wait for preparation 2 to start on the same slot.
    std::fs::write(&p1_release, "go").unwrap();
    let r1 = task1.await.unwrap();
    assert!(r1.ok, "{r1:?}");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !p2_started.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "second preparation command never started after first finished"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // While preparation 2 runs after preparation 1 finished, the slot must stay held.
    let mut tx = env.store.engine_tx().await.unwrap();
    let held2 = slots::held_by(&mut tx, &env.swarm_id, &session)
        .await
        .unwrap()
        .expect("slot still bound during second preparation");
    assert_eq!(slots::park_cold(&mut tx).await.unwrap(), 0);
    let releasable = slots::to_release(&mut tx, Utc::now() - TimeDelta::minutes(2), 16)
        .await
        .unwrap();
    assert!(
        releasable.iter().all(|s| s.session_id != held2.session_id),
        "slot must stay held during second preparation: {releasable:?}"
    );
    assert!(
        slots::begin_release(&mut tx, &held2)
            .await
            .unwrap()
            .is_none()
    );
    tx.commit().await.unwrap();

    std::fs::write(&p2_release, "go").unwrap();
    let r2 = task2.await.unwrap();
    assert!(r2.ok, "{r2:?}");
    assert_eq!(r1.sandbox.unwrap().slot, r2.sandbox.unwrap().slot);
    assert_ne!(r1.checkout_path, r2.checkout_path);
}
