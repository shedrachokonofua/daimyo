//! Restricted Git writes against a real Git server: every case reads the
//! remote refs back after the push.
//!
//! `pushes_*` put the host's `git` behind the runner's `GrantGit`, so the
//! push options the guest's `git` cannot send are covered too. `guest_*`
//! launches a real run and pushes from the guest; it needs the published
//! components (`scripts/molecule-guest-test.sh`).

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use daimyo_molecule::bindings::GrantGit;
use daimyo_molecule::grants::GrantsCell;
use daimyo_types::crd::GitAccess;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::ids::TaskId;
use daimyo_types::workload::Workload;
use molecule_host::hooks::{GitRemote, GitService};
use serde_json::{Value, json};

const REPO: &str = "grp/proj";

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

fn git(dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new("git")
        .current_dir(dir)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.test",
            "-c",
            "protocol.version=0",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .expect("git runs")
}

fn ok(dir: &Path, args: &[&str]) -> String {
    let output = git(dir, args);
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

/// A bare repository served by `git http-backend`, with one commit on `main`.
struct Forge {
    dir: tempfile::TempDir,
    url: String,
}

impl Forge {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let bare = dir.path().join(format!("{REPO}.git"));
        std::fs::create_dir_all(&bare).unwrap();
        ok(&bare, &["init", "--bare", "-b", "main", "."]);
        for setting in ["http.receivepack", "receive.advertisePushOptions"] {
            ok(&bare, &["config", setting, "true"]);
        }
        let seed = dir.path().join("seed");
        std::fs::create_dir(&seed).unwrap();
        ok(&seed, &["init", "-b", "main", "."]);
        ok(&seed, &["commit", "--allow-empty", "-m", "seed"]);
        ok(&seed, &["push", bare.to_str().unwrap(), "main"]);
        let root = dir.path().to_path_buf();
        let url = serve(Router::new().fallback(backend).with_state(root)).await;
        Self { dir, url }
    }

    /// The remote's value of `branch`, read from the repository itself.
    fn head(&self, branch: &str) -> Option<String> {
        let bare = self.dir.path().join(format!("{REPO}.git"));
        let output = git(
            &bare,
            &[
                "rev-parse",
                "--verify",
                "-q",
                &format!("refs/heads/{branch}"),
            ],
        );
        output
            .status
            .success()
            .then(|| String::from_utf8(output.stdout).unwrap().trim().to_owned())
    }

    fn grant(&self, restrict: Restrict) -> IssuedGrant {
        IssuedGrant::Git {
            name: "repo".to_owned(),
            upstream: self.url.parse().unwrap(),
            repo: REPO.to_owned(),
            access: GitAccess::Write,
            token: SecretString::new("bot-token"),
            refs: restrict.refs,
            expected_old_sha: restrict.expected_old_sha,
            fast_forward_only: restrict.fast_forward_only,
            allow_push_options: restrict.allow_push_options,
        }
    }
}

#[derive(Default)]
struct Restrict {
    refs: Option<Vec<String>>,
    expected_old_sha: Option<String>,
    fast_forward_only: bool,
    allow_push_options: Option<bool>,
}

async fn backend(
    State(root): State<PathBuf>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    tokio::task::spawn_blocking(move || {
        let header = |name: &str| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_owned()
        };
        let mut child = Command::new("git")
            .arg("http-backend")
            .env("GIT_PROJECT_ROOT", &root)
            .env("GIT_HTTP_EXPORT_ALL", "1")
            .env("REMOTE_USER", "bot")
            .env("PATH_INFO", uri.path())
            .env("QUERY_STRING", uri.query().unwrap_or_default())
            .env("REQUEST_METHOD", method.as_str())
            .env("CONTENT_TYPE", header("content-type"))
            .env("CONTENT_LENGTH", body.len().to_string())
            .env("HTTP_CONTENT_ENCODING", header("content-encoding"))
            .env("GIT_PROTOCOL", header("git-protocol"))
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let writer = std::thread::spawn(move || std::io::Write::write_all(&mut stdin, &body));
        let output = child.wait_with_output().unwrap();
        let _ = writer.join();
        let out = output.stdout;
        let split = out.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let mut response = Response::builder().status(StatusCode::OK);
        for line in std::str::from_utf8(&out[..split]).unwrap().lines() {
            let (name, value) = line.split_once(": ").unwrap();
            response = if name == "Status" {
                response.status(value[..3].parse::<u16>().unwrap())
            } else {
                response.header(name, value)
            };
        }
        response.body(out[split + 4..].to_vec().into()).unwrap()
    })
    .await
    .unwrap()
}

/// Smart HTTP in front of `GrantGit`, so host `git` can drive it.
#[derive(Clone)]
struct Bridge {
    remote: Arc<GrantGit>,
    upstream: String,
    refusals: Arc<Mutex<Vec<String>>>,
}

async fn bridge(State(state): State<Bridge>, uri: Uri, body: Bytes) -> Response {
    let receive =
        uri.path().ends_with("git-receive-pack") || uri.query() == Some("service=git-receive-pack");
    let (service, name) = if receive {
        (GitService::ReceivePack, "git-receive-pack")
    } else {
        (GitService::UploadPack, "git-upload-pack")
    };
    let advertise = uri.path().ends_with("/info/refs");
    let exchange = async {
        let url = format!("{}/{REPO}.git", state.upstream);
        let mut connection = state.remote.connect(&url, service).await?;
        if !advertise {
            // In pieces, as the guest streams a pack.
            for piece in body.chunks(7) {
                connection.write(piece.to_vec()).await?;
            }
        }
        let mut reply = Vec::new();
        while let Some(chunk) = connection.read().await? {
            reply.extend(chunk);
            if advertise {
                break;
            }
        }
        anyhow::Ok(reply)
    };
    match exchange.await {
        Ok(mut reply) => {
            if advertise && !reply.windows(10).take(20).any(|w| w == b"# service=") {
                let line = format!("# service={name}\n");
                let mut framed = format!("{:04x}{line}0000", line.len() + 4).into_bytes();
                framed.append(&mut reply);
                reply = framed;
            }
            let kind = if advertise { "advertisement" } else { "result" };
            (
                [("content-type", format!("application/x-{name}-{kind}"))],
                reply,
            )
                .into_response()
        }
        Err(error) => {
            state.refusals.lock().unwrap().push(format!("{error:#}"));
            StatusCode::FORBIDDEN.into_response()
        }
    }
}

/// A clone of the forge whose pushes go through `GrantGit`.
struct Client<'a> {
    forge: &'a Forge,
    dir: tempfile::TempDir,
    refusals: Arc<Mutex<Vec<String>>>,
}

impl<'a> Client<'a> {
    async fn new(forge: &'a Forge, restrict: Restrict) -> Self {
        let file = GrantsFile::new(
            Workload::Task(TaskId::generate()),
            vec![forge.grant(restrict)],
        );
        let state = Bridge {
            remote: Arc::new(GrantGit::new(
                Arc::new(GrantsCell::new(file)),
                molecule_cli::git::client().unwrap(),
            )),
            upstream: forge.url.clone(),
            refusals: Arc::default(),
        };
        let refusals = state.refusals.clone();
        let url = serve(Router::new().fallback(bridge).with_state(state)).await;
        let dir = tempfile::tempdir().unwrap();
        let client = Self {
            forge,
            dir,
            refusals,
        };
        client
            .run(&["clone", &format!("{url}/{REPO}.git"), "."])
            .await;
        client
    }

    /// Runs `git` off the async workers, which serve it.
    async fn output(&self, args: &[&str]) -> std::process::Output {
        let dir = self.dir.path().to_path_buf();
        let args: Vec<String> = args.iter().map(|a| (*a).to_owned()).collect();
        tokio::task::spawn_blocking(move || {
            git(&dir, &args.iter().map(String::as_str).collect::<Vec<_>>())
        })
        .await
        .unwrap()
    }

    async fn run(&self, args: &[&str]) {
        let output = self.output(args).await;
        assert!(
            output.status.success(),
            "git {args:?}: {} {:?}",
            String::from_utf8_lossy(&output.stderr),
            self.refusals.lock().unwrap()
        );
    }

    /// Commits on the current branch and returns the new id.
    async fn commit(&self, message: &str) -> String {
        std::fs::write(self.dir.path().join("file"), message).unwrap();
        self.run(&["add", "file"]).await;
        self.run(&["commit", "-m", message]).await;
        ok(self.dir.path(), &["rev-parse", "HEAD"])
    }

    /// A push that must move `branch` to the local `HEAD`.
    async fn permitted(&self, args: &[&str], branch: &str) {
        let mut push = vec!["push"];
        push.extend_from_slice(args);
        self.run(&push).await;
        let local = ok(self.dir.path(), &["rev-parse", "HEAD"]);
        assert_eq!(self.forge.head(branch), Some(local), "{args:?}");
    }

    /// A push the runner must refuse with `reason`, leaving `branch` alone.
    async fn prohibited(&self, args: &[&str], branch: &str, reason: &str) {
        let before = self.forge.head(branch);
        let mut push = vec!["push"];
        push.extend_from_slice(args);
        self.refusals.lock().unwrap().clear();
        let output = self.output(&push).await;
        assert!(!output.status.success(), "{args:?} succeeded");
        assert_eq!(self.forge.head(branch), before, "{args:?} moved {branch}");
        let refusals = self.refusals.lock().unwrap();
        assert!(
            refusals.iter().any(|r| r.contains(reason)),
            "{args:?}: expected {reason:?}, got {refusals:?}"
        );
    }
}

/// The deployed grant: write access, no push options, no ref rule.
#[tokio::test(flavor = "multi_thread")]
async fn pushes_without_push_options_only() {
    let forge = Forge::new().await;
    let client = Client::new(
        &forge,
        Restrict {
            allow_push_options: Some(false),
            ..Default::default()
        },
    )
    .await;
    client.commit("one").await;
    client.permitted(&["origin", "main"], "main").await;
    client.commit("two").await;
    client
        .prohibited(
            &["-o", "merge_request.create", "origin", "main"],
            "main",
            "push options",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pushes_only_to_allowed_refs() {
    let forge = Forge::new().await;
    let client = Client::new(
        &forge,
        Restrict {
            refs: Some(vec!["refs/heads/feature/*".to_owned()]),
            ..Default::default()
        },
    )
    .await;
    client.commit("one").await;
    client
        .permitted(&["origin", "HEAD:feature/a"], "feature/a")
        .await;
    client
        .prohibited(&["origin", "main"], "main", "outside the granted git refs")
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pushes_only_over_the_expected_commit() {
    let forge = Forge::new().await;
    let client = Client::new(
        &forge,
        Restrict {
            refs: Some(vec!["refs/heads/main".to_owned()]),
            expected_old_sha: forge.head("main"),
            ..Default::default()
        },
    )
    .await;
    client.commit("one").await;
    client.permitted(&["origin", "main"], "main").await;
    client.commit("two").await;
    client
        .prohibited(&["origin", "main"], "main", "expected")
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pushes_only_fast_forwards() {
    let forge = Forge::new().await;
    let client = Client::new(
        &forge,
        Restrict {
            fast_forward_only: true,
            ..Default::default()
        },
    )
    .await;
    // Several commits and a merge between the old and new tip.
    client.commit("one").await;
    client.run(&["checkout", "-b", "side"]).await;
    std::fs::write(client.dir.path().join("side"), "side").unwrap();
    client.run(&["add", "side"]).await;
    client.run(&["commit", "-m", "side"]).await;
    client.run(&["checkout", "main"]).await;
    client.commit("two").await;
    client
        .run(&["merge", "--no-ff", "side", "-m", "merge"])
        .await;
    client.permitted(&["origin", "main"], "main").await;
    client.commit("three").await;
    client.permitted(&["origin", "main"], "main").await;

    client.run(&["reset", "--hard", "HEAD~1"]).await;
    client.commit("rewritten").await;
    client
        .prohibited(&["--force", "origin", "main"], "main", "fastForwardOnly")
        .await;
    client
        .permitted(&["origin", "HEAD:feature/new"], "feature/new")
        .await;
    client
        .prohibited(
            &["origin", ":feature/new"],
            "feature/new",
            "refuses deleting",
        )
        .await;
}

mod guest {
    use std::collections::BTreeMap;

    use axum::Json;
    use chrono::Utc;
    use daimyo_a2a::{METHOD_MESSAGE_STREAM, Message};
    use daimyo_launcher::{
        Backend, LaunchSpec, LaunchTarget, MoleculeBackend, MoleculeRunners, Runtime,
        WorkspaceVolume,
    };
    use daimyo_molecule::api::{App, router};
    use daimyo_molecule::config::{CacheConfig, RunnerConfig};
    use daimyo_molecule::pool::Pool;
    use daimyo_types::contract::{TaskContext, TaskMessage};
    use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId};
    use daimyo_types::task::{TriggerInfo, TriggerKind};

    use super::*;

    /// Calls `bash` with the prompt as its command, keeps the result, stops.
    async fn model(
        State(results): State<Arc<Mutex<Vec<String>>>>,
        Json(body): Json<Value>,
    ) -> Response {
        let messages = body["messages"].as_array().cloned().unwrap_or_default();
        let last = messages.last().cloned().unwrap_or_default();
        let text = |content: &Value| match content.as_str() {
            Some(text) => text.to_owned(),
            None => content[0]["text"].as_str().unwrap_or_default().to_owned(),
        };
        let delta = if last["role"] == "tool" {
            results.lock().unwrap().push(text(&last["content"]));
            json!({ "role": "assistant", "content": "done" })
        } else {
            let prompt = text(&last["content"]);
            let script = prompt
                .split_once("SCRIPT<<")
                .and_then(|(_, rest)| rest.split_once(">>SCRIPT"))
                .map_or("true", |(script, _)| script)
                .replace("\\n", "\n");
            json!({ "role": "assistant", "tool_calls": [{
                "index": 0, "id": "call-1", "type": "function",
                "function": { "name": "bash", "arguments": json!({ "command": script }).to_string() }
            }]})
        };
        if body["stream"] == false {
            return Json(
                json!({ "id": "c", "object": "chat.completion", "choices": [{
                "index": 0, "message": delta, "finish_reason": "stop" }] }),
            )
            .into_response();
        }
        let finish = if delta.get("tool_calls").is_some() {
            "tool_calls"
        } else {
            "stop"
        };
        let chunk = |delta: &Value, finish: Value| {
            format!(
                "data: {}\n\n",
                json!({ "id": "c", "object": "chat.completion.chunk", "choices": [{
                    "index": 0, "delta": delta, "finish_reason": finish }] })
            )
        };
        let sse = format!(
            "{}{}data: [DONE]\n\n",
            chunk(&delta, Value::Null),
            chunk(&json!({}), json!(finish))
        );
        ([("content-type", "text/event-stream")], sse).into_response()
    }

    struct Runner {
        backend: MoleculeBackend,
        model: String,
        results: Arc<Mutex<Vec<String>>>,
        image: String,
        _dir: tempfile::TempDir,
    }

    impl Runner {
        async fn start(components: PathBuf) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let token = dir.path().join("token");
            std::fs::write(&token, "runner-token").unwrap();
            let config = RunnerConfig {
                listen: "127.0.0.1:0".parse().unwrap(),
                metrics_addr: None,
                token_file: token,
                name: "test-runner".to_owned(),
                components,
                runs: dir.path().join("runs"),
                max_runs: 4,
                context_window: 131_072,
                spawn_max_depth: 2,
                spawn_max_concurrency: 4,
                mounts: Vec::new(),
                cache: CacheConfig::default(),
                drain_timeout_secs: 5,
                max_run_disk_bytes: 0,
                max_total_memory_bytes: 0,
            };
            let pool = Arc::new(tokio::task::block_in_place(|| Pool::load(&config)).unwrap());
            let image = format!("molecule-agent@{}", pool.agent_digests()[0]);
            let url = serve(router(App {
                pool,
                token: Arc::from("runner-token"),
            }))
            .await;
            let port = url.rsplit_once(':').unwrap().1.parse().unwrap();
            let runners =
                MoleculeRunners::new("127.0.0.1".to_owned(), port, "runner-token".to_owned());
            let results = Arc::default();
            let model = serve(
                Router::new()
                    .fallback(model)
                    .with_state(Arc::clone(&results)),
            )
            .await;
            Self {
                backend: MoleculeBackend::new(runners),
                model,
                results,
                image,
                _dir: dir,
            }
        }

        /// Launches a run holding `grant`, runs `script` in its guest and
        /// returns the tool result.
        async fn bash(&self, grant: IssuedGrant, script: &str) -> String {
            let task = TaskId::generate();
            let workload = Workload::Task(task.clone());
            let org = OrgName::new("personal".to_owned()).unwrap();
            let project = ProjectName::new("proj".to_owned()).unwrap();
            let agent = AgentName::new("pusher".to_owned()).unwrap();
            let spec = LaunchSpec {
                runtime: Runtime::Molecule,
                target: LaunchTarget {
                    org: org.clone(),
                    project: project.clone(),
                    agent: agent.clone(),
                    workload: workload.clone(),
                },
                image: self.image.clone(),
                resources: serde_json::from_value(
                    json!({"cpu":"1","memory":"1Gi","workspace":"1Gi"}),
                )
                .unwrap(),
                env: BTreeMap::new(),
                grants: GrantsFile::new(
                    workload,
                    vec![
                        grant,
                        IssuedGrant::Model {
                            name: "models".to_owned(),
                            upstream: format!("{}/v1", self.model).parse().unwrap(),
                            token: SecretString::new("key"),
                            fallbacks: Default::default(),
                            gateway: false,
                            models: Vec::new(),
                        },
                    ],
                ),
                config_bundle: json!({"harness": {
                    "kind": "molecule",
                    "model": "probe/mock",
                    "systemPrompt": "Push.",
                    "systemPromptMode": "replace",
                    "tools": { "bash": true, "files": false, "web": false },
                    "maxTurns": 4,
                    "operations": [{ "name": "chat", "structured": false }]
                }}),
                deadline: Utc::now() + chrono::TimeDelta::minutes(5),
                sidecar_image: "sidecar@sha256:0000".to_owned(),
                namespace: "personal-tasks".to_owned(),
                restore: None,
                journal_restore: None,
                files: None,
                memory_fetch: None,
                workspace_readonly_in_sidecar: false,
                readonly_input_slots: Vec::new(),
                workspace: WorkspaceVolume::EmptyDir,
                mounts: Vec::new(),
                cache_affinity: None,
            };
            let (handle, url) = self.backend.start(&spec).await.unwrap();
            let message = TaskMessage {
                operation: OperationName::new("chat".to_owned()).unwrap(),
                input: json!({ "prompt": format!("SCRIPT<<{}>>SCRIPT", script.replace('\n', "\\n")) }),
                task: TaskContext {
                    id: task,
                    org,
                    project,
                    agent,
                    revision: RevisionId::from_number(1).unwrap(),
                    config_version: 1,
                    deadline: spec.deadline,
                    trigger: TriggerInfo::new(TriggerKind::Api, "git-restrictions"),
                    session: None,
                    resume: None,
                    model: None,
                    reasoning_effort: None,
                    attribution: BTreeMap::new(),
                },
            };
            self.results.lock().unwrap().clear();
            let body = molecule_reqwest::Client::new()
                .post(url.as_str())
                .header("content-type", "application/json")
                .body(
                    json!({ "jsonrpc": "2.0", "id": 1, "method": METHOD_MESSAGE_STREAM, "params": {
                        "message": Message::user_data("m-1".to_owned(), &message).unwrap() }})
                    .to_string(),
                )
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            self.backend.finish(&handle).await.unwrap();
            let results = self.results.lock().unwrap();
            assert!(!results.is_empty(), "the guest ran no command: {body}");
            results.join("\n")
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the published guest components"]
    async fn guest_git_writes_are_restricted() {
        let components = std::env::var("MOLECULE_COMPONENTS_DIR")
            .expect("MOLECULE_COMPONENTS_DIR names the published components");
        let runner = Runner::start(components.into()).await;
        let forge = Forge::new().await;
        // The guest `git` has no `config` and no push options; the latter
        // are covered through `GrantGit` above.
        let clone = format!(
            "cd /workspace && git clone {}/{REPO}.git r && cd r",
            forge.url
        );
        let commit = |name: &str| {
            format!(
                "echo {name} > {name} && git add {name} && \
                 git -c user.name=t -c user.email=t@example.test commit -m {name}"
            )
        };
        let tip = |out: &str| {
            out.split("TIP\ncommit ")
                .nth(1)
                .and_then(|rest| rest.get(..40))
                .unwrap_or_else(|| panic!("no tip in {out}"))
                .to_owned()
        };
        const TIP: &str = "echo TIP && git log -n 1";

        // The deployed grant.
        let deployed = || {
            forge.grant(Restrict {
                allow_push_options: Some(false),
                ..Default::default()
            })
        };
        let seed = forge.head("main");
        let script = format!("{clone} && {} && {TIP} && git push origin", commit("one"));
        let out = runner.bash(deployed(), &script).await;
        assert_eq!(forge.head("main"), Some(tip(&out)), "{out}");
        assert_ne!(forge.head("main"), seed);

        // Allowed refs.
        let before = forge.head("main");
        let refs = forge.grant(Restrict {
            refs: Some(vec!["refs/heads/feature/*".to_owned()]),
            ..Default::default()
        });
        let script = format!(
            "{clone} && {} && {TIP} && git push origin refs/heads/main:refs/heads/feature/a; git push origin",
            commit("two")
        );
        let out = runner.bash(refs, &script).await;
        assert_eq!(forge.head("feature/a"), Some(tip(&out)), "{out}");
        assert_eq!(forge.head("main"), before, "{out}");
        assert!(out.contains("outside the granted git refs"), "{out}");

        // Expected old commit: the first push uses it up.
        let expected = forge.grant(Restrict {
            refs: Some(vec!["refs/heads/main".to_owned()]),
            expected_old_sha: before.clone(),
            ..Default::default()
        });
        let script = format!(
            "{clone} && {} && {TIP} && git push origin && {} && git push origin",
            commit("three"),
            commit("four")
        );
        let out = runner.bash(expected, &script).await;
        assert_eq!(forge.head("main"), Some(tip(&out)), "{out}");

        // Fast-forward only: `old` diverges from the pushed `main`.
        let script = format!(
            "{clone} && git branch old && {} && {TIP} && git push origin; \
             git checkout old && {} && git push origin +refs/heads/old:refs/heads/main",
            commit("five"),
            commit("six")
        );
        let grant = forge.grant(Restrict {
            fast_forward_only: true,
            ..Default::default()
        });
        let out = runner.bash(grant, &script).await;
        assert_eq!(forge.head("main"), Some(tip(&out)), "{out}");
        assert!(out.contains("fastForwardOnly"), "{out}");
    }
}
