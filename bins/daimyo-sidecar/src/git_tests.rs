//! The git proxy against a real `git http-backend` CGI server (§9.1, §9.2).
//!
//! These tests drive the `git` CLI through the sidecar's port 15002, so they
//! exercise the path rules, the injected `oauth2:<token>` Basic credential, and
//! the smart-HTTP request/response shapes the sidecar has to stream. The
//! sidecar binds fixed ports, so every test here holds [`SERVER`].

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use daimyo_types::contract::ports;
use daimyo_types::crd::GitAccess;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use tokio::process::Command as TokioCommand;
use tokio_util::sync::CancellationToken;

use crate::config::SidecarConfig;
use crate::server;
use crate::test_support::SERVER;

/// The org GitLab bot token the sidecar must inject, and the CGI server demand.
const GIT_TOKEN: &str = "glpat-org-bot-token";

/// What a Basic `oauth2:<token>` credential looks like on the wire.
const BASIC_CREDENTIAL: &str = "Basic b2F1dGgyOmdscGF0LW9yZy1ib3QtdG9rZW4=";

/// How long any one `git` invocation may take before the test fails.
const GIT_TIMEOUT: Duration = Duration::from_secs(30);

/// A `git http-backend` speaking CGI over HTTP, backed by `root/<repo>.git`.
struct GitBackend {
    root: PathBuf,
}

impl GitBackend {
    /// Creates `root/<repo>.git` as an export-all bare repository.
    fn repo(&self, repo: &str) {
        let path = self.root.join(format!("{repo}.git"));
        std::fs::create_dir_all(&path).unwrap();
        git_sync(&path, &["init", "--bare", "--initial-branch=main"]);
        git_sync(&path, &["config", "http.receivepack", "true"]);
        git_sync(&path, &["config", "http.uploadpack", "true"]);
    }

    /// Runs one request through `git http-backend` and returns its CGI output.
    async fn handle(
        &self,
        method: &str,
        path: &str,
        query: &str,
        headers: &HeaderMap,
        body: Bytes,
    ) -> (StatusCode, HeaderMap, Bytes) {
        // The sidecar's only job here is to have put this header on the request;
        // anything else is refused loudly instead of silently passing.
        let authorization = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok());
        if authorization != Some(BASIC_CREDENTIAL) {
            return (
                StatusCode::UNAUTHORIZED,
                HeaderMap::new(),
                Bytes::from_static(b"no credential"),
            );
        }

        let mut command = TokioCommand::new("git");
        command
            .arg("http-backend")
            .env("GIT_PROJECT_ROOT", &self.root)
            .env("GIT_HTTP_EXPORT_ALL", "1")
            .env("PATH_INFO", path)
            .env("QUERY_STRING", query)
            .env("REQUEST_METHOD", method)
            .env("REMOTE_USER", "oauth2")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null());
        if let Some(content_type) = headers
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
        {
            command.env("CONTENT_TYPE", content_type);
        }
        if let Some(protocol) = headers
            .get("git-protocol")
            .and_then(|value| value.to_str().ok())
        {
            command.env("GIT_PROTOCOL", protocol);
        }
        if !body.is_empty() {
            command.env("CONTENT_LENGTH", body.len().to_string());
        }
        let mut child = command.spawn().expect("git http-backend starts");
        if !body.is_empty() {
            use tokio::io::AsyncWriteExt;
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(&body).await.expect("write request body");
            stdin.shutdown().await.expect("close request body");
        }
        let output = child.wait_with_output().await.expect("backend output");

        // CGI writes headers first, then the body.
        let split = output
            .stdout
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|at| at + 4)
            .unwrap_or(output.stdout.len());
        let (head, body) = output.stdout.split_at(split);
        let mut status = StatusCode::OK;
        let mut out = HeaderMap::new();
        for line in String::from_utf8_lossy(head).lines() {
            if let Some((name, value)) = line.split_once(':') {
                let name = name.trim();
                let value = value.trim();
                if name.eq_ignore_ascii_case("status") {
                    status = value
                        .split(' ')
                        .next()
                        .and_then(|code| code.parse::<u16>().ok())
                        .and_then(|code| StatusCode::from_u16(code).ok())
                        .unwrap_or(StatusCode::OK);
                } else if let (Ok(name), Ok(value)) = (
                    name.parse::<axum::http::HeaderName>(),
                    value.parse::<axum::http::HeaderValue>(),
                ) {
                    out.insert(name, value);
                }
            }
        }
        (status, out, Bytes::from(body.to_vec()))
    }
}

/// Serves a `git http-backend` CGI on an ephemeral port; returns its base URL.
async fn spawn_backend(backend: GitBackend) -> String {
    let backend = Arc::new(backend);
    let app = axum::Router::new()
        .route(
            "/{*path}",
            axum::routing::any(
                |State(backend): State<Arc<GitBackend>>,
                 method: axum::http::Method,
                 uri: axum::http::Uri,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    let path = uri.path().to_owned();
                    let query = uri.query().unwrap_or_default().to_owned();
                    let (status, out, body) = backend
                        .handle(method.as_str(), &path, &query, &headers, body)
                        .await;
                    (status, out, body)
                },
            ),
        )
        .with_state(backend);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://127.0.0.1:{port}")
}

/// A temporary directory removed when the test ends.
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "daimyo-git-{tag}-{}",
            daimyo_types::ids::TaskId::generate()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Runs `git` in `dir`, asserting success, and returns stdout.
async fn git(dir: &Path, args: &[&str]) -> String {
    let output = git_output(dir, args).await;
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

/// Runs `git` in `dir` without asserting, so tests can inspect a failure.
async fn git_output(dir: &Path, args: &[&str]) -> std::process::Output {
    let mut command = TokioCommand::new("git");
    command
        .args(args)
        .current_dir(dir)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let child = command.spawn().expect("git starts");
    tokio::time::timeout(GIT_TIMEOUT, child.wait_with_output())
        .await
        .expect("git did not finish within the timeout")
        .expect("git ran")
}

/// Runs `git` synchronously, for repository setup before the test starts.
fn git_sync(dir: &Path, args: &[&str]) {
    let output = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A running sidecar; dropping it stops the server and waits for its ports.
struct Sidecar {
    shutdown: CancellationToken,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Sidecar {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Starts a sidecar with one git grant of `access` for `repo`.
async fn start_sidecar(upstream: &str, repo: &str, access: GitAccess) -> Sidecar {
    let grants = GrantsFile::new(
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        vec![IssuedGrant::Git {
            name: "plan-artifacts".into(),
            upstream: upstream.parse().unwrap(),
            repo: repo.into(),
            access,
            token: SecretString::new(GIT_TOKEN),
        }],
    );
    let config = SidecarConfig::from_grants(grants).unwrap();
    let shutdown = CancellationToken::new();
    let (tx, rx) = std::sync::mpsc::channel();
    let stop = shutdown.clone();
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _ = tx.send(runtime.block_on(server::serve(config, stop)));
    });
    let url = format!("http://127.0.0.1:{}/readyz", ports::READINESS);
    for _ in 0..400 {
        if let Ok(response) = get(&url).await
            && response == 200
        {
            return Sidecar {
                shutdown,
                thread: Some(thread),
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(rx);
    panic!("sidecar never became ready");
}

/// The status code a plain GET of `url` returns, via `curl`.
async fn get_status(url: &str) -> u16 {
    let body = TokioCommand::new("curl")
        .args(["-s", "-o", "/dev/null", "-w", "%{http_code}", url])
        .output()
        .await
        .expect("curl tasks");
    String::from_utf8_lossy(&body.stdout)
        .trim()
        .parse()
        .unwrap_or(0)
}

/// The `/readyz` status of a starting sidecar, or `None` until it answers.
async fn get(url: &str) -> Result<u16, ()> {
    let status = get_status(url).await;
    if status == 0 { Err(()) } else { Ok(status) }
}

#[tokio::test]
async fn git_clone_and_push_through_the_sidecar_git_proxy() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("clone");
    let backend = GitBackend {
        root: scratch.0.clone(),
    };
    backend.repo("seven30/plan-artifacts");
    let upstream = spawn_backend(backend).await;
    let _sidecar = start_sidecar(&upstream, "seven30/plan-artifacts", GitAccess::Write).await;

    // Clone through the sidecar: the repository has no refs yet.
    let work = scratch.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let clone = git_output(
        &work,
        &[
            "clone",
            &format!("http://127.0.0.1:{}/seven30/plan-artifacts.git", ports::GIT),
            ".",
        ],
    )
    .await;
    assert!(
        clone.status.success(),
        "clone failed: {}",
        String::from_utf8_lossy(&clone.stderr)
    );
    assert!(work.join(".git").is_dir(), "clone produced a work tree");

    git(&work, &["config", "user.email", "agent@daimyo.test"]).await;
    git(&work, &["config", "user.name", "daimyo agent"]).await;
    std::fs::write(work.join("plan.md"), "# shaped\n").unwrap();
    git(&work, &["add", "plan.md"]).await;
    git(&work, &["commit", "-m", "shape the plan"]).await;

    // Push back through the same proxy.
    git(&work, &["push", "origin", "HEAD:refs/heads/main"]).await;

    // The upstream bare repository really has the branch and the commit.
    let upstream_head = git(
        &scratch.0.join("seven30/plan-artifacts.git"),
        &["log", "--format=%s", "-n", "1", "refs/heads/main"],
    )
    .await;
    assert_eq!(upstream_head, "shape the plan");
    let local_head = git(&work, &["rev-parse", "HEAD"]).await;
    assert_eq!(
        git(
            &scratch.0.join("seven30/plan-artifacts.git"),
            &["rev-parse", "refs/heads/main"]
        )
        .await,
        local_head
    );

    // And a second clone through the sidecar sees the pushed content.
    let second = scratch.0.join("second");
    std::fs::create_dir_all(&second).unwrap();
    git(
        &second,
        &[
            "clone",
            &format!("http://127.0.0.1:{}/seven30/plan-artifacts.git", ports::GIT),
            second.to_str().unwrap(),
        ],
    )
    .await;
    assert_eq!(
        std::fs::read_to_string(second.join("plan.md")).unwrap(),
        "# shaped\n"
    );
}

#[tokio::test]
async fn git_proxy_rejects_a_push_through_a_read_grant() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("readonly");
    let backend = GitBackend {
        root: scratch.0.clone(),
    };
    backend.repo("seven30/plan-artifacts");
    let upstream = spawn_backend(backend).await;
    let _sidecar = start_sidecar(&upstream, "seven30/plan-artifacts", GitAccess::Read).await;

    let work = scratch.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let clone = git_output(
        &work,
        &[
            "clone",
            &format!("http://127.0.0.1:{}/seven30/plan-artifacts.git", ports::GIT),
            ".",
        ],
    )
    .await;
    assert!(
        clone.status.success(),
        "clone failed: {}",
        String::from_utf8_lossy(&clone.stderr)
    );

    git(&work, &["config", "user.email", "agent@daimyo.test"]).await;
    git(&work, &["config", "user.name", "daimyo agent"]).await;
    std::fs::write(work.join("plan.md"), "# shaped\n").unwrap();
    git(&work, &["add", "plan.md"]).await;
    git(&work, &["commit", "-m", "shape the plan"]).await;

    let pushed = git_output(&work, &["push", "origin", "HEAD:refs/heads/main"]).await;
    assert!(
        !pushed.status.success(),
        "a read grant must refuse a push: {}",
        String::from_utf8_lossy(&pushed.stderr)
    );
    let stderr = format!(
        "{}{}",
        String::from_utf8_lossy(&pushed.stdout),
        String::from_utf8_lossy(&pushed.stderr)
    );
    assert!(
        stderr.contains("403") || stderr.contains("forbidden") || stderr.contains("denied"),
        "the failure is the sidecar's 403: {stderr}"
    );
}

#[tokio::test]
async fn git_proxy_rejects_paths_outside_the_repository() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("scope");
    let backend = GitBackend {
        root: scratch.0.clone(),
    };
    backend.repo("seven30/plan-artifacts");
    backend.repo("seven30/secret");
    let upstream = spawn_backend(backend).await;
    let _sidecar = start_sidecar(&upstream, "seven30/plan-artifacts", GitAccess::Write).await;

    assert_eq!(
        get_status(&format!(
            "http://127.0.0.1:{}/seven30/secret.git/info/refs?service=git-upload-pack",
            ports::GIT
        ))
        .await,
        403
    );

    // A path inside the granted repository but not a git service is refused too.
    assert_eq!(
        get_status(&format!(
            "http://127.0.0.1:{}/seven30/plan-artifacts.git/HEAD",
            ports::GIT
        ))
        .await,
        403
    );
}

/// §1: `so/*` grants every project under the group, subgroups included.
#[tokio::test]
async fn git_group_grant_clones_and_pushes_into_a_subgroup() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("group");
    let backend = GitBackend {
        root: scratch.0.clone(),
    };
    backend.repo("so/sub/b");
    let upstream = spawn_backend(backend).await;
    let _sidecar = start_sidecar(&upstream, "so/*", GitAccess::Write).await;

    let work = scratch.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let clone = git_output(
        &work,
        &[
            "clone",
            &format!("http://127.0.0.1:{}/so/sub/b.git", ports::GIT),
            ".",
        ],
    )
    .await;
    assert!(
        clone.status.success(),
        "clone failed: {}",
        String::from_utf8_lossy(&clone.stderr)
    );
    assert!(work.join(".git").is_dir(), "clone produced a work tree");

    git(&work, &["config", "user.email", "agent@daimyo.test"]).await;
    git(&work, &["config", "user.name", "daimyo agent"]).await;
    std::fs::write(work.join("plan.md"), "# shaped\n").unwrap();
    git(&work, &["add", "plan.md"]).await;
    git(&work, &["commit", "-m", "shape the plan"]).await;

    git(&work, &["push", "origin", "HEAD:refs/heads/main"]).await;

    let upstream_head = git(
        &scratch.0.join("so/sub/b.git"),
        &["log", "--format=%s", "-n", "1", "refs/heads/main"],
    )
    .await;
    assert_eq!(upstream_head, "shape the plan");
    assert_eq!(
        git(
            &scratch.0.join("so/sub/b.git"),
            &["rev-parse", "refs/heads/main"]
        )
        .await,
        git(&work, &["rev-parse", "HEAD"]).await
    );
}

/// §1: a `so/*` read grant still refuses `git-receive-pack`.
#[tokio::test]
async fn git_group_read_grant_refuses_a_push() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("group-readonly");
    let backend = GitBackend {
        root: scratch.0.clone(),
    };
    backend.repo("so/sub/b");
    let upstream = spawn_backend(backend).await;
    let _sidecar = start_sidecar(&upstream, "so/*", GitAccess::Read).await;

    let work = scratch.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let clone = git_output(
        &work,
        &[
            "clone",
            &format!("http://127.0.0.1:{}/so/sub/b.git", ports::GIT),
            ".",
        ],
    )
    .await;
    assert!(
        clone.status.success(),
        "clone failed: {}",
        String::from_utf8_lossy(&clone.stderr)
    );

    git(&work, &["config", "user.email", "agent@daimyo.test"]).await;
    git(&work, &["config", "user.name", "daimyo agent"]).await;
    std::fs::write(work.join("plan.md"), "# shaped\n").unwrap();
    git(&work, &["add", "plan.md"]).await;
    git(&work, &["commit", "-m", "shape the plan"]).await;

    let pushed = git_output(&work, &["push", "origin", "HEAD:refs/heads/main"]).await;
    assert!(
        !pushed.status.success(),
        "a read grant must refuse a push: {}",
        String::from_utf8_lossy(&pushed.stderr)
    );
    let stderr = format!(
        "{}{}",
        String::from_utf8_lossy(&pushed.stdout),
        String::from_utf8_lossy(&pushed.stderr)
    );
    assert!(
        stderr.contains("403") || stderr.contains("forbidden") || stderr.contains("denied"),
        "the failure is the sidecar's 403: {stderr}"
    );
}

/// §1: `so2` merely shares a prefix with `so`; it is not inside `so/*`.
#[tokio::test]
async fn git_group_grant_refuses_a_repository_outside_the_group() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("group-scope");
    let backend = GitBackend {
        root: scratch.0.clone(),
    };
    backend.repo("so2/a");
    let upstream = spawn_backend(backend).await;
    let _sidecar = start_sidecar(&upstream, "so/*", GitAccess::Write).await;

    assert_eq!(
        get_status(&format!(
            "http://127.0.0.1:{}/so2/a.git/info/refs?service=git-upload-pack",
            ports::GIT
        ))
        .await,
        403
    );

    let work = scratch.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let clone = git_output(
        &work,
        &[
            "clone",
            &format!("http://127.0.0.1:{}/so2/a.git", ports::GIT),
            ".",
        ],
    )
    .await;
    assert!(
        !clone.status.success(),
        "a clone outside the group must be refused"
    );
    let stderr = format!(
        "{}{}",
        String::from_utf8_lossy(&clone.stdout),
        String::from_utf8_lossy(&clone.stderr)
    );
    assert!(
        stderr.contains("403") || stderr.contains("forbidden") || stderr.contains("denied"),
        "the failure is the sidecar's 403: {stderr}"
    );
}
