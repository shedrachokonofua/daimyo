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
        .layer(axum::extract::DefaultBodyLimit::disable())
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
    start_sidecar_scoped(upstream, repo, access, None, None).await
}

async fn start_sidecar_scoped(
    upstream: &str,
    repo: &str,
    access: GitAccess,
    refs: Option<Vec<String>>,
    expected_old_sha: Option<String>,
) -> Sidecar {
    start_sidecar_scoped_with_push_options(upstream, repo, access, refs, expected_old_sha, None)
        .await
}

async fn start_sidecar_scoped_with_push_options(
    upstream: &str,
    repo: &str,
    access: GitAccess,
    refs: Option<Vec<String>>,
    expected_old_sha: Option<String>,
    allow_push_options: Option<bool>,
) -> Sidecar {
    let grants = GrantsFile::new(
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        vec![IssuedGrant::Git {
            name: "plan-artifacts".into(),
            upstream: upstream.parse().unwrap(),
            repo: repo.into(),
            access,
            token: SecretString::new(GIT_TOKEN),
            refs,
            expected_old_sha,
            fast_forward_only: false,
            allow_push_options,
        }],
    );
    let config = SidecarConfig::from_grants(grants).unwrap();
    start_sidecar_config(config).await
}

async fn start_sidecar_config(config: SidecarConfig) -> Sidecar {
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

/// Decision 137 acceptance: push inside granted ref succeeds; push outside,
/// mixed push, and branch deletion are refused without changing any remote ref.
#[tokio::test]
async fn scoped_git_grant_enforces_allowed_refs_on_receive_pack() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("scoped-refs");
    let backend = GitBackend {
        root: scratch.0.clone(),
    };
    backend.repo("seven30/routefit");
    let bare = scratch.0.join("seven30/routefit.git");
    let upstream = spawn_backend(backend).await;
    let allowed_ref = "refs/heads/cicada/v2/action-42";
    let _sidecar = start_sidecar_scoped(
        &upstream,
        "seven30/routefit",
        GitAccess::Write,
        Some(vec![allowed_ref.to_owned()]),
        None,
    )
    .await;

    let work = scratch.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    git(
        &work,
        &[
            "clone",
            &format!("http://127.0.0.1:{}/seven30/routefit.git", ports::GIT),
            ".",
        ],
    )
    .await;
    git(&work, &["config", "user.email", "agent@daimyo.test"]).await;
    git(&work, &["config", "user.name", "daimyo agent"]).await;
    std::fs::write(work.join("fix.txt"), "hello\n").unwrap();
    git(&work, &["add", "fix.txt"]).await;
    git(&work, &["commit", "-m", "initial"]).await;
    let first_sha = git(&work, &["rev-parse", "HEAD"]).await;

    // 1. Push to disallowed ref `main` is refused.
    let denied_main = git_output(&work, &["push", "origin", "HEAD:refs/heads/main"]).await;
    assert!(
        !denied_main.status.success(),
        "push to main must be refused"
    );
    assert!(
        !git_output(&bare, &["show-ref", "--verify", "refs/heads/main"])
            .await
            .status
            .success(),
        "refs/heads/main must not exist on remote"
    );

    // 2. Push to granted ref succeeds.
    git(&work, &["push", "origin", &format!("HEAD:{allowed_ref}")]).await;
    assert_eq!(git(&bare, &["rev-parse", allowed_ref]).await, first_sha);

    // 3. Mixed push (one allowed + one disallowed) is refused atomically.
    std::fs::write(work.join("fix.txt"), "second\n").unwrap();
    git(&work, &["add", "fix.txt"]).await;
    git(&work, &["commit", "-m", "second"]).await;
    let mixed = git_output(
        &work,
        &[
            "push",
            "origin",
            &format!("HEAD:{allowed_ref}"),
            "HEAD:refs/heads/other",
        ],
    )
    .await;
    assert!(!mixed.status.success(), "mixed push must be refused");
    assert_eq!(
        git(&bare, &["rev-parse", allowed_ref]).await,
        first_sha,
        "mixed push must not advance the allowed ref either"
    );

    // 4. Deletion of the allowed ref is refused.
    let delete = git_output(&work, &["push", "origin", &format!(":{allowed_ref}")]).await;
    assert!(
        !delete.status.success(),
        "deleting a scoped ref must be refused"
    );
    assert_eq!(git(&bare, &["rev-parse", allowed_ref]).await, first_sha);
}

/// Live revocation acceptance: once `install-grants` removes the Git grant,
/// the very next push is refused and `/drain-status` reflects the new digest.
#[tokio::test]
async fn push_after_live_grant_revoke_is_refused() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("revoke-git");
    let backend = GitBackend {
        root: scratch.0.clone(),
    };
    backend.repo("seven30/routefit");
    let upstream = spawn_backend(backend).await;

    let mounted_path = scratch.0.join("mounted-grants.json");
    let live_dir = scratch.0.join("live");
    let live_path = live_dir.join("grants.json");
    let workload =
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap());
    let initial = GrantsFile::new(
        workload.clone(),
        vec![IssuedGrant::Git {
            name: "repo".into(),
            upstream: upstream.parse().unwrap(),
            repo: "seven30/routefit".into(),
            access: GitAccess::Write,
            token: SecretString::new(GIT_TOKEN),
            refs: Some(vec!["refs/heads/cicada/action-99".into()]),
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: None,
        }],
    );
    let initial_bytes = serde_json::to_vec(&initial).unwrap();
    std::fs::write(&mounted_path, &initial_bytes).unwrap();
    let mut config = SidecarConfig::from_grants_at(mounted_path.clone(), initial).unwrap();
    config.live_path = Some(live_path);
    let _sidecar = start_sidecar_config(config).await;

    let work = scratch.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    git(
        &work,
        &[
            "clone",
            &format!("http://127.0.0.1:{}/seven30/routefit.git", ports::GIT),
            ".",
        ],
    )
    .await;
    git(&work, &["config", "user.email", "agent@daimyo.test"]).await;
    git(&work, &["config", "user.name", "daimyo agent"]).await;
    std::fs::write(work.join("a.txt"), "one\n").unwrap();
    git(&work, &["add", "a.txt"]).await;
    git(&work, &["commit", "-m", "one"]).await;
    git(
        &work,
        &["push", "origin", "HEAD:refs/heads/cicada/action-99"],
    )
    .await;

    // Revoke grants live via install-grants with an explicitly revoked grant list.
    let revoked = GrantsFile::revoked(workload);
    let revoked_bytes = serde_json::to_vec(&revoked).unwrap();
    let expected_sha = crate::install_grants::sha256_hex(&initial_bytes);
    crate::install_grants::install(&revoked_bytes, &expected_sha, &mounted_path, &live_dir)
        .expect("install revoked grants");

    // `/drain-status` reports the new grants digest and 0 in-flight writes.
    let status_out = TokioCommand::new("curl")
        .args([
            "-fsS",
            &format!("http://127.0.0.1:{}/drain-status", ports::READINESS),
        ])
        .output()
        .await
        .expect("curl drain-status");
    assert!(status_out.status.success());
    let status_json: serde_json::Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(
        status_json["grantsSha256"],
        crate::install_grants::sha256_hex(&revoked_bytes)
    );
    assert_eq!(status_json["inFlightGitWrites"], 0);
    assert_eq!(status_json["scopedGitWrites"], true);

    // Next push must be refused immediately.
    std::fs::write(work.join("a.txt"), "two\n").unwrap();
    git(&work, &["add", "a.txt"]).await;
    git(&work, &["commit", "-m", "two"]).await;
    let after_revoke = git_output(
        &work,
        &["push", "origin", "HEAD:refs/heads/cicada/action-99"],
    )
    .await;
    assert!(
        !after_revoke.status.success(),
        "push after grant revoke must be refused"
    );
}

#[tokio::test]
async fn non_revoked_reload_preserves_startup_listener_on_missing_port_grant() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("reload-renewal");
    let backend = GitBackend {
        root: scratch.0.clone(),
    };
    backend.repo("seven30/routefit");
    let upstream = spawn_backend(backend).await;

    let mounted_dir = scratch.0.join("mounted");
    let live_dir = scratch.0.join("live");
    std::fs::create_dir_all(&mounted_dir).unwrap();
    let mounted_path = mounted_dir.join("grants.json");
    let live_path = live_dir.join("grants.json");

    let workload = daimyo_types::workload::Workload::Task(daimyo_types::ids::TaskId::generate());
    let initial = GrantsFile::new(
        workload.clone(),
        vec![IssuedGrant::Git {
            name: "repo".to_owned(),
            upstream: url::Url::parse(&upstream).unwrap(),
            repo: "seven30/routefit".to_owned(),
            access: GitAccess::Write,
            token: SecretString::new("tok-initial".to_owned()),
            refs: None,
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: None,
        }],
    );
    let initial_bytes = serde_json::to_vec(&initial).unwrap();
    std::fs::write(&mounted_path, &initial_bytes).unwrap();
    let mut config = SidecarConfig::from_grants_at(mounted_path.clone(), initial).unwrap();
    config.live_path = Some(live_path);
    let _sidecar = start_sidecar_config(config).await;

    // A non-revoked reload (revoked=false) where the git grant is absent preserves
    // the startup listener (matching origin/main renewal behavior: the route still
    // matches instead of returning 403/404 from an emptied listener).
    let partial_renewal = GrantsFile::new(workload.clone(), Vec::new());
    let renewal_bytes = serde_json::to_vec(&partial_renewal).unwrap();
    let expected_sha = crate::install_grants::sha256_hex(&initial_bytes);
    crate::install_grants::install(&renewal_bytes, &expected_sha, &mounted_path, &live_dir)
        .expect("install non-revoked reload");

    let info_url = format!(
        "http://127.0.0.1:{}/seven30/routefit.git/info/refs?service=git-upload-pack",
        ports::GIT
    );
    let resp_renewal = TokioCommand::new("curl")
        .args(["-sS", "-o", "/dev/null", "-w", "%{http_code}", &info_url])
        .output()
        .await
        .expect("curl under non-revoked reload");
    let code_renewal = String::from_utf8_lossy(&resp_renewal.stdout);
    assert_ne!(
        code_renewal, "403",
        "non-revoked reload must keep startup listener routes (got HTTP {code_renewal})"
    );
    assert_ne!(
        code_renewal, "404",
        "non-revoked reload must keep startup listener routes (got HTTP {code_renewal})"
    );

    // An explicitly revoked reload (revoked=true) drops every route on that port.
    let revoked = GrantsFile::revoked(workload);
    let revoked_bytes = serde_json::to_vec(&revoked).unwrap();
    let renewal_sha = crate::install_grants::sha256_hex(&renewal_bytes);
    crate::install_grants::install(&revoked_bytes, &renewal_sha, &mounted_path, &live_dir)
        .expect("install revoked reload");

    let resp_revoked = TokioCommand::new("curl")
        .args(["-sS", "-o", "/dev/null", "-w", "%{http_code}", &info_url])
        .output()
        .await
        .expect("curl under revoked reload");
    let code_revoked = String::from_utf8_lossy(&resp_revoked.stdout);
    assert!(
        code_revoked == "403" || code_revoked == "404",
        "revoked reload must drop listener routes (got HTTP {code_revoked})"
    );
}

/// 1.7 (`RVG1` + `RVG2`): large (> http.postBuffer) and shallow (`--depth 1`)
/// pushes to a granted ref must stream and succeed, while pushes to disallowed
/// refs remain refused.
#[tokio::test]
async fn scoped_git_grant_streams_large_and_shallow_pushes() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("scoped-large-shallow");
    let backend = GitBackend {
        root: scratch.0.clone(),
    };
    backend.repo("seven30/routefit");
    let upstream = spawn_backend(backend).await;
    let allowed_ref = "refs/heads/cicada/v2/action-42";
    let _sidecar = start_sidecar_scoped(
        &upstream,
        "seven30/routefit",
        GitAccess::Write,
        Some(vec![allowed_ref.to_owned()]),
        None,
    )
    .await;

    let url = format!("http://127.0.0.1:{}/seven30/routefit.git", ports::GIT);
    let work = scratch.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    git(&work, &["clone", &url, "."]).await;
    git(&work, &["config", "user.email", "a@d.test"]).await;
    git(&work, &["config", "user.name", "a"]).await;
    for i in 0..3 {
        std::fs::write(work.join("f.txt"), format!("{i}\n")).unwrap();
        git(&work, &["add", "f.txt"]).await;
        git(&work, &["commit", "-m", &format!("c{i}")]).await;
    }
    let small = git_output(&work, &["push", "origin", &format!("HEAD:{allowed_ref}")]).await;
    assert!(
        small.status.success(),
        "small push failed: {}",
        String::from_utf8_lossy(&small.stderr)
    );

    // 3 MiB incompressible blob -> pack > http.postBuffer (1 MiB), triggering git's `0000` probe + chunked pack.
    let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut blob = Vec::with_capacity(3 << 20);
    while blob.len() < (3 << 20) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        blob.extend_from_slice(&x.to_le_bytes());
    }
    std::fs::write(work.join("big.bin"), &blob).unwrap();
    git(&work, &["add", "big.bin"]).await;
    git(&work, &["commit", "-m", "big"]).await;
    let big = git_output(&work, &["push", "origin", &format!("HEAD:{allowed_ref}")]).await;
    assert!(
        big.status.success(),
        "3 MiB push to granted ref must succeed: {}",
        String::from_utf8_lossy(&big.stderr)
    );

    // Large push to a disallowed ref must still be refused.
    let big_disallowed = git_output(&work, &["push", "origin", "HEAD:refs/heads/main"]).await;
    assert!(
        !big_disallowed.status.success(),
        "large push to disallowed ref must be refused"
    );

    // Shallow `--depth 1` clone sends `shallow <oid>` pkt-lines before ref updates.
    let shallow = scratch.0.join("shallow");
    std::fs::create_dir_all(&shallow).unwrap();
    let cl = git_output(
        &shallow,
        &[
            "clone",
            "--depth",
            "1",
            "--branch",
            "cicada/v2/action-42",
            &url,
            ".",
        ],
    )
    .await;
    assert!(
        cl.status.success(),
        "shallow clone failed: {}",
        String::from_utf8_lossy(&cl.stderr)
    );
    git(&shallow, &["config", "user.email", "a@d.test"]).await;
    git(&shallow, &["config", "user.name", "a"]).await;
    std::fs::write(shallow.join("s.txt"), "s\n").unwrap();
    git(&shallow, &["add", "s.txt"]).await;
    git(&shallow, &["commit", "-m", "from shallow"]).await;
    let sp = git_output(
        &shallow,
        &["push", "origin", &format!("HEAD:{allowed_ref}")],
    )
    .await;
    assert!(
        sp.status.success(),
        "push from shallow clone to granted ref must succeed: {}",
        String::from_utf8_lossy(&sp.stderr)
    );

    // Shallow push to disallowed ref must still be refused.
    let sp_bad = git_output(&shallow, &["push", "origin", "HEAD:refs/heads/main"]).await;
    assert!(
        !sp_bad.status.success(),
        "shallow push to disallowed ref must be refused"
    );
}

/// 1.6: `/drain-status` must report `inFlightGitWrites >= 1` until the upstream
/// `git-receive-pack` response body has finished streaming, not merely until
/// response headers arrive.
#[tokio::test]
async fn drain_status_stays_nonzero_while_receive_pack_response_body_streams() {
    use http_body_util::StreamBody;
    use hyper::body::Frame;

    let _server = SERVER.lock().await;
    let headers_sent = Arc::new(tokio::sync::Notify::new());
    let finish_body = Arc::new(tokio::sync::Notify::new());
    let headers_tx = Arc::clone(&headers_sent);
    let finish_rx = Arc::clone(&finish_body);

    let app = axum::Router::new().route(
        "/seven30/routefit.git/git-receive-pack",
        axum::routing::post(move || {
            let headers_tx = Arc::clone(&headers_tx);
            let finish_rx = Arc::clone(&finish_rx);
            async move {
                let (tx, rx) =
                    tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(2);
                tokio::spawn(async move {
                    let _ = tx
                        .send(Ok(Frame::data(Bytes::from_static(b"000eunpack ok\n"))))
                        .await;
                    headers_tx.notify_one();
                    finish_rx.notified().await;
                    let _ = tx.send(Ok(Frame::data(Bytes::from_static(b"0000")))).await;
                });
                let stream = futures_util::stream::unfold(rx, |mut rx| async move {
                    rx.recv().await.map(|item| (item, rx))
                });
                http::Response::builder()
                    .status(http::StatusCode::OK)
                    .header("content-type", "application/x-git-receive-pack-result")
                    .body(axum::body::Body::new(StreamBody::new(stream)))
                    .unwrap()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let upstream_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let upstream_url = format!("http://{addr}");

    let _sidecar = start_sidecar_scoped(
        &upstream_url,
        "seven30/routefit",
        GitAccess::Write,
        Some(vec!["refs/heads/cicada/action-1".to_owned()]),
        None,
    )
    .await;

    // Send a valid scoped receive-pack push; response headers arrive immediately
    // while the response body remains open until `finish_body` is notified.
    let line = "0000000000000000000000000000000000000000 1111111111111111111111111111111111111111 refs/heads/cicada/action-1\0report-status\n";
    let mut push_body = format!("{:04x}", line.len() + 4).into_bytes();
    push_body.extend_from_slice(line.as_bytes());
    push_body.extend_from_slice(b"0000PACKdummy");

    let client = reqwest::Client::new();
    let resp = client
        .post(format!(
            "http://127.0.0.1:{}/seven30/routefit.git/git-receive-pack",
            ports::GIT
        ))
        .body(push_body)
        .send()
        .await
        .expect("headers received");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    headers_sent.notified().await;

    // Headers have arrived, body is still streaming -> inFlightGitWrites MUST be 1!
    let mid: serde_json::Value = client
        .get(format!(
            "http://127.0.0.1:{}/drain-status",
            ports::READINESS
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        mid["inFlightGitWrites"], 1,
        "inFlightGitWrites must remain 1 while receive-pack response body is streaming"
    );

    // Finish the response body and drain it on the client -> counter drops to 0.
    finish_body.notify_one();
    let _body_bytes = resp.bytes().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let done: serde_json::Value = client
        .get(format!(
            "http://127.0.0.1:{}/drain-status",
            ports::READINESS
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(done["inFlightGitWrites"], 0);
    upstream_task.abort();
}

/// R2 §2.3: a `git-receive-pack` push that stalls mid-command-block across live
/// grant revocation MUST be refused with 403 before applying credentials or
/// forwarding upstream!
#[tokio::test]
async fn stalled_push_across_live_revocation_is_refused_before_forwarding() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("stalled-revoke");
    let upstream_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits_handler = Arc::clone(&upstream_hits);

    let app = axum::Router::new().route(
        "/seven30/routefit.git/git-receive-pack",
        axum::routing::post(move || {
            let hits = Arc::clone(&hits_handler);
            async move {
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (StatusCode::OK, "0000")
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let upstream_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mounted_path = scratch.0.join("mounted-grants.json");
    let live_dir = scratch.0.join("live");
    let live_path = live_dir.join("grants.json");
    let workload =
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FB0".parse().unwrap());
    let initial = GrantsFile::new(
        workload.clone(),
        vec![IssuedGrant::Git {
            name: "repo".into(),
            upstream: format!("http://{addr}").parse().unwrap(),
            repo: "seven30/routefit".into(),
            access: GitAccess::Write,
            token: SecretString::new(GIT_TOKEN),
            refs: Some(vec!["refs/heads/cicada/action-stalled".into()]),
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: None,
        }],
    );
    let initial_bytes = serde_json::to_vec(&initial).unwrap();
    std::fs::write(&mounted_path, &initial_bytes).unwrap();
    let mut config = SidecarConfig::from_grants_at(mounted_path.clone(), initial).unwrap();
    config.live_path = Some(live_path);
    let _sidecar = start_sidecar_config(config).await;

    // Open a streaming chunked POST and send ONLY half the command pkt-line so
    // the proxy stalls inside its command-block read loop.
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(4);
    let line = "0000000000000000000000000000000000000000 1111111111111111111111111111111111111111 refs/heads/cicada/action-stalled\0report-status\n";
    let mut full = format!("{:04x}", line.len() + 4).into_bytes();
    full.extend_from_slice(line.as_bytes());
    full.extend_from_slice(b"0000PACKdummy");
    let mid = 16;
    let first_half = bytes::Bytes::copy_from_slice(&full[..mid]);
    let second_half = bytes::Bytes::copy_from_slice(&full[mid..]);

    let body_stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    let client = reqwest::Client::new();
    let req_fut = tokio::spawn(async move {
        client
            .post(format!(
                "http://127.0.0.1:{}/seven30/routefit.git/git-receive-pack",
                ports::GIT
            ))
            .body(reqwest::Body::wrap_stream(body_stream))
            .send()
            .await
            .expect("response received")
    });

    tx.send(Ok(first_half)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Revoke grants live WHILE the request is stalled mid-command-block!
    let revoked = GrantsFile::revoked(workload);
    let revoked_bytes = serde_json::to_vec(&revoked).unwrap();
    let expected_sha = crate::install_grants::sha256_hex(&initial_bytes);
    crate::install_grants::install(&revoked_bytes, &expected_sha, &mounted_path, &live_dir)
        .expect("install revoked grants");
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Unstall the push body (may already be closed if grants watch aborted it
    // early) -> proxy MUST refuse with 403 and never forward upstream!
    let _ = tx.send(Ok(second_half)).await;
    drop(tx);

    let resp = req_fut.await.unwrap();
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::FORBIDDEN,
        "stalled push across live revocation must be refused with 403"
    );
    assert_eq!(
        upstream_hits.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "revoked stalled push must NEVER be forwarded upstream"
    );
    upstream_task.abort();
}

/// R3 G2: a `git-receive-pack` push that stalls INSIDE THE PACKFILE (after the
/// command block has been validated and forwarding began) across live revocation
/// MUST abort mid-stream so upstream NEVER receives a complete push — for BOTH
/// scoped AND unscoped Git write grants!
#[tokio::test]
async fn stalled_packfile_across_live_revocation_aborts_scoped_and_unscoped_pushes() {
    let _server = SERVER.lock().await;

    for (label, refs) in [
        (
            "scoped",
            Some(vec!["refs/heads/cicada/pack-stall".to_owned()]),
        ),
        ("unscoped", None),
    ] {
        let scratch = TempDir::new(&format!("packfile-revoke-{label}"));
        let completed_pushes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let received_first_chunk = Arc::new(tokio::sync::Notify::new());
        let completed_srv = Arc::clone(&completed_pushes);
        let first_chunk_srv = Arc::clone(&received_first_chunk);

        let app = axum::Router::new().route(
            "/seven30/routefit.git/git-receive-pack",
            axum::routing::post(move |req: axum::extract::Request| {
                let completed = Arc::clone(&completed_srv);
                let first_chunk = Arc::clone(&first_chunk_srv);
                async move {
                    use http_body_util::BodyExt;
                    let mut body = req.into_body();
                    let mut saw_any = false;
                    while let Some(frame_res) = body.frame().await {
                        match frame_res {
                            Ok(frame) => {
                                if frame.data_ref().is_some_and(|d| !d.is_empty()) && !saw_any {
                                    saw_any = true;
                                    first_chunk.notify_one();
                                }
                            }
                            Err(_) => {
                                return (StatusCode::BAD_REQUEST, "aborted");
                            }
                        }
                    }
                    completed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    (StatusCode::OK, "0000")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mounted_path = scratch.0.join("mounted-grants.json");
        let live_dir = scratch.0.join("live");
        let live_path = live_dir.join("grants.json");
        let workload =
            daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FB1".parse().unwrap());
        let initial = GrantsFile::new(
            workload.clone(),
            vec![IssuedGrant::Git {
                name: "repo".into(),
                upstream: format!("http://{addr}").parse().unwrap(),
                repo: "seven30/routefit".into(),
                access: GitAccess::Write,
                token: SecretString::new(GIT_TOKEN),
                refs,
                expected_old_sha: None,
                fast_forward_only: false,
                allow_push_options: None,
            }],
        );
        let initial_bytes = serde_json::to_vec(&initial).unwrap();
        std::fs::write(&mounted_path, &initial_bytes).unwrap();
        let mut config = SidecarConfig::from_grants_at(mounted_path.clone(), initial).unwrap();
        config.live_path = Some(live_path);
        let _sidecar = start_sidecar_config(config).await;

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(4);
        let line = "0000000000000000000000000000000000000000 1111111111111111111111111111111111111111 refs/heads/cicada/pack-stall\0report-status\n";
        let mut cmd_and_pack_head = format!("{:04x}", line.len() + 4).into_bytes();
        cmd_and_pack_head.extend_from_slice(line.as_bytes());
        cmd_and_pack_head.extend_from_slice(b"0000PACK\x00\x00\x00\x02");

        let body_stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let client = reqwest::Client::new();
        let req_fut = tokio::spawn(async move {
            client
                .post(format!(
                    "http://127.0.0.1:{}/seven30/routefit.git/git-receive-pack",
                    ports::GIT
                ))
                .body(reqwest::Body::wrap_stream(body_stream))
                .send()
                .await
        });

        tx.send(Ok(bytes::Bytes::from(cmd_and_pack_head)))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), received_first_chunk.notified())
            .await
            .expect("upstream received command block + packfile head");

        // Revoke grants live WHILE the client is stalled inside the packfile!
        let revoked = GrantsFile::revoked(workload);
        let revoked_bytes = serde_json::to_vec(&revoked).unwrap();
        let expected_sha = crate::install_grants::sha256_hex(&initial_bytes);
        crate::install_grants::install(&revoked_bytes, &expected_sha, &mounted_path, &live_dir)
            .expect("install revoked grants");

        // Verify one-way revocation latch: attempting to install non-revoked
        // grants over the revoked file MUST be refused!
        let revoked_sha = crate::install_grants::sha256_hex(&revoked_bytes);
        assert!(
            crate::install_grants::install(&initial_bytes, &revoked_sha, &mounted_path, &live_dir)
                .is_err(),
            "sidecar install-grants must refuse overwriting a revoked grants file"
        );

        let _ = tx
            .send(Ok(bytes::Bytes::from_static(b"pack-body-tail")))
            .await;
        drop(tx);

        let res = tokio::time::timeout(Duration::from_secs(5), req_fut)
            .await
            .expect("request finished")
            .unwrap();
        if let Ok(resp) = res {
            assert_eq!(
                resp.status(),
                reqwest::StatusCode::FORBIDDEN,
                "{label} packfile stall across revocation must return 403, got {}",
                resp.status()
            );
        }
        assert_eq!(
            completed_pushes.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "{label} packfile stalled across live revocation must NEVER complete at upstream"
        );
        upstream_task.abort();
    }
}

/// R3 Follow-up 2: a `git-receive-pack` push that stalls (either mid-command-block
/// or mid-packfile, scoped or unscoped) and NEVER sends another byte or closes its
/// write half MUST abort immediately on the grants watch, return 403, and drop
/// `/drain-status` (`inFlightGitWrites`) to 0 so `--wait-drain` never hangs.
#[tokio::test]
async fn stalled_push_that_never_resumes_aborts_and_drains_on_grants_watch() {
    let _server = SERVER.lock().await;

    for (label, refs, send_full_cmd_block) in [
        (
            "scoped-cmd-block",
            Some(vec!["refs/heads/cicada/never-resumes".to_owned()]),
            false,
        ),
        (
            "scoped-packfile",
            Some(vec!["refs/heads/cicada/never-resumes".to_owned()]),
            true,
        ),
        ("unscoped-packfile", None, true),
    ] {
        let scratch = TempDir::new(&format!("never-resume-{label}"));
        let app = axum::Router::new().route(
            "/seven30/routefit.git/git-receive-pack",
            axum::routing::post(move |req: axum::extract::Request| async move {
                use http_body_util::BodyExt;
                let mut body = req.into_body();
                while let Some(frame_res) = body.frame().await {
                    if frame_res.is_err() {
                        return (StatusCode::BAD_REQUEST, "aborted");
                    }
                }
                (StatusCode::OK, "0000")
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mounted_path = scratch.0.join("mounted-grants.json");
        let live_dir = scratch.0.join("live");
        let live_path = live_dir.join("grants.json");
        let workload =
            daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FB2".parse().unwrap());
        let initial = GrantsFile::new(
            workload.clone(),
            vec![IssuedGrant::Git {
                name: "repo".into(),
                upstream: format!("http://{addr}").parse().unwrap(),
                repo: "seven30/routefit".into(),
                access: GitAccess::Write,
                token: SecretString::new(GIT_TOKEN),
                refs,
                expected_old_sha: None,
                fast_forward_only: false,
                allow_push_options: None,
            }],
        );
        let initial_bytes = serde_json::to_vec(&initial).unwrap();
        std::fs::write(&mounted_path, &initial_bytes).unwrap();
        let mut config = SidecarConfig::from_grants_at(mounted_path.clone(), initial).unwrap();
        config.live_path = Some(live_path);
        let _sidecar = start_sidecar_config(config).await;

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(4);
        let line = "0000000000000000000000000000000000000000 1111111111111111111111111111111111111111 refs/heads/cicada/never-resumes\0report-status\n";
        let initial_chunk = if send_full_cmd_block {
            let mut buf = format!("{:04x}", line.len() + 4).into_bytes();
            buf.extend_from_slice(line.as_bytes());
            buf.extend_from_slice(b"0000PACK\x00\x00\x00\x02");
            buf
        } else {
            // Partial command block (no `0000` flush yet).
            let mut buf = format!("{:04x}", line.len() + 4).into_bytes();
            buf.extend_from_slice(&line.as_bytes()[..24]);
            buf
        };

        let body_stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let client = reqwest::Client::new();
        let req_fut = tokio::spawn({
            let client = client.clone();
            async move {
                client
                    .post(format!(
                        "http://127.0.0.1:{}/seven30/routefit.git/git-receive-pack",
                        ports::GIT
                    ))
                    .body(reqwest::Body::wrap_stream(body_stream))
                    .send()
                    .await
            }
        });

        tx.send(Ok(bytes::Bytes::from(initial_chunk)))
            .await
            .unwrap();

        // Confirm `/drain-status` observes the stalled in-flight Git write (`1`).
        let drain_url = format!("http://127.0.0.1:{}/drain-status", ports::READINESS);
        let seen_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let status: serde_json::Value = client
                .get(&drain_url)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if status["inFlightGitWrites"].as_u64() == Some(1) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < seen_deadline,
                "{label}: /drain-status never showed inFlightGitWrites=1: {status}"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        // Revoke grants live WITHOUT sending another byte or dropping `tx`!
        let revoked = GrantsFile::revoked(workload);
        let revoked_bytes = serde_json::to_vec(&revoked).unwrap();
        let expected_sha = crate::install_grants::sha256_hex(&initial_bytes);
        crate::install_grants::install(&revoked_bytes, &expected_sha, &mounted_path, &live_dir)
            .expect("install revoked grants");

        // `/drain-status` must drop to 0 promptly while `tx` is STILL held open!
        let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let status: serde_json::Value = client
                .get(&drain_url)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if status["inFlightGitWrites"].as_u64() == Some(0) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < drain_deadline,
                "{label}: stalled push did not drain on grants watch: {status}"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        let resp = tokio::time::timeout(Duration::from_secs(3), req_fut)
            .await
            .expect("stalled request aborted promptly on grants watch")
            .unwrap()
            .expect("HTTP response returned");
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::FORBIDDEN,
            "{label}: stalled push must receive 403 on live revocation, got {}",
            resp.status()
        );
        drop(tx);
        upstream_task.abort();
    }
}

#[tokio::test]
async fn allow_push_options_is_enforced_by_sidecar_receive_pack() {
    let _server = SERVER.lock().await;
    let scratch = TempDir::new("push-options");
    let backend = GitBackend {
        root: scratch.0.clone(),
    };
    backend.repo("seven30/routefit");
    let bare = scratch.0.join("seven30/routefit.git");
    git(&bare, &["config", "receive.advertisePushOptions", "true"]).await;
    let upstream = spawn_backend(backend).await;

    let work = scratch.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let sidecar = start_sidecar_scoped_with_push_options(
        &upstream,
        "seven30/routefit",
        GitAccess::Write,
        None,
        None,
        Some(false),
    )
    .await;

    git(
        &work,
        &[
            "clone",
            &format!("http://127.0.0.1:{}/seven30/routefit.git", ports::GIT),
            ".",
        ],
    )
    .await;
    git(&work, &["config", "user.email", "agent@daimyo.test"]).await;
    git(&work, &["config", "user.name", "daimyo agent"]).await;
    std::fs::write(work.join("fix.txt"), "first\n").unwrap();
    git(&work, &["add", "fix.txt"]).await;
    git(&work, &["commit", "-m", "first"]).await;
    let first_sha = git(&work, &["rev-parse", "HEAD"]).await;

    // 1. Normal push without push-options succeeds when allowPushOptions=false.
    git(&work, &["push", "origin", "HEAD:refs/heads/cicada/a-1"]).await;
    assert_eq!(
        git(&bare, &["rev-parse", "refs/heads/cicada/a-1"]).await,
        first_sha
    );

    // 2. Real git push with -o merge_request.create=true is refused without advancing the ref.
    std::fs::write(work.join("fix.txt"), "second\n").unwrap();
    git(&work, &["add", "fix.txt"]).await;
    git(&work, &["commit", "-m", "second"]).await;
    let denied = git_output(
        &work,
        &[
            "push",
            "-o",
            "merge_request.create=true",
            "origin",
            "HEAD:refs/heads/cicada/a-1",
        ],
    )
    .await;
    assert!(
        !denied.status.success(),
        "push with -o must be refused when allowPushOptions=false"
    );
    assert_eq!(
        git(&bare, &["rev-parse", "refs/heads/cicada/a-1"]).await,
        first_sha
    );

    // 3. Raw git-receive-pack POST requesting push-options returns 403 with exact detail.
    let second_sha = git(&work, &["rev-parse", "HEAD"]).await;
    let line =
        format!("{first_sha} {second_sha} refs/heads/cicada/a-1\0report-status push-options\n");
    let opt = b"merge_request.create=true\n";
    let mut raw = format!("{:04x}{line}", line.len() + 4).into_bytes();
    raw.extend_from_slice(b"0000");
    raw.extend_from_slice(format!("{:04x}", opt.len() + 4).as_bytes());
    raw.extend_from_slice(opt);
    raw.extend_from_slice(b"0000PACKdummy");
    let resp = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{}/seven30/routefit.git/git-receive-pack",
            ports::GIT
        ))
        .header("content-type", "application/x-git-receive-pack-request")
        .body(raw)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("git push refused: push options are not allowed on this grant"),
        "{body}"
    );
    drop(sidecar);

    // 4. Default (None) and explicit true allow push options.
    for allow in [None, Some(true)] {
        let sidecar = start_sidecar_scoped_with_push_options(
            &upstream,
            "seven30/routefit",
            GitAccess::Write,
            None,
            None,
            allow,
        )
        .await;
        let msg = if allow.is_some() { "true" } else { "default" };
        std::fs::write(work.join("fix.txt"), format!("{msg}\n")).unwrap();
        git(&work, &["add", "fix.txt"]).await;
        git(&work, &["commit", "-m", msg]).await;
        let sha = git(&work, &["rev-parse", "HEAD"]).await;
        git(
            &work,
            &[
                "push",
                "-o",
                "merge_request.create=true",
                "origin",
                "HEAD:refs/heads/cicada/a-1",
            ],
        )
        .await;
        assert_eq!(
            git(&bare, &["rev-parse", "refs/heads/cicada/a-1"]).await,
            sha
        );
        drop(sidecar);
    }
}
