//! The server git proxy against a real `git` client and a real
//! `git http-backend` upstream (§10.3).
//!
//! Every test runs `git` with only the environment a sandbox exec would
//! get from [`GitExecEnv`] (plus a scratch `HOME`), so these exercise the
//! exec-scoped token, the `/v1/git/` route rules, the scoped-ref and
//! `expectedOldSha` push checks, the lease fence, and the upstream
//! credential the proxy injects in the sandbox's place.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use chrono::{TimeDelta, Utc};
use daimyo_api::git_proxy::{
    GitExecEnv, GitGrantSource, GitProxy, LeaseFence, git_config_env_with_grants, git_proxy_base,
    listener_router,
};
use daimyo_identity::{
    Authenticator, GitFenceClaim, LocalSigner, Signer, TaskTokenIssuer, TaskTokenVerifier,
};
use daimyo_sandbox::{ExecEnv, ExecEnvContext, ExecFence, ExecRequest, exec_command};
use daimyo_types::crd::GitAccess;
use daimyo_types::grants::{IssuedGrant, SecretString};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, SessionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
use daimyo_types::workload::Workload;
use tokio::process::Command as TokioCommand;
use url::Url;

/// The forge credential only the proxy holds.
const UPSTREAM_TOKEN: &str = "glpat-upstream-only-secret";

/// How long any one `git` invocation may take before the test fails.
const GIT_TIMEOUT: Duration = Duration::from_secs(60);

fn org() -> OrgName {
    OrgName::new("seven30").unwrap()
}

fn issuer_base() -> Url {
    Url::parse("https://daimyo.example").unwrap()
}

fn session_principal() -> Principal {
    Principal::Workload {
        trust: Default::default(),
        org: org(),
        project: ProjectName::new("marrow").unwrap(),
        agent: AgentName::new("coder").unwrap(),
        workload: Workload::Session(SessionId::generate()),
        revision: RevisionId::new("r-1").unwrap(),
        act: None,
        swarm: None,
    }
}

/// A `git http-backend` speaking CGI over HTTP, backed by `root/<repo>.git`,
/// that demands the proxy's injected Basic credential and records what the
/// proxy sent it.
struct GitBackend {
    root: PathBuf,
    seen: Mutex<Vec<HeaderMap>>,
}

impl GitBackend {
    fn repo(&self, repo: &str) -> PathBuf {
        let path = self.root.join(format!("{repo}.git"));
        std::fs::create_dir_all(&path).unwrap();
        git_sync(&path, &["init", "--bare", "--initial-branch=main"]);
        git_sync(&path, &["config", "http.receivepack", "true"]);
        git_sync(&path, &["config", "http.uploadpack", "true"]);
        path
    }

    async fn handle(
        &self,
        method: &str,
        path: &str,
        query: &str,
        headers: &HeaderMap,
        body: Bytes,
    ) -> (StatusCode, HeaderMap, Bytes) {
        self.seen.lock().unwrap().push(headers.clone());
        let expected = format!(
            "Basic {}",
            base64_encode(format!("oauth2:{UPSTREAM_TOKEN}").as_bytes())
        );
        let authorization = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok());
        if authorization != Some(expected.as_str()) {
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
        if let Some(value) = headers
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
        {
            command.env("CONTENT_TYPE", value);
        }
        if let Some(value) = headers
            .get("git-protocol")
            .and_then(|value| value.to_str().ok())
        {
            command.env("GIT_PROTOCOL", value);
        }
        if let Some(value) = headers
            .get(axum::http::header::CONTENT_ENCODING)
            .and_then(|value| value.to_str().ok())
        {
            command.env("HTTP_CONTENT_ENCODING", value);
        }
        command.env("CONTENT_LENGTH", body.len().to_string());
        let mut child = command.spawn().expect("git http-backend starts");
        {
            use tokio::io::AsyncWriteExt;
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(&body).await.expect("write request body");
            stdin.shutdown().await.expect("close request body");
        }
        let output = child.wait_with_output().await.expect("backend output");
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
                let (name, value) = (name.trim(), value.trim());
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

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

async fn serve(app: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://127.0.0.1:{port}")
}

async fn spawn_backend(backend: Arc<GitBackend>) -> String {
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
                    backend
                        .handle(method.as_str(), &path, &query, &headers, body)
                        .await
                },
            ),
        )
        .layer(axum::extract::DefaultBodyLimit::disable())
        .with_state(backend);
    serve(app).await
}

/// The grants a test hands its workload; swapped mid-test to revoke.
#[derive(Default)]
struct StaticGrants {
    by_sub: Mutex<std::collections::HashMap<String, Vec<IssuedGrant>>>,
}

impl StaticGrants {
    fn set(&self, principal: &Principal, grants: Vec<IssuedGrant>) {
        self.by_sub.lock().unwrap().insert(principal.sub(), grants);
    }
}

#[async_trait]
impl GitGrantSource for StaticGrants {
    async fn git_grants(&self, principal: &Principal) -> Result<Vec<IssuedGrant>, Problem> {
        Ok(self
            .by_sub
            .lock()
            .unwrap()
            .get(&principal.sub())
            .cloned()
            .unwrap_or_default())
    }
}

/// A fence that holds until a test lets it lapse, or another holder
/// supersedes it with a new fencing token.
struct Fence {
    held: AtomicBool,
    resource: String,
    token: AtomicI64,
}

impl Fence {
    fn token(&self) -> i64 {
        self.token.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl LeaseFence for Fence {
    async fn holds(&self, _: &Principal, fence: &GitFenceClaim) -> Result<bool, Problem> {
        Ok(self.held.load(Ordering::SeqCst)
            && fence.resource == self.resource
            && fence.fencing_token == self.token())
    }

    /// A session principal holds the lease while it is held.
    async fn held(&self, principal: &Principal) -> Result<Vec<GitFenceClaim>, Problem> {
        let holds = self.held.load(Ordering::SeqCst)
            && matches!(principal.workload(), Some(Workload::Session(_)));
        Ok(holds
            .then(|| GitFenceClaim {
                resource: self.resource.clone(),
                fencing_token: self.token(),
            })
            .into_iter()
            .collect())
    }
}

fn git_grant(
    upstream: &str,
    repo: &str,
    access: GitAccess,
    refs: Option<Vec<&str>>,
    expected_old_sha: Option<String>,
) -> IssuedGrant {
    IssuedGrant::Git {
        name: format!("git-{repo}"),
        upstream: upstream.parse().unwrap(),
        repo: repo.into(),
        access,
        token: SecretString::new(UPSTREAM_TOKEN),
        refs: refs.map(|refs| refs.into_iter().map(str::to_owned).collect()),
        expected_old_sha,
        fast_forward_only: false,
        allow_push_options: None,
    }
}

/// One proxy, one upstream, one signer.
struct Harness {
    scratch: TempDir,
    backend: Arc<GitBackend>,
    upstream: String,
    proxy_base: Url,
    grants: Arc<StaticGrants>,
    fence: Arc<Fence>,
    issuer: Arc<TaskTokenIssuer>,
    exec_env: GitExecEnv,
    authenticator: Arc<Authenticator>,
}

impl Harness {
    async fn start(tag: &str) -> Self {
        let scratch = TempDir::new(tag);
        let backend = Arc::new(GitBackend {
            root: scratch.0.join("upstream"),
            seen: Mutex::new(Vec::new()),
        });
        let upstream = spawn_backend(backend.clone()).await;
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org()]));
        let authenticator = Arc::new(Authenticator::new(
            reqwest::Client::new(),
            TaskTokenVerifier::new(issuer_base(), signer.clone()),
        ));
        let issuer = Arc::new(TaskTokenIssuer::new(issuer_base(), signer));
        let grants = Arc::new(StaticGrants::default());
        let fence = Arc::new(Fence {
            held: AtomicBool::new(true),
            resource: "git/so/app/cicada/a-1".into(),
            token: AtomicI64::new(7),
        });
        let proxy = Arc::new(
            GitProxy::new(authenticator.clone(), grants.clone(), fence.clone(), None).unwrap(),
        );
        // Served as the server serves it: the git listener alone.
        let server = serve(listener_router(proxy)).await;
        let proxy_base = git_proxy_base(&Url::parse(&server).unwrap());
        let exec_env = GitExecEnv::new(issuer.clone(), proxy_base.clone(), fence.clone())
            .with_grants(grants.clone());
        Self {
            scratch,
            backend,
            upstream,
            proxy_base,
            grants,
            fence,
            issuer,
            exec_env,
            authenticator,
        }
    }

    /// The listener's own address (`http://host:port/`).
    fn listener(&self) -> String {
        let mut base = self.proxy_base.clone();
        base.set_path("/");
        base.to_string()
    }

    fn remote(&self, repo: &str) -> String {
        format!("{}{repo}.git", self.proxy_base)
    }

    fn direct_remote(&self, repo: &str) -> String {
        format!("{}/{repo}.git", self.upstream.trim_end_matches('/'))
    }

    /// The environment one sandbox exec of `principal` gets.
    async fn exec_env(
        &self,
        principal: &Principal,
        fence: Option<ExecFence>,
    ) -> Result<Vec<(String, String)>, daimyo_sandbox::SandboxError> {
        self.exec_env
            .env(ExecEnvContext {
                principal,
                sandbox: "sb-1",
                exec: TaskId::generate().as_ref(),
                timeout: Duration::from_secs(120),
                git_fence: fence.as_ref(),
                held_leases: false,
                env: &[],
            })
            .await
    }

    /// The environment one swarm sandbox call of `principal` gets when its
    /// swarm fences pushes by lease: the server binds what it holds.
    async fn member_env(
        &self,
        principal: &Principal,
    ) -> Result<Vec<(String, String)>, daimyo_sandbox::SandboxError> {
        self.exec_env
            .env(ExecEnvContext {
                principal,
                sandbox: "swarm-pod",
                exec: TaskId::generate().as_ref(),
                timeout: Duration::from_secs(120),
                git_fence: None,
                held_leases: true,
                env: &[],
            })
            .await
    }

    fn dir(&self, name: &str) -> PathBuf {
        let path = self.scratch.0.join(name);
        std::fs::create_dir_all(&path).unwrap();
        path
    }
}

/// A temporary directory removed when the test ends.
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("daimyo-gitproxy-{tag}-{}", TaskId::generate()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Runs `git` in `dir` with only `env` (a sandbox exec's), a scratch HOME
/// and no system config.
async fn git_in(dir: &Path, env: &[(String, String)], args: &[&str]) -> std::process::Output {
    let home = dir.join(".home");
    std::fs::create_dir_all(&home).unwrap();
    let mut command = TokioCommand::new("git");
    command
        .args(args)
        .current_dir(dir)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", &home)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_AUTHOR_NAME", "agent")
        .env("GIT_AUTHOR_EMAIL", "agent@daimyo.invalid")
        .env("GIT_COMMITTER_NAME", "agent")
        .env("GIT_COMMITTER_EMAIL", "agent@daimyo.invalid")
        .envs(env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let output = tokio::time::timeout(GIT_TIMEOUT, command.output())
        .await
        .expect("git finished in time")
        .expect("git ran");
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !all.contains(UPSTREAM_TOKEN),
        "the upstream credential reached the sandbox: {all}"
    );
    output
}

async fn git_ok(dir: &Path, env: &[(String, String)], args: &[&str]) -> String {
    let output = git_in(dir, env, args).await;
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

async fn git_fails(dir: &Path, env: &[(String, String)], args: &[&str]) -> String {
    let output = git_in(dir, env, args).await;
    assert!(
        !output.status.success(),
        "git {args:?} unexpectedly succeeded"
    );
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// Whether git's stderr says the proxy refused to authenticate it.
fn assert_unauthenticated(stderr: &str) {
    assert!(
        stderr.contains("401")
            || stderr.contains("Authentication failed")
            || stderr.contains("could not read Username"),
        "{stderr}"
    );
}

fn git_sync(dir: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

/// Seeds `bare` with one commit on `main` and returns its sha.
fn seed(bare: &Path, scratch: &Path) -> String {
    let work = scratch.join(format!("seed-{}", TaskId::generate()));
    std::fs::create_dir_all(&work).unwrap();
    git_sync(&work, &["init", "--initial-branch=main"]);
    std::fs::write(work.join("README"), "hello\n").unwrap();
    git_sync(&work, &["add", "README"]);
    git_sync(
        &work,
        &[
            "-c",
            "user.name=seed",
            "-c",
            "user.email=seed@x",
            "commit",
            "-m",
            "seed",
        ],
    );
    git_sync(&work, &["push", bare.to_str().unwrap(), "main"]);
    git_sync(&work, &["rev-parse", "HEAD"])
}

fn upstream_ref(bare: &Path, name: &str) -> Option<String> {
    let output = Command::new("git")
        .args(["rev-parse", "--verify", "--quiet", name])
        .current_dir(bare)
        .output()
        .unwrap();
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

async fn commit(dir: &Path, env: &[(String, String)], file: &str) -> String {
    std::fs::write(dir.join(file), format!("{file}\n")).unwrap();
    git_ok(dir, env, &["add", file]).await;
    git_ok(dir, env, &["commit", "-m", file]).await;
    git_ok(dir, env, &["rev-parse", "HEAD"]).await
}

#[tokio::test]
async fn clone_fetch_and_push_through_the_proxy_with_only_an_exec_token() {
    let h = Harness::start("rw").await;
    let bare = h.backend.repo("so/app");
    seed(&bare, &h.scratch.0);
    let principal = session_principal();
    h.grants.set(
        &principal,
        vec![git_grant(&h.upstream, "so/*", GitAccess::Write, None, None)],
    );
    let env = h.exec_env(&principal, None).await.unwrap();

    // The exec's environment is git config (extraHeader + granted origin
    // rewrite), the proxy base, and disabled terminal prompts: no upstream
    // credential, and the only secret is a token for this one exec.
    let names: Vec<&str> = env.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        [
            "GIT_CONFIG_KEY_0",
            "GIT_CONFIG_VALUE_0",
            "GIT_CONFIG_KEY_1",
            "GIT_CONFIG_VALUE_1",
            "GIT_CONFIG_COUNT",
            "DAIMYO_GIT_URL",
            "GIT_TERMINAL_PROMPT",
        ]
    );
    for (_, value) in &env {
        assert!(!value.contains(UPSTREAM_TOKEN));
    }
    assert_eq!(env[0].1, format!("http.{}.extraHeader", h.proxy_base));
    assert_eq!(env[2].1, format!("url.{}so/.insteadOf", h.proxy_base));
    assert_eq!(
        env[3].1,
        format!("{}/so/", h.upstream.trim_end_matches('/'))
    );
    assert_eq!(env[4].1, "2");
    assert_eq!(env[6].1, "0");
    let token = env[1].1.strip_prefix("Authorization: Bearer ").unwrap();
    let identity = h.authenticator.verify_git_proxy_token(token).await.unwrap();
    assert_eq!(identity.principal, principal);
    assert_eq!(identity.sandbox, "sb-1");

    // Clone (protocol v2), commit, push, fetch.
    let work = h.dir("work");
    git_ok(
        &work,
        &env,
        &[
            "-c",
            "protocol.version=2",
            "clone",
            &h.remote("so/app"),
            "app",
        ],
    )
    .await;
    let app = work.join("app");
    assert_eq!(
        std::fs::read_to_string(app.join("README")).unwrap(),
        "hello\n"
    );
    let head = commit(&app, &env, "one").await;
    git_ok(&app, &env, &["push", "origin", "HEAD:refs/heads/feature"]).await;
    assert_eq!(upstream_ref(&bare, "refs/heads/feature"), Some(head));
    git_ok(&app, &env, &["-c", "protocol.version=2", "fetch", "origin"]).await;

    // Protocol v2 reached the upstream, and the sandbox's bearer never did.
    let seen = h.backend.seen.lock().unwrap().clone();
    assert!(
        seen.iter().any(|headers| headers
            .get("git-protocol")
            .is_some_and(|v| v == "version=2")),
        "protocol v2 was passed through"
    );
    for headers in &seen {
        let auth = headers
            .get(axum::http::header::AUTHORIZATION)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(auth.starts_with("Basic "), "{auth}");
        assert!(!auth.contains(token));
    }

    // Nothing about the credential was persisted in the clone.
    let config = std::fs::read_to_string(app.join(".git/config")).unwrap();
    assert!(!config.contains("Bearer") && !config.contains(UPSTREAM_TOKEN));
    // Without the exec's environment, the same clone has no access at all.
    let stderr = git_fails(&app, &[], &["fetch", "origin"]).await;
    assert_unauthenticated(&stderr);
}

/// The exec token must never ride in the `pods/exec` command vector, which
/// `/proc/<pid>/cmdline` shows every process in the sandbox and the API
/// server's audit log records: the guest shell reads it from stdin. Run the
/// exact command a sandbox exec sends through a real `sh`, feeding the stdin
/// prelude, and clone through the proxy with it.
#[tokio::test]
async fn the_exec_token_travels_on_stdin_never_in_the_exec_command() {
    use tokio::io::AsyncWriteExt;
    let h = Harness::start("argv").await;
    let bare = h.backend.repo("so/app");
    seed(&bare, &h.scratch.0);
    let principal = session_principal();
    h.grants.set(
        &principal,
        vec![git_grant(&h.upstream, "so/*", GitAccess::Read, None, None)],
    );
    let env = h.exec_env(&principal, None).await.unwrap();
    let token = env[1]
        .1
        .strip_prefix("Authorization: Bearer ")
        .unwrap()
        .to_owned();
    let remote = h.remote("so/app");
    let req = ExecRequest {
        command: vec![
            "git".to_owned(),
            "clone".to_owned(),
            remote.clone(),
            "app".to_owned(),
        ],
        cwd: None,
        env: vec![("GIT_TERMINAL_PROMPT".to_owned(), "0".to_owned())],
        timeout_seconds: None,
        git_fence: None,
    };
    let built = exec_command(&req, &env).unwrap();
    for arg in &built.argv {
        assert!(!arg.contains(&token), "the exec token is in argv: {arg}");
        assert!(!arg.contains("Bearer"), "a bearer header is in argv: {arg}");
    }
    let prelude = built.stdin_prelude.expect("the token rides on stdin");
    assert!(String::from_utf8_lossy(&prelude).contains(&token));

    let work = h.dir("work");
    let home = work.join(".home");
    std::fs::create_dir_all(&home).unwrap();
    let mut child = TokioCommand::new(&built.argv[0])
        .args(&built.argv[1..])
        .current_dir(&work)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", &home)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(&prelude).await.unwrap();
    drop(stdin);
    let output = tokio::time::timeout(GIT_TIMEOUT, child.wait_with_output())
        .await
        .expect("git finished in time")
        .unwrap();
    assert!(
        output.status.success(),
        "clone through the exec command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(work.join("app/README")).unwrap(),
        "hello\n"
    );
}

#[tokio::test]
async fn a_scoped_grant_admits_its_ref_and_refuses_a_sibling() {
    let h = Harness::start("scoped").await;
    let bare = h.backend.repo("so/app");
    let base = seed(&bare, &h.scratch.0);
    let principal = session_principal();
    h.grants.set(
        &principal,
        vec![
            git_grant(
                &h.upstream,
                "so/app",
                GitAccess::Write,
                Some(vec!["refs/heads/cicada/a-1"]),
                None,
            ),
            // A later read grant cannot widen what the first grant allows:
            // reads still work, pushes stay scoped.
            git_grant(&h.upstream, "so/*", GitAccess::Read, None, None),
        ],
    );
    let env = h.exec_env(&principal, None).await.unwrap();
    let work = h.dir("work");
    git_ok(&work, &env, &["clone", &h.remote("so/app"), "app"]).await;
    let app = work.join("app");
    let head = commit(&app, &env, "change").await;

    git_ok(
        &app,
        &env,
        &["push", "origin", "HEAD:refs/heads/cicada/a-1"],
    )
    .await;
    assert_eq!(
        upstream_ref(&bare, "refs/heads/cicada/a-1"),
        Some(head.clone())
    );

    let stderr = git_fails(
        &app,
        &env,
        &["push", "origin", "HEAD:refs/heads/cicada/a-2"],
    )
    .await;
    assert!(stderr.contains("403"), "{stderr}");
    assert_eq!(upstream_ref(&bare, "refs/heads/cicada/a-2"), None);
    let stderr = git_fails(&app, &env, &["push", "origin", "HEAD:refs/heads/main"]).await;
    assert!(stderr.contains("403"), "{stderr}");
    assert_eq!(upstream_ref(&bare, "refs/heads/main"), Some(base));
    // A mixed push is refused whole.
    let stderr = git_fails(
        &app,
        &env,
        &[
            "push",
            "origin",
            "HEAD:refs/heads/cicada/a-1",
            "HEAD:refs/heads/other",
        ],
    )
    .await;
    assert!(stderr.contains("403"), "{stderr}");
    assert_eq!(upstream_ref(&bare, "refs/heads/other"), None);
    // Deleting the scoped ref is refused.
    let stderr = git_fails(&app, &env, &["push", "origin", ":refs/heads/cicada/a-1"]).await;
    assert!(stderr.contains("403"), "{stderr}");
    assert_eq!(upstream_ref(&bare, "refs/heads/cicada/a-1"), Some(head));
}

#[tokio::test]
async fn expected_old_sha_admits_the_named_base_and_refuses_a_stale_one() {
    let h = Harness::start("cas").await;
    let bare = h.backend.repo("so/app");
    let base = seed(&bare, &h.scratch.0);
    git_sync(&bare, &["update-ref", "refs/heads/cicada/a-1", &base]);
    let principal = session_principal();
    let grant = |sha: &str| {
        git_grant(
            &h.upstream,
            "so/app",
            GitAccess::Write,
            Some(vec!["refs/heads/cicada/a-1"]),
            Some(sha.to_owned()),
        )
    };
    h.grants.set(&principal, vec![grant(&base)]);
    let env = h.exec_env(&principal, None).await.unwrap();
    let work = h.dir("work");
    git_ok(&work, &env, &["clone", &h.remote("so/app"), "app"]).await;
    let app = work.join("app");
    let first = commit(&app, &env, "first").await;
    git_ok(
        &app,
        &env,
        &["push", "origin", "HEAD:refs/heads/cicada/a-1"],
    )
    .await;
    assert_eq!(
        upstream_ref(&bare, "refs/heads/cicada/a-1"),
        Some(first.clone())
    );

    // The grant still names the old base: the ref has moved past it, so
    // the next update (old = first) is refused before it reaches the forge.
    let second = commit(&app, &env, "second").await;
    let stderr = git_fails(
        &app,
        &env,
        &["push", "origin", "HEAD:refs/heads/cicada/a-1"],
    )
    .await;
    assert!(stderr.contains("403"), "{stderr}");
    assert_eq!(
        upstream_ref(&bare, "refs/heads/cicada/a-1"),
        Some(first.clone())
    );

    // A grant renewed with the current base admits it.
    h.grants.set(&principal, vec![grant(&first)]);
    git_ok(
        &app,
        &env,
        &["push", "origin", "HEAD:refs/heads/cicada/a-1"],
    )
    .await;
    assert_eq!(upstream_ref(&bare, "refs/heads/cicada/a-1"), Some(second));
}

#[tokio::test]
async fn read_grants_missing_grants_and_bad_tokens_are_refused() {
    let h = Harness::start("deny").await;
    let bare = h.backend.repo("so/app");
    h.backend.repo("other/app");
    let base = seed(&bare, &h.scratch.0);
    let principal = session_principal();
    h.grants.set(
        &principal,
        vec![git_grant(
            &h.upstream,
            "so/app",
            GitAccess::Read,
            None,
            None,
        )],
    );
    let env = h.exec_env(&principal, None).await.unwrap();
    let work = h.dir("work");
    git_ok(&work, &env, &["clone", &h.remote("so/app"), "app"]).await;
    let app = work.join("app");
    commit(&app, &env, "change").await;
    let stderr = git_fails(&app, &env, &["push", "origin", "HEAD:refs/heads/main"]).await;
    assert!(stderr.contains("403"), "{stderr}");
    assert_eq!(upstream_ref(&bare, "refs/heads/main"), Some(base));

    // A repository no grant covers.
    let stderr = git_fails(&work, &env, &["clone", &h.remote("other/app"), "other"]).await;
    assert!(stderr.contains("403"), "{stderr}");

    // Another workload's token sees only that workload's grants (none).
    let stranger = h.exec_env(&session_principal(), None).await.unwrap();
    let stderr = git_fails(&work, &stranger, &["clone", &h.remote("so/app"), "s"]).await;
    assert!(stderr.contains("403"), "{stderr}");

    let with_token = |token: &str| {
        let mut env = env.clone();
        env[1].1 = format!("Authorization: Bearer {token}");
        env
    };
    // Expired.
    let expired = h
        .issuer
        .issue_git_proxy(
            &principal,
            "sb-1",
            "ex-old",
            None,
            Utc::now() - TimeDelta::seconds(1),
        )
        .await
        .unwrap();
    let stderr = git_fails(
        &work,
        &with_token(&expired),
        &["clone", &h.remote("so/app"), "e"],
    )
    .await;
    assert_unauthenticated(&stderr);
    // Forged: same claims, signed by a key the org never published.
    let rogue = TaskTokenIssuer::new(issuer_base(), Arc::new(LocalSigner::generate([org()])));
    let forged = rogue
        .issue_git_proxy(
            &principal,
            "sb-1",
            "ex-forged",
            None,
            Utc::now() + TimeDelta::minutes(5),
        )
        .await
        .unwrap();
    let stderr = git_fails(
        &work,
        &with_token(&forged),
        &["clone", &h.remote("so/app"), "f"],
    )
    .await;
    assert_unauthenticated(&stderr);
    // No token at all.
    let stderr = git_fails(&work, &[], &["clone", &h.remote("so/app"), "n"]).await;
    assert_unauthenticated(&stderr);
    // Paths outside the three smart-HTTP endpoints.
    let client = reqwest::Client::new();
    let token = env[1].1.strip_prefix("Authorization: Bearer ").unwrap();
    for path in [
        "so/app.git/HEAD",
        "so/app.git/objects/info/packs",
        "so/%61pp.git/info/refs",
    ] {
        let status = client
            .get(format!("{}{path}", h.proxy_base))
            .bearer_auth(token)
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(status, reqwest::StatusCode::NOT_FOUND, "{path}");
    }
    // The upstream was never asked for anything it should not have been.
    assert!(
        h.backend
            .seen
            .lock()
            .unwrap()
            .iter()
            .all(|headers| headers.get(axum::http::header::AUTHORIZATION).is_some())
    );
}

#[tokio::test]
async fn a_fenced_push_needs_the_lease_still_held() {
    let h = Harness::start("fence").await;
    let bare = h.backend.repo("so/app");
    seed(&bare, &h.scratch.0);
    let principal = session_principal();
    h.grants.set(
        &principal,
        vec![git_grant(
            &h.upstream,
            "so/app",
            GitAccess::Write,
            Some(vec!["refs/heads/cicada/a-1"]),
            None,
        )],
    );
    let fence = ExecFence {
        resource: h.fence.resource.clone(),
        fencing_token: h.fence.token(),
    };
    // A stale fencing token is refused before any token is minted.
    let stale = ExecFence {
        fencing_token: h.fence.token() - 1,
        ..fence.clone()
    };
    assert!(h.exec_env(&principal, Some(stale)).await.is_err());

    let env = h.exec_env(&principal, Some(fence)).await.unwrap();
    let work = h.dir("work");
    git_ok(&work, &env, &["clone", &h.remote("so/app"), "app"]).await;
    let app = work.join("app");
    let head = commit(&app, &env, "a").await;
    git_ok(
        &app,
        &env,
        &["push", "origin", "HEAD:refs/heads/cicada/a-1"],
    )
    .await;
    assert_eq!(
        upstream_ref(&bare, "refs/heads/cicada/a-1"),
        Some(head.clone())
    );

    // The lease lapses: fetches still work, the next push is fenced off.
    h.fence.held.store(false, Ordering::SeqCst);
    git_ok(&app, &env, &["fetch", "origin"]).await;
    commit(&app, &env, "b").await;
    let stderr = git_fails(
        &app,
        &env,
        &["push", "origin", "HEAD:refs/heads/cicada/a-1"],
    )
    .await;
    assert!(stderr.contains("409"), "{stderr}");
    assert_eq!(upstream_ref(&bare, "refs/heads/cicada/a-1"), Some(head));
}

/// A swarm sandbox member's pushes are fenced by the leases its session
/// holds, found by the server (the member names none and cannot forge one):
/// with the lease held it pushes; once the lease lapses or is superseded the
/// same push is refused, a command started holding no lease cannot push at
/// all, and fetches keep working throughout.
#[tokio::test]
async fn a_swarm_sandbox_push_is_fenced_by_the_members_held_lease() {
    let h = Harness::start("member-fence").await;
    let bare = h.backend.repo("so/app");
    seed(&bare, &h.scratch.0);
    let principal = session_principal();
    h.grants.set(
        &principal,
        vec![
            git_grant(
                &h.upstream,
                "so/app",
                GitAccess::Write,
                Some(vec!["refs/heads/cicada/a-1"]),
                None,
            ),
            git_grant(&h.upstream, "so/lib", GitAccess::Read, None, None),
        ],
    );
    seed(&h.backend.repo("so/lib"), &h.scratch.0);
    let push = ["push", "origin", "HEAD:refs/heads/cicada/a-1"];

    // A caller cannot name its own fence on a server-fenced call.
    let named = ExecFence {
        resource: h.fence.resource.clone(),
        fencing_token: h.fence.token(),
    };
    assert!(
        h.exec_env
            .env(ExecEnvContext {
                principal: &principal,
                sandbox: "swarm-pod",
                exec: "ex-named",
                timeout: Duration::from_secs(10),
                git_fence: Some(&named),
                held_leases: true,
                env: &[],
            })
            .await
            .is_err()
    );

    // Holding the lease: the push lands.
    let env = h.member_env(&principal).await.unwrap();
    let token = env[1].1.strip_prefix("Authorization: Bearer ").unwrap();
    let identity = h.authenticator.verify_git_proxy_token(token).await.unwrap();
    assert!(identity.lease_required);
    assert_eq!(identity.fence, None);
    assert_eq!(
        identity.held_fences,
        [GitFenceClaim {
            resource: h.fence.resource.clone(),
            fencing_token: 7,
        }]
    );
    let work = h.dir("work");
    git_ok(&work, &env, &["clone", &h.remote("so/app"), "app"]).await;
    let app = work.join("app");
    let first = commit(&app, &env, "a").await;
    git_ok(&app, &env, &push).await;
    assert_eq!(
        upstream_ref(&bare, "refs/heads/cicada/a-1"),
        Some(first.clone())
    );

    // Superseded: another holder took the lease under a new token. The
    // same command's push is refused; fetch still works.
    h.fence.token.store(8, Ordering::SeqCst);
    let second = commit(&app, &env, "b").await;
    let stderr = git_fails(&app, &env, &push).await;
    assert!(stderr.contains("409"), "{stderr}");
    assert_eq!(
        upstream_ref(&bare, "refs/heads/cicada/a-1"),
        Some(first.clone())
    );
    git_ok(&app, &env, &["fetch", "origin"]).await;

    // Lost: a command started holding no lease cannot push at all, but
    // fetches and clones under read grants still work.
    h.fence.held.store(false, Ordering::SeqCst);
    let lost = h.member_env(&principal).await.unwrap();
    let token = lost[1].1.strip_prefix("Authorization: Bearer ").unwrap();
    let identity = h.authenticator.verify_git_proxy_token(token).await.unwrap();
    assert!(identity.lease_required && identity.held_fences.is_empty());
    let stderr = git_fails(&app, &lost, &push).await;
    assert!(stderr.contains("409"), "{stderr}");
    git_ok(&app, &lost, &["fetch", "origin"]).await;
    git_ok(&work, &lost, &["clone", &h.remote("so/lib"), "lib"]).await;
    assert_eq!(
        upstream_ref(&bare, "refs/heads/cicada/a-1"),
        Some(first.clone())
    );

    // Holding the new lease again, a fresh command pushes.
    h.fence.held.store(true, Ordering::SeqCst);
    let renewed = h.member_env(&principal).await.unwrap();
    git_ok(&app, &renewed, &push).await;
    assert_eq!(upstream_ref(&bare, "refs/heads/cicada/a-1"), Some(second));
}

#[tokio::test]
async fn users_get_no_git_credential_and_caller_git_config_is_kept() {
    let h = Harness::start("env").await;
    let user = Principal::User {
        org: org(),
        id: "shdrch".into(),
        groups: vec![],
    };
    assert!(h.exec_env(&user, None).await.unwrap().is_empty());
    let fence = ExecFence {
        resource: "x".into(),
        fencing_token: 1,
    };
    assert!(h.exec_env(&user, Some(fence)).await.is_err());

    // A caller's own GIT_CONFIG_* entries keep their indexes.
    let principal = session_principal();
    let caller = vec![
        ("GIT_CONFIG_COUNT".to_owned(), "1".to_owned()),
        ("GIT_CONFIG_KEY_0".to_owned(), "core.autocrlf".to_owned()),
        ("GIT_CONFIG_VALUE_0".to_owned(), "false".to_owned()),
    ];
    let env = h
        .exec_env
        .env(ExecEnvContext {
            principal: &principal,
            sandbox: "sb",
            exec: "ex",
            timeout: Duration::from_secs(10),
            git_fence: None,
            held_leases: false,
            env: &caller,
        })
        .await
        .unwrap();
    assert_eq!(env[0].0, "GIT_CONFIG_KEY_1");
    assert_eq!(env[1].0, "GIT_CONFIG_VALUE_1");
    assert_eq!(env[2], ("GIT_CONFIG_COUNT".to_owned(), "2".to_owned()));
    assert_eq!(env[3].0, "DAIMYO_GIT_URL");
    assert_eq!(env[4], ("GIT_TERMINAL_PROMPT".to_owned(), "0".to_owned()));
}

#[tokio::test]
async fn a_large_scoped_push_streams_through_after_its_command_block() {
    let h = Harness::start("large").await;
    let bare = h.backend.repo("so/app");
    seed(&bare, &h.scratch.0);
    let principal = session_principal();
    h.grants.set(
        &principal,
        vec![git_grant(
            &h.upstream,
            "so/app",
            GitAccess::Write,
            Some(vec!["refs/heads/cicada/*"]),
            None,
        )],
    );
    let env = h.exec_env(&principal, None).await.unwrap();
    let work = h.dir("work");
    git_ok(&work, &env, &["clone", &h.remote("so/app"), "app"]).await;
    let app = work.join("app");
    // Incompressible, and far past git's 1 MiB `http.postBuffer`: git sends
    // a flush-only probe first, then the pack as a chunked stream.
    let mut noise = Vec::with_capacity(12 * 1024 * 1024);
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    while noise.len() < 12 * 1024 * 1024 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        noise.extend_from_slice(&state.to_le_bytes());
    }
    std::fs::write(app.join("blob.bin"), &noise).unwrap();
    git_ok(&app, &env, &["add", "blob.bin"]).await;
    git_ok(&app, &env, &["commit", "-m", "large"]).await;
    let head = git_ok(&app, &env, &["rev-parse", "HEAD"]).await;
    git_ok(
        &app,
        &env,
        &["push", "origin", "HEAD:refs/heads/cicada/big"],
    )
    .await;
    assert_eq!(upstream_ref(&bare, "refs/heads/cicada/big"), Some(head));
    let stderr = git_fails(&app, &env, &["push", "origin", "HEAD:refs/heads/main"]).await;
    assert!(stderr.contains("403"), "{stderr}");
}

#[test]
fn the_proxy_base_and_fence_hosts() {
    use daimyo_api::git_proxy::fence_host_matches;
    assert_eq!(
        git_proxy_base(&Url::parse("https://daimyo.example").unwrap()).as_str(),
        "https://daimyo.example/v1/git/"
    );
    assert_eq!(
        git_proxy_base(&Url::parse("https://example.com/daimyo/").unwrap()).as_str(),
        "https://example.com/daimyo/v1/git/"
    );
    let principal = session_principal();
    let Some(Workload::Session(session)) = principal.workload() else {
        unreachable!()
    };
    assert!(fence_host_matches(&principal, "session", session.as_str()));
    assert!(!fence_host_matches(&principal, "session", "another"));
    assert!(!fence_host_matches(&principal, "swarm", session.as_str()));
}

/// The git listener is all sandboxes can reach: it answers `/v1/git/` and
/// 404s every API path, health included, with or without a token.
#[tokio::test]
async fn the_git_listener_serves_only_the_git_proxy() {
    let h = Harness::start("listener").await;
    let client = reqwest::Client::new();
    let refs = client
        .get(format!(
            "{}so/app.git/info/refs?service=git-upload-pack",
            h.proxy_base
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(
        refs.status(),
        reqwest::StatusCode::UNAUTHORIZED,
        "the proxy answers, and wants its exec token"
    );
    let principal = session_principal();
    let env = h.exec_env(&principal, None).await.unwrap();
    let token = env[1].1.strip_prefix("Authorization: Bearer ").unwrap();
    for path in [
        "healthz",
        "readyz",
        "metrics",
        "v1/sessions",
        "v1/swarms/s1/sandbox/calls",
        "v1/sandboxes/sb-1/exec",
        "v1/orgs/seven30/projects",
        ".well-known/openid-configuration",
        "v1/gitx/so/app.git/info/refs",
    ] {
        for request in [
            client.get(format!("{}{path}", h.listener())),
            client
                .post(format!("{}{path}", h.listener()))
                .bearer_auth(token),
        ] {
            let response = request.send().await.unwrap();
            assert_eq!(
                response.status(),
                reqwest::StatusCode::NOT_FOUND,
                "{path} must not be served on the git listener"
            );
        }
    }
}

/// Runs `git` without the harness setting `GIT_TERMINAL_PROMPT`, so only
/// `GitExecEnv`'s own environment suppresses prompts.
async fn git_in_raw_env(
    dir: &Path,
    env: &[(String, String)],
    args: &[&str],
) -> std::process::Output {
    let home = dir.join(".home");
    std::fs::create_dir_all(&home).unwrap();
    let mut command = TokioCommand::new("git");
    command
        .args(args)
        .current_dir(dir)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", &home)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "agent")
        .env("GIT_AUTHOR_EMAIL", "agent@daimyo.invalid")
        .env("GIT_COMMITTER_NAME", "agent")
        .env("GIT_COMMITTER_EMAIL", "agent@daimyo.invalid")
        .envs(env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    tokio::time::timeout(GIT_TIMEOUT, command.output())
        .await
        .expect("git finished in time")
        .expect("git ran")
}

#[tokio::test]
async fn direct_origin_urls_route_through_the_proxy_and_keep_denials_intact() {
    use tokio::io::AsyncWriteExt;
    let h = Harness::start("direct-origin").await;
    let exact_bare = h.backend.repo("so/app");
    let group_bare = h.backend.repo("group/sub/lib");
    let ro_bare = h.backend.repo("ro/repo");
    h.backend.repo("other/app");
    h.backend.repo("group2/app");
    h.backend.repo("so/app-other");
    seed(&exact_bare, &h.scratch.0);
    seed(&group_bare, &h.scratch.0);
    let ro_base = seed(&ro_bare, &h.scratch.0);

    let principal = session_principal();
    h.grants.set(
        &principal,
        vec![
            git_grant(&h.upstream, "so/app", GitAccess::Write, None, None),
            git_grant(&h.upstream, "group/*", GitAccess::Write, None, None),
            git_grant(&h.upstream, "ro/repo", GitAccess::Read, None, None),
        ],
    );

    let env = h.exec_env(&principal, None).await.unwrap();
    let token = env[1]
        .1
        .strip_prefix("Authorization: Bearer ")
        .unwrap()
        .to_owned();
    let work = h.dir("work");

    // Direct clone, cached origin fetch, and push for exact repo (including
    // trailing slash) and subgroup repo under wildcard grant.
    let direct_app = h.direct_remote("so/app");
    let out = git_in_raw_env(&work, &env, &["clone", &direct_app, "app"]).await;
    assert!(
        out.status.success(),
        "direct exact clone failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let app = work.join("app");
    assert_eq!(
        git_ok(&app, &[], &["remote", "get-url", "origin"]).await,
        direct_app
    );
    let config = std::fs::read_to_string(app.join(".git/config")).unwrap();
    assert!(!config.contains(&h.proxy_base.to_string()));
    assert!(!config.contains("Bearer") && !config.contains(UPSTREAM_TOKEN));

    let head = commit(&app, &env, "direct-commit").await;
    let fresh_env = h.exec_env(&principal, None).await.unwrap();
    let out = git_in_raw_env(
        &app,
        &fresh_env,
        &["push", "origin", "HEAD:refs/heads/direct"],
    )
    .await;
    assert!(
        out.status.success(),
        "direct exact push failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(upstream_ref(&exact_bare, "refs/heads/direct"), Some(head));
    let out = git_in_raw_env(&app, &fresh_env, &["fetch", "origin"]).await;
    assert!(
        out.status.success(),
        "direct exact fetch failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Exact grant with trailing slash on remote URL.
    let out = git_in_raw_env(
        &work,
        &fresh_env,
        &["clone", &format!("{direct_app}/"), "app-slash"],
    )
    .await;
    assert!(
        out.status.success(),
        "direct exact trailing-slash clone failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Wildcard grant matches subgroups.
    let direct_group = h.direct_remote("group/sub/lib");
    let out = git_in_raw_env(&work, &fresh_env, &["clone", &direct_group, "lib"]).await;
    assert!(
        out.status.success(),
        "direct group subgroup clone failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Caller's broader insteadOf loses to the longer granted exact rewrite.
    let caller_env = vec![
        ("GIT_CONFIG_COUNT".to_owned(), "1".to_owned()),
        (
            "GIT_CONFIG_KEY_0".to_owned(),
            "url.http://127.0.0.1:1/wrong/.insteadOf".to_owned(),
        ),
        (
            "GIT_CONFIG_VALUE_0".to_owned(),
            format!("{}/", h.upstream.trim_end_matches('/')),
        ),
    ];
    let merged_hidden = h
        .exec_env
        .env(ExecEnvContext {
            principal: &principal,
            sandbox: "sb-1",
            exec: TaskId::generate().as_ref(),
            timeout: Duration::from_secs(60),
            git_fence: None,
            held_leases: false,
            env: &caller_env,
        })
        .await
        .unwrap();
    let mut merged = caller_env;
    merged.extend(merged_hidden);
    let out = git_in_raw_env(&app, &merged, &["fetch", "origin"]).await;
    assert!(
        out.status.success(),
        "longer exact rewrite should win over caller prefix: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Through exec_command, rewrite entries and token ride on stdin, never argv.
    let req = ExecRequest {
        command: vec![
            "git".to_owned(),
            "clone".to_owned(),
            direct_app.clone(),
            "app-exec".to_owned(),
        ],
        cwd: None,
        env: vec![("GIT_TERMINAL_PROMPT".to_owned(), "1".to_owned())],
        timeout_seconds: None,
        git_fence: None,
    };
    let built = exec_command(&req, &env).unwrap();
    for arg in &built.argv {
        assert!(!arg.contains(&token), "exec token leaked into argv: {arg}");
    }
    let prelude = built.stdin_prelude.expect("hidden git env rides on stdin");
    let mut child = TokioCommand::new(&built.argv[0])
        .args(&built.argv[1..])
        .current_dir(&work)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", work.join(".home"))
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(&prelude).await.unwrap();
    drop(stdin);
    let out = tokio::time::timeout(GIT_TIMEOUT, child.wait_with_output())
        .await
        .expect("git finished in time")
        .unwrap();
    assert!(
        out.status.success(),
        "direct clone via exec_command failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Read-only grant: direct clone succeeds, direct push hits proxy and 403s.
    let direct_ro = h.direct_remote("ro/repo");
    let out = git_in_raw_env(&work, &fresh_env, &["clone", &direct_ro, "ro"]).await;
    assert!(
        out.status.success(),
        "direct read-only clone failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ro = work.join("ro");
    commit(&ro, &fresh_env, "denied").await;
    let out = git_in_raw_env(&ro, &fresh_env, &["push", "origin", "HEAD:refs/heads/main"]).await;
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("403"), "{stderr}");
    assert_eq!(upstream_ref(&ro_bare, "refs/heads/main"), Some(ro_base));

    // Fenced direct push fails with 409 once lease is lost.
    let fenced_env = h
        .exec_env(
            &principal,
            Some(ExecFence {
                resource: h.fence.resource.clone(),
                fencing_token: h.fence.token(),
            }),
        )
        .await
        .unwrap();
    h.fence.held.store(false, Ordering::SeqCst);
    commit(&app, &fenced_env, "fenced").await;
    let out = git_in_raw_env(
        &app,
        &fenced_env,
        &["push", "origin", "HEAD:refs/heads/fenced"],
    )
    .await;
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("409"), "{stderr}");

    // Ungranted repos (sibling repo, sibling namespace, suffix collision) are
    // not rewritten, never receive the proxy bearer token, and fail without
    // prompting because GIT_TERMINAL_PROMPT=0 is set.
    for ungranted in ["other/app", "group2/app", "so/app-other"] {
        let before = h.backend.seen.lock().unwrap().len();
        let out = git_in_raw_env(
            &work,
            &fresh_env,
            &["clone", &h.direct_remote(ungranted), "ungranted"],
        )
        .await;
        assert!(!out.status.success(), "{ungranted} unexpectedly cloned");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("terminal prompts disabled"),
            "{ungranted}: {stderr}"
        );
        // Git prints the random port in its error, which can contain "403".
        // Prove each request reached the origin without any credentials.
        let seen = h.backend.seen.lock().unwrap();
        assert!(seen.len() > before, "{ungranted} did not reach the origin");
        for headers in &seen[before..] {
            assert!(
                !headers.contains_key(axum::http::header::AUTHORIZATION),
                "authorization leaked to ungranted upstream {ungranted}"
            );
        }
    }

    // Revoked grants omit rewrites and fail immediately without prompting.
    h.grants.set(&principal, Vec::new());
    let revoked_env = h.exec_env(&principal, None).await.unwrap();
    let out = git_in_raw_env(&app, &revoked_env, &["fetch", "origin"]).await;
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("terminal prompts disabled"), "{stderr}");

    // Direct curl (ignores git config) gets 401 with no credential.
    let status = reqwest::Client::new()
        .get(format!("{direct_app}/info/refs?service=git-upload-pack"))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn grant_read_error_omits_rewrites_instead_of_failing_exec() {
    struct BrokenGrants;
    #[async_trait]
    impl GitGrantSource for BrokenGrants {
        async fn git_grants(&self, _: &Principal) -> Result<Vec<IssuedGrant>, Problem> {
            Err(
                Problem::new(daimyo_types::problem::ProblemKind::Unavailable)
                    .with_detail("sidecar down"),
            )
        }
    }

    let h = Harness::start("broken-grants").await;
    let exec_env = GitExecEnv::new(h.issuer.clone(), h.proxy_base.clone(), h.fence.clone())
        .with_grants(Arc::new(BrokenGrants));
    let env = exec_env
        .env(ExecEnvContext {
            principal: &session_principal(),
            sandbox: "sb-1",
            exec: TaskId::generate().as_ref(),
            timeout: Duration::from_secs(30),
            git_fence: None,
            held_leases: false,
            env: &[],
        })
        .await
        .unwrap();
    let names: Vec<&str> = env.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(
        names,
        [
            "GIT_CONFIG_KEY_0",
            "GIT_CONFIG_VALUE_0",
            "GIT_CONFIG_COUNT",
            "DAIMYO_GIT_URL",
            "GIT_TERMINAL_PROMPT",
        ]
    );
    assert_eq!(env[2].1, "1");
    assert_eq!(env[4].1, "0");
}

#[test]
fn origin_rewrites_sort_deduplicate_and_avoid_multi_upstream_shadowing() {
    let proxy = Url::parse("http://proxy:8082/v1/git/").unwrap();
    let rewrites_of = |grants: &[IssuedGrant]| -> Vec<(String, String)> {
        let env = git_config_env_with_grants(&proxy, "tok", grants, 0);
        assert_eq!(
            env.last().unwrap(),
            &("GIT_TERMINAL_PROMPT".to_owned(), "0".to_owned())
        );
        let mut out = Vec::new();
        let count: usize = env
            .iter()
            .find(|(k, _)| k == "GIT_CONFIG_COUNT")
            .unwrap()
            .1
            .parse()
            .unwrap();
        for i in 1..count {
            let key = &env
                .iter()
                .find(|(k, _)| k == &format!("GIT_CONFIG_KEY_{i}"))
                .unwrap()
                .1;
            let value = &env
                .iter()
                .find(|(k, _)| k == &format!("GIT_CONFIG_VALUE_{i}"))
                .unwrap()
                .1;
            let target = key
                .strip_prefix("url.")
                .and_then(|rest| rest.strip_suffix(".insteadOf"))
                .unwrap();
            out.push((value.clone(), target.to_owned()));
        }
        out
    };

    // Longest-prefix first and deduplicated on the same upstream, including
    // a subpath-prefixed upstream for a disjoint namespace.
    let same = vec![
        git_grant(
            "https://forge-a.example",
            "so/*",
            GitAccess::Read,
            None,
            None,
        ),
        git_grant(
            "https://forge-a.example/",
            "so/app",
            GitAccess::Write,
            None,
            None,
        ),
        git_grant(
            "https://forge-a.example",
            "so/app",
            GitAccess::Read,
            None,
            None,
        ),
        git_grant(
            "https://forge-a.example/gitlab/",
            "other/sub/*",
            GitAccess::Read,
            None,
            None,
        ),
    ];
    assert_eq!(
        rewrites_of(&same),
        vec![
            (
                "https://forge-a.example/gitlab/other/sub/".to_owned(),
                "http://proxy:8082/v1/git/other/sub/".to_owned(),
            ),
            (
                "https://forge-a.example/so/app.git".to_owned(),
                "http://proxy:8082/v1/git/so/app.git".to_owned(),
            ),
            (
                "https://forge-a.example/so/".to_owned(),
                "http://proxy:8082/v1/git/so/".to_owned(),
            ),
        ]
    );

    // Unsupported upstream shapes are skipped.
    let bad = vec![
        git_grant(
            "ssh://forge-a.example",
            "so/ssh",
            GitAccess::Read,
            None,
            None,
        ),
        git_grant(
            "https://user:pass@forge-a.example",
            "so/auth",
            GitAccess::Read,
            None,
            None,
        ),
        git_grant(
            "https://forge-a.example?x=1",
            "so/q",
            GitAccess::Read,
            None,
            None,
        ),
        git_grant(
            "https://forge-a.example#frag",
            "so/f",
            GitAccess::Read,
            None,
            None,
        ),
    ];
    assert!(rewrites_of(&bad).is_empty());

    // Earlier grant shadows overlapping later grant on a different upstream;
    // disjoint repo on the second upstream is still rewritten.
    let shadowed = vec![
        git_grant(
            "https://forge-a.example",
            "so/app",
            GitAccess::Write,
            None,
            None,
        ),
        git_grant(
            "https://forge-b.example",
            "so/*",
            GitAccess::Read,
            None,
            None,
        ),
        git_grant(
            "https://forge-b.example",
            "so/other",
            GitAccess::Read,
            None,
            None,
        ),
    ];
    assert_eq!(
        rewrites_of(&shadowed),
        vec![
            (
                "https://forge-b.example/so/other.git".to_owned(),
                "http://proxy:8082/v1/git/so/other.git".to_owned(),
            ),
            (
                "https://forge-a.example/so/app.git".to_owned(),
                "http://proxy:8082/v1/git/so/app.git".to_owned(),
            ),
        ]
    );

    // Earlier read grant followed by later write grant on another upstream
    // splits reads and pushes across upstreams: skip both.
    let split = vec![
        git_grant(
            "https://forge-a.example",
            "so/app",
            GitAccess::Read,
            None,
            None,
        ),
        git_grant(
            "https://forge-b.example",
            "so/app",
            GitAccess::Write,
            None,
            None,
        ),
    ];
    assert!(rewrites_of(&split).is_empty());

    // Earlier unsupported upstream still shadows in proxy select().
    let bad_shadows = vec![
        git_grant(
            "https://user@forge-a.example",
            "so/app",
            GitAccess::Write,
            None,
            None,
        ),
        git_grant(
            "https://forge-b.example",
            "so/app",
            GitAccess::Read,
            None,
            None,
        ),
    ];
    assert!(rewrites_of(&bad_shadows).is_empty());
}
