//! Swarm sandbox (roadmap #17): the stock agent's `bash`, `read_file`,
//! `write_file`, `edit_file`, `glob` and `grep` act on the member's own
//! container of its swarm's swarm pod instead of the local `/work`.
//!
//! Each call is one `POST /v1/swarms/{id}/sandbox/calls` with the run's
//! Daimyo API grant (the member's workload token, renewed with the grants);
//! the server binds the container on first use, starts the pod when the
//! swarm has none, and runs the call confined to the member's work
//! directory. Git inside the container goes through the server's git proxy
//! with a per-command token scoped to the member's own grants.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use daimyo_exec::proto::{Describe, Reply, Request};
use molecule_host::hooks::{
    RemoteCallContext, RemoteExecOutput, RemoteExecRequest, RemoteFsError, RemoteGrepMatch,
    RemoteWorkspace, RemoteWorkspaceInfo,
};
use reqwest::StatusCode;
use serde_json::Value;
use url::Url;

use crate::grants::GrantsCell;

/// How long a call keeps retrying while the pod starts or the member's
/// container is being reset.
const RETRY_FOR: Duration = Duration::from_secs(300);
/// How long a call keeps asking while the server says it is queued: the swarm's
/// pod waits for room, or every container is in use.
const QUEUE_FOR: Duration = Duration::from_secs(2 * 3600);
/// Added to a command's own timeout for the HTTP round trip.
const ROUND_TRIP: Duration = Duration::from_secs(60);
/// The timeout of a file operation's request.
const OP_TIMEOUT: Duration = Duration::from_secs(180);
/// How long a sync point may take: a large workspace is hashed and its
/// changes uploaded.
const SYNC_TIMEOUT: Duration = Duration::from_secs(900);

/// Where the calls go and with which token.
pub trait SandboxAuth: Send + Sync {
    /// The API base URL and bearer token to use now.
    fn endpoint(&self) -> anyhow::Result<(Url, String)>;
}

impl SandboxAuth for GrantsCell {
    fn endpoint(&self) -> anyhow::Result<(Url, String)> {
        let current = self.current();
        let (url, token) = current
            .daimyo_api()
            .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
        Ok((url.clone(), token.expose().to_owned()))
    }
}

/// A member's container in its swarm sandbox, as a molecule [`RemoteWorkspace`].
pub struct SwarmSandbox {
    auth: Arc<dyn SandboxAuth>,
    swarm: String,
    info: RemoteWorkspaceInfo,
    client: reqwest::Client,
    // A fresh runner can inherit edits from a previous turn. A completed
    // scan only covers operations observed before that scan started.
    revision: AtomicU64,
    synced: AtomicU64,
    // Calls under way, those of background jobs included.
    running: AtomicUsize,
}

/// Counts a call for as long as it lives, also when it is dropped midway.
struct Running<'a>(&'a AtomicUsize);

impl<'a> Running<'a> {
    fn start(calls: &'a AtomicUsize) -> Self {
        calls.fetch_add(1, Ordering::AcqRel);
        Self(calls)
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The run's member container when the run is a swarm member session of a
/// role in the swarm's `sandbox`, else `None` (also when the server cannot say: the run then keeps
/// its local workspace).
pub async fn for_run(grants: Arc<GrantsCell>) -> Option<Arc<SwarmSandbox>> {
    let swarm = grants.current().file.swarm.as_ref()?.id.to_string();
    match SwarmSandbox::probe(grants, swarm.clone()).await {
        Ok(member) => member.map(Arc::new),
        Err(error) => {
            tracing::warn!(%swarm, %error, "could not ask for the member's swarm sandbox");
            None
        }
    }
}

impl SwarmSandbox {
    /// Asks the server whether the member has a container in `swarm`.
    pub async fn probe(auth: Arc<dyn SandboxAuth>, swarm: String) -> anyhow::Result<Option<Self>> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()?;
        let (base, token) = auth.endpoint()?;
        let url = base.join(&format!("v1/swarms/{swarm}/sandbox/me"))?;
        let response = client
            .get(url)
            .bearer_auth(token)
            .timeout(Duration::from_secs(30))
            .send()
            .await?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("sandbox/me answered {status}: {body}");
        }
        let describe: Describe = response.json().await?;
        if !describe.enabled {
            return Ok(None);
        }
        Ok(Some(Self {
            auth,
            swarm,
            info: RemoteWorkspaceInfo {
                description: describe.description,
                commands: describe.commands,
            },
            client,
            revision: AtomicU64::new(1),
            synced: AtomicU64::new(0),
            running: AtomicUsize::new(0),
        }))
    }

    /// Sends one call, retrying while the pod starts or the container is
    /// being reset.
    async fn call(&self, req: &Request, timeout: Duration) -> anyhow::Result<Reply> {
        let _running = Running::start(&self.running);
        let started = Instant::now();
        loop {
            let (base, token) = self.auth.endpoint()?;
            let url = base.join(&format!("v1/swarms/{}/sandbox/calls", self.swarm))?;
            let response = self
                .client
                .post(url)
                .bearer_auth(token)
                .timeout(timeout)
                .json(req)
                .send()
                .await;
            // Even a failed command or a lost response can leave edits.
            if matches!(
                req,
                Request::Write { .. }
                    | Request::Exec {
                        read_only: false,
                        ..
                    }
            ) {
                self.revision.fetch_add(1, Ordering::Release);
            }
            let response = response?;
            let status = response.status();
            if status.is_success() {
                return Ok(response.json().await?);
            }
            let problem: Value = response.json().await.unwrap_or(Value::Null);
            let detail = problem["detail"]
                .as_str()
                .or(problem["title"].as_str())
                .unwrap_or("no detail")
                .to_owned();
            let retry_after = problem["retry_after"].as_u64();
            let queued = problem["queued"] == true;
            let transient = queued
                || status == StatusCode::SERVICE_UNAVAILABLE
                || (status == StatusCode::CONFLICT && retry_after.is_some_and(|after| after <= 10));
            let limit = if queued { QUEUE_FOR } else { RETRY_FOR };
            match retry_after {
                Some(after) if transient && started.elapsed() < limit => {
                    tokio::time::sleep(Duration::from_secs(after.clamp(1, 10))).await;
                }
                _ => anyhow::bail!("swarm sandbox: {detail} ({status})"),
            }
        }
    }

    /// A sync point: the server commits what changed in the member's
    /// writable workspace mounts in its container. Returns how many did.
    pub async fn sync(&self) -> anyhow::Result<u64> {
        self.sync_with_timeout(SYNC_TIMEOUT, false).await
    }

    /// The sync point at the end of a turn. Unless a background job still
    /// runs a command, it also lets the server give the container to somebody
    /// who waits; the next call gets it, or a fresh one with the same files.
    pub async fn end_turn(&self) -> anyhow::Result<u64> {
        let idle = self.running.load(Ordering::Acquire) == 0;
        self.sync_with_timeout(SYNC_TIMEOUT, idle).await
    }

    /// Bound the time a guest waits for a checkpoint. A timeout, failure
    /// or cancellation leaves the revision dirty for the next boundary.
    pub async fn checkpoint(&self) -> anyhow::Result<()> {
        let revision = self.revision.load(Ordering::Acquire);
        if revision != self.synced.load(Ordering::Acquire) {
            self.sync_with_timeout(Duration::from_secs(20), false)
                .await?;
            self.synced.store(revision, Ordering::Release);
        }
        Ok(())
    }

    async fn sync_with_timeout(&self, timeout: Duration, park: bool) -> anyhow::Result<u64> {
        let (base, token) = self.auth.endpoint()?;
        let mut url = base.join(&format!("v1/swarms/{}/sandbox/sync", self.swarm))?;
        if park {
            url.set_query(Some("park=true"));
        }
        let response = self
            .client
            .post(url)
            .bearer_auth(token)
            .timeout(timeout)
            .send()
            .await?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("sandbox/sync answered {status}: {body}");
        }
        let body: Value = response.json().await?;
        body["committed"]
            .as_u64()
            .ok_or_else(|| anyhow::anyhow!("sandbox/sync returned no commit count"))
    }

    async fn fs_call(&self, req: Request) -> Result<Reply, RemoteFsError> {
        match self.call(&req, OP_TIMEOUT).await {
            Ok(Reply::NotFound) => Err(RemoteFsError::NotFound),
            Ok(Reply::Conflict) => Err(RemoteFsError::Conflict),
            Ok(Reply::TooLarge { size }) => Err(RemoteFsError::TooLarge(size)),
            Ok(Reply::Failed { message }) => Err(RemoteFsError::Failed(message)),
            Ok(reply) => Ok(reply),
            Err(error) => Err(RemoteFsError::Failed(error.to_string())),
        }
    }
}

fn unexpected(reply: &Reply) -> String {
    format!("swarm sandbox answered an unexpected {reply:?}")
}

#[async_trait]
impl RemoteWorkspace for SwarmSandbox {
    async fn describe(&self) -> anyhow::Result<RemoteWorkspaceInfo> {
        Ok(self.info.clone())
    }

    async fn exec(
        &self,
        _ctx: &RemoteCallContext,
        req: RemoteExecRequest,
    ) -> anyhow::Result<RemoteExecOutput> {
        let timeout = req.timeout + ROUND_TRIP;
        let call = Request::Exec {
            command: req.command,
            cwd: req.cwd,
            env: req.env,
            stdin: req.stdin,
            timeout_ms: u64::try_from(req.timeout.as_millis()).unwrap_or(u64::MAX),
            max_output_bytes: u64::try_from(req.max_output_bytes).unwrap_or(u64::MAX),
            read_only: req.read_only,
        };
        match self.call(&call, timeout).await? {
            Reply::Exec {
                exit_code,
                stdout,
                stderr,
                truncated,
                timed_out,
            } => Ok(RemoteExecOutput {
                exit_code,
                stdout,
                stderr,
                truncated,
                timed_out,
            }),
            Reply::Failed { message } => anyhow::bail!("swarm sandbox: {message}"),
            other => anyhow::bail!(unexpected(&other)),
        }
    }

    async fn read_file(
        &self,
        _ctx: &RemoteCallContext,
        path: &str,
        max_bytes: u64,
    ) -> Result<Vec<u8>, RemoteFsError> {
        match self
            .fs_call(Request::Read {
                path: path.to_owned(),
                max_bytes,
            })
            .await?
        {
            Reply::Content { content } => Ok(content),
            other => Err(RemoteFsError::Failed(unexpected(&other))),
        }
    }

    async fn write_file(
        &self,
        _ctx: &RemoteCallContext,
        path: &str,
        content: Vec<u8>,
        expect: Option<Vec<u8>>,
    ) -> Result<(), RemoteFsError> {
        match self
            .fs_call(Request::Write {
                path: path.to_owned(),
                content,
                expect,
            })
            .await?
        {
            Reply::Written => Ok(()),
            other => Err(RemoteFsError::Failed(unexpected(&other))),
        }
    }

    async fn glob(&self, _ctx: &RemoteCallContext, pattern: &str) -> anyhow::Result<Vec<String>> {
        match self
            .fs_call(Request::Glob {
                pattern: pattern.to_owned(),
            })
            .await?
        {
            Reply::Paths { paths, .. } => Ok(paths),
            other => anyhow::bail!(unexpected(&other)),
        }
    }

    async fn grep(
        &self,
        _ctx: &RemoteCallContext,
        pattern: &str,
        path: &str,
        max_matches: usize,
    ) -> anyhow::Result<Vec<RemoteGrepMatch>> {
        match self
            .fs_call(Request::Grep {
                pattern: pattern.to_owned(),
                path: path.to_owned(),
                max_matches: u64::try_from(max_matches).unwrap_or(u64::MAX),
            })
            .await
        {
            Ok(Reply::Matches { matches }) => Ok(matches
                .into_iter()
                .map(|m| RemoteGrepMatch {
                    path: m.path,
                    line: m.line,
                    text: m.text,
                })
                .collect()),
            Ok(other) => anyhow::bail!(unexpected(&other)),
            Err(RemoteFsError::NotFound) => anyhow::bail!("{path:?} does not exist"),
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::extract::{Path, State};
    use axum::http::HeaderMap;
    use axum::response::{IntoResponse, Response};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use daimyo_exec::proto::GrepMatch;
    use serde_json::json;

    use super::*;

    const SWARM: &str = "01JA0EXK2CHVARG90P8QW3S7D5";

    /// A fake swarm sandbox server: files in memory, `exec` echoes its request,
    /// the first call answers 503 (the pod is starting).
    #[derive(Default)]
    struct Fake {
        files: Mutex<BTreeMap<String, Vec<u8>>>,
        calls: AtomicUsize,
        seen: Mutex<Vec<Value>>,
        enabled: bool,
        syncs: AtomicUsize,
        parks: AtomicUsize,
        queued_calls: usize,
        fail_sync_once: bool,
        block_sync: Option<Arc<tokio::sync::Notify>>,
    }

    struct Auth(Url);

    impl SandboxAuth for Auth {
        fn endpoint(&self) -> anyhow::Result<(Url, String)> {
            Ok((self.0.clone(), "member-token".to_owned()))
        }
    }

    fn authorized(headers: &HeaderMap) -> bool {
        headers
            .get("authorization")
            .is_some_and(|v| v == "Bearer member-token")
    }

    async fn me(
        State(fake): State<Arc<Fake>>,
        Path(swarm): Path<String>,
        headers: HeaderMap,
    ) -> Response {
        assert!(authorized(&headers));
        assert_eq!(swarm, SWARM);
        Json(Describe {
            enabled: fake.enabled,
            description: "a container".into(),
            commands: vec!["cargo".into()],
        })
        .into_response()
    }

    async fn calls(
        State(fake): State<Arc<Fake>>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> Response {
        assert!(authorized(&headers));
        let call = fake.calls.fetch_add(1, Ordering::SeqCst);
        if call > 0 && call <= fake.queued_calls {
            return (
                StatusCode::CONFLICT,
                Json(json!({"detail": "you are in line", "retry_after": 1, "queued": true})),
            )
                .into_response();
        }
        if call == 0 {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"title": "Unavailable", "detail": "the pod is starting", "retry_after": 1})),
            )
                .into_response();
        }
        fake.seen.lock().unwrap().push(body.clone());
        let req: Request = serde_json::from_value(body).unwrap();
        let mut files = fake.files.lock().unwrap();
        let reply = match req {
            Request::Exec {
                command,
                timeout_ms,
                ..
            } if command == "full" => {
                let _ = timeout_ms;
                return (
                    StatusCode::CONFLICT,
                    Json(json!({"detail": "all 2 member containers are held", "retry_after": 30})),
                )
                    .into_response();
            }
            Request::Exec {
                command,
                stdin,
                timeout_ms,
                ..
            } => Reply::Exec {
                exit_code: if timeout_ms == 1 { None } else { Some(3) },
                stdout: [command.as_bytes(), &stdin].concat(),
                stderr: b"warn".to_vec(),
                truncated: false,
                timed_out: timeout_ms == 1,
            },
            Request::Read { path, max_bytes } => match files.get(&path) {
                None => Reply::NotFound,
                Some(c) if c.len() as u64 > max_bytes => Reply::TooLarge {
                    size: c.len() as u64,
                },
                Some(c) => Reply::Content { content: c.clone() },
            },
            Request::Write {
                path,
                content,
                expect,
            } => match (expect, files.get(&path)) {
                (Some(expect), Some(current)) if &expect != current => Reply::Conflict,
                (Some(_), None) => Reply::Conflict,
                _ => {
                    files.insert(path, content);
                    Reply::Written
                }
            },
            Request::Glob { .. } => Reply::Paths {
                paths: files.keys().cloned().collect(),
                truncated: false,
            },
            Request::Grep { pattern, path, .. } => {
                if path == "missing" {
                    Reply::NotFound
                } else {
                    Reply::Matches {
                        matches: files
                            .iter()
                            .filter(|(_, c)| String::from_utf8_lossy(c).contains(&pattern))
                            .map(|(p, c)| GrepMatch {
                                path: p.clone(),
                                line: 1,
                                text: String::from_utf8_lossy(c).into_owned(),
                            })
                            .collect(),
                    }
                }
            }
        };
        Json(reply).into_response()
    }

    async fn sync(
        State(fake): State<Arc<Fake>>,
        uri: axum::http::Uri,
        headers: HeaderMap,
    ) -> Response {
        assert!(authorized(&headers));
        if uri.query() == Some("park=true") {
            fake.parks.fetch_add(1, Ordering::SeqCst);
        }
        let n = fake.syncs.fetch_add(1, Ordering::SeqCst);
        if let Some(started) = &fake.block_sync {
            started.notify_one();
            return std::future::pending().await;
        }
        if n == 0 && fake.fail_sync_once {
            return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        Json(json!({"committed": n + 1})).into_response()
    }

    async fn serve(fake: Arc<Fake>) -> Url {
        let app = Router::new()
            .route("/v1/swarms/{id}/sandbox/me", get(me))
            .route("/v1/swarms/{id}/sandbox/calls", post(calls))
            .route("/v1/swarms/{id}/sandbox/sync", post(sync))
            .with_state(fake);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.ok() });
        url
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext {
            tool_call_id: "call-1".into(),
            agent_path: "root".into(),
            job: None,
        }
    }

    #[tokio::test]
    async fn a_member_without_a_container_keeps_its_local_workspace() {
        let url = serve(Arc::new(Fake::default())).await;
        let member = SwarmSandbox::probe(Arc::new(Auth(url)), SWARM.into())
            .await
            .unwrap();
        assert!(member.is_none());
    }

    pub(crate) async fn blocked_workspace() -> (SwarmSandbox, Arc<tokio::sync::Notify>) {
        let started = Arc::new(tokio::sync::Notify::new());
        let fake = Arc::new(Fake {
            enabled: true,
            block_sync: Some(started.clone()),
            ..Fake::default()
        });
        let member = SwarmSandbox::probe(Arc::new(Auth(serve(fake).await)), SWARM.into())
            .await
            .unwrap()
            .unwrap();
        (member, started)
    }

    pub(crate) async fn flaky_workspace() -> (SwarmSandbox, impl Fn() -> usize) {
        let fake = Arc::new(Fake {
            enabled: true,
            fail_sync_once: true,
            ..Fake::default()
        });
        let member = SwarmSandbox::probe(Arc::new(Auth(serve(fake.clone()).await)), SWARM.into())
            .await
            .unwrap()
            .unwrap();
        (member, move || fake.syncs.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn checkpoint_retries_a_failed_sync_and_skips_clean_boundaries() {
        let (member, syncs) = flaky_workspace().await;
        assert!(member.checkpoint().await.is_err());
        member.checkpoint().await.unwrap();
        member.checkpoint().await.unwrap();
        assert_eq!(syncs(), 2);
        member
            .call(
                &Request::Write {
                    path: "dirty".into(),
                    content: b"edit".to_vec(),
                    expect: None,
                },
                OP_TIMEOUT,
            )
            .await
            .unwrap();
        member.checkpoint().await.unwrap();
        assert_eq!(syncs(), 3);
        // Turn end still scans unconditionally, including background edits.
        assert_eq!(member.sync().await.unwrap(), 4);
    }

    #[tokio::test]
    async fn a_queued_call_keeps_asking_and_a_running_one_keeps_the_container() {
        let fake = Arc::new(Fake {
            enabled: true,
            queued_calls: 2,
            ..Fake::default()
        });
        let member = SwarmSandbox::probe(Arc::new(Auth(serve(fake.clone()).await)), SWARM.into())
            .await
            .unwrap()
            .unwrap();
        member
            .write_file(&ctx(), "a", b"a".to_vec(), None)
            .await
            .unwrap();
        assert_eq!(fake.calls.load(Ordering::SeqCst), 4);

        let job = Running::start(&member.running);
        member.end_turn().await.unwrap();
        assert_eq!(fake.parks.load(Ordering::SeqCst), 0);
        drop(job);
        member.end_turn().await.unwrap();
        assert_eq!(fake.parks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn the_tools_map_onto_member_calls_and_back() {
        let fake = Arc::new(Fake {
            enabled: true,
            ..Fake::default()
        });
        let url = serve(fake.clone()).await;
        let member = SwarmSandbox::probe(Arc::new(Auth(url)), SWARM.into())
            .await
            .unwrap()
            .expect("the member has a container");
        let info = member.describe().await.unwrap();
        assert_eq!(info.description, "a container");
        assert_eq!(info.commands, ["cargo"]);
        // A sync point reports how many mounts the server committed.
        assert_eq!(member.sync().await.unwrap(), 1);
        assert_eq!(fake.syncs.load(Ordering::SeqCst), 1);

        // The first call meets a starting pod and is retried.
        let out = member
            .exec(
                &ctx(),
                RemoteExecRequest {
                    command: "echo hi".into(),
                    cwd: "crates".into(),
                    env: vec![("A".into(), "1".into())],
                    stdin: b"<in>".to_vec(),
                    timeout: Duration::from_secs(5),
                    max_output_bytes: 1024,
                    read_only: true,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            out,
            RemoteExecOutput {
                exit_code: Some(3),
                stdout: b"echo hi<in>".to_vec(),
                stderr: b"warn".to_vec(),
                truncated: false,
                timed_out: false,
            }
        );
        let sent = fake.seen.lock().unwrap()[0].clone();
        assert_eq!(
            sent,
            json!({"op": "exec", "command": "echo hi", "cwd": "crates", "env": [["A", "1"]],
                   "stdin": "PGluPg==", "timeoutMs": 5000, "maxOutputBytes": 1024, "readOnly": true})
        );

        let timed_out = member
            .exec(
                &ctx(),
                RemoteExecRequest {
                    command: "sleep 9".into(),
                    cwd: String::new(),
                    env: Vec::new(),
                    stdin: Vec::new(),
                    timeout: Duration::from_millis(1),
                    max_output_bytes: 1024,
                    read_only: false,
                },
            )
            .await
            .unwrap();
        assert!(timed_out.timed_out);
        assert_eq!(timed_out.exit_code, None);

        // Every slot held: a clear error, not an endless retry.
        let full = member
            .exec(
                &ctx(),
                RemoteExecRequest {
                    command: "full".into(),
                    cwd: String::new(),
                    env: Vec::new(),
                    stdin: Vec::new(),
                    timeout: Duration::from_secs(1),
                    max_output_bytes: 1024,
                    read_only: false,
                },
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(full.contains("all 2 member containers are held"), "{full}");

        assert_eq!(
            member.read_file(&ctx(), "a.txt", 10).await,
            Err(RemoteFsError::NotFound)
        );
        member
            .write_file(&ctx(), "a.txt", b"hello world".to_vec(), None)
            .await
            .unwrap();
        assert_eq!(
            member.read_file(&ctx(), "a.txt", 5).await,
            Err(RemoteFsError::TooLarge(11))
        );
        assert_eq!(
            member.read_file(&ctx(), "a.txt", 64).await.unwrap(),
            b"hello world"
        );
        assert_eq!(
            member
                .write_file(&ctx(), "a.txt", b"x".to_vec(), Some(b"stale".to_vec()))
                .await,
            Err(RemoteFsError::Conflict)
        );
        member
            .write_file(
                &ctx(),
                "a.txt",
                b"bye".to_vec(),
                Some(b"hello world".to_vec()),
            )
            .await
            .unwrap();
        assert_eq!(member.glob(&ctx(), "**").await.unwrap(), ["a.txt"]);
        let matches = member.grep(&ctx(), "bye", "", 10).await.unwrap();
        assert_eq!(
            matches,
            [RemoteGrepMatch {
                path: "a.txt".into(),
                line: 1,
                text: "bye".into()
            }]
        );
        assert!(member.grep(&ctx(), "bye", "missing", 10).await.is_err());
    }
}
