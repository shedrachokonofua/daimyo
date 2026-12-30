//! The server-side git smart-HTTP proxy (§10.3).
//!
//! A sandbox holds no credentials (§10). When a workload runs a command in
//! one, the exec gets an exec-scoped git proxy token ([`GitExecEnv`]) and a
//! git config that sends it to `/v1/git/` on this server. The route
//! ([`router`]) verifies the token, resolves the workload's live git grants
//! ([`GitGrantSource`]), applies the same rules the sidecar's git port does
//! ([`daimyo_types::git_route`], [`daimyo_types::git_receive`]), checks an
//! optional lease fence ([`LeaseFence`]), injects the grant's upstream
//! credential, and streams the exchange to the forge.
//!
//! Bodies are streamed both ways. Only the `git-receive-pack` command block
//! (the pkt-lines up to the first flush) is buffered, and only for a scoped
//! write grant or a fenced token, so the ref updates can be checked before
//! a byte reaches the forge; the packfile that follows is never buffered.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::Response;
use base64::Engine;
use bytes::Bytes;
use chrono::Utc;
use daimyo_identity::{Authenticator, GitFenceClaim, GitProxyIdentity, TaskTokenIssuer};
use daimyo_sandbox::{ExecEnv, ExecEnvContext, SandboxError};
use daimyo_types::crd::GitAccess;
use daimyo_types::git_pattern::RepoPattern;
use daimyo_types::git_receive::{CommandBlock, MAX_GIT_COMMAND_BLOCK_BYTES, ScanOutcome};
use daimyo_types::git_route::{GitEndpoint, GitGrantRule, GitRequest, classify};
use daimyo_types::grants::IssuedGrant;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::workload::Workload;
use futures::{StreamExt, TryStreamExt};
use serde_json::json;
use tracing::Instrument;
use url::Url;

/// The path prefix the proxy serves under.
pub const GIT_PROXY_PATH: &str = "/v1/git/";

/// Seconds a git proxy token outlives its exec's timeout, so a command that
/// ends right at its deadline is not refused mid-request.
const TOKEN_GRACE_SECONDS: i64 = 30;

/// How long fetch requests reuse a workload's grants before reading them
/// again. Pushes always read them fresh.
const GRANTS_CACHE_TTL: Duration = Duration::from_secs(15);

/// How long an upstream connect may take.
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// How long an upstream may stay silent mid-exchange. Long, because a forge
/// may think for minutes before answering a large push.
const UPSTREAM_READ_TIMEOUT: Duration = Duration::from_secs(900);

/// Request headers forwarded to the forge; everything else, the caller's
/// `Authorization` included, is dropped.
const FORWARDED_REQUEST_HEADERS: [HeaderName; 5] = [
    header::CONTENT_TYPE,
    header::ACCEPT,
    header::CONTENT_ENCODING,
    header::USER_AGENT,
    HeaderName::from_static("git-protocol"),
];

/// Response headers relayed back to git.
const RELAYED_RESPONSE_HEADERS: [HeaderName; 5] = [
    header::CONTENT_TYPE,
    header::CACHE_CONTROL,
    header::EXPIRES,
    header::PRAGMA,
    header::CONTENT_ENCODING,
];

/// The git grants a workload holds right now (§9.1).
#[async_trait]
pub trait GitGrantSource: Send + Sync {
    /// The workload's live grants, in grants-file order: what its sidecar
    /// enforces. Empty once the grants are revoked.
    async fn git_grants(&self, principal: &Principal) -> Result<Vec<IssuedGrant>, Problem>;
}

/// Decides whether a lease fence still holds for a principal (roadmap #16).
#[async_trait]
pub trait LeaseFence: Send + Sync {
    /// Whether the lease on `fence.resource` is held with exactly
    /// `fence.fencing_token` by a machine instance the principal hosts:
    /// its own session, or the swarm it is a member of.
    async fn holds(&self, principal: &Principal, fence: &GitFenceClaim) -> Result<bool, Problem>;

    /// The fences of the exclusive leases held now by machine instances the
    /// principal's own session hosts: what a swarm sandbox exec is bound to
    /// when its swarm fences pushes by lease. Swarm-hosted leases are not
    /// any one member's, so they are not included.
    async fn held(&self, principal: &Principal) -> Result<Vec<GitFenceClaim>, Problem>;
}

/// A [`LeaseFence`] that knows no leases: every fence is stale. For
/// deployments without machines, and the default when none is configured.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoLeases;

#[async_trait]
impl LeaseFence for NoLeases {
    async fn holds(&self, _: &Principal, _: &GitFenceClaim) -> Result<bool, Problem> {
        Ok(false)
    }

    async fn held(&self, _: &Principal) -> Result<Vec<GitFenceClaim>, Problem> {
        Ok(Vec::new())
    }
}

/// The server's git proxy: token verification, grant resolution, the fence
/// check and the upstream client (§10.3).
pub struct GitProxy {
    authenticator: Arc<Authenticator>,
    grants: Arc<dyn GitGrantSource>,
    fences: Arc<dyn LeaseFence>,
    client: reqwest::Client,
}

impl GitProxy {
    /// A proxy verifying tokens with `authenticator`, resolving grants from
    /// `grants` and fences from `fences`. Upstreams are reached over the
    /// system roots plus `extra_ca_pem`, when given.
    pub fn new(
        authenticator: Arc<Authenticator>,
        grants: Arc<dyn GitGrantSource>,
        fences: Arc<dyn LeaseFence>,
        extra_ca_pem: Option<&[u8]>,
    ) -> Result<Self, String> {
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(UPSTREAM_CONNECT_TIMEOUT)
            .read_timeout(UPSTREAM_READ_TIMEOUT);
        if let Some(pem) = extra_ca_pem {
            for cert in reqwest::Certificate::from_pem_bundle(pem)
                .map_err(|err| format!("the git proxy CA bundle does not parse: {err}"))?
            {
                builder = builder.add_root_certificate(cert);
            }
        }
        let client = builder
            .build()
            .map_err(|err| format!("the git proxy client does not build: {err}"))?;
        Ok(Self {
            authenticator,
            grants,
            fences,
            client,
        })
    }
}

impl std::fmt::Debug for GitProxy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitProxy").finish_non_exhaustive()
    }
}

/// The `/v1/git/{*path}` route over `proxy`. Authentication is the exec
/// token, so the route sits outside the API's bearer layer.
pub fn router(proxy: Arc<GitProxy>) -> Router {
    Router::new()
        .route("/v1/git/{*path}", axum::routing::any(serve))
        .with_state(proxy)
}

/// Everything the git listener serves: the `/v1/git/{*path}` route and,
/// for every other path, a 404 problem. Sandboxes reach only this listener
/// (`[sandbox.gitProxy] listen`, port 8082 in the chart), never the API's.
pub fn listener_router(proxy: Arc<GitProxy>) -> Router {
    crate::routes::catch_panics(router(proxy).fallback(crate::routes::no_route))
        .layer(axum::middleware::from_fn(crate::request_context))
}

async fn serve(
    State(proxy): State<Arc<GitProxy>>,
    method: Method,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    // The raw path, never axum's percent-decoded `Path`: an escaped
    // repository path must reach `classify` escaped so it is refused, as the
    // sidecar refuses it, rather than decoded into one a grant matches.
    let Some(path) = uri
        .path()
        .strip_prefix(GIT_PROXY_PATH.trim_end_matches('/'))
    else {
        return git_problem(Problem::new(ProblemKind::NotFound));
    };
    match proxy
        .forward(method, path, uri.query(), headers, body)
        .await
    {
        Ok(response) => response,
        Err(problem) => git_problem(problem),
    }
}

impl GitProxy {
    async fn forward(
        &self,
        method: Method,
        path: &str,
        query: Option<&str>,
        headers: HeaderMap,
        body: Body,
    ) -> Result<Response, Problem> {
        let identity = self.identity(&headers).await?;
        let request = classify(path, query).ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(
                "only /<repo>.git/{info/refs,git-upload-pack,git-receive-pack} are proxied",
            )
        })?;
        let expected = match request.endpoint {
            GitEndpoint::InfoRefs => Method::GET,
            GitEndpoint::UploadPack | GitEndpoint::ReceivePack => Method::POST,
        };
        if method != expected {
            return Err(Problem::new(ProblemKind::NotFound)
                .with_detail(format!("{method} is not served on this git path")));
        }
        let grants = self.grants.git_grants(&identity.principal).await?;
        let (grant, rule) = select(&grants, &request)?;
        let IssuedGrant::Git {
            name,
            upstream,
            token,
            ..
        } = grant
        else {
            unreachable!("select only returns git grants");
        };
        let span = tracing::info_span!(
            "git_proxy",
            sub = %identity.principal.sub(),
            sandbox = %identity.sandbox,
            exec = %identity.exec,
            grant = %name,
            repo = %request.repo,
            push = request.push,
        );
        async move {
            let body = if request.endpoint == GitEndpoint::ReceivePack {
                self.checked_push(&identity, &rule, &headers, body).await?
            } else {
                if request.push {
                    self.check_fence(&identity).await?;
                }
                reqwest::Body::wrap_stream(body.into_data_stream())
            };

            let base = upstream.as_str().trim_end_matches('/');
            let target = match query {
                Some(query) => format!("{base}{path}?{query}"),
                None => format!("{base}{path}"),
            };
            let mut upstream_headers = reqwest::header::HeaderMap::new();
            for name in &FORWARDED_REQUEST_HEADERS {
                for value in headers.get_all(name) {
                    upstream_headers.append(name.clone(), value.clone());
                }
            }
            let basic = base64::engine::general_purpose::STANDARD
                .encode(format!("oauth2:{}", token.expose()));
            let mut credential = HeaderValue::try_from(format!("Basic {basic}")).map_err(|_| {
                Problem::new(ProblemKind::Internal)
                    .with_detail("the git grant token is not a header")
            })?;
            credential.set_sensitive(true);
            upstream_headers.insert(header::AUTHORIZATION, credential);

            let response = self
                .client
                .request(method, &target)
                .headers(upstream_headers)
                .body(body)
                .send()
                .await
                .map_err(|err| {
                    tracing::warn!(error = %err.without_url(), "git upstream request failed");
                    bad_gateway("the git upstream could not be reached")
                })?;
            relay(response)
        }
        .instrument(span)
        .await
    }

    /// Verifies the `Authorization: Bearer` exec token.
    async fn identity(&self, headers: &HeaderMap) -> Result<GitProxyIdentity, Problem> {
        let token = crate::auth::bearer_header(headers)?;
        self.authenticator
            .verify_git_proxy_token(&token)
            .await
            .map_err(|err| {
                tracing::info!(reason = %err, "git proxy token refused");
                Problem::new(ProblemKind::Unauthenticated)
                    .with_detail(format!("git proxy token refused: {err}"))
            })
    }

    /// Refuses a push when the token is fenced and a lease is gone: the
    /// fence the caller bound, every lease the server bound for a swarm
    /// sandbox call, and, for such a call made holding none, always.
    async fn check_fence(&self, identity: &GitProxyIdentity) -> Result<(), Problem> {
        if identity.lease_required && identity.held_fences.is_empty() {
            tracing::warn!("refused fenced git push: no lease held when the command started");
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(
                    "git push refused: this command started while the member held no lease; \
                     acquire the lease, then run the push again",
                )
                .with_extra("code", json!("fenced")));
        }
        for fence in identity.fence.iter().chain(&identity.held_fences) {
            if !self.fences.holds(&identity.principal, fence).await? {
                tracing::warn!(resource = %fence.resource, token = fence.fencing_token, "refused fenced git push: lease not held");
                return Err(fenced(fence));
            }
        }
        Ok(())
    }

    /// The upstream body of a `git-receive-pack`: for a scoped grant or a
    /// fenced token, the command block is read and checked first, then
    /// replayed ahead of the unbuffered rest of the stream.
    async fn checked_push(
        &self,
        identity: &GitProxyIdentity,
        rule: &GitGrantRule,
        headers: &HeaderMap,
        body: Body,
    ) -> Result<reqwest::Body, Problem> {
        if !rule.is_scoped() {
            // Unscoped grants push anything the forge accepts; a fence is
            // still checked before a byte goes upstream.
            self.check_fence(identity).await?;
            return Ok(reqwest::Body::wrap_stream(body.into_data_stream()));
        }
        if headers
            .get(header::CONTENT_ENCODING)
            .is_some_and(|value| value.as_bytes() != b"identity")
        {
            return Err(refused(
                "compressed git-receive-pack cannot be validated against scoped git refs",
            ));
        }
        let mut stream = body.into_data_stream();
        let mut prefix = Vec::new();
        let command = loop {
            let next = stream.next().await;
            let eof = next.is_none();
            if let Some(chunk) = next {
                let chunk = chunk.map_err(|_| {
                    Problem::new(ProblemKind::InvalidInput)
                        .with_detail("failed to read git-receive-pack body")
                })?;
                prefix.extend_from_slice(&chunk);
            }
            match daimyo_types::git_receive::scan_command_block(&prefix, eof) {
                ScanOutcome::NeedMore if prefix.len() > MAX_GIT_COMMAND_BLOCK_BYTES => {
                    return Err(Problem::new(ProblemKind::PayloadTooLarge)
                        .with_detail("git-receive-pack command block exceeds validation limit"));
                }
                ScanOutcome::NeedMore if eof => {
                    return Err(refused("git-receive-pack command list incomplete"));
                }
                ScanOutcome::NeedMore => {}
                ScanOutcome::EmptyProbe => break CommandBlock::empty(),
                ScanOutcome::Complete(command) => break command,
                ScanOutcome::Invalid(reason) => {
                    tracing::warn!(%reason, "refused scoped git push");
                    return Err(refused(&reason));
                }
            }
        };
        if let Err(reason) = rule.check_command(&command) {
            tracing::warn!(%reason, "refused scoped git push");
            return Err(refused(&reason));
        }
        self.check_fence(identity).await?;
        tracing::info!(
            refs = ?command
                .updates
                .iter()
                .map(|u| u.refname.as_str())
                .collect::<Vec<_>>(),
            "forwarding scoped git push"
        );
        let rest = stream.map_err(std::io::Error::other);
        let replay = futures::stream::once(async move { Ok(Bytes::from(prefix)) }).chain(rest);
        Ok(reqwest::Body::wrap_stream(replay))
    }
}

/// The grant serving `request`: the first git grant, in grants-file order,
/// whose repository pattern matches and whose access allows it (the
/// sidecar's "first matching route wins"). Invalid grants are skipped, as
/// the sidecar skips them.
fn select<'a>(
    grants: &'a [IssuedGrant],
    request: &GitRequest<'_>,
) -> Result<(&'a IssuedGrant, GitGrantRule), Problem> {
    let mut covered = false;
    for grant in grants {
        let Some(Ok(rule)) = GitGrantRule::from_issued(grant) else {
            continue;
        };
        if !rule.pattern.matches_repo(request.repo) {
            continue;
        }
        covered = true;
        if rule.allows(request) {
            return Ok((grant, rule));
        }
    }
    Err(
        Problem::new(ProblemKind::PolicyDenied).with_detail(if covered {
            format!("{} is granted read-only: push is refused", request.repo)
        } else {
            format!("{} is not covered by any git grant", request.repo)
        }),
    )
}

/// Relays the forge's answer, streaming its body. Redirects are never
/// followed or relayed (a credential must not follow one), and a forge
/// that refuses the injected credential answers 502 rather than a 401
/// that would make git prompt for one.
fn relay(response: reqwest::Response) -> Result<Response, Problem> {
    let status = response.status();
    if status.is_redirection() {
        return Err(bad_gateway("the git upstream answered with a redirect"));
    }
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return Err(bad_gateway(
            "the git upstream refused the granted credential",
        ));
    }
    let mut builder = Response::builder().status(status.as_u16());
    for name in &RELAYED_RESPONSE_HEADERS {
        for value in response.headers().get_all(name) {
            builder = builder.header(name, value);
        }
    }
    let stream = response.bytes_stream().map_err(std::io::Error::other);
    builder
        .body(Body::from_stream(stream))
        .map_err(|_| bad_gateway("the git upstream answered with unusable headers"))
}

fn refused(reason: &str) -> Problem {
    Problem::new(ProblemKind::PolicyDenied).with_detail(format!("git push refused: {reason}"))
}

fn fenced(fence: &GitFenceClaim) -> Problem {
    Problem::new(ProblemKind::Conflict)
        .with_detail(format!(
            "the lease on {} with fencing token {} is no longer held",
            fence.resource, fence.fencing_token
        ))
        .with_extra("code", json!("fenced"))
}

fn bad_gateway(detail: &str) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(detail.to_owned())
}

/// A problem as git shows it: the status line plus a short body. A 401
/// carries no `WWW-Authenticate` challenge, so git never asks for a
/// password the sandbox does not have.
fn git_problem(problem: Problem) -> Response {
    let mut response = crate::problem_response(problem);
    response.headers_mut().remove(header::WWW_AUTHENTICATE);
    if response.status() == StatusCode::SERVICE_UNAVAILABLE
        && response.headers().get(header::RETRY_AFTER).is_none()
    {
        *response.status_mut() = StatusCode::BAD_GATEWAY;
    }
    response
}

/// Adds the exec-scoped git proxy credential to every exec a workload runs
/// (§10.3).
///
/// The variables configure git for that one command through
/// `GIT_CONFIG_COUNT`/`GIT_CONFIG_KEY_<n>`/`GIT_CONFIG_VALUE_<n>`:
/// `http.<proxy base>.extraHeader = Authorization: Bearer <token>`, so git
/// sends the token only to the proxy, plus per-command
/// `url.<proxy>...insteadOf` rewrites solely for unambiguous granted origins
/// so direct HTTPS remotes route through the proxy without persisting proxy
/// URLs or credentials in `.git/config`. `DAIMYO_GIT_URL` names the base so a
/// script can build remote URLs (`$DAIMYO_GIT_URL<group>/<project>.git`), and
/// `GIT_TERMINAL_PROMPT=0` prevents interactive prompts. Nothing else, and
/// never an upstream credential, enters the sandbox.
pub struct GitExecEnv {
    issuer: Arc<TaskTokenIssuer>,
    base_url: Url,
    fences: Arc<dyn LeaseFence>,
    grants: Option<Arc<dyn GitGrantSource>>,
}

impl GitExecEnv {
    /// Mints tokens with `issuer` for the proxy at `base_url` (its
    /// `/v1/git/` URL, as sandboxes reach it), checking requested fences
    /// against `fences`.
    pub fn new(issuer: Arc<TaskTokenIssuer>, base_url: Url, fences: Arc<dyn LeaseFence>) -> Self {
        Self {
            issuer,
            base_url,
            fences,
            grants: None,
        }
    }

    /// Reads the workload's live git grants from `grants` to emit per-command
    /// `url.<proxy>...insteadOf` rewrites for granted origins.
    pub fn with_grants(mut self, grants: Arc<dyn GitGrantSource>) -> Self {
        self.grants = Some(grants);
        self
    }
}

impl std::fmt::Debug for GitExecEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitExecEnv")
            .field("base_url", &self.base_url.as_str())
            .finish_non_exhaustive()
    }
}

/// The `/v1/git/` base under `public_base_url`, with a trailing slash.
pub fn git_proxy_base(public_base_url: &Url) -> Url {
    let mut base = public_base_url.clone();
    let path = format!("{}{}", base.path().trim_end_matches('/'), GIT_PROXY_PATH);
    base.set_path(&path);
    base.set_query(None);
    base.set_fragment(None);
    base
}

#[async_trait]
impl ExecEnv for GitExecEnv {
    async fn env(&self, ctx: ExecEnvContext<'_>) -> daimyo_sandbox::Result<Vec<(String, String)>> {
        if !matches!(ctx.principal, Principal::Workload { .. }) {
            if ctx.git_fence.is_some() {
                return Err(SandboxError::Invalid {
                    detail: "gitFence needs a task or session caller".to_owned(),
                });
            }
            return Ok(Vec::new());
        }
        if ctx.held_leases && ctx.git_fence.is_some() {
            return Err(SandboxError::Invalid {
                detail: "a swarm sandbox call's fence is the server's, not the caller's".to_owned(),
            });
        }
        let fence = ctx.git_fence.map(|fence| GitFenceClaim {
            resource: fence.resource.clone(),
            fencing_token: fence.fencing_token,
        });
        if let Some(fence) = &fence {
            let held = self
                .fences
                .holds(ctx.principal, fence)
                .await
                .map_err(|problem| SandboxError::Refused(Box::new(problem)))?;
            if !held {
                return Err(SandboxError::Refused(Box::new(fenced(fence))));
            }
        }
        let index = match ctx
            .env
            .iter()
            .rev()
            .find(|(name, _)| name == "GIT_CONFIG_COUNT")
        {
            Some((_, count)) => count.parse::<usize>().map_err(|_| SandboxError::Invalid {
                detail: "GIT_CONFIG_COUNT must be a non-negative integer".to_owned(),
            })?,
            None => 0,
        };
        let timeout = chrono::TimeDelta::from_std(ctx.timeout).unwrap_or(chrono::TimeDelta::MAX);
        let exp = Utc::now()
            .checked_add_signed(timeout)
            .and_then(|at| at.checked_add_signed(chrono::TimeDelta::seconds(TOKEN_GRACE_SECONDS)))
            .unwrap_or(chrono::DateTime::<Utc>::MAX_UTC);
        let token = if ctx.held_leases {
            // Found here, never named by the caller: the leases its session
            // holds as the command starts.
            let held = self
                .fences
                .held(ctx.principal)
                .await
                .map_err(|problem| SandboxError::Refused(Box::new(problem)))?;
            self.issuer
                .issue_git_proxy_held(ctx.principal, ctx.sandbox, ctx.exec, held, exp)
                .await
        } else {
            self.issuer
                .issue_git_proxy(ctx.principal, ctx.sandbox, ctx.exec, fence, exp)
                .await
        };
        let token = token.map_err(|err| {
            SandboxError::Refused(Box::new(
                Problem::new(ProblemKind::Unavailable)
                    .with_detail(format!("the git proxy token could not be issued: {err}"))
                    .with_extra("retry_after", json!(5)),
            ))
        })?;
        let grants = match &self.grants {
            Some(source) => match source.git_grants(ctx.principal).await {
                Ok(grants) => grants,
                Err(problem) => {
                    tracing::warn!(
                        sub = %ctx.principal.sub(),
                        sandbox = %ctx.sandbox,
                        exec = %ctx.exec,
                        detail = ?problem.detail,
                        "git proxy could not read grants for origin rewrites; omitting rewrites"
                    );
                    Vec::new()
                }
            },
            None => Vec::new(),
        };
        Ok(git_config_env_with_grants(
            &self.base_url,
            &token,
            &grants,
            index,
        ))
    }
}

/// The variables that make git send `Authorization: Bearer <token>` to
/// `base` only, as git config entry `index` (after any the caller set), and
/// disable interactive prompts.
pub fn git_config_env(base: &Url, token: &str, index: usize) -> Vec<(String, String)> {
    git_config_env_with_grants(base, token, &[], index)
}

/// Like [`git_config_env`], plus per-command `url.<proxy>...insteadOf`
/// rewrites derived solely from unambiguous granted git origins in `grants`.
pub fn git_config_env_with_grants(
    base: &Url,
    token: &str,
    grants: &[IssuedGrant],
    index: usize,
) -> Vec<(String, String)> {
    let mut env = vec![
        (
            format!("GIT_CONFIG_KEY_{index}"),
            format!("http.{}.extraHeader", base.as_str()),
        ),
        (
            format!("GIT_CONFIG_VALUE_{index}"),
            format!("Authorization: Bearer {token}"),
        ),
    ];
    let mut next = index + 1;
    for (source, target) in git_origin_rewrites(base, grants) {
        env.push((
            format!("GIT_CONFIG_KEY_{next}"),
            format!("url.{target}.insteadOf"),
        ));
        env.push((format!("GIT_CONFIG_VALUE_{next}"), source));
        next += 1;
    }
    env.push(("GIT_CONFIG_COUNT".to_owned(), next.to_string()));
    env.push(("DAIMYO_GIT_URL".to_owned(), base.as_str().to_owned()));
    env.push(("GIT_TERMINAL_PROMPT".to_owned(), "0".to_owned()));
    env
}

/// Derives `(upstream_prefix, proxy_prefix)` `insteadOf` rewrites for
/// unambiguous valid git grants, sorted longest-prefix first and deduplicated.
fn git_origin_rewrites(base: &Url, grants: &[IssuedGrant]) -> Vec<(String, String)> {
    let proxy = base.as_str().trim_end_matches('/');
    let candidates: Vec<(Option<String>, RepoPattern, GitAccess)> = grants
        .iter()
        .filter_map(|grant| {
            let IssuedGrant::Git {
                upstream,
                repo,
                access,
                ..
            } = grant
            else {
                return None;
            };
            let rule = GitGrantRule::from_issued(grant)?.ok()?;
            debug_assert_eq!(rule.pattern, RepoPattern::parse(repo).ok()?);
            Some((normalized_upstream(upstream), rule.pattern, *access))
        })
        .collect();

    let mut rewrites = Vec::new();
    for (i, (upstream, pattern, access)) in candidates.iter().enumerate() {
        let Some(upstream) = upstream.as_deref() else {
            continue;
        };
        // Skip grants that share matching repositories with another valid
        // grant on a different upstream, because the proxy's hostless
        // `/v1/git/<repo>.git` route selects the first matching grant:
        // earlier grants shadow reads/writes; a later write grant receives
        // pushes that fall through an earlier read grant.
        let shadowed_by_earlier = candidates[..i].iter().any(|(other_up, other_pat, _)| {
            other_up.as_deref() != Some(upstream) && patterns_overlap(other_pat, pattern)
        });
        let push_falls_through = *access == GitAccess::Read
            && candidates[(i + 1)..]
                .iter()
                .any(|(other_up, other_pat, other_access)| {
                    other_up.as_deref() != Some(upstream)
                        && *other_access == GitAccess::Write
                        && patterns_overlap(other_pat, pattern)
                });
        if shadowed_by_earlier || push_falls_through {
            continue;
        }
        let (source, target) = match pattern {
            RepoPattern::Group(group) => {
                (format!("{upstream}/{group}/"), format!("{proxy}/{group}/"))
            }
            RepoPattern::Exact(repo) => (
                format!("{upstream}/{repo}.git"),
                format!("{proxy}/{repo}.git"),
            ),
        };
        if source != target {
            rewrites.push((source, target));
        }
    }
    rewrites.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));
    rewrites.dedup();
    rewrites
}

fn normalized_upstream(upstream: &Url) -> Option<String> {
    if !matches!(upstream.scheme(), "http" | "https")
        || upstream.host_str().is_none()
        || !upstream.username().is_empty()
        || upstream.password().is_some()
        || upstream.query().is_some()
        || upstream.fragment().is_some()
    {
        return None;
    }
    Some(upstream.as_str().trim_end_matches('/').to_owned())
}

fn patterns_overlap(a: &RepoPattern, b: &RepoPattern) -> bool {
    a.within(b) || b.within(a)
}

/// A workload's git grants and when they were read.
type CachedGrants = (Instant, Arc<Vec<IssuedGrant>>);

/// The production [`GitGrantSource`]: the grants file the workload's own
/// sidecar enforces, read back through the launch backend (§9.1, X5), so
/// renewals and revocations reach the proxy exactly as they reach the pod.
///
/// Fetches reuse a workload's grants for [`GRANTS_CACHE_TTL`]; pushes never
/// use the cache.
pub struct WorkloadGitGrants {
    store: daimyo_store::Store,
    backend: Arc<dyn daimyo_launcher::Backend>,
    cache: Mutex<HashMap<Workload, CachedGrants>>,
}

impl WorkloadGitGrants {
    /// Reads grants through `engine`'s store and backend.
    pub fn new(engine: Arc<daimyo_engine::EngineDeps>) -> Self {
        Self::from_parts(engine.store.share(), engine.backend.clone())
    }

    /// Reads grants directly through `store` and `backend`, so the same grant
    /// source and cache can be shared before `EngineDeps` is assembled.
    pub fn from_parts(
        store: daimyo_store::Store,
        backend: Arc<dyn daimyo_launcher::Backend>,
    ) -> Self {
        Self {
            store,
            backend,
            cache: Mutex::new(HashMap::new()),
        }
    }

    async fn read(&self, workload: &Workload) -> Result<Vec<IssuedGrant>, Problem> {
        let store_down = |err: daimyo_store::StoreError| {
            tracing::warn!(error = %err, "git proxy could not read workload grants");
            Problem::new(ProblemKind::Unavailable)
                .with_detail("the workload's grants could not be read")
                .with_extra("retry_after", json!(5))
        };
        let handle = {
            let mut conn = self.store.engine_conn().await.map_err(store_down)?;
            let state = daimyo_store::grant_state::get_workload(&mut conn, workload)
                .await
                .map_err(store_down)?;
            if state.is_none_or(|state| state.grant_revoked_epoch.is_some()) {
                return Ok(Vec::new());
            }
            match workload {
                Workload::Task(id) => daimyo_store::tasks::get(&mut conn, id)
                    .await
                    .map_err(store_down)?
                    .and_then(|row| row.backend_handle),
                Workload::Session(id) => daimyo_store::sessions::get(&mut conn, id)
                    .await
                    .map_err(store_down)?
                    .and_then(|row| row.pod_handle),
            }
        };
        let Some(handle) = handle else {
            return Ok(Vec::new());
        };
        let file = self
            .backend
            .read_grants(&daimyo_launcher::Handle(handle))
            .await
            .map_err(|err| {
                tracing::warn!(error = %err, "git proxy could not read the workload's grants file");
                Problem::new(ProblemKind::Unavailable)
                    .with_detail("the workload's grants could not be read")
                    .with_extra("retry_after", json!(5))
            })?;
        if file.revoked {
            return Ok(Vec::new());
        }
        Ok(file
            .grants
            .into_iter()
            .filter(|grant| matches!(grant, IssuedGrant::Git { .. }))
            .collect())
    }
}

#[async_trait]
impl GitGrantSource for WorkloadGitGrants {
    async fn git_grants(&self, principal: &Principal) -> Result<Vec<IssuedGrant>, Problem> {
        let Some(workload) = principal.workload() else {
            return Ok(Vec::new());
        };
        if let Some((at, grants)) = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(workload)
            && at.elapsed() < GRANTS_CACHE_TTL
        {
            return Ok(grants.as_ref().clone());
        }
        let grants = self.read(workload).await?;
        let mut cache = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.retain(|_, (at, _)| at.elapsed() < GRANTS_CACHE_TTL);
        cache.insert(workload.clone(), (Instant::now(), Arc::new(grants.clone())));
        Ok(grants)
    }
}

/// The production [`LeaseFence`]: the lease row, share-locked for the
/// check, and the host of the machine instance holding it.
pub struct StoreLeaseFence {
    store: daimyo_store::Store,
}

impl StoreLeaseFence {
    /// Checks fences in `store`.
    pub fn new(store: daimyo_store::Store) -> Self {
        Self { store }
    }
}

#[async_trait]
impl LeaseFence for StoreLeaseFence {
    async fn holds(&self, principal: &Principal, fence: &GitFenceClaim) -> Result<bool, Problem> {
        let store_down = |err: daimyo_store::StoreError| {
            tracing::warn!(error = %err, "git proxy could not check a lease fence");
            Problem::new(ProblemKind::Unavailable)
                .with_detail("the lease fence could not be checked")
                .with_extra("retry_after", json!(5))
        };
        let org = principal.org();
        let mut tx = self.store.org_tx(org).await.map_err(store_down)?;
        let holder = daimyo_store::leases::fence_holder(
            &mut tx,
            org.as_str(),
            &fence.resource,
            fence.fencing_token,
        )
        .await
        .map_err(store_down)?;
        tx.commit().await.map_err(|err| store_down(err.into()))?;
        Ok(holder.is_some_and(|(kind, id)| fence_host_matches(principal, &kind, &id)))
    }

    async fn held(&self, principal: &Principal) -> Result<Vec<GitFenceClaim>, Problem> {
        let Some(Workload::Session(session)) = principal.workload() else {
            return Ok(Vec::new());
        };
        let store_down = |err: daimyo_store::StoreError| {
            tracing::warn!(error = %err, "git proxy could not list held leases");
            Problem::new(ProblemKind::Unavailable)
                .with_detail("the member's leases could not be read")
                .with_extra("retry_after", json!(5))
        };
        let org = principal.org();
        let mut tx = self.store.org_tx(org).await.map_err(store_down)?;
        let held = daimyo_store::leases::held_by_session(&mut tx, org.as_str(), session.as_str())
            .await
            .map_err(store_down)?;
        tx.commit().await.map_err(|err| store_down(err.into()))?;
        Ok(held
            .into_iter()
            .map(|(resource, fencing_token)| GitFenceClaim {
                resource,
                fencing_token,
            })
            .collect())
    }
}

/// Whether a lease holder hosted by `(kind, id)` belongs to `principal`: a
/// `session` instance hosted by the principal's own session, or a `swarm`
/// instance of the swarm the principal is a signed member of.
pub fn fence_host_matches(principal: &Principal, kind: &str, id: &str) -> bool {
    match kind {
        "session" => matches!(
            principal.workload(),
            Some(Workload::Session(session)) if session.as_str() == id
        ),
        "swarm" => principal
            .swarm()
            .is_some_and(|swarm| swarm.id.as_str() == id),
        _ => false,
    }
}
