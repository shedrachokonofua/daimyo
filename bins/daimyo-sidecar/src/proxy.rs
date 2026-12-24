//! Reverse proxy: strip the client's credentials, inject the grant's, stream the body.
//!
//! Client credentials are both `Authorization` and `x-api-key`: Anthropic
//! clients such as Claude Code (§6.3) send their placeholder key in
//! `x-api-key` when pointed at the model grant with `ANTHROPIC_API_KEY`,
//! and LiteLLM's `/v1/messages` reads that header too, so it must never
//! reach the upstream next to the grant's `Authorization`.
//!
//! M2 adds `git` (port [`ports::GIT`](daimyo_types::contract::ports::GIT), path-restricted) and
//! `http` (port [`ports::HTTP`](daimyo_types::contract::ports::HTTP), named path prefixes) as new
//! modules beside this one; both reuse [`forward`].

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use daimyo_types::contract::ports;
use http::{Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

use crate::config::{Listener, ProxyRoute};
use crate::error::Error;

/// The Anthropic API key header, a client credential the proxy strips.
pub(crate) const X_API_KEY: http::HeaderName = http::HeaderName::from_static("x-api-key");

/// The upstream connector: TLS for `https` upstreams, cleartext for `http`.
pub type Connector = HttpsConnector<HttpConnector>;

/// Shared upstream client. Cheap to clone; the connection pool is reused.
pub type ProxyClient = Client<Connector, Incoming>;

/// An upstream client for bodies the MCP allowlist read whole (§9.1).
pub type BufferedClient = Client<Connector, Full<Bytes>>;

/// An upstream client that streams a validated prefix followed by remaining `Incoming` frames
/// (used for scoped `git-receive-pack` pushes without buffering the packfile).
pub type PrefixedClient = Client<Connector, PrefixedBody>;

/// Streaming request body yielding a validated prefix chunk followed by the rest
/// of `Incoming`, re-checking live Git write grants on every frame so a push
/// that stalls mid-packfile across live revocation aborts immediately (R3 G2).
pub struct PrefixedBody {
    prefix: Option<Bytes>,
    rest: Incoming,
    grants_watch: Option<Arc<crate::grants::GrantsWatch>>,
    target: String,
    revoked_abort: Arc<std::sync::atomic::AtomicBool>,
}

impl PrefixedBody {
    fn new(
        prefix: Bytes,
        rest: Incoming,
        grants_watch: Option<Arc<crate::grants::GrantsWatch>>,
        target: String,
        revoked_abort: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        let prefix = (!prefix.is_empty()).then_some(prefix);
        Self {
            prefix,
            rest,
            grants_watch,
            target,
            revoked_abort,
        }
    }

    fn check_active(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !git_write_grant_still_active(self.grants_watch.as_ref(), &self.target, None) {
            self.revoked_abort.store(true, Ordering::SeqCst);
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "git grant revoked mid-push",
            )));
        }
        Ok(())
    }
}

impl Body for PrefixedBody {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if let Some(chunk) = self.prefix.take() {
            if let Err(err) = self.check_active() {
                return std::task::Poll::Ready(Some(Err(err)));
            }
            return std::task::Poll::Ready(Some(Ok(Frame::data(chunk))));
        }
        match std::pin::Pin::new(&mut self.rest).poll_frame(cx) {
            std::task::Poll::Ready(Some(Ok(frame))) => {
                if let Err(err) = self.check_active() {
                    return std::task::Poll::Ready(Some(Err(err)));
                }
                std::task::Poll::Ready(Some(Ok(frame)))
            }
            std::task::Poll::Ready(Some(Err(err))) => {
                std::task::Poll::Ready(Some(Err(Box::new(err))))
            }
            std::task::Poll::Ready(None) => {
                // One final check at EOF before hyper terminates the chunked
                // stream so a push that stalled right before the final 0-chunk
                // cannot complete after revocation (R3 G2).
                if let Err(err) = self.check_active() {
                    return std::task::Poll::Ready(Some(Err(err)));
                }
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.prefix.is_none() && self.rest.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let prefix_len = self.prefix.as_ref().map_or(0, |b| b.len() as u64);
        let rest = self.rest.size_hint();
        let mut hint = SizeHint::new();
        hint.set_lower(rest.lower().saturating_add(prefix_len));
        if let Some(upper) = rest.upper() {
            hint.set_upper(upper.saturating_add(prefix_len));
        }
        hint
    }
}

/// The W3C trace-context header the proxy continues (§15.4).
const TRACEPARENT: http::HeaderName = http::HeaderName::from_static("traceparent");

/// The task's root span, from the pod's `TRACEPARENT` (§13.3), read once.
pub fn task_root() -> Option<&'static str> {
    static ROOT: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    ROOT.get_or_init(|| std::env::var(daimyo_types::contract::env::TRACEPARENT).ok())
        .as_deref()
}

/// Opens the span of one proxied call and propagates it upstream (§15.4).
///
/// The span continues the caller's `traceparent` when it sent a valid one,
/// else the task's root span (`root`). The upstream request carries this
/// span's `traceparent`, or the parent's when spans are not exported, so the
/// upstream joins the task's trace either way. Log lines inside the span
/// carry the workload's id (`daimyo.task_id` or `daimyo.session_id`) and
/// `trace_id`; the span also names the run as `gen_ai.conversation.id`.
pub fn trace<B>(
    request: &mut Request<B>,
    workload: &daimyo_types::workload::Workload,
    root: Option<&str>,
) -> tracing::Span {
    let parent = request
        .headers()
        .get(&TRACEPARENT)
        .and_then(|value| value.to_str().ok())
        .into_iter()
        .chain(root)
        .find_map(|value| {
            daimyo_telemetry::parse_traceparent(value)
                .map(|context| (value.trim().to_owned(), context))
        });
    let span = match workload {
        daimyo_types::workload::Workload::Task(task) => tracing::info_span!(
            "sidecar.proxy",
            daimyo.task_id = task.as_str(),
            "gen_ai.conversation.id" = task.as_str(),
            trace_id = tracing::field::Empty,
            method = %request.method(),
            path = %request.uri().path(),
        ),
        daimyo_types::workload::Workload::Session(session) => tracing::info_span!(
            "sidecar.proxy",
            daimyo.session_id = session.as_str(),
            "gen_ai.conversation.id" = session.as_str(),
            trace_id = tracing::field::Empty,
            method = %request.method(),
            path = %request.uri().path(),
        ),
    };
    let Some((parent, context)) = parent else {
        return span;
    };
    span.record("trace_id", format!("{:032x}", context.trace_id()));
    daimyo_telemetry::set_remote_parent(&span, &parent);
    let outbound = daimyo_telemetry::traceparent_of(&span).unwrap_or(parent);
    if let Ok(value) = http::HeaderValue::from_str(&outbound) {
        request.headers_mut().insert(TRACEPARENT, value);
    }
    span
}

/// The header LiteLLM's router hook reads as a request's session key.
const SESSION_ID: http::HeaderName = http::HeaderName::from_static("x-session-id");

/// Names the workload as the session of a model call, unless the caller
/// named one. The model gateway's router keeps a session on one model and
/// keeps a model that refused its content off it (Moira's session pin and
/// content-refusal exclusion); without a key every turn of a writer session
/// was routed afresh, and a model that refused a task's context was picked
/// again on its next call.
pub fn session_header<B>(request: &mut Request<B>, workload: &daimyo_types::workload::Workload) {
    if request.headers().contains_key(&SESSION_ID) {
        return;
    }
    if let Ok(value) = http::HeaderValue::from_str(workload.as_str()) {
        request.headers_mut().insert(SESSION_ID, value);
    }
}

/// The upstream clients every proxy listener shares, built once at startup.
#[derive(Clone)]
pub struct Clients {
    /// Streams request bodies through unbuffered.
    pub streaming: ProxyClient,
    /// Sends bodies the MCP allowlist read whole (§9.1).
    pub buffered: BufferedClient,
    /// Streams scoped `git-receive-pack` pushes (validated command prefix + unbuffered packfile).
    pub git_streaming: PrefixedClient,
    /// Streams a file as the body of a brokered tool call (§9.6).
    pub files: crate::files::FilesClient,
    /// Where the `$file` and `$out` paths of those calls resolve (§9.6).
    pub(crate) roots: Arc<crate::files::FileRoots>,
    /// The active Kubernetes CA's connection pool, replaced on CA rotation.
    kubernetes: Arc<std::sync::Mutex<Option<(String, ProxyClient)>>>,
    /// MCP identities and per-parent-turn child-call budgets.
    pub(crate) agents: Arc<crate::agents::AgentState>,
    /// The turns that already used their one `ask_user`.
    pub(crate) ask: Arc<crate::ask::AskState>,
    /// Per-model cooldown expiry instants for `fallbackModels` failover.
    pub(crate) model_cooldowns: Arc<std::sync::Mutex<HashMap<String, Instant>>>,
    /// Number of in-flight `git-receive-pack` pushes currently being proxied.
    pub(crate) in_flight_git_writes: Arc<AtomicUsize>,
}

/// RAII counter for an in-flight `git-receive-pack` request.
struct GitWriteGuard(Arc<AtomicUsize>);

impl GitWriteGuard {
    fn enter(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(counter))
    }
}

impl Drop for GitWriteGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Clients {
    /// Builds both clients over one connector trusting `tls`'s roots.
    pub fn new(tls: rustls::ClientConfig) -> Self {
        let connector = HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .build();
        Self {
            streaming: Client::builder(TokioExecutor::new()).build(connector.clone()),
            buffered: Client::builder(TokioExecutor::new()).build(connector.clone()),
            git_streaming: Client::builder(TokioExecutor::new()).build(connector.clone()),
            files: Client::builder(TokioExecutor::new()).build(connector),
            roots: Arc::new(crate::files::FileRoots::from_env()),
            kubernetes: Arc::new(std::sync::Mutex::new(None)),
            agents: Arc::default(),
            ask: Arc::default(),
            model_cooldowns: Arc::new(std::sync::Mutex::new(HashMap::new())),
            in_flight_git_writes: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Number of `git-receive-pack` pushes currently in flight.
    pub fn in_flight_git_writes(&self) -> usize {
        self.in_flight_git_writes.load(Ordering::Acquire)
    }

    /// Resolves `$file` and `$out` paths inside `roots` instead of the
    /// pod's own layout.
    pub fn with_file_roots(mut self, roots: crate::files::FileRoots) -> Self {
        self.roots = Arc::new(roots);
        self
    }

    /// Reuses the API server pool until the grants file rotates its CA bundle.
    fn kubernetes(&self, ca_pem: &str) -> Result<ProxyClient, Error> {
        let mut cached = self
            .kubernetes
            .lock()
            .expect("Kubernetes client cache poisoned");
        if let Some((ca, client)) = cached.as_ref()
            && ca == ca_pem
        {
            return Ok(client.clone());
        }
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
            roots
                .add(cert.map_err(|error| Error::KubernetesCa(error.to_string()))?)
                .map_err(|error| Error::KubernetesCa(error.to_string()))?;
        }
        if roots.is_empty() {
            return Err(Error::KubernetesCa(
                "no certificates in the bundle".to_owned(),
            ));
        }
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(Error::Tls)?
        .with_root_certificates(roots)
        .with_no_client_auth();
        let connector = HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .build();
        let client = Client::builder(TokioExecutor::new()).build(connector);
        *cached = Some((ca_pem.to_owned(), client.clone()));
        Ok(client)
    }
}

/// The TLS client configuration for https upstreams (§9.1).
///
/// Trusts the system roots plus every certificate in `extra_ca`, a PEM
/// bundle for upstreams behind a private CA. A system root that does not
/// parse is skipped with a warning; an unreadable or empty `extra_ca` fails
/// startup, since the operator asked for it. The aws-lc-rs provider is
/// named explicitly so the config never depends on a process default.
pub fn tls_config(extra_ca: Option<&Path>) -> Result<rustls::ClientConfig, Error> {
    let mut roots = rustls::RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    for error in &native.errors {
        tracing::warn!(%error, "could not load a system CA certificate");
    }
    let (_, skipped) = roots.add_parsable_certificates(native.certs);
    if skipped > 0 {
        tracing::warn!(skipped, "skipped unparsable system CA certificates");
    }
    if let Some(path) = extra_ca {
        let ca_error = |reason: String| Error::CaBundle {
            path: path.to_path_buf(),
            reason,
        };
        let certs = CertificateDer::pem_file_iter(path)
            .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
            .map_err(|error| ca_error(error.to_string()))?;
        if certs.is_empty() {
            return Err(ca_error("no certificates in the bundle".to_owned()));
        }
        for cert in certs {
            roots
                .add(cert)
                .map_err(|error| ca_error(error.to_string()))?;
        }
    }
    if roots.is_empty() {
        tracing::warn!("no trusted CA certificates; https upstreams will fail");
    }
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(Error::Tls)?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(config)
}

/// Forwards `request` through the first route of `listener` whose rule accepts it.
///
/// On the `mcp` port, `POST /daimyo/mcp` is answered by the built-in memory
/// MCP server before any grant route (§11c.3), whether or not the task holds
/// an `mcp` grant. A request no rule accepts, or that a rule rejects, gets a
/// bare 403; the body carries no grant material (§9.2).
pub async fn dispatch(
    listener: &Listener,
    grants: &daimyo_types::grants::GrantsFile,
    grants_watch: Option<&Arc<crate::grants::GrantsWatch>>,
    clients: &Clients,
    policy: Option<std::sync::Arc<crate::policy::PolicyState>>,
    journal: Option<crate::journal::JournalHandle>,
    request: Request<Incoming>,
) -> Response<ProxyBody> {
    let memory = grants.memory.as_ref();
    if listener.bind.port() == ports::MCP
        && *request.method() == http::Method::POST
        && request.uri().path() == crate::agents::MCP_PATH
    {
        return crate::agents::serve_mcp(grants, Arc::clone(&clients.agents), request).await;
    }
    // The built-in `daimyo` endpoint precedes every grant route (§11c.3).
    if listener.bind.port() == ports::MCP
        && *request.method() == http::Method::POST
        && request.uri().path() == crate::memory::MCP_PATH
    {
        return crate::memory::serve_mcp(grants, &clients.ask, request).await;
    }
    let path = request
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_owned())
        .unwrap_or_else(|| "/".to_owned());
    for route in &listener.routes {
        // The `s3` grant decides and re-signs the request itself (§9.1).
        if let crate::config::PathRule::S3(s3) = &route.rule {
            return crate::s3::forward(route, s3, memory, clients, request).await;
        }
        if let Some(target) = route.rule.target(&path) {
            return forward(
                route,
                &target,
                grants,
                grants_watch,
                clients,
                policy.clone(),
                journal.clone(),
                grants.workload.as_str(),
                request,
            )
            .await;
        }
    }
    problem(StatusCode::FORBIDDEN, "forbidden")
}

/// Forwards `request` to `route`'s upstream at `target`, injecting the credential.
///
/// The inbound `Authorization` and `x-api-key` headers are removed before the
/// grant's credential is set, so a client can never override or observe it.
/// Request and response bodies are streamed as frames and never buffered — except on the MCP
/// grant, which reads the request body whole so a set tool allowlist can decide
/// and a same-origin redirect can replay it, and reads JSON responses whole to
/// filter `tools/list` (§9.1). A call the grant's file rules cover is not
/// forwarded at all: the sidecar moves the file itself (§9.6). `conversation`
/// is the workload id, the run an MCP request names to the gateway.
#[allow(clippy::too_many_arguments)]
pub async fn forward(
    route: &ProxyRoute,
    target: &str,
    grants: &daimyo_types::grants::GrantsFile,
    grants_watch: Option<&Arc<crate::grants::GrantsWatch>>,
    clients: &Clients,
    policy: Option<std::sync::Arc<crate::policy::PolicyState>>,
    journal: Option<crate::journal::JournalHandle>,
    conversation: &str,
    request: Request<Incoming>,
) -> Response<ProxyBody> {
    let method = request.method().clone();
    let started = Instant::now();

    // HTTP upgrades need a bidirectional tunnel, not the ordinary body stream.
    // Reject before sending either the request or the credential upstream.
    if matches!(route.rule, crate::config::PathRule::Kubernetes { .. })
        && (request.headers().contains_key(header::UPGRADE)
            || request
                .headers()
                .get_all(header::CONNECTION)
                .iter()
                .any(|value| {
                    value
                        .as_bytes()
                        .split(|byte| *byte == b',')
                        .any(|token| token.trim_ascii().eq_ignore_ascii_case(b"upgrade"))
                }))
    {
        record(&method, target, StatusCode::NOT_IMPLEMENTED, 0, started);
        return problem(
            StatusCode::NOT_IMPLEMENTED,
            "Kubernetes HTTP upgrades are not supported",
        );
    }
    let upstream_target = if route.gateway && route.bind.port() == ports::MODEL {
        gateway_target(&route.upstream, target)
    } else {
        target
    };
    let upstream_uri = match join_upstream(&route.upstream, upstream_target) {
        Ok(uri) => uri,
        Err(error) => {
            record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
            tracing::debug!(error = %error, "rejecting request with an unjoinable target");
            return problem(StatusCode::BAD_GATEWAY, "bad gateway");
        }
    };

    if matches!(route.rule, crate::config::PathRule::Mcp { .. }) {
        // A standalone `GET` is the Streamable-HTTP notification stream. It is
        // answered here, never upstream: the gateway (LiteLLM) caps the
        // sessions per caller and may evict only those with no request in
        // flight, and an open standalone stream counts as one, so every agent
        // holding it pins its sessions until the cap rejects new ones. The
        // spec lets a server answer 405 to say it offers no such stream, and
        // clients (omp included) then neither retry nor fail the server. Only
        // server-pushed notifications are given up; POST and DELETE forward.
        if method == http::Method::GET {
            record(&method, target, StatusCode::METHOD_NOT_ALLOWED, 0, started);
            let mut response = problem(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
            response.headers_mut().insert(
                header::ALLOW,
                http::HeaderValue::from_static("POST, DELETE"),
            );
            return response;
        }
        let tools = route.tools.clone().filter(|tools| !tools.is_empty());
        // A grant with file rules may answer a call by moving a file
        // through one of the task's http grants (§9.6).
        let files = (!route.files.is_empty()).then(|| crate::files::Broker {
            rules: &route.files,
            grants,
            client: &clients.files,
            roots: &clients.roots,
        });
        return crate::mcp::forward(
            route,
            target,
            &clients.buffered,
            upstream_uri,
            request,
            tools,
            policy,
            journal.clone(),
            files,
            conversation,
            started,
        )
        .await;
    }
    if let crate::config::PathRule::Git {
        refs,
        expected_old_sha,
        fast_forward_only,
        allow_push_options,
        ..
    } = &route.rule
        && method == http::Method::POST
        && is_git_receive_pack_target(target)
    {
        if *fast_forward_only {
            tracing::warn!(%target, "refused git push: fastForwardOnly cannot be enforced by proxy");
            record(&method, target, StatusCode::FORBIDDEN, 0, started);
            return problem(
                StatusCode::FORBIDDEN,
                "git fastForwardOnly cannot be enforced without ancestry verification",
            );
        }
        let guard = GitWriteGuard::enter(&clients.in_flight_git_writes);
        if refs.is_some() || expected_old_sha.is_some() || !*allow_push_options {
            return forward_scoped_git_receive_pack(
                route,
                target,
                &clients.git_streaming,
                upstream_uri,
                request,
                method,
                refs.as_deref(),
                expected_old_sha.as_deref(),
                *allow_push_options,
                grants_watch,
                guard,
                started,
            )
            .await;
        }
        if !git_write_grant_still_active(grants_watch, target, None) {
            record(&method, target, StatusCode::FORBIDDEN, 0, started);
            return problem(
                StatusCode::FORBIDDEN,
                "git grant revoked before push could be forwarded",
            );
        }
        return forward_unscoped_git_receive_pack(
            route,
            target,
            &clients.git_streaming,
            upstream_uri,
            request,
            method,
            grants_watch,
            guard,
            started,
        )
        .await;
    }
    if route.bind.port() == ports::MODEL && route.gateway && method == http::Method::POST {
        // The model gateway owns retry, fallback, cooldown and replay for this
        // grant. Enforce the effective model allowlist, forward one request,
        // and never treat an error status as a trigger to issue another request.
        let (mut parts, body) = request.into_parts();
        parts.headers.remove(header::AUTHORIZATION);
        parts.headers.remove(X_API_KEY);
        parts.headers.remove(header::HOST);
        parts.headers.remove(header::CONTENT_LENGTH);
        parts.headers.remove(header::TRANSFER_ENCODING);
        route.credential.apply(&mut parts.headers);
        let collected = match Limited::new(body, MAX_MODEL_FALLBACK_BODY_BYTES)
            .collect()
            .await
        {
            Ok(collected) => collected.to_bytes(),
            Err(error) => {
                if error.is::<http_body_util::LengthLimitError>() {
                    record(&method, target, StatusCode::PAYLOAD_TOO_LARGE, 0, started);
                    return problem(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
                }
                record(&method, target, StatusCode::BAD_REQUEST, 0, started);
                return problem(StatusCode::BAD_REQUEST, "incomplete request body");
            }
        };
        let requested_model = serde_json::from_slice::<serde_json::Value>(&collected)
            .ok()
            .and_then(|v| {
                v.get("model")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
            });
        let allowed = requested_model
            .as_deref()
            .is_some_and(|model| route.models.iter().any(|allowed| allowed == model));
        if !allowed {
            record(&method, target, StatusCode::FORBIDDEN, 0, started);
            return problem(
                StatusCode::FORBIDDEN,
                "requested model is not permitted by this grant",
            );
        }
        let mut req_builder = Request::builder().method(parts.method).uri(upstream_uri);
        if let Some(headers) = req_builder.headers_mut() {
            *headers = parts.headers;
            if let Ok(len) = http::HeaderValue::from_str(&collected.len().to_string()) {
                headers.insert(header::CONTENT_LENGTH, len);
            }
        }
        let upstream = match req_builder.body(Full::new(collected)) {
            Ok(req) => req,
            Err(error) => {
                tracing::debug!(error = %error, "failed building upstream gateway model request");
                record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
                return problem(StatusCode::BAD_GATEWAY, "bad gateway");
            }
        };
        return match clients.buffered.request(upstream).await {
            Ok(response) => {
                let status = response.status();
                let bytes = response.body().size_hint().lower();
                record(&method, target, status, bytes, started);
                let is_sse = response
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .is_some_and(|value| value.starts_with("text/event-stream"));
                if status.is_success() && is_sse {
                    gateway_sse_response(response.map(ProxyBody::upstream))
                } else {
                    response.map(ProxyBody::upstream)
                }
            }
            Err(error) => {
                record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
                tracing::debug!(error = %error, "upstream gateway model request failed");
                problem(StatusCode::BAD_GATEWAY, "bad gateway")
            }
        };
    }
    if route.bind.port() == ports::MODEL
        && !route.fallbacks.is_empty()
        && method == http::Method::POST
    {
        return forward_model_with_fallbacks(
            route,
            target,
            clients,
            upstream_uri,
            request,
            method,
            started,
        )
        .await;
    }
    let kubernetes_client;
    let client = if let crate::config::PathRule::Kubernetes { ca_pem } = &route.rule {
        kubernetes_client = match clients.kubernetes(ca_pem) {
            Ok(client) => client,
            Err(error) => {
                tracing::debug!(%error, "Kubernetes TLS configuration failed");
                record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
                return problem(StatusCode::BAD_GATEWAY, "bad gateway");
            }
        };
        &kubernetes_client
    } else {
        &clients.streaming
    };
    forward_plain(
        route,
        target,
        client,
        upstream_uri,
        request,
        method,
        started,
    )
    .await
}

/// Whether `target` (path + optional query) addresses `git-receive-pack`.
fn is_git_receive_pack_target(target: &str) -> bool {
    let path = target.split('?').next().unwrap_or(target);
    path.ends_with("/git-receive-pack")
}

/// Re-checks the live grants file before injecting Git credentials and
/// forwarding a `git-receive-pack` request upstream so a push that stalled
/// across revocation or narrowing cannot proceed with the captured credential (R2 §2.3).
fn git_write_grant_still_active(
    grants_watch: Option<&Arc<crate::grants::GrantsWatch>>,
    target: &str,
    command: Option<&crate::git_receive::CommandBlock>,
) -> bool {
    let Some(watch) = grants_watch else {
        return true;
    };
    let live = watch.current();
    if live.revoked {
        return false;
    }
    let Ok(cfg) = crate::config::SidecarConfig::fixed(live) else {
        return false;
    };
    cfg.routes.iter().any(|route| {
        if route.bind.port() != ports::GIT {
            return false;
        }
        let crate::config::PathRule::Git {
            access: daimyo_types::crd::GitAccess::Write,
            refs,
            expected_old_sha,
            fast_forward_only,
            allow_push_options,
            ..
        } = &route.rule
        else {
            return false;
        };
        if *fast_forward_only {
            return false;
        }
        if route.rule.target(target).is_none() {
            return false;
        }
        if let Some(command) = command
            && (!command.updates.is_empty() || command.push_options)
            && crate::git_receive::validate_receive_pack_command(
                command,
                refs.as_deref(),
                expected_old_sha.as_deref(),
                *allow_push_options,
            )
            .is_err()
        {
            return false;
        }
        true
    })
}

#[allow(clippy::too_many_arguments)]
async fn forward_scoped_git_receive_pack(
    route: &ProxyRoute,
    target: &str,
    client: &PrefixedClient,
    upstream_uri: http::Uri,
    request: Request<Incoming>,
    method: http::Method,
    refs: Option<&[daimyo_types::git_pattern::RefPattern]>,
    expected_old_sha: Option<&str>,
    allow_push_options: bool,
    grants_watch: Option<&Arc<crate::grants::GrantsWatch>>,
    guard: GitWriteGuard,
    started: Instant,
) -> Response<ProxyBody> {
    let (mut parts, mut body) = request.into_parts();
    if let Some(encoding) = parts.headers.get(header::CONTENT_ENCODING)
        && !encoding
            .to_str()
            .is_ok_and(|value| value.trim().eq_ignore_ascii_case("identity"))
    {
        record(&method, target, StatusCode::FORBIDDEN, 0, started);
        return problem(
            StatusCode::FORBIDDEN,
            "compressed git-receive-pack cannot be validated against scoped git refs",
        );
    }

    // Read only enough frames to parse the flush-terminated (`0000`) pkt-line
    // command block, leaving the rest of the packfile unbuffered in `body`.
    // Race against the grants watch so a push that stalls in the command block
    // and never sends another byte aborts immediately on live revocation and
    // releases `guard` for `--wait-drain` (R3 Follow-up 2).
    let mut prefix = Vec::new();
    let command = loop {
        let next = tokio::select! {
            biased;
            () = wait_for_git_write_revoked(grants_watch, target, None) => {
                drop(guard);
                tracing::warn!(%target, "aborted stalled scoped git-receive-pack command block on live revocation");
                record(&method, target, StatusCode::FORBIDDEN, 0, started);
                return problem(
                    StatusCode::FORBIDDEN,
                    "git grant revoked while reading push command block",
                );
            }
            frame = body.frame() => frame,
        };
        let eof = match next {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    prefix.extend_from_slice(&data);
                }
                false
            }
            Some(Err(_)) => {
                record(&method, target, StatusCode::BAD_REQUEST, 0, started);
                return problem(
                    StatusCode::BAD_REQUEST,
                    "failed to read git-receive-pack body",
                );
            }
            None => true,
        };
        match crate::git_receive::scan_command_block(&prefix, eof) {
            crate::git_receive::ScanOutcome::NeedMore => {
                if prefix.len() > crate::git_receive::MAX_GIT_COMMAND_BLOCK_BYTES {
                    record(&method, target, StatusCode::PAYLOAD_TOO_LARGE, 0, started);
                    return problem(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "git-receive-pack command block exceeds validation limit",
                    );
                }
            }
            crate::git_receive::ScanOutcome::EmptyProbe => {
                break crate::git_receive::CommandBlock::empty();
            }
            crate::git_receive::ScanOutcome::Complete(command) => break command,
            crate::git_receive::ScanOutcome::Invalid(reason) => {
                tracing::warn!(%target, %reason, "refused scoped git push");
                record(&method, target, StatusCode::FORBIDDEN, 0, started);
                return problem(StatusCode::FORBIDDEN, "git push refused by ref scope");
            }
        }
    };

    if !allow_push_options && command.push_options {
        tracing::warn!(
            %target,
            "refused git push: {}",
            crate::git_receive::PUSH_OPTIONS_REFUSED
        );
        record(&method, target, StatusCode::FORBIDDEN, 0, started);
        return problem(
            StatusCode::FORBIDDEN,
            "git push refused: push options are not allowed on this grant",
        );
    }

    if !command.updates.is_empty()
        && let Err(reason) = crate::git_receive::validate_receive_pack_updates(
            &command.updates,
            refs,
            expected_old_sha,
        )
    {
        tracing::warn!(%target, %reason, "refused scoped git push");
        record(&method, target, StatusCode::FORBIDDEN, 0, started);
        return problem(StatusCode::FORBIDDEN, "git push refused by ref scope");
    }

    // Re-check live grants right after reading the command block (before
    // injecting credentials or connecting upstream) so a push that stalled
    // across revocation is refused cleanly (R2 §2.3).
    if !git_write_grant_still_active(grants_watch, target, Some(&command)) {
        tracing::warn!(%target, "refused stalled git push: grant was revoked during command read");
        record(&method, target, StatusCode::FORBIDDEN, 0, started);
        return problem(
            StatusCode::FORBIDDEN,
            "git grant revoked before push could be forwarded",
        );
    }

    parts.headers.remove(header::AUTHORIZATION);
    parts.headers.remove(X_API_KEY);
    parts.headers.remove(header::HOST);
    route.credential.apply(&mut parts.headers);
    let revoked_abort = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut upstream = Request::from_parts(
        parts,
        PrefixedBody::new(
            Bytes::from(prefix),
            body,
            grants_watch.cloned(),
            target.to_owned(),
            Arc::clone(&revoked_abort),
        ),
    );
    *upstream.uri_mut() = upstream_uri;

    let outcome = tokio::select! {
        biased;
        () = wait_for_git_write_revoked(grants_watch, target, Some(&command)) => {
            drop(guard);
            tracing::warn!(%target, "aborted stalled scoped git-receive-pack push on live revocation");
            record(&method, target, StatusCode::FORBIDDEN, 0, started);
            return problem(
                StatusCode::FORBIDDEN,
                "git grant revoked while streaming push",
            );
        }
        res = client.request(upstream) => res,
    };
    match outcome {
        Ok(response) => {
            let status = response.status();
            let resp_bytes = response.body().size_hint().lower();
            record(&method, target, status, resp_bytes, started);
            response.map(move |body| ProxyBody::upstream_with_guard(body, guard))
        }
        Err(error) => {
            if revoked_abort.load(Ordering::SeqCst) {
                tracing::warn!(%target, "aborted in-flight git-receive-pack push: grant revoked mid-packfile");
                record(&method, target, StatusCode::FORBIDDEN, 0, started);
                return problem(
                    StatusCode::FORBIDDEN,
                    "git grant revoked while streaming push",
                );
            }
            record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
            tracing::debug!(error = %error, "upstream git-receive-pack request failed");
            problem(StatusCode::BAD_GATEWAY, "bad gateway")
        }
    }
}

/// Streams an unscoped `git-receive-pack` push through [`PrefixedBody`] so
/// live revocation during a stalled packfile aborts the upstream stream (R3 G2).
#[allow(clippy::too_many_arguments)]
async fn forward_unscoped_git_receive_pack(
    route: &ProxyRoute,
    target: &str,
    client: &PrefixedClient,
    upstream_uri: http::Uri,
    request: Request<Incoming>,
    method: http::Method,
    grants_watch: Option<&Arc<crate::grants::GrantsWatch>>,
    guard: GitWriteGuard,
    started: Instant,
) -> Response<ProxyBody> {
    let (mut parts, body) = request.into_parts();
    parts.headers.remove(header::AUTHORIZATION);
    parts.headers.remove(X_API_KEY);
    parts.headers.remove(header::HOST);
    route.credential.apply(&mut parts.headers);
    let revoked_abort = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut upstream = Request::from_parts(
        parts,
        PrefixedBody::new(
            Bytes::new(),
            body,
            grants_watch.cloned(),
            target.to_owned(),
            Arc::clone(&revoked_abort),
        ),
    );
    *upstream.uri_mut() = upstream_uri;

    let outcome = tokio::select! {
        biased;
        () = wait_for_git_write_revoked(grants_watch, target, None) => {
            drop(guard);
            tracing::warn!(%target, "aborted stalled unscoped git-receive-pack push on live revocation");
            record(&method, target, StatusCode::FORBIDDEN, 0, started);
            return problem(
                StatusCode::FORBIDDEN,
                "git grant revoked while streaming push",
            );
        }
        res = client.request(upstream) => res,
    };
    match outcome {
        Ok(response) => {
            let status = response.status();
            let resp_bytes = response.body().size_hint().lower();
            record(&method, target, status, resp_bytes, started);
            response.map(move |body| ProxyBody::upstream_with_guard(body, guard))
        }
        Err(error) => {
            if revoked_abort.load(Ordering::SeqCst) {
                tracing::warn!(%target, "aborted unscoped git-receive-pack push: grant revoked mid-packfile");
                record(&method, target, StatusCode::FORBIDDEN, 0, started);
                return problem(
                    StatusCode::FORBIDDEN,
                    "git grant revoked while streaming push",
                );
            }
            record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
            tracing::debug!(error = %error, "upstream unscoped git-receive-pack request failed");
            problem(StatusCode::BAD_GATEWAY, "bad gateway")
        }
    }
}

/// Completes as soon as the live grants watch observes that the Git write grant
/// for `target` (and optional parsed `updates`) is no longer active.
async fn wait_for_git_write_revoked(
    grants_watch: Option<&Arc<crate::grants::GrantsWatch>>,
    target: &str,
    command: Option<&crate::git_receive::CommandBlock>,
) {
    let Some(watch) = grants_watch else {
        std::future::pending::<()>().await;
        return;
    };
    let mut ticker = tokio::time::interval(Duration::from_millis(25));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticker.tick().await;
        if !git_write_grant_still_active(Some(watch), target, command) {
            return;
        }
    }
}

/// The unfiltered path every other grant takes.
async fn forward_plain(
    route: &ProxyRoute,
    target: &str,
    client: &ProxyClient,
    upstream_uri: http::Uri,
    request: Request<Incoming>,
    method: http::Method,
    started: Instant,
) -> Response<ProxyBody> {
    forward_plain_with_guard(
        route,
        target,
        client,
        upstream_uri,
        request,
        method,
        None,
        started,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn forward_plain_with_guard(
    route: &ProxyRoute,
    target: &str,
    client: &ProxyClient,
    upstream_uri: http::Uri,
    request: Request<Incoming>,
    method: http::Method,
    guard: Option<GitWriteGuard>,
    started: Instant,
) -> Response<ProxyBody> {
    let (mut parts, body) = request.into_parts();
    parts.headers.remove(header::AUTHORIZATION);
    parts.headers.remove(X_API_KEY);
    parts.headers.remove(header::HOST);
    route.credential.apply(&mut parts.headers);
    let mut upstream = Request::from_parts(parts, body);
    *upstream.uri_mut() = upstream_uri;

    match client.request(upstream).await {
        Ok(response) => {
            let status = response.status();
            let bytes = response.body().size_hint().lower();
            record(&method, target, status, bytes, started);
            response.map(move |body| match guard {
                Some(guard) => ProxyBody::upstream_with_guard(body, guard),
                None => ProxyBody::upstream(body),
            })
        }
        Err(error) => {
            record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
            tracing::debug!(error = %error, "upstream request failed");
            problem(StatusCode::BAD_GATEWAY, "bad gateway")
        }
    }
}

/// Max model request body buffered when `fallbackModels` is configured (32 MiB,
/// large enough for multi-screenshot vision requests).
const MAX_MODEL_FALLBACK_BODY_BYTES: usize = 32 * 1024 * 1024;
const COOLDOWN_RATE_LIMIT: Duration = Duration::from_secs(60);
const COOLDOWN_TIER_EXHAUSTED: Duration = Duration::from_secs(300);
const COOLDOWN_RATE_LIMIT_MAX: Duration = Duration::from_secs(900);
const COOLDOWN_UPSTREAM_5XX: Duration = Duration::from_secs(15);
const COOLDOWN_ACCESS_REFUSAL: Duration = Duration::from_secs(300);

fn is_budget_exhausted(body: &[u8]) -> bool {
    let lower = String::from_utf8_lossy(body).to_ascii_lowercase();
    lower.contains("budget has been exceeded")
        || lower.contains("exceededbudget")
        || lower.contains("exceededtokenbudget")
        || lower.contains("budget_exceeded")
}

/// Computes how long to bench a rate-limited (429) model before retrying it.
///
/// Honors `Retry-After` (delta seconds) and JSON `earliest_reset` (RFC 3339,
/// emitted by Moira on `tier_exhausted`), capped at [`COOLDOWN_RATE_LIMIT_MAX`]
/// so a model recovers promptly if capacity is manually restored.
fn rate_limit_cooldown(headers: &http::HeaderMap, body: &[u8]) -> Duration {
    if let Some(secs) = headers
        .get(header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        && secs > 0
    {
        return Duration::from_secs(secs).min(COOLDOWN_RATE_LIMIT_MAX);
    }
    if let Ok(parsed) = serde_json::from_slice::<serde_json::Value>(body)
        && let Some(reset_str) = find_earliest_reset(&parsed)
        && let Ok(reset_at) = chrono::DateTime::parse_from_rfc3339(reset_str)
    {
        let remaining = reset_at.signed_duration_since(chrono::Utc::now());
        if remaining.num_seconds() > 0 {
            return Duration::from_secs(remaining.num_seconds() as u64)
                .clamp(COOLDOWN_RATE_LIMIT, COOLDOWN_RATE_LIMIT_MAX);
        }
    }
    let lower = String::from_utf8_lossy(body).to_ascii_lowercase();
    if lower.contains("tier_exhausted")
        || lower.contains("quota_exceeded")
        || lower.contains("insufficient_quota")
    {
        return COOLDOWN_TIER_EXHAUSTED;
    }
    COOLDOWN_RATE_LIMIT
}

fn find_earliest_reset(value: &serde_json::Value) -> Option<&str> {
    value
        .get("earliest_reset")
        .and_then(serde_json::Value::as_str)
        .or_else(|| {
            value
                .pointer("/error/earliest_reset")
                .and_then(serde_json::Value::as_str)
        })
        .or_else(|| {
            value
                .pointer("/detail/earliest_reset")
                .and_then(serde_json::Value::as_str)
        })
}

fn fallback_cooldown(
    status: StatusCode,
    headers: &http::HeaderMap,
    body: &[u8],
) -> Option<Duration> {
    if is_budget_exhausted(body) {
        return None;
    }
    match status.as_u16() {
        429 => Some(rate_limit_cooldown(headers, body)),
        500 | 502..=504 | 529 => Some(COOLDOWN_UPSTREAM_5XX),
        401..=403 => Some(COOLDOWN_ACCESS_REFUSAL),
        _ => None,
    }
}

fn ordered_candidates(
    primary: &str,
    fallbacks: &[String],
    cooldowns: &std::sync::Mutex<HashMap<String, Instant>>,
) -> Vec<String> {
    let mut chain = Vec::with_capacity(1 + fallbacks.len());
    chain.push(primary.to_owned());
    for alias in fallbacks {
        if !chain.iter().any(|existing| existing == alias) {
            chain.push(alias.clone());
        }
    }
    let now = Instant::now();
    let guard = cooldowns.lock().unwrap_or_else(|e| e.into_inner());
    let mut active = Vec::new();
    let mut benched: Vec<(Instant, String)> = Vec::new();
    for alias in chain {
        match guard.get(&alias).copied() {
            Some(until) if until > now => benched.push((until, alias)),
            _ => active.push(alias),
        }
    }
    benched.sort_by_key(|(until, _)| *until);
    active.extend(benched.into_iter().map(|(_, alias)| alias));
    active
}

fn bench_model(
    cooldowns: &std::sync::Mutex<HashMap<String, Instant>>,
    model: &str,
    duration: Duration,
) {
    let until = Instant::now() + duration;
    let mut guard = cooldowns.lock().unwrap_or_else(|e| e.into_inner());
    let entry = guard.entry(model.to_owned()).or_insert(until);
    if until > *entry {
        *entry = until;
    }
}

/// Model proxy path when `fallbackModels` is configured: buffers the JSON
/// request body so a retryable upstream failure (429/5xx/quota, never task
/// budget exhaustion) can transparently retry with the next fallback alias
/// while keeping successful responses streamed without buffering.
async fn forward_model_with_fallbacks(
    route: &ProxyRoute,
    target: &str,
    clients: &Clients,
    upstream_uri: http::Uri,
    request: Request<Incoming>,
    method: http::Method,
    started: Instant,
) -> Response<ProxyBody> {
    let (mut parts, body) = request.into_parts();
    parts.headers.remove(header::AUTHORIZATION);
    parts.headers.remove(X_API_KEY);
    parts.headers.remove(header::HOST);
    parts.headers.remove(header::CONTENT_LENGTH);
    route.credential.apply(&mut parts.headers);

    let collected = match Limited::new(body, MAX_MODEL_FALLBACK_BODY_BYTES)
        .collect()
        .await
    {
        Ok(collected) => collected.to_bytes(),
        Err(error) => {
            if error.is::<http_body_util::LengthLimitError>() {
                tracing::warn!(
                    limit = MAX_MODEL_FALLBACK_BODY_BYTES,
                    "model request body exceeded fallback routing buffer limit"
                );
                record(&method, target, StatusCode::PAYLOAD_TOO_LARGE, 0, started);
                return problem(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
            }
            tracing::warn!(
                error = %error,
                "client disconnected while reading model request body for fallback routing"
            );
            record(&method, target, StatusCode::BAD_REQUEST, 0, started);
            return problem(StatusCode::BAD_REQUEST, "incomplete request body");
        }
    };

    let parsed_json = serde_json::from_slice::<serde_json::Value>(&collected).ok();
    let requested_model = parsed_json
        .as_ref()
        .and_then(|v| v.get("model"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);

    let candidates = match requested_model
        .as_deref()
        .and_then(|m| route.fallbacks.get(m).map(|fb| (m, fb)))
    {
        Some((primary, fb)) if !fb.is_empty() => {
            ordered_candidates(primary, fb, &clients.model_cooldowns)
        }
        _ => vec![String::new()],
    };

    let total = candidates.len();
    for (idx, candidate) in candidates.iter().enumerate() {
        let is_last = idx + 1 == total;
        let payload =
            if !candidate.is_empty() && requested_model.as_deref() != Some(candidate.as_str()) {
                match parsed_json.clone() {
                    Some(mut doc) => {
                        doc["model"] = serde_json::Value::String(candidate.clone());
                        Bytes::from(serde_json::to_vec(&doc).unwrap_or_else(|_| collected.to_vec()))
                    }
                    None => collected.clone(),
                }
            } else {
                collected.clone()
            };

        let mut req_builder = Request::builder()
            .method(parts.method.clone())
            .uri(upstream_uri.clone());
        if let Some(headers) = req_builder.headers_mut() {
            *headers = parts.headers.clone();
            if let Ok(len) = http::HeaderValue::from_str(&payload.len().to_string()) {
                headers.insert(header::CONTENT_LENGTH, len);
            }
        }
        let upstream = match req_builder.body(Full::new(payload)) {
            Ok(req) => req,
            Err(error) => {
                tracing::debug!(error = %error, "failed building upstream model request");
                record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
                return problem(StatusCode::BAD_GATEWAY, "bad gateway");
            }
        };

        match clients.buffered.request(upstream).await {
            Ok(response) => {
                let status = response.status();
                if status.as_u16() < 400 || is_last {
                    let bytes = response.body().size_hint().lower();
                    record(&method, target, status, bytes, started);
                    return response.map(ProxyBody::upstream);
                }
                let (resp_parts, resp_body) = response.into_parts();
                let err_bytes = match Limited::new(resp_body, 256 * 1024).collect().await {
                    Ok(c) => c.to_bytes(),
                    Err(_) => Bytes::new(),
                };
                if let Some(cooldown) = fallback_cooldown(status, &resp_parts.headers, &err_bytes) {
                    if !candidate.is_empty() {
                        bench_model(&clients.model_cooldowns, candidate, cooldown);
                    }
                    tracing::warn!(
                        model = %candidate,
                        status = %status,
                        next = %candidates[idx + 1],
                        cooldown_s = cooldown.as_secs(),
                        "model call failed; failing over to fallback model"
                    );
                    continue;
                }
                let bytes = err_bytes.len() as u64;
                record(&method, target, status, bytes, started);
                return Response::from_parts(resp_parts, ProxyBody::once(err_bytes));
            }
            Err(error) => {
                if !is_last {
                    if !candidate.is_empty() {
                        bench_model(&clients.model_cooldowns, candidate, COOLDOWN_UPSTREAM_5XX);
                    }
                    tracing::warn!(
                        model = %candidate,
                        next = %candidates[idx + 1],
                        error = %error,
                        "upstream model transport error; failing over to fallback model"
                    );
                    continue;
                }
                record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
                tracing::debug!(error = %error, "upstream model request failed");
                return problem(StatusCode::BAD_GATEWAY, "bad gateway");
            }
        }
    }

    record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
    problem(StatusCode::BAD_GATEWAY, "bad gateway")
}

/// A response body that streams upstream frames, or a small synthesized error body.
pub struct ProxyBody {
    inner: ProxyBodyInner,
    /// Held until the entire upstream `git-receive-pack` response body completes
    /// or drops so `/drain-status` never reports `0` while a push is still streaming.
    _git_write_guard: Option<GitWriteGuard>,
}

/// Incremental observer for a gateway-owned OpenAI SSE response. Bytes are
/// forwarded unchanged. Only the stream termination state is checked.
///
/// A complete `[DONE]` frame is the sole successful end. An upstream error
/// frame, a bare close after deltas, or EOF between the two LFs of a frame all
/// produce a body error, so callers cannot treat an interrupted turn as a
/// completion. Buffering spans reads rather than deciding from a single read.
///
/// Terminal errors are deferred by one poll (`Poll::Pending` plus wake) so
/// hyper flushes buffered HTTP/1.1 headers and frames before aborting the
/// response. One yield covers a client that reads normally. A blocked socket
/// can still lose the last bytes, though the client still gets an error and
/// never a clean success.
struct GatewaySseBody {
    inner: ProxyBody,
    buf: Vec<u8>,
    saw_done: bool,
    failure: Option<String>,
    pending_error: Option<Box<dyn std::error::Error + Send + Sync>>,
    ended: bool,
}

impl GatewaySseBody {
    fn new(inner: ProxyBody) -> Self {
        Self {
            inner,
            buf: Vec::new(),
            saw_done: false,
            failure: None,
            pending_error: None,
            ended: false,
        }
    }

    fn observe(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
        while let Some(end) = gateway_frame_end(&self.buf) {
            let frame: Vec<u8> = self.buf.drain(..end).collect();
            let decoded = String::from_utf8_lossy(&frame);
            let mut data = Vec::new();
            for line in decoded.lines() {
                let line = line.trim_end_matches('\r');
                if let Some(rest) = line.strip_prefix("data:") {
                    data.push(rest.strip_prefix(' ').unwrap_or(rest));
                }
            }
            let payload = data.join("\n");
            let payload = payload.trim();
            if payload == "[DONE]" {
                self.saw_done = true;
                continue;
            }
            let Ok(value) = serde_json::from_str::<serde_json::Value>(payload) else {
                continue;
            };
            if let Some(error) = value.get("error").filter(|error| !error.is_null()) {
                let code = error
                    .get("code")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("upstream_error");
                self.failure = Some(format!("gateway model stream failed ({code}): {error}"));
            }
        }
    }
}

fn gateway_stream_error(message: String) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        message,
    ))
}

/// Index just past the first blank line, accepting LF and CRLF, or `None`
/// while the frame is partial (including a stream ending after its first LF).
fn gateway_frame_end(buf: &[u8]) -> Option<usize> {
    let mut i = 0;
    let mut broke = false;
    while i < buf.len() {
        let next = match buf[i] {
            b'\r' if buf.get(i + 1) == Some(&b'\n') => i + 2,
            b'\r' | b'\n' => i + 1,
            _ => {
                broke = false;
                i += 1;
                continue;
            }
        };
        if broke {
            return Some(next);
        }
        broke = true;
        i = next;
    }
    None
}

impl Body for GatewaySseBody {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.ended {
            return std::task::Poll::Ready(None);
        }
        if let Some(error) = self.pending_error.take() {
            self.ended = true;
            return std::task::Poll::Ready(Some(Err(error)));
        }
        match std::pin::Pin::new(&mut self.inner).poll_frame(cx) {
            std::task::Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    self.observe(data);
                }
                std::task::Poll::Ready(Some(Ok(frame)))
            }
            std::task::Poll::Ready(Some(Err(error))) => {
                self.pending_error = Some(error);
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
            std::task::Poll::Ready(None) => {
                if let Some(message) = self.failure.take() {
                    self.pending_error = Some(gateway_stream_error(message));
                    cx.waker().wake_by_ref();
                    return std::task::Poll::Pending;
                }
                if self.saw_done && self.buf.is_empty() {
                    self.ended = true;
                    std::task::Poll::Ready(None)
                } else {
                    let detail = if self.buf.is_empty() {
                        "closed before [DONE]".to_owned()
                    } else {
                        "closed with an incomplete SSE frame".to_owned()
                    };
                    self.pending_error = Some(gateway_stream_error(format!(
                        "gateway model stream {detail}"
                    )));
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                }
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.ended
    }

    fn size_hint(&self) -> SizeHint {
        // Downstream SSE completion is governed by the observer, never an upstream Content-Length.
        SizeHint::default()
    }
}

fn gateway_sse_response(mut response: Response<ProxyBody>) -> Response<ProxyBody> {
    response.headers_mut().remove(header::CONTENT_LENGTH);
    response.map(ProxyBody::gateway)
}

enum ProxyBodyInner {
    Upstream(Incoming),
    Once(Option<Frame<Bytes>>),
    /// An SSE stream whose frames the MCP allowlist filters (§9.1).
    Filtered(crate::mcp::FilteredSseBody),
    /// A gateway-owned model stream whose termination is checked, not repaired.
    Gateway(Box<GatewaySseBody>),
    Agents(crate::agents::CallBody),
    /// A `tools/call` answer read for how the call ended (§15.4).
    Traced(Box<crate::answer::TracedAnswer>),
    /// Data frames given in advance, for tests.
    #[cfg(test)]
    Chunks(std::collections::VecDeque<Bytes>),
}

impl ProxyBody {
    /// Streams an upstream response body without buffering it.
    pub(crate) fn upstream(body: Incoming) -> Self {
        Self {
            inner: ProxyBodyInner::Upstream(body),
            _git_write_guard: None,
        }
    }

    /// Streams an upstream `git-receive-pack` response body while keeping the
    /// in-flight write guard alive until the response stream finishes.
    fn upstream_with_guard(body: Incoming, guard: GitWriteGuard) -> Self {
        Self {
            inner: ProxyBodyInner::Upstream(body),
            _git_write_guard: Some(guard),
        }
    }

    /// A body holding exactly one data frame.
    pub(crate) fn once(bytes: Bytes) -> Self {
        Self {
            inner: ProxyBodyInner::Once(Some(Frame::data(bytes))),
            _git_write_guard: None,
        }
    }

    /// A gateway SSE body, passed through byte-for-byte but failed if it closes
    /// without a complete `[DONE]` frame or after a gateway error frame.
    fn gateway(body: Self) -> Self {
        Self {
            inner: ProxyBodyInner::Gateway(Box::new(GatewaySseBody::new(body))),
            _git_write_guard: None,
        }
    }

    /// An SSE body whose frames are filtered as they stream (§9.1).
    pub(crate) fn filtered(body: crate::mcp::FilteredSseBody) -> Self {
        Self {
            inner: ProxyBodyInner::Filtered(body),
            _git_write_guard: None,
        }
    }

    /// A pending built-in agent tool reply, canceled on client disconnect.
    pub(crate) fn agents(body: crate::agents::CallBody) -> Self {
        Self {
            inner: ProxyBodyInner::Agents(body),
            _git_write_guard: None,
        }
    }

    /// This body, read on its way for how the `tools/call` that `span`
    /// covers ended; the span ends with the body (§15.4).
    pub(crate) fn traced(self, event_stream: bool, span: tracing::Span) -> Self {
        Self {
            inner: ProxyBodyInner::Traced(Box::new(crate::answer::TracedAnswer::new(
                self,
                event_stream,
                span,
            ))),
            _git_write_guard: None,
        }
    }

    /// A body of the given data frames, in order.
    #[cfg(test)]
    pub(crate) fn chunks(chunks: Vec<Bytes>) -> Self {
        Self {
            inner: ProxyBodyInner::Chunks(chunks.into()),
            _git_write_guard: None,
        }
    }

    /// An empty body.
    pub(crate) fn empty() -> Self {
        Self {
            inner: ProxyBodyInner::Once(None),
            _git_write_guard: None,
        }
    }

    /// Whether the body has nothing more to send, as far as it knows. Not
    /// `Body::is_end_stream`, which stays false so hyper polls every body to
    /// its end as before: only a traced answer asks (§15.4).
    pub(crate) fn ended(&self) -> bool {
        match &self.inner {
            ProxyBodyInner::Upstream(body) => body.is_end_stream(),
            ProxyBodyInner::Once(frame) => frame.is_none(),
            ProxyBodyInner::Filtered(body) => body.is_end_stream(),
            ProxyBodyInner::Gateway(body) => body.is_end_stream(),
            ProxyBodyInner::Agents(body) => body.is_end_stream(),
            ProxyBodyInner::Traced(_) => false,
            #[cfg(test)]
            ProxyBodyInner::Chunks(chunks) => chunks.is_empty(),
        }
    }
}

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match &mut self.inner {
            ProxyBodyInner::Upstream(body) => std::pin::Pin::new(body)
                .poll_frame(cx)
                .map_err(|error| error.into()),
            ProxyBodyInner::Once(frame) => std::task::Poll::Ready(frame.take().map(Ok)),
            ProxyBodyInner::Filtered(body) => std::pin::Pin::new(body).poll_frame(cx),
            ProxyBodyInner::Gateway(body) => std::pin::Pin::new(&mut **body).poll_frame(cx),
            ProxyBodyInner::Agents(body) => std::pin::Pin::new(body).poll_frame(cx),
            ProxyBodyInner::Traced(body) => std::pin::Pin::new(&mut **body).poll_frame(cx),
            #[cfg(test)]
            ProxyBodyInner::Chunks(chunks) => {
                std::task::Poll::Ready(chunks.pop_front().map(|chunk| Ok(Frame::data(chunk))))
            }
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.inner {
            ProxyBodyInner::Upstream(body) => body.size_hint(),
            ProxyBodyInner::Once(Some(frame)) => {
                SizeHint::with_exact(frame.data_ref().map(|b| b.len()).unwrap_or(0) as u64)
            }
            ProxyBodyInner::Once(None) => SizeHint::with_exact(0),
            ProxyBodyInner::Filtered(body) => body.size_hint(),
            ProxyBodyInner::Gateway(body) => body.size_hint(),
            ProxyBodyInner::Agents(body) => body.size_hint(),
            ProxyBodyInner::Traced(body) => body.size_hint(),
            #[cfg(test)]
            ProxyBodyInner::Chunks(chunks) => {
                SizeHint::with_exact(chunks.iter().map(|chunk| chunk.len() as u64).sum())
            }
        }
    }
}

/// Normalizes `path_and_query` for a gateway model route whose upstream base
/// path ends in `/v1`, removing one leading `/v1` path segment so callers using
/// `/v1/chat/completions` or `/v1/models` do not produce `/v1/v1/...`.
///
/// Preserves the query string, leaves `/chat/completions` unchanged, and never
/// strips prefixes such as `/v10`.
fn gateway_target<'a>(base: &http::Uri, path_and_query: &'a str) -> &'a str {
    let base_path = base.path().trim_end_matches('/');
    if base_path != "/v1" && !base_path.ends_with("/v1") {
        return path_and_query;
    }
    if path_and_query == "/v1" {
        return "";
    }
    if let Some(rest) = path_and_query.strip_prefix("/v1")
        && (rest.starts_with('/') || rest.starts_with('?'))
    {
        return rest;
    }
    path_and_query
}

/// Joins an upstream base URI with the request's path and query.
///
/// The request path is appended to the upstream's directory: an upstream of
/// `http://gw/v1` and a request for `/chat/completions` yield
/// `http://gw/v1/chat/completions`. An empty path addresses the upstream URL
/// itself, as the mcp grant does: `http://mcp/mcp` stays `http://mcp/mcp`
/// (§9.1), where a trailing slash would draw a redirect.
pub fn join_upstream(
    base: &http::Uri,
    path_and_query: &str,
) -> Result<http::Uri, http::uri::InvalidUri> {
    let (path, query) = match path_and_query.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (path_and_query, None),
    };
    let mut joined = if path.is_empty() {
        base.path().to_owned()
    } else {
        let mut joined = base.path().trim_end_matches('/').to_owned();
        if !path.starts_with('/') {
            joined.push('/');
        }
        joined.push_str(path);
        joined
    };
    if joined.is_empty() {
        joined.push('/');
    }
    let mut parts = base.clone().into_parts();
    let path_and_query = match query {
        Some(query) => format!("{joined}?{query}"),
        None => joined,
    };
    parts.path_and_query = Some(path_and_query.parse()?);
    Ok(http::Uri::from_parts(parts).expect("parts came from a valid URI"))
}

/// Emits the one span recorded per proxied request: method, path, status, bytes, latency.
///
/// Header values are never fields of this span.
pub fn record(method: &http::Method, path: &str, status: StatusCode, bytes: u64, started: Instant) {
    let latency_ms = started.elapsed().as_secs_f64() * 1_000.0;
    tracing::info_span!("proxy", %method, path, status = status.as_u16(), bytes, latency_ms)
        .in_scope(|| tracing::info!("proxied"));
}

/// A small plaintext error response; its body carries no grant material.
pub fn problem(status: StatusCode, message: &'static str) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(ProxyBody::once(Bytes::from_static(message.as_bytes())))
        .expect("static response is valid")
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::ids::TaskId;
    use daimyo_types::workload::Workload;

    /// The workload id the trace tests stamp on a span.
    fn workload() -> Workload {
        Workload::Task(TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap())
    }
    #[test]
    fn joins_a_based_path_and_keeps_the_query() {
        let base: http::Uri = "http://litellm.internal:4000/v1".parse().unwrap();
        let joined = join_upstream(&base, "/chat/completions?stream=true").unwrap();
        assert_eq!(
            joined,
            "http://litellm.internal:4000/v1/chat/completions?stream=true"
        );
    }

    #[test]
    fn joins_a_root_upstream_without_doubling_the_slash() {
        let base: http::Uri = "http://daimyo.internal:8080".parse().unwrap();
        assert_eq!(
            join_upstream(&base, "/v1/tasks").unwrap(),
            "http://daimyo.internal:8080/v1/tasks"
        );
    }

    #[test]
    fn joins_a_trailing_slash_upstream() {
        let base: http::Uri = "http://gw.internal/v1/".parse().unwrap();
        assert_eq!(
            join_upstream(&base, "/chat").unwrap(),
            "http://gw.internal/v1/chat"
        );
    }

    #[test]
    fn gateway_target_strips_one_v1_segment_only_when_base_ends_in_v1() {
        let v1: http::Uri = "http://moira.internal:8080/v1".parse().unwrap();
        let v1_slash: http::Uri = "http://moira.internal:8080/v1/".parse().unwrap();
        let prefixed: http::Uri = "http://moira.internal:8080/gw/v1".parse().unwrap();
        let v10_base: http::Uri = "http://moira.internal:8080/v10".parse().unwrap();
        let root: http::Uri = "http://moira.internal:8080".parse().unwrap();

        assert_eq!(
            join_upstream(&v1, gateway_target(&v1, "/v1/chat/completions")).unwrap(),
            "http://moira.internal:8080/v1/chat/completions"
        );
        assert_eq!(
            join_upstream(&v1, gateway_target(&v1, "/v1/chat/completions?stream=true")).unwrap(),
            "http://moira.internal:8080/v1/chat/completions?stream=true"
        );
        assert_eq!(
            join_upstream(&v1, gateway_target(&v1, "/v1/models?limit=5")).unwrap(),
            "http://moira.internal:8080/v1/models?limit=5"
        );
        assert_eq!(
            join_upstream(&v1, gateway_target(&v1, "/chat/completions")).unwrap(),
            "http://moira.internal:8080/v1/chat/completions"
        );
        assert_eq!(
            join_upstream(&v1, gateway_target(&v1, "/v10/models")).unwrap(),
            "http://moira.internal:8080/v1/v10/models"
        );
        assert_eq!(
            join_upstream(&v1, gateway_target(&v1, "/v1")).unwrap(),
            "http://moira.internal:8080/v1"
        );
        assert_eq!(
            join_upstream(&v1, gateway_target(&v1, "/v1?a=1")).unwrap(),
            "http://moira.internal:8080/v1?a=1"
        );
        assert_eq!(
            join_upstream(&v1, gateway_target(&v1, "/v1/v1/chat/completions")).unwrap(),
            "http://moira.internal:8080/v1/v1/chat/completions"
        );
        assert_eq!(
            join_upstream(&v1_slash, gateway_target(&v1_slash, "/v1/chat/completions")).unwrap(),
            "http://moira.internal:8080/v1/chat/completions"
        );
        assert_eq!(
            join_upstream(&prefixed, gateway_target(&prefixed, "/v1/chat/completions")).unwrap(),
            "http://moira.internal:8080/gw/v1/chat/completions"
        );
        assert_eq!(
            join_upstream(&v10_base, gateway_target(&v10_base, "/v1/chat/completions")).unwrap(),
            "http://moira.internal:8080/v10/v1/chat/completions"
        );
        assert_eq!(
            join_upstream(&root, gateway_target(&root, "/v1/chat/completions")).unwrap(),
            "http://moira.internal:8080/v1/chat/completions"
        );
    }

    #[test]
    fn an_empty_path_is_the_upstream_url_itself() {
        let base: http::Uri = "http://deskplane-mcp.deskplane.svc:8100/mcp"
            .parse()
            .unwrap();
        assert_eq!(
            join_upstream(&base, "").unwrap(),
            "http://deskplane-mcp.deskplane.svc:8100/mcp"
        );
        assert_eq!(
            join_upstream(&base, "?session=1").unwrap(),
            "http://deskplane-mcp.deskplane.svc:8100/mcp?session=1"
        );
        let slashed: http::Uri = "http://mcp.internal/mcp/".parse().unwrap();
        assert_eq!(
            join_upstream(&slashed, "").unwrap(),
            "http://mcp.internal/mcp/"
        );
        let root: http::Uri = "http://mcp.internal:8100".parse().unwrap();
        assert_eq!(
            join_upstream(&root, "").unwrap(),
            "http://mcp.internal:8100/"
        );
    }

    const ROOT: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    const CALLER: &str = "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01";

    fn request(traceparent: Option<&str>) -> Request<()> {
        let mut builder = Request::builder().uri("/v1/chat/completions");
        if let Some(value) = traceparent {
            builder = builder.header("traceparent", value);
        }
        builder.body(()).unwrap()
    }

    fn outbound(request: &Request<()>) -> Option<&str> {
        request
            .headers()
            .get("traceparent")
            .map(|value| value.to_str().unwrap())
    }

    #[test]
    fn a_call_without_trace_context_continues_the_task_root() {
        let mut request = request(None);
        let _span = trace(&mut request, &workload(), Some(ROOT));
        assert_eq!(outbound(&request), Some(ROOT));
    }

    #[test]
    fn a_caller_traceparent_wins_over_the_root_and_garbage_falls_back() {
        let mut from_caller = request(Some(CALLER));
        let _span = trace(&mut from_caller, &workload(), Some(ROOT));
        assert_eq!(outbound(&from_caller), Some(CALLER));

        let mut garbage = request(Some("not-a-traceparent"));
        let _span = trace(&mut garbage, &workload(), Some(ROOT));
        assert_eq!(outbound(&garbage), Some(ROOT));

        let mut untraced = request(None);
        let _span = trace(&mut untraced, &workload(), None);
        assert_eq!(outbound(&untraced), None);
    }

    /// With spans exported, each proxied call is a child span of the caller's
    /// context and the upstream sees that child.
    #[test]
    fn an_exported_proxy_span_is_the_child_the_upstream_sees() {
        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = daimyo_telemetry::tracer_provider("daimyo-sidecar", exporter.clone());
        let mut request = request(Some(CALLER));
        tracing::subscriber::with_default(
            daimyo_telemetry::subscriber("daimyo-sidecar", std::io::sink, Some(&provider)),
            || drop(trace(&mut request, &workload(), Some(ROOT))),
        );
        provider.force_flush().unwrap();
        let caller = daimyo_telemetry::parse_traceparent(CALLER).unwrap();
        let sent = daimyo_telemetry::parse_traceparent(outbound(&request).unwrap()).unwrap();
        assert_eq!(sent.trace_id(), caller.trace_id());
        assert_ne!(sent.span_id(), caller.span_id());
        let spans = exporter.get_finished_spans().unwrap();
        let span = spans
            .iter()
            .find(|span| span.name == "sidecar.proxy")
            .expect("the proxy span is exported");
        assert_eq!(span.span_context.span_id(), sent.span_id());
        assert_eq!(span.parent_span_id, caller.span_id());
    }

    #[test]
    fn a_model_call_names_its_workload_as_the_session_unless_the_caller_did() {
        let mut bare = request(None);
        session_header(&mut bare, &workload());
        assert_eq!(
            bare.headers().get("x-session-id").unwrap(),
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0"
        );

        let mut named = Request::builder()
            .uri("/v1/chat/completions")
            .header("x-session-id", "conversation-7")
            .body(())
            .unwrap();
        session_header(&mut named, &workload());
        assert_eq!(
            named.headers().get("x-session-id").unwrap(),
            "conversation-7"
        );
    }

    #[test]
    fn fallback_cooldown_honors_retry_after_earliest_reset_and_tier_exhausted() {
        let empty = http::HeaderMap::new();
        // Plain 429 stays at 60s.
        assert_eq!(
            fallback_cooldown(StatusCode::TOO_MANY_REQUESTS, &empty, b"rate limit"),
            Some(COOLDOWN_RATE_LIMIT)
        );
        // Budget exhaustion never fails over.
        assert_eq!(
            fallback_cooldown(
                StatusCode::TOO_MANY_REQUESTS,
                &empty,
                b"{\"error\":{\"message\":\"Budget has been exceeded\"}}"
            ),
            None
        );
        // tier_exhausted without timestamp backs off for 5m instead of spamming every 60s.
        assert_eq!(
            fallback_cooldown(
                StatusCode::TOO_MANY_REQUESTS,
                &empty,
                b"{\"type\":\"tier_exhausted\"}"
            ),
            Some(COOLDOWN_TIER_EXHAUSTED)
        );
        // Retry-After header is honored and capped at COOLDOWN_RATE_LIMIT_MAX.
        let mut with_retry = http::HeaderMap::new();
        with_retry.insert(header::RETRY_AFTER, http::HeaderValue::from_static("180"));
        assert_eq!(
            fallback_cooldown(StatusCode::TOO_MANY_REQUESTS, &with_retry, b""),
            Some(Duration::from_secs(180))
        );
        with_retry.insert(header::RETRY_AFTER, http::HeaderValue::from_static("7200"));
        assert_eq!(
            fallback_cooldown(StatusCode::TOO_MANY_REQUESTS, &with_retry, b""),
            Some(COOLDOWN_RATE_LIMIT_MAX)
        );
        // earliest_reset far in the future clamps to COOLDOWN_RATE_LIMIT_MAX.
        let far_future = (chrono::Utc::now() + chrono::Duration::hours(3)).to_rfc3339();
        let body = format!(
            "{{\"error\":{{\"type\":\"tier_exhausted\",\"earliest_reset\":\"{far_future}\"}}}}"
        );
        assert_eq!(
            fallback_cooldown(StatusCode::TOO_MANY_REQUESTS, &empty, body.as_bytes()),
            Some(COOLDOWN_RATE_LIMIT_MAX)
        );
    }

    async fn serve_gateway_sse_once(
        chunks: Vec<Bytes>,
    ) -> (reqwest::Response, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let chunks = std::sync::Mutex::new(Some(chunks));
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(
                    hyper_util::rt::TokioIo::new(stream),
                    hyper::service::service_fn(move |_| {
                        let body = chunks.lock().unwrap().take().unwrap_or_default();
                        async move {
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(header::CONTENT_TYPE, "text/event-stream")
                                    .header(header::TRANSFER_ENCODING, "chunked")
                                    .body(ProxyBody::gateway(ProxyBody::chunks(body)))
                                    .unwrap(),
                            )
                        }
                    }),
                )
                .await;
        });
        let resp = reqwest::Client::new()
            .get(format!("http://{addr}/v1/chat/completions"))
            .send()
            .await
            .expect("client must receive HTTP 200 headers before stream error");
        (resp, server)
    }

    async fn read_sse_expect_error(resp: reqwest::Response) -> Vec<u8> {
        use futures_util::StreamExt;
        assert_eq!(resp.status(), StatusCode::OK);
        let mut out = Vec::new();
        let mut stream = resp.bytes_stream();
        let outcome = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = stream.next().await {
                match item {
                    Ok(bytes) => out.extend_from_slice(&bytes),
                    Err(err) => return Err(err),
                }
            }
            Ok(())
        })
        .await
        .expect("stream read timed out");
        assert!(
            outcome.is_err(),
            "gateway stream must end with a body error, not clean EOF: {}",
            String::from_utf8_lossy(&out)
        );
        out
    }

    #[tokio::test]
    async fn gateway_sse_flushes_delta_and_error_frame_before_aborting() {
        let delta = Bytes::from_static(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"partial-answer\"}}]}\n\n",
        );
        let error_frame = Bytes::from_static(
            b"data: {\"error\":{\"code\":\"stream_interrupted\",\"message\":\"cut\"}}\n\n",
        );
        let (resp, server) = serve_gateway_sse_once(vec![delta.clone(), error_frame.clone()]).await;
        let received = read_sse_expect_error(resp).await;
        server.await.unwrap();
        assert!(
            received.windows(delta.len()).any(|w| w == delta.as_ref()),
            "missing delta bytes in {:?}",
            String::from_utf8_lossy(&received)
        );
        assert!(
            received
                .windows(error_frame.len())
                .any(|w| w == error_frame.as_ref()),
            "missing error frame bytes in {:?}",
            String::from_utf8_lossy(&received)
        );
    }

    #[tokio::test]
    async fn gateway_sse_flushes_delta_before_missing_done_error() {
        let delta = Bytes::from_static(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"partial-tool\"}}]}\n\n",
        );
        let (resp, server) = serve_gateway_sse_once(vec![delta.clone()]).await;
        let received = read_sse_expect_error(resp).await;
        server.await.unwrap();
        assert!(
            received.windows(delta.len()).any(|w| w == delta.as_ref()),
            "missing delta bytes in {:?}",
            String::from_utf8_lossy(&received)
        );
    }

    async fn serve_gateway_sse_fixed_length_once(
        chunks: Vec<Bytes>,
    ) -> (reqwest::Response, tokio::task::JoinHandle<()>) {
        let total_len: usize = chunks.iter().map(Bytes::len).sum();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let chunks = std::sync::Mutex::new(Some(chunks));
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(
                    hyper_util::rt::TokioIo::new(stream),
                    hyper::service::service_fn(move |_| {
                        let body = chunks.lock().unwrap().take().unwrap_or_default();
                        async move {
                            let response = Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "text/event-stream")
                                .header(header::CONTENT_LENGTH, total_len.to_string())
                                .body(ProxyBody::chunks(body))
                                .unwrap();
                            Ok::<_, std::convert::Infallible>(gateway_sse_response(response))
                        }
                    }),
                )
                .await;
        });
        let resp = reqwest::Client::new()
            .get(format!("http://{addr}/v1/chat/completions"))
            .send()
            .await
            .expect("client must receive HTTP 200 headers for fixed-length SSE");
        (resp, server)
    }

    #[tokio::test]
    async fn gateway_sse_fixed_length_flushes_delta_and_error_frame_before_aborting() {
        let delta = Bytes::from_static(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"fixed-answer\"}}]}\n\n",
        );
        let error_frame = Bytes::from_static(
            b"data: {\"error\":{\"code\":\"stream_interrupted\",\"message\":\"cut\"}}\n\n",
        );
        let (resp, server) =
            serve_gateway_sse_fixed_length_once(vec![delta.clone(), error_frame.clone()]).await;
        assert!(resp.headers().get(header::CONTENT_LENGTH).is_none());
        let received = read_sse_expect_error(resp).await;
        server.await.unwrap();
        assert!(
            received.windows(delta.len()).any(|w| w == delta.as_ref()),
            "missing delta bytes in {:?}",
            String::from_utf8_lossy(&received)
        );
        assert!(
            received
                .windows(error_frame.len())
                .any(|w| w == error_frame.as_ref()),
            "missing error frame bytes in {:?}",
            String::from_utf8_lossy(&received)
        );
    }

    #[tokio::test]
    async fn gateway_sse_fixed_length_flushes_delta_before_missing_done_error() {
        let delta = Bytes::from_static(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"fixed-tool\"}}]}\n\n",
        );
        let (resp, server) = serve_gateway_sse_fixed_length_once(vec![delta.clone()]).await;
        assert!(resp.headers().get(header::CONTENT_LENGTH).is_none());
        let received = read_sse_expect_error(resp).await;
        server.await.unwrap();
        assert!(
            received.windows(delta.len()).any(|w| w == delta.as_ref()),
            "missing delta bytes in {:?}",
            String::from_utf8_lossy(&received)
        );
    }
}
