//! Listeners: readiness on 15000, then one loopback reverse proxy per grant kind.
//!
//! `/readyz` answers 200 only once every listener is bound. SIGTERM stops accepting
//! and drains in-flight connections before the process exits. Connections are driven
//! on a `LocalSet`: hyper's connection future is not `Send`.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use daimyo_types::contract::ports;
use daimyo_types::grants::GrantsFile;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::LocalSet;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::config::{
    LOOPBACK, Listener, SidecarConfig, decision_addr, ensure_loopback, readiness_addr,
};
use crate::error::Error;
use crate::grants::GrantsWatch;
use crate::journal::{self, JournalHandle};
use crate::memory;
use crate::proxy::{self, Clients, ProxyBody};

/// How long a draining connection may outlive SIGTERM before the process exits.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// Binds every listener, serves until `shutdown`, then drains connections.
///
/// Readiness stays not-ready until every proxy listener is bound, so a probe that
/// sees 200 observes the full set of ports.
pub async fn serve(config: SidecarConfig, shutdown: CancellationToken) -> Result<(), Error> {
    let mut client = Clients::new(proxy::tls_config(config.extra_ca.as_deref())?);
    if let Some(roots) = config.file_roots.clone() {
        client = client.with_file_roots(roots);
    }
    let (drain_tx, drain_rx) = watch::channel(false);
    let grants = Arc::new(GrantsWatch::with_live(
        config.grants_path.clone(),
        config.live_path.clone(),
        config.grants.clone(),
    ));
    // The journal of a durable task or a session (section 8.7); absent otherwise.
    let journal = journal::open(config.grants.journal.clone(), shutdown.clone()).await?;
    if shutdown.is_cancelled() {
        return Ok(());
    }
    // The policy engine of the grants on disk, rebuilt when they change
    // (§9.4). `None` for a file with no policy block: the sidecar then
    // enforces the per-grant allowlists only.
    let policy = crate::policy::PolicyWatch::new(&config.grants);
    // The decision port is bound only when there are policies to decide:
    // an agent without a policy block has no hook to point at it.
    let decision = config.grants.tool_policies.is_some();

    // Readiness binds and starts serving before any proxy port, so a probe
    // during startup sees 503 rather than a refused connection, and a later
    // bind failure never reports ready.
    let readiness = bind(readiness_addr()).await?;
    let ready = Arc::new(AtomicBool::new(false));
    let local = LocalSet::new();
    let mut background = Vec::new();
    // The journal's own sync loop (section 8.7): it archives the workspace on
    // its interval even while the agent posts no events. Spawned on the
    // multi-thread runtime (not the proxy LocalSet) so journal work never
    // contends with loopback HTTP serving.
    let proxy_journal = journal.clone();
    if let Some(handle) = journal.clone() {
        let journal_shutdown = shutdown.clone();
        background.push(tokio::spawn(journal::run(handle, journal_shutdown)));
    }
    // The memory sync loop (§11c.3): it writes every `write` mount's changes
    // back through the S3 proxy on its interval, even while the agent is idle.
    let memory = memory::open(config.grants.memory.clone());
    if let Some(handle) = memory.clone() {
        let memory_shutdown = shutdown.clone();
        background.push(tokio::spawn(memory::run(handle, memory_shutdown)));
    }
    // Tunnel grants: each runs an outbound client for the task's lifetime
    // (§9.5), so the task's own browser session can reach its loopback ports.
    let tunnels: Vec<_> = config
        .grants
        .grants
        .iter()
        .filter_map(|grant| match grant {
            daimyo_types::grants::IssuedGrant::Tunnel {
                name,
                upstream,
                token,
                ports,
            } => Some((name, upstream, token, ports)),
            _ => None,
        })
        .collect();
    if !tunnels.is_empty() {
        let tls = Arc::new(proxy::tls_config(config.extra_ca.as_deref())?);
        for (name, upstream, token, ports) in tunnels {
            let client = crate::tunnel::TunnelClient {
                name: name.clone(),
                control: upstream.clone(),
                token: token.expose().to_owned(),
                ports: ports.as_ref().map(|ports| ports.iter().copied().collect()),
                tls: Arc::clone(&tls),
            };
            tokio::spawn(crate::tunnel::run(client, shutdown.clone()));
        }
    }
    let readiness_flag = Arc::clone(&ready);
    let readiness_grants = Arc::clone(&grants);
    let readiness_client = client.clone();
    let drain = drain_rx.clone();

    let readiness_shutdown = shutdown.clone();
    let (serving_tx, serving) = watch::channel(false);
    local.spawn_local(async move {
        let builder = Builder::new(TokioExecutor::new());
        accept(
            readiness,
            drain,
            readiness_shutdown,
            Some(serving_tx),
            move |stream| {
                let ready = Arc::clone(&readiness_flag);
                let grants = Arc::clone(&readiness_grants);
                let client = readiness_client.clone();
                let journal = journal.clone();
                let memory = memory.clone();
                builder
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |request| {
                            readiness_response(
                                Arc::clone(&ready),
                                Arc::clone(&grants),
                                client.clone(),
                                journal.clone(),
                                memory.clone(),
                                request,
                            )
                        }),
                    )
                    .into_owned()
            },
        )
        .await;
    });

    // Drive the local set until the readiness task is inside its accept loop,
    // so a probe during the proxy binds below gets a real 503. The set is
    // polled here because nothing else drives it until the loop below.
    let mut local = std::pin::pin!(local);
    loop {
        let serving_now = std::future::poll_fn(|cx| {
            let _ = local.as_mut().poll(cx);
            std::task::Poll::Ready(*serving.borrow())
        })
        .await;
        if serving_now {
            break;
        }
        // Yield so the runtime can schedule the readiness task this poll woke.
        tokio::task::yield_now().await;
    }
    // Binding runs alongside the local set: a bind that blocks or fails must
    // not freeze the readiness listener that is already serving.
    let mut planned: Vec<Listener> = config.listeners();
    // Built-in tools share the MCP listener even without user MCP grants.
    if !planned
        .iter()
        .any(|listener| listener.bind.port() == ports::MCP)
    {
        planned.push(Listener {
            bind: SocketAddr::new(LOOPBACK, ports::MCP),
            routes: Vec::new(),
        });
    }
    let bind_all = async {
        let mut bound = Vec::with_capacity(planned.len());
        for listener in &planned {
            bound.push((listener.clone(), bind(listener.bind).await?));
        }
        let decision_socket = if decision {
            Some(bind(decision_addr()).await?)
        } else {
            None
        };
        Ok::<_, Error>((bound, decision_socket))
    };
    let bound = tokio::select! {
        biased;
        result = bind_all => result,
        _ = local.as_mut() => return Ok(()),
    };
    // A bind failure must not drop the readiness listener: it keeps answering
    // 503 until shutdown, which is the only signal that startup did not finish.
    let (bound, decision_socket) = match bound {
        Ok(bound) => bound,
        Err(error) => {
            tracing::error!(%error, "bind failed; readiness stays not-ready until shutdown");
            tokio::select! {
                _ = shutdown.cancelled() => {}
                _ = local.as_mut() => {}
            }
            return Err(error);
        }
    };
    ready.store(true, Ordering::Release);

    for (listener, socket) in bound {
        let client = client.clone();
        let grants = Arc::clone(&grants);
        let policy = Arc::clone(&policy);
        let journal = proxy_journal.clone();
        let drain = drain_rx.clone();
        let shutdown = shutdown.clone();
        let listener = Arc::new(listener);
        local.spawn_local(async move {
            let builder = Builder::new(TokioExecutor::new());
            accept(socket, drain, shutdown, None, move |stream| {
                let listener = listener.clone();
                let grants = Arc::clone(&grants);
                let policy = Arc::clone(&policy);
                let client = client.clone();
                let journal = journal.clone();
                builder
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |request| {
                            proxy_request(
                                listener.clone(),
                                grants.clone(),
                                policy.clone(),
                                client.clone(),
                                journal.clone(),
                                request,
                            )
                        }),
                    )
                    .into_owned()
            })
            .await;
        });
    }

    // The tool-decision endpoint the harness runner's permission hooks call
    // (§9.4). It is not a proxy: it answers from the policy engine itself.
    if let Some(socket) = decision_socket {
        let grants = Arc::clone(&grants);
        let policy = Arc::clone(&policy);
        let drain = drain_rx.clone();
        let shutdown = shutdown.clone();
        local.spawn_local(async move {
            let builder = Builder::new(TokioExecutor::new());
            accept(socket, drain, shutdown, None, move |stream| {
                let grants = Arc::clone(&grants);
                let policy = Arc::clone(&policy);
                builder
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |request| {
                            crate::decision::handle(policy.clone(), grants.clone(), request)
                        }),
                    )
                    .into_owned()
            })
            .await;
        });
    }

    let mut drained = local;
    tokio::select! {
        _ = shutdown.cancelled() => {}
        _ = drained.as_mut() => return Ok(()),
    }
    tracing::info!("shutdown requested; draining connections");
    ready.store(false, Ordering::Release);
    let _ = drain_tx.send(true);
    let drain_all = async {
        tokio::join!(drained.as_mut(), async {
            for task in background {
                let _ = task.await;
            }
        });
    };
    tokio::select! {
        _ = drain_all => tracing::info!("connections drained"),
        _ = tokio::time::sleep(SHUTDOWN_GRACE) => {
            tracing::warn!("shutdown grace elapsed; exiting with connections open");
        }
    }
    Ok(())
}

/// Binds `addr`, refusing anything that is not a loopback address.
async fn bind(addr: SocketAddr) -> Result<TcpListener, Error> {
    let addr = ensure_loopback(addr)?;
    TcpListener::bind(addr)
        .await
        .map_err(|source| Error::Bind { addr, source })
}

/// Accepts until `shutdown`, then drains every connection `serve` produced.
async fn accept<S, Svc, B>(
    listener: TcpListener,
    drain: watch::Receiver<bool>,
    shutdown: CancellationToken,
    serving: Option<watch::Sender<bool>>,
    serve: S,
) where
    S: Fn(tokio::net::TcpStream) -> Connection<Svc> + 'static,
    Svc: hyper::service::Service<Request<Incoming>, Response = Response<B>> + 'static,
    Svc::Future: Send + 'static,
    Svc::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    B: hyper::body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let mut inflight = Vec::new();
    if let Some(serving) = serving {
        let _ = serving.send(true);
    }
    loop {
        let accepted = tokio::select! {
            _ = shutdown.cancelled() => break,
            accepted = listener.accept() => accepted,
        };
        let (stream, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                if shutdown.is_cancelled() {
                    break;
                }
                tracing::debug!(%error, "accept failed");
                continue;
            }
        };
        let connection = serve(stream);
        let drain = drain.clone();
        inflight.push(tokio::task::spawn_local(async move {
            drive(connection, drain, peer).await;
        }));
    }
    drop(listener);
    for task in inflight {
        let _ = task.await;
    }
}

/// The connection future `Builder::serve_connection` returns for a `TcpStream`.
type Connection<Svc> = hyper_util::server::conn::auto::Connection<
    'static,
    TokioIo<tokio::net::TcpStream>,
    Svc,
    TokioExecutor,
>;

/// Runs one connection until it finishes or shutdown asks it to drain.
async fn drive<Svc, B>(
    connection: Connection<Svc>,
    mut drain: watch::Receiver<bool>,
    peer: SocketAddr,
) where
    Svc: hyper::service::Service<Request<Incoming>, Response = Response<B>> + 'static,
    Svc::Future: Send + 'static,
    Svc::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    B: hyper::body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let mut connection = std::pin::pin!(connection);
    tokio::select! {
        result = connection.as_mut() => {
            if let Err(error) = result {
                tracing::debug!(%error, %peer, "connection failed");
            }
        }
        _ = drain.wait_for(|draining| *draining) => {
            connection.as_mut().graceful_shutdown();
            if let Err(error) = connection.await {
                tracing::debug!(%error, %peer, "draining connection failed");
            }
        }
    }
}
/// Forwards one request through the listener's first matching route.
///
/// The route is rebuilt from the grants file when its bytes changed, so a
/// grants file installed by `install-grants` takes effect on the next request
/// (X5). The call runs in its own span, continuing the task's trace, or a
/// session's running turn's (§15.4).
async fn proxy_request(
    listener: Arc<Listener>,
    grants: Arc<GrantsWatch>,
    policy: Arc<crate::policy::PolicyWatch>,
    client: Clients,
    journal: Option<JournalHandle>,
    mut request: Request<Incoming>,
) -> Result<Response<ProxyBody>, Infallible> {
    // A session pod's call joins its running turn's trace, unless it names
    // its own; the API port is where the turn is looked up, so never there.
    let turn = match grants.workload() {
        daimyo_types::workload::Workload::Session(_)
            if listener.bind.port() != daimyo_types::contract::ports::API
                && !request
                    .headers()
                    .contains_key(http::header::HeaderName::from_static("traceparent")) =>
        {
            crate::turn::turns().root().await
        }
        _ => None,
    };
    let span = proxy::trace(
        &mut request,
        grants.workload(),
        turn.as_deref().or(proxy::task_root()),
    );
    if listener.bind.port() == daimyo_types::contract::ports::MODEL {
        proxy::session_header(&mut request, grants.workload());
    }
    let current = grants.current();
    let listener = refreshed(&listener, &grants, &current);
    let state = policy.current(&grants);
    Ok(proxy::dispatch(
        &listener,
        &current,
        Some(&grants),
        &client,
        state,
        journal,
        request,
    )
    .instrument(span)
    .await)
}

/// A listener whose routes match the `current` grants from disk.
///
/// Denies access when a revoked file or a gateway listener's reloaded grants
/// remove the listener's routes, so a narrowed turn cannot keep using a
/// startup gateway credential. Unflagged listeners keep their previous routes
/// on non-revoked reloads. Fixed in-memory grants never change, so their
/// listener is kept as built.
fn refreshed(listener: &Listener, grants: &GrantsWatch, current: &GrantsFile) -> Listener {
    let Some(path) = grants.path() else {
        return listener.clone();
    };
    let is_gateway = listener.routes.iter().any(|route| route.gateway);
    match SidecarConfig::from_grants_at(path.to_path_buf(), current.clone()) {
        Ok(config) => config
            .listeners()
            .into_iter()
            .find(|planned| planned.bind == listener.bind)
            .unwrap_or_else(|| {
                if current.revoked || is_gateway {
                    Listener {
                        bind: listener.bind,
                        routes: Vec::new(),
                    }
                } else {
                    listener.clone()
                }
            }),
        Err(error) => {
            if is_gateway {
                tracing::warn!(
                    %error,
                    "reloaded grants did not build routes; closing gateway listener"
                );
                Listener {
                    bind: listener.bind,
                    routes: Vec::new(),
                }
            } else {
                tracing::warn!(
                    %error,
                    "reloaded grants did not build routes; keeping the previous listener"
                );
                listener.clone()
            }
        }
    }
}

/// Answers one readiness probe: 200 on `/readyz` once bound, 503 before, 404 otherwise.
async fn readiness_response(
    ready: Arc<AtomicBool>,
    grants: Arc<GrantsWatch>,
    client: Clients,
    journal: Option<JournalHandle>,
    memory: Option<memory::MemoryHandle>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    // The journal shares the readiness port (section 8.7): the agent reaches it
    // at 127.0.0.1:15000 and nothing else binds there.
    if request.uri().path() == "/inputs" {
        return Ok(crate::inputs::serve(request).await);
    }
    if request.uri().path().starts_with("/journal/") {
        return Ok(journal::serve(&journal, request).await);
    }
    // `memory-sync` asks the pod's own syncer, which holds the baseline as it
    // moved (§11c.3).
    if request.uri().path() == "/memory/sync" && request.method() == Method::POST {
        return Ok(memory::serve_sync(memory.as_ref()).await);
    }
    if request.uri().path() == "/drain-status" && request.method() == Method::GET {
        let sha256 = grants.current_sha256();
        let in_flight = client.in_flight_git_writes();
        let payload = serde_json::json!({
            "grantsSha256": sha256,
            "inFlightGitWrites": in_flight,
            "scopedGitWrites": true,
        });
        let body = serde_json::to_vec(&payload).unwrap_or_default();
        return Ok(Response::builder()
            .status(StatusCode::OK)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(body)))
            .expect("drain-status response is valid"));
    }
    let response = if request.uri().path() == "/readyz" {
        if ready.load(Ordering::Acquire) {
            Response::builder()
                .status(StatusCode::OK)
                .header("x-daimyo-sidecar-capabilities", "scoped-git-writes")
                .body(Full::new(Bytes::from_static(b"ok")))
                .expect("readyz response is valid")
        } else {
            text(StatusCode::SERVICE_UNAVAILABLE, "not ready")
        }
    } else {
        text(StatusCode::NOT_FOUND, "not found")
    };
    Ok(response)
}

/// A tiny plaintext response.
fn text(status: StatusCode, body: &'static str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .body(Full::new(Bytes::from_static(body.as_bytes())))
        .expect("static response is valid")
}
