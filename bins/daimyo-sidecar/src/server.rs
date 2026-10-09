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
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::LocalSet;
use tokio_util::sync::CancellationToken;

use crate::config::{Listener, SidecarConfig, ensure_loopback, readiness_addr};
use crate::error::Error;
use crate::grants::GrantsWatch;
use crate::proxy::{self, ProxyBody, ProxyClient};
use crate::snapshot;

/// How long a draining connection may outlive SIGTERM before the process exits.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// Binds every listener, serves until `shutdown`, then drains connections.
///
/// Readiness stays not-ready until every proxy listener is bound, so a probe that
/// sees 200 observes the full set of ports.
pub async fn serve(config: SidecarConfig, shutdown: CancellationToken) -> Result<(), Error> {
    let client = proxy::client();
    let (drain_tx, drain_rx) = watch::channel(false);
    let grants = Arc::new(GrantsWatch::new(
        config.grants_path.clone(),
        config.grants.clone(),
    ));
    let workspace = snapshot::workspace_dir();
    let spool = snapshot::spool_dir();

    // Readiness binds and starts serving before any proxy port, so a probe
    // during startup sees 503 rather than a refused connection, and a later
    // bind failure never reports ready.
    let readiness = bind(readiness_addr()).await?;
    let ready = Arc::new(AtomicBool::new(false));
    let local = LocalSet::new();
    let readiness_flag = Arc::clone(&ready);
    let grants_for_ready = Arc::clone(&grants);
    let workspace_for_ready = workspace.clone();
    let spool_for_ready = spool.clone();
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
                let grants = Arc::clone(&grants_for_ready);
                let workspace = workspace_for_ready.clone();
                let spool = spool_for_ready.clone();
                builder
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |request| {
                            readiness_response(
                                Arc::clone(&ready),
                                Arc::clone(&grants),
                                workspace.clone(),
                                spool.clone(),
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
    let planned: Vec<Listener> = config.listeners();
    let bind_all = async {
        let mut bound = Vec::with_capacity(planned.len());
        for listener in &planned {
            bound.push((listener.clone(), bind(listener.bind).await?));
        }
        Ok::<_, Error>(bound)
    };
    let bound = tokio::select! {
        biased;
        result = bind_all => result,
        _ = local.as_mut() => return Ok(()),
    };
    // A bind failure must not drop the readiness listener: it keeps answering
    // 503 until shutdown, which is the only signal that startup did not finish.
    let bound = match bound {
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
        let drain = drain_rx.clone();
        let shutdown = shutdown.clone();
        let listener = Arc::new(listener);
        local.spawn_local(async move {
            let builder = Builder::new(TokioExecutor::new());
            accept(socket, drain, shutdown, None, move |stream| {
                let listener = listener.clone();
                let grants = Arc::clone(&grants);
                let client = client.clone();
                builder
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |request| {
                            proxy_request(listener.clone(), grants.clone(), client.clone(), request)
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
    tokio::select! {
        _ = drained.as_mut() => tracing::info!("connections drained"),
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
/// The route is rebuilt from the grants file when that file's mtime changed,
/// so a renewed Secret takes effect on the next request (X5).
async fn proxy_request(
    listener: Arc<Listener>,
    grants: Arc<GrantsWatch>,
    client: ProxyClient,
    request: Request<Incoming>,
) -> Result<Response<ProxyBody>, Infallible> {
    let listener = refreshed(&listener, &grants);
    Ok(proxy::dispatch(&listener, &client, request).await)
}

/// A listener whose routes match the grants currently on disk.
///
/// Falls back to the listener built at startup when the reloaded file cannot
/// be turned into routes, so a bad rewrite does not open or drop the port.
fn refreshed(listener: &Listener, grants: &GrantsWatch) -> Listener {
    let current = grants.current();
    match SidecarConfig::from_grants_at(listener_path(grants), current) {
        Ok(config) => config
            .listeners()
            .into_iter()
            .find(|planned| planned.bind == listener.bind)
            .unwrap_or_else(|| listener.clone()),
        Err(error) => {
            tracing::warn!(%error, "reloaded grants did not build routes; keeping the previous listener");
            listener.clone()
        }
    }
}

/// The path [`GrantsWatch`] is watching; recovered from the watch itself.
fn listener_path(grants: &GrantsWatch) -> std::path::PathBuf {
    grants.path().to_path_buf()
}

/// Answers readiness, and `POST /snapshot` once the sidecar is ready.
async fn readiness_response(
    ready: Arc<AtomicBool>,
    grants: Arc<GrantsWatch>,
    workspace: std::path::PathBuf,
    spool: std::path::PathBuf,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    if request.uri().path() == "/snapshot" {
        if !ready.load(Ordering::Acquire) {
            return Ok(text(StatusCode::SERVICE_UNAVAILABLE, "not ready"));
        }
        let _ = grants.current();
        return match snapshot::handle(&workspace, &spool, request).await {
            Ok(Some(response)) => Ok(response),
            Ok(None) => Ok(text(StatusCode::NOT_FOUND, "not found")),
            Err(error) => {
                tracing::warn!(%error, "snapshot failed");
                Ok(text(StatusCode::INTERNAL_SERVER_ERROR, "snapshot failed"))
            }
        };
    }
    let response = if request.uri().path() == "/readyz" {
        if ready.load(Ordering::Acquire) {
            Response::new(Full::new(Bytes::from_static(b"ok")))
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
