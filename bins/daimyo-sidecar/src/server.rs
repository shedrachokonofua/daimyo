//! Listeners: readiness on 15000, then one loopback reverse proxy per grant kind.
//!
//! `/readyz` answers 200 only once every listener is bound. SIGTERM stops accepting
//! and drains in-flight connections before the process exits. Connections are driven
//! on a `LocalSet`: hyper's connection future is not `Send`.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::rc::Rc;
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

use crate::config::{ProxyRoute, SidecarConfig, ensure_loopback, readiness_addr};
use crate::error::Error;
use crate::proxy::{self, ProxyBody, ProxyClient};

/// How long a draining connection may outlive SIGTERM before the process exits.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// Binds every listener, serves until `shutdown`, then drains connections.
///
/// Readiness stays not-ready until every proxy listener is bound, so a probe that
/// sees 200 observes the full set of ports.
pub async fn serve(config: SidecarConfig, shutdown: CancellationToken) -> Result<(), Error> {
    let client = proxy::client();
    let (drain_tx, drain_rx) = watch::channel(false);

    // Readiness binds and starts serving before any proxy port, so a probe
    // during startup sees 503 rather than a refused connection, and a later
    // bind failure never reports ready.
    let readiness = bind(readiness_addr()).await?;
    let ready = Rc::new(std::cell::Cell::new(false));
    let local = LocalSet::new();
    let readiness_flag = Rc::clone(&ready);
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
                let ready = Rc::clone(&readiness_flag);
                builder
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |request| readiness_response(Rc::clone(&ready), request)),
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
    let routes: Vec<_> = config.routes().cloned().collect();
    let bind_all = async {
        let mut listeners = Vec::with_capacity(routes.len());
        for route in &routes {
            listeners.push(bind(route.bind).await?);
        }
        Ok::<_, Error>(listeners)
    };
    let bound = tokio::select! {
        biased;
        result = bind_all => result,
        _ = local.as_mut() => return Ok(()),
    };
    // A bind failure must not drop the readiness listener: it keeps answering
    // 503 until shutdown, which is the only signal that startup did not finish.
    let listeners = match bound {
        Ok(listeners) => listeners,
        Err(error) => {
            tracing::error!(%error, "bind failed; readiness stays not-ready until shutdown");
            tokio::select! {
                _ = shutdown.cancelled() => {}
                _ = local.as_mut() => {}
            }
            return Err(error);
        }
    };
    ready.set(true);

    for (route, listener) in routes.into_iter().zip(listeners) {
        let client = client.clone();
        let drain = drain_rx.clone();
        let shutdown = shutdown.clone();
        local.spawn_local(async move {
            let builder = Builder::new(TokioExecutor::new());
            accept(listener, drain, shutdown, None, move |stream| {
                let route = route.clone();
                let client = client.clone();
                builder
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |request| {
                            proxy_request(route.clone(), client.clone(), request)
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
    ready.set(false);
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
    Svc::Future: 'static,
    Svc::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    B: hyper::body::Body + 'static,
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
    Svc::Future: 'static,
    Svc::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    B: hyper::body::Body + 'static,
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
/// Forwards one request through the route's upstream.
async fn proxy_request(
    route: ProxyRoute,
    client: ProxyClient,
    request: Request<Incoming>,
) -> Result<Response<ProxyBody>, Infallible> {
    Ok(proxy::forward(&route, &client, request).await)
}

/// Answers one readiness probe: 200 on `/readyz` once bound, 503 before, 404 otherwise.
async fn readiness_response(
    ready: Rc<std::cell::Cell<bool>>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let response = if request.uri().path() == "/readyz" {
        if ready.get() {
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
