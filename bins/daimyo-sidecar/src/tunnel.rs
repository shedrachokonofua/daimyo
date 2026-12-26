//! Workload tunnel client: the client end of a `tunnel` grant (§9.1, §9.5).
//!
//! The sidecar dials one control WebSocket out to the tunnel server (e.g.
//! Deskplane) with the grant's task token and subprotocol
//! `deskplane-tunnel.v1`. For each `open {id, port}` the server sends, the
//! sidecar either refuses (`denied` for the platform's own loopback ports or a
//! port outside the grant's allowlist, `unreachable` when nothing answers or
//! the stream cap is reached) or connects TCP to the loopback (`127.0.0.1`,
//! then `[::1]`, where `localhost` dev servers often bind) at that port, opens the
//! data WebSocket `<control url>/streams/<id>`, and relays bytes both ways.
//! Nothing ever connects into the pod; the agent just serves on loopback.

use std::collections::HashSet;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use daimyo_types::contract::ports;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_tungstenite::tungstenite::{ClientRequestBuilder, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use url::Url;

/// The WebSocket subprotocol of the tunnel wire protocol.
pub const SUBPROTOCOL: &str = "deskplane-tunnel.v1";

/// Streams one tunnel relays at once; the server enforces the same cap.
const MAX_STREAMS: usize = 64;

/// How long a stream's TCP connect to the agent's port may take.
const TCP_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum length of the single JSON start line read by `daimyo-sidecar tunnel`.
const MAX_TUNNEL_START_BYTES: usize = 64 * 1024;

/// How long `daimyo-sidecar tunnel` waits between stdin heartbeats before
/// shutting itself down (guards against lost EOF on `v4.channel.k8s.io`).
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(45);

/// JSON start message written as line 1 on stdin to `daimyo-sidecar tunnel`.
#[derive(Deserialize)]
pub struct TunnelStart {
    /// Grant name, for logs.
    pub name: String,
    /// Control WebSocket URL (`ws://` or `wss://`).
    pub url: Url,
    /// Workload task token (never logged or passed in argv/env).
    pub token: String,
    /// Optional loopback port allowlist.
    #[serde(default)]
    pub ports: Option<Vec<u16>>,
}

/// CLI entrypoint for `daimyo-sidecar tunnel`.
///
/// Reads one JSON [`TunnelStart`] line from stdin (keeping the bearer token out
/// of argv, env, `/proc/<pid>/cmdline`, and Kubernetes audit logs), runs
/// [`run`], and exits 0 when stdin sends `close`, reaches EOF, misses
/// heartbeats for [`HEARTBEAT_TIMEOUT`], or receives SIGTERM/SIGINT.
pub async fn tunnel_command() -> Result<(), crate::error::Error> {
    let tls = Arc::new(crate::proxy::tls_config(None)?);
    let shutdown = CancellationToken::new();
    let signal_shutdown = shutdown.clone();
    tokio::spawn(async move {
        let mut sigterm =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(sig) => sig,
                Err(_) => {
                    signal_shutdown.cancel();
                    return;
                }
            };
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
            () = signal_shutdown.cancelled() => return,
        }
        signal_shutdown.cancel();
    });
    run_from_reader(tokio::io::stdin(), tls, shutdown, HEARTBEAT_TIMEOUT).await
}

/// Reads the start line and heartbeats from `reader`, running [`run`] until
/// close, EOF, heartbeat timeout, or `shutdown`.
pub async fn run_from_reader<R: AsyncRead + Unpin + Send + 'static>(
    reader: R,
    tls: Arc<rustls::ClientConfig>,
    shutdown: CancellationToken,
    heartbeat_timeout: Duration,
) -> Result<(), crate::error::Error> {
    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    let read = tokio::time::timeout(
        heartbeat_timeout,
        (&mut reader)
            .take((MAX_TUNNEL_START_BYTES + 1) as u64)
            .read_line(&mut line),
    )
    .await
    .map_err(|_| crate::error::Error::Tunnel("timed out waiting for start line on stdin".into()))?
    .map_err(|err| crate::error::Error::Tunnel(format!("reading start line: {err}")))?;
    if read == 0 {
        return Err(crate::error::Error::Tunnel(
            "stdin closed before start line".into(),
        ));
    }
    if line.len() > MAX_TUNNEL_START_BYTES {
        return Err(crate::error::Error::Tunnel(format!(
            "start line exceeds {MAX_TUNNEL_START_BYTES} bytes"
        )));
    }
    let start: TunnelStart = serde_json::from_str(line.trim_end()).map_err(|err| {
        crate::error::Error::Tunnel(format!(
            "invalid start JSON (line {}, column {})",
            err.line(),
            err.column()
        ))
    })?;
    if start.name.trim().is_empty() || start.token.trim().is_empty() {
        return Err(crate::error::Error::Tunnel(
            "name and token must be non-empty".into(),
        ));
    }
    if !matches!(start.url.scheme(), "ws" | "wss") {
        return Err(crate::error::Error::Tunnel(format!(
            "unsupported tunnel URL scheme {:?}",
            start.url.scheme()
        )));
    }

    let watch_shutdown = shutdown.clone();
    let watcher = tokio::spawn(async move {
        let mut buf = String::new();
        loop {
            buf.clear();
            match tokio::time::timeout(
                heartbeat_timeout,
                (&mut reader).take(256).read_line(&mut buf),
            )
            .await
            {
                Ok(Ok(0)) | Ok(Err(_)) | Err(_) => {
                    watch_shutdown.cancel();
                    return;
                }
                Ok(Ok(_)) => {
                    if buf.trim() == "close" {
                        watch_shutdown.cancel();
                        return;
                    }
                }
            }
        }
    });

    let client = TunnelClient {
        name: start.name,
        control: start.url,
        token: start.token,
        ports: start.ports.map(|ports| ports.into_iter().collect()),
        tls,
    };
    run(client, shutdown).await;
    watcher.abort();
    Ok(())
}

/// First and largest reconnect delay of the control channel.
const BACKOFF_START: Duration = Duration::from_millis(500);
const BACKOFF_MAX: Duration = Duration::from_secs(15);

/// A control-channel frame (JSON text).
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlMessage {
    /// Server → client: relay a new connection to the loopback at `port`.
    Open {
        /// Stream id, 128-bit lowercase hex.
        id: String,
        /// The loopback port to reach.
        port: u16,
    },
    /// Client → server: the stream will not be opened.
    Refused {
        /// The stream id from the `open`.
        id: String,
        /// Why.
        reason: Refusal,
    },
}

/// Why a stream is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Refusal {
    /// A platform-reserved port, or one outside the grant's allowlist.
    Denied,
    /// Nothing answered on the port, or the stream cap is reached.
    Unreachable,
}

/// One tunnel grant's client: where it connects and as whom.
pub struct TunnelClient {
    /// Grant name, for logs.
    pub name: String,
    /// Control WebSocket URL; data channels are `<url>/streams/<id>`.
    pub control: Url,
    /// The task token, sent as `Authorization: Bearer`.
    pub token: String,
    /// Optional allowlist; reserved ports are refused either way.
    pub ports: Option<HashSet<u16>>,
    /// TLS client configuration for `wss` URLs.
    pub tls: Arc<rustls::ClientConfig>,
}

/// Runs the client until `shutdown` or the token's `exp`, reconnecting the
/// control channel with exponential backoff and jitter.
pub async fn run(client: TunnelClient, shutdown: CancellationToken) {
    let client = Arc::new(client);
    let expiry = token_expiry(&client.token);
    let streams = Arc::new(Semaphore::new(MAX_STREAMS));
    let mut backoff = BACKOFF_START;
    loop {
        if expired(expiry) {
            tracing::info!(grant = %client.name, "tunnel token expired; client stops");
            return;
        }
        match connect(&client, &client.control).await {
            Ok(control) => {
                tracing::info!(grant = %client.name, url = %client.control, "tunnel connected");
                backoff = BACKOFF_START;
                let ended = tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = sleep_until_expiry(expiry) => return,
                    ended = control_session(&client, control, &streams) => ended,
                };
                tracing::info!(grant = %client.name, ?ended, "tunnel control channel closed");
            }
            Err(err) => {
                tracing::info!(grant = %client.name, error = %err, "tunnel connect failed");
            }
        }
        let delay = backoff + jitter(backoff / 4);
        backoff = (backoff * 2).min(BACKOFF_MAX);
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(delay) => {}
        }
    }
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Serves one control connection until it closes or fails.
async fn control_session(
    client: &Arc<TunnelClient>,
    mut control: Socket,
    streams: &Arc<Semaphore>,
) -> Result<(), BoxError> {
    while let Some(frame) = control.next().await {
        let Message::Text(text) = frame? else {
            // Pings are answered by the WebSocket layer; nothing else is expected.
            continue;
        };
        let Ok(ControlMessage::Open { id, port }) = serde_json::from_str::<ControlMessage>(&text)
        else {
            tracing::debug!(grant = %client.name, "ignoring an unexpected control frame");
            continue;
        };
        if !valid_stream_id(&id) {
            tracing::info!(grant = %client.name, port, "ignoring an open with a malformed stream id");
            continue;
        }
        match accept(client, port, streams).await {
            Ok((tcp, permit)) => {
                let client = Arc::clone(client);
                let span =
                    tracing::debug_span!("tunnel.stream", grant = %client.name, id = %id, port);
                tokio::spawn(
                    async move {
                        relay(&client, &id, tcp).await;
                        drop(permit);
                    }
                    .instrument(span),
                );
            }
            Err(reason) => {
                tracing::info!(grant = %client.name, port, ?reason, "tunnel stream refused");
                let reply = serde_json::to_string(&ControlMessage::Refused { id, reason })?;
                control.send(Message::Text(reply.into())).await?;
            }
        }
    }
    Ok(())
}

/// Decides one `open`: the port rules, the stream cap, then the TCP connect.
async fn accept(
    client: &TunnelClient,
    port: u16,
    streams: &Arc<Semaphore>,
) -> Result<(TcpStream, OwnedSemaphorePermit), Refusal> {
    if ports::is_reserved(port)
        || client
            .ports
            .as_ref()
            .is_some_and(|ports| !ports.contains(&port))
    {
        return Err(Refusal::Denied);
    }
    let permit = Arc::clone(streams)
        .try_acquire_owned()
        .map_err(|_| Refusal::Unreachable)?;
    // Dev servers bind "localhost", which Node resolves to ::1 first (Vite
    // listens on [::1] only): try both loopbacks, IPv4 then IPv6, in one budget.
    let loopbacks = [
        SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
        SocketAddr::from((Ipv6Addr::LOCALHOST, port)),
    ];
    match tokio::time::timeout(TCP_CONNECT_TIMEOUT, TcpStream::connect(&loopbacks[..])).await {
        Ok(Ok(tcp)) => Ok((tcp, permit)),
        _ => Err(Refusal::Unreachable),
    }
}

/// Opens the stream's data channel and relays bytes until either side closes.
async fn relay(client: &TunnelClient, id: &str, mut tcp: TcpStream) {
    let mut url = client.control.clone();
    let path = format!("{}/streams/{id}", url.path().trim_end_matches('/'));
    url.set_path(&path);
    let mut data = match connect(client, &url).await {
        Ok(data) => data,
        Err(err) => {
            tracing::info!(error = %err, "tunnel data channel failed");
            return;
        }
    };
    let (mut tcp_read, mut tcp_write) = tcp.split();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        tokio::select! {
            read = tcp_read.read(&mut buf) => match read {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if data.send(Message::Binary(buf[..n].to_vec().into())).await.is_err() {
                        return;
                    }
                }
            },
            frame = data.next() => match frame {
                Some(Ok(Message::Binary(bytes))) => {
                    if tcp_write.write_all(&bytes).await.is_err() {
                        break;
                    }
                }
                Some(Ok(Message::Close(_)) | Err(_)) | None => {
                    let _ = tcp_write.shutdown().await;
                    return;
                }
                Some(Ok(_)) => {}
            },
        }
    }
    let _ = data.close(None).await;
}

/// Connects a WebSocket to `url` with the token and the subprotocol.
async fn connect(client: &TunnelClient, url: &Url) -> Result<Socket, BoxError> {
    let request = ClientRequestBuilder::new(url.as_str().parse()?)
        .with_header("Authorization", format!("Bearer {}", client.token))
        .with_sub_protocol(SUBPROTOCOL);
    let tls = tokio_tungstenite::Connector::Rustls(Arc::clone(&client.tls));
    let (socket, _) =
        tokio_tungstenite::connect_async_tls_with_config(request, None, false, Some(tls)).await?;
    Ok(socket)
}

/// Stream ids are 128-bit hex (32 characters); anything else never reaches a URL.
fn valid_stream_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The token's `exp` (seconds since the epoch), read without verification:
/// the client only uses it to stop when the server would refuse it anyway.
fn token_expiry(token: &str) -> Option<u64> {
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    serde_json::from_slice::<serde_json::Value>(&bytes)
        .ok()?
        .get("exp")?
        .as_u64()
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn expired(expiry: Option<u64>) -> bool {
    expiry.is_some_and(|exp| now_secs() >= exp)
}

/// Sleeps until the token expires; forever without an `exp`.
async fn sleep_until_expiry(expiry: Option<u64>) {
    match expiry {
        Some(exp) => tokio::time::sleep(Duration::from_secs(exp.saturating_sub(now_secs()))).await,
        None => std::future::pending().await,
    }
}

/// Up to `max` of jitter, from the clock: enough to spread reconnects.
fn jitter(max: Duration) -> Duration {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    let max_nanos = max.as_nanos().max(1);
    Duration::from_nanos((u128::from(nanos) % max_nanos) as u64)
}
