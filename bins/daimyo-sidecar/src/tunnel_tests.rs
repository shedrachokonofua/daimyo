//! The tunnel client against a fake tunnel server speaking the wire protocol:
//! relays bytes, refuses the platform's ports, honors the allowlist, reports
//! unreachable ports, ignores malformed stream ids, and reconnects.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, mpsc};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::tunnel::{ControlMessage, Refusal, SUBPROTOCOL, TunnelClient, run};

const TOKEN: &str = "tunnel-test-token";
const STREAM_ID: &str = "0123456789abcdef0123456789abcdef";

/// A fake tunnel server: what it sends down the control channel, what the
/// client answers, the data channels the client opens, and how many control
/// connections it has accepted.
struct FakeServer {
    url: Url,
    send: mpsc::UnboundedSender<ControlMessage>,
    replies: mpsc::UnboundedReceiver<ControlMessage>,
    data: mpsc::UnboundedReceiver<(String, WebSocketStream<TcpStream>)>,
    controls: Arc<AtomicUsize>,
}

impl FakeServer {
    /// Starts a server; `drop_first` closes the first control connection at once.
    // The handshake callback's error type is tungstenite's `ErrorResponse`.
    #[allow(clippy::result_large_err)]
    async fn start(drop_first: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = Url::parse(&format!(
            "ws://{}/api/tunnel",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let (send, outbound) = mpsc::unbounded_channel::<ControlMessage>();
        let outbound = Arc::new(Mutex::new(outbound));
        let (reply_tx, replies) = mpsc::unbounded_channel();
        let (data_tx, data) = mpsc::unbounded_channel();
        let controls = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::clone(&controls);
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let path = Arc::new(std::sync::Mutex::new(String::new()));
                let seen = Arc::clone(&path);
                let Ok(mut ws) =
                    tokio_tungstenite::accept_hdr_async(
                        tcp,
                        move |request: &Request, mut response: Response| {
                            let authorized = request.headers().get("authorization")
                                == Some(&HeaderValue::from_static("Bearer tunnel-test-token"));
                            let speaks =
                                request.headers().get("sec-websocket-protocol").is_some_and(
                                    |value| value.to_str().unwrap_or("").contains(SUBPROTOCOL),
                                );
                            if !authorized || !speaks {
                                let mut refusal = ErrorResponse::new(None);
                                *refusal.status_mut() = StatusCode::FORBIDDEN;
                                return Err(refusal);
                            }
                            response.headers_mut().insert(
                                "sec-websocket-protocol",
                                HeaderValue::from_static(SUBPROTOCOL),
                            );
                            *seen.lock().unwrap() = request.uri().path().to_owned();
                            Ok(response)
                        },
                    )
                    .await
                else {
                    continue;
                };
                let path = path.lock().unwrap().clone();
                if let Some(id) = path.strip_prefix("/api/tunnel/streams/") {
                    let _ = data_tx.send((id.to_owned(), ws));
                    continue;
                }
                let count = accepted.fetch_add(1, Ordering::SeqCst) + 1;
                if drop_first && count == 1 {
                    let _ = ws.close(None).await;
                    continue;
                }
                let outbound = Arc::clone(&outbound);
                let reply_tx = reply_tx.clone();
                tokio::spawn(async move {
                    let mut outbound = outbound.lock().await;
                    loop {
                        tokio::select! {
                            Some(frame) = outbound.recv() => {
                                let text = serde_json::to_string(&frame).unwrap();
                                if ws.send(Message::Text(text.into())).await.is_err() {
                                    return;
                                }
                            }
                            frame = ws.next() => match frame {
                                Some(Ok(Message::Text(text))) => {
                                    let _ = reply_tx.send(serde_json::from_str(&text).unwrap());
                                }
                                Some(Ok(_)) => {}
                                _ => return,
                            },
                        }
                    }
                });
            }
        });
        Self {
            url,
            send,
            replies,
            data,
            controls,
        }
    }

    /// Asks the client to open `port` under `id`.
    fn open(&self, id: &str, port: u16) {
        self.send
            .send(ControlMessage::Open {
                id: id.to_owned(),
                port,
            })
            .expect("the control channel is up");
    }

    async fn reply(&mut self) -> ControlMessage {
        tokio::time::timeout(Duration::from_secs(5), self.replies.recv())
            .await
            .expect("the client answers in time")
            .expect("a reply")
    }

    /// Whether the client opens a data channel within `wait`.
    async fn opened_data(
        &mut self,
        wait: Duration,
    ) -> Option<(String, WebSocketStream<TcpStream>)> {
        tokio::time::timeout(wait, self.data.recv())
            .await
            .ok()
            .flatten()
    }
}

/// A client of `server` for the test token, optionally with an allowlist.
fn start_client(server: &FakeServer, ports: Option<&[u16]>) -> CancellationToken {
    let shutdown = CancellationToken::new();
    let client = TunnelClient {
        name: "browser-tunnel".to_owned(),
        control: server.url.clone(),
        token: TOKEN.to_owned(),
        ports: ports.map(|ports| ports.iter().copied().collect()),
        tls: Arc::new(crate::proxy::tls_config(None).expect("a TLS config")),
    };
    tokio::spawn(run(client, shutdown.clone()));
    shutdown
}

/// Waits until the server has accepted `n` control connections.
async fn until_controls(server: &FakeServer, n: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while server.controls.load(Ordering::SeqCst) < n {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the client connects");
}

/// A TCP echo server on loopback, standing in for the agent's dev server.
async fn echo_server() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                while let Ok(n) = tcp.read(&mut buf).await {
                    if n == 0 || tcp.write_all(&buf[..n]).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    port
}

#[tokio::test]
async fn an_open_relays_bytes_both_ways_through_the_data_channel() {
    let mut server = FakeServer::start(false).await;
    let echo = echo_server().await;
    let shutdown = start_client(&server, None);
    until_controls(&server, 1).await;
    server.open(STREAM_ID, echo);
    let (id, mut data) = server
        .opened_data(Duration::from_secs(5))
        .await
        .expect("the client opens the data channel");
    assert_eq!(id, STREAM_ID);
    data.send(Message::Binary(b"GET / HTTP/1.1\r\n".to_vec().into()))
        .await
        .unwrap();
    let echoed = tokio::time::timeout(Duration::from_secs(5), data.next())
        .await
        .expect("an echo in time")
        .expect("a frame")
        .expect("a good frame");
    assert_eq!(
        echoed,
        Message::Binary(b"GET / HTTP/1.1\r\n".to_vec().into())
    );
    shutdown.cancel();
}

#[tokio::test]
async fn the_platforms_own_ports_are_refused_without_a_connect() {
    let mut server = FakeServer::start(false).await;
    let shutdown = start_client(&server, None);
    until_controls(&server, 1).await;
    for port in [
        daimyo_types::contract::ports::MCP,
        daimyo_types::contract::ports::AGENT,
    ] {
        server.open(STREAM_ID, port);
        assert_eq!(
            server.reply().await,
            ControlMessage::Refused {
                id: STREAM_ID.to_owned(),
                reason: Refusal::Denied
            },
            "port {port} is the platform's"
        );
    }
    assert!(
        server
            .opened_data(Duration::from_millis(300))
            .await
            .is_none()
    );
    shutdown.cancel();
}

#[tokio::test]
async fn an_allowlist_refuses_every_other_port() {
    let mut server = FakeServer::start(false).await;
    let allowed = echo_server().await;
    let other = echo_server().await;
    let shutdown = start_client(&server, Some(&[allowed]));
    until_controls(&server, 1).await;
    server.open(STREAM_ID, other);
    assert_eq!(
        server.reply().await,
        ControlMessage::Refused {
            id: STREAM_ID.to_owned(),
            reason: Refusal::Denied
        }
    );
    server.open(STREAM_ID, allowed);
    assert!(
        server.opened_data(Duration::from_secs(5)).await.is_some(),
        "the allowed port relays"
    );
    shutdown.cancel();
}

/// `localhost` dev servers often bind only the IPv6 loopback (Node resolves
/// `localhost` to `::1` first, so Vite listens on `[::1]`): the tunnel still
/// reaches them.
#[tokio::test]
async fn a_server_bound_only_to_the_ipv6_loopback_is_reached() {
    let listener = TcpListener::bind("[::1]:0")
        .await
        .expect("an IPv6 loopback");
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let _ = tcp.write_all(b"from-ipv6").await;
        }
    });
    let mut server = FakeServer::start(false).await;
    let shutdown = start_client(&server, None);
    until_controls(&server, 1).await;
    server.open(STREAM_ID, port);
    let (_, mut data) = server
        .opened_data(Duration::from_secs(5))
        .await
        .expect("the client relays to [::1]");
    let greeting = tokio::time::timeout(Duration::from_secs(5), data.next())
        .await
        .expect("bytes in time")
        .expect("a frame")
        .expect("a good frame");
    assert_eq!(greeting, Message::Binary(b"from-ipv6".to_vec().into()));
    shutdown.cancel();
}

#[tokio::test]
async fn a_port_nothing_listens_on_is_unreachable() {
    let mut server = FakeServer::start(false).await;
    let closed = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().port()
    };
    let shutdown = start_client(&server, None);
    until_controls(&server, 1).await;
    server.open(STREAM_ID, closed);
    assert_eq!(
        server.reply().await,
        ControlMessage::Refused {
            id: STREAM_ID.to_owned(),
            reason: Refusal::Unreachable
        }
    );
    shutdown.cancel();
}

#[tokio::test]
async fn a_malformed_stream_id_never_reaches_a_url() {
    let mut server = FakeServer::start(false).await;
    let echo = echo_server().await;
    let shutdown = start_client(&server, None);
    until_controls(&server, 1).await;
    server.open("../../api/sessions", echo);
    assert!(
        server
            .opened_data(Duration::from_millis(500))
            .await
            .is_none()
    );
    server.open(STREAM_ID, echo);
    let (id, _) = server
        .opened_data(Duration::from_secs(5))
        .await
        .expect("a valid id relays");
    assert_eq!(id, STREAM_ID);
    shutdown.cancel();
}

#[tokio::test]
async fn the_client_reconnects_after_the_control_channel_drops() {
    let server = FakeServer::start(true).await;
    let shutdown = start_client(&server, None);
    until_controls(&server, 2).await;
    shutdown.cancel();
}

#[tokio::test]
async fn tunnel_stdin_protocol_connects_and_closes_on_close_and_timeout() {
    let server = FakeServer::start(false).await;
    let (mut writer, reader) = tokio::io::duplex(4096);
    let tls = Arc::new(crate::proxy::tls_config(None).unwrap());
    let shutdown = CancellationToken::new();
    let task_shutdown = shutdown.clone();
    let task = tokio::spawn(async move {
        crate::tunnel::run_from_reader(reader, tls, task_shutdown, Duration::from_secs(2)).await
    });
    let start = serde_json::json!({
        "name": "browser-tunnel",
        "url": server.url.as_str(),
        "token": TOKEN,
    });
    writer
        .write_all(format!("{start}\n").as_bytes())
        .await
        .unwrap();
    until_controls(&server, 1).await;
    writer.write_all(b"\n").await.unwrap();
    writer.write_all(b"close\n").await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("tunnel stops on close")
        .unwrap()
        .unwrap();

    // Missing heartbeats shut the tunnel down cleanly even without EOF.
    let (mut w2, r2) = tokio::io::duplex(4096);
    w2.write_all(format!("{start}\n").as_bytes()).await.unwrap();
    let tls2 = Arc::new(crate::proxy::tls_config(None).unwrap());
    tokio::time::timeout(
        Duration::from_secs(3),
        crate::tunnel::run_from_reader(
            r2,
            tls2,
            CancellationToken::new(),
            Duration::from_millis(200),
        ),
    )
    .await
    .expect("tunnel stops on heartbeat timeout")
    .unwrap();
    drop(w2);

    // Unsupported URL scheme refused before dialing.
    let tls3 = Arc::new(crate::proxy::tls_config(None).unwrap());
    let bad = serde_json::json!({
        "name": "browser-tunnel",
        "url": "https://desktop.example/api/tunnel",
        "token": "secret-should-not-appear",
    });
    let err = crate::tunnel::run_from_reader(
        std::io::Cursor::new(format!("{bad}\n")),
        tls3,
        CancellationToken::new(),
        Duration::from_secs(2),
    )
    .await
    .expect_err("https rejected");
    assert!(!err.to_string().contains("secret-should-not-appear"));
}
