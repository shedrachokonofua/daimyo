// Behavioral tests for the sidecar proxy (§9.2, plan Task 4).

use std::convert::Infallible;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener as StdListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::config::{SidecarConfig, ensure_loopback};
use crate::error::Error;
use crate::server;
use crate::test_support::SERVER;
use bytes::Bytes;
use daimyo_types::contract::ports;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use http_body_util::{BodyExt, Either, Full, StreamBody};
use hyper::body::Frame;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use tokio_util::sync::CancellationToken;

const GRANT_TOKEN: &str = "grant-token-do-not-log-9f3a";
const CLIENT_TOKEN: &str = "client-token-should-be-stripped";

/// What the fake upstream observed and how it answers.
struct Upstream {
    authorization: Mutex<Option<String>>,
    path: Mutex<Option<String>>,
    /// Every header of the last request.
    headers: parking_lot::Mutex<http::HeaderMap>,
    body: Vec<u8>,
    /// SSE frames served one at a time; a buffering proxy would hold them all.
    sse: Vec<Bytes>,
}

impl Upstream {
    fn plain(body: &'static [u8]) -> Self {
        Self {
            authorization: Mutex::new(None),
            path: Mutex::new(None),
            headers: parking_lot::Mutex::new(http::HeaderMap::new()),
            body: body.to_vec(),
            sse: Vec::new(),
        }
    }

    fn sse(frames: &[&'static [u8]]) -> Self {
        Self {
            authorization: Mutex::new(None),
            path: Mutex::new(None),
            headers: parking_lot::Mutex::new(http::HeaderMap::new()),
            body: Vec::new(),
            sse: frames.iter().copied().map(Bytes::from_static).collect(),
        }
    }
}

/// Serves `upstream` on an ephemeral port and returns its base URL.
async fn spawn_upstream(upstream: Arc<Upstream>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let builder = Builder::new(TokioExecutor::new());
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let upstream = Arc::clone(&upstream);
            let connection = builder
                .serve_connection(
                    TokioIo::new(stream),
                    service_fn(move |request| handle(Arc::clone(&upstream), request)),
                )
                .into_owned();
            tokio::spawn(async move {
                let _ = connection.await;
            });
        }
    });
    format!("http://127.0.0.1:{port}")
}

type ReplyBody = Either<
    Full<Bytes>,
    StreamBody<futures_util::stream::Iter<std::vec::IntoIter<Result<Frame<Bytes>, Infallible>>>>,
>;

/// Records the request and answers with the configured body.
async fn handle(
    upstream: Arc<Upstream>,
    request: Request<hyper::body::Incoming>,
) -> Result<Response<ReplyBody>, Infallible> {
    *upstream.authorization.lock().unwrap() = request
        .headers()
        .get(http::header::AUTHORIZATION)
        .map(|value| value.to_str().unwrap().to_owned());
    *upstream.path.lock().unwrap() = Some(request.uri().path_and_query().unwrap().to_string());
    *upstream.headers.lock() = request.headers().clone();
    let _ = request.into_body().collect().await;

    let response = if upstream.sse.is_empty() {
        Response::new(Either::Left(Full::new(Bytes::from(upstream.body.clone()))))
    } else {
        let frames = upstream
            .sse
            .iter()
            .cloned()
            .map(|frame| Ok(Frame::data(frame)))
            .collect::<Vec<_>>()
            .into_iter();
        Response::builder()
            .header(http::header::CONTENT_TYPE, "text/event-stream")
            .body(Either::Right(StreamBody::new(futures_util::stream::iter(
                frames,
            ))))
            .unwrap()
    };
    Ok(response)
}

/// Starts a sidecar for `grants` and waits until `/readyz` answers 200.
async fn start(
    grants: GrantsFile,
) -> (
    CancellationToken,
    ServerHandle,
    tokio::sync::MutexGuard<'static, ()>,
) {
    let server = SERVER.lock().await;
    let (shutdown, handle) = start_without_lock(grants).await;
    (shutdown, handle, server)
}

/// [`start`] after the caller took the [`SERVER`] lock itself.
pub(crate) async fn start_without_lock(grants: GrantsFile) -> (CancellationToken, ServerHandle) {
    let config = SidecarConfig::from_grants(grants).unwrap();
    let shutdown = CancellationToken::new();
    let handle = spawn_server(config, shutdown.clone());
    let ready = format!("http://127.0.0.1:{}/readyz", ports::READINESS);
    for _ in 0..100 {
        if let Ok(response) = client().get(ready.parse::<http::Uri>().unwrap()).await
            && response.status() == StatusCode::OK
        {
            return (shutdown, handle);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("sidecar never became ready");
}

/// Runs the server on its own current-thread runtime.
///
/// The server drives connections on a `LocalSet`, so its future is not `Send`
/// and cannot be spawned onto the test runtime.
pub(crate) fn spawn_server(config: SidecarConfig, shutdown: CancellationToken) -> ServerHandle {
    let (tx, rx) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = runtime.block_on(server::serve(config, shutdown));
        let _ = tx.send(result);
    });
    ServerHandle { thread, result: rx }
}
pub(crate) struct ServerHandle {
    thread: std::thread::JoinHandle<()>,
    result: std::sync::mpsc::Receiver<Result<(), crate::error::Error>>,
}

impl ServerHandle {
    /// Waits for the server thread to finish and returns its result.
    pub(crate) fn join(self) -> Result<(), crate::error::Error> {
        self.thread.join().unwrap();
        self.result.recv().unwrap()
    }
}

/// The client the tests call the sidecar with.
fn client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

/// A grants file with one model grant pointing at `upstream`.
fn model_grants(upstream: &str) -> GrantsFile {
    GrantsFile::new(
        "01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
        vec![IssuedGrant::Model {
            name: "primary".into(),
            upstream: upstream.parse().unwrap(),
            token: SecretString::new(GRANT_TOKEN),
        }],
    )
}

#[tokio::test]
async fn proxied_request_carries_the_grant_and_drops_the_client_header() {
    let upstream = Arc::new(Upstream::plain(b"pong"));
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) = start(model_grants(&base)).await;

    let request = Request::builder()
        .method(http::Method::POST)
        .uri(format!(
            "http://127.0.0.1:{}/v1/chat/completions",
            ports::MODEL
        ))
        .header(
            http::header::AUTHORIZATION,
            format!("Bearer {CLIENT_TOKEN}"),
        )
        .body(Full::new(Bytes::from_static(b"{\"stream\":false}")))
        .unwrap();
    let response = client().request(request).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();

    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], b"pong");
    let seen = upstream.authorization.lock().unwrap().clone().unwrap();
    assert_eq!(seen, format!("Bearer {GRANT_TOKEN}"));
    assert!(!seen.contains(CLIENT_TOKEN));
    assert_eq!(
        upstream.path.lock().unwrap().as_deref(),
        Some("/v1/chat/completions")
    );

    shutdown.cancel();
    handle.join().unwrap();
}

/// Claude Code on a harness agent (§6.3) calls `POST /v1/messages?beta=true`
/// on `ANTHROPIC_BASE_URL` = the model port, with a placeholder key in
/// `x-api-key` (or `Authorization`). LiteLLM serves `/v1/messages` for its
/// aliases; the proxy must forward the path and Anthropic headers intact
/// and replace every client credential with the grant's key.
#[tokio::test]
async fn anthropic_messages_reach_litellm_with_only_the_grant_key() {
    let upstream = Arc::new(Upstream::plain(b"{\"type\":\"message\"}"));
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) = start(model_grants(&base)).await;

    let request = Request::builder()
        .method(http::Method::POST)
        .uri(format!(
            "http://127.0.0.1:{}/v1/messages?beta=true",
            ports::MODEL
        ))
        .header("x-api-key", CLIENT_TOKEN)
        .header(
            http::header::AUTHORIZATION,
            format!("Bearer {CLIENT_TOKEN}"),
        )
        .header("anthropic-version", "2023-06-01")
        .header("anthropic-beta", "claude-code-20250219")
        .body(Full::new(Bytes::from_static(
            b"{\"model\":\"moira/strong\",\"max_tokens\":16,\"messages\":[]}",
        )))
        .unwrap();
    let response = client().request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    assert_eq!(
        upstream.path.lock().unwrap().as_deref(),
        Some("/v1/messages?beta=true")
    );
    let headers = upstream.headers.lock().clone();
    assert_eq!(headers["authorization"], format!("Bearer {GRANT_TOKEN}"));
    assert!(
        !headers.contains_key("x-api-key"),
        "the client's x-api-key must not reach the upstream: {headers:?}"
    );
    assert_eq!(headers["anthropic-version"], "2023-06-01");
    assert_eq!(headers["anthropic-beta"], "claude-code-20250219");

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn sse_frames_are_forwarded_individually() {
    let frames: [&[u8]; 3] = [b"data: one\n\n", b"data: two\n\n", b"data: three\n\n"];
    let upstream = Arc::new(Upstream::sse(&frames));
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) = start(model_grants(&base)).await;

    let request = Request::builder()
        .uri(format!(
            "http://127.0.0.1:{}/v1/chat/completions",
            ports::MODEL
        ))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = client().request(request).await.unwrap();
    assert_eq!(
        response.headers().get(http::header::CONTENT_TYPE).unwrap(),
        "text/event-stream"
    );

    let mut body = response.into_body();
    let mut received = Vec::new();
    while let Some(frame) = body.frame().await {
        if let Some(data) = frame.unwrap().data_ref() {
            received.push(data.clone());
        }
    }
    assert_eq!(received.len(), frames.len(), "every SSE frame is forwarded");
    for (got, want) in received.iter().zip(frames) {
        assert_eq!(&got[..], want);
    }

    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn request_logs_contain_no_token() {
    let _server = SERVER.lock().await;
    let logs = Arc::new(Mutex::new(Vec::<u8>::new()));
    install_log_capture(Arc::clone(&logs));

    let upstream = Arc::new(Upstream::plain(b"ok"));
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle) = start_without_lock(model_grants(&base)).await;

    let request = Request::builder()
        .uri(format!("http://127.0.0.1:{}/v1/models", ports::MODEL))
        .header(
            http::header::AUTHORIZATION,
            format!("Bearer {CLIENT_TOKEN}"),
        )
        .body(Full::new(Bytes::new()))
        .unwrap();
    client().request(request).await.unwrap();

    let captured = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
    assert!(
        captured.contains("proxied"),
        "expected a proxy span, got {captured}"
    );
    assert!(
        !captured.contains(GRANT_TOKEN),
        "grant token leaked: {captured}"
    );
    assert!(
        !captured.contains(CLIENT_TOKEN),
        "client token leaked: {captured}"
    );
    assert!(
        !captured.contains("Bearer"),
        "authorization value leaked: {captured}"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

/// Installs a JSON subscriber that writes into `logs`, once per process.
pub(crate) fn install_log_capture(logs: Arc<Mutex<Vec<u8>>>) {
    use std::sync::Once;
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        let logs = Arc::clone(&logs);
        tracing_subscriber::fmt()
            .json()
            .with_ansi(false)
            .with_writer(move || LogWriter(Arc::clone(&logs)))
            .init();
    });
}

/// Appends tracing output to a shared buffer.
struct LogWriter(Arc<Mutex<Vec<u8>>>);

impl Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogWriter {
    type Writer = LogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        LogWriter(Arc::clone(&self.0))
    }
}

#[tokio::test]
async fn non_loopback_address_is_refused_before_any_bind() {
    let _server = SERVER.lock().await;
    let addr = "0.0.0.0:15001".parse().unwrap();
    assert!(matches!(
        ensure_loopback(addr),
        Err(Error::NonLoopback { .. })
    ));
    // The refusal happens before a socket exists, so the port is still free.
    assert!(StdListener::bind(addr).is_ok());
}

#[tokio::test]
async fn readiness_stays_down_until_every_listener_binds() {
    let _server = SERVER.lock().await;
    // Hold the model port so the sidecar cannot finish binding.
    let _held = StdListener::bind(("127.0.0.1", ports::MODEL)).unwrap();
    let config = SidecarConfig::from_grants(model_grants("http://127.0.0.1:9")).unwrap();
    let shutdown = CancellationToken::new();
    let serve = spawn_server(config, shutdown.clone());
    let mut reader = connect_when_listening(ports::READINESS);
    reader
        .get_mut()
        .write_all(b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let status = reader.lines().next().unwrap().unwrap();
    assert!(
        status.starts_with("HTTP/1.1 503"),
        "readiness passed before every listener was bound: {status}"
    );

    shutdown.cancel();
    assert!(serve.join().is_err());
}

/// Connects once something accepts on `port`.
fn connect_when_listening(port: u16) -> BufReader<std::net::TcpStream> {
    let addr = format!("127.0.0.1:{port}");
    for _ in 0..100 {
        if let Ok(stream) = std::net::TcpStream::connect(&addr) {
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            return BufReader::new(stream);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("nothing accepted on {addr}");
}

#[tokio::test]
async fn shutdown_releases_the_ports() {
    let upstream = Arc::new(Upstream::plain(b"ok"));
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) = start(model_grants(&base)).await;

    shutdown.cancel();
    handle.join().unwrap();

    for port in [ports::READINESS, ports::MODEL] {
        StdListener::bind(("127.0.0.1", port))
            .unwrap_or_else(|error| panic!("port {port} still held after shutdown: {error}"));
    }
}
