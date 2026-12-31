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
use daimyo_types::grants::{GrantCredential, GrantsFile, IssuedGrant, SecretString};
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
pub(crate) async fn start(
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
    start_config(SidecarConfig::from_grants(grants).unwrap()).await
}

/// [`start_without_lock`] for an already-built configuration.
async fn start_config(config: SidecarConfig) -> (CancellationToken, ServerHandle) {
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
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        vec![IssuedGrant::Model {
            name: "primary".into(),
            upstream: upstream.parse().unwrap(),
            token: SecretString::new(GRANT_TOKEN),
            fallbacks: Default::default(),
            gateway: false,
            models: Vec::new(),
        }],
    )
}

#[tokio::test]
async fn readiness_implies_the_policy_decision_endpoint_answers() {
    use daimyo_types::tool_policy::{ToolPolicies, ToolPolicy, ToolPolicyContext, ToolPolicyEntry};

    let mut grants = GrantsFile::new(
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        Vec::new(),
    );
    grants.tool_policies = Some(ToolPolicies {
        org: Vec::new(),
        harness: vec![ToolPolicyEntry {
            name: "bash".into(),
            policy: ToolPolicy::Deny,
            when: None,
            read_only: false,
        }],
        approval_timeout_secs: 600,
        context: ToolPolicyContext {
            org: "qa".into(),
            project: "e2e".into(),
            agent: "researcher".into(),
            id: grants.workload.as_str().to_string(),
            workload_kind: daimyo_types::workload::WorkloadKind::Task,
            session: None,
        },
    });
    // start returns at the first 200 from the readiness port.
    let (shutdown, handle, _server) = start(grants).await;
    let ready = client()
        .get(
            format!("http://127.0.0.1:{}/readyz", ports::DECISION)
                .parse::<http::Uri>()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);
    let request = Request::builder()
        .method(http::Method::POST)
        .uri(format!("http://127.0.0.1:{}/permission", ports::DECISION))
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from_static(
            b"{\"tool\":\"bash\",\"args\":{}}",
        )))
        .unwrap();
    let response = client().request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let answer: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(answer["decision"], "deny");
    shutdown.cancel();
    handle.join().unwrap();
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

#[tokio::test]
async fn gateway_post_keeps_token_out_of_logs_and_response() {
    const GATEWAY_TOKEN: &str = "gw-secret-token-do-not-leak-7e2c";
    let _server = SERVER.lock().await;
    let logs = Arc::new(Mutex::new(Vec::<u8>::new()));
    install_log_capture(Arc::clone(&logs));

    let upstream = Arc::new(Upstream::plain(
        br#"{"choices":[{"message":{"content":"ok"}}]}"#,
    ));
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let grants = GrantsFile::new(
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        vec![IssuedGrant::Model {
            name: "gateway-primary".into(),
            upstream: format!("{base}/v1").parse().unwrap(),
            token: SecretString::new(GATEWAY_TOKEN),
            fallbacks: Default::default(),
            gateway: true,
            models: vec!["tier/strong".into()],
        }],
    );
    let debug_grants = format!("{grants:?}");
    assert!(
        !debug_grants.contains(GATEWAY_TOKEN),
        "grants debug output leaked gateway token"
    );
    let (shutdown, handle) = start_without_lock(grants).await;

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
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from_static(
            br#"{"model":"tier/strong","stream":false,"messages":[]}"#,
        )))
        .unwrap();
    let response = client().request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let body_text = String::from_utf8_lossy(&body);
    assert!(
        !body_text.contains(GATEWAY_TOKEN),
        "response body leaked gateway token: {body_text}"
    );
    assert!(
        !body_text.contains(CLIENT_TOKEN),
        "response body leaked client token: {body_text}"
    );

    assert_eq!(
        upstream.authorization.lock().unwrap().as_deref(),
        Some(format!("Bearer {GATEWAY_TOKEN}").as_str()),
        "upstream must receive the gateway token"
    );
    assert_eq!(
        upstream.path.lock().unwrap().as_deref(),
        Some("/v1/chat/completions")
    );

    let captured = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
    assert!(
        captured.contains("proxied"),
        "expected a proxy span, got {captured}"
    );
    assert!(
        !captured.contains(GATEWAY_TOKEN),
        "gateway token leaked in logs: {captured}"
    );
    assert!(
        !captured.contains(CLIENT_TOKEN),
        "client token leaked in logs: {captured}"
    );
    assert!(
        !captured.contains("Bearer"),
        "authorization header leaked in logs: {captured}"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

/// Installs a JSON subscriber that writes into `logs` (retargeting on later calls).
pub(crate) fn install_log_capture(logs: Arc<Mutex<Vec<u8>>>) {
    static LOG_SINK: std::sync::OnceLock<Mutex<Arc<Mutex<Vec<u8>>>>> = std::sync::OnceLock::new();
    let sink = LOG_SINK.get_or_init(|| {
        let sink = Mutex::new(Arc::clone(&logs));
        tracing_subscriber::fmt()
            .json()
            .with_ansi(false)
            .with_writer(|| {
                let target = Arc::clone(&LOG_SINK.get().unwrap().lock().unwrap());
                LogWriter(target)
            })
            .init();
        sink
    });
    *sink.lock().unwrap() = logs;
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

/// A test CA and a leaf certificate for `127.0.0.1` it signed.
struct TestPki {
    ca_pem: String,
    leaf: rustls::pki_types::CertificateDer<'static>,
    leaf_key: rustls::pki_types::PrivateKeyDer<'static>,
}

fn test_pki() -> TestPki {
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose,
    };
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "daimyo sidecar test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let leaf_key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["127.0.0.1".to_owned()])
        .unwrap()
        .signed_by(&leaf_key, &issuer)
        .unwrap();
    TestPki {
        ca_pem: ca.pem(),
        leaf: leaf.der().clone(),
        leaf_key: rustls::pki_types::PrivateKeyDer::Pkcs8(leaf_key.serialize_der().into()),
    }
}

/// A one-request-per-connection HTTPS server: records each request head and
/// answers `tls-ok`. Returns its port and the recorded heads.
fn spawn_tls_upstream(pki: &TestPki) -> (u16, Arc<Mutex<Vec<String>>>) {
    use std::io::Read;
    let config = Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![pki.leaf.clone()], pki.leaf_key.clone_key())
        .unwrap(),
    );
    let listener = StdListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { break };
            let Ok(connection) = rustls::ServerConnection::new(Arc::clone(&config)) else {
                continue;
            };
            let mut tls = rustls::StreamOwned::new(connection, stream);
            let mut head = Vec::new();
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") {
                match tls.read(&mut byte) {
                    Ok(1) => head.push(byte[0]),
                    _ => break,
                }
            }
            // A client that refused the certificate never sends a request.
            if !head.ends_with(b"\r\n\r\n") {
                continue;
            }
            log.lock()
                .unwrap()
                .push(String::from_utf8_lossy(&head).into_owned());
            let _ = tls.write_all(
                b"HTTP/1.1 200 OK\r\ncontent-length: 6\r\nconnection: close\r\n\r\ntls-ok",
            );
            tls.conn.send_close_notify();
            let _ = tls.flush();
        }
    });
    (port, seen)
}

/// One http grant per `(name, upstream, prefix)`, all sending `PRIVATE-TOKEN`.
fn http_grants(grants: &[(&str, &str, &str)]) -> GrantsFile {
    GrantsFile::new(
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        grants
            .iter()
            .map(|(name, upstream, prefix)| IssuedGrant::Http {
                name: (*name).into(),
                upstream: upstream.parse().unwrap(),
                path_prefixes: vec![(*prefix).into()],
                credential: Some(GrantCredential {
                    header: "PRIVATE-TOKEN".into(),
                    token: SecretString::new(format!("{name}-{GRANT_TOKEN}")),
                }),
                internal: false,
            })
            .collect(),
    )
}

/// GETs `path` on the sidecar's http port; returns the status and body.
async fn get_http_port(path: &str) -> (StatusCode, Bytes) {
    let request = Request::builder()
        .uri(format!("http://127.0.0.1:{}{path}", ports::HTTP))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = client().request(request).await.unwrap();
    let status = response.status();
    (
        status,
        response.into_body().collect().await.unwrap().to_bytes(),
    )
}

/// D3: an https upstream is reached over TLS, its certificate checked
/// against the system roots plus the configured extra CA bundle.
#[tokio::test]
async fn https_upstream_is_proxied_over_verified_tls() {
    let _server = SERVER.lock().await;
    let pki = test_pki();
    let (port, seen) = spawn_tls_upstream(&pki);
    let ca_path = std::env::temp_dir().join(format!(
        "daimyo-sidecar-ca-{}-{port}.pem",
        std::process::id()
    ));
    std::fs::write(&ca_path, &pki.ca_pem).unwrap();
    let grants = || {
        http_grants(&[(
            "secure",
            &format!("https://127.0.0.1:{port}/api"),
            "/projects",
        )])
    };

    let mut config = SidecarConfig::from_grants(grants()).unwrap();
    config.extra_ca = Some(ca_path.clone());
    let (shutdown, handle) = start_config(config).await;
    let (status, body) = get_http_port("/secure/projects/1?state=opened").await;
    shutdown.cancel();
    handle.join().unwrap();
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(&body[..], b"tls-ok");
    let heads = seen.lock().unwrap().clone();
    assert_eq!(heads.len(), 1, "{heads:?}");
    let head = heads[0].to_ascii_lowercase();
    assert!(
        head.starts_with("get /api/projects/1?state=opened http/1.1\r\n"),
        "{head}"
    );
    assert!(
        head.contains(&format!("private-token: secure-{GRANT_TOKEN}\r\n")),
        "{head}"
    );

    // Without the test CA the certificate is untrusted: no request reaches it.
    let (shutdown, handle) = start_config(SidecarConfig::from_grants(grants()).unwrap()).await;
    let (status, _) = get_http_port("/secure/projects/1").await;
    shutdown.cancel();
    handle.join().unwrap();
    std::fs::remove_file(&ca_path).unwrap();
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(
        seen.lock().unwrap().len(),
        1,
        "an untrusted upstream got a request"
    );
}

/// D5 and D11 on a live sidecar: two http grants are both served on the http
/// port, each under its own name, and neither `..` nor a prefix lacking a
/// segment boundary crosses from one grant's allowed paths to another path.
#[tokio::test]
async fn every_http_grant_routes_under_its_own_name() {
    let first = Arc::new(Upstream::plain(b"first"));
    let second = Arc::new(Upstream::plain(b"second"));
    let first_base = spawn_upstream(Arc::clone(&first)).await;
    let second_base = spawn_upstream(Arc::clone(&second)).await;
    let (shutdown, handle, _server) = start(http_grants(&[
        ("ga", &format!("{first_base}/base"), "/allowed"),
        ("gb", &second_base, "/v1"),
    ]))
    .await;

    let (status, body) = get_http_port("/ga/allowed/x?q=1").await;
    assert_eq!((status, &body[..]), (StatusCode::OK, &b"first"[..]));
    assert_eq!(
        first.path.lock().unwrap().as_deref(),
        Some("/base/allowed/x?q=1")
    );
    assert_eq!(
        first.headers.lock()["private-token"],
        format!("ga-{GRANT_TOKEN}")
    );

    let (status, body) = get_http_port("/gb/v1/tasks").await;
    assert_eq!((status, &body[..]), (StatusCode::OK, &b"second"[..]));
    assert_eq!(second.path.lock().unwrap().as_deref(), Some("/v1/tasks"));
    assert_eq!(
        second.headers.lock()["private-token"],
        format!("gb-{GRANT_TOKEN}")
    );

    for path in [
        "/ga/allowed/../denied",
        "/ga/allowed/%2e%2e/denied",
        "/ga/allowedX",
        "/ga/v1/tasks",
        "/gb/allowed/x",
        "/gc/v1/tasks",
    ] {
        let (status, _) = get_http_port(path).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
    }
    assert_eq!(
        first.path.lock().unwrap().as_deref(),
        Some("/base/allowed/x?q=1")
    );
    assert_eq!(second.path.lock().unwrap().as_deref(), Some("/v1/tasks"));

    shutdown.cancel();
    handle.join().unwrap();
}

/// A `taskToken` http grant sends the broker's `Authorization: Bearer`
/// credential and the caller's own `Authorization` never reaches the
/// upstream (§9.1).
#[tokio::test]
async fn http_task_token_grant_injects_bearer_and_strips_the_client() {
    let upstream = Arc::new(Upstream::plain(b"ok"));
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let grants = GrantsFile::new(
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        vec![IssuedGrant::Http {
            name: "deskplane".into(),
            upstream: base.parse().unwrap(),
            path_prefixes: vec!["/api/sessions".into()],
            credential: Some(GrantCredential {
                header: "Authorization".into(),
                token: SecretString::new(format!("Bearer {GRANT_TOKEN}")),
            }),
            internal: false,
        }],
    );
    let (shutdown, handle, _server) = start(grants).await;

    let request = Request::builder()
        .uri(format!(
            "http://127.0.0.1:{}/deskplane/api/sessions",
            ports::HTTP
        ))
        .header(
            http::header::AUTHORIZATION,
            format!("Bearer {CLIENT_TOKEN}"),
        )
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = client().request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let seen = upstream.headers.lock().clone();
    assert_eq!(
        seen.get(http::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok()),
        Some(format!("Bearer {GRANT_TOKEN}").as_str()),
        "the grant's bearer replaces the client's"
    );

    shutdown.cancel();
    handle.join().unwrap();
}

fn kubernetes_grants(upstream: &str, ca_pem: String) -> GrantsFile {
    GrantsFile::new(
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        vec![IssuedGrant::Kubernetes {
            name: "cluster".into(),
            upstream: upstream.parse().unwrap(),
            ca_pem,
            token: SecretString::new(GRANT_TOKEN),
        }],
    )
}

#[tokio::test]
async fn kubernetes_uses_grant_ca_and_replaces_client_credentials() {
    let pki = test_pki();
    let (port, seen) = spawn_tls_upstream(&pki);
    let (shutdown, handle, _server) = start(kubernetes_grants(
        &format!("https://127.0.0.1:{port}"),
        pki.ca_pem,
    ))
    .await;
    let request = Request::builder()
        .uri(format!(
            "http://127.0.0.1:{}/api/v1/pods?watch=true",
            ports::KUBERNETES
        ))
        .header(http::header::AUTHORIZATION, CLIENT_TOKEN)
        .header("x-api-key", CLIENT_TOKEN)
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = client().request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "tls-ok"
    );
    let heads = seen.lock().unwrap().clone();
    assert_eq!(heads.len(), 1);
    let head = heads[0].to_ascii_lowercase();
    assert!(head.starts_with("get /api/v1/pods?watch=true http/1.1\r\n"));
    assert!(head.contains(&format!("authorization: bearer {GRANT_TOKEN}\r\n")));
    assert!(!head.contains(CLIENT_TOKEN));
    assert!(!head.contains("x-api-key"));
    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn kubernetes_refuses_each_upgrade_form_without_contacting_upstream() {
    let upstream = Arc::new(Upstream::plain(b"must not be reached"));
    let base = spawn_upstream(Arc::clone(&upstream)).await;
    let (shutdown, handle, _server) = start(kubernetes_grants(&base, test_pki().ca_pem)).await;
    for headers in [
        vec![("upgrade", "SPDY/3.1")],
        vec![("connection", "Upgrade")],
        vec![("connection", "keep-alive, uPgRaDe")],
        vec![("connection", "keep-alive"), ("connection", "upgrade")],
    ] {
        let mut request = Request::builder().uri(format!(
            "http://127.0.0.1:{}/api/v1/pods/p/exec",
            ports::KUBERNETES
        ));
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let response = client()
            .request(request.body(Full::new(Bytes::new())).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);
        let _ = response.into_body().collect().await.unwrap();
    }
    assert!(upstream.path.lock().unwrap().is_none());
    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn kubernetes_watch_delivers_first_chunk_before_upstream_finishes() {
    use futures_util::StreamExt;

    let release = Arc::new(tokio::sync::Notify::new());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let gate = Arc::clone(&release);
    let upstream = tokio::spawn(async move {
        let builder = Builder::new(TokioExecutor::new());
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let gate = Arc::clone(&gate);
            let connection = builder
                .serve_connection(
                    TokioIo::new(stream),
                    service_fn(move |_| {
                        let gate = Arc::clone(&gate);
                        async move {
                            let first = futures_util::stream::once(async {
                                Ok::<_, Infallible>(Frame::data(Bytes::from_static(
                                    b"{\"type\":\"ADDED\"}\n",
                                )))
                            });
                            let last = futures_util::stream::once(async move {
                                gate.notified().await;
                                Ok::<_, Infallible>(Frame::data(Bytes::from_static(
                                    b"{\"type\":\"MODIFIED\"}\n",
                                )))
                            });
                            Ok::<_, Infallible>(Response::new(StreamBody::new(
                                first.chain(last).boxed(),
                            )))
                        }
                    }),
                )
                .into_owned();
            tokio::spawn(async move {
                let _ = connection.await;
            });
        }
    });
    let (shutdown, handle, _server) = start(kubernetes_grants(
        &format!("http://127.0.0.1:{port}"),
        test_pki().ca_pem,
    ))
    .await;
    let first = tokio::time::timeout(Duration::from_secs(2), async {
        let mut response = client()
            .get(
                format!(
                    "http://127.0.0.1:{}/api/v1/pods?watch=true",
                    ports::KUBERNETES
                )
                .parse::<http::Uri>()
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let first = response
            .body_mut()
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        (response, first)
    })
    .await;
    release.notify_one();
    let (response, first) = first.expect("watch buffered the first event until completion");
    assert_eq!(first, "{\"type\":\"ADDED\"}\n");
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "{\"type\":\"MODIFIED\"}\n"
    );
    shutdown.cancel();
    handle.join().unwrap();
    upstream.abort();
}

#[tokio::test]
async fn kubernetes_rejects_an_api_server_not_signed_by_grant_ca() {
    let pki = test_pki();
    let (port, seen) = spawn_tls_upstream(&pki);
    let (shutdown, handle, _server) = start(kubernetes_grants(
        &format!("https://127.0.0.1:{port}"),
        test_pki().ca_pem,
    ))
    .await;
    let response = client()
        .get(
            format!("http://127.0.0.1:{}/api/v1/pods", ports::KUBERNETES)
                .parse::<http::Uri>()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let _ = response.into_body().collect().await.unwrap();
    assert!(seen.lock().unwrap().is_empty());
    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn model_proxy_fails_over_on_429_and_never_fails_over_on_budget_exhausted() {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    let seen_models: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = Arc::clone(&seen_models);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_port = listener.local_addr().unwrap().port();
    let upstream = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let seen_req = Arc::clone(&seen_clone);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                    .serve_connection(
                        io,
                        service_fn(move |req: Request<hyper::body::Incoming>| {
                            let seen_req = Arc::clone(&seen_req);
                            async move {
                                let bytes = req.into_body().collect().await.unwrap().to_bytes();
                                let doc: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                                let model = doc["model"].as_str().unwrap_or("").to_owned();
                                seen_req.lock().unwrap().push(model.clone());
                                let resp = match model.as_str() {
                                    "moira/frontier" => Response::builder()
                                        .status(StatusCode::TOO_MANY_REQUESTS)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(
                                            r#"{"error":{"message":"rate limit exceeded"}}"#,
                                        )))
                                        .unwrap(),
                                    "moira/budget-hit" => Response::builder()
                                        .status(StatusCode::BAD_REQUEST)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(
                                            r#"{"error":{"message":"Budget has been exceeded! Max budget: 5.0"}}"#,
                                        )))
                                        .unwrap(),
                                    _ => Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(format!(
                                            r#"{{"model":"{model}","ok":true}}"#
                                        ))))
                                        .unwrap(),
                                };
                                Ok::<_, Infallible>(resp)
                            }
                        }),
                    )
                    .await;
            });
        }
    });

    let mut fallbacks = BTreeMap::new();
    fallbacks.insert(
        "moira/frontier".to_owned(),
        vec!["moira/strong".to_owned(), "moira/balanced".to_owned()],
    );
    fallbacks.insert(
        "moira/budget-hit".to_owned(),
        vec!["moira/strong".to_owned()],
    );
    let grants = GrantsFile::new(
        daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        vec![IssuedGrant::Model {
            name: "primary".into(),
            upstream: format!("http://127.0.0.1:{upstream_port}").parse().unwrap(),
            token: SecretString::new(GRANT_TOKEN),
            fallbacks,
            gateway: false,
            models: Vec::new(),
        }],
    );
    let (shutdown, handle, _server) = start(grants).await;

    // 1. Primary 429s -> proxy transparently fails over to moira/strong and returns 200.
    let req1 = Request::builder()
        .method("POST")
        .uri(format!(
            "http://127.0.0.1:{}/v1/chat/completions",
            ports::MODEL
        ))
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(
            r#"{"model":"moira/frontier","messages":[]}"#,
        )))
        .unwrap();
    let resp1 = client().request(req1).await.unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    let body1 = resp1.into_body().collect().await.unwrap().to_bytes();
    assert!(String::from_utf8_lossy(&body1).contains("moira/strong"));

    // 2. Second request jumps straight to moira/strong because moira/frontier is benched.
    let req2 = Request::builder()
        .method("POST")
        .uri(format!(
            "http://127.0.0.1:{}/v1/chat/completions",
            ports::MODEL
        ))
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(
            r#"{"model":"moira/frontier","messages":[]}"#,
        )))
        .unwrap();
    let resp2 = client().request(req2).await.unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);

    // 3. BudgetExceededError never fails over to another model.
    let req3 = Request::builder()
        .method("POST")
        .uri(format!(
            "http://127.0.0.1:{}/v1/chat/completions",
            ports::MODEL
        ))
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(
            r#"{"model":"moira/budget-hit","messages":[]}"#,
        )))
        .unwrap();
    let resp3 = client().request(req3).await.unwrap();
    assert_eq!(resp3.status(), StatusCode::BAD_REQUEST);

    assert_eq!(
        *seen_models.lock().unwrap(),
        vec![
            "moira/frontier",
            "moira/strong",
            "moira/strong",
            "moira/budget-hit"
        ]
    );

    shutdown.cancel();
    handle.join().unwrap();
    upstream.abort();
}

#[tokio::test]
async fn gateway_turn_removal_denies_model_requests_and_restore_recovers() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _server = SERVER.lock().await;
    for gateway in [true, false] {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_for_server = Arc::clone(&hits);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let upstream = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let hits = Arc::clone(&hits_for_server);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let _ = Builder::new(TokioExecutor::new())
                        .serve_connection(
                            io,
                            service_fn(move |req: Request<hyper::body::Incoming>| {
                                let hits = Arc::clone(&hits);
                                async move {
                                    let _ = req.into_body().collect().await;
                                    hits.fetch_add(1, Ordering::SeqCst);
                                    let body = r#"{"choices":[{"message":{"content":"ok"}}]}"#;
                                    Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header("content-type", "application/json")
                                            .body(Full::new(Bytes::from_static(body.as_bytes())))
                                            .unwrap(),
                                    )
                                }
                            }),
                        )
                        .await;
                });
            }
        });

        let workload = daimyo_types::workload::Workload::Session(
            "01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
        );
        let upstream_url = if gateway {
            format!("http://127.0.0.1:{port}/v1")
        } else {
            format!("http://127.0.0.1:{port}")
        };
        let models = if gateway {
            vec!["tier/strong".to_owned()]
        } else {
            Vec::new()
        };
        let full_grants = GrantsFile::new(
            workload.clone(),
            vec![IssuedGrant::Model {
                name: "primary".into(),
                upstream: upstream_url.parse().unwrap(),
                token: SecretString::new(GRANT_TOKEN),
                fallbacks: Default::default(),
                gateway,
                models,
            }],
        );
        let narrowed_grants = GrantsFile::new(workload, Vec::new());

        let grants_path = std::env::temp_dir().join(format!(
            "daimyo-sidecar-live-model-{gateway}-{}.json",
            ulid::Ulid::generate()
        ));
        std::fs::write(&grants_path, serde_json::to_vec(&full_grants).unwrap()).unwrap();
        let config =
            SidecarConfig::from_grants_at(grants_path.clone(), full_grants.clone()).unwrap();
        let (shutdown, handle) = start_config(config).await;

        let send_model = || {
            let req = Request::builder()
                .method(http::Method::POST)
                .uri(format!(
                    "http://127.0.0.1:{}/v1/chat/completions",
                    ports::MODEL
                ))
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from_static(
                    br#"{"model":"tier/strong","stream":false,"messages":[]}"#,
                )))
                .unwrap();
            client().request(req)
        };

        // 1. Startup full-scope turn succeeds.
        let r1 = send_model().await.unwrap();
        assert_eq!(r1.status(), StatusCode::OK, "gateway={gateway}");
        assert_eq!(hits.load(Ordering::SeqCst), 1, "gateway={gateway}");

        // 2. Narrowed turn removes the model grant (revoked stays false).
        std::fs::write(&grants_path, serde_json::to_vec(&narrowed_grants).unwrap()).unwrap();
        let r2 = send_model().await.unwrap();
        if gateway {
            assert_eq!(r2.status(), StatusCode::FORBIDDEN);
            assert_eq!(
                hits.load(Ordering::SeqCst),
                1,
                "removed gateway grant must send zero upstream requests"
            );
        } else {
            assert_eq!(r2.status(), StatusCode::OK);
            assert_eq!(
                hits.load(Ordering::SeqCst),
                2,
                "unflagged grant keeps previous reload behavior"
            );
        }

        // 3. Subsequent full-scope turn restores access.
        std::fs::write(&grants_path, serde_json::to_vec(&full_grants).unwrap()).unwrap();
        let r3 = send_model().await.unwrap();
        assert_eq!(r3.status(), StatusCode::OK, "gateway={gateway}");
        let expected_hits = if gateway { 2 } else { 3 };
        assert_eq!(
            hits.load(Ordering::SeqCst),
            expected_hits,
            "gateway={gateway}"
        );

        shutdown.cancel();
        handle.join().unwrap();
        upstream.abort();
        let _ = std::fs::remove_file(&grants_path);
    }
}
