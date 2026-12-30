//! Gateway-mode model proxy checks through the real loopback listener.
//!
//! One gateway-flagged sidecar serves the chunking matrix. The raw upstream
//! controls every HTTP chunk and flush. An unflagged sidecar serves as the
//! legacy failover control. Tests run serially so contract ports 15000/15001
//! never race.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use daimyo_sidecar::config::SidecarConfig;
use daimyo_sidecar::server;
use daimyo_types::contract::ports;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::workload::Workload;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const CONTRACT: &[u8] = b"data: {\"error\":{\"type\":\"upstream_error\",\"code\":\"stream_interrupted\",\"message\":\"upstream stream interrupted\",\"inference_id\":\"inf_fixture_01\"}}\n\n";
const FIXTURE: &[u8] = include_bytes!("fixtures/stream_interrupted.sse");
const DELTA: &[u8] =
    b"data: {\"choices\":[{\"delta\":{\"content\":\"partial\"},\"finish_reason\":null}]}\n\n";
const OK: &[u8] = b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";

#[test]
fn fixture_is_the_shared_contract_byte_for_byte() {
    assert_eq!(FIXTURE, CONTRACT);
    assert!(FIXTURE.ends_with(b"\n\n"));
    assert!(!FIXTURE.starts_with(&[0xef, 0xbb, 0xbf]));
    assert!(!FIXTURE.windows(2).any(|pair| pair == b"\r\n"));
}

#[derive(Clone)]
enum Reply {
    Stream(Vec<Vec<u8>>),
    Status(u16, String, Option<String>),
    CloseWithoutResponse,
    /// Legacy control: primary fails, the rewritten fallback alias succeeds.
    LegacyFailover,
}

async fn read_request(stream: &mut tokio::net::TcpStream) -> (String, String) {
    let mut bytes = Vec::new();
    let mut buf = [0u8; 8192];
    let header_end = loop {
        let read = stream.read(&mut buf).await.unwrap();
        if read == 0 {
            return (String::new(), String::new());
        }
        bytes.extend_from_slice(&buf[..read]);
        if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            break end + 4;
        }
    };
    let headers = String::from_utf8_lossy(&bytes[..header_end]);
    let target = headers
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or_default()
        .to_owned();
    let length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
    while bytes.len() < header_end + length {
        let read = stream.read(&mut buf).await.unwrap();
        if read == 0 {
            break;
        }
        bytes.extend_from_slice(&buf[..read]);
    }
    (
        target,
        String::from_utf8_lossy(&bytes[header_end..]).into_owned(),
    )
}

struct Upstream {
    requests: Arc<AtomicUsize>,
    reply: Arc<Mutex<Reply>>,
    bodies: Arc<Mutex<Vec<String>>>,
    targets: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

async fn spawn_upstream() -> (String, Arc<Upstream>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let upstream = Arc::new(Upstream {
        requests: Arc::new(AtomicUsize::new(0)),
        reply: Arc::new(Mutex::new(Reply::Status(500, "unset".into(), None))),
        bodies: Arc::new(Mutex::new(Vec::new())),
        targets: Arc::new(Mutex::new(Vec::new())),
        task: tokio::spawn(async {}),
    });
    let requests = upstream.requests.clone();
    let reply = upstream.reply.clone();
    let bodies = upstream.bodies.clone();
    let targets = upstream.targets.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            requests.fetch_add(1, Ordering::SeqCst);
            let (target, body) = read_request(&mut socket).await;
            targets.lock().unwrap().push(target);
            bodies.lock().unwrap().push(body.clone());
            let selected = reply.lock().unwrap().clone();
            let selected = match selected {
                Reply::LegacyFailover if body.contains("tier/balanced") => {
                    Reply::Stream(vec![OK.to_vec()])
                }
                Reply::LegacyFailover => Reply::Status(503, "primary down".into(), None),
                other => other,
            };
            match selected {
                Reply::CloseWithoutResponse => drop(socket),
                Reply::Status(status, body, retry_after) => {
                    let retry_after = retry_after
                        .map(|value| format!("Retry-After: {value}\r\n"))
                        .unwrap_or_default();
                    let response = format!(
                        "HTTP/1.1 {status} Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{retry_after}Connection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.flush().await;
                }
                Reply::LegacyFailover => unreachable!(),
                Reply::Stream(chunks) => {
                    socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                    for chunk in chunks {
                        if chunk.is_empty() {
                            continue;
                        }
                        socket
                            .write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
                            .await
                            .unwrap();
                        socket.write_all(&chunk).await.unwrap();
                        socket.write_all(b"\r\n").await.unwrap();
                        socket.flush().await.unwrap();
                        tokio::task::yield_now().await;
                    }
                    socket.write_all(b"0\r\n\r\n").await.unwrap();
                    socket.flush().await.unwrap();
                }
            }
        }
    });
    let mut upstream = Arc::try_unwrap(upstream).ok().unwrap();
    upstream.task = task;
    (base, Arc::new(upstream))
}

fn grants(upstream: &str, gateway: bool) -> GrantsFile {
    GrantsFile::new(
        Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
        vec![IssuedGrant::Model {
            name: "models".into(),
            upstream: upstream.parse().unwrap(),
            token: SecretString::new("tok-sidecar-test"),
            fallbacks: [("tier/strong".to_owned(), vec!["tier/balanced".to_owned()])].into(),
            gateway,
            models: vec!["tier/strong".into()],
        }],
    )
}

async fn start_sidecar(
    upstream: &str,
    gateway: bool,
) -> (CancellationToken, std::thread::JoinHandle<()>) {
    daimyo_sidecar::install_crypto_provider();
    let config = SidecarConfig::fixed(grants(upstream, gateway)).unwrap();
    let shutdown = CancellationToken::new();
    let server_shutdown = shutdown.clone();
    let task = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&runtime, async move {
            server::serve(config, server_shutdown).await.unwrap();
        });
    });
    let client = reqwest::Client::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(response) = client
                .get(format!("http://127.0.0.1:{}/readyz", ports::READINESS))
                .send()
                .await
                && response.status() == 200
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("sidecar readiness");
    (shutdown, task)
}

async fn model_request() -> reqwest::Response {
    reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{}/chat/completions",
            ports::MODEL
        ))
        .json(&serde_json::json!({"model":"tier/strong","stream":true,"messages":[]}))
        .send()
        .await
        .unwrap()
}

async fn expect_failed_stream(response: reqwest::Response) -> Vec<u8> {
    use futures_util::StreamExt;
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    let outcome = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(frame) = stream.next().await {
            match frame {
                Ok(frame) => bytes.extend_from_slice(&frame),
                Err(error) => return Err(error),
            }
        }
        Ok(())
    })
    .await
    .expect("stream read timed out");
    assert!(
        outcome.is_err(),
        "interrupted gateway stream reached a clean end"
    );
    bytes
}

static SERVER_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn gateway_errors_and_every_stream_chunking_make_one_request() {
    let _serial = SERVER_TEST_LOCK.lock().await;
    let (base, upstream) = spawn_upstream().await;
    let (shutdown, sidecar) = start_sidecar(&base, true).await;

    for (status, code, retry_after) in [
        (500, "upstream_unavailable", None),
        (503, "upstream_unavailable", None),
        (529, "capacity", Some("4")),
        (429, "quota", Some("17")),
        (429, "capacity", Some("3")),
        (402, "allowance/expired", None),
        (402, "budget/no_funding", None),
        (402, "budget/budget_conflict", None),
        (403, "authz", None),
        (409, "in_progress", None),
        (422, "idempotency_mismatch", None),
        (502, "outcome_unknown", None),
    ] {
        let body = format!(
            "{{\"error\":{{\"type\":\"upstream_error\",\"code\":\"{code}\",\"message\":\"gateway says {code}\",\"inference_id\":\"inf_test\"}}}}"
        );
        *upstream.reply.lock().unwrap() =
            Reply::Status(status, body.clone(), retry_after.map(str::to_owned));
        let before = upstream.requests.load(Ordering::SeqCst);
        let response = model_request().await;
        assert_eq!(response.status().as_u16(), status, "{code}");
        assert_eq!(
            response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            retry_after,
            "{code} Retry-After"
        );
        assert_eq!(
            response.bytes().await.unwrap().as_ref(),
            body.as_bytes(),
            "{code} body"
        );
        assert_eq!(
            upstream.requests.load(Ordering::SeqCst),
            before + 1,
            "{code} replayed"
        );
    }

    *upstream.reply.lock().unwrap() = Reply::Stream(vec![OK.to_vec()]);
    let before = upstream.requests.load(Ordering::SeqCst);
    let response = model_request().await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.bytes().await.unwrap().as_ref(), OK);
    assert_eq!(upstream.requests.load(Ordering::SeqCst), before + 1);

    *upstream.reply.lock().unwrap() = Reply::CloseWithoutResponse;
    let before = upstream.requests.load(Ordering::SeqCst);
    let response = model_request().await;
    assert_eq!(
        response.status(),
        502,
        "transport error must not be replayed"
    );
    assert_eq!(response.bytes().await.unwrap().as_ref(), b"bad gateway");
    assert_eq!(upstream.requests.load(Ordering::SeqCst), before + 1);

    let whole = [DELTA, FIXTURE].concat();
    let mut chunkings: Vec<Vec<Vec<u8>>> = (0..=whole.len())
        .map(|split| vec![whole[..split].to_vec(), whole[split..].to_vec()])
        .collect();
    chunkings.push(vec![whole.clone()]);
    chunkings.push(whole.iter().map(|byte| vec![*byte]).collect());
    chunkings.push(vec![DELTA.to_vec()]);
    chunkings.push(vec![DELTA.to_vec(), FIXTURE[..FIXTURE.len() - 1].to_vec()]);
    chunkings.push(vec![DELTA.to_vec(), FIXTURE[..FIXTURE.len() - 2].to_vec()]);
    chunkings.push(vec![DELTA.to_vec(), FIXTURE[..80].to_vec()]);

    for (index, chunks) in chunkings.into_iter().enumerate() {
        *upstream.reply.lock().unwrap() = Reply::Stream(chunks);
        let before = upstream.requests.load(Ordering::SeqCst);
        let response = model_request().await;
        assert_eq!(response.status(), 200);
        let received = expect_failed_stream(response).await;
        let complete_fixture = index <= whole.len() + 2;
        assert!(
            !complete_fixture || received.windows(FIXTURE.len()).any(|w| w == FIXTURE),
            "case {index}: gateway bytes were not forwarded"
        );
        assert_eq!(
            upstream.requests.load(Ordering::SeqCst),
            before + 1,
            "case {index} retried"
        );
    }

    shutdown.cancel();
    tokio::task::spawn_blocking(move || sidecar.join().unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn unflagged_control_still_fails_over() {
    let _serial = SERVER_TEST_LOCK.lock().await;
    let (base, upstream) = spawn_upstream().await;
    let (shutdown, sidecar) = start_sidecar(&base, false).await;
    *upstream.reply.lock().unwrap() = Reply::LegacyFailover;
    let response = model_request().await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.bytes().await.unwrap().as_ref(), OK);
    assert_eq!(upstream.requests.load(Ordering::SeqCst), 2);
    let bodies = upstream.bodies.lock().unwrap().clone();
    assert!(bodies[0].contains("tier/strong"));
    assert!(bodies[1].contains("tier/balanced"));
    shutdown.cancel();
    tokio::task::spawn_blocking(move || sidecar.join().unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn gateway_enforces_effective_model_allowlist() {
    let _serial = SERVER_TEST_LOCK.lock().await;
    let (base, upstream) = spawn_upstream().await;
    let (shutdown, sidecar) = start_sidecar(&base, true).await;
    *upstream.reply.lock().unwrap() = Reply::Stream(vec![OK.to_vec()]);
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{}/v1/chat/completions", ports::MODEL);

    let denied = client
        .post(&url)
        .json(&serde_json::json!({"model": "tier/ungranted", "stream": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 403);
    assert_eq!(upstream.requests.load(Ordering::SeqCst), 0);

    let missing_model = client
        .post(&url)
        .json(&serde_json::json!({"stream": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_model.status(), 403);
    assert_eq!(upstream.requests.load(Ordering::SeqCst), 0);

    let allowed = model_request().await;
    assert_eq!(allowed.status(), 200);
    assert_eq!(allowed.bytes().await.unwrap().as_ref(), OK);
    assert_eq!(upstream.requests.load(Ordering::SeqCst), 1);

    shutdown.cancel();
    tokio::task::spawn_blocking(move || sidecar.join().unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn gateway_normalizes_v1_prefix_for_chat_and_models_paths() {
    let _serial = SERVER_TEST_LOCK.lock().await;
    let (base, upstream) = spawn_upstream().await;
    let (shutdown, sidecar) = start_sidecar(&base, true).await;
    *upstream.reply.lock().unwrap() = Reply::Stream(vec![OK.to_vec()]);
    let client = reqwest::Client::new();
    let port = ports::MODEL;

    for path in [
        "/v1/chat/completions",
        "/chat/completions",
        "/v1/chat/completions?stream=true",
    ] {
        let resp = client
            .post(format!("http://127.0.0.1:{port}{path}"))
            .json(&serde_json::json!({"model": "tier/strong", "stream": true}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "path {path}");
        let _ = resp.bytes().await.unwrap();
    }

    *upstream.reply.lock().unwrap() = Reply::Status(200, "{}".into(), None);
    for path in ["/v1/models?limit=5", "/v10/models"] {
        let resp = client
            .get(format!("http://127.0.0.1:{port}{path}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "path {path}");
        let _ = resp.bytes().await.unwrap();
    }

    let targets = upstream.targets.lock().unwrap().clone();
    assert_eq!(
        targets,
        vec![
            "/v1/chat/completions",
            "/v1/chat/completions",
            "/v1/chat/completions?stream=true",
            "/v1/models?limit=5",
            "/v1/v10/models",
        ]
    );

    shutdown.cancel();
    tokio::task::spawn_blocking(move || sidecar.join().unwrap())
        .await
        .unwrap();
}
