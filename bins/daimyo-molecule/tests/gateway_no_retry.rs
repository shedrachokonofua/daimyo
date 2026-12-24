//! Gateway-mode model grants send one upstream request and treat a complete
//! `[DONE]` frame as the sole successful end of an SSE stream.
//!
//! The test upstream is a raw TCP HTTP/1.1 server so every chunk boundary and
//! flush is controlled explicitly.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use daimyo_molecule::metrics::RunnerMetrics;
use daimyo_molecule::model::{
    ModelCallIds, ModelCooldowns, ProviderConfig, ResilientOpenAiProvider, RetryTiming,
    ServedModelTracker, build_gateway_model_client, build_model_client,
};
use daimyo_molecule::model_limits::ModelLimitsCache;
use molecule_host::hooks::{ChatRequest, Message, ModelProvider, Role, ToolChoice};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const CONTRACT: &[u8] = b"data: {\"error\":{\"type\":\"upstream_error\",\"code\":\"stream_interrupted\",\"message\":\"upstream stream interrupted\",\"inference_id\":\"inf_fixture_01\"}}\n\n";
const FIXTURE: &[u8] = include_bytes!("fixtures/stream_interrupted.sse");
const DELTA: &[u8] =
    b"data: {\"choices\":[{\"delta\":{\"content\":\"partial\"},\"finish_reason\":null}]}\n\n";
const OK: &[u8] = b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n";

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
}

async fn read_request(stream: &mut tokio::net::TcpStream) {
    let mut bytes = Vec::new();
    let mut buf = [0u8; 8192];
    let header_end = loop {
        let read = stream.read(&mut buf).await.unwrap();
        if read == 0 {
            return;
        }
        bytes.extend_from_slice(&buf[..read]);
        if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            break end + 4;
        }
    };
    let headers = String::from_utf8_lossy(&bytes[..header_end]);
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
}

async fn spawn_upstream<F>(respond: F) -> (String, Arc<AtomicUsize>, JoinHandle<()>)
where
    F: Fn(usize) -> Reply + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let requests = Arc::new(AtomicUsize::new(0));
    let counted = requests.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let attempt = counted.fetch_add(1, Ordering::SeqCst) + 1;
            read_request(&mut socket).await;
            match respond(attempt) {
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
    (base, requests, task)
}

fn provider(base: &str, gateway: bool, cooldowns: Arc<ModelCooldowns>) -> ResilientOpenAiProvider {
    ResilientOpenAiProvider::new(ProviderConfig {
        client: if gateway {
            build_gateway_model_client().unwrap()
        } else {
            build_model_client().unwrap()
        },
        upstream_base: base.to_owned(),
        primary_model: "tier/strong".to_owned(),
        api_key: "tok-test".to_owned(),
        org: "personal".to_owned(),
        temperature: None,
        // Deliberately non-empty: a gateway provider must ignore this chain.
        fallbacks: [("tier/strong".to_owned(), vec!["tier/balanced".to_owned()])].into(),
        gateway,
        cooldowns,
        model_limits: Arc::new(ModelLimitsCache::new()),
        primary_context_window: 200_000,
        default_context_window: 200_000,
        deadline: std::time::Instant::now() + Duration::from_secs(20),
        metrics: Arc::new(RunnerMetrics::new()),
        served: ServedModelTracker::new(),
        call_ids: ModelCallIds::new(),
        timing: RetryTiming {
            concurrency_base: Duration::from_millis(1),
            concurrency_max_sleep: Duration::from_millis(2),
            concurrency_max_total: Duration::from_millis(10),
            server_retry_base: Duration::from_millis(1),
        },
    })
}

fn request() -> ChatRequest {
    ChatRequest {
        messages: vec![Message {
            role: Role::User,
            content: "hello".to_owned(),
            blocks: Vec::new(),
            reasoning: None,
            reasoning_blocks_json: None,
            tool_calls: Vec::new(),
            tool_call_id: None,
            is_error: false,
        }],
        tools: Vec::new(),
        max_tokens: None,
        tool_choice: ToolChoice::Auto,
        reasoning_effort: None,
        cache_key: None,
    }
}

async fn run_turn(
    base: &str,
    gateway: bool,
    cooldowns: Arc<ModelCooldowns>,
) -> Result<String, String> {
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        let mut stream = provider(base, gateway, cooldowns)
            .complete(request())
            .await?;
        while stream.next_delta().await?.is_some() {}
        stream.finish().await
    })
    .await
    .expect("turn timed out");
    result
        .map(|completion| completion.message.content)
        .map_err(|error| error.to_string())
}

async fn one_stream(chunks: Vec<Vec<u8>>) -> (Result<String, String>, usize) {
    let chunks = Arc::new(chunks);
    let (base, requests, server) = spawn_upstream(move |_| Reply::Stream((*chunks).clone())).await;
    let result = run_turn(&base, true, Arc::new(ModelCooldowns::new())).await;
    let count = requests.load(Ordering::SeqCst);
    server.abort();
    (result, count)
}

#[tokio::test]
async fn stream_interrupted_fails_once_under_every_chunking() {
    let whole = [DELTA, FIXTURE].concat();
    for split in 0..=whole.len() {
        let (result, count) =
            one_stream(vec![whole[..split].to_vec(), whole[split..].to_vec()]).await;
        let error = result.expect_err(&format!("split {split} must fail"));
        assert!(
            error.contains("stream_interrupted"),
            "split {split}: {error}"
        );
        assert_eq!(count, 1, "split {split} caused another generation");
    }
    let (result, count) = one_stream(vec![whole]).await;
    assert!(result.unwrap_err().contains("stream_interrupted"));
    assert_eq!(count, 1);
    let (result, count) = one_stream(
        [DELTA, FIXTURE]
            .concat()
            .into_iter()
            .map(|byte| vec![byte])
            .collect(),
    )
    .await;
    assert!(result.unwrap_err().contains("stream_interrupted"));
    assert_eq!(count, 1, "one-byte reads caused another generation");
}

#[tokio::test]
async fn initial_error_frame_fails_once_without_retry() {
    let (result, count) = one_stream(vec![FIXTURE.to_vec()]).await;
    assert!(result.unwrap_err().contains("stream_interrupted"));
    assert_eq!(count, 1);
}

#[tokio::test]
async fn complete_gateway_stream_still_succeeds_once() {
    let (result, count) = one_stream(vec![OK.to_vec()]).await;
    assert_eq!(result.unwrap(), "ok");
    assert_eq!(count, 1);
}

#[tokio::test]
async fn bare_close_and_incomplete_final_frame_fail_once() {
    for chunks in [
        vec![DELTA.to_vec()],
        vec![DELTA.to_vec(), FIXTURE[..FIXTURE.len() - 1].to_vec()],
        vec![DELTA.to_vec(), FIXTURE[..FIXTURE.len() - 2].to_vec()],
        vec![DELTA.to_vec(), FIXTURE[..80].to_vec()],
    ] {
        let (result, count) = one_stream(chunks).await;
        assert!(result.is_err(), "truncated stream was completed");
        assert_eq!(count, 1, "truncated stream caused another generation");
    }
}

#[tokio::test]
async fn server_transport_and_content_filter_fail_without_retry() {
    for status in [500, 502, 503, 529] {
        let (base, requests, server) = spawn_upstream(move |_| {
            Reply::Status(
                status,
                "{\"error\":{\"type\":\"upstream_unavailable\"}}".into(),
                None,
            )
        })
        .await;
        let error = run_turn(&base, true, Arc::new(ModelCooldowns::new()))
            .await
            .unwrap_err();
        assert!(error.contains(&status.to_string()), "{error}");
        assert_eq!(requests.load(Ordering::SeqCst), 1, "status {status}");
        server.abort();
    }

    let (base, requests, server) = spawn_upstream(|_| Reply::CloseWithoutResponse).await;
    assert!(
        run_turn(&base, true, Arc::new(ModelCooldowns::new()))
            .await
            .is_err()
    );
    assert_eq!(requests.load(Ordering::SeqCst), 1, "transport retry");
    server.abort();

    let content_filter = b"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"content_filter\"}]}\n\ndata: [DONE]\n\n".to_vec();
    let (result, count) = one_stream(vec![content_filter]).await;
    assert!(result.unwrap_err().contains("content_filter"));
    assert_eq!(count, 1, "content_filter was retried");
}

#[tokio::test]
async fn typed_errors_keep_status_body_and_retry_after_without_replay() {
    let cases = [
        (429, "quota", Some("17")),
        (429, "capacity", Some("3")),
        (402, "allowance/expired", None),
        (402, "allowance/claim_conflict", None),
        (402, "budget/no_funding", None),
        (402, "budget/budget_conflict", None),
        (409, "in_progress", None),
        (422, "idempotency_mismatch", None),
        (502, "outcome_unknown", None),
        (403, "authz", None),
    ];
    for (status, code, retry_after) in cases {
        let body = format!(
            "{{\"error\":{{\"type\":\"upstream_error\",\"code\":\"{code}\",\"message\":\"gateway says {code}\",\"inference_id\":\"inf_test\"}}}}"
        );
        let reply_body = body.clone();
        let reply_header = retry_after.map(str::to_owned);
        let (base, requests, server) = spawn_upstream(move |_| {
            Reply::Status(status, reply_body.clone(), reply_header.clone())
        })
        .await;
        let cooldowns = Arc::new(ModelCooldowns::new());
        let error = run_turn(&base, true, cooldowns).await.unwrap_err();
        assert!(error.contains(&status.to_string()), "{code}: {error}");
        assert!(error.contains(&body), "{code}: body changed: {error}");
        if let Some(value) = retry_after {
            assert!(error.contains(&format!("Retry-After: {value}")), "{error}");
        }
        assert_eq!(requests.load(Ordering::SeqCst), 1, "{code} was replayed");
        server.abort();
    }
}

#[tokio::test]
async fn unflagged_control_keeps_the_same_model_retry() {
    let (base, requests, server) = spawn_upstream(|attempt| {
        if attempt == 1 {
            Reply::Status(503, "overloaded".into(), None)
        } else {
            Reply::Stream(vec![OK.to_vec()])
        }
    })
    .await;
    let result = run_turn(&base, false, Arc::new(ModelCooldowns::new())).await;
    assert_eq!(result.unwrap(), "ok");
    assert_eq!(requests.load(Ordering::SeqCst), 2, "legacy retry changed");
    server.abort();
}

#[tokio::test]
async fn gateway_does_not_follow_307_or_308_redirects() {
    for status in [307u16, 308u16] {
        let target_requests = Arc::new(AtomicUsize::new(0));
        let target_seen = target_requests.clone();
        let target_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_url = format!(
            "http://{}/v1/chat/completions",
            target_listener.local_addr().unwrap()
        );
        let target_server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = target_listener.accept().await else {
                    break;
                };
                target_seen.fetch_add(1, Ordering::SeqCst);
                read_request(&mut socket).await;
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                let _ = socket.write_all(OK).await;
                let _ = socket.flush().await;
            }
        });

        let origin_requests = Arc::new(AtomicUsize::new(0));
        let origin_seen = origin_requests.clone();
        let location = target_url.clone();
        let origin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin_base = format!("http://{}/v1", origin_listener.local_addr().unwrap());
        let origin_server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = origin_listener.accept().await else {
                    break;
                };
                origin_seen.fetch_add(1, Ordering::SeqCst);
                read_request(&mut socket).await;
                let response = format!(
                    "HTTP/1.1 {status} Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.flush().await;
            }
        });

        let error = run_turn(&origin_base, true, Arc::new(ModelCooldowns::new()))
            .await
            .unwrap_err();
        assert!(error.contains(&status.to_string()), "{status}: {error}");
        assert_eq!(origin_requests.load(Ordering::SeqCst), 1);
        assert_eq!(target_requests.load(Ordering::SeqCst), 0);

        origin_server.abort();
        target_server.abort();
    }
}

#[tokio::test]
async fn gateway_turn_keeps_token_out_of_output_and_errors() {
    const GATEWAY_TOKEN: &str = "gw-molecule-secret-token-4d8a";
    let expected_auth = format!("bearer {GATEWAY_TOKEN}");
    let saw_auth = Arc::new(AtomicUsize::new(0));
    let replies = [
        Reply::Stream(vec![OK.to_vec()]),
        Reply::Status(429, "rate limited".into(), Some("5".into())),
        Reply::Status(503, "upstream down".into(), None),
        Reply::Stream(vec![DELTA.to_vec(), FIXTURE.to_vec()]),
    ];
    for (idx, reply) in replies.into_iter().enumerate() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let auth_check = expected_auth.clone();
        let auth_hits = saw_auth.clone();
        let server = tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let mut bytes = Vec::new();
            let mut buf = [0u8; 8192];
            let header_end = loop {
                let read = socket.read(&mut buf).await.unwrap();
                if read == 0 {
                    return;
                }
                bytes.extend_from_slice(&buf[..read]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    break end + 4;
                }
            };
            let headers = String::from_utf8_lossy(&bytes[..header_end]).to_ascii_lowercase();
            let length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    (name == "content-length").then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            while bytes.len() < header_end + length {
                let read = socket.read(&mut buf).await.unwrap();
                if read == 0 {
                    break;
                }
                bytes.extend_from_slice(&buf[..read]);
            }
            let expected_header = format!("authorization: {auth_check}");
            if headers.lines().any(|line| line.trim() == expected_header) {
                auth_hits.fetch_add(1, Ordering::SeqCst);
            }
            match reply {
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
                Reply::Stream(chunks) => {
                    socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                    for chunk in chunks {
                        socket
                            .write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
                            .await
                            .unwrap();
                        socket.write_all(&chunk).await.unwrap();
                        socket.write_all(b"\r\n").await.unwrap();
                        socket.flush().await.unwrap();
                    }
                    socket.write_all(b"0\r\n\r\n").await.unwrap();
                    socket.flush().await.unwrap();
                }
            }
        });

        let provider = ResilientOpenAiProvider::new(ProviderConfig {
            client: build_gateway_model_client().unwrap(),
            upstream_base: base,
            primary_model: "tier/strong".to_owned(),
            api_key: GATEWAY_TOKEN.to_owned(),
            org: "personal".to_owned(),
            temperature: None,
            fallbacks: Default::default(),
            gateway: true,
            cooldowns: Arc::new(ModelCooldowns::new()),
            model_limits: Arc::new(ModelLimitsCache::new()),
            primary_context_window: 200_000,
            default_context_window: 200_000,
            deadline: std::time::Instant::now() + Duration::from_secs(20),
            metrics: Arc::new(RunnerMetrics::new()),
            served: ServedModelTracker::new(),
            call_ids: ModelCallIds::new(),
            timing: RetryTiming {
                concurrency_base: Duration::from_millis(1),
                concurrency_max_sleep: Duration::from_millis(2),
                concurrency_max_total: Duration::from_millis(10),
                server_retry_base: Duration::from_millis(1),
            },
        });
        let outcome = tokio::time::timeout(Duration::from_secs(10), async {
            let mut stream = provider.complete(request()).await?;
            while stream.next_delta().await?.is_some() {}
            stream.finish().await
        })
        .await
        .expect("turn timed out");
        let text = match outcome {
            Ok(completion) => {
                assert_eq!(idx, 0, "only the first reply should succeed");
                completion.message.content
            }
            Err(error) => {
                assert_ne!(idx, 0, "first reply should succeed: {error}");
                error.to_string()
            }
        };
        assert!(
            !text.contains(GATEWAY_TOKEN),
            "case {idx}: gateway token leaked into output/error: {text}"
        );
        assert!(
            !text.to_ascii_lowercase().contains("bearer "),
            "case {idx}: bearer header leaked into output/error: {text}"
        );
        server.abort();
    }
    assert_eq!(
        saw_auth.load(Ordering::SeqCst),
        4,
        "upstream must receive the gateway token on every request"
    );
}
