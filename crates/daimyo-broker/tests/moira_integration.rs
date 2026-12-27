//! End-to-end integration proof running real Daimyo code (`Broker::mint`,
//! `TaskTokenIssuer`, `LocalSigner`, and the compiled `daimyo-sidecar` proxy)
//! against real Moira (`4eb87ba6983007531acccf6b1f62e0a9b480a1f7`), real
//! PostgreSQL 17, and controlled raw-TCP fake providers.
//!
//! Invoked by `scripts/ci-moira-integration.sh` in the `moira-integration` CI
//! job with `--ignored --test-threads=1`. Hard-fails when any required
//! environment variable or external binary is absent.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use daimyo_broker::{
    Broker, BrokerConfig, LiteLlm, ModelGatewayConfig, SecretString, StaticSecrets,
};
use daimyo_identity::{
    AllowanceCap, AllowanceClaim, AllowanceUnit, LocalSigner, Signer, TaskClaims, TaskTokenIssuer,
};
use daimyo_store::Store;
use daimyo_types::contract::ports;
use daimyo_types::crd::{GrantSpec, ModelGrant};
use daimyo_types::grants::{GrantsFile, IssuedGrant};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId};
use daimyo_types::session::SessionState;
use daimyo_types::task::{TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use futures_util::StreamExt;
use parking_lot::Mutex;
use serde_json::{Value, json};
use sqlx::postgres::PgConnection;
use sqlx::{Connection, Row};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use url::Url;

const MODEL: &str = "claude/opus";
const UPSTREAM_MODEL: &str = "claude/claude-opus-5-6";
const AUDIENCE: &str = "moira";
const FUNDING_DOMAIN: &str = "daimyo";
const GRANT_NAME: &str = "models";
const INPUT_MICRO_USD_PER_M: u64 = 10_000_000;
const OUTPUT_MICRO_USD_PER_M: u64 = 10_000_000;

fn required_env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is required for moira-integration"))
}

struct ChildGuard {
    child: Child,
    label: &'static str,
}

impl ChildGuard {
    fn spawn(label: &'static str, cmd: &mut Command) -> Self {
        let child = cmd
            .spawn()
            .unwrap_or_else(|err| panic!("failed to spawn {label}: {err}"));
        Self { child, label }
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.stop();
        let _ = self.label;
    }
}

#[derive(Clone)]
enum ProviderReply {
    Json {
        text: String,
        prompt_tokens: u64,
        completion_tokens: u64,
    },
    StreamOk {
        text: String,
        prompt_tokens: u64,
        completion_tokens: u64,
    },
    Status {
        code: u16,
        body: String,
        retry_after: Option<String>,
    },
    StreamCutAfter {
        chunk: String,
    },
}

#[derive(Clone)]
struct FakeProvider {
    requests: Arc<AtomicUsize>,
    probe_requests: Arc<AtomicUsize>,
    replies: Arc<Mutex<VecDeque<ProviderReply>>>,
    default_reply: ProviderReply,
}

fn is_moira_probe(body: &[u8]) -> bool {
    let Ok(parsed) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    let Some(messages) = parsed.get("messages").and_then(Value::as_array) else {
        return false;
    };
    messages.len() == 1
        && messages[0].get("role").and_then(Value::as_str) == Some("user")
        && messages[0].get("content").and_then(Value::as_str) == Some("moira health probe")
        && parsed.get("max_tokens").and_then(Value::as_u64) == Some(16)
}

impl FakeProvider {
    fn new(default_reply: ProviderReply) -> Self {
        Self {
            requests: Arc::new(AtomicUsize::new(0)),
            probe_requests: Arc::new(AtomicUsize::new(0)),
            replies: Arc::new(Mutex::new(VecDeque::new())),
            default_reply,
        }
    }

    fn clear(&self) {
        self.replies.lock().clear();
    }

    fn push(&self, reply: ProviderReply) {
        self.replies.lock().push_back(reply);
    }

    fn count(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }

    fn probe_count(&self) -> usize {
        self.probe_requests.load(Ordering::SeqCst)
    }

    async fn spawn(self) -> (String, tokio::task::JoinHandle<()>) {
        const PROVIDER_PREFIX: &str = "/provider/v1";
        const EXPECTED_PATH: &str = "/provider/v1/chat/completions";
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake provider");
        let addr = listener.local_addr().expect("local addr");
        let base = format!("http://{addr}{PROVIDER_PREFIX}");
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let state = self.clone();
                tokio::spawn(async move {
                    let Some((head, body)) = read_http_request(&mut stream).await else {
                        return;
                    };
                    let mut request_line = head.lines().next().unwrap_or("").split_whitespace();
                    let method = request_line.next().unwrap_or("");
                    let target = request_line.next().unwrap_or("");
                    if method != "POST" || target != EXPECTED_PATH {
                        let err_body = json!({
                            "error": { "message": format!("unexpected request {method} {target}") }
                        })
                        .to_string();
                        write_provider_reply(
                            &mut stream,
                            ProviderReply::Status {
                                code: 404,
                                body: err_body,
                                retry_after: None,
                            },
                        )
                        .await;
                        return;
                    }
                    if is_moira_probe(&body) {
                        state.probe_requests.fetch_add(1, Ordering::SeqCst);
                        write_provider_reply(
                            &mut stream,
                            ProviderReply::Json {
                                text: "ok".to_owned(),
                                prompt_tokens: 4,
                                completion_tokens: 2,
                            },
                        )
                        .await;
                        return;
                    }
                    state.requests.fetch_add(1, Ordering::SeqCst);
                    let reply = state
                        .replies
                        .lock()
                        .pop_front()
                        .unwrap_or_else(|| state.default_reply.clone());
                    write_provider_reply(&mut stream, reply).await;
                });
            }
        });
        (base, handle)
    }
}

async fn read_http_request(stream: &mut TcpStream) -> Option<(String, Vec<u8>)> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let content_length = head
        .lines()
        .find_map(|line| {
            let (name, val) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| val.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    Some((head, body))
}

async fn write_chunk(stream: &mut TcpStream, data: &[u8]) {
    let header = format!("{:x}\r\n", data.len());
    let _ = stream.write_all(header.as_bytes()).await;
    let _ = stream.write_all(data).await;
    let _ = stream.write_all(b"\r\n").await;
    let _ = stream.flush().await;
}

async fn write_provider_reply(stream: &mut TcpStream, reply: ProviderReply) {
    match reply {
        ProviderReply::Json {
            text,
            prompt_tokens,
            completion_tokens,
        } => {
            let payload = json!({
                "id": "chatcmpl-test",
                "object": "chat.completion",
                "model": UPSTREAM_MODEL,
                "choices": [{
                    "index": 0,
                    "message": { "role": "assistant", "content": text },
                    "finish_reason": "stop"
                }],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens
                }
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                payload.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            let _ = stream.flush().await;
        }
        ProviderReply::StreamOk {
            text,
            prompt_tokens,
            completion_tokens,
        } => {
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
                .await;
            let c1 = format!(
                "data: {}\n\n",
                json!({
                    "id": "chatcmpl-stream",
                    "object": "chat.completion.chunk",
                    "model": UPSTREAM_MODEL,
                    "choices": [{ "index": 0, "delta": { "role": "assistant", "content": text }, "finish_reason": null }]
                })
            );
            let c2 = format!(
                "data: {}\n\n",
                json!({
                    "id": "chatcmpl-stream",
                    "object": "chat.completion.chunk",
                    "model": UPSTREAM_MODEL,
                    "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }],
                    "usage": {
                        "prompt_tokens": prompt_tokens,
                        "completion_tokens": completion_tokens,
                        "total_tokens": prompt_tokens + completion_tokens
                    }
                })
            );
            write_chunk(stream, c1.as_bytes()).await;
            write_chunk(stream, c2.as_bytes()).await;
            write_chunk(stream, b"data: [DONE]\n\n").await;
            let _ = stream.write_all(b"0\r\n\r\n").await;
            let _ = stream.flush().await;
        }
        ProviderReply::Status {
            code,
            body,
            retry_after,
        } => {
            let ra = retry_after
                .map(|v| format!("Retry-After: {v}\r\n"))
                .unwrap_or_default();
            let resp = format!(
                "HTTP/1.1 {code} Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{ra}Connection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            let _ = stream.flush().await;
        }
        ProviderReply::StreamCutAfter { chunk } => {
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
                .await;
            write_chunk(stream, chunk.as_bytes()).await;
            // Drop TCP connection immediately without finish_reason or [DONE].
            let _ = stream.shutdown().await;
        }
    }
}

async fn spawn_jwks_and_stub_server(
    org: &OrgName,
    jwks: Value,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind jwks server");
    let port = listener.local_addr().expect("jwks addr").port();
    let jwks_path = format!("/orgs/{org}/jwks.json");
    let jwks_body = jwks.to_string();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let path_match = jwks_path.clone();
            let body_json = jwks_body.clone();
            tokio::spawn(async move {
                let Some((head, _)) = read_http_request(&mut stream).await else {
                    return;
                };
                let req_path = head
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("/");
                let resp_body = if req_path == path_match {
                    body_json
                } else if req_path.starts_with("/usage") {
                    json!({
                        "windows": [{
                            "window": "5h",
                            "used_pct": 5,
                            "resets_at": (Utc::now() + ChronoDuration::hours(1)).to_rfc3339(),
                        }],
                        "observed_at": Utc::now().to_rfc3339(),
                    })
                    .to_string()
                } else {
                    json!({ "status": "ok" }).to_string()
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.flush().await;
            });
        }
    });
    (port, handle)
}

async fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind free port");
    l.local_addr().expect("addr").port()
}

async fn wait_for_http_200(url: &str, timeout: Duration) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let deadline = tokio::time::Instant::now() + timeout;
    let mut last = String::new();
    while tokio::time::Instant::now() < deadline {
        match client.get(url).send().await {
            Ok(resp) if resp.status().is_success() => return,
            Ok(resp) => last = format!("HTTP {}", resp.status()),
            Err(err) => last = err.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {url} -> 200 (last: {last})");
}

async fn wait_for_account_recovered(pg: &mut PgConnection, account_id: &str, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let state: Option<(String, bool)> = sqlx::query_as(
            "SELECT breakers::text, \
             NOT EXISTS (SELECT 1 FROM jsonb_each_text(breakers) AS e(k, v) WHERE e.v = 'open') \
             FROM gateway.account_owner WHERE account_id = $1",
        )
        .bind(account_id)
        .fetch_optional(&mut *pg)
        .await
        .unwrap();
        if let Some((_, true)) = state {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {account_id} breaker recovery (last state: {state:?})"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_inference_finalized(pg: &mut PgConnection, idempotency_key: &str) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let status: Option<String> = sqlx::query_scalar(
            "SELECT status FROM gateway.inference WHERE idempotency_key = $1 ORDER BY created_at DESC LIMIT 1",
        )
        .bind(idempotency_key)
        .fetch_optional(&mut *pg)
        .await
        .unwrap();
        if let Some(s) = status
            && s != "in_progress"
        {
            return s;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for inference {idempotency_key} to finalize"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn decode_base64url(input: &str) -> Vec<u8> {
    const TABLE: &[u8; 128] = &{
        let mut table = [0xffu8; 128];
        let mut i = 0;
        while i < 26 {
            table[b'A' as usize + i] = i as u8;
            table[b'a' as usize + i] = (26 + i) as u8;
            i += 1;
        }
        let mut i = 0;
        while i < 10 {
            table[b'0' as usize + i] = (52 + i) as u8;
            i += 1;
        }
        table[b'-' as usize] = 62;
        table[b'_' as usize] = 63;
        table
    };
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0u32;
    for b in input.bytes() {
        if b == b'=' {
            break;
        }
        let v = TABLE[b as usize];
        assert!(v != 0xff, "invalid base64url byte");
        buf = (buf << 6) | u32::from(v);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    out
}

fn signed_claims(token: &str) -> Value {
    let payload = token.split('.').nth(1).expect("jwt payload");
    serde_json::from_slice(&decode_base64url(payload)).expect("jwt json")
}

fn model_grant(budget_usd: f64) -> GrantSpec {
    GrantSpec {
        name: GRANT_NAME.to_owned(),
        model: Some(ModelGrant {
            models: vec![MODEL.to_owned()],
            budget_usd: Some(budget_usd),
            gateway: true,
        }),
        git: None,
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

fn write_moira_config(
    dir: &std::path::Path,
    jwks_port: u16,
    org: &OrgName,
    p1_url: &str,
    p2_url: &str,
) {
    let stub_url = format!("http://127.0.0.1:{jwks_port}");
    std::fs::write(
        dir.join("models.yaml"),
        json!({
            "models": [{ "name": MODEL, "upstream": UPSTREAM_MODEL }],
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        dir.join("tiers.yaml"),
        json!({
            "tiers": {
                "strong": { "min": 44, "max": 65, "members": { MODEL: "high" } },
            },
            "exclude": { "upstream_ids": [], "providers": [] },
            "providers": [
                { "prefix": "claude/", "id": "claude", "quota": { "kind": "bridge", "bridge": "claude" } },
            ],
            "groups": {},
            "plans": {},
            "max_in_flight": { "claude": 8 },
            "bridges": {
                "grok": { "url": stub_url, "key_env": "GROK_BRIDGE_API_KEY" },
                "antigravity": { "url": stub_url, "key_env": "ANTIGRAVITY_API_KEY" },
                "muse": { "url": stub_url, "key_env": "MUSE_BRIDGE_API_KEY" },
                "claude": { "url": stub_url, "key_env": "CLAUDE_BRIDGE_API_KEY" },
            },
            "sidecar": { "url": stub_url, "token_env": "MOIRA_SIDECAR_TOKEN" },
            "session": { "idle_minutes": 30 },
            "staleness": { "fresh_minutes": 15, "stale_minutes": 60 },
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        dir.join("catalog.yaml"),
        json!({
            "accounts": {
                "account-1": {
                    "kind": "metered",
                    "billing": "metered",
                    "concurrency": 4,
                    "credential": { "source": "env", "name": "KEY_1" },
                    "input_micro_usd_per_million": INPUT_MICRO_USD_PER_M,
                    "output_micro_usd_per_million": OUTPUT_MICRO_USD_PER_M,
                },
                "account-2": {
                    "kind": "metered",
                    "billing": "metered",
                    "concurrency": 4,
                    "credential": { "source": "env", "name": "KEY_2" },
                    "input_micro_usd_per_million": INPUT_MICRO_USD_PER_M,
                    "output_micro_usd_per_million": OUTPUT_MICRO_USD_PER_M,
                },
            },
            "deployments": {
                "dep-1": {
                    "model": MODEL,
                    "account": "account-1",
                    "protocol": "chat",
                    "base_url": p1_url,
                    "upstream_model": UPSTREAM_MODEL,
                    "timeouts": { "connect_ms": 2000, "first_byte_ms": 5000, "idle_ms": 5000 },
                },
                "dep-2": {
                    "model": MODEL,
                    "account": "account-2",
                    "protocol": "chat",
                    "base_url": p2_url,
                    "upstream_model": UPSTREAM_MODEL,
                    "timeouts": { "connect_ms": 2000, "first_byte_ms": 5000, "idle_ms": 5000 },
                },
            },
            "models": {
                MODEL: { "max_input_tokens": 10000, "max_output_tokens": 500, "modalities": ["text"] },
            },
            "groups": {},
            "tiers": { "moira/strong": [MODEL] },
        })
        .to_string(),
    )
    .unwrap();
    let iss = format!("http://127.0.0.1:{jwks_port}/orgs/{org}");
    let jwks_uri = format!("{iss}/jwks.json");
    std::fs::write(
        dir.join("policy.yaml"),
        json!({
            "version": "v1",
            "issuers": [{
                "name": "daimyo",
                "iss": iss,
                "jwks_uri": jwks_uri,
                "audience": AUDIENCE,
                "funding_domains": [FUNDING_DOMAIN],
            }],
            "owners": {},
            "grants": [{
                "id": "daimyo-gateway-integration",
                "match": { "agent": "reviewer" },
                "operations": ["chat.completions", "models.list"],
                "models": [MODEL],
                "classes": ["metered"],
                "limits": {},
                "capture": "none",
            }],
        })
        .to_string(),
    )
    .unwrap();
}

async fn start_sidecar(bin: &str, grants_path: &std::path::Path, file: &GrantsFile) -> ChildGuard {
    std::fs::write(grants_path, serde_json::to_vec(file).unwrap()).unwrap();
    let mut cmd = Command::new(bin);
    cmd.env("DAIMYO_GRANTS_FILE", grants_path)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    let guard = ChildGuard::spawn("daimyo-sidecar", &mut cmd);
    wait_for_http_200(
        &format!("http://127.0.0.1:{}/readyz", ports::READINESS),
        Duration::from_secs(15),
    )
    .await;
    guard
}

async fn create_session(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    revision: &RevisionId,
    operation: &OperationName,
    expires_at: chrono::DateTime<Utc>,
) -> SessionId {
    let session = SessionId::generate();
    daimyo_store::sessions::insert(
        conn,
        &daimyo_store::sessions::NewSession {
            id: session.clone(),
            org: org.clone(),
            project: project.clone(),
            agent: agent.clone(),
            revision: revision.clone(),
            turn_operation: operation.clone(),
            owner: "user:tester".to_owned(),
            state: SessionState::Hot,
            idle_ttl_s: 3600,
            max_lifetime_s: 48 * 3600,
            expires_at,
        },
    )
    .await
    .expect("insert session");
    session
}

fn token_from_grants(file: &GrantsFile) -> String {
    file.grants
        .iter()
        .find_map(|g| match g {
            IssuedGrant::Model { token, .. } => Some(token.expose().to_owned()),
            _ => None,
        })
        .expect("model grant token")
}

async fn read_stream_expect_error(resp: reqwest::Response) -> String {
    let mut out = Vec::new();
    let mut stream = resp.bytes_stream();
    let res = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(item) = stream.next().await {
            match item {
                Ok(bytes) => out.extend_from_slice(&bytes),
                Err(err) => return Err(err),
            }
        }
        Ok(())
    })
    .await
    .expect("stream read timeout");
    assert!(
        res.is_err(),
        "expected interrupted stream to fail, got clean EOF: {}",
        String::from_utf8_lossy(&out)
    );
    String::from_utf8_lossy(&out).into_owned()
}

fn assert_single_stream_interrupted_frame(body: &str, key: &str) {
    let (complete, _tail) = body.rsplit_once("\n\n").unwrap_or(("", body));
    let mut found = 0usize;
    for frame in complete.split("\n\n").filter(|f| !f.is_empty()) {
        for line in frame.lines() {
            if let Some(payload) = line.strip_prefix("data:") {
                let payload = payload.trim();
                if payload == "[DONE]" {
                    continue;
                }
                if let Ok(value) = serde_json::from_str::<serde_json::Value>(payload)
                    && value.get("error").is_some()
                {
                    found += 1;
                    assert_eq!(
                        value["error"]["type"].as_str(),
                        Some("upstream_error"),
                        "{key}: unexpected error type in SSE frame: {frame}"
                    );
                    assert_eq!(
                        value["error"]["code"].as_str(),
                        Some("stream_interrupted"),
                        "{key}: unexpected error code in SSE frame: {frame}"
                    );
                }
            }
        }
    }
    assert_eq!(
        found, 1,
        "{key}: expected one complete upstream_error/stream_interrupted frame: {body}"
    );
}

#[tokio::test]
#[ignore = "requires real Moira via scripts/ci-moira-integration.sh"]
async fn daimyo_and_moira_gateway_integration() {
    let moira_app_dir = PathBuf::from(required_env("MOIRA_APP_DIR"));
    let moira_bun = required_env("MOIRA_BUN");
    let moira_db_url = required_env("MOIRA_DATABASE_URL");
    let daimyo_db_url = required_env("DAIMYO_TEST_DATABASE_URL");
    let sidecar_bin = required_env("DAIMYO_SIDECAR_BIN");

    let org = OrgName::new("seven30").unwrap();
    let project = ProjectName::new("demo").unwrap();
    let agent = AgentName::new("reviewer").unwrap();
    let revision: RevisionId = "r-1".parse().unwrap();
    let operation = OperationName::new("review").unwrap();
    let trigger = TriggerInfo::new(TriggerKind::Api, "user:tester");

    let signer = Arc::new(LocalSigner::generate([org.clone()]));
    let jwks = signer.jwks(&org).await.expect("local signer jwks");
    let (jwks_port, _jwks_task) = spawn_jwks_and_stub_server(&org, jwks).await;

    let p1 = FakeProvider::new(ProviderReply::StreamOk {
        text: "default-p1".to_owned(),
        prompt_tokens: 10,
        completion_tokens: 5,
    });
    let p2 = FakeProvider::new(ProviderReply::StreamOk {
        text: "default-p2".to_owned(),
        prompt_tokens: 10,
        completion_tokens: 5,
    });
    let (p1_url, _p1_task) = p1.clone().spawn().await;
    let (p2_url, _p2_task) = p2.clone().spawn().await;

    let tmp_dir = std::env::temp_dir().join(format!("daimyo-moira-int-{}", ulid::Ulid::generate()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let moira_cfg_dir = tmp_dir.join("moira-cfg");
    std::fs::create_dir_all(&moira_cfg_dir).unwrap();
    write_moira_config(&moira_cfg_dir, jwks_port, &org, &p1_url, &p2_url);

    let moira_port = free_port().await;
    let moira_base = format!("http://127.0.0.1:{moira_port}");
    let moira_upstream = Url::parse(&format!("{moira_base}/v1")).unwrap();

    let mut moira_cmd = Command::new(&moira_bun);
    moira_cmd
        .current_dir(&moira_app_dir)
        .args(["--no-install", "run", "src/main.ts", "serve"])
        .env("NODE_ENV", "production")
        .env("PORT", moira_port.to_string())
        .env("MOIRA_OWNER_ID", "daimyo-moira-integration")
        .env("MOIRA_DATABASE_URL", &moira_db_url)
        .env("MOIRA_CONFIG_DIR", &moira_cfg_dir)
        .env("MOIRA_GATEWAY_CONFIG_DIR", &moira_cfg_dir)
        .env("MOIRA_DECIDE_TOKEN", "int-decide-token")
        .env("MOIRA_CRED_KEY_1", "int-key-1")
        .env("MOIRA_CRED_KEY_2", "int-key-2")
        .env("GROK_BRIDGE_API_KEY", "int-grok")
        .env("ANTIGRAVITY_API_KEY", "int-antigravity")
        .env("MUSE_BRIDGE_API_KEY", "int-muse")
        .env("CLAUDE_BRIDGE_API_KEY", "int-claude")
        .env("MOIRA_SIDECAR_TOKEN", "int-sidecar")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    let _moira = ChildGuard::spawn("moira-serve", &mut moira_cmd);
    wait_for_http_200(&format!("{moira_base}/ready"), Duration::from_secs(30)).await;

    let mut moira_pg = PgConnection::connect(&moira_db_url)
        .await
        .expect("connect moira postgres");

    let daimyo_db = daimyo_store::TestDatabase::create(&daimyo_db_url)
        .await
        .expect("create daimyo test db");
    let daimyo_owner = daimyo_db.url.clone();
    let store = Store::connect(&daimyo_owner, &daimyo_owner)
        .await
        .expect("connect daimyo store");
    let mut daimyo_pg = PgConnection::connect(&daimyo_owner)
        .await
        .expect("connect daimyo pg");
    let _daimyo_db_guard = daimyo_db.with_pools(&store);

    let issuer_base = Url::parse(&format!("http://127.0.0.1:{jwks_port}")).unwrap();
    let issuer = Arc::new(TaskTokenIssuer::new(issuer_base.clone(), signer));
    let mut broker_cfg = BrokerConfig::new(
        Url::parse("http://127.0.0.1:1").unwrap(),
        issuer_base,
        Url::parse("http://127.0.0.1:1").unwrap(),
    );
    broker_cfg.model_gateway = Some(ModelGatewayConfig {
        upstream: moira_upstream,
        audience: AUDIENCE.to_owned(),
        funding_domain: FUNDING_DOMAIN.to_owned(),
    });
    let broker = Broker::new(
        Arc::new(LiteLlm::new(
            Url::parse("http://127.0.0.1:1").unwrap(),
            SecretString::new("unused"),
        )),
        issuer.clone(),
        broker_cfg,
        Arc::new(StaticSecrets::new()),
    );

    let session_expires_at = Utc::now() + ChronoDuration::hours(48);
    let session_a = create_session(
        &mut daimyo_pg,
        &org,
        &project,
        &agent,
        &revision,
        &operation,
        session_expires_at,
    )
    .await;
    let session_b = create_session(
        &mut daimyo_pg,
        &org,
        &project,
        &agent,
        &revision,
        &operation,
        session_expires_at,
    )
    .await;
    let session_renew = create_session(
        &mut daimyo_pg,
        &org,
        &project,
        &agent,
        &revision,
        &operation,
        session_expires_at,
    )
    .await;

    let ctx_for =
        |session: &SessionId, deadline: chrono::DateTime<Utc>| daimyo_broker::MintContext {
            org: org.clone(),
            project: project.clone(),
            agent: agent.clone(),
            revision: revision.clone(),
            workload: Workload::Session(session.clone()),
            session: Some(session.clone()),
            deadline,
            trigger: trigger.clone(),
            trust: daimyo_types::crd::AgentTrust::Private,
            effective_model: None,
            narrowed_models: None,
            model_fallbacks: Default::default(),
            shared_user: None,
            model_budget_cap_usd: None,
            swarm: None,
        };

    let grants_a = broker
        .mint(
            &store,
            &ctx_for(&session_a, Utc::now() + ChronoDuration::minutes(10)),
            None,
            &[model_grant(1.0)],
            &operation,
            None,
        )
        .await
        .expect("mint session A");
    let grants_b = broker
        .mint(
            &store,
            &ctx_for(&session_b, Utc::now() + ChronoDuration::minutes(10)),
            None,
            &[model_grant(1.0)],
            &operation,
            None,
        )
        .await
        .expect("mint session B");

    let grants_path = tmp_dir.join("grants.json");
    let mut sidecar = start_sidecar(&sidecar_bin, &grants_path, &grants_a).await;
    let sidecar_url = format!("http://127.0.0.1:{}/v1/chat/completions", ports::MODEL);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap();

    // 1. Streamed chat settles a real charge (not release alone).
    let allowance_a = signed_claims(&token_from_grants(&grants_a))["allowance"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    p1.push(ProviderReply::StreamOk {
        text: "stream-settled-ok".to_owned(),
        prompt_tokens: 20,
        completion_tokens: 10,
    });
    let resp = client
        .post(&sidecar_url)
        .header("content-type", "application/json")
        .header("idempotency-key", "stream-settle-1")
        .json(&json!({
            "model": MODEL,
            "stream": true,
            "max_tokens": 16,
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .send()
        .await
        .expect("stream chat");
    let resp_status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(resp_status, 200, "unexpected stream status: {body}");
    assert!(
        body.contains("stream-settled-ok"),
        "unexpected stream body: {body}"
    );
    let status = wait_for_inference_finalized(&mut moira_pg, "stream-settle-1").await;
    assert_eq!(status, "completed");
    let charge_row = sqlx::query(
        "SELECT count(*)::bigint AS n, coalesce(sum(cost_micro_usd), 0)::float8 AS total \
         FROM gateway.charge WHERE allowance_id = $1",
    )
    .bind(&allowance_a)
    .fetch_one(&mut moira_pg)
    .await
    .unwrap();
    assert!(
        charge_row.get::<i64, _>("n") >= 1,
        "expected settled charge row"
    );
    assert!(
        charge_row.get::<f64, _>("total") > 0.0,
        "expected positive charge"
    );
    let alw_row =
        sqlx::query("SELECT spent::float8, reserved::float8 FROM gateway.allowance WHERE id = $1")
            .bind(&allowance_a)
            .fetch_one(&mut moira_pg)
            .await
            .unwrap();
    assert!(
        alw_row.get::<f64, _>("spent") > 0.0,
        "allowance spent must be positive"
    );
    assert_eq!(
        alw_row.get::<f64, _>("reserved"),
        0.0,
        "allowance reserved must drain to 0"
    );

    println!("gateway case 1 passed: streamed chat settles a charge");

    // 2. Two principals sharing one Idempotency-Key never see each other's result.
    let shared_key = "shared-idem-key-1";
    let idem_body = json!({
        "model": MODEL,
        "stream": false,
        "max_tokens": 16,
        "messages": [{ "role": "user", "content": "who am i" }]
    });
    let p1_before_idem = p1.count();
    p1.push(ProviderReply::Json {
        text: "alpha-only".to_owned(),
        prompt_tokens: 10,
        completion_tokens: 4,
    });
    let resp_a = client
        .post(&sidecar_url)
        .header("idempotency-key", shared_key)
        .json(&idem_body)
        .send()
        .await
        .unwrap();
    let resp_a_status = resp_a.status();
    let body_a = resp_a.text().await.unwrap();
    assert_eq!(resp_a_status, 200, "unexpected resp_a status: {body_a}");
    assert!(body_a.contains("alpha-only"), "body_a: {body_a}");

    sidecar.stop();
    drop(sidecar);
    sidecar = start_sidecar(&sidecar_bin, &grants_path, &grants_b).await;
    p1.push(ProviderReply::Json {
        text: "beta-only".to_owned(),
        prompt_tokens: 10,
        completion_tokens: 4,
    });
    let resp_b = client
        .post(&sidecar_url)
        .header("idempotency-key", shared_key)
        .json(&idem_body)
        .send()
        .await
        .unwrap();
    let resp_b_status = resp_b.status();
    let body_b = resp_b.text().await.unwrap();
    assert_eq!(resp_b_status, 200, "unexpected resp_b status: {body_b}");
    assert!(body_b.contains("beta-only"), "body_b: {body_b}");
    assert!(
        !body_b.contains("alpha-only"),
        "cross-principal leak in body_b"
    );
    assert_eq!(
        p1.count() - p1_before_idem,
        2,
        "expected 2 provider calls for 2 principals"
    );
    let idem_rows: i64 = sqlx::query_scalar(
        "SELECT count(DISTINCT principal_id)::bigint \
         FROM gateway.inference WHERE idempotency_key = $1",
    )
    .bind(shared_key)
    .fetch_one(&mut moira_pg)
    .await
    .unwrap();
    assert_eq!(
        idem_rows, 2,
        "expected distinct inference rows per principal"
    );

    println!("gateway case 2 passed: principals with one Idempotency-Key stay isolated");

    // 3. Wrong audience is refused with HTTP 401 and zero provider calls.
    let before_wrong_aud = p1.count() + p2.count();
    let wrong_aud_token = issuer
        .issue_with_allowance(
            TaskClaims {
                trust: daimyo_types::crd::AgentTrust::Private,
                workload: Workload::Session(session_a.clone()),
                org: org.clone(),
                project: project.clone(),
                agent: agent.clone(),
                revision: revision.clone(),
                operation: operation.clone(),
                trigger: trigger.clone(),
                aud: "wrong-audience".to_owned(),
                exp: Utc::now() + ChronoDuration::minutes(5),
                act: None,
                swarm: None,
            },
            AllowanceClaim {
                id: format!("daimyo:{org}:session:{session_a}:wrong-aud"),
                cap: AllowanceCap {
                    unit: AllowanceUnit::Usd,
                    amount: 1.0,
                },
                exp: (Utc::now() + ChronoDuration::hours(1)).timestamp() as u64,
                domain: FUNDING_DOMAIN.to_owned(),
            },
        )
        .await
        .unwrap();
    let wrong_aud_resp = client
        .post(format!("{moira_base}/v1/chat/completions"))
        .bearer_auth(&wrong_aud_token)
        .json(&idem_body)
        .send()
        .await
        .unwrap();
    let wrong_aud_status = wrong_aud_resp.status();
    let wrong_aud_body = wrong_aud_resp.text().await.unwrap();
    assert_eq!(
        wrong_aud_status, 401,
        "wrong audience must return 401: {wrong_aud_body}"
    );
    assert_eq!(
        p1.count() + p2.count(),
        before_wrong_aud,
        "wrong audience must not call provider"
    );

    println!("gateway case 3 passed: wrong audience is refused");

    // 4. Session passes first token expiry, keeps allowance ID, exp, and spend,
    //    and a call over the remaining allowance gets a typed 402 with 0 provider calls.
    let short_deadline = Utc::now() - ChronoDuration::minutes(5) + ChronoDuration::seconds(3);
    let renew_grants_1 = broker
        .mint(
            &store,
            &ctx_for(&session_renew, short_deadline),
            None,
            &[model_grant(0.001)], // 1000 micro-USD cap
            &operation,
            None,
        )
        .await
        .expect("mint short-lived session token");
    let tok1 = token_from_grants(&renew_grants_1);
    let c1 = signed_claims(&tok1);
    let alw_id = c1["allowance"]["id"].as_str().unwrap().to_owned();
    let alw_exp = c1["allowance"]["exp"].as_u64().unwrap();

    sidecar.stop();
    drop(sidecar);
    sidecar = start_sidecar(&sidecar_bin, &grants_path, &renew_grants_1).await;
    p1.push(ProviderReply::StreamOk {
        text: "before-expiry".to_owned(),
        prompt_tokens: 20,
        completion_tokens: 40, // 600 micro-USD settled, 400 remaining
    });
    let r1 = client
        .post(&sidecar_url)
        .header("idempotency-key", "renew-call-1")
        .json(&json!({
            "model": MODEL,
            "stream": true,
            "max_tokens": 50,
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .send()
        .await
        .unwrap();
    let r1_http_status = r1.status();
    let r1_body = r1.text().await.unwrap();
    assert_eq!(r1_http_status, 200, "unexpected r1 status: {r1_body}");
    assert!(
        r1_body.contains("before-expiry"),
        "unexpected r1 body: {r1_body}"
    );
    let r1_status = wait_for_inference_finalized(&mut moira_pg, "renew-call-1").await;
    assert_eq!(r1_status, "completed");
    let spent_before: f64 =
        sqlx::query_scalar("SELECT spent::float8 FROM gateway.allowance WHERE id = $1")
            .bind(&alw_id)
            .fetch_one(&mut moira_pg)
            .await
            .unwrap();
    assert!(
        spent_before > 500.0,
        "expected ~600 micro-USD spent, got {spent_before}"
    );

    // Wait past first token expiry.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let expired_resp = client
        .post(format!("{moira_base}/v1/chat/completions"))
        .bearer_auth(&tok1)
        .json(&idem_body)
        .send()
        .await
        .unwrap();
    let expired_status = expired_resp.status();
    let expired_body = expired_resp.text().await.unwrap();
    assert_eq!(
        expired_status, 401,
        "expired first token must return 401: {expired_body}"
    );

    // Re-mint for same session with fresh token expiry.
    let renew_grants_2 = broker
        .mint(
            &store,
            &ctx_for(&session_renew, Utc::now() + ChronoDuration::minutes(10)),
            None,
            &[model_grant(0.001)],
            &operation,
            None,
        )
        .await
        .expect("re-mint session token");
    let c2 = signed_claims(&token_from_grants(&renew_grants_2));
    assert_eq!(c2["allowance"]["id"].as_str().unwrap(), alw_id);
    assert_eq!(c2["allowance"]["exp"].as_u64().unwrap(), alw_exp);
    assert_eq!(c2["allowance"]["cap"], c1["allowance"]["cap"]);

    sidecar.stop();
    drop(sidecar);
    sidecar = start_sidecar(&sidecar_bin, &grants_path, &renew_grants_2).await;
    let before_402 = p1.count() + p2.count();
    let r2 = client
        .post(&sidecar_url)
        .header("idempotency-key", "renew-call-2-over-cap")
        .json(&json!({
            "model": MODEL,
            "stream": true,
            "max_tokens": 50,
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .send()
        .await
        .unwrap();
    let r2_status = r2.status();
    let r2_text = r2.text().await.unwrap();
    assert_eq!(
        r2_status, 402,
        "over-allowance call must return 402: {r2_text}"
    );
    let body_402: Value = serde_json::from_str(&r2_text).unwrap();
    assert_eq!(
        body_402["error"]["type"], "allowance",
        "expected typed allowance 402: {body_402}"
    );
    assert_eq!(
        p1.count() + p2.count(),
        before_402,
        "402 must not call provider"
    );
    let spent_after: f64 =
        sqlx::query_scalar("SELECT spent::float8 FROM gateway.allowance WHERE id = $1")
            .bind(&alw_id)
            .fetch_one(&mut moira_pg)
            .await
            .unwrap();
    assert_eq!(
        spent_after, spent_before,
        "earlier spend must survive renewal"
    );

    println!("gateway case 4 passed: token renewal keeps the allowance and a spent one gets 402");

    // 5. 429 from account-1 succeeds on account-2 with exactly 1 request from Daimyo.
    sidecar.stop();
    drop(sidecar);
    let _sidecar = start_sidecar(&sidecar_bin, &grants_path, &grants_a).await;
    let p1_before_429 = p1.count();
    let p2_before_429 = p2.count();
    let inf_before_429: i64 = sqlx::query_scalar("SELECT count(*)::bigint FROM gateway.inference")
        .fetch_one(&mut moira_pg)
        .await
        .unwrap();
    p1.push(ProviderReply::Status {
        code: 429,
        body: json!({ "error": { "message": "rate limited" } }).to_string(),
        retry_after: Some("1".to_owned()),
    });
    p2.push(ProviderReply::StreamOk {
        text: "failover-account-2-ok".to_owned(),
        prompt_tokens: 12,
        completion_tokens: 6,
    });
    let r429 = client
        .post(&sidecar_url)
        .header("idempotency-key", "failover-429-1")
        .json(&json!({
            "model": MODEL,
            "stream": true,
            "max_tokens": 16,
            "messages": [{ "role": "user", "content": "failover" }]
        }))
        .send()
        .await
        .unwrap();
    let r429_status = r429.status();
    let body_429 = r429.text().await.unwrap();
    assert_eq!(r429_status, 200, "unexpected failover status: {body_429}");
    assert!(
        body_429.contains("failover-account-2-ok"),
        "unexpected failover body: {body_429}"
    );
    assert_eq!(
        p1.count() - p1_before_429,
        1,
        "account-1 should receive 1 request"
    );
    assert_eq!(
        p2.count() - p2_before_429,
        1,
        "account-2 should receive 1 request"
    );
    let inf_after_429: i64 = sqlx::query_scalar("SELECT count(*)::bigint FROM gateway.inference")
        .fetch_one(&mut moira_pg)
        .await
        .unwrap();
    assert_eq!(
        inf_after_429 - inf_before_429,
        1,
        "Daimyo must send exactly 1 request"
    );

    println!("gateway case 5 passed: 429 on account one succeeds on account two");

    // 6. Stream cut after first answer delta AND after first tool-call delta:
    //    one typed interruption, no successful finish, no second generation, settled charge.
    //    Wait for Moira's real probe to recover account-1 after case 5's 429 (no restart).
    wait_for_account_recovered(&mut moira_pg, "account-1", Duration::from_secs(20)).await;
    assert!(
        p1.probe_count() >= 1,
        "expected at least one Moira health probe on account-1 before case 6"
    );
    let answer_delta = format!(
        "data: {}\n\n",
        json!({
            "id": "chatcmpl-cut-1",
            "object": "chat.completion.chunk",
            "model": UPSTREAM_MODEL,
            "choices": [{ "index": 0, "delta": { "content": "partial-answer" }, "finish_reason": null }]
        })
    );
    let tool_delta = format!(
        "data: {}\n\n",
        json!({
            "id": "chatcmpl-cut-2",
            "object": "chat.completion.chunk",
            "model": UPSTREAM_MODEL,
            "choices": [{
                "index": 0,
                "delta": {
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_cut_1",
                        "type": "function",
                        "function": { "name": "read_file", "arguments": "{\"path\":" }
                    }]
                },
                "finish_reason": null
            }]
        })
    );

    for (key, chunk, expected_delta) in [
        ("cut-answer-1", answer_delta, "partial-answer"),
        ("cut-tool-1", tool_delta, "read_file"),
    ] {
        p1.clear();
        p2.clear();
        let before_reqs = p1.count() + p2.count();
        p1.push(ProviderReply::StreamCutAfter {
            chunk: chunk.clone(),
        });
        p2.push(ProviderReply::StreamCutAfter { chunk });
        let cut_resp = client
            .post(&sidecar_url)
            .header("idempotency-key", key)
            .json(&json!({
                "model": MODEL,
                "stream": true,
                "max_tokens": 16,
                "messages": [{ "role": "user", "content": "cut" }]
            }))
            .send()
            .await
            .unwrap();
        let cut_status = cut_resp.status();
        if cut_status != 200 {
            let err_body = cut_resp.text().await.unwrap();
            panic!("{key}: expected HTTP 200, got {cut_status}: {err_body}");
        }
        let partial = read_stream_expect_error(cut_resp).await;
        assert!(
            partial.contains(expected_delta),
            "{key}: expected partial delta {expected_delta:?} in stream: {partial}"
        );
        assert_single_stream_interrupted_frame(&partial, key);
        assert!(
            !partial.contains("[DONE]"),
            "{key}: must not finish with [DONE]: {partial}"
        );
        assert!(
            !partial.contains("\"finish_reason\":\"stop\""),
            "{key}: must not report successful stop: {partial}"
        );
        assert_eq!(
            (p1.count() + p2.count()) - before_reqs,
            1,
            "{key}: stream cut must not trigger a second generation"
        );
        let status = wait_for_inference_finalized(&mut moira_pg, key).await;
        assert!(
            status == "interrupted" || status == "unknown",
            "{key}: unexpected inference status {status}"
        );
        let row = sqlx::query(
            "SELECT i.inference_id, \
             (SELECT count(*)::bigint FROM gateway.charge c WHERE c.inference_id = i.inference_id AND c.cost_micro_usd > 0) AS charges, \
             (SELECT count(*)::bigint FROM gateway.reservation r WHERE r.inference_id = i.inference_id) AS open_res \
             FROM gateway.inference i WHERE i.idempotency_key = $1",
        )
        .bind(key)
        .fetch_one(&mut moira_pg)
        .await
        .unwrap();
        assert_eq!(
            row.get::<i64, _>("charges"),
            1,
            "{key}: expected settled positive charge"
        );
        assert_eq!(
            row.get::<i64, _>("open_res"),
            0,
            "{key}: expected no open reservation"
        );
    }

    println!("gateway case 6 passed: both stream cuts give one typed interruption");

    let _ = std::fs::remove_dir_all(&tmp_dir);
}
