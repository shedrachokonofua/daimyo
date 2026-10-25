//! Cached-credential refresh against a fake token endpoint.
//!
//! Each test writes into a private directory passed as `ClientConfig::config_dir`,
//! so it never reads or writes `~/.config/daimyoctl`. Assertions check grant
//! types, status and file shape, never token values.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use daimyoctl::client::{
    Client, ClientConfig, Credentials, read_credentials_in, request_device_code,
    store_credentials_in,
};
use serde_json::{Value, json};
/// One form field the fake issuer recorded.
#[derive(Clone, Debug)]
struct Form {
    fields: Vec<(String, String)>,
}

impl Form {
    fn get(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

/// Parses `application/x-www-form-urlencoded` without printing the values.
fn parse_form(body: &Bytes) -> Form {
    let text = String::from_utf8_lossy(body);
    let fields = text
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (key, value) = part.split_once('=').unwrap_or((part, ""));
            (form_decode(key), form_decode(value))
        })
        .collect();
    Form { fields }
}

/// Decodes `+` and `%HH` in one form component.
fn form_decode(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => out.push(' '),
            b'%' if index + 2 < bytes.len() => {
                let hex = &raw[index + 1..index + 3];
                match u8::from_str_radix(hex, 16) {
                    Ok(byte) => out.push(byte as char),
                    Err(_) => out.push('%'),
                }
                index += 3;
                continue;
            }
            byte => out.push(byte as char),
        }
        index += 1;
    }
    out
}

/// What the fake token endpoint answers, and the forms it has seen.
#[derive(Clone)]
struct Issuer {
    /// `Ok(json)` or `Err((status, json))`.
    answer: Arc<Mutex<Result<Value, (StatusCode, Value)>>>,
    seen: Arc<Mutex<Vec<Form>>>,
}

impl Issuer {
    fn new(answer: Result<Value, (StatusCode, Value)>) -> Self {
        Self {
            answer: Arc::new(Mutex::new(answer)),
            seen: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn seen(&self) -> Vec<Form> {
        self.seen.lock().expect("issuer lock").clone()
    }
}

async fn token(State(issuer): State<Issuer>, body: Bytes) -> (StatusCode, Json<Value>) {
    issuer
        .seen
        .lock()
        .expect("issuer lock")
        .push(parse_form(&body));
    match issuer.answer.lock().expect("issuer lock").clone() {
        Ok(body) => (StatusCode::OK, Json(body)),
        Err((status, body)) => (status, Json(body)),
    }
}

/// Serves `issuer` on an ephemeral port and returns its base URL.
async fn serve(issuer: Issuer) -> String {
    let app = Router::new()
        .route("/token", post(token))
        .route("/device", post(token))
        .with_state(issuer);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://{address}")
}

/// A private config directory. Dropping it deletes the directory.
struct Dir {
    path: PathBuf,
}

impl Dir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "daimyoctl-creds-{}-{}",
            std::process::id(),
            ulid::Ulid::generate()
        ));
        std::fs::create_dir_all(&path).expect("temp config dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.path).ok();
    }
}

/// A client that reads and refreshes `dir` instead of `~/.config/daimyoctl`.
fn client(server: String, dir: &Path, token: Option<String>) -> Client {
    Client::new(ClientConfig {
        server,
        token,
        config_dir: Some(dir.to_path_buf()),
    })
    .expect("client")
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs()
}

fn credentials(endpoint: &str, expires_at: u64) -> Credentials {
    Credentials {
        access_token: "access-old".to_owned(),
        refresh_token: Some("refresh-old".to_owned()),
        token_endpoint: format!("{endpoint}/token"),
        client_id: "daimyo".to_owned(),
        issuer: endpoint.to_owned(),
        expires_at: Some(expires_at),
    }
}

fn mode(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .expect("metadata")
        .permissions()
        .mode()
        & 0o777
}

#[tokio::test]
async fn refresh_when_the_access_token_is_near_expiry() {
    let dir = Dir::new();
    let issuer = Issuer::new(Ok(json!({
        "access_token": "access-new",
        "refresh_token": "refresh-new",
        "expires_in": 300,
        "token_type": "Bearer"
    })));
    let base = serve(issuer.clone()).await;
    store_credentials_in(&credentials(&base, now_secs() + 30), Some(dir.path())).expect("store");

    let client = client("http://127.0.0.1:9".to_owned(), dir.path(), None);
    let error = client
        .get::<Value>("/v1/unused")
        .await
        .expect_err("the api is down");
    let message = format!("{error:#}");
    assert!(
        !message.contains("access-") && !message.contains("refresh-"),
        "an error printed a token: {message}"
    );

    let seen = issuer.seen();
    assert_eq!(seen.len(), 1, "one refresh");
    assert_eq!(seen[0].get("grant_type"), Some("refresh_token"));
    assert_eq!(seen[0].get("client_id"), Some("daimyo"));
    let stored = read_credentials_in(Some(dir.path()))
        .expect("read")
        .expect("credentials");
    assert_eq!(stored.refresh_token.as_deref(), Some("refresh-new"));
    assert_eq!(stored.access_token, "access-new");
    assert!(stored.expires_at.is_some_and(|at| at > now_secs() + 120));
    assert_eq!(mode(&dir.path().join("credentials.json")), 0o600);
}

#[tokio::test]
async fn no_refresh_when_the_access_token_is_fresh() {
    let dir = Dir::new();
    let issuer = Issuer::new(Ok(json!({
        "access_token": "access-new",
        "refresh_token": "refresh-new",
        "expires_in": 300
    })));
    let base = serve(issuer.clone()).await;
    store_credentials_in(&credentials(&base, now_secs() + 600), Some(dir.path())).expect("store");

    let client = client("http://127.0.0.1:9".to_owned(), dir.path(), None);
    let _ = client.get::<Value>("/v1/unused").await;
    assert!(issuer.seen().is_empty(), "a fresh token was refreshed");
    let stored = read_credentials_in(Some(dir.path()))
        .expect("read")
        .expect("credentials");
    assert_eq!(stored.refresh_token.as_deref(), Some("refresh-old"));
    assert_eq!(mode(&dir.path().join("credentials.json")), 0o600);
}

#[tokio::test]
async fn rotated_refresh_token_is_persisted() {
    let dir = Dir::new();
    let issuer = Issuer::new(Ok(json!({
        "access_token": "access-rotated",
        "refresh_token": "refresh-rotated",
        "expires_in": 120
    })));
    let base = serve(issuer.clone()).await;
    store_credentials_in(&credentials(&base, now_secs()), Some(dir.path())).expect("store");

    let client = client("http://127.0.0.1:9".to_owned(), dir.path(), None);
    let _ = client.get::<Value>("/v1/unused").await;
    let stored = read_credentials_in(Some(dir.path()))
        .expect("read")
        .expect("credentials");
    assert_eq!(stored.refresh_token.as_deref(), Some("refresh-rotated"));
    assert_eq!(stored.access_token, "access-rotated");
    assert_eq!(stored.client_id, "daimyo");
    assert_eq!(mode(&dir.path().join("credentials.json")), 0o600);
    let raw = std::fs::read_to_string(dir.path().join("credentials.json")).expect("raw");
    assert!(raw.contains("refresh-rotated"));
    assert!(!raw.contains("refresh-old"));
}

#[tokio::test]
async fn invalid_grant_tells_the_user_to_log_in_again() {
    let dir = Dir::new();
    let issuer = Issuer::new(Err((
        StatusCode::BAD_REQUEST,
        json!({"error": "invalid_grant", "error_description": "expired"}),
    )));
    let base = serve(issuer).await;
    store_credentials_in(&credentials(&base, now_secs() + 10), Some(dir.path())).expect("store");

    let client = client("http://127.0.0.1:9".to_owned(), dir.path(), None);
    let error = client
        .get::<Value>("/v1/unused")
        .await
        .expect_err("refresh");
    let message = format!("{error:#}");
    assert!(message.contains("run `daimyoctl login` again"), "{message}");
    assert!(
        !message.contains("access-") && !message.contains("refresh-"),
        "the error printed a token: {message}"
    );
    let stored = read_credentials_in(Some(dir.path()))
        .expect("read")
        .expect("unchanged");
    assert_eq!(stored.refresh_token.as_deref(), Some("refresh-old"));
}

#[tokio::test]
async fn legacy_token_file_is_still_read() {
    let dir = Dir::new();
    std::fs::write(dir.path().join("token"), "legacy-token\n").expect("legacy");

    let issuer = Issuer::new(Ok(json!({"access_token": "should-not-mint"})));
    let _base = serve(issuer.clone()).await;
    let client = client("http://127.0.0.1:9".to_owned(), dir.path(), None);
    let _ = client.get::<Value>("/v1/unused").await;
    assert!(issuer.seen().is_empty(), "a legacy token was refreshed");
    assert!(
        read_credentials_in(Some(dir.path()))
            .expect("read")
            .is_none()
    );
}

#[tokio::test]
async fn explicit_token_bypasses_the_cache() {
    let dir = Dir::new();
    let seen = Arc::new(Mutex::new(None));
    let recorded = seen.clone();
    let app = Router::new().route(
        "/v1/who",
        axum::routing::get(move |headers: axum::http::HeaderMap| {
            let auth = headers
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            *recorded.lock().expect("auth") = auth;
            async { Json(json!({"ok": true})) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let issuer = Issuer::new(Ok(json!({
        "access_token": "from-refresh",
        "refresh_token": "rotated",
        "expires_in": 30
    })));
    let base = serve(issuer.clone()).await;
    store_credentials_in(&credentials(&base, now_secs()), Some(dir.path())).expect("store");

    let client = client(
        format!("http://{address}"),
        dir.path(),
        Some("explicit-token".to_owned()),
    );
    let body: Value = client.get("/v1/who").await.expect("api");
    assert_eq!(body, json!({"ok": true}));
    assert_eq!(
        seen.lock().expect("auth").as_deref(),
        Some("Bearer explicit-token")
    );
    assert!(issuer.seen().is_empty(), "an explicit token refreshed");
    let stored = read_credentials_in(Some(dir.path()))
        .expect("read")
        .expect("untouched");
    assert_eq!(stored.refresh_token.as_deref(), Some("refresh-old"));
}

#[tokio::test]
async fn device_flow_retries_without_offline_access_on_invalid_scope() {
    let scopes = Arc::new(Mutex::new(Vec::new()));
    let recorded = scopes.clone();
    let app = Router::new().route(
        "/device",
        post(move |body: Bytes| {
            let form = parse_form(&body);
            let scope = form.get("scope").unwrap_or_default().to_owned();
            recorded.lock().expect("scopes").push(scope.clone());
            async move {
                if scope.contains("offline_access") {
                    (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"error": "invalid_scope"})),
                    )
                } else {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "device_code": "device",
                            "user_code": "ABCD",
                            "verification_uri": "http://issuer.test/device",
                            "interval": 5
                        })),
                    )
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let http = reqwest::Client::new();
    let body = request_device_code(&http, &format!("http://{address}/device"), "daimyo")
        .await
        .expect("device");
    assert_eq!(body["device_code"], "device");
    assert_eq!(
        scopes.lock().expect("scopes").clone(),
        vec![
            "openid profile offline_access".to_owned(),
            "openid profile".to_owned()
        ]
    );
}

/// The binary itself refreshes an expired cached token before calling the
/// api: `main` must not hand the cached access token to the client as if the
/// user had passed `--token`.
#[tokio::test]
async fn the_cli_refreshes_an_expired_cached_token() {
    let home = Dir::new();
    let config = home.path().join(".config/daimyoctl");
    std::fs::create_dir_all(&config).expect("config dir");
    let issuer = Issuer::new(Ok(json!({
        "access_token": "access-new",
        "refresh_token": "refresh-new",
        "expires_in": 300
    })));
    let issuer_base = serve(issuer.clone()).await;
    store_credentials_in(&credentials(&issuer_base, now_secs() - 3600), Some(&config))
        .expect("store");

    let bearers = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = bearers.clone();
    let api = Router::new().fallback(move |headers: HeaderMap| {
        let seen = seen.clone();
        async move {
            let bearer = headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            seen.lock().expect("bearers").push(bearer);
            Json(json!({ "items": [] }))
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, api).await.ok();
    });

    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_daimyoctl"))
        .env("HOME", home.path())
        .env_remove("DAIMYO_TOKEN")
        .args([
            "--server",
            &format!("http://{address}"),
            "--org",
            "personal",
            "-o",
            "json",
            "agents",
            "ls",
        ])
        .output()
        .await
        .expect("daimyoctl runs");

    assert_eq!(
        issuer.seen().len(),
        1,
        "the expired token was not refreshed"
    );
    assert_eq!(
        issuer.seen()[0].get("grant_type"),
        Some("refresh_token"),
        "the cli did not use the refresh grant"
    );
    let bearers = bearers.lock().expect("bearers").clone();
    assert_eq!(
        bearers,
        vec!["Bearer access-new".to_owned()],
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stored = read_credentials_in(Some(&config))
        .expect("read")
        .expect("credentials");
    assert_eq!(stored.refresh_token.as_deref(), Some("refresh-new"));
}
