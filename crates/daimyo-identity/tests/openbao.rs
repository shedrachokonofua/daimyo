//! The shared OpenBao client against a wiremock OpenBao (§18.3): Kubernetes
//! login, renewal, re-login, token-file rotation and error reporting.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use daimyo_identity::{OpenBao, OpenBaoAuthMethod, OpenBaoError, Signer, TransitSigner};
use daimyo_types::ids::{OrgName, TaskId};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::time;
use wiremock::matchers::{body_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const MOUNT: &str = "kubernetes-aether";
const ROLE: &str = "aether-k8s-daimyo-server";

fn org() -> OrgName {
    OrgName::new("seven30".to_owned()).unwrap()
}

/// A file holding `contents`, removed on drop.
struct TempFile(PathBuf);

impl TempFile {
    fn new(contents: &str) -> Self {
        let path = std::env::temp_dir().join(format!("daimyo-openbao-{}", TaskId::generate()));
        std::fs::write(&path, contents).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn rewrite(&self, contents: &str) {
        std::fs::write(&self.0, contents).unwrap();
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn kubernetes(server: &MockServer, jwt: &TempFile) -> OpenBao {
    OpenBao::new(
        reqwest::Client::new(),
        server.uri().parse().unwrap(),
        OpenBaoAuthMethod::Kubernetes {
            mount: MOUNT.to_owned(),
            role: ROLE.to_owned(),
            jwt_file: jwt.path().to_path_buf(),
        },
    )
}

fn token_file(server: &MockServer, token: &TempFile) -> OpenBao {
    OpenBao::new(
        reqwest::Client::new(),
        server.uri().parse().unwrap(),
        OpenBaoAuthMethod::TokenFile(token.path().to_path_buf()),
    )
}

fn auth(token: &str, lease_secs: u64) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "auth": { "client_token": token, "lease_duration": lease_secs, "renewable": true }
    }))
}

fn login(jwt: &str) -> wiremock::MockBuilder {
    Mock::given(method("POST"))
        .and(path(format!("/v1/auth/{MOUNT}/login")))
        .and(body_json(json!({ "role": ROLE, "jwt": jwt })))
}

/// A Transit sign endpoint that only accepts `token`, `expect` times.
async fn mount_sign(server: &MockServer, token: &str, expect: u64) {
    let signature = URL_SAFE_NO_PAD.encode([7u8; 64]);
    Mock::given(method("POST"))
        .and(path("/v1/transit/sign/daimyo-seven30"))
        .and(header("X-Vault-Token", token))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": { "signature": format!("vault:v1:{signature}") }
        })))
        .expect(expect)
        .mount(server)
        .await;
}

async fn sign(signer: &TransitSigner) -> String {
    let (kid, raw) = signer
        .sign_es256(&org(), b"header.payload")
        .await
        .expect("sign");
    assert_eq!(raw, [7u8; 64]);
    kid
}

#[tokio::test]
async fn kubernetes_login_then_sign() {
    let server = MockServer::start().await;
    login("sa-jwt")
        .respond_with(auth("s.k8s", 3600))
        .expect(1)
        .mount(&server)
        .await;
    mount_sign(&server, "s.k8s", 2).await;

    let jwt = TempFile::new("sa-jwt\n");
    let signer = TransitSigner::new(kubernetes(&server, &jwt));
    assert_eq!(sign(&signer).await, "1");
    // The client token is reused until its lease is due: one login.
    assert_eq!(sign(&signer).await, "1");
}

#[tokio::test]
async fn kubernetes_lease_near_expiry_is_renewed() {
    let server = MockServer::start().await;
    login("sa-jwt")
        .respond_with(auth("s.k8s", 3))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/auth/token/renew-self"))
        .and(header("X-Vault-Token", "s.k8s"))
        .respond_with(auth("s.k8s", 3))
        .expect(1)
        .mount(&server)
        .await;
    mount_sign(&server, "s.k8s", 2).await;

    let jwt = TempFile::new("sa-jwt");
    let signer = TransitSigner::new(kubernetes(&server, &jwt));
    sign(&signer).await;
    // Past 2/3 of the 3 s lease: the token is renewed, not replaced.
    tokio::time::sleep(Duration::from_millis(2200)).await;
    sign(&signer).await;
}

#[tokio::test]
async fn kubernetes_failed_renewal_logs_in_again() {
    let server = MockServer::start().await;
    login("sa-jwt-1")
        .respond_with(auth("s.first", 3))
        .expect(1)
        .mount(&server)
        .await;
    login("sa-jwt-2")
        .respond_with(auth("s.second", 3600))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/auth/token/renew-self"))
        .respond_with(
            ResponseTemplate::new(403).set_body_json(json!({ "errors": ["permission denied"] })),
        )
        .expect(1)
        .mount(&server)
        .await;
    mount_sign(&server, "s.first", 1).await;
    mount_sign(&server, "s.second", 1).await;

    let jwt = TempFile::new("sa-jwt-1");
    let signer = TransitSigner::new(kubernetes(&server, &jwt));
    sign(&signer).await;
    // The kubelet rotates the projected token; the re-login reads the new one.
    jwt.rewrite("sa-jwt-2");
    tokio::time::sleep(Duration::from_millis(2200)).await;
    sign(&signer).await;
}

#[tokio::test]
async fn token_file_rotation_is_picked_up_without_a_restart() {
    let server = MockServer::start().await;
    mount_sign(&server, "s.one", 1).await;
    mount_sign(&server, "s.two", 1).await;

    let token = TempFile::new("s.one\n");
    let signer = TransitSigner::new(token_file(&server, &token));
    sign(&signer).await;
    token.rewrite("s.two\n");
    sign(&signer).await;
}

#[tokio::test]
async fn token_file_periodic_token_is_renewed_at_half_its_ttl() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/auth/token/lookup-self"))
        .and(header("X-Vault-Token", "s.periodic"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": { "ttl": 2, "renewable": true, "period": 2 }
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/auth/token/renew-self"))
        .and(header("X-Vault-Token", "s.periodic"))
        .respond_with(auth("s.periodic", 2))
        .expect(1)
        .mount(&server)
        .await;

    let token = TempFile::new("s.periodic");
    let bao = token_file(&server, &token);
    let due = bao.maintain().await.expect("a renewal is scheduled");
    assert!(due <= tokio::time::Instant::now() + Duration::from_secs(1));
    // Nothing is due yet: no renewal.
    bao.maintain().await;
    tokio::time::sleep_until(due + Duration::from_millis(50)).await;
    bao.maintain().await;
}

#[tokio::test]
async fn an_error_response_reports_its_status_and_message() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/transit/sign/daimyo-seven30"))
        .respond_with(
            ResponseTemplate::new(403).set_body_json(json!({ "errors": ["permission denied"] })),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/transit/keys/daimyo-seven30"))
        .respond_with(ResponseTemplate::new(503).set_body_string("upstream unavailable"))
        .mount(&server)
        .await;

    let token = TempFile::new("s.revoked");
    let signer = TransitSigner::new(token_file(&server, &token));
    let err = signer
        .sign_es256(&org(), b"header.payload")
        .await
        .expect_err("forbidden");
    assert_eq!(
        err.to_string(),
        "transit request failed: sign with daimyo-seven30: openbao returned 403: permission denied"
    );
    let err = signer.jwks(&org()).await.expect_err("unavailable");
    assert_eq!(
        err.to_string(),
        "transit request failed: read key daimyo-seven30: openbao returned 503: upstream unavailable"
    );
}

#[tokio::test]
async fn kubernetes_login_failure_reports_its_status_and_message() {
    let server = MockServer::start().await;
    login("sa-jwt")
        .respond_with(
            ResponseTemplate::new(403).set_body_json(json!({ "errors": ["permission denied"] })),
        )
        .mount(&server)
        .await;

    let jwt = TempFile::new("sa-jwt");
    let bao = kubernetes(&server, &jwt);
    let err = bao.token().await.expect_err("login refused");
    assert_eq!(err.to_string(), "openbao returned 403: permission denied");
}

#[tokio::test]
async fn the_maintenance_task_logs_in_at_start() {
    let server = MockServer::start().await;
    login("sa-jwt")
        .respond_with(auth("s.k8s", 3600))
        .expect(1)
        .mount(&server)
        .await;

    let jwt = TempFile::new("sa-jwt");
    let bao = kubernetes(&server, &jwt);
    let task = bao.spawn_maintenance();
    tokio::time::sleep(Duration::from_millis(300)).await;
    task.abort();
}

// The first response sends headers but never finishes its body. Later
// connections return a valid login or ordinary API response.
async fn stalled_server(stall_every_request: bool) -> (String, Arc<Semaphore>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}/", listener.local_addr().unwrap());
    let entered = Arc::new(Semaphore::new(0));
    let started = entered.clone();
    let task = tokio::spawn(async move {
        let requests = AtomicUsize::new(0);
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let stall = stall_every_request || requests.fetch_add(1, Ordering::SeqCst) == 0;
            let started = started.clone();
            tokio::spawn(async move {
                let mut request = [0; 4096];
                if stream.read(&mut request).await.unwrap_or(0) == 0 {
                    return;
                }
                if stall {
                    stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
                        .await
                        .unwrap();
                    started.add_permits(1);
                    std::future::pending::<()>().await;
                } else {
                    let body = serde_json::to_string(&json!({
                        "auth": {
                            "client_token": "s.fresh",
                            "lease_duration": 3600,
                            "renewable": true
                        },
                        "data": {}
                    }))
                    .unwrap();
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    stream.write_all(response.as_bytes()).await.unwrap();
                }
            });
        }
    });
    (address, entered, task)
}

// Keep real time for socket setup. Count both requests even if both
// partial responses arrive before the test starts waiting.
async fn wait_for_body(entered: &Semaphore, count: u32) {
    time::timeout(Duration::from_secs(2), entered.acquire_many(count))
        .await
        .expect("server did not reach the stalled body")
        .unwrap()
        .forget();
}

// Only advance an idle runtime once the peer is holding the body open.
// Allow two seconds of the ten-second deadline for the initial handshake.
// The original twelve-second backstop still catches an unbounded request.
async fn at_deadline<T>(request: JoinHandle<T>) -> T {
    time::pause();
    let start = time::Instant::now();
    let result = time::timeout(Duration::from_secs(12), request)
        .await
        .expect("missing operation deadline")
        .unwrap();
    let elapsed = start.elapsed();
    time::resume();
    assert!(elapsed >= Duration::from_secs(8), "operation ended early");
    result
}

#[tokio::test]
async fn stalled_maintenance_body_releases_auth_lock() {
    let (address, entered, server) = stalled_server(false).await;
    let token = TempFile::new("s.periodic");
    let bao = OpenBao::new(
        reqwest::Client::new(),
        address.parse().unwrap(),
        OpenBaoAuthMethod::TokenFile(token.path().to_path_buf()),
    );
    let maintenance = tokio::spawn({
        let bao = bao.clone();
        async move { bao.maintain().await }
    });
    wait_for_body(&entered, 1).await;
    let waiting = tokio::spawn({
        let bao = bao.clone();
        async move { bao.token().await }
    });
    assert!(at_deadline(maintenance).await.is_none());
    assert!(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .unwrap()
            .unwrap()
            .is_ok()
    );
    assert!(bao.get("v1/test").await.is_ok());
    server.abort();
}

#[tokio::test]
async fn stalled_login_times_out_and_next_login_succeeds() {
    let (address, entered, server) = stalled_server(false).await;
    let jwt = TempFile::new("sa-jwt");
    let bao = OpenBao::new(
        reqwest::Client::new(),
        address.parse().unwrap(),
        OpenBaoAuthMethod::Kubernetes {
            mount: MOUNT.to_owned(),
            role: ROLE.to_owned(),
            jwt_file: jwt.path().to_path_buf(),
        },
    );
    let first = tokio::spawn({
        let bao = bao.clone();
        async move { bao.token().await }
    });
    wait_for_body(&entered, 1).await;
    assert!(matches!(
        at_deadline(first).await,
        Err(OpenBaoError::Timeout)
    ));
    assert!(bao.get("v1/test").await.is_ok());
    server.abort();
}

#[tokio::test]
async fn get_and_post_deadlines_include_response_body() {
    let (address, entered, server) = stalled_server(true).await;
    let token = TempFile::new("s.token");
    let bao = OpenBao::new(
        reqwest::Client::new(),
        address.parse().unwrap(),
        OpenBaoAuthMethod::TokenFile(token.path().to_path_buf()),
    );
    let body = json!({"data": "value"});
    let requests =
        tokio::spawn(async move { tokio::join!(bao.get("v1/test"), bao.post("v1/test", &body)) });
    wait_for_body(&entered, 2).await;
    let (get, post) = at_deadline(requests).await;
    assert!(matches!(get, Err(OpenBaoError::Timeout)));
    assert!(matches!(post, Err(OpenBaoError::Timeout)));
    server.abort();
}

#[tokio::test]
async fn expired_token_is_not_used_after_slow_failed_login() {
    let server = MockServer::start().await;
    login("jwt-first")
        .respond_with(auth("s.first", 3))
        .expect(1)
        .mount(&server)
        .await;
    login("jwt-next")
        .respond_with(ResponseTemplate::new(403).set_delay(Duration::from_millis(1200)))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/auth/token/renew-self"))
        .respond_with(ResponseTemplate::new(403))
        .expect(1)
        .mount(&server)
        .await;
    let jwt = TempFile::new("jwt-first");
    let bao = kubernetes(&server, &jwt);
    bao.token().await.unwrap();
    jwt.rewrite("jwt-next");
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert!(matches!(
        bao.token().await,
        Err(OpenBaoError::Status { status: 403, .. })
    ));
}
