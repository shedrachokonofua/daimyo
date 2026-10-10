//! `OpenBaoKv` against a wiremock OpenBao KV v2 (Q1).

use std::io::Write;

use daimyo_broker::OpenBaoKv;
use daimyo_broker::SecretStore;
use daimyo_identity::{OpenBao, OpenBaoAuthMethod};
use serde_json::json;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Writes `token` to a temp file and returns its path.
fn token_file(token: &str) -> tempfile_path::TempPath {
    let mut file = tempfile_path::NamedTempFile::new().expect("temp file");
    write!(file, "{token}").expect("write token");
    file.into_temp_path()
}

/// A KV reader on mount `secret` authenticating with the token in `token`.
fn kv(server: &MockServer, token: &tempfile_path::TempPath) -> OpenBaoKv {
    let bao = OpenBao::new(
        reqwest::Client::new(),
        server.uri().parse().unwrap(),
        OpenBaoAuthMethod::TokenFile(token.as_ref().to_path_buf()),
    );
    OpenBaoKv::new(bao, "secret")
}

#[tokio::test]
async fn openbao_reads_a_kv_v2_secret_with_the_token_from_a_file() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/secret/data/orgs/seven30/gitlab"))
        .and(header("X-Vault-Token", "s.token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": { "data": { "token": "glpat-from-bao", "issues": "issues-token" } }
        })))
        .mount(&server)
        .await;

    let token = token_file("s.token\n");
    let bao = kv(&server, &token);

    let value = bao
        .read("orgs/seven30/gitlab", "token")
        .await
        .expect("read");
    assert_eq!(value.expose(), "glpat-from-bao");
    assert!(
        !format!("{bao:?}").contains("s.token"),
        "debug must not leak the token"
    );
    assert_eq!(format!("{value:?}"), "***");
}

#[tokio::test]
async fn openbao_reports_a_missing_key_without_the_secret() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/secret/data/orgs/seven30/gitlab"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": { "data": { "token": "glpat-from-bao" } }
        })))
        .mount(&server)
        .await;

    let token = token_file("s.token");
    let bao = kv(&server, &token);

    let err = bao
        .read("/orgs/seven30/gitlab/", "absent")
        .await
        .expect_err("missing key");
    let rendered = err.to_string();
    assert!(rendered.contains("absent"), "{rendered}");
    assert!(
        !rendered.contains("glpat"),
        "the error must not carry secret values: {rendered}"
    );
}

#[tokio::test]
async fn openbao_reports_the_status_and_message_of_an_error_response() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(403).set_body_json(json!({ "errors": ["permission denied"] })),
        )
        .mount(&server)
        .await;

    let token = token_file("s.token");
    let bao = kv(&server, &token);
    let err = bao
        .read("orgs/seven30/gitlab", "token")
        .await
        .expect_err("forbidden");
    assert_eq!(
        err.to_string(),
        "reading secret orgs/seven30/gitlab key token: openbao returned 403: permission denied"
    );
}

#[tokio::test]
async fn openbao_rejects_an_empty_token_file() {
    let server = MockServer::start().await;
    let token = token_file("   ");
    let bao = kv(&server, &token);
    let err = bao
        .read("orgs/seven30/gitlab", "token")
        .await
        .expect_err("empty token");
    assert!(err.to_string().contains("empty"), "{err}");
}

/// A tiny stand-in so the test does not take a `tempfile` dependency.
mod tempfile_path {
    use std::path::{Path, PathBuf};

    pub struct NamedTempFile {
        path: PathBuf,
        file: std::fs::File,
    }

    pub struct TempPath(PathBuf);

    impl NamedTempFile {
        pub fn new() -> std::io::Result<Self> {
            let path = std::env::temp_dir().join(format!(
                "daimyo-bao-{}",
                daimyo_types::ids::TaskId::generate()
            ));
            let file = std::fs::File::create(&path)?;
            Ok(Self { path, file })
        }

        pub fn into_temp_path(self) -> TempPath {
            TempPath(self.path)
        }
    }

    impl std::io::Write for NamedTempFile {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            std::io::Write::write(&mut self.file, buf)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            std::io::Write::flush(&mut self.file)
        }
    }

    impl TempPath {
        pub fn as_ref(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempPath {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
}
