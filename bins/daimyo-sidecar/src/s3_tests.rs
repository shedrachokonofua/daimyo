//! The `s3` grant proxy against the dev S3 (§11c.2): copy sources and both
//! addressing styles.
//!
//! `DAIMYO_TEST_S3_URL` (default `http://localhost:9000`) and the dev bucket
//! `daimyo-dev` must be reachable, as for `journal_tests`. Each test works
//! under its own `tasks/s3-<ulid>/` prefix, so they do not collide.
use bytes::Bytes;
use daimyo_archive::{DEFAULT_PRESIGN_TTL, ObjectStores, SessionWorkspace, StorageConfig};
use daimyo_types::contract::ports;
use daimyo_types::crd::{S3Access, S3Prefix};
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use http::{HeaderValue, Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;

use crate::bin_tests::start;

/// The dev bucket the S3 tests use.
const BUCKET: &str = "daimyo-dev";

/// A grants file with one `s3` grant over `prefixes` of the dev bucket.
fn grants(prefixes: Vec<S3Prefix>) -> GrantsFile {
    let storage = StorageConfig::from_env();
    GrantsFile::new(
        "01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
        vec![IssuedGrant::S3 {
            name: "objects".into(),
            endpoint: storage.endpoint.parse().unwrap(),
            bucket: BUCKET.into(),
            region: storage.region,
            prefixes,
            access_key_id: storage.access_key_id,
            secret_access_key: SecretString::new(storage.secret_access_key),
        }],
    )
}

/// A fresh task prefix in the dev bucket, with a trailing slash.
fn prefix() -> String {
    format!("tasks/s3-{}/", ulid::Ulid::generate())
}

/// A write grant over `prefix`.
fn writes(prefix: &str) -> S3Prefix {
    S3Prefix {
        prefix: prefix.to_owned(),
        access: S3Access::Write,
    }
}

fn client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

/// One request to the sidecar's s3 port, with an optional `Host` header.
async fn send(
    method: Method,
    path: &str,
    host: Option<&str>,
    headers: &[(&str, &str)],
    body: &'static [u8],
) -> (StatusCode, http::HeaderMap, Bytes) {
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("http://127.0.0.1:{}{path}", ports::S3));
    if let Some(host) = host {
        builder = builder.header(header::HOST, host);
    }
    for (name, value) in headers {
        builder = builder.header(*name, HeaderValue::from_str(value).unwrap());
    }
    let request = builder
        .body(Full::new(Bytes::from_static(body)))
        .expect("the request is valid");
    let response = client()
        .request(request)
        .await
        .expect("the sidecar answers");
    let status = response.status();
    let headers = response.headers().clone();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, headers, body)
}

/// Writes `key` in the dev bucket through a presigned PUT, outside the sidecar.
async fn seed(key: &str, bytes: &'static [u8]) {
    let url = SessionWorkspace::new(ObjectStores::new(&StorageConfig::from_env()))
        .presign_key(BUCKET, key, DEFAULT_PRESIGN_TTL, Method::PUT)
        .await
        .expect("the key presigns");
    let response = reqwest::Client::new()
        .put(url)
        .body(bytes)
        .send()
        .await
        .expect("the seed PUT is sent");
    assert!(response.status().is_success(), "{}", response.status());
}

#[tokio::test]
async fn a_copy_within_the_grant_lands_with_the_source_bytes() {
    let prefix = prefix();
    seed(&format!("{prefix}src.txt"), b"copy me").await;
    let (shutdown, handle, _server) = start(grants(vec![writes(&prefix)])).await;
    let source = format!("/{BUCKET}/{prefix}src.txt");
    let (status, _, body) = send(
        Method::PUT,
        &format!("/{BUCKET}/{prefix}dst.txt"),
        None,
        &[("x-amz-copy-source", source.as_str())],
        b"",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert!(
        String::from_utf8_lossy(&body).contains("CopyObjectResult"),
        "a copy answers with its result"
    );
    let (status, _, bytes) = send(
        Method::GET,
        &format!("/{BUCKET}/{prefix}dst.txt"),
        None,
        &[],
        b"",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&bytes[..], b"copy me", "the copy holds the source's bytes");
    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn a_copy_keeps_the_metadata_its_directive_names() {
    let prefix = prefix();
    seed(&format!("{prefix}src.txt"), b"with metadata").await;
    let (shutdown, handle, _server) = start(grants(vec![writes(&prefix)])).await;
    let source = format!("/{BUCKET}/{prefix}src.txt");
    let (status, _, body) = send(
        Method::PUT,
        &format!("/{BUCKET}/{prefix}dst.txt"),
        None,
        &[
            ("x-amz-copy-source", source.as_str()),
            ("x-amz-metadata-directive", "REPLACE"),
            ("x-amz-meta-note", "from-copy"),
        ],
        b"",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let (status, headers, bytes) = send(
        Method::GET,
        &format!("/{BUCKET}/{prefix}dst.txt"),
        None,
        &[],
        b"",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&bytes[..], b"with metadata");
    assert_eq!(
        headers.get("x-amz-meta-note").map(HeaderValue::as_bytes),
        Some(&b"from-copy"[..]),
        "the replaced metadata is stored"
    );
    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn a_copy_from_a_foreign_prefix_is_refused_and_copies_nothing() {
    let prefix = prefix();
    // The source sits under `users/`, which the grant does not name.
    let foreign = format!("users/s3-{}/secret.txt", ulid::Ulid::generate());
    seed(&foreign, b"not yours").await;
    let (shutdown, handle, _server) = start(grants(vec![writes(&prefix)])).await;
    let source = format!("/{BUCKET}/{foreign}");
    let (status, _, _) = send(
        Method::PUT,
        &format!("/{BUCKET}/{prefix}dst.txt"),
        None,
        &[("x-amz-copy-source", source.as_str())],
        b"",
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, _) = send(
        Method::GET,
        &format!("/{BUCKET}/{prefix}dst.txt"),
        None,
        &[],
        b"",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "the refused copy wrote no destination object"
    );
    shutdown.cancel();
    handle.join().unwrap();
}

#[tokio::test]
async fn both_addressing_styles_reach_the_bucket() {
    let prefix = prefix();
    let host = format!("{BUCKET}.s3.local");
    let (shutdown, handle, _server) = start(grants(vec![writes(&prefix)])).await;
    // Virtual-hosted: the bucket is in the Host, the path is the key.
    let (status, _, body) = send(
        Method::PUT,
        &format!("/{prefix}virtual.txt"),
        Some(&host),
        &[],
        b"virtual",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    // Path-style: the bucket is the first path segment.
    let (status, _, body) = send(
        Method::PUT,
        &format!("/{BUCKET}/{prefix}path.txt"),
        None,
        &[],
        b"path",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    // Each object reads back in either style.
    for (key, expected) in [("virtual.txt", "virtual"), ("path.txt", "path")] {
        let (status, _, bytes) = send(
            Method::GET,
            &format!("/{BUCKET}/{prefix}{key}"),
            None,
            &[],
            b"",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{key} by path");
        assert_eq!(&bytes[..], expected.as_bytes());
        let (status, _, bytes) = send(
            Method::GET,
            &format!("/{prefix}{key}"),
            Some(&host),
            &[],
            b"",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{key} virtual-hosted");
        assert_eq!(&bytes[..], expected.as_bytes());
    }
    // A Host that names another bucket is refused, whatever the path says.
    let (status, _, _) = send(
        Method::GET,
        &format!("/{prefix}virtual.txt"),
        Some("daimyo-other.s3.local"),
        &[],
        b"",
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    shutdown.cancel();
    handle.join().unwrap();
}
