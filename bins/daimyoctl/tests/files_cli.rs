//! `daimyoctl files put` against a mock API that also plays the bucket: the
//! completion targets the key itself, with no empty segment before
//! `:complete`, and a failed upload removes the row it registered
//! (§11c.2, campaign 2 H2-07).

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use daimyoctl::FilesAction;
use daimyoctl::client::{Client, ClientConfig};
use daimyoctl::commands::files;
use daimyoctl::output::Format;
use serde_json::json;

const KEY: &str = "users/shdrch/01JX-upload.txt";

/// What the mock saw, and whether its bucket refuses the upload.
struct Mock {
    base: String,
    fail_put: bool,
    calls: parking_lot::Mutex<Vec<String>>,
    registrations: parking_lot::Mutex<Vec<String>>,
}

/// Serves the registration, the bucket PUT, the completion and the removal.
async fn serve(State(mock): State<Arc<Mock>>, method: Method, uri: Uri, body: Bytes) -> Response {
    let path = uri.path().to_owned();
    mock.calls.lock().push(format!("{method} {path}"));
    match (method.as_str(), path.as_str()) {
        ("POST", "/v1/orgs/qa/files") => {
            mock.registrations
                .lock()
                .push(String::from_utf8_lossy(&body).into_owned());
            Json(json!({
                "key": KEY,
                "url": format!("{}/bucket/{KEY}", mock.base),
                "expiresAt": "2026-10-11T07:00:00Z",
            }))
            .into_response()
        }
        ("PUT", path) if path.starts_with("/bucket/") => {
            if mock.fail_put {
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            } else {
                StatusCode::OK.into_response()
            }
        }
        ("POST", path) if path.ends_with(":complete") => StatusCode::NO_CONTENT.into_response(),
        ("DELETE", _) => StatusCode::NO_CONTENT.into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

/// Starts the mock on a free port and returns the API base and the mock.
async fn mock_api(fail_put: bool) -> (String, Arc<Mock>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the mock binds");
    let address: SocketAddr = listener.local_addr().expect("local address");
    let base = format!("http://{address}");
    let mock = Arc::new(Mock {
        base: base.clone(),
        fail_put,
        calls: parking_lot::Mutex::new(Vec::new()),
        registrations: parking_lot::Mutex::new(Vec::new()),
    });
    let app = Router::new().fallback(serve).with_state(Arc::clone(&mock));
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    (base, mock)
}

/// A local file with `bytes` to upload.
fn upload_file(bytes: &[u8]) -> String {
    let path = std::env::temp_dir().join(format!("daimyoctl-files-{}", ulid::Ulid::generate()));
    std::fs::write(&path, bytes).expect("the upload file is written");
    path.to_string_lossy().into_owned()
}

fn put(path: String) -> FilesAction {
    FilesAction::Put {
        org: Some("qa".to_owned()),
        key: Some(KEY.to_owned()),
        project: Some("qa".to_owned()),
        content_type: None,
        path,
    }
}

#[tokio::test]
async fn put_completes_the_key_without_an_empty_segment() {
    let (server, mock) = mock_api(false).await;
    let client = Client::new(ClientConfig {
        server,
        token: Some("token".to_owned()),
        config_dir: None,
    })
    .expect("client builds");
    files(
        &client,
        put(upload_file(b"h2 file body")),
        None,
        Format::default(),
    )
    .await
    .expect("the upload completes");
    let calls = mock.calls.lock().clone();
    assert!(
        calls.contains(&format!("POST /v1/orgs/qa/files/{KEY}:complete")),
        "the completion names the key: {calls:?}"
    );
    assert!(
        calls.iter().all(|call| !call.contains("/:complete")),
        "no segment precedes :complete: {calls:?}"
    );
    let registration: serde_json::Value =
        serde_json::from_str(&mock.registrations.lock()[0]).expect("a JSON body");
    assert_eq!(registration["sizeBytes"], json!(12), "the size is declared");
}

#[tokio::test]
async fn a_failed_upload_removes_the_row_it_registered() {
    let (server, mock) = mock_api(true).await;
    let client = Client::new(ClientConfig {
        server,
        token: Some("token".to_owned()),
        config_dir: None,
    })
    .expect("client builds");
    let error = files(
        &client,
        put(upload_file(b"h2 file body")),
        None,
        Format::default(),
    )
    .await
    .expect_err("the bucket refuses the upload");
    let message = format!("{error:#}");
    assert!(message.contains("was removed"), "{message}");
    let calls = mock.calls.lock().clone();
    assert!(
        calls.contains(&format!("DELETE /v1/orgs/qa/files/{KEY}")),
        "the registration is removed: {calls:?}"
    );
    assert!(
        calls.iter().all(|call| !call.contains(":complete")),
        "a row whose bytes did not arrive is never completed: {calls:?}"
    );
}
