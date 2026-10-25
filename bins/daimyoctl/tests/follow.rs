//! `Client::follow` survives a server restart mid-stream (§8.4): a severed
//! SSE stream or a 5xx while the replica restarts resumes from the last
//! event id until the terminal frame, and a 4xx fails at once.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::json;

use daimyoctl::client::{Client, ClientConfig, task_frame_is_terminal};

#[derive(Deserialize)]
struct After {
    after: Option<i64>,
}

/// Every `after` the mock was asked for, in order.
type Requests = Arc<Mutex<Vec<Option<i64>>>>;

fn frame(id: i64, state: &str) -> String {
    let data = json!({"type": "daimyo.task.state.v1", "data": {"state": state}});
    format!("id: {id}\nevent: daimyo.task.state.v1\ndata: {data}\n\n")
}

/// First request: two frames, then the stream ends as if the replica died.
/// Second: 503 while the replica restarts. Third: the terminal frame.
async fn events(State(requests): State<Requests>, Query(query): Query<After>) -> impl IntoResponse {
    let attempt = {
        let mut requests = requests.lock();
        requests.push(query.after);
        requests.len()
    };
    match attempt {
        1 => (StatusCode::OK, frame(1, "admitted") + &frame(2, "running")),
        2 => (StatusCode::SERVICE_UNAVAILABLE, "restarting".to_owned()),
        _ => (StatusCode::OK, frame(3, "succeeded")),
    }
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://{address}")
}

fn client(server: String) -> Client {
    Client::new(ClientConfig {
        server,
        token: Some("token".to_owned()),
        config_dir: None,
    })
    .unwrap()
}

#[tokio::test]
async fn follow_resumes_after_a_severed_stream_and_a_5xx_without_repeating_events() {
    let requests = Requests::default();
    let app = Router::new()
        .route("/v1/tasks/{id}/events", get(events))
        .with_state(requests.clone());
    let client = client(serve(app).await);

    let mut seen = Vec::new();
    client
        .follow("/v1/tasks/r1/events", None, |id, event_type, data| {
            seen.push(id);
            task_frame_is_terminal(event_type, data)
        })
        .await
        .unwrap();

    assert_eq!(seen, vec![1, 2, 3]);
    assert_eq!(*requests.lock(), vec![None, Some(2), Some(2)]);
}

#[tokio::test]
async fn follow_fails_at_once_on_a_client_error() {
    let app = Router::new().route(
        "/v1/tasks/{id}/events",
        get(|| async { (StatusCode::NOT_FOUND, "no such task") }),
    );
    let client = client(serve(app).await);

    let error = client
        .follow("/v1/tasks/missing/events", None, |_, _, _| false)
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("404"), "{error:#}");
}
