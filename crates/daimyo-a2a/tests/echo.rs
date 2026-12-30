//! Round-trips against the in-process echo agent.

use std::time::Duration;

use daimyo_a2a::testing::EchoAgent;
use daimyo_a2a::{A2aClient, A2aError, StreamItem, Terminal};
use daimyo_types::contract::{AgentEvent, TaskContext, TaskMessage};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use futures::StreamExt;
use serde_json::{Value, json};

fn message(input: Value) -> TaskMessage {
    TaskMessage {
        operation: OperationName::new("say").unwrap(),
        input,
        task: TaskContext {
            id: TaskId::generate(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("echo").unwrap(),
            revision: RevisionId::from_number(1).unwrap(),
            config_version: 1,
            deadline: chrono::Utc::now() + chrono::TimeDelta::minutes(5),
            trigger: TriggerInfo {
                kind: TriggerKind::Api,
                by: "user:test".to_owned(),
                workflow_run_id: None,
            },
            session: None,
            resume: None,
            model: None,
            reasoning_effort: None,
            attribution: std::collections::BTreeMap::new(),
        },
    }
}

fn client(base: &url::Url) -> A2aClient {
    A2aClient::new(reqwest::Client::new(), base.clone())
}

async fn collect(mut stream: daimyo_a2a::A2aStream) -> Result<Vec<StreamItem>, A2aError> {
    let mut items = Vec::new();
    while let Some(item) = stream.next().await {
        items.push(item?);
    }
    Ok(items)
}

#[tokio::test]
async fn stream_yields_started_event_and_result() {
    let base = EchoAgent::spawn().await.unwrap();
    let agent = client(&base);
    assert!(agent.ready().await.unwrap());
    let card = agent.card().await.unwrap();
    assert_eq!(card.protocol_version, "0.3.0");
    assert!(card.skills.iter().any(|skill| skill.id == "say"));

    let input = json!({"opportunity": "0550"});
    let items = collect(agent.message_stream(&message(input.clone())).await.unwrap())
        .await
        .unwrap();

    assert!(matches!(&items[0], StreamItem::Started { task_id } if !task_id.is_empty()));
    assert!(items.iter().any(
        |item| matches!(item, StreamItem::Event(AgentEvent::Text { text, .. }) if text == "echo")
    ));
    match items.last() {
        Some(StreamItem::Terminal(Terminal::Result(result))) => {
            assert_eq!(result, &json!({"echo": input}))
        }
        other => panic!("expected a result terminal, got {other:?}"),
    }

    let StreamItem::Started { task_id } = &items[0] else {
        unreachable!()
    };
    let task = agent.get(task_id).await.unwrap();
    assert_eq!(task.status.state, daimyo_a2a::TaskState::Completed);
}

#[tokio::test]
async fn cancel_mid_stream_yields_canceled() {
    let base = EchoAgent::spawn().await.unwrap();
    let agent = client(&base);
    let mut stream = agent
        .message_stream(&message(json!({"sleepMs": 5_000})))
        .await
        .unwrap();

    let StreamItem::Started { task_id } = stream.next().await.unwrap().unwrap() else {
        panic!("first item must be Started");
    };
    let _ = stream.next().await.unwrap().unwrap();
    agent.cancel(&task_id).await.unwrap();

    let terminal = tokio::time::timeout(Duration::from_secs(5), async {
        let mut terminal = None;
        while let Some(item) = stream.next().await {
            if let StreamItem::Terminal(value) = item.unwrap() {
                terminal = Some(value);
            }
        }
        terminal
    })
    .await
    .expect("cancel did not finish the stream");
    assert_eq!(terminal, Some(Terminal::Canceled));
    assert_eq!(
        agent.get(&task_id).await.unwrap().status.state,
        daimyo_a2a::TaskState::Canceled
    );
}

#[tokio::test]
async fn resubscribe_after_disconnect_resumes() {
    let base = EchoAgent::spawn().await.unwrap();
    let agent = client(&base);
    let mut stream = agent
        .message_stream(&message(json!({"sleepMs": 600})))
        .await
        .unwrap();

    let StreamItem::Started { task_id } = stream.next().await.unwrap().unwrap() else {
        panic!("first item must be Started");
    };
    assert!(matches!(
        stream.next().await.unwrap().unwrap(),
        StreamItem::Event(_)
    ));
    drop(stream);

    let items = collect(agent.resubscribe(&task_id).await.unwrap())
        .await
        .unwrap();
    assert!(matches!(&items[0], StreamItem::Started { task_id: id } if id == &task_id));
    match items.last() {
        Some(StreamItem::Terminal(Terminal::Result(result))) => {
            assert_eq!(result["echo"]["sleepMs"], 600);
        }
        other => panic!("expected the result after resubscribe, got {other:?}"),
    }
}

#[tokio::test]
async fn malformed_event_is_an_error() {
    use axum::Router;
    use axum::response::sse::{Event, Sse};
    use axum::routing::post;
    use futures::stream;

    let app = Router::new().route(
        "/",
        post(|| async {
            let frames = stream::iter([Ok::<_, std::convert::Infallible>(
                Event::default().data("{\"not\": \"json-rpc\"}"),
            )]);
            Sse::new(frames)
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });

    let agent = client(&format!("http://127.0.0.1:{port}").parse().unwrap());
    let items: Vec<_> = agent
        .message_stream(&message(json!({})))
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(items.len(), 1);
    assert!(
        matches!(&items[0], Err(A2aError::Malformed(_))),
        "got {:?}",
        items[0]
    );
}

#[tokio::test]
async fn malformed_event_preserves_following_progress_and_terminal() {
    use axum::Router;
    use axum::response::sse::{Event, Sse};
    use axum::routing::post;
    use futures::stream;

    let app = Router::new().route(
        "/",
        post(|| async {
            let opening = json!({"jsonrpc": "2.0", "id": 1, "result": {
                "kind": "task", "id": "task-1", "contextId": "ctx",
                "status": {"state": "submitted"}
            }});
            let status = |state: &str, data: serde_json::Value, terminal: bool| {
                json!({
                    "jsonrpc": "2.0", "id": 1, "result": {
                        "kind": "status-update", "taskId": "task-1", "contextId": "ctx",
                        "final": terminal, "status": {"state": state, "message": {
                            "kind": "message", "messageId": "msg-1", "role": "agent",
                            "parts": [{"kind": "data", "data": data}]
                        }}
                    }
                })
            };
            let frames = [
                opening.to_string(),
                "{not-json".to_owned(),
                status("working", json!({"type": "text", "text": "after"}), false).to_string(),
                json!({"jsonrpc": "2.0", "id": 1}).to_string(),
                status("completed", json!({"result": {"ok": true}}), true).to_string(),
            ];
            Sse::new(stream::iter(frames.map(|data| {
                Ok::<_, std::convert::Infallible>(Event::default().data(data))
            })))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let agent = client(&format!("http://127.0.0.1:{port}").parse().unwrap());
    let items: Vec<_> = agent
        .message_stream(&message(json!({})))
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(items.len(), 5);
    assert!(matches!(&items[0], Ok(StreamItem::Started { task_id }) if task_id == "task-1"));
    assert!(matches!(&items[1], Err(A2aError::Malformed(_))));
    assert!(matches!(&items[2], Ok(StreamItem::Event(_))));
    assert!(matches!(&items[3], Err(A2aError::Malformed(_))));
    assert!(
        matches!(&items[4], Ok(StreamItem::Terminal(Terminal::Result(result))) if result == &json!({"ok": true}))
    );
}

/// The byte stream behind a response body errors mid-transfer (the
/// production shape: reqwest's `error decoding response body` while the
/// pod was gone): the stream surfaces it as a transport failure, not a
/// malformed event supervisors would skip and keep reading past. This
/// drives the real reqwest body: a raw server sends one whole event,
/// promises more bytes than it delivers, then closes.
#[tokio::test]
async fn a_body_error_mid_transfer_is_transport_not_malformed() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (release, received) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        // Read the request headers, then answer and truncate the body.
        let mut request = Vec::new();
        let mut byte = [0_u8; 1];
        while !request.ends_with(b"\r\n\r\n") {
            use tokio::io::AsyncReadExt;
            if socket.read(&mut byte).await.unwrap_or(0) == 0 {
                return;
            }
            request.push(byte[0]);
        }
        let opening = json!({"jsonrpc": "2.0", "id": 1, "result": {
            "kind": "task", "id": "task-1", "contextId": "ctx",
            "status": {"state": "submitted"}
        }});
        let frame = format!("event: message\ndata: {opening}\n\n");
        let head = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\n\r\n",
            frame.len() + 64
        );
        socket.write_all(head.as_bytes()).await.ok();
        socket.write_all(frame.as_bytes()).await.ok();
        // Wait until the client consumes the first event before truncating,
        // so the HTTP decoder cannot reject its body chunk along with EOF.
        let _ = received.await;
        // The socket closes here with 64 promised bytes undelivered.
    });
    let agent = client(&format!("http://127.0.0.1:{port}").parse().unwrap());
    let mut stream = agent.message_stream(&message(json!({}))).await.unwrap();
    let first = stream.next().await.expect("the opening event");
    release.send(()).unwrap();
    let mut items = vec![first];
    items.extend(stream.collect::<Vec<_>>().await);
    assert!(
        matches!(&items[0], Ok(StreamItem::Started { task_id }) if task_id == "task-1"),
        "got {:?}",
        items[0]
    );
    assert!(
        items
            .iter()
            .any(|item| matches!(item, Err(A2aError::Transport(_)))),
        "a mid-transfer body error must be Transport, got {items:?}"
    );
    assert!(
        !items
            .iter()
            .any(|item| matches!(item, Err(A2aError::Malformed(_)))),
        "a mid-transfer body error must not be Malformed, got {items:?}"
    );
}

/// A stream that ends inside an event (a pod deleted mid-write) is a
/// transport failure too, for the same reason.
#[tokio::test]
async fn a_stream_ending_inside_an_event_is_transport_not_malformed() {
    use axum::Router;
    use axum::body::Body;
    use axum::routing::post;

    let app = Router::new().route(
        "/",
        post(|| async {
            let opening = json!({"jsonrpc": "2.0", "id": 1, "result": {
                "kind": "task", "id": "task-1", "contextId": "ctx",
                "status": {"state": "submitted"}
            }});
            let frames = futures::stream::iter([Ok::<_, std::convert::Infallible>(format!(
                "event: message\ndata: {opening}\n\ndata: {{\"partial\":"
            ))]);
            axum::response::Response::builder()
                .header(axum::http::header::CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(frames))
                .unwrap()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let agent = client(&format!("http://127.0.0.1:{port}").parse().unwrap());
    let items: Vec<_> = agent
        .message_stream(&message(json!({})))
        .await
        .unwrap()
        .collect()
        .await;
    assert!(
        matches!(&items[0], Ok(StreamItem::Started { task_id }) if task_id == "task-1"),
        "got {:?}",
        items[0]
    );
    assert!(
        matches!(items.last(), Some(Err(A2aError::Transport(_)))),
        "a stream ending inside an event must be Transport, got {items:?}"
    );
}

/// An agent that refuses `message/stream` with a plain JSON-RPC error (an
/// operation it does not implement) reports its own verdict: the client
/// surfaces it as [`A2aError::Rpc`] with the agent's message, not as a
/// framing failure.
#[tokio::test]
async fn a_json_rpc_error_answer_to_the_stream_is_an_rpc_error() {
    use axum::Router;
    use axum::routing::post;

    let app = Router::new().route(
        "/",
        post(|| async {
            axum::Json(json!({
                "jsonrpc": "2.0",
                "id": "1",
                "error": {"code": -32601, "message": "unknown operation explode"},
            }))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });

    let agent = client(&format!("http://127.0.0.1:{port}").parse().unwrap());
    let Err(error) = agent.message_stream(&message(json!({}))).await else {
        panic!("a JSON-RPC error answer opens no stream");
    };
    assert!(
        matches!(&error, A2aError::Rpc { code: -32601, message } if message == "unknown operation explode"),
        "got {error:?}"
    );
}

/// A task stream outlives the unary timeout: the engine's client once had a
/// 30 s total timeout that cut every longer task (it went `lost`).
#[tokio::test]
async fn stream_is_not_bounded_by_the_unary_timeout() {
    let base = EchoAgent::spawn().await.unwrap();
    let agent = A2aClient::new(daimyo_a2a::agent_http_client().unwrap(), base.clone())
        .with_unary_timeout(Duration::from_millis(300));
    let items = collect(
        agent
            .message_stream(&message(json!({"sleepMs": 1200})))
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            items.last(),
            Some(StreamItem::Terminal(Terminal::Result(_)))
        ),
        "{items:?}"
    );
}

/// Unary calls still give up: an agent that accepts and never answers.
#[tokio::test]
async fn unary_calls_time_out() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base: url::Url = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let agent = A2aClient::new(daimyo_a2a::agent_http_client().unwrap(), base)
        .with_unary_timeout(Duration::from_millis(200));
    let started = std::time::Instant::now();
    assert!(agent.card().await.is_err());
    assert!(started.elapsed() < Duration::from_secs(5));
}
