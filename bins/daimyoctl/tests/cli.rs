//! CLI command tests (M5 Task D): argument parsing for every §14.4
//! subcommand, `eval compare` fixtures, and an end-to-end `eval compare`
//! against a mock API server, plus `workflows start` against the §14.1
//! start-a-workflow-run route.
//!
//! The mock serves the two `GET` routes `compare` issues
//! (`/v1/workflow-runs/{id}`, `/v1/orgs/{org}/agents/{agent}`) with the
//! evaluate workflow's output shape and the agent document shape the real
//! API returns.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::routing::get;
use axum::{Json, Router};
use clap::Parser;
use serde_json::{Value, json};

use daimyoctl::client::{Client, ClientConfig};
use daimyoctl::output::Format;
use daimyoctl::{
    ApprovalsAction, Cli, Command, SandboxAction, TasksAction, WorkflowsAction,
};

/// Parses `args` as a `daimyoctl` invocation.
fn parse(args: &[&str]) -> Cli {
    let mut argv = vec!["daimyoctl"];
    argv.extend_from_slice(args);
    Cli::try_parse_from(argv).expect("the arguments parse")
}

#[test]
fn every_section_14_4_subcommand_parses() {
    // The subcommand `--org` overrides the (absent) global.
    let cli = parse(&["agents", "ls", "--org", "seven30"]);
    let Command::Agents {
        action: daimyoctl::AgentsAction::Ls { org },
    } = cli.command
    else {
        panic!("expected agents ls");
    };
    assert_eq!(org.as_deref(), Some("seven30"));
    assert_eq!(
        daimyoctl::resolve_org(org, cli.org.as_deref()).unwrap(),
        "seven30"
    );

    let cli = parse(&["agents", "get", "marrow"]);
    assert!(matches!(cli.command, Command::Agents { .. }));

    let cli = parse(&[
        "run",
        "seven30/marrow/marrow.say",
        "-f",
        "input.json",
        "--follow",
        "--endpoint",
        "canary",
    ]);
    let Command::Run {
        target,
        follow,
        endpoint,
        ..
    } = cli.command
    else {
        panic!("expected run");
    };
    assert_eq!(target, "seven30/marrow/marrow.say");
    assert!(follow);
    assert_eq!(endpoint.as_deref(), Some("canary"));

    let cli = parse(&["tasks", "ls", "--org", "seven30", "--state", "succeeded"]);
    assert!(matches!(
        cli.command,
        Command::Tasks {
            action: TasksAction::Ls { .. }
        }
    ));

    for args in [
        vec!["tasks", "get", "01J9Z8GYB2M3N4P5Q6R7S8T9V0"],
        vec![
            "tasks",
            "events",
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "--after",
            "3",
        ],
        vec!["tasks", "cancel", "01J9Z8GYB2M3N4P5Q6R7S8T9V0"],
        vec![
            "workflows",
            "start",
            "seven30/marrow/evaluate",
            "-f",
            "in.json",
        ],
        vec!["workflows", "get", "01J9Z8GYB2M3N4P5Q6R7S8T9V0"],
        vec!["workflows", "events", "01J9Z8GYB2M3N4P5Q6R7S8T9V0"],
        vec!["workflows", "cancel", "01J9Z8GYB2M3N4P5Q6R7S8T9V0"],
        vec!["approvals", "ls", "--org", "seven30"],
        vec![
            "approvals",
            "resolve",
            "approval-1",
            "--decision",
            "accept",
            "--values",
            "{}",
        ],
        vec!["sandbox", "create", "--org", "seven30", "--class", "shell"],
        vec!["sandbox", "exec", "sb-1", "--", "echo", "hi"],
        vec![
            "sandbox",
            "cp",
            "--recursive",
            "sb-1:/workspace/out",
            "./out",
        ],
        vec!["sandbox", "rm", "sb-1"],
        vec!["conformance", "registry.example/echo@sha256:4f"],
        vec!["eval", "compare", "01J9Z8GYB2M3N4P5Q6R7S8T9V0"],
        vec![
            "login",
            "--issuer",
            "https://issuer.test",
            "--client-id",
            "daimyo",
        ],
    ] {
        let _ = parse(&args);
    }
}

#[test]
fn global_org_falls_back_and_overrides() {
    let cli = parse(&["--org", "seven30", "approvals", "ls"]);
    assert_eq!(cli.org.as_deref(), Some("seven30"));
    let Command::Approvals {
        action: ApprovalsAction::Ls { org, .. },
    } = cli.command
    else {
        panic!("expected approvals ls");
    };
    // A clap `global = true` flag set before the subcommand is visible
    // inside it: `approvals ls` sees `--org seven30` too.
    assert_eq!(org.as_deref(), Some("seven30"));
    assert_eq!(
        daimyoctl::resolve_org(org, cli.org.as_deref()).unwrap(),
        "seven30"
    );

    let cli = parse(&["--org", "seven30", "tasks", "ls", "--org", "other"]);
    let Command::Tasks {
        action: TasksAction::Ls { org, .. },
    } = cli.command
    else {
        panic!("expected tasks ls");
    };
    assert_eq!(
        daimyoctl::resolve_org(org, cli.org.as_deref()).unwrap(),
        "other"
    );

    assert!(daimyoctl::resolve_org(None, None).is_err());
}

#[test]
fn sandbox_create_reads_the_global_org() {
    let cli = parse(&["--org", "seven30", "sandbox", "create", "--class", "shell"]);
    let Command::Sandbox {
        action: SandboxAction::Create { org, .. },
    } = cli.command
    else {
        panic!("expected sandbox create");
    };
    assert_eq!(
        daimyoctl::resolve_org(org, cli.org.as_deref()).unwrap(),
        "seven30"
    );
}

#[test]
fn output_format_selects_table_or_json() {
    assert_eq!(
        parse(&["-o", "json", "tasks", "ls", "--org", "o"]).output,
        "json"
    );
    assert_eq!(parse(&["tasks", "ls", "--org", "o"]).output, "table");
}

/// The evaluate workflow's output over two rows: two stable scores of 1.0
/// and two canary scores of 0.5, plus noise (a `match` flag, a task record)
/// the walk must ignore, and a nested score the walk must still find.
fn workflow_output() -> Value {
    json!({
        "read": {"output": {"rows": [{}, {}]}, "state": "succeeded"},
        "evaluate": {"output": [
            {
                "taskA": {"output": {"text": "p1"}, "state": "succeeded"},
                "taskB": {"output": {"text": "p1x"}, "state": "succeeded"},
                "scoreA": {"output": {"endpoint": "stable", "score": 1.0, "match": true}, "state": "succeeded"},
                "scoreB": {"output": {"endpoint": "canary", "score": 0.5, "match": false}, "state": "succeeded"}
            },
            {
                "scoreA": {"output": {"endpoint": "stable", "score": 1.0, "match": true}, "state": "succeeded"},
                "deep": {"nested": {"endpoint": "canary", "score": 0.5, "match": false}}
            }
        ], "state": "succeeded"}
    })
}

/// An agent with two endpoints pinned to two revisions.
fn agent_doc() -> Value {
    json!({
        "name": "marrow",
        "project": "marrow",
        "revisions": [
            {"id": "r-1", "contentHash": "hash-stable", "ready": true},
            {"id": "r-2", "contentHash": "hash-canary", "ready": true}
        ],
        "endpoints": [
            {"name": "stable", "revision": "r-1"},
            {"name": "canary", "revision": "r-2"}
        ]
    })
}

#[test]
fn collect_scores_walks_the_output_shape() {
    let records = daimyoctl::eval::collect_scores(&workflow_output());
    assert_eq!(
        records,
        vec![
            daimyoctl::eval::ScoreRecord {
                endpoint: "stable".to_owned(),
                score: 1.0
            },
            daimyoctl::eval::ScoreRecord {
                endpoint: "canary".to_owned(),
                score: 0.5
            },
            daimyoctl::eval::ScoreRecord {
                endpoint: "stable".to_owned(),
                score: 1.0
            },
            daimyoctl::eval::ScoreRecord {
                endpoint: "canary".to_owned(),
                score: 0.5
            },
        ]
    );
}

#[test]
fn summarize_groups_scores_by_fingerprint() {
    let records = daimyoctl::eval::collect_scores(&workflow_output());
    let agent: daimyoctl::commands::AgentDoc =
        serde_json::from_value(agent_doc()).expect("agent doc parses");
    let summaries = daimyoctl::eval::summarize(&records, &agent).expect("summarize");
    assert_eq!(summaries.len(), 2, "two endpoints, two fingerprints");
    assert_eq!(summaries[0].fingerprint, "hash-stable");
    assert_eq!(summaries[0].mean, 1.0);
    assert_eq!(summaries[0].rows, 2);
    assert_eq!(summaries[1].fingerprint, "hash-canary");
    assert_eq!(summaries[1].mean, 0.5);
    assert_eq!(summaries[1].rows, 2);
}

#[test]
fn summarize_merges_endpoints_sharing_one_fingerprint() {
    let agent: daimyoctl::commands::AgentDoc = serde_json::from_value(json!({
        "name": "marrow", "project": "marrow",
        "revisions": [{"id": "r-1", "contentHash": "hash", "ready": true}],
        "endpoints": [
            {"name": "a", "revision": "r-1"},
            {"name": "b", "revision": "r-1"}
        ]
    }))
    .expect("agent doc parses");
    let summaries = daimyoctl::eval::summarize(
        &[
            daimyoctl::eval::ScoreRecord {
                endpoint: "a".to_owned(),
                score: 1.0,
            },
            daimyoctl::eval::ScoreRecord {
                endpoint: "b".to_owned(),
                score: 0.0,
            },
        ],
        &agent,
    )
    .expect("summarize");
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].fingerprint, "hash");
    assert_eq!(summaries[0].mean, 0.5);
    assert_eq!(summaries[0].rows, 2);
}

#[test]
fn summarize_rejects_a_split_endpoint() {
    let agent: daimyoctl::commands::AgentDoc = serde_json::from_value(json!({
        "name": "marrow", "project": "marrow",
        "revisions": [
            {"id": "r-1", "contentHash": "hash-a", "ready": true},
            {"id": "r-2", "contentHash": "hash-b", "ready": true}
        ],
        "endpoints": [
            {"name": "stable", "revision": "r-1", "canaryRevision": "r-2", "canaryWeight": 50}
        ]
    }))
    .expect("agent doc parses");
    let error = daimyoctl::eval::summarize(
        &[daimyoctl::eval::ScoreRecord {
            endpoint: "stable".to_owned(),
            score: 1.0,
        }],
        &agent,
    )
    .expect_err("a splitting endpoint has no single fingerprint");
    assert!(error.to_string().contains("splits traffic"));
}

#[test]
fn a_full_canary_endpoint_resolves_to_the_canary_fingerprint() {
    let agent: daimyoctl::commands::AgentDoc = serde_json::from_value(json!({
        "name": "marrow", "project": "marrow",
        "revisions": [
            {"id": "r-1", "contentHash": "hash-a", "ready": true},
            {"id": "r-2", "contentHash": "hash-b", "ready": true}
        ],
        "endpoints": [
            {"name": "stable", "revision": "r-1", "canaryRevision": "r-2", "canaryWeight": 100}
        ]
    }))
    .expect("agent doc parses");
    let summaries = daimyoctl::eval::summarize(
        &[daimyoctl::eval::ScoreRecord {
            endpoint: "stable".to_owned(),
            score: 0.5,
        }],
        &agent,
    )
    .expect("summarize");
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].fingerprint, "hash-b");
}

#[test]
fn render_prints_two_fingerprints_with_mean_scores() {
    let records = daimyoctl::eval::collect_scores(&workflow_output());
    let agent: daimyoctl::commands::AgentDoc =
        serde_json::from_value(agent_doc()).expect("agent doc parses");
    let summaries = daimyoctl::eval::summarize(&records, &agent).expect("summarize");
    let json = daimyoctl::eval::render(&summaries, Format::Json);
    let parsed: Value = serde_json::from_str(&json).expect("json renders");
    assert_eq!(parsed.as_array().map(Vec::len), Some(2));
    let table = daimyoctl::eval::render(&summaries, Format::Table);
    for line in ["hash-stable", "hash-canary", "1.00", "0.50"] {
        assert!(table.contains(line), "table {table:?} names {line}");
    }
}

/// A workflow run document shaped like the API's, holding the evaluate
/// workflow's input and output.
fn workflow_run_doc() -> Value {
    json!({
        "id": "eval-run-1",
        "org": "seven30",
        "project": "marrow",
        "workflow": "evaluate",
        "generation": 1,
        "state": "succeeded",
        "failure": null,
        "output": workflow_output(),
        "input": {
            "dataset": "two.jsonl",
            "agent": "marrow",
            "operation": "shape",
            "evaluator": "score-evaluator",
            "endpointA": "stable",
            "endpointB": "canary"
        },
        "createdAt": "2026-10-09T00:00:00Z",
        "updatedAt": "2026-10-09T00:01:00Z",
        "endedAt": "2026-10-09T00:01:00Z"
    })
}

/// Serves the session routes `chat_from` issues, then returns the base URL
/// once the listener accepts connections.
async fn chat_api() -> String {
    let session = Json(json!({
        "id": "01JA0EXK2CHVARG90P8QW3S7D5", "org": "seven30",
        "project": "marrow", "agent": "echo", "operation": "say",
        "revision": "r-1", "owner": "user:alice", "state": "hot",
        "idleTtl": 600, "maxLifetime": 604800,
        "expiresAt": "2026-10-16T00:00:00Z", "workspaceRef": Value::Null,
        "checkpoint": Value::Null, "nextTurn": 1,
        "createdAt": "2026-10-09T00:00:00Z", "updatedAt": "2026-10-09T00:00:00Z",
        "endedAt": Value::Null,
    }));
    let app = Router::new()
        .route(
            "/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions",
            axum::routing::post({
                let session = session.clone();
                move || {
                    let session = session.clone();
                    async move { session }
                }
            }),
        )
        .route(
            "/v1/sessions/{id}/messages",
            axum::routing::post({
                let session = session.clone();
                move || {
                    let session = session.clone();
                    async move {
                        Json(json!({
                            "session": session.0,
                            "task": {
                                "id": "01JA0EXK2CHVARG90P8QW3S7D6", "org": "seven30",
                                "project": "marrow", "agent": "echo", "operation": "say",
                                "revision": "r-1", "state": "succeeded",
                                "failureReason": Value::Null, "result": {"echo": "hi"},
                                "blocked": Value::Null,
                                "createdAt": "2026-10-09T00:00:00Z",
                                "updatedAt": "2026-10-09T00:00:00Z",
                                "endedAt": "2026-10-09T00:00:01Z",
                                "deadline": "2026-10-09T01:00:00Z",
                            },
                            "turn": 1,
                        }))
                    }
                }
            }),
        )
        .route(
            "/v1/tasks/{id}/events",
            get(|| async {
                "id: 1\nevent: daimyo.task.state.v1\ndata: {\"sequence\":1,\"type\":\"daimyo.task.state.v1\",\"data\":{\"state\":\"succeeded\"}}\n\n"
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the mock binds");
    let address: SocketAddr = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://{address}")
}

#[tokio::test]
async fn chat_scripts_two_messages_and_leaves() {
    let server = chat_api().await;
    let client = Client::new(ClientConfig {
        server,
        token: Some("token".to_owned()),
    })
    .expect("client builds");
    let input = tokio::io::BufReader::new("hello\nsecond\n/quit\n".as_bytes());
    let code = daimyoctl::commands::chat_from(
        &client,
        "seven30/marrow/echo.say",
        None,
        None,
        None,
        Format::Table,
        input,
    )
    .await
    .expect("chat succeeds");
    assert_eq!(code, std::process::ExitCode::SUCCESS);
}

/// Serves the two `GET` routes `eval compare` issues, then returns the base
/// URL once the listener accepts connections.
async fn mock_api() -> String {
    let app = Router::new()
        .route(
            "/v1/workflow-runs/{id}",
            get(|| async { Json(workflow_run_doc()) }),
        )
        .route(
            "/v1/orgs/{org}/agents/{agent}",
            get(|| async { Json(json!({"items": [agent_doc()]})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the mock binds");
    let address: SocketAddr = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://{address}")
}

#[tokio::test]
async fn compare_end_to_end_prints_two_fingerprints_with_mean_scores() {
    let server = mock_api().await;
    let client = Client::new(ClientConfig {
        server,
        token: Some("token".to_owned()),
    })
    .expect("client builds");
    let code = daimyoctl::eval::compare(&client, "eval-run-1", Format::Json)
        .await
        .expect("compare succeeds");
    assert_eq!(code, std::process::ExitCode::SUCCESS);
}

/// `workflows start` posts to `…/workflows/{workflow}/runs` (§14.1): the mock
/// serves only that route, so any other path is a 404 and the command fails.
#[tokio::test]
async fn workflows_start_posts_to_the_workflow_runs_route() {
    let seen: Arc<parking_lot::Mutex<Option<(String, Value)>>> = Arc::default();
    let app = Router::new().route(
        "/v1/orgs/{org}/projects/{project}/workflows/{workflow}/runs",
        axum::routing::post({
            let seen = seen.clone();
            move |axum::extract::Path((org, project, workflow)): axum::extract::Path<(
                String,
                String,
                String,
            )>,
                  Json(body): Json<Value>| {
                let seen = seen.clone();
                async move {
                    *seen.lock() = Some((format!("{org}/{project}/{workflow}"), body));
                    Json(workflow_run_doc())
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the mock binds");
    let address: SocketAddr = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let client = Client::new(ClientConfig {
        server: format!("http://{address}"),
        token: Some("token".to_owned()),
    })
    .expect("client builds");
    let file = std::env::temp_dir().join(format!("daimyoctl-wf-input-{}.json", ulid::Ulid::generate()));
    std::fs::write(&file, r#"{"dataset": "two.jsonl"}"#).expect("the input file is written");
    let result = daimyoctl::commands::workflows(
        &client,
        WorkflowsAction::Start {
            target: "seven30/marrow/evaluate".to_owned(),
            file: file.clone(),
            idempotency_key: Some("key-1".to_owned()),
        },
        Format::Json,
    )
    .await;
    std::fs::remove_file(&file).ok();
    let code = result.expect("workflows start succeeds against `/runs`");
    assert_eq!(code, std::process::ExitCode::SUCCESS);
    assert_eq!(
        seen.lock().clone(),
        Some((
            "seven30/marrow/evaluate".to_owned(),
            json!({"input": {"dataset": "two.jsonl"}})
        )),
    );
}
