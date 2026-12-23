//! CLI command tests (M5 Task D): argument parsing for every §14.4
//! subcommand, `eval compare` fixtures, and an end-to-end `eval compare`
//! against a mock API server, plus `workflows start` against the §14.1
//! start-a-workflow-run route.
//!
//! The `eval compare` mock serves the workflow run (the evaluate workflow's
//! output and its step tasks, shaped as the real API returns them) and an
//! agent document whose endpoints have since moved, which `compare` must not
//! consult.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::routing::get;
use axum::{Json, Router};
use clap::builder::Resettable;
use clap::{CommandFactory, FromArgMatches, Parser};
use serde_json::{Value, json};

use daimyoctl::client::{Client, ClientConfig};
use daimyoctl::output::Format;
use daimyoctl::{ApprovalsAction, Cli, Command, SandboxAction, TasksAction, WorkflowsAction};

/// Parses `args` as a `daimyoctl` invocation, ignoring any `DAIMYO_*`
/// defaults the developer's shell sets.
fn parse(args: &[&str]) -> Cli {
    let mut argv = vec!["daimyoctl"];
    argv.extend_from_slice(args);
    let matches = Cli::command()
        .mut_args(|arg| arg.env(Resettable::Reset))
        .try_get_matches_from(argv)
        .expect("the arguments parse");
    Cli::from_arg_matches(&matches).expect("the arguments parse")
}

#[tokio::test]
async fn file_and_memory_lists_forward_opaque_cursors() {
    use axum::extract::Query;
    use daimyoctl::{FilesAction, MemoryAction};
    use std::collections::HashMap;

    async fn page(Query(query): Query<HashMap<String, String>>) -> Json<Value> {
        assert_eq!(
            query.get("cursor").map(String::as_str),
            Some("opaque+/=&?% cursor")
        );
        assert_eq!(query.get("limit").map(String::as_str), Some("100"));
        Json(json!({"items": [], "nextCursor": "next+/="}))
    }

    let cursor = "opaque+/=&?% cursor";
    let app = Router::new()
        .route("/v1/orgs/qa/files", get(page))
        .route("/v1/memory-stores/notes/memories", get(page))
        .route("/v1/memory-stores/notes/versions", get(page));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let client = Client::new(ClientConfig {
        server: format!("http://{address}"),
        token: None,
        config_dir: None,
    })
    .unwrap();

    // Named here, so that a `DAIMYO_ORG` of the shell does not count.
    for args in [
        vec!["--org", "qa", "files", "ls", "--cursor", cursor],
        vec!["--org", "qa", "memory", "ls", "notes", "--cursor", cursor],
        vec!["--org", "qa", "memory", "log", "notes", "--cursor", cursor],
    ] {
        let result = match parse(&args).command {
            Command::Files { action } => {
                assert!(matches!(
                    &action,
                    FilesAction::Ls { limit: 100, cursor: Some(value), .. } if value == cursor
                ));
                daimyoctl::commands::files(&client, action, Some("qa"), Format::Json).await
            }
            Command::Memory { action } => {
                assert!(matches!(
                    &action,
                    MemoryAction::Ls { limit: 100, cursor: Some(value), .. }
                    | MemoryAction::Log { limit: 100, cursor: Some(value), .. } if value == cursor
                ));
                daimyoctl::commands::memory(&client, action, Some("qa"), Format::Json).await
            }
            _ => panic!("expected a file or memory list"),
        };
        assert_eq!(result.unwrap(), std::process::ExitCode::SUCCESS);
    }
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
        vec![
            "sessions",
            "rewind",
            "s-1",
            "--to-turn",
            "2",
            "--restore",
            "conversation",
            "--message",
            "{}",
        ],
        vec![
            "sessions",
            "fork",
            "s-1",
            "--at-turn",
            "2",
            "--message",
            "{}",
        ],
        vec!["sessions", "ls", "--forked-from", "s-1"],
        vec![
            "sessions",
            "ls",
            "--org",
            "seven30",
            "--state",
            "open",
            "--key",
            "incident:1",
        ],
        vec![
            "sessions",
            "create",
            "seven30/inquest/planner.chat",
            "--key",
            "incident:1",
            "--on-closed",
            "recreate",
        ],
        vec!["sessions", "alarms", "ls", "s-1"],
        vec![
            "sessions",
            "alarms",
            "set",
            "s-1",
            "--message",
            "check health",
            "--delay-seconds",
            "60",
        ],
        vec!["sessions", "alarms", "cancel", "s-1", "alarm-1"],
        vec![
            "chat",
            "seven30/inquest/planner.chat",
            "--key",
            "incident:1",
            "--on-closed",
            "recreate",
        ],
        vec![
            "swarms",
            "create",
            "--org",
            "seven30",
            "--project",
            "inquest",
            "--key",
            "incident:1",
            "--ttl",
            "2h",
            "--budget-usd",
            "5.0",
            "--member",
            "analyst.chat:lead:warm",
        ],
        vec![
            "swarm",
            "ls",
            "--org",
            "seven30",
            "--project",
            "inquest",
            "--state",
            "open",
            "--key",
            "incident:1",
        ],
        vec!["swarms", "get", "01J9Z8GYB2M3N4P5Q6R7S8T9V0"],
        vec!["swarms", "close", "01J9Z8GYB2M3N4P5Q6R7S8T9V0"],
        vec!["swarms", "members", "01J9Z8GYB2M3N4P5Q6R7S8T9V0"],
        vec![
            "swarms",
            "add-member",
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "verifier.chat",
            "--alias",
            "ver",
            "--warm",
        ],
        vec![
            "swarms",
            "remove-member",
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "ver",
        ],
        vec![
            "swarms",
            "post",
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "--to",
            "lead",
            "--body",
            "start triage",
            "--steer",
        ],
        vec![
            "swarms",
            "messages",
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "--after",
            "2",
            "--from",
            "lead",
        ],
        vec![
            "swarms",
            "items",
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "--status",
            "open",
            "--assignee",
            "lead",
        ],
        vec![
            "swarms",
            "item-create",
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "--title",
            "Check logs",
            "--assignee",
            "lead",
        ],
        vec![
            "swarms",
            "item-update",
            "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            "01ITEM",
            "--version",
            "1",
            "--status",
            "done",
            "--result",
            "{\"ok\":true}",
        ],
        vec!["swarms", "events", "01J9Z8GYB2M3N4P5Q6R7S8T9V0", "--follow"],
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

/// The evaluate run's step tasks: `marrow` on `stable` ran r-1 and on
/// `canary` ran r-2; the evaluator's own tasks (another agent) are ignored.
fn step_tasks() -> Value {
    const TASKS: [(&str, &str, &str, &str, &str); 5] = [
        (
            "evaluate.map[0].scoreA",
            "score-evaluator",
            "stable",
            "r-9",
            "hash-evaluator",
        ),
        (
            "evaluate.map[0].taskA",
            "marrow",
            "stable",
            "r-1",
            "hash-stable",
        ),
        (
            "evaluate.map[0].taskB",
            "marrow",
            "canary",
            "r-2",
            "hash-canary",
        ),
        (
            "evaluate.map[1].taskA",
            "marrow",
            "stable",
            "r-1",
            "hash-stable",
        ),
        (
            "evaluate.map[1].taskB",
            "marrow",
            "canary",
            "r-2",
            "hash-canary",
        ),
    ];
    TASKS
        .iter()
        .map(|(path, agent, endpoint, revision, hash)| {
            json!({
                "stepPath": path, "stepId": path.rsplit('.').next().unwrap(),
                "attempt": 1, "taskId": format!("task-{path}"), "agent": agent,
                "endpoint": endpoint, "revision": revision, "fingerprint": hash,
            })
        })
        .collect()
}

fn parse_tasks(value: Value) -> Vec<daimyoctl::eval::StepTask> {
    serde_json::from_value(value).expect("step tasks parse")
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
    let summaries = daimyoctl::eval::summarize(&records, "marrow", &parse_tasks(step_tasks()))
        .expect("summarize");
    assert_eq!(summaries.len(), 2, "two endpoints, two fingerprints");
    assert_eq!(summaries[0].fingerprint, "hash-stable");
    assert_eq!(summaries[0].revisions, ["r-1"]);
    assert_eq!(summaries[0].mean, 1.0);
    assert_eq!(summaries[0].rows, 2);
    assert_eq!(summaries[1].fingerprint, "hash-canary");
    assert_eq!(summaries[1].revisions, ["r-2"]);
    assert_eq!(summaries[1].mean, 0.5);
    assert_eq!(summaries[1].rows, 2);
}

#[test]
fn summarize_merges_endpoints_sharing_one_fingerprint() {
    let tasks = parse_tasks(json!([
        {"agent": "marrow", "endpoint": "a", "revision": "r-1", "fingerprint": "hash"},
        {"agent": "marrow", "endpoint": "b", "revision": "r-1", "fingerprint": "hash"}
    ]));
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
        "marrow",
        &tasks,
    )
    .expect("summarize");
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].fingerprint, "hash");
    assert_eq!(summaries[0].endpoints, ["a", "b"]);
    assert_eq!(summaries[0].mean, 0.5);
    assert_eq!(summaries[0].rows, 2);
}

#[test]
fn summarize_rejects_an_endpoint_that_ran_two_contents() {
    let tasks = parse_tasks(json!([
        {"agent": "marrow", "endpoint": "stable", "revision": "r-1", "fingerprint": "hash-a"},
        {"agent": "marrow", "endpoint": "stable", "revision": "r-2", "fingerprint": "hash-b"}
    ]));
    let error = daimyoctl::eval::summarize(
        &[daimyoctl::eval::ScoreRecord {
            endpoint: "stable".to_owned(),
            score: 1.0,
        }],
        "marrow",
        &tasks,
    )
    .expect_err("a split endpoint has no single fingerprint");
    assert!(
        error.to_string().contains("different content") && error.to_string().contains("r-1, r-2"),
        "{error}"
    );
}

#[test]
fn summarize_rejects_an_endpoint_the_run_never_used() {
    let error = daimyoctl::eval::summarize(
        &[daimyoctl::eval::ScoreRecord {
            endpoint: "blue".to_owned(),
            score: 1.0,
        }],
        "marrow",
        &parse_tasks(step_tasks()),
    )
    .expect_err("no task ran on blue");
    assert!(error.to_string().contains("no task of marrow"), "{error}");
}

#[test]
fn render_prints_two_fingerprints_with_mean_scores() {
    let records = daimyoctl::eval::collect_scores(&workflow_output());
    let summaries = daimyoctl::eval::summarize(&records, "marrow", &parse_tasks(step_tasks()))
        .expect("summarize");
    let json = daimyoctl::eval::render(&summaries, Format::Json);
    let parsed: Value = serde_json::from_str(&json).expect("json renders");
    assert_eq!(parsed.as_array().map(Vec::len), Some(2));
    let table = daimyoctl::eval::render(&summaries, Format::Table);
    for line in ["hash-stable", "hash-canary", "r-1", "r-2", "1.00", "0.50"] {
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
        "endedAt": "2026-10-09T00:01:00Z",
        "stepTasks": step_tasks()
    })
}

/// What the chat mock saw: each turn's `input` and the `:close` calls.
#[derive(Default)]
struct ChatLog {
    inputs: Vec<Value>,
    closes: usize,
}

/// Serves the session routes `chat_from` issues plus an agent card whose
/// `say` operation requires `prompt`, then returns the base URL once the
/// listener accepts connections and the log of what it saw.
async fn chat_api() -> (String, std::sync::Arc<parking_lot::Mutex<ChatLog>>) {
    let (server, log, _) = chat_api_with_pending(false).await;
    (server, log)
}

async fn chat_api_with_pending(
    pending: bool,
) -> (
    String,
    std::sync::Arc<parking_lot::Mutex<ChatLog>>,
    std::sync::Arc<tokio::sync::Notify>,
) {
    let started = std::sync::Arc::new(tokio::sync::Notify::new());
    let released = std::sync::Arc::new(tokio::sync::Notify::new());
    let log = std::sync::Arc::new(parking_lot::Mutex::new(ChatLog::default()));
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
            "/a2a/{org}/{project}/{agent}/.well-known/agent-card.json",
            get(|| async {
                Json(json!({
                    "name": "echo",
                    "skills": [{
                        "id": "say", "name": "say", "tags": ["daimyo"],
                        "description": "Operation say. Input schema: {\"properties\":{\"prompt\":{\"type\":\"string\"}},\"required\":[\"prompt\"],\"type\":\"object\"}. Output schema: {\"type\":\"object\"}."
                    }]
                }))
            }),
        )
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
            "/v1/sessions/{id}",
            axum::routing::post({
                let session = session.clone();
                let log = log.clone();
                move || {
                    let mut closed = session.0.clone();
                    closed["state"] = json!("closed");
                    log.lock().closes += 1;
                    async move { Json(closed) }
                }
            }),
        )
        .route(
            "/v1/sessions/{id}/messages",
            axum::routing::post({
                let session = session.clone();
                let log = log.clone();
                let released = released.clone();
                move |Json(body): Json<Value>| {
                    let session = session.clone();
                    // A turn whose text is `fail` is rejected, as a schema
                    // mismatch would be.
                    let fail = body["input"]
                        .as_object()
                        .is_some_and(|input| input.values().any(|value| value == "fail"));
                    let count = {
                        let mut log = log.lock();
                        log.inputs.push(body["input"].clone());
                        log.inputs.len()
                    };
                    if count == 2 {
                        released.notify_one();
                    }
                    async move {
                        use axum::response::IntoResponse;
                        if fail {
                            return (
                                axum::http::StatusCode::UNPROCESSABLE_ENTITY,
                                Json(json!({"type": "about:blank", "title": "invalid input",
                                    "status": 422})),
                            )
                                .into_response();
                        }
                        Json(json!({
                            "session": session.0,
                            "task": {
                                "id": "01JA0EXK2CHVARG90P8QW3S7D6", "org": "seven30",
                                "project": "marrow", "agent": "echo", "operation": "say",
                                "revision": "r-1", "state": "succeeded",
                                "trigger": {"kind": "api", "by": "user:alice"},
                                "failureReason": Value::Null, "result": {"echo": "hi"},
                                "blocked": Value::Null,
                                "createdAt": "2026-10-09T00:00:00Z",
                                "updatedAt": "2026-10-09T00:00:00Z",
                                "endedAt": "2026-10-09T00:00:01Z",
                                "deadline": "2026-10-09T01:00:00Z",
                            },
                            "turn": 1,
                        }))
                        .into_response()
                    }
                }
            }),
        )
        .route(
            "/v1/tasks/{id}/events",
            get({
                let started = started.clone();
                let released = released.clone();
                move || {
                    let started = started.clone();
                    let released = released.clone();
                    async move {
                        if pending {
                            started.notify_one();
                            released.notified().await;
                        }
                        "id: 1\nevent: daimyo.task.state.v1\ndata: {\"sequence\":1,\"type\":\"daimyo.task.state.v1\",\"data\":{\"state\":\"succeeded\"}}\n\n"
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
    (format!("http://{address}"), log, started)
}

/// Runs `chat_from` against the mock with `script` as stdin.
async fn chat_script(
    server: String,
    field: Option<String>,
    script: &'static str,
) -> anyhow::Result<std::process::ExitCode> {
    chat_script_in(server, None, field, script).await
}

/// [`chat_script`], continuing `session` when one is given.
async fn chat_script_in(
    server: String,
    session: Option<String>,
    field: Option<String>,
    script: &'static str,
) -> anyhow::Result<std::process::ExitCode> {
    let client = Client::new(ClientConfig {
        server,
        token: Some("token".to_owned()),
        config_dir: None,
    })
    .expect("client builds");
    daimyoctl::commands::chat_from(
        &client,
        "seven30/marrow/echo.say",
        session,
        None,
        None,
        field,
        Format::Table,
        tokio::io::BufReader::new(script.as_bytes()),
    )
    .await
}

#[tokio::test]
async fn chat_scripts_two_messages_and_leaves() {
    let (server, log) = chat_api().await;
    let code = chat_script(server, None, "hello\nsecond\n/quit\n")
        .await
        .expect("chat succeeds");
    assert_eq!(code, std::process::ExitCode::SUCCESS);
    let log = log.lock();
    // The card's `say` requires the string `prompt`, so lines fill it.
    assert_eq!(
        log.inputs,
        vec![json!({"prompt": "hello"}), json!({"prompt": "second"})]
    );
    assert_eq!(log.closes, 0, "/quit leaves the session hot");
}

#[tokio::test]
async fn chat_accepts_input_before_the_reply_finishes() {
    use tokio::io::AsyncWriteExt;

    let (server, log, started) = chat_api_with_pending(true).await;
    let client = Client::new(ClientConfig {
        server,
        token: Some("token".to_owned()),
        config_dir: None,
    })
    .unwrap();
    let (mut input, reader) = tokio::io::duplex(1024);
    let chat = tokio::spawn(async move {
        daimyoctl::commands::chat_from(
            &client,
            "seven30/marrow/echo.say",
            None,
            None,
            None,
            None,
            Format::Table,
            reader,
        )
        .await
    });
    input.write_all(b"hello\n").await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), started.notified())
        .await
        .expect("reply stream starts");
    input.write_all(b"second\n").await.unwrap();
    input.shutdown().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), chat)
        .await
        .expect("second input reaches the running turn")
        .unwrap()
        .unwrap();
    assert_eq!(
        log.lock().inputs,
        vec![json!({"prompt": "hello"}), json!({"prompt": "second"})]
    );
}

#[tokio::test]
async fn chat_leaves_the_session_open_at_end_of_input() {
    let (server, log) = chat_api().await;
    chat_script(server, Some("text".to_owned()), "hello\n")
        .await
        .expect("chat succeeds");
    let log = log.lock();
    assert_eq!(log.inputs, vec![json!({"text": "hello"})], "--field wins");
    assert_eq!(log.closes, 0, "EOF never closes the session");
}

#[tokio::test]
async fn chat_leaves_the_session_open_on_a_fatal_error() {
    let (server, log) = chat_api().await;
    chat_script(server, None, "fail\nnever sent\n")
        .await
        .expect_err("the rejected turn is fatal");
    let log = log.lock();
    assert_eq!(log.inputs.len(), 1, "chat stops at the fatal turn");
    assert_eq!(log.closes, 0, "a fatal error never closes the session");
}

#[tokio::test]
async fn chat_leaves_a_given_session_open_at_end_of_input() {
    let (server, log) = chat_api().await;
    chat_script_in(server, Some("ses_given".to_owned()), None, "hello\n")
        .await
        .expect("chat succeeds");
    let log = log.lock();
    assert_eq!(log.inputs.len(), 1, "the turn is sent");
    assert_eq!(log.closes, 0, "EOF leaves a --session session open");
}

#[tokio::test]
async fn chat_leaves_a_given_session_open_on_a_fatal_error() {
    let (server, log) = chat_api().await;
    chat_script_in(server, Some("ses_given".to_owned()), None, "fail\n")
        .await
        .expect_err("the rejected turn is fatal");
    assert_eq!(
        log.lock().closes,
        0,
        "an error leaves a --session session open"
    );
}

#[tokio::test]
async fn chat_closes_a_created_session_on_close() {
    let (server, log) = chat_api().await;
    chat_script(server, None, "hello\n/close\n")
        .await
        .expect("chat succeeds");
    assert_eq!(log.lock().closes, 1, "/close closes it");
}

#[tokio::test]
async fn chat_closes_a_given_session_on_close() {
    let (server, log) = chat_api().await;
    chat_script_in(
        server,
        Some("ses_given".to_owned()),
        None,
        "hello\n/close\n",
    )
    .await
    .expect("chat succeeds");
    assert_eq!(log.lock().closes, 1, "/close still closes it");
}

#[test]
fn chat_input_field_follows_the_schema() {
    use daimyoctl::commands::chat_input_field;
    assert_eq!(chat_input_field(None), "text");
    let prompt = json!({"type": "object", "required": ["prompt"],
        "properties": {"prompt": {"type": "string"}}});
    assert_eq!(chat_input_field(Some(&prompt)), "prompt");
    let question = json!({"type": "object", "required": ["question"],
        "properties": {"question": {"type": "string"}, "prompt": {"type": "string"}}});
    assert_eq!(chat_input_field(Some(&question)), "question");
    let optional = json!({"type": "object", "properties": {"prompt": {"type": "string"}}});
    assert_eq!(chat_input_field(Some(&optional)), "prompt");
    let two = json!({"type": "object", "required": ["a", "b"],
        "properties": {"a": {"type": "string"}, "b": {"type": "string"}}});
    assert_eq!(chat_input_field(Some(&two)), "text");
    let number = json!({"type": "object", "required": ["n"],
        "properties": {"n": {"type": "integer"}}});
    assert_eq!(chat_input_field(Some(&number)), "text");
}

#[test]
fn card_input_schema_reads_the_skill_description() {
    let card = json!({"skills": [
        {"id": "other", "description": "Operation other. Input schema: {}. Output schema: {}."},
        {"id": "say", "description": "Operation say. Input schema: {\"required\":[\"prompt\"]}. Output schema: {\"type\":\"object\"}."}
    ]});
    assert_eq!(
        daimyoctl::commands::card_input_schema(&card, "say"),
        Some(json!({"required": ["prompt"]}))
    );
    assert_eq!(
        daimyoctl::commands::card_input_schema(&card, "missing"),
        None
    );
}

#[test]
fn sandbox_paths_are_relative_to_the_workspace() {
    use daimyoctl::commands::split_sandbox_path;
    let split = |spec: &str| split_sandbox_path(spec).expect("the path parses");
    assert_eq!(
        split("sbx1:/workspace/src/main.rs"),
        (Some("sbx1".to_owned()), Some("src/main.rs".to_owned()))
    );
    assert_eq!(
        split("sbx1:/workspace"),
        (Some("sbx1".to_owned()), Some(".".to_owned()))
    );
    assert_eq!(
        split("sbx1:notes.txt"),
        (Some("sbx1".to_owned()), Some("notes.txt".to_owned()))
    );
    assert_eq!(split("./local/file"), (None, None));
    let error = split_sandbox_path("sbx1:/etc/passwd").expect_err("outside /workspace");
    assert!(error.to_string().contains("outside /workspace"), "{error}");
}

/// Serves the workflow run `eval compare` reads, and an agent document whose
/// endpoints have since moved both `stable` and `canary` to a third revision:
/// `compare` must report what the run's tasks ran, not where the endpoints
/// point now.
async fn mock_api() -> String {
    let moved = json!({
        "name": "marrow",
        "project": "marrow",
        "revisions": [
            {"id": "r-3", "contentHash": "hash-moved", "ready": true},
            {"id": "r-2", "contentHash": "hash-canary", "ready": true},
            {"id": "r-1", "contentHash": "hash-stable", "ready": true}
        ],
        "endpoints": [
            {"name": "stable", "revision": "r-3"},
            {"name": "canary", "revision": "r-3"}
        ]
    });
    let app = Router::new()
        .route(
            "/v1/workflow-runs/{id}",
            get(|| async { Json(workflow_run_doc()) }),
        )
        .route(
            "/v1/orgs/{org}/agents/{agent}",
            get(move || {
                let moved = moved.clone();
                async move { Json(json!({"items": [moved]})) }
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
async fn compare_reports_the_runs_revisions_after_the_endpoints_moved() {
    let server = mock_api().await;
    let client = Client::new(ClientConfig {
        server,
        token: Some("token".to_owned()),
        config_dir: None,
    })
    .expect("client builds");
    let summaries = daimyoctl::eval::compare_run(&client, "eval-run-1")
        .await
        .expect("compare succeeds");
    let reported: Vec<(&str, Vec<String>, f64)> = summaries
        .iter()
        .map(|summary| {
            (
                summary.fingerprint.as_str(),
                summary.revisions.clone(),
                summary.mean,
            )
        })
        .collect();
    assert_eq!(
        reported,
        vec![
            ("hash-stable", vec!["r-1".to_owned()], 1.0),
            ("hash-canary", vec!["r-2".to_owned()], 0.5),
        ]
    );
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
        config_dir: None,
    })
    .expect("client builds");
    let file = std::env::temp_dir().join(format!(
        "daimyoctl-wf-input-{}.json",
        ulid::Ulid::generate()
    ));
    std::fs::write(&file, r#"{"dataset": "two.jsonl"}"#).expect("the input file is written");
    let result = daimyoctl::commands::workflows(
        &client,
        WorkflowsAction::Start {
            target: "seven30/marrow/evaluate".to_owned(),
            file: file.clone(),
            idempotency_key: Some("key-1".to_owned()),
        },
        None,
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

/// `--help` must not print the token from `DAIMYO_TOKEN`: clap shows env
/// defaults unless the argument hides them.
#[test]
fn help_does_not_print_the_token_from_the_environment() {
    const SECRET: &str = "dmt_help_must_not_print_this";
    for args in [&["--help"][..], &["schedules", "get", "--help"][..]] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_daimyoctl"))
            .env("DAIMYO_TOKEN", SECRET)
            .args(args)
            .output()
            .expect("daimyoctl runs");
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.status.success(), "{text}");
        assert!(text.contains("--token"), "help lists the flag:\n{text}");
        assert!(!text.contains(SECRET), "help prints the token:\n{text}");
    }
}

/// `schedules get` prints the whole schedule document the API returns, its
/// project and timezone included (§12.6). The binary runs against a mock that
/// serves the org's schedules.
#[tokio::test]
async fn schedules_get_prints_the_whole_document() {
    let document = json!({
        "kind": "agent",
        "owner": "marrow",
        "name": "nightly",
        "cron": "0 3 * * *",
        "paused": false,
        "nextFireAt": "2026-10-12T03:00:00Z",
        "project": "marrow",
        "timezone": "Europe/Zurich",
    });
    let listed = document.clone();
    let app = Router::new().route(
        "/v1/orgs/{org}/schedules",
        axum::routing::get(move || {
            let listed = listed.clone();
            async move { Json(json!({ "items": [listed] })) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the mock binds");
    let address: SocketAddr = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let server = format!("http://{address}");
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_daimyoctl"))
        .args([
            "--server",
            server.as_str(),
            "--token",
            "token",
            "--org",
            "seven30",
            "-o",
            "json",
            "schedules",
            "get",
            "--kind",
            "agent",
            "--owner",
            "marrow",
            "nightly",
        ])
        .output()
        .await
        .expect("daimyoctl runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let printed: Value = serde_json::from_slice(&output.stdout).expect("the document is JSON");
    assert_eq!(printed, document);
}

#[test]
fn schedules_managed_arguments() {
    use daimyoctl::SchedulesAction;

    for verb in ["put", "patch"] {
        let cli = parse(&[
            "schedules",
            verb,
            "hourly",
            "--org",
            "personal",
            "--project",
            "core",
            "--file",
            "/tmp/hourly.json",
        ]);
        let Command::Schedules { action } = cli.command else {
            panic!("expected schedules");
        };
        let (name, org, project, file) = match action {
            SchedulesAction::Put {
                name,
                org,
                project,
                file,
            } if verb == "put" => (name, org, project, file),
            SchedulesAction::Patch {
                name,
                org,
                project,
                file,
            } if verb == "patch" => (name, org, project, file),
            _ => panic!("wrong schedule action"),
        };
        assert_eq!(name, "hourly");
        assert_eq!(org.as_deref(), Some("personal"));
        assert_eq!(project, "core");
        assert_eq!(file, std::path::PathBuf::from("/tmp/hourly.json"));
    }
    assert!(matches!(
        parse(&[
            "schedules",
            "delete",
            "hourly",
            "--org",
            "personal",
            "--project",
            "core"
        ])
        .command,
        Command::Schedules {
            action: SchedulesAction::Delete { .. }
        }
    ));
    for args in [
        vec![
            "daimyoctl",
            "schedules",
            "put",
            "hourly",
            "--project",
            "core",
        ],
        vec![
            "daimyoctl",
            "schedules",
            "patch",
            "hourly",
            "--file",
            "x.json",
        ],
        vec!["daimyoctl", "schedules", "delete", "hourly"],
        vec![
            "daimyoctl",
            "schedules",
            "delete",
            "hourly",
            "--project",
            "core",
            "--adopt",
        ],
    ] {
        assert!(Cli::try_parse_from(args).is_err());
    }
}

#[tokio::test]
async fn schedules_reject_invalid_files_before_request() {
    use daimyoctl::SchedulesAction;

    let client = Client::new(ClientConfig {
        server: "http://127.0.0.1:1".into(),
        token: None,
        config_dir: None,
    })
    .unwrap();
    let dir = std::env::temp_dir().join(format!("daimyoctl-schedules-{}", ulid::Ulid::generate()));
    std::fs::create_dir(&dir).unwrap();
    for (contents, expected) in [
        ("[]", "must contain a JSON object"),
        ("null", "must contain a JSON object"),
        ("42", "must contain a JSON object"),
        ("\"CEL\"", "must contain a JSON object"),
        ("{", "not valid JSON"),
    ] {
        let file = dir.join("schedule.json");
        std::fs::write(&file, contents).unwrap();
        for patch in [false, true] {
            let action = if patch {
                SchedulesAction::Patch {
                    name: "hourly".into(),
                    org: Some("personal".into()),
                    project: "core".into(),
                    file: file.clone(),
                }
            } else {
                SchedulesAction::Put {
                    name: "hourly".into(),
                    org: Some("personal".into()),
                    project: "core".into(),
                    file: file.clone(),
                }
            };
            let error = daimyoctl::commands::schedules(&client, action, None, Format::Json)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(expected), "{error:#}");
        }
    }
    let error = daimyoctl::commands::schedules(
        &client,
        SchedulesAction::Put {
            name: "hourly".into(),
            org: Some("personal".into()),
            project: "core".into(),
            file: dir.join("missing.json"),
        },
        None,
        Format::Json,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("could not be read"));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn schedules_list_displays_resource_target_and_camel_case() {
    let document = json!({
        "kind": "agent", "owner": "echo", "name": "hourly", "source": "resource",
        "project": "core", "target": {"agent": "echo", "operation": "say"},
        "cron": "0 * * * *", "paused": false, "nextFireAt": "2026-10-25T03:00:00Z"
    });
    let listed = document.clone();
    let app = Router::new().route(
        "/v1/orgs/{org}/schedules",
        get(move || {
            let listed = listed.clone();
            async move { Json(json!({"items": [listed]})) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    for format in ["json", "table"] {
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_daimyoctl"))
            .args([
                "--server",
                &server,
                "--token",
                "token",
                "--org",
                "personal",
                "-o",
                format,
                "schedules",
                "ls",
            ])
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        if format == "json" {
            let printed: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(printed["items"][0]["nextFireAt"], document["nextFireAt"]);
            assert_eq!(printed["items"][0]["source"], "resource");
            assert_eq!(printed["items"][0]["project"], "core");
            assert_eq!(printed["items"][0]["target"]["operation"], "say");
        } else {
            let printed = String::from_utf8(output.stdout).unwrap();
            for value in [
                "resource",
                "core",
                "echo.say@stable",
                "2026-10-25T03:00:00Z",
            ] {
                assert!(printed.contains(value), "{printed}");
            }
        }
    }
}

#[tokio::test]
async fn schedules_managed_writes_print_documents_and_delete_without_json() {
    use axum::http::StatusCode;

    let spec = json!({
        "target": {"agent": "echo", "operation": "say"},
        "cron": "0 7 * * *", "timezone": "America/Toronto",
        "input": {"message": "hello"}, "overlap": "skip", "jitter": "60s"
    });
    let expected = spec.clone();
    let document = json!({
        "kind": "agent", "owner": "echo", "name": "hourly", "source": "resource",
        "project": "core", "target": {"agent": "echo", "operation": "say"},
        "cron": "0 7 * * *", "paused": false, "nextFireAt": "2026-10-26T11:00:00Z"
    });
    let created = document.clone();
    let mut patched = document.clone();
    patched["cron"] = json!("0 8 * * *");
    let updated = patched.clone();
    let app = Router::new().route(
        "/v1/orgs/personal/projects/core/schedules/hourly",
        axum::routing::put(move |Json(body): Json<Value>| {
            let expected = expected.clone();
            let created = created.clone();
            async move {
                assert_eq!(body, expected);
                (StatusCode::ACCEPTED, Json(created))
            }
        })
        .patch(move |Json(body): Json<Value>| {
            let updated = updated.clone();
            async move {
                assert_eq!(body, json!({"cron": "0 8 * * *", "input": null}));
                (StatusCode::ACCEPTED, Json(updated))
            }
        })
        .delete(|| async { StatusCode::NO_CONTENT }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let file = std::env::temp_dir().join(format!(
        "daimyoctl-schedule-{}.json",
        ulid::Ulid::generate()
    ));
    for (verb, body, expected) in [
        ("put", spec, document),
        (
            "patch",
            json!({"cron": "0 8 * * *", "input": null}),
            patched,
        ),
    ] {
        std::fs::write(&file, serde_json::to_vec(&body).unwrap()).unwrap();
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_daimyoctl"))
            .args([
                "--server",
                &server,
                "--token",
                "token",
                "-o",
                "json",
                "schedules",
                verb,
                "hourly",
                "--org",
                "personal",
                "--project",
                "core",
                "--file",
            ])
            .arg(&file)
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            expected
        );
    }
    std::fs::remove_file(&file).unwrap();
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_daimyoctl"))
        .args([
            "--server",
            &server,
            "--token",
            "token",
            "-o",
            "json",
            "schedules",
            "delete",
            "hourly",
            "--org",
            "personal",
            "--project",
            "core",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        json!({"deleted": "hourly"})
    );
}

#[test]
fn parse_swarm_member_spec_supports_alias_and_warm() {
    use daimyoctl::commands::parse_swarm_member_spec;
    assert_eq!(
        parse_swarm_member_spec("analyst.chat").unwrap(),
        json!({"agent": "analyst", "operation": "chat"})
    );
    assert_eq!(
        parse_swarm_member_spec("analyst.chat:lead").unwrap(),
        json!({"agent": "analyst", "operation": "chat", "alias": "lead"})
    );
    assert_eq!(
        parse_swarm_member_spec("analyst.chat:warm").unwrap(),
        json!({"agent": "analyst", "operation": "chat", "warm": true})
    );
    assert_eq!(
        parse_swarm_member_spec("analyst.chat:lead:warm").unwrap(),
        json!({"agent": "analyst", "operation": "chat", "alias": "lead", "warm": true})
    );
    assert!(parse_swarm_member_spec("no-operation").is_err());
}

#[tokio::test]
async fn swarms_and_session_alarms_cli_round_trip() {
    use axum::http::HeaderMap;
    use axum::routing::{delete, get, patch, post};

    let recorded: Arc<parking_lot::Mutex<Vec<(String, Value)>>> = Arc::default();
    let swarm_id = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";
    let session_id = "01J9Z8GYB2M3N4P5Q6R7S8T9S1";
    let alarm_id = "01J9Z8GYB2M3N4P5Q6R7S8T9A1";
    let item_id = "01J9Z8GYB2M3N4P5Q6R7S8T9I1";

    let swarm_doc = |state: &str| {
        json!({
            "id": swarm_id,
            "org": "seven30",
            "project": "inquest",
            "owner": "user:alice",
            "state": state,
            "originWorkflowRunId": "first",
            "ownerRunId": "second",
            "onParentClose": "cancel",
            "ttl": 7200,
            "expiresAt": "2026-12-08T12:00:00Z",
            "budgetUsd": 5.0,
            "settledSpendUsd": 0.12,
            "reservedSpendUsd": 0.0,
            "maxHops": 6,
            "maxMembers": 32,
            "approvers": [],
            "metadata": {},
            "seq": 3,
            "createdAt": "2026-12-08T10:00:00Z",
            "updatedAt": "2026-12-08T10:01:00Z",
            "key": "incident:42",
            "members": [{
                "alias": "lead",
                "sessionId": session_id,
                "agent": "analyst",
                "operation": "chat",
                "revision": "r-1",
                "state": "hot",
                "createdAt": "2026-12-08T10:00:00Z"
            }]
        })
    };

    let app = Router::new()
        .route(
            "/v1/orgs/{org}/projects/{project}/swarms",
            post({
                let recorded = recorded.clone();
                let doc = swarm_doc("open");
                move |headers: HeaderMap, Json(body): Json<Value>| {
                    let recorded = recorded.clone();
                    let doc = doc.clone();
                    async move {
                        assert!(headers.contains_key("idempotency-key"));
                        recorded.lock().push(("swarm.create".into(), body));
                        Json(doc)
                    }
                }
            })
            .get({
                let recorded = recorded.clone();
                let doc = swarm_doc("open");
                move |axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>| {
                    let recorded = recorded.clone();
                    let doc = doc.clone();
                    async move {
                        recorded.lock().push(("swarm.ls".into(), json!(q)));
                        Json(json!({"items": [doc], "nextCursor": null}))
                    }
                }
            }),
        )
        .route(
            "/v1/swarms/{id}",
            get({
                let doc = swarm_doc("open");
                move || {
                    let doc = doc.clone();
                    async move { Json(doc) }
                }
            })
            .post({
                let recorded = recorded.clone();
                let doc = swarm_doc("closed");
                move |axum::extract::Path(id): axum::extract::Path<String>| {
                    let recorded = recorded.clone();
                    let doc = doc.clone();
                    async move {
                        recorded.lock().push(("swarm.action".into(), json!(id)));
                        Json(doc)
                    }
                }
            }),
        )
        .route(
            "/v1/swarms/{id}/messages",
            post({
                let recorded = recorded.clone();
                move |headers: HeaderMap, Json(body): Json<Value>| {
                    let recorded = recorded.clone();
                    async move {
                        assert!(headers.contains_key("idempotency-key"));
                        recorded.lock().push(("swarm.post".into(), body));
                        Json(json!({"seq": 4, "deliveries": [{"alias": "lead", "status": "delivered"}]}))
                    }
                }
            }),
        )
        .route(
            "/v1/swarms/{id}/items",
            post({
                let recorded = recorded.clone();
                move |Json(body): Json<Value>| {
                    let recorded = recorded.clone();
                    async move {
                        recorded.lock().push(("swarm.item_create".into(), body));
                        Json(json!({
                            "id": item_id,
                            "swarmId": swarm_id,
                            "title": "Check pool",
                            "description": "",
                            "status": "open",
                            "assignee": "lead",
                            "createdBy": "owner",
                            "blockedBy": [],
                            "dependencyState": "ready",
                            "unsatisfiedBy": [],
                            "wakeOnUnblock": true,
                            "metadata": {},
                            "version": 1,
                            "createdAt": "2026-12-08T10:00:00Z",
                            "updatedAt": "2026-12-08T10:00:00Z"
                        }))
                    }
                }
            }),
        )
        .route(
            "/v1/swarms/{id}/items/{item_id}",
            patch({
                let recorded = recorded.clone();
                move |Json(body): Json<Value>| {
                    let recorded = recorded.clone();
                    async move {
                        recorded.lock().push(("swarm.item_update".into(), body));
                        Json(json!({
                            "id": item_id,
                            "swarmId": swarm_id,
                            "title": "Check pool",
                            "description": "",
                            "status": "done",
                            "assignee": null,
                            "createdBy": "owner",
                            "blockedBy": [],
                            "wakeOnUnblock": true,
                            "result": {"ok": true},
                            "metadata": {},
                            "version": 2,
                            "createdAt": "2026-12-08T10:00:00Z",
                            "updatedAt": "2026-12-08T10:01:00Z"
                        }))
                    }
                }
            }),
        )
        .route(
            "/v1/swarms/{id}/events",
            get(move || async move {
                let body = format!(
                    "id: 4\nevent: swarm.message\ndata: {}\n\nid: 5\nevent: swarm.state\ndata: {}\n\n",
                    json!({
                        "swarmId": swarm_id,
                        "seq": 4,
                        "kind": "swarm.message",
                        "actor": "lead",
                        "authorKind": "member",
                        "authorPrincipal": "session:seven30/inquest/analyst/s1",
                        "payload": {"to": ["owner"], "body": "done"},
                        "createdAt": "2026-12-08T10:01:00Z"
                    }),
                    json!({
                        "swarmId": swarm_id,
                        "seq": 5,
                        "kind": "swarm.state",
                        "actor": "owner",
                        "authorKind": "user",
                        "authorPrincipal": "user:alice",
                        "payload": {"state": "closed", "reason": "owner"},
                        "createdAt": "2026-12-08T10:02:00Z"
                    }),
                );
                ([("content-type", "text/event-stream")], body)
            }),
        )
        .route(
            "/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions",
            post({
                let recorded = recorded.clone();
                move |Json(body): Json<Value>| {
                    let recorded = recorded.clone();
                    async move {
                        recorded.lock().push(("session.create".into(), body));
                        Json(json!({
                            "id": session_id,
                            "agent": "analyst",
                            "operation": "chat",
                            "state": "cold",
                            "owner": "user:alice",
                            "nextTurn": 1,
                            "key": "incident:42"
                        }))
                    }
                }
            }),
        )
        .route(
            "/v1/sessions",
            get({
                let recorded = recorded.clone();
                move |axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>| {
                    let recorded = recorded.clone();
                    async move {
                        recorded.lock().push(("session.ls".into(), json!(q)));
                        Json(json!({
                            "items": [{
                                "id": session_id,
                                "agent": "analyst",
                                "operation": "chat",
                                "state": "cold",
                                "owner": "user:alice",
                                "nextTurn": 1,
                                "key": "incident:42"
                            }],
                            "nextCursor": null
                        }))
                    }
                }
            }),
        )
        .route(
            "/v1/sessions/{id}/alarms",
            post({
                let recorded = recorded.clone();
                move |Json(body): Json<Value>| {
                    let recorded = recorded.clone();
                    async move {
                        recorded.lock().push(("alarm.set".into(), body));
                        Json(json!({
                            "id": alarm_id,
                            "sessionId": session_id,
                            "dueAt": "2026-12-08T10:05:00Z",
                            "message": "check rollout",
                            "payload": {"step": 2},
                            "createdAt": "2026-12-08T10:00:00Z"
                        }))
                    }
                }
            })
            .get(move || async move {
                Json(json!({
                    "items": [{
                        "id": alarm_id,
                        "sessionId": session_id,
                        "dueAt": "2026-12-08T10:05:00Z",
                        "message": "check rollout",
                        "createdAt": "2026-12-08T10:00:00Z"
                    }]
                }))
            }),
        )
        .route(
            "/v1/sessions/{id}/alarms/{alarm_id}",
            delete({
                let recorded = recorded.clone();
                move |axum::extract::Path((sid, aid)): axum::extract::Path<(String, String)>| {
                    let recorded = recorded.clone();
                    async move {
                        recorded
                            .lock()
                            .push(("alarm.cancel".into(), json!({"session": sid, "alarm": aid})));
                        axum::http::StatusCode::NO_CONTENT
                    }
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let server = format!("http://{addr}");

    let run_cli = |args: &[&str]| {
        let server = server.clone();
        let owned: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
        async move {
            let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_daimyoctl"))
                .args(["--server", &server, "--token", "tok", "-o", "json"])
                .args(&owned)
                .output()
                .await
                .unwrap();
            assert!(
                out.status.success(),
                "cmd {:?} failed: {}",
                owned,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout).unwrap()
        }
    };

    let created: Value = serde_json::from_str(
        &run_cli(&[
            "swarms",
            "create",
            "--org",
            "seven30",
            "--project",
            "inquest",
            "--key",
            "incident:42",
            "--budget-usd",
            "5",
            "--member",
            "analyst.chat:lead:warm",
        ])
        .await,
    )
    .unwrap();
    assert_eq!(created["id"], swarm_id);
    let fetched: Value =
        serde_json::from_str(&run_cli(&["swarms", "get", swarm_id]).await).unwrap();
    assert_eq!(fetched["originWorkflowRunId"], "first");
    assert_eq!(fetched["ownerRunId"], "second");
    assert_eq!(fetched["onParentClose"], "cancel");

    let listed: Value = serde_json::from_str(
        &run_cli(&[
            "swarm",
            "ls",
            "--org",
            "seven30",
            "--project",
            "inquest",
            "--key",
            "incident:42",
            "--state",
            "open",
        ])
        .await,
    )
    .unwrap();
    assert_eq!(listed["items"][0]["key"], "incident:42");

    let posted: Value = serde_json::from_str(
        &run_cli(&[
            "swarms",
            "post",
            swarm_id,
            "--to",
            "lead",
            "--body",
            "check pool",
            "--steer",
        ])
        .await,
    )
    .unwrap();
    assert_eq!(posted["seq"], 4);

    let item: Value = serde_json::from_str(
        &run_cli(&[
            "swarms",
            "item-create",
            swarm_id,
            "--title",
            "Check pool",
            "--assignee",
            "lead",
        ])
        .await,
    )
    .unwrap();
    assert_eq!(item["version"], 1);
    assert_eq!(item["dependencyState"], "ready");
    assert_eq!(item["unsatisfiedBy"], json!([]));

    let updated: Value = serde_json::from_str(
        &run_cli(&[
            "swarms",
            "item-update",
            swarm_id,
            item_id,
            "--version",
            "1",
            "--status",
            "done",
            "--unassign",
            "--result",
            "{\"ok\":true}",
        ])
        .await,
    )
    .unwrap();
    assert_eq!(updated["version"], 2);

    let streamed = run_cli(&["swarms", "events", swarm_id, "--follow"]).await;
    let lines: Vec<Value> = streamed
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2, "SSE followed until swarm.state=closed");
    assert_eq!(lines[0]["kind"], "swarm.message");
    assert_eq!(lines[1]["kind"], "swarm.state");

    let closed: Value =
        serde_json::from_str(&run_cli(&["swarms", "close", swarm_id]).await).unwrap();
    assert_eq!(closed["state"], "closed");

    let sess: Value = serde_json::from_str(
        &run_cli(&[
            "sessions",
            "create",
            "seven30/inquest/analyst.chat",
            "--key",
            "incident:42",
            "--on-closed",
            "recreate",
        ])
        .await,
    )
    .unwrap();
    assert_eq!(sess["key"], "incident:42");

    let sess_ls: Value = serde_json::from_str(
        &run_cli(&[
            "sessions",
            "ls",
            "--org",
            "seven30",
            "--state",
            "open",
            "--key",
            "incident:42",
        ])
        .await,
    )
    .unwrap();
    assert_eq!(sess_ls["items"][0]["id"], session_id);

    let alarm: Value = serde_json::from_str(
        &run_cli(&[
            "sessions",
            "alarms",
            "set",
            session_id,
            "--message",
            "check rollout",
            "--delay-seconds",
            "300",
            "--payload",
            "{\"step\":2}",
        ])
        .await,
    )
    .unwrap();
    assert_eq!(alarm["id"], alarm_id);

    let alarms: Value =
        serde_json::from_str(&run_cli(&["sessions", "alarms", "ls", session_id]).await).unwrap();
    assert_eq!(alarms["items"][0]["id"], alarm_id);

    let canceled: Value = serde_json::from_str(
        &run_cli(&["sessions", "alarms", "cancel", session_id, alarm_id]).await,
    )
    .unwrap();
    assert_eq!(canceled["canceled"], true);

    let log = recorded.lock();
    let create_req = log.iter().find(|(k, _)| k == "swarm.create").unwrap();
    assert_eq!(create_req.1["key"], "incident:42");
    assert_eq!(
        create_req.1["members"][0],
        json!({"agent": "analyst", "operation": "chat", "alias": "lead", "warm": true})
    );
    let ls_req = log.iter().find(|(k, _)| k == "session.ls").unwrap();
    assert_eq!(ls_req.1["state"], "open");
    assert_eq!(ls_req.1["key"], "incident:42");
}
